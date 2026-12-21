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

//! Vector types and distance metrics matching antfly/lib/vector/vector.proto.

const std = @import("std");
const builtin = @import("builtin");
const math = std.math;
const go_rand = @import("go_rand.zig");
const x86 = @import("x86.zig");

/// Distance metric for computing similarity between vectors.
/// Wire-compatible with antfly.lib.vector.DistanceMetric protobuf enum.
pub const DistanceMetric = enum(i32) {
    /// Squared Euclidean distance: ||vec1 - vec2||²
    l2_squared = 0,
    /// Negative dot product: -(vec1 · vec2)
    inner_product = 1,
    /// 1 - cosine similarity (assumes pre-normalized vectors)
    cosine = 2,
};

/// Default used when a public vector-index configuration omits its metric.
/// Persist the resolved value with built artifacts so later default changes do
/// not alter existing index behavior.
pub const default_distance_metric: DistanceMetric = .l2_squared;

pub const RotAlgorithm = enum(i32) {
    none = 0,
    givens = 1,
};

pub const ClustAlgorithm = enum(i32) {
    kmeans = 0,
    hilbert = 1,
};

pub const Hilbert = struct {
    alloc: std.mem.Allocator,
    bits: u32 = 32,
    dimension: u32,
    length: u32,

    pub fn init(alloc: std.mem.Allocator, dimension: u32) !Hilbert {
        if (dimension == 0) return error.DimensionNotPositive;
        return .{
            .alloc = alloc,
            .dimension = dimension,
            .length = 32 * dimension,
        };
    }

    pub fn deinit(self: *Hilbert) void {
        self.* = undefined;
    }

    pub fn byteLen(self: *const Hilbert) usize {
        return @intCast((self.length + 7) / 8);
    }

    pub fn encodeVecBytes(self: *const Hilbert, input: []const f32) ![]u8 {
        if (input.len != self.dimension) return error.DimensionMismatch;
        const out = try self.alloc.alloc(u8, self.byteLen());
        errdefer self.alloc.free(out);

        const coords = try self.alloc.alloc(u32, self.dimension);
        defer self.alloc.free(coords);

        try self.encodeVecBytesInto(input, coords, out);
        return out;
    }

    pub fn encodeVecBytesInto(self: *const Hilbert, input: []const f32, coords: []u32, out: []u8) !void {
        if (input.len != self.dimension) return error.DimensionMismatch;
        if (coords.len < self.dimension) return error.ScratchTooSmall;
        if (out.len != self.byteLen()) return error.OutputSizeMismatch;

        const active_coords = coords[0..self.dimension];
        for (input, 0..) |val, i| {
            active_coords[i] = @bitCast(val);
        }
        self.axesToTranspose(active_coords);
        self.untransposeBytesInto(active_coords, out);
    }

    fn untransposeBytes(self: *const Hilbert, x: []const u32) ![]u8 {
        const out = try self.alloc.alloc(u8, self.byteLen());
        self.untransposeBytesInto(x, out);
        return out;
    }

    fn untransposeBytesInto(self: *const Hilbert, x: []const u32, out: []u8) void {
        @memset(out, 0);

        var b_index: usize = self.length;
        var mask: u32 = @as(u32, 1) << @intCast(self.bits - 1);
        const byte_len = self.byteLen();

        var bit: u32 = 0;
        while (bit < self.bits) : (bit += 1) {
            for (x) |coord| {
                b_index -= 1;
                if ((coord & mask) != 0) {
                    const byte_index = byte_len - 1 - (b_index / 8);
                    out[byte_index] |= @as(u8, 1) << @intCast(b_index % 8);
                }
            }
            mask >>= 1;
        }
    }

    fn axesToTranspose(self: *const Hilbert, x: []u32) void {
        const m: u32 = @as(u32, 1) << @intCast(self.bits - 1);
        const n = x.len;

        var q = m;
        while (q > 1) : (q >>= 1) {
            const p = q - 1;
            for (0..n) |i| {
                if ((x[i] & q) != 0) {
                    x[0] ^= p;
                } else {
                    const t = (x[0] ^ x[i]) & p;
                    x[0] ^= t;
                    x[i] ^= t;
                }
            }
        }

        var i: usize = 1;
        while (i < n) : (i += 1) {
            x[i] ^= x[i - 1];
        }

        var t: u32 = 0;
        q = m;
        while (q > 1) : (q >>= 1) {
            if ((x[n - 1] & q) != 0) t ^= q - 1;
        }
        for (0..n) |idx| x[idx] ^= t;
    }
};

/// A single vector (slice of f32).
pub const T = []const f32;

/// Set of float32 vectors of equal dimension, stored contiguously.
/// Wire-compatible with antfly.lib.vector.Set protobuf message.
pub const Set = struct {
    dims: usize,
    count: usize,
    data: []f32,

    pub fn at(self: *const Set, index: usize) []f32 {
        const start = index * self.dims;
        return self.data[start .. start + self.dims];
    }

    pub fn atConst(self: *const Set, index: usize) []const f32 {
        const start = index * self.dims;
        return self.data[start .. start + self.dims];
    }
};

const GivensRotation = struct {
    offset1: usize,
    offset2: usize,
    cos: f32,
    sin: f32,
};

pub const RandomOrthogonalTransformer = struct {
    alloc: std.mem.Allocator,
    algo: RotAlgorithm,
    dims: usize,
    seed: u64,
    rotations: []GivensRotation,

    pub fn init(alloc: std.mem.Allocator, algo: RotAlgorithm, dims: usize, seed: u64) !RandomOrthogonalTransformer {
        var out = RandomOrthogonalTransformer{
            .alloc = alloc,
            .algo = algo,
            .dims = dims,
            .seed = seed,
            .rotations = &.{},
        };

        if (algo == .none) return out;

        var rng = go_rand.GoPcg.init(seed, 1048);

        switch (algo) {
            .none => {},
            .givens => {
                const num_rotations: usize = @intFromFloat(@ceil(@as(f64, @floatFromInt(dims)) * std.math.log2(@as(f64, @floatFromInt(dims)))));
                out.rotations = try alloc.alloc(GivensRotation, num_rotations);
                for (out.rotations) |*rot| {
                    const offset1 = rng.intN(dims);
                    var offset2 = rng.intN(dims - 1);
                    if (offset2 >= offset1) offset2 += 1;
                    const theta = rng.float32() * 2.0 * std.math.pi;
                    rot.* = .{
                        .offset1 = offset1,
                        .offset2 = offset2,
                        .cos = @cos(theta),
                        .sin = @sin(theta),
                    };
                }
            },
        }
        return out;
    }

    pub fn deinit(self: *RandomOrthogonalTransformer) void {
        if (self.rotations.len > 0) self.alloc.free(self.rotations);
        self.* = undefined;
    }

    pub fn transform(self: *const RandomOrthogonalTransformer, original: []const f32, transformed: []f32) []f32 {
        switch (self.algo) {
            .none => @memcpy(transformed, original),
            .givens => {
                @memcpy(transformed, original);
                for (self.rotations) |rot| {
                    const left = transformed[rot.offset1];
                    const right = transformed[rot.offset2];
                    transformed[rot.offset1] = rot.cos * left + rot.sin * right;
                    transformed[rot.offset2] = -rot.sin * left + rot.cos * right;
                }
            },
        }
        return transformed;
    }

    pub fn untransform(self: *const RandomOrthogonalTransformer, transformed: []const f32, original: []f32) []f32 {
        switch (self.algo) {
            .none => @memcpy(original, transformed),
            .givens => {
                @memcpy(original, transformed);
                var i = self.rotations.len;
                while (i > 0) {
                    i -= 1;
                    const rot = self.rotations[i];
                    const left = original[rot.offset1];
                    const right = original[rot.offset2];
                    original[rot.offset1] = rot.cos * left - rot.sin * right;
                    original[rot.offset2] = rot.sin * left + rot.cos * right;
                }
            },
        }
        return original;
    }
};

// --- SIMD vector operations ---

/// Compute the L2 (Euclidean) norm of a vector.
pub fn norm(v: []const f32) f32 {
    return @sqrt(dot(v, v));
}

/// Compute the dot product of two vectors.
pub fn dot(a: []const f32, b: []const f32) f32 {
    std.debug.assert(a.len == b.len);
    if (comptime x86.enabled) {
        if (a.len >= x86.min_dims and x86.hasAvx2()) return x86.kernels.antfly_vector_avx2_dot(a.ptr, b.ptr, a.len);
    }
    return @import("antfly_tile").scoring.dot(a, b);
}

pub fn batchDot(query: []const f32, candidates: []const []const f32, dots: []f32) void {
    std.debug.assert(candidates.len <= dots.len);
    for (candidates, dots[0..candidates.len]) |candidate, *out| out.* = dot(query, candidate);
}

/// Compute dst = a - b.
pub fn subTo(dst: []f32, a: []const f32, b: []const f32) void {
    const n = dst.len;
    const simd_width = 8;
    const SimdF32 = @Vector(simd_width, f32);

    var i: usize = 0;
    while (i + simd_width <= n) : (i += simd_width) {
        const av: SimdF32 = a[i..][0..simd_width].*;
        const bv: SimdF32 = b[i..][0..simd_width].*;
        dst[i..][0..simd_width].* = av - bv;
    }

    while (i < n) : (i += 1) {
        dst[i] = a[i] - b[i];
    }
}

/// Scale vector in place: v *= scalar.
pub fn scale(scalar: f32, v: []f32) void {
    const n = v.len;
    const simd_width = 8;
    const SimdF32 = @Vector(simd_width, f32);
    const s: SimdF32 = @splat(scalar);

    var i: usize = 0;
    while (i + simd_width <= n) : (i += simd_width) {
        const vv: SimdF32 = v[i..][0..simd_width].*;
        v[i..][0..simd_width].* = vv * s;
    }

    while (i < n) : (i += 1) {
        v[i] *= scalar;
    }
}

/// Compute distance between two vectors using the given metric.
pub fn distance(a: []const f32, b: []const f32, metric: DistanceMetric) f32 {
    return switch (metric) {
        .l2_squared => blk: {
            // ||a - b||^2 = ||a||^2 + ||b||^2 - 2*(a·b)
            const d = dot(a, a) + dot(b, b) - 2.0 * dot(a, b);
            break :blk @max(0.0, d);
        },
        .inner_product => -dot(a, b),
        .cosine => blk: {
            const d = dot(a, b);
            const na = norm(a);
            const nb = norm(b);
            if (na == 0.0 or nb == 0.0) break :blk 1.0;
            break :blk 1.0 - d / (na * nb);
        },
    };
}

/// Convert a metric-specific distance into a public relevance score.
///
/// Every returned score is monotonic with the underlying distance and follows
/// one invariant: larger scores rank ahead of smaller scores. Callers that
/// need thresholding or diagnostics should retain the raw distance separately.
pub fn similarityFromDistance(value: f32, metric: DistanceMetric) f32 {
    return switch (metric) {
        .l2_squared => 1.0 / (1.0 + @max(value, 0.0)),
        .inner_product => -value,
        .cosine => 1.0 - value,
    };
}

/// Compute distance from a fixed query using a precomputed query magnitude.
/// For `.l2_squared`, `query_measure` must be `dot(query, query)`.
/// For `.cosine`, `query_measure` must be `norm(query)`.
/// For `.inner_product`, `query_measure` is ignored.
pub fn distanceToQuery(query: []const f32, query_measure: f32, candidate: []const f32, metric: DistanceMetric) f32 {
    return switch (metric) {
        .l2_squared => l2SquaredDistanceToQuery(query, candidate),
        .inner_product => -dot(query, candidate),
        .cosine => blk: {
            const d = dot(query, candidate);
            const nb = norm(candidate);
            if (query_measure == 0.0 or nb == 0.0) break :blk 1.0;
            break :blk 1.0 - d / (query_measure * nb);
        },
    };
}

/// Compute distance directly from a scaled float16 projection without first
/// materializing a float32 candidate. This is useful for immutable mmap vector
/// blocks: conversion, candidate norm, and query dot product share one pass,
/// avoiding a request-sized decode buffer and a second candidate traversal.
pub fn distanceToQueryF16(
    query: []const f32,
    query_measure: f32,
    candidate: []const f16,
    candidate_scale: f32,
    metric: DistanceMetric,
) f32 {
    return switch (metric) {
        .l2_squared => scoreF16(query, query_measure, candidate, candidate_scale, .l2_squared, false).distance,
        .inner_product => scoreF16(query, query_measure, candidate, candidate_scale, .inner_product, false).distance,
        .cosine => scoreF16(query, query_measure, candidate, candidate_scale, .cosine, false).distance,
    };
}

pub const BoundedDistance = struct {
    distance: f32,
    error_bound: f32,
};

/// Scores a scaled IEEE-f16 projection and returns a conservative interval
/// containing the source-f32 score. The encoder rounds each scaled component
/// once; using a full f16 ULP (rather than the ideal half-ULP) also covers the
/// f32 divide/multiply round trips and subnormal transition. Callers must fall
/// back to authoritative f32 when the cosine normalization denominator cannot
/// be bounded away from zero.
pub fn distanceToQueryF16Bounded(
    query: []const f32,
    query_measure: f32,
    candidate: []const f16,
    candidate_scale: f32,
    metric: DistanceMetric,
) BoundedDistance {
    const query_norm = projectionQueryNormUpper(query);
    return distanceToQueryF16BoundedWithQueryNorm(
        query,
        query_measure,
        query_norm,
        candidate,
        candidate_scale,
        metric,
    );
}

/// Batch-oriented form of distanceToQueryF16Bounded. The caller computes the
/// query norm once and reuses it across every candidate, avoiding a second
/// query traversal per inner-product candidate.
pub fn distanceToQueryF16BoundedWithQueryNorm(
    query: []const f32,
    query_measure: f32,
    query_norm: f32,
    candidate: []const f16,
    candidate_scale: f32,
    metric: DistanceMetric,
) BoundedDistance {
    var error_norm_squared: f64 = 0;
    var candidate_norm_squared: f64 = 0;
    for (candidate) |component_f16| {
        const component: f32 = @floatCast(component_f16);
        const decoded = component * candidate_scale;
        const component_error = candidate_scale *
            (@abs(component) * (1.0 / 1024.0) + 1.0 / 8_388_608.0);
        error_norm_squared += @as(f64, component_error) * component_error;
        candidate_norm_squared += @as(f64, decoded) * decoded;
    }
    const error_norm_raw: f32 = @floatCast(@sqrt(error_norm_squared));
    const error_norm = error_norm_raw + 8.0 * std.math.floatEps(f32) * (error_norm_raw + 1.0);
    const candidate_norm_raw: f32 = @floatCast(@sqrt(candidate_norm_squared));
    const candidate_norm = @max(0, candidate_norm_raw - 8.0 * std.math.floatEps(f32) * (candidate_norm_raw + 1.0));
    return certifiedDistanceToQueryF16(query, query_measure, query_norm, candidate, candidate_scale, error_norm, candidate_norm, metric);
}

/// Completes a float16 candidate score using quantization metadata persisted
/// beside the immutable vector. `decoded_norm_lower_bound` must be a lower
/// bound, while `error_norm` must upper-bound the source-to-projection error.
/// This keeps the query path to one SIMD vector traversal.
pub fn boundedDistanceFromProjectionMetadata(
    score_distance: f32,
    query_norm: f32,
    error_norm: f32,
    decoded_norm_lower_bound: f32,
    metric: DistanceMetric,
) BoundedDistance {
    const arithmetic_slop = 64.0 * std.math.floatEps(f32) * (@abs(score_distance) + 1.0);
    const query_norm_upper = query_norm + 8.0 * std.math.floatEps(f32) * (query_norm + 1.0);
    const approximate_norm = @sqrt(@max(score_distance, 0.0));
    const approximate_norm_upper = approximate_norm + 8.0 * std.math.floatEps(f32) * (approximate_norm + 1.0);
    const bound = switch (metric) {
        .inner_product => query_norm_upper * error_norm,
        .l2_squared => 2.0 * approximate_norm_upper * error_norm + error_norm * error_norm,
        .cosine => blk: {
            if (query_norm == 0 or decoded_norm_lower_bound <= error_norm)
                break :blk std.math.inf(f32);
            // The normalized-vector perturbation is at most
            // 2||e||/(||v_hat||-||e||); cosine distance has the same bound.
            break :blk @min(2.0, 2.0 * error_norm / (decoded_norm_lower_bound - error_norm));
        },
    };
    return .{ .distance = score_distance, .error_bound = bound + arithmetic_slop };
}

test "float16 bounded distances contain authoritative float32 scores" {
    const query = [_]f32{ 0.03125, -0.7, 3.1415927, 12.5, -64.125 };
    const source = [_]f32{ 0.03091, -0.6991, 3.1401, 12.493, -64.09 };
    var encoded: [source.len]f16 = undefined;
    for (source, &encoded) |value, *out| out.* = @floatCast(value);
    for ([_]DistanceMetric{ .l2_squared, .inner_product, .cosine }) |metric| {
        const query_measure = switch (metric) {
            .l2_squared => dot(&query, &query),
            .inner_product => 0,
            .cosine => norm(&query),
        };
        const bounded = distanceToQueryF16Bounded(&query, query_measure, &encoded, 1, metric);
        const exact = distanceToQuery(&query, query_measure, &source, metric);
        try std.testing.expect(@abs(exact - bounded.distance) <= bounded.error_bound);
    }
}

test "persisted float16 projection metadata bounds adversarial scores" {
    var prng = std.Random.DefaultPrng.init(0x5eed_f16_b0a0d);
    const random = prng.random();
    var query: [37]f32 = undefined;
    var source: [37]f32 = undefined;
    var encoded: [37]f16 = undefined;
    var decoded: [37]f32 = undefined;
    for (0..128) |round| {
        const magnitude: f32 = if (round % 4 == 0) 100_000 else if (round % 4 == 1) 0.00001 else 100;
        var max_abs: f32 = 0;
        for (&query, &source) |*q, *s| {
            q.* = (random.float(f32) * 2 - 1) * magnitude;
            s.* = (random.float(f32) * 2 - 1) * magnitude;
            max_abs = @max(max_abs, @abs(s.*));
        }
        const candidate_scale = if (max_abs > 65_000) max_abs / 65_000 else 1;
        var error_squared: f64 = 0;
        var decoded_norm_squared: f64 = 0;
        for (source, &encoded, &decoded) |source_value, *encoded_value, *decoded_value| {
            encoded_value.* = @floatCast(source_value / candidate_scale);
            decoded_value.* = @as(f32, @floatCast(encoded_value.*)) * candidate_scale;
            const component_error = source_value - decoded_value.*;
            error_squared += @as(f64, component_error) * component_error;
            decoded_norm_squared += @as(f64, decoded_value.*) * decoded_value.*;
        }
        const raw_error: f32 = @floatCast(@sqrt(error_squared));
        const error_upper = raw_error + 8.0 * std.math.floatEps(f32) * (raw_error + 1.0);
        const raw_decoded_norm: f32 = @floatCast(@sqrt(decoded_norm_squared));
        const decoded_norm_lower = @max(0, raw_decoded_norm - 8.0 * std.math.floatEps(f32) * (raw_decoded_norm + 1.0));
        for ([_]DistanceMetric{ .l2_squared, .inner_product, .cosine }) |metric| {
            const query_measure = switch (metric) {
                .l2_squared => dot(&query, &query),
                .inner_product => 0,
                .cosine => norm(&query),
            };
            const approximate = distanceToQueryF16(&query, query_measure, &encoded, candidate_scale, metric);
            const bounded = boundedDistanceFromProjectionMetadata(
                approximate,
                norm(&query),
                error_upper,
                decoded_norm_lower,
                metric,
            );
            const exact = distanceToQuery(&query, query_measure, &source, metric);
            try std.testing.expect(@abs(exact - bounded.distance) <= bounded.error_bound);
        }
    }
}

// WASM represents f16 lanes as i16 in Zig 0.16 LLVM codegen. Widen each
// scalar lane before packing f32 SIMD so the compiler never emits an invalid
// vector fpext from i16. x86 without F16C would call compiler-rt once per
// lane, so it widens with integer SIMD instead. Other native targets keep
// their vector conversion. Every path is exact, including subnormals.
fn widenF16x8(values: [8]f16) @Vector(8, f32) {
    if (builtin.cpu.arch == .wasm32 or builtin.cpu.arch == .wasm64) {
        var widened: [8]f32 = undefined;
        inline for (0..8) |lane| widened[lane] = @floatCast(values[lane]);
        return widened;
    }
    if (comptime builtin.cpu.arch == .x86_64 and !builtin.cpu.has(.x86, .f16c)) return widenF16x8Integer(values);
    return @floatCast(@as(@Vector(8, f16), values));
}

/// Rebias the exponent with an exact multiply by 2^112, which also
/// normalizes subnormals, then restore the all-ones exponent of inf and NaN.
fn widenF16x8Integer(values: [8]f16) @Vector(8, f32) {
    const U32 = @Vector(8, u32);
    const F32 = @Vector(8, f32);
    const bits: U32 = @as(@Vector(8, u16), @bitCast(values));
    const magnitude = (bits & @as(U32, @splat(0x7fff))) << @splat(13);
    const sign = (bits & @as(U32, @splat(0x8000))) << @splat(16);
    const rebiased: U32 = @bitCast(@as(F32, @bitCast(magnitude)) * @as(F32, @splat(0x1p112)));
    const exponent = @select(u32, magnitude >= @as(U32, @splat(0x7c00 << 13)), @as(U32, @splat(0x7f80_0000)), @as(U32, @splat(0)));
    return @bitCast(rebiased | exponent | sign);
}

test "float16 widening is exact for every encoding" {
    var first: u32 = 0;
    while (first < 1 << 16) : (first += 8) {
        var values: [8]f16 = undefined;
        for (&values, 0..) |*value, lane| value.* = @bitCast(@as(u16, @intCast(first + lane)));
        const selected: [8]f32 = widenF16x8(values);
        const integer: [8]f32 = widenF16x8Integer(values);
        for (values, selected, integer) |value, a, b| {
            const expected: f32 = @floatCast(value);
            if (math.isNan(expected)) {
                try std.testing.expect(math.isNan(a) and math.isNan(b));
            } else {
                try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(a)));
                try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(b)));
            }
        }
    }
}

pub const ProjectionScore = struct { distance: f32, norm_squared: f32 };

/// Upper query norm computed once per scoring request. Accumulate in f64 so
/// subnormal or large f32 components cannot silently invalidate a certificate.
pub fn projectionQueryNormUpper(query: []const f32) f32 {
    var squared: f64 = 0;
    for (query) |value| squared += @as(f64, value) * value;
    return @floatCast(@sqrt(squared) * (1 + 8 * math.floatEps(f32)));
}

/// Bounds the authoritative f32 score, including both reconstruction error
/// and arithmetic in the projection and full-vector kernels. The candidate
/// norm is accumulated in the same SIMD pass as the score. Magnitudes for
/// which the relative-error model is unsafe decline pruning with +inf.
pub fn certifiedDistanceToQueryF16(
    query: []const f32,
    query_measure: f32,
    query_norm_upper: f32,
    candidate: []const f16,
    candidate_scale: f32,
    error_norm: f32,
    decoded_norm_lower_bound: f32,
    metric: DistanceMetric,
) BoundedDistance {
    const scored = switch (metric) {
        .l2_squared => scoreF16(query, query_measure, candidate, candidate_scale, .l2_squared, true),
        .inner_product => scoreF16(query, query_measure, candidate, candidate_scale, .inner_product, true),
        .cosine => scoreF16(query, query_measure, candidate, candidate_scale, .cosine, true),
    };
    var bounded = boundedDistanceFromProjectionMetadata(scored.distance, query_norm_upper, error_norm, decoded_norm_lower_bound, metric);
    // Four SIMD accumulators each consume at most ceil(dims/32) terms.
    // Two roundings per iteration plus 64 for merges/reductions/scalar tails
    // bounds the longest dependency chain in both full and projection kernels.
    const lane_steps = (candidate.len + 31) / 32;
    const neps = (@as(f64, @floatFromInt(lane_steps)) * 2 + 64) * math.floatEps(f32);
    const unsafe = BoundedDistance{ .distance = scored.distance, .error_bound = math.inf(f32) };
    if (neps >= 0.125 or !math.isFinite(query_norm_upper) or !math.isFinite(scored.norm_squared) or
        !math.isFinite(error_norm) or error_norm < 0) return unsafe;
    const gamma = neps / (1 - neps);
    const q = @as(f64, query_norm_upper) / (1 - gamma);
    const v = @sqrt(@max(@as(f64, scored.norm_squared), 0)) / (1 - gamma) + @as(f64, error_norm);
    const safe_max = @as(f64, math.floatMax(f32)) / 4;
    if (q * q < math.floatMin(f32) or v * v < math.floatMin(f32) or q * v > safe_max or
        (metric == .l2_squared and (q + v) * (q + v) > safe_max) or
        (metric == .cosine and (q * q > safe_max or v * v > safe_max))) return unsafe;
    const guard = switch (metric) {
        .inner_product => 8 * gamma * q * v,
        .l2_squared => 8 * gamma * (q + v) * (q + v),
        .cosine => 32 * gamma,
    };
    bounded.error_bound += @as(f32, @floatCast(guard + math.floatMin(f32)));
    return bounded;
}

fn scoreF16(
    query: []const f32,
    query_measure: f32,
    candidate: []const f16,
    candidate_scale: f32,
    comptime metric: DistanceMetric,
    comptime certify: bool,
) ProjectionScore {
    std.debug.assert(query.len == candidate.len);
    if (comptime x86.enabled) {
        if (x86.hasAvx2()) {
            var score: ProjectionScore = undefined;
            score.distance = x86.kernels.antfly_vector_avx2_f16_score(@intCast(@backingInt(metric)), certify, query.ptr, query_measure, candidate.ptr, candidate_scale, query.len, &score.norm_squared);
            return score;
        }
    }
    return distanceToQueryF16Metric(query, query_measure, candidate, candidate_scale, metric, certify);
}

/// Kernel body shared with the x86 objects; other callers use
/// `distanceToQueryF16` or `certifiedDistanceToQueryF16`.
pub fn distanceToQueryF16Metric(
    query: []const f32,
    query_measure: f32,
    candidate: []const f16,
    candidate_scale: f32,
    comptime metric: DistanceMetric,
    comptime certify: bool,
) ProjectionScore {
    std.debug.assert(query.len == candidate.len);
    std.debug.assert(std.math.isFinite(candidate_scale) and candidate_scale > 0);
    const SimdF32 = @Vector(8, f32);
    const scale_vec: SimdF32 = @splat(candidate_scale);
    var sum0: SimdF32 = @splat(0);
    var sum1: SimdF32 = @splat(0);
    var sum2: SimdF32 = @splat(0);
    var sum3: SimdF32 = @splat(0);
    var norm0: SimdF32 = @splat(0);
    var norm1: SimdF32 = @splat(0);
    var norm2: SimdF32 = @splat(0);
    var norm3: SimdF32 = @splat(0);
    var i: usize = 0;

    while (i + 32 <= query.len) : (i += 32) {
        const q0: SimdF32 = query[i..][0..8].*;
        const q1: SimdF32 = query[i + 8 ..][0..8].*;
        const q2: SimdF32 = query[i + 16 ..][0..8].*;
        const q3: SimdF32 = query[i + 24 ..][0..8].*;
        const c0: SimdF32 = widenF16x8(candidate[i..][0..8].*) * scale_vec;
        const c1: SimdF32 = widenF16x8(candidate[i + 8 ..][0..8].*) * scale_vec;
        const c2: SimdF32 = widenF16x8(candidate[i + 16 ..][0..8].*) * scale_vec;
        const c3: SimdF32 = widenF16x8(candidate[i + 24 ..][0..8].*) * scale_vec;
        if (certify and metric != .cosine) {
            norm0 += c0 * c0;
            norm1 += c1 * c1;
            norm2 += c2 * c2;
            norm3 += c3 * c3;
        }
        switch (metric) {
            .l2_squared => {
                const d0 = q0 - c0;
                const d1 = q1 - c1;
                const d2 = q2 - c2;
                const d3 = q3 - c3;
                sum0 += d0 * d0;
                sum1 += d1 * d1;
                sum2 += d2 * d2;
                sum3 += d3 * d3;
            },
            .inner_product => {
                sum0 += q0 * c0;
                sum1 += q1 * c1;
                sum2 += q2 * c2;
                sum3 += q3 * c3;
            },
            .cosine => {
                sum0 += q0 * c0;
                sum1 += q1 * c1;
                sum2 += q2 * c2;
                sum3 += q3 * c3;
                norm0 += c0 * c0;
                norm1 += c1 * c1;
                norm2 += c2 * c2;
                norm3 += c3 * c3;
            },
        }
    }

    var sum: f32 = @reduce(.Add, sum0 + sum1 + sum2 + sum3);
    var norm_squared: f32 = @reduce(.Add, norm0 + norm1 + norm2 + norm3);
    while (i < query.len) : (i += 1) {
        const value = @as(f32, @floatCast(candidate[i])) * candidate_scale;
        if (certify and metric != .cosine) norm_squared += value * value;
        switch (metric) {
            .l2_squared => {
                const diff = query[i] - value;
                sum += diff * diff;
            },
            .inner_product => sum += query[i] * value,
            .cosine => {
                sum += query[i] * value;
                norm_squared += value * value;
            },
        }
    }

    return .{ .norm_squared = norm_squared, .distance = switch (metric) {
        .l2_squared => @max(0, sum),
        .inner_product => -sum,
        .cosine => if (query_measure == 0 or norm_squared == 0)
            1
        else
            1 - sum / (query_measure * @sqrt(norm_squared)),
    } };
}

/// Compute cosine similarity between two vectors.
pub fn cosineSimilarity(a: []const f32, b: []const f32) f32 {
    const na = norm(a);
    const nb = norm(b);
    if (na == 0.0 or nb == 0.0) return 0.0;
    return dot(a, b) / (na * nb);
}

/// Add vector b into a in place: a[i] += b[i].
pub fn add(a: []f32, b: []const f32) void {
    const n = a.len;
    const simd_width = 8;
    const SimdF32 = @Vector(simd_width, f32);

    var i: usize = 0;
    while (i + simd_width <= n) : (i += simd_width) {
        const av: SimdF32 = a[i..][0..simd_width].*;
        const bv: SimdF32 = b[i..][0..simd_width].*;
        a[i..][0..simd_width].* = av + bv;
    }
    while (i < n) : (i += 1) {
        a[i] += b[i];
    }
}

/// Normalize a vector to unit length in place. Returns the original norm.
pub fn normalize(v: []f32) f32 {
    const n = norm(v);
    if (n != 0) {
        scale(1.0 / n, v);
    }
    return n;
}

pub fn validateUnitVectorSet(vectors: *const Set) !void {
    for (0..vectors.count) |i| {
        const n = norm(vectors.atConst(i));
        if (@abs(n - 1.0) > 1e-3) return error.NonUnitVector;
    }
}

/// L2 squared distance between two vectors.
pub fn l2SquaredDistance(a: []const f32, b: []const f32) f32 {
    std.debug.assert(a.len == b.len);
    if (comptime x86.enabled) {
        if (a.len >= x86.min_dims and x86.hasAvx2()) return x86.kernels.antfly_vector_avx2_l2_squared(a.ptr, b.ptr, a.len);
    }
    return l2SquaredDistanceGeneric(a, b);
}

pub fn l2SquaredDistanceToQuery(query: []const f32, candidate: []const f32) f32 {
    return l2SquaredDistance(query, candidate);
}

fn l2SquaredDistanceGeneric(a: []const f32, b: []const f32) f32 {
    const n = a.len;
    const simd_width = 8;
    const SimdF32 = @Vector(simd_width, f32);

    var sum0: SimdF32 = @splat(0.0);
    var sum1: SimdF32 = @splat(0.0);
    var sum2: SimdF32 = @splat(0.0);
    var sum3: SimdF32 = @splat(0.0);
    var i: usize = 0;

    while (i + simd_width * 4 <= n) : (i += simd_width * 4) {
        const av0: SimdF32 = a[i..][0..simd_width].*;
        const bv0: SimdF32 = b[i..][0..simd_width].*;
        const av1: SimdF32 = a[i + simd_width ..][0..simd_width].*;
        const bv1: SimdF32 = b[i + simd_width ..][0..simd_width].*;
        const av2: SimdF32 = a[i + simd_width * 2 ..][0..simd_width].*;
        const bv2: SimdF32 = b[i + simd_width * 2 ..][0..simd_width].*;
        const av3: SimdF32 = a[i + simd_width * 3 ..][0..simd_width].*;
        const bv3: SimdF32 = b[i + simd_width * 3 ..][0..simd_width].*;
        const da0 = av0 - bv0;
        const da1 = av1 - bv1;
        const da2 = av2 - bv2;
        const da3 = av3 - bv3;
        sum0 += da0 * da0;
        sum1 += da1 * da1;
        sum2 += da2 * da2;
        sum3 += da3 * da3;
    }

    var sum = sum0 + sum1 + sum2 + sum3;
    while (i + simd_width <= n) : (i += simd_width) {
        const av: SimdF32 = a[i..][0..simd_width].*;
        const bv: SimdF32 = b[i..][0..simd_width].*;
        const diff = av - bv;
        sum += diff * diff;
    }

    var result: f32 = @reduce(.Add, sum);
    while (i < n) : (i += 1) {
        const diff = a[i] - b[i];
        result += diff * diff;
    }
    return @max(0.0, result);
}

pub fn batchL2SquaredDistance(query: []const f32, candidates: []const []const f32, distances: []f32) void {
    std.debug.assert(candidates.len <= distances.len);
    for (candidates, 0..) |candidate, i| {
        distances[i] = l2SquaredDistanceToQuery(query, candidate);
    }
}

/// Find min and max values in a vector.
pub fn minMax(v: []const f32) struct { min: f32, max: f32 } {
    if (v.len == 0) return .{ .min = 0, .max = 0 };

    const simd_width = 8;
    const SimdF32 = @Vector(simd_width, f32);
    var min_vec: SimdF32 = @splat(v[0]);
    var max_vec: SimdF32 = @splat(v[0]);
    var i: usize = 1;
    while (i + simd_width <= v.len) : (i += simd_width) {
        const values: SimdF32 = v[i..][0..simd_width].*;
        min_vec = @min(min_vec, values);
        max_vec = @max(max_vec, values);
    }

    var min_val: f32 = @reduce(.Min, min_vec);
    var max_val: f32 = @reduce(.Max, max_vec);
    while (i < v.len) : (i += 1) {
        const val = v[i];
        if (val < min_val) min_val = val;
        if (val > max_val) max_val = val;
    }

    return .{ .min = min_val, .max = max_val };
}

// --- Tests ---

test "dot product" {
    const a = [_]f32{ 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0 };
    const b = [_]f32{ 9.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0, 2.0, 1.0 };
    // 9+16+21+24+25+24+21+16+9 = 165
    try std.testing.expectApproxEqAbs(dot(&a, &b), 165.0, 1e-4);
}

test "norm" {
    const v = [_]f32{ 3.0, 4.0 };
    try std.testing.expectApproxEqAbs(norm(&v), 5.0, 1e-6);
}

test "subTo" {
    const a = [_]f32{ 5.0, 3.0, 1.0 };
    const b = [_]f32{ 1.0, 2.0, 3.0 };
    var dst: [3]f32 = undefined;
    subTo(&dst, &a, &b);
    try std.testing.expectApproxEqAbs(dst[0], 4.0, 1e-6);
    try std.testing.expectApproxEqAbs(dst[1], 1.0, 1e-6);
    try std.testing.expectApproxEqAbs(dst[2], -2.0, 1e-6);
}

test "minMax handles SIMD body and scalar tail" {
    const values = [_]f32{ 4, -2, 7, 3, 1, 9, -8, 5, 6, 11, -3, 2, 8, 0, 10, -1, 12, -4 };
    const result = minMax(&values);
    try std.testing.expectEqual(@as(f32, -8), result.min);
    try std.testing.expectEqual(@as(f32, 12), result.max);
}

test "distance conversion produces higher-is-better similarity scores" {
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), similarityFromDistance(0.0, .l2_squared), 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.25), similarityFromDistance(3.0, .l2_squared), 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.8), similarityFromDistance(0.2, .cosine), 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 2.5), similarityFromDistance(-2.5, .inner_product), 1e-6);

    inline for ([_]DistanceMetric{ .l2_squared, .inner_product, .cosine }) |metric| {
        try std.testing.expect(similarityFromDistance(0.25, metric) > similarityFromDistance(0.75, metric));
    }
}

test "scaled float16 distance matches decoded float32 distance" {
    var query: [35]f32 = undefined;
    var encoded: [35]f16 = undefined;
    var decoded: [35]f32 = undefined;
    const candidate_scale: f32 = 2.5;
    for (0..query.len) |i| {
        query[i] = @as(f32, @floatFromInt(i % 11)) * 0.125 - 0.5;
        encoded[i] = @floatCast(@as(f32, @floatFromInt(i % 7)) * 0.25 - 0.75);
        decoded[i] = @as(f32, @floatCast(encoded[i])) * candidate_scale;
    }

    inline for ([_]DistanceMetric{ .l2_squared, .inner_product, .cosine }) |metric| {
        const query_measure = switch (metric) {
            .l2_squared => dot(&query, &query),
            .inner_product => 0,
            .cosine => norm(&query),
        };
        try std.testing.expectApproxEqAbs(
            distanceToQuery(&query, query_measure, &decoded, metric),
            distanceToQueryF16(&query, query_measure, &encoded, candidate_scale, metric),
            1e-5,
        );
    }
}

test "random orthogonal transformer round trips" {
    const alloc = std.testing.allocator;
    var transformer = try RandomOrthogonalTransformer.init(alloc, .givens, 4, 42);
    defer transformer.deinit();

    const original = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    var transformed: [4]f32 = undefined;
    var restored: [4]f32 = undefined;

    _ = transformer.transform(&original, &transformed);
    _ = transformer.untransform(&transformed, &restored);

    for (original, restored) |expected, actual| {
        try std.testing.expectApproxEqAbs(expected, actual, 1e-4);
    }
}

test "exact projection screening guards cancellation in inner products" {
    var query: [128]f32 = undefined;
    var source: [128]f32 = undefined;
    var values: [128]f16 = undefined;
    var error_squared: f64 = 0;
    for (&query, &source, &values, 0..) |*q, *v, *half, i| {
        q.* = if (i % 2 == 0) 10_000 else -10_000;
        v.* = 100 + @as(f32, @floatFromInt(i % 7)) * 0.001;
        half.* = @floatCast(v.*);
        const delta = @as(f64, v.*) - @as(f64, @as(f32, half.*));
        error_squared += delta * delta;
    }
    const error_norm: f32 = @floatCast(@sqrt(error_squared) * 1.00001);
    const query_norm_upper = projectionQueryNormUpper(&query);
    const projection_distance = distanceToQueryF16(&query, 0, &values, 1, .inner_product);
    const bounded = certifiedDistanceToQueryF16(&query, 0, query_norm_upper, &values, 1, error_norm, 0, .inner_product);
    const exact = distanceToQuery(&query, 0, &source, .inner_product);
    try std.testing.expect(@abs(exact - projection_distance) <= bounded.error_bound);
    try std.testing.expect(projection_distance - bounded.error_bound <= exact);
}

test "exact projection screening contains authoritative scores across scales and metrics" {
    var random_state = std.Random.DefaultPrng.init(0xc37e_5ca1);
    const random = random_state.random();
    var query_storage: [3072]f32 = undefined;
    var source_storage: [3072]f32 = undefined;
    var values_storage: [3072]f16 = undefined;
    const dimensions = [_]usize{ 1, 7, 8, 15, 31, 32, 33, 40, 127, 128, 1536, 3072 };
    // Cartesian coverage: every dimension sees every scale and metric.
    for (dimensions) |dims| for ([_]f32{ 1e-12, 1, 1e12 }) |candidate_scale| {
        for (0..3) |_| {
            const query = query_storage[0..dims];
            const source = source_storage[0..dims];
            const values = values_storage[0..dims];
            var error_squared: f64 = 0;
            var decoded_squared: f64 = 0;
            for (query, source, values) |*q, *v, *half| {
                q.* = (random.float(f32) * 2 - 1) * candidate_scale;
                v.* = (random.float(f32) * 2 - 1) * candidate_scale;
                half.* = @floatCast(v.* / candidate_scale);
                const decoded: f32 = @as(f32, half.*) * candidate_scale;
                const delta = @as(f64, v.*) - decoded;
                error_squared += delta * delta;
                decoded_squared += @as(f64, decoded) * decoded;
            }
            const error_norm: f32 = @floatCast(@sqrt(error_squared) * 1.00001);
            const decoded_lower: f32 = @floatCast(@sqrt(decoded_squared) * 0.99999);
            const query_norm_upper = projectionQueryNormUpper(query);
            for ([_]DistanceMetric{ .inner_product, .cosine, .l2_squared }) |metric| {
                const measure: f32 = switch (metric) {
                    .inner_product => 0,
                    .cosine => norm(query),
                    .l2_squared => dot(query, query),
                };
                const bounded = certifiedDistanceToQueryF16(query, measure, query_norm_upper, values, candidate_scale, error_norm, decoded_lower, metric);
                const exact = distanceToQuery(query, measure, source, metric);
                try std.testing.expectEqual(distanceToQueryF16(query, measure, values, candidate_scale, metric), bounded.distance);
                try std.testing.expect(bounded.distance - bounded.error_bound <= exact);
                try std.testing.expect(exact <= bounded.distance + bounded.error_bound);
            }
        }
    };
}

test "exact projection screening declines unsafe magnitudes and degenerate norms" {
    const half = [_]f16{ 1, -1 };
    for ([_]DistanceMetric{ .inner_product, .cosine, .l2_squared }) |metric| {
        for ([_][2]f32{ .{ 0, 0 }, .{ 1e-30, -1e-30 } }) |query| {
            const measure: f32 = switch (metric) {
                .inner_product => 0,
                .cosine => norm(&query),
                .l2_squared => dot(&query, &query),
            };
            const bounded = certifiedDistanceToQueryF16(&query, measure, projectionQueryNormUpper(&query), &half, 1, 0, 1, metric);
            try std.testing.expectEqual(math.inf(f32), bounded.error_bound);
        }
        const query = [_]f32{ 1, 0 };
        for ([_]f32{ 1e-30, 1e30 }) |candidate_scale| {
            const bounded = certifiedDistanceToQueryF16(&query, 1, projectionQueryNormUpper(&query), &half, candidate_scale, 0, candidate_scale, metric);
            try std.testing.expectEqual(math.inf(f32), bounded.error_bound);
        }
        const invalid = certifiedDistanceToQueryF16(&query, 1, projectionQueryNormUpper(&query), &half, 1, math.nan(f32), 1, metric);
        try std.testing.expectEqual(math.inf(f32), invalid.error_bound);
    }
    const query = [_]f32{ 1, 0 };
    const near_zero = certifiedDistanceToQueryF16(&query, 1, projectionQueryNormUpper(&query), &half, 1e-20, 0, 1e-20, .cosine);
    try std.testing.expectEqual(math.inf(f32), near_zero.error_bound);
    // Even at ordinary magnitudes, normalization is uncertifiable when the
    // reconstruction error reaches the lower norm endpoint.
    const ambiguous = certifiedDistanceToQueryF16(&query, 1, projectionQueryNormUpper(&query), &half, 1, 1, 1, .cosine);
    try std.testing.expectEqual(math.inf(f32), ambiguous.error_bound);
}

test "vector kernels are bit-identical to the portable schedule" {
    var prng = std.Random.DefaultPrng.init(0x51d3);
    const random = prng.random();
    var a: [200]f32 = undefined;
    var b: [200]f32 = undefined;
    var half: [200]f16 = undefined;
    for (&a, &b, &half) |*x, *y, *h| {
        x.* = random.floatNorm(f32);
        y.* = random.floatNorm(f32);
        h.* = @floatCast(y.*);
    }
    const bits = struct {
        fn of(value: f32) u32 {
            return @bitCast(value);
        }
    }.of;
    for (1..a.len + 1) |n| {
        const query = a[0..n];
        try std.testing.expectEqual(bits(@import("antfly_tile").scoring.dot(query, b[0..n])), bits(dot(query, b[0..n])));
        try std.testing.expectEqual(bits(l2SquaredDistanceGeneric(query, b[0..n])), bits(l2SquaredDistance(query, b[0..n])));
        inline for ([_]DistanceMetric{ .l2_squared, .inner_product, .cosine }) |metric| inline for ([_]bool{ false, true }) |certify| {
            const expected = distanceToQueryF16Metric(query, 3.5, half[0..n], 1.25, metric, certify);
            const actual = scoreF16(query, 3.5, half[0..n], 1.25, metric, certify);
            try std.testing.expectEqual(bits(expected.distance), bits(actual.distance));
            try std.testing.expectEqual(bits(expected.norm_squared), bits(actual.norm_squared));
        };
    }
}
