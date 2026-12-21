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

//! SIMD-accelerated primitives for RaBitQ vector quantization.
//!
//! RaBitQ is a 1-bit quantization algorithm for high-dimensional vectors that provides:
//!   - Compact representation (1 bit per dimension)
//!   - Theoretical error bounds for approximate nearest neighbor search
//!   - Fast distance estimation via weighted popcount operations
//!
//! Reference: "RaBitQ: Quantizing High-Dimensional Vectors with a Theoretical Error Bound
//! for Approximate Nearest Neighbor Search" by Jianyang Gao & Cheng Long.
//! URL: https://arxiv.org/pdf/2405.12497

const std = @import("std");
const builtin = @import("builtin");
const math = std.math;
const x86 = @import("x86.zig");

// SIMD vector width: 4 u64s = 256 bits (matches AVX2 / 2x NEON).
const simd_width = 4;
const SimdU64 = @Vector(simd_width, u64);
const ArmU64x2 = @Vector(2, u64);
const ArmU8x16 = @Vector(16, u8);
const SimdF32x8 = @Vector(8, f32);

inline fn armMaskedPopCount128(code: ArmU64x2, query: ArmU64x2) u32 {
    const bytes: ArmU8x16 = @bitCast(code & query);
    const counts: ArmU8x16 = @popCount(bytes);
    const wide_counts: @Vector(16, u16) = @intCast(counts);
    // Widen before reduction because vector integer reduction uses wrapping
    // lane arithmetic. LLVM still lowers this to AArch64 CNT plus a widening
    // horizontal sum; reducing u64 lanes produces a much longer sequence.
    return @reduce(.Add, wide_counts);
}

fn bitProductAarch64(code: []const u64, q1: []const u64, q2: []const u64, q3: []const u64, q4: []const u64) u32 {
    var sum1: u32 = 0;
    var sum2: u32 = 0;
    var sum4: u32 = 0;
    var sum8: u32 = 0;
    var i: usize = 0;
    while (i + 2 <= code.len) : (i += 2) {
        const code_vec: ArmU64x2 = code[i..][0..2].*;
        sum1 += armMaskedPopCount128(code_vec, q1[i..][0..2].*);
        sum2 += armMaskedPopCount128(code_vec, q2[i..][0..2].*);
        sum4 += armMaskedPopCount128(code_vec, q3[i..][0..2].*);
        sum8 += armMaskedPopCount128(code_vec, q4[i..][0..2].*);
    }
    if (i < code.len) {
        sum1 += @popCount(code[i] & q1[i]);
        sum2 += @popCount(code[i] & q2[i]);
        sum4 += @popCount(code[i] & q3[i]);
        sum8 += @popCount(code[i] & q4[i]);
    }
    return sum1 + (sum2 << 1) + (sum4 << 2) + (sum8 << 3);
}

/// Computes the weighted bit product used in RaBitQ distance estimation.
///
/// result = 1*popcount(code & q1) + 2*popcount(code & q2) +
///          4*popcount(code & q3) + 8*popcount(code & q4)
///
/// This is the hot-path operation in RaBitQ search, called for every candidate vector.
pub fn bitProduct(code: []const u64, q1: []const u64, q2: []const u64, q3: []const u64, q4: []const u64) u32 {
    const n = code.len;
    if (n == 0) return 0;
    if (comptime builtin.cpu.arch == .aarch64) return bitProductAarch64(code, q1, q2, q3, q4);

    var sum1: u64 = 0;
    var sum2: u64 = 0;
    var sum4: u64 = 0;
    var sum8: u64 = 0;

    // Process 4x SIMD vectors at a time (16 u64s per iteration on 256-bit SIMD).
    const stride = simd_width * 4;
    var i: usize = 0;

    while (i + stride <= n) : (i += stride) {
        inline for (0..4) |k| {
            const off = i + k * simd_width;
            const code_vec: SimdU64 = code[off..][0..simd_width].*;
            const q1_vec: SimdU64 = q1[off..][0..simd_width].*;
            const q2_vec: SimdU64 = q2[off..][0..simd_width].*;
            const q3_vec: SimdU64 = q3[off..][0..simd_width].*;
            const q4_vec: SimdU64 = q4[off..][0..simd_width].*;

            sum1 += reduceSum(popCount(code_vec & q1_vec));
            sum2 += reduceSum(popCount(code_vec & q2_vec));
            sum4 += reduceSum(popCount(code_vec & q3_vec));
            sum8 += reduceSum(popCount(code_vec & q4_vec));
        }
    }

    // Process remaining full SIMD vectors one at a time.
    while (i + simd_width <= n) : (i += simd_width) {
        const code_vec: SimdU64 = code[i..][0..simd_width].*;
        const q1_vec: SimdU64 = q1[i..][0..simd_width].*;
        const q2_vec: SimdU64 = q2[i..][0..simd_width].*;
        const q3_vec: SimdU64 = q3[i..][0..simd_width].*;
        const q4_vec: SimdU64 = q4[i..][0..simd_width].*;

        sum1 += reduceSum(popCount(code_vec & q1_vec));
        sum2 += reduceSum(popCount(code_vec & q2_vec));
        sum4 += reduceSum(popCount(code_vec & q3_vec));
        sum8 += reduceSum(popCount(code_vec & q4_vec));
    }

    // Scalar tail.
    while (i < n) : (i += 1) {
        sum1 += @popCount(code[i] & q1[i]);
        sum2 += @popCount(code[i] & q2[i]);
        sum4 += @popCount(code[i] & q3[i]);
        sum8 += @popCount(code[i] & q4[i]);
    }

    return @intCast(sum1 + (sum2 << 1) + (sum4 << 2) + (sum8 << 3));
}

/// `bitProduct` of each listed row of a row-major code matrix. One call covers
/// a batch so that runtime kernel selection stays outside the row loop.
pub fn bitProducts(codes: []const u64, width: usize, rows: []const usize, planes: [4][]const u64, products: []u32) void {
    std.debug.assert(products.len == rows.len);
    if (rows.len == 0) return;
    if (std.debug.runtime_safety) {
        for (planes) |plane| std.debug.assert(plane.len == width);
        for (rows) |row| std.debug.assert((row + 1) * width <= codes.len);
    }
    if (comptime x86.enabled) {
        const pointers = [4][*]const u64{ planes[0].ptr, planes[1].ptr, planes[2].ptr, planes[3].ptr };
        switch (x86.level()) {
            .avx512 => return x86.kernels.antfly_vector_avx512_bit_products(codes.ptr, width, rows.ptr, rows.len, &pointers, products.ptr),
            .avx2 => return x86.kernels.antfly_vector_avx2_bit_products(codes.ptr, width, rows.ptr, rows.len, &pointers, products.ptr),
            .portable => {},
        }
    }
    for (rows, products) |row, *product|
        product.* = bitProduct(codes[row * width ..][0..width], planes[0], planes[1], planes[2], planes[3]);
}

/// `bitProducts` for targets with a hardware or byte-shuffle vector popcount:
/// weighted counts stay in `lanes` accumulators and reduce once per row.
pub fn bitProductRows(comptime lanes: usize, codes: [*]const u64, width: usize, rows: []const usize, planes: [4][*]const u64, products: []u32) void {
    comptime std.debug.assert(lanes == 4 or lanes == 8);
    for (rows, products) |row, *product| {
        const code = codes[row * width ..][0..width];
        var total: u64 = 0;
        var i: usize = 0;
        inline for (if (lanes == 8) .{ 8, 4 } else .{4}) |n| {
            const V = @Vector(n, u64);
            var sum: V = @splat(0);
            while (i + n <= width) : (i += n) {
                const word: V = code[i..][0..n].*;
                inline for (0..4) |bit| {
                    const plane: V = planes[bit][i..][0..n].*;
                    sum += @as(V, @popCount(word & plane)) << @splat(bit);
                }
            }
            total += @reduce(.Add, sum);
        }
        while (i < width) : (i += 1) {
            inline for (0..4) |bit| total += @as(u64, @popCount(code[i] & planes[bit][i])) << bit;
        }
        product.* = @intCast(total);
    }
}

/// Quantizes unit vectors into 1-bit codes.
///
/// For each input unit vector, this function:
///  1. Extracts sign bits (1 for positive/zero, 0 for negative)
///  2. Packs bits into uint64 codes (MSB-first within each uint64)
///  3. Computes the dot product between the unit vector and its quantized form
///  4. Counts the number of 1-bits in the code
///
/// The dot_products output contains 1/<o̅,o> (inverted) for use in distance estimation.
/// If the dot product is zero (vector equals centroid), dot_products[i] is set to 0.
pub fn quantizeVectors(
    unit_vectors: []const f32,
    codes: []u64,
    dot_products: []f32,
    code_counts: []u32,
    sqrt_dims_inv: f32,
    count: usize,
    dims: usize,
    width: usize,
) void {
    const neg_sqrt_dims_inv = -sqrt_dims_inv;

    for (0..count) |vi| {
        const vec = unit_vectors[vi * dims .. (vi + 1) * dims];
        const code = codes[vi * width .. (vi + 1) * width];

        var dot_product: f64 = 0;
        var code_bits: u64 = 0;
        var code_count: u32 = 0;
        var code_idx: usize = 0;
        var bit_pos: usize = 0;

        // Process SIMD-width f32 chunks.
        var dim: usize = 0;
        while (dim + 8 <= dims) : (dim += 8) {
            const chunk = vec[dim..][0..8];
            const vec_data: SimdF32x8 = chunk.*;
            const zero_vec: SimdF32x8 = @splat(0.0);
            const pos_mult: SimdF32x8 = @splat(sqrt_dims_inv);
            const neg_mult: SimdF32x8 = @splat(neg_sqrt_dims_inv);

            // Select multiplier based on sign: negative elements get negated multiplier.
            const neg_mask = vec_data < zero_vec;
            const mult_vec = @select(f32, neg_mask, neg_mult, pos_mult);
            const prod_vec = vec_data * mult_vec;
            dot_product += @as(f64, @reduce(.Add, prod_vec));

            // Extract sign bits and pack into code.
            inline for (0..8) |j| {
                const sign_bit = getSignBit(vec_data[j]);
                code_bits = (code_bits << 1) | @as(u64, 1 - sign_bit);
                bit_pos += 1;

                if (bit_pos == 64) {
                    code[code_idx] = code_bits;
                    code_count += @popCount(code_bits);
                    code_idx += 1;
                    code_bits = 0;
                    bit_pos = 0;
                }
            }
        }

        // Scalar tail for remaining dimensions.
        while (dim < dims) : (dim += 1) {
            const element = vec[dim];
            const sign_bit = getSignBit(element);

            const mult: f32 = if (sign_bit == 1) neg_sqrt_dims_inv else sqrt_dims_inv;
            dot_product += @as(f64, element) * @as(f64, mult);

            code_bits = (code_bits << 1) | @as(u64, 1 - sign_bit);
            bit_pos += 1;

            if (bit_pos == 64) {
                code[code_idx] = code_bits;
                code_count += @popCount(code_bits);
                code_idx += 1;
                code_bits = 0;
                bit_pos = 0;
            }
        }

        // Handle remaining bits - shift to MSB positions.
        if (bit_pos > 0) {
            const shift: u6 = @intCast(64 - bit_pos);
            code_bits = code_bits << shift;
            code[code_idx] = code_bits;
            code_count += @popCount(code_bits);
        }

        // Store results.
        code_counts[vi] = code_count;
        dot_products[vi] = if (dot_product != 0) @floatCast(1.0 / dot_product) else 0;
    }
}

/// Returns the number of uint64s needed to store a code for the given dimensions.
/// This is ⌈dims/64⌉.
pub fn codeWidth(dims: usize) usize {
    return (dims + 63) / 64;
}

/// Returns a float32 with the magnitude of x and a sign that is the product
/// of the signs of x and y.
pub fn multiplySigns(x: f32, y: f32) f32 {
    const sign_mask: u32 = 1 << 31;
    const x_bits = @as(u32, @bitCast(x));
    const y_bits = @as(u32, @bitCast(y));
    return @bitCast(x_bits ^ (y_bits & sign_mask));
}

// --- Internal helpers ---

/// Returns 1 if the float is negative (including -0), 0 otherwise.
inline fn getSignBit(f: f32) u32 {
    return @as(u32, @bitCast(f)) >> 31;
}

/// SIMD popcount on a vector of u64.
inline fn popCount(v: SimdU64) SimdU64 {
    return @popCount(v);
}

/// Horizontal sum of a SIMD u64 vector.
inline fn reduceSum(v: SimdU64) u64 {
    return @reduce(.Add, v);
}

// --- Tests ---

test "codeWidth" {
    const expect = std.testing.expect;
    try expect(codeWidth(64) == 1);
    try expect(codeWidth(128) == 2);
    try expect(codeWidth(384) == 6);
    try expect(codeWidth(512) == 8);
    try expect(codeWidth(1) == 1);
    try expect(codeWidth(65) == 2);
}

test "getSignBit" {
    const expect = std.testing.expect;
    try expect(getSignBit(1.0) == 0);
    try expect(getSignBit(0.0) == 0);
    try expect(getSignBit(-1.0) == 1);
    try expect(getSignBit(-0.0) == 1);
}

test "multiplySigns" {
    const expectApprox = std.testing.expectApproxEqAbs;
    try expectApprox(multiplySigns(3.0, 1.0), 3.0, 1e-6);
    try expectApprox(multiplySigns(3.0, -1.0), -3.0, 1e-6);
    try expectApprox(multiplySigns(-3.0, -1.0), 3.0, 1e-6);
    try expectApprox(multiplySigns(-3.0, 1.0), -3.0, 1e-6);
}

test "bitProduct basic" {
    const expect = std.testing.expect;

    // All zeros.
    {
        const code = [_]u64{0};
        const q1 = [_]u64{0};
        const q2 = [_]u64{0};
        const q3 = [_]u64{0};
        const q4 = [_]u64{0};
        try expect(bitProduct(&code, &q1, &q2, &q3, &q4) == 0);
    }

    // All ones, single element.
    {
        const all_ones = ~@as(u64, 0);
        const code = [_]u64{all_ones};
        const q1 = [_]u64{all_ones};
        const q2 = [_]u64{all_ones};
        const q3 = [_]u64{all_ones};
        const q4 = [_]u64{all_ones};
        // 1*64 + 2*64 + 4*64 + 8*64 = 64*(1+2+4+8) = 64*15 = 960
        try expect(bitProduct(&code, &q1, &q2, &q3, &q4) == 960);
    }

    // Only q1 has bits set.
    {
        const all_ones = ~@as(u64, 0);
        const code = [_]u64{all_ones};
        const q1 = [_]u64{all_ones};
        const q2 = [_]u64{0};
        const q3 = [_]u64{0};
        const q4 = [_]u64{0};
        // 1*64 = 64
        try expect(bitProduct(&code, &q1, &q2, &q3, &q4) == 64);
    }

    // Empty slices.
    {
        const empty: []const u64 = &.{};
        try expect(bitProduct(empty, empty, empty, empty, empty) == 0);
    }
}

test "bitProduct multi-element with SIMD" {
    const expect = std.testing.expect;

    // 8 elements (exercises the SIMD path for width=4).
    const all_ones = ~@as(u64, 0);
    var code: [8]u64 = undefined;
    var q1: [8]u64 = undefined;
    var q2: [8]u64 = undefined;
    var q3: [8]u64 = undefined;
    var q4: [8]u64 = undefined;

    for (0..8) |j| {
        code[j] = all_ones;
        q1[j] = all_ones;
        q2[j] = all_ones;
        q3[j] = all_ones;
        q4[j] = all_ones;
    }

    // 8 * 64 * 15 = 7680
    try expect(bitProduct(&code, &q1, &q2, &q3, &q4) == 7680);
}

test "bitProduct selective bits" {
    const expect = std.testing.expect;

    // Only bottom bit set in code and q1.
    const code = [_]u64{1};
    const q1 = [_]u64{1};
    const q2 = [_]u64{0};
    const q3 = [_]u64{0};
    const q4 = [_]u64{0};
    // popcount(1 & 1) = 1, weight 1 => 1
    try expect(bitProduct(&code, &q1, &q2, &q3, &q4) == 1);
}

test "bitProduct matches scalar across code widths" {
    var prng = std.Random.DefaultPrng.init(0x5241_4249_5451);
    const random = prng.random();
    var code: [33]u64 = undefined;
    var q1: [33]u64 = undefined;
    var q2: [33]u64 = undefined;
    var q3: [33]u64 = undefined;
    var q4: [33]u64 = undefined;
    for (0..33) |width| {
        var expected: u32 = 0;
        for (0..width) |i| {
            code[i] = random.int(u64);
            q1[i] = random.int(u64);
            q2[i] = random.int(u64);
            q3[i] = random.int(u64);
            q4[i] = random.int(u64);
            expected += @popCount(code[i] & q1[i]);
            expected += @as(u32, @popCount(code[i] & q2[i])) << 1;
            expected += @as(u32, @popCount(code[i] & q3[i])) << 2;
            expected += @as(u32, @popCount(code[i] & q4[i])) << 3;
        }
        try std.testing.expectEqual(
            expected,
            bitProduct(code[0..width], q1[0..width], q2[0..width], q3[0..width], q4[0..width]),
        );
    }
}

test "quantizeVectors single positive vector" {
    const expectApprox = std.testing.expectApproxEqAbs;
    const expect = std.testing.expect;

    const dims = 64;
    const width = comptime codeWidth(dims);
    const count = 1;
    const sqrt_dims_inv: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(dims)));

    // All-positive unit vector (uniform).
    var unit_vec: [dims]f32 = undefined;
    const val: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(dims)));
    for (&unit_vec) |*v| v.* = val;

    var codes: [width]u64 = undefined;
    var dot_products: [count]f32 = undefined;
    var code_counts: [count]u32 = undefined;

    quantizeVectors(&unit_vec, &codes, &dot_products, &code_counts, sqrt_dims_inv, count, dims, width);

    // All positive => all bits should be 1.
    try expect(codes[0] == ~@as(u64, 0));
    // Code count should be 64.
    try expect(code_counts[0] == 64);
    // Dot product should be 1/dot where dot = sum(val * sqrt_dims_inv) = dims * val * sqrt_dims_inv
    // = 64 * (1/8) * (1/8) = 1.0, so inverted = 1.0
    try expectApprox(dot_products[0], 1.0, 0.01);
}

test "quantizeVectors single negative vector" {
    const expect = std.testing.expect;

    const dims = 64;
    const width = comptime codeWidth(dims);
    const count = 1;
    const sqrt_dims_inv: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(dims)));

    // All-negative unit vector.
    var unit_vec: [dims]f32 = undefined;
    const val: f32 = -1.0 / @sqrt(@as(f32, @floatFromInt(dims)));
    for (&unit_vec) |*v| v.* = val;

    var codes: [width]u64 = undefined;
    var dot_products: [count]f32 = undefined;
    var code_counts: [count]u32 = undefined;

    quantizeVectors(&unit_vec, &codes, &dot_products, &code_counts, sqrt_dims_inv, count, dims, width);

    // All negative => all bits should be 0.
    try expect(codes[0] == 0);
    // Code count should be 0.
    try expect(code_counts[0] == 0);
}

test "quantizeVectors 384 dims" {
    // Exercises SIMD + scalar tail with typical embedding dimensions.
    const dims = 384;
    const width = comptime codeWidth(dims);
    const count = 1;
    const sqrt_dims_inv: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(dims)));

    // Alternating positive/negative.
    var unit_vec: [dims]f32 = undefined;
    const mag: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(dims)));
    for (0..dims) |j| {
        unit_vec[j] = if (j % 2 == 0) mag else -mag;
    }

    var codes: [width]u64 = undefined;
    var dot_products: [count]f32 = undefined;
    var code_counts: [count]u32 = undefined;

    quantizeVectors(&unit_vec, &codes, &dot_products, &code_counts, sqrt_dims_inv, count, dims, width);

    // Half positive, half negative => 192 bits set.
    const expect = std.testing.expect;
    try expect(code_counts[0] == 192);
}

test "bitProducts matches bitProduct for every width, row list and kernel" {
    const max_width = 27;
    const count = 9;
    var prng = std.Random.DefaultPrng.init(0xb17);
    var codes: [max_width * count]u64 = undefined;
    var plane_words: [4][max_width]u64 = undefined;
    prng.fill(std.mem.sliceAsBytes(&codes));
    prng.fill(std.mem.sliceAsBytes(&plane_words));
    // Saturated rows and planes reach the largest possible product.
    @memset(codes[0..max_width], std.math.maxInt(u64));
    const rows = [_]usize{ 0, 1, 3, 4, 8 };
    for ([_]bool{ false, true }) |saturated| {
        if (saturated) for (&plane_words) |*plane| @memset(plane, std.math.maxInt(u64));
        for (1..max_width + 1) |width| {
            const planes = [4][]const u64{ plane_words[0][0..width], plane_words[1][0..width], plane_words[2][0..width], plane_words[3][0..width] };
            const pointers = [4][*]const u64{ planes[0].ptr, planes[1].ptr, planes[2].ptr, planes[3].ptr };
            var expected: [rows.len]u32 = undefined;
            for (rows, &expected) |row, *out| out.* = bitProduct(codes[row * width ..][0..width], planes[0], planes[1], planes[2], planes[3]);
            var actual: [rows.len]u32 = undefined;
            bitProducts(codes[0 .. count * width], width, &rows, planes, &actual);
            try std.testing.expectEqual(expected, actual);
            inline for (.{ 4, 8 }) |lanes| {
                bitProductRows(lanes, &codes, width, &rows, pointers, &actual);
                try std.testing.expectEqual(expected, actual);
            }
            if (comptime x86.enabled) {
                if (x86.hasAvx2()) {
                    x86.kernels.antfly_vector_avx2_bit_products(&codes, width, &rows, rows.len, &pointers, &actual);
                    try std.testing.expectEqual(expected, actual);
                }
            }
        }
    }
}
