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

//! Separately compiled AVX2/F16C/POPCNT object; only scalar and pointer ABI
//! crosses targets. `x86.enabled` is false for this target, so these calls
//! reach the shared sources directly.

const rabitq = @import("rabitq.zig");
const rabitq_ex = @import("rabitq_ex.zig");
const vec = @import("vector.zig");

fn bitProducts(codes: [*]const u64, width: usize, rows: [*]const usize, count: usize, planes: *const [4][*]const u64, products: [*]u32) callconv(.c) void {
    rabitq.bitProductRows(4, codes, width, rows[0..count], planes.*, products[0..count]);
}

fn dot(a: [*]const f32, b: [*]const f32, dims: usize) callconv(.c) f32 {
    return vec.dot(a[0..dims], b[0..dims]);
}

fn l2Squared(a: [*]const f32, b: [*]const f32, dims: usize) callconv(.c) f32 {
    return vec.l2SquaredDistance(a[0..dims], b[0..dims]);
}

fn f16Score(metric: u8, certify: bool, query: [*]const f32, query_measure: f32, candidate: [*]const f16, scale: f32, dims: usize, norm_squared: *f32) callconv(.c) f32 {
    const m: vec.DistanceMetric = @fromBackingInt(@intCast(metric));
    const score = switch (m) {
        inline else => |known| if (certify)
            vec.distanceToQueryF16Metric(query[0..dims], query_measure, candidate[0..dims], scale, known, true)
        else
            vec.distanceToQueryF16Metric(query[0..dims], query_measure, candidate[0..dims], scale, known, false),
    };
    norm_squared.* = score.norm_squared;
    return score.distance;
}

fn phasedDot(code: [*]const u8, code_bytes: usize, phase: [*]const f32, bits: u8) callconv(.c) f32 {
    return rabitq_ex.phasedDot(code[0..code_bytes], phase[0 .. code_bytes * (8 / bits)], bits);
}

comptime {
    @export(&bitProducts, .{ .name = "antfly_vector_avx2_bit_products", .visibility = .hidden });
    @export(&dot, .{ .name = "antfly_vector_avx2_dot", .visibility = .hidden });
    @export(&l2Squared, .{ .name = "antfly_vector_avx2_l2_squared", .visibility = .hidden });
    @export(&f16Score, .{ .name = "antfly_vector_avx2_f16_score", .visibility = .hidden });
    @export(&phasedDot, .{ .name = "antfly_vector_avx2_phased_dot", .visibility = .hidden });
}
