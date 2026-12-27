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

// Each SIMD group converts one immutable Q6_K row to Q4_0 and measures
// the residual against the *stored* half scale. Only greedy selection uses it.
kernel void antfly_q6_k_prepare_q4_bounds(
    device const uchar *weights [[buffer(0)]], device uchar *proxy [[buffer(1)]],
    device float2 *bounds [[buffer(2)]], constant uint &blocks [[buffer(3)]],
    ushort lane [[thread_index_in_simdgroup]], uint row [[threadgroup_position_in_grid]]) {
    const uint groups = blocks * 8u;
    float2 energy = 0.0f;
    for (uint g = lane; g < groups; g += 32u) {
        device const uchar *block = weights + (row * blocks + g / 8u) * 210u;
        const float scale = float(*reinterpret_cast<device const half *>(block + 208u));
        const uint section = (g / 4u) % 2u, quarter = g % 4u;
        float values[32], extreme = 0.0f;
        for (uint j = 0u; j < 32u; ++j) {
            const uint low = block[section * 64u + (quarter % 2u) * 32u + j];
            const uint high = block[128u + section * 32u + j];
            const uint q = ((low >> (quarter >= 2u ? 4u : 0u)) & 15u) | (((high >> (2u * quarter)) & 3u) << 4u);
            const int subscale = reinterpret_cast<device const char *>(block)[192u + 2u * (g % 8u) + j / 16u];
            values[j] = float(int(q) - 32) * float(subscale) * scale;
            if (abs(values[j]) > abs(extreme)) extreme = values[j];
        }
        device uchar *dst = proxy + (row * groups + g) * 18u;
        const half candidate_scale = half(-extreme * 0.125f);
        const half packed_scale = isfinite(candidate_scale) ? candidate_scale : half(0);
        *reinterpret_cast<device half *>(dst) = packed_scale;
        const float d = float(packed_scale);
        const float inv = isfinite(d) && d != 0.0f ? 1.0f / d : 0.0f;
        for (uint j = 0u; j < 16u; ++j) {
            uchar packed = 0;
            for (uint h = 0u; h < 2u; ++h) {
                const float v = values[j + 16u * h];
                const int q = isfinite(v) ? clamp(int(rint(v * inv)), -8, 7) : 0;
                packed |= uchar(uint(q + 8) << (4u * h));
                const float residual = v - float(q) * d;
                // Also cover cancellation in Q4_0's unsigned-nibble dot product.
                const float envelope = max(abs(v), 16.0f * abs(d));
                energy += float2(residual * residual, envelope * envelope);
            }
            dst[2u + j] = packed;
        }
    }
    energy = simd_sum(energy);
    if (lane == 0u) bounds[row] = sqrt(energy);
}

kernel void antfly_q6_k_argmax_seed(
    device const float *x [[buffer(0)]], device const uchar *weights [[buffer(1)]],
    device const uint *winner [[buffer(2)]], device float *limits [[buffer(3)]],
    constant antfly_metal_linear_params &p [[buffer(4)]], device const int *suppressed [[buffer(5)]],
    constant uint &count [[buffer(6)]], ushort lane [[thread_index_in_simdgroup]]) {
    const uint id = winner[0];
    float ss = 0.0f;
    for (uint j = lane; j < p.in_dim; j += 32u) ss += x[j] * x[j];
    ss = simd_sum(ss);
    if (lane == 0u) limits[1] = sqrt(ss);
    if (id >= p.out_dim) {
        if (lane == 0u) limits[0] = -INFINITY;
        return;
    }
    for (uint i = 0u; i < count; ++i) {
        if (id == uint(suppressed[i])) {
            if (lane == 0u) limits[0] = -INFINITY;
            return;
        }
    }
    antfly_q6_k_scalar_even_impl<1u, 0u, 1u>(x, weights + id * p.row_blocks * 210u, limits, p, nullptr, lane, 0, uint3(0));
}

kernel void antfly_q6_k_argmax_refine(
    device const float *x [[buffer(0)]], device const uchar *weights [[buffer(1)]],
    device float *scores [[buffer(2)]], device const float2 *bounds [[buffer(3)]],
    device const float *limits [[buffer(4)]], constant antfly_metal_linear_params &p [[buffer(5)]],
    ushort lane [[thread_index_in_simdgroup]], ushort sg [[simdgroup_index_in_threadgroup]],
    uint group [[threadgroup_position_in_grid]]) {
    const uint base = (group * 4u + uint(sg)) * 32u, id = base + lane;
    const float2 b = bounds[id];
    // Cauchy-Schwarz bounds the omitted dot. At width <= 2560, 0.002
    // exceeds the accumulated F32 error of both dots and both norm trees.
    // The absolute allowance covers underflow. Keep ties and unordered bounds.
    const float upper = scores[id] + limits[1] * (b.x + 0.002f * (b.x + b.y)) + 0.001f;
    const bool keep = !(upper < limits[0]);
    if (!keep) scores[id] = -INFINITY;
    uint survivors = simd_or(keep ? (1u << lane) : 0u);
    while (survivors != 0u) {
        const uint row = base + ctz(survivors);
        antfly_q6_k_scalar_even_impl<1u, 0u, 1u>(x, weights + row * p.row_blocks * 210u, scores + row, p, nullptr, lane, 0, uint3(0));
        survivors &= survivors - 1u;
    }
}

// Counts the rows the refine step kept for exact scores into the token's
// slot. Dispatched only when counting is on (ANTFLY_METAL_TRACE_Q6_SCREEN=1
// or a test).
kernel void antfly_q6_k_argmax_survivors(
    device const float *scores [[buffer(0)]], device atomic_uint *counts [[buffer(1)]],
    constant uint2 &slot_rows [[buffer(3)]],
    ushort lane [[thread_index_in_simdgroup]], uint group [[threadgroup_position_in_grid]]) {
    const uint id = group * 32u + lane;
    const bool kept = id < slot_rows.y && scores[id] != -INFINITY;
    const uint n = popcount(simd_or(kept ? (1u << lane) : 0u));
    if (lane == 0u && n != 0u) atomic_fetch_add_explicit(&counts[slot_rows.x], n, memory_order_relaxed);
}
