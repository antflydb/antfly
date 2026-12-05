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

// native-program:entry antfly_head_norm_bf16_simd32
struct HeadNormBf16Params {
    uint rows, heads, dim, position, log_floor, weighted, ordered;
    float clip, epsilon, log_alpha;
};

inline float antfly_ordered_head_factor(float4 x, uint dim, uint rows, float clip, float eps, uint lane) {
    #pragma clang fp contract(off)
    #pragma clang fp reassociate(off)
    float sum = 0.0f;
    if (clip == 0.0f && dim == 128u && rows >= 512u) {
        // Eight lanes reduce four contiguous values at a time in the batched mean.
        for (uint group = 0; group < 4; ++group)
            for (uint i = 0; i < 4; ++i) {
                const float v = simd_shuffle(x[group], (lane % 8u) * 4u + i);
                sum += v * v;
            }
        for (uint stride = 4; stride; stride >>= 1u)
            sum += simd_shuffle_down(sum, stride);
    } else {
        for (uint i = 0; i < 4; ++i) sum += x[i] * x[i];
        for (uint stride = 1; stride < 32u; stride *= 2u)
            sum += simd_shuffle_down(sum, stride);
    }
    sum = simd_broadcast(sum, 0);
    if (clip > 0) return min(1.0f, precise::divide(1.0f, precise::sqrt(sum) + eps) * clip);
    return precise::divide(1.0f, precise::sqrt(precise::divide(sum, float(dim)) + eps));
}

// Static depthwise convolution returns channels-first storage. The following
// head normalization reduces a strided dimension even after the logical transpose.
inline float antfly_strided_head_factor(float4 x, float clip, float eps, uint lane) {
    #pragma clang fp contract(off)
    #pragma clang fp reassociate(off)
    if (clip > 0.0f) {
        float4 sums = x * x;
        for (uint stride = 1; stride < 32u; stride *= 2u)
            sums += simd_shuffle_down(sums, stride);
        sums = simd_broadcast(sums, 0);
        const float norm = precise::sqrt((sums.x + sums.y) + (sums.z + sums.w));
        return min(1.0f, precise::divide(1.0f, norm + eps) * clip);
    }
    // The strided mean assigns eight adjacent squares to each logical
    // worker, then combines the sixteen partial sums in adjacent pairs.
    float sum = 0.0f;
    for (uint i = 0; i < 8; ++i) {
        const float4 sample = simd_shuffle(x, (lane % 4u) * 8u + i);
        const float v = sample[(lane % 16u) / 4u];
        sum += v * v;
    }
    for (uint stride = 1; stride < 16u; stride *= 2u)
        sum += simd_shuffle_down(sum, stride);
    return precise::divide(1.f, precise::sqrt(simd_broadcast(sum, 0) / 128.f + eps));
}

kernel void antfly_head_norm_bf16_simd32(
    device const bfloat *input [[buffer(0)]],
    device const bfloat *gamma [[buffer(1)]],
    device bfloat *output [[buffer(2)]],
    constant HeadNormBf16Params &p [[buffer(3)]],
    uint row_head [[threadgroup_position_in_grid]],
    uint lane [[thread_index_in_simdgroup]]
) {
    const ulong base = ulong(row_head) * p.dim;
    const ulong gamma_base = ulong(row_head % p.heads) * p.dim;
    float4 values = 0.0f;
    float square = 0.0f;
    for (uint i = 0u; i < 4u; ++i) {
        const uint d = i * 32u + lane;
        if (d >= p.dim) continue;
        const float value = float(input[base + d]);
        values[i] = p.weighted ? value * float(gamma[gamma_base + d]) : value;
        square = fma(values[i], values[i], square);
    }
    for (uint delta = 16u; delta != 0u; delta >>= 1u)
        square += simd_shuffle_down(square, delta);
    square = simd_broadcast(square, 0);
    const float factor = p.ordered ? antfly_ordered_head_factor(values, p.dim, p.rows * p.heads, p.clip, p.epsilon, lane) : p.clip > 0.0f ? min(1.0f, p.clip / (sqrt(square) + p.epsilon))
                                       : rsqrt(square / float(p.dim) + p.epsilon);
    const uint absolute = p.position + row_head / p.heads + 1u;
    const float tau = p.log_floor != 0u && absolute > p.log_floor
        ? 1.0f + p.log_alpha * log(float(absolute) / float(p.log_floor)) : 1.0f;
    for (uint i = 0u; i < 4u; ++i) {
        const uint d = i * 32u + lane;
        if (d >= p.dim) continue;
        const bfloat rounded = bfloat(values[i] * factor);
        output[base + d] = tau == 1.0f ? rounded : bfloat(float(rounded) * tau);
    }
}
