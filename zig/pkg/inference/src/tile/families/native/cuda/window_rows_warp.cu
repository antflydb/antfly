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

// Windowed row attention for sequences under 2,048 keys stays hand-written
// in the route: the generated `window_rows` description
// (tile/attention_unmasked.zig) is bit-identical and faster on long
// sequences (2.3x at 7,999 keys) but 3-4% slower on short unmasked ones (374
// keys) on the GB10. See docs/design/inference/attention-tile-descriptions.md.
// native-program:entry antfly_window_rows_warp_f32
// Four warps score independent keys. No block barrier inside the key loop.
// All reductions and activations remain FP32; no tensor-core narrowing.
template<unsigned int MaxSequence, bool CompactScores>
__device__ __forceinline__ void antfly_small_warp_attention_impl(float* dst, const float* q, const float* k, const float* v,
    const long long* mask, unsigned int batch, unsigned int seq,
    unsigned int heads, unsigned int dim, unsigned int radius, float* scores){
    const unsigned int row = blockIdx.x;
    if (row >= batch * seq * heads || seq == 0u || seq > MaxSequence ||
        (dim != 64u && dim != 128u) || blockDim.x != 128u) return;
    const unsigned int tid = threadIdx.x, lane = tid & 31u, warp = tid >> 5u;
    const unsigned int head = row % heads, qi = (row / heads) % seq;
    const unsigned int b = row / (heads * seq), hidden = heads * dim;
    const unsigned int base = (b * seq + qi) * hidden + head * dim;
    const unsigned int begin = qi > radius ? qi - radius : 0u;
    const unsigned int end = radius >= seq - 1u - qi ? seq : qi + radius + 1u;
    float query[4];
    #pragma unroll
    for (unsigned int j = 0; j < 4u; ++j)
        query[j] = lane + j * 32u < dim ? q[base + lane + j * 32u] : 0.0f;
    __shared__ float partial[4];
    __shared__ float maximum, denominator;
    for (unsigned int ki = begin + warp; ki < end; ki += 4u) {
        const bool valid = !mask || mask[b * seq + ki] != 0ll;
        float dot = 0.0f;
        if (valid) {
            const unsigned int kb = (b * seq + ki) * hidden + head * dim;
            #pragma unroll
            for (unsigned int j = 0; j < 4u; ++j)
                if (lane + j * 32u < dim) dot += query[j] * k[kb + lane + j * 32u];
        }
        for (unsigned int shift = 16u; shift; shift >>= 1u)
            dot += __shfl_down_sync(0xffffffffu, dot, shift);
        if (lane == 0u) scores[ki - (CompactScores ? begin : 0u)] = valid ? dot * rsqrtf((float)dim) : -INFINITY;
    }
    __syncthreads();
    float m = -INFINITY;
    for (unsigned int ki = begin + tid; ki < end; ki += 128u) m = fmaxf(m, scores[ki - (CompactScores ? begin : 0u)]);
    for (unsigned int shift = 16u; shift; shift >>= 1u)
        m = fmaxf(m, __shfl_down_sync(0xffffffffu, m, shift));
    if (lane == 0u) partial[warp] = m;
    __syncthreads();
    if (tid == 0u) maximum = fmaxf(fmaxf(partial[0], partial[1]), fmaxf(partial[2], partial[3]));
    __syncthreads();
    float sum = 0.0f;
    for (unsigned int ki = begin + tid; ki < end; ki += 128u) {
        float p = isfinite(maximum) ? expf(scores[ki - (CompactScores ? begin : 0u)] - maximum) : 0.0f;
        scores[ki - (CompactScores ? begin : 0u)] = p;
        sum += p;
    }
    for (unsigned int shift = 16u; shift; shift >>= 1u)
        sum += __shfl_down_sync(0xffffffffu, sum, shift);
    if (lane == 0u) partial[warp] = sum;
    __syncthreads();
    if (tid == 0u) denominator = (partial[0] + partial[1]) + (partial[2] + partial[3]);
    __syncthreads();
    if (tid < dim) {
        float acc = 0.0f;
        for (unsigned int ki = begin; ki < end; ++ki)
            acc += scores[ki - (CompactScores ? begin : 0u)] * v[(b * seq + ki) * hidden + head * dim + tid];
        dst[base + tid] = denominator > 0.0f ? acc / denominator : 0.0f;
    }
}

// Dynamic shared scores cover only the attended key window (at most 8192).
extern "C" __global__ void antfly_window_rows_warp_f32(
    float* dst, const float* q, const float* k, const float* v,
    const long long* mask, unsigned int batch, unsigned int seq,
    unsigned int heads, unsigned int dim, unsigned int radius
) {
    extern __shared__ float scores[];
    antfly_small_warp_attention_impl<8192u, true>(dst, q, k, v, mask, batch, seq, heads, dim, radius, scores);
}
