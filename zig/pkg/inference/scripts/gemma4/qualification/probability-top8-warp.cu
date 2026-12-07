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

#include <cuda_runtime.h>

// Qualification entry point. One block owns a row of 128 softmax probabilities.
// The output interleaves expert IDs and normalized FP32 weight bits.
extern "C" __global__ void probability_top8_f32_128(
    const float *probabilities, uint2 *routes) {
    __shared__ float scores[128];
    __shared__ unsigned ranked[8], gathered[8];
    const unsigned id = threadIdx.x;
    const float value = probabilities[blockIdx.x * 128u + id];
    scores[id] = value;
    const bool invalid = __syncthreads_or(!isfinite(value) || value < 0.f);
    if (invalid) {
        if (id < 8) routes[blockIdx.x * 8u + id] = make_uint2(128u, 0u);
        return;
    }
    // Only the best eight ranks matter. Equal probabilities at the cutoff
    // enter in expert-ID order, including on completely flat rows.
    unsigned rank = 0;
    for (unsigned peer = 0; peer < 128 && rank < 8; ++peer) {
        const float candidate = scores[peer];
        rank += candidate > value || (candidate == value && peer < id);
    }
    if (rank < 8) ranked[rank] = id;
    __syncthreads();
    if (id >= 32) return;
    if (id < 8) {
        const unsigned expert = ranked[id];
        const float cutoff = scores[ranked[7]];
        const bool tied = scores[expert] == cutoff;
        unsigned slot = 0;
        for (unsigned i = 0; i < 8; ++i) {
            const unsigned other = ranked[i];
            const bool other_tied = scores[other] == cutoff;
            slot += (other_tied < tied) || (other_tied == tied && other < expert);
        }
        gathered[slot] = expert;
    }
    __syncwarp();
    unsigned expert = id < 8 ? gathered[id] : 128u;
    // The upstream CUDA network swaps equal valid scores on descending
    // stages. Preserve those swaps and the original 32-lane padding.
    #pragma unroll
    for (unsigned span = 2; span <= 32; span *= 2) {
        #pragma unroll
        for (unsigned stride = span / 2; stride; stride /= 2) {
            const unsigned peer = __shfl_xor_sync(0xffffffffu, expert, stride);
            const unsigned left = (id & stride) ? peer : expert;
            const unsigned right = (id & stride) ? expert : peer;
            const bool left_first = right == 128u || (left != 128u && scores[left] > scores[right]);
            if (left_first != ((id & span) == 0u)) expert = peer;
        }
    }
    const float selected = id < 8 ? scores[expert] : 0.f;
    float sum = selected;
    #pragma unroll
    for (unsigned stride = 4; stride; stride /= 2)
        sum = __fadd_rn(sum, __shfl_down_sync(0xffffffffu, sum, stride));
    const float total = __shfl_sync(0xffffffffu, sum, 0);
    if (id < 8)
        routes[blockIdx.x * 8u + id] = total > 0.f
            ? make_uint2(expert, __float_as_uint(__fdiv_rn(selected, total)))
            : make_uint2(128u, 0u);
}
