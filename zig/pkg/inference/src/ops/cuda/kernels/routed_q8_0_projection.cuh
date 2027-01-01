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

#pragma once

#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include <stdint.h>

extern "C" __global__ void __launch_bounds__(128) antfly_routed_q8_0_projection_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* input, const int8_t* values, const __half* scales,
    const uint32_t* expert_ids, unsigned k, unsigned n, unsigned experts, unsigned repeat
) {
    const unsigned lane = threadIdx.x % 32;
    const unsigned column = blockIdx.x * 4 + threadIdx.x / 32;
    const unsigned route = blockIdx.y;
    if (column >= n) return;
    const unsigned expert = expert_ids[route];
    float total = 0.0f;
    if (expert < experts) {
        const size_t weight_row = (size_t)expert * n + column;
        const uint4* codes = reinterpret_cast<const uint4*>(values + weight_row * k);
        const __half* row_scales = scales + weight_row * (k / 32);
        const uint4* x = reinterpret_cast<const uint4*>(input + (size_t)(route / repeat) * k);
        for (unsigned block = lane; block < k / 32; block += 32) {
            const uint4 c0 = __ldg(codes + 2 * block), c1 = __ldg(codes + 2 * block + 1);
            const uint32_t c[8] = {c0.x, c0.y, c0.z, c0.w, c1.x, c1.y, c1.z, c1.w};
            float sum = 0.0f;
            #pragma unroll
            for (unsigned v = 0; v < 4; ++v) {
                const uint4 a = __ldg(x + 4 * block + v);
                const uint32_t w[4] = {a.x, a.y, a.z, a.w};
                #pragma unroll
                for (unsigned i = 0; i < 8; ++i) {
                    const float activation = __uint_as_float(i % 2 == 0 ? w[i / 2] << 16 : w[i / 2] & 0xffff0000u);
                    const unsigned index = v * 8 + i;
                    const float code = static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(c[index / 4] >> (8 * (index % 4)))));
                    sum = __fmaf_rn(activation, code, sum);
                }
            }
            total = __fmaf_rn(__half2float(__ldg(row_scales + block)), sum, total);
        }
    }
    #pragma unroll
    for (unsigned offset = 16; offset; offset >>= 1) total += __shfl_xor_sync(0xffffffffu, total, offset);
    if (lane == 0) out[(size_t)route * n + column] = __float2bfloat16_rn(total);
}
