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
#include "block_scaled_weight_decode_bf16.cuh"

namespace {

// Expand a bounded group of frozen experts for a BF16 grouped GEMM.
// Each thread writes four adjacent coefficients in the GEMM's row order.
template<bool FP4, bool SplitPairs>
__global__ void decode_weights(
    __nv_bfloat162* output, const uint8_t* values, const uint8_t* scales,
    const float* outer, const int* offsets, int first_row, unsigned rows, unsigned columns
) {
    const unsigned index = (blockIdx.x * blockDim.x + threadIdx.x) * 4;
    if (index >= rows * columns) return;
    const unsigned expert = blockIdx.y;
    if (offsets && offsets[expert] == (expert ? offsets[expert - 1] : first_row)) return;
    const unsigned base = expert * rows * columns;
    const unsigned source = base + antfly_packed_weight_index(index, rows, columns, SplitPairs);
    const float expert_scale = FP4 ? outer[expert] : 1.0f;
    antfly_decode_weight_fragment_bf16<FP4>(output, values, scales, base + index, source, expert_scale);
}

} // namespace

extern "C" int antfly_block_scaled_weight_decode_bf16(
    __nv_bfloat162* output, const uint8_t* values, const uint8_t* scales, const float* outer,
    const int* offsets, int first_row, unsigned experts, unsigned rows, unsigned columns,
    int split_pairs, cudaStream_t stream
) {
    if (experts == 0 || rows == 0 || columns == 0 || columns % 32 || (split_pairs && rows % 2)) {
        return cudaErrorInvalidValue;
    }
    constexpr unsigned threads = 256;
    const dim3 grid((rows * columns + threads * 4 - 1) / (threads * 4), experts);
    if (outer) {
        if (split_pairs) decode_weights<true, true><<<grid, threads, 0, stream>>>(output, values, scales, outer, offsets, first_row, rows, columns);
        else decode_weights<true, false><<<grid, threads, 0, stream>>>(output, values, scales, outer, offsets, first_row, rows, columns);
    } else {
        if (split_pairs) decode_weights<false, true><<<grid, threads, 0, stream>>>(output, values, scales, outer, offsets, first_row, rows, columns);
        else decode_weights<false, false><<<grid, threads, 0, stream>>>(output, values, scales, outer, offsets, first_row, rows, columns);
    }
    return cudaPeekAtLastError();
}
