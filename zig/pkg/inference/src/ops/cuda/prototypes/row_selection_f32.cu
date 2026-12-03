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

#include "../generated/tile_whisper_logits.cu"

// Wide, independent rows share the scalar selection family's seed, unordered
// comparisons, suppression and tie order. The existing pair reducer consumes
// one value/index pair per tile. Neither stage modifies the logits.
extern "C" __global__ void antfly_argmax_rows_f32_partials(
    float* values, unsigned* indices, const float* input,
    const int* suppress_token_ids, unsigned columns, unsigned suppress_count
) {
    constexpr unsigned columns_per_tile = 4096;
    const unsigned begin = blockIdx.x * columns_per_tile;
    const unsigned dim = begin + min(columns - begin, columns_per_tile);
    const float* row_ptr = input + (size_t)blockIdx.y * columns;
    const unsigned tid = threadIdx.x;
    __shared__ float best_values[256];
    __shared__ unsigned best_indices[256];
#define TERMITE_ARGMAX_SCAN_START (begin + tid)
#define TERMITE_ARGMAX_SUPPRESS
#include "../kernels/scalar_argmax_fold.cuh"
    if (tid == 0) {
        const unsigned slot = blockIdx.y * gridDim.x + blockIdx.x;
        values[slot] = best_values[0];
        indices[slot] = best_indices[0];
    }
}
