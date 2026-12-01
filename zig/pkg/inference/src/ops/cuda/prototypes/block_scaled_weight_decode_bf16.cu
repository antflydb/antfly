// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

#include "../kernels/block_scaled_weight_decode_bf16.cuh"

extern "C" __global__ void antfly_decode_e2m1_e4m3_bf16(
    __nv_bfloat162* output, const uint8_t* values, const uint8_t* scales,
    const float* amax, const float* denominator, unsigned rows, unsigned columns, unsigned split_pairs
) {
    const unsigned index = (blockIdx.x * blockDim.x + threadIdx.x) * 4;
    if (index >= rows * columns) return;
    const unsigned source = antfly_packed_weight_index(index, rows, columns, split_pairs != 0);
    antfly_decode_weight_fragment_bf16<true>(output, values, scales, index, source, *amax / *denominator);
}

extern "C" __global__ void antfly_decode_e4m3_e8m0_bf16(
    __nv_bfloat162* output, const uint8_t* values, const uint8_t* scales,
    unsigned rows, unsigned columns, unsigned split_pairs
) {
    const unsigned index = (blockIdx.x * blockDim.x + threadIdx.x) * 4;
    if (index >= rows * columns) return;
    const unsigned source = antfly_packed_weight_index(index, rows, columns, split_pairs != 0);
    antfly_decode_weight_fragment_bf16<false>(output, values, scales, index, source, 1.0f);
}
