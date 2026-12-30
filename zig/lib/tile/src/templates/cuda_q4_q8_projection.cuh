// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
// Native compile-time Q4_0/Q8_1 gated down schedule. Preserve the
// caller's address width and Decode input-sum precision.
#ifndef ANTFLY_Q8_1_NATIVE_INPUT
#define ANTFLY_Q8_1_NATIVE_INPUT(Address) \
    const unsigned char *q8_bp = Address; \
    const float q8_d = antfly_half_bits_to_float(((const unsigned short *)q8_bp)[0]); \
    const float q8_sum = Decode::input_sum(q8_bp); \
    const signed char *q8_values = (const signed char *)(q8_bp + 4u); \
    const unsigned int q8_base0 = iqs * 4u; \
    const unsigned int q8_base1 = q8_base0 + 4u; \
    const int q8_low0 = *(const int *)(q8_values + q8_base0); \
    const int q8_high0 = *(const int *)(q8_values + q8_base0 + 16u); \
    const int q8_low1 = *(const int *)(q8_values + q8_base1); \
    const int q8_high1 = *(const int *)(q8_values + q8_base1 + 16u)
#endif

#define ANTFLY_Q4_Q8_DOWN_PARAMS float* dst, const unsigned char* q8_input, const unsigned char* weight, unsigned int rows, unsigned int in_dim, unsigned int out_dim
#define ANTFLY_Q4_Q8_DOWN_ARGS dst, q8_input, weight, rows, in_dim, out_dim
template<unsigned Threads, unsigned Cols, typename Decode>
__device__ __forceinline__ void antfly_q4_q8_down(ANTFLY_Q4_Q8_DOWN_PARAMS) {
    const unsigned int cols = Cols;
    if (rows == 0u || (in_dim & 31u) != 0u || out_dim == 0u) return;
    const unsigned int row_blocks = in_dim >> 5;
    const unsigned int col_tiles = (out_dim + cols - 1u) / cols;
    const unsigned int row = blockIdx.x / col_tiles;
    const unsigned int col_tile = (blockIdx.x % col_tiles) * cols;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    if (blockDim.x != Threads || row >= rows) return;

    __shared__ float warp_partial[Cols][Threads / 32u];
    float acc[Cols];
    #pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) acc[c] = 0.0f;

    const unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += Threads / 2u) {
        ANTFLY_Q8_1_NATIVE_INPUT(q8_input + ((size_t)row * row_blocks + block) * 36u);

        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char *bp = weight + ((size_t)col * row_blocks + block) * 18u;
                acc[c] += Decode::dot(bp, q8_d, q8_sum, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        }
    }

    #pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        const float sum = antfly_warp_reduce_sum_f32(acc[c]);
        if (lane == 0u) warp_partial[c][warp] = sum;
    }
    __syncthreads();
    if (tid < Cols) {
        float y = 0.0f;
        #pragma unroll
        for (unsigned int w = 0u; w < Threads / 32u; ++w) y += warp_partial[tid][w];
        const unsigned int col = col_tile + tid;
        if (col < out_dim) dst[(size_t)row * out_dim + col] = y;
    }
}
