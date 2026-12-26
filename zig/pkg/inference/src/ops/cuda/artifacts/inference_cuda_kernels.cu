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

#include <cuda_bf16.h>
#include <cuda_fp16.h>
#include <mma.h>
#include <stdint.h>
#include "../../../graph/templates/cuda_q4_0_bf16_staged.cuh"
#include "../kernels/encoder_multimodal_programs.cuh"
#include "../kernels/kernel_abi.cuh"
#include "../kernels/wmma_tile_program.cuh"

using namespace nvcuda;

// quant-kernel-codegen:begin shared CUDA helpers (do not edit; run: zig build quant-kernel-codegen -- --write)
#ifndef ANTFLY_CAUSAL_KEY_WINDOW_PHASES
#define ANTFLY_CAUSAL_KEY_WINDOW_PHASES
#define ANTFLY_CAUSAL_KEY_END(TempType, Query, Count, Offset, End) \
    TempType visible = Query - Offset + 1u; \
    End = visible < Count ? visible : Count;
#define ANTFLY_CAUSAL_WINDOW_START(TempType, Query, Window, Offset, Begin, End) \
    TempType window_start_abs = (Query + 1u > Window) ? (Query + 1u - Window) : 0u; \
    if (window_start_abs > Offset) { \
        Begin = window_start_abs - Offset; \
        if (Begin > End) Begin = End; \
    }
#define ANTFLY_CAUSAL_KEY_WINDOW(TempType, Query, Count, Offset, Window, Begin, End) \
    ANTFLY_CAUSAL_KEY_END(TempType, Query, Count, Offset, End) \
    if (Window != 0u) { \
        ANTFLY_CAUSAL_WINDOW_START(TempType, Query, Window, Offset, Begin, End) \
    }
#endif
#ifndef ANTFLY_DECODE_REPLAY_PHASES
#define ANTFLY_DECODE_REPLAY_PHASES
#define ANTFLY_DECODE_REPLAY_KV(Scalars) \
    kv_position_offset = Scalars[4]; \
    query_position_offset = Scalars[1]; \
    kv_seq_len = Scalars[2];
#define ANTFLY_DECODE_REPLAY_TOTAL(Scalars) \
    ANTFLY_DECODE_REPLAY_KV(Scalars) \
    total_sequence_len = Scalars[3];
#endif


static __device__ __forceinline__ float antfly_half_le_to_float(const unsigned char *p) {
    const unsigned short bits = (unsigned short)p[0] | ((unsigned short)p[1] << 8);
    return __half2float(__ushort_as_half(bits));
}

static __device__ __forceinline__ float antfly_warp_reduce_sum(float value) {
    value += __shfl_down_sync(0xffffffffu, value, 16);
    value += __shfl_down_sync(0xffffffffu, value, 8);
    value += __shfl_down_sync(0xffffffffu, value, 4);
    value += __shfl_down_sync(0xffffffffu, value, 2);
    value += __shfl_down_sync(0xffffffffu, value, 1);
    return value;
}

__device__ __forceinline__ float antfly_half_to_float(unsigned short h) {
    return __half2float(__ushort_as_half(h));
}

__device__ __forceinline__ float antfly_device_warp_reduce_sum(float v) {
    v += __shfl_down_sync(0xffffffffu, v, 16);
    v += __shfl_down_sync(0xffffffffu, v, 8);
    v += __shfl_down_sync(0xffffffffu, v, 4);
    v += __shfl_down_sync(0xffffffffu, v, 2);
    v += __shfl_down_sync(0xffffffffu, v, 1);
    return v;
}

__device__ __forceinline__ float antfly_q4_0_value_nibble(
    const unsigned char* bp,
    unsigned int q_offset,
    unsigned int high_nibble
) {
    unsigned short h = (unsigned short)bp[0] | ((unsigned short)bp[1] << 8);
    float d = antfly_half_to_float(h);
    unsigned char packed = bp[q_offset];
    int q = high_nibble != 0u ? (int)(packed >> 4) : (int)(packed & 0x0fu);
    return (float)(q - 8) * d;
}

__device__ __forceinline__ float antfly_q4_0_value(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 2;
    int v2 = 15;
    int v3 = v0 & v2;
    int v4 = v1 + v3;
    int v5 = int(block[v4]);
    int v6 = 16;
    int v7 = v0 < v6;
    int v8 = v5 & v2;
    int v9 = 4;
    int v10 = int(unsigned(v5) >> v9);
    int v11 = v7 ? v8 : v10;
    int v12 = 8;
    int v13 = v11 - v12;
    int v14 = 0;
    float v15 = antfly_half_le_to_float(block + v14);
    float v16 = float(v13);
    float v17 = v15 * v16;
    return v17;
}

__device__ __forceinline__ float antfly_q8_0_value(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 0;
    float v2 = antfly_half_le_to_float(block + v1);
    int v3 = 2;
    int v4 = v0 + v3;
    int v5 = int(((const signed char *)block)[v4]);
    float v6 = float(v5);
    float v7 = v2 * v6;
    return v7;
}

__device__ __forceinline__ float antfly_q4k_value(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 5;
    int v2 = int(unsigned(v0) >> v1);
    int v3 = 31;
    int v4 = v0 & v3;
    int v5 = 1;
    int v6 = int(unsigned(v2) >> v5);
    int v7 = 32;
    int v8 = v6 * v7;
    int v9 = v8 + v4;
    int v10 = 16;
    int v11 = v10 + v9;
    int v12 = int(block[v11]);
    int v13 = v2 & v5;
    int v14 = 4;
    int v15 = int(unsigned(v12) >> v14);
    int v16 = 15;
    int v17 = v12 & v16;
    int v18 = v13 ? v15 : v17;
    int v19 = 0;
    float v20 = antfly_half_le_to_float(block + v19);
    int v21 = v2 < v14;
    int v22 = v2 + v14;
    int v23 = 8;
    int v24 = v2 + v23;
    int v25 = v21 ? v22 : v24;
    int v26 = int(block[v25]);
    int v27 = v26 & v16;
    int v28 = v2 + v19;
    int v29 = v21 ? v14 : v28;
    int v30 = int(block[v29]);
    int v31 = 6;
    int v32 = int(unsigned(v30) >> v31);
    int v33 = int(unsigned(v32) << v14);
    int v34 = v27 | v33;
    int v35 = 63;
    int v36 = v26 & v35;
    int v37 = v21 ? v36 : v34;
    float v38 = float(v37);
    float v39 = v20 * v38;
    float v40 = float(v18);
    float v41 = v39 * v40;
    int v42 = 2;
    float v43 = antfly_half_le_to_float(block + v42);
    int v44 = v21 ? v24 : v24;
    int v45 = int(block[v44]);
    int v46 = int(unsigned(v45) >> v14);
    int v47 = v21 ? v14 : v22;
    int v48 = int(block[v47]);
    int v49 = int(unsigned(v48) >> v31);
    int v50 = int(unsigned(v49) << v14);
    int v51 = v46 | v50;
    int v52 = v45 & v35;
    int v53 = v21 ? v52 : v51;
    float v54 = float(v53);
    float v55 = v43 * v54;
    float v56 = v41 - v55;
    return v56;
}

__device__ __forceinline__ int antfly_q4k_scale(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 4;
    int v2 = v0 < v1;
    int v3 = 0;
    int v4 = v0 + v3;
    int v5 = v0 + v1;
    int v6 = v2 ? v4 : v5;
    int v7 = int(block[v6]);
    int v8 = 15;
    int v9 = v7 & v8;
    int v10 = -4;
    int v11 = v0 + v10;
    int v12 = v2 ? v3 : v11;
    int v13 = int(block[v12]);
    int v14 = 6;
    int v15 = int(unsigned(v13) >> v14);
    int v16 = int(unsigned(v15) << v1);
    int v17 = v9 | v16;
    int v18 = 63;
    int v19 = v7 & v18;
    int v20 = v2 ? v19 : v17;
    return v20;
}

__device__ __forceinline__ int antfly_q4k_min(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 4;
    int v2 = v0 < v1;
    int v3 = v0 + v1;
    int v4 = v2 ? v3 : v3;
    int v5 = int(block[v4]);
    int v6 = int(unsigned(v5) >> v1);
    int v7 = 0;
    int v8 = v0 + v7;
    int v9 = v2 ? v7 : v8;
    int v10 = int(block[v9]);
    int v11 = 6;
    int v12 = int(unsigned(v10) >> v11);
    int v13 = int(unsigned(v12) << v1);
    int v14 = v6 | v13;
    int v15 = 63;
    int v16 = v5 & v15;
    int v17 = v2 ? v16 : v14;
    return v17;
}

__device__ __forceinline__ float antfly_q6k_value(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 4;
    int v2 = int(unsigned(v0) >> v1);
    int v3 = 3;
    int v4 = int(unsigned(v2) >> v3);
    int v5 = 7;
    int v6 = v2 & v5;
    int v7 = 1;
    int v8 = int(unsigned(v6) >> v7);
    int v9 = v2 & v7;
    int v10 = int(unsigned(v9) << v1);
    int v11 = 15;
    int v12 = v0 & v11;
    int v13 = v10 + v12;
    int v14 = 64;
    int v15 = v4 * v14;
    int v16 = v8 & v7;
    int v17 = 32;
    int v18 = v16 * v17;
    int v19 = v15 + v18;
    int v20 = v19 + v13;
    int v21 = 128;
    int v22 = v4 * v17;
    int v23 = v21 + v22;
    int v24 = v23 + v13;
    int v25 = int(block[v20]);
    int v26 = int(unsigned(v8) >> v7);
    int v27 = v26 * v1;
    int v28 = int(unsigned(v25) >> v27);
    int v29 = v28 & v11;
    int v30 = int(block[v24]);
    int v31 = 2;
    int v32 = v8 * v31;
    int v33 = int(unsigned(v30) >> v32);
    int v34 = v33 & v3;
    int v35 = int(unsigned(v34) << v1);
    int v36 = v29 | v35;
    int v37 = v36 - v17;
    int v38 = 208;
    float v39 = antfly_half_le_to_float(block + v38);
    int v40 = 192;
    int v41 = v40 + v2;
    int v42 = int(((const signed char *)block)[v41]);
    float v43 = float(v42);
    float v44 = v39 * v43;
    float v45 = float(v37);
    float v46 = v44 * v45;
    return v46;
}

__device__ __forceinline__ int antfly_q6k_quant_i32(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 4;
    int v2 = int(unsigned(v0) >> v1);
    int v3 = 3;
    int v4 = int(unsigned(v2) >> v3);
    int v5 = 7;
    int v6 = v2 & v5;
    int v7 = 1;
    int v8 = int(unsigned(v6) >> v7);
    int v9 = v2 & v7;
    int v10 = int(unsigned(v9) << v1);
    int v11 = 15;
    int v12 = v0 & v11;
    int v13 = v10 + v12;
    int v14 = 64;
    int v15 = v4 * v14;
    int v16 = v8 & v7;
    int v17 = 32;
    int v18 = v16 * v17;
    int v19 = v15 + v18;
    int v20 = v19 + v13;
    int v21 = 128;
    int v22 = v4 * v17;
    int v23 = v21 + v22;
    int v24 = v23 + v13;
    int v25 = int(block[v20]);
    int v26 = int(unsigned(v8) >> v7);
    int v27 = v26 * v1;
    int v28 = int(unsigned(v25) >> v27);
    int v29 = v28 & v11;
    int v30 = int(block[v24]);
    int v31 = 2;
    int v32 = v8 * v31;
    int v33 = int(unsigned(v30) >> v32);
    int v34 = v33 & v3;
    int v35 = int(unsigned(v34) << v1);
    int v36 = v29 | v35;
    int v37 = v36 - v17;
    return v37;
}

__device__ __forceinline__ float antfly_q6k_sub_scale_f32(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 208;
    float v2 = antfly_half_le_to_float(block + v1);
    int v3 = 192;
    int v4 = v3 + v0;
    int v5 = int(((const signed char *)block)[v4]);
    float v6 = float(v5);
    float v7 = v2 * v6;
    return v7;
}

__device__ __forceinline__ float antfly_decoder_activation_precise_f32(float x, unsigned int activation) {
    if (activation <= 1u) return 0.5f * x * (1.0f + tanhf(0.7978845608028654f * (x + 0.044715f * x * x * x)));
    if (activation == 2u) return x / (1.0f + expf(-x));
    if (activation == 3u) return fmaxf(x, 0.0f);
    if (activation == 4u) return x / (1.0f + expf(-1.702f * x));
    const float r = fmaxf(x, 0.0f);
    return r * r;
}

static __device__ __forceinline__ float antfly_half_bits_to_float(unsigned short bits) {
    return __half2float(__ushort_as_half(bits));
}

static __device__ __forceinline__ float antfly_warp_reduce_sum_f32(float value) {
    value += __shfl_down_sync(0xffffffffu, value, 16);
    value += __shfl_down_sync(0xffffffffu, value, 8);
    value += __shfl_down_sync(0xffffffffu, value, 4);
    value += __shfl_down_sync(0xffffffffu, value, 2);
    value += __shfl_down_sync(0xffffffffu, value, 1);
    return value;
}

__device__ __forceinline__ float antfly_device_warp_reduce_sum_f32(float value) {
    value += __shfl_down_sync(0xffffffffu, value, 16);
    value += __shfl_down_sync(0xffffffffu, value, 8);
    value += __shfl_down_sync(0xffffffffu, value, 4);
    value += __shfl_down_sync(0xffffffffu, value, 2);
    value += __shfl_down_sync(0xffffffffu, value, 1);
    return value;
}

__device__ __forceinline__ float antfly_block_reduce_sum_f32(float value, float* warp_sums) {
    unsigned int lane = threadIdx.x & 31u;
    unsigned int warp = threadIdx.x >> 5;
    unsigned int warp_count = (blockDim.x + 31u) >> 5;
    value = antfly_device_warp_reduce_sum_f32(value);
    if (lane == 0u) warp_sums[warp] = value;
    __syncthreads();
    value = (warp == 0u && lane < warp_count) ? warp_sums[lane] : 0.0f;
    if (warp == 0u) value = antfly_device_warp_reduce_sum_f32(value);
    return value;
}

static __device__ __forceinline__ float antfly_warp_reduce_max_f32(float value) {
    value = fmaxf(value, __shfl_down_sync(0xffffffffu, value, 16));
    value = fmaxf(value, __shfl_down_sync(0xffffffffu, value, 8));
    value = fmaxf(value, __shfl_down_sync(0xffffffffu, value, 4));
    value = fmaxf(value, __shfl_down_sync(0xffffffffu, value, 2));
    value = fmaxf(value, __shfl_down_sync(0xffffffffu, value, 1));
    return __shfl_sync(0xffffffffu, value, 0);
}

static __device__ __forceinline__ float antfly_decoder_activation_f32(float x, unsigned int activation) {
    if (activation <= 1u) {
        const float inner = 0.7978845608028654f * (x + 0.044715f * x * x * x);
        return 0.5f * x * (1.0f + tanhf(inner));
    }
    if (activation == 2u) return x / (1.0f + __expf(-x));
    if (activation == 3u) return fmaxf(x, 0.0f);
    if (activation == 4u) return x / (1.0f + __expf(-1.702f * x));
    const float r = fmaxf(x, 0.0f);
    return r * r;
}

// q4_0 payload bytes live at bp+2; bp is always 2-byte aligned (18-byte
// blocks), so every 4-byte word can be assembled from two aligned u16 loads.
static __device__ __forceinline__ unsigned int antfly_q4_0_word_u16(const unsigned char *payload) {
    const unsigned short *halves = (const unsigned short *)payload;
    return (unsigned int)halves[0] | ((unsigned int)halves[1] << 16);
}

static __device__ __forceinline__ float antfly_q4_0_q8_dot16(
    const unsigned char* q4_bp,
    float q8_d,
    unsigned int iqs,
    int q8_low0,
    int q8_high0,
    int q8_low1,
    int q8_high1
) {
    const float q4_d = antfly_half_bits_to_float(((const unsigned short *)q4_bp)[0]);
    const unsigned int base0 = iqs * 4u;
    const unsigned int word0 = antfly_q4_0_word_u16(q4_bp + 2u + base0);
    const unsigned int word1 = antfly_q4_0_word_u16(q4_bp + 2u + base0 + 4u);
    const unsigned int low0 = __vadd4(word0 & 0x0f0f0f0fu, 0xf8f8f8f8u);
    const unsigned int high0 = __vadd4((word0 >> 4) & 0x0f0f0f0fu, 0xf8f8f8f8u);
    const unsigned int low1 = __vadd4(word1 & 0x0f0f0f0fu, 0xf8f8f8f8u);
    const unsigned int high1 = __vadd4((word1 >> 4) & 0x0f0f0f0fu, 0xf8f8f8f8u);
    int sumi = __dp4a((int)low0, q8_low0, 0);
    sumi = __dp4a((int)high0, q8_high0, sumi);
    sumi = __dp4a((int)low1, q8_low1, sumi);
    sumi = __dp4a((int)high1, q8_high1, sumi);
    return q4_d * q8_d * (float)sumi;
}

__device__ __forceinline__ float antfly_q6_k_sub_scale_f32(const unsigned char *block, int lane) {
    int v0 = lane;
    int v1 = 208;
    float v2 = antfly_half_le_to_float(block + v1);
    int v3 = 192;
    int v4 = v3 + v0;
    int v5 = int(((const signed char *)block)[v4]);
    float v6 = float(v5);
    float v7 = v2 * v6;
    return v7;
}

// quant-kernel-codegen:end shared CUDA helpers

__device__ __forceinline__ void antfly_store_half_bytes(unsigned char* dst, float value);
__device__ __forceinline__ float antfly_device_warp_reduce_max_f32(float v);
__device__ __forceinline__ float antfly_tq_decode_polar4_scalar(unsigned char code);
__device__ __forceinline__ float antfly_tq_decode_polar4_at(const unsigned char* encoded, unsigned int value_index);
__device__ __forceinline__ unsigned int antfly_tq_physical_token(
    unsigned int logical_token,
    const unsigned int* block_table,
    unsigned int block_count,
    unsigned int page_size_tokens,
    unsigned int physical_token_capacity
);
__device__ __forceinline__ float antfly_tq_f16_value(const unsigned char* row, unsigned int value_index);

// tile-codegen:begin elementwise.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_fill_f32(float* dst, unsigned int n, float value) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) dst[i] = value;
}
// tile-codegen:end elementwise.direct.0 family

// tile-codegen:begin tensor.layout.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_copy_f32(float* dst, const float* src, unsigned int n) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) dst[i] = src[i];
}
// tile-codegen:end tensor.layout.direct.0 family

// tile-codegen:begin tensor.layout.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_copy_u8(unsigned char* dst, const unsigned char* src, unsigned int n) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) dst[i] = src[i];
}
// tile-codegen:end tensor.layout.direct.1 family

// tile-codegen:begin elementwise.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_scale_f32(
    float* dst,
    const float* input,
    unsigned int n,
    float scale
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) dst[i] = input[i] * scale;
}
// tile-codegen:end elementwise.direct.1 family

// tile-codegen:begin elementwise.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_scalar_f32(
    float* dst,
    const float* input,
    unsigned int n,
    float value
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) dst[i] = input[i] + value;
}
// tile-codegen:end elementwise.direct.2 family

// tile-codegen:begin elementwise.direct.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_binary_scalar_f32(
    float* dst,
    const float* input,
    const float* scalar,
    unsigned int n,
    unsigned int op,
    unsigned int scalar_on_left
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= n) return;
    float value = scalar[0];
    float input_value = input[i];
    float x = scalar_on_left ? value : input_value;
    float y = scalar_on_left ? input_value : value;
    if (op == 0u) dst[i] = x + y;
    else if (op == 1u) dst[i] = x * y;
    else if (op == 8u) dst[i] = x - y;
    else if (op == 9u) dst[i] = x / y;
    else dst[i] = x < y ? 1.0f : 0.0f;
}
// tile-codegen:end elementwise.direct.3 family

// tile-codegen:begin elementwise.direct.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_mul_scalar_f32(
    float* dst,
    const float* a,
    const float* b,
    const float* scalar,
    unsigned int n
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) dst[i] = a[i] * scalar[0] + b[i];
}
// tile-codegen:end elementwise.direct.4 family

// tile-codegen:begin elementwise.direct.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_weighted_scalars_f32(
    float* dst,
    const float* a,
    const float* b,
    float scale_a,
    float scale_b,
    unsigned int n
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) dst[i] = a[i] * scale_a + b[i] * scale_b;
}
// tile-codegen:end elementwise.direct.5 family

// tile-codegen:begin quant_cuda.dense_f32.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_f32(ANTFLY_CUDA_LINEAR_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * out_dim;
    if (idx >= total) return;
    unsigned int row = idx / out_dim;
    unsigned int col = idx - row * out_dim;
    float acc = 0.0f;
    for (unsigned int k = 0; k < in_dim; ++k) {
        acc += input[row * in_dim + k] * weight[col * in_dim + k];

    }

    dst[idx] = acc;
}

extern "C" __global__ void antfly_linear_f32_tiled(ANTFLY_CUDA_LINEAR_F32_PARAMS) {
    unsigned int global = blockIdx.x;
    unsigned int total = rows * out_dim;
    if (global >= total) return;
    unsigned int row = global / out_dim;
    unsigned int col = global - row * out_dim;
    unsigned int tid = threadIdx.x;
    __shared__ float partial[256];
    float acc = 0.0f;
    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        acc += input[row * in_dim + i] * weight[col * in_dim + i];

    }

    partial[tid] = acc;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            partial[tid] += partial[tid + stride];
        }
        __syncthreads();
    }

    if (tid == 0u) dst[global] = partial[0];
}
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
__device__ __forceinline__ float antfly_rms_sum_tree_256_f32(float value, float* partial);
extern "C" __global__ void antfly_linear_f32_tree_k2816(ANTFLY_CUDA_LINEAR_F32_PARAMS) {
    __shared__ float partial[256];
    float sum = 0.0f;
    #pragma unroll
    for (unsigned j = 0; j < 11; ++j) {
        const unsigned i = threadIdx.x + j * 256;
        sum += input[i] * weight[(size_t)blockIdx.x * 2816 + i];
    }
    sum = antfly_rms_sum_tree_256_f32(sum, partial);
    if (threadIdx.x == 0) dst[blockIdx.x] = sum;
}
extern "C" __global__ void antfly_linear_f32_m32n32k32_k2816_n128(ANTFLY_CUDA_LINEAR_F32_PARAMS) {
    if (in_dim != 2816 || out_dim != 128 || blockDim.x != 256) return;
    constexpr unsigned width = 32;
    __shared__ float a[width][width + 1], b[width][width + 1];
    const unsigned tid = threadIdx.x;
    const unsigned row_tile = blockIdx.y * width;
    const unsigned col_tile = blockIdx.x * width;
    const unsigned row = (tid / 16) * 2, col = (tid % 16) * 2;
    float acc[2][2] = {};
    for (unsigned base = 0; base < 2816; base += width) {
#pragma unroll
        for (unsigned index = tid; index < width * width; index += 256) {
            const unsigned m = index / width, k = index % width;
            a[m][k] = row_tile + m < rows ? input[(size_t)(row_tile + m) * 2816 + base + k] : 0.0f;
            b[m][k] = weight[(size_t)(col_tile + m) * 2816 + base + k];
        }
        __syncthreads();
#pragma unroll
        for (unsigned k = 0; k < width; ++k) {
#pragma unroll
            for (unsigned i = 0; i < 2; ++i) {
#pragma unroll
                for (unsigned j = 0; j < 2; ++j)
                    acc[i][j] = __fmaf_rn(a[row + i][k], b[col + j][k], acc[i][j]);
            }
        }
        __syncthreads();
    }
#pragma unroll
    for (unsigned i = 0; i < 2; ++i) {
        if (row_tile + row + i >= rows) continue;
#pragma unroll
        for (unsigned j = 0; j < 2; ++j) dst[(size_t)(row_tile + row + i) * 128 + col_tile + col + j] = acc[i][j];
    }
}
#endif
// tile-codegen:end quant_cuda.dense_f32.0 family

__device__ __forceinline__ float antfly_bf16_to_f32(unsigned short value) {
    return __uint_as_float(((unsigned int)value) << 16);
}

__device__ __forceinline__ unsigned short antfly_f32_to_bf16(float value) {
    unsigned int bits = __float_as_uint(value);
    unsigned int lsb = (bits >> 16) & 1u;
    unsigned int rounding_bias = 0x7fffu + lsb;
    return (unsigned short)((bits + rounding_bias) >> 16);
}

// tile-codegen:begin tensor.layout.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_f32_to_bf16(
    unsigned short* dst,
    const float* input,
    unsigned int count
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= count) return;
    dst[idx] = antfly_f32_to_bf16(input[idx]);
}
// tile-codegen:end tensor.layout.direct.2 family

// Keep dense encoder activations in F32 through the graph, then stage only
// the operand consumed by the FP16 tensor-core GEMM. This gives FP16 GGUF
// models tensor-core throughput without changing residual/norm accumulation.
// tile-codegen:begin tensor.layout.direct.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_f32_to_f16(
    unsigned short* dst,
    const float* input,
    unsigned int count
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= count) return;
    __half value = __float2half_rn(input[idx]);
    dst[idx] = __half_as_ushort(value);
}
// tile-codegen:end tensor.layout.direct.3 family

// tile-codegen:begin tensor.layout.direct.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_f32_to_i32(
    int* dst,
    const float* input,
    unsigned int count
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= count) return;
    dst[idx] = __float2int_rn(input[idx]);
}
// tile-codegen:end tensor.layout.direct.4 family

// The graph interpreter historically represents i64/u8/bool tensors as f32
// buffers after rounding. Preserve that contract on-device so integer casts
// used by imported training graphs do not force a host round-trip.
// tile-codegen:begin elementwise.direct.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_round_f32(
    float* dst,
    const float* input,
    unsigned int count
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= count) return;
    dst[idx] = nearbyintf(input[idx]);
}
// tile-codegen:end elementwise.direct.6 family

template<bool Bf16>
__device__ __forceinline__ void antfly_linear_u16_weight_f32_tiled_impl(
    float* dst,
    const float* input,
    const unsigned short* weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int global = blockIdx.x;
    unsigned int total = rows * out_dim;
    if (global >= total) return;
    unsigned int row = global / out_dim;
    unsigned int col = global - row * out_dim;
    unsigned int tid = threadIdx.x;
    __shared__ float partial[256];
    float acc = 0.0f;
    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        acc += input[row * in_dim + i] * (Bf16 ? antfly_bf16_to_f32(weight[col * in_dim + i]) : __half2float(__ushort_as_half(weight[col * in_dim + i])));
    }
    partial[tid] = acc;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1u) {
        if (tid < stride) partial[tid] += partial[tid + stride];
        __syncthreads();
    }
    if (tid == 0u) dst[global] = partial[0];
}

// tile-codegen:begin quant_cuda.dense_f32.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_bf16_weight_f32_tiled(ANTFLY_CUDA_LINEAR_BF16_WEIGHT_F32_TILED_PARAMS) {
    antfly_linear_u16_weight_f32_tiled_impl<true>(dst, input, weight, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.dense_f32.1 family

// Compatibility route for native FP16 encoder weights when cuBLASLt cannot
// produce or execute an algorithm for a newly introduced dense shape. This is
// intentionally simple and universally shaped: qualified tensor-core plans
// remain the fast path, while an unsupported heuristic degrades to correct
// device-resident execution instead of failing the request.
// tile-codegen:begin quant_cuda.dense_f32.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_f16_weight_f32_tiled(ANTFLY_CUDA_LINEAR_BF16_WEIGHT_F32_TILED_PARAMS) {
    antfly_linear_u16_weight_f32_tiled_impl<false>(dst, input, weight, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.dense_f32.2 family

// tile-codegen:begin argmax.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_argmax_last_row_f32(
    unsigned int* dst,
    const float* input,
    unsigned int rows,
    unsigned int dim
) {
    __shared__ float best_values[256];
    __shared__ unsigned int best_indices[256];
    unsigned int tid = threadIdx.x;
    unsigned int row = rows == 0u ? 0u : rows - 1u;
    const float* row_ptr = input + row * dim;
#include "../kernels/scalar_argmax_fold.cuh"
    if (tid == 0u) dst[0] = best_indices[0];
}

extern "C" __global__ void antfly_argmax_rows_f32(
    unsigned int* dst,
    const float* input,
    unsigned int row_start,
    unsigned int row_count,
    unsigned int dim
) {
    __shared__ float best_values[256];
    __shared__ unsigned int best_indices[256];
    unsigned int tid = threadIdx.x;
    unsigned int row_local = blockIdx.x;
    if (row_local >= row_count) return;
    const float* row_ptr = input + (row_start + row_local) * dim;
#include "../kernels/scalar_argmax_fold.cuh"
    if (tid == 0u) dst[row_local] = best_indices[0];
}

extern "C" __global__ void antfly_argmax_rows_suppress_f32(
    unsigned int* dst,
    const float* input,
    const int* suppress_token_ids,
    unsigned int row_start,
    unsigned int row_count,
    unsigned int dim,
    unsigned int suppress_count
) {
    __shared__ float best_values[256];
    __shared__ unsigned int best_indices[256];
    unsigned int tid = threadIdx.x;
    unsigned int row_local = blockIdx.x;
    if (row_local >= row_count) return;
    const float* row_ptr = input + (row_start + row_local) * dim;
#define ANTFLY_ARGMAX_SUPPRESS
#include "../kernels/scalar_argmax_fold.cuh"
    if (tid == 0u) dst[row_local] = best_indices[0];
}

extern "C" __global__ void antfly_argmax_last_row_suppress_f32(
    unsigned int* dst,
    const float* input,
    const int* suppress_token_ids,
    unsigned int rows,
    unsigned int dim,
    unsigned int suppress_count
) {
    __shared__ float best_values[256];
    __shared__ unsigned int best_indices[256];
    unsigned int tid = threadIdx.x;
    unsigned int row = rows == 0u ? 0u : rows - 1u;
    const float* row_ptr = input + row * dim;
#define ANTFLY_ARGMAX_SUPPRESS
#include "../kernels/scalar_argmax_fold.cuh"
    if (tid == 0u) dst[0] = best_indices[0];
}
// tile-codegen:end argmax.0 family

__device__ __forceinline__ float antfly_mtp_load_preproject_weight(
    const void* weight,
    unsigned int index,
    unsigned int dtype
) {
    if (dtype == 0u) return static_cast<const float*>(weight)[index];
    if (dtype == 1u) return __bfloat162float(static_cast<const __nv_bfloat16*>(weight)[index]);
    if (dtype == 2u) return __half2float(static_cast<const half*>(weight)[index]);
    return 0.0f;
}

// tile-codegen:begin selection.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_mtp_preproject_f32(ANTFLY_CUDA_GEMMA4_MTP_PREPROJECT_F32_PARAMS) {
    __shared__ float partial[256];
    unsigned int row = blockIdx.x;
    unsigned int tid = threadIdx.x;
    if (row >= draft_hidden || backbone_hidden == 0u) return;

    unsigned int in_dim = backbone_hidden * 2u;
    unsigned int row_base = row * in_dim;
    float sum = 0.0f;
    for (unsigned int i = tid; i < backbone_hidden; i += blockDim.x) {
        float first = target_embedding[i];
        float second = activation[i];
        if (concat_order == 1u) {
            first = activation[i];
            second = target_embedding[i];
        }
        sum += first * antfly_mtp_load_preproject_weight(weight, row_base + i, weight_dtype);
        sum += second * antfly_mtp_load_preproject_weight(weight, row_base + backbone_hidden + i, weight_dtype);
    }
    partial[tid] = sum;
    __syncthreads();
        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            partial[tid] += partial[tid + stride];
        }
        __syncthreads();
    }

    if (tid == 0u) dst[row] = partial[0];
}
// tile-codegen:end selection.direct.0 family

struct antfly_mtp_logits_score {
    const float* logits;
    __device__ __forceinline__ float operator()(unsigned int token) const { return logits[token]; }
};
template<typename ScoreAt>
__device__ __forceinline__ void antfly_mtp_rank_and_select(unsigned int* dst,
    ScoreAt score_at, const float* centroid_scores, const float* token_ordering,
    unsigned int vocab_size, unsigned int num_centroids, unsigned int top_k,
    unsigned int use_inverse_ordering, unsigned int cluster_size) {
    __shared__ float top_scores[128];
    __shared__ unsigned int top_centroids[128];
    __shared__ float block_values[256];
    __shared__ unsigned int block_indices[256];
    if (threadIdx.x == 0u) {
        for (unsigned int i = 0u; i < top_k; ++i) {
            top_scores[i] = -3.402823466e+38f;
            top_centroids[i] = 0u;
        }
        for (unsigned int centroid = 0u; centroid < num_centroids; ++centroid) {
            float score = centroid_scores[centroid];
            unsigned int insert_at = top_k;
            for (unsigned int i = 0u; i < top_k; ++i) {
                if (score > top_scores[i]) {
                    insert_at = i;
                    break;
                }
            }
            if (insert_at == top_k) continue;
            for (unsigned int i = top_k - 1u; i > insert_at; --i) {
                top_scores[i] = top_scores[i - 1u];
                top_centroids[i] = top_centroids[i - 1u];
            }
            top_scores[insert_at] = score;
            top_centroids[insert_at] = centroid;
        }
    }
    __syncthreads();

    float best_score = -3.402823466e+38f;
    unsigned int best_token = 0u;
    if (use_inverse_ordering != 0u) {
        for (unsigned int token = threadIdx.x; token < vocab_size; token += blockDim.x) {
            float ordered_pos_f = token_ordering[token];
            if (ordered_pos_f < 0.0f) continue;
            unsigned int ordered_pos = (unsigned int)ordered_pos_f;
            unsigned int centroid = ordered_pos / cluster_size;
            bool selected = false;
            for (unsigned int i = 0u; i < top_k; ++i) {
                if (top_centroids[i] == centroid) {
                    selected = true;
                    break;
                }
            }
            if (!selected) continue;
            float score = score_at(token);
            if (score > best_score || (score == best_score && token < best_token)) {
                best_score = score;
                best_token = token;
            }
        }
    } else {
        unsigned int candidate_count = top_k * cluster_size;
        for (unsigned int candidate = threadIdx.x; candidate < candidate_count; candidate += blockDim.x) {
            unsigned int top_slot = candidate / cluster_size;
            unsigned int offset = candidate - top_slot * cluster_size;
            unsigned int ordered_pos = top_centroids[top_slot] * cluster_size + offset;
            if (ordered_pos >= vocab_size) continue;
            float token_f = token_ordering[ordered_pos];
            if (token_f < 0.0f) continue;
            unsigned int token = (unsigned int)token_f;
            if (token >= vocab_size) continue;
            float score = score_at(token);
            if (score > best_score || (score == best_score && token < best_token)) {
                best_score = score;
                best_token = token;
            }
        }
    }

    block_values[threadIdx.x] = best_score;
    block_indices[threadIdx.x] = best_token;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1u) {
        if (threadIdx.x < stride) {
            float rhs_score = block_values[threadIdx.x + stride];
            unsigned int rhs_token = block_indices[threadIdx.x + stride];
            float lhs_score = block_values[threadIdx.x];
            unsigned int lhs_token = block_indices[threadIdx.x];
            if (rhs_score > lhs_score || (rhs_score == lhs_score && rhs_token < lhs_token)) {
                block_values[threadIdx.x] = rhs_score;
                block_indices[threadIdx.x] = rhs_token;
            }
        }
        __syncthreads();
    }
    if (threadIdx.x == 0u) dst[0] = block_indices[0];
}

template<typename ScoreAt>
__device__ __forceinline__ void antfly_mtp_masked_select_impl(
    unsigned int* dst,
    const float* assistant_hidden,
    ScoreAt score_at,
    const void* centroid_weight,
    const float* token_ordering,
    unsigned int hidden_size,
    unsigned int vocab_size,
    unsigned int num_centroids,
    unsigned int top_k,
    unsigned int use_inverse_ordering,
    unsigned int centroid_weight_dtype
) {
    __shared__ float centroid_scores[4096];

    if (vocab_size == 0u || hidden_size == 0u || num_centroids == 0u || num_centroids > 4096u || top_k == 0u) {
        if (threadIdx.x == 0u) dst[0] = 0u;
        return;
    }
    if (top_k > 128u) top_k = 128u;
    unsigned int cluster_size = vocab_size / num_centroids;
    if (cluster_size == 0u) {
        if (threadIdx.x == 0u) dst[0] = 0u;
        return;
    }

    for (unsigned int centroid = threadIdx.x; centroid < num_centroids; centroid += blockDim.x) {
        unsigned int row_base = centroid * hidden_size;
        float sum = 0.0f;
        for (unsigned int i = 0u; i < hidden_size; ++i) {
            sum += assistant_hidden[i] * antfly_mtp_load_preproject_weight(centroid_weight, row_base + i, centroid_weight_dtype);
        }
        centroid_scores[centroid] = sum;
    }
    __syncthreads();

    antfly_mtp_rank_and_select(dst, score_at, centroid_scores, token_ordering, vocab_size, num_centroids, top_k, use_inverse_ordering, cluster_size);
}

// tile-codegen:begin selection.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_mtp_masked_select_f32(ANTFLY_CUDA_GEMMA4_MTP_MASKED_SELECT_F32_PARAMS) {
    antfly_mtp_masked_select_impl(dst, assistant_hidden, antfly_mtp_logits_score{logits}, centroid_weight, token_ordering, hidden_size, vocab_size, num_centroids, top_k, use_inverse_ordering, centroid_weight_dtype);
}
// tile-codegen:end selection.direct.1 family

// tile-codegen:begin selection.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_mtp_centroid_scores_hidden_f32(
    float* centroid_scores,
    const float* assistant_hidden,
    const void* centroid_weight,
    unsigned int hidden_size,
    unsigned int num_centroids,
    unsigned int centroid_weight_dtype
) {
    __shared__ float partial[256];
    unsigned int centroid = blockIdx.x;
    unsigned int tid = threadIdx.x;
    if (centroid >= num_centroids || hidden_size == 0u) return;

    unsigned int row_base = centroid * hidden_size;
    float sum = 0.0f;
    for (unsigned int i = tid; i < hidden_size; i += blockDim.x) {
        sum += assistant_hidden[i] * antfly_mtp_load_preproject_weight(centroid_weight, row_base + i, centroid_weight_dtype);
    }
    partial[tid] = sum;
    __syncthreads();
        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            partial[tid] += partial[tid + stride];
        }
        __syncthreads();
    }

    if (tid == 0u) centroid_scores[centroid] = partial[0];
}
// tile-codegen:end selection.direct.2 family

// tile-codegen:begin selection.direct.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_mtp_centroid_topk_u32(
    unsigned int* top_centroids,
    const float* centroid_scores,
    unsigned int num_centroids,
    unsigned int top_k
) {
    __shared__ float top_scores[128];
    __shared__ unsigned int top_ids[128];
    if (threadIdx.x != 0u) return;
    if (top_k > 128u) top_k = 128u;
    if (top_k == 0u) return;
    for (unsigned int i = 0u; i < top_k; ++i) {
        top_scores[i] = -3.402823466e+38f;
        top_ids[i] = 0u;
    }
    for (unsigned int centroid = 0u; centroid < num_centroids; ++centroid) {
        float score = centroid_scores[centroid];
        unsigned int insert_at = top_k;
        for (unsigned int i = 0u; i < top_k; ++i) {
            if (score > top_scores[i]) {
                insert_at = i;
                break;
            }
        }
        if (insert_at == top_k) continue;
        for (unsigned int i = top_k - 1u; i > insert_at; --i) {
            top_scores[i] = top_scores[i - 1u];
            top_ids[i] = top_ids[i - 1u];
        }
        top_scores[insert_at] = score;
        top_ids[insert_at] = centroid;
    }
    for (unsigned int i = 0u; i < top_k; ++i) top_centroids[i] = top_ids[i];
}
// tile-codegen:end selection.direct.3 family

// tile-codegen:begin selection.direct.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_mtp_restricted_lm_head_scores_f32(
    float* partial_values,
    unsigned int* partial_tokens,
    const float* assistant_hidden,
    const void* lm_head_weight,
    const float* token_ordering,
    const unsigned int* top_centroids,
    unsigned int hidden_size,
    unsigned int vocab_size,
    unsigned int num_centroids,
    unsigned int top_k,
    unsigned int lm_head_dtype
) {
    __shared__ float partial[256];
    unsigned int candidate = blockIdx.x;
    unsigned int tid = threadIdx.x;
    unsigned int cluster_size = num_centroids == 0u ? 0u : vocab_size / num_centroids;
    unsigned int candidate_count = top_k * cluster_size;
    if (candidate >= candidate_count || cluster_size == 0u || hidden_size == 0u) return;

    unsigned int top_slot = candidate / cluster_size;
    unsigned int offset = candidate - top_slot * cluster_size;
    unsigned int ordered_pos = top_centroids[top_slot] * cluster_size + offset;
    float token_f = ordered_pos < vocab_size ? token_ordering[ordered_pos] : -1.0f;
    unsigned int token = token_f >= 0.0f ? (unsigned int)token_f : 0u;
    bool valid = token_f >= 0.0f && token < vocab_size;

    float sum = valid ? 0.0f : -3.402823466e+38f;
    if (valid) {
        unsigned int row_base = token * hidden_size;
        for (unsigned int i = tid; i < hidden_size; i += blockDim.x) {
            sum += assistant_hidden[i] * antfly_mtp_load_preproject_weight(lm_head_weight, row_base + i, lm_head_dtype);
        }
    }
    partial[tid] = sum;
    __syncthreads();
        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            partial[tid] += partial[tid + stride];
        }
        __syncthreads();
    }

    if (tid == 0u) {
        partial_values[candidate] = partial[0];
        partial_tokens[candidate] = token;
    }
}
// tile-codegen:end selection.direct.4 family

// tile-codegen:begin selection.direct.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_mtp_reduce_token_scores_f32(
    unsigned int* dst,
    const float* partial_values,
    const unsigned int* partial_tokens,
    unsigned int candidate_count
) {
    __shared__ float block_values[256];
    __shared__ unsigned int block_indices[256];
    unsigned int tid = threadIdx.x;
    float best_score = -3.402823466e+38f;
    unsigned int best_token = 0u;
    for (unsigned int i = tid; i < candidate_count; i += blockDim.x) {
        float score = partial_values[i];
        unsigned int token = partial_tokens[i];
        if (score > best_score || (score == best_score && token < best_token)) {
            best_score = score;
            best_token = token;
        }
    }
    block_values[tid] = best_score;
    block_indices[tid] = best_token;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1u) {
        if (tid < stride) {
            float rhs_score = block_values[tid + stride];
            unsigned int rhs_token = block_indices[tid + stride];
            float lhs_score = block_values[tid];
            unsigned int lhs_token = block_indices[tid];
            if (rhs_score > lhs_score || (rhs_score == lhs_score && rhs_token < lhs_token)) {
                block_values[tid] = rhs_score;
                block_indices[tid] = rhs_token;
            }
        }
        __syncthreads();
    }

    if (tid == 0u) dst[0] = block_indices[0];
}
// tile-codegen:end selection.direct.5 family

// tile-codegen:begin selection.direct.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_mtp_masked_argmax_f32(
    unsigned int* dst,
    const float* logits,
    const float* centroid_logits,
    const float* token_ordering,
    unsigned int vocab_size,
    unsigned int num_centroids,
    unsigned int top_k,
    unsigned int use_inverse_ordering
) {

    if (vocab_size == 0u || num_centroids == 0u || top_k == 0u) {
        if (threadIdx.x == 0u) dst[0] = 0u;
        return;
    }
    if (top_k > 128u) top_k = 128u;
    unsigned int cluster_size = vocab_size / num_centroids;
    if (cluster_size == 0u) {
        if (threadIdx.x == 0u) dst[0] = 0u;
        return;
    }

    antfly_mtp_rank_and_select(dst, antfly_mtp_logits_score{logits}, centroid_logits, token_ordering, vocab_size, num_centroids, top_k, use_inverse_ordering, cluster_size);
}
// tile-codegen:end selection.direct.7 family

__device__ bool antfly_gemma4_mtp_token_is_eos_u32(unsigned int token, const int* eos_token_ids, unsigned int eos_count) {
    for (unsigned int i = 0u; i < eos_count; ++i) {
        int eos = eos_token_ids[i];
        if (eos >= 0 && token == (unsigned int)eos) return true;
    }
    return false;
}

// tile-codegen:begin selection.direct.8 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_mtp_verify_commit_u32(
    unsigned int* result,
    const unsigned int* target_choices,
    const long long* draft_tokens,
    const int* eos_token_ids,
    unsigned int draft_count,
    unsigned int eos_count,
    unsigned int accept_bonus
) {
    if (threadIdx.x != 0u || blockIdx.x != 0u) return;

    unsigned int matched_drafts = 0u;
    unsigned int accepted = 0u;
    unsigned int correction_added = 0u;
    unsigned int had_bonus = 0u;
    unsigned int bonus_skipped = 0u;
    unsigned int hit_eos = 0u;
    unsigned int correction_token = 0u;
    unsigned int bonus_token = 0u;
    unsigned int invalid_model_output = 0u;

    for (unsigned int i = 0u; i < draft_count; ++i) {
        long long draft_raw = draft_tokens[i];
        if (draft_raw < 0ll) {
            invalid_model_output = 1u;
            break;
        }
        unsigned int draft = (unsigned int)draft_raw;
        unsigned int target_choice = target_choices[i];
        if (target_choice == draft) {
            matched_drafts += 1u;
            accepted += 1u;
            if (antfly_gemma4_mtp_token_is_eos_u32(target_choice, eos_token_ids, eos_count)) {
                hit_eos = 1u;
                break;
            }
        } else {
            correction_added = 1u;
            correction_token = target_choice;
            accepted = matched_drafts + 1u;
            if (antfly_gemma4_mtp_token_is_eos_u32(target_choice, eos_token_ids, eos_count)) {
                hit_eos = 1u;
            }
            break;
        }
    }

    unsigned int can_bonus = (invalid_model_output == 0u && matched_drafts == draft_count && hit_eos == 0u) ? 1u : 0u;
    if (can_bonus != 0u && accept_bonus != 0u) {
        had_bonus = 1u;
        bonus_token = target_choices[draft_count];
        accepted += 1u;
        if (antfly_gemma4_mtp_token_is_eos_u32(bonus_token, eos_token_ids, eos_count)) {
            hit_eos = 1u;
        }
    } else if (can_bonus != 0u) {
        bonus_skipped = 1u;
    }

    unsigned int commit_forward_required = (correction_added != 0u || had_bonus != 0u) ? 1u : 0u;
    unsigned int accepted_hidden_valid = (accepted != 0u && commit_forward_required == 0u) ? 1u : 0u;
    unsigned int accepted_hidden_row = accepted_hidden_valid != 0u ? accepted - 1u : 0xffffffffu;

    result[0] = matched_drafts;
    result[1] = accepted;
    result[2] = correction_added;
    result[3] = had_bonus;
    result[4] = bonus_skipped;
    result[5] = hit_eos;
    result[6] = commit_forward_required;
    result[7] = accepted_hidden_valid;
    result[8] = accepted_hidden_row;
    result[9] = correction_token;
    result[10] = bonus_token;
    result[11] = invalid_model_output;
}
// tile-codegen:end selection.direct.8 family

// tile-codegen:begin quant_cuda.dense_f32.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_bias_f32(
    float* dst,
    const float* input,
    const float* weight,
    const float* bias,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * out_dim;
    if (idx >= total) return;
    unsigned int row = idx / out_dim;
    unsigned int col = idx - row * out_dim;
    float acc = bias[col];
    for (unsigned int k = 0; k < in_dim; ++k) {
        acc += input[row * in_dim + k] * weight[col * in_dim + k];

    }

    dst[idx] = acc;
}
// tile-codegen:end quant_cuda.dense_f32.3 family

// tile-codegen:begin elementwise.direct.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_bias_rows_f32(
    float* dst,
    const float* bias,
    unsigned int rows,
    unsigned int out_dim
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * out_dim;
    if (idx >= total) return;
    unsigned int col = idx % out_dim;
    dst[idx] += bias[col];
}
// tile-codegen:end elementwise.direct.7 family

// Dense tensor-core epilogue used by encoder/span-head MLPs. The GEMM output
// is already resident in F32; apply bias and ReLU in-place so large prefill
// shapes do not make a second full-tensor allocation and memory pass.
// tile-codegen:begin elementwise.direct.8 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_bias_relu_rows_f32(
    float* dst,
    const float* bias,
    unsigned int rows,
    unsigned int out_dim
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * out_dim;
    if (idx >= total) return;
    unsigned int col = idx % out_dim;
    float value = dst[idx] + bias[col];
    dst[idx] = value > 0.0f ? value : 0.0f;
}
// tile-codegen:end elementwise.direct.8 family

// tile-codegen:begin projection.epilogue family (do not edit; run: zig build tile-kernel-codegen -- --write)
template <unsigned int ROWS_PER_BLOCK, unsigned int COLS, unsigned int MODE>
__device__ void antfly_linear_bias_f32_tile_rows_cols(
    float* dst,
    const float* input,
    const float* weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int col_tile = blockIdx.x * COLS;
    unsigned int row_base = blockIdx.y * ROWS_PER_BLOCK;
    unsigned int tid = threadIdx.x;
    __shared__ float partial[ROWS_PER_BLOCK][COLS][256];
    float acc[ROWS_PER_BLOCK][COLS];
#include "../kernels/projection_rows_cols_init.cuh"

    for (unsigned int k = tid; k < in_dim; k += 256u) {
        float x[ROWS_PER_BLOCK];
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            unsigned int row = row_base + r;
            x[r] = row < rows ? input[row * in_dim + k] : 0.0f;
        }
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                float w = weight[col * in_dim + k];
                #pragma unroll
                for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                    acc[r][c] += x[r] * w;
                }
            }
        }
    }

    #pragma unroll
    for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) partial[r][c][tid] = acc[r][c];
    }
#include "../kernels/projection_rows_cols_tree.cuh"
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            unsigned int row = row_base + r;
            if (row >= rows) continue;
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col >= out_dim) continue;
                float y = partial[r][c][0] + bias[col];
                if (MODE == 1u && y < 0.0f) y = 0.0f;
                if (MODE == 2u) y = 0.5f * y * (1.0f + tanhf(0.7978845608028654f * (y + 0.044715f * y * y * y)));
                unsigned int idx = row * out_dim + col;
                if (MODE == 3u) y += residual[idx];
                dst[idx] = y;
            }
        }
    }
}
// tile-codegen:end projection.epilogue family

// tile-codegen:begin quant_cuda.linear_f32_tile.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_bias_f32_tile4_r2(
    float* dst,
    const float* input,
    const float* weight,
    const float* bias,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_linear_bias_f32_tile_rows_cols<2u, 4u, 0u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_bias_relu_f32_tile4_r2(
    float* dst,
    const float* input,
    const float* weight,
    const float* bias,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_linear_bias_f32_tile_rows_cols<2u, 4u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_bias_gelu_f32_tile4_r2(
    float* dst,
    const float* input,
    const float* weight,
    const float* bias,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_linear_bias_f32_tile_rows_cols<2u, 4u, 2u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_bias_add_f32_tile4_r2(
    float* dst,
    const float* input,
    const float* weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_linear_bias_f32_tile_rows_cols<2u, 4u, 3u>(dst, input, weight, bias, residual, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.linear_f32_tile.0 family

// Projection count is an unrolled specialization, never a runtime loop.
template<unsigned int Count>
__device__ __forceinline__ void antfly_linear_grouped_bias_tile4_r2(
    float* const (&outputs)[Count], const float* input,
    const float* const (&weights)[Count], const float* const (&biases)[Count],
    unsigned int rows, unsigned int in_dim, unsigned int out_dim)
{
    unsigned int col_tile = blockIdx.x * 4u;
    unsigned int row_base = blockIdx.y * 2u;
    unsigned int tid = threadIdx.x;
    __shared__ float partial[Count][2][4][256];
    float acc[Count][2][4];
    #pragma unroll
    for (unsigned int r = 0; r < 2u; ++r) {
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            #pragma unroll
            for (unsigned int p = 0; p < Count; ++p) acc[p][r][c] = 0.0f;
        }
    }

    for (unsigned int k = tid; k < in_dim; k += 256u) {
        float x[2];
        #pragma unroll
        for (unsigned int r = 0; r < 2u; ++r) {
            unsigned int row = row_base + r;
            x[r] = row < rows ? input[row * in_dim + k] : 0.0f;
        }
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                float w[Count];
                #pragma unroll
                for (unsigned int p = 0; p < Count; ++p) w[p] = weights[p][col * in_dim + k];
                #pragma unroll
                for (unsigned int r = 0; r < 2u; ++r) {
                    #pragma unroll
                    for (unsigned int p = 0; p < Count; ++p) acc[p][r][c] += x[r] * w[p];
                }
            }
        }
    }

    #pragma unroll
    for (unsigned int r = 0; r < 2u; ++r) {
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            #pragma unroll
            for (unsigned int p = 0; p < Count; ++p) partial[p][r][c][tid] = acc[p][r][c];
        }
    }
    __syncthreads();
    for (unsigned int stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) {
            #pragma unroll
            for (unsigned int r = 0; r < 2u; ++r) {
                #pragma unroll
                for (unsigned int c = 0; c < 4u; ++c) {
                    #pragma unroll
                    for (unsigned int p = 0; p < Count; ++p) partial[p][r][c][tid] += partial[p][r][c][tid + stride];
                }
            }
        }
        __syncthreads();
    }
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int r = 0; r < 2u; ++r) {
            unsigned int row = row_base + r;
            if (row >= rows) continue;
            #pragma unroll
            for (unsigned int c = 0; c < 4u; ++c) {
                unsigned int col = col_tile + c;
                if (col >= out_dim) continue;
                unsigned int out_idx = row * out_dim + col;
                #pragma unroll
                for (unsigned int p = 0; p < Count; ++p) outputs[p][out_idx] = partial[p][r][c][0] + biases[p][col];
            }
        }
    }
}

// tile-codegen:begin quant_cuda.linear_f32_tile.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_pair_bias_f32_tile4_r2(ANTFLY_CUDA_LINEAR_PAIR_BIAS_F32_TILE4_R2_PARAMS) {
    float* outputs[] = {dst_a, dst_b};
    const float* weights[] = {weight_a, weight_b};
    const float* biases[] = {bias_a, bias_b};
    antfly_linear_grouped_bias_tile4_r2<2>(outputs, input, weights, biases, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_triple_bias_f32_tile4_r2(ANTFLY_CUDA_LINEAR_TRIPLE_BIAS_F32_TILE4_R2_PARAMS) {
    float* outputs[] = {dst_a, dst_b, dst_c};
    const float* weights[] = {weight_a, weight_b, weight_c};
    const float* biases[] = {bias_a, bias_b, bias_c};
    antfly_linear_grouped_bias_tile4_r2<3>(outputs, input, weights, biases, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.linear_f32_tile.1 family

// One RMS reduction schedule; epilogues specialize before device code generation.
// ScaleStage: 0=none, 1=scale normalized value before residual, 2=scale final sum.
// tile-codegen:begin normalization.epilogue family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Keep the original 256-thread reduction tree, but publish its final five
// levels with warp shuffles instead of block-wide barriers.
__device__ __forceinline__ float antfly_rms_sum_tree_256_f32(float value, float* partial) {
    const unsigned tid = threadIdx.x;
    partial[tid] = value;
    __syncthreads();
    if (tid < 32u) {
        const float a = partial[tid] + partial[tid + 128u];
        const float b = partial[tid + 64u] + partial[tid + 192u];
        const float c = partial[tid + 32u] + partial[tid + 160u];
        const float d = partial[tid + 96u] + partial[tid + 224u];
        float sum = (a + b) + (c + d);
        for (unsigned offset = 16u; offset != 0u; offset >>= 1u) {
            sum += __shfl_down_sync(0xffffffffu, sum, offset);
        }
        if (tid == 0u) partial[0] = sum;
    }
    __syncthreads();
    return partial[0];
}
// Short register-row norms cannot hide dependent global loads behind
// other rows. Retain the strided inputs/weights/residuals in registers across
// the reduction. Each lane accumulates in exactly the original order.
// Op 0: weighted RMS; 1: weighted RMS + residual; 2: scale after residual.
template <unsigned Op>
__device__ __forceinline__ void antfly_rms_register_2560_f32(
    float* dst, const float* input, const float* weight,
    const float* residual, const float* scalar, float eps
) {
    const unsigned tid = threadIdx.x;
    const unsigned base = blockIdx.x * 2560u;
    __shared__ float partial[256];
    float values[10], weights[10], residuals[10];
#pragma unroll
    for (unsigned j = 0u; j < 10u; ++j) {
        const unsigned i = tid + j * 256u;
        values[j] = input[base + i];
        weights[j] = weight[i];
        if (Op != 0u) residuals[j] = residual[base + i];
    }
    float sum = 0.0f;
#pragma unroll
    for (unsigned j = 0u; j < 10u; ++j) sum += values[j] * values[j];
    const float sumsq = antfly_rms_sum_tree_256_f32(sum, partial);
    // Match the historical runtime-divisor rounding, even though this shape
    // is specialized: a constant reciprocal multiply is not equivalent.
    float mean;
    asm volatile("div.rn.f32 %0, %1, %2;" : "=f"(mean) : "f"(sumsq), "f"(2560.0f));
    const float scale = rsqrtf(mean + eps);
    const float output_scale = Op == 2u ? scalar[0] : 1.0f;
#pragma unroll
    for (unsigned j = 0u; j < 10u; ++j) {
        float value = values[j] * scale * weights[j];
        if (Op != 0u) value += residuals[j];
        if (Op == 2u) value *= output_scale;
        dst[base + tid + j * 256u] = value;
    }
}
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
// Short register-row norms cannot hide dependent global loads behind
// other rows. Retain the strided inputs/weights/residuals in registers across
// the reduction. Each lane accumulates in exactly the original order.
// Op 0: weighted RMS; 1: weighted RMS + residual; 2: scale after residual.
template <unsigned Op>
__device__ __forceinline__ void antfly_rms_register_2816_f32(
    float* dst, const float* input, const float* weight,
    const float* residual, const float* scalar, float eps
) {
    const unsigned tid = threadIdx.x;
    const unsigned base = blockIdx.x * 2816u;
    __shared__ float partial[256];
    float values[11], weights[11], residuals[11];
#pragma unroll
    for (unsigned j = 0u; j < 11u; ++j) {
        const unsigned i = tid + j * 256u;
        values[j] = input[base + i];
        weights[j] = weight[i];
        if (Op != 0u) residuals[j] = residual[base + i];
    }
    float sum = 0.0f;
#pragma unroll
    for (unsigned j = 0u; j < 11u; ++j) sum += values[j] * values[j];
    const float sumsq = antfly_rms_sum_tree_256_f32(sum, partial);
    // Match the historical runtime-divisor rounding, even though this shape
    // is specialized: a constant reciprocal multiply is not equivalent.
    float mean;
    asm volatile("div.rn.f32 %0, %1, %2;" : "=f"(mean) : "f"(sumsq), "f"(2816.0f));
    const float scale = rsqrtf(mean + eps);
    const float output_scale = Op == 2u ? scalar[0] : 1.0f;
#pragma unroll
    for (unsigned j = 0u; j < 11u; ++j) {
        float value = values[j] * scale * weights[j];
        if (Op != 0u) value += residuals[j];
        if (Op == 2u) value *= output_scale;
        dst[base + tid + j * 256u] = value;
    }
}
#endif
template<bool Weighted, bool Residual, bool Bf16, int ScaleStage>
__device__ __forceinline__ void antfly_rms_norm_impl(
    float* dst, unsigned short* dst_bf16, const float* input,
    const float* weight, const float* residual, const float* scalar,
    unsigned int rows, unsigned int dim, float eps)
{
    unsigned int row = blockIdx.x;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    const unsigned int base = row * dim;
    __shared__ float partial[256];
    const float scale = antfly_row_rms_tree_inverse(dim, eps, partial,
        [&](unsigned i) { return input[base + i]; });
    float output_scale = 1.0f;
    if (ScaleStage != 0) output_scale = scalar[0];
    for (unsigned int i = tid; i < dim; i += blockDim.x) {
        unsigned int idx = base + i;
        float value = input[idx] * scale;
        if (Weighted) value = value * weight[i];
        if (ScaleStage == 1) value = value * output_scale;
        if (Residual) value = value + residual[idx];
        if (ScaleStage == 2) value = value * output_scale;
        dst[idx] = value;
        if (Bf16) dst_bf16[idx] = antfly_f32_to_bf16(value);
    }
}
// tile-codegen:end normalization.epilogue family

// tile-codegen:begin rms_norm.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_rms_norm_f32(ANTFLY_CUDA_RMS_NORM_PARAMS) {
    if (blockIdx.x >= rows) return;
    if (dim == 2560u && blockDim.x == 256u) {
        antfly_rms_register_2560_f32<0u>(dst, input, weight, nullptr, nullptr, eps);
        return;
    }
    antfly_rms_norm_impl<true, false, false, 0>(dst, nullptr, input, weight, nullptr, nullptr, rows, dim, eps);
}

extern "C" __global__ void antfly_rms_norm_f32_bf16(ANTFLY_CUDA_RMS_NORM_F32_BF16_PARAMS) {
    antfly_rms_norm_impl<true, false, true, 0>(dst, dst_bf16, input, weight, nullptr, nullptr, rows, dim, eps);
}

extern "C" __global__ void antfly_rms_norm_add_f32(ANTFLY_CUDA_RMS_NORM_ADD_PARAMS) {
    if (blockIdx.x >= rows) return;
    if (dim == 2560u && blockDim.x == 256u) {
        antfly_rms_register_2560_f32<1u>(dst, input, weight, residual, nullptr, eps);
        return;
    }
    antfly_rms_norm_impl<true, true, false, 0>(dst, nullptr, input, weight, residual, nullptr, rows, dim, eps);
}

extern "C" __global__ void antfly_rms_norm_add_f32_bf16(ANTFLY_CUDA_RMS_NORM_ADD_F32_BF16_PARAMS) {
    antfly_rms_norm_impl<true, true, true, 0>(dst, dst_bf16, input, weight, residual, nullptr, rows, dim, eps);
}

extern "C" __global__ void antfly_rms_norm_add_mul_scalar_f32(ANTFLY_CUDA_RMS_NORM_ADD_MUL_SCALAR_PARAMS) {
    antfly_rms_norm_impl<true, true, false, 1>(dst, nullptr, input, weight, residual, scalar, rows, dim, eps);
}

extern "C" __global__ void antfly_rms_norm_add_output_scale_f32(ANTFLY_CUDA_RMS_NORM_ADD_MUL_SCALAR_PARAMS) {
    if (blockIdx.x >= rows) return;
    if (dim == 2560u && blockDim.x == 256u) {
        antfly_rms_register_2560_f32<2u>(dst, input, weight, residual, scalar, eps);
        return;
    }
    antfly_rms_norm_impl<true, true, false, 2>(dst, nullptr, input, weight, residual, scalar, rows, dim, eps);
}

extern "C" __global__ void antfly_rms_norm_bare_f32(ANTFLY_CUDA_RMS_NORM_BARE_PARAMS) {
    antfly_rms_norm_impl<false, false, false, 0>(dst, nullptr, input, nullptr, nullptr, nullptr, rows, dim, eps);
}


#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
extern "C" __global__ void antfly_rms_norm_f32_register_2816(ANTFLY_CUDA_RMS_NORM_PARAMS) {
    antfly_rms_register_2816_f32<0>(dst, input, weight, nullptr, nullptr, eps);
}
extern "C" __global__ void antfly_rms_norm_add_f32_register_2816(ANTFLY_CUDA_RMS_NORM_ADD_PARAMS) {
    antfly_rms_register_2816_f32<1>(dst, input, weight, residual, nullptr, eps);
}
#endif
// tile-codegen:end rms_norm.0 family

// Gemma 4 A4B branches three RMSNorms from the same attention residual. Share
// the denominator reduction while preserving the ordinary RMSNorm reduction
// order, then materialize the three independently weighted outputs.
// tile-codegen:begin rms_norm.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_a4b_rms_norm_triple_f32(ANTFLY_CUDA_GEMMA4_A4B_RMS_NORM_TRIPLE_PARAMS) {
    const unsigned int row = blockIdx.x;
    if (row >= rows) return;
    const unsigned int tid = threadIdx.x;
    const unsigned int base = row * dim;
    __shared__ float partial[256];
    const float scale = antfly_row_rms_tree_inverse(dim, eps, partial,
        [&](unsigned i) { return input[base + i]; });

    for (unsigned int i = tid; i < dim; i += blockDim.x) {
        const unsigned int idx = base + i;
        const float normalized = input[idx] * scale;
        first[idx] = normalized * first_weight[i];
        second[idx] = normalized * second_weight[i];
        third[idx] = normalized * third_weight[i];
    }
}

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
__device__ __forceinline__ float antfly_register_row_rms_inverse_2816(
    float partial_sum, float* partial, float eps) {
    const float sum = antfly_rms_sum_tree_256_f32(partial_sum, partial);
    float mean;
    asm volatile("div.rn.f32 %0, %1, %2;" : "=f"(mean) : "f"(sum), "f"(2816.0f));
    return rsqrtf(mean + eps);
}

extern "C" __global__ void antfly_rms_norm_triple_f32_register_2816(ANTFLY_CUDA_GEMMA4_A4B_RMS_NORM_TRIPLE_PARAMS) {
    __shared__ float partial[256];
    float x[11], w0[11], w1[11], w2[11];
    float sum = 0.0f;
    #pragma unroll
    for (unsigned j = 0; j < 11; ++j) {
        const unsigned i = threadIdx.x + 256 * j;
        x[j] = input[i];
        w0[j] = first_weight[i];
        w1[j] = second_weight[i];
        w2[j] = third_weight[i];
        sum += x[j] * x[j];
    }
    const float scale = antfly_register_row_rms_inverse_2816(sum, partial, eps);
    #pragma unroll
    for (unsigned j = 0; j < 11; ++j) {
        const unsigned i = threadIdx.x + 256 * j;
        const float normalized = x[j] * scale;
        first[i] = normalized * w0[j];
        second[i] = normalized * w1[j];
        third[i] = normalized * w2[j];
    }
}
#endif
// tile-codegen:end rms_norm.1 family

// Fused Gemma 4 A4B parallel-FFN epilogue:
//   rms(shared) + rms(routed) -> rms(combined) + attention residual.
// The output buffer temporarily holds the rounded combined value so the final
// denominator and result match the materialized unfused chain.
// tile-codegen:begin elementwise.direct.9 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_a4b_parallel_ffn_post_residual_f32(
    float* dst,
    const float* shared,
    const float* shared_weight,
    const float* routed,
    const float* routed_weight,
    const float* combined_weight,
    const float* residual,
    unsigned int rows,
    unsigned int dim,
    float eps
) {
    const unsigned int row = blockIdx.x;
    if (row >= rows) return;
    const unsigned int tid = threadIdx.x;
    const unsigned int base = row * dim;
    __shared__ float shared_partial[256];
    __shared__ float routed_partial[256];
    float shared_sumsq = 0.0f;
    float routed_sumsq = 0.0f;
    for (unsigned int i = tid; i < dim; i += blockDim.x) {
        const float shared_value = shared[base + i];
        const float routed_value = routed[base + i];
        shared_sumsq += shared_value * shared_value;
        routed_sumsq += routed_value * routed_value;
    }
    float values[] = {shared_sumsq, routed_sumsq};
    float* const planes[] = {shared_partial, routed_partial};
    antfly_row_tree_statistics(values, planes);
    const float shared_scale = rsqrtf(shared_partial[0] / (float)dim + eps);
    const float routed_scale = rsqrtf(routed_partial[0] / (float)dim + eps);
    // Every lane must consume the two completed reductions before any lane
    // reuses shared_partial for the combined-value reduction below. Without
    // this barrier thread 0 may overwrite shared_partial[0] while another
    // warp is still loading the shared RMS denominator.
    __syncthreads();

    float combined_sumsq = 0.0f;
    for (unsigned int i = tid; i < dim; i += blockDim.x) {
        const unsigned int idx = base + i;
        const float combined =
            shared[idx] * shared_scale * shared_weight[i] +
            routed[idx] * routed_scale * routed_weight[i];
        dst[idx] = combined;
        combined_sumsq += combined * combined;
    }
    float combined_values[] = {combined_sumsq};
    float* const combined_planes[] = {shared_partial};
    antfly_row_tree_statistics(combined_values, combined_planes);
    const float combined_scale = rsqrtf(shared_partial[0] / (float)dim + eps);
    for (unsigned int i = tid; i < dim; i += blockDim.x) {
        const unsigned int idx = base + i;
        dst[idx] = dst[idx] * combined_scale * combined_weight[i] + residual[idx];
    }
}

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
extern "C" __global__ void antfly_parallel_ffn_post_residual_f32_register_2816(
    float* dst, const float* shared, const float* shared_weight, const float* routed,
    const float* routed_weight, const float* combined_weight, const float* residual,
    unsigned rows, unsigned dim, float eps) {
    __shared__ float shared_partial[256], routed_partial[256], combined_partial[256];
    float x[11], y[11], wx[11], wy[11], wc[11], skip[11], combined[11];
    float shared_sum = 0.0f, routed_sum = 0.0f, combined_sum = 0.0f;
    #pragma unroll
    for (unsigned j = 0; j < 11; ++j) {
        const unsigned i = threadIdx.x + 256 * j;
        x[j] = shared[i];
        y[j] = routed[i];
        wx[j] = shared_weight[i];
        wy[j] = routed_weight[i];
        wc[j] = combined_weight[i];
        skip[j] = residual[i];
        shared_sum += x[j] * x[j];
        routed_sum += y[j] * y[j];
    }
    const float shared_scale = antfly_register_row_rms_inverse_2816(shared_sum, shared_partial, eps);
    const float routed_scale = antfly_register_row_rms_inverse_2816(routed_sum, routed_partial, eps);
    #pragma unroll
    for (unsigned j = 0; j < 11; ++j) {
        combined[j] = x[j] * shared_scale * wx[j] + y[j] * routed_scale * wy[j];
        combined_sum += combined[j] * combined[j];
    }
    const float scale = antfly_register_row_rms_inverse_2816(combined_sum, combined_partial, eps);
    #pragma unroll
    for (unsigned j = 0; j < 11; ++j)
        dst[threadIdx.x + 256 * j] = combined[j] * scale * wc[j] + skip[j];
}
#endif
// tile-codegen:end elementwise.direct.9 family

template<bool Add>
__device__ __forceinline__ void antfly_layer_norm_impl(
    float* dst, const float* input, const float* residual, const float* gamma,
    const float* beta, unsigned int rows, unsigned int dim, float eps)
{
    unsigned int row = blockIdx.x;
    if (row >= rows) return;
    const unsigned int base = row * dim;
    __shared__ float sums[256], sumsq[256];
    antfly_row_layer_norm(dim, eps, sums, sumsq,
        [&](unsigned i) {
            float x = input[base + i];
            if (Add) x = x + residual[base + i];
            return x;
        },
        [&](unsigned i, float x, float mean, float inv) {
            dst[base + i] = (x - mean) * inv * gamma[i] + beta[i];
        });
}

// tile-codegen:begin layer_norm.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_layer_norm_f32(ANTFLY_CUDA_LAYER_NORM_PARAMS) {
    antfly_layer_norm_impl<false>(dst, input, nullptr, gamma, beta, rows, dim, eps);
}

extern "C" __global__ void antfly_add_layer_norm_f32(ANTFLY_CUDA_ADD_LAYER_NORM_PARAMS) {
    antfly_layer_norm_impl<true>(dst, a, b, gamma, beta, rows, dim, eps);
}
// tile-codegen:end layer_norm.0 family

// tile-codegen:begin elementwise.direct.10 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_elementwise_f32(
    float* dst,
    const float* a,
    const float* b,
    unsigned int count,
    unsigned int op
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    float x = a[i];
    float y = b ? b[i] : 0.0f;
    float out;
    if (op == 0u) {
        out = x + y;
    } else if (op == 1u) {
        out = x * y;
    } else if (op == 2u) {
        out = antfly_decoder_activation_precise_f32(x, 2u);
    } else if (op == 3u) {
        out = antfly_decoder_activation_precise_f32(x, 0u);
    } else if (op == 4u) {
        out = fmaxf(x, 0.0f);
    } else if (op == 5u) {
        out = antfly_decoder_activation_precise_f32(x, 4u);
    } else if (op == 6u) {
        out = 1.0f / (1.0f + expf(-x));
    } else if (op == 7u) {
        out = tanhf(x);
    } else if (op == 8u) {
        out = x - y;
    } else if (op == 9u) {
        out = x / y;
    } else if (op == 10u) {
        out = -x;
    } else if (op == 11u) {
        out = sqrtf(x);
    } else if (op == 12u) {
        out = rsqrtf(x);
    } else if (op == 13u) {
        out = expf(x);
    } else if (op == 14u) {
        out = logf(x);
    } else if (op == 15u) {
        out = sinf(x);
    } else if (op == 16u) {
        out = cosf(x);
    } else if (op == 17u) {
        out = erff(x);
    } else if (op == 18u) {
        out = fabsf(x);
    } else if (op == 19u) {
        out = x < y ? 1.0f : 0.0f;
    } else if (op == 20u) {
        out = isfinite(x) ? 0.5f * x * (1.0f + erff(x * 0.7071067811865476f)) : 0.0f;
    } else if (op == 21u) {
        if (!isfinite(x)) {
            out = 0.0f;
        } else {
            float cdf = 0.5f * (1.0f + erff(x * 0.7071067811865476f));
            float pdf = expf(-0.5f * x * x) * 0.3989422804014327f;
            float derivative = cdf + x * pdf;
            out = isfinite(derivative) ? y * derivative : 0.0f;
        }
    } else {
        float x2 = x * x;
        float inner = 0.7978845608028654f * (x + 0.044715f * x * x2);
        float derivative;
        if (inner > 10.0f) {
            derivative = 1.0f;
        } else if (inner < -10.0f) {
            derivative = 0.0f;
        } else {
            float t = tanhf(inner);
            derivative = 0.5f * (1.0f + t) + 0.5f * x * (1.0f - t * t) * 0.7978845608028654f * (1.0f + 0.134145f * x2);
        }
        out = isfinite(derivative) ? y * derivative : 0.0f;
    }
    dst[i] = out;
}
// tile-codegen:end elementwise.direct.10 family

// tile-codegen:begin tensor.layout.direct.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_elementwise_broadcast_f32(
    float* dst,
    const float* a,
    const float* b,
    unsigned int count,
    unsigned int a_rank,
    unsigned int b_rank,
    unsigned int output_rank,
    unsigned int op,
    unsigned int a0, unsigned int a1, unsigned int a2, unsigned int a3,
    unsigned int a4, unsigned int a5, unsigned int a6, unsigned int a7,
    unsigned int b0, unsigned int b1, unsigned int b2, unsigned int b3,
    unsigned int b4, unsigned int b5, unsigned int b6, unsigned int b7,
    unsigned int o0, unsigned int o1, unsigned int o2, unsigned int o3,
    unsigned int o4, unsigned int o5, unsigned int o6, unsigned int o7
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= count) return;
    unsigned int a_dims[8] = { a0, a1, a2, a3, a4, a5, a6, a7 };
    unsigned int b_dims[8] = { b0, b1, b2, b3, b4, b5, b6, b7 };
    unsigned int out_dims[8] = { o0, o1, o2, o3, o4, o5, o6, o7 };
    unsigned int coords[8] = { 0u, 0u, 0u, 0u, 0u, 0u, 0u, 0u };
    unsigned int remaining = idx;
    for (int d = (int)output_rank - 1; d >= 0; --d) {
        coords[d] = remaining % out_dims[d];
        remaining /= out_dims[d];
    }
    unsigned int a_idx = 0u;
    for (unsigned int d = 0; d < a_rank; ++d) {
        unsigned int out_d = output_rank - a_rank + d;
        unsigned int coord = a_dims[d] == 1u ? 0u : coords[out_d];
        a_idx = a_idx * a_dims[d] + coord;
    }
    unsigned int b_idx = 0u;
    for (unsigned int d = 0; d < b_rank; ++d) {
        unsigned int out_d = output_rank - b_rank + d;
        unsigned int coord = b_dims[d] == 1u ? 0u : coords[out_d];
        b_idx = b_idx * b_dims[d] + coord;
    }
    float x = a[a_idx];
    float y = b[b_idx];
    if (op == 0u) dst[idx] = x + y;
    else if (op == 1u) dst[idx] = x * y;
    else if (op == 8u) dst[idx] = x - y;
    else if (op == 9u) dst[idx] = x / y;
    else dst[idx] = x < y ? 1.0f : 0.0f;
}
// tile-codegen:end tensor.layout.direct.5 family

// tile-codegen:begin tensor.layout.direct.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_where_f32(
    float* output,
    const float* cond,
    const float* on_true,
    const float* on_false,
    unsigned int count
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx < count) output[idx] = cond[idx] != 0.0f ? on_true[idx] : on_false[idx];
}
// tile-codegen:end tensor.layout.direct.6 family

// Dense dot_general specialization used by training attention gradients.
// Batch dimensions are flattened ahead of the final matrix dimensions:
//   lhs [batch, m, k] when lhs_contract_last != 0, otherwise [batch, k, m]
//   rhs [batch, n, k] when rhs_contract_last != 0, otherwise [batch, k, n]
//   out [batch, m, n]
// tile-codegen:begin projection.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_batched_dot_f32(ANTFLY_CUDA_PRIMITIVE_BATCHED_DOT_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int output_count = batch_count * m * n;
    if (idx >= output_count) return;

    unsigned int col = idx % n;
    unsigned int row_batch = idx / n;
    unsigned int row = row_batch % m;
    unsigned int batch = row_batch / m;
    unsigned int lhs_base = lhs_contract_last != 0u
        ? (batch * m + row) * k
        : batch * k * m + row;
    float acc = 0.0f;
    if (rhs_contract_last != 0u) {
        unsigned int rhs_base = (batch * n + col) * k;
        for (unsigned int inner = 0; inner < k; ++inner) {
            unsigned int lhs_idx = lhs_contract_last != 0u ? lhs_base + inner : lhs_base + inner * m;
            acc += lhs[lhs_idx] * rhs[rhs_base + inner];
        }
    } else {
        unsigned int rhs_base = batch * k * n + col;
        for (unsigned int inner = 0; inner < k; ++inner) {
            unsigned int lhs_idx = lhs_contract_last != 0u ? lhs_base + inner : lhs_base + inner * m;
            acc += lhs[lhs_idx] * rhs[rhs_base + inner * n];
        }
    }
    output[idx] = acc;
}
// tile-codegen:end projection.direct.0 family

// tile-codegen:begin elementwise.direct.11 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_silu_multiply_f32(
    float* dst,
    const float* gate,
    const float* up,
    unsigned int count
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    float x = gate[i];
    dst[i] = (antfly_decoder_activation_precise_f32(x, 2u)) * up[i];
}
// tile-codegen:end elementwise.direct.11 family

// tile-codegen:begin elementwise.direct.12 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_activation_multiply_f32(
    float* dst,
    const float* gate,
    const float* up,
    unsigned int count,
    unsigned int activation
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    float x = gate[i];
    float act = antfly_decoder_activation_precise_f32(x, activation);
    dst[i] = act * up[i];
}
// tile-codegen:end elementwise.direct.12 family

// tile-codegen:begin tensor.layout.direct.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_activation_multiply_slice_last_dim_f32(
    float* dst,
    const float* gate,
    const float* source,
    unsigned int rows,
    unsigned int source_cols,
    unsigned int start,
    unsigned int out_cols,
    unsigned int activation
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = rows * out_cols;
    if (i >= count) return;
    unsigned int row = i / out_cols;
    unsigned int col = i - row * out_cols;
    dst[i] = antfly_decoder_activation_precise_f32(gate[i], activation) * source[row * source_cols + start + col];
}
// tile-codegen:end tensor.layout.direct.7 family

// Strided gate/up activation multiply over the output of a concatenated
// gate|up GEMM. `fused` is row-major [rows, 2*f]: within each row, columns
// [0, f) hold the gate projection and columns [f, 2*f) hold the up
// projection. dst is contiguous [rows, f] with
// dst[r][c] = act(fused[r][c]) * fused[r][f + c]. Activation ids match
// antfly_activation_multiply_f32 (0/1 gelu tanh, 2 silu, 3 relu,
// 4 quick gelu, else relu^2).
// tile-codegen:begin projection.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_activation_multiply_fused_gate_up_f32(
    float* dst,
    const float* fused,
    unsigned int rows,
    unsigned int f,
    unsigned int activation
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = rows * f;
    if (i >= count) return;
    unsigned int row = i / f;
    unsigned int col = i - row * f;
    const float* fused_row = fused + (size_t)row * (2u * f);
    dst[i] = antfly_decoder_activation_precise_f32(fused_row[col], activation) * fused_row[f + col];
}
// tile-codegen:end projection.direct.1 family

// One storage-conversion owner for typed embedding and primitive gather.
template<unsigned int Format, typename Storage>
__device__ __forceinline__ float antfly_dense_storage_f32(const Storage* values, unsigned long long at) {
    if (Format == 0u) return values[at];
    if (Format == 1u) return antfly_bf16_to_f32(values[at]);
    return __half2float(reinterpret_cast<const __half*>(values)[at]);
}

template<unsigned int Format, typename Weight, typename Index>
__device__ __forceinline__ void antfly_embedding_dense_impl(
    float* dst, const Weight* weight, const Index* ids,
    unsigned int total, unsigned int dim, float scale)
{
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = total * dim;
    if (idx >= count) return;
    unsigned int row = idx / dim;
    unsigned int col = idx - row * dim;
    unsigned long long id = sizeof(Index) == 4 ? (unsigned long long)((unsigned int)ids[row]) : (unsigned long long)ids[row];
    unsigned long long at = id * dim + col;
    float value = antfly_dense_storage_f32<Format>(weight, at);
    dst[idx] = value * scale;
}

// tile-codegen:begin reduce.embedding_lookup family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_embedding_lookup_f32(
    float* dst,
    const float* weight,
    const long long* ids,
    unsigned int total,
    unsigned int dim,
    float scale
) {
    antfly_embedding_dense_impl<0u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_bf16_weight_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_BF16_WEIGHT_F32_PARAMS) {
    antfly_embedding_dense_impl<1u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_f16_weight_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_BF16_WEIGHT_F32_PARAMS) {
    antfly_embedding_dense_impl<2u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_i32_f32(
    float* dst,
    const float* weight,
    const int* ids,
    unsigned int total,
    unsigned int dim,
    float scale
) {
    antfly_embedding_dense_impl<0u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_i32_bf16_weight_f32(
    float* dst,
    const unsigned short* weight,
    const int* ids,
    unsigned int total,
    unsigned int dim,
    float scale
) {
    antfly_embedding_dense_impl<1u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_i32_f16_weight_f32(
    float* dst,
    const unsigned short* weight,
    const int* ids,
    unsigned int total,
    unsigned int dim,
    float scale
) {
    antfly_embedding_dense_impl<2u>(dst, weight, ids, total, dim, scale);
}
// tile-codegen:end reduce.embedding_lookup family

// tile-codegen:begin tensor.layout.direct.8 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_take_rows_f32(
    float* dst,
    const float* input,
    const unsigned int* row_ids,
    unsigned int source_rows,
    unsigned int rows,
    unsigned int dim
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = rows * dim;
    if (idx >= count) return;
    unsigned int row = idx / dim;
    unsigned int col = idx - row * dim;
    unsigned int src_row = row_ids[row];
    dst[idx] = src_row < source_rows ? input[src_row * dim + col] : 0.0f;
}
// tile-codegen:end tensor.layout.direct.8 family

// tile-codegen:begin sequence.transforms.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gliner_gather_concat_relu_f32(
    float* dst,
    const float* start,
    const float* end,
    const unsigned int* start_rows,
    const unsigned int* end_rows,
    unsigned int source_rows,
    unsigned int rows,
    unsigned int dim
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int out_dim = dim * 2u;
    unsigned int count = rows * out_dim;
    if (idx >= count) return;
    unsigned int row = idx / out_dim;
    unsigned int col = idx - row * out_dim;
    bool is_end = col >= dim;
    unsigned int inner_col = is_end ? col - dim : col;
    unsigned int src_row = is_end ? end_rows[row] : start_rows[row];
    const float* src = is_end ? end : start;
    float y = src_row < source_rows ? src[src_row * dim + inner_col] : 0.0f;
    dst[idx] = y < 0.0f ? 0.0f : y;
}
// tile-codegen:end sequence.transforms.direct.0 family

// tile-codegen:begin tensor.layout.direct.9 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_slice_last_dim_f32(
    float* dst,
    const float* input,
    unsigned int rows,
    unsigned int cols,
    unsigned int start,
    unsigned int out_cols
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = rows * out_cols;
    if (idx >= count) return;
    unsigned int row = idx / out_cols;
    unsigned int col = idx - row * out_cols;
    dst[idx] = input[row * cols + start + col];
}
// tile-codegen:end tensor.layout.direct.9 family

// tile-codegen:begin sequence.transforms.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gliner_word_embeddings_f32(
    float* dst,
    const float* hidden,
    const long long* words_mask,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int hidden_size,
    unsigned int num_words
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = (batch * num_words) * hidden_size;
    if (idx >= count) return;
    unsigned int row = idx / hidden_size;
    unsigned int col = idx - row * hidden_size;
    unsigned int word = row % num_words;
    unsigned int batch_index = row / num_words;
    long long wanted = (long long)(word + 1u);
    unsigned int token_base = batch_index * seq_len;
    unsigned int hidden_base = token_base * hidden_size + col;
    for (unsigned int token = 0u; token < seq_len; ++token) {
        if (words_mask[token_base + token] == wanted) {
            dst[idx] = hidden[hidden_base + token * hidden_size];
            return;
        }
    }
    dst[idx] = 0.0f;
}
// tile-codegen:end sequence.transforms.direct.1 family

// tile-codegen:begin tensor.layout.direct.10 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_repeat_first_row_f32(
    float* dst,
    const float* src,
    unsigned int rows,
    unsigned int dim
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = rows * dim;
    if (idx >= count) return;
    unsigned int row = idx / dim;
    unsigned int col = idx - row * dim;
    dst[idx] = src[col];
}
// tile-codegen:end tensor.layout.direct.10 family

// tile-codegen:begin sequence.transforms.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gliner_gru_combine_f32(
    float* dst,
    const float* label_embeddings,
    const float* gi,
    const float* gh,
    unsigned int rows,
    unsigned int dim,
    unsigned int add_residual
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = rows * dim;
    if (idx >= count) return;
    unsigned int row = idx / dim, col = idx - row * dim;
    unsigned int gate_base = row * dim * 3u + col;
    float r = 1.0f / (1.0f + expf(-(gi[gate_base] + gh[gate_base])));
    float z = 1.0f / (1.0f + expf(-(gi[gate_base + dim] + gh[gate_base + dim])));
    float n = tanhf(gi[gate_base + dim * 2u] + r * gh[gate_base + dim * 2u]);
    float h0 = label_embeddings[idx];
    float h1 = (1.0f - z) * n + z * h0;
    dst[idx] = add_residual != 0u ? h1 + h0 : h1;
}
// tile-codegen:end sequence.transforms.direct.2 family

// tile-codegen:begin tensor.layout.direct.11 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_concat_lastdim_f32(
    float* dst,
    const float* a,
    const float* b,
    unsigned int total,
    unsigned int dim_a,
    unsigned int dim_b
) {
    unsigned int out_dim = dim_a + dim_b;
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = total * out_dim;
    if (idx >= count) return;
    unsigned int row = idx / out_dim;
    unsigned int col = idx - row * out_dim;
    if (col < dim_a) {
        dst[idx] = a[row * dim_a + col];
    } else {
        dst[idx] = b[row * dim_b + (col - dim_a)];
    }
}
// tile-codegen:end tensor.layout.direct.11 family

// tile-codegen:begin convolution.direct family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_conv2d_f32(ANTFLY_CUDA_CONV2D_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = batch * out_channels * out_h * out_w;
    if (idx >= total) return;
    unsigned int ox = idx % out_w;
    unsigned int tmp = idx / out_w;
    unsigned int oy = tmp % out_h;
    tmp /= out_h;
    unsigned int oc = tmp % out_channels;
    unsigned int b = tmp / out_channels;
    unsigned int in_per_group = in_channels / groups;
    unsigned int out_per_group = out_channels / groups;
    unsigned int group = oc / out_per_group;

    float acc = bias[oc];
    for (unsigned int ig = 0; ig < in_per_group; ++ig) {
        unsigned int ic = group * in_per_group + ig;
        for (unsigned int ky = 0; ky < kernel_h; ++ky) {
            int iy = (int)(oy * stride_h + ky * 1u) - (int)padding_h;
            if (iy < 0 || iy >= (int)height) continue;
            for (unsigned int kx = 0; kx < kernel_w; ++kx) {
                int ix = (int)(ox * stride_w + kx * 1u) - (int)padding_w;
                if (ix < 0 || ix >= (int)width) continue;
                unsigned int x_idx = ((b * in_channels + ic) * height + (unsigned int)iy) * width + (unsigned int)ix;
                unsigned int w_idx = (((oc * in_per_group + ig) * kernel_h + ky) * kernel_w) + kx;
                acc += input[x_idx] * weight[w_idx];
            }
        }
    }
    dst[idx] = acc;
}
// tile-codegen:end convolution.direct family

// tile-codegen:begin attention.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_attention_f32(ANTFLY_CUDA_DENSE_ATTENTION_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int hidden = num_heads * head_dim;
    unsigned int total = batch * seq_len * hidden;
    if (idx >= total) return;
    unsigned int d = idx % head_dim;
    unsigned int head;
    unsigned int qi;
    unsigned int b;
    if (head_major) {
        unsigned int tmp = idx / head_dim;
        qi = tmp % seq_len;
        tmp /= seq_len;
        head = tmp % num_heads;
        b = tmp / num_heads;
    } else {
        unsigned int tmp = idx / head_dim;
        head = tmp % num_heads;
        tmp /= num_heads;
        qi = tmp % seq_len;
        b = tmp / seq_len;
    }
    float scale = rsqrtf((float)head_dim);
    float max_score = -3.402823466e+38f;
    for (unsigned int ki = 0; ki < seq_len; ++ki) {
        if (causal && ki > qi) continue;
        if (has_mask && mask[b * seq_len + ki] == 0ll) continue;
        float score = 0.0f;
        unsigned int q_base = head_major ? ((b * num_heads + head) * seq_len + qi) * head_dim : (b * seq_len + qi) * hidden + head * head_dim;
        unsigned int k_base = head_major ? ((b * num_heads + head) * seq_len + ki) * head_dim : (b * seq_len + ki) * hidden + head * head_dim;        for (unsigned int j = 0; j < head_dim; ++j) {
            score += q[q_base + j] * k[k_base + j];

        }
        score *= scale;
        if (bias_mode == 1u) score += bias[(head * seq_len + qi) * seq_len + ki];
        if (bias_mode == 2u) score += bias[((b * num_heads + head) * seq_len + qi) * seq_len + ki];
        max_score = fmaxf(max_score, score);
    }
    float denom = 0.0f;
    float acc = 0.0f;
    for (unsigned int ki = 0; ki < seq_len; ++ki) {
        if (causal && ki > qi) continue;
        if (has_mask && mask[b * seq_len + ki] == 0ll) continue;
        float score = 0.0f;
        unsigned int q_base = head_major ? ((b * num_heads + head) * seq_len + qi) * head_dim : (b * seq_len + qi) * hidden + head * head_dim;
        unsigned int k_base = head_major ? ((b * num_heads + head) * seq_len + ki) * head_dim : (b * seq_len + ki) * hidden + head * head_dim;        for (unsigned int j = 0; j < head_dim; ++j) {
            score += q[q_base + j] * k[k_base + j];

        }
        score *= scale;
        if (bias_mode == 1u) score += bias[(head * seq_len + qi) * seq_len + ki];
        if (bias_mode == 2u) score += bias[((b * num_heads + head) * seq_len + qi) * seq_len + ki];
        float e = expf(score - max_score);
        denom += e;
        unsigned int v_idx = head_major ? ((b * num_heads + head) * seq_len + ki) * head_dim + d : (b * seq_len + ki) * hidden + head * head_dim + d;
        acc += e * v[v_idx];
    }
    dst[idx] = denom > 0.0f ? acc / denom : 0.0f;
}
// tile-codegen:end attention.direct.0 family

// tile-codegen:begin attention.direct.35 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Keep each score in channel order while sharing its key across query accumulators.
template<unsigned queries_per_lane>
__device__ __forceinline__ void sdpa_f32_hd72_scores(float *scores, const float *query, const float *key,
                                                     unsigned sequence, unsigned heads, unsigned head_dim,
                                                     unsigned first_query, unsigned rows) {
    constexpr unsigned query_tile = 8 * queries_per_lane;
    __shared__ float queries[query_tile][72], keys[32][73];
    const unsigned thread = threadIdx.x, warp = thread / 32, lane = thread % 32;
    const unsigned query_start = blockIdx.y * query_tile, key_start = blockIdx.x * 32, head = blockIdx.z;
    for (unsigned i = thread; i < query_tile * 72; i += 256) {
        const unsigned row = i / 72, channel = i % 72;
        queries[row][channel] = query_start + row < rows
            ? query[((first_query + query_start + row) * heads + head) * 72 + channel] : 0;
    }
    for (unsigned i = thread; i < 32 * 72; i += 256) {
        const unsigned row = i / 72, channel = i % 72;
        keys[row][channel] = key_start + row < sequence ? key[((key_start + row) * heads + head) * 72 + channel] : 0;
    }
    __syncthreads();
    if (key_start + lane >= sequence || query_start + warp >= rows) return;
    float dot[queries_per_lane] = {};
#pragma unroll
    for (unsigned channel = 0; channel < 72; ++channel) {
        const float k = keys[lane][channel];
#pragma unroll
        for (unsigned i = 0; i < queries_per_lane; ++i)
            dot[i] = fmaf(queries[warp + 8 * i][channel], k, dot[i]);
    }
#pragma unroll
    for (unsigned i = 0; i < queries_per_lane; ++i) {
        const unsigned row = query_start + warp + 8 * i;
        if (row < rows) scores[(row * heads + head) * sequence + key_start + lane] = dot[i] * rsqrtf((float)head_dim);
    }
}
extern "C" __global__ void antfly_sdpa_f32_hd72_scores_q8k32(float *scores, const float *query, const float *key,
                                                             unsigned sequence, unsigned heads, unsigned head_dim,
                                                             unsigned first_query, unsigned rows) {
    sdpa_f32_hd72_scores<1>(scores, query, key, sequence, heads, head_dim, first_query, rows);
}
extern "C" __global__ void antfly_sdpa_f32_hd72_scores_q32k32(float *scores, const float *query, const float *key,
                                                                unsigned sequence, unsigned heads, unsigned head_dim,
                                                                unsigned first_query, unsigned rows) {
    sdpa_f32_hd72_scores<4>(scores, query, key, sequence, heads, head_dim, first_query, rows);
}
extern "C" __global__ void antfly_sdpa_f32_hd72_scores_q64k32(float *scores, const float *query, const float *key,
                                                             unsigned sequence, unsigned heads, unsigned head_dim,
                                                             unsigned first_query, unsigned rows) {
    sdpa_f32_hd72_scores<8>(scores, query, key, sequence, heads, head_dim, first_query, rows);
}
// tile-codegen:end attention.direct.35 family

// tile-codegen:begin attention.direct.36 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Each warp reuses one 72-channel value vector across eight query rows.
// Keep both sums in logical key order to preserve the ordered value result.
extern "C" __global__ void antfly_sdpa_f32_hd72_values_ordered_q8(
    float *dst, const float *value, const float *scores, unsigned sequence, unsigned heads,
    unsigned first_query, unsigned rows) {
    constexpr unsigned queries = 8;
    const unsigned lane = threadIdx.x % 32;
    const unsigned head = blockIdx.y;
    const unsigned first = (blockIdx.x * 4 + threadIdx.x / 32) * queries;
    if (first >= rows) return;

    float peak[queries], sum[queries] = {}, low[queries] = {}, mid[queries] = {}, high[queries] = {};
    const float *score_rows[queries];
#pragma unroll
    for (unsigned q = 0; q < queries; ++q) {
        score_rows[q] = scores + ((min(first + q, rows - 1) * heads + head) * sequence);
        peak[q] = -3.402823466e38f;
    }
    for (unsigned key = lane; key < sequence; key += 32) {
#pragma unroll
        for (unsigned q = 0; q < queries; ++q)
            peak[q] = fmaxf(peak[q], score_rows[q][key]);
    }
    for (unsigned shift = 16; shift; shift /= 2) {
#pragma unroll
        for (unsigned q = 0; q < queries; ++q)
            peak[q] = fmaxf(peak[q], __shfl_xor_sync(0xffffffffu, peak[q], shift));
    }

    for (unsigned base = 0; base < sequence; base += 32) {
        float weights[queries];
#pragma unroll
        for (unsigned q = 0; q < queries; ++q)
            weights[q] = base + lane < sequence ? expf(score_rows[q][base + lane] - peak[q]) : 0;
        const unsigned count = min(sequence - base, 32u);
#pragma unroll 4
        for (unsigned k = 0; k < count; ++k) {
            const float *v = value + (((base + k) * heads + head) * 72);
            const float x = v[lane], y = v[lane + 32], z = lane < 8 ? v[lane + 64] : 0;
#pragma unroll
            for (unsigned q = 0; q < queries; ++q) {
                const float weight = __shfl_sync(0xffffffffu, weights[q], k);
                sum[q] += weight;
                low[q] = fmaf(weight, x, low[q]);
                mid[q] = fmaf(weight, y, mid[q]);
                high[q] = fmaf(weight, z, high[q]);
            }
        }
    }
#pragma unroll
    for (unsigned q = 0; q < queries; ++q) {
        if (first + q < rows) {
            float *out = dst + (((first_query + first + q) * heads + head) * 72);
            out[lane] = low[q] / sum[q];
            out[lane + 32] = mid[q] / sum[q];
            if (lane < 8) out[lane + 64] = high[q] / sum[q];
        }
    }
}
extern "C" __global__ void antfly_sdpa_f32_hd72_values_ordered(float *dst, const float *value,
                                                               const float *score_buffer, unsigned sequence,
                                                               unsigned heads, unsigned first_query) {
    extern __shared__ float weights[];
    __shared__ float maxima[128];
    unsigned thread = threadIdx.x, row = blockIdx.x, head = row % heads;
    const float *scores = score_buffer + row * sequence;
    float peak = -INFINITY;
    for (unsigned key = thread; key < sequence; key += 128)
        peak = fmaxf(peak, scores[key]);
    maxima[thread] = peak;
    for (unsigned stride = 64; stride; stride /= 2) {
        __syncthreads();
        if (thread < stride)
            maxima[thread] = fmaxf(maxima[thread], maxima[thread + stride]);
    }
    __syncthreads();
    for (unsigned key = thread; key < sequence; key += 128)
        weights[key] = expf(scores[key] - maxima[0]);
    __syncthreads();
    if (thread < 72) {
        float numerator = 0, denominator = 0;
        for (unsigned key = 0; key < sequence; ++key) {
            float weight = weights[key];
            denominator += weight;
            numerator = fmaf(weight, value[(key * heads + head) * 72 + thread], numerator);
        }
        dst[(first_query * heads + row) * 72 + thread] = numerator / denominator;
    }
}

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
template <bool StoreWeights>
static __device__ __forceinline__ void paged_attention_f16_query_pair(
    float *dst, const float *q, const unsigned char *k, const unsigned char *v, const unsigned *block_table,
    unsigned q_seq_len, unsigned kv_seq_len, unsigned num_heads, unsigned num_kv_heads, unsigned head_dim,
    unsigned query_position_offset, unsigned kv_position_offset, unsigned sliding_window,
    unsigned key_row_bytes, unsigned value_row_bytes, unsigned block_count, unsigned page_size_tokens,
    unsigned physical_token_capacity) {
    constexpr unsigned query_tile = 2;
    constexpr float masked_score = -3.402823466e38f;
    const unsigned head = blockIdx.x % num_heads;
    const unsigned first_query = query_tile * (blockIdx.x / num_heads);
    const unsigned lane = threadIdx.x & 31, warp = threadIdx.x >> 5;
    const unsigned warps = blockDim.x / 32;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    unsigned begin[query_tile], end[query_tile];
    float queries[query_tile][16];
#pragma unroll
    for (unsigned row = 0; row < query_tile; ++row) {
        unsigned query_index = min(first_query + row, q_seq_len - 1);
        unsigned position = query_position_offset + query_index;
        begin[row] = end[row] = 0;
        if (position >= kv_position_offset) {
            ANTFLY_CAUSAL_KEY_WINDOW(unsigned, position, kv_seq_len, kv_position_offset, sliding_window,
                                     begin[row], end[row])
        }
        size_t base = ((size_t)query_index * num_heads + head) * head_dim;
#pragma unroll
        for (unsigned k = 0; k < 16; ++k)
            queries[row][k] = k * 32 < head_dim ? q[base + k * 32 + lane] : 0;
    }
    // Each warp reuses one key across the two query rows. Preserve the original dot-product reduction tree.
    extern __shared__ float local_scores[];
    float *scores =
        StoreWeights ? dst + ((size_t)first_query * num_heads + head) * (kv_seq_len + 1) : local_scores;
    const unsigned stride = StoreWeights ? num_heads * (kv_seq_len + 1) : kv_seq_len;
    __shared__ float maxima[query_tile][32];
    float warp_max[query_tile];
    for (unsigned row = 0; row < query_tile; ++row)
        warp_max[row] = masked_score;
    for (unsigned ki = begin[0] + warp; ki < end[query_tile - 1]; ki += warps) {
        unsigned physical = antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens,
                                                      physical_token_capacity);
        float key_values[16];
        if (physical != ~0u) {
            const half *key = (const half *)(k + (size_t)physical * key_row_bytes) + kv_head * head_dim;
#pragma unroll
            for (unsigned j = 0; j < 16; ++j)
                key_values[j] = j * 32 < head_dim ? __half2float(key[j * 32 + lane]) : 0;
        }
#pragma unroll
        for (unsigned row = 0; row < query_tile; ++row) {
            if (first_query + row >= q_seq_len || ki < begin[row] || ki >= end[row])
                continue;
            float value = masked_score;
            if (physical != ~0u) {
                float partial[8];
#pragma unroll
                for (unsigned j = 0; j < 8; ++j) {
                    partial[j] = __fmul_rn(queries[row][j], key_values[j]);
                    if (head_dim == 512)
                        partial[j] = __fadd_rn(partial[j], __fmul_rn(queries[row][j + 8], key_values[j + 8]));
                }
#pragma unroll
                for (unsigned j = 0; j < 4; ++j)
                    partial[j] += partial[j + 4];
                partial[0] += partial[2];
                partial[1] += partial[3];
                value = partial[0] + partial[1];
#pragma unroll
                for (unsigned offset = 16; offset; offset >>= 1)
                    value += __shfl_down_sync(~0u, value, offset);
                value *= rsqrtf((float)head_dim);
            }
            if (!lane) {
                scores[row * stride + ki] = value;
                warp_max[row] = fmaxf(warp_max[row], value);
            }
        }
    }
#pragma unroll
    for (unsigned row = 0; row < query_tile; ++row)
        if (!lane)
            maxima[row][warp] = warp_max[row];
    __syncthreads();
#pragma unroll
    for (unsigned row = 0; row < query_tile; ++row) {
        if (first_query + row >= q_seq_len)
            continue;
        float maximum = masked_score;
        for (unsigned w = 0; w < warps; ++w)
            maximum = fmaxf(maximum, maxima[row][w]);
        for (unsigned ki = begin[row] + threadIdx.x; ki < end[row]; ki += blockDim.x) {
            float x = scores[row * stride + ki];
            scores[row * stride + ki] = x > masked_score * .5f ? expf(x - maximum) : 0;
        }
    }
    __syncthreads();
    // Normalize after accumulating values in increasing logical key order.
    __shared__ float denominators[query_tile];
    if (threadIdx.x < query_tile && first_query + threadIdx.x < q_seq_len) {
        unsigned row = threadIdx.x;
        float sum = 0;
        for (unsigned k = begin[row]; k < end[row]; ++k)
            sum += scores[row * stride + k];
        if constexpr (StoreWeights)
            scores[row * stride + kv_seq_len] = sum;
        else
            denominators[row] = sum;
    }
    if constexpr (StoreWeights)
        return;
    __syncthreads();
    for (unsigned column = 2 * threadIdx.x; column < head_dim; column += 2 * blockDim.x) {
        float2 acc[query_tile] = {};
        for (unsigned base = begin[0]; base < end[query_tile - 1]; base += 32) {
            unsigned key = base + lane,
                     lane_token = key < end[query_tile - 1]
                                      ? antfly_tq_physical_token(key, block_table, block_count,
                                                                  page_size_tokens, physical_token_capacity)
                                      : ~0u;
            for (unsigned j = 0; j < 32 && base + j < end[query_tile - 1]; ++j) {
                unsigned physical = __shfl_sync(~0u, lane_token, j);
                if (physical == ~0u)
                    continue;
                float2 value =
                    __half22float2(*(const half2 *)(((const half *)(v + (size_t)physical * value_row_bytes)) +
                                                    kv_head * head_dim + column));
#pragma unroll
                for (unsigned row = 0; row < query_tile; ++row)
                    if (first_query + row < q_seq_len && base + j >= begin[row] && base + j < end[row]) {
                        const float prob = scores[row * stride + base + j];
                        acc[row].x = __fmaf_rn(value.x, prob, acc[row].x);
                        acc[row].y = __fmaf_rn(value.y, prob, acc[row].y);
                    }
            }
        }
#pragma unroll
        for (unsigned row = 0; row < query_tile && first_query + row < q_seq_len; ++row) {
            float *out = dst + ((size_t)(first_query + row) * num_heads + head) * head_dim + column;
            out[0] = denominators[row] > 0 ? acc[row].x / denominators[row] : 0;
            out[1] = denominators[row] > 0 ? acc[row].y / denominators[row] : 0;
        }
    }
}

extern "C" __global__ void antfly_paged_attention_f16_q2_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    paged_attention_f16_query_pair<false>(dst, q, k, v, block_table, q_seq_len, kv_seq_len, num_heads,
                                          num_kv_heads, head_dim, query_position_offset, kv_position_offset,
                                          sliding_window, key_row_bytes, value_row_bytes, block_count,
                                          page_size_tokens, physical_token_capacity);
}

extern "C" __global__ void antfly_paged_weights_f16_q2_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    paged_attention_f16_query_pair<true>(dst, q, k, v, block_table, q_seq_len, kv_seq_len, num_heads,
                                         num_kv_heads, head_dim, query_position_offset, kv_position_offset,
                                         sliding_window, key_row_bytes, value_row_bytes, block_count,
                                         page_size_tokens, physical_token_capacity);
}

extern "C" __global__ void antfly_paged_weights_f16_hd256_page16_q2_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    paged_attention_f16_query_pair<true>(dst, q, k, v, block_table, q_seq_len, kv_seq_len, num_heads,
                                         num_kv_heads, 256, query_position_offset, kv_position_offset,
                                         sliding_window, key_row_bytes, value_row_bytes, block_count, 16,
                                         physical_token_capacity);
}

template <unsigned QueryRows, unsigned ColumnPairs>
static __device__ __forceinline__ void paged_values_f16_f32(
    float *dst, const float *q, const unsigned char *v, const unsigned *block_table, unsigned q_seq_len,
    unsigned kv_seq_len, unsigned num_heads, unsigned num_kv_heads, unsigned head_dim,
    unsigned query_position_offset, unsigned kv_position_offset, unsigned sliding_window,
    unsigned value_row_bytes, unsigned block_count, unsigned page_size_tokens, unsigned physical_token_capacity) {
    constexpr unsigned tile_columns = 64 * ColumnPairs * 2;
    const unsigned tiles = head_dim / tile_columns;
    const unsigned column = blockIdx.x % tiles * tile_columns + 2 * ColumnPairs * threadIdx.x;
    const unsigned head = blockIdx.x / tiles % num_heads;
    const unsigned first = blockIdx.x / tiles / num_heads * QueryRows;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const unsigned lane = threadIdx.x % 32;
    unsigned begin[QueryRows], end[QueryRows];
    float2 acc[QueryRows][ColumnPairs] = {};
#pragma unroll
    for (unsigned r = 0; r < QueryRows; ++r) {
        unsigned lo = 0, hi = 0;
        const unsigned pos = query_position_offset + first + r;
        if (first + r < q_seq_len && pos >= kv_position_offset) {
            ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, pos, kv_seq_len, kv_position_offset, sliding_window, lo,
                                     hi)
        }
        begin[r] = lo;
        end[r] = hi;
    }
    const unsigned stop = end[min(QueryRows - 1, q_seq_len - first - 1)];
    for (unsigned base = begin[0]; base < stop; base += 32) {
        const unsigned key = base + lane;
        const unsigned physical = key < stop
                                      ? antfly_tq_physical_token(key, block_table, block_count,
                                                                  page_size_tokens, physical_token_capacity)
                                      : ~0u;
        float local[QueryRows];
#pragma unroll
        for (unsigned r = 0; r < QueryRows; ++r) {
            const size_t row = (size_t)(first + r) * num_heads + head;
            local[r] = key >= begin[r] && key < end[r] ? q[row * (kv_seq_len + 1) + key] : 0;
        }
        if (first + QueryRows - 1 < q_seq_len && base >= begin[QueryRows - 1] && base + 32 <= end[0]) {
            for (unsigned t = 0; t < 32; ++t) {
                const unsigned row = __shfl_sync(~0u, physical, t);
                if (row == ~0u)
                    continue;
                const half2 *values = (const half2 *)(((const half *)(v + (size_t)row * value_row_bytes)) +
                                                      kv_head * head_dim + column);
                float2 pairs[ColumnPairs];
#pragma unroll
                for (unsigned c = 0; c < ColumnPairs; ++c)
                    pairs[c] = __half22float2(values[c]);
#pragma unroll
                for (unsigned r = 0; r < QueryRows; ++r) {
                    const float w = __shfl_sync(~0u, local[r], t);
                    {
#pragma unroll
                        for (unsigned c = 0; c < ColumnPairs; ++c) {
                            acc[r][c].x = __fmaf_rn(w, pairs[c].x, acc[r][c].x);
                            acc[r][c].y = __fmaf_rn(w, pairs[c].y, acc[r][c].y);
                        }
                    }
                }
            }
        } else {
            for (unsigned t = 0; t < min(32u, stop - base); ++t) {
                const unsigned row = __shfl_sync(~0u, physical, t);
                if (row == ~0u)
                    continue;
                const half2 *values = (const half2 *)(((const half *)(v + (size_t)row * value_row_bytes)) +
                                                      kv_head * head_dim + column);
                float2 pairs[ColumnPairs];
#pragma unroll
                for (unsigned c = 0; c < ColumnPairs; ++c)
                    pairs[c] = __half22float2(values[c]);
#pragma unroll
                for (unsigned r = 0; r < QueryRows; ++r) {
                    const float w = __shfl_sync(~0u, local[r], t);
                    if (base + t >= begin[r] && base + t < end[r]) {
#pragma unroll
                        for (unsigned c = 0; c < ColumnPairs; ++c) {
                            acc[r][c].x = __fmaf_rn(w, pairs[c].x, acc[r][c].x);
                            acc[r][c].y = __fmaf_rn(w, pairs[c].y, acc[r][c].y);
                        }
                    }
                }
            }
        }
    }
#pragma unroll
    for (unsigned r = 0; r < QueryRows; ++r) {
        if (first + r >= q_seq_len)
            break;
        const size_t row = (size_t)(first + r) * num_heads + head;
        const float denom = q[row * (kv_seq_len + 1) + kv_seq_len];
#pragma unroll
        for (unsigned c = 0; c < ColumnPairs; ++c) {
            float *pair = dst + row * head_dim + column + 2 * c;
            pair[0] = denom > 0 ? acc[r][c].x / denom : 0;
            pair[1] = denom > 0 ? acc[r][c].y / denom : 0;
        }
    }
}

extern "C" __global__ void antfly_paged_values_f16_q8_c128_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    paged_values_f16_f32<8, 1>(dst, q, v, block_table, q_seq_len, kv_seq_len, num_heads, num_kv_heads,
                                head_dim, query_position_offset, kv_position_offset, sliding_window,
                                value_row_bytes, block_count, page_size_tokens, physical_token_capacity);
}

extern "C" __global__ void antfly_paged_values_f16_q4_c256_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    paged_values_f16_f32<4, 2>(dst, q, v, block_table, q_seq_len, kv_seq_len, num_heads, num_kv_heads,
                                head_dim, query_position_offset, kv_position_offset, sliding_window,
                                value_row_bytes, block_count, page_size_tokens, physical_token_capacity);
}

#endif

// tile-codegen:end attention.direct.36 family


// tile-codegen:begin attention.block.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_attention_f32_block(ANTFLY_CUDA_DENSE_ATTENTION_PARAMS) {
    constexpr bool Local = false;
    const unsigned int radius = 0u;
#include "../kernels/block_local_attention.cuh"
}
// tile-codegen:end attention.block.0 family

// Qwen3-VL vision attention for graph-layout [B, S, H, 64] tensors.  The
// generic scalar fallback assigns one thread to every output channel and
// consequently recomputes Q*K once per channel.  At the production S=576
// image shape that repeats the score work 64 times.  This schedule owns a
// 32-query tile for one head, forms Q*K and P*V with BF16 tensor cores, and
// keeps the online-softmax state and output tile in FP32.  Q/K/V arrive as
// FP32 because that is the graph ABI; narrowing happens only in CTA-local
// shared memory and matches the BF16 model's activation precision.
//
// The symbol remains present in the portable sm_75 artifact, but its body is
// intentionally empty there.  Runtime dispatch requires SM80+ before it can
// select this kernel.
// tile-codegen:begin attention.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_qwen3vl_vision_attention_tc_bf16_m32n16(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int num_heads,
    unsigned int head_dim
) {
#include "../kernels/vision_bf16_attention_m32n16.cuh"
}
// tile-codegen:end attention.direct.1 family

// Shape-specialized BERT encoder prefill attention for the BGE-M3/XLM-R hot
// path: full attention over head-major [batch, heads, 256, 64] tensors.
//
// The generic block kernel above synchronizes a 128-thread block seven times
// for *every* key. At sequence 256 that serializes thousands of barriers per
// layer. This schedule gives eight warps independent key streams, reduces each
// 64-wide QK dot with warp shuffles, then synchronizes only at the softmax
// phase boundaries. It is deliberately narrow and selected only when all
// semantics match exactly (non-causal, unmasked, unbiased, head-major S=256
// and D=64); other attention routes retain the generic implementation.
// tile-codegen:begin attention.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_attention_f32_bert_prefill_s256_hd64(ANTFLY_CUDA_DENSE_ATTENTION_PARAMS) {
    (void)mask;
    (void)bias;
    (void)causal;
    (void)has_mask;
    (void)bias_mode;
    (void)head_major;

    const unsigned int row_id = blockIdx.x;
    const unsigned int total_rows = batch * seq_len * num_heads;
    if (row_id >= total_rows || seq_len != 256u || head_dim != 64u) return;

    const unsigned int head = row_id % num_heads;
    const unsigned int row = row_id / num_heads;
    const unsigned int qi = row % seq_len;
    const unsigned int b = row / seq_len;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int base = ((b * num_heads + head) * seq_len) * 64u;
    const unsigned int q_base = base + qi * 64u;
    const float q0 = q[q_base + lane];
    const float q1 = q[q_base + lane + 32u];

    __shared__ float scores[256];
    __shared__ float reductions[8];
    __shared__ float scratch[128];
    __shared__ float shared_max;
    __shared__ float shared_denom;

    float local_max = -3.402823466e+38f;
    for (unsigned int ki = warp; ki < 256u; ki += 8u) {
        const unsigned int k_base = base + ki * 64u;
        // Match the generic block kernel's separate products followed by a
        // round-to-nearest tree add.  A fused multiply-add here is fast but
        // causes enough encoder-layer drift to be visible in final embeddings.
        const float dot_lo = q0 * k[k_base + lane];
        const float dot_hi = q1 * k[k_base + lane + 32u];
        float dot = __fadd_rn(dot_lo, dot_hi);
        #pragma unroll
        for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
            dot = __fadd_rn(dot, __shfl_down_sync(0xffffffffu, dot, offset));
        }
        if (lane == 0u) {
            const float score = dot * 0.125f;
            scores[ki] = score;
            local_max = fmaxf(local_max, score);
        }
    }

    if (lane == 0u) reductions[warp] = local_max;
    __syncthreads();
    if (warp == 0u) {
        float value = lane < 8u ? reductions[lane] : -3.402823466e+38f;
        #pragma unroll
        for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
            value = fmaxf(value, __shfl_down_sync(0xffffffffu, value, offset));
        }
        if (lane == 0u) shared_max = value;
    }
    __syncthreads();

    // Preserve the generic S=256 denominator order: 128 lanes each sum two
    // scores, then the same 128-way reduction tree.  This costs six phase
    // barriers per row, versus seven barriers for every one of 256 keys.
    if (tid < 128u) {
        float denom_part = 0.0f;
        #pragma unroll
        for (unsigned int ki = tid; ki < 256u; ki += 128u) {
            const float e = expf(scores[ki] - shared_max);
            scores[ki] = e;
            denom_part = __fadd_rn(denom_part, e);
        }
        scratch[tid] = denom_part;
    }
    __syncthreads();
    #pragma unroll
        for (unsigned int stride = 128u >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            scratch[tid] = __fadd_rn(scratch[tid], scratch[tid + stride]);
        }
        __syncthreads();
    }

    if (tid == 0u) shared_denom = scratch[0];
    __syncthreads();

    if (tid < 64u) {
        float acc = 0.0f;
        #pragma unroll 4
        for (unsigned int ki = 0u; ki < 256u; ++ki) {
            acc += scores[ki] * v[base + ki * 64u + tid];
        }
        dst[q_base + tid] = acc / shared_denom;
    }
}
// tile-codegen:end attention.direct.2 family

// Eight-query tile of the same S=256, D=64 BERT attention.  Each warp owns a
// query row, which removes the cross-warp hand-offs in the single-query
// schedule and gives BERT's medium-batch prefill enough independent work to
// fill the GPU.  The reduction tree deliberately mirrors the single-query
// generic kernel so encoder embeddings remain bit-stable.
template<unsigned int Queries, typename Index>
__device__ __forceinline__ void antfly_bert_prefill_hd64_impl(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const long long* mask,
    const float* bias,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int num_heads,
    unsigned int head_dim,
    unsigned int causal,
    unsigned int has_mask,
    unsigned int bias_mode,
    unsigned int head_major
) {
    (void)mask;
    (void)bias;
    (void)causal;
    (void)has_mask;
    (void)bias_mode;
    (void)head_major;

    const Index tile_id = blockIdx.x;
    const unsigned int tiles_per_head = 256u / Queries;
    const Index total_tiles = static_cast<Index>(batch) * num_heads * tiles_per_head;
    if (tile_id >= total_tiles || seq_len != 256u || head_dim != 64u || (Queries == 16u && blockDim.x != 512u)) return;

    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int tile = static_cast<unsigned int>(tile_id % tiles_per_head);
    const Index tmp = tile_id / tiles_per_head;
    const unsigned int head = static_cast<unsigned int>(tmp % num_heads);
    const unsigned int b = static_cast<unsigned int>(tmp / num_heads);
    const unsigned int qi = tile * Queries + warp;
    const Index base = (static_cast<Index>(b) * num_heads + head) * 256u * 64u;
    const Index q_base = base + qi * 64u;
    const float q0 = q[q_base + lane];
    const float q1 = q[q_base + lane + 32u];

    __shared__ float scores[Queries][256];
    __shared__ float kv_tile[32][64];
    float max_score = -3.402823466e+38f;
    for (unsigned int key_start = 0u; key_start < 256u; key_start += 32u) {
        for (unsigned int element = tid; element < 32u * 64u; element += blockDim.x) {
            kv_tile[element / 64u][element % 64u] = k[base + key_start * 64u + element];
        }
        __syncthreads();
        #pragma unroll
        for (unsigned int key = 0u; key < 32u; ++key) {
            const float dot_lo = q0 * kv_tile[key][lane];
            const float dot_hi = q1 * kv_tile[key][lane + 32u];
            float dot = __fadd_rn(dot_lo, dot_hi);
            #pragma unroll
            for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
                dot = __fadd_rn(dot, __shfl_down_sync(0xffffffffu, dot, offset));
            }
            if (lane == 0u) {
                const float score = dot * 0.125f;
                scores[warp][key_start + key] = score;
                max_score = fmaxf(max_score, score);
            }
        }
        __syncthreads();
    }
    max_score = __shfl_sync(0xffffffffu, max_score, 0);
    __syncwarp();

    const unsigned int score_base = lane;
    const float e0 = expf(scores[warp][score_base] - max_score);
    const float e1 = expf(scores[warp][score_base + 32u] - max_score);
    const float e2 = expf(scores[warp][score_base + 64u] - max_score);
    const float e3 = expf(scores[warp][score_base + 96u] - max_score);
    const float e4 = expf(scores[warp][score_base + 128u] - max_score);
    const float e5 = expf(scores[warp][score_base + 160u] - max_score);
    const float e6 = expf(scores[warp][score_base + 192u] - max_score);
    const float e7 = expf(scores[warp][score_base + 224u] - max_score);
    scores[warp][score_base] = e0;
    scores[warp][score_base + 32u] = e1;
    scores[warp][score_base + 64u] = e2;
    scores[warp][score_base + 96u] = e3;
    scores[warp][score_base + 128u] = e4;
    scores[warp][score_base + 160u] = e5;
    scores[warp][score_base + 192u] = e6;
    scores[warp][score_base + 224u] = e7;
    float denom = __fadd_rn(
        __fadd_rn(__fadd_rn(e0, e4), __fadd_rn(e2, e6)),
        __fadd_rn(__fadd_rn(e1, e5), __fadd_rn(e3, e7))
    );
    #pragma unroll
    for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
        denom = __fadd_rn(denom, __shfl_down_sync(0xffffffffu, denom, offset));
    }
    denom = __shfl_sync(0xffffffffu, denom, 0);
    __syncwarp();

    float acc0 = 0.0f;
    float acc1 = 0.0f;
    for (unsigned int key_start = 0u; key_start < 256u; key_start += 32u) {
        for (unsigned int element = tid; element < 32u * 64u; element += blockDim.x) {
            kv_tile[element / 64u][element % 64u] = v[base + key_start * 64u + element];
        }
        __syncthreads();
        #pragma unroll
        for (unsigned int key = 0u; key < 32u; ++key) {
            const float weight = scores[warp][key_start + key];
            acc0 += weight * kv_tile[key][lane];
            acc1 += weight * kv_tile[key][lane + 32u];
        }
        __syncthreads();
    }
    dst[q_base + lane] = acc0 / denom;
    dst[q_base + lane + 32u] = acc1 / denom;
}

// tile-codegen:begin attention.f32_hd64_prefill.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_attention_f32_bert_prefill_s256_hd64_q8(ANTFLY_CUDA_DENSE_ATTENTION_PARAMS) {
    antfly_bert_prefill_hd64_impl<8, unsigned int>(dst, q, k, v, mask, bias, batch, seq_len, num_heads, head_dim, causal, has_mask, bias_mode, head_major);
}
// tile-codegen:end attention.f32_hd64_prefill.0 family

// Sixteen-query version of the exact q8 schedule above. It preserves every
// per-row arithmetic and reduction order, but doubles query rows per launch
// block to reduce grid traffic and improve occupancy on encoder prefill.
// tile-codegen:begin attention.f32_hd64_prefill.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_attention_f32_bert_prefill_s256_hd64_q16(ANTFLY_CUDA_DENSE_ATTENTION_PARAMS) {
    antfly_bert_prefill_hd64_impl<16, unsigned long long>(dst, q, k, v, mask, bias, batch, seq_len, num_heads, head_dim, causal, has_mask, bias_mode, head_major);
}
// tile-codegen:end attention.f32_hd64_prefill.1 family

// Opt-in WMMA candidate for full BERT/XLM-R prefill attention. A block owns
// 16 query rows for one [batch, head] pair and streams all 256 keys in four
// 64-key tiles. QK stays FP32 to preserve encoder embedding quality. The
// dominant P*V term uses f16 tensor cores and then adds the two FP32 residual
// terms, so value/probability narrowing does not change the result. Online
// softmax and output stay f32. This is separate from the exact q8 path above.
// tile-codegen:begin attention.direct.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_attention_f32_bert_prefill_s256_hd64_mma(ANTFLY_CUDA_DENSE_ATTENTION_PARAMS) {
    (void)mask;
    (void)bias;
    (void)causal;
    (void)has_mask;
    (void)bias_mode;
    (void)head_major;

    constexpr unsigned int tile_m = 16u;
    constexpr unsigned int tile_n = 64u;
    constexpr unsigned int dim = 64u;
    constexpr unsigned int kv_pitch = 72u;
    constexpr unsigned int score_pitch = 72u;
    constexpr float attention_scale = 0.125f;
    const unsigned long long tile_id = blockIdx.x;
    const unsigned int tiles_per_head = 16u;
    const unsigned long long total_tiles = static_cast<unsigned long long>(batch) * num_heads * tiles_per_head;
    if (tile_id >= total_tiles || seq_len != 256u || head_dim != dim || blockDim.x != 256u) return;

    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int tile = static_cast<unsigned int>(tile_id % tiles_per_head);
    const unsigned long long tmp = tile_id / tiles_per_head;
    const unsigned int head = static_cast<unsigned int>(tmp % num_heads);
    const unsigned int b = static_cast<unsigned int>(tmp / num_heads);
    const unsigned int query_start = tile * tile_m;
    const size_t base = (static_cast<size_t>(b) * num_heads + head) * 256u * dim;

    extern __shared__ __align__(32) unsigned char mma_smem[];
    half* kv_tile = reinterpret_cast<half*>(mma_smem) + tile_m * dim;
    float* scores = reinterpret_cast<float*>(kv_tile + tile_n * kv_pitch);
    float* probabilities = scores + tile_m * score_pitch;
    half* probabilities_hi = reinterpret_cast<half*>(probabilities + tile_m * score_pitch);
    float* value_tile = reinterpret_cast<float*>(probabilities_hi + tile_m * score_pitch);
    float* output = value_tile + tile_n * kv_pitch;
    __shared__ float alpha[tile_m];

    for (unsigned int index = tid; index < tile_m * dim; index += blockDim.x) {
        output[index] = 0.0f;
    }
    __syncthreads();

    float max0 = -3.402823466e+38f;
    float max1 = -3.402823466e+38f;
    float denom0 = 0.0f;
    float denom1 = 0.0f;

    for (unsigned int key_start = 0u; key_start < 256u; key_start += tile_n) {
        // One warp owns two query rows. Its lanes evaluate two score columns
        // apiece, matching the FP32 dot-product contract of the exact path.
        #pragma unroll
        for (unsigned int sub = 0u; sub < 2u; ++sub) {
            const unsigned int row = warp * 2u + sub;
            const unsigned int ja = lane;
            const unsigned int jb = lane + 32u;
            float score_a = 0.0f;
            float score_b = 0.0f;
            #pragma unroll
            for (unsigned int d = 0u; d < dim; ++d) {
                const float query = q[base + (query_start + row) * dim + d];
                score_a += query * k[base + (key_start + ja) * dim + d];
                score_b += query * k[base + (key_start + jb) * dim + d];
            }
            scores[row * score_pitch + ja] = score_a;
            scores[row * score_pitch + jb] = score_b;
        }
        __syncthreads();

        #pragma unroll
        for (unsigned int sub = 0u; sub < 2u; ++sub) {
            const unsigned int row = warp * 2u + sub;
            const unsigned int ja = lane;
            const unsigned int jb = lane + 32u;
            const float score_a = scores[row * score_pitch + ja] * attention_scale;
            const float score_b = scores[row * score_pitch + jb] * attention_scale;
            float tile_max = fmaxf(score_a, score_b);
            #pragma unroll
            for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
                tile_max = fmaxf(tile_max, __shfl_down_sync(0xffffffffu, tile_max, offset));
            }
            tile_max = __shfl_sync(0xffffffffu, tile_max, 0u);

            float* running_max = sub == 0u ? &max0 : &max1;
            float* running_denom = sub == 0u ? &denom0 : &denom1;
            const float new_max = fmaxf(*running_max, tile_max);
            const float scale_old = *running_max > -3.402823466e+38f ? expf(*running_max - new_max) : 0.0f;
            const float p_a = expf(score_a - new_max);
            const float p_b = expf(score_b - new_max);
            float sum = p_a + p_b;
            #pragma unroll
            for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
                sum += __shfl_down_sync(0xffffffffu, sum, offset);
            }
            sum = __shfl_sync(0xffffffffu, sum, 0u);
            *running_max = new_max;
            *running_denom = *running_denom * scale_old + sum;
            probabilities[row * score_pitch + ja] = p_a;
            probabilities[row * score_pitch + jb] = p_b;
            probabilities_hi[row * score_pitch + ja] = __float2half(p_a);
            probabilities_hi[row * score_pitch + jb] = __float2half(p_b);
            if (lane == 0u) alpha[row] = scale_old;
        }
        __syncthreads();

        for (unsigned int index = tid; index < tile_m * dim; index += blockDim.x) {
            const unsigned int row = index / dim;
            output[index] *= alpha[row];
        }
        for (unsigned int index = tid; index < tile_n * dim; index += blockDim.x) {
            const unsigned int row = index / dim;
            const unsigned int col = index % dim;
            const float value = v[base + (key_start + row) * dim + col];
            kv_tile[row * kv_pitch + col] = __float2half(value);
            value_tile[row * kv_pitch + col] = value;
        }
        __syncthreads();

        if (warp < 4u) {
            const unsigned int column_chunk = warp;
            wmma::fragment<wmma::accumulator, 16, 16, 16, float> output_acc;
            wmma::load_matrix_sync(output_acc, output + column_chunk * 16u, dim, wmma::mem_row_major);
            ANTFLY_CUDA_WMMA_PV16_F32(
                unsigned int kb = 0u; kb < 4u; ++kb,
                half, output_acc, probabilities_hi + kb * 16u, score_pitch, kv_tile + (kb * 16u) * kv_pitch + column_chunk * 16u, kv_pitch)
            wmma::store_matrix_sync(output + column_chunk * 16u, output_acc, dim, wmma::mem_row_major);
        }
        __syncthreads();

        // Reconstruct P*V exactly with respect to the full-precision softmax
        // probability and value: p*v = ph*vh + (p-ph)*v + ph*(v-vh).
        // Tensor cores compute the first, dominant term; each thread owns two
        // output columns for the two rows assigned to its warp.
        const unsigned int row0 = warp * 2u;
        const unsigned int row1 = row0 + 1u;
        for (unsigned int col = lane; col < dim; col += 32u) {
            float correction0 = 0.0f;
            float correction1 = 0.0f;
            #pragma unroll
            for (unsigned int key = 0u; key < tile_n; ++key) {
                const float p0 = probabilities[row0 * score_pitch + key];
                const float p1 = probabilities[row1 * score_pitch + key];
                const float ph0 = __half2float(probabilities_hi[row0 * score_pitch + key]);
                const float ph1 = __half2float(probabilities_hi[row1 * score_pitch + key]);
                const float value = value_tile[key * kv_pitch + col];
                const float value_hi = __half2float(kv_tile[key * kv_pitch + col]);
                correction0 += (p0 - ph0) * value + ph0 * (value - value_hi);
                correction1 += (p1 - ph1) * value + ph1 * (value - value_hi);
            }
            output[row0 * dim + col] += correction0;
            output[row1 * dim + col] += correction1;
        }
        __syncthreads();
    }

    const unsigned int row0 = warp * 2u;
    const unsigned int row1 = row0 + 1u;
    const float inv_denom0 = denom0 > 0.0f ? 1.0f / denom0 : 0.0f;
    const float inv_denom1 = denom1 > 0.0f ? 1.0f / denom1 : 0.0f;
    for (unsigned int col = lane; col < dim; col += 32u) {
        dst[base + (query_start + row0) * dim + col] = output[row0 * dim + col] * inv_denom0;
        dst[base + (query_start + row1) * dim + col] = output[row1 * dim + col] * inv_denom1;
    }
}
// tile-codegen:end attention.direct.3 family

// tile-codegen:begin attention.direct.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_cross_attention_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const long long* mask,
    unsigned int batch,
    unsigned int dec_seq,
    unsigned int enc_seq,
    unsigned int num_heads,
    unsigned int head_dim
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int hidden = num_heads * head_dim;
    unsigned int total = batch * dec_seq * hidden;
    if (idx >= total) return;

    unsigned int d = idx % head_dim;
    unsigned int tmp = idx / head_dim;
    unsigned int head = tmp % num_heads;
    tmp /= num_heads;
    unsigned int qi = tmp % dec_seq;
    unsigned int b = tmp / dec_seq;
    float scale = rsqrtf((float)head_dim);

    unsigned int q_base = (b * dec_seq + qi) * hidden + head * head_dim;
    float max_score = -3.402823466e+38f;
    for (unsigned int ki = 0; ki < enc_seq; ++ki) {
        if (mask != nullptr && mask[b * enc_seq + ki] == 0ll) continue;
        unsigned int k_base = (b * enc_seq + ki) * hidden + head * head_dim;
        float score = 0.0f;        for (unsigned int j = 0; j < head_dim; ++j) {
            score += q[q_base + j] * k[k_base + j];

        }
        score *= scale;
        max_score = fmaxf(max_score, score);
    }

    float denom = 0.0f;
    float acc = 0.0f;
    for (unsigned int ki = 0; ki < enc_seq; ++ki) {
        if (mask != nullptr && mask[b * enc_seq + ki] == 0ll) continue;
        unsigned int k_base = (b * enc_seq + ki) * hidden + head * head_dim;
        float score = 0.0f;        for (unsigned int j = 0; j < head_dim; ++j) {
            score += q[q_base + j] * k[k_base + j];

        }
        score *= scale;
        float e = expf(score - max_score);
        denom += e;
        unsigned int v_idx = (b * enc_seq + ki) * hidden + head * head_dim + d;
        acc += e * v[v_idx];
    }
    dst[idx] = denom > 0.0f ? acc / denom : 0.0f;
}
// tile-codegen:end attention.direct.4 family

// tile-codegen:begin attention.direct.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_cross_attention_q1_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const long long* mask,
    unsigned int batch,
    unsigned int enc_seq,
    unsigned int num_heads,
    unsigned int head_dim
) {
    extern __shared__ float shared[];
    float* scores = shared;
    float* scratch = shared + enc_seq;

    unsigned int block = blockIdx.x;
    unsigned int head = block % num_heads;
    unsigned int b = block / num_heads;
    if (b >= batch) return;

    unsigned int tid = threadIdx.x;
    unsigned int hidden = num_heads * head_dim;
    unsigned int q_base = b * hidden + head * head_dim;
    float scale = rsqrtf((float)head_dim);

    float local_max = -3.402823466e+38f;
    for (unsigned int ki = tid; ki < enc_seq; ki += blockDim.x) {
        bool valid = mask == nullptr || mask[b * enc_seq + ki] != 0ll;
        float score = -3.402823466e+38f;
        if (valid) {
            unsigned int k_base = (b * enc_seq + ki) * hidden + head * head_dim;
            float dot = 0.0f;
            for (unsigned int j = 0; j < head_dim; ++j) {
                dot += q[q_base + j] * k[k_base + j];
            }
            score = dot * scale;
        }
        scores[ki] = score;
        local_max = fmaxf(local_max, score);
    }
    scratch[tid] = local_max;
    __syncthreads();

        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            scratch[tid] = fmaxf(scratch[tid], scratch[tid + stride]);
        }
        __syncthreads();
    }

    float max_score = scratch[0];
    // Order every maximum read before any warp reuses scratch for its sum.
    __syncthreads();

    float local_denom = 0.0f;
    for (unsigned int ki = tid; ki < enc_seq; ki += blockDim.x) {
        float score = scores[ki];
        float e = score > -3.0e38f ? expf(score - max_score) : 0.0f;
        scores[ki] = e;
        local_denom += e;
    }
    scratch[tid] = local_denom;
    __syncthreads();

        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            scratch[tid] += scratch[tid + stride];
        }
        __syncthreads();
    }

    float denom = scratch[0];

    for (unsigned int d = tid; d < head_dim; d += blockDim.x) {
        float acc = 0.0f;
        for (unsigned int ki = 0; ki < enc_seq; ++ki) {
            float e = scores[ki];
            unsigned int v_idx = (b * enc_seq + ki) * hidden + head * head_dim + d;
            acc += e * v[v_idx];
        }
        unsigned int dst_idx = b * hidden + head * head_dim + d;
        dst[dst_idx] = denom > 0.0f ? acc / denom : 0.0f;
    }
}
// tile-codegen:end attention.direct.5 family

// tile-codegen:begin tensor.layout.direct.12 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_token_to_nchw_f32(ANTFLY_CUDA_TOKEN_TO_NCHW_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = batch * height * width * channels;
    if (idx >= total) return;
    unsigned int c = idx % channels;
    unsigned int tmp = idx / channels;
    unsigned int x = tmp % width;
    tmp /= width;
    unsigned int y = tmp % height;
    unsigned int b = tmp / height;
    unsigned int dst_idx = ((b * channels + c) * height + y) * width + x;
    dst[dst_idx] = src[idx];
}
// tile-codegen:end tensor.layout.direct.12 family

// tile-codegen:begin tensor.layout.direct.13 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_nchw_to_token_f32(ANTFLY_CUDA_TOKEN_TO_NCHW_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = batch * height * width * channels;
    if (idx >= total) return;
    unsigned int c = idx % channels;
    unsigned int tmp = idx / channels;
    unsigned int x = tmp % width;
    tmp /= width;
    unsigned int y = tmp % height;
    unsigned int b = tmp / height;
    unsigned int src_idx = ((b * channels + c) * height + y) * width + x;
    dst[idx] = src[src_idx];
}
// tile-codegen:end tensor.layout.direct.13 family

// tile-codegen:begin tensor.layout.direct.14 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_pack_windows_f32(ANTFLY_CUDA_PACK_WINDOWS_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int windows_h = padded_h / window_size;
    unsigned int windows_w = padded_w / window_size;

    unsigned int area = window_size * window_size;
    unsigned int windows = batch * windows_h * windows_w;
    unsigned int total = windows * area * dim;
    if (idx >= total) return;
    unsigned int feature = idx % dim;
    unsigned int token = idx / dim;
    unsigned int position = token % area, win = token / area;
    unsigned int b = win / (windows_h * windows_w);
    unsigned int wy = (win / windows_w) % windows_h, wx = win % windows_w;
    unsigned int y = wy * window_size + position / window_size;
    unsigned int x = wx * window_size + position % window_size;

    dst[idx] = (y < height && x < width) ? src[((b * height + y) * width + x) * dim + feature] : 0.0f;
}
// tile-codegen:end tensor.layout.direct.14 family

// tile-codegen:begin tensor.layout.direct.15 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_unpad_windows_f32(ANTFLY_CUDA_PACK_WINDOWS_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = batch * height * width * dim;
    if (idx >= total) return;
    unsigned int feature = idx % dim;
    unsigned int token = idx / dim;
    unsigned int x = token % width;
    token /= width;
    unsigned int y = token % height, b = token / height;
    unsigned int windows_w = padded_w / window_size;
    unsigned int win = (b * (padded_h / window_size) + y / window_size) * windows_w + x / window_size;
    unsigned int position = (y % window_size) * window_size + x % window_size;
    unsigned int source = win * window_size * window_size + position;
    dst[idx] = src[source * dim + feature];
}
// tile-codegen:end tensor.layout.direct.15 family

// tile-codegen:begin attention.direct.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_channel_scores_softmax_f32(
    float* scores,
    const float* qkv,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int dim,
    unsigned int groups
) {
    unsigned int channels_per_group = dim / groups;
    unsigned int row_id = blockIdx.x;
    unsigned int total_rows = batch * groups * channels_per_group;
    if (row_id >= total_rows || channels_per_group > 256u) return;
    unsigned int qc = row_id % channels_per_group;
    unsigned int tmp = row_id / channels_per_group;
    unsigned int g = tmp % groups;
    unsigned int b = tmp / groups;
    unsigned int tid = threadIdx.x;
    __shared__ float row_scores[256];
    __shared__ float scratch[256];
    float scale = rsqrtf((float)seq_len);
    unsigned int group_offset = g * channels_per_group;

    unsigned int lanes_per_key = 256u / channels_per_group;
    if (lanes_per_key == 0u) lanes_per_key = 1u;
    unsigned int active_threads = lanes_per_key * channels_per_group;
    unsigned int kc = tid % channels_per_group;
    unsigned int lane = tid / channels_per_group;
    float partial = 0.0f;
    if (tid < active_threads) {
        float acc = 0.0f;
        for (unsigned int n = lane; n < seq_len; n += lanes_per_key) {
            unsigned int base = ((b * seq_len + n) * dim * 3) + group_offset;
            acc += qkv[base + qc] * qkv[base + dim + kc];
        }
        partial = acc;
    }
    scratch[tid] = partial;
    __syncthreads();
    for (unsigned int stride = lanes_per_key >> 1u; stride > 0u; stride >>= 1u) {
        if (tid < active_threads && lane < stride) {
            scratch[tid] += scratch[tid + stride * channels_per_group];
        }
        __syncthreads();
    }

    float value = -3.402823466e+38f;
    if (tid < channels_per_group) {
        value = scratch[tid] * scale;
        row_scores[tid] = value;
    }
    scratch[tid] = value;
    __syncthreads();
        for (unsigned int stride = 256u >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            scratch[tid] = fmaxf(scratch[tid], scratch[tid + stride]);
        }
        __syncthreads();
    }

    float max_score = scratch[0];
    // Order every maximum read before any warp reuses scratch for its sum.
    __syncthreads();
    float exp_value = 0.0f;
    if (tid < channels_per_group) {
        exp_value = expf(row_scores[tid] - max_score);
        row_scores[tid] = exp_value;
    }
    scratch[tid] = exp_value;
    __syncthreads();
        for (unsigned int stride = 256u >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            scratch[tid] += scratch[tid + stride];
        }
        __syncthreads();
    }

    float denom = scratch[0];
    if (tid < channels_per_group) {
        unsigned int score_idx = ((b * groups + g) * channels_per_group + qc) * channels_per_group + tid;
        scores[score_idx] = denom > 0.0f ? row_scores[tid] / denom : 0.0f;
    }
}
// tile-codegen:end attention.direct.6 family

// tile-codegen:begin attention.direct.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_channel_apply_f32(
    float* dst,
    const float* qkv,
    const float* scores,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int dim,
    unsigned int groups
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = batch * seq_len * dim;
    if (idx >= total) return;
    unsigned int c = idx % dim;
    unsigned int tmp = idx / dim;
    unsigned int n = tmp % seq_len;
    unsigned int b = tmp / seq_len;
    unsigned int channels_per_group = dim / groups;
    unsigned int g = c / channels_per_group;
    unsigned int qc = c - g * channels_per_group;
    unsigned int group_offset = g * channels_per_group;
    float acc = 0.0f;
    for (unsigned int vc = 0; vc < channels_per_group; ++vc) {
        unsigned int score_idx = ((b * groups + g) * channels_per_group + qc) * channels_per_group + vc;
        unsigned int v_idx = ((b * seq_len + n) * dim * 3) + 2 * dim + group_offset + vc;
        acc += scores[score_idx] * qkv[v_idx];
    }
    dst[idx] = acc;
}
// tile-codegen:end attention.direct.7 family

__device__ float antfly_load_tail_weight_f32(const void* ptr, unsigned int dtype, unsigned int offset) {
    if (dtype == 1u) return __half2float(reinterpret_cast<const __half*>(ptr)[offset]);
    if (dtype == 2u) return __bfloat162float(reinterpret_cast<const __nv_bfloat16*>(ptr)[offset]);
    return reinterpret_cast<const float*>(ptr)[offset];
}

// tile-codegen:begin elementwise.direct.13 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_florence_vision_tail_sources_f32(ANTFLY_CUDA_FLORENCE_VISION_TAIL_SOURCES_F32_PARAMS) {
    unsigned int token_count = height * width;
    unsigned int out_seq = token_count + 1u;
    unsigned int total = batch * out_seq * dim;
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= total || token_count == 0u) return;

    unsigned int feature = idx % dim;
    unsigned int out_token = (idx / dim) % out_seq;
    unsigned int b = idx / (dim * out_seq);
    unsigned int row_dim = dim / 2u;
    unsigned int col_dim = dim - row_dim;

    float temporal = (has_temporal != 0u && temporal_embed != nullptr) ? antfly_load_tail_weight_f32(temporal_embed, temporal_dtype, feature) : 0.0f;
    if (out_token == 0u) {
        float acc = 0.0f;
        for (unsigned int token = 0u; token < token_count; ++token) {
            unsigned int y = token / width;
            unsigned int x = token - y * width;
            float pos = feature < col_dim
                ? antfly_load_tail_weight_f32(col_embed, col_dtype, x * col_dim + feature)
                : antfly_load_tail_weight_f32(row_embed, row_dtype, y * row_dim + (feature - col_dim));
            acc += tokens[(b * token_count + token) * dim + feature] + pos + temporal;
        }
        dst[idx] = acc / (float)token_count;
        return;
    }

    unsigned int token = out_token - 1u;
    unsigned int y = token / width;
    unsigned int x = token - y * width;
    float pos = feature < col_dim
        ? antfly_load_tail_weight_f32(col_embed, col_dtype, x * col_dim + feature)
        : antfly_load_tail_weight_f32(row_embed, row_dtype, y * row_dim + (feature - col_dim));
    dst[idx] = tokens[(b * token_count + token) * dim + feature] + pos + temporal;
}
// tile-codegen:end elementwise.direct.13 family

__device__ float antfly_rope_frequency(unsigned int pair_index, unsigned int rope_dim, float theta) {
    return 1.0f / powf(theta, (2.0f * (float)pair_index) / (float)rope_dim);
}

__device__ unsigned int antfly_rope_pair_info(
    unsigned int d,
    unsigned int head_dim,
    unsigned int rope_dim,
    unsigned int consecutive_pairs,
    unsigned int* idx0,
    unsigned int* idx1,
    unsigned int* pair_index,
    unsigned int* second
) {
    if (rope_dim < 2u || rope_dim > head_dim) return 0u;

    if (consecutive_pairs) {
        if (d >= rope_dim) return 0u;
        *pair_index = d >> 1u;
        *idx0 = *pair_index << 1u;
        *idx1 = *idx0 + 1u;
        *second = d & 1u;
        return *idx1 < head_dim;
    }

    unsigned int active_pairs = rope_dim >> 1u;
    unsigned int head_half = head_dim >> 1u;
    if (head_half == 0u) return 0u;
    if (d < active_pairs) {
        *pair_index = d;
        *idx0 = d;
        *idx1 = d + head_half;
        *second = 0u;
        return *idx1 < head_dim;
    }
    if (d >= head_half && d < head_half + active_pairs) {
        *pair_index = d - head_half;
        *idx0 = *pair_index;
        *idx1 = d;
        *second = 1u;
        return *idx1 < head_dim;
    }
    return 0u;
}

__device__ float antfly_rope_value(
    const float* input,
    unsigned int base,
    unsigned int d,
    unsigned int head_dim,
    unsigned int rope_dim,
    unsigned int position,
    float theta,
    float freq_scale,
    unsigned int consecutive_pairs
) {
    unsigned int idx0;
    unsigned int idx1;
    unsigned int pair_index;
    unsigned int second;
    if (!antfly_rope_pair_info(d, head_dim, rope_dim, consecutive_pairs, &idx0, &idx1, &pair_index, &second)) return input[base + d];
    float angle = ((float)position) * freq_scale * antfly_rope_frequency(pair_index, rope_dim, theta);
    float s = sinf(angle);
    float c = cosf(angle);
    float x0 = input[base + idx0];
    float x1 = input[base + idx1];
    return second ? (x0 * s + x1 * c) : (x0 * c - x1 * s);
}

// Scalar reads stay before bounds checks, matching decode replay semantics.
template<bool Scaled, bool Decode>
__device__ __forceinline__ void antfly_rope_impl(
    float* dst,
    const float* input,
    unsigned int total_chunks,
    unsigned int head_dim,
    unsigned int rope_dim,
    float theta,
    float freq_scale,
    unsigned int position_offset,
    unsigned int seq_len,
    unsigned int chunks_per_position,
    unsigned int consecutive_pairs,
    float scale,
    const unsigned int* decode_scalars
) {
    if (Decode && decode_scalars != 0) position_offset = decode_scalars[0];
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = total_chunks * head_dim;
    if (idx >= total) return;
    unsigned int chunk = idx / head_dim;
    unsigned int d = idx - chunk * head_dim;
    unsigned int token_pos = (chunk / chunks_per_position) % seq_len;
    unsigned int position = position_offset + token_pos;
    unsigned int base = chunk * head_dim;
    float value = antfly_rope_value(input, base, d, head_dim, rope_dim, position, theta, freq_scale, consecutive_pairs);
    dst[idx] = Scaled ? value * scale : value;
}

// tile-codegen:begin reduce.rope.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_rope_f32(ANTFLY_CUDA_ROPE_PARAMS) {
    antfly_rope_impl<false, false>(dst, input, total_chunks, head_dim, rope_dim, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, 1.0f, nullptr);
}
// tile-codegen:end reduce.rope.0 family

// Qwen3-VL text M-RoPE. Positions are axis-major [3, token_count], while
// input/output are token-major chunks of head_dim floats. The section values
// count rotary pairs and are validated by the host before launch.
static __device__ __forceinline__ float antfly_qwen3vl_rotate(
    const float* input, unsigned int base, unsigned int pair,
    unsigned int rotary_pairs, unsigned int d, float angle
) {
    float s = sinf(angle);
    float c = cosf(angle);
    float left = input[base + pair];
    float right = input[base + rotary_pairs + pair];
    return d < rotary_pairs ? left * c - right * s : left * s + right * c;
}

// tile-codegen:begin reduce.rope.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_qwen3vl_mrope_f32(ANTFLY_CUDA_QWEN3VL_MROPE_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = total_chunks * head_dim;
    if (idx >= total) return;

    unsigned int chunk = idx / head_dim;
    unsigned int d = idx - chunk * head_dim;
    unsigned int rotary_pairs = head_dim / 2u;
    unsigned int pair = d < rotary_pairs ? d : d - rotary_pairs;
    unsigned int axis = 0u;
    if ((pair % 3u) == 1u && pair < section_height * 3u) {
        axis = 1u;
    } else if ((pair % 3u) == 2u && pair < section_width * 3u) {
        axis = 2u;
    }
    unsigned int token = chunk / chunks_per_token;
    unsigned int position = positions[axis * token_count + token];
    float exponent = (2.0f * (float)pair) / (float)head_dim;
    float frequency = 1.0f / powf(theta, exponent);
    float angle = (float)position * freq_scale * frequency;
    dst[idx] = antfly_qwen3vl_rotate(input, chunk * head_dim, pair, rotary_pairs, d, angle);
}
// tile-codegen:end reduce.rope.1 family

// Qwen3-VL vision RoPE. Positions are axis-major [height,width] and each
// axis restarts the frequency index at zero, matching the HF concatenation.
// tile-codegen:begin reduce.rope.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_qwen3vl_vision_rope_f32(ANTFLY_CUDA_QWEN3VL_VISION_ROPE_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = total_chunks * head_dim;
    if (idx >= total) return;

    unsigned int chunk = idx / head_dim;
    unsigned int d = idx - chunk * head_dim;
    unsigned int rotary_pairs = head_dim / 2u;
    unsigned int pairs_per_axis = rotary_pairs / 2u;
    unsigned int pair = d < rotary_pairs ? d : d - rotary_pairs;
    unsigned int axis = pair < pairs_per_axis ? 0u : 1u;
    unsigned int local_pair = pair % pairs_per_axis;
    unsigned int token = chunk / heads_per_token;
    unsigned int position = positions[axis * token_count + token];
    float exponent = (2.0f * (float)local_pair) / (float)(head_dim / 2u);
    float frequency = 1.0f / powf(theta, exponent);
    float angle = (float)position * frequency;
    dst[idx] = antfly_qwen3vl_rotate(input, chunk * head_dim, pair, rotary_pairs, d, angle);
}

extern "C" __global__ void antfly_rope_decode_scalars_f32(ANTFLY_CUDA_ROPE_DECODE_SCALARS_PARAMS) {
    antfly_rope_impl<false, true>(dst, input, total_chunks, head_dim, rope_dim, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, 1.0f, decode_scalars);
}
// tile-codegen:end reduce.rope.2 family

// tile-codegen:begin kv.storage.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_decode_scalars_advance(
    unsigned int* decode_scalars,
    unsigned int position_delta,
    unsigned int query_position_delta,
    unsigned int kv_seq_delta,
    unsigned int total_sequence_delta,
    unsigned int kv_position_delta
) {
    if (blockIdx.x != 0 || threadIdx.x != 0 || decode_scalars == 0) return;
    decode_scalars[0] += position_delta;
    decode_scalars[1] += query_position_delta;
    decode_scalars[2] += kv_seq_delta;
    decode_scalars[3] += total_sequence_delta;
    decode_scalars[4] += kv_position_delta;
}
// tile-codegen:end kv.storage.direct.0 family

// tile-codegen:begin reduce.rope.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_rope_scaled_f32(ANTFLY_CUDA_ROPE_SCALED_PARAMS) {
    antfly_rope_impl<true, false>(dst, input, total_chunks, head_dim, rope_dim, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, scale, nullptr);
}

extern "C" __global__ void antfly_rope_scaled_decode_scalars_f32(ANTFLY_CUDA_ROPE_SCALED_DECODE_SCALARS_PARAMS) {
    antfly_rope_impl<true, true>(dst, input, total_chunks, head_dim, rope_dim, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, scale, decode_scalars);
}

extern "C" __global__ void antfly_rope_per_item_f32(ANTFLY_CUDA_ROPE_PER_ITEM_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total_chunks = batch * max_seq_len * num_heads;
    unsigned int total = total_chunks * head_dim;
    if (idx >= total) return;
    unsigned int chunk = idx / head_dim;
    unsigned int d = idx - chunk * head_dim;
    unsigned int token = chunk / num_heads;
    unsigned int item = token / max_seq_len;
    unsigned int pos = token - item * max_seq_len;
    unsigned int position = 0u;
    if (item < batch && pos < query_lengths[item]) {
        position = position_offsets[item] + pos;
    }
    unsigned int base = chunk * head_dim;
    dst[idx] = antfly_rope_value(input, base, d, head_dim, rope_dim, position, theta, freq_scale, consecutive_pairs);
}
// tile-codegen:end reduce.rope.3 family

// Fused normalization keeps its guarded scalar load and original reduction.
template<bool Decode>
__device__ __forceinline__ void antfly_rms_norm_heads_rope_impl(
    float* dst,
    const float* input,
    const float* weight,
    unsigned int total_chunks,
    unsigned int head_dim,
    unsigned int rope_dim,
    float eps,
    float theta,
    float freq_scale,
    unsigned int position_offset,
    unsigned int seq_len,
    unsigned int chunks_per_position,
    unsigned int consecutive_pairs,
    float output_scale,
    const unsigned int* decode_scalars
) {
    unsigned int chunk = blockIdx.x;
    unsigned int tid = threadIdx.x;
    if (chunk >= total_chunks || head_dim == 0u) return;
    if (Decode && decode_scalars != 0) position_offset = decode_scalars[0];
    unsigned int base = chunk * head_dim;

    float sumsq = 0.0f;
    for (unsigned int i = tid; i < head_dim; i += blockDim.x) {
        float x = input[base + i];
        sumsq += x * x;
    }
    __shared__ float partial[256];
    partial[tid] = sumsq;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) partial[tid] += partial[tid + stride];
        __syncthreads();
    }
    float norm_scale = rsqrtf(partial[0] / (float)head_dim + eps);

    for (unsigned int d = tid; d < head_dim; d += blockDim.x) {
        float value = input[base + d] * norm_scale * weight[d];
        unsigned int idx0;
        unsigned int idx1;
        unsigned int pair_index;
        unsigned int second;
        if (antfly_rope_pair_info(d, head_dim, rope_dim, consecutive_pairs, &idx0, &idx1, &pair_index, &second)) {
            unsigned int token_pos = (chunk / chunks_per_position) % seq_len;
            unsigned int position = position_offset + token_pos;
            float angle = ((float)position) * freq_scale * antfly_rope_frequency(pair_index, rope_dim, theta);
            float s = sinf(angle);
            float c = cosf(angle);
            float x0 = input[base + idx0] * norm_scale * weight[idx0];
            float x1 = input[base + idx1] * norm_scale * weight[idx1];
            value = second ? (x0 * s + x1 * c) : (x0 * c - x1 * s);
        }
        dst[base + d] = value * output_scale;
    }
}

// tile-codegen:begin reduce.rope.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_rms_norm_heads_rope_f32(ANTFLY_CUDA_RMS_NORM_HEADS_ROPE_PARAMS) {
    antfly_rms_norm_heads_rope_impl<false>(dst, input, weight, total_chunks, head_dim, rope_dim, eps, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, output_scale, nullptr);
}

extern "C" __global__ void antfly_rms_norm_heads_rope_decode_scalars_f32(ANTFLY_CUDA_RMS_NORM_HEADS_ROPE_DECODE_SCALARS_PARAMS) {
    antfly_rms_norm_heads_rope_impl<true>(dst, input, weight, total_chunks, head_dim, rope_dim, eps, theta, freq_scale, position_offset, seq_len, chunks_per_position, consecutive_pairs, output_scale, decode_scalars);
}
// tile-codegen:end reduce.rope.4 family

// tile-codegen:begin attention.direct.8 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const unsigned char* attn_or_mask,
    const float* bias,
    unsigned int batch,
    unsigned int q_seq_len,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int total_sequence_len,
    unsigned int mask_len,
    unsigned int bias_mode
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int q_hidden = num_heads * head_dim;
    unsigned int kv_hidden = num_kv_heads * head_dim;
    unsigned int total = batch * q_seq_len * q_hidden;
    if (idx >= total || num_kv_heads == 0u || (num_heads % num_kv_heads) != 0u) return;

    unsigned int d = idx % head_dim;
    unsigned int tmp = idx / head_dim;
    unsigned int head = tmp % num_heads;
    tmp /= num_heads;
    unsigned int qi = tmp % q_seq_len;
    unsigned int b = tmp / q_seq_len;
    unsigned int heads_per_group = num_heads / num_kv_heads;
    unsigned int kv_head = head / heads_per_group;
    unsigned int query_pos = query_position_offset + qi;
    float scale = rsqrtf((float)head_dim);
    float max_score = -3.402823466e+38f;

    for (unsigned int ki = 0; ki < kv_seq_len; ++ki) {
        unsigned int key_pos = kv_position_offset + ki;        bool valid = key_pos <= query_pos && (sliding_window == 0u || (query_pos - key_pos) < sliding_window);
        if (!valid) continue;

        unsigned int q_base = (b * q_seq_len + qi) * q_hidden + head * head_dim;
        unsigned int k_base = (b * kv_seq_len + ki) * kv_hidden + kv_head * head_dim;
        float score = 0.0f;        for (unsigned int j = 0; j < head_dim; ++j) {
            score += q[q_base + j] * k[k_base + j];

        }
        score *= scale;
        if (bias_mode == 1u) score += bias[(head * q_seq_len + qi) * kv_seq_len + ki];
        if (bias_mode == 2u) score += bias[((b * num_heads + head) * q_seq_len + qi) * kv_seq_len + ki];
        max_score = fmaxf(max_score, score);
    }

    float denom = 0.0f;
    float acc = 0.0f;
    for (unsigned int ki = 0; ki < kv_seq_len; ++ki) {
        unsigned int key_pos = kv_position_offset + ki;        bool valid = key_pos <= query_pos && (sliding_window == 0u || (query_pos - key_pos) < sliding_window);
        if (!valid) continue;

        unsigned int q_base = (b * q_seq_len + qi) * q_hidden + head * head_dim;
        unsigned int k_base = (b * kv_seq_len + ki) * kv_hidden + kv_head * head_dim;
        float score = 0.0f;        for (unsigned int j = 0; j < head_dim; ++j) {
            score += q[q_base + j] * k[k_base + j];

        }
        score *= scale;
        if (bias_mode == 1u) score += bias[(head * q_seq_len + qi) * kv_seq_len + ki];
        if (bias_mode == 2u) score += bias[((b * num_heads + head) * q_seq_len + qi) * kv_seq_len + ki];
        float e = expf(score - max_score);
        denom += e;
        unsigned int v_idx = (b * kv_seq_len + ki) * kv_hidden + kv_head * head_dim + d;
        acc += e * v[v_idx];
    }

    dst[idx] = denom > 0.0f ? acc / denom : 0.0f;
}
// tile-codegen:end attention.direct.8 family

// tile-codegen:begin attention.gqa_fast family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_scalars_fast_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const unsigned char* attn_or_mask,
    const float* bias,
    unsigned int batch,
    unsigned int q_seq_len,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int total_sequence_len,
    unsigned int mask_len,
    unsigned int bias_mode,
    const unsigned int* decode_scalars
) {
    if (decode_scalars != 0) {
        kv_position_offset = decode_scalars[4];
        query_position_offset = decode_scalars[1];
        kv_seq_len = decode_scalars[2];
        total_sequence_len = decode_scalars[3];
    }

    __shared__ float warp_sums[16];
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    unsigned int lane = threadIdx.x;
    unsigned int head = blockIdx.x;
    if (batch != 1u ||
        q_seq_len != 1u ||
        mask_len != 0u ||
        bias_mode != 0u ||
        head >= num_heads ||
        head_dim > 512u ||
        (head_dim & 31u) != 0u ||
        blockDim.x < head_dim ||
        num_kv_heads == 0u ||
        (num_heads % num_kv_heads) != 0u) return;

    const unsigned int b = 0u, qi = 0u;
    unsigned int query_pos = query_position_offset;
#include "../kernels/dense_fast_attention_online.cuh"
}

extern "C" __global__ void antfly_gqa_attention_prefill_fast_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const unsigned char* attn_or_mask,
    const float* bias,
    unsigned int batch,
    unsigned int q_seq_len,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int total_sequence_len,
    unsigned int mask_len,
    unsigned int bias_mode
) {
    (void)attn_or_mask;
    (void)bias;
    (void)total_sequence_len;

    __shared__ float warp_sums[16];
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    unsigned int lane = threadIdx.x;
    unsigned int block = blockIdx.x;
    unsigned int total_blocks = batch * q_seq_len * num_heads;
    if (batch == 0u ||
        q_seq_len <= 1u ||
        block >= total_blocks ||
        mask_len != 0u ||
        bias_mode != 0u ||
        head_dim > 512u ||
        (head_dim & 31u) != 0u ||
        blockDim.x < head_dim ||
        num_kv_heads == 0u ||
        (num_heads % num_kv_heads) != 0u) return;

    unsigned int head = block % num_heads;
    unsigned int tmp = block / num_heads;
    unsigned int qi = tmp % q_seq_len;
    unsigned int b = tmp / q_seq_len;
    unsigned int query_pos = query_position_offset + qi;

#include "../kernels/dense_fast_attention_online.cuh"
}
// tile-codegen:end attention.gqa_fast family

template<bool DeviceScalars>
__device__ __forceinline__ void antfly_gqa_scalar_decode_impl(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const unsigned char* attn_or_mask,
    const float* bias,
    unsigned int batch,
    unsigned int q_seq_len,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int total_sequence_len,
    unsigned int mask_len,
    unsigned int bias_mode,
    const unsigned int* decode_scalars
) {
    if constexpr (DeviceScalars) {
    if (decode_scalars != 0) {
        kv_position_offset = decode_scalars[4];
        query_position_offset = decode_scalars[1];
        kv_seq_len = decode_scalars[2];
        total_sequence_len = decode_scalars[3];
    }

    }
    __shared__ float reduce[512];
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    unsigned int lane = threadIdx.x;
    unsigned int block = blockIdx.x;
    unsigned int total_blocks = batch * q_seq_len * num_heads;
    if (block >= total_blocks || head_dim > 512u || blockDim.x < head_dim || num_kv_heads == 0u || (num_heads % num_kv_heads) != 0u) return;

    unsigned int head = block % num_heads;
    unsigned int tmp = block / num_heads;
    unsigned int qi = tmp % q_seq_len;
    unsigned int b = tmp / q_seq_len;
    unsigned int heads_per_group = num_heads / num_kv_heads;
    unsigned int kv_head = head / heads_per_group;
    unsigned int q_hidden = num_heads * head_dim;
    unsigned int kv_hidden = num_kv_heads * head_dim;
    unsigned int query_pos = query_position_offset + qi;
    unsigned int q_base = (b * q_seq_len + qi) * q_hidden + head * head_dim;
    float scale = rsqrtf((float)head_dim);
    if (lane == 0u) shared_max_score = -3.402823466e+38f;
    __syncthreads();

    for (unsigned int ki = 0; ki < kv_seq_len; ++ki) {
        unsigned int key_pos = kv_position_offset + ki;
        unsigned int mask_idx = query_pos * total_sequence_len + key_pos;
        bool future_allowed = attn_or_mask != 0 && mask_idx < mask_len && attn_or_mask[mask_idx] != 0u;
        bool future_blocked = key_pos > query_pos && !future_allowed;
        bool past_blocked = key_pos > query_pos || (sliding_window != 0u && (query_pos - key_pos) >= sliding_window);
        bool valid = !(future_blocked || past_blocked);
        float partial = 0.0f;
        if (valid && lane < head_dim) {
            unsigned int k_base = (b * kv_seq_len + ki) * kv_hidden + kv_head * head_dim;
            partial = q[q_base + lane] * k[k_base + lane];
        }
        reduce[lane] = partial;
        __syncthreads();
        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
            if (lane < stride) reduce[lane] += reduce[lane + stride];
            __syncthreads();
        }
        if (lane == 0u && valid) {
            float score = reduce[0] * scale;
            if (bias_mode == 1u) score += bias[(head * q_seq_len + qi) * kv_seq_len + ki];
            if (bias_mode == 2u) score += bias[((b * num_heads + head) * q_seq_len + qi) * kv_seq_len + ki];
            shared_max_score = fmaxf(shared_max_score, score);
        }
        __syncthreads();
    }

    if (lane == 0u) shared_denom = 0.0f;
    __syncthreads();
    float acc = 0.0f;
    for (unsigned int ki = 0; ki < kv_seq_len; ++ki) {
        unsigned int key_pos = kv_position_offset + ki;
        unsigned int mask_idx = query_pos * total_sequence_len + key_pos;
        bool future_allowed = attn_or_mask != 0 && mask_idx < mask_len && attn_or_mask[mask_idx] != 0u;
        bool future_blocked = key_pos > query_pos && !future_allowed;
        bool past_blocked = key_pos > query_pos || (sliding_window != 0u && (query_pos - key_pos) >= sliding_window);
        bool valid = !(future_blocked || past_blocked);
        float partial = 0.0f;
        if (valid && lane < head_dim) {
            unsigned int k_base = (b * kv_seq_len + ki) * kv_hidden + kv_head * head_dim;
            partial = q[q_base + lane] * k[k_base + lane];
        }
        reduce[lane] = partial;
        __syncthreads();
        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
            if (lane < stride) reduce[lane] += reduce[lane + stride];
            __syncthreads();
        }
        float e = 0.0f;
        if (valid) {
            float score = reduce[0] * scale;
            if (bias_mode == 1u) score += bias[(head * q_seq_len + qi) * kv_seq_len + ki];
            if (bias_mode == 2u) score += bias[((b * num_heads + head) * q_seq_len + qi) * kv_seq_len + ki];
            e = expf(score - shared_max_score);
        }
        if (lane == 0u) shared_denom += e;
        if (lane < head_dim) {
            unsigned int v_idx = (b * kv_seq_len + ki) * kv_hidden + kv_head * head_dim + lane;
            acc += e * v[v_idx];
        }
        __syncthreads();
    }

    if (lane < head_dim) {
        unsigned int out_idx = (b * q_seq_len + qi) * q_hidden + head * head_dim + lane;
        dst[out_idx] = shared_denom > 0.0f ? acc / shared_denom : 0.0f;
    }
}

// tile-codegen:begin attention.gqa_decode family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const unsigned char* attn_or_mask,
    const float* bias,
    unsigned int batch,
    unsigned int q_seq_len,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int total_sequence_len,
    unsigned int mask_len,
    unsigned int bias_mode
) {
    antfly_gqa_scalar_decode_impl<false>(dst, q, k, v, attn_or_mask, bias, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, nullptr);
}

extern "C" __global__ void antfly_gqa_attention_decode_scalars_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const unsigned char* attn_or_mask,
    const float* bias,
    unsigned int batch,
    unsigned int q_seq_len,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int total_sequence_len,
    unsigned int mask_len,
    unsigned int bias_mode,
    const unsigned int* decode_scalars
) {
    antfly_gqa_scalar_decode_impl<true>(dst, q, k, v, attn_or_mask, bias, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, decode_scalars);
}
// tile-codegen:end attention.gqa_decode family
// tile-codegen:begin attention.gqa_decode_wide.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_scalars_wide_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const unsigned char* attn_or_mask,
    const float* bias,
    unsigned int batch,
    unsigned int q_seq_len,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int total_sequence_len,
    unsigned int mask_len,
    unsigned int bias_mode,
    const unsigned int* decode_scalars
) {
    (void)attn_or_mask;
    (void)bias;
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    (void)total_sequence_len;

    const unsigned int kChunkKeys = 2048u;
    __shared__ float scores[2048];
    __shared__ float query[512];
    __shared__ float parts[1024];
    __shared__ float warp_max[32];
    __shared__ float warp_sum[32];
    const unsigned int tid = threadIdx.x, threads = blockDim.x;
    const unsigned int lane = tid & 31u, warp = tid >> 5u, warps = threads >> 5u;
    const unsigned int head = blockIdx.x;
    if (batch != 1u ||
        q_seq_len != 1u ||
        mask_len != 0u ||
        bias_mode != 0u ||
        head >= num_heads ||
        head_dim > 512u ||
        (head_dim & 31u) != 0u ||
        threads < head_dim ||
        threads > 1024u ||
        (threads & 31u) != 0u ||
        num_kv_heads == 0u ||
        (num_heads % num_kv_heads) != 0u) return;

    const unsigned int query_pos = query_position_offset;
    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
    const unsigned int kv_hidden = num_kv_heads * head_dim;
    const unsigned int kv_base = (head / (num_heads / num_kv_heads)) * head_dim;
    const unsigned int q_base = head * head_dim;
    const float scale = rsqrtf((float)head_dim);
    // Value accumulation: a group of head_dim threads owns every groups-th key.
    const unsigned int groups = threads / head_dim;
    const unsigned int group = tid / head_dim;
    const unsigned int dim = tid - group * head_dim;
    if (tid < head_dim) query[tid] = q[q_base + tid];
    float acc = 0.0f;
    float denom = 0.0f;
    float best = -3.402823466e+38f;
    __syncthreads();
    for (unsigned int chunk = key_start; chunk < key_end; chunk += kChunkKeys) {
        const unsigned int left = key_end - chunk;
        const unsigned int count = left < kChunkKeys ? left : kChunkKeys;
        float local = -3.402823466e+38f;
        for (unsigned int i = warp; i < count; i += warps) {
            const float* key = k + (size_t)(chunk + i) * kv_hidden + kv_base;
            float dot = 0.0f;
            for (unsigned int d = lane; d < head_dim; d += 32u) dot += query[d] * key[d];
            dot = antfly_device_warp_reduce_sum_f32(dot) * scale;
            if (lane == 0u) scores[i] = dot;
            local = fmaxf(local, dot);
        }
        if (lane == 0u) warp_max[warp] = local;
        __syncthreads();
        float chunk_best = warp_max[0];
        for (unsigned int w = 1u; w < warps; ++w) chunk_best = fmaxf(chunk_best, warp_max[w]);
        float sum = 0.0f;
        for (unsigned int i = tid; i < count; i += threads) {
            const float weight = expf(scores[i] - chunk_best);
            scores[i] = weight;
            sum += weight;
        }
        sum = antfly_device_warp_reduce_sum_f32(sum);
        if (lane == 0u) warp_sum[warp] = sum;
        __syncthreads();
        float chunk_sum = 0.0f;
        for (unsigned int w = 0u; w < warps; ++w) chunk_sum += warp_sum[w];
        float part = 0.0f;
        if (group < groups) {
            const float* value = v + (size_t)chunk * kv_hidden + kv_base + dim;
            for (unsigned int i = group; i < count; i += groups) part += scores[i] * value[(size_t)i * kv_hidden];
        }
        const float next = fmaxf(best, chunk_best);
        const float carry = expf(best - next);
        const float join = expf(chunk_best - next);
        acc = acc * carry + part * join;
        denom = denom * carry + chunk_sum * join;
        best = next;
        __syncthreads();
    }
    parts[tid] = acc;
    __syncthreads();
    if (tid < head_dim) {
        float total = 0.0f;
        for (unsigned int g = 0u; g < groups; ++g) total += parts[g * head_dim + tid];
        dst[q_base + tid] = denom > 0.0f ? total / denom : 0.0f;
    }
}
// tile-codegen:end attention.gqa_decode_wide.0 family

// quant-kernel-codegen:begin generated CUDA attention kernels (do not edit; run: zig build quant-kernel-codegen -- --write)
// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// Runtime source supplies these phases before embedding the template.

// Native split-K GQA schedules: geometry fixes registers and shared extents.
// Scalar replay, reduction trees, masks and accumulation order stay explicit.
#ifndef ANTFLY_GQA_SPLIT_F32
#define ANTFLY_GQA_SPLIT_F32

#define ANTFLY_GQA_SPLIT_STAGE_PARAMS \
    float* partial_values, \
    float* partial_max, \
    float* partial_denom, \
    const float* q, \
    const float* k, \
    const float* v, \
    const unsigned char* attn_or_mask, \
    const float* bias, \
    unsigned int batch, \
    unsigned int q_seq_len, \
    unsigned int kv_seq_len, \
    unsigned int num_heads, \
    unsigned int num_kv_heads, \
    unsigned int head_dim, \
    unsigned int query_position_offset, \
    unsigned int kv_position_offset, \
    unsigned int sliding_window, \
    unsigned int total_sequence_len, \
    unsigned int mask_len, \
    unsigned int bias_mode, \
    unsigned int split_kv_min_tokens, \
    const unsigned int* decode_scalars

#define ANTFLY_GQA_SPLIT_STAGE_ARGS partial_values, partial_max, partial_denom, q, k, v, attn_or_mask, bias, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, split_kv_min_tokens, decode_scalars

template<unsigned HeadDim, unsigned Threads, unsigned HeadsPerKv, unsigned Splits, unsigned MaxHeads>
__device__ __forceinline__ void antfly_gqa_split_stage(ANTFLY_GQA_SPLIT_STAGE_PARAMS) {
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    if (kv_seq_len < split_kv_min_tokens) return;
    if (batch != 1u || q_seq_len != 1u || mask_len != 0u || bias_mode != 0u ||
        head_dim != HeadDim || blockDim.x != Threads ||
        num_kv_heads == 0u || num_heads == 0u || (num_heads % num_kv_heads) != 0u ||
        (num_heads / num_kv_heads) > HeadsPerKv || num_heads > MaxHeads) return;
    const unsigned int splits = Splits;
    const unsigned int split = blockIdx.x % splits;
    const unsigned int head_block = blockIdx.x / splits;
    const unsigned int head = head_block % num_heads;
    const unsigned int b = head_block / num_heads;
    if (b >= batch) return;
    const unsigned int heads_per_kv = num_heads / num_kv_heads;
    const unsigned int kv_head = head / heads_per_kv;
    const unsigned int query_pos = query_position_offset;
    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
    unsigned int split_begin = (kv_seq_len * split) / splits;
    unsigned int split_end = (kv_seq_len * (split + 1u)) / splits;
    if (split_begin < key_start) split_begin = key_start;
    if (split_end > key_end) split_end = key_end;
    if (split_begin > split_end) split_begin = split_end;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int q_hidden = num_heads * head_dim;
    const unsigned int kv_hidden = num_kv_heads * head_dim;
    const unsigned int q_base = (b * q_seq_len) * q_hidden + head * head_dim;
    const float scale_input = (float)head_dim;
    float scale;
    asm volatile ("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"(scale_input));

    __shared__ float warp_sums[Threads / 32];
    __shared__ float head_max;
    __shared__ float head_denom;
    __shared__ float head_alpha;
    __shared__ float head_beta;
    float q_values[HeadDim / Threads];
    float acc[HeadDim / Threads];
#pragma unroll
    for (unsigned int item = 0u; item < HeadDim / Threads; ++item) {
        const unsigned int d = tid + item * blockDim.x;
        q_values[item] = q[q_base + d];
        acc[item] = 0.0f;
    }
    if (tid == 0u) {
        head_max = -3.402823466e+38f;
        head_denom = 0.0f;
        head_alpha = 0.0f;
        head_beta = 0.0f;
    }
    __syncthreads();

    for (unsigned int ki = split_begin; ki < split_end; ++ki) {
        const unsigned int key_pos = kv_position_offset + ki;
        const unsigned int mask_idx = query_pos * total_sequence_len + key_pos;
        const bool future_allowed = attn_or_mask != 0 && mask_idx < mask_len && attn_or_mask[mask_idx] != 0u;
        const bool future_blocked = key_pos > query_pos && !future_allowed;
        const bool past_blocked = key_pos > query_pos || (sliding_window != 0u && (query_pos - key_pos) >= sliding_window);
        const bool valid = !(future_blocked || past_blocked);
        const unsigned int kv_base = (b * kv_seq_len + ki) * kv_hidden + kv_head * head_dim;

        float dot = 0.0f;
#pragma unroll
        for (unsigned int item = 0u; item < HeadDim / Threads; ++item) {
            const unsigned int d = tid + item * blockDim.x;
            const float key_value = valid ? k[kv_base + d] : 0.0f;
            dot += q_values[item] * key_value;
        }
        for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
            dot += __shfl_down_sync(0xffffffffu, dot, offset);
        }
        if (lane == 0u) warp_sums[warp] = dot;
        __syncthreads();

        float block_dot = (warp == 0u && lane < Threads / 32) ? warp_sums[lane] : 0.0f;
        if (warp == 0u) {
            for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
                block_dot += __shfl_down_sync(0xffffffffu, block_dot, offset);
            }
            if (lane == 0u) {
                float score = valid ? block_dot * scale : -3.402823466e+38f;
                if (valid && bias_mode == 1u) score += bias[head * kv_seq_len + ki];
                if (valid && bias_mode == 2u) score += bias[(b * num_heads + head) * kv_seq_len + ki];
                const float next_max = fmaxf(head_max, score);
                const float alpha = head_denom > 0.0f ? expf(head_max - next_max) : 0.0f;
                const float beta = valid ? expf(score - next_max) : 0.0f;
                head_denom = head_denom * alpha + beta;
                head_max = next_max;
                head_alpha = alpha;
                head_beta = beta;
            }
        }
        __syncthreads();

#pragma unroll
        for (unsigned int item = 0u; item < HeadDim / Threads; ++item) {
            const unsigned int d = tid + item * blockDim.x;
            const float value = valid ? v[kv_base + d] : 0.0f;
            acc[item] = acc[item] * head_alpha + head_beta * value;
        }
    }

    const unsigned int partial = (b * num_heads + head) * splits + split;
#pragma unroll
    for (unsigned int item = 0u; item < HeadDim / Threads; ++item) {
        const unsigned int d = tid + item * blockDim.x;
        partial_values[(size_t)partial * head_dim + d] = acc[item];
    }
    if (tid == 0u) {
        partial_max[partial] = head_max;
        partial_denom[partial] = head_denom;
    }
}

#define ANTFLY_GQA_SPLIT_REDUCE_PARAMS \
    float* dst, \
    const float* partial_values, \
    const float* partial_max, \
    const float* partial_denom, \
    unsigned int batch, \
    unsigned int num_heads, \
    unsigned int head_dim, \
    unsigned int kv_seq_len, \
    unsigned int split_kv_min_tokens, \
    const unsigned int* decode_scalars

#define ANTFLY_GQA_SPLIT_REDUCE_ARGS dst, partial_values, partial_max, partial_denom, batch, num_heads, head_dim, kv_seq_len, split_kv_min_tokens, decode_scalars

template<unsigned HeadDim, unsigned Threads, unsigned Splits, unsigned MaxHeads>
__device__ __forceinline__ void antfly_gqa_split_reduce(ANTFLY_GQA_SPLIT_REDUCE_PARAMS) {
    if (decode_scalars != 0) kv_seq_len = decode_scalars[2];
    if (kv_seq_len < split_kv_min_tokens) return;
    if (batch != 1u || head_dim != HeadDim || blockDim.x != Threads || num_heads > MaxHeads) return;
    const unsigned int head_block = blockIdx.x;
    if (head_block >= batch * num_heads) return;
    const unsigned int splits = Splits;
    __shared__ float merged_denom;
    __shared__ float merge_alpha[Splits];
    __shared__ float merge_beta[Splits];
    if (threadIdx.x == 0u) {
        float merged_max = -3.402823466e+38f;
        float denom = 0.0f;
        for (unsigned int split = 0u; split < splits; ++split) {
            const unsigned int partial = head_block * splits + split;
            const float local_denom = partial_denom[partial];
            if (local_denom > 0.0f) {
                const float next_max = fmaxf(merged_max, partial_max[partial]);
                const float alpha = denom > 0.0f ? expf(merged_max - next_max) : 0.0f;
                const float beta = expf(partial_max[partial] - next_max);
                denom = denom * alpha + local_denom * beta;
                merged_max = next_max;
                merge_alpha[split] = alpha;
                merge_beta[split] = beta;
            } else {
                merge_alpha[split] = 1.0f;
                merge_beta[split] = 0.0f;
            }
        }
        merged_denom = denom;
    }
    __syncthreads();
#pragma unroll
    for (unsigned int item = 0u; item < HeadDim / Threads; ++item) {
        const unsigned int d = threadIdx.x + item * blockDim.x;
        float numerator = 0.0f;
#pragma unroll
        for (unsigned int split = 0u; split < splits; ++split) {
            const unsigned int partial = head_block * splits + split;
            numerator = numerator * merge_alpha[split] + partial_values[(size_t)partial * head_dim + d] * merge_beta[split];
        }
        dst[(size_t)head_block * head_dim + d] = merged_denom > 0.0f ? numerator / merged_denom : 0.0f;
    }
}

#define ANTFLY_GQA_SERIAL_PARAMS \
    float* dst, \
    const float* q, \
    const float* k, \
    const float* v, \
    const unsigned char* attn_or_mask, \
    const float* bias, \
    unsigned int batch, \
    unsigned int q_seq_len, \
    unsigned int kv_seq_len, \
    unsigned int num_heads, \
    unsigned int num_kv_heads, \
    unsigned int head_dim, \
    unsigned int query_position_offset, \
    unsigned int kv_position_offset, \
    unsigned int sliding_window, \
    unsigned int total_sequence_len, \
    unsigned int mask_len, \
    unsigned int bias_mode, \
    unsigned int split_kv_min_tokens, \
    const unsigned int* decode_scalars
#define ANTFLY_GQA_SERIAL_ARGS dst, q, k, v, attn_or_mask, bias, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, split_kv_min_tokens, decode_scalars

template<unsigned HeadDim, unsigned Threads, unsigned HeadsPerKv, unsigned MaxHeads>
__device__ __forceinline__ void antfly_gqa_serial(ANTFLY_GQA_SERIAL_PARAMS) {
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_KV(decode_scalars)
    }
    if (kv_seq_len >= split_kv_min_tokens) return;
    const unsigned int block = blockIdx.x;
    if (batch != 1u || q_seq_len != 1u || mask_len != 0u || bias_mode != 0u ||
        block >= num_heads || head_dim != HeadDim || blockDim.x != Threads ||
        num_kv_heads == 0u || num_heads == 0u || (num_heads % num_kv_heads) != 0u ||
        (num_heads / num_kv_heads) > HeadsPerKv || num_heads > MaxHeads) return;
    __shared__ float warp_sums[16];
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    const unsigned int lane = threadIdx.x;
    const unsigned int head = block;
    const unsigned int query_pos = query_position_offset;
    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
    const unsigned int heads_per_group = num_heads / num_kv_heads;
    const unsigned int kv_head = head / heads_per_group;
    const unsigned int kv_hidden = num_kv_heads * head_dim;
    const unsigned int q_base = head * head_dim;
    const float scale_input = (float)head_dim;
    float scale;
    asm volatile ("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"(scale_input));
    if (lane == 0u) {
        shared_max_score = -3.402823466e+38f;
        shared_denom = 0.0f;
    }
    __syncthreads();

    float acc = 0.0f;
    for (unsigned int ki = key_start; ki < key_end; ++ki) {
        float partial = 0.0f;
        if (lane < head_dim) {
            const unsigned int k_base = ki * kv_hidden + kv_head * head_dim;
            partial = q[q_base + lane] * k[k_base + lane];
        }
        const float dot = antfly_block_reduce_sum_f32(partial, warp_sums);
        if (lane == 0u) {
            const float score = dot * scale;
            const float next_max = fmaxf(shared_max_score, score);
            shared_alpha = expf(shared_max_score - next_max);
            shared_beta = expf(score - next_max);
            shared_denom = shared_denom * shared_alpha + shared_beta;
            shared_max_score = next_max;
        }
        __syncthreads();
        if (lane < head_dim) {
            const unsigned int v_idx = ki * kv_hidden + kv_head * head_dim + lane;
            acc = acc * shared_alpha + shared_beta * v[v_idx];
        }
        __syncthreads();
    }

    if (lane < head_dim) {
        const unsigned int out_idx = head * head_dim + lane;
        dst[out_idx] = shared_denom > 0.0f ? acc / shared_denom : 0.0f;
    }

    (void)attn_or_mask;
    (void)bias;
    (void)total_sequence_len;
}

#endif
// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// Runtime source supplies these phases before embedding the template.
// Exact score prework and chronological online-softmax consumers. Geometry
// specializes statically; serial and tiled schedules retain their own lane
// ownership, scratch capacity, launch admission, and floating-point recurrence.
#ifndef ANTFLY_GQA_SCORE_PREWORK_F32
#define ANTFLY_GQA_SCORE_PREWORK_F32

#define ANTFLY_GQA_SCORE_PARAMS \
    float* scores,\
    const float* q,\
    const unsigned char* k,\
    const unsigned int* block_table,\
    unsigned int batch,\
    unsigned int q_seq_len,\
    unsigned int kv_seq_len,\
    unsigned int num_heads,\
    unsigned int num_kv_heads,\
    unsigned int head_dim,\
    unsigned int query_position_offset,\
    unsigned int kv_position_offset,\
    unsigned int sliding_window,\
    unsigned int total_sequence_len,\
    unsigned int key_row_bytes,\
    unsigned int base_key_row_bytes,\
    unsigned int block_count,\
    unsigned int page_size_tokens,\
    unsigned int format,\
    unsigned int physical_token_capacity,\
    unsigned int score_capacity,\
    unsigned int chunk_size,\
    unsigned int chunk_count,\
    const unsigned int* decode_scalars
#define ANTFLY_GQA_SCORE_ARGS scores, q, k, block_table, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, key_row_bytes, base_key_row_bytes, block_count, page_size_tokens, format, physical_token_capacity, score_capacity, chunk_size, chunk_count, decode_scalars

#define ANTFLY_GQA_SCORE_CONSUMER_PARAMS \
    float* dst,\
    const float* scores,\
    const unsigned char* v,\
    const unsigned int* block_table,\
    unsigned int batch,\
    unsigned int q_seq_len,\
    unsigned int kv_seq_len,\
    unsigned int num_heads,\
    unsigned int num_kv_heads,\
    unsigned int head_dim,\
    unsigned int query_position_offset,\
    unsigned int kv_position_offset,\
    unsigned int sliding_window,\
    unsigned int total_sequence_len,\
    unsigned int value_row_bytes,\
    unsigned int block_count,\
    unsigned int page_size_tokens,\
    unsigned int value_format,\
    unsigned int physical_token_capacity,\
    unsigned int score_capacity,\
    const unsigned int* decode_scalars
#define ANTFLY_GQA_SCORE_CONSUMER_ARGS dst, scores, v, block_table, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, value_row_bytes, block_count, page_size_tokens, value_format, physical_token_capacity, score_capacity, decode_scalars

template<unsigned HeadDim, unsigned Threads, unsigned HeadsPerKv, unsigned MaxHeads, unsigned Chunks, unsigned MaxScores>
__device__ __forceinline__ void antfly_gqa_score_prework(ANTFLY_GQA_SCORE_PARAMS) {
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    if (batch != 1u || q_seq_len != 1u || head_dim != HeadDim || blockDim.x != Threads ||
        score_capacity == 0u || score_capacity > MaxScores || chunk_size == 0u ||
        chunk_count != Chunks || key_row_bytes == 0u || base_key_row_bytes != key_row_bytes ||
        (format != 0u && format != 2u) || num_kv_heads == 0u || num_heads == 0u ||
        (num_heads % num_kv_heads) != 0u || (num_heads / num_kv_heads) > HeadsPerKv ||
        num_heads > MaxHeads) return;
    const unsigned int block = blockIdx.x;
    const unsigned int head = block / chunk_count;
    const unsigned int chunk = block - head * chunk_count;
    if (head >= num_heads) return;
    __shared__ float warp_sums[Threads / 32u];
    const unsigned int lane = threadIdx.x;
    const unsigned int query_pos = query_position_offset;
    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
    const unsigned int visible_count = key_end - key_start;
    if (visible_count > score_capacity) return;
    unsigned int chunk_begin = key_start + chunk * chunk_size;
    unsigned int chunk_end = chunk_begin + chunk_size;
    if (chunk_end > key_end) chunk_end = key_end;
    if (chunk_begin >= chunk_end) return;
    const unsigned int heads_per_group = num_heads / num_kv_heads;
    const unsigned int kv_head = head / heads_per_group;
    const unsigned int q_base = head * head_dim;
    const float scale_input = (float)head_dim;
    float scale;
    asm volatile ("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"(scale_input));
    for (unsigned int ki = chunk_begin; ki < chunk_end; ++ki) {
        const unsigned int physical_token = antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
        const bool valid = physical_token != 0xffffffffu;
        const unsigned char* k_row = valid ? k + (size_t)physical_token * key_row_bytes : k;
        float partial = 0.0f;
        if (valid && lane < head_dim) {
            const unsigned int value_index = kv_head * head_dim + lane;
            const float key_value = format == 0u
                ? antfly_tq_decode_polar4_at(k_row, value_index)
                : antfly_tq_f16_value(k_row, value_index);
            partial = q[q_base + lane] * key_value;
        }
        const float dot = antfly_block_reduce_sum_f32(partial, warp_sums);
        if (lane == 0u && valid) scores[(size_t)head * score_capacity + (ki - key_start)] = dot * scale;
    }
    (void)total_sequence_len;
}

// Prefix maxima commute across lanes. The denominator and value sums still
// follow the scalar online recurrence in chronological order.
__device__ __forceinline__ float antfly_gqa_warp_prefix_max(float value) {
    const unsigned int lane = threadIdx.x & 31u;
#pragma unroll
    for (unsigned int offset = 1u; offset < 32u; offset *= 2u) {
        const float previous = __shfl_up_sync(0xffffffffu, value, offset);
        if (lane >= offset) value = fmaxf(value, previous);
    }
    return value;
}

__device__ __forceinline__ void antfly_gqa_online_coefficients(
    const float* scores, const unsigned int* physical_rows, unsigned int count,
    float* group_maxima, float* alpha, float* beta) {
    const unsigned int warp = threadIdx.x / 32u;
    const unsigned int lane = threadIdx.x & 31u;
    const unsigned int warps = blockDim.x / 32u;
    const unsigned int groups = (count + 31u) / 32u;
    const float floor = -3.402823466e+38f;
    for (unsigned int group = warp; group < groups; group += warps) {
        const unsigned int i = group * 32u + lane;
        const float score = i < count && physical_rows[i] != 0xffffffffu ? scores[i] : floor;
        const float maximum = antfly_gqa_warp_prefix_max(score);
        if (lane == 31u) group_maxima[group] = maximum;
    }
    __syncthreads();
    if (warp == 0u) {
        // Propagate the last group's maximum into the next 1,024 keys.
        float carry = floor;
        for (unsigned int base = 0u; base < groups; base += 32u) {
            const unsigned int group = base + lane;
            const float maximum = antfly_gqa_warp_prefix_max(fmaxf(carry, group < groups ? group_maxima[group] : floor));
            const float previous = __shfl_up_sync(0xffffffffu, maximum, 1);
            if (group < groups) group_maxima[group] = lane == 0u ? carry : previous;
            carry = __shfl_sync(0xffffffffu, maximum, 31);
        }
    }
    __syncthreads();
    for (unsigned int group = warp; group < groups; group += warps) {
        const unsigned int i = group * 32u + lane;
        const bool valid = i < count && physical_rows[i] != 0xffffffffu;
        const float score = valid ? scores[i] : floor;
        const float prior_group = group_maxima[group];
        const float maximum = antfly_gqa_warp_prefix_max(fmaxf(prior_group, score));
        const float previous = __shfl_up_sync(0xffffffffu, maximum, 1);
        if (i < count) {
            alpha[i] = valid ? expf((lane == 0u ? prior_group : previous) - maximum) : 1.0f;
            beta[i] = valid ? expf(score - maximum) : 0.0f;
        }
    }
    __syncthreads();
}

template<unsigned HeadDim, unsigned Threads, unsigned HeadsPerKv, unsigned MaxHeads, unsigned MaxScores, bool Tiled>
__device__ __forceinline__ void antfly_gqa_score_consumer(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    const unsigned int head = blockIdx.x;
    const unsigned int output_tile = blockIdx.y;
    if (batch != 1u || q_seq_len != 1u || head >= num_heads ||
        head_dim != HeadDim || blockDim.x != Threads ||
        (Tiled && output_tile >= head_dim / 64u) || value_row_bytes == 0u ||
        (value_format != 0u && value_format != 2u) || score_capacity == 0u || score_capacity > MaxScores || num_kv_heads == 0u ||
        num_heads == 0u || (num_heads % num_kv_heads) != 0u ||
        (num_heads / num_kv_heads) > HeadsPerKv || num_heads > MaxHeads) return;
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    __shared__ float shared_alpha[MaxScores];
    __shared__ float shared_beta[MaxScores];
    const unsigned int tile_lane = threadIdx.x;
    const unsigned int lane = Tiled ? output_tile * 64u + tile_lane : tile_lane;
    const unsigned int query_pos = query_position_offset;
    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
    if (key_start > key_end) key_start = key_end;
    if (key_end - key_start > score_capacity) return;
    const unsigned int heads_per_group = num_heads / num_kv_heads;
    const unsigned int kv_head = head / heads_per_group;
    extern __shared__ unsigned int score_scratch[];
    unsigned int scratch_bytes = 0u;
    if (!Tiled) asm("mov.u32 %0, %%dynamic_smem_size;" : "=r"(scratch_bytes));
    const unsigned int count = key_end - key_start;
    const unsigned int groups = (count + 31u) / 32u;
    const bool parallel = !Tiled && count <= 2560u && scratch_bytes >= (count + groups) * sizeof(unsigned int);
    if (parallel) {
        for (unsigned int i = tile_lane; i < count; i += Threads)
            score_scratch[i] = antfly_tq_physical_token(key_start + i, block_table, block_count, page_size_tokens, physical_token_capacity);
        __syncthreads();
        antfly_gqa_online_coefficients(scores + (size_t)head * score_capacity, score_scratch, count,
            reinterpret_cast<float*>(score_scratch + count), shared_alpha, shared_beta);
        if (tile_lane == 0u) {
            float denom = 0.0f;
            for (unsigned int i = 0u; i < count; ++i)
                denom = __fmaf_rn(denom, shared_alpha[i], shared_beta[i]);
            shared_denom = denom;
        }
    } else if (tile_lane == 0u) {
        shared_max_score = -3.402823466e+38f;
        shared_denom = 0.0f;
        for (unsigned int ki = key_start; ki < key_end; ++ki) {
            const unsigned int physical_token = antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
            const bool valid = physical_token != 0xffffffffu;
            const unsigned int recurrence_index = ki - key_start;
            if (valid) {
                const float score = scores[(size_t)head * score_capacity + (ki - key_start)];
                const float next_max = fmaxf(shared_max_score, score);
                shared_alpha[recurrence_index] = expf(shared_max_score - next_max);
                shared_beta[recurrence_index] = expf(score - next_max);
                shared_denom = shared_denom * shared_alpha[recurrence_index] + shared_beta[recurrence_index];
                shared_max_score = next_max;
            } else {
                shared_alpha[recurrence_index] = 1.0f;
                shared_beta[recurrence_index] = 0.0f;
            }
        }
    }
    __syncthreads();
    float acc = 0.0f;
    if (lane < head_dim) {
        unsigned int ki = key_start;
        if (!Tiled && parallel && value_format == 2u && count >= 1024u) {
            // Issue independent F16 row loads before the ordered FP32 recurrence.
            constexpr unsigned int rows = 8u;
            const unsigned int column = kv_head * head_dim + lane;
            for (; key_end - ki >= rows; ki += rows) {
                float values[rows], alpha[rows], beta[rows];
                bool present[rows];
#pragma unroll
                for (unsigned int j = 0u; j < rows; ++j) {
                    const unsigned int index = ki - key_start + j;
                    const unsigned int physical = score_scratch[index];
                    present[j] = physical != 0xffffffffu;
                    alpha[j] = shared_alpha[index];
                    beta[j] = shared_beta[index];
                    if (present[j]) {
                        const unsigned char* row = v + (size_t)physical * value_row_bytes;
                        values[j] = antfly_tq_f16_value(row, column);
                    }
                }
#pragma unroll
                for (unsigned int j = 0u; j < rows; ++j) {
                    acc *= alpha[j];
                    if (present[j]) acc += beta[j] * values[j];
                }
            }
        }
        for (; ki < key_end; ++ki) {
            const unsigned int physical_token = parallel ? score_scratch[ki - key_start] : antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
            const bool valid = physical_token != 0xffffffffu;
            const unsigned int recurrence_index = ki - key_start;
            acc *= shared_alpha[recurrence_index];
            if (valid) {
                const unsigned char* v_row = v + (size_t)physical_token * value_row_bytes;
                const unsigned int value_index = kv_head * head_dim + lane;
                const float value = value_format == 0u
                    ? reinterpret_cast<const float*>(v_row)[value_index]
                    : antfly_tq_f16_value(v_row, value_index);
                acc += shared_beta[recurrence_index] * value;
            }
        }
    }
    if (lane < head_dim) dst[head * head_dim + lane] = shared_denom > 0.0f ? acc / shared_denom : 0.0f;
    (void)total_sequence_len;
}

#endif
// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_split_kv_hd256_f32_stage1_v1 plan_id=cuda/attention/decode_1x/hd256/gqa16/split8/min512/f32/device_scalars
extern "C" __global__ void antfly_gqa_attention_decode_scalars_hd256_f32_v1(ANTFLY_GQA_SERIAL_PARAMS) {
    antfly_gqa_serial<256u, 256u, 16u, 32u>(ANTFLY_GQA_SERIAL_ARGS);
}


extern "C" __global__ void antfly_gqa_attention_decode_split_kv_hd256_f32_stage1_v1(ANTFLY_GQA_SPLIT_STAGE_PARAMS) {
    antfly_gqa_split_stage<256u, 256u, 16u, 8u, 32u>(ANTFLY_GQA_SPLIT_STAGE_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_split_kv_hd256_f32_stage2_v1(ANTFLY_GQA_SPLIT_REDUCE_PARAMS) {
    antfly_gqa_split_reduce<256u, 256u, 8u, 32u>(ANTFLY_GQA_SPLIT_REDUCE_ARGS);
}

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_split_kv_hd512_f32_stage1_v1 plan_id=cuda/attention/decode_1x/hd512/gqa16/split8/min512/f32/device_scalars
extern "C" __global__ void antfly_gqa_attention_decode_scalars_hd512_f32_v1(ANTFLY_GQA_SERIAL_PARAMS) {
    antfly_gqa_serial<512u, 512u, 16u, 32u>(ANTFLY_GQA_SERIAL_ARGS);
}


extern "C" __global__ void antfly_gqa_attention_decode_split_kv_hd512_f32_stage1_v1(ANTFLY_GQA_SPLIT_STAGE_PARAMS) {
    antfly_gqa_split_stage<512u, 512u, 16u, 8u, 32u>(ANTFLY_GQA_SPLIT_STAGE_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_split_kv_hd512_f32_stage2_v1(ANTFLY_GQA_SPLIT_REDUCE_PARAMS) {
    antfly_gqa_split_reduce<512u, 512u, 8u, 32u>(ANTFLY_GQA_SPLIT_REDUCE_ARGS);
}

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_split2_kv_hd256_f32_stage1_v1 plan_id=cuda/attention/decode_1x/hd256/gqa16/split2/min512/f32/device_scalars
extern "C" __global__ void antfly_gqa_attention_decode_scalars_split2_hd256_f32_v1(ANTFLY_GQA_SERIAL_PARAMS) {
    antfly_gqa_serial<256u, 256u, 16u, 32u>(ANTFLY_GQA_SERIAL_ARGS);
}


extern "C" __global__ void antfly_gqa_attention_decode_split2_kv_hd256_f32_stage1_v1(ANTFLY_GQA_SPLIT_STAGE_PARAMS) {
    antfly_gqa_split_stage<256u, 256u, 16u, 2u, 32u>(ANTFLY_GQA_SPLIT_STAGE_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_split2_kv_hd256_f32_stage2_v1(ANTFLY_GQA_SPLIT_REDUCE_PARAMS) {
    antfly_gqa_split_reduce<256u, 256u, 2u, 32u>(ANTFLY_GQA_SPLIT_REDUCE_ARGS);
}

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_split2_kv_hd512_f32_stage1_v1 plan_id=cuda/attention/decode_1x/hd512/gqa16/split2/min512/f32/device_scalars
extern "C" __global__ void antfly_gqa_attention_decode_scalars_split2_hd512_f32_v1(ANTFLY_GQA_SERIAL_PARAMS) {
    antfly_gqa_serial<512u, 512u, 16u, 32u>(ANTFLY_GQA_SERIAL_ARGS);
}


extern "C" __global__ void antfly_gqa_attention_decode_split2_kv_hd512_f32_stage1_v1(ANTFLY_GQA_SPLIT_STAGE_PARAMS) {
    antfly_gqa_split_stage<512u, 512u, 16u, 2u, 32u>(ANTFLY_GQA_SPLIT_STAGE_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_split2_kv_hd512_f32_stage2_v1(ANTFLY_GQA_SPLIT_REDUCE_PARAMS) {
    antfly_gqa_split_reduce<512u, 512u, 2u, 32u>(ANTFLY_GQA_SPLIT_REDUCE_ARGS);
}

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_split4_kv_hd256_f32_stage1_v1 plan_id=cuda/attention/decode_1x/hd256/gqa16/split4/min512/f32/device_scalars
extern "C" __global__ void antfly_gqa_attention_decode_scalars_split4_hd256_f32_v1(ANTFLY_GQA_SERIAL_PARAMS) {
    antfly_gqa_serial<256u, 256u, 16u, 32u>(ANTFLY_GQA_SERIAL_ARGS);
}


extern "C" __global__ void antfly_gqa_attention_decode_split4_kv_hd256_f32_stage1_v1(ANTFLY_GQA_SPLIT_STAGE_PARAMS) {
    antfly_gqa_split_stage<256u, 256u, 16u, 4u, 32u>(ANTFLY_GQA_SPLIT_STAGE_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_split4_kv_hd256_f32_stage2_v1(ANTFLY_GQA_SPLIT_REDUCE_PARAMS) {
    antfly_gqa_split_reduce<256u, 256u, 4u, 32u>(ANTFLY_GQA_SPLIT_REDUCE_ARGS);
}

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_split4_kv_hd512_f32_stage1_v1 plan_id=cuda/attention/decode_1x/hd512/gqa16/split4/min512/f32/device_scalars
extern "C" __global__ void antfly_gqa_attention_decode_scalars_split4_hd512_f32_v1(ANTFLY_GQA_SERIAL_PARAMS) {
    antfly_gqa_serial<512u, 512u, 16u, 32u>(ANTFLY_GQA_SERIAL_ARGS);
}


extern "C" __global__ void antfly_gqa_attention_decode_split4_kv_hd512_f32_stage1_v1(ANTFLY_GQA_SPLIT_STAGE_PARAMS) {
    antfly_gqa_split_stage<512u, 512u, 16u, 4u, 32u>(ANTFLY_GQA_SPLIT_STAGE_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_split4_kv_hd512_f32_stage2_v1(ANTFLY_GQA_SPLIT_REDUCE_PARAMS) {
    antfly_gqa_split_reduce<512u, 512u, 4u, 32u>(ANTFLY_GQA_SPLIT_REDUCE_ARGS);
}

// Production generated attention route from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_turboquant_score_prework_hd256_f32_v1 plan_id=cuda/attention/decode_1x/hd256/gqa16/score-prework/max4096/consumers-serial+tiled64-max512/f32/device_scalars
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_score_prework_hd256_f32_v1(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_gqa_score_prework<256u, 256u, 16u, 32u, 128u, 4096u>(ANTFLY_GQA_SCORE_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_score_prework_serial_hd256_f32_v1(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_gqa_score_consumer<256u, 256u, 16u, 32u, 4096u, false>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_score_prework_tiled64_hd256_f32_v1(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_gqa_score_consumer<256u, 64u, 16u, 32u, 512u, true>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}

// Production generated attention route from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_turboquant_score_prework_hd512_f32_v1 plan_id=cuda/attention/decode_1x/hd512/gqa16/score-prework/max4096/consumers-serial+tiled64-max4096/f32/device_scalars
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_score_prework_hd512_f32_v1(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_gqa_score_prework<512u, 512u, 16u, 32u, 128u, 4096u>(ANTFLY_GQA_SCORE_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_score_prework_serial_hd512_f32_v1(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_gqa_score_consumer<512u, 512u, 16u, 32u, 4096u, false>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_score_prework_tiled64_hd512_f32_v1(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_gqa_score_consumer<512u, 64u, 16u, 32u, 4096u, true>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
template<unsigned Width>
__device__ __forceinline__ void antfly_paged_score_f16_warp_per_key(ANTFLY_GQA_SCORE_PARAMS) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    if (batch != 1 || q_seq_len != 1 || format != 2 ||
        query_position_offset < kv_position_offset || !kv_seq_len) return;

    const unsigned tiles_per_head = (score_capacity + 7) / 8;
    const unsigned head = blockIdx.x / tiles_per_head;
    const unsigned offset = (blockIdx.x % tiles_per_head) * 8 + threadIdx.x / 32;
    unsigned begin = 0, end = 0;
    ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
        kv_position_offset, sliding_window, begin, end)
    if (offset >= end - begin || end - begin > score_capacity) return;
    const unsigned row = antfly_tq_physical_token(begin + offset, block_table,
        block_count, page_size_tokens, physical_token_capacity);
    if (row == 0xffffffffu) return;

    const unsigned lane = threadIdx.x % 32;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const half* key = (const half*)(k + (size_t)row * key_row_bytes) + kv_head * Width;
    float partial = 0;
    // Match the original block-wide two-stage sum with one warp per key.
    #pragma unroll
    for (unsigned group = 0; group < Width / 32; ++group) {
        const unsigned i = group * 32 + lane;
        const float product = __fmul_rn(q[head * Width + i], __half2float(key[i]));
        const float sum = __shfl_sync(0xffffffffu, antfly_device_warp_reduce_sum_f32(product), 0);
        if (lane == group) partial = sum;
    }
    const float dot = antfly_device_warp_reduce_sum_f32(partial);
    // The baseline uses a device reciprocal square root of the runtime dimension.
    float scale;
    asm volatile("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"((float)head_dim));
    if (lane == 0) scores[(size_t)head * score_capacity + offset] = dot * scale;
}

extern "C" __global__ void antfly_paged_score_f16_hd256_warp_per_key(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_paged_score_f16_warp_per_key<256>(ANTFLY_GQA_SCORE_ARGS);
}
extern "C" __global__ void antfly_paged_score_f16_hd512_warp_per_key(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_paged_score_f16_warp_per_key<512>(ANTFLY_GQA_SCORE_ARGS);
}

template<unsigned Count, typename Element>
struct alignas(Count * sizeof(Element)) antfly_score_vector { Element data[Count]; };

// A lane owns a consecutive vector within a 32-column dot. Each warp covers
// all Width columns. The register and subwarp folds reproduce the two trees
// in antfly_paged_score_f16_warp_per_key, including each F32 rounding point.
template<unsigned Width, unsigned Heads, unsigned Vector>
__device__ __forceinline__ void antfly_score_f16_contiguous_vector(ANTFLY_GQA_SCORE_PARAMS) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    if (!kv_seq_len || query_position_offset < kv_position_offset) return;
    unsigned begin = 0, end = 0;
    ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
        kv_position_offset, sliding_window, begin, end)

    constexpr unsigned groups = Width / 32;
    constexpr unsigned lanes = 32 / groups;
    constexpr unsigned vectors = groups / Vector;
    const unsigned tiles = (score_capacity + 7) / 8;
    const unsigned head = blockIdx.x / tiles * Heads;
    const unsigned offset = blockIdx.x % tiles * 8 + threadIdx.x / 32;
    if (end > physical_token_capacity || offset >= end - begin || end - begin > score_capacity) return;

    const unsigned lane = threadIdx.x % 32;
    const unsigned base = lane / lanes * 32 + lane % lanes * Vector;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const half* key = (const half*)(k + size_t(offset + begin) * key_row_bytes) + kv_head * Width;
    float products[Heads][vectors][Vector];
    #pragma unroll
    for (unsigned a = 0; a < vectors; ++a) {
        const unsigned col = base + a * lanes * Vector;
        auto keys = *reinterpret_cast<const antfly_score_vector<Vector, half>*>(key + col);
        #pragma unroll
        for (unsigned h = 0; h < Heads; ++h) {
            auto queries = *reinterpret_cast<const antfly_score_vector<Vector, float>*>(q + (head + h) * Width + col);
            #pragma unroll
            for (unsigned v = 0; v < Vector; ++v)
                products[h][a][v] = __fmul_rn(queries.data[v], __half2float(keys.data[v]));
        }
    }
    #pragma unroll
    for (unsigned h = 0; h < Heads; ++h) {
        #pragma unroll
        for (unsigned step = vectors / 2; step; step /= 2) {
            #pragma unroll
            for (unsigned a = 0; a < step; ++a) {
                #pragma unroll
                for (unsigned v = 0; v < Vector; ++v)
                    products[h][a][v] = __fadd_rn(products[h][a][v], products[h][a + step][v]);
            }
        }
        #pragma unroll
        for (unsigned step = lanes / 2; step; step /= 2) {
            #pragma unroll
            for (unsigned v = 0; v < Vector; ++v) {
                float peer = __shfl_down_sync(0xffffffffu, products[h][0][v], step, lanes);
                products[h][0][v] = __fadd_rn(products[h][0][v], peer);
            }
        }
        #pragma unroll
        for (unsigned step = Vector / 2; step; step /= 2) {
            #pragma unroll
            for (unsigned v = 0; v < step; ++v)
                products[h][0][v] = __fadd_rn(products[h][0][v], products[h][0][v + step]);
        }
        float dot = products[h][0][0];
        #pragma unroll
        for (unsigned step = 16; step >= lanes; step /= 2)
            dot = __fadd_rn(dot, __shfl_down_sync(0xffffffffu, dot, step));
        float scale;
        asm volatile("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"((float)head_dim));
        if (!lane) scores[(head + h) * score_capacity + offset] = __fmul_rn(dot, scale);
    }
}

extern "C" __global__ void antfly_contiguous_score_f16_hd256_vec2(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_score_f16_contiguous_vector<256, 1, 2>(ANTFLY_GQA_SCORE_ARGS);
}
extern "C" __global__ void antfly_contiguous_score_f16_hd512_pair_vec8(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_score_f16_contiguous_vector<512, 2, 8>(ANTFLY_GQA_SCORE_ARGS);
}
#endif

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
extern "C" __global__ void antfly_paged_value_f16_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    const unsigned columns = blockDim.x;
    const unsigned tiles = head_dim / columns;
    const unsigned head = blockIdx.x / tiles;
    const unsigned column = blockIdx.x % tiles * columns + threadIdx.x;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const unsigned lane = threadIdx.x % 32;
    unsigned begin = 0, end = 0;
    if (kv_seq_len && query_position_offset >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
            kv_position_offset, sliding_window, begin, end)
    }
    if (end - begin > score_capacity) return;

    // Each warp owns 32 output columns. Compute coefficients for 32 keys in
    // parallel, then apply them in key order to preserve the online F32 sum.
    const float floor = -3.402823466e38f;
    float maximum = floor, denominator = 0, sum = 0;
    for (unsigned base = begin; base < end; base += 32) {
        const unsigned key = base + lane;
        const unsigned physical = key < end ? antfly_tq_physical_token(key,
            block_table, block_count, page_size_tokens, physical_token_capacity) : 0xffffffffu;
        const bool valid = physical != 0xffffffffu;
        const float score = valid ? scores[(size_t)head * score_capacity + key - begin] : floor;
        const float peak = antfly_gqa_warp_prefix_max(fmaxf(maximum, score));
        const float previous = __shfl_up_sync(0xffffffffu, peak, 1);
        const float alpha = valid ? expf((lane ? previous : maximum) - peak) : 1.0f;
        const float beta = valid ? expf(score - peak) : 0.0f;
        maximum = __shfl_sync(0xffffffffu, peak, 31);
        const unsigned count = min(32u, end - base);
        for (unsigned group = 0; group < count; group += 8) {
            float values[8], alphas[8], betas[8];
            #pragma unroll
            for (unsigned j = 0; j < 8; ++j) {
                const unsigned source = group + j;
                const unsigned row = __shfl_sync(0xffffffffu, physical, source);
                alphas[j] = __shfl_sync(0xffffffffu, alpha, source);
                betas[j] = __shfl_sync(0xffffffffu, beta, source);
                values[j] = row == 0xffffffffu ? 0.0f :
                    __half2float(((const half*)(v + (size_t)row * value_row_bytes))[kv_head * head_dim + column]);
            }
            #pragma unroll
            for (unsigned j = 0; j < 8; ++j) {
                if (group + j < count) {
                    sum = __fmaf_rn(betas[j], values[j], __fmul_rn(sum, alphas[j]));
                    denominator = __fmaf_rn(denominator, alphas[j], betas[j]);
                }
            }
        }
    }
    dst[head * head_dim + column] = denominator > 0 ? sum / denominator : 0;
}

// Both schedules prefetch 32 chronological F16 rows and preserve the same F32
// recurrence. The two-column schedule converts each pair at prefetch
// time. The four-column schedule retains the packed eight-byte load until use.
template<bool Rescale>
__device__ __forceinline__ void antfly_accumulate_value_pair(float2 value, float beta, float alpha, float* sum) {
    sum[0] = __fmaf_rn(beta, value.x, Rescale ? __fmul_rn(sum[0], alpha) : sum[0]);
    sum[1] = __fmaf_rn(beta, value.y, Rescale ? __fmul_rn(sum[1], alpha) : sum[1]);
}

template<unsigned Columns> struct antfly_contiguous_value_load;

template<> struct antfly_contiguous_value_load<2> {
    using Type = float2;
    __device__ static __forceinline__ Type read(const half* value, bool valid) {
        return valid ? __half22float2(*reinterpret_cast<const half2*>(value)) : make_float2(0, 0);
    }
    template<bool Rescale>
    __device__ static __forceinline__ void accumulate(Type value, float beta, float alpha, float* sum) {
        antfly_accumulate_value_pair<Rescale>(value, beta, alpha, sum);
    }
};

template<> struct antfly_contiguous_value_load<4> {
    struct alignas(8) Type { half2 low, high; };
    __device__ static __forceinline__ Type read(const half* value, bool valid) {
        return valid ? *reinterpret_cast<const Type*>(value) : Type{};
    }
    template<bool Rescale>
    __device__ static __forceinline__ void accumulate(Type value, float beta, float alpha, float* sum) {
        antfly_accumulate_value_pair<Rescale>(__half22float2(value.low), beta, alpha, sum);
        antfly_accumulate_value_pair<Rescale>(__half22float2(value.high), beta, alpha, sum + 2);
    }
};

// Full 32-key tiles can issue every value load unconditionally. The final
// partial tile masks each load and accumulation. Both apply keys in order.
template<unsigned Columns, bool Full>
__device__ __forceinline__ void antfly_value_contiguous_tile(
    unsigned begin, unsigned base, unsigned count, unsigned lane, const float* head_scores,
    const unsigned char* v, unsigned value_row_bytes, unsigned head_offset,
    float& maximum, float& denominator, float (&sum)[Columns]) {
    constexpr float floor = -3.402823466e+38f;
    const bool valid = Full || lane < count;
    const float score = valid ? head_scores[base + lane - begin] : floor;
    const bool raised = __any_sync(0xffffffffu, score > maximum);
    if (!raised && isfinite(maximum)) {
        const float beta = valid ? expf(score - maximum) : 0.0f;
        typename antfly_contiguous_value_load<Columns>::Type values[32];
        float betas[32];
        #pragma unroll
        for (unsigned j = 0; j < 32; ++j) {
            betas[j] = __shfl_sync(0xffffffffu, beta, j);
            const half* value = reinterpret_cast<const half*>(v + size_t(base + j) * value_row_bytes) + head_offset;
            values[j] = antfly_contiguous_value_load<Columns>::read(value, Full || j < count);
        }
        #pragma unroll
        for (unsigned j = 0; j < 32; ++j) {
            if (Full || j < count) {
                antfly_contiguous_value_load<Columns>::template accumulate<false>(values[j], betas[j], 1.0f, sum);
                denominator = __fadd_rn(denominator, betas[j]);
            }
        }
    } else {
        const float peak = antfly_gqa_warp_prefix_max(fmaxf(maximum, score));
        const float previous = __shfl_up_sync(0xffffffffu, peak, 1);
        const float alpha = valid ? expf((lane ? previous : maximum) - peak) : 1.0f;
        const float beta = valid ? expf(score - peak) : 0.0f;
        maximum = __shfl_sync(0xffffffffu, peak, 31);
        typename antfly_contiguous_value_load<Columns>::Type values[32];
        float alphas[32], betas[32];
        #pragma unroll
        for (unsigned j = 0; j < 32; ++j) {
            alphas[j] = __shfl_sync(0xffffffffu, alpha, j);
            betas[j] = __shfl_sync(0xffffffffu, beta, j);
            const half* value = reinterpret_cast<const half*>(v + size_t(base + j) * value_row_bytes) + head_offset;
            values[j] = antfly_contiguous_value_load<Columns>::read(value, Full || j < count);
        }
        #pragma unroll
        for (unsigned j = 0; j < 32; ++j) {
            if (Full || j < count) {
                antfly_contiguous_value_load<Columns>::template accumulate<true>(values[j], betas[j], alphas[j], sum);
                denominator = __fmaf_rn(denominator, alphas[j], betas[j]);
            }
        }
    }
}

template<unsigned Columns, bool SeparateFullTiles = false>
__device__ __forceinline__ void antfly_value_contiguous_prefetch32_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    const unsigned columns = Columns * blockDim.x;
    if (head_dim % columns || block_count != 0 || (value_row_bytes & 7u) != 0) return;
    const unsigned tiles = head_dim / columns;
    const unsigned head = blockIdx.x / tiles;
    const unsigned column = blockIdx.x % tiles * columns + Columns * threadIdx.x;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const unsigned lane = threadIdx.x % 32;
    unsigned begin = 0, end = 0;
    if (kv_seq_len && query_position_offset >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
            kv_position_offset, sliding_window, begin, end)
    }
    if (end - begin > score_capacity || end > physical_token_capacity) return;

    constexpr float floor = -3.402823466e+38f;
    float maximum = floor, denominator = 0;
    float sum[Columns] = {};
    const unsigned head_offset = kv_head * head_dim + column;
    const float* head_scores = scores + size_t(head) * score_capacity;
    unsigned base = begin;
    if constexpr (SeparateFullTiles) {
        for (; end - base >= 32; base += 32)
            antfly_value_contiguous_tile<Columns, true>(begin, base, 32, lane, head_scores, v,
                value_row_bytes, head_offset, maximum, denominator, sum);
    }
    for (; base < end; base += 32)
        antfly_value_contiguous_tile<Columns, false>(begin, base, min(32u, end - base), lane,
            head_scores, v, value_row_bytes, head_offset, maximum, denominator, sum);
    #pragma unroll
    for (unsigned i = 0; i < Columns; ++i)
        dst[head * head_dim + column + i] = denominator > 0 ? sum[i] / denominator : 0;
}

extern "C" __global__ void antfly_value_contiguous_f16_pair2_prefetch32_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_value_contiguous_prefetch32_warp_prefix<2>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}

extern "C" __global__ void antfly_value_contiguous_f16_cols4_prefetch32_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_value_contiguous_prefetch32_warp_prefix<4>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}
extern "C" __global__ void antfly_value_contiguous_f16_cols4_full_tiles_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_value_contiguous_prefetch32_warp_prefix<4, true>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}

// Split-K value consumer for key ranges beyond the fixed contiguous buffer
// sizes antfly_value_contiguous_prefetch32_warp_prefix was qualified for
// (long-context decode, where that one warp walking every key serially left
// most SMs idle). A chronological 1/antfly_value_splitk_shares share of the
// visible window is one thread block instead of the whole window being one
// warp, so GB10 can run many shares concurrently. Each partial block
// publishes its local online (max, denominator, weighted sum) triple over
// scores already written by the paged score kernels above; a second kernel
// folds the fixed share count in chronological order with the same
// alpha/beta rescale the serial and cols4 consumers use. Splitting changes
// F32 summation order, so results can differ from the serial path in low
// bits; qualify a new share count against the numerical test next to this
// kernel before changing it. Both kernels keep the cols4 consumer's
// contiguous (unpaged) V requirement.
constexpr unsigned antfly_value_splitk_shares = 8;

template<unsigned Columns>
__device__ __forceinline__ void antfly_value_contiguous_splitk_partial(
    float* partial_sum,
    float* partial_max,
    float* partial_denom,
    const float* scores,
    const unsigned char* v,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int kv_seq_len,
    unsigned int total_sequence_len,
    unsigned int value_row_bytes,
    unsigned int block_count,
    unsigned int physical_token_capacity,
    unsigned int score_capacity,
    const unsigned int* decode_scalars) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    const unsigned columns = Columns * blockDim.x;
    if (blockDim.x != 32 || head_dim % columns || block_count != 0 || (value_row_bytes & 7u) != 0) return;
    const unsigned tiles = head_dim / columns;
    const unsigned head = blockIdx.x / tiles;
    const unsigned tile = blockIdx.x % tiles;
    const unsigned column = tile * columns + Columns * threadIdx.x;
    const unsigned split = blockIdx.y;
    if (head >= num_heads || split >= antfly_value_splitk_shares) return;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const unsigned lane = threadIdx.x % 32;
    unsigned begin = 0, end = 0;
    if (kv_seq_len && query_position_offset >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
            kv_position_offset, sliding_window, begin, end)
    }
    if (end < begin) begin = end;
    if (end - begin > score_capacity || end > physical_token_capacity) return;

    const unsigned count_total = end - begin;
    const unsigned sub_begin = begin + (unsigned)(
        (unsigned long long)count_total * split / antfly_value_splitk_shares);
    const unsigned sub_end = begin + (unsigned)(
        (unsigned long long)count_total * (split + 1u) / antfly_value_splitk_shares);

    constexpr float floor = -3.402823466e+38f;
    float maximum = floor, denominator = 0;
    float sum[Columns] = {};
    const unsigned head_offset = kv_head * head_dim + column;
    const float* head_scores = scores + size_t(head) * score_capacity;
    for (unsigned base = sub_begin; base < sub_end; base += 32)
        antfly_value_contiguous_tile<Columns, false>(begin, base, min(32u, sub_end - base), lane,
            head_scores, v, value_row_bytes, head_offset, maximum, denominator, sum);

    const size_t slot = (size_t)split * num_heads * tiles + (size_t)head * tiles + tile;
    partial_max[slot] = maximum;
    partial_denom[slot] = denominator;
    const size_t sum_base = ((size_t)split * num_heads + head) * head_dim + column;
    #pragma unroll
    for (unsigned i = 0; i < Columns; ++i) partial_sum[sum_base + i] = sum[i];
    (void)total_sequence_len;
}

// Folds the antfly_value_splitk_shares partials written above in split
// (chronological) order, using the same online-softmax combine the serial
// and cols4 consumers compute inline: for two partial triples (m1, d1, s1)
// and (m2, d2, s2), new_max = max(m1, m2); d = d1 * exp(m1 - new_max) +
// d2 * exp(m2 - new_max); s = s1 * exp(m1 - new_max) + s2 * exp(m2 - new_max).
template<unsigned Columns>
__device__ __forceinline__ void antfly_value_contiguous_splitk_combine(
    float* dst,
    const float* partial_sum,
    const float* partial_max,
    const float* partial_denom,
    unsigned int num_heads,
    unsigned int head_dim) {
    const unsigned columns = Columns * blockDim.x;
    if (blockDim.x != 32 || head_dim % columns) return;
    const unsigned tiles = head_dim / columns;
    const unsigned head = blockIdx.x / tiles;
    const unsigned tile = blockIdx.x % tiles;
    const unsigned column = tile * columns + Columns * threadIdx.x;
    if (head >= num_heads) return;

    constexpr float floor = -3.402823466e+38f;
    float maximum = floor, denominator = 0;
    float sum[Columns] = {};
    #pragma unroll
    for (unsigned split = 0; split < antfly_value_splitk_shares; ++split) {
        const size_t slot = (size_t)split * num_heads * tiles + (size_t)head * tiles + tile;
        const float split_max = partial_max[slot];
        const float split_denom = partial_denom[slot];
        if (split_denom > 0.0f) {
            const float next_max = fmaxf(maximum, split_max);
            const float alpha = denominator > 0.0f ? expf(maximum - next_max) : 0.0f;
            const float beta = expf(split_max - next_max);
            denominator = __fmaf_rn(denominator, alpha, split_denom * beta);
            const size_t sum_base = ((size_t)split * num_heads + head) * head_dim + column;
            #pragma unroll
            for (unsigned i = 0; i < Columns; ++i)
                sum[i] = __fmaf_rn(sum[i], alpha, beta * partial_sum[sum_base + i]);
            maximum = next_max;
        }
    }
    #pragma unroll
    for (unsigned i = 0; i < Columns; ++i)
        dst[head * head_dim + column + i] = denominator > 0.0f ? sum[i] / denominator : 0.0f;
}

extern "C" __global__ void antfly_value_contiguous_f16_cols4_splitk_partial(
    float* partial_sum, float* partial_max, float* partial_denom,
    const float* scores, const unsigned char* v,
    unsigned int num_heads, unsigned int num_kv_heads, unsigned int head_dim,
    unsigned int query_position_offset, unsigned int kv_position_offset, unsigned int sliding_window,
    unsigned int kv_seq_len, unsigned int total_sequence_len, unsigned int value_row_bytes,
    unsigned int block_count, unsigned int physical_token_capacity, unsigned int score_capacity,
    const unsigned int* decode_scalars) {
    antfly_value_contiguous_splitk_partial<4>(partial_sum, partial_max, partial_denom, scores, v,
        num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window,
        kv_seq_len, total_sequence_len, value_row_bytes, block_count, physical_token_capacity,
        score_capacity, decode_scalars);
}

extern "C" __global__ void antfly_value_contiguous_f16_cols4_splitk_combine(
    float* dst, const float* partial_sum, const float* partial_max, const float* partial_denom,
    unsigned int num_heads, unsigned int head_dim) {
    antfly_value_contiguous_splitk_combine<4>(dst, partial_sum, partial_max, partial_denom, num_heads, head_dim);
}
#endif
// The long-prefix SM121 schedule shares the paged score and serial value
// programs above. Keep shorter contexts on their original shared-memory size.
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
extern "C" __global__ void antfly_paged_score_hd512_cap5120(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_gqa_score_prework<512u, 512u, 16u, 32u, 128u, 5120u>(ANTFLY_GQA_SCORE_ARGS);
}
extern "C" __global__ void antfly_paged_value_serial_hd512_cap5120(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_gqa_score_consumer<512u, 512u, 16u, 32u, 5120u, false>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}
#endif

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// antfly-splitk:begin common
#include <cuda_fp16.h>
#ifndef __CUDACC_RTC__
#include <stddef.h>
#endif
#ifndef ANTFLY_SPLITK_COMMON_DEFINED
#define ANTFLY_SPLITK_COMMON_DEFINED
namespace antfly_splitk_common {

constexpr float kFiniteMax = 0x1.fffffep127f;
constexpr unsigned kHeads = 8u;
constexpr unsigned kKvHeads = 1u;
constexpr unsigned kSplits = 64u;
constexpr unsigned kThreads = 128u;
constexpr unsigned kPageTokens = 16u;
constexpr unsigned kF16Format = 2u;
constexpr unsigned kInvalidToken = 0xffffffffu;

__device__ __forceinline__ float warp_reduce_sum_f32(float value) {
    value += __shfl_down_sync(0xffffffffu, value, 16);
    value += __shfl_down_sync(0xffffffffu, value, 8);
    value += __shfl_down_sync(0xffffffffu, value, 4);
    value += __shfl_down_sync(0xffffffffu, value, 2);
    value += __shfl_down_sync(0xffffffffu, value, 1);
    return value;
}

__device__ __forceinline__ float block_reduce_sum_f32(
    float value,
    float* warp_sums
) {
    const unsigned lane = threadIdx.x & 31u;
    const unsigned warp = threadIdx.x >> 5u;
    value = warp_reduce_sum_f32(value);
    if (lane == 0u) warp_sums[warp] = value;
    __syncthreads();
    value = (warp == 0u && lane < kThreads / 32u)
        ? warp_sums[lane]
        : 0.0f;
    if (warp == 0u) value = warp_reduce_sum_f32(value);
    return value;
}

__device__ __forceinline__ unsigned physical_token(
    unsigned logical_token,
    const unsigned* block_table,
    unsigned block_count,
    unsigned physical_token_capacity
) {
    if (block_table == nullptr) {
        return logical_token < physical_token_capacity
            ? logical_token
            : kInvalidToken;
    }
    const unsigned block_index = logical_token / kPageTokens;
    if (block_index >= block_count) return kInvalidToken;
    const unsigned token_offset = logical_token - block_index * kPageTokens;
    const unsigned long long physical =
        (unsigned long long)block_table[block_index] * kPageTokens +
        token_offset;
    if (physical >= (unsigned long long)physical_token_capacity) {
        return kInvalidToken;
    }
    return (unsigned)physical;
}

__device__ __forceinline__ float f16_value(
    const unsigned char* row,
    unsigned index
) {
    return __half2float(reinterpret_cast<const __half*>(row)[index]);
}


template<unsigned kHeadDim, unsigned kSlidingWindow, unsigned kMaxVisibleTokens>
__device__ __forceinline__ void splitk_online_body(
    float* dst,
    unsigned* completion_counters,
    // Volatile is part of the cross-CTA publication contract: after each
    // producer's __threadfence and atomic counter increment, the last CTA must
    // reload globally visible partials rather than satisfy reads from stale L1.
    volatile float* partial_values,
    volatile float* partial_max,
    volatile float* partial_denom,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned* block_table,
    unsigned batch,
    unsigned q_seq_len,
    unsigned kv_seq_len,
    unsigned num_heads,
    unsigned num_kv_heads,
    unsigned head_dim,
    unsigned query_position_offset,
    unsigned kv_position_offset,
    unsigned sliding_window,
    unsigned total_sequence_len,
    unsigned key_row_bytes,
    unsigned base_key_row_bytes,
    unsigned value_row_bytes,
    unsigned block_count,
    unsigned page_size_tokens,
    unsigned key_format,
    unsigned value_format,
    unsigned physical_token_capacity,
    unsigned score_capacity,
    const unsigned* decode_scalars
) {
    constexpr unsigned kMaxItems = kHeadDim / kThreads;
    if (decode_scalars != nullptr) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    constexpr unsigned kRowBytes = kHeadDim * sizeof(__half);
    if (dst == nullptr || completion_counters == nullptr ||
        partial_values == nullptr || partial_max == nullptr ||
        partial_denom == nullptr || q == nullptr || k == nullptr ||
        v == nullptr || batch != 1u ||
        q_seq_len != 1u || num_heads != kHeads ||
        num_kv_heads != kKvHeads || head_dim != kHeadDim ||
        blockDim.x != kThreads || sliding_window != kSlidingWindow ||
        key_row_bytes != kRowBytes || base_key_row_bytes != kRowBytes ||
        value_row_bytes != kRowBytes ||
        ((block_table == nullptr) != (block_count == 0u)) ||
        page_size_tokens != kPageTokens || key_format != kF16Format ||
        value_format != kF16Format || physical_token_capacity == 0u ||
        physical_token_capacity % kPageTokens != 0u ||
        score_capacity != kMaxVisibleTokens) {
        return;
    }

    const unsigned block = blockIdx.x;
    const unsigned head = block / kSplits;
    const unsigned split = block - head * kSplits;
    if (head >= kHeads) return;

    unsigned key_start = 0u;
    unsigned key_end = 0u;
    if (kv_seq_len != 0u && query_position_offset >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len, kv_position_offset, kSlidingWindow, key_start, key_end)
    }
    const unsigned visible_count = key_end - key_start;
    // Host admission rejects dynamic replay scalars outside the qualified
    // range before graph launch. Still let every CTA publish an empty partial
    // if an invariant is ever violated: the last-CTA protocol then writes a
    // deterministic zero row and re-arms the counter instead of leaving stale
    // output or a partially advanced completion counter.
    const bool scalar_contract_valid =
        kv_seq_len != 0u && kv_seq_len <= 4096u &&
        total_sequence_len != 0u &&
        total_sequence_len <= 4096u &&
        query_position_offset != 0xffffffffu &&
        query_position_offset + 1u == total_sequence_len &&
        kv_position_offset <= total_sequence_len &&
        kv_seq_len == total_sequence_len - kv_position_offset &&
        (block_table != nullptr || kv_seq_len <= physical_token_capacity) &&
        (block_table == nullptr ||
            block_count >= (kv_seq_len + kPageTokens - 1u) / kPageTokens);
    const bool visible_valid = scalar_contract_valid &&
        visible_count != 0u && visible_count <= kMaxVisibleTokens;
    const unsigned split_begin = visible_valid
        ? key_start +
            (unsigned)(((unsigned long long)visible_count * split) / kSplits)
        : 0u;
    const unsigned split_end = visible_valid
        ? key_start +
            (unsigned)(((unsigned long long)visible_count * (split + 1u)) / kSplits)
        : 0u;
    const unsigned tid = threadIdx.x;

    float q_items[kMaxItems];
    float acc[kMaxItems];
#pragma unroll
    for (unsigned item = 0u; item < kMaxItems; ++item) {
        const unsigned dimension = tid + item * kThreads;
        q_items[item] = q[head * kHeadDim + dimension];
        acc[item] = 0.0f;
    }

    __shared__ float warp_sums[kThreads / 32u];
    __shared__ float running_max;
    __shared__ float running_denom;
    __shared__ float alpha;
    __shared__ float beta;
    __shared__ float scale_input;
    if (tid == 0u) {
        running_max = -kFiniteMax;
        running_denom = 0.0f;
        scale_input = (float)kHeadDim;
    }
    __syncthreads();
    float scale;
    asm volatile("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"(scale_input));

    for (unsigned logical_token = split_begin;
         logical_token < split_end;
         ++logical_token) {
        const unsigned token = physical_token(
            logical_token, block_table, block_count, physical_token_capacity);
        const bool valid = token != kInvalidToken;
        const unsigned char* k_row = valid
            ? k + (size_t)token * key_row_bytes
            : k;
        float dot_item = 0.0f;
#pragma unroll
        for (unsigned item = 0u; item < kMaxItems; ++item) {
            const unsigned dimension = tid + item * kThreads;
            if (valid) {
                dot_item += q_items[item] * f16_value(k_row, dimension);
            }
        }
        const float dot = block_reduce_sum_f32(dot_item, warp_sums);
        if (tid == 0u) {
            if (valid) {
                const float score = dot * scale;
                const float next_max = fmaxf(running_max, score);
                alpha = running_denom > 0.0f
                    ? expf(running_max - next_max)
                    : 0.0f;
                beta = expf(score - next_max);
                running_denom = running_denom * alpha + beta;
                running_max = next_max;
            } else {
                alpha = 1.0f;
                beta = 0.0f;
            }
        }
        __syncthreads();
        const unsigned char* v_row = valid
            ? v + (size_t)token * value_row_bytes
            : v;
#pragma unroll
        for (unsigned item = 0u; item < kMaxItems; ++item) {
            const unsigned dimension = tid + item * kThreads;
            const float value = valid ? f16_value(v_row, dimension) : 0.0f;
            acc[item] = acc[item] * alpha + beta * value;
        }
    }

    const size_t partial = (size_t)head * kSplits + split;
#pragma unroll
    for (unsigned item = 0u; item < kMaxItems; ++item) {
        const unsigned dimension = tid + item * kThreads;
        partial_values[partial * kHeadDim + dimension] = acc[item];
    }
    if (tid == 0u) {
        partial_max[partial] = running_max;
        partial_denom[partial] = running_denom;
    }
    __threadfence();
    __syncthreads();

    __shared__ unsigned is_last_split;
    if (tid == 0u) {
        is_last_split = atomicAdd(&completion_counters[head], 1u) == kSplits - 1u;
    }
    __syncthreads();
    if (!is_last_split) return;

    __shared__ float merge_alpha[kSplits];
    __shared__ float merge_beta[kSplits];
    __shared__ float final_denom;
    if (tid == 0u) {
        float merge_max = -kFiniteMax;
        float merge_denom = 0.0f;
        for (unsigned merge_split = 0u;
             merge_split < kSplits;
             ++merge_split) {
            const size_t merge_partial = (size_t)head * kSplits + merge_split;
            const float split_denom = partial_denom[merge_partial];
            if (split_denom > 0.0f) {
                const float split_max = partial_max[merge_partial];
                const float next_max = fmaxf(merge_max, split_max);
                const float merge_a = merge_denom > 0.0f
                    ? expf(merge_max - next_max)
                    : 0.0f;
                const float merge_b = expf(split_max - next_max);
                merge_alpha[merge_split] = merge_a;
                merge_beta[merge_split] = merge_b;
                merge_denom = merge_denom * merge_a + split_denom * merge_b;
                merge_max = next_max;
            } else {
                merge_alpha[merge_split] = 1.0f;
                merge_beta[merge_split] = 0.0f;
            }
        }
        final_denom = merge_denom;
    }
    __syncthreads();

    float merge_acc[kMaxItems];
#pragma unroll
    for (unsigned item = 0u; item < kMaxItems; ++item) merge_acc[item] = 0.0f;
    for (unsigned merge_split = 0u;
         merge_split < kSplits;
         ++merge_split) {
        const size_t merge_partial = (size_t)head * kSplits + merge_split;
#pragma unroll
        for (unsigned item = 0u; item < kMaxItems; ++item) {
            const unsigned dimension = tid + item * kThreads;
            merge_acc[item] = merge_acc[item] * merge_alpha[merge_split] +
                merge_beta[merge_split] *
                    partial_values[merge_partial * kHeadDim + dimension];
        }
    }
#pragma unroll
    for (unsigned item = 0u; item < kMaxItems; ++item) {
        const unsigned dimension = tid + item * kThreads;
        dst[head * kHeadDim + dimension] = final_denom > 0.0f
            ? merge_acc[item] / final_denom
            : 0.0f;
    }
    if (tid == 0u) atomicExch(&completion_counters[head], 0u);
    asm volatile("" : : "r"(total_sequence_len));
}

} // namespace antfly_splitk_common
#endif
// antfly-splitk:end common
// kernel_id=antfly_gqa_attention_decode_splitk_online_sm89_hd256_swa512_f16_f32_v1 plan_id=cuda/attention/decode_1x/splitk-online/sm89/hd256/gqa8/split64/t128/page16/swa512/f32q-f16kv-f32o
#define ANTFLY_SPLITK_ONLINE_NAMESPACE antfly_splitk_online_decode_sm89_hd256_swa512_f16_f32_v1
#define ANTFLY_SPLITK_ONLINE_KERNEL antfly_gqa_attention_decode_splitk_online_sm89_hd256_swa512_f16_f32_v1
#define ANTFLY_SPLITK_ONLINE_HEAD_DIM 256
#define ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW 512
#define ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS 512
// Copyright 2026 Antfly, Inc.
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


// Runtime source supplies these phases before embedding the template.
// Typed, default-off SM89 q=1 paged-GQA split-K online-softmax template.
//
// One CTA owns one (query head, chronological KV split). It publishes a stable
// online-softmax partial into a persistent, route-exclusive workspace. The
// last arriving CTA for each head observes all partials after `__threadfence`,
// merges them in fixed chronological split order, writes F32 output, and
// re-arms the head-local completion counter. The same stream-ordering contract
// works for ordinary launches and CUDA graph replay without host-side memset.

#include <cuda_fp16.h>
#ifndef __CUDACC_RTC__
#include <stddef.h>
#endif

#ifndef ANTFLY_SPLITK_ONLINE_NAMESPACE
#error "ANTFLY_SPLITK_ONLINE_NAMESPACE must name a unique renderer-owned namespace"
#endif
#ifndef ANTFLY_SPLITK_ONLINE_KERNEL
#error "ANTFLY_SPLITK_ONLINE_KERNEL must name the exported production entry point"
#endif
#ifndef ANTFLY_SPLITK_ONLINE_HEAD_DIM
#error "ANTFLY_SPLITK_ONLINE_HEAD_DIM must be 256 or 512"
#endif
#ifndef ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW
#error "ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW must be 512 for HD256 or 0 for HD512"
#endif
#ifndef ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS
#error "ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS must match the qualified policy"
#endif


namespace ANTFLY_SPLITK_ONLINE_NAMESPACE {
using namespace antfly_splitk_common;
constexpr unsigned kHeadDim = ANTFLY_SPLITK_ONLINE_HEAD_DIM;
constexpr unsigned kSlidingWindow = ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW;
constexpr unsigned kMaxVisibleTokens = ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS;
constexpr unsigned kMaxItems = kHeadDim / kThreads;
}

extern "C" __global__ void ANTFLY_SPLITK_ONLINE_KERNEL(
    float* dst,
    unsigned* completion_counters,
    // Volatile is part of the cross-CTA publication contract: after each
    // producer's __threadfence and atomic counter increment, the last CTA must
    // reload globally visible partials rather than satisfy reads from stale L1.
    volatile float* partial_values,
    volatile float* partial_max,
    volatile float* partial_denom,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned* block_table,
    unsigned batch,
    unsigned q_seq_len,
    unsigned kv_seq_len,
    unsigned num_heads,
    unsigned num_kv_heads,
    unsigned head_dim,
    unsigned query_position_offset,
    unsigned kv_position_offset,
    unsigned sliding_window,
    unsigned total_sequence_len,
    unsigned key_row_bytes,
    unsigned base_key_row_bytes,
    unsigned value_row_bytes,
    unsigned block_count,
    unsigned page_size_tokens,
    unsigned key_format,
    unsigned value_format,
    unsigned physical_token_capacity,
    unsigned score_capacity,
    const unsigned* decode_scalars
) {
    antfly_splitk_common::splitk_online_body<
        ANTFLY_SPLITK_ONLINE_HEAD_DIM,
        ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW,
        ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS>(
        dst, completion_counters, partial_values, partial_max,
        partial_denom, q, k, v,
        block_table, batch, q_seq_len, kv_seq_len,
        num_heads, num_kv_heads, head_dim, query_position_offset,
        kv_position_offset, sliding_window, total_sequence_len, key_row_bytes,
        base_key_row_bytes, value_row_bytes, block_count, page_size_tokens,
        key_format, value_format, physical_token_capacity, score_capacity,
        decode_scalars);
}
#undef ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS
#undef ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW
#undef ANTFLY_SPLITK_ONLINE_HEAD_DIM
#undef ANTFLY_SPLITK_ONLINE_KERNEL
#undef ANTFLY_SPLITK_ONLINE_NAMESPACE

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_decode_splitk_online_sm89_hd512_global_f16_f32_v1 plan_id=cuda/attention/decode_1x/splitk-online/sm89/hd512/gqa8/split64/t128/page16/swa0/f32q-f16kv-f32o
#define ANTFLY_SPLITK_ONLINE_NAMESPACE antfly_splitk_online_decode_sm89_hd512_global_f16_f32_v1
#define ANTFLY_SPLITK_ONLINE_KERNEL antfly_gqa_attention_decode_splitk_online_sm89_hd512_global_f16_f32_v1
#define ANTFLY_SPLITK_ONLINE_HEAD_DIM 512
#define ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW 0
#define ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS 4096
// Copyright 2026 Antfly, Inc.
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


// Runtime source supplies these phases before embedding the template.
// Typed, default-off SM89 q=1 paged-GQA split-K online-softmax template.
//
// One CTA owns one (query head, chronological KV split). It publishes a stable
// online-softmax partial into a persistent, route-exclusive workspace. The
// last arriving CTA for each head observes all partials after `__threadfence`,
// merges them in fixed chronological split order, writes F32 output, and
// re-arms the head-local completion counter. The same stream-ordering contract
// works for ordinary launches and CUDA graph replay without host-side memset.

#include <cuda_fp16.h>
#ifndef __CUDACC_RTC__
#include <stddef.h>
#endif

#ifndef ANTFLY_SPLITK_ONLINE_NAMESPACE
#error "ANTFLY_SPLITK_ONLINE_NAMESPACE must name a unique renderer-owned namespace"
#endif
#ifndef ANTFLY_SPLITK_ONLINE_KERNEL
#error "ANTFLY_SPLITK_ONLINE_KERNEL must name the exported production entry point"
#endif
#ifndef ANTFLY_SPLITK_ONLINE_HEAD_DIM
#error "ANTFLY_SPLITK_ONLINE_HEAD_DIM must be 256 or 512"
#endif
#ifndef ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW
#error "ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW must be 512 for HD256 or 0 for HD512"
#endif
#ifndef ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS
#error "ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS must match the qualified policy"
#endif


namespace ANTFLY_SPLITK_ONLINE_NAMESPACE {
using namespace antfly_splitk_common;
constexpr unsigned kHeadDim = ANTFLY_SPLITK_ONLINE_HEAD_DIM;
constexpr unsigned kSlidingWindow = ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW;
constexpr unsigned kMaxVisibleTokens = ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS;
constexpr unsigned kMaxItems = kHeadDim / kThreads;
}

extern "C" __global__ void ANTFLY_SPLITK_ONLINE_KERNEL(
    float* dst,
    unsigned* completion_counters,
    // Volatile is part of the cross-CTA publication contract: after each
    // producer's __threadfence and atomic counter increment, the last CTA must
    // reload globally visible partials rather than satisfy reads from stale L1.
    volatile float* partial_values,
    volatile float* partial_max,
    volatile float* partial_denom,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned* block_table,
    unsigned batch,
    unsigned q_seq_len,
    unsigned kv_seq_len,
    unsigned num_heads,
    unsigned num_kv_heads,
    unsigned head_dim,
    unsigned query_position_offset,
    unsigned kv_position_offset,
    unsigned sliding_window,
    unsigned total_sequence_len,
    unsigned key_row_bytes,
    unsigned base_key_row_bytes,
    unsigned value_row_bytes,
    unsigned block_count,
    unsigned page_size_tokens,
    unsigned key_format,
    unsigned value_format,
    unsigned physical_token_capacity,
    unsigned score_capacity,
    const unsigned* decode_scalars
) {
    antfly_splitk_common::splitk_online_body<
        ANTFLY_SPLITK_ONLINE_HEAD_DIM,
        ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW,
        ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS>(
        dst, completion_counters, partial_values, partial_max,
        partial_denom, q, k, v,
        block_table, batch, q_seq_len, kv_seq_len,
        num_heads, num_kv_heads, head_dim, query_position_offset,
        kv_position_offset, sliding_window, total_sequence_len, key_row_bytes,
        base_key_row_bytes, value_row_bytes, block_count, page_size_tokens,
        key_format, value_format, physical_token_capacity, score_capacity,
        decode_scalars);
}
#undef ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS
#undef ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW
#undef ANTFLY_SPLITK_ONLINE_HEAD_DIM
#undef ANTFLY_SPLITK_ONLINE_KERNEL
#undef ANTFLY_SPLITK_ONLINE_NAMESPACE

// Production generated attention route from graph/quant_kernel_compiler.zig.
// antfly-flash:begin common
#include <cuda_fp16.h>
#include <mma.h>
#ifndef __CUDACC_RTC__
#include <stdint.h>
#include <stddef.h>
#include <math.h>
#endif
#ifndef ANTFLY_FLASH_COMMON_DEFINED
#define ANTFLY_FLASH_COMMON_DEFINED
namespace antfly_flash_common {

using namespace nvcuda;

// One source owner, with compile-time geometry per instantiation. A bundle
// may contain both E2B and E4B; the first wrapper must not fix all later layouts.
template <unsigned KvHeads, unsigned Heads = 8u>
struct Geometry {
static constexpr unsigned kHeads = Heads;
static constexpr unsigned kKvHeads = KvHeads;
static_assert((Heads == 8u && (KvHeads == 1u || KvHeads == 2u)) || (Heads == 16u && (KvHeads == 8u || KvHeads == 2u)), "Invalid paged Flash geometry");
static constexpr unsigned kPageTokens = 16u;
static constexpr unsigned kQueryTile = kKvHeads != 1u ? 64u : 16u;
static constexpr unsigned kKeyTile = 16u;
static constexpr unsigned kThreads = 256u;
static constexpr unsigned kWarps = kThreads / 32u;
// The shared ABI retains the existing L4 envelope. Host dispatch further
// restricts the expanded SM12 image to the physically qualified GB10 target.
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200 && __CUDA_ARCH__ < 1300
static constexpr unsigned kMaxKvTokens = kHeads == 16u ? 262144u : kKvHeads != 1u ? 131072u : 4096u;
#else
static constexpr unsigned kMaxKvTokens = kHeads == 16u ? 4096u : kKvHeads != 1u ? 32768u : 4096u;
#endif
static constexpr unsigned kInvalidToken = 0xffffffffu;
static constexpr float kNegativeInfinity = -3.402823466e+38F;

enum PrototypeStatus : unsigned {
    kStatusOk = 0u,
    kStatusNullPointer = 1u,
    kStatusMisalignedPointer = 2u,
    kStatusLaunchGeometry = 3u,
    kStatusUnsupportedShape = 4u,
    kStatusUnsupportedPolicy = 5u,
    kStatusInvalidStride = 6u,
    kStatusPositionOverflow = 7u,
    kStatusInvalidPageContract = 8u,
    kStatusMappedPageOutOfBounds = 9u,
    kStatusAddressOverflow = 10u,
};

// Runtime compilation supplies pointer-sized builtins without host C headers.
#ifdef __CUDACC_RTC__
using PointerBits = unsigned long long;
#else
using PointerBits = uintptr_t;
#endif
static_assert(sizeof(PointerBits) == sizeof(void*), "pointer alignment integer width");

static __device__ __forceinline__ bool pointer_aligned(const void* ptr, PointerBits alignment) {
    return (reinterpret_cast<PointerBits>(ptr) & (alignment - 1u)) == 0u;
}

static __device__ __forceinline__ unsigned ceil_div_u32(unsigned value, unsigned divisor) {
    return value / divisor + (value % divisor != 0u ? 1u : 0u);
}

static __device__ __forceinline__ unsigned physical_token(
    unsigned logical_token,
    const unsigned* block_table,
    unsigned block_count,
    unsigned page_size_tokens,
    unsigned physical_token_capacity
) {
    unsigned long long physical = static_cast<unsigned long long>(logical_token);
    if (block_table != nullptr) {
        const unsigned logical_block = logical_token / page_size_tokens;
        if (logical_block >= block_count) return kInvalidToken;
        const unsigned token_offset = logical_token - logical_block * page_size_tokens;
        physical = static_cast<unsigned long long>(block_table[logical_block]) *
                static_cast<unsigned long long>(page_size_tokens) +
            static_cast<unsigned long long>(token_offset);
    }
    if (physical > static_cast<unsigned long long>(0xffffffffu) ||
        physical >= static_cast<unsigned long long>(physical_token_capacity)) {
        return kInvalidToken;
    }
    return static_cast<unsigned>(physical);
}

struct VisibleRange {
    unsigned begin;
    unsigned end;
};

static __device__ __forceinline__ VisibleRange visible_range(
    unsigned query_pos,
    unsigned kv_seq_len,
    unsigned kv_position_offset,
    unsigned sliding_window
) {
    VisibleRange result{0u, 0u};
    if (query_pos < kv_position_offset) return result;
    ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_pos, kv_seq_len, kv_position_offset, sliding_window, result.begin, result.end)
    return result;
}

template <int HeadDim, int SlidingWindow, bool Flash>
static __device__ bool validate_launch(
    float* dst,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned* block_table,
    unsigned batch,
    unsigned q_seq_len,
    unsigned kv_seq_len,
    unsigned num_heads,
    unsigned num_kv_heads,
    unsigned head_dim,
    unsigned query_position_offset,
    unsigned kv_position_offset,
    unsigned sliding_window,
    unsigned total_sequence_len,
    unsigned mask_len,
    unsigned bias_mode,
    unsigned key_row_bytes,
    unsigned base_key_row_bytes,
    unsigned value_row_bytes,
    unsigned block_count,
    unsigned page_size_tokens,
    unsigned format,
    unsigned value_format,
    unsigned physical_token_capacity,
    const unsigned* decode_scalars,
    unsigned* shared_error
) {
    if (threadIdx.x == 0u) {
        unsigned error = kStatusOk;
        if (dst == nullptr || q == nullptr || k == nullptr || v == nullptr) {
            error = kStatusNullPointer;
        } else if (!pointer_aligned(dst, alignof(float)) ||
            !pointer_aligned(q, alignof(float)) ||
            !pointer_aligned(k, alignof(half)) ||
            !pointer_aligned(v, alignof(half)) ||
            (block_table != nullptr && !pointer_aligned(block_table, alignof(unsigned)))) {
            error = kStatusMisalignedPointer;
        } else {
            const unsigned expected_grid_y = Flash
                ? ceil_div_u32(q_seq_len, kQueryTile)
                : q_seq_len;
            const unsigned expected_threads = Flash ? kThreads : static_cast<unsigned>(HeadDim);
            bool supported_heads = num_kv_heads == kKvHeads;
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200 && __CUDA_ARCH__ < 1300
            // On GB10 the 64-row schedule accepts either physical KV stride.
            if constexpr (Flash && kKvHeads == 2u && (kHeads == 8u || (kHeads == 16u && HeadDim == 512 && SlidingWindow == 0))) {
                supported_heads |= num_kv_heads == 1u;
            }
#endif
            if (blockDim.x != expected_threads || blockDim.y != 1u || blockDim.z != 1u ||
                gridDim.x != kHeads || gridDim.y != expected_grid_y || gridDim.z != 1u) {
                error = kStatusLaunchGeometry;
            } else if (batch != 1u || num_heads != kHeads || !supported_heads ||
                head_dim != static_cast<unsigned>(HeadDim) ||
                (kKvHeads == 1u ? (q_seq_len != 512u && q_seq_len != 3u)
                                  : (q_seq_len < 2u || q_seq_len > (kHeads == 16u ? 2048u : 8192u))) ||
                kv_seq_len == 0u || kv_seq_len > kMaxKvTokens) {
                error = kStatusUnsupportedShape;
            } else {
                const bool supported_prefix = kKvHeads != 1u ?
                    (query_position_offset <= kMaxKvTokens - q_seq_len) : q_seq_len == 512u
                    ? (query_position_offset == 0u || query_position_offset == 512u ||
                          query_position_offset == 1024u || query_position_offset == 1536u)
                    : query_position_offset == 2048u;
                if (!supported_prefix || kv_position_offset != 0u ||
                    kv_seq_len != query_position_offset + q_seq_len ||
                    total_sequence_len != kv_seq_len) {
                    error = kStatusUnsupportedShape;
                }
            }
            if (error == kStatusOk && sliding_window != static_cast<unsigned>(SlidingWindow)) {
                error = kStatusUnsupportedPolicy;
            } else if (error == kStatusOk && ((mask_len != 0u &&
                !(Flash && kHeads == 16u && kKvHeads == 8u && HeadDim == 256 && SlidingWindow == 1024 &&
                  static_cast<unsigned long long>(total_sequence_len) * total_sequence_len == mask_len)) || bias_mode != 0u || format != 2u ||
                value_format != 2u || decode_scalars != nullptr)) {
                error = kStatusUnsupportedPolicy;
            } else if (error == kStatusOk && (key_row_bytes != num_kv_heads * static_cast<unsigned>(HeadDim) * sizeof(half) ||
                base_key_row_bytes != key_row_bytes || value_row_bytes != key_row_bytes)) {
                error = kStatusInvalidStride;
            } else if (error == kStatusOk && (query_position_offset > 0xffffffffu - q_seq_len ||
                kv_position_offset > 0xffffffffu - kv_seq_len ||
                query_position_offset + q_seq_len > total_sequence_len ||
                kv_position_offset + kv_seq_len > total_sequence_len)) {
                error = kStatusPositionOverflow;
            } else if (error == kStatusOk) {
                const bool table_present = block_table != nullptr;
                const bool count_present = block_count != 0u;
                const unsigned required_blocks = ceil_div_u32(kv_seq_len, kPageTokens);
                if (page_size_tokens != kPageTokens || table_present != count_present ||
                    physical_token_capacity == 0u ||
                    physical_token_capacity % kPageTokens != 0u ||
                    (!table_present && physical_token_capacity < kv_seq_len) ||
                    (table_present && block_count < required_blocks)) {
                    error = kStatusInvalidPageContract;
                } else {
                    const unsigned long long q_elements =
                        static_cast<unsigned long long>(q_seq_len) * kHeads * HeadDim;
                    const unsigned long long kv_elements =
                        static_cast<unsigned long long>(physical_token_capacity) * num_kv_heads * HeadDim;
                    const unsigned long long output_elements = q_elements;
                    if (q_elements > 0x7fffffffffffffffull / sizeof(float) ||
                        kv_elements > 0x7fffffffffffffffull / sizeof(half) ||
                        output_elements > 0x7fffffffffffffffull / sizeof(float)) {
                        error = kStatusAddressOverflow;
                    }
                }
            }
        }
        *shared_error = error;
    }
    __syncthreads();
    if (*shared_error != kStatusOk) {
        return false;
    }

    // Q16 follows the paged two-pass ABI: an absent or out-of-capacity
    // page contributes neither a score nor a value for that logical token.
    if (kHeads != 16u && block_table != nullptr) {
        const unsigned required_blocks = ceil_div_u32(kv_seq_len, kPageTokens);
        for (unsigned logical_block = threadIdx.x;
             logical_block < required_blocks;
             logical_block += blockDim.x) {
            const unsigned long long physical_begin =
                static_cast<unsigned long long>(block_table[logical_block]) * kPageTokens;
            const unsigned long long physical_end = physical_begin + (kPageTokens - 1u);
            if (physical_begin > 0xffffffffull || physical_end > 0xffffffffull ||
                physical_end >= static_cast<unsigned long long>(physical_token_capacity)) {
                atomicCAS(shared_error, kStatusOk, kStatusMappedPageOutOfBounds);
            }
        }
        __syncthreads();
        if (*shared_error != kStatusOk) {
            return false;
        }
    }
    return true;
}


// Each fragment holds the lane's packed FP16 operands for an m16n8k16 MMA.
static __device__ __forceinline__ void load_half_fragments(const half* shared, unsigned (&a)[4]) {
    const unsigned address = __cvta_generic_to_shared(shared);
    asm volatile("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];"
                 : "=r"(a[0]), "=r"(a[1]), "=r"(a[2]), "=r"(a[3]) : "r"(address));
}

static __device__ __forceinline__ void accumulate_half_product(const unsigned (&a)[4], const unsigned (&b)[2], float (&sum)[4]) {
    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};"
                 : "+f"(sum[0]), "+f"(sum[1]), "+f"(sum[2]), "+f"(sum[3])
                 : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b[0]), "r"(b[1]));
}

template <int HeadDim, int SlidingWindow>
static __device__ void flash_prefill_body(
    const unsigned char* visibility,
    float* dst,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned* block_table,
    unsigned batch,
    unsigned q_seq_len,
    unsigned kv_seq_len,
    unsigned num_heads,
    unsigned num_kv_heads,
    unsigned head_dim,
    unsigned query_position_offset,
    unsigned kv_position_offset,
    unsigned sliding_window,
    unsigned total_sequence_len,
    unsigned mask_len,
    unsigned bias_mode,
    unsigned key_row_bytes,
    unsigned base_key_row_bytes,
    unsigned value_row_bytes,
    unsigned block_count,
    unsigned page_size_tokens,
    unsigned format,
    unsigned value_format,
    unsigned physical_token_capacity,
    const unsigned* decode_scalars,
    unsigned char* storage
) {
    if constexpr (kKvHeads != 1u) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
        // Keep a compatibility symbol in the compute_75 bundle, but never
        // emit Ampere MMA instructions there. Host routing requires SM89.
        // Four query groups each use two output warps, sharing one QK/softmax
        // calculation. XOR-swizzle 8-half vectors to avoid bank conflicts
        // without padding; this fits separate K/V tiles below 99 KiB.
        constexpr unsigned pitch = HeadDim;
        half* q_shared = reinterpret_cast<half*>(storage);
        constexpr bool compensate = kHeads == 16u && kKvHeads == 8u && HeadDim == 256;
        half* q_residual = q_shared + kQueryTile * pitch;
        half* kv_shared = q_residual + (compensate ? kQueryTile * pitch : 0u);
        half* v_shared = kv_shared + kKeyTile * pitch;
        half* probabilities = v_shared + kKeyTile * pitch;
        unsigned* physical = reinterpret_cast<unsigned*>(probabilities + kQueryTile * kKeyTile);
        float* row_state = reinterpret_cast<float*>(physical + kKeyTile);
        unsigned* shared_error = reinterpret_cast<unsigned*>(row_state + 3u * kQueryTile);
        if (!validate_launch<HeadDim, SlidingWindow, true>(
                dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len,
                num_heads, num_kv_heads, head_dim, query_position_offset,
                kv_position_offset, sliding_window, total_sequence_len, mask_len,
                bias_mode, key_row_bytes, base_key_row_bytes, value_row_bytes,
                block_count, page_size_tokens, format, value_format,
                physical_token_capacity, decode_scalars, shared_error)) return;
        const unsigned tid = threadIdx.x, warp = tid / 32u, lane = tid % 32u;
        const unsigned head = blockIdx.x, kv_head = num_kv_heads == 1u ? 0u : head / (kHeads / kKvHeads);
        const unsigned tile_begin = blockIdx.y * kQueryTile;
        const unsigned valid_rows = min(kQueryTile, q_seq_len - tile_begin);
        const unsigned query_group = warp / 2u;
        const unsigned output_half = warp % 2u;
        constexpr unsigned fragments = HeadDim / 2u / 8u;
        float output[fragments][4] = {};
        float running_max[2] = { kNegativeInfinity, kNegativeInfinity };
        float running_denom[2] = {};
        for (unsigned i = tid; i < kQueryTile * HeadDim; i += kThreads) {
            const unsigned row = i / HeadDim, column = i % HeadDim;
            const unsigned index = row * pitch + (column ^ ((row % 8u) * 8u));
            const float value = row < valid_rows ? q[size_t(tile_begin + row) * kHeads * HeadDim + head * HeadDim + column] : 0.0f;
            q_shared[index] = __float2half_rn(value);
            if constexpr (compensate) q_residual[index] = __float2half_rn(value - __half2float(q_shared[index]));
        }
        __syncthreads();
        const unsigned first_pos = query_position_offset + tile_begin;
        const unsigned begin = SlidingWindow && first_pos + 1u > SlidingWindow ? first_pos + 1u - SlidingWindow : 0u;
        constexpr bool supports_visibility = kHeads == 16u && kKvHeads == 8u && HeadDim == 256 && SlidingWindow == 1024;
        const bool masked = supports_visibility && mask_len != 0u && visibility != nullptr;
        const unsigned end = masked ? kv_seq_len : min(kv_seq_len, first_pos + valid_rows);
        // A key tile is fetched while the tile before it accumulates values,
        // and a value tile while its keys are scored: each asynchronous copy
        // group is awaited only where its tile is first read.
        const bool vector_rows = pointer_aligned(k, 16u) && pointer_aligned(v, 16u);
        const auto fetch_tile = [&](const unsigned char* rows, unsigned row_bytes, half* tile, unsigned key_begin) {
            if (vector_rows) {
                constexpr unsigned vectors_per_thread = 16u * HeadDim / 8u / kThreads;
        #pragma unroll
                for (unsigned step = 0; step < vectors_per_thread; ++step) {
                    const unsigned i = (tid + step * kThreads) * 8u;
                    const unsigned row = i / HeadDim;
                    const unsigned token = key_begin + row < kv_seq_len ? physical_token(key_begin + row, block_table, block_count, page_size_tokens, physical_token_capacity) : kInvalidToken;
                    half* const destination = tile + row * pitch + ((i % HeadDim) ^ ((row % 8u) * 8u));
                    if (token != kInvalidToken) {
                        const unsigned char* const source = rows + size_t(token) * row_bytes + (kv_head * HeadDim + i % HeadDim) * sizeof(half);
                        asm volatile("cp.async.cg.shared.global [%0], [%1], 16;" :: "r"(static_cast<unsigned>(__cvta_generic_to_shared(destination))), "l"(source) : "memory");
                    } else {
                        *reinterpret_cast<uint4*>(destination) = make_uint4(0, 0, 0, 0);
                    }
                }
            } else {
                // The ABI also admits two-byte-aligned rows.
                for (unsigned i = tid; i < 16u * HeadDim; i += kThreads) {
                    const unsigned row = i / HeadDim;
                    const unsigned token = key_begin + row < kv_seq_len ? physical_token(key_begin + row, block_table, block_count, page_size_tokens, physical_token_capacity) : kInvalidToken;
                    tile[row * pitch + ((i % HeadDim) ^ ((row % 8u) * 8u))] = token != kInvalidToken ? reinterpret_cast<const half*>(rows + size_t(token) * row_bytes)[kv_head * HeadDim + i % HeadDim] : __float2half_rn(0.0f);
                }
            }
            asm volatile("cp.async.commit_group;" ::: "memory");
        };
        const unsigned first_key = begin / 16u * 16u;
        if (first_key < end) fetch_tile(k, key_row_bytes, kv_shared, first_key);
        for (unsigned key_begin = first_key; key_begin < end; key_begin += 16u) {
            if (tid < 16u) physical[tid] = key_begin + tid < kv_seq_len ? physical_token(key_begin + tid, block_table, block_count, page_size_tokens, physical_token_capacity) : kInvalidToken;
            fetch_tile(v, value_row_bytes, v_shared, key_begin);
            asm volatile("cp.async.wait_group 1;" ::: "memory");
            __syncthreads();
            float alpha[2], beta[2];
            float scores[2][4] = {};
            {
                // Each warp of a query group scores one half of the key tile.
                // The second warp hands its scores to the first through the
                // probability tile, which is rewritten only after the barrier.
                float own[4] = {};
        #pragma unroll
                for (unsigned dim = 0; dim < HeadDim; dim += 16u) {
                    unsigned qa[4];
                    const unsigned q_index = (query_group * 16u + lane % 16u) * pitch + ((dim + (lane / 16u) * 8u) ^ ((lane % 8u) * 8u));
                    load_half_fragments(q_shared + q_index, qa);
                    unsigned q_low[4];
                    if constexpr (compensate) load_half_fragments(q_residual + q_index, q_low);
                    unsigned kb[2];
                    const unsigned kb_addr = __cvta_generic_to_shared(kv_shared + (output_half * 8u + lane % 8u) * pitch + ((dim + ((lane / 8u) % 2u) * 8u) ^ ((lane % 8u) * 8u)));
                    asm volatile("ldmatrix.sync.aligned.m8n8.x2.shared.b16 {%0,%1}, [%2];" : "=r"(kb[0]),"=r"(kb[1]) : "r"(kb_addr));
                    accumulate_half_product(qa, kb, own);
                    if constexpr (compensate) accumulate_half_product(q_low, kb, own);
                }
                float* exchange = reinterpret_cast<float*>(probabilities) + (query_group * 32u + lane) * 4u;
                if (output_half != 0u) {
        #pragma unroll
                    for (unsigned e = 0; e < 4u; ++e) exchange[e] = own[e];
                }
                __syncthreads();
                if (output_half == 0u) {
        #pragma unroll
                    for (unsigned e = 0; e < 4u; ++e) { scores[0][e] = own[e]; scores[1][e] = exchange[e]; }
                }
                __syncthreads();
            }
            if (output_half == 0u) {
        #pragma unroll
                for (unsigned r = 0; r < 2u; ++r) {
                    const unsigned row = query_group * 16u + lane / 4u + r * 8u;
                    const unsigned pos = first_pos + row;
                    bool visible[4]; float value[4]; float maximum = kNegativeInfinity;
        #pragma unroll
                    for (unsigned c = 0; c < 4u; ++c) {
                        const unsigned column = (c / 2u) * 8u + (lane % 4u) * 2u + c % 2u;
                        const unsigned token = key_begin + column;
                        const bool causal = token <= pos && (!SlidingWindow || pos - token < SlidingWindow);
                        const bool in_bounds = row < valid_rows && token < kv_seq_len &&
                            (kHeads != 16u || physical[column] != kInvalidToken);
                        visible[c] = in_bounds && (causal || (masked && token > pos &&
                            visibility[static_cast<size_t>(pos) * total_sequence_len + token] != 0u));
                        value[c] = scores[c / 2u][r * 2u + c % 2u] * rsqrtf(float(HeadDim));
                        maximum = fmaxf(maximum, visible[c] ? value[c] : kNegativeInfinity);
                    }
                    maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu, maximum, 2, 4));
                    maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu, maximum, 1, 4));
                    float denom = 0.0f;
        #pragma unroll
                    for (unsigned c = 0; c < 4u; ++c) {
                        const float probability = visible[c] ? expf(value[c] - maximum) : 0.0f;
                        denom += probability;
                        if (output_half == 0u) {
                            const unsigned column = (c / 2u) * 8u + (lane % 4u) * 2u + c % 2u;
                            const unsigned index = row * 16u + column;
                            probabilities[index] = __float2half_rn(probability);
                            if constexpr (compensate) kv_shared[index] = __float2half_rn(probability - __half2float(probabilities[index]));
                        }
                    }
                    denom += __shfl_xor_sync(0xffffffffu, denom, 2, 4);
                    denom += __shfl_xor_sync(0xffffffffu, denom, 1, 4);
                    if (denom > 0.0f) {
                        const float next_max = fmaxf(running_max[r], maximum);
                        alpha[r] = running_denom[r] > 0 ? expf(running_max[r] - next_max) : 0.0f;
                        beta[r] = expf(maximum - next_max);
                        running_denom[r] = running_denom[r] * alpha[r] + denom * beta[r];
                        running_max[r] = next_max;
                    } else { alpha[r] = 1.0f; beta[r] = 0.0f; }
                    if (lane % 4u == 0u) {
                        row_state[row * 3u] = alpha[r];
                        row_state[row * 3u + 1u] = beta[r];
                        row_state[row * 3u + 2u] = running_denom[r];
                    }
                }
            }
            asm volatile("cp.async.wait_group 0;" ::: "memory");
            __syncthreads();
            // The compensated schedule keeps its probability residual in the
            // key tile until the values are accumulated.
            if constexpr (!compensate) {
                if (key_begin + 16u < end) fetch_tile(k, key_row_bytes, kv_shared, key_begin + 16u);
            }
    #pragma unroll
            for (unsigned r = 0; r < 2; ++r) {
                const unsigned row = query_group * 16u + lane / 4u + r * 8u;
                alpha[r] = row_state[row * 3u];
                beta[r] = row_state[row * 3u + 1u];
                running_denom[r] = row_state[row * 3u + 2u];
            }
            unsigned pa[4];
            const unsigned p_index = (query_group * 16u + lane % 16u) * 16u + (lane / 16u) * 8u;
            load_half_fragments(probabilities + p_index, pa);
            unsigned p_low[4];
            if constexpr (compensate) load_half_fragments(kv_shared + p_index, p_low);
    #pragma unroll
            for (unsigned f = 0; f < fragments; ++f) {
                unsigned vb[2]; float tile[4];
                const unsigned column = output_half * (HeadDim / 2u) + f * 8u;
                const unsigned vb_addr = __cvta_generic_to_shared(v_shared + (lane % 16u) * pitch + (column ^ ((lane % 8u) * 8u)));
                asm volatile("ldmatrix.sync.aligned.m8n8.x2.trans.shared.b16 {%0,%1}, [%2];" : "=r"(vb[0]),"=r"(vb[1]) : "r"(vb_addr));
                asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%10,%10,%10,%10};"
                    : "=f"(tile[0]),"=f"(tile[1]),"=f"(tile[2]),"=f"(tile[3])
                    : "r"(pa[0]),"r"(pa[1]),"r"(pa[2]),"r"(pa[3]),"r"(vb[0]),"r"(vb[1]),"f"(0.0f));
                if constexpr (compensate) accumulate_half_product(p_low, vb, tile);
    #pragma unroll
                for (unsigned e = 0; e < 4u; ++e) output[f][e] = output[f][e] * alpha[e / 2u] + tile[e] * beta[e / 2u];
            }
            __syncthreads();
            if constexpr (compensate) {
                if (key_begin + 16u < end) fetch_tile(k, key_row_bytes, kv_shared, key_begin + 16u);
            }
        }
    #pragma unroll
        for (unsigned f = 0; f < fragments; ++f) {
    #pragma unroll
            for (unsigned e = 0; e < 4u; ++e) {
                const unsigned row = query_group * 16u + lane / 4u + (e / 2u) * 8u;
                const unsigned column = output_half * (HeadDim / 2u) + f * 8u + (lane % 4u) * 2u + e % 2u;
                if (row < valid_rows) dst[size_t(tile_begin + row) * kHeads * HeadDim + head * HeadDim + column] = running_denom[e / 2u] > 0 ? output[f][e] / running_denom[e / 2u] : 0.0f;
            }
        }
#endif
        return;
    }
    half* q_shared = reinterpret_cast<half*>(storage);
    half* kv_shared = q_shared + kQueryTile * HeadDim;
    float* scores = reinterpret_cast<float*>(kv_shared + kKeyTile * HeadDim);
    half* probabilities = reinterpret_cast<half*>(scores + kQueryTile * kKeyTile);
    float* warp_scratch = reinterpret_cast<float*>(probabilities + kQueryTile * kKeyTile);
    unsigned* physical = reinterpret_cast<unsigned*>(warp_scratch + kWarps * kQueryTile * 16u);
    unsigned* row_begin = physical + kKeyTile;
    unsigned* row_end = row_begin + kQueryTile;
    float* running_max = reinterpret_cast<float*>(row_end + kQueryTile);
    float* running_denom = running_max + kQueryTile;
    float* row_alpha = running_denom + kQueryTile;
    float* row_beta = row_alpha + kQueryTile;
    unsigned* shared_error = reinterpret_cast<unsigned*>(row_beta + kQueryTile);

    if (!validate_launch<HeadDim, SlidingWindow, true>(
            dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len,
            num_heads, num_kv_heads, head_dim, query_position_offset,
            kv_position_offset, sliding_window, total_sequence_len, mask_len,
            bias_mode, key_row_bytes, base_key_row_bytes, value_row_bytes,
            block_count, page_size_tokens, format, value_format,
            physical_token_capacity, decode_scalars, shared_error)) {
        return;
    }

    const unsigned tid = threadIdx.x;
    const unsigned warp = tid >> 5u;
    const unsigned lane = tid & 31u;
    const unsigned head = blockIdx.x;
    const unsigned kv_head = head / (kHeads / kKvHeads);
    const unsigned tile_query_begin = blockIdx.y * kQueryTile;
    const unsigned valid_rows = q_seq_len - tile_query_begin < kQueryTile
        ? q_seq_len - tile_query_begin
        : kQueryTile;

    // validate_launch has already proved the fixed 256-thread geometry.  Keep
    // the stride compile-time-visible so nvcc can unroll the cooperative
    // loads/reductions instead of emitting a runtime %ntid.x loop.
    for (unsigned index = tid; index < kQueryTile * HeadDim; index += kThreads) {
        const unsigned row = index / HeadDim;
        const unsigned column = index - row * HeadDim;
        q_shared[index] = row < valid_rows
            ? __float2half_rn(q[(tile_query_begin + row) * kHeads * HeadDim +
                  head * HeadDim + column])
            : __float2half_rn(0.0f);
    }
    if (tid < kQueryTile) {
        if (tid < valid_rows) {
            const unsigned query_pos = query_position_offset + tile_query_begin + tid;
            const VisibleRange range = visible_range(
                query_pos, kv_seq_len, kv_position_offset, SlidingWindow);
            row_begin[tid] = range.begin;
            row_end[tid] = range.end;
        } else {
            row_begin[tid] = 0u;
            row_end[tid] = 0u;
        }
        running_max[tid] = kNegativeInfinity;
        running_denom[tid] = 0.0f;
        row_alpha[tid] = 1.0f;
        row_beta[tid] = 0.0f;
    }
    __syncthreads();

    // Contiguous queries have monotone window bounds. Select the first query
    // at or after the key offset, since preceding rows have no causal keys.
    const unsigned first_query = query_position_offset + tile_query_begin;
    const unsigned last_query = first_query + valid_rows - 1u;
    const unsigned first_visible_query = first_query < kv_position_offset ? kv_position_offset : first_query;
    const VisibleRange first = visible_range(
        first_visible_query, kv_seq_len, kv_position_offset, SlidingWindow);
    const VisibleRange last = visible_range(
        last_query, kv_seq_len, kv_position_offset, SlidingWindow);
    const bool empty = first_visible_query > last_query || first.begin == first.end;
    const unsigned first_key_tile = (first.begin / kKeyTile) * kKeyTile;
    const unsigned final_key_tile = empty ? first_key_tile : ceil_div_u32(last.end, kKeyTile) * kKeyTile;

    constexpr unsigned kOutputTiles = HeadDim / 16u;
    constexpr unsigned kFragmentsPerWarp = kOutputTiles / kWarps;
    static_assert(HeadDim == 256 || HeadDim == 512, "unsupported head dimension");
    static_assert(kOutputTiles % kWarps == 0, "output tiles must divide warps");
    wmma::fragment<wmma::accumulator, 16, 16, 16, float>
        output_fragments[kFragmentsPerWarp];
#pragma unroll
    for (unsigned fragment_index = 0u;
         fragment_index < kFragmentsPerWarp;
         ++fragment_index) {
        wmma::fill_fragment(output_fragments[fragment_index], 0.0f);
    }

    for (unsigned key_tile_begin = first_key_tile;
         key_tile_begin < final_key_tile;
         key_tile_begin += kKeyTile) {
        if (tid < kKeyTile) {
            const unsigned logical_token = key_tile_begin + tid;
            physical[tid] = logical_token < kv_seq_len
                ? physical_token(logical_token, block_table, block_count,
                    page_size_tokens, physical_token_capacity)
                : kInvalidToken;
            if (logical_token < kv_seq_len && physical[tid] == kInvalidToken) {
                atomicCAS(shared_error, kStatusOk, kStatusMappedPageOutOfBounds);
            }
        }
        __syncthreads();
        if (*shared_error != kStatusOk) {
            return;
        }

        for (unsigned index = tid; index < kKeyTile * HeadDim; index += kThreads) {
            const unsigned key_row = index / HeadDim;
            const unsigned column = index - key_row * HeadDim;
            const unsigned token = physical[key_row];
            kv_shared[index] = token != kInvalidToken
                ? reinterpret_cast<const half*>(
                      k + static_cast<size_t>(token) * key_row_bytes)[kv_head * HeadDim + column]
                : __float2half_rn(0.0f);
        }
        __syncthreads();

        // Split the head dimension across all eight warps.  Each warp writes
        // one F32 partial score tile into its otherwise-idle PV scratch; the
        // CTA then reduces the eight tiles before softmax.  This avoids a
        // single-warp QK bottleneck while retaining a fixed F32 merge order.
        {
            wmma::fragment<wmma::accumulator, 16, 16, 16, float> score_fragment;
            wmma::fill_fragment(score_fragment, 0.0f);
#pragma unroll
            for (unsigned dimension = warp * 16u;
                 dimension < HeadDim;
                 dimension += kWarps * 16u) {
                wmma::fragment<wmma::matrix_a, 16, 16, 16, half, wmma::row_major>
                    query_fragment;
                wmma::fragment<wmma::matrix_b, 16, 16, 16, half, wmma::col_major>
                    key_fragment;
                wmma::load_matrix_sync(query_fragment, q_shared + dimension, HeadDim);
                // K rows [key, dimension] are exactly a column-major K^T tile.
                wmma::load_matrix_sync(key_fragment, kv_shared + dimension, HeadDim);
                wmma::mma_sync(
                    score_fragment, query_fragment, key_fragment, score_fragment);
            }
            wmma::store_matrix_sync(
                warp_scratch + warp * kQueryTile * kKeyTile,
                score_fragment,
                kKeyTile,
                wmma::mem_row_major);
        }
        __syncthreads();
        for (unsigned index = tid; index < kQueryTile * kKeyTile; index += kThreads) {
            float score = 0.0f;
#pragma unroll
            for (unsigned source_warp = 0u; source_warp < kWarps; ++source_warp) {
                score += warp_scratch[source_warp * kQueryTile * kKeyTile + index];
            }
            scores[index] = score;
        }
        __syncthreads();

        if (tid < kQueryTile) {
            const unsigned row = tid;
            const float scale = rsqrtf(static_cast<float>(HeadDim));
            float tile_max = kNegativeInfinity;
            bool tile_has_value = false;
#pragma unroll
            for (unsigned key_column = 0u; key_column < kKeyTile; ++key_column) {
                const unsigned logical_token = key_tile_begin + key_column;
                const bool visible = row < valid_rows && logical_token < kv_seq_len &&
                    logical_token >= row_begin[row] && logical_token < row_end[row] &&
                    physical[key_column] != kInvalidToken;
                if (visible) {
                    tile_max = fmaxf(
                        tile_max,
                        scores[row * kKeyTile + key_column] * scale);
                    tile_has_value = true;
                }
            }
            float tile_denom = 0.0f;
#pragma unroll
            for (unsigned key_column = 0u; key_column < kKeyTile; ++key_column) {
                const unsigned logical_token = key_tile_begin + key_column;
                const bool visible = tile_has_value && row < valid_rows &&
                    logical_token < kv_seq_len && logical_token >= row_begin[row] &&
                    logical_token < row_end[row] && physical[key_column] != kInvalidToken;
                const float probability = visible
                    ? expf(scores[row * kKeyTile + key_column] * scale - tile_max)
                    : 0.0f;
                probabilities[row * kKeyTile + key_column] = __float2half_rn(probability);
                tile_denom += probability;
            }

            if (tile_has_value) {
                const float old_max = running_max[row];
                const float old_denom = running_denom[row];
                const float next_max = fmaxf(old_max, tile_max);
                const float alpha = old_denom > 0.0f ? expf(old_max - next_max) : 0.0f;
                const float beta = expf(tile_max - next_max);
                running_max[row] = next_max;
                running_denom[row] = old_denom * alpha + tile_denom * beta;
                row_alpha[row] = alpha;
                row_beta[row] = beta;
            } else {
                row_alpha[row] = 1.0f;
                row_beta[row] = 0.0f;
            }
        }
        __syncthreads();

        // Reuse the K tile allocation for V only after score consumers finish.
        for (unsigned index = tid; index < kKeyTile * HeadDim; index += kThreads) {
            const unsigned key_row = index / HeadDim;
            const unsigned column = index - key_row * HeadDim;
            const unsigned token = physical[key_row];
            kv_shared[index] = token != kInvalidToken
                ? reinterpret_cast<const half*>(
                      v + static_cast<size_t>(token) * value_row_bytes)[kv_head * HeadDim + column]
                : __float2half_rn(0.0f);
        }
        __syncthreads();

        wmma::fragment<wmma::matrix_a, 16, 16, 16, half, wmma::row_major>
            probability_fragment;
        wmma::load_matrix_sync(probability_fragment, probabilities, kKeyTile);
        float* const scratch = warp_scratch + warp * kQueryTile * 16u;
#pragma unroll
        for (unsigned fragment_index = 0u;
             fragment_index < kFragmentsPerWarp;
             ++fragment_index) {
            const unsigned output_tile = warp + fragment_index * kWarps;
            wmma::fragment<wmma::matrix_b, 16, 16, 16, half, wmma::row_major>
                value_fragment;
            wmma::fragment<wmma::accumulator, 16, 16, 16, float>
                tile_output_fragment;
            wmma::load_matrix_sync(
                value_fragment, kv_shared + output_tile * 16u, HeadDim);
            wmma::fill_fragment(tile_output_fragment, 0.0f);
            wmma::mma_sync(
                tile_output_fragment,
                probability_fragment,
                value_fragment,
                tile_output_fragment);

            // Accumulator-fragment lane layouts are intentionally opaque.
            // Round-trip through warp-private shared storage to apply exact
            // row-wise online-softmax merge factors without layout assumptions.
            wmma::store_matrix_sync(
                scratch,
                output_fragments[fragment_index],
                16,
                wmma::mem_row_major);
            __syncwarp();
            for (unsigned index = lane; index < 16u * 16u; index += 32u) {
                scratch[index] *= row_alpha[index / 16u];
            }
            __syncwarp();
            wmma::load_matrix_sync(
                output_fragments[fragment_index],
                scratch,
                16,
                wmma::mem_row_major);

            wmma::store_matrix_sync(
                scratch, tile_output_fragment, 16, wmma::mem_row_major);
            __syncwarp();
            for (unsigned index = lane; index < 16u * 16u; index += 32u) {
                scratch[index] *= row_beta[index / 16u];
            }
            __syncwarp();
            wmma::load_matrix_sync(
                tile_output_fragment, scratch, 16, wmma::mem_row_major);
#pragma unroll
            for (unsigned element = 0u;
                 element < output_fragments[fragment_index].num_elements;
                 ++element) {
                output_fragments[fragment_index].x[element] +=
                    tile_output_fragment.x[element];
            }
        }
        __syncthreads();
    }

#pragma unroll
    for (unsigned fragment_index = 0u;
         fragment_index < kFragmentsPerWarp;
         ++fragment_index) {
        const unsigned output_tile = warp + fragment_index * kWarps;
        float* const scratch = warp_scratch + warp * kQueryTile * 16u;
        wmma::store_matrix_sync(
            scratch,
            output_fragments[fragment_index],
            16,
            wmma::mem_row_major);
        __syncwarp();
        for (unsigned index = lane; index < 16u * 16u; index += 32u) {
            const unsigned row = index / 16u;
            const unsigned column = index - row * 16u;
            if (row < valid_rows) {
                const float denominator = running_denom[row];
                const size_t output_index =
                    static_cast<size_t>(tile_query_begin + row) * kHeads * HeadDim +
                    head * HeadDim + output_tile * 16u + column;
                dst[output_index] = denominator > 0.0f
                    ? scratch[index] / denominator
                    : 0.0f;
            }
        }
        __syncwarp();
    }
}

template <int HeadDim, int SlidingWindow>
static __device__ void reference_prefill_body(
    float* dst,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned* block_table,
    unsigned batch,
    unsigned q_seq_len,
    unsigned kv_seq_len,
    unsigned num_heads,
    unsigned num_kv_heads,
    unsigned head_dim,
    unsigned query_position_offset,
    unsigned kv_position_offset,
    unsigned sliding_window,
    unsigned total_sequence_len,
    unsigned mask_len,
    unsigned bias_mode,
    unsigned key_row_bytes,
    unsigned base_key_row_bytes,
    unsigned value_row_bytes,
    unsigned block_count,
    unsigned page_size_tokens,
    unsigned format,
    unsigned value_format,
    unsigned physical_token_capacity,
    const unsigned* decode_scalars,
    unsigned* shared_error,
    float* warp_sums,
    unsigned* shared_physical,
    float* shared_max,
    float* shared_denom,
    float* shared_alpha,
    float* shared_beta
) {
    if (!validate_launch<HeadDim, SlidingWindow, false>(
            dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len,
            num_heads, num_kv_heads, head_dim, query_position_offset,
            kv_position_offset, sliding_window, total_sequence_len, mask_len,
            bias_mode, key_row_bytes, base_key_row_bytes, value_row_bytes,
            block_count, page_size_tokens, format, value_format,
            physical_token_capacity, decode_scalars, shared_error)) {
        return;
    }

    const unsigned tid = threadIdx.x;
    const unsigned lane = tid & 31u;
    const unsigned warp = tid >> 5u;
    constexpr unsigned kReferenceWarps = HeadDim / 32u;
    const unsigned head = blockIdx.x;
    const unsigned kv_head = head / (kHeads / kKvHeads);
    const unsigned query_index = blockIdx.y;
    const unsigned query_pos = query_position_offset + query_index;
    const VisibleRange range = visible_range(
        query_pos, kv_seq_len, kv_position_offset, SlidingWindow);
    const size_t q_offset =
        static_cast<size_t>(query_index) * kHeads * HeadDim + head * HeadDim;
    const float query_value = q[q_offset + tid];
    const float scale = rsqrtf(static_cast<float>(HeadDim));
    float output_accumulator = 0.0f;
    if (tid == 0u) {
        *shared_max = kNegativeInfinity;
        *shared_denom = 0.0f;
    }
    __syncthreads();

    for (unsigned logical_token = range.begin;
         logical_token < range.end;
         ++logical_token) {
        if (kHeads == 16u && physical_token(logical_token, block_table, block_count, page_size_tokens, physical_token_capacity) == kInvalidToken) continue;
        if (tid == 0u) {
            *shared_physical = physical_token(
                logical_token, block_table, block_count,
                page_size_tokens, physical_token_capacity);
            if (kHeads != 16u && *shared_physical == kInvalidToken) {
                *shared_error = kStatusMappedPageOutOfBounds;
            }
        }
        __syncthreads();
        if (*shared_error != kStatusOk) {
            return;
        }
        const half* const key_row = reinterpret_cast<const half*>(
            k + static_cast<size_t>(*shared_physical) * key_row_bytes) + kv_head * HeadDim;
        const half* const value_row = reinterpret_cast<const half*>(
            v + static_cast<size_t>(*shared_physical) * value_row_bytes) + kv_head * HeadDim;
        float partial = query_value * __half2float(key_row[tid]);
        for (unsigned offset = 16u; offset > 0u; offset >>= 1u) {
            partial += __shfl_down_sync(0xffffffffu, partial, offset);
        }
        if (lane == 0u) warp_sums[warp] = partial;
        __syncthreads();
        float dot = warp == 0u && lane < kReferenceWarps
            ? warp_sums[lane]
            : 0.0f;
        if (warp == 0u) {
            for (unsigned offset = 16u; offset > 0u; offset >>= 1u) {
                dot += __shfl_down_sync(0xffffffffu, dot, offset);
            }
            if (lane == 0u) {
                const float score = dot * scale;
                const float next_max = fmaxf(*shared_max, score);
                *shared_alpha = *shared_denom > 0.0f
                    ? expf(*shared_max - next_max)
                    : 0.0f;
                *shared_beta = expf(score - next_max);
                *shared_denom = *shared_denom * *shared_alpha + *shared_beta;
                *shared_max = next_max;
            }
        }
        __syncthreads();
        output_accumulator = output_accumulator * *shared_alpha +
            *shared_beta * __half2float(value_row[tid]);
        __syncthreads();
    }

    dst[q_offset + tid] = *shared_denom > 0.0f
        ? output_accumulator / *shared_denom
        : 0.0f;
}

}; // Geometry

} // namespace antfly_flash_common
#endif
// antfly-flash:end common
// kernel_id=antfly_gqa_attention_prefill_flash_sm89_hd256_swa512_f32_v1 plan_id=cuda/attention/prefill_flash/sm89/hd256/gqa8/page16/q512-or-q3/swa512/f32q-f16kv-hmma
#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm89_hd256_swa512_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm89_hd256_swa512_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 8
#define ANTFLY_FLASH_KV_HEADS 1
#define ANTFLY_FLASH_HEAD_DIM 256
#define ANTFLY_FLASH_SLIDING_WINDOW 512
// Copyright 2026 Antfly, Inc.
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


// Runtime source supplies these phases before embedding the template.
// Typed SM89 paged-GQA Flash prefill: qualified E2B and opt-in E4B.
//
// The typed CUDA renderer supplies a unique namespace, one production entry
// point, head dimension, and attention policy before expanding this template.
// The standalone qualification wrapper uses the same template and additionally
// requests a scalar reference entry point, keeping qualification and runtime
// code byte-identical below the exported ABI.
//
// Candidate algorithm:
//   * one CTA owns one query head and 16 E2B or 64 E4B query rows;
//   * the 64-row schedule fetches its 16-key K and V tiles asynchronously,
//     each while the block computes on the other, and scores a key tile's
//     two halves on the two warps of a query group;
//   * tensor-core MMA computes F16 QK^T into F32 score accumulators;
//   * causal/SWA masking and online softmax are evaluated per query row;
//   * tile probabilities are rounded to F16 and tensor-core MMA computes PV;
//   * the output numerator and softmax denominator remain F32 across tiles.
//
// Supported contracts are deliberately narrow:
//   * SM89, batch=1, query heads=8, KV heads=1 (E2B) or 2 (E4B);
//   * E2B q512/q3 buckets; two-KV-head q2..8192 chunks through 128K on qualified SM12, 32K on SM89;
//   * sixteen query heads: q2..2048 chunks through 256K on SM12, 4K elsewhere;
//   * HD256 with sliding_window=512, or HD512 with global attention;
//   * contiguous F32 Q and paged F16 K/V, F32 output;
//   * 16-token pages, either null/identity or explicit page tables.
//
// The exported entry point uses the production 28-argument paged-GQA ABI. The
// candidate never calls a fallback. Optional/required routing is host-owned.

#include <cuda_fp16.h>
#include <mma.h>
#ifndef __CUDACC_RTC__
#include <stdint.h>
#include <stddef.h>
#include <math.h>
#endif

#ifndef ANTFLY_FLASH_NAMESPACE
#error "ANTFLY_FLASH_NAMESPACE must name a unique renderer-owned namespace"
#endif
#if !defined(ANTFLY_FLASH_KERNEL) && !defined(ANTFLY_FLASH_REFERENCE_KERNEL)
#error "Flash template requires a production or reference entry point"
#endif
#ifndef ANTFLY_FLASH_HEAD_DIM
#error "ANTFLY_FLASH_HEAD_DIM must be 256 or 512"
#endif
#ifndef ANTFLY_FLASH_SLIDING_WINDOW
#error "ANTFLY_FLASH_SLIDING_WINDOW must be 512 for HD256 or 0 for HD512"
#endif


#ifndef ANTFLY_FLASH_KV_HEADS
#define ANTFLY_FLASH_KV_HEADS 1
#endif
#ifndef ANTFLY_FLASH_QUERY_HEADS
#define ANTFLY_FLASH_QUERY_HEADS 8
#endif
using ANTFLY_FLASH_NAMESPACE = antfly_flash_common::Geometry<ANTFLY_FLASH_KV_HEADS, ANTFLY_FLASH_QUERY_HEADS>;

#define ANTFLY_FLASH_ARGUMENTS \
    float* dst, \
    const float* q, \
    const unsigned char* k, \
    const unsigned char* v, \
    const unsigned* block_table, \
    const unsigned char* attn_or_mask, \
    const float* bias, \
    unsigned batch, \
    unsigned q_seq_len, \
    unsigned kv_seq_len, \
    unsigned num_heads, \
    unsigned num_kv_heads, \
    unsigned head_dim, \
    unsigned query_position_offset, \
    unsigned kv_position_offset, \
    unsigned sliding_window, \
    unsigned total_sequence_len, \
    unsigned mask_len, \
    unsigned bias_mode, \
    unsigned key_row_bytes, \
    unsigned base_key_row_bytes, \
    unsigned value_row_bytes, \
    unsigned block_count, \
    unsigned page_size_tokens, \
    unsigned format, \
    unsigned value_format, \
    unsigned physical_token_capacity, \
    const unsigned* decode_scalars

#define ANTFLY_FORWARD_ARGUMENTS \
    dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len, \
    num_heads, num_kv_heads, head_dim, query_position_offset, \
    kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, \
    key_row_bytes, base_key_row_bytes, value_row_bytes, block_count, \
    page_size_tokens, format, value_format, physical_token_capacity, decode_scalars

#ifdef ANTFLY_FLASH_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)bias;
    extern __shared__ __align__(16) unsigned char storage[];
    ANTFLY_FLASH_NAMESPACE::flash_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(attn_or_mask, ANTFLY_FORWARD_ARGUMENTS, storage);
}

#endif

#ifdef ANTFLY_FLASH_REFERENCE_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_REFERENCE_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)attn_or_mask;
    (void)bias;
    __shared__ unsigned shared_error;
    __shared__ float warp_sums[16];
    __shared__ unsigned shared_physical;
    __shared__ float shared_max;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    ANTFLY_FLASH_NAMESPACE::reference_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(
        ANTFLY_FORWARD_ARGUMENTS,
        &shared_error,
        warp_sums,
        &shared_physical,
        &shared_max,
        &shared_denom,
        &shared_alpha,
        &shared_beta);
}
#endif

#undef ANTFLY_FORWARD_ARGUMENTS
#undef ANTFLY_FLASH_ARGUMENTS
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_prefill_flash_sm89_e4b_hd256_swa512_f32_v1 plan_id=cuda/attention/prefill_flash/sm89/e4b/hd256/gqa8-kv2/page16/q2-8192-kv128k/swa512/f32q-f16kv-hmma
#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm89_e4b_hd256_swa512_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm89_e4b_hd256_swa512_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 8
#define ANTFLY_FLASH_KV_HEADS 2
#define ANTFLY_FLASH_HEAD_DIM 256
#define ANTFLY_FLASH_SLIDING_WINDOW 512
// Copyright 2026 Antfly, Inc.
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


// Runtime source supplies these phases before embedding the template.
// Typed SM89 paged-GQA Flash prefill: qualified E2B and opt-in E4B.
//
// The typed CUDA renderer supplies a unique namespace, one production entry
// point, head dimension, and attention policy before expanding this template.
// The standalone qualification wrapper uses the same template and additionally
// requests a scalar reference entry point, keeping qualification and runtime
// code byte-identical below the exported ABI.
//
// Candidate algorithm:
//   * one CTA owns one query head and 16 E2B or 64 E4B query rows;
//   * the 64-row schedule fetches its 16-key K and V tiles asynchronously,
//     each while the block computes on the other, and scores a key tile's
//     two halves on the two warps of a query group;
//   * tensor-core MMA computes F16 QK^T into F32 score accumulators;
//   * causal/SWA masking and online softmax are evaluated per query row;
//   * tile probabilities are rounded to F16 and tensor-core MMA computes PV;
//   * the output numerator and softmax denominator remain F32 across tiles.
//
// Supported contracts are deliberately narrow:
//   * SM89, batch=1, query heads=8, KV heads=1 (E2B) or 2 (E4B);
//   * E2B q512/q3 buckets; two-KV-head q2..8192 chunks through 128K on qualified SM12, 32K on SM89;
//   * sixteen query heads: q2..2048 chunks through 256K on SM12, 4K elsewhere;
//   * HD256 with sliding_window=512, or HD512 with global attention;
//   * contiguous F32 Q and paged F16 K/V, F32 output;
//   * 16-token pages, either null/identity or explicit page tables.
//
// The exported entry point uses the production 28-argument paged-GQA ABI. The
// candidate never calls a fallback. Optional/required routing is host-owned.

#include <cuda_fp16.h>
#include <mma.h>
#ifndef __CUDACC_RTC__
#include <stdint.h>
#include <stddef.h>
#include <math.h>
#endif

#ifndef ANTFLY_FLASH_NAMESPACE
#error "ANTFLY_FLASH_NAMESPACE must name a unique renderer-owned namespace"
#endif
#if !defined(ANTFLY_FLASH_KERNEL) && !defined(ANTFLY_FLASH_REFERENCE_KERNEL)
#error "Flash template requires a production or reference entry point"
#endif
#ifndef ANTFLY_FLASH_HEAD_DIM
#error "ANTFLY_FLASH_HEAD_DIM must be 256 or 512"
#endif
#ifndef ANTFLY_FLASH_SLIDING_WINDOW
#error "ANTFLY_FLASH_SLIDING_WINDOW must be 512 for HD256 or 0 for HD512"
#endif


#ifndef ANTFLY_FLASH_KV_HEADS
#define ANTFLY_FLASH_KV_HEADS 1
#endif
#ifndef ANTFLY_FLASH_QUERY_HEADS
#define ANTFLY_FLASH_QUERY_HEADS 8
#endif
using ANTFLY_FLASH_NAMESPACE = antfly_flash_common::Geometry<ANTFLY_FLASH_KV_HEADS, ANTFLY_FLASH_QUERY_HEADS>;

#define ANTFLY_FLASH_ARGUMENTS \
    float* dst, \
    const float* q, \
    const unsigned char* k, \
    const unsigned char* v, \
    const unsigned* block_table, \
    const unsigned char* attn_or_mask, \
    const float* bias, \
    unsigned batch, \
    unsigned q_seq_len, \
    unsigned kv_seq_len, \
    unsigned num_heads, \
    unsigned num_kv_heads, \
    unsigned head_dim, \
    unsigned query_position_offset, \
    unsigned kv_position_offset, \
    unsigned sliding_window, \
    unsigned total_sequence_len, \
    unsigned mask_len, \
    unsigned bias_mode, \
    unsigned key_row_bytes, \
    unsigned base_key_row_bytes, \
    unsigned value_row_bytes, \
    unsigned block_count, \
    unsigned page_size_tokens, \
    unsigned format, \
    unsigned value_format, \
    unsigned physical_token_capacity, \
    const unsigned* decode_scalars

#define ANTFLY_FORWARD_ARGUMENTS \
    dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len, \
    num_heads, num_kv_heads, head_dim, query_position_offset, \
    kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, \
    key_row_bytes, base_key_row_bytes, value_row_bytes, block_count, \
    page_size_tokens, format, value_format, physical_token_capacity, decode_scalars

#ifdef ANTFLY_FLASH_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)bias;
    extern __shared__ __align__(16) unsigned char storage[];
    ANTFLY_FLASH_NAMESPACE::flash_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(attn_or_mask, ANTFLY_FORWARD_ARGUMENTS, storage);
}

#endif

#ifdef ANTFLY_FLASH_REFERENCE_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_REFERENCE_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)attn_or_mask;
    (void)bias;
    __shared__ unsigned shared_error;
    __shared__ float warp_sums[16];
    __shared__ unsigned shared_physical;
    __shared__ float shared_max;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    ANTFLY_FLASH_NAMESPACE::reference_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(
        ANTFLY_FORWARD_ARGUMENTS,
        &shared_error,
        warp_sums,
        &shared_physical,
        &shared_max,
        &shared_denom,
        &shared_alpha,
        &shared_beta);
}
#endif

#undef ANTFLY_FORWARD_ARGUMENTS
#undef ANTFLY_FLASH_ARGUMENTS
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_prefill_flash_sm121_q16_kv8_hd256_swa1024_f32_v1 plan_id=cuda/attention/prefill_flash/sm121/hd256/gqa16-kv8/page16/q2-2048-kv4k/swa1024/f32q-f16kv-hmma
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm121_q16_kv8_hd256_swa1024_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm121_q16_kv8_hd256_swa1024_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 16
#define ANTFLY_FLASH_KV_HEADS 8
#define ANTFLY_FLASH_HEAD_DIM 256
#define ANTFLY_FLASH_SLIDING_WINDOW 1024
// Copyright 2026 Antfly, Inc.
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


// Runtime source supplies these phases before embedding the template.
// Typed SM89 paged-GQA Flash prefill: qualified E2B and opt-in E4B.
//
// The typed CUDA renderer supplies a unique namespace, one production entry
// point, head dimension, and attention policy before expanding this template.
// The standalone qualification wrapper uses the same template and additionally
// requests a scalar reference entry point, keeping qualification and runtime
// code byte-identical below the exported ABI.
//
// Candidate algorithm:
//   * one CTA owns one query head and 16 E2B or 64 E4B query rows;
//   * the 64-row schedule fetches its 16-key K and V tiles asynchronously,
//     each while the block computes on the other, and scores a key tile's
//     two halves on the two warps of a query group;
//   * tensor-core MMA computes F16 QK^T into F32 score accumulators;
//   * causal/SWA masking and online softmax are evaluated per query row;
//   * tile probabilities are rounded to F16 and tensor-core MMA computes PV;
//   * the output numerator and softmax denominator remain F32 across tiles.
//
// Supported contracts are deliberately narrow:
//   * SM89, batch=1, query heads=8, KV heads=1 (E2B) or 2 (E4B);
//   * E2B q512/q3 buckets; two-KV-head q2..8192 chunks through 128K on qualified SM12, 32K on SM89;
//   * sixteen query heads: q2..2048 chunks through 256K on SM12, 4K elsewhere;
//   * HD256 with sliding_window=512, or HD512 with global attention;
//   * contiguous F32 Q and paged F16 K/V, F32 output;
//   * 16-token pages, either null/identity or explicit page tables.
//
// The exported entry point uses the production 28-argument paged-GQA ABI. The
// candidate never calls a fallback. Optional/required routing is host-owned.

#include <cuda_fp16.h>
#include <mma.h>
#ifndef __CUDACC_RTC__
#include <stdint.h>
#include <stddef.h>
#include <math.h>
#endif

#ifndef ANTFLY_FLASH_NAMESPACE
#error "ANTFLY_FLASH_NAMESPACE must name a unique renderer-owned namespace"
#endif
#if !defined(ANTFLY_FLASH_KERNEL) && !defined(ANTFLY_FLASH_REFERENCE_KERNEL)
#error "Flash template requires a production or reference entry point"
#endif
#ifndef ANTFLY_FLASH_HEAD_DIM
#error "ANTFLY_FLASH_HEAD_DIM must be 256 or 512"
#endif
#ifndef ANTFLY_FLASH_SLIDING_WINDOW
#error "ANTFLY_FLASH_SLIDING_WINDOW must be 512 for HD256 or 0 for HD512"
#endif


#ifndef ANTFLY_FLASH_KV_HEADS
#define ANTFLY_FLASH_KV_HEADS 1
#endif
#ifndef ANTFLY_FLASH_QUERY_HEADS
#define ANTFLY_FLASH_QUERY_HEADS 8
#endif
using ANTFLY_FLASH_NAMESPACE = antfly_flash_common::Geometry<ANTFLY_FLASH_KV_HEADS, ANTFLY_FLASH_QUERY_HEADS>;

#define ANTFLY_FLASH_ARGUMENTS \
    float* dst, \
    const float* q, \
    const unsigned char* k, \
    const unsigned char* v, \
    const unsigned* block_table, \
    const unsigned char* attn_or_mask, \
    const float* bias, \
    unsigned batch, \
    unsigned q_seq_len, \
    unsigned kv_seq_len, \
    unsigned num_heads, \
    unsigned num_kv_heads, \
    unsigned head_dim, \
    unsigned query_position_offset, \
    unsigned kv_position_offset, \
    unsigned sliding_window, \
    unsigned total_sequence_len, \
    unsigned mask_len, \
    unsigned bias_mode, \
    unsigned key_row_bytes, \
    unsigned base_key_row_bytes, \
    unsigned value_row_bytes, \
    unsigned block_count, \
    unsigned page_size_tokens, \
    unsigned format, \
    unsigned value_format, \
    unsigned physical_token_capacity, \
    const unsigned* decode_scalars

#define ANTFLY_FORWARD_ARGUMENTS \
    dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len, \
    num_heads, num_kv_heads, head_dim, query_position_offset, \
    kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, \
    key_row_bytes, base_key_row_bytes, value_row_bytes, block_count, \
    page_size_tokens, format, value_format, physical_token_capacity, decode_scalars

#ifdef ANTFLY_FLASH_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)bias;
    extern __shared__ __align__(16) unsigned char storage[];
    ANTFLY_FLASH_NAMESPACE::flash_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(attn_or_mask, ANTFLY_FORWARD_ARGUMENTS, storage);
}

#endif

#ifdef ANTFLY_FLASH_REFERENCE_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_REFERENCE_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)attn_or_mask;
    (void)bias;
    __shared__ unsigned shared_error;
    __shared__ float warp_sums[16];
    __shared__ unsigned shared_physical;
    __shared__ float shared_max;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    ANTFLY_FLASH_NAMESPACE::reference_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(
        ANTFLY_FORWARD_ARGUMENTS,
        &shared_error,
        warp_sums,
        &shared_physical,
        &shared_max,
        &shared_denom,
        &shared_alpha,
        &shared_beta);
}
#endif

#undef ANTFLY_FORWARD_ARGUMENTS
#undef ANTFLY_FLASH_ARGUMENTS
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE
#endif

// Production generated attention route from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_prefill_flash_sm89_hd512_global_f32_v1 plan_id=cuda/attention/prefill_flash/sm89/hd512/gqa8/page16/q512-or-q3/swa0/f32q-f16kv-hmma
#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm89_hd512_global_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm89_hd512_global_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 8
#define ANTFLY_FLASH_KV_HEADS 1
#define ANTFLY_FLASH_HEAD_DIM 512
#define ANTFLY_FLASH_SLIDING_WINDOW 0
// Copyright 2026 Antfly, Inc.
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


// Runtime source supplies these phases before embedding the template.
// Typed SM89 paged-GQA Flash prefill: qualified E2B and opt-in E4B.
//
// The typed CUDA renderer supplies a unique namespace, one production entry
// point, head dimension, and attention policy before expanding this template.
// The standalone qualification wrapper uses the same template and additionally
// requests a scalar reference entry point, keeping qualification and runtime
// code byte-identical below the exported ABI.
//
// Candidate algorithm:
//   * one CTA owns one query head and 16 E2B or 64 E4B query rows;
//   * the 64-row schedule fetches its 16-key K and V tiles asynchronously,
//     each while the block computes on the other, and scores a key tile's
//     two halves on the two warps of a query group;
//   * tensor-core MMA computes F16 QK^T into F32 score accumulators;
//   * causal/SWA masking and online softmax are evaluated per query row;
//   * tile probabilities are rounded to F16 and tensor-core MMA computes PV;
//   * the output numerator and softmax denominator remain F32 across tiles.
//
// Supported contracts are deliberately narrow:
//   * SM89, batch=1, query heads=8, KV heads=1 (E2B) or 2 (E4B);
//   * E2B q512/q3 buckets; two-KV-head q2..8192 chunks through 128K on qualified SM12, 32K on SM89;
//   * sixteen query heads: q2..2048 chunks through 256K on SM12, 4K elsewhere;
//   * HD256 with sliding_window=512, or HD512 with global attention;
//   * contiguous F32 Q and paged F16 K/V, F32 output;
//   * 16-token pages, either null/identity or explicit page tables.
//
// The exported entry point uses the production 28-argument paged-GQA ABI. The
// candidate never calls a fallback. Optional/required routing is host-owned.

#include <cuda_fp16.h>
#include <mma.h>
#ifndef __CUDACC_RTC__
#include <stdint.h>
#include <stddef.h>
#include <math.h>
#endif

#ifndef ANTFLY_FLASH_NAMESPACE
#error "ANTFLY_FLASH_NAMESPACE must name a unique renderer-owned namespace"
#endif
#if !defined(ANTFLY_FLASH_KERNEL) && !defined(ANTFLY_FLASH_REFERENCE_KERNEL)
#error "Flash template requires a production or reference entry point"
#endif
#ifndef ANTFLY_FLASH_HEAD_DIM
#error "ANTFLY_FLASH_HEAD_DIM must be 256 or 512"
#endif
#ifndef ANTFLY_FLASH_SLIDING_WINDOW
#error "ANTFLY_FLASH_SLIDING_WINDOW must be 512 for HD256 or 0 for HD512"
#endif


#ifndef ANTFLY_FLASH_KV_HEADS
#define ANTFLY_FLASH_KV_HEADS 1
#endif
#ifndef ANTFLY_FLASH_QUERY_HEADS
#define ANTFLY_FLASH_QUERY_HEADS 8
#endif
using ANTFLY_FLASH_NAMESPACE = antfly_flash_common::Geometry<ANTFLY_FLASH_KV_HEADS, ANTFLY_FLASH_QUERY_HEADS>;

#define ANTFLY_FLASH_ARGUMENTS \
    float* dst, \
    const float* q, \
    const unsigned char* k, \
    const unsigned char* v, \
    const unsigned* block_table, \
    const unsigned char* attn_or_mask, \
    const float* bias, \
    unsigned batch, \
    unsigned q_seq_len, \
    unsigned kv_seq_len, \
    unsigned num_heads, \
    unsigned num_kv_heads, \
    unsigned head_dim, \
    unsigned query_position_offset, \
    unsigned kv_position_offset, \
    unsigned sliding_window, \
    unsigned total_sequence_len, \
    unsigned mask_len, \
    unsigned bias_mode, \
    unsigned key_row_bytes, \
    unsigned base_key_row_bytes, \
    unsigned value_row_bytes, \
    unsigned block_count, \
    unsigned page_size_tokens, \
    unsigned format, \
    unsigned value_format, \
    unsigned physical_token_capacity, \
    const unsigned* decode_scalars

#define ANTFLY_FORWARD_ARGUMENTS \
    dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len, \
    num_heads, num_kv_heads, head_dim, query_position_offset, \
    kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, \
    key_row_bytes, base_key_row_bytes, value_row_bytes, block_count, \
    page_size_tokens, format, value_format, physical_token_capacity, decode_scalars

#ifdef ANTFLY_FLASH_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)bias;
    extern __shared__ __align__(16) unsigned char storage[];
    ANTFLY_FLASH_NAMESPACE::flash_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(attn_or_mask, ANTFLY_FORWARD_ARGUMENTS, storage);
}

#endif

#ifdef ANTFLY_FLASH_REFERENCE_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_REFERENCE_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)attn_or_mask;
    (void)bias;
    __shared__ unsigned shared_error;
    __shared__ float warp_sums[16];
    __shared__ unsigned shared_physical;
    __shared__ float shared_max;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    ANTFLY_FLASH_NAMESPACE::reference_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(
        ANTFLY_FORWARD_ARGUMENTS,
        &shared_error,
        warp_sums,
        &shared_physical,
        &shared_max,
        &shared_denom,
        &shared_alpha,
        &shared_beta);
}
#endif

#undef ANTFLY_FORWARD_ARGUMENTS
#undef ANTFLY_FLASH_ARGUMENTS
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_prefill_flash_sm89_e4b_hd512_global_f32_v1 plan_id=cuda/attention/prefill_flash/sm89/e4b/hd512/gqa8-kv2/page16/q2-8192-kv128k/swa0/f32q-f16kv-hmma
#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm89_e4b_hd512_global_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm89_e4b_hd512_global_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 8
#define ANTFLY_FLASH_KV_HEADS 2
#define ANTFLY_FLASH_HEAD_DIM 512
#define ANTFLY_FLASH_SLIDING_WINDOW 0
// Copyright 2026 Antfly, Inc.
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


// Runtime source supplies these phases before embedding the template.
// Typed SM89 paged-GQA Flash prefill: qualified E2B and opt-in E4B.
//
// The typed CUDA renderer supplies a unique namespace, one production entry
// point, head dimension, and attention policy before expanding this template.
// The standalone qualification wrapper uses the same template and additionally
// requests a scalar reference entry point, keeping qualification and runtime
// code byte-identical below the exported ABI.
//
// Candidate algorithm:
//   * one CTA owns one query head and 16 E2B or 64 E4B query rows;
//   * the 64-row schedule fetches its 16-key K and V tiles asynchronously,
//     each while the block computes on the other, and scores a key tile's
//     two halves on the two warps of a query group;
//   * tensor-core MMA computes F16 QK^T into F32 score accumulators;
//   * causal/SWA masking and online softmax are evaluated per query row;
//   * tile probabilities are rounded to F16 and tensor-core MMA computes PV;
//   * the output numerator and softmax denominator remain F32 across tiles.
//
// Supported contracts are deliberately narrow:
//   * SM89, batch=1, query heads=8, KV heads=1 (E2B) or 2 (E4B);
//   * E2B q512/q3 buckets; two-KV-head q2..8192 chunks through 128K on qualified SM12, 32K on SM89;
//   * sixteen query heads: q2..2048 chunks through 256K on SM12, 4K elsewhere;
//   * HD256 with sliding_window=512, or HD512 with global attention;
//   * contiguous F32 Q and paged F16 K/V, F32 output;
//   * 16-token pages, either null/identity or explicit page tables.
//
// The exported entry point uses the production 28-argument paged-GQA ABI. The
// candidate never calls a fallback. Optional/required routing is host-owned.

#include <cuda_fp16.h>
#include <mma.h>
#ifndef __CUDACC_RTC__
#include <stdint.h>
#include <stddef.h>
#include <math.h>
#endif

#ifndef ANTFLY_FLASH_NAMESPACE
#error "ANTFLY_FLASH_NAMESPACE must name a unique renderer-owned namespace"
#endif
#if !defined(ANTFLY_FLASH_KERNEL) && !defined(ANTFLY_FLASH_REFERENCE_KERNEL)
#error "Flash template requires a production or reference entry point"
#endif
#ifndef ANTFLY_FLASH_HEAD_DIM
#error "ANTFLY_FLASH_HEAD_DIM must be 256 or 512"
#endif
#ifndef ANTFLY_FLASH_SLIDING_WINDOW
#error "ANTFLY_FLASH_SLIDING_WINDOW must be 512 for HD256 or 0 for HD512"
#endif


#ifndef ANTFLY_FLASH_KV_HEADS
#define ANTFLY_FLASH_KV_HEADS 1
#endif
#ifndef ANTFLY_FLASH_QUERY_HEADS
#define ANTFLY_FLASH_QUERY_HEADS 8
#endif
using ANTFLY_FLASH_NAMESPACE = antfly_flash_common::Geometry<ANTFLY_FLASH_KV_HEADS, ANTFLY_FLASH_QUERY_HEADS>;

#define ANTFLY_FLASH_ARGUMENTS \
    float* dst, \
    const float* q, \
    const unsigned char* k, \
    const unsigned char* v, \
    const unsigned* block_table, \
    const unsigned char* attn_or_mask, \
    const float* bias, \
    unsigned batch, \
    unsigned q_seq_len, \
    unsigned kv_seq_len, \
    unsigned num_heads, \
    unsigned num_kv_heads, \
    unsigned head_dim, \
    unsigned query_position_offset, \
    unsigned kv_position_offset, \
    unsigned sliding_window, \
    unsigned total_sequence_len, \
    unsigned mask_len, \
    unsigned bias_mode, \
    unsigned key_row_bytes, \
    unsigned base_key_row_bytes, \
    unsigned value_row_bytes, \
    unsigned block_count, \
    unsigned page_size_tokens, \
    unsigned format, \
    unsigned value_format, \
    unsigned physical_token_capacity, \
    const unsigned* decode_scalars

#define ANTFLY_FORWARD_ARGUMENTS \
    dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len, \
    num_heads, num_kv_heads, head_dim, query_position_offset, \
    kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, \
    key_row_bytes, base_key_row_bytes, value_row_bytes, block_count, \
    page_size_tokens, format, value_format, physical_token_capacity, decode_scalars

#ifdef ANTFLY_FLASH_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)bias;
    extern __shared__ __align__(16) unsigned char storage[];
    ANTFLY_FLASH_NAMESPACE::flash_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(attn_or_mask, ANTFLY_FORWARD_ARGUMENTS, storage);
}

#endif

#ifdef ANTFLY_FLASH_REFERENCE_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_REFERENCE_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)attn_or_mask;
    (void)bias;
    __shared__ unsigned shared_error;
    __shared__ float warp_sums[16];
    __shared__ unsigned shared_physical;
    __shared__ float shared_max;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    ANTFLY_FLASH_NAMESPACE::reference_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(
        ANTFLY_FORWARD_ARGUMENTS,
        &shared_error,
        warp_sums,
        &shared_physical,
        &shared_max,
        &shared_denom,
        &shared_alpha,
        &shared_beta);
}
#endif

#undef ANTFLY_FORWARD_ARGUMENTS
#undef ANTFLY_FLASH_ARGUMENTS
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE

// Opt-in generated attention candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_gqa_attention_prefill_flash_sm121_q16_kv2_hd512_global_f32_v1 plan_id=cuda/attention/prefill_flash/sm121/hd512/gqa16-kv2/page16/q2-2048-kv4k/swa0/f32q-f16kv-hmma
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm121_q16_kv2_hd512_global_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm121_q16_kv2_hd512_global_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 16
#define ANTFLY_FLASH_KV_HEADS 2
#define ANTFLY_FLASH_HEAD_DIM 512
#define ANTFLY_FLASH_SLIDING_WINDOW 0
// Copyright 2026 Antfly, Inc.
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


// Runtime source supplies these phases before embedding the template.
// Typed SM89 paged-GQA Flash prefill: qualified E2B and opt-in E4B.
//
// The typed CUDA renderer supplies a unique namespace, one production entry
// point, head dimension, and attention policy before expanding this template.
// The standalone qualification wrapper uses the same template and additionally
// requests a scalar reference entry point, keeping qualification and runtime
// code byte-identical below the exported ABI.
//
// Candidate algorithm:
//   * one CTA owns one query head and 16 E2B or 64 E4B query rows;
//   * the 64-row schedule fetches its 16-key K and V tiles asynchronously,
//     each while the block computes on the other, and scores a key tile's
//     two halves on the two warps of a query group;
//   * tensor-core MMA computes F16 QK^T into F32 score accumulators;
//   * causal/SWA masking and online softmax are evaluated per query row;
//   * tile probabilities are rounded to F16 and tensor-core MMA computes PV;
//   * the output numerator and softmax denominator remain F32 across tiles.
//
// Supported contracts are deliberately narrow:
//   * SM89, batch=1, query heads=8, KV heads=1 (E2B) or 2 (E4B);
//   * E2B q512/q3 buckets; two-KV-head q2..8192 chunks through 128K on qualified SM12, 32K on SM89;
//   * sixteen query heads: q2..2048 chunks through 256K on SM12, 4K elsewhere;
//   * HD256 with sliding_window=512, or HD512 with global attention;
//   * contiguous F32 Q and paged F16 K/V, F32 output;
//   * 16-token pages, either null/identity or explicit page tables.
//
// The exported entry point uses the production 28-argument paged-GQA ABI. The
// candidate never calls a fallback. Optional/required routing is host-owned.

#include <cuda_fp16.h>
#include <mma.h>
#ifndef __CUDACC_RTC__
#include <stdint.h>
#include <stddef.h>
#include <math.h>
#endif

#ifndef ANTFLY_FLASH_NAMESPACE
#error "ANTFLY_FLASH_NAMESPACE must name a unique renderer-owned namespace"
#endif
#if !defined(ANTFLY_FLASH_KERNEL) && !defined(ANTFLY_FLASH_REFERENCE_KERNEL)
#error "Flash template requires a production or reference entry point"
#endif
#ifndef ANTFLY_FLASH_HEAD_DIM
#error "ANTFLY_FLASH_HEAD_DIM must be 256 or 512"
#endif
#ifndef ANTFLY_FLASH_SLIDING_WINDOW
#error "ANTFLY_FLASH_SLIDING_WINDOW must be 512 for HD256 or 0 for HD512"
#endif


#ifndef ANTFLY_FLASH_KV_HEADS
#define ANTFLY_FLASH_KV_HEADS 1
#endif
#ifndef ANTFLY_FLASH_QUERY_HEADS
#define ANTFLY_FLASH_QUERY_HEADS 8
#endif
using ANTFLY_FLASH_NAMESPACE = antfly_flash_common::Geometry<ANTFLY_FLASH_KV_HEADS, ANTFLY_FLASH_QUERY_HEADS>;

#define ANTFLY_FLASH_ARGUMENTS \
    float* dst, \
    const float* q, \
    const unsigned char* k, \
    const unsigned char* v, \
    const unsigned* block_table, \
    const unsigned char* attn_or_mask, \
    const float* bias, \
    unsigned batch, \
    unsigned q_seq_len, \
    unsigned kv_seq_len, \
    unsigned num_heads, \
    unsigned num_kv_heads, \
    unsigned head_dim, \
    unsigned query_position_offset, \
    unsigned kv_position_offset, \
    unsigned sliding_window, \
    unsigned total_sequence_len, \
    unsigned mask_len, \
    unsigned bias_mode, \
    unsigned key_row_bytes, \
    unsigned base_key_row_bytes, \
    unsigned value_row_bytes, \
    unsigned block_count, \
    unsigned page_size_tokens, \
    unsigned format, \
    unsigned value_format, \
    unsigned physical_token_capacity, \
    const unsigned* decode_scalars

#define ANTFLY_FORWARD_ARGUMENTS \
    dst, q, k, v, block_table, batch, q_seq_len, kv_seq_len, \
    num_heads, num_kv_heads, head_dim, query_position_offset, \
    kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, \
    key_row_bytes, base_key_row_bytes, value_row_bytes, block_count, \
    page_size_tokens, format, value_format, physical_token_capacity, decode_scalars

#ifdef ANTFLY_FLASH_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)bias;
    extern __shared__ __align__(16) unsigned char storage[];
    ANTFLY_FLASH_NAMESPACE::flash_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(attn_or_mask, ANTFLY_FORWARD_ARGUMENTS, storage);
}

#endif

#ifdef ANTFLY_FLASH_REFERENCE_KERNEL
extern "C" __global__ void
ANTFLY_FLASH_REFERENCE_KERNEL(
    ANTFLY_FLASH_ARGUMENTS
) {
    (void)attn_or_mask;
    (void)bias;
    __shared__ unsigned shared_error;
    __shared__ float warp_sums[16];
    __shared__ unsigned shared_physical;
    __shared__ float shared_max;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    ANTFLY_FLASH_NAMESPACE::reference_prefill_body<
        ANTFLY_FLASH_HEAD_DIM,
        ANTFLY_FLASH_SLIDING_WINDOW>(
        ANTFLY_FORWARD_ARGUMENTS,
        &shared_error,
        warp_sums,
        &shared_physical,
        &shared_max,
        &shared_denom,
        &shared_alpha,
        &shared_beta);
}
#endif

#undef ANTFLY_FORWARD_ARGUMENTS
#undef ANTFLY_FLASH_ARGUMENTS
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE
#endif
// quant-kernel-codegen:end generated CUDA attention kernels

// Read the device count during execution, including each graph replay.
__device__ __forceinline__ bool antfly_kv_suffix_start(const unsigned int* decode_scalars,
    unsigned int suffix_token_count, unsigned int fallback_total_token_count,
    unsigned int& token_start) {
    unsigned int total_token_count = fallback_total_token_count;
    if (decode_scalars != 0) total_token_count = decode_scalars[2];
    if (total_token_count < suffix_token_count) return false;
    token_start = total_token_count - suffix_token_count;
    return true;
}

// tile-codegen:begin kv.storage.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_kv_write_suffix_decode_scalars_f32(ANTFLY_CUDA_KV_SUFFIX_DENSE_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = suffix_token_count * row_width;
    if (idx >= total || suffix_token_count == 0u || row_width == 0u) return;
    unsigned int token_start;
    if (!antfly_kv_suffix_start(decode_scalars, suffix_token_count, fallback_total_token_count, token_start)) return;
    unsigned int dst_idx = token_start * row_width + idx;
    k_dst[dst_idx] = k_src[idx];
    v_dst[dst_idx] = v_src[idx];
}
// tile-codegen:end kv.storage.direct.1 family

__device__ __forceinline__ unsigned char antfly_tq_encode_polar4_scalar(float value) {
    float clipped = fminf(fmaxf(value, -1.0f), 1.0f);
    float scaled = roundf((clipped + 1.0f) * 7.5f);
    return (unsigned char)fminf(fmaxf(scaled, 0.0f), 15.0f);
}

__device__ __forceinline__ float antfly_tq_decode_polar4_scalar(unsigned char code) {
    return ((float)(code & 0x0fu) / 7.5f) - 1.0f;
}

__device__ __forceinline__ float antfly_tq_decode_polar4_at(const unsigned char* encoded, unsigned int value_index) {
    unsigned char packed = encoded[value_index >> 1];
    unsigned char code = (value_index & 1u) == 0u ? (packed & 0x0fu) : ((packed >> 4) & 0x0fu);
    return antfly_tq_decode_polar4_scalar(code);
}

__device__ __forceinline__ unsigned char antfly_tq_encode_turbo3_scalar(float value) {
    float clipped = fminf(fmaxf(value, -1.0f), 1.0f);
    float scaled = roundf((clipped + 1.0f) * 3.5f);
    return (unsigned char)fminf(fmaxf(scaled, 0.0f), 7.0f);
}

__device__ __forceinline__ float antfly_tq_decode_turbo3_scalar(unsigned char code) {
    return ((float)(code & 0x07u) / 3.5f) - 1.0f;
}

__device__ __forceinline__ unsigned char antfly_tq_get_packed3(const unsigned char* encoded, unsigned int value_index) {
    unsigned int bit_offset = value_index * 3u;
    unsigned int byte_index = bit_offset >> 3;
    unsigned int shift = bit_offset & 7u;
    unsigned int bits = ((unsigned int)encoded[byte_index]) >> shift;
    if (shift > 5u) bits |= ((unsigned int)encoded[byte_index + 1u]) << (8u - shift);
    return (unsigned char)(bits & 0x07u);
}

__device__ __forceinline__ float antfly_tq_decode_turbo3_at(const unsigned char* encoded, unsigned int value_index) {
    return antfly_tq_decode_turbo3_scalar(antfly_tq_get_packed3(encoded, value_index));
}

__device__ __forceinline__ unsigned char antfly_tq_packed3_byte(const float* src, unsigned int value_count, unsigned int byte_index) {
    unsigned char out = 0u;
    unsigned int first_bit = byte_index * 8u;
    for (unsigned int bit = 0u; bit < 8u; ++bit) {
        unsigned int global_bit = first_bit + bit;
        unsigned int value_index = global_bit / 3u;
        if (value_index >= value_count) continue;
        unsigned char code = antfly_tq_encode_turbo3_scalar(src[value_index]);
        unsigned int code_bit = global_bit - value_index * 3u;
        if (((code >> code_bit) & 1u) != 0u) out |= (unsigned char)(1u << bit);
    }
    return out;
}

__device__ __forceinline__ float antfly_tq_random_sign(unsigned int head, unsigned int projection, unsigned int dim) {
    unsigned long long x = ((unsigned long long)(head + 1u)) * 0x9e3779b97f4a7c15ull;
    x ^= ((unsigned long long)(projection + 1u)) * 0xbf58476d1ce4e5b9ull;
    x ^= ((unsigned long long)(dim + 1u)) * 0x94d049bb133111ebull;
    x ^= x >> 30;
    x *= 0xbf58476d1ce4e5b9ull;
    x ^= x >> 27;
    x *= 0x94d049bb133111ebull;
    x ^= x >> 31;
    return (x & 1ull) == 0ull ? 1.0f : -1.0f;
}

__device__ unsigned char antfly_tq_turbo3_residual_byte(
    const float* src,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int byte_index
) {
    unsigned char out = 0u;
    unsigned int first_bit = byte_index * 8u;
    unsigned int total_bits = num_kv_heads * 32u;
    for (unsigned int bit = 0u; bit < 8u; ++bit) {
        unsigned int bit_index = first_bit + bit;
        if (bit_index >= total_bits) continue;
        unsigned int kv_head = bit_index / 32u;
        unsigned int projection = bit_index - kv_head * 32u;
        unsigned int value_start = kv_head * head_dim;
        float projected_residual = 0.0f;
        for (unsigned int d = 0u; d < head_dim; ++d) {
            float decoded = antfly_tq_decode_turbo3_scalar(antfly_tq_encode_turbo3_scalar(src[value_start + d]));
            float residual = src[value_start + d] - decoded;
            projected_residual += antfly_tq_random_sign(kv_head, projection, d) * residual;
        }
        if (projected_residual >= 0.0f) out |= (unsigned char)(1u << bit);
    }
    return out;
}

// One warp holds the 32 query projections, one per lane. Their signs and
// scale are part of the stored Turbo3 representation.
__device__ __forceinline__ float tq_query_projection(const float* query, unsigned int head,
                                                     unsigned int projection, unsigned int dim) {
    float sum = 0.0f;
    for (unsigned int d = 0; d < dim; ++d)
        sum += antfly_tq_random_sign(head, projection, d) * query[d];
    return sum;
}

__device__ __forceinline__ float tq_warp_residual(float projection, unsigned int signs) {
    float sum = 0.0f;
    #pragma unroll
    for (unsigned int bit = 0; bit < 32; ++bit) {
        float term = __shfl_sync(0xffffffffu, projection, bit);
        sum += ((signs >> bit) & 1u) ? term : -term;
    }
    return sum * (0.125f / 32.0f);
}

__device__ float antfly_tq_turbo3_projected_residual_score(
    const float* projected_query,
    const unsigned char* residual_sketch,
    unsigned int kv_head
) {
    float acc = 0.0f;
    for (unsigned int projection = 0u; projection < 32u; ++projection) {
        unsigned int bit_index = kv_head * 32u + projection;
        unsigned char packed = residual_sketch[bit_index >> 3];
        float residual_sign = ((packed >> (bit_index & 7u)) & 1u) != 0u ? 1.0f : -1.0f;
        acc += residual_sign * projected_query[projection];
    }
    return acc / 32.0f;
}

__device__ constexpr size_t tq_row_offset(unsigned int physical_token, unsigned int row_bytes) {
    return (size_t)physical_token * row_bytes;
}
static_assert(tq_row_offset(1u << 20, 4096u) == (1ull << 32), "KV row addresses span the full allocation");

__device__ __forceinline__ unsigned int antfly_tq_physical_token(
    unsigned int logical_token,
    const unsigned int* block_table,
    unsigned int block_count,
    unsigned int page_size_tokens,
    unsigned int physical_token_capacity
) {
    unsigned long long physical = (unsigned long long)logical_token;
    if (block_table != 0 && block_count != 0u && page_size_tokens != 0u) {
        unsigned int block_index = logical_token / page_size_tokens;
        if (block_index >= block_count) return 0xffffffffu;
        unsigned int token_offset = logical_token - block_index * page_size_tokens;
        const unsigned long long physical_block = (unsigned long long)block_table[block_index];
        physical = physical_block * (unsigned long long)page_size_tokens +
            (unsigned long long)token_offset;
    }
    if (physical > 0xffffffffull ||
        physical >= (unsigned long long)physical_token_capacity) return 0xffffffffu;
    return (unsigned int)physical;
}

// Validate the two supported page-addressing contracts before a raw-F16 GQA
// prefill kernel starts writing output:
//   identity: (block_table == null, block_count == 0)
//   explicit: (block_table != null, block_count != 0)
// Device KV allocations contain complete pages, so both modes retain that
// invariant. Identity translation additionally needs every logical token to
// fit directly in the physical allocation; explicit translation is bounded
// by the number of logical blocks and antfly_tq_physical_token validates each
// mapped physical token.
__device__ __forceinline__ bool antfly_tq_f16_prefill_page_layout_valid(
    unsigned int kv_seq_len,
    const unsigned int* block_table,
    unsigned int block_count,
    unsigned int page_size_tokens,
    unsigned int physical_token_capacity
) {
    if (kv_seq_len == 0u || page_size_tokens == 0u) return false;
    const bool table_present = block_table != 0;
    const bool count_present = block_count != 0u;
    if (table_present != count_present) return false;
    if (physical_token_capacity == 0u ||
        physical_token_capacity % page_size_tokens != 0u) return false;
    if (!table_present) return physical_token_capacity >= kv_seq_len;
    if (physical_token_capacity < page_size_tokens) return false;
    const unsigned int required_blocks = kv_seq_len / page_size_tokens +
        (kv_seq_len % page_size_tokens != 0u ? 1u : 0u);
    return block_count >= required_blocks;
}

__device__ __forceinline__ void antfly_tq_store_f32_byte(unsigned char* dst, float value, unsigned int byte) {
    const unsigned char* src = reinterpret_cast<const unsigned char*>(&value);
    dst[byte] = src[byte];
}

__device__ __forceinline__ float antfly_tq_load_f32_bytes(const unsigned char* src) {
    unsigned int bits =
        ((unsigned int)src[0]) |
        ((unsigned int)src[1] << 8) |
        ((unsigned int)src[2] << 16) |
        ((unsigned int)src[3] << 24);
    return __uint_as_float(bits);
}

__device__ __forceinline__ void antfly_tq_store_f16_byte(unsigned char* dst, float value, unsigned int byte) {
    unsigned short raw = __half_as_ushort(__float2half_rn(value));
    dst[byte] = byte == 0u ? (unsigned char)(raw & 0xffu) : (unsigned char)(raw >> 8);
}

__device__ __forceinline__ float antfly_tq_f16_value(const unsigned char* row, unsigned int value_index) {
    const unsigned char* src = row + value_index * 2u;
    unsigned short raw = (unsigned short)src[0] | ((unsigned short)src[1] << 8);
    return __half2float(__ushort_as_half(raw));
}

__device__ float antfly_tq_int8_head_scale(const float* src_head, unsigned int head_dim) {
    float max_abs = 0.0f;
    for (unsigned int d = 0u; d < head_dim; ++d) {
        max_abs = fmaxf(max_abs, fabsf(src_head[d]));
    }
    return max_abs == 0.0f ? 1.0f : max_abs / 127.0f;
}

__device__ __forceinline__ float antfly_tq_value_int8_per_head(
    const unsigned char* row,
    unsigned int kv_head,
    unsigned int lane,
    unsigned int head_dim
) {
    unsigned int head_stride = head_dim + 4u;
    const unsigned char* head = row + kv_head * head_stride;
    float scale = antfly_tq_load_f32_bytes(head);
    signed char q = (signed char)head[4u + lane];
    return (float)q * scale;
}

__device__ float antfly_tq_int4_group_scale(const float* src, unsigned int count) {
    float max_abs = 0.0f;
    for (unsigned int d = 0u; d < count; ++d) {
        max_abs = fmaxf(max_abs, fabsf(src[d]));
    }
    return max_abs == 0.0f ? 1.0f : max_abs / 7.0f;
}

__device__ __forceinline__ signed char antfly_tq_sign_extend_i4(unsigned char value) {
    unsigned char nibble = value & 0x0fu;
    return (signed char)((nibble & 0x08u) != 0u ? (nibble | 0xf0u) : nibble);
}

__device__ __forceinline__ float antfly_tq_value_int4_group(
    const unsigned char* row,
    unsigned int value_index
) {
    const unsigned int group_size = 32u;
    const unsigned int group_bytes = 18u;
    unsigned int group = value_index / group_size;
    unsigned int lane = value_index - group * group_size;
    const unsigned char* group_row = row + group * group_bytes;
    float scale = antfly_tq_f16_value(group_row, 0u);
    unsigned char packed = group_row[2u + (lane >> 1)];
    unsigned char nibble = (lane & 1u) == 0u ? (packed & 0x0fu) : ((packed >> 4) & 0x0fu);
    return (float)antfly_tq_sign_extend_i4(nibble) * scale;
}

__device__ __forceinline__ float antfly_tq_value_at(
    const unsigned char* row,
    unsigned int kv_head,
    unsigned int lane,
    unsigned int head_dim,
    unsigned int value_format
) {
    unsigned int value_index = kv_head * head_dim + lane;
    if (value_format == 0u) return reinterpret_cast<const float*>(row)[value_index];
    if (value_format == 1u) return antfly_tq_value_int8_per_head(row, kv_head, lane, head_dim);
    if (value_format == 2u) return antfly_tq_f16_value(row, value_index);
    if (value_format == 3u) return antfly_tq_value_int4_group(row, value_index);
    return 0.0f;
}

// tile-codegen:begin kv.storage.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_kv_write_suffix_turboquant_f32(ANTFLY_CUDA_KV_SUFFIX_TQ_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (suffix_token_count == 0u || row_width == 0u || key_row_bytes == 0u || base_key_row_bytes == 0u || value_row_bytes == 0u) return;
    unsigned int token_start;
    if (!antfly_kv_suffix_start(decode_scalars, suffix_token_count, fallback_total_token_count, token_start)) return;

    unsigned int key_total = suffix_token_count * key_row_bytes;
    if (idx < key_total) {
        unsigned int token = idx / key_row_bytes;
        unsigned int byte = idx - token * key_row_bytes;
        const float* src_row = k_src + token * row_width;
        unsigned int physical_token = antfly_tq_physical_token(token_start + token, block_table, block_count, page_size_tokens, physical_token_capacity);
        if (physical_token == 0xffffffffu) return;
        unsigned char* dst_row = k_dst + tq_row_offset(physical_token, key_row_bytes);
        if (format == 0u) {
            unsigned int value_index = byte * 2u;
            unsigned char lo = value_index < row_width ? antfly_tq_encode_polar4_scalar(src_row[value_index]) : 0u;
            unsigned char hi = (value_index + 1u) < row_width ? antfly_tq_encode_polar4_scalar(src_row[value_index + 1u]) : 0u;
            dst_row[byte] = lo | (unsigned char)(hi << 4);
        } else if (format == 1u) {
            if (byte < base_key_row_bytes) {
                dst_row[byte] = antfly_tq_packed3_byte(src_row, row_width, byte);
            } else {
                dst_row[byte] = antfly_tq_turbo3_residual_byte(src_row, num_kv_heads, head_dim, byte - base_key_row_bytes);
            }
        } else if (format == 2u) {
            unsigned int value_index = byte >> 1;
            if (value_index < row_width) antfly_tq_store_f16_byte(dst_row + value_index * 2u, src_row[value_index], byte & 1u);
        }
    }

    unsigned int value_total = suffix_token_count * (value_format == 0u ? row_width : value_row_bytes);
    if (idx < value_total) {
        unsigned int token;
        unsigned int lane_or_byte;
        if (value_format == 0u) {
            token = idx / row_width;
            lane_or_byte = idx - token * row_width;
        } else {
            token = idx / value_row_bytes;
            lane_or_byte = idx - token * value_row_bytes;
        }
        unsigned int physical_token = antfly_tq_physical_token(token_start + token, block_table, block_count, page_size_tokens, physical_token_capacity);
        if (physical_token == 0xffffffffu) return;
        const float* src_row = v_src + token * row_width;
        unsigned char* dst_row = v_dst + tq_row_offset(physical_token, value_row_bytes);
        if (value_format == 0u) {
            reinterpret_cast<float*>(dst_row)[lane_or_byte] = src_row[lane_or_byte];
        } else if (value_format == 1u) {
            unsigned int head_stride = head_dim + 4u;
            unsigned int kv_head = lane_or_byte / head_stride;
            unsigned int head_byte = lane_or_byte - kv_head * head_stride;
            if (kv_head >= num_kv_heads) return;
            const float* src_head = src_row + kv_head * head_dim;
            float scale = antfly_tq_int8_head_scale(src_head, head_dim);
            if (head_byte < 4u) {
                antfly_tq_store_f32_byte(dst_row + kv_head * head_stride, scale, head_byte);
            } else {
                unsigned int lane = head_byte - 4u;
                if (lane >= head_dim) return;
                float scaled = roundf(src_head[lane] / scale);
                scaled = fminf(fmaxf(scaled, -127.0f), 127.0f);
                signed char q = (signed char)scaled;
                dst_row[kv_head * head_stride + 4u + lane] = (unsigned char)q;
            }
        } else if (value_format == 2u) {
            unsigned int value_index = lane_or_byte >> 1;
            if (value_index < row_width) antfly_tq_store_f16_byte(dst_row + value_index * 2u, src_row[value_index], lane_or_byte & 1u);
        } else if (value_format == 3u) {
            const unsigned int group_size = 32u;
            const unsigned int group_bytes = 18u;
            unsigned int group = lane_or_byte / group_bytes;
            unsigned int group_byte = lane_or_byte - group * group_bytes;
            unsigned int value_start = group * group_size;
            if (value_start >= row_width) return;
            unsigned int remaining = row_width - value_start;
            if (remaining > group_size) remaining = group_size;
            const float* src_group = src_row + value_start;
            float scale_f32 = antfly_tq_int4_group_scale(src_group, remaining);
            if (group_byte < 2u) {
                antfly_tq_store_f16_byte(dst_row + group * group_bytes, scale_f32, group_byte);
            } else {
                unsigned int pair = (group_byte - 2u) * 2u;
                if (pair >= group_size) return;
                float inv_scale = 1.0f / scale_f32;
                float lo_f = pair < remaining ? roundf(src_group[pair] * inv_scale) : 0.0f;
                float hi_f = (pair + 1u) < remaining ? roundf(src_group[pair + 1u] * inv_scale) : 0.0f;
                lo_f = fminf(fmaxf(lo_f, -7.0f), 7.0f);
                hi_f = fminf(fmaxf(hi_f, -7.0f), 7.0f);
                signed char lo_i = (signed char)lo_f;
                signed char hi_i = (signed char)hi_f;
                dst_row[group * group_bytes + group_byte] =
                    ((unsigned char)lo_i & 0x0fu) | (unsigned char)(((unsigned char)hi_i & 0x0fu) << 4);
            }
        }
    }
}
// tile-codegen:end kv.storage.direct.2 family

__device__ __forceinline__ void antfly_tq_fast_online_impl(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS,
    unsigned int lane, unsigned int q_base, unsigned int kv_head,
    unsigned int key_start, unsigned int key_end) {
    const float neg_inf = -3.402823466e+38f;
    __shared__ float warp_sums[16];
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
#include "../kernels/tq_scalar_online.cuh"

    if (lane < head_dim) {
        unsigned int out_idx = q_base + lane;
        dst[out_idx] = shared_denom > 0.0f ? acc / shared_denom : 0.0f;
    }
}

// tile-codegen:begin attention.direct.9 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_fast_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }

    unsigned int lane = threadIdx.x;
    unsigned int head = blockIdx.x;
    if (batch != 1u ||
        q_seq_len != 1u ||
        mask_len != 0u ||
        bias_mode != 0u ||
        (format != 0u && format != 2u) ||
        base_key_row_bytes != key_row_bytes ||
        head >= num_heads ||
        head_dim > 512u ||
        (head_dim & 31u) != 0u ||
        blockDim.x < head_dim ||
        num_kv_heads == 0u ||
        (num_heads % num_kv_heads) != 0u ||
        key_row_bytes == 0u ||
        value_row_bytes == 0u) return;

    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    unsigned int query_pos = query_position_offset;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }

    unsigned int heads_per_group = num_heads / num_kv_heads;
    unsigned int kv_head = head / heads_per_group;
    unsigned int q_base = head * head_dim;
    antfly_tq_fast_online_impl(dst, q, k, v, block_table, attn_or_mask, bias, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, key_row_bytes, base_key_row_bytes, value_row_bytes, block_count, page_size_tokens, format, value_format, physical_token_capacity, decode_scalars, lane, q_base, kv_head, key_start, key_end);
}
// tile-codegen:end attention.direct.9 family

// tile-codegen:begin attention.gqa_decode_wide.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_wide_f32(
    ANTFLY_CUDA_PAGED_ATTENTION_PARAMS
) {
    (void)attn_or_mask;
    (void)bias;
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    (void)total_sequence_len;

    const unsigned int kChunkKeys = 2048u;
    __shared__ float scores[2048];
    __shared__ unsigned int rows[2048];
    __shared__ float query[512];
    __shared__ float parts[1024];
    __shared__ float warp_max[32];
    __shared__ float warp_sum[32];
    const unsigned int tid = threadIdx.x, threads = blockDim.x;
    const unsigned int lane = tid & 31u, warp = tid >> 5u, warps = threads >> 5u;
    const unsigned int head = blockIdx.x;
    if (batch != 1u ||
        q_seq_len != 1u ||
        mask_len != 0u ||
        bias_mode != 0u ||
        head >= num_heads ||
        head_dim > 512u ||
        (head_dim & 31u) != 0u ||
        threads < head_dim ||
        threads > 1024u ||
        (threads & 31u) != 0u ||
        num_kv_heads == 0u ||
        (num_heads % num_kv_heads) != 0u ||
        (format != 0u && format != 2u) ||
        base_key_row_bytes != key_row_bytes ||
        key_row_bytes == 0u ||
        value_row_bytes == 0u) return;

    const unsigned int query_pos = query_position_offset;
    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
    const unsigned int kv_head = head / (num_heads / num_kv_heads);
    const unsigned int kv_base = kv_head * head_dim;
    const unsigned int q_base = head * head_dim;
    const float scale = rsqrtf((float)head_dim);
    // Value accumulation: a group of head_dim threads owns every groups-th key.
    const unsigned int groups = threads / head_dim;
    const unsigned int group = tid / head_dim;
    const unsigned int dim = tid - group * head_dim;
    if (tid < head_dim) query[tid] = q[q_base + tid];
    float acc = 0.0f;
    float denom = 0.0f;
    float best = -3.402823466e+38f;
    __syncthreads();
    for (unsigned int chunk = key_start; chunk < key_end; chunk += kChunkKeys) {
        const unsigned int left = key_end - chunk;
        const unsigned int count = left < kChunkKeys ? left : kChunkKeys;
        float local = -3.402823466e+38f;
        for (unsigned int i = warp; i < count; i += warps) {
            const unsigned int row = antfly_tq_physical_token(chunk + i, block_table, block_count, page_size_tokens, physical_token_capacity);
            if (lane == 0u) rows[i] = row;
            if (row == 0xffffffffu) continue;
            const unsigned char* key = k + tq_row_offset(row, key_row_bytes);
            float dot = 0.0f;
            if (format == 0u) {
                for (unsigned int d = lane; d < head_dim; d += 32u) dot += query[d] * antfly_tq_decode_polar4_at(key, kv_base + d);
            } else {
                for (unsigned int d = lane; d < head_dim; d += 32u) dot += query[d] * antfly_tq_f16_value(key, kv_base + d);
            }
            dot = antfly_device_warp_reduce_sum_f32(dot) * scale;
            if (lane == 0u) scores[i] = dot;
            local = fmaxf(local, dot);
        }
        if (lane == 0u) warp_max[warp] = local;
        __syncthreads();
        float chunk_best = warp_max[0];
        for (unsigned int w = 1u; w < warps; ++w) chunk_best = fmaxf(chunk_best, warp_max[w]);
        float sum = 0.0f;
        for (unsigned int i = tid; i < count; i += threads) {
            const float weight = rows[i] == 0xffffffffu ? 0.0f : expf(scores[i] - chunk_best);
            scores[i] = weight;
            sum += weight;
        }
        sum = antfly_device_warp_reduce_sum_f32(sum);
        if (lane == 0u) warp_sum[warp] = sum;
        __syncthreads();
        float chunk_sum = 0.0f;
        for (unsigned int w = 0u; w < warps; ++w) chunk_sum += warp_sum[w];
        float part = 0.0f;
        if (group < groups) {
            for (unsigned int i = group; i < count; i += groups) {
                const unsigned int row = rows[i];
                if (row != 0xffffffffu) part += scores[i] * antfly_tq_value_at(v + tq_row_offset(row, value_row_bytes), kv_head, dim, head_dim, value_format);
            }
        }
        const float next = fmaxf(best, chunk_best);
        const float carry = expf(best - next);
        const float join = expf(chunk_best - next);
        acc = acc * carry + part * join;
        denom = denom * carry + chunk_sum * join;
        best = next;
        __syncthreads();
    }
    parts[tid] = acc;
    __syncthreads();
    if (tid < head_dim) {
        float total = 0.0f;
        for (unsigned int g = 0u; g < groups; ++g) total += parts[g * head_dim + tid];
        dst[q_base + tid] = denom > 0.0f ? total / denom : 0.0f;
    }
}
// tile-codegen:end attention.gqa_decode_wide.1 family
// tile-codegen:begin attention.decode_shared_cuda.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
struct AntflyDecodeParams {
    unsigned int kv_len, heads, kv_heads, head_dim;
    unsigned int key_row, value_row, page_size, page_unit;
    unsigned int window, chunks;
    float scale;
    unsigned int device_len;
    unsigned int group_heads, reserved0, reserved1, reserved2;
};
static __device__ __forceinline__ float antfly_dw_exp(float x) {
    if (x < -87.3f) { return 0.0f; }
    const float xc = min(max(x, -87.3f), 88.37f);
    const float n = floor(__fmaf_rn(xc, 1.44269504088896341f, 0.5f));
    const float r = __fmaf_rn(n, 2.12194440e-4f, __fmaf_rn(n, -0.693359375f, xc));
    float p = 1.9875691500e-4f;
    p = __fmaf_rn(p, r, 1.3981999507e-3f);
    p = __fmaf_rn(p, r, 8.3334519073e-3f);
    p = __fmaf_rn(p, r, 4.1665795894e-2f);
    p = __fmaf_rn(p, r, 1.6666665459e-1f);
    p = __fmaf_rn(p, r, 5.0000001201e-1f);
    const float y = __fadd_rn(__fmaf_rn(__fmul_rn(p, r), r, r), 1.0f);
    const float scale = __int_as_float((((int)n) + 127) << 23);
    return __fmul_rn(y, scale);
}
static __device__ __forceinline__ unsigned int antfly_dw_row(const unsigned int *pages, const AntflyDecodeParams &p, unsigned int j) {
    if (p.page_size == 0u) return j;
    const unsigned int entry = pages[j / p.page_size];
    const unsigned int base = p.page_unit == 0u ? entry * p.page_size : entry;
    return base + j % p.page_size;
}
extern "C" __global__ void __launch_bounds__(256) antfly_decode_attention_f16_partial(const float *__restrict__ q, const unsigned short *__restrict__ k, const unsigned short *__restrict__ v,
    const unsigned int *__restrict__ pages, float *out, float *scratch, const unsigned int *__restrict__ steps, AntflyDecodeParams p) {
    __shared__ float sq[512];
    __shared__ float sp[128];
    __shared__ unsigned int kr[128];
    __shared__ float lanes[8];
    const unsigned int chunk = blockIdx.x, h0 = blockIdx.y * p.group_heads, tid = threadIdx.x;
    const unsigned int hd = p.head_dim;
    const unsigned int hg = p.group_heads;
    const unsigned int g = h0 / (p.heads / p.kv_heads); const unsigned int kv_len = p.device_len != 0u ? steps[2] : p.kv_len;
    const unsigned int lo = (p.window != 0u && kv_len > p.window) ? kv_len - p.window : 0u;
    const unsigned int begin = max(chunk * 128u, lo);
    const unsigned int end = min((chunk + 1u) * 128u, kv_len);
    const unsigned int n = end > begin ? end - begin : 0u;
    for (unsigned int e = tid; e < hg * hd; e += 256u) { sq[e] = q[h0 * hd + e]; }
    __syncthreads();
    { const unsigned int lane = tid & 31u; const unsigned int warp = tid >> 5;
      const unsigned int kl = min(32u, max(2u, hd / 64u)); const unsigned int key_sub = lane / kl; const unsigned int sl = lane % kl; const unsigned int per = 32u / kl;
      for (unsigned int first = warp * per; first < n; first += 8u * per) {
        const unsigned int slot = first + key_sub;
        float s[1]; for (unsigned int hh = 0u; hh < 1u; ++hh) {  s[hh] = 0.0f; }
        unsigned int kr_keep = 0u;
        if (slot < n) {
          const unsigned int kr_row = antfly_dw_row(pages, p, begin + slot); const unsigned int kb = kr_row * p.key_row + g * hd;
          kr_keep = kr_row;
          for (unsigned int quad = sl; quad < hd / 4u; quad += kl) { const unsigned int e = quad * 4u; const uint2 k4_raw = *reinterpret_cast<const uint2 *>(k + kb + e); const float2 k4_lo = __half22float2(*reinterpret_cast<const __half2 *>(&k4_raw.x)); const float2 k4_hi = __half22float2(*reinterpret_cast<const __half2 *>(&k4_raw.y)); const float4 k4 = make_float4(k4_lo.x, k4_lo.y, k4_hi.x, k4_hi.y); for (unsigned int hh = 0u; hh < hg; ++hh) { const unsigned int qe = hh * hd + e; s[hh] = __fmaf_rn(sq[qe], k4.x, s[hh]); s[hh] = __fmaf_rn(sq[qe + 1u], k4.y, s[hh]); s[hh] = __fmaf_rn(sq[qe + 2u], k4.z, s[hh]); s[hh] = __fmaf_rn(sq[qe + 3u], k4.w, s[hh]); } }
        }
        for (unsigned int hh = 0u; hh < hg; ++hh) {
          for (unsigned int off = kl >> 1; off > 0u; off >>= 1) s[hh] = __fadd_rn(s[hh], __shfl_xor_sync(0xffffffffu, s[hh], off));
          if (sl == 0u && slot < n) sp[hh * 128u + slot] = __fmul_rn(s[hh], p.scale);
        }
        if (sl == 0u && slot < n) kr[slot] = kr_keep;
      }
    }

    __syncthreads();
    float cmx[1];
    float csm[1];
    for (unsigned int hh = 0u; hh < hg; ++hh) {
    float local_max = (-0x1.fffffep+127f);
    for (unsigned int slot = tid; slot < n; slot += 256u) {
        local_max = fmaxf(local_max, sp[hh * 128u + slot]);
    }
    { float v = local_max;
      v = fmaxf(v, __shfl_xor_sync(0xffffffffu, v, 16));
      v = fmaxf(v, __shfl_xor_sync(0xffffffffu, v, 8));
      v = fmaxf(v, __shfl_xor_sync(0xffffffffu, v, 4));
      v = fmaxf(v, __shfl_xor_sync(0xffffffffu, v, 2));
      v = fmaxf(v, __shfl_xor_sync(0xffffffffu, v, 1));
      if ((tid & 31u) == 0u) lanes[tid >> 5] = v; }
    __syncthreads();
    float chunk_max = lanes[0];
    for (unsigned int w = 1u; w < 8u; ++w) { chunk_max = fmaxf(chunk_max, lanes[w]); }
    __syncthreads();

    cmx[hh] = chunk_max;
    float local_sum = 0.0f;
    for (unsigned int slot = tid; slot < n; slot += 256u) {
        const float pe = antfly_dw_exp(__fsub_rn(sp[hh * 128u + slot], chunk_max));
        sp[hh * 128u + slot] = pe;
        local_sum = __fadd_rn(local_sum, pe);
    }
    { float v = local_sum;
      v = __fadd_rn(v, __shfl_xor_sync(0xffffffffu, v, 16));
      v = __fadd_rn(v, __shfl_xor_sync(0xffffffffu, v, 8));
      v = __fadd_rn(v, __shfl_xor_sync(0xffffffffu, v, 4));
      v = __fadd_rn(v, __shfl_xor_sync(0xffffffffu, v, 2));
      v = __fadd_rn(v, __shfl_xor_sync(0xffffffffu, v, 1));
      if ((tid & 31u) == 0u) lanes[tid >> 5] = v; }
    __syncthreads();
    float chunk_sum = lanes[0];
    for (unsigned int w = 1u; w < 8u; ++w) { chunk_sum = __fadd_rn(chunk_sum, lanes[w]); }
    __syncthreads();

    csm[hh] = chunk_sum;
    }
    const unsigned int blocks = hd / 4u;
    const unsigned int groups = 256u / blocks;
    const unsigned int blk = tid / groups;
    const unsigned int grp = tid % groups;
    const unsigned int e0 = blk * 4u;
    float acc[4];
    for (unsigned int i = 0u; i < 4u; ++i) acc[i] = 0.0f;
    unsigned int value_slot = grp;
    for (; value_slot + 3u * groups < n; value_slot += 4u * groups) {
        const unsigned int vb0 = kr[value_slot + 0u * groups] * p.value_row + g * hd + e0; const uint2 v4_0_raw = *reinterpret_cast<const uint2 *>(v + vb0); const float2 v4_0_lo = __half22float2(*reinterpret_cast<const __half2 *>(&v4_0_raw.x)); const float2 v4_0_hi = __half22float2(*reinterpret_cast<const __half2 *>(&v4_0_raw.y)); const float4 v4_0 = make_float4(v4_0_lo.x, v4_0_lo.y, v4_0_hi.x, v4_0_hi.y);
        const unsigned int vb1 = kr[value_slot + 1u * groups] * p.value_row + g * hd + e0; const uint2 v4_1_raw = *reinterpret_cast<const uint2 *>(v + vb1); const float2 v4_1_lo = __half22float2(*reinterpret_cast<const __half2 *>(&v4_1_raw.x)); const float2 v4_1_hi = __half22float2(*reinterpret_cast<const __half2 *>(&v4_1_raw.y)); const float4 v4_1 = make_float4(v4_1_lo.x, v4_1_lo.y, v4_1_hi.x, v4_1_hi.y);
        const unsigned int vb2 = kr[value_slot + 2u * groups] * p.value_row + g * hd + e0; const uint2 v4_2_raw = *reinterpret_cast<const uint2 *>(v + vb2); const float2 v4_2_lo = __half22float2(*reinterpret_cast<const __half2 *>(&v4_2_raw.x)); const float2 v4_2_hi = __half22float2(*reinterpret_cast<const __half2 *>(&v4_2_raw.y)); const float4 v4_2 = make_float4(v4_2_lo.x, v4_2_lo.y, v4_2_hi.x, v4_2_hi.y);
        const unsigned int vb3 = kr[value_slot + 3u * groups] * p.value_row + g * hd + e0; const uint2 v4_3_raw = *reinterpret_cast<const uint2 *>(v + vb3); const float2 v4_3_lo = __half22float2(*reinterpret_cast<const __half2 *>(&v4_3_raw.x)); const float2 v4_3_hi = __half22float2(*reinterpret_cast<const __half2 *>(&v4_3_raw.y)); const float4 v4_3 = make_float4(v4_3_lo.x, v4_3_lo.y, v4_3_hi.x, v4_3_hi.y);
        for (unsigned int hh = 0u; hh < hg; ++hh) {
            const float w0 = sp[hh * 128u + value_slot + 0u * groups];
            acc[hh * 4u + 0u] = __fmaf_rn(w0, v4_0.x, acc[hh * 4u + 0u]);
            acc[hh * 4u + 1u] = __fmaf_rn(w0, v4_0.y, acc[hh * 4u + 1u]);
            acc[hh * 4u + 2u] = __fmaf_rn(w0, v4_0.z, acc[hh * 4u + 2u]);
            acc[hh * 4u + 3u] = __fmaf_rn(w0, v4_0.w, acc[hh * 4u + 3u]);
            const float w1 = sp[hh * 128u + value_slot + 1u * groups];
            acc[hh * 4u + 0u] = __fmaf_rn(w1, v4_1.x, acc[hh * 4u + 0u]);
            acc[hh * 4u + 1u] = __fmaf_rn(w1, v4_1.y, acc[hh * 4u + 1u]);
            acc[hh * 4u + 2u] = __fmaf_rn(w1, v4_1.z, acc[hh * 4u + 2u]);
            acc[hh * 4u + 3u] = __fmaf_rn(w1, v4_1.w, acc[hh * 4u + 3u]);
            const float w2 = sp[hh * 128u + value_slot + 2u * groups];
            acc[hh * 4u + 0u] = __fmaf_rn(w2, v4_2.x, acc[hh * 4u + 0u]);
            acc[hh * 4u + 1u] = __fmaf_rn(w2, v4_2.y, acc[hh * 4u + 1u]);
            acc[hh * 4u + 2u] = __fmaf_rn(w2, v4_2.z, acc[hh * 4u + 2u]);
            acc[hh * 4u + 3u] = __fmaf_rn(w2, v4_2.w, acc[hh * 4u + 3u]);
            const float w3 = sp[hh * 128u + value_slot + 3u * groups];
            acc[hh * 4u + 0u] = __fmaf_rn(w3, v4_3.x, acc[hh * 4u + 0u]);
            acc[hh * 4u + 1u] = __fmaf_rn(w3, v4_3.y, acc[hh * 4u + 1u]);
            acc[hh * 4u + 2u] = __fmaf_rn(w3, v4_3.z, acc[hh * 4u + 2u]);
            acc[hh * 4u + 3u] = __fmaf_rn(w3, v4_3.w, acc[hh * 4u + 3u]);
        }
    }
    for (unsigned int slot = value_slot; slot < n; slot += groups) {
        const unsigned int vb = kr[slot] * p.value_row + g * hd + e0;
        const uint2 v4_raw = *reinterpret_cast<const uint2 *>(v + vb); const float2 v4_lo = __half22float2(*reinterpret_cast<const __half2 *>(&v4_raw.x)); const float2 v4_hi = __half22float2(*reinterpret_cast<const __half2 *>(&v4_raw.y)); const float4 v4 = make_float4(v4_lo.x, v4_lo.y, v4_hi.x, v4_hi.y);
        for (unsigned int hh = 0u; hh < hg; ++hh) {
            const float w = sp[hh * 128u + slot];
            acc[hh * 4u + 0u] = __fmaf_rn(w, v4.x, acc[hh * 4u + 0u]);
            acc[hh * 4u + 1u] = __fmaf_rn(w, v4.y, acc[hh * 4u + 1u]);
            acc[hh * 4u + 2u] = __fmaf_rn(w, v4.z, acc[hh * 4u + 2u]);
            acc[hh * 4u + 3u] = __fmaf_rn(w, v4.w, acc[hh * 4u + 3u]);
        }
    }
    for (unsigned int hh = 0u; hh < hg; ++hh) { for (unsigned int off = groups >> 1; off > 0u; off >>= 1) { acc[hh * 4u + 0u] = __fadd_rn(acc[hh * 4u + 0u], __shfl_xor_sync(0xffffffffu, acc[hh * 4u + 0u], off)); acc[hh * 4u + 1u] = __fadd_rn(acc[hh * 4u + 1u], __shfl_xor_sync(0xffffffffu, acc[hh * 4u + 1u], off)); acc[hh * 4u + 2u] = __fadd_rn(acc[hh * 4u + 2u], __shfl_xor_sync(0xffffffffu, acc[hh * 4u + 2u], off)); acc[hh * 4u + 3u] = __fadd_rn(acc[hh * 4u + 3u], __shfl_xor_sync(0xffffffffu, acc[hh * 4u + 3u], off)); } }
    if (grp == 0u) {
        for (unsigned int hh = 0u; hh < hg; ++hh) {
            const unsigned int h = h0 + hh;
            if (p.chunks <= 1u) {
                out[h * hd + e0 + 0u] = __fdiv_rn(acc[hh * 4u + 0u], csm[hh]);
                out[h * hd + e0 + 1u] = __fdiv_rn(acc[hh * 4u + 1u], csm[hh]);
                out[h * hd + e0 + 2u] = __fdiv_rn(acc[hh * 4u + 2u], csm[hh]);
                out[h * hd + e0 + 3u] = __fdiv_rn(acc[hh * 4u + 3u], csm[hh]);
            } else {
                const unsigned int sb = (h * p.chunks + chunk) * (hd + 2u) + e0;
                scratch[sb + 0u] = acc[hh * 4u + 0u];
                scratch[sb + 1u] = acc[hh * 4u + 1u];
                scratch[sb + 2u] = acc[hh * 4u + 2u];
                scratch[sb + 3u] = acc[hh * 4u + 3u];
            }
        }
    }
    if (tid == 0u && p.chunks > 1u) {
        for (unsigned int hh = 0u; hh < hg; ++hh) {
            const unsigned int h = h0 + hh;
            scratch[(h * p.chunks + chunk) * (hd + 2u) + hd] = cmx[hh];
            scratch[(h * p.chunks + chunk) * (hd + 2u) + hd + 1u] = csm[hh];
        }
    }
}
// tile-codegen:end attention.decode_shared_cuda.0 family
// tile-codegen:begin attention.decode_shared_cuda.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void __launch_bounds__(256) antfly_decode_attention_f16_combine(const float *__restrict__ scratch, float *out, AntflyDecodeParams p) {
    __shared__ float cm[1024];
    __shared__ float cs[1024];
    const unsigned int h = blockIdx.y, tid = threadIdx.x;
    const unsigned int hd = p.head_dim;
    const unsigned int base = h * p.chunks * (p.head_dim + 2u);
    for (unsigned int c = tid; c < p.chunks; c += 256u) { cm[c] = scratch[base + c * (hd + 2u) + hd]; cs[c] = scratch[base + c * (hd + 2u) + hd + 1u]; }
    __syncthreads();
    float big = (-0x1.fffffep+127f);
    for (unsigned int c = 0u; c < p.chunks; ++c) { big = fmaxf(big, cm[c]); }
    __syncthreads();
    for (unsigned int c = tid; c < p.chunks; c += 256u) { cm[c] = antfly_dw_exp(__fsub_rn(cm[c], big)); }
    __syncthreads();
    float total = 0.0f;
    for (unsigned int c = 0u; c < p.chunks; ++c) { total = __fmaf_rn(cs[c], cm[c], total); }
    for (unsigned int e = tid; e < hd; e += 256u) {
        float value = 0.0f;
        for (unsigned int c = 0u; c < p.chunks; ++c) { value = __fmaf_rn(scratch[base + c * (hd + 2u) + e], cm[c], value); }
        out[h * hd + e] = __fdiv_rn(value, total);
    }
}
// tile-codegen:end attention.decode_shared_cuda.1 family

// tile-codegen:begin attention.direct.10 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_prefill_turboquant_fast_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    (void)attn_or_mask;
    (void)bias;
    (void)total_sequence_len;
    (void)decode_scalars;

    unsigned int lane = threadIdx.x;
    unsigned int block = blockIdx.x;
    unsigned int total_blocks = batch * q_seq_len * num_heads;
    if (batch != 1u ||
        q_seq_len <= 1u ||
        block >= total_blocks ||
        mask_len != 0u ||
        bias_mode != 0u ||
        (format != 0u && format != 2u) ||
        base_key_row_bytes != key_row_bytes ||
        head_dim > 512u ||
        (head_dim & 31u) != 0u ||
        blockDim.x < head_dim ||
        num_kv_heads == 0u ||
        (num_heads % num_kv_heads) != 0u ||
        key_row_bytes == 0u ||
        value_row_bytes == 0u) return;

    unsigned int head = block % num_heads;
    unsigned int tmp = block / num_heads;
    unsigned int qi = tmp % q_seq_len;
    unsigned int b = tmp / q_seq_len;
    unsigned int query_pos = query_position_offset + qi;

    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }

    unsigned int heads_per_group = num_heads / num_kv_heads;
    unsigned int kv_head = head / heads_per_group;
    unsigned int q_hidden = num_heads * head_dim;
    unsigned int q_base = (b * q_seq_len + qi) * q_hidden + head * head_dim;
    antfly_tq_fast_online_impl(dst, q, k, v, block_table, attn_or_mask, bias, batch, q_seq_len, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, total_sequence_len, mask_len, bias_mode, key_row_bytes, base_key_row_bytes, value_row_bytes, block_count, page_size_tokens, format, value_format, physical_token_capacity, decode_scalars, lane, q_base, kv_head, key_start, key_end);
}
// tile-codegen:end attention.direct.10 family

// Exact-F16 paged GQA prefill candidate. One CTA owns a 16-query tile for a
// single query head. Keys are visited once in chronological order and reused
// by all 16 queries before advancing. The block width exactly matches the head
// dimension, preserving the established fast kernel's F32 block-reduction
// topology while avoiding both BF16 staging and K/V tile regrouping.
// Grid: (num_heads, ceil(q_seq_len / 16)); blockDim.x = head_dim (256 or 512).
// tile-codegen:begin attention.direct.11 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_prefill_tiled_f16_exact_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    (void)attn_or_mask;
    (void)bias;
    (void)total_sequence_len;

    const unsigned int tile_m = 16u;
    const float neg_inf = -3.402823466e+38f;
    __shared__ float warp_sums[16];
    __shared__ unsigned int key_start[16];
    __shared__ unsigned int key_end[16];
    __shared__ unsigned int row_valid[16];
    __shared__ unsigned int block_key_start;
    __shared__ unsigned int block_key_end;
    __shared__ float max_score[16];
    __shared__ float denom[16];
    __shared__ float alpha[16];
    __shared__ float beta[16];

    const unsigned int expected_row_bytes = head_dim * 2u;
    if (batch != 1u ||
        q_seq_len <= 1u ||
        num_heads != 8u ||
        num_kv_heads != 1u ||
        (head_dim != 256u && head_dim != 512u) ||
        blockDim.x != head_dim ||
        mask_len != 0u ||
        bias_mode != 0u ||
        format != 2u ||
        value_format != 2u ||
        key_row_bytes != expected_row_bytes ||
        base_key_row_bytes != expected_row_bytes ||
        value_row_bytes != expected_row_bytes ||
        !antfly_tq_f16_prefill_page_layout_valid(
            kv_seq_len,
            block_table,
            block_count,
            page_size_tokens,
            physical_token_capacity
        ) ||
        decode_scalars != 0) return;

    const unsigned int head = blockIdx.x;
    const unsigned int tile_row_start = blockIdx.y * tile_m;
    if (head >= num_heads || tile_row_start >= q_seq_len) return;

    const unsigned int tid = threadIdx.x;
    if (tid < tile_m) {
        const unsigned int qi = tile_row_start + tid;
        const bool valid_row = qi < q_seq_len;
        row_valid[tid] = valid_row ? 1u : 0u;
        unsigned int start = 0u;
        unsigned int end = 0u;
        if (valid_row) {
            const unsigned int query_pos = query_position_offset + qi;
            if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
                ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, start, end)
            }
        }
        key_start[tid] = start;
        key_end[tid] = end;
        max_score[tid] = neg_inf;
        denom[tid] = 0.0f;
    }
    __syncthreads();

    if (tid == 0u) {
        unsigned int valid_rows = q_seq_len - tile_row_start;
        if (valid_rows > tile_m) valid_rows = tile_m;
        block_key_start = key_start[0];
        block_key_end = key_end[valid_rows - 1u];
    }
    __syncthreads();

    const unsigned int q_hidden = num_heads * head_dim;
    const float scale = rsqrtf((float)head_dim);
    float output_acc[16];
#pragma unroll
    for (unsigned int row = 0u; row < tile_m; ++row) output_acc[row] = 0.0f;

    for (unsigned int ki = block_key_start; ki < block_key_end; ++ki) {
        const unsigned int physical_token = antfly_tq_physical_token(
            ki,
            block_table,
            block_count,
            page_size_tokens,
            physical_token_capacity
        );
        const bool physical_valid = physical_token != 0xffffffffu;
        const half* k_row = physical_valid
            ? reinterpret_cast<const half*>(k + (size_t)physical_token * key_row_bytes)
            : 0;
        const half* v_row = physical_valid
            ? reinterpret_cast<const half*>(v + (size_t)physical_token * value_row_bytes)
            : 0;
        const float key_value = physical_valid ? __half2float(k_row[tid]) : 0.0f;
        const float value = physical_valid ? __half2float(v_row[tid]) : 0.0f;

#pragma unroll
        for (unsigned int row = 0u; row < tile_m; ++row) {
            const bool visible = physical_valid && row_valid[row] != 0u &&
                ki >= key_start[row] && ki < key_end[row];
            const unsigned int qi = tile_row_start + row;
            const unsigned int q_base = qi * q_hidden + head * head_dim;
            const float partial = visible ? q[q_base + tid] * key_value : 0.0f;
            const float dot = antfly_block_reduce_sum_f32(partial, warp_sums);
            if (tid == 0u) {
                if (visible) {
                    const float score = dot * scale;
                    const float next_max = fmaxf(max_score[row], score);
                    alpha[row] = max_score[row] > neg_inf ? expf(max_score[row] - next_max) : 0.0f;
                    beta[row] = expf(score - next_max);
                    denom[row] = denom[row] * alpha[row] + beta[row];
                    max_score[row] = next_max;
                } else {
                    alpha[row] = 1.0f;
                    beta[row] = 0.0f;
                }
            }
            __syncthreads();
            // Keep the fast baseline's two-step F32 recurrence exactly and
            // skip union-range keys that this query cannot see. In
            // particular, do not introduce multiply-by-one/add-zero updates
            // for earlier rows in the tile.
            if (visible) {
                output_acc[row] *= alpha[row];
                output_acc[row] += beta[row] * value;
            }
            // Match the required-fast recurrence boundary. The block
            // reduction has no post-consume barrier of its own, so every warp
            // must finish this row before any warp-sum slot can be reused by
            // the next query reduction.
            __syncthreads();
        }
    }

#pragma unroll
    for (unsigned int row = 0u; row < tile_m; ++row) {
        if (row_valid[row] != 0u) {
            const unsigned int qi = tile_row_start + row;
            const unsigned int out_idx = qi * q_hidden + head * head_dim + tid;
            dst[out_idx] = denom[row] > 0.0f ? output_acc[row] / denom[row] : 0.0f;
        }
    }
}
// tile-codegen:end attention.direct.11 family

// Raw-F16 warp-tiled GQA prefill candidate. Eight warps own two queries each.
// For every 32-key span, lanes compute QK scores independently in parallel,
// then replay those scores and raw F16 values in chronological key order so
// online-softmax/PV semantics never depend on a BF16 staging tile.
// Grid: (num_heads, ceil(q_seq_len / 16)); blockDim.x = 256.
// tile-codegen:begin attention.direct.12 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_prefill_tiled_f16_warp_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    (void)attn_or_mask;
    (void)bias;
    (void)total_sequence_len;

    const unsigned int tile_m = 16u;
    const float neg_inf = -3.402823466e+38f;
    const unsigned int expected_row_bytes = head_dim * 2u;
    if (batch != 1u ||
        q_seq_len <= 1u ||
        num_heads != 8u ||
        num_kv_heads != 1u ||
        (head_dim != 256u && head_dim != 512u) ||
        blockDim.x != 256u ||
        mask_len != 0u ||
        bias_mode != 0u ||
        format != 2u ||
        value_format != 2u ||
        key_row_bytes != expected_row_bytes ||
        base_key_row_bytes != expected_row_bytes ||
        value_row_bytes != expected_row_bytes ||
        !antfly_tq_f16_prefill_page_layout_valid(
            kv_seq_len,
            block_table,
            block_count,
            page_size_tokens,
            physical_token_capacity
        ) ||
        decode_scalars != 0) return;

    const unsigned int head = blockIdx.x;
    const unsigned int tile_row_start = blockIdx.y * tile_m;
    if (head >= num_heads || tile_row_start >= q_seq_len) return;

    const unsigned int tid = threadIdx.x;
    const unsigned int warp = tid >> 5;
    const unsigned int lane = tid & 31u;
    const unsigned int qi0 = tile_row_start + warp * 2u;
    const unsigned int qi1 = qi0 + 1u;
    const bool row_valid0 = qi0 < q_seq_len;
    const bool row_valid1 = qi1 < q_seq_len;
    if (!row_valid0) return;

    unsigned int key_start0 = 0u, key_end0 = 0u;
    unsigned int key_start1 = 0u, key_end1 = 0u;
    const unsigned int query_pos0 = query_position_offset + qi0;
    if (kv_seq_len != 0u && query_pos0 >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos0, kv_seq_len, kv_position_offset, sliding_window, key_start0, key_end0)
    }
    if (row_valid1) {
        const unsigned int query_pos1 = query_position_offset + qi1;
        if (kv_seq_len != 0u && query_pos1 >= kv_position_offset) {
            ANTFLY_CAUSAL_KEY_WINDOW(const unsigned int, query_pos1, kv_seq_len, kv_position_offset, sliding_window, key_start1, key_end1)
        }
    }

    const unsigned int q_hidden = num_heads * head_dim;
    const unsigned int q_base0 = qi0 * q_hidden + head * head_dim;
    const unsigned int q_base1 = row_valid1 ? qi1 * q_hidden + head * head_dim : q_base0;
    const float scale = rsqrtf((float)head_dim);
    float max0 = neg_inf, max1 = neg_inf;
    float denom0 = 0.0f, denom1 = 0.0f;
    float output0[16];
    float output1[16];
#pragma unroll
    for (unsigned int e = 0u; e < 16u; ++e) {
        output0[e] = 0.0f;
        output1[e] = 0.0f;
    }

    const unsigned int block_key_start = key_start0;
    const unsigned int block_key_end = row_valid1 ? key_end1 : key_end0;
    for (unsigned int n0 = block_key_start; n0 < block_key_end; n0 += 32u) {
        const unsigned int ki = n0 + lane;
        const bool in_tile = ki < block_key_end;
        const unsigned int physical_token = in_tile
            ? antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity)
            : 0xffffffffu;
        const bool physical_valid = physical_token != 0xffffffffu;
        const half* k_row = physical_valid
            ? reinterpret_cast<const half*>(k + (size_t)physical_token * key_row_bytes)
            : 0;
        float dot0 = 0.0f;
        float dot1 = 0.0f;
        if (physical_valid) {
            for (unsigned int d = 0u; d < head_dim; ++d) {
                const float key_value = __half2float(k_row[d]);
                dot0 += q[q_base0 + d] * key_value;
                if (row_valid1) dot1 += q[q_base1 + d] * key_value;
            }
        }
        const bool score_valid0 = physical_valid && ki >= key_start0 && ki < key_end0;
        const bool score_valid1 = row_valid1 && physical_valid && ki >= key_start1 && ki < key_end1;
        const float lane_score0 = score_valid0 ? dot0 * scale : neg_inf;
        const float lane_score1 = score_valid1 ? dot1 * scale : neg_inf;
        const unsigned int lane_valid0 = score_valid0 ? 1u : 0u;
        const unsigned int lane_valid1 = score_valid1 ? 1u : 0u;

#pragma unroll
        for (unsigned int key_lane = 0u; key_lane < 32u; ++key_lane) {
            const unsigned int replay_physical = __shfl_sync(0xffffffffu, physical_token, key_lane);
            const bool replay_valid0 = __shfl_sync(0xffffffffu, lane_valid0, key_lane) != 0u;
            const bool replay_valid1 = __shfl_sync(0xffffffffu, lane_valid1, key_lane) != 0u;
            const float score0 = __shfl_sync(0xffffffffu, lane_score0, key_lane);
            const float score1 = __shfl_sync(0xffffffffu, lane_score1, key_lane);

            float alpha0 = 1.0f, beta0 = 0.0f;
            float alpha1 = 1.0f, beta1 = 0.0f;
            if (replay_valid0) {
                const float next_max = fmaxf(max0, score0);
                alpha0 = max0 > neg_inf ? expf(max0 - next_max) : 0.0f;
                beta0 = expf(score0 - next_max);
                denom0 = denom0 * alpha0 + beta0;
                max0 = next_max;
            }
            if (replay_valid1) {
                const float next_max = fmaxf(max1, score1);
                alpha1 = max1 > neg_inf ? expf(max1 - next_max) : 0.0f;
                beta1 = expf(score1 - next_max);
                denom1 = denom1 * alpha1 + beta1;
                max1 = next_max;
            }

            const half* v_row = replay_physical != 0xffffffffu
                ? reinterpret_cast<const half*>(v + (size_t)replay_physical * value_row_bytes)
                : 0;
#pragma unroll
            for (unsigned int e = 0u; e < 16u; ++e) {
                const unsigned int d = lane + e * 32u;
                if (d < head_dim) {
                    const float value = v_row != 0 ? __half2float(v_row[d]) : 0.0f;
                    output0[e] = output0[e] * alpha0 + beta0 * value;
                    output1[e] = output1[e] * alpha1 + beta1 * value;
                }
            }
        }
    }

#pragma unroll
    for (unsigned int e = 0u; e < 16u; ++e) {
        const unsigned int d = lane + e * 32u;
        if (d < head_dim) {
            dst[q_base0 + d] = denom0 > 0.0f ? output0[e] / denom0 : 0.0f;
            if (row_valid1) dst[q_base1 + d] = denom1 > 0.0f ? output1[e] / denom1 : 0.0f;
        }
    }
}
// tile-codegen:end attention.direct.12 family

// Tiled prefill attention over turboquant pages. Each warp owns TWO query
// rows (TILE_M = 16 rows per block, 8 warps) so every K/V element staged
// through shared memory feeds two FMAs. K/V tiles are staged as BF16
// (bit-shift exact to read back), halving shared-memory footprint and
// bank traffic versus F32 tiles. Keys are staged in TILE_N chunks so each
// K/V row is decoded once per block.
// Grid: (num_heads, ceil(q_seq_len / TILE_M)); blockDim.x = 256.
// Dynamic shared memory: tile_n * (head_dim + 2) * 2 bytes, where
// tile_n = 32 for head_dim <= 256 and 16 for head_dim <= 512.
#define ANTFLY_TQ_PREFILL_TILE_M 16u

__device__ __forceinline__ float antfly_bf16_bits_to_f32(unsigned short bits) {
    return __uint_as_float(((unsigned int)bits) << 16);
}

// tile-codegen:begin attention.direct.13 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_prefill_turboquant_tiled_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    (void)attn_or_mask;
    (void)bias;
    (void)total_sequence_len;
    (void)decode_scalars;

    const float neg_inf = -3.402823466e+38f;
    extern __shared__ unsigned short kv_tile[];
    __shared__ float p_tile[ANTFLY_TQ_PREFILL_TILE_M][32];
    __shared__ unsigned int tile_phys[32];

    if (batch != 1u ||
        q_seq_len <= 1u ||
        mask_len != 0u ||
        bias_mode != 0u ||
        (format != 0u && format != 2u) ||
        base_key_row_bytes != key_row_bytes ||
        head_dim > 512u ||
        (head_dim & 31u) != 0u ||
        blockDim.x != 256u ||
        num_kv_heads == 0u ||
        (num_heads % num_kv_heads) != 0u ||
        key_row_bytes == 0u ||
        value_row_bytes == 0u) return;

    unsigned int tile_n = head_dim <= 256u ? 32u : 16u;
    unsigned int row_pitch = head_dim + 2u;

    unsigned int head = blockIdx.x;
    unsigned int tile_row_start = blockIdx.y * ANTFLY_TQ_PREFILL_TILE_M;
    if (head >= num_heads || tile_row_start >= q_seq_len) return;

    unsigned int tid = threadIdx.x;
    unsigned int warp = tid >> 5;
    unsigned int lane = tid & 31u;
    unsigned int hd_chunks = head_dim >> 5;

    // Each warp owns two adjacent query rows.
    unsigned int qi0 = tile_row_start + warp * 2u;
    unsigned int qi1 = qi0 + 1u;
    bool row_valid0 = qi0 < q_seq_len;
    bool row_valid1 = qi1 < q_seq_len;
    unsigned int qi0_clamped = row_valid0 ? qi0 : (q_seq_len - 1u);
    unsigned int qi1_clamped = row_valid1 ? qi1 : (q_seq_len - 1u);

    unsigned int key_start0 = 0u, key_end0 = 0u;
    unsigned int key_start1 = 0u, key_end1 = 0u;
    {
        unsigned int query_pos = query_position_offset + qi0_clamped;
        if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
            ANTFLY_CAUSAL_KEY_WINDOW(unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start0, key_end0)
        }
        query_pos = query_position_offset + qi1_clamped;
        if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
            ANTFLY_CAUSAL_KEY_WINDOW(unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start1, key_end1)
        }
    }
    if (!row_valid0) { key_start0 = 0u; key_end0 = 0u; }
    if (!row_valid1) { key_start1 = 0u; key_end1 = 0u; }

    // Block-wide key range: causal end grows with qi and the sliding-window
    // start grows with qi, so the union is [start(first row), end(last row)].
    unsigned int qi_last = tile_row_start + ANTFLY_TQ_PREFILL_TILE_M - 1u;
    if (qi_last >= q_seq_len) qi_last = q_seq_len - 1u;
    unsigned int block_key_start = 0u;
    unsigned int block_key_end = 0u;
    {
        unsigned int first_pos = query_position_offset + tile_row_start;
        unsigned int last_pos = query_position_offset + qi_last;
        if (kv_seq_len != 0u && last_pos >= kv_position_offset) {
            ANTFLY_CAUSAL_KEY_END(unsigned int, last_pos, kv_seq_len, kv_position_offset, block_key_end)
            if (sliding_window != 0u && first_pos >= kv_position_offset) {
                ANTFLY_CAUSAL_WINDOW_START(unsigned int, first_pos, sliding_window, kv_position_offset, block_key_start, block_key_end)
            }
        }
    }

    unsigned int heads_per_group = num_heads / num_kv_heads;
    unsigned int kv_head = head / heads_per_group;
    unsigned int q_hidden = num_heads * head_dim;
    float scale = rsqrtf((float)head_dim);

    const float* q_row0 = q + qi0_clamped * q_hidden + head * head_dim;
    const float* q_row1 = q + qi1_clamped * q_hidden + head * head_dim;

    float acc0[16];
    float acc1[16];
    for (unsigned int e = 0u; e < hd_chunks; ++e) { acc0[e] = 0.0f; acc1[e] = 0.0f; }
    float m_run0 = neg_inf, d_run0 = 0.0f;
    float m_run1 = neg_inf, d_run1 = 0.0f;

    for (unsigned int n0 = block_key_start; n0 < block_key_end; n0 += tile_n) {
        unsigned int n_count = block_key_end - n0;
        if (n_count > tile_n) n_count = tile_n;

        if (tid < tile_n) {
            tile_phys[tid] = tid < n_count
                ? antfly_tq_physical_token(n0 + tid, block_table, block_count, page_size_tokens, physical_token_capacity)
                : 0xffffffffu;
        }
        __syncthreads();

        for (unsigned int idx = tid; idx < n_count * head_dim; idx += 256u) {
            unsigned int row = idx / head_dim;
            unsigned int col = idx - row * head_dim;
            unsigned int phys = tile_phys[row];
            float key_value = 0.0f;
            if (phys != 0xffffffffu) {
                const unsigned char* k_row = k + (size_t)phys * key_row_bytes;
                unsigned int value_index = kv_head * head_dim + col;
                key_value = format == 0u
                    ? antfly_tq_decode_polar4_at(k_row, value_index)
                    : antfly_tq_f16_value(k_row, value_index);
            }
            kv_tile[row * row_pitch + col] = antfly_f32_to_bf16(key_value);
        }
        __syncthreads();

        // Each lane owns one key of the tile and computes its dot against
        // both of the warp's query rows: every K element read from shared
        // memory feeds two FMAs. q_row reads hit the same address warp-wide
        // (L1 broadcast). When the tile holds only 16 keys (head_dim > 256)
        // lane pairs split the dims of one key and combine via shfl_xor so
        // no lanes idle. Scores are masked to the owning lane afterward.
        unsigned int key_lane = tile_n < 32u ? (lane & (tile_n - 1u)) : lane;
        unsigned int d_begin = (tile_n < 32u && lane >= tile_n) ? (head_dim >> 1) : 0u;
        unsigned int d_count = tile_n < 32u ? (head_dim >> 1) : head_dim;
        unsigned int ki = n0 + key_lane;
        bool in_tile = key_lane < n_count && tile_phys[key_lane] != 0xffffffffu;
        float dot0 = 0.0f;
        float dot1 = 0.0f;
        const unsigned short* k_vec = &kv_tile[key_lane * row_pitch] + d_begin;
        const float* q_ptr0 = q_row0 + d_begin;
        const float* q_ptr1 = q_row1 + d_begin;
        #pragma unroll 4
        for (unsigned int d = 0u; d < d_count; ++d) {
            float kd = antfly_bf16_bits_to_f32(k_vec[d]);
            dot0 += q_ptr0[d] * kd;
            dot1 += q_ptr1[d] * kd;
        }
        if (tile_n < 32u) {
            dot0 += __shfl_xor_sync(0xffffffffu, dot0, 16u);
            dot1 += __shfl_xor_sync(0xffffffffu, dot1, 16u);
        }
        bool own_key = in_tile && lane < tile_n;
        bool key_valid0 = own_key && ki >= key_start0 && ki < key_end0;
        bool key_valid1 = own_key && ki >= key_start1 && ki < key_end1;
        float score0 = key_valid0 ? dot0 * scale : neg_inf;
        float score1 = key_valid1 ? dot1 * scale : neg_inf;

        float tile_max0 = score0;
        float tile_max1 = score1;
        for (unsigned int offset = 16u; offset > 0u; offset >>= 1) {
            tile_max0 = fmaxf(tile_max0, __shfl_down_sync(0xffffffffu, tile_max0, offset));
            tile_max1 = fmaxf(tile_max1, __shfl_down_sync(0xffffffffu, tile_max1, offset));
        }
        tile_max0 = __shfl_sync(0xffffffffu, tile_max0, 0u);
        tile_max1 = __shfl_sync(0xffffffffu, tile_max1, 0u);

        float alpha0 = 1.0f, p0 = 0.0f;
        float alpha1 = 1.0f, p1 = 0.0f;
        if (tile_max0 > neg_inf) {
            float new_max = fmaxf(m_run0, tile_max0);
            alpha0 = m_run0 > neg_inf ? expf(m_run0 - new_max) : 0.0f;
            p0 = key_valid0 ? expf(score0 - new_max) : 0.0f;
            m_run0 = new_max;
        }
        if (tile_max1 > neg_inf) {
            float new_max = fmaxf(m_run1, tile_max1);
            alpha1 = m_run1 > neg_inf ? expf(m_run1 - new_max) : 0.0f;
            p1 = key_valid1 ? expf(score1 - new_max) : 0.0f;
            m_run1 = new_max;
        }
        float sum_p0 = p0;
        float sum_p1 = p1;
        for (unsigned int offset = 16u; offset > 0u; offset >>= 1) {
            sum_p0 += __shfl_down_sync(0xffffffffu, sum_p0, offset);
            sum_p1 += __shfl_down_sync(0xffffffffu, sum_p1, offset);
        }
        sum_p0 = __shfl_sync(0xffffffffu, sum_p0, 0u);
        sum_p1 = __shfl_sync(0xffffffffu, sum_p1, 0u);
        if (tile_max0 > neg_inf) d_run0 = d_run0 * alpha0 + sum_p0;
        if (tile_max1 > neg_inf) d_run1 = d_run1 * alpha1 + sum_p1;
        p_tile[warp * 2u][lane] = p0;
        p_tile[warp * 2u + 1u][lane] = p1;
        __syncthreads();

        for (unsigned int idx = tid; idx < n_count * head_dim; idx += 256u) {
            unsigned int row = idx / head_dim;
            unsigned int col = idx - row * head_dim;
            unsigned int phys = tile_phys[row];
            float value = 0.0f;
            if (phys != 0xffffffffu) {
                const unsigned char* v_row = v + (size_t)phys * value_row_bytes;
                value = antfly_tq_value_at(v_row, kv_head, col, head_dim, value_format);
            }
            kv_tile[row * row_pitch + col] = antfly_f32_to_bf16(value);
        }
        __syncthreads();

        for (unsigned int e = 0u; e < hd_chunks; ++e) { acc0[e] *= alpha0; acc1[e] *= alpha1; }
        for (unsigned int j = 0u; j < n_count; ++j) {
            float pj0 = p_tile[warp * 2u][j];
            float pj1 = p_tile[warp * 2u + 1u][j];
            if (pj0 != 0.0f || pj1 != 0.0f) {
                const unsigned short* v_vec = &kv_tile[j * row_pitch];
                for (unsigned int e = 0u; e < hd_chunks; ++e) {
                    float ve = antfly_bf16_bits_to_f32(v_vec[lane + (e << 5)]);
                    acc0[e] += pj0 * ve;
                    acc1[e] += pj1 * ve;
                }
            }
        }
        __syncthreads();
    }

    if (row_valid0) {
        unsigned int out_base = qi0 * q_hidden + head * head_dim;
        float inv_denom = d_run0 > 0.0f ? 1.0f / d_run0 : 0.0f;
        for (unsigned int e = 0u; e < hd_chunks; ++e) {
            dst[out_base + lane + (e << 5)] = acc0[e] * inv_denom;
        }
    }
    if (row_valid1) {
        unsigned int out_base = qi1 * q_hidden + head * head_dim;
        float inv_denom = d_run1 > 0.0f ? 1.0f / d_run1 : 0.0f;
        for (unsigned int e = 0u; e < hd_chunks; ++e) {
            dst[out_base + lane + (e << 5)] = acc1[e] * inv_denom;
        }
    }
}
// tile-codegen:end attention.direct.13 family

// Tensor-core (wmma f16, 16x16x16) variant of the tiled prefill kernel.
// One block handles 16 query rows for one head; keys stream through shared
// memory in 64-token tiles. Q is staged to shared memory as f16 once per
// block. Per key tile: S = Q*K^T comes from wmma GEMMs (warps 0-3, one
// 16-key n-chunk each), online softmax runs per query row (warp w owns rows
// 2w and 2w+1 with the same masking as the tiled kernel), then O += P*V
// accumulates through wmma into an f32 tile in shared memory, rescaled by
// alpha before each accumulate. f16 tiles are safe here: attention inputs
// are post-norm and P is in [0,1], where f16 carries more mantissa than
// bf16. Requires the >48KB dynamic-smem opt-in on the function (65280 bytes
// at head_dim 256); host code sets CU_FUNC_ATTRIBUTE_MAX_DYNAMIC_SHARED_SIZE.
// tile-codegen:begin attention.direct.14 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_prefill_turboquant_mma_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
#define ANTFLY_TQ_MMA_PREFILL_ROWS 16u
#include "../kernels/tq_mma_prefill.cuh"
}
// tile-codegen:end attention.direct.14 family

// TILE_M=32 variant of the tensor-core prefill kernel (head_dim <= 256,
// sm80+ shared-memory budget: 320*head_dim + 14848 bytes, 96768 at 256).
// Doubling the query tile amortizes the K/V dequant + shared-memory staging
// over twice as many scores: each warp owns one 16x16 wmma tile of the
// 32x64 score matrix (m-chunk = warp/4, n-chunk = warp%4), then four query
// rows for the online softmax, then 2*(head_dim/16) output tiles round-robin
// for O += P*V.
// tile-codegen:begin attention.direct.15 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_prefill_turboquant_mma_m32_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
#define ANTFLY_TQ_MMA_PREFILL_ROWS 32u
#include "../kernels/tq_mma_prefill.cuh"
}
// tile-codegen:end attention.direct.15 family

// tile-codegen:begin attention.direct.32 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_prefill_turbo3_mma_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
#define ANTFLY_TQ_MMA_RESIDUAL 1
#define ANTFLY_TQ_MMA_PREFILL_ROWS 16u
#include "../kernels/tq_mma_prefill.cuh"
}
// tile-codegen:end attention.direct.32 family

// tile-codegen:begin attention.direct.33 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_prefill_turbo3_mma_m32_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
#define ANTFLY_TQ_MMA_RESIDUAL 1
#define ANTFLY_TQ_MMA_PREFILL_ROWS 32u
#include "../kernels/tq_mma_prefill.cuh"
}
// tile-codegen:end attention.direct.33 family

// Opt-in E4B F16 decode: independent warp softmax avoids per-key CTA barriers.
// Each CTA emits the existing split-attention partial ABI. Window-relative
// partitioning must be paired with the host's fixed visible-window capacity.
template <unsigned HeadDim> __device__ __forceinline__ void antfly_gqa_attention_decode_f16_warp_stage1_body(
    float* partial_acc,
    float* partial_meta,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned int* block_table,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int runtime_head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int key_row_bytes,
    unsigned int value_row_bytes,
    unsigned int block_count,
    unsigned int page_size_tokens,
    unsigned int format,
    unsigned int value_format,
    unsigned int physical_token_capacity,
    const unsigned int* decode_scalars,
    unsigned int chunk_size,
    unsigned int chunk_count
) {
    constexpr unsigned head_dim = HeadDim;
    // Preserve the runtime reciprocal-square-root instruction instead of
    // folding a separately rounded host constant for each head dimension.
    float score_scale;
    asm volatile("rsqrt.approx.f32 %0, %1;" : "=f"(score_scale) : "f"(float(head_dim)));
    if (decode_scalars) {
        kv_seq_len = decode_scalars[2];
        query_position_offset = decode_scalars[1];
        kv_position_offset = decode_scalars[4];
    }
    constexpr unsigned warps = 8;
    const unsigned lane = threadIdx.x % 32, warp = threadIdx.x / 32;
    const unsigned head = blockIdx.x, chunk = blockIdx.y;
    if (format != 2 || value_format != 2 || blockDim.x != 256 ||
        (head_dim != 256 && head_dim != 512) || head >= num_heads ||
        num_kv_heads == 0 || num_heads % num_kv_heads || chunk >= chunk_count || !chunk_size) return;
    const float neg_inf = -3.402823466e+38f;
    __shared__ float warp_acc[8][HeadDim];
    __shared__ float warp_max[8], warp_denom[8];
    unsigned key_start = 0, key_end = 0;
    if (kv_seq_len && query_position_offset >= kv_position_offset) {
        key_end = min(kv_seq_len, query_position_offset - kv_position_offset + 1);
        if (sliding_window && query_position_offset + 1 > sliding_window) {
            const unsigned window_start = query_position_offset + 1 - sliding_window;
            if (window_start > kv_position_offset) key_start = min(key_end, window_start - kv_position_offset);
        }
    }
    const unsigned begin = (unsigned)min((unsigned long long)key_end, (unsigned long long)key_start + (unsigned long long)chunk * chunk_size);
    const unsigned end = begin + min(chunk_size, key_end - begin);
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    float qv[HeadDim / 32], acc[HeadDim / 32] = {};
#pragma unroll
    for (unsigned i = 0; i < HeadDim / 32; ++i) {
        qv[i] = i * 32 + lane < head_dim ? q[head * head_dim + i * 32 + lane] : 0;
    }
    float maximum = neg_inf, denom = 0;
    for (unsigned token = begin + warp; token < end; token += warps) {
        const unsigned physical = antfly_tq_physical_token(token, block_table, block_count, page_size_tokens, physical_token_capacity);
        if (physical == 0xffffffffu) continue;
        const half* kr = reinterpret_cast<const half*>(k + size_t(physical) * key_row_bytes) + kv_head * head_dim;
        const half* vr = reinterpret_cast<const half*>(v + size_t(physical) * value_row_bytes) + kv_head * head_dim;
        float dot = 0;
#pragma unroll
        for (unsigned i = 0; i < HeadDim / 32; ++i) {
            if (i * 32 + lane < head_dim) dot += qv[i] * __half2float(kr[i * 32 + lane]);
        }
        dot = antfly_device_warp_reduce_sum_f32(dot);
        dot = __shfl_sync(0xffffffffu, dot, 0) * score_scale;
        const float next = fmaxf(maximum, dot);
        const float alpha = denom > 0 ? expf(maximum - next) : 0;
        const float beta = expf(dot - next);
        denom = denom * alpha + beta;
        maximum = next;
#pragma unroll
        for (unsigned i = 0; i < HeadDim / 32; ++i) {
            if (i * 32 + lane < head_dim) acc[i] = acc[i] * alpha + __half2float(vr[i * 32 + lane]) * beta;
        }
    }
#pragma unroll
    for (unsigned i = 0; i < HeadDim / 32; ++i) {
        if (i * 32 + lane < head_dim) warp_acc[warp][i * 32 + lane] = acc[i];
    }
    if (lane == 0) {
        warp_max[warp] = maximum;
        warp_denom[warp] = denom;
    }
    __syncthreads();
    float merged_max = neg_inf, merged_denom = 0, scales[8];
#pragma unroll
    for (unsigned w = 0; w < 8; ++w) merged_max = fmaxf(merged_max, warp_max[w]);
#pragma unroll
    for (unsigned w = 0; w < 8; ++w) {
        scales[w] = warp_denom[w] > 0 ? expf(warp_max[w] - merged_max) : 0;
        merged_denom += warp_denom[w] * scales[w];
    }
    const unsigned partial = head * chunk_count + chunk;
    for (unsigned d = threadIdx.x; d < head_dim; d += 256) {
        float value = 0;
#pragma unroll
        for (unsigned w = 0; w < 8; ++w) value += warp_acc[w][d] * scales[w];
        partial_acc[partial * head_dim + d] = value;
    }
    if (threadIdx.x == 0) {
        partial_meta[partial * 2] = merged_max;
        partial_meta[partial * 2 + 1] = merged_denom;
    }
}

// F16 decode, staged KV-group schedule: one CTA per KV head and key chunk.
// The CTA copies each tile of keys and values (8 KiB of each) into shared
// memory once with cp.async, two tiles in flight, and every query head of the
// KV head reads it there, so a key or value row leaves device memory once
// rather than once per query head. 8 / Group warps serve a query head; a warp
// keeps its F32 query and accumulator slices in registers (eight contiguous
// dimensions per 256), scores its keys of the tile with F32 products reduced
// by a fixed butterfly, applies the online softmax a tile at a time and
// accumulates F32 probabilities times the value rows. A head's warps merge in
// warp order. Emits the split-attention partial ABI of the per-head warp
// schedule, so stage two is unchanged.
__device__ __forceinline__ void antfly_cp_async_16_zero_fill(void* shared, const void* global, bool valid) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    const unsigned address = (unsigned)__cvta_generic_to_shared(shared);
    const int bytes = valid ? 16 : 0;
    asm volatile("cp.async.cg.shared.global [%0], [%1], 16, %2;\n" ::"r"(address), "l"(global), "r"(bytes));
#else
    *reinterpret_cast<uint4*>(shared) = valid ? *reinterpret_cast<const uint4*>(global) : make_uint4(0u, 0u, 0u, 0u);
#endif
}

__device__ __forceinline__ void antfly_cp_async_commit() {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    asm volatile("cp.async.commit_group;\n" ::);
#endif
}

template <int Pending> __device__ __forceinline__ void antfly_cp_async_wait() {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    asm volatile("cp.async.wait_group %0;\n" ::"n"(Pending));
#endif
}

__device__ __forceinline__ void antfly_half8_to_f32(const uint4 raw, float out[8]) {
    const half2* pairs = reinterpret_cast<const half2*>(&raw);
#pragma unroll
    for (unsigned i = 0; i < 4; ++i) {
        const float2 f = __half22float2(pairs[i]);
        out[2 * i] = f.x;
        out[2 * i + 1] = f.y;
    }
}

struct AntflyStagedGroupDecodeShared {
    static constexpr unsigned kStages = 2;
    static constexpr unsigned kTileBytes = 8192;
    // Two stages of key and value tiles; the merge of a head's warps reuses it.
    __align__(16) unsigned char bytes[kStages * 2 * kTileBytes];
};

template <unsigned HeadDim, unsigned Group> __device__ __forceinline__ void antfly_gqa_attention_decode_f16_staged_group_stage1_body(
    float* partial_acc,
    float* partial_meta,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned int* block_table,
    unsigned int kv_seq_len,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int key_row_bytes,
    unsigned int value_row_bytes,
    unsigned int block_count,
    unsigned int page_size_tokens,
    unsigned int physical_token_capacity,
    unsigned int chunk_size,
    unsigned int chunk_count,
    AntflyStagedGroupDecodeShared& shared
) {
    constexpr unsigned kStages = AntflyStagedGroupDecodeShared::kStages;
    constexpr unsigned kTile = AntflyStagedGroupDecodeShared::kTileBytes / (HeadDim * 2);
    constexpr unsigned kHeadWarps = 8 / Group;
    constexpr unsigned kWarpKeys = kTile / kHeadWarps;
    constexpr unsigned kSegments = HeadDim / 256;
    constexpr unsigned kPieces = HeadDim / 8;
    constexpr unsigned kInvalid = 0xffffffffu;
    static_assert(8 % Group == 0 && kTile % kHeadWarps == 0 && kWarpKeys <= 32, "a tile splits evenly over a head's warps");
    static_assert(kHeadWarps == 1 || 8 * HeadDim * 4 + 64 <= sizeof(shared.bytes), "the merge fits in the tile storage");
    half* key_tiles = reinterpret_cast<half*>(shared.bytes);
    half* value_tiles = key_tiles + kStages * kTile * HeadDim;
    // Preserve the per-head schedule's runtime reciprocal square root.
    float score_scale;
    asm volatile("rsqrt.approx.f32 %0, %1;" : "=f"(score_scale) : "f"(float(HeadDim)));
    const float neg_inf = -3.402823466e+38f;
    const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5u;
    const unsigned kv_head = blockIdx.x, chunk = blockIdx.y;
    unsigned key_start = 0, key_end = 0;
    if (kv_seq_len && query_position_offset >= kv_position_offset) {
        key_end = min(kv_seq_len, query_position_offset - kv_position_offset + 1);
        if (sliding_window && query_position_offset + 1 > sliding_window) {
            const unsigned window_start = query_position_offset + 1 - sliding_window;
            if (window_start > kv_position_offset) key_start = min(key_end, window_start - kv_position_offset);
        }
    }
    const unsigned begin = (unsigned)min((unsigned long long)key_end, (unsigned long long)key_start + (unsigned long long)chunk * chunk_size);
    const unsigned end = begin + min(chunk_size, key_end - begin);
    const unsigned head_warp = warp % kHeadWarps, head = kv_head * Group + warp / kHeadWarps;
    float query[kSegments][8], acc[kSegments][8];
#pragma unroll
    for (unsigned s = 0; s < kSegments; ++s) {
        const float* row = q + (size_t)head * HeadDim + s * 256 + lane * 8;
        const float4 lo = *reinterpret_cast<const float4*>(row), hi = *reinterpret_cast<const float4*>(row + 4);
        query[s][0] = lo.x; query[s][1] = lo.y; query[s][2] = lo.z; query[s][3] = lo.w;
        query[s][4] = hi.x; query[s][5] = hi.y; query[s][6] = hi.z; query[s][7] = hi.w;
#pragma unroll
        for (unsigned e = 0; e < 8; ++e) acc[s][e] = 0.0f;
    }
    float maximum = neg_inf, denom = 0.0f;
    const unsigned tiles = (end - begin + kTile - 1) / kTile;
    const size_t head_bytes = (size_t)kv_head * HeadDim * 2;
    // Unmapped pages and keys past the chunk are zero-filled and masked.
    auto fetch = [&](unsigned tile) {
        if (tile < tiles) {
            const unsigned stage = tile % kStages;
#pragma unroll
            for (unsigned piece = threadIdx.x; piece < kTile * kPieces; piece += 256) {
                const unsigned r = piece / kPieces, column = piece % kPieces;
                const unsigned token = begin + tile * kTile + r;
                const unsigned physical = token < end ? antfly_tq_physical_token(token, block_table, block_count, page_size_tokens, physical_token_capacity) : kInvalid;
                const bool mapped = physical != kInvalid;
                const size_t row = mapped ? (size_t)physical : 0;
                antfly_cp_async_16_zero_fill(key_tiles + (stage * kTile + r) * HeadDim + column * 8, k + row * key_row_bytes + head_bytes + column * 16, mapped);
                antfly_cp_async_16_zero_fill(value_tiles + (stage * kTile + r) * HeadDim + column * 8, v + row * value_row_bytes + head_bytes + column * 16, mapped);
            }
        }
        antfly_cp_async_commit();
    };
#pragma unroll
    for (unsigned stage = 0; stage + 1 < kStages; ++stage) fetch(stage);
    for (unsigned tile = 0; tile < tiles; ++tile) {
        antfly_cp_async_wait<kStages - 2>();
        __syncthreads();
        fetch(tile + kStages - 1);
        const unsigned stage = tile % kStages;
        const unsigned first = tile * kTile + head_warp * kWarpKeys;
        const unsigned own_token = begin + first + lane;
        const unsigned live = __ballot_sync(0xffffffffu, lane < kWarpKeys && own_token < end &&
            antfly_tq_physical_token(own_token, block_table, block_count, page_size_tokens, physical_token_capacity) != kInvalid);
        float score[kWarpKeys];
#pragma unroll
        for (unsigned i = 0; i < kWarpKeys; ++i) {
            const half* key = key_tiles + (stage * kTile + head_warp * kWarpKeys + i) * HeadDim;
            float dot = 0.0f;
#pragma unroll
            for (unsigned s = 0; s < kSegments; ++s) {
                float x[8];
                antfly_half8_to_f32(*reinterpret_cast<const uint4*>(key + s * 256 + lane * 8), x);
#pragma unroll
                for (unsigned e = 0; e < 8; ++e) dot = fmaf(query[s][e], x[e], dot);
            }
            score[i] = dot;
        }
#pragma unroll
        for (unsigned offset = 16; offset > 0; offset >>= 1) {
#pragma unroll
            for (unsigned i = 0; i < kWarpKeys; ++i) score[i] += __shfl_xor_sync(0xffffffffu, score[i], offset);
        }
        float tile_max = neg_inf;
#pragma unroll
        for (unsigned i = 0; i < kWarpKeys; ++i) {
            score[i] = (live >> i) & 1u ? score[i] * score_scale : neg_inf;
            tile_max = fmaxf(tile_max, score[i]);
        }
        const float next = fmaxf(maximum, tile_max);
        const float alpha = denom > 0.0f ? expf(maximum - next) : 0.0f;
        float sum = 0.0f;
#pragma unroll
        for (unsigned i = 0; i < kWarpKeys; ++i) {
            score[i] = score[i] > neg_inf * 0.5f ? expf(score[i] - next) : 0.0f;
            sum += score[i];
        }
        denom = denom * alpha + sum;
        maximum = next;
#pragma unroll
        for (unsigned s = 0; s < kSegments; ++s)
#pragma unroll
            for (unsigned e = 0; e < 8; ++e) acc[s][e] *= alpha;
#pragma unroll
        for (unsigned i = 0; i < kWarpKeys; ++i) {
            const half* value = value_tiles + (stage * kTile + head_warp * kWarpKeys + i) * HeadDim;
#pragma unroll
            for (unsigned s = 0; s < kSegments; ++s) {
                float x[8];
                antfly_half8_to_f32(*reinterpret_cast<const uint4*>(value + s * 256 + lane * 8), x);
#pragma unroll
                for (unsigned e = 0; e < 8; ++e) acc[s][e] = fmaf(score[i], x[e], acc[s][e]);
            }
        }
    }
    antfly_cp_async_wait<0>();
    const size_t partial = (size_t)head * chunk_count + chunk;
    if constexpr (kHeadWarps == 1) {
#pragma unroll
        for (unsigned s = 0; s < kSegments; ++s) {
            float* dst = partial_acc + partial * HeadDim + s * 256 + lane * 8;
            *reinterpret_cast<float4*>(dst) = make_float4(acc[s][0], acc[s][1], acc[s][2], acc[s][3]);
            *reinterpret_cast<float4*>(dst + 4) = make_float4(acc[s][4], acc[s][5], acc[s][6], acc[s][7]);
        }
        if (lane == 0) {
            partial_meta[partial * 2] = maximum;
            partial_meta[partial * 2 + 1] = denom;
        }
    } else {
        __syncthreads();
        float* merge = reinterpret_cast<float*>(shared.bytes);
        float* merge_max = merge + 8 * HeadDim;
        float* merge_denom = merge_max + 8;
#pragma unroll
        for (unsigned s = 0; s < kSegments; ++s)
#pragma unroll
            for (unsigned e = 0; e < 8; ++e) merge[warp * HeadDim + s * 256 + lane * 8 + e] = acc[s][e];
        if (lane == 0) {
            merge_max[warp] = maximum;
            merge_denom[warp] = denom;
        }
        __syncthreads();
        if (head_warp == 0) {
            float merged_max = neg_inf, merged_denom = 0.0f, scales[kHeadWarps];
#pragma unroll
            for (unsigned w = 0; w < kHeadWarps; ++w) merged_max = fmaxf(merged_max, merge_max[warp + w]);
#pragma unroll
            for (unsigned w = 0; w < kHeadWarps; ++w) {
                scales[w] = merge_denom[warp + w] > 0.0f ? expf(merge_max[warp + w] - merged_max) : 0.0f;
                merged_denom += merge_denom[warp + w] * scales[w];
            }
#pragma unroll
            for (unsigned s = 0; s < kSegments; ++s) {
                float out[8];
#pragma unroll
                for (unsigned e = 0; e < 8; ++e) {
                    float value = 0.0f;
#pragma unroll
                    for (unsigned w = 0; w < kHeadWarps; ++w) value += merge[(warp + w) * HeadDim + s * 256 + lane * 8 + e] * scales[w];
                    out[e] = value;
                }
                float* dst = partial_acc + partial * HeadDim + s * 256 + lane * 8;
                *reinterpret_cast<float4*>(dst) = make_float4(out[0], out[1], out[2], out[3]);
                *reinterpret_cast<float4*>(dst + 4) = make_float4(out[4], out[5], out[6], out[7]);
            }
            if (lane == 0) {
                partial_meta[partial * 2] = merged_max;
                partial_meta[partial * 2 + 1] = merged_denom;
            }
        }
    }
}

// tile-codegen:begin attention.direct.37 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void __launch_bounds__(256, 3) antfly_gqa_attention_decode_f16_staged_group_stage1_f32(
    float* partial_acc,
    float* partial_meta,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned int* block_table,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int key_row_bytes,
    unsigned int value_row_bytes,
    unsigned int block_count,
    unsigned int page_size_tokens,
    unsigned int format,
    unsigned int value_format,
    unsigned int physical_token_capacity,
    const unsigned int* decode_scalars,
    unsigned int chunk_size,
    unsigned int chunk_count
) {
    if (decode_scalars) {
        kv_seq_len = decode_scalars[2];
        query_position_offset = decode_scalars[1];
        kv_position_offset = decode_scalars[4];
    }
    if (format != 2 || value_format != 2 || blockDim.x != 256 || num_kv_heads == 0 || num_heads % num_kv_heads ||
        blockIdx.x >= num_kv_heads || blockIdx.y >= chunk_count || !chunk_size || (key_row_bytes | value_row_bytes) % 16) return;
    const unsigned group = num_heads / num_kv_heads;
    __shared__ AntflyStagedGroupDecodeShared shared;
#define ANTFLY_STAGED_GROUP_STAGE1(D, G) antfly_gqa_attention_decode_f16_staged_group_stage1_body<D, G>(partial_acc, partial_meta, q, k, v, block_table, kv_seq_len, query_position_offset, kv_position_offset, sliding_window, key_row_bytes, value_row_bytes, block_count, page_size_tokens, physical_token_capacity, chunk_size, chunk_count, shared)
    if (head_dim == 256 && group == 2) ANTFLY_STAGED_GROUP_STAGE1(256, 2);
    else if (head_dim == 256 && group == 4) ANTFLY_STAGED_GROUP_STAGE1(256, 4);
    else if (head_dim == 256 && group == 8) ANTFLY_STAGED_GROUP_STAGE1(256, 8);
    else if (head_dim == 512 && group == 2) ANTFLY_STAGED_GROUP_STAGE1(512, 2);
    else if (head_dim == 512 && group == 4) ANTFLY_STAGED_GROUP_STAGE1(512, 4);
    else if (head_dim == 512 && group == 8) ANTFLY_STAGED_GROUP_STAGE1(512, 8);
#undef ANTFLY_STAGED_GROUP_STAGE1
}
// tile-codegen:end attention.direct.37 family

// tile-codegen:begin attention.direct.29 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_f16_warp_stage1_f32(
    float* partial_acc,
    float* partial_meta,
    const float* q,
    const unsigned char* k,
    const unsigned char* v,
    const unsigned int* block_table,
    unsigned int kv_seq_len,
    unsigned int num_heads,
    unsigned int num_kv_heads,
    unsigned int head_dim,
    unsigned int query_position_offset,
    unsigned int kv_position_offset,
    unsigned int sliding_window,
    unsigned int key_row_bytes,
    unsigned int value_row_bytes,
    unsigned int block_count,
    unsigned int page_size_tokens,
    unsigned int format,
    unsigned int value_format,
    unsigned int physical_token_capacity,
    const unsigned int* decode_scalars,
    unsigned int chunk_size,
    unsigned int chunk_count
) {
    if (head_dim == 256) antfly_gqa_attention_decode_f16_warp_stage1_body<256>(partial_acc, partial_meta, q, k, v, block_table, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, key_row_bytes, value_row_bytes, block_count, page_size_tokens, format, value_format, physical_token_capacity, decode_scalars, chunk_size, chunk_count);
    else if (head_dim == 512) antfly_gqa_attention_decode_f16_warp_stage1_body<512>(partial_acc, partial_meta, q, k, v, block_table, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, key_row_bytes, value_row_bytes, block_count, page_size_tokens, format, value_format, physical_token_capacity, decode_scalars, chunk_size, chunk_count);
}

// tile-codegen:end attention.direct.29 family


// The online update and split publication are one schedule; the identity
// specialization keeps its direct mapping and fixed codecs at compile time.
template<bool Identity, bool Residual = false>
__device__ __forceinline__ void antfly_tq_split_stage1_impl(ANTFLY_CUDA_TQ_SPLIT_STAGE1_PARAMS) {
    if (decode_scalars != 0) {
        kv_position_offset = decode_scalars[4];
        query_position_offset = decode_scalars[1];
        kv_seq_len = decode_scalars[2];
    }

    const float neg_inf = -3.402823466e+38f;
    __shared__ float warp_sums[16];
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    __shared__ float shared_alpha;
    __shared__ float shared_beta;
    unsigned int lane = threadIdx.x;
    unsigned int head = blockIdx.x;
    unsigned int chunk = blockIdx.y;
    if ((Residual ? format != 1u : (!Identity && format != 0u && format != 2u)) ||
        head >= num_heads ||
        chunk >= chunk_count ||
        head_dim > 512u ||
        (head_dim & 31u) != 0u ||
        blockDim.x < head_dim ||
        num_kv_heads == 0u ||
        (num_heads % num_kv_heads) != 0u ||
        key_row_bytes == 0u ||
        value_row_bytes == 0u ||
        chunk_size == 0u) return;

    unsigned int chunk_start = chunk * chunk_size;
    if (chunk_start >= kv_seq_len) return;
    unsigned int chunk_end = chunk_start + chunk_size;

    unsigned int key_start = 0u;
    unsigned int key_end = 0u;
    unsigned int query_pos = query_position_offset;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        unsigned int visible = query_pos - kv_position_offset + 1u;
        key_end = visible < kv_seq_len ? visible : kv_seq_len;
        if (sliding_window != 0u) {
            unsigned int window_start_abs = (query_pos + 1u > sliding_window) ? (query_pos + 1u - sliding_window) : 0u;
            if (window_start_abs > kv_position_offset) {
                key_start = window_start_abs - kv_position_offset;
                if (key_start > key_end) key_start = key_end;
            }
        }
    }

    if (chunk_start < key_start) chunk_start = key_start;
    if (chunk_end > key_end) chunk_end = key_end;

    unsigned int partial_index = head * chunk_count + chunk;
    float* acc_out = partial_acc + partial_index * head_dim;
    float* meta_out = partial_meta + partial_index * 2u;
    if (chunk_start >= chunk_end) {
        if (lane < head_dim) acc_out[lane] = 0.0f;
        if (lane == 0u) {
            meta_out[0] = neg_inf;
            meta_out[1] = 0.0f;
        }
        return;
    }

    unsigned int heads_per_group = num_heads / num_kv_heads;
    unsigned int kv_head = head / heads_per_group;
    unsigned int q_base = head * head_dim;
#define ANTFLY_TQ_SCALAR_SPLIT
#include "../kernels/tq_scalar_online.cuh"

    if (lane < head_dim) acc_out[lane] = acc;
    if (lane == 0u) {
        meta_out[0] = shared_max_score;
        meta_out[1] = shared_denom;
    }
}

// tile-codegen:begin attention.direct.34 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_turbo3_split_stage1_f32(ANTFLY_CUDA_TQ_SPLIT_STAGE1_PARAMS) {
    antfly_tq_split_stage1_impl<false, true>(partial_acc, partial_meta, q, k, v, block_table, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, key_row_bytes, value_row_bytes, block_count, page_size_tokens, format, value_format, physical_token_capacity, decode_scalars, chunk_size, chunk_count);
}
// tile-codegen:end attention.direct.34 family

// tile-codegen:begin attention.direct.16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_split_stage1_f32(ANTFLY_CUDA_TQ_SPLIT_STAGE1_PARAMS) {
    antfly_tq_split_stage1_impl<false >(partial_acc, partial_meta, q, k, v, block_table, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, key_row_bytes, value_row_bytes, block_count, page_size_tokens, format, value_format, physical_token_capacity, decode_scalars, chunk_size, chunk_count);
}
// tile-codegen:end attention.direct.16 family

// tile-codegen:begin attention.direct.17 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_split_stage1_polar4_int8_identity_f32(ANTFLY_CUDA_TQ_SPLIT_STAGE1_PARAMS) {
    antfly_tq_split_stage1_impl<true >(partial_acc, partial_meta, q, k, v, block_table, kv_seq_len, num_heads, num_kv_heads, head_dim, query_position_offset, kv_position_offset, sliding_window, key_row_bytes, value_row_bytes, block_count, page_size_tokens, format, value_format, physical_token_capacity, decode_scalars, chunk_size, chunk_count);
}
// tile-codegen:end attention.direct.17 family

// tile-codegen:begin attention.direct.18 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_split_stage2_f32(
    float* dst,
    const float* partial_acc,
    const float* partial_meta,
    unsigned int num_heads,
    unsigned int head_dim,
    unsigned int kv_seq_len,
    const unsigned int* decode_scalars,
    unsigned int chunk_size,
    unsigned int chunk_count
) {
    if (decode_scalars != 0) {
        kv_seq_len = decode_scalars[2];
    }
    unsigned int active_chunk_count = chunk_count;
    if (chunk_size != 0u) {
        active_chunk_count = (kv_seq_len + chunk_size - 1u) / chunk_size;
        if (active_chunk_count > chunk_count) active_chunk_count = chunk_count;
    }

    const float neg_inf = -3.402823466e+38f;
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    unsigned int lane = threadIdx.x;
    unsigned int head = blockIdx.x;
    if (head >= num_heads || head_dim > 512u || blockDim.x < head_dim || chunk_count == 0u || chunk_count > 128u) return;

    if (lane == 0u) {
        float max_score = neg_inf;
        for (unsigned int chunk = 0u; chunk < active_chunk_count; ++chunk) {
            float score = partial_meta[(head * chunk_count + chunk) * 2u];
            max_score = fmaxf(max_score, score);
        }
        float denom = 0.0f;
        for (unsigned int chunk = 0u; chunk < active_chunk_count; ++chunk) {
            unsigned int partial_index = head * chunk_count + chunk;
            float score = partial_meta[partial_index * 2u];
            float local_denom = partial_meta[partial_index * 2u + 1u];
            if (local_denom > 0.0f && score > neg_inf * 0.5f) denom += local_denom * expf(score - max_score);
        }
        shared_max_score = max_score;
        shared_denom = denom;
    }
    __syncthreads();

    if (lane < head_dim) {
        float acc = 0.0f;
        for (unsigned int chunk = 0u; chunk < active_chunk_count; ++chunk) {
            unsigned int partial_index = head * chunk_count + chunk;
            float score = partial_meta[partial_index * 2u];
            float local_denom = partial_meta[partial_index * 2u + 1u];
            if (local_denom > 0.0f && score > neg_inf * 0.5f) {
                float scale = expf(score - shared_max_score);
                acc += partial_acc[partial_index * head_dim + lane] * scale;
            }
        }
        dst[head * head_dim + lane] = shared_denom > 0.0f ? acc / shared_denom : 0.0f;
    }
}
// tile-codegen:end attention.direct.18 family

// tile-codegen:begin attention.direct.19 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gqa_attention_decode_turboquant_f32(ANTFLY_CUDA_PAGED_ATTENTION_PARAMS) {
    if (decode_scalars != 0) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }

    const unsigned int score_cache_limit = 4096u;
    const float neg_inf = -3.402823466e+38f;
    __shared__ float reduce[512];
    __shared__ float shared_scores[4096];
    __shared__ float shared_max_score;
    __shared__ float shared_denom;
    __shared__ float shared_score;
    __shared__ float shared_turbo3_projected_query[32];
    unsigned int lane = threadIdx.x;
    unsigned int block = blockIdx.x;
    unsigned int total_blocks = batch * q_seq_len * num_heads;
    if (block >= total_blocks || batch != 1u || head_dim > 512u || blockDim.x < head_dim || num_kv_heads == 0u || (num_heads % num_kv_heads) != 0u) return;
    if (key_row_bytes == 0u || base_key_row_bytes == 0u || value_row_bytes == 0u || base_key_row_bytes > key_row_bytes) return;

    unsigned int head = block % num_heads;
    unsigned int tmp = block / num_heads;
    unsigned int qi = tmp % q_seq_len;
    unsigned int b = tmp / q_seq_len;
    unsigned int heads_per_group = num_heads / num_kv_heads;
    unsigned int kv_head = head / heads_per_group;
    unsigned int q_hidden = num_heads * head_dim;
    unsigned int query_pos = query_position_offset + qi;
    unsigned int q_base = (b * q_seq_len + qi) * q_hidden + head * head_dim;
    bool cache_scores = kv_seq_len <= score_cache_limit;
    float scale = rsqrtf((float)head_dim);
    // A warp owns one key. Fold the high dimensions in the same order as the
    // original block-wide tree, then retain key order for the value and denominator.
    extern __shared__ float parallel_scores[];
    unsigned int parallel_score_bytes;
    asm("mov.u32 %0, %%dynamic_smem_size;" : "=r"(parallel_score_bytes));
    if (parallel_score_bytes != 0u && mask_len == 0u) {
        unsigned int key_start = 0u, key_end = 0u;
    if (kv_seq_len != 0u && query_pos >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(unsigned int, query_pos, kv_seq_len, kv_position_offset, sliding_window, key_start, key_end)
    }
        const unsigned int warp_lane = lane & 31u;
        for (unsigned int ki = key_start + (lane >> 5u); ki < key_end; ki += blockDim.x >> 5u) {
            const unsigned int physical = antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
            float score = neg_inf;
            if (physical != 0xffffffffu) {
                const half* key = reinterpret_cast<const half*>(k + tq_row_offset(physical, key_row_bytes)) + kv_head * head_dim;
                float part[8];
#pragma unroll
                for (unsigned int i = 0u; i < 8u; ++i) {
                    const unsigned int d = warp_lane + 32u * i;
                    part[i] = __fmul_rn(q[q_base + d], __half2float(key[d]));
                    if (head_dim == 512u) {
                        part[i] += __fmul_rn(q[q_base + d + 256u], __half2float(key[d + 256u]));
                    }
                }
#pragma unroll
                for (unsigned int i = 0u; i < 4u; ++i) part[i] += part[i + 4u];
                part[0] += part[2];
                part[1] += part[3];
                float sum = part[0] + part[1];
#pragma unroll
                for (unsigned int offset = 16u; offset > 0u; offset >>= 1u)
                    sum += __shfl_down_sync(0xffffffffu, sum, offset);
                score = sum * scale;
            }
            if (warp_lane == 0u) parallel_scores[ki] = score;
        }
        __syncthreads();
        if (lane == 0u) {
            float maximum = neg_inf;
            for (unsigned int ki = key_start; ki < key_end; ++ki) maximum = fmaxf(maximum, parallel_scores[ki]);
            shared_max_score = maximum;
        }
        __syncthreads();
        for (unsigned int ki = key_start + lane; ki < key_end; ki += blockDim.x) {
            float score = parallel_scores[ki];
            parallel_scores[ki] = score > neg_inf * 0.5f ? expf(score - shared_max_score) : 0.0f;
        }
        __syncthreads();
        float acc = 0.0f, denom = 0.0f;
        for (unsigned int ki = key_start; ki < key_end; ++ki) {
            const unsigned int physical = antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
            const float weight = parallel_scores[ki];
            if (lane == 0u) denom += weight;
            if (physical != 0xffffffffu) {
                const half* value = reinterpret_cast<const half*>(v + tq_row_offset(physical, value_row_bytes)) + kv_head * head_dim;
                acc += weight * __half2float(value[lane]);
            }
        }
        if (lane == 0u) shared_denom = denom;
        __syncthreads();
        dst[q_base + lane] = shared_denom > 0.0f ? acc / shared_denom : 0.0f;
        return;
    }
    if (format == 1u && lane < 32u) {
        float projected_query = 0.0f;
        for (unsigned int d = 0u; d < head_dim; ++d) {
            projected_query += antfly_tq_random_sign(kv_head, lane, d) * q[q_base + d];
        }
        shared_turbo3_projected_query[lane] = projected_query;
    }
    if (lane == 0u) shared_max_score = neg_inf;
    __syncthreads();

    for (unsigned int ki = 0u; ki < kv_seq_len; ++ki) {
        unsigned int key_pos = kv_position_offset + ki;        bool valid = key_pos <= query_pos && (sliding_window == 0u || (query_pos - key_pos) < sliding_window);
        if (key_pos > query_pos && attn_or_mask != nullptr) {
            const unsigned long long index = static_cast<unsigned long long>(query_pos) * total_sequence_len + key_pos;
            valid = index < mask_len && attn_or_mask[index] != 0u;
        }
        unsigned int physical_token = antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
        if (physical_token == 0xffffffffu) valid = false;
        const unsigned char* k_row = valid ? k + tq_row_offset(physical_token, key_row_bytes) : k;
        float partial = 0.0f;
        if (valid && lane < head_dim) {
            unsigned int value_index = kv_head * head_dim + lane;
            float key_value = format == 0u
                ? antfly_tq_decode_polar4_at(k_row, value_index)
                : (format == 1u
                    ? antfly_tq_decode_turbo3_at(k_row, value_index)
                    : antfly_tq_f16_value(k_row, value_index));
            partial = q[q_base + lane] * key_value;
        }
        reduce[lane] = partial;
        __syncthreads();
        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
            if (lane < stride) reduce[lane] += reduce[lane + stride];
            __syncthreads();
        }
        if (lane == 0u) {
            float score = neg_inf;
            if (valid) {
                score = reduce[0];
                if (format == 1u) {
                    score += 0.125f * antfly_tq_turbo3_projected_residual_score(shared_turbo3_projected_query, k_row + base_key_row_bytes, kv_head);
                }
                score *= scale;
                if (bias_mode == 1u) score += bias[(head * q_seq_len + qi) * kv_seq_len + ki];
                if (bias_mode == 2u) score += bias[((b * num_heads + head) * q_seq_len + qi) * kv_seq_len + ki];
                shared_max_score = fmaxf(shared_max_score, score);
            }
            if (cache_scores) shared_scores[ki] = score;
        }
        __syncthreads();
    }

    // Lane zero owns the running denominator. Publish it only after every
    // warp has finished reading the adjacent shared score fields.
    float denom = 0.0f;
    __syncthreads();
    float acc = 0.0f;
    for (unsigned int ki = 0u; ki < kv_seq_len; ++ki) {
        unsigned int key_pos = kv_position_offset + ki;        bool valid = key_pos <= query_pos && (sliding_window == 0u || (query_pos - key_pos) < sliding_window);
        if (key_pos > query_pos && attn_or_mask != nullptr) {
            const unsigned long long index = static_cast<unsigned long long>(query_pos) * total_sequence_len + key_pos;
            valid = index < mask_len && attn_or_mask[index] != 0u;
        }
        unsigned int physical_token = antfly_tq_physical_token(ki, block_table, block_count, page_size_tokens, physical_token_capacity);
        if (physical_token == 0xffffffffu) valid = false;
        const unsigned char* k_row = valid ? k + tq_row_offset(physical_token, key_row_bytes) : k;
        if (cache_scores) {
            if (lane == 0u) shared_score = shared_scores[ki];
            __syncthreads();
        } else {
            float partial = 0.0f;
            if (valid && lane < head_dim) {
                unsigned int value_index = kv_head * head_dim + lane;
                float key_value = format == 0u
                    ? antfly_tq_decode_polar4_at(k_row, value_index)
                    : (format == 1u
                        ? antfly_tq_decode_turbo3_at(k_row, value_index)
                        : antfly_tq_f16_value(k_row, value_index));
                partial = q[q_base + lane] * key_value;
            }
            reduce[lane] = partial;
            __syncthreads();
            for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
                if (lane < stride) reduce[lane] += reduce[lane + stride];
                __syncthreads();
            }
            if (lane == 0u) {
                if (valid) {
                    float score = reduce[0];
                    if (format == 1u) {
                        score += 0.125f * antfly_tq_turbo3_projected_residual_score(shared_turbo3_projected_query, k_row + base_key_row_bytes, kv_head);
                    }
                    score *= scale;
                    if (bias_mode == 1u) score += bias[(head * q_seq_len + qi) * kv_seq_len + ki];
                    if (bias_mode == 2u) score += bias[((b * num_heads + head) * q_seq_len + qi) * kv_seq_len + ki];
                    shared_score = score;
                } else {
                    shared_score = neg_inf;
                }
            }
            __syncthreads();
        }
        float e = (valid && shared_score > neg_inf * 0.5f) ? expf(shared_score - shared_max_score) : 0.0f;
        if (lane == 0u) denom += e;
        if (valid && lane < head_dim) {
            const unsigned char* v_row = v + tq_row_offset(physical_token, value_row_bytes);
            float value = antfly_tq_value_at(v_row, kv_head, lane, head_dim, value_format);
            acc += e * value;
        }
        __syncthreads();
    }

    if (lane == 0u) shared_denom = denom;
    __syncthreads();
    if (lane < head_dim) {
        unsigned int out_idx = (b * q_seq_len + qi) * q_hidden + head * head_dim + lane;
        dst[out_idx] = shared_denom > 0.0f ? acc / shared_denom : 0.0f;
    }
}
// tile-codegen:end attention.direct.19 family

__device__ float antfly_q8_0_value_broadcast_scale(const unsigned char* bp, unsigned int lane) {
    float d = 0.0f;
    if (lane == 0u) {
        unsigned short h = (unsigned short)bp[0] | ((unsigned short)bp[1] << 8);
        d = antfly_half_to_float(h);
    }
    d = __shfl_sync(0xffffffffu, d, 0);
    signed char q = (signed char)bp[2u + lane];
    return (float)q * d;
}

template <unsigned int ROWS_PER_BLOCK, unsigned int COLS, unsigned int MODE>
__device__ void antfly_q8_0_tile_rows_cols(
    float* dst,
    const float* input,
    const unsigned char* weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int col_tile = blockIdx.x * COLS;
    unsigned int row_base = blockIdx.y * ROWS_PER_BLOCK;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 32u;
    unsigned int block_tiles = in_dim / 256u;
    __shared__ float partial[ROWS_PER_BLOCK][COLS][256];
    float acc[ROWS_PER_BLOCK][COLS];
#include "../kernels/projection_rows_cols_init.cuh"
    if (tid < 256u) {
        unsigned int sub_block = tid >> 5;
        unsigned int lane = tid & 31u;
        for (unsigned int tile = 0; tile < block_tiles; ++tile) {
            unsigned int block = tile * 8u + sub_block;
            float x[ROWS_PER_BLOCK];
            #pragma unroll
            for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                unsigned int row = row_base + r;
                x[r] = row < rows ? input[row * in_dim + block * 32u + lane] : 0.0f;
            }
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 34u;
                    float q = antfly_q8_0_value(bp, lane);
                    #pragma unroll
                    for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                        acc[r][c] += x[r] * q;
                    }
                }
            }
        }
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) partial[r][c][tid] = acc[r][c];
        }
    }
#include "../kernels/projection_rows_cols_tree.cuh"
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            unsigned int row = row_base + r;
            if (row >= rows) continue;
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col >= out_dim) continue;
                unsigned int idx = row * out_dim + col;
                float y = partial[r][c][0];
#include "../kernels/quant_projection_epilogue.cuh"
            }
        }
    }
}

__device__ float antfly_q4k_value_broadcast_scale(const unsigned char* bp, unsigned int value_index, unsigned int lane);

template <bool Q4K, unsigned int ROWS_PER_BLOCK, unsigned int COLS, unsigned int MODE>
__device__ void antfly_quant_tile_rows_cols_fast(
    float* dst,
    const float* input,
    const unsigned char* weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int col_tile = blockIdx.x * COLS;
    unsigned int row_base = blockIdx.y * ROWS_PER_BLOCK;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / (Q4K ? 256u : 32u);
    unsigned int block_tiles = in_dim / 256u;
    __shared__ float warp_partial[ROWS_PER_BLOCK][COLS][8];
    float acc[ROWS_PER_BLOCK][COLS];
#include "../kernels/projection_rows_cols_init.cuh"
    if (tid < 256u) {
        unsigned int sub_block = warp;
        for (unsigned int tile = 0; tile < block_tiles; ++tile) {
            unsigned int block = Q4K ? tile : tile * 8u + sub_block;
            float x[ROWS_PER_BLOCK];
            #pragma unroll
            for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                unsigned int row = row_base + r;
                x[r] = row < rows ? input[row * in_dim + block * (Q4K ? 256u : 32u) + (Q4K ? tid : lane)] : 0.0f;
            }
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * (Q4K ? 144u : 34u);
                    float q = Q4K ? antfly_q4k_value_broadcast_scale(bp, tid, lane) : antfly_q8_0_value_broadcast_scale(bp, lane);
                    #pragma unroll
                    for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                        acc[r][c] += x[r] * q;
                    }
                }
            }
        }
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                float sum = antfly_device_warp_reduce_sum(acc[r][c]);
                if (lane == 0u) warp_partial[r][c][warp] = sum;
            }
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            unsigned int row = row_base + r;
            if (row >= rows) continue;
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col >= out_dim) continue;
                float y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < 8u; ++w) y += warp_partial[r][c][w];
                unsigned int idx = row * out_dim + col;
#include "../kernels/quant_projection_epilogue.cuh"
            }
        }
    }
}

// tile-codegen:begin quant_cuda.q8_0_tile.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q8_0_f32_tile4_r2(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_q8_0_tile_rows_cols<2u, 4u, 0u>(dst, input, weight, nullptr, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_f32_tile4_r2(ANTFLY_CUDA_QUANT_LINEAR_RESIDUAL_PARAMS) {
    antfly_q8_0_tile_rows_cols<2u, 4u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_gelu_f32_tile4_r2(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q8_0_tile_rows_cols<2u, 4u, 2u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_add_f32_tile4_r2(ANTFLY_CUDA_QUANT_LINEAR_RESIDUAL_PARAMS) {
    antfly_q8_0_tile_rows_cols<2u, 4u, 3u>(dst, input, weight, bias, residual, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_f32_fast_r2c8(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_quant_tile_rows_cols_fast<false, 2u, 8u, 0u>(dst, input, weight, nullptr, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_f32_fast_r2c8(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_quant_tile_rows_cols_fast<false, 2u, 8u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_gelu_f32_fast_r2c8(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_quant_tile_rows_cols_fast<false, 2u, 8u, 2u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_add_f32_fast_r2c8(ANTFLY_CUDA_QUANT_LINEAR_RESIDUAL_PARAMS) {
    antfly_quant_tile_rows_cols_fast<false, 2u, 8u, 3u>(dst, input, weight, bias, residual, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_f32_fast_r4c4(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_quant_tile_rows_cols_fast<false, 4u, 4u, 0u>(dst, input, weight, nullptr, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_f32_fast_r4c4(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_quant_tile_rows_cols_fast<false, 4u, 4u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_gelu_f32_fast_r4c4(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_quant_tile_rows_cols_fast<false, 4u, 4u, 2u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_add_f32_fast_r4c4(ANTFLY_CUDA_QUANT_LINEAR_RESIDUAL_PARAMS) {
    antfly_quant_tile_rows_cols_fast<false, 4u, 4u, 3u>(dst, input, weight, bias, residual, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.q8_0_tile.0 family

// Dequantize Q4_0 into BF16 with exactly the existing F32 multiply and RNE
// conversion. Adjacent threads write adjacent elements rather than each
// thread issuing 32 strided stores. The grid-stride loop preserves the ABI
// and handles partial groups; used by both resident and bounded BF16 staging.
// tile-codegen:begin elementwise.direct.14 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_dequant_q4_0_bf16(unsigned short* dst, const unsigned char* src, unsigned int block_count) {
    const size_t pairs = size_t(block_count) * 16u;
    const size_t stride = size_t(gridDim.x) * blockDim.x;
    for (size_t pair = size_t(blockIdx.x) * blockDim.x + threadIdx.x; pair < pairs; pair += stride) {
        const unsigned char* bp = src + (pair / 16u) * 18u;
        const unsigned short h = unsigned(bp[0]) | (unsigned(bp[1]) << 8u);
        const float d = antfly_half_to_float(h);
        const unsigned char packed = bp[2u + pair % 16u];
        unsigned short* out = dst + (pair / 16u) * 32u + pair % 16u;
        out[0] = antfly_f32_to_bf16(float(int(packed & 15u) - 8) * d);
        out[16] = antfly_f32_to_bf16(float(int(packed >> 4u) - 8) * d);
    }
}
// tile-codegen:end elementwise.direct.14 family

// Repack GGUF Q8_0 blocks (f16 scale followed by 32 signed bytes) into the
// tensor-core layout consumed by antfly_q8_0_tc_value_at: all scales first,
// followed by all quant bytes. The encoded size is unchanged. Doing this on
// the device avoids millions of tiny host memcpy calls and a second H2D copy
// when a Q8 projector is prepared lazily.
// tile-codegen:begin tensor.layout.direct.16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_pack_q8_0_tensor_core(
    unsigned char* dst,
    const unsigned char* src,
    unsigned int block_count
) {
    size_t scale_bytes = (size_t)block_count * 2u;
    size_t quant_bytes = (size_t)block_count * 32u;
    size_t total_bytes = scale_bytes + quant_bytes;
    size_t idx = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    size_t stride = (size_t)gridDim.x * blockDim.x;
    for (; idx < total_bytes; idx += stride) {
        if (idx < scale_bytes) {
            size_t block = idx >> 1u;
            size_t lane = idx & 1u;
            dst[idx] = src[block * 34u + lane];
        } else {
            size_t quant_idx = idx - scale_bytes;
            size_t block = quant_idx >> 5u;
            size_t lane = quant_idx & 31u;
            dst[idx] = src[block * 34u + 2u + lane];
        }
    }
}
// tile-codegen:end tensor.layout.direct.16 family

__device__ __forceinline__ void antfly_store_half_bytes(unsigned char* dst, float value) {
    unsigned short raw = __half_as_ushort(__float2half_rn(value));
    dst[0] = (unsigned char)(raw & 0xffu);
    dst[1] = (unsigned char)(raw >> 8);
}

__device__ __forceinline__ float antfly_device_warp_reduce_max_f32(float v) {
    for (int offset = 16; offset > 0; offset >>= 1) {
        v = fmaxf(v, __shfl_down_sync(0xffffffffu, v, offset));
    }
    return __shfl_sync(0xffffffffu, v, 0);
}

__device__ __forceinline__ int antfly_pack_i8x4(const signed char* values) {
    unsigned int packed = (unsigned int)(unsigned char)values[0];
    packed |= ((unsigned int)(unsigned char)values[1]) << 8;
    packed |= ((unsigned int)(unsigned char)values[2]) << 16;
    packed |= ((unsigned int)(unsigned char)values[3]) << 24;
    return (int)packed;
}

__device__ __forceinline__ int antfly_load_i8x4_aligned(const signed char* values) {
    return *((const int*)values);
}





struct antfly_q4_0_centered_i8x4_pair {
    int low;
    int high;
};

__device__ __forceinline__ antfly_q4_0_centered_i8x4_pair antfly_pack_q4_0_low_high_centered_i8x4(const unsigned char* bp, unsigned int base_lane) {
    const unsigned char* values = bp + 2u + base_lane;
    unsigned int bytes =
        ((unsigned int)values[0]) |
        ((unsigned int)values[1] << 8) |
        ((unsigned int)values[2] << 16) |
        ((unsigned int)values[3] << 24);
    unsigned int low = __vadd4(bytes & 0x0f0f0f0fu, 0xf8f8f8f8u);
    unsigned int high = __vadd4((bytes >> 4) & 0x0f0f0f0fu, 0xf8f8f8f8u);
    antfly_q4_0_centered_i8x4_pair packed;
    packed.low = (int)low;
    packed.high = (int)high;
    return packed;
}

// quant-kernel-codegen:begin Q4 Q8 packed-pair dot (do not edit; run: zig build quant-kernel-codegen -- --write)
__device__ __forceinline__ float antfly_q4_0_q8_1_partial_mmvq2(
    const unsigned char* bp,
    float q8_d,
    unsigned int iqs,
    int q8_low0,
    int q8_high0,
    int q8_low1,
    int q8_high1
) {
    unsigned short q4_d_h = (unsigned short)bp[0] | ((unsigned short)bp[1] << 8);
    float q4_d = antfly_half_to_float(q4_d_h);
    unsigned int base0 = iqs * 4u;
    unsigned int base1 = base0 + 4u;
    antfly_q4_0_centered_i8x4_pair packed0 = antfly_pack_q4_0_low_high_centered_i8x4(bp, base0);
    antfly_q4_0_centered_i8x4_pair packed1 = antfly_pack_q4_0_low_high_centered_i8x4(bp, base1);
    int sumi = __dp4a(packed0.low, q8_low0, 0);
    sumi = __dp4a(packed0.high, q8_high0, sumi);
    sumi = __dp4a(packed1.low, q8_low1, sumi);
    sumi = __dp4a(packed1.high, q8_high1, sumi);
    return q4_d * q8_d * (float)sumi;
}
// quant-kernel-codegen:end Q4 Q8 packed-pair dot

// tile-codegen:begin quant_cuda.quantize_q8_1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
__device__ __forceinline__ void antfly_q8_1_store_block(unsigned char* bp, unsigned int lane, float x) {
    float amax = antfly_device_warp_reduce_max_f32(fabsf(x));
    float d = amax > 0.0f ? amax / 127.0f : 0.0f;
    int q = 0;
    if (d > 0.0f) {
        q = __float2int_rn(x / d);
        q = max(-127, min(127, q));
    }
    bp[4u + lane] = (unsigned char)(signed char)q;
    if (lane == 0u) {
        antfly_store_half_bytes(bp, d);
        bp[2u] = 0u;
        bp[3u] = 0u;
    }
}

__device__ __forceinline__ void antfly_store_q8_1_zero_sum_warp(unsigned char* dst_q8,
    unsigned int row, unsigned int out_row_blocks, unsigned int q8_out_block,
    unsigned int lane, float x) {
    antfly_q8_1_store_block(dst_q8 + (row * out_row_blocks + q8_out_block) * 36u, lane, x);
}

template<bool Gated>
__device__ __forceinline__ void antfly_quantize_q8_1_rows_impl(
    unsigned char* dst,
    const float* gate,
    const float* up,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int activation
) {
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int warps_per_block = blockDim.x >> 5;
    unsigned int row_blocks = in_dim / 32u;
    unsigned int q8_block = blockIdx.x * warps_per_block + warp;
    unsigned int total_blocks = rows * row_blocks;
    if (q8_block >= total_blocks) return;

    unsigned int row = q8_block / row_blocks;
    unsigned int block = q8_block - row * row_blocks;
    unsigned int index = row * in_dim + block * 32u + lane;
    float x = Gated ? antfly_decoder_activation_precise_f32(gate[index], activation) * up[index] : gate[index];
    antfly_q8_1_store_block(dst + q8_block * 36u, lane, x);
}

extern "C" __global__ void antfly_quantize_f32_q8_1_rows(
    unsigned char* dst,
    const float* input,
    unsigned int rows,
    unsigned int in_dim
) {
    antfly_quantize_q8_1_rows_impl<false>(dst, input, nullptr, rows, in_dim, 0u);
}

extern "C" __global__ void antfly_quantize_gated_f32_q8_1_rows(
    unsigned char* dst,
    const float* gate,
    const float* up,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int activation
) {
    antfly_quantize_q8_1_rows_impl<true>(dst, gate, up, rows, in_dim, activation);
}
// tile-codegen:end quant_cuda.quantize_q8_1 family



// tile-codegen:begin quant_cuda.q4_q8.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
template <unsigned int COLS, unsigned int WARPS, bool Checked = true, bool FullTile = false>
__device__ __forceinline__ void antfly_store_q4_0_cols_warp_sum_warps(
    float* dst,
    unsigned int row,
    unsigned int out_dim,
    unsigned int col_tile,
    const float* acc,
    float* warp_partial,
    unsigned int tid,
    unsigned int lane,
    unsigned int warp
) {
    #pragma unroll
    for (unsigned int c = 0; c < COLS; ++c) {
        float sum = antfly_device_warp_reduce_sum(acc[c]);
        if (lane == 0u && (!Checked || warp < WARPS)) warp_partial[c * WARPS + warp] = sum;
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) {
            unsigned int col = col_tile + c;
            if (FullTile || col < out_dim) {
                float y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < WARPS; ++w) y += warp_partial[c * WARPS + w];
                dst[row * out_dim + col] = y;
            }
        }
    }
}
// tile-codegen:end quant_cuda.q4_q8.0 family

// tile-codegen:begin projection.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q8_0_f32(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * out_dim;
    if (idx >= total) return;
    unsigned int row = idx / out_dim;
    unsigned int col = idx - row * out_dim;
    unsigned int row_blocks = in_dim / 32u;
    float acc = 0.0f;
    for (unsigned int block = 0; block < row_blocks; ++block) {
        const unsigned char* bp = weight + (col * row_blocks + block) * 34u;
        unsigned short h = (unsigned short)bp[0] | ((unsigned short)bp[1] << 8);
        float d = antfly_half_to_float(h);
        for (unsigned int i = 0; i < 32u; ++i) {
            signed char q = (signed char)bp[2u + i];
            acc += input[row * in_dim + block * 32u + i] * ((float)q * d);
        }
    }
    dst[idx] = acc;
}
// tile-codegen:end projection.direct.2 family

template <unsigned int COLS>
__device__ void antfly_q8_0_tile_cols(
    float* dst,
    const float* input,
    const unsigned char* weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int col_tile = blockIdx.x * COLS;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float partial[COLS][256];
    float acc[COLS];
    #pragma unroll
    for (unsigned int c = 0; c < COLS; ++c) acc[c] = 0.0f;

    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        float x = input[row * in_dim + i];
        unsigned int block = i / 32u;
        unsigned int lane = i - block * 32u;
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 34u;
                acc[c] += x * antfly_q8_0_value(bp, lane);
            }
        }
    }
    #pragma unroll
    for (unsigned int c = 0; c < COLS; ++c) partial[c][tid] = acc[c];
    __syncthreads();
    for (unsigned int stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) {
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) partial[c][tid] += partial[c][tid + stride];
        }
        __syncthreads();
    }
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) dst[row * out_dim + col] = partial[c][0];
        }
    }
}

// tile-codegen:begin quant_cuda.q8_0_tile.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q8_0_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_q8_0_tile_cols<4u>(dst, input, weight, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.q8_0_tile.1 family

// tile-codegen:begin projection.direct.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q8_0_gated_down_f32_tile4(ANTFLY_CUDA_QUANT_GATED_DOWN_PARAMS) {
    unsigned int col_tile = blockIdx.x * 4u;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float partial[4][256];
    float acc[4];
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) acc[c] = 0.0f;

    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        unsigned int input_idx = row * in_dim + i;
        float x = antfly_decoder_activation_precise_f32(gate[input_idx], activation) * up[input_idx];
        unsigned int block = i / 32u;
        unsigned int lane = i - block * 32u;
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 34u;
                acc[c] += x * antfly_q8_0_value(bp, lane);
            }
        }
    }
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) partial[c][tid] = acc[c];
#include "../kernels/quant_tile4_publish.cuh"
}
// tile-codegen:end projection.direct.3 family

// tile-codegen:begin projection.direct.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_f32(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * out_dim;
    if (idx >= total) return;
    unsigned int row = idx / out_dim;
    unsigned int col = idx - row * out_dim;
    unsigned int row_blocks = in_dim / 32u;
    float acc = 0.0f;
    for (unsigned int block = 0; block < row_blocks; ++block) {
        const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
        for (unsigned int i = 0; i < 32u; ++i) {
            acc += input[row * in_dim + block * 32u + i] * antfly_q4_0_value(bp, i);
        }
    }
    dst[idx] = acc;
}
// tile-codegen:end projection.direct.4 family

template <unsigned int COLS, unsigned int WARPS = 8u, bool Gated = false>
__device__ __forceinline__ void antfly_q4_0_tile_cols_at(
    float* dst,
    const float* input,
    const unsigned char* weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int row,
    unsigned int col_tile,
    const float* up = nullptr,
    unsigned int activation = 0u
) {
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[COLS][WARPS];
    float acc[COLS];
    #pragma unroll
    for (unsigned int c = 0; c < COLS; ++c) acc[c] = 0.0f;

    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        float x = Gated ? antfly_decoder_activation_precise_f32(input[row * in_dim + i], activation) * up[row * in_dim + i] : input[row * in_dim + i];
        unsigned int block = i / 32u;
        unsigned int lane = i - block * 32u;
        unsigned int q_offset = 2u + (lane & 15u);
        unsigned int high_nibble = lane >> 4u;
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc[c] += x * antfly_q4_0_value_nibble(bp, q_offset, high_nibble);
            }
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<COLS, WARPS, (WARPS != 8u)>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}

template <unsigned int COLS, unsigned int WARPS = 8u, bool Gated = false>
__device__ __forceinline__ void antfly_q4_0_tile_cols(
    float* dst,
    const float* input,
    const unsigned char* weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    const float* up = nullptr,
    unsigned int activation = 0u
) {
    antfly_q4_0_tile_cols_at<COLS, WARPS, Gated>(dst, input, weight, rows, in_dim, out_dim, blockIdx.y, blockIdx.x * COLS, up, activation);
}

// tile-codegen:begin quant_cuda.q4_0_tile.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_q4_0_tile_cols<4u>(dst, input, weight, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_0_f32_tile4_w4(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_q4_0_tile_cols<4u, 4u>(dst, input, weight, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.q4_0_tile.0 family

// Packed-input MMV traversal; callers retain their exact shared arrays and epilogues.
// tile-codegen:begin quant_cuda.q4_q8.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
template<unsigned int Cols>
__device__ __forceinline__ void antfly_q4_0_q8_1_cols_partial(
    float (&acc)[Cols], const unsigned char* q8_input, const unsigned char* weight,
    unsigned int row, unsigned int row_blocks, unsigned int out_dim,
    unsigned int col_tile, bool full_tile, unsigned int tid
) {
    #pragma unroll
    for (unsigned int c = 0; c < Cols; ++c) acc[c] = 0.0f;

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        if (full_tile) {
            #pragma unroll
            for (unsigned int c = 0u; c < Cols; ++c) {
                unsigned int col = col_tile + c;
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        } else {
            #pragma unroll
            for (unsigned int c = 0u; c < Cols; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                    acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                }
            }
        }
    }
}
// tile-codegen:end quant_cuda.q4_q8.1 family

// tile-codegen:begin quant_cuda.q4_0_tile.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    unsigned int col_tile = blockIdx.x * 4u;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[4][4];
    float acc[4];
    bool full_tile = col_tile + 3u < out_dim;
    antfly_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, row, row_blocks, out_dim, col_tile, full_tile, tid);
    antfly_store_q4_0_cols_warp_sum_warps<4u, 4u>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}

extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_e4b_attn_2048(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight
) {
    const unsigned int cols = 4u;
    const unsigned int row_blocks = 64u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float warp_partial[4][4];
    float acc[4];
    antfly_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, 0u, row_blocks, 0u, col_tile, true, tid);
    antfly_store_q4_0_cols_warp_sum_warps<4u, 4u, true, true>(dst, 0u, 0u, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}

extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_e4b_attn_4096(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight
) {
    const unsigned int cols = 4u;
    const unsigned int row_blocks = 128u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float warp_partial[4][4];
    float acc[4];
    antfly_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, 0u, row_blocks, 0u, col_tile, true, tid);
    antfly_store_q4_0_cols_warp_sum_warps<4u, 4u, true, true>(dst, 0u, 0u, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}

extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_w8(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    unsigned int col_tile = blockIdx.x * 4u;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[4][8];
    float acc[4];
    bool full_tile = col_tile + 3u < out_dim;
    antfly_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, row, row_blocks, out_dim, col_tile, full_tile, tid);
    antfly_store_q4_0_cols_warp_sum_warps<4u, 8u>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
#include "../kernels/routed_q4_q8_warp_columns.cuh"

// Two output columns share the Q8 input correction. Keep the original
// half-block dot products and the original order of the inter-warp fold.
template<unsigned Warps>
__device__ __forceinline__ void antfly_q4_q8_two_columns(
    float* dst, const unsigned char* input, const unsigned char* weight,
    unsigned blocks, unsigned column) {
    const unsigned tid = threadIdx.x;
    const unsigned iqs = (tid & 1u) * 2u;
    float sums[2] = {};
    for (unsigned block = tid / 2; block < blocks; block += Warps * 16) {
        const unsigned char* q8_bp = input + block * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
        constexpr int ones = 0x01010101;
        int input_sum = __dp4a(q8_low0, ones, 0);
        input_sum = __dp4a(q8_high0, ones, input_sum);
        input_sum = __dp4a(q8_low1, ones, input_sum);
        const int correction = -8 * __dp4a(q8_high1, ones, input_sum);
        #pragma unroll
        for (unsigned c = 0; c < 2; ++c) {
            const unsigned char* bp = weight + ((size_t)(column + c) * blocks + block) * 18u;
            sums[c] += antfly_routed_q4_q8_dot_half_block(bp, q8_d, iqs,
                correction, q8_low0, q8_high0, q8_low1, q8_high1);
        }
    }
    __shared__ float partial[2][Warps];
    #pragma unroll
    for (unsigned c = 0; c < 2; ++c) {
        const float sum = antfly_device_warp_reduce_sum(sums[c]);
        if ((tid & 31u) == 0) partial[c][tid / 32] = sum;
    }
    __syncthreads();
    if (tid < 2) {
        float sum = 0.0f;
        #pragma unroll
        for (unsigned w = 0; w < Warps; ++w) sum += partial[tid][w];
        dst[column + tid] = sum;
    }
}

extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile2_w8(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    antfly_q4_q8_two_columns<8>(dst, q8_input, weight, in_dim / 32u, blockIdx.x * 2u);
}

extern "C" __global__ void antfly_linear_q4_0_qkv_q8_1_f32_tile2_w4(ANTFLY_CUDA_Q8_INPUT_QKV_PARAMS) {
    const unsigned column = blockIdx.x * 2u;
    if (column < q_out_dim) {
        antfly_q4_q8_two_columns<4>(dst_q, q8_input, weight_q, in_dim / 32u, column);
    } else if (column < q_out_dim + kv_out_dim) {
        antfly_q4_q8_two_columns<4>(dst_k, q8_input, weight_k, in_dim / 32u, column - q_out_dim);
    } else {
        antfly_q4_q8_two_columns<4>(dst_v, q8_input, weight_v, in_dim / 32u, column - q_out_dim - kv_out_dim);
    }
}
#endif
// tile-codegen:end quant_cuda.q4_0_tile.1 family

// tile-codegen:begin projection.q4q8.rows family (do not edit; run: zig build tile-kernel-codegen -- --write)
template<unsigned int Rows>
__device__ __forceinline__ void antfly_q4_0_q8_1_rows_impl(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    static_assert(Rows == 4u || Rows == 8u, "the two-row operand schedule is independently specialized");
    const unsigned int cols = 4u;
    const unsigned int rows_per_block = Rows;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int row_base = blockIdx.y * rows_per_block;
    if (row_base >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[Rows][4][8];
    bool full_tile = col_tile + 3u < out_dim;
    float acc[Rows][4];
    #pragma unroll
    for (unsigned int r = 0u; r < rows_per_block; ++r) {
        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) acc[r][c] = 0.0f;
    }

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        float q8_d[Rows];
        int q8_low0[Rows];
        int q8_high0[Rows];
        int q8_low1[Rows];
        int q8_high1[Rows];
        unsigned int q8_base0 = iqs * 4u;
        unsigned int q8_base1 = q8_base0 + 4u;
        #pragma unroll
        for (unsigned int r = 0u; r < rows_per_block; ++r) {
            unsigned int row = row_base + r;
            if (row < rows) {
                const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
                unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
                q8_d[r] = antfly_half_to_float(q8_d_h);
                const signed char* q8_values = (const signed char*)(q8_bp + 4u);
                q8_low0[r] = antfly_load_i8x4_aligned(q8_values + q8_base0);
                q8_high0[r] = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
                q8_low1[r] = antfly_load_i8x4_aligned(q8_values + q8_base1);
                q8_high1[r] = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);
            } else {
                q8_d[r] = 0.0f;
                q8_low0[r] = 0;
                q8_high0[r] = 0;
                q8_low1[r] = 0;
                q8_high1[r] = 0;
            }
        }

        if (full_tile) {
            #pragma unroll
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                #pragma unroll
                for (unsigned int r = 0u; r < rows_per_block; ++r) {
                    if (row_base + r < rows) {
                        acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d[r], iqs, q8_low0[r], q8_high0[r], q8_low1[r], q8_high1[r]);
                    }
                }
            }
        } else {
            #pragma unroll
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                    #pragma unroll
                    for (unsigned int r = 0u; r < rows_per_block; ++r) {
                        if (row_base + r < rows) {
                            acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d[r], iqs, q8_low0[r], q8_high0[r], q8_low1[r], q8_high1[r]);
                        }
                    }
                }
            }
        }
    }

    #pragma unroll
    for (unsigned int r = 0u; r < rows_per_block; ++r) {
        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            float sum = antfly_device_warp_reduce_sum(acc[r][c]);
            if (lane == 0u && warp < 8u) warp_partial[r][c][warp] = sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int r = 0u; r < rows_per_block; ++r) {
            unsigned int row = row_base + r;
            if (row < rows) {
                #pragma unroll
                for (unsigned int c = 0u; c < cols; ++c) {
                    unsigned int col = col_tile + c;
                    if (col < out_dim) {
                        float y = 0.0f;
                        #pragma unroll
                        for (unsigned int w = 0u; w < 8u; ++w) y += warp_partial[r][c][w];
                        dst[row * out_dim + col] = y;
                    }
                }
            }
        }
    }

}

// tile-codegen:end projection.q4q8.rows family

// tile-codegen:begin residual.stream_hyperconn.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_stream_rms_norm_weighted_f32(
    float* dst, const float* input, const float* weight,
    unsigned int streams, unsigned int hidden, float eps
) {
    const unsigned int block = blockIdx.x;
    const unsigned int stream = block % streams;
    const size_t base = (size_t)block * hidden;
    const size_t weight_base = (size_t)stream * hidden;
    __shared__ float partial[256];
    const float scale = antfly_row_rms_tree_inverse(hidden, eps, partial,
        [&](unsigned i) { return input[base + i]; });
    for (unsigned int i = threadIdx.x; i < hidden; i += blockDim.x) {
        const size_t idx = base + i;
        dst[idx] = (input[idx] * scale) * weight[weight_base + i];
    }
}

// tile-codegen:end residual.stream_hyperconn.0 family

// tile-codegen:begin residual.stream_hyperconn.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_stream_gate_silu_f32(
    float* gate_input, float* inject, const float* raw_low,
    unsigned int rows, unsigned int low_width, unsigned int gate_width,
    unsigned int inject_width, float scale
) {
    const size_t i = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    const size_t total = (size_t)rows * low_width;
    if (i >= total) return;
    const unsigned int row = (unsigned int)(i / low_width);
    const unsigned int col = (unsigned int)(i - (size_t)row * low_width);
    const float value = raw_low[i] * scale;
    if (col < gate_width) {
        gate_input[(size_t)row * gate_width + col] = antfly_decoder_activation_precise_f32(value, 2u);
        return;
    }
    const unsigned int inject_col = col - gate_width;
    if (inject_col < inject_width) inject[(size_t)row * inject_width + inject_col] = value;
}

// tile-codegen:end residual.stream_hyperconn.1 family

// tile-codegen:begin residual.stream_hyperconn.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_stream_gated_reduce_f32(
    float* mixed, const float* normed, const float* gate,
    unsigned int rows, unsigned int streams, unsigned int hidden
) {
    const size_t idx = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    const size_t total = (size_t)rows * hidden;
    if (idx >= total) return;
    const unsigned int row = (unsigned int)(idx / hidden);
    const unsigned int col = (unsigned int)(idx - (size_t)row * hidden);
    const size_t row_base = (size_t)row * streams * hidden;
    float sum = 0.0f;
    for (unsigned int s = 0; s < streams; ++s) {
        const size_t off = row_base + (size_t)s * hidden + col;
        const float gated_sigmoid = 1.0f / (1.0f + expf(-gate[off]));
        sum = __fadd_rn(sum, __fmul_rn(normed[off], gated_sigmoid));
    }
    mixed[idx] = sum * (1.0f / (float)streams);
}

// tile-codegen:end residual.stream_hyperconn.2 family

// tile-codegen:begin residual.stream_hyperconn.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_stream_residual_gate_f32(
    float* out, const float* res, const float* update, const float* inject,
    unsigned int rows, unsigned int streams, unsigned int hidden
) {
    const size_t idx = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int stream_width = streams * hidden;
    const size_t total = (size_t)rows * stream_width;
    if (idx >= total) return;
    const unsigned int row = (unsigned int)(idx / stream_width);
    const unsigned int rem = (unsigned int)(idx - (size_t)row * stream_width);
    const unsigned int stream = rem / hidden;
    const unsigned int col = rem - stream * hidden;
    const float gate_sigmoid = 1.0f / (1.0f + expf(-inject[(size_t)row * streams + stream]));
    const float doubled = gate_sigmoid * 2.0f;
    out[idx] = __fadd_rn(res[idx], __fmul_rn(update[(size_t)row * hidden + col], doubled));
}
// tile-codegen:end residual.stream_hyperconn.3 family

// Named two-row operand staging retains SM100 register usage (32 versus 40).
// tile-codegen:begin projection.direct.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_w8_rows2(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    const unsigned int cols = 4u;
    const unsigned int rows_per_block = 2u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int row0 = blockIdx.y * rows_per_block;
    if (row0 >= rows) return;
    unsigned int row1 = row0 + 1u;
    bool has_row1 = row1 < rows;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[2][4][8];
    float acc0[4];
    float acc1[4];
    bool full_tile = col_tile + 3u < out_dim;
    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) {
        acc0[c] = 0.0f;
        acc1[c] = 0.0f;
    }

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp0 = q8_input + (row0 * row_blocks + block) * 36u;
        unsigned short q8_d0_h = (unsigned short)q8_bp0[0] | ((unsigned short)q8_bp0[1] << 8);
        float q8_d0 = antfly_half_to_float(q8_d0_h);
        const signed char* q8_values0 = (const signed char*)(q8_bp0 + 4u);
        unsigned int q8_base0 = iqs * 4u;
        unsigned int q8_base1 = q8_base0 + 4u;
        int q8_low0_0 = antfly_load_i8x4_aligned(q8_values0 + q8_base0);
        int q8_high0_0 = antfly_load_i8x4_aligned(q8_values0 + q8_base0 + 16u);
        int q8_low1_0 = antfly_load_i8x4_aligned(q8_values0 + q8_base1);
        int q8_high1_0 = antfly_load_i8x4_aligned(q8_values0 + q8_base1 + 16u);

        float q8_d1 = 0.0f;
        int q8_low0_1 = 0;
        int q8_high0_1 = 0;
        int q8_low1_1 = 0;
        int q8_high1_1 = 0;
        if (has_row1) {
            const unsigned char* q8_bp1 = q8_input + (row1 * row_blocks + block) * 36u;
            unsigned short q8_d1_h = (unsigned short)q8_bp1[0] | ((unsigned short)q8_bp1[1] << 8);
            q8_d1 = antfly_half_to_float(q8_d1_h);
            const signed char* q8_values1 = (const signed char*)(q8_bp1 + 4u);
            q8_low0_1 = antfly_load_i8x4_aligned(q8_values1 + q8_base0);
            q8_high0_1 = antfly_load_i8x4_aligned(q8_values1 + q8_base0 + 16u);
            q8_low1_1 = antfly_load_i8x4_aligned(q8_values1 + q8_base1);
            q8_high1_1 = antfly_load_i8x4_aligned(q8_values1 + q8_base1 + 16u);
        }

        if (full_tile) {
            #pragma unroll
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc0[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d0, iqs, q8_low0_0, q8_high0_0, q8_low1_0, q8_high1_0);
                if (has_row1) acc1[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d1, iqs, q8_low0_1, q8_high0_1, q8_low1_1, q8_high1_1);
            }
        } else {
            #pragma unroll
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                    acc0[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d0, iqs, q8_low0_0, q8_high0_0, q8_low1_0, q8_high1_0);
                    if (has_row1) acc1[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d1, iqs, q8_low0_1, q8_high0_1, q8_low1_1, q8_high1_1);
                }
            }
        }
    }

    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) {
        float sum0 = antfly_device_warp_reduce_sum(acc0[c]);
        float sum1 = antfly_device_warp_reduce_sum(acc1[c]);
        if (lane == 0u && warp < 8u) {
            warp_partial[0][c][warp] = sum0;
            warp_partial[1][c][warp] = sum1;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < cols; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                float y0 = 0.0f;
                float y1 = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < 8u; ++w) {
                    y0 += warp_partial[0][c][w];
                    y1 += warp_partial[1][c][w];
                }
                dst[row0 * out_dim + col] = y0;
                if (has_row1) dst[row1 * out_dim + col] = y1;
            }
        }
    }
}
// tile-codegen:end projection.direct.5 family

// tile-codegen:begin quant_cuda.q4_0_tile.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_w8_rows4(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    antfly_q4_0_q8_1_rows_impl<4u>(dst, q8_input, weight, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_w8_rows8_c4(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    antfly_q4_0_q8_1_rows_impl<8u>(dst, q8_input, weight, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_w8_e4b_down(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight
) {
    const unsigned int cols = 4u;
    const unsigned int row_blocks = 320u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float warp_partial[4][8];
    float acc[4];
    antfly_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, 0u, row_blocks, 0u, col_tile, true, tid);
    antfly_store_q4_0_cols_warp_sum_warps<4u, 8u, true, true>(dst, 0u, 0u, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
// tile-codegen:end quant_cuda.q4_0_tile.2 family

// tile-codegen:begin projection.direct.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_w8_e4b_down_rows(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight
) {
    const unsigned int cols = 4u;
    const unsigned int row_blocks = 320u;
    const unsigned int out_dim = 2560u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int row = blockIdx.y;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float warp_partial[4][8];
    float acc[4];
    antfly_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, row, row_blocks, 0u, col_tile, true, tid);
    antfly_store_q4_0_cols_warp_sum_warps<4u, 8u, true, true>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
// tile-codegen:end projection.direct.6 family

// tile-codegen:begin quant_cuda.q4_0_tile.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile4_w10_e4b_down(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight
) {
    const unsigned int cols = 4u;
    const unsigned int row_blocks = 320u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float warp_partial[4][10];
    float acc[4];
    antfly_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, 0u, row_blocks, 0u, col_tile, true, tid);
    antfly_store_q4_0_cols_warp_sum_warps<4u, 10u, true, true>(dst, 0u, 0u, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
// tile-codegen:end quant_cuda.q4_0_tile.3 family

// tile-codegen:begin projection.direct.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_tile8(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    const unsigned int cols = 8u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[8][4];
    float acc[8];
    bool full_tile = col_tile + 7u < out_dim;
    antfly_q4_0_q8_1_cols_partial<8u>(acc, q8_input, weight, row, row_blocks, out_dim, col_tile, full_tile, tid);
    antfly_store_q4_0_cols_warp_sum_warps<8u, 4u>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
// tile-codegen:end projection.direct.7 family

// tile-codegen:begin quant_cuda.q4_0_tile.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_f32_tile8(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_q4_0_tile_cols<8u>(dst, input, weight, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.q4_0_tile.4 family

// Keep activation in the exported epilogue: factoring it into the shared
// dot helper changes NVCC libdevice inlining and raises SM89/SM90 register use.
// Only the matching dot traversal is shared. Activation stays in the exported
// epilogue to preserve libdevice inlining and architecture register budgets.
template <unsigned int WARPS>
__device__ __forceinline__ void antfly_q4_0_activation_slice_partials(
    const float* input, const unsigned char* weight,
    unsigned int in_dim, unsigned int out_dim, unsigned int row,
    unsigned int col_tile, unsigned int tid, unsigned int lane, unsigned int warp,
    float (&warp_partial)[4][WARPS]
) {
    unsigned int row_blocks = in_dim / 32u;
    float acc[4];
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) acc[c] = 0.0f;

    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        float x = input[row * in_dim + i];
        unsigned int block = i / 32u;
        unsigned int lane = i - block * 32u;
        unsigned int q_offset = 2u + (lane & 15u);
        unsigned int high_nibble = lane >> 4u;
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc[c] += x * antfly_q4_0_value_nibble(bp, q_offset, high_nibble);
            }
        }
    }

    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) {
        float sum = antfly_device_warp_reduce_sum(acc[c]);
        if (lane == 0u && (WARPS == 8u || warp < WARPS)) warp_partial[c][warp] = sum;
    }
}

// tile-codegen:begin quant_cuda.q4_0_tile.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_activation_slice_last_dim_f32_tile4(ANTFLY_CUDA_LINEAR_Q4_0_ACTIVATION_SLICE_LAST_DIM_F32_TILE4_PARAMS) {
    unsigned int col_tile = blockIdx.x * 4u;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float warp_partial[4][8];
    antfly_q4_0_activation_slice_partials<8u>(input, weight, in_dim, out_dim, row, col_tile, tid, lane, warp, warp_partial);
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                float y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < 8u; ++w) y += warp_partial[c][w];
                dst[row * out_dim + col] =
                    antfly_decoder_activation_precise_f32(y, activation) *
                    source[row * source_cols + source_start + col];
            }
        }
    }
}

extern "C" __global__ void antfly_linear_q4_0_activation_slice_last_dim_f32_tile4_w4(ANTFLY_CUDA_LINEAR_Q4_0_ACTIVATION_SLICE_LAST_DIM_F32_TILE4_PARAMS) {
    unsigned int col_tile = blockIdx.x * 4u;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float warp_partial[4][4];
    antfly_q4_0_activation_slice_partials<4u>(input, weight, in_dim, out_dim, row, col_tile, tid, lane, warp, warp_partial);
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                float y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < 4u; ++w) y += warp_partial[c][w];
                dst[row * out_dim + col] =
                    antfly_decoder_activation_precise_f32(y, activation) *
                    source[row * source_cols + source_start + col];
            }
        }
    }
}
// tile-codegen:end quant_cuda.q4_0_tile.5 family

// tile-codegen:begin projection.direct.8 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_activation_slice_last_dim_q8_1_f32_tile4(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight,
    const float* source,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int source_cols,
    unsigned int source_start,
    unsigned int activation
) {
    unsigned int col_tile = blockIdx.x * 4u;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[4][8];
    float acc[4];
    bool full_tile = col_tile + 3u < out_dim;
    antfly_q4_0_q8_1_cols_partial<4u>(acc, q8_input, weight, row, row_blocks, out_dim, col_tile, full_tile, tid);
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) {
        float sum = antfly_device_warp_reduce_sum(acc[c]);
        if (lane == 0u && warp < 8u) warp_partial[c][warp] = sum;
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (full_tile || col < out_dim) {
                float y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < (blockDim.x >> 5); ++w) y += warp_partial[c][w];
                dst[row * out_dim + col] =
                    antfly_decoder_activation_precise_f32(y, activation) *
                    source[row * source_cols + source_start + col];
            }
        }
    }
}
// tile-codegen:end projection.direct.8 family

// tile-codegen:begin quant_cuda.q4_0_tile.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_gated_down_f32_tile4(ANTFLY_CUDA_QUANT_GATED_DOWN_PARAMS) {
    antfly_q4_0_tile_cols<4u, 8u, true>(dst, gate, weight, rows, in_dim, out_dim, up, activation);
}

extern "C" __global__ void antfly_linear_q4_0_gated_down_f32_tile4_w4(ANTFLY_CUDA_QUANT_GATED_DOWN_PARAMS) {
    antfly_q4_0_tile_cols<4u, 4u, true>(dst, gate, weight, rows, in_dim, out_dim, up, activation);
}

extern "C" __global__ void antfly_linear_q4_0_gated_down_f32_tile8(ANTFLY_CUDA_QUANT_GATED_DOWN_PARAMS) {
    antfly_q4_0_tile_cols<8u, 8u, true>(dst, gate, weight, rows, in_dim, out_dim, up, activation);
}

extern "C" __global__ void antfly_linear_q4_0_gated_down_f32_tile16(ANTFLY_CUDA_QUANT_GATED_DOWN_PARAMS) {
    antfly_q4_0_tile_cols<16u, 8u, true>(dst, gate, weight, rows, in_dim, out_dim, up, activation);
}
// tile-codegen:end quant_cuda.q4_0_tile.6 family


// Q6_K blocks have an even 210-byte stride. Two aligned 16-bit loads
// handle either 32-bit alignment without misaligned word reads. Unpack all
// four bytes together, then sign-extend each six-bit value independently.
__device__ __forceinline__ unsigned antfly_load_q6_u32_2aligned(const unsigned char* p) {
    const unsigned short* h = (const unsigned short*)p;
    return unsigned(h[0]) | (unsigned(h[1]) << 16);
}

__device__ __forceinline__ int antfly_pack_q6k_i8x4_sub(const unsigned char* bp, unsigned sub, unsigned offset) {
    unsigned half = sub >> 3, group = (sub & 7) >> 1, lbase = (sub & 1) * 16 + offset;
    unsigned lo = antfly_load_q6_u32_2aligned(bp + half * 64 + (group & 1) * 32 + lbase);
    unsigned hi = antfly_load_q6_u32_2aligned(bp + 128 + half * 32 + lbase);
    unsigned q = ((lo >> ((group >> 1) * 4)) & 0x0f0f0f0fu) | (((hi >> (group * 2)) & 0x03030303u) << 4);
    unsigned sign = (~q) & 0x20202020u;
    return int((q ^ 0x20202020u) | (sign << 1) | (sign << 2));
}


__device__ float antfly_q4k_value_broadcast_scale(const unsigned char* bp, unsigned int value_index, unsigned int lane) {
    unsigned int sub = value_index / 32u;
    unsigned int chunk = value_index / 64u;
    float d = 0.0f;
    float dmin = 0.0f;
    int scale_i = 0;
    int min_i = 0;
    if (lane == 0u) {
        unsigned short dh = (unsigned short)bp[0] | ((unsigned short)bp[1] << 8);
        unsigned short dminh = (unsigned short)bp[2] | ((unsigned short)bp[3] << 8);
        d = antfly_half_to_float(dh);
        dmin = antfly_half_to_float(dminh);
        const unsigned char* scales = bp + 4u;
        scale_i = antfly_q4k_scale(scales, sub);
        min_i = antfly_q4k_min(scales, sub);
    }
    d = __shfl_sync(0xffffffffu, d, 0);
    dmin = __shfl_sync(0xffffffffu, dmin, 0);
    scale_i = __shfl_sync(0xffffffffu, scale_i, 0);
    min_i = __shfl_sync(0xffffffffu, min_i, 0);
    const unsigned char* qs = bp + 16u;
    unsigned char packed = qs[chunk * 32u + lane];
    unsigned int q = (sub & 1u) == 0u ? (unsigned int)(packed & 0x0fu) : (unsigned int)(packed >> 4u);
    return (d * (float)scale_i) * (float)q - (dmin * (float)min_i);
}

static constexpr unsigned int ANTFLY_QTC_M = 64u;
static constexpr unsigned int ANTFLY_QTC_N = 32u;
static constexpr unsigned int ANTFLY_QTC_K = 16u;
static constexpr unsigned int ANTFLY_QTC_THREADS = 256u;

__device__ __forceinline__ half antfly_half_from_le(const unsigned char* src) {
    unsigned short bits = (unsigned short)src[0] | ((unsigned short)src[1] << 8);
    return __ushort_as_half(bits);
}

__device__ __forceinline__ half antfly_q8_0_tc_value_at(
    const unsigned char* packed,
    unsigned int out_dim,
    unsigned int col,
    unsigned int row_blocks,
    unsigned int k_abs
) {
    unsigned int block = k_abs / 32u;
    unsigned int lane = k_abs & 31u;
    unsigned int block_index = col * row_blocks + block;
    unsigned int block_count = out_dim * row_blocks;
    half d = antfly_half_from_le(packed + block_index * 2u);
    signed char q = (signed char)packed[block_count * 2u + block_index * 32u + lane];
    return __float2half_rn((float)q * __half2float(d));
}

__device__ __forceinline__ half antfly_q4_k_tc_value_at(
    const unsigned char* packed,
    unsigned int out_dim,
    unsigned int col,
    unsigned int row_blocks,
    unsigned int k_abs
) {
    unsigned int block = k_abs / 256u;
    unsigned int in_block = k_abs & 255u;
    unsigned int sub = in_block / 32u;
    unsigned int chunk = in_block / 64u;
    unsigned int lane = in_block & 31u;
    unsigned int block_index = col * row_blocks + block;
    unsigned int block_count = out_dim * row_blocks;
    const unsigned char* meta = packed + block_index * 20u;
    const unsigned char* qs = packed + block_count * 20u + block_index * 128u;
    half dh = antfly_half_from_le(meta);
    half dminh = antfly_half_from_le(meta + 2u);
    float d = __half2float(dh);
    float dmin = __half2float(dminh);
    unsigned char packed_q = qs[chunk * 32u + lane];
    unsigned int q = (sub & 1u) == 0u ? (unsigned int)(packed_q & 0x0fu) : (unsigned int)(packed_q >> 4u);
    float scale = d * (float)meta[4u + sub];
    float minv = dmin * (float)meta[12u + sub];
    return __float2half_rn(scale * (float)q - minv);
}

// q4_0_hmma packed device layout (mirrors q8_0_hmma: scales | quants).
//
// Host pack contract (to be implemented as packQ4_0TensorCore in
// cuda_compute.zig): input is the raw GGUF Q4_0 byte stream for an
// [out_dim, in_dim] weight, 18 bytes per 32-value block laid out row-major
// by output column (block_index = col * row_blocks + block with
// row_blocks = in_dim / 32; the engine additionally requires
// in_dim % 256 == 0 for tensor-core packing eligibility). Raw block bytes:
//   src[0..2)  f16 little-endian scale d
//   src[2..18) 16 quant bytes; byte j holds element j in the low nibble and
//              element j + 16 in the high nibble; value = (nibble - 8) * d
// Packed output (block_count = out_dim * row_blocks):
//   out[0                     .. block_count * 2)   scales: block_index * 2
//                                                   is the f16 LE scale
//                                                   (raw src[0..2) copied)
//   out[block_count * 2       .. block_count * 18)  quants: block_count * 2
//                                                   + block_index * 16 is
//                                                   the 16 raw quant bytes
//                                                   (raw src[2..18) copied,
//                                                   nibble order unchanged)
// Pack loop: for block in 0..block_count:
//   copy raw[block*18 .. block*18+2)  -> out[block*2 .. block*2+2)
//   copy raw[block*18+2 .. block*18+18) -> out[block_count*2 + block*16 ..)
// Total packed size = block_count * 18 bytes.
__device__ __forceinline__ half antfly_q4_0_tc_value_at(
    const unsigned char* packed,
    unsigned int out_dim,
    unsigned int col,
    unsigned int row_blocks,
    unsigned int k_abs
) {
    unsigned int block = k_abs / 32u;
    unsigned int lane = k_abs & 31u;
    unsigned int block_index = col * row_blocks + block;
    unsigned int block_count = out_dim * row_blocks;
    half d = antfly_half_from_le(packed + block_index * 2u);
    unsigned char packed_q = packed[block_count * 2u + block_index * 16u + (lane & 15u)];
    int q = lane < 16u ? (int)(packed_q & 0x0fu) : (int)(packed_q >> 4u);
    return __float2half_rn((float)(q - 8) * __half2float(d));
}

static constexpr unsigned int ANTFLY_QTC_FMT_Q8_0 = 0u;
static constexpr unsigned int ANTFLY_QTC_FMT_Q4_K = 1u;
static constexpr unsigned int ANTFLY_QTC_FMT_Q4_0 = 2u;

// Float-returning Q4_0 dequant for the bf16 tensor-core mirror. Identical math
// to antfly_q4_0_tc_value_at but the result stays in float so the caller
// rounds once to the WMMA element type (maximizes precision).
__device__ __forceinline__ float antfly_q4_0_tc_value_at_f32(
    const unsigned char* packed,
    unsigned int out_dim,
    unsigned int col,
    unsigned int row_blocks,
    unsigned int k_abs
) {
    unsigned int block = k_abs / 32u;
    unsigned int lane = k_abs & 31u;
    unsigned int block_index = col * row_blocks + block;
    unsigned int block_count = out_dim * row_blocks;
    half d = antfly_half_from_le(packed + block_index * 2u);
    unsigned char packed_q = packed[block_count * 2u + block_index * 16u + (lane & 15u)];
    int q = lane < 16u ? (int)(packed_q & 0x0fu) : (int)(packed_q >> 4u);
    return (float)(q - 8) * __half2float(d);
}

// WMMA element policy for antfly_qtc_hmma_tile. The half specialization
// reproduces the original tile code exactly (from_float == __float2half_rn,
// load_b == the FMT dequant ternary), so the emitted code for the existing f16
// Q8_0/Q4_K/Q4_0 tc_hmma kernels is byte-for-byte unchanged. The bf16
// specialization exists because Gemma activations exceed f16's 65504 range;
// __nv_bfloat16 shares f32's exponent range, so bf16*bf16 -> f32 WMMA stays
// bit-close to the exact f32 mirror. bf16 is wired for Q4_0 only.
template <typename WmmaElem>
struct antfly_qtc_tile_ops;

template <>
struct antfly_qtc_tile_ops<half> {
    static __device__ __forceinline__ half from_float(float x) {
        return __float2half_rn(x);
    }
    template <unsigned int FMT>
    static __device__ __forceinline__ half load_b(
        const unsigned char* packed_weight,
        unsigned int out_dim,
        unsigned int col,
        unsigned int row_blocks,
        unsigned int k_abs
    ) {
        return FMT == ANTFLY_QTC_FMT_Q4_K
            ? antfly_q4_k_tc_value_at(packed_weight, out_dim, col, row_blocks, k_abs)
            : (FMT == ANTFLY_QTC_FMT_Q4_0
                ? antfly_q4_0_tc_value_at(packed_weight, out_dim, col, row_blocks, k_abs)
                : antfly_q8_0_tc_value_at(packed_weight, out_dim, col, row_blocks, k_abs));
    }
};

template <>
struct antfly_qtc_tile_ops<__nv_bfloat16> {
    static __device__ __forceinline__ __nv_bfloat16 from_float(float x) {
        return __float2bfloat16_rn(x);
    }
    // bf16 tensor-core path is Q4_0-only; dequantize in float, round once.
    template <unsigned int FMT>
    static __device__ __forceinline__ __nv_bfloat16 load_b(
        const unsigned char* packed_weight,
        unsigned int out_dim,
        unsigned int col,
        unsigned int row_blocks,
        unsigned int k_abs
    ) {
        return __float2bfloat16_rn(
            antfly_q4_0_tc_value_at_f32(packed_weight, out_dim, col, row_blocks, k_abs));
    }
};

template <unsigned int MODE, unsigned int FMT, typename WmmaElem = half>
__device__ void antfly_qtc_hmma_tile(
    float* dst,
    const float* input,
    const unsigned char* packed_weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int tid = threadIdx.x;
    unsigned int warp = tid >> 5;
    if (warp >= 8u) return;
    unsigned int warp_m = warp & 3u;
    unsigned int warp_n = warp >> 2;
    unsigned int row_base = blockIdx.y * ANTFLY_QTC_M;
    unsigned int col_base = blockIdx.x * ANTFLY_QTC_N;
    unsigned int row_blocks = FMT == ANTFLY_QTC_FMT_Q4_K ? (in_dim / 256u) : (in_dim / 32u);

    __shared__ WmmaElem a_tile[ANTFLY_QTC_M * ANTFLY_QTC_K];
    __shared__ WmmaElem b_tile[ANTFLY_QTC_K * ANTFLY_QTC_N];
    __shared__ float c_tile[ANTFLY_QTC_M * ANTFLY_QTC_N];

    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc;
    wmma::fill_fragment(acc, 0.0f);

    for (unsigned int k_base = 0; k_base < in_dim; k_base += ANTFLY_QTC_K) {
        for (unsigned int i = tid; i < ANTFLY_QTC_M * ANTFLY_QTC_K; i += ANTFLY_QTC_THREADS) {
            unsigned int local_row = i / ANTFLY_QTC_K;
            unsigned int local_k = i - local_row * ANTFLY_QTC_K;
            unsigned int row = row_base + local_row;
            unsigned int k_abs = k_base + local_k;
            float x = (row < rows && k_abs < in_dim) ? input[row * in_dim + k_abs] : 0.0f;
            a_tile[i] = antfly_qtc_tile_ops<WmmaElem>::from_float(x);
        }
        for (unsigned int i = tid; i < ANTFLY_QTC_K * ANTFLY_QTC_N; i += ANTFLY_QTC_THREADS) {
            unsigned int local_k = i / ANTFLY_QTC_N;
            unsigned int local_col = i - local_k * ANTFLY_QTC_N;
            unsigned int col = col_base + local_col;
            unsigned int k_abs = k_base + local_k;
            WmmaElem w = antfly_qtc_tile_ops<WmmaElem>::from_float(0.0f);
            if (col < out_dim && k_abs < in_dim) {
                w = antfly_qtc_tile_ops<WmmaElem>::template load_b<FMT>(packed_weight, out_dim, col, row_blocks, k_abs);
            }
            b_tile[i] = w;
        }
        __syncthreads();

        wmma::fragment<wmma::matrix_a, 16, 16, 16, WmmaElem, wmma::row_major> a_frag;
        wmma::fragment<wmma::matrix_b, 16, 16, 16, WmmaElem, wmma::row_major> b_frag;
        wmma::load_matrix_sync(a_frag, a_tile + warp_m * 16u * ANTFLY_QTC_K, ANTFLY_QTC_K);
        wmma::load_matrix_sync(b_frag, b_tile + warp_n * 16u, ANTFLY_QTC_N);
        wmma::mma_sync(acc, a_frag, b_frag, acc);
        __syncthreads();
    }

    wmma::store_matrix_sync(c_tile + warp_m * 16u * ANTFLY_QTC_N + warp_n * 16u, acc, ANTFLY_QTC_N, wmma::mem_row_major);
    __syncthreads();

    for (unsigned int i = tid; i < ANTFLY_QTC_M * ANTFLY_QTC_N; i += ANTFLY_QTC_THREADS) {
        unsigned int local_row = i / ANTFLY_QTC_N;
        unsigned int local_col = i - local_row * ANTFLY_QTC_N;
        unsigned int row = row_base + local_row;
        unsigned int col = col_base + local_col;
        if (row >= rows || col >= out_dim) continue;
        unsigned int idx = row * out_dim + col;
        float y = c_tile[i];
        if (MODE == 1u || MODE == 2u || MODE == 3u || MODE == 4u || MODE == 5u) y += bias[col];
        if (MODE == 2u) y = 0.5f * y * (1.0f + tanhf(0.7978845608028654f * (y + 0.044715f * y * y * y)));
        if (MODE == 3u) y += residual[idx];
        if (MODE == 4u) y = y / (1.0f + expf(-1.702f * y));
        if (MODE == 5u) y = fmaxf(y, 0.0f);
        dst[idx] = y;
    }
}

// tile-codegen:begin quant_cuda.tc_hmma.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q8_0_f32_tc_hmma(
    float* dst,
    const float* input,
    const unsigned char* packed_weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_qtc_hmma_tile<0u, ANTFLY_QTC_FMT_Q8_0>(dst, input, packed_weight, nullptr, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_f32_tc_hmma(ANTFLY_CUDA_PACKED_LINEAR_BIAS_PARAMS) {
    antfly_qtc_hmma_tile<1u, ANTFLY_QTC_FMT_Q8_0>(dst, input, packed_weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_gelu_f32_tc_hmma(ANTFLY_CUDA_PACKED_LINEAR_BIAS_PARAMS) {
    antfly_qtc_hmma_tile<2u, ANTFLY_QTC_FMT_Q8_0>(dst, input, packed_weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q8_0_bias_add_f32_tc_hmma(
    float* dst,
    const float* input,
    const unsigned char* packed_weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_qtc_hmma_tile<3u, ANTFLY_QTC_FMT_Q8_0>(dst, input, packed_weight, bias, residual, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_f32_tc_hmma(
    float* dst,
    const float* input,
    const unsigned char* packed_weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_qtc_hmma_tile<0u, ANTFLY_QTC_FMT_Q4_K>(dst, input, packed_weight, nullptr, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_f32_tc_hmma(ANTFLY_CUDA_PACKED_LINEAR_BIAS_PARAMS) {
    antfly_qtc_hmma_tile<1u, ANTFLY_QTC_FMT_Q4_K>(dst, input, packed_weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_gelu_f32_tc_hmma(ANTFLY_CUDA_PACKED_LINEAR_BIAS_PARAMS) {
    antfly_qtc_hmma_tile<2u, ANTFLY_QTC_FMT_Q4_K>(dst, input, packed_weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_add_f32_tc_hmma(
    float* dst,
    const float* input,
    const unsigned char* packed_weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_qtc_hmma_tile<3u, ANTFLY_QTC_FMT_Q4_K>(dst, input, packed_weight, bias, residual, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_quick_gelu_f32_tc_hmma(ANTFLY_CUDA_PACKED_LINEAR_BIAS_PARAMS) {
    antfly_qtc_hmma_tile<4u, ANTFLY_QTC_FMT_Q4_K>(dst, input, packed_weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_relu_f32_tc_hmma(ANTFLY_CUDA_PACKED_LINEAR_BIAS_PARAMS) {
    antfly_qtc_hmma_tile<5u, ANTFLY_QTC_FMT_Q4_K>(dst, input, packed_weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_triple_bias_f32_tc_hmma(ANTFLY_CUDA_LINEAR_Q4_K_TRIPLE_BIAS_F32_TC_HMMA_PARAMS) {
    unsigned int projection = blockIdx.z;
    float* dst = projection == 0u ? dst_a : (projection == 1u ? dst_b : dst_c);
    const unsigned char* packed_weight = projection == 0u ? packed_weight_a : (projection == 1u ? packed_weight_b : packed_weight_c);
    const float* bias = projection == 0u ? bias_a : (projection == 1u ? bias_b : bias_c);
    antfly_qtc_hmma_tile<1u, ANTFLY_QTC_FMT_Q4_K>(dst, input, packed_weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_pair_bias_f32_tc_hmma(
    float* dst_a,
    float* dst_b,
    const float* input,
    const unsigned char* packed_weight_a,
    const float* bias_a,
    const unsigned char* packed_weight_b,
    const float* bias_b,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int projection = blockIdx.z;
    float* dst = projection == 0u ? dst_a : dst_b;
    const unsigned char* packed_weight = projection == 0u ? packed_weight_a : packed_weight_b;
    const float* bias = projection == 0u ? bias_a : bias_b;
    antfly_qtc_hmma_tile<1u, ANTFLY_QTC_FMT_Q4_K>(dst, input, packed_weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_0_f32_tc_hmma(
    float* dst,
    const float* input,
    const unsigned char* packed_weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_qtc_hmma_tile<0u, ANTFLY_QTC_FMT_Q4_0>(dst, input, packed_weight, nullptr, nullptr, rows, in_dim, out_dim);
}



// tile-codegen:end quant_cuda.tc_hmma.0 family

// BF16 tensor-core mirror of the Q4_0 tc_hmma linear set. Same signatures and
// launch geometry as the f16 kernels above (block=256, grid.x=ceil(out_dim/32),
// grid.y=ceil(rows/64), no dynamic smem); the only difference is the WMMA
// element type. Consumes the identical q4_0_hmma packed layout. bf16 has f32's
// exponent range, so these stay numerically close to the exact f32 mirror even
// when Gemma activations exceed f16's 65504 limit.
// tile-codegen:begin quant_cuda.tc_hmma.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_f32_tc_hmma_bf16(
    float* dst,
    const float* input,
    const unsigned char* packed_weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
#if __CUDA_ARCH__ >= 800
    antfly_qtc_hmma_tile<0u, ANTFLY_QTC_FMT_Q4_0, __nv_bfloat16>(dst, input, packed_weight, nullptr, nullptr, rows, in_dim, out_dim);
#endif
}
// tile-codegen:end quant_cuda.tc_hmma.1 family







template <unsigned int COLS, unsigned int MODE>
__device__ void antfly_q4k_tile_cols(
    float* dst,
    const float* input,
    const unsigned char* weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int col_tile = blockIdx.x * COLS;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 256u;
    __shared__ float partial[COLS][256];
    float acc[COLS];
    #pragma unroll
    for (unsigned int c = 0; c < COLS; ++c) acc[c] = 0.0f;
    if (tid < 256u) {
        for (unsigned int block = 0; block < row_blocks; ++block) {
            float x = input[row * in_dim + block * 256u + tid];
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
                    acc[c] += x * antfly_q4k_value(bp, tid);
                }
            }
        }
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) partial[c][tid] = acc[c];
    }
    __syncthreads();
    for (unsigned int stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) {
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) partial[c][tid] += partial[c][tid + stride];
        }
        __syncthreads();
    }
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) {
            unsigned int col = col_tile + c;
            if (col >= out_dim) continue;
            unsigned int idx = row * out_dim + col;
            float y = partial[c][0];
            if (MODE == 1u || MODE == 2u || MODE == 3u) y += bias[col];
            if (MODE == 2u) y = y / (1.0f + expf(-1.702f * y));
            if (MODE == 3u) y += residual[idx];
            if (MODE == 4u) {
                y += bias[col];
                if (y < 0.0f) y = 0.0f;
            }
            dst[idx] = y;
        }
    }
}

template <unsigned int ROWS_PER_BLOCK, unsigned int COLS, unsigned int MODE>
__device__ void antfly_q4k_tile_rows_cols(
    float* dst,
    const float* input,
    const unsigned char* weight,
    const float* bias,
    const float* residual,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int col_tile = blockIdx.x * COLS;
    unsigned int row_base = blockIdx.y * ROWS_PER_BLOCK;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 256u;
    __shared__ float partial[ROWS_PER_BLOCK][COLS][256];
    float acc[ROWS_PER_BLOCK][COLS];
#include "../kernels/projection_rows_cols_init.cuh"
    if (tid < 256u) {
        for (unsigned int block = 0; block < row_blocks; ++block) {
            float x[ROWS_PER_BLOCK];
            #pragma unroll
            for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                unsigned int row = row_base + r;
                x[r] = row < rows ? input[row * in_dim + block * 256u + tid] : 0.0f;
            }
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
                    float q = antfly_q4k_value(bp, tid);
                    #pragma unroll
                    for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                        acc[r][c] += x[r] * q;
                    }
                }
            }
        }
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) partial[r][c][tid] = acc[r][c];
        }
    }
#include "../kernels/projection_rows_cols_tree.cuh"
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            unsigned int row = row_base + r;
            if (row >= rows) continue;
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col >= out_dim) continue;
                unsigned int idx = row * out_dim + col;
                float y = partial[r][c][0] + bias[col];
                if (MODE == 2u) y = 0.5f * y * (1.0f + tanhf(0.7978845608028654f * (y + 0.044715f * y * y * y)));
                if (MODE == 3u) y += residual[idx];
                if (MODE == 4u && y < 0.0f) y = 0.0f;
                dst[idx] = y;
            }
        }
    }
}


template <unsigned int ROWS_PER_BLOCK, unsigned int COLS, bool RELU, bool SEPARATE_INPUTS>
__device__ void antfly_q4k_pair_tile_rows_cols(
    float* dst_a,
    float* dst_b,
    const float* input,
    const float* input_b,
    const unsigned char* weight_a,
    const float* bias_a,
    const unsigned char* weight_b,
    const float* bias_b,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    unsigned int col_tile = blockIdx.x * COLS;
    unsigned int row_base = blockIdx.y * ROWS_PER_BLOCK;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 256u;
    __shared__ float partial_a[ROWS_PER_BLOCK][COLS][256];
    __shared__ float partial_b[ROWS_PER_BLOCK][COLS][256];
    float acc_a[ROWS_PER_BLOCK][COLS];
    float acc_b[ROWS_PER_BLOCK][COLS];
    #pragma unroll
    for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
        #pragma unroll
        for (unsigned int c = 0; c < COLS; ++c) {
            acc_a[r][c] = 0.0f;
            acc_b[r][c] = 0.0f;
        }
    }
    if (tid < 256u) {
        for (unsigned int block = 0; block < row_blocks; ++block) {
            float x_a[ROWS_PER_BLOCK];
            float x_b[ROWS_PER_BLOCK];
            #pragma unroll
            for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                unsigned int row = row_base + r;
                x_a[r] = row < rows ? input[row * in_dim + block * 256u + tid] : 0.0f;
                x_b[r] = SEPARATE_INPUTS && row < rows ? input_b[row * in_dim + block * 256u + tid] : x_a[r];
            }
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp_a = weight_a + (col * row_blocks + block) * 144u;
                    const unsigned char* bp_b = weight_b + (col * row_blocks + block) * 144u;
                    float qa = antfly_q4k_value(bp_a, tid);
                    float qb = antfly_q4k_value(bp_b, tid);
                    #pragma unroll
                    for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                        acc_a[r][c] += x_a[r] * qa;
                        acc_b[r][c] += x_b[r] * qb;
                    }
                }
            }
        }
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                partial_a[r][c][tid] = acc_a[r][c];
                partial_b[r][c][tid] = acc_b[r][c];
            }
        }
    }
    __syncthreads();
    for (unsigned int stride = 128u; stride > 0u; stride >>= 1u) {
        if (tid < stride) {
            #pragma unroll
            for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
                #pragma unroll
                for (unsigned int c = 0; c < COLS; ++c) {
                    partial_a[r][c][tid] += partial_a[r][c][tid + stride];
                    partial_b[r][c][tid] += partial_b[r][c][tid + stride];
                }
            }
        }
        __syncthreads();
    }
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int r = 0; r < ROWS_PER_BLOCK; ++r) {
            unsigned int row = row_base + r;
            if (row >= rows) continue;
            #pragma unroll
            for (unsigned int c = 0; c < COLS; ++c) {
                unsigned int col = col_tile + c;
                if (col >= out_dim) continue;
                unsigned int idx = row * out_dim + col;
                float y_a = partial_a[r][c][0] + bias_a[col];
                float y_b = partial_b[r][c][0] + bias_b[col];
                if (RELU) {
                    if (y_a < 0.0f) y_a = 0.0f;
                    if (y_b < 0.0f) y_b = 0.0f;
                }
                dst_a[idx] = y_a;
                dst_b[idx] = y_b;
            }
        }
    }
}

// tile-codegen:begin quant_cuda.k_quant family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_k_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_q4k_tile_cols<4u, 0u>(dst, input, weight, nullptr, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q6_k_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
#define ANTFLY_K_TILE_INPUT(index) input[index]
#define ANTFLY_K_TILE_BYTES 210u
#define ANTFLY_K_TILE_VALUE antfly_q6k_value
#include "../kernels/quant_k_tile4_partials.cuh"
}

extern "C" __global__ void antfly_linear_q4_k_gated_down_f32_tile4(ANTFLY_CUDA_QUANT_GATED_DOWN_PARAMS) {
#define ANTFLY_K_TILE_INPUT(index) antfly_decoder_activation_precise_f32(gate[index], activation) * up[index]
#define ANTFLY_K_TILE_BYTES 144u
#define ANTFLY_K_TILE_VALUE antfly_q4k_value
#include "../kernels/quant_k_tile4_partials.cuh"
}

extern "C" __global__ void antfly_linear_q6_k_gated_down_f32_tile4(ANTFLY_CUDA_QUANT_GATED_DOWN_PARAMS) {
#define ANTFLY_K_TILE_INPUT(index) antfly_decoder_activation_precise_f32(gate[index], activation) * up[index]
#define ANTFLY_K_TILE_BYTES 210u
#define ANTFLY_K_TILE_VALUE antfly_q6k_value
#include "../kernels/quant_k_tile4_partials.cuh"
}

extern "C" __global__ void antfly_linear_q4_k_f32_tile8(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    antfly_q4k_tile_cols<8u, 0u>(dst, input, weight, nullptr, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_cols<4u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_f32_tile4_r2(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_rows_cols<2u, 4u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_gelu_f32_tile4_r2(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_rows_cols<2u, 4u, 2u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_add_f32_tile4_r2(ANTFLY_CUDA_QUANT_LINEAR_RESIDUAL_PARAMS) {
    antfly_q4k_tile_rows_cols<2u, 4u, 3u>(dst, input, weight, bias, residual, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_f32_fast_r2c8(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_quant_tile_rows_cols_fast<true, 2u, 8u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_gelu_f32_fast_r2c8(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_quant_tile_rows_cols_fast<true, 2u, 8u, 2u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_add_f32_fast_r2c8(ANTFLY_CUDA_QUANT_LINEAR_RESIDUAL_PARAMS) {
    antfly_quant_tile_rows_cols_fast<true, 2u, 8u, 3u>(dst, input, weight, bias, residual, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_f32_fast_r4c4(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_quant_tile_rows_cols_fast<true, 4u, 4u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_gelu_f32_fast_r4c4(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_quant_tile_rows_cols_fast<true, 4u, 4u, 2u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_add_f32_fast_r4c4(ANTFLY_CUDA_QUANT_LINEAR_RESIDUAL_PARAMS) {
    antfly_quant_tile_rows_cols_fast<true, 4u, 4u, 3u>(dst, input, weight, bias, residual, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_span_bias_f32_tile8_r2(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_rows_cols<2u, 8u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_span_bias_relu_f32_tile8_r2(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_rows_cols<2u, 8u, 4u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_span_bias_f32_tile4_r8(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_rows_cols<8u, 4u, 1u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_span_bias_relu_f32_tile4_r8(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_rows_cols<8u, 4u, 4u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_span_pair_bias_f32_tile8_r2(ANTFLY_CUDA_LINEAR_Q4_K_PAIR_BIAS_F32_TILED_PARAMS) {
    antfly_q4k_pair_tile_rows_cols<2u, 8u, false, false>(dst_a, dst_b, input, nullptr, weight_a, bias_a, weight_b, bias_b, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_span_pair_bias_relu_f32_tile8_r2(
    float* dst_a,
    float* dst_b,
    const float* input,
    const unsigned char* weight_a,
    const float* bias_a,
    const unsigned char* weight_b,
    const float* bias_b,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_q4k_pair_tile_rows_cols<2u, 8u, true, false>(dst_a, dst_b, input, nullptr, weight_a, bias_a, weight_b, bias_b, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_span_pair2_bias_f32_tile8_r2(
    float* dst_a,
    float* dst_b,
    const float* input_a,
    const float* input_b,
    const unsigned char* weight_a,
    const float* bias_a,
    const unsigned char* weight_b,
    const float* bias_b,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    antfly_q4k_pair_tile_rows_cols<2u, 8u, false, true>(dst_a, dst_b, input_a, input_b, weight_a, bias_a, weight_b, bias_b, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_quick_gelu_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_cols<4u, 2u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_relu_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_cols<4u, 4u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_relu_f32_tile4_r2(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    antfly_q4k_tile_rows_cols<2u, 4u, 4u>(dst, input, weight, bias, nullptr, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_bias_add_f32_tile4(ANTFLY_CUDA_QUANT_LINEAR_RESIDUAL_PARAMS) {
    antfly_q4k_tile_cols<4u, 3u>(dst, input, weight, bias, residual, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_k_f32(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * out_dim;
    if (idx >= total) return;
    unsigned int row = idx / out_dim;
    unsigned int col = idx - row * out_dim;
    unsigned int row_blocks = in_dim / 256u;
    float acc = 0.0f;
    for (unsigned int block = 0; block < row_blocks; ++block) {
        const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
        for (unsigned int i = 0; i < 256u; ++i) {
            acc += input[row * in_dim + block * 256u + i] * antfly_q4k_value(bp, i);
        }
    }
    dst[idx] = acc;
}

extern "C" __global__ void antfly_linear_q4_k_bias_f32(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * out_dim;
    if (idx >= total) return;
    unsigned int row = idx / out_dim;
    unsigned int col = idx - row * out_dim;
    unsigned int row_blocks = in_dim / 256u;
    float acc = bias[col];
    for (unsigned int block = 0; block < row_blocks; ++block) {
        const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
        for (unsigned int i = 0; i < 256u; ++i) {
            acc += input[row * in_dim + block * 256u + i] * antfly_q4k_value(bp, i);
        }
    }
    dst[idx] = acc;
}

extern "C" __global__ void antfly_linear_q4_k_f32_tiled(ANTFLY_CUDA_QUANT_LINEAR_PARAMS) {
    unsigned int out_idx = blockIdx.x;
    unsigned int total = rows * out_dim;
    if (out_idx >= total) return;
    unsigned int row = out_idx / out_dim;
    unsigned int col = out_idx - row * out_dim;
#include "../kernels/q4_k_tiled_dot.cuh"
    if (tid == 0u) dst[out_idx] = partial[0];
}

extern "C" __global__ void antfly_linear_q4_k_bias_f32_tiled(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    unsigned int out_idx = blockIdx.x;
    unsigned int total = rows * out_dim;
    if (out_idx >= total) return;
    unsigned int row = out_idx / out_dim;
    unsigned int col = out_idx - row * out_dim;
#include "../kernels/q4_k_tiled_dot.cuh"
    if (tid == 0u) dst[out_idx] = partial[0] + bias[col];
}

extern "C" __global__ void antfly_linear_q4_k_bias_quick_gelu_f32_tiled(ANTFLY_CUDA_QUANT_LINEAR_BIAS_PARAMS) {
    unsigned int out_idx = blockIdx.x;
    unsigned int total = rows * out_dim;
    if (out_idx >= total) return;
    unsigned int row = out_idx / out_dim;
    unsigned int col = out_idx - row * out_dim;
#include "../kernels/q4_k_tiled_dot.cuh"
    if (tid == 0u) {
        float x = partial[0] + bias[col];
        dst[out_idx] = x / (1.0f + expf(-1.702f * x));
    }
}

extern "C" __global__ void antfly_linear_q4_k_triple_bias_f32(ANTFLY_CUDA_LINEAR_Q4_K_TRIPLE_BIAS_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int plane = rows * out_dim;
    unsigned int total = plane * 3u;
    if (idx >= total) return;
    unsigned int projection = idx / plane;
    unsigned int local = idx - projection * plane;
    unsigned int row = local / out_dim;
    unsigned int col = local - row * out_dim;
    const unsigned char* weight = projection == 0u ? weight_a : (projection == 1u ? weight_b : weight_c);
    const float* bias = projection == 0u ? bias_a : (projection == 1u ? bias_b : bias_c);
    float* dst = projection == 0u ? dst_a : (projection == 1u ? dst_b : dst_c);
    unsigned int row_blocks = in_dim / 256u;
    float acc = bias[col];
    for (unsigned int block = 0; block < row_blocks; ++block) {
        const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
        for (unsigned int i = 0; i < 256u; ++i) {
            acc += input[row * in_dim + block * 256u + i] * antfly_q4k_value(bp, i);
        }
    }
    dst[local] = acc;
}

extern "C" __global__ void antfly_linear_q4_k_triple_bias_f32_tiled(ANTFLY_CUDA_LINEAR_Q4_K_TRIPLE_BIAS_F32_PARAMS) {
    unsigned int plane = rows * out_dim;
    unsigned int global = blockIdx.x;
    if (global >= plane * 3u) return;
    unsigned int projection = global / plane;
    unsigned int local = global - projection * plane;
    unsigned int row = local / out_dim;
    unsigned int col = local - row * out_dim;
    const unsigned char* weight = projection == 0u ? weight_a : (projection == 1u ? weight_b : weight_c);
    const float* bias = projection == 0u ? bias_a : (projection == 1u ? bias_b : bias_c);
    float* dst = projection == 0u ? dst_a : (projection == 1u ? dst_b : dst_c);
#include "../kernels/q4_k_tiled_dot.cuh"
    if (tid == 0u) dst[local] = partial[0] + bias[col];
}

extern "C" __global__ void antfly_linear_q4_k_pair_bias_f32_tiled(ANTFLY_CUDA_LINEAR_Q4_K_PAIR_BIAS_F32_TILED_PARAMS) {
    unsigned int plane = rows * out_dim;
    unsigned int global = blockIdx.x;
    if (global >= plane * 2u) return;
    unsigned int projection = global / plane;
    unsigned int local = global - projection * plane;
    unsigned int row = local / out_dim;
    unsigned int col = local - row * out_dim;
    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    const float* bias = projection == 0u ? bias_a : bias_b;
    float* dst = projection == 0u ? dst_a : dst_b;
#include "../kernels/q4_k_tiled_dot.cuh"
    if (tid == 0u) dst[local] = partial[0] + bias[col];
}
// tile-codegen:end quant_cuda.k_quant family
// tile-codegen:begin quant_cuda.row_gemv family (do not edit; run: zig build tile-kernel-codegen -- --write)
struct antfly_row_q4_k {
    enum : unsigned int { block_bytes = 144u, block_values = 256u, pieces = 8u };
    struct staged { float yl[16]; float yh[16]; float sumy[4]; };
    static __device__ __forceinline__ staged stage(const float *x, unsigned int piece) {
        const unsigned int iq = piece / 4u; const unsigned int ir = piece % 4u;
        const float *y4 = x + 64u * iq + 8u * ir;
        staged s; s.sumy[0] = 0.0f; s.sumy[1] = 0.0f; s.sumy[2] = 0.0f; s.sumy[3] = 0.0f;
        for (unsigned int i = 0u; i < 8u; ++i) {
            s.yl[i] = y4[i]; s.sumy[0] += s.yl[i];
            s.yl[i + 8u] = y4[i + 32u]; s.sumy[1] += s.yl[i + 8u];
            s.yh[i] = y4[i + 128u]; s.sumy[2] += s.yh[i];
            s.yh[i + 8u] = y4[i + 160u]; s.sumy[3] += s.yh[i + 8u];
        }
        return s;
    }
    static __device__ __forceinline__ float dot(const staged &s, const unsigned char *block, unsigned int piece) {
        const unsigned int iq = piece / 4u; const unsigned int ir = piece % 4u;
        const unsigned short *sc = reinterpret_cast<const unsigned short *>(block + 4u) + iq;
        const unsigned short *q1 = reinterpret_cast<const unsigned short *>(block + 16u) + 16u * iq + 4u * ir;
        const unsigned short *q2 = q1 + 32u;
        const __half *dh = reinterpret_cast<const __half *>(block);
        unsigned short sc16[4]; const unsigned char *sc8 = reinterpret_cast<const unsigned char *>(sc16);
        sc16[0] = sc[0] & 0x3f3f; sc16[1] = sc[2] & 0x3f3f;
        sc16[2] = ((sc[4] >> 0) & 0x0f0f) | ((sc[0] & 0xc0c0) >> 2);
        sc16[3] = ((sc[4] >> 4) & 0x0f0f) | ((sc[2] & 0xc0c0) >> 2);
        float acc1[4] = {0.0f, 0.0f, 0.0f, 0.0f}; float acc2[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        for (unsigned int i = 0u; i < 8u; i += 2u) {
            acc1[0] += s.yl[i] * float(q1[i / 2u] & 0x000F); acc1[1] += s.yl[i + 1u] * float(q1[i / 2u] & 0x0F00);
            acc1[2] += s.yl[i + 8u] * float(q1[i / 2u] & 0x00F0); acc1[3] += s.yl[i + 9u] * float(q1[i / 2u] & 0xF000);
            acc2[0] += s.yh[i] * float(q2[i / 2u] & 0x000F); acc2[1] += s.yh[i + 1u] * float(q2[i / 2u] & 0x0F00);
            acc2[2] += s.yh[i + 8u] * float(q2[i / 2u] & 0x00F0); acc2[3] += s.yh[i + 9u] * float(q2[i / 2u] & 0xF000);
        }
        return __half2float(dh[0]) * ((acc1[0] + (1.0f / 256.0f) * acc1[1]) * float(sc8[0]) + (acc1[2] + (1.0f / 256.0f) * acc1[3]) * float(sc8[1]) * (1.0f / 16.0f) + (acc2[0] + (1.0f / 256.0f) * acc2[1]) * float(sc8[4]) + (acc2[2] + (1.0f / 256.0f) * acc2[3]) * float(sc8[5]) * (1.0f / 16.0f))
            - __half2float(dh[1]) * (s.sumy[0] * float(sc8[2]) + s.sumy[1] * float(sc8[3]) + s.sumy[2] * float(sc8[6]) + s.sumy[3] * float(sc8[7]));
    }
};
struct antfly_row_q6_k {
    enum : unsigned int { block_bytes = 210u, block_values = 256u, pieces = 16u };
    struct staged { float yl[16]; };
    static __device__ __forceinline__ staged stage(const float *x, unsigned int piece) {
        const float *y = x + 128u * (piece / 8u) + 4u * (piece % 8u);
        staged s;
        for (unsigned int l = 0u; l < 4u; ++l) { s.yl[4u * l] = y[l]; s.yl[4u * l + 1u] = y[l + 32u]; s.yl[4u * l + 2u] = y[l + 64u]; s.yl[4u * l + 3u] = y[l + 96u]; }
        return s;
    }
    static __device__ __forceinline__ float dot(const staged &s, const unsigned char *block, unsigned int piece) {
        const unsigned int ip = piece / 8u; const unsigned int l0 = 4u * (piece % 8u);
        const unsigned char *q1 = block + 64u * ip + l0; const unsigned char *q2 = q1 + 32u;
        const unsigned char *qh = block + 128u + 32u * ip + l0;
        const signed char *sc = reinterpret_cast<const signed char *>(block + 192u) + 8u * ip + l0 / 16u;
        float sums[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        for (unsigned int l = 0u; l < 4u; ++l) {
            sums[0] += s.yl[4u * l] * float((signed char)((q1[l] & 0x0Fu) | ((qh[l] & 0x03u) << 4)) - 32);
            sums[1] += s.yl[4u * l + 1u] * float((signed char)((q2[l] & 0x0Fu) | ((qh[l] & 0x0Cu) << 2)) - 32);
            sums[2] += s.yl[4u * l + 2u] * float((signed char)((q1[l] >> 4) | (qh[l] & 0x30u)) - 32);
            sums[3] += s.yl[4u * l + 3u] * float((signed char)((q2[l] >> 4) | ((qh[l] & 0xC0u) >> 2)) - 32);
        }
        const float d = __half2float(__ushort_as_half((unsigned short)(((unsigned short)block[209] << 8) | (unsigned short)block[208])));
        return d * (sums[0] * float(sc[0]) + sums[1] * float(sc[2]) + sums[2] * float(sc[4]) + sums[3] * float(sc[6]));
    }
};
struct antfly_row_q4_0 {
    enum : unsigned int { block_bytes = 18u, block_values = 32u, pieces = 2u };
    struct staged { float y[16]; float sumy; };
    static __device__ __forceinline__ staged stage(const float *x, unsigned int piece) {
        staged s; s.sumy = 0.0f;
        for (unsigned int i = 0u; i < 8u; ++i) { s.y[i] = x[8u * piece + i]; s.y[i + 8u] = x[16u + 8u * piece + i]; s.sumy += s.y[i] + s.y[i + 8u]; }
        return s;
    }
    static __device__ __forceinline__ float dot(const staged &s, const unsigned char *block, unsigned int piece) {
        const unsigned short *q = reinterpret_cast<const unsigned short *>(block + 2u) + 4u * piece;
        float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
        for (unsigned int i = 0u; i < 8u; i += 2u) {
            acc[0] += s.y[i] * float(q[i / 2u] & 0x000F); acc[1] += s.y[i + 1u] * float(q[i / 2u] & 0x0F00);
            acc[2] += s.y[i + 8u] * float(q[i / 2u] & 0x00F0); acc[3] += s.y[i + 9u] * float(q[i / 2u] & 0xF000);
        }
        return __half2float(*reinterpret_cast<const __half *>(block)) * (acc[0] + (1.0f / 256.0f) * acc[1] + (1.0f / 16.0f) * acc[2] + (1.0f / 4096.0f) * acc[3] - 8.0f * s.sumy);
    }
};
static __device__ __forceinline__ float antfly_row_gemv_warp_sum(float v) {
    for (int offset = 16; offset > 0; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
    return v;
}
template<typename D, unsigned int Rows> static __device__ __forceinline__ void antfly_quant_row_gemv(const float *x, const unsigned char *w, float *y, unsigned int row_blocks, unsigned int out_dim, unsigned int group, unsigned int lane) {
    const unsigned int first = group * Rows; const unsigned int piece = lane % D::pieces; const unsigned int row_bytes = row_blocks * D::block_bytes;
    float acc[Rows];
    for (unsigned int r = 0u; r < Rows; ++r) acc[r] = 0.0f;
    for (unsigned int b = lane / D::pieces; b < row_blocks; b += 32u / D::pieces) {
        const typename D::staged s = D::stage(x + b * D::block_values, piece);
        for (unsigned int r = 0u; r < Rows; ++r) {
            const unsigned int row = min(first + r, out_dim - 1u);
            acc[r] += D::dot(s, w + row * row_bytes + b * D::block_bytes, piece);
        }
    }
    for (unsigned int r = 0u; r < Rows; ++r) {
        const float total = antfly_row_gemv_warp_sum(acc[r]);
        if (lane == 0u && first + r < out_dim) y[first + r] = total;
    }
}
template<typename D, unsigned int Rows> static __device__ __forceinline__ void antfly_quant_row_gemv_pair(const float *x, const unsigned char *wa, const unsigned char *wb, float *ya, float *yb, unsigned int row_blocks, unsigned int out_dim, unsigned int group, unsigned int lane) {
    const unsigned int first = group * Rows; const unsigned int piece = lane % D::pieces; const unsigned int row_bytes = row_blocks * D::block_bytes;
    float acc_a[Rows]; float acc_b[Rows];
    for (unsigned int r = 0u; r < Rows; ++r) { acc_a[r] = 0.0f; acc_b[r] = 0.0f; }
    for (unsigned int b = lane / D::pieces; b < row_blocks; b += 32u / D::pieces) {
        const typename D::staged s = D::stage(x + b * D::block_values, piece);
        for (unsigned int r = 0u; r < Rows; ++r) {
            const unsigned int offset = min(first + r, out_dim - 1u) * row_bytes + b * D::block_bytes;
            acc_a[r] += D::dot(s, wa + offset, piece);
            acc_b[r] += D::dot(s, wb + offset, piece);
        }
    }
    for (unsigned int r = 0u; r < Rows; ++r) {
        const float total_a = antfly_row_gemv_warp_sum(acc_a[r]); const float total_b = antfly_row_gemv_warp_sum(acc_b[r]);
        if (lane == 0u && first + r < out_dim) { ya[first + r] = total_a; yb[first + r] = total_b; }
    }
}

// Route `route` of a routed projection: expert `ids[route]`'s rows from
// `row_offset` of its `source_out_dim`, against input row
// `route / routes_per_input` (`route` when zero; row 0 with SharedInput),
// into output row `route`. Each output is the plain schedule's
// arithmetic on that expert's 2D slice. A route id past `expert_count`
// writes zeros.
template<typename D, unsigned int Rows, bool SharedInput> static __device__ __forceinline__ void antfly_quant_row_gemv_routed(const float *x, const unsigned char *w, float *y, const unsigned int *ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input, unsigned int group, unsigned int route, unsigned int lane) {
    const unsigned int expert = ids[route]; float *yr = y + (unsigned long long)route * out_dim;
    if (expert >= expert_count) {
        if (lane == 0u) for (unsigned int r = 0u; r < Rows; ++r) if (group * Rows + r < out_dim) yr[group * Rows + r] = 0.0f;
        return;
    }
    const unsigned long long first_row = (unsigned long long)expert * source_out_dim + row_offset;
    const unsigned int input_row = SharedInput ? 0u : (routes_per_input != 0u ? route / routes_per_input : route);
    antfly_quant_row_gemv<D, Rows>(x + (unsigned long long)input_row * row_blocks * D::block_values, w + first_row * row_blocks * D::block_bytes, yr, row_blocks, out_dim, group, lane);
}
extern "C" __global__ void antfly_q4_0_routed_row_gemv_rows2(const float *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    antfly_quant_row_gemv_routed<antfly_row_q4_0, 2u, false>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input, blockIdx.x, blockIdx.y, threadIdx.x);
}
extern "C" __global__ void antfly_q4_k_routed_row_gemv_rows2(const float *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    antfly_quant_row_gemv_routed<antfly_row_q4_k, 2u, false>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input, blockIdx.x, blockIdx.y, threadIdx.x);
}
extern "C" __global__ void antfly_q6_k_routed_row_gemv_rows2(const float *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    antfly_quant_row_gemv_routed<antfly_row_q6_k, 2u, false>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input, blockIdx.x, blockIdx.y, threadIdx.x);
}
// tile-codegen:end quant_cuda.row_gemv family
// tile-codegen:begin quant_cuda.kquant_q8_1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// q8_1 activation words: block `g` of a row, lane's eight values at `offset`.
static __device__ __forceinline__ void antfly_kq8_load_x(const unsigned char *x, unsigned int g, unsigned int offset, int &x0, int &x1, float &dx) {
    const unsigned char *block = x + (unsigned long long)g * 36u;
    dx = __half2float(*reinterpret_cast<const __half *>(block));
    const int *words = reinterpret_cast<const int *>(block + 4u + offset);
    x0 = words[0]; x1 = words[1];
}
static __device__ __forceinline__ float antfly_kq8_warp_sum(float v) {
    for (int offset = 16; offset > 0; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
    return v;
}
struct antfly_kq8_q4_k {
    enum : unsigned int { block_bytes = 144u };
    // Lane `l`: group g = l / 4, values 8 * (l % 4) .. +8 of that group.
    static __device__ __forceinline__ float dot(const unsigned char *block, const unsigned char *x_row, unsigned int b, unsigned int lane) {
        const unsigned int g = lane >> 2u; const unsigned int offset = (lane & 3u) * 8u;
        const unsigned char *q = block + 4u;
        unsigned int sc, m;
        if (g < 4u) { sc = q[g] & 63u; m = q[g + 4u] & 63u; }
        else { sc = (q[g + 4u] & 0x0Fu) | ((q[g - 4u] >> 6) << 4); m = (q[g + 4u] >> 4) | ((q[g] >> 6) << 4); }
        const unsigned int *codes = reinterpret_cast<const unsigned int *>(block + 16u + (g >> 1) * 32u + offset);
        const unsigned int shift = (g & 1u) * 4u;
        const int w0 = int((codes[0] >> shift) & 0x0F0F0F0Fu);
        const int w1 = int((codes[1] >> shift) & 0x0F0F0F0Fu);
        int x0, x1; float dx;
        antfly_kq8_load_x(x_row, b * 8u + g, offset, x0, x1, dx);
        const int dot = __dp4a(w1, x1, __dp4a(w0, x0, 0));
        const int sum = __dp4a(0x01010101, x1, __dp4a(0x01010101, x0, 0));
        const float d = __half2float(*reinterpret_cast<const __half *>(block));
        const float dmin = __half2float(*reinterpret_cast<const __half *>(block + 2u));
        return dx * (d * float(sc) * float(dot) - dmin * float(m) * float(sum));
    }
};
struct antfly_kq8_q6_k {
    enum : unsigned int { block_bytes = 210u };
    // Lane `l`: half n = l / 16, quarter k = (l / 4) % 4, values 8 * (l % 4) .. +8
    // of 32-value group 4n + k.
    static __device__ __forceinline__ float dot(const unsigned char *block, const unsigned char *x_row, unsigned int b, unsigned int lane) {
        const unsigned int n = lane >> 4u; const unsigned int k = (lane >> 2u) & 3u; const unsigned int offset = (lane & 3u) * 8u;
        // Blocks are 210 bytes, so only 2-byte aligned: read halfwords.
        const unsigned short *ql = reinterpret_cast<const unsigned short *>(block + 64u * n + (k & 1u) * 32u + offset);
        const unsigned short *qh = reinterpret_cast<const unsigned short *>(block + 128u + 32u * n + offset);
        const unsigned int l0 = ql[0] | ((unsigned int)ql[1] << 16), l1 = ql[2] | ((unsigned int)ql[3] << 16);
        const unsigned int h0 = qh[0] | ((unsigned int)qh[1] << 16), h1 = qh[2] | ((unsigned int)qh[3] << 16);
        const unsigned int lo_shift = (k >> 1) * 4u; const unsigned int hi_shift = 2u * k;
        const int w0 = int(__vsub4(((l0 >> lo_shift) & 0x0F0F0F0Fu) | (((h0 >> hi_shift) & 0x03030303u) << 4), 0x20202020u));
        const int w1 = int(__vsub4(((l1 >> lo_shift) & 0x0F0F0F0Fu) | (((h1 >> hi_shift) & 0x03030303u) << 4), 0x20202020u));
        int x0, x1; float dx;
        antfly_kq8_load_x(x_row, b * 8u + 4u * n + k, offset, x0, x1, dx);
        const int dot = __dp4a(w1, x1, __dp4a(w0, x0, 0));
        const float sc = float(reinterpret_cast<const signed char *>(block + 192u)[8u * n + offset / 16u + 2u * k]);
        const float d = __half2float(__ushort_as_half((unsigned short)(block[208] | (block[209] << 8))));
        return dx * d * sc * float(dot);
    }
};
template<typename D, unsigned int Rows, bool Routed> static __device__ __forceinline__ void antfly_kq8_gemv(const unsigned char *x, const unsigned char *w, float *y, const unsigned int *ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    const unsigned int lane = threadIdx.x & 31u; const unsigned int warp = threadIdx.x >> 5u;
    const unsigned int first = (blockIdx.x * (blockDim.x >> 5u) + warp) * Rows;
    const unsigned int route = Routed ? blockIdx.y : 0u;
    float *yr = y + (unsigned long long)route * out_dim;
    if (first >= out_dim) return;
    unsigned long long first_row = first;
    if (Routed) {
        const unsigned int expert = ids[route];
        if (expert >= expert_count) {
            if (lane == 0u) for (unsigned int r = 0u; r < Rows; ++r) if (first + r < out_dim) yr[first + r] = 0.0f;
            return;
        }
        first_row += (unsigned long long)expert * source_out_dim + row_offset;
    }
    const unsigned int input_row = !Routed ? 0u : (routes_per_input != 0u ? route / routes_per_input : route);
    const unsigned char *x_row = x + (unsigned long long)input_row * row_blocks * 8u * 36u;
    const unsigned long long row_bytes = (unsigned long long)row_blocks * D::block_bytes;
    float acc[Rows];
    for (unsigned int r = 0u; r < Rows; ++r) acc[r] = 0.0f;
    for (unsigned int b = 0u; b < row_blocks; ++b) {
        for (unsigned int r = 0u; r < Rows; ++r) {
            const unsigned long long row = first_row + min(r, out_dim - 1u - first);
            acc[r] += D::dot(w + row * row_bytes + (unsigned long long)b * D::block_bytes, x_row, b, lane);
        }
    }
    for (unsigned int r = 0u; r < Rows; ++r) {
        const float total = antfly_kq8_warp_sum(acc[r]);
        if (lane == 0u && first + r < out_dim) yr[first + r] = total;
    }
}
extern "C" __global__ void antfly_q4_k_q8_1_gemv(const unsigned char *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    antfly_kq8_gemv<antfly_kq8_q4_k, 1u, false>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input);
}
extern "C" __global__ void antfly_q6_k_q8_1_gemv(const unsigned char *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    antfly_kq8_gemv<antfly_kq8_q6_k, 1u, false>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input);
}
extern "C" __global__ void antfly_q4_k_q8_1_routed_gemv(const unsigned char *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    antfly_kq8_gemv<antfly_kq8_q4_k, 1u, true>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input);
}
extern "C" __global__ void antfly_q6_k_q8_1_routed_gemv(const unsigned char *input, const unsigned char *weight, float *output, const unsigned int *expert_ids, unsigned int row_blocks, unsigned int out_dim, unsigned int source_out_dim, unsigned int row_offset, unsigned int expert_count, unsigned int routes_per_input) {
    antfly_kq8_gemv<antfly_kq8_q6_k, 1u, true>(input, weight, output, expert_ids, row_blocks, out_dim, source_out_dim, row_offset, expert_count, routes_per_input);
}
// tile-codegen:end quant_cuda.kquant_q8_1 family
// tile-codegen:begin routing.route_select family (do not edit; run: zig build tile-kernel-codegen -- --write)
#define thread_float float
#define thread_uint unsigned int
// Best of (score, id) across the 32 lanes; ties to the lower id.
static __device__ __forceinline__ void antfly_route_best(thread_float &score, thread_uint &id) {
    for (unsigned int off = 16u; off > 0u; off >>= 1u) {
        const float other = __shfl_xor_sync(0xffffffffu, score, off); const unsigned int other_id = __shfl_xor_sync(0xffffffffu, id, off);
        if (other > score || (other == score && other_id < id)) { score = other; id = other_id; }
    }
}
template<bool BiasedSigmoid> static __device__ __forceinline__ void antfly_route_select_row(const float *logits, const float *bias, const float *expert_scale, unsigned int *ids, float *weights, unsigned int row, unsigned int experts, unsigned int top_k, float logit_scale, float route_scale, unsigned int lane) {
    const float *l = logits + (unsigned long long)row * experts;
    unsigned int chosen[8]; float chosen_score[8];
    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        float best = -3.402823466e+38f; unsigned int best_id = 0xffffffffu;
        for (unsigned int e = lane; e < experts; e += 32u) {
            bool taken = false;
            for (unsigned int p = 0u; p < slot; ++p) taken = taken || chosen[p] == e;
            if (taken) continue;
            const float s = BiasedSigmoid ? 1.0f / (1.0f + exp(-l[e])) + bias[e] : l[e] * logit_scale;
            if (s > best || (s == best && e < best_id)) { best = s; best_id = e; }
        }
        antfly_route_best(best, best_id);
        chosen[slot] = best_id; chosen_score[slot] = best;
    }
    if (lane != 0u) return;
    float w[8]; float total = 0.0f;
    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        w[slot] = BiasedSigmoid ? 1.0f / (1.0f + exp(-l[chosen[slot]])) : exp(chosen_score[slot] - chosen_score[0]);
        total += w[slot];
    }
    const float norm = total > 0.0f ? (BiasedSigmoid ? route_scale : 1.0f) / total : 0.0f;
    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        const unsigned int e = chosen[slot];
        ids[(unsigned long long)row * top_k + slot] = e;
        weights[(unsigned long long)row * top_k + slot] = w[slot] * norm * (expert_scale ? expert_scale[e] : 1.0f);
    }
}
// With `expert_scale`, each route output is first scaled by its expert's
// scale: ((out * scale) * weight), the order the A4B schedules use.
static __device__ __forceinline__ void antfly_route_reduce_value(const float *route_output, const float *weights, const unsigned int *ids, const float *expert_scale, float *output, unsigned int rows, unsigned int top_k, unsigned int dim, unsigned int index) {
    if (index >= rows * dim) return;
    const unsigned int row = index / dim; const unsigned int col = index - row * dim;
    float value = 0.0f;
    for (unsigned int j = 0u; j < top_k; ++j) {
        const unsigned int route = row * top_k + j;
        const float out = route_output[(unsigned long long)route * dim + col];
        value += (expert_scale ? out * expert_scale[ids[route]] : out) * weights[route];
    }
    output[index] = value;
}
#undef thread_float
#undef thread_uint
extern "C" __global__ void antfly_route_select_softmax(const float *logits, const float *bias, const float *expert_scale, unsigned int *ids, float *weights, unsigned int rows, unsigned int experts, unsigned int top_k, float logit_scale, float route_scale) {
    if (blockIdx.x >= rows || top_k == 0u || top_k > 8u || top_k > experts) return;
    antfly_route_select_row<false>(logits, bias, expert_scale, ids, weights, blockIdx.x, experts, top_k, logit_scale, route_scale, threadIdx.x & 31u);
}
extern "C" __global__ void antfly_route_select_biased_sigmoid(const float *logits, const float *bias, const float *expert_scale, unsigned int *ids, float *weights, unsigned int rows, unsigned int experts, unsigned int top_k, float logit_scale, float route_scale) {
    if (blockIdx.x >= rows || top_k == 0u || top_k > 8u || top_k > experts) return;
    antfly_route_select_row<true>(logits, bias, expert_scale, ids, weights, blockIdx.x, experts, top_k, logit_scale, route_scale, threadIdx.x & 31u);
}
extern "C" __global__ void antfly_route_reduce(const float *route_output, const float *weights, float *output, unsigned int rows, unsigned int top_k, unsigned int dim) {
    antfly_route_reduce_value(route_output, weights, nullptr, nullptr, output, rows, top_k, dim, blockIdx.x * blockDim.x + threadIdx.x);
}
// tile-codegen:end routing.route_select family
// tile-codegen:begin projection.quant_matmul family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include <mma.h>
__device__ __forceinline__ float antfly_qmm_half(const unsigned char *p) { return __half2float(__ushort_as_half((unsigned short)(p[0] | (p[1] << 8)))); }
struct antfly_qmm_q4_0 {
    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
        const unsigned col = tid & 63u, khalf = tid >> 6u;
        const unsigned char *block = weight + ((unsigned long long)min(first_o + col, out_dim - 1u) * (in_dim >> 5) + (k0 >> 5)) * 18u;
        const float d = antfly_qmm_half(block);
        for (unsigned j = 0; j < 16u; ++j) {
            const unsigned char b = block[2u + j];
            wt[(khalf * 16u + j) * 64u + col] = __float2half(d * (float(khalf != 0u ? (b >> 4) : (b & 15u)) - 8.0f));
        }
    }
};
__device__ __forceinline__ void antfly_qmm_q4_k_scale_min(const unsigned char *q, unsigned sub, float &sc, float &mn) {
    if (sub < 4u) { sc = float(q[sub] & 63u); mn = float(q[sub + 4u] & 63u); }
    else { sc = float((q[sub + 4u] & 15u) | ((q[sub - 4u] >> 6) << 4)); mn = float((q[sub + 4u] >> 4) | ((q[sub] >> 6) << 4)); }
}
struct antfly_qmm_q4_k {
    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
        const unsigned col = tid & 63u, khalf = tid >> 6u;
        const unsigned char *block = weight + ((unsigned long long)min(first_o + col, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 144u;
        const unsigned sub = (k0 & 255u) >> 5;
        float sc, mn; antfly_qmm_q4_k_scale_min(block + 4u, sub, sc, mn);
        const float d = antfly_qmm_half(block) * sc, m = antfly_qmm_half(block + 2u) * mn;
        const unsigned char *qs = block + 16u + (sub >> 1) * 32u + khalf * 16u;
        const bool hi = (sub & 1u) != 0u;
        for (unsigned j = 0; j < 16u; ++j) wt[(khalf * 16u + j) * 64u + col] = __float2half(d * float(hi ? (qs[j] >> 4) : (qs[j] & 15u)) - m);
    }
};
struct antfly_qmm_q6_k {
    static __device__ __forceinline__ void stage(__half *wt, const unsigned char *weight, unsigned first_o, unsigned out_dim, unsigned in_dim, unsigned k0, unsigned tid) {
        const unsigned col = tid & 63u, khalf = tid >> 6u, gcol = first_o + col;
        const unsigned char *block = weight + ((unsigned long long)min(gcol, out_dim - 1u) * (in_dim >> 8) + (k0 >> 8)) * 210u;
        const unsigned v0 = (k0 & 255u) + khalf * 16u, n = v0 >> 7, k = (v0 >> 5) & 3u, l0 = v0 & 31u;
        const unsigned char *lo = block + 64u * n + (k & 1u) * 32u + l0, *hi = block + 128u + 32u * n + l0;
        const float d = antfly_qmm_half(block + 208u) * float((signed char)block[192u + 8u * n + l0 / 16u + 2u * k]);
        const unsigned lo_shift = (k >> 1) * 4u, hi_shift = 2u * k;
        for (unsigned j = 0; j < 16u; ++j) {
            const int q = int(((lo[j] >> lo_shift) & 15u) | (((hi[j] >> hi_shift) & 3u) << 4)) - 32;
            wt[(khalf * 16u + j) * 64u + col] = __float2half(gcol < out_dim ? d * float(q) : 0.0f);
        }
    }
};
template<typename F, bool Grouped>
__device__ __forceinline__ void antfly_qmm_tile(const float *input, const unsigned char *weight, float *output, unsigned in_dim, unsigned out_dim,
        unsigned first_o, unsigned first_r, unsigned rows, const unsigned *routes, unsigned start, unsigned routes_per_input) {
    using namespace nvcuda;
    __shared__ __align__(32) __half wt[32 * 64];
    __shared__ __align__(32) __half xt[64 * 32];
    __shared__ __align__(32) float ct[4][32 * 32];
    const unsigned tid = threadIdx.x, warp = tid >> 5u;
    const unsigned wm = (warp >> 1) * 32u, wn = (warp & 1u) * 32u;
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc[2][2];
    for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::fill_fragment(acc[i][j], 0.0f);
    for (unsigned k0 = 0; k0 < in_dim; k0 += 32u) {
        F::stage(wt, weight, first_o, out_dim, in_dim, k0, tid);
        for (unsigned i = 0; i < 4u; ++i) {
            const unsigned idx = tid + i * 128u, r = idx >> 3, k4 = (idx & 7u) * 4u;
            float4 v = make_float4(0.0f, 0.0f, 0.0f, 0.0f);
            if (first_r + r < rows) {
                const unsigned in_row = Grouped ? (routes_per_input != 0u ? routes[start + first_r + r] / routes_per_input : routes[start + first_r + r]) : first_r + r;
                v = *reinterpret_cast<const float4 *>(input + (unsigned long long)in_row * in_dim + k0 + k4);
            }
            __half *dst = xt + r * 32u + k4;
            dst[0] = __float2half(v.x); dst[1] = __float2half(v.y); dst[2] = __float2half(v.z); dst[3] = __float2half(v.w);
        }
        __syncthreads();
        for (unsigned kk = 0; kk < 32u; kk += 16u) {
            wmma::fragment<wmma::matrix_a, 16, 16, 16, __half, wmma::row_major> a[2];
            wmma::fragment<wmma::matrix_b, 16, 16, 16, __half, wmma::row_major> b[2];
            for (int i = 0; i < 2; ++i) wmma::load_matrix_sync(a[i], xt + (wm + i * 16u) * 32u + kk, 32);
            for (int j = 0; j < 2; ++j) wmma::load_matrix_sync(b[j], wt + kk * 64u + wn + j * 16u, 64);
            for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::mma_sync(acc[i][j], a[i], b[j], acc[i][j]);
        }
        __syncthreads();
    }
    for (int i = 0; i < 2; ++i) for (int j = 0; j < 2; ++j) wmma::store_matrix_sync(ct[warp] + i * 16 * 32 + j * 16, acc[i][j], 32, wmma::mem_row_major);
    __syncwarp();
    const unsigned lane = tid & 31u;
    for (unsigned e = lane; e < 1024u; e += 32u) {
        const unsigned r = wm + (e >> 5), c = wn + (e & 31u);
        if (first_r + r < rows && first_o + c < out_dim) {
            const unsigned out_row = Grouped ? routes[start + first_r + r] : first_r + r;
            output[(unsigned long long)out_row * out_dim + first_o + c] = ct[warp][e];
        }
    }
}
extern "C" __global__ void antfly_q4_0_quant_mm(const float *input, const unsigned char *weight, float *output, unsigned rows, unsigned in_dim, unsigned out_dim) {
    const unsigned first_o = blockIdx.x * 64u, first_r = blockIdx.y * 64u;
    if (in_dim == 0u || in_dim % 32u != 0u || first_r >= rows || first_o >= out_dim) return;
    antfly_qmm_tile<antfly_qmm_q4_0, false>(input, weight, output, in_dim, out_dim, first_o, first_r, rows, nullptr, 0u, 0u);
}
extern "C" __global__ void antfly_q4_k_quant_mm(const float *input, const unsigned char *weight, float *output, unsigned rows, unsigned in_dim, unsigned out_dim) {
    const unsigned first_o = blockIdx.x * 64u, first_r = blockIdx.y * 64u;
    if (in_dim == 0u || in_dim % 256u != 0u || first_r >= rows || first_o >= out_dim) return;
    antfly_qmm_tile<antfly_qmm_q4_k, false>(input, weight, output, in_dim, out_dim, first_o, first_r, rows, nullptr, 0u, 0u);
}
extern "C" __global__ void antfly_q6_k_quant_mm(const float *input, const unsigned char *weight, float *output, unsigned rows, unsigned in_dim, unsigned out_dim) {
    const unsigned first_o = blockIdx.x * 64u, first_r = blockIdx.y * 64u;
    if (in_dim == 0u || in_dim % 256u != 0u || first_r >= rows || first_o >= out_dim) return;
    antfly_qmm_tile<antfly_qmm_q6_k, false>(input, weight, output, in_dim, out_dim, first_o, first_r, rows, nullptr, 0u, 0u);
}
extern "C" __global__ void antfly_q4_0_grouped_mm(const float *input, const unsigned char *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {
    if (blockIdx.y >= tile_count[0] || blockIdx.x * 64u >= out_dim) return;
    const uint4 tile = tiles[blockIdx.y];
    const unsigned long long row_bytes = (unsigned long long)(in_dim / 32u) * 18u;
    const unsigned char *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * row_bytes;
    antfly_qmm_tile<antfly_qmm_q4_0, true>(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 64u, 0u, tile.z, routes, tile.y, routes_per_input);
}
extern "C" __global__ void antfly_q4_k_grouped_mm(const float *input, const unsigned char *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {
    if (blockIdx.y >= tile_count[0] || blockIdx.x * 64u >= out_dim) return;
    const uint4 tile = tiles[blockIdx.y];
    const unsigned long long row_bytes = (unsigned long long)(in_dim / 256u) * 144u;
    const unsigned char *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * row_bytes;
    antfly_qmm_tile<antfly_qmm_q4_k, true>(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 64u, 0u, tile.z, routes, tile.y, routes_per_input);
}
extern "C" __global__ void antfly_q6_k_grouped_mm(const float *input, const unsigned char *weight, float *output, const unsigned *routes, const uint4 *tiles, const unsigned *tile_count, unsigned in_dim, unsigned out_dim, unsigned source_out_dim, unsigned row_offset, unsigned routes_per_input) {
    if (blockIdx.y >= tile_count[0] || blockIdx.x * 64u >= out_dim) return;
    const uint4 tile = tiles[blockIdx.y];
    const unsigned long long row_bytes = (unsigned long long)(in_dim / 256u) * 210u;
    const unsigned char *expert_weight = weight + ((unsigned long long)tile.x * source_out_dim + row_offset) * row_bytes;
    antfly_qmm_tile<antfly_qmm_q6_k, true>(input, expert_weight, output, in_dim, out_dim, blockIdx.x * 64u, 0u, tile.z, routes, tile.y, routes_per_input);
}
extern "C" __global__ void antfly_route_group_count(const unsigned *ids, unsigned *counts, unsigned routes, unsigned experts) {
    const unsigned r = blockIdx.x * blockDim.x + threadIdx.x;
    if (r < routes && ids[r] < experts) atomicAdd(&counts[ids[r]], 1u);
}
extern "C" __global__ void antfly_route_group_layout(unsigned *counts, unsigned *cursors, uint4 *tiles, unsigned *tile_count, unsigned experts, unsigned max_tiles) {
    if (blockIdx.x != 0u || threadIdx.x != 0u) return;
    unsigned offset = 0u, n = 0u;
    for (unsigned e = 0u; e < experts; ++e) {
        const unsigned c = counts[e];
        cursors[e] = offset;
        for (unsigned s = 0u; s < c && n < max_tiles; s += 64u) tiles[n++] = make_uint4(e, offset + s, min(64u, c - s), 0u);
        offset += c;
        counts[e] = 0u;
    }
    tile_count[0] = n;
}
extern "C" __global__ void antfly_route_group_scatter(const unsigned *ids, unsigned *cursors, unsigned *routes, unsigned count, unsigned experts) {
    const unsigned r = blockIdx.x * blockDim.x + threadIdx.x;
    if (r < count && ids[r] < experts) routes[atomicAdd(&cursors[ids[r]], 1u)] = r;
}
// tile-codegen:end projection.quant_matmul family

// tile-codegen:begin quant_cuda.cols4_tree.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q8_0_pair_nobias_f32_tile4(ANTFLY_CUDA_QUANT_PAIR_PARAMS) {
    const unsigned int cols = 4u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile_local = global - row * tiles_per_row;
    unsigned int projection = tile_local / tiles;
    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    float* dst = projection == 0u ? dst_a : dst_b;
#include "../kernels/q8_projection_tile4.cuh"
}
// tile-codegen:end quant_cuda.cols4_tree.0 family

// tile-codegen:begin quant_cuda.q4_0_projections.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_pair_nobias_f32_tile4(ANTFLY_CUDA_QUANT_PAIR_PARAMS) {
    const unsigned int cols = 4u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile_local = global - row * tiles_per_row;
    unsigned int projection = tile_local / tiles;
    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    float* dst = projection == 0u ? dst_a : dst_b;
    antfly_q4_0_tile_cols_at<4u, 8u>(dst, input, weight, rows, in_dim, out_dim, row, col_tile);
}
// tile-codegen:end quant_cuda.q4_0_projections.0 family

// tile-codegen:begin projection.direct.9 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_pair_nobias_f32_tile4_w4(ANTFLY_CUDA_QUANT_PAIR_PARAMS) {
    const unsigned int cols = 4u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile_local = global - row * tiles_per_row;
    unsigned int projection = tile_local / tiles;
    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    float* dst = projection == 0u ? dst_a : dst_b;
    antfly_q4_0_tile_cols_at<4u, 4u>(dst, input, weight, rows, in_dim, out_dim, row, col_tile);
}
// tile-codegen:end projection.direct.9 family

// tile-codegen:begin quant_cuda.q4_q8.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
template<unsigned int Warps>
__device__ __forceinline__ void antfly_q4_0_pair_q8_1_tile4_impl(
    float* dst_a,
    float* dst_b,
    const unsigned char* q8_input,
    const unsigned char* weight_a,
    const unsigned char* weight_b,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    const unsigned int cols = 4u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile_local = global - row * tiles_per_row;
    unsigned int projection = tile_local / tiles;
    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    float* dst = projection == 0u ? dst_a : dst_b;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[4][Warps];
    float acc[4];
    bool full_tile = col_tile + 3u < out_dim;
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) acc[c] = 0.0f;

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        if (full_tile) {
            #pragma unroll
            for (unsigned int c = 0u; c < 4u; ++c) {
                unsigned int col = col_tile + c;
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        } else {
            #pragma unroll
            for (unsigned int c = 0u; c < 4u; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                    acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                }
            }
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<4u, Warps>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}

template<unsigned int Warps, bool Pair>
__device__ __forceinline__ void antfly_q4_0_q8_1_row_at(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int row,
    unsigned int col,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int activation
) {
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    const unsigned char* gate_row = weight_gate + (size_t)col * row_blocks * 18u;
    const unsigned char* up_row = weight_up + (size_t)col * row_blocks * 18u;
    __shared__ float gate_partial[Warps];
    __shared__ float up_partial[Warps];
    float gate_acc = 0.0f;
    float up_acc = 0.0f;

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += Warps * 16u) {
        const unsigned int ahead = block + Warps * 16u;
        if (ahead < row_blocks) {
            asm volatile("prefetch.global.L2 [%0];" :: "l"(gate_row + ahead * 18u));
            if (Pair) asm volatile("prefetch.global.L2 [%0];" :: "l"(up_row + ahead * 18u));
        }
        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        gate_acc += antfly_q4_0_q8_1_partial_mmvq2(gate_row + block * 18u, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
        if (Pair) up_acc += antfly_q4_0_q8_1_partial_mmvq2(up_row + block * 18u, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    }

    const float gate_sum = antfly_device_warp_reduce_sum(gate_acc);
    const float up_sum = Pair ? antfly_device_warp_reduce_sum(up_acc) : 0.0f;
    if (lane == 0u) {
        gate_partial[warp] = gate_sum;
        if (Pair) up_partial[warp] = up_sum;
    }
    __syncthreads();
    if (tid == 0u) {
        float gate_y = 0.0f;
        float up_y = 0.0f;
        #pragma unroll
        for (unsigned int w = 0u; w < Warps; ++w) {
            gate_y += gate_partial[w];
            if (Pair) up_y += up_partial[w];
        }
        dst[row * out_dim + col] = Pair ? antfly_decoder_activation_precise_f32(gate_y, activation) * up_y : gate_y;
    }
}

template<unsigned int Warps, bool Pair>
__device__ __forceinline__ void antfly_q4_0_q8_1_row_impl(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int activation
) {
    unsigned int col = blockIdx.x;
    unsigned int row = blockIdx.y;
    if (col >= out_dim || row >= rows) return;
    antfly_q4_0_q8_1_row_at<Warps, Pair>(dst, q8_input, weight_gate, weight_up, row, col, in_dim, out_dim, activation);
}

extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_row_w4(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    antfly_q4_0_q8_1_row_impl<4u, false>(dst, q8_input, weight, weight, rows, in_dim, out_dim, 0u);
}

extern "C" __global__ void antfly_linear_q4_0_q8_1_f32_row_w8(ANTFLY_CUDA_Q8_INPUT_LINEAR_PARAMS) {
    antfly_q4_0_q8_1_row_impl<8u, false>(dst, q8_input, weight, weight, rows, in_dim, out_dim, 0u);
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_f32_row_w4(ANTFLY_CUDA_Q8_INPUT_PAIR_ACTIVATION_PARAMS) {
    antfly_q4_0_q8_1_row_impl<4u, true>(dst, q8_input, weight_gate, weight_up, rows, in_dim, out_dim, activation);
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_f32_row_w8(ANTFLY_CUDA_Q8_INPUT_PAIR_ACTIVATION_PARAMS) {
    antfly_q4_0_q8_1_row_impl<8u, true>(dst, q8_input, weight_gate, weight_up, rows, in_dim, out_dim, activation);
}
// tile-codegen:end quant_cuda.q4_q8.2 family

// tile-codegen:begin quant_cuda.q4_0_projections.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_pair_nobias_q8_1_f32_tile4(ANTFLY_CUDA_Q8_INPUT_PAIR_PARAMS) {
    antfly_q4_0_pair_q8_1_tile4_impl<4u>(dst_a, dst_b, q8_input, weight_a, weight_b, rows, in_dim, out_dim);
}

extern "C" __global__ void antfly_linear_q4_0_pair_nobias_q8_1_f32_tile4_w8(ANTFLY_CUDA_Q8_INPUT_PAIR_PARAMS) {
    antfly_q4_0_pair_q8_1_tile4_impl<8u>(dst_a, dst_b, q8_input, weight_a, weight_b, rows, in_dim, out_dim);
}
// tile-codegen:end quant_cuda.q4_0_projections.1 family

// tile-codegen:begin projection.direct.10 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_pair_nobias_q8_1_f32_tile8(ANTFLY_CUDA_Q8_INPUT_PAIR_PARAMS) {
    const unsigned int cols = 8u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile_local = global - row * tiles_per_row;
    unsigned int projection = tile_local / tiles;
    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    float* dst = projection == 0u ? dst_a : dst_b;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[8][4];
    float acc[8];
    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) acc[c] = 0.0f;

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<8u, 4u>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
// tile-codegen:end projection.direct.10 family

// tile-codegen:begin projection.direct.11 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_pair_activation_f32_tile4_w4(
    float* dst,
    const float* input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int activation
) {
    const unsigned int cols = 4u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles;
    if (row >= rows) return;
    unsigned int col_tile = (global - row * tiles) * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float gate_partial[4][4];
    __shared__ float up_partial[4][4];
    float gate_acc[4];
    float up_acc[4];
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) {
        gate_acc[c] = 0.0f;
        up_acc[c] = 0.0f;
    }

    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        float x = input[row * in_dim + i];
        unsigned int block = i / 32u;
        unsigned int lane = i - block * 32u;
        unsigned int q_offset = 2u + (lane & 15u);
        unsigned int high_nibble = lane >> 4u;
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
                const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
                gate_acc[c] += x * antfly_q4_0_value_nibble(gate_bp, q_offset, high_nibble);
                up_acc[c] += x * antfly_q4_0_value_nibble(up_bp, q_offset, high_nibble);
            }
        }
    }

    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) {
        float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
        float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
        if (lane == 0u && warp < 4u) {
            gate_partial[c][warp] = gate_sum;
            up_partial[c][warp] = up_sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                float gate_y = 0.0f;
                float up_y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < 4u; ++w) {
                    gate_y += gate_partial[c][w];
                    up_y += up_partial[c][w];
                }
                dst[row * out_dim + col] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
            }
        }
    }
}
// tile-codegen:end projection.direct.11 family

// tile-codegen:begin quant_cuda.pair_activation_q8_1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
template<unsigned int Warps>
__device__ __forceinline__ void antfly_q4_0_pair_activation_q8_1_tile4_impl(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int activation
) {
    const unsigned int cols = 4u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles;
    if (row >= rows) return;
    unsigned int col_tile = (global - row * tiles) * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float gate_partial[4][Warps];
    __shared__ float up_partial[4][Warps];
    float gate_acc[4];
    float up_acc[4];
    bool full_tile = col_tile + 3u < out_dim;
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) {
        gate_acc[c] = 0.0f;
        up_acc[c] = 0.0f;
    }

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        if (full_tile) {
            #pragma unroll
            for (unsigned int c = 0u; c < 4u; ++c) {
                unsigned int col = col_tile + c;
                const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
                const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
                gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        } else {
            #pragma unroll
            for (unsigned int c = 0u; c < 4u; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
                    const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
                    gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                    up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                }
            }
        }
    }

    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) {
        float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
        float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
        if (lane == 0u && warp < Warps) {
            gate_partial[c][warp] = gate_sum;
            up_partial[c][warp] = up_sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (full_tile || col < out_dim) {
                float gate_y = 0.0f;
                float up_y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < Warps; ++w) {
                    gate_y += gate_partial[c][w];
                    up_y += up_partial[c][w];
                }
                dst[row * out_dim + col] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
            }
        }
    }
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_f32_tile4(ANTFLY_CUDA_Q8_INPUT_PAIR_ACTIVATION_PARAMS) {
    antfly_q4_0_pair_activation_q8_1_tile4_impl<4u>(dst, q8_input, weight_gate, weight_up, rows, in_dim, out_dim, activation);
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_f32_tile4_w8(ANTFLY_CUDA_Q8_INPUT_PAIR_ACTIVATION_PARAMS) {
    antfly_q4_0_pair_activation_q8_1_tile4_impl<8u>(dst, q8_input, weight_gate, weight_up, rows, in_dim, out_dim, activation);
}
// tile-codegen:end quant_cuda.pair_activation_q8_1 family

// Qualified resident Gemma 4 26B-A4B Q4_0 path. The router and both expert
// projections remain device-side for decode and prefill. Packed projection
// bases may alias (fused gate/up); independent strides also support split GGUF
// sources without copying either representation into a second arena.
__device__ __forceinline__ bool antfly_a4b_route_better(
    float lhs_value,
    unsigned int lhs_id,
    float rhs_value,
    unsigned int rhs_id
) {
    return lhs_value > rhs_value || (lhs_value == rhs_value && lhs_id < rhs_id);
}

__device__ __forceinline__ float antfly_a4b_exp_approx_f32(float x_in) {
    if (isnan(x_in)) return x_in;
    if (x_in > 88.7228f) return __int_as_float(0x7f800000);
    if (x_in < -87.34f) return 0.0f;
    const float x = fminf(88.7228f, fmaxf(-87.34f, x_in));
    const float biased = __fadd_rn(__fmul_rn(x, 1.4426950408889634074f), x < 0.0f ? -0.5f : 0.5f);
    const int ki = __float2int_rz(biased);
    const float k = (float)ki;
    const float r = __fsub_rn(x, __fmul_rn(k, 0.69314718055994530942f));
    float p = 0.0013888889f;
    p = fmaf(p, r, 0.008333334f);
    p = fmaf(p, r, 0.041666668f);
    p = fmaf(p, r, 0.16666667f);
    p = fmaf(p, r, 0.5f);
    p = fmaf(p, r, 1.0f);
    p = fmaf(p, r, 1.0f);
    return __fmul_rn(p, __int_as_float((ki + 127) << 23));
}

// tile-codegen:begin selection.direct.9 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Top `top_k` experts of each logits row (up to 1024 experts, ties to the
// lower id), weighted by the softmax over the selected logits and folded
// with the optional per-expert scale.
extern "C" __global__ void antfly_moe_topk_rows_f32(
    unsigned int* route_ids,
    float* route_weights,
    const float* logits,
    const float* expert_scale,
    unsigned int rows,
    unsigned int num_experts,
    unsigned int top_k,
    float logit_scale
) {
    const unsigned int row = blockIdx.x;
    const unsigned int tid = threadIdx.x;
    if (row >= rows || num_experts == 0u || num_experts > 1024u ||
        top_k == 0u || top_k > 8u || top_k > num_experts || blockDim.x != 128u) return;
    __shared__ float values[128];
    __shared__ unsigned int ids[128];
    __shared__ unsigned int selected_ids[8];
    __shared__ float selected_logits[8];

    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        // Each thread's best unselected expert among tid, tid + 128, ...
        float candidate = -3.402823466e+38f;
        unsigned int candidate_id = 0xffffffffu;
        for (unsigned int expert = tid; expert < num_experts; expert += 128u) {
            bool already_selected = false;
            for (unsigned int prior = 0u; prior < slot; ++prior) already_selected |= selected_ids[prior] == expert;
            if (already_selected) continue;
            const float value = __fmul_rn(logits[(size_t)row * num_experts + expert], logit_scale);
            if (antfly_a4b_route_better(value, expert, candidate, candidate_id)) {
                candidate = value;
                candidate_id = expert;
            }
        }
        values[tid] = candidate;
        ids[tid] = candidate_id;
        __syncthreads();
        for (unsigned int stride = 64u; stride != 0u; stride >>= 1u) {
            if (tid < stride && antfly_a4b_route_better(values[tid + stride], ids[tid + stride], values[tid], ids[tid])) {
                values[tid] = values[tid + stride];
                ids[tid] = ids[tid + stride];
            }
            __syncthreads();
        }
        if (tid == 0u) {
            selected_ids[slot] = ids[0];
            selected_logits[slot] = values[0];
        }
        __syncthreads();
    }

    if (tid == 0u) {
        float selected_sum = 0.0f;
        float selected_exp[8];
        const float max_selected = selected_logits[0];
        for (unsigned int slot = 0u; slot < top_k; ++slot) {
            selected_exp[slot] = antfly_a4b_exp_approx_f32(__fsub_rn(selected_logits[slot], max_selected));
            selected_sum = __fadd_rn(selected_sum, selected_exp[slot]);
        }
        for (unsigned int slot = 0u; slot < top_k; ++slot) {
            const unsigned int expert = selected_ids[slot];
            float weight = selected_sum > 0.0f ? selected_exp[slot] / selected_sum : 0.0f;
            if (expert_scale != nullptr) weight = __fmul_rn(weight, expert_scale[expert]);
            route_ids[(size_t)row * top_k + slot] = expert;
            route_weights[(size_t)row * top_k + slot] = weight;
        }
    }
}

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
// Preserve the 128-entry reduction tree, including the lower-ID tie break.
extern "C" __global__ void antfly_top8_f32_warp_128(
    unsigned* route_ids, float* route_weights, const float* logits,
    const float* expert_scale, unsigned rows, unsigned num_experts, unsigned top_k, float logit_scale) {
    const unsigned lane = threadIdx.x;
    float local[4];
    unsigned local_id[4];
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) {
        local_id[j] = lane + 32 * j;
        local[j] = __fmul_rn(logits[local_id[j]], logit_scale);
    }
    unsigned winner = 0;
    float score = 0;
    #pragma unroll
    for (unsigned slot = 0; slot < 8; ++slot) {
        float first = local[0], second = local[1];
        unsigned i = local_id[0], j = local_id[1];
        if (antfly_a4b_route_better(local[2], local_id[2], first, i)) {
            first = local[2]; i = local_id[2];
        }
        if (antfly_a4b_route_better(local[3], local_id[3], second, j)) {
            second = local[3]; j = local_id[3];
        }
        if (antfly_a4b_route_better(second, j, first, i)) {
            first = second; i = j;
        }
        #pragma unroll
        for (unsigned stride = 16; stride; stride >>= 1) {
            const float rhs = __shfl_down_sync(0xffffffffu, first, stride);
            const unsigned rhs_id = __shfl_down_sync(0xffffffffu, i, stride);
            if (lane < stride && antfly_a4b_route_better(rhs, rhs_id, first, i)) {
                first = rhs; i = rhs_id;
            }
        }
        const unsigned selected = __shfl_sync(0xffffffffu, i, 0);
        const float selected_value = __shfl_sync(0xffffffffu, first, 0);
        if (lane == slot) { winner = selected; score = selected_value; }
        #pragma unroll
        for (unsigned k = 0; k < 4; ++k) {
            if (local_id[k] == selected) { local[k] = -3.402823466e38f; local_id[k] = 0xffffffffu; }
        }
    }
    float maximum = __shfl_sync(0xffffffffu, score, 0);
    float weight = antfly_a4b_exp_approx_f32(__fsub_rn(score, maximum));
    float sum = 0;
    #pragma unroll
    for (unsigned k = 0; k < 8; ++k) sum = __fadd_rn(sum, __shfl_sync(0xffffffffu, weight, k));
    if (lane < 8) {
        weight = sum > 0 ? weight / sum : 0;
        route_ids[lane] = winner;
        route_weights[lane] = expert_scale ? __fmul_rn(weight, expert_scale[winner]) : weight;
    }
}
#endif
// tile-codegen:end selection.direct.9 family

// tile-codegen:begin selection.direct.10 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_probability_top8_f32_128(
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
// tile-codegen:end selection.direct.10 family

#include "../kernels/routed_q4_q8_warp_columns.cuh"

// tile-codegen:begin expert.projection.direct.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_group_routes_u32_tile4096_pad16(const unsigned *ids, unsigned *order,
                                                                  unsigned count) {
    constexpr unsigned Tile = 4096;
    __shared__ unsigned offsets[128];
    // Reserve up to fifteen padding slots for each of the 128 experts.
    unsigned tid = threadIdx.x, begin = blockIdx.x * Tile;
    const unsigned dst = blockIdx.x * (Tile + 128 * 15);
    const unsigned cap = ((min(Tile, count - begin) + 128u * 15u + 15u) / 16u) * 16u;
    for (unsigned j = tid; j < cap; j += blockDim.x)
        order[dst + j] = ~0u;
    if (tid < 128)
        offsets[tid] = 0;
    __syncthreads();
    for (unsigned j = tid; j < Tile && begin + j < count; j += blockDim.x)
        atomicAdd(offsets + ids[begin + j], 1u);
    __syncthreads();
    if (!tid) {
        unsigned sum = 0;
        for (unsigned i = 0; i < 128; i++) {
            unsigned c = offsets[i];
            offsets[i] = sum;
            sum += (c + 15u) & ~15u;
        }
    }
    __syncthreads();
    for (unsigned j = tid; j < Tile && begin + j < count; j += blockDim.x)
        order[dst + atomicAdd(offsets + ids[begin + j], 1u)] = ((begin + j) << 8) | ids[begin + j];
}

// tile-codegen:end expert.projection.direct.4 family
// tile-codegen:begin expert.projection.direct.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void
antfly_routed_gate_up_q4_0_q8_1_mma16x8_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    routed_q4_q8_mma_projection<true>(dst, q8_input, gate_base, up_base, route_ids, in_dim, out_dim, top_k,
                                      gate_expert_stride, up_expert_stride, activation);
#endif
}

// tile-codegen:end expert.projection.direct.5 family
// tile-codegen:begin expert.projection.direct.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void
antfly_routed_down_q4_0_q8_1_mma16x8_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    routed_q4_q8_mma_projection<false>(expert_output, q8_activated, down_base, nullptr, route_ids, in_dim,
                                       out_dim, top_k, down_expert_stride, 0, 0);
#endif
}
// tile-codegen:end expert.projection.direct.6 family
// tile-codegen:begin expert.projection.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_a4b_q4_0_gate_up_rows_q8_1_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
    if (blockDim.y == 4u) {
        const size_t expert = route_ids[blockIdx.x];
        antfly_routed_q4_q8_warp_columns<88, 4, true>(dst,
            q8_input + (size_t)(blockIdx.x / top_k) * 88u * 36u,
            gate_base + expert * gate_expert_stride, up_base + expert * up_expert_stride,
            out_dim, activation);
        return;
    }
    const unsigned int cols = 4u;
    const unsigned int tiles = (out_dim + cols - 1u) / cols;
    // During prefill, consecutive blocks reuse an output tile across routes.
    const bool tile_major = gridDim.y > 1u;
    const unsigned int route = tile_major ? blockIdx.x : blockIdx.x / tiles;
    const unsigned int route_count = rows * top_k;
    if (route >= route_count) return;
    const unsigned int row = route / top_k;
    const unsigned int expert = route_ids[route];
    const unsigned int col_tile = (tile_major ? blockIdx.y : blockIdx.x - route * tiles) * cols;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned char* weight_gate = gate_base + (size_t)expert * gate_expert_stride;
    const unsigned char* weight_up = up_base + (size_t)expert * up_expert_stride;
    __shared__ float gate_partial[4][8];
    __shared__ float up_partial[4][8];
    float gate_acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    float up_acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    const unsigned int row_blocks = in_dim / 32u;
    const unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + ((size_t)row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* gate_bp = weight_gate + ((size_t)col * row_blocks + block) * 18u;
                const unsigned char* up_bp = weight_up + ((size_t)col * row_blocks + block) * 18u;
                gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        }
    }
    #pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        const float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
        const float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
        if (lane == 0u && warp < 8u) {
            gate_partial[c][warp] = gate_sum;
            up_partial[c][warp] = up_sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                float gate_y = 0.0f;
                float up_y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0u; w < 8u; ++w) {
                    gate_y += gate_partial[c][w];
                    up_y += up_partial[c][w];
                }
                dst[(size_t)route * out_dim + col] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
            }
        }
    }
}
// tile-codegen:end expert.projection.direct.0 family

// tile-codegen:begin expert.projection.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_a4b_q4_0_down_rows_q8_1_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    if (blockDim.y == 4u) {
        const size_t expert = route_ids[blockIdx.x];
        antfly_routed_q4_q8_warp_columns<22, 16, false>(expert_output,
            q8_activated + (size_t)blockIdx.x * 22u * 36u, down_base + expert * down_expert_stride,
            nullptr, out_dim, 0u);
        return;
    }
    const unsigned int cols = 8u;
    const bool tile_major = gridDim.z > 1u;
    const unsigned int col_tile = (tile_major ? blockIdx.z : blockIdx.x) * cols;
    const unsigned int route = tile_major ? blockIdx.x : blockIdx.y;
    const unsigned int route_count = rows * top_k;
    if (route >= route_count) return;
    const unsigned int expert = route_ids[route];
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int row_blocks = in_dim / 32u;
    const unsigned char* weight = down_base + (size_t)expert * down_expert_stride;
    __shared__ float warp_partial[8][4];
    float acc[8] = {0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f};
    const unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_activated + ((size_t)route * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + ((size_t)col * row_blocks + block) * 18u;
                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<8u, 4u>(expert_output, route, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
// tile-codegen:end expert.projection.direct.1 family

// Decode-only A4B down projection. Its 704-wide input has 22 Q4_0 blocks, so
// only 44 threads contribute. Two warps retain the original thread/block
// mapping and arithmetic while avoiding two idle warps per CTA.
// tile-codegen:begin expert.projection.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_a4b_q4_0_down_rows_q8_1_f32_compact(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    if (rows != 1u || top_k != 8u || in_dim != 704u || out_dim != 2816u || blockDim.x != 64u) return;
    const unsigned int cols = 8u;
    const unsigned int col_tile = blockIdx.x * cols;
    const unsigned int route = blockIdx.y;
    if (route >= 8u) return;
    const unsigned int expert = route_ids[route];
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned char* weight = down_base + (size_t)expert * down_expert_stride;
    __shared__ float warp_partial[8][2];
    float acc[8] = {0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f, 0.0f};
    const unsigned int iqs = (tid & 1u) * 2u;
    const unsigned int block = tid >> 1u;
    if (block < 22u) {
        const unsigned char* q8_bp = q8_activated + ((size_t)route * 22u + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned char* bp = weight + ((size_t)(col_tile + c) * 22u + block) * 18u;
            acc[c] = antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<8u, 2u>(
        expert_output,
        route,
        2816u,
        col_tile,
        acc,
        &warp_partial[0][0],
        tid,
        lane,
        warp
    );
}
// tile-codegen:end expert.projection.direct.2 family

// tile-codegen:begin expert.projection.direct.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
extern "C" __global__ void antfly_routed_down_q4_0_q8_1_f32_tile2_w2(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    if (rows != 1u || top_k != 8u || in_dim != 704u || out_dim != 2816u) return;
    const unsigned int lane = threadIdx.x;
    const unsigned int route = blockIdx.x;
    const unsigned int column = (blockIdx.y * 2u + threadIdx.y) * 2u;
    const unsigned int iqs = (lane & 1u) * 2u;
    const unsigned char* weight = down_base + (size_t)route_ids[route] * down_expert_stride;
    float sums[2] = {};

    // Reduce the same two groups of 16 Q4 blocks as the compact dot.
#pragma unroll
    for (unsigned int group = 0; group < 2u; ++group) {
        const unsigned int block = group * 16u + lane / 2u;
        float partial[2] = {};
        if (block < 22u) {
            const unsigned char* q8_bp = q8_activated + ((size_t)route * 22u + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"
            int correction = __dp4a(q8_low0, 0x01010101, 0);
            correction = __dp4a(q8_low1, 0x01010101, correction);
            correction = __dp4a(q8_high0, 0x01010101, correction);
            correction = -8 * __dp4a(q8_high1, 0x01010101, correction);
#pragma unroll
            for (unsigned int c = 0; c < 2u; ++c) {
                const unsigned char* bp = weight + ((size_t)(column + c) * 22u + block) * 18u;
                const unsigned short* packed = (const unsigned short*)(bp + 2u + 4u * iqs);
                const unsigned int a = (unsigned int)packed[0] | ((unsigned int)packed[1] << 16);
                const unsigned int b = (unsigned int)packed[2] | ((unsigned int)packed[3] << 16);
                constexpr unsigned int mask = 0x0f0f0f0f;
                int dot = __dp4a((int)(a & mask), q8_low0, correction);
                dot = __dp4a((int)((a >> 4) & mask), q8_high0, dot);
                dot = __dp4a((int)(b & mask), q8_low1, dot);
                dot = __dp4a((int)((b >> 4) & mask), q8_high1, dot);
                partial[c] = antfly_half_to_float(*(const unsigned short*)bp) * q8_d * (float)dot;
            }
        }
#pragma unroll
        for (unsigned int c = 0; c < 2u; ++c) sums[c] += antfly_device_warp_reduce_sum(partial[c]);
    }
    if (lane == 0u) {
        expert_output[(size_t)route * out_dim + column] = sums[0];
        expert_output[(size_t)route * out_dim + column + 1u] = sums[1];
    }
}
#endif

// tile-codegen:end expert.projection.direct.7 family
// tile-codegen:begin expert.projection.direct.8 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_pack_routed_q4_0_planes8(unsigned char* dest, const unsigned char* source,
        size_t dst_stride, size_t src_stride, unsigned columns, unsigned blocks) {
    const unsigned index = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned lane = index % 32, tile_k = index / 32;
    if (tile_k >= columns / 8 * blocks) return;
    const unsigned col = (tile_k / blocks) * 8 + lane / 4;
    const unsigned short* block = reinterpret_cast<const unsigned short*>(source + blockIdx.y * src_stride
            + ((size_t)col * blocks + tile_k % blocks) * 18);
    unsigned char* plane = dest + blockIdx.y * dst_stride;
    const unsigned word = lane % 4;
    reinterpret_cast<uint32_t*>(plane)[index] = (uint32_t)block[1 + word * 2] | ((uint32_t)block[2 + word * 2] << 16);
    if (word == 0) reinterpret_cast<unsigned short*>(plane + (size_t)columns * blocks * 16)[tile_k * 8 + lane / 4] = block[0];
}
#endif

// tile-codegen:end expert.projection.direct.8 family
// tile-codegen:begin expert.projection.direct.9 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_gate_up_q4_0_planes8_q8_1_mma16x16_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_plane_projection<true>(dst, q8_input, gate_base, up_base, route_ids, in_dim, out_dim, top_k, gate_expert_stride, activation);
}
#endif

// tile-codegen:end expert.projection.direct.9 family
// tile-codegen:begin expert.projection.direct.10 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_down_q4_0_planes8_q8_1_mma16x16_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_plane_projection<false>(expert_output, q8_activated, down_base, nullptr, route_ids, in_dim, out_dim, top_k, down_expert_stride, 0);
}
#endif

// tile-codegen:end expert.projection.direct.10 family
// tile-codegen:begin expert.projection.direct.11 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// The pad16 grouping over 16,384 routes, each expert's run rounded up to
// four tiles: the slots past its last 16-route tile stay empty.
extern "C" __global__ void antfly_group_routes_u32_tile16384_pad64(const unsigned *ids, unsigned *order,
                                                                   unsigned count) {
    constexpr unsigned Tile = 16384;
    __shared__ unsigned offsets[128];
    unsigned tid = threadIdx.x, begin = blockIdx.x * Tile;
    const unsigned dst = blockIdx.x * (Tile + 128 * 63);
    const unsigned cap = ((min(Tile, count - begin) + 128u * 63u + 63u) / 64u) * 64u;
    for (unsigned j = tid; j < cap; j += blockDim.x)
        order[dst + j] = ~0u;
    if (tid < 128)
        offsets[tid] = 0;
    __syncthreads();
    for (unsigned j = tid; j < Tile && begin + j < count; j += blockDim.x)
        atomicAdd(offsets + ids[begin + j], 1u);
    __syncthreads();
    if (!tid) {
        unsigned sum = 0;
        for (unsigned i = 0; i < 128; i++) {
            unsigned c = offsets[i];
            offsets[i] = sum;
            sum += (c + 63u) & ~63u;
        }
    }
    __syncthreads();
    for (unsigned j = tid; j < Tile && begin + j < count; j += blockDim.x)
        order[dst + atomicAdd(offsets + ids[begin + j], 1u)] = ((begin + j) << 8) | ids[begin + j];
}

// tile-codegen:end expert.projection.direct.11 family
// tile-codegen:begin expert.projection.direct.12 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_gate_up_q4_0_q8_1_mma64x16_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_block_projection<true, 2, 4>(dst, q8_input, gate_base, up_base, route_ids, in_dim, out_dim, top_k, gate_expert_stride, up_expert_stride, activation);
}
#endif

// tile-codegen:end expert.projection.direct.12 family
// tile-codegen:begin expert.projection.direct.13 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_down_q4_0_q8_1_mma64x32_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_block_projection<false, 4, 4>(expert_output, q8_activated, down_base, nullptr, route_ids, in_dim, out_dim, top_k, down_expert_stride, 0, 0);
}
#endif

// tile-codegen:end expert.projection.direct.13 family
// tile-codegen:begin expert.projection.direct.14 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_gate_up_q4_0_q8_1_mma16x16_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_GATE_UP_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_block_projection<true, 2, 1>(dst, q8_input, gate_base, up_base, route_ids, in_dim, out_dim, top_k, gate_expert_stride, up_expert_stride, activation);
}
#endif

// tile-codegen:end expert.projection.direct.14 family
// tile-codegen:begin expert.projection.direct.15 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
extern "C" __global__ void antfly_routed_down_q4_0_q8_1_mma16x32_f32(ANTFLY_CUDA_GEMMA4_A4B_Q4_0_DOWN_ROWS_Q8_1_F32_PARAMS) {
    routed_q4_q8_block_projection<false, 4, 1>(expert_output, q8_activated, down_base, nullptr, route_ids, in_dim, out_dim, top_k, down_expert_stride, 0, 0);
}
#endif
// tile-codegen:end expert.projection.direct.15 family

// tile-codegen:begin expert.projection.direct.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_moe_combine_rows_f32(
    float* dst,
    const float* expert_output,
    const float* route_weights,
    unsigned int rows,
    unsigned int top_k,
    unsigned int dim
) {
    const size_t index = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    const size_t count = (size_t)rows * dim;
    if (index >= count) return;
    const unsigned int row = (unsigned int)(index / dim);
    const unsigned int col = (unsigned int)(index - (size_t)row * dim);
    float value = 0.0f;
    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        const size_t route = (size_t)row * top_k + slot;
        value = __fadd_rn(value, __fmul_rn(route_weights[route], expert_output[route * dim + col]));
    }
    dst[index] = value;
}

// tile-codegen:end expert.projection.direct.3 family

// tile-codegen:begin quant_cuda.q4_0_projections.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
template<unsigned int Warps>
__device__ __forceinline__ void antfly_e4b_ffn_pair_impl(float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int activation){
    const unsigned int cols = 4u;
    const unsigned int row_blocks = 80u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float gate_partial[4][Warps];
    __shared__ float up_partial[4][Warps];
    float gate_acc[4];
    float up_acc[4];
    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) {
        gate_acc[c] = 0.0f;
        up_acc[c] = 0.0f;
    }

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + block * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {

            unsigned int col = col_tile + c;
            const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
            const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
            gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
        }
    }

    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) {
        float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
        float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
        if (lane == 0u && warp < Warps) {
            gate_partial[c][warp] = gate_sum;
            up_partial[c][warp] = up_sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < cols; ++c) {
                float gate_y = 0.0f;
                float up_y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < Warps; ++w) {
                    gate_y += gate_partial[c][w];
                    up_y += up_partial[c][w];
                }
                dst[col_tile + c] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
        }
    }
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_f32_tile4_w8_e4b_ffn(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int activation
) {
    antfly_e4b_ffn_pair_impl<8u>(dst, q8_input, weight_gate, weight_up, activation);
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_f32_tile4_w5_e4b_ffn(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int activation
) {
    antfly_e4b_ffn_pair_impl<5u>(dst, q8_input, weight_gate, weight_up, activation);
}
// tile-codegen:end quant_cuda.q4_0_projections.2 family

// tile-codegen:begin projection.direct.23 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_small_ffn_pair_q8_1_f32(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int activation
) {
    const unsigned int cols = 1u;
    const unsigned int row_blocks = 80u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float gate_partial[cols][5];
    __shared__ float up_partial[cols][5];
    float gate_acc[cols];
    float up_acc[cols];
    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) {
        gate_acc[c] = 0.0f;
        up_acc[c] = 0.0f;
    }

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + block * 36u;
        unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
        float q8_d = antfly_half_to_float(q8_d_h);
        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
        unsigned int q8_base0 = iqs * 4u;
        unsigned int q8_base1 = q8_base0 + 4u;
        int q8_low0 = antfly_load_i8x4_aligned(q8_values + q8_base0);
        int q8_high0 = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
        int q8_low1 = antfly_load_i8x4_aligned(q8_values + q8_base1);
        int q8_high1 = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);

        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            unsigned int col = col_tile + c;
            const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
            const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
            gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
        }
    }

    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) {
        float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
        float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
        if (lane == 0u && warp < 5u) {
            gate_partial[c][warp] = gate_sum;
            up_partial[c][warp] = up_sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < cols; ++c) {
            float gate_y = 0.0f;
            float up_y = 0.0f;
            #pragma unroll
            for (unsigned int w = 0; w < 5u; ++w) {
                gate_y += gate_partial[c][w];
                up_y += up_partial[c][w];
            }
            dst[col_tile + c] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
        }
    }
}

// tile-codegen:end projection.direct.23 family

// tile-codegen:begin projection.direct.24 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_small_ffn_down_q8_1_f32(
    float* dst,
    const unsigned char* q8_input,
    const unsigned char* weight
) {
    const unsigned int cols = 1u;
    const unsigned int row_blocks = 320u;
    unsigned int col_tile = blockIdx.x * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    __shared__ float warp_partial[cols][8];
    float acc[cols];
    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) acc[c] = 0.0f;

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + block * 36u;
        unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
        float q8_d = antfly_half_to_float(q8_d_h);
        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
        unsigned int q8_base0 = iqs * 4u;
        unsigned int q8_base1 = q8_base0 + 4u;
        int q8_low0 = antfly_load_i8x4_aligned(q8_values + q8_base0);
        int q8_high0 = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
        int q8_low1 = antfly_load_i8x4_aligned(q8_values + q8_base1);
        int q8_high1 = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);

        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            unsigned int col = col_tile + c;
            const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
            acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
        }
    }

    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) {
        float sum = antfly_device_warp_reduce_sum(acc[c]);
        if (lane == 0u && warp < 8u) warp_partial[c][warp] = sum;
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < cols; ++c) {
            float y = 0.0f;
            #pragma unroll
            for (unsigned int w = 0; w < 8u; ++w) y += warp_partial[c][w];
            dst[col_tile + c] = y;
        }
    }
}

__device__ __forceinline__ float antfly_gemma4_small_ple_partial(const unsigned char* q8, const unsigned char* w, unsigned block, unsigned half_lane) {
 unsigned iqs=(half_lane&1u)*2u; const unsigned char* b=q8+block*36u;
 float d=antfly_half_to_float((unsigned short)b[0]|((unsigned short)b[1]<<8));
 const signed char* v=(const signed char*)(b+4); unsigned base=iqs*4u;
 return antfly_q4_0_q8_1_partial_mmvq2(w+block*18u,d,iqs,antfly_load_i8x4_aligned(v+base),antfly_load_i8x4_aligned(v+base+16),antfly_load_i8x4_aligned(v+base+4),antfly_load_i8x4_aligned(v+base+20));
}

// tile-codegen:end projection.direct.24 family

// tile-codegen:begin projection.direct.25 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_small_ple_gate_q8_1_f32(float* dst,const unsigned char* x,const unsigned char* w,unsigned rows,unsigned in_dim,unsigned out_dim) {
 unsigned tid=threadIdx.x,lane=tid&31u,warp=tid>>5,col=blockIdx.x;
 float a=0.f; if(tid<160u)a+=antfly_gemma4_small_ple_partial(x,w+col*80u*18u,tid>>1,tid);
 a=antfly_device_warp_reduce_sum(a);__shared__ float partial[8];if(lane==0)partial[warp]=a;__syncthreads();
 if(tid==0){float y=0.f;
 #pragma unroll
 for(unsigned i=0;i<8;i++)y+=partial[i];dst[col]=y;}
}

// tile-codegen:end projection.direct.25 family

// tile-codegen:begin projection.direct.26 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gemma4_small_ple_projection_q8_1_f32(float* dst,const unsigned char* x,const unsigned char* w,unsigned rows,unsigned in_dim,unsigned out_dim) {
 unsigned tid=threadIdx.x,half_lane=tid&15u,col=blockIdx.x*8u+(tid>>4);
 float a=__fadd_rn(0.f,antfly_gemma4_small_ple_partial(x,w+col*8u*18u,half_lane>>1,half_lane));
 a=__fadd_rn(a,0.f);
 a+=__shfl_down_sync(0xffffffffu,a,8,16);a+=__shfl_down_sync(0xffffffffu,a,4,16);a+=__shfl_down_sync(0xffffffffu,a,2,16);a+=__shfl_down_sync(0xffffffffu,a,1,16);
 if(half_lane==0){a=__fadd_rn(0.f,a);a=__fadd_rn(a,0.f);a=__fadd_rn(a,0.f);a=__fadd_rn(a,0.f);dst[col]=a;}
}
// tile-codegen:end projection.direct.26 family

// tile-codegen:begin projection.direct.27 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_short_row_matmul_f32(ANTFLY_CUDA_SHORT_ROW_MATMUL_PARAMS) {
    // For few-row projections, distribute the reduction over eight warps.
    // Each warp reads contiguous RHS columns in the row-major weight.
    __shared__ float partial[8][32];
    const unsigned int lane = threadIdx.x % 32u;
    const unsigned int warp = threadIdx.x / 32u;
    const unsigned int tiles = (n - 1u) / 32u + 1u;
    const unsigned int row_batch = blockIdx.x / tiles;
    const unsigned int batch = row_batch / m;
    const unsigned int col = (blockIdx.x % tiles) * 32u + lane;

    float sum = 0.0f;
    if (col < n) {
        for (unsigned int inner = warp; inner < k; inner += 8u) {
            sum += lhs[(size_t)row_batch * k + inner] *
                rhs[((size_t)batch * k + inner) * n + col];
        }
    }
    partial[warp][lane] = sum;
    __syncthreads();
    if (warp == 0u && col < n) {
        for (unsigned int other = 1; other < 8u; ++other) sum += partial[other][lane];
        output[(size_t)row_batch * n + col] = epilogue != 0u ? antfly_decoder_activation_precise_f32(sum, epilogue) : sum;
    }
}

// tile-codegen:end projection.direct.27 family

// tile-codegen:begin projection.direct.28 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_tiled_row_matmul_f32(ANTFLY_CUDA_SHORT_ROW_MATMUL_PARAMS) {
    __shared__ float lhs_tile[8][32];
    __shared__ float rhs_tile[32][32];
    const unsigned int lane = threadIdx.x % 32u;
    const unsigned int warp = threadIdx.x / 32u;
    const unsigned int col = blockIdx.x * 32u + lane;
    const unsigned int row = blockIdx.y * 8u + warp;
    float sum = 0.0f;
    for (unsigned int start = 0; start < k; start += 32u) {
        const unsigned int lhs_col = start + lane;
        lhs_tile[warp][lane] = row < m && lhs_col < k ? lhs[(size_t)row * k + lhs_col] : 0.0f;
        for (unsigned int inner = warp; inner < 32u; inner += 8u) {
            const unsigned int rhs_row = start + inner;
            rhs_tile[inner][lane] = col < n && rhs_row < k ? rhs[(size_t)rhs_row * n + col] : 0.0f;
        }
        __syncthreads();
        const unsigned int active = min(32u, k - start);
        for (unsigned int inner = 0; inner < active; ++inner)
            sum += lhs_tile[warp][inner] * rhs_tile[inner][lane];
        __syncthreads();
    }
    if (row < m && col < n) output[(size_t)row * n + col] = epilogue != 0u ? antfly_decoder_activation_precise_f32(sum, epilogue) : sum;
}

// tile-codegen:end projection.direct.28 family

// tile-codegen:begin projection.direct.29 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_wide_tiled_row_matmul_f32(ANTFLY_CUDA_SHORT_ROW_MATMUL_PARAMS) {
    __shared__ float lhs_tile[32][32];
    __shared__ float rhs_tile[32][64];
    const unsigned int lid = threadIdx.x;
    const unsigned int lane = lid % 32u;
    const unsigned int warp = lid / 32u;
    const unsigned int col = blockIdx.x * 64u + lane;
    const unsigned int first_row = blockIdx.y * 32u + warp * 4u;
    float sum[4][2] = {};
    for (unsigned int start = 0; start < k; start += 32u) {
        for (unsigned int i = lid; i < 1024u; i += 256u) {
            const unsigned int row = blockIdx.y * 32u + i / 32u;
            const unsigned int inner = start + i % 32u;
            lhs_tile[i / 32u][i % 32u] = row < m && inner < k ? lhs[(size_t)row * k + inner] : 0.0f;
        }
        for (unsigned int i = lid; i < 2048u; i += 256u) {
            const unsigned int rhs_col = blockIdx.x * 64u + i % 64u;
            const unsigned int inner = start + i / 64u;
            rhs_tile[i / 64u][i % 64u] = rhs_col < n && inner < k ? rhs[(size_t)inner * n + rhs_col] : 0.0f;
        }
        __syncthreads();
        #pragma unroll 4
        for (unsigned int inner = 0; inner < min(32u, k - start); ++inner) {
            const float r0 = rhs_tile[inner][lane];
            const float r1 = rhs_tile[inner][lane + 32u];
            #pragma unroll
            for (unsigned int rr = 0; rr < 4u; ++rr) {
                const float a = lhs_tile[warp * 4u + rr][inner];
                sum[rr][0] += a * r0;
                sum[rr][1] += a * r1;
            }
        }
        __syncthreads();
    }
    #pragma unroll
    for (unsigned int rr = 0; rr < 4u; ++rr) {
        const unsigned int row = first_row + rr;
        if (row < m && col < n)
            output[(size_t)row * n + col] = epilogue != 0u ? antfly_decoder_activation_precise_f32(sum[rr][0], epilogue) : sum[rr][0];
        if (row < m && col + 32u < n)
            output[(size_t)row * n + col + 32u] = epilogue != 0u ? antfly_decoder_activation_precise_f32(sum[rr][1], epilogue) : sum[rr][1];
    }
}
// tile-codegen:end projection.direct.29 family

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn(
    unsigned char* dst_q8,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int activation
) {
// quant-kernel-codegen:begin cuda e4b ffn single (do not edit; run: zig build quant-kernel-codegen -- --write)
const unsigned int group_cols = 4u;
const unsigned int groups_per_wave = 4u;
const unsigned int waves = 2u;
const unsigned int row_blocks = 80u;
const unsigned int q8_block_cols = 32u;
const unsigned int out_row_blocks = 320u;
unsigned int global_q8_out_block = blockIdx.x;
unsigned int row = global_q8_out_block / out_row_blocks;
unsigned int q8_out_block = global_q8_out_block - row * out_row_blocks;
unsigned int col_block = q8_out_block * q8_block_cols;
unsigned int tid = threadIdx.x;
unsigned int lane = tid & 31u;
unsigned int warp = tid >> 5;
unsigned int group = warp / 5u;
unsigned int group_warp = warp - group * 5u;
__shared__ float gate_partial[4][4][5];
__shared__ float up_partial[4][4][5];
__shared__ float activated[32];
#pragma unroll
for (unsigned int wave = 0u; wave < waves; ++wave) {
if (group < groups_per_wave) {
unsigned int local_tid = group_warp * 32u + lane;
unsigned int col_tile = col_block + (wave * groups_per_wave + group) * group_cols;
float gate_acc[4];
float up_acc[4];
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
gate_acc[c] = 0.0f;
up_acc[c] = 0.0f;
}
unsigned int iqs = (local_tid & 1u) * 2u;
for (unsigned int block = local_tid >> 1u; block < row_blocks; block += 80u) {
const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
float q8_d = antfly_half_to_float(q8_d_h);
const signed char* q8_values = (const signed char*)(q8_bp + 4u);
unsigned int q8_base0 = iqs * 4u;
unsigned int q8_base1 = q8_base0 + 4u;
int q8_low0 = antfly_load_i8x4_aligned(q8_values + q8_base0);
int q8_high0 = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
int q8_low1 = antfly_load_i8x4_aligned(q8_values + q8_base1);
int q8_high1 = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
unsigned int col = col_tile + c;
const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
}
}
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
if (lane == 0u) {
gate_partial[group][c][group_warp] = gate_sum;
up_partial[group][c][group_warp] = up_sum;
}
}
}
__syncthreads();
if (tid < 16u) {
unsigned int out_group = tid >> 2u;
unsigned int c = tid & 3u;
float gate_y = 0.0f;
float up_y = 0.0f;
#pragma unroll
for (unsigned int w = 0u; w < 5u; ++w) {
gate_y += gate_partial[out_group][c][w];
up_y += up_partial[out_group][c][w];
}
activated[wave * 16u + out_group * group_cols + c] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
}
__syncthreads();
}
if (warp == 0u) {
float x = activated[lane];
antfly_q8_1_store_block(dst_q8 + global_q8_out_block * 36u, lane, x);
}
// quant-kernel-codegen:end cuda e4b ffn single
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn_rows2(
    unsigned char* dst_q8,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int activation
) {
// quant-kernel-codegen:begin cuda e4b ffn pair (do not edit; run: zig build quant-kernel-codegen -- --write)
const unsigned int group_cols = 4u;
const unsigned int groups_per_wave = 4u;
const unsigned int waves = 2u;
const unsigned int rows_per_block = 2u;
const unsigned int row_blocks = 80u;
const unsigned int q8_block_cols = 32u;
const unsigned int out_row_blocks = 320u;
unsigned int global_pair_block = blockIdx.x;
unsigned int row_pair = global_pair_block / out_row_blocks;
unsigned int row0 = row_pair * rows_per_block;
if (row0 >= rows) return;
unsigned int row1 = row0 + 1u;
bool has_row1 = row1 < rows;
unsigned int q8_out_block = global_pair_block - row_pair * out_row_blocks;
unsigned int col_block = q8_out_block * q8_block_cols;
unsigned int tid = threadIdx.x;
unsigned int lane = tid & 31u;
unsigned int warp = tid >> 5;
unsigned int group = warp / 5u;
unsigned int group_warp = warp - group * 5u;
__shared__ float gate_partial[2][4][4][5];
__shared__ float up_partial[2][4][4][5];
__shared__ float activated[2][32];
#pragma unroll
for (unsigned int wave = 0u; wave < waves; ++wave) {
if (group < groups_per_wave) {
unsigned int local_tid = group_warp * 32u + lane;
unsigned int col_tile = col_block + (wave * groups_per_wave + group) * group_cols;
float gate_acc0[4];
float up_acc0[4];
float gate_acc1[4];
float up_acc1[4];
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
gate_acc0[c] = 0.0f;
up_acc0[c] = 0.0f;
gate_acc1[c] = 0.0f;
up_acc1[c] = 0.0f;
}
unsigned int iqs = (local_tid & 1u) * 2u;
for (unsigned int block = local_tid >> 1u; block < row_blocks; block += 80u) {
const unsigned char* q8_bp0 = q8_input + (row0 * row_blocks + block) * 36u;
unsigned short q8_d0_h = (unsigned short)q8_bp0[0] | ((unsigned short)q8_bp0[1] << 8);
float q8_d0 = antfly_half_to_float(q8_d0_h);
const signed char* q8_values0 = (const signed char*)(q8_bp0 + 4u);
unsigned int q8_base0 = iqs * 4u;
unsigned int q8_base1 = q8_base0 + 4u;
int q8_low0_0 = antfly_load_i8x4_aligned(q8_values0 + q8_base0);
int q8_high0_0 = antfly_load_i8x4_aligned(q8_values0 + q8_base0 + 16u);
int q8_low1_0 = antfly_load_i8x4_aligned(q8_values0 + q8_base1);
int q8_high1_0 = antfly_load_i8x4_aligned(q8_values0 + q8_base1 + 16u);
float q8_d1 = 0.0f;
int q8_low0_1 = 0;
int q8_high0_1 = 0;
int q8_low1_1 = 0;
int q8_high1_1 = 0;
if (has_row1) {
const unsigned char* q8_bp1 = q8_input + (row1 * row_blocks + block) * 36u;
unsigned short q8_d1_h = (unsigned short)q8_bp1[0] | ((unsigned short)q8_bp1[1] << 8);
q8_d1 = antfly_half_to_float(q8_d1_h);
const signed char* q8_values1 = (const signed char*)(q8_bp1 + 4u);
q8_low0_1 = antfly_load_i8x4_aligned(q8_values1 + q8_base0);
q8_high0_1 = antfly_load_i8x4_aligned(q8_values1 + q8_base0 + 16u);
q8_low1_1 = antfly_load_i8x4_aligned(q8_values1 + q8_base1);
q8_high1_1 = antfly_load_i8x4_aligned(q8_values1 + q8_base1 + 16u);
}
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
unsigned int col = col_tile + c;
const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
gate_acc0[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d0, iqs, q8_low0_0, q8_high0_0, q8_low1_0, q8_high1_0);
up_acc0[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d0, iqs, q8_low0_0, q8_high0_0, q8_low1_0, q8_high1_0);
if (has_row1) {
gate_acc1[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d1, iqs, q8_low0_1, q8_high0_1, q8_low1_1, q8_high1_1);
up_acc1[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d1, iqs, q8_low0_1, q8_high0_1, q8_low1_1, q8_high1_1);
}
}
}
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
float gate_sum0 = antfly_device_warp_reduce_sum(gate_acc0[c]);
float up_sum0 = antfly_device_warp_reduce_sum(up_acc0[c]);
float gate_sum1 = antfly_device_warp_reduce_sum(gate_acc1[c]);
float up_sum1 = antfly_device_warp_reduce_sum(up_acc1[c]);
if (lane == 0u) {
gate_partial[0][group][c][group_warp] = gate_sum0;
up_partial[0][group][c][group_warp] = up_sum0;
gate_partial[1][group][c][group_warp] = gate_sum1;
up_partial[1][group][c][group_warp] = up_sum1;
}
}
}
__syncthreads();
if (tid < 32u) {
unsigned int out_row = tid >> 4u;
unsigned int local = tid & 15u;
if (out_row == 0u || has_row1) {
unsigned int out_group = local >> 2u;
unsigned int c = local & 3u;
float gate_y = 0.0f;
float up_y = 0.0f;
#pragma unroll
for (unsigned int w = 0u; w < 5u; ++w) {
gate_y += gate_partial[out_row][out_group][c][w];
up_y += up_partial[out_row][out_group][c][w];
}
activated[out_row][wave * 16u + out_group * group_cols + c] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
}
}
__syncthreads();
}
if (warp < rows_per_block && (warp == 0u || has_row1)) {
unsigned int row = row0 + warp;
float x = activated[warp][lane];
antfly_q8_1_store_block(dst_q8 + (row * out_row_blocks + q8_out_block) * 36u, lane, x);
}
// quant-kernel-codegen:end cuda e4b ffn pair
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn_rows4(
    unsigned char* dst_q8,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int activation
) {
// quant-kernel-codegen:begin cuda e4b ffn columns_first (do not edit; run: zig build quant-kernel-codegen -- --write)
const unsigned int group_cols = 4u;
const unsigned int groups_per_wave = 4u;
const unsigned int waves = 2u;
const unsigned int rows_per_block = 4u;
const unsigned int row_blocks = 80u;
const unsigned int q8_block_cols = 32u;
const unsigned int out_row_blocks = 320u;
unsigned int global_group_block = blockIdx.x;
unsigned int row_group = global_group_block / out_row_blocks;
unsigned int row_base = row_group * rows_per_block;
if (row_base >= rows) return;
unsigned int q8_out_block = global_group_block - row_group * out_row_blocks;
unsigned int col_block = q8_out_block * q8_block_cols;
unsigned int tid = threadIdx.x;
unsigned int lane = tid & 31u;
unsigned int warp = tid >> 5;
unsigned int group = warp / 5u;
unsigned int group_warp = warp - group * 5u;
__shared__ float gate_partial[4][4][4][5];
__shared__ float up_partial[4][4][4][5];
__shared__ float activated[4][32];
#pragma unroll
for (unsigned int wave = 0u; wave < waves; ++wave) {
if (group < groups_per_wave) {
unsigned int local_tid = group_warp * 32u + lane;
unsigned int col_tile = col_block + (wave * groups_per_wave + group) * group_cols;
float gate_acc[4][4];
float up_acc[4][4];
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
gate_acc[r][c] = 0.0f;
up_acc[r][c] = 0.0f;
}
}
unsigned int iqs = (local_tid & 1u) * 2u;
for (unsigned int block = local_tid >> 1u; block < row_blocks; block += 80u) {
float q8_d[4];
int q8_low0[4];
int q8_high0[4];
int q8_low1[4];
int q8_high1[4];
unsigned int q8_base0 = iqs * 4u;
unsigned int q8_base1 = q8_base0 + 4u;
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
unsigned int row = row_base + r;
if (row < rows) {
const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
q8_d[r] = antfly_half_to_float(q8_d_h);
const signed char* q8_values = (const signed char*)(q8_bp + 4u);
q8_low0[r] = antfly_load_i8x4_aligned(q8_values + q8_base0);
q8_high0[r] = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
q8_low1[r] = antfly_load_i8x4_aligned(q8_values + q8_base1);
q8_high1[r] = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);
} else {
q8_d[r] = 0.0f;
q8_low0[r] = 0;
q8_high0[r] = 0;
q8_low1[r] = 0;
q8_high1[r] = 0;
}
}
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
unsigned int col = col_tile + c;
const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
if (row_base + r < rows) {
gate_acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d[r], iqs, q8_low0[r], q8_high0[r], q8_low1[r], q8_high1[r]);
up_acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d[r], iqs, q8_low0[r], q8_high0[r], q8_low1[r], q8_high1[r]);
}
}
}
}
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
float gate_sum = antfly_device_warp_reduce_sum(gate_acc[r][c]);
float up_sum = antfly_device_warp_reduce_sum(up_acc[r][c]);
if (lane == 0u) {
gate_partial[r][group][c][group_warp] = gate_sum;
up_partial[r][group][c][group_warp] = up_sum;
}
}
}
}
__syncthreads();
if (tid < 64u) {
unsigned int out_row = tid >> 4u;
unsigned int local = tid & 15u;
if (row_base + out_row < rows) {
unsigned int out_group = local >> 2u;
unsigned int c = local & 3u;
float gate_y = 0.0f;
float up_y = 0.0f;
#pragma unroll
for (unsigned int w = 0u; w < 5u; ++w) {
gate_y += gate_partial[out_row][out_group][c][w];
up_y += up_partial[out_row][out_group][c][w];
}
activated[out_row][wave * 16u + out_group * group_cols + c] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
}
}
__syncthreads();
}
if (warp < rows_per_block && row_base + warp < rows) {
unsigned int row = row_base + warp;
float x = activated[warp][lane];
antfly_store_q8_1_zero_sum_warp(dst_q8, row, out_row_blocks, q8_out_block, lane, x);
}
// quant-kernel-codegen:end cuda e4b ffn columns_first
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn_rows8_c2(
    unsigned char* dst_q8,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int activation
) {
// quant-kernel-codegen:begin cuda e4b ffn rows_first (do not edit; run: zig build quant-kernel-codegen -- --write)
const unsigned int group_cols = 2u;
const unsigned int groups_per_wave = 4u;
const unsigned int waves = 4u;
const unsigned int rows_per_block = 8u;
const unsigned int row_blocks = 80u;
const unsigned int q8_block_cols = 32u;
const unsigned int out_row_blocks = 320u;
unsigned int global_group_block = blockIdx.x;
unsigned int row_group = global_group_block / out_row_blocks;
unsigned int row_base = row_group * rows_per_block;
if (row_base >= rows) return;
unsigned int q8_out_block = global_group_block - row_group * out_row_blocks;
unsigned int col_block = q8_out_block * q8_block_cols;
unsigned int tid = threadIdx.x;
unsigned int lane = tid & 31u;
unsigned int warp = tid >> 5;
unsigned int group = warp / 5u;
unsigned int group_warp = warp - group * 5u;
__shared__ float gate_partial[8][4][2][5];
__shared__ float up_partial[8][4][2][5];
__shared__ float activated[8][32];
#pragma unroll
for (unsigned int wave = 0u; wave < waves; ++wave) {
if (group < groups_per_wave) {
unsigned int local_tid = group_warp * 32u + lane;
unsigned int col_tile = col_block + (wave * groups_per_wave + group) * group_cols;
float gate_acc[8][2];
float up_acc[8][2];
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
gate_acc[r][c] = 0.0f;
up_acc[r][c] = 0.0f;
}
}
unsigned int iqs = (local_tid & 1u) * 2u;
unsigned int q8_base0 = iqs * 4u;
unsigned int q8_base1 = q8_base0 + 4u;
for (unsigned int block = local_tid >> 1u; block < row_blocks; block += 80u) {
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
unsigned int row = row_base + r;
if (row < rows) {
const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
float q8_d = antfly_half_to_float(q8_d_h);
const signed char* q8_values = (const signed char*)(q8_bp + 4u);
int q8_low0 = antfly_load_i8x4_aligned(q8_values + q8_base0);
int q8_high0 = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
int q8_low1 = antfly_load_i8x4_aligned(q8_values + q8_base1);
int q8_high1 = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
unsigned int col = col_tile + c;
const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
gate_acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
up_acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
}
}
}
}
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
#pragma unroll
for (unsigned int c = 0u; c < group_cols; ++c) {
float gate_sum = antfly_device_warp_reduce_sum(gate_acc[r][c]);
float up_sum = antfly_device_warp_reduce_sum(up_acc[r][c]);
if (lane == 0u) {
gate_partial[r][group][c][group_warp] = gate_sum;
up_partial[r][group][c][group_warp] = up_sum;
}
}
}
}
__syncthreads();
if (tid < 64u) {
unsigned int out_row = tid >> 3u;
unsigned int local = tid & 7u;
if (row_base + out_row < rows) {
unsigned int out_group = local >> 1u;
unsigned int c = local & 1u;
float gate_y = 0.0f;
float up_y = 0.0f;
#pragma unroll
for (unsigned int w = 0u; w < 5u; ++w) {
gate_y += gate_partial[out_row][out_group][c][w];
up_y += up_partial[out_row][out_group][c][w];
}
activated[out_row][wave * 8u + out_group * group_cols + c] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
}
}
__syncthreads();
}
if (warp < rows_per_block && row_base + warp < rows) {
unsigned int row = row_base + warp;
float x = activated[warp][lane];
antfly_store_q8_1_zero_sum_warp(dst_q8, row, out_row_blocks, q8_out_block, lane, x);
}
// quant-kernel-codegen:end cuda e4b ffn rows_first
}

extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn_rows16_c1(
    unsigned char* dst_q8,
    const unsigned char* q8_input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int activation
) {
// quant-kernel-codegen:begin cuda e4b ffn packed_weights_first (do not edit; run: zig build quant-kernel-codegen -- --write)
const unsigned int groups_per_wave = 4u;
const unsigned int warps_per_group = 4u;
const unsigned int waves = 8u;
const unsigned int rows_per_block = 16u;
const unsigned int row_blocks = 80u;
const unsigned int q8_block_cols = 32u;
const unsigned int out_row_blocks = 320u;
unsigned int global_group_block = blockIdx.x;
unsigned int row_group = global_group_block / out_row_blocks;
unsigned int row_base = row_group * rows_per_block;
if (row_base >= rows) return;
unsigned int q8_out_block = global_group_block - row_group * out_row_blocks;
unsigned int col_block = q8_out_block * q8_block_cols;
unsigned int tid = threadIdx.x;
unsigned int lane = tid & 31u;
unsigned int warp = tid >> 5;
unsigned int group = warp / warps_per_group;
unsigned int group_warp = warp - group * warps_per_group;
__shared__ float gate_partial[16][4][4];
__shared__ float up_partial[16][4][4];
__shared__ float activated[16][32];
#pragma unroll
for (unsigned int wave = 0u; wave < waves; ++wave) {
if (group < groups_per_wave) {
unsigned int local_tid = group_warp * 32u + lane;
unsigned int col = col_block + wave * groups_per_wave + group;
float gate_acc[16];
float up_acc[16];
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
gate_acc[r] = 0.0f;
up_acc[r] = 0.0f;
}
unsigned int iqs = (local_tid & 1u) * 2u;
unsigned int q8_base0 = iqs * 4u;
unsigned int q8_base1 = q8_base0 + 4u;
for (unsigned int block = local_tid >> 1u; block < row_blocks; block += 64u) {
const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
unsigned short gate_d_h = (unsigned short)gate_bp[0] | ((unsigned short)gate_bp[1] << 8);
unsigned short up_d_h = (unsigned short)up_bp[0] | ((unsigned short)up_bp[1] << 8);
float gate_d = antfly_half_to_float(gate_d_h);
float up_d = antfly_half_to_float(up_d_h);
antfly_q4_0_centered_i8x4_pair gate_packed0 = antfly_pack_q4_0_low_high_centered_i8x4(gate_bp, q8_base0);
antfly_q4_0_centered_i8x4_pair gate_packed1 = antfly_pack_q4_0_low_high_centered_i8x4(gate_bp, q8_base1);
antfly_q4_0_centered_i8x4_pair up_packed0 = antfly_pack_q4_0_low_high_centered_i8x4(up_bp, q8_base0);
antfly_q4_0_centered_i8x4_pair up_packed1 = antfly_pack_q4_0_low_high_centered_i8x4(up_bp, q8_base1);
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
unsigned int row = row_base + r;
if (row < rows) {
const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
float q8_d = antfly_half_to_float(q8_d_h);
const signed char* q8_values = (const signed char*)(q8_bp + 4u);
int q8_low0 = antfly_load_i8x4_aligned(q8_values + q8_base0);
int q8_high0 = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
int q8_low1 = antfly_load_i8x4_aligned(q8_values + q8_base1);
int q8_high1 = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);
int gate_sumi = __dp4a(gate_packed0.low, q8_low0, 0);
gate_sumi = __dp4a(gate_packed0.high, q8_high0, gate_sumi);
gate_sumi = __dp4a(gate_packed1.low, q8_low1, gate_sumi);
gate_sumi = __dp4a(gate_packed1.high, q8_high1, gate_sumi);
int up_sumi = __dp4a(up_packed0.low, q8_low0, 0);
up_sumi = __dp4a(up_packed0.high, q8_high0, up_sumi);
up_sumi = __dp4a(up_packed1.low, q8_low1, up_sumi);
up_sumi = __dp4a(up_packed1.high, q8_high1, up_sumi);
gate_acc[r] += gate_d * q8_d * (float)gate_sumi;
up_acc[r] += up_d * q8_d * (float)up_sumi;
}
}
}
#pragma unroll
for (unsigned int r = 0u; r < rows_per_block; ++r) {
float gate_sum = antfly_device_warp_reduce_sum(gate_acc[r]);
float up_sum = antfly_device_warp_reduce_sum(up_acc[r]);
if (lane == 0u) {
gate_partial[r][group][group_warp] = gate_sum;
up_partial[r][group][group_warp] = up_sum;
}
}
}
__syncthreads();
if (tid < 64u) {
unsigned int out_row = tid >> 2u;
unsigned int out_group = tid & 3u;
if (row_base + out_row < rows) {
float gate_y = 0.0f;
float up_y = 0.0f;
#pragma unroll
for (unsigned int w = 0u; w < warps_per_group; ++w) {
gate_y += gate_partial[out_row][out_group][w];
up_y += up_partial[out_row][out_group][w];
}
activated[out_row][wave * 4u + out_group] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
}
}
__syncthreads();
}
if (warp < rows_per_block && row_base + warp < rows) {
unsigned int row = row_base + warp;
float x = activated[warp][lane];
antfly_q8_1_store_block(dst_q8 + (row * out_row_blocks + q8_out_block) * 36u, lane, x);
}
// quant-kernel-codegen:end cuda e4b ffn packed_weights_first
}

// tile-codegen:begin projection.direct.12 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_pair_activation_q8_1_f32_tile8(ANTFLY_CUDA_Q8_INPUT_PAIR_ACTIVATION_PARAMS) {
    const unsigned int cols = 8u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles;
    if (row >= rows) return;
    unsigned int col_tile = (global - row * tiles) * cols;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float gate_partial[8][4];
    __shared__ float up_partial[8][4];
    float gate_acc[8];
    float up_acc[8];
    #pragma unroll
    for (unsigned int c = 0; c < 8u; ++c) {
        gate_acc[c] = 0.0f;
        up_acc[c] = 0.0f;
    }

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        #pragma unroll
        for (unsigned int c = 0u; c < 8u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
                const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
                gate_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(gate_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                up_acc[c] += antfly_q4_0_q8_1_partial_mmvq2(up_bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        }
    }

    #pragma unroll
    for (unsigned int c = 0; c < 8u; ++c) {
        float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
        float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
        if (lane == 0u && warp < 4u) {
            gate_partial[c][warp] = gate_sum;
            up_partial[c][warp] = up_sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0; c < 8u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                float gate_y = 0.0f;
                float up_y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0; w < 4u; ++w) {
                    gate_y += gate_partial[c][w];
                    up_y += up_partial[c][w];
                }
                dst[row * out_dim + col] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
            }
        }
    }
}
// tile-codegen:end projection.direct.12 family

// tile-codegen:begin quant_cuda.q4_0_projections.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_pair_nobias_f32_tile8(ANTFLY_CUDA_QUANT_PAIR_PARAMS) {
    const unsigned int cols = 8u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile_local = global - row * tiles_per_row;
    unsigned int projection = tile_local / tiles;
    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    float* dst = projection == 0u ? dst_a : dst_b;
    antfly_q4_0_tile_cols_at<8u, 8u>(dst, input, weight, rows, in_dim, out_dim, row, col_tile);
}
// tile-codegen:end quant_cuda.q4_0_projections.3 family

// tile-codegen:begin quant_cuda.cols4_tree.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_k_pair_nobias_f32_tile4(ANTFLY_CUDA_QUANT_PAIR_PARAMS) {
    const unsigned int cols = 4u;
    unsigned int tiles = (out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile_local = global - row * tiles_per_row;
    unsigned int projection = tile_local / tiles;
    unsigned int col_tile = (tile_local - projection * tiles) * cols;
    const unsigned char* weight = projection == 0u ? weight_a : weight_b;
    float* dst = projection == 0u ? dst_a : dst_b;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 256u;
    __shared__ float partial[4][256];
    float acc[4];
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) acc[c] = 0.0f;

    if (tid < 256u) {
        for (unsigned int block = 0; block < row_blocks; ++block) {
            float x = input[row * in_dim + block * 256u + tid];
            #pragma unroll
            for (unsigned int c = 0; c < 4u; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
                    acc[c] += x * antfly_q4k_value(bp, tid);
                }
            }
        }
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) partial[c][tid] = acc[c];
    }
#include "../kernels/quant_tile4_publish.cuh"
}

extern "C" __global__ void antfly_linear_q8_0_argmax_stage1_tile4(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    const unsigned int cols = 4u;
    unsigned int tile = blockIdx.x;
    unsigned int col_tile = tile * cols;
    unsigned int tid = threadIdx.x;
    unsigned int row = rows == 0u ? 0u : rows - 1u;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float partial[4][256];
    float acc[4];
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) acc[c] = 0.0f;

    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        float x = input[row * in_dim + i];
        unsigned int block = i / 32u;
        unsigned int lane = i - block * 32u;
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 34u;
                acc[c] += x * antfly_q8_0_value(bp, lane);
            }
        }
    }
#include "../kernels/quant_argmax_publish.cuh"
}

extern "C" __global__ void antfly_linear_q4_k_argmax_stage1_tile4(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    const unsigned int cols = 4u;
    unsigned int tile = blockIdx.x;
    unsigned int col_tile = tile * cols;
    unsigned int tid = threadIdx.x;
    unsigned int row = rows == 0u ? 0u : rows - 1u;
    unsigned int row_blocks = in_dim / 256u;
    __shared__ float partial[4][256];
    float acc[4];
    #pragma unroll
    for (unsigned int c = 0; c < 4u; ++c) acc[c] = 0.0f;

    for (unsigned int block = 0; block < row_blocks; ++block) {
        float x = input[row * in_dim + block * 256u + tid];
        #pragma unroll
        for (unsigned int c = 0; c < 4u; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
                acc[c] += x * antfly_q4k_value(bp, tid);
            }
        }
    }
#include "../kernels/quant_argmax_publish.cuh"
}
// tile-codegen:end quant_cuda.cols4_tree.1 family

template<bool Q8, unsigned int Columns>
__device__ __forceinline__ void antfly_scalar_projection_argmax_impl(    float* partial_values,      unsigned int* partial_indices,      const float* input,      const unsigned char* weight,      const int* suppress_token_ids,      unsigned int rows,      unsigned int in_dim,      unsigned int out_dim,      unsigned int suppress_count){
    const unsigned int cols = Columns;
    unsigned int col_tiles = (out_dim + cols - 1u) / cols;
    unsigned int global_tile = blockIdx.x;
    unsigned int row = col_tiles == 0u ? 0u : global_tile / col_tiles;
    unsigned int tile = col_tiles == 0u ? 0u : global_tile - row * col_tiles;
    unsigned int col_tile = tile * cols;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float partial[Columns][256];
    float acc[Columns];
    #pragma unroll
    for (unsigned int c = 0; c < Columns; ++c) acc[c] = 0.0f;

    if (row < rows) {
        for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
            float x = input[row * in_dim + i];
            unsigned int block = i / 32u;
            unsigned int lane = i - block * 32u;
            #pragma unroll
            for (unsigned int c = 0; c < Columns; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * (Q8 ? 34u : 18u);
                    acc[c] += x * (Q8 ? antfly_q8_0_value(bp, lane) : antfly_q4_0_value_nibble(bp, 2u + (lane & 15u), lane >> 4u));
                }
            }
        }
    }
#define ANTFLY_QUANT_ARGMAX_COLUMNS Columns
#define ANTFLY_QUANT_ARGMAX_INVALID_COLUMN row >= rows || col >= out_dim
#define ANTFLY_QUANT_ARGMAX_SLOT global_tile
#include "../kernels/quant_argmax_publish.cuh"
}

// tile-codegen:begin quant_cuda.cols4_tree.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q8_0_argmax_rows_stage1_tile4(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    antfly_scalar_projection_argmax_impl<true, 4u>(partial_values, partial_indices, input, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
}
// tile-codegen:end quant_cuda.cols4_tree.2 family

// tile-codegen:begin quant_cuda.q4_0_projections.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_argmax_rows_stage1_tile4(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    antfly_scalar_projection_argmax_impl<false, 4u>(partial_values, partial_indices, input, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
}

extern "C" __global__ void antfly_linear_q4_0_argmax_rows_stage1_tile16(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    antfly_scalar_projection_argmax_impl<false, 16u>(partial_values, partial_indices, input, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
}
// tile-codegen:end quant_cuda.q4_0_projections.4 family

template<bool Q6, unsigned int Columns>
__device__ __forceinline__ void antfly_k_projection_argmax_impl(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    const unsigned int cols = Columns;
    unsigned int col_tiles = (out_dim + cols - 1u) / cols;
    unsigned int global_tile = blockIdx.x;
    unsigned int row = col_tiles == 0u ? 0u : global_tile / col_tiles;
    unsigned int tile = col_tiles == 0u ? 0u : global_tile - row * col_tiles;
    unsigned int col_tile = tile * cols;
    unsigned int tid = threadIdx.x;
    unsigned int row_blocks = in_dim / 256u;
    __shared__ float partial[Columns][256];
    float acc[Columns];
    #pragma unroll
    for (unsigned int c = 0; c < Columns; ++c) acc[c] = 0.0f;

    if (row < rows) {
        for (unsigned int block = 0; block < row_blocks; ++block) {
            float x = input[row * in_dim + block * 256u + tid];
            #pragma unroll
            for (unsigned int c = 0; c < Columns; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * (Q6 ? 210u : 144u);
                    acc[c] += x * (Q6 ? antfly_q6k_value(bp, tid) : antfly_q4k_value(bp, tid));
                }
            }
        }
    }
#define ANTFLY_QUANT_ARGMAX_COLUMNS Columns
#define ANTFLY_QUANT_ARGMAX_INVALID_COLUMN row >= rows || col >= out_dim
#define ANTFLY_QUANT_ARGMAX_SLOT global_tile
#include "../kernels/quant_argmax_publish.cuh"
}

// tile-codegen:begin quant_cuda.cols4_tree.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_k_argmax_rows_stage1_tile4(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    antfly_k_projection_argmax_impl<false, 4u>(partial_values, partial_indices, input, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
}
// tile-codegen:end quant_cuda.cols4_tree.3 family

// tile-codegen:begin quant_cuda.q4_0_projections.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q6_k_argmax_rows_stage1_tile4(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    antfly_k_projection_argmax_impl<true, 4u>(partial_values, partial_indices, input, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
}

extern "C" __global__ void antfly_linear_q6_k_argmax_rows_stage1_tile8(ANTFLY_CUDA_QUANT_ARGMAX_PARAMS) {
    antfly_k_projection_argmax_impl<true, 8u>(partial_values, partial_indices, input, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
}

// Keep the existing FP32 accumulation tree while moving its eight input
// stripes into per-lane registers. Each warp owns two vocabulary columns;
// only the final eight winners require a block-wide barrier.
__device__ __forceinline__ float antfly_q6_f32_half(unsigned short h) {
    float x;
    asm("cvt.f32.f16 %0, %1;" : "=f"(x) : "h"(h));
    return x;
}

__device__ __forceinline__ float antfly_q6_f32_value(const unsigned char* bp, unsigned i) {
    unsigned sub = i / 16, half = sub / 8, group = (sub % 8) / 2, lane = i & 31;
    unsigned lo = bp[half * 64 + (group & 1) * 32 + lane];
    unsigned hi = bp[128 + half * 32 + lane];
    int q = int(((lo >> ((group / 2) * 4)) & 15) | (((hi >> (group * 2)) & 3) << 4)) - 32;
    unsigned short dh = unsigned(bp[208]) | (unsigned(bp[209]) << 8);
    float scale = antfly_q6_f32_half(dh) * float((signed char)bp[192 + sub]);
    return scale * float(q);
}

extern "C" __global__ void antfly_linear_q6_k_argmax_rows_stage1_tile16(
    float* partial_values,
    unsigned* partial_indices,
    const float* input,
    const unsigned char* weight,
    const int* suppress_token_ids,
    unsigned rows,
    unsigned in_dim,
    unsigned out_dim,
    unsigned suppress_count
) {
    unsigned tiles = (out_dim + 15) / 16, row = blockIdx.x / tiles, tile = blockIdx.x % tiles;
    unsigned lane = threadIdx.x & 31, warp = threadIdx.x >> 5, blocks = in_dim / 256;
    float acc[2][8];
    #pragma unroll
    for (unsigned c = 0; c < 2; ++c) {
        #pragma unroll
        for (unsigned p = 0; p < 8; ++p) acc[c][p] = 0;
    }
    if (row < rows) for (unsigned b = 0; b < blocks; ++b) {
        #pragma unroll
        for (unsigned c = 0; c < 2; ++c) {
            unsigned col = tile * 16 + warp * 2 + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * blocks + b) * 210;
                #pragma unroll
                for (unsigned p = 0; p < 8; ++p) {
                    unsigned k = lane + p * 32;
                    acc[c][p] = fmaf(input[row * in_dim + b * 256 + k], antfly_q6_f32_value(bp, k), acc[c][p]);
                }
            }
        }
    }
    float best = -3.402823466e+38f;
    unsigned best_i = 0xffffffffu;
    #pragma unroll
    for (unsigned c = 0; c < 2; ++c) {
        // Preserve the old shared-memory reduction's 128/64/32 tree exactly.
        acc[c][0] += acc[c][4];
        acc[c][1] += acc[c][5];
        acc[c][2] += acc[c][6];
        acc[c][3] += acc[c][7];
        acc[c][0] += acc[c][2];
        acc[c][1] += acc[c][3];
        acc[c][0] += acc[c][1];
        float v = acc[c][0];
        #pragma unroll
        for (unsigned delta = 16; delta > 0; delta >>= 1) v += __shfl_down_sync(0xffffffffu, v, delta);
        unsigned col = tile * 16 + warp * 2 + c;
        bool suppressed = false;
        for (unsigned j = 0; j < suppress_count; ++j) {
            if (suppress_token_ids[j] >= 0 && unsigned(suppress_token_ids[j]) == col) suppressed = true;
        }
        if (row < rows && col < out_dim && !suppressed && (v > best || (v == best && col < best_i))) {
            best = v;
            best_i = col;
        }
    }
    __shared__ float scores[8];
    __shared__ unsigned ids[8];
    if (lane == 0) {
        scores[warp] = best;
        ids[warp] = best_i;
    }
    __syncthreads();
    if (warp == 0) {
        best = lane < 8 ? scores[lane] : -3.402823466e+38f;
        best_i = lane < 8 ? ids[lane] : 0xffffffffu;
        #pragma unroll
        for (unsigned delta = 16; delta > 0; delta >>= 1) {
            float v = __shfl_down_sync(0xffffffffu, best, delta);
            unsigned id = __shfl_down_sync(0xffffffffu, best_i, delta);
            if (id != 0xffffffffu && (v > best || (v == best && id < best_i))) {
                best = v;
                best_i = id;
            }
        }
        if (lane == 0) {
            partial_values[blockIdx.x] = best;
            partial_indices[blockIdx.x] = best_i;
        }
    }
}
// tile-codegen:end quant_cuda.q4_0_projections.5 family

// tile-codegen:begin projection.direct.13 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q6_k_q8_1_argmax_rows_stage1_tile8(ANTFLY_CUDA_Q8_QUANT_ARGMAX_PARAMS) {
    const unsigned int cols = 8u;
    unsigned int col_tiles = (out_dim + cols - 1u) / cols;
    unsigned int global_tile = blockIdx.x;
    unsigned int row = col_tiles == 0u ? 0u : global_tile / col_tiles;
    unsigned int tile = col_tiles == 0u ? 0u : global_tile - row * col_tiles;
    unsigned int col_tile = tile * cols;
    bool full_tile = col_tile + 7u < out_dim;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 256u;
    unsigned int q8_row_blocks = in_dim / 32u;
    unsigned int task_count = row_blocks * 16u;
    __shared__ float warp_partial[8][8];
    float acc[8];
    #pragma unroll
    for (unsigned int c = 0; c < 8u; ++c) acc[c] = 0.0f;

    if (row < rows && tid < task_count) {
        unsigned int block = tid / 16u;
        unsigned int sub = tid - block * 16u;
        unsigned int q8_sub_block = sub >> 1u;
        unsigned int q8_lane_base = (sub & 1u) * 16u;
        const unsigned char* q8_bp = input_q8_1 + (row * q8_row_blocks + block * 8u + q8_sub_block) * 36u;
        unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
        float q8_d = antfly_half_to_float(q8_d_h);
        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
        int q8_pack0 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 0u);
        int q8_pack1 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 4u);
        int q8_pack2 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 8u);
        int q8_pack3 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 12u);
        if (full_tile) {
            #pragma unroll
            for (unsigned int c = 0; c < 8u; ++c) {
                unsigned int col = col_tile + c;
                const unsigned char* bp = weight + (col * row_blocks + block) * 210u;
                int sumi = 0;
                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 0u), q8_pack0, sumi);
                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 4u), q8_pack1, sumi);
                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 8u), q8_pack2, sumi);
                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 12u), q8_pack3, sumi);
                acc[c] = (q8_d * antfly_q6k_sub_scale_f32(bp, sub)) * (float)sumi;
            }
        } else {
            #pragma unroll
            for (unsigned int c = 0; c < 8u; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 210u;
                    int sumi = 0;
                    sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 0u), q8_pack0, sumi);
                    sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 4u), q8_pack1, sumi);
                    sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 8u), q8_pack2, sumi);
                    sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 12u), q8_pack3, sumi);
                    acc[c] = (q8_d * antfly_q6k_sub_scale_f32(bp, sub)) * (float)sumi;
                }
            }
        }
    }
    #pragma unroll
    for (unsigned int c = 0; c < 8u; ++c) {
        float sum = antfly_device_warp_reduce_sum(acc[c]);
        if (lane == 0u) warp_partial[c][warp] = sum;
    }
    __syncthreads();
    if (tid == 0u) {
        float best_value = -3.402823466e+38f;
        unsigned int best_index = 0xffffffffu;
        unsigned int warp_count = blockDim.x >> 5;
        if (row < rows) {
            if (full_tile) {
                #pragma unroll
                for (unsigned int c = 0; c < 8u; ++c) {
                    unsigned int col = col_tile + c;
                    float value = 0.0f;
                    #pragma unroll
                    for (unsigned int w = 0u; w < 8u; ++w) {
                        if (w >= warp_count) continue;
                        value += warp_partial[c][w];
                    }
                    bool suppressed = false;
                    if (suppress_count != 0u) {
                        for (unsigned int j = 0; j < suppress_count; ++j) {
                            int token_id = suppress_token_ids[j];
                            if (token_id >= 0 && (unsigned int)token_id == col) {
                                suppressed = true;
                                break;
                            }
                        }
                    }
                    if (suppressed) continue;
                    if (value > best_value || (value == best_value && col < best_index)) {
                        best_value = value;
                        best_index = col;
                    }
                }
            } else {
                #pragma unroll
                for (unsigned int c = 0; c < 8u; ++c) {
                    unsigned int col = col_tile + c;
                    if (col >= out_dim) continue;
                    float value = 0.0f;
                    #pragma unroll
                    for (unsigned int w = 0u; w < 8u; ++w) {
                        if (w >= warp_count) continue;
                        value += warp_partial[c][w];
                    }
                    bool suppressed = false;
                    if (suppress_count != 0u) {
                        for (unsigned int j = 0; j < suppress_count; ++j) {
                            int token_id = suppress_token_ids[j];
                            if (token_id >= 0 && (unsigned int)token_id == col) {
                                suppressed = true;
                                break;
                            }
                        }
                    }
                    if (suppressed) continue;
                    if (value > best_value || (value == best_value && col < best_index)) {
                        best_value = value;
                        best_index = col;
                    }
                }
            }
        }
        partial_values[global_tile] = best_value;
        partial_indices[global_tile] = best_index;
    }
}
// tile-codegen:end projection.direct.13 family

// tile-codegen:begin quant_cuda.q6_q8_head family (do not edit; run: zig build tile-kernel-codegen -- --write)
template<unsigned int Warps, unsigned int Groups, unsigned int MaxRowBlocks>
__device__ __forceinline__ void antfly_q6_k_q8_1_argmax_staged_impl(ANTFLY_CUDA_Q8_QUANT_ARGMAX_PARAMS) {
    const unsigned int cols = 8u;
    const unsigned int group_threads = Warps * 32u;
    unsigned int col_tiles = (out_dim + cols - 1u) / cols;
    unsigned int global_tile = blockIdx.x;
    unsigned int row = col_tiles == 0u ? 0u : global_tile / col_tiles;
    unsigned int col_tile = (global_tile - row * col_tiles) * cols;
    unsigned int tid = threadIdx.x;
    unsigned int group = tid / group_threads;
    unsigned int task = tid - group * group_threads;
    unsigned int lane = task & 31u;
    unsigned int warp = task >> 5;
    unsigned int row_blocks = in_dim / 256u;
    unsigned int q8_row_blocks = in_dim / 32u;
    unsigned int task_count = row_blocks * 16u;
    __shared__ float warp_partial[8][Warps];
    __shared__ __align__(16) unsigned char tile[8u * MaxRowBlocks * 210u];
    const unsigned int column_bytes = row_blocks * 210u;
    const unsigned int tile_bytes = cols * column_bytes;
    const unsigned char* tile_weight = weight + (size_t)col_tile * column_bytes;
    if (col_tile + 7u < out_dim) {
        const uint4* src = (const uint4*)tile_weight;
        uint4* dst = (uint4*)tile;
        for (unsigned int i = tid; i < tile_bytes / 16u; i += blockDim.x) dst[i] = src[i];
    } else {
        for (unsigned int i = tid; i < tile_bytes; i += blockDim.x) {
            tile[i] = col_tile + i / column_bytes < out_dim ? tile_weight[i] : (unsigned char)0;
        }
    }
    __syncthreads();
    float acc[8u / Groups];
    #pragma unroll
    for (unsigned int i = 0u; i < 8u / Groups; ++i) acc[i] = 0.0f;
    if (row < rows && task < task_count) {
        unsigned int block = task / 16u;
        unsigned int sub = task - block * 16u;
        unsigned int q8_sub_block = sub >> 1u;
        unsigned int q8_lane_base = (sub & 1u) * 16u;
        const unsigned char* q8_bp = input_q8_1 + (row * q8_row_blocks + block * 8u + q8_sub_block) * 36u;
        unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
        float q8_d = antfly_half_to_float(q8_d_h);
        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
        int q8_pack0 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 0u);
        int q8_pack1 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 4u);
        int q8_pack2 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 8u);
        int q8_pack3 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 12u);
        #pragma unroll
        for (unsigned int i = 0u; i < 8u / Groups; ++i) {
            unsigned int c = group + i * Groups;
            if (col_tile + c < out_dim) {
                const unsigned char* bp = tile + (c * row_blocks + block) * 210u;
                int sumi = 0;
                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 0u), q8_pack0, sumi);
                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 4u), q8_pack1, sumi);
                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 8u), q8_pack2, sumi);
                sumi = __dp4a(antfly_pack_q6k_i8x4_sub(bp, sub, 12u), q8_pack3, sumi);
                acc[i] = (q8_d * antfly_q6k_sub_scale_f32(bp, sub)) * (float)sumi;
            }
        }
    }
    #pragma unroll
    for (unsigned int i = 0u; i < 8u / Groups; ++i) {
        float sum = antfly_device_warp_reduce_sum(acc[i]);
        if (lane == 0u) warp_partial[group + i * Groups][warp] = sum;
    }
    __syncthreads();
    if (tid == 0u) {
        float best_value = -3.402823466e+38f;
        unsigned int best_index = 0xffffffffu;
        if (row < rows) {
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                if (col >= out_dim) continue;
                float value = 0.0f;
                #pragma unroll
                for (unsigned int w = 0u; w < Warps; ++w) value += warp_partial[c][w];
                bool suppressed = false;
                for (unsigned int j = 0u; j < suppress_count; ++j) {
                    int token_id = suppress_token_ids[j];
                    if (token_id >= 0 && (unsigned int)token_id == col) {
                        suppressed = true;
                        break;
                    }
                }
                if (suppressed) continue;
                if (value > best_value || (value == best_value && col < best_index)) {
                    best_value = value;
                    best_index = col;
                }
            }
        }
        partial_values[global_tile] = best_value;
        partial_indices[global_tile] = best_index;
    }
}

extern "C" __global__ void antfly_linear_q6_k_q8_1_argmax_rows_stage1_staged_rb6(ANTFLY_CUDA_Q8_QUANT_ARGMAX_PARAMS) {
    antfly_q6_k_q8_1_argmax_staged_impl<3u, 8u, 6u>(partial_values, partial_indices, input_q8_1, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
}

extern "C" __global__ void antfly_linear_q6_k_q8_1_argmax_rows_stage1_staged_rb10(ANTFLY_CUDA_Q8_QUANT_ARGMAX_PARAMS) {
    antfly_q6_k_q8_1_argmax_staged_impl<5u, 4u, 10u>(partial_values, partial_indices, input_q8_1, weight, suppress_token_ids, rows, in_dim, out_dim, suppress_count);
}
// tile-codegen:end quant_cuda.q6_q8_head family

__device__ __forceinline__ int antfly_q6k_pack_i8x4_exact_2816(
    const unsigned char* block,
    unsigned int sub,
    unsigned int offset
) {
    const unsigned int half = sub >> 3u;
    const unsigned int group = (sub & 7u) >> 1u;
    const unsigned int l_base = (sub & 1u) * 16u;
    const unsigned int ql_off = half * 64u + (group & 1u) * 32u;
    const unsigned int qh_off = half * 32u;
    const unsigned int qh_shift = group << 1u;
    const unsigned int nibble_shift = (group >> 1u) << 2u;
    const unsigned char* ql = block + ql_off + l_base;
    const unsigned char* qh = block + 128u + qh_off + l_base;
    const unsigned int q0 = ((unsigned int)(ql[offset + 0u] >> nibble_shift) & 0x0fu) |
        (((unsigned int)(qh[offset + 0u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q1 = ((unsigned int)(ql[offset + 1u] >> nibble_shift) & 0x0fu) |
        (((unsigned int)(qh[offset + 1u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q2 = ((unsigned int)(ql[offset + 2u] >> nibble_shift) & 0x0fu) |
        (((unsigned int)(qh[offset + 2u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q3 = ((unsigned int)(ql[offset + 3u] >> nibble_shift) & 0x0fu) |
        (((unsigned int)(qh[offset + 3u] >> qh_shift) & 0x03u) << 4u);
    return (int)(
        ((q0 - 32u) & 0xffu) |
        (((q1 - 32u) & 0xffu) << 8u) |
        (((q2 - 32u) & 0xffu) << 16u) |
        (((q3 - 32u) & 0xffu) << 24u)
    );
}

__device__ __forceinline__ int antfly_q6k_q8_1_dot16_exact_2816(
    const unsigned char* block,
    unsigned int sub,
    int q8_pack0,
    int q8_pack1,
    int q8_pack2,
    int q8_pack3
) {
    int sumi = 0;
    sumi = __dp4a(antfly_q6k_pack_i8x4_exact_2816(block, sub, 0u), q8_pack0, sumi);
    sumi = __dp4a(antfly_q6k_pack_i8x4_exact_2816(block, sub, 4u), q8_pack1, sumi);
    sumi = __dp4a(antfly_q6k_pack_i8x4_exact_2816(block, sub, 8u), q8_pack2, sumi);
    sumi = __dp4a(antfly_q6k_pack_i8x4_exact_2816(block, sub, 12u), q8_pack3, sumi);
    return sumi;
}

// Exact Gemma 4 26B-A4B greedy LM-head stage. Constant 2816-wide geometry
// lets ptxas hoist Q6_K address arithmetic and avoids the generic kernel's
// dynamic shape/suppression branches. Six warps cover the 176 useful
// block/sub-block tasks without an inactive tail warp.
// tile-codegen:begin projection.direct.14 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q6_k_q8_1_argmax_rows_stage1_tile8_a4b(ANTFLY_CUDA_Q8_QUANT_ARGMAX_PARAMS) {
    (void)suppress_token_ids;
    if (rows != 1u || in_dim != 2816u || out_dim == 0u || (out_dim & 7u) != 0u ||
        suppress_count != 0u || (blockDim.x != 192u && blockDim.x != 768u)) return;
    const unsigned int cols = 8u;
    const unsigned int row_blocks = 11u;
    const unsigned int global_tile = blockIdx.x;
    const unsigned int col_tile = global_tile * cols;
    if (col_tile >= out_dim) return;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int local = tid % 192u;
    const unsigned int warp = local >> 5u;
    __shared__ float warp_partial[8][6];
    // A GB10 launch can stage eight consecutive Q6_K rows with coalesced loads.
    // Other launches read the same tile directly from device memory.
    constexpr unsigned int tile_bytes = 8u * 11u * 210u;
    extern __shared__ __align__(16) unsigned char staged_weights[];
    const unsigned char* tile_weights = weight + (size_t)global_tile * tile_bytes;
    unsigned int shared_bytes;
    asm("mov.u32 %0, %%dynamic_smem_size;" : "=r"(shared_bytes));
    if (shared_bytes == tile_bytes) {
        const uint4* source = reinterpret_cast<const uint4*>(tile_weights);
        uint4* destination = reinterpret_cast<uint4*>(staged_weights);
        for (unsigned int i = tid; i < tile_bytes / sizeof(uint4); i += blockDim.x) {
            destination[i] = source[i];
        }
        __syncthreads();
        tile_weights = staged_weights;
    }

    // Each six-warp group retains the same reduction tree for its columns.
    auto project_columns = [&](auto& acc) {
        constexpr unsigned int group_cols = sizeof(acc) / sizeof(float);
        const unsigned int first_col = (tid / 192u) * group_cols;
        if (local < 176u) {
            const unsigned int block = local >> 4u;
            const unsigned int sub = local & 15u;
            const unsigned int q8_sub_block = sub >> 1u;
            const unsigned int q8_lane_base = (sub & 1u) * 16u;
            const unsigned char* q8_bp = input_q8_1 + (block * 8u + q8_sub_block) * 36u;
            const float q8_d = antfly_half_to_float(((const unsigned short*)q8_bp)[0]);
            const signed char* q8_values = (const signed char*)(q8_bp + 4u);
            const int q8_pack0 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 0u);
            const int q8_pack1 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 4u);
            const int q8_pack2 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 8u);
            const int q8_pack3 = antfly_load_i8x4_aligned(q8_values + q8_lane_base + 12u);
#pragma unroll
            for (unsigned int c = 0u; c < group_cols; ++c) {
                const unsigned char* bp = tile_weights + ((size_t)(first_col + c) * row_blocks + block) * 210u;
                const int sumi = antfly_q6k_q8_1_dot16_exact_2816(
                    bp,
                    sub,
                    q8_pack0,
                    q8_pack1,
                    q8_pack2,
                    q8_pack3
                );
                acc[c] = (q8_d * antfly_q6k_sub_scale_f32(bp, sub)) * (float)sumi;
            }
        }
#pragma unroll
        for (unsigned int c = 0u; c < group_cols; ++c) {
            const float sum = antfly_device_warp_reduce_sum(acc[c]);
            if (lane == 0u) warp_partial[first_col + c][warp] = sum;
        }
    };
    if (blockDim.x == 768u) {
        float acc[2] = {};
        project_columns(acc);
    } else {
        float acc[8] = {};
        project_columns(acc);
    }
    __syncthreads();
    if (tid != 0u) return;

    float best_value = -3.402823466e+38f;
    unsigned int best_index = 0xffffffffu;
#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        float value = 0.0f;
#pragma unroll
        for (unsigned int w = 0u; w < 6u; ++w) value += warp_partial[c][w];
        const unsigned int col = col_tile + c;
        if (value > best_value || (value == best_value && col < best_index)) {
            best_value = value;
            best_index = col;
        }
    }
    partial_values[global_tile] = best_value;
    partial_indices[global_tile] = best_index;
}
// tile-codegen:end projection.direct.14 family

// tile-codegen:begin projection.direct.15 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q6_k_q8_1_argmax_rows_stage1_tile8_e4b(ANTFLY_CUDA_Q8_QUANT_ARGMAX_PARAMS) {
    (void)suppress_token_ids;
    (void)rows;
    (void)in_dim;
    (void)out_dim;
    (void)suppress_count;
    const unsigned int row_blocks = 10u;
    const unsigned int cols = 8u;
    unsigned int global_tile = blockIdx.x;
    unsigned int col_tile = global_tile * cols;
#include "../kernels/q6_q8_tile8_partials.cuh"
    __syncthreads();
    if (tid == 0u) {
        float best_value = -3.402823466e+38f;
        unsigned int best_index = 0xffffffffu;
        #pragma unroll
        for (unsigned int c = 0; c < 8u; ++c) {
            float value =
                warp_partial[c][0] +
                warp_partial[c][1] +
                warp_partial[c][2] +
                warp_partial[c][3] +
                warp_partial[c][4];
            unsigned int col = col_tile + c;
            if (value > best_value || (value == best_value && col < best_index)) {
                best_value = value;
                best_index = col;
            }
        }
        partial_values[global_tile] = best_value;
        partial_indices[global_tile] = best_index;
    }
}
// tile-codegen:end projection.direct.15 family

// tile-codegen:begin projection.direct.16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q6_k_q8_1_f32_tile8_e4b(
    float* dst,
    const unsigned char* input_q8_1,
    const unsigned char* weight,
    unsigned int out_dim
) {
    const unsigned int row_blocks = 10u;
    const unsigned int cols = 8u;
    unsigned int global_tile = blockIdx.x;
    unsigned int col_tile = global_tile * cols;
    if (col_tile >= out_dim) return;
#include "../kernels/q6_q8_tile8_partials.cuh"
    __syncthreads();
    if (tid < 8u) {
        unsigned int col = col_tile + tid;
        if (col < out_dim) {
            dst[col] =
                warp_partial[tid][0] +
                warp_partial[tid][1] +
                warp_partial[tid][2] +
                warp_partial[tid][3] +
                warp_partial[tid][4];
        }
    }
}
// tile-codegen:end projection.direct.16 family

template<unsigned int MaxWarps>
__device__ __forceinline__ void antfly_argmax_reduce_pairs_impl(
    unsigned int* dst,
    const float* partial_values,
    const unsigned int* partial_indices,
    unsigned int rows,
    unsigned int col_tiles
) {
    __shared__ float warp_best_values[MaxWarps];
    __shared__ unsigned int warp_best_indices[MaxWarps];
    unsigned int row = blockIdx.x;
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    float best_value = -3.402823466e+38f;
    unsigned int best_index = 0xffffffffu;
    if (row < rows) {
        unsigned int base = row * col_tiles;
        for (unsigned int i = tid; i < col_tiles; i += blockDim.x) {
            unsigned int index = partial_indices[base + i];
            if (index == 0xffffffffu) continue;
            float value = partial_values[base + i];
            if (value > best_value || (value == best_value && index < best_index)) {
                best_value = value;
                best_index = index;
            }
        }
    }
    for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
        float other_value = __shfl_down_sync(0xffffffffu, best_value, offset);
        unsigned int other_index = __shfl_down_sync(0xffffffffu, best_index, offset);
        if (other_index != 0xffffffffu &&
            (other_value > best_value || (other_value == best_value && other_index < best_index))) {
            best_value = other_value;
            best_index = other_index;
        }
    }
    if (lane == 0u) {
        warp_best_values[warp] = best_value;
        warp_best_indices[warp] = best_index;
    }
    __syncthreads();
    if (tid == 0u && row < rows) {
        float final_value = -3.402823466e+38f;
        unsigned int final_index = 0xffffffffu;
        unsigned int warp_count = blockDim.x >> 5;
        #pragma unroll
        for (unsigned int w = 0u; w < MaxWarps; ++w) {
            if (w >= warp_count) continue;
            float other_value = warp_best_values[w];
            unsigned int other_index = warp_best_indices[w];
            if (other_index != 0xffffffffu &&
                (other_value > final_value || (other_value == final_value && other_index < final_index))) {
                final_value = other_value;
                final_index = other_index;
            }
        }
        dst[row] = final_index == 0xffffffffu ? 0u : final_index;
    }
}

// tile-codegen:begin argmax.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_argmax_reduce_rows_pairs_f32(
    unsigned int* dst,
    const float* partial_values,
    const unsigned int* partial_indices,
    unsigned int rows,
    unsigned int col_tiles
) {
    antfly_argmax_reduce_pairs_impl<8u>(dst, partial_values, partial_indices, rows, col_tiles);
}

extern "C" __global__ void antfly_argmax_reduce_rows_pairs_f32_w16(
    unsigned int* dst,
    const float* partial_values,
    const unsigned int* partial_indices,
    unsigned int rows,
    unsigned int col_tiles
) {
    antfly_argmax_reduce_pairs_impl<16u>(dst, partial_values, partial_indices, rows, col_tiles);
}

extern "C" __global__ void antfly_argmax_reduce_pairs_f32(
    unsigned int* dst,
    const float* partial_values,
    const unsigned int* partial_indices,
    unsigned int count
) {
    __shared__ float warp_best_values[8];
    __shared__ unsigned int warp_best_indices[8];
    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    float best_value = -3.402823466e+38f;
    unsigned int best_index = 0xffffffffu;
    for (unsigned int i = tid; i < count; i += blockDim.x) {
        unsigned int index = partial_indices[i];
        if (index == 0xffffffffu) continue;
        float value = partial_values[i];
        if (value > best_value || (value == best_value && index < best_index)) {
            best_value = value;
            best_index = index;
        }
    }
    for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) {
        float other_value = __shfl_down_sync(0xffffffffu, best_value, offset);
        unsigned int other_index = __shfl_down_sync(0xffffffffu, best_index, offset);
        if (other_index != 0xffffffffu &&
            (other_value > best_value || (other_value == best_value && other_index < best_index))) {
            best_value = other_value;
            best_index = other_index;
        }
    }
    if (lane == 0u) {
        warp_best_values[warp] = best_value;
        warp_best_indices[warp] = best_index;
    }
    __syncthreads();
    if (tid == 0u) {
        float final_value = -3.402823466e+38f;
        unsigned int final_index = 0xffffffffu;
        unsigned int warp_count = blockDim.x >> 5;
        #pragma unroll
        for (unsigned int w = 0u; w < 8u; ++w) {
            if (w >= warp_count) continue;
            float other_value = warp_best_values[w];
            unsigned int other_index = warp_best_indices[w];
            if (other_index != 0xffffffffu &&
                (other_value > final_value || (other_value == final_value && other_index < final_index))) {
                final_value = other_value;
                final_index = other_index;
            }
        }
        dst[0] = final_index == 0xffffffffu ? 0u : final_index;
    }
}
// tile-codegen:end argmax.1 family

static __device__ __forceinline__ float antfly_qkv_weight_value(float value) { return value; }
static __device__ __forceinline__ float antfly_qkv_weight_value(unsigned short value) { return antfly_bf16_to_f32(value); }

// tile-codegen:begin attention.qkv_tiled family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_f32_qkv_nobias_tiled(ANTFLY_CUDA_LINEAR_F32_QKV_NOBIAS_TILED_PARAMS) {
    typedef float Weight;
#include "../kernels/dense_qkv_tiled.cuh"
}

extern "C" __global__ void antfly_linear_bf16_weight_f32_qkv_nobias_tiled(ANTFLY_CUDA_LINEAR_BF16_WEIGHT_F32_QKV_NOBIAS_TILED_PARAMS) {
    typedef unsigned short Weight;
#include "../kernels/dense_qkv_tiled.cuh"
}
// tile-codegen:end attention.qkv_tiled family

// tile-codegen:begin projection.direct.17 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q8_0_qkv_nobias_f32_tile4(ANTFLY_CUDA_QUANT_QKV_PARAMS) {
    const unsigned int cols = 4u;
    unsigned int q_tiles = (q_out_dim + cols - 1u) / cols;
    unsigned int kv_tiles = (kv_out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = q_tiles + kv_tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile = global - row * tiles_per_row;

    const unsigned char* weight;
    float* dst;
    unsigned int out_dim;
    unsigned int col_tile;
    if (tile < q_tiles) {
        weight = weight_q;
        dst = dst_q;
        out_dim = q_out_dim;
        col_tile = tile * cols;
    } else if (tile < q_tiles + kv_tiles) {
        weight = weight_k;
        dst = dst_k;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles) * cols;
    } else {
        weight = weight_v;
        dst = dst_v;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles - kv_tiles) * cols;
    }

#include "../kernels/q8_projection_tile4.cuh"
}
// tile-codegen:end projection.direct.17 family

// F32 QKV variants select the projection here, then use the existing ordinary
// Q4_0 dot schedule with their exact column and warp extents.
template <unsigned int COLS, unsigned int WARPS>
__device__ __forceinline__ void antfly_q4_0_qkv_projection_impl(ANTFLY_CUDA_QUANT_QKV_PARAMS) {
    const unsigned int cols = COLS;
    unsigned int q_tiles = (q_out_dim + cols - 1u) / cols;
    unsigned int kv_tiles = (kv_out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = q_tiles + kv_tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile = global - row * tiles_per_row;

    const unsigned char* weight;
    float* dst;
    unsigned int out_dim;
    unsigned int col_tile;
    if (tile < q_tiles) {
        weight = weight_q;
        dst = dst_q;
        out_dim = q_out_dim;
        col_tile = tile * cols;
    } else if (tile < q_tiles + kv_tiles) {
        weight = weight_k;
        dst = dst_k;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles) * cols;
    } else {
        weight = weight_v;
        dst = dst_v;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles - kv_tiles) * cols;
    }

    antfly_q4_0_tile_cols_at<COLS, WARPS>(dst, input, weight, rows, in_dim, out_dim, row, col_tile);
}

// tile-codegen:begin quant_cuda.q4_0_projections.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_f32_tile4(ANTFLY_CUDA_QUANT_QKV_PARAMS) {
    antfly_q4_0_qkv_projection_impl<4u, 8u>(dst_q, dst_k, dst_v, input, weight_q, weight_k, weight_v, rows, in_dim, q_out_dim, kv_out_dim);
}
// tile-codegen:end quant_cuda.q4_0_projections.6 family

// tile-codegen:begin projection.direct.18 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_f32_tile4_w4(ANTFLY_CUDA_QUANT_QKV_PARAMS) {
    antfly_q4_0_qkv_projection_impl<4u, 4u>(dst_q, dst_k, dst_v, input, weight_q, weight_k, weight_v, rows, in_dim, q_out_dim, kv_out_dim);
}
// tile-codegen:end projection.direct.18 family

// tile-codegen:begin quant_cuda.qkv_q8_1.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
template<unsigned int Columns>
__device__ __forceinline__ void antfly_packed_qkv_projection_impl(    float* dst_q,      float* dst_k,      float* dst_v,      const unsigned char* q8_input,      const unsigned char* weight_q,      const unsigned char* weight_k,      const unsigned char* weight_v,      unsigned int rows,      unsigned int in_dim,      unsigned int q_out_dim,      unsigned int kv_out_dim
){
    const unsigned int cols = Columns;
    unsigned int q_tiles = (q_out_dim + cols - 1u) / cols;
    unsigned int kv_tiles = (kv_out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = q_tiles + kv_tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile = global - row * tiles_per_row;

    const unsigned char* weight;
    float* dst;
    unsigned int out_dim;
    unsigned int col_tile;
    if (tile < q_tiles) {
        weight = weight_q;
        dst = dst_q;
        out_dim = q_out_dim;
        col_tile = tile * cols;
    } else if (tile < q_tiles + kv_tiles) {
        weight = weight_k;
        dst = dst_k;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles) * cols;
    } else {
        weight = weight_v;
        dst = dst_v;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles - kv_tiles) * cols;
    }

    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[Columns][4];
    float acc[Columns];
    bool full_tile = col_tile + Columns - 1u < out_dim;
    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) acc[c] = 0.0f;

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        if (Columns == 8u && full_tile) {
            #pragma unroll
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        } else {
            #pragma unroll
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                    acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                }
            }
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<Columns, 4u>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_q8_1_f32_tile4(ANTFLY_CUDA_Q8_INPUT_QKV_PARAMS) {
    antfly_packed_qkv_projection_impl<4u>(dst_q, dst_k, dst_v, q8_input, weight_q, weight_k, weight_v, rows, in_dim, q_out_dim, kv_out_dim);
}

extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_q8_1_f32_row_w4(ANTFLY_CUDA_Q8_INPUT_QKV_PARAMS) {
    unsigned int col = blockIdx.x;
    unsigned int row = blockIdx.y;
    if (row >= rows) return;
    if (col < q_out_dim) {
        antfly_q4_0_q8_1_row_at<4u, false>(dst_q, q8_input, weight_q, weight_q, row, col, in_dim, q_out_dim, 0u);
        return;
    }
    col -= q_out_dim;
    if (col < kv_out_dim) {
        antfly_q4_0_q8_1_row_at<4u, false>(dst_k, q8_input, weight_k, weight_k, row, col, in_dim, kv_out_dim, 0u);
        return;
    }
    col -= kv_out_dim;
    if (col < kv_out_dim) antfly_q4_0_q8_1_row_at<4u, false>(dst_v, q8_input, weight_v, weight_v, row, col, in_dim, kv_out_dim, 0u);
}
// tile-codegen:end quant_cuda.qkv_q8_1.0 family

// tile-codegen:begin projection.direct.19 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_q8_1_f32_tile8(ANTFLY_CUDA_Q8_INPUT_QKV_PARAMS) {
    antfly_packed_qkv_projection_impl<8u>(dst_q, dst_k, dst_v, q8_input, weight_q, weight_k, weight_v, rows, in_dim, q_out_dim, kv_out_dim);
}
// tile-codegen:end projection.direct.19 family

// tile-codegen:begin projection.direct.20 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_q8_1_f32_tile8_rows4(ANTFLY_CUDA_Q8_INPUT_QKV_PARAMS) {
    const unsigned int cols = 8u;
    const unsigned int rows_per_block = 4u;
    unsigned int q_tiles = (q_out_dim + cols - 1u) / cols;
    unsigned int kv_tiles = (kv_out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row_group = q_tiles + kv_tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row_group = global / tiles_per_row_group;
    unsigned int row_base = row_group * rows_per_block;
    if (row_base >= rows) return;
    unsigned int tile = global - row_group * tiles_per_row_group;

    const unsigned char* weight;
    float* dst;
    unsigned int out_dim;
    unsigned int col_tile;
    if (tile < q_tiles) {
        weight = weight_q;
        dst = dst_q;
        out_dim = q_out_dim;
        col_tile = tile * cols;
    } else if (tile < q_tiles + kv_tiles) {
        weight = weight_k;
        dst = dst_k;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles) * cols;
    } else {
        weight = weight_v;
        dst = dst_v;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles - kv_tiles) * cols;
    }

    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[4][8][4];
    float acc[4][8];
    bool full_tile = col_tile + 7u < out_dim;
    #pragma unroll
    for (unsigned int r = 0u; r < rows_per_block; ++r) {
        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) acc[r][c] = 0.0f;
    }

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        float q8_d[4];
        int q8_low0[4];
        int q8_high0[4];
        int q8_low1[4];
        int q8_high1[4];
        unsigned int q8_base0 = iqs * 4u;
        unsigned int q8_base1 = q8_base0 + 4u;
        #pragma unroll
        for (unsigned int r = 0u; r < rows_per_block; ++r) {
            unsigned int row = row_base + r;
            if (row < rows) {
                const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
                unsigned short q8_d_h = (unsigned short)q8_bp[0] | ((unsigned short)q8_bp[1] << 8);
                q8_d[r] = antfly_half_to_float(q8_d_h);
                const signed char* q8_values = (const signed char*)(q8_bp + 4u);
                q8_low0[r] = antfly_load_i8x4_aligned(q8_values + q8_base0);
                q8_high0[r] = antfly_load_i8x4_aligned(q8_values + q8_base0 + 16u);
                q8_low1[r] = antfly_load_i8x4_aligned(q8_values + q8_base1);
                q8_high1[r] = antfly_load_i8x4_aligned(q8_values + q8_base1 + 16u);
            } else {
                q8_d[r] = 0.0f;
                q8_low0[r] = 0;
                q8_high0[r] = 0;
                q8_low1[r] = 0;
                q8_high1[r] = 0;
            }
        }

        if (full_tile) {
            #pragma unroll
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                #pragma unroll
                for (unsigned int r = 0u; r < rows_per_block; ++r) {
                    if (row_base + r < rows) {
                        acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d[r], iqs, q8_low0[r], q8_high0[r], q8_low1[r], q8_high1[r]);
                    }
                }
            }
        } else {
            #pragma unroll
            for (unsigned int c = 0u; c < cols; ++c) {
                unsigned int col = col_tile + c;
                if (col < out_dim) {
                    const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                    #pragma unroll
                    for (unsigned int r = 0u; r < rows_per_block; ++r) {
                        if (row_base + r < rows) {
                            acc[r][c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d[r], iqs, q8_low0[r], q8_high0[r], q8_low1[r], q8_high1[r]);
                        }
                    }
                }
            }
        }
    }

    #pragma unroll
    for (unsigned int r = 0u; r < rows_per_block; ++r) {
        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            float sum = antfly_device_warp_reduce_sum(acc[r][c]);
            if (lane == 0u && warp < 4u) warp_partial[r][c][warp] = sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int r = 0u; r < rows_per_block; ++r) {
            unsigned int row = row_base + r;
            if (row < rows) {
                #pragma unroll
                for (unsigned int c = 0u; c < cols; ++c) {
                    unsigned int col = col_tile + c;
                    if (col < out_dim) {
                        float y = 0.0f;
                        #pragma unroll
                        for (unsigned int w = 0u; w < 4u; ++w) y += warp_partial[r][c][w];
                        dst[row * out_dim + col] = y;
                    }
                }
            }
        }
    }
}
// tile-codegen:end projection.direct.20 family

// tile-codegen:begin quant_cuda.qkv_q8_1.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_q8_1_f32_tile8_w8(ANTFLY_CUDA_Q8_INPUT_QKV_PARAMS) {
    const unsigned int cols = 8u;
    unsigned int q_tiles = (q_out_dim + cols - 1u) / cols;
    unsigned int kv_tiles = (kv_out_dim + cols - 1u) / cols;
    unsigned int tiles_per_row = q_tiles + kv_tiles * 2u;
    unsigned int global = blockIdx.x;
    unsigned int row = global / tiles_per_row;
    if (row >= rows) return;
    unsigned int tile = global - row * tiles_per_row;

    const unsigned char* weight;
    float* dst;
    unsigned int out_dim;
    unsigned int col_tile;
    if (tile < q_tiles) {
        weight = weight_q;
        dst = dst_q;
        out_dim = q_out_dim;
        col_tile = tile * cols;
    } else if (tile < q_tiles + kv_tiles) {
        weight = weight_k;
        dst = dst_k;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles) * cols;
    } else {
        weight = weight_v;
        dst = dst_v;
        out_dim = kv_out_dim;
        col_tile = (tile - q_tiles - kv_tiles) * cols;
    }

    unsigned int tid = threadIdx.x;
    unsigned int lane = tid & 31u;
    unsigned int warp = tid >> 5;
    unsigned int row_blocks = in_dim / 32u;
    __shared__ float warp_partial[8][8];
    float acc[8];
    #pragma unroll
    for (unsigned int c = 0; c < cols; ++c) acc[c] = 0.0f;

    unsigned int iqs = (tid & 1u) * 2u;
    for (unsigned int block = tid >> 1u; block < row_blocks; block += (blockDim.x >> 1u)) {
        const unsigned char* q8_bp = q8_input + (row * row_blocks + block) * 36u;
#include "../kernels/q4_q8_half_block_load.cuh"

        #pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc[c] += antfly_q4_0_q8_1_partial_mmvq2(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
            }
        }
    }
    antfly_store_q4_0_cols_warp_sum_warps<8u, 8u>(dst, row, out_dim, col_tile, acc, &warp_partial[0][0], tid, lane, warp);
}
// tile-codegen:end quant_cuda.qkv_q8_1.1 family

// tile-codegen:begin quant_cuda.q4_0_projections.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_0_qkv_nobias_f32_tile8(ANTFLY_CUDA_QUANT_QKV_PARAMS) {
    antfly_q4_0_qkv_projection_impl<8u, 8u>(dst_q, dst_k, dst_v, input, weight_q, weight_k, weight_v, rows, in_dim, q_out_dim, kv_out_dim);
}
// tile-codegen:end quant_cuda.q4_0_projections.7 family

// tile-codegen:begin projection.direct.21 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_k_qkv_nobias_f32_tiled(ANTFLY_CUDA_QUANT_QKV_PARAMS) {
    unsigned int q_plane = rows * q_out_dim;
    unsigned int kv_plane = rows * kv_out_dim;
    unsigned int total = q_plane + kv_plane * 2u;
    unsigned int global = blockIdx.x;
    if (global >= total) return;

    const unsigned char* weight;
    float* dst;
    unsigned int out_dim;
    unsigned int local;
    if (global < q_plane) {
        weight = weight_q;
        dst = dst_q;
        out_dim = q_out_dim;
        local = global;
    } else if (global < q_plane + kv_plane) {
        weight = weight_k;
        dst = dst_k;
        out_dim = kv_out_dim;
        local = global - q_plane;
    } else {
        weight = weight_v;
        dst = dst_v;
        out_dim = kv_out_dim;
        local = global - q_plane - kv_plane;
    }

    unsigned int row = local / out_dim;
    unsigned int col = local - row * out_dim;
    unsigned int row_blocks = in_dim / 256u;
    unsigned int tid = threadIdx.x;
    __shared__ float partial[256];
    float acc = 0.0f;
    if (tid < 256u) {
        for (unsigned int block = 0; block < row_blocks; ++block) {
            const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
            acc += input[row * in_dim + block * 256u + tid] * antfly_q4k_value(bp, tid);
        }
        partial[tid] = acc;
    }
    __syncthreads();
        for (unsigned int stride = 256u >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            partial[tid] += partial[tid + stride];
        }
        __syncthreads();
    }

    if (tid == 0u) dst[local] = partial[0];
}
// tile-codegen:end projection.direct.21 family

// tile-codegen:begin projection.direct.22 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_q4_k_q4_k_f32_qkv_nobias_tiled(ANTFLY_CUDA_LINEAR_Q4_K_Q4_K_F32_QKV_NOBIAS_TILED_PARAMS) {
    unsigned int q_plane = rows * q_out_dim;
    unsigned int kv_plane = rows * kv_out_dim;
    unsigned int total = q_plane + kv_plane * 2u;
    unsigned int global = blockIdx.x;
    if (global >= total) return;

    const unsigned char* qweight = weight_q;
    const unsigned char* kweight = weight_k;
    const float* vweight = weight_v;
    float* dst;
    unsigned int out_dim;
    unsigned int local;
    unsigned int projection;
    if (global < q_plane) {
        dst = dst_q;
        out_dim = q_out_dim;
        local = global;
        projection = 0u;
    } else if (global < q_plane + kv_plane) {
        dst = dst_k;
        out_dim = kv_out_dim;
        local = global - q_plane;
        projection = 1u;
    } else {
        dst = dst_v;
        out_dim = kv_out_dim;
        local = global - q_plane - kv_plane;
        projection = 2u;
    }

    unsigned int row = local / out_dim;
    unsigned int col = local - row * out_dim;
    unsigned int row_blocks = in_dim / 256u;
    unsigned int tid = threadIdx.x;
    __shared__ float partial[256];
    float acc = 0.0f;
    if (projection == 2u) {
        for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
            acc += input[row * in_dim + i] * vweight[col * in_dim + i];
        }
    } else if (tid < 256u) {
        const unsigned char* weight = projection == 0u ? qweight : kweight;
        for (unsigned int block = 0; block < row_blocks; ++block) {
            const unsigned char* bp = weight + (col * row_blocks + block) * 144u;
            acc += input[row * in_dim + block * 256u + tid] * antfly_q4k_value(bp, tid);
        }
    }
    partial[tid] = acc;
    __syncthreads();
        for (unsigned int stride = 256u >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            partial[tid] += partial[tid + stride];
        }
        __syncthreads();
    }

    if (tid == 0u) dst[local] = partial[0];
}

// tile-codegen:end projection.direct.22 family

template<unsigned int Format, typename Index>
__device__ __forceinline__ void antfly_embedding_quant_impl(
    float* dst, const unsigned char* weight, const Index* ids,
    unsigned int total, unsigned int dim, float scale)
{
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = total * dim;
    if (idx >= count) return;
    unsigned int out_row = idx / dim;
    unsigned int col = idx - out_row * dim;
    unsigned long long src_row = sizeof(Index) == 4 ? (unsigned long long)((unsigned int)ids[out_row]) : (unsigned long long)ids[out_row];
    const unsigned int values = Format < 2u ? 256u : 32u;
    const unsigned long long bytes = Format == 0u ? 144ull : Format == 1u ? 210ull : Format == 2u ? 34ull : 18ull;
    unsigned int row_blocks = dim / values;
    unsigned int block = col / values;
    unsigned int lane = col - block * values;
    const unsigned char* bp = weight + (src_row * row_blocks + block) * bytes;
    float value;
    if (Format == 0u) value = antfly_q4k_value(bp, lane);
    else if (Format == 1u) value = antfly_q6k_value(bp, lane);
    else if (Format == 2u) value = antfly_q8_0_value(bp, lane);
    else value = antfly_q4_0_value_nibble(bp, 2u + (lane & 15u), lane >> 4u);
    dst[idx] = value * scale;
}

// tile-codegen:begin quant_cuda.embedding.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_embedding_lookup_q4_k_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_Q4_K_F32_PARAMS) {
    antfly_embedding_quant_impl<0u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_q6_k_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_Q4_K_F32_PARAMS) {
    antfly_embedding_quant_impl<1u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_q8_0_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_Q4_K_F32_PARAMS) {
    antfly_embedding_quant_impl<2u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_q4_0_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_Q4_K_F32_PARAMS) {
    antfly_embedding_quant_impl<3u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_i32_q4_k_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_I32_Q4_K_F32_PARAMS) {
    antfly_embedding_quant_impl<0u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_i32_q6_k_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_I32_Q4_K_F32_PARAMS) {
    antfly_embedding_quant_impl<1u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_add_weighted_i32_q6_k_f32(
    float* dst,
    const unsigned char* weight,
    const int* ids,
    const float* rhs,
    unsigned int total,
    unsigned int dim,
    float lhs_scale,
    float rhs_scale
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int count = total * dim;
    if (idx >= count) return;
    unsigned int out_row = idx / dim;
    unsigned int col = idx - out_row * dim;
    unsigned long long src_row = (unsigned long long)((unsigned int)ids[out_row]);
    unsigned int row_blocks = dim / 256u;
    unsigned int block = col / 256u;
    unsigned int value_index = col - block * 256u;
    const unsigned char* bp = weight + (src_row * row_blocks + block) * 210ull;
    dst[idx] = antfly_q6k_value(bp, value_index) * lhs_scale + rhs[idx] * rhs_scale;
}
// tile-codegen:end quant_cuda.embedding.0 family

// tile-codegen:begin normalization.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_rms_norm_add_weighted_embedding_i32_q6_k_f32(ANTFLY_CUDA_RMS_NORM_ADD_WEIGHTED_EMBEDDING_I32_Q6_K_F32_PARAMS) {
    unsigned int group_row = blockIdx.x;
    unsigned int rows = total * num_groups;
    if (group_row >= rows) return;
    unsigned int tid = threadIdx.x;
    unsigned int token_row = group_row / num_groups;
    unsigned int group = group_row - token_row * num_groups;
    unsigned int base = token_row * embedding_dim + group * group_dim;
    __shared__ float partial[256];
    float norm_scale = antfly_row_rms_tree_inverse(group_dim, eps, partial,
        [&](unsigned i) { return input[base + i]; });
    unsigned long long src_row = (unsigned long long)((unsigned int)ids[token_row]);
    unsigned int row_blocks = embedding_dim / 256u;
    for (unsigned int i = tid; i < group_dim; i += blockDim.x) {
        unsigned int col = group * group_dim + i;
        unsigned int block = col / 256u;
        unsigned int value_index = col - block * 256u;
        const unsigned char* bp = embedding_weight + (src_row * row_blocks + block) * 210ull;
        unsigned int idx = base + i;
        float token_value = antfly_q6k_value(bp, value_index);
        float normed_value = input[idx] * norm_scale * norm_weight[i];
        dst[idx] = token_value * lhs_scale + normed_value * rhs_scale;
    }
}
// tile-codegen:end normalization.direct.0 family

// tile-codegen:begin quant_cuda.embedding.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_embedding_lookup_i32_q8_0_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_I32_Q4_K_F32_PARAMS) {
    antfly_embedding_quant_impl<2u>(dst, weight, ids, total, dim, scale);
}

extern "C" __global__ void antfly_embedding_lookup_i32_q4_0_f32(ANTFLY_CUDA_EMBEDDING_LOOKUP_I32_Q4_K_F32_PARAMS) {
    antfly_embedding_quant_impl<3u>(dst, weight, ids, total, dim, scale);
}
// tile-codegen:end quant_cuda.embedding.1 family

// tile-codegen:begin attention.relative_helpers.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
__device__ __forceinline__ bool antfly_relative_attention_key_valid_f32(
    const long long* mask,
    const float* attn_bias,
    unsigned int use_bias,
    unsigned int b,
    unsigned int head,
    unsigned int qi,
    unsigned int ki,
    unsigned int seq_len,
    unsigned int num_heads
) {
    if (use_bias != 0u) {
        unsigned int bias_idx = ((b * num_heads + head) * seq_len + qi) * seq_len + ki;
        return attn_bias[bias_idx] >= -1.0e8f;
    }
    return mask[b * seq_len + ki] != 0ll;
}

__device__ __forceinline__ float antfly_relative_attention_score_f32(
    const float* q,
    const float* k,
    const float* q_r,
    const float* k_r,
    unsigned int b,
    unsigned int qi,
    unsigned int ki,
    unsigned int head,
    unsigned int seq_len,
    unsigned int num_heads,
    unsigned int head_dim
) {
    unsigned int hidden = num_heads * head_dim;
    unsigned int head_off = head * head_dim;
    unsigned int q_base = (b * seq_len + qi) * hidden + head_off;
    unsigned int k_base = (b * seq_len + ki) * hidden + head_off;
    unsigned int rel_base = (qi + seq_len - 1u - ki) * hidden + head_off;
    float score = 0.0f;
    for (unsigned int d = 0; d < head_dim; ++d) {
        float qd = q[q_base + d];
        float kd = k[k_base + d];
score += qd * kd + qd * k_r[rel_base + d] + q_r[rel_base + d] * kd;

    }
    return score * rsqrtf((float)head_dim * 3.0f);
}
// tile-codegen:end attention.relative_helpers.0 family

// One block owns one (batch, head, query) row. Scores are computed once per
// key and shared by every output channel; the legacy kernel recomputed all
// three DeBERTa dot products twice for every channel.
// tile-codegen:begin attention.direct.20 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_attention_f32(ANTFLY_CUDA_DEBERTA_ATTENTION_F32_PARAMS) {
    unsigned int row = blockIdx.x;
    unsigned int qi = row % seq_len;
    unsigned int tmp = row / seq_len;
    unsigned int head = tmp % num_heads;
    unsigned int b = tmp / num_heads;
    if (b >= batch) return;

    extern __shared__ float scratch[];
    float* scores = scratch;
    float* reduction = scores + seq_len;
    unsigned int tid = threadIdx.x;

    float local_max = -3.402823466e+38f;
    for (unsigned int ki = tid; ki < seq_len; ki += blockDim.x) {
        if (antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) {
            float score = antfly_relative_attention_score_f32(q, k, q_r, k_r, b, qi, ki, head, seq_len, num_heads, head_dim);
            scores[ki] = score;

            local_max = fmaxf(local_max, score);
        } else {
            scores[ki] = -3.402823466e+38f;

        }
    }
    reduction[tid] = local_max;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reduction[tid] = fmaxf(reduction[tid], reduction[tid + stride]);
        }
        __syncthreads();
    }
    const float row_max = reduction[0];
    __syncthreads();

    float local_sum = 0.0f;
    for (unsigned int ki = tid; ki < seq_len; ki += blockDim.x) {
        if (antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) {
            float e = expf(scores[ki] - row_max);
            scores[ki] = e;
            local_sum += e;
        } else {
            scores[ki] = 0.0f;
        }
    }
    reduction[tid] = local_sum;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reduction[tid] += reduction[tid + stride];
        }
        __syncthreads();
    }

    float denom = reduction[0];
    __syncthreads();

    unsigned int hidden = num_heads * head_dim;
    unsigned int head_off = head * head_dim;
    for (unsigned int d = tid; d < head_dim; d += blockDim.x) {
        float acc = 0.0f;
        for (unsigned int ki = 0; ki < seq_len; ++ki) {
            acc += scores[ki] * v[(b * seq_len + ki) * hidden + head_off + d];
        }
        dst[(b * seq_len + qi) * hidden + head_off + d] = denom > 0.0f ? acc / denom : 0.0f;
    }
}
// tile-codegen:end attention.direct.20 family

// Training kernels intentionally use FP32 state.  They share the inference
// stream, so graph outputs, accumulated gradients, clipping and AdamW updates
// remain ordered without host synchronization between operations.
// tile-codegen:begin training.direct.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_training_accumulate_f32(
    float* accum,
    const float* grad,
    unsigned int count,
    float scale,
    unsigned int first
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    float value = grad[i] * scale;
    accum[i] = first ? value : accum[i] + value;
}
// tile-codegen:end training.direct.0 family

// tile-codegen:begin training.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_training_adamw_f32(ANTFLY_CUDA_TRAIN_ADAMW_PARAMS) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    float g = grad[i] * grad_scale;
    float next_m = beta1 * m[i] + (1.0f - beta1) * g;
    float next_v = beta2 * v[i] + (1.0f - beta2) * g * g;
    m[i] = next_m;
    v[i] = next_v;
    float m_hat = next_m / bias_correction1;
    float v_hat = next_v / bias_correction2;
    float w = weight[i];
    weight[i] = w - lr * (m_hat / (sqrtf(v_hat) + eps) + weight_decay * w);
}
// tile-codegen:end training.direct.1 family

// tile-codegen:begin training.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_training_sum_squares_f32(
    float* output,
    const float* input,
    unsigned int count
) {
    __shared__ float partial[256];
    // Training uses this sum to derive the global clipping scale.  A
    // multi-block atomic reduction makes the add order scheduler-dependent;
    // tiny differences then compound across AdamW steps.  One block owns the
    // whole tensor and reduces fixed per-thread grid-stride sums in a fixed
    // tree.  Successive tensor launches share the same stream, so the final
    // output accumulation is ordered as well.
    float value = 0.0f;
    for (unsigned int i = threadIdx.x; i < count; i += blockDim.x) {
        float x = input[i];
        value += x * x;
    }
    partial[threadIdx.x] = value;
    __syncthreads();
        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (threadIdx.x < stride) {
            partial[threadIdx.x] += partial[threadIdx.x + stride];
        }
        __syncthreads();
    }

    if (threadIdx.x == 0u) output[0] += partial[0];
}
// tile-codegen:end training.direct.2 family

// tile-codegen:begin training.direct.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_masked_bce_accumulate_f32(
    float* accum,
    const float* logits,
    const float* labels,
    const float* mask,
    unsigned int count,
    float positive_weight,
    float negative_weight
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= count) return;
    float m = mask[idx];
    if (m == 0.0f) return;
    float logit = logits[idx];
    float label = labels[idx];
    float label_weight = label * positive_weight + (1.0f - label) * negative_weight;
    float bce = fmaxf(logit, 0.0f) - label * logit + log1pf(expf(-fabsf(logit)));
    atomicAdd(accum, bce * label_weight * m);
    atomicAdd(accum + 1, label_weight * m);
}
// tile-codegen:end training.direct.3 family

// tile-codegen:begin training.direct.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_masked_bce_finalize_f32(
    float* accum,
    float eps,
    unsigned int mean_reduction
) {
    if (blockIdx.x == 0 && threadIdx.x == 0 && mean_reduction) {
        accum[0] /= accum[1] + eps;
    }
}
// tile-codegen:end training.direct.4 family

// tile-codegen:begin training.direct.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_masked_bce_backward_f32(ANTFLY_CUDA_MASKED_BCE_BACKWARD_F32_PARAMS) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= count) return;
    float m = mask[idx];
    if (m == 0.0f) {
        output[idx] = 0.0f;
        return;
    }
    float label = labels[idx];
    float label_weight = label * positive_weight + (1.0f - label) * negative_weight;
    float sigmoid = 1.0f / (1.0f + expf(-logits[idx]));
    float scale = upstream[0];
    if (mean_reduction) scale /= accum[1] + eps;
    output[idx] = scale * label_weight * m * (sigmoid - label);
}
// tile-codegen:end training.direct.5 family

// tile-codegen:begin tensor.layout.direct.17 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_reduce_f32(
    float* output,
    const float* input,
    unsigned int input_count,
    unsigned int output_count,
    unsigned int dim0,
    unsigned int dim1,
    unsigned int dim2,
    unsigned int dim3,
    unsigned int dim4,
    unsigned int dim5,
    unsigned int dim6,
    unsigned int dim7,
    unsigned int rank,
    unsigned int reduce_mask,
    unsigned int mode,
    unsigned int reduce_count
) {
    unsigned int out_idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (out_idx >= output_count) return;
    unsigned int dims[8] = {dim0, dim1, dim2, dim3, dim4, dim5, dim6, dim7};
    // Max has an infinite identity, including an all-negative-infinity row.
    float acc = mode == 1u ? -__int_as_float(0x7f800000) : 0.0f;
    // A contiguous set of reduced axes is a logical [outer, reduce, inner]
    // tensor. Decode the output coordinate once, rather than doing rank-many
    // integer divisions for every input value. Preserve the serial FP32 sum
    // order so this indexing optimization does not change training numerics.
    unsigned int first = rank, last = 0u;
    for (unsigned int d = 0; d < rank; ++d) {
        if ((reduce_mask & (1u << d)) != 0u) {
            first = min(first, d);
            last = d;
        }
    }
    bool contiguous = first < rank;
    for (unsigned int d = first; d <= last && d < rank; ++d)
        contiguous = contiguous && ((reduce_mask & (1u << d)) != 0u);
    if (contiguous) {
        unsigned int inner = 1u;
        for (unsigned int d = last + 1u; d < rank; ++d) inner *= dims[d];
        unsigned int base = (out_idx / inner) * reduce_count * inner + out_idx % inner;
        for (unsigned int r = 0; r < reduce_count; ++r) {
            float value = input[base + r * inner];
            acc = mode == 1u ? fmaxf(acc, value) : acc + value;
        }
        if (mode == 2u && reduce_count != 0u) acc /= (float)reduce_count;
        output[out_idx] = acc;
        return;
    }
    for (unsigned int reduced_idx = 0; reduced_idx < reduce_count; ++reduced_idx) {
        unsigned int output_remaining = out_idx;
        unsigned int reduced_remaining = reduced_idx;
        unsigned int input_idx = 0u;
        unsigned int input_stride = 1u;
        for (int d = (int)rank - 1; d >= 0; --d) {
            unsigned int coord;
            if ((reduce_mask & (1u << d)) != 0u) {
                coord = reduced_remaining % dims[d];
                reduced_remaining /= dims[d];
            } else {
                coord = output_remaining % dims[d];
                output_remaining /= dims[d];
            }
            input_idx += coord * input_stride;
            input_stride *= dims[d];
        }
        if (input_idx >= input_count) continue;
        float value = input[input_idx];
        acc = mode == 1u ? fmaxf(acc, value) : acc + value;
    }
    if (mode == 2u && reduce_count != 0u) acc /= (float)reduce_count;
    output[out_idx] = acc;
}
// tile-codegen:end tensor.layout.direct.17 family

// tile-codegen:begin tensor.layout.direct.18 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_broadcast_f32(
    float* output,
    const float* input,
    unsigned int output_count,
    unsigned int in0, unsigned int in1, unsigned int in2, unsigned int in3,
    unsigned int in4, unsigned int in5, unsigned int in6, unsigned int in7,
    unsigned int out0, unsigned int out1, unsigned int out2, unsigned int out3,
    unsigned int out4, unsigned int out5, unsigned int out6, unsigned int out7,
    unsigned int axis0, unsigned int axis1, unsigned int axis2, unsigned int axis3,
    unsigned int axis4, unsigned int axis5, unsigned int axis6, unsigned int axis7,
    unsigned int input_rank,
    unsigned int output_rank
) {
    unsigned int out_idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (out_idx >= output_count) return;
    unsigned int input_dims[8] = {in0, in1, in2, in3, in4, in5, in6, in7};
    unsigned int output_dims[8] = {out0, out1, out2, out3, out4, out5, out6, out7};
    unsigned int axes[8] = {axis0, axis1, axis2, axis3, axis4, axis5, axis6, axis7};
    unsigned int input_flat = 0u;
    for (unsigned int in_d = 0; in_d < input_rank; ++in_d) {
        unsigned int axis = axes[in_d];
        unsigned int stride = 1u;
        for (unsigned int d = axis + 1u; d < output_rank; ++d) stride *= output_dims[d];
        unsigned int coord = (out_idx / stride) % output_dims[axis];
        if (input_dims[in_d] == 1u) coord = 0u;
        else coord %= input_dims[in_d];
        input_flat = input_flat * input_dims[in_d] + coord;
    }
    output[out_idx] = input[input_flat];
}
// tile-codegen:end tensor.layout.direct.18 family

// tile-codegen:begin training.direct.6 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_layer_norm_backward_f32(ANTFLY_CUDA_LAYER_NORM_BACKWARD_PARAMS) {
    unsigned int row = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int input_count = rows * dim;
    if (row >= rows) return;
    unsigned int base = row * dim;
    float mean = 0.0f;
    for (unsigned int j = 0; j < dim; ++j) mean += input[base + j];
    mean /= (float)dim;
    float variance = 0.0f;
    for (unsigned int j = 0; j < dim; ++j) {
        float centered = input[base + j] - mean;
        variance += centered * centered;
    }
    float inv = rsqrtf(variance / (float)dim + eps);
    float sum_dxhat = 0.0f;
    float sum_dxhat_xhat = 0.0f;
    for (unsigned int d = 0; d < dim; ++d) {
        float dxhat = d_y[base + d] * gamma[d];
        float xhat = (input[base + d] - mean) * inv;
        sum_dxhat += dxhat;
        sum_dxhat_xhat += dxhat * xhat;
    }
    for (unsigned int d = 0; d < dim; ++d) {
        float xhat = (input[base + d] - mean) * inv;
        float dxhat = d_y[base + d] * gamma[d];
        output[base + d] = inv * (dxhat - (sum_dxhat + xhat * sum_dxhat_xhat) / (float)dim);
        atomicAdd(output + input_count + d, d_y[base + d] * xhat);
        atomicAdd(output + input_count + dim + d, d_y[base + d]);
    }
}
// tile-codegen:end training.direct.6 family

// tile-codegen:begin elementwise.direct.15 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_softmax_f32(ANTFLY_CUDA_PRIMITIVE_SOFTMAX_PARAMS) {
    unsigned int row = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int rows = count / last_dim;
    if (row >= rows) return;
    unsigned int row_base = row * last_dim;
    float row_max = -3.402823466e+38f;
    for (unsigned int d = 0; d < last_dim; ++d) row_max = fmaxf(row_max, input[row_base + d]);
    float sum = 0.0f;
    for (unsigned int d = 0; d < last_dim; ++d) sum += expf(input[row_base + d] - row_max);
    for (unsigned int d = 0; d < last_dim; ++d) {
        unsigned int idx = row_base + d;
        output[idx] = log_softmax ? input[idx] - row_max - logf(sum) : expf(input[idx] - row_max) / sum;
    }
}
// tile-codegen:end elementwise.direct.15 family

// One block per selected (row, token) pair. Parallel reductions across the
// vocabulary avoid both the full log-softmax output and the one-thread-per-row
// serial scan used by the generic primitive.
// tile-codegen:begin elementwise.direct.16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_selected_token_logprobs_f32(
    float* output,
    const float* logits,
    const unsigned int* row_indices,
    const unsigned int* token_ids,
    unsigned int selected_count,
    unsigned int rows,
    unsigned int vocab_size
) {
    unsigned int selected = blockIdx.x;
    if (selected >= selected_count) return;
    unsigned int row = row_indices[selected];
    unsigned int token = token_ids[selected];
    if (row >= rows || token >= vocab_size) return;
    const float* row_logits = logits + (size_t)row * vocab_size;

    __shared__ float reduction[256];
    float local_max = -3.402823466e+38f;
    for (unsigned int col = threadIdx.x; col < vocab_size; col += blockDim.x) {
        local_max = fmaxf(local_max, row_logits[col]);
    }
    reduction[threadIdx.x] = local_max;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (threadIdx.x < stride) {
            reduction[threadIdx.x] = fmaxf(reduction[threadIdx.x], reduction[threadIdx.x + stride]);
        }
        __syncthreads();
    }
    const float row_max = reduction[0];
    __syncthreads();


    float local_sum = 0.0f;
    for (unsigned int col = threadIdx.x; col < vocab_size; col += blockDim.x) {
        local_sum += expf(row_logits[col] - row_max);
    }
    reduction[threadIdx.x] = local_sum;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (threadIdx.x < stride) {
            reduction[threadIdx.x] += reduction[threadIdx.x + stride];
        }
        __syncthreads();
    }


    if (threadIdx.x == 0) output[selected] = row_logits[token] - row_max - logf(reduction[0]);
}
// tile-codegen:end elementwise.direct.16 family

template<unsigned int Format, typename Storage>
__device__ __forceinline__ void antfly_primitive_gather_impl(
    float* output,
    const Storage* input,
    const float* indices,
    unsigned int output_count,
    unsigned int index_count,
    unsigned int axis_extent,
    unsigned int suffix_size
) {
#include "../kernels/primitive_gather.cuh"
}

template<unsigned int Format, typename Storage, typename Index>
__device__ __forceinline__ void antfly_primitive_gather_integer_impl(float* output, const Storage* input, const Index* indices, unsigned int output_count, unsigned int index_count, unsigned int axis_extent, unsigned int suffix_size) {
#define ANTFLY_PRIMITIVE_INTEGER_INDICES
#include "../kernels/primitive_gather.cuh"
#undef ANTFLY_PRIMITIVE_INTEGER_INDICES
}

// tile-codegen:begin tensor.layout.direct.19 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_gather_f32(ANTFLY_CUDA_PRIMITIVE_GATHER_PARAMS) {
    antfly_primitive_gather_impl<0u>(output, input, indices, output_count, index_count, axis_extent, suffix_size);
}
// tile-codegen:end tensor.layout.direct.19 family

// tile-codegen:begin tensor.layout.direct.20 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_gather_bf16_f32(ANTFLY_CUDA_PRIMITIVE_GATHER_BF16_PARAMS) {
    antfly_primitive_gather_impl<1u>(output, input, indices, output_count, index_count, axis_extent, suffix_size);
}
// tile-codegen:end tensor.layout.direct.20 family

// tile-codegen:begin tensor.layout.direct.21 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_gather_f32_i32(ANTFLY_CUDA_PRIMITIVE_GATHER_I32_PARAMS) {
    antfly_primitive_gather_integer_impl<0u, float, int>(output, input, indices, output_count, index_count, axis_extent, suffix_size);
}
// tile-codegen:end tensor.layout.direct.21 family

// tile-codegen:begin tensor.layout.direct.22 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_gather_f32_i64(ANTFLY_CUDA_PRIMITIVE_GATHER_I64_PARAMS) {
    antfly_primitive_gather_integer_impl<0u, float, long long>(output, input, indices, output_count, index_count, axis_extent, suffix_size);
}
// tile-codegen:end tensor.layout.direct.22 family

// tile-codegen:begin tensor.layout.direct.23 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_gather_bf16_f32_i32(ANTFLY_CUDA_PRIMITIVE_GATHER_BF16_I32_PARAMS) {
    antfly_primitive_gather_integer_impl<1u, unsigned short, int>(output, input, indices, output_count, index_count, axis_extent, suffix_size);
}
// tile-codegen:end tensor.layout.direct.23 family

// tile-codegen:begin tensor.layout.direct.24 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_gather_bf16_f32_i64(ANTFLY_CUDA_PRIMITIVE_GATHER_BF16_I64_PARAMS) {
    antfly_primitive_gather_integer_impl<1u, unsigned short, long long>(output, input, indices, output_count, index_count, axis_extent, suffix_size);
}
// tile-codegen:end tensor.layout.direct.24 family

template<typename Index>
__device__ __forceinline__ void antfly_primitive_scatter_add_axis0_integer_impl(float* output, const float* input, const Index* indices, unsigned int rows, unsigned int cols, unsigned int output_rows) {
#define ANTFLY_PRIMITIVE_INTEGER_INDICES
#include "../kernels/primitive_scatter.cuh"
#undef ANTFLY_PRIMITIVE_INTEGER_INDICES
}

// tile-codegen:begin tensor.layout.direct.25 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_scatter_add_axis0_f32(ANTFLY_CUDA_PRIMITIVE_SCATTER_PARAMS) {
#include "../kernels/primitive_scatter.cuh"
}
// tile-codegen:end tensor.layout.direct.25 family

// tile-codegen:begin tensor.layout.direct.26 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_scatter_add_axis0_f32_i32(ANTFLY_CUDA_PRIMITIVE_SCATTER_I32_PARAMS) {
    antfly_primitive_scatter_add_axis0_integer_impl<int>(output, input, indices, rows, cols, output_rows);
}
// tile-codegen:end tensor.layout.direct.26 family

// tile-codegen:begin tensor.layout.direct.27 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_scatter_add_axis0_f32_i64(ANTFLY_CUDA_PRIMITIVE_SCATTER_I64_PARAMS) {
    antfly_primitive_scatter_add_axis0_integer_impl<long long>(output, input, indices, rows, cols, output_rows);
}
// tile-codegen:end tensor.layout.direct.27 family

// tile-codegen:begin tensor.layout.direct.28 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_transpose_f32(
    float* output,
    const float* input,
    unsigned int count,
    unsigned int rank,
    unsigned int d0, unsigned int d1, unsigned int d2, unsigned int d3,
    unsigned int d4, unsigned int d5, unsigned int d6, unsigned int d7,
    unsigned int p0, unsigned int p1, unsigned int p2, unsigned int p3,
    unsigned int p4, unsigned int p5, unsigned int p6, unsigned int p7
) {
    unsigned int out_idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (out_idx >= count) return;
    unsigned int dims[8] = { d0, d1, d2, d3, d4, d5, d6, d7 };
    unsigned int perm[8] = { p0, p1, p2, p3, p4, p5, p6, p7 };
    unsigned int input_strides[8];
    unsigned int stride = 1u;
    for (int d = (int)rank - 1; d >= 0; --d) {
        input_strides[d] = stride;
        stride *= dims[d];
    }
    unsigned int remaining = out_idx;
    unsigned int input_idx = 0u;
    for (int out_d = (int)rank - 1; out_d >= 0; --out_d) {
        unsigned int input_axis = perm[out_d];
        unsigned int coord = remaining % dims[input_axis];
        remaining /= dims[input_axis];
        input_idx += coord * input_strides[input_axis];
    }
    output[out_idx] = input[input_idx];
}
// tile-codegen:end tensor.layout.direct.28 family

// Coalesced rank-2 transpose. A 256-thread block covers one 32x32 tile in
// four 32x8 strips; the padded shared-memory stride avoids bank conflicts.
// tile-codegen:begin tensor.layout.direct.29 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_transpose_2d_f32(
    float* output,
    const float* input,
    unsigned int rows,
    unsigned int cols,
    unsigned int tile_cols
) {
    __shared__ float tile[32][33];
    unsigned int tx = threadIdx.x & 31u, ty = threadIdx.x >> 5u;
    unsigned int tile_x = blockIdx.x % tile_cols, tile_y = blockIdx.x / tile_cols;
    unsigned int base = 0u;
    unsigned int input_x = tile_x * 32u + tx;
    unsigned int input_y = tile_y * 32u + ty;
    #pragma unroll
    for (unsigned int offset = 0u; offset < 32u; offset += 8u) {
        if (input_x < cols && input_y + offset < rows)
            tile[ty + offset][tx] = input[base + (input_y + offset) * cols + input_x];
    }
    __syncthreads();
    unsigned int output_x = tile_y * 32u + tx;
    unsigned int output_y = tile_x * 32u + ty;
    #pragma unroll
    for (unsigned int offset = 0u; offset < 32u; offset += 8u) {
        if (output_x < rows && output_y + offset < cols)
            output[base + (output_y + offset) * rows + output_x] = tile[tx][ty + offset];
    }
}
// tile-codegen:end tensor.layout.direct.29 family

// tile-codegen:begin tensor.layout.direct.30 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_concat_f32(
    float* output,
    const float* a,
    const float* b,
    unsigned int output_count,
    unsigned int a_axis,
    unsigned int b_axis,
    unsigned int inner
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= output_count) return;
    unsigned int inner_coord = idx % inner;
    unsigned int outer_axis = idx / inner;
    unsigned int output_axis = a_axis + b_axis;
    unsigned int axis_coord = outer_axis % output_axis;
    unsigned int outer = outer_axis / output_axis;
    if (axis_coord < a_axis) {
        output[idx] = a[(outer * a_axis + axis_coord) * inner + inner_coord];
    } else {
        unsigned int b_coord = axis_coord - a_axis;
        output[idx] = b[(outer * b_axis + b_coord) * inner + inner_coord];
    }
}
// tile-codegen:end tensor.layout.direct.30 family

// tile-codegen:begin tensor.layout.direct.31 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_primitive_slice_f32(
    float* output,
    const float* input,
    unsigned int output_count,
    unsigned int rank,
    unsigned int i0, unsigned int i1, unsigned int i2, unsigned int i3,
    unsigned int i4, unsigned int i5, unsigned int i6, unsigned int i7,
    unsigned int o0, unsigned int o1, unsigned int o2, unsigned int o3,
    unsigned int o4, unsigned int o5, unsigned int o6, unsigned int o7,
    unsigned int s0, unsigned int s1, unsigned int s2, unsigned int s3,
    unsigned int s4, unsigned int s5, unsigned int s6, unsigned int s7,
    unsigned int t0, unsigned int t1, unsigned int t2, unsigned int t3,
    unsigned int t4, unsigned int t5, unsigned int t6, unsigned int t7
) {
    unsigned int out_idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (out_idx >= output_count) return;
    unsigned int input_dims[8] = { i0, i1, i2, i3, i4, i5, i6, i7 };
    unsigned int output_dims[8] = { o0, o1, o2, o3, o4, o5, o6, o7 };
    unsigned int starts[8] = { s0, s1, s2, s3, s4, s5, s6, s7 };
    unsigned int strides[8] = { t0, t1, t2, t3, t4, t5, t6, t7 };
    unsigned int coords[8] = { 0u, 0u, 0u, 0u, 0u, 0u, 0u, 0u };
    unsigned int remaining = out_idx;
    for (int d = (int)rank - 1; d >= 0; --d) {
        coords[d] = remaining % output_dims[d];
        remaining /= output_dims[d];
    }
    unsigned int input_idx = 0u;
    for (unsigned int d = 0; d < rank; ++d) {
        unsigned int input_coord = starts[d] + coords[d] * strides[d];
        input_idx = input_idx * input_dims[d] + input_coord;
    }
    output[out_idx] = input[input_idx];
}
// tile-codegen:end tensor.layout.direct.31 family



// tile-codegen:begin attention.relative_helpers.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
__device__ __forceinline__ float antfly_attention_probability_vjp_dot_f32(
    const float* v,
    const float* d_out,
    unsigned int b,
    unsigned int qi,
    unsigned int ki,
    unsigned int head,
    unsigned int seq_len,
    unsigned int num_heads,
    unsigned int head_dim
) {
    unsigned int hidden = num_heads * head_dim;
    unsigned int head_off = head * head_dim;
    unsigned int out_base = (b * seq_len + qi) * hidden + head_off;
    unsigned int v_base = (b * seq_len + ki) * hidden + head_off;
    float value = 0.0f;
    for (unsigned int d = 0; d < head_dim; ++d) {
        value += d_out[out_base + d] * v[v_base + d];

    }

    return value;
}
// tile-codegen:end attention.relative_helpers.1 family



// Compute softmax probabilities and d(score) once per attention pair. One
// block owns a complete (batch, head, query) row, so reductions stay local and
// deterministic while every packed-gradient output can reuse the result.
// tile-codegen:begin training.direct.7 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_attention_backward_scores_f32(ANTFLY_CUDA_DEBERTA_ATTENTION_BACKWARD_SCORES_F32_PARAMS) {
    unsigned int row = blockIdx.x;
    unsigned int qi = row % seq_len;
    unsigned int tmp = row / seq_len;
    unsigned int head = tmp % num_heads;
    unsigned int b = tmp / num_heads;
    if (b >= batch) return;

    extern __shared__ float scratch[];
    float* scores = scratch;
    float* d_probability = scores + seq_len;
    float* reduction = d_probability + seq_len;
    unsigned int tid = threadIdx.x;

    float local_max = -3.402823466e+38f;
    for (unsigned int ki = tid; ki < seq_len; ki += blockDim.x) {
        if (antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) {
            float score = antfly_relative_attention_score_f32(q, k, q_r, k_r, b, qi, ki, head, seq_len, num_heads, head_dim);
            scores[ki] = score;
            d_probability[ki] = antfly_attention_probability_vjp_dot_f32(v, d_out, b, qi, ki, head, seq_len, num_heads, head_dim);

            local_max = fmaxf(local_max, score);
        } else {
            scores[ki] = -3.402823466e+38f;
            d_probability[ki] = 0.0f;

        }
    }
    reduction[tid] = local_max;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reduction[tid] = fmaxf(reduction[tid], reduction[tid + stride]);
        }
        __syncthreads();
    }
    const float row_max = reduction[0];
    __syncthreads();

    float local_sum = 0.0f;
    for (unsigned int ki = tid; ki < seq_len; ki += blockDim.x) {
        if (antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) {
            float e = expf(scores[ki] - row_max);
            scores[ki] = e;
            local_sum += e;
        }
    }
    reduction[tid] = local_sum;
    __syncthreads();
    for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reduction[tid] += reduction[tid + stride];
        }
        __syncthreads();
    }

    float denominator = reduction[0];
    __syncthreads();

    float local_weighted_dp = 0.0f;
    for (unsigned int ki = tid; ki < seq_len; ki += blockDim.x) {
        if (antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) local_weighted_dp += scores[ki] * d_probability[ki];
    }
    reduction[tid] = local_weighted_dp;
    __syncthreads();
        for (unsigned int stride = blockDim.x >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reduction[tid] += reduction[tid + stride];
        }
        __syncthreads();
    }

    float dot_p_dp = denominator > 0.0f ? reduction[0] / denominator : 0.0f;
    unsigned int pair_base = row * seq_len;
    for (unsigned int ki = tid; ki < seq_len; ki += blockDim.x) {
        float probability = (denominator > 0.0f && antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) ? scores[ki] / denominator : 0.0f;
        probabilities[pair_base + ki] = probability;
        d_scores[pair_base + ki] = probability * (d_probability[ki] - dot_p_dp);
    }
}
// tile-codegen:end training.direct.7 family

// Deterministic packed VJP. Each output element has a unique writer; the
// expensive score/softmax work above is shared by every gradient segment.
// tile-codegen:begin training.direct.8 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_attention_backward_f32(ANTFLY_CUDA_DEBERTA_ATTENTION_BACKWARD_F32_PARAMS) {
    unsigned int hidden = num_heads * head_dim;
    unsigned int token_elems = batch * seq_len * hidden;
    unsigned int rel_rows = seq_len * 2u - 1u;
    unsigned int rel_elems = rel_rows * hidden;
    unsigned int packed_elems = token_elems * 3u + rel_elems * 2u;
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= packed_elems) return;
    float scale = rsqrtf((float)head_dim * 3.0f);
    float result = 0.0f;

    if (idx < token_elems * 3u) {
        unsigned int segment = idx / token_elems;
        unsigned int local = idx - segment * token_elems;
        unsigned int d = local % head_dim;
        unsigned int tmp = local / head_dim;
        unsigned int head = tmp % num_heads;
        tmp /= num_heads;
        unsigned int pos = tmp % seq_len;
        unsigned int b = tmp / seq_len;
        unsigned int head_off = head * head_dim;

        if (segment == 0u) {
            unsigned int pair_base = ((b * num_heads + head) * seq_len + pos) * seq_len;
            for (unsigned int ki = 0; ki < seq_len; ++ki) {
                if (!antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, pos, ki, seq_len, num_heads)) continue;
                float ds = d_scores[pair_base + ki];
                unsigned int k_base = (b * seq_len + ki) * hidden + head_off;
                unsigned int rel_base = (pos + seq_len - 1u - ki) * hidden + head_off;
                result += scale * ds * (k[k_base + d] + k_r[rel_base + d]);
            }
        } else {
            unsigned int ki = pos;
            for (unsigned int qi = 0; qi < seq_len; ++qi) {
                if (!antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) continue;
                unsigned int pair_idx = ((b * num_heads + head) * seq_len + qi) * seq_len + ki;
                float p = probabilities[pair_idx];
                float ds = d_scores[pair_idx];
                if (segment == 1u) {
                    unsigned int q_base = (b * seq_len + qi) * hidden + head_off;
                    unsigned int rel_base = (qi + seq_len - 1u - ki) * hidden + head_off;
                    result += scale * ds * (q[q_base + d] + q_r[rel_base + d]);
                } else {
                    unsigned int out_base = (b * seq_len + qi) * hidden + head_off;
                    result += p * d_out[out_base + d];
                }
            }
        }
    } else {
        unsigned int rel_segment_base = token_elems * 3u;
        unsigned int rel_local = idx - rel_segment_base;
        unsigned int segment = rel_local / rel_elems;
        rel_local -= segment * rel_elems;
        unsigned int d = rel_local % head_dim;
        unsigned int tmp = rel_local / head_dim;
        unsigned int head = tmp % num_heads;
        unsigned int rel = tmp / num_heads;
        unsigned int head_off = head * head_dim;
        for (unsigned int b = 0; b < batch; ++b) {
            for (unsigned int qi = 0; qi < seq_len; ++qi) {
                int ki_signed = (int)qi + (int)seq_len - 1 - (int)rel;
                if (ki_signed < 0 || ki_signed >= (int)seq_len) continue;
                unsigned int ki = (unsigned int)ki_signed;
                if (!antfly_relative_attention_key_valid_f32(mask, attn_bias, use_bias, b, head, qi, ki, seq_len, num_heads)) continue;
                unsigned int pair_idx = ((b * num_heads + head) * seq_len + qi) * seq_len + ki;
                float ds = d_scores[pair_idx];
                unsigned int q_base = (b * seq_len + qi) * hidden + head_off;
                unsigned int k_base = (b * seq_len + ki) * hidden + head_off;
                result += scale * ds * (segment == 0u ? k[k_base + d] : q[q_base + d]);
            }
        }
    }
    dst[idx] = result;
}
// tile-codegen:end training.direct.8 family

// Fused DeBERTa-v3 disentangled attention for encoder prefill.  The legacy
// elementwise implementation above computes the same score independently for
// every output channel (head_dim times).  This kernel assigns one block to a
// (batch, head, query) tuple, forms each content/relative score exactly once,
// keeps the normalized probabilities in shared memory, then cooperatively
// applies V.  GLiNER2's 64-wide heads and <=512-token encoder inputs fit the
// fixed shared-memory tile; other shapes retain the general implementation.
// tile-codegen:begin attention.direct.21 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_attention_fused_f32(ANTFLY_CUDA_DEBERTA_ATTENTION_PARAMS) {
    constexpr unsigned int kThreads = 256u;
    constexpr unsigned int kWarps = kThreads / 32u;
    constexpr unsigned int kMaxSeq = 512u;
    if (seq_len == 0u || seq_len > kMaxSeq || blockDim.x != kThreads) return;

    const unsigned int block = blockIdx.x;
    const unsigned int qi = block % seq_len;
    const unsigned int bh = block / seq_len;
    const unsigned int head = bh % num_heads;
    const unsigned int b = bh / num_heads;
    if (b >= batch) return;

    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int hidden = num_heads * head_dim;
    const unsigned int head_off = head * head_dim;
    const unsigned int q_base = (b * seq_len + qi) * hidden + head_off;
    const float scale = rsqrtf((float)head_dim * 3.0f);

    __shared__ float probabilities[kMaxSeq];
    __shared__ float reductions[kThreads];

    // Eight warps form eight key scores at a time.  A warp spans head_dim in
    // 32-wide stripes and uses shuffle reduction, avoiding redundant score
    // computation for every V channel.
    for (unsigned int key_base = 0u; key_base < seq_len; key_base += kWarps) {
        const unsigned int ki = key_base + warp;
        if (ki < seq_len) {
            float partial = 0.0f;
            if (mask[b * seq_len + ki] != 0ll) {
                const unsigned int rel_idx = qi + seq_len - 1u - ki;
                const unsigned int k_base = (b * seq_len + ki) * hidden + head_off;
                const unsigned int rel_base = rel_idx * hidden + head_off;
                for (unsigned int j = lane; j < head_dim; j += 32u) {
                    const float q_value = q[q_base + j];
                    const float k_value = k[k_base + j];
partial += q_value * k_value;
partial += q_value * k_r[rel_base + j];
partial += q_r[rel_base + j] * k_value;

                }
            }
            partial += __shfl_down_sync(0xffffffffu, partial, 16);
            partial += __shfl_down_sync(0xffffffffu, partial, 8);
            partial += __shfl_down_sync(0xffffffffu, partial, 4);
            partial += __shfl_down_sync(0xffffffffu, partial, 2);
            partial += __shfl_down_sync(0xffffffffu, partial, 1);
            if (lane == 0u) {
                probabilities[ki] = mask[b * seq_len + ki] != 0ll ? partial * scale : -3.402823466e+38f;
            }
        }
    }
    __syncthreads();

    float local_max = -3.402823466e+38f;
    for (unsigned int ki = tid; ki < seq_len; ki += kThreads) local_max = fmaxf(local_max, probabilities[ki]);
    reductions[tid] = local_max;
    __syncthreads();
    for (unsigned int stride = kThreads >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reductions[tid] = fmaxf(reductions[tid], reductions[tid + stride]);
        }
        __syncthreads();
    }
    const float max_score = reductions[0];
    __syncthreads();

    float local_sum = 0.0f;
    for (unsigned int ki = tid; ki < seq_len; ki += kThreads) {
        const float probability = mask[b * seq_len + ki] != 0ll ? expf(probabilities[ki] - max_score) : 0.0f;
        probabilities[ki] = probability;
        local_sum += probability;
    }
    reductions[tid] = local_sum;
    __syncthreads();
    for (unsigned int stride = kThreads >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reductions[tid] += reductions[tid + stride];
        }
        __syncthreads();
    }


    const float denom = reductions[0];

    if (tid < head_dim) {
        float acc = 0.0f;
        for (unsigned int ki = 0u; ki < seq_len; ++ki) {
            acc += probabilities[ki] * v[(b * seq_len + ki) * hidden + head_off + tid];
        }
        dst[(b * seq_len + qi) * hidden + head_off + tid] = denom > 0.0f ? acc / denom : 0.0f;
    }
}
// tile-codegen:end attention.direct.21 family

// FP32 streaming DeBERTa attention: eight independent query warps per block.
// Keep Q and online-softmax accumulators in registers. No reduced-precision
// conversion or shared score tile is needed. The exact Decide CUDA profile
// selects this route; other profiles retain their existing attention dispatch.
// tile-codegen:begin attention.direct.30 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_attention_stream_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const float* q_r,
    const float* k_r,
    const long long* mask,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int num_heads,
    unsigned int head_dim
) {
    constexpr unsigned int kWarpsPerBlock = 8u;
    constexpr unsigned int kHeadDim = 64u;
    if (seq_len == 0u || seq_len > 512u || head_dim != kHeadDim || blockDim.x != 256u) return;

    const unsigned int lane = threadIdx.x & 31u;
    const unsigned int warp = threadIdx.x >> 5u;
    const unsigned int block = blockIdx.x;
    const unsigned int query_group = block % ((seq_len + kWarpsPerBlock - 1u) / kWarpsPerBlock);
    const unsigned int bh = block / ((seq_len + kWarpsPerBlock - 1u) / kWarpsPerBlock);
    const unsigned int head = bh % num_heads;
    const unsigned int b = bh / num_heads;
    const unsigned int qi = query_group * kWarpsPerBlock + warp;
    if (b >= batch || qi >= seq_len) return;

    const unsigned int hidden = num_heads * head_dim;
    const unsigned int head_off = head * head_dim;
    const unsigned int q_base = (b * seq_len + qi) * hidden + head_off;
    const float scale = rsqrtf((float)head_dim * 3.0f);
    const float q0 = q[q_base + lane];
    const float q1 = q[q_base + lane + 32u];

    float running_max = -3.402823466e+38f;
    float running_sum = 0.0f;
    float value0 = 0.0f;
    float value1 = 0.0f;
    for (unsigned int ki = 0u; ki < seq_len; ++ki) {
        if (mask[b * seq_len + ki] == 0ll) continue;
        const unsigned int k_base = (b * seq_len + ki) * hidden + head_off;
        const unsigned int rel_idx = qi + seq_len - 1u - ki;
        const unsigned int rel_base = rel_idx * hidden + head_off;
        const float k0 = k[k_base + lane];
        const float k1 = k[k_base + lane + 32u];
        const float kr0 = k_r[rel_base + lane];
        const float kr1 = k_r[rel_base + lane + 32u];
        const float qr0 = q_r[rel_base + lane];
        const float qr1 = q_r[rel_base + lane + 32u];
        // Preserve the fused FP32 kernel's per-lane accumulation order.
        float score = 0.0f;
score += q0 * k0;
score += q0 * kr0;
score += qr0 * k0;
score += q1 * k1;
score += q1 * kr1;
score += qr1 * k1;

        score += __shfl_down_sync(0xffffffffu, score, 16);
        score += __shfl_down_sync(0xffffffffu, score, 8);
        score += __shfl_down_sync(0xffffffffu, score, 4);
        score += __shfl_down_sync(0xffffffffu, score, 2);
        score += __shfl_down_sync(0xffffffffu, score, 1);
        score = __shfl_sync(0xffffffffu, score, 0) * scale;

        const float next_max = fmaxf(running_max, score);
        const float alpha = expf(running_max - next_max);
        const float beta = expf(score - next_max);
        value0 = value0 * alpha + beta * v[k_base + lane];
        value1 = value1 * alpha + beta * v[k_base + lane + 32u];
        running_sum = running_sum * alpha + beta;
        running_max = next_max;
    }
    const float inv_sum = running_sum > 0.0f ? 1.0f / running_sum : 0.0f;
    dst[q_base + lane] = value0 * inv_sum;
    dst[q_base + lane + 32u] = value1 * inv_sum;
}

// tile-codegen:end attention.direct.30 family

// tile-codegen:begin attention.direct.31 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_head_major_attention_f32(ANTFLY_CUDA_HEAD_MAJOR_ATTENTION_PARAMS) {
    extern __shared__ float probabilities[];
    __shared__ float denominator;
    const unsigned int row = blockIdx.x;
    const unsigned int head_batch = row / query_rows;
    const unsigned int query = row % query_rows;
    const unsigned int lane = threadIdx.x % 32u;
    const unsigned int warp = threadIdx.x / 32u;
    const size_t key_base = (size_t)head_batch * key_rows * head_dim;
    const size_t bias_base = (size_t)(head_batch / heads) * bias_batch_stride
        + (size_t)(head_batch % heads) * bias_head_stride + (size_t)query * bias_query_stride;
    for (unsigned int key = warp; key < key_rows; key += 4u) {
        float dot = 0.0f;
        for (unsigned int d = lane; d < head_dim; d += 32u) {
            const size_t key_index = key_contract_last
                ? (size_t)key * head_dim + d
                : (size_t)d * key_rows + key;
            dot += q[(size_t)row * head_dim + d] * k[key_base + key_index];
        }
        dot = antfly_warp_reduce_sum_f32(dot);
        if (lane == 0u) {
            float score = __fmul_rn(dot, score_scale);
            if (bias != nullptr) score += bias[bias_base + (size_t)key * bias_key_stride];
            probabilities[key] = score;
        }
    }
    __syncthreads();
    // Match the primitive softmax's ordered denominator reduction.
    if (threadIdx.x == 0u) {
        float max_score = -3.402823466e+38f;
        for (unsigned int key = 0; key < key_rows; ++key) max_score = fmaxf(max_score, probabilities[key]);
        float sum = 0.0f;
        for (unsigned int key = 0; key < key_rows; ++key) {
            const float weight = expf(probabilities[key] - max_score);
            probabilities[key] = weight;
            sum += weight;
        }
        denominator = sum;
    }
    __syncthreads();
    for (unsigned int key = threadIdx.x; key < key_rows; key += blockDim.x) probabilities[key] /= denominator;
    __syncthreads();
    for (unsigned int d = threadIdx.x; d < head_dim; d += blockDim.x) {
        float value = 0.0f;
        for (unsigned int key = 0; key < key_rows; ++key)
            value += probabilities[key] * v[key_base + (size_t)key * head_dim + d];
        output[(size_t)row * head_dim + d] = value;
    }
}
// tile-codegen:end attention.direct.31 family


// FP16-storage DeBERTa-v3 encoder prefill attention.  Unlike the F32 fused
// fallback above, each warp owns a query and performs an online softmax while
// accumulating two FP32 value lanes.  This avoids the score/probability
// workspace entirely, keeps the relative-position gathers local to the warp,
// and gives the common H=12, D=64 encoder shape eight independent queries per
// CTA.  The output remains F32 so residuals and layer norms retain the graph's
// established numerical contract.
//
// The three DeBERTa score terms are deliberately not expressed as a fake GEMM:
// the relative tensors are Toeplitz gathers (their vector depends on both q
// and k).  They are therefore evaluated with coalesced half loads and FP32
// accumulation.  Tensor-core score/PV candidates belong in a separate
// materialized-score schedule; this streaming route is the latency baseline.
// tile-codegen:begin attention.direct.22 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_attention_stream_f16(ANTFLY_CUDA_DEBERTA_ATTENTION_STREAM_F16_PARAMS) {
    constexpr unsigned int kWarpsPerBlock = 8u;
    constexpr unsigned int kHeadDim = 64u;
    if (seq_len == 0u || seq_len > 256u || head_dim != kHeadDim || blockDim.x != 256u) return;

    const unsigned int lane = threadIdx.x & 31u;
    const unsigned int warp = threadIdx.x >> 5u;
    const unsigned int block = blockIdx.x;
    const unsigned int query_group = block % ((seq_len + kWarpsPerBlock - 1u) / kWarpsPerBlock);
    const unsigned int bh = block / ((seq_len + kWarpsPerBlock - 1u) / kWarpsPerBlock);
    const unsigned int head = bh % num_heads;
    const unsigned int b = bh / num_heads;
    const unsigned int qi = query_group * kWarpsPerBlock + warp;
    if (b >= batch || qi >= seq_len) return;

    const unsigned int hidden = num_heads * head_dim;
    const unsigned int head_off = head * head_dim;
    const unsigned int q_base = (b * seq_len + qi) * hidden + head_off;
    const float scale = rsqrtf((float)head_dim * 3.0f);
    const float q0 = __half2float(__ushort_as_half(q[q_base + lane]));
    const float q1 = __half2float(__ushort_as_half(q[q_base + lane + 32u]));

    float running_max = -3.402823466e+38f;
    float running_sum = 0.0f;
    float value0 = 0.0f;
    float value1 = 0.0f;
    for (unsigned int ki = 0u; ki < seq_len; ++ki) {
        if (mask[b * seq_len + ki] == 0ll) continue;
        const unsigned int k_base = (b * seq_len + ki) * hidden + head_off;
        const unsigned int rel_idx = qi + seq_len - 1u - ki;
        const unsigned int rel_base = rel_idx * hidden + head_off;
        const float k0 = __half2float(__ushort_as_half(k[k_base + lane]));
        const float k1 = __half2float(__ushort_as_half(k[k_base + lane + 32u]));
        const float kr0 = __half2float(__ushort_as_half(k_r[rel_base + lane]));
        const float kr1 = __half2float(__ushort_as_half(k_r[rel_base + lane + 32u]));
        const float qr0 = __half2float(__ushort_as_half(q_r[rel_base + lane]));
        const float qr1 = __half2float(__ushort_as_half(q_r[rel_base + lane + 32u]));
        float score = q0 * k0 + q1 * k1 + q0 * kr0 + q1 * kr1 + qr0 * k0 + qr1 * k1;
        score += __shfl_down_sync(0xffffffffu, score, 16);
        score += __shfl_down_sync(0xffffffffu, score, 8);
        score += __shfl_down_sync(0xffffffffu, score, 4);
        score += __shfl_down_sync(0xffffffffu, score, 2);
        score += __shfl_down_sync(0xffffffffu, score, 1);
        score = __shfl_sync(0xffffffffu, score, 0) * scale;

        const float next_max = fmaxf(running_max, score);
        const float alpha = expf(running_max - next_max);
        const float beta = expf(score - next_max);
        value0 = value0 * alpha + beta * __half2float(__ushort_as_half(v[k_base + lane]));
        value1 = value1 * alpha + beta * __half2float(__ushort_as_half(v[k_base + lane + 32u]));
        running_sum = running_sum * alpha + beta;
        running_max = next_max;
    }
    const float inv_sum = running_sum > 0.0f ? 1.0f / running_sum : 0.0f;
    dst[q_base + lane] = value0 * inv_sum;
    dst[q_base + lane + 32u] = value1 * inv_sum;
}
// tile-codegen:end attention.direct.22 family

// Generated tensor-core schedule for DeBERTa-v3 encoder prefill.  A CTA owns
// sixteen query rows of one [batch, head] matrix and streams 32-key blocks.
// The two disentangled relative-position terms are not ordinary GEMMs: each
// needs a diagonal from a (M x (M+N-1)) tile.  We form those compact tiles in
// shared memory with WMMA, gather the diagonals locally, then use an online
// softmax and WMMA P*V.  No head packing, score/probability workspace, or
// cuBLASLt attention launch is required.
//
// Inputs remain graph-layout F32, preserving the encoder ABI.  Conversion to
// FP16 happens only while staging the current tile; every MMA accumulator,
// softmax state, and output value is F32.  The fixed D=64 / S<=256 envelope
// matches DeBERTa-base and leaves the general fused-F32 implementation as the
// correctness fallback for all other shapes.


// tile-codegen:begin attention.direct.23 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_deberta_attention_tc_f16_m16n32(ANTFLY_CUDA_DEBERTA_ATTENTION_PARAMS) {
    constexpr unsigned int QueryTile = 16u, KeyTile = 32u;
#include "../kernels/relative_attention_tensor_tiles.cuh"
}
// tile-codegen:end attention.direct.23 family

// Larger-query generated tensor-core DeBERTa prefill schedule.  The M16xN32
// variant above minimizes per-CTA shared memory, but it rereads every K/V row
// for sixteen query tiles at S=256.  This M32xN16 schedule keeps the same
// tensor-core work while halving CTA count and K/V rereads.  Its 42 KiB static
// shared footprint remains below the portable 48 KiB limit, so it needs no
// occupancy or shared-memory carveout API special case on SM80+.
// tile-codegen:begin attention.direct.24 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_deberta_attention_tc_f16_m32n16(ANTFLY_CUDA_DEBERTA_ATTENTION_PARAMS) {
    constexpr unsigned int QueryTile = 32u, KeyTile = 16u;
#include "../kernels/relative_attention_tensor_tiles.cuh"
}
// tile-codegen:end attention.direct.24 family

// Pack graph-layout [B, S, H, D] tensors into the head-major layout consumed
// by strided-batched tensor-core GEMMs. Relative projections are intentionally
// replicated over B: this gives cuBLASLt regular, contiguous strided batches
// without pointer-array setup or a broadcast-specific algorithm assumption.
// tile-codegen:begin tensor.layout.direct.32 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_pack_heads_f16(ANTFLY_CUDA_DEBERTA_PACK_HEADS_F16_PARAMS) {
    const unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int hidden = num_heads * head_dim;
    const unsigned int token_count = batch * seq_len * hidden;
    const unsigned int rel_len = seq_len * 2u - 1u;
    const unsigned int rel_count = batch * num_heads * rel_len * head_dim;
    if (idx < token_count) {
        const unsigned int d = idx % head_dim;
        const unsigned int tmp = idx / head_dim;
        const unsigned int h = tmp % num_heads;
        const unsigned int t = (tmp / num_heads) % seq_len;
        const unsigned int b = tmp / (num_heads * seq_len);
        const unsigned int packed = ((b * num_heads + h) * seq_len + t) * head_dim + d;
        q_out[packed] = __half_as_ushort(__float2half_rn(q[idx]));
        k_out[packed] = __half_as_ushort(__float2half_rn(k[idx]));
        // P*V uses V as the right/weight operand of the row-major GEMM, so
        // store it as [head_dim, seq_len] rather than the Q/K [seq_len,
        // head_dim] layout above. This transpose is folded into packing.
        const unsigned int v_packed = ((b * num_heads + h) * head_dim + d) * seq_len + t;
        v_out[v_packed] = __half_as_ushort(__float2half_rn(v[idx]));
    }
    if (idx < rel_count) {
        const unsigned int d = idx % head_dim;
        const unsigned int tmp = idx / head_dim;
        const unsigned int rel = tmp % rel_len;
        const unsigned int matrix = tmp / rel_len;
        const unsigned int h = matrix % num_heads;
        const unsigned int src = (rel * hidden) + h * head_dim + d;
        q_r_out[idx] = __half_as_ushort(__float2half_rn(q_r[src]));
        k_r_out[idx] = __half_as_ushort(__float2half_rn(k_r[src]));
    }
}
// tile-codegen:end tensor.layout.direct.32 family

// Adds DeBERTa's two relative-position score terms to tensor-core materialized
// GEMMs and normalizes each row in-place. Input/output `content_scores` is
// [B*H, S, S]; c2p/p2c are [B*H, S, 2S-1].
// tile-codegen:begin elementwise.direct.17 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_scores_softmax_f32(
    float* content_scores,
    const float* c2p_scores,
    const float* p2c_scores,
    const long long* mask,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int num_heads,
    unsigned int head_dim
) {
    constexpr unsigned int kThreads = 256u;
    if (seq_len == 0u || blockDim.x != kThreads) return;
    const unsigned int block = blockIdx.x;
    const unsigned int qi = block % seq_len;
    const unsigned int matrix = block / seq_len;
    const unsigned int b = matrix / num_heads;
    if (b >= batch) return;
    const unsigned int tid = threadIdx.x;
    const unsigned int rel_len = seq_len * 2u - 1u;
    const unsigned int score_base = (matrix * seq_len + qi) * seq_len;
    const unsigned int c2p_base = (matrix * seq_len + qi) * rel_len;
    const unsigned int p2c_matrix_base = matrix * seq_len * rel_len;
    const unsigned int rel_base = qi + seq_len - 1u;
    const float scale = rsqrtf((float)head_dim * 3.0f);
    __shared__ float reductions[kThreads];

    float local_max = -3.402823466e+38f;
    for (unsigned int ki = tid; ki < seq_len; ki += kThreads) {
        float score = -3.402823466e+38f;
        if (mask[b * seq_len + ki] != 0ll) {
            const unsigned int rel_idx = rel_base - ki;
            score = (content_scores[score_base + ki] + c2p_scores[c2p_base + rel_idx] + p2c_scores[p2c_matrix_base + ki * rel_len + rel_idx]) * scale;
        }
        content_scores[score_base + ki] = score;
        local_max = fmaxf(local_max, score);
    }
    reductions[tid] = local_max;
    __syncthreads();
    for (unsigned int stride = kThreads >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reductions[tid] = fmaxf(reductions[tid], reductions[tid + stride]);
        }
        __syncthreads();
    }
    const float max_score = reductions[0];
    __syncthreads();

    float local_sum = 0.0f;
    for (unsigned int ki = tid; ki < seq_len; ki += kThreads) {
        const float value = content_scores[score_base + ki];
        const float probability = value > -3.4e38f ? expf(value - max_score) : 0.0f;
        content_scores[score_base + ki] = probability;
        local_sum += probability;
    }
    reductions[tid] = local_sum;
    __syncthreads();
    for (unsigned int stride = kThreads >> 1; stride > 0u; stride >>= 1) {
        if (tid < stride) {
            reductions[tid] += reductions[tid + stride];
        }
        __syncthreads();
    }


    const float inv_sum = reductions[0] > 0.0f ? 1.0f / reductions[0] : 0.0f;
    for (unsigned int ki = tid; ki < seq_len; ki += kThreads) content_scores[score_base + ki] *= inv_sum;
}
// tile-codegen:end elementwise.direct.17 family

// tile-codegen:begin elementwise.direct.18 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_mul_scalar_separate_f32(
    float* dst,
    const float* a,
    const float* b,
    const float* scalar,
    unsigned int n
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < n) dst[i] = __fadd_rn(__fmul_rn(a[i], scalar[0]), b[i]);
}
// tile-codegen:end elementwise.direct.18 family


// tile-codegen:begin tensor.layout.direct.33 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_deberta_unpack_heads_f32(
    float* dst,
    const float* packed,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int num_heads,
    unsigned int head_dim
) {
    const unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int hidden = num_heads * head_dim;
    const unsigned int count = batch * seq_len * hidden;
    if (idx >= count) return;
    const unsigned int d = idx % head_dim;
    const unsigned int tmp = idx / head_dim;
    const unsigned int h = tmp % num_heads;
    const unsigned int t = (tmp / num_heads) % seq_len;
    const unsigned int b = tmp / (num_heads * seq_len);
    const unsigned int src = ((b * num_heads + h) * seq_len + t) * head_dim + d;
    dst[idx] = packed[src];
}
// tile-codegen:end tensor.layout.direct.33 family

// tile-codegen:begin tensor.layout.direct.34 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_split_last_dim3_f32(
    float* first,
    float* second,
    float* third,
    const float* input,
    unsigned int rows,
    unsigned int dim
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    unsigned int total = rows * dim;
    if (idx >= total) return;
    unsigned int row = idx / dim;
    unsigned int col = idx - row * dim;
    unsigned int src = row * dim * 3u + col;
    first[idx] = input[src];
    second[idx] = input[src + dim];
    third[idx] = input[src + dim * 2u];
}
// tile-codegen:end tensor.layout.direct.34 family
// tile-codegen:begin tensor.layout.direct.35 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_round_bf16_f32(
    float* dst, const float* input, unsigned int count
) {
    unsigned int idx = blockIdx.x * blockDim.x + threadIdx.x;
    if (idx >= count) return;
    // The shared translation unit declares CUDA BF16 intrinsics explicitly.
    dst[idx] = __bfloat162float(__float2bfloat16_rn(input[idx]));
}

// tile-codegen:end tensor.layout.direct.35 family
// tile-codegen:begin tensor.layout.direct.36 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
extern "C" __global__ void antfly_source_pack_bf16_kernel(
    __nv_bfloat16* output,const void* input,unsigned rows,unsigned columns,
    unsigned input_bf16,unsigned flags,float low,float high) {
    antfly_source_pack_bf16(output,input,rows,columns,input_bf16,flags,low,high);
}
// tile-codegen:end tensor.layout.direct.36 family
// tile-codegen:begin tensor.layout.direct.37 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
extern "C" __global__ void antfly_source_widen_bf16(
    float* output, const __nv_bfloat16* input, unsigned count, unsigned flags, float low, float high) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    float value = __bfloat162float(input[i]);
    if (flags & 3u) value = antfly_source_bf16_value(antfly_source_clamp_value(value, flags, low, high));
    if (flags & 4u) value = antfly_source_bf16_value(antfly_decoder_activation_precise_f32(value, 2u));
    output[i] = value;
}
// tile-codegen:end tensor.layout.direct.37 family
// tile-codegen:begin tensor.layout.direct.38 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
extern "C" __global__ void antfly_source_softplus_bf16_values_f32_kernel(float* output,const float* input,unsigned count) {
    antfly_source_softplus_bf16_values_f32(output,input,count);
}
// tile-codegen:end tensor.layout.direct.38 family
// tile-codegen:begin tensor.layout.direct.39 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
extern "C" __global__ void antfly_layer_norm_source_bf16_values_f32_kernel(
 float *output,const float *input,const float *gamma,
 unsigned rows,unsigned width,float epsilon,unsigned column_major,unsigned relu) {
    antfly_layer_norm_source_bf16_values_f32(output,input,gamma,rows,width,epsilon,column_major,relu);
}
// tile-codegen:end tensor.layout.direct.39 family
// tile-codegen:begin tensor.layout.direct.40 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
extern "C" __global__ void antfly_rms_channel_source_bf16_values_f32_kernel(
    float* output,const float* input,const float* gamma,float* partial,unsigned rows,
    unsigned width,float epsilon,unsigned output_vector,unsigned ctas) {
    antfly_rms_channel_source_bf16_values_f32(output,input,gamma,partial,rows,width,epsilon,output_vector,ctas);
}
// tile-codegen:end tensor.layout.direct.40 family
// tile-codegen:begin tensor.layout.direct.41 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
extern "C" __global__ void antfly_rms_channel_source_finish_bf16_values_f32_kernel(
    float* output,const float* input,const float* gamma,const float* partial,unsigned rows,
    unsigned width,float epsilon,unsigned output_vector,unsigned ctas) {
    antfly_rms_channel_source_finish_bf16_values_f32(output,input,gamma,partial,rows,width,epsilon,output_vector,ctas);
}

// tile-codegen:end tensor.layout.direct.41 family
// tile-codegen:begin tensor.layout.direct.42 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
extern "C" __global__ void antfly_source_sinusoidal_bf16_values_f32_kernel(
    float* output,const float* frequencies,unsigned positions,unsigned components,unsigned reverse,unsigned bf16_angle) {
    antfly_source_sinusoidal_bf16_values_f32(output,frequencies,positions,components,reverse,bf16_angle);
}

// tile-codegen:end tensor.layout.direct.42 family
// tile-codegen:begin tensor.layout.direct.43 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
extern "C" __global__ void antfly_source_clamp_bf16_values_f32_kernel(
    float* output,const float* input,unsigned count,unsigned flags,float low,float high) {
    antfly_source_clamp_bf16_values_f32(output,input,count,flags,low,high);
}

// tile-codegen:end tensor.layout.direct.43 family
// tile-codegen:begin tensor.layout.direct.44 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_bf16_to_f16_in_place(unsigned short* data, unsigned int count) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < count) data[i] = __half_as_ushort(__float2half_rn(__uint_as_float((unsigned int)data[i] << 16)));
}
// tile-codegen:end tensor.layout.direct.44 family

// quant-kernel-codegen:begin generated CUDA promoted matmul kernels (do not edit; run: zig build quant-kernel-codegen -- --write)
// One of two 16-value contributions for a Q4_0/Q8_1 block. Keeping Q4
// nibbles unsigned removes four packed-byte centering instructions; each
// contribution applies half of the block-wide -8*sum correction.
static __device__ __forceinline__ float antfly_q4_0_ggml_q8_1_dot16(
    const unsigned char* q4_bp,
    float q8_d,
    float q8_sum,
    unsigned int iqs,
    int q8_low0,
    int q8_high0,
    int q8_low1,
    int q8_high1
) {
    const float q4_d = antfly_half_bits_to_float(((const unsigned short *)q4_bp)[0]);
    const unsigned int base0 = iqs * 4u;
    const unsigned int word0 = antfly_q4_0_word_u16(q4_bp + 2u + base0);
    const unsigned int word1 = antfly_q4_0_word_u16(q4_bp + 2u + base0 + 4u);
    const unsigned int low0 = word0 & 0x0f0f0f0fu;
    const unsigned int high0 = (word0 >> 4) & 0x0f0f0f0fu;
    const unsigned int low1 = word1 & 0x0f0f0f0fu;
    const unsigned int high1 = (word1 >> 4) & 0x0f0f0f0fu;
    int sumi = __dp4a((int)low0, q8_low0, 0);
    sumi = __dp4a((int)high0, q8_high0, sumi);
    sumi = __dp4a((int)low1, q8_low1, sumi);
    sumi = __dp4a((int)high1, q8_high1, sumi);
    return q4_d * (q8_d * (float)sumi - 4.0f * q8_sum);
}
struct antfly_q8_legacy {
    static __device__ __forceinline__ float input_sum(const unsigned char* bp) { return 0.0f; }
    static __device__ __forceinline__ float output_sum(float x) { return 0.0f; }
    static __device__ __forceinline__ float dot(const unsigned char* bp, float d, float sum, unsigned iqs, int lo0, int hi0, int lo1, int hi1) { return antfly_q4_0_q8_dot16(bp, d, iqs, lo0, hi0, lo1, hi1); }
    static __device__ __forceinline__ void store_sum(unsigned char* bp, float sum) { bp[2] = 0u; bp[3] = 0u; }
};
struct antfly_q8_ggml {
    static __device__ __forceinline__ float input_sum(const unsigned char* bp) { return antfly_half_bits_to_float(((const unsigned short*)bp)[1]); }
    static __device__ __forceinline__ float output_sum(float x) { return antfly_warp_reduce_sum_f32(x); }
    static __device__ __forceinline__ float dot(const unsigned char* bp, float d, float sum, unsigned iqs, int lo0, int hi0, int lo1, int hi1) { return antfly_q4_0_ggml_q8_1_dot16(bp, d, sum, iqs, lo0, hi0, lo1, hi1); }
    static __device__ __forceinline__ void store_sum(unsigned char* bp, float sum) { const unsigned short bits = __half_as_ushort(__float2half(sum)); bp[2] = (unsigned char)(bits & 0xffu); bp[3] = (unsigned char)(bits >> 8); }
};
// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
// Native compile-time Q4_0/Q8_1 FFN schedules. Keep packed-sum precision,
// reduction order and output rounding distinct through the Ggml policy.
// Preserve each caller's address width and Decode input-sum precision.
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

#define ANTFLY_Q4_Q8_PAIR_PARAMS unsigned char* dst_q8, const unsigned char* q8_input, const unsigned char* weight_gate, const unsigned char* weight_up, unsigned int activation, unsigned int rows, unsigned int in_dim, unsigned int out_dim
#define ANTFLY_Q4_Q8_PAIR_ARGS dst_q8, q8_input, weight_gate, weight_up, activation, rows, in_dim, out_dim
#define ANTFLY_Q4_Q8_DOWN_PARAMS float* dst, const unsigned char* q8_input, const unsigned char* weight, unsigned int rows, unsigned int in_dim, unsigned int out_dim
#define ANTFLY_Q4_Q8_DOWN_ARGS dst, q8_input, weight, rows, in_dim, out_dim
template<unsigned Warps, typename Decode>
__device__ __forceinline__ void antfly_q4_q8_pair(ANTFLY_Q4_Q8_PAIR_PARAMS) {
    if (rows == 0u || (in_dim & 31u) != 0u || (out_dim & 31u) != 0u) return;
    const unsigned int row_blocks = in_dim >> 5;
    const unsigned int out_row_blocks = out_dim >> 5;
    const unsigned int group_cols = 4u;
    const unsigned int groups_per_wave = 4u;
    const unsigned int waves = 2u;

    const unsigned int out_block = blockIdx.x % out_row_blocks;
    const unsigned int row = blockIdx.x / out_row_blocks;
    const unsigned int col_block = out_block * 32u;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int group = warp / Warps;
    const unsigned int group_warp = warp - group * Warps;
    if (blockDim.x != Warps * 128u || row >= rows) return;

    __shared__ float gate_partial[4][4][Warps];
    __shared__ float up_partial[4][4][Warps];
    __shared__ float activated[32];

    #pragma unroll
    for (unsigned int wave = 0u; wave < waves; ++wave) {
        if (group < groups_per_wave) {
            const unsigned int local_tid = group_warp * 32u + lane;
            const unsigned int col_tile = col_block + (wave * groups_per_wave + group) * group_cols;
            float gate_acc[4];
            float up_acc[4];
            #pragma unroll
            for (unsigned int c = 0u; c < group_cols; ++c) {
                gate_acc[c] = 0.0f;
                up_acc[c] = 0.0f;
            }

            const unsigned int iqs = (local_tid & 1u) * 2u;
            for (unsigned int block = local_tid >> 1u; block < row_blocks; block += Warps * 16u) {
                ANTFLY_Q8_1_NATIVE_INPUT(q8_input + (row * row_blocks + block) * 36u);

                #pragma unroll
                for (unsigned int c = 0u; c < group_cols; ++c) {
                    const unsigned int col = col_tile + c;
                    const unsigned char *gate_bp = weight_gate + ((size_t)col * row_blocks + block) * 18u;
                    const unsigned char *up_bp = weight_up + ((size_t)col * row_blocks + block) * 18u;
                    gate_acc[c] += Decode::dot(gate_bp, q8_d, q8_sum, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                    up_acc[c] += Decode::dot(up_bp, q8_d, q8_sum, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
                }
            }

            #pragma unroll
            for (unsigned int c = 0u; c < group_cols; ++c) {
                const float gate_sum = antfly_warp_reduce_sum_f32(gate_acc[c]);
                const float up_sum = antfly_warp_reduce_sum_f32(up_acc[c]);
                if (lane == 0u) {
                    gate_partial[group][c][group_warp] = gate_sum;
                    up_partial[group][c][group_warp] = up_sum;
                }
            }
        }
        __syncthreads();
        if (tid < 16u) {
            const unsigned int out_group = tid >> 2u;
            const unsigned int c = tid & 3u;
            float gate_y = 0.0f;
            float up_y = 0.0f;
            #pragma unroll
            for (unsigned int w = 0u; w < Warps; ++w) {
                gate_y += gate_partial[out_group][c][w];
                up_y += up_partial[out_group][c][w];
            }
            activated[wave * 16u + out_group * group_cols + c] = antfly_decoder_activation_f32(gate_y, activation) * up_y;
        }
        __syncthreads();
    }

    if (warp == 0u) {
        const float x = activated[lane];
        const float sum = Decode::output_sum(x);
        const float amax = antfly_warp_reduce_max_f32(fabsf(x));
        const float d = amax > 0.0f ? amax / 127.0f : 0.0f;
        int q = 0;
        if (d > 0.0f) {
            q = __float2int_rn(x / d);
            q = max(-127, min(127, q));
        }
        unsigned char *bp = dst_q8 + ((size_t)row * out_row_blocks + out_block) * 36u;
        bp[4u + lane] = (unsigned char)(signed char)q;
        if (lane == 0u) {
            const unsigned short d_bits = __half_as_ushort(__float2half(d));
            bp[0] = (unsigned char)(d_bits & 0xffu);
            bp[1] = (unsigned char)(d_bits >> 8);
            Decode::store_sum(bp, sum);
        }
    }
}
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
// Production generated CUDA matmul route from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_mmv_f32_v1 plan_id=cuda/q4_0/rows_1/none/mmv
extern "C" __global__ void antfly_q4_0_mmv_f32_v1(
    const float *input,
    const unsigned char *weight_q4_0,
    float *output,
    int rows,
    int in_dim,
    int out_dim
) {
    const int col0 = blockIdx.x << 2;
    if (rows != 1 || col0 >= out_dim) return;
    if (blockDim.x != 256) return;
    if ((in_dim & 31) != 0) return;

    const int row_blocks = in_dim >> 5;
    const int half_bytes = in_dim >> 1;
    float acc[4] = {0.0f, 0.0f, 0.0f, 0.0f};
    for (int byte_idx = threadIdx.x; byte_idx < half_bytes; byte_idx += 256) {
        const int block_idx = byte_idx >> 4;
        const int offset = byte_idx & 15;
        const int base = block_idx << 5;
        const float x_lo = input[base + offset];
        const float x_hi = input[base + offset + 16];
#pragma unroll
        for (int c = 0; c < 4; ++c) {
            if (col0 + c >= out_dim) continue;
            const unsigned char *block = weight_q4_0 + ((size_t)(col0 + c) * row_blocks + block_idx) * 18;
            const float d = antfly_half_le_to_float(block);
            const int packed = (int)block[2 + offset];
            acc[c] += d * (x_lo * (float)((packed & 15) - 8) + x_hi * (float)((packed >> 4) - 8));
        }
    }

    __shared__ float partial[4][8];
    const int lane = threadIdx.x & 31;
    const int warp = threadIdx.x >> 5;
#pragma unroll
    for (int c = 0; c < 4; ++c) {
        const float total = antfly_warp_reduce_sum(acc[c]);
        if (lane == 0) partial[c][warp] = total;
    }
    __syncthreads();
    if (threadIdx.x < 4) {
        float total = 0.0f;
#pragma unroll
        for (int w = 0; w < 8; ++w) total += partial[threadIdx.x][w];
        if (col0 + threadIdx.x < out_dim) output[col0 + threadIdx.x] = total;
    }
}

// Production generated CUDA matmul route from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_mm_f32_v1 plan_id=cuda/q4_0/rows_9_64/none/mm
extern "C" __global__ void antfly_q4_0_mm_f32_v1(
    const float *input,
    const unsigned char *weight_q4_0,
    float *output,
    int rows,
    int in_dim,
    int out_dim
) {
    const int col0 = blockIdx.x << 2;
    const int row0 = blockIdx.y << 3;
    if (rows < 9 || rows > 64) return;
    if (col0 >= out_dim || row0 >= rows) return;
    if (blockDim.x != 256) return;
    if ((in_dim & 31) != 0) return;

    const int row_blocks = in_dim >> 5;
    const int half_bytes = in_dim >> 1;
    float acc[4][8];
#pragma unroll
    for (int c = 0; c < 4; ++c) {
#pragma unroll
        for (int r = 0; r < 8; ++r) acc[c][r] = 0.0f;
    }

    for (int byte_idx = threadIdx.x; byte_idx < half_bytes; byte_idx += 256) {
        const int block_idx = byte_idx >> 4;
        const int offset = byte_idx & 15;
        const int base = block_idx << 5;
        float x_lo[8];
        float x_hi[8];
#pragma unroll
        for (int r = 0; r < 8; ++r) {
            const int row = row0 + r;
            x_lo[r] = row < rows ? input[(size_t)row * in_dim + base + offset] : 0.0f;
            x_hi[r] = row < rows ? input[(size_t)row * in_dim + base + offset + 16] : 0.0f;
        }
#pragma unroll
        for (int c = 0; c < 4; ++c) {
            if (col0 + c >= out_dim) continue;
            const unsigned char *block = weight_q4_0 + ((size_t)(col0 + c) * row_blocks + block_idx) * 18;
            const float d = antfly_half_le_to_float(block);
            const int packed = (int)block[2 + offset];
            const float w_lo = d * (float)((packed & 15) - 8);
            const float w_hi = d * (float)((packed >> 4) - 8);
#pragma unroll
            for (int r = 0; r < 8; ++r) acc[c][r] += w_lo * x_lo[r] + w_hi * x_hi[r];
        }
    }

    __shared__ float partial[4][8][8];
    const int lane = threadIdx.x & 31;
    const int warp = threadIdx.x >> 5;
#pragma unroll
    for (int c = 0; c < 4; ++c) {
#pragma unroll
        for (int r = 0; r < 8; ++r) {
            const float total = antfly_warp_reduce_sum(acc[c][r]);
            if (lane == 0) partial[c][r][warp] = total;
        }
    }
    __syncthreads();
    if (threadIdx.x < 32) {
        const int c = threadIdx.x >> 3;
        const int r = threadIdx.x & 7;
        float total = 0.0f;
#pragma unroll
        for (int w = 0; w < 8; ++w) total += partial[c][r][w];
        const int col = col0 + c;
        const int row = row0 + r;
        if (col < out_dim && row < rows) output[(size_t)row * out_dim + col] = total;
    }
}

// Production generated CUDA matmul route from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_pair_mmv_f32_v1 plan_id=cuda/q4_0/rows_1/pair/mmv
extern "C" __global__ void antfly_q4_0_pair_mmv_f32_v1(
    const float *input,
    const unsigned char *weight_a_q4_0,
    const unsigned char *weight_b_q4_0,
    float *output_a,
    float *output_b,
    int rows,
    int in_dim,
    int out_dim
) {
    const int col0 = blockIdx.x << 2;
    if (rows != 1 || col0 >= out_dim) return;
    if (blockDim.x != 256) return;
    if ((in_dim & 31) != 0) return;

    const int row_blocks = in_dim >> 5;
    const int half_bytes = in_dim >> 1;
    float acc[2][4];
#pragma unroll
    for (int w = 0; w < 2; ++w) {
#pragma unroll
        for (int c = 0; c < 4; ++c) acc[w][c] = 0.0f;
    }

    for (int byte_idx = threadIdx.x; byte_idx < half_bytes; byte_idx += 256) {
        const int block_idx = byte_idx >> 4;
        const int offset = byte_idx & 15;
        const int base = block_idx << 5;
        const float x_lo = input[base + offset];
        const float x_hi = input[base + offset + 16];
#pragma unroll
        for (int w = 0; w < 2; ++w) {
            const unsigned char *weight = w == 0 ? weight_a_q4_0 : weight_b_q4_0;
#pragma unroll
            for (int c = 0; c < 4; ++c) {
                if (col0 + c >= out_dim) continue;
                const unsigned char *block = weight + ((size_t)(col0 + c) * row_blocks + block_idx) * 18;
                const float d = antfly_half_le_to_float(block);
                const int packed = (int)block[2 + offset];
                acc[w][c] += d * (x_lo * (float)((packed & 15) - 8) + x_hi * (float)((packed >> 4) - 8));
            }
        }
    }

    __shared__ float partial[2][4][8];
    const int lane = threadIdx.x & 31;
    const int warp = threadIdx.x >> 5;
#pragma unroll
    for (int w = 0; w < 2; ++w) {
#pragma unroll
        for (int c = 0; c < 4; ++c) {
            const float total = antfly_warp_reduce_sum(acc[w][c]);
            if (lane == 0) partial[w][c][warp] = total;
        }
    }
    __syncthreads();
    if (threadIdx.x < 8) {
        const int w = threadIdx.x >> 2;
        const int c = threadIdx.x & 3;
        float total = 0.0f;
#pragma unroll
        for (int i = 0; i < 8; ++i) total += partial[w][c][i];
        if (col0 + c < out_dim) {
            float *output = w == 0 ? output_a : output_b;
            output[col0 + c] = total;
        }
    }
}

// Production generated CUDA matmul route from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_pair_activation_q8_1_mmv_v1 plan_id=cuda/q4_0/rows_1/pair_activation/mmv
extern "C" __global__ void antfly_q4_0_pair_activation_q8_1_mmv_v1(ANTFLY_Q4_Q8_PAIR_PARAMS) {
    antfly_q4_q8_pair<5u, antfly_q8_legacy>(ANTFLY_Q4_Q8_PAIR_ARGS);
}

// Production generated CUDA matmul route from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_down_q8_1_mmv_v1 plan_id=cuda/q4_0/rows_1/gated_down/mmv
extern "C" __global__ void antfly_q4_0_down_q8_1_mmv_v1(ANTFLY_Q4_Q8_DOWN_PARAMS) {
    antfly_q4_q8_down<256u, 4u, antfly_q8_legacy>(ANTFLY_Q4_Q8_DOWN_ARGS);
}

// quant-kernel-codegen:end generated CUDA promoted matmul kernels

// quant-kernel-codegen:begin generated CUDA runtime-wired dev matmul candidates (do not edit; run: zig build quant-kernel-codegen -- --write)
// Runtime-owned llama.cpp CUDA block_q8_1 support; generated, never hand-edited.

extern "C" __global__ void antfly_quantize_f32_ggml_q8_1_rows_v1(
    unsigned char *dst_q8,
    const float *input,
    unsigned int rows,
    unsigned int dim
) {
    if (blockDim.x != 32u || rows == 0u || dim == 0u || (dim & 31u) != 0u) return;
    const unsigned int blocks_per_row = dim >> 5;
    const unsigned int block = blockIdx.x;
    const unsigned int row = block / blocks_per_row;
    const unsigned int value_block = block - row * blocks_per_row;
    if (row >= rows) return;
    const unsigned int lane = threadIdx.x;
    const float x = input[(size_t)row * dim + value_block * 32u + lane];
    const float amax = antfly_warp_reduce_max_f32(fabsf(x));
    const float sum = antfly_warp_reduce_sum_f32(x);
    const float d = amax > 0.0f ? amax / 127.0f : 0.0f;
    int q = d > 0.0f ? __float2int_rn(x / d) : 0;
    q = max(-127, min(127, q));
    unsigned char *bp = dst_q8 + (size_t)block * 36u;
    bp[4u + lane] = (unsigned char)(signed char)q;
    if (lane == 0u) {
        const unsigned short d_bits = __half_as_ushort(__float2half(d));
        const unsigned short sum_bits = __half_as_ushort(__float2half(sum));
        bp[0] = (unsigned char)(d_bits & 0xffu);
        bp[1] = (unsigned char)(d_bits >> 8);
        bp[2] = (unsigned char)(sum_bits & 0xffu);
        bp[3] = (unsigned char)(sum_bits >> 8);
    }
}
// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_pair_activation_q8_1_e2b_6144_mmv_v1 plan_id=cuda/q4_0/rows_1/pair_activation/mmv
extern "C" __global__ void antfly_q4_0_pair_activation_q8_1_e2b_6144_mmv_v1(ANTFLY_Q4_Q8_PAIR_PARAMS) {
    antfly_q4_q8_pair<3u, antfly_q8_legacy>(ANTFLY_Q4_Q8_PAIR_ARGS);
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_pair_activation_q8_1_e2b_12288_mmv_v1 plan_id=cuda/q4_0/rows_1/pair_activation/mmv
extern "C" __global__ void antfly_q4_0_pair_activation_q8_1_e2b_12288_mmv_v1(ANTFLY_Q4_Q8_PAIR_PARAMS) {
    antfly_q4_q8_pair<3u, antfly_q8_legacy>(ANTFLY_Q4_Q8_PAIR_ARGS);
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_down_q8_1_e2b_6144_mmv_v1 plan_id=cuda/q4_0/rows_1/gated_down/mmv
extern "C" __global__ void antfly_q4_0_down_q8_1_e2b_6144_mmv_v1(ANTFLY_Q4_Q8_DOWN_PARAMS) {
    antfly_q4_q8_down<128u, 4u, antfly_q8_legacy>(ANTFLY_Q4_Q8_DOWN_ARGS);
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_down_q8_1_e2b_12288_mmv_v1 plan_id=cuda/q4_0/rows_1/gated_down/mmv
extern "C" __global__ void antfly_q4_0_down_q8_1_e2b_12288_mmv_v1(ANTFLY_Q4_Q8_DOWN_PARAMS) {
    antfly_q4_q8_down<256u, 4u, antfly_q8_legacy>(ANTFLY_Q4_Q8_DOWN_ARGS);
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_pair_activation_ggml_q8_1_e2b_6144_mmv_v1 plan_id=cuda/q4_0/rows_1/pair_activation/mmv
extern "C" __global__ void antfly_q4_0_pair_activation_ggml_q8_1_e2b_6144_mmv_v1(ANTFLY_Q4_Q8_PAIR_PARAMS) {
    antfly_q4_q8_pair<3u, antfly_q8_ggml>(ANTFLY_Q4_Q8_PAIR_ARGS);
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_pair_activation_ggml_q8_1_e2b_12288_mmv_v1 plan_id=cuda/q4_0/rows_1/pair_activation/mmv
extern "C" __global__ void antfly_q4_0_pair_activation_ggml_q8_1_e2b_12288_mmv_v1(ANTFLY_Q4_Q8_PAIR_PARAMS) {
    antfly_q4_q8_pair<3u, antfly_q8_ggml>(ANTFLY_Q4_Q8_PAIR_ARGS);
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_down_ggml_q8_1_e2b_6144_mmv_v1 plan_id=cuda/q4_0/rows_1/gated_down/mmv
extern "C" __global__ void antfly_q4_0_down_ggml_q8_1_e2b_6144_mmv_v1(ANTFLY_Q4_Q8_DOWN_PARAMS) {
    antfly_q4_q8_down<128u, 1u, antfly_q8_ggml>(ANTFLY_Q4_Q8_DOWN_ARGS);
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_down_ggml_q8_1_e2b_12288_mmv_v1 plan_id=cuda/q4_0/rows_1/gated_down/mmv
extern "C" __global__ void antfly_q4_0_down_ggml_q8_1_e2b_12288_mmv_v1(ANTFLY_Q4_Q8_DOWN_PARAMS) {
    antfly_q4_q8_down<128u, 1u, antfly_q8_ggml>(ANTFLY_Q4_Q8_DOWN_ARGS);
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_pair_activation_f32_e2b_6144_exact_v1 plan_id=cuda/q4_0/rows_1/pair_activation/mmv
// cuda-kernel-fold: shared body, instantiated by the wrappers below
template <unsigned int N0>
__device__ __forceinline__ void antfly_q4_0_pair_activation_f32_e2b_exact_v1_impl(
    float* dst,
    const float* input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int activation
) {
    const unsigned int cols = 4u;
    const unsigned int tiles = (out_dim + cols - 1u) / cols;
    const unsigned int row = blockIdx.x / tiles;
    const unsigned int col_tile = (blockIdx.x - row * tiles) * cols;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int row_blocks = in_dim / 32u;
    if (rows != 1u || in_dim != 1536u || out_dim != N0 || blockDim.x != 128u || row >= rows) return;

    __shared__ float gate_partial[4][4];
    __shared__ float up_partial[4][4];
    float gate_acc[4];
    float up_acc[4];
    #pragma unroll
    for (unsigned int c = 0u; c < 4u; ++c) {
        gate_acc[c] = 0.0f;
        up_acc[c] = 0.0f;
    }

    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        const float x = input[row * in_dim + i];
        const unsigned int block = i / 32u;
        const unsigned int value_lane = i - block * 32u;
        const unsigned int q_offset = 2u + (value_lane & 15u);
        const unsigned int high_nibble = value_lane >> 4u;
        #pragma unroll
        for (unsigned int c = 0u; c < 4u; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* gate_bp = weight_gate + (col * row_blocks + block) * 18u;
                const unsigned char* up_bp = weight_up + (col * row_blocks + block) * 18u;
                gate_acc[c] += x * antfly_q4_0_value_nibble(gate_bp, q_offset, high_nibble);
                up_acc[c] += x * antfly_q4_0_value_nibble(up_bp, q_offset, high_nibble);
            }
        }
    }

    #pragma unroll
    for (unsigned int c = 0u; c < 4u; ++c) {
        const float gate_sum = antfly_device_warp_reduce_sum(gate_acc[c]);
        const float up_sum = antfly_device_warp_reduce_sum(up_acc[c]);
        if (lane == 0u && warp < 4u) {
            gate_partial[c][warp] = gate_sum;
            up_partial[c][warp] = up_sum;
        }
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0u; c < 4u; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                float gate_y = 0.0f;
                float up_y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0u; w < 4u; ++w) {
                    gate_y += gate_partial[c][w];
                    up_y += up_partial[c][w];
                }
                dst[row * out_dim + col] = antfly_decoder_activation_precise_f32(gate_y, activation) * up_y;
            }
        }
    }
}
extern "C" __global__ void antfly_q4_0_pair_activation_f32_e2b_6144_exact_v1(
    float* dst,
    const float* input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int activation
) { antfly_q4_0_pair_activation_f32_e2b_exact_v1_impl<6144u>(dst, input, weight_gate, weight_up, rows, in_dim, out_dim, activation); }

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_pair_activation_f32_e2b_12288_exact_v1 plan_id=cuda/q4_0/rows_1/pair_activation/mmv
extern "C" __global__ void antfly_q4_0_pair_activation_f32_e2b_12288_exact_v1(
    float* dst,
    const float* input,
    const unsigned char* weight_gate,
    const unsigned char* weight_up,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int activation
) { antfly_q4_0_pair_activation_f32_e2b_exact_v1_impl<12288u>(dst, input, weight_gate, weight_up, rows, in_dim, out_dim, activation); }

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_down_f32_e2b_6144_exact_v1 plan_id=cuda/q4_0/rows_1/gated_down/mmv
// cuda-kernel-fold: shared body, instantiated by the wrappers below
template <unsigned int N0>
__device__ __forceinline__ void antfly_q4_0_down_f32_e2b_exact_v1_impl(
    float* dst,
    const float* input,
    const unsigned char* weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) {
    const unsigned int cols = 4u;
    const unsigned int col_tile = blockIdx.x * cols;
    const unsigned int row = 0u;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int row_blocks = in_dim / 32u;
    if (rows != 1u || in_dim != N0 || out_dim != 1536u || blockDim.x != 256u) return;

    __shared__ float warp_partial[4][8];
    float acc[4];
    #pragma unroll
    for (unsigned int c = 0u; c < 4u; ++c) acc[c] = 0.0f;

    for (unsigned int i = tid; i < in_dim; i += blockDim.x) {
        const float x = input[row * in_dim + i];
        const unsigned int block = i / 32u;
        const unsigned int value_lane = i - block * 32u;
        const unsigned int q_offset = 2u + (value_lane & 15u);
        const unsigned int high_nibble = value_lane >> 4u;
        #pragma unroll
        for (unsigned int c = 0u; c < 4u; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                const unsigned char* bp = weight + (col * row_blocks + block) * 18u;
                acc[c] += x * antfly_q4_0_value_nibble(bp, q_offset, high_nibble);
            }
        }
    }

    #pragma unroll
    for (unsigned int c = 0u; c < 4u; ++c) {
        const float sum = antfly_device_warp_reduce_sum(acc[c]);
        if (lane == 0u && warp < 8u) warp_partial[c][warp] = sum;
    }
    __syncthreads();
    if (tid == 0u) {
        #pragma unroll
        for (unsigned int c = 0u; c < 4u; ++c) {
            const unsigned int col = col_tile + c;
            if (col < out_dim) {
                float y = 0.0f;
                #pragma unroll
                for (unsigned int w = 0u; w < 8u; ++w) y += warp_partial[c][w];
                dst[row * out_dim + col] = y;
            }
        }
    }
}
extern "C" __global__ void antfly_q4_0_down_f32_e2b_6144_exact_v1(
    float* dst,
    const float* input,
    const unsigned char* weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) { antfly_q4_0_down_f32_e2b_exact_v1_impl<6144u>(dst, input, weight, rows, in_dim, out_dim); }

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_down_f32_e2b_12288_exact_v1 plan_id=cuda/q4_0/rows_1/gated_down/mmv
extern "C" __global__ void antfly_q4_0_down_f32_e2b_12288_exact_v1(
    float* dst,
    const float* input,
    const unsigned char* weight,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim
) { antfly_q4_0_down_f32_e2b_exact_v1_impl<12288u>(dst, input, weight, rows, in_dim, out_dim); }

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q4_0_q8_1_argmax_rows_stage1_tile8_v1 plan_id=cuda/q4_0/rows_1/argmax/mmv
extern "C" __global__ void antfly_q4_0_q8_1_argmax_rows_stage1_tile8_v1(
    float* partial_values,
    unsigned int* partial_indices,
    const unsigned char* q8_input,
    const unsigned char* weight,
    const int* suppress_token_ids,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int suppress_count
) {
    const unsigned int cols = 8u;
    const unsigned int row_blocks = 48u;
    if (rows != 1u || in_dim != 1536u || out_dim != 262144u || blockDim.x != 96u) return;

    const unsigned int global_tile = blockIdx.x;
    const unsigned int col_tile = global_tile * cols;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    __shared__ float warp_partial[8][3];
    float acc[8];
#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) acc[c] = 0.0f;

    const unsigned int iqs = (tid & 1u) * 2u;
    const unsigned int block = tid >> 1u;
    if (block < row_blocks) {
        const unsigned char* q8_bp = q8_input + block * 36u;
        const float q8_d = antfly_half_bits_to_float(((const unsigned short*)q8_bp)[0]);
        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
        const unsigned int q8_base0 = iqs * 4u;
        const unsigned int q8_base1 = q8_base0 + 4u;
        const int q8_low0 = *(const int*)(q8_values + q8_base0);
        const int q8_high0 = *(const int*)(q8_values + q8_base0 + 16u);
        const int q8_low1 = *(const int*)(q8_values + q8_base1);
        const int q8_high1 = *(const int*)(q8_values + q8_base1 + 16u);
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned int col = col_tile + c;
            const unsigned char* bp = weight + ((size_t)col * row_blocks + block) * 18u;
            acc[c] = antfly_q4_0_q8_dot16(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
        }
    }

#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        const float sum = antfly_warp_reduce_sum_f32(acc[c]);
        if (lane == 0u) warp_partial[c][warp] = sum;
    }
    __syncthreads();
    if (tid != 0u) return;

    float best_value = -3.402823466e+38f;
    unsigned int best_index = 0xffffffffu;
#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        const unsigned int col = col_tile + c;
        float value = 0.0f;
#pragma unroll
        for (unsigned int w = 0u; w < 3u; ++w) value += warp_partial[c][w];
        bool suppressed = false;
        for (unsigned int j = 0u; j < suppress_count; ++j) {
            const int token_id = suppress_token_ids[j];
            if (token_id >= 0 && (unsigned int)token_id == col) {
                suppressed = true;
                break;
            }
        }
        if (!suppressed && (value > best_value || (value == best_value && col < best_index))) {
            best_value = value;
            best_index = col;
        }
    }
    partial_values[global_tile] = best_value;
    partial_indices[global_tile] = best_index;
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1 plan_id=cuda/q6_k/rows_1/argmax/mmv
static __device__ __forceinline__ int antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1_q6_k_pack4(
    const unsigned char* ql,
    const unsigned char* qh,
    unsigned int nibble_shift,
    unsigned int qh_shift,
    unsigned int offset
) {
    const unsigned int q0 = ((unsigned int)(ql[offset + 0u] >> nibble_shift) & 0x0fu) | (((unsigned int)(qh[offset + 0u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q1 = ((unsigned int)(ql[offset + 1u] >> nibble_shift) & 0x0fu) | (((unsigned int)(qh[offset + 1u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q2 = ((unsigned int)(ql[offset + 2u] >> nibble_shift) & 0x0fu) | (((unsigned int)(qh[offset + 2u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q3 = ((unsigned int)(ql[offset + 3u] >> nibble_shift) & 0x0fu) | (((unsigned int)(qh[offset + 3u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int p0 = (q0 - 32u) & 0xffu;
    const unsigned int p1 = (q1 - 32u) & 0xffu;
    const unsigned int p2 = (q2 - 32u) & 0xffu;
    const unsigned int p3 = (q3 - 32u) & 0xffu;
    return (int)(p0 | (p1 << 8u) | (p2 << 16u) | (p3 << 24u));
}

static __device__ __forceinline__ int antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1_q6_k_q8_1_dot16_sub(
    const unsigned char* block,
    unsigned int sub,
    int q8_pack0,
    int q8_pack1,
    int q8_pack2,
    int q8_pack3
) {
    const unsigned int half = sub >> 3u;
    const unsigned int group = (sub & 7u) >> 1u;
    const unsigned int l_base = (sub & 1u) * 16u;
    const unsigned int ql_off = half * 64u + (group & 1u) * 32u;
    const unsigned int qh_off = half * 32u;
    const unsigned int qh_shift = group << 1u;
    const unsigned int nibble_shift = (group >> 1u) << 2u;
    const unsigned char* ql = block + ql_off + l_base;
    const unsigned char* qh = block + 128u + qh_off + l_base;
    int sumi = 0;
    sumi = __dp4a(antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1_q6_k_pack4(ql, qh, nibble_shift, qh_shift, 0u), q8_pack0, sumi);
    sumi = __dp4a(antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1_q6_k_pack4(ql, qh, nibble_shift, qh_shift, 4u), q8_pack1, sumi);
    sumi = __dp4a(antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1_q6_k_pack4(ql, qh, nibble_shift, qh_shift, 8u), q8_pack2, sumi);
    sumi = __dp4a(antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1_q6_k_pack4(ql, qh, nibble_shift, qh_shift, 12u), q8_pack3, sumi);
    return sumi;
}
extern "C" __global__ void antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1(
    float* partial_values,
    unsigned int* partial_indices,
    const unsigned char* q8_input,
    const unsigned char* weight,
    const int* suppress_token_ids,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int suppress_count
) {
    (void)suppress_token_ids;
    const unsigned int cols = 8u;
    const unsigned int row_blocks = 10u;
    const unsigned int task_threads = 160u;
    if (rows != 1u || in_dim != 2560u || out_dim != 262144u || suppress_count != 0u || blockDim.x != 160u) return;

    const unsigned int global_tile = blockIdx.x;
    const unsigned int col_tile = global_tile * cols;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    __shared__ float warp_partial[8][5];
    float acc[8];
#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) acc[c] = 0.0f;

    if (tid < task_threads) {
        const unsigned int block = tid >> 4u;
        const unsigned int sub = tid & 15u;
        const unsigned int q8_sub_block = sub >> 1u;
        const unsigned int q8_lane_base = (sub & 1u) * 16u;
        const unsigned char* q8_bp = q8_input + (block * 8u + q8_sub_block) * 36u;
        const float q8_d = antfly_half_bits_to_float(((const unsigned short*)q8_bp)[0]);
        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
        const int q8_pack0 = *(const int*)(q8_values + q8_lane_base + 0u);
        const int q8_pack1 = *(const int*)(q8_values + q8_lane_base + 4u);
        const int q8_pack2 = *(const int*)(q8_values + q8_lane_base + 8u);
        const int q8_pack3 = *(const int*)(q8_values + q8_lane_base + 12u);
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned char* bp = weight + ((col_tile + c) * row_blocks + block) * 210u;
            const int sumi = antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1_q6_k_q8_1_dot16_sub(bp, sub, q8_pack0, q8_pack1, q8_pack2, q8_pack3);
            acc[c] = (q8_d * antfly_q6_k_sub_scale_f32(bp, sub)) * (float)sumi;
        }
    }

#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        const float sum = antfly_warp_reduce_sum_f32(acc[c]);
        if (lane == 0u) warp_partial[c][warp] = sum;
    }
    __syncthreads();
    if (tid != 0u) return;

    float best_value = -3.402823466e+38f;
    unsigned int best_index = 0xffffffffu;
#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        float value = 0.0f;
#pragma unroll
        for (unsigned int w = 0u; w < 5u; ++w) value += warp_partial[c][w];
        const unsigned int col = col_tile + c;
        if (value > best_value || (value == best_value && col < best_index)) {
            best_value = value;
            best_index = col;
        }
    }
    partial_values[global_tile] = best_value;
    partial_indices[global_tile] = best_index;
}

// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.
// kernel_id=antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1 plan_id=cuda/q6_k/rows_1/argmax/mmv
static __device__ __forceinline__ int antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1_q6_k_pack4(
    const unsigned char* ql,
    const unsigned char* qh,
    unsigned int nibble_shift,
    unsigned int qh_shift,
    unsigned int offset
) {
    const unsigned int q0 = ((unsigned int)(ql[offset + 0u] >> nibble_shift) & 0x0fu) | (((unsigned int)(qh[offset + 0u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q1 = ((unsigned int)(ql[offset + 1u] >> nibble_shift) & 0x0fu) | (((unsigned int)(qh[offset + 1u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q2 = ((unsigned int)(ql[offset + 2u] >> nibble_shift) & 0x0fu) | (((unsigned int)(qh[offset + 2u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int q3 = ((unsigned int)(ql[offset + 3u] >> nibble_shift) & 0x0fu) | (((unsigned int)(qh[offset + 3u] >> qh_shift) & 0x03u) << 4u);
    const unsigned int p0 = (q0 - 32u) & 0xffu;
    const unsigned int p1 = (q1 - 32u) & 0xffu;
    const unsigned int p2 = (q2 - 32u) & 0xffu;
    const unsigned int p3 = (q3 - 32u) & 0xffu;
    return (int)(p0 | (p1 << 8u) | (p2 << 16u) | (p3 << 24u));
}

static __device__ __forceinline__ int antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1_q6_k_q8_1_dot16_sub(
    const unsigned char* block,
    unsigned int sub,
    int q8_pack0,
    int q8_pack1,
    int q8_pack2,
    int q8_pack3
) {
    const unsigned int half = sub >> 3u;
    const unsigned int group = (sub & 7u) >> 1u;
    const unsigned int l_base = (sub & 1u) * 16u;
    const unsigned int ql_off = half * 64u + (group & 1u) * 32u;
    const unsigned int qh_off = half * 32u;
    const unsigned int qh_shift = group << 1u;
    const unsigned int nibble_shift = (group >> 1u) << 2u;
    const unsigned char* ql = block + ql_off + l_base;
    const unsigned char* qh = block + 128u + qh_off + l_base;
    int sumi = 0;
    sumi = __dp4a(antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1_q6_k_pack4(ql, qh, nibble_shift, qh_shift, 0u), q8_pack0, sumi);
    sumi = __dp4a(antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1_q6_k_pack4(ql, qh, nibble_shift, qh_shift, 4u), q8_pack1, sumi);
    sumi = __dp4a(antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1_q6_k_pack4(ql, qh, nibble_shift, qh_shift, 8u), q8_pack2, sumi);
    sumi = __dp4a(antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1_q6_k_pack4(ql, qh, nibble_shift, qh_shift, 12u), q8_pack3, sumi);
    return sumi;
}
extern "C" __global__ void antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1(
    float* partial_values,
    unsigned int* partial_indices,
    const unsigned char* q8_input,
    const unsigned char* weight,
    const int* suppress_token_ids,
    unsigned int rows,
    unsigned int in_dim,
    unsigned int out_dim,
    unsigned int suppress_count
) {
    (void)suppress_token_ids;
    const unsigned int cols = 8u;
    const unsigned int row_blocks = 15u;
    const unsigned int task_threads = 240u;
    if (rows != 1u || in_dim != 3840u || out_dim != 262144u || suppress_count != 0u || blockDim.x != 256u) return;

    const unsigned int global_tile = blockIdx.x;
    const unsigned int col_tile = global_tile * cols;
    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    __shared__ float warp_partial[8][8];
    float acc[8];
#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) acc[c] = 0.0f;

    if (tid < task_threads) {
        const unsigned int block = tid >> 4u;
        const unsigned int sub = tid & 15u;
        const unsigned int q8_sub_block = sub >> 1u;
        const unsigned int q8_lane_base = (sub & 1u) * 16u;
        const unsigned char* q8_bp = q8_input + (block * 8u + q8_sub_block) * 36u;
        const float q8_d = antfly_half_bits_to_float(((const unsigned short*)q8_bp)[0]);
        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
        const int q8_pack0 = *(const int*)(q8_values + q8_lane_base + 0u);
        const int q8_pack1 = *(const int*)(q8_values + q8_lane_base + 4u);
        const int q8_pack2 = *(const int*)(q8_values + q8_lane_base + 8u);
        const int q8_pack3 = *(const int*)(q8_values + q8_lane_base + 12u);
#pragma unroll
        for (unsigned int c = 0u; c < cols; ++c) {
            const unsigned char* bp = weight + ((col_tile + c) * row_blocks + block) * 210u;
            const int sumi = antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1_q6_k_q8_1_dot16_sub(bp, sub, q8_pack0, q8_pack1, q8_pack2, q8_pack3);
            acc[c] = (q8_d * antfly_q6_k_sub_scale_f32(bp, sub)) * (float)sumi;
        }
    }

#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        const float sum = antfly_warp_reduce_sum_f32(acc[c]);
        if (lane == 0u) warp_partial[c][warp] = sum;
    }
    __syncthreads();
    if (tid != 0u) return;

    float best_value = -3.402823466e+38f;
    unsigned int best_index = 0xffffffffu;
#pragma unroll
    for (unsigned int c = 0u; c < cols; ++c) {
        float value = 0.0f;
#pragma unroll
        for (unsigned int w = 0u; w < 8u; ++w) value += warp_partial[c][w];
        const unsigned int col = col_tile + c;
        if (value > best_value || (value == best_value && col < best_index)) {
            best_value = value;
            best_index = col;
        }
    }
    partial_values[global_tile] = best_value;
    partial_indices[global_tile] = best_index;
}
// quant-kernel-codegen:end generated CUDA runtime-wired dev matmul candidates

#include "../kernels/ragged_boundary_programs.cuh"
#include "../kernels/training_validation.cuh"
#include "../kernels/training_welford_layer_norm.cuh"
#include "../kernels/training_row_softmax.cuh"
// tile-codegen:begin normalization.direct.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// One block owns a contiguous, four-wide vocabulary row. Keep each lane's
// source addition order and round the final division once per probability.
extern "C" __global__ void antfly_row_softmax_f32_vec4_block1024(
    float* output, const float* input, unsigned width
) {
    __shared__ float partials[32];
    const size_t base = (size_t)blockIdx.x * width;
    const float* row = input + base;
    float maximum = antfly_training_softmax_vector_rows<0>(row, width, 0.0f);
    maximum = antfly_training_softmax_block_reduce<true>(maximum, partials);
    float sum = antfly_training_softmax_vector_rows<1>(row, width, maximum);
    sum = antfly_training_softmax_block_reduce<false>(sum, partials);
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
        output[base + i] = __fdiv_rn(expf(row[i] - maximum), sum);
    }
}
// tile-codegen:end normalization.direct.2 family
#include "../kernels/relative_attention_training.cuh"
#include "../kernels/gliner25_attention_fp32.cuh"

// Laya inference kernels. Keep outside compiler-owned generated regions.
// tile-codegen:begin attention.block.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_laya_local_attention_f32(
    float* dst,
    const float* q,
    const float* k,
    const float* v,
    const long long* mask,
    unsigned int batch,
    unsigned int seq_len,
    unsigned int num_heads,
    unsigned int head_dim,
    unsigned int radius
) {
    constexpr bool Local = true;
    const unsigned int head_major = 0u, causal = 0u, has_mask = 1u, bias_mode = 0u;
    const float* bias = nullptr;
#include "../kernels/block_local_attention.cuh"
}
// tile-codegen:end attention.block.1 family

// Laya action features use uncalibrated, padded-option-masked logits.
// One block owns each question; only thread zero reduces the at-most-20 options.
// tile-codegen:begin sequence.transforms.direct.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_laya_action_features_f32(
    float* dst, const float* hidden, const float* logits, const long long* markers,
    unsigned int batch, unsigned int seq, unsigned int count, unsigned int dim
) {
    const unsigned int row = blockIdx.x;
    if (row >= batch || count < 2u || count > 20u) return;
    for (unsigned int d = threadIdx.x; d < dim; d += blockDim.x)
        dst[row * (dim + 4u) + d] = hidden[row * seq * dim + d];
    if (threadIdx.x != 0u) return;
    float values[20];
    float maximum = -INFINITY;
    unsigned int valid = 0;
    for (unsigned int i = 0; i < count; ++i) {
        bool present = markers[row * count + i] >= 0;
        values[i] = present ? logits[row * count + i] : -1.0e4f;
        maximum = fmaxf(maximum, values[i]);
        valid += present;
    }
    float sum = 0.0f;
    for (unsigned int i = 0; i < count; ++i) sum += expf(values[i] - maximum);
    float first = 0.0f, second = 0.0f, entropy = 0.0f;
    for (unsigned int i = 0; i < count; ++i) {
        float p = expf(values[i] - maximum) / sum;
        entropy -= p * logf(fmaxf(p, 1.0e-9f));
        if (p > first) { second = first; first = p; }
        else second = fmaxf(second, p);
    }
    dst[row * (dim + 4u) + dim] = first;
    dst[row * (dim + 4u) + dim + 1u] = first - second;
    dst[row * (dim + 4u) + dim + 2u] = entropy / logf((float)valid);
    dst[row * (dim + 4u) + dim + 3u] = (float)valid / 255.0f;
}
// tile-codegen:end sequence.transforms.direct.3 family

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

// tile-codegen:begin attention.warp.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_laya_attention_warp_f32(
    float* dst, const float* q, const float* k, const float* v,
    const long long* mask, unsigned int batch, unsigned int seq,
    unsigned int heads, unsigned int dim, unsigned int radius
) {
    __shared__ float scores[512];
    antfly_small_warp_attention_impl<512u, false>(dst, q, k, v, mask, batch, seq, heads, dim, radius, scores);
}
// tile-codegen:end attention.warp.0 family

// tile-codegen:begin sequence.transforms.direct.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_laya_packed_geglu_f32(
    float* dst, const float* src, unsigned int rows, unsigned int width
) {
    unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= rows * width) return;
    unsigned int row = i / width, col = i % width;
    float x = src[(size_t)row * 2u * width + col];
    float gelu = isfinite(x) ? 0.5f * x * (1.0f + erff(x * 0.7071067811865476f)) : 0.0f;
    dst[i] = gelu * src[(size_t)row * 2u * width + width + col];
}
// tile-codegen:end sequence.transforms.direct.4 family

// Full-head split-half RoPE for the GLiNER ModernBERT encoder. One thread
// rotates a pair in both Q and K and copies V from the packed projection,
// avoiding three slices and repeated trigonometry in separate RoPE launches.
// tile-codegen:begin normalization.direct.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gliner_qkv_rope_f32(
    float* q, float* k, float* v, const float* packed,
    unsigned int batch, unsigned int sequence, unsigned int heads,
    unsigned int dimension, float theta
) {
    const unsigned int index = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int half = dimension / 2u;
    const unsigned int count = batch * sequence * heads * half;
    if (index >= count) return;
    const unsigned int chunk = index / half, d = index % half;
    const unsigned int row = chunk / heads, head = chunk % heads;
    const unsigned int hidden = heads * dimension;
    const unsigned int source = row * 3u * hidden + head * dimension + d;
    const unsigned int dest = chunk * dimension + d;
    const float frequency = 1.0f / powf(theta, (2.0f * (float)d) / (float)dimension);
    const float angle = (float)(row % sequence) * frequency;
    const float s = sinf(angle), c = cosf(angle);
    const float q0 = packed[source], q1 = packed[source + half];
    const float k0 = packed[source + hidden], k1 = packed[source + hidden + half];
    q[dest] = q0 * c - q1 * s;
    q[dest + half] = q0 * s + q1 * c;
    k[dest] = k0 * c - k1 * s;
    k[dest + half] = k0 * s + k1 * c;
    v[dest] = packed[source + 2u * hidden];
    v[dest + half] = packed[source + 2u * hidden + half];
}
// tile-codegen:end normalization.direct.1 family

// GLiNER ModernBERT: dynamic shared scores cover only the attended key
// window. Global layers support 8192 keys; local layers retain bounded scratch.
// tile-codegen:begin attention.warp.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gliner_encoder_attention_f32(
    float* dst, const float* q, const float* k, const float* v,
    const long long* mask, unsigned int batch, unsigned int seq,
    unsigned int heads, unsigned int dim, unsigned int radius
) {
    extern __shared__ float scores[];
    antfly_small_warp_attention_impl<8192u, true>(dst, q, k, v, mask, batch, seq, heads, dim, radius, scores);
}
// tile-codegen:end attention.warp.1 family

// Diagnostic mixed-precision GLiNER global and local attention. FP16 Q/K/V and
// probabilities feed tensor cores; online softmax and output accumulate F32.
// M32/N64 amortizes synchronization across four key fragments. Unlike the
// vision primitive this consumes per-document key masks, including empty rows.
// tile-codegen:begin attention.direct.25 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_gliner_encoder_attention_tc_f16(
    float* dst, const float* q, const float* k, const float* v,
    const long long* mask, unsigned int batch, unsigned int seq,
    unsigned int heads, unsigned int dim, unsigned int radius
) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 700
    constexpr unsigned int M = 32u, N = 64u, D = 64u, P = 72u, T = 256u; // Skew shared rows to avoid bank conflicts.
    if (!seq || seq > 8192u || dim != D || blockDim.x != T) return;
    const unsigned int tid = threadIdx.x, lane = tid & 31u, warp = tid >> 5u;
    const unsigned int tiles = (seq + M - 1u) / M;
    const unsigned int start = (blockIdx.x % tiles) * M;
    const unsigned int matrix = blockIdx.x / tiles, head = matrix % heads, b = matrix / heads;
    if (b >= batch) return;
    const unsigned int hidden = heads * D, head_off = head * D;
    __shared__ __align__(16) half qt[M * P], kt[N * P], vt[N * P], probabilities[M * N];
    __shared__ __align__(16) float scores[M * N], output[M * D];
    __shared__ float maximum[M], denominator[M], alpha[M];
    for (unsigned int i = tid; i < M * D; i += T) {
        const unsigned int row = i / D, d = i % D;
        qt[row * P + d] = __float2half_rn(start + row < seq ? q[(b * seq + start + row) * hidden + head_off + d] : 0.0f);
        output[i] = 0.0f;
    }
    if (tid < M) { maximum[tid] = -INFINITY; denominator[tid] = 0.0f; }
    __syncthreads();
    const unsigned int key_begin = start > radius ? ((start - radius) / N) * N : 0u;
    const unsigned int key_end = min(seq, start + M + radius);
    for (unsigned int key_start = key_begin; key_start < key_end; key_start += N) {
        for (unsigned int i = tid; i < D * N; i += T) {
            // Keep adjacent lanes on adjacent head dimensions. K is consumed
            // as a column-major D-by-N matrix, so neither global loads nor
            // shared stores need the strided sequence-axis transpose.
            const unsigned int n = i / D, d = i % D, key = key_start + n;
            const bool valid = key < seq && (!mask || mask[b * seq + key] != 0ll);
            const unsigned int offset = (b * seq + key) * hidden + head_off + d;
            kt[n * P + d] = __float2half_rn(valid ? k[offset] : 0.0f);
            vt[n * P + d] = __float2half_rn(valid ? v[offset] : 0.0f);
        }
        __syncthreads();
        const unsigned int qr = warp / 4u, kc = warp % 4u;
        ANTFLY_CUDA_WMMA_LIVE_DOT16_F32(dot, half, wmma::col_major, d, D, qt + qr * 16u * P + d, P, kt + kc * 16u * P + d, P, qf, kf)
        wmma::store_matrix_sync(scores + qr * 16u * N + kc * 16u, dot, N, wmma::mem_row_major);
        __syncthreads();
        #pragma unroll
        for (unsigned int group = 0u; group < 4u; ++group) {
            const unsigned int row = warp * 4u + group;
            float values[2];
            float next_max = -INFINITY;
            #pragma unroll
            for (unsigned int j = 0u; j < 2u; ++j) {
                const unsigned int n = lane + j * 32u, key = key_start + n;
                const unsigned int query = start + row;
                const bool valid = query < seq && key < seq && key + radius >= query && key <= query + radius &&
                    (!mask || mask[b * seq + key] != 0ll);
                values[j] = valid ? scores[row * N + n] * 0.125f : -INFINITY;
                next_max = fmaxf(next_max, values[j]);
            }
            ANTFLY_CUDA_ATTENTION_ONLINE_ROW64(__expf, probabilities[row * N + lane + j * 32u] = __float2half_rn(p);)
        }
        __syncthreads();
        for (unsigned int i = tid; i < M * D; i += T) output[i] *= alpha[i / D];
        __syncthreads();
        wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc;
        wmma::load_matrix_sync(acc, output + qr * 16u * D + kc * 16u, D, wmma::mem_row_major);
        ANTFLY_CUDA_WMMA_PV16_F32(
            unsigned int n = 0u; n < N; n += 16u,
            half, acc, probabilities + qr * 16u * N + n, N, vt + n * P + kc * 16u, P)
        wmma::store_matrix_sync(output + qr * 16u * D + kc * 16u, acc, D, wmma::mem_row_major);
        __syncthreads();
    }
    for (unsigned int i = tid; i < M * D; i += T) {
        const unsigned int row = i / D, d = i % D;
        if (start + row < seq)
            dst[(b * seq + start + row) * hidden + head_off + d] = denominator[row] > 0.0f ? output[i] / denominator[row] : 0.0f;
    }
#else
    (void)dst; (void)q; (void)k; (void)v; (void)mask; (void)batch; (void)seq; (void)heads; (void)dim; (void)radius;
#endif
}
// tile-codegen:end attention.direct.25 family

// Inference-only boundary attention uses the direct boundary descriptor ABI.
// A block owns one query/head and reduces 64 keys at a time, avoiding the
// per-key serial softmax recurrence of the generic boundary kernel. Query and
// key masks retain the boundary contract: padded query outputs are zero.
// tile-codegen:begin attention.direct.26 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gliner_boundary_attention_f32(
    const float* q, const float* k, const float* v, const float* qr,
    const float* kr, const float* buckets_f32, const float* mask_f32,
    const float* unused7, const float* unused8, const float* unused9,
    float* output, Gliner25BoundaryParams p, unsigned int work_items
) {
    const uint tid = threadIdx.x, lane = tid & 31u, warp = tid >> 5u;
    const uint sequence = p.dims[1], heads = p.dims[2], dim = p.dims[3];
    const uint h = blockIdx.x % heads, qi = (blockIdx.x / heads) % sequence;
    const uint b = blockIdx.x / (heads * sequence), hidden = heads * dim;
    const uint qo = (b * sequence + qi) * hidden + h * dim;
    const int* mask = reinterpret_cast<const int*>(mask_f32);
    const int* buckets = reinterpret_cast<const int*>(buckets_f32);
    if (mask[b * sequence + qi] == 0) {
        if (tid < dim) output[qo + tid] = 0.0f;
        return;
    }
    __shared__ float scores[64], weights[64], partial[4], state[3];
    __shared__ unsigned int invalid;
    if (tid == 0u) { state[0] = -INFINITY; state[1] = 0.0f; invalid = 0u; }
    float value = 0.0f, query[4];
    for (uint j = 0u; j < 4u; ++j)
        query[j] = lane + j * 32u < dim ? q[qo + lane + j * 32u] : 0.0f;
    const float scale = rsqrtf(3.0f * float(dim));
    __syncthreads();
    for (uint start = 0u; start < sequence; start += 64u) {
        const uint count = min(64u, sequence - start);
        for (uint slot = warp; slot < count; slot += 4u) {
            const uint ki = start + slot;
            float score = -INFINITY;
            if (mask[b * sequence + ki] != 0) {
                const int bucket = buckets[qi + sequence - 1u - ki];
                const bool legal = bucket >= 0 && uint(bucket) < p.dims[4];
                if (!legal && lane == 0u) atomicOr(&invalid, 1u);
                const uint ko = (b * sequence + ki) * hidden + h * dim;
                const uint ro = (legal ? uint(bucket) : 0u) * hidden + h * dim;
                float cc = 0.0f, cp = 0.0f, pc = 0.0f;
                for (uint j = 0u; j < 4u; ++j) {
                    const uint d = lane + j * 32u;
                    if (d < dim) {
                        const float kv = k[ko + d];
                        cc += query[j] * kv;
                        cp += query[j] * kr[ro + d];
                        pc += kv * qr[ro + d];
                    }
                }
                score = (gliner25_warp_sum(cc) + gliner25_warp_sum(cp) + gliner25_warp_sum(pc)) * scale;
                if (!isfinite(score) && lane == 0u) atomicOr(&invalid, 1u);
            }
            if (lane == 0u) scores[slot] = score;
        }
        __syncthreads();
        float maximum = tid < count ? scores[tid] : -INFINITY;
        maximum = gliner25_warp_max(maximum);
        if (lane == 0u) partial[warp] = maximum;
        __syncthreads();
        if (tid == 0u) {
            maximum = state[0];
            for (uint i = 0u; i < 4u; ++i) maximum = fmaxf(maximum, partial[i]);
            state[2] = state[1] == 0.0f ? 0.0f : expf(state[0] - maximum);
            state[0] = maximum;
        }
        __syncthreads();
        float sum = tid < count && scores[tid] != -INFINITY ? expf(scores[tid] - state[0]) : 0.0f;
        if (tid < count) weights[tid] = sum;
        sum = gliner25_warp_sum(sum);
        if (lane == 0u) partial[warp] = sum;
        __syncthreads();
        if (tid == 0u) {
            sum = 0.0f;
            for (uint i = 0u; i < 4u; ++i) sum += partial[i];
            state[1] = state[1] * state[2] + sum;
        }
        if (tid < dim) {
            value *= state[2];
            for (uint i = 0u; i < count; ++i)
                if (weights[i] != 0.0f)
                    value += weights[i] * v[(b * sequence + start + i) * hidden + h * dim + tid];
        }
        __syncthreads();
    }
    if (tid < dim) output[qo + tid] = invalid == 0u && state[1] > 0.0f ? value / state[1] : NAN;
}
// tile-codegen:end attention.direct.26 family

// Diagnostic boundary FP16 attention: compact relative tiles use the exact
// processor bucket map. Model storage, heads, softmax, and outputs remain F32.
// tile-codegen:begin attention.direct.27 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_gliner_boundary_attention_tc_f16(ANTFLY_CUDA_GLINER_BOUNDARY_PARAMS) {
    const unsigned int batch = p.dims[0], seq_len = p.dims[1], num_heads = p.dims[2], head_dim = p.dims[3];
    const int* mask = reinterpret_cast<const int*>(mask_values);
    const int* buckets = reinterpret_cast<const int*>(bucket_values);
    constexpr unsigned int kThreads = 256u;
    constexpr unsigned int kQueryTile = 16u;
    constexpr unsigned int kKeyTile = 32u;
    constexpr unsigned int kHeadDim = 64u;
    constexpr unsigned int kPitch = 72u;
    constexpr unsigned int kRelTile = kQueryTile + kKeyTile - 1u;
    constexpr unsigned int kRelPitch = 48u; // WMMA requires a 16-column tail.
    constexpr float kNegInf = -3.402823466e+38f;
    if (seq_len == 0u || seq_len > 16384u || head_dim != kHeadDim || blockDim.x != kThreads) return;

    const unsigned int tid = threadIdx.x;
    const unsigned int lane = tid & 31u;
    const unsigned int warp = tid >> 5u;
    const unsigned int query_tiles = (seq_len + kQueryTile - 1u) / kQueryTile;
    const unsigned int block = blockIdx.x;
    const unsigned int query_tile = block % query_tiles;
    const unsigned int matrix = block / query_tiles;
    const unsigned int head = matrix % num_heads;
    const unsigned int b = matrix / num_heads;
    if (b >= batch) return;

    const unsigned int hidden = num_heads * kHeadDim;
    const unsigned int head_off = head * kHeadDim;
    const unsigned int query_start = query_tile * kQueryTile;
    const float scale = rsqrtf((float)(kHeadDim * 3u));

    __shared__ __align__(16) half q_tile[kQueryTile * kPitch];
    // The same coalesced [N,D] storage serves row-major A and column-major B.
    __shared__ __align__(16) half k_rows[kKeyTile * kPitch];
    __shared__ __align__(16) half v_tile[kKeyTile * kPitch];
    // Relative tensors use [R,D] storage and column-major WMMA B views.
    __shared__ __align__(16) half qr_tile[kPitch * kRelPitch];
    __shared__ __align__(16) half kr_tile[kPitch * kRelPitch];
    __shared__ __align__(16) float scores[kQueryTile * kKeyTile];
    __shared__ __align__(16) float c2p_scores[kQueryTile * kRelPitch];
    __shared__ __align__(16) float p2c_scores[kKeyTile * kRelPitch];
    __shared__ __align__(16) half probabilities[kQueryTile * kKeyTile];
    __shared__ __align__(16) float output[kQueryTile * kHeadDim];
    __shared__ float running_max[kQueryTile];
    __shared__ float running_sum[kQueryTile];
    __shared__ float row_alpha[kQueryTile];
    __shared__ unsigned int invalid[kQueryTile];

    for (unsigned int index = tid; index < kQueryTile * kHeadDim; index += kThreads) {
        const unsigned int row = index / kHeadDim;
        const unsigned int d = index - row * kHeadDim;
        const unsigned int qi = query_start + row;
        q_tile[row * kPitch + d] = qi < seq_len ? __float2half_rn(q[(b * seq_len + qi) * hidden + head_off + d]) : __float2half_rn(0.0f);
        output[index] = 0.0f;
    }
    if (tid < kQueryTile) {
        running_max[tid] = kNegInf;
        running_sum[tid] = 0.0f;
        invalid[tid] = 0u;
    }
    __syncthreads();

    for (unsigned int key_start = 0u; key_start < seq_len; key_start += kKeyTile) {
        // The relative window spans r=(query_start - key_start) +
        // [-(N-1), M-1], exactly the values needed by this score tile.
        const int rel_low = (int)query_start + (int)seq_len - 1 - ((int)key_start + (int)kKeyTile - 1);
        for (unsigned int index = tid; index < kHeadDim * kKeyTile; index += kThreads) {
            const unsigned int n = index / kHeadDim;
            const unsigned int d = index % kHeadDim;
            const unsigned int ki = key_start + n;
            const float kval = ki < seq_len && mask[b * seq_len + ki] != 0 ? k[(b * seq_len + ki) * hidden + head_off + d] : 0.0f;
            k_rows[n * kPitch + d] = __float2half_rn(kval);
            v_tile[n * kPitch + d] = __float2half_rn(ki < seq_len && mask[b * seq_len + ki] != 0 ? v[(b * seq_len + ki) * hidden + head_off + d] : 0.0f);
        }
        for (unsigned int index = tid; index < kHeadDim * kRelPitch; index += kThreads) {
            const unsigned int r = index / kHeadDim;
            const unsigned int d = index % kHeadDim;
            const int rel = rel_low + (int)r;
            const int bucket = r < kRelTile && rel >= 0 && rel < (int)(seq_len * 2u - 1u) ? buckets[rel] : -1;
            const bool valid = bucket >= 0 && (unsigned int)bucket < p.dims[4];
            const float qrv = valid ? q_r[(unsigned int)bucket * hidden + head_off + d] : 0.0f;
            const float krv = valid ? k_r[(unsigned int)bucket * hidden + head_off + d] : 0.0f;
            qr_tile[r * kPitch + d] = __float2half_rn(qrv);
            kr_tile[r * kPitch + d] = __float2half_rn(krv);
        }
        __syncthreads();

        // Q*K^T: two 16x16 fragments, one per warp.
        if (warp < 2u) {
            ANTFLY_CUDA_WMMA_DOT16_F32(
                half, wmma::col_major, kHeadDim,
                q_tile + d0, kPitch,
                k_rows + warp * 16u * kPitch + d0, kPitch,
                scores + warp * 16u, kKeyTile)
        }

        // Q*Kr^T: three compact relative columns. Warp 2 handles chunks 0/2
        // and warp 3 handles chunk 1, keeping all relative gathers local.
        if (warp == 2u || warp == 3u) {
            const unsigned int first_chunk = warp == 2u ? 0u : 1u;
            for (unsigned int chunk = first_chunk; chunk < 3u; chunk += 2u) {
                ANTFLY_CUDA_WMMA_DOT16_F32(
                    half, wmma::col_major, kHeadDim,
                    q_tile + d0, kPitch,
                    kr_tile + chunk * 16u * kPitch + d0, kPitch,
                    c2p_scores + chunk * 16u, kRelPitch)
            }
        }

        // K*Qr^T: six compact relative fragments.  The result is indexed by
        // key row so the p2c diagonal is a simple shared-memory gather.
        if (warp >= 4u) {
            for (unsigned int work = warp - 4u; work < 6u; work += 4u) {
                const unsigned int key_chunk = work / 3u;
                const unsigned int rel_chunk = work - key_chunk * 3u;
                ANTFLY_CUDA_WMMA_DOT16_F32(
                    half, wmma::col_major, kHeadDim,
                    k_rows + (key_chunk * 16u) * kPitch + d0, kPitch,
                    qr_tile + rel_chunk * 16u * kPitch + d0, kPitch,
                    p2c_scores + (key_chunk * 16u) * kRelPitch + rel_chunk * 16u, kRelPitch)
            }
        }
        __syncthreads();

        // Eight warps each normalize two query rows.  Scores are kept F32;
        // only the matrix-A probabilities are narrowed for the P*V MMA.
        #pragma unroll
        for (unsigned int sub = 0u; sub < 2u; ++sub) {
            const unsigned int m = warp * 2u + sub;
            const unsigned int qi = query_start + m;
            const unsigned int ki = key_start + lane;
            float score = kNegInf;
            if (qi < seq_len && ki < seq_len && mask[b * seq_len + ki] != 0) {
                const unsigned int rel = m + kKeyTile - 1u - lane;
                score = (scores[m * kKeyTile + lane] + c2p_scores[m * kRelPitch + rel] + p2c_scores[lane * kRelPitch + rel]) * scale;
                const int bucket = buckets[qi + seq_len - 1u - ki];
                if (bucket < 0 || (unsigned int)bucket >= p.dims[4] || !isfinite(score)) atomicOr(&invalid[m], 1u);
            }
            scores[m * kKeyTile + lane] = score;
            float tile_max = score;
            #pragma unroll
            for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) tile_max = fmaxf(tile_max, __shfl_down_sync(0xffffffffu, tile_max, offset));
            tile_max = __shfl_sync(0xffffffffu, tile_max, 0u);
            const float old_max = running_max[m];
            const float next_max = fmaxf(old_max, tile_max);
            const float alpha = old_max > kNegInf * 0.5f ? expf(old_max - next_max) : 0.0f;
            const float beta = score > kNegInf * 0.5f ? expf(score - next_max) : 0.0f;
            float tile_sum = beta;
            #pragma unroll
            for (unsigned int offset = 16u; offset > 0u; offset >>= 1u) tile_sum += __shfl_down_sync(0xffffffffu, tile_sum, offset);
            tile_sum = __shfl_sync(0xffffffffu, tile_sum, 0u);
            probabilities[m * kKeyTile + lane] = __float2half_rn(beta);
            if (lane == 0u) {
                running_max[m] = next_max;
                running_sum[m] = running_sum[m] * alpha + tile_sum;
                row_alpha[m] = alpha;
            }
        }
        __syncthreads();

        for (unsigned int index = tid; index < kQueryTile * kHeadDim; index += kThreads) {
            output[index] *= row_alpha[index / kHeadDim];
        }
        __syncthreads();

        // P*V: four output-D fragments, accumulated into the online F32
        // output state.  This is the only value path; no probability tensor
        // ever reaches device memory.
        if (warp < 4u) {
            wmma::fragment<wmma::accumulator, 16, 16, 16, float> acc;
            wmma::load_matrix_sync(acc, output + warp * 16u, kHeadDim, wmma::mem_row_major);
            ANTFLY_CUDA_WMMA_PV16_F32(
                unsigned int key_chunk = 0u; key_chunk < 2u; ++key_chunk,
                half, acc, probabilities + key_chunk * 16u, kKeyTile, v_tile + (key_chunk * 16u) * kPitch + warp * 16u, kPitch)
            wmma::store_matrix_sync(output + warp * 16u, acc, kHeadDim, wmma::mem_row_major);
        }
        __syncthreads();
    }

    for (unsigned int index = tid; index < kQueryTile * kHeadDim; index += kThreads) {
        const unsigned int m = index / kHeadDim;
        const unsigned int d = index - m * kHeadDim;
        const unsigned int qi = query_start + m;
        if (qi < seq_len) {
            const float denom = running_sum[m];
            dst[(b * seq_len + qi) * hidden + head_off + d] = mask[b * seq_len + qi] == 0 ? 0.0f :
                (invalid[m] == 0u && denom > 0.0f ? output[index] / denom : NAN);
        }
    }
}
// tile-codegen:end attention.direct.27 family

// Long global attention reuses each K/V tile across 64 queries. The online
// output lives in WMMA fragments; score storage becomes probabilities and a
// 32-row rescaling scratch after every lane has consumed its scores.
// tile-codegen:begin attention.direct.28 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_gliner_encoder_attention_tc_f16_m64(
    float* dst, const float* q, const float* k, const float* v,
    const long long* mask, unsigned int batch, unsigned int seq,
    unsigned int heads, unsigned int dim, unsigned int radius
) {
    constexpr unsigned int M = 64u, N = 64u, D = 64u, P = 72u, S = 68u, T = 256u;
    if (!seq || seq > 8192u || dim != D || radius < seq || blockDim.x != T) return;
    const unsigned int tid = threadIdx.x, lane = tid & 31u, warp = tid >> 5u;
    const unsigned int tiles = (seq + M - 1u) / M;
    const unsigned int start = (blockIdx.x % tiles) * M;
    const unsigned int matrix = blockIdx.x / tiles, head = matrix % heads, b = matrix / heads;
    if (b >= batch) return;
    const unsigned int hidden = heads * D, head_off = head * D;
    __shared__ __align__(16) half qt[M * P], kt[N * P], vt[N * P];
    __shared__ __align__(16) float shared_scores[M * P / 2u + 32u * S];
    half* probabilities = reinterpret_cast<half*>(shared_scores);
    float* scratch = shared_scores + M * P / 2u;
    __shared__ float maximum[M], denominator[M], alpha[M];
    wmma::fragment<wmma::accumulator, 16, 16, 16, float> output[2];
    #pragma unroll
    for (unsigned int g = 0u; g < 2u; ++g) wmma::fill_fragment(output[g], 0.0f);
    for (unsigned int i = tid; i < M * D; i += T) {
        const unsigned int row = i / D, d = i % D;
        qt[row * P + d] = __float2half_rn(start + row < seq ? q[(b * seq + start + row) * hidden + head_off + d] : 0.0f);
    }
    if (tid < M) { maximum[tid] = -INFINITY; denominator[tid] = 0.0f; }
    __syncthreads();
    for (unsigned int key_start = 0u; key_start < seq; key_start += N) {
        for (unsigned int i = tid; i < N * D; i += T) {
            const unsigned int row = i / D, d = i % D, key = key_start + row;
            const bool valid = key < seq && (!mask || mask[b * seq + key] != 0ll);
            const unsigned int offset = (b * seq + key) * hidden + head_off + d;
            kt[row * P + d] = __float2half_rn(valid ? k[offset] : 0.0f);
            vt[row * P + d] = __float2half_rn(valid ? v[offset] : 0.0f);
        }
        __syncthreads();
        #pragma unroll
        for (unsigned int g = 0u; g < 2u; ++g) {
            const unsigned int qr = warp / 4u + g * 2u, kc = warp % 4u;
            ANTFLY_CUDA_WMMA_LIVE_DOT16_F32(dot, half, wmma::col_major, d, D, qt + qr * 16u * P + d, P, kt + kc * 16u * P + d, P, qf, kf)
            wmma::store_matrix_sync(shared_scores + qr * 16u * S + kc * 16u, dot, S, wmma::mem_row_major);
        }
        __syncthreads();
        float staged_probabilities[8][2];
        #pragma unroll
        for (unsigned int g = 0u; g < 8u; ++g) {
            const unsigned int row = warp * 8u + g;
            float values[2], next_max = -INFINITY;
            #pragma unroll
            for (unsigned int j = 0u; j < 2u; ++j) {
                const unsigned int n = lane + j * 32u, key = key_start + n;
                const bool valid = start + row < seq && key < seq && (!mask || mask[b * seq + key] != 0ll);
                values[j] = valid ? shared_scores[row * S + n] * 0.125f : -INFINITY;
                next_max = fmaxf(next_max, values[j]);
            }
            ANTFLY_CUDA_ATTENTION_ONLINE_ROW64(__expf, staged_probabilities[g][j] = p;)
        }
        ANTFLY_CUDA_ATTENTION_PUBLISH_HALF_ROWS64()
        ANTFLY_CUDA_ATTENTION_PV_ROWS64(vt)
    }
    #pragma unroll
    for (unsigned int g = 0u; g < 2u; ++g) {
        wmma::store_matrix_sync(scratch + (warp / 4u) * 16u * S + (warp % 4u) * 16u, output[g], S, wmma::mem_row_major);
        __syncthreads();
        for (unsigned int i = tid; i < 32u * D; i += T) {
            const unsigned int row = g * 32u + i / D, d = i % D;
            if (start + row < seq)
                dst[(b * seq + start + row) * hidden + head_off + d] = denominator[row] > 0.0f ? scratch[(i / D) * S + d] / denominator[row] : 0.0f;
        }
        __syncthreads();
    }
}

// tile-codegen:end attention.direct.28 family

// Wider direct boundary attention for sequences of at least 512 tokens.
// Query/key fragments stay in registers; 16-column relative tiles scatter
// only their diagonal gathers. This requires no global relative-product cache
// and preserves the same admitted workspace contract as the short tile.
// M64 attention owns one acquisition/online-update/publication schedule.
// Compact run discovery and relative scatter remain distinct static policies;
// the ordinary policy allocates none of the compact policy's run workspace.


// tile-codegen:begin attention.ragged_tc.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_gliner_boundary_attention_tc_f16_m64(ANTFLY_CUDA_GLINER_BOUNDARY_PARAMS) {
    constexpr bool Compact = false;
#include "../kernels/relative_attention_tensor_rows64.cuh"
}
// tile-codegen:end attention.ragged_tc.0 family

// Long-sequence direct attention. Adjacent equal relative buckets share one
// product; the run list is derived from every actual bucket, so arbitrary
// non-monotonic maps remain correct. Products, score addition and expf retain
// the wider tile's arithmetic. No global cache or additional workspace.
// tile-codegen:begin attention.ragged_tc.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_gliner_boundary_attention_tc_f16_compact(ANTFLY_CUDA_GLINER_BOUNDARY_PARAMS) {
    constexpr bool Compact = true;
#include "../kernels/relative_attention_tensor_rows64.cuh"
}
// tile-codegen:end attention.ragged_tc.1 family

// Native Attention Matching repeat-only kernels; host dispatch is opt-in.
#include "../../../graph/templates/cuda_gqa_repeat_split_f16.cuh"
// Append inference-only kernels so existing kernel numbering stays stable.
#include "../kernels/encoder_fused_programs.cuh"

// Additional tuned operation schedules retain their historical device entry points.
#include "../kernels/rms_q8_1_register_rows.cuh"
#include "../kernels/quant_rows_prefetch_l2.cuh"

// tile-codegen:begin attention.cross_split_hd64.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include <cuda_fp16.h>
// Dense BSHD layout and KV dtype are static program properties. The key tile
// is 128 over four warps. Scores: eight lanes own a key, each reading eight
// head dimensions with 16-byte loads, folded by three butterfly shuffles.
// P*V: every warp takes every fourth key, each lane two adjacent dimensions,
// and the four warp partials are summed (0+1)+(2+3). The partial layout
// (maximum, weight sum, 64 numerators) is the merge kernel's.
// No runtime dtype/layout switch occurs in the arithmetic body.
template<typename Kv> struct AntflyCrossKvLoad;
template<> struct AntflyCrossKvLoad<float> {
    __device__ static void load8(const float* p, float* out) {
        const float4 a = *reinterpret_cast<const float4*>(p), b = *reinterpret_cast<const float4*>(p + 4);
        out[0] = a.x; out[1] = a.y; out[2] = a.z; out[3] = a.w; out[4] = b.x; out[5] = b.y; out[6] = b.z; out[7] = b.w;
    }
    __device__ static float2 load2(const float* p) { return *reinterpret_cast<const float2*>(p); }
};
template<> struct AntflyCrossKvLoad<__half> {
    __device__ static void load8(const __half* p, float* out) {
        const uint4 raw = *reinterpret_cast<const uint4*>(p);
        const __half2* h = reinterpret_cast<const __half2*>(&raw);
#pragma unroll
        for (int i = 0; i < 4; ++i) { const float2 f = __half22float2(h[i]); out[2 * i] = f.x; out[2 * i + 1] = f.y; }
    }
    __device__ static float2 load2(const __half* p) { return __half22float2(*reinterpret_cast<const __half2*>(p)); }
};
struct AntflyCrossBshd64 {
    __device__ static size_t row(unsigned batch, unsigned token, unsigned tokens, unsigned head, unsigned heads) {
        return ((size_t(batch) * tokens + token) * heads + head) * 64;
    }
};
// `scores` holds KeyTile floats; `weights` holds 2 * KeyTile + 256 (16-byte aligned).
template<typename Kv, typename Layout, unsigned KeyTile>
__device__ void antfly_cross_split_hd64_impl(float* partial, const float* q,
    const Kv* k, const Kv* v, const long long* mask,
    unsigned queries, unsigned keys, unsigned heads, unsigned splits,
    float* scores, float* weights) {
    static_assert(KeyTile == 128, "four-warp key schedule");
    const unsigned t = threadIdx.x, lane = t % 32, warp = t / 32;
    const unsigned h = blockIdx.x % heads, row = blockIdx.x / heads;
    const unsigned b = row / queries, qi = row % queries, start = blockIdx.y * KeyTile;
    const float* qr = q + Layout::row(b, qi, queries, h, heads);
    const unsigned sub = lane / 8, part = lane % 8;
    float qv[8];
    {
        const float4 a = *reinterpret_cast<const float4*>(qr + part * 8), c = *reinterpret_cast<const float4*>(qr + part * 8 + 4);
        qv[0] = a.x; qv[1] = a.y; qv[2] = a.z; qv[3] = a.w; qv[4] = c.x; qv[5] = c.y; qv[6] = c.z; qv[7] = c.w;
    }
    for (unsigned j = warp * 4 + sub; j < KeyTile; j += 16) {
        const unsigned key = start + j;
        const bool valid = key < keys && (!mask || mask[size_t(b) * keys + key]);
        float dot = 0;
        if (valid) {
            float kv[8];
            AntflyCrossKvLoad<Kv>::load8(k + Layout::row(b, key, keys, h, heads) + part * 8, kv);
#pragma unroll
            for (int i = 0; i < 8; ++i) dot = fmaf(qv[i], kv[i], dot);
        }
        dot += __shfl_xor_sync(0xffffffff, dot, 4);
        dot += __shfl_xor_sync(0xffffffff, dot, 2);
        dot += __shfl_xor_sync(0xffffffff, dot, 1);
        if (part == 0) scores[j] = valid ? dot * 0.125f : -INFINITY;
    }
    __syncthreads();
    float maximum = scores[t];
    for (unsigned off = 16; off; off >>= 1)
        maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffff, maximum, off));
    if (lane == 0) weights[KeyTile + warp] = maximum;
    __syncthreads();
    maximum = fmaxf(fmaxf(weights[KeyTile], weights[KeyTile + 1]), fmaxf(weights[KeyTile + 2], weights[KeyTile + 3]));
    float weight = isfinite(maximum) ? expf(scores[t] - maximum) : 0;
    weights[t] = weight;
    __syncthreads();
    float2 acc = make_float2(0, 0);
    const unsigned limit = min(KeyTile, keys > start ? keys - start : 0u);
    for (unsigned j = warp; j < limit; j += 4) {
        const float w = weights[j];
        const float2 value = AntflyCrossKvLoad<Kv>::load2(v + Layout::row(b, start + j, keys, h, heads) + lane * 2);
        acc.x = fmaf(w, value.x, acc.x);
        acc.y = fmaf(w, value.y, acc.y);
    }
    reinterpret_cast<float2*>(weights + 2 * KeyTile)[warp * 32 + lane] = acc;
    for (unsigned off = 16; off; off >>= 1)
        weight += __shfl_down_sync(0xffffffff, weight, off);
    if (lane == 0) scores[warp] = weight;
    __syncthreads();
    float* out = partial + (size_t(blockIdx.x) * splits + blockIdx.y) * 66;
    if (t < 64) {
        const float* sums = weights + 2 * KeyTile;
        out[t + 2] = (sums[t] + sums[64 + t]) + (sums[128 + t] + sums[192 + t]);
    }
    if (t == 0) { out[0] = maximum; out[1] = scores[0] + scores[1] + scores[2] + scores[3]; }
}
extern "C" __global__ void antfly_cross_split_hd64_f32(float* partial,
    const float* q, const float* k, const float* v, const long long* mask,
    unsigned queries, unsigned keys, unsigned heads, unsigned splits) {
    __shared__ __align__(16) float scores[128], weights[2 * 128 + 256];
    antfly_cross_split_hd64_impl<float, AntflyCrossBshd64, 128>(partial, q, k, v, mask,
        queries, keys, heads, splits, scores, weights);
}
// tile-codegen:end attention.cross_split_hd64.0 family

// tile-codegen:begin attention.cross_split_hd64.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_cross_split_hd64_f16(float* partial,
    const float* q, const __half* k, const __half* v, const long long* mask,
    unsigned queries, unsigned keys, unsigned heads, unsigned splits) {
    __shared__ __align__(16) float scores[128], weights[2 * 128 + 256];
    antfly_cross_split_hd64_impl<__half, AntflyCrossBshd64, 128>(partial, q, k, v, mask,
        queries, keys, heads, splits, scores, weights);
}
// tile-codegen:end attention.cross_split_hd64.1 family

// tile-codegen:begin attention.cross_split_hd64.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_cross_split_hd64_merge_f32(float* out,
    const float* partial, unsigned splits) {
    const unsigned c = threadIdx.x;
    const float* base = partial + size_t(blockIdx.x) * splits * 66;
    float maximum = -INFINITY;
    for (unsigned s = 0; s < splits; ++s) maximum = fmaxf(maximum, base[s * 66]);
    float numerator = 0, denominator = 0;
    for (unsigned s = 0; s < splits; ++s) {
        const float* p = base + s * 66;
        const float scale = isfinite(p[0]) ? expf(p[0] - maximum) : 0;
        numerator += p[c + 2] * scale;
        denominator += p[1] * scale;
    }
    out[size_t(blockIdx.x) * 64 + c] = denominator > 0 ? numerator / denominator : 0;
}
// tile-codegen:end attention.cross_split_hd64.2 family

// tile-codegen:begin attention.flash_unmasked_hd64.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include <cuda_fp16.h>
// Unmasked token-major attention over width-64 heads with F32 query, key,
// value and output planes ([batch, sequence, heads * 64]). One CTA owns
// Warps * 16 query rows of one head; each warp holds its 16 rows' query
// fragments (pre-scaled, rounded to F16) in registers for the whole key loop.
// Key tiles of 64 are staged once per CTA as F16, keys row-major and values
// transposed, so both products read 32-bit shared words in mma.sync
// m16n8k16 (F16 operands, F32 accumulators) fragment order. The online
// softmax state and the output accumulators stay in F32 registers; the
// probabilities are rounded to F16 for the P*V product. Keys past the end are
// excluded; rows past the end are not written. A row with no finite score
// writes zeros.
__device__ __forceinline__ void antfly_flash_mma_m16n8k16_f16(float* c, const uint32_t* a, const uint32_t* b) {
    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\n"
                 : "+f"(c[0]), "+f"(c[1]), "+f"(c[2]), "+f"(c[3])
                 : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b[0]), "r"(b[1]));
}
__device__ __forceinline__ uint32_t antfly_flash_pack_half2(float lo, float hi) {
    __half2 h = __floats2half2_rn(lo, hi);
    return *reinterpret_cast<uint32_t*>(&h);
}
template <unsigned Warps>
__device__ __forceinline__ void antfly_flash_attention_unmasked_f16_hd64_impl(float* __restrict__ out, const float* __restrict__ q,
    const float* __restrict__ k, const float* __restrict__ v, unsigned seq, unsigned heads, float scale) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    constexpr unsigned D = 64, KT = 64, P = 72; // padded F16 row stride: conflict-free fragment reads
    constexpr unsigned M = Warps * 16;
    __shared__ __align__(16) half ks[KT * P];
    __shared__ __align__(16) half vt[D * P];
    const unsigned tid = threadIdx.x, lane = tid & 31u, warp = tid >> 5u;
    const unsigned qblocks = (seq + M - 1) / M;
    const unsigned qb = blockIdx.x % qblocks, h = (blockIdx.x / qblocks) % heads, b = blockIdx.x / (qblocks * heads);
    const unsigned hidden = heads * D;
    const size_t base = (size_t)b * seq * hidden + h * D;
    const unsigned r0 = qb * M + warp * 16 + lane / 4, r1 = r0 + 8;
    const unsigned c = (lane % 4) * 2;
    uint32_t qa[4][4];
#pragma unroll
    for (unsigned step = 0; step < 4; ++step) {
        const unsigned d0 = step * 16 + c;
        const float2 x0 = r0 < seq ? *reinterpret_cast<const float2*>(q + base + (size_t)r0 * hidden + d0) : make_float2(0, 0);
        const float2 x1 = r1 < seq ? *reinterpret_cast<const float2*>(q + base + (size_t)r1 * hidden + d0) : make_float2(0, 0);
        const float2 x2 = r0 < seq ? *reinterpret_cast<const float2*>(q + base + (size_t)r0 * hidden + d0 + 8) : make_float2(0, 0);
        const float2 x3 = r1 < seq ? *reinterpret_cast<const float2*>(q + base + (size_t)r1 * hidden + d0 + 8) : make_float2(0, 0);
        qa[step][0] = antfly_flash_pack_half2(x0.x * scale, x0.y * scale);
        qa[step][1] = antfly_flash_pack_half2(x1.x * scale, x1.y * scale);
        qa[step][2] = antfly_flash_pack_half2(x2.x * scale, x2.y * scale);
        qa[step][3] = antfly_flash_pack_half2(x3.x * scale, x3.y * scale);
    }
    float o[8][4];
#pragma unroll
    for (unsigned i = 0; i < 8; ++i) o[i][0] = o[i][1] = o[i][2] = o[i][3] = 0.f;
    float m0 = -INFINITY, m1 = -INFINITY, l0 = 0.f, l1 = 0.f;
    for (unsigned key0 = 0; key0 < seq; key0 += KT) {
        __syncthreads();
        for (unsigned i = tid; i < KT * D / 4; i += Warps * 32) {
            const unsigned row = i / (D / 4), d = (i % (D / 4)) * 4, key = key0 + row;
            float4 kv = make_float4(0, 0, 0, 0), vv = make_float4(0, 0, 0, 0);
            if (key < seq) {
                kv = *reinterpret_cast<const float4*>(k + base + (size_t)key * hidden + d);
                vv = *reinterpret_cast<const float4*>(v + base + (size_t)key * hidden + d);
            }
            *reinterpret_cast<uint32_t*>(ks + row * P + d) = antfly_flash_pack_half2(kv.x, kv.y);
            *reinterpret_cast<uint32_t*>(ks + row * P + d + 2) = antfly_flash_pack_half2(kv.z, kv.w);
            vt[(d + 0) * P + row] = __float2half_rn(vv.x);
            vt[(d + 1) * P + row] = __float2half_rn(vv.y);
            vt[(d + 2) * P + row] = __float2half_rn(vv.z);
            vt[(d + 3) * P + row] = __float2half_rn(vv.w);
        }
        __syncthreads();
        float s[8][4];
#pragma unroll
        for (unsigned n = 0; n < 8; ++n) {
            s[n][0] = s[n][1] = s[n][2] = s[n][3] = 0.f;
#pragma unroll
            for (unsigned step = 0; step < 4; ++step) {
                uint32_t frag[2];
                const half* kp = ks + (n * 8 + lane / 4) * P + step * 16 + c;
                frag[0] = *reinterpret_cast<const uint32_t*>(kp);
                frag[1] = *reinterpret_cast<const uint32_t*>(kp + 8);
                antfly_flash_mma_m16n8k16_f16(s[n], qa[step], frag);
            }
        }
        if (key0 + KT > seq) {
#pragma unroll
            for (unsigned n = 0; n < 8; ++n) {
                const unsigned key = key0 + n * 8 + c;
                if (key >= seq) { s[n][0] = -INFINITY; s[n][2] = -INFINITY; }
                if (key + 1 >= seq) { s[n][1] = -INFINITY; s[n][3] = -INFINITY; }
            }
        }
        float next0 = m0, next1 = m1;
#pragma unroll
        for (unsigned n = 0; n < 8; ++n) {
            next0 = fmaxf(next0, fmaxf(s[n][0], s[n][1]));
            next1 = fmaxf(next1, fmaxf(s[n][2], s[n][3]));
        }
        next0 = fmaxf(next0, __shfl_xor_sync(0xffffffff, next0, 1));
        next0 = fmaxf(next0, __shfl_xor_sync(0xffffffff, next0, 2));
        next1 = fmaxf(next1, __shfl_xor_sync(0xffffffff, next1, 1));
        next1 = fmaxf(next1, __shfl_xor_sync(0xffffffff, next1, 2));
        // A row with no finite score so far keeps a zero state.
        const float base0 = isfinite(next0) ? next0 : 0.f, base1 = isfinite(next1) ? next1 : 0.f;
        const float a0 = expf(m0 - base0), a1 = expf(m1 - base1);
        m0 = next0;
        m1 = next1;
        float sum0 = 0.f, sum1 = 0.f;
        uint32_t pa[4][4];
#pragma unroll
        for (unsigned n = 0; n < 8; ++n) {
            const float p0 = expf(s[n][0] - base0), p1 = expf(s[n][1] - base0);
            const float p2 = expf(s[n][2] - base1), p3 = expf(s[n][3] - base1);
            sum0 += p0 + p1;
            sum1 += p2 + p3;
            pa[n / 2][(n & 1) * 2 + 0] = antfly_flash_pack_half2(p0, p1);
            pa[n / 2][(n & 1) * 2 + 1] = antfly_flash_pack_half2(p2, p3);
        }
        l0 = l0 * a0 + sum0;
        l1 = l1 * a1 + sum1;
#pragma unroll
        for (unsigned i = 0; i < 8; ++i) {
            o[i][0] *= a0; o[i][1] *= a0;
            o[i][2] *= a1; o[i][3] *= a1;
        }
#pragma unroll
        for (unsigned step = 0; step < 4; ++step) {
#pragma unroll
            for (unsigned n = 0; n < 8; ++n) {
                uint32_t frag[2];
                const half* vp = vt + (n * 8 + lane / 4) * P + step * 16 + c;
                frag[0] = *reinterpret_cast<const uint32_t*>(vp);
                frag[1] = *reinterpret_cast<const uint32_t*>(vp + 8);
                antfly_flash_mma_m16n8k16_f16(o[n], pa[step], frag);
            }
        }
    }
    l0 += __shfl_xor_sync(0xffffffff, l0, 1);
    l0 += __shfl_xor_sync(0xffffffff, l0, 2);
    l1 += __shfl_xor_sync(0xffffffff, l1, 1);
    l1 += __shfl_xor_sync(0xffffffff, l1, 2);
    const float i0 = l0 > 0.f ? 1.f / l0 : 0.f, i1 = l1 > 0.f ? 1.f / l1 : 0.f;
#pragma unroll
    for (unsigned n = 0; n < 8; ++n) {
        const unsigned d = n * 8 + c;
        if (r0 < seq) *reinterpret_cast<float2*>(out + base + (size_t)r0 * hidden + d) = make_float2(o[n][0] * i0, o[n][1] * i0);
        if (r1 < seq) *reinterpret_cast<float2*>(out + base + (size_t)r1 * hidden + d) = make_float2(o[n][2] * i1, o[n][3] * i1);
    }
#else
    (void)out; (void)q; (void)k; (void)v; (void)seq; (void)heads; (void)scale;
#endif
}
extern "C" __global__ __launch_bounds__(128) void antfly_flash_attention_unmasked_f16_hd64_w4(float* out,
    const float* q, const float* k, const float* v, unsigned seq, unsigned heads, float scale) {
    antfly_flash_attention_unmasked_f16_hd64_impl<4>(out, q, k, v, seq, heads, scale);
}
// tile-codegen:end attention.flash_unmasked_hd64.0 family

// tile-codegen:begin attention.flash_unmasked_hd64.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_flash_attention_unmasked_f16_hd64_w8(float* out,
    const float* q, const float* k, const float* v, unsigned seq, unsigned heads, float scale) {
    antfly_flash_attention_unmasked_f16_hd64_impl<8>(out, q, k, v, seq, heads, scale);
}
// tile-codegen:end attention.flash_unmasked_hd64.1 family

// tile-codegen:begin layer_norm.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_layer_norm_sum_f32(
    float* dst, float* sum_out, const float* a, const float* b,
    const float* gamma, const float* beta, unsigned rows, unsigned dim, float eps) {
    const unsigned row = blockIdx.x;
    if (row >= rows) return;
    const unsigned base = row * dim;
    __shared__ float sums[256], sumsq[256];
    antfly_row_layer_norm(dim, eps, sums, sumsq,
        [&](unsigned i) { return a[base + i] + b[base + i]; },
        [&](unsigned i, float x, float mean, float inv) {
            sum_out[base + i] = x;
            dst[base + i] = (x - mean) * inv * gamma[i] + beta[i];
        });
}
// tile-codegen:end layer_norm.1 family

// tile-codegen:begin projection.f16_rowpair.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include <cuda_fp16.h>
// One warp reduces two rows. Shared by plain/bias/GELU and three-output
// projection entrypoints; static epilogue, no duplicated dot/reduction body.
template<bool Gelu>
__device__ void antfly_f16_rowpair_impl(float* out, const float* input,
    const __half* weight, const float* bias, unsigned inputs, unsigned outputs) {
    const unsigned lane = threadIdx.x % 32;
    const unsigned row = blockIdx.x * 8 + (threadIdx.x / 32) * 2;
    float a = 0, b = 0;
    if ((inputs & 7) == 0 && ((reinterpret_cast<size_t>(input) | reinterpret_cast<size_t>(weight)) & 15) == 0) {
        // Eight columns a lane from one 16-byte weight load per row; the
        // even and odd columns keep separate accumulators as below.
        float a1 = 0, b1 = 0;
        for (unsigned c = lane * 8; c < inputs; c += 256) {
            const float4 x0 = *reinterpret_cast<const float4*>(input + c);
            const float4 x1 = *reinterpret_cast<const float4*>(input + c + 4);
            const float2 f0 = __half22float2(__floats2half2_rn(x0.x, x0.y)), f1 = __half22float2(__floats2half2_rn(x0.z, x0.w));
            const float2 f2 = __half22float2(__floats2half2_rn(x1.x, x1.y)), f3 = __half22float2(__floats2half2_rn(x1.z, x1.w));
            if (row < outputs) {
                const uint4 raw = *reinterpret_cast<const uint4*>(weight + size_t(row) * inputs + c);
                const __half2* w = reinterpret_cast<const __half2*>(&raw);
                const float2 w0 = __half22float2(w[0]), w1 = __half22float2(w[1]), w2 = __half22float2(w[2]), w3 = __half22float2(w[3]);
                a = fmaf(f0.x, w0.x, a); a1 = fmaf(f0.y, w0.y, a1);
                a = fmaf(f1.x, w1.x, a); a1 = fmaf(f1.y, w1.y, a1);
                a = fmaf(f2.x, w2.x, a); a1 = fmaf(f2.y, w2.y, a1);
                a = fmaf(f3.x, w3.x, a); a1 = fmaf(f3.y, w3.y, a1);
            }
            if (row + 1 < outputs) {
                const uint4 raw = *reinterpret_cast<const uint4*>(weight + size_t(row + 1) * inputs + c);
                const __half2* w = reinterpret_cast<const __half2*>(&raw);
                const float2 w0 = __half22float2(w[0]), w1 = __half22float2(w[1]), w2 = __half22float2(w[2]), w3 = __half22float2(w[3]);
                b = fmaf(f0.x, w0.x, b); b1 = fmaf(f0.y, w0.y, b1);
                b = fmaf(f1.x, w1.x, b); b1 = fmaf(f1.y, w1.y, b1);
                b = fmaf(f2.x, w2.x, b); b1 = fmaf(f2.y, w2.y, b1);
                b = fmaf(f3.x, w3.x, b); b1 = fmaf(f3.y, w3.y, b1);
            }
        }
        a += a1; b += b1;
    } else if ((inputs & 1) == 0) {
        float a1 = 0, b1 = 0;
        for (unsigned c = lane * 2; c < inputs; c += 64) {
            const float x = __half2float(__float2half_rn(input[c]));
            const float y = __half2float(__float2half_rn(input[c + 1]));
            if (row < outputs) {
                const float2 w = __half22float2(*reinterpret_cast<const __half2*>(weight + size_t(row) * inputs + c));
                a = fmaf(x, w.x, a); a1 = fmaf(y, w.y, a1);
            }
            if (row + 1 < outputs) {
                const float2 w = __half22float2(*reinterpret_cast<const __half2*>(weight + size_t(row + 1) * inputs + c));
                b = fmaf(x, w.x, b); b1 = fmaf(y, w.y, b1);
            }
        }
        a += a1; b += b1;
    } else {
        for (unsigned c = lane; c < inputs; c += 32) {
            const float x = __half2float(__float2half_rn(input[c]));
            if (row < outputs) a = fmaf(x, __half2float(weight[size_t(row) * inputs + c]), a);
            if (row + 1 < outputs) b = fmaf(x, __half2float(weight[size_t(row + 1) * inputs + c]), b);
        }
    }
    for (unsigned offset = 16; offset; offset >>= 1) {
        a += __shfl_down_sync(0xffffffff, a, offset);
        b += __shfl_down_sync(0xffffffff, b, offset);
    }
    if (lane == 0) {
        if (row < outputs) {
            const float x = a + (bias ? bias[row] : 0);
            out[row] = Gelu ? antfly_decoder_activation_precise_f32(x, 0u) : x;
        }
        if (row + 1 < outputs) {
            const float x = b + (bias ? bias[row + 1] : 0);
            out[row + 1] = Gelu ? antfly_decoder_activation_precise_f32(x, 0u) : x;
        }
    }
}
extern "C" __global__ void antfly_linear_f16_rowpair_f32(float* dst,
    const float* input, const __half* weight, const float* bias, unsigned inputs, unsigned outputs) {
    antfly_f16_rowpair_impl<false>(dst, input, weight, bias, inputs, outputs);
}
// tile-codegen:end projection.f16_rowpair.0 family

// tile-codegen:begin projection.f16_rowpair.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_f16_rowpair_gelu_f32(float* dst,
    const float* input, const __half* weight, const float* bias, unsigned inputs, unsigned outputs) {
    antfly_f16_rowpair_impl<true>(dst, input, weight, bias, inputs, outputs);
}
// tile-codegen:end projection.f16_rowpair.1 family

// tile-codegen:begin projection.f16_rowpair.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_f16_rowpair_qkv_f32(float* q, float* k, float* v,
    const float* input, const __half* qw, const __half* kw, const __half* vw,
    const float* qb, const float* kb, const float* vb, unsigned inputs, unsigned q_outputs, unsigned kv_outputs) {
    float* out = blockIdx.y == 0 ? q : (blockIdx.y == 1 ? k : v);
    const __half* weight = blockIdx.y == 0 ? qw : (blockIdx.y == 1 ? kw : vw);
    const float* bias = blockIdx.y == 0 ? qb : (blockIdx.y == 1 ? kb : vb);
    const unsigned outputs = blockIdx.y == 0 ? q_outputs : kv_outputs;
    antfly_f16_rowpair_impl<false>(out, input, weight, bias, inputs, outputs);
}
// tile-codegen:end projection.f16_rowpair.2 family

// tile-codegen:begin projection.f16_rowpair.3 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// The F32-weight form of the same schedule: one warp reduces two rows, each
// lane accumulating four lane-strided columns from 16-byte loads (scalar when
// the width or an address is not 16-byte aligned), folded x+y and z+w, then
// the same shuffle tree and epilogue. No activation rounding.
template<bool Gelu>
__device__ void antfly_f32_rowpair_impl(float* out, const float* input,
    const float* weight, const float* bias, unsigned inputs, unsigned outputs) {
    const unsigned lane = threadIdx.x % 32;
    const unsigned row = blockIdx.x * 8 + (threadIdx.x / 32) * 2;
    float a = 0, b = 0;
    if ((inputs & 3) == 0 && ((reinterpret_cast<size_t>(input) | reinterpret_cast<size_t>(weight)) & 15) == 0) {
        float4 av = make_float4(0, 0, 0, 0), bv = make_float4(0, 0, 0, 0);
        for (unsigned c = lane * 4; c < inputs; c += 128) {
            const float4 x = *reinterpret_cast<const float4*>(input + c);
            if (row < outputs) {
                const float4 w = *reinterpret_cast<const float4*>(weight + size_t(row) * inputs + c);
                av.x = fmaf(x.x, w.x, av.x); av.y = fmaf(x.y, w.y, av.y);
                av.z = fmaf(x.z, w.z, av.z); av.w = fmaf(x.w, w.w, av.w);
            }
            if (row + 1 < outputs) {
                const float4 w = *reinterpret_cast<const float4*>(weight + size_t(row + 1) * inputs + c);
                bv.x = fmaf(x.x, w.x, bv.x); bv.y = fmaf(x.y, w.y, bv.y);
                bv.z = fmaf(x.z, w.z, bv.z); bv.w = fmaf(x.w, w.w, bv.w);
            }
        }
        a = (av.x + av.y) + (av.z + av.w);
        b = (bv.x + bv.y) + (bv.z + bv.w);
    } else {
        for (unsigned c = lane; c < inputs; c += 32) {
            const float x = input[c];
            if (row < outputs) a = fmaf(x, weight[size_t(row) * inputs + c], a);
            if (row + 1 < outputs) b = fmaf(x, weight[size_t(row + 1) * inputs + c], b);
        }
    }
    for (unsigned offset = 16; offset; offset >>= 1) {
        a += __shfl_down_sync(0xffffffff, a, offset);
        b += __shfl_down_sync(0xffffffff, b, offset);
    }
    if (lane == 0) {
        if (row < outputs) {
            const float x = a + (bias ? bias[row] : 0);
            out[row] = Gelu ? antfly_decoder_activation_precise_f32(x, 0u) : x;
        }
        if (row + 1 < outputs) {
            const float x = b + (bias ? bias[row + 1] : 0);
            out[row + 1] = Gelu ? antfly_decoder_activation_precise_f32(x, 0u) : x;
        }
    }
}
extern "C" __global__ void antfly_linear_f32_rowpair_f32(float* dst,
    const float* input, const float* weight, const float* bias, unsigned inputs, unsigned outputs) {
    antfly_f32_rowpair_impl<false>(dst, input, weight, bias, inputs, outputs);
}
// tile-codegen:end projection.f16_rowpair.3 family

// tile-codegen:begin projection.f16_rowpair.4 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_linear_f32_rowpair_gelu_f32(float* dst,
    const float* input, const float* weight, const float* bias, unsigned inputs, unsigned outputs) {
    antfly_f32_rowpair_impl<true>(dst, input, weight, bias, inputs, outputs);
}
// tile-codegen:end projection.f16_rowpair.4 family

// tile-codegen:begin projection.f16_rowpair.5 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_add_bias_gelu_rows_f32(float* dst,
    const float* bias, unsigned rows, unsigned outputs) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < rows * outputs) dst[i] = antfly_decoder_activation_precise_f32(dst[i] + bias[i % outputs], 0u);
}
// tile-codegen:end projection.f16_rowpair.5 family

// tile-codegen:begin layout.im2col family (do not edit; run: zig build tile-kernel-codegen -- --write)
struct antfly_tile_im2col_params { unsigned int channels; unsigned int t_in; unsigned int t_out; };
extern "C" __global__ void __launch_bounds__(256) antfly_im2col_nct_k3_s1_p1_f32(const float *__restrict__ x, float *out, const antfly_tile_im2col_params p) {
    const unsigned int gid = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int width = p.channels * 3u;
    if (gid >= p.t_out * width) return;
    const unsigned int t = gid / width; const unsigned int rem = gid % width;
    const unsigned int ch = rem / 3u; const unsigned int j = rem % 3u;
    const int src = (int)(t * 1u + j) - 1;
    out[gid] = (src < 0 || src >= (int)p.t_in) ? 0.0f : x[ch * p.t_in + (unsigned int)src];
}
extern "C" __global__ void __launch_bounds__(256) antfly_im2col_ntc_k3_s1_p1_f32(const float *__restrict__ x, float *out, const antfly_tile_im2col_params p) {
    const unsigned int gid = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int width = p.channels * 3u;
    if (gid >= p.t_out * width) return;
    const unsigned int t = gid / width; const unsigned int rem = gid % width;
    const unsigned int ch = rem / 3u; const unsigned int j = rem % 3u;
    const int src = (int)(t * 1u + j) - 1;
    out[gid] = (src < 0 || src >= (int)p.t_in) ? 0.0f : x[(unsigned int)src * p.channels + ch];
}
extern "C" __global__ void __launch_bounds__(256) antfly_im2col_nct_k3_s2_p1_f32(const float *__restrict__ x, float *out, const antfly_tile_im2col_params p) {
    const unsigned int gid = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int width = p.channels * 3u;
    if (gid >= p.t_out * width) return;
    const unsigned int t = gid / width; const unsigned int rem = gid % width;
    const unsigned int ch = rem / 3u; const unsigned int j = rem % 3u;
    const int src = (int)(t * 2u + j) - 1;
    out[gid] = (src < 0 || src >= (int)p.t_in) ? 0.0f : x[ch * p.t_in + (unsigned int)src];
}
extern "C" __global__ void __launch_bounds__(256) antfly_im2col_ntc_k3_s2_p1_f32(const float *__restrict__ x, float *out, const antfly_tile_im2col_params p) {
    const unsigned int gid = blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned int width = p.channels * 3u;
    if (gid >= p.t_out * width) return;
    const unsigned int t = gid / width; const unsigned int rem = gid % width;
    const unsigned int ch = rem / 3u; const unsigned int j = rem % 3u;
    const int src = (int)(t * 2u + j) - 1;
    out[gid] = (src < 0 || src >= (int)p.t_in) ? 0.0f : x[(unsigned int)src * p.channels + ch];
}
// tile-codegen:end layout.im2col family

// tile-codegen:begin reduce.rotary.axis.bf16_values_f32 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/rotary_program.cuh"
extern "C" __global__ void antfly_rotary_axis_bf16_values_f32(ANTFLY_CUDA_ROTARY_AXIS_BF16_VALUES_F32_PARAMS) {
    antfly_rotary_indexed<antfly_rotary_products::bf16_source>(dst,input,positions,total_chunks,token_count,chunks_per_token,head_dim,theta,freq_scale,section_height,section_width);
}
// tile-codegen:end reduce.rotary.axis.bf16_values_f32 family

// tile-codegen:begin attention.prefix.bf16.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/score_softmax_bf16_program.cuh"
extern "C" __global__ void antfly_softmax_scores_bf16_prefix(
    ANTFLY_CUDA_SOFTMAX_SCORES_BF16_PREFIX_PARAMS) {
    antfly_score_softmax_bf16<AntflyScoreMask::prefix_keys, AntflyProbabilityPublication::normalized_bf16>(
        probs, scores, nullptr, sequence, 0u, rows, 0u, tile_capacity, valid_keys);
}

// tile-codegen:end attention.prefix.bf16.1 family

// tile-codegen:begin attention.prefix.bf16.2 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ __launch_bounds__(256) void antfly_attention_bf16_bshd_native_masked_m32n16(
    ANTFLY_CUDA_ATTENTION_BF16_BSHD_NATIVE_MASKED_M32N16_PARAMS) {
    if (valid_sequence == 0u || valid_sequence > seq_len) return;
#define ANTFLY_VISION_BF16_NATIVE_IO
#define ANTFLY_VISION_BF16_KEY_LIMIT valid_sequence
#include "../kernels/vision_bf16_attention_m32n16.cuh"
}

extern "C" __global__ __launch_bounds__(128, 4) void antfly_attention_bf16_bshd_prefix_rf_q64_k64_hd64(
    ANTFLY_CUDA_ATTENTION_BF16_BSHD_PREFIX_RF_Q64_K64_HD64_PARAMS) {
#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 800
    if (!isfinite(score_scale) || score_scale <= 0.0f || heads == 0u || heads > 64u) return;
    antfly_attention_block_bf16<AntflyAttentionSchedule::EfficientBF16, 64, false, true>(
        dst, q, k, v, nullptr, batch, physical_sequence, key_sequence,
        heads, heads, 0u, nullptr, nullptr, 1u, query_sequence, score_scale);
#endif
}
// tile-codegen:end attention.prefix.bf16.2 family

// tile-codegen:begin reduce.rotary.pair_i32.bf16_source.0 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/rotary_program.cuh"
extern "C" __global__ void antfly_rotary_pair_i32_bf16_source(
    ANTFLY_CUDA_ROTARY_PAIR_I32_BF16_SOURCE_PARAMS) {
    const unsigned int i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    const unsigned int d = i % 32u, pair = d % 16u, base = i - d;
    const float frequency = antfly_rotary_source_frequency(theta, 32u, pair);
    const float angle = __fmul_rn((float)positions[i / 32u], frequency);
    const float c = cosf(angle), s = sinf(angle);
    const float qv = antfly_rotary_component<antfly_rotary_products::bf16_source>(
        __bfloat162float(q[base + pair]), __bfloat162float(q[base + 16u + pair]), c, s, d >= 16u);
    const float kv = antfly_rotary_component<antfly_rotary_products::bf16_source>(
        __bfloat162float(k[base + pair]), __bfloat162float(k[base + 16u + pair]), c, s, d >= 16u);
    qo[i] = __float2bfloat16_rn(__fmul_rn(qv, scale));
    ko[i] = __float2bfloat16_rn(kv);
}

// tile-codegen:end reduce.rotary.pair_i32.bf16_source.0 family

// tile-codegen:begin reduce.rotary.pair_i32.bf16_source.1 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_rotary_table_products_bf16_f32(
    float* output, const float* input, const float* cosine, const float* signed_sine,
    unsigned count, unsigned heads, unsigned dim) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    const unsigned head = i / dim, lane = i % dim, half = dim / 2;
    const unsigned table = (head / heads) * dim + lane;
    const bool upper = lane >= half;
    const unsigned lo = head * dim + (upper ? lane - half : lane);
    const float s = signed_sine[upper ? table : table + half];
    output[i] = antfly_rotary_component<antfly_rotary_products::bf16_source>(input[lo], input[lo + half], cosine[table], s, upper);
}
// tile-codegen:end reduce.rotary.pair_i32.bf16_source.1 family

// tile-codegen:begin pool.spatial.gemm.f32_bf16 family (do not edit; run: zig build tile-kernel-codegen -- --write)
// Physical geometry belongs to the source GEMM, independently of selected rows.
extern "C" __global__ void antfly_spatial_pool_gemm_f32_bf16_phases(
    float* output, const float* input, const float* bias, const float* scale,
    unsigned physical, unsigned pooled, unsigned gx, unsigned gy,
    unsigned merge, unsigned dim, unsigned phase) {
    size_t i = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    const unsigned logical = gx * gy;
    const unsigned selected = logical / (merge * merge);
    if (phase == 0u) {
        if (i >= (size_t)pooled * physical) return;
        const unsigned token = i / pooled, row = i % pooled;
        // Padding positions clamp to zero in the source one-hot mapping.
        const unsigned x = token < logical ? token % gx : 0u;
        const unsigned y = token < logical ? token / gx : 0u;
        const unsigned group = x / merge + (gx / merge) * (y / merge);
        output[i] = row == group ? __fdiv_rn(1.f, (float)(merge * merge)) : 0.f;
    } else if (phase == 1u) {
        if (i >= (size_t)physical * dim) return;
        // Source masks padded hidden states immediately before the GEMM.
        output[i] = i / dim < logical ? input[i] : 0.f;
    } else {
        if (i >= (size_t)selected * dim) return;
        const unsigned channel = i % dim;
        const float mean = __bfloat162float(__float2bfloat16_rn(input[i]));
        float value = __fmul_rn(mean, sqrtf((float)dim));
        if (bias) value = __fmul_rn(__fsub_rn(value, bias[channel]), scale[channel]);
        output[i] = __bfloat162float(__float2bfloat16_rn(value));
    }
}
// tile-codegen:end pool.spatial.gemm.f32_bf16 family

#include "../kernels/gemma4_q4_prefill.cuh"
#include "../kernels/gemma4_vision_norm_rope.cuh"
#include "../kernels/gemma4_vision_attention.cuh"

// tile-codegen:begin tensor.layout.direct.45 family (do not edit; run: zig build tile-kernel-codegen -- --write)
#include "../kernels/source_scalar_programs.cuh"
struct AntflyBatchMatrixRows {
    unsigned offsets[8];
};
extern "C" __global__ void antfly_pack_batched_bf16_matrices(
    __nv_bfloat16* input_packed, const void* input, unsigned rows, unsigned width,
    unsigned input_bf16, unsigned long long* addresses, const __nv_bfloat16* weight,
    __nv_bfloat16* output, unsigned columns, unsigned count, AntflyBatchMatrixRows matrices,
    unsigned flags, float low, float high) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < count) {
        const size_t first = matrices.offsets[i];
        addresses[i] = reinterpret_cast<unsigned long long>(weight);
        addresses[count + i] = reinterpret_cast<unsigned long long>(input_packed + first * width);
        addresses[2 * count + i] = reinterpret_cast<unsigned long long>(output + first * columns);
    }
    antfly_source_pack_bf16(input_packed, input, rows, width, input_bf16, flags, low, high);
}
// tile-codegen:end tensor.layout.direct.45 family

// tile-codegen:begin tensor.layout.direct.46 family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_gather_weighted_pairs8_bf16_f32(
    float* output, const float* grouped, const uint2* routes,
    unsigned count, unsigned width) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i >= count) return;
    const unsigned row = i / width, column = i - row * width;
    float sum;
    #pragma unroll
    for (unsigned rank = 0; rank < 4; ++rank) {
        const uint2 a = routes[row * 8 + rank];
        const uint2 b = routes[row * 8 + rank + 4];
        const float x = __bfloat162float(__float2bfloat16_rn(grouped[(size_t)a.x * width + column]));
        const float y = __bfloat162float(__float2bfloat16_rn(grouped[(size_t)b.x * width + column]));
        const float pair = __fadd_rn(__fmul_rn(x, __uint_as_float(a.y)),
                                    __fmul_rn(y, __uint_as_float(b.y)));
        sum = rank == 0 ? pair : __fadd_rn(sum, pair);
    }
    output[i] = __bfloat162float(__float2bfloat16_rn(sum));
}
// tile-codegen:end tensor.layout.direct.46 family

// tile-codegen:begin sampling.categorical family (do not edit; run: zig build tile-kernel-codegen -- --write)
extern "C" __global__ void antfly_categorical_entropy_bf16_rows_256(
    const float *logits, float *conditioning, const float *uniforms,
    unsigned *results, unsigned width, float temperature) {
    constexpr unsigned bins = 256, warp_size = 32, warps = 8;
    __shared__ double masses[bins], moments[bins];
    __shared__ float peaks[warps];
    __shared__ unsigned indices[warps], invalid, selected_bin;
    __shared__ double target;
    unsigned tid = threadIdx.x, warp = tid / warp_size, lane = tid % warp_size;
    size_t base = (size_t)blockIdx.x * width;
    unsigned *result = results + (size_t)blockIdx.x * 3;
    if (!tid) invalid = 0;
    __syncthreads();
    float peak = -__int_as_float(0x7f800000);
    unsigned best = ~0u;
    for (size_t j = tid; j < width; j += bins) {
        float v = __fdiv_rn(logits[base+j], temperature);
        if (!isfinite(v)) atomicOr(&invalid, 1u);
        unsigned bits = __float_as_uint(v);
        conditioning[base+j] = __uint_as_float((bits + 0x7fff + ((bits>>16)&1)) & 0xffff0000u);
        if (v > peak) { peak = v; best = (unsigned)j; }
    }
    for (unsigned d = warp_size/2; d; d /= 2) {
        float v = __shfl_down_sync(~0u, peak, d);
        unsigned i = __shfl_down_sync(~0u, best, d);
        if (v > peak || (v == peak && i < best)) { peak = v; best = i; }
    }
    if (!lane) { peaks[warp] = peak; indices[warp] = best; }
    __syncthreads();
    if (invalid) { if (!tid) { result[0] = ~0u; result[1] = ~0u; result[2] = 0; } return; }
    if (!tid) {
        for (unsigned w = 1; w < warps; ++w)
            if (peaks[w] > peak || (peaks[w] == peak && indices[w] < best)) { peak = peaks[w]; best = indices[w]; }
        peaks[0] = peak; result[0] = best;
    }
    __syncthreads();
    peak = peaks[0];
    const unsigned span = 1 + (width-1) / bins;
    // Each warp reads one contiguous vocabulary interval. The final scan
    // visits intervals in token order and uses the original uniform draw.
    for (unsigned bin = warp; bin < bins; bin += warps) {
        size_t a = (size_t)bin * span, end = min((size_t)width, a + span);
        double sum = 0, moment = 0;
        for (size_t j = a + lane; j < end; j += warp_size) {
            float delta = __fsub_rn(__fdiv_rn(logits[base+j], temperature), peak);
            float weight = expf(delta);
            sum += weight;
            if (weight > 0) moment += (double)weight * delta;
        }
        for (unsigned d = warp_size/2; d; d /= 2) {
            sum += __shfl_down_sync(~0u, sum, d);
            moment += __shfl_down_sync(~0u, moment, d);
        }
        if (!lane) { masses[bin] = sum; moments[bin] = moment; }
    }
    __syncthreads();
    if (!tid) {
        double total = 0, weighted = 0;
        for (unsigned b = 0; b < bins; ++b) {
            double partial = masses[b]; masses[b] = total; total += partial; weighted += moments[b];
        }
        target = total * uniforms[blockIdx.x];
        unsigned bin = 0; while (bin + 1 < bins && masses[bin+1] <= target) ++bin;
        selected_bin = bin;
        result[1] = ~0u; result[2] = __float_as_uint((float)(log(total)-weighted/total));
    }
    __syncthreads();
    if (!tid) {
        size_t a = (size_t)selected_bin * span, end = min((size_t)width, a + span);
        double cumulative = masses[selected_bin];
        for (size_t j = a; j < end; ++j) {
            float delta = __fsub_rn(__fdiv_rn(logits[base+j],temperature),peak);
            cumulative += expf(delta);
            if (cumulative > target) { result[1] = (unsigned)j; break; }
        }
    }
}
// tile-codegen:end sampling.categorical family
// tile-codegen:begin recurrence.gated_delta_step family (do not edit; run: zig build tile-kernel-codegen -- --write)
struct AntflyGatedDeltaStepParams { unsigned int rows; unsigned int key_heads; unsigned int value_heads; unsigned int tiled; unsigned int sigmoid_gate; float eps; };
static __device__ __forceinline__ float antfly_gds_warp_sum(float v) {
    for (int offset = 16; offset; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
    return v;
}
    static __device__ __forceinline__ float antfly_gds_reduce(float v, float *partial, unsigned t) {
        v = antfly_gds_warp_sum(v);
        if ((t & 31u) == 0u) partial[t >> 5] = v;
        __syncthreads();
        float total = 0.0f;
        for (uint w = 0u; w < 4u; ++w) total += partial[w];
        __syncthreads();
        return total;
    }
extern "C" __global__ void __launch_bounds__(128) antfly_gated_delta_step_d128_k4(const float *__restrict__ mixed, const float *__restrict__ z, const float *__restrict__ beta, const float *__restrict__ alpha, const float *__restrict__ conv_weight, const float *__restrict__ a_log, const float *__restrict__ dt_bias, const float *__restrict__ norm_weight, const float *__restrict__ conv_in, float *__restrict__ conv_out, const float *__restrict__ recurrent_in, float *__restrict__ recurrent_out, float *__restrict__ output, const AntflyGatedDeltaStepParams p) {
    const unsigned h = blockIdx.x, t = threadIdx.x;
    __shared__ float qs[128];
    __shared__ float ks[128];
    __shared__ float partial[4];
    const unsigned key_heads = p.key_heads, value_heads = p.value_heads;
    const unsigned conv_dim = (2u * key_heads + value_heads) * 128u;
    const unsigned kh = p.tiled != 0u ? h % key_heads : h / (value_heads / key_heads);
    const unsigned channel[3] = { kh * 128u + t, (key_heads + kh) * 128u + t, (2u * key_heads + h) * 128u + t };
    float history[3][4], weight[3][4];
    for (unsigned i = 0u; i < 3u; ++i) for (unsigned j = 0u; j < 4u; ++j) {
        history[i][j] = conv_in[channel[i] * 4u + j];
        weight[i][j] = conv_weight[channel[i] * 4u + j];
    }
    float s[128];
    for (unsigned key = 0u; key < 128u; ++key) s[key] = recurrent_in[(h * 128u + key) * 128u + t];
    const float decay_scale = -expf(a_log[h]);
    const float q_scale = 1.0f / sqrtf((float)128);
    for (unsigned r = 0u; r < p.rows; ++r) {
        float x[3];
        for (unsigned i = 0u; i < 3u; ++i) {
            const float input = mixed[r * conv_dim + channel[i]];
            float sum = 0.0f;
            for (unsigned j = 0u; j + 1u < 4u; ++j) sum += history[i][j + 1u] * weight[i][j];
            sum += input * weight[i][3u];
            for (unsigned j = 0u; j + 1u < 4u; ++j) history[i][j] = history[i][j + 1u];
            history[i][3u] = input;
            x[i] = sum / (1.0f + expf(-sum));
        }
        const float q_norm = 1.0f / sqrtf(antfly_gds_reduce(x[0] * x[0], partial, t) + 1e-6f);
        const float k_norm = 1.0f / sqrtf(antfly_gds_reduce(x[1] * x[1], partial, t) + 1e-6f);
        qs[t] = x[0] * q_norm * q_scale;
        ks[t] = x[1] * k_norm;
        __syncthreads();
        const float b = 1.0f / (1.0f + expf(-beta[r * value_heads + h]));
        const float raw = alpha[r * value_heads + h] + dt_bias[h];
        const float soft = raw > 20.0f ? raw : (raw < -20.0f ? expf(raw) : logf(1.0f + expf(raw)));
        const float decay = expf(decay_scale * soft);
        float memory = 0.0f;
        for (unsigned key = 0u; key < 128u; ++key) {
            s[key] *= decay;
            memory += s[key] * ks[key];
        }
        const float delta = (x[2] - memory) * b;
        float o = 0.0f;
        for (unsigned key = 0u; key < 128u; ++key) {
            s[key] += ks[key] * delta;
            o += s[key] * qs[key];
        }
        __syncthreads();
        const float inv_rms = 1.0f / sqrtf(antfly_gds_reduce(o * o, partial, t) / (float)128 + p.eps);
        const float g = z[(r * value_heads + h) * 128u + t];
        const float gate = p.sigmoid_gate != 0u ? 1.0f / (1.0f + expf(-g)) : g / (1.0f + expf(-g));
        output[(r * value_heads + h) * 128u + t] = o * inv_rms * norm_weight[t] * gate;
    }
    for (unsigned key = 0u; key < 128u; ++key) recurrent_out[(h * 128u + key) * 128u + t] = s[key];
    // A query/key head is written by the first value head that reads it.
    const bool first = p.tiled != 0u ? h < key_heads : h % (value_heads / key_heads) == 0u;
    for (unsigned i = 0u; i < 3u; ++i) {
        if (i < 2u && !first) continue;
        for (unsigned j = 0u; j < 4u; ++j) conv_out[channel[i] * 4u + j] = history[i][j];
    }
}
// tile-codegen:end recurrence.gated_delta_step family
