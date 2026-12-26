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

#include <mma.h>
#include <stdint.h>
#include "../kernels/row_program.cuh"

namespace {
constexpr unsigned width = 1024, dim = 64, patch = 20;
__device__ float f(__nv_bfloat16 x) { return __bfloat162float(x); }
__device__ __nv_bfloat16 b(float x) { return __float2bfloat16_rn(x); }
__device__ float interpolate(float a, float c, float t) {
    return t < 0.5f ? __fmaf_rn(a, 1.0f - t, c * t) : __fmaf_rn(c, t, a * (1.0f - t));
}
}

extern "C" __global__ void antfly_rgb_patches20_bf16(
    __nv_bfloat16* out, const uint8_t* rgb, unsigned image_x, unsigned image_y, unsigned grid_x
) {
    constexpr unsigned features = patch * patch * 3;
    constexpr float mean[3] = {0.48145466f, 0.4578275f, 0.40821073f};
    constexpr float processor_std[3] = {0.26862954f, 0.2613026f, 0.2757771f};
    constexpr float std[3] = {0.26862954f, 0.26130258f, 0.27577711f};
    const unsigned x = (blockIdx.x % grid_x) * patch;
    const unsigned y = (blockIdx.x / grid_x) * patch;
    for (unsigned i = threadIdx.x; i < features; i += blockDim.x) {
        const unsigned px = x + i / 3 % patch, py = y + i / (3 * patch), channel = i % 3;
        const float value = px < image_x && py < image_y ? rgb[((size_t)py * image_x + px) * 3 + channel] : -1.0f;
        const float normalized = f(b((value / 255.0f - mean[channel]) / processor_std[channel]));
        out[(size_t)blockIdx.x * features + i] = b(2.0f * (normalized * std[channel] + mean[channel]) - 1.0f);
    }
}

extern "C" __global__ void antfly_patch_position_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* tokens, const __nv_bfloat16* positions,
    const __nv_bfloat16* cls, const __nv_bfloat16* cls_pos, unsigned gx, unsigned gy
) {
    const unsigned row = blockIdx.x;
    const float x = row == 0 ? 0 : fmaxf(0, fminf(31, 32.0f * ((row - 1) % gx + 0.5f) / gx - 0.5f));
    const float y = row == 0 ? 0 : fmaxf(0, fminf(31, 32.0f * ((row - 1) / gx + 0.5f) / gy - 0.5f));
    const unsigned x0 = (unsigned)x, x1 = min(x0 + 1, 31u), y0 = (unsigned)y, y1 = min(y0 + 1, 31u);
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
        float value;
        if (row == 0) value = f(cls[i]) + f(cls_pos[i]);
        else {
            const float top = interpolate(f(positions[(y0 * 32 + x0) * width + i]), f(positions[(y0 * 32 + x1) * width + i]), x - x0);
            const float bottom = interpolate(f(positions[(y1 * 32 + x0) * width + i]), f(positions[(y1 * 32 + x1) * width + i]), x - x0);
            value = f(tokens[(size_t)(row - 1) * width + i]) + f(b(interpolate(top, bottom, y - y0)));
        }
        out[(size_t)row * width + i] = b(value);
    }
}

extern "C" __global__ void antfly_apply_patch_rotary_bf16(__nv_bfloat16* q, __nv_bfloat16* k, unsigned grid_x) {
    const unsigned row = blockIdx.x;
    if (row == 0) return;
    const unsigned x = (row - 1) % grid_x + 1, y = (row - 1) / grid_x + 1;
    for (unsigned i = threadIdx.x; i < width / 2; i += blockDim.x) {
        const unsigned pair = i % (dim / 2);
        const float angle = (pair < dim / 4 ? x : y) * powf(10000.0f, -(float)(pair % (dim / 4)) / (dim / 4));
        float sin, cos;
        sincosf(angle, &sin, &cos);
        const size_t j = (size_t)row * width + 2 * i;
        const float qe = f(q[j]), qo = f(q[j+1]), ke = f(k[j]), ko = f(k[j+1]);
        q[j] = b(__fmaf_rn(qe, cos, -qo * sin)); q[j+1] = b(__fmaf_rn(qo, cos, qe * sin));
        k[j] = b(__fmaf_rn(ke, cos, -ko * sin)); k[j+1] = b(__fmaf_rn(ko, cos, ke * sin));
    }
}

// 64 queries of one head per 128-thread block, 16 per warp. Keys and values
// arrive 32 at a time as F32 in shared memory. Each warp forms its 16x32
// scores and adds its 16x64 share of probabilities times values on TF32
// tensor cores (BF16 queries, keys and values are exact in TF32;
// probabilities enter as a TF32 high part and remainder) with F32
// accumulation. The online softmax gives each score row to a lane pair
// (16 keys a lane). The output rows live in shared memory, where each block
// rescales them before adding its values.
extern "C" __global__ void __launch_bounds__(128) antfly_bidirectional_attention_d64_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k, const __nv_bfloat16* v, unsigned rows
) {
    using namespace nvcuda;
    constexpr unsigned Rows = 64, Keys = 32;
    __shared__ __align__(32) float keys[Keys * dim];
    __shared__ __align__(32) float values[Keys * dim];
    __shared__ __align__(32) float scores[Rows * Keys];
    __shared__ __align__(32) float output[Rows * dim];
    __shared__ float peaks[Rows], totals[Rows];
    const unsigned head = blockIdx.y, first = blockIdx.x * Rows, warp = threadIdx.x / 32, lane = threadIdx.x % 32;
    // Stage the block's queries, prescaled by 1/8 (exact), through `output`.
    for (unsigned i = threadIdx.x; i < Rows * dim; i += blockDim.x) {
        const unsigned row = first + i / dim;
        output[i] = row < rows ? f(q[(size_t)row * width + head * dim + i % dim]) * 0.125f : 0.0f;
    }
    if (threadIdx.x < Rows) {
        peaks[threadIdx.x] = -INFINITY;
        totals[threadIdx.x] = 0;
    }
    __syncthreads();
    wmma::fragment<wmma::matrix_a, 16, 16, 8, wmma::precision::tf32, wmma::row_major> query[dim / 8];
    float* const own = output + warp * 16 * dim;
    float* const own_scores = scores + warp * 16 * Keys;
#pragma unroll
    for (unsigned d = 0; d < dim / 8; ++d) {
        wmma::load_matrix_sync(query[d], own + d * 8, dim);
#pragma unroll
        for (int e = 0; e < query[d].num_elements; ++e) query[d].x[e] = wmma::__float_to_tf32(query[d].x[e]);
    }
    __syncwarp();
    for (unsigned i = lane; i < 16 * dim; i += 32) own[i] = 0;
    // This lane's half of one score row.
    const unsigned pair_row = lane / 2, half = lane % 2, row = warp * 16 + pair_row;
    for (unsigned start = 0; start < rows; start += Keys) {
        __syncthreads();
        for (unsigned i = threadIdx.x; i < Keys * dim; i += blockDim.x) {
            const unsigned key = start + i / dim;
            const size_t from = (size_t)key * width + head * dim + i % dim;
            keys[i] = key < rows ? f(k[from]) : 0.0f;
            values[i] = key < rows ? f(v[from]) : 0.0f;
        }
        __syncthreads();
#pragma unroll
        for (unsigned n = 0; n < Keys; n += 16) {
            wmma::fragment<wmma::accumulator, 16, 16, 8, float> score;
            wmma::fill_fragment(score, 0.0f);
#pragma unroll
            for (unsigned d = 0; d < dim / 8; ++d) {
                // Column-major keys from the row-major block are K transposed.
                wmma::fragment<wmma::matrix_b, 16, 16, 8, wmma::precision::tf32, wmma::col_major> key;
                wmma::load_matrix_sync(key, keys + n * dim + d * 8, dim);
#pragma unroll
                for (int e = 0; e < key.num_elements; ++e) key.x[e] = wmma::__float_to_tf32(key.x[e]);
                wmma::mma_sync(score, query[d], key, score);
            }
            wmma::store_matrix_sync(own_scores + n, score, Keys, wmma::mem_row_major);
        }
        __syncwarp();
        {
            float* const line = own_scores + pair_row * Keys + half * 16;
            float x[16], peak = -INFINITY;
#pragma unroll
            for (unsigned j = 0; j < 16; ++j) {
                x[j] = start + half * 16 + j < rows ? line[j] : -INFINITY;
                peak = fmaxf(peak, x[j]);
            }
            const float previous = peaks[row];
            const float m = fmaxf(previous, fmaxf(peak, __shfl_xor_sync(0xffffffffu, peak, 1)));
            const float alpha = __expf(previous - m);
            float sum = 0;
#pragma unroll
            for (unsigned j = 0; j < 16; ++j) {
                const float weight = __expf(x[j] - m);
                line[j] = weight;
                sum += weight;
            }
            sum += __shfl_xor_sync(0xffffffffu, sum, 1);
            float* const result = own + pair_row * dim + half * 32;
#pragma unroll
            for (unsigned c = 0; c < 32; ++c) result[c] *= alpha;
            __syncwarp();
            if (half == 0) {
                totals[row] = __fmaf_rn(alpha, totals[row], sum);
                peaks[row] = m;
            }
        }
        __syncwarp();
#pragma unroll
        for (unsigned n = 0; n < dim; n += 16) {
            wmma::fragment<wmma::accumulator, 16, 16, 8, float> acc;
            wmma::load_matrix_sync(acc, own + n, dim, wmma::mem_row_major);
#pragma unroll
            for (unsigned r = 0; r < Keys; r += 8) {
                wmma::fragment<wmma::matrix_a, 16, 16, 8, wmma::precision::tf32, wmma::row_major> prob, rest;
                wmma::fragment<wmma::matrix_b, 16, 16, 8, wmma::precision::tf32, wmma::row_major> value;
                wmma::load_matrix_sync(prob, own_scores + r, Keys);
                wmma::load_matrix_sync(value, values + r * dim + n, dim);
                // Probabilities as a TF32 pair (high part, then the remainder).
#pragma unroll
                for (int e = 0; e < prob.num_elements; ++e) {
                    const float high = wmma::__float_to_tf32(prob.x[e]);
                    rest.x[e] = wmma::__float_to_tf32(prob.x[e] - high);
                    prob.x[e] = high;
                }
#pragma unroll
                for (int e = 0; e < value.num_elements; ++e) value.x[e] = wmma::__float_to_tf32(value.x[e]);
                wmma::mma_sync(acc, prob, value, acc);
                wmma::mma_sync(acc, rest, value, acc);
            }
            wmma::store_matrix_sync(own + n, acc, dim, wmma::mem_row_major);
        }
        __syncwarp();
    }
    for (unsigned i = lane; i < 16 * dim; i += 32) {
        const unsigned out_row = first + warp * 16 + i / dim;
        if (out_row < rows) out[(size_t)out_row * width + head * dim + i % dim] = b(own[i] / totals[warp * 16 + i / dim]);
    }
}

extern "C" __global__ void antfly_layer_scale_residual_bf16(
    __nv_bfloat16* hidden, const __nv_bfloat16* update, const __nv_bfloat16* gamma, unsigned count
) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < count) hidden[i] = b(f(hidden[i]) + f(b(f(update[i]) * f(gamma[i % width]))));
}

extern "C" __global__ void antfly_exact_gelu_bf16(__nv_bfloat16* input, unsigned count) {
    const unsigned i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < count) {
        const float x = f(input[i]);
        input[i] = b(x * 0.5f * (1.0f + erff(x * 0.70710678118f)));
    }
}

extern "C" __global__ void antfly_merge_2x2_patch_rows_bf16(__nv_bfloat16* out, const __nv_bfloat16* hidden, unsigned grid_x) {
    const unsigned merged = blockIdx.x, half_width = grid_x / 2;
    const unsigned top_left = 1 + 2 * (merged / half_width) * grid_x + 2 * (merged % half_width);
    for (unsigned i = threadIdx.x; i < 4 * width; i += blockDim.x) {
        const unsigned part = i / width;
        out[(size_t)merged * 4 * width + i] = hidden[(size_t)(top_left + (part / 2) * grid_x + part % 2) * width + i % width];
    }
}

extern "C" __global__ void antfly_patch_layer_norm_bf16(
    __nv_bfloat16* out, const __nv_bfloat16* input,
    const __nv_bfloat16* gamma, const __nv_bfloat16* beta, float eps
) {
    const size_t offset = (size_t)blockIdx.x * width;
    __shared__ float partials[4], mean, inv;
    float sum = 0;
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) sum += f(input[offset + i]);
    float values[] = {sum};
    float* const planes[] = {partials};
    antfly_warp_block_statistics<false, 1, 4>(values, planes, [&](const float* total) { mean = total[0] / width; });
    __syncthreads();
    float square = 0;
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
        const float centered = f(input[offset + i]) - mean;
        square = __fmaf_rn(centered, centered, square);
    }
    values[0] = square;
    antfly_warp_block_statistics<false, 1, 4>(values, planes, [&](const float* total) { inv = rsqrtf(total[0] / width + eps); });
    __syncthreads();
    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
        const float centered = f(input[offset + i]) - mean;
        out[offset + i] = b(__fmaf_rn(f(gamma[i]), centered * inv, f(beta[i])));
    }
}
