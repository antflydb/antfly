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

#include <cuda_fp16.h>
#include <stdint.h>
#include <math.h>

namespace antfly_paged_causal_prefill_f16 {
constexpr unsigned tile_keys = 64;
constexpr unsigned vector = 8;

__device__ unsigned tile_column(unsigned row, unsigned feature) {
    // Rotate 16-byte segments in each row to distribute the 8-row MMA
    // operands across the 32 shared-memory banks.
    return feature ^ ((row & 7) * vector);
}

__device__ uint32_t pack_pair(float a, float b) {
    return uint32_t(__half_as_ushort(__float2half_rn(a))) | (uint32_t(__half_as_ushort(__float2half_rn(b))) << 16);
}

// F16 queries are the F32 queries rounded as `pack_pair` rounds them.
__device__ uint32_t pack_pair(__half a, __half b) {
    return uint32_t(__half_as_ushort(a)) | (uint32_t(__half_as_ushort(b)) << 16);
}

__device__ __half to_half(float a) { return __float2half_rn(a); }
__device__ __half to_half(__half a) { return a; }

__device__ void store_output(float* output, size_t index, float value) { output[index] = value; }

// BF16 output: the F32 value rounded to nearest even (`antfly_f32_to_bf16`).
__device__ void store_output(unsigned short* output, size_t index, float value) {
    const unsigned bits = __float_as_uint(value);
    output[index] = (unsigned short)((bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16);
}

template<bool Transpose>
__device__ void load_pair(const __half* source, uint32_t& a, uint32_t& b) {
    const uint32_t offset = __cvta_generic_to_shared(source);
    if constexpr (Transpose) {
        asm("ldmatrix.sync.aligned.m8n8.x2.trans.shared.b16 {%0, %1}, [%2];"
            : "=r"(a), "=r"(b) : "r"(offset));
    } else {
        asm("ldmatrix.sync.aligned.m8n8.x2.shared.b16 {%0, %1}, [%2];"
            : "=r"(a), "=r"(b) : "r"(offset));
    }
}

__device__ void copy_vector(__half* dst, const __half* src, bool valid) {
    const uint32_t offset = __cvta_generic_to_shared(dst);
    const unsigned size = valid ? 16 : 0;
    asm volatile("cp.async.cg.shared.global [%0], [%1], 16, %2;" :: "r"(offset), "l"(src), "r"(size) : "memory");
}

__device__ void mma(float (&out)[4], uint32_t a0, uint32_t a1, uint32_t a2, uint32_t a3, uint32_t b0, uint32_t b1) {
    asm("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 "
        "{%0, %1, %2, %3}, {%4, %5, %6, %7}, {%8, %9}, {%0, %1, %2, %3};"
        : "+f"(out[0]), "+f"(out[1]), "+f"(out[2]), "+f"(out[3])
        : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(b0), "r"(b1));
}

template<unsigned HeadDim, typename Query = float, typename Output = float>
__device__ __forceinline__ void tile(
    Output* output, const Query* query, const __half* keys, const __half* values, const uint32_t* page_ids,
    unsigned rows, unsigned heads, unsigned kv_heads, unsigned capacity, unsigned page_count,
    unsigned query_start, float scale
) {
    constexpr unsigned Rows = 128;
    constexpr unsigned threads = Rows * 2;
    using Tile = __half[tile_keys][HeadDim];
    const unsigned group = kv_heads ? heads / kv_heads : 0;
    if (blockDim.x != threads || group == 0 || group > 16 || (group & (group - 1)) != 0 ||
        group * kv_heads != heads || rows == 0) return;
    const unsigned lane = threadIdx.x % 32;
    const unsigned warp = threadIdx.x / 32;
    const unsigned quad = lane / 4;
    const unsigned pair = (lane % 4) * 2;
    const unsigned tile_rows = Rows / group;
    const unsigned first_row = blockIdx.x * tile_rows;
    const unsigned kv_head = blockIdx.y;
    if (first_row >= rows || kv_head >= kv_heads) return;
    const unsigned row_pair[2] = {warp * 16 + quad, warp * 16 + quad + 8};
    unsigned pos[2];
    size_t query_head[2];
    bool valid[2];
    #pragma unroll
    for (unsigned r = 0; r < 2; ++r) {
        const unsigned row = first_row + row_pair[r] / group;
        pos[r] = query_start + row;
        query_head[r] = size_t(row) * heads + kv_head * group + row_pair[r] % group;
        valid[r] = row < rows;
    }

    __shared__ __align__(16) Tile key_tile;
    __shared__ __align__(16) Tile value_tile;
    __shared__ uint32_t pages[tile_keys / 16];
    uint32_t q[HeadDim / 16][4];
    #pragma unroll
    for (unsigned d = 0; d < HeadDim / 16; ++d) {
        const unsigned element = d * 16 + pair;
        const Query* low = query + (valid[0] ? query_head[0] * HeadDim : 0);
        const Query* high = query + (valid[1] ? query_head[1] * HeadDim : 0);
        q[d][0] = pack_pair(low[element], low[element + 1]);
        q[d][1] = pack_pair(high[element], high[element + 1]);
        q[d][2] = pack_pair(low[element + 8], low[element + 9]);
        q[d][3] = pack_pair(high[element + 8], high[element + 9]);
    }

    const unsigned end = query_start + min(rows, first_row + tile_rows);
    float maximum[2] = {-INFINITY, -INFINITY};
    float denom[2] = {};
    float out[HeadDim / 8][4] = {};
    for (unsigned first_key = 0; first_key < end; first_key += tile_keys) {
        if (threadIdx.x < tile_keys / 16) {
            const unsigned logical = first_key / 16 + threadIdx.x;
            const uint32_t page = page_count == 0 ? logical : logical < page_count ? page_ids[logical] : UINT32_MAX;
            pages[threadIdx.x] = page != UINT32_MAX && size_t(page) * 16 < capacity ? page : UINT32_MAX;
        }
        __syncthreads();
        #pragma unroll
        for (unsigned index = threadIdx.x * vector; index < tile_keys * HeadDim; index += threads * vector) {
            const unsigned row = index / HeadDim;
            const unsigned feature = index % HeadDim;
            const uint32_t page = pages[row / 16];
            const bool present = page != UINT32_MAX && first_key + row < end;
            const size_t offset = present ? ((size_t(page) * 16 + row % 16) * kv_heads + kv_head) * HeadDim + feature : 0;
            const unsigned column = tile_column(row, feature);
            copy_vector(&key_tile[row][column], keys + offset, present);
            copy_vector(&value_tile[row][column], values + offset, present);
        }
        asm volatile("cp.async.commit_group;\n\tcp.async.wait_group 0;" ::: "memory");
        __syncthreads();

        float scores[tile_keys / 8][4] = {};
        #pragma unroll
        for (unsigned d = 0; d < HeadDim / 16; ++d) {
            #pragma unroll
            for (unsigned n = 0; n < tile_keys / 8; ++n) {
                uint32_t b0, b1;
                const unsigned row = n * 8 + (lane & 7);
                const unsigned feature = d * 16 + (lane & 8);
                load_pair<false>(&key_tile[row][tile_column(row, feature)], b0, b1);
                mma(scores[n], q[d][0], q[d][1], q[d][2], q[d][3], b0, b1);
            }
        }
        float next_max[2] = {maximum[0], maximum[1]};
        #pragma unroll
        for (unsigned n = 0; n < tile_keys / 8; ++n) {
            const unsigned key = first_key + n * 8 + pair;
            const bool present = pages[n / 2] != UINT32_MAX;
            #pragma unroll
            for (unsigned r = 0; r < 2; ++r) {
                #pragma unroll
                for (unsigned i = 0; i < 2; ++i) {
                    const bool allowed = valid[r] && present && key + i <= pos[r];
                    scores[n][2 * r + i] = allowed ? scores[n][2 * r + i] * scale : -INFINITY;
                }
                next_max[r] = fmaxf(next_max[r], fmaxf(scores[n][2 * r], scores[n][2 * r + 1]));
            }
        }

        float carry[2];
        #pragma unroll
        for (unsigned r = 0; r < 2; ++r) {
            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 1));
            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 2));
            carry[r] = next_max[r] == -INFINITY ? 1.0f : __expf(maximum[r] - next_max[r]);
            const float center = next_max[r] == -INFINITY ? 0.0f : next_max[r];
            float sum = 0.0f;
            #pragma unroll
            for (unsigned n = 0; n < tile_keys / 8; ++n) {
                scores[n][2 * r] = __expf(scores[n][2 * r] - center);
                scores[n][2 * r + 1] = __expf(scores[n][2 * r + 1] - center);
                sum += scores[n][2 * r] + scores[n][2 * r + 1];
            }
            sum += __shfl_xor_sync(0xffffffff, sum, 1);
            sum += __shfl_xor_sync(0xffffffff, sum, 2);
            denom[r] = __fmaf_rn(denom[r], carry[r], sum);
            maximum[r] = next_max[r];
        }

        #pragma unroll
        for (unsigned d = 0; d < HeadDim / 8; ++d) {
            out[d][0] *= carry[0];
            out[d][1] *= carry[0];
            out[d][2] *= carry[1];
            out[d][3] *= carry[1];
        }
        #pragma unroll
        for (unsigned n = 0; n < tile_keys / 8; n += 2) {
            const uint32_t p0 = pack_pair(scores[n][0], scores[n][1]);
            const uint32_t p1 = pack_pair(scores[n][2], scores[n][3]);
            const uint32_t p2 = pack_pair(scores[n + 1][0], scores[n + 1][1]);
            const uint32_t p3 = pack_pair(scores[n + 1][2], scores[n + 1][3]);
            #pragma unroll
            for (unsigned d = 0; d < HeadDim / 8; ++d) {
                uint32_t b0, b1;
                const unsigned row = n * 8 + (lane & 15);
                load_pair<true>(&value_tile[row][tile_column(row, d * 8)], b0, b1);
                mma(out[d], p0, p1, p2, p3, b0, b1);
            }
        }
        __syncthreads();
    }

    #pragma unroll
    for (unsigned r = 0; r < 2; ++r) {
        if (!valid[r]) continue;
        // A NaN score among the row's visible keys reached its sum: the row is
        // NaN, as in SDPA (bit test, safe under fast math). A row with no
        // visible key keeps its zero.
        const float inverse = denom[r] > 0.0f ? 1.0f / denom[r] : ((__float_as_uint(denom[r]) & 0x7fffffffu) > 0x7f800000u ? denom[r] : 0.0f);
        #pragma unroll
        for (unsigned d = 0; d < HeadDim / 8; ++d) {
            const size_t idx = query_head[r] * HeadDim + d * 8 + pair;
            store_output(output, idx, out[d][r * 2] * inverse);
            store_output(output, idx + 1, out[d][r * 2 + 1] * inverse);
        }
    }
}

template<bool Transpose>
__device__ void load_quad(const __half* source, uint32_t (&m)[4]) {
    const uint32_t offset = __cvta_generic_to_shared(source);
    if constexpr (Transpose) {
        asm("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0, %1, %2, %3}, [%4];"
            : "=r"(m[0]), "=r"(m[1]), "=r"(m[2]), "=r"(m[3]) : "r"(offset));
    } else {
        asm("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0, %1, %2, %3}, [%4];"
            : "=r"(m[0]), "=r"(m[1]), "=r"(m[2]), "=r"(m[3]) : "r"(offset));
    }
}

// Wide head dims: 64 query rows by 64 keys with the queries staged once
// in shared memory and one buffer holding the key tile, then the value
// tile. Softmax state and output stay in registers.
template<unsigned HeadDim, typename Query = float, typename Output = float>
__device__ __forceinline__ void shared_query_tile(
    Output* output, const Query* query, const __half* keys, const __half* values, const uint32_t* page_ids,
    unsigned rows, unsigned heads, unsigned kv_heads, unsigned capacity, unsigned page_count,
    unsigned query_start, float scale
) {
    constexpr unsigned Rows = 64;
    constexpr unsigned threads = Rows * 2;
    using Tile = __half[tile_keys][HeadDim];
    const unsigned group = kv_heads ? heads / kv_heads : 0;
    if (blockDim.x != threads || group == 0 || group > 16 || (group & (group - 1)) != 0 ||
        group * kv_heads != heads || rows == 0) return;
    const unsigned lane = threadIdx.x % 32;
    const unsigned warp = threadIdx.x / 32;
    const unsigned quad = lane / 4;
    const unsigned pair = (lane % 4) * 2;
    const unsigned tile_rows = Rows / group;
    const unsigned first_row = blockIdx.x * tile_rows;
    const unsigned kv_head = blockIdx.y;
    if (first_row >= rows || kv_head >= kv_heads) return;
    const unsigned row_pair[2] = {warp * 16 + quad, warp * 16 + quad + 8};
    unsigned pos[2];
    size_t query_head[2];
    bool valid[2];
    #pragma unroll
    for (unsigned r = 0; r < 2; ++r) {
        const unsigned row = first_row + row_pair[r] / group;
        pos[r] = query_start + row;
        query_head[r] = size_t(row) * heads + kv_head * group + row_pair[r] % group;
        valid[r] = row < rows;
    }

    extern __shared__ __align__(16) __half shared_tiles[];
    Tile& query_tile = *reinterpret_cast<Tile*>(shared_tiles);
    Tile& cache_tile = *reinterpret_cast<Tile*>(shared_tiles + tile_keys * HeadDim);
    __shared__ uint32_t pages[tile_keys / 16];
    for (unsigned index = threadIdx.x; index < Rows * HeadDim; index += threads) {
        const unsigned tile_row = index / HeadDim;
        const unsigned feature = index % HeadDim;
        const unsigned row = first_row + tile_row / group;
        const size_t head = size_t(row) * heads + kv_head * group + tile_row % group;
        query_tile[tile_row][tile_column(tile_row, feature)] =
            row < rows ? to_half(query[head * HeadDim + feature]) : __float2half_rn(0.0f);
    }

    const unsigned end = query_start + min(rows, first_row + tile_rows);
    float maximum[2] = {-INFINITY, -INFINITY};
    float denom[2] = {};
    float out[HeadDim / 8][4] = {};
    for (unsigned first_key = 0; first_key < end; first_key += tile_keys) {
        if (threadIdx.x < tile_keys / 16) {
            const unsigned logical = first_key / 16 + threadIdx.x;
            const uint32_t page = page_count == 0 ? logical : logical < page_count ? page_ids[logical] : UINT32_MAX;
            pages[threadIdx.x] = page != UINT32_MAX && size_t(page) * 16 < capacity ? page : UINT32_MAX;
        }
        __syncthreads();
        #pragma unroll 4
        for (unsigned index = threadIdx.x * vector; index < tile_keys * HeadDim; index += threads * vector) {
            const unsigned row = index / HeadDim;
            const unsigned feature = index % HeadDim;
            const uint32_t page = pages[row / 16];
            const bool present = page != UINT32_MAX && first_key + row < end;
            const size_t offset = present ? ((size_t(page) * 16 + row % 16) * kv_heads + kv_head) * HeadDim + feature : 0;
            copy_vector(&cache_tile[row][tile_column(row, feature)], keys + offset, present);
        }
        asm volatile("cp.async.commit_group;\n\tcp.async.wait_group 0;" ::: "memory");
        __syncthreads();

        float scores[tile_keys / 8][4] = {};
        #pragma unroll
        for (unsigned d = 0; d < HeadDim / 16; ++d) {
            uint32_t a[4];
            const unsigned query_row = warp * 16 + (lane & 7) + ((lane >> 3) & 1) * 8;
            load_quad<false>(&query_tile[query_row][tile_column(query_row, d * 16 + (lane >> 4) * 8)], a);
            #pragma unroll
            for (unsigned n = 0; n < tile_keys / 8; ++n) {
                uint32_t b0, b1;
                const unsigned row = n * 8 + (lane & 7);
                const unsigned feature = d * 16 + (lane & 8);
                load_pair<false>(&cache_tile[row][tile_column(row, feature)], b0, b1);
                mma(scores[n], a[0], a[1], a[2], a[3], b0, b1);
            }
        }
        __syncthreads();
        #pragma unroll 4
        for (unsigned index = threadIdx.x * vector; index < tile_keys * HeadDim; index += threads * vector) {
            const unsigned row = index / HeadDim;
            const unsigned feature = index % HeadDim;
            const uint32_t page = pages[row / 16];
            const bool present = page != UINT32_MAX && first_key + row < end;
            const size_t offset = present ? ((size_t(page) * 16 + row % 16) * kv_heads + kv_head) * HeadDim + feature : 0;
            copy_vector(&cache_tile[row][tile_column(row, feature)], values + offset, present);
        }
        asm volatile("cp.async.commit_group;" ::: "memory");

        float next_max[2] = {maximum[0], maximum[1]};
        #pragma unroll
        for (unsigned n = 0; n < tile_keys / 8; ++n) {
            const unsigned key = first_key + n * 8 + pair;
            const bool present = pages[n / 2] != UINT32_MAX;
            #pragma unroll
            for (unsigned r = 0; r < 2; ++r) {
                #pragma unroll
                for (unsigned i = 0; i < 2; ++i) {
                    const bool allowed = valid[r] && present && key + i <= pos[r];
                    scores[n][2 * r + i] = allowed ? scores[n][2 * r + i] * scale : -INFINITY;
                }
                next_max[r] = fmaxf(next_max[r], fmaxf(scores[n][2 * r], scores[n][2 * r + 1]));
            }
        }
        float carry[2];
        #pragma unroll
        for (unsigned r = 0; r < 2; ++r) {
            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 1));
            next_max[r] = fmaxf(next_max[r], __shfl_xor_sync(0xffffffff, next_max[r], 2));
            carry[r] = next_max[r] == -INFINITY ? 1.0f : __expf(maximum[r] - next_max[r]);
            const float center = next_max[r] == -INFINITY ? 0.0f : next_max[r];
            float sum = 0.0f;
            #pragma unroll
            for (unsigned n = 0; n < tile_keys / 8; ++n) {
                scores[n][2 * r] = __expf(scores[n][2 * r] - center);
                scores[n][2 * r + 1] = __expf(scores[n][2 * r + 1] - center);
                sum += scores[n][2 * r] + scores[n][2 * r + 1];
            }
            sum += __shfl_xor_sync(0xffffffff, sum, 1);
            sum += __shfl_xor_sync(0xffffffff, sum, 2);
            denom[r] = __fmaf_rn(denom[r], carry[r], sum);
            maximum[r] = next_max[r];
        }
        #pragma unroll
        for (unsigned d = 0; d < HeadDim / 8; ++d) {
            out[d][0] *= carry[0];
            out[d][1] *= carry[0];
            out[d][2] *= carry[1];
            out[d][3] *= carry[1];
        }
        asm volatile("cp.async.wait_group 0;" ::: "memory");
        __syncthreads();
        #pragma unroll
        for (unsigned n = 0; n < tile_keys / 8; n += 2) {
            const uint32_t p0 = pack_pair(scores[n][0], scores[n][1]);
            const uint32_t p1 = pack_pair(scores[n][2], scores[n][3]);
            const uint32_t p2 = pack_pair(scores[n + 1][0], scores[n + 1][1]);
            const uint32_t p3 = pack_pair(scores[n + 1][2], scores[n + 1][3]);
            #pragma unroll
            for (unsigned d = 0; d < HeadDim / 8; ++d) {
                uint32_t b0, b1;
                const unsigned row = n * 8 + (lane & 15);
                load_pair<true>(&cache_tile[row][tile_column(row, d * 8)], b0, b1);
                mma(out[d], p0, p1, p2, p3, b0, b1);
            }
        }
        __syncthreads();
    }

    #pragma unroll
    for (unsigned r = 0; r < 2; ++r) {
        if (!valid[r]) continue;
        // A NaN score among the row's visible keys reached its sum: the row is
        // NaN, as in SDPA (bit test, safe under fast math). A row with no
        // visible key keeps its zero.
        const float inverse = denom[r] > 0.0f ? 1.0f / denom[r] : ((__float_as_uint(denom[r]) & 0x7fffffffu) > 0x7f800000u ? denom[r] : 0.0f);
        #pragma unroll
        for (unsigned d = 0; d < HeadDim / 8; ++d) {
            const size_t idx = query_head[r] * HeadDim + d * 8 + pair;
            store_output(output, idx, out[d][r * 2] * inverse);
            store_output(output, idx + 1, out[d][r * 2 + 1] * inverse);
        }
    }
}
} // namespace antfly_paged_causal_prefill_f16

extern "C" __global__ __launch_bounds__(256)
void antfly_paged_causal_prefill_f16_d128_m128n64(
    float* output, const float* query, const __half* keys, const __half* values, const uint32_t* page_ids,
    unsigned rows, unsigned heads, unsigned kv_heads, unsigned capacity, unsigned page_count,
    unsigned query_start, float scale
) {
    const size_t item = blockIdx.z;
    output += item * rows * heads * 128;
    query += item * rows * heads * 128;
    keys += item * capacity * kv_heads * 128;
    values += item * capacity * kv_heads * 128;
    antfly_paged_causal_prefill_f16::tile<128>(output, query, keys, values, page_ids, rows, heads, kv_heads, capacity, page_count, query_start, scale);
}

extern "C" __global__ __launch_bounds__(256)
void antfly_paged_causal_prefill_f16_d128_m128n64_varlen(
    float* output, const float* query, const __half* keys, const __half* values, const uint32_t* starts,
    unsigned heads, unsigned kv_heads, float scale
) {
    const unsigned start = starts[blockIdx.z];
    const unsigned rows = starts[blockIdx.z + 1] - start;
    output += size_t(start) * heads * 128;
    query += size_t(start) * heads * 128;
    keys += size_t(start) * kv_heads * 128;
    values += size_t(start) * kv_heads * 128;
    antfly_paged_causal_prefill_f16::tile<128, float, float>(output, query, keys, values, nullptr, rows, heads, kv_heads, rows, 0u, 0u, scale);
}

extern "C" __global__ __launch_bounds__(256)
void antfly_paged_causal_prefill_f16q_bf16o_d128_m128n64_varlen(
    unsigned short* output, const __half* query, const __half* keys, const __half* values, const uint32_t* starts,
    unsigned heads, unsigned kv_heads, float scale
) {
    const unsigned start = starts[blockIdx.z];
    const unsigned rows = starts[blockIdx.z + 1] - start;
    output += size_t(start) * heads * 128;
    query += size_t(start) * heads * 128;
    keys += size_t(start) * kv_heads * 128;
    values += size_t(start) * kv_heads * 128;
    antfly_paged_causal_prefill_f16::tile<128, __half, unsigned short>(output, query, keys, values, nullptr, rows, heads, kv_heads, rows, 0u, 0u, scale);
}

extern "C" __global__ __launch_bounds__(128)
void antfly_paged_causal_prefill_f16_d256_m64n64(
    float* output, const float* query, const __half* keys, const __half* values, const uint32_t* page_ids,
    unsigned rows, unsigned heads, unsigned kv_heads, unsigned capacity, unsigned page_count,
    unsigned query_start, float scale
) {
    const size_t item = blockIdx.z;
    output += item * rows * heads * 256;
    query += item * rows * heads * 256;
    keys += item * capacity * kv_heads * 256;
    values += item * capacity * kv_heads * 256;
    antfly_paged_causal_prefill_f16::shared_query_tile<256>(output, query, keys, values, page_ids, rows, heads, kv_heads, capacity, page_count, query_start, scale);
}

extern "C" __global__ __launch_bounds__(128)
void antfly_paged_causal_prefill_f16_d256_m64n64_varlen(
    float* output, const float* query, const __half* keys, const __half* values, const uint32_t* starts,
    unsigned heads, unsigned kv_heads, float scale
) {
    const unsigned start = starts[blockIdx.z];
    const unsigned rows = starts[blockIdx.z + 1] - start;
    output += size_t(start) * heads * 256;
    query += size_t(start) * heads * 256;
    keys += size_t(start) * kv_heads * 256;
    values += size_t(start) * kv_heads * 256;
    antfly_paged_causal_prefill_f16::shared_query_tile<256, float, float>(output, query, keys, values, nullptr, rows, heads, kv_heads, rows, 0u, 0u, scale);
}

extern "C" __global__ __launch_bounds__(128)
void antfly_paged_causal_prefill_f16q_bf16o_d256_m64n64_varlen(
    unsigned short* output, const __half* query, const __half* keys, const __half* values, const uint32_t* starts,
    unsigned heads, unsigned kv_heads, float scale
) {
    const unsigned start = starts[blockIdx.z];
    const unsigned rows = starts[blockIdx.z + 1] - start;
    output += size_t(start) * heads * 256;
    query += size_t(start) * heads * 256;
    keys += size_t(start) * kv_heads * 256;
    values += size_t(start) * kv_heads * 256;
    antfly_paged_causal_prefill_f16::shared_query_tile<256, __half, unsigned short>(output, query, keys, values, nullptr, rows, heads, kv_heads, rows, 0u, 0u, scale);
}
