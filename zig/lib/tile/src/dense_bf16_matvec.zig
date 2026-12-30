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

//! Dense BF16-weight matrix-vector programs for CUDA (`dense_bf16_matvec`):
//! plain BF16 weights at fixed input widths (64, 2,048, 2,304, 3,072), lossless
//! adaptive-exponent packed BF16 tiles (eight weights per vector, raw tiles
//! kept for out-of-range exponents) with pack, spill count and restore
//! entries, interleaved INT8 and Q8-block tiles, one-to-four-row batches and
//! streamed or segmented schedules, the 2,048-to-512 and 512-to-2,048 shared
//! expert projection, and the Q4/Q8 upper-bound shortlist with BF16 seed,
//! refine and greedy-index steps for the vocabulary head.
//!
//! The width suffixes of the entry names are the static widths the schedules
//! are compiled for. Tile codegen writes this source to
//! `pkg/inference/src/ops/cuda/prototypes/dense_bf16_matvec.cu`;
//! `scripts/regen_cuda_standalone.py` builds `dense_bf16_matvec.ptx`
//! (CUDA 13.0, compute_80).

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <cuda_fp16.h>
    \\#include <stdint.h>
    \\#include <math.h>
    \\
    \\namespace antfly_dense_bf16_matvec {
    \\constexpr unsigned vectors_per_tile = 32;
    \\constexpr unsigned high_exponent_base = 54;
    \\
    \\// Eight weights per vector. Store all low bytes and four bits per high byte.
    \\// Tiles with an exponent outside the encodable range retain their raw bits.
    \\struct PackedWeights {
    \\    uint2* low;
    \\    uint32_t* high;
    \\    uint32_t* tiles;
    \\    uint4* spill;
    \\
    \\    __device__ uint4 operator[](size_t index) const {
    \\        const uint32_t id = tiles[index / vectors_per_tile];
    \\        return id != 0 ? spilled(id, index % vectors_per_tile) : compact(index);
    \\    }
    \\
    \\    // Adaptive tiles use the high descriptor bit for an explicit exponent
    \\    // base. Zero selects the original fixed base; positive spill IDs name
    \\    // the raw packets in the same layout as the fixed-base packer.
    \\    __device__ uint4 adaptive(size_t index) const {
    \\        const uint32_t id = tiles[index / vectors_per_tile];
    \\        if (id != 0 && (id >> 31) == 0) return spilled(id, index % vectors_per_tile);
    \\        return compact(index, id == 0 ? high_exponent_base : id & 127u);
    \\    }
    \\
    \\    template<bool Stream = false>
    \\    __device__ uint4 spilled(unsigned id, unsigned vector) const {
    \\        const uint4* packet = spill + (size_t)(id - 1) * vectors_per_tile + vector;
    \\        return Stream ? __ldcs(packet) : *packet;
    \\    }
    \\
    \\    template<bool Stream = false>
    \\    __device__ uint4 compact(size_t index, unsigned base = high_exponent_base) const {
    \\        const uint2 lo = Stream ? __ldcs(low + index) : low[index];
    \\        const uint32_t code = Stream ? __ldcs(high + index) : high[index];
    \\        const uint32_t first = expand(code, base);
    \\        const uint32_t last = expand(code >> 4, base);
    \\        return make_uint4(__byte_perm(lo.x, first, 0x5140), __byte_perm(lo.x, first, 0x7362),
    \\                          __byte_perm(lo.y, last, 0x5140), __byte_perm(lo.y, last, 0x7362));
    \\    }
    \\
    \\    static __device__ uint32_t expand(uint32_t code, unsigned base) {
    \\        const uint32_t exponent = (code & 0x07070707u) + base * 0x01010101u;
    \\        return exponent | ((code & 0x08080808u) << 4);
    \\    }
    \\};
    \\static_assert(sizeof(PackedWeights) == 32, "packed BF16 view ABI");
    \\
    \\// Store the packets read by one warp together, while keeping the spill
    \\// offsets and raw spill packets in logical row order.
    \\__device__ size_t interleaved_index(size_t row, unsigned vector, unsigned row_vectors, unsigned lanes) {
    \\    const unsigned rows_per_warp = 32 / lanes;
    \\    return (row / rows_per_warp) * row_vectors * rows_per_warp +
    \\           (vector / lanes) * 32 + (row % rows_per_warp) * lanes + vector % lanes;
    \\}
    \\
    \\struct InputSegments {
    \\    const uint4* first;
    \\    const uint4* second;
    \\    const uint4* third;
    \\    unsigned first_end;
    \\    unsigned second_end;
    \\};
    \\static_assert(sizeof(InputSegments) == 32, "BF16 input segment ABI");
    \\
    \\__device__ const uint4* row_input(const uint4* input, unsigned) {
    \\    return input;
    \\}
    \\
    \\__device__ const uint4* row_input(InputSegments input, unsigned row) {
    \\    return row < input.first_end ? input.first : row < input.second_end ? input.second : input.third;
    \\}
    \\
    \\template<bool Store, bool Adaptive = false>
    \\__device__ void pack_tiles(const uint4* raw, PackedWeights packed, unsigned tile_count, unsigned* spill_count, unsigned spill_limit,
    \\                           unsigned row_vectors = 0, unsigned lanes = 32) {
    \\    const unsigned tile = blockIdx.x * (blockDim.x / vectors_per_tile) + threadIdx.x / vectors_per_tile;
    \\    if (tile >= tile_count) return;
    \\    const unsigned lane = threadIdx.x % vectors_per_tile;
    \\    const size_t index = (size_t)tile * vectors_per_tile + lane;
    \\    const uint4 value = raw[index];
    \\    const unsigned words[] = { value.x, value.y, value.z, value.w };
    \\    unsigned base = high_exponent_base;
    \\    unsigned lowest = 127, highest = 0;
    \\    bool fits = true;
    \\    #pragma unroll
    \\    for (unsigned word : words) {
    \\        const unsigned a = (word >> 8) & 0x7fu;
    \\        const unsigned b = (word >> 24) & 0x7fu;
    \\        fits &= a - high_exponent_base < 8 && b - high_exponent_base < 8;
    \\        if constexpr (Adaptive) {
    \\            lowest = min(lowest, min(a, b));
    \\            highest = max(highest, max(a, b));
    \\        }
    \\    }
    \\    fits = __all_sync(0xffffffffu, fits);
    \\    if constexpr (Adaptive) {
    \\        if (!fits) {
    \\            base = __reduce_min_sync(0xffffffffu, lowest);
    \\            fits = __reduce_max_sync(0xffffffffu, highest) - base < 8;
    \\        }
    \\    }
    \\    if (!fits) {
    \\        unsigned id = lane == 0 ? atomicAdd(spill_count, 1) : 0;
    \\        if constexpr (Store) {
    \\            id = __shfl_sync(0xffffffffu, id, 0);
    \\            if (id >= spill_limit) return;
    \\            if (lane == 0) packed.tiles[tile] = id + 1;
    \\            packed.spill[(size_t)id * vectors_per_tile + lane] = value;
    \\        }
    \\        return;
    \\    }
    \\    if constexpr (Store) {
    \\        if (lane == 0) packed.tiles[tile] = base == high_exponent_base ? 0 : (0x80000000u | base);
    \\        uint2 low = {};
    \\        uint32_t high = 0;
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) {
    \\            const unsigned word = words[i];
    \\            const unsigned a = word >> 8 & 0xffu;
    \\            const unsigned b = word >> 24;
    \\            const unsigned code_a = ((a & 0x7fu) - base) | ((a & 0x80u) >> 4);
    \\            const unsigned code_b = ((b & 0x7fu) - base) | ((b & 0x80u) >> 4);
    \\            const unsigned shift = (i % 2) * 16;
    \\            const unsigned lower_bytes = (word & 0xffu) | ((word >> 8) & 0xff00u);
    \\            if (i < 2) low.x |= lower_bytes << shift;
    \\            else low.y |= lower_bytes << shift;
    \\            high |= (code_a | code_b << 8) << (shift + (i / 2) * 4);
    \\        }
    \\        const unsigned row_tiles = row_vectors / vectors_per_tile;
    \\        const size_t target = lanes == 32 ? index :
    \\            interleaved_index(tile / row_tiles, (tile % row_tiles) * vectors_per_tile + lane, row_vectors, lanes);
    \\        packed.low[target] = low;
    \\        packed.high[target] = high;
    \\    }
    \\}
    \\
    \\__device__ void dot_pair(float& low, float& high, uint32_t a, uint32_t w) {
    \\    low = __fmaf_rn(__uint_as_float(a << 16), __uint_as_float(w << 16), low);
    \\    high = __fmaf_rn(__uint_as_float(a & 0xffff0000u), __uint_as_float(w & 0xffff0000u), high);
    \\}
    \\
    \\template<unsigned LaneCount, unsigned Width, typename Weights>
    \\__device__ float dense_dot(const uint4* activation, Weights weights, unsigned row) {
    \\    constexpr unsigned vectors = Width / 8;
    \\    const unsigned lane = threadIdx.x % LaneCount;
    \\    const size_t base = (size_t)row * vectors;
    \\    float s0 = 0.0f, s1 = 0.0f, s2 = 0.0f, s3 = 0.0f;
    \\    #pragma unroll 4
    \\    for (unsigned j = lane; j < vectors; j += LaneCount) {
    \\        const uint4 a = activation[j];
    \\        const uint4 weight = weights[base + j];
    \\        dot_pair(s0, s1, a.x, weight.x);
    \\        dot_pair(s2, s3, a.y, weight.y);
    \\        dot_pair(s0, s1, a.z, weight.z);
    \\        dot_pair(s2, s3, a.w, weight.w);
    \\    }
    \\    float sum = (s0 + s1) + (s2 + s3);
    \\    #pragma unroll
    \\    for (unsigned offset = LaneCount / 2; offset != 0; offset /= 2)
    \\        sum += __shfl_down_sync(__activemask(), sum, offset, LaneCount);
    \\    return sum;
    \\}
    \\
    \\template<unsigned LaneCount, unsigned Width, typename Result, typename Input, typename Weights>
    \\__device__ void dense(Result* out, Input input, Weights weights, unsigned n) {
    \\    const unsigned row = blockIdx.x * (blockDim.x / LaneCount) + threadIdx.x / LaneCount;
    \\    if (row >= n) return;
    \\    const float sum = dense_dot<LaneCount, Width>(row_input(input, row), weights, row);
    \\    if (threadIdx.x % LaneCount == 0) out[row] = Result(sum);
    \\}
    \\
    \\template<unsigned Lanes, unsigned Width, unsigned Batch = 1, bool Stream = false, typename Input>
    \\__device__ void dense_interleaved(__nv_bfloat16* out, Input input, PackedWeights weights, unsigned n) {
    \\    constexpr unsigned vectors = Width / 8;
    \\    const unsigned lane = threadIdx.x % Lanes;
    \\    const unsigned row = blockIdx.x * (blockDim.x / Lanes) + threadIdx.x / Lanes;
    \\    if (row >= n) return;
    \\    const uint4* activation = row_input(input, row);
    \\    const auto* tile_ids = weights.tiles + (size_t)row * (vectors / vectors_per_tile);
    \\    const size_t first_packet = interleaved_index(row, lane, vectors, Lanes);
    \\    float s0[Batch] = {}, s1[Batch] = {}, s2[Batch] = {}, s3[Batch] = {};
    \\    for (unsigned tile = 0; tile < vectors / vectors_per_tile; ++tile) {
    \\        const unsigned id = tile_ids[tile];
    \\        const unsigned base = tile * vectors_per_tile;
    \\        #pragma unroll
    \\        for (unsigned x = lane; x < vectors_per_tile; x += Lanes) {
    \\            const uint4 first = activation[base + x];
    \\            const uint4 w = id ? weights.spilled<Stream>(id, x) :
    \\                weights.compact<Stream>(first_packet + (base + x) / Lanes * 32);
    \\            #pragma unroll
    \\            for (unsigned item = 0; item < Batch; ++item) {
    \\                const uint4 a = item == 0 ? first : activation[item * vectors + base + x];
    \\                dot_pair(s0[item], s1[item], a.x, w.x);
    \\                dot_pair(s2[item], s3[item], a.y, w.y);
    \\                dot_pair(s0[item], s1[item], a.z, w.z);
    \\                dot_pair(s2[item], s3[item], a.w, w.w);
    \\            }
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned item = 0; item < Batch; ++item) {
    \\        float sum = (s0[item] + s1[item]) + (s2[item] + s3[item]);
    \\        #pragma unroll
    \\        for (unsigned offset = Lanes / 2; offset != 0; offset /= 2)
    \\            sum += __shfl_down_sync(__activemask(), sum, offset, Lanes);
    \\        if (lane == 0) out[(size_t)item * n + row] = __float2bfloat16_rn(sum);
    \\    }
    \\}
    \\// Keep the scalar 256-thread reduction tree for every independent row.
    \\template<unsigned Rows>
    \\__device__ void packed_f32_rows_2048(PackedWeights weights, const float* input,
    \\                                     float* out, unsigned n) {
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned lane = tid % 32;
    \\    const unsigned warp = tid / 32;
    \\    const uint4 packet = weights.adaptive(size_t(blockIdx.x) * 256 + tid);
    \\    const auto* w = reinterpret_cast<const __nv_bfloat16*>(&packet);
    \\    __shared__ float partial[Rows][8];
    \\    #pragma unroll
    \\    for (unsigned row = 0; row < Rows; ++row) {
    \\        const auto* in = reinterpret_cast<const float4*>(input + row * 2048 + tid * 8);
    \\        float sum = 0.f;
    \\        #pragma unroll
    \\        for (unsigned h = 0; h < 2; ++h) {
    \\            const float4 x = in[h];
    \\            sum = __fmaf_rn(__bfloat162float(w[h * 4]), x.x, sum);
    \\            sum = __fmaf_rn(__bfloat162float(w[h * 4 + 1]), x.y, sum);
    \\            sum = __fmaf_rn(__bfloat162float(w[h * 4 + 2]), x.z, sum);
    \\            sum = __fmaf_rn(__bfloat162float(w[h * 4 + 3]), x.w, sum);
    \\        }
    \\        #pragma unroll
    \\        for (unsigned offset = 16; offset; offset /= 2)
    \\            sum += __shfl_down_sync(0xffffffffu, sum, offset);
    \\        if (!lane) partial[row][warp] = sum;
    \\    }
    \\    __syncthreads();
    \\    if (warp < Rows) {
    \\        float sum = lane < 8 ? partial[warp][lane] : 0.f;
    \\        #pragma unroll
    \\        for (unsigned offset = 16; offset; offset /= 2)
    \\            sum += __shfl_down_sync(0xffffffffu, sum, offset);
    \\        if (!lane) out[size_t(warp) * n + blockIdx.x] = sum;
    \\    }
    \\}
    \\// Match the serial SM121 cuBLAS BF16 shared-expert GEMV. Each warp owns one
    \\// output channel and reuses its matrix values across independent requests.
    \\// The gate/up GEMV stripes scalars across lanes. Down distributes contiguous
    \\// 16-value fragments. Both finish with the same descending warp reduction.
    \\template<unsigned Rows, unsigned Width>
    \\__device__ void shared_expert_rows(const __nv_bfloat16* weights, const __nv_bfloat16* input,
    \\                                   float* output, unsigned n) {
    \\    const unsigned channel = blockIdx.x * (blockDim.x / 32) + threadIdx.x / 32;
    \\    if (channel >= n) return;
    \\    const unsigned lane = threadIdx.x % 32;
    \\    const __nv_bfloat16* w = weights + size_t(channel) * Width;
    \\    float sums[Rows] = {};
    \\    if constexpr (Width == 2048) {
    \\        #pragma unroll 4
    \\        for (unsigned i = lane; i < Width; i += 32) {
    \\            const float value = __bfloat162float(w[i]);
    \\            #pragma unroll
    \\            for (unsigned r = 0; r < Rows; ++r)
    \\                sums[r] = __fmaf_rn(value, __bfloat162float(input[r * Width + i]), sums[r]);
    \\        }
    \\    } else {
    \\        #pragma unroll
    \\        for (unsigned half = 0; half < 2; ++half) {
    \\            const unsigned i = lane * 16 + half * 8;
    \\            const uint4 packet = *reinterpret_cast<const uint4*>(w + i);
    \\            const auto* v = reinterpret_cast<const __nv_bfloat16*>(&packet);
    \\            #pragma unroll
    \\            for (unsigned r = 0; r < Rows; ++r) {
    \\                const uint4 a = *reinterpret_cast<const uint4*>(input + r * Width + i);
    \\                const auto* x = reinterpret_cast<const __nv_bfloat16*>(&a);
    \\                #pragma unroll
    \\                for (unsigned j = 0; j < 8; ++j)
    \\                    sums[r] = __fmaf_rn(__bfloat162float(v[j]), __bfloat162float(x[j]), sums[r]);
    \\            }
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned r = 0; r < Rows; ++r) {
    \\        float sum = sums[r];
    \\        #pragma unroll
    \\        for (unsigned offset = 16; offset; offset /= 2)
    \\            sum += __shfl_down_sync(0xffffffffu, sum, offset);
    \\        if (lane == 0) output[r * n + channel] = sum;
    \\    }
    \\}
    \\
    \\template<unsigned Rows>
    \\__device__ void shared_expert_width(const __nv_bfloat16* w, const __nv_bfloat16* x,
    \\                                    float* out, unsigned n, unsigned k) {
    \\    if (k == 2048) shared_expert_rows<Rows, 2048>(w, x, out, n);
    \\    else shared_expert_rows<Rows, 512>(w, x, out, n);
    \\}
    \\} // namespace antfly_dense_bf16_matvec
    \\
    \\using namespace antfly_dense_bf16_matvec;
    \\
    \\// One route per grid row. Gate/up can address two halves of a single
    \\// expert matrix and broadcast the input. Down consumes per-route rows.
    \\extern "C" __global__ void antfly_indexed_bf16_matvec_f32(
    \\    const __nv_bfloat16* weights, const __nv_bfloat16* input, const int* ids,
    \\    float* output, unsigned n, unsigned k, unsigned expert_rows, unsigned repeat, unsigned experts
    \\) {
    \\    const unsigned route = blockIdx.y;
    \\    const unsigned expert = static_cast<unsigned>(ids[route]);
    \\    if (expert >= experts) return;
    \\    shared_expert_width<1>(weights + size_t(expert) * expert_rows * k,
    \\                           input + size_t(route / repeat) * k, output + size_t(route) * n, n, k);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_bf16_shared_expert_f32(
    \\    const __nv_bfloat16* w, const __nv_bfloat16* input, float* out,
    \\    unsigned n, unsigned k, unsigned rows
    \\) {
    \\    switch (rows) {
    \\    case 2: return shared_expert_width<2>(w, input, out, n, k);
    \\    case 3: return shared_expert_width<3>(w, input, out, n, k);
    \\    case 4: return shared_expert_width<4>(w, input, out, n, k);
    \\    }
    \\}
    \\
    \\// The prefill GEMM consumes the original BF16 bits in row-major order.
    \\extern "C" __global__ void antfly_unpack_bf16_exponent_tiles(
    \\    uint2* low, uint32_t* high, uint32_t* tiles, uint4* spill, uint4* raw, unsigned vectors
    \\) {
    \\    const unsigned index = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (index < vectors) raw[index] = PackedWeights{low, high, tiles, spill}.adaptive(index);
    \\}
    \\
    \\extern "C" __global__ void antfly_count_adaptive_bf16_spill_tiles(
    \\    const uint4* raw, unsigned tiles, unsigned* spill_count
    \\) {
    \\    pack_tiles<false, true>(raw, {}, tiles, spill_count, 0);
    \\}
    \\
    \\extern "C" __global__ void antfly_pack_adaptive_bf16_tiles(
    \\    const uint4* raw, const __grid_constant__ PackedWeights packed, unsigned tiles,
    \\    unsigned* spill_count, unsigned spill_limit, unsigned row_vectors, unsigned lanes
    \\) {
    \\    pack_tiles<true, true>(raw, packed, tiles, spill_count, spill_limit, row_vectors, lanes);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_packed_bf16_f32_rows_2048(
    \\    uint2* low, uint32_t* high, uint32_t* tiles, uint4* spill,
    \\    const float* input, float* out, unsigned n, unsigned rows
    \\) {
    \\    const PackedWeights w{low, high, tiles, spill};
    \\    switch (rows) {
    \\    case 1: return packed_f32_rows_2048<1>(w, input, out, n);
    \\    case 2: return packed_f32_rows_2048<2>(w, input, out, n);
    \\    case 3: return packed_f32_rows_2048<3>(w, input, out, n);
    \\    case 4: return packed_f32_rows_2048<4>(w, input, out, n);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_count_bf16_exponent_spill_tiles(
    \\    const uint4* raw, unsigned tile_count, unsigned* spill_count
    \\) {
    \\    pack_tiles<false>(raw, {}, tile_count, spill_count, 0);
    \\}
    \\
    \\extern "C" __global__ void antfly_pack_bf16_exponent_tiles(
    \\    const uint4* raw, const __grid_constant__ PackedWeights packed,
    \\    unsigned tile_count, unsigned* spill_count, unsigned spill_limit, unsigned row_vectors, unsigned lanes
    \\) {
    \\    pack_tiles<true>(raw, packed, tile_count, spill_count, spill_limit, row_vectors, lanes);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_bf16_matvec_f32_2304(
    \\    float* out, const uint4* input, const uint4* weights, unsigned n
    \\) {
    \\    dense<32, 2304>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_bf16_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const uint4* input, const uint4* weights, unsigned n
    \\) {
    \\    dense<8, 2304>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_bf16_matvec_bf16_3072(
    \\    __nv_bfloat16* out, const uint4* input, const uint4* weights, unsigned n
    \\) {
    \\    dense<16, 3072>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_bf16_matvec_f32_64(
    \\    float* out, const uint4* input, const uint4* weights, unsigned n
    \\) {
    \\    dense<4, 64>(out, input, weights, n);
    \\}
    \\
    \\struct Bf16WeightTriplet { const uint4* values[3]; };
    \\static_assert(sizeof(Bf16WeightTriplet) == 24, "BF16 weight group ABI");
    \\
    \\extern "C" __global__ void antfly_dense_bf16_matvec_three_f32_64(
    \\    float* out, const uint4* input, const __grid_constant__ Bf16WeightTriplet weights, unsigned n
    \\) {
    \\    const unsigned row = blockIdx.y;
    \\    dense<4, 64>(out + (size_t)row * n, input + row * 8, weights.values[row], n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_packed_bf16_matvec_f32_2304(
    \\    float* out, const uint4* input, const __grid_constant__ PackedWeights weights, unsigned n
    \\) {
    \\    dense<32, 2304>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_bf16_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ PackedWeights weights, unsigned n
    \\) {
    \\    dense_interleaved<8, 2304>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_bf16_matvec_bf16_3072(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ PackedWeights weights, unsigned n
    \\) {
    \\    dense_interleaved<16, 3072>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_bf16_matvec_batch_bf16_3072(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ PackedWeights weights, unsigned n, unsigned batch
    \\) {
    \\    switch (batch) {
    \\        case 2: dense_interleaved<16, 3072, 2>(out, input, weights, n); break;
    \\        case 3: dense_interleaved<16, 3072, 3>(out, input, weights, n); break;
    \\        case 4: dense_interleaved<16, 3072, 4>(out, input, weights, n); break;
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_bf16_segmented_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const __grid_constant__ InputSegments input,
    \\    const __grid_constant__ PackedWeights weights, unsigned n
    \\) {
    \\    dense_interleaved<8, 2304>(out, input, weights, n);
    \\}
    \\
    \\// Two-warp GB10 launches stream the single-use weight planes. Each output
    \\// keeps the same lanes, packet order and floating-point reduction.
    \\extern "C" __global__ void antfly_dense_interleaved_stream_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ PackedWeights weights, unsigned n
    \\) {
    \\    dense_interleaved<8, 2304, 1, true>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_stream_matvec_bf16_3072(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ PackedWeights weights, unsigned n
    \\) {
    \\    dense_interleaved<16, 3072, 1, true>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_stream_segmented_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const __grid_constant__ InputSegments input,
    \\    const __grid_constant__ PackedWeights weights, unsigned n
    \\) {
    \\    dense_interleaved<8, 2304, 1, true>(out, input, weights, n);
    \\}
    \\
    \\namespace antfly_dense_bf16_matvec {
    \\struct Int8Weights { uint2* codes; float* scales; };
    \\static_assert(sizeof(Int8Weights) == 16, "INT8 weight ABI");
    \\
    \\__device__ uint32_t pack8(const float* xs, float factor, unsigned offset) {
    \\    uint32_t result = 0;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i)
    \\        result |= (__float2int_rn(xs[i + offset] * factor) & 255u) << (i * 8);
    \\    return result;
    \\}
    \\
    \\// Pack the same warp-contiguous layout as the BF16 matvec.
    \\__device__ void pack_int8_tiles(const uint4* raw, Int8Weights packed, unsigned rows, unsigned width, unsigned lanes, unsigned* invalid) {
    \\    const unsigned row_vectors = width / 8;
    \\    const unsigned tiles_per_row = row_vectors / vectors_per_tile;
    \\    const unsigned tile = blockIdx.x * (blockDim.x / 32) + threadIdx.x / 32;
    \\    if (tile >= rows * tiles_per_row) return;
    \\    const unsigned lane = threadIdx.x % 32;
    \\    const uint4 value = raw[(size_t)tile * vectors_per_tile + lane];
    \\    const uint32_t words[4] = {value.x, value.y, value.z, value.w};
    \\    float x[8];
    \\    float max_value = 0;
    \\    bool finite = true;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        x[i * 2] = __uint_as_float(words[i] << 16);
    \\        x[i * 2 + 1] = __uint_as_float(words[i] & 0xffff0000u);
    \\        finite &= isfinite(x[i * 2]) && isfinite(x[i * 2 + 1]);
    \\        max_value = fmaxf(max_value, fmaxf(fabsf(x[i * 2]), fabsf(x[i * 2 + 1])));
    \\    }
    \\    #pragma unroll
    \\    for (unsigned d = 16; d; d >>= 1)
    \\        max_value = fmaxf(max_value, __shfl_xor_sync(0xffffffffu, max_value, d));
    \\    const float factor = max_value == 0 ? 1 : 127.0f / max_value;
    \\    if (__any_sync(0xffffffffu, !finite || !isfinite(factor))) {
    \\        if (lane == 0) atomicExch(invalid, 1u);
    \\        return;
    \\    }
    \\    const size_t index = interleaved_index(tile / tiles_per_row, (tile % tiles_per_row) * vectors_per_tile + lane, row_vectors, lanes);
    \\    packed.codes[index] = make_uint2(pack8(x, factor, 0), pack8(x, factor, 4));
    \\    if (lane == 0) packed.scales[tile] = max_value * (1.0f / 127.0f);
    \\}
    \\
    \\template<unsigned Index>
    \\__device__ float signed_byte(uint32_t x) {
    \\    const unsigned shifted = (x >> (Index * 8)) & 255u;
    \\    return static_cast<float>(int(shifted ^ 128u) - 128);
    \\}
    \\
    \\template<unsigned Lanes, unsigned Width, typename Input>
    \\__device__ void dense_interleaved_int8(__nv_bfloat16* out, Input input, Int8Weights w, unsigned n) {
    \\    constexpr unsigned vectors = Width / 8;
    \\    const unsigned lane = threadIdx.x % Lanes;
    \\    const unsigned row = blockIdx.x * (blockDim.x / Lanes) + threadIdx.x / Lanes;
    \\    if (row >= n) return;
    \\    const uint4* activation = row_input(input, row);
    \\    const size_t first = interleaved_index(row, lane, vectors, Lanes);
    \\    const auto* scales = w.scales + (size_t)row * (vectors / 32);
    \\    float total0 = 0, total1 = 0;
    \\    for (unsigned tile = 0; tile < vectors / 32; ++tile) {
    \\        const float scale = scales[tile];
    \\        const unsigned base = tile * 32;
    \\        float s0 = 0, s1 = 0, s2 = 0, s3 = 0;
    \\        #pragma unroll
    \\        for (unsigned x = lane; x < 32; x += Lanes) {
    \\            const auto* packet = w.codes + first + (base + x) / Lanes * 32;
    \\            const uint2 q = __ldcs(packet);
    \\            const uint4 a = activation[base + x];
    \\            s0 = __fmaf_rn(__uint_as_float(a.x << 16), signed_byte<0>(q.x), s0);
    \\            s1 = __fmaf_rn(__uint_as_float(a.x & 0xffff0000u), signed_byte<1>(q.x), s1);
    \\            s2 = __fmaf_rn(__uint_as_float(a.y << 16), signed_byte<2>(q.x), s2);
    \\            s3 = __fmaf_rn(__uint_as_float(a.y & 0xffff0000u), signed_byte<3>(q.x), s3);
    \\            s0 = __fmaf_rn(__uint_as_float(a.z << 16), signed_byte<0>(q.y), s0);
    \\            s1 = __fmaf_rn(__uint_as_float(a.z & 0xffff0000u), signed_byte<1>(q.y), s1);
    \\            s2 = __fmaf_rn(__uint_as_float(a.w << 16), signed_byte<2>(q.y), s2);
    \\            s3 = __fmaf_rn(__uint_as_float(a.w & 0xffff0000u), signed_byte<3>(q.y), s3);
    \\        }
    \\        total0 = __fmaf_rn(scale, s0 + s1, total0);
    \\        total1 = __fmaf_rn(scale, s2 + s3, total1);
    \\    }
    \\    float result = total0 + total1;
    \\    #pragma unroll
    \\    for (unsigned step = Lanes / 2; step; step >>= 1)
    \\        result += __shfl_down_sync(__activemask(), result, step, Lanes);
    \\    if (lane == 0) out[row] = __float2bfloat16_rn(result);
    \\}
    \\} // namespace antfly_dense_bf16_matvec
    \\
    \\extern "C" __global__ void antfly_pack_interleaved_int8_matvec_tiles(
    \\    const uint4* raw, const __grid_constant__ Int8Weights packed, unsigned n, unsigned k, unsigned lanes, unsigned* invalid
    \\) {
    \\    pack_int8_tiles(raw, packed, n, k, lanes, invalid);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_int8_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ Int8Weights weights, unsigned n
    \\) {
    \\    dense_interleaved_int8<8, 2304>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_int8_matvec_bf16_3072(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ Int8Weights weights, unsigned n
    \\) {
    \\    dense_interleaved_int8<16, 3072>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_int8_segmented_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const __grid_constant__ InputSegments input, const __grid_constant__ Int8Weights weights, unsigned n
    \\) {
    \\    dense_interleaved_int8<8, 2304>(out, input, weights, n);
    \\}
    \\
    \\// Thirty-two INT8 codes per F16 scale (the GGUF Q8_0 block). The scale is
    \\// the block's absolute maximum over 127 rounded to F16, and each code is
    \\// the weight divided by that rounded scale, rounded to nearest even and
    \\// clamped to [-127, 127]. Packets keep the warp-contiguous order of the
    \\// BF16 matvec with a block in place of an eight-value vector: the first
    \\// and second sixteen codes of every block are separate planes, so each
    \\// 16-byte load of a warp is contiguous, and the scales follow in the same
    \\// packet order. A weight that is the product of its code and scale is what
    \\// every matvec and the BF16 restore read.
    \\namespace antfly_dense_bf16_matvec {
    \\constexpr unsigned q8_block_values = 32;
    \\struct Q8BlockWeights { uint4* first; uint4* second; __half* scales; };
    \\static_assert(sizeof(Q8BlockWeights) == 24, "Q8 block weight ABI");
    \\
    \\__device__ uint32_t pack_q8_word(const float* xs, float scale) {
    \\    uint32_t result = 0;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 4; ++i) {
    \\        const float q = scale == 0.0f ? 0.0f : fminf(127.0f, fmaxf(-127.0f, rintf(__fdiv_rn(xs[i], scale))));
    \\        result |= (static_cast<uint32_t>(static_cast<int>(q)) & 255u) << (i * 8);
    \\    }
    \\    return result;
    \\}
    \\
    \\// One thread per block: read 32 BF16 weights of logical row-major order.
    \\__device__ void pack_q8_blocks(const uint4* raw, Q8BlockWeights packed, unsigned rows, unsigned width, unsigned lanes, unsigned* invalid) {
    \\    const unsigned row_blocks = width / q8_block_values;
    \\    const unsigned block = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (block >= rows * row_blocks) return;
    \\    float x[q8_block_values];
    \\    float max_value = 0.0f;
    \\    bool finite = true;
    \\    #pragma unroll
    \\    for (unsigned v = 0; v < 4; ++v) {
    \\        const uint4 value = raw[(size_t)block * 4 + v];
    \\        const uint32_t words[4] = {value.x, value.y, value.z, value.w};
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) {
    \\            x[v * 8 + i * 2] = __uint_as_float(words[i] << 16);
    \\            x[v * 8 + i * 2 + 1] = __uint_as_float(words[i] & 0xffff0000u);
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < q8_block_values; ++i) {
    \\        finite &= isfinite(x[i]);
    \\        max_value = fmaxf(max_value, fabsf(x[i]));
    \\    }
    \\    const __half scale_half = __float2half_rn(__fdiv_rn(max_value, 127.0f));
    \\    const float scale = __half2float(scale_half);
    \\    if (!finite || !isfinite(scale) || (max_value != 0.0f && scale == 0.0f)) {
    \\        atomicExch(invalid, 1u);
    \\        return;
    \\    }
    \\    const size_t index = interleaved_index(block / row_blocks, block % row_blocks, row_blocks, lanes);
    \\    uint32_t words[8];
    \\    #pragma unroll
    \\    for (unsigned w = 0; w < 8; ++w) words[w] = pack_q8_word(x + w * 4, scale);
    \\    packed.first[index] = make_uint4(words[0], words[1], words[2], words[3]);
    \\    packed.second[index] = make_uint4(words[4], words[5], words[6], words[7]);
    \\    packed.scales[index] = scale_half;
    \\}
    \\
    \\__device__ float q8_code(uint32_t word, unsigned index) {
    \\    return static_cast<float>(static_cast<int8_t>(static_cast<uint8_t>(word >> (index * 8))));
    \\}
    \\
    \\// Sixteen codes against sixteen BF16 activations, in four accumulators.
    \\__device__ void q8_dot16(float* s, uint4 codes, uint4 a, uint4 b) {
    \\    const uint32_t c[4] = {codes.x, codes.y, codes.z, codes.w};
    \\    const uint32_t x[8] = {a.x, a.y, a.z, a.w, b.x, b.y, b.z, b.w};
    \\    #pragma unroll
    \\    for (unsigned w = 0; w < 4; ++w) {
    \\        s[0] = __fmaf_rn(__uint_as_float(x[w * 2] << 16), q8_code(c[w], 0), s[0]);
    \\        s[1] = __fmaf_rn(__uint_as_float(x[w * 2] & 0xffff0000u), q8_code(c[w], 1), s[1]);
    \\        s[2] = __fmaf_rn(__uint_as_float(x[w * 2 + 1] << 16), q8_code(c[w], 2), s[2]);
    \\        s[3] = __fmaf_rn(__uint_as_float(x[w * 2 + 1] & 0xffff0000u), q8_code(c[w], 3), s[3]);
    \\    }
    \\}
    \\
    \\// Each lane owns whole blocks: block sums in four accumulators, scaled once
    \\// into two totals, then the lanes of a row join in a descending reduction.
    \\// Batch rows of input reuse every weight packet in the same order.
    \\template<unsigned Lanes, unsigned Width, unsigned Batch = 1, typename Input>
    \\__device__ void dense_interleaved_q8_blocks(__nv_bfloat16* out, Input input, Q8BlockWeights w, unsigned n) {
    \\    constexpr unsigned row_blocks = Width / q8_block_values;
    \\    constexpr unsigned vectors = Width / 8;
    \\    const unsigned lane = threadIdx.x % Lanes;
    \\    const unsigned row = blockIdx.x * (blockDim.x / Lanes) + threadIdx.x / Lanes;
    \\    if (row >= n) return;
    \\    const uint4* activation = row_input(input, row);
    \\    const size_t first = interleaved_index(row, lane, row_blocks, Lanes);
    \\    float total0[Batch] = {}, total1[Batch] = {};
    \\    #pragma unroll 3
    \\    for (unsigned block = lane; block < row_blocks; block += Lanes) {
    \\        const size_t packet = first + (block - lane) / Lanes * 32;
    \\        const uint4 lo = __ldcs(w.first + packet);
    \\        const uint4 hi = __ldcs(w.second + packet);
    \\        const float scale = __half2float(__ldcs(w.scales + packet));
    \\        #pragma unroll
    \\        for (unsigned item = 0; item < Batch; ++item) {
    \\            const uint4* a = activation + (size_t)item * vectors + block * 4;
    \\            float s[4] = {};
    \\            q8_dot16(s, lo, a[0], a[1]);
    \\            q8_dot16(s, hi, a[2], a[3]);
    \\            total0[item] = __fmaf_rn(scale, s[0] + s[1], total0[item]);
    \\            total1[item] = __fmaf_rn(scale, s[2] + s[3], total1[item]);
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned item = 0; item < Batch; ++item) {
    \\        float result = total0[item] + total1[item];
    \\        #pragma unroll
    \\        for (unsigned step = Lanes / 2; step; step >>= 1)
    \\            result += __shfl_down_sync(__activemask(), result, step, Lanes);
    \\        if (lane == 0) out[(size_t)item * n + row] = __float2bfloat16_rn(result);
    \\    }
    \\}
    \\
    \\// The block planes are shared with BF16 restoration. One group of lanes
    \\// owns an output for all input rows, with a fixed reduction tree even
    \\// when a speculative window shrinks. Activations are signed Q8 with
    \\// one FP32 scale per 32 values.
    \\__device__ __forceinline__ int dot_i8x16(int4 a, int4 b) {
    \\    return __dp4a(a.w, b.w, __dp4a(a.z, b.z, __dp4a(a.y, b.y, __dp4a(a.x, b.x, 0))));
    \\}
    \\
    \\template<unsigned Lanes, unsigned Batch>
    \\__device__ void q8_blocks_dot_rows(Q8BlockWeights w, const int4* x, const float* scales,
    \\                                  float* out, unsigned n, unsigned blocks) {
    \\    const unsigned row = (blockIdx.x * blockDim.x + threadIdx.x) / Lanes;
    \\    if (row >= n) return;
    \\    const unsigned lane = threadIdx.x % Lanes;
    \\    const unsigned first = interleaved_index(row, lane, blocks, Lanes);
    \\    float total[Batch] = {};
    \\    #pragma unroll 2
    \\    for (unsigned b = lane; b < blocks; b += Lanes) {
    \\        const unsigned p = first + (b - lane) / Lanes * 32;
    \\        const int4 lo = __ldcs(reinterpret_cast<const int4*>(w.first) + p);
    \\        const int4 hi = __ldcs(reinterpret_cast<const int4*>(w.second) + p);
    \\        const float scale = __half2float(__ldcs(w.scales + p));
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < Batch; ++j) {
    \\            const unsigned i = j * blocks + b;
    \\            const int dot = dot_i8x16(lo, x[2 * i]) + dot_i8x16(hi, x[2 * i + 1]);
    \\            total[j] = __fmaf_rn(scale * scales[i], float(dot), total[j]);
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned j = 0; j < Batch; ++j) {
    \\        #pragma unroll
    \\        for (unsigned step = Lanes / 2; step; step >>= 1)
    \\            total[j] += __shfl_down_sync(0xffffffff, total[j], step, Lanes);
    \\        if (!lane) out[j * n + row] = total[j];
    \\    }
    \\}
    \\} // namespace antfly_dense_bf16_matvec
    \\
    \\extern "C" __global__ void antfly_interleaved_q8_blocks_dp4a_rows_f32(
    \\    const __grid_constant__ Q8BlockWeights w, const int4* x, const float* scales,
    \\    float* out, unsigned n, unsigned blocks, unsigned rows
    \\) {
    \\    #define DOT_ROWS(B) case B: \
    \\        if (blocks == 8) return q8_blocks_dot_rows<8, B>(w, x, scales, out, n, blocks); \
    \\        if (blocks == 256) return q8_blocks_dot_rows<32, B>(w, x, scales, out, n, 256); \
    \\        return q8_blocks_dot_rows<32, B>(w, x, scales, out, n, blocks);
    \\    switch (rows) { DOT_ROWS(1) DOT_ROWS(2) DOT_ROWS(3) DOT_ROWS(4) }
    \\    #undef DOT_ROWS
    \\}
    \\
    \\extern "C" __global__ void antfly_pack_interleaved_q8_block_matvec_tiles(
    \\    const uint4* raw, const __grid_constant__ Q8BlockWeights packed, unsigned n, unsigned k, unsigned lanes, unsigned* invalid
    \\) {
    \\    pack_q8_blocks(raw, packed, n, k, lanes, invalid);
    \\}
    \\
    \\// Rows [first_row, first_row + rows) as row-major BF16 products of code and
    \\// scale, the operand the prefill GEMM reads in place of the checkpoint bits.
    \\extern "C" __global__ void antfly_restore_q8_block_tiles_bf16(
    \\    const __grid_constant__ Q8BlockWeights packed, uint4* raw, unsigned first_row, unsigned rows, unsigned k, unsigned lanes
    \\) {
    \\    const unsigned row_blocks = k / q8_block_values;
    \\    const unsigned block = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (block >= rows * row_blocks) return;
    \\    const unsigned row = first_row + block / row_blocks;
    \\    const size_t index = interleaved_index(row, block % row_blocks, row_blocks, lanes);
    \\    const uint4 lo = packed.first[index];
    \\    const uint4 hi = packed.second[index];
    \\    const float scale = __half2float(packed.scales[index]);
    \\    const uint32_t c[8] = {lo.x, lo.y, lo.z, lo.w, hi.x, hi.y, hi.z, hi.w};
    \\    #pragma unroll
    \\    for (unsigned v = 0; v < 4; ++v) {
    \\        uint32_t words[4];
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) {
    \\            const uint32_t code = c[v * 2 + i / 2];
    \\            const unsigned low = (i % 2) * 2;
    \\            const __nv_bfloat16 a = __float2bfloat16_rn(q8_code(code, low) * scale);
    \\            const __nv_bfloat16 b = __float2bfloat16_rn(q8_code(code, low + 1) * scale);
    \\            words[i] = static_cast<uint32_t>(__bfloat16_as_ushort(a)) | (static_cast<uint32_t>(__bfloat16_as_ushort(b)) << 16);
    \\        }
    \\        raw[(size_t)block * 4 + v] = make_uint4(words[0], words[1], words[2], words[3]);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_q8_block_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ Q8BlockWeights weights, unsigned n
    \\) {
    \\    dense_interleaved_q8_blocks<8, 2304>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_q8_block_matvec_bf16_3072(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ Q8BlockWeights weights, unsigned n
    \\) {
    \\    dense_interleaved_q8_blocks<16, 3072>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_q8_block_segmented_matvec_bf16_2304(
    \\    __nv_bfloat16* out, const __grid_constant__ InputSegments input, const __grid_constant__ Q8BlockWeights weights, unsigned n
    \\) {
    \\    dense_interleaved_q8_blocks<8, 2304>(out, input, weights, n);
    \\}
    \\
    \\extern "C" __global__ void antfly_dense_interleaved_q8_block_matvec_batch_bf16_3072(
    \\    __nv_bfloat16* out, const uint4* input, const __grid_constant__ Q8BlockWeights weights, unsigned n, unsigned batch
    \\) {
    \\    switch (batch) {
    \\        case 2: dense_interleaved_q8_blocks<16, 3072, 2>(out, input, weights, n); break;
    \\        case 3: dense_interleaved_q8_blocks<16, 3072, 3>(out, input, weights, n); break;
    \\        case 4: dense_interleaved_q8_blocks<16, 3072, 4>(out, input, weights, n); break;
    \\    }
    \\}
    \\
    \\namespace antfly_dense_bf16_matvec {
    \\constexpr unsigned shortlist_width = 2304;
    \\constexpr unsigned shortlist_vectors = shortlist_width / 16;
    \\constexpr unsigned selection_warps = 8;
    \\constexpr unsigned quantize_warps = 4;
    \\
    \\struct QuantizationBounds {
    \\    float scale;
    \\    float norm;
    \\    float quantized_norm;
    \\    float error_norm;
    \\};
    \\static_assert(sizeof(QuantizationBounds) == 16, "quantization bounds ABI");
    \\
    \\struct ShortlistWeights {
    \\    uint2* low;
    \\    QuantizationBounds* bounds;
    \\};
    \\static_assert(sizeof(ShortlistWeights) == 16, "shortlist weights ABI");
    \\
    \\__device__ float warp_sum_upper(float value) {
    \\    #pragma unroll
    \\    for (unsigned offset = 16; offset != 0; offset /= 2)
    \\        value = __fadd_ru(value, __shfl_down_sync(0xffffffffu, value, offset));
    \\    return value;
    \\}
    \\
    \\// A zero scale selects a full BF16 scan. In the supported exponent range
    \\// all nonzero BF16 products and their accumulation lattice are normal FP32.
    \\// Upper rounding also encloses the Euclidean norms used by the filter.
    \\template<bool PackedFour>
    \\__device__ void quantize_shortlist_row(const __nv_bfloat16* input, uint2* low, uint4* bytes, QuantizationBounds* result) {
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned lane = tid % 32;
    \\    const unsigned warp = tid / 32;
    \\    float maximum = 0.0f;
    \\    bool invalid = false;
    \\    for (unsigned i = tid; i < shortlist_width; i += quantize_warps * 32) {
    \\        const float magnitude = fabsf(__bfloat162float(input[i]));
    \\        invalid |= !isfinite(magnitude) || magnitude > 0x1p16f || (magnitude != 0.0f && magnitude < 0x1p-56f);
    \\        maximum = fmaxf(maximum, magnitude);
    \\    }
    \\    if (__syncthreads_or(invalid)) {
    \\        if (tid == 0) *result = {};
    \\        return;
    \\    }
    \\
    \\    __shared__ float partials[3][quantize_warps], scale;
    \\    #pragma unroll
    \\    for (unsigned offset = 16; offset != 0; offset /= 2)
    \\        maximum = fmaxf(maximum, __shfl_down_sync(0xffffffffu, maximum, offset));
    \\    if (lane == 0) partials[0][warp] = maximum;
    \\    __syncthreads();
    \\    constexpr int levels = PackedFour ? 7 : 127;
    \\    if (tid == 0) {
    \\        #pragma unroll
    \\        for (unsigned i = 1; i < quantize_warps; ++i) maximum = fmaxf(maximum, partials[0][i]);
    \\        if constexpr (PackedFour) {
    \\            // A narrower symmetric interval improves typical precision. The
    \\            // bounds below still account for the full residual of clipped values.
    \\            scale = maximum == 0.0f ? 1.0f : maximum * (0.75f / levels);
    \\        } else {
    \\            int exponent = 0;
    \\            if (maximum != 0.0f) frexpf(maximum / levels, &exponent);
    \\            scale = ldexpf(1.0f, exponent);
    \\        }
    \\    }
    \\    __syncthreads();
    \\
    \\    float squared = 0.0f, quantized = 0.0f, error = 0.0f;
    \\    for (unsigned i = tid; i < shortlist_vectors; i += quantize_warps * 32) {
    \\        uint32_t mantissa[2] = {};
    \\        uint32_t packets[4] = {};
    \\        #pragma unroll
    \\        for (unsigned packet = 0; packet < 4; ++packet) {
    \\            #pragma unroll
    \\            for (unsigned c = 0; c < 4; ++c) {
    \\                const float x = __bfloat162float(input[i * 16 + packet * 4 + c]);
    \\                const int q = max(-levels, min(levels, __float2int_rn(x / scale)));
    \\                const float lower = __fmul_rd((float)q, scale);
    \\                const float upper = __fmul_ru((float)q, scale);
    \\                const float magnitude = fmaxf(fabsf(lower), fabsf(upper));
    \\                const float diff = fmaxf(__fsub_ru(x, lower), __fsub_ru(upper, x));
    \\                squared = __fmaf_ru(x, x, squared);
    \\                quantized = __fmaf_ru(magnitude, magnitude, quantized);
    \\                error = __fmaf_ru(diff, diff, error);
    \\                if constexpr (PackedFour) {
    \\                    mantissa[packet / 2] |= (q & 15u) << (c * 8 + packet % 2 * 4);
    \\                } else {
    \\                    packets[packet] |= (q & 255u) << (c * 8);
    \\                }
    \\            }
    \\        }
    \\        if constexpr (PackedFour) {
    \\            low[i] = make_uint2(mantissa[0], mantissa[1]);
    \\        } else {
    \\            bytes[i] = make_uint4(packets[0], packets[1], packets[2], packets[3]);
    \\        }
    \\    }
    \\    squared = warp_sum_upper(squared);
    \\    quantized = warp_sum_upper(quantized);
    \\    error = warp_sum_upper(error);
    \\    if (lane == 0) {
    \\        partials[0][warp] = squared;
    \\        partials[1][warp] = quantized;
    \\        partials[2][warp] = error;
    \\    }
    \\    __syncthreads();
    \\    if (tid == 0) {
    \\        #pragma unroll
    \\        for (unsigned i = 1; i < quantize_warps; ++i) {
    \\            squared = __fadd_ru(squared, partials[0][i]);
    \\            quantized = __fadd_ru(quantized, partials[1][i]);
    \\            error = __fadd_ru(error, partials[2][i]);
    \\        }
    \\        *result = {scale, __fsqrt_ru(squared), __fsqrt_ru(quantized), __fsqrt_ru(error)};
    \\    }
    \\}
    \\
    \\__device__ uint32_t unpack_four(uint32_t packed) {
    \\    // Sign-extend the low nibble in each byte for the signed DP4A dot.
    \\    return (packed & 0x0f0f0f0fu) | ((packed & 0x08080808u) * 30u);
    \\}
    \\
    \\// Finite F32 values sort by the high word. Normalize signed zero so ties
    \\// always favor the lower original row, including ties after soft-capping.
    \\using ScoreKey = unsigned long long;
    \\constexpr ScoreKey invalid_score = ~ScoreKey(0);
    \\
    \\__device__ ScoreKey score_key(float score, unsigned row) {
    \\    if (!isfinite(score)) return invalid_score;
    \\    const unsigned bits = score == 0.0f ? 0u : __float_as_uint(score);
    \\    const unsigned ordered = bits >> 31 ? ~bits : bits ^ 0x80000000u;
    \\    return (ScoreKey(ordered) << 32) | ~row;
    \\}
    \\
    \\__device__ ScoreKey warp_best(ScoreKey key) {
    \\    #pragma unroll
    \\    for (unsigned offset = 16; offset != 0; offset /= 2)
    \\        key = max(key, __shfl_down_sync(0xffffffffu, key, offset));
    \\    return key;
    \\}
    \\
    \\__device__ ScoreKey best_partial(const ScoreKey* candidates, unsigned count) {
    \\    ScoreKey best = 0;
    \\    for (unsigned i = threadIdx.x; i < count; i += blockDim.x) best = max(best, candidates[i]);
    \\    best = warp_best(best);
    \\    __shared__ ScoreKey warps[selection_warps];
    \\    const unsigned lane = threadIdx.x % 32;
    \\    if (lane == 0) warps[threadIdx.x / 32] = best;
    \\    __syncthreads();
    \\    return warp_best(lane < selection_warps ? warps[lane] : 0);
    \\}
    \\
    \\__device__ bool row_in_warp(unsigned n, unsigned& row) {
    \\    row = blockIdx.x * selection_warps + threadIdx.x / 32;
    \\    return row < n;
    \\}
    \\
    \\__device__ void publish_warp_candidates(ScoreKey* output, ScoreKey key) {
    \\    __shared__ ScoreKey warps[selection_warps];
    \\    if (threadIdx.x % 32 == 0) warps[threadIdx.x / 32] = key;
    \\    __syncthreads();
    \\    if (threadIdx.x == 0) {
    \\        #pragma unroll
    \\        for (unsigned i = 1; i < selection_warps; ++i) key = max(key, warps[i]);
    \\        output[blockIdx.x] = key;
    \\    }
    \\}
    \\
    \\__device__ float cap_score(float score, float cap) {
    \\    float result;
    \\    asm("tanh.approx.f32 %0, %1;" : "=f"(result) : "f"(score / cap));
    \\    return result * cap;
    \\}
    \\} // namespace antfly_dense_bf16_matvec
    \\
    \\extern "C" __global__ void antfly_pack_q4_projection_bounds_2304(
    \\    const __nv_bfloat16* raw, const __grid_constant__ ShortlistWeights weights, unsigned* invalid
    \\) {
    \\    const size_t row = blockIdx.x;
    \\    quantize_shortlist_row<true>(raw + row * shortlist_width, weights.low + row * shortlist_vectors,
    \\                                nullptr, weights.bounds + row);
    \\    if (threadIdx.x == 0 && weights.bounds[row].scale == 0.0f) atomicExch(invalid, 1u);
    \\}
    \\
    \\extern "C" __global__ void antfly_quantize_q8_projection_bounds_2304(
    \\    const __nv_bfloat16* input, uint4* bytes, QuantizationBounds* bounds
    \\) {
    \\    quantize_shortlist_row<false>(input, nullptr, bytes, bounds);
    \\}
    \\
    \\extern "C" __global__ void antfly_q4_q8_projection_upper_bounds_2304(
    \\    float* upper, ScoreKey* partial, const uint4* input, const QuantizationBounds* input_bounds,
    \\    const __grid_constant__ ShortlistWeights weights, unsigned n
    \\) {
    \\    const QuantizationBounds x = *input_bounds;
    \\    if (x.scale == 0.0f) {
    \\        if (threadIdx.x == 0) partial[blockIdx.x] = 0;
    \\        return;
    \\    }
    \\    unsigned row;
    \\    const unsigned lane = threadIdx.x % 32;
    \\    ScoreKey best = 0;
    \\    if (row_in_warp(n, row)) {
    \\        const auto* low = weights.low + (size_t)row * shortlist_vectors;
    \\        int acc0 = 0, acc1 = 0, acc2 = 0, acc3 = 0;
    \\        #pragma unroll 2
    \\        for (unsigned i = lane; i < shortlist_vectors; i += 32) {
    \\            const uint4 a = input[i];
    \\            const uint2 lo = low[i];
    \\            acc0 = __dp4a((int)a.x, (int)unpack_four(lo.x), acc0);
    \\            acc1 = __dp4a((int)a.y, (int)unpack_four(lo.x >> 4), acc1);
    \\            acc2 = __dp4a((int)a.z, (int)unpack_four(lo.y), acc2);
    \\            acc3 = __dp4a((int)a.w, (int)unpack_four(lo.y >> 4), acc3);
    \\        }
    \\        int sum = (acc0 + acc1) + (acc2 + acc3);
    \\        #pragma unroll
    \\        for (unsigned offset = 16; offset != 0; offset /= 2)
    \\            sum += __shfl_down_sync(0xffffffffu, sum, offset);
    \\        if (lane == 0) {
    \\            const QuantizationBounds w = weights.bounds[row];
    \\            // The integer dot fits in 24 bits. The input scale is a power of
    \\            // two, so only the final multiplication can round the bound seed.
    \\            const float score = (float)sum * (w.scale * x.scale);
    \\            const float approximation = __fadd_ru(__fmul_ru(x.norm, w.error_norm), __fmul_ru(x.error_norm, w.quantized_norm));
    \\            const float rounding = __fadd_ru(__fmul_ru(0.00015f, __fmul_ru(x.norm, w.norm)), __fmul_ru(0x1p-22f, fabsf(score)));
    \\            upper[row] = __fadd_ru(score, __fadd_ru(approximation, rounding));
    \\            best = score_key(score, row);
    \\        }
    \\    }
    \\    publish_warp_candidates(partial, best);
    \\}
    \\
    \\extern "C" __global__ void antfly_bf16_projection_seed_score_2304(
    \\    float* cutoff, const ScoreKey* partial, unsigned blocks, const uint4* input,
    \\    const __grid_constant__ PackedWeights weights, float cap
    \\) {
    \\    const ScoreKey best = best_partial(partial, blocks);
    \\    if (threadIdx.x >= 32) return;
    \\    const ScoreKey candidate = __shfl_sync(0xffffffffu, best, 0);
    \\    const bool valid = candidate != 0 && candidate != invalid_score;
    \\    const float exact = valid ? dense_dot<32, shortlist_width>(input, weights, ~(unsigned)candidate) : -INFINITY;
    \\    if (threadIdx.x == 0) *cutoff = valid ? cap_score(exact, cap) : -INFINITY;
    \\}
    \\
    \\extern "C" __global__ void antfly_bf16_projection_refine_candidates_2304(
    \\    ScoreKey* partial, const uint4* input, const __grid_constant__ PackedWeights weights,
    \\    const float* upper, const float* cutoff, unsigned n, float cap
    \\) {
    \\    constexpr unsigned tile_rows = selection_warps * 32;
    \\    const unsigned first = blockIdx.x * tile_rows;
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned lane = tid % 32;
    \\    const unsigned warp = tid / 32;
    \\    const float seed = *cutoff;
    \\    const bool have_seed = isfinite(seed);
    \\    unsigned count = min(tile_rows, n - first);
    \\    __shared__ unsigned candidate_count;
    \\    __shared__ unsigned candidate_rows[tile_rows];
    \\    if (have_seed) {
    \\        if (tid == 0) candidate_count = 0;
    \\        __syncthreads();
    \\        // PTX bounds tanh.approx.f32 relative error by 2^-11. Two
    \\        // evaluations plus the FP32 products fit inside this margin.
    \\        // Keep equality for the lower-index tie rule.
    \\        const bool keep = tid < count && __fadd_ru(cap_score(upper[first + tid], cap), __fmul_ru(cap, 0x1p-9f)) >= seed;
    \\        const unsigned mask = __ballot_sync(0xffffffffu, keep);
    \\        if (mask != 0) {
    \\            const unsigned next = lane == 0 ? atomicAdd(&candidate_count, __popc(mask)) : 0;
    \\            const unsigned base = __shfl_sync(0xffffffffu, next, 0);
    \\            if (keep) candidate_rows[base + __popc(mask & ((1u << lane) - 1))] = first + tid;
    \\        }
    \\        __syncthreads();
    \\        count = candidate_count;
    \\    }
    \\    ScoreKey key = 0;
    \\    for (unsigned i = warp; i < count; i += selection_warps) {
    \\        const unsigned row = have_seed ? candidate_rows[i] : first + i;
    \\        const float exact = dense_dot<32, shortlist_width>(input, weights, row);
    \\        if (lane == 0) key = max(key, score_key(cap_score(exact, cap), row));
    \\    }
    \\    publish_warp_candidates(partial, key);
    \\}
    \\
    \\extern "C" __global__ void antfly_projection_greedy_index(
    \\    unsigned* output, const ScoreKey* partial, unsigned blocks
    \\) {
    \\    const ScoreKey best = best_partial(partial, blocks);
    \\    if (threadIdx.x == 0) *output = best != 0 && best != invalid_score ? ~(unsigned)best : UINT32_MAX;
    \\}
    \\
;
