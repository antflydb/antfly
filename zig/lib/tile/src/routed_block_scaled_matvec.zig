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

//! Routed block-scaled expert projections for CUDA on the block-scaled MMA ISA
//! (`routed_block_scaled_matvec`, compiled for `compute_120f`): NVFP4
//! (E2M1 values, E4M3 scales per 16) and MXFP8 (E4M3 values, E8M0 scales per
//! 32) expert weights against block-scaled or BF16 activations on m16n8k64 /
//! m16n8k32 / m16n8k16 tensor-core tiles, with single, 8-, 32- and 64-route
//! groupings, streamed, pipelined, banded and compact SwiGLU schedules, the
//! activation quantizers (per row, per token across routes, calibrated, and
//! fixed 1,152/2,304-wide forms), the weighted SwiGLU, the m16n8 weight
//! packer and the route grouping histogram/scatter entries.
//!
//! Tile codegen writes this source to
//! `pkg/inference/src/ops/cuda/prototypes/routed_block_scaled_matvec.cu`;
//! `scripts/regen_cuda_standalone.py` builds `routed_block_scaled_matvec.ptx`
//! (CUDA 13.0).

pub const cuda_source =
    \\#include <cuda_bf16.h>
    \\#include <stdint.h>
    \\#include <type_traits>
    \\#include "../kernels/quantize_bf16_nvfp4.cuh"
    \\#include "../kernels/quantize_bf16_mxfp8.cuh"
    \\#include "../kernels/routed_swiglu.cuh"
    \\
    \\namespace antfly_routed_block_scaled_matvec {
    \\constexpr unsigned warp_size = 32;
    \\constexpr unsigned output_tile = 16;
    \\constexpr unsigned k_partitions = 4;
    \\constexpr unsigned routes_per_group = 8;
    \\constexpr unsigned routes_per_wide_group = 32;
    \\constexpr unsigned routes_per_large_group = 64;
    \\
    \\template<unsigned Routes>
    \\struct ExpertRouteGroup {
    \\    uint32_t expert;
    \\    uint32_t rows[Routes];
    \\};
    \\using RouteGroup = ExpertRouteGroup<routes_per_group>;
    \\using WideRouteGroup = ExpertRouteGroup<routes_per_wide_group>;
    \\using LargeRouteGroup = ExpertRouteGroup<routes_per_large_group>;
    \\static_assert(sizeof(RouteGroup) == 36, "routed projection group ABI");
    \\static_assert(sizeof(WideRouteGroup) == 132, "wide routed projection group ABI");
    \\static_assert(sizeof(LargeRouteGroup) == 260, "large routed projection group ABI");
    \\
    \\// Each quad reads 32 adjacent packed bytes from two output rows. A is the
    \\// expert matrix and B repeats the routed activation in the eight columns.
    \\// Each split-K warp publishes just column zero of its 16x8 accumulator.
    \\__device__ void block_dot_nvfp4(
    \\    float (&sum)[4], uint4 weight,
    \\    const uint32_t* input, unsigned quad_lane, uint32_t weight_scale, uint32_t input_scale
    \\) {
    \\    asm("mma.sync.aligned.m16n8k64.row.col.kind::mxf4nvf4.block_scale.scale_vec::4X.f32.e2m1.e2m1.f32.ue4m3 "
    \\        "{%0, %1, %2, %3}, {%4, %5, %6, %7}, {%8, %9}, {%0, %1, %2, %3}, %10, {0, 0}, %11, {0, 0};"
    \\        : "+f"(sum[0]), "+f"(sum[1]), "+f"(sum[2]), "+f"(sum[3])
    \\        : "r"(weight.x), "r"(weight.y), "r"(weight.z), "r"(weight.w),
    \\          "r"(input[quad_lane]), "r"(input[quad_lane + 4]), "r"(weight_scale), "r"(input_scale));
    \\}
    \\
    \\__device__ void block_dot_mxfp8(
    \\    float (&sum)[4], uint4 weight,
    \\    const uint32_t* input, unsigned quad_lane, uint32_t weight_scale, uint32_t input_scale
    \\) {
    \\    asm("mma.sync.aligned.m16n8k32.row.col.kind::mxf8f6f4.block_scale.scale_vec::1X.f32.e4m3.e4m3.f32.ue8m0 "
    \\        "{%0, %1, %2, %3}, {%4, %5, %6, %7}, {%8, %9}, {%0, %1, %2, %3}, %10, {0, 0}, %11, {0, 0};"
    \\        : "+f"(sum[0]), "+f"(sum[1]), "+f"(sum[2]), "+f"(sum[3])
    \\        : "r"(weight.x), "r"(weight.y), "r"(weight.z), "r"(weight.w),
    \\          "r"(input[quad_lane]), "r"(input[quad_lane + 4]), "r"(weight_scale), "r"(input_scale));
    \\}
    \\
    \\template<bool FP4, bool SharedInput = false>
    \\__device__ void project(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint8_t* act_scales,
    \\    const uint8_t* weights, const uint8_t* weight_scales, const uint32_t* ids,
    \\    const float* row_outer, uint32_t k, uint32_t n, uint32_t expert_count,
    \\    uint32_t repeat = 1, float global = 1.f
    \\) {
    \\    constexpr unsigned step = FP4 ? 64 : 32;
    \\    constexpr unsigned scales_per_step = FP4 ? 4 : 1;
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned warp = tid / warp_size;
    \\    const unsigned quad_lane = tid % 4;
    \\    const unsigned quad = tid / 4 % 8;
    \\    const unsigned column = blockIdx.x * output_tile;
    \\    const unsigned row = blockIdx.y;
    \\    const unsigned expert = ids[row];
    \\    if (expert >= expert_count) {
    \\        if (tid < output_tile) output[(size_t)row * n + column + tid] = __float2bfloat16_rn(0);
    \\        return;
    \\    }
    \\    const unsigned tiles = k / step;
    \\    const unsigned packed_bytes = tiles * 32;
    \\    const unsigned scale_bytes = tiles * scales_per_step;
    \\    const size_t input_row = SharedInput ? row / repeat : row;
    \\    const auto* a = reinterpret_cast<const uint32_t*>(act + input_row * packed_bytes);
    \\    const uint8_t* as = act_scales + input_row * scale_bytes;
    \\    const size_t tile_base = ((size_t)expert * (n / output_tile) + blockIdx.x) * tiles;
    \\    const auto* packed_tiles = reinterpret_cast<const uint4*>(weights) + tile_base * warp_size;
    \\    const auto* scale_tiles = weight_scales + tile_base * output_tile * scales_per_step;
    \\    float sum[4] = {};
    \\    for (unsigned t = warp; t < tiles; t += k_partitions) {
    \\        const unsigned packed_offset = 8 * t;
    \\        const uint4 packed = packed_tiles[(size_t)t * warp_size + tid % warp_size];
    \\        const unsigned scale_row = quad + (quad_lane == 1 ? 8 : 0);
    \\        const uint8_t* scale_fragment = scale_tiles + ((size_t)t * output_tile + scale_row) * scales_per_step;
    \\        if (FP4) {
    \\            const uint32_t sa = *reinterpret_cast<const uint32_t*>(as + 4 * t);
    \\            const uint32_t sw = quad_lane < 2 ? *reinterpret_cast<const uint32_t*>(scale_fragment) : 0;
    \\            block_dot_nvfp4(sum, packed, a + packed_offset, quad_lane, sw, sa);
    \\        } else {
    \\            const uint32_t sa = as[t];
    \\            const uint32_t sw = quad_lane < 2 ? *scale_fragment : 0;
    \\            block_dot_mxfp8(sum, packed, a + packed_offset, quad_lane, sw, sa);
    \\        }
    \\    }
    \\    __shared__ float partial[k_partitions][output_tile];
    \\    if (quad_lane == 0) {
    \\        partial[warp][quad] = sum[0];
    \\        partial[warp][quad + 8] = sum[2];
    \\    }
    \\    __syncthreads();
    \\    if (tid < output_tile) {
    \\        float value = (partial[0][tid] + partial[1][tid]) + (partial[2][tid] + partial[3][tid]);
    \\        if (FP4) value *= SharedInput ? global * row_outer[expert] : row_outer[row];
    \\        output[(size_t)row * n + column + tid] = __float2bfloat16_rn(value);
    \\    }
    \\}
    \\
    \\template<bool FP4, unsigned Routes, unsigned OutputTiles = 1, bool SwiGlu = false>
    \\__device__ void project_quantized_group(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint8_t* act_scales,
    \\    const uint8_t* weights, const uint8_t* weight_scales, const ExpertRouteGroup<Routes>* groups,
    \\    const float* row_outer, uint32_t k, uint32_t n, uint32_t expert_count, const uint32_t* group_count,
    \\    const float* route_weights = nullptr, float gate_cap = 0.0f, float up_cap = 0.0f
    \\) {
    \\    constexpr unsigned step = FP4 ? 64 : 32;
    \\    constexpr unsigned scale_bytes = FP4 ? 4 : 1;
    \\    constexpr unsigned matrices = Routes / routes_per_group;
    \\    constexpr unsigned output_columns = OutputTiles * output_tile;
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned warp = tid / warp_size;
    \\    const unsigned quad = tid % warp_size / 4;
    \\    const unsigned quad_lane = tid % 4;
    \\    constexpr unsigned band = SwiGlu ? 16 : 1;
    \\    const unsigned linear = (blockIdx.y % band) * gridDim.x + blockIdx.x;
    \\    const unsigned work = blockIdx.y / band * band + linear % band;
    \\    const unsigned column_tile = linear / band;
    \\    if (work >= *group_count) return;
    \\    const auto& group = groups[work];
    \\    const unsigned expert = group.expert;
    \\    const unsigned column = column_tile * output_columns;
    \\    __shared__ float partial[k_partitions][Routes][output_columns];
    \\    if (expert < expert_count) {
    \\        const unsigned tiles = k / step;
    \\        const size_t tile_base = ((size_t)expert * (n / output_tile) + column_tile * OutputTiles) * tiles;
    \\        const uint4* values = reinterpret_cast<const uint4*>(weights) + tile_base * warp_size;
    \\        const uint8_t* scales = weight_scales + tile_base * output_tile * scale_bytes;
    \\        const uint32_t* a[matrices];
    \\        const uint8_t* as[matrices];
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < matrices; ++i) {
    \\            unsigned row = group.rows[i * routes_per_group + quad];
    \\            if (row == UINT32_MAX) row = group.rows[0];
    \\            if constexpr (SwiGlu) row /= 8;
    \\            a[i] = reinterpret_cast<const uint32_t*>(act + size_t(row) * tiles * 32);
    \\            as[i] = act_scales + size_t(row) * tiles * scale_bytes;
    \\        }
    \\        float sum[OutputTiles][matrices][4] = {};
    \\        for (unsigned t = warp; t < tiles; t += k_partitions) {
    \\            const unsigned scale_row = quad + (quad_lane == 1 ? 8 : 0);
    \\            uint4 packed[OutputTiles];
    \\            uint32_t sw[OutputTiles];
    \\            #pragma unroll
    \\            for (unsigned tile = 0; tile < OutputTiles; ++tile) {
    \\                const size_t index = size_t(tile) * tiles + t;
    \\                packed[tile] = values[index * warp_size + tid % warp_size];
    \\                const uint8_t* scale_fragment = scales + (index * output_tile + scale_row) * scale_bytes;
    \\                if constexpr (FP4) sw[tile] = quad_lane < 2 ? *reinterpret_cast<const uint32_t*>(scale_fragment) : 0;
    \\                else sw[tile] = quad_lane < 2 ? *scale_fragment : 0;
    \\            }
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < matrices; ++i) {
    \\                const uint32_t* input = a[i] + 8 * t;
    \\                const uint32_t sa = FP4 ? *reinterpret_cast<const uint32_t*>(as[i] + 4 * t) : as[i][t];
    \\                #pragma unroll
    \\                for (unsigned tile = 0; tile < OutputTiles; ++tile) {
    \\                    if constexpr (FP4) block_dot_nvfp4(sum[tile][i], packed[tile], input, quad_lane, sw[tile], sa);
    \\                    else block_dot_mxfp8(sum[tile][i], packed[tile], input, quad_lane, sw[tile], sa);
    \\                }
    \\            }
    \\        }
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < matrices; ++i) {
    \\            const unsigned slot = i * routes_per_group + 2 * quad_lane;
    \\            #pragma unroll
    \\            for (unsigned tile = 0; tile < OutputTiles; ++tile) {
    \\                const unsigned feature = tile * output_tile + quad;
    \\                partial[warp][slot][feature] = sum[tile][i][0];
    \\                partial[warp][slot + 1][feature] = sum[tile][i][1];
    \\                partial[warp][slot][feature + 8] = sum[tile][i][2];
    \\                partial[warp][slot + 1][feature + 8] = sum[tile][i][3];
    \\            }
    \\        }
    \\        __syncthreads();
    \\    }
    \\    if constexpr (SwiGlu) {
    \\        constexpr unsigned width = output_columns / 2;
    \\        #pragma unroll
    \\        for (unsigned index = tid; index < Routes * width; index += k_partitions * warp_size) {
    \\            const unsigned slot = index / width;
    \\            const unsigned feature = (index % width) * 2;
    \\            const unsigned row = group.rows[slot];
    \\            if (row == UINT32_MAX) continue;
    \\            float gate = 0.0f, up = 0.0f;
    \\            if (expert < expert_count) {
    \\                gate = (partial[0][slot][feature] + partial[1][slot][feature]) +
    \\                       (partial[2][slot][feature] + partial[3][slot][feature]);
    \\                up = (partial[0][slot][feature + 1] + partial[1][slot][feature + 1]) +
    \\                     (partial[2][slot][feature + 1] + partial[3][slot][feature + 1]);
    \\            }
    \\            output[size_t(row) * (n / 2) + (column + feature) / 2] =
    \\                antfly_routed_swiglu::weighted(__float2bfloat16_rn(gate), __float2bfloat16_rn(up),
    \\                                              route_weights[row], gate_cap, up_cap);
    \\        }
    \\    } else {
    \\        #pragma unroll
    \\        for (unsigned index = tid; index < Routes * output_columns; index += k_partitions * warp_size) {
    \\            const unsigned slot = index / output_columns;
    \\            const unsigned feature = index % output_columns;
    \\            const unsigned row = group.rows[slot];
    \\            if (row == UINT32_MAX) continue;
    \\            float value = 0.0f;
    \\            if (expert < expert_count) {
    \\                value = (partial[0][slot][feature] + partial[1][slot][feature]) +
    \\                        (partial[2][slot][feature] + partial[3][slot][feature]);
    \\                if constexpr (FP4) value *= row_outer[row];
    \\            }
    \\            output[size_t(row) * n + column + feature] = __float2bfloat16_rn(value);
    \\        }
    \\    }
    \\}
    \\
    \\template<bool FP4, bool Grouped>
    \\__device__ uint32_t dequantized_bf16_pair(uint32_t packet, unsigned shift, float block_scale, float outer) {
    \\    const uint32_t code = packet >> shift;
    \\    float2 pair;
    \\    if constexpr (FP4 && Grouped) {
    \\        uint32_t halves;
    \\        asm("{.reg .b8 low, high;\n\t"
    \\            "mov.b16 {low, high}, %1;\n\t"
    \\            "cvt.rn.f16x2.e2m1x2 %0, low;}"
    \\            : "=r"(halves) : "h"((uint16_t)code));
    \\        const __half2_raw raw = {(uint16_t)halves, (uint16_t)(halves >> 16)};
    \\        pair = __half22float2(static_cast<__half2>(raw));
    \\    } else if constexpr (FP4) {
    \\        pair = __half22float2(static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(code & 255u, __NV_E2M1)));
    \\    } else {
    \\        pair = __half22float2(static_cast<__half2>(__nv_cvt_fp8x2_to_halfraw2(code & 65535u, __NV_E4M3)));
    \\    }
    \\    const __nv_bfloat162_raw bf16 = __floats2bfloat162_rn((pair.x * block_scale) * outer, (pair.y * block_scale) * outer);
    \\    return (uint32_t)bf16.x | ((uint32_t)bf16.y << 16);
    \\}
    \\
    \\__device__ uint32_t dequantized_fp4_scaled_half_pair(uint32_t packet, unsigned shift, __half2 block_scale, float outer) {
    \\    const uint32_t code = (packet >> shift) & 255u;
    \\    const __half2 weight = static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(code, __NV_E2M1));
    \\    // E2M1 times finite E4M3 is exact in F16. Apply the outer factor in F32.
    \\    const float2 scaled = __half22float2(__hmul2(weight, block_scale));
    \\    const __nv_bfloat162_raw bf16 = __floats2bfloat162_rn(scaled.x * outer, scaled.y * outer);
    \\    return (uint32_t)bf16.x | ((uint32_t)bf16.y << 16);
    \\}
    \\
    \\__device__ float e8m0_weight_scale(uint32_t exponent) {
    \\    if (exponent == 255u) return __uint_as_float(0x7fc00000u);
    \\    return __uint_as_float(exponent == 0u ? 0x00400000u : exponent << 23);
    \\}
    \\
    \\__device__ void bf16_mma(float (&sum)[4], uint32_t a0, uint32_t a1, uint32_t a2, uint32_t a3, uint32_t b0, uint32_t b1) {
    \\    asm("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
    \\        "{%0, %1, %2, %3}, {%4, %5, %6, %7}, {%8, %9}, {%0, %1, %2, %3};"
    \\        : "+f"(sum[0]), "+f"(sum[1]), "+f"(sum[2]), "+f"(sum[3])
    \\        : "r"(a0), "r"(a1), "r"(a2), "r"(a3), "r"(b0), "r"(b1));
    \\}
    \\
    \\template<bool FP4, unsigned Routes = 0, bool SwiGlu = false, bool Stream = false>
    \\__device__ void project_bf16(
    \\    __nv_bfloat16* output, const uint32_t* act,
    \\    const uint4* weights, const uint8_t* weight_scales, const uint32_t* ids,
    \\    const float* weight_amax, const float* denominator,
    \\    uint32_t k, uint32_t n, uint32_t expert_count, uint32_t repeat,
    \\    const ExpertRouteGroup<Routes == 0 ? routes_per_group : Routes>* groups = nullptr,
    \\    const uint32_t* group_count = nullptr,
    \\    const float* route_weights = nullptr, float gate_cap = 0, float up_cap = 0
    \\) {
    \\    constexpr bool grouped = Routes != 0;
    \\    static_assert(!SwiGlu || !grouped, "fused activation requires one route per block");
    \\    static_assert(!Stream || !grouped, "streaming weights are for the single-route schedule");
    \\    constexpr unsigned route_matrices = grouped ? Routes / routes_per_group : 1;
    \\    constexpr unsigned step = FP4 ? 64 : 32;
    \\    constexpr unsigned scale_bytes = FP4 ? 4 : 1;
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned lane = tid % warp_size;
    \\    const unsigned warp = tid / warp_size;
    \\    const unsigned quad_lane = lane % 4;
    \\    const unsigned quad = lane / 4;
    \\    const unsigned column = blockIdx.x * output_tile;
    \\    const unsigned work = blockIdx.y;
    \\    unsigned expert;
    \\    if constexpr (grouped) {
    \\        if (work >= *group_count) return;
    \\        expert = groups[work].expert;
    \\    } else {
    \\        expert = ids[work];
    \\    }
    \\    if (expert >= expert_count) {
    \\        if constexpr (grouped) {
    \\            #pragma unroll
    \\            for (unsigned index = tid; index < Routes * output_tile; index += warp_size * k_partitions) {
    \\                const unsigned dest = groups[work].rows[index / output_tile];
    \\                if (dest != UINT32_MAX)
    \\                    output[(size_t)dest * n + column + index % output_tile] = __float2bfloat16_rn(0);
    \\            }
    \\        } else if constexpr (SwiGlu) {
    \\            if (tid < output_tile / 2) {
    \\                const auto zero = __float2bfloat16_rn(0);
    \\                output[((size_t)work * n + column) / 2 + tid] =
    \\                    antfly_routed_swiglu::weighted(zero, zero, route_weights[work], gate_cap, up_cap);
    \\            }
    \\        } else if (tid < output_tile) output[(size_t)work * n + column + tid] = __float2bfloat16_rn(0);
    \\        return;
    \\    }
    \\    const unsigned tiles = k / step;
    \\    const uint32_t* a[route_matrices];
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < route_matrices; ++i) {
    \\        unsigned input_row = work;
    \\        if constexpr (grouped) {
    \\            input_row = groups[work].rows[i * routes_per_group + quad];
    \\            if (input_row == UINT32_MAX) input_row = groups[work].rows[0];
    \\        }
    \\        a[i] = act + (size_t)(input_row / repeat) * (k / 2);
    \\    }
    \\    const size_t tile_base = ((size_t)expert * (n / output_tile) + blockIdx.x) * tiles;
    \\    const uint4* packed_tiles = weights + tile_base * warp_size;
    \\    const uint8_t* scale_tiles = weight_scales + tile_base * output_tile * scale_bytes;
    \\    const float outer = FP4 ? __fdiv_rn(weight_amax[expert], *denominator) : 1.0f;
    \\    float sum[route_matrices][4] = {};
    \\    for (unsigned t = warp; t < tiles; t += k_partitions) {
    \\        const uint4* packet = packed_tiles + (size_t)t * warp_size + lane;
    \\        const uint4 packed = Stream ? __ldcs(packet) : *packet;
    \\        const uint8_t* sw = scale_tiles + ((size_t)t * output_tile + quad) * scale_bytes;
    \\        using ScalePacket = typename std::conditional<FP4, uint32_t, uint8_t>::type;
    \\        const auto* scale0 = reinterpret_cast<const ScalePacket*>(sw);
    \\        const auto* scale1 = reinterpret_cast<const ScalePacket*>(sw + 8 * scale_bytes);
    \\        // Stream the scale packets along with weights for the longer
    \\        // fused gate/up projection.
    \\        const uint32_t sw0 = Stream && SwiGlu ? __ldcs(scale0) : *scale0;
    \\        const uint32_t sw1 = Stream && SwiGlu ? __ldcs(scale1) : *scale1;
    \\        #pragma unroll
    \\        for (unsigned part = 0; part < step / 16; ++part) {
    \\            const unsigned source = (part % 2) * 2;
    \\            const bool first_half = FP4 ? part < 2 : part == 0;
    \\            const uint32_t w0 = first_half ? packed.x : packed.z;
    \\            const uint32_t w1 = first_half ? packed.y : packed.w;
    \\            const float s0 = FP4 ? antfly_nvfp4::e4m3((sw0 >> (8 * part)) & 255u) : e8m0_weight_scale(sw0);
    \\            const float s1 = FP4 ? antfly_nvfp4::e4m3((sw1 >> (8 * part)) & 255u) : e8m0_weight_scale(sw1);
    \\            // The stored fragments serve the block-scaled MMA. Gather each
    \\            // BF16 MMA's two pairs from the appropriate lanes in the same quad.
    \\            uint32_t lo0, lo1, hi0, hi1;
    \\            if (FP4) {
    \\                lo0 = __shfl_sync(0xffffffffu, w0, source, 4);
    \\                lo1 = __shfl_sync(0xffffffffu, w1, source, 4);
    \\                hi0 = __shfl_sync(0xffffffffu, w0, source + 1, 4);
    \\                hi1 = __shfl_sync(0xffffffffu, w1, source + 1, 4);
    \\            } else {
    \\                const unsigned src = quad_lane / 2;
    \\                lo0 = __shfl_sync(0xffffffffu, w0, src, 4);
    \\                lo1 = __shfl_sync(0xffffffffu, w1, src, 4);
    \\                hi0 = __shfl_sync(0xffffffffu, w0, src + 2, 4);
    \\                hi1 = __shfl_sync(0xffffffffu, w1, src + 2, 4);
    \\            }
    \\            const unsigned pair_shift = FP4 ? quad_lane * 8 : (quad_lane % 2) * 16;
    \\            const unsigned b = t * (step / 2) + part * 8 + quad_lane;
    \\            uint32_t w_lo0;
    \\            uint32_t w_lo1;
    \\            uint32_t w_hi0;
    \\            uint32_t w_hi1;
    \\            if constexpr (FP4 && !grouped) {
    \\                // Convert both E4M3 scale codes together, then broadcast each half.
    \\                const uint16_t code0 = (sw0 >> (8 * part)) & 255u;
    \\                const uint16_t code1 = (sw1 >> (8 * part)) & 255u;
    \\                const __half2 decoded = static_cast<__half2>(__nv_cvt_fp8x2_to_halfraw2(code0 | code1 << 8, __NV_E4M3));
    \\                const __half2 h0 = __half2half2(__low2half(decoded));
    \\                const __half2 h1 = __half2half2(__high2half(decoded));
    \\                w_lo0 = dequantized_fp4_scaled_half_pair(lo0, pair_shift, h0, outer);
    \\                w_lo1 = dequantized_fp4_scaled_half_pair(lo1, pair_shift, h1, outer);
    \\                w_hi0 = dequantized_fp4_scaled_half_pair(hi0, pair_shift, h0, outer);
    \\                w_hi1 = dequantized_fp4_scaled_half_pair(hi1, pair_shift, h1, outer);
    \\            } else {
    \\                w_lo0 = dequantized_bf16_pair<FP4, grouped || SwiGlu>(lo0, pair_shift, s0, outer);
    \\                w_lo1 = dequantized_bf16_pair<FP4, grouped || SwiGlu>(lo1, pair_shift, s1, outer);
    \\                w_hi0 = dequantized_bf16_pair<FP4, grouped || SwiGlu>(hi0, pair_shift, s0, outer);
    \\                w_hi1 = dequantized_bf16_pair<FP4, grouped || SwiGlu>(hi1, pair_shift, s1, outer);
    \\            }
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < route_matrices; ++i) {
    \\                bf16_mma(sum[i], w_lo0, w_lo1, w_hi0, w_hi1, a[i][b], a[i][b + 4]);
    \\            }
    \\        }
    \\    }
    \\    if constexpr (grouped) {
    \\        // B's columns now carry different routes for the same expert. Scatter
    \\        // each column back to its original route, with the single-route split-K tree.
    \\        __shared__ float partial[k_partitions][Routes][output_tile];
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < route_matrices; ++i) {
    \\            const unsigned slot = i * routes_per_group + 2 * quad_lane;
    \\            partial[warp][slot][quad] = sum[i][0];
    \\            partial[warp][slot + 1][quad] = sum[i][1];
    \\            partial[warp][slot][quad + 8] = sum[i][2];
    \\            partial[warp][slot + 1][quad + 8] = sum[i][3];
    \\        }
    \\        __syncthreads();
    \\        #pragma unroll
    \\        for (unsigned index = tid; index < Routes * output_tile; index += warp_size * k_partitions) {
    \\            const unsigned slot = index / output_tile;
    \\            const unsigned feature = index % output_tile;
    \\            const unsigned dest = groups[work].rows[slot];
    \\            if (dest != UINT32_MAX) {
    \\                const float value = (partial[0][slot][feature] + partial[1][slot][feature]) +
    \\                                    (partial[2][slot][feature] + partial[3][slot][feature]);
    \\                output[(size_t)dest * n + column + feature] = __float2bfloat16_rn(value);
    \\            }
    \\        }
    \\    } else {
    \\        __shared__ float partial[k_partitions][output_tile];
    \\        if (quad_lane == 0) {
    \\            partial[warp][quad] = sum[0][0];
    \\            partial[warp][quad + 8] = sum[0][2];
    \\        }
    \\        __syncthreads();
    \\        if constexpr (SwiGlu) {
    \\            if (tid < output_tile / 2) {
    \\                // Round both projected values exactly where the separate
    \\                // projection writes them before applying weighted SwiGLU.
    \\                const unsigned gate = 2 * tid;
    \\                const unsigned up = gate + 1;
    \\                const float gate_value = (partial[0][gate] + partial[1][gate]) + (partial[2][gate] + partial[3][gate]);
    \\                const float up_value = (partial[0][up] + partial[1][up]) + (partial[2][up] + partial[3][up]);
    \\                output[((size_t)work * n + column) / 2 + tid] =
    \\                    antfly_routed_swiglu::weighted(__float2bfloat16_rn(gate_value), __float2bfloat16_rn(up_value),
    \\                                                  route_weights[work], gate_cap, up_cap);
    \\            }
    \\        } else if (tid < output_tile) {
    \\            const float value = (partial[0][tid] + partial[1][tid]) + (partial[2][tid] + partial[3][tid]);
    \\            output[(size_t)work * n + column + tid] = __float2bfloat16_rn(value);
    \\        }
    \\    }
    \\}
    \\} // namespace antfly_routed_block_scaled_matvec
    \\
    \\using namespace antfly_routed_block_scaled_matvec;
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_m16n8k64_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as,
    \\    const uint8_t* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t expert_count
    \\) {
    \\    project<true>(out, a, as, w, ws, ids, scale, k, n, expert_count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_m16n8k32_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as,
    \\    const uint8_t* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t expert_count
    \\) {
    \\    project<false>(out, a, as, w, ws, ids, scale, k, n, expert_count);
    \\}
    \\
    \\extern "C" __global__ void antfly_quantize_bf16_rows_e2m1_e4m3_native(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    \\    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    \\    uint32_t width, uint32_t repeat, uint32_t expert_count
    \\) {
    \\    antfly_nvfp4::quantize_nvfp4_rows<true>(values, scales, outer, input, ids, weight_amax,
    \\                                              weight_denominator, width, repeat, expert_count);
    \\}
    \\
    \\// All routes of a source token reuse its encoded values and block scales.
    \\// Only the final outer multiplier depends on the selected expert.
    \\extern "C" __global__ void antfly_quantize_bf16_tokens_e2m1_e4m3_routes(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    \\    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    \\    uint32_t width, uint32_t repeat, uint32_t expert_count
    \\) {
    \\    const unsigned lane = threadIdx.x % warp_size;
    \\    const size_t first_row = size_t(blockIdx.x) * repeat;
    \\    const auto* source = input + size_t(blockIdx.x) * width;
    \\    __shared__ float warp_maxima[8];
    \\    float maximum = 0.0f;
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x)
    \\        maximum = fmaxf(maximum, fabsf(__bfloat162float(source[i])));
    \\    maximum = antfly_row_warp_max(maximum);
    \\    if (lane == 0) warp_maxima[threadIdx.x / warp_size] = maximum;
    \\    __syncthreads();
    \\    maximum = antfly_row_warp_max(lane < blockDim.x / warp_size ? warp_maxima[lane] : 0.0f);
    \\    maximum = __shfl_sync(0xffffffffu, maximum, 0);
    \\
    \\    const unsigned blocks = width / 16;
    \\    for (unsigned group = threadIdx.x; group < blocks; group += blockDim.x) {
    \\        uint8_t packed[8];
    \\        const uint8_t scale = antfly_nvfp4::e2m1_block<true>(packed, source + group * 16, maximum);
    \\        uint64_t encoded = 0;
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 8; ++i) encoded |= uint64_t(packed[i]) << (8 * i);
    \\        for (unsigned route = 0; route < repeat; ++route) {
    \\            const size_t row = first_row + route;
    \\            reinterpret_cast<uint64_t*>(values)[row * blocks + group] = encoded;
    \\            scales[row * blocks + group] = scale;
    \\        }
    \\    }
    \\    for (unsigned route = threadIdx.x; route < repeat; route += blockDim.x) {
    \\        const size_t row = first_row + route;
    \\        const unsigned expert = ids[row];
    \\        outer[row] = expert < expert_count ? (maximum * weight_amax[expert]) *
    \\            __frcp_rn(1536.0f * *weight_denominator) : 0.0f;
    \\    }
    \\}
    \\
    \\namespace antfly_routed_block_scaled_matvec {
    \\
    \\// Four lanes encode a 16-element block. The tree matches the scalar candidate.
    \\constexpr unsigned quant_lanes = 4;
    \\
    \\__device__ float nvfp4_quad_candidate(
    \\    uint32_t& packed, const float (&input)[4], float inverse, float scale, float outer
    \\) {
    \\    uint8_t bytes[2];
    \\    float error = antfly_nvfp4::quantize_e2m1_candidate<true, 4>(bytes, input, inverse, scale, outer);
    \\    error += __shfl_xor_sync(0xffffffffu, error, 1, quant_lanes);
    \\    error += __shfl_xor_sync(0xffffffffu, error, 2, quant_lanes);
    \\    packed = uint32_t(bytes[0]) | (uint32_t(bytes[1]) << 8);
    \\    return error;
    \\}
    \\
    \\template<unsigned Width, unsigned Repeat>
    \\__device__ void quantize_nvfp4_compact(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    \\    const uint32_t* ids, const float* weight_amax, const float* weight_denominator,
    \\    unsigned expert_count
    \\) {
    \\    constexpr unsigned threads = 128;
    \\    constexpr unsigned groups = Width / 16;
    \\    constexpr unsigned group_stride = threads / quant_lanes;
    \\    constexpr unsigned slots = (groups + group_stride - 1) / group_stride;
    \\    constexpr unsigned features = 16 / quant_lanes;
    \\    const unsigned row = blockIdx.x;
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned lane = tid % warp_size;
    \\    const unsigned sublane = lane % quant_lanes;
    \\    const auto* source = input + size_t(row) * Width;
    \\    __shared__ float warp_maxima[threads / warp_size];
    \\    float rows[slots][features], blocks[slots];
    \\    float maximum = 0.0f;
    \\
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < slots; ++i) {
    \\        const unsigned group = tid / quant_lanes + i * group_stride;
    \\        float block_max = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < features; ++j) {
    \\            const unsigned index = group * 16 + sublane * features + j;
    \\            rows[i][j] = group < groups ? __bfloat162float(source[index]) : 0.0f;
    \\            block_max = fmaxf(block_max, fabsf(rows[i][j]));
    \\        }
    \\        blocks[i] = block_max;
    \\        maximum = fmaxf(maximum, block_max);
    \\    }
    \\    maximum = antfly_row_warp_max(maximum);
    \\    if (lane == 0) warp_maxima[tid / warp_size] = maximum;
    \\    __syncthreads();
    \\    maximum = antfly_row_warp_max(lane < threads / warp_size ? warp_maxima[lane] : 0.0f);
    \\    maximum = __shfl_sync(0xffffffffu, maximum, 0);
    \\    const float encoder = fminf(__fdiv_rn(1536.0f, maximum), FLT_MAX);
    \\    const float decoder = __frcp_rn(encoder);
    \\    const float row_outer = maximum * (1.0f / 1536.0f);
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < slots; ++i) {
    \\        const unsigned group = tid / quant_lanes + i * group_stride;
    \\        float block_max = blocks[i];
    \\        #pragma unroll
    \\        for (unsigned stride = quant_lanes / 2; stride != 0; stride /= 2)
    \\            block_max = fmaxf(block_max, __shfl_xor_sync(0xffffffffu, block_max, stride, quant_lanes));
    \\        const uint8_t code6 = __nv_cvt_float_to_fp8(fminf(block_max * (encoder * (1.0f / 6.0f)), 448.0f), __NV_SATFINITE, __NV_E4M3);
    \\        const uint8_t code4 = __nv_cvt_float_to_fp8(fminf(block_max * (encoder * 0.25f), 448.0f), __NV_SATFINITE, __NV_E4M3);
    \\        const uint16_t codes = uint16_t(code6) | (uint16_t(code4) << 8);
    \\        const float2 scale = __half22float2(static_cast<__half2>(__nv_cvt_fp8x2_to_halfraw2(codes, __NV_E4M3)));
    \\        uint32_t v6, v4;
    \\        const float error6 = nvfp4_quad_candidate(v6, rows[i], fminf(__frcp_rn(scale.x * decoder), FLT_MAX), scale.x, row_outer);
    \\        const float error4 = nvfp4_quad_candidate(v4, rows[i], fminf(__frcp_rn(scale.y * decoder), FLT_MAX), scale.y, row_outer);
    \\        const bool choose4 = error4 < error6;
    \\        const uint32_t fragment = choose4 ? v4 : v6;
    \\        uint64_t packed = 0;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < quant_lanes; ++j)
    \\            packed |= uint64_t(__shfl_sync(0xffffffffu, fragment, j, quant_lanes)) << (j * features * 4);
    \\        if (sublane == 0 && group < groups) {
    \\            const size_t index = size_t(row) * groups + group;
    \\            reinterpret_cast<uint64_t*>(values)[index] = packed;
    \\            scales[index] = choose4 ? code4 : code6;
    \\        }
    \\    }
    \\    // Each route retains its own expert-dependent outer scale.
    \\    if (tid < Repeat) {
    \\        const size_t routed = size_t(row) * Repeat + tid;
    \\        const unsigned expert = ids[routed];
    \\        outer[routed] = expert < expert_count ? (maximum * weight_amax[expert]) * __frcp_rn(1536.0f * *weight_denominator) : 0.0f;
    \\    }
    \\}
    \\
    \\} // namespace antfly_routed_block_scaled_matvec
    \\
    \\extern "C" __global__ __launch_bounds__(128)
    \\void antfly_quantize_bf16_w2304_e2m1_e4m3_compact8(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    \\    const uint32_t* ids, const float* weight_amax, const float* weight_denominator, unsigned experts
    \\) {
    \\    quantize_nvfp4_compact<2304, 8>(values, scales, outer, input, ids, weight_amax, weight_denominator, experts);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(128)
    \\void antfly_quantize_bf16_w1152_e2m1_e4m3_quad(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* input,
    \\    const uint32_t* ids, const float* weight_amax, const float* weight_denominator, unsigned experts
    \\) {
    \\    quantize_nvfp4_compact<1152, 1>(values, scales, outer, input, ids, weight_amax, weight_denominator, experts);
    \\}
    \\
    \\extern "C" __global__ void antfly_weighted_swiglu_1152_e2m1_e4m3(
    \\    uint8_t* values, uint8_t* scales, float* outer, const __nv_bfloat16* gate_up,
    \\    const float* route_weights, const uint32_t* ids, const float* weight_amax,
    \\    const float* weight_denominator, uint32_t expert_count, float gate_cap, float up_cap
    \\) {
    \\    constexpr unsigned width = 1152;
    \\    constexpr unsigned blocks = width / 16;
    \\    const size_t row = blockIdx.x;
    \\    const unsigned lane = threadIdx.x % warp_size;
    \\    const auto* source = gate_up + row * width * 2;
    \\    __shared__ __nv_bfloat16 activated[width];
    \\    __shared__ float warp_maxima[8];
    \\    const float routing = route_weights[row];
    \\    float maximum = 0.0f;
    \\    for (unsigned i = threadIdx.x; i < width; i += blockDim.x) {
    \\        // Retain the BF16 boundary between the gate and quantization.
    \\        const __nv_bfloat16 value = antfly_routed_swiglu::weighted(source[2 * i], source[2 * i + 1], routing, gate_cap, up_cap);
    \\        activated[i] = value;
    \\        maximum = fmaxf(maximum, fabsf(__bfloat162float(value)));
    \\    }
    \\    maximum = antfly_row_warp_max(maximum);
    \\    if (lane == 0) warp_maxima[threadIdx.x / warp_size] = maximum;
    \\    __syncthreads();
    \\    maximum = antfly_row_warp_max(lane < blockDim.x / warp_size ? warp_maxima[lane] : 0.0f);
    \\    maximum = __shfl_sync(0xffffffffu, maximum, 0);
    \\    if (threadIdx.x < blocks) {
    \\        const unsigned group = threadIdx.x;
    \\        uint8_t* target = values + (row * blocks + group) * 8;
    \\        scales[row * blocks + group] = antfly_nvfp4::e2m1_block<true>(target, activated + group * 16, maximum);
    \\    }
    \\    if (threadIdx.x == 0) {
    \\        const unsigned expert = ids[row];
    \\        outer[row] = expert < expert_count ? (maximum * weight_amax[expert]) *
    \\            __frcp_rn(1536.0f * *weight_denominator) : 0.0f;
    \\    }
    \\}
    \\
    \\namespace antfly_routed_block_scaled_matvec {
    \\
    \\// Eight lanes share a 32-element MXFP8 scale. Each lane writes four
    \\// consecutive bytes, using the native packed conversion for each pair.
    \\__device__ uint32_t encode_mxfp8_quad(float (&values)[4], unsigned mask, unsigned& exponent) {
    \\    float maximum = fmaxf(0.0f, fmaxf(fmaxf(fabsf(values[0]), fabsf(values[1])),
    \\                                     fmaxf(fabsf(values[2]), fabsf(values[3]))));
    \\    #pragma unroll
    \\    for (unsigned offset = 4; offset != 0; offset /= 2)
    \\        maximum = fmaxf(maximum, __shfl_xor_sync(mask, maximum, offset, 8));
    \\    exponent = antfly_mxfp8::block_exponent(maximum);
    \\    const float inverse = antfly_mxfp8::inverse_scale(exponent);
    \\    uint16_t lo, hi;
    \\    asm("cvt.rn.satfinite.e4m3x2.f32 %0, %2, %1;"
    \\        : "=h"(lo) : "f"(values[0] * inverse), "f"(values[1] * inverse));
    \\    asm("cvt.rn.satfinite.e4m3x2.f32 %0, %2, %1;"
    \\        : "=h"(hi) : "f"(values[2] * inverse), "f"(values[3] * inverse));
    \\    return uint32_t(lo) | (uint32_t(hi) << 16);
    \\}
    \\
    \\template<bool Activate>
    \\__device__ void quantize_mxfp8(
    \\    uint32_t* values, uint8_t* scales, const __nv_bfloat16* input,
    \\    const float* route_weights, unsigned width, unsigned repeat, float gate_cap, float up_cap
    \\) {
    \\    const unsigned lane = threadIdx.x % 8;
    \\    const size_t first_row = size_t(blockIdx.x) * repeat;
    \\    const size_t source_row = size_t(blockIdx.x) * width;
    \\    const unsigned blocks = width / 32;
    \\    for (unsigned group = threadIdx.x / 8; group < blocks; group += blockDim.x / 8) {
    \\        const size_t base = source_row + group * 32 + lane * 4;
    \\        float source[4];
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < 4; ++i) {
    \\            if constexpr (Activate) {
    \\                const size_t element = 2 * (base + i);
    \\                source[i] = __bfloat162float(antfly_routed_swiglu::weighted(
    \\                    input[element], input[element + 1], route_weights[blockIdx.x], gate_cap, up_cap));
    \\            } else {
    \\                source[i] = __bfloat162float(input[base + i]);
    \\            }
    \\        }
    \\        unsigned exponent;
    \\        const uint32_t packed = encode_mxfp8_quad(source, 0xffu << (threadIdx.x % 32 - lane), exponent);
    \\        for (unsigned route = 0; route < repeat; ++route) {
    \\            const size_t row = first_row + route;
    \\            values[row * (width / 4) + group * 8 + lane] = packed;
    \\            if (lane == 0) scales[row * blocks + group] = exponent;
    \\        }
    \\    }
    \\}
    \\
    \\} // namespace antfly_routed_block_scaled_matvec
    \\
    \\extern "C" __global__ void antfly_quantize_bf16_tokens_e4m3_e8m0_routes(
    \\    uint32_t* values, uint8_t* scales, float*, const __nv_bfloat16* input,
    \\    const uint32_t*, const float*, const float*, uint32_t width, uint32_t repeat, uint32_t
    \\) {
    \\    quantize_mxfp8<false>(values, scales, input, nullptr, width, repeat, 0.0f, 0.0f);
    \\}
    \\
    \\extern "C" __global__ void antfly_weighted_swiglu_1152_e4m3_e8m0(
    \\    uint32_t* values, uint8_t* scales, float*, const __nv_bfloat16* gate_up,
    \\    const float* route_weights, const uint32_t*, const float*, const float*, uint32_t,
    \\    float gate_cap, float up_cap
    \\) {
    \\    quantize_mxfp8<true>(values, scales, gate_up, route_weights, 1152, 1, gate_cap, up_cap);
    \\}
    \\
    \\// One CTA owns all K tiles for the expert's 16 output rows. Preserve every
    \\// native packed nibble/byte and scale in the fragment order used by MMA.
    \\extern "C" __global__ void antfly_pack_m16n8_routed_weights(
    \\    uint4* out, uint8_t* scales_out, const uint32_t* source, const uint8_t* scales,
    \\    uint32_t tiles, uint32_t scale_width
    \\) {
    \\    const unsigned lane = threadIdx.x % warp_size;
    \\    const unsigned quad = lane / 4;
    \\    const unsigned quad_lane = lane % 4;
    \\    const size_t base_row = (size_t)blockIdx.x * output_tile;
    \\    const uint32_t* src0 = source + (base_row + quad) * tiles * 8;
    \\    const uint32_t* src1 = src0 + 8 * tiles * 8;
    \\    for (unsigned t = threadIdx.x / warp_size; t < tiles; t += blockDim.x / warp_size) {
    \\        const size_t dest_tile = (size_t)blockIdx.x * tiles + t;
    \\        const unsigned k = 8 * t + quad_lane;
    \\        out[dest_tile * warp_size + lane] = {src0[k], src1[k], src0[k + 4], src1[k + 4]};
    \\        if (lane < output_tile) {
    \\            const uint8_t* from = scales + ((base_row + lane) * tiles + t) * scale_width;
    \\            uint8_t* to = scales_out + (dest_tile * output_tile + lane) * scale_width;
    \\            if (scale_width == 4) *reinterpret_cast<uint32_t*>(to) = *reinterpret_cast<const uint32_t*>(from);
    \\            else *to = *from;
    \\        }
    \\    }
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_bf16_input_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat
    \\) {
    \\    project_bf16<true>(out, a, w, ws, ids, amax, denominator, k, n, experts, repeat);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_bf16_input_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat
    \\) {
    \\    project_bf16<false>(out, a, w, ws, ids, amax, denominator, k, n, experts, repeat);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_bf16_input_swiglu_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const float* route_weights, float gate_cap, float up_cap
    \\) {
    \\    project_bf16<true, 0, true>(out, a, w, ws, ids, amax, denominator, k, n, experts, repeat,
    \\                               nullptr, nullptr, route_weights, gate_cap, up_cap);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_bf16_input_swiglu_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const float* route_weights, float gate_cap, float up_cap
    \\) {
    \\    project_bf16<false, 0, true>(out, a, w, ws, ids, amax, denominator, k, n, experts, repeat,
    \\                               nullptr, nullptr, route_weights, gate_cap, up_cap);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_bf16_input_stream_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat
    \\) {
    \\    project_bf16<true, 0, false, true>(out, a, w, ws, ids, amax, denominator, k, n, experts, repeat);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_bf16_input_stream_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat
    \\) {
    \\    project_bf16<false, 0, false, true>(out, a, w, ws, ids, amax, denominator, k, n, experts, repeat);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_bf16_input_stream_swiglu_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const float* route_weights, float gate_cap, float up_cap
    \\) {
    \\    project_bf16<true, 0, true, true>(out, a, w, ws, ids, amax, denominator, k, n, experts, repeat,
    \\                                     nullptr, nullptr, route_weights, gate_cap, up_cap);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_bf16_input_stream_swiglu_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const uint32_t* ids,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const float* route_weights, float gate_cap, float up_cap
    \\) {
    \\    project_bf16<false, 0, true, true>(out, a, w, ws, ids, amax, denominator, k, n, experts, repeat,
    \\                                      nullptr, nullptr, route_weights, gate_cap, up_cap);
    \\}
    \\
    \\template<unsigned RouteLimit, typename Index = unsigned, unsigned Routes = routes_per_group, unsigned Warps = 8>
    \\__device__ void group_routed_rows(
    \\    ExpertRouteGroup<Routes>* groups, uint32_t* count, const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    static_assert(RouteLimit <= UINT16_MAX);
    \\    __shared__ Index selected[Warps][RouteLimit];
    \\    __shared__ Index shared_ids[RouteLimit];
    \\    __shared__ unsigned group_count;
    \\    const unsigned lane = threadIdx.x % warp_size;
    \\    const unsigned warp = threadIdx.x / warp_size;
    \\    if (threadIdx.x == 0) group_count = 0;
    \\    if constexpr (RouteLimit <= Warps * warp_size) {
    \\        if (threadIdx.x < rows) shared_ids[threadIdx.x] = min(ids[threadIdx.x], experts);
    \\    } else {
    \\        for (unsigned row = threadIdx.x; row < rows; row += Warps * warp_size)
    \\            shared_ids[row] = min(ids[row], experts);
    \\    }
    \\    __syncthreads();
    \\    // The final bucket represents invalid expert ids, whose output is zero.
    \\    for (unsigned expert = warp; expert <= experts; expert += Warps) {
    \\        unsigned matches = 0;
    \\        for (unsigned first = 0; first < rows; first += warp_size) {
    \\            const unsigned row = first + lane;
    \\            const unsigned mask = __ballot_sync(0xffffffffu, row < rows && shared_ids[row] == expert);
    \\            if ((mask >> lane) & 1u)
    \\                selected[warp][matches + __popc(mask & ((1u << lane) - 1u))] = row;
    \\            matches += __popc(mask);
    \\        }
    \\        if (matches == 0) continue;
    \\        __syncwarp();
    \\        const unsigned batches = (matches + Routes - 1) / Routes;
    \\        const unsigned reserved = lane == 0 ? atomicAdd(&group_count, batches) : 0;
    \\        const unsigned base = __shfl_sync(0xffffffffu, reserved, 0);
    \\        for (unsigned slot = lane; slot < batches * Routes; slot += warp_size) {
    \\            auto& group = groups[base + slot / Routes];
    \\            if (slot % Routes == 0) group.expert = expert;
    \\            group.rows[slot % Routes] = slot < matches ? selected[warp][slot] : UINT32_MAX;
    \\        }
    \\        __syncwarp();
    \\    }
    \\    __syncthreads();
    \\    if (threadIdx.x == 0) *count = group_count;
    \\}
    \\
    \\extern "C" __global__ void antfly_group_routed_rows8(
    \\    RouteGroup* groups, uint32_t* count, const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    group_routed_rows<128>(groups, count, ids, rows, experts);
    \\}
    \\
    \\extern "C" __global__ void antfly_group_routed_rows8_512(
    \\    RouteGroup* groups, uint32_t* count, const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    group_routed_rows<512>(groups, count, ids, rows, experts);
    \\}
    \\
    \\extern "C" __global__ void antfly_group_routed_rows32_4096(
    \\    WideRouteGroup* groups, uint32_t* count, const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    group_routed_rows<4096, uint16_t, routes_per_wide_group, 4>(groups, count, ids, rows, experts);
    \\}
    \\
    \\// Count and reserve each expert's group range. A second grid scatters
    \\// individual rows to that range, so this does not use a rows-by-experts scan.
    \\template<unsigned Routes>
    \\__device__ void count_route_groups(
    \\    ExpertRouteGroup<Routes>* groups, uint32_t* count, uint32_t* prefixes, uint32_t* cursors,
    \\    const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    constexpr unsigned threads = 256;
    \\    __shared__ uint32_t histogram[threads + 1];
    \\    __shared__ unsigned produced;
    \\    for (unsigned expert = threadIdx.x; expert <= experts; expert += threads)
    \\        histogram[expert] = 0;
    \\    if (threadIdx.x == 0) produced = 0;
    \\    __syncthreads();
    \\    for (unsigned row = threadIdx.x; row < rows; row += threads)
    \\        atomicAdd(&histogram[min(ids[row], experts)], 1);
    \\    __syncthreads();
    \\    for (unsigned expert = threadIdx.x; expert <= experts; expert += threads) {
    \\        const unsigned matches = histogram[expert];
    \\        const unsigned needed = (matches + Routes - 1) / Routes;
    \\        prefixes[expert] = needed == 0 ? 0 : atomicAdd(&produced, needed);
    \\        cursors[expert] = 0;
    \\    }
    \\    __syncthreads();
    \\    if (threadIdx.x == 0) *count = produced;
    \\    for (unsigned index = threadIdx.x; index < produced * Routes; index += threads)
    \\        groups[index / Routes].rows[index % Routes] = UINT32_MAX;
    \\}
    \\
    \\template<unsigned Routes>
    \\__device__ void scatter_route_groups(
    \\    ExpertRouteGroup<Routes>* groups, const uint32_t* prefixes, uint32_t* cursors,
    \\    const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    const unsigned row = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (row >= rows) return;
    \\    const unsigned expert = min(ids[row], experts);
    \\    const unsigned local = atomicAdd(cursors + expert, 1);
    \\    auto& group = groups[prefixes[expert] + local / Routes];
    \\    if (local % Routes == 0) group.expert = expert;
    \\    group.rows[local % Routes] = row;
    \\}
    \\
    \\extern "C" __global__ void antfly_group_routed_rows8_count(
    \\    RouteGroup* groups, uint32_t* count, uint32_t* prefixes, uint32_t* cursors,
    \\    const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    count_route_groups(groups, count, prefixes, cursors, ids, rows, experts);
    \\}
    \\
    \\extern "C" __global__ void antfly_group_routed_rows8_scatter(
    \\    RouteGroup* groups, const uint32_t* prefixes, uint32_t* cursors,
    \\    const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    scatter_route_groups(groups, prefixes, cursors, ids, rows, experts);
    \\}
    \\
    \\extern "C" __global__ void antfly_group_routed_rows64_count(
    \\    LargeRouteGroup* groups, uint32_t* count, uint32_t* prefixes, uint32_t* cursors,
    \\    const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    count_route_groups(groups, count, prefixes, cursors, ids, rows, experts);
    \\}
    \\
    \\extern "C" __global__ void antfly_group_routed_rows64_scatter(
    \\    LargeRouteGroup* groups, const uint32_t* prefixes, uint32_t* cursors,
    \\    const uint32_t* ids, uint32_t rows, uint32_t experts
    \\) {
    \\    scatter_route_groups(groups, prefixes, cursors, ids, rows, experts);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_bf16_input_grouped_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const RouteGroup* groups,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const uint32_t* count
    \\) {
    \\    project_bf16<true, routes_per_group>(out, a, w, ws, nullptr, amax, denominator, k, n, experts, repeat, groups, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_bf16_input_grouped_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const RouteGroup* groups,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const uint32_t* count
    \\) {
    \\    project_bf16<false, routes_per_group>(out, a, w, ws, nullptr, amax, denominator, k, n, experts, repeat, groups, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_bf16_input_routes32_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const WideRouteGroup* groups,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const uint32_t* count
    \\) {
    \\    project_bf16<true, routes_per_wide_group>(out, a, w, ws, nullptr, amax, denominator, k, n, experts, repeat, groups, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_bf16_input_routes32_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const WideRouteGroup* groups,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const uint32_t* count
    \\) {
    \\    project_bf16<false, routes_per_wide_group>(out, a, w, ws, nullptr, amax, denominator, k, n, experts, repeat, groups, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_routes8_m16n8k64_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as, const uint8_t* w, const uint8_t* ws,
    \\    const RouteGroup* groups, const float* row_outer, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_quantized_group<true>(out, a, as, w, ws, groups, row_outer, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_routes8_m16n8k32_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as, const uint8_t* w, const uint8_t* ws,
    \\    const RouteGroup* groups, const float* row_outer, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_quantized_group<false>(out, a, as, w, ws, groups, row_outer, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_routes32_m16n8k64_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as, const uint8_t* w, const uint8_t* ws,
    \\    const WideRouteGroup* groups, const float* row_outer, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_quantized_group<true>(out, a, as, w, ws, groups, row_outer, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_routes32_m16n8k32_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as, const uint8_t* w, const uint8_t* ws,
    \\    const WideRouteGroup* groups, const float* row_outer, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_quantized_group<false>(out, a, as, w, ws, groups, row_outer, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_bf16_input_routes64_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const LargeRouteGroup* groups,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const uint32_t* count
    \\) {
    \\    project_bf16<true, routes_per_large_group>(out, a, w, ws, nullptr, amax, denominator, k, n, experts, repeat, groups, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_bf16_input_routes64_m16n8k16(
    \\    __nv_bfloat16* out, const uint32_t* a, const uint4* w, const uint8_t* ws, const LargeRouteGroup* groups,
    \\    const float* amax, const float* denominator, uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat,
    \\    const uint32_t* count
    \\) {
    \\    project_bf16<false, routes_per_large_group>(out, a, w, ws, nullptr, amax, denominator, k, n, experts, repeat, groups, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_routes64_m16n8k64_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as, const uint8_t* w, const uint8_t* ws,
    \\    const LargeRouteGroup* groups, const float* row_outer, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_quantized_group<true>(out, a, as, w, ws, groups, row_outer, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_routes64_m16n8k32_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as, const uint8_t* w, const uint8_t* ws,
    \\    const LargeRouteGroup* groups, const float* row_outer, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_quantized_group<false>(out, a, as, w, ws, groups, row_outer, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_routes64_cols32_k64_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as, const uint8_t* w, const uint8_t* ws,
    \\    const LargeRouteGroup* groups, const float* row_outer, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_quantized_group<true, routes_per_large_group, 2>(out, a, as, w, ws, groups, row_outer, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_routes64_cols32_k32_bf16(
    \\    __nv_bfloat16* out, const uint8_t* a, const uint8_t* as, const uint8_t* w, const uint8_t* ws,
    \\    const LargeRouteGroup* groups, const float* row_outer, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_quantized_group<false, routes_per_large_group, 2>(out, a, as, w, ws, groups, row_outer, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ void antfly_routed_e4m3_e8m0_routes64_cols48_compact8_swiglu_bf16(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint8_t* as,
    \\    const uint8_t* weights, const uint8_t* ws, const LargeRouteGroup* groups,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count,
    \\    const float* route_weights, float gate_cap, float up_cap
    \\) {
    \\    project_quantized_group<false, routes_per_large_group, 3, true>(
    \\        output, act, as, weights, ws, groups, scale, k, n, experts, count, route_weights, gate_cap, up_cap);
    \\}
    \\
    \\namespace antfly_routed_block_scaled_matvec {
    \\
    \\struct Nvfp4ExpertTile {
    \\    uint4 weights[4][32];
    \\    uint4 activation[routes_per_large_group][2];
    \\    uint32_t weight_scale[4][16];
    \\    uint32_t activation_scale[routes_per_large_group];
    \\};
    \\
    \\__device__ void prefetch_fragment16(uint4* target, const uint4* source, bool valid) {
    \\    const unsigned offset = __cvta_generic_to_shared(target);
    \\    const unsigned size = valid ? 16 : 0;
    \\    asm volatile("cp.async.cg.shared.global [%0], [%1], 16, %2;"
    \\        :: "r"(offset), "l"(source), "r"(size) : "memory");
    \\}
    \\
    \\template<unsigned RouteRepeat>
    \\__device__ void prefetch_nvfp4_expert_tile(
    \\    Nvfp4ExpertTile& stage, const LargeRouteGroup& group,
    \\    const uint8_t* act, const uint32_t* as, const uint4* w, const uint32_t* ws,
    \\    unsigned tiles, unsigned t
    \\) {
    \\    const unsigned tid = threadIdx.x;
    \\    if (tid < 4 * 32) {
    \\        const unsigned col = tid / 32;
    \\        const unsigned lane = tid % 32;
    \\        const size_t index = size_t(col) * tiles + t;
    \\        prefetch_fragment16(&stage.weights[col][lane], w + index * 32 + lane, true);
    \\        if (lane < 16) stage.weight_scale[col][lane] = ws[index * 16 + lane];
    \\    }
    \\    if (tid < routes_per_large_group * 2) {
    \\        const unsigned slot = tid / 2;
    \\        const unsigned row = group.rows[slot];
    \\        const bool valid = row != UINT32_MAX;
    \\        const size_t index = valid ? size_t(row / RouteRepeat) * tiles + t : 0;
    \\        prefetch_fragment16(&stage.activation[slot][tid % 2], reinterpret_cast<const uint4*>(act) + index * 2 + tid % 2, valid);
    \\        if ((tid & 1) == 0) stage.activation_scale[slot] = valid ? as[index] : 0;
    \\    }
    \\    asm volatile("cp.async.commit_group;" ::: "memory");
    \\}
    \\
    \\// Double-buffer a 64-column expert tile. Each warp keeps the full K sum for
    \\// its 32 routed activations. The split-K program remains available to callers
    \\// requiring its F32 summation order.
    \\template<bool SwiGlu, unsigned GroupBand>
    \\__device__ __forceinline__ void project_nvfp4_expert_tile(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint32_t* as,
    \\    const uint8_t* weights, const uint32_t* ws, const LargeRouteGroup* groups,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count,
    \\    const float* route_weights = nullptr, float gate_cap = 0.0f, float up_cap = 0.0f
    \\) {
    \\    constexpr unsigned warps = 8;
    \\    constexpr unsigned panel_rows = routes_per_large_group / 2;
    \\    constexpr unsigned panels = panel_rows / routes_per_group;
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned warp = tid / warp_size;
    \\    const unsigned lane = tid % warp_size;
    \\    const unsigned quad = lane / 4;
    \\    const unsigned side = lane % 4;
    \\    const unsigned first = warp / 4 * panel_rows;
    \\    const unsigned tile_col = warp % 4;
    \\    // Put output tiles for nearby route groups adjacent to reuse expert weights.
    \\    const unsigned linear = (blockIdx.y % GroupBand) * gridDim.x + blockIdx.x;
    \\    const unsigned group_index = (blockIdx.y / GroupBand) * GroupBand + linear % GroupBand;
    \\    const unsigned column_tile = linear / GroupBand;
    \\    if (group_index >= *count) return;
    \\    const auto& group = groups[group_index];
    \\    const unsigned expert = group.expert;
    \\    __shared__ Nvfp4ExpertTile stages[2];
    \\    __shared__ __align__(16) __nv_bfloat16 published[routes_per_large_group][64];
    \\    float sums[panels][4] = {};
    \\    if (expert < experts) {
    \\        const unsigned tiles = k / 64;
    \\        const size_t base = (size_t(expert) * (n / 16) + column_tile * 4) * tiles;
    \\        const uint4* w = reinterpret_cast<const uint4*>(weights) + base * warp_size;
    \\        const uint32_t* s = ws + base * output_tile;
    \\        prefetch_nvfp4_expert_tile<SwiGlu ? 8 : 1>(stages[0], group, act, as, w, s, tiles, 0);
    \\        unsigned buffer = 0;
    \\        for (unsigned t = 0; t < tiles; ++t) {
    \\            if (t + 1 < tiles) {
    \\                prefetch_nvfp4_expert_tile<SwiGlu ? 8 : 1>(stages[buffer ^ 1], group, act, as, w, s, tiles, t + 1);
    \\                asm volatile("cp.async.wait_group 1;" ::: "memory");
    \\            } else {
    \\                asm volatile("cp.async.wait_group 0;" ::: "memory");
    \\            }
    \\            __syncthreads();
    \\            const auto& stage = stages[buffer];
    \\            const uint4 packed = stage.weights[tile_col][lane];
    \\            const unsigned scale_row = quad + (side == 1 ? 8 : 0);
    \\            const uint32_t sw = side < 2 ? stage.weight_scale[tile_col][scale_row] : 0;
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < panels; ++i) {
    \\                const unsigned slot = first + i * routes_per_group + quad;
    \\                const uint32_t* a = reinterpret_cast<const uint32_t*>(stage.activation[slot]);
    \\                block_dot_nvfp4(sums[i], packed, a, side, sw, stage.activation_scale[slot]);
    \\            }
    \\            __syncthreads();
    \\            buffer ^= 1;
    \\        }
    \\    }
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < panels; ++i) {
    \\        const unsigned slot = first + i * routes_per_group + 2 * side;
    \\        #pragma unroll
    \\        for (unsigned j = 0; j < 2; ++j) {
    \\            const unsigned row = group.rows[slot + j];
    \\            if (row == UINT32_MAX) continue;
    \\            const float outer = expert < experts ? scale[row] : 1.0f;
    \\            published[slot + j][tile_col * output_tile + quad] = __float2bfloat16_rn(sums[i][j] * outer);
    \\            published[slot + j][tile_col * output_tile + quad + 8] = __float2bfloat16_rn(sums[i][j + 2] * outer);
    \\        }
    \\    }
    \\    __syncthreads();
    \\    if constexpr (SwiGlu) {
    \\        // The two projection values have already rounded to BF16 in published.
    \\        // Keep that precision boundary and store only the weighted activation.
    \\        for (unsigned i = tid * 4; i < routes_per_large_group * 32; i += warps * warp_size * 4) {
    \\            const unsigned slot = i / 32;
    \\            const unsigned column = i % 32;
    \\            const unsigned row = group.rows[slot];
    \\            if (row == UINT32_MAX) continue;
    \\            const float routing = route_weights[row];
    \\            __align__(8) __nv_bfloat16 values[4];
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 4; ++j) {
    \\                const unsigned pair = (column + j) * 2;
    \\                values[j] = antfly_routed_swiglu::weighted(published[slot][pair], published[slot][pair + 1],
    \\                                                          routing, gate_cap, up_cap);
    \\            }
    \\            auto* dst = reinterpret_cast<uint2*>(output + size_t(row) * (n / 2) + column_tile * 32u + column);
    \\            *dst = *reinterpret_cast<const uint2*>(values);
    \\        }
    \\    } else {
    \\        for (unsigned i = tid * 8; i < routes_per_large_group * 64; i += warps * warp_size * 8) {
    \\            const unsigned row = group.rows[i / 64];
    \\            if (row == UINT32_MAX) continue;
    \\            auto* dst = reinterpret_cast<uint4*>(output + size_t(row) * n + column_tile * 64u + i % 64);
    \\            *dst = *reinterpret_cast<const uint4*>(&published[i / 64][i % 64]);
    \\        }
    \\    }
    \\}
    \\
    \\// A 128-column expert tile over a group's `Routes` routed rows. Each warp
    \\// owns two adjacent 16-column tiles and half of the routes, so one staged
    \\// activation fragment feeds two products and one staged weight fragment
    \\// feeds every route panel. Every output keeps the 64-column tile's MMA
    \\// shape and K order, so its value is bit-identical to that tile's; only
    \\// the number of blocks that reread each expert's weights and each route's
    \\// activation changes. (128-route groups over the same tile were slower on
    \\// the GB10: more padded routes per expert.)
    \\constexpr unsigned wide_tile_columns = 128;
    \\constexpr unsigned wide_tile_column_tiles = wide_tile_columns / output_tile;
    \\
    \\template<unsigned Routes>
    \\struct Nvfp4WideExpertTile {
    \\    uint4 weights[wide_tile_column_tiles][32];
    \\    uint4 activation[Routes][2];
    \\    uint32_t weight_scale[wide_tile_column_tiles][16];
    \\    uint32_t activation_scale[Routes];
    \\};
    \\
    \\template<unsigned Routes>
    \\union Nvfp4WideExpertShared {
    \\    Nvfp4WideExpertTile<Routes> stages[2];
    \\    __nv_bfloat16 published[Routes][wide_tile_columns];
    \\};
    \\
    \\template<unsigned RouteRepeat, unsigned Routes>
    \\__device__ void prefetch_nvfp4_wide_expert_tile(
    \\    Nvfp4WideExpertTile<Routes>& stage, const ExpertRouteGroup<Routes>& group,
    \\    const uint8_t* act, const uint32_t* as, const uint4* w, const uint32_t* ws,
    \\    unsigned tiles, unsigned t
    \\) {
    \\    constexpr unsigned threads = 256;
    \\    const unsigned tid = threadIdx.x;
    \\    {
    \\        const unsigned col = tid / 32;
    \\        const unsigned lane = tid % 32;
    \\        const size_t index = size_t(col) * tiles + t;
    \\        prefetch_fragment16(&stage.weights[col][lane], w + index * 32 + lane, true);
    \\        if (lane < 16) stage.weight_scale[col][lane] = ws[index * 16 + lane];
    \\    }
    \\    #pragma unroll
    \\    for (unsigned i = tid; i < Routes * 2; i += threads) {
    \\        const unsigned slot = i / 2;
    \\        const unsigned row = group.rows[slot];
    \\        const bool valid = row != UINT32_MAX;
    \\        const size_t index = valid ? size_t(row / RouteRepeat) * tiles + t : 0;
    \\        prefetch_fragment16(&stage.activation[slot][i % 2], reinterpret_cast<const uint4*>(act) + index * 2 + i % 2, valid);
    \\        if ((i & 1) == 0) stage.activation_scale[slot] = valid ? as[index] : 0;
    \\    }
    \\    asm volatile("cp.async.commit_group;" ::: "memory");
    \\}
    \\
    \\template<bool SwiGlu, unsigned GroupBand, unsigned Routes>
    \\__device__ __forceinline__ void project_nvfp4_wide_expert_tile(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint32_t* as,
    \\    const uint8_t* weights, const uint32_t* ws, const ExpertRouteGroup<Routes>* groups,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count,
    \\    const float* route_weights = nullptr, float gate_cap = 0.0f, float up_cap = 0.0f
    \\) {
    \\    constexpr unsigned warps = 8;
    \\    constexpr unsigned panel_rows = Routes / 2;
    \\    constexpr unsigned panels = panel_rows / routes_per_group;
    \\    constexpr unsigned warp_tiles = wide_tile_column_tiles / 4;
    \\    const unsigned tid = threadIdx.x;
    \\    const unsigned warp = tid / warp_size;
    \\    const unsigned lane = tid % warp_size;
    \\    const unsigned quad = lane / 4;
    \\    const unsigned side = lane % 4;
    \\    const unsigned first = warp / 4 * panel_rows;
    \\    const unsigned first_tile = warp % 4 * warp_tiles;
    \\    const unsigned linear = (blockIdx.y % GroupBand) * gridDim.x + blockIdx.x;
    \\    const unsigned group_index = (blockIdx.y / GroupBand) * GroupBand + linear % GroupBand;
    \\    const unsigned column_tile = linear / GroupBand;
    \\    if (group_index >= *count) return;
    \\    const auto& group = groups[group_index];
    \\    const unsigned expert = group.expert;
    \\    __shared__ __align__(16) Nvfp4WideExpertShared<Routes> shared;
    \\    float sums[warp_tiles][panels][4] = {};
    \\    if (expert < experts) {
    \\        const unsigned tiles = k / 64;
    \\        const size_t base = (size_t(expert) * (n / 16) + column_tile * wide_tile_column_tiles) * tiles;
    \\        const uint4* w = reinterpret_cast<const uint4*>(weights) + base * warp_size;
    \\        const uint32_t* s = ws + base * output_tile;
    \\        prefetch_nvfp4_wide_expert_tile<SwiGlu ? 8 : 1, Routes>(shared.stages[0], group, act, as, w, s, tiles, 0);
    \\        unsigned buffer = 0;
    \\        for (unsigned t = 0; t < tiles; ++t) {
    \\            if (t + 1 < tiles) {
    \\                prefetch_nvfp4_wide_expert_tile<SwiGlu ? 8 : 1, Routes>(shared.stages[buffer ^ 1], group, act, as, w, s, tiles, t + 1);
    \\                asm volatile("cp.async.wait_group 1;" ::: "memory");
    \\            } else {
    \\                asm volatile("cp.async.wait_group 0;" ::: "memory");
    \\            }
    \\            __syncthreads();
    \\            const auto& stage = shared.stages[buffer];
    \\            const unsigned scale_row = quad + (side == 1 ? 8 : 0);
    \\            uint4 packed[warp_tiles];
    \\            uint32_t sw[warp_tiles];
    \\            #pragma unroll
    \\            for (unsigned c = 0; c < warp_tiles; ++c) {
    \\                packed[c] = stage.weights[first_tile + c][lane];
    \\                sw[c] = side < 2 ? stage.weight_scale[first_tile + c][scale_row] : 0;
    \\            }
    \\            #pragma unroll
    \\            for (unsigned i = 0; i < panels; ++i) {
    \\                const unsigned slot = first + i * routes_per_group + quad;
    \\                const uint32_t* a = reinterpret_cast<const uint32_t*>(stage.activation[slot]);
    \\                const uint32_t sa = stage.activation_scale[slot];
    \\                #pragma unroll
    \\                for (unsigned c = 0; c < warp_tiles; ++c)
    \\                    block_dot_nvfp4(sums[c][i], packed[c], a, side, sw[c], sa);
    \\            }
    \\            __syncthreads();
    \\            buffer ^= 1;
    \\        }
    \\    }
    \\    // The last iteration's barrier retired every stage read, so the
    \\    // published tile can reuse their storage.
    \\    #pragma unroll
    \\    for (unsigned c = 0; c < warp_tiles; ++c) {
    \\        #pragma unroll
    \\        for (unsigned i = 0; i < panels; ++i) {
    \\            const unsigned slot = first + i * routes_per_group + 2 * side;
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 2; ++j) {
    \\                const unsigned row = group.rows[slot + j];
    \\                if (row == UINT32_MAX) continue;
    \\                const float outer = expert < experts ? scale[row] : 1.0f;
    \\                const unsigned column = (first_tile + c) * output_tile + quad;
    \\                shared.published[slot + j][column] = __float2bfloat16_rn(sums[c][i][j] * outer);
    \\                shared.published[slot + j][column + 8] = __float2bfloat16_rn(sums[c][i][j + 2] * outer);
    \\            }
    \\        }
    \\    }
    \\    __syncthreads();
    \\    if constexpr (SwiGlu) {
    \\        constexpr unsigned half = wide_tile_columns / 2;
    \\        for (unsigned i = tid * 4; i < Routes * half; i += warps * warp_size * 4) {
    \\            const unsigned slot = i / half;
    \\            const unsigned column = i % half;
    \\            const unsigned row = group.rows[slot];
    \\            if (row == UINT32_MAX) continue;
    \\            const float routing = route_weights[row];
    \\            __align__(8) __nv_bfloat16 values[4];
    \\            #pragma unroll
    \\            for (unsigned j = 0; j < 4; ++j) {
    \\                const unsigned pair = (column + j) * 2;
    \\                values[j] = antfly_routed_swiglu::weighted(shared.published[slot][pair], shared.published[slot][pair + 1],
    \\                                                          routing, gate_cap, up_cap);
    \\            }
    \\            auto* dst = reinterpret_cast<uint2*>(output + size_t(row) * (n / 2) + column_tile * half + column);
    \\            *dst = *reinterpret_cast<const uint2*>(values);
    \\        }
    \\    } else {
    \\        for (unsigned i = tid * 8; i < Routes * wide_tile_columns; i += warps * warp_size * 8) {
    \\            const unsigned row = group.rows[i / wide_tile_columns];
    \\            if (row == UINT32_MAX) continue;
    \\            auto* dst = reinterpret_cast<uint4*>(output + size_t(row) * n + column_tile * wide_tile_columns + i % wide_tile_columns);
    \\            *dst = *reinterpret_cast<const uint4*>(&shared.published[i / wide_tile_columns][i % wide_tile_columns]);
    \\        }
    \\    }
    \\}
    \\} // namespace antfly_routed_block_scaled_matvec
    \\
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_routed_e2m1_e4m3_routes64_cols64_pipelined_bf16(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint32_t* as,
    \\    const uint8_t* weights, const uint32_t* ws, const LargeRouteGroup* groups,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_nvfp4_expert_tile<false, 1>(output, act, as, weights, ws, groups, scale, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_routed_e2m1_e4m3_routes64_cols64_band16_bf16(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint32_t* as,
    \\    const uint8_t* weights, const uint32_t* ws, const LargeRouteGroup* groups,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_nvfp4_expert_tile<false, 16>(output, act, as, weights, ws, groups, scale, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_routed_e2m1_e4m3_routes64_cols64_compact8_swiglu_bf16(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint32_t* as,
    \\    const uint8_t* weights, const uint32_t* ws, const LargeRouteGroup* groups,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count,
    \\    const float* route_weights, float gate_cap, float up_cap
    \\) {
    \\    project_nvfp4_expert_tile<true, 8>(output, act, as, weights, ws, groups, scale, k, n, experts, count,
    \\                                    route_weights, gate_cap, up_cap);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_routed_e2m1_e4m3_routes64_cols128_band16_bf16(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint32_t* as,
    \\    const uint8_t* weights, const uint32_t* ws, const LargeRouteGroup* groups,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count
    \\) {
    \\    project_nvfp4_wide_expert_tile<false, 16, routes_per_large_group>(output, act, as, weights, ws, groups, scale, k, n, experts, count);
    \\}
    \\
    \\extern "C" __global__ __launch_bounds__(256)
    \\void antfly_routed_e2m1_e4m3_routes64_cols128_compact8_swiglu_bf16(
    \\    __nv_bfloat16* output, const uint8_t* act, const uint32_t* as,
    \\    const uint8_t* weights, const uint32_t* ws, const LargeRouteGroup* groups,
    \\    const float* scale, uint32_t k, uint32_t n, uint32_t experts, const uint32_t* count,
    \\    const float* route_weights, float gate_cap, float up_cap
    \\) {
    \\    project_nvfp4_wide_expert_tile<true, 8, routes_per_large_group>(output, act, as, weights, ws, groups, scale, k, n, experts, count,
    \\                                                                   route_weights, gate_cap, up_cap);
    \\}
    \\
    \\// A calibrated scale is specific to the selected expert and projection.
    \\// Each thread publishes one block scale and eight adjacent E2M1 pairs.
    \\namespace antfly_routed_block_scaled_matvec {
    \\__device__ void pack_calibrated_block(const __nv_bfloat16* src, float global,
    \\                                      uint8_t* values, uint8_t* scales, size_t block) {
    \\    float x[16], peak = 0.f;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 16; ++i) {
    \\        x[i] = __bfloat162float(src[i]);
    \\        peak = fmaxf(peak, fabsf(x[i]));
    \\    }
    \\    const uint8_t sf = __nv_cvt_float_to_fp8(peak / (6.f * global), __NV_SATFINITE, __NV_E4M3);
    \\    const float scale = global * antfly_nvfp4::e4m3(sf);
    \\    const float inv = scale > 0.f ? 1.f / scale : 0.f;
    \\    scales[block] = sf;
    \\    #pragma unroll
    \\    for (unsigned i = 0; i < 8; ++i) {
    \\        const float2 pair = make_float2(x[2 * i] * inv, x[2 * i + 1] * inv);
    \\        values[block * 8 + i] = __nv_cvt_float2_to_fp4x2(pair, __NV_E2M1, cudaRoundNearest);
    \\    }
    \\}
    \\} // namespace antfly_routed_block_scaled_matvec
    \\
    \\// With a common activation scale, pack once per input, independent of
    \\// top-k and projection. Weight scales remain specific to each expert.
    \\extern "C" __global__ void antfly_quantize_bf16_e2m1_e4m3_uniform(
    \\    const __nv_bfloat16* input, uint8_t* values, uint8_t* scales, uint32_t k, float global
    \\) {
    \\    const unsigned group = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (group >= k / 16) return;
    \\    const size_t block = size_t(blockIdx.y) * (k / 16) + group;
    \\    pack_calibrated_block(input + block * 16, global, values, scales, block);
    \\}
    \\
    \\// Grid (n / 16, rows * repeat, 2). Both projections use the same route IDs.
    \\extern "C" __global__ void antfly_routed_e2m1_e4m3_pair_m16n8k64_bf16(
    \\    __nv_bfloat16* out0, __nv_bfloat16* out1, const uint8_t* act, const uint8_t* as,
    \\    const uint8_t* w0, const uint8_t* ws0, const uint8_t* w1, const uint8_t* ws1,
    \\    const uint32_t* ids, const float* scale0, const float* scale1,
    \\    uint32_t k, uint32_t n, uint32_t experts, uint32_t repeat, float global
    \\) {
    \\    const bool second = blockIdx.z != 0;
    \\    project<true, true>(second ? out1 : out0, act, as, second ? w1 : w0, second ? ws1 : ws0,
    \\                        ids, second ? scale1 : scale0, k, n, experts, repeat, global);
    \\}
    \\
    \\extern "C" __global__ void antfly_quantize_bf16_routed_e2m1_e4m3_calibrated(
    \\    const __nv_bfloat16* input, const uint32_t* ids, const float* input_scale, const float* weight_scale,
    \\    uint8_t* values, uint8_t* scales, float* outer, uint32_t k, uint32_t repeat, uint32_t expert_count
    \\) {
    \\    const unsigned row = blockIdx.y;
    \\    const unsigned group = blockIdx.x * blockDim.x + threadIdx.x;
    \\    if (group >= k / 16) return;
    \\    const unsigned expert = ids[row];
    \\    const float global = expert < expert_count ? input_scale[expert] : 1.f;
    \\    const auto* src = input + size_t(row / repeat) * k + group * 16;
    \\    pack_calibrated_block(src, global, values, scales, size_t(row) * (k / 16) + group);
    \\    if (group == 0) outer[row] = expert < expert_count ? global * weight_scale[expert] : 0.f;
    \\}
    \\
    \\// One block builds stable expert order and the inverse reduction slots.
    \\// Each expert owns its ordered runs of at most eight routes.
    \\extern "C" __global__ void antfly_group_routes_stable8(
    \\    unsigned *order, unsigned *slots, uint4 *runs, const unsigned *ids,
    \\    unsigned routes, unsigned top, unsigned experts) {
    \\    __shared__ unsigned counts[256], starts[256], tiles[256];
    \\    const unsigned lane=threadIdx.x;
    \\    unsigned count=0;
    \\    for(unsigned i=0;i<routes;++i) count+=ids[i]==lane;
    \\    counts[lane]=count;
    \\    __syncthreads();
    \\    if(!lane) {
    \\        unsigned offset=0, tile=1;
    \\        for(unsigned i=0;i<experts;++i) {
    \\            starts[i]=offset;
    \\            tiles[i]=tile;
    \\            offset+=counts[i];
    \\            tile+=(counts[i]+7)/8;
    \\        }
    \\        runs[0]=make_uint4(tile-1,0,0,0);
    \\    }
    \\    __syncthreads();
    \\    if(lane<experts && count) {
    \\        unsigned pos=starts[lane];
    \\        for(unsigned i=0;i<routes;++i) if(ids[i]==lane) {
    \\            order[pos]=i;
    \\            slots[i]=pos++;
    \\        }
    \\        // The plan caps routes at 65535. Pack group size and local tile index.
    \\        for(unsigned i=0;i<count;i+=8)
    \\            runs[tiles[lane]+i/8]=make_uint4(lane,starts[lane]+i,min(8u,count-i),count|((i/8)<<16));
    \\    }
    \\    __syncthreads();
    \\    for(unsigned base=lane*top;base<routes;base+=blockDim.x*top) {
    \\        for(unsigned j=1;j<top;++j) {
    \\            unsigned v=slots[base+j], i=j;
    \\            while(i && slots[base+i-1]>v) {
    \\                slots[base+i]=slots[base+i-1];
    \\                --i;
    \\            }
    \\            slots[base+i]=v;
    \\        }
    \\    }
    \\}
    \\
    \\namespace antfly_route_training {
    \\struct Matrix {
    \\    const uint8_t *values, *scales;
    \\    const float *outer;
    \\};
    \\__device__ __forceinline__ unsigned pair(const Matrix& w, unsigned pos, float factor) {
    \\    const float s=antfly_nvfp4::e4m3(w.scales[pos/16]);
    \\    const float2 x=__half22float2(static_cast<__half2>(__nv_cvt_fp4x2_to_halfraw2(w.values[pos/2],__NV_E2M1)));
    \\    auto v=__floats2bfloat162_rn((x.x*s)*factor,(x.y*s)*factor);
    \\    return *reinterpret_cast<unsigned*>(&v);
    \\}
    \\__device__ __forceinline__ unsigned transpose(unsigned x) {
    \\    unsigned y;
    \\    asm("movmatrix.sync.aligned.m8n8.trans.b16 %0, %1;" : "=r"(y) : "r"(x));
    \\    return y;
    \\}
    \\// One lane holds a 2x2 fragment of a 16x8 output tile. Transpose the
    \\// same rounded BF16 weights for the input adjoint.
    \\struct Fragment {
    \\    float a,b,c,d;
    \\    __device__ void add(Fragment x) {
    \\        a=__fadd_rn(a,x.a); b=__fadd_rn(b,x.b);
    \\        c=__fadd_rn(c,x.c); d=__fadd_rn(d,x.d);
    \\    }
    \\};
    \\
    \\template<bool Back>
    \\struct Tile {
    \\    const Matrix w;
    \\    const unsigned *x;
    \\    unsigned row,stride,i,j;
    \\    float factor;
    \\
    \\    __device__ __forceinline__ void step(Fragment& f,unsigned t) const {
    \\        const unsigned p=Back ? (t+i)*stride+row+j : (row+i)*stride+t+j;
    \\        unsigned m=pair(w,p,factor), n=pair(w,p+8*stride,factor);
    \\        unsigned r=pair(w,p+8,factor), s=pair(w,p+8*stride+8,factor);
    \\        if constexpr(Back) {
    \\            unsigned tmp=n;
    \\            m=transpose(m); n=transpose(r); r=transpose(tmp); s=transpose(s);
    \\        }
    \\        asm("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};"
    \\            : "+f"(f.a),"+f"(f.b),"+f"(f.c),"+f"(f.d)
    \\            : "r"(m),"r"(n),"r"(r),"r"(s),"r"(x[t/2]),"r"(x[t/2+4]));
    \\    }
    \\
    \\    __device__ Fragment serial(unsigned begin,unsigned end) const {
    \\        Fragment f={};
    \\        for(unsigned t=begin;t<end;t+=16) step(f,t);
    \\        return f;
    \\    }
    \\
    \\    // Stripes partition each period of K fragments. Fully unroll only
    \\    // the inner period so accumulators stay in registers.
    \\    template<int Stripes,int Period>
    \\    __device__ Fragment striped(unsigned in,unsigned phase=0) const {
    \\        Fragment f[Stripes]={};
    \\        for(unsigned t=0;t<in;t+=16*Period) {
    \\            #pragma unroll
    \\            for(int s=0;s<Period;++s) step(f[s%Stripes],t+16*s);
    \\        }
    \\        if constexpr(Stripes==4) {
    \\            if(phase==2) {f[1].add(f[2]); f[1].add(f[0]); f[1].add(f[3]); return f[1];}
    \\            f[0].add(phase==1 ? f[1] : f[3]);
    \\            f[0].add(phase==1 ? f[3] : f[2]);
    \\            f[0].add(phase==1 ? f[2] : f[1]);
    \\        } else if constexpr(Stripes==3) {
    \\            if(phase==2) {f[1].add(f[2]); f[1].add(f[0]); return f[1];}
    \\            f[0].add(phase==1 ? f[2] : f[1]);
    \\            f[0].add(phase==1 ? f[1] : f[2]);
    \\        } else f[0].add(f[1]);
    \\        return f[0];
    \\    }
    \\
    \\    // SM121 ordered profile for 2048 x 512 gated experts. Count is
    \\    // the whole expert group, including runs outside the current CTA.
    \\    // Each interval selects an observed accumulation order, independent
    \\    // of runtime library choices. Other widths use the serial entry.
    \\    __device__ Fragment ordered(unsigned in,unsigned descriptor) const {
    \\        // Reduction order can rotate between successive eight-row tiles
    \\        // within a group. Index phases relative to the expert, not the grid.
    \\        const unsigned count=descriptor&65535u, tile=descriptor>>16;
    \\        const unsigned phase24=tile%3, phase32=tile%4%3;
    \\        if(in==2048) {
    \\            if(count<=16) {
    \\                Fragment f={};
    \\                #pragma unroll 1
    \\                for(unsigned t=0;t<2048;t+=256) f.add(serial(t,t+256));
    \\                return f;
    \\            }
    \\            if(count<=64) return striped<3,8>(in);
    \\            if(count<=(Back?72:96)) return striped<4,4>(in,phase24);
    \\            if(count<=128) {
    \\                if constexpr(Back) {
    \\                    if(count<=80) return striped<3,8>(in);
    \\                    return striped<3,4>(in,phase32);
    \\                }
    \\                return striped<3,8>(in,phase32);
    \\            }
    \\            if(count<=160 || (!Back && count>=361 && count<=400)) return striped<2,2>(in);
    \\            if(!Back && count>=188 && count<=192) return striped<3,8>(in,phase32);
    \\        } else {
    \\            if(count>=17 && count<=24) return striped<4,4>(in,phase24);
    \\            if(count>=25 && count<=32) return striped<3,4>(in,phase32);
    \\            if(Back && count==60) {
    \\                const unsigned phase=(row&16) ? ((tile&1) ? 0 : 2) : tile&1;
    \\                return striped<3,4>(in,phase);
    \\            }
    \\            if(!Back && count>=73 && count<=80) return striped<2,2>(in);
    \\        }
    \\        return serial(0,in);
    \\    }
    \\};
    \\
    \\// A singleton is a matrix-vector product. Lanes visit contiguous strips
    \\// at a fixed pitch, then reduce in descending powers of two.
    \\template<bool Back,int Block,int Lanes>
    \\__device__ void vectorProduct(float *dst,const unsigned *src,Matrix w,unsigned row,unsigned in,unsigned out) {
    \\    const unsigned lane=threadIdx.x%Lanes;
    \\    const float factor=*w.outer;
    \\    // Each warp owns 16 outputs. In the transposed product a lane
    \\    // consumes its whole contiguous strip of output pairs so we only
    \\    // decode each packed byte once. Keep the original K order per lane.
    \\    constexpr int Width=Back ? 16/(32/Lanes) : 1;
    \\    const unsigned first=row+Width*(threadIdx.x%32/Lanes);
    \\    for(unsigned col=first;col<row+16;col+=Width*(32/Lanes)) {
    \\        float sums[Width]={};
    \\        #pragma unroll 1
    \\        for(unsigned base=lane*Block;base<in;base+=Block*Lanes) {
    \\            constexpr int Unroll=Back ? 1 : 4;
    \\            #pragma unroll Unroll
    \\            for(unsigned i=base;i<base+Block;++i) {
    \\                const float b=__uint_as_float((src[i/2]>>((i&1)*16))<<16);
    \\                if constexpr(Back) {
    \\                    #pragma unroll
    \\                    for(int j=0;j<Width;j+=2) {
    \\                        const unsigned packed=pair(w,i*out+col+j,factor);
    \\                        sums[j]=__fmaf_rn(__uint_as_float(packed<<16),b,sums[j]);
    \\                        sums[j+1]=__fmaf_rn(__uint_as_float(packed&0xffff0000u),b,sums[j+1]);
    \\                    }
    \\                } else {
    \\                    const unsigned packed=pair(w,col*in+(i&~1u),factor);
    \\                    const float a=__uint_as_float((packed>>((i&1)*16))<<16);
    \\                    sums[0]=__fmaf_rn(a,b,sums[0]);
    \\                }
    \\            }
    \\        }
    \\        #pragma unroll
    \\        for(int j=0;j<Width;++j) {
    \\            float sum=sums[j];
    \\            for(int offset=Lanes/2;offset;offset/=2)
    \\                sum=__fadd_rn(sum,__shfl_down_sync(0xffffffff,sum,offset,Lanes));
    \\            if(!lane) dst[col+j]=sum;
    \\        }
    \\    }
    \\}
    \\
    \\template<bool Back,bool Ordered>
    \\__device__ void product(float *dst, const unsigned *src, const Matrix *bank,
    \\                        const uint4 *runs, unsigned in, unsigned out) {
    \\    if(blockIdx.y>=runs[0].x) return;
    \\    const uint4 run=runs[blockIdx.y+1];
    \\    const unsigned row=16*(blockIdx.x*4+threadIdx.x/32);
    \\    if(row>=out) return;
    \\    const Matrix w=bank[run.x];
    \\    if constexpr(Ordered) {
    \\        if(run.w==1) {
    \\            dst+=run.y*out;
    \\            src+=run.y*in/2;
    \\            if constexpr(Back) {
    \\                if(in==2048) vectorProduct<true,64,16>(dst,src,w,row,in,out);
    \\                else vectorProduct<true,4,32>(dst,src,w,row,in,out);
    \\            } else {
    \\                if(in==2048) vectorProduct<false,1,32>(dst,src,w,row,in,out);
    \\                else vectorProduct<false,16,32>(dst,src,w,row,in,out);
    \\            }
    \\            return;
    \\        }
    \\    }
    \\    const unsigned lane=threadIdx.x%32, i=lane/4, j=lane%4*2;
    \\    const unsigned *x=src+((run.y+(i<run.z ? i : 0))*in+j)/2;
    \\    const Tile<Back> tile={w,x,row,Back ? out : in,i,j,*w.outer};
    \\    const Fragment f=Ordered ? tile.ordered(in,run.w) : tile.serial(0,in);
    \\    unsigned z=(run.y+j)*out+row+i;
    \\    if(j<run.z) {dst[z]=f.a;dst[z+8]=f.c;}
    \\    if(j+1<run.z) {dst[z+out]=f.b;dst[z+out+8]=f.d;}
    \\}
    \\}
    \\extern "C" __global__ void antfly_grouped_e2m1_bf16_to_f32_m16n8k16(
    \\    float *dst, const unsigned *src, const antfly_route_training::Matrix *bank,
    \\    const uint4 *runs, unsigned in, unsigned out, unsigned backward) {
    \\    if(backward) antfly_route_training::product<true,false>(dst,src,bank,runs,in,out);
    \\    else antfly_route_training::product<false,false>(dst,src,bank,runs,in,out);
    \\}
    \\extern "C" __global__ void antfly_grouped_e2m1_bf16_to_f32_m16n8k16_ordered(
    \\    float *dst, const unsigned *src, const antfly_route_training::Matrix *bank,
    \\    const uint4 *runs, unsigned in, unsigned out, unsigned backward) {
    \\    if(backward) antfly_route_training::product<true,true>(dst,src,bank,runs,in,out);
    \\    else antfly_route_training::product<false,true>(dst,src,bank,runs,in,out);
    \\}
    \\
;
