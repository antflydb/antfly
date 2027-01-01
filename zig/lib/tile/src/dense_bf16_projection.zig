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

//! Dense BF16 projection `input[rows, K] x weight[N, K]^T`, for Metal
//! (`projection.dense_bf16`).
//!
//! Six kernels compute the same product over BF16 activations and a
//! row-major weight with F32 accumulation; they differ in how many output
//! elements a SIMD group owns. The weight is BF16, or Q8_0 blocks decoded
//! through their F16 scale and rounded to BF16 before the multiply (`q8_0`
//! 1: the stored 34-byte blocks; 2: 136-byte tiles of four blocks with the
//! four scales first and the codes interleaved).
//!
//! | entry | schedule |
//! |-------|----------|
//! | `antfly_dense_bf16_projection_simd4` | one SIMD group per (row, column): lane-strided FMA chain and `simd_sum` |
//! | `antfly_dense_bf16_projection_reuse4` | one SIMD group per column and four rows, reusing each weight load; ragged final row group |
//! | `antfly_dense_bf16_projection_reuse4_full` | the same with all four rows present, so no per-row guard |
//! | `antfly_dense_bf16_projection_matrix16x32` | 16x32 output tile, 8x8 simdgroup matrices over depth 64 (or 16) |
//! | `antfly_dense_bf16_projection_matrix32x32` | 32x32 output tile over depth 32 (or 16), BF16 or either Q8_0 layout |
//! | `antfly_dense_bf16_projection_row_wide` | one row, two columns per SIMD group: eight-value lane loads into four-wide FMA chains and `simd_sum` (depth a multiple of 256) |
//!
//! `reduction_chunk` selects published reduction orders: 1 sums groups of
//! four contiguous products per lane and reduces lanes by a shuffle-down
//! tree; larger values make the 32x32 matrix tile add a completed
//! accumulator into a running total every `reduction_chunk` inputs.
//!
//! All kernels store through `antfly_dense_bf16_store`, which adds the
//! optional bias and writes F32 (with an optional `softcap * tanh(x /
//! softcap)`) or BF16, either row-major or split into column planes of a
//! fixed or listed width.
//!
//! CUDA has one schedule, `cuda_k16_source` (standalone image
//! `dense_bf16_projection_k16`): tensor-core tiles over BF16 activations and
//! the Q4_0 blocks of the weight, walking K sixteen inputs at a time with
//! F32 accumulation. A lane decodes the eight weights of its fragment
//! registers from four nibble bytes and the block scale (`float(q - 8) *
//! scale`, rounded to BF16 nearest-even) and issues the m16n8k16 products
//! directly, so nothing is staged and a short packet streams 4.5 bits a
//! weight. A warp owns `16 * row_tiles` rows by `8 * column_tiles` columns
//! and reuses each activation fragment across its column tiles and each
//! weight fragment across its row tiles. Every output is the same chain of
//! K16 products in K order as the staged Q4_0 BF16 tile
//! (`antfly_linear_q4_0_f32_tc_hmma_bf16`), so the sums are bit-identical
//! to it.
//!
//! | entry | warp tile | launch: grid, threads |
//! |-------|-----------|-----------------------|
//! | `antfly_dense_q4_0_bf16_projection_k16_m16n32` | 16 x 32 | ceil(ceil(N / 32) / 8), ceil(rows / 16); 256 |
//! | `antfly_dense_q4_0_bf16_projection_k16_m48n32` | 48 x 32 | ceil(ceil(N / 32) / 8), ceil(rows / 48); 256 |
//!
//! Buffers: `dst[rows, N]` F32; `input` BF16 with `K` columns, readable
//! through the last row tile (rows rounded up to the tile height). Block
//! `b = column * (K / 32) + k / 32` has its F16 scale at `scales + b *
//! scale_stride` and its sixteen nibble bytes at `nibbles + b *
//! nibble_stride` (GGUF blocks: both strides 18 and `nibbles = scales + 2`;
//! the split tensor-core layout: 2 and 16). `K` is a multiple of 32 and `N`
//! at least 32; a ragged last column tile recomputes the columns before it.

const std = @import("std");
const source_template = @import("source_template.zig");

/// The params record, the store, the one-row kernel and the four-row body.
/// Follows the first entry marker.
const metal_single_row_and_four_row_body =
    \\// native-program:entry antfly_dense_bf16_projection_simd4
    \\struct DenseBf16ProjectionParams {
    \\    uint rows, input_width, output_width, f32_output, has_bias, plane_width;
    \\    float softcap;
    \\    uint plane_count, plane_ends[6], reduction_chunk, q8_0;
    \\};
    \\
    \\inline void antfly_dense_bf16_store(
    \\    device uchar *output, device const bfloat *bias,
    \\    constant DenseBf16ProjectionParams &p, uint row, uint column, float dot
    \\) {
    \\    const uint plane = p.plane_width;
    \\    ulong index = plane == 0u ? ulong(row) * p.output_width + column
    \\        : (ulong(column / plane) * p.rows + row) * plane + column % plane;
    \\    if (p.plane_count != 0u) {
    \\        uint begin = 0u;
    \\        for (uint i = 0u; i < p.plane_count; ++i) {
    \\            const uint end = p.plane_ends[i];
    \\            if (column < end) {
    \\                index = ulong(begin) * p.rows + ulong(row) * (end - begin) + column - begin;
    \\                break;
    \\            }
    \\            begin = end;
    \\        }
    \\    }
    \\    const float value = p.has_bias ? dot + float(bias[column]) : dot;
    \\    if (p.f32_output)
    \\        reinterpret_cast<device float *>(output)[index] = p.softcap > 0.0f ? precise::tanh(value / p.softcap) * p.softcap : value;
    \\    else
    \\        reinterpret_cast<device bfloat *>(output)[index] = bfloat(value);
    \\}
    \\
    \\kernel void antfly_dense_bf16_projection_simd4(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const bfloat *weight [[buffer(1)]],
    \\    device uchar *output [[buffer(2)]],
    \\    device const bfloat *bias [[buffer(3)]],
    \\    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint simd_group [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    const uint column = group.x * 4u + simd_group;
    \\    if (column >= p.output_width) return;
    \\    const ulong a = ulong(group.y) * p.input_width;
    \\    const ulong b = ulong(column) * p.input_width;
    \\    float product = 0.0f;
    \\    if (p.q8_0) {
    \\        device const uchar *blocks = reinterpret_cast<device const uchar *>(weight) + b / 32u * 34u;
    \\        if (p.q8_0 == 2u) {
    \\            for (uint k = lane; k < p.input_width; k += 128u, blocks += 136u) {
    \\                const float4 scales = float4(*reinterpret_cast<device const half4 *>(blocks));
    \\                const char4 q = reinterpret_cast<device const char4 *>(blocks + 8u)[lane];
    \\                const float4 v = float4(bfloat4(float4(q) * scales));
    \\                product = fma(float(input[a+k]), v.x, product);
    \\                product = fma(float(input[a+k+32u]), v.y, product);
    \\                product = fma(float(input[a+k+64u]), v.z, product);
    \\                product = fma(float(input[a+k+96u]), v.w, product);
    \\            }
    \\        } else for (uint k = lane; k < p.input_width; k += 32u, blocks += 34u) {
    \\            const float scale = float(*reinterpret_cast<device const half *>(blocks));
    \\            const float value = float(bfloat(scale * float(as_type<char>(blocks[2u + lane]))));
    \\            product = fma(float(input[a + k]), value, product);
    \\        }
    \\        const float dot = simd_sum(product);
    \\        if (!lane) antfly_dense_bf16_store(output, bias, p, group.y, column, dot);
    \\        return;
    \\    }
    \\    if (p.reduction_chunk == 1u) {
    \\        for (uint k = lane * 4u; k < p.input_width; k += 128u) {
    \\            float block = 0.0f;
    \\            for (uint j = 0u; j < 4u; ++j) block = fma(float(input[a+k+j]), float(weight[b+k+j]), block);
    \\            product += block;
    \\        }
    \\        for (uint step = 1u; step < 32u; step *= 2u) product += simd_shuffle_down(product, step);
    \\        if (!lane) antfly_dense_bf16_store(output, bias, p, group.y, column, product);
    \\        return;
    \\    }
    \\    if (p.rows == 1u && !(p.input_width % 128u)) {
    \\        for (uint k = lane; k < p.input_width; k += 128u) {
    \\            #pragma unroll
    \\            for (uint j = 0u; j < 128u; j += 32u)
    \\                product = fma(float(input[a+k+j]), float(weight[b+k+j]), product);
    \\        }
    \\    } else {
    \\        for (uint k = lane; k < p.input_width; k += 32u)
    \\            product = fma(float(input[a + k]), float(weight[b + k]), product);
    \\    }
    \\    const float dot = simd_sum(product);
    \\    if (lane == 0u) antfly_dense_bf16_store(output, bias, p, group.y, column, dot);
    \\}
    \\
    \\template<bool complete>
    \\inline void antfly_dense_bf16_projection_four_rows(
    \\    device const bfloat *input, device const bfloat *weight,
    \\    device uchar *output, device const bfloat *bias,
    \\    constant DenseBf16ProjectionParams &p,
    \\    uint2 group, uint warp,
    \\    uint lane
    \\) {
    \\    const uint column = group.x * 4u + warp;
    \\    const uint first = group.y * 4u;
    \\    if (column >= p.output_width) return;
    \\    const uint count = complete ? 4u : min(4u, p.rows - first);
    \\    const device bfloat *a = input + ulong(first) * p.input_width;
    \\    const device bfloat *w = weight + ulong(column) * p.input_width;
    \\    float4 product = 0.0f;
    \\    uint k = lane;
    \\    if (complete || (count == 4u && p.output_width >= 256u)) {
    \\        // Keep each accumulator's FMA order while amortizing the loop
    \\        // branch across four SIMD-width steps.
    \\        const uint full_width = p.input_width & ~127u;
    \\        for (; k < full_width; k += 128u) {
    \\            #pragma unroll
    \\            for (uint step = 0u; step < 4u; ++step) {
    \\                const uint index = k + step * 32u;
    \\                const float b = float(w[index]);
    \\                #pragma unroll
    \\                for (uint i = 0u; i < 4u; ++i)
    \\                    product[i] = fma(float(a[ulong(i) * p.input_width + index]), b, product[i]);
    \\            }
    \\        }
    \\    }
    \\    for (; k < p.input_width; k += 32u) {
    \\        const float b = float(w[k]);
    \\        #pragma unroll
    \\        for (uint i = 0u; i < 4u; ++i)
    \\            if (i < count) product[i] = fma(float(a[ulong(i) * p.input_width + k]), b, product[i]);
    \\    }
    \\    #pragma unroll
    \\    for (uint i = 0u; i < 4u; ++i) {
    \\        if (i < count) {
    \\            const float dot = simd_sum(product[i]);
    \\            if (lane == 0u) antfly_dense_bf16_store(output, bias, p, first + i, column, dot);
    \\        }
    \\    }
    \\}
    \\
    \\
;

/// A four-row entry: `complete` is "true" when every row group is full.
const metal_four_row_entry =
    \\// native-program:entry {{name}}
    \\kernel void {{name}}(
    \\    device const bfloat *input [[buffer(0)]], device const bfloat *weight [[buffer(1)]],
    \\    device uchar *output [[buffer(2)]], device const bfloat *bias [[buffer(3)]],
    \\    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    \\    uint2 group [[threadgroup_position_in_grid]], uint warp [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    antfly_dense_bf16_projection_four_rows<{{complete}}>(input, weight, output, bias, p, group, warp, lane);
    \\}
    \\
    \\
;

/// The simdgroup-matrix tile body: `depth` inputs per step, `rows` x 32
/// outputs, optional chunked accumulation and Q8_0 weight decode.
const metal_matrix_tile_body =
    \\template<uint depth, uint rows, bool split_k = false, uint q8_0 = 0u>
    \\inline void antfly_dense_bf16_matrix_tile(
    \\    device const bfloat *input, device const bfloat *weight,
    \\    device uchar *output, device const bfloat *bias,
    \\    constant DenseBf16ProjectionParams &p, uint2 group, uint tid, uint warp,
    \\    threadgroup bfloat *activations, threadgroup bfloat *weights, threadgroup float *results
    \\) {
    \\    constexpr uint columns = 32u;
    \\    constexpr uint row_tiles = rows / 8u;
    \\    const uint row = group.y * rows;
    \\    const uint column = group.x * columns;
    \\    simdgroup_float8x8 accumulators[row_tiles];
    \\    #pragma unroll
    \\    for (uint m = 0; m < row_tiles; ++m)
    \\        accumulators[m] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    simdgroup_float8x8 totals[row_tiles];
    \\    if (split_k) for (uint m = 0; m < row_tiles; ++m) totals[m] = make_filled_simdgroup_matrix<float, 8>(0);
    \\    uint chunk_end = p.reduction_chunk;
    \\    for (uint start = 0; start < p.input_width; start += depth) {
    \\        #pragma unroll
    \\        for (uint index = tid * 4u; index < rows * depth; index += 128u * 4u) {
    \\            const uint r = row + index / depth;
    \\            const ulong offset = ulong(r) * p.input_width + start + index % depth;
    \\            reinterpret_cast<threadgroup bfloat4 *>(activations)[index / 4u] =
    \\                r < p.rows ? *reinterpret_cast<const device bfloat4 *>(input + offset) : bfloat4(0);
    \\        }
    \\        #pragma unroll
    \\        for (uint index = tid * 4u; index < columns * depth; index += 128u * 4u) {
    \\            const uint c = column + index / depth;
    \\            const ulong offset = ulong(c) * p.input_width + start + index % depth;
    \\            bfloat4 values(0);
    \\            if (c < p.output_width) {
    \\                if (q8_0 == 2u) {
    \\                    device const uchar *tile = reinterpret_cast<device const uchar *>(weight) + offset / 128u * 136u;
    \\                    const uint block = (offset % 128u) / 32u;
    \\                    const float scale = float(reinterpret_cast<device const half *>(tile)[block]);
    \\                    device const char *q = reinterpret_cast<device const char *>(tile + 8u) + (offset % 32u) * 4u + block;
    \\                    values = bfloat4(float4(q[0], q[4], q[8], q[12]) * scale);
    \\                } else if (q8_0 == 1u) {
    \\                    device const uchar *block = reinterpret_cast<device const uchar *>(weight) + offset / 32u * 34u;
    \\                    const float scale = float(*reinterpret_cast<device const half *>(block));
    \\                    const device char *q = reinterpret_cast<device const char *>(block + 2u + offset % 32u);
    \\                    values = bfloat4(float4(q[0], q[1], q[2], q[3]) * scale);
    \\                } else values = *reinterpret_cast<const device bfloat4 *>(weight + offset);
    \\            }
    \\            reinterpret_cast<threadgroup bfloat4 *>(weights)[index / 4u] = values;
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        #pragma unroll
    \\        for (uint k = 0; k < depth; k += 8u) {
    \\            simdgroup_matrix<bfloat, 8, 8> right;
    \\            simdgroup_load(right, weights + warp * 8u * depth + k, depth, ulong2(0), true);
    \\            #pragma unroll
    \\            for (uint m = 0; m < row_tiles; ++m) {
    \\                simdgroup_matrix<bfloat, 8, 8> left;
    \\                simdgroup_load(left, activations + m * 8u * depth + k, depth);
    \\                simdgroup_multiply_accumulate(accumulators[m], left, right, accumulators[m]);
    \\            }
    \\        }
    \\        if (split_k && (start + depth == chunk_end || start + depth == p.input_width)) {
    \\            for (uint m = 0; m < row_tiles; ++m) {
    \\                totals[m].thread_elements()[0] += accumulators[m].thread_elements()[0];
    \\                totals[m].thread_elements()[1] += accumulators[m].thread_elements()[1];
    \\                accumulators[m] = make_filled_simdgroup_matrix<float, 8>(0);
    \\            }
    \\            chunk_end += p.reduction_chunk;
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    if (split_k) for (uint m = 0; m < row_tiles; ++m) accumulators[m] = totals[m];
    \\    #pragma unroll
    \\    for (uint m = 0; m < row_tiles; ++m)
    \\        simdgroup_store(accumulators[m], results + m * 8u * columns + warp * 8u, columns);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint index = tid; index < rows * columns; index += 128u) {
    \\        const uint r = row + index / columns;
    \\        const uint c = column + index % columns;
    \\        if (r < p.rows && c < p.output_width)
    \\            antfly_dense_bf16_store(output, bias, p, r, c, results[index]);
    \\    }
    \\}
    \\
    \\
;

/// Entry marker and signature shared by the matrix-tile kernels.
const metal_matrix_entry_head =
    \\// native-program:entry {{name}}
    \\kernel void {{name}}(
    \\    device const bfloat *input [[buffer(0)]], device const bfloat *weight [[buffer(1)]],
    \\    device uchar *output [[buffer(2)]], device const bfloat *bias [[buffer(3)]],
    \\    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    \\    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    \\    uint warp [[simdgroup_index_in_threadgroup]]
    \\) {
    \\
;

const metal_matrix16x32_body =
    \\    alignas(8) threadgroup bfloat activations[16 * 64];
    \\    alignas(8) threadgroup bfloat weights[32 * 64];
    \\    threadgroup float results[16 * 32];
    \\    if (p.input_width == 16u)
    \\        antfly_dense_bf16_matrix_tile<16u, 16u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    \\    else
    \\        antfly_dense_bf16_matrix_tile<64u, 16u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    \\}
    \\
    \\
;

const metal_matrix32x32_body =
    \\    alignas(8) threadgroup bfloat activations[32 * 32];
    \\    alignas(8) threadgroup bfloat weights[32 * 32];
    \\    threadgroup float results[32 * 32];
    \\    if (p.q8_0 == 2u)
    \\        antfly_dense_bf16_matrix_tile<32u, 32u, false, 2u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    \\    else if (p.q8_0 == 1u)
    \\        antfly_dense_bf16_matrix_tile<32u, 32u, false, 1u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    \\    else if (p.input_width == 16u)
    \\        antfly_dense_bf16_matrix_tile<16u, 32u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    \\    else if (p.reduction_chunk > 1u)
    \\        antfly_dense_bf16_matrix_tile<32u, 32u, true>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    \\    else
    \\        antfly_dense_bf16_matrix_tile<32u, 32u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    \\}
    \\
;

/// The Metal family (`projection.dense_bf16`).
pub const metal_source = metal_single_row_and_four_row_body ++
    source_template.render(metal_four_row_entry, .{ .name = "antfly_dense_bf16_projection_reuse4", .complete = "false" }) ++
    source_template.render(metal_four_row_entry, .{ .name = "antfly_dense_bf16_projection_reuse4_full", .complete = "true" }) ++
    metal_matrix_tile_body ++
    source_template.render(metal_matrix_entry_head, .{ .name = "antfly_dense_bf16_projection_matrix16x32" }) ++ metal_matrix16x32_body ++
    source_template.render(metal_matrix_entry_head, .{ .name = "antfly_dense_bf16_projection_matrix32x32" }) ++ metal_matrix32x32_body ++
    metal_row_wide_entry;

/// One input row against a BF16 weight whose depth is a multiple of 256.
/// A SIMD group owns two adjacent columns. Each lane loads eight contiguous
/// BF16 values of the input and of each weight row per 256-value step into
/// four-wide FP32 accumulators, then the lanes reduce with `simd_sum`.
const metal_row_wide_entry =
    \\// native-program:entry antfly_dense_bf16_projection_row_wide
    \\kernel void antfly_dense_bf16_projection_row_wide(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const bfloat *weight [[buffer(1)]],
    \\    device uchar *output [[buffer(2)]],
    \\    device const bfloat *bias [[buffer(3)]],
    \\    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint simd_group [[simdgroup_index_in_threadgroup]],
    \\    uint lane [[thread_index_in_simdgroup]]
    \\) {
    \\    const uint column = (group.x * 4u + simd_group) * 2u;
    \\    if (column >= p.output_width) return;
    \\    const bool second = column + 1u < p.output_width;
    \\    const uint quads = p.input_width / 4u;
    \\    const device bfloat4 *x = reinterpret_cast<const device bfloat4 *>(input + ulong(group.y) * p.input_width);
    \\    const device bfloat4 *w0 = reinterpret_cast<const device bfloat4 *>(weight + ulong(column) * p.input_width);
    \\    const device bfloat4 *w1 = second ? w0 + quads : w0;
    \\    float4 first_sum = 0.0f, second_sum = 0.0f;
    \\    for (uint k = lane * 2u; k < quads; k += 64u) {
    \\        const float4 a0 = float4(x[k]), a1 = float4(x[k + 1u]);
    \\        first_sum = fma(a0, float4(w0[k]), first_sum);
    \\        second_sum = fma(a0, float4(w1[k]), second_sum);
    \\        first_sum = fma(a1, float4(w0[k + 1u]), first_sum);
    \\        second_sum = fma(a1, float4(w1[k + 1u]), second_sum);
    \\    }
    \\    const float first_dot = simd_sum((first_sum.x + first_sum.y) + (first_sum.z + first_sum.w));
    \\    const float second_dot = simd_sum((second_sum.x + second_sum.y) + (second_sum.z + second_sum.w));
    \\    if (lane == 0u) {
    \\        antfly_dense_bf16_store(output, bias, p, group.y, column, first_dot);
    \\        if (second) antfly_dense_bf16_store(output, bias, p, group.y, column + 1u, second_dot);
    \\    }
    \\}
    \\
;

/// One CUDA K16 entry: a warp's tile in 16-row and 8-column units, and the
/// warps of a block.
pub const K16Tile = struct {
    name: []const u8,
    row_tiles: u32,
    column_tiles: u32,
    warps: u32,

    pub fn rows(self: K16Tile) u32 {
        return 16 * self.row_tiles;
    }
    pub fn columns(self: K16Tile) u32 {
        return 8 * self.column_tiles;
    }
    pub fn threads(self: K16Tile) u32 {
        return 32 * self.warps;
    }
};

pub const cuda_k16_tiles = [_]K16Tile{
    .{ .name = "antfly_dense_q4_0_bf16_projection_k16_m16n32", .row_tiles = 1, .column_tiles = 4, .warps = 8 },
    .{ .name = "antfly_dense_q4_0_bf16_projection_k16_m48n32", .row_tiles = 3, .column_tiles = 4, .warps = 8 },
};

const cuda_k16_body =
    \\#include <cuda_bf16.h>
    \\#include <cuda_fp16.h>
    \\
    \\// One m16n8k16 BF16 product into F32 accumulators.
    \\static __device__ __forceinline__ void antfly_dense_bf16_mma16x8x16(float (&acc)[4], const unsigned (&a)[4], unsigned b0, unsigned b1) {
    \\    float d0, d1, d2, d3;
    \\    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
    \\                 "{%0,%1,%2,%3},{%4,%5,%6,%7},{%8,%9},{%10,%11,%12,%13};"
    \\                 : "=f"(d0), "=f"(d1), "=f"(d2), "=f"(d3)
    \\                 : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b0), "r"(b1), "f"(acc[0]), "f"(acc[1]), "f"(acc[2]), "f"(acc[3]));
    \\    acc[0] = d0;
    \\    acc[1] = d1;
    \\    acc[2] = d2;
    \\    acc[3] = d3;
    \\}
    \\
    \\// Two decoded weights as one fragment register: the low element first.
    \\// Finite products round to nearest even, as the mirror's values do.
    \\static __device__ __forceinline__ unsigned antfly_dense_q4_0_bf16_pair(unsigned first, unsigned second, float scale) {
    \\    const unsigned lo = __float_as_uint((float)((int)first - 8) * scale), hi = __float_as_uint((float)((int)second - 8) * scale);
    \\    return ((lo + 0x7fffu + ((lo >> 16) & 1u)) >> 16) | ((hi + 0x7fffu + ((hi >> 16) & 1u)) & 0xffff0000u);
    \\}
    \\
    \\// A warp owns 16R rows by 8C columns and walks K one Q4_0 block (two K16
    \\// steps) at a time. Lane (n, s) = (lane / 4, lane % 4) holds column n of a
    \\// fragment and inputs 2s, 2s + 1, 2s + 8 and 2s + 9 of a step.
    \\template <unsigned R, unsigned C>
    \\static __device__ __forceinline__ void antfly_dense_q4_0_bf16_k16_tile(
    \\    float *dst, const __nv_bfloat16 *input, const unsigned char *scales, const unsigned char *nibbles,
    \\    unsigned scale_stride, unsigned nibble_stride, unsigned rows, unsigned in_dim, unsigned out_dim) {
    \\    const unsigned warp = threadIdx.x >> 5, lane = threadIdx.x & 31, n = lane >> 2, s = lane & 3;
    \\    const unsigned row0 = blockIdx.y * 16 * R, blocks = in_dim / 32;
    \\    unsigned col0 = (blockIdx.x * (blockDim.x >> 5) + warp) * 8 * C;
    \\    if (col0 >= out_dim) return;
    \\    // A ragged last column tile recomputes columns its neighbour also owns.
    \\    if (col0 + 8 * C > out_dim) col0 = out_dim - 8 * C;
    \\    float acc[R][C][4] = {};
    \\    const unsigned *xa = reinterpret_cast<const unsigned *>(input + (size_t)(row0 + n) * in_dim) + s;
    \\    const size_t upper = (size_t)4 * in_dim;
    \\    for (unsigned kb = 0; kb < blocks; ++kb) {
    \\        unsigned a[R][2][4];
    \\#pragma unroll
    \\        for (unsigned r = 0; r < R; ++r) {
    \\            const unsigned *x = xa + (size_t)r * upper * 2 + kb * 16;
    \\#pragma unroll
    \\            for (unsigned step = 0; step < 2; ++step) {
    \\                a[r][step][0] = x[step * 8];
    \\                a[r][step][1] = x[upper + step * 8];
    \\                a[r][step][2] = x[step * 8 + 4];
    \\                a[r][step][3] = x[upper + step * 8 + 4];
    \\            }
    \\        }
    \\#pragma unroll
    \\        for (unsigned c = 0; c < C; ++c) {
    \\            const size_t block = (size_t)(col0 + c * 8 + n) * blocks + kb;
    \\            const float scale = __half2float(*reinterpret_cast<const __half *>(scales + block * scale_stride));
    \\            const unsigned short *q = reinterpret_cast<const unsigned short *>(nibbles + block * nibble_stride) + s;
    \\            const unsigned q0 = q[0], q1 = q[4];
    \\            const unsigned b[2][2] = {
    \\                { antfly_dense_q4_0_bf16_pair(q0 & 15u, (q0 >> 8) & 15u, scale), antfly_dense_q4_0_bf16_pair(q1 & 15u, (q1 >> 8) & 15u, scale) },
    \\                { antfly_dense_q4_0_bf16_pair((q0 >> 4) & 15u, q0 >> 12, scale), antfly_dense_q4_0_bf16_pair((q1 >> 4) & 15u, q1 >> 12, scale) },
    \\            };
    \\#pragma unroll
    \\            for (unsigned step = 0; step < 2; ++step)
    \\#pragma unroll
    \\                for (unsigned r = 0; r < R; ++r) antfly_dense_bf16_mma16x8x16(acc[r][c], a[r][step], b[step][0], b[step][1]);
    \\        }
    \\    }
    \\#pragma unroll
    \\    for (unsigned r = 0; r < R; ++r)
    \\#pragma unroll
    \\        for (unsigned half = 0; half < 2; ++half) {
    \\            const unsigned row = row0 + r * 16 + half * 8 + n;
    \\            if (row >= rows) continue;
    \\#pragma unroll
    \\            for (unsigned c = 0; c < C; ++c) {
    \\                float *out = dst + (size_t)row * out_dim + col0 + c * 8 + 2 * s;
    \\                out[0] = acc[r][c][half * 2];
    \\                out[1] = acc[r][c][half * 2 + 1];
    \\            }
    \\        }
    \\}
    \\
;

const cuda_k16_entry =
    \\extern "C" __global__ void {{name}}(
    \\    float *dst, const __nv_bfloat16 *input, const unsigned char *scales, const unsigned char *nibbles,
    \\    unsigned scale_stride, unsigned nibble_stride, unsigned rows, unsigned in_dim, unsigned out_dim) {
    \\    antfly_dense_q4_0_bf16_k16_tile<{{row_tiles}}, {{column_tiles}}>(dst, input, scales, nibbles, scale_stride, nibble_stride, rows, in_dim, out_dim);
    \\}
    \\
;

/// The CUDA K16 tiles (standalone image `dense_bf16_projection_k16`).
pub const cuda_k16_source = blk: {
    var text: []const u8 = cuda_k16_body;
    for (cuda_k16_tiles) |tile| text = text ++ source_template.render(cuda_k16_entry, .{
        .name = tile.name,
        .row_tiles = std.fmt.comptimePrint("{d}", .{tile.row_tiles}),
        .column_tiles = std.fmt.comptimePrint("{d}", .{tile.column_tiles}),
    });
    break :blk text;
};

test "dense bf16 projection CUDA source carries both K16 tiles" {
    inline for (cuda_k16_tiles) |tile| {
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_k16_source, "__global__ void " ++ tile.name ++ "("));
        try std.testing.expect(tile.threads() <= 256);
        try std.testing.expectEqual(@as(u32, 32), tile.columns());
    }
    try std.testing.expectEqual(cuda_k16_tiles.len, std.mem.count(u8, cuda_k16_source, "extern \"C\" __global__ void "));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, cuda_k16_source, "antfly_dense_q4_0_bf16_k16_tile("));
    try std.testing.expect(std.mem.indexOf(u8, cuda_k16_source, "antfly_dense_q4_0_bf16_k16_tile<3, 4>(") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda_k16_source, "{{") == null);
    try std.testing.expect(std.mem.endsWith(u8, cuda_k16_source, "}\n"));
}

test "dense bf16 projection Metal source carries its six schedules in order" {
    const entries = [_][]const u8{
        "antfly_dense_bf16_projection_simd4",
        "antfly_dense_bf16_projection_reuse4",
        "antfly_dense_bf16_projection_reuse4_full",
        "antfly_dense_bf16_projection_matrix16x32",
        "antfly_dense_bf16_projection_matrix32x32",
        "antfly_dense_bf16_projection_row_wide",
    };
    var cursor: usize = 0;
    inline for (entries) |name| {
        const marker = "// native-program:entry " ++ name ++ "\n";
        cursor = (std.mem.indexOfPos(u8, metal_source, cursor, marker) orelse return error.MissingEntry) + marker.len;
        const kernel = "kernel void " ++ name ++ "(";
        cursor = (std.mem.indexOfPos(u8, metal_source, cursor, kernel) orelse return error.MissingKernel) + kernel.len;
    }
    try std.testing.expectEqual(entries.len, std.mem.count(u8, metal_source, "// native-program:entry "));
    try std.testing.expect(std.mem.startsWith(u8, metal_source, "// native-program:entry "));
    try std.testing.expect(std.mem.endsWith(u8, metal_source, "}\n"));
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "antfly_dense_bf16_projection_four_rows<false>(") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "antfly_dense_bf16_projection_four_rows<true>(") != null);
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, "inline void antfly_dense_bf16_matrix_tile("));
    try std.testing.expect(std.mem.indexOf(u8, metal_source, "{{") == null);
}
