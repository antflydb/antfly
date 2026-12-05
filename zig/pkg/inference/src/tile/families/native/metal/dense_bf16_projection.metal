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

// native-program:entry antfly_dense_bf16_projection_simd4
struct DenseBf16ProjectionParams {
    uint rows, input_width, output_width, f32_output, has_bias, plane_width;
    float softcap;
    uint plane_count, plane_ends[6], reduction_chunk, q8_0;
};

inline void antfly_dense_bf16_store(
    device uchar *output, device const bfloat *bias,
    constant DenseBf16ProjectionParams &p, uint row, uint column, float dot
) {
    const uint plane = p.plane_width;
    ulong index = plane == 0u ? ulong(row) * p.output_width + column
        : (ulong(column / plane) * p.rows + row) * plane + column % plane;
    if (p.plane_count != 0u) {
        uint begin = 0u;
        for (uint i = 0u; i < p.plane_count; ++i) {
            const uint end = p.plane_ends[i];
            if (column < end) {
                index = ulong(begin) * p.rows + ulong(row) * (end - begin) + column - begin;
                break;
            }
            begin = end;
        }
    }
    const float value = p.has_bias ? dot + float(bias[column]) : dot;
    if (p.f32_output)
        reinterpret_cast<device float *>(output)[index] = p.softcap > 0.0f ? precise::tanh(value / p.softcap) * p.softcap : value;
    else
        reinterpret_cast<device bfloat *>(output)[index] = bfloat(value);
}

kernel void antfly_dense_bf16_projection_simd4(
    device const bfloat *input [[buffer(0)]],
    device const bfloat *weight [[buffer(1)]],
    device uchar *output [[buffer(2)]],
    device const bfloat *bias [[buffer(3)]],
    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    uint2 group [[threadgroup_position_in_grid]],
    uint simd_group [[simdgroup_index_in_threadgroup]],
    uint lane [[thread_index_in_simdgroup]]
) {
    const uint column = group.x * 4u + simd_group;
    if (column >= p.output_width) return;
    const ulong a = ulong(group.y) * p.input_width;
    const ulong b = ulong(column) * p.input_width;
    float product = 0.0f;
    if (p.q8_0) {
        device const uchar *blocks = reinterpret_cast<device const uchar *>(weight) + b / 32u * 34u;
        if (p.q8_0 == 2u) {
            for (uint k = lane; k < p.input_width; k += 128u, blocks += 136u) {
                const float4 scales = float4(*reinterpret_cast<device const half4 *>(blocks));
                const char4 q = reinterpret_cast<device const char4 *>(blocks + 8u)[lane];
                const float4 v = float4(bfloat4(float4(q) * scales));
                product = fma(float(input[a+k]), v.x, product);
                product = fma(float(input[a+k+32u]), v.y, product);
                product = fma(float(input[a+k+64u]), v.z, product);
                product = fma(float(input[a+k+96u]), v.w, product);
            }
        } else for (uint k = lane; k < p.input_width; k += 32u, blocks += 34u) {
            const float scale = float(*reinterpret_cast<device const half *>(blocks));
            const float value = float(bfloat(scale * float(as_type<char>(blocks[2u + lane]))));
            product = fma(float(input[a + k]), value, product);
        }
        const float dot = simd_sum(product);
        if (!lane) antfly_dense_bf16_store(output, bias, p, group.y, column, dot);
        return;
    }
    if (p.reduction_chunk == 1u) {
        for (uint k = lane * 4u; k < p.input_width; k += 128u) {
            float block = 0.0f;
            for (uint j = 0u; j < 4u; ++j) block = fma(float(input[a+k+j]), float(weight[b+k+j]), block);
            product += block;
        }
        for (uint step = 1u; step < 32u; step *= 2u) product += simd_shuffle_down(product, step);
        if (!lane) antfly_dense_bf16_store(output, bias, p, group.y, column, product);
        return;
    }
    if (p.rows == 1u && !(p.input_width % 128u)) {
        for (uint k = lane; k < p.input_width; k += 128u) {
            #pragma unroll
            for (uint j = 0u; j < 128u; j += 32u)
                product = fma(float(input[a+k+j]), float(weight[b+k+j]), product);
        }
    } else {
        for (uint k = lane; k < p.input_width; k += 32u)
            product = fma(float(input[a + k]), float(weight[b + k]), product);
    }
    const float dot = simd_sum(product);
    if (lane == 0u) antfly_dense_bf16_store(output, bias, p, group.y, column, dot);
}

template<bool complete>
inline void antfly_dense_bf16_projection_four_rows(
    device const bfloat *input, device const bfloat *weight,
    device uchar *output, device const bfloat *bias,
    constant DenseBf16ProjectionParams &p,
    uint2 group, uint warp,
    uint lane
) {
    const uint column = group.x * 4u + warp;
    const uint first = group.y * 4u;
    if (column >= p.output_width) return;
    const uint count = complete ? 4u : min(4u, p.rows - first);
    const device bfloat *a = input + ulong(first) * p.input_width;
    const device bfloat *w = weight + ulong(column) * p.input_width;
    float4 product = 0.0f;
    uint k = lane;
    if (complete || (count == 4u && p.output_width >= 256u)) {
        // Keep each accumulator's FMA order while amortizing the loop
        // branch across four SIMD-width steps.
        const uint full_width = p.input_width & ~127u;
        for (; k < full_width; k += 128u) {
            #pragma unroll
            for (uint step = 0u; step < 4u; ++step) {
                const uint index = k + step * 32u;
                const float b = float(w[index]);
                #pragma unroll
                for (uint i = 0u; i < 4u; ++i)
                    product[i] = fma(float(a[ulong(i) * p.input_width + index]), b, product[i]);
            }
        }
    }
    for (; k < p.input_width; k += 32u) {
        const float b = float(w[k]);
        #pragma unroll
        for (uint i = 0u; i < 4u; ++i)
            if (i < count) product[i] = fma(float(a[ulong(i) * p.input_width + k]), b, product[i]);
    }
    #pragma unroll
    for (uint i = 0u; i < 4u; ++i) {
        if (i < count) {
            const float dot = simd_sum(product[i]);
            if (lane == 0u) antfly_dense_bf16_store(output, bias, p, first + i, column, dot);
        }
    }
}

// native-program:entry antfly_dense_bf16_projection_reuse4
kernel void antfly_dense_bf16_projection_reuse4(
    device const bfloat *input [[buffer(0)]], device const bfloat *weight [[buffer(1)]],
    device uchar *output [[buffer(2)]], device const bfloat *bias [[buffer(3)]],
    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    uint2 group [[threadgroup_position_in_grid]], uint warp [[simdgroup_index_in_threadgroup]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_dense_bf16_projection_four_rows<false>(input, weight, output, bias, p, group, warp, lane);
}

// native-program:entry antfly_dense_bf16_projection_reuse4_full
kernel void antfly_dense_bf16_projection_reuse4_full(
    device const bfloat *input [[buffer(0)]], device const bfloat *weight [[buffer(1)]],
    device uchar *output [[buffer(2)]], device const bfloat *bias [[buffer(3)]],
    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    uint2 group [[threadgroup_position_in_grid]], uint warp [[simdgroup_index_in_threadgroup]],
    uint lane [[thread_index_in_simdgroup]]
) {
    antfly_dense_bf16_projection_four_rows<true>(input, weight, output, bias, p, group, warp, lane);
}

template<uint depth, uint rows, bool split_k = false, uint q8_0 = 0u>
inline void antfly_dense_bf16_matrix_tile(
    device const bfloat *input, device const bfloat *weight,
    device uchar *output, device const bfloat *bias,
    constant DenseBf16ProjectionParams &p, uint2 group, uint tid, uint warp,
    threadgroup bfloat *activations, threadgroup bfloat *weights, threadgroup float *results
) {
    constexpr uint columns = 32u;
    constexpr uint row_tiles = rows / 8u;
    const uint row = group.y * rows;
    const uint column = group.x * columns;
    simdgroup_float8x8 accumulators[row_tiles];
    #pragma unroll
    for (uint m = 0; m < row_tiles; ++m)
        accumulators[m] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    simdgroup_float8x8 totals[row_tiles];
    if (split_k) for (uint m = 0; m < row_tiles; ++m) totals[m] = make_filled_simdgroup_matrix<float, 8>(0);
    uint chunk_end = p.reduction_chunk;
    for (uint start = 0; start < p.input_width; start += depth) {
        #pragma unroll
        for (uint index = tid * 4u; index < rows * depth; index += 128u * 4u) {
            const uint r = row + index / depth;
            const ulong offset = ulong(r) * p.input_width + start + index % depth;
            reinterpret_cast<threadgroup bfloat4 *>(activations)[index / 4u] =
                r < p.rows ? *reinterpret_cast<const device bfloat4 *>(input + offset) : bfloat4(0);
        }
        #pragma unroll
        for (uint index = tid * 4u; index < columns * depth; index += 128u * 4u) {
            const uint c = column + index / depth;
            const ulong offset = ulong(c) * p.input_width + start + index % depth;
            bfloat4 values(0);
            if (c < p.output_width) {
                if (q8_0 == 2u) {
                    device const uchar *tile = reinterpret_cast<device const uchar *>(weight) + offset / 128u * 136u;
                    const uint block = (offset % 128u) / 32u;
                    const float scale = float(reinterpret_cast<device const half *>(tile)[block]);
                    device const char *q = reinterpret_cast<device const char *>(tile + 8u) + (offset % 32u) * 4u + block;
                    values = bfloat4(float4(q[0], q[4], q[8], q[12]) * scale);
                } else if (q8_0 == 1u) {
                    device const uchar *block = reinterpret_cast<device const uchar *>(weight) + offset / 32u * 34u;
                    const float scale = float(*reinterpret_cast<device const half *>(block));
                    const device char *q = reinterpret_cast<device const char *>(block + 2u + offset % 32u);
                    values = bfloat4(float4(q[0], q[1], q[2], q[3]) * scale);
                } else values = *reinterpret_cast<const device bfloat4 *>(weight + offset);
            }
            reinterpret_cast<threadgroup bfloat4 *>(weights)[index / 4u] = values;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
        #pragma unroll
        for (uint k = 0; k < depth; k += 8u) {
            simdgroup_matrix<bfloat, 8, 8> right;
            simdgroup_load(right, weights + warp * 8u * depth + k, depth, ulong2(0), true);
            #pragma unroll
            for (uint m = 0; m < row_tiles; ++m) {
                simdgroup_matrix<bfloat, 8, 8> left;
                simdgroup_load(left, activations + m * 8u * depth + k, depth);
                simdgroup_multiply_accumulate(accumulators[m], left, right, accumulators[m]);
            }
        }
        if (split_k && (start + depth == chunk_end || start + depth == p.input_width)) {
            for (uint m = 0; m < row_tiles; ++m) {
                totals[m].thread_elements()[0] += accumulators[m].thread_elements()[0];
                totals[m].thread_elements()[1] += accumulators[m].thread_elements()[1];
                accumulators[m] = make_filled_simdgroup_matrix<float, 8>(0);
            }
            chunk_end += p.reduction_chunk;
        }
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    if (split_k) for (uint m = 0; m < row_tiles; ++m) accumulators[m] = totals[m];
    #pragma unroll
    for (uint m = 0; m < row_tiles; ++m)
        simdgroup_store(accumulators[m], results + m * 8u * columns + warp * 8u, columns);
    threadgroup_barrier(mem_flags::mem_threadgroup);
    for (uint index = tid; index < rows * columns; index += 128u) {
        const uint r = row + index / columns;
        const uint c = column + index % columns;
        if (r < p.rows && c < p.output_width)
            antfly_dense_bf16_store(output, bias, p, r, c, results[index]);
    }
}

// native-program:entry antfly_dense_bf16_projection_matrix16x32
kernel void antfly_dense_bf16_projection_matrix16x32(
    device const bfloat *input [[buffer(0)]], device const bfloat *weight [[buffer(1)]],
    device uchar *output [[buffer(2)]], device const bfloat *bias [[buffer(3)]],
    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    uint warp [[simdgroup_index_in_threadgroup]]
) {
    alignas(8) threadgroup bfloat activations[16 * 64];
    alignas(8) threadgroup bfloat weights[32 * 64];
    threadgroup float results[16 * 32];
    if (p.input_width == 16u)
        antfly_dense_bf16_matrix_tile<16u, 16u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    else
        antfly_dense_bf16_matrix_tile<64u, 16u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
}

// native-program:entry antfly_dense_bf16_projection_matrix32x32
kernel void antfly_dense_bf16_projection_matrix32x32(
    device const bfloat *input [[buffer(0)]], device const bfloat *weight [[buffer(1)]],
    device uchar *output [[buffer(2)]], device const bfloat *bias [[buffer(3)]],
    constant DenseBf16ProjectionParams &p [[buffer(4)]],
    uint2 group [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]],
    uint warp [[simdgroup_index_in_threadgroup]]
) {
    alignas(8) threadgroup bfloat activations[32 * 32];
    alignas(8) threadgroup bfloat weights[32 * 32];
    threadgroup float results[32 * 32];
    if (p.q8_0 == 2u)
        antfly_dense_bf16_matrix_tile<32u, 32u, false, 2u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    else if (p.q8_0 == 1u)
        antfly_dense_bf16_matrix_tile<32u, 32u, false, 1u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    else if (p.input_width == 16u)
        antfly_dense_bf16_matrix_tile<16u, 32u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    else if (p.reduction_chunk > 1u)
        antfly_dense_bf16_matrix_tile<32u, 32u, true>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
    else
        antfly_dense_bf16_matrix_tile<32u, 32u>(input, weight, output, bias, p, group, tid, warp, activations, weights, results);
}
