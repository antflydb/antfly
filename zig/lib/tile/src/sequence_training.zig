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

//! Sequence training forward and adjoint kernels, for Metal
//! (`sequence.training`).
//!
//! One `TrainingShape` record parameterizes every kernel; `flags` selects
//! forward or a particular adjoint, whether the destination is assigned or
//! accumulated, and where a value is published as BF16. Matrices are
//! row-major with explicit transpose flags, cotangents accumulate in F32,
//! and frozen BF16 operands stay packed in reverse mode.
//! `antfly_training_publish_bf16` rounds to BF16 in integer arithmetic so a
//! contracted multiply-add cannot move a result across a rounding midpoint.
//!
//! | entry | operation |
//! |-------|-----------|
//! | `antfly_training_copy_rows` | contiguous span of each row: forward copy, reverse add into the input cotangent |
//! | `antfly_training_fill_zero` | clear an F32 buffer |
//! | `antfly_training_matrix_product` | `A[M,K] B[K,N]` and its adjoints, with flag-selected chained reduction orders |
//! | `antfly_training_pairwise` | add, multiply, and multiply by `sigmoid(b)`, `tanh(b)` or `1 - tanh(b)`, with either input adjoint |
//! | `antfly_training_row_norm` | row RMS normalization and its adjoint, optional scales, clip and BF16 publication |
//! | `antfly_training_softmax` | row softmax and its adjoint |
//! | `antfly_training_weighted_rows` | weighted row combination and its adjoints |
//! | `antfly_training_causal_taps` | four-tap causal convolution with static or dynamic taps, and its adjoints |
//! | `antfly_training_relative_gqa_scores` | causal grouped-query attention scores with a learned sink column and relative bias |
//! | `antfly_training_gqa_context` | attention context `prob x value` and its adjoints |
//! | `antfly_routed_block_scaled_input_vjp_f32` | input cotangent through a routed block-scaled weight, decoded as the forward decodes it |
//! | `antfly_routed_capped_gate_vjp` | adjoint of the routed capped gate |
//! | `antfly_selected_log_sigmoid_vjp` | adjoint of the log-sigmoid over selected ids |
//! | `antfly_training_reduce_repeats` | sum of the rows repeated from one upstream row |
//! | `antfly_adam_interpolated_moments_f32` | Adam step with interpolated first moment (0.9), second moment 0.999, epsilon 1e-8; clears the gradient |
//!
//! Where a forward kernel has a published reduction order, its adjoint
//! reduces in that same order. The row norm takes the two head reduction
//! trees from `head_norm.zig` (`metal_published_sums`, the unsquared form of
//! the forward factor's trees), and the hidden-width 2304 schedules call
//! `antfly_residual_mean_square_2304`, `antfly_residual_row_sum_2304` and
//! `antfly_residual_softmax_join` from the residual family. The block-scaled
//! adjoint calls `antfly_routed_weight`, the forward's weight decoder. Those
//! are defined earlier in the same translation unit.

const std = @import("std");
const head_norm = @import("head_norm.zig");

/// The shape record, BF16 publication, and the kernels through the pairwise
/// adjoints. Ends at the row norm's entry marker.
const metal_through_pairwise =
    \\// native-program:entry antfly_training_copy_rows
    \\struct TrainingShape {
    \\    uint rows, width, depth, stride, offset, flags, heads, groups;
    \\    float scale, epsilon, clip, alpha;
    \\};
    \\
    \\// Separate BF16 publication from the FP32 addition. A fused multiply-add
    \\// through the inner cast can otherwise change the result near a midpoint.
    \\inline float antfly_training_publish_bf16(float x) {
    \\    const uint bits = as_type<uint>(x);
    \\    if ((bits & 0x7f800000u) == 0x7f800000u) return float(bfloat(x));
    \\    return as_type<float>((bits + 0x7fffu + ((bits >> 16u) & 1u)) & 0xffff0000u);
    \\}
    \\
    \\// A contiguous span within each row. Reverse copies add to the input cotangent.
    \\kernel void antfly_training_copy_rows(device const uchar *src, device uchar *dst,
    \\                                      constant TrainingShape &p, uint i [[thread_position_in_grid]]) {
    \\    if (i >= p.rows * p.width)
    \\        return;
    \\    uint wide = (i / p.width) * p.stride + p.offset + i % p.width;
    \\    uint a = (p.flags & 1) ? wide : i, b = (p.flags & 1) ? i : wide;
    \\    float x = (p.flags & 2) ? float(((device const bfloat *)src)[a]) : ((device const float *)src)[a];
    \\    if (p.clip > 0) x = p.clip * precise::tanh(x / p.clip);
    \\    if (p.flags & 32u) x *= p.scale;
    \\    if (p.flags & 4)
    \\        ((device bfloat *)dst)[b] = bfloat(x);
    \\    else if (p.flags & 16)
    \\        ((device float *)dst)[b] = antfly_training_publish_bf16(((device float *)dst)[b] + antfly_training_publish_bf16(p.scale * x));
    \\    else if (p.flags & 8)
    \\        ((device float *)dst)[b] += p.scale * x;
    \\    else
    \\        ((device float *)dst)[b] = x;
    \\}
    \\
    \\// native-program:entry antfly_training_fill_zero
    \\kernel void antfly_training_fill_zero(device float *dst, constant TrainingShape &p,
    \\                                      uint i [[thread_position_in_grid]]) {
    \\    if (i < p.width)
    \\        dst[i] = 0;
    \\}
    \\
    \\// native-program:entry antfly_training_matrix_product
    \\// Row-major A[M,K] B[K,N]. Transposed physical operands retain their original
    \\// leading dimension. Frozen BF16 matrices stay packed throughout reverse mode.
    \\inline float antfly_training_matrix_output(float previous, float value, uint flags) {
    \\    if (flags & 64u) return antfly_training_publish_bf16(previous + antfly_training_publish_bf16(value));
    \\    return (flags & 16u) ? previous + value : value;
    \\}
    \\kernel void antfly_training_matrix_product(device const uchar *a, device const uchar *b,
    \\                                           device float *c, constant TrainingShape &p,
    \\                                           uint2 tile [[threadgroup_position_in_grid]],
    \\                                           uint2 t [[thread_position_in_threadgroup]]) {
    \\    if (p.flags & 512u) {
    \\        #pragma clang fp reassociate(off)
    \\        #pragma clang fp contract(off)
    \\        const uint col = tile.x, row = tile.y, lane = t.x;
    \\        if (p.depth == 3u && p.width == 8u) {
    \\            if (lane == 0u) {
    \\                float sum = 0;
    \\                for (uint j = 3u; j > 0u; --j)
    \\                    sum = fma(((device const float *)a)[ulong(j - 1u) * p.rows + row],
    \\                              ((device const float *)b)[ulong(j - 1u) * p.width + col], sum);
    \\                c[ulong(row) * p.width + col] += sum * p.scale;
    \\            }
    \\            return;
    \\        }
    \\        const uint chains = p.depth <= 32u || p.rows == 8u ? 16u : 32u;
    \\        const uint block = p.depth <= 32u ? 1u : 4u;
    \\        float sum = 0;
    \\        if (lane < chains) for (uint start = lane * block; start < p.depth; start += chains * block) {
    \\            float part = block == 1u ? sum : 0.0f;
    \\            for (uint j = start; j < min(start + block, p.depth); ++j)
    \\                part = fma(((device const float *)a)[ulong(j) * p.rows + row],
    \\                           ((device const float *)b)[ulong(j) * p.width + col], part);
    \\            sum = block == 1u ? part : sum + part;
    \\        }
    \\        if (chains == 16u) {
    \\            for (uint step = 8; step; step >>= 1u) sum += simd_shuffle_down(sum, step);
    \\        } else {
    \\            for (uint step = 1; step < 32; step <<= 1u) sum += simd_shuffle_down(sum, step);
    \\        }
    \\        if (!lane) c[ulong(row) * p.width + col] += sum * p.scale;
    \\        return;
    \\    }
    \\    if (p.flags & 1024u) {
    \\        #pragma clang fp reassociate(off)
    \\        const uint col = tile.x, row = tile.y, lane = t.x;
    \\        float total = 0;
    \\        for (uint group = 0; group < 16u; ++group) {
    \\            float partial = 0;
    \\            for (uint j = group * 32u + lane; j < p.depth; j += 512u) {
    \\                partial = fma(((device const float *)a)[ulong(row) * p.depth + j],
    \\                              ((device const float *)b)[ulong(j) * p.width + col], partial);
    \\            }
    \\            for (uint shift = 1u; shift < 32u; shift <<= 1u) partial += simd_shuffle_down(partial, shift);
    \\            total += partial;
    \\        }
    \\        if (!lane) c[ulong(row) * p.width + col] += total * p.scale;
    \\        return;
    \\    }
    \\    if (p.flags & 128u) {
    \\        // A narrow FP32 projection uses a four-element dot per SIMD lane.
    \\        const uint col = tile.x, row = tile.y, lane = t.x;
    \\        float sum = 0.0f;
    \\        for (uint base = lane * 4u; base + 3u < p.depth; base += 128u) {
    \\            float part = 0.0f;
    \\            for (uint j = 0; j < 4u; ++j) {
    \\                const ulong ai = ulong(row) * p.depth + base + j;
    \\                const float x = (p.flags & 4u) ? float(((device const bfloat *)a)[ai]) : ((device const float *)a)[ai];
    \\                const ulong bi = (p.flags & 2u) ? ulong(col) * p.depth + base + j : ulong(base + j) * p.width + col;
    \\                part = fma(x, ((device const float *)b)[bi], part);
    \\            }
    \\            sum += part;
    \\        }
    \\        for (uint step = 1; step < 32; step *= 2u) sum += simd_shuffle_down(sum, step);
    \\        if (lane == 0) {
    \\            // The unaligned FP32 vocabulary tail joins the reduced dot in reverse.
    \\            for (uint j = p.depth; j > (p.depth & ~3u); --j) {
    \\                const uint k = j - 1u;
    \\                sum = fma(((device const float *)a)[ulong(row) * p.depth + k],
    \\                          ((device const float *)b)[ulong(k) * p.width + col], sum);
    \\            }
    \\            const ulong i = ulong(row) * p.width + col;
    \\            c[i] = (p.flags & 16u) ? c[i] + sum * p.scale : sum * p.scale;
    \\        }
    \\        return;
    \\    }
    \\    if (p.flags & 32u) {
    \\        // Four 8x8 matrices cover a 16x16 output tile. Both operands are
    \\        // promoted to F32 before the matrix instruction, including BF16 base weights.
    \\        threadgroup float xs[16 * 32], ws[32 * 16], result[16 * 16];
    \\        uint tid = t.y * 16 + t.x, warp = tid / 32;
    \\        uint r0 = tile.y * 16, c0 = tile.x * 16;
    \\        simdgroup_float8x8 acc = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\        simdgroup_float8x8 total = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\        uint chunk_end = p.offset;
    \\        for (uint start = 0; start < p.depth; start += 32) {
    \\            for (uint j = tid; j < 512; j += 128) {
    \\                uint r = r0 + j / 32, k = start + j % 32;
    \\                ulong ai = (p.flags & 1) ? ulong(k) * p.rows + r : ulong(r) * p.depth + k;
    \\                xs[j] = r < p.rows && k < p.depth
    \\                    ? ((p.flags & 4) ? float(((device const bfloat *)a)[ai]) : ((device const float *)a)[ai]) : 0;
    \\                k = start + j / 16;
    \\                uint ccol = c0 + j % 16;
    \\                ulong bi = (p.flags & 2) ? ulong(ccol) * p.depth + k : ulong(k) * p.width + ccol;
    \\                ws[j] = ccol < p.width && k < p.depth
    \\                    ? ((p.flags & 8) ? float(((device const bfloat *)b)[bi]) : ((device const float *)b)[bi]) : 0;
    \\            }
    \\            threadgroup_barrier(mem_flags::mem_threadgroup);
    \\            for (uint k = 0; k < 32; k += 8) {
    \\                simdgroup_float8x8 l, r;
    \\                simdgroup_load(l, xs + (warp / 2) * 8 * 32 + k, 32);
    \\                simdgroup_load(r, ws + k * 16 + (warp % 2) * 8, 16);
    \\                simdgroup_multiply_accumulate(acc, l, r, acc);
    \\            }
    \\            if (p.offset && (start + 32u == chunk_end || start + 32u >= p.depth)) {
    \\                total.thread_elements()[0] += acc.thread_elements()[0];
    \\                total.thread_elements()[1] += acc.thread_elements()[1];
    \\                acc = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\                chunk_end += p.offset;
    \\            }
    \\            threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        }
    \\        if (p.offset) acc = total;
    \\        simdgroup_store(acc, result + (warp / 2) * 8 * 16 + (warp % 2) * 8, 16);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint j = tid; j < 256; j += 128) {
    \\            uint r = r0 + j / 16, col = c0 + j % 16;
    \\            if (r < p.rows && col < p.width) {
    \\                ulong dest = ulong(r) * p.width + col;
    \\                float value = result[j] * p.scale;
    \\                c[dest] = antfly_training_matrix_output((p.flags & 16u) ? c[dest] : 0.0f, value, p.flags);
    \\            }
    \\        }
    \\        return;
    \\    }
    \\    threadgroup float left[16][16], right[16][16];
    \\    uint row = tile.y * 16 + t.y, col = tile.x * 16 + t.x;
    \\    float sum = 0;
    \\    float chains[32] = {};
    \\    for (uint k = 0; k < p.depth; k += 16) {
    \\        uint ak = k + t.x, bk = k + t.y;
    \\        ulong ai = (p.flags & 1) ? ulong(ak) * p.rows + row : ulong(row) * p.depth + ak;
    \\        ulong bi = (p.flags & 2) ? ulong(col) * p.depth + bk : ulong(bk) * p.width + col;
    \\        left[t.y][t.x] = (row < p.rows && ak < p.depth)
    \\                             ? ((p.flags & 4) ? float(((device const bfloat *)a)[ai])
    \\                                              : ((device const float *)a)[ai])
    \\                             : 0;
    \\        right[t.y][t.x] = (col < p.width && bk < p.depth)
    \\                              ? ((p.flags & 8) ? float(((device const bfloat *)b)[bi])
    \\                                               : ((device const float *)b)[bi])
    \\                              : 0;
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint j = 0; j < 16; ++j) {
    \\            if (p.flags & 256u) {
    \\                const uint chain = p.offset == 32u ? ((k + j) & 31u) : j;
    \\                chains[chain] = fma(left[t.y][j], right[j][t.x], chains[chain]);
    \\            } else sum = fma(left[t.y][j], right[j][t.x], sum);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    if (p.flags & 256u) {
    \\        #pragma clang fp reassociate(off)
    \\        // Vocabulary-to-feature products accumulate interleaved lanes.
    \\        if (p.offset == 32u) {
    \\            for (uint stride = 1u; stride < 32u; stride *= 2u)
    \\                for (uint j = 0; j < 32u; j += 2u * stride) chains[j] += chains[j + stride];
    \\        } else {
    \\            for (uint step = 8; step; step /= 2)
    \\                for (uint j = 0; j < step; ++j) chains[j] += chains[j + step];
    \\        }
    \\        sum = chains[0];
    \\    }
    \\    if (row < p.rows && col < p.width) {
    \\        ulong i = ulong(row) * p.width + col;
    \\        c[i] = antfly_training_matrix_output((p.flags & 16u) ? c[i] : 0.0f, sum * p.scale, p.flags);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_training_pairwise
    \\// Elementwise forward and either input adjoint. Mode 0 adds, 1 multiplies,
    \\// 2 multiplies by sigmoid(b), 3 multiplies by tanh(b), 4 by 1-tanh(b).
    \\kernel void antfly_training_pairwise(device const float *a, device const float *b,
    \\                                     device const float *dy, device float *out,
    \\                                     constant TrainingShape &p, uint i [[thread_position_in_grid]]) {
    \\    if (i >= p.width)
    \\        return;
    \\    float x = a[i], y = b[i], v, da, db;
    \\    switch (p.flags) {
    \\    case 0:
    \\        v = x + y;
    \\        da = 1;
    \\        db = 1;
    \\        break;
    \\    case 1:
    \\        v = x * y;
    \\        da = y;
    \\        db = x;
    \\        break;
    \\    case 2:
    \\        da = 1 / (1 + precise::exp(-y));
    \\        v = x * da;
    \\        db = v * (1 - da);
    \\        break;
    \\    case 3:
    \\        da = precise::tanh(y);
    \\        v = x * da;
    \\        db = x * (1 - da * da);
    \\        break;
    \\    case 4: {
    \\        float h = precise::tanh(y);
    \\        da = 1 - h;
    \\        v = x * da;
    \\        db = -x * (1 - h * h);
    \\        break;
    \\    }
    \\    default:
    \\        v = float(bfloat(x));
    \\        da = 1;
    \\        db = 0;
    \\        break;
    \\    }
    \\    if (p.offset == 0)
    \\        out[i] = v;
    \\    else {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        float delta = (p.flags == 5 ? float(bfloat(dy[i])) : dy[i]) * (p.offset == 1 ? da : db);
    \\        if (p.offset == 2 && p.flags == 2) delta = ((dy[i] * x) * (1.0f - da)) * da;
    \\        if (p.offset == 2 && p.flags == 3) delta = (dy[i] * x) * (1.0f - da * da);
    \\        if (p.offset == 2 && p.flags == 4) {
    \\            const float gate = precise::tanh(y);
    \\            delta = (-dy[i] * x) * (1.0f - gate * gate);
    \\        }
    \\        out[i] = p.stride ? antfly_training_publish_bf16(out[i] + antfly_training_publish_bf16(delta)) : out[i] + delta;
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_training_row_norm
    \\
;

/// The row norm kernel and every later entry. Follows the head reduction
/// trees, which belong to the row norm's program.
const metal_from_row_norm =
    \\
    \\// Flags specify optional pre/post scales, clipping, and BF16 publication.
    \\// Preserve derivatives through BF16 casts and accumulate shared visit inputs.
    \\kernel void antfly_training_row_norm(device const float *x, device const bfloat *gamma,
    \\                                     device const float *dy, device float *out,
    \\                                     constant TrainingShape &p,
    \\                                     uint row [[threadgroup_position_in_grid]],
    \\                                     uint lane [[thread_index_in_simdgroup]], uint tid [[thread_index_in_threadgroup]]) {
    \\    if (p.width == 2304u && p.clip == 0.0f && !p.stride && p.heads == 1u) {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        threadgroup float values[2304], partials[36];
    \\        const ulong base = ulong(row) * 2304u;
    \\        for (uint i = tid; i < 2304u; i += 128u) values[i] = x[base + i];
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        const float mean = antfly_residual_mean_square_2304(values, p.rows, tid, partials);
    \\        const float inv = precise::divide(1.0f, precise::sqrt(mean + p.epsilon));
    \\        if (!p.offset) {
    \\            for (uint i = tid; i < 2304u; i += 128u) {
    \\                float v = x[base + i] * inv;
    \\                if (p.flags & 2u) v *= float(gamma[i]);
    \\                out[base + i] = (p.flags & 4u) ? float(bfloat(v)) : v;
    \\            }
    \\            return;
    \\        }
    \\        for (uint i = tid; i < 2304u; i += 128u) {
    \\            float g = (p.flags & 4u) ? float(bfloat(dy[base + i])) : dy[base + i];
    \\            if (p.flags & 2u) g *= float(gamma[i]);
    \\            values[i] = x[base + i] * g;
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        const float dot = antfly_residual_row_sum_2304<false>(values, p.rows, tid, partials);
    \\        const float dsquare = precise::divide(-0.5f * dot * precise::pow(inv, 3.0f), 2304.f);
    \\        for (uint i = tid; i < 2304u; i += 128u) {
    \\            float g = (p.flags & 4u) ? float(bfloat(dy[base + i])) : dy[base + i];
    \\            if (p.flags & 2u) g *= float(gamma[i]);
    \\            // A shared residual can already have a direct contribution.
    \\            // Autograd adds the normalized-product branch before the branch
    \\            // through the squared input.
    \\            out[base + i] = (out[base + i] + g * inv) + (2.f * x[base + i]) * dsquare;
    \\        }
    \\        return;
    \\    }
    \\    ulong base = ulong(row) * p.width, gb = ulong(row % p.heads) * p.width;
    \\    float ss = 0, dot = 0;
    \\    float4 head_values = 0.0f, head_grads = 0.0f;
    \\    float tau = p.stride && row / p.heads + 1 > p.stride
    \\                    ? 1 + p.alpha * log(float(row / p.heads + 1) / float(p.stride))
    \\                    : 1;
    \\    for (uint j = lane; j < p.width; j += 32) {
    \\        float g = p.flags & 3 ? float(gamma[gb + j]) : 1;
    \\        float h = x[base + j] * (p.flags & 1 ? g : 1);
    \\        if (p.width <= 128u) head_values[j / 32u] = h;
    \\        ss = fma(h, h, ss);
    \\        if (p.offset) {
    \\            float grad = (p.flags & 4 ? float(bfloat(dy[base + j])) : dy[base + j]) * tau;
    \\            if ((p.flags & 4) && p.stride) grad = float(bfloat(grad));
    \\            grad *= p.flags & 2 ? g : 1.0f;
    \\            if (p.width <= 128u) head_grads[j / 32u] = grad;
    \\            dot = fma(h, grad, dot);
    \\        }
    \\    }
    \\    ss = simd_sum(ss);
    \\    dot = simd_sum(dot);
    \\    float len = sqrt(ss),
    \\          inv = p.clip > 0 ? min(1.0f, p.clip / (len + p.epsilon)) : rsqrt(ss / p.width + p.epsilon);
    \\    if (p.width == 128u || p.width == 16u) {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        const bool strided = (p.flags & 8u) != 0;
    \\        const float4 squares = head_values * head_values;
    \\        ss = strided ? antfly_strided_head_sum(squares, p.clip == 0.0f, lane) :
    \\            antfly_ordered_head_sum(squares, p.width, p.rows, p.clip == 0.0f, lane);
    \\        len = precise::sqrt(ss);
    \\        const float recip = precise::divide(1.0f, len + p.epsilon);
    \\        inv = p.clip > 0.0f ? min(1.0f, recip * p.clip) :
    \\            precise::divide(1.0f, precise::sqrt(precise::divide(ss, float(p.width)) + p.epsilon));
    \\        if (p.offset) {
    \\            const float4 products = head_values * head_grads;
    \\            // Grouped attention returns its query, key and value gradients
    \\            // in heads-first order. Relative-feature gradients are contiguous.
    \\            dot = ((p.flags & 16u) && p.width == 128u) ? antfly_strided_head_sum(products, true, lane) :
    \\                antfly_ordered_head_sum(products, p.width, p.rows, true, lane);
    \\            const float grad_len = (recip * p.clip <= 1.0f) ? -(dot * p.clip) * (recip * recip) : 0.0f;
    \\            const float grad_ss = precise::divide((-0.5f * dot) * precise::pow(inv, 3.0f), float(p.width));
    \\            for (uint j = lane; j < p.width; j += 32) {
    \\                const float h = head_values[j / 32u];
    \\                float grad = head_grads[j / 32u] * inv;
    \\                grad += p.clip > 0.0f ? ((len > 0.0f) ? precise::divide(h, len) * grad_len : 0.0f) : (2.0f * h) * grad_ss;
    \\                out[base + j] += grad * ((p.flags & 1u) ? float(gamma[gb + j]) : 1.0f);
    \\            }
    \\            return;
    \\        }
    \\    }
    \\    float d = p.clip > 0 ? (inv < 1 && len > 0 ? dot / ((len + p.epsilon) * len) : 0)
    \\                         : dot * inv * inv / p.width;
    \\    for (uint j = lane; j < p.width; j += 32) {
    \\        float g = p.flags & 3 ? float(gamma[gb + j]) : 1;
    \\        float h = x[base + j] * (p.flags & 1 ? g : 1);
    \\        if (p.offset)
    \\            out[base + j] +=
    \\                inv * ((p.flags & 4 ? float(bfloat(dy[base + j])) : dy[base + j]) * (p.flags & 2 ? g : 1) * tau - h * d) * (p.flags & 1 ? g : 1);
    \\        else {
    \\            float v = h * inv * (p.flags & 2 ? g : 1);
    \\            out[base + j] = p.flags & 4 ? float(bfloat(float(bfloat(v)) * tau)) : v * tau;
    \\        }
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_training_softmax
    \\kernel void antfly_training_softmax(device const float *x, device const float *dy, device float *out,
    \\                                    constant TrainingShape &p, uint r [[threadgroup_position_in_grid]],
    \\                                    uint l [[thread_index_in_simdgroup]]) {
    \\    ulong base = ulong(r) * p.width;
    \\    float m = -INFINITY, sum = 0;
    \\    if (!p.flags && (p.width <= 32u || p.width == 129u)) {
    \\        const uint pack = p.width == 129u ? 4u : 1u;
    \\        const uint end = p.width == 129u ? 128u : p.width;
    \\        float2 state = {};
    \\        if (p.width == 129u && !l) state = float2(x[base + 128u], 1.0f);
    \\        for (uint j = l * pack; j < min(l * pack + pack, end); ++j)
    \\            if (isfinite(x[base + j])) state = antfly_residual_softmax_join(state, float2(x[base + j], 1.0f));
    \\        for (uint step = 16; step; step >>= 1)
    \\            state = antfly_residual_softmax_join(state, simd_shuffle_down(state, step));
    \\        const float high = simd_broadcast(state.x, 0);
    \\        const float inv = precise::divide(1.0f, simd_broadcast(state.y, 0));
    \\        for (uint j = l; j < p.width; j += 32)
    \\            out[base + j] = precise::exp(x[base + j] - high) * inv;
    \\    } else if (!p.flags) {
    \\        for (uint j = l; j < p.width; j += 32)
    \\            m = max(m, x[base + j]);
    \\        m = simd_max(m);
    \\        for (uint j = l; j < p.width; j += 32)
    \\            sum += exp(x[base + j] - m);
    \\        sum = simd_sum(sum);
    \\        for (uint j = l; j < p.width; j += 32)
    \\            out[base + j] = exp(x[base + j] - m) / sum;
    \\    } else {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        if (p.width <= 32u) {
    \\            // Short rows reduce eight interleaved partials before the VJP.
    \\            if (l < 8u) for (uint j = l; j < p.width; j += 8u)
    \\                sum += x[base + j] * dy[base + j];
    \\            for (uint stride = 4u; stride; stride >>= 1u)
    \\                sum += simd_shuffle_down(sum, stride);
    \\            sum = simd_broadcast(sum, 0);
    \\        } else if (p.width == 129u && p.rows >= 512u) {
    \\            // Each lane sums its token columns and the sink. Four adjacent
    \\            // lanes merge serially, then eight quartets form a binary tree.
    \\            for (uint j = l; j < p.width; j += 32u) sum += x[base + j] * dy[base + j];
    \\            const uint first = l & ~3u;
    \\            float quartet = simd_shuffle(sum, first) + simd_shuffle(sum, first + 1u);
    \\            quartet += simd_shuffle(sum, first + 2u);
    \\            quartet += simd_shuffle(sum, first + 3u);
    \\            for (uint stride = 16u; stride >= 4u; stride >>= 1u) quartet += simd_shuffle_down(quartet, stride);
    \\            sum = simd_broadcast(quartet, 0);
    \\        } else {
    \\            for (uint j = l; j < p.width; j += 32)
    \\                sum += x[base + j] * dy[base + j];
    \\            sum = simd_sum(sum);
    \\        }
    \\        for (uint j = l; j < p.width; j += 32)
    \\            out[base + j] += x[base + j] * (dy[base + j] - sum);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_training_weighted_rows
    \\kernel void antfly_training_weighted_rows(device const float *x, device const float *w,
    \\                                          device const float *dy, device float *out,
    \\                                          constant TrainingShape &p,
    \\                                          uint i [[thread_position_in_grid]]) {
    \\    if (p.flags == 4u) {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        const uint n = p.rows * p.depth * p.width;
    \\        if (i >= n) return;
    \\        float key = 0.0f;
    \\        for (uint j = 0; j < p.stride; ++j) {
    \\            const uint q = p.stride == 3u ? 2u - j : j;
    \\            const float ds = w[ulong(q) * p.rows * p.depth + i / p.width] * p.scale;
    \\            key = fma(x[ulong(q) * p.width + i % p.width], ds, key);
    \\        }
    \\        const float even = dy[i] + dy[ulong(2) * n + i];
    \\        const float odd = dy[n + i] + (p.stride == 4u ? dy[ulong(3) * n + i] : 0.0f);
    \\        out[i] += key + (even + odd);
    \\        return;
    \\    }
    \\    if (p.flags == 3) {
    \\        const uint row = i / 32u, lane = i % 32u;
    \\        if (row >= p.rows * p.depth) return;
    \\        float sum = 0;
    \\        for (uint k = lane * 4u; k < p.width; k += 128u) {
    \\            float group = 0;
    \\            for (uint j = 0; j < 4u; ++j)
    \\                group = fma(dy[ulong(row / p.depth) * p.width + k + j], x[ulong(row) * p.width + k + j], group);
    \\            sum += group;
    \\        }
    \\        for (uint step = 1; step < 32; step *= 2) sum += simd_shuffle_down(sum, step);
    \\        if (!lane) out[row] += sum;
    \\    } else if (p.flags == 2) {
    \\        if (i >= p.rows * p.depth)
    \\            return;
    \\        float dot = 0;
    \\        for (uint j = 0; j < p.width; ++j)
    \\            dot = fma(dy[ulong(i / p.depth) * p.width + j], x[ulong(i) * p.width + j], dot);
    \\        out[i] += dot;
    \\    } else if (p.flags == 1) {
    \\        if (i < p.rows * p.depth * p.width)
    \\            out[i] += dy[ulong(i / (p.depth * p.width)) * p.width + i % p.width] * w[i / p.width];
    \\    } else if (i < p.rows * p.width) {
    \\        uint r = i / p.width;
    \\        float sums[4] = {};
    \\        for (uint s = 0; s < p.depth; ++s)
    \\            sums[s % 4u] = fma(w[r * p.depth + s], x[(ulong(r) * p.depth + s) * p.width + i % p.width], sums[s % 4u]);
    \\        out[i] = (sums[0] + sums[2]) + (sums[1] + sums[3]);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_training_causal_taps
    \\kernel void antfly_training_causal_taps(device const float *x, device const bfloat *w,
    \\                                        device const float *taps, device const float *dy,
    \\                                        device float *out, constant TrainingShape &p,
    \\                                        uint i [[thread_position_in_grid]]) {
    \\    #pragma clang fp contract(off)
    \\    #pragma clang fp reassociate(off)
    \\    bool dyn = p.flags != 0;
    \\    if (p.offset == 2) {
    \\        if (i >= p.rows * p.heads * 4)
    \\            return;
    \\        uint r = i / (p.heads * 4), h = (i / 4) % p.heads, k = i % 4;
    \\        if (r < k)
    \\            return;
    \\        // The tap broadcasts across channels. Pair the two channel halves
    \\        // before the running sum of the separately rounded products.
    \\        const uint channels = p.width / p.heads;
    \\        const uint half_width = (channels + 1) / 2;
    \\        const ulong gbase = ulong(r) * p.width + h * channels;
    \\        const ulong xbase = ulong(r - k) * p.width + h * channels;
    \\        float d = 0;
    \\        for (uint j = 0; j < half_width; ++j) {
    \\            float pair = precise::divide(float(bfloat(dy[gbase + j])), p.scale) * x[xbase + j];
    \\            if (j + half_width < channels)
    \\                pair += precise::divide(float(bfloat(dy[gbase + j + half_width])), p.scale) * x[xbase + j + half_width];
    \\            d += pair;
    \\        }
    \\        out[i] += float(bfloat(d));
    \\        return;
    \\    }
    \\    if (i >= p.rows * p.width)
    \\        return;
    \\    uint r = i / p.width, c = i % p.width, h = c / (p.width / p.heads);
    \\    float v = 0;
    \\    for (uint k = 0; k < 4; ++k) {
    \\        uint lag = (p.offset || dyn) ? k : 3u - k;
    \\        if (p.offset == 0 && lag > r)
    \\            continue;
    \\        if (p.offset && r + lag >= p.rows)
    \\            continue;
    \\        uint t = p.offset ? r + lag : r;
    \\        uint tap = dyn ? lag : 3u - lag;
    \\        float coeff = float(w[dyn ? tap * p.width + c : c * 4 + tap]) +
    \\                      (dyn ? taps[(t * p.heads + h) * 4 + tap] : 0);
    \\        float input = p.offset ? precise::divide(float(bfloat(dy[t * p.width + c])), p.scale) :
    \\                                 x[(r - lag) * p.width + c];
    \\        // The unfolded dynamic windows multiply before the overlapping
    \\        // gradients sum. The static grouped convolution uses fused products.
    \\        v = (dyn && p.offset) ? v + input * coeff : fma(input, coeff, v);
    \\    }
    \\    if (p.offset)
    \\        out[i] += float(bfloat(v + precise::divide(float(bfloat(dy[i])), p.scale)));
    \\    else
    \\        out[i] = float(bfloat(precise::divide(v + x[i], p.scale)));
    \\}
    \\
    \\// native-program:entry antfly_training_relative_gqa_scores
    \\// The extra key column holds the learned sink. Relative scores beyond the
    \\// basis extent contribute zero. Each backward lane owns its output element.
    \\kernel void antfly_training_relative_gqa_scores(device const float *q, device const float *k,
    \\                                                device const float *rel, device const float *sink,
    \\                                                device const float *dy, device float *out,
    \\                                                constant TrainingShape &p,
    \\                                                uint i [[thread_position_in_grid]]) {
    \\    uint R = p.rows, H = p.heads, G = p.groups, D = p.width, S = R + 1;
    \\    if (!p.flags) {
    \\        if (i >= R * H * S)
    \\            return;
    \\        uint rh = i / S, t = rh / H, h = rh % H, j = i % S;
    \\        if (j == R) {
    \\            out[i] = sink[rh];
    \\            return;
    \\        }
    \\        if (j > t || (p.stride && t - j >= p.stride)) {
    \\            out[i] = -INFINITY;
    \\            return;
    \\        }
    \\        float dot = 0;
    \\        for (uint d = 0; d < D; ++d)
    \\            dot = fma(q[ulong(rh) * D + d], k[(ulong(j) * G + h / (H / G)) * D + d], dot);
    \\        out[i] = float(bfloat(antfly_relative_scaled_bf16(float(bfloat(dot)), p.scale) + (t - j < p.depth ? rel[ulong(rh) * p.depth + t - j] : 0)));
    \\    } else if (p.flags == 1) {
    \\        if (i >= R * H * D)
    \\            return;
    \\        uint rh = i / D, t = rh / H, h = rh % H;
    \\        float v = 0;
    \\        for (uint j = (p.stride && t + 1 > p.stride ? t + 1 - p.stride : 0); j <= t; ++j)
    \\            v = fma(antfly_relative_scaled_bf16(float(bfloat(dy[ulong(rh) * S + j])), p.scale), k[(ulong(j) * G + h / (H / G)) * D + i % D], v);
    \\        out[i] += float(bfloat(v));
    \\    } else if (p.flags == 2) {
    \\        if (i >= R * G * D)
    \\            return;
    \\        uint j = i / (G * D), g = i / D % G;
    \\        float v = 0;
    \\        for (uint l = 0; l < H / G; ++l) {
    \\            float head = 0;
    \\            for (uint t = j; t < R && (!p.stride || t - j < p.stride); ++t) {
    \\                uint rh = t * H + g * (H / G) + l;
    \\                head = fma(antfly_relative_scaled_bf16(float(bfloat(dy[ulong(rh) * S + j])), p.scale), q[ulong(rh) * D + i % D], head);
    \\            }
    \\            v += float(bfloat(head));
    \\        }
    \\        out[i] += float(bfloat(v));
    \\    } else if (p.flags == 3) {
    \\        if (i >= R * H * p.depth)
    \\            return;
    \\        uint rh = i / p.depth, t = rh / H, d = i % p.depth;
    \\        if (d <= t && (!p.stride || d < p.stride))
    \\            out[i] += float(bfloat(dy[ulong(rh) * S + t - d]));
    \\    } else if (i < R * H)
    \\        out[i] += float(bfloat(dy[ulong(i) * S + R]));
    \\}
    \\
    \\// native-program:entry antfly_training_gqa_context
    \\kernel void antfly_training_gqa_context(device const float *prob, device const float *value,
    \\                                        device const float *dy, device float *out,
    \\                                        constant TrainingShape &p, uint i [[thread_position_in_grid]]) {
    \\    uint R = p.rows, H = p.heads, G = p.groups, D = p.width, S = R + 1;
    \\    if (!p.flags) {
    \\        if (i >= R * H * D)
    \\            return;
    \\        uint rh = i / D, t = rh / H, g = (rh % H) / (H / G);
    \\        float v = 0;
    \\        for (uint j = 0; j <= t; ++j)
    \\            v = fma(prob[ulong(rh) * S + j], value[(ulong(j) * G + g) * D + i % D], v);
    \\        out[i] = v;
    \\    } else if (p.flags == 1) {
    \\        if (i >= R * H * S)
    \\            return;
    \\        uint rh = i / S, j = i % S, g = (rh % H) / (H / G);
    \\        if (j > rh / H)
    \\            return;
    \\        float v = 0;
    \\        for (uint d = 0; d < D; ++d)
    \\            v = fma(dy[ulong(rh) * D + d], value[(ulong(j) * G + g) * D + d], v);
    \\        out[i] += v;
    \\    } else {
    \\        if (i >= R * G * D)
    \\            return;
    \\        uint j = i / (G * D), g = i / D % G;
    \\        float v = 0;
    \\        for (uint l = 0; l < H / G; ++l) {
    \\            float head = 0;
    \\            for (uint t = j; t < R; ++t) {
    \\                uint rh = t * H + g * (H / G) + l;
    \\                head = fma(prob[ulong(rh) * S + j], dy[ulong(rh) * D + i % D], head);
    \\            }
    \\            v += float(bfloat(head));
    \\        }
    \\        out[i] += float(bfloat(v));
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_routed_block_scaled_input_vjp_f32
    \\// The same weight decoder and outer-scale order as the resident BF16 forward.
    \\// Repeat identifies routes that received the same upstream row.
    \\kernel void antfly_routed_block_scaled_input_vjp_f32(device const float *dy, device const uchar *values,
    \\                                                     device const uchar *scales, device const uint *ids,
    \\                                                     device const float *amax, device const float *den,
    \\                                                     device float *out, constant TrainingShape &p,
    \\                                                     uint2 position [[thread_position_in_grid]],
    \\                                                     uint2 tile [[threadgroup_position_in_grid]],
    \\                                                     uint tid [[thread_index_in_threadgroup]],
    \\                                                     uint warp [[simdgroup_index_in_threadgroup]]) {
    \\    if (p.flags & 2u) {
    \\        // The eight routes share one expert. Decode a weight tile once for
    \\        // all eight cotangents, maintaining coalesced reads in stored order.
    \\        threadgroup float xs[8 * 16], ws[16 * 32], result[8 * 32];
    \\        const device uint *group = ids + ulong(tile.y) * 11u;
    \\        const device uint *routes = group + 3;
    \\        const uint expert = group[0], padded_rows = group[1], batch_size = group[2];
    \\        const uint c0 = tile.x * 32u;
    \\        const uint format = p.flags & 1u;
    \\        const float outer_scale = format == 0 ? amax[expert] / den[0] : 1.0f;
    \\        // Small batched products consume the stored (untransposed) weight.
    \\        // The short output rows accumulate interleaved products. Medium
    \\        // rows accumulate groups of four before reducing sixteen partials.
    \\        const bool narrow = padded_rows && padded_rows < 8u;
    \\        const bool quartet = padded_rows >= 8u && padded_rows <= (p.width == 1152u ? 15u : p.offset);
    \\        if (narrow || quartet || (padded_rows >= 16u && padded_rows <= 19u && p.width == 1152u)) {
    \\            #pragma clang fp contract(off)
    \\            #pragma clang fp reassociate(off)
    \\            const uint col = c0 + tid % 32u;
    \\            if (col >= p.width) return;
    \\            for (uint slot = tid / 32u; slot < 8u; slot += 4u) {
    \\                const uint route = routes[slot];
    \\                if (route >= p.rows) continue;
    \\                const device float *input = dy + ulong(route / p.stride) * p.depth;
    \\                float partial[64] = {}, segment = 0, total = 0;
    \\                const uint batch_pow2 = 1u << (31u - clz(batch_size));
    \\                uint chains = quartet ? 16u : (p.width == 1152u ? 64u : 32u) / batch_pow2;
    \\                if (narrow && padded_rows >= 5u) chains = min(32u, chains);
    \\                for (uint k = 0; k < p.depth; ++k) {
    \\                    const ulong wr = ulong(expert) * p.depth + k;
    \\                    const float weight = float(antfly_routed_weight(
    \\                        values + wr * (p.width / (format == 0 ? 2u : 1u)),
    \\                        scales + wr * (p.width / (format == 0 ? 16u : 32u)), col, format, outer_scale));
    \\                    if (narrow) partial[k % chains] = fma(input[k], weight, partial[k % chains]);
    \\                    else {
    \\                        segment = fma(input[k], weight, segment);
    \\                        if (quartet && (k & 3u) == 3u) { partial[(k / 4u) % chains] += segment; segment = 0; }
    \\                        if (!quartet && (k + 1u) % 1152u == 0u) { total += segment; segment = 0; }
    \\                    }
    \\                }
    \\                if (quartet || narrow) {
    \\                    if (chains >= 32u) {
    \\                        for (uint stride = 1u; stride < chains; stride *= 2u)
    \\                            for (uint index = 0; index < chains; index += 2u * stride) partial[index] += partial[index + stride];
    \\                    } else {
    \\                        for (uint stride = chains / 2u; stride; stride /= 2u)
    \\                            for (uint index = 0; index < stride; ++index) partial[index] += partial[index + stride];
    \\                    }
    \\                    total = partial[0];
    \\                }
    \\                out[ulong(route) * p.width + col] = (p.flags & 4u) ? float(bfloat(total)) : total;
    \\            }
    \\            return;
    \\        }
    \\        auto acc = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\        for (uint start = 0; start < p.depth; start += 16u) {
    \\            const uint route = routes[tid / 16u], k = start + tid % 16u;
    \\            xs[tid] = route < p.rows && k < p.depth ? dy[ulong(route / p.stride) * p.depth + k] : 0.0f;
    \\            for (uint j = tid; j < 512u; j += 128u) {
    \\                const uint d = start + j / 32u, col = c0 + j % 32u;
    \\                const ulong wr = ulong(expert) * p.depth + d;
    \\                ws[j] = d < p.depth && col < p.width ? float(antfly_routed_weight(
    \\                    values + wr * (p.width / (format == 0 ? 2u : 1u)),
    \\                    scales + wr * (p.width / (format == 0 ? 16u : 32u)), col, format, outer_scale)) : 0.0f;
    \\            }
    \\            threadgroup_barrier(mem_flags::mem_threadgroup);
    \\            for (uint j = 0; j < 16u; j += 8u) {
    \\                simdgroup_float8x8 l, r;
    \\                simdgroup_load(l, xs + j, 16);
    \\                simdgroup_load(r, ws + j * 32u + warp * 8u, 32);
    \\                simdgroup_multiply_accumulate(acc, l, r, acc);
    \\            }
    \\            threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        }
    \\        simdgroup_store(acc, result + warp * 8u, 32);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint j = tid; j < 256u; j += 128u) {
    \\            const uint route = routes[j / 32u], col = c0 + j % 32u;
    \\            if (route < p.rows && col < p.width) out[ulong(route) * p.width + col] = p.flags & 4u ? float(bfloat(result[j])) : result[j];
    \\        }
    \\        return;
    \\    }
    \\    const uint i = position.x;
    \\    if (i >= p.rows * p.width) return;
    \\    uint route = i / p.width, c = i % p.width, e = ids[route];
    \\    bool fp4 = (p.flags & 1u) == 0;
    \\    float outer = fp4 ? amax[e] / den[0] : 1, v = 0;
    \\    for (uint j = 0; j < p.depth; ++j) {
    \\        ulong wr = ulong(e) * p.depth + j;
    \\        bfloat w = antfly_routed_weight(values + wr * (p.width / (fp4 ? 2u : 1u)),
    \\                                        scales + wr * (p.width / (fp4 ? 16u : 32u)), c, p.flags & 1u, outer);
    \\        v = fma(float(w), dy[ulong(route / p.stride) * p.depth + j], v);
    \\    }
    \\    out[i] = p.flags & 4u ? float(bfloat(v)) : v;
    \\}
    \\
    \\// native-program:entry antfly_routed_capped_gate_vjp
    \\kernel void antfly_routed_capped_gate_vjp(device const bfloat *pair, device const float *weights,
    \\                                          device const float *dy, device float *out,
    \\                                          constant TrainingShape &p,
    \\                                          uint i [[thread_position_in_grid]], uint row [[threadgroup_position_in_grid]], uint tid [[thread_index_in_threadgroup]]) {
    \\    if (p.flags == 5u) {
    \\        threadgroup float values[2304], partials[36];
    \\        const ulong route = ulong(row) * p.width, token = ulong(row / p.stride) * p.width;
    \\        for (uint j = tid; j < p.width; j += 128u)
    \\            values[j] = float(pair[route + j]) * float(bfloat(dy[token + j]));
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        const float sum = antfly_residual_row_sum_2304<false>(values, p.rows, tid, partials);
    \\        if (!tid) out[row] = sum;
    \\        return;
    \\    }
    \\    if (p.flags == 2) {
    \\        if (i >= p.rows) return;
    \\        float dot = 0;
    \\        for (uint j = 0; j < p.width; ++j) dot = fma(float(pair[ulong(i)*p.width+j]), float(bfloat(dy[ulong(i/p.stride)*p.width+j])), dot);
    \\        out[i] = dot;
    \\        return;
    \\    }
    \\    if (i >= p.rows * p.width)
    \\        return;
    \\    // The down projection publishes BF16. Its cotangent is rounded after
    \\    // weighting each route and before multiplying by the transposed weight.
    \\    if (p.flags == 3) {
    \\        const uint route = i / p.width;
    \\        out[i] = float(bfloat(float(bfloat(dy[ulong(route / p.stride) * p.width + i % p.width])) * weights[route]));
    \\        return;
    \\    }
    \\    float x = float(pair[2ul * i]), y = float(pair[2ul * i + 1]);
    \\    float g = precise::tanh(x / p.clip), u = precise::tanh(y / p.alpha), s = 1 / (1 + precise::exp(-x)), a = p.clip * g * s;
    \\    float d = p.flags == 4 ? dy[i] : dy[i] * weights[i / p.width];
    \\    if (p.flags == 1)
    \\        out[i] = dy[i] * a * (p.alpha * u);
    \\    else {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        // The raw gate feeds both the sigmoid and the softcap. Preserve
    \\        // each FP32 branch until their sum crosses the packed BF16 boundary.
    \\        const float grad_a = d * (p.alpha * u);
    \\        const float grad_sigmoid = (grad_a * (p.clip * g)) * (1.0f - s) * s;
    \\        const float grad_tanh = ((grad_a * s) * p.clip) * (1.0f - g * g);
    \\        const float dg = grad_sigmoid + grad_tanh / p.clip;
    \\        const float du = (((d * a) * p.alpha) * (1.0f - u * u)) / p.alpha;
    \\        out[2ul * i] = p.flags == 4 ? float(bfloat(dg)) : dg;
    \\        out[2ul * i + 1] = p.flags == 4 ? float(bfloat(du)) : du;
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_selected_log_sigmoid_vjp
    \\kernel void antfly_selected_log_sigmoid_vjp(device const float *logits, device const uint *ids,
    \\                                            device const float *weights, device const float *dw,
    \\                                            device float *out, constant TrainingShape &p,
    \\                                            uint i [[thread_position_in_grid]]) {
    \\    if (i >= p.rows * p.width)
    \\        return;
    \\    uint t = i / p.width, e = i % p.width;
    \\    if (p.flags && p.depth == 8u) {
    \\        #pragma clang fp contract(off)
    \\        #pragma clang fp reassociate(off)
    \\        float scores[8], terms[8];
    \\        int index = -1;
    \\        for (uint j = 0; j < 8; ++j) {
    \\            const uint id = ids[t * 8u + j];
    \\            scores[j] = precise::divide(1.0f, 1.0f + precise::exp(-logits[t * p.width + id]));
    \\            if (id == e) index = int(j);
    \\        }
    \\        if (index < 0) { out[i] = 0.0f; return; }
    \\        const float denom = (((scores[0] + scores[1]) + (scores[2] + scores[3])) +
    \\                             ((scores[4] + scores[5]) + (scores[6] + scores[7]))) + 1e-20f;
    \\        for (uint j = 0; j < 8; ++j) {
    \\            const float normalized = weights[t * 8u + j] / p.scale;
    \\            terms[j] = (-dw[t * 8u + j] * p.scale) * precise::divide(normalized, denom);
    \\        }
    \\        const float grad_denom = ((terms[0] + terms[1]) + (terms[2] + terms[3])) +
    \\                                 ((terms[4] + terms[5]) + (terms[6] + terms[7]));
    \\        const float grad_score = precise::divide(dw[t * 8u + uint(index)] * p.scale, denom) + grad_denom;
    \\        out[i] = (grad_score * (1.0f - scores[index])) * scores[index];
    \\        return;
    \\    }
    \\    float avg = 0;
    \\    int selected = -1;
    \\    for (uint l = 0; l < p.depth; ++l) {
    \\        uint j = t * p.depth + l;
    \\        avg += dw[j] * weights[j] / p.scale;
    \\        if (ids[j] == e)
    \\            selected = int(j);
    \\    }
    \\    out[i] = selected < 0 ? 0 : weights[selected] * (dw[selected] - avg) / (1 + exp(logits[i]));
    \\}
    \\
    \\// native-program:entry antfly_training_reduce_repeats
    \\kernel void antfly_training_reduce_repeats(device const float *v, device float *out,
    \\                                           constant TrainingShape &p,
    \\                                           uint i [[thread_position_in_grid]]) {
    \\    if (i >= p.rows * p.width)
    \\        return;
    \\    float s = 0;
    \\    for (uint l = 0; l < p.depth; ++l)
    \\        s += v[(ulong(i / p.width) * p.depth + l) * p.width + i % p.width];
    \\    if (p.flags == 2)
    \\        out[i] = antfly_training_publish_bf16(out[i] + antfly_training_publish_bf16(s));
    \\    else if (p.flags)
    \\        out[i] += s;
    \\    else
    \\        out[i] = s;
    \\}
    \\
    \\// native-program:entry antfly_adam_interpolated_moments_f32
    \\kernel void antfly_adam_interpolated_moments_f32(device float *weights, device float *gradient,
    \\                                                 device float *first, device float *second,
    \\                                                 constant TrainingShape &p,
    \\                                                 uint i [[thread_position_in_grid]]) {
    \\    #pragma clang fp contract(off)
    \\    #pragma clang fp reassociate(off)
    \\    if (i >= p.width) return;
    \\    const float g = gradient[i];
    \\    const float m = first[i] + (g - first[i]) * 0.1f;
    \\    const float v = second[i] * 0.999f + (g * g) * 0.001f;
    \\    const float denominator = precise::divide(precise::sqrt(v), p.alpha) + 1.0e-8f;
    \\    weights[i] += p.scale * precise::divide(m, denominator);
    \\    first[i] = m;
    \\    second[i] = v;
    \\    gradient[i] = 0.0f;
    \\}
    \\
;

/// The Metal family (`sequence.training`).
pub const metal_source = metal_through_pairwise ++ head_norm.metal_published_sums ++ metal_from_row_norm;

test "sequence training Metal source carries its fifteen entries in order" {
    const entries = [_][]const u8{
        "antfly_training_copy_rows",
        "antfly_training_fill_zero",
        "antfly_training_matrix_product",
        "antfly_training_pairwise",
        "antfly_training_row_norm",
        "antfly_training_softmax",
        "antfly_training_weighted_rows",
        "antfly_training_causal_taps",
        "antfly_training_relative_gqa_scores",
        "antfly_training_gqa_context",
        "antfly_routed_block_scaled_input_vjp_f32",
        "antfly_routed_capped_gate_vjp",
        "antfly_selected_log_sigmoid_vjp",
        "antfly_training_reduce_repeats",
        "antfly_adam_interpolated_moments_f32",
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
    // The row norm's reduction trees are the head norm description's, spliced once.
    const row_norm = std.mem.indexOf(u8, metal_source, "// native-program:entry antfly_training_row_norm\n").?;
    try std.testing.expect(std.mem.startsWith(u8, metal_source[row_norm..], "// native-program:entry antfly_training_row_norm\n" ++ head_norm.metal_published_sums));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, "inline float antfly_ordered_head_sum("));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, "inline float antfly_strided_head_sum("));
}
