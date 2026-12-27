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

//! BF16 block decoder programs for Metal (`decoder.block_bf16`): the pieces
//! of a small dense decoder that runs a whole block of rows at once (a
//! block drafter for speculative decoding) and a low-rank recurrent head
//! that chains one selected token into the next row's logits.
//!
//! These are the Metal counterparts of the CUDA standalone image
//! `block_decoder_bf16` (`src/ops/cuda/prototypes/block_decoder_bf16.cu`,
//! the same entry names). Activations are BF16 rows, sums F32, and every
//! store rounds to BF16 nearest-even where the CUDA programs round. The
//! reductions use SIMD sums, so the two backends agree to BF16 rounding
//! rather than bit for bit; a drafter's numerics change which tokens it
//! proposes, never what a verifier accepts.
//!
//! | entry | geometry | contract |
//! |-------|----------|----------|
//! | `antfly_weighted_four_rows_rms_bf16` | one 128-thread group per row | `rms_norm(sum_t w[t] * plane_t[row]) * gamma`, width at most 4096 |
//! | `antfly_residual_add_rms_bf16` | one 128-thread group per row | `sum = bf16(residual + update)`, `normed = rms_norm(residual + update) * gamma` |
//! | `antfly_head_rms_neox_rope_d128_bf16` | one 64-thread group per (row, head) | per-head RMS norm with gamma, rounded, then NeoX rotary at `start + row` |
//! | `antfly_swiglu_separate_bf16` | 256 values per group | `silu(gate) * up` |
//! | `antfly_bshd_block_gqa_d128_bf16` | one 128-thread group per (row, query head) | every row attends every key (no mask), grouped query heads, running softmax over 32-key tiles |
//! | `antfly_low_rank_recurrent_gate_bf16` | 256 lanes per group | `state' = g * state + (1 - g) * tanh(c)`, `latent = tanh(l)` with `g = sigmoid`, from F32 `[g, c, l]` pre-activations |
//! | `antfly_gather_indexed_row_bf16` | 256 columns per group | the table row named by a device index (zeros past `row_count`) |
//! | `antfly_softcapped_sum_argmax_bf16` | one 512-thread group | lowest index of the highest `cap * tanh(bf16(base + bias) / cap)`, written to a device index slot |

pub const metal_source =
    \\// native-program:entry antfly_weighted_four_rows_rms_bf16
    \\struct BlockRowsParams { uint width; float epsilon; float weights[4]; };
    \\
    \\inline float antfly_block_rows_sum128(float value, uint tid, threadgroup float *partial) {
    \\    value = simd_sum(value);
    \\    if ((tid & 31u) == 0u) partial[tid / 32u] = value;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    return partial[0] + partial[1] + partial[2] + partial[3];
    \\}
    \\
    \\kernel void antfly_weighted_four_rows_rms_bf16(
    \\    device bfloat *output [[buffer(0)]],
    \\    device const bfloat *plane0 [[buffer(1)]],
    \\    device const bfloat *plane1 [[buffer(2)]],
    \\    device const bfloat *plane2 [[buffer(3)]],
    \\    device const bfloat *plane3 [[buffer(4)]],
    \\    device const bfloat *gamma [[buffer(5)]],
    \\    constant BlockRowsParams &p [[buffer(6)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong base = ulong(row) * p.width;
    \\    threadgroup float partial[4];
    \\    threadgroup float mixed[4096];
    \\    float squares = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        float x = 0.0f;
    \\        x += p.weights[0] * float(plane0[base + i]);
    \\        x += p.weights[1] * float(plane1[base + i]);
    \\        x += p.weights[2] * float(plane2[base + i]);
    \\        x += p.weights[3] * float(plane3[base + i]);
    \\        mixed[i] = x;
    \\        squares = fma(x, x, squares);
    \\    }
    \\    const float scale = rsqrt(antfly_block_rows_sum128(squares, tid, partial) / float(p.width) + p.epsilon);
    \\    for (uint i = tid; i < p.width; i += 128u)
    \\        output[base + i] = bfloat((mixed[i] * scale) * float(gamma[i]));
    \\}
    \\
    \\// native-program:entry antfly_residual_add_rms_bf16
    \\kernel void antfly_residual_add_rms_bf16(
    \\    device const bfloat *residual [[buffer(0)]],
    \\    device const bfloat *update [[buffer(1)]],
    \\    device const bfloat *gamma [[buffer(2)]],
    \\    device bfloat *sum [[buffer(3)]],
    \\    device bfloat *normed [[buffer(4)]],
    \\    constant BlockRowsParams &p [[buffer(5)]],
    \\    uint row [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong base = ulong(row) * p.width;
    \\    threadgroup float partial[4];
    \\    threadgroup float added[4096];
    \\    float squares = 0.0f;
    \\    for (uint i = tid; i < p.width; i += 128u) {
    \\        const float x = float(residual[base + i]) + float(update[base + i]);
    \\        sum[base + i] = bfloat(x);
    \\        added[i] = x;
    \\        squares = fma(x, x, squares);
    \\    }
    \\    const float scale = rsqrt(antfly_block_rows_sum128(squares, tid, partial) / float(p.width) + p.epsilon);
    \\    for (uint i = tid; i < p.width; i += 128u)
    \\        normed[base + i] = bfloat((added[i] * scale) * float(gamma[i]));
    \\}
    \\
    \\// native-program:entry antfly_head_rms_neox_rope_d128_bf16
    \\struct HeadRmsRopeParams { uint heads, start; float theta, epsilon; };
    \\
    \\kernel void antfly_head_rms_neox_rope_d128_bf16(
    \\    device const bfloat *input [[buffer(0)]],
    \\    device const bfloat *gamma [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant HeadRmsRopeParams &p [[buffer(3)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint lane [[thread_index_in_threadgroup]]
    \\) {
    \\    const ulong offset = (ulong(group.x) * p.heads + group.y) * 128u + lane;
    \\    float x = float(input[offset]);
    \\    float y = float(input[offset + 64u]);
    \\    const float total = simd_sum(fma(x, x, y * y));
    \\    threadgroup float sums[2];
    \\    if ((lane & 31u) == 0u) sums[lane / 32u] = total;
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    const float scale = rsqrt((sums[0] + sums[1]) / 128.0f + p.epsilon);
    \\    x = float(bfloat((x * scale) * float(gamma[lane])));
    \\    y = float(bfloat((y * scale) * float(gamma[lane + 64u])));
    \\    const float angle = float(p.start + group.x) * precise::pow(p.theta, -float(lane) / 64.0f);
    \\    float cosine;
    \\    const float sine = precise::sincos(angle, cosine);
    \\    output[offset] = bfloat(x * cosine - y * sine);
    \\    output[offset + 64u] = bfloat(y * cosine + x * sine);
    \\}
    \\
    \\// native-program:entry antfly_swiglu_separate_bf16
    \\kernel void antfly_swiglu_separate_bf16(
    \\    device const bfloat *gate [[buffer(0)]],
    \\    device const bfloat *up [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant uint &values [[buffer(3)]],
    \\    uint i [[thread_position_in_grid]]
    \\) {
    \\    if (i >= values) return;
    \\    const float x = float(gate[i]);
    \\    output[i] = bfloat((x / (1.0f + precise::exp(-x))) * float(up[i]));
    \\}
    \\
    \\// native-program:entry antfly_bshd_block_gqa_d128_bf16
    \\struct BlockAttentionParams { uint query_heads, kv_heads, key_count; float scale; };
    \\
    \\kernel void antfly_bshd_block_gqa_d128_bf16(
    \\    device const bfloat *queries [[buffer(0)]],
    \\    device const bfloat *keys [[buffer(1)]],
    \\    device const bfloat *values [[buffer(2)]],
    \\    device bfloat *output [[buffer(3)]],
    \\    constant BlockAttentionParams &p [[buffer(4)]],
    \\    uint2 group [[threadgroup_position_in_grid]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    const uint lane = tid & 31u, warp = tid / 32u;
    \\    const uint head = group.y, kv_head = head / (p.query_heads / p.kv_heads);
    \\    const ulong qbase = (ulong(group.x) * p.query_heads + head) * 128u;
    \\    const uint stride = p.kv_heads * 128u;
    \\    float q[4];
    \\    for (uint d = 0u; d < 4u; ++d) q[d] = float(queries[qbase + lane + 32u * d]);
    \\    threadgroup float probabilities[32];
    \\    threadgroup float running[3];
    \\    if (tid == 0u) { running[0] = -INFINITY; running[1] = 0.0f; running[2] = 0.0f; }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    float out = 0.0f;
    \\    for (uint first = 0u; first < p.key_count; first += 32u) {
    \\        const uint valid = min(32u, p.key_count - first);
    \\        for (uint item = warp; item < 32u; item += 4u) {
    \\            float dot = 0.0f;
    \\            if (item < valid) {
    \\                const ulong index = ulong(first + item) * stride + kv_head * 128u + lane;
    \\                for (uint d = 0u; d < 4u; ++d) dot = fma(q[d], float(keys[index + d * 32u]), dot);
    \\            }
    \\            dot = simd_sum(dot);
    \\            if (lane == 0u) probabilities[item] = item < valid ? dot * p.scale : -INFINITY;
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        if (warp == 0u) {
    \\            const float score = probabilities[lane];
    \\            const float maximum = max(running[0], simd_max(score));
    \\            const float weight = precise::exp(score - maximum);
    \\            const float total = simd_sum(weight);
    \\            probabilities[lane] = weight;
    \\            if (lane == 0u) {
    \\                const float old_scale = precise::exp(running[0] - maximum);
    \\                running[1] = fma(running[1], old_scale, total);
    \\                running[0] = maximum;
    \\                running[2] = old_scale;
    \\            }
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        out *= running[2];
    \\        for (uint item = 0u; item < valid; ++item) {
    \\            const ulong index = ulong(first + item) * stride + kv_head * 128u + tid;
    \\            out = fma(float(values[index]), probabilities[item], out);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    output[qbase + tid] = bfloat(out / running[1]);
    \\}
    \\
    \\// native-program:entry antfly_low_rank_recurrent_gate_bf16
    \\kernel void antfly_low_rank_recurrent_gate_bf16(
    \\    device const bfloat *state [[buffer(0)]],
    \\    device const float *raw [[buffer(1)]],
    \\    device bfloat *next_state [[buffer(2)]],
    \\    device bfloat *latent [[buffer(3)]],
    \\    constant uint &rank [[buffer(4)]],
    \\    uint i [[thread_position_in_grid]]
    \\) {
    \\    if (i >= rank) return;
    \\    const float gain = float(bfloat(1.0f / (1.0f + precise::exp(-float(bfloat(raw[i]))))));
    \\    const float candidate = float(bfloat(precise::tanh(float(bfloat(raw[rank + i])))));
    \\    const float keep = float(bfloat(gain * float(state[i])));
    \\    const float update = float(bfloat(float(bfloat(1.0f - gain)) * candidate));
    \\    next_state[i] = bfloat(keep + update);
    \\    latent[i] = bfloat(precise::tanh(float(bfloat(raw[2u * rank + i]))));
    \\}
    \\
    \\// native-program:entry antfly_gather_indexed_row_bf16
    \\struct GatherRowParams { uint row_count, width, index_element; };
    \\
    \\kernel void antfly_gather_indexed_row_bf16(
    \\    device const bfloat *table [[buffer(0)]],
    \\    device const uint *index [[buffer(1)]],
    \\    device bfloat *output [[buffer(2)]],
    \\    constant GatherRowParams &p [[buffer(3)]],
    \\    uint column [[thread_position_in_grid]]
    \\) {
    \\    if (column >= p.width) return;
    \\    const uint row = index[p.index_element];
    \\    output[column] = row < p.row_count ? table[ulong(row) * p.width + column] : bfloat(0.0f);
    \\}
    \\
    \\// native-program:entry antfly_softcapped_sum_argmax_bf16
    \\struct SoftcappedArgmaxParams { uint count; float cap; uint destination; };
    \\
    \\inline bool antfly_block_argmax_better(float score, uint token, float best, uint best_token) {
    \\    return score > best || (score == best && token < best_token);
    \\}
    \\
    \\kernel void antfly_softcapped_sum_argmax_bf16(
    \\    device const bfloat *base [[buffer(0)]],
    \\    device const bfloat *bias [[buffer(1)]],
    \\    device uint *destination [[buffer(2)]],
    \\    constant SoftcappedArgmaxParams &p [[buffer(3)]],
    \\    uint tid [[thread_index_in_threadgroup]]
    \\) {
    \\    float best = -INFINITY;
    \\    uint best_token = 0xffffffffu;
    \\    for (uint i = tid; i < p.count; i += 512u) {
    \\        const float total = float(bfloat(float(base[i]) + float(bias[i])));
    \\        const float score = float(bfloat(precise::tanh(total / p.cap) * p.cap));
    \\        if (isfinite(score) && antfly_block_argmax_better(score, i, best, best_token)) {
    \\            best = score;
    \\            best_token = i;
    \\        }
    \\    }
    \\    for (uint offset = 16u; offset > 0u; offset /= 2u) {
    \\        const float other = simd_shuffle_down(best, offset);
    \\        const uint other_token = simd_shuffle_down(best_token, offset);
    \\        if (antfly_block_argmax_better(other, other_token, best, best_token)) {
    \\            best = other;
    \\            best_token = other_token;
    \\        }
    \\    }
    \\    threadgroup float scores[16];
    \\    threadgroup uint tokens[16];
    \\    if ((tid & 31u) == 0u) {
    \\        scores[tid / 32u] = best;
    \\        tokens[tid / 32u] = best_token;
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (tid == 0u) {
    \\        for (uint w = 1u; w < 16u; ++w) {
    \\            if (antfly_block_argmax_better(scores[w], tokens[w], best, best_token)) {
    \\                best = scores[w];
    \\                best_token = tokens[w];
    \\            }
    \\        }
    \\        destination[p.destination] = best_token;
    \\    }
    \\}
    \\
;

pub const entries = [_][]const u8{
    "antfly_weighted_four_rows_rms_bf16",
    "antfly_residual_add_rms_bf16",
    "antfly_head_rms_neox_rope_d128_bf16",
    "antfly_swiglu_separate_bf16",
    "antfly_bshd_block_gqa_d128_bf16",
    "antfly_low_rank_recurrent_gate_bf16",
    "antfly_gather_indexed_row_bf16",
    "antfly_softcapped_sum_argmax_bf16",
};

const std = @import("std");

test "block decoder Metal source marks every entry once" {
    for (entries) |name| {
        var marker_buf: [128]u8 = undefined;
        const marker = try std.fmt.bufPrint(&marker_buf, "native-program:entry {s}\n", .{name});
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, marker));
        var kernel_buf: [128]u8 = undefined;
        const kernel = try std.fmt.bufPrint(&kernel_buf, "kernel void {s}(", .{name});
        try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, kernel));
    }
}
