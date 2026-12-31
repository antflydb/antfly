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

//! Online attention arithmetic shared across native schedules. Call sites retain
//! their maximum reduction, empty-tile guards and probability storage rounding.
const f = @import("fexpr.zig");
const math = @import("native_math.zig");
pub const Online = struct {
    pub const max_delta = f.operand("old_max").minus(f.operand("new_max"));
    pub const correction = max_delta.expOf();
    pub const probability = f.operand("score").minus(f.operand("new_max")).expOf();
    pub const mass = f.operand("old_sum").times(f.operand("correction")).plus(f.operand("tile_sum"));
    pub inline fn updateMass(old_sum: f32, correction_: f32, tile_sum: f32) f32 {
        return mass.evaluate(math.ScalarMath, .{ .value = old_sum, .old_sum = old_sum, .correction = correction_, .tile_sum = tile_sum });
    }
};

pub const CausalWindow = struct {
    pub const KeySpan = struct { begin: usize, end: usize };

    /// Logical key indices for a contiguous group of queries. A future-key
    /// override still needs its own per-key mask inside the returned span.
    pub fn keySpan(first_query: usize, last_query: usize, key_offset: usize, key_count: usize, window: usize, may_see_future: bool) KeySpan {
        const end = if (may_see_future)
            key_count
        else if (last_query < key_offset)
            0
        else
            @min(key_count, (last_query - key_offset) +| 1);
        const begin = if (window == 0) 0 else (first_query -| (window - 1)) -| key_offset;
        return .{ .begin = @min(begin, end), .end = end };
    }
    /// Start at the tile containing the oldest possibly visible key. Physical
    /// page mapping and the per-query mask still apply to the boundary tile.
    pub const metal_tile_start_fmt =
        \\    uint kc_start = 0u; if (p.swa_scan_clamp != 0u && p.sliding_window != 0u) {{ const uint window_minus_one = p.sliding_window - 1u; const uint earliest_live_key = tile_first_q >= window_minus_one ? tile_first_q - window_minus_one : 0u; if (earliest_live_key > p.kv_position_offset) {{ const uint earliest_logical_key = earliest_live_key - p.kv_position_offset; kc_start = (earliest_logical_key / {d}u) * {d}u; }} }}
        \\
    ;

    /// Native U32 phases. Callers retain zero initialization, empty/query
    /// guards and replay admission. Arguments are side-effect-free names or
    /// lvalues; the native wrapping add/subtract association is intentional.
    pub fn cudaSource() []const u8 {
        return
        \\#ifndef ANTFLY_CAUSAL_KEY_WINDOW_PHASES
        \\#define ANTFLY_CAUSAL_KEY_WINDOW_PHASES
        \\#define ANTFLY_CAUSAL_KEY_END(TempType, Query, Count, Offset, End) \
        \\    TempType visible = Query - Offset + 1u; \
        \\    End = visible < Count ? visible : Count;
        \\#define ANTFLY_CAUSAL_WINDOW_START(TempType, Query, Window, Offset, Begin, End) \
        \\    TempType window_start_abs = (Query + 1u > Window) ? (Query + 1u - Window) : 0u; \
        \\    if (window_start_abs > Offset) { \
        \\        Begin = window_start_abs - Offset; \
        \\        if (Begin > End) Begin = End; \
        \\    }
        \\#define ANTFLY_CAUSAL_KEY_WINDOW(TempType, Query, Count, Offset, Window, Begin, End) \
        \\    ANTFLY_CAUSAL_KEY_END(TempType, Query, Count, Offset, End) \
        \\    if (Window != 0u) { \
        \\        ANTFLY_CAUSAL_WINDOW_START(TempType, Query, Window, Offset, Begin, End) \
        \\    }
        \\#endif
        \\
        ;
    }
    pub fn contains(query: u32, key: u32, window: u32) bool {
        return key <= query and (window == 0 or query - key < window);
    }
    pub fn native(comptime query: []const u8, comptime key: []const u8, comptime window: []const u8) []const u8 {
        return key ++ " <= " ++ query ++ " && (" ++ window ++ " == 0u || (" ++ query ++ " - " ++ key ++ ") < " ++ window ++ ")";
    }
};

pub fn cudaOnlineRow64() []const u8 {
    return @import("source_template.zig").render(
        \\#define ANTFLY_CUDA_ATTENTION_ONLINE_ROW64(Exp, ProbabilityStore) \
        \\    for (unsigned int shift = 16u; shift; shift >>= 1u) \
        \\        next_max = fmaxf(next_max, __shfl_down_sync(0xffffffffu, next_max, shift)); \
        \\    next_max = fmaxf(maximum[row], __shfl_sync(0xffffffffu, next_max, 0u)); \
        \\    const float a = isfinite(maximum[row]) ? {{correction}} : 0.0f; \
        \\    float sum = 0.0f; \
        \\    _Pragma("unroll") \
        \\    for (unsigned int j = 0u; j < 2u; ++j) { \
        \\        const float p = isfinite(next_max) ? {{probability}} : 0.0f; \
        \\        ProbabilityStore \
        \\        sum += p; \
        \\    } \
        \\    for (unsigned int shift = 16u; shift; shift >>= 1u) \
        \\        sum += __shfl_down_sync(0xffffffffu, sum, shift); \
        \\    if (lane == 0u) { \
        \\        alpha[row] = a; \
        \\        denominator[row] = {{mass}}; \
        \\        maximum[row] = next_max; \
        \\    }
        \\
    , .{
        .correction = Online.correction.renderNative(.{ .exp = "Exp" }, .{ .old_max = "maximum[row]", .new_max = "next_max" }, null),
        .probability = Online.probability.renderNative(.{ .exp = "Exp" }, .{ .score = "values[j]", .new_max = "next_max" }, null),
        .mass = Online.mass.renderNative(.{}, .{ .old_sum = "denominator[row]", .correction = "a", .tile_sum = "sum" }, null),
    });
}

/// Full-page HD64 attention may pack Q, K and V into one half-precision
/// bank per in-flight Metal command buffer. Admission and the producer share
/// the maximum sequence and row alignment, independent of a tuning preset.
pub const PackedVisionQkv = struct {
    pub const max_rows: usize = 65_536;
    pub const min_rows: usize = 257;
    pub const row_tile: usize = 128;
    pub const max_batch: usize = 4;
    pub const head_dim: usize = 64;
    pub const banks: usize = 2;
    pub const planes: usize = 3;

    pub fn paddedRows(rows: usize) usize {
        return @import("std").mem.alignForward(usize, rows, row_tile);
    }

    pub fn bankBytes(batch: usize, rows: usize, heads: usize, dim: usize) ?usize {
        if (batch == 0 or batch > max_batch or rows < min_rows or rows > max_rows or
            (heads != 12 and heads != 16) or dim != head_dim) return null;
        return batch * paddedRows(rows) * heads * dim * planes * @sizeOf(u16);
    }

    pub const header = @import("std").fmt.comptimePrint(
        "#define ANTFLY_VISION_QKV_MAX_ROWS {d}u\n#define ANTFLY_VISION_QKV_MIN_ROWS {d}u\n#define ANTFLY_VISION_QKV_ROW_TILE {d}u\n#define ANTFLY_VISION_QKV_MAX_BATCH {d}u\n#define ANTFLY_VISION_QKV_HEAD_DIM {d}u\n#define ANTFLY_VISION_QKV_BANKS {d}u\n#define ANTFLY_VISION_QKV_PLANES {d}u\n",
        .{ max_rows, min_rows, row_tile, max_batch, head_dim, banks, planes },
    );
};

/// Qualified relative-attention schedule: each warp owns a query and retains
/// two head coordinates. Launch admission and device guards share this owner.
pub const RelativeRow64 = struct {
    pub const threads = 256;
    pub const queries_per_group = threads / 32;
    pub const head_dim = 64;
    pub const max_sequence = 512;
    pub fn supports(batch: usize, sequence: usize, heads: usize, width: usize) bool {
        return batch != 0 and sequence != 0 and sequence <= max_sequence and heads != 0 and width == head_dim;
    }
    pub fn blocks(batch: usize, sequence: usize, heads: usize) error{InvalidLayout}!usize {
        const std = @import("std");
        if (!supports(batch, sequence, heads, head_dim)) return error.InvalidLayout;
        const groups = sequence / queries_per_group + @intFromBool(sequence % queries_per_group != 0);
        const rows = std.math.mul(usize, batch, heads) catch return error.InvalidLayout;
        return std.math.mul(usize, rows, groups) catch error.InvalidLayout;
    }
    /// Shared warp-striped relative attention schedule. Half storage retains
    /// its 256-token admission and left-associated six-term score; F32 retains
    /// the 512-token schedule and independent per-product accumulation.
    pub const Storage = enum { f16, f32 };
    pub fn cudaStream(comptime storage: Storage) []const u8 {
        return @import("source_template.zig").render(
            \\    constexpr unsigned int kWarpsPerBlock = {{queries}}u;
            \\    constexpr unsigned int kHeadDim = {{head_dim}}u;
            \\    if (seq_len == 0u || seq_len > {{max_sequence}}u || head_dim != kHeadDim || blockDim.x != {{threads}}u) return;
            \\
            \\    const unsigned int lane = threadIdx.x & 31u;
            \\    const unsigned int warp = threadIdx.x >> 5u;
            \\    const unsigned int block = blockIdx.x;
            \\    const unsigned int query_group = block % ((seq_len + kWarpsPerBlock - 1u) / kWarpsPerBlock);
            \\    const unsigned int bh = block / ((seq_len + kWarpsPerBlock - 1u) / kWarpsPerBlock);
            \\    const unsigned int head = bh % num_heads;
            \\    const unsigned int b = bh / num_heads;
            \\    const unsigned int qi = query_group * kWarpsPerBlock + warp;
            \\    if (b >= batch || qi >= seq_len) return;
            \\
            \\    const unsigned int hidden = num_heads * head_dim;
            \\    const unsigned int head_off = head * head_dim;
            \\    const unsigned int q_base = (b * seq_len + qi) * hidden + head_off;
            \\    const float scale = rsqrtf((float)head_dim * 3.0f);
            \\    const float q0 = {{load_begin}}q[q_base + lane]{{load_end}};
            \\    const float q1 = {{load_begin}}q[q_base + lane + 32u]{{load_end}};
            \\
            \\    float running_max = -3.402823466e+38f;
            \\    float running_sum = 0.0f;
            \\    float value0 = 0.0f;
            \\    float value1 = 0.0f;
            \\    for (unsigned int ki = 0u; ki < seq_len; ++ki) {
            \\        if (mask[b * seq_len + ki] == 0ll) continue;
            \\        const unsigned int k_base = (b * seq_len + ki) * hidden + head_off;
            \\        const unsigned int rel_idx = qi + seq_len - 1u - ki;
            \\        const unsigned int rel_base = rel_idx * hidden + head_off;
            \\        const float k0 = {{load_begin}}k[k_base + lane]{{load_end}};
            \\        const float k1 = {{load_begin}}k[k_base + lane + 32u]{{load_end}};
            \\        const float kr0 = {{load_begin}}k_r[rel_base + lane]{{load_end}};
            \\        const float kr1 = {{load_begin}}k_r[rel_base + lane + 32u]{{load_end}};
            \\        const float qr0 = {{load_begin}}q_r[rel_base + lane]{{load_end}};
            \\        const float qr1 = {{load_begin}}q_r[rel_base + lane + 32u]{{load_end}};
            \\{{score}}
            \\        score += __shfl_down_sync(0xffffffffu, score, 16);
            \\        score += __shfl_down_sync(0xffffffffu, score, 8);
            \\        score += __shfl_down_sync(0xffffffffu, score, 4);
            \\        score += __shfl_down_sync(0xffffffffu, score, 2);
            \\        score += __shfl_down_sync(0xffffffffu, score, 1);
            \\        score = __shfl_sync(0xffffffffu, score, 0) * scale;
            \\
            \\        const float next_max = fmaxf(running_max, score);
            \\        const float alpha = expf(running_max - next_max);
            \\        const float beta = expf(score - next_max);
            \\        value0 = value0 * alpha + beta * {{load_begin}}v[k_base + lane]{{load_end}};
            \\        value1 = value1 * alpha + beta * {{load_begin}}v[k_base + lane + 32u]{{load_end}};
            \\        running_sum = running_sum * alpha + beta;
            \\        running_max = next_max;
            \\    }
            \\    const float inv_sum = running_sum > 0.0f ? 1.0f / running_sum : 0.0f;
            \\    dst[q_base + lane] = value0 * inv_sum;
            \\    dst[q_base + lane + 32u] = value1 * inv_sum;
        , .{
            .queries = @import("std").fmt.comptimePrint("{d}", .{queries_per_group}),
            .head_dim = @import("std").fmt.comptimePrint("{d}", .{head_dim}),
            .threads = @import("std").fmt.comptimePrint("{d}", .{threads}),
            .max_sequence = @import("std").fmt.comptimePrint("{d}", .{if (storage == .f16) 256 else max_sequence}),
            .load_begin = if (storage == .f16) "__half2float(__ushort_as_half(" else "",
            .load_end = if (storage == .f16) "))" else "",
            .score = if (storage == .f16)
                "        float score = q0 * k0 + q1 * k1 + q0 * kr0 + q1 * kr1 + qr0 * k0 + qr1 * k1;"
            else
                "        // Preserve the fused FP32 kernel's per-lane accumulation order.\n" ++
                    "        float score = 0.0f;\n" ++ @import("native_projection.zig").accumulate(&.{
                    .{ .left = "q0", .right = "k0" }, .{ .left = "q0", .right = "kr0" }, .{ .left = "qr0", .right = "k0" },
                    .{ .left = "q1", .right = "k1" }, .{ .left = "q1", .right = "kr1" }, .{ .left = "qr1", .right = "k1" },
                }, .termwise, "score"),
        });
    }
    pub const header = @import("std").fmt.comptimePrint(
        "#define ANTFLY_RELATIVE_ROW64_THREADS {d}u\n#define ANTFLY_RELATIVE_ROW64_QUERIES {d}u\n#define ANTFLY_RELATIVE_ROW64_HEAD_DIM {d}u\n#define ANTFLY_RELATIVE_ROW64_MAX_SEQUENCE {d}u\n",
        .{ threads, queries_per_group, head_dim, max_sequence },
    );
};

/// Device scalar replay preserves the native load order. Serial consumers do
/// not acquire total_sequence_len, which may be unused/stale on that schedule.
pub const DecodeReplay = struct {
    pub fn cudaSource() []const u8 {
        return
        \\#ifndef ANTFLY_DECODE_REPLAY_PHASES
        \\#define ANTFLY_DECODE_REPLAY_PHASES
        \\#define ANTFLY_DECODE_REPLAY_KV(Scalars) \
        \\    kv_position_offset = Scalars[4]; \
        \\    query_position_offset = Scalars[1]; \
        \\    kv_seq_len = Scalars[2];
        \\#define ANTFLY_DECODE_REPLAY_TOTAL(Scalars) \
        \\    ANTFLY_DECODE_REPLAY_KV(Scalars) \
        \\    total_sequence_len = Scalars[3];
        \\#endif
        \\
        ;
    }
};

test "causal window span keeps exactly the keys visible to a contiguous query group" {
    const std = @import("std");
    for (0..7) |first| for (first..7) |last| {
        for (0..7) |offset| for (0..7) |count| for (0..7) |window| {
            const span = CausalWindow.keySpan(first, last, offset, count, window, false);
            const override = CausalWindow.keySpan(first, last, offset, count, window, true);
            for (0..count) |key| {
                var visible = false;
                for (first..last + 1) |query| {
                    visible = visible or CausalWindow.contains(@intCast(query), @intCast(offset + key), @intCast(window));
                }
                try std.testing.expectEqual(visible, key >= span.begin and key < span.end);
                try std.testing.expectEqual(window == 0 or offset + key + window > first, key >= override.begin and key < override.end);
            }
        };
    };
}

/// Online BF16 training and inference share one CUDA block layout. The
/// head-major adapter supplies the efficient tiles and launch width. Prefix
/// and Flash schedules preserve their own traversal and rounding rules.
pub const OnlineBf16 = struct {
    pub const prefix_tile = 64;
    pub const flash_keys = 64;
    pub const mma = 16;

    pub const cuda_rows =
        \\// A BF16 attention value GEMM consumes unnormalized softmax weights in BF16;
        \\// its normalization denominator remains F32. Keep this storage boundary typed
        \\// and shared by scalar/tail and tensor-core traversals.
        \\__device__ __forceinline__ __nv_bfloat16 antfly_attention_probability_bf16(float probability) {
        \\    return __float2bfloat16_rn(probability);
        \\}
        \\
        \\// Numerical schedules selected by the typed attention descriptor, independent
        \\// of model names. F32 row policies above retain their original arithmetic.
        \\enum class AntflyAttentionSchedule : unsigned { FlashBF16 = 0, EfficientBF16 = 1 };
        \\__device__ __forceinline__ float antfly_attention_log2_score(float x) {
        \\    return __fmul_rn(x, 1.4426950408889634074f);
        \\}
        \\__device__ __forceinline__ float antfly_attention_exp2_bf16(float x) {
        \\    // Match the declared CUDA exp2f node; do not substitute the approximate
        \\    // FTZ instruction or change compiler flags for unrelated F32 programs.
        \\    return exp2f(x);
        \\}
        \\template<AntflyAttentionSchedule Schedule>
        \\__device__ __forceinline__ float antfly_attention_exponent_bf16(float score, float maximum, float flash_log2_scale) {
        \\    if (Schedule == AntflyAttentionSchedule::FlashBF16)
        \\        return antfly_attention_exp2_bf16(__fsub_rn(__fmul_rn(score, flash_log2_scale), __fmul_rn(maximum, flash_log2_scale)));
        \\    return antfly_attention_exp2_bf16(__fsub_rn(score, maximum));
        \\}
        \\template<AntflyAttentionSchedule Schedule>
        \\__device__ __forceinline__ float antfly_attention_rescale_bf16(float previous, float maximum, float flash_log2_scale) {
        \\    const float delta = __fsub_rn(previous, maximum);
        \\    return antfly_attention_exp2_bf16(Schedule == AntflyAttentionSchedule::FlashBF16 ? __fmul_rn(delta, flash_log2_scale) : delta);
        \\}
        \\
        \\// CUTLASS-compatible BF16 K8 accumulator quantum. This is deliberately not a
        \\// K16 MMA followed by an independent partial-sum merge.
        \\__device__ __forceinline__ void antfly_attention_mma_bf16_k8(float (&c)[4], unsigned a0, unsigned a1, unsigned b0) {
        \\    asm volatile("mma.sync.aligned.m16n8k8.row.col.f32.bf16.bf16.f32 "
        \\        "{%0,%1,%2,%3}, {%4,%5}, {%6}, {%0,%1,%2,%3};"
        \\        : "+f"(c[0]), "+f"(c[1]), "+f"(c[2]), "+f"(c[3]) : "r"(a0), "r"(a1), "r"(b0));
        \\}
        \\
    ;

    pub fn cudaHeader(comptime plan: type) []const u8 {
        if (plan.query_tile != mma or plan.threads != 128 or plan.key_tile != plan.threads)
            @compileError("unsupported BF16 attention CTA shape");
        const fmt = @import("std").fmt.comptimePrint;
        return @import("source_template.zig").render(
            \\#pragma once
            \\
            \\#include <mma.h>
            \\#include "row_program.cuh"
            \\
            \\__device__ __forceinline__ void antfly_attention_mma_bf16_k16(float (&c)[4], const unsigned (&a)[4], unsigned b0, unsigned b1) {
            \\    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.bf16.bf16.f32 "
            \\        "{%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};"
            \\        : "+f"(c[0]), "+f"(c[1]), "+f"(c[2]), "+f"(c[3])
            \\        : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b0), "r"(b1));
            \\}
            \\
            \\// A warp owns both 8-row halves of an unmasked head-major tile. Its
            \\// four-lane rows carry the online denominator, scores and output in
            \\// registers. K16 fragments zero-fill only the final incomplete channel group.
            \\template<unsigned D, unsigned KT, bool Split = false>
            \\__device__ __forceinline__ void antfly_attention_warp_bf16(
            \\    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k, const __nv_bfloat16* v,
            \\    unsigned rows, float* lse, float scale, float log2_scale) {
            \\    static_assert(D % 8 == 0 && KT % 16 == 0);
            \\    if (Split && (rows <= KT || rows > 2 * KT)) return;
            \\    const unsigned lane = threadIdx.x % 32, r = lane / 4, col = (lane % 4) * 2;
            \\    const unsigned qt = (blockIdx.y * (blockDim.x / 32) + threadIdx.x / 32) * 16;
            \\    if (qt >= rows) return;
            \\    const size_t base = (size_t)blockIdx.z * rows;
            \\    constexpr unsigned N = KT / 8, C = D / 8;
            \\    auto pair = [&](const __nv_bfloat16* x, unsigned row, unsigned d) {
            \\        return row < rows && d < D ? *reinterpret_cast<const unsigned*>(x + (base + row) * D + d) : 0u;
            \\    };
            \\    unsigned query[(C + 1) / 2][4];
            \\    #pragma unroll
            \\    for (unsigned d = 0; d < C; d += 2) {
            \\        #pragma unroll
            \\        for (unsigned j = 0; j < 4; ++j)
            \\            query[d / 2][j] = pair(q, qt + r + (j % 2) * 8, (d + j / 2) * 8 + col);
            \\    }
            \\    float sums[2] = {}, maxima[2] = {-INFINITY, -INFINITY}, acc[C][4] = {};
            \\    // A two-part schedule normalizes each tile independently. Keep its
            \\    // first result in F32 until the final log-sum-exp merge.
            \\    float partial[Split ? C : 1][4] = {}, partition[2] = {};
            \\    for (unsigned t = (rows + KT - 1) / KT; t; --t) {
            \\        const unsigned kt = Split ? (2 - t) * KT : (t - 1) * KT;
            \\        if constexpr (Split) {
            \\            #pragma unroll
            \\            for (unsigned h = 0; h < 2; ++h) {
            \\                if (t == 1) {
            \\                    float sum = sums[h];
            \\                    sum += __shfl_xor_sync(0xffffffffu, sum, 2);
            \\                    sum += __shfl_xor_sync(0xffffffffu, sum, 1);
            \\                    partition[h] = __fmaf_rn(maxima[h], scale, __logf(sum));
            \\                    for (unsigned d = 0; d < C; ++d)
            \\                        for (unsigned j = 0; j < 2; ++j)
            \\                            partial[d][2 * h + j] = acc[d][2 * h + j] * (1.0f / sum);
            \\                }
            \\                for (unsigned d = 0; d < C; ++d)
            \\                    for (unsigned j = 0; j < 2; ++j) acc[d][2 * h + j] = 0;
            \\                sums[h] = 0;
            \\                maxima[h] = -INFINITY;
            \\            }
            \\        }
            \\        float score[N][4] = {};
            \\        #pragma unroll
            \\        for (unsigned n = 0; n < N; ++n) {
            \\            const unsigned key = kt + n * 8 + r;
            \\            #pragma unroll
            \\            for (unsigned d = 0; d < C; d += 2)
            \\                antfly_attention_mma_bf16_k16(score[n], query[d / 2], pair(k, key, d * 8 + col), pair(k, key, d * 8 + 8 + col));
            \\        }
            \\        unsigned prob[N / 2][4];
            \\        #pragma unroll
            \\        for (unsigned h = 0; h < 2; ++h) {
            \\            float m = maxima[h];
            \\            #pragma unroll
            \\            for (unsigned n = 0; n < N; ++n) {
            \\                for (unsigned j = 0; j < 2; ++j) {
            \\                    float& x = score[n][2 * h + j];
            \\                    if (kt + 8 * n + col + j >= rows) x = -INFINITY;
            \\                    m = fmaxf(m, x);
            \\                }
            \\            }
            \\            m = fmaxf(m, __shfl_xor_sync(0xffffffffu, m, 2));
            \\            m = fmaxf(m, __shfl_xor_sync(0xffffffffu, m, 1));
            \\            constexpr auto schedule = AntflyAttentionSchedule::FlashBF16;
            \\            const float alpha = antfly_attention_rescale_bf16<schedule>(maxima[h], m, log2_scale);
            \\            maxima[h] = m;
            \\            #pragma unroll
            \\            for (unsigned d = 0; d < C; ++d) {
            \\                acc[d][2 * h] *= alpha;
            \\                acc[d][2 * h + 1] *= alpha;
            \\            }
            \\            #pragma unroll
            \\            for (unsigned n = 0; n < N; ++n) {
            \\                const float a = antfly_attention_exponent_bf16<schedule>(score[n][2 * h], m, log2_scale);
            \\                const float b = antfly_attention_exponent_bf16<schedule>(score[n][2 * h + 1], m, log2_scale);
            \\                sums[h] = (n ? sums[h] + a : __fmaf_rn(sums[h], alpha, a)) + b;
            \\                prob[n / 2][(n % 2) * 2 + h] = __bfloat16_as_ushort(antfly_attention_probability_bf16(a)) |
            \\                    (unsigned(__bfloat16_as_ushort(antfly_attention_probability_bf16(b))) << 16);
            \\            }
            \\        }
            \\        #pragma unroll
            \\        for (unsigned n = 0; n < N; n += 2) {
            \\            #pragma unroll
            \\            for (unsigned d = 0; d < C; ++d) {
            \\                unsigned val[2];
            \\                for (unsigned j = 0; j < 2; ++j) {
            \\                    const unsigned key = kt + (n + j) * 8 + col;
            \\                    const size_t i = (base + key) * D + d * 8 + r;
            \\                    const unsigned lo = key < rows ? __bfloat16_as_ushort(v[i]) : 0u;
            \\                    const unsigned hi = key + 1 < rows ? __bfloat16_as_ushort(v[i + D]) : 0u;
            \\                    val[j] = lo | (hi << 16);
            \\                }
            \\                antfly_attention_mma_bf16_k16(acc[d], prob[n / 2], val[0], val[1]);
            \\            }
            \\        }
            \\    }
            \\    #pragma unroll
            \\    for (unsigned h = 0; h < 2; ++h) {
            \\        float sum = sums[h];
            \\        sum += __shfl_xor_sync(0xffffffffu, sum, 2);
            \\        sum += __shfl_xor_sync(0xffffffffu, sum, 1);
            \\        const unsigned row = qt + r + h * 8;
            \\        if (row >= rows) continue;
            \\        float log_z = __fmaf_rn(maxima[h], scale, __logf(sum));
            \\        float w1 = 0, w2 = 1;
            \\        if constexpr (Split) {
            \\            const float m = fmaxf(partition[h], log_z);
            \\            // Partition merge uses full logf/expf, while each tile uses __logf.
            \\            const float merged = m + logf(expf(partition[h] - m) + expf(log_z - m));
            \\            w1 = expf(partition[h] - merged);
            \\            w2 = expf(log_z - merged);
            \\            log_z = merged;
            \\        }
            \\        if (lse && !col) lse[base + row] = log_z;
            \\        const float inv = 1.0f / sum;
            \\        #pragma unroll
            \\        for (unsigned d = 0; d < C; ++d) {
            \\            for (unsigned j = 0; j < 2; ++j) {
            \\                float& x = acc[d][2 * h + j];
            \\                x *= inv;
            \\                if constexpr (Split) x = __fmaf_rn(x, w2, partial[d][2 * h + j] * w1);
            \\            }
            \\            *reinterpret_cast<__nv_bfloat162*>(out + (base + row) * D + d * 8 + col) = __floats2bfloat162_rn(acc[d][2 * h], acc[d][2 * h + 1]);
            \\        }
            \\    }
            \\}
            \\
            \\// Generic BF16 online attention schedules. The policy is an explicit numerical
            \\// descriptor: both use full-K Tensor Core accumulation with their source
            \\// key-block sizes, traversal, row-reduction and normalization ownership.
            \\// RF keeps the scaled F32 output live through the next PV MMA. The legacy
            \\// gmem schedules retain their original tiles, lane mapping and epilogues.
            \\template<AntflyAttentionSchedule Schedule, unsigned Dim, bool PrefixKeys>
            \\struct AntflyAttentionTileTraits {
            \\    static constexpr bool output_in_rf = PrefixKeys;
            \\    static constexpr unsigned query_tile = output_in_rf ? {{prefix_tile}} : {{queries}};
            \\    static constexpr unsigned key_tile = output_in_rf ? {{prefix_tile}}
            \\        : Schedule == AntflyAttentionSchedule::FlashBF16 ? {{flash_keys}} : {{keys}};
            \\    static_assert(!output_in_rf || (Schedule == AntflyAttentionSchedule::EfficientBF16 && Dim == 64),
            \\                  "RF prefix schedule requires BF16 HD64");
            \\};
            \\template<AntflyAttentionSchedule Schedule, unsigned Dim, bool Split = false, bool PrefixKeys = false>
            \\__device__ __forceinline__ void antfly_attention_block_bf16(
            \\    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k,
            \\    const __nv_bfloat16* v, const long long* mask, unsigned batch,
            \\    unsigned seq, unsigned source_seq, unsigned q_heads, unsigned kv_heads,
            \\    unsigned local_radius, float* partial_output, float* partial_lse, unsigned split_count,
            \\    unsigned query_sequence = 0, float score_scale = 1.0f) {
            \\    using namespace nvcuda;
            \\    using Tile = AntflyAttentionTileTraits<Schedule, Dim, PrefixKeys>;
            \\    static_assert(!PrefixKeys || !Split, "RF prefix attention has no split-output ABI");
            \\    constexpr bool KeepOutputInRF = Tile::output_in_rf;
            \\    constexpr unsigned QT = Tile::query_tile, KT = Tile::key_tile, MMA = {{mma}}, THREADS = {{threads}}, WARPS = {{warps}};
            \\    constexpr unsigned dim = Dim;
            \\    const unsigned tid = threadIdx.x, warp = tid >> 5, lane = tid & 31;
            \\    const unsigned query_row_base = KeepOutputInRF ? warp * MMA : 0;
            \\    // The unscaled efficient schedule uses its original single-argument
            \\    // log2 conversion. Keep the static scale on the scaled paths only.
            \\    const bool scaled = KeepOutputInRF ||
            \\        (Schedule == AntflyAttentionSchedule::EfficientBF16 && score_scale != 1.0f);
            \\    const float log2_scale = scaled ? __fmul_rn(score_scale, 1.4426950408889634074f) : 1.0f;
            \\    const unsigned qh = blockIdx.x, qt = blockIdx.y * QT;
            \\    const unsigned b = Split ? blockIdx.z % batch : blockIdx.z;
            \\    const unsigned split = Split ? blockIdx.z / batch : 0;
            \\    if (blockDim.x != THREADS || b >= batch || qh >= q_heads || qt >= seq || source_seq == 0 || source_seq > seq ||
            \\        (!PrefixKeys && ((dim != 256 && dim != 512) || (kv_heads != 1 && kv_heads != 2)))) return;
            \\    // Prefix keys do not imply invalid padded query rows. Keep independent
            \\    // extents while reusing the same BSHD loads and Efficient K8 arithmetic.
            \\    const unsigned query_limit = PrefixKeys ? query_sequence : source_seq;
            \\    if (PrefixKeys && (dim != 64 || kv_heads != q_heads || query_limit == 0 || query_limit > seq)) return;
            \\    const unsigned valid_rows = min(QT, seq - qt), kvh = qh * kv_heads / q_heads;
            \\    extern __shared__ unsigned char storage[];
            \\    __nv_bfloat16* qs = reinterpret_cast<__nv_bfloat16*>(storage);
            \\    __nv_bfloat16* kvs = qs + QT * dim;
            \\    // Efficient QK/PV read K/V directly. The gmem schedule overlays QS and
            \\    // dead scores with previous output. RF instead keeps QS immutable and
            \\    // carries output in registers, so it needs no overlay padding.
            \\    constexpr unsigned KV_BYTES = KeepOutputInRF ? 0 : Schedule == AntflyAttentionSchedule::FlashBF16
            \\        ? MMA * dim * 2
            \\        : (QT * dim * 4 > QT * dim * 2 + QT * KT * 4
            \\            ? QT * dim * 4 - QT * dim * 2 - QT * KT * 4 : 0);
            \\    float* scores = reinterpret_cast<float*>(reinterpret_cast<unsigned char*>(kvs) + KV_BYTES);
            \\    __nv_bfloat16* probs = reinterpret_cast<__nv_bfloat16*>(scores + QT * KT);
            \\    float* running_max = reinterpret_cast<float*>(probs + QT * KT);
            \\    float* running_sum = running_max + QT; // Four Flash partials, one efficient sum.
            \\    float* alpha = running_sum + QT * 4;
            \\    for (unsigned i = tid; i < QT * dim; i += THREADS) {
            \\        const unsigned row = i / dim, d = i % dim;
            \\        const bool live = row < valid_rows && qt + row < query_limit && (!mask || mask[(size_t)b * seq + qt + row]);
            \\        qs[i] = live ? q[(((size_t)b * seq + qt + row) * q_heads + qh) * dim + d]
            \\                     : __float2bfloat16_rn(0.0f);
            \\    }
            \\    if (tid < QT) running_max[tid] = -INFINITY;
            \\    // Keep the legacy row phase literally predicated by the original tid.
            \\    // Only RF introduces a second row pass. Its local tid shadows the outer
            \\    // lane for this phase alone; threadIdx.x avoids self-initialization.
            \\#define ANTFLY_BF16_ATTENTION_ROW_PHASE(...) \
            \\    if constexpr (!KeepOutputInRF) { \
            \\        if (tid < QT * 4) { __VA_ARGS__ } \
            \\    } else { \
            \\        _Pragma("unroll") \
            \\        for (unsigned row_pass = 0; row_pass < (QT * 4 + THREADS - 1) / THREADS; ++row_pass) { \
            \\            const unsigned tid = threadIdx.x + row_pass * THREADS; \
            \\            if (tid < QT * 4) { __VA_ARGS__ } \
            \\        } \
            \\    }
            \\    ANTFLY_BF16_ATTENTION_ROW_PHASE(running_sum[tid] = 0.0f;);
            \\    __syncthreads();
            \\    float out_frag[8][2][4] = {};
            \\    const unsigned fragments = KeepOutputInRF ? dim / MMA : dim / (MMA * WARPS);
            \\    unsigned first = 0, last = source_seq;
            \\    if (local_radius) {
            \\        first = qt > local_radius ? qt - local_radius : 0;
            \\        last = min(source_seq, qt + valid_rows + local_radius);
            \\    }
            \\    first = (first / KT) * KT;
            \\    if (Split) {
            \\        const unsigned blocks = (source_seq + KT - 1) / KT;
            \\        const unsigned per_split = (blocks + split_count - 1) / split_count;
            \\        first = max(first, split * per_split * KT);
            \\        last = min(last, min(blocks, (split + 1) * per_split) * KT);
            \\    }
            \\    first = min(first, ((last + KT - 1) / KT) * KT);
            \\    const unsigned tiles = (last + KT - 1) / KT - first / KT;
            \\    for (unsigned tile = 0; tile < tiles; ++tile) {
            \\        const unsigned kt = first + (Schedule == AntflyAttentionSchedule::FlashBF16 ? tiles - 1 - tile : tile) * KT;
            \\        // Only the gmem schedule overlays QS with previous output. RF keeps
            \\        // the original BF16 queries live in shared memory across key blocks.
            \\        if (Schedule == AntflyAttentionSchedule::EfficientBF16 && !KeepOutputInRF) {
            \\            for (unsigned i = tid; i < QT * dim; i += THREADS) {
            \\                const unsigned row = i / dim, d = i % dim;
            \\                const bool live = row < valid_rows && qt + row < query_limit && (!mask || mask[(size_t)b * seq + qt + row]);
            \\                qs[i] = live ? q[(((size_t)b * seq + qt + row) * q_heads + qh) * dim + d]
            \\                             : __float2bfloat16_rn(0.0f);
            \\            }
            \\            __syncthreads();
            \\        }
            \\        // Each warp owns independent 16-key score columns. Every score keeps
            \\        // its original full ordered K8/K16 accumulator; no split-K summation.
            \\        if (Schedule == AntflyAttentionSchedule::EfficientBF16) {
            \\            for (unsigned sub = KeepOutputInRF ? 0 : warp * MMA; sub < KT; sub += KeepOutputInRF ? MMA : WARPS * MMA) {
            \\                float sf[2][4] = {};
            \\                #pragma unroll
            \\                for (unsigned d = 0; d < dim; d += 8) {
            \\                    const unsigned row = lane / 4, column = (lane % 4) * 2;
            \\                    const unsigned a0 = *reinterpret_cast<const unsigned*>(qs + (query_row_base + row) * dim + d + column);
            \\                    const unsigned a1 = *reinterpret_cast<const unsigned*>(qs + (query_row_base + row + 8) * dim + d + column);
            \\                    #pragma unroll
            \\                    for (unsigned half = 0; half < 2; ++half) {
            \\                        const unsigned key = kt + sub + half * 8 + row;
            \\                        const bool live = key < source_seq && (!mask || mask[(size_t)b * seq + key]);
            \\                        const unsigned b0 = live
            \\                            ? *reinterpret_cast<const unsigned*>(k + (((size_t)b * seq + key) * kv_heads + kvh) * dim + d + column)
            \\                            : 0u;
            \\                        antfly_attention_mma_bf16_k8(sf[half], a0, a1, b0);
            \\                    }
            \\                }
            \\                #pragma unroll
            \\                for (unsigned half = 0; half < 2; ++half) {
            \\                    #pragma unroll
            \\                    for (unsigned i = 0; i < 4; ++i) {
            \\                        const unsigned row = lane / 4 + (i >= 2 ? 8 : 0);
            \\                        const unsigned col = half * 8 + (lane % 4) * 2 + (i & 1);
            \\                        scores[(query_row_base + row) * KT + sub + col] = sf[half][i];
            \\                    }
            \\                }
            \\            }
            \\            __syncthreads();
            \\        } else {
            \\            for (unsigned sub = 0; sub < KT; sub += MMA) {
            \\                for (unsigned i = tid; i < MMA * dim; i += THREADS) {
            \\                    const unsigned key = kt + sub + i / dim, d = i % dim;
            \\                    const bool live = key < source_seq && (!mask || mask[(size_t)b * seq + key]);
            \\                    kvs[i] = live ? k[(((size_t)b * seq + key) * kv_heads + kvh) * dim + d]
            \\                                  : __float2bfloat16_rn(0.0f);
            \\                }
            \\                __syncthreads();
            \\                if (warp == 0) {
            \\                wmma::fragment<wmma::accumulator, 16, 16, 16, float> sf;
            \\                wmma::fill_fragment(sf, 0.0f);
            \\                #pragma unroll
            \\                for (unsigned d = 0; d < dim; d += MMA) {
            \\                    wmma::fragment<wmma::matrix_a, 16, 16, 16, __nv_bfloat16, wmma::row_major> af;
            \\                    wmma::fragment<wmma::matrix_b, 16, 16, 16, __nv_bfloat16, wmma::col_major> bf;
            \\                    wmma::load_matrix_sync(af, qs + d, dim);
            \\                    wmma::load_matrix_sync(bf, kvs + d, dim);
            \\                    wmma::mma_sync(sf, af, bf, sf);
            \\                }
            \\                wmma::store_matrix_sync(scores + sub, sf, KT, wmma::mem_row_major);
            \\                }
            \\                __syncthreads();
            \\            }
            \\        }
            \\        // Tensor Core accumulator columns belong to four adjacent lanes:
            \\        // lane c visits 2*c,2*c+1,2*c+8,2*c+9,... in that exact order.
            \\        ANTFLY_BF16_ATTENTION_ROW_PHASE(
            \\            const unsigned row = tid / 4, c = tid % 4, query = qt + row;
            \\            float maximum = -INFINITY;
            \\            for (unsigned n = 0; n < KT / 8; ++n) {
            \\                for (unsigned half = 0; half < 2; ++half) {
            \\                    const unsigned col = n * 8 + c * 2 + half, key = kt + col;
            \\                    const bool live = row < valid_rows && query < query_limit && key < source_seq &&
            \\                        (!mask || (mask[(size_t)b * seq + query] && mask[(size_t)b * seq + key])) &&
            \\                        (!local_radius || (key <= query + local_radius && query <= key + local_radius));
            \\                    float score = live ? scores[row * KT + col] : -INFINITY;
            \\                    // The already-published BF16 Q may carry a prescale. Scale
            \\                    // the completed F32 dot, never round Q again or normalize P.
            \\                    if (scaled) score = __fmul_rn(score, log2_scale);
            \\                    else if (Schedule == AntflyAttentionSchedule::EfficientBF16) score = antfly_attention_log2_score(score);
            \\                    scores[row * KT + col] = score;
            \\                    maximum = fmaxf(maximum, score);
            \\                }
            \\            }
            \\            maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu, maximum, 2));
            \\            maximum = fmaxf(maximum, __shfl_xor_sync(0xffffffffu, maximum, 1));
            \\            const float previous = running_max[row], next = fmaxf(previous, maximum);
            \\            const float scale = isfinite(previous) ? antfly_attention_rescale_bf16<Schedule>(previous, next, 1.4426950408889634074f) : 0.0f;
            \\            const float previous_sum = Schedule == AntflyAttentionSchedule::FlashBF16 ? running_sum[tid] : 0.0f;
            \\            float sum = 0.0f;
            \\            float efficient_sums[4] = {};
            \\            for (unsigned n = 0; n < KT / 8; ++n) {
            \\                for (unsigned half = 0; half < 2; ++half) {
            \\                    const unsigned col = n * 8 + c * 2 + half;
            \\                    const float score = scores[row * KT + col];
            \\                    const float p = isfinite(score) ? antfly_attention_exponent_bf16<Schedule>(score, next, 1.4426950408889634074f) : 0.0f;
            \\                    probs[row * KT + col] = antfly_attention_probability_bf16(p);
            \\                    if (Schedule == AntflyAttentionSchedule::FlashBF16) {
            \\                        // The original nonfirst-tile row reduction contracts
            \\                        // rescale-old + first-probability as one F32 FMA.
            \\                        // Later probabilities keep their sequential additions.
            \\                        if (n == 0 && half == 0) sum = tile == 0 ? p : __fmaf_rn(previous_sum, scale, p);
            \\                        else sum += p;
            \\                    } else efficient_sums[col / 32] += p;
            \\                }
            \\            }
            \\            if (Schedule == AntflyAttentionSchedule::FlashBF16) running_sum[tid] = sum;
            \\            else {
            \\                float total = __fmul_rn(running_sum[row * 4], scale);
            \\                _Pragma("unroll")
            \\                for (unsigned n = 0; n < KT / 32; ++n) {
            \\                    float part = efficient_sums[n];
            \\                    part += __shfl_xor_sync(0xffffffffu, part, 1);
            \\                    part += __shfl_xor_sync(0xffffffffu, part, 2);
            \\                    total += part;
            \\                }
            \\                if (c == 0) running_sum[row * 4] = total;
            \\            }
            \\            if (c == 0) { running_max[row] = next; alpha[row] = scale; }
            \\        );
            \\        __syncthreads();
            \\        #pragma unroll
            \\        for (unsigned f = 0; f < fragments; ++f) {
            \\            for (unsigned half = 0; half < 2; ++half) {
            \\                for (unsigned i = 0; i < 4; ++i) {
            \\                    const unsigned row = query_row_base + (lane >> 2) + (i >= 2 ? 8 : 0);
            \\                    if (Schedule == AntflyAttentionSchedule::FlashBF16) out_frag[f][half][i] *= alpha[row];
            \\                    else if (KeepOutputInRF) {
            \\                        // RF updates the existing F32 accumulator before the
            \\                        // next ordered K8 PV operations, not in an epilogue.
            \\                        if (tile != 0) out_frag[f][half][i] = __fmul_rn(out_frag[f][half][i], alpha[row]);
            \\                    } else {
            \\                        const unsigned col = (warp + f * WARPS) * MMA + half * 8 + (lane % 4) * 2 + (i & 1);
            \\                        reinterpret_cast<float*>(qs)[row * dim + col] = out_frag[f][half][i];
            \\                        out_frag[f][half][i] = 0.0f;
            \\                    }
            \\                }
            \\            }
            \\        }
            \\        if (Schedule == AntflyAttentionSchedule::EfficientBF16 && !KeepOutputInRF) __syncthreads();
            \\        // Both efficient schedules use the same ordered K8 PV body. The gmem
            \\        // schedule reads its previous F32 output from QS after this product;
            \\        // RF supplies the already-rescaled register accumulator directly.
            \\        if (Schedule == AntflyAttentionSchedule::EfficientBF16) {
            \\            const auto* values = reinterpret_cast<const unsigned short*>(v);
            \\            for (unsigned k8 = 0; k8 < KT; k8 += 8) {
            \\                const unsigned row = lane / 4, column = (lane % 4) * 2;
            \\                const unsigned a0 = *reinterpret_cast<const unsigned*>(probs + (query_row_base + row) * KT + k8 + column);
            \\                const unsigned a1 = *reinterpret_cast<const unsigned*>(probs + (query_row_base + row + 8) * KT + k8 + column);
            \\                const unsigned key0 = kt + k8 + column, key1 = key0 + 1;
            \\                const bool live0 = key0 < source_seq && (!mask || mask[(size_t)b * seq + key0]);
            \\                const bool live1 = key1 < source_seq && (!mask || mask[(size_t)b * seq + key1]);
            \\                #pragma unroll
            \\                for (unsigned f = 0; f < fragments; ++f) {
            \\                    const unsigned ot = KeepOutputInRF ? f : warp + f * WARPS;
            \\                    #pragma unroll
            \\                    for (unsigned half = 0; half < 2; ++half) {
            \\                        const unsigned col = ot * MMA + half * 8 + row;
            \\                        const unsigned lo = live0 ? values[(((size_t)b * seq + key0) * kv_heads + kvh) * dim + col] : 0u;
            \\                        const unsigned hi = live1 ? values[(((size_t)b * seq + key1) * kv_heads + kvh) * dim + col] : 0u;
            \\                        antfly_attention_mma_bf16_k8(out_frag[f][half], a0, a1, lo | (hi << 16));
            \\                    }
            \\                }
            \\            }
            \\        } else {
            \\            for (unsigned sub = 0; sub < KT; sub += MMA) {
            \\                for (unsigned i = tid; i < MMA * dim; i += THREADS) {
            \\                    const unsigned key = kt + sub + i / dim, d = i % dim;
            \\                    const bool live = key < source_seq && (!mask || mask[(size_t)b * seq + key]);
            \\                    kvs[i] = live ? v[(((size_t)b * seq + key) * kv_heads + kvh) * dim + d]
            \\                                  : __float2bfloat16_rn(0.0f);
            \\                }
            \\                __syncthreads();
            \\            unsigned pf[4];
            \\            const unsigned pp = __cvta_generic_to_shared(probs + (lane % 16) * KT + sub + (lane / 16) * 8);
            \\            asm volatile("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];"
            \\                : "=r"(pf[0]), "=r"(pf[1]), "=r"(pf[2]), "=r"(pf[3]) : "r"(pp));
            \\            #pragma unroll
            \\            for (unsigned f = 0; f < fragments; ++f) {
            \\                const unsigned ot = warp + f * WARPS;
            \\                unsigned vf[4];
            \\                const unsigned vp = __cvta_generic_to_shared(kvs + (lane % 16) * dim + ot * MMA + (lane / 16) * 8);
            \\                asm volatile("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0,%1,%2,%3}, [%4];"
            \\                    : "=r"(vf[0]), "=r"(vf[1]), "=r"(vf[2]), "=r"(vf[3]) : "r"(vp));
            \\                for (unsigned half = 0; half < 2; ++half) {
            \\                    auto& tf = out_frag[f][half];
            \\                    antfly_attention_mma_bf16_k16(tf, pf, vf[half*2], vf[half*2+1]);
            \\                }
            \\            }
            \\                __syncthreads();
            \\            }
            \\        }
            \\        // Efficient attention keeps each key block's PV accumulator separate.
            \\        // Its epilogue merges the previous F32 output, and applies final
            \\        // normalization to both terms before the last BF16 output store.
            \\        if (Schedule == AntflyAttentionSchedule::EfficientBF16 && !KeepOutputInRF) {
            \\            #pragma unroll
            \\            for (unsigned f = 0; f < fragments; ++f) {
            \\                for (unsigned half = 0; half < 2; ++half) {
            \\                    for (unsigned i = 0; i < 4; ++i) {
            \\                        const unsigned row = (lane >> 2) + (i >= 2 ? 8 : 0);
            \\                        const float denom = running_sum[row * 4];
            \\                        const float scale = kt + KT >= source_seq && denom > 0.0f ? 1.0f / denom : 1.0f;
            \\                        const float beta = scale * alpha[row];
            \\                        const unsigned col = (warp + f * WARPS) * MMA + half * 8 + (lane % 4) * 2 + (i & 1);
            \\                        const float old_output = reinterpret_cast<const float*>(qs)[row * dim + col];
            \\                        // CUTLASS specializes nonfinal epilogues with alpha=1:
            \\                        // rescale-old + new-PV contracts as that exact FMA.
            \\                        // Final normalization instead rounds beta*old before
            \\                        // the alpha*new-PV FMA. Cancellation makes the two
            \\                        // contraction orders observably different in BF16.
            \\                        out_frag[f][half][i] = tile == 0 ? scale * out_frag[f][half][i]
            \\                            : kt + KT >= source_seq
            \\                                ? __fmaf_rn(scale, out_frag[f][half][i], beta * old_output)
            \\                                : __fmaf_rn(alpha[row], old_output, out_frag[f][half][i]);
            \\                    }
            \\                }
            \\            }
            \\        }
            \\        // QS will become queries again on the next tile. Every prior-output
            \\        // read must finish before any warp starts that role transition.
            \\        if (Schedule == AntflyAttentionSchedule::EfficientBF16 && !KeepOutputInRF) __syncthreads();
            \\    }
            \\    // All warps must finish using the shared rescale before alpha becomes
            \\    // the final normalization plane: gmem reads it in its merge, RF before PV.
            \\    // This final barrier also protects a late RF warp's carry rescale.
            \\    if (Schedule == AntflyAttentionSchedule::EfficientBF16) __syncthreads();
            \\    ANTFLY_BF16_ATTENTION_ROW_PHASE(
            \\        const unsigned row = tid / 4;
            \\        float sum = running_sum[tid];
            \\        if (Schedule == AntflyAttentionSchedule::FlashBF16) {
            \\            sum += __shfl_xor_sync(0xffffffffu, sum, 2);
            \\            sum += __shfl_xor_sync(0xffffffffu, sum, 1);
            \\        } else sum = running_sum[row * 4];
            \\        if (tid % 4 == 0) {
            \\            // An explicit local bias still normalizes at the full sequence's
            \\            // final key block in CUTLASS. If we skipped its zero-P tail, retain
            \\            // that separate normalization after the last nonempty PV merge.
            \\            const bool normalized_in_loop = tiles && ((last + KT - 1) / KT) * KT >= source_seq;
            \\            alpha[row] = KeepOutputInRF ? (sum > 0.0f ? 1.0f / sum : 0.0f)
            \\                : Schedule == AntflyAttentionSchedule::EfficientBF16
            \\                    ? (normalized_in_loop || sum <= 0.0f ? 1.0f : 1.0f / sum)
            \\                    : (sum > 0.0f ? 1.0f / sum : 0.0f);
            \\            if (Split && row < valid_rows)
            \\                partial_lse[(((size_t)split * batch + b) * q_heads + qh) * seq + qt + row] = sum > 0.0f ? __fadd_rn(running_max[row], __logf(sum)) : -INFINITY;
            \\            // Efficient scores are in log2 space. Training replays normalized
            \\            // probabilities from the natural-log partition of each live row.
            \\            if (!Split && Schedule == AntflyAttentionSchedule::EfficientBF16 && partial_lse && row < valid_rows)
            \\                partial_lse[((size_t)b * q_heads + qh) * seq + qt + row] = sum > 0.0f
            \\                    ? __fmaf_rn(running_max[row], 0.6931471805599453f, __logf(sum)) : -INFINITY;
            \\        }
            \\    );
            \\#undef ANTFLY_BF16_ATTENTION_ROW_PHASE
            \\    __syncthreads();
            \\    #pragma unroll
            \\    for (unsigned f = 0; f < fragments; ++f) {
            \\        const unsigned ot = KeepOutputInRF ? f : warp + f * WARPS;
            \\        for (unsigned half = 0; half < 2; ++half) {
            \\            for (unsigned i = 0; i < 4; ++i) {
            \\                const unsigned row = query_row_base + (lane >> 2) + (i >= 2 ? 8 : 0), col = half * 8 + (lane % 4) * 2 + (i & 1);
            \\                if (row < valid_rows && ot * MMA + col < dim) {
            \\                    const float result = out_frag[f][half][i] * alpha[row];
            \\                    if (Split)
            \\                        partial_output[((((size_t)split * batch + b) * q_heads + qh) * seq + qt + row) * dim + ot * MMA + col] = result;
            \\                    else out[(((size_t)b * seq + qt + row) * q_heads + qh) * dim + ot * MMA + col] = __float2bfloat16_rn(result);
            \\                }
            \\            }
            \\        }
            \\    }
            \\}
            \\
        , .{
            .prefix_tile = fmt("{d}", .{prefix_tile}),
            .flash_keys = fmt("{d}", .{flash_keys}),
            .queries = fmt("{d}", .{plan.query_tile}),
            .keys = fmt("{d}", .{plan.key_tile}),
            .threads = fmt("{d}", .{plan.threads}),
            .warps = fmt("{d}", .{plan.threads / 32}),
            .mma = fmt("{d}", .{mma}),
        });
    }
};
