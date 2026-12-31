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

pub const source_0 = @import("antfly_tile").native_attention.cudaOnlineRow64();

const program = @import("../../native_program.zig");
pub const page_body = (@import("antfly_tile").layout.PageTable{ .unit = .token_bases }).native(.{ .wide = false, .page_size = "p.page_size", .block_count = "p.block_count" });
pub const metal_page = struct {
    pub const source_0 = program.metal("inline uint antfly_attention_page_token(device const uint *block_table, constant antfly_metal_paged_attention_params &p, uint logical_token) {\n" ++ page_body ++ "}\n");
};

const tile = @import("antfly_tile");
pub const cuda_relative = struct {
    pub const source_0 = program.render(
        \\__device__ __forceinline__ bool antfly_relative_attention_key_valid_f32(
        \\    const long long* mask,
        \\    const float* attn_bias,
        \\    unsigned int use_bias,
        \\    unsigned int b,
        \\    unsigned int head,
        \\    unsigned int qi,
        \\    unsigned int ki,
        \\    unsigned int seq_len,
        \\    unsigned int num_heads
        \\) {
        \\    if (use_bias != 0u) {
        \\        unsigned int bias_idx = ((b * num_heads + head) * seq_len + qi) * seq_len + ki;
        \\        return attn_bias[bias_idx] >= -1.0e8f;
        \\    }
        \\    return mask[b * seq_len + ki] != 0ll;
        \\}
        \\
        \\__device__ __forceinline__ float antfly_relative_attention_score_f32(
        \\    const float* q,
        \\    const float* k,
        \\    const float* q_r,
        \\    const float* k_r,
        \\    unsigned int b,
        \\    unsigned int qi,
        \\    unsigned int ki,
        \\    unsigned int head,
        \\    unsigned int seq_len,
        \\    unsigned int num_heads,
        \\    unsigned int head_dim
        \\) {
        \\    unsigned int hidden = num_heads * head_dim;
        \\    unsigned int head_off = head * head_dim;
        \\    unsigned int q_base = (b * seq_len + qi) * hidden + head_off;
        \\    unsigned int k_base = (b * seq_len + ki) * hidden + head_off;
        \\    unsigned int rel_base = (qi + seq_len - 1u - ki) * hidden + head_off;
        \\    float score = 0.0f;
        \\    for (unsigned int d = 0; d < head_dim; ++d) {
        \\        float qd = q[q_base + d];
        \\        float kd = k[k_base + d];
        \\{{relative_products}}
        \\    }
        \\    return score * rsqrtf((float)head_dim * 3.0f);
        \\}
        \\
    , .{
        .relative_products = tile.native_projection.accumulate(&.{ .{ .left = "qd", .right = "kd" }, .{ .left = "qd", .right = "k_r[rel_base + d]" }, .{ .left = "q_r[rel_base + d]", .right = "kd" } }, .combined, "score"),
    });
    pub const source_1 = program.render(
        \\__device__ __forceinline__ float antfly_attention_probability_vjp_dot_f32(
        \\    const float* v,
        \\    const float* d_out,
        \\    unsigned int b,
        \\    unsigned int qi,
        \\    unsigned int ki,
        \\    unsigned int head,
        \\    unsigned int seq_len,
        \\    unsigned int num_heads,
        \\    unsigned int head_dim
        \\) {
        \\    unsigned int hidden = num_heads * head_dim;
        \\    unsigned int head_off = head * head_dim;
        \\    unsigned int out_base = (b * seq_len + qi) * hidden + head_off;
        \\    unsigned int v_base = (b * seq_len + ki) * hidden + head_off;
        \\    float value = 0.0f;
        \\{{probability_dot}}
        \\    return value;
        \\}
        \\
    , .{
        .probability_dot = (tile.native_projection.Dot{ .integer = "unsigned int", .index = "d", .end = "head_dim", .left = "d_out[out_base + d]", .right = "v[v_base + d]", .accumulator = "value" }).native(),
    });
};

/// Relative and vision MMA schedules share online-softmax semantics; warp
/// widths and probability publication remain in their native schedules.
pub const cuda_tensor_online = struct {
    const online = tile.native_attention.Online;
    pub const source_0 =
        "const float alpha = old_max > kNegInf * 0.5f ? " ++ online.correction.renderNative(.{ .exp = "expf" }, .{ .old_max = "old_max", .new_max = "next_max" }, null) ++ " : 0.0f;\n" ++
        "const float beta = score > kNegInf * 0.5f ? " ++ online.probability.renderNative(.{ .exp = "expf" }, .{ .score = "score", .new_max = "next_max" }, null) ++ " : 0.0f;\n";
    pub const source_1 = "running_sum[m] = " ++ online.mass.renderNative(.{}, .{ .old_sum = "running_sum[m]", .correction = "alpha", .tile_sum = "tile_sum" }, null) ++ ";\n";
};

/// In the reverse schedule the row correction scales a difference, while
/// the probability subtracts a pre-scaled maximum. The two orders round
/// differently before the BF16 value product.
pub const cuda_vision_online = struct {
    const online = tile.native_attention.Online;
    pub const source_0 =
        "#ifdef ANTFLY_VISION_BF16_REVERSE_128\n" ++
        "constexpr float log2e = 1.4426950408889634f;\n" ++
        "const float alpha = old_max > kNegInf * 0.5f ? exp2f((" ++ online.max_delta.renderNative(.{}, .{ .old_max = "old_max", .new_max = "next_max" }, null) ++ ") * log2e) : 0.0f;\n" ++
        "const float beta = score > kNegInf * 0.5f ? " ++ online.probability.renderNative(.{ .exp = "exp2f" }, .{ .score = "score * log2e", .new_max = "next_max * log2e" }, null) ++ " : 0.0f;\n" ++
        "#else\n" ++ cuda_tensor_online.source_0 ++ "#endif\n";
    pub const source_1 = cuda_tensor_online.source_1;
};

pub const cuda_online_bf16_rows = struct {
    pub const source_0 = tile.native_attention.OnlineBf16.cuda_rows;
};

/// Supply the same physical dimensions to the launch and the generated
/// specialization. Scaling applies to the completed dot before online softmax.
pub const cuda_hsd_bf16 = struct {
    const plan = @import("../../cuda_standalone.zig").Bf16HeadMajorAttention;
    const fmt = @import("std").fmt.comptimePrint;
    // Flash scales both operands of the exponent separately. Round the
    // combined log2(e)/sqrt(d) once, after computing it at compile time.
    fn flash(comptime spec: plan.Flash) []const u8 {
        return program.render(
            \\extern "C" __global__ __launch_bounds__({{threads}}) void {{entry}}(
            \\    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k,
            \\    const __nv_bfloat16* v, unsigned rows, float* lse) {
            \\    static_assert({{threads}} / 32 * 16 == {{m}});
            \\    antfly_attention_warp_bf16<{{dim}}, {{n}}, {{split}}>(
            \\        out, q, k, v, rows, lse, {{scale}}, {{log2_scale}});
            \\}
            \\
        , .{
            .entry = spec.entry,
            .threads = fmt("{d}", .{plan.threads}),
            .dim = fmt("{d}", .{spec.width}),
            .m = fmt("{d}", .{plan.flash_rows}),
            .n = fmt("{d}", .{spec.keys}),
            .split = if (spec.split) "true" else "false",
            .scale = fmt("{d}f", .{spec.scale()}),
            .log2_scale = fmt("{d}f", .{spec.log2Scale()}),
        });
    }
    pub const source_0 = program.render(
        \\#include "../kernels/online_attention_bf16.cuh"
        \\extern "C" __global__ __launch_bounds__({{threads}}, 4) void {{entry}}(
        \\    __nv_bfloat16* out, const __nv_bfloat16* q, const __nv_bfloat16* k,
        \\    const __nv_bfloat16* v, unsigned rows, float* lse) {
        \\    using Tile = AntflyAttentionTileTraits<AntflyAttentionSchedule::EfficientBF16, {{dim}}, false>;
        \\    static_assert(Tile::query_tile == {{m}} && Tile::key_tile == {{n}});
        \\    antfly_attention_block_bf16<AntflyAttentionSchedule::EfficientBF16, {{dim}}>(
        \\        out, q, k, v, nullptr, gridDim.z, rows, rows, 1, 1, 0, nullptr, lse, 1, 0, {{scale}});
        \\}
        \\
    , .{
        .entry = plan.entry,
        .threads = fmt("{d}", .{plan.threads}),
        .dim = fmt("{d}", .{plan.dim}),
        .m = fmt("{d}", .{plan.query_tile}),
        .n = fmt("{d}", .{plan.key_tile}),
        .scale = fmt("{d}f", .{1.0 / @sqrt(@as(f32, plan.dim))}),
    }) ++ flash(plan.flash64) ++ flash(plan.flash72) ++ flash(plan.split72);
};

/// One CTA per expanded head and query row. The correction uses the published
/// context, not a second P·dP reduction with different rounding boundaries.
pub const cuda_hsd_bf16_vjp = struct {
    const plan = @import("../../cuda_standalone.zig").Bf16HeadMajorAttention;
    const fmt = @import("std").fmt.comptimePrint;
    const f = tile.fexpr;
    const centered = f.operand("dp").minus(f.operand("center")).times(f.operand("p"));
    const gradient = centered.times(f.operand("scale"));
    pub const source_0 = program.render(
        \\extern "C" __global__ void {{entry}}(
        \\    __nv_bfloat16* prob, __nv_bfloat16* ds, const float* scores, const float* dp,
        \\    const __nv_bfloat16* out, const __nv_bfloat16* dout, const float* lse, unsigned rows) {
        \\    constexpr float scale = {{scale}};
        \\    const unsigned row = blockIdx.x, lane = threadIdx.x;
        \\    const size_t channel = (size_t)row * {{dim}} + lane;
        \\    const float center = total(__bfloat162float(out[channel]) * __bfloat162float(dout[channel]));
        \\    for (unsigned col = lane; col < rows; col += blockDim.x) {
        \\        const size_t i = (size_t)row * rows + col;
        \\        const __nv_bfloat16 p = __float2bfloat16_rn({{probability}});
        \\        prob[i] = p;
        \\        ds[i] = __float2bfloat16_rn({{gradient}});
        \\    }
        \\}
        \\
    , .{
        .entry = plan.score_vjp,
        .dim = fmt("{d}", .{plan.dim}),
        .scale = fmt("{d}f", .{1.0 / @sqrt(@as(f32, plan.dim))}),
        .probability = tile.native_attention.Online.probability.renderNative(.{ .exp = "expf" }, .{ .score = "scores[i] * scale", .new_max = "lse[row]" }, null),
        .gradient = gradient.renderNative(.{}, .{ .dp = "dp[i]", .center = "center", .p = "__bfloat162float(p)", .scale = "scale" }, null),
    }) ++ program.render(
        \\// Flash keeps P in F32 for dS and scales dQ/dK after contraction.
        \\extern "C" __global__ void {{entry}}(
        \\    __nv_bfloat16* prob, __nv_bfloat16* ds, const float* scores, const float* dp,
        \\    const __nv_bfloat16* out, const __nv_bfloat16* dout, const float* lse,
        \\    unsigned rows, unsigned width, float log2_scale) {
        \\    const unsigned row = blockIdx.x, lane = threadIdx.x;
        \\    const size_t channel = (size_t)row * width + lane;
        \\    const float center = total(lane < width ? __bfloat162float(out[channel]) * __bfloat162float(dout[channel]) : 0.f);
        \\    const float log2_z = __fmul_rn(lse[row], 1.4426950408889634074f);
        \\    for (unsigned col = lane; col < rows; col += blockDim.x) {
        \\        const size_t i = (size_t)row * rows + col;
        \\        const float p = antfly_attention_exp2_bf16(__fsub_rn(__fmul_rn(scores[i], log2_scale), log2_z));
        \\        prob[i] = antfly_attention_probability_bf16(p);
        \\        ds[i] = __float2bfloat16_rn({{gradient}});
        \\    }
        \\}
        \\
    , .{
        .entry = plan.flash_vjp,
        .gradient = centered.renderNative(.{}, .{ .dp = "dp[i]", .center = "center", .p = "p" }, null),
    });
};
