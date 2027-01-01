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

//! Metal small-batch quant projections (2 to 64 rows): the per-format lane
//! decoders rendered from the shared quant recipes, the decode policies, the
//! native projection schedules (`projection_native`) and the kernel bodies,
//! plus the production schedule of every route and the runtime launch table.
//! Every renderer writes through a `print`/`writeAll` writer, so the same
//! code serves the runtime JIT (`std.Io.Writer`) and compile-time regions
//! (`ComptimeWriter`).

const std = @import("std");
const quant = @import("quant_format.zig");
const recipes = @import("quant_recipe.zig");
const native_math = @import("native_math.zig");

pub const Format = quant.Format;

/// Accumulates text at compile time behind the `std.Io.Writer` methods the
/// renderers use.
pub const ComptimeWriter = struct {
    text: []const u8 = "",

    pub fn print(self: *ComptimeWriter, comptime fmt: []const u8, args: anytype) error{}!void {
        self.text = self.text ++ std.fmt.comptimePrint(fmt, args);
    }
    pub fn writeAll(self: *ComptimeWriter, bytes: []const u8) error{}!void {
        self.text = self.text ++ bytes;
    }
};

/// The compiled-in native projection schedules (column, two-column, packed
/// Q4_0 tile, K-family register tile, simdgroup matrix). Written as a whole
/// file to `lib/tile/src/templates/metal_projection_native.metal`.
pub const projection_native =
    \\// Copyright 2026 Antfly, Inc.
    \\// SPDX-License-Identifier: Apache-2.0
    \\//
    \\// Licensed under the Apache License, Version 2.0 (the "License");
    \\// you may not use this file except in compliance with the License.
    \\// You may obtain a copy of the License at
    \\//
    \\//     http://www.apache.org/licenses/LICENSE-2.0
    \\//
    \\// Unless required by applicable law or agreed to in writing, software
    \\// distributed under the License is distributed on an "AS IS" BASIS,
    \\// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    \\// See the License for the specific language governing permissions and
    \\// limitations under the License.
    \\
    \\struct antfly_projection_plain {
    \\    static float finish(float value, device const float*, uint) { return value; }
    \\};
    \\struct antfly_projection_bias {
    \\    static float finish(float value, device const float* bias, uint col) { return value + bias[col]; }
    \\};
    \\struct antfly_projection_bias_gelu {
    \\    static float finish(float value, device const float* bias, uint col) { return antfly_qk_gelu(value + bias[col]); }
    \\};
    \\struct antfly_projection_relu {
    \\    static float finish(float value, device const float*, uint) { return max(value, 0.0f); }
    \\};
    \\
    \\template<typename Decoder, typename Epilogue, uint Threads, uint Reduction>
    \\__attribute__((always_inline)) inline void antfly_projection_column(
    \\    device const float* input, device const uchar* weight, device const float* bias,
    \\    device float* output, int rows, int in_dim, int out_dim, uint3 thread_pos,
    \\    uint3 group_pos, ushort lane_id, ushort simdgroup_id, threadgroup float* partial) {
    \\    uint tid = thread_pos.x; int col = int(group_pos.x); int row = int(group_pos.y);
    \\    if (row >= rows || rows < 2 || rows > 8 || col >= out_dim || (in_dim & (Decoder::values - 1)) != 0) return;
    \\    float acc = 0.0f; int block_count = in_dim >> Decoder::shift;
    \\    for (int block_idx = 0; block_idx < block_count; ++block_idx) {
    \\        device const uchar* block = weight + ((col * block_count + block_idx) * Decoder::bytes);
    \\        int base = block_idx << Decoder::shift;
    \\        for (int lane = int(tid); lane < Decoder::values; lane += Threads)
    \\            acc += input[row * in_dim + base + lane] * Decoder::decode(block, lane);
    \\    }
    \\    if (Reduction == 0u) {
    \\        acc = simd_sum(acc);
    \\        if (tid == 0) output[row * out_dim + col] = Epilogue::finish(acc, bias, col);
    \\    } else if (Reduction == 1u) {
    \\        partial[tid] = acc; threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint stride = Threads / 2u; stride > 0u; stride >>= 1) {
    \\            if (tid < stride) partial[tid] += partial[tid + stride];
    \\            threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        }
    \\        if (tid == 0) output[row * out_dim + col] = Epilogue::finish(partial[0], bias, col);
    \\    } else {
    \\        acc = simd_sum(acc); if (lane_id == 0u) partial[simdgroup_id] = acc;
    \\        if (simdgroup_id == 0u && lane_id >= Threads / 32u) partial[lane_id] = 0.0f;
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        float total = simd_sum(partial[lane_id]);
    \\        if (lane_id == 0u && simdgroup_id == 0u) output[row * out_dim + col] = Epilogue::finish(total, bias, col);
    \\    }
    \\}
    \\
    \\template<typename Decoder, typename Epilogue>
    \\__attribute__((always_inline)) inline void antfly_projection_two_columns(
    \\    device const float* input, device const uchar* weight, device const float* bias,
    \\    device float* output, int rows, int in_dim, int out_dim, uint3 thread_pos, uint3 group_pos) {
    \\    uint tid = thread_pos.x; int col0 = int(group_pos.x << 1); int col1 = col0 + 1; int row = int(group_pos.y);
    \\    if (row >= rows || rows < 2 || rows > 8 || col0 >= out_dim || (in_dim & (Decoder::values - 1)) != 0) return;
    \\    float acc0 = 0.0f; float acc1 = 0.0f; int block_count = in_dim >> Decoder::shift;
    \\    device const float* row_input = input + row * in_dim;
    \\    device const uchar* col0_weight = weight + col0 * block_count * Decoder::bytes;
    \\    bool has_col1 = col1 < out_dim;
    \\    device const uchar* col1_weight = has_col1 ? weight + col1 * block_count * Decoder::bytes : col0_weight;
    \\    for (int block_idx = 0; block_idx < block_count; ++block_idx) {
    \\        device const uchar* block0 = col0_weight + block_idx * Decoder::bytes;
    \\        device const uchar* block1 = col1_weight + block_idx * Decoder::bytes;
    \\        int base = block_idx << Decoder::shift;
    \\        for (int lane = int(tid); lane < Decoder::values; lane += 32) {
    \\            float x = row_input[base + lane]; acc0 += x * Decoder::decode(block0, lane);
    \\            if (has_col1) acc1 += x * Decoder::decode(block1, lane);
    \\        }
    \\    }
    \\    acc0 = simd_sum(acc0); acc1 = simd_sum(acc1);
    \\    if (tid == 0) {
    \\        output[row * out_dim + col0] = Epilogue::finish(acc0, bias, col0);
    \\        if (has_col1) output[row * out_dim + col1] = Epilogue::finish(acc1, bias, col1);
    \\    }
    \\}
    \\
    \\template<typename Decoder, typename Epilogue, uint NSG, uint NC, uint NR>
    \\__attribute__((always_inline)) inline void antfly_projection_k_tile(
    \\    device const float* input, device const uchar* weight, device const float* bias,
    \\    device float* output, int rows, int in_dim, int out_dim, ushort lane_id,
    \\    ushort simdgroup_id, uint3 group_pos) {
    \\    const uint first_o = (group_pos.x * NSG + uint(simdgroup_id)) * NC;
    \\    const uint first_r = group_pos.y * NR;
    \\    if (rows < 2 || in_dim <= 0 || (uint(in_dim) & 255u) != 0u || out_dim <= 0 || first_r >= uint(rows) || first_o >= uint(out_dim)) return;
    \\    const uint block_count = uint(in_dim) >> 8;
    \\    const uint sub = uint(lane_id) >> Decoder::sub_shift;
    \\    const uint j0 = (uint(lane_id) & Decoder::sub_mask) << 3;
    \\    float acc[NC][NR]; for (uint c = 0u; c < NC; ++c) for (uint rr = 0u; rr < NR; ++rr) acc[c][rr] = 0.0f;
    \\    for (uint b = 0u; b < block_count; ++b) {
    \\        uint input_off = first_r * uint(in_dim) + b * 256u + sub * Decoder::sub_values + j0;
    \\        float x[NR][8]; for (uint rr = 0u; rr < NR; ++rr) for (uint i = 0u; i < 8u; ++i)
    \\            x[rr][i] = first_r + rr < uint(rows) ? input[input_off + rr * uint(in_dim) + i] : 0.0f;
    \\        for (uint c = 0u; c < NC; ++c) {
    \\            uint col = first_o + c; if (col >= uint(out_dim)) continue;
    \\            device const uchar* block = weight + (col * block_count + b) * Decoder::bytes;
    \\            typename Decoder::Scale scale = Decoder::scale(block, sub);
    \\            for (uint i = 0u; i < 8u; ++i) {
    \\                float w = Decoder::value(block, scale, sub, j0, i);
    \\                for (uint rr = 0u; rr < NR; ++rr) acc[c][rr] += x[rr][i] * w;
    \\            }
    \\        }
    \\    }
    \\    for (uint c = 0u; c < NC; ++c) for (uint rr = 0u; rr < NR; ++rr) {
    \\        float total = simd_sum(acc[c][rr]); uint col = first_o + c; uint row = first_r + rr;
    \\        if (lane_id == 0u && col < uint(out_dim) && row < uint(rows)) output[row * uint(out_dim) + col] = Epilogue::finish(total, bias, col);
    \\    }
    \\}
    \\
    \\template<typename Decoder, uint Rows, uint Threads>
    \\__attribute__((always_inline)) inline void antfly_projection_matrix(
    \\    device const float* input, device const uchar* weight, device float* output,
    \\    int rows, int in_dim, int out_dim, uint3 thread_pos, uint3 group_pos,
    \\    ushort simdgroup_id, threadgroup uchar* shared) {
    \\    using Scalar = typename Decoder::Scalar;
    \\    using Matrix = typename Decoder::Matrix;
    \\    const uint tid = thread_pos.x; const uint first_o = group_pos.x * 64u; const uint first_r = group_pos.y * Rows;
    \\    if (rows < 2 || in_dim <= 0 || (uint(in_dim) & 255u) != 0u || out_dim <= 0 || first_r >= uint(rows) || first_o >= uint(out_dim)) return;
    \\    threadgroup Scalar* weight_tile = (threadgroup Scalar*)shared;
    \\    threadgroup Scalar* input_tile = weight_tile + 2048;
    \\    Matrix mw[8]; Matrix mx; simdgroup_float8x8 acc[8];
    \\    for (uint i = 0u; i < 8u; ++i) acc[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    const uint block_count = uint(in_dim) >> 8; const uint sg_row = uint(simdgroup_id) * 8u;
    \\    for (uint k0 = 0u; k0 < uint(in_dim); k0 += 32u) {
    \\        for (uint index = tid; index < 2048u; index += Threads) {
    \\            uint k = index >> 6; uint col = index & 63u; uint global_col = first_o + col; uint global_k = k0 + k;
    \\            Scalar value = Scalar(0.0f);
    \\            if (global_col < uint(out_dim)) {
    \\                device const uchar* block = weight + (global_col * block_count + (global_k >> 8)) * Decoder::bytes;
    \\                value = Scalar(Decoder::decode(block, int(global_k & 255u)));
    \\            }
    \\            weight_tile[k * 64u + col] = value;
    \\        }
    \\        for (uint index = tid; index < Rows * 32u; index += Threads) {
    \\            uint row = index >> 5; uint k = index & 31u; uint global_row = first_r + row;
    \\            input_tile[row * 32u + k] = global_row < uint(rows) ? Scalar(input[global_row * uint(in_dim) + k0 + k]) : Scalar(0.0f);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint k = 0u; k < 32u; k += 8u) {
    \\            for (uint i = 0u; i < 8u; ++i) simdgroup_load(mw[i], weight_tile + k * 64u + i * 8u, 64u);
    \\            simdgroup_load(mx, input_tile + sg_row * 32u + k, 32u);
    \\            for (uint i = 0u; i < 8u; ++i) simdgroup_multiply_accumulate(acc[i], mx, mw[i], acc[i]);
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    threadgroup float* result_tile = (threadgroup float*)shared;
    \\    for (uint i = 0u; i < 8u; ++i) simdgroup_store(acc[i], result_tile + sg_row * 64u + i * 8u, 64u);
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint index = tid; index < Rows * 64u; index += Threads) {
    \\        uint row = index >> 6; uint col = index & 63u; uint global_row = first_r + row;
    \\        if (global_row < uint(rows) && first_o + col < uint(out_dim)) output[global_row * uint(out_dim) + first_o + col] = result_tile[index];
    \\    }
    \\}
    \\
    \\template<uint NSG, uint NR0>
    \\__attribute__((always_inline)) inline void antfly_projection_q4_packed_tile(
    \\    device const float* input, device const uchar* weight, device float* output,
    \\    int rows, int in_dim, int out_dim, ushort lane_id, ushort simdgroup_id, uint3 group_pos) {
    \\    const uint NQ16 = 16u; const uint first_o = (group_pos.x * NSG + uint(simdgroup_id)) * NR0; const uint first_r = group_pos.y * 2u;
    \\    if (rows != 2 || in_dim <= 0 || (uint(in_dim) & 31u) != 0u || out_dim <= 0 || first_r >= uint(rows) || first_o >= uint(out_dim)) return;
    \\    const uint block_count = uint(in_dim) >> 5; const uint ix = uint(lane_id) >> 1; const uint il = (uint(lane_id) & 1u) * 8u;
    \\    float acc[NR0][2]; for (uint c = 0u; c < NR0; ++c) for (uint rr = 0u; rr < 2u; ++rr) acc[c][rr] = 0.0f;
    \\    for (uint b = ix; b < block_count; b += NQ16) {
    \\        ushort qs_cache[NR0][4]; float dscale[NR0];
    \\        for (uint c = 0u; c < NR0; ++c) {
    \\            uint col = first_o + c;
    \\            if (col >= uint(out_dim)) { dscale[c] = 0.0f; for (uint q = 0u; q < 4u; ++q) qs_cache[c][q] = 0u; continue; }
    \\            uint off = (col * block_count + b) * 18u;
    \\            ushort bits = (ushort(weight[off + 1u]) << 8) | ushort(weight[off]); dscale[c] = float(as_type<half>(bits));
    \\            const device ushort* qs = reinterpret_cast<const device ushort*>(weight + off + 2u) + (il >> 1);
    \\            for (uint q = 0u; q < 4u; ++q) qs_cache[c][q] = qs[q];
    \\        }
    \\        for (uint rr = 0u; rr < 2u; ++rr) {
    \\            uint in_off = (first_r + rr) * uint(in_dim) + b * 32u + il; float yl[16]; float sumy = 0.0f;
    \\            for (uint i = 0u; i < 8u; i += 2u) {
    \\                float x0 = input[in_off + i]; float x1 = input[in_off + i + 1u]; float x16 = input[in_off + 16u + i]; float x17 = input[in_off + 16u + i + 1u];
    \\                sumy += x0 + x1 + x16 + x17; yl[i] = x0; yl[i + 1u] = x1 / 256.0f; yl[i + 8u] = x16 / 16.0f; yl[i + 9u] = x17 / 4096.0f;
    \\            }
    \\            for (uint c = 0u; c < NR0; ++c) {
    \\                float qacc = 0.0f;
    \\                for (uint i = 0u; i < 8u; i += 2u) {
    \\                    uint packed = uint(qs_cache[c][i >> 1]); qacc += yl[i] * float(packed & 0x000Fu); qacc += yl[i + 1u] * float(packed & 0x0F00u);
    \\                    qacc += yl[i + 8u] * float(packed & 0x00F0u); qacc += yl[i + 9u] * float(packed & 0xF000u);
    \\                }
    \\                acc[c][rr] += dscale[c] * (qacc - 8.0f * sumy);
    \\            }
    \\        }
    \\    }
    \\    for (uint c = 0u; c < NR0; ++c) for (uint rr = 0u; rr < 2u; ++rr) {
    \\        float total = simd_sum(acc[c][rr]); uint col = first_o + c; uint row = first_r + rr;
    \\        if (lane_id == 0u && col < uint(out_dim) && row < uint(rows)) output[row * uint(out_dim) + col] = total;
    \\    }
    \\}
    \\
;

pub const Helper = struct { name: []const u8, msl: []const u8 };

pub const helper_half_le_to_float = Helper{
    .name = "antfly_qk_half_le_to_float",
    .msl = "inline float antfly_qk_half_le_to_float(device const uchar *p) { ushort bits = (ushort(p[0]) | (ushort(p[1]) << 8)); return float(as_type<half>(bits)); }",
};
pub const helper_f32_le_to_float = Helper{
    .name = "antfly_qk_f32_le_to_float",
    .msl = "inline float antfly_qk_f32_le_to_float(device const uchar *p) { uint bits = uint(p[0]) | (uint(p[1]) << 8) | (uint(p[2]) << 16) | (uint(p[3]) << 24); return as_type<float>(bits); }",
};
pub const helper_u32_le = Helper{
    .name = "antfly_qk_u32_le",
    .msl = "inline uint antfly_qk_u32_le(device const uchar *p) { return uint(p[0]) | (uint(p[1]) << 8) | (uint(p[2]) << 16) | (uint(p[3]) << 24); }",
};
pub const helper_gelu = Helper{
    .name = "antfly_qk_gelu",
    .msl = native_math.guardedGeluSource(native_math.metal, "inline", "antfly_qk_gelu", true),
};

/// A packed block recipe plus its Metal vocabulary.
pub const Decoder = struct {
    format: Format,
    weight_param: []const u8,
    lane_decode_fn: []const u8,
    recipe: recipes.Recipe,
    helpers: []const Helper,
};

pub fn decoder(comptime format: Format) Decoder {
    return .{
        .format = format,
        .weight_param = "weight_" ++ @tagName(format),
        .lane_decode_fn = "antfly_" ++ @tagName(format) ++ "_dequant_lane_v2",
        .recipe = recipes.forFormat(format),
        .helpers = switch (format) {
            .q8_k => &.{helper_f32_le_to_float},
            .q5_0, .q5_1 => &.{ helper_half_le_to_float, helper_u32_le },
            else => &.{helper_half_le_to_float},
        },
    };
}

pub const decoders = blk: {
    var result: [recipes.formats.len]Decoder = undefined;
    for (.{ .q4_0, .q4_1, .q5_0, .q5_1, .q8_0, .q8_1, .q8_k, .q2_k, .q3_k, .q4_k, .q5_k, .q6_k }, 0..) |format, i| result[i] = decoder(format);
    break :blk result;
};

pub fn decoderFor(format: Format) ?Decoder {
    for (decoders) |d| if (d.format == format) return d;
    return null;
}

/// How a kernel reduces per-thread partial sums.
pub const Reduction = enum(u8) {
    /// One simdgroup (32 threads); `simd_sum` only.
    simd_sum,
    /// Several simdgroups; a `partial[threads]` barrier tree.
    threadgroup_tree,
    /// Several simdgroups; `simd_sum` into `partial[32]`, then a final `simd_sum`.
    hybrid_simd,
    /// Independent simdgroups each produce a register tile; no cross-simdgroup reduction.
    simdgroup_tiled,
    /// Five or eight simdgroups stage a 40x32x64 or 64x32x64 half tile for simdgroup matrices.
    simdgroup_matrix,
};

pub const Epilogue = enum { none, bias, bias_gelu, relu };

pub const Schedule = struct {
    threads_per_threadgroup: u16,
    cols_per_threadgroup: u8,
    reduction: Reduction,
    rows_per_threadgroup: u8 = 1,
};

pub const Route = struct { format: Format, epilogue: Epilogue, schedule: Schedule };

/// The schedule of every production Metal small-batch route (2 to 8 rows;
/// Q4_K/Q6_K to 64). It generates the runtime launch table and the kernels.
pub const production_routes = [_]Route{
    // 32-value blocks, single simdgroup.
    .{ .format = .q4_0, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    .{ .format = .q4_1, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 2, .reduction = .simd_sum } },
    .{ .format = .q5_0, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    .{ .format = .q5_1, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 2, .reduction = .simd_sum } },
    .{ .format = .q8_0, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 2, .reduction = .simd_sum } },
    .{ .format = .q8_0, .epilogue = .bias, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    .{ .format = .q8_0, .epilogue = .bias_gelu, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 2, .reduction = .simd_sum } },
    .{ .format = .q8_0, .epilogue = .relu, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    .{ .format = .q8_1, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    // 256-value blocks reduced on a single simdgroup (strided lanes).
    .{ .format = .q8_k, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 64, .cols_per_threadgroup = 1, .reduction = .hybrid_simd } },
    .{ .format = .q2_k, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 1, .reduction = .hybrid_simd } },
    .{ .format = .q2_k, .epilogue = .bias, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    .{ .format = .q2_k, .epilogue = .bias_gelu, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    .{ .format = .q3_k, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    .{ .format = .q3_k, .epilogue = .bias, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    .{ .format = .q3_k, .epilogue = .bias_gelu, .schedule = .{ .threads_per_threadgroup = 32, .cols_per_threadgroup = 1, .reduction = .simd_sum } },
    // Q4_K shares weights across two rows and activations across sixteen columns.
    .{ .format = .q4_k, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 16, .rows_per_threadgroup = 2, .reduction = .simdgroup_tiled } },
    .{ .format = .q4_k, .epilogue = .bias, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 16, .rows_per_threadgroup = 2, .reduction = .simdgroup_tiled } },
    .{ .format = .q4_k, .epilogue = .bias_gelu, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 16, .rows_per_threadgroup = 2, .reduction = .simdgroup_tiled } },
    .{ .format = .q5_k, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 256, .cols_per_threadgroup = 1, .reduction = .hybrid_simd } },
    .{ .format = .q5_k, .epilogue = .bias, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 1, .reduction = .hybrid_simd } },
    .{ .format = .q5_k, .epilogue = .bias_gelu, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 1, .reduction = .hybrid_simd } },
    // Q6_K uses the same two-row by sixteen-column register tile as Q4_K.
    .{ .format = .q6_k, .epilogue = .none, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 16, .rows_per_threadgroup = 2, .reduction = .simdgroup_tiled } },
    .{ .format = .q6_k, .epilogue = .bias, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 16, .rows_per_threadgroup = 2, .reduction = .simdgroup_tiled } },
    .{ .format = .q6_k, .epilogue = .bias_gelu, .schedule = .{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 16, .rows_per_threadgroup = 2, .reduction = .simdgroup_tiled } },
};

/// Helper names already written, so the shared vocabulary appears once.
/// Fixed storage keeps it usable at compile time.
pub const EmittedNames = struct {
    names: [64][]const u8 = undefined,
    len: usize = 0,

    pub fn contains(self: *const EmittedNames, name: []const u8) bool {
        for (self.names[0..self.len]) |n| if (std.mem.eql(u8, n, name)) return true;
        return false;
    }
    pub fn add(self: *EmittedNames, name: []const u8) void {
        std.debug.assert(self.len < self.names.len);
        self.names[self.len] = name;
        self.len += 1;
    }
};

pub fn emitHelper(w: anytype, names: *EmittedNames, helper: Helper) !void {
    if (names.contains(helper.name)) return;
    names.add(helper.name);
    try w.writeAll(helper.msl);
    try w.writeAll("\n");
}

/// A recipe-rendered helper: written once under `name`.
fn emitRecipe(w: anytype, names: *EmittedNames, recipe: recipes.Recipe, name: []const u8) !void {
    if (names.contains(name)) return;
    names.add(name);
    try recipes.renderTo(w, recipe, .metal, name);
    try w.writeAll("\n");
}

/// The lane decoder of one format and the header helpers it calls.
pub fn emitDecoder(w: anytype, names: *EmittedNames, d: Decoder) !void {
    if (d.format == .q4_k) {
        inline for (.{ false, true }) |minimum| {
            try emitRecipe(w, names, recipes.scaleMinHeader(minimum), if (minimum) "antfly_qk_header_min" else "antfly_qk_header_scale");
        }
        try emitHelper(w, names, .{
            .name = "antfly_qk_unpack_scale_min_6bit",
            .msl = "inline void antfly_qk_unpack_scale_min_6bit(device const uchar *scales, int sub, thread float &scale, thread float &min_v) { scale = antfly_qk_header_scale(scales, sub); min_v = antfly_qk_header_min(scales, sub); }",
        });
    }
    if (d.format == .q6_k) {
        try emitRecipe(w, names, d.recipe.component(d.recipe.scale_component.?), "antfly_qk_q6_k_scale");
        try emitRecipe(w, names, d.recipe.component(d.recipe.value_component.?), "antfly_qk_q6_k_value");
    }
    try emitRecipe(w, names, d.recipe, d.lane_decode_fn);
}

fn log2(value: usize) u6 {
    return @intCast(std.math.log2_int(usize, value));
}

/// The decode policy struct a projection schedule reads. Keep it transparent
/// to Metal's inliner: omitting the attribute regresses Q4_K 64-thread
/// tree/hybrid reductions by about 9%.
pub fn emitProjectionPolicy(w: anytype, d: Decoder) !void {
    try w.print("struct antfly_projection_decode_{s} {{\n    enum : int {{ values = {d}, bytes = {d}, shift = {d} }};\n    __attribute__((always_inline)) static float decode(device const uchar* block, int lane) {{ return {s}(block, lane); }}\n", .{ @tagName(d.format), d.format.valuesPerBlock().?, d.format.bytesPerBlock().?, log2(d.format.valuesPerBlock().?), d.lane_decode_fn });
    switch (d.format) {
        .q4_k => try w.writeAll(
            \\    using Scalar = half; using Matrix = simdgroup_half8x8; using Scale = float2;
            \\    enum : uint { sub_shift = 2u, sub_mask = 3u, sub_values = 32u };
            \\    static Scale scale(device const uchar* block, uint sub) { float raw_scale = 0.0f; float raw_min = 0.0f; antfly_qk_unpack_scale_min_6bit(block + 4u, int(sub), raw_scale, raw_min); return float2(antfly_qk_half_le_to_float(block) * raw_scale, antfly_qk_half_le_to_float(block + 2u) * raw_min); }
            \\    static float value(device const uchar* block, Scale scale, uint sub, uint j0, uint i) { const uint chunk = sub >> 1; const bool high = (sub & 1u) != 0u; device const uchar* qs = block + 16u + chunk * 32u + j0; uchar packed = qs[i]; return scale.x * float(high ? packed >> 4 : packed & 0x0fu) - scale.y; }
            \\
        ),
        .q6_k => try w.writeAll(
            \\    using Scalar = float; using Matrix = simdgroup_float8x8; using Scale = float;
            \\    enum : uint { sub_shift = 1u, sub_mask = 1u, sub_values = 16u };
            \\    static Scale scale(device const uchar* block, uint sub) { return antfly_qk_q6_k_scale(block, int(sub * 16u)); }
            \\    static float value(device const uchar* block, Scale scale, uint sub, uint j0, uint i) { return scale * antfly_qk_q6_k_value(block, int(sub * 16u + j0 + i)); }
            \\
        ),
        else => {},
    }
    try w.writeAll("};\n");
}

/// The helpers, lane decoder and decode policy one format's kernels need,
/// each written once across a region.
pub fn emitFormatPrelude(w: anytype, names: *EmittedNames, d: Decoder) !void {
    for (d.helpers) |helper| try emitHelper(w, names, helper);
    try emitHelper(w, names, helper_gelu);
    try emitDecoder(w, names, d);
    if (!names.contains(d.weight_param)) {
        try emitProjectionPolicy(w, d);
        names.add(d.weight_param);
    }
}

/// The schedule call inside a kernel body.
pub fn emitComputation(w: anytype, d: Decoder, schedule: Schedule, epilogue: Epilogue) !void {
    const ep = switch (epilogue) {
        .none => "antfly_projection_plain",
        .bias => "antfly_projection_bias",
        .bias_gelu => "antfly_projection_bias_gelu",
        .relu => "antfly_projection_relu",
    };
    const format = @tagName(d.format);
    const bias = if (epilogue == .bias or epilogue == .bias_gelu) "bias" else "nullptr";
    const groups = schedule.threads_per_threadgroup / 32;
    const columns = schedule.cols_per_threadgroup / @as(u8, @intCast(groups));
    switch (schedule.reduction) {
        .simdgroup_matrix => {
            const scalar_bytes: usize = if (d.format == .q6_k) 4 else 2;
            const shared_bytes = @max((2048 + @as(usize, schedule.rows_per_threadgroup) * 32) * scalar_bytes, @as(usize, schedule.rows_per_threadgroup) * 64 * 4);
            try w.print("    threadgroup uchar shared[{d}];\n    antfly_projection_matrix<antfly_projection_decode_{s}, {d}u, {d}u>(input, {s}, output, rows, in_dim, out_dim, thread_pos, group_pos, simdgroup_id, shared);\n", .{ shared_bytes, format, schedule.rows_per_threadgroup, schedule.threads_per_threadgroup, d.weight_param });
        },
        .simdgroup_tiled => if (d.format == .q4_0) {
            try w.print("    antfly_projection_q4_packed_tile<{d}u, {d}u>(input, {s}, output, rows, in_dim, out_dim, lane_id, simdgroup_id, group_pos);\n", .{ groups, columns, d.weight_param });
        } else {
            try w.print("    antfly_projection_k_tile<antfly_projection_decode_{s}, {s}, {d}u, {d}u, {d}u>(input, {s}, {s}, output, rows, in_dim, out_dim, lane_id, simdgroup_id, group_pos);\n", .{ format, ep, groups, columns, schedule.rows_per_threadgroup, d.weight_param, bias });
        },
        else => if (schedule.cols_per_threadgroup == 2) {
            try w.print("    antfly_projection_two_columns<antfly_projection_decode_{s}, {s}>(input, {s}, {s}, output, rows, in_dim, out_dim, thread_pos, group_pos);\n", .{ format, ep, d.weight_param, bias });
        } else {
            const reduction: u8 = switch (schedule.reduction) {
                .simd_sum => 0,
                .threadgroup_tree => 1,
                .hybrid_simd => 2,
                else => unreachable,
            };
            if (reduction != 0) try w.print("    threadgroup float partial[{d}];\n", .{if (reduction == 1) schedule.threads_per_threadgroup else @as(u16, 32)});
            try w.print("    antfly_projection_column<antfly_projection_decode_{s}, {s}, {d}u, {d}u>(input, {s}, {s}, output, rows, in_dim, out_dim, thread_pos, group_pos, {s}, {s}, {s});\n", .{ format, ep, schedule.threads_per_threadgroup, reduction, d.weight_param, bias, if (reduction == 2) "lane_id" else "0", if (reduction == 2) "simdgroup_id" else "0", if (reduction != 0) "partial" else "nullptr" });
        },
    }
}

/// One kernel. Buffers: input=0, weight=1, [bias=2], output, rows, in_dim,
/// out_dim; bias shifts output and the scalars up by one slot.
pub fn emitKernel(w: anytype, kernel_id: []const u8, d: Decoder, schedule: Schedule, epilogue: Epilogue) !void {
    const has_bias = epilogue == .bias or epilogue == .bias_gelu;
    const bias_param = if (has_bias) "device const float *bias [[buffer(2)]], " else "";
    const out_idx: u8 = if (has_bias) 3 else 2;
    const simd_params = if (schedule.reduction == .hybrid_simd or schedule.reduction == .simdgroup_tiled or schedule.reduction == .simdgroup_matrix)
        ", ushort lane_id [[thread_index_in_simdgroup]], ushort simdgroup_id [[simdgroup_index_in_threadgroup]]"
    else
        "";
    try w.print("kernel void {s}(device const float *input [[buffer(0)]], device const uchar *{s} [[buffer(1)]], {s}device float *output [[buffer({d})]], constant int &rows [[buffer({d})]], constant int &in_dim [[buffer({d})]], constant int &out_dim [[buffer({d})]], uint3 thread_pos [[thread_position_in_threadgroup]], uint3 group_pos [[threadgroup_position_in_grid]]{s}) {{\n", .{ kernel_id, d.weight_param, bias_param, out_idx, out_idx + 1, out_idx + 2, out_idx + 3, simd_params });
    try emitComputation(w, d, schedule, epilogue);
    try w.writeAll("}\n");
}

/// The Q4_0 small-batch kernel, its helpers and the native projection
/// schedules, written ahead of the quant generator's Metal region (which
/// skips every name listed in `q4_0_region_names`).
pub const q4_0_kernel_id = "antfly_q4_0_small_batch_msl_v1";
const q4_0_render = blk: {
    @setEvalBranchQuota(10_000_000);
    const route = production_routes[0];
    if (route.format != .q4_0 or route.epilogue != .none) @compileError("first production route must be Q4_0");
    var w = ComptimeWriter{};
    var names = EmittedNames{};
    emitFormatPrelude(&w, &names, decoder(.q4_0)) catch unreachable;
    w.writeAll(projection_native) catch unreachable;
    emitKernel(&w, q4_0_kernel_id, decoder(.q4_0), route.schedule, route.epilogue) catch unreachable;
    break :blk .{ .text = w.text, .names = names };
};
pub const q4_0_region = q4_0_render.text;
pub const q4_0_region_names = q4_0_render.names;

pub fn formatConstant(format: Format) ?[]const u8 {
    return switch (format) {
        .q2_k => "ANTFLY_METAL_QUANT_FORMAT_Q2_K",
        .q3_k => "ANTFLY_METAL_QUANT_FORMAT_Q3_K",
        .q4_0 => "ANTFLY_METAL_QUANT_FORMAT_Q4_0",
        .q4_1 => "ANTFLY_METAL_QUANT_FORMAT_Q4_1",
        .q4_k => "ANTFLY_METAL_QUANT_FORMAT_Q4_K",
        .q5_0 => "ANTFLY_METAL_QUANT_FORMAT_Q5_0",
        .q5_1 => "ANTFLY_METAL_QUANT_FORMAT_Q5_1",
        .q5_k => "ANTFLY_METAL_QUANT_FORMAT_Q5_K",
        .q6_k => "ANTFLY_METAL_QUANT_FORMAT_Q6_K",
        .q8_0 => "ANTFLY_METAL_QUANT_FORMAT_Q8_0",
        .q8_1 => "ANTFLY_METAL_QUANT_FORMAT_Q8_1",
        .q8_k => "ANTFLY_METAL_QUANT_FORMAT_Q8_K",
        else => null,
    };
}

pub fn epilogueConstant(epilogue: Epilogue) []const u8 {
    return switch (epilogue) {
        .none => "ANTFLY_METAL_GENERATED_QUANT_EPILOGUE_NONE",
        .bias => "ANTFLY_METAL_GENERATED_QUANT_EPILOGUE_BIAS",
        .bias_gelu => "ANTFLY_METAL_GENERATED_QUANT_EPILOGUE_BIAS_GELU",
        .relu => "ANTFLY_METAL_GENERATED_QUANT_EPILOGUE_RELU",
    };
}

const launch_tail =
    \\};
    \\
    \\static bool antfly_metal_generated_quant_launch_shape_for(
    \\    uint32_t format,
    \\    antfly_metal_generated_quant_epilogue epilogue,
    \\    size_t rows,
    \\    antfly_metal_generated_quant_launch_shape *shape
    \\) {
    \\    const bool extended_rows = format == ANTFLY_METAL_QUANT_FORMAT_Q4_K || format == ANTFLY_METAL_QUANT_FORMAT_Q6_K;
    \\    if (shape == NULL || rows < 2u || rows > (extended_rows ? 64u : 8u)) return false;
    \\    const size_t entry_count = sizeof(antfly_metal_generated_quant_launch_table) / sizeof(antfly_metal_generated_quant_launch_table[0]);
    \\    for (size_t i = 0; i < entry_count; ++i) {
    \\        const antfly_metal_generated_quant_launch_entry *entry = &antfly_metal_generated_quant_launch_table[i];
    \\        if (entry->format == format && entry->epilogue == epilogue) {
    \\            shape->threads_per_threadgroup = entry->threads_per_threadgroup;
    \\            shape->cols_per_threadgroup = entry->cols_per_threadgroup;
    \\            shape->rows_per_threadgroup = entry->rows_per_threadgroup;
    \\            return true;
    \\        }
    \\    }
    \\    return false;
    \\}
    \\
;

/// The runtime launch-shape table and lookup in metal_kernels.m: the
/// dispatch grid of every production route.
pub const launch_table = blk: {
    @setEvalBranchQuota(1_000_000);
    var out: []const u8 =
        \\typedef struct antfly_metal_generated_quant_launch_entry {
        \\    uint32_t format;
        \\    antfly_metal_generated_quant_epilogue epilogue;
        \\    NSUInteger threads_per_threadgroup;
        \\    NSUInteger cols_per_threadgroup;
        \\    NSUInteger rows_per_threadgroup;
        \\} antfly_metal_generated_quant_launch_entry;
        \\
        \\static const antfly_metal_generated_quant_launch_entry antfly_metal_generated_quant_launch_table[] = {
        \\
    ;
    for (production_routes) |route| {
        out = out ++ std.fmt.comptimePrint("    {{ {s}, {s}, {d}u, {d}u, {d}u }},\n", .{
            formatConstant(route.format).?,
            epilogueConstant(route.epilogue),
            route.schedule.threads_per_threadgroup,
            route.schedule.cols_per_threadgroup,
            route.schedule.rows_per_threadgroup,
        });
    }
    break :blk out ++ launch_tail;
};

test "Metal Q4_0 small-batch region holds its kernel once and the native schedules" {
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, q4_0_region, "kernel void "));
    try std.testing.expect(std.mem.indexOf(u8, q4_0_region, projection_native) != null);
    try std.testing.expect(q4_0_region_names.contains("weight_q4_0"));
}

test "Metal small-batch launch table names every production route once" {
    try std.testing.expectEqual(production_routes.len, std.mem.count(u8, launch_table, "    { ANTFLY_METAL_QUANT_FORMAT_"));
}

test "Metal small-batch renderers write the same text at compile time and at run time" {
    const comptime_text = comptime blk: {
        var w = ComptimeWriter{};
        var names = EmittedNames{};
        emitFormatPrelude(&w, &names, decoder(.q4_0)) catch unreachable;
        emitKernel(&w, "k", decoder(.q4_0), production_routes[0].schedule, .none) catch unreachable;
        break :blk w.text;
    };
    var buffer: std.Io.Writer.Allocating = .init(std.testing.allocator);
    defer buffer.deinit();
    var names = EmittedNames{};
    try emitFormatPrelude(&buffer.writer, &names, decoder(.q4_0));
    try emitKernel(&buffer.writer, "k", decoder(.q4_0), production_routes[0].schedule, .none);
    try std.testing.expectEqualStrings(comptime_text, buffer.written());
}
