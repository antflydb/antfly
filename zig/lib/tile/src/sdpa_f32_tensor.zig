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

//! Scaled dot-product attention over F32 rows on Metal tensor operations
//! (`attention.sdpa_f32_tensor`).
//!
//! One threadgroup of three SIMD groups owns 16 query rows of one head and
//! walks the keys 96 at a time. Each SIMD group runs the 16x32 QK product for
//! a third of the block and accumulates a third of the value columns, both as
//! `matmul2d` tensor operations reading the query, key and value rows in
//! place through strided tensors: nothing is staged except the block's scores
//! and probabilities. The softmax is online: every block rescales the running
//! sums by `exp(old_peak - new_peak)` before accumulating `probs * V`, and the
//! final store divides by the running total. Scores are scaled by
//! `rsqrt(head_dim)`.
//!
//! No row past the sequence is read. The last query tile and the last key
//! block start at `n - 16` and `n - 96`; the rows they share with their
//! predecessor are not stored again and are masked out of the softmax.
//!
//! At 2,430 rows, 16 heads and head dimension 72 on an M4 Max this takes
//! 3.7 ms against 7.6 ms for the 24-row SIMD-group-matrix kernel.
//!
//! The value product needs a column count per SIMD group that is a multiple
//! of 8, so the head dimension must be a multiple of 24.

const std = @import("std");
const source_template = @import("source_template.zig");

/// Head dimension of each exported kernel, in entry order.
pub const head_dims = [_][]const u8{"72"};

/// Query rows per threadgroup, SIMD groups per threadgroup and the smallest
/// sequence the kernel accepts (one full key block).
pub const query_rows = 16;
pub const simd_groups = 3;
pub const min_rows = 96;

const metal_body =
    \\struct antfly_sdpa_tensor_params {
    \\    uint batch, seq_len, num_heads, head_dim, bias_mode, has_mask, layout, reserved1;
    \\};
    \\
    \\struct antfly_sdpa_tensor_workspace {
    \\    float scores[16 * 96], probs[16 * 96], peaks[16], totals[16], correction[16];
    \\};
    \\
    \\template <uint D>
    \\inline void antfly_sdpa_tensor_rows(device float *q, device float *k, device float *v, device float *out,
    \\                                    constant antfly_sdpa_tensor_params &p, uint tid, ushort sg, ushort lane,
    \\                                    uint3 group, threadgroup antfly_sdpa_tensor_workspace &work) {
    \\    constexpr uint Rows = 16, Groups = 3, Keys = 32, Block = Groups * Keys;
    \\    const uint n = p.seq_len, heads = p.num_heads, head = group.y % heads, stride = heads * D;
    \\    const uint head_offset = (group.y / heads) * n * stride + head * D;
    \\    q += head_offset;
    \\    k += head_offset;
    \\    v += head_offset;
    \\    out += head_offset;
    \\    const uint first = Rows * group.x, base = min(first, n - Rows);
    \\    const uint key_column = sg * Keys, value_column = sg * (D / Groups);
    \\    if (tid < Rows) {
    \\        work.peaks[tid] = -INFINITY;
    \\        work.totals[tid] = 0.f;
    \\    }
    \\    tensor<device float, dextents<int, 2>, tensor_inline> queries(q + base * stride, dextents<int, 2>(D, Rows),
    \\                                                                  array<int, 2>{1, int(stride)});
    \\    tensor<threadgroup float, dextents<int, 2>, tensor_inline> probs(work.probs, dextents<int, 2>(Block, Rows),
    \\                                                                     array<int, 2>{1, int(Block)});
    \\    tensor<threadgroup float, dextents<int, 2>, tensor_inline> scores(work.scores + key_column,
    \\                                                                      dextents<int, 2>(Keys, Rows),
    \\                                                                      array<int, 2>{1, int(Block)});
    \\    constexpr auto score_product = matmul2d_descriptor(Rows, Keys, dynamic_length_v<int>, false, true, false);
    \\    constexpr auto value_product = matmul2d_descriptor(Rows, D / Groups, dynamic_length_v<int>, false, false, false,
    \\                                                       matmul2d_descriptor::mode::multiply_accumulate);
    \\    matmul2d<score_product, execution_simdgroups<1>> score_op;
    \\    matmul2d<value_product, execution_simdgroups<1>> value_op;
    \\    tensor<device float, dextents<int, 2>, tensor_inline> first_values(v + value_column,
    \\                                                                       dextents<int, 2>(D / Groups, Block),
    \\                                                                       array<int, 2>{1, int(stride)});
    \\    auto sums = value_op.template get_destination_cooperative_tensor<decltype(probs), decltype(first_values), float>();
    \\    for (ushort i = 0; i < sums.get_capacity(); i++)
    \\        sums[i] = 0;
    \\    const float scale = rsqrt(float(D));
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    for (uint start = 0; start < n; start += Block) {
    \\        const uint from = min(start, n - Block);
    \\        tensor<device float, dextents<int, 2>, tensor_inline> keys(k + (from + key_column) * stride,
    \\                                                                   dextents<int, 2>(D, Keys),
    \\                                                                   array<int, 2>{1, int(stride)});
    \\        auto dots = score_op.template get_destination_cooperative_tensor<decltype(queries), decltype(keys), float>();
    \\        score_op.run(queries, keys, dots);
    \\        dots.store(scores);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint row = sg; row < Rows; row += Groups) {
    \\            float x[Groups], peak = -INFINITY;
    \\            for (uint j = 0; j < Groups; j++) {
    \\                uint column = lane + j * 32;
    \\                x[j] = from + column >= start ? work.scores[row * Block + column] * scale : -INFINITY;
    \\                peak = max(peak, x[j]);
    \\            }
    \\            peak = max(work.peaks[row], simd_max(peak));
    \\            float rescale = exp(work.peaks[row] - peak), sum = 0.f;
    \\            for (uint j = 0; j < Groups; j++) {
    \\                float weight = exp(x[j] - peak);
    \\                work.probs[row * Block + lane + j * 32] = weight;
    \\                sum += weight;
    \\            }
    \\            sum = simd_sum(sum);
    \\            if (lane == 0) {
    \\                work.peaks[row] = peak;
    \\                work.totals[row] = work.totals[row] * rescale + sum;
    \\                work.correction[row] = rescale;
    \\            }
    \\        }
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (ushort i = 0; i < sums.get_capacity(); i++) {
    \\            auto at = sums.get_multidimensional_index(i);
    \\            sums[i] *= work.correction[at[1]];
    \\        }
    \\        tensor<device float, dextents<int, 2>, tensor_inline> values(v + from * stride + value_column,
    \\                                                                     dextents<int, 2>(D / Groups, Block),
    \\                                                                     array<int, 2>{1, int(stride)});
    \\        value_op.run(probs, values, sums);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    }
    \\    for (ushort i = 0; i < sums.get_capacity(); i++) {
    \\        auto at = sums.get_multidimensional_index(i);
    \\        uint row = base + at[1];
    \\        if (row >= first && at[0] >= 0 && at[0] < int(D / Groups) && at[1] >= 0 && at[1] < int(Rows))
    \\            out[row * stride + value_column + at[0]] = sums[i] / work.totals[at[1]];
    \\    }
    \\}
    \\
    \\
;

const metal_entry_marker =
    \\// native-program:entry antfly_sdpa_f32_tensor_hd{{dim}}_q16
    \\
;

const metal_entry =
    \\kernel void antfly_sdpa_f32_tensor_hd{{dim}}_q16(device float *q [[buffer(0)]], device float *k [[buffer(1)]],
    \\                                            device float *v [[buffer(2)]], device float *out [[buffer(5)]],
    \\                                            constant antfly_sdpa_tensor_params &p [[buffer(6)]],
    \\                                            uint tid [[thread_index_in_threadgroup]],
    \\                                            ushort sg [[simdgroup_index_in_threadgroup]],
    \\                                            ushort lane [[thread_index_in_simdgroup]],
    \\                                            uint3 group [[threadgroup_position_in_grid]]) {
    \\    threadgroup antfly_sdpa_tensor_workspace work;
    \\    antfly_sdpa_tensor_rows<{{dim}}>(q, k, v, out, p, tid, sg, lane, group, work);
    \\}
    \\
;

/// The Metal family (`attention.sdpa_f32_tensor`). The shared body follows
/// the first entry marker, so it belongs to the first exported program.
pub const metal_source = blk: {
    var text: []const u8 = "";
    for (head_dims, 0..) |dim, i| {
        if (i != 0) text = text ++ "\n";
        text = text ++ source_template.render(metal_entry_marker, .{ .dim = dim });
        if (i == 0) text = text ++ metal_body;
        text = text ++ source_template.render(metal_entry, .{ .dim = dim });
    }
    break :blk text;
};

test "tensor SDPA Metal source instantiates one body per head dimension" {
    inline for (head_dims) |dim| {
        try std.testing.expect(std.mem.indexOf(u8, metal_source, "// native-program:entry antfly_sdpa_f32_tensor_hd" ++ dim ++ "_q16\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, metal_source, "antfly_sdpa_tensor_rows<" ++ dim ++ ">(q, k, v, out, p, tid, sg, lane, group, work);") != null);
        try std.testing.expectEqual(@as(usize, 0), (try std.fmt.parseInt(usize, dim, 10)) % (8 * simd_groups));
    }
    try std.testing.expectEqual(head_dims.len, std.mem.count(u8, metal_source, "kernel void "));
    try std.testing.expectEqual(@as(usize, 1), std.mem.count(u8, metal_source, "inline void antfly_sdpa_tensor_rows("));
    try std.testing.expect(std.mem.endsWith(u8, metal_source, "}\n"));
}
