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

//! Row-major F32 LoRA up projection fused with scaling and residual addition.
const std = @import("std");
const tile = @import("antfly_tile");
const entries = @import("../cuda_standalone.zig").memorilla_entries;

pub const schedule = .{ .rows = 8, .threads = 256, .max_rank = 64 };
const f = tile.fexpr;
pub const adapter = f.operand("base").plus(f.operand("scale").times(f.acc));

fn number(comptime value: usize) []const u8 {
    return std.fmt.comptimePrint("{d}", .{value});
}

pub const source = @import("../native_program.zig").render(
    \\// Generated from src/tile/families/lora_up_add_f32.zig.
    \\// Rank-r adapter epilogue: out = base + scale * down @ up^T,
    \\// F32, base/out [rows, out_dim], down [rows, rank], up [out_dim, rank],
    \\// rank <= {{max_rank}}. One block = {{lora_rows}} rows x {{lora_threads}} output columns; the {{lora_rows}} down rows sit in
    \\// shared memory, each thread reads its up row once for all {{lora_rows}} rows.
    \\extern "C" __global__ void __launch_bounds__({{lora_threads}}) {{lora}}(
    \\    float* __restrict__ out,
    \\    const float* __restrict__ base,
    \\    const float* __restrict__ down,
    \\    const float* __restrict__ up,
    \\    float scale,
    \\    unsigned int rows,
    \\    unsigned int out_dim,
    \\    unsigned int rank)
    \\{
    \\    __shared__ float sd[{{lora_rows}}][{{max_rank}}];
    \\    if (rank == 0u || rank > {{max_rank}}u) return;
    \\    const unsigned int r0 = blockIdx.x * {{lora_rows}}u;
    \\    const unsigned int j = blockIdx.y * {{lora_threads}}u + threadIdx.x;
    \\    for (unsigned int i = threadIdx.x; i < {{lora_rows}}u * rank; i += {{lora_threads}}u) {
    \\        const unsigned int rr = i / rank, k = i % rank;
    \\        sd[rr][k] = (r0 + rr < rows) ? down[(size_t)(r0 + rr) * rank + k] : 0.f;
    \\    }
    \\    __syncthreads();
    \\    if (j >= out_dim) return;
    \\    float acc[{{lora_rows}}];
    \\#pragma unroll
    \\    for (int rr = 0; rr < {{lora_rows}}; ++rr) acc[rr] = 0.f;
    \\    const float* uj = up + (size_t)j * rank;
    \\    for (unsigned int k = 0; k < rank; ++k) {
    \\        const float w = uj[k];
    \\#pragma unroll
    \\        for (int rr = 0; rr < {{lora_rows}}; ++rr) acc[rr] = fmaf(sd[rr][k], w, acc[rr]);
    \\    }
    \\#pragma unroll
    \\    for (int rr = 0; rr < {{lora_rows}}; ++rr) {
    \\        const unsigned int r = r0 + rr;
    \\        if (r < rows) {
    \\            const size_t o = (size_t)r * out_dim + j;
    \\            out[o] = {{epilogue}};
    \\        }
    \\    }
    \\}
    \\
, .{
    .lora = entries.lora,
    .lora_rows = number(schedule.rows),
    .lora_threads = number(schedule.threads),
    .max_rank = number(schedule.max_rank),
    .epilogue = f.binding(adapter, tile.native_math.cuda, .{ .value = "acc[rr]", .scale = "scale", .base = "base[o]" }),
});
