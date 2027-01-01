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

//! The promoted Q4_0 x q8_1 gated down projection (`ffn_schedules`, with the
//! legacy zero-sum q8_1 policy) and the one-row Q4_0 x q8_1 argmax candidate.
//! Each body keeps its decode, product and reduction order as written.

/// The compile-time Q4_0 x q8_1 gated down schedule. Written as a whole file
/// to `lib/tile/src/templates/cuda_q4_q8_projection.cuh` (standalone
/// candidates include it) and inlined in the promoted projection region.
pub const ffn_schedules =
    \\// Copyright 2026 Antfly, Inc.
    \\// SPDX-License-Identifier: Apache-2.0
    \\// Native compile-time Q4_0/Q8_1 gated down schedule. Preserve the
    \\// caller's address width and Decode input-sum precision.
    \\#ifndef ANTFLY_Q8_1_NATIVE_INPUT
    \\#define ANTFLY_Q8_1_NATIVE_INPUT(Address) \
    \\    const unsigned char *q8_bp = Address; \
    \\    const float q8_d = antfly_half_bits_to_float(((const unsigned short *)q8_bp)[0]); \
    \\    const float q8_sum = Decode::input_sum(q8_bp); \
    \\    const signed char *q8_values = (const signed char *)(q8_bp + 4u); \
    \\    const unsigned int q8_base0 = iqs * 4u; \
    \\    const unsigned int q8_base1 = q8_base0 + 4u; \
    \\    const int q8_low0 = *(const int *)(q8_values + q8_base0); \
    \\    const int q8_high0 = *(const int *)(q8_values + q8_base0 + 16u); \
    \\    const int q8_low1 = *(const int *)(q8_values + q8_base1); \
    \\    const int q8_high1 = *(const int *)(q8_values + q8_base1 + 16u)
    \\#endif
    \\
    \\#define ANTFLY_Q4_Q8_DOWN_PARAMS float* dst, const unsigned char* q8_input, const unsigned char* weight, unsigned int rows, unsigned int in_dim, unsigned int out_dim
    \\#define ANTFLY_Q4_Q8_DOWN_ARGS dst, q8_input, weight, rows, in_dim, out_dim
    \\template<unsigned Threads, unsigned Cols, typename Decode>
    \\__device__ __forceinline__ void antfly_q4_q8_down(ANTFLY_Q4_Q8_DOWN_PARAMS) {
    \\    const unsigned int cols = Cols;
    \\    if (rows == 0u || (in_dim & 31u) != 0u || out_dim == 0u) return;
    \\    const unsigned int row_blocks = in_dim >> 5;
    \\    const unsigned int col_tiles = (out_dim + cols - 1u) / cols;
    \\    const unsigned int row = blockIdx.x / col_tiles;
    \\    const unsigned int col_tile = (blockIdx.x % col_tiles) * cols;
    \\    const unsigned int tid = threadIdx.x;
    \\    const unsigned int lane = tid & 31u;
    \\    const unsigned int warp = tid >> 5u;
    \\    if (blockDim.x != Threads || row >= rows) return;
    \\
    \\    __shared__ float warp_partial[Cols][Threads / 32u];
    \\    float acc[Cols];
    \\    #pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) acc[c] = 0.0f;
    \\
    \\    const unsigned int iqs = (tid & 1u) * 2u;
    \\    for (unsigned int block = tid >> 1u; block < row_blocks; block += Threads / 2u) {
    \\        ANTFLY_Q8_1_NATIVE_INPUT(q8_input + ((size_t)row * row_blocks + block) * 36u);
    \\
    \\        #pragma unroll
    \\        for (unsigned int c = 0u; c < cols; ++c) {
    \\            const unsigned int col = col_tile + c;
    \\            if (col < out_dim) {
    \\                const unsigned char *bp = weight + ((size_t)col * row_blocks + block) * 18u;
    \\                acc[c] += Decode::dot(bp, q8_d, q8_sum, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\            }
    \\        }
    \\    }
    \\
    \\    #pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) {
    \\        const float sum = antfly_warp_reduce_sum_f32(acc[c]);
    \\        if (lane == 0u) warp_partial[c][warp] = sum;
    \\    }
    \\    __syncthreads();
    \\    if (tid < Cols) {
    \\        float y = 0.0f;
    \\        #pragma unroll
    \\        for (unsigned int w = 0u; w < Threads / 32u; ++w) y += warp_partial[tid][w];
    \\        const unsigned int col = col_tile + tid;
    \\        if (col < out_dim) dst[(size_t)row * out_dim + col] = y;
    \\    }
    \\}
    \\
;

/// How a q8_1 activation block's sum is read, reduced and stored.
pub const Decode = enum {
    /// Zero sum (the historical 36-byte layout); centered words.
    legacy,

    pub fn policy(self: Decode) []const u8 {
        return switch (self) {
            .legacy => "antfly_q8_legacy",
        };
    }
};

pub const legacy_policy =
    \\struct antfly_q8_legacy {
    \\    static __device__ __forceinline__ float input_sum(const unsigned char* bp) { return 0.0f; }
    \\    static __device__ __forceinline__ float output_sum(float x) { return 0.0f; }
    \\    static __device__ __forceinline__ float dot(const unsigned char* bp, float d, float sum, unsigned iqs, int lo0, int hi0, int lo1, int hi1) { return antfly_q4_0_q8_dot16(bp, d, iqs, lo0, hi0, lo1, hi1); }
    \\    static __device__ __forceinline__ void store_sum(unsigned char* bp, float sum) { bp[2] = 0u; bp[3] = 0u; }
    \\};
;

/// `std.fmt` format shared by the compile-time region and the standalone
/// candidate renderer: kernel name, threads per block, columns per block, policy.
pub const down_shell_format =
    \\extern "C" __global__ void {s}(ANTFLY_Q4_Q8_DOWN_PARAMS) {{
    \\    antfly_q4_q8_down<{d}u, {d}u, {s}>(ANTFLY_Q4_Q8_DOWN_ARGS);
    \\}}
    \\
;

pub const Kernel = union(enum) {
    down: struct { threads: u16, columns: u8, decode: Decode },
};

/// The promoted (runtime default) CUDA kernels, in bundle order. The quant
/// compiler's production-enabled CUDA matmul artifacts must name exactly
/// these kernels and plan ids (checked by its tests).
pub const Promoted = struct { kernel_id: []const u8, plan_id: []const u8, kernel: Kernel };
pub const promoted = [_]Promoted{
    .{ .kernel_id = "antfly_q4_0_down_q8_1_mmv_v1", .plan_id = "cuda/q4_0/rows_1/gated_down/mmv", .kernel = .{ .down = .{ .threads = 256, .columns = 4, .decode = .legacy } } },
};

pub fn kernelSource(comptime kernel_id: []const u8, comptime kernel: Kernel) []const u8 {
    const fmt = @import("std").fmt.comptimePrint;
    return switch (kernel) {
        .down => |p| fmt(down_shell_format, .{ kernel_id, p.threads, p.columns, p.decode.policy() }),
    };
}

/// The runtime bundle region: the q8_1 policy, the down schedule, then each
/// promoted kernel.
pub const promoted_region = blk: {
    @setEvalBranchQuota(1_000_000);
    var out: []const u8 = legacy_policy ++ "\n" ++ ffn_schedules;
    for (promoted) |entry| {
        out = out ++ "// Production generated CUDA matmul route from graph/quant_kernel_compiler.zig.\n// kernel_id=" ++
            entry.kernel_id ++ " plan_id=" ++ entry.plan_id ++ "\n" ++ kernelSource(entry.kernel_id, entry.kernel) ++ "\n";
    }
    break :blk out;
};

// ---------------------------------------------------------------------------
// The runtime-wired opt-in candidate: the one-row Q4_0 x q8_1 argmax stage.

pub const argmax_rows_stage1_kernel_id = "antfly_q4_0_q8_1_argmax_rows_stage1_tile8_v1";
pub const argmax_rows_stage1_tail =
    \\    float* partial_values,
    \\    unsigned int* partial_indices,
    \\    const unsigned char* q8_input,
    \\    const unsigned char* weight,
    \\    const int* suppress_token_ids,
    \\    unsigned int rows,
    \\    unsigned int in_dim,
    \\    unsigned int out_dim,
    \\    unsigned int suppress_count
    \\) {
    \\    const unsigned int cols = 8u;
    \\    const unsigned int row_blocks = 48u;
    \\    if (rows != 1u || in_dim != 1536u || out_dim != 262144u || blockDim.x != 96u) return;
    \\
    \\    const unsigned int global_tile = blockIdx.x;
    \\    const unsigned int col_tile = global_tile * cols;
    \\    const unsigned int tid = threadIdx.x;
    \\    const unsigned int lane = tid & 31u;
    \\    const unsigned int warp = tid >> 5u;
    \\    __shared__ float warp_partial[8][3];
    \\    float acc[8];
    \\#pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) acc[c] = 0.0f;
    \\
    \\    const unsigned int iqs = (tid & 1u) * 2u;
    \\    const unsigned int block = tid >> 1u;
    \\    if (block < row_blocks) {
    \\        const unsigned char* q8_bp = q8_input + block * 36u;
    \\        const float q8_d = antfly_half_bits_to_float(((const unsigned short*)q8_bp)[0]);
    \\        const signed char* q8_values = (const signed char*)(q8_bp + 4u);
    \\        const unsigned int q8_base0 = iqs * 4u;
    \\        const unsigned int q8_base1 = q8_base0 + 4u;
    \\        const int q8_low0 = *(const int*)(q8_values + q8_base0);
    \\        const int q8_high0 = *(const int*)(q8_values + q8_base0 + 16u);
    \\        const int q8_low1 = *(const int*)(q8_values + q8_base1);
    \\        const int q8_high1 = *(const int*)(q8_values + q8_base1 + 16u);
    \\#pragma unroll
    \\        for (unsigned int c = 0u; c < cols; ++c) {
    \\            const unsigned int col = col_tile + c;
    \\            const unsigned char* bp = weight + ((size_t)col * row_blocks + block) * 18u;
    \\            acc[c] = antfly_q4_0_q8_dot16(bp, q8_d, iqs, q8_low0, q8_high0, q8_low1, q8_high1);
    \\        }
    \\    }
    \\
    \\#pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) {
    \\        const float sum = antfly_warp_reduce_sum_f32(acc[c]);
    \\        if (lane == 0u) warp_partial[c][warp] = sum;
    \\    }
    \\    __syncthreads();
    \\    if (tid != 0u) return;
    \\
    \\    float best_value = -3.402823466e+38f;
    \\    unsigned int best_index = 0xffffffffu;
    \\#pragma unroll
    \\    for (unsigned int c = 0u; c < cols; ++c) {
    \\        const unsigned int col = col_tile + c;
    \\        float value = 0.0f;
    \\#pragma unroll
    \\        for (unsigned int w = 0u; w < 3u; ++w) value += warp_partial[c][w];
    \\        bool suppressed = false;
    \\        for (unsigned int j = 0u; j < suppress_count; ++j) {
    \\            const int token_id = suppress_token_ids[j];
    \\            if (token_id >= 0 && (unsigned int)token_id == col) {
    \\                suppressed = true;
    \\                break;
    \\            }
    \\        }
    \\        if (!suppressed && (value > best_value || (value == best_value && col < best_index))) {
    \\            best_value = value;
    \\            best_index = col;
    \\        }
    \\    }
    \\    partial_values[global_tile] = best_value;
    \\    partial_indices[global_tile] = best_index;
    \\}
;

pub const CandidateKernel = union(enum) {
    argmax,
};
pub const Candidate = struct { kernel_id: []const u8, plan_id: []const u8, kernel: CandidateKernel };

/// The runtime-wired opt-in Q4_0 candidates, in bundle order. The quant
/// compiler's runtime-wired dev CUDA Q4_0 artifacts must name exactly these.
pub const candidates = [_]Candidate{
    .{ .kernel_id = argmax_rows_stage1_kernel_id, .plan_id = "cuda/q4_0/rows_1/argmax/mmv", .kernel = .argmax },
};

/// The standalone (one kernel) source of a candidate.
pub fn candidateSource(comptime entry: Candidate) []const u8 {
    return switch (entry.kernel) {
        .argmax => "extern \"C\" __global__ void " ++ entry.kernel_id ++ "(\n" ++ argmax_rows_stage1_tail,
    };
}

/// The runtime bundle region of the candidates.
pub const candidate_region = blk: {
    @setEvalBranchQuota(1_000_000);
    var out: []const u8 = "";
    for (candidates, 0..) |entry, index| {
        if (index != 0) out = out ++ "\n";
        out = out ++ "// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.\n// kernel_id=" ++
            entry.kernel_id ++ " plan_id=" ++ entry.plan_id ++ "\n";
        const source = candidateSource(entry);
        out = out ++ source ++ (if (source[source.len - 1] == '\n') "" else "\n");
    }
    break :blk out;
};

test "promoted Q4_0 projection region names each kernel once" {
    const std = @import("std");
    try std.testing.expectEqual(@as(usize, promoted.len), std.mem.count(u8, promoted_region, "extern \"C\" __global__ void"));
    try std.testing.expect(std.mem.indexOf(u8, promoted_region, "uint8_t") == null);
    try std.testing.expectEqual(@as(usize, candidates.len), std.mem.count(u8, candidate_region, "extern \"C\" __global__ void"));
}
