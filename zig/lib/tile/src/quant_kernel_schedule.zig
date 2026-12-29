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

//! Launch and loop schedules of the generated quant kernels and their
//! admission policies (formerly in graph/quant_kernel_compiler.zig and
//! graph/quant_kernel_cuda_renderer.zig): the Metal small-batch route
//! schedules and the CUDA flash prefill query-length policies. The runtime
//! JIT, the renderers and the planners read the same tables.
const std = @import("std");
const quant_matmul = @import("quant_dispatch.zig");
const Epilogue = @import("quant_kernel_op.zig").Epilogue;

pub const FlashPrefillQueryLengthPolicy = enum {
    /// Qualified production buckets: q512 at prefixes 0/512/1024/1536 and the
    /// final q3 tail at prefix 2048. q1 always remains on the decode route.
    gemma4_q512_or_q3_v1,
    /// Two-KV-head paged F16 chunks through 128K; q1 stays on decode.
    paged_f16_q2_to_8192_128k_v2,
    /// Sixteen-query-head paged F16 chunks through 256K on SM12.
    paged_f16_q2_to_2048_256k,

    pub fn maxQueryRows(self: FlashPrefillQueryLengthPolicy) usize {
        return switch (self) {
            .paged_f16_q2_to_2048_256k => 2048,
            .paged_f16_q2_to_8192_128k_v2 => 8192,
            .gemma4_q512_or_q3_v1 => 512,
        };
    }

    pub fn maxContextTokens(self: FlashPrefillQueryLengthPolicy) usize {
        return switch (self) {
            .paged_f16_q2_to_2048_256k => 262144,
            .paged_f16_q2_to_8192_128k_v2 => 131072,
            .gemma4_q512_or_q3_v1 => 4096,
        };
    }

    pub fn accepts(self: FlashPrefillQueryLengthPolicy, q_len: usize, query_position_offset: usize) bool {
        return switch (self) {
            .paged_f16_q2_to_2048_256k, .paged_f16_q2_to_8192_128k_v2 => q_len >= 2 and q_len <= self.maxQueryRows() and
                query_position_offset <= self.maxContextTokens() - q_len,
            .gemma4_q512_or_q3_v1 => (q_len == 512 and
                (query_position_offset == 0 or query_position_offset == 512 or
                    query_position_offset == 1024 or query_position_offset == 1536)) or
                (q_len == 3 and query_position_offset == 2048),
        };
    }
};

/// How a small-batch quant kernel reduces the per-thread partial sums into the
/// final per-column result (lib/tile quant_metal_small_batch).
pub const ReductionKind = @import("quant_metal_small_batch.zig").Reduction;

/// The launch/loop schedule of one generated Metal small-batch quant kernel.
/// This is the single source of truth for the dispatch grid (threads/cols),
/// replacing the launch-shape switch in metal_kernels.m and the ad-hoc
/// `metalGeneratedThreadsPerThreadgroup`/`Cols` helpers.
pub const KernelSchedule = struct {
    threads_per_threadgroup: u16,
    cols_per_threadgroup: u8,
    reduction: ReductionKind,
    rows_per_threadgroup: u8 = 1,

    /// Attention-only schedule knobs (`op_kind == .attention`). Defaulted so
    /// every matmul/microkernel `KernelSchedule` literal (which omits them) stays
    /// byte-identical and the matmul renderer/validate/fingerprint paths ignore
    /// them entirely. Read only by the flash-prefill attention body:
    ///  - `key_chunk`: KV tokens staged + scored per flash chunk (32 or 64). The
    ///    shmem layout and the Q·K^T/score/P·V tile counts derive from this.
    ///  - `skip_rescale`: guard the online-softmax O-accumulator rescale behind a
    ///    "did any row's running max change this chunk" flag (an identity multiply
    ///    otherwise). ALU-only; layout-neutral.
    key_chunk: u16 = 32,
    skip_rescale: bool = false,
    attention_serial_threads_per_threadgroup: u16 = 0,
    attention_stage2_threads_per_threadgroup: u16 = 0,
    attention_tiled64_threads_per_threadgroup: u16 = 0,
    attention_kv_splits: u8 = 1,
    attention_query_heads_per_kv_head: u8 = 1,
    attention_split_kv_min_tokens: u16 = 0,
    attention_max_kv_tokens: u16 = 0,
    attention_tiled64_max_kv_tokens: u16 = 0,
    attention_query_tile: u16 = 0,
    attention_key_tile: u16 = 0,
    attention_page_size_tokens: u16 = 0,
    attention_dynamic_shared_memory_bytes: u32 = 0,
    attention_required_compute_major: u8 = 0,
    attention_required_compute_minor: u8 = 0,
    attention_query_length_policy: ?FlashPrefillQueryLengthPolicy = null,
    attention_storage: AttentionStorage = .f32,
    attention_key_storage: AttentionStorage = .f32,
    attention_value_storage: AttentionStorage = .f32,

    /// A block's lanes are processed strided across threads when the block has
    /// more values than the threadgroup has threads.
    pub fn strided(self: KernelSchedule, block_values: usize) bool {
        return block_values > self.threads_per_threadgroup;
    }

    pub fn validate(self: KernelSchedule, block_values: usize) !void {
        if (self.threads_per_threadgroup % 32 != 0 or self.threads_per_threadgroup == 0 or self.threads_per_threadgroup > 1024) {
            return error.InvalidThreadCount;
        }
        switch (self.reduction) {
            .simd_sum => {
                if (self.rows_per_threadgroup != 1) return error.InvalidRowCount;
                if (self.cols_per_threadgroup != 1 and self.cols_per_threadgroup != 2) return error.InvalidColCount;
                if (self.threads_per_threadgroup != 32) return error.SimdSumNeeds32Threads;
            },
            .threadgroup_tree => {
                if (self.rows_per_threadgroup != 1) return error.InvalidRowCount;
                if (self.cols_per_threadgroup != 1 and self.cols_per_threadgroup != 2) return error.InvalidColCount;
                if (self.threads_per_threadgroup < 64) return error.MultiSimdgroupNeeds64Threads;
                if (!std.math.isPowerOfTwo(self.threads_per_threadgroup)) return error.TreeReductionNeedsPowerOfTwoThreads;
            },
            .hybrid_simd => {
                if (self.rows_per_threadgroup != 1) return error.InvalidRowCount;
                if (self.cols_per_threadgroup != 1 and self.cols_per_threadgroup != 2) return error.InvalidColCount;
                if (self.threads_per_threadgroup < 64) return error.MultiSimdgroupNeeds64Threads;
            },
            .simdgroup_tiled => {
                if (block_values != 32 and block_values != 256) return error.TiledReductionRequiresQuantBlock;
                if (self.rows_per_threadgroup != 2 and
                    (block_values != 256 or (self.rows_per_threadgroup != 4 and self.rows_per_threadgroup != 8)))
                {
                    return error.TiledReductionRequiresSupportedRows;
                }
                if (self.threads_per_threadgroup > 256) return error.TiledReductionTooManyThreads;
                const simdgroups: u8 = @intCast(self.threads_per_threadgroup / 32);
                if (self.cols_per_threadgroup % simdgroups != 0) return error.InvalidColCount;
                const cols_per_simdgroup = self.cols_per_threadgroup / simdgroups;
                if (cols_per_simdgroup != 2 and cols_per_simdgroup != 4 and cols_per_simdgroup != 8) {
                    return error.InvalidColCount;
                }
            },
            .simdgroup_matrix => {
                if (block_values != 256) return error.MatrixReductionRequiresKBlock;
                const tile_40 = self.threads_per_threadgroup == 160 and self.rows_per_threadgroup == 40;
                const tile_64 = self.threads_per_threadgroup == 256 and self.rows_per_threadgroup == 64;
                if (self.cols_per_threadgroup != 64 or (!tile_40 and !tile_64)) {
                    return error.InvalidMatrixTile;
                }
            },
        }
        if (block_values == 0 or (block_values & (block_values - 1)) != 0) {
            return error.BlockValuesNotPowerOfTwo;
        }
    }
};

pub const AttentionStorage = enum {
    f32,
    f16,
    bf16,
    paged_f16,
    paged_f16_or_polar4,
    paged_f16_or_f32,
};

test "quant kernel compiler rejects unsafe Metal reduction thread counts" {
    const non_power_of_two_tree = KernelSchedule{ .threads_per_threadgroup = 96, .cols_per_threadgroup = 1, .reduction = .threadgroup_tree };
    try std.testing.expectError(error.TreeReductionNeedsPowerOfTwoThreads, non_power_of_two_tree.validate(256));

    const oversized_hybrid = KernelSchedule{ .threads_per_threadgroup = 1056, .cols_per_threadgroup = 1, .reduction = .hybrid_simd };
    try std.testing.expectError(error.InvalidThreadCount, oversized_hybrid.validate(256));
}

/// One (format, row_bucket, epilogue) -> schedule mapping. The
/// `metal_production_schedules` table below enumerates every currently
/// generated Metal small-batch route.
pub const MetalRouteSchedule = struct {
    format: quant_matmul.Format,
    row_bucket: quant_matmul.RowBucket,
    epilogue: Epilogue,
    schedule: KernelSchedule,
};

/// The dispatch schedule of every generated Metal small-batch quant route.
/// Threads/cols here MUST match the dispatch grid used at runtime; this table
/// generates both the runtime launch-shape lookup (metal_kernels.m) and the
/// benchmark CheckCase shapes. Reduction records the body's reduction strategy
/// (consumed by the renderer; the launch table needs only threads/cols).
///
/// Transcribed from the v1 kernel bodies + the launch-shape switch. Note:
/// `metalGeneratedColsPerThreadgroup` historically reported cols=1 for
/// q8_0/bias_gelu while the kernel and dispatch use cols=2 — this table carries
/// the correct cols=2, fixing that latent under-count.
pub const metal_production_schedules = blk: {
    const routes = @import("quant_metal_small_batch.zig").production_routes;
    var result: [routes.len]MetalRouteSchedule = undefined;
    for (routes, 0..) |route, index| result[index] = .{
        .format = route.format,
        .row_bucket = .rows_2_8,
        .epilogue = switch (route.epilogue) {
            .none => .none,
            .bias => .bias,
            .bias_gelu => .bias_gelu,
            .relu => .relu,
        },
        .schedule = .{
            .threads_per_threadgroup = route.schedule.threads_per_threadgroup,
            .cols_per_threadgroup = route.schedule.cols_per_threadgroup,
            .reduction = route.schedule.reduction,
            .rows_per_threadgroup = route.schedule.rows_per_threadgroup,
        },
    };
    break :blk result;
};

/// Look up a route's schedule in `metal_production_schedules`. Returns null for
/// routes without a generated Metal small-batch kernel.
pub fn metalRouteScheduleFor(
    format: quant_matmul.Format,
    row_bucket: quant_matmul.RowBucket,
    epilogue: Epilogue,
) ?KernelSchedule {
    for (metal_production_schedules) |entry| {
        if (entry.format == format and entry.row_bucket == row_bucket and entry.epilogue == epilogue) {
            return entry.schedule;
        }
    }
    return null;
}

/// Schedules of the generated Metal paged flash prefill kernels of the
/// runtime quant region, at head widths 256 and 512.
pub const metal_prefill_flash_schedule = KernelSchedule{ .threads_per_threadgroup = 128, .cols_per_threadgroup = 1, .reduction = .threadgroup_tree, .key_chunk = 32, .skip_rescale = false };
pub const metal_prefill_flash_hd512_schedule = KernelSchedule{ .threads_per_threadgroup = 256, .cols_per_threadgroup = 1, .reduction = .threadgroup_tree, .key_chunk = 64, .skip_rescale = false };
