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

//! Immutable operator settings shared by CUDA's hot allocation and GEMM paths.
const std = @import("std");
const env = @import("antfly_platform").env;

/// Explicit physical policy for the shared dense encoder/decoder family.
/// F32 and the original cross schedule remain the default. Reduced KV is
/// accepted only with the complete typed split-KV consumer before publication.
pub const Seq2seq = struct {
    pub const Precision = enum { f32, f16 };
    pub const CrossSchedule = enum { legacy, split_kv_128 };
    pub const ProjectionSchedule = enum { legacy, rowpair_epilogue };
    projection_schedule: ProjectionSchedule = .legacy,
    residual_sum: bool = false,
    im2col: bool = false,
    projections: Precision = .f32,
    cross_kv: Precision = .f32,
    cross_schedule: CrossSchedule = .legacy,
    encoder_attention: Precision = .f32,
    vendor_attention: bool = true,
    /// One-row F32-weight projections take the warp row-pair GEMV instead of
    /// the one-thread-per-output kernel (`ANTFLY_INFERENCE_CUDA_SEQ2SEQ_F32_ROWPAIR=0`
    /// restores it).
    f32_rowpair: bool = true,
    /// F16 encoder self-attention takes the one-pass tensor-core flash kernel
    /// (`ANTFLY_INFERENCE_CUDA_SEQ2SEQ_FLASH_ATTENTION=0` restores the
    /// shared-score tile kernel).
    flash_attention: bool = true,
    /// Released KV banks are kept for the next window of the same size
    /// (`ANTFLY_INFERENCE_CUDA_SEQ2SEQ_KV_REUSE=0` frees them at once).
    kv_reuse: bool = true,

    pub fn reduced() Seq2seq {
        return .{ .im2col = true, .residual_sum = true, .projection_schedule = .rowpair_epilogue, .projections = .f16, .encoder_attention = .f16, .cross_kv = .f16, .cross_schedule = .split_kv_128 };
    }
    pub fn enabled(self: Seq2seq) bool {
        return self.im2col or self.residual_sum or self.projections == .f16 or self.encoder_attention == .f16 or self.cross_schedule != .legacy;
    }
};

/// Static partition of the existing split attention kernels. Both eager and
/// assigned execution use this geometry; storage ownership stays with callers.
pub const SplitAttention = struct {
    chunk_size: usize,
    chunk_count: usize,

    pub fn select(capacity: usize, configured: usize, warp_f16: bool, windowed: bool) ?SplitAttention {
        if (capacity == 0 or configured == 0) return null;
        const minimum: usize = if (warp_f16) (if (windowed) 64 else 128) else configured;
        const chunk_size = @max(@max(configured, minimum), std.math.divCeil(usize, capacity, 128) catch return null);
        const chunk_count = std.math.divCeil(usize, capacity, chunk_size) catch return null;
        if (chunk_count <= 1 or chunk_count > 128) return null;
        return .{ .chunk_size = chunk_size, .chunk_count = chunk_count };
    }

    /// The kernels' flag for a chunk size that follows the live length.
    pub const live_flag: usize = 0x8000_0000;

    /// A split whose chunk size the kernels take from the live length, as
    /// `select` over that length would (`antfly_split_chunk_size`), with a
    /// grid of chunks for `capacity` (at least two; the ones past the live
    /// keys stay empty). Windowed layers keep `select`'s fixed size: their
    /// visible span stays within one window.
    pub fn live(capacity: usize, configured: usize, warp_f16: bool, windowed: bool) ?SplitAttention {
        if (capacity == 0 or configured == 0) return null;
        const minimum: usize = @max(configured, if (warp_f16) (if (windowed) @as(usize, 64) else 128) else configured);
        if (windowed) {
            const chunk_size = @max(minimum, std.math.divCeil(usize, capacity, 128) catch return null);
            const chunk_count = std.math.divCeil(usize, capacity, chunk_size) catch return null;
            return .{ .chunk_size = chunk_size, .chunk_count = std.math.clamp(chunk_count, 2, 128) };
        }
        const chunk_count = std.math.divCeil(usize, capacity, minimum) catch return null;
        return .{ .chunk_size = minimum | live_flag, .chunk_count = std.math.clamp(chunk_count, 2, 128) };
    }
};

test "a live split partitions like select over the live length" {
    // Past 16,384 keys select grows the chunk with the length; the live
    // split's grid covers the capacity at the minimum size, which bounds
    // every live partition's chunk count.
    const at_capacity = SplitAttention.live(40_000, 64, true, false).?;
    try std.testing.expectEqual(@as(usize, 128 | SplitAttention.live_flag), at_capacity.chunk_size);
    try std.testing.expectEqual(@as(usize, 128), at_capacity.chunk_count);
    for ([_]usize{ 300, 16_384, 16_385, 31_775, 40_000 }) |length| {
        const eager = SplitAttention.select(length, 64, true, false).?;
        const grown = @max(@as(usize, 128), (length + 127) / 128);
        try std.testing.expectEqual(eager.chunk_size, grown);
        try std.testing.expect(eager.chunk_count <= at_capacity.chunk_count);
    }
    // One chunk's worth of keys still gets two, the second empty.
    try std.testing.expectEqual(@as(usize, 2), SplitAttention.live(100, 64, true, false).?.chunk_count);
    try std.testing.expectEqual(@as(usize, 2), SplitAttention.live(100, 64, true, true).?.chunk_count);
    try std.testing.expectEqual(@as(usize, 64), SplitAttention.live(100, 64, true, true).?.chunk_size);
}

pub const Policy = struct {
    seq2seq: Seq2seq = .{},
    temp_cache_mb: ?usize = null,
    max_temp_buffers: ?usize = null,
    stable_temp_reuse: bool = false,
    /// A cached temporary may serve a request when it is at most twice the
    /// request or within this many bytes of it. Null accepts any larger one.
    temp_fit_slack_bytes: ?usize = null,
    trace: bool = false,
    trace_skip: usize = 0,
    trace_limit: usize = 4096,
    workspace_bytes: usize = 0,
    prefill_profile: bool = false,
    split_attention: ?bool = null,
    split_attention_chunk: ?usize = null,

    pub fn resolve() Policy {
        const seq2seq_f16 = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_F16", false);
        const workspace_mb = env.getenvUsize("ANTFLY_INFERENCE_CUDA_CUBLASLT_WORKSPACE_MB") orelse
            env.getenvUsize("ANTFLY_CUDA_CUBLASLT_WORKSPACE_MB") orelse 0;
        var seq2seq: Seq2seq = if (seq2seq_f16) .reduced() else .{};
        seq2seq.im2col = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_IM2COL", seq2seq.im2col);
        seq2seq.vendor_attention = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_CUDNN", seq2seq.vendor_attention);
        seq2seq.f32_rowpair = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_F32_ROWPAIR", seq2seq.f32_rowpair);
        seq2seq.flash_attention = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_FLASH_ATTENTION", seq2seq.flash_attention);
        seq2seq.kv_reuse = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_SEQ2SEQ_KV_REUSE", seq2seq.kv_reuse);
        return .{
            .seq2seq = seq2seq,
            .temp_cache_mb = env.getenvUsize("ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MB"),
            .max_temp_buffers = env.getenvUsize("ANTFLY_INFERENCE_CUDA_TEMP_CACHE_MAX_BUFFERS"),
            .stable_temp_reuse = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_TEMP_STABLE_REUSE", false),
            .temp_fit_slack_bytes = if (env.getenvUsize("ANTFLY_INFERENCE_CUDA_TEMP_FIT_SLACK_KB")) |kb| std.math.mul(usize, kb, 1024) catch null else null,
            .trace = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_TEMP_TRACE", false),
            .trace_skip = env.getenvUsize("ANTFLY_INFERENCE_CUDA_TEMP_TRACE_SKIP") orelse 0,
            .trace_limit = env.getenvUsize("ANTFLY_INFERENCE_CUDA_TEMP_TRACE_LIMIT") orelse 4096,
            .workspace_bytes = std.math.mul(usize, workspace_mb, 1024 * 1024) catch 0,
            .prefill_profile = env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_PROFILE_PREFILL_OPS", false),
            .split_attention = if (env.getenv("ANTFLY_INFERENCE_CUDA_TURBOQUANT_SPLIT_ATTENTION") != null)
                env.getenvBool("ANTFLY_INFERENCE_CUDA_TURBOQUANT_SPLIT_ATTENTION")
            else
                null,
            .split_attention_chunk = env.getenvUsize("ANTFLY_INFERENCE_CUDA_TURBOQUANT_SPLIT_ATTENTION_CHUNK"),
        };
    }

    // Full document contexts make serial per-key decode disproportionately
    // expensive. Keep the paged F16/F32 route on the GPU, with bounded split
    // scratch and the existing kernel's storage/shape eligibility checks.
    // Other model families retain their own independently qualified defaults.
    pub fn splitAttentionEnabled(self: Policy, lighton: bool, compute_major: i32) bool {
        return self.split_attention orelse (lighton and compute_major >= 8);
    }

    pub fn splitAttentionChunk(self: Policy, lighton: bool) usize {
        return self.split_attention_chunk orelse if (lighton) 32 else 128;
    }

    pub fn cacheBytes(self: Policy, training: bool) usize {
        const mb = self.temp_cache_mb orelse if (training) @as(usize, 2048) else 1024;
        return std.math.mul(usize, mb, 1024 * 1024) catch 0;
    }

    /// Whether a cached temporary of `cached` bytes may serve `requested`.
    /// A small request that takes a much larger buffer leaves the next large
    /// request to allocate, which costs time in proportion to its size.
    pub fn tempFits(self: Policy, cached: usize, requested: usize) bool {
        if (cached < requested) return false;
        const slack = self.temp_fit_slack_bytes orelse return true;
        return cached - requested <= @max(requested, slack);
    }

    pub fn bufferLimit(self: Policy, training: bool) usize {
        return self.max_temp_buffers orelse if (training) @as(usize, 4096) else 256;
    }
};

test "LightOnOCR3 split attention defaults preserve explicit disable and other model policies" {
    const defaults = Policy{};
    try std.testing.expect(defaults.splitAttentionEnabled(true, 8));
    try std.testing.expect(defaults.splitAttentionEnabled(true, 12));
    try std.testing.expect(!defaults.splitAttentionEnabled(true, 7));
    try std.testing.expect(!defaults.splitAttentionEnabled(false, 12));
    try std.testing.expectEqual(@as(usize, 32), defaults.splitAttentionChunk(true));
    try std.testing.expectEqual(@as(usize, 128), defaults.splitAttentionChunk(false));
    const disabled = Policy{ .split_attention = false, .split_attention_chunk = 0 };
    try std.testing.expect(!disabled.splitAttentionEnabled(true, 12));
    try std.testing.expectEqual(@as(usize, 0), disabled.splitAttentionChunk(true));
    const explicit = Policy{ .split_attention = true, .split_attention_chunk = 64 };
    try std.testing.expect(explicit.splitAttentionEnabled(false, 8));
    try std.testing.expectEqual(@as(usize, 64), explicit.splitAttentionChunk(true));
}

test "LightOnOCR3 CUDA resolved buffer policy retains zero limits overflow and training defaults" {
    const defaults = Policy{};
    try std.testing.expectEqual(@as(usize, 1024 * 1024 * 1024), defaults.cacheBytes(false));
    try std.testing.expectEqual(@as(usize, 2048 * 1024 * 1024), defaults.cacheBytes(true));
    try std.testing.expectEqual(@as(usize, 256), defaults.bufferLimit(false));
    try std.testing.expectEqual(@as(usize, 4096), defaults.bufferLimit(true));
    const zero = Policy{ .temp_cache_mb = 0, .max_temp_buffers = 0 };
    for ([_]bool{ false, true }) |training| {
        try std.testing.expectEqual(@as(usize, 0), zero.cacheBytes(training));
        try std.testing.expectEqual(@as(usize, 0), zero.bufferLimit(training));
        const bounded = Policy{ .temp_cache_mb = 7, .max_temp_buffers = 9 };
        try std.testing.expectEqual(@as(usize, 7 * 1024 * 1024), bounded.cacheBytes(training));
        try std.testing.expectEqual(@as(usize, 9), bounded.bufferLimit(training));
        try std.testing.expectEqual(@as(usize, 0), (Policy{ .temp_cache_mb = std.math.maxInt(usize) }).cacheBytes(training));
    }
}

test "CUDA dense seq2seq precision is explicit and leaves unrelated runtime policy unchanged" {
    const defaults = Policy{};
    try std.testing.expect(!defaults.seq2seq.enabled());
    const reduced = Seq2seq.reduced();
    try std.testing.expect(reduced.projections == .f16 and reduced.encoder_attention == .f16);
    try std.testing.expect(reduced.vendor_attention);
    const independent = Seq2seq{ .encoder_attention = .f16, .vendor_attention = false };
    try std.testing.expect(independent.projections == .f32 and independent.enabled());
    try std.testing.expectEqual(@as(usize, 0), defaults.workspace_bytes);
}

test "split attention partition preserves short context decline and bounded long context scratch" {
    try std.testing.expect(SplitAttention.select(128, 64, true, false) == null);
    try std.testing.expect(SplitAttention.select(64, 64, true, true) == null);
    try std.testing.expect(SplitAttention.select(512, 0, true, true) == null);
    const local = SplitAttention.select(129, 64, true, true).?;
    try std.testing.expectEqual(@as(usize, 64), local.chunk_size);
    try std.testing.expectEqual(@as(usize, 3), local.chunk_count);
    const global = SplitAttention.select(257, 64, true, false).?;
    try std.testing.expectEqual(@as(usize, 128), global.chunk_size);
    try std.testing.expectEqual(@as(usize, 3), global.chunk_count);
    const long = SplitAttention.select(std.math.maxInt(usize), 32, false, false).?;
    try std.testing.expectEqual(@as(usize, 128), long.chunk_count);
}

test "CUDA temporary fit bounds the waste a small request may take" {
    const any = Policy{};
    try std.testing.expect(any.tempFits(11 << 20, 4608));
    try std.testing.expect(!any.tempFits(4096, 4608));
    const bounded = Policy{ .temp_fit_slack_bytes = 1 << 20 };
    try std.testing.expect(bounded.tempFits(1 << 20, 4608));
    try std.testing.expect(!bounded.tempFits(11 << 20, 4608));
    try std.testing.expect(bounded.tempFits(40 << 20, 20 << 20));
    try std.testing.expect(!bounded.tempFits(42 << 20, 11 << 20));
}
