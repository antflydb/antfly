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

//! Token-major F32 self-attention through vendor products, for long rows.
//!
//! The generic dense attention kernel (`attention_f32_block`) gives each
//! query row and head its own block and reads every key and value of the
//! sequence from global memory for it, so its cost grows with the square of
//! the sequence and nothing is reused between rows: eight all-MiniLM-L6-v2
//! texts of 510 tokens took 287 ms on a GB10 against 18 ms in PyTorch. This
//! path computes, per sequence, the scaled scores of every head with one
//! strided-batched SGEMM over the interleaved [token, head, dim] operands,
//! the row softmax in place, and the value product with a second SGEMM that
//! writes the token-major output. A right-padded key mask (ones, then zeros)
//! shortens the key extent to the sequence's length; any other mask, an
//! additive bias, head-major operands and rows shorter than
//! `ANTFLY_CUDA_VENDOR_ATTENTION_MIN_ROWS` (default 128) keep the kernels.
//!
//! The products accumulate in another order than the kernel, so outputs are
//! not bit-identical to it: `ANTFLY_CUDA_VENDOR_ATTENTION=1` opts in.
//! Under a CUDA graph capture it declines with an error, so a plan frame
//! that reaches it reruns the segment unframed.

const std = @import("std");
const platform = @import("antfly_platform");
const buffer_mod = @import("buffer.zig");
const cuda_compute = @import("cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;

pub fn requested() bool {
    return platform.env.getenvBool("ANTFLY_CUDA_VENDOR_ATTENTION");
}

fn minRows() usize {
    return platform.env.getenvUsize("ANTFLY_CUDA_VENDOR_ATTENTION_MIN_ROWS") orelse 128;
}

/// The valid key count of each sequence into `lengths` when `mask` is
/// right-padded (ones, then zeros, at least one one); false for any other mask.
pub fn prefixLengths(mask: []const i64, batch: usize, seq_len: usize, lengths: []usize) bool {
    if (lengths.len < batch or mask.len < batch * seq_len) return false;
    for (0..batch) |b| {
        const row = mask[b * seq_len ..][0..seq_len];
        var valid: usize = 0;
        while (valid < seq_len and row[valid] != 0) valid += 1;
        if (valid == 0) return false;
        for (row[valid..]) |value| if (value != 0) return false;
        lengths[b] = valid;
    }
    return true;
}

/// Run the attention into `output` (token-major, `batch * seq_len` rows of
/// `num_heads * head_dim`). False when the shape or mask keeps the kernels.
pub fn run(
    self: *CudaCompute,
    output: buffer_mod.DeviceBuffer,
    q: buffer_mod.DeviceBuffer,
    k: buffer_mod.DeviceBuffer,
    v: buffer_mod.DeviceBuffer,
    mask: ?[]const i64,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
) !bool {
    if (batch == 0 or seq_len < @max(@as(usize, 1), minRows()) or seq_len > 8192 or num_heads == 0 or head_dim == 0) return false;
    const max_batch = 256;
    if (batch > max_batch) return false;
    var lengths_storage: [max_batch]usize = undefined;
    const lengths = lengths_storage[0..batch];
    if (mask) |values| {
        if (!prefixLengths(values, batch, seq_len, lengths)) return false;
    } else @memset(lengths, seq_len);
    if (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return error.CudaGraphCaptureUnsafeVendorAttention;

    const hidden = num_heads * head_dim;
    const sequence_elements = seq_len * hidden;
    const sequence_bytes = sequence_elements * @sizeOf(f32);
    var longest: usize = 0;
    for (lengths) |length| longest = @max(longest, length);
    const score_elements = seq_len * longest;
    var scores = try cuda_compute.allocOperationScratch(self, num_heads * score_elements * @sizeOf(f32));
    defer cuda_compute.releaseDeviceBuffer(self, &scores);
    const blas = try cuda_compute.trainingBlas(self);
    const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    for (lengths, 0..) |keys, b| {
        const offset = b * sequence_bytes;
        const qp: *anyopaque = @ptrFromInt(q.ptr + offset);
        const kp: *anyopaque = @ptrFromInt(k.ptr + offset);
        const vp: *anyopaque = @ptrFromInt(v.ptr + offset);
        const op: *anyopaque = @ptrFromInt(output.ptr + offset);
        const sp: *anyopaque = @ptrFromInt(scores.ptr);
        // scores[h] (seq_len x keys) = scale * Q[h] K[h]^T
        try blas.stridedScaled(self.ctx.stream, sp, qp, kp, num_heads, seq_len, head_dim, keys, hidden, hidden, keys, head_dim, head_dim, seq_len * keys, true, scale);
        const rows = num_heads * seq_len;
        const live: buffer_mod.DeviceBuffer = .{ .ptr = scores.ptr, .len = rows * keys * @sizeOf(f32), .borrowed = true };
        _ = try self.kernels.launchRowSoftmaxF32(&self.ctx, live, live, rows, keys);
        // out[h] (seq_len x head_dim) = P[h] V[h]
        try blas.stridedScaled(self.ctx.stream, op, sp, vp, num_heads, seq_len, keys, head_dim, keys, hidden, hidden, seq_len * keys, head_dim, head_dim, false, 1.0);
    }
    return true;
}

test "vendor attention takes right-padded masks only" {
    var lengths: [3]usize = undefined;
    try std.testing.expect(prefixLengths(&.{ 1, 1, 1, 1, 0, 0, 1, 0, 0 }, 3, 3, &lengths));
    try std.testing.expectEqualSlices(usize, &.{ 3, 1, 1 }, &lengths);
    try std.testing.expect(!prefixLengths(&.{ 1, 0, 1 }, 1, 3, &lengths));
    try std.testing.expect(!prefixLengths(&.{ 0, 0, 0 }, 1, 3, &lengths));
}
