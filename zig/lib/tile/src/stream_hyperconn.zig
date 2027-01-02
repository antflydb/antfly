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

//! Multi-stream hyper-connection read and write: one CUDA F32 schedule for
//! any architecture that splits its residual into `streams` equal-width
//! `hidden`-wide sub-rows, each gated by its own scalar. A caller still
//! issues its own two linear projections between the read's three fused
//! stages; only the elementwise/reduction work around them fuses here.
//!
//! Read, stage (a): `antfly_stream_rms_norm_weighted_f32` repeats the
//! existing single-row RMS reduction (`antfly_row_rms_tree_inverse`, the
//! 256-thread shared tree every other `antfly_rms_norm_*_f32` kernel uses)
//! once per `(row, stream)` pair over `hidden` columns, then multiplies by
//! the matching `hidden`-wide slice of the full-width stream weight: the
//! same two multiplies (`input * scale`, then `* weight`) an unfused
//! reshape/rmsNorm/reshape/multiply chain performs, in the same order.
//!
//! Read, stage (b): `antfly_stream_gate_silu_f32` scales the down
//! projection's raw output by `scale`, SiLUs
//! (`antfly_decoder_activation_precise_f32`, activation 2u) its first
//! `gate_width` columns into the up projection's input, and copies any
//! remaining columns, unactivated, into a separate per-row inject output
//! (`inject_width` 0 skips that output entirely).
//!
//! Read, stage (c): `antfly_stream_gated_reduce_f32` sigmoids the up
//! projection's output, multiplies it elementwise by the normalized
//! streams from stage (a), sums the `streams` resulting `hidden`-wide rows
//! left to right, and scales the sum by `1 / streams`.
//!
//! Write: `antfly_stream_residual_gate_f32` computes, for every residual
//! column `i` of row `r` (`stream = i / hidden`, `col = i % hidden`),
//! `res[r,i] + update[r,col] * (2 * sigmoid(inject[r,stream]))` -- the
//! broadcast/expand, multiply and add an unfused one-hot linear expansion
//! plus two concats performs, without materializing any of them.
//!
//! The multiply-then-add steps use `__fmul_rn`/`__fadd_rn`: the unfused
//! chain rounds the product in one kernel and adds in another, and a
//! contracted multiply-add here would change the low bits.
//!
//! Every formula matches an unfused unweighted composition term for term
//! and operand for operand; see `qwen4_ops.zig`'s `mix`/`addStreams`
//! fallbacks, which this family's CUDA backend bypasses when available.

const std = @import("std");

pub const cuda_source =
    \\// native-program:entry antfly_stream_rms_norm_weighted_f32
    \\extern "C" __global__ void antfly_stream_rms_norm_weighted_f32(
    \\    float* dst, const float* input, const float* weight,
    \\    unsigned int streams, unsigned int hidden, float eps
    \\) {
    \\    const unsigned int block = blockIdx.x;
    \\    const unsigned int stream = block % streams;
    \\    const size_t base = (size_t)block * hidden;
    \\    const size_t weight_base = (size_t)stream * hidden;
    \\    __shared__ float partial[256];
    \\    const float scale = antfly_row_rms_tree_inverse(hidden, eps, partial,
    \\        [&](unsigned i) { return input[base + i]; });
    \\    for (unsigned int i = threadIdx.x; i < hidden; i += blockDim.x) {
    \\        const size_t idx = base + i;
    \\        dst[idx] = (input[idx] * scale) * weight[weight_base + i];
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_stream_gate_silu_f32
    \\extern "C" __global__ void antfly_stream_gate_silu_f32(
    \\    float* gate_input, float* inject, const float* raw_low,
    \\    unsigned int rows, unsigned int low_width, unsigned int gate_width,
    \\    unsigned int inject_width, float scale
    \\) {
    \\    const size_t i = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    \\    const size_t total = (size_t)rows * low_width;
    \\    if (i >= total) return;
    \\    const unsigned int row = (unsigned int)(i / low_width);
    \\    const unsigned int col = (unsigned int)(i - (size_t)row * low_width);
    \\    const float value = raw_low[i] * scale;
    \\    if (col < gate_width) {
    \\        gate_input[(size_t)row * gate_width + col] = antfly_decoder_activation_precise_f32(value, 2u);
    \\        return;
    \\    }
    \\    const unsigned int inject_col = col - gate_width;
    \\    if (inject_col < inject_width) inject[(size_t)row * inject_width + inject_col] = value;
    \\}
    \\
    \\// native-program:entry antfly_stream_gated_reduce_f32
    \\extern "C" __global__ void antfly_stream_gated_reduce_f32(
    \\    float* mixed, const float* normed, const float* gate,
    \\    unsigned int rows, unsigned int streams, unsigned int hidden
    \\) {
    \\    const size_t idx = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    \\    const size_t total = (size_t)rows * hidden;
    \\    if (idx >= total) return;
    \\    const unsigned int row = (unsigned int)(idx / hidden);
    \\    const unsigned int col = (unsigned int)(idx - (size_t)row * hidden);
    \\    const size_t row_base = (size_t)row * streams * hidden;
    \\    float sum = 0.0f;
    \\    for (unsigned int s = 0; s < streams; ++s) {
    \\        const size_t off = row_base + (size_t)s * hidden + col;
    \\        const float gated_sigmoid = 1.0f / (1.0f + expf(-gate[off]));
    \\        sum = __fadd_rn(sum, __fmul_rn(normed[off], gated_sigmoid));
    \\    }
    \\    mixed[idx] = sum * (1.0f / (float)streams);
    \\}
    \\
    \\// native-program:entry antfly_stream_residual_gate_f32
    \\extern "C" __global__ void antfly_stream_residual_gate_f32(
    \\    float* out, const float* res, const float* update, const float* inject,
    \\    unsigned int rows, unsigned int streams, unsigned int hidden
    \\) {
    \\    const size_t idx = (size_t)blockIdx.x * blockDim.x + threadIdx.x;
    \\    const unsigned int stream_width = streams * hidden;
    \\    const size_t total = (size_t)rows * stream_width;
    \\    if (idx >= total) return;
    \\    const unsigned int row = (unsigned int)(idx / stream_width);
    \\    const unsigned int rem = (unsigned int)(idx - (size_t)row * stream_width);
    \\    const unsigned int stream = rem / hidden;
    \\    const unsigned int col = rem - stream * hidden;
    \\    const float gate_sigmoid = 1.0f / (1.0f + expf(-inject[(size_t)row * streams + stream]));
    \\    const float doubled = gate_sigmoid * 2.0f;
    \\    out[idx] = __fadd_rn(res[idx], __fmul_rn(update[(size_t)row * hidden + col], doubled));
    \\}
    \\
;

test "stream hyperconn exposes its four entry points" {
    inline for (.{
        "antfly_stream_rms_norm_weighted_f32",
        "antfly_stream_gate_silu_f32",
        "antfly_stream_gated_reduce_f32",
        "antfly_stream_residual_gate_f32",
    }) |name| try std.testing.expect(std.mem.indexOf(u8, cuda_source, name) != null);
}
