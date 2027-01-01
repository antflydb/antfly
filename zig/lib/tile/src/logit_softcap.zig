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

//! Final-logit softcap, `cap * tanh(x / cap)`, over logits a BF16 runtime
//! publishes: each logit is rounded to a BF16 value before the cap, as the
//! vocabulary projection of vLLM and Transformers stores BF16. One pass
//! replaces the scale, tanh and scale of the F32 form.

const std = @import("std");

pub fn renderCuda(comptime name: []const u8) []const u8 {
    return std.fmt.comptimePrint(
        \\#include <cuda_bf16.h>
        \\extern "C" __global__ void {s}(float *dst, const float *src, unsigned long long count, float cap) {{
        \\    const unsigned long long i = (unsigned long long)blockIdx.x * blockDim.x + threadIdx.x;
        \\    if (i >= count) return;
        \\    const float x = __bfloat162float(__float2bfloat16_rn(src[i]));
        \\    dst[i] = cap * tanhf(x / cap);
        \\}}
        \\
    , .{name});
}

/// Host reference.
pub fn reference(src: []const f32, dst: []f32, cap: f32) void {
    for (src, dst) |x, *y| {
        const bits: u32 = @bitCast(x);
        const rounded: f32 = @bitCast((bits + 0x7fff + ((bits >> 16) & 1)) & 0xffff0000);
        y.* = cap * std.math.tanh(rounded / cap);
    }
}

test "the BF16-input softcap renders its entry and caps rounded logits" {
    const source = comptime renderCuda("antfly_softcap_bf16_logits_f32");
    try std.testing.expect(std.mem.indexOf(u8, source, "void antfly_softcap_bf16_logits_f32(float *dst") != null);
    var out: [3]f32 = undefined;
    reference(&.{ 0.0, 100.0, 1.00390625 }, &out, 30.0);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), out[0], 1e-6);
    try std.testing.expect(out[1] < 30.0 and out[1] > 29.0);
    try std.testing.expectApproxEqAbs(@as(f32, 30.0 * std.math.tanh(@as(f32, 1.0) / 30.0)), out[2], 1e-6);
}
