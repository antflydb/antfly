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

//! Dense checkpoint expansion for BF16 resident LoRA GGUF exports.
//! Follow the CUDA merge's FP32 rank order, rounding only on GGUF decode.
const std = @import("std");
const codec = @import("qat_codec.zig");

pub fn merge(format: codec.Format, out: []u16, base: []const u8, cols: usize, rank: usize, scale: f32, a: []align(1) const f32, b: []align(1) const f32) !void {
    const width = format.width();
    if (cols == 0 or cols % width != 0 or rank == 0 or out.len % cols != 0 or base.len != out.len * 2 or
        a.len != try std.math.mul(usize, cols, rank) or b.len % rank != 0 or b.len / rank > out.len / cols or
        !std.math.isFinite(scale) or scale <= 0) return error.InvalidQatShape;
    for (0..out.len / width) |block| {
        const start = block * width;
        const row = start / cols;
        const col = start % cols;
        var scratch: [codec.Format.q4_k.width()]f32 = undefined;
        const values = scratch[0..width];
        for (values, 0..) |*v, i| v.* = @bitCast(@as(u32, std.mem.readInt(u16, base[(start + i) * 2 ..][0..2], .little)) << 16);
        // The unused vocabulary tail has no corresponding B factors.
        if (row < b.len / rank) {
            for (0..rank) |r| {
                const br = b[row * rank + r];
                for (values, a[r * cols + col ..][0..width]) |*v, x| v.* += x * br * scale;
            }
        }
        try format.simulate(values, .bf16, null);
        for (out[start..][0..width], values) |*word, v| word.* = @truncate(@as(u32, @bitCast(v)) >> 16);
    }
}
