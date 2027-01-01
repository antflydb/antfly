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

//! Conformance data for the WebGPU quant shaders (lib/tile/src/quant_wgsl.zig):
//! packed blocks and their decode by the independent GGUF reference.

const std = @import("std");
const quant_recipe = @import("quant_recipe.zig");

pub const formats = quant_recipe.formats;

/// Conformance data for `web/test-webgpu-quant-conformance.mjs`, not checked
/// in: for each format, `n x k` weights as packed blocks and their decode by
/// the independent GGUF reference. Little-endian: "AFQW0001", u32 formats;
/// per format a u8 name length and name, u32 n, k and packed byte count, the
/// blocks padded to 4 bytes, then n*k f32 weights.
pub fn renderFixtures(allocator: std.mem.Allocator) ![]u8 {
    const blocks_mod = @import("testing/quant_blocks.zig");
    const reference = @import("../gguf/testing/quant_reference.zig");
    const n = 5;
    const k = 512;
    var out: std.Io.Writer.Allocating = .init(allocator);
    errdefer out.deinit();
    const w = &out.writer;
    try w.writeAll("AFQW0001");
    try w.writeInt(u32, formats.len, .little);
    inline for (formats) |format| {
        const recipe = comptime quant_recipe.forFormat(format);
        const per_row = k / recipe.blockValues();
        const packed_bytes = n * per_row * recipe.blockBytes();
        try w.writeInt(u8, @tagName(format).len, .little);
        try w.writeAll(@tagName(format));
        try w.writeInt(u32, n, .little);
        try w.writeInt(u32, k, .little);
        try w.writeInt(u32, @intCast(packed_bytes), .little);
        const raw = try allocator.alloc(u8, std.mem.alignForward(usize, packed_bytes, 4));
        defer allocator.free(raw);
        @memset(raw, 0);
        const weights = try allocator.alloc(f32, n * k);
        defer allocator.free(weights);
        for (0..n * per_row) |index| {
            const block = raw[index * recipe.blockBytes() ..][0..recipe.blockBytes()];
            blocks_mod.fill(format, index, block);
            try reference.decode(format, block, weights[index * recipe.blockValues() ..][0..recipe.blockValues()]);
        }
        try w.writeAll(raw);
        for (weights) |value| try w.writeInt(u32, @bitCast(value), .little);
    }
    return out.toOwnedSlice();
}

test "WGSL conformance fixtures carry every recipe format" {
    const fixtures = try renderFixtures(std.testing.allocator);
    defer std.testing.allocator.free(fixtures);
    try std.testing.expectEqualStrings("AFQW0001", fixtures[0..8]);
}
