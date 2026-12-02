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

const std = @import("std");
const native = @import("../backends/native.zig");

/// Both temporal planes consume the same F32 still-image patches. Each plane
/// stores output channels as contiguous rows of input_dim coefficients.
pub const Weights = struct {
    first: []const f32,
    second: []const f32,
    bias: []const u16,
    input_dim: usize,
    output_dim: usize,
};

/// The caller owns two disjoint result buffers and publishes output only on
/// success. Keep both SGEMMs and the original bias/add rounding boundaries.
pub fn project(weights: Weights, input: []const f32, rows: usize, output: []f32, second_product: []f32, control: anytype) !void {
    @setFloatMode(.strict);
    const k = weights.input_dim;
    const n = weights.output_dim;
    if (rows == 0 or k == 0 or n == 0 or @max(rows, k, n) > std.math.maxInt(c_int)) return error.InvalidTensorShape;
    const coefficients = try std.math.mul(usize, k, n);
    if (weights.first.len != coefficients or weights.second.len != coefficients or weights.bias.len != n or
        input.len != try std.math.mul(usize, rows, k) or output.len != try std.math.mul(usize, rows, n) or
        second_product.len != output.len) return error.InvalidTensorShape;
    try control.check();
    native.sgemmTransBSync(rows, n, k, 1.0, input, weights.first, 0.0, output);
    try control.check();
    native.sgemmTransBSync(rows, n, k, 1.0, input, weights.second, 0.0, second_product);
    try control.check();
    for (0..rows) |r| {
        const start = r * n;
        for (output[start..][0..n], weights.bias, second_product[start..][0..n]) |*value, bias, other| {
            const widened: f32 = @bitCast(@as(u32, bias) << 16);
            value.* = (value.* + widened) + other;
        }
    }
}

test "temporal patch projection keeps the two products and first-plane bias rounding" {
    const weights = Weights{
        .first = &.{ 16777216, 0, 1, -2 },
        .second = &.{ 1, 0, 2, 3 },
        .bias = &.{ 0xcb80, 0x4080 }, // BF16 -16777216 and 4.
        .input_dim = 2,
        .output_dim = 2,
    };
    var out: [4]f32 = undefined;
    var scratch: [4]f32 = undefined;
    const Control = struct {
        remaining: usize,
        pub fn check(self: *@This()) !void {
            if (self.remaining == 0) return error.Cancelled;
            self.remaining -= 1;
        }
    };
    var ok = Control{ .remaining = 3 };
    const inputs = [_]f32{ 1, 1, 1, -1 };
    try project(weights, &inputs, 2, &out, &scratch, &ok);
    try std.testing.expectEqualSlices(f32, &.{ 1, 8, 1, 6 }, &out);
    @memset(&scratch, -99);
    var cancelled = Control{ .remaining = 1 };
    try std.testing.expectError(error.Cancelled, project(weights, &inputs, 2, &out, &scratch, &cancelled));
    try std.testing.expectEqualSlices(f32, &.{ -99, -99, -99, -99 }, &scratch);
    try std.testing.expectError(error.InvalidTensorShape, project(weights, &inputs, 2, &out, scratch[0..3], &cancelled));
}
