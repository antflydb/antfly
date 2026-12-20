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

/// Negate the rejection predicate so equality and unordered comparisons
/// retain the same candidates as scalar refinement.
pub inline fn eligible(distances: @Vector(8, f32), bounds: @Vector(8, f32), margin: f32, cutoff: f32) u8 {
    const V = @Vector(8, f32);
    const rejected: u8 = @bitCast(distances - @as(V, @splat(margin)) * bounds > @as(V, @splat(cutoff)));
    return ~rejected;
}

test "refinement mask matches scalar rejection at boundaries and in every lane" {
    const nan = std.math.nan(f32);
    const inf = std.math.inf(f32);
    const values = [_]f32{ -inf, -1, -0.0, 0, 1, 1.0000001, inf, nan };
    for (0..256) |pattern| {
        var d: [8]f32 = undefined;
        for (&d, 0..) |*x, lane| x.* = if (pattern & (@as(usize, 1) << @intCast(lane)) != 0) 1 else 2;
        try std.testing.expectEqual(@as(u8, @intCast(pattern)), eligible(d, @splat(0), 2, 1));
    }
    for (values) |margin| for (values) |cutoff| {
        for (0..8) |offset| {
            var b: [8]f32 = undefined;
            var expected: u8 = 0;
            for (&b, 0..) |*x, i| {
                x.* = values[(i + offset) % 8];
                if (!(values[i] - margin * x.* > cutoff)) expected |= @as(u8, 1) << @intCast(i);
            }
            try std.testing.expectEqual(expected, eligible(values, b, margin, cutoff));
        }
    };
}
