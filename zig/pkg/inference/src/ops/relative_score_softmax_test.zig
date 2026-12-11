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
const ops = @import("ops.zig");

pub fn check(cb: *const ops.ComputeBackend) !void {
    const allocator = std.testing.allocator;
    const heads = 2;
    const queries = 3;
    const factor: f32 = 0.125;
    for ([_]usize{ 1, 31, 32, 33, 129 }) |keys| {
        const relative_width = queries + keys - 1;
        const scores = try allocator.alloc(f32, heads * queries * keys);
        defer allocator.free(scores);
        const position = try allocator.alloc(f32, heads * queries * relative_width);
        defer allocator.free(position);
        for (scores, 0..) |*score, i| score.* = @floatFromInt(@as(i32, @intCast((i * 19 + 11) % 71)) - 35);
        for (position, 0..) |*score, i| score.* = @floatFromInt(@as(i32, @intCast((i * 37 + 7) % 127)) - 63);
        const content = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(scores, &.{ heads, queries, @intCast(keys) }));
        defer cb.free(content);
        const relative = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(position, &.{ heads, queries, @intCast(relative_width) }));
        defer cb.free(relative);
        const result = (try cb.relativeScoreSoftmax(content, relative, queries, keys, heads, factor, true)) orelse return error.RelativeScoreKernelUnavailable;
        defer result.deinit(cb);
        const values = try cb.toFloat32(result.probabilities, allocator);
        defer allocator.free(values);
        const masses = try cb.toFloat32(result.log_mass orelse return error.RelativeScoreMassMissing, allocator);
        defer allocator.free(masses);
        try std.testing.expectEqual(scores.len, values.len);
        try std.testing.expectEqual(heads * queries, masses.len);
        const oracle = try allocator.alloc(f64, keys);
        defer allocator.free(oracle);
        for (masses, 0..) |mass, row| {
            const start = row * keys;
            const diagonal = row * relative_width + queries - 1 - row % queries;
            var max: f64 = -std.math.inf(f64);
            for (oracle, 0..) |*score, col| {
                score.* = @as(f64, scores[start + col]) * factor + @as(f64, position[diagonal + col]) * factor;
                max = @max(max, score.*);
            }
            var sum: f64 = 0;
            for (oracle) |*score| {
                score.* = @exp(score.* - max);
                sum += score.*;
            }
            try std.testing.expectApproxEqAbs(max + @log(sum), @as(f64, mass), 2e-5);
            for (values[start..][0..keys], oracle) |actual, expected| {
                try std.testing.expectApproxEqAbs(expected / sum, @as(f64, actual), 2e-6);
            }
        }
    }
    try checkMerge(cb);
}

fn checkMerge(cb: *const ops.ComputeBackend) !void {
    const a = std.testing.allocator;
    const heads = 2;
    const queries = 3;
    const width = 65;
    const previous_mass = [_]f32{ 1000, -1000, -4, 7, 1000, 0 };
    const next_mass = [_]f32{ -1000, 1000, -2, 7, 998, -12 };
    var prev_values: [heads * queries * width]f32 = undefined;
    var next_values: [heads * queries * width]f32 = undefined;
    for (&prev_values, &next_values, 0..) |*prev, *next, i| {
        prev.* = @as(f32, @floatFromInt(i % 17)) * 0.25;
        next.* = @as(f32, @floatFromInt(i % 13)) * -0.25;
    }
    const prev = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&prev_values, &.{ heads, queries, width }));
    defer cb.free(prev);
    const next = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&next_values, &.{ heads, queries, width }));
    defer cb.free(next);
    const prev_mass = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&previous_mass, &.{ heads, queries }));
    defer cb.free(prev_mass);
    const curr_mass = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&next_mass, &.{ heads, queries }));
    defer cb.free(curr_mass);
    const merged = (try cb.mergeRelativeAttention(.{ .context = prev, .log_mass = prev_mass }, .{ .context = next, .log_mass = curr_mass }, heads, queries, width)) orelse return error.RelativeMergeKernelUnavailable;
    defer cb.free(merged.context);
    defer cb.free(merged.log_mass);
    const values = try cb.toFloat32(merged.context, a);
    defer a.free(values);
    const masses = try cb.toFloat32(merged.log_mass, a);
    defer a.free(masses);
    for (previous_mass, next_mass, masses, 0..) |p, n, m, row| {
        const maximum = @as(f64, @max(p, n));
        const x = @exp(@as(f64, p) - maximum);
        const y = @exp(@as(f64, n) - maximum);
        try std.testing.expectApproxEqAbs(maximum + @log(x + y), @as(f64, m), 6e-5);
        for (row * width..(row + 1) * width) |i| {
            const expected = (x * prev_values[i] + y * next_values[i]) / (x + y);
            try std.testing.expectApproxEqAbs(expected, @as(f64, values[i]), 2e-6);
        }
    }
}
