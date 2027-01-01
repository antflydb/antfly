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

//! Backend-neutral device storage preflight for a fitted (attention matched)
//! KV checkpoint: the bytes a device copy takes and whether its exact rows
//! round-trip through F16 planes. CPU only; no device allocation or silent
//! F16 rounding may happen before it succeeds.
const std = @import("std");
const half_exact = @import("half_exact.zig");
const checkpoint = @import("attention_match_checkpoint.zig");
const Control = @import("attention_match.zig").Control;

pub const Precision = enum { f16, f32 };

fn add(a: usize, b: usize) !usize {
    return std.math.add(usize, a, b) catch error.CudaMemoryLimitExceeded;
}
fn mul(a: usize, b: usize) !usize {
    return std.math.mul(usize, a, b) catch error.CudaMemoryLimitExceeded;
}

/// CPU-only storage preflight, also used before committing HTTP response headers.
/// No CUDA allocation or silent f16 rounding is allowed before this succeeds.
pub fn allocationBytesWithControl(state: checkpoint.State, precision: Precision, limits: checkpoint.Limits, control: Control) !usize {
    try state.validateWithControl(limits, control);
    if (try state.residentBytes() > limits.max_state_bytes) return error.KvCheckpointLimit;
    var bytes: usize = 0;
    for (state.donors) |donor| for (donor.heads) |head| {
        try control.check();
        const exact_elements = try mul(head.positions.len - head.compressed.rows(), head.dim);
        bytes = try add(bytes, try add(head.compressed.bytes(), try add(try mul(exact_elements, if (precision == .f16) 4 else 8), try mul(head.positions.len, 20))));
        if (precision == .f16) {
            for ([_][]const f32{ head.keys, head.values }) |values| {
                var runs = head.compressed.exactRuns(head.positions.len);
                while (runs.next()) |run| {
                    var offset = run.first * head.dim;
                    const limit = offset + run.rows * head.dim;
                    while (offset < limit) {
                        try control.check();
                        const end = offset + @min(@as(usize, 4096), limit - offset);
                        for (values[offset..end]) |value| {
                            if (!half_exact.isRepresentable(value)) return error.KvStoragePrecisionMismatch;
                        }
                        offset = end;
                    }
                }
            }
        }
    };
    try control.check();
    return bytes;
}

test "attention match device storage preflight checks precision before device allocation" {
    const state: checkpoint.State = .{
        .identity = .{ .weights = @splat(1), .tokenizer = @splat(2), .template = @splat(3), .layout = @splat(4) },
        .logical_length = 2,
        .tokens = &.{ 0, 1 },
        .logits = &.{ 0, 1 },
        .layer_donors = &.{0},
        .donors = &.{.{ .layer = 0, .window = 2, .heads = &.{.{
            .dim = 1,
            .compacted_until = 0,
            .positions = &.{ 0, 1 },
            .coverage_ends = &.{ 1, 2 },
            .keys = &.{ 0, 1 },
            .values = &.{ -2, 3 },
            .bias = &.{ 0, 0 },
        }} }},
    };
    try std.testing.expectEqual(@as(usize, 48), try allocationBytesWithControl(state, .f16, .{}, .{}));
    try std.testing.expectEqual(@as(usize, 56), try allocationBytesWithControl(state, .f32, .{}, .{}));
    var changed = state;
    var donor = state.donors[0];
    var head = donor.heads[0];
    head.keys = &.{ 0, 0.1 };
    donor.heads = (&head)[0..1];
    changed.donors = (&donor)[0..1];
    try std.testing.expectError(error.KvStoragePrecisionMismatch, allocationBytesWithControl(changed, .f16, .{}, .{}));
    try std.testing.expectEqual(@as(usize, 56), try allocationBytesWithControl(changed, .f32, .{}, .{}));
    head.keys = &.{ 0, 1 };
    head.values = &.{ -2, 0.1 };
    try std.testing.expectError(error.KvStoragePrecisionMismatch, allocationBytesWithControl(changed, .f16, .{}, .{}));
    try std.testing.expectError(error.KvCheckpointLimit, allocationBytesWithControl(state, .f16, .{ .max_state_bytes = 1 }, .{}));
}

test "attention match device storage preflight cancellation covers large arrays" {
    const count = 5000;
    const allocator = std.testing.allocator;
    const positions = try allocator.alloc(u64, count);
    defer allocator.free(positions);
    const ends = try allocator.alloc(u64, count);
    defer allocator.free(ends);
    const tokens = try allocator.alloc(u32, count);
    defer allocator.free(tokens);
    const values = try allocator.alloc(f32, count);
    defer allocator.free(values);
    for (positions, ends, tokens, values, 0..) |*position, *end, *token, *value, i| {
        position.* = i;
        end.* = i + 1;
        token.* = @intCast(i % 2);
        value.* = 0;
    }
    const state: checkpoint.State = .{
        .identity = .{ .weights = @splat(1), .tokenizer = @splat(2), .template = @splat(3), .layout = @splat(4) },
        .logical_length = count,
        .tokens = tokens,
        .logits = &.{ 0, 1 },
        .layer_donors = &.{0},
        .donors = &.{.{ .layer = 0, .window = count, .heads = &.{.{
            .dim = 1,
            .compacted_until = 0,
            .positions = positions,
            .coverage_ends = ends,
            .keys = values,
            .values = values,
            .bias = values,
        }} }},
    };
    const Cancel = struct {
        calls: usize = 0,
        fail_at: usize = std.math.maxInt(usize),
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            const call = self.calls;
            self.calls += 1;
            if (call == self.fail_at) return error.Cancelled;
        }
        fn control(self: *@This()) Control {
            return .{ .context = self, .check_fn = check };
        }
    };
    var completed: Cancel = .{};
    try std.testing.expectEqual(@as(usize, count * 24), try allocationBytesWithControl(state, .f16, .{}, completed.control()));
    try std.testing.expect(completed.calls > 4);
    for (0..completed.calls) |fail_at| {
        var cancel: Cancel = .{ .fail_at = fail_at };
        try std.testing.expectError(error.Cancelled, allocationBytesWithControl(state, .f16, .{}, cancel.control()));
    }
}
