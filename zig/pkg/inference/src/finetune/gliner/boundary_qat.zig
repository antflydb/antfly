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

//! GLiNER2.5 PEFT uses scale * (B @ A), with one scaling after the
//! reduction. Keep that merge order identical in the binding and export.
const std = @import("std");
const codec = @import("../qat_codec.zig");
const ops = @import("../../ops/ops.zig");
const Bindings = @import("boundary_training_backend.zig").Bindings;
const RuntimeInput = @import("../../graph/interpreter.zig").RuntimeInput;
const peft = @import("boundary_peft_graph.zig");
const Layout = @import("boundary_adapter_layout.zig").Layout;
const Allocator = std.mem.Allocator;
pub const Schedule = codec.GraphSchedule;

pub fn validate(q: Schedule, config: ?peft.Config, cuda: bool) !void {
    const c = config orelse return error.InvalidQatConfig;
    if (!cuda or c.kind != .lora or c.dropout != 0 or c.mode != .train or (q.mode == .ptq and q.start_step != 0)) return error.InvalidQatConfig;
}

pub fn shadowBytes(layout: Layout, q: Schedule) !usize {
    var bytes: usize = 0;
    for (layout.modules) |m| {
        _ = try q.format.encodedLen(m.target.in_dim);
        const n = try std.math.mul(usize, m.target.in_dim, m.target.out_dim);
        bytes = try std.math.add(usize, bytes, try std.math.mul(usize, n, 4));
    }
    return bytes;
}

pub fn merged(format: codec.Format, values: []f32, left: []const f32, right: []const f32, rank: usize, cols: usize, scale: f32, encoded: ?[]u8) !void {
    const n = format.width();
    if (rank == 0 or cols == 0 or cols % n != 0 or values.len % cols != 0 or left.len != rank * cols or right.len != values.len / cols * rank) return error.InvalidQatShape;
    const len = try format.encodedLen(values.len);
    if (encoded) |out| if (out.len != len) return error.InvalidQatShape;
    for (0..values.len / n) |i| {
        const offset = i * n;
        const row = offset / cols;
        const col = offset % cols;
        const block = values[offset..][0..n];
        var delta: [256]f32 = undefined;
        for (block, 0..) |*v, j| {
            var sum: f32 = 0;
            for (0..rank) |k| sum += right[row * rank + k] * left[k * cols + col + j];
            delta[j] = sum * scale;
            v.* += delta[j];
        }
        try format.simulate(block, .f32, if (encoded) |out| out[i * format.size() ..][0..format.size()] else null);
        // The graph adds the live LoRA path back, retaining its adjoint.
        if (encoded == null) for (block, delta[0..n]) |*v, x| {
            v.* -= x;
            if (!std.math.isFinite(v.*)) return error.NonFiniteQatWeight;
        };
    }
}

fn tensor(inputs: []const RuntimeInput, id: @import("ml").graph.NodeId) !ops.CT {
    for (inputs) |input| if (input.node_id == id) return input.value;
    return error.MissingQatParameter;
}

/// The frozen lease owns the replacement and releases it after backward.
/// Only the two factors cross back to the host for the reference encoder.
pub fn bind(a: Allocator, cb: *const ops.ComputeBackend, frozen: *Bindings, factors: []const RuntimeInput, adapters: []const peft.Adapter, format: codec.Format) !void {
    for (adapters) |m| {
        const entry = frozen.owner.names.get(m.base_name) orelse return error.MissingQatParameter;
        if (entry != .frozen) return error.MissingQatParameter;
        const base = frozen.owner.frozen[entry.frozen].parameter;
        const left = try cb.toFloat32(try tensor(factors, m.a), a);
        defer a.free(left);
        const right = try cb.toFloat32(try tensor(factors, m.b), a);
        defer a.free(right);
        const w = try a.dupe(f32, base.values);
        defer a.free(w);
        // Check cancellation between rows even for a wide Q4_K fit.
        if (w.len != @as(usize, m.out_dim) * m.in_dim or right.len != @as(usize, m.out_dim) * m.rank) return error.InvalidQatShape;
        for (0..m.out_dim) |r| {
            if (cb.execution_control) |control| try control.check();
            try merged(format, w[r * m.in_dim ..][0..m.in_dim], left, right[r * m.rank ..][0..m.rank], m.rank, m.in_dim, m.scale, null);
        }
        for (frozen.inputs) |*input| {
            if (input.node_id != m.weight) continue;
            const shadow = try cb.residentTrainingPrimitive(&.{ .upload_f32 = .{ .values = w, .shape = base.dimensions } }, frozen.owner.limits.primitive);
            cb.free(input.value);
            input.value = shadow;
            break;
        } else return error.MissingQatParameter;
    }
}

test "QAT GLiNER2.5 split LoRA binding matches deployment bytes" {
    try built_architectures.skipUnless(.gliner);
    var base: [512]f32 = undefined;
    for (&base, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)));
    const left: [512]f32 = @splat(0.5);
    const right = [_]f32{ 1, 2, -2, 1 };
    for ([_]codec.Format{ .q8_0, .q4_k }) |format| {
        var residual = base;
        var deploy = base;
        var bytes: [544]u8 = undefined;
        try merged(format, &residual, &left, &right, 2, 256, 1.5, null);
        try merged(format, &deploy, &left, &right, 2, 256, 1.5, bytes[0..try format.encodedLen(base.len)]);
        for (residual, deploy, 0..) |v, y, i| try std.testing.expectApproxEqAbs(y, v + @as(f32, if (i < 256) 2.25 else -0.75), 1e-6);
    }
    try std.testing.expectError(error.InvalidQatConfig, validate(.{ .format = .q4_k }, .{ .rank = 2, .dropout = 0.1 }, true));
}

const built_architectures = @import("../../architectures/built.zig");
