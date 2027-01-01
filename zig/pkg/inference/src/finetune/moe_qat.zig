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

//! Replay routed expert projections from frozen-router captures. Each
//! expert consumes its own activations, e.g. gated FFN states before W2.
//! The objective is the error of the combined output, not per-expert MSE.
//! The regular LoRA injector and graph adjoint own all trainable parameters.
const std = @import("std");
const graph = @import("ml").graph;
const ops = @import("../ops/ops.zig");
const trainer = @import("real_autodiff_trainer.zig");
const binder = @import("graph_input_binder.zig");
const Id = graph.NodeId;
const Allocator = std.mem.Allocator;

pub const Expert = struct {
    weight: []const u8,
    inputs: []const f32, // [tokens, in]
    routing: []const f32, // final gate coefficient per token, zero for inactive
};

/// Keep a fixed set of named 2D experts for a trainer's lifetime. Only the
/// values and routes vary across captures. The caller owns all slices.
pub const Capture = struct {
    experts: []const Expert,
    rows: u32,
    cols: u32,
    output: u32,
    targets: []const f32, // [tokens, out] teacher mixture, excluding shared FFN

    pub fn input(self: *Capture) !trainer.TrainerInput {
        if (self.rows == 0 or self.cols == 0 or self.output == 0 or self.experts.len == 0 or self.targets.len != @as(usize, self.rows) * self.output) return error.InvalidExpertCapture;
        var key = std.hash.Wyhash.init(0);
        for (self.experts, 0..) |e, i| {
            if (!@import("peft.zig").matchesMoEExpertTensor(e.weight) or e.inputs.len != @as(usize, self.rows) * self.cols or e.routing.len != self.rows) return error.InvalidExpertCapture;
            for (self.experts[0..i]) |prior| if (std.mem.eql(u8, e.weight, prior.weight)) return error.DuplicateQatWeight;
            key.update(e.weight);
            key.update(&.{0});
            for (e.inputs) |v| if (!std.math.isFinite(v)) return error.InvalidExpertCapture;
            for (e.routing) |v| if (!std.math.isFinite(v) or v < 0) return error.InvalidExpertCapture;
        }
        for (self.targets) |v| if (!std.math.isFinite(v)) return error.InvalidExpertCapture;
        for (0..self.rows) |row| {
            for (self.experts) |e| {
                if (e.routing[row] != 0) break;
            } else return error.EmptyExpertRoute;
        }
        // The replay is one feature batch. No token embedding or mask lookup.
        return .{ .ctx = self, .input_ids = &.{0}, .attention_mask = &.{1}, .batch = 1, .seq_len = 1, .targets = self.targets, .targets_shape = graph.Shape.init(.f32, &.{ self.rows, self.output }), .graph_variant = .{ key.final(), self.rows, self.cols, self.output }, .build_forward = forward, .build_loss = loss, .bind_arch_inputs = bind };
    }

    fn forward(raw: *anyopaque, b: *graph.Builder, _: Id, _: Id, _: u32, _: u32) anyerror!Id {
        const self: *const Capture = @ptrCast(@alignCast(raw));
        var sum: ?Id = null;
        for (self.experts, 0..) |e, i| {
            var name: [48]u8 = undefined;
            const x = try b.parameter(try std.fmt.bufPrint(&name, "__expert_input_{d}", .{i}), graph.Shape.init(.f32, &.{ self.rows, self.cols }));
            const gate = try b.parameter(try std.fmt.bufPrint(&name, "__expert_gate_{d}", .{i}), graph.Shape.init(.f32, &.{ self.rows, self.output }));
            const w = try b.parameter(e.weight, graph.Shape.init(.f32, &.{ self.output, self.cols }));
            const y = try b.linearNoBias(x, w, self.rows, self.cols, self.output);
            const routed = try b.mul(y, gate);
            sum = if (sum) |prev| try b.add(prev, routed) else routed;
        }
        return sum.?;
    }
    fn loss(_: *anyopaque, b: *graph.Builder, output: Id, targets: Id) anyerror!Id {
        return b.mseLoss(output, targets);
    }
    fn bind(raw: *anyopaque, cb: *const ops.ComputeBackend, a: Allocator, g: *const graph.Graph, rt: *std.AutoHashMapUnmanaged(Id, ops.CT), _: u32, _: u32, _: []const f32) anyerror!void {
        const self: *const Capture = @ptrCast(@alignCast(raw));
        const placeholders = try binder.listPlaceholders(a, g);
        defer a.free(placeholders);
        const gates = try a.alloc(f32, self.targets.len);
        defer a.free(gates);
        for (self.experts, 0..) |e, i| {
            for (e.routing, 0..) |v, j| @memset(gates[j * self.output ..][0..self.output], v);
            inline for (.{ "__expert_input_{d}", "__expert_gate_{d}" }, .{ e.inputs, @as([]const f32, gates) }) |fmt, data| {
                var name: [48]u8 = undefined;
                const slot = binder.findPlaceholder(placeholders, try std.fmt.bufPrint(&name, fmt, .{i})) orelse return error.MissingQatParameter;
                const value = try binder.bindF32(cb, a, slot, data);
                errdefer cb.free(value);
                try rt.putNoClobber(a, slot.node_id, value);
            }
        }
    }
};

test "QAT routed expert mixture updates only active B factors and exports Q4_K" {
    const a = std.testing.allocator;
    const native_mod = @import("../ops/native_compute.zig");
    var store = native_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer {
        var it = store.resident_weights.valueIterator();
        while (it.next()) |w| w.deinit();
        store.resident_weights.deinit(a);
    }
    const names = [_][]const u8{ "model.layers.0.mlp.experts.0.down_proj.weight", "model.layers.0.mlp.experts.1.down_proj.weight" };
    var x: [512]f32 = @splat(0);
    x[0] = 1;
    x[257] = 1;
    const y = [_]f32{ 1, -1, 0.5, 0.4 };
    var experts = [_]Expert{ .{ .weight = names[0], .inputs = &x, .routing = &.{ 1, 1 } }, .{ .weight = names[1], .inputs = &x, .routing = &.{ 0, 0 } } };
    var capture = Capture{ .experts = &experts, .rows = 2, .cols = 256, .output = 2, .targets = &y };
    var reference: [2][512]f32 = undefined;
    for (names, 0..) |name, i| {
        var w: [512]f32 = undefined;
        for (&w, 0..) |*v, j| v.* = @sin(@as(f32, @floatFromInt(i + j))) * 0.1;
        reference[i] = w;
        try @import("qat_codec.zig").Format.q4_k.simulate(&reference[i], .f32, null);
        try store.resident_weights.put(a, name, .{ .tensor = try @import("../backends/tensor.zig").Tensor.initFloat32(a, name, &.{ 2, 256 }, &w) });
    }
    var native = native_mod.NativeCompute.init(a, &store, null);
    defer native.deinit();
    var cb = native.computeBackend();
    var t = try trainer.RealAutodiffTrainer.init(a, &cb, .{
        .qat = .{ .schedule = .{ .format = .q4_k } },
        .lora = .{ .rank = 2, .alpha = 2, .target_patterns = &names, .strict_target_patterns = true },
        .lr_schedule = .{ .constant = 0.01 },
        .seed = 42,
        .lora_a_init_std = 0.02,
    });
    defer t.deinit();
    // Each feature is one-hot. Read the corresponding decoded column
    // directly to verify a mixed route and a single-expert route.
    experts[0].routing = &.{ 0.25, 0 };
    experts[1].routing = &.{ 0.75, 1 };
    const score = try t.evaluate(try capture.input());
    var mse: f32 = 0;
    for (y, 0..) |target, j| {
        const r = j / 2;
        const k = (j % 2) * 256 + r;
        const out = experts[0].routing[r] * reference[0][k] + experts[1].routing[r] * reference[1][k];
        mse += (out - target) * (out - target) / 4;
    }
    try std.testing.expectApproxEqAbs(mse, score.loss, 1e-6);
    experts[0].routing = &.{ 1, 1 };
    experts[1].routing = &.{ 0, 0 };
    const first = try t.step(try capture.input());
    try std.testing.expect(first.optimizer_stepped and std.math.isFinite(first.loss));
    try std.testing.expectEqual(4, t.lora_params.items.len);
    var checked: usize = 0;
    for (t.lora_params.items) |slot| {
        if (!std.mem.endsWith(u8, slot.name, ".lora_B")) continue;
        checked += 1;
        try std.testing.expectEqual(std.mem.startsWith(u8, slot.name, names[1]), std.mem.allEqual(f32, slot.weights, 0));
    }
    try std.testing.expectEqual(2, checked);
    experts[0].routing = &.{ 0.25, 0 };
    try std.testing.expectError(error.EmptyExpertRoute, capture.input());
    experts[1].routing = &.{ 0.75, 1 };
    const second = try t.step(try capture.input());
    try std.testing.expect(second.optimizer_stepped and std.math.isFinite(second.loss));
    for (t.lora_params.items) |slot| try std.testing.expect(!std.mem.allEqual(f32, slot.weights, 0));
    try std.testing.expectEqual(4, t.qat_bindings);
    try trainer.checkQatExport(&t);
}
