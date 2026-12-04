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
const ops = @import("../ops/ops.zig");
const CT = ops.CT;

pub const SelfConditioning = struct {
    pre_norm: CT,
    gate: CT,
    up: CT,
    down: CT,
    width: usize,
    intermediate: usize,
    epsilon: f32,

    // The four weights and both inputs are borrowed from the model/request.
    // The first refinement has no prior signal. With bias-free projections
    // this removes the entire MLP, but still requires the unscaled post-norm.
    pub fn forward(self: SelfConditioning, cb: *const ops.ComputeBackend, embeddings: CT, soft_embeddings: ?CT, rows: usize) !CT {
        if (rows == 0 or self.width == 0 or self.intermediate == 0) return error.InvalidShape;
        const signal = soft_embeddings orelse return self.postNorm(cb, embeddings);
        const normalized = try cb.rmsNorm(signal, self.pre_norm, self.width, self.epsilon);
        defer cb.free(normalized);
        const pair = try cb.linearNoBiasPair(normalized, self.gate, self.up, rows, self.width, self.intermediate);
        defer cb.free(pair.first);
        defer cb.free(pair.second);
        const activated = try cb.geluNew(pair.first);
        defer cb.free(activated);
        const product = try cb.multiply(activated, pair.second);
        defer cb.free(product);
        const projected = try cb.linearNoBias(product, self.down, rows, self.intermediate, self.width);
        defer cb.free(projected);
        const combined = try cb.add(embeddings, projected);
        defer cb.free(combined);
        return self.postNorm(cb, combined);
    }

    fn postNorm(self: SelfConditioning, cb: *const ops.ComputeBackend, input: CT) !CT {
        return (try cb.rmsNormBare(input, self.width, self.epsilon)) orelse error.UnsupportedBackendOp;
    }
};

/// Unpadded decoder attention for a single canvas. Query, key and value are
/// head-major. Keys and values span the live encoder prefix followed by the
/// current canvas, so every query sees future canvas positions on every layer.
pub fn decoderAttention(cb: *const ops.ComputeBackend, query: CT, key: CT, value: CT) !CT {
    const q = (try cb.tensorShapeFixed(3, query)) orelse return error.InvalidShape;
    const k = (try cb.tensorShapeFixed(3, key)) orelse return error.InvalidShape;
    const v = (try cb.tensorShapeFixed(3, value)) orelse return error.InvalidShape;
    if (!std.mem.eql(i64, &k, &v) or q[0] <= 0 or q[1] <= 0 or q[2] <= 0 or
        k[0] <= 0 or @mod(q[0], k[0]) != 0 or k[1] < q[1] or k[2] != q[2]) return error.InvalidShape;
    const key_count = std.math.cast(u32, k[1]) orelse return error.InvalidShape;
    // Adjacent query heads share one KV head. Fold them into the matrix rows
    // so neither the prefix nor the canvas KV is repeated across query heads.
    const group_rows = try std.math.mul(i64, @divExact(q[0], k[0]), q[1]);
    const grouped_shape = [_]i64{ k[0], group_rows, q[2] };
    const grouped = try cb.primReshape(query, &grouped_shape);
    defer cb.free(grouped);
    // DiffusionGemma sets the QK scale to one for both attention types.
    const scores = try cb.primDotGeneral(grouped, key, &grouped_shape, &k, &.{2}, &.{2}, &.{0}, &.{0});
    defer cb.free(scores);
    const weights = try cb.primSoftmax(scores, key_count);
    defer cb.free(weights);
    const weights_shape = [_]i64{ k[0], group_rows, k[1] };
    const mixed = try cb.primDotGeneral(weights, value, &weights_shape, &v, &.{2}, &.{1}, &.{0}, &.{0});
    defer cb.free(mixed);
    const heads = try cb.primReshape(mixed, &q);
    defer cb.free(heads);
    return cb.primTranspose(heads, &.{ 1, 0, 2 }, &q);
}

fn fixtureTensor(reader: anytype, cb: *const ops.ComputeBackend, name: []const u8) !CT {
    var tensor = try reader.readTensor(name);
    defer tensor.deinit();
    if (tensor.dtype != .f32 or tensor.shape.len > 3) return error.InvalidFixture;
    var shape: [3]i32 = undefined;
    for (tensor.shape, 0..) |dim, i| shape[i] = std.math.cast(i32, dim) orelse return error.InvalidFixture;
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(tensor.asFloat32(), shape[0..tensor.shape.len]));
}

fn compareFixture(cb: *const ops.ComputeBackend, path: []const u8) !void {
    const allocator = std.testing.allocator;
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, path);
    defer reader.deinit();
    const pre_norm = try fixtureTensor(&reader, cb, "pre_norm.weight");
    defer cb.free(pre_norm);
    const gate = try fixtureTensor(&reader, cb, "gate_proj.weight");
    defer cb.free(gate);
    const up = try fixtureTensor(&reader, cb, "up_proj.weight");
    defer cb.free(up);
    const down = try fixtureTensor(&reader, cb, "down_proj.weight");
    defer cb.free(down);
    const layer = SelfConditioning{ .pre_norm = pre_norm, .gate = gate, .up = up, .down = down, .width = 2816, .intermediate = 2112, .epsilon = 1e-6 };
    const signal = try fixtureTensor(&reader, cb, "signal");
    defer cb.free(signal);
    inline for (.{ "first", "second" }, .{ false, true }) |label, conditioned| {
        const input = try fixtureTensor(&reader, cb, label);
        defer cb.free(input);
        const result = try layer.forward(cb, input, if (conditioned) signal else null, 4);
        defer cb.free(result);
        const values = try cb.toFloat32(result, allocator);
        defer allocator.free(values);
        var expected = try reader.readTensor(label ++ "_expected");
        defer expected.deinit();
        try std.testing.expectEqual(expected.asFloat32().len, values.len);
        var max_error: f64 = 0;
        var err_squared: f64 = 0;
        var ref_squared: f64 = 0;
        for (values, expected.asFloat32()) |x, y| {
            const err = @as(f64, x) - y;
            try std.testing.expect(std.math.isFinite(err));
            max_error = @max(max_error, @abs(err));
            err_squared += err * err;
            ref_squared += @as(f64, y) * y;
        }
        const relative = @sqrt(err_squared / ref_squared);
        std.debug.print("DiffusionGemma {s} conditioning {s} max_abs={d:.6} relative_l2={d:.6}\n", .{ @tagName(cb.kind()), label, max_error, relative });
        try std.testing.expect(relative < 0.02);
    }
}

fn checkOnDevice(fixture: []const u8, comptime compare: anytype) !void {
    const options = @import("build_options");
    const allocator = std.testing.allocator;
    if (comptime options.enable_cuda) {
        var compute = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.testing.init(allocator);
        defer compute.deinit();
        try compare(&compute.computeBackend(), fixture);
    } else if (comptime options.enable_metal) {
        const metal = @import("../ops/metal_compute.zig");
        var store = @import("../ops/gpu_hosted_store.zig").WeightStore{ .allocator = allocator, .prefix = "", .lazy_weights = .empty };
        defer store.lazy_weights.deinit(allocator);
        var compute = try metal.MetalCompute.init(allocator, &store, null);
        defer compute.deinit();
        try compare(&compute.computeBackend(), fixture);
    } else return error.SkipZigTest;
}

test "DiffusionGemma device self-conditioning matches real checkpoint activations" {
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_CONDITIONING_FIXTURE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareFixture);
}

fn compareAttentionFixture(cb: *const ops.ComputeBackend, path: []const u8) !void {
    const allocator = std.testing.allocator;
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, path);
    defer reader.deinit();
    const q = try fixtureTensor(&reader, cb, "q");
    defer cb.free(q);
    const k = try fixtureTensor(&reader, cb, "k");
    defer cb.free(k);
    const v = try fixtureTensor(&reader, cb, "v");
    defer cb.free(v);
    const result = try decoderAttention(cb, q, k, v);
    defer cb.free(result);
    const data = try cb.toFloat32(result, allocator);
    defer allocator.free(data);
    var expected = try reader.readTensor("expected");
    defer expected.deinit();
    try std.testing.expectEqual(expected.asFloat32().len, data.len);
    var delta: f64 = 0;
    var norm: f64 = 0;
    for (data, expected.asFloat32()) |x, y| {
        const d = @as(f64, x) - y;
        delta += d * d;
        norm += @as(f64, y) * y;
    }
    const relative = @sqrt(delta / norm);
    std.debug.print("DiffusionGemma {s} decoder attention relative_l2={d:.6}\n", .{ @tagName(cb.kind()), relative });
    try std.testing.expect(relative < 0.02);
}

test "DiffusionGemma bidirectional grouped decoder attention matches real checkpoint" {
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_ATTENTION_FIXTURE") orelse return error.SkipZigTest;
    try checkOnDevice(fixture, compareAttentionFixture);
}
