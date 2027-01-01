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

//! GLiNER boundary entries of `WasmCompute`.
//!
//! The strict F32 boundary contracts (`gliner_boundary_device_ops.zig`) on
//! the browser's host memory, so the browser runs the planned boundary
//! forward (`architectures/gliner/boundary_request_device.zig`) that native,
//! Metal and CUDA run. They are native's entries (`native/families/
//! gliner.zig`) over `WasmCompute`'s tensors: the element kernels are the
//! shared host kernels (`gliner_boundary_host_kernels.zig`), serial in the
//! single-threaded browser; the encoder's linear, layer norm, exact GELU
//! and residual sum are `WasmCompute`'s own operations; its relative
//! attention is the compact relative attention
//! (`compact_relative_attention.zig`).

const std = @import("std");
const wasm_compute = @import("wasm_compute.zig");
const compact = @import("compact_relative_attention.zig");
const boundary = @import("gliner_boundary_device_ops.zig");
const host_kernels = @import("gliner_boundary_host_kernels.zig");
const ops = @import("ops.zig");

const WasmCompute = wasm_compute.WasmCompute;
const CT = ops.CT;

fn compute(ctx: *anyopaque) *WasmCompute {
    return @ptrCast(@alignCast(ctx));
}

fn backend(ctx: *anyopaque) ops.ComputeBackend {
    return compute(ctx).computeBackend();
}

const floats = wasm_compute.hostFloats;
const ints = wasm_compute.hostInts;

fn shapeElements(shape: []const i32) !usize {
    if (shape.len == 0) return error.InvalidBoundaryDeviceShape;
    var count: usize = 1;
    for (shape) |dim| {
        if (dim <= 0) return error.InvalidBoundaryDeviceShape;
        count = try std.math.mul(usize, count, @intCast(dim));
    }
    return count;
}

fn expectedElements(shape: []const i64) !usize {
    var count: usize = 1;
    for (shape) |dim| {
        if (dim <= 0) return error.InvalidGlinerBoundaryWeightShape;
        count = try std.math.mul(usize, count, @intCast(dim));
    }
    return count;
}

pub fn boundaryUploadOp(ctx: *anyopaque, call: *const boundary.UploadCall) anyerror!CT {
    const cb = backend(ctx);
    const count = try shapeElements(call.shape);
    if (call.float_values) |values| {
        if (call.integer_values != null or values.len != count) return error.InvalidBoundaryDeviceShape;
        return cb.fromFloat32Shape(values, call.shape);
    }
    const values = call.integer_values orelse return error.InvalidBoundaryDeviceShape;
    if (values.len != count) return error.InvalidBoundaryDeviceShape;
    return (try cb.vtable.fromInt32Shape.?(ctx, values, call.shape)) orelse error.InvalidBoundaryDeviceShape;
}

/// A checkpoint weight as an F32 boundary input: the model's own tensor. A
/// tensor the browser bundle stores packed (F16, BF16) is expanded to F32
/// in place once, as the host kernels read F32.
fn f32Weight(ctx: *anyopaque, name: []const u8, shape: []const i64) !CT {
    const self = compute(ctx);
    var weight = try self.computeBackend().getWeight(name);
    if (!wasm_compute.isDenseF32(weight)) {
        try self.expandCpuWeight(name);
        weight = try self.computeBackend().getWeight(name);
    }
    if ((try floats(weight)).len != try expectedElements(shape)) return error.InvalidGlinerBoundaryWeightShape;
    return weight;
}

pub fn boundaryWeightOp(ctx: *anyopaque, call: *const boundary.WeightCall) anyerror!CT {
    return switch (call.source) {
        .checkpoint, .resident => f32Weight(ctx, call.name, call.shape),
        .derived => error.UnsupportedGlinerBoundaryDevice,
        .matrix => blk: {
            _ = try call.precision.byteLen(call.rows, call.columns);
            const self = compute(ctx);
            const cb = self.computeBackend();
            const weight = try cb.getWeight(call.name);
            const shape = try cb.tensorShape(weight, self.allocator);
            defer self.allocator.free(shape);
            if (!std.mem.eql(i64, shape, &.{ @intCast(call.rows), @intCast(call.columns) })) return error.InvalidGlinerBoundaryWeightShape;
            break :blk weight;
        },
    };
}

pub fn boundaryActivationOp(ctx: *anyopaque, call: *const boundary.ActivationCall) anyerror!CT {
    const self = compute(ctx);
    const values = try self.computeBackend().toFloat32(call.input, self.allocator);
    return self.ownedF32(values);
}

pub fn boundaryDownloadOp(_: *anyopaque, tensor: CT, output: []f32) anyerror!void {
    const values = try floats(tensor);
    if (values.len != output.len) return error.InvalidBoundaryDeviceShape;
    @memcpy(output, values);
}

pub fn boundaryLinearOp(ctx: *anyopaque, call: *const boundary.LinearCall) anyerror!CT {
    if (call.rows == 0 or call.in_dim == 0 or call.out_dim == 0) return error.InvalidBoundaryDeviceShape;
    if ((try floats(call.input)).len != try std.math.mul(usize, call.rows, call.in_dim)) return error.InvalidBoundaryDeviceShape;
    return backend(ctx).linear(call.input, call.weight, call.bias, call.rows, call.in_dim, call.out_dim);
}

/// The Q, K and V projections as one entry: three of the linears
/// `boundaryLinear` runs.
pub fn boundaryQkvOp(ctx: *anyopaque, call: *const boundary.QkvCall) anyerror!boundary.PackedQkvResult {
    if ((try floats(call.input)).len != try std.math.mul(usize, call.rows, call.hidden)) return error.InvalidBoundaryDeviceShape;
    const cb = backend(ctx);
    const query = try cb.linear(call.input, call.query_weight, call.query_bias, call.rows, call.hidden, call.hidden);
    errdefer cb.free(query);
    const key = try cb.linear(call.input, call.key_weight, call.key_bias, call.rows, call.hidden, call.hidden);
    errdefer cb.free(key);
    const value = try cb.linear(call.input, call.value_weight, call.value_bias, call.rows, call.hidden, call.hidden);
    return .{ .query = query, .key = key, .value = value };
}

/// The encoder FFN with its residual norm as one entry: the first linear,
/// exact GELU, the second linear, the residual sum and the layer norm, the
/// operations of the unfused sequence in its order. Its intermediates are
/// freed inside the entry.
pub fn boundaryFusedFfnOp(ctx: *anyopaque, call: *const boundary.FusedFfnRequest) anyerror!CT {
    const cb = backend(ctx);
    if ((try floats(call.input)).len != try std.math.mul(usize, call.rows, call.hidden)) return error.InvalidBoundaryDeviceShape;
    const first = try cb.linear(call.input, call.first_weight, call.first_bias, call.rows, call.hidden, call.intermediate);
    const activated = cb.geluExact(first);
    cb.free(first);
    const gelu = (try activated) orelse return error.UnsupportedGlinerBoundaryDevice;
    const second = cb.linear(gelu, call.second_weight, call.second_bias, call.rows, call.intermediate, call.hidden);
    cb.free(gelu);
    const projected = try second;
    const sum = cb.add(call.residual, projected);
    cb.free(projected);
    const residual = try sum;
    defer cb.free(residual);
    return cb.layerNorm(residual, call.norm_weight, call.norm_bias, call.hidden, call.eps);
}

pub fn boundaryFusedFfnAvailableOp(_: *anyopaque) bool {
    return true;
}

pub fn boundaryEmbeddingOp(ctx: *anyopaque, call: *const boundary.EmbeddingCall) anyerror!CT {
    if (call.ids.len == 0) return error.InvalidBoundaryDeviceShape;
    for (call.ids) |id| if (id < 0 or id >= call.vocabulary) return error.InvalidBoundaryRouting;
    return backend(ctx).embeddingLookup(call.weight, call.ids, call.ids.len, call.width);
}

/// DeBERTa disentangled attention over compact relative rows: the position
/// scores are computed once per relative row, not per offset.
pub fn relativeBoundaryAttentionOp(ctx: *anyopaque, call: *const boundary.RelativeAttentionCall) anyerror!CT {
    const self = compute(ctx);
    const kernel = try call.kernel();
    const layout = try kernel.layout();
    const input = compact.Input{
        .q = try floats(call.query),
        .k = try floats(call.key),
        .v = try floats(call.value),
        .qr = try floats(call.relative_query),
        .kr = try floats(call.relative_key),
        .map = try ints(call.relative_ids),
        .mask = try ints(call.mask),
    };
    if (input.q.len != layout.input_elements[0] or input.qr.len != layout.input_elements[3] or input.map.len != layout.input_elements[5] or input.mask.len != layout.input_elements[6])
        return error.InvalidBoundaryDeviceShape;
    // With a row for every offset (sequences up to 129 tokens) the compact
    // table saves nothing, and its four small GEMMs do half again the
    // arithmetic of the per-pair position dots, which the browser's single
    // thread ran faster: 53 against 71 ms a request at 119 tokens
    // (docs/design/inference/plan-execution.md, GLiNER2.5 in the browser on
    // plans). Longer sequences share rows and take the compact attention.
    if (call.relative_rows + 1 >= 2 * call.sequence) return self.ownedF32(try expandedAttention(self.allocator, call, input));
    const output = try compact.forward(self.allocator, null, .{ .batch = call.batch, .sequence = call.sequence, .heads = call.heads, .head_dim = call.head_dim, .relative_rows = call.relative_rows }, input);
    return self.ownedF32(output);
}

/// The attention over the expanded relative tables (`2 * sequence - 1` rows,
/// one per offset, gathered through the offset map): the position scores as
/// one dot product per query and key, inside the tiled online-softmax
/// attention (`linalg.debertaDisentangledAttentionHost`). Masked query rows
/// are zero, as in the compact attention.
fn expandedAttention(allocator: std.mem.Allocator, call: *const boundary.RelativeAttentionCall, input: compact.Input) ![]f32 {
    const linalg = @import("inference_linalg");
    const n = call.sequence;
    const hidden = try std.math.mul(usize, call.heads, call.head_dim);
    const offsets = try std.math.sub(usize, try std.math.mul(usize, n, 2), 1);
    if (input.map.len != offsets or input.mask.len != try std.math.mul(usize, call.batch, n)) return error.InvalidBoundaryDeviceShape;
    const qr = try allocator.alloc(f32, try std.math.mul(usize, offsets, hidden));
    defer allocator.free(qr);
    const kr = try allocator.alloc(f32, qr.len);
    defer allocator.free(kr);
    for (input.map, 0..) |raw, k| {
        if (raw < 0 or @as(usize, @intCast(raw)) >= call.relative_rows) return error.InvalidBoundaryRouting;
        const row: usize = @intCast(raw);
        @memcpy(qr[k * hidden ..][0..hidden], input.qr[row * hidden ..][0..hidden]);
        @memcpy(kr[k * hidden ..][0..hidden], input.kr[row * hidden ..][0..hidden]);
    }
    const mask = try allocator.alloc(i64, input.mask.len);
    defer allocator.free(mask);
    for (mask, input.mask) |*wide, value| wide.* = value;
    const output = try linalg.debertaDisentangledAttentionHost(allocator, input.q, input.k, input.v, qr, kr, mask, call.batch, n, call.heads, call.head_dim);
    errdefer allocator.free(output);
    for (input.mask, 0..) |value, token| {
        if (value == 0) @memset(output[token * hidden ..][0..hidden], 0);
    }
    for (output) |value| if (!std.math.isFinite(value)) return error.NonFiniteAttentionScore;
    return output;
}

pub fn boundaryKernelOp(ctx: *anyopaque, call: *const boundary.KernelCall) anyerror!CT {
    const self = compute(ctx);
    const cb = self.computeBackend();
    const kernel = try call.kernel();
    const layout = try kernel.layout();
    var float_inputs: [boundary.max_inputs][]const f32 = @splat(&.{});
    var int_inputs: [boundary.max_inputs][]align(1) const i32 = @splat(&.{});
    for (layout.input_elements, 0..) |count, i| {
        if (count == 0) {
            if (kernel.inputs[i] != null) return error.InvalidBoundaryDeviceShape;
            continue;
        }
        const input = kernel.inputs[i] orelse return error.InvalidBoundaryDeviceShape;
        if (layout.integer_inputs & (@as(u16, 1) << @intCast(i)) != 0) {
            int_inputs[i] = try ints(input);
            if (int_inputs[i].len != count) return error.InvalidBoundaryDeviceShape;
        } else {
            float_inputs[i] = try floats(input);
            if (float_inputs[i].len != count) return error.InvalidBoundaryDeviceShape;
        }
    }
    switch (kernel.kind) {
        .norm => return cb.layerNorm(kernel.inputs[0].?, kernel.inputs[1].?, kernel.inputs[2].?, kernel.dims[1], kernel.scalars[0]),
        .add => return cb.add(kernel.inputs[0].?, kernel.inputs[1].?),
        .gelu => return (try cb.geluExact(kernel.inputs[0].?)) orelse error.UnsupportedGlinerBoundaryDevice,
        .cast_half => return boundaryActivationOp(ctx, &.{ .input = kernel.inputs[0].? }),
        else => {},
    }
    return self.ownedF32(try host_kernels.run(self.allocator, null, kernel, layout, &float_inputs, &int_inputs));
}

const built_architectures = @import("../architectures/built.zig");

test "wasm boundary kernels follow the shared GPU element bodies" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var wasm = WasmCompute.init(a);
    const cb = wasm.computeBackend();
    defer cb.deinit();
    try std.testing.expect(cb.hasBoundaryOps());
    const values = try cb.boundaryUpload(&.{ .float_values = &.{ 1, 2, 3, 4, 5, 6 }, .shape = &.{6} });
    defer cb.free(values);
    const rows = try cb.boundaryUpload(&.{ .integer_values = &.{ 2, -1, 0 }, .shape = &.{3} });
    defer cb.free(rows);
    const gathered = try cb.boundaryKernel(&.{ .kind = .gather_i32, .inputs = &.{ values, rows }, .dims = .{ 3, 2, 3, 0, 0, 0, 0, 0 } });
    defer cb.free(gathered);
    const got = try cb.toFloat32(gathered, a);
    defer a.free(got);
    try std.testing.expectEqualSlices(f32, &.{ 5, 6, 0, 0, 1, 2 }, got);
    const lengths = try cb.boundaryUpload(&.{ .integer_values = &.{2}, .shape = &.{1} });
    defer cb.free(lengths);
    const prefix = try cb.boundaryKernel(&.{ .kind = .content_prefix, .inputs = &.{ values, lengths }, .dims = .{ 1, 3, 2, 0, 0, 0, 0, 0 } });
    defer cb.free(prefix);
    const prefix_values = try cb.toFloat32(prefix, a);
    defer a.free(prefix_values);
    try std.testing.expectEqualSlices(f32, &.{ 0, 0, 1, 2, 4, 6, 4, 6 }, prefix_values);
    try std.testing.expectError(error.InvalidBoundaryDeviceShape, cb.boundaryKernel(&.{ .kind = .mask_rows, .inputs = &.{ values, values }, .dims = .{ 3, 2, 0, 0, 0, 0, 0, 0 } }));
}

test "wasm expanded relative attention matches the compact attention" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var prng = std.Random.DefaultPrng.init(7);
    const random = prng.random();
    inline for (.{ .{ 1, 7, 2, 8, 5 }, .{ 2, 40, 3, 4, 11 } }) |case| {
        const batch = case[0];
        const n = case[1];
        const heads = case[2];
        const d = case[3];
        const rows = case[4];
        const hidden = heads * d;
        const tokens = batch * n;
        const values = try a.alloc(f32, 3 * tokens * hidden + 2 * rows * hidden);
        defer a.free(values);
        for (values) |*value| value.* = random.float(f32) * 2 - 1;
        const map = try a.alloc(i32, 2 * n - 1);
        defer a.free(map);
        for (map, 0..) |*row, k| row.* = @intCast(k * rows / map.len);
        const mask = try a.alloc(i32, tokens);
        defer a.free(mask);
        for (mask, 0..) |*m, t| m.* = @intFromBool(t % n < n - 2);
        const input = compact.Input{
            .q = values[0 .. tokens * hidden],
            .k = values[tokens * hidden ..][0 .. tokens * hidden],
            .v = values[2 * tokens * hidden ..][0 .. tokens * hidden],
            .qr = values[3 * tokens * hidden ..][0 .. rows * hidden],
            .kr = values[3 * tokens * hidden + rows * hidden ..][0 .. rows * hidden],
            .map = map,
            .mask = mask,
        };
        const expected = try compact.forward(a, null, .{ .batch = batch, .sequence = n, .heads = heads, .head_dim = d, .relative_rows = rows }, input);
        defer a.free(expected);
        const call = boundary.RelativeAttentionCall{ .query = undefined, .key = undefined, .value = undefined, .relative_query = undefined, .relative_key = undefined, .relative_ids = undefined, .mask = undefined, .batch = batch, .sequence = n, .heads = heads, .head_dim = d, .relative_rows = rows };
        const actual = try expandedAttention(a, &call, input);
        defer a.free(actual);
        for (expected, actual) |e, v| try std.testing.expectApproxEqAbs(e, v, 1e-5);
    }
}
