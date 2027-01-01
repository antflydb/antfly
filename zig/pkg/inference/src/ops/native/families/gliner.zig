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

//! GLiNER boundary entries of `NativeCompute`.
//!
//! The strict F32 boundary contracts (`ops/gliner_boundary_device_ops.zig`)
//! on host memory, so the native backend runs the same planned boundary
//! forward (`architectures/gliner/boundary_request_device.zig`) as Metal and
//! CUDA. The element bodies follow the shared GPU source
//! (`zig/lib/tile/src/boundary_operators.zig`) one output element at a time;
//! the SIMD-group bodies (norms, banded and record attention, norm chunks)
//! are their row forms. The encoder's linear, Q/K/V triple, layer norm and
//! exact GELU are the native operations the DeBERTa ops forward calls; its
//! relative attention (`ops/compact_relative_attention.zig`) computes the
//! position scores once per compact relative row.

const std = @import("std");
const native_compute = @import("../../native_compute.zig");
const compact = @import("../../compact_relative_attention.zig");
const boundary = @import("../../gliner_boundary_device_ops.zig");
const host_kernels = @import("../../gliner_boundary_host_kernels.zig");
const ops = @import("../../ops.zig");

const NativeCompute = native_compute.NativeCompute;
const CT = native_compute.CT;
const Kind = boundary.Kind;
const vt = &native_compute.vtable_impl;

fn compute(ctx: *anyopaque) *NativeCompute {
    return @ptrCast(@alignCast(ctx));
}

fn floats(ct: CT) ![]const f32 {
    try native_compute.prepareDataRead(ct);
    return native_compute.getDataChecked(ct);
}

fn elementCount(ct: CT) ?usize {
    const buf = native_compute.toBuf(ct);
    if (buf.source_tensor) |source| {
        var count: usize = 1;
        for (source.shape) |dim| {
            if (dim < 0) return null;
            count = std.math.mul(usize, count, @intCast(dim)) catch return null;
        }
        return count;
    }
    return null;
}

/// The i32 payload of a boundary integer tensor (`boundaryUpload` with
/// integer values).
fn ints(ct: CT) ![]align(1) const i32 {
    const buf = native_compute.toBuf(ct);
    const source = buf.source_tensor orelse return error.InvalidBoundaryDeviceShape;
    if (source.dtype != .i32) return error.InvalidBoundaryDeviceShape;
    return std.mem.bytesAsSlice(i32, source.data);
}

fn owned(self: *NativeCompute, values: []f32) !CT {
    const result = try self.makeOwnedBuf(values);
    errdefer native_compute.freeTensor(self, result);
    return self.withLogicalShape(result, &.{@intCast(values.len)});
}

fn shapeElements(shape: []const i32) !usize {
    if (shape.len == 0) return error.InvalidBoundaryDeviceShape;
    var count: usize = 1;
    for (shape) |dim| {
        if (dim <= 0) return error.InvalidBoundaryDeviceShape;
        count = try std.math.mul(usize, count, @intCast(dim));
    }
    return count;
}

pub fn boundaryUploadOp(ctx: *anyopaque, call: *const boundary.UploadCall) anyerror!CT {
    const count = try shapeElements(call.shape);
    if (call.float_values) |values| {
        if (call.integer_values != null or values.len != count) return error.InvalidBoundaryDeviceShape;
        return vt.fromFloat32Shape(ctx, values, call.shape);
    }
    const values = call.integer_values orelse return error.InvalidBoundaryDeviceShape;
    if (values.len != count) return error.InvalidBoundaryDeviceShape;
    return (try vt.fromInt32Shape.?(ctx, values, call.shape)) orelse error.InvalidBoundaryDeviceShape;
}

fn expectedElements(shape: []const i64) !usize {
    var count: usize = 1;
    for (shape) |dim| {
        if (dim <= 0) return error.InvalidGlinerBoundaryWeightShape;
        count = try std.math.mul(usize, count, @intCast(dim));
    }
    return count;
}

/// A checkpoint weight as an F32 boundary input: the model's own tensor,
/// read through its F32 view (no copy for a dense F32 weight).
fn f32Weight(ctx: *anyopaque, name: []const u8, shape: []const i64) !CT {
    const weight = try vt.getWeight(ctx, name);
    errdefer native_compute.freeTensor(compute(ctx), weight);
    if ((try floats(weight)).len != try expectedElements(shape)) return error.InvalidGlinerBoundaryWeightShape;
    return weight;
}

pub fn boundaryWeightOp(ctx: *anyopaque, call: *const boundary.WeightCall) anyerror!CT {
    return switch (call.source) {
        .checkpoint, .resident => f32Weight(ctx, call.name, call.shape),
        .derived => error.UnsupportedGlinerBoundaryDevice,
        .matrix => blk: {
            _ = try call.precision.byteLen(call.rows, call.columns);
            const weight = try vt.getWeight(ctx, call.name);
            errdefer native_compute.freeTensor(compute(ctx), weight);
            const self = compute(ctx);
            const shape = try vt.tensorShape.?(ctx, weight, self.allocator);
            defer self.allocator.free(shape);
            if (!std.mem.eql(i64, shape, &.{ @intCast(call.rows), @intCast(call.columns) })) return error.InvalidGlinerBoundaryWeightShape;
            break :blk weight;
        },
    };
}

pub fn boundaryActivationOp(ctx: *anyopaque, call: *const boundary.ActivationCall) anyerror!CT {
    const self = compute(ctx);
    const values = try vt.toFloat32(ctx, call.input, self.allocator);
    return owned(self, values);
}

pub fn boundaryDownloadOp(ctx: *anyopaque, tensor: CT, output: []f32) anyerror!void {
    _ = ctx;
    const values = try floats(tensor);
    if (values.len != output.len) return error.InvalidBoundaryDeviceShape;
    @memcpy(output, values);
}

pub fn boundaryLinearOp(ctx: *anyopaque, call: *const boundary.LinearCall) anyerror!CT {
    if (call.rows == 0 or call.in_dim == 0 or call.out_dim == 0) return error.InvalidBoundaryDeviceShape;
    if ((try floats(call.input)).len != try std.math.mul(usize, call.rows, call.in_dim)) return error.InvalidBoundaryDeviceShape;
    return vt.linear(ctx, call.input, call.weight, call.bias, call.rows, call.in_dim, call.out_dim);
}

/// The Q, K and V projections as one entry, on the native triple linear the
/// eager DeBERTa encoder uses.
pub fn boundaryQkvOp(ctx: *anyopaque, call: *const boundary.QkvCall) anyerror!boundary.PackedQkvResult {
    if ((try floats(call.input)).len != try std.math.mul(usize, call.rows, call.hidden)) return error.InvalidBoundaryDeviceShape;
    const result = try vt.linearTriple.?(ctx, call.input, call.query_weight, call.query_bias, call.key_weight, call.key_bias, call.value_weight, call.value_bias, call.rows, call.hidden, call.hidden);
    return .{ .query = result.first, .key = result.second, .value = result.third };
}

/// The encoder FFN with its residual norm as one entry: the first linear,
/// exact GELU, the second linear, the residual sum and the layer norm, the
/// native operations of the unfused sequence in its order. Its two
/// intermediates are freed inside the entry.
pub fn boundaryFusedFfnOp(ctx: *anyopaque, call: *const boundary.FusedFfnRequest) anyerror!CT {
    const self = compute(ctx);
    if ((try floats(call.input)).len != try std.math.mul(usize, call.rows, call.hidden)) return error.InvalidBoundaryDeviceShape;
    const first = try vt.linear(ctx, call.input, call.first_weight, call.first_bias, call.rows, call.hidden, call.intermediate);
    const activated = vt.geluExact.?(ctx, first);
    native_compute.freeTensor(self, first);
    const gelu = try activated;
    const second = vt.linear(ctx, gelu, call.second_weight, call.second_bias, call.rows, call.intermediate, call.hidden);
    native_compute.freeTensor(self, gelu);
    const projected = try second;
    const sum = vt.add(ctx, call.residual, projected);
    native_compute.freeTensor(self, projected);
    const residual = try sum;
    defer native_compute.freeTensor(self, residual);
    return vt.layerNorm(ctx, residual, call.norm_weight, call.norm_bias, call.hidden, call.eps);
}

pub fn boundaryFusedFfnAvailableOp(_: *anyopaque) bool {
    return true;
}

pub fn boundaryEmbeddingOp(ctx: *anyopaque, call: *const boundary.EmbeddingCall) anyerror!CT {
    if (call.ids.len == 0) return error.InvalidBoundaryDeviceShape;
    for (call.ids) |id| if (id < 0 or id >= call.vocabulary) return error.InvalidBoundaryRouting;
    return vt.embeddingLookup(ctx, call.weight, call.ids, call.ids.len, call.width);
}

/// DeBERTa disentangled attention over compact relative rows
/// (`ops/compact_relative_attention.zig`): the position scores are computed
/// once per relative row, not per offset.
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
    const output = try compact.forward(self.allocator, self.io, .{ .batch = call.batch, .sequence = call.sequence, .heads = call.heads, .head_dim = call.head_dim, .relative_rows = call.relative_rows }, input);
    return owned(self, output);
}

pub fn boundaryKernelOp(ctx: *anyopaque, call: *const boundary.KernelCall) anyerror!CT {
    const self = compute(ctx);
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
        // The encoder's element passes reuse the native operations of the
        // eager DeBERTa forward.
        .norm => return vt.layerNorm(ctx, kernel.inputs[0].?, kernel.inputs[1].?, kernel.inputs[2].?, kernel.dims[1], kernel.scalars[0]),
        .add => return vt.add(ctx, kernel.inputs[0].?, kernel.inputs[1].?),
        .gelu => return vt.geluExact.?(ctx, kernel.inputs[0].?),
        .cast_half => return boundaryActivationOp(ctx, &.{ .input = kernel.inputs[0].? }),
        else => {},
    }
    return owned(self, try host_kernels.run(self.allocator, self.io, kernel, layout, &float_inputs, &int_inputs));
}

const built_architectures = @import("../../../architectures/built.zig");

test {
    _ = compact;
    _ = host_kernels;
}

test "native boundary kernels follow the shared GPU element bodies" {
    try built_architectures.skipUnless(.gliner);
    const a = std.testing.allocator;
    var native = try @import("../../../plan/root.zig").TestBackend.init(a);
    defer native.deinit(a);
    const cb = &native.cb;
    try std.testing.expect(cb.hasBoundaryOps());
    const values = try cb.boundaryUpload(&.{ .float_values = &.{ 1, 2, 3, 4, 5, 6 }, .shape = &.{6} });
    defer cb.free(values);
    const rows = try cb.boundaryUpload(&.{ .integer_values = &.{ 2, -1, 0 }, .shape = &.{3} });
    defer cb.free(rows);
    // gather_i32: source_rows 3, dim 2, output rows 3; -1 is a zero row.
    const gathered = try cb.boundaryKernel(&.{ .kind = .gather_i32, .inputs = &.{ values, rows }, .dims = .{ 3, 2, 3, 0, 0, 0, 0, 0 } });
    defer cb.free(gathered);
    const got = try cb.toFloat32(gathered, a);
    defer a.free(got);
    try std.testing.expectEqualSlices(f32, &.{ 5, 6, 0, 0, 1, 2 }, got);
    // mask_rows: rows 3, width 2.
    const masked = try cb.boundaryKernel(&.{ .kind = .mask_rows, .inputs = &.{ values, rows }, .dims = .{ 3, 2, 0, 0, 0, 0, 0, 0 } });
    defer cb.free(masked);
    const masked_values = try cb.toFloat32(masked, a);
    defer a.free(masked_values);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4, 0, 0 }, masked_values);
    // content_prefix: B 1, L 3, D 2 with length 2.
    const lengths = try cb.boundaryUpload(&.{ .integer_values = &.{2}, .shape = &.{1} });
    defer cb.free(lengths);
    const prefix = try cb.boundaryKernel(&.{ .kind = .content_prefix, .inputs = &.{ values, lengths }, .dims = .{ 1, 3, 2, 0, 0, 0, 0, 0 } });
    defer cb.free(prefix);
    const prefix_values = try cb.toFloat32(prefix, a);
    defer a.free(prefix_values);
    try std.testing.expectEqualSlices(f32, &.{ 0, 0, 1, 2, 4, 6, 4, 6 }, prefix_values);
    try std.testing.expectError(error.InvalidBoundaryDeviceShape, cb.boundaryKernel(&.{ .kind = .mask_rows, .inputs = &.{ values, values }, .dims = .{ 3, 2, 0, 0, 0, 0, 0, 0 } }));
}
