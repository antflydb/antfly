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

//! GLiNER paths of `MetalCompute`.
//!
//! Only GLiNER-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `metal_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const build_options = @import("build_options");
const metal_runtime_mod = @import("../../../backends/metal_runtime.zig");
const native_compute_mod = @import("../../native_compute.zig");
const ops = @import("../../ops.zig");
const std = @import("std");
const tensor_mod = @import("../../../backends/tensor.zig");
const metal_compute_mod = @import("../../metal_compute.zig");
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = metal_compute_mod.CT;
const MetalTensor = metal_compute_mod.MetalTensor;
const NativeWeightStore = metal_compute_mod.NativeWeightStore;
const addLegacyGlinerMpsTestWeight = metal_compute_mod.addLegacyGlinerMpsTestWeight;
const auditDeviceTensor = metal_compute_mod.auditDeviceTensor;
const deinitPrefetchQueue = metal_compute_mod.deinitPrefetchQueue;
const deinitSharedNativeProvider = metal_compute_mod.deinitSharedNativeProvider;
const enableGlinerResidentHead = metal_compute_mod.enableGlinerResidentHead;
const initPrefetchQueue = metal_compute_mod.initPrefetchQueue;
const legacyGlinerMpsLinearOracle = metal_compute_mod.legacyGlinerMpsLinearOracle;
const metal_tensor_mod = metal_compute_mod.metal_tensor_mod;
const testMetalWeightStoreInit = metal_compute_mod.testMetalWeightStoreInit;
const boundaryFloatDevice = MetalCompute.boundaryFloatDevice;
const freeOp = MetalCompute.freeOp;
const getWeightOp = MetalCompute.getWeightOp;
const linearOp = MetalCompute.linearOp;
const metal_runtime = MetalCompute.metal_runtime;
const nextBoundaryScopeGeneration = MetalCompute.nextBoundaryScopeGeneration;
const takeRowsOp = MetalCompute.takeRowsOp;
const toFloat32Op = MetalCompute.toFloat32Op;

pub fn glinerBoundaryPackedQkvOp(ctx: *anyopaque, request: *const ops.gliner_boundary_device.PackedQkvRequest) anyerror!ops.gliner_boundary_device.PackedQkvResult {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!self.provider_impl.hasDecoderRuntime()) return error.UnsupportedGlinerBoundaryPackedQkv;
    errdefer self.boundaryCancelOwnedScope() catch {};
    try metal_runtime.requireGlinerBoundaryReady(self.provider_impl.raw_decode_runtime);
    if (request.rows == 0 or request.hidden == 0 or request.rows > std.math.maxInt(i32) or request.hidden > std.math.maxInt(i32))
        return error.InvalidBoundaryDeviceShape;
    const packed_hidden = try std.math.mul(usize, 3, request.hidden);
    if (packed_hidden > std.math.maxInt(i32)) return error.InvalidBoundaryDeviceShape;
    const elements = try std.math.mul(usize, request.rows, request.hidden);
    const packed_elements = try std.math.mul(usize, elements, 3);
    try self.boundaryEnsureWorkspaceElementsRoom(packed_elements);
    try self.boundaryPreparePackedQkv(request);

    const input = try boundaryFloatDevice(request.input);
    const packed_weight = try boundaryFloatDevice(request.packed_weight);
    var biases: [3]MetalTensor = undefined;
    for (request.biases, 0..) |bias, index| biases[index] = try boundaryFloatDevice(bias);
    if (input.elemCount() != try std.math.mul(usize, request.rows, request.hidden) or
        packed_weight.elemCount() != try std.math.mul(usize, try std.math.mul(usize, 3, request.hidden), request.hidden))
        return error.InvalidBoundaryDeviceShape;
    for (biases) |bias| if (bias.elemCount() != request.hidden) return error.InvalidBoundaryDeviceShape;

    var scratch = try self.boundaryWorkspaceProduct(packed_elements, request.rows, packed_hidden);
    defer self.retireTemporaryWorkspaceValue(&scratch);
    const runtime = self.provider_impl.raw_decode_runtime orelse return error.UnsupportedGlinerBoundaryPackedQkv;
    const shape = [_]i32{ @intCast(request.rows), @intCast(request.hidden) };
    var outputs: [3]MetalTensor = undefined;
    var initialized: usize = 0;
    var moved: [3]bool = @splat(false);
    defer for (outputs[0..initialized], 0..) |*output, index| if (!moved[index]) output.deinit();
    for (&outputs) |*output| {
        output.* = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, try std.math.mul(usize, elements, 4), .private, &shape);
        initialized += 1;
    }
    if (!try metal_runtime.decoderRuntimeGlinerBoundaryPackedQkvDeviceInto(
        self.provider_impl,
        input,
        packed_weight,
        biases,
        scratch,
        outputs,
        request.rows,
        request.hidden,
    )) return error.UnsupportedGlinerBoundaryPackedQkv;

    const query = try self.boundaryOwnedTensor(outputs[0]);
    moved[0] = true;
    errdefer freeOp(ctx, query);
    const key = try self.boundaryOwnedTensor(outputs[1]);
    moved[1] = true;
    errdefer freeOp(ctx, key);
    const value = try self.boundaryOwnedTensor(outputs[2]);
    moved[2] = true;
    self.boundary_scope.stats.workspace_products +|= 1;
    self.boundary_scope.stats.workspace_product_bytes +|= @intCast(packed_elements * 4);
    self.boundary_scope.stats.dispatches +|= 3;
    return .{ .query = query, .key = key, .value = value };
}

pub fn glinerBoundaryFusedFfnOp(ctx: *anyopaque, request: *const ops.gliner_boundary_device.FusedFfnRequest) anyerror!CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!self.provider_impl.hasDecoderRuntime()) return error.UnsupportedGlinerBoundaryFusedFfn;
    errdefer self.boundaryCancelOwnedScope() catch {};
    try metal_runtime.requireGlinerBoundaryReady(self.provider_impl.raw_decode_runtime);
    if (request.rows == 0 or request.hidden == 0 or request.intermediate < request.hidden or
        request.rows > std.math.maxInt(i32) or request.hidden > std.math.maxInt(i32) or request.intermediate > std.math.maxInt(i32) or
        !std.math.isFinite(request.eps) or request.eps <= 0) return error.InvalidBoundaryDeviceShape;
    const hidden_elements = try std.math.mul(usize, request.rows, request.hidden);
    const intermediate_elements = try std.math.mul(usize, request.rows, request.intermediate);
    try self.boundaryEnsureWorkspaceSequenceRoom(&.{ intermediate_elements, hidden_elements });

    const inputs = [_]?CT{ request.input, request.residual, request.first_weight, request.first_bias, request.second_weight, request.second_bias, request.norm_weight, request.norm_bias, null, null };
    var additional: [ops.gliner_boundary_device.max_inputs]?MetalTensor = @splat(null);
    var additional_count: usize = 0;
    var new_bytes = try std.math.mul(usize, hidden_elements, 4);
    for (inputs) |maybe_input| {
        const input_ct = maybe_input orelse continue;
        const tensor = (try self.boundaryScopeInput(input_ct)) orelse continue;
        if (self.boundaryScopeContains(tensor)) continue;
        var duplicate = false;
        for (additional[0..additional_count]) |held| if (held.?.device.?.ref == tensor.device.?.ref) {
            duplicate = true;
            break;
        };
        if (duplicate) continue;
        new_bytes = try std.math.add(usize, new_bytes, tensor.device.?.ref.byte_len);
        additional[additional_count] = tensor;
        additional_count += 1;
    }
    if (additional_count + 3 > self.boundary_scope_buffers.capacity - self.boundary_scope_buffers.items.len)
        return error.ResourceLimitExceeded;
    try self.boundary_scope.reserve(new_bytes, 5);
    for (additional[0..additional_count]) |tensor| self.boundary_scope_buffers.appendAssumeCapacity(try tensor.?.retainedCopy());

    const input = try boundaryFloatDevice(request.input);
    const residual = try boundaryFloatDevice(request.residual);
    const first_weight = try boundaryFloatDevice(request.first_weight);
    const first_bias = try boundaryFloatDevice(request.first_bias);
    const second_weight = try boundaryFloatDevice(request.second_weight);
    const second_bias = try boundaryFloatDevice(request.second_bias);
    const norm_weight = try boundaryFloatDevice(request.norm_weight);
    const norm_bias = try boundaryFloatDevice(request.norm_bias);
    if (input.elemCount() != hidden_elements or residual.elemCount() != hidden_elements or
        first_weight.elemCount() != try std.math.mul(usize, request.intermediate, request.hidden) or first_bias.elemCount() != request.intermediate or
        second_weight.elemCount() != try std.math.mul(usize, request.hidden, request.intermediate) or second_bias.elemCount() != request.hidden or
        norm_weight.elemCount() != request.hidden or norm_bias.elemCount() != request.hidden) return error.InvalidBoundaryDeviceShape;

    var first_product = try self.boundaryWorkspaceProduct(intermediate_elements, request.rows, request.intermediate);
    defer self.retireTemporaryWorkspaceValue(&first_product);
    var second_product = try self.boundaryWorkspaceProduct(hidden_elements, request.rows, request.hidden);
    defer self.retireTemporaryWorkspaceValue(&second_product);
    const runtime = self.provider_impl.raw_decode_runtime orelse return error.UnsupportedGlinerBoundaryFusedFfn;
    const shape = [_]i32{ @intCast(request.rows), @intCast(request.hidden) };
    var output = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, try std.math.mul(usize, hidden_elements, 4), .private, &shape);
    var output_moved = false;
    defer if (!output_moved) output.deinit();
    if (!try metal_runtime.decoderRuntimeGlinerBoundaryFusedFfnDeviceInto(self.provider_impl, .{
        .input = input,
        .residual = residual,
        .first_weight = first_weight,
        .first_bias = first_bias,
        .second_weight = second_weight,
        .second_bias = second_bias,
        .norm_weight = norm_weight,
        .norm_bias = norm_bias,
        .first_product = first_product,
        .second_product = second_product,
        .output = output,
        .rows = request.rows,
        .hidden = request.hidden,
        .intermediate = request.intermediate,
        .eps = request.eps,
    })) return error.UnsupportedGlinerBoundaryFusedFfn;
    const result = try self.boundaryOwnedTensor(output);
    output_moved = true;
    self.boundary_scope.stats.fused_ffn_calls +|= 1;
    self.boundary_scope.stats.workspace_products +|= 2;
    self.boundary_scope.stats.workspace_product_bytes +|= @intCast(try std.math.mul(usize, try std.math.add(usize, intermediate_elements, hidden_elements), 4));
    self.boundary_scope.stats.dispatches +|= 5;
    return result;
}

/// `glinerBoundaryPackedQkvOp` as a planned entry (`boundaryPackedQkv`): the
/// same program, its packed product in request-local scratch instead of a
/// scope's workspace, encoded into the frame the plan's segment has open.
pub fn boundaryPackedQkvOp(ctx: *anyopaque, call: *const ops.gliner_boundary_device.PackedQkvCall) anyerror!ops.gliner_boundary_device.PackedQkvResult {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!self.provider_impl.hasDecoderRuntime()) return error.UnsupportedGlinerBoundaryPackedQkv;
    if (self.boundary_scope.stats.active) return error.GlinerBoundaryExternalFrame;
    try metal_runtime.requireGlinerBoundaryReady(self.provider_impl.raw_decode_runtime);
    if (call.rows == 0 or call.hidden == 0 or call.rows > std.math.maxInt(i32) or call.hidden > std.math.maxInt(i32))
        return error.InvalidBoundaryDeviceShape;
    const packed_hidden = try std.math.mul(usize, 3, call.hidden);
    if (packed_hidden > std.math.maxInt(i32)) return error.InvalidBoundaryDeviceShape;
    const elements = try std.math.mul(usize, call.rows, call.hidden);
    const packed_elements = try std.math.mul(usize, elements, 3);
    const input = try boundaryFloatDevice(call.input);
    const packed_weight = try boundaryFloatDevice(call.packed_weight);
    const biases = [3]MetalTensor{ try boundaryFloatDevice(call.query_bias), try boundaryFloatDevice(call.key_bias), try boundaryFloatDevice(call.value_bias) };
    if (input.elemCount() != elements or packed_weight.elemCount() != try std.math.mul(usize, packed_hidden, call.hidden))
        return error.InvalidBoundaryDeviceShape;
    for (biases) |bias| if (bias.elemCount() != call.hidden) return error.InvalidBoundaryDeviceShape;
    const runtime = self.provider_impl.raw_decode_runtime orelse return error.UnsupportedGlinerBoundaryPackedQkv;
    var scratch = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, try std.math.mul(usize, packed_elements, 4), .private, &[_]i32{ @intCast(call.rows), @intCast(packed_hidden) });
    defer self.retireTemporaryWorkspaceValue(&scratch);
    const shape = [_]i32{ @intCast(call.rows), @intCast(call.hidden) };
    var outputs: [3]MetalTensor = undefined;
    var initialized: usize = 0;
    var moved: [3]bool = @splat(false);
    defer for (outputs[0..initialized], 0..) |*output, index| if (!moved[index]) output.deinit();
    for (&outputs) |*output| {
        output.* = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, try std.math.mul(usize, elements, 4), .private, &shape);
        initialized += 1;
    }
    if (!try metal_runtime.decoderRuntimeGlinerBoundaryPackedQkvDeviceInto(self.provider_impl, input, packed_weight, biases, scratch, outputs, call.rows, call.hidden))
        return error.UnsupportedGlinerBoundaryPackedQkv;
    const query = try self.boundaryOwnedTensor(outputs[0]);
    moved[0] = true;
    errdefer freeOp(ctx, query);
    const key = try self.boundaryOwnedTensor(outputs[1]);
    moved[1] = true;
    errdefer freeOp(ctx, key);
    const value = try self.boundaryOwnedTensor(outputs[2]);
    moved[2] = true;
    return .{ .query = query, .key = key, .value = value };
}

/// `glinerBoundaryFusedFfnOp` as a planned entry (`boundaryFusedFfn`), its
/// two products in request-local scratch.
pub fn boundaryFusedFfnOp(ctx: *anyopaque, request: *const ops.gliner_boundary_device.FusedFfnRequest) anyerror!CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!self.provider_impl.hasDecoderRuntime()) return error.UnsupportedGlinerBoundaryFusedFfn;
    if (self.boundary_scope.stats.active) return error.GlinerBoundaryExternalFrame;
    try metal_runtime.requireGlinerBoundaryReady(self.provider_impl.raw_decode_runtime);
    if (request.rows == 0 or request.hidden == 0 or request.intermediate < request.hidden or
        request.rows > std.math.maxInt(i32) or request.hidden > std.math.maxInt(i32) or request.intermediate > std.math.maxInt(i32) or
        !std.math.isFinite(request.eps) or request.eps <= 0) return error.InvalidBoundaryDeviceShape;
    const hidden_elements = try std.math.mul(usize, request.rows, request.hidden);
    const intermediate_elements = try std.math.mul(usize, request.rows, request.intermediate);
    const input = try boundaryFloatDevice(request.input);
    const residual = try boundaryFloatDevice(request.residual);
    const first_weight = try boundaryFloatDevice(request.first_weight);
    const first_bias = try boundaryFloatDevice(request.first_bias);
    const second_weight = try boundaryFloatDevice(request.second_weight);
    const second_bias = try boundaryFloatDevice(request.second_bias);
    const norm_weight = try boundaryFloatDevice(request.norm_weight);
    const norm_bias = try boundaryFloatDevice(request.norm_bias);
    if (input.elemCount() != hidden_elements or residual.elemCount() != hidden_elements or
        first_weight.elemCount() != try std.math.mul(usize, request.intermediate, request.hidden) or first_bias.elemCount() != request.intermediate or
        second_weight.elemCount() != try std.math.mul(usize, request.hidden, request.intermediate) or second_bias.elemCount() != request.hidden or
        norm_weight.elemCount() != request.hidden or norm_bias.elemCount() != request.hidden) return error.InvalidBoundaryDeviceShape;
    const runtime = self.provider_impl.raw_decode_runtime orelse return error.UnsupportedGlinerBoundaryFusedFfn;
    var first_product = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, try std.math.mul(usize, intermediate_elements, 4), .private, &[_]i32{ @intCast(request.rows), @intCast(request.intermediate) });
    defer self.retireTemporaryWorkspaceValue(&first_product);
    var second_product = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, try std.math.mul(usize, hidden_elements, 4), .private, &[_]i32{ @intCast(request.rows), @intCast(request.hidden) });
    defer self.retireTemporaryWorkspaceValue(&second_product);
    const shape = [_]i32{ @intCast(request.rows), @intCast(request.hidden) };
    var output = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, try std.math.mul(usize, hidden_elements, 4), .private, &shape);
    var output_moved = false;
    defer if (!output_moved) output.deinit();
    if (!try metal_runtime.decoderRuntimeGlinerBoundaryFusedFfnDeviceInto(self.provider_impl, .{
        .input = input,
        .residual = residual,
        .first_weight = first_weight,
        .first_bias = first_bias,
        .second_weight = second_weight,
        .second_bias = second_bias,
        .norm_weight = norm_weight,
        .norm_bias = norm_bias,
        .first_product = first_product,
        .second_product = second_product,
        .output = output,
        .rows = request.rows,
        .hidden = request.hidden,
        .intermediate = request.intermediate,
        .eps = request.eps,
    })) return error.UnsupportedGlinerBoundaryFusedFfn;
    const result = try self.boundaryOwnedTensor(output);
    output_moved = true;
    return result;
}

/// Copy each private tensor into a mapped landing buffer inside the open
/// scope frame. A tensor that cannot be staged keeps its ordinary download.
pub fn glinerBoundaryStageDownloadsOp(ctx: *anyopaque, tensors: []const CT) void {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!self.boundary_scope.stats.active) return;
    const runtime = self.provider_impl.raw_decode_runtime orelse return;
    if (!metal_runtime.hasActiveFrame(runtime) or metal_runtime.hasSubmittedFrame(runtime)) return;
    self.boundary_staged_download_count = 0;
    for (tensors) |ct| {
        const slot = self.boundary_staged_download_count;
        if (slot == self.boundary_staged_downloads.len) return;
        const source = MetalCompute.boundaryFloatDevice(ct) catch continue;
        const handle = source.deviceHandle() orelse continue;
        // Mapped storage is read in place once the frame finishes.
        if (metal_runtime.antfly_metal_buffer_contents(handle) != null) continue;
        const bytes = source.deviceByteLen();
        if (bytes == 0) continue;
        if (self.boundary_download_staging[slot] == null or self.boundary_download_staging[slot].?.deviceByteLen() < bytes) {
            const elements = std.math.cast(i32, bytes / @sizeOf(f32)) orelse continue;
            const grown = MetalTensor.deviceAllocateFresh(runtime, bytes, .shared, &.{elements}) catch continue;
            if (self.boundary_download_staging[slot]) |*staging| staging.deinit();
            self.boundary_download_staging[slot] = grown;
        }
        const staging = self.boundary_download_staging[slot].?.deviceHandle() orelse continue;
        if (metal_runtime.antfly_metal_buffer_copy(runtime, handle, source.deviceByteOffset(), staging, 0, bytes) != 0) continue;
        self.boundary_staged_downloads[slot] = .{ .handle = handle, .byte_offset = source.deviceByteOffset(), .byte_len = bytes };
        self.boundary_staged_download_count += 1;
    }
}

pub fn glinerBoundaryScopeOp(ctx: *anyopaque, request: *const ops.gliner_boundary_device.ScopeRequest) anyerror!ops.gliner_boundary_device.ScopeStats {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    switch (request.*) {
        .snapshot => {},
        .begin => |limits| {
            try limits.validate();
            try metal_runtime.requireGlinerBoundaryReady(self.provider_impl.raw_decode_runtime);
            if (self.boundary_scope.stats.active) return error.GlinerBoundaryScopeAlreadyActive;
            if (self.boundary_resident_preparation) return error.GlinerBoundaryPreparationRequiresSynchronousExecution;
            const runtime = self.provider_impl.raw_decode_runtime orelse return error.UnsupportedGlinerBoundaryScope;
            if (metal_runtime.hasActiveFrame(runtime) or metal_runtime.hasSubmittedFrame(runtime))
                return error.GlinerBoundaryExternalFrame;
            if (@sizeOf(MetalTensor) > 256) @compileError("boundary scope metadata reservation is too small");
            try self.boundary_scope_buffers.ensureTotalCapacityPrecise(self.allocator, try limits.maxBuffers());
            const generation = try nextBoundaryScopeGeneration();
            var next = self.boundary_scope;
            try next.begin(limits);
            next.stats.generation = generation;
            try metal_runtime.beginFrame(runtime);
            self.boundary_scope = next;
            // A staged copy describes a tensor as the previous scope left it.
            self.boundary_staged_download_count = 0;
        },
        .finish => |finish| {
            try self.boundary_scope.validateGeneration(finish.generation);
            try self.boundaryFinishOwnedScope();
        },
        .cancel => |cancel| {
            try self.boundary_scope.validateGeneration(cancel.generation);
            try self.boundaryCancelOwnedScope();
        },
    }
    return self.boundaryScopeSnapshot();
}

pub fn glinerWordEmbeddingsOp(ctx: *anyopaque, request: *const ops.GlinerWordEmbeddingsRequest) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!enableGlinerResidentHead()) return null;
    if (request.batch == 0 or request.seq_len == 0 or request.hidden_size == 0 or request.num_words == 0) return null;
    const token_count = try std.math.mul(usize, request.batch, request.seq_len);
    if (request.words_mask.len < token_count) return error.InvalidTensorShape;
    var hidden_mt = try self.ownedDeviceMetalTensorFromCt(request.hidden);
    defer self.retireTemporaryWorkspaceValue(&hidden_mt);
    if (!hidden_mt.isDevice()) return null;
    if (hidden_mt.elemCount() != try std.math.mul(usize, token_count, request.hidden_size)) return error.InvalidTensorShape;

    const mask_f32 = try self.allocator.alloc(f32, token_count);
    defer self.allocator.free(mask_f32);
    for (request.words_mask[0..token_count], 0..) |word_id, i| {
        mask_f32[i] = @floatFromInt(word_id);
    }
    const mask_shape = [_]i32{@intCast(token_count)};
    var mask_mt = try self.deviceTensorFromF32Slice(mask_f32, &mask_shape);
    defer self.retireTemporaryWorkspaceValue(&mask_mt);

    const out_shape = [_]i32{ @intCast(request.batch * request.num_words), @intCast(request.hidden_size) };
    const scope = self.beginActivePlannedComputeScopeIfPossible(.embedding, .embedding);
    defer self.endActivePlannedComputeScope(scope);
    if (try metal_runtime.decoderRuntimeGlinerWordEmbeddingsF32Device(
        self.provider_impl,
        hidden_mt,
        mask_mt,
        request.batch,
        request.seq_len,
        request.hidden_size,
        request.num_words,
        &out_shape,
    )) |tensor| {
        return self.takeTensor(tensor);
    }
    return null;
}

pub fn glinerLabelGruCombinedOp(ctx: *anyopaque, request: *const ops.GlinerLabelGruCombinedRequest) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!enableGlinerResidentHead()) return null;
    if (request.num_labels == 0 or request.hidden_size == 0) return null;
    var label_mt = try self.ownedDeviceMetalTensorFromCt(request.label_embeddings);
    defer self.retireTemporaryWorkspaceValue(&label_mt);
    if (!label_mt.isDevice()) return null;
    if (label_mt.elemCount() != try std.math.mul(usize, request.num_labels, request.hidden_size)) return error.InvalidTensorShape;

    const pos_w = try getWeightOp(ctx, "count_embed.pos_embedding.weight");
    defer freeOp(ctx, pos_w);
    const zeros = try self.allocator.alloc(u32, request.num_labels);
    defer self.allocator.free(zeros);
    @memset(zeros, 0);
    const pos_ct = (try takeRowsOp(ctx, &.{
        .input = pos_w,
        .row_ids = zeros,
        .rows = request.num_labels,
        .dim = request.hidden_size,
    })) orelse blk: {
        const pos_data = try toFloat32Op(ctx, pos_w, self.allocator);
        defer self.allocator.free(pos_data);
        if (pos_data.len < request.hidden_size) return error.InvalidTensorShape;
        const pos_broadcast = try self.allocator.alloc(f32, request.num_labels * request.hidden_size);
        defer self.allocator.free(pos_broadcast);
        for (0..request.num_labels) |i| {
            @memcpy(
                pos_broadcast[i * request.hidden_size ..][0..request.hidden_size],
                pos_data[0..request.hidden_size],
            );
        }
        const pos_shape = [_]i32{ @intCast(request.num_labels), @intCast(request.hidden_size) };
        var pos_mt = try self.deviceTensorFromF32Slice(pos_broadcast, &pos_shape);
        errdefer self.retireTemporaryWorkspaceValue(&pos_mt);
        break :blk try self.ctFromOwnedMetalTensor(pos_mt);
    };
    defer freeOp(ctx, pos_ct);

    const gate_dim = try std.math.mul(usize, request.hidden_size, 3);
    const w_ih = try getWeightOp(ctx, "count_embed.gru.weight_ih_l0");
    defer freeOp(ctx, w_ih);
    const b_ih = try getWeightOp(ctx, "count_embed.gru.bias_ih_l0");
    defer freeOp(ctx, b_ih);
    const gi_scope = self.beginActivePlannedComputeScopeIfPossible(.tail, .tail);
    defer self.endActivePlannedComputeScope(gi_scope);
    const gi = try linearOp(ctx, pos_ct, w_ih, b_ih, request.num_labels, request.hidden_size, gate_dim);
    defer freeOp(ctx, gi);

    const w_hh = try getWeightOp(ctx, "count_embed.gru.weight_hh_l0");
    defer freeOp(ctx, w_hh);
    const b_hh = try getWeightOp(ctx, "count_embed.gru.bias_hh_l0");
    defer freeOp(ctx, b_hh);
    const gh_scope = self.beginActivePlannedComputeScopeIfPossible(.tail, .tail);
    defer self.endActivePlannedComputeScope(gh_scope);
    const gh = try linearOp(ctx, request.label_embeddings, w_hh, b_hh, request.num_labels, request.hidden_size, gate_dim);
    defer freeOp(ctx, gh);

    var gi_mt = try self.ownedDeviceMetalTensorFromCt(gi);
    defer self.retireTemporaryWorkspaceValue(&gi_mt);
    var gh_mt = try self.ownedDeviceMetalTensorFromCt(gh);
    defer self.retireTemporaryWorkspaceValue(&gh_mt);
    if (!gi_mt.isDevice() or !gh_mt.isDevice()) return null;

    const out_shape = [_]i32{ @intCast(request.num_labels), @intCast(request.hidden_size) };
    const scope = self.beginActivePlannedComputeScopeIfPossible(.tail, .tail);
    defer self.endActivePlannedComputeScope(scope);
    if (try metal_runtime.decoderRuntimeGlinerGruCombineF32Device(
        self.provider_impl,
        label_mt,
        gi_mt,
        gh_mt,
        request.num_labels,
        request.hidden_size,
        request.add_residual,
        &out_shape,
    )) |tensor| {
        return self.takeTensor(tensor);
    }
    return null;
}

fn addNativeGlinerGruTestWeight(store: *NativeWeightStore, name: []const u8, values: []const f32, shape: []const i64) !void {
    const key = try store.allocator.dupe(u8, name);
    errdefer store.allocator.free(key);
    var tensor = try tensor_mod.Tensor.initFloat32(store.allocator, key, shape, values);
    errdefer tensor.deinit();
    try store.resident_weights.put(store.allocator, key, .{ .tensor = tensor });
}

test "metal_compute: GLiNER v1 position-zero GRU and projector stay resident and match native" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime_mod.metalDeviceAvailable()) return error.SkipZigTest;

    const a = std.testing.allocator;
    const H: usize = 2;
    const labels_count: usize = 2;
    var pos: [20 * H]f32 = @splat(0);
    var w_ih: [3 * H * H]f32 = @splat(0);
    var w_hh: [3 * H * H]f32 = @splat(0);
    // z ~= 0 makes h1 small even when h0 is large. Adding h0 and subtracting
    // it again would round both h1 components to zero at this magnitude.
    var b_ih = [_]f32{ 0, 0, -40, -40, 0.25541282, 0.54930615 };
    var b_hh: [3 * H]f32 = @splat(0);
    var projector0: [4 * H * 2 * H]f32 = @splat(0);
    var projector0_bias: [4 * H]f32 = @splat(0);
    var projector2: [H * 4 * H]f32 = @splat(0);
    var projector2_bias: [H]f32 = @splat(0);
    projector0[0 * 2 * H + 0] = 1;
    projector0[1 * 2 * H + 1] = 1;
    projector2[0 * 4 * H + 0] = 1;
    projector2[1 * 4 * H + 1] = 1;
    const labels = [_]f32{ 1.0e8, -1.0e8, -1.0e8, 1.0e8 };

    const Weight = struct {
        name: []const u8,
        values: []f32,
        shape: []const i64,
    };
    const weights = [_]Weight{
        .{ .name = "count_embed.pos_embedding.weight", .values = &pos, .shape = &.{ 20, H } },
        .{ .name = "count_embed.gru.weight_ih_l0", .values = &w_ih, .shape = &.{ 3 * H, H } },
        .{ .name = "count_embed.gru.weight_hh_l0", .values = &w_hh, .shape = &.{ 3 * H, H } },
        .{ .name = "count_embed.gru.bias_ih_l0", .values = &b_ih, .shape = &.{3 * H} },
        .{ .name = "count_embed.gru.bias_hh_l0", .values = &b_hh, .shape = &.{3 * H} },
        .{ .name = "count_embed.projector.0.weight", .values = &projector0, .shape = &.{ 4 * H, 2 * H } },
        .{ .name = "count_embed.projector.0.bias", .values = &projector0_bias, .shape = &.{4 * H} },
        .{ .name = "count_embed.projector.2.weight", .values = &projector2, .shape = &.{ H, 4 * H } },
        .{ .name = "count_embed.projector.2.bias", .values = &projector2_bias, .shape = &.{H} },
    };

    var native_store = NativeWeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer native_store.deinitOwned();
    for (weights) |weight| try addNativeGlinerGruTestWeight(&native_store, weight.name, weight.values, weight.shape);
    var native_compute = native_compute_mod.NativeCompute.init(a, &native_store, null);
    defer native_compute.deinit();
    var native_cb = native_compute.computeBackend();
    const native_labels = try native_cb.fromFloat32Shape(&labels, &.{ labels_count, H });
    defer native_cb.free(native_labels);
    const native_projected = try @import("../../../architectures/gliner_head.zig").countLstmV1AtStep(&native_cb, a, native_labels, labels_count, H, 0);
    defer native_cb.free(native_projected);
    const native_values = try native_cb.toFloat32(native_projected, a);
    defer a.free(native_values);

    var metal_store = testMetalWeightStoreInit(a);
    metal_store.prefer_f32_dense_tensors = true;
    defer {
        deinitSharedNativeProvider(&metal_store);
        metal_store.lazy_weights.deinit(a);
    }
    for (weights) |weight| try addLegacyGlinerMpsTestWeight(&metal_store, weight.name, weight.values, weight.shape);
    // Lazy weight lookups lock the store's prefetch queue; an uninstalled
    // queue is undefined memory and can hang depending on prior stack contents.
    initPrefetchQueue(&metal_store, a);
    defer deinitPrefetchQueue(&metal_store);
    var metal_compute = try MetalCompute.init(a, &metal_store, null);
    defer metal_compute.deinit();
    var metal_cb = metal_compute.computeBackend();
    const metal_labels = try auditDeviceTensor(&metal_compute, &metal_cb, &labels, &.{ labels_count, H });
    defer metal_cb.free(metal_labels);

    var audit: metal_tensor_mod.TransferAudit = .{};
    try metal_tensor_mod.beginTransferAudit(&audit);
    var audit_active = true;
    defer if (audit_active) metal_tensor_mod.endTransferAudit();
    const raw = (try metal_cb.glinerLabelGru(metal_labels, labels_count, H, false)) orelse return error.ExpectedMetalGlinerGru;
    defer metal_cb.free(raw);
    const residual = (try metal_cb.glinerLabelGruCombined(metal_labels, labels_count, H)) orelse return error.ExpectedMetalGlinerGru;
    defer metal_cb.free(residual);
    const metal_projected = try @import("../../../architectures/gliner_head.zig").countLstmV1AtStep(&metal_cb, a, metal_labels, labels_count, H, 0);
    defer metal_cb.free(metal_projected);
    metal_tensor_mod.endTransferAudit();
    audit_active = false;

    try std.testing.expect(MetalCompute.debugHasDeviceTensor(&metal_cb, raw));
    try std.testing.expect(MetalCompute.debugHasDeviceTensor(&metal_cb, residual));
    try std.testing.expect(MetalCompute.debugHasDeviceTensor(&metal_cb, metal_projected));
    try std.testing.expectEqual(@as(u64, 0), audit.download_bytes);
    try std.testing.expectEqual(@as(u64, 0), audit.download_calls);
    try std.testing.expectEqual(@as(u64, 0), audit.host_accesses);

    const raw_values = try metal_cb.toFloat32(raw, a);
    defer a.free(raw_values);
    const residual_values = try metal_cb.toFloat32(residual, a);
    defer a.free(residual_values);
    const metal_values = try metal_cb.toFloat32(metal_projected, a);
    defer a.free(metal_values);
    for (0..labels_count) |row| {
        for (0..H) |column| {
            const index = row * H + column;
            const n = std.math.tanh(b_ih[2 * H + column]);
            const z = 1.0 / (1.0 + @exp(-b_ih[H + column]));
            const expected_raw = (1.0 - z) * n + z * labels[index];
            try std.testing.expectApproxEqAbs(expected_raw, raw_values[index], 2e-5);
            try std.testing.expectApproxEqAbs(expected_raw + labels[index], residual_values[index], 1e-2);
            try std.testing.expect(@abs((residual_values[index] - labels[index]) - raw_values[index]) > 0.1);
            try std.testing.expectApproxEqAbs(native_values[index], metal_values[index], 2e-5);
        }
    }
}

fn exerciseLegacyGlinerMps(mode: enum { parity, allocation }) !void {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime_mod.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const dim = 64;
    var weights_a: [dim * dim]f32 = undefined;
    var weights_b: [dim * dim]f32 = undefined;
    var bias_a: [dim]f32 = undefined;
    var bias_b: [dim]f32 = undefined;
    for (&weights_a, &weights_b, 0..) |*wa, *wb, i| {
        wa.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 11) % 31)) - 15)) * 0.0037;
        wb.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 7) % 29)) - 14)) * 0.0043;
    }
    for (&bias_a, &bias_b, 0..) |*ba, *bb, i| {
        ba.* = @as(f32, @floatFromInt(i % 7)) * 0.013;
        bb.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 5)) - 2)) * 0.017;
    }
    const initial = metal_tensor_mod.memoryStatsSnapshot();
    {
        var store = testMetalWeightStoreInit(a);
        store.f32_weight_borrow = .immutable_model_values;
        store.prefer_immutable_gliner_f32_mps = true;
        defer store.lazy_weights.deinit(a);
        try addLegacyGlinerMpsTestWeight(&store, "a.weight", &weights_a, &.{ dim, dim });
        try addLegacyGlinerMpsTestWeight(&store, "b.weight", &weights_b, &.{ dim, dim });
        try addLegacyGlinerMpsTestWeight(&store, "a.bias", &bias_a, &.{dim});
        try addLegacyGlinerMpsTestWeight(&store, "b.bias", &bias_b, &.{dim});
        initPrefetchQueue(&store, a);
        defer deinitPrefetchQueue(&store);
        defer deinitSharedNativeProvider(&store);
        var compute = try MetalCompute.init(a, &store, null);
        defer compute.deinit();
        var cb = compute.computeBackend();
        const wa = try cb.getWeight("a.weight");
        defer cb.free(wa);
        const wb = try cb.getWeight("b.weight");
        defer cb.free(wb);
        const ba = try cb.getWeight("a.bias");
        defer cb.free(ba);
        const bb = try cb.getWeight("b.bias");
        defer cb.free(bb);
        const device_runtime = compute.provider_impl.raw_decode_runtime;

        if (mode == .allocation) {
            // Fail cache publication after preparing real device weights. A
            // slot without an owner must be rolled back before another request.
            const before_slot = metal_runtime_mod.runtimeMemorySnapshot(device_runtime);
            var failing_slot = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
            compute.allocator = failing_slot.allocator();
            defer compute.allocator = a;
            try std.testing.expectError(error.OutOfMemory, compute.ensureDynamicLinearSlot(wa, ba, dim, dim));
            compute.allocator = a;
            try std.testing.expect(failing_slot.has_induced_failure);
            try std.testing.expectEqual(@as(usize, 0), compute.dynamic_linear_slots.count());
            try std.testing.expectEqual(@as(u64, 0), metal_runtime_mod.runtimeMemorySnapshot(device_runtime).dense_linear_bytes);
            const slot = (try compute.ensureDynamicLinearSlot(wa, ba, dim, dim)) orelse return error.ExpectedMetalLinear;
            var device_info: metal_runtime_mod.MetalDeviceInfo = .{};
            try std.testing.expectEqual(@as(c_int, 0), metal_runtime_mod.antfly_metal_device_info_get(&device_info));
            const after_slot = metal_runtime_mod.runtimeMemorySnapshot(device_runtime);
            const slot_bytes = (dim * dim + dim) * @sizeOf(f32);
            try std.testing.expectEqual(before_slot.shared_bytes + @as(u64, if (device_info.has_unified_memory != 0) slot_bytes else 0), after_slot.shared_bytes);
            try std.testing.expectEqual(before_slot.private_bytes + @as(u64, if (device_info.has_unified_memory != 0) 0 else slot_bytes), after_slot.private_bytes);

            // The production immutable-pair policy also covers gamma/beta.
            // Failed dynamic-map publication must release both device and
            // host fallback copies before a successful retry claims the slot.
            var failing_norm_slot = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
            compute.allocator = failing_norm_slot.allocator();
            try std.testing.expectError(error.OutOfMemory, compute.ensureDynamicLayerNormSlot(ba, bb, dim));
            compute.allocator = a;
            try std.testing.expect(failing_norm_slot.has_induced_failure);
            try std.testing.expectEqual(@as(usize, 0), compute.dynamic_layer_norm_slots.count());
            try std.testing.expectEqual(after_slot.norm_bytes, metal_runtime_mod.runtimeMemorySnapshot(device_runtime).norm_bytes);
            for (compute.provider_impl.raw_layer_norm_slots_prepared) |prepared| try std.testing.expect(!prepared);
            for (compute.provider_impl.raw_layer_norm_slot_weights) |weight| try std.testing.expect(weight == null);
            for (compute.provider_impl.raw_layer_norm_slot_biases) |bias| try std.testing.expect(bias == null);
            const norm_slot = (try compute.ensureDynamicLayerNormSlot(ba, bb, dim)) orelse return error.ExpectedMetalLayerNorm;
            const after_norm_slot = metal_runtime_mod.runtimeMemorySnapshot(device_runtime);
            const norm_slot_bytes = 2 * dim * @sizeOf(f32);
            try std.testing.expectEqual(after_slot.norm_bytes + norm_slot_bytes, after_norm_slot.norm_bytes);
            try std.testing.expectEqual(after_slot.shared_bytes + @as(u64, if (device_info.has_unified_memory != 0) norm_slot_bytes else 0), after_norm_slot.shared_bytes);
            try std.testing.expectEqual(after_slot.private_bytes + @as(u64, if (device_info.has_unified_memory != 0) 0 else norm_slot_bytes), after_norm_slot.private_bytes);
            const input = try auditDeviceTensor(&compute, &cb, &(@as([(3 * dim)]f32, @splat(0.25))), &.{ 3, dim });
            defer cb.free(input);
            const OutputKind = enum { linear, activation, layer_norm };
            for ([_]OutputKind{ .linear, .activation, .layer_norm }) |kind| {
                for (0..2) |fail_index| {
                    try std.testing.expect(try cb.decoderRuntimeBeginFrame());
                    defer cb.decoderRuntimeCancelFrame() catch {};
                    const before = metal_tensor_mod.memoryStatsSnapshot();
                    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_index });
                    compute.allocator = failing.allocator();
                    defer compute.allocator = a;
                    const result = switch (kind) {
                        .linear => MetalCompute.decoderRuntimeApplyLinearOp(&compute, &.{ .slot = slot, .input = input, .in_dim = dim, .out_dim = dim }),
                        .activation => MetalCompute.decoderRuntimeApplyActivationOp(&compute, &.{ .input = input, .kind = .relu, .dim = dim }),
                        .layer_norm => MetalCompute.decoderRuntimeApplyLayerNormOp(&compute, &.{ .slot = norm_slot, .input = input, .hidden_size = dim, .eps = 1e-5 }),
                    };
                    try std.testing.expectError(error.OutOfMemory, result);
                    compute.allocator = a;
                    try std.testing.expect(failing.has_induced_failure);
                    try cb.decoderRuntimeCancelFrame();
                    const after = metal_tensor_mod.memoryStatsSnapshot();
                    try std.testing.expectEqual(before.device_owned_buffers_created + 1, after.device_owned_buffers_created);
                    try std.testing.expectEqual(before.device_owned_live_bytes, after.device_owned_live_bytes);
                    try std.testing.expect(!metal_runtime_mod.hasActiveFrame(device_runtime));
                    try std.testing.expect(!metal_runtime_mod.hasSubmittedFrame(device_runtime));
                }
            }
            const retried = try cb.linear(input, wa, ba, 3, dim, dim);
            defer cb.free(retried);
            try std.testing.expect(MetalCompute.debugHasDeviceTensor(&cb, retried));
        } else {
            // Reuse the same immutable slots across row-count changes, then
            // exercise standalone pairs as well as the framed packed path.
            const cases = [_]struct { rows: usize, framed: bool }{
                .{ .rows = 3, .framed = true },
                .{ .rows = 17, .framed = true },
                .{ .rows = 3, .framed = false },
            };
            for ([_]metal_compute_mod.TestF32LinearRoute{ .encoder_tile, .vendor_matrix }) |route| for (cases) |case| {
                const route_env = try route.apply();
                defer route_env.restore();
                const values = try a.alloc(f32, case.rows * dim);
                defer a.free(values);
                for (values, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 13) % 37)) - 18)) * 0.071;
                const input = try auditDeviceTensor(&compute, &cb, values, &.{ @intCast(case.rows), dim });
                defer cb.free(input);
                const before_transfer = metal_tensor_mod.memoryStatsSnapshot();
                const before_dispatch = metal_runtime_mod.runtimeMemorySnapshot(device_runtime);
                if (case.framed) try std.testing.expect(try cb.decoderRuntimeBeginFrame());
                defer cb.decoderRuntimeCancelFrame() catch {};
                try std.testing.expectEqual(@as(?CT, null), try cb.denseMlp2(&.{
                    .input = input,
                    .first_weight = wa,
                    .first_bias = ba,
                    .second_weight = wb,
                    .second_bias = bb,
                    .rows = case.rows,
                    .in_dim = dim,
                    .hidden_dim = dim,
                    .out_dim = dim,
                }));
                const first = try cb.linear(input, wa, ba, case.rows, dim, dim);
                defer cb.free(first);
                const activated = try cb.relu(first);
                defer cb.free(activated);
                const mlp = try cb.linear(activated, wb, bb, case.rows, dim, dim);
                defer cb.free(mlp);
                const pair = try cb.linearPairRelu(input, wa, ba, wb, bb, case.rows, dim, dim);
                defer cb.free(pair.first);
                defer cb.free(pair.second);
                const second_pair = try cb.linearPairInputs(pair.first, pair.second, wa, ba, wb, bb, case.rows, dim, dim);
                defer cb.free(second_pair.first);
                defer cb.free(second_pair.second);
                if (case.framed) try cb.decoderRuntimeSubmitAndWaitFrame();
                const after_dispatch = metal_runtime_mod.runtimeMemorySnapshot(device_runtime);
                const after_transfer = metal_tensor_mod.memoryStatsSnapshot();
                try std.testing.expectEqual(before_transfer.host_mirror_download_bytes, after_transfer.host_mirror_download_bytes);
                try std.testing.expectEqual(before_transfer.to_host_device_calls, after_transfer.to_host_device_calls);
                if (case.framed) {
                    // From 16 rows the encoder tile takes every projection
                    // but the packed pair, which stays one vendor product.
                    const vendor_calls: u64 = if (case.rows >= 16 and route == .encoder_tile) 1 else 5;
                    try std.testing.expectEqual(before_dispatch.mps_dense_linear_active_frame_calls + vendor_calls, after_dispatch.mps_dense_linear_active_frame_calls);
                    try std.testing.expectEqual(before_dispatch.mps_dense_linear_standalone_calls, after_dispatch.mps_dense_linear_standalone_calls);
                } else {
                    try std.testing.expectEqual(before_dispatch.mps_dense_linear_standalone_calls + 6, after_dispatch.mps_dense_linear_standalone_calls);
                }
                try std.testing.expectEqual(@as(usize, 2), compute.dynamic_linear_slots.count());
                try std.testing.expectEqual(@as(u64, 2 * dim * dim * @sizeOf(f32)), after_dispatch.dense_linear_f32_weight_bytes);
                try std.testing.expectEqual(@as(u64, 0), after_dispatch.dense_linear_f16_weight_bytes);
                try std.testing.expectEqual(@as(u64, 0), after_dispatch.dense_linear_bf16_weight_bytes);
                const first_a = try legacyGlinerMpsLinearOracle(a, values, &weights_a, &bias_a, true);
                defer a.free(first_a);
                const first_b = try legacyGlinerMpsLinearOracle(a, values, &weights_b, &bias_b, true);
                defer a.free(first_b);
                const mlp_expected = try legacyGlinerMpsLinearOracle(a, first_a, &weights_b, &bias_b, false);
                defer a.free(mlp_expected);
                const a_expected = try legacyGlinerMpsLinearOracle(a, first_a, &weights_a, &bias_a, false);
                defer a.free(a_expected);
                const b_expected = try legacyGlinerMpsLinearOracle(a, first_b, &weights_b, &bias_b, false);
                defer a.free(b_expected);
                for ([_]CT{ mlp, second_pair.first, second_pair.second }, [_][]const f32{ mlp_expected, a_expected, b_expected }) |output, expected| {
                    try std.testing.expect(MetalCompute.debugHasDeviceTensor(&cb, output));
                    const actual = try cb.toFloat32(output, a);
                    defer a.free(actual);
                    for (expected, actual) |want, got| try std.testing.expectApproxEqAbs(want, got, 2e-5);
                }
            };
        }
    }
    try std.testing.expectEqual(initial.device_owned_live_bytes, metal_tensor_mod.memoryStatsSnapshot().device_owned_live_bytes);
}

test "metal_compute: legacy immutable F32 MPS pair and MLP dispatch stays resident across geometry changes" {
    try exerciseLegacyGlinerMps(.parity);
}

test "metal_compute: legacy immutable F32 MPS allocation failures retire slots and outputs" {
    try exerciseLegacyGlinerMps(.allocation);
}
