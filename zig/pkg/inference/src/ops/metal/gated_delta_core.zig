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

//! Gated DeltaNet linear-attention core of `MetalCompute`, shared by Qwen3.5 and LightOnOCR's text decoder.
//!
//! The recurrence is model-independent; callers pass typed layer state and
//! request metadata. The rest of the backend stays in `metal_compute.zig`.

const build_options = @import("build_options");
const metal_command_planner = @import("../../graph/metal_command_planner.zig");
const metal_runtime_mod = @import("../../backends/metal_runtime.zig");
const ops = @import("../ops.zig");
const std = @import("std");
const metal_compute_mod = @import("../metal_compute.zig");
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = metal_compute_mod.CT;
const MetalTensor = metal_compute_mod.MetalTensor;
const MetalRecurrentState = metal_compute_mod.MetalRecurrentState;
const testMetalWeightStoreInit = metal_compute_mod.testMetalWeightStoreInit;
const metal_runtime = MetalCompute.metal_runtime;
const toBuf = MetalCompute.toBuf;

/// Compute-owned immutable handles stay alive until deinitWeightCaches.
/// Retain that identity, never an address of a transient or mutable tensor.
pub fn gatedDeltaSideWeight(self: *MetalCompute, cb: *const ops.ComputeBackend, input: CT) !MetalTensor {
    const source = toBuf(input);
    const key = @intFromPtr(source);
    const cacheable = self.lighton_shared_core_weights_enabled and source.weight_handle_compute_owned and !source.mutable_state;
    if (cacheable) if (self.lighton_shared_core_weights.getPtr(key)) |cached| {
        self.lighton_shared_core_weight_hits += 1;
        return cached.retainedCopy();
    };
    const host = try cb.toFloat32(input, self.allocator);
    defer self.allocator.free(host);
    const raw = self.provider_impl.raw_decode_runtime orelse return error.RuntimeUnavailable;
    var device = try MetalTensor.deviceAllocateFreshWithAllocator(self.allocator, @ptrCast(raw), host.len * 4, .private, &.{@intCast(host.len)});
    errdefer self.retireTemporaryWorkspaceValue(&device);
    try device.uploadBytes(std.mem.sliceAsBytes(host));
    // The shared context separately owns an 8 MiB device envelope and
    // 1 MiB host envelope for this cache. Keep each page's original
    // reservations intact; an uncached side weight retains its old owner.
    if (cacheable and self.lighton_shared_core_weights.count() < 128) {
        const bytes = metal_runtime_mod.antfly_metal_buffer_allocated_size(device.deviceHandle());
        if (bytes != 0 and bytes <= 8 * 1024 * 1024 - self.lighton_shared_core_weight_bytes) {
            try self.lighton_shared_core_weights.ensureUnusedCapacity(self.allocator, 1);
            var retained = try device.retainedCopy();
            errdefer self.retireTemporaryWorkspaceValue(&retained);
            self.lighton_shared_core_weights.putAssumeCapacityNoClobber(key, retained);
            self.lighton_shared_core_weight_bytes += bytes;
            self.lighton_shared_core_weight_misses += 1;
        }
    }
    return device;
}

/// The qualified 128-channel DeltaNet core has no host readbacks. Each
/// invocation owns scratch; only history and small weights survive it.
pub fn gatedDeltaLinearCore(cb: *const ops.ComputeBackend, state: *MetalRecurrentState, request: anytype) !?CT {
    if (!cb.isDirect(.metal) or request.dim != 128 or request.value_dim != 128 or request.conv_kernel != 4 or request.eps != 1e-6) return null;
    if (request.seq_len == 0 or request.seq_len > std.math.maxInt(i32) or request.key_heads == 0 or request.key_heads > 64 or request.value_heads == 0 or request.value_heads > 64 or request.value_heads % request.key_heads != 0) return error.InvalidTensorShape;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    const raw = self.provider_impl.raw_decode_runtime orelse return error.RuntimeUnavailable;
    if (metal_runtime_mod.antfly_metal_decode_runtime_qwen35_core_available(raw) == 0) return null;
    const runtime: *anyopaque = @ptrCast(raw);
    const channels = (request.key_heads * 2 + request.value_heads) * request.dim;
    const value_width = request.value_heads * request.dim;
    if (state.key_heads != 0 and (state.key_heads != request.key_heads or state.value_heads != request.value_heads)) return error.InvalidTensorShape;
    // A decode continuation already owns its converted side weights. An
    // invocation without checkpoint handles may only borrow a complete
    // history on this runtime, before any allocation or state mutation.
    if (!@hasField(@TypeOf(request), "conv_weight")) {
        if (request.seq_len != 1 or !state.initialized or state.recurrent == null or
            state.conv[0] == null or state.conv[1] == null) return null;
        if (state.recurrent.?.device.?.ref.runtime != runtime) return error.InvalidTensorShape;
        for (state.weights) |weight| if (weight == null) return null;
    }
    state.key_heads = request.key_heads;
    state.value_heads = request.value_heads;
    // These buffers survive prefill and every subsequent decode frame.
    // Reusing an arbitrarily larger prefill temporary here pins its whole
    // allocation for the request, even when the state is only a few bytes.
    for (&state.conv) |*tensor| {
        if (tensor.* == null) tensor.* = try MetalTensor.deviceAllocateFreshWithAllocator(self.allocator, runtime, channels * request.conv_kernel * 4, .private, &.{ @intCast(channels), @intCast(request.conv_kernel) });
    }
    if (state.recurrent == null) state.recurrent = try MetalTensor.deviceAllocateFreshWithAllocator(self.allocator, runtime, request.value_heads * request.dim * request.dim * 4, .private, &.{ @intCast(request.value_heads), @intCast(request.dim), @intCast(request.dim) });
    if (@hasField(@TypeOf(request), "conv_weight")) {
        const weight_inputs = [_]CT{ request.conv_weight, request.a_log, request.dt_bias, request.norm_weight };
        for (weight_inputs, &state.weights) |input, *tensor| {
            if (tensor.* == null) tensor.* = try self.gatedDeltaSideWeight(cb, input);
        }
    }
    var mixed = try self.ownedDeviceMetalTensorFromCt(request.mixed);
    defer mixed.deinit();
    var z = try self.ownedDeviceMetalTensorFromCt(request.z);
    defer z.deinit();
    var beta = try self.ownedDeviceMetalTensorFromCt(request.beta);
    defer beta.deinit();
    var a = try self.ownedDeviceMetalTensorFromCt(request.a);
    defer a.deinit();
    // The three stage intermediates die together. Give them disjoint
    // 16-byte-aligned ranges in one frame allocation, as in packed decode.
    const gate_offset = request.seq_len * channels * @sizeOf(f32);
    const gate_width = std.mem.alignForward(usize, request.value_heads * 2, 4);
    const core_offset = gate_offset + request.seq_len * gate_width * @sizeOf(f32);
    const scratch_bytes = core_offset + request.seq_len * value_width * @sizeOf(f32);
    var scratch = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, scratch_bytes, .private, &.{ @intCast(request.seq_len), @intCast(channels + gate_width + value_width) });
    defer scratch.deinit();
    const destination = if (@hasField(@TypeOf(request), "destination")) request.destination else @as(?CT, null);
    var output = if (destination) |tensor| blk: {
        const buf = toBuf(tensor);
        const view = buf.metal_tensor orelse return error.UnsupportedTensorType;
        if (!view.isDevice() or view.dtype != .f32 or view.elemCount() != request.seq_len * value_width or
            view.device.?.ref.runtime != runtime) return error.InvalidTensorShape;
        break :blk try view.retainedView(0, view.deviceByteLen(), &.{ @intCast(request.seq_len), @intCast(value_width) });
    } else try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, request.seq_len * value_width * 4, .private, &.{ @intCast(request.seq_len), @intCast(value_width) });
    errdefer output.deinit();
    state.conv[1].?.invalidateHostMirror();
    state.recurrent.?.invalidateHostMirror();
    const tensors = [_]*const MetalTensor{ &mixed, &state.weights[0].?, &beta, &a, &state.weights[1].?, &state.weights[2].?, &state.conv[0].?, &state.conv[1].?, &state.recurrent.?, &scratch, &scratch, &scratch, &z, &state.weights[3].?, &output };
    var handles: [15]?*anyopaque = undefined;
    var offsets: [15]usize = undefined;
    for (tensors, &handles, &offsets) |tensor, *handle, *offset| {
        if (!tensor.isDevice() or tensor.dtype != .f32) return error.UnsupportedTensorType;
        handle.* = tensor.deviceHandle();
        offset.* = tensor.deviceByteOffset();
    }
    offsets[10] += gate_offset;
    offsets[11] += core_offset;
    const rc = metal_runtime_mod.antfly_metal_decode_runtime_qwen35_core_device(raw, &handles, &offsets, request.seq_len, request.key_heads, request.value_heads, request.dim, request.conv_kernel, @intFromBool(state.initialized));
    if (rc != 0) return error.Qwen35MetalCoreFailed;
    std.mem.swap(?MetalTensor, &state.conv[0], &state.conv[1]);
    state.initialized = true;
    return try self.ctFromOwnedMetalTensor(output);
}

/// `gatedDeltaStep` through the generated step kernel, which reads the
/// state slots and writes the other two directly.
fn tileStep(self: *MetalCompute, request: *const ops.GatedDeltaStepRequest, runtime: *anyopaque, conv_in: *MetalTensor, conv_out: *MetalTensor, recurrent_in: *MetalTensor, recurrent_out: *MetalTensor) !?CT {
    if (conv_in.deviceHandle() == conv_out.deviceHandle() and conv_in.deviceByteOffset() == conv_out.deviceByteOffset()) return error.InvalidTensorShape;
    if (recurrent_in.deviceHandle() == recurrent_out.deviceHandle() and recurrent_in.deviceByteOffset() == recurrent_out.deviceByteOffset()) return error.InvalidTensorShape;
    const cb = self.computeBackend();
    var weights: [4]MetalTensor = undefined;
    var weight_count: usize = 0;
    defer for (weights[0..weight_count]) |*weight| weight.deinit();
    for ([_]CT{ request.conv_weight, request.a_log, request.dt_bias, request.norm_weight }) |input| {
        weights[weight_count] = try stepSideWeight(self, &cb, input);
        weight_count += 1;
    }
    var inputs: [4]MetalTensor = undefined;
    var input_count: usize = 0;
    defer for (inputs[0..input_count]) |*input| input.deinit();
    for ([_]CT{ request.mixed, request.z, request.beta, request.a }) |input| {
        inputs[input_count] = try self.ownedDeviceMetalTensorFromCt(input);
        input_count += 1;
    }
    const value_width = request.value_heads * request.value_head_dim;
    var output = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, request.rows * value_width * 4, .private, &.{ @intCast(request.rows), @intCast(value_width) });
    errdefer output.deinit();
    conv_out.invalidateHostMirror();
    recurrent_out.invalidateHostMirror();
    const tensors = [_]*const MetalTensor{ &inputs[0], &inputs[1], &inputs[2], &inputs[3], &weights[0], &weights[1], &weights[2], &weights[3], conv_in, conv_out, recurrent_in, recurrent_out, &output };
    var handles: [13]?*anyopaque = undefined;
    var offsets: [13]usize = undefined;
    for (tensors, &handles, &offsets) |tensor, *handle, *offset| {
        if (!tensor.isDevice() or tensor.dtype != .f32) return error.UnsupportedTensorType;
        handle.* = tensor.deviceHandle();
        offset.* = tensor.deviceByteOffset();
    }
    const raw = self.provider_impl.raw_decode_runtime orelse return null;
    const rc = metal_runtime_mod.antfly_metal_decode_runtime_gated_delta_step(raw, &handles, &offsets, @intCast(request.rows), @intCast(request.key_heads), @intCast(request.value_heads), @intFromBool(request.head_map == .tiled), @intFromBool(request.gate == .sigmoid), request.eps);
    if (rc != 0) return error.GatedDeltaStepMetalFailed;
    return try self.ctFromOwnedMetalTensor(output);
}

/// Retained views of a prefilled layer's current conv history and recurrent
/// matrix: where a planned step's recurrent state is copied from and
/// written back to.
pub fn stateViews(cb: *const ops.ComputeBackend, state: *MetalRecurrentState) !?[2]CT {
    if (!cb.isDirect(.metal) or !state.initialized) return null;
    const conv = if (state.conv[0]) |*tensor| tensor else return null;
    const recurrent = if (state.recurrent) |*tensor| tensor else return null;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    const conv_ct = try self.ctFromOwnedMetalTensor(try conv.retainedCopy());
    errdefer cb.free(conv_ct);
    const recurrent_ct = try self.ctFromOwnedMetalTensor(try recurrent.retainedCopy());
    return .{ conv_ct, recurrent_ct };
}

/// A side weight as an f32 device tensor. A model weight's copy is kept by
/// its immutable value identity: reading it back every step would wait on
/// the frame in flight, which stops planned steps from running ahead.
fn stepSideWeight(self: *MetalCompute, cb: *const ops.ComputeBackend, input: CT) !MetalTensor {
    const source = toBuf(input);
    if (source.mutable_state or source.owned) return self.gatedDeltaSideWeight(cb, input);
    const entry = source.lazy_entry orelse return self.gatedDeltaSideWeight(cb, input);
    const identity = MetalCompute.immutableModelValueIdentity(entry);
    if (self.gated_delta_step_weights.getPtr(identity)) |cached| return cached.retainedCopy();
    var device = try self.gatedDeltaSideWeight(cb, input);
    errdefer device.deinit();
    try self.gated_delta_step_weights.ensureUnusedCapacity(self.allocator, 1);
    self.gated_delta_step_weights.putAssumeCapacityNoClobber(identity, try device.retainedCopy());
    return device;
}

/// `ComputeBackend.gatedDeltaStep` over caller-owned state tensors. The core
/// reads one conv history and writes the next, as in eager decode; it
/// advances the recurrent matrix in place, so a distinct `recurrent_out`
/// starts as a copy of `recurrent_in`.
pub fn gatedDeltaStepOp(ctx: *anyopaque, request: *const ops.GatedDeltaStepRequest) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    // The generated step (lib/tile gated_delta_step) serves every head map
    // and gate; the qualified core, grouped heads with a SiLU gate.
    const tile = request.head_map != .grouped or request.gate != .silu or
        @import("antfly_platform").env.getenvBool("ANTFLY_METAL_GATED_DELTA_TILE");
    if (request.key_head_dim != 128 or request.value_head_dim != 128 or request.kernel != 4) return null;
    if (!tile and request.eps != 1e-6) return null;
    if (request.rows == 0 or request.rows > std.math.maxInt(i32) or request.key_heads == 0 or request.key_heads > 64 or
        request.value_heads == 0 or request.value_heads > 64 or request.value_heads % request.key_heads != 0) return null;
    const raw = self.provider_impl.raw_decode_runtime orelse return null;
    if (metal_runtime_mod.antfly_metal_decode_runtime_qwen35_core_available(raw) == 0) return null;
    const runtime: *anyopaque = @ptrCast(raw);
    const dim = request.key_head_dim;
    const channels = (request.key_heads * 2 + request.value_heads) * dim;
    const value_width = request.value_heads * dim;
    const conv_in = if (toBuf(request.conv_in).metal_tensor) |*tensor| tensor else return null;
    const conv_out = if (toBuf(request.conv_out).metal_tensor) |*tensor| tensor else return null;
    const recurrent_in = if (toBuf(request.recurrent_in).metal_tensor) |*tensor| tensor else return null;
    const recurrent_state = if (toBuf(request.recurrent_out).metal_tensor) |*tensor| tensor else return null;
    for ([_]*MetalTensor{ conv_in, conv_out, recurrent_in, recurrent_state }) |tensor| {
        if (!tensor.isDevice() or tensor.dtype != .f32 or tensor.device.?.ref.runtime != runtime) return null;
    }
    if (conv_in.elemCount() != channels * request.kernel or conv_out.elemCount() != channels * request.kernel or
        recurrent_in.elemCount() != request.value_heads * dim * dim or recurrent_state.elemCount() != request.value_heads * dim * dim) return error.InvalidTensorShape;
    // The history kernel reads every input column before any CTA writes:
    // an in-place history would race, so the two must differ.
    if (conv_in.deviceHandle() == conv_out.deviceHandle() and conv_in.deviceByteOffset() == conv_out.deviceByteOffset()) return error.InvalidTensorShape;
    if (tile) return tileStep(self, request, runtime, conv_in, conv_out, recurrent_in, recurrent_state);
    const cb = self.computeBackend();
    var weights: [4]MetalTensor = undefined;
    var weight_count: usize = 0;
    defer for (weights[0..weight_count]) |*weight| weight.deinit();
    for ([_]CT{ request.conv_weight, request.a_log, request.dt_bias, request.norm_weight }) |input| {
        weights[weight_count] = try stepSideWeight(self, &cb, input);
        weight_count += 1;
    }
    var mixed = try self.ownedDeviceMetalTensorFromCt(request.mixed);
    defer mixed.deinit();
    var z = try self.ownedDeviceMetalTensorFromCt(request.z);
    defer z.deinit();
    var beta = try self.ownedDeviceMetalTensorFromCt(request.beta);
    defer beta.deinit();
    var a = try self.ownedDeviceMetalTensorFromCt(request.a);
    defer a.deinit();
    const gate_offset = request.rows * channels * @sizeOf(f32);
    const gate_width = std.mem.alignForward(usize, request.value_heads * 2, 4);
    const core_offset = gate_offset + request.rows * gate_width * @sizeOf(f32);
    const scratch_bytes = core_offset + request.rows * value_width * @sizeOf(f32);
    var scratch = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, scratch_bytes, .private, &.{@intCast(scratch_bytes / @sizeOf(f32))});
    defer scratch.deinit();
    var output = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, request.rows * value_width * 4, .private, &.{ @intCast(request.rows), @intCast(value_width) });
    errdefer output.deinit();
    conv_out.invalidateHostMirror();
    recurrent_state.invalidateHostMirror();
    if (recurrent_in.deviceHandle() != recurrent_state.deviceHandle() or recurrent_in.deviceByteOffset() != recurrent_state.deviceByteOffset())
        try recurrent_in.copyInto(recurrent_state);
    const tensors = [_]*const MetalTensor{ &mixed, &weights[0], &beta, &a, &weights[1], &weights[2], conv_in, conv_out, recurrent_state, &scratch, &scratch, &scratch, &z, &weights[3], &output };
    var handles: [15]?*anyopaque = undefined;
    var offsets: [15]usize = undefined;
    for (tensors, &handles, &offsets) |tensor, *handle, *offset| {
        if (!tensor.isDevice() or tensor.dtype != .f32) return error.UnsupportedTensorType;
        handle.* = tensor.deviceHandle();
        offset.* = tensor.deviceByteOffset();
    }
    offsets[10] += gate_offset;
    offsets[11] += core_offset;
    const rc = metal_runtime_mod.antfly_metal_decode_runtime_qwen35_core_device(raw, &handles, &offsets, request.rows, request.key_heads, request.value_heads, dim, request.kernel, 1);
    if (rc != 0) return error.Qwen35MetalCoreFailed;
    return try self.ctFromOwnedMetalTensor(output);
}

test "LightOnOCR3 shared side weights retain immutable identities and bounded device ownership" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime_mod.metalDeviceAvailable() or !metal_runtime_mod.appleSimdgroupDeviceDefault()) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var store = testMetalWeightStoreInit(allocator);
    defer store.lazy_weights.deinit(allocator);
    var compute = try MetalCompute.init(allocator, &store, null);
    defer compute.deinit();
    compute.lightonocr3_projections = true;
    compute.lightonocr3_policy.retain_weight_handles = true;
    var cb = compute.computeBackend();
    try MetalCompute.setLightOnSharedCoreWeights(&cb, true);
    const name = "model.layers.0.linear_attn.norm.weight";
    const data = try allocator.dupe(f32, &.{ 1, 2, 3, 4 });
    const shape = allocator.dupe(i64, &.{4}) catch |err| {
        allocator.free(data);
        return err;
    };
    _ = try compute.getOrInsertCachedDenseWeight(name, data, shape, null, null, null, null);
    const weight = try cb.getWeight(name);
    var weight_live = true;
    defer if (weight_live) cb.free(weight);
    try std.testing.expect(MetalCompute.toBuf(weight).weight_handle_compute_owned);
    var first = try compute.gatedDeltaSideWeight(&cb, weight);
    var first_live = true;
    defer if (first_live) first.deinit();
    var second = try compute.gatedDeltaSideWeight(&cb, weight);
    defer second.deinit();
    try std.testing.expectEqual(first.deviceHandle(), second.deviceHandle());
    try std.testing.expectEqual(@as(usize, 1), compute.lighton_shared_core_weight_hits);
    try std.testing.expectEqual(@as(usize, 1), compute.lighton_shared_core_weight_misses);
    const retained_bytes = compute.lighton_shared_core_weight_bytes;
    try std.testing.expect(retained_bytes > 0 and retained_bytes <= 8 * 1024 * 1024);
    try std.testing.expectEqual(retained_bytes, metal_runtime_mod.antfly_metal_buffer_allocated_size(second.deviceHandle()));
    // Retire a page and its source handle. The compute-owned immutable
    // identity and the shared buffer remain valid for another page.
    first.deinit();
    first_live = false;
    cb.free(weight);
    weight_live = false;
    const again = try cb.getWeight(name);
    defer cb.free(again);
    var third = try compute.gatedDeltaSideWeight(&cb, again);
    defer third.deinit();
    try std.testing.expectEqual(second.deviceHandle(), third.deviceHandle());
    try std.testing.expectEqual(@as(usize, 2), compute.lighton_shared_core_weight_hits);
    const values = try third.toHostSlice();
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, values);
    // An ordinary tensor can reuse an address after destruction. It must
    // keep separate page-owned copies rather than becoming a cache identity.
    const transient = try cb.fromFloat32Shape(&.{ 5, 6, 7, 8 }, &.{4});
    defer cb.free(transient);
    var bypass_a = try compute.gatedDeltaSideWeight(&cb, transient);
    defer bypass_a.deinit();
    var bypass_b = try compute.gatedDeltaSideWeight(&cb, transient);
    defer bypass_b.deinit();
    try std.testing.expect(bypass_a.deviceHandle() != bypass_b.deviceHandle());
    try std.testing.expectEqual(@as(usize, 1), compute.lighton_shared_core_weights.count());
    try std.testing.expectEqual(retained_bytes, compute.lighton_shared_core_weight_bytes);
}

test "Metal gated delta step ping-pongs caller state and matches native" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime_mod.metalDeviceAvailable() or !metal_runtime_mod.appleSimdgroupDeviceDefault()) return error.SkipZigTest;
    try checkStepAgainstNative(1, 2, .grouped, .silu);
}

test "Metal generated gated delta step takes tiled heads and a sigmoid gate" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!metal_runtime_mod.metalDeviceAvailable() or !metal_runtime_mod.appleSimdgroupDeviceDefault()) return error.SkipZigTest;
    try checkStepAgainstNative(2, 4, .tiled, .sigmoid);
    try checkStepAgainstNative(2, 4, .grouped, .sigmoid);
}

fn checkStepAgainstNative(comptime kh: usize, comptime vh: usize, head_map: ops.GatedDeltaStepRequest.HeadMap, gate: ops.GatedDeltaStepRequest.Gate) !void {
    const allocator = std.testing.allocator;
    var store = testMetalWeightStoreInit(allocator);
    defer store.lazy_weights.deinit(allocator);
    var compute = try MetalCompute.init(allocator, &store, null);
    defer compute.deinit();
    // The step writes its state in place, so the state must be device storage.
    compute.upload_f32_inputs = true;
    const cb = compute.computeBackend();
    const native_mod = @import("../native_compute.zig");
    var native_store = native_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_store.deinitOwned();
    var native = native_mod.NativeCompute.init(allocator, &native_store, null);
    defer native.deinit();
    const host = ops.ComputeBackend{ .ptr = &native, .vtable = &native_mod.vtable_impl };
    const dim = 128;
    const kernel = 4;
    const rows = 8;
    const channels = (2 * kh + vh) * dim;
    const width = vh * dim;
    var prng = std.Random.DefaultPrng.init(0x5eed35);
    const random = prng.random();
    const mixed = try allocator.alloc(f32, rows * channels);
    defer allocator.free(mixed);
    const z = try allocator.alloc(f32, rows * width);
    defer allocator.free(z);
    var beta: [rows * vh]f32 = undefined;
    var a: [rows * vh]f32 = undefined;
    const conv_weight = try allocator.alloc(f32, channels * kernel);
    defer allocator.free(conv_weight);
    var a_log: [vh]f32 = undefined;
    var dt_bias: [vh]f32 = undefined;
    var norm_weight: [dim]f32 = undefined;
    for ([_][]f32{ mixed, z, &beta, &a, conv_weight, &a_log, &dt_bias, &norm_weight }) |buf| {
        for (buf) |*v| v.* = (random.float(f32) * 2 - 1) * 0.5;
    }
    const results = [_][]f32{ try allocator.alloc(f32, rows * width), try allocator.alloc(f32, rows * width) };
    defer for (results) |values| allocator.free(values);
    var states: [2][2][]f32 = .{ .{ &.{}, &.{} }, .{ &.{}, &.{} } };
    defer for (states) |pair| for (pair) |values| if (values.len != 0) allocator.free(values);
    for ([_]*const ops.ComputeBackend{ &cb, &host }, results, &states) |backend, out, *state_out| {
        const zero_conv = try allocator.alloc(f32, channels * kernel);
        defer allocator.free(zero_conv);
        @memset(zero_conv, 0);
        const zero_recurrent = try allocator.alloc(f32, vh * dim * dim);
        defer allocator.free(zero_recurrent);
        @memset(zero_recurrent, 0);
        const conv_states = [_]CT{ try backend.fromFloat32Shape(zero_conv, &.{ channels, kernel }), try backend.fromFloat32Shape(zero_conv, &.{ channels, kernel }) };
        defer for (conv_states) |state| backend.free(state);
        const recurrent_states = [_]CT{ try backend.fromFloat32Shape(zero_recurrent, &.{ vh, dim * dim }), try backend.fromFloat32Shape(zero_recurrent, &.{ vh, dim * dim }) };
        defer for (recurrent_states) |state| backend.free(state);
        var parity: usize = 0;
        const weights = [_]CT{
            try backend.fromFloat32Shape(conv_weight, &.{ channels, kernel }),
            try backend.fromFloat32Shape(&a_log, &.{vh}),
            try backend.fromFloat32Shape(&dt_bias, &.{vh}),
            try backend.fromFloat32Shape(&norm_weight, &.{dim}),
        };
        defer for (weights) |weight| backend.free(weight);
        var at: usize = 0;
        for ([_]usize{ 5, 1, 1, 1 }) |n| {
            const inputs = [_]CT{
                try backend.fromFloat32Shape(mixed[at * channels ..][0 .. n * channels], &.{ @intCast(n), channels }),
                try backend.fromFloat32Shape(z[at * width ..][0 .. n * width], &.{ @intCast(n), width }),
                try backend.fromFloat32Shape(beta[at * vh ..][0 .. n * vh], &.{ @intCast(n), vh }),
                try backend.fromFloat32Shape(a[at * vh ..][0 .. n * vh], &.{ @intCast(n), vh }),
            };
            defer for (inputs) |input| backend.free(input);
            const core = (try backend.gatedDeltaStep(&.{
                .mixed = inputs[0],
                .z = inputs[1],
                .beta = inputs[2],
                .a = inputs[3],
                .conv_weight = weights[0],
                .a_log = weights[1],
                .dt_bias = weights[2],
                .norm_weight = weights[3],
                .conv_in = conv_states[parity],
                .conv_out = conv_states[1 - parity],
                .recurrent_in = recurrent_states[parity],
                .recurrent_out = recurrent_states[1 - parity],
                .rows = n,
                .key_heads = kh,
                .value_heads = vh,
                .key_head_dim = dim,
                .value_head_dim = dim,
                .kernel = kernel,
                .eps = 1e-6,
                .head_map = head_map,
                .gate = gate,
            })) orelse return error.TestUnexpectedResult;
            defer backend.free(core);
            const values = try backend.toFloat32(core, allocator);
            defer allocator.free(values);
            @memcpy(out[at * width ..][0 .. n * width], values);
            at += n;
            parity = 1 - parity;
        }
        state_out.* = .{ try backend.toFloat32(conv_states[parity], allocator), try backend.toFloat32(recurrent_states[parity], allocator) };
    }
    for (results[0], results[1]) |device, reference| try std.testing.expectApproxEqAbs(reference, device, 2e-4);
    for (states[0], states[1]) |device_state, reference_state| {
        for (device_state, reference_state) |device, reference| try std.testing.expectApproxEqAbs(reference, device, 2e-4);
    }
}
