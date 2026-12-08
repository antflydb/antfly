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
const Qwen35LinearState = metal_compute_mod.Qwen35LinearState;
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
        const bytes = metal_runtime_mod.termite_metal_buffer_allocated_size(device.deviceHandle());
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
pub fn gatedDeltaLinearCore(cb: *const ops.ComputeBackend, state: *Qwen35LinearState, request: anytype) !?CT {
    if (cb.kind() != .metal or request.dim != 128 or request.value_dim != 128 or request.conv_kernel != 4 or request.eps != 1e-6) return null;
    if (request.seq_len == 0 or request.seq_len > std.math.maxInt(i32) or request.key_heads == 0 or request.key_heads > 64 or request.value_heads == 0 or request.value_heads > 64 or request.value_heads % request.key_heads != 0) return error.InvalidTensorShape;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    const raw = self.provider_impl.raw_decode_runtime orelse return error.RuntimeUnavailable;
    if (metal_runtime_mod.termite_metal_decode_runtime_qwen35_core_available(raw) == 0) return null;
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
    const rc = metal_runtime_mod.termite_metal_decode_runtime_qwen35_core_device(raw, &handles, &offsets, request.seq_len, request.key_heads, request.value_heads, request.dim, request.conv_kernel, @intFromBool(state.initialized));
    if (rc != 0) return error.Qwen35MetalCoreFailed;
    std.mem.swap(?MetalTensor, &state.conv[0], &state.conv[1]);
    state.initialized = true;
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
    try std.testing.expectEqual(retained_bytes, metal_runtime_mod.termite_metal_buffer_allocated_size(second.deviceHandle()));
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
