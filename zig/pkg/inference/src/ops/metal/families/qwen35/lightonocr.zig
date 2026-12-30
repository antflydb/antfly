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

//! LightOnOCR paths of `MetalCompute`.
//!
//! Only LightOnOCR-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `metal_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const build_options = @import("build_options");
const metal_runtime_mod = @import("../../../../backends/metal_runtime.zig");
const ops = @import("../../../ops.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const metal_compute_mod = @import("../../../metal_compute.zig");
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = metal_compute_mod.CT;
const MetalTensor = metal_compute_mod.MetalTensor;
const MetalRecurrentState = metal_compute_mod.MetalRecurrentState;
const getenvBool = metal_compute_mod.getenvBool;
const testMetalWeightStoreInit = metal_compute_mod.testMetalWeightStoreInit;
const Buf = MetalCompute.Buf;
const LightOnPreparedLayer = MetalCompute.LightOnPreparedLayer;
const abortQwen35LinearBatch = MetalCompute.abortQwen35LinearBatch;
const beginQwen35LinearBatch = MetalCompute.beginQwen35LinearBatch;
const endQwen35LinearBatch = MetalCompute.endQwen35LinearBatch;
const freeOp = MetalCompute.freeOp;
const lightOnDirectCoreOutputEnabled = MetalCompute.lightOnDirectCoreOutputEnabled;
const lightOnPreparedConfigEligible = MetalCompute.lightOnPreparedConfigEligible;
const lightOnPreparedStreamReady = MetalCompute.lightOnPreparedStreamReady;
const lightOnRecurrentGroupRows = MetalCompute.lightOnRecurrentGroupRows;
const metal_runtime = MetalCompute.metal_runtime;
const toBuf = MetalCompute.toBuf;
const toFloat32Op = MetalCompute.toFloat32Op;

pub fn setLightOnActivationPoolConfigured(cb: *const ops.ComputeBackend, enabled: bool, prefill: bool) !void {
    if (!cb.isDirect(.metal)) return error.RuntimeUnavailable;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    if (!self.ownsProviderCleanup()) return error.BackendProviderOwnerRequired;
    const raw = self.provider_impl.raw_decode_runtime orelse {
        if (enabled) return error.RuntimeUnavailable;
        self.lighton_activation_pool_enabled = false;
        return;
    };
    if (prefill and !enabled) return error.ActivationPoolConfigurationFailed;
    const rc = if (prefill)
        metal_runtime_mod.antfly_metal_decode_runtime_set_lighton_prefill_activation_pool(raw, 64 * 1024 * 1024)
    else
        metal_runtime_mod.antfly_metal_decode_runtime_set_lighton_activation_pool(raw, if (enabled) 8 * 1024 * 1024 else 0);
    if (rc != 0) return error.ActivationPoolConfigurationFailed;
    self.lighton_activation_pool_enabled = enabled;
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_prefill_pack_stats(raw, &self.lighton_prefill_pack_baseline);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_decode_pack_stats(raw, &self.lighton_decode_pack_baseline);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_vision_pack_stats(raw, &self.lighton_vision_pack_baseline);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_mpp_encoder_stats(raw, &self.lighton_mpp_encoder_baseline);
    self.lighton_single_frame_stats = @splat(0);
    self.lighton_prefill_ffn_calls = 0;
    self.lighton_gpu_token_bursts = 0;
    self.lighton_gpu_token_burst_extra_steps = 0;
    self.lighton_gpu_token_burst_extra_rows = 0;
    self.lighton_gpu_token_burst_max_width = 0;
    self.lighton_gpu_token_burst_mismatches = 0;
    self.lighton_gpu_greedy_stream_stats = @splat(0);
    self.lighton_stream_frame_stats = @splat(0);
    self.lighton_stream_expected_frames = 1;
    self.lighton_token_encoder_scope_steps = 0;
    self.ocr_encoder_scope_opens = @splat(0);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_wide_mpp_stats(raw, &self.lighton_wide_mpp_start);
    self.lighton_standalone_head_start = metal_runtime_mod.antfly_metal_decode_runtime_lighton_standalone_wide_head_calls(raw);
    self.lighton_wide_gate_up_start = metal_runtime_mod.antfly_metal_decode_runtime_lighton_wide_gate_up_calls(raw);
    self.lighton_full64_gate_up_start = metal_runtime_mod.antfly_metal_decode_runtime_lighton_full64_gate_up_calls(raw);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_batch_argmax_stats(raw, &self.lighton_batch_argmax_start);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_wide_recurrent_stats(raw, &self.lighton_wide_recurrent_start);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_short_prefill_stats(raw, &self.lighton_short_prefill_start);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_vision_workspace_stats(raw, &self.lighton_vision_workspace_start);
    metal_runtime_mod.antfly_metal_decode_runtime_lighton_large_vision_pack_stats(raw, &self.lighton_large_vision_pack_start);
    self.lighton_wide_projection_tiles_start = metal_runtime_mod.antfly_metal_decode_runtime_lighton_wide_projection_tiles(raw);
}

/// The reader admits eight MiB backend and one MiB host scratch per page
/// before enabling this plan. Slots alias model-owned immutable weights;
/// only small adjusted norm vectors and fifteen activation carriers persist.
pub fn lightOnPreparedLinearBlock(cb: *const ops.ComputeBackend, config: anytype, hidden: CT, states: []const *MetalRecurrentState, layer: usize, source: anytype) !?CT {
    if (!cb.isDirect(.metal) or states.len == 0 or states.len > 64 or layer >= 32 or
        !lightOnPreparedConfigEligible(config)) return null;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    if (states.len > self.lighton_prepared_rows) return null;
    const raw = self.provider_impl.raw_decode_runtime orelse return null;
    if (!self.lightonocr3_projections or !self.lightonocr3_policy.packed_core or !metal_runtime.hasActiveFrame(raw) or
        (cb.decoderRuntimeHasSubmittedFrame() and !lightOnPreparedStreamReady(cb, config, states.len)) or
        platform.env.getenvBool("ANTFLY_METAL_DISABLE_QWEN35_RECURRENT_CORE")) return null;
    if (self.lighton_prepared_hidden != 0 and self.lighton_prepared_hidden != config.hidden_size) return null;
    const rows = states.len;
    const h = config.hidden_size;
    const intermediate = config.intermediate_size;
    const vh: usize = config.qwen35_linear_num_value_heads;
    const channels = (32 + vh) * 128;
    const value_width = vh * 128;
    const runtime: *anyopaque = @ptrCast(raw);
    for (states) |state| {
        if (!state.initialized or state.key_heads != 16 or state.value_heads != vh or state.conv[0] == null or state.conv[1] == null or state.recurrent == null) return null;
        for (state.weights) |weight| if (weight == null) return null;
        const tensors = [_]*const MetalTensor{ &state.conv[0].?, &state.conv[1].?, &state.recurrent.?, &state.weights[0].?, &state.weights[1].?, &state.weights[2].?, &state.weights[3].? };
        const counts = [_]usize{ channels * 4, channels * 4, vh * 128 * 128, channels * 4, vh, vh, 128 };
        for (tensors, counts) |tensor, count| if (!tensor.isDevice() or tensor.dtype != .f32 or tensor.device.?.ref.runtime != runtime or tensor.elemCount() != count) return null;
    }
    const input = toBuf(hidden).metal_tensor orelse return null;
    if (!input.isDevice() or input.dtype != .f32 or input.device.?.ref.runtime != runtime or input.ndim() != 2 or input.dim(0) != @as(i32, @intCast(rows)) or input.dim(1) != @as(i32, @intCast(h))) return null;
    try cb.checkExecutionControl();
    if (self.lighton_prepared_layers[layer] == null) {
        var plan: LightOnPreparedLayer = .{};
        var committed = false;
        defer if (!committed) plan.deinit(self);
        const names = [_][]const u8{ "linear_attn.in_proj_qkv.weight", "linear_attn.in_proj_z.weight", "linear_attn.in_proj_b.weight", "linear_attn.in_proj_a.weight", "linear_attn.out_proj.weight", "mlp.gate_proj.weight", "mlp.up_proj.weight", "mlp.down_proj.weight" };
        const ins = [_]usize{ h, h, h, h, value_width, h, h, intermediate };
        const outs = [_]usize{ channels, value_width, vh, vh, h, intermediate, intermediate, h };
        for (names, ins, outs, 0..) |name, in_dim, out_dim, index| {
            try cb.checkExecutionControl();
            const weight = try source.weight(name);
            plan.weights[index] = weight;
            var bias_view: Buf = undefined;
            var bias_shape: [1]i64 = undefined;
            const bias = try self.borrowedZeroBiasBuf(&bias_view, &bias_shape, out_dim);
            plan.slots[index] = (try self.ensureDynamicLinearSlot(weight, bias, in_dim, out_dim)) orelse return null;
            plan.declarations[index] = self.provider_impl.privateSlotDeclaration(.linear, plan.slots[index]);
            plan.payload_pins[index] = try self.provider_impl.pinLinearSlotForPersistentUse(plan.slots[index]);
            // The payload pin freezes shared-cache bytes; the declaration
            // pin also excludes late raw metadata retirement/replacement.
            plan.private_pins[index] = if (plan.payload_pins[index]) |payload|
                try self.provider_impl.pinCachedLinearDeclaration(plan.slots[index], plan.declarations[index], payload)
            else
                try self.provider_impl.pinPrivateLinearDeclaration(plan.slots[index], plan.declarations[index]);
            // Native BF16 slots own their backing lease. A plan retains
            // descriptor identities, not an otherwise idle F32 host mirror.
            if (toBuf(weight).native_dense_host_cache) |mirror| {
                toBuf(weight).native_dense_host_cache = null;
                freeOp(self, mirror);
            }
        }
        for ([_][]const u8{ "input_layernorm.weight", "post_attention_layernorm.weight" }, 0..) |name, index| {
            try cb.checkExecutionControl();
            const weight = try source.weight(name);
            defer freeOp(self, weight);
            const values = try toFloat32Op(self, weight, self.allocator);
            defer self.allocator.free(values);
            if (values.len != h) return error.InvalidTensorShape;
            for (values) |*value| value.* += config.norm_weight_offset;
            plan.norms[index] = try self.deviceTensorFromF32Slice(values, &.{@intCast(h)});
        }
        self.lighton_prepared_layers[layer] = plan;
        committed = true;
    }
    const widths = [_]usize{ h, channels, value_width, vh, vh, channels, vh * 2, value_width, value_width, h, h, intermediate, intermediate, intermediate, h };
    self.lighton_prepared_hidden = h;
    for (widths, 0..) |width, index| {
        if (self.lighton_prepared_workspace[index] == null)
            self.lighton_prepared_workspace[index] = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, self.lighton_prepared_rows * width * 4, .private, &.{ @intCast(self.lighton_prepared_rows), @intCast(width) });
    }
    var buffers: [15]?*anyopaque = undefined;
    var offsets: [15]usize = undefined;
    for (&self.lighton_prepared_workspace, &buffers, &offsets) |*tensor, *buffer, *offset| {
        buffer.* = tensor.*.?.deviceHandle();
        offset.* = tensor.*.?.deviceByteOffset();
    }
    const plan = &self.lighton_prepared_layers[layer].?;
    const norms = [_]?*anyopaque{ plan.norms[0].?.deviceHandle(), plan.norms[1].?.deviceHandle() };
    const norm_offsets = [_]usize{ plan.norms[0].?.deviceByteOffset(), plan.norms[1].?.deviceByteOffset() };
    var state_handles: [64 * 7]?*anyopaque = undefined;
    var state_offsets: [64 * 7]usize = undefined;
    for (states, 0..) |state, row| {
        const tensors = [_]*const MetalTensor{ &state.conv[0].?, &state.conv[1].?, &state.recurrent.?, &state.weights[0].?, &state.weights[1].?, &state.weights[2].?, &state.weights[3].? };
        for (tensors, 0..) |tensor, index| {
            state_handles[row * 7 + index] = tensor.deviceHandle();
            state_offsets[row * 7 + index] = tensor.deviceByteOffset();
        }
    }
    const output = try self.takeTensor(try self.lighton_prepared_workspace[14].?.retainedView(0, rows * h * 4, &.{ @intCast(rows), @intCast(h) }));
    errdefer freeOp(self, output);
    try cb.checkExecutionControl();
    const rc = metal_runtime_mod.antfly_metal_decode_runtime_lighton_prepared_linear_block(raw, &plan.slots, &norms, &norm_offsets, input.deviceHandle(), input.deviceByteOffset(), &buffers, &offsets, &state_handles, &state_offsets, rows, h, intermediate, vh);
    if (rc == 0) {
        freeOp(self, output);
        return null;
    }
    if (rc != 1) return error.LightOnPreparedBlockFailed;
    for (states) |state| {
        state.conv[1].?.invalidateHostMirror();
        state.recurrent.?.invalidateHostMirror();
        std.mem.swap(?MetalTensor, &state.conv[0], &state.conv[1]);
    }
    self.lighton_prepared_blocks += 1;
    if (rows > 1 and (self.lightonocr3_packed_core_reported_rows & (lightOnReportedRowBit(rows))) == 0 and getenvBool("ANTFLY_METAL_TRACE_LIGHTONOCR3_PACKED_CORE")) {
        self.lightonocr3_packed_core_reported_rows |= lightOnReportedRowBit(rows);
        std.debug.print("lightonocr3_packed_core: rows={d} prepared=true\n", .{rows});
    }
    return output;
}

/// Warm decode pages share projection matrices and one temporary workspace.
/// Their histories remain page-owned. Decline before recording or changing
/// any state when a page is cold or a required resident buffer is missing.
pub fn lightOnPackedCore(cb: *const ops.ComputeBackend, states: []const *MetalRecurrentState, request: anytype) !?CT {
    if (!cb.isDirect(.metal)) return null;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    if (states.len < 2 or states.len > lightOnRecurrentGroupRows(cb) or
        request.key_heads != 16 or (request.value_heads != 16 and request.value_heads != 32) or
        request.dim != 128 or request.value_dim != 128 or request.conv_kernel != 4 or request.eps != 1e-6 or
        !self.lightonocr3_policy.packed_core or
        getenvBool("ANTFLY_METAL_DISABLE_QWEN35_RECURRENT_CORE")) return null;
    if (!lightOnDirectCoreOutputEnabled(cb)) return null;
    const raw = self.provider_impl.raw_decode_runtime orelse return null;
    if (!metal_runtime_mod.hasActiveFrame(raw) or metal_runtime_mod.antfly_metal_decode_runtime_qwen35_core_available(raw) == 0) return null;
    const runtime: *anyopaque = @ptrCast(raw);
    const rows = states.len;
    const channels = (2 * request.key_heads + request.value_heads) * 128;
    const value_width = request.value_heads * 128;
    for (states) |state| {
        if (!state.initialized or state.key_heads != request.key_heads or state.value_heads != request.value_heads or
            state.conv[0] == null or state.conv[1] == null or state.recurrent == null) return null;
        for (state.weights) |tensor| if (tensor == null) return null;
        const tensors = [_]*const MetalTensor{ &state.conv[0].?, &state.conv[1].?, &state.recurrent.?, &state.weights[0].?, &state.weights[1].?, &state.weights[2].?, &state.weights[3].? };
        const counts = [_]usize{ channels * 4, channels * 4, request.value_heads * 128 * 128, channels * 4, request.value_heads, request.value_heads, 128 };
        for (tensors, counts) |tensor, count| {
            if (!tensor.isDevice() or tensor.dtype != .f32 or tensor.device.?.ref.runtime != runtime or tensor.elemCount() != count) return null;
        }
    }
    if (states.len > 16) for (states[1..]) |state| {
        for (0..4) |weight| {
            const first = &states[0].weights[weight].?;
            const other = &state.weights[weight].?;
            if (first.deviceHandle() != other.deviceHandle() or first.deviceByteOffset() != other.deviceByteOffset()) return null;
        }
    };
    const inputs = [_]CT{ request.mixed, request.z, request.beta, request.a };
    const widths = [_]usize{ channels, value_width, request.value_heads, request.value_heads };
    for (inputs, widths) |input, width| {
        const tensor = toBuf(input).metal_tensor orelse return null;
        if (!tensor.isDevice() or tensor.dtype != .f32 or tensor.device.?.ref.runtime != runtime or tensor.elemCount() != rows * width) return null;
    }
    var mixed = try self.ownedDeviceMetalTensorFromCt(request.mixed);
    defer mixed.deinit();
    var z = try self.ownedDeviceMetalTensorFromCt(request.z);
    defer z.deinit();
    var beta = try self.ownedDeviceMetalTensorFromCt(request.beta);
    defer beta.deinit();
    var a = try self.ownedDeviceMetalTensorFromCt(request.a);
    defer a.deinit();
    const conv_count = rows * channels;
    const gates_count = rows * request.value_heads * 2;
    const core_count = rows * value_width;
    const scratch_count = conv_count + gates_count + core_count;
    var scratch = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, scratch_count * 4, .private, &.{@intCast(scratch_count)});
    defer scratch.deinit();
    var output = try MetalTensor.deviceAllocateWithAllocator(self.allocator, runtime, core_count * 4, .private, &.{ @intCast(rows), @intCast(value_width) });
    errdefer output.deinit();
    if (!try beginQwen35LinearBatch(cb, rows)) {
        output.deinit();
        return null;
    }
    var collecting = true;
    defer if (collecting) abortQwen35LinearBatch(cb);
    for (states, 0..) |state, row| {
        const tensors = [_]*const MetalTensor{ &mixed, &state.weights[0].?, &beta, &a, &state.weights[1].?, &state.weights[2].?, &state.conv[0].?, &state.conv[1].?, &state.recurrent.?, &scratch, &scratch, &scratch, &z, &state.weights[3].?, &output };
        var handles: [15]?*anyopaque = undefined;
        var offsets: [15]usize = undefined;
        for (tensors, &handles, &offsets) |tensor, *handle, *offset| {
            handle.* = tensor.deviceHandle();
            offset.* = tensor.deviceByteOffset();
        }
        offsets[0] += row * channels * 4;
        offsets[2] += row * request.value_heads * 4;
        offsets[3] += row * request.value_heads * 4;
        offsets[9] += row * channels * 4;
        offsets[10] += (conv_count + row * request.value_heads * 2) * 4;
        offsets[11] += (conv_count + gates_count + row * value_width) * 4;
        offsets[12] += row * value_width * 4;
        offsets[14] += row * value_width * 4;
        if (metal_runtime_mod.antfly_metal_decode_runtime_qwen35_core_device(raw, &handles, &offsets, 1, request.key_heads, request.value_heads, 128, 4, 1) != 0) return error.Qwen35MetalCoreFailed;
    }
    try endQwen35LinearBatch(cb);
    collecting = false;
    for (states) |state| {
        state.conv[1].?.invalidateHostMirror();
        state.recurrent.?.invalidateHostMirror();
        std.mem.swap(?MetalTensor, &state.conv[0], &state.conv[1]);
    }
    if ((self.lightonocr3_packed_core_reported_rows & (lightOnReportedRowBit(rows))) == 0 and getenvBool("ANTFLY_METAL_TRACE_LIGHTONOCR3_PACKED_CORE")) {
        self.lightonocr3_packed_core_reported_rows |= lightOnReportedRowBit(rows);
        std.debug.print("lightonocr3_packed_core: rows={d} scratch_bytes={d}\n", .{ rows, scratch_count * 4 });
    }
    return try self.ctFromOwnedMetalTensor(output);
}

test "LightOnOCR3 decoder weight descriptors retain only cached backing and release idle host mirrors" {
    try built_architectures.skipUnless(.gpt);
    try checkLightOnWeightDescriptors(std.testing.allocator, true);
    try checkLightOnWeightDescriptors(std.testing.allocator, false);
}

test "LightOnOCR3 decoder weight descriptor allocation failures unwind owners and aliases" {
    try built_architectures.skipUnless(.gpt);
    if (!build_options.enable_metal) return error.SkipZigTest;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, checkLightOnWeightDescriptors, .{true});
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, checkLightOnWeightDescriptors, .{false});
}

test "LightOnOCR3 row reporting covers sixty-four cohorts without shift overflow" {
    try built_architectures.skipUnless(.gpt);
    var seen: u64 = 0;
    for (1..65) |rows| {
        const bit = lightOnReportedRowBit(rows);
        try std.testing.expect(bit != 0);
        try std.testing.expectEqual(@as(u64, 0), seen & bit);
        seen |= bit;
    }
    try std.testing.expectEqual(std.math.maxInt(u64), seen);
    try std.testing.expectEqual(@as(u64, 1), lightOnReportedRowBit(1));
    try std.testing.expectEqual(@as(u64, 1) << 63, lightOnReportedRowBit(64));
    try std.testing.expectEqual(@as(u64, 0), lightOnReportedRowBit(0));
    try std.testing.expectEqual(@as(u64, 0), lightOnReportedRowBit(65));
    try std.testing.expectEqual(@as(u64, 0), lightOnReportedRowBit(std.math.maxInt(usize)));
}

fn checkLightOnWeightDescriptors(allocator: std.mem.Allocator, retained: bool) !void {
    if (!build_options.enable_metal) return error.SkipZigTest;
    var store = testMetalWeightStoreInit(allocator);
    var compute = MetalCompute{ .allocator = allocator, .data = &store, .provider_impl = undefined, .lightonocr3_projections = true };
    compute.lightonocr3_policy.retain_weight_handles = retained;
    defer compute.deinitWeightCaches();
    const name = "model.language_model.layers.0.self_attn.q_proj.weight";
    {
        const bytes = try allocator.dupe(u8, &.{ 0x80, 0x3f, 0x20, 0xc0 });
        errdefer allocator.free(bytes);
        const shape = try allocator.dupe(i64, &.{ 1, 2 });
        errdefer allocator.free(shape);
        _ = try compute.getOrInsertCachedDenseWeight(name, &.{}, shape, null, null, .{ .bytes = bytes, .dtype = .bf16, .owned = true }, .bf16);
    }
    const first = try MetalCompute.getWeightOp(&compute, name);
    var borrowed = true;
    defer if (borrowed) MetalCompute.freeOp(&compute, first);
    const peer = try MetalCompute.acquireWeightOp(&compute, name);
    defer MetalCompute.freeOp(&compute, peer);
    try std.testing.expect(peer != first and MetalCompute.toBuf(peer).weight_handle_name == null);
    const alias = try compute.makeViewAlias(first, &.{2}, &.{1}, 0);
    defer MetalCompute.freeOp(&compute, alias);
    try std.testing.expect(MetalCompute.toBuf(first).native_dense_host_cache != null);
    MetalCompute.freeOp(&compute, first);
    borrowed = false;
    if (retained) {
        try std.testing.expectEqual(@as(usize, 1), compute.weight_handles.count());
        try std.testing.expectEqual(@as(usize, 1), MetalCompute.toBuf(first).weight_handle_refs);
        try std.testing.expect(MetalCompute.toBuf(first).native_dense_host_cache == null);
        const again = try MetalCompute.getWeightOp(&compute, name);
        try std.testing.expectEqual(first, again);
        MetalCompute.freeOp(&compute, again);
    } else try std.testing.expectEqual(@as(usize, 0), compute.weight_handles.count());
    const values = try MetalCompute.toFloat32Op(&compute, alias, allocator);
    defer allocator.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 1, -2.5 }, values);
}

fn lightOnReportedRowBit(rows: usize) u64 {
    if (rows == 0 or rows > 64) return 0;
    return @as(u64, 1) << @as(u6, @intCast(rows - 1));
}

const built_architectures = @import("../../../../architectures/built.zig");
