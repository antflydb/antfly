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

//! Gated DeltaNet linear-attention core of `CudaCompute`, shared by Qwen3.5, LightOnOCR's text decoder and Decider.
//!
//! The recurrence is model-independent; callers pass typed layer state and
//! request metadata. The rest of the backend stays in `cuda_compute.zig`.

const buffer_mod = @import("buffer.zig");
const cuda_enabled = @import("build_options").enable_cuda;
const driver_mod = @import("driver.zig");
const kv_pool_mod = @import("../../runtime/kv/pool.zig");
const kv_storage_runtime = @import("../../runtime/kv/storage_runtime.zig");
const ops = @import("../ops.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const tensor_mod = @import("../../backends/tensor.zig");
const cuda_compute = @import("cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CT = cuda_compute.CT;
const allocDecoderOperationScratch = cuda_compute.allocDecoderOperationScratch;
const allocOperationScratch = cuda_compute.allocOperationScratch;
const allocUninitF32ShapeOp = cuda_compute.allocUninitF32ShapeOp;
const beginOperationProfile = cuda_compute.beginOperationProfile;
const borrowModelConstant = cuda_compute.borrowModelConstant;
const copyToHostTrackedAndSync = cuda_compute.copyToHostTrackedAndSync;
const ensureF32 = cuda_compute.ensureF32;
const isImmutableResidentWeight = cuda_compute.isImmutableResidentWeight;
const lightOnDevice = cuda_compute.lightOnDevice;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const tensorFromCt = cuda_compute.tensorFromCt;
const allocRetainedDeviceBuffer = cuda_compute.allocRetainedDeviceBuffer;
const copyFromDeviceTracked = cuda_compute.copyFromDeviceTracked;
const createTensor = cuda_compute.createTensor;
const freeTensor = cuda_compute.freeTensor;
const recurrentLayerOutput = CudaCompute.recurrentLayerOutput;
const stageBufferOverlap = CudaCompute.stageBufferOverlap;
const supportsRaggedCoreRows = CudaCompute.supportsRaggedCoreRows;
const validateTemporaryRecurrentBackend = CudaCompute.validateTemporaryRecurrentBackend;

pub fn gatedDeltaLinearCoreBatch(cb: *const ops.ComputeBackend, states: []const *@import("gated_delta.zig").State, request: anytype) !?CT {
    if (comptime !cuda_enabled) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (!self.lighton.recurrent_batch_enabled or self.capability_profile != .lightonocr3 or states.len == 0 or states.len > 64) return null;
    if (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return error.CudaGraphCaptureUnsafeTempAlloc;
    if (!@import("gated_delta.zig").packetGeometrySupported(request.key_heads, request.value_heads, request.dim, request.value_dim, request.conv_kernel)) return null;
    if (!std.math.isFinite(request.eps) or request.eps <= 0) return error.InvalidTensorShape;
    const kh = request.key_heads;
    const vh = request.value_heads;
    const channels = (2 * kh + vh) * 128;
    const width = vh * 128;
    const inputs = [_]CT{ request.mixed, request.z, request.beta, request.a };
    const counts = [_]usize{ states.len * channels, states.len * width, states.len * vh, states.len * vh };
    for (inputs, counts) |input, count| {
        const t = tensorFromCt(input);
        try ensureF32(t);
        if (t.elem_count != count or t.buffer.len < count * 4) return error.InvalidTensorShape;
    }
    const weights = [_]CT{ request.conv_weight, request.a_log, request.dt_bias, request.norm_weight };
    const weight_counts = [_]usize{ channels * 4, vh, vh, 128 };
    for (weights, weight_counts) |weight, count| {
        const t = tensorFromCt(weight);
        if (t.quant_type != null or (t.dtype != .f32 and t.dtype != .bf16 and t.dtype != .f16)) return error.UnsupportedTensorType;
        if (t.elem_count != count or t.buffer.len < count * t.dtype.byteSize()) return error.InvalidTensorShape;
    }
    var params = @import("gated_delta.zig").BatchParams{
        .mixed = tensorFromCt(request.mixed).buffer.ptr,
        .conv_weight = states[0].weights[0].ptr,
        .z = tensorFromCt(request.z).buffer.ptr,
        .beta = tensorFromCt(request.beta).buffer.ptr,
        .a = tensorFromCt(request.a).buffer.ptr,
        .a_log = states[0].weights[1].ptr,
        .dt_bias = states[0].weights[2].ptr,
        .norm_weight = states[0].weights[3].ptr,
        .key_heads = @intCast(kh),
        .value_heads = @intCast(vh),
        .items = @intCast(states.len),
        .eps = request.eps,
    };
    // Qualify every page before changing any state. Fresh/reset pages use
    // the single-page initializer; failed state can never fall back to CPU.
    var initialized = true;
    for (states, 0..) |state, i| {
        if (state.failed) return error.CudaRecurrentStateInvalid;
        for (states[0..i]) |prior| if (prior == state or
            (state.recurrent.ptr != 0 and prior.recurrent.ptr == state.recurrent.ptr)) return error.InvalidTensorShape;
        if (state.ctx != null and (state.ctx != &self.ctx or state.key_heads != kh or state.value_heads != vh)) return error.InvalidTensorShape;
        for (weights, 0..) |weight, w| {
            if (state.weight_sources[w] != 0 and state.weight_sources[w] != tensorFromCt(weight).buffer.ptr) return error.InvalidTensorShape;
            if (state.initialized and state.weights[w].ptr == 0) return error.CudaRecurrentStateInvalid;
        }
        if (state.initialized and (state.ctx == null or state.history[0].len < channels * 16 or state.history[1].len < channels * 16 or state.recurrent.len < vh * 128 * 128 * 4)) return error.CudaRecurrentStateInvalid;
        initialized = initialized and state.initialized;
        params.pages[i] = .{ .history = state.history[0].ptr, .next_history = state.history[1].ptr, .state = state.recurrent.ptr };
    }
    if (!initialized) return null;
    const fused_decode = self.lighton.fused_gdn_decode_enabled and !self.resident_training_cache and
        self.lazy_host_store == null and self.ctx.info.compute_major >= 8 and safe_tensors: {
        for (inputs) |input| if (tensorFromCt(input).strict_resident_training) break :safe_tensors false;
        for (weights) |weight| if (tensorFromCt(weight).strict_resident_training) break :safe_tensors false;
        break :safe_tensors true;
    };
    // A one-page packet replaces only the scalar cached-gate schedule.
    // Warm/capture/replay have their own minimum attention packet width.
    if (states.len == 1 and (!fused_decode or !self.lighton.cached_recurrent_gates)) return null;
    try self.lighton.recurrent.init(&self.ctx);
    const output = try recurrentLayerOutput(self, states.len, width, inputs);
    errdefer cb.free(output);
    if (fused_decode) {
        var operation_profile = if (states.len == 1) beginOperationProfile(self, .recurrent_core, .recurrent_core, 1) else null;
        defer if (operation_profile) |*scope| scope.end();
        params.out = tensorFromCt(output).buffer.ptr;
        var decode_params = @import("gated_delta.zig").RaggedParams{ .base = params };
        for (states, 0..) |_, index| {
            decode_params.offsets[index] = @intCast(index);
            decode_params.lengths[index] = 1;
            decode_params.initialized[index] = 1;
        }
        errdefer self.ctx.synchronize() catch {};
        for (states) |state| state.failed = true;
        try self.lighton.recurrent.runFusedDecode(&self.ctx, &decode_params);
        for (states) |state| {
            std.mem.swap(buffer_mod.DeviceBuffer, &state.history[0], &state.history[1]);
            state.failed = false;
        }
        return output;
    }
    const scratch_layout = try @import("gated_delta.zig").PacketScratch.init(states.len, channels, width);
    var scratch = try allocOperationScratch(self, scratch_layout.bytes);
    defer releaseDeviceBuffer(self, &scratch);
    params.conv = scratch.ptr;
    params.core = scratch.ptr + scratch_layout.core_offset;
    params.out = tensorFromCt(output).buffer.ptr;
    for (states) |state| state.failed = true;
    try self.lighton.recurrent.runBatch(&self.ctx, &params, self.lighton.fused_batch_recurrent, self.lighton.cached_recurrent_gates);
    for (states) |state| {
        std.mem.swap(buffer_mod.DeviceBuffer, &state.history[0], &state.history[1]);
        state.failed = false;
    }
    return output;
}

pub fn gatedDeltaLinearCoreRaggedBatch(cb: *const ops.ComputeBackend, states: []const *@import("gated_delta.zig").State, lengths: []const usize, request: anytype) !?CT {
    if (comptime !cuda_enabled) return null;
    if (!supportsRaggedCoreRows(cb, states.len) or states.len == 1) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return error.CudaGraphCaptureUnsafeTempAlloc;
    if (lengths.len != states.len) return error.InvalidTensorShape;
    if (!@import("gated_delta.zig").packetGeometrySupported(request.key_heads, request.value_heads, request.dim, request.value_dim, request.conv_kernel)) return null;
    if (!std.math.isFinite(request.eps) or request.eps <= 0) return error.InvalidTensorShape;
    const kh = request.key_heads;
    const vh = request.value_heads;
    const channels = (2 * kh + vh) * 128;
    const width = vh * 128;
    const packet_rows_limit = @import("gated_delta.zig").max_packet_rows;
    var rows: usize = 0;
    var largest_packet_rows: usize = 0;
    var current_packet_rows: usize = 0;
    for (lengths, 0..) |n, index| {
        if (n == 0 or n > 4096 - rows) return error.InvalidTensorShape;
        if (index % packet_rows_limit == 0) current_packet_rows = 0;
        rows += n;
        current_packet_rows += n;
        largest_packet_rows = @max(largest_packet_rows, current_packet_rows);
    }
    const inputs = [_]CT{ request.mixed, request.z, request.beta, request.a };
    const counts = [_]usize{ rows * channels, rows * width, rows * vh, rows * vh };
    for (inputs, counts) |input, count| {
        const tensor = tensorFromCt(input);
        try ensureF32(tensor);
        if (tensor.elem_count != count or tensor.buffer.len < count * 4) return error.InvalidTensorShape;
        if (tensor.strict_resident_training) return null;
    }
    const weights = [_]CT{ request.conv_weight, request.a_log, request.dt_bias, request.norm_weight };
    const weight_counts = [_]usize{ channels * 4, vh, vh, 128 };
    for (weights, weight_counts) |weight, count| {
        const tensor = tensorFromCt(weight);
        if (tensor.quant_type != null or (tensor.dtype != .f32 and tensor.dtype != .bf16 and tensor.dtype != .f16)) return error.UnsupportedTensorType;
        if (tensor.elem_count != count or tensor.buffer.len < count * tensor.dtype.byteSize()) return error.InvalidTensorShape;
        // One shared immutable checkpoint supplies every page. Mutable
        // aliases keep the existing independently snapshotted fallback.
        if (!isImmutableResidentWeight(self, tensor)) return null;
    }
    for (states, 0..) |state, index| {
        if (state.failed) return error.CudaRecurrentStateInvalid;
        for (states[0..index]) |prior| if (prior == state or
            (state.recurrent.ptr != 0 and prior.recurrent.ptr == state.recurrent.ptr)) return error.InvalidTensorShape;
        if (state.ctx != null and (state.ctx != &self.ctx or state.key_heads != kh or state.value_heads != vh)) return error.InvalidTensorShape;
        for (weights, 0..) |weight, wi| {
            if (state.weight_sources[wi] != 0 and state.weight_sources[wi] != tensorFromCt(weight).buffer.ptr) return error.InvalidTensorShape;
            if (state.weights[wi].ptr != 0 and state.weights[wi].len < weight_counts[wi] * 4) return error.CudaRecurrentStateInvalid;
            if (state.initialized and state.weights[wi].ptr == 0) return error.CudaRecurrentStateInvalid;
        }
        for (state.history) |history| if ((history.ptr != 0 and history.len < channels * 16) or (state.initialized and history.ptr == 0)) return error.CudaRecurrentStateInvalid;
        if ((state.recurrent.ptr != 0 and state.recurrent.len < vh * 128 * 128 * 4) or (state.initialized and state.recurrent.ptr == 0)) return error.CudaRecurrentStateInvalid;
    }
    const fused_decode = self.lighton.fused_gdn_decode_enabled and self.ctx.info.compute_major >= 8;
    const only_decode = fused_decode and rows == states.len;
    // Packets submit in stream order. Each packet consumes its own
    // intermediate results before the next can overwrite the bank.
    const scratch_layout = if (only_decode) null else try @import("gated_delta.zig").PacketScratch.init(largest_packet_rows, channels, width);
    try self.lighton.recurrent.init(&self.ctx);
    const pre_admitted = if (@hasField(@TypeOf(request), "device_state_admitted")) request.device_state_admitted else false;
    for (states) |state| try self.prepareLightOnRecurrentState(state, weights, weight_counts, kh, vh, pre_admitted);
    const output = try recurrentLayerOutput(self, rows, width, inputs);
    errdefer cb.free(output);
    var scratch = if (scratch_layout) |layout| try allocOperationScratch(self, layout.bytes) else buffer_mod.DeviceBuffer{};
    defer releaseDeviceBuffer(self, &scratch);
    var packets: [2]@import("gated_delta.zig").RaggedParams = undefined;
    var packet_rows: [2]u32 = @splat(0);
    var packet_count: usize = 0;
    var first: usize = 0;
    var row_offset: usize = 0;
    while (first < states.len) {
        const end: usize = @min(first + packet_rows_limit, states.len);
        var group_rows: usize = 0;
        for (lengths[first..end]) |length| group_rows += length;
        var params = @import("gated_delta.zig").RaggedParams{ .base = .{
            .mixed = tensorFromCt(request.mixed).buffer.ptr + row_offset * channels * 4,
            .conv_weight = states[first].weights[0].ptr,
            .conv = scratch.ptr,
            .z = tensorFromCt(request.z).buffer.ptr + row_offset * width * 4,
            .beta = tensorFromCt(request.beta).buffer.ptr + row_offset * vh * 4,
            .a = tensorFromCt(request.a).buffer.ptr + row_offset * vh * 4,
            .a_log = states[first].weights[1].ptr,
            .dt_bias = states[first].weights[2].ptr,
            .core = if (scratch_layout) |layout| scratch.ptr + layout.core_offset else 0,
            .norm_weight = states[first].weights[3].ptr,
            .out = tensorFromCt(output).buffer.ptr + row_offset * width * 4,
            .key_heads = @intCast(kh),
            .value_heads = @intCast(vh),
            .items = @intCast(end - first),
            .eps = request.eps,
        } };
        var offset: usize = 0;
        for (states[first..end], lengths[first..end], 0..) |state, n, index| {
            params.offsets[index] = @intCast(offset);
            params.lengths[index] = @intCast(n);
            params.initialized[index] = @intFromBool(state.initialized);
            params.base.pages[index] = .{ .history = state.history[0].ptr, .next_history = state.history[1].ptr, .state = state.recurrent.ptr };
            offset += n;
        }
        packets[packet_count] = params;
        packet_rows[packet_count] = @intCast(group_rows);
        packet_count += 1;
        row_offset += group_rows;
        first = end;
    }
    for (states) |state| state.failed = true;
    for (packets[0..packet_count], packet_rows[0..packet_count]) |*params, count| {
        try self.lighton.recurrent.runRaggedWithDecodeFusion(&self.ctx, params, count, fused_decode);
    }
    for (states) |state| {
        std.mem.swap(buffer_mod.DeviceBuffer, &state.history[0], &state.history[1]);
        state.initialized = true;
        state.failed = false;
    }
    return output;
}

pub fn gatedDeltaLinearCorePrefillBatch(cb: *const ops.ComputeBackend, states: []const *@import("gated_delta.zig").State, request: anytype) !?CT {
    if (comptime !cuda_enabled) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    const wide = platform.env.getenvBool("ANTFLY_LIGHTONOCR3_CUDA_WIDE_MICROBATCHES");
    const item_limit: usize = if (wide) 16 else 8;
    const row_limit: usize = if (wide) 8192 else 4096;
    if (!self.lighton.prefix_batch_enabled or self.capability_profile != .lightonocr3 or states.len < 2 or states.len > item_limit) return null;
    if (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return error.CudaGraphCaptureUnsafeTempAlloc;
    const n = request.seq_len;
    if (n < 2 or n > row_limit / states.len or !@import("gated_delta.zig").packetGeometrySupported(request.key_heads, request.value_heads, request.dim, request.value_dim, request.conv_kernel)) return null;
    if (!std.math.isFinite(request.eps) or request.eps <= 0) return error.InvalidTensorShape;
    const kh = request.key_heads;
    const vh = request.value_heads;
    const channels = (2 * kh + vh) * 128;
    const width = vh * 128;
    const rows = states.len * n;
    const inputs = [_]CT{ request.mixed, request.z, request.beta, request.a };
    const counts = [_]usize{ rows * channels, rows * width, rows * vh, rows * vh };
    for (inputs, counts) |input, count| {
        const t = tensorFromCt(input);
        try ensureF32(t);
        if (t.elem_count != count or t.buffer.len < count * 4) return error.InvalidTensorShape;
    }
    const weights = [_]CT{ request.conv_weight, request.a_log, request.dt_bias, request.norm_weight };
    const weight_counts = [_]usize{ channels * 4, vh, vh, 128 };
    for (weights, weight_counts) |weight, count| {
        const t = tensorFromCt(weight);
        if (t.quant_type != null or (t.dtype != .f32 and t.dtype != .bf16 and t.dtype != .f16)) return error.UnsupportedTensorType;
        if (t.elem_count != count or t.buffer.len < count * t.dtype.byteSize()) return error.InvalidTensorShape;
    }
    // All pages must be fresh/reset and independently owned. Qualify the
    // entire cohort before allocating or changing any page's state.
    var fresh = true;
    for (states, 0..) |state, i| {
        if (state.failed) return error.CudaRecurrentStateInvalid;
        for (states[0..i]) |prior| if (prior == state or
            (state.recurrent.ptr != 0 and prior.recurrent.ptr == state.recurrent.ptr)) return error.InvalidTensorShape;
        if (state.ctx != null and (state.ctx != &self.ctx or state.key_heads != kh or state.value_heads != vh)) return error.InvalidTensorShape;
        for (weights, 0..) |weight, w| {
            if (state.weight_sources[w] != 0 and state.weight_sources[w] != tensorFromCt(weight).buffer.ptr) return error.InvalidTensorShape;
        }
        fresh = fresh and !state.initialized;
    }
    if (!fresh) return null;
    try self.lighton.recurrent.init(&self.ctx);
    const pre_admitted = if (@hasField(@TypeOf(request), "device_state_admitted")) request.device_state_admitted else false;
    for (states) |state| try self.prepareLightOnRecurrentState(state, weights, weight_counts, kh, vh, pre_admitted);
    const output = (try allocUninitF32ShapeOp(self, &.{ @intCast(rows), @intCast(width) })).?;
    errdefer cb.free(output);
    const scratch_layout = try @import("gated_delta.zig").PacketScratch.init(rows, channels, width);
    var scratch = try allocOperationScratch(self, scratch_layout.bytes);
    defer releaseDeviceBuffer(self, &scratch);
    var params = @import("gated_delta.zig").PrefixBatchParams{
        .base = .{
            .mixed = tensorFromCt(request.mixed).buffer.ptr,
            .conv_weight = states[0].weights[0].ptr,
            .conv = scratch.ptr,
            .z = tensorFromCt(request.z).buffer.ptr,
            .beta = tensorFromCt(request.beta).buffer.ptr,
            .a = tensorFromCt(request.a).buffer.ptr,
            .a_log = states[0].weights[1].ptr,
            .dt_bias = states[0].weights[2].ptr,
            .core = scratch.ptr + scratch_layout.core_offset,
            .norm_weight = states[0].weights[3].ptr,
            .out = tensorFromCt(output).buffer.ptr,
            .key_heads = @intCast(kh),
            .value_heads = @intCast(vh),
            .items = @intCast(states.len),
            .eps = request.eps,
        },
        .seq = @intCast(n),
    };
    for (states, 0..) |state, i| params.base.pages[i] = .{ .history = state.history[0].ptr, .next_history = state.history[1].ptr, .state = state.recurrent.ptr };
    for (states) |state| state.failed = true;
    try self.lighton.recurrent.runPrefixBatchWithSharedQk(&self.ctx, &params, self.lighton.prefix_shared_qk_enabled);
    for (states) |state| {
        std.mem.swap(buffer_mod.DeviceBuffer, &state.history[0], &state.history[1]);
        state.initialized = true;
        state.failed = false;
    }
    return output;
}

pub fn canStartChunk(self: *const CudaCompute, n: usize, kh: usize, vh: usize) bool {
    const fused = self.decider.grouped_chunk16 and (vh == 32 or vh == 48);
    return self.decider.cuda and !self.strict_f32_weights and
        (n >= 256 or (fused and n >= 128)) and kh == 16 and (vh == 32 or vh == 48) and
        !platform.env.getenvBool("ANTFLY_DECIDER_CUDA_DISABLE_CHUNK_CORE");
}

/// The schedule of a multi-row recurrent prefix (dim 128, kernel 4). The
/// GB10 16/16-head (0.8B) and 16/32-head (4B) prefixes use one block per
/// token and head. Its
/// convolution, normalization tree and gate rounding are identical to the
/// serial schedule; singleton decode stays on its existing policy in
/// `Module.run`. The eager prefill core and a planned prompt chunk
/// (`gatedDeltaStepOp` over several rows) take the same schedule, so a
/// planned chunk gives the eager prefill's bits.
fn prefixSchedule(self: *const CudaCompute, kh: usize, vh: usize) @import("gated_delta.zig").PrefixSchedule {
    const measured_prefix = self.ctx.info.compute_major == 12 and self.ctx.info.compute_minor == 1 and kh == 16 and (vh == 16 or vh == 32);
    const parallel_prefix = self.capability_profile == .lightonocr3 and (self.decider.cuda or (self.lighton.parallel_prefix orelse measured_prefix));
    const recurrent = @import("gated_delta.zig");
    if (!parallel_prefix) return .serial;
    if (!self.decider.cuda and self.lighton.prefix_shared_qk_enabled and recurrent.packetGeometrySupported(kh, vh, 128, 128, 4)) return .parallel_shared_qk;
    return .parallel;
}

pub fn gatedDeltaLinearCore(cb: *const ops.ComputeBackend, state: *@import("gated_delta.zig").State, request: anytype) !?CT {
    if (comptime !cuda_enabled) return null;
    if (cb.kind() != .cuda) return null;
    if (state.failed) return error.CudaRecurrentStateInvalid;
    if (request.dim != 128 or request.value_dim != 128 or request.conv_kernel != 4) {
        if (state.initialized) return error.InvalidTensorShape;
        return null;
    }
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return error.CudaGraphCaptureUnsafeTempAlloc;
    const n = request.seq_len;
    const kh = request.key_heads;
    const vh = request.value_heads;
    if (n == 0 or kh == 0 or vh == 0 or vh % kh != 0 or kh > 256 or vh > 256 or n > @import("gated_delta.zig").maxPrefixTokens((2 * kh + vh) * 128) or !std.math.isFinite(request.eps) or request.eps <= 0) return error.InvalidTensorShape;
    // An initialized, independently funded page already has the exact
    // history, recurrent matrix and immutable side weights accepted by the
    // device packet. Send one real page; the scalar head and KV operations
    // keep their existing arithmetic. A declined packet has changed no state.
    const pre_admitted = if (@hasField(@TypeOf(request), "device_state_admitted")) request.device_state_admitted else false;
    const temporary_budget = if (cb.call_context) |active| active.recurrent_state else null;
    if (n == 1 and state.initialized and pre_admitted and temporary_budget == null and state.temporary_budget == null and
        request.destination == null and self.lighton.fused_gdn_decode_enabled and self.lighton.cached_recurrent_gates)
    {
        if (try gatedDeltaLinearCoreBatch(cb, &.{state}, request)) |core| return core;
    }
    const channels = (2 * kh + vh) * 128;
    const width = vh * 128;
    const inputs = [_]CT{ request.mixed, request.z, request.beta, request.a };
    const counts = [_]usize{ n * channels, n * width, n * vh, n * vh };
    for (inputs, counts) |input, count| {
        const tensor = tensorFromCt(input);
        try ensureF32(tensor);
        if (tensor.elem_count != count or tensor.buffer.len < count * 4) return error.InvalidTensorShape;
    }
    const weights = [_]CT{ request.conv_weight, request.a_log, request.dt_bias, request.norm_weight };
    const weight_counts = [_]usize{ channels * 4, vh, vh, 128 };
    for (weights, weight_counts, 0..) |weight, count, i| {
        const tensor = tensorFromCt(weight);
        if (tensor.quant_type != null or (tensor.dtype != .f32 and tensor.dtype != .bf16 and tensor.dtype != .f16)) return error.UnsupportedTensorType;
        if (tensor.elem_count != count or tensor.buffer.len < count * tensor.dtype.byteSize()) return error.InvalidTensorShape;
        if (state.weight_sources[i] != 0 and state.weight_sources[i] != tensor.buffer.ptr) return error.InvalidTensorShape;
    }
    if (state.ctx) |ctx| {
        if (ctx != &self.ctx or state.key_heads != kh or state.value_heads != vh) return error.InvalidTensorShape;
    }
    const fused = self.decider.grouped_chunk16 and (vh == 32 or vh == 48);
    const decider_chunk = !state.initialized and canStartChunk(self, n, kh, vh);
    const defer_norm = if (@hasField(@TypeOf(request), "defer_chunk_norm")) request.defer_chunk_norm else false;
    if (defer_norm and !decider_chunk) return error.InvalidTensorShape;
    const consume_mixed = if (@hasField(@TypeOf(request), "decider_consume_mixed")) request.decider_consume_mixed else false;
    if (decider_chunk and consume_mixed) {
        const source = tensorFromCt(request.mixed).buffer;
        for (inputs[1..] ++ weights) |input| {
            const other = tensorFromCt(input).buffer;
            if (source.ptr < other.ptr + other.len and other.ptr < source.ptr + counts[0] * 4) return error.InvalidTensorShape;
        }
    }
    if (request.destination) |destination| {
        const tensor = tensorFromCt(destination);
        try ensureF32(tensor);
        if (tensor.elem_count != n * width or tensor.buffer.len < n * width * 4) return error.InvalidTensorShape;
        const written = try tensor.buffer.borrowRange(0, n * width * 4);
        for (inputs ++ weights) |input| if (stageBufferOverlap(written, tensorFromCt(input).buffer)) return error.InvalidTensorShape;
        for (state.history ++ state.weights ++ .{state.recurrent}) |live| if (stageBufferOverlap(written, live)) return error.InvalidTensorShape;
    }
    try self.lighton.recurrent.init(&self.ctx);
    if (temporary_budget) |budget| {
        const is_temporary = if (@hasField(@TypeOf(request), "temporary_state")) request.temporary_state else false;
        if (!is_temporary) return error.PersistentRecurrentStateCannotBorrowInvocationPeak;
        if (state.ctx != null and state.temporary_budget != budget) return error.ForeignRecurrentStateBudget;
        try validateTemporaryRecurrentBackend(cb, budget);
    }
    try self.prepareLightOnRecurrentStateWithBudget(state, weights, weight_counts, kh, vh, pre_admitted, temporary_budget);
    const shape = [_]i32{ @intCast(n), @intCast(width) };
    const output = if (request.destination) |destination| try borrowModelConstant(self, tensorFromCt(destination)) else (try allocUninitF32ShapeOp(self, &shape)).?;
    errdefer cb.free(output);
    // The normalization reads its whole 128-value head before publishing
    // to that same head. Only the cached-gate scan needs a separate core
    // plane, since independent column blocks still read gates from output.
    const separate_core = self.lighton.cached_recurrent_gates and !decider_chunk;
    const layout = try @import("gated_delta.zig").PacketScratch.init(n, channels, if (separate_core) width else 0);
    var scratch = try allocDecoderOperationScratch(self, n, layout.bytes);
    defer releaseDeviceBuffer(self, &scratch);
    const core_ptr = if (separate_core) scratch.ptr + layout.core_offset else tensorFromCt(output).buffer.ptr;
    state.failed = true;
    var operation_profile = beginOperationProfile(self, .recurrent_core, .recurrent_core, n);
    defer if (operation_profile) |*scope| scope.end();
    const pointers = [14]driver_mod.CUdeviceptr{
        tensorFromCt(request.mixed).buffer.ptr, state.weights[0].ptr,
        state.history[0].ptr,                   state.history[1].ptr,
        scratch.ptr,                            tensorFromCt(request.beta).buffer.ptr,
        tensorFromCt(request.a).buffer.ptr,     state.weights[1].ptr,
        state.weights[2].ptr,                   state.recurrent.ptr,
        core_ptr,                               tensorFromCt(request.z).buffer.ptr,
        state.weights[3].ptr,                   tensorFromCt(output).buffer.ptr,
    };
    if (decider_chunk) {
        // One block per head retains the entire state in registers. Only
        // the portable two-kernel schedule needs global intermediate planes.
        const delta = @import("families/qwen35/decider/delta.zig");
        const chunk_layout = if (fused) std.mem.zeroes(delta.Layout) else try delta.layout(n, vh);
        // Only Decider's private caller grants consumption of this projected
        // input. Prefix convolution finishes reading it on ctx.stream
        // before chunk preparation reuses its storage. Other callers keep
        // the ordinary immutable-input contract and separately owned arena.
        const reuse_mixed = consume_mixed and chunk_layout.total <= counts[0] * 4;
        var arena: buffer_mod.DeviceBuffer = .{};
        defer if (arena.ptr != 0 and !reuse_mixed) releaseDeviceBuffer(self, &arena);
        var regions: [5]buffer_mod.DeviceBuffer = @splat(.{});
        if (!fused) {
            arena = if (reuse_mixed)
                try tensorFromCt(request.mixed).buffer.borrowRange(0, chunk_layout.total)
            else
                try allocOperationScratch(self, chunk_layout.total);
            for (&regions, chunk_layout.offsets, chunk_layout.sizes) |*region, offset, size| region.* = try arena.borrowRange(offset, size);
        }
        try self.lighton.recurrent.prepareDecider(&self.ctx, pointers, n, kh, vh);
        try self.decider.delta.run(&self.ctx, .{
            .conv = pointers[4],
            .gates = pointers[13],
            .w = regions[0].ptr,
            .attention = regions[1].ptr,
            .scaled_k = regions[2].ptr,
            .u = regions[3].ptr,
            .decay = regions[4].ptr,
            .state = pointers[9],
            .out = pointers[10],
            .tokens = @intCast(n),
            .heads = @intCast(vh),
        }, fused);
        if (!defer_norm) try self.lighton.recurrent.finishDecider(&self.ctx, pointers, n, vh, request.eps);
    } else {
        try self.lighton.recurrent.run(&self.ctx, pointers, n, kh, vh, state.initialized, request.eps, self.lighton.cached_recurrent_gates, prefixSchedule(self, kh, vh));
    }
    std.mem.swap(buffer_mod.DeviceBuffer, &state.history[0], &state.history[1]);
    state.initialized = true;
    state.failed = false;
    return output;
}

/// `ComputeBackend.depthwiseGatedDelta` over packed sequences on the Decider
/// chunk schedule: each sequence runs `gatedDeltaLinearCore` from a zero
/// history into its rows of one output. With a projection, the core's gated
/// norm moves into the projection's staging (`gated_projection.Residual`)
/// when every sequence takes the chunk schedule; otherwise the normalized
/// core is projected and added. Backends serve the packed form; a request
/// without `segments` declines, so single-sequence callers keep their paths.
pub fn depthwiseGatedDeltaOp(ctx: *anyopaque, request: *const ops.DepthwiseGatedDeltaRequest) anyerror!?CT {
    if (comptime !cuda_enabled) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (request.segments.len == 0 or !self.decider.cuda) return null;
    try request.validate();
    const geometry = request.geometry;
    if (geometry.key_dim != 128 or geometry.value_dim != 128 or request.kernel != 4) return null;
    const cb = self.computeBackend();
    const n: usize = geometry.rows;
    const kh: usize = geometry.key_heads;
    const vh: usize = geometry.value_heads;
    const channels = (2 * kh + vh) * 128;
    const width = vh * 128;
    const Residual = @import("gated_projection.zig").Residual;
    const projection: ?Residual = fused: {
        const matrix = request.projection orelse break :fused null;
        if (n < 1024) break :fused null;
        const plan = (try Residual.bind(&cb, request.residual.?, matrix, n, width, request.hidden)) orelse break :fused null;
        for (0..request.segmentCount()) |i| if (!canStartChunk(self, request.segment(i)[1], kh, vh)) break :fused null;
        break :fused plan;
    };
    const core = (try allocUninitF32ShapeOp(self, &.{ @intCast(n), @intCast(width) })).?;
    var core_owned = true;
    defer if (core_owned) freeTensor(self, core);
    // One page for every sequence, reset between them: the side weights
    // stay staged once, and the last sequence's norm weight feeds the
    // fused projection.
    var state: @import("gated_delta.zig").State = .{};
    defer state.deinit();
    for (0..request.segmentCount()) |i| {
        const start, const len = request.segment(i);
        const views = [_]CT{
            try cuda_compute.sliceRows2DOp(self, request.mixed, start, len, channels),
            try cuda_compute.sliceRows2DOp(self, request.z, start, len, width),
            try cuda_compute.sliceRows2DOp(self, request.beta, start, len, vh),
            try cuda_compute.sliceRows2DOp(self, request.a, start, len, vh),
            try cuda_compute.sliceRows2DOp(self, core, start, len, width),
        };
        defer for (views) |view| freeTensor(self, view);
        state.reset();
        const out = (try gatedDeltaLinearCore(&cb, &state, .{
            .destination = @as(?CT, views[4]),
            .decider_consume_mixed = request.consume_mixed,
            .defer_chunk_norm = projection != null,
            .mixed = views[0],
            .z = views[1],
            .beta = views[2],
            .a = views[3],
            .conv_weight = request.conv_weight,
            .a_log = request.a_log,
            .dt_bias = request.dt_bias,
            .norm_weight = request.norm_weight,
            .seq_len = len,
            .key_heads = kh,
            .value_heads = vh,
            .dim = @as(usize, 128),
            .value_dim = @as(usize, 128),
            .conv_kernel = @as(usize, 4),
            .eps = request.eps,
        })) orelse return error.DeciderDeltaNetCoreUnavailable;
        freeTensor(self, out);
    }
    if (projection) |plan| return try plan.run(core, .{ .rms_silu = .{ .z = request.z, .norm = state.weights[3], .eps = request.eps } });
    const matrix = request.projection orelse {
        core_owned = false;
        return core;
    };
    const projected = try cb.linearNoBias(core, matrix, n, width, request.hidden);
    defer freeTensor(self, projected);
    return try cb.add(projected, request.residual.?);
}

/// An f32 device copy of an immutable side weight, kept for the context's
/// life: the step reads them every token. F32 weights are read in place.
fn gatedDeltaStepWeight(self: *CudaCompute, weight: CT, count: usize) !?buffer_mod.DeviceBuffer {
    const tensor = tensorFromCt(weight);
    if (tensor.quant_type != null or tensor.elem_count != count) return error.InvalidTensorShape;
    if (tensor.dtype == .f32) return tensor.buffer;
    if (tensor.dtype != .bf16 and tensor.dtype != .f16) return error.UnsupportedTensorType;
    if (self.gated_delta_step_weights.get(tensor.buffer.ptr)) |cached| return cached;
    var owned = allocRetainedDeviceBuffer(self, count * 4) catch |err| switch (err) {
        error.CudaGraphCaptureUnsafeTempAlloc => return null,
        else => return err,
    };
    errdefer releaseDeviceBuffer(self, &owned);
    try self.scalar_clamp_kernel.widen16Bit(&self.ctx, tensor.buffer.ptr, owned.ptr, count, tensor.dtype == .bf16);
    try self.gated_delta_step_weights.put(self.allocator, tensor.buffer.ptr, owned);
    return owned;
}

/// `ComputeBackend.gatedDeltaStep` over caller-owned state tensors. The
/// recurrence reads one conv history and writes the next, as in eager
/// decode; it advances the recurrent matrix in place, so a distinct
/// `recurrent_out` starts as a copy of `recurrent_in`.
pub fn gatedDeltaStepOp(ctx: *anyopaque, request: *const ops.GatedDeltaStepRequest) anyerror!?CT {
    if (comptime !cuda_enabled) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    // The generated step (lib/tile gated_delta_step) serves every head map
    // and gate; the qualified LightOnOCR module, grouped heads with SiLU.
    const tile = request.head_map != .grouped or request.gate != .silu or
        platform.env.getenvBool("ANTFLY_CUDA_GATED_DELTA_TILE");
    if (request.key_head_dim != 128 or request.value_head_dim != 128 or request.kernel != 4) return null;
    const n = request.rows;
    const kh = request.key_heads;
    const vh = request.value_heads;
    if (n == 0 or kh == 0 or vh == 0 or vh % kh != 0 or kh > 256 or vh > 256 or n > @import("gated_delta.zig").maxPrefixTokens((2 * kh + vh) * 128) or !std.math.isFinite(request.eps) or request.eps <= 0) return error.InvalidTensorShape;
    const channels = (2 * kh + vh) * 128;
    const width = vh * 128;
    const inputs = [_]CT{ request.mixed, request.z, request.beta, request.a };
    const counts = [_]usize{ n * channels, n * width, n * vh, n * vh };
    for (inputs, counts) |input, count| {
        const tensor = tensorFromCt(input);
        try ensureF32(tensor);
        if (tensor.elem_count != count or tensor.buffer.len < count * 4) return error.InvalidTensorShape;
    }
    const conv_in = tensorFromCt(request.conv_in);
    const conv_out = tensorFromCt(request.conv_out);
    const recurrent_in = tensorFromCt(request.recurrent_in);
    const recurrent_state = tensorFromCt(request.recurrent_out);
    for ([_]*const cuda_compute.CudaTensor{ conv_in, conv_out, recurrent_in, recurrent_state }) |tensor| try ensureF32(tensor);
    if (conv_in.elem_count != channels * 4 or conv_out.elem_count != channels * 4 or
        recurrent_in.elem_count != vh * 128 * 128 or recurrent_state.elem_count != vh * 128 * 128) return error.InvalidTensorShape;
    if (conv_in.buffer.ptr == conv_out.buffer.ptr) return error.InvalidTensorShape;
    var weights: [4]buffer_mod.DeviceBuffer = undefined;
    for ([_]CT{ request.conv_weight, request.a_log, request.dt_bias, request.norm_weight }, [_]usize{ channels * 4, vh, vh, 128 }, &weights) |weight, count, *out| {
        out.* = (try gatedDeltaStepWeight(self, weight, count)) orelse return null;
    }
    if (tile) {
        const shape = [_]i32{ @intCast(n), @intCast(width) };
        const output = (try allocUninitF32ShapeOp(self, &shape)).?;
        errdefer freeTensor(self, output);
        try self.kernels.launchGatedDeltaStep(&self.ctx, .{
            tensorFromCt(request.mixed).buffer.ptr, tensorFromCt(request.z).buffer.ptr,
            tensorFromCt(request.beta).buffer.ptr,  tensorFromCt(request.a).buffer.ptr,
            weights[0].ptr,                         weights[1].ptr,
            weights[2].ptr,                         weights[3].ptr,
            conv_in.buffer.ptr,                     conv_out.buffer.ptr,
            recurrent_in.buffer.ptr,                recurrent_state.buffer.ptr,
            tensorFromCt(output).buffer.ptr,
        }, @intCast(n), @intCast(kh), @intCast(vh), request.head_map == .tiled, request.gate == .sigmoid, request.eps);
        return output;
    }
    try self.lighton.recurrent.init(&self.ctx);
    // A prompt chunk (several rows) runs the eager prefill core's program:
    // its cached gates and prefix schedule (`prefixSchedule`), so a planned
    // chunk's state and output are the eager prefill's bits. A zeroed slot
    // reads as the eager core's uninitialized history and matrix (both
    // substitute +0). One row keeps the step's serial program.
    const prefix = n > 1;
    const cached_gates = prefix and self.lighton.cached_recurrent_gates;
    const layout = try @import("gated_delta.zig").PacketScratch.init(n, channels, if (cached_gates) width else 0);
    var scratch = try allocDecoderOperationScratch(self, n, layout.bytes);
    defer releaseDeviceBuffer(self, &scratch);
    if (recurrent_in.buffer.ptr != recurrent_state.buffer.ptr)
        try copyFromDeviceTracked(self, recurrent_state.buffer, recurrent_in.buffer, vh * 128 * 128 * 4);
    const shape = [_]i32{ @intCast(n), @intCast(width) };
    const output = (try allocUninitF32ShapeOp(self, &shape)).?;
    errdefer freeTensor(self, output);
    // With cached gates the convolution leaves the gates in the output and
    // the core goes to its own plane, as in `gatedDeltaLinearCore`.
    const core_ptr = if (cached_gates) scratch.ptr + layout.core_offset else tensorFromCt(output).buffer.ptr;
    const pointers = [14]driver_mod.CUdeviceptr{
        tensorFromCt(request.mixed).buffer.ptr, weights[0].ptr,
        conv_in.buffer.ptr,                     conv_out.buffer.ptr,
        scratch.ptr,                            tensorFromCt(request.beta).buffer.ptr,
        tensorFromCt(request.a).buffer.ptr,     weights[1].ptr,
        weights[2].ptr,                         recurrent_state.buffer.ptr,
        core_ptr,                               tensorFromCt(request.z).buffer.ptr,
        weights[3].ptr,                         tensorFromCt(output).buffer.ptr,
    };
    try self.lighton.recurrent.run(&self.ctx, pointers, n, kh, vh, true, request.eps, cached_gates, if (prefix) prefixSchedule(self, kh, vh) else .serial);
    return output;
}

/// Make a layer's device state before any eager core ran (the CUDA side of
/// `gpt.PlainRecurrentState.writeBack` for a sequence whose prompt chunks
/// were planned): `ensureLightOnRecurrentState`. `pre_admitted`: the
/// sequence's device-only state, whose envelope its owner already admitted
/// (the eager core's `device_state_admitted`).
pub fn ensureState(cb: *const ops.ComputeBackend, state: *@import("gated_delta.zig").State, key_heads: usize, value_heads: usize, dim: usize, kernel: usize, pre_admitted: bool) !void {
    if (comptime !cuda_enabled) return error.UnsupportedOperation;
    if (cb.kind() != .cuda) return error.UnsupportedOperation;
    if (dim != 128 or kernel != 4 or key_heads == 0 or value_heads == 0 or value_heads % key_heads != 0) return error.InvalidTensorShape;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    try self.ensureLightOnRecurrentState(state, key_heads, value_heads, pre_admitted);
}

/// Borrowed views of a prefilled page's current history and recurrent
/// matrix, the state operands of `gatedDeltaStep`.
pub fn stateViews(cb: *const ops.ComputeBackend, state: *@import("gated_delta.zig").State) !?[2]CT {
    if (comptime !cuda_enabled) return null;
    if (cb.kind() != .cuda or !state.initialized or state.failed or state.history[0].ptr == 0 or state.recurrent.ptr == 0) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    const channels = (2 * state.key_heads + state.value_heads) * 128;
    var views: [2]CT = undefined;
    for ([_]buffer_mod.DeviceBuffer{ state.history[0], state.recurrent }, [_][2]usize{ .{ channels, 4 }, .{ state.value_heads, 128 * 128 } }, &views, 0..) |buffer, dims, *view, made| {
        errdefer for (views[0..made]) |done| freeTensor(self, done);
        const shape = try self.allocator.alloc(i64, 2);
        errdefer self.allocator.free(shape);
        shape[0] = @intCast(dims[0]);
        shape[1] = @intCast(dims[1]);
        view.* = try createTensor(self, buffer, shape, dims[0] * dims[1]);
        tensorFromCt(view.*).owns_buffer = false;
    }
    return views;
}

test "LightOnOCR3 CUDA prefills independent recurrent pages together without mixing state or widening limits" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const recurrent = @import("gated_delta.zig");
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .lightonocr3;
    compute.lighton.prefix_batch_enabled = true;
    compute.lighton.parallel_prefix = true;
    compute.lighton.cached_recurrent_gates = true;
    const cb = compute.computeBackend();
    const count = 3;
    const seq = 17;
    for ([_]usize{ 16, 32 }) |vh| {
        const kh: usize = 16;
        const channels = (2 * kh + vh) * 128;
        const width = vh * 128;
        var states: [count]recurrent.State = @splat(.{});
        var references: [count]recurrent.State = @splat(.{});
        defer for (&states) |*state| state.deinit();
        defer for (&references) |*state| state.deinit();
        const mixed_values = try a.alloc(f32, count * seq * channels);
        defer a.free(mixed_values);
        for (mixed_values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.017);
        const z_values = try a.alloc(f32, count * seq * width);
        defer a.free(z_values);
        for (z_values, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.013);
        const gate_values = try a.alloc(f32, count * seq * vh);
        defer a.free(gate_values);
        for (gate_values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 11)) * 0.05 - 0.25;
        const conv_values = try a.alloc(f32, channels * 4);
        defer a.free(conv_values);
        for (conv_values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 7)) / 32 - 0.1;
        const alog_values = try a.alloc(f32, vh);
        defer a.free(alog_values);
        @memset(alog_values, -0.8);
        const dt_values = try a.alloc(f32, vh);
        defer a.free(dt_values);
        @memset(dt_values, 0.2);
        const mixed = try cb.fromFloat32Shape(mixed_values, &.{ count * seq, @intCast(channels) });
        defer cb.free(mixed);
        const z = try cb.fromFloat32Shape(z_values, &.{ count * seq, @intCast(width) });
        defer cb.free(z);
        const gates = try cb.fromFloat32Shape(gate_values, &.{ count * seq, @intCast(vh) });
        defer cb.free(gates);
        const conv_weight = try cb.fromFloat32(conv_values);
        defer cb.free(conv_weight);
        const alog = try cb.fromFloat32(alog_values);
        defer cb.free(alog);
        const dt = try cb.fromFloat32(dt_values);
        defer cb.free(dt);
        const norm = try cb.fromFloat32(&@as([128]f32, @splat(1)));
        defer cb.free(norm);
        const Request = struct {
            mixed: CT,
            z: CT,
            beta: CT,
            a: CT,
            conv_weight: CT,
            a_log: CT,
            dt_bias: CT,
            norm_weight: CT,
            seq_len: usize,
            key_heads: usize,
            value_heads: usize,
            dim: usize,
            value_dim: usize,
            conv_kernel: usize,
            eps: f32,
            destination: ?CT,
        };
        var request = Request{ .mixed = mixed, .z = z, .beta = gates, .a = gates, .conv_weight = conv_weight, .a_log = alog, .dt_bias = dt, .norm_weight = norm, .seq_len = @as(usize, seq), .key_heads = kh, .value_heads = vh, .dim = @as(usize, 128), .value_dim = @as(usize, 128), .conv_kernel = @as(usize, 4), .eps = @as(f32, 1e-6), .destination = @as(?CT, null) };
        var pointers = [_]*recurrent.State{ &states[0], &states[1], &states[2] };
        const duplicates = [_]*recurrent.State{ &states[0], &states[0], &states[2] };
        try std.testing.expectError(error.InvalidTensorShape, CudaCompute.gatedDeltaLinearCorePrefillBatch(&cb, &duplicates, request));
        {
            compute.debug_cuda_graph_capture_active = true;
            defer compute.debug_cuda_graph_capture_active = false;
            try std.testing.expectError(error.CudaGraphCaptureUnsafeTempAlloc, CudaCompute.gatedDeltaLinearCorePrefillBatch(&cb, &pointers, request));
        }
        request.seq_len = 8193;
        try std.testing.expect((try CudaCompute.gatedDeltaLinearCorePrefillBatch(&cb, &pointers, request)) == null);
        request.seq_len = seq;
        for (states) |state| try std.testing.expect(state.ctx == null);
        compute.lighton.prefix_shared_qk_enabled = false;
        const output = (try CudaCompute.gatedDeltaLinearCorePrefillBatch(&cb, &pointers, request)).?;
        defer cb.free(output);
        for (0..count) |page| {
            const xx = try cb.sliceRows2D(a, mixed, page * seq, seq, channels);
            defer cb.free(xx);
            const zz = try cb.sliceRows2D(a, z, page * seq, seq, width);
            defer cb.free(zz);
            const gg = try cb.sliceRows2D(a, gates, page * seq, seq, vh);
            defer cb.free(gg);
            var single = request;
            single.mixed = xx;
            single.z = zz;
            single.beta = gg;
            single.a = gg;
            // A fresh tiled prefix uses the batch result as its baseline.
            // Its continuation uses the scalar scan on the same page state.
            const segments: usize = if (page == 0) 2 else 1;
            for (0..segments) |segment| {
                compute.lighton.prefix_shared_qk_enabled = false;
                const baseline = if (segment == 0)
                    try cb.sliceRows2D(a, output, page * seq, seq, width)
                else
                    (try CudaCompute.gatedDeltaLinearCore(&cb, &states[page], single)).?;
                defer cb.free(baseline);
                compute.lighton.prefix_shared_qk_enabled = page == 0;
                const calls = compute.lighton.recurrent.prefix_shared_qk_calls;
                const candidate = (try CudaCompute.gatedDeltaLinearCore(&cb, &references[page], single)).?;
                defer cb.free(candidate);
                try std.testing.expectEqual(calls + @intFromBool(page == 0), compute.lighton.recurrent.prefix_shared_qk_calls);
                const actual = try cb.toFloat32(candidate, a);
                defer a.free(actual);
                const expected = try cb.toFloat32(baseline, a);
                defer a.free(expected);
                try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected), std.mem.sliceAsBytes(actual));
                const lengths = [_]usize{ channels * 4, vh * 128 * 128 };
                const actual_buffers = [_]buffer_mod.DeviceBuffer{ states[page].history[0], states[page].recurrent };
                const expected_buffers = [_]buffer_mod.DeviceBuffer{ references[page].history[0], references[page].recurrent };
                for (lengths, actual_buffers, expected_buffers) |length, actual_buffer, expected_buffer| {
                    const actual_state = try a.alloc(f32, length);
                    defer a.free(actual_state);
                    const expected_state = try a.alloc(f32, length);
                    defer a.free(expected_state);
                    try actual_buffer.copyToHost(&compute.ctx, std.mem.sliceAsBytes(actual_state));
                    try expected_buffer.copyToHost(&compute.ctx, std.mem.sliceAsBytes(expected_state));
                    try compute.ctx.synchronize();
                    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected_state), std.mem.sliceAsBytes(actual_state));
                }
            }
        }
        const calls = compute.lighton.recurrent.prefix_batch_calls;
        try std.testing.expect((try CudaCompute.gatedDeltaLinearCorePrefillBatch(&cb, &pointers, request)) == null);
        try std.testing.expectEqual(calls, compute.lighton.recurrent.prefix_batch_calls);
        states[0].reset();
        try std.testing.expect((try CudaCompute.gatedDeltaLinearCorePrefillBatch(&cb, &pointers, request)) == null);
        states[1].failed = true;
        try std.testing.expectError(error.CudaRecurrentStateInvalid, CudaCompute.gatedDeltaLinearCorePrefillBatch(&cb, &pointers, request));
        states[1].failed = false;
    }
    try std.testing.expectEqual(@as(usize, 2), compute.lighton.recurrent.prefix_batch_calls);
}

test "LightOnOCR3 CUDA 128 page recurrent partitioning preserves both original 64 page packets and rejects cross packet aliases" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const recurrent = @import("gated_delta.zig");
    for ([_]usize{ 16, 32 }) |vh| {
        var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
        defer compute.deinit();
        if (!lightOnDevice(&compute).portableKernels()) return error.SkipZigTest;
        compute.capability_profile = .lightonocr3;
        compute.lighton.recurrent_batch_enabled = true;
        compute.lighton.ragged_recurrent_enabled = true;
        compute.lighton.fused_gdn_decode_enabled = true;
        compute.lighton.state_pool_enabled = false;
        compute.lighton.physical128_enabled = true;
        const cb = compute.computeBackend();
        const channels = (32 + vh) * 128;
        const width = vh * 128;
        const counts = [_]usize{ channels * 4, vh, vh, 128 };
        var weights: [4]CT = undefined;
        for (counts, [_][]const u8{ "wide.conv", "wide.alog", "wide.dt", "wide.norm" }, 0..) |count, name, wi| {
            const values = try a.alloc(f32, count);
            defer a.free(values);
            for (values, 0..) |*v, i| v.* = switch (wi) {
                1 => -0.8,
                2 => 0.1,
                3 => 1,
                else => @as(f32, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) / 64,
            };
            const shape = [_]i64{@intCast(count)};
            const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(values), .dtype = .f32, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertWeightFromTensor(try a.dupe(u8, name), &tensor);
            weights[wi] = try cb.getWeight(name);
        }
        defer for (weights) |weight| cb.free(weight);
        var states: [128]recurrent.State = @splat(.{});
        var references: [128]recurrent.State = @splat(.{});
        defer for (&states) |*state| state.deinit();
        defer for (&references) |*state| state.deinit();
        var pointers: [128]*recurrent.State = undefined;
        var reference_pointers: [128]*recurrent.State = undefined;
        for (0..4) |turn| {
            if (turn == 2) for ([_]usize{ 0, 64, 127 }) |index| {
                for ([_]*recurrent.State{ &states[index], &references[index] }) |state| {
                    state.reset();
                    for ([_]buffer_mod.DeviceBuffer{ state.history[0], state.history[1], state.recurrent }) |buffer|
                        try compute.kernels.launchFillF32(&compute.ctx, buffer, buffer.len / 4, std.math.nan(f32));
                }
            };
            var lengths: [128]usize = @splat(1);
            if (turn == 3) {
                // Sixteen independent continued prefixes span both original
                // 64-page packets alongside 112 one-token decode rows.
                for (0..16) |prefix| lengths[prefix * 7] = 64;
            } else if (turn != 1) {
                lengths[0] = 2;
                lengths[64] = 17;
                lengths[127] = 3;
            }
            var rows: usize = 0;
            for (lengths, 0..) |len, slot| {
                rows += len;
                const page = if (turn == 2) 127 - slot else slot;
                pointers[slot] = &states[page];
                reference_pointers[slot] = &references[page];
            }
            var inputs: [4]CT = undefined;
            var loaded: usize = 0;
            defer for (inputs[0..loaded]) |input| cb.free(input);
            for ([_]usize{ channels, width, vh, vh }, 0..) |dim, ii| {
                const values = try a.alloc(f32, rows * dim);
                defer a.free(values);
                for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i + ii * 17 + turn * 7)) * 0.017) * 0.2;
                inputs[ii] = try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(dim) });
                loaded += 1;
            }
            const request = .{ .mixed = inputs[0], .z = inputs[1], .beta = inputs[2], .a = inputs[3], .conv_weight = weights[0], .a_log = weights[1], .dt_bias = weights[2], .norm_weight = weights[3], .key_heads = @as(usize, 16), .value_heads = vh, .dim = @as(usize, 128), .value_dim = @as(usize, 128), .conv_kernel = @as(usize, 4), .eps = @as(f32, 1e-6), .device_state_admitted = false };
            if (turn == 0) {
                const launches = compute.ctx.stats.kernel_launches;
                compute.lighton.physical128_enabled = false;
                try std.testing.expect((try CudaCompute.gatedDeltaLinearCoreRaggedBatch(&cb, &pointers, &lengths, request)) == null);
                compute.lighton.physical128_enabled = true;
                var aliases = pointers;
                aliases[64] = aliases[0];
                try std.testing.expectError(error.InvalidTensorShape, CudaCompute.gatedDeltaLinearCoreRaggedBatch(&cb, &aliases, &lengths, request));
                var malformed = lengths;
                malformed[127] = 0;
                try std.testing.expectError(error.InvalidTensorShape, CudaCompute.gatedDeltaLinearCoreRaggedBatch(&cb, &pointers, &malformed, request));
                try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
                for (&states) |*state| try std.testing.expect(state.ctx == null);
                // Poison the same independent storage before fresh execution,
                // so untouched inactive history also has a strict bit oracle.
                for (0..128) |index| {
                    compute.lighton.state_pool_enabled = true;
                    try compute.prepareLightOnRecurrentState(&states[index], weights, counts, 16, vh, false);
                    compute.lighton.state_pool_enabled = false;
                    try compute.prepareLightOnRecurrentState(&references[index], weights, counts, 16, vh, false);
                    for ([_]*recurrent.State{ &states[index], &references[index] }) |state| {
                        for ([_]buffer_mod.DeviceBuffer{ state.history[0], state.history[1], state.recurrent }) |buffer|
                            try compute.kernels.launchFillF32(&compute.ctx, buffer, buffer.len / 4, std.math.nan(f32));
                    }
                }
            }
            const before_groups = compute.lighton.recurrent.ragged_batch_calls;
            compute.lighton.state_pool_enabled = true;
            const actual = (try CudaCompute.gatedDeltaLinearCoreRaggedBatch(&cb, &pointers, &lengths, request)) orelse return error.UnsupportedOperation;
            defer cb.free(actual);
            for (states) |state| {
                try std.testing.expect(state.packed_storage.ptr != 0);
                for ([_]buffer_mod.DeviceBuffer{ state.history[0], state.history[1], state.recurrent }) |view| {
                    try std.testing.expect(view.borrowed and view.allocation_bytes == 0);
                    try std.testing.expect(view.ptr >= state.packed_storage.ptr and view.ptr + view.len <= state.packed_storage.ptr + state.packed_storage.len);
                }
            }
            compute.lighton.state_pool_enabled = false;
            try std.testing.expectEqual(before_groups + 2, compute.lighton.recurrent.ragged_batch_calls);
            const got = try cb.toFloat32(actual, a);
            defer a.free(got);
            var offset: usize = 0;
            for (0..2) |group| {
                var group_rows: usize = 0;
                for (lengths[group * 64 ..][0..64]) |len| group_rows += len;
                var views: [4]CT = undefined;
                var view_count: usize = 0;
                defer for (views[0..view_count]) |view| cb.free(view);
                for (inputs, [_]usize{ channels, width, vh, vh }, 0..) |input, dim, ii| {
                    views[ii] = try cb.sliceRows2D(a, input, offset, group_rows, dim);
                    view_count += 1;
                }
                var narrow = request;
                narrow.mixed = views[0];
                narrow.z = views[1];
                narrow.beta = views[2];
                narrow.a = views[3];
                const expected = (try CudaCompute.gatedDeltaLinearCoreRaggedBatch(&cb, reference_pointers[group * 64 ..][0..64], lengths[group * 64 ..][0..64], narrow)) orelse return error.UnsupportedOperation;
                defer cb.free(expected);
                const want = try cb.toFloat32(expected, a);
                defer a.free(want);
                try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(want), std.mem.sliceAsBytes(got[offset * width ..][0 .. group_rows * width]));
                offset += group_rows;
            }
            for (&states, &references) |*state, *reference| {
                const actual_buffers = [_]buffer_mod.DeviceBuffer{ state.history[0], state.history[1], state.recurrent };
                const reference_buffers = [_]buffer_mod.DeviceBuffer{ reference.history[0], reference.history[1], reference.recurrent };
                for (actual_buffers, reference_buffers) |left, right| {
                    const left_bytes = try a.alloc(u8, left.len);
                    defer a.free(left_bytes);
                    const right_bytes = try a.alloc(u8, right.len);
                    defer a.free(right_bytes);
                    try copyToHostTrackedAndSync(&compute, left, left_bytes);
                    try copyToHostTrackedAndSync(&compute, right, right_bytes);
                    try std.testing.expectEqualSlices(u8, left_bytes, right_bytes);
                }
            }
        }
    }
}

test "CUDA persistent host-capable cache with actual raw recurrent producer keeps explicit outside NativeState cleanup available" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const NativeState = @import("../../execution/decode_state_runtime.zig").NativeDecodeState;
    const Manager = @import("../../runtime/kv/manager.zig").KvManager;
    const Memory = @import("../../runtime/tier/memory.zig");
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.lighton.state_pool_enabled = false;
    var controller = Memory.AdmissionController{};
    compute.ctx.video_cache_budget.admission = .{ .controller = &controller, .limits = .{}, .check_live_memory = false };
    defer compute.ctx.video_cache_budget.admission = null;
    const cb = compute.computeBackend();
    var manager = Manager.init(a);
    defer manager.deinit();
    const config: kv_pool_mod.KvPoolConfig = .{ .backend = .cuda, .dtype = .f16, .page_size_tokens = 4, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 8 };
    const pool = try manager.addPool(config);
    var storage = try kv_storage_runtime.KvStorageRuntime.init(a, config);
    defer storage.deinit();
    try cb.provisionKvDeviceWriteHook(&storage);
    var state = NativeState.initPaged(a, &manager, pool, null);
    var live = true;
    defer if (live) state.deinitWithCleanup(.{ .outside_execution = true }) catch platform.inference_process_supervisor.restartWorker();
    var mutex: std.atomic.Mutex = .unlocked;
    state.kv_storage = &storage;
    state.kv_lock = &mutex;
    try state.notePrefill(1);
    // Explicit host-capable persistent cache: a previously initialized CUDA
    // child may remain live even when this flag is false. Do not assume null.
    try state.ensureRecurrentStateCache(.{ .family = .qwen3_5, .num_hidden_layers = 1, .qwen35_has_linear_attention = true, .recurrent_device_only_state = false, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 128, .qwen35_linear_value_head_dim = 128, .qwen35_linear_conv_kernel_dim = 4 });
    const mixed_values: [384]f32 = @splat(0);
    const width_values: [128]f32 = @splat(0);
    const convolution: [1536]f32 = @splat(0);
    const norm: [128]f32 = @splat(1);
    const scalar = [_]f32{0};
    const mixed = try cb.fromFloat32(&mixed_values);
    defer cb.free(mixed);
    const z = try cb.fromFloat32(&width_values);
    defer cb.free(z);
    const beta = try cb.fromFloat32(&scalar);
    defer cb.free(beta);
    const ap = try cb.fromFloat32(&scalar);
    defer cb.free(ap);
    const conv = try cb.fromFloat32(&convolution);
    defer cb.free(conv);
    const norm_w = try cb.fromFloat32(&norm);
    defer cb.free(norm_w);
    const alog = try cb.fromFloat32(&scalar);
    defer cb.free(alog);
    const dt = try cb.fromFloat32(&scalar);
    defer cb.free(dt);
    const recurrent = &state.recurrent_state_cache.?.layers[0].cuda_device;
    const result = (try CudaCompute.gatedDeltaLinearCore(&cb, recurrent, .{ .destination = @as(?CT, null), .device_state_admitted = false, .mixed = mixed, .z = z, .beta = beta, .a = ap, .conv_weight = conv, .a_log = alog, .dt_bias = dt, .norm_weight = norm_w, .seq_len = @as(usize, 1), .key_heads = @as(usize, 1), .value_heads = @as(usize, 1), .dim = @as(usize, 128), .value_dim = @as(usize, 128), .conv_kernel = @as(usize, 4), .eps = @as(f32, 1e-6) })) orelse return error.MissingActualRecurrentProducer;
    defer cb.free(result);
    try compute.ctx.synchronize();
    try std.testing.expect(recurrent.initialized and recurrent.admission != null);
    try std.testing.expect(controller.snapshot().backend_scratch_bytes > 0);
    try state.deinitWithCleanup(.{ .outside_execution = true });
    live = false;
    try std.testing.expectEqualDeep(Memory.AdmissionAmounts{}, controller.snapshot());
}

test "CUDA actual temporary recurrent producer reuses one cold peak only after checked SDK retirement and retains it across failure retry" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const Admission = @import("../../runtime/tier/admission_domain.zig");
    const Recurrent = @import("../../execution/recurrent_state_admission.zig");
    const Memory = @import("../../runtime/tier/memory.zig");
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.lighton.state_pool_enabled = false;
    var backend = compute.computeBackend();
    const domain = try Admission.Domain.create();
    defer domain.release();
    const Probe = struct {
        gate: *std.atomic.Mutex,
        held: bool = false,
        releases: usize = 0,
        fn check(self: *@This()) void {
            if (!self.gate.tryLock()) self.held = true else self.gate.unlock();
        }
        fn reserve(raw: *anyopaque, _: Memory.AdmissionAmounts) Memory.AdmissionResourceError!usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
            return 1;
        }
        fn retain(raw: *anyopaque, _: usize, _: Memory.AdmissionAmounts) Memory.AdmissionResourceError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
        }
        fn release(raw: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.check();
            self.releases += 1;
        }
    };
    var model_gate: std.atomic.Mutex = .unlocked;
    var probe = Probe{ .gate = &model_gate };
    try domain.controller.configureResourceBudget(.{ .context = &probe, .try_reserve = Probe.reserve, .retain = Probe.retain, .release = Probe.release });
    const layout = Recurrent.Layout{ .key_heads = 1, .value_heads = 1 };
    const exact = try layout.bytes();
    const before = compute.ctx.device_allocations.snapshot();
    try std.testing.expectError(error.ResourceLimitExceeded, domain.controller.tryAcquire(.gpu, .{ .backend_limit_bytes = exact - 1 }, .{ .backend_scratch_bytes = exact }, false));
    try std.testing.expectEqualDeep(before, compute.ctx.device_allocations.snapshot());
    var owner = try @import("../../execution/cleanup_owner.zig").Owner.beginOutsideCleanup();
    defer owner.finishAfterUnlock();
    const epoch = owner.epoch().?;
    const budget = try Recurrent.Budget.prepare(layout, @intFromPtr(&compute));
    var budget_live = true;
    defer if (budget_live) {
        if (budget.current != null or budget.boundary_held) budget.retireWithCleanup(.{ .boundary = epoch }) catch platform.inference_process_supervisor.restartWorker() else budget.destroyUnusedOutsideExecution() catch platform.inference_process_supervisor.restartWorker();
    };
    var lease: ?Memory.AdmissionLease = try domain.controller.tryAcquire(.gpu, .{ .backend_limit_bytes = exact }, .{ .backend_scratch_bytes = exact }, false);
    defer if (lease) |*value| value.release();
    var pin: ?Admission.Pin = domain.pin();
    defer if (pin) |value| value.release();
    try budget.arm(&lease, &pin);
    try budget.bind(epoch);
    const call = @import("../../execution/invocation_context.zig").Context{ .cleanup = .{ .boundary = epoch }, .recurrent_state = budget };
    backend.call_context = &call;
    defer backend.call_context = null;
    const channels: [384]f32 = @splat(0);
    const width: [128]f32 = @splat(0);
    const convolution: [1536]f32 = @splat(0);
    const norm: [128]f32 = @splat(1);
    const scalar = [_]f32{0};
    const mixed = try backend.fromFloat32(&channels);
    defer backend.free(mixed);
    const z = try backend.fromFloat32(&width);
    defer backend.free(z);
    const beta = try backend.fromFloat32(&scalar);
    defer backend.free(beta);
    const ap = try backend.fromFloat32(&scalar);
    defer backend.free(ap);
    const conv = try backend.fromFloat32(&convolution);
    defer backend.free(conv);
    const nw = try backend.fromFloat32(&norm);
    defer backend.free(nw);
    const alog = try backend.fromFloat32(&scalar);
    defer backend.free(alog);
    const dt = try backend.fromFloat32(&scalar);
    defer backend.free(dt);
    while (!model_gate.tryLock()) std.atomic.spinLoopHint();
    var gate_held = true;
    defer if (gate_held) model_gate.unlock();
    for (0..3) |iteration| {
        var state: @import("gated_delta.zig").State = .{};
        defer state.deinitWithCleanup(call.cleanup) catch platform.inference_process_supervisor.restartWorker();
        const output = (try CudaCompute.gatedDeltaLinearCore(&backend, &state, .{ .temporary_state = true, .destination = @as(?CT, null), .device_state_admitted = false, .mixed = mixed, .z = z, .beta = beta, .a = ap, .conv_weight = conv, .a_log = alog, .dt_bias = dt, .norm_weight = nw, .seq_len = @as(usize, 1), .key_heads = @as(usize, 1), .value_heads = @as(usize, 1), .dim = @as(usize, 128), .value_dim = @as(usize, 128), .conv_kernel = @as(usize, 4), .eps = @as(f32, 1e-6) })) orelse return error.MissingActualTemporaryRecurrentProducer;
        var output_live = true;
        defer if (output_live) backend.free(output);
        const values = try backend.toFloat32(output, a);
        defer a.free(values);
        for (values) |value| try std.testing.expectEqual(@as(f32, 0), value);
        try std.testing.expect(state.temporary_budget == budget and state.admission == null and budget.in_use);
        var actual_state_bytes: usize = state.packed_storage.allocation_bytes;
        for (state.history) |value| if (!value.borrowed) {
            actual_state_bytes += value.allocation_bytes;
        };
        if (!state.recurrent.borrowed) actual_state_bytes += state.recurrent.allocation_bytes;
        for (state.weights, state.owns_weights) |value, owned| if (owned and !value.borrowed) {
            actual_state_bytes += value.allocation_bytes;
        };
        try std.testing.expect(actual_state_bytes > 0 and actual_state_bytes <= exact);
        const before_retirement = compute.ctx.device_allocations.snapshot().live;
        if (iteration == 1) {
            const Free = struct {
                fn fail(_: driver_mod.CUdeviceptr) callconv(.c) driver_mod.CUresult {
                    return 700;
                }
            };
            const original = compute.ctx.driver.fns.cuMemFree;
            compute.ctx.driver.fns.cuMemFree = Free.fail;
            defer compute.ctx.driver.fns.cuMemFree = original;
            try std.testing.expectError(error.CudaDriverError, state.deinitWithCleanup(call.cleanup));
            try std.testing.expect(budget.in_use);
            try std.testing.expectError(error.RecurrentStateLoanStillLive, budget.acquire(@intFromPtr(&compute), layout));
            try std.testing.expectEqual(exact, domain.controller.snapshot().backend_scratch_bytes);
            compute.ctx.driver.fns.cuMemFree = original;
        }
        try state.deinitWithCleanup(call.cleanup);
        try std.testing.expect(!budget.in_use);
        try std.testing.expectEqual(before_retirement - actual_state_bytes, compute.ctx.device_allocations.snapshot().live);
        backend.free(output);
        output_live = false;
        try compute.ctx.synchronize();
        try std.testing.expectEqual(exact, domain.controller.snapshot().backend_scratch_bytes);
        try std.testing.expect(!probe.held and probe.releases == 0);
    }
    model_gate.unlock();
    gate_held = false;
    backend.call_context = null;
    try budget.retireWithCleanup(.{ .boundary = epoch });
    budget_live = false;
    try std.testing.expectEqual(exact, domain.controller.snapshot().backend_scratch_bytes);
    owner.finishAfterUnlock();
    try std.testing.expectEqual(@as(usize, 0), domain.controller.snapshot().backend_scratch_bytes);
    try std.testing.expect(!probe.held and probe.releases == 1);
}

test "Decider CUDA chunked linear core matches recurrence and resets row history" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.decider.cuda = true;
    compute.lighton.cached_recurrent_gates = true;
    const cb = compute.computeBackend();
    for ([_]usize{ 32, 48 }) |vh| {
        const channels = (2 * 16 + vh) * 128;
        const State = @import("gated_delta.zig").State;
        var weights: [4]CT = undefined;
        var loaded: usize = 0;
        defer for (weights[0..loaded]) |w| cb.free(w);
        for (&weights, [_]usize{ channels * 4, vh, vh, 128 }, 0..) |*w, count, index| {
            const values = try a.alloc(f32, count);
            defer a.free(values);
            for (values, 0..) |*value, i| value.* = switch (index) {
                0 => @sin(@as(f32, @floatFromInt(i)) * 0.13) * 0.25,
                1 => -1,
                2 => -2,
                else => 1,
            };
            w.* = try cb.fromFloat32Shape(values, &.{@intCast(count)});
            loaded += 1;
        }
        var chunk_state: State = .{};
        defer chunk_state.deinit();
        // Reuse the same state across unequal rows, including the chunk boundary.
        const can_fuse = compute.ctx.info.compute_major == 12 and compute.ctx.info.compute_minor == 1;
        for ([_]usize{ 128, 129, 152, 256, 257, 513 }) |n| {
            compute.decider.grouped_chunk16 = can_fuse and n != 256 and n != 257;
            if (n < 256 and !can_fuse) continue;
            var inputs: [4]CT = undefined;
            var filled: usize = 0;
            defer for (inputs[0..filled]) |input| cb.free(input);
            for (&inputs, [_]usize{ channels, vh * 128, vh, vh }, 0..) |*input, width, index| {
                const values = try a.alloc(f32, n * width);
                defer a.free(values);
                for (values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i + index * 17 + n)) * 0.031) * 0.3;
                input.* = try cb.fromFloat32Shape(values, &.{ @intCast(n), @intCast(width) });
                filled += 1;
            }
            var consume_mixed: bool = false;
            _ = &consume_mixed;
            var request = .{ .mixed = inputs[0], .z = inputs[1], .beta = inputs[2], .a = inputs[3], .conv_weight = weights[0], .a_log = weights[1], .dt_bias = weights[2], .norm_weight = weights[3], .seq_len = n, .key_heads = @as(usize, 16), .value_heads = vh, .dim = @as(usize, 128), .value_dim = @as(usize, 128), .conv_kernel = @as(usize, 4), .eps = @as(f32, 1e-6), .destination = @as(?CT, null), .device_state_admitted = false, .decider_consume_mixed = consume_mixed };
            var exact_state: State = .{};
            defer exact_state.deinit();
            compute.strict_f32_weights = true;
            const exact = (try CudaCompute.gatedDeltaLinearCore(&cb, &exact_state, request)).?;
            defer cb.free(exact);
            compute.strict_f32_weights = false;
            chunk_state.reset();
            const output = (try CudaCompute.gatedDeltaLinearCore(&cb, &chunk_state, request)).?;
            defer cb.free(output);
            try std.testing.expect(compute.decider.delta.module != null);
            const want = try cb.toFloat32(exact, a);
            defer a.free(want);
            const got = try cb.toFloat32(output, a);
            defer a.free(got);
            for (want, got) |expected, actual| {
                try std.testing.expect(std.math.isFinite(actual));
                try std.testing.expectApproxEqAbs(expected, actual, 2e-3);
            }
            request.decider_consume_mixed = true;
            chunk_state.reset();
            const aliased_z = try cb.sliceRows2D(a, inputs[0], 0, n * vh, 128);
            defer cb.free(aliased_z);
            var invalid = request;
            invalid.z = aliased_z;
            const launches = compute.ctx.stats.kernel_launches;
            try std.testing.expectError(error.InvalidTensorShape, CudaCompute.gatedDeltaLinearCore(&cb, &chunk_state, invalid));
            try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
            const consumed = (try CudaCompute.gatedDeltaLinearCore(&cb, &chunk_state, request)).?;
            defer cb.free(consumed);
            const reused_values = try cb.toFloat32(consumed, a);
            defer a.free(reused_values);
            for (got, reused_values) |original, reused| try std.testing.expectEqual(original, reused);
        }
    }
}

test "CUDA gated delta step ping-pongs caller state and matches native" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    try checkStepAgainstNative(1, 2, .grouped, .silu);
}

test "LightOnOCR3 CUDA planned prompt chunks through the gated delta step give the eager prefill core's bits" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    const recurrent = @import("gated_delta.zig");
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .lightonocr3;
    compute.lighton.cached_recurrent_gates = true;
    const cb = compute.computeBackend();
    const kh: usize = 16;
    const chunks = [_]usize{ 9, 6 };
    const seq = chunks[0] + chunks[1];
    // 16/16 heads (0.8B) and 16/32 (4B), each on the serial, parallel and
    // shared-Q/K prefix schedules.
    for ([_]usize{ 16, 32 }) |vh| for ([_]?bool{ false, true, true }, [_]bool{ false, false, true }) |parallel, shared_qk| {
        compute.lighton.parallel_prefix = parallel;
        compute.lighton.prefix_shared_qk_enabled = shared_qk;
        const channels = (2 * kh + vh) * 128;
        const width = vh * 128;
        const values = struct {
            fn fill(allocator: std.mem.Allocator, count: usize, seed: f32) ![]f32 {
                const out = try allocator.alloc(f32, count);
                for (out, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * seed) * 0.5;
                return out;
            }
        };
        const host = [_][]f32{
            try values.fill(a, seq * channels, 0.017),
            try values.fill(a, seq * width, 0.013),
            try values.fill(a, seq * vh, 0.31),
            try values.fill(a, seq * vh, 0.23),
            try values.fill(a, channels * 4, 0.071),
            try values.fill(a, vh, 0.5),
            try values.fill(a, vh, 0.7),
            try values.fill(a, 128, 0.11),
        };
        defer for (host) |buffer| a.free(buffer);
        for (host[5]) |*v| v.* -= 0.8;
        const widths = [_]usize{ channels, width, vh, vh };
        var inputs: [4]CT = undefined;
        for (host[0..4], widths, &inputs) |buffer, w, *input| input.* = try cb.fromFloat32Shape(buffer, &.{ @intCast(seq), @intCast(w) });
        defer for (inputs) |input| cb.free(input);
        const weights = [_]CT{ try cb.fromFloat32(host[4]), try cb.fromFloat32(host[5]), try cb.fromFloat32(host[6]), try cb.fromFloat32(host[7]) };
        defer for (weights) |weight| cb.free(weight);
        var state: recurrent.State = .{};
        defer state.deinit();
        const zero_conv = try a.alloc(f32, channels * 4);
        defer a.free(zero_conv);
        @memset(zero_conv, 0);
        const zero_matrix = try a.alloc(f32, vh * 128 * 128);
        defer a.free(zero_matrix);
        @memset(zero_matrix, 0);
        const conv = [_]CT{ try cb.fromFloat32Shape(zero_conv, &.{ @intCast(channels), 4 }), try cb.fromFloat32Shape(zero_conv, &.{ @intCast(channels), 4 }) };
        defer for (conv) |tensor| cb.free(tensor);
        const matrix = [_]CT{ try cb.fromFloat32Shape(zero_matrix, &.{ @intCast(vh), 128 * 128 }), try cb.fromFloat32Shape(zero_matrix, &.{ @intCast(vh), 128 * 128 }) };
        defer for (matrix) |tensor| cb.free(tensor);
        var start: usize = 0;
        var parity: usize = 0;
        for (chunks) |rows| {
            var slices: [4]CT = undefined;
            for (inputs, widths, &slices) |input, w, *slice| slice.* = try cb.sliceRows2D(a, input, start, rows, w);
            defer for (slices) |slice| cb.free(slice);
            const eager = (try gatedDeltaLinearCore(&cb, &state, .{ .mixed = slices[0], .z = slices[1], .beta = slices[2], .a = slices[3], .conv_weight = weights[0], .a_log = weights[1], .dt_bias = weights[2], .norm_weight = weights[3], .seq_len = rows, .key_heads = kh, .value_heads = vh, .dim = @as(usize, 128), .value_dim = @as(usize, 128), .conv_kernel = @as(usize, 4), .eps = @as(f32, 1e-6), .destination = @as(?CT, null) })).?;
            defer cb.free(eager);
            const planned = (try cb.gatedDeltaStep(&.{
                .mixed = slices[0],
                .z = slices[1],
                .beta = slices[2],
                .a = slices[3],
                .conv_weight = weights[0],
                .a_log = weights[1],
                .dt_bias = weights[2],
                .norm_weight = weights[3],
                .conv_in = conv[parity],
                .conv_out = conv[1 - parity],
                .recurrent_in = matrix[parity],
                .recurrent_out = matrix[1 - parity],
                .rows = rows,
                .key_heads = kh,
                .value_heads = vh,
                .key_head_dim = 128,
                .value_head_dim = 128,
                .kernel = 4,
                .eps = 1e-6,
            })).?;
            defer cb.free(planned);
            parity = 1 - parity;
            start += rows;
            const expected = try cb.toFloat32(eager, a);
            defer a.free(expected);
            const actual = try cb.toFloat32(planned, a);
            defer a.free(actual);
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected), std.mem.sliceAsBytes(actual));
            // The slot the chunk wrote holds the eager page's history and matrix.
            const views = (try stateViews(&cb, &state)).?;
            defer for (views) |view| cb.free(view);
            for (views, [_]CT{ conv[parity], matrix[parity] }) |eager_state, planned_state| {
                const want = try cb.toFloat32(eager_state, a);
                defer a.free(want);
                const got = try cb.toFloat32(planned_state, a);
                defer a.free(got);
                try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(want), std.mem.sliceAsBytes(got));
            }
        }
    };
}

test "LightOnOCR3 CUDA recurrent state made for a planned prompt's write-back keeps its buffers and geometry" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .lightonocr3;
    const cb = compute.computeBackend();
    var state: @import("gated_delta.zig").State = .{};
    defer state.deinit();
    try std.testing.expect((try stateViews(&cb, &state)) == null);
    try std.testing.expectError(error.InvalidTensorShape, ensureState(&cb, &state, 16, 16, 64, 4, true));
    try ensureState(&cb, &state, 16, 32, 128, 4, true);
    try std.testing.expect(state.initialized and state.history[0].ptr != 0 and state.history[1].ptr != 0 and state.recurrent.ptr != 0);
    // A second write-back keeps the buffers; another geometry is refused.
    const history = state.history[0].ptr;
    try ensureState(&cb, &state, 16, 32, 128, 4, true);
    try std.testing.expectEqual(history, state.history[0].ptr);
    try std.testing.expectError(error.InvalidTensorShape, ensureState(&cb, &state, 16, 16, 128, 4, true));
    const views = (try stateViews(&cb, &state)).?;
    defer for (views) |view| cb.free(view);
}

test "CUDA generated gated delta step takes tiled heads and a sigmoid gate" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    try checkStepAgainstNative(2, 4, .tiled, .sigmoid);
    try checkStepAgainstNative(2, 4, .grouped, .sigmoid);
}

fn checkStepAgainstNative(comptime kh: usize, comptime vh: usize, head_map: ops.GatedDeltaStepRequest.HeadMap, gate: ops.GatedDeltaStepRequest.Gate) !void {
    const allocator = std.testing.allocator;
    var compute = try CudaCompute.testing.init(allocator);
    defer compute.deinit();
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

test "Decider CUDA packed depthwise gated delta matches each sequence alone and its projected residual" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.decider.cuda = true;
    compute.lighton.cached_recurrent_gates = true;
    const cb = compute.computeBackend();
    const kh: usize = 16;
    const vh: usize = 32;
    const channels = (2 * kh + vh) * 128;
    const width = vh * 128;
    const hidden: usize = 256;
    const lengths = [_]usize{ 700, 324 };
    const n = lengths[0] + lengths[1];
    var weights: [4]CT = undefined;
    var loaded: usize = 0;
    defer for (weights[0..loaded]) |w| cb.free(w);
    for (&weights, [_]usize{ channels * 4, vh, vh, 128 }, 0..) |*w, count, index| {
        const values = try a.alloc(f32, count);
        defer a.free(values);
        for (values, 0..) |*value, i| value.* = switch (index) {
            0 => @sin(@as(f32, @floatFromInt(i)) * 0.13) * 0.25,
            1 => -1,
            2 => -2,
            else => 1,
        };
        w.* = try cb.fromFloat32Shape(values, &.{@intCast(count)});
        loaded += 1;
    }
    var inputs: [4]CT = undefined;
    var filled: usize = 0;
    defer for (inputs[0..filled]) |input| cb.free(input);
    for (&inputs, [_]usize{ channels, width, vh, vh }, 0..) |*input, columns, index| {
        const values = try a.alloc(f32, n * columns);
        defer a.free(values);
        for (values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i + index * 17)) * 0.031) * 0.3;
        input.* = try cb.fromFloat32Shape(values, &.{ @intCast(n), @intCast(columns) });
        filled += 1;
    }
    const segments = [_]u32{ 0, lengths[0], lengths[0], lengths[1] };
    var request: ops.DepthwiseGatedDeltaRequest = .{
        .mixed = inputs[0],
        .z = inputs[1],
        .beta = inputs[2],
        .a = inputs[3],
        .conv_weight = weights[0],
        .a_log = weights[1],
        .dt_bias = weights[2],
        .norm_weight = weights[3],
        .geometry = .{ .rows = n, .key_heads = kh, .value_heads = vh, .key_dim = 128, .value_dim = 128 },
        .kernel = 4,
        .eps = 1e-6,
        .segments = &segments,
    };
    const packed_core = (try cb.depthwiseGatedDelta(&request)).?;
    defer cb.free(packed_core);
    const got = try cb.toFloat32(packed_core, a);
    defer a.free(got);
    // Each sequence alone from a fresh state: the same kernels, so the
    // same bits.
    var start: usize = 0;
    for (lengths) |len| {
        var views: [4]CT = undefined;
        for (&views, inputs, [_]usize{ channels, width, vh, vh }) |*view, input, columns| view.* = try cb.sliceRows2D(a, input, start, len, columns);
        defer for (views) |view| cb.free(view);
        var state: @import("gated_delta.zig").State = .{};
        defer state.deinit();
        const alone = (try CudaCompute.gatedDeltaLinearCore(&cb, &state, .{ .mixed = views[0], .z = views[1], .beta = views[2], .a = views[3], .conv_weight = weights[0], .a_log = weights[1], .dt_bias = weights[2], .norm_weight = weights[3], .seq_len = len, .key_heads = kh, .value_heads = vh, .dim = @as(usize, 128), .value_dim = @as(usize, 128), .conv_kernel = @as(usize, 4), .eps = @as(f32, 1e-6), .destination = @as(?CT, null) })).?;
        defer cb.free(alone);
        const want = try cb.toFloat32(alone, a);
        defer a.free(want);
        try std.testing.expectEqualSlices(f32, want, got[start * width ..][0 .. len * width]);
        start += len;
    }
    // With the projection: the fused staging against core * W^T + residual
    // computed on the host from the packed core.
    const projection_values = try a.alloc(f32, hidden * width);
    defer a.free(projection_values);
    for (projection_values, 0..) |*value, i| value.* = @cos(@as(f32, @floatFromInt(i)) * 0.007) * 0.02;
    const projection_f32 = try cb.fromFloat32Shape(projection_values, &.{ @intCast(hidden), @intCast(width) });
    defer cb.free(projection_f32);
    const projection = (try cb.vtable.convertDType.?(cb.ptr, projection_f32, .f16)) orelse return error.SkipZigTest;
    defer cb.free(projection);
    const residual_values = try a.alloc(f32, n * hidden);
    defer a.free(residual_values);
    for (residual_values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i)) * 0.011);
    const residual = try cb.fromFloat32Shape(residual_values, &.{ @intCast(n), @intCast(hidden) });
    defer cb.free(residual);
    request.projection = projection;
    request.residual = residual;
    request.hidden = hidden;
    const layer = (try cb.depthwiseGatedDelta(&request)).?;
    defer cb.free(layer);
    const out = try cb.toFloat32(layer, a);
    defer a.free(out);
    try std.testing.expectEqual(n * hidden, out.len);
    var row: usize = 0;
    while (row < n) : (row += 37) for (0..hidden) |col| {
        var sum: f64 = residual_values[row * hidden + col];
        for (0..width) |k| sum += @as(f64, got[row * width + k]) * projection_values[col * width + k];
        try std.testing.expectApproxEqAbs(@as(f32, @floatCast(sum)), out[row * hidden + col], 2e-2);
    };
}
