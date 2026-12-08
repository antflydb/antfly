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

//! Qwen paths of `MetalCompute` (Qwen3.5 linear attention, Qwen3-VL vision).
//!
//! Only Qwen-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `metal_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const build_options = @import("build_options");
const metal_command_planner = @import("../graph/metal_command_planner.zig");
const metal_runtime_mod = @import("../backends/metal_runtime.zig");
const ops = @import("ops.zig");
const std = @import("std");
const metal_compute_mod = @import("metal_compute.zig");
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = metal_compute_mod.CT;
const MetalTensor = metal_compute_mod.MetalTensor;
const Qwen35LinearState = metal_compute_mod.Qwen35LinearState;
const getenvBool = metal_compute_mod.getenvBool;
const metalPrefillTraceRequested = metal_compute_mod.metalPrefillTraceRequested;
const testMetalWeightStoreInit = metal_compute_mod.testMetalWeightStoreInit;
const ActivePrefillFrameContractStorage = MetalCompute.ActivePrefillFrameContractStorage;
const ActivePrefillFramePlanKey = MetalCompute.ActivePrefillFramePlanKey;
const ProviderImpl = MetalCompute.ProviderImpl;
const buildSelectedPrefillFrame = MetalCompute.buildSelectedPrefillFrame;
const copyQwenWorkspaceLayers = MetalCompute.copyQwenWorkspaceLayers;
const decoderRuntimeBeginPlannedComputeScopeOp = MetalCompute.decoderRuntimeBeginPlannedComputeScopeOp;
const decoderRuntimeEndPlannedComputeScopeOp = MetalCompute.decoderRuntimeEndPlannedComputeScopeOp;
const freeWithCleanupOp = MetalCompute.freeWithCleanupOp;
const metal_runtime = MetalCompute.metal_runtime;
const prefillFramePlanKey = MetalCompute.prefillFramePlanKey;
const preparePrefillContractStorage = MetalCompute.preparePrefillContractStorage;
const runGatedDecoderBlockOp = MetalCompute.runGatedDecoderBlockOp;
const toBuf = MetalCompute.toBuf;
const validPrefillFrameRequest = MetalCompute.validPrefillFrameRequest;

/// Compute-owned immutable handles stay alive until deinitWeightCaches.
/// Retain that identity, never an address of a transient or mutable tensor.
pub fn qwen35SideWeight(self: *MetalCompute, cb: *const ops.ComputeBackend, input: CT) !MetalTensor {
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
pub fn qwen35LinearCore(cb: *const ops.ComputeBackend, state: *Qwen35LinearState, request: anytype) !?CT {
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
            if (tensor.* == null) tensor.* = try self.qwen35SideWeight(cb, input);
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

/// Pure owned declaration for the actual selected frame. Input layers
/// compare EXACTLY (not a hash-only authority); published slot formats
/// compare again under the receiving provider owner before any SDK reserve.
pub const QwenWorkspaceMetadata = struct {
    allocator: std.mem.Allocator,
    key: ActivePrefillFramePlanKey,
    input_layers: []ops.DecoderRuntimeLayerSpec,
    selected_layers: []metal_command_planner.GatedFrameCommandLowerer.Layer,
    selected: ?metal_command_planner.GatedFrameCommandLowerer,
    contract: ActivePrefillFrameContractStorage,

    pub fn requestedMetadataBytes(self: *const QwenWorkspaceMetadata) !usize {
        var bytes = try std.math.add(usize, try std.math.mul(usize, self.input_layers.len, @sizeOf(ops.DecoderRuntimeLayerSpec)), try std.math.mul(usize, self.selected_layers.len, @sizeOf(metal_command_planner.GatedFrameCommandLowerer.Layer)));
        if (self.selected) |selected| {
            inline for (.{ "ops", "resources", "planned_ops", "scopes", "scratch_slots" }) |name| {
                const list = @field(selected.frame, name);
                const Element = @typeInfo(@TypeOf(list.items)).pointer.child;
                bytes = try std.math.add(usize, bytes, try std.math.mul(usize, list.capacity, @sizeOf(Element)));
            }
        }
        inline for (.{ "ops", "barriers", "quant_dispatches", "command_ops" }) |name| {
            const values = @field(self.contract, name);
            const Element = @typeInfo(@TypeOf(values)).pointer.child;
            bytes = try std.math.add(usize, bytes, try std.math.mul(usize, values.len, @sizeOf(Element)));
        }
        return bytes;
    }
    pub fn prepare(allocator: std.mem.Allocator, request: *const ops.DecoderRuntimePrefillFramePlanRequest, layers: []const metal_command_planner.GatedFrameCommandLowerer.Layer) !QwenWorkspaceMetadata {
        if (request.contract != .qwen3_dense_text_prefill or request.include_tail or !validPrefillFrameRequest(request))
            return error.UnsupportedWorkspaceSelection;
        const inputs = try allocator.dupe(ops.DecoderRuntimeLayerSpec, request.layers);
        errdefer allocator.free(inputs);
        const selected_layers = try allocator.dupe(metal_command_planner.GatedFrameCommandLowerer.Layer, layers);
        errdefer allocator.free(selected_layers);
        var selected = metal_command_planner.GatedFrameCommandLowerer.init(allocator);
        errdefer selected.deinit();
        try buildSelectedPrefillFrame(&selected, request, layers, .unknown);
        const contract = (try preparePrefillContractStorage(allocator, selected.view())) orelse return error.UnsupportedWorkspaceSelection;
        return .{ .allocator = allocator, .key = prefillFramePlanKey(request), .input_layers = inputs, .selected_layers = selected_layers, .selected = selected, .contract = contract };
    }
    pub fn deinitOutsideExecution(self: *QwenWorkspaceMetadata) void {
        if (self.selected) |*selected| selected.deinit();
        self.contract.deinit(self.allocator);
        self.allocator.free(self.selected_layers);
        self.allocator.free(self.input_layers);
        self.* = undefined;
    }
    pub fn validate(self: *const QwenWorkspaceMetadata, provider: *const ProviderImpl, request: *const ops.DecoderRuntimePrefillFramePlanRequest) !void {
        if (self.selected == null or !std.meta.eql(self.key, prefillFramePlanKey(request)) or
            request.layers.len != self.input_layers.len) return error.WorkspaceRoleChanged;
        for (request.layers, self.input_layers) |now, before| if (!std.meta.eql(now, before)) return error.WorkspaceRoleChanged;
        var current_storage: [256]metal_command_planner.GatedFrameCommandLowerer.Layer = undefined;
        const current = copyQwenWorkspaceLayers(provider, request, &current_storage) orelse return error.WorkspaceRoleChanged;
        if (current.len != self.selected_layers.len) return error.WorkspaceRoleChanged;
        for (current, self.selected_layers) |now, before| if (!std.meta.eql(now, before)) return error.WorkspaceRoleChanged;
    }
    pub fn installAfterReserved(self: *QwenWorkspaceMetadata, receiver: *MetalCompute) void {
        std.debug.assert(receiver.active_prefill_frame_plan == null and receiver.active_prefill_frame_contract_storage.command_ops.len == 0);
        const plan = self.selected orelse unreachable;
        receiver.active_prefill_frame_plan = plan;
        receiver.active_prefill_frame_plan_key = self.key;
        receiver.active_prefill_frame_contract_storage = self.contract;
        const view = plan.view();
        receiver.timing_stats.prefill_frame_contract_ops = @intCast(view.ops.len);
        receiver.timing_stats.prefill_frame_contract_scopes = @intCast(view.scopes.len);
        receiver.timing_stats.prefill_frame_contract_barriers = @intCast(view.barrier_count);
        self.selected = null;
        self.contract = .{};
    }
};

pub fn executeQwen3DensePrefillFrame(
    self: *MetalCompute,
    ctx: *anyopaque,
    request: *const ops.DecoderRuntimeGraphCommandPlanFrameRequest,
) anyerror!bool {
    if (request.cleanup) |current| {
        if (current.outside_execution or current.boundary == null) return error.MissingCurrentCleanupEpoch;
        var backend = self.computeBackend();
        _ = try current.operationFor(&backend);
    }

    if (request.contract != .qwen3_dense_text_prefill) return self.declinePrefillFrameExecute(.invalid_contract);
    if (request.rows <= 1 or request.layer_count == 0 or request.layers.len != request.layer_count) return self.declinePrefillFrameExecute(.invalid_shape);
    if (request.batch == 0 or request.seq_len == 0 or request.rows != request.batch * request.seq_len) return self.declinePrefillFrameExecute(.invalid_shape);
    if (request.hidden_size == 0 or request.num_attention_heads == 0 or request.global_head_dim != 0 or request.ple_hidden_size != 0) return self.declinePrefillFrameExecute(.invalid_shape);
    if (request.output_hidden.* != null) return self.declinePrefillFrameExecute(.output_hidden_set);
    const frame_plan = &(self.active_prefill_frame_plan orelse return self.declinePrefillFrameExecute(.missing_plan));

    // Short rows are dominated by command/encoder overhead. Use the
    // existing serial planned scope through attention and FFN, retaining
    // the established barriers when concurrent dispatch is requested.
    const short_scope = request.rows >= 9 and request.rows <= 64 and
        metal_runtime_mod.appleSimdgroupFeatureEnabled("TERMITE_METAL_ENABLE_Q8_0_SMALL_ROWS", true) and
        !getenvBool("TERMITE_METAL_DISABLE_QWEN3_SMALL_ENCODER");
    const owns_short_scope = if (short_scope) try decoderRuntimeBeginPlannedComputeScopeOp(ctx) else false;
    defer if (owns_short_scope) decoderRuntimeEndPlannedComputeScopeOp(ctx);

    var hidden = request.hidden;
    var owns_hidden = false;
    defer if (owns_hidden) freeWithCleanupOp(ctx, hidden, if (request.cleanup) |current| current.* else .{});

    const full_frame_contract = self.activePrefillFrameFullContract() orelse {
        if (metalPrefillTraceRequested()) std.debug.print("prefill-trace: qwen3-prefill-frame decline=full-contract\n", .{});
        return self.declinePrefillFrameExecute(.plan_mismatch);
    };
    var frame_cursor = metal_command_planner.GatedFramePlanCursor.init(frame_plan.view());
    for (request.layers, 0..) |layer, layer_index| {
        var attention_region = metal_runtime.pushComputeRegion(self.provider_impl.raw_decode_runtime, .attention);
        defer self.retireTemporaryWorkspaceValue(&attention_region);
        if (request.execution_control) |control| try control.check();
        if (layer.shares_kv or layer.sliding_window != 0) return self.declinePrefillFrameExecute(.invalid_shape);
        const head_dim = layer.head_dim;
        if (head_dim == 0 or layer.kv_heads == 0 or layer.intermediate_size == 0) return self.declinePrefillFrameExecute(.invalid_shape);
        const layer_window = frame_cursor.nextLayer(.{
            .shares_kv = false,
            .value_norm = false,
            .kv_seed = false,
            .include_ple = false,
        }) orelse {
            if (metalPrefillTraceRequested()) std.debug.print("prefill-trace: qwen3-prefill-frame decline=cursor layer={d} next={d} ops={d}\n", .{ layer_index, frame_cursor.next_index, frame_plan.view().ops.len });
            return self.declinePrefillFrameExecute(.plan_mismatch);
        };
        const layer_dispatch = self.activePrefillFrameLayerDispatch(layer_window, full_frame_contract) orelse {
            if (metalPrefillTraceRequested()) std.debug.print("prefill-trace: qwen3-prefill-frame decline=dispatch layer={d} start={d} end={d}\n", .{ layer_index, layer_window.layer_start, layer_window.layer_end });
            return self.declinePrefillFrameExecute(.plan_mismatch);
        };

        const attn_normed = (try self.decoderRuntimeApplyDenseFrameRmsNorm(&.{
            .slot = layer.attn_pre_norm_slot,
            .input = hidden,
            .hidden_size = request.hidden_size,
            .eps = request.norm_eps,
        })) orelse {
            if (metalPrefillTraceRequested()) std.debug.print("prefill-trace: qwen3-prefill-frame decline=attn-rms layer={d}\n", .{layer_index});
            return self.declinePrefillFrameExecute(.plan_mismatch);
        };
        defer freeWithCleanupOp(ctx, attn_normed, if (request.cleanup) |current| current.* else .{});

        var attention = request.attention;
        attention.mode = .dense_causal;
        attention.layer_index = layer_index;
        attention.query_sequence_len = request.seq_len;
        attention.kv_sequence_len = request.seq_len;
        attention.total_sequence_len = request.seq_len;
        attention.kv_position_offset = 0;
        attention.sliding_window = 0;
        attention.skip_kv_write = false;
        attention.attn_or_mask = null;
        attention.kv_batch = null;
        attention.kv_cache = null;
        attention.kv_manager = null;
        attention.kv_storage = null;

        const layer_rope_theta = layer.rope_theta;
        const prev_hidden = hidden;
        const block_hidden = (try runGatedDecoderBlockOp(ctx, &.{
            .attention_input = attn_normed,
            .residual = hidden,
            .attention = attention,
            .num_heads = request.num_attention_heads,
            .num_kv_heads = layer.kv_heads,
            .head_dim = head_dim,
            .q_linear_slot = layer.q_linear_slot,
            .k_linear_slot = layer.k_linear_slot,
            .v_linear_slot = layer.v_linear_slot,
            .q_head_norm_slot = layer.q_head_norm_slot,
            .k_head_norm_slot = layer.k_head_norm_slot,
            .rope_active_dim = layer.rope_active_dim,
            .rope_theta = layer_rope_theta,
            .rope_freq_scale = request.rope_freq_scale,
            .rope_consecutive_pairs = request.rope_consecutive_pairs,
            .global_head_dim = request.global_head_dim,
            .attention_linear_slot = layer.attention_linear_slot,
            .attention_post_linear_rms_norm_slot = null,
            .hidden_size = request.hidden_size,
            .eps = request.norm_eps,
            .ffn_rms_norm_slot = layer.ffn_pre_norm_slot,
            .ffn_post_gate_rms_norm_slot = null,
            .ffn_post_down_rms_norm_slot = null,
            .gate_ffn_linear_slot = layer.gate_ffn_linear_slot,
            .up_ffn_linear_slot = layer.up_ffn_linear_slot,
            .down_ffn_linear_slot = layer.down_ffn_linear_slot,
            .intermediate_size = layer.intermediate_size,
            .activation = request.activation,
            .output_scale_value = layer.output_scale_value,
            .planned_setup_contract = .{},
            .planned_layer_contract = .{},
            .planned_frame_contract = layer_dispatch.full_contract,
            .planned_frame_layer_window = .{
                .layer_start = layer_dispatch.window.layer_start,
                .setup_start = layer_dispatch.window.setup_start,
                .block_start = layer_dispatch.window.block_start,
                .layer_end = layer_dispatch.window.layer_end,
            },
        })) orelse {
            if (metalPrefillTraceRequested()) std.debug.print("prefill-trace: qwen3-prefill-frame decline=block layer={d}\n", .{layer_index});
            return self.declinePrefillFrameExecute(.plan_mismatch);
        };
        if (owns_hidden) freeWithCleanupOp(ctx, prev_hidden, if (request.cleanup) |current| current.* else .{});
        hidden = block_hidden;
        owns_hidden = true;
    }

    if (!frame_cursor.complete()) {
        if (metalPrefillTraceRequested()) std.debug.print("prefill-trace: qwen3-prefill-frame decline=incomplete next={d} ops={d}\n", .{ frame_cursor.next_index, frame_plan.view().ops.len });
        return self.declinePrefillFrameExecute(.plan_mismatch);
    }
    var tail_region = metal_runtime.pushComputeRegion(self.provider_impl.raw_decode_runtime, .tail);
    defer self.retireTemporaryWorkspaceValue(&tail_region);
    const final_hidden = (try self.decoderRuntimeApplyDenseFrameRmsNorm(&.{
        .slot = request.final_norm_slot,
        .input = hidden,
        .hidden_size = request.hidden_size,
        .eps = request.norm_eps,
    })) orelse {
        if (metalPrefillTraceRequested()) std.debug.print("prefill-trace: qwen3-prefill-frame decline=final-rms\n", .{});
        return self.declinePrefillFrameExecute(.plan_mismatch);
    };
    if (owns_hidden) freeWithCleanupOp(ctx, hidden, if (request.cleanup) |current| current.* else .{});
    request.output_hidden.* = final_hidden;
    owns_hidden = false;
    self.timing_stats.prefill_frame_execute_successes += 1;
    return true;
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
    var first = try compute.qwen35SideWeight(&cb, weight);
    var first_live = true;
    defer if (first_live) first.deinit();
    var second = try compute.qwen35SideWeight(&cb, weight);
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
    var third = try compute.qwen35SideWeight(&cb, again);
    defer third.deinit();
    try std.testing.expectEqual(second.deviceHandle(), third.deviceHandle());
    try std.testing.expectEqual(@as(usize, 2), compute.lighton_shared_core_weight_hits);
    const values = try third.toHostSlice();
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, values);
    // An ordinary tensor can reuse an address after destruction. It must
    // keep separate page-owned copies rather than becoming a cache identity.
    const transient = try cb.fromFloat32Shape(&.{ 5, 6, 7, 8 }, &.{4});
    defer cb.free(transient);
    var bypass_a = try compute.qwen35SideWeight(&cb, transient);
    defer bypass_a.deinit();
    var bypass_b = try compute.qwen35SideWeight(&cb, transient);
    defer bypass_b.deinit();
    try std.testing.expect(bypass_a.deviceHandle() != bypass_b.deviceHandle());
    try std.testing.expectEqual(@as(usize, 1), compute.lighton_shared_core_weights.count());
    try std.testing.expectEqual(retained_bytes, compute.lighton_shared_core_weight_bytes);
}

test "Qwen cold frame metadata all OOM and move preserve allocator custody without SDK work" {
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            const cfg = @import("../models/gpt.zig").Config{
                .family = .qwen3,
                .hidden_size = 128,
                .intermediate_size = 256,
                .num_hidden_layers = 1,
                .num_attention_heads = 1,
                .num_key_value_heads = 1,
                .attention_head_dim = 128,
                .vocab_size = 64,
            };
            const gated = @import("../backends/decoder_gated_runtime.zig");
            var specs: [256]ops.DecoderRuntimeLayerSpec = undefined;
            const inputs = try gated.fillDenseQwen3LayerSpecs(cfg, 1, &specs);
            const input = inputs[0];
            const layers = [_]metal_command_planner.GatedFrameCommandLowerer.Layer{.{
                .shares_kv = input.shares_kv,
                .kv_layer_index = input.kv_layer_index,
                .kv_heads = input.kv_heads,
                .head_dim = input.head_dim,
                .intermediate_size = input.intermediate_size,
                .attn_pre_norm_slot = input.attn_pre_norm_slot,
                .attn_post_norm_slot = input.attn_post_norm_slot,
                .ffn_pre_norm_slot = input.ffn_pre_norm_slot,
                .ffn_post_norm_slot = input.ffn_post_norm_slot,
                .q_head_norm_slot = input.q_head_norm_slot,
                .k_head_norm_slot = input.k_head_norm_slot,
                .q_linear_slot = input.q_linear_slot,
                .k_linear_slot = input.k_linear_slot,
                .v_linear_slot = input.v_linear_slot,
                .attention_linear_slot = input.attention_linear_slot,
                .gate_linear_slot = input.gate_ffn_linear_slot,
                .up_linear_slot = input.up_ffn_linear_slot,
                .down_linear_slot = input.down_ffn_linear_slot,
                .ple_gate_linear_slot = null,
                .ple_proj_linear_slot = null,
                .ple_post_norm_slot = null,
                .quant_formats = .{ .q = .f32, .k = .f32, .v = .f32, .attention_output = .f32, .gate = .f32, .up = .f32, .down = .f32 },
            }};
            const request: ops.DecoderRuntimePrefillFramePlanRequest = .{
                .contract = .qwen3_dense_text_prefill,
                .layer_count = 1,
                .rows = 2,
                .batch = 1,
                .seq_len = 2,
                .hidden_size = 128,
                .vocab_size = 64,
                .num_attention_heads = 1,
                .global_head_dim = 0,
                .ple_hidden_size = 0,
                .final_norm_slot = gated.finalNormSlot(1),
                .final_lm_head_slot = 0,
                .include_tail = false,
                .layers = inputs,
            };
            var owned = try MetalCompute.QwenWorkspaceMetadata.prepare(a, &request, &layers);
            defer owned.deinitOutsideExecution();
            // Metadata-only partial receiver: no SDK/provider field is ever
            // initialized or read by the pure ownership move being tested.
            var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
            var receiver: MetalCompute = undefined;
            receiver.allocator = arena.allocator();
            receiver.active_prefill_frame_plan = null;
            receiver.active_prefill_frame_plan_key = null;
            receiver.active_prefill_frame_contract_storage = .{};
            receiver.timing_stats = .{};
            owned.installAfterReserved(&receiver);
            arena.deinit(); // cold arrays MUST NOT belong to this dead arena
            defer receiver.clearActivePrefillFramePlan();
            try std.testing.expect(owned.selected == null);
            try std.testing.expectEqual(@as(usize, 0), owned.contract.command_ops.len);
            try std.testing.expect(receiver.hasReusablePrefillFramePlan(MetalCompute.prefillFramePlanKey(&request)));
            try std.testing.expect(receiver.active_prefill_frame_contract_storage.command_ops.len > 0);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}
