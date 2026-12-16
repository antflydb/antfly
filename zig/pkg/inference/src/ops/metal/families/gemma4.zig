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

//! Gemma 4 paths of `MetalCompute` (A4B experts, per-layer embeddings, MTP drafting).
//!
//! Only Gemma 4-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `metal_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const audio_tape = @import("../../../execution/audio_schedule.zig");
const metal_command_planner = @import("../../../graph/metal_command_planner.zig");
const ocrLogitSummary = @import("../../../util/ocr_parity.zig").ocrLogitSummary;
const ops = @import("../../ops.zig");
const runtime_root = @import("../../../runtime/root.zig");
const std = @import("std");
const metal_compute_mod = @import("../../metal_compute.zig");
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = metal_compute_mod.CT;
const MetalTensor = metal_compute_mod.MetalTensor;
const ParameterIdentity = metal_compute_mod.ParameterIdentity;
const a4bConfigAllowsPreparedResidentMoe = metal_compute_mod.a4bConfigAllowsPreparedResidentMoe;
const a4bExplicitCandidateEnabled = metal_compute_mod.a4bExplicitCandidateEnabled;
const disableRuntimeElementwise = metal_compute_mod.disableRuntimeElementwise;
const getenvBool = metal_compute_mod.getenvBool;
const sameMetalRuntime = metal_compute_mod.sameMetalRuntime;
const ActiveLayerDeviceResult = MetalCompute.ActiveLayerDeviceResult;
const Buf = MetalCompute.Buf;
const CachedPreparedSlot = MetalCompute.CachedPreparedSlot;
const DecodeBatchHostInputs = MetalCompute.DecodeBatchHostInputs;
const DecodeBatchInitialTensors = MetalCompute.DecodeBatchInitialTensors;
const DynamicLinearSlotKey = MetalCompute.DynamicLinearSlotKey;
const DynamicRmsNormSlotKey = MetalCompute.DynamicRmsNormSlotKey;
const MetalNativeProvider = MetalCompute.MetalNativeProvider;
const addOp = MetalCompute.addOp;
const allocUninitF32ShapeOp = MetalCompute.allocUninitF32ShapeOp;
const canonicalOcrLayer = MetalCompute.canonicalOcrLayer;
const commitPagedKvLayerDeviceWrite = MetalCompute.commitPagedKvLayerDeviceWrite;
const copyRows2DOp = MetalCompute.copyRows2DOp;
const decoderRuntimeApplyActivationOp = MetalCompute.decoderRuntimeApplyActivationOp;
const decoderRuntimeApplyLinearOp = MetalCompute.decoderRuntimeApplyLinearOp;
const decoderRuntimeApplyRmsNormLinearArgmaxOp = MetalCompute.decoderRuntimeApplyRmsNormLinearArgmaxOp;
const decoderRuntimeApplyRmsNormOp = MetalCompute.decoderRuntimeApplyRmsNormOp;
const decoderRuntimeArgmaxRowsSuppressOp = MetalCompute.decoderRuntimeArgmaxRowsSuppressOp;
const deinit = MetalCompute.deinit;
const dynamicLinearDenseBufferKey = MetalCompute.dynamicLinearDenseBufferKey;
const dynamicRmsNormSlotKey = MetalCompute.dynamicRmsNormSlotKey;
const freeOp = MetalCompute.freeOp;
const metal_runtime = MetalCompute.metal_runtime;
const monotonicNowNs = MetalCompute.monotonicNowNs;
const multiplyOp = MetalCompute.multiplyOp;
const ocrRowwiseBlock = MetalCompute.ocrRowwiseBlock;
const ocrRowwisePrepared = MetalCompute.ocrRowwisePrepared;
const ocrRowwiseQkv = MetalCompute.ocrRowwiseQkv;
const pagedKvLayerFromDeviceHookWithPendingSuffix = MetalCompute.pagedKvLayerFromDeviceHookWithPendingSuffix;
const pagedSlotAttentionSupported = MetalCompute.pagedSlotAttentionSupported;
const parameterCacheReusable = MetalCompute.parameterCacheReusable;
const parameterIdentity = MetalCompute.parameterIdentity;
const prepareCanonicalOcrInputs = MetalCompute.prepareCanonicalOcrInputs;
const prepareDecodeBatchInitialTensors = MetalCompute.prepareDecodeBatchInitialTensors;
const quantizedStorageLinearSlotKey = MetalCompute.quantizedStorageLinearSlotKey;
const reportOcrParity = MetalCompute.reportOcrParity;
const reshapeDecodeTensorView = MetalCompute.reshapeDecodeTensorView;
const rooflineAdd = MetalCompute.rooflineAdd;
const rooflineF32Bytes = MetalCompute.rooflineF32Bytes;
const rooflineMul = MetalCompute.rooflineMul;
const rooflineQ4LinearBytes = MetalCompute.rooflineQ4LinearBytes;
const sliceDecodePleLayerView = MetalCompute.sliceDecodePleLayerView;
const sliceLastDimOp = MetalCompute.sliceLastDimOp;
const sliceRows2DOp = MetalCompute.sliceRows2DOp;
const toBuf = MetalCompute.toBuf;
const writePagedKvSuffixDeviceFromTensors = MetalCompute.writePagedKvSuffixDeviceFromTensors;

/// Read-only simulation of several bounded expert arenas. It consumes route
/// IDs already returned by the authoritative selector and never publishes a
/// slot map or touches weight storage.
pub const A4bProjectedArenaTelemetry = struct {
    const capacity_count = ops.a4b_projected_slot_capacities.len;
    const max_layers = runtime_root.moe.expert_slot_arena.max_layers;
    const max_experts = runtime_root.moe.expert_slot_arena.max_experts;
    const ExpertSlotArena = runtime_root.moe.expert_slot_arena.ExpertSlotArena;

    fn initialArenas() [capacity_count]ExpertSlotArena {
        var arenas: [capacity_count]ExpertSlotArena = undefined;
        for (ops.a4b_projected_slot_capacities, 0..) |capacity, projection| {
            arenas[projection] = ExpertSlotArena.init(capacity) catch unreachable;
        }
        return arenas;
    }

    arenas: [capacity_count]ExpertSlotArena = initialArenas(),
    token_all_hit: [capacity_count]bool = @as([capacity_count]bool, @splat(false)),
    token_active: bool = false,
    next_layer: usize = 0,

    pub fn reset(self: *A4bProjectedArenaTelemetry) void {
        self.* = .{};
    }

    fn observe(
        self: *A4bProjectedArenaTelemetry,
        stats: *ops.NativeQuantTimingStats,
        layer: usize,
        layer_count: usize,
        expert_count: usize,
        experts: []const u32,
    ) void {
        if (layer_count == 0 or layer_count > max_layers or layer >= layer_count or
            expert_count == 0 or expert_count > max_experts or experts.len == 0)
        {
            self.token_active = false;
            return;
        }

        if (layer == 0) {
            self.token_active = true;
            self.next_layer = 0;
            self.token_all_hit = @as([capacity_count]bool, @splat(true));
        } else if (!self.token_active or layer != self.next_layer) {
            self.token_active = false;
            return;
        }

        for (0..capacity_count) |projection| {
            const observation = self.arenas[projection].observeRoute(
                layer,
                expert_count,
                experts,
            ) catch {
                self.token_active = false;
                return;
            };
            stats.a4b_moe_projected_layer_attempts[projection] +|= 1;
            stats.a4b_moe_projected_route_hits[projection] +|= observation.hit_count;
            stats.a4b_moe_projected_route_misses[projection] +|= observation.miss_count;
            if (observation.all_hit_before_update) {
                stats.a4b_moe_projected_all_hit_layers[projection] +|= 1;
            } else {
                self.token_all_hit[projection] = false;
            }
        }

        self.next_layer = layer + 1;
        if (self.next_layer != layer_count) return;
        for (0..capacity_count) |projection| {
            stats.a4b_moe_projected_token_attempts[projection] +|= 1;
            if (self.token_all_hit[projection]) {
                stats.a4b_moe_projected_all_hit_tokens[projection] +|= 1;
            }
        }
        self.token_active = false;
    }
};

test "metal_compute: projected A4B arenas distinguish cold and warm tokens" {
    var telemetry = A4bProjectedArenaTelemetry{};
    var stats = ops.NativeQuantTimingStats{};
    const route = [_]u32{ 0, 1, 2, 3, 4, 5, 6, 7 };

    telemetry.observe(&stats, 0, 2, 128, &route);
    telemetry.observe(&stats, 1, 2, 128, &route);
    telemetry.observe(&stats, 0, 2, 128, &route);
    telemetry.observe(&stats, 1, 2, 128, &route);

    for (0..ops.a4b_projected_slot_capacities.len) |projection| {
        try std.testing.expectEqual(@as(u64, 4), stats.a4b_moe_projected_layer_attempts[projection]);
        try std.testing.expectEqual(@as(u64, 16), stats.a4b_moe_projected_route_hits[projection]);
        try std.testing.expectEqual(@as(u64, 16), stats.a4b_moe_projected_route_misses[projection]);
        try std.testing.expectEqual(@as(u64, 2), stats.a4b_moe_projected_all_hit_layers[projection]);
        try std.testing.expectEqual(@as(u64, 2), stats.a4b_moe_projected_token_attempts[projection]);
        try std.testing.expectEqual(@as(u64, 1), stats.a4b_moe_projected_all_hit_tokens[projection]);
    }
}

test "metal_compute: projected A4B arenas expose capacity working set" {
    var telemetry = A4bProjectedArenaTelemetry{};
    var stats = ops.NativeQuantTimingStats{};
    const route_a = [_]u32{ 0, 1, 2, 3, 4, 5, 6, 7 };
    const route_b = [_]u32{ 4, 5, 6, 7, 8, 9, 10, 11 };

    telemetry.observe(&stats, 0, 1, 128, &route_a);
    telemetry.observe(&stats, 0, 1, 128, &route_b);
    telemetry.observe(&stats, 0, 1, 128, &route_a);

    for (0..ops.a4b_projected_slot_capacities.len) |projection| {
        try std.testing.expectEqual(@as(u64, 3), stats.a4b_moe_projected_token_attempts[projection]);
    }
    try std.testing.expectEqual(@as(u64, 0), stats.a4b_moe_projected_all_hit_tokens[0]);
    try std.testing.expectEqual(@as(u64, 1), stats.a4b_moe_projected_all_hit_tokens[1]);
    try std.testing.expectEqual(@as(u64, 1), stats.a4b_moe_projected_all_hit_tokens[2]);
    try std.testing.expectEqual(@as(u64, 1), stats.a4b_moe_projected_all_hit_tokens[3]);
}

test "metal_compute: projected A4B arena policy matches authoritative directory" {
    const routes = [_][8]u32{
        .{ 0, 1, 2, 3, 4, 5, 6, 7 },
        .{ 4, 5, 6, 7, 8, 9, 10, 11 },
        .{ 0, 1, 2, 3, 4, 5, 6, 7 },
        .{ 8, 9, 10, 11, 12, 13, 14, 15 },
        .{ 4, 5, 6, 7, 8, 9, 10, 11 },
    };

    for (ops.a4b_projected_slot_capacities, 0..) |capacity, projection| {
        var telemetry = A4bProjectedArenaTelemetry{};
        var stats = ops.NativeQuantTimingStats{};
        var authoritative = try runtime_root.moe.expert_slot_arena.ExpertSlotArena.init(capacity);
        for (routes) |route| {
            const expected = try authoritative.observeRoute(0, 128, &route);
            const prior_hits = stats.a4b_moe_projected_route_hits[projection];
            const prior_misses = stats.a4b_moe_projected_route_misses[projection];
            const prior_all_hit = stats.a4b_moe_projected_all_hit_tokens[projection];
            telemetry.observe(&stats, 0, 1, 128, &route);
            try std.testing.expectEqual(
                @as(u64, @intCast(expected.hit_count)),
                stats.a4b_moe_projected_route_hits[projection] - prior_hits,
            );
            try std.testing.expectEqual(
                @as(u64, @intCast(expected.miss_count)),
                stats.a4b_moe_projected_route_misses[projection] - prior_misses,
            );
            try std.testing.expectEqual(
                @as(u64, @intFromBool(expected.all_hit_before_update)),
                stats.a4b_moe_projected_all_hit_tokens[projection] - prior_all_hit,
            );
        }
    }
}

pub const A4bPreparedMoeLayerRequest = struct {
    layer_index: usize,
    hidden_size: usize,
    shared_intermediate_size: usize,
    expert_intermediate_size: usize,
    num_experts: usize,
    top_k: usize,
    packed_gate: CT,
    packed_up: CT,
    packed_down: CT,
    expert_scale: CT,
    shared_pre_norm: CT,
    routed_pre_norm: CT,
    router_pre_norm: CT,
    shared_post_norm: CT,
    routed_post_norm: CT,
    combined_post_norm: CT,
    norm_weight_offset: f32,
};

pub const PreparedA4bMoeLayer = struct {
    gate: metal_runtime.PackedMoeLinearDescriptor,
    up: metal_runtime.PackedMoeLinearDescriptor,
    down: metal_runtime.PackedMoeLinearDescriptor,
    hidden_size: usize,
    shared_intermediate_size: usize,
    expert_intermediate_size: usize,
    num_experts: usize,
    top_k: usize,
    expert_scale: ?MetalTensor = null,
    shared_pre_norm: ?MetalTensor = null,
    routed_pre_norm: ?MetalTensor = null,
    router_pre_norm: ?MetalTensor = null,
    shared_post_norm: ?MetalTensor = null,
    routed_post_norm: ?MetalTensor = null,
    combined_post_norm: ?MetalTensor = null,

    pub fn complete(self: *const PreparedA4bMoeLayer) bool {
        return self.expert_scale != null and
            self.shared_pre_norm != null and
            self.routed_pre_norm != null and
            self.router_pre_norm != null and
            self.shared_post_norm != null and
            self.routed_post_norm != null and
            self.combined_post_norm != null;
    }

    pub fn deinit(self: *PreparedA4bMoeLayer) void {
        if (self.expert_scale) |*tensor| tensor.deinit();
        if (self.shared_pre_norm) |*tensor| tensor.deinit();
        if (self.routed_pre_norm) |*tensor| tensor.deinit();
        if (self.router_pre_norm) |*tensor| tensor.deinit();
        if (self.shared_post_norm) |*tensor| tensor.deinit();
        if (self.routed_post_norm) |*tensor| tensor.deinit();
        if (self.combined_post_norm) |*tensor| tensor.deinit();
        self.* = undefined;
    }
};

/// Installs the immutable portion of one qualified A4B layer into the
/// Metal backend. The packed descriptors alias the resident model buffer;
/// subsequent qLen=1 frames never reconstruct weight wrappers or inspect
/// GGUF metadata on the host.
/// Provider slots survive across requests. The routed projections and their
/// scale vectors belong to each compute handle and must also be ready.
pub fn hasPreparedMoeLayers(self: *const MetalCompute, config: @import("../../../models/gpt.zig").Config, layer_count: usize) bool {
    const family = @import("../../../architectures/gemma4_runtime.zig");
    if (!family.isQualifiedA4bArchitecture(config)) return true;
    const prepared_layers = family.preparedLayers(@min(config.num_hidden_layers, layer_count));
    if (prepared_layers > self.a4b_prepared_moe_layers.len) return false;
    for (self.a4b_prepared_moe_layers[0..prepared_layers]) |*entry| {
        const state = if (entry.*) |*prepared| prepared else return false;
        if (!state.complete()) return false;
    }
    return true;
}

pub fn prepareA4bMoeLayer(
    cb: *const ops.ComputeBackend,
    request: *const A4bPreparedMoeLayerRequest,
) !bool {
    if (cb.kind() != .metal) return false;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    if (!metal_compute_mod.residentExpertsFeatureEnabled(
        self,
        "ANTFLY_METAL_ENABLE_A4B_PREPARED_DECODE",
        "ANTFLY_METAL_DISABLE_A4B_PREPARED_DECODE",
    )) return false;
    const config = self.data.a4b_inference orelse return false;
    if (!a4bConfigAllowsPreparedResidentMoe(config)) return false;
    if (request.layer_index >= self.a4b_prepared_moe_layers.len or
        request.layer_index >= config.geometry.moe_layer_count or
        request.hidden_size != config.geometry.hidden_size or
        request.expert_intermediate_size != config.geometry.expert_intermediate_size or
        request.num_experts != config.geometry.expert_count or
        request.top_k != config.geometry.top_k or
        request.shared_intermediate_size == 0) return false;
    if (request.layer_index == 0 and
        !metal_runtime.configureA4bDagScheduler(self.provider_impl.raw_decode_runtime, true))
    {
        return false;
    }

    if (self.a4b_prepared_moe_layers[request.layer_index]) |*existing| {
        if (existing.complete() and
            existing.hidden_size == request.hidden_size and
            existing.shared_intermediate_size == request.shared_intermediate_size and
            existing.expert_intermediate_size == request.expert_intermediate_size and
            existing.num_experts == request.num_experts and
            existing.top_k == request.top_k) return true;
        existing.deinit();
        self.a4b_prepared_moe_layers[request.layer_index] = null;
    }

    const gate = (try self.ensurePackedMoeLinearDescriptor(
        request.packed_gate,
        request.hidden_size,
        request.expert_intermediate_size,
    )) orelse return false;
    const up = (try self.ensurePackedMoeLinearDescriptor(
        request.packed_up,
        request.hidden_size,
        request.expert_intermediate_size,
    )) orelse return false;
    const down = (try self.ensurePackedMoeLinearDescriptor(
        request.packed_down,
        request.expert_intermediate_size,
        request.hidden_size,
    )) orelse return false;

    var prepared = PreparedA4bMoeLayer{
        .gate = gate,
        .up = up,
        .down = down,
        .hidden_size = request.hidden_size,
        .shared_intermediate_size = request.shared_intermediate_size,
        .expert_intermediate_size = request.expert_intermediate_size,
        .num_experts = request.num_experts,
        .top_k = request.top_k,
    };
    errdefer prepared.deinit();
    prepared.expert_scale = try self.uploadPreparedA4bVector(request.expert_scale, request.num_experts, 0.0);
    prepared.shared_pre_norm = try self.uploadPreparedA4bVector(request.shared_pre_norm, request.hidden_size, request.norm_weight_offset);
    prepared.routed_pre_norm = try self.uploadPreparedA4bVector(request.routed_pre_norm, request.hidden_size, request.norm_weight_offset);
    prepared.router_pre_norm = try self.uploadPreparedA4bVector(request.router_pre_norm, request.hidden_size, 0.0);
    prepared.shared_post_norm = try self.uploadPreparedA4bVector(request.shared_post_norm, request.hidden_size, request.norm_weight_offset);
    prepared.routed_post_norm = try self.uploadPreparedA4bVector(request.routed_post_norm, request.hidden_size, request.norm_weight_offset);
    prepared.combined_post_norm = try self.uploadPreparedA4bVector(request.combined_post_norm, request.hidden_size, request.norm_weight_offset);
    if (!prepared.complete()) return false;
    self.a4b_prepared_moe_layers[request.layer_index] = prepared;
    return true;
}

pub fn applyPleResidual(
    cb: *const ops.ComputeBackend,
    hidden: CT,
    ple: CT,
    gate_linear_slot: usize,
    proj_linear_slot: usize,
    post_norm_slot: usize,
    hidden_size: usize,
    ple_hidden_size: usize,
    eps: f32,
    activation: ops.DecoderRuntimeActivationKind,
) !?CT {
    if (!cb.isDirect(.metal)) return null;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    var hidden_tensor = try self.ownedMetalTensorFromCt(hidden);
    defer hidden_tensor.deinit();
    var ple_tensor = try self.ownedMetalTensorFromCt(ple);
    defer ple_tensor.deinit();
    const result = (try metal_runtime.decoderRuntimeApplyPleResidualDevice(self.provider_impl, .{
        .hidden = hidden_tensor,
        .ple = ple_tensor,
        .gate_linear_slot = gate_linear_slot,
        .proj_linear_slot = proj_linear_slot,
        .post_norm_slot = post_norm_slot,
        .hidden_size = hidden_size,
        .ple_hidden_size = ple_hidden_size,
        .eps = eps,
        .activation = activation,
    })) orelse return null;
    return self.takeTensor(result);
}

pub fn observeProjectedA4bArena(
    self: *MetalCompute,
    layer_index: usize,
    rows: usize,
    num_experts: usize,
    top_k: usize,
    expert_ids: []const u32,
) void {
    const requested = self.a4b_projected_arena_telemetry_requested orelse blk: {
        const enabled = getenvBool("ANTFLY_METAL_ENABLE_A4B_PROJECTED_ARENA_TELEMETRY");
        self.a4b_projected_arena_telemetry_requested = enabled;
        break :blk enabled;
    };
    if (!requested) return;
    const config = self.data.a4b_inference orelse return;
    if (rows != 1 or num_experts != config.geometry.expert_count or
        top_k != config.geometry.top_k or expert_ids.len != top_k)
    {
        return;
    }
    const telemetry = self.a4b_projected_arena_telemetry orelse blk: {
        const created = self.allocator.create(A4bProjectedArenaTelemetry) catch return;
        created.* = .{};
        self.a4b_projected_arena_telemetry = created;
        break :blk created;
    };
    self.timing_stats.a4b_moe_projected_enabled = 1;
    telemetry.observe(
        &self.timing_stats,
        layer_index,
        config.geometry.moe_layer_count,
        num_experts,
        expert_ids,
    );
}

pub fn prewarmA4bMappedLayer0Op(
    ctx: *anyopaque,
    request: *const ops.A4bMappedLayer0PrewarmRequest,
) anyerror!?ops.A4bMappedLayer0PrewarmResult {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!getenvBool("ANTFLY_METAL_ENABLE_A4B_LAYER0_DEVICE_MAPPED_MOE") or
        !getenvBool("ANTFLY_METAL_ENABLE_A4B_LAYER0_DEVICE_MAPPED_PREWARM")) return null;
    if (self.a4b_mapped_layer0_prewarm_result) |result| return result;
    const config = self.data.a4b_inference orelse return null;
    if (request.layer_index != 0) return null;
    const hidden_size: usize = @intCast(config.geometry.hidden_size);
    const inter_size: usize = @intCast(config.geometry.expert_intermediate_size);
    const expert_count: usize = @intCast(config.geometry.expert_count);

    self.timing_stats.a4b_moe_mapped_layer0_prewarm_attempts +|= 1;
    const started_at = monotonicNowNs();
    defer {
        const elapsed = monotonicNowNs() - started_at;
        const elapsed_nanos = std.math.cast(u64, elapsed) orelse std.math.maxInt(u64);
        self.timing_stats.a4b_moe_mapped_layer0_prewarm_nanos +|= elapsed_nanos;
        if (self.a4b_mapped_layer0_prewarm_result != null) {
            self.a4b_mapped_layer0_prewarm_nanos = elapsed_nanos;
        }
    }
    const gate = (try self.ensurePackedMoeLinearDescriptor(
        request.w1,
        hidden_size,
        inter_size,
    )) orelse {
        self.timing_stats.a4b_moe_mapped_layer0_prewarm_failures +|= 1;
        return error.A4bMetalRouteUnavailable;
    };
    const up = (try self.ensurePackedMoeLinearDescriptor(
        request.w3,
        hidden_size,
        inter_size,
    )) orelse {
        self.timing_stats.a4b_moe_mapped_layer0_prewarm_failures +|= 1;
        return error.A4bMetalRouteUnavailable;
    };
    const down = (try self.ensurePackedMoeLinearDescriptor(
        request.w2,
        inter_size,
        hidden_size,
    )) orelse {
        self.timing_stats.a4b_moe_mapped_layer0_prewarm_failures +|= 1;
        return error.A4bMetalRouteUnavailable;
    };
    const result = metal_runtime.decoderRuntimePrewarmMappedMoeLayer0(
        self.provider_impl,
        request.layer_index,
        gate,
        up,
        down,
        hidden_size,
        inter_size,
        expert_count,
    ) orelse {
        self.timing_stats.a4b_moe_mapped_layer0_prewarm_failures +|= 1;
        return error.A4bMetalRouteDispatchFailed;
    };
    self.a4b_mapped_layer0_prewarm_result = result;
    self.timing_stats.a4b_moe_mapped_layer0_prewarm_successes +|= 1;
    self.timing_stats.a4b_moe_mapped_layer0_prewarm_logical_bytes +|= result.logical_bytes;
    self.timing_stats.a4b_moe_mapped_layer0_prewarm_page_touches +|= result.page_touches;
    return result;
}

pub const PleReadiness = struct {
    gates: [2]DynamicLinearSlotKey,
    norm: DynamicRmsNormSlotKey,
    state: State,
    const State = struct {
        declarations: [3]?CachedPreparedSlot = @splat(null),
        formats: [2]?metal_command_planner.QuantMatmulFormat = @splat(null),
    };
    pub fn current(self: *const @This(), compute: *MetalCompute) State {
        var result = State{};
        for (self.gates, 0..) |key, i| {
            const entry = compute.dynamic_linear_slots.get(key) orelse continue;
            if (!entry.live(compute.provider_impl, .linear)) continue;
            result.declarations[i] = entry;
            result.formats[i] = compute.publishedLinearMatmulFormatForLinearSlot(entry.slot, key.in_dim, key.out_dim);
        }
        if (compute.dynamic_rms_norm_slots.get(self.norm)) |entry| {
            if (entry.live(compute.provider_impl, .rms_norm)) result.declarations[2] = entry;
        }
        return result;
    }
    pub fn fromSources(compute: *MetalCompute, sources: [3]CT, spec: @import("../../../execution/region_schedule.zig").DispatchRequirement.Ple) ?@This() {
        var result: @This() = .{ .gates = undefined, .norm = dynamicRmsNormSlotKey(sources[2], spec.hidden_size), .state = .{} };
        if (!parameterCacheReusable(result.norm.weight_value)) return null;
        for (sources[0..2], [_]usize{ spec.hidden_size, spec.ple_hidden_size }, [_]usize{ spec.ple_hidden_size, spec.hidden_size }, &result.gates) |source, in_dim, out_dim, *key| {
            const storage = toBuf(source).quantized_storage orelse return null;
            if (!compute.namedQuantizedSource(source) or storage.shape.len != 2 or storage.shape[0] != out_dim or storage.shape[1] != in_dim) return null;
            key.* = quantizedStorageLinearSlotKey(source, in_dim, out_dim);
            key.bias_value = .{ .value = 0, .version = 0 };
        }
        result.state = result.current(compute);
        return result;
    }
};

pub const QuantizedPlePins = struct {
    sources: [3]CT,
    versions: [3]ParameterIdentity,
    declarations: [3]MetalNativeProvider.PrivateDeclarationPin,
    payloads: [2]?@import("../../../backends/prepared_slot_owner.zig").Owner.Pin,
    format: metal_runtime.MetalQuantFormat,

    pub fn matchesSource(self: *const @This(), index: usize, actual: CT) bool {
        if (!std.meta.eql(parameterIdentity(toBuf(actual)) orelse return false, self.versions[index])) return false;
        return if (index < 2) actual == self.sources[index] else dynamicLinearDenseBufferKey(toBuf(actual)) == dynamicLinearDenseBufferKey(toBuf(self.sources[index]));
    }
    pub fn valid(self: *const @This()) bool {
        for (self.sources, self.versions, self.declarations) |source, expected, declaration| {
            if (!declaration.valid() or !std.meta.eql(parameterIdentity(toBuf(source)) orelse return false, expected)) return false;
        }
        for (self.payloads) |maybe| if (maybe) |payload| if (!payload.valid()) return false;
        return true;
    }
    pub fn release(self: *const @This()) void {
        for (self.declarations) |declaration| declaration.release();
        for (self.payloads) |maybe| if (maybe) |payload| payload.release();
    }
    pub fn prepare(compute: *MetalCompute, sources: [3]CT, watch: PleReadiness, spec: @import("../../../execution/region_schedule.zig").DispatchRequirement.Ple) !?@This() {
        if (!compute.ownsMetadataIndex()) return null;
        var pins: @This() = undefined;
        pins.sources = sources;
        pins.payloads = @splat(null);
        for (sources, &pins.versions) |source, *version| {
            version.* = parameterIdentity(toBuf(source)) orelse return null;
            if (!parameterCacheReusable(version.*)) return null;
        }
        var count: usize = 0;
        var installed = false;
        defer if (!installed) {
            for (pins.declarations[0..count]) |decl| decl.release();
            for (pins.payloads) |maybe| if (maybe) |payload| payload.release();
        };
        const provider = compute.provider_impl;
        for (watch.state.declarations[0..2], watch.state.formats, 0..) |entry, published, i| {
            const declared = entry orelse return null;
            const format: metal_runtime.MetalQuantFormat = switch (published orelse return null) {
                .q4_0 => .q4_0,
                .q4_k => .q4_k,
                .q8_0 => .q8_0,
                else => return null,
            };
            if (i == 0) pins.format = format else if (pins.format != format) return null;
            pins.payloads[i] = provider.pinLinearSlotForPersistentUseWithIndexHeld(declared.slot) catch return null;
            pins.declarations[i] = (if (pins.payloads[i]) |payload|
                provider.pinCachedLinearDeclarationWithIndexHeld(declared.slot, declared.declaration_id, payload)
            else
                provider.pinPrivateLinearDeclaration(declared.slot, declared.declaration_id)) catch return null;
            count += 1;
        }
        const norm = watch.state.declarations[2] orelse return null;
        pins.declarations[2] = provider.pinPrivateRmsNormDeclaration(norm.slot, norm.declaration_id) catch return null;
        count += 1;
        if (!metal_runtime.antfly_metal_quantized_ple_ready(provider.raw_decode_runtime, @backingInt(pins.format), pins.declarations[0].slot, pins.declarations[1].slot, norm.slot, spec.rows, spec.hidden_size, spec.ple_hidden_size)) return null;
        installed = true;
        return pins;
    }
};

fn gemma4AudioLocalAttentionOp(
    ctx: *anyopaque,
    q: CT,
    k: CT,
    v: CT,
    rel: CT,
    q_dim_scales: CT,
    valid: CT,
    params: ops.Gemma4AudioLocalAttentionParams,
) anyerror!?CT {
    if (params.arithmetic != .combined_f32 or params.publication != .f32) return null;
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (disableRuntimeElementwise()) return null;
    var q_mt = (try self.gemma4AudioDeviceOperand(q)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&q_mt);
    var k_mt = (try self.gemma4AudioDeviceOperand(k)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&k_mt);
    var v_mt = (try self.gemma4AudioDeviceOperand(v)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&v_mt);
    var rel_mt = (try self.gemma4AudioDeviceOperand(rel)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&rel_mt);
    var scales_mt = (try self.gemma4AudioDeviceOperand(q_dim_scales)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&scales_mt);
    var valid_mt = (try self.gemma4AudioDeviceOperand(valid)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&valid_mt);
    const raw = metal_runtime.RawGemma4AudioAttentionParams{
        .rows = std.math.cast(u32, params.rows) orelse return null,
        .hidden = std.math.cast(u32, params.hidden) orelse return null,
        .heads = std.math.cast(u32, params.heads) orelse return null,
        .head_dim = std.math.cast(u32, params.head_dim) orelse return null,
        .chunk = std.math.cast(u32, params.chunk) orelse return null,
        .context_left = std.math.cast(u32, params.context_left) orelse return null,
        .context = std.math.cast(u32, params.context) orelse return null,
        .k_scale = params.k_scale,
        .logit_cap = params.logit_cap,
        .invalid_value = params.invalid_value,
        .reserved = @as(u32, @intFromBool(params.exclude_farthest_key)) | (@as(u32, @intFromBool(params.segmented)) << 1),
        .qkv_stride = if (params.packed_qkv) std.math.cast(u32, std.math.mul(usize, params.hidden, 3) catch return null) orelse return null else 0,
        .qkv_flags = params.packed_clamp_flags,
        .qkv_bounds = params.packed_bounds,
    };
    if (try metal_runtime.decoderRuntimeGemma4AudioLocalAttention(self.provider_impl, q_mt, k_mt, v_mt, rel_mt, scales_mt, valid_mt, raw)) |tensor| {
        return self.takeTensor(tensor);
    }
    return null;
}

pub fn audioTapeGemma4AudioLocalAttention(ctx: *anyopaque, q: CT, k: CT, v: CT, rel: CT, q_dim_scales: CT, valid: CT, params: ops.Gemma4AudioLocalAttentionParams) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const result = try gemma4AudioLocalAttentionOp(ctx, q, k, v, rel, q_dim_scales, valid, params);
    if (self.audio_capture) |capture| if (!capture.failed) {
        if (result) |output| {
            var node = audio_tape.Node{ .args = undefined };
            node.inputs[0] = self.audioTapeInput(capture, q) catch {
                capture.failed = true;
                return result;
            };
            node.inputs[1] = self.audioTapeInput(capture, k) catch {
                capture.failed = true;
                return result;
            };
            node.inputs[2] = self.audioTapeInput(capture, v) catch {
                capture.failed = true;
                return result;
            };
            node.inputs[3] = self.audioTapeInput(capture, rel) catch {
                capture.failed = true;
                return result;
            };
            node.inputs[4] = self.audioTapeInput(capture, q_dim_scales) catch {
                capture.failed = true;
                return result;
            };
            node.inputs[5] = self.audioTapeInput(capture, valid) catch {
                capture.failed = true;
                return result;
            };
            node.input_count = 6;
            node.args = .{ .gemma4AudioLocalAttention = .{ .q = node.inputs[0], .k = node.inputs[1], .v = node.inputs[2], .rel = node.inputs[3], .q_dim_scales = node.inputs[4], .valid = node.inputs[5], .params = params } };
            self.audioTapeAppend(capture, node, output);
        }
    };
    return result;
}

pub fn computeDecodePleVectors(
    self: *MetalCompute,
    request: *const ops.DecoderRuntimeDecodeRequest,
    initial: *const DecodeBatchInitialTensors,
) !?MetalTensor {
    const ple_model_proj_slot = request.ple_model_proj_slot orelse return null;
    const ple_proj_norm_slot = request.ple_proj_norm_slot orelse return null;
    const ple_token_embedding = initial.ple_token_embedding orelse return null;
    const ple_total_dim = std.math.mul(usize, request.ple_hidden_size, request.layer_count) catch return null;

    const planned_scope = try self.beginPlannedGraphScopeForSelf(.ple);
    var ended = false;
    defer if (!ended) self.abortPlannedGraphScopeForSelf(planned_scope);
    var output = encode: {
        var ple_region_scope = metal_runtime.pushComputeRegion(self.provider_impl.raw_decode_runtime, .ple);
        defer self.retireTemporaryWorkspaceValue(&ple_region_scope);

        var model_proj = (try metal_runtime.decoderRuntimeApplyLinear(self.provider_impl, .{
            .slot = ple_model_proj_slot,
            .input = initial.hidden,
            .in_dim = request.hidden_size,
            .out_dim = ple_total_dim,
        })) orelse return null;
        defer self.retireTemporaryWorkspaceValue(&model_proj);

        const flat_rows = std.math.mul(usize, request.items.len, request.layer_count) catch return null;
        var projected_flat = (try reshapeDecodeTensorView(&model_proj, flat_rows, request.ple_hidden_size)) orelse return null;
        defer self.retireTemporaryWorkspaceValue(&projected_flat);

        var normed_flat = (try metal_runtime.decoderRuntimeApplyRmsNorm(self.provider_impl, .{
            .slot = ple_proj_norm_slot,
            .input = projected_flat,
            .hidden_size = request.ple_hidden_size,
            // The projection scale is folded out of this normalization.
            .eps = request.norm_eps * @as(f32, @floatFromInt(request.hidden_size)),
        }, &self.timing_stats)) orelse return null;
        defer self.retireTemporaryWorkspaceValue(&normed_flat);

        var normed_proj = (try reshapeDecodeTensorView(&normed_flat, request.items.len, ple_total_dim)) orelse return null;
        defer self.retireTemporaryWorkspaceValue(&normed_proj);

        break :encode (try metal_runtime.decoderRuntimeApplyAddScale(self.provider_impl, .{
            .lhs = ple_token_embedding,
            .rhs = normed_proj,
            .dim = ple_total_dim,
            .scale = 1.0 / @sqrt(@as(f32, 2.0)),
        }, &self.timing_stats)) orelse return null;
    };
    errdefer self.retireTemporaryWorkspaceValue(&output);
    ended = true;
    try self.endPlannedGraphScopeForSelf(planned_scope);
    return output;
}

pub fn applyDecodePleLayer(
    self: *MetalCompute,
    request: *const ops.DecoderRuntimeDecodeRequest,
    layer: *const ops.DecoderRuntimeLayerSpec,
    layer_index: usize,
    hidden: MetalTensor,
    ple_vectors: MetalTensor,
) !?MetalTensor {
    const ple_gate_linear_slot = layer.ple_gate_linear_slot orelse return null;
    const ple_proj_linear_slot = layer.ple_proj_linear_slot orelse return null;
    const ple_post_norm_slot = layer.ple_post_norm_slot orelse return null;
    var ple_input = (try sliceDecodePleLayerView(
        &ple_vectors,
        request.items.len,
        layer_index,
        request.ple_hidden_size,
        request.layer_count,
    )) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&ple_input);
    try self.maybeDumpDecodeStageTensor("ple-input", layer_index, ple_input, request.ple_hidden_size);

    if (try metal_runtime.decoderRuntimeApplyPleResidualDevice(self.provider_impl, .{
        .hidden = hidden,
        .ple = ple_input,
        .gate_linear_slot = ple_gate_linear_slot,
        .proj_linear_slot = ple_proj_linear_slot,
        .post_norm_slot = ple_post_norm_slot,
        .hidden_size = request.hidden_size,
        .ple_hidden_size = request.ple_hidden_size,
        .eps = request.norm_eps,
        .activation = request.activation,
    })) |tensor| {
        return tensor;
    }

    var gate_proj = (try metal_runtime.decoderRuntimeApplyLinear(self.provider_impl, .{
        .slot = ple_gate_linear_slot,
        .input = hidden,
        .in_dim = request.hidden_size,
        .out_dim = request.ple_hidden_size,
    })) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&gate_proj);
    try self.maybeDumpDecodeStageTensor("ple-gate-proj", layer_index, gate_proj, request.ple_hidden_size);

    var gate = (try metal_runtime.decoderRuntimeApplyActivation(self.provider_impl, .{
        .input = gate_proj,
        .kind = request.activation,
        .dim = request.ple_hidden_size,
    }, &self.timing_stats)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&gate);
    try self.maybeDumpDecodeStageTensor("ple-gate", layer_index, gate, request.ple_hidden_size);

    var gated = (try metal_runtime.decoderRuntimeApplyMultiply(
        self.provider_impl,
        gate,
        ple_input,
        request.ple_hidden_size,
    )) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&gated);
    try self.maybeDumpDecodeStageTensor("ple-gated", layer_index, gated, request.ple_hidden_size);

    var projected = (try metal_runtime.decoderRuntimeApplyLinear(self.provider_impl, .{
        .slot = ple_proj_linear_slot,
        .input = gated,
        .in_dim = request.ple_hidden_size,
        .out_dim = request.hidden_size,
    })) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&projected);
    try self.maybeDumpDecodeStageTensor("ple-proj", layer_index, projected, request.hidden_size);

    var normed = (try metal_runtime.decoderRuntimeApplyRmsNorm(self.provider_impl, .{
        .slot = ple_post_norm_slot,
        .input = projected,
        .hidden_size = request.hidden_size,
        .eps = request.norm_eps,
    }, &self.timing_stats)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&normed);
    try self.maybeDumpDecodeStageTensor("ple-post", layer_index, normed, request.hidden_size);

    return metal_runtime.decoderRuntimeApplyAdd(self.provider_impl, .{
        .lhs = hidden,
        .rhs = normed,
        .dim = request.hidden_size,
    }, &self.timing_stats);
}

pub fn applyDecodePleLayerCt(
    ctx: *anyopaque,
    self: *MetalCompute,
    request: *const ops.DecoderRuntimeDecodeRequest,
    layer: *const ops.DecoderRuntimeLayerSpec,
    layer_index: usize,
    hidden: CT,
    ple_vectors: CT,
) !?CT {
    const ple_gate_linear_slot = layer.ple_gate_linear_slot orelse return null;
    const ple_proj_linear_slot = layer.ple_proj_linear_slot orelse return null;
    const ple_post_norm_slot = layer.ple_post_norm_slot orelse return null;
    const ple_offset = layer_index * request.ple_hidden_size;
    const ple_input = blk: {
        const ple_buf = toBuf(ple_vectors);
        if (ple_buf.metal_tensor) |*ple_mt| {
            if (ple_mt.isDevice() and ple_mt.ndim() == 2 and
                @as(usize, @intCast(ple_mt.dim(0))) == request.items.len and
                @as(usize, @intCast(ple_mt.dim(1))) == request.ple_hidden_size * request.layer_count)
            {
                const byte_offset = std.math.mul(usize, ple_offset, @sizeOf(f32)) catch return error.UnsupportedShape;
                const byte_len = std.math.mul(usize, request.ple_hidden_size, @sizeOf(f32)) catch return error.UnsupportedShape;
                const shape = [_]i32{ @intCast(request.items.len), @intCast(request.ple_hidden_size) };
                break :blk try self.takeTensor(try ple_mt.retainedView(byte_offset, byte_len, &shape));
            }
        }
        break :blk try sliceLastDimOp(ctx, ple_vectors, ple_offset, ple_offset + request.ple_hidden_size);
    };
    defer freeOp(ctx, ple_input);
    try self.maybeDumpDecodeStageCt("ple-input", layer_index, ple_input, request.ple_hidden_size);
    const gate_proj = (try decoderRuntimeApplyLinearOp(ctx, &.{
        .slot = ple_gate_linear_slot,
        .input = hidden,
        .in_dim = request.hidden_size,
        .out_dim = request.ple_hidden_size,
    })) orelse return null;
    defer freeOp(ctx, gate_proj);
    try self.maybeDumpDecodeStageCt("ple-gate-proj", layer_index, gate_proj, request.ple_hidden_size);
    const gate = (try decoderRuntimeApplyActivationOp(ctx, &.{
        .input = gate_proj,
        .kind = request.activation,
        .dim = request.ple_hidden_size,
    })) orelse return null;
    defer freeOp(ctx, gate);
    try self.maybeDumpDecodeStageCt("ple-gate", layer_index, gate, request.ple_hidden_size);
    const gated = try multiplyOp(ctx, gate, ple_input);
    defer freeOp(ctx, gated);
    try self.maybeDumpDecodeStageCt("ple-gated", layer_index, gated, request.ple_hidden_size);
    const projected = (try decoderRuntimeApplyLinearOp(ctx, &.{
        .slot = ple_proj_linear_slot,
        .input = gated,
        .in_dim = request.ple_hidden_size,
        .out_dim = request.hidden_size,
    })) orelse return null;
    defer freeOp(ctx, projected);
    try self.maybeDumpDecodeStageCt("ple-proj", layer_index, projected, request.hidden_size);
    const normed = (try decoderRuntimeApplyRmsNormOp(ctx, &.{
        .slot = ple_post_norm_slot,
        .input = projected,
        .hidden_size = request.hidden_size,
        .eps = request.norm_eps,
    })) orelse return null;
    defer freeOp(ctx, normed);
    try self.maybeDumpDecodeStageCt("ple-post", layer_index, normed, request.hidden_size);
    return addOp(ctx, hidden, normed);
}

pub fn finishA4bMoeLayerFromAttentionOutputMt(
    self: *MetalCompute,
    request: *const ops.DecoderRuntimeDecodeRequest,
    layer: *const ops.DecoderRuntimeLayerSpec,
    layer_index: usize,
    kv_position: usize,
    attn_out: MetalTensor,
    residual: MetalTensor,
    ple: ?MetalTensor,
    output_scale_value: ?f32,
) !?MetalTensor {
    const moe = layer.moe orelse return null;
    if (layer_index >= self.a4b_prepared_moe_layers.len) return null;
    const prepared_ptr = if (self.a4b_prepared_moe_layers[layer_index]) |*prepared|
        prepared
    else
        return null;
    if (!prepared_ptr.complete() or
        prepared_ptr.hidden_size != request.hidden_size or
        prepared_ptr.shared_intermediate_size != layer.intermediate_size or
        prepared_ptr.expert_intermediate_size != moe.expert_intermediate_size or
        prepared_ptr.num_experts != moe.num_experts or
        prepared_ptr.top_k != moe.top_k) return null;
    if (ple != null) {
        metal_runtime.rooflineInvalidate(self.provider_impl.raw_decode_runtime);
    }

    self.beginA4bRooflineOp(
        request,
        .attention_output_linear,
        layer_index,
        kv_position,
        &.{ 1, @intCast(request.num_attention_heads * layer.head_dim), @intCast(request.hidden_size) },
        rooflineQ4LinearBytes(1, request.num_attention_heads * layer.head_dim, request.hidden_size),
    );
    var projected = (try metal_runtime.decoderRuntimeApplyLinear(self.provider_impl, .{
        .slot = layer.attention_linear_slot,
        .input = attn_out,
        .in_dim = request.num_attention_heads * layer.head_dim,
        .out_dim = request.hidden_size,
    })) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&projected);
    // Match the qualified graph path exactly: Gemma's post-attention norm
    // and residual are one fused reduction/epilogue.  Encoding these as
    // two kernels changes rounding before the sensitive MoE router and
    // costs an avoidable dispatch on every layer.
    self.beginA4bRooflineOp(
        request,
        .attention_post_norm_residual,
        layer_index,
        kv_position,
        &.{ 1, @intCast(request.hidden_size) },
        rooflineF32Bytes(request.hidden_size, 4),
    );
    var attn_residual = (try metal_runtime.decoderRuntimeApplyRmsNormAdd(self.provider_impl, .{
        .input = projected,
        .norm_slot = layer.attn_post_norm_slot,
        .residual = residual,
        .rows = 1,
        .hidden_size = request.hidden_size,
        .eps = request.norm_eps,
    }, &self.timing_stats)) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&attn_residual);
    try self.maybeDumpDecodeStageTensor("attn-residual", layer_index, attn_residual, request.hidden_size);

    var ffn_region = metal_runtime.pushComputeRegion(self.provider_impl.raw_decode_runtime, .ffn);
    defer self.retireTemporaryWorkspaceValue(&ffn_region);
    // The scoped concurrent encoder requires sole ownership of the current frame.
    // Pipelined decode can already have the previous frame in flight.
    const use_a4b_ffn_interleave = a4bExplicitCandidateEnabled(
        "ANTFLY_METAL_ENABLE_A4B_FFN_INTERLEAVE",
        "ANTFLY_METAL_DISABLE_A4B_FFN_INTERLEAVE",
    ) and metal_runtime.hasActiveFrame(self.provider_impl.raw_decode_runtime) and
        !metal_runtime.hasSubmittedFrame(self.provider_impl.raw_decode_runtime);
    var a4b_ffn_scope_active = false;
    defer if (a4b_ffn_scope_active) {
        metal_runtime.endA4bConcurrentFfnScope(self.provider_impl.raw_decode_runtime) catch {};
    };
    if (use_a4b_ffn_interleave) {
        try metal_runtime.beginA4bConcurrentFfnScope(self.provider_impl.raw_decode_runtime);
        a4b_ffn_scope_active = true;
        if (!self.a4b_ffn_interleave_reported) {
            std.debug.print(
                "metal_a4b_ffn_interleave: enabled=1 dispatch=concurrent class=A rollback=ANTFLY_METAL_DISABLE_A4B_FFN_INTERLEAVE\n",
                .{},
            );
            self.a4b_ffn_interleave_reported = true;
        }
    }
    self.beginA4bRooflineOp(
        request,
        .ffn_pre_norm_triple,
        layer_index,
        kv_position,
        &.{ 3, 1, @intCast(request.hidden_size) },
        rooflineF32Bytes(request.hidden_size, 7),
    );
    var pre_norms = (try metal_runtime.decoderRuntimeApplyRmsNormTripleWeightDevice(
        self.provider_impl,
        attn_residual,
        prepared_ptr.shared_pre_norm.?,
        prepared_ptr.routed_pre_norm.?,
        prepared_ptr.router_pre_norm.?,
        request.hidden_size,
        request.norm_eps,
    )) orelse return null;
    defer pre_norms.first.deinit();
    defer pre_norms.second.deinit();
    defer pre_norms.third.deinit();
    try self.maybeDumpDecodeStageTensor("a4b-shared-pre", layer_index, pre_norms.first, request.hidden_size);
    try self.maybeDumpDecodeStageTensor("a4b-routed-pre", layer_index, pre_norms.second, request.hidden_size);
    try self.maybeDumpDecodeStageTensor("a4b-router-pre", layer_index, pre_norms.third, request.hidden_size);

    self.beginA4bRooflineOp(
        request,
        .shared_ffn,
        layer_index,
        kv_position,
        &.{ 1, @intCast(request.hidden_size), @intCast(layer.intermediate_size) },
        rooflineAdd(&.{
            rooflineMul(&.{ layer.intermediate_size * 2, std.math.divCeil(usize, request.hidden_size, 32) catch return null, 18 }),
            rooflineMul(&.{ request.hidden_size, std.math.divCeil(usize, layer.intermediate_size, 32) catch return null, 18 }),
            rooflineF32Bytes(request.hidden_size, 2),
            rooflineF32Bytes(layer.intermediate_size, 2),
        }),
    );
    var shared_gated: ?MetalTensor = null;
    defer if (shared_gated) |*tensor| tensor.deinit();
    var shared: MetalTensor = undefined;
    var have_shared = false;
    defer if (have_shared) shared.deinit();
    if (use_a4b_ffn_interleave) {
        shared_gated = (try metal_runtime.tryDeviceQuantizedGatedFfnGateUp(
            self.provider_impl,
            .{
                .rows = 1,
                .hidden_size = request.hidden_size,
                .intermediate_size = layer.intermediate_size,
                .activation = request.activation,
                .gate_linear_slot = layer.gate_ffn_linear_slot,
                .up_linear_slot = layer.up_ffn_linear_slot,
            },
            pre_norms.first,
            &self.timing_stats,
        )) orelse return null;
    } else {
        shared = (try metal_runtime.tryDeviceQuantizedGatedFfn(
            self.provider_impl,
            .{
                .rows = 1,
                .hidden_size = request.hidden_size,
                .intermediate_size = layer.intermediate_size,
                .activation = request.activation,
                .gate_linear_slot = layer.gate_ffn_linear_slot,
                .up_linear_slot = layer.up_ffn_linear_slot,
                .down_linear_slot = layer.down_ffn_linear_slot,
            },
            pre_norms.first,
            &self.timing_stats,
        )) orelse return null;
        have_shared = true;
        try self.maybeDumpDecodeStageTensor("a4b-shared", layer_index, shared, request.hidden_size);
    }

    self.beginA4bRooflineOp(
        request,
        .router_linear,
        layer_index,
        kv_position,
        &.{ 1, @intCast(request.hidden_size), @intCast(moe.num_experts) },
        rooflineAdd(&.{
            rooflineF32Bytes(request.hidden_size * moe.num_experts, 1),
            rooflineF32Bytes(request.hidden_size, 1),
            rooflineF32Bytes(moe.num_experts, 1),
        }),
    );
    var router_logits = (try metal_runtime.decoderRuntimeApplyLinear(self.provider_impl, .{
        .slot = moe.router_linear_slot,
        .input = pre_norms.third,
        .in_dim = request.hidden_size,
        .out_dim = moe.num_experts,
    })) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&router_logits);
    try self.maybeDumpDecodeStageTensor("a4b-router-logits", layer_index, router_logits, moe.num_experts);
    self.beginA4bRooflineOp(
        request,
        .router_topk,
        layer_index,
        kv_position,
        &.{ 1, @intCast(moe.num_experts), @intCast(moe.top_k) },
        rooflineAdd(&.{ rooflineF32Bytes(moe.num_experts, 1), rooflineF32Bytes(moe.top_k, 2) }),
    );
    if (!metal_runtime.decoderRuntimeSelectMoeRoutesBufferedDevice(
        self.provider_impl,
        layer_index,
        router_logits,
        1,
        moe.num_experts,
        moe.top_k,
        moe.router_logit_scale,
    )) return null;

    if (use_a4b_ffn_interleave) {
        // Route selection is hand-encoded and owns its output buffers
        // outside the generic byte-range tracker. One scope barrier joins
        // that dependency, then shared-down and routed gate/up can issue
        // independently on the concurrent encoder.
        try metal_runtime.plannedComputeBarrier(self.provider_impl.raw_decode_runtime);
        shared = (try metal_runtime.tryDeviceQuantizedGatedFfnDown(
            self.provider_impl,
            .{
                .rows = 1,
                .hidden_size = request.hidden_size,
                .intermediate_size = layer.intermediate_size,
                .down_linear_slot = layer.down_ffn_linear_slot,
            },
            shared_gated.?,
            &self.timing_stats,
        )) orelse return null;
        have_shared = true;
        try self.maybeDumpDecodeStageTensor("a4b-shared", layer_index, shared, request.hidden_size);
    }

    var routed = (try metal_runtime.decoderRuntimeMoeForwardQ4_0MappedDevice(
        self.provider_impl,
        layer_index,
        prepared_ptr.gate,
        prepared_ptr.up,
        prepared_ptr.down,
        pre_norms.second,
        1,
        request.hidden_size,
        moe.expert_intermediate_size,
        moe.num_experts,
        moe.top_k,
        request.activation,
        false,
        .resident,
        true,
        prepared_ptr.expert_scale,
    )) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&routed);
    try self.maybeDumpDecodeStageTensor("a4b-routed", layer_index, routed, request.hidden_size);

    self.beginA4bRooflineOp(
        request,
        .parallel_ffn_post_residual,
        layer_index,
        kv_position,
        &.{ 1, @intCast(request.hidden_size) },
        rooflineF32Bytes(request.hidden_size, 7),
    );
    // Without PLE the layer output scale is the last op of the layer, so the
    // post-residual kernel applies it (same product, one dispatch and barrier
    // fewer). `ANTFLY_METAL_A4B_SEPARATE_OUTPUT_SCALE=1` keeps it separate.
    const fuse_output_scale = ple == null and output_scale_value != null and
        !getenvBool("ANTFLY_METAL_A4B_SEPARATE_OUTPUT_SCALE");
    // The separate op skips scales within 1e-6 of one; so does the fused one.
    const fused_output_scale: f32 = if (fuse_output_scale and @abs(output_scale_value.? - 1.0) > 0.000001) output_scale_value.? else 1.0;
    var current = (try metal_runtime.decoderRuntimeApplyParallelFfnPostResidualWeightDevice(
        self.provider_impl,
        shared,
        prepared_ptr.shared_post_norm.?,
        routed,
        prepared_ptr.routed_post_norm.?,
        prepared_ptr.combined_post_norm.?,
        attn_residual,
        request.hidden_size,
        request.norm_eps,
        fused_output_scale,
    )) orelse return null;
    errdefer self.retireTemporaryWorkspaceValue(&current);
    try self.maybeDumpDecodeStageTensor("a4b-ffn-result", layer_index, current, request.hidden_size);

    if (use_a4b_ffn_interleave) {
        try metal_runtime.endA4bConcurrentFfnScope(self.provider_impl.raw_decode_runtime);
        a4b_ffn_scope_active = false;
    }

    if (ple) |ple_input| {
        const ple_gate_slot = layer.ple_gate_linear_slot orelse return null;
        const ple_proj_slot = layer.ple_proj_linear_slot orelse return null;
        const ple_post_slot = layer.ple_post_norm_slot orelse return null;
        var ple_region = metal_runtime.pushComputeRegion(self.provider_impl.raw_decode_runtime, .ple);
        defer self.retireTemporaryWorkspaceValue(&ple_region);
        const ple_result = (try metal_runtime.decoderRuntimeApplyPleResidualDevice(self.provider_impl, .{
            .hidden = current,
            .ple = ple_input,
            .gate_linear_slot = ple_gate_slot,
            .proj_linear_slot = ple_proj_slot,
            .post_norm_slot = ple_post_slot,
            .hidden_size = request.hidden_size,
            .ple_hidden_size = request.ple_hidden_size,
            .eps = request.norm_eps,
            .activation = request.activation,
        })) orelse return null;
        current.deinit();
        current = ple_result;
    }
    if (output_scale_value) |scale| {
        if (!fuse_output_scale and @abs(scale - 1.0) > 0.000001) {
            self.beginA4bRooflineOp(
                request,
                .layer_output_scale,
                layer_index,
                kv_position,
                &.{ 1, @intCast(request.hidden_size) },
                rooflineF32Bytes(request.hidden_size, 2),
            );
            const scaled = (try metal_runtime.decoderRuntimeApplyScale(self.provider_impl, current, scale)) orelse return null;
            current.deinit();
            current = scaled;
        }
    }
    return current;
}

pub fn prefillSplitHeadsAvailable(cb: *const ops.ComputeBackend) bool {
    if (!cb.isDirect(.metal)) return false;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    return metal_runtime.antfly_metal_prefill_heads_pages_available(self.provider_impl.raw_decode_runtime);
}

pub fn trySplitHeadPrefillAttention(cb: *const ops.ComputeBackend, q: CT, k: CT, v: CT, qw: CT, kw: CT, attention: ops.AttentionContext, heads: usize, kv_heads: usize, width: usize, rotary_width: usize, theta: f32, freq_scale: f32, eps: f32) !?CT {
    if (!prefillSplitHeadsAvailable(cb) or attention.mode != .paged_prefill or attention.skip_kv_write or
        attention.attn_or_mask != null or attention.kv_batch != null or attention.attention_sink.hasMetadata() or
        attention.forward_kv_reuse != null or heads != 16 or
        !((width == 256 and kv_heads == 8) or (width == 512 and kv_heads == 2))) return null;
    const rows = attention.query_sequence_len;
    if ((rows != 896 and rows != 166) or rows > attention.total_sequence_len or
        attention.total_sequence_len > std.math.maxInt(u32) or rotary_width == 0 or rotary_width > width or rotary_width % 2 != 0) return null;
    const kv = attention.kv_cache orelse return null;
    const storage = attention.kv_storage orelse return null;
    const self: *MetalCompute = @ptrCast(@alignCast(cb.ptr));
    const runtime = self.provider_impl.raw_decode_runtime.?;
    if (kv.pool_id != storage.poolId() or (kv.kv_storage != null and kv.kv_storage != storage) or
        attention.read_only_kv_owner != null) return null;
    const store = @import("../../../backends/metal_kv_storage.zig").MetalKvStorage;
    const write: @import("../../../runtime/kv/storage_runtime.zig").KvSuffixWrite = .{
        .sequence_id = kv.sequence_id,
        .layer_index = attention.layer_index,
        .total_token_count = attention.kv_sequence_len,
        .suffix_token_count = rows,
        .position_offset = attention.kv_position_offset,
        .num_kv_heads = @intCast(kv_heads),
        .head_dim = @intCast(width),
        .sliding_window = attention.sliding_window,
        .max_inflight_tokens = kv.max_inflight_tokens,
        .allow_swa_ring = kv.allow_swa_ring,
    };
    const owner = store.prefillHeadOwner(storage, runtime, write) orelse return null;
    var inputs: [5]MetalTensor = undefined;
    var acquired: usize = 0;
    defer for (inputs[0..acquired]) |*input| self.retireTemporaryWorkspaceValue(input);
    for ([_]CT{ q, k, v, qw, kw }, [_]usize{ rows * heads * width, rows * kv_heads * width, rows * kv_heads * width, width, width }, &inputs) |ct, count, *input| {
        input.* = self.ownedDeviceMetalTensorFromCt(ct) catch |err| switch (err) {
            error.UnsupportedTensorType, error.UnsupportedShape => return null,
            else => return err,
        };
        acquired += 1;
        if (!input.isDevice() or input.dtype != .f32 or input.elemCount() != count or input.deviceByteLen() < count * 4 or
            input.device.?.ref.runtime != @as(*anyopaque, @ptrCast(runtime))) return null;
        try input.retainForActiveFrame();
    }
    var query = try MetalTensor.deviceAllocate(runtime, rows * heads * width * 4, .shared, &.{ @intCast(rows), @intCast(heads * width) });
    defer self.retireTemporaryWorkspaceValue(&query);
    try query.retainForActiveFrame();
    const view = metal_runtime.HeadBufferView.from;
    const transforms: metal_runtime.PrefillSplitHeads = .{
        .query = view(inputs[0]),
        .query_weight = view(inputs[3]),
        .key_weight = view(inputs[4]),
        .query_output = view(query),
        .rotary_width = @intCast(rotary_width),
        .position = @intCast(attention.total_sequence_len - rows),
        .theta = theta,
        .freq_scale = freq_scale,
        .eps = eps,
        .query_scale = @sqrt(@as(f32, @floatFromInt(width))),
    };
    const pages = try owner.tryWritePrefillHeads(storage, write, .{ .handle = inputs[1].deviceHandle().?, .byte_offset = inputs[1].deviceByteOffset(), .byte_len = inputs[1].deviceByteLen() }, .{ .handle = inputs[2].deviceHandle().?, .byte_offset = inputs[2].deviceByteOffset(), .byte_len = inputs[2].deviceByteLen() }, &transforms) orelse return null;
    defer pages.deinit();

    // Use the physical mapping that the writer resolved after copy-on-write,
    // including reserved tail pages that may be absent from the request.
    const output = (try metal_runtime.decoderRuntimeApplyPagedKvAttentionSlotOnActiveFrame(self.provider_impl, .{
        .q = query,
        .slot = pages.slot,
        .format = @as(u32, 3),
        .block_token_offsets = pages.offsets.values(),
        .page_size = pages.page_size,
        .kv_tokens = attention.kv_sequence_len,
        .num_heads = heads,
        .num_kv_heads = kv_heads,
        .head_dim = width,
        .key_row_bytes = pages.layout.key_row_bytes,
        .base_key_row_bytes = pages.layout.base_key_row_bytes,
        .query_position = attention.total_sequence_len - 1,
        .query_position_offset = attention.total_sequence_len - rows,
        .kv_position_offset = attention.kv_position_offset,
        .sliding_window = attention.sliding_window,
    })) orelse return error.PreparedPagedAttentionFailed;
    return try self.takeTensor(output);
}

/// Q, K and V straight from their projections, for the fused head kernel that
/// also stores K and V in the cache (`antfly_qkv_head_rms_rope_f16_pages_sg32`).
pub const A4bRawHeads = struct {
    q_slot: usize,
    k_slot: usize,
    rotary_width: usize,
    theta: f32,
    freq_scale: f32,
    v_eps: f32,
};

var fused_cache_decline_reported = std.atomic.Value(bool).init(false);

fn fusedCacheDecline(comptime reason: []const u8) ?MetalTensor {
    if (getenvBool("ANTFLY_METAL_TRACE_FUSED_CACHE_HEADS") and !fused_cache_decline_reported.swap(true, .monotonic))
        std.debug.print("metal_fused_cache_heads: declined reason={s}\n", .{reason});
    return null;
}

/// Runs the fused head kernel inside the KV store's suffix write. Null when
/// the store cannot take it; the caller then normalizes heads separately.
fn a4bFusedHeadsAttention(
    self: *MetalCompute,
    request: *const ops.DecoderRuntimeDecodeRequest,
    layer: *const ops.DecoderRuntimeLayerSpec,
    layer_index: usize,
    q: MetalTensor,
    k: MetalTensor,
    v: MetalTensor,
    attention: ops.AttentionContext,
    heads: A4bRawHeads,
) !?MetalTensor {
    const kv = attention.kv_cache orelse return fusedCacheDecline("no-kv-cache");
    const storage = attention.kv_storage orelse return fusedCacheDecline("no-kv-storage");
    const runtime = self.provider_impl.raw_decode_runtime orelse return fusedCacheDecline("no-runtime");
    if (attention.skip_kv_write or attention.read_only_kv_owner != null or kv.pool_id != storage.poolId() or
        (kv.kv_storage != null and kv.kv_storage != storage)) return fusedCacheDecline("kv-ownership");
    if (!metal_runtime.antfly_metal_qkv_heads_pages_available(runtime)) return fusedCacheDecline("pipeline-unavailable");
    const qw = metal_runtime.rmsNormSlotView(runtime, heads.q_slot) orelse return fusedCacheDecline("q-norm-slot");
    const kw = metal_runtime.rmsNormSlotView(runtime, heads.k_slot) orelse return fusedCacheDecline("k-norm-slot");
    const store = @import("../../../backends/metal_kv_storage.zig").MetalKvStorage;
    const write: @import("../../../runtime/kv/storage_runtime.zig").KvSuffixWrite = .{
        .sequence_id = kv.sequence_id,
        .layer_index = attention.layer_index,
        .total_token_count = attention.kv_sequence_len,
        .suffix_token_count = 1,
        .position_offset = attention.kv_position_offset,
        .num_kv_heads = @intCast(layer.kv_heads),
        .head_dim = @intCast(layer.head_dim),
        .sliding_window = attention.sliding_window,
        .max_inflight_tokens = kv.max_inflight_tokens,
        .allow_swa_ring = kv.allow_swa_ring,
    };
    if (!(try self.ensurePagedKvDevicePrefixFromBackendCache(attention, layer.kv_heads, layer.head_dim))) return fusedCacheDecline("device-prefix");
    const owner = store.prefillHeadOwner(storage, runtime, write) orelse return fusedCacheDecline("store-owner");
    for ([_]MetalTensor{ q, k, v }) |t| try t.retainForActiveFrame();
    var query = try MetalTensor.deviceAllocate(runtime, request.num_attention_heads * layer.head_dim * 4, .shared, &.{ 1, @intCast(request.num_attention_heads * layer.head_dim) });
    errdefer self.retireTemporaryWorkspaceValue(&query);
    try query.retainForActiveFrame();
    const view = metal_runtime.HeadBufferView.from;
    const transforms: metal_runtime.PrefillSplitHeads = .{
        .query = view(q),
        .query_weight = qw,
        .key_weight = kw,
        .query_output = view(query),
        .rotary_width = @intCast(heads.rotary_width),
        .position = @intCast(attention.total_sequence_len - 1),
        .theta = heads.theta,
        .freq_scale = heads.freq_scale,
        .eps = heads.v_eps,
        .query_scale = @sqrt(@as(f32, @floatFromInt(layer.head_dim))),
    };
    const ref = struct {
        fn of(t: MetalTensor) @import("../../../runtime/kv/storage_runtime.zig").DeviceKvRef {
            return .{ .handle = t.deviceHandle().?, .byte_offset = t.deviceByteOffset(), .byte_len = t.deviceByteLen() };
        }
    };
    const kv_position = attention.total_sequence_len - 1;
    // One fused dispatch: Q/K/V head norms with RoPE and the paged KV write.
    self.beginA4bRooflineOp(request, .q_head_norm_rope, layer_index, kv_position, &.{ 1, @intCast(request.num_attention_heads + 2 * layer.kv_heads), @intCast(layer.head_dim) }, rooflineF32Bytes((request.num_attention_heads + 2 * layer.kv_heads) * layer.head_dim, 2));
    const pages = (try owner.tryWritePrefillHeads(storage, write, ref.of(k), ref.of(v), &transforms)) orelse {
        self.retireTemporaryWorkspaceValue(&query);
        return fusedCacheDecline("store-write");
    };
    defer pages.deinit();
    defer self.retireTemporaryWorkspaceValue(&query);
    self.beginA4bRooflineOp(request, .paged_attention, layer_index, kv_position, &.{ 1, @intCast(request.num_attention_heads), @intCast(attention.kv_sequence_len), @intCast(layer.head_dim) }, rooflineMul(&.{ attention.kv_sequence_len, layer.kv_heads, layer.head_dim, 2, @sizeOf(f16) }));
    const output = (try metal_runtime.decoderRuntimeApplyPagedKvAttentionSlotOnActiveFrame(self.provider_impl, .{
        .q = query,
        .slot = pages.slot,
        .format = @as(u32, 3),
        .block_token_offsets = pages.offsets.values(),
        .page_size = pages.page_size,
        .kv_tokens = attention.kv_sequence_len,
        .num_heads = request.num_attention_heads,
        .num_kv_heads = layer.kv_heads,
        .head_dim = layer.head_dim,
        .key_row_bytes = pages.layout.key_row_bytes,
        .base_key_row_bytes = pages.layout.base_key_row_bytes,
        .query_position = attention.total_sequence_len - 1,
        .query_position_offset = attention.total_sequence_len - 1,
        .kv_position_offset = attention.kv_position_offset,
        .sliding_window = attention.sliding_window,
    })) orelse return error.PreparedPagedAttentionFailed;
    try commitPagedKvLayerDeviceWrite(attention);
    return output;
}

pub fn runActiveA4bMoeLayerDeviceMt(
    self: *MetalCompute,
    request: *const ops.DecoderRuntimeDecodeRequest,
    layer: *const ops.DecoderRuntimeLayerSpec,
    layer_index: usize,
    q: MetalTensor,
    k: ?MetalTensor,
    v: ?MetalTensor,
    residual: MetalTensor,
    attention: ops.AttentionContext,
    ple: ?MetalTensor,
    output_scale_value: ?f32,
    raw_heads: ?A4bRawHeads,
) !?ActiveLayerDeviceResult {
    if (request.contract != .gemma4_a4b_shared_kv or layer.moe == null) return null;
    if (attention.mode != .paged_decode or attention.query_sequence_len != 1 or
        attention.attn_or_mask != null or attention.kv_cache == null or attention.kv_storage == null) return null;
    if (!q.isDevice() or !residual.isDevice()) return null;
    const kv_position = attention.total_sequence_len - 1;
    if (raw_heads) |heads| {
        try residual.retainForActiveFrame();
        if (try a4bFusedHeadsAttention(self, request, layer, layer_index, q, k orelse return null, v orelse return null, attention, heads)) |fused_out| {
            var attn_out = fused_out;
            defer self.retireTemporaryWorkspaceValue(&attn_out);
            const output = (try self.finishA4bMoeLayerFromAttentionOutputMt(request, layer, layer_index, kv_position, attn_out, residual, ple, output_scale_value)) orelse return null;
            return .{ .tensor = output, .output_mt_used = false };
        }
        // The store declined: normalize the heads apart and take the seeded path.
        var separate = (try metal_runtime.decoderRuntimeApplyQkvHeads(self.provider_impl, .{
            .q = q,
            .k = k.?,
            .v = v.?,
            .k_dest = null,
            .v_dest = null,
            .q_slot = heads.q_slot,
            .k_slot = heads.k_slot,
            .heads = request.num_attention_heads,
            .kv_heads = layer.kv_heads,
            .width = layer.head_dim,
            .rotary_width = heads.rotary_width,
            .position = attention.total_sequence_len - 1,
            .theta = heads.theta,
            .freq_scale = heads.freq_scale,
            .q_scale = @sqrt(@as(f32, @floatFromInt(layer.head_dim))),
            .v_eps = heads.v_eps,
        })) orelse return null;
        defer {
            separate.q.deinit();
            separate.k.deinit();
            separate.v.deinit();
        }
        return runActiveA4bMoeLayerDeviceMt(self, request, layer, layer_index, separate.q, separate.k, separate.v, residual, attention, ple, output_scale_value, null);
    }
    if (!attention.skip_kv_write) {
        self.beginA4bRooflineOp(
            request,
            .kv_write,
            layer_index,
            kv_position,
            &.{ 1, 2, @intCast(layer.kv_heads * layer.head_dim) },
            rooflineF32Bytes(layer.kv_heads * layer.head_dim, 3),
        );
        if (!(try self.ensurePagedKvDevicePrefixFromBackendCache(attention, layer.kv_heads, layer.head_dim))) return null;
        const key = k orelse return null;
        const value = v orelse return null;
        if (!(try writePagedKvSuffixDeviceFromTensors(
            attention,
            key,
            value,
            @intCast(layer.kv_heads),
            @intCast(layer.head_dim),
        ))) return null;
    }

    const paged_layer = (try pagedKvLayerFromDeviceHookWithPendingSuffix(
        attention,
        layer.kv_heads,
        layer.head_dim,
        if (attention.skip_kv_write) 0 else attention.query_sequence_len,
    )) orelse return null;
    if (!pagedSlotAttentionSupported(paged_layer)) return null;
    const block_offsets_opt = try self.pagedKvBlockTokenOffsets(
        attention,
        @intCast(paged_layer.page_size_tokens),
        paged_layer.ring_page_count,
    );
    defer if (block_offsets_opt) |offsets| offsets.deinit(self.allocator);
    const block_offsets = (block_offsets_opt orelse return null).values();
    try q.retainForActiveFrame();
    try residual.retainForActiveFrame();
    self.beginA4bRooflineOp(
        request,
        .paged_attention,
        layer_index,
        kv_position,
        &.{ 1, @intCast(request.num_attention_heads), @intCast(attention.kv_sequence_len), @intCast(layer.head_dim) },
        rooflineAdd(&.{
            rooflineF32Bytes(request.num_attention_heads * layer.head_dim, 2),
            rooflineMul(&.{ attention.kv_sequence_len, layer.kv_heads, layer.head_dim, 2, @sizeOf(f16) }),
        }),
    );
    var attn_out = (try metal_runtime.decoderRuntimeApplyPagedKvAttentionSlotOnActiveFrame(self.provider_impl, .{
        .q = q,
        .slot = paged_layer.slot,
        .format = paged_layer.format,
        .block_token_offsets = block_offsets,
        .page_size = @as(usize, @intCast(paged_layer.page_size_tokens)),
        .kv_tokens = paged_layer.token_count,
        .key_positions = paged_layer.key_positions,
        .num_heads = request.num_attention_heads,
        .num_kv_heads = layer.kv_heads,
        .head_dim = layer.head_dim,
        .key_row_bytes = paged_layer.key_row_bytes,
        .base_key_row_bytes = paged_layer.base_key_row_bytes,
        .query_position = attention.total_sequence_len - 1,
        .query_position_offset = attention.total_sequence_len - attention.query_sequence_len,
        .kv_position_offset = attention.kv_position_offset,
        .sliding_window = attention.sliding_window,
    })) orelse return null;
    defer self.retireTemporaryWorkspaceValue(&attn_out);
    if (!attention.skip_kv_write) try commitPagedKvLayerDeviceWrite(attention);

    const output = (try self.finishA4bMoeLayerFromAttentionOutputMt(
        request,
        layer,
        layer_index,
        attention.total_sequence_len - 1,
        attn_out,
        residual,
        ple,
        output_scale_value,
    )) orelse return null;
    return .{ .tensor = output, .output_mt_used = false };
}

// Scoped PLE rollback: preserve matrix attention/FFN while using the
// singleton PLE tail. Consumes block just like finishGatedLayerTailMt.
fn ocrRowwisePle(ctx: *anyopaque, self: *MetalCompute, request: *const ops.RunGatedDecoderBlockRequest, layer_index: usize, block: MetalTensor, ple: MetalTensor) !MetalTensor {
    var owned_block = block;
    defer self.retireTemporaryWorkspaceValue(&owned_block);
    const rows: usize = @intCast(block.dim(0));
    const shape = [_]i32{ @intCast(rows), @intCast(request.hidden_size) };
    const output_ct = try self.ocrCarrier(ctx, .ple_output, &shape);
    defer freeOp(ctx, output_ct);
    for (0..rows) |row| {
        const h_shape = [_]i32{ 1, @intCast(request.hidden_size) };
        const p_shape = [_]i32{ 1, @intCast(request.ple_hidden_size) };
        var p = try ple.retainedView(row * request.ple_hidden_size * @sizeOf(f32), request.ple_hidden_size * @sizeOf(f32), &p_shape);
        defer self.retireTemporaryWorkspaceValue(&p);
        const h = try block.retainedView(row * request.hidden_size * @sizeOf(f32), request.hidden_size * @sizeOf(f32), &h_shape);
        // finishGatedLayerTailMt consumes h on success and error.
        var result = (try self.finishGatedLayerTailMt(request, layer_index, h, p)) orelse return error.NativeBatchedDecodeUnavailable;
        defer self.retireTemporaryWorkspaceValue(&result);
        const ct = try self.ctFromRetainedDeviceTensor(&result);
        defer freeOp(ctx, ct);
        if (!try copyRows2DOp(ctx, output_ct, row, ct, 0, 1, request.hidden_size)) return error.NativeBatchedDecodeUnavailable;
    }
    const output = try self.borrowedMetalTensorFromCt(output_ct);
    return output.retainedCopy();
}

/// Quantized matrix operations span the cohort; only attention and RoPE
/// retain per-page positions and KV identities. One frame owns all work.
pub fn runGemma4MultirowDecode(
    ctx: *anyopaque,
    self: *MetalCompute,
    request: *const ops.DecoderRuntimeDecodeRequest,
    inputs: *const DecodeBatchHostInputs,
) !bool {
    const rows = request.items.len;
    if (rows < 2 or rows > 4 or request.phase != .full or request.mode != .greedy_argmax or
        request.contract != .gemma4_gated_ple_shared_kv or request.output_hidden != null or
        request.input_token_ids != null or request.input_positions != null) return false;
    const runtime = self.provider_impl.raw_decode_runtime orelse return false;
    if (metal_runtime.hasActiveFrame(runtime)) return false;
    const differential = getenvBool("ANTFLY_GEMMA4_METAL_OCR_DIFFERENTIAL");
    if (getenvBool("ANTFLY_GEMMA4_METAL_OCR_CANONICAL_TAIL") and (differential or getenvBool("ANTFLY_GEMMA4_METAL_OCR_DIFFERENTIAL_STEP"))) return error.NativeBatchedDecodeUnavailable;
    const profile = getenvBool("ANTFLY_GEMMA4_OCR_PROFILE");
    const before = if (profile) metal_runtime.runtimeMemorySnapshot(runtime) else undefined;
    var cb = self.computeBackend();
    var active_frame = try self.beginPreparedDecoderRuntimeFrame(runtime);
    if (!active_frame) return false;
    errdefer self.cancelDecoderRuntimeFrame(runtime, &active_frame);
    var initial = (try prepareDecodeBatchInitialTensors(self, request, inputs)) orelse return error.NativeBatchedDecodeUnavailable;
    defer self.retireTemporaryWorkspaceValue(&initial);
    if (differential) {
        var canonical = try prepareCanonicalOcrInputs(ctx, self, request, inputs);
        errdefer self.retireTemporaryWorkspaceValue(&canonical);
        try self.submitAndWaitDecoderRuntimeFrame(runtime, &active_frame);
        try reportOcrParity(request, "embedding", 0, request.hidden_size, &initial.hidden, &canonical.hidden);
        try reportOcrParity(request, "ple-input", 0, request.ple_hidden_size * request.layer_count, &initial.ple_vectors.?, &canonical.ple_vectors.?);
        active_frame = try self.beginPreparedDecoderRuntimeFrame(runtime);
        if (!active_frame) return error.NativeBatchedDecodeUnavailable;
        initial.deinit();
        initial = canonical;
    }
    var hidden = try initial.hidden.retainedCopy();
    defer self.retireTemporaryWorkspaceValue(&hidden);
    const ple = if (initial.ple_vectors) |tensor| tensor else return error.NativeBatchedDecodeUnavailable;
    const ple_shape = [_]i32{ @intCast(rows), @intCast(request.ple_hidden_size) };
    const ple_layer_ct = try self.ocrCarrier(ctx, .ple_layer, &ple_shape);
    defer freeOp(ctx, ple_layer_ct);
    const ple_layer_mt = try self.borrowedMetalTensorFromCt(ple_layer_ct);
    for (request.layers, 0..) |layer, layer_index| {
        try cb.checkExecutionControl();
        const q_dim = request.num_attention_heads * layer.head_dim;
        const kv_dim = layer.kv_heads * layer.head_dim;
        // Attribute queued matrix work with the existing timestamp sampler.
        // Scopes preserve the single frame and track intra-encoder hazards.
        var projection_scope = self.beginActivePlannedComputeScopeIfPossible(.quant_linear, .attention_project);
        defer self.endActivePlannedComputeScope(projection_scope);
        var normed = (try metal_runtime.decoderRuntimeApplyRmsNorm(self.provider_impl, .{
            .slot = layer.attn_pre_norm_slot,
            .input = hidden,
            .hidden_size = request.hidden_size,
            .eps = request.norm_eps,
        }, &self.timing_stats)) orelse return error.NativeBatchedDecodeUnavailable;
        defer self.retireTemporaryWorkspaceValue(&normed);
        const canonical_qkv = getenvBool("ANTFLY_GEMMA4_METAL_OCR_CANONICAL_QKV");
        var paired: ?metal_runtime.RuntimeLinearTripleResult = null;
        if (canonical_qkv and !layer.shares_kv) {
            if (getenvBool("ANTFLY_GEMMA4_METAL_OCR_BATCH_QKV"))
                paired = try metal_runtime.tryApplyBatchInvariantRuntimeLinearQkv(self.provider_impl, layer.q_linear_slot, layer.k_linear_slot, layer.v_linear_slot, normed, rows, request.hidden_size, q_dim, kv_dim);
            if (paired == null) paired = try ocrRowwiseQkv(ctx, self, normed, &layer, request.hidden_size, q_dim, kv_dim);
        }
        defer if (paired) |*triple| {
            triple.first.deinit();
            triple.second.deinit();
            triple.third.deinit();
        };
        var q = if (paired) |triple| try triple.first.retainedCopy() else if (canonical_qkv) try ocrRowwisePrepared(ctx, self, normed, layer.q_linear_slot, request.hidden_size, q_dim, null) else (try metal_runtime.decoderRuntimeApplyLinear(self.provider_impl, .{
            .slot = layer.q_linear_slot,
            .input = normed,
            .in_dim = request.hidden_size,
            .out_dim = q_dim,
        })) orelse return error.NativeBatchedDecodeUnavailable;
        defer self.retireTemporaryWorkspaceValue(&q);
        var k: ?MetalTensor = null;
        defer if (k) |*tensor| tensor.deinit();
        var v: ?MetalTensor = null;
        defer if (v) |*tensor| tensor.deinit();
        if (!layer.shares_kv) {
            k = if (paired) |triple| try triple.second.retainedCopy() else (try metal_runtime.decoderRuntimeApplyLinear(self.provider_impl, .{
                .slot = layer.k_linear_slot,
                .input = normed,
                .in_dim = request.hidden_size,
                .out_dim = kv_dim,
            })) orelse return error.NativeBatchedDecodeUnavailable;
            v = if (paired) |triple| try triple.third.retainedCopy() else (try metal_runtime.decoderRuntimeApplyLinear(self.provider_impl, .{
                .slot = layer.v_linear_slot,
                .input = normed,
                .in_dim = request.hidden_size,
                .out_dim = kv_dim,
            })) orelse return error.NativeBatchedDecodeUnavailable;
        }
        var reference_norm: ?MetalTensor = null;
        defer if (reference_norm) |*tensor| tensor.deinit();
        var reference_q: ?MetalTensor = null;
        defer if (reference_q) |*tensor| tensor.deinit();
        var reference_k: ?MetalTensor = null;
        defer if (reference_k) |*tensor| tensor.deinit();
        var reference_v: ?MetalTensor = null;
        defer if (reference_v) |*tensor| tensor.deinit();
        if (differential) {
            reference_norm = try ocrRowwisePrepared(ctx, self, hidden, layer.attn_pre_norm_slot, request.hidden_size, request.hidden_size, request.norm_eps);
            if (!layer.shares_kv) {
                const triple = try ocrRowwiseQkv(ctx, self, normed, &layer, request.hidden_size, q_dim, kv_dim);
                reference_q = triple.first;
                reference_k = triple.second;
                reference_v = triple.third;
            } else reference_q = try ocrRowwisePrepared(ctx, self, normed, layer.q_linear_slot, request.hidden_size, q_dim, null);
        }
        self.endActivePlannedComputeScope(projection_scope);
        projection_scope = false;
        if (differential) {
            try self.submitAndWaitDecoderRuntimeFrame(runtime, &active_frame);
            try reportOcrParity(request, "attn-norm", layer_index, request.hidden_size, &normed, &reference_norm.?);
            try reportOcrParity(request, "q-proj", layer_index, q_dim, &q, &reference_q.?);
            if (!layer.shares_kv) {
                try reportOcrParity(request, "k-proj", layer_index, kv_dim, &k.?, &reference_k.?);
                try reportOcrParity(request, "v-proj", layer_index, kv_dim, &v.?, &reference_v.?);
            }
            active_frame = try self.beginPreparedDecoderRuntimeFrame(runtime);
            if (!active_frame) return error.NativeBatchedDecodeUnavailable;
        }
        const attn_shape = [_]i32{ @intCast(rows), @intCast(q_dim) };
        const attn_ct = (try allocUninitF32ShapeOp(ctx, &attn_shape)) orelse return error.NativeBatchedDecodeUnavailable;
        defer freeOp(ctx, attn_ct);
        for (request.items, 0..) |item, row| {
            const q_shape = [_]i32{ 1, @intCast(q_dim) };
            var q_view = try q.retainedView(row * q_dim * @sizeOf(f32), q_dim * @sizeOf(f32), &q_shape);
            defer self.retireTemporaryWorkspaceValue(&q_view);
            const q_scale: f32 = @sqrt(@as(f32, @floatFromInt(layer.head_dim)));
            var q_rope = (try self.applyDecodeHeadNormRopeDeviceMt(q_view, layer.q_head_norm_slot orelse return error.NativeBatchedDecodeUnavailable, request.num_attention_heads, layer.head_dim, layer.rope_active_dim, item.attention.total_sequence_len - 1, layer.rope_theta, request.rope_freq_scale, request.rope_consecutive_pairs, q_scale)) orelse return error.NativeBatchedDecodeUnavailable;
            defer self.retireTemporaryWorkspaceValue(&q_rope);
            var k_rope: ?MetalTensor = null;
            defer if (k_rope) |*tensor| tensor.deinit();
            var v_norm: ?MetalTensor = null;
            defer if (v_norm) |*tensor| tensor.deinit();
            if (!layer.shares_kv) {
                const kv_shape = [_]i32{ 1, @intCast(kv_dim) };
                var k_view = try k.?.retainedView(row * kv_dim * @sizeOf(f32), kv_dim * @sizeOf(f32), &kv_shape);
                defer self.retireTemporaryWorkspaceValue(&k_view);
                var v_view = try v.?.retainedView(row * kv_dim * @sizeOf(f32), kv_dim * @sizeOf(f32), &kv_shape);
                defer self.retireTemporaryWorkspaceValue(&v_view);
                k_rope = (try self.applyDecodeHeadNormRopeDeviceMt(k_view, layer.k_head_norm_slot orelse return error.NativeBatchedDecodeUnavailable, layer.kv_heads, layer.head_dim, layer.rope_active_dim, item.attention.total_sequence_len - 1, layer.rope_theta, request.rope_freq_scale, request.rope_consecutive_pairs, 1.0)) orelse return error.NativeBatchedDecodeUnavailable;
                v_norm = if (request.global_head_dim != 0)
                    (try self.applyDecodeValueNormDeviceMt(v_view, layer.kv_heads, layer.head_dim, kv_dim, request.norm_eps)) orelse return error.NativeBatchedDecodeUnavailable
                else
                    try v_view.retainedCopy();
            }
            var attention = item.attention;
            attention.layer_index = layer.kv_layer_index;
            attention.skip_kv_write = layer.shares_kv;
            attention.sliding_window = layer.sliding_window;
            const paged = (try pagedKvLayerFromDeviceHookWithPendingSuffix(attention, layer.kv_heads, layer.head_dim, if (layer.shares_kv) 0 else 1)) orelse return error.NativeBatchedDecodeUnavailable;
            if (paged.key_positions != null) return error.NativeBatchedDecodeUnavailable;
            if (!sameMetalRuntime(@ptrCast(runtime), paged.runtime)) return error.NativeBatchedDecodeUnavailable;
            var offsets = (try self.pagedKvBlockTokenOffsets(attention, paged.page_size_tokens, paged.ring_page_count)) orelse return error.NativeBatchedDecodeUnavailable;
            defer offsets.deinit(self.allocator);
            if (!layer.shares_kv) {
                if (!try metal_runtime.decoderRuntimeSeedPagedSuffixOnFrame(self.provider_impl, .{
                    .slot = paged.slot,
                    .format = paged.format,
                    .k = k_rope.?,
                    .v = v_norm.?,
                    .total_tokens = attention.kv_sequence_len,
                    .suffix_tokens = @as(usize, 1),
                    .num_kv_heads = layer.kv_heads,
                    .head_dim = layer.head_dim,
                    .key_row_bytes = paged.key_row_bytes,
                    .base_key_row_bytes = paged.base_key_row_bytes,
                    .v_row_stride = paged.v_row_stride,
                    .kv_position_offset = attention.kv_position_offset,
                    .block_token_offsets = offsets.values(),
                    .page_size = @as(usize, paged.page_size_tokens),
                })) return error.NativeBatchedDecodeUnavailable;
            }
            var result_mt = (try metal_runtime.decoderRuntimeApplyPagedKvAttentionSlotOnActiveFrame(self.provider_impl, .{
                .q = q_rope,
                .slot = paged.slot,
                .format = paged.format,
                .block_token_offsets = offsets.values(),
                .page_size = @as(usize, paged.page_size_tokens),
                .kv_tokens = paged.token_count,
                .key_positions = paged.key_positions,
                .num_heads = request.num_attention_heads,
                .num_kv_heads = layer.kv_heads,
                .head_dim = layer.head_dim,
                .key_row_bytes = paged.key_row_bytes,
                .base_key_row_bytes = paged.base_key_row_bytes,
                .query_position_offset = attention.total_sequence_len - 1,
                .kv_position_offset = attention.kv_position_offset,
                .sliding_window = attention.sliding_window,
            })) orelse return error.NativeBatchedDecodeUnavailable;
            defer self.retireTemporaryWorkspaceValue(&result_mt);
            try commitPagedKvLayerDeviceWrite(attention);
            const result = try self.ctFromRetainedDeviceTensor(&result_mt);
            defer freeOp(ctx, result);
            if (!try copyRows2DOp(ctx, attn_ct, row, result, 0, 1, q_dim)) return error.NativeBatchedDecodeUnavailable;
            const ple_offset = (row * request.layer_count + layer_index) * request.ple_hidden_size;
            const ple_row_shape = [_]i32{ 1, @intCast(request.ple_hidden_size) };
            var ple_view = try ple.retainedView(ple_offset * @sizeOf(f32), request.ple_hidden_size * @sizeOf(f32), &ple_row_shape);
            defer self.retireTemporaryWorkspaceValue(&ple_view);
            const ple_row_ct = try self.ctFromRetainedDeviceTensor(&ple_view);
            defer freeOp(ctx, ple_row_ct);
            if (!try copyRows2DOp(ctx, ple_layer_ct, row, ple_row_ct, 0, 1, request.ple_hidden_size)) return error.NativeBatchedDecodeUnavailable;
        }
        const residual_ct = try self.ctFromRetainedDeviceTensor(&hidden);
        defer freeOp(ctx, residual_ct);
        const block_request = ops.RunGatedDecoderBlockRequest{
            .q = null,
            .k = null,
            .v = null,
            .residual = residual_ct,
            .attention = request.items[0].attention,
            .num_heads = request.num_attention_heads,
            .num_kv_heads = layer.kv_heads,
            .head_dim = layer.head_dim,
            .attention_linear_slot = layer.attention_linear_slot,
            .attention_post_linear_rms_norm_slot = layer.attn_post_norm_slot,
            .hidden_size = request.hidden_size,
            .eps = request.norm_eps,
            .ffn_rms_norm_slot = layer.ffn_pre_norm_slot,
            .ffn_post_down_rms_norm_slot = layer.ffn_post_norm_slot,
            .gate_ffn_linear_slot = layer.gate_ffn_linear_slot,
            .up_ffn_linear_slot = layer.up_ffn_linear_slot,
            .down_ffn_linear_slot = layer.down_ffn_linear_slot,
            .intermediate_size = layer.intermediate_size,
            .activation = request.activation,
            .ple = null,
            .ple_gate_linear_slot = layer.ple_gate_linear_slot,
            .ple_proj_linear_slot = layer.ple_proj_linear_slot,
            .ple_post_norm_slot = layer.ple_post_norm_slot,
            .ple_hidden_size = request.ple_hidden_size,
            .output_scale_value = layer.output_scale_value,
        };
        const attn_mt = try self.borrowedMetalTensorFromCt(attn_ct);
        const block = blk: {
            const scope = self.beginActivePlannedComputeScopeIfPossible(.ffn, .ffn);
            defer self.endActivePlannedComputeScope(scope);
            if (getenvBool("ANTFLY_GEMMA4_METAL_OCR_CANONICAL_BLOCK"))
                break :blk try ocrRowwiseBlock(ctx, self, &block_request, layer_index, attn_mt, hidden);
            break :blk (try self.finishGatedDecoderBlockFromAttentionOutputMt(&block_request, layer_index, attn_mt, hidden, null)) orelse return error.NativeBatchedDecodeUnavailable;
        };
        // finishGatedLayerTailMt consumes the block on both success/error.
        var next_hidden = blk: {
            const scope = self.beginActivePlannedComputeScopeIfPossible(.ple, .ple);
            defer self.endActivePlannedComputeScope(scope);
            if (getenvBool("ANTFLY_GEMMA4_METAL_OCR_CANONICAL_PLE"))
                break :blk try ocrRowwisePle(ctx, self, &block_request, layer_index, block, ple_layer_mt);
            break :blk (try self.finishGatedLayerTailMt(&block_request, layer_index, block, ple_layer_mt)) orelse return error.NativeBatchedDecodeUnavailable;
        };
        if (differential) {
            errdefer self.retireTemporaryWorkspaceValue(&next_hidden);
            var canonical = try canonicalOcrLayer(ctx, self, request, &layer, layer_index, hidden, ple);
            errdefer self.retireTemporaryWorkspaceValue(&canonical);
            try self.submitAndWaitDecoderRuntimeFrame(runtime, &active_frame);
            try reportOcrParity(request, "layer", layer_index, request.hidden_size, &next_hidden, &canonical);
            active_frame = try self.beginPreparedDecoderRuntimeFrame(runtime);
            if (!active_frame) return error.NativeBatchedDecodeUnavailable;
            next_hidden.deinit();
            next_hidden = canonical;
        }
        hidden.deinit();
        hidden = next_hidden;
        self.timing_stats.active_decode_layers += rows;
    }
    const hidden_ct = try self.ctFromRetainedDeviceTensor(&hidden);
    defer freeOp(ctx, hidden_ct);
    if (getenvBool("ANTFLY_GEMMA4_METAL_OCR_CANONICAL_TAIL")) {
        // Use the actual fused canonical singleton tail, after completing
        // the backbone frame. Generic row norm/linear packing within the
        // planned tail is not a canonical reference and failed OCR parity.
        try self.submitAndWaitDecoderRuntimeFrame(runtime, &active_frame);
        const heads_started = if (profile) monotonicNowNs() else 0;
        const framed_heads = getenvBool("ANTFLY_GEMMA4_METAL_OCR_HEAD_FRAME") and
            try self.ocrCanonicalHeadFrame(hidden, request.final_norm_slot, request.final_lm_head_slot, request.hidden_size, request.vocab_size, request.norm_eps, request.suppress_token_ids, request.output_token_ids);
        if (!framed_heads) for (0..rows) |row| {
            const view = try sliceRows2DOp(ctx, hidden_ct, row, 1, request.hidden_size);
            defer freeOp(ctx, view);
            const token = (try decoderRuntimeApplyRmsNormLinearArgmaxOp(ctx, &.{
                .norm_slot = request.final_norm_slot,
                .linear_slot = request.final_lm_head_slot,
                .input = view,
                .hidden_size = request.hidden_size,
                .eps = request.norm_eps,
                .out_dim = request.vocab_size,
                .suppress_token_ids = request.suppress_token_ids,
            })) orelse return error.NativeBatchedDecodeUnavailable;
            if (token >= request.vocab_size) return error.InvalidModelOutput;
            request.output_token_ids[row] = @intCast(token);
        };
        if (profile) {
            const after = metal_runtime.runtimeMemorySnapshot(runtime);
            // The optional head frame contributes to frame counters.
            // Standalone scalar head buffers contribute only to wall time.
            self.logOcrStages(runtime);
            std.log.info("metal_ocr_cohort_overhead: rows={d} canonical_heads_wall_ns={d} head_frame={d} carrier_allocations={d} carrier_reuses={d}", .{ rows, monotonicNowNs() - heads_started, @intFromBool(framed_heads), self.ocr_carrier_allocations, self.ocr_carrier_reuses });
            std.log.info("metal_ocr_matrix_frame: rows={d} submits={d} wait_ns={d} gpu_ns={d} canonical_tail=1", .{ rows, after.frame_submit_count - before.frame_submit_count, after.frame_wait_nanos - before.frame_wait_nanos, after.frame_gpu_nanos - before.frame_gpu_nanos });
        }
        self.timing_stats.active_decode_frame_successes += 1;
        return true;
    }
    var tail_scope = self.beginActivePlannedComputeScopeIfPossible(.tail, .tail);
    defer self.endActivePlannedComputeScope(tail_scope);
    const final_hidden = (try decoderRuntimeApplyRmsNormOp(ctx, &.{ .slot = request.final_norm_slot, .input = hidden_ct, .hidden_size = request.hidden_size, .eps = request.norm_eps })) orelse return error.NativeBatchedDecodeUnavailable;
    defer freeOp(ctx, final_hidden);
    const logits = (try decoderRuntimeApplyLinearOp(ctx, &.{ .slot = request.final_lm_head_slot, .input = final_hidden, .in_dim = request.hidden_size, .out_dim = request.vocab_size })) orelse return error.NativeBatchedDecodeUnavailable;
    defer freeOp(ctx, logits);
    const choices = (try decoderRuntimeArgmaxRowsSuppressOp(ctx, logits, 0, rows, request.vocab_size, request.suppress_token_ids, self.allocator)) orelse return error.NativeBatchedDecodeUnavailable;
    defer self.allocator.free(choices);
    active_frame = false;
    for (choices, request.output_token_ids) |token, *output| output.* = @intCast(token);
    if (getenvBool("ANTFLY_GEMMA4_METAL_OCR_DIFFERENTIAL_STEP") or getenvBool("ANTFLY_GEMMA4_METAL_OCR_TRACE_CHOICES")) {
        const borrowed_logits = try self.borrowedMetalTensorFromCt(logits);
        var matrix_logits = try borrowed_logits.retainedCopy();
        defer self.retireTemporaryWorkspaceValue(&matrix_logits);
        const values = try matrix_logits.toHostSlice();
        for (request.items, 0..) |item, row| {
            const summary = try ocrLogitSummary(values[row * request.vocab_size ..][0..request.vocab_size], request.suppress_token_ids);
            std.debug.print("ocr-parity-step-matrix rows={d} row={d} seq={d} input={d} token={d} runner_up={d} margin={e} top_logit={e} runner_up_logit={e}\n", .{ rows, row, item.seq_len, item.token_id, choices[row], summary.runner_up, summary.margin, values[row * request.vocab_size + summary.token], values[row * request.vocab_size + summary.runner_up] });
        }
    }
    if (differential) {
        self.endActivePlannedComputeScope(tail_scope);
        tail_scope = false;
        active_frame = try self.beginPreparedDecoderRuntimeFrame(runtime);
        if (!active_frame) return error.NativeBatchedDecodeUnavailable;
        var canonical_norm = try ocrRowwisePrepared(ctx, self, hidden, request.final_norm_slot, request.hidden_size, request.hidden_size, request.norm_eps);
        defer self.retireTemporaryWorkspaceValue(&canonical_norm);
        var canonical_logits = try ocrRowwisePrepared(ctx, self, canonical_norm, request.final_lm_head_slot, request.hidden_size, request.vocab_size, null);
        defer self.retireTemporaryWorkspaceValue(&canonical_logits);
        try self.submitAndWaitDecoderRuntimeFrame(runtime, &active_frame);
        const borrowed_norm = try self.borrowedMetalTensorFromCt(final_hidden);
        var matrix_norm = try borrowed_norm.retainedCopy();
        defer self.retireTemporaryWorkspaceValue(&matrix_norm);
        const borrowed_logits = try self.borrowedMetalTensorFromCt(logits);
        var matrix_logits = try borrowed_logits.retainedCopy();
        defer self.retireTemporaryWorkspaceValue(&matrix_logits);
        try reportOcrParity(request, "final-norm", request.layer_count, request.hidden_size, &matrix_norm, &canonical_norm);
        try reportOcrParity(request, "logits", request.layer_count, request.vocab_size, &matrix_logits, &canonical_logits);
        const a = try matrix_logits.toHostSlice();
        const b = try canonical_logits.toHostSlice();
        for (request.items, 0..) |item, row| {
            const matrix = try ocrLogitSummary(a[row * request.vocab_size ..][0..request.vocab_size], request.suppress_token_ids);
            const canonical = try ocrLogitSummary(b[row * request.vocab_size ..][0..request.vocab_size], request.suppress_token_ids);
            std.debug.print("ocr-parity-choice row={d} seq={d} input={d} matrix={d} canonical={d} match={} matrix_margin={e} canonical_margin={e} matrix_runner_up={d} canonical_runner_up={d}\n", .{ row, item.seq_len, item.token_id, choices[row], canonical.token, choices[row] == canonical.token, matrix.margin, canonical.margin, matrix.runner_up, canonical.runner_up });
            request.output_token_ids[row] = @intCast(canonical.token);
        }
    }
    if (profile) {
        const after = metal_runtime.runtimeMemorySnapshot(runtime);
        std.log.info("metal_ocr_matrix_frame: rows={d} submits={d} wait_ns={d} gpu_ns={d}", .{
            rows,                                             after.frame_submit_count - before.frame_submit_count,
            after.frame_wait_nanos - before.frame_wait_nanos, after.frame_gpu_nanos - before.frame_gpu_nanos,
        });
    }
    self.timing_stats.active_decode_frame_successes += 1;
    return true;
}

/// A bounded cohort of independent KV sequences. Each row uses the same
/// prepared quantized kernels as singleton decode, with unique hidden/PLE
/// carriers. Layer-major execution shares one frame and reuses hot weights.
pub fn runCoordinatedGemma4Rows(
    ctx: *anyopaque,
    self: *MetalCompute,
    request: *const ops.DecoderRuntimeDecodeRequest,
    inputs: *const DecodeBatchHostInputs,
) !bool {
    const count = request.items.len;
    if (count < 2 or count > 4 or request.phase != .full or request.mode != .greedy_argmax or
        request.contract != .gemma4_gated_ple_shared_kv or request.output_hidden != null or
        request.input_token_ids != null or request.input_positions != null) return false;
    const runtime = self.provider_impl.raw_decode_runtime orelse return false;
    if (metal_runtime.hasActiveFrame(runtime)) return false;
    var cb = self.computeBackend();
    const shape = [_]i32{ @intCast(count), @intCast(request.hidden_size) };
    const front = try self.ocrCarrier(ctx, .hidden_front, &shape);
    defer freeOp(ctx, front);
    const back = try self.ocrCarrier(ctx, .hidden_back, &shape);
    defer freeOp(ctx, back);
    const ple_width = request.ple_hidden_size * request.layer_count;
    const ple_shape = [_]i32{ @intCast(count), @intCast(ple_width) };
    const ple = try self.ocrCarrier(ctx, .ple_vectors, &ple_shape);
    defer freeOp(ctx, ple);

    // Keep the singleton embedding/PLE arithmetic and copy each result
    // before the next row may reuse runtime scratch. No KV writes occur.
    for (0..count) |row| {
        try cb.checkExecutionControl();
        var singleton = request.*;
        singleton.items = request.items[row..][0..1];
        singleton.output_token_ids = request.output_token_ids[row..][0..1];
        const row_inputs = DecodeBatchHostInputs{ .token_ids = inputs.token_ids[row..][0..1], .positions = inputs.positions[row..][0..1] };
        var initial = (try prepareDecodeBatchInitialTensors(self, &singleton, &row_inputs)) orelse return false;
        defer self.retireTemporaryWorkspaceValue(&initial);
        const hidden_ct = try self.ctFromRetainedDeviceTensor(&initial.hidden);
        defer freeOp(ctx, hidden_ct);
        if (!try copyRows2DOp(ctx, front, row, hidden_ct, 0, 1, request.hidden_size)) return false;
        const ple_mt = if (initial.ple_vectors) |*tensor| tensor else return false;
        const ple_ct = try self.ctFromRetainedDeviceTensor(ple_mt);
        defer freeOp(ctx, ple_ct);
        if (!try copyRows2DOp(ctx, ple, row, ple_ct, 0, 1, ple_width)) return false;
    }
    var active_frame = try self.beginPreparedDecoderRuntimeFrame(runtime);
    if (!active_frame) return false;
    errdefer self.cancelDecoderRuntimeFrame(runtime, &active_frame);
    // Retain automatic barriers across pages: prepared singleton plans
    // do not describe the scratch dependencies between independent rows.
    var active_hidden = front;
    var next_hidden = back;
    for (request.layers, 0..) |layer, layer_index| {
        for (request.items, 0..) |item, row| {
            try cb.checkExecutionControl();
            var singleton = request.*;
            singleton.items = request.items[row..][0..1];
            singleton.output_token_ids = request.output_token_ids[row..][0..1];
            const hidden_view = try sliceRows2DOp(ctx, active_hidden, row, 1, request.hidden_size);
            defer freeOp(ctx, hidden_view);
            const output_carrier = try self.borrowedMetalTensorFromCt(next_hidden);
            const output_shape = [_]i32{ 1, @intCast(request.hidden_size) };
            var output_mt = try output_carrier.retainedView(row * request.hidden_size * @sizeOf(f32), request.hidden_size * @sizeOf(f32), &output_shape);
            defer self.retireTemporaryWorkspaceValue(&output_mt);
            const ple_row = try sliceRows2DOp(ctx, ple, row, 1, ple_width);
            defer freeOp(ctx, ple_row);
            const hidden_mt = try self.borrowedMetalTensorFromCt(hidden_view);
            const ple_row_mt = try self.borrowedMetalTensorFromCt(ple_row);
            var ple_layer = (try sliceDecodePleLayerView(&ple_row_mt, 1, layer_index, request.ple_hidden_size, request.layer_count)) orelse return error.NativeBatchedDecodeUnavailable;
            defer self.retireTemporaryWorkspaceValue(&ple_layer);
            var attention = item.attention;
            attention.layer_index = layer.kv_layer_index;
            attention.skip_kv_write = layer.shares_kv;
            attention.sliding_window = layer.sliding_window;
            const result = (try self.runActiveGatedLayerFromAttentionInputDeviceMt(&singleton, &layer, layer_index, hidden_mt, layer.attn_pre_norm_slot, hidden_mt, hidden_view, attention, ple_layer, layer.output_scale_value, output_mt)) orelse return error.NativeBatchedDecodeUnavailable;
            var output = result.tensor;
            defer self.retireTemporaryWorkspaceValue(&output);
            if (!result.output_mt_used) {
                const output_ct = try self.ctFromRetainedDeviceTensor(&output);
                defer freeOp(ctx, output_ct);
                if (!try copyRows2DOp(ctx, next_hidden, row, output_ct, 0, 1, request.hidden_size)) return error.NativeBatchedDecodeUnavailable;
            }
            self.timing_stats.active_decode_layers += 1;
        }
        std.mem.swap(CT, &active_hidden, &next_hidden);
    }
    try self.submitAndWaitDecoderRuntimeFrame(runtime, &active_frame);
    // Preserve singleton tail arithmetic too. Only scalar token IDs return
    // to the host; no hidden states or vocabulary logits are exported.
    for (0..count) |row| {
        const hidden_view = try sliceRows2DOp(ctx, active_hidden, row, 1, request.hidden_size);
        defer freeOp(ctx, hidden_view);
        const token = (try decoderRuntimeApplyRmsNormLinearArgmaxOp(ctx, &.{
            .norm_slot = request.final_norm_slot,
            .linear_slot = request.final_lm_head_slot,
            .input = hidden_view,
            .hidden_size = request.hidden_size,
            .eps = request.norm_eps,
            .out_dim = request.vocab_size,
            .suppress_token_ids = request.suppress_token_ids,
        })) orelse return error.NativeBatchedDecodeUnavailable;
        if (token >= request.vocab_size) return error.InvalidModelOutput;
        request.output_token_ids[row] = @intCast(token);
    }
    self.timing_stats.active_decode_frame_successes += 1;
    return true;
}

pub fn gemma4MtpMaskedSelectFromHiddenOp(ctx: *anyopaque, request: *const ops.Gemma4MtpMaskedSelectFromHiddenRequest) anyerror!?u32 {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (!getenvBool("ANTFLY_METAL_ENABLE_GEMMA4_MTP_CLUSTER_HEAD") or
        request.use_inverse_ordering or request.hidden_size == 0 or request.vocab_size == 0 or
        request.num_centroids == 0 or request.top_k == 0 or request.top_k > request.num_centroids or
        request.vocab_size % request.num_centroids != 0) return null;
    if (!self.provider_impl.hasDecoderRuntime()) return null;
    var lm_bias_view: Buf = undefined;
    var lm_bias_shape: [1]i64 = undefined;
    const lm_bias = try self.borrowedZeroBiasBuf(&lm_bias_view, &lm_bias_shape, request.vocab_size);
    var centroid_bias_view: Buf = undefined;
    var centroid_bias_shape: [1]i64 = undefined;
    const centroid_bias = try self.borrowedZeroBiasBuf(&centroid_bias_view, &centroid_bias_shape, request.num_centroids);
    const lm_slot = (try self.ensureMtpHeadLinearSlot(request.lm_head_weight, lm_bias, request.hidden_size, request.vocab_size)) orelse return null;
    const centroid_slot = (try self.ensureMtpHeadLinearSlot(request.centroid_weight, centroid_bias, request.hidden_size, request.num_centroids)) orelse return null;
    var input = try self.ownedDeviceMetalTensorFromCt(request.assistant_hidden);
    defer self.retireTemporaryWorkspaceValue(&input);
    var ordering = try self.mtpOrderingDeviceTensor(request.token_ordering, request.vocab_size);
    defer self.retireTemporaryWorkspaceValue(&ordering);
    if (input.dtype != .f32 or ordering.dtype != .f32 or !input.isDevice() or !ordering.isDevice()) return null;
    if (metal_runtime.hasSubmittedFrame(self.provider_impl.raw_decode_runtime) or
        (metal_runtime.hasActiveFrame(self.provider_impl.raw_decode_runtime) and !getenvBool("ANTFLY_METAL_ENABLE_GEMMA4_MTP_HEAD_FRAME")))
    {
        if (metal_runtime.antfly_metal_decode_runtime_flush_active_frame(self.provider_impl.raw_decode_runtime) != 0) return error.MetalFrameSyncFailed;
    }
    var token: u32 = 0;
    const rc = metal_runtime.antfly_metal_decode_runtime_mtp_cluster_head(
        self.provider_impl.raw_decode_runtime,
        lm_slot,
        centroid_slot,
        input.deviceHandle(),
        input.deviceByteOffset(),
        ordering.deviceHandle(),
        ordering.deviceByteOffset(),
        request.hidden_size,
        request.vocab_size,
        request.num_centroids,
        request.top_k,
        &token,
    );
    if (rc != 0) return null;
    return token;
}
