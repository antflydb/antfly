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

// GPT/decoder-only architecture using abstract ComputeBackend ops.
//
// Supports GPT-2, LLaMA, Mistral, Phi, Qwen2, Gemma, Falcon, OPT, BLOOM
// and other causal language models via the unified gpt.Config.
//
// Key differences from BERT:
// - Causal (unidirectional) self-attention only, no cross-attention
// - Pre-norm (LLaMA, Mistral) or post-norm (GPT-2) architectures
// - RoPE (LLaMA, Mistral), absolute (GPT-2), or ALiBi (BLOOM) position encoding
// - GQA (Mistral, LLaMA-2+) where num_kv_heads < num_heads
// - Gated FFN with SiLU (LLaMA, Mistral) vs plain FFN with GELU (GPT-2)

const std = @import("std");
const PrefillOutputIntent = @import("../graph/backend_contracts.zig").PrefillOutputIntent;
const is_freestanding = @import("builtin").os.tag == .freestanding;
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const qwen35_execution = @import("qwen35_execution.zig");
const resident_experts = @import("../util/resident_experts.zig");
const ops = @import("../ops/ops.zig");
const backend_contracts = @import("../graph/backend_contracts.zig");
const resident_ops = @import("../graph/resident_ops.zig");
const CT = ops.CT;
const ComputeBackend = ops.ComputeBackend;
const gpt_config = @import("../models/gpt.zig");
const runtime = @import("../runtime/root.zig");
const activations = @import("../backends/activations.zig");
const native_compute_mod = @import("../ops/native_compute.zig");
const metal_compute_mod = @import("../ops/metal_compute.zig");
const deepseek_v4 = @import("deepseek_v4.zig");
const deepseek_v4_host = @import("deepseek_v4_host.zig");
const gemma4_runtime = @import("gemma4_runtime.zig");
const decoder_gated_runtime = @import("../backends/decoder_gated_runtime.zig");
const qwen3vl_reranker = @import("qwen3vl_reranker.zig");
const tensor_mod = @import("../backends/tensor.zig");
const weight_source_mod = @import("../models/weight_source.zig");

const default_moe_decode_eval_stride: usize = 12;

fn debugPrint(comptime fmt: []const u8, args: anytype) void {
    if (comptime is_freestanding) return;
    std.debug.print(fmt, args);
}

pub const RecurrentLayerState = struct {
    device: metal_compute_mod.MetalRecurrentState = .{},
    cuda_device: if (build_options.enable_cuda) @import("../ops/cuda/gated_delta.zig").State else struct {
        pub fn deinit(_: *@This()) void {}
        pub fn reset(_: *@This()) void {}
    } = .{},
    device_only: bool = false,
    conv: []f32 = &.{},
    recurrent: []f32 = &.{},
    initialized: bool = false,

    pub fn validateCleanup(self: *const RecurrentLayerState, current: @import("../execution/cleanup_context.zig").Context) !void {
        if (comptime build_options.enable_cuda) try self.cuda_device.validateCleanup(current);
    }
    pub fn deinitWithCleanup(self: *RecurrentLayerState, allocator: std.mem.Allocator, current: @import("../execution/cleanup_context.zig").Context) !void {
        try self.validateCleanup(current);
        self.device.deinit();
        if (comptime build_options.enable_cuda) try self.cuda_device.deinitWithCleanup(current);
        if (self.conv.len > 0) allocator.free(self.conv);
        if (self.recurrent.len > 0) allocator.free(self.recurrent);
        self.* = .{};
    }

    pub fn deinit(self: *RecurrentLayerState, allocator: std.mem.Allocator) void {
        self.device.deinit();
        self.cuda_device.deinit();
        if (self.conv.len > 0) allocator.free(self.conv);
        if (self.recurrent.len > 0) allocator.free(self.recurrent);
        self.* = .{};
    }

    fn reset(self: *RecurrentLayerState) void {
        self.device.reset();
        self.cuda_device.reset();
        if (self.conv.len > 0) @memset(self.conv, 0);
        if (self.recurrent.len > 0) @memset(self.recurrent, 0);
        self.initialized = false;
    }
};

pub const RecurrentStateCache = struct {
    allocator: std.mem.Allocator,
    layers: []RecurrentLayerState,
    /// Present only for the actual cold-owned Native request cache. No quota
    /// or creation boundary is stored in ordinary raw cache instances.
    host_cleanup: ?HostCleanup = null,
    pub const HostCleanup = struct {
        ptr: *anyopaque,
        access: *const fn (*anyopaque, Access) anyerror!void,
        pub const Access = union(enum) {
            cleanup: @import("../execution/cleanup_context.zig").Context,
            observe_preexisting_payload,
        };
    };

    pub fn init(allocator: std.mem.Allocator, config: Config) !RecurrentStateCache {
        const layer_count: usize = @intCast(config.num_hidden_layers);
        const layers = try allocator.alloc(RecurrentLayerState, layer_count);
        for (layers) |*state| state.* = .{};
        errdefer {
            for (layers) |*state| state.deinit(allocator);
            allocator.free(layers);
        }

        const geometry = try @import("../models/qwen35_state_layout.zig").Layout.init(config, @sizeOf(RecurrentLayerState), @alignOf(RecurrentLayerState));

        for (layers, 0..) |*state, layer| {
            if (!config.layerUsesQwen35LinearAttention(layer)) continue;
            state.device_only = config.recurrent_device_only_state;
            if (state.device_only) continue;
            state.conv = try allocator.alloc(f32, geometry.conv_elements);
            @memset(state.conv, 0);
            state.recurrent = try allocator.alloc(f32, geometry.recurrent_elements);
            @memset(state.recurrent, 0);
        }

        return .{ .allocator = allocator, .layers = layers };
    }

    /// Called at the numerical decoder entry, never in an inner kernel. The
    /// current worker copies owned facts; it retains no cache/parent pointer.
    pub fn registerOwnershipObservation(self: *const RecurrentStateCache) void {
        const registry = @import("../execution/allocation_registry.zig");
        if (!registry.enabled()) return;
        if (self.host_cleanup) |host| {
            host.access(host.ptr, .observe_preexisting_payload) catch {
                registry.missing(.compute);
            };
        } else if (@import("../execution/allocation_observer.zig").State.forAllocator(self.allocator)) |owner| {
            registry.bind(.compute, owner);
        } else registry.missing(.compute);
    }

    pub fn validateCleanup(self: *const RecurrentStateCache, current: @import("../execution/cleanup_context.zig").Context) !void {
        if (self.host_cleanup) |host| try host.access(host.ptr, .{ .cleanup = current });
        for (self.layers) |*state| try state.validateCleanup(current);
    }
    pub fn deinitWithCleanup(self: *RecurrentStateCache, current: @import("../execution/cleanup_context.zig").Context) !void {
        try self.validateCleanup(current);
        for (self.layers) |*state| try state.deinitWithCleanup(self.allocator, current);
        self.allocator.free(self.layers);
        self.* = undefined;
    }

    pub fn deinit(self: *RecurrentStateCache) void {
        if (self.host_cleanup) |host| host.access(host.ptr, .{ .cleanup = .{ .outside_execution = true } }) catch platform.inference_process_supervisor.restartWorker();
        for (self.layers) |*state| state.deinit(self.allocator);
        self.allocator.free(self.layers);
        self.* = undefined;
    }

    pub fn reset(self: *RecurrentStateCache) void {
        for (self.layers) |*state| state.reset();
    }

    fn layerState(self: *RecurrentStateCache, layer: usize) ?*RecurrentLayerState {
        if (layer >= self.layers.len) return null;
        if (!self.layers[layer].device_only and
            (self.layers[layer].conv.len == 0 or self.layers[layer].recurrent.len == 0)) return null;
        return &self.layers[layer];
    }
};

fn monotonicNowNs() u64 {
    if (comptime @import("builtin").os.tag == .freestanding) return 0;
    // These stamps bracket stages of every layer. Darwin answers MONOTONIC
    // through gettimeofday; UPTIME_RAW reads the tick counter alone.
    const clock: std.posix.clockid_t = if (comptime @import("builtin").os.tag.isDarwin()) .UPTIME_RAW else .MONOTONIC;
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(clock, &ts))) {
        .SUCCESS => return @intCast(@as(i128, ts.sec) * std.time.ns_per_s + ts.nsec),
        else => return 0,
    }
}

fn metalPrefillTimestamp(phase: []const u8, rows: usize) void {
    debugPrint("metal_prefill_cpu: phase={s} rows={d} monotonic_ns={d}\n", .{ phase, rows, monotonicNowNs() });
}

fn cudaPrefillProfileEnabled() bool {
    return !is_freestanding and platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_PREFILL_PROFILE");
}

fn cudaPrefillStopLayer() ?usize {
    if (is_freestanding) return null;
    return platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_PREFILL_STOP_LAYER");
}

fn cudaPrefillProfileIntervalLayers() usize {
    if (is_freestanding) return 1;
    return @max(@as(usize, 1), platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_PREFILL_PROFILE_INTERVAL_LAYERS") orelse 1);
}

fn gemmaCudaPrefetchLookaheadLayers() usize {
    if (is_freestanding) return 4;
    return @max(@as(usize, 1), platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_PREFETCH_LOOKAHEAD_LAYERS") orelse 4);
}

pub const Config = gpt_config.Config;
pub const ModelFamily = gpt_config.ModelFamily;
pub const NormType = gpt_config.NormType;
pub const PositionEncoding = gpt_config.PositionEncoding;
pub const ActivationType = gpt_config.ActivationType;
pub const DeepSeekV4CompressedCache = deepseek_v4.CompressedCache;

const LogitsTensorResult = struct {
    logits: CT,
    total_rows: usize,
};

const HiddenTensorResult = struct {
    hidden: CT,
    total_rows: usize,
};

const FinalAndPreNormHiddenTensorResult = struct {
    final_hidden: CT,
    pre_norm_hidden: CT,
    total_rows: usize,
};

pub const ActivationTraceSink = struct {
    ptr: *anyopaque,
    captureFn: *const fn (*anyopaque, *const ComputeBackend, std.mem.Allocator, []const u8, ?usize, CT, usize) anyerror!void,

    pub fn capture(
        self: *ActivationTraceSink,
        cb: *const ComputeBackend,
        allocator: std.mem.Allocator,
        label: []const u8,
        layer: ?usize,
        tensor: CT,
        row_dim: usize,
    ) !void {
        try self.captureFn(self.ptr, cb, allocator, label, layer, tensor, row_dim);
    }
};

fn maybeCaptureActivationTrace(
    trace_sink: ?*ActivationTraceSink,
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    label: []const u8,
    layer: ?usize,
    tensor: CT,
    row_dim: usize,
) !void {
    if (trace_sink) |sink| try sink.capture(cb, allocator, label, layer, tensor, row_dim);
}

const ReservedHiddenCarrier = struct {
    front: CT,
    back: CT,
    active_front: bool = true,

    fn init(
        cb: *const ComputeBackend,
        hidden_input: CT,
        rows: usize,
        hidden_size: usize,
    ) !?ReservedHiddenCarrier {
        if (comptime !build_options.enable_metal) return null;
        if (disableReservedHiddenCarrierDebug() or forceLayerCloneDebug()) return null;
        const pair = (try metal_compute_mod.MetalCompute.reserveHiddenStatePair(cb, rows, hidden_size)) orelse return null;
        var carrier = ReservedHiddenCarrier{ .front = pair.front, .back = pair.back };
        errdefer carrier.deinit(cb);
        if (!try metal_compute_mod.MetalCompute.copyTensorInto(cb, hidden_input, carrier.front)) {
            carrier.deinit(cb);
            return null;
        }
        return carrier;
    }

    fn active(self: *const ReservedHiddenCarrier) CT {
        return if (self.active_front) self.front else self.back;
    }

    fn inactive(self: *const ReservedHiddenCarrier) CT {
        return if (self.active_front) self.back else self.front;
    }

    fn ownsSlot(self: *const ReservedHiddenCarrier, tensor: CT) bool {
        return tensor == self.front or tensor == self.back;
    }

    fn replaceActive(self: *ReservedHiddenCarrier, cb: *const ComputeBackend, next_hidden: CT) !void {
        if (!(try metal_compute_mod.MetalCompute.copyTensorInto(cb, next_hidden, self.inactive()))) {
            return error.UnsupportedTensorType;
        }
        if (!self.ownsSlot(next_hidden)) cb.free(next_hidden);
        self.active_front = !self.active_front;
    }

    fn takeActive(owner: *?ReservedHiddenCarrier, cb: *const ComputeBackend) CT {
        const current = owner.*.?;
        cb.free(current.inactive());
        owner.* = null;
        return current.active();
    }

    fn deinit(self: *ReservedHiddenCarrier, cb: *const ComputeBackend) void {
        cb.free(self.front);
        cb.free(self.back);
        self.* = undefined;
    }
};

test "ReservedHiddenCarrier does not free carrier slots during replacement" {
    try built_architectures.skipUnless(.gpt);
    const front: CT = @ptrFromInt(0x1000);
    const back: CT = @ptrFromInt(0x2000);
    const external: CT = @ptrFromInt(0x3000);
    const carrier = ReservedHiddenCarrier{ .front = front, .back = back };

    try std.testing.expect(carrier.ownsSlot(front));
    try std.testing.expect(carrier.ownsSlot(back));
    try std.testing.expect(!carrier.ownsSlot(external));
}

const decoder_override_layer_capacity: usize = 256;

fn decoderOverrideLayerSlot(slots: *const [decoder_override_layer_capacity]?usize, layer: usize) ?usize {
    if (layer >= decoder_override_layer_capacity) return null;
    return slots[layer];
}

/// Request-scoped low-rank adapters on the Qwen3 self-attention q/v
/// projections (PEFT-style LoRA applied at run time; resident weights are
/// never modified). For every layer `l` and projection `p` in {q, v}:
/// `y = W_p x + scale * B_p (A_p x)` with `A_p [rank, hidden]` and
/// `B_p [out_p, rank]`, added to the raw projection output before the Q/K head
/// norms and RoPE, exactly where a merged weight `W_p + scale * B_p A_p` would
/// act. The caller owns the device tensors and frees them after the run.
pub const EncoderLora = struct {
    rank: usize,
    scale: f32,
    /// One entry per decoder layer, `config.num_hidden_layers` long.
    layers: []const Layer,

    pub const Layer = struct { q_a: CT, q_b: CT, v_a: CT, v_b: CT };
    pub const Projection = enum { q, v };

    /// Elements of one layer in the packed host layout
    /// `[q_A (rank x hidden), q_B (q_out x rank), v_A (rank x hidden), v_B (v_out x rank)]`
    /// (row-major, PyTorch `[out, in]` orientation).
    pub fn packedLayerElements(hidden: usize, q_out: usize, v_out: usize, rank: usize) !usize {
        const down = try std.math.mul(usize, rank, hidden);
        return std.math.add(usize, try std.math.mul(usize, down, 2), try std.math.mul(usize, try std.math.add(usize, q_out, v_out), rank));
    }

    /// Dense Qwen3 projection widths `(hidden, q_out, v_out)` of `config`.
    pub fn projectionWidths(config: Config) [3]usize {
        const head_dim: usize = config.headDim();
        return .{ config.hidden_size, @as(usize, config.num_attention_heads) * head_dim, @as(usize, config.effectiveKVHeads()) * head_dim };
    }

    /// Adapter rank implied by a packed layer of `elements` values, or an
    /// error when the size does not divide into whole rank-r adapters.
    pub fn packedRank(config: Config, elements: usize) !usize {
        const widths = projectionWidths(config);
        const per_rank = 2 * widths[0] + widths[1] + widths[2];
        if (elements == 0 or elements % per_rank != 0) return error.InvalidEncoderLora;
        const rank = elements / per_rank;
        if (rank > @min(widths[0], @min(widths[1], widths[2]))) return error.InvalidEncoderLora;
        return rank;
    }

    /// `base + scale * B (A input)`. On success `base` is released (unless the
    /// backend added in place) and the adapted projection is returned; on
    /// error `base` stays owned by the caller.
    pub fn adapt(self: *const EncoderLora, cb: *const ComputeBackend, layer: usize, projection: Projection, input: CT, base: CT, rows: usize, in_dim: usize, out_dim: usize) !CT {
        if (layer >= self.layers.len or self.rank == 0 or !std.math.isFinite(self.scale)) return error.InvalidEncoderLora;
        const entry = self.layers[layer];
        const down_weight, const up_weight = switch (projection) {
            .q => .{ entry.q_a, entry.q_b },
            .v => .{ entry.v_a, entry.v_b },
        };
        const down = try cb.linearNoBias(input, down_weight, rows, in_dim, self.rank);
        defer cb.free(down);
        // Fused epilogue when the backend has one (one pass over `base`).
        if (try cb.loraUpAdd(base, down, up_weight, rows, self.rank, out_dim, self.scale)) |adapted| {
            if (adapted != base) cb.free(base);
            return adapted;
        }
        const up = try cb.linearNoBias(down, up_weight, rows, self.rank, out_dim);
        defer cb.free(up);
        const scaled = (try cb.multiplyScalar(up, self.scale)) orelse return error.UnsupportedEncoderLora;
        defer if (scaled != up) cb.free(scaled);
        const adapted = try cb.add(base, scaled);
        if (adapted != base) cb.free(base);
        return adapted;
    }
};

/// Device copies of a packed adapter set, owned by one run.
pub const OwnedEncoderLora = struct {
    allocator: std.mem.Allocator,
    layers: []EncoderLora.Layer,
    lora: EncoderLora,

    /// Uploads `layers x packedLayerElements` host values (see
    /// `EncoderLora.packedLayerElements`) to `cb`. Values must be finite.
    pub fn upload(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, values: []const f32, layer_count: usize, scale: f32) !OwnedEncoderLora {
        if (config.family != .qwen3 or layer_count != config.num_hidden_layers or layer_count == 0 or values.len % layer_count != 0) return error.UnsupportedEncoderLora;
        if (!std.math.isFinite(scale)) return error.InvalidEncoderLora;
        for (values) |value| if (!std.math.isFinite(value)) return error.InvalidEncoderLora;
        const per_layer = values.len / layer_count;
        const rank = try EncoderLora.packedRank(config, per_layer);
        const widths = EncoderLora.projectionWidths(config);
        const layers = try allocator.alloc(EncoderLora.Layer, layer_count);
        errdefer allocator.free(layers);
        var built: usize = 0;
        errdefer for (layers[0..built]) |entry| freeLayer(cb, entry);
        for (layers, 0..) |*entry, index| {
            const packed_layer = values[index * per_layer ..][0..per_layer];
            const down = rank * widths[0];
            const q_up = widths[1] * rank;
            const q_a = try cb.fromFloat32Shape(packed_layer[0..down], &.{ @intCast(rank), @intCast(widths[0]) });
            errdefer cb.free(q_a);
            const q_b = try cb.fromFloat32Shape(packed_layer[down..][0..q_up], &.{ @intCast(widths[1]), @intCast(rank) });
            errdefer cb.free(q_b);
            const v_a = try cb.fromFloat32Shape(packed_layer[down + q_up ..][0..down], &.{ @intCast(rank), @intCast(widths[0]) });
            errdefer cb.free(v_a);
            const v_b = try cb.fromFloat32Shape(packed_layer[2 * down + q_up ..][0 .. widths[2] * rank], &.{ @intCast(widths[2]), @intCast(rank) });
            entry.* = .{ .q_a = q_a, .q_b = q_b, .v_a = v_a, .v_b = v_b };
            built += 1;
        }
        return .{ .allocator = allocator, .layers = layers, .lora = .{ .rank = rank, .scale = scale, .layers = layers } };
    }

    fn freeLayer(cb: *const ComputeBackend, entry: EncoderLora.Layer) void {
        cb.free(entry.q_a);
        cb.free(entry.q_b);
        cb.free(entry.v_a);
        cb.free(entry.v_b);
    }

    pub fn deinit(self: *OwnedEncoderLora, cb: *const ComputeBackend) void {
        for (self.layers) |entry| freeLayer(cb, entry);
        self.allocator.free(self.layers);
        self.* = undefined;
    }
};

pub const Layer0DecoderOverrides = struct {
    /// Run-scoped Qwen3 q/v adapters (`EncoderLora`); null on every ordinary
    /// path. Only the eager split-projection route accepts them.
    encoder_lora: ?*const EncoderLora = null,
    /// Borrowed only for this synchronous forward; never stored in model/cache.
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context = null,
    attn_norm: ?CT = null,
    fused_qkv: ?CT = null,
    q: ?CT = null,
    k: ?CT = null,
    v: ?CT = null,
    attn_norm_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    attn_q_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    attn_k_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    attn_v_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    fused_qkv_linear_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    attn_out_proj_linear_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    attn_sub_norm_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    ffn_norm_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    mlp_fc1_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    mlp_fc2_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    mlp_gate_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    mlp_up_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    mlp_sub_norm_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
    mlp_down_slots: [decoder_override_layer_capacity]?usize = @as([decoder_override_layer_capacity]?usize, @splat(null)),
};

fn cudaPreparedDecoderSlotsEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_PREPARED_DECODER_SLOTS", true);
}

fn cudaDecoderSlotOverrideLevel() usize {
    return platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_DECODER_SLOT_OVERRIDE_LEVEL") orelse 4;
}

fn cudaGemmaPreparedLayers(configured_layers: usize) usize {
    const configured = platform.env.getenvUsize("ANTFLY_MLX_RAW_METAL_WHOLE_TOKEN_GATED_LAYERS") orelse configured_layers;
    return @min(configured_layers, configured);
}

fn cudaGemmaNormSlot(layer: usize, comptime kind: enum { attn_pre, attn_post, ffn_pre, ffn_post }) usize {
    return switch (kind) {
        .attn_pre => layer * 4,
        .attn_post => layer * 4 + 1,
        .ffn_pre => layer * 4 + 2,
        .ffn_post => layer * 4 + 3,
    };
}

fn cudaGemmaLinearSlot(layer: usize, comptime kind: enum { attn_q, attn_k, attn_v, attn_out_proj, mlp_gate, mlp_up, mlp_down }) usize {
    return switch (kind) {
        .attn_q => layer * 7,
        .attn_k => layer * 7 + 1,
        .attn_v => layer * 7 + 2,
        .attn_out_proj => layer * 7 + 3,
        .mlp_gate => layer * 7 + 4,
        .mlp_up => layer * 7 + 5,
        .mlp_down => layer * 7 + 6,
    };
}

fn layer0DecoderOverridesEmpty(overrides: Layer0DecoderOverrides) bool {
    if (overrides.attn_norm != null or overrides.fused_qkv != null or
        overrides.q != null or overrides.k != null or overrides.v != null)
    {
        return false;
    }
    for (0..decoder_override_layer_capacity) |layer| {
        if (overrides.attn_norm_slots[layer] != null or
            overrides.attn_q_slots[layer] != null or
            overrides.attn_k_slots[layer] != null or
            overrides.attn_v_slots[layer] != null or
            overrides.fused_qkv_linear_slots[layer] != null or
            overrides.attn_out_proj_linear_slots[layer] != null or
            overrides.attn_sub_norm_slots[layer] != null or
            overrides.ffn_norm_slots[layer] != null or
            overrides.mlp_fc1_slots[layer] != null or
            overrides.mlp_fc2_slots[layer] != null or
            overrides.mlp_gate_slots[layer] != null or
            overrides.mlp_up_slots[layer] != null or
            overrides.mlp_sub_norm_slots[layer] != null or
            overrides.mlp_down_slots[layer] != null)
        {
            return false;
        }
    }
    return true;
}

fn buildCudaGemmaDecoderOverrides(config: Config, configured_layer_count: usize) Layer0DecoderOverrides {
    const prepared_layer_count = cudaGemmaPreparedLayers(@min(configured_layer_count, @as(usize, @intCast(config.num_hidden_layers))));
    const override_level = cudaDecoderSlotOverrideLevel();
    var overrides = Layer0DecoderOverrides{};
    for (0..prepared_layer_count) |layer| {
        if (override_level >= 1) {
            overrides.attn_norm_slots[layer] = cudaGemmaNormSlot(layer, .attn_pre);
        }
        if (override_level >= 2) {
            overrides.attn_q_slots[layer] = cudaGemmaLinearSlot(layer, .attn_q);
            overrides.attn_k_slots[layer] = cudaGemmaLinearSlot(layer, .attn_k);
            overrides.attn_v_slots[layer] = cudaGemmaLinearSlot(layer, .attn_v);
            overrides.attn_out_proj_linear_slots[layer] = cudaGemmaLinearSlot(layer, .attn_out_proj);
        }
        if (override_level >= 3) {
            overrides.attn_sub_norm_slots[layer] = cudaGemmaNormSlot(layer, .attn_post);
            overrides.ffn_norm_slots[layer] = cudaGemmaNormSlot(layer, .ffn_pre);
            overrides.mlp_sub_norm_slots[layer] = cudaGemmaNormSlot(layer, .ffn_post);
        }
        if (override_level >= 4) {
            overrides.mlp_gate_slots[layer] = cudaGemmaLinearSlot(layer, .mlp_gate);
            overrides.mlp_up_slots[layer] = cudaGemmaLinearSlot(layer, .mlp_up);
            overrides.mlp_down_slots[layer] = cudaGemmaLinearSlot(layer, .mlp_down);
        }
    }
    return overrides;
}

fn maybePrepareCudaGemmaDecoderOverrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    overrides: Layer0DecoderOverrides,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    trace_sink: ?*ActivationTraceSink,
) !Layer0DecoderOverrides {
    if (cb.kind() != .cuda or config.family != .gemma) return overrides;
    if (!cudaPreparedDecoderSlotsEnabled() or trace_sink != null) return overrides;
    if (!layer0DecoderOverridesEmpty(overrides)) return overrides;

    const configured_layer_count: usize = @intCast(config.num_hidden_layers);
    const current_kv_tokens = if (decode_context) |ctx| ctx.kv_sequence_len else seq_len;
    const prepare = try cb.decoderRuntimePrepareOrReuseFamily(
        allocator,
        config,
        current_kv_tokens,
        configured_layer_count,
    );
    if (!prepare.prepared) return overrides;
    var prepared_overrides = buildCudaGemmaDecoderOverrides(config, configured_layer_count);
    prepared_overrides.cleanup = overrides.cleanup;
    return prepared_overrides;
}

fn qwen3VlMetalPrefillFastPathEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_METAL_ENABLE_QWEN3VL_PREPARED_SLOTS", false) and
        platform.env.getenvBoolDefault("ANTFLY_METAL_ENABLE_QWEN3VL_PREFILL_FRAME", false) and
        !platform.env.getenvBoolDefault("ANTFLY_METAL_DISABLE_QWEN3VL_PREFILL_FAST_PATH", false);
}

/// The decoder frame coalesces only the existing eager Metal operations. In
/// particular, Qwen3-VL still applies its three-axis mRoPE before attention;
/// it does not reuse the unqualified prepared decoder slots.
fn qwen3VlMetalDecodeFrameEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_METAL_ENABLE_QWEN3VL_DECODE_FRAME", true) and
        !platform.env.getenvBoolDefault("ANTFLY_METAL_DISABLE_QWEN3VL_DECODE_FRAME", false);
}

fn qwen3VlMetalForwardFrameEnabled() bool {
    return qwen3VlMetalPrefillFastPathEnabled() and
        platform.env.getenvBoolDefault("ANTFLY_METAL_ENABLE_QWEN3VL_FORWARD_FRAME", false) and
        !platform.env.getenvBoolDefault("ANTFLY_METAL_DISABLE_QWEN3VL_FORWARD_FRAME", false);
}

fn qwen3VlMetalPreparedFfnEnabled() bool {
    return qwen3VlMetalPrefillFastPathEnabled() and
        platform.env.getenvBoolDefault("ANTFLY_METAL_ENABLE_QWEN3VL_PREPARED_FFN", false) and
        !platform.env.getenvBoolDefault("ANTFLY_METAL_DISABLE_QWEN3VL_PREPARED_FFN", false);
}

fn buildMetalQwen3VlDecoderOverrides(config: Config, configured_layer_count: usize) Layer0DecoderOverrides {
    const prepared_layer_count = @min(configured_layer_count, @as(usize, @intCast(config.num_hidden_layers)));
    var overrides = Layer0DecoderOverrides{};
    for (0..prepared_layer_count) |layer| {
        overrides.attn_norm_slots[layer] = cudaGemmaNormSlot(layer, .attn_pre);
        overrides.attn_q_slots[layer] = cudaGemmaLinearSlot(layer, .attn_q);
        overrides.attn_k_slots[layer] = cudaGemmaLinearSlot(layer, .attn_k);
        overrides.attn_v_slots[layer] = cudaGemmaLinearSlot(layer, .attn_v);
        overrides.attn_out_proj_linear_slots[layer] = cudaGemmaLinearSlot(layer, .attn_out_proj);
        overrides.ffn_norm_slots[layer] = cudaGemmaNormSlot(layer, .ffn_pre);
        overrides.mlp_gate_slots[layer] = cudaGemmaLinearSlot(layer, .mlp_gate);
        overrides.mlp_up_slots[layer] = cudaGemmaLinearSlot(layer, .mlp_up);
        overrides.mlp_down_slots[layer] = cudaGemmaLinearSlot(layer, .mlp_down);
    }
    return overrides;
}

fn maybePrepareMetalQwen3VlDecoderOverrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    overrides: Layer0DecoderOverrides,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    trace_sink: ?*ActivationTraceSink,
) !Layer0DecoderOverrides {
    if (cb.kind() != .metal or config.family != .qwen3_vl) return overrides;
    if (!qwen3VlMetalPrefillFastPathEnabled() or trace_sink != null) return overrides;
    if (!layer0DecoderOverridesEmpty(overrides)) return overrides;
    const ctx = decode_context orelse return overrides;
    if (ctx.attention_mode != .paged_prefill or ctx.query_sequence_len <= 1) return overrides;

    const configured_layer_count: usize = @intCast(config.num_hidden_layers);
    const prepare = try cb.decoderRuntimePrepareOrReuseFamily(
        allocator,
        config,
        ctx.kv_sequence_len,
        configured_layer_count,
    );
    if (!prepare.prepared) return overrides;
    _ = seq_len;
    var prepared_overrides = buildMetalQwen3VlDecoderOverrides(config, configured_layer_count);
    prepared_overrides.cleanup = overrides.cleanup;
    return prepared_overrides;
}

pub const GreedyDeviceTokenResult = struct {
    token_id: usize,
    token_tensor: ?CT = null,
};

pub const GreedyLastTokenWithHiddenResult = struct {
    token_id: usize,
    token_tensor: ?CT = null,
    hidden: CT,
    rows: usize,

    pub fn deinit(self: *@This(), cb: *const ComputeBackend) void {
        if (self.token_tensor) |token| cb.free(token);
        cb.free(self.hidden);
        self.* = undefined;
    }
};

fn deepSeekV4DecodeContextWithInputIds(
    config: Config,
    input_ids: []const i64,
    total: usize,
    seq_len: usize,
    query_seq_len: usize,
    decode_context: ?*const DecodeContext,
    storage: *DecodeContext,
) ?*const DecodeContext {
    if (config.family != .deepseek_v4) return decode_context;
    storage.* = if (decode_context) |dc| dc.* else .{
        .attention_mode = .full_recompute,
        .total_sequence_len = seq_len,
        .query_sequence_len = query_seq_len,
        .kv_sequence_len = seq_len,
    };
    storage.input_ids = input_ids[0..@min(total, input_ids.len)];
    return storage;
}

pub const Gemma4LayerSpecCache = struct {
    layers: []backend_contracts.DecoderRuntimeLayerSpec = &.{},
    configured_layer_count: usize = 0,
    num_hidden_layers: usize = 0,
    include_output_scale: bool = false,
    config_fingerprint: u64 = 0,
    valid: bool = false,

    pub fn reset(self: *Gemma4LayerSpecCache) void {
        self.valid = false;
    }

    pub fn deinit(self: *Gemma4LayerSpecCache, allocator: std.mem.Allocator) void {
        if (self.layers.len > 0) allocator.free(self.layers);
        self.* = .{};
    }

    pub fn matches(
        self: *const Gemma4LayerSpecCache,
        configured_layer_count: usize,
        num_hidden_layers: usize,
        include_output_scale: bool,
        config_fingerprint: u64,
    ) bool {
        return self.valid and
            self.configured_layer_count == configured_layer_count and
            self.num_hidden_layers == num_hidden_layers and
            self.include_output_scale == include_output_scale and
            self.config_fingerprint == config_fingerprint and
            self.layers.len >= num_hidden_layers;
    }
};

/// Borrowed demand for the last full-attention layer of a packed prefill.
/// Earlier layers and the terminal attention publish every row of KV and
/// recurrent state. Selected rows are the only downstream consumers.
pub const PackedTerminalRows = struct {
    indices: []const i64,
    narrow_attention: bool = false,
    discard_output: bool = false,
    attention_applied: bool = false,
    attention_rows: usize = 0,
    applied: bool = false,

    fn suffixQueries(wants_output: bool, appended: usize) usize {
        // Two trailing queries keep both the F16 library's prefill input
        // conversion and its lower-right causal mask. The earlier result dies.
        return if (wants_output) @min(2, appended) else 0;
    }

    fn contiguousStart(self: PackedTerminalRows) ?usize {
        if (self.indices.len == 0 or self.indices[0] < 0) return null;
        const start: usize = @intCast(self.indices[0]);
        for (self.indices, 0..) |index, i| if (index != @as(i64, @intCast(start + i))) return null;
        return start;
    }

    fn validate(self: PackedTerminalRows, lengths: []const usize, total: usize) !void {
        if (self.applied or self.attention_applied or self.attention_rows != 0 or (self.indices.len == 0) != self.discard_output or
            self.indices.len >= total or self.indices.len > lengths.len)
            return error.InvalidPackedQueryShape;
        var end: usize = 0;
        var selected: usize = 0;
        for (lengths) |length| {
            end += length;
            if (selected < self.indices.len and self.indices[selected] == @as(i64, @intCast(end - 1))) selected += 1;
        }
        if (selected != self.indices.len) return error.InvalidPackedQueryShape;
    }
};

/// Whether a step over a `PlainKvCache` is this model's whole decode step:
/// rotary positions, every layer attending the full cache, and no state
/// between steps besides the cache (linear-attention or compressed caches,
/// multimodal positions). Expert routing qualifies only as device-only ops
/// (`moeSelectRoutesTensor`, `moeRoutedExperts`) for a qualified A4B model,
/// opted in with ANTFLY_GPT_PLAIN_KV_MOE=1 until its speed gate passes.
pub fn plainKvServes(config: *const Config) bool {
    if (config.position_encoding != .rope) return false;
    if (config.usesMoe() and !(gemma4_runtime.isQualifiedA4bArchitecture(config.*) and getenvBool("ANTFLY_GPT_PLAIN_KV_MOE")))
        return false;
    return switch (config.family) {
        .llama, .mistral, .phi, .qwen2, .qwen3 => config.sliding_window == 0,
        // Sliding layers pass their window to the cache ops; layers that
        // share another layer's KV read its view.
        .gemma => config.usesGemma4Channels(),
        else => false,
    };
}

/// Per-layer key and value rows of one sequence in plain tensors, written
/// with `cacheWrite` and read with `cacheAttention`: the cached decode a
/// plan can hold, where paged KV goes through a `KvManager` it cannot.
/// Batch 1, without sinks or masks.
pub const PlainKvCache = struct {
    allocator: std.mem.Allocator,
    k: []CT,
    v: []CT,
    capacity: usize,
    kv_width: usize,
    /// Rows written so far; the driver advances it after each forward.
    positions: usize = 0,
    /// At most this many rows for a layer that reads another's
    /// (`skip_write`): a speculative draft queries the newest token's
    /// position over the rows before it, which the verify writes next.
    read_rows: ?usize = null,

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, layers: usize, capacity: usize, kv_width: usize) !PlainKvCache {
        const zeros = try allocator.alloc(f32, capacity * kv_width);
        defer allocator.free(zeros);
        @memset(zeros, 0);
        const k = try allocator.alloc(CT, layers);
        errdefer allocator.free(k);
        const v = try allocator.alloc(CT, layers);
        errdefer allocator.free(v);
        var made: usize = 0;
        errdefer for (k[0..made], v[0..made]) |key, value| {
            cb.free(key);
            cb.free(value);
        };
        const shape = [_]i32{ @intCast(capacity), @intCast(kv_width) };
        // Device resident from the start: a cache write is a device row
        // copy, which a backend declines for a host destination.
        while (made < layers) : (made += 1) {
            k[made] = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(zeros, &shape));
            errdefer cb.free(k[made]);
            v[made] = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(zeros, &shape));
        }
        return .{ .allocator = allocator, .k = k, .v = v, .capacity = capacity, .kv_width = kv_width };
    }

    /// The cache over key and value tensors the caller made (one per layer,
    /// `capacity` rows of `kv_width`); the cache owns the slices and frees
    /// the tensors with itself.
    pub fn initBorrowed(allocator: std.mem.Allocator, k: []CT, v: []CT, capacity: usize, kv_width: usize) PlainKvCache {
        return .{ .allocator = allocator, .k = k, .v = v, .capacity = capacity, .kv_width = kv_width };
    }

    /// A sequence's ring policy for sliding layers, as its prefill set it.
    pub const Ring = struct { max_inflight_tokens: usize = 0, allow_swa_ring: bool = false };

    /// The same cache over a sequence's paged KV storage: one paged view
    /// per layer for keys and for values (`ComputeBackend.pagedKvView`).
    /// Positions are the sequence's, and the storage owns the rows.
    pub fn initPaged(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: *const Config, manager: *runtime.kv.manager.KvManager, kv_storage: ?*runtime.kv.storage_runtime.KvStorageRuntime, sequence_id: runtime.kv.manager.SequenceId, pool_id: runtime.kv.block.KvPoolId, ring: Ring) !?PlainKvCache {
        const layers = config.kvStorageLayerCount();
        const kv_width = @as(usize, config.effectiveKVHeads()) * config.headDim();
        const k = try allocator.alloc(CT, layers);
        errdefer allocator.free(k);
        const v = try allocator.alloc(CT, layers);
        errdefer allocator.free(v);
        var made: usize = 0;
        errdefer for (k[0..made], v[0..made]) |key, value| {
            cb.free(key);
            cb.free(value);
        };
        // Compact Qwen 3.5 storage holds only the full-attention layers.
        var model_layer: usize = 0;
        while (made < layers) : ({
            made += 1;
            model_layer += 1;
        }) {
            while (config.compactQwen35KvStorageLayerIndex(model_layer) == null) model_layer += 1;
            // Layers differ in width where a model mixes head sizes.
            const kv_heads: usize = config.effectiveKVHeadsForLayer(model_layer);
            const head_dim: usize = config.effectiveHeadDimForLayer(model_layer);
            const sliding_window: usize = if (config.layerUsesSlidingAttention(model_layer) and !disableSlidingAttentionDebug()) @intCast(config.sliding_window) else 0;
            k[made] = (try cb.pagedKvView(&.{ .manager = manager, .sequence_id = sequence_id, .pool_id = pool_id, .layer_index = made, .plane = .keys, .kv_storage = kv_storage, .kv_heads = kv_heads, .head_dim = head_dim, .max_inflight_tokens = ring.max_inflight_tokens, .allow_swa_ring = ring.allow_swa_ring, .sliding_window = sliding_window })) orelse {
                for (k[0..made], v[0..made]) |key, value| {
                    cb.free(key);
                    cb.free(value);
                }
                allocator.free(k);
                allocator.free(v);
                return null;
            };
            v[made] = (cb.pagedKvView(&.{ .manager = manager, .sequence_id = sequence_id, .pool_id = pool_id, .layer_index = made, .plane = .values, .kv_storage = kv_storage, .kv_heads = kv_heads, .head_dim = head_dim, .max_inflight_tokens = ring.max_inflight_tokens, .allow_swa_ring = ring.allow_swa_ring, .sliding_window = sliding_window }) catch |err| {
                cb.free(k[made]);
                return err;
            }) orelse {
                cb.free(k[made]);
                return error.UnsupportedOperation;
            };
        }
        return .{ .allocator = allocator, .k = k, .v = v, .capacity = std.math.maxInt(usize), .kv_width = kv_width };
    }

    pub fn deinit(self: *PlainKvCache, cb: *const ComputeBackend) void {
        for (self.k, self.v) |key, value| {
            cb.free(key);
            cb.free(value);
        }
        self.allocator.free(self.k);
        self.allocator.free(self.v);
    }

    /// Write this forward's rows of `layer` at `positions`, then attend over
    /// everything cached so far, or its last `window` positions. With
    /// `skip_write`, `layer` is the layer whose rows are read.
    /// `length`: the rows the queries attend over, the last `q_rows` of
    /// them the queries' own. A layer that writes appends its rows at
    /// `positions`, so its length is `positions + q_rows`; a layer reading a
    /// donor's rows can query fewer rows than the step wrote (a planned
    /// prefill's shared layers take only the last row).
    /// With `output_rows` below `q_rows`, a writing layer writes all its
    /// rows and only the last `output_rows` queries attend.
    fn attend(self: *const PlainKvCache, cb: *const ComputeBackend, layer: usize, q: CT, k: CT, v: CT, q_rows: usize, length: usize, heads: usize, kv_heads: usize, head_dim: usize, skip_write: bool, window: usize, output_rows: ?usize) !CT {
        if (layer >= self.k.len or self.positions + q_rows > self.capacity or length > self.capacity or length < q_rows) return error.SequenceTooLong;
        if (!skip_write) {
            if (length != self.positions + q_rows) return error.InvalidPlainKvLength;
            // Zero rows (no attention wanted) that still reach here attend
            // the last one.
            if (output_rows) |wanted| if (@max(wanted, 1) < q_rows) {
                const rows = @max(wanted, 1);
                try self.write(cb, layer, k, v, q_rows, kv_heads * head_dim);
                const last = try cb.sliceRows2D(self.allocator, q, q_rows - rows, rows, heads * head_dim);
                defer cb.free(last);
                return cb.cacheAttention(self.allocator, last, self.k[layer], self.v[layer], length, rows, heads, kv_heads, head_dim, true, window);
            };
            return cb.cacheAppendAttention(self.allocator, q, k, v, self.k[layer], self.v[layer], self.positions, q_rows, heads, kv_heads, head_dim, window);
        }
        const read = if (self.read_rows) |rows| @max(@min(length, rows), q_rows) else length;
        return cb.cacheAttention(self.allocator, q, self.k[layer], self.v[layer], read, q_rows, heads, kv_heads, head_dim, true, window);
    }

    /// Write this forward's `rows` key and value rows of `layer` at
    /// `positions`, with no attention.
    fn write(self: *const PlainKvCache, cb: *const ComputeBackend, layer: usize, k: CT, v: CT, rows: usize, kv_width: usize) !void {
        if (layer >= self.k.len or self.positions + rows > self.capacity) return error.SequenceTooLong;
        try cb.kvCacheWrite(self.k[layer], self.v[layer], k, v, self.positions, rows, kv_width);
    }
};

/// Whether a planned step serves Qwen 3.5: its linear layers advance
/// `PlainRecurrentState` through `gatedDeltaStep` and its full-attention layers
/// read the compact paged KV. Text positions only: a sequence whose M-RoPE
/// positions run ahead of its rows (`plainKvStepServes`) decodes eagerly.
pub fn qwen35PlainStepServes(config: *const Config) bool {
    return config.family == .qwen3_5 and config.position_encoding == .rope and config.sliding_window == 0 and
        !config.usesMoe() and config.qwen35_linear_key_head_dim == 128 and config.qwen35_linear_value_head_dim == 128 and
        config.qwen35_linear_conv_kernel_dim == 4 and config.norm_eps == 1e-6;
}

/// Each recurrent layer's state (a Gated DeltaNet layer's conv history and
/// recurrent matrix) in two slots, for a sequence's planned steps: the step at position `p` reads
/// slot `p % 2` and writes the other. A step run again (a declined or
/// retried frame, a dropped step ahead) reads the same input, so it gives
/// the same state; a plan records one step per parity, each with fixed
/// operands. The slots start as copies of the sequence's eager state, and
/// `writeBack` returns the committed state to it.
pub const PlainRecurrentState = struct {
    const CopyFrame = @import("../execution/submission.zig").Scope;

    allocator: std.mem.Allocator,
    cache: *RecurrentStateCache,
    conv: [][2]?CT,
    recurrent: [][2]?CT,
    /// Positions whose state the slots hold: `committed % 2` is the state
    /// after the last accepted step.
    committed: usize,
    conv_elements: usize,
    recurrent_elements: usize,

    fn views(cb: *const ComputeBackend, state: *RecurrentLayerState) !?[2]CT {
        if (comptime build_options.enable_cuda) {
            if (cb.kind() == .cuda) return @import("../ops/cuda/cuda_compute.zig").CudaCompute.recurrentStateViews(cb, &state.cuda_device);
        }
        if (comptime build_options.enable_metal) return metal_compute_mod.MetalCompute.recurrentStateViews(cb, &state.device);
        return null;
    }

    fn copy(cb: *const ComputeBackend, dst: CT, src: CT, elements: usize) !void {
        if (!try cb.copyRows2D(std.heap.page_allocator, dst, 0, src, 0, 1, elements)) return error.UnsupportedOperation;
    }

    /// Null when the backend keeps no device state to copy. `position` is
    /// the first row the planned steps will write.
    pub fn borrow(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: *const Config, cache: *RecurrentStateCache, position: usize) !?PlainRecurrentState {
        const layers = cache.layers.len;
        const conv = try allocator.alloc([2]?CT, layers);
        errdefer allocator.free(conv);
        const recurrent = try allocator.alloc([2]?CT, layers);
        errdefer allocator.free(recurrent);
        @memset(conv, .{ null, null });
        @memset(recurrent, .{ null, null });
        const key_heads: usize = @intCast(config.qwen35_linear_num_key_heads);
        const value_heads: usize = @intCast(config.qwen35_linear_num_value_heads);
        const key_dim: usize = @intCast(config.qwen35_linear_key_head_dim);
        const value_dim: usize = @intCast(config.qwen35_linear_value_head_dim);
        var made = PlainRecurrentState{
            .allocator = allocator,
            .cache = cache,
            .conv = conv,
            .recurrent = recurrent,
            .committed = position,
            .conv_elements = (key_heads * key_dim * 2 + value_heads * value_dim) * config.qwen35_linear_conv_kernel_dim,
            .recurrent_elements = value_heads * key_dim * value_dim,
        };
        errdefer made.release(cb);
        const slot = position % 2;
        for (cache.layers, 0..) |_, layer| {
            if (!config.layerHasRecurrentState(layer)) continue;
            for ([_]*[2]?CT{ &conv[layer], &recurrent[layer] }, [_]usize{ made.conv_elements, made.recurrent_elements }) |slots, elements| {
                for (slots) |*value| value.* = (try cb.allocUninitF32Shape(&.{ 1, @intCast(elements) })) orelse {
                    made.deinit(cb);
                    return null;
                };
            }
        }
        // The slots exist before the frame opens, so none of them is a
        // frame allocation.
        var frame = try copyFrame(cb);
        defer frame.deinit();
        for (cache.layers, 0..) |*state, layer| {
            if (!config.layerHasRecurrentState(layer)) continue;
            const pair = (try views(cb, state)) orelse {
                frame.deinit();
                made.deinit(cb);
                return null;
            };
            defer for (pair) |view| cb.free(view);
            try copy(cb, conv[layer][slot].?, pair[0], made.conv_elements);
            try copy(cb, recurrent[layer][slot].?, pair[1], made.recurrent_elements);
        }
        try frame.finish();
        return made;
    }

    /// One command frame for every layer's state copies. Unframed, each
    /// copy is its own submission and waits for it: two per recurrent layer
    /// when a request's planned steps begin and again when they end.
    /// `ANTFLY_GPT_PLAIN_RECURRENT_COPY_FRAME=0` restores that.
    fn copyFrame(cb: *const ComputeBackend) !CopyFrame {
        if (!platform.env.getenvBoolDefault("ANTFLY_GPT_PLAIN_RECURRENT_COPY_FRAME", true)) return .{ .backend = cb };
        return CopyFrame.begin(cb);
    }

    /// Copy the committed state into the sequence's eager state, which
    /// eager decode and later requests read.
    pub fn writeBack(self: *const PlainRecurrentState, cb: *const ComputeBackend) !void {
        const slot = self.committed % 2;
        var frame = try copyFrame(cb);
        defer frame.deinit();
        for (self.cache.layers, self.conv, self.recurrent) |*state, conv, recurrent| {
            if (conv[0] == null) continue;
            const pair = (try views(cb, state)) orelse return error.UnsupportedOperation;
            defer for (pair) |view| cb.free(view);
            try copy(cb, pair[0], conv[slot].?, self.conv_elements);
            try copy(cb, pair[1], recurrent[slot].?, self.recurrent_elements);
        }
        try frame.finish();
    }

    fn release(self: *PlainRecurrentState, cb: *const ComputeBackend) void {
        for (self.conv, self.recurrent) |*conv, *recurrent| for ([_]*[2]?CT{ conv, recurrent }) |slots| for (slots) |*value| {
            if (value.*) |tensor| cb.free(tensor);
            value.* = null;
        };
    }

    pub fn deinit(self: *PlainRecurrentState, cb: *const ComputeBackend) void {
        self.release(cb);
        self.allocator.free(self.conv);
        self.allocator.free(self.recurrent);
    }
};

pub const DecodeContext = struct {
    pub const SelectionQueryCapture = struct {
        pub const Metrics = struct {
            calls: usize = 0,
            bytes: usize = 0,
            host_wait_ns: u64 = 0,
            /// Collector callback only, after the query download has completed.
            callback_ns: u64 = 0,
        };
        /// Diagnostic wall time includes waiting for earlier GPU work; it is
        /// not an estimate of removable transfer overhead.
        metrics: ?*Metrics = null,
        ctx: *anyopaque,
        allocator: std.mem.Allocator,
        horizon: usize,
        captureFn: *const fn (
            ctx: *anyopaque,
            donor_layer: usize,
            consumer_layer: usize,
            first_position: usize,
            num_heads: usize,
            head_dim: usize,
            values: []const f32,
        ) anyerror!void,
    };
    pub const AttentionMode = enum {
        full_recompute,
        paged_prefill,
        paged_decode,
    };

    // Share the backend view type rather than relying on matching struct
    // layouts when a decoder adds request-specific state.
    pub const KvCacheView = backend_contracts.KvCacheView;
    pub const KvBatchView = backend_contracts.KvBatchView;

    /// Actual caller B for this synchronous decoder invocation only. Never
    /// retained in a model, graph cache, KV cache or prepared numerical program.
    /// Plain per-layer KV for batch-1 cached decode (`PlainKvCache`).
    plain_kv: ?*const PlainKvCache = null,
    /// A prompt chunk's last donor layer over `plain_kv`: every row's keys
    /// and values are written, and only the last this many rows attend and
    /// go on through the block (the rows after it read just those). Zero
    /// writes the keys and values and stops there.
    plain_kv_output_rows: ?usize = null,
    /// One plain cache per sequence of a batched step: item b of the batch
    /// is one query row of sequence b, at that cache's `positions`.
    plain_kv_batch: ?[]const *const PlainKvCache = null,
    /// Recurrent layers' state for a step over `plain_kv`.
    plain_recurrent: ?*const PlainRecurrentState = null,
    /// How far a plain step's rotary position runs ahead of its cache row:
    /// Qwen 3.5's M-RoPE text positions after an image, whose three axes
    /// agree and so rotate as one ordinary position.
    position_delta: i64 = 0,
    cleanup: @import("../execution/cleanup_context.zig").Context = .{},

    /// Set only by a reader whose admission includes retained decode plans.
    prepared_lighton_decode: bool = false,
    /// The executor retains the transaction across the packed forward and
    /// commits only the second inputs verified by greedy target selection.
    verified_greedy_transaction: ?*anyopaque = null,
    dense_ffn_program: ?*@import("../ops/cuda/cuda_compute.zig").CudaCompute.DenseFfnProgram = null,
    /// Identity of the target backend lending read-only KV to a draft model.
    read_only_kv_owner: ?*anyopaque = null,
    forward_kv_reuse: ?backend_contracts.ForwardKvReuse = null,
    attention_mode: AttentionMode = .full_recompute,
    total_sequence_len: usize,
    query_sequence_len: usize,
    kv_sequence_len: usize,
    kv_position_offset: usize = 0,
    decoder_runtime_resident_kv_sequence_len: ?usize = null,
    decoder_runtime_resident_kv_position_offset: ?usize = null,
    sliding_window: usize = 0,
    attn_or_mask: ?[]const u8 = null,
    frame_visibility_on_sliding_layers: bool = false,
    /// Visible spans of a prompt's sliding-window prefill (`AttentionContext.visible_spans`).
    visible_spans: ?[]const [2]u32 = null,
    kv_cache: ?KvCacheView = null,
    kv_manager: ?*runtime.kv.manager.KvManager = null,
    kv_storage: ?*runtime.kv.storage_runtime.KvStorageRuntime = null,
    kv_batch: ?[]const KvBatchView = null,
    deepseek_v4_compressed_cache: ?*DeepSeekV4CompressedCache = null,
    moe_runtime: ?*runtime.moe.runtime.MoeRuntime = null,
    recurrent_state_cache: ?*RecurrentStateCache = null,
    qwen35_linear_batch: ?[]const ?*RecurrentStateCache = null,
    /// Logical page lengths in a physically contiguous [1, sum(lengths)] query.
    /// Attention and recurrent state must split at these boundaries; dense
    /// projections operate on the complete tensor without padding.
    packed_query_lengths: ?[]const usize = null,
    packed_terminal_rows: ?*PackedTerminalRows = null,
    /// Intermediate Metal A4B prompt chunks only consume writes to paged KV.
    discard_a4b_prefill_tail: bool = false,
    packed_recurrent_groups: ?*usize = null,
    packed_recurrent_rows: ?*usize = null,
    packed_attention_groups: ?*usize = null,
    packed_attention_rows: ?*usize = null,
    gemma4_layer_spec_cache: ?*Gemma4LayerSpecCache = null,
    /// Qualification/selection-only capture of actual post-RoPE queries.
    /// Implementations retain at most `horizon` rows per donor consumer.
    selection_query_capture: ?SelectionQueryCapture = null,
    input_ids: ?[]const i64 = null,
    /// Qwen3-VL query positions in axis-major temporal/height/width order.
    /// The slice covers exactly the current query tokens, not the resident KV
    /// prefix. Cached decode supplies three positions for its single token.
    mrope_positions: ?[]const u32 = null,
    /// Authorizes ordinary scalar positions only when the entire Qwen3-VL
    /// request is text. Multimodal requests must always supply three axes.
    qwen3vl_text_only: bool = false,
    /// Qwen3-VL visual positions and projected DeepStack features for the
    /// current prefill query. Features are tap-major
    /// [deepstack_layer][visual_token][hidden]. They are intentionally absent
    /// on cached one-token decode steps.
    qwen3vl_visual_mask: ?[]const bool = null,
    qwen3vl_deepstack_embeddings: ?[]const f32 = null,
    qwen3vl_deepstack_layer_count: usize = 0,

    pub fn usesPagedKv(self: DecodeContext) bool {
        return self.kv_cache != null or self.kv_batch != null;
    }

    /// Returns true if this is a mixed prefill+decode batch with per-item overrides.
    pub fn isMixedBatch(self: DecodeContext) bool {
        const batch = self.kv_batch orelse return false;
        if (batch.len == 0) return false;
        return batch[0].per_item_query_len != null;
    }
};

test "GPT plain KV cache steps match full recomputation, eager and through a plan" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("../execution/testing/decoder.zig").populate, checkPlainKvSteps);
}

fn checkPlainKvSteps(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    const a = std.testing.allocator;
    const plan_mod = @import("../plan/root.zig");
    const fixture = @import("../execution/testing/decoder.zig");
    const cfg = fixture.config();
    const ids = [_]i64{ 1, 0, 0, 1, 1, 0, 1, 1, 0, 0 };
    const kv_width = @as(usize, cfg.effectiveKVHeads()) * @as(usize, cfg.headDim());
    for ([_]bool{ false, true }) |planned| {
        var cache = try PlainKvCache.init(&cb, a, @intCast(cfg.num_hidden_layers), 16, kv_width);
        defer cache.deinit(&cb);
        var options = plan_mod.optionsFor(&cb);
        options.adopt_foreign = true;
        const plan = if (planned) try plan_mod.PlanCompute.create(a, cb, options) else null;
        defer if (plan) |p| p.destroy();
        const forward_cb = if (plan) |p| p.backend() else cb;
        // A two-token prefill, then one token per step.
        var position: usize = 0;
        while (position < ids.len) {
            const rows: usize = if (position == 0) 2 else 1;
            const step_ids = ids[position..][0..rows];
            const ctx = DecodeContext{ .total_sequence_len = position + rows, .query_sequence_len = rows, .kv_sequence_len = position + rows, .plain_kv = &cache };
            if (plan) |p| p.beginDynamic(plan_mod.key("gpt-step", &.{rows}), &.{ position, position + rows });
            const logits = try forward(&forward_cb, a, cfg, step_ids, 1, rows, &ctx);
            defer a.free(logits);
            if (plan) |p| try p.end();
            const want = try fixture.eager(cb, cfg, ids[0 .. position + rows]);
            defer a.free(want);
            const got = logits[(rows - 1) * cfg.vocab_size ..][0..cfg.vocab_size];
            for (want, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-4);
            cache.positions += rows;
            position += rows;
        }
        if (plan) |p| {
            try std.testing.expect(p.stats.guided_forwards >= 1);
            std.debug.print("gpt plain kv plan: {d} forwards ({d} guided), {d} segments, {d} nodes, {d} eager calls\n", .{ p.stats.forwards, p.stats.guided_forwards, p.stats.segments, p.stats.nodes, p.stats.eager_calls });
        }
    }
}

test "GPT planned prefill chunks over a plain cache match full recomputation, guided after the first" {
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("../execution/testing/decoder.zig").populate, checkPlainKvPrefill);
}

fn checkPlainKvPrefill(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    const a = std.testing.allocator;
    const plan_mod = @import("../plan/root.zig");
    const fixture = @import("../execution/testing/decoder.zig");
    const cfg = fixture.config();
    const ids = [_]i64{ 1, 0, 0, 1, 1, 0, 1, 1, 0, 0, 1 };
    const kv_width = @as(usize, cfg.effectiveKVHeads()) * @as(usize, cfg.headDim());
    var cache = try PlainKvCache.init(&cb, a, @intCast(cfg.num_hidden_layers), 16, kv_width);
    defer cache.deinit(&cb);
    var options = plan_mod.optionsFor(&cb);
    options.adopt_foreign = true;
    const plan = try plan_mod.PlanCompute.create(a, cb, options);
    defer plan.destroy();
    const forward_cb = plan.backend();
    // Equal chunks of four rows, KV only, then the last three rows' logits
    // and, separately, their greedy token.
    var position: usize = 0;
    while (position < ids.len) {
        const rows = @min(4, ids.len - position);
        const end = position + rows;
        const intent: PrefillOutputIntent = if (end < ids.len) .kv_only else .last_logits;
        const ctx = DecodeContext{ .total_sequence_len = end, .query_sequence_len = rows, .kv_sequence_len = end, .plain_kv = &cache };
        plan.beginStep(plan_mod.key("gpt-plain-prefill", &.{ rows, @backingInt(intent) }), position, end);
        const out = try plainKvPrefill(&forward_cb, a, cfg, ids[position..end], &ctx, intent);
        try plan.end();
        if (intent == .last_logits) {
            const got = out.last_logits.?;
            defer a.free(got);
            const want = try fixture.eager(cb, cfg, &ids);
            defer a.free(want);
            for (want, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-4);
            // The same last chunk again, for its greedy token.
            plan.beginStep(plan_mod.key("gpt-plain-prefill", &.{ rows, @backingInt(PrefillOutputIntent.greedy_token) }), position, end);
            const greedy = try plainKvPrefill(&forward_cb, a, cfg, ids[position..end], &ctx, .greedy_token);
            try plan.end();
            try std.testing.expectEqual(activations.argmaxSuppressedInPlace(want, cfg.suppressTokenIds()), greedy.greedy_token.?);
        } else try std.testing.expect(out.last_logits == null and out.greedy_token == null);
        cache.positions = end;
        position = end;
    }
    // The second four-row chunk replays the first's recording.
    try std.testing.expect(plan.stats.guided_forwards >= 1);
}

test "GPT greedy planned steps choose the eager argmax with and without the fused head" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("../execution/testing/decoder.zig").populate, checkGreedyTokenSteps);
}

test "GPT greedy planned steps choose the eager argmax with and without the fused head on CUDA" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onCuda(@import("../execution/testing/decoder.zig").populate, checkGreedyTokenSteps);
}

fn checkGreedyTokenSteps(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    const a = std.testing.allocator;
    const plan_mod = @import("../plan/root.zig");
    const fixture = @import("../execution/testing/decoder.zig");
    const cfg = fixture.config();
    const ids = [_]i64{ 1, 0, 0, 1, 1, 0, 1, 1 };
    const kv_width = @as(usize, cfg.effectiveKVHeads()) * @as(usize, cfg.headDim());
    for ([_]bool{ false, true }) |fused| {
        var cache = try PlainKvCache.init(&cb, a, @intCast(cfg.num_hidden_layers), 16, kv_width);
        defer cache.deinit(&cb);
        var options = plan_mod.optionsFor(&cb);
        options.adopt_foreign = true;
        const plan = try plan_mod.PlanCompute.create(a, cb, options);
        defer plan.destroy();
        const forward_cb = plan.backend();
        {
            const ctx = DecodeContext{ .total_sequence_len = 2, .query_sequence_len = 2, .kv_sequence_len = 2, .plain_kv = &cache };
            plan.begin(plan_mod.key("gpt-greedy-prefill", &.{2}));
            const logits = try forward(&forward_cb, a, cfg, ids[0..2], 1, 2, &ctx);
            a.free(logits);
            try plan.end();
            cache.positions = 2;
        }
        for (2..ids.len) |position| {
            const ctx = DecodeContext{ .total_sequence_len = position + 1, .query_sequence_len = 1, .kv_sequence_len = position + 1, .plain_kv = &cache };
            plan.beginStep(plan_mod.key("gpt-greedy-step", &.{@intFromBool(fused)}), position, position + 1);
            const chosen = (try forwardGreedyTokenTensor(&forward_cb, a, cfg, .{ .id = ids[position] }, 1, &ctx, fused)) orelse {
                plan.abandon();
                return error.SkipZigTest;
            };
            const token = try plan.detach(chosen);
            try plan.end();
            defer cb.free(token);
            const got = try resolveGreedyDeviceTokenTensor(&cb, a, token);
            const want = try fixture.eager(cb, cfg, ids[0 .. position + 1]);
            defer a.free(want);
            try std.testing.expectEqual(activations.argmaxSuppressedInPlace(want, cfg.suppressTokenIds()), got);
            cache.positions += 1;
        }
    }
}

test "GPT plain KV caches step several sequences as one batch" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("../execution/testing/decoder.zig").populate, checkPlainKvBatchSteps);
}

test "GPT plain KV caches step several sequences as one batch on Metal" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onMetal(@import("../execution/testing/decoder.zig").populate, checkPlainKvBatchSteps);
}

test "GPT plain KV caches step several sequences as one batch on CUDA" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onCuda(@import("../execution/testing/decoder.zig").populate, checkPlainKvBatchSteps);
}

fn checkPlainKvBatchSteps(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    const a = std.testing.allocator;
    const plan_mod = @import("../plan/root.zig");
    const fixture = @import("../execution/testing/decoder.zig");
    const cfg = fixture.config();
    // Two sequences at different lengths: each prefills alone, then they
    // step together.
    const histories = [_][]const i64{ &.{ 1, 0, 0, 1, 1, 0, 1 }, &.{ 0, 1, 1, 0, 0, 1, 1, 0, 1, 0 } };
    const prompts = [_]usize{ 2, 5 };
    const kv_width = @as(usize, cfg.effectiveKVHeads()) * @as(usize, cfg.headDim());
    for ([_]bool{ false, true }) |planned| {
        var caches: [2]PlainKvCache = undefined;
        var made: usize = 0;
        defer for (caches[0..made]) |*cache| cache.deinit(&cb);
        while (made < caches.len) : (made += 1) caches[made] = try PlainKvCache.init(&cb, a, @intCast(cfg.num_hidden_layers), 16, kv_width);
        var options = plan_mod.optionsFor(&cb);
        options.adopt_foreign = true;
        const plan = if (planned) try plan_mod.PlanCompute.create(a, cb, options) else null;
        defer if (plan) |p| p.destroy();
        const forward_cb = if (plan) |p| p.backend() else cb;
        for (&caches, histories, prompts) |*cache, history, rows| {
            const ctx = DecodeContext{ .total_sequence_len = rows, .query_sequence_len = rows, .kv_sequence_len = rows, .plain_kv = cache };
            const logits = try forward(&cb, a, cfg, history[0..rows], 1, rows, &ctx);
            a.free(logits);
            cache.positions = rows;
        }
        const steps = histories[0].len - prompts[0];
        for (0..steps) |step| {
            _ = step;
            var ids: [2]i64 = undefined;
            const views = [_]*const PlainKvCache{ &caches[0], &caches[1] };
            for (&ids, histories, &caches) |*id, history, *cache| id.* = history[cache.positions];
            const ctx = DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = &views };
            // Mirrors `PlannedBatch.forward`'s own retry: a CUDA frame can
            // decline mid-capture (a per-item rope launch uploads positions
            // from the host, which a captured graph refuses) and the plan
            // replays the step unframed. Without this retry the step sees
            // only the synthetic `PlanDiverged` the decline raises.
            const logits = logits: while (true) {
                if (plan) |p| p.beginDynamic(plan_mod.key("gpt-batch-step", &.{2}), &.{ caches[0].positions, caches[1].positions });
                const out = forward(&forward_cb, a, cfg, &ids, 2, 1, &ctx) catch |err| {
                    const p = plan orelse return err;
                    p.abandon();
                    if (p.takeFrameDeclined()) continue;
                    return err;
                };
                if (plan) |p| p.end() catch |err| {
                    a.free(out);
                    p.abandon();
                    if (p.takeFrameDeclined()) continue;
                    return err;
                };
                break :logits out;
            };
            defer a.free(logits);
            for (histories, &caches, 0..) |history, *cache, item| {
                const want = try fixture.eager(cb, cfg, history[0 .. cache.positions + 1]);
                defer a.free(want);
                const got = logits[item * cfg.vocab_size ..][0..cfg.vocab_size];
                for (want, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-4);
                cache.positions += 1;
            }
        }
        if (plan) |p| try std.testing.expect(p.stats.guided_forwards >= 1);
    }
}

fn populateHeadNorm(store: *native_compute_mod.WeightStore) !void {
    try @import("../ops/media_residency_test.zig").putWeight(store, "head_norm", &.{128}, null);
}

/// The query norm of one token row as the model writes it: split the row
/// into heads, normalize each, join them, rotate.
fn headNormRopeRow(cb: *const ComputeBackend, a: std.mem.Allocator, row: []const f32, heads: usize, head_dim: usize, position: usize) ![]f32 {
    const input = try cb.fromFloat32Shape(row, &.{ 1, @intCast(heads * head_dim) });
    defer cb.free(input);
    const weight = try cb.getWeight("head_norm");
    defer cb.free(weight);
    // The intermediates are released before the readback, as the model does:
    // a result the caller still holds cannot be folded into a fused kernel.
    const rotated = rotated: {
        const split = (try cb.reshape2d(input, heads, head_dim)) orelse return error.ReshapeFailed;
        defer cb.free(split);
        const normed = try cb.rmsNorm(split, weight, head_dim, 1e-6);
        defer cb.free(normed);
        const joined = (try cb.cloneTensorShape(normed, &.{ 1, @intCast(heads * head_dim) })) orelse return error.ReshapeFailed;
        defer cb.free(joined);
        break :rotated try cb.rope(joined, 1, head_dim, head_dim, 1_000_000, 1, position, false);
    };
    defer cb.free(rotated);
    return cb.toFloat32(rotated, a);
}

fn checkHeadNormRopeRewrite(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    const a = std.testing.allocator;
    const plan_mod = @import("../plan/root.zig");
    const heads = 6;
    const head_dim = 128;
    var row: [heads * head_dim]f32 = undefined;
    for (&row, 0..) |*value, i| value.* = (@as(f32, @floatFromInt((i * 37 + 11) % 101)) - 50) * 0.02;
    const plan = try plan_mod.PlanCompute.create(a, cb, plan_mod.optionsFor(&cb));
    defer plan.destroy();
    const planned = plan.backend();
    for ([_]usize{ 0, 1, 7, 300, 4100 }, 0..) |position, step| {
        const want = try headNormRopeRow(&cb, a, &row, heads, head_dim, position);
        defer a.free(want);
        const rewritten = plan.stats.rewritten_nodes;
        plan.beginDynamic(plan_mod.key("head-norm-rope", &.{1}), &.{position});
        const got = try headNormRopeRow(&planned, a, &row, heads, head_dim, position);
        defer a.free(got);
        try plan.end();
        for (want, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-5);
        // The first step asks the optional entries; every later one records
        // the four nodes and runs them as one.
        if (step != 0) try std.testing.expectEqual(rewritten + 4, plan.stats.rewritten_nodes);
    }
}

fn checkHeadNormRopeRewriteOnDevice(cb: ComputeBackend, reference: ComputeBackend) !void {
    // The model's row comes from a device projection; a host row would have
    // the backend decline the join before the plan ever records it.
    const metal: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
    metal.upload_f32_inputs = true;
    try checkHeadNormRopeRewrite(cb, reference);
}

test "GPT head norm and RoPE of one row run as the fused kernel through a Metal plan" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onMetal(populateHeadNorm, checkHeadNormRopeRewriteOnDevice);
}

/// Qwen 3.5 adds an offset to its head norm weights, so every decode step
/// hands the fused kernel a host weight with a new identity. The backend
/// keeps one device copy per distinct set of values; a weight with other
/// values gets its own copy rather than the first one's.
fn checkHeadNormRopeKeepsHostWeight(cb: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    const metal: *@import("../ops/metal_compute.zig").MetalCompute = @ptrCast(@alignCast(cb.ptr));
    metal.frame_parallel_row_kernels = true;
    const heads = 6;
    const head_dim = 128;
    var row: [heads * head_dim]f32 = undefined;
    for (&row, 0..) |*value, i| value.* = (@as(f32, @floatFromInt((i * 37 + 11) % 101)) - 50) * 0.02;
    const before = metal.host_norm_weight_device_cache.count();
    for ([_]f32{ 1.0, 0.25 }, 1..) |offset, distinct| {
        var values: [head_dim]f32 = undefined;
        for (&values, 0..) |*value, i| value.* = offset + @as(f32, @floatFromInt(i % 13)) * 0.03125;
        for ([_]usize{ 0, 1, 7, 300 }) |position| {
            const want = want: {
                const input = try reference.fromFloat32Shape(&row, &.{ heads, head_dim });
                defer reference.free(input);
                const weight = try reference.fromFloat32Shape(&values, &.{head_dim});
                defer reference.free(weight);
                const normed = try reference.rmsNorm(input, weight, head_dim, 1e-6);
                defer reference.free(normed);
                const flat = try reference.toFloat32(normed, a);
                defer a.free(flat);
                const joined = try reference.fromFloat32Shape(flat, &.{ 1, heads * head_dim });
                defer reference.free(joined);
                const rotated = try reference.rope(joined, 1, head_dim, head_dim, 1_000_000, 1, position, false);
                defer reference.free(rotated);
                break :want try reference.toFloat32(rotated, a);
            };
            defer a.free(want);
            // The weight stays on the host, as the model's adjusted weight
            // does; the row comes from a device projection.
            metal.upload_f32_inputs = false;
            const weight = try cb.fromFloat32Shape(&values, &.{head_dim});
            defer cb.free(weight);
            metal.upload_f32_inputs = true;
            const input = try cb.fromFloat32Shape(&row, &.{ 1, heads * head_dim });
            defer cb.free(input);
            const rotated = (try cb.rmsNormHeadsRope(input, weight, 1, heads * head_dim, head_dim, head_dim, 1e-6, 1_000_000, 1, position, 1, false, 1)) orelse return error.TestUnexpectedResult;
            defer cb.free(rotated);
            const got = try cb.toFloat32(rotated, a);
            defer a.free(got);
            // The fused kernel sums a head's squares in another order than
            // the host norm.
            for (want, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 1e-4);
            if (!platform.env.getenvBoolDefault("ANTFLY_METAL_DISABLE_HOST_NORM_WEIGHT_DEVICE_CACHE", false))
                try std.testing.expectEqual(before + distinct, metal.host_norm_weight_device_cache.count());
        }
    }
}

test "GPT head norm keeps one device copy of a host weight rebuilt every step on Metal" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onMetal(populateHeadNorm, checkHeadNormRopeKeepsHostWeight);
}

test "GPT head norm and RoPE of one row run as the fused kernel through a CUDA plan" {
    try built_architectures.skipUnless(.gpt);
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onCuda(populateHeadNorm, checkHeadNormRopeRewrite);
}

test "Gemma4LayerSpecCache matches only exact spec shape" {
    try built_architectures.skipUnless(.gpt);
    var layers: [35]backend_contracts.DecoderRuntimeLayerSpec = undefined;
    var cache = Gemma4LayerSpecCache{
        .layers = layers[0..],
        .configured_layer_count = 35,
        .num_hidden_layers = 35,
        .include_output_scale = true,
        .config_fingerprint = 1234,
        .valid = true,
    };
    try std.testing.expect(cache.matches(35, 35, true, 1234));
    try std.testing.expect(!cache.matches(35, 34, true, 1234));
    try std.testing.expect(!cache.matches(35, 35, false, 1234));
    try std.testing.expect(!cache.matches(35, 35, true, 5678));
    cache.reset();
    try std.testing.expect(!cache.matches(35, 35, true, 1234));
}

/// GPT decoder forward pass. Returns logits: [batch * seq_len * vocab_size] as f32.
pub fn forward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) ![]f32 {
    const logits = try forwardLogitsTensor(cb, allocator, config, input_ids, batch, seq_len, decode_context);
    defer cb.free(logits);
    const result = try cb.toFloat32(logits, allocator);
    applyFinalLogitSoftcap(config, result);
    maybeDebugTopLogits(result, config.vocab_size);
    return result;
}

/// Ordinary decoder arithmetic with a resident, pre-transform logit result.
/// Semantic capture marks this tensor directly instead of observing dummy host
/// values. The public host wrapper retains its existing F32 output transform.
pub fn forwardLogitsTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) !CT {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const embedded = try cb.embeddingLookup(embed_w, input_ids, total, hidden_size);
    try maybeDebugTensorLastRow(cb, allocator, "embed", embedded, hidden_size);
    try maybeDebugTensor(cb, allocator, "embed_full", embedded);
    const hidden = try maybeScaleTokenEmbeddings(cb, allocator, config, embedded, total, hidden_size);
    if (hidden != embedded) try maybeDebugTensorLastRow(cb, allocator, "embed_scaled", hidden, hidden_size);
    if (hidden != embedded) try maybeDebugTensor(cb, allocator, "embed_scaled_full", hidden);

    const ple_vectors = try computePleVectors(cb, allocator, config, input_ids, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);

    var deepseek_v4_decode_context_storage: DecodeContext = undefined;
    const effective_decode_context = deepSeekV4DecodeContextWithInputIds(
        config,
        input_ids,
        total,
        seq_len,
        query_seq_len,
        decode_context,
        &deepseek_v4_decode_context_storage,
    );
    return (try forwardLogitsTensorFromEmbeddings(cb, allocator, config, hidden, batch, seq_len, effective_decode_context, ple_vectors)).logits;
}

/// The final-norm hidden rows of `input_ids` (the LM head's input), with the
/// same arithmetic `forwardLogitsTensor` takes before its head. A speculative
/// verify step keeps these rows: the row that chose a token is the drafter's
/// next input.
pub fn forwardFinalHiddenRows(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) !CT {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const embedded = try cb.embeddingLookup(embed_w, input_ids, total, hidden_size);
    const hidden = try maybeScaleTokenEmbeddings(cb, allocator, config, embedded, total, hidden_size);
    const ple_vectors = try computePleVectors(cb, allocator, config, input_ids, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);
    const result = try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden, batch, seq_len, decode_context, ple_vectors);
    return result.hidden;
}

/// `forwardFinalHiddenRows` with an activation trace (diagnosis).
pub fn forwardFinalHiddenRowsTraced(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    trace_sink: *ActivationTraceSink,
) !CT {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const embedded = try cb.embeddingLookup(embed_w, input_ids, total, hidden_size);
    const hidden = try maybeScaleTokenEmbeddings(cb, allocator, config, embedded, total, hidden_size);
    const ple_vectors = try computePleVectors(cb, allocator, config, input_ids, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);
    const result = try forwardFinalHiddenTensorFromEmbeddingsWithTrace(cb, allocator, config, hidden, batch, seq_len, decode_context, ple_vectors, trace_sink);
    return result.hidden;
}

/// The final-norm hidden rows of prepared input embeddings and their
/// per-layer inputs (`forwardFinalHiddenRows` after its lookups).
pub fn forwardFinalHiddenRowsFromEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !CT {
    return (try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden, batch, seq_len, decode_context, ple_vectors)).hidden;
}

/// Run embeddings and transformer layers for KV/cache side effects without
/// projecting logits or materializing anything on the host.
pub fn forwardHiddenOnly(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) !void {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = try lookupScaledTokenEmbeddings(cb, allocator, config, embed_w, input_ids, total, hidden_size);

    const ple_vectors = try computePleVectors(cb, allocator, config, input_ids, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);

    var deepseek_v4_decode_context_storage: DecodeContext = undefined;
    const effective_decode_context = deepSeekV4DecodeContextWithInputIds(
        config,
        input_ids,
        total,
        seq_len,
        query_seq_len,
        decode_context,
        &deepseek_v4_decode_context_storage,
    );
    var cache_context: DecodeContext = undefined;
    const context = if (cb.kind() == .metal and batch == 1 and query_seq_len > 1 and
        effective_decode_context != null and effective_decode_context.?.attention_mode == .paged_prefill and
        effective_decode_context.?.kv_batch == null and effective_decode_context.?.selection_query_capture == null and
        effective_decode_context.?.packed_terminal_rows == null and gemma4_runtime.isQualifiedA4bArchitecture(config) and
        platform.env.getenvBoolDefault("ANTFLY_METAL_A4B_DISCARD_PREFILL_TAIL", resident_experts.resident_decode_request and query_seq_len == 896))
    blk: {
        cache_context = effective_decode_context.?.*;
        cache_context.discard_a4b_prefill_tail = true;
        break :blk &cache_context;
    } else effective_decode_context;
    const hidden_result = try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden, batch, seq_len, context, ple_vectors);
    cb.free(hidden_result.hidden);
}

pub fn forwardHiddenTensorWithCudaReplay(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    replay_label: []const u8,
) !CT {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = try lookupScaledTokenEmbeddings(cb, allocator, config, embed_w, input_ids, total, hidden_size);

    const ple_vectors = try computePleVectors(cb, allocator, config, input_ids, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);

    var deepseek_v4_decode_context_storage: DecodeContext = undefined;
    const effective_decode_context = deepSeekV4DecodeContextWithInputIds(
        config,
        input_ids,
        total,
        seq_len,
        query_seq_len,
        decode_context,
        &deepseek_v4_decode_context_storage,
    );
    const hidden_result = try forwardFinalHiddenTensorFromEmbeddingsWithReplayLabel(
        cb,
        allocator,
        config,
        hidden,
        batch,
        seq_len,
        effective_decode_context,
        ple_vectors,
        replay_label,
    );
    return hidden_result.hidden;
}

/// Project only the final hidden row. The hidden producer can replay its
/// decoder runtime on CUDA or run the ordinary forward on other providers.
pub fn forwardLastLogitsFromTokens(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    replay_label: []const u8,
) ![]f32 {
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total_rows = batch * query_seq_len;
    const hidden = try forwardHiddenTensorWithCudaReplay(
        cb,
        allocator,
        config,
        input_ids,
        batch,
        seq_len,
        decode_context,
        replay_label,
    );
    defer cb.free(hidden);

    return projectLastHiddenLogits(cb, allocator, config, .{ .hidden = hidden, .total_rows = total_rows });
}

pub fn forwardHiddenOnlyWithCudaReplay(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    replay_label: []const u8,
) !void {
    const hidden = try forwardHiddenTensorWithCudaReplay(
        cb,
        allocator,
        config,
        input_ids,
        batch,
        seq_len,
        decode_context,
        replay_label,
    );
    cb.free(hidden);
}

pub fn forwardHiddenTensorFromTokenTensorWithCudaReplay(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_token: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    replay_label: []const u8,
) !?CT {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    if (batch != 1 or query_seq_len != 1 or total != 1) return null;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = (try lookupScaledTokenEmbeddingsTensor(cb, allocator, config, embed_w, input_token, total, hidden_size)) orelse return null;

    const ple_vectors = try computePleVectorsFromTokenTensor(cb, allocator, config, input_token, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);

    const hidden_result = try forwardFinalHiddenTensorFromEmbeddingsWithReplayLabel(
        cb,
        allocator,
        config,
        hidden,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        replay_label,
    );
    return hidden_result.hidden;
}

pub fn forwardHiddenOnlyFromTokenTensorWithCudaReplayDiscard(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_token: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    replay_label: []const u8,
) !bool {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    if (batch != 1 or query_seq_len != 1 or total != 1) return false;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = (try lookupScaledTokenEmbeddingsTensor(cb, allocator, config, embed_w, input_token, total, hidden_size)) orelse return false;
    var owns_hidden = true;
    errdefer if (owns_hidden) cb.free(hidden);

    const ple_vectors = try computePleVectorsFromTokenTensor(cb, allocator, config, input_token, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);

    owns_hidden = false;
    try forwardFinalHiddenTensorFromEmbeddingsWithReplayLabelDiscard(
        cb,
        allocator,
        config,
        hidden,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        replay_label,
    );
    return true;
}

pub fn forwardGreedyLastToken(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) !usize {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = try lookupScaledTokenEmbeddings(cb, allocator, config, embed_w, input_ids, total, hidden_size);

    const ple_vectors = try computePleVectors(cb, allocator, config, input_ids, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);

    var deepseek_v4_decode_context_storage: DecodeContext = undefined;
    const effective_decode_context = deepSeekV4DecodeContextWithInputIds(
        config,
        input_ids,
        total,
        seq_len,
        query_seq_len,
        decode_context,
        &deepseek_v4_decode_context_storage,
    );
    return forwardGreedyLastTokenFromEmbeddings(cb, allocator, config, hidden, batch, seq_len, effective_decode_context, ple_vectors);
}

pub fn forwardGreedyLastTokenWithFinalHidden(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) !GreedyLastTokenWithHiddenResult {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = try lookupScaledTokenEmbeddings(cb, allocator, config, embed_w, input_ids, total, hidden_size);

    const ple_vectors = try computePleVectors(cb, allocator, config, input_ids, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);

    var deepseek_v4_decode_context_storage: DecodeContext = undefined;
    const effective_decode_context = deepSeekV4DecodeContextWithInputIds(
        config,
        input_ids,
        total,
        seq_len,
        query_seq_len,
        decode_context,
        &deepseek_v4_decode_context_storage,
    );
    const hidden_result = try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden, batch, seq_len, effective_decode_context, ple_vectors);
    errdefer cb.free(hidden_result.hidden);
    const token_result = try greedyLastTokenTensorFromFinalHiddenRetain(cb, allocator, config, hidden_result);
    errdefer if (token_result.token_tensor) |token| cb.free(token);
    return .{
        .token_id = token_result.token_id,
        .token_tensor = token_result.token_tensor,
        .hidden = hidden_result.hidden,
        .rows = hidden_result.total_rows,
    };
}

pub fn forwardGreedyLastTokenFromTokenTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_token: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) !?GreedyDeviceTokenResult {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    if (batch != 1 or query_seq_len != 1 or total != 1) return null;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = (try lookupScaledTokenEmbeddingsTensor(cb, allocator, config, embed_w, input_token, total, hidden_size)) orelse return null;

    const ple_vectors = try computePleVectorsFromTokenTensor(cb, allocator, config, input_token, hidden, total);
    defer if (ple_vectors) |pv| cb.free(pv);

    return try forwardGreedyLastTokenTensorFromEmbeddings(cb, allocator, config, hidden, batch, seq_len, decode_context, ple_vectors);
}

/// The previous token of a greedy decode step: a host id, or the device
/// token tensor the previous step chose.
pub const StepInput = union(enum) { id: i64, tensor: CT };

/// One greedy decode step (batch 1, one query row) that leaves its token on
/// the device, where the next step's embedding reads it, so no host read
/// sits between steps. With `fused_head`, the head and the argmax run as
/// one backend entry where the backend has one for the head's storage
/// (CUDA's fused Q6_K/Q4_0 head, which A4B's eager decode takes), else as
/// the projection then `argmaxTokenTensor`. Null when the backend has no
/// device argmax.
pub fn forwardGreedyTokenTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: StepInput,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    fused_head: bool,
) !?CT {
    const hidden_result = switch (input) {
        .id => |id| hidden: {
            const ids = [_]i64{id};
            const embed_w = try getEmbeddingWeight(cb, config);
            defer cb.free(embed_w);
            const embedded = try cb.embeddingLookup(embed_w, &ids, 1, config.hidden_size);
            const hidden = try maybeScaleTokenEmbeddings(cb, allocator, config, embedded, 1, config.hidden_size);
            const ple_vectors = computePleVectors(cb, allocator, config, &ids, hidden, 1) catch |err| {
                cb.free(hidden);
                return err;
            };
            defer if (ple_vectors) |pv| cb.free(pv);
            var deepseek_v4_decode_context_storage: DecodeContext = undefined;
            const effective_decode_context = deepSeekV4DecodeContextWithInputIds(config, &ids, 1, seq_len, actualQuerySeqLen(seq_len, decode_context), decode_context, &deepseek_v4_decode_context_storage);
            break :hidden try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden, 1, seq_len, effective_decode_context, ple_vectors);
        },
        .tensor => |token| hidden: {
            const embed_w = try getEmbeddingWeight(cb, config);
            defer cb.free(embed_w);
            const hidden = (try lookupScaledTokenEmbeddingsTensor(cb, allocator, config, embed_w, token, 1, config.hidden_size)) orelse return null;
            const ple_vectors = computePleVectorsFromTokenTensor(cb, allocator, config, token, hidden, 1) catch |err| {
                cb.free(hidden);
                return err;
            };
            defer if (ple_vectors) |pv| cb.free(pv);
            break :hidden try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden, 1, seq_len, decode_context, ple_vectors);
        },
    };
    defer cb.free(hidden_result.hidden);
    if (fused_head and fusedGreedyHeadEnabled()) {
        if (try tryGreedyLastTokenTensorFastPathFromFinalHidden(cb, config, hidden_result)) |token| return token;
    }
    const lm_w = try getLmHeadWeight(cb, config);
    defer cb.free(lm_w);
    const logits = try cb.linearNoBias(hidden_result.hidden, lm_w, hidden_result.total_rows, config.hidden_size, config.vocab_size);
    defer cb.free(logits);
    return cb.argmaxTokenTensor(logits, config.vocab_size, config.suppressTokenIds());
}

/// `ANTFLY_GPT_FUSED_GREEDY_HEAD=0` keeps a greedy step's head and argmax
/// apart (`forwardGreedyTokenTensor`).
fn fusedGreedyHeadEnabled() bool {
    if (comptime is_freestanding) return true;
    return platform.env.getenvBoolDefault("ANTFLY_GPT_FUSED_GREEDY_HEAD", true);
}

pub fn forwardGreedyLastTokenTensorOnlyFromTokenTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_token: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    resolved_input_owner: ?*?CT,
) !?CT {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    if (batch != 1 or query_seq_len != 1 or total != 1) return null;

    if (resolved_input_owner) |owner| {
        if (owner.* != input_token) return error.InvalidTensorShape;
    }
    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = (try lookupScaledTokenEmbeddingsTensor(cb, allocator, config, embed_w, input_token, total, hidden_size)) orelse return null;

    const ple_vectors = computePleVectorsFromTokenTensor(cb, allocator, config, input_token, hidden, total) catch |err| {
        cb.free(hidden);
        return err;
    };
    defer if (ple_vectors) |pv| cb.free(pv);

    // The CUDA caller has resolved the scalar. Both gathers that read its
    // device copy have been queued on the same stream as the following graph.
    if (resolved_input_owner) |owner| {
        owner.* = null;
        cb.free(input_token);
    }

    return try forwardGreedyLastTokenTensorOnlyFromEmbeddings(cb, allocator, config, hidden, batch, seq_len, decode_context, ple_vectors);
}

pub fn forwardFromEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) ![]f32 {
    const logits_result = try forwardLogitsTensorFromEmbeddings(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors);
    const logits = logits_result.logits;
    defer cb.free(logits);
    const result = try cb.toFloat32(logits, allocator);
    applyFinalLogitSoftcap(config, result);
    maybeDebugTopLogits(result, config.vocab_size);
    return result;
}

pub fn forwardGreedyLastTokenFromEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !usize {
    const result = try forwardGreedyLastTokenTensorFromEmbeddings(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors);
    defer if (result.token_tensor) |token_tensor| cb.free(token_tensor);
    return result.token_id;
}

pub fn forwardGreedyLastTokenFromPositionedEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !usize {
    const result = try forwardGreedyLastTokenTensorFromPositionedEmbeddings(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors);
    defer if (result.token_tensor) |token_tensor| cb.free(token_tensor);
    return result.token_id;
}

pub fn forwardGreedyLastTokenFromPositionedEmbeddingsWithLayer0AttnNormAndFusedQkv(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    layer0_attn_norm: CT,
    layer0_fused_qkv: CT,
    layer0_attn_out_proj_linear_slot: usize,
    layer0_ffn_norm_slot: usize,
    layer0_mlp_fc1_slot: usize,
    layer0_mlp_fc2_slot: usize,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !usize {
    const result = try forwardGreedyLastTokenTensorFromPositionedEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        .{
            .attn_norm = layer0_attn_norm,
            .fused_qkv = layer0_fused_qkv,
            .attn_out_proj_linear_slots = .{ layer0_attn_out_proj_linear_slot, null },
            .ffn_norm_slots = .{ layer0_ffn_norm_slot, null },
            .mlp_fc1_slots = .{ layer0_mlp_fc1_slot, null },
            .mlp_fc2_slots = .{ layer0_mlp_fc2_slot, null },
        },
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    defer if (result.token_tensor) |token_tensor| cb.free(token_tensor);
    return result.token_id;
}

pub fn forwardGreedyLastTokenFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !usize {
    const result = try forwardGreedyLastTokenTensorFromEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    defer if (result.token_tensor) |token_tensor| cb.free(token_tensor);
    return result.token_id;
}

pub fn forwardGreedyLastTokenFromPositionedEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !usize {
    const result = try forwardGreedyLastTokenTensorFromPositionedEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    defer if (result.token_tensor) |token_tensor| cb.free(token_tensor);
    return result.token_id;
}

/// Last-logits consumers require one vocabulary row even when their hidden
/// producer also publishes the complete prompt. Borrow the last hidden view,
/// project once, and transfer ownership of that one host result to the caller.
/// Scheduled padded batches need one vocabulary row per item, at its actual
/// query end, rather than the padding end. The existing layer stack and head
/// math are unchanged. The caller admits this only when its gather plus head
/// fits inside the previous all-row vocabulary envelope.
pub fn forwardBatchLastLogits(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    query_lengths: []const usize,
    padded_rows: usize,
    decode: *const DecodeContext,
) ![]f32 {
    if (query_lengths.len == 0 or padded_rows == 0) return error.InvalidShape;
    for (query_lengths) |length| if (length == 0 or length > padded_rows) return error.InvalidShape;
    const compact = (try cb.allocUninitF32Shape(&.{ @intCast(query_lengths.len), @intCast(config.hidden_size) })) orelse return error.UnsupportedShape;
    defer cb.free(compact);
    const hidden = try forwardHiddenTensorWithCudaReplay(cb, allocator, config, input_ids, query_lengths.len, padded_rows, decode, "gpt.batch_last_logits");
    defer cb.free(hidden);
    for (query_lengths, 0..) |length, item| {
        if (!try cb.copyRows2D(allocator, compact, item, hidden, item * padded_rows + length - 1, 1, config.hidden_size)) return error.UnsupportedShape;
    }
    const weight = try getLmHeadWeight(cb, config);
    defer cb.free(weight);
    const projected = try cb.linearNoBias(compact, weight, query_lengths.len, config.hidden_size, config.vocab_size);
    defer cb.free(projected);
    const result = try cb.toFloat32(projected, allocator);
    applyFinalLogitSoftcap(config, result);
    return result;
}

fn projectLastHiddenLogits(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, hidden_result: HiddenTensorResult) ![]f32 {
    if (hidden_result.total_rows == 0) return error.InvalidShape;
    const last = if (hidden_result.total_rows == 1) hidden_result.hidden else try cb.sliceRows2D(allocator, hidden_result.hidden, hidden_result.total_rows - 1, 1, config.hidden_size);
    defer if (last != hidden_result.hidden) cb.free(last);
    const lm_w = try getLmHeadWeight(cb, config);
    defer cb.free(lm_w);
    const logits = try cb.linearNoBias(last, lm_w, 1, config.hidden_size, config.vocab_size);
    defer cb.free(logits);
    try maybeDebugTensor(cb, allocator, "lm_head", logits);
    const result = try cb.toFloat32(logits, allocator);
    applyFinalLogitSoftcap(config, result);
    maybeDebugTopLogits(result, config.vocab_size);
    return result;
}

pub fn forwardLastLogitsFromPositionedEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) ![]f32 {
    const hidden_result = try forwardFinalHiddenTensorFromPositionedEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    const hidden = hidden_result.hidden;
    defer cb.free(hidden);

    return projectLastHiddenLogits(cb, allocator, config, hidden_result);
}

pub fn forwardLastLogitsFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) ![]f32 {
    const hidden_result = try forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    const hidden = hidden_result.hidden;
    defer cb.free(hidden);

    return projectLastHiddenLogits(cb, allocator, config, hidden_result);
}

pub fn forwardLastLogitsLastRowTensorFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !CT {
    const hidden_result = try forwardPrefillHiddenFromEmbeddingsWithLayer0Overrides(cb, allocator, config, hidden_input, overrides, batch, seq_len, decode_context, ple_vectors);
    const hidden = hidden_result.hidden;
    defer cb.free(hidden);

    const last_hidden = if (hidden_result.total_rows == 1)
        hidden
    else
        try cb.sliceRows2D(allocator, hidden, hidden_result.total_rows - 1, 1, config.hidden_size);
    defer if (last_hidden != hidden) cb.free(last_hidden);

    const lm_w = try getLmHeadWeight(cb, config);
    defer cb.free(lm_w);

    return cb.linearNoBias(last_hidden, lm_w, 1, config.hidden_size, config.vocab_size);
}

/// Shared normalized hidden producer for last-row logits and greedy consumers.
/// Pruning, precision, position and KV publication policies remain identical.
pub fn forwardPrefillHiddenFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !HiddenTensorResult {
    const can_prune = switch (cb.kind()) {
        .native => nativeSharedKvPrefillEnabled(config) and layer0DecoderOverridesEmpty(overrides),
        .cuda => getenvBool("ANTFLY_INFERENCE_CUDA_MULTIMODAL_SHARED_KV_PREFILL") or
            @import("../ops/cuda/cuda_compute.zig").CudaCompute.nativePrefillPolicySelected(cb) or
            (@import("../ops/cuda/cuda_compute.zig").CudaCompute.gemma4SharedKvPrefillEnabled(cb) and
                platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_E4B_PREPARED_SHARED_KV_PREFILL", true) and
                preparedSharedKvPrefillEligible(config, overrides, batch, seq_len, decode_context)),
        else => false,
    };
    const output: SharedKvPrefillOutput = if (batch == 1 and can_prune and !disableSharedKvDebug() and
        decode_context != null and
        decode_context.?.query_sequence_len > 1 and decode_context.?.query_sequence_len <= seq_len and decode_context.?.total_sequence_len == seq_len and
        sharedKvPrefillBoundaryForBackend(cb, config, decode_context.?.*) != null)
        .last
    else
        .all;
    if (output == .last) std.log.info("multimodal_shared_kv_prefill backend={s} rows={d} donor_layers={d}", .{
        @tagName(cb.kind()), seq_len, config.num_hidden_layers - config.num_kv_shared_layers,
    });
    return forwardFinalHiddenWithSharedKvOutput(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        null,
        null,
        output,
    );
}

pub fn forwardLastLogitsLastRowFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) ![]f32 {
    const logits = try forwardLastLogitsLastRowTensorFromEmbeddingsWithLayer0Overrides(cb, allocator, config, hidden_input, overrides, batch, seq_len, decode_context, ple_vectors);
    defer cb.free(logits);
    try maybeDebugTensor(cb, allocator, "lm_head", logits);

    const result = try cb.toFloat32(logits, allocator);
    applyFinalLogitSoftcap(config, result);
    maybeDebugTopLogits(result, config.vocab_size);
    if (config.hasQwen35VisionArchitectureContract() and decode_context != null and
        decode_context.?.attention_mode == .paged_prefill and
        platform.env.getenvBool("ANTFLY_METAL_STAGE_TIMING_LOG_FRAMES"))
        std.debug.print("LIGHTONOCR3 profile_prefill_items={d} profile_prefill_query_tokens={d}\n", .{ batch, seq_len });
    return result;
}

pub fn forwardFinalHiddenLastRowFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !CT {
    const hidden_result = try forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    if (hidden_result.total_rows != 1) {
        cb.free(hidden_result.hidden);
        return error.InvalidTensorShape;
    }
    return hidden_result.hidden;
}

pub fn forwardFinalHiddenLastRowFromPositionedEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !CT {
    const hidden_result = try forwardFinalHiddenTensorFromPositionedEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    if (hidden_result.total_rows != 1) {
        cb.free(hidden_result.hidden);
        return error.InvalidTensorShape;
    }
    return hidden_result.hidden;
}

pub fn applyFinalLogitSoftcapInPlace(config: Config, logits: []f32) void {
    applyFinalLogitSoftcap(config, logits);
}

pub fn canUseFastGreedyArgmaxForConfig(config: Config) bool {
    if (config.final_logit_softcapping <= 0.0) return true;
    // Gemma's final softcap is monotonic for normal logits, so the greedy argmax
    // can stay on device. Keep non-Gemma configs conservative because extreme
    // saturation can collapse distinct logits into ties.
    return config.family == .gemma;
}

fn forwardGreedyLastTokenTensorFromEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !GreedyDeviceTokenResult {
    var capture_final_hidden = false;
    var final_hidden_input = hidden_input;
    var final_ple_vectors = ple_vectors;
    var prepared_final_hidden_input = false;
    var prepared_ple_vectors = false;
    const original_hidden_input = hidden_input;
    var owns_original_hidden_input = true;
    const graph_replay_required = cudaDecodeGraphReplayRequired() and
        cudaCaptureFinalHiddenProbeEnabled(cb, batch, seq_len, decode_context);
    const capture_greedy_token = cudaCaptureGreedyTokenProbeEnabled(cb, batch, seq_len, decode_context);
    const graph_replay_label = if (capture_greedy_token) "gpt.greedy_token_decode" else "gpt.final_hidden_decode";
    errdefer if (capture_final_hidden) cb.debugCudaGraphCaptureEnd(false) catch {};
    errdefer if (prepared_final_hidden_input) cb.free(final_hidden_input);
    errdefer if (prepared_ple_vectors) cb.free(final_ple_vectors.?);
    errdefer if (owns_original_hidden_input) cb.free(original_hidden_input);
    if (cudaCaptureFinalHiddenProbeEnabled(cb, batch, seq_len, decode_context)) {
        const replay_kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
        const prepared_replay_input = if (capture_greedy_token)
            try cb.debugCudaGraphPrepareGreedyTokenReplayInput(graph_replay_label, hidden_input, replay_kv_seq_len)
        else
            try cb.debugCudaGraphPrepareFinalHiddenReplayInput(graph_replay_label, hidden_input, replay_kv_seq_len);
        if (prepared_replay_input) |prepared| {
            final_hidden_input = prepared;
            prepared_final_hidden_input = true;
            var replay_inputs_ready = true;
            if (ple_vectors) |ple| {
                if (try cb.debugCudaGraphPrepareFinalHiddenReplayAuxInput(ple)) |prepared_ple| {
                    final_ple_vectors = prepared_ple;
                    prepared_ple_vectors = true;
                } else {
                    if (graph_replay_required) return error.CudaGraphReplayRequired;
                    replay_inputs_ready = false;
                }
            }
            if (!replay_inputs_ready) {
                cb.free(final_hidden_input);
                prepared_final_hidden_input = false;
                final_hidden_input = original_hidden_input;
            }
        } else if (graph_replay_required) {
            return error.CudaGraphReplayRequired;
        }

        if (prepared_final_hidden_input) {
            const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
            const position_offset = positionOffset(seq_len, query_seq_len, decode_context);
            const kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
            const total_sequence_len = if (decode_context) |dc| dc.total_sequence_len else seq_len;
            const kv_position_offset = if (decode_context) |dc| dc.kv_position_offset else 0;
            const decode_scalars_ready = try cb.debugCudaGraphPrepareDecodeScalars(position_offset, position_offset, kv_seq_len, total_sequence_len, kv_position_offset);
            if (!decode_scalars_ready and graph_replay_required) return error.CudaGraphReplayRequired;
            if (try cb.debugCudaGraphReplayFinalHidden(final_hidden_input)) |replayed| {
                cb.free(final_hidden_input);
                prepared_final_hidden_input = false;
                if (prepared_ple_vectors) {
                    cb.free(final_ple_vectors.?);
                    prepared_ple_vectors = false;
                    final_ple_vectors = ple_vectors;
                }
                if (owns_original_hidden_input) {
                    cb.free(original_hidden_input);
                    owns_original_hidden_input = false;
                }
                if (capture_greedy_token) {
                    return greedyResultFromTokenTensor(cb, allocator, replayed);
                }
                return forwardGreedyLastTokenTensorFromFinalHidden(cb, allocator, config, .{
                    .hidden = replayed,
                    .total_rows = batch * query_seq_len,
                });
            }
            capture_final_hidden = try cb.debugCudaGraphCaptureBegin(graph_replay_label);
            if (capture_final_hidden) try cb.debugCudaTraceTensor("gpt.capture_input", final_hidden_input);
            if (capture_final_hidden) {
                try cb.debugCudaGraphRegisterFinalHiddenReplayInput(final_hidden_input);
                if (final_ple_vectors) |ple| try cb.debugCudaGraphRegisterFinalHiddenReplayAuxInput(ple);
            }
        }
    }
    if (!prepared_final_hidden_input) owns_original_hidden_input = false;
    prepared_final_hidden_input = false;
    const hidden_result = hidden_result_blk: {
        break :hidden_result_blk forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, final_hidden_input, batch, seq_len, decode_context, final_ple_vectors) catch |err| {
            if (capture_final_hidden) {
                cb.debugCudaGraphCaptureEnd(false) catch {};
                capture_final_hidden = false;
            }
            if (graph_replay_required) return err;
            if (prepared_ple_vectors) {
                cb.free(final_ple_vectors.?);
                prepared_ple_vectors = false;
                final_ple_vectors = ple_vectors;
            }
            if (owns_original_hidden_input) {
                const fallback_input = original_hidden_input;
                owns_original_hidden_input = false;
                break :hidden_result_blk try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, fallback_input, batch, seq_len, decode_context, ple_vectors);
            }
            return err;
        };
    };
    if (prepared_ple_vectors) {
        cb.free(final_ple_vectors.?);
        prepared_ple_vectors = false;
        final_ple_vectors = ple_vectors;
    }
    if (owns_original_hidden_input and !capture_final_hidden) {
        cb.free(original_hidden_input);
        owns_original_hidden_input = false;
    }
    var captured_hidden_owned = true;
    errdefer if (captured_hidden_owned) cb.free(hidden_result.hidden);
    if (capture_final_hidden) {
        if (capture_greedy_token) {
            if (try tryGreedyLastTokenTensorFastPathFromFinalHidden(cb, config, hidden_result)) |token| {
                var token_owned = true;
                errdefer if (token_owned) cb.free(token);
                try cb.debugCudaGraphRegisterFinalHiddenReplayBoundary(final_hidden_input, token);
                try cb.debugCudaGraphCaptureEnd(true);
                capture_final_hidden = false;
                cb.free(hidden_result.hidden);
                captured_hidden_owned = false;
                if (owns_original_hidden_input) {
                    cb.free(original_hidden_input);
                    owns_original_hidden_input = false;
                }
                token_owned = false;
                return greedyResultFromTokenTensor(cb, allocator, token);
            }
            try cb.debugCudaGraphCaptureEnd(false);
            capture_final_hidden = false;
            cb.free(hidden_result.hidden);
            captured_hidden_owned = false;
            if (greedyCaptureAbortAction(graph_replay_required) == .fail_required) return error.CudaGraphReplayRequired;

            const fallback_input = original_hidden_input;
            owns_original_hidden_input = false;
            const fallback_hidden_result = try forwardFinalHiddenTensorFromEmbeddings(
                cb,
                allocator,
                config,
                fallback_input,
                batch,
                seq_len,
                decode_context,
                ple_vectors,
            );
            return forwardGreedyLastTokenTensorFromFinalHidden(cb, allocator, config, fallback_hidden_result);
        }
        try cb.debugCudaGraphRegisterFinalHiddenReplayBoundary(final_hidden_input, hidden_result.hidden);
        try cb.debugCudaGraphCaptureEnd(true);
        capture_final_hidden = false;
    }
    if (owns_original_hidden_input) {
        cb.free(original_hidden_input);
        owns_original_hidden_input = false;
    }
    captured_hidden_owned = false;
    return forwardGreedyLastTokenTensorFromFinalHidden(cb, allocator, config, hidden_result);
}

fn forwardGreedyLastTokenTensorOnlyFromEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !?CT {
    var capture_final_hidden = false;
    var final_hidden_input = hidden_input;
    var final_ple_vectors = ple_vectors;
    var prepared_final_hidden_input = false;
    var prepared_ple_vectors = false;
    const original_hidden_input = hidden_input;
    var owns_original_hidden_input = true;
    const graph_replay_required = cudaDecodeGraphReplayRequired() and
        cudaCaptureFinalHiddenProbeEnabled(cb, batch, seq_len, decode_context);
    const capture_greedy_token = cudaCaptureGreedyTokenProbeEnabled(cb, batch, seq_len, decode_context);
    const graph_replay_label = if (capture_greedy_token) "gpt.greedy_token_decode" else "gpt.final_hidden_decode";
    errdefer if (capture_final_hidden) cb.debugCudaGraphCaptureEnd(false) catch {};
    errdefer if (prepared_final_hidden_input) cb.free(final_hidden_input);
    errdefer if (prepared_ple_vectors) cb.free(final_ple_vectors.?);
    errdefer if (owns_original_hidden_input) cb.free(original_hidden_input);
    if (cudaCaptureFinalHiddenProbeEnabled(cb, batch, seq_len, decode_context)) {
        const replay_kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
        const prepared_replay_input = if (capture_greedy_token)
            try cb.debugCudaGraphPrepareGreedyTokenReplayInput(graph_replay_label, hidden_input, replay_kv_seq_len)
        else
            try cb.debugCudaGraphPrepareFinalHiddenReplayInput(graph_replay_label, hidden_input, replay_kv_seq_len);
        if (prepared_replay_input) |prepared| {
            final_hidden_input = prepared;
            prepared_final_hidden_input = true;
            var replay_inputs_ready = true;
            if (ple_vectors) |ple| {
                if (try cb.debugCudaGraphPrepareFinalHiddenReplayAuxInput(ple)) |prepared_ple| {
                    final_ple_vectors = prepared_ple;
                    prepared_ple_vectors = true;
                } else {
                    if (graph_replay_required) return error.CudaGraphReplayRequired;
                    replay_inputs_ready = false;
                }
            }
            if (!replay_inputs_ready) {
                cb.free(final_hidden_input);
                prepared_final_hidden_input = false;
                final_hidden_input = original_hidden_input;
            }
        } else if (graph_replay_required) {
            return error.CudaGraphReplayRequired;
        }

        if (prepared_final_hidden_input) {
            const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
            const position_offset = positionOffset(seq_len, query_seq_len, decode_context);
            const kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
            const total_sequence_len = if (decode_context) |dc| dc.total_sequence_len else seq_len;
            const kv_position_offset = if (decode_context) |dc| dc.kv_position_offset else 0;
            const decode_scalars_ready = try cb.debugCudaGraphPrepareDecodeScalars(position_offset, position_offset, kv_seq_len, total_sequence_len, kv_position_offset);
            if (!decode_scalars_ready and graph_replay_required) return error.CudaGraphReplayRequired;
            if (try cb.debugCudaGraphReplayFinalHidden(final_hidden_input)) |replayed| {
                cb.free(final_hidden_input);
                prepared_final_hidden_input = false;
                if (prepared_ple_vectors) {
                    cb.free(final_ple_vectors.?);
                    prepared_ple_vectors = false;
                    final_ple_vectors = ple_vectors;
                }
                if (owns_original_hidden_input) {
                    cb.free(original_hidden_input);
                    owns_original_hidden_input = false;
                }
                if (capture_greedy_token) return replayed;
                defer cb.free(replayed);
                return try greedyLastTokenTensorOnlyFromFinalHiddenRetain(cb, config, .{
                    .hidden = replayed,
                    .total_rows = batch * query_seq_len,
                });
            }
            capture_final_hidden = try cb.debugCudaGraphCaptureBegin(graph_replay_label);
            if (capture_final_hidden) try cb.debugCudaTraceTensor("gpt.capture_input", final_hidden_input);
            if (capture_final_hidden) {
                try cb.debugCudaGraphRegisterFinalHiddenReplayInput(final_hidden_input);
                if (final_ple_vectors) |ple| try cb.debugCudaGraphRegisterFinalHiddenReplayAuxInput(ple);
            }
        }
    }
    if (!prepared_final_hidden_input) owns_original_hidden_input = false;
    prepared_final_hidden_input = false;
    const hidden_result = hidden_result_blk: {
        break :hidden_result_blk forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, final_hidden_input, batch, seq_len, decode_context, final_ple_vectors) catch |err| {
            if (capture_final_hidden) {
                cb.debugCudaGraphCaptureEnd(false) catch {};
                capture_final_hidden = false;
            }
            if (graph_replay_required) return err;
            if (prepared_ple_vectors) {
                cb.free(final_ple_vectors.?);
                prepared_ple_vectors = false;
                final_ple_vectors = ple_vectors;
            }
            if (owns_original_hidden_input) {
                const fallback_input = original_hidden_input;
                owns_original_hidden_input = false;
                break :hidden_result_blk try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, fallback_input, batch, seq_len, decode_context, ple_vectors);
            }
            return err;
        };
    };
    if (prepared_ple_vectors) {
        cb.free(final_ple_vectors.?);
        prepared_ple_vectors = false;
        final_ple_vectors = ple_vectors;
    }
    if (owns_original_hidden_input and !capture_final_hidden) {
        cb.free(original_hidden_input);
        owns_original_hidden_input = false;
    }
    var captured_hidden_owned = true;
    errdefer if (captured_hidden_owned) cb.free(hidden_result.hidden);
    if (capture_final_hidden) {
        if (capture_greedy_token) {
            if (try tryGreedyLastTokenTensorFastPathFromFinalHidden(cb, config, hidden_result)) |token| {
                var token_owned = true;
                errdefer if (token_owned) cb.free(token);
                try cb.debugCudaGraphRegisterFinalHiddenReplayBoundary(final_hidden_input, token);
                try cb.debugCudaGraphCaptureEnd(true);
                capture_final_hidden = false;
                cb.free(hidden_result.hidden);
                captured_hidden_owned = false;
                if (owns_original_hidden_input) {
                    cb.free(original_hidden_input);
                    owns_original_hidden_input = false;
                }
                token_owned = false;
                return token;
            }
            try cb.debugCudaGraphCaptureEnd(false);
            capture_final_hidden = false;
            cb.free(hidden_result.hidden);
            captured_hidden_owned = false;
            if (greedyCaptureAbortAction(graph_replay_required) == .fail_required) return error.CudaGraphReplayRequired;

            const fallback_input = original_hidden_input;
            owns_original_hidden_input = false;
            const fallback_hidden_result = try forwardFinalHiddenTensorFromEmbeddings(
                cb,
                allocator,
                config,
                fallback_input,
                batch,
                seq_len,
                decode_context,
                ple_vectors,
            );
            return forwardGreedyLastTokenTensorOnlyFromFinalHidden(cb, config, fallback_hidden_result);
        }
        try cb.debugCudaGraphRegisterFinalHiddenReplayBoundary(final_hidden_input, hidden_result.hidden);
        try cb.debugCudaGraphCaptureEnd(true);
        capture_final_hidden = false;
    }
    if (owns_original_hidden_input) {
        cb.free(original_hidden_input);
        owns_original_hidden_input = false;
    }
    captured_hidden_owned = false;
    return forwardGreedyLastTokenTensorOnlyFromFinalHidden(cb, config, hidden_result);
}

const CudaDecodeGraphReplayMode = enum {
    off,
    auto,
    required,
};

const GreedyCaptureAbortAction = enum {
    retry_eager,
    fail_required,
};

fn greedyCaptureAbortAction(graph_replay_required: bool) GreedyCaptureAbortAction {
    return if (graph_replay_required) .fail_required else .retry_eager;
}

fn cudaDecodeGraphReplayModeFromValue(raw_opt: ?[]const u8) CudaDecodeGraphReplayMode {
    const raw = raw_opt orelse return .off;
    if (std.mem.eql(u8, raw, "off") or std.mem.eql(u8, raw, "0") or std.mem.eql(u8, raw, "false") or std.mem.eql(u8, raw, "no")) return .off;
    if (std.mem.eql(u8, raw, "required") or std.mem.eql(u8, raw, "require") or std.mem.eql(u8, raw, "force")) return .required;
    if (std.mem.eql(u8, raw, "auto") or std.mem.eql(u8, raw, "on") or std.mem.eql(u8, raw, "1") or std.mem.eql(u8, raw, "true") or std.mem.eql(u8, raw, "yes")) return .auto;
    return .required;
}

fn cudaDecodeGraphReplayMode() CudaDecodeGraphReplayMode {
    return cudaDecodeGraphReplayModeFromValue(platform.env.getenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY"));
}

pub fn cudaDecodeGraphReplayRequired() bool {
    return cudaDecodeGraphReplayMode() == .required;
}

/// Automatic request replay must reach the graph-aware forward before an
/// eager fused shortcut. A process preference alone cannot supply bounded KV
/// or exclusive storage for an automatic capture.
pub fn cudaDecodeGraphReplayPrefersGraph(cb: *const ComputeBackend) bool {
    return cudaDecodeGraphReplayRequired() or cb.debugCudaGraphReplayRequested();
}

test "Gemma4 CUDA request replay reaches architecture capture without global flags" {
    try built_architectures.skipUnless(.gpt);
    const Probe = struct {
        fn kind(_: *anyopaque) ops.BackendKind {
            return .cuda;
        }
        fn cpu(_: *anyopaque) ops.BackendKind {
            return .native;
        }
        fn requested(ctx: *anyopaque) bool {
            const active: *const bool = @ptrCast(@alignCast(ctx));
            return active.*;
        }
    };
    var active = true;
    var table = native_compute_mod.vtable_impl;
    table.backendKind = &Probe.kind;
    table.regions.replay.requested = &Probe.requested;
    var cb = ComputeBackend{ .ptr = &active, .vtable = &table };
    const context: DecodeContext = .{ .total_sequence_len = 32, .query_sequence_len = 1, .kv_sequence_len = 32 };
    try std.testing.expect(cb.debugCudaGraphReplayRequested());
    try std.testing.expect(cudaDecodeGraphReplayPrefersGraph(&cb));
    try std.testing.expect(cudaCaptureFinalHiddenProbeEnabled(&cb, 1, 32, &context));
    try std.testing.expect(cudaCaptureGreedyTokenProbeEnabled(&cb, 1, 32, &context));
    try std.testing.expect(!cudaCaptureFinalHiddenProbeEnabled(&cb, 2, 32, &context));
    var prefill = context;
    prefill.query_sequence_len = 2;
    try std.testing.expect(!cudaCaptureFinalHiddenProbeEnabled(&cb, 1, 32, &prefill));
    cb.execution_owner = 7;
    try std.testing.expect(!cb.debugCudaGraphReplayRequested());
    try std.testing.expectEqual(cudaDecodeGraphReplayRequired(), cudaDecodeGraphReplayPrefersGraph(&cb));
    cb.execution_owner = 0;
    active = false;
    try std.testing.expectEqual(cudaDecodeGraphReplayRequired(), cudaDecodeGraphReplayPrefersGraph(&cb));
    table.regions.replay.requested = null;
    try std.testing.expect(!cb.debugCudaGraphReplayRequested());
    table.regions.replay.requested = &Probe.requested;
    table.backendKind = &Probe.cpu;
    active = true;
    try std.testing.expect(!cb.debugCudaGraphReplayRequested());
    try std.testing.expect(!cudaCaptureFinalHiddenProbeEnabled(&cb, 1, 32, &context));
}

test "cuda decode graph replay mode parsing requires replay for unknown values" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(CudaDecodeGraphReplayMode.off, cudaDecodeGraphReplayModeFromValue(null));
    try std.testing.expectEqual(CudaDecodeGraphReplayMode.required, cudaDecodeGraphReplayModeFromValue("unknown"));
    try std.testing.expectEqual(CudaDecodeGraphReplayMode.required, cudaDecodeGraphReplayModeFromValue(""));
    try std.testing.expectEqual(CudaDecodeGraphReplayMode.auto, cudaDecodeGraphReplayModeFromValue("auto"));
    try std.testing.expectEqual(CudaDecodeGraphReplayMode.required, cudaDecodeGraphReplayModeFromValue("required"));
    try std.testing.expectEqual(CudaDecodeGraphReplayMode.required, cudaDecodeGraphReplayModeFromValue("force"));
}

test "null greedy capture retries eagerly unless replay is required" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(GreedyCaptureAbortAction.retry_eager, greedyCaptureAbortAction(false));
    try std.testing.expectEqual(GreedyCaptureAbortAction.fail_required, greedyCaptureAbortAction(true));
}

fn cudaCaptureFinalHiddenProbeEnabled(
    cb: *const ComputeBackend,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) bool {
    if (!platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_CAPTURE_FINAL_HIDDEN", false) and
        !cudaDecodeGraphReplayPrefersGraph(cb)) return false;
    if (cb.kind() != .cuda) return false;
    if (batch != 1) return false;
    return actualQuerySeqLen(seq_len, decode_context) == 1;
}

fn cudaCaptureGreedyTokenProbeEnabled(
    cb: *const ComputeBackend,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) bool {
    if (!cudaCaptureFinalHiddenProbeEnabled(cb, batch, seq_len, decode_context)) return false;
    return platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_CAPTURE_GREEDY_TOKEN", false) or
        cudaDecodeGraphReplayPrefersGraph(cb);
}

fn forwardGreedyLastTokenTensorFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !GreedyDeviceTokenResult {
    const hidden_result = try forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    return forwardGreedyLastTokenTensorFromFinalHidden(cb, allocator, config, hidden_result);
}

fn forwardGreedyLastTokenTensorFromPositionedEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !GreedyDeviceTokenResult {
    const hidden_result = try forwardFinalHiddenTensorFromPositionedEmbeddings(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors);
    return forwardGreedyLastTokenTensorFromFinalHidden(cb, allocator, config, hidden_result);
}

fn forwardGreedyLastTokenTensorFromPositionedEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !GreedyDeviceTokenResult {
    const hidden_result = try forwardFinalHiddenTensorFromPositionedEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
    return forwardGreedyLastTokenTensorFromFinalHidden(cb, allocator, config, hidden_result);
}

fn forwardGreedyLastTokenTensorFromFinalHidden(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_result: HiddenTensorResult,
) !GreedyDeviceTokenResult {
    const hidden = hidden_result.hidden;
    defer cb.free(hidden);
    return greedyLastTokenTensorFromFinalHiddenRetain(cb, allocator, config, hidden_result);
}

fn forwardGreedyLastTokenTensorOnlyFromFinalHidden(
    cb: *const ComputeBackend,
    config: Config,
    hidden_result: HiddenTensorResult,
) !?CT {
    const hidden = hidden_result.hidden;
    defer cb.free(hidden);
    return greedyLastTokenTensorOnlyFromFinalHiddenRetain(cb, config, hidden_result);
}

/// Borrows POST-final-normalization hidden values; any returned token tensor is owned.
pub fn greedyLastTokenTensorFromFinalHiddenRetain(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_result: HiddenTensorResult,
) !GreedyDeviceTokenResult {
    if (hidden_result.total_rows == 0) return error.InvalidShape;
    const hidden = if (hidden_result.total_rows == 1) hidden_result.hidden else try cb.sliceRows2D(allocator, hidden_result.hidden, hidden_result.total_rows - 1, 1, config.hidden_size);
    defer if (hidden != hidden_result.hidden) cb.free(hidden);
    if (try tryGreedyLastTokenTensorFastPathFromFinalHidden(cb, config, .{ .hidden = hidden, .total_rows = 1 })) |token| {
        return greedyResultFromTokenTensor(cb, allocator, token);
    }

    const lm_w = try getLmHeadWeight(cb, config);
    defer cb.free(lm_w);

    const logits = try cb.linearNoBias(hidden, lm_w, 1, config.hidden_size, config.vocab_size);
    defer cb.free(logits);
    try maybeDebugTensor(cb, allocator, "lm_head", logits);

    if (canUseFastGreedyArgmaxForConfig(config)) {
        const suppress_token_ids = config.suppressTokenIds();
        if (suppress_token_ids.len > 0) {
            if (try cb.argmaxLastRowSuppressTensor(logits, 1, config.vocab_size, suppress_token_ids)) |token_tensor| {
                return greedyResultFromTokenTensor(cb, allocator, token_tensor);
            }
        } else if (try cb.argmaxLastRow(logits, 1, config.vocab_size)) |token_id| {
            return .{ .token_id = @intCast(token_id) };
        }
    }

    const result = try cb.toFloat32(logits, allocator);
    defer allocator.free(result);
    applyFinalLogitSoftcap(config, result);
    return .{ .token_id = activations.argmaxSuppressedInPlace(result, config.suppressTokenIds()) };
}

fn greedyLastTokenTensorOnlyFromFinalHiddenRetain(
    cb: *const ComputeBackend,
    config: Config,
    hidden_result: HiddenTensorResult,
) !?CT {
    const hidden = hidden_result.hidden;
    if (try tryGreedyLastTokenTensorFastPathFromFinalHidden(cb, config, hidden_result)) |token| {
        return token;
    }

    if (!canUseFastGreedyArgmaxForConfig(config)) return null;
    const lm_w = try getLmHeadWeight(cb, config);
    defer cb.free(lm_w);

    const logits = try cb.linearNoBias(hidden, lm_w, hidden_result.total_rows, config.hidden_size, config.vocab_size);
    defer cb.free(logits);

    const suppress_token_ids = config.suppressTokenIds();
    return try cb.argmaxLastRowSuppressTensor(logits, hidden_result.total_rows, config.vocab_size, suppress_token_ids);
}

fn tryGreedyLastTokenTensorFastPathFromFinalHidden(
    cb: *const ComputeBackend,
    config: Config,
    hidden_result: HiddenTensorResult,
) !?CT {
    if (!canUseFastGreedyArgmaxForConfig(config)) return null;

    const hidden = hidden_result.hidden;
    const lm_w = try getLmHeadWeight(cb, config);
    defer cb.free(lm_w);

    const suppress_token_ids = config.suppressTokenIds();
    if (suppress_token_ids.len == 0) {
        if (try cb.linearNoBiasArgmaxLastRowTensor(hidden, lm_w, hidden_result.total_rows, config.hidden_size, config.vocab_size)) |token| {
            return token;
        }
    } else {
        if (try cb.linearNoBiasArgmaxLastRowSuppressTensor(hidden, lm_w, hidden_result.total_rows, config.hidden_size, config.vocab_size, suppress_token_ids)) |token| {
            return token;
        }
    }

    return null;
}

pub fn resolveGreedyDeviceTokenTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    token: CT,
) !usize {
    if (try cb.exportTensorData(token, allocator)) |exported| {
        defer switch (exported.payload) {
            .bytes => |bytes| allocator.free(bytes),
            .quantized_f32 => |storage| {
                allocator.free(storage.raw_bytes);
                allocator.free(storage.shape);
            },
        };
        switch (exported.payload) {
            .bytes => |bytes| {
                if (exported.dtype == .i32 and bytes.len == @sizeOf(i32)) {
                    const token_id = std.mem.readInt(i32, bytes[0..@sizeOf(i32)], .little);
                    if (token_id < 0) return error.InvalidTensorShape;
                    return @intCast(token_id);
                }
            },
            .quantized_f32 => {},
        }
    }
    const ids = try cb.toFloat32(token, allocator);
    defer allocator.free(ids);
    if (ids.len != 1 or ids[0] < 0) return error.InvalidTensorShape;
    return @intFromFloat(ids[0]);
}

fn greedyResultFromTokenTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    token: CT,
) !GreedyDeviceTokenResult {
    errdefer cb.free(token);
    return .{
        .token_id = try resolveGreedyDeviceTokenTensor(cb, allocator, token),
        .token_tensor = token,
    };
}

fn forwardLogitsTensorFromEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !LogitsTensorResult {
    const hidden_result = try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors);
    const hidden = hidden_result.hidden;
    errdefer cb.free(hidden);

    // 5. LM head: project to vocab
    const lm_w = try getLmHeadWeight(cb, config);
    defer cb.free(lm_w);
    const logits = try cb.linearNoBias(hidden, lm_w, hidden_result.total_rows, config.hidden_size, config.vocab_size);
    cb.free(hidden);
    try maybeDebugTensor(cb, allocator, "lm_head", logits);
    return .{
        .logits = logits,
        .total_rows = hidden_result.total_rows,
    };
}

fn forwardFinalHiddenTensorFromEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !HiddenTensorResult {
    return forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        .{},
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
}

fn forwardFinalHiddenTensorFromEmbeddingsWithReplayLabel(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    replay_label: []const u8,
) !HiddenTensorResult {
    // Recurrent history needs capture-aware argument patching and lifetime
    // tracking, so a linear-attention model declines the capture until that
    // is qualified.
    if ((config.family == .qwen3_5 and config.qwen35_has_linear_attention) or
        !cudaCaptureFinalHiddenProbeEnabled(cb, batch, seq_len, decode_context))
    {
        return forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors);
    }

    var capture_final_hidden = false;
    var final_hidden_input = hidden_input;
    var final_ple_vectors = ple_vectors;
    var prepared_final_hidden_input = false;
    var prepared_ple_vectors = false;
    const original_hidden_input = hidden_input;
    var owns_original_hidden_input = true;
    errdefer if (capture_final_hidden) cb.debugCudaGraphCaptureEnd(false) catch {};
    errdefer if (prepared_final_hidden_input) cb.free(final_hidden_input);
    errdefer if (prepared_ple_vectors) cb.free(final_ple_vectors.?);
    errdefer if (owns_original_hidden_input) cb.free(original_hidden_input);
    const replay_kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
    if (try cb.debugCudaGraphPrepareFinalHiddenReplayInput(replay_label, hidden_input, replay_kv_seq_len)) |prepared| {
        final_hidden_input = prepared;
        prepared_final_hidden_input = true;
        var replay_inputs_ready = true;
        if (ple_vectors) |ple| {
            if (try cb.debugCudaGraphPrepareFinalHiddenReplayAuxInput(ple)) |prepared_ple| {
                final_ple_vectors = prepared_ple;
                prepared_ple_vectors = true;
            } else {
                replay_inputs_ready = false;
            }
        }
        if (!replay_inputs_ready) {
            cb.free(final_hidden_input);
            prepared_final_hidden_input = false;
            final_hidden_input = original_hidden_input;
        }
    }

    if (prepared_final_hidden_input) {
        const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
        const position_offset = positionOffset(seq_len, query_seq_len, decode_context);
        const kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
        const total_sequence_len = if (decode_context) |dc| dc.total_sequence_len else seq_len;
        const kv_position_offset = if (decode_context) |dc| dc.kv_position_offset else 0;
        _ = try cb.debugCudaGraphPrepareDecodeScalars(position_offset, position_offset, kv_seq_len, total_sequence_len, kv_position_offset);
        if (try cb.debugCudaGraphReplayFinalHidden(final_hidden_input)) |replayed| {
            cb.free(final_hidden_input);
            prepared_final_hidden_input = false;
            if (prepared_ple_vectors) {
                cb.free(final_ple_vectors.?);
                prepared_ple_vectors = false;
                final_ple_vectors = ple_vectors;
            }
            cb.free(original_hidden_input);
            owns_original_hidden_input = false;
            return .{
                .hidden = replayed,
                .total_rows = batch * query_seq_len,
            };
        }
        capture_final_hidden = try cb.debugCudaGraphCaptureBegin(replay_label);
        if (capture_final_hidden) try cb.debugCudaTraceTensor("gpt.raw_capture_input", final_hidden_input);
        if (capture_final_hidden) {
            try cb.debugCudaGraphRegisterFinalHiddenReplayInput(final_hidden_input);
            if (final_ple_vectors) |ple| try cb.debugCudaGraphRegisterFinalHiddenReplayAuxInput(ple);
        }
    }
    if (!prepared_final_hidden_input) owns_original_hidden_input = false;
    prepared_final_hidden_input = false;
    const hidden_result = hidden_result_blk: {
        break :hidden_result_blk forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, final_hidden_input, batch, seq_len, decode_context, final_ple_vectors) catch |err| {
            if (capture_final_hidden) {
                cb.debugCudaGraphCaptureEnd(false) catch {};
                capture_final_hidden = false;
            }
            if (prepared_ple_vectors) {
                cb.free(final_ple_vectors.?);
                prepared_ple_vectors = false;
                final_ple_vectors = ple_vectors;
            }
            if (owns_original_hidden_input) {
                const fallback_input = original_hidden_input;
                owns_original_hidden_input = false;
                break :hidden_result_blk try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, fallback_input, batch, seq_len, decode_context, ple_vectors);
            }
            return err;
        };
    };
    if (prepared_ple_vectors) {
        cb.free(final_ple_vectors.?);
        prepared_ple_vectors = false;
        final_ple_vectors = ple_vectors;
    }
    if (owns_original_hidden_input) {
        cb.free(original_hidden_input);
        owns_original_hidden_input = false;
    }
    errdefer cb.free(hidden_result.hidden);
    if (capture_final_hidden) {
        try cb.debugCudaGraphRegisterFinalHiddenReplayBoundary(final_hidden_input, hidden_result.hidden);
        try cb.debugCudaGraphCaptureEnd(true);
        capture_final_hidden = false;
    }
    return hidden_result;
}

fn forwardFinalHiddenTensorFromEmbeddingsWithReplayLabelDiscard(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    replay_label: []const u8,
) !void {
    if (!cudaCaptureFinalHiddenProbeEnabled(cb, batch, seq_len, decode_context)) {
        const hidden_result = try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors);
        cb.free(hidden_result.hidden);
        return;
    }

    var capture_final_hidden = false;
    var final_hidden_input = hidden_input;
    var final_ple_vectors = ple_vectors;
    var prepared_final_hidden_input = false;
    var prepared_ple_vectors = false;
    const original_hidden_input = hidden_input;
    var owns_original_hidden_input = true;
    errdefer if (capture_final_hidden) cb.debugCudaGraphCaptureEnd(false) catch {};
    errdefer if (prepared_final_hidden_input) cb.free(final_hidden_input);
    errdefer if (prepared_ple_vectors) cb.free(final_ple_vectors.?);
    errdefer if (owns_original_hidden_input) cb.free(original_hidden_input);
    const replay_kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
    if (try cb.debugCudaGraphPrepareFinalHiddenReplayInput(replay_label, hidden_input, replay_kv_seq_len)) |prepared| {
        final_hidden_input = prepared;
        prepared_final_hidden_input = true;
        var replay_inputs_ready = true;
        if (ple_vectors) |ple| {
            if (try cb.debugCudaGraphPrepareFinalHiddenReplayAuxInput(ple)) |prepared_ple| {
                final_ple_vectors = prepared_ple;
                prepared_ple_vectors = true;
            } else {
                replay_inputs_ready = false;
            }
        }
        if (!replay_inputs_ready) {
            cb.free(final_hidden_input);
            prepared_final_hidden_input = false;
            final_hidden_input = original_hidden_input;
        }
    }

    if (prepared_final_hidden_input) {
        const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
        const position_offset = positionOffset(seq_len, query_seq_len, decode_context);
        const kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
        const total_sequence_len = if (decode_context) |dc| dc.total_sequence_len else seq_len;
        const kv_position_offset = if (decode_context) |dc| dc.kv_position_offset else 0;
        _ = try cb.debugCudaGraphPrepareDecodeScalars(position_offset, position_offset, kv_seq_len, total_sequence_len, kv_position_offset);
        if (try cb.debugCudaGraphReplayFinalHiddenDiscard(final_hidden_input)) {
            cb.free(final_hidden_input);
            prepared_final_hidden_input = false;
            if (prepared_ple_vectors) {
                cb.free(final_ple_vectors.?);
                prepared_ple_vectors = false;
                final_ple_vectors = ple_vectors;
            }
            cb.free(original_hidden_input);
            owns_original_hidden_input = false;
            return;
        }
        capture_final_hidden = try cb.debugCudaGraphCaptureBegin(replay_label);
        if (capture_final_hidden) try cb.debugCudaTraceTensor("gpt.raw_capture_input", final_hidden_input);
        if (capture_final_hidden) {
            try cb.debugCudaGraphRegisterFinalHiddenReplayInput(final_hidden_input);
            if (final_ple_vectors) |ple| try cb.debugCudaGraphRegisterFinalHiddenReplayAuxInput(ple);
        }
    }
    if (!prepared_final_hidden_input) owns_original_hidden_input = false;
    prepared_final_hidden_input = false;
    const hidden_result = hidden_result_blk: {
        break :hidden_result_blk forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, final_hidden_input, batch, seq_len, decode_context, final_ple_vectors) catch |err| {
            if (capture_final_hidden) {
                cb.debugCudaGraphCaptureEnd(false) catch {};
                capture_final_hidden = false;
            }
            if (prepared_ple_vectors) {
                cb.free(final_ple_vectors.?);
                prepared_ple_vectors = false;
                final_ple_vectors = ple_vectors;
            }
            if (owns_original_hidden_input) {
                const fallback_input = original_hidden_input;
                owns_original_hidden_input = false;
                break :hidden_result_blk try forwardFinalHiddenTensorFromEmbeddings(cb, allocator, config, fallback_input, batch, seq_len, decode_context, ple_vectors);
            }
            return err;
        };
    };
    if (prepared_ple_vectors) {
        cb.free(final_ple_vectors.?);
        prepared_ple_vectors = false;
        final_ple_vectors = ple_vectors;
    }
    if (owns_original_hidden_input) {
        cb.free(original_hidden_input);
        owns_original_hidden_input = false;
    }
    defer cb.free(hidden_result.hidden);
    if (capture_final_hidden) {
        try cb.debugCudaGraphRegisterFinalHiddenReplayBoundary(final_hidden_input, hidden_result.hidden);
        try cb.debugCudaGraphCaptureEnd(true);
        capture_final_hidden = false;
    }
}

pub fn forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !HiddenTensorResult {
    return forwardFinalHiddenTensorFromEmbeddingsWithLayer0OverridesAndTrace(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        null,
    );
}

pub fn forwardFinalHiddenTensorFromEmbeddingsWithLayer0OverridesCudaReplay(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    label: []const u8,
) !HiddenTensorResult {
    if (!cudaMtpFinalHiddenReplayEnabled(cb, config, batch, seq_len, decode_context, label)) {
        return forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(
            cb,
            allocator,
            config,
            hidden_input,
            overrides,
            batch,
            seq_len,
            decode_context,
            ple_vectors,
        );
    }

    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const position_offset = positionOffset(seq_len, query_seq_len, decode_context);
    const kv_seq_len = if (decode_context) |dc| dc.kv_sequence_len else seq_len;
    const total_sequence_len = if (decode_context) |dc| dc.total_sequence_len else seq_len;
    const kv_position_offset = if (decode_context) |dc| dc.kv_position_offset else 0;
    var replay_label_buf: [192]u8 = undefined;
    const replay_label = cudaMtpReplayContextLabel(
        label,
        batch,
        seq_len,
        query_seq_len,
        position_offset,
        kv_seq_len,
        total_sequence_len,
        kv_position_offset,
        &replay_label_buf,
    );

    var capture_final_hidden = false;
    var final_hidden_input = hidden_input;
    var final_ple_vectors = ple_vectors;
    var prepared_final_hidden_input = false;
    var prepared_ple_vectors = false;
    const original_hidden_input = hidden_input;
    var owns_original_hidden_input = true;
    errdefer if (capture_final_hidden) cb.debugCudaGraphCaptureEnd(false) catch {};
    errdefer if (prepared_final_hidden_input) cb.free(final_hidden_input);
    errdefer if (prepared_ple_vectors) cb.free(final_ple_vectors.?);
    errdefer if (owns_original_hidden_input) cb.free(original_hidden_input);
    const prepared = (try cb.debugCudaGraphPrepareFinalHiddenReplayInput(replay_label, hidden_input, kv_seq_len)) orelse {
        owns_original_hidden_input = false;
        return forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(
            cb,
            allocator,
            config,
            hidden_input,
            overrides,
            batch,
            seq_len,
            decode_context,
            ple_vectors,
        );
    };
    final_hidden_input = prepared;
    prepared_final_hidden_input = true;
    if (ple_vectors) |ple| {
        if (try cb.debugCudaGraphPrepareFinalHiddenReplayAuxInput(ple)) |prepared_ple| {
            final_ple_vectors = prepared_ple;
            prepared_ple_vectors = true;
        } else {
            cb.free(final_hidden_input);
            prepared_final_hidden_input = false;
            owns_original_hidden_input = false;
            return forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(
                cb,
                allocator,
                config,
                original_hidden_input,
                overrides,
                batch,
                seq_len,
                decode_context,
                ple_vectors,
            );
        }
    }

    _ = try cb.debugCudaGraphPrepareDecodeScalars(position_offset, position_offset, kv_seq_len, total_sequence_len, kv_position_offset);
    if (try cb.debugCudaGraphReplayFinalHidden(final_hidden_input)) |replayed| {
        if (prepared_final_hidden_input) {
            cb.free(final_hidden_input);
            prepared_final_hidden_input = false;
        }
        if (prepared_ple_vectors) {
            cb.free(final_ple_vectors.?);
            prepared_ple_vectors = false;
            final_ple_vectors = ple_vectors;
        }
        if (owns_original_hidden_input) {
            cb.free(original_hidden_input);
            owns_original_hidden_input = false;
        }
        return .{
            .hidden = replayed,
            .total_rows = batch * query_seq_len,
        };
    }

    capture_final_hidden = try cb.debugCudaGraphCaptureBegin(replay_label);
    if (capture_final_hidden) try cb.debugCudaTraceTensor("gpt.mtp_capture_input", final_hidden_input);
    if (capture_final_hidden) {
        try cb.debugCudaGraphRegisterFinalHiddenReplayInput(final_hidden_input);
        if (final_ple_vectors) |ple| try cb.debugCudaGraphRegisterFinalHiddenReplayAuxInput(ple);
    }
    prepared_final_hidden_input = false;
    const hidden_result = forwardFinalHiddenTensorFromEmbeddingsWithLayer0OverridesAndTrace(
        cb,
        allocator,
        config,
        final_hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        final_ple_vectors,
        null,
    ) catch |err| {
        if (capture_final_hidden) {
            cb.debugCudaGraphCaptureEnd(false) catch {};
            capture_final_hidden = false;
        }
        if (prepared_ple_vectors) {
            cb.free(final_ple_vectors.?);
            prepared_ple_vectors = false;
            final_ple_vectors = ple_vectors;
        }
        if (owns_original_hidden_input) {
            const fallback_input = original_hidden_input;
            owns_original_hidden_input = false;
            return forwardFinalHiddenTensorFromEmbeddingsWithLayer0OverridesAndTrace(
                cb,
                allocator,
                config,
                fallback_input,
                overrides,
                batch,
                seq_len,
                decode_context,
                ple_vectors,
                null,
            );
        }
        return err;
    };
    if (prepared_ple_vectors) {
        cb.free(final_ple_vectors.?);
        prepared_ple_vectors = false;
        final_ple_vectors = ple_vectors;
    }
    if (owns_original_hidden_input) {
        cb.free(original_hidden_input);
        owns_original_hidden_input = false;
    }
    errdefer cb.free(hidden_result.hidden);
    if (capture_final_hidden) {
        try cb.debugCudaGraphRegisterFinalHiddenReplayBoundary(final_hidden_input, hidden_result.hidden);
        try cb.debugCudaGraphCaptureEnd(true);
        capture_final_hidden = false;
    }
    return hidden_result;
}

fn cudaMtpReplayContextKeyEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_GEMMA4_MTP_REPLAY_CONTEXT_KEY", true);
}

fn cudaMtpReplayContextLabel(
    base_label: []const u8,
    batch: usize,
    seq_len: usize,
    query_seq_len: usize,
    position_offset: usize,
    kv_seq_len: usize,
    total_sequence_len: usize,
    kv_position_offset: usize,
    buf: []u8,
) []const u8 {
    if (!cudaMtpReplayContextKeyEnabled()) return base_label;
    return std.fmt.bufPrint(
        buf,
        "{s}|b={d}|seq={d}|q={d}|pos={d}|kv={d}|tot={d}|kvo={d}",
        .{
            base_label,
            batch,
            seq_len,
            query_seq_len,
            position_offset,
            kv_seq_len,
            total_sequence_len,
            kv_position_offset,
        },
    ) catch base_label;
}

fn cudaMtpFinalHiddenReplayEnabled(
    cb: *const ComputeBackend,
    config: Config,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    label: []const u8,
) bool {
    const assistant_replay = std.mem.indexOf(u8, label, "mtp_assistant") != null;
    if (assistant_replay) {
        if (!platform.env.getenvBoolDefault("ANTFLY_GEMMA4_MTP_ASSISTANT_REPLAY", false)) return false;
    } else {
        const raw = platform.env.getenv("ANTFLY_GEMMA4_MTP_TARGET_REPLAY") orelse "auto";
        if (std.mem.eql(u8, raw, "off") or std.mem.eql(u8, raw, "0") or std.mem.eql(u8, raw, "false")) return false;
    }
    if (cb.kind() != .cuda) return false;
    if (config.family != .gemma or config.usesMoe()) return false;
    if (batch != 1) return false;
    if (decode_context == null) return false;
    const temp_slot_period = platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_TEMP_SLOT_PERIOD") orelse 0;
    if (temp_slot_period == 0) return false;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    return cudaMtpReplayRowAllowed(query_seq_len);
}

fn cudaMtpReplayRowAllowed(rows: usize) bool {
    if (rows == 0) return false;
    const raw = platform.env.getenv("ANTFLY_GEMMA4_MTP_REPLAY_VERIFY_ROWS") orelse "1,2,3,4,5";
    var it = std.mem.splitScalar(u8, raw, ',');
    while (it.next()) |part_raw| {
        const part = std.mem.trim(u8, part_raw, " \t\r\n");
        if (part.len == 0) continue;
        const parsed = std.fmt.parseInt(usize, part, 10) catch continue;
        if (parsed == rows) return true;
    }
    return false;
}

pub fn forwardFinalHiddenTensorFromEmbeddingsWithTrace(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    trace_sink: ?*ActivationTraceSink,
) !HiddenTensorResult {
    return forwardFinalHiddenTensorFromEmbeddingsWithLayer0OverridesAndTrace(
        cb,
        allocator,
        config,
        hidden_input,
        .{},
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        trace_sink,
    );
}

fn forwardFinalHiddenTensorFromEmbeddingsWithLayer0OverridesAndTrace(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    trace_sink: ?*ActivationTraceSink,
) !HiddenTensorResult {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    const position_offset = positionOffset(seq_len, query_seq_len, decode_context);
    var hidden = hidden_input;
    var owns_hidden = true;
    errdefer if (owns_hidden) cb.free(hidden);

    // 2. Position embeddings (absolute only; RoPE is applied inside attention)
    if (config.position_encoding == .absolute) {
        var pos_ids_buf: [2048]i64 = undefined;
        if (total > 2048) return error.SequenceTooLong;
        const pos_ids = pos_ids_buf[0..total];
        for (0..total) |i| pos_ids[i] = @intCast(position_offset + (i % query_seq_len));

        const pos_w = try cb.getWeight("wpe.weight");
        defer cb.free(pos_w);
        const pos_emb = try cb.embeddingLookup(pos_w, pos_ids, total, hidden_size);
        defer cb.free(pos_emb);

        const with_pos = try cb.add(hidden, pos_emb);
        if (with_pos != hidden) cb.free(hidden);
        hidden = with_pos;
    }

    try cb.debugCudaTraceTensor("gpt.positioned_input", hidden);
    owns_hidden = false;
    return forwardFinalHiddenTensorFromPositionedEmbeddingsWithLayer0OverridesAndTrace(
        cb,
        allocator,
        config,
        hidden,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        trace_sink,
    );
}

pub fn forwardFinalAndPreNormHiddenTensorFromEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !FinalAndPreNormHiddenTensorResult {
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    const position_offset = positionOffset(seq_len, query_seq_len, decode_context);
    var hidden = hidden_input;
    var owns_hidden = true;
    errdefer if (owns_hidden) cb.free(hidden);

    // 2. Position embeddings (absolute only; RoPE is applied inside attention)
    if (config.position_encoding == .absolute) {
        var pos_ids_buf: [2048]i64 = undefined;
        if (total > 2048) return error.SequenceTooLong;
        const pos_ids = pos_ids_buf[0..total];
        for (0..total) |i| pos_ids[i] = @intCast(position_offset + (i % query_seq_len));

        const pos_w = try cb.getWeight("wpe.weight");
        defer cb.free(pos_w);
        const pos_emb = try cb.embeddingLookup(pos_w, pos_ids, total, hidden_size);
        defer cb.free(pos_emb);

        const with_pos = try cb.add(hidden, pos_emb);
        if (with_pos != hidden) cb.free(hidden);
        hidden = with_pos;
    }

    var pre_norm_hidden: CT = undefined;
    owns_hidden = false;
    const final_result = try forwardFinalHiddenTensorFromPositionedEmbeddingsWithOptionalLayer0Overrides(
        cb,
        allocator,
        config,
        hidden,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        &pre_norm_hidden,
        null,
    );
    errdefer cb.free(final_result.hidden);
    errdefer cb.free(pre_norm_hidden);

    return .{
        .final_hidden = final_result.hidden,
        .pre_norm_hidden = pre_norm_hidden,
        .total_rows = final_result.total_rows,
    };
}

fn forwardFinalHiddenTensorFromPositionedEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !HiddenTensorResult {
    return forwardFinalHiddenTensorFromPositionedEmbeddingsWithLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        .{},
        batch,
        seq_len,
        decode_context,
        ple_vectors,
    );
}

fn forwardFinalHiddenTensorFromPositionedEmbeddingsWithLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !HiddenTensorResult {
    return forwardFinalHiddenTensorFromPositionedEmbeddingsWithLayer0OverridesAndTrace(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        null,
    );
}

fn forwardFinalHiddenTensorFromPositionedEmbeddingsWithLayer0OverridesAndTrace(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    trace_sink: ?*ActivationTraceSink,
) !HiddenTensorResult {
    return forwardFinalHiddenTensorFromPositionedEmbeddingsWithOptionalLayer0Overrides(
        cb,
        allocator,
        config,
        hidden_input,
        overrides,
        batch,
        seq_len,
        decode_context,
        ple_vectors,
        null,
        trace_sink,
    );
}

pub const SharedKvPrefillOutput = enum { all, last, kv_only };

fn sharedKvPrefillBoundary(config: Config, dc: DecodeContext) ?usize {
    return sharedKvBoundary(config.sharedKvPrefillDonorLayers(), dc);
}

pub fn nativeSharedKvPrefillEnabled(config: Config) bool {
    if (config.sharedKvFunctionalDonorLayers() == null) return false;
    if (platform.env.getenv("ANTFLY_INFERENCE_NATIVE_SHARED_KV_PREFILL")) |value| return platform.env.truthy(value);
    return @import("../execution/gemma4_native_plan.zig").cpuSharedKvPrefillDefault(config);
}

pub fn sharedKvPrefillBoundaryForBackend(cb: *const ComputeBackend, config: Config, dc: DecodeContext) ?usize {
    // Functional prefill owns its donor values and has no paged backend state.
    // Its traced and ordinary calls must select the same structural boundary.
    // A plain cache's shared layers read their donor's view, as a
    // functional prefill reads its donor's values.
    const supports_functional = hasFunctionalPrefillKv(dc) or dc.plain_kv != null or cb.kind() == .native or (build_options.enable_cuda and cb.kind() == .cuda and
        @import("../ops/cuda/cuda_compute.zig").CudaCompute.nativePrefillPolicySelected(cb));
    return sharedKvBoundary(if (supports_functional) config.sharedKvFunctionalDonorLayers() else config.sharedKvPrefillDonorLayers(), dc);
}

fn hasFunctionalPrefillKv(dc: DecodeContext) bool {
    return dc.attention_mode == .full_recompute and dc.forward_kv_reuse != null and dc.kv_cache == null;
}

fn sharedKvBoundary(donors: ?usize, dc: DecodeContext) ?usize {
    if (!sharedKvPrefillContextEligible(dc)) return null;
    return donors;
}

pub fn metalE2bSharedKvPrefillBoundary(config: Config, dc: DecodeContext) ?usize {
    if (dc.total_sequence_len < 512 or !metalSharedKvTextPrefillContextEligible(dc)) return null;
    return config.metalE2bSharedKvPrefillDonorLayers();
}

pub fn metalSharedKvTextPrefillContextEligible(dc: DecodeContext) bool {
    // Keep the ordinary prefill schedule for prompts shorter than nine tokens.
    if (disableSharedKvDebug() or dc.attention_mode != .paged_prefill or dc.total_sequence_len < 9 or dc.attn_or_mask != null or
        dc.packed_query_lengths != null or !sharedKvPrefillContextEligible(dc)) return false;
    return true;
}

fn sharedKvPrefillContextEligible(dc: DecodeContext) bool {
    if ((!hasFunctionalPrefillKv(dc) and dc.plain_kv == null and (dc.attention_mode != .paged_prefill or dc.kv_cache == null)) or dc.query_sequence_len <= 1 or
        dc.query_sequence_len > dc.total_sequence_len or
        dc.kv_batch != null or dc.selection_query_capture != null or
        dc.mrope_positions != null or dc.qwen3vl_visual_mask != null or
        dc.qwen3vl_deepstack_embeddings != null) return false;
    if (dc.attn_or_mask) |mask| {
        if (dc.query_sequence_len != dc.total_sequence_len or
            mask.len != (std.math.mul(usize, dc.total_sequence_len, dc.total_sequence_len) catch return false)) return false;
    }
    if (dc.input_ids) |ids| if (ids.len == 0) return false;
    return true;
}

test "functional shared KV prefill admits traced one-head donor geometry" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var trace = @import("../graph/tracing_compute.zig").TracingCompute.init(allocator);
    defer trace.deinit();
    const cb = trace.backend();
    const config: Config = .{
        .family = .gemma,
        .hidden_size = 1536,
        .num_hidden_layers = 35,
        .num_kv_shared_layers = 20,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .position_encoding = .rope,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
    };
    var donors = try @import("../execution/forward_kv_reuse.zig").Scope.init(allocator, &cb, config.num_hidden_layers, null);
    defer donors.deinit();
    var context: DecodeContext = .{ .total_sequence_len = 79, .query_sequence_len = 79, .kv_sequence_len = 79 };
    try std.testing.expectEqual(@as(?usize, null), sharedKvPrefillBoundaryForBackend(&cb, config, context));
    context.forward_kv_reuse = donors.context();
    try std.testing.expectEqual(@as(?usize, 15), sharedKvPrefillBoundaryForBackend(&cb, config, context));
    context.mrope_positions = &.{};
    try std.testing.expectEqual(@as(?usize, null), sharedKvPrefillBoundaryForBackend(&cb, config, context));
}

fn preparedSharedKvPrefillEligible(config: Config, overrides: Layer0DecoderOverrides, batch: usize, seq_len: usize, context: ?*const DecodeContext) bool {
    if (batch != 1 or !layer0DecoderOverridesEmpty(overrides)) return false;
    const dc = context orelse return false;
    if (dc.total_sequence_len != seq_len) return false;
    return sharedKvPrefillBoundary(config, dc.*) != null;
}

test "Metal E2B shared KV prefill requires dense geometry and an unmasked text suffix" {
    try built_architectures.skipUnless(.gpt);
    var config: Config = .{
        .family = .gemma,
        .gemma4_channel_protocol = true,
        .hidden_size = 1536,
        .num_hidden_layers = 35,
        .vocab_size = 262144,
        .ple_hidden_size = 256,
        .num_kv_shared_layers = 20,
        .intermediate_size = 6144,
        .shared_layer_intermediate_size = 12288,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .position_encoding = .rope,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
    };
    var dc: DecodeContext = .{
        .attention_mode = .paged_prefill,
        .total_sequence_len = 512,
        .query_sequence_len = 256,
        .kv_sequence_len = 512,
        .kv_cache = .{ .sequence_id = 1, .pool_id = 0, .logical_block_count = 32, .tail_tokens = 0 },
    };
    try std.testing.expectEqual(@as(?usize, 15), config.metalE2bSharedKvPrefillDonorLayers());
    try std.testing.expectEqual(@as(?usize, null), sharedKvPrefillBoundary(config, dc));
    dc.query_sequence_len = 2;
    for ([_]usize{ 8, 9, 10, 511, 512, 513 }) |len| {
        dc.total_sequence_len = len;
        dc.kv_sequence_len = len;
        try std.testing.expectEqual(len >= 9, metalSharedKvTextPrefillContextEligible(dc));
        try std.testing.expectEqual(@as(?usize, if (len < 512) null else 15), metalE2bSharedKvPrefillBoundary(config, dc));
    }
    dc.attn_or_mask = &.{0};
    try std.testing.expect(!metalSharedKvTextPrefillContextEligible(dc));
    dc.attn_or_mask = null;
    dc.query_sequence_len = 1;
    try std.testing.expect(!metalSharedKvTextPrefillContextEligible(dc));
    config.shared_layer_intermediate_size = 6144;
    try std.testing.expectEqual(@as(?usize, null), config.metalE2bSharedKvPrefillDonorLayers());
}

test "E4B shared KV prefill prepared rows preserve context and decline other consumers" {
    try built_architectures.skipUnless(.gpt);
    const config: Config = .{
        .family = .gemma,
        .hidden_size = 2560,
        .num_hidden_layers = 42,
        .num_kv_shared_layers = 18,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .position_encoding = .rope,
        .sliding_window = 512,
        .sliding_window_pattern = 6,
    };
    const dc: DecodeContext = .{
        .attention_mode = .paged_prefill,
        .total_sequence_len = 278,
        .query_sequence_len = 278,
        .kv_sequence_len = 278,
        .kv_cache = .{ .sequence_id = 1, .pool_id = 0, .logical_block_count = 18, .tail_tokens = 6 },
    };
    try std.testing.expect(preparedSharedKvPrefillEligible(config, .{}, 1, 278, &dc));
    try std.testing.expect(!preparedSharedKvPrefillEligible(config, .{}, 2, 278, &dc));
    try std.testing.expect(!preparedSharedKvPrefillEligible(config, .{}, 1, 279, &dc));
    try std.testing.expect(!preparedSharedKvPrefillEligible(config, .{}, 1, 278, null));
    var suffix = dc;
    suffix.total_sequence_len = 131072;
    suffix.kv_sequence_len = 131072;
    suffix.query_sequence_len = 278;
    // The positioned-embedding caller passes the complete absolute extent,
    // while only query_sequence_len rows are physically present.
    try std.testing.expect(preparedSharedKvPrefillEligible(config, .{}, 1, 131072, &suffix));
    const last_suffix = sharedKvLastRowContext(suffix);
    try std.testing.expectEqual(@as(usize, 131071), positionOffset(131072, last_suffix.query_sequence_len, &last_suffix));

    var other = dc;
    other.attn_or_mask = &.{0};
    try std.testing.expect(!preparedSharedKvPrefillEligible(config, .{}, 1, 278, &other));
    other = dc;
    other.kv_batch = &.{};
    try std.testing.expect(!preparedSharedKvPrefillEligible(config, .{}, 1, 278, &other));
    other = dc;
    other.mrope_positions = &.{};
    try std.testing.expect(!preparedSharedKvPrefillEligible(config, .{}, 1, 278, &other));
    var override = Layer0DecoderOverrides{};
    override.attn_norm_slots[0] = 1;
    try std.testing.expect(!preparedSharedKvPrefillEligible(config, override, 1, 278, &dc));
    var model = config;
    model.position_encoding = .absolute;
    try std.testing.expect(!preparedSharedKvPrefillEligible(model, .{}, 1, 278, &dc));
    model = config;
    model.num_kv_shared_layers = 0;
    try std.testing.expect(!preparedSharedKvPrefillEligible(model, .{}, 1, 278, &dc));
}

fn sharedKvLastRowContext(dc: DecodeContext) DecodeContext {
    var result = dc;
    result.query_sequence_len = 1;
    // The visibility override only adds future keys. The final query has none.
    result.attn_or_mask = null;
    if (result.input_ids) |ids| result.input_ids = ids[ids.len - 1 ..];
    return result;
}

test "E4B shared KV prefill excludes query capture and unsupported contexts" {
    try built_architectures.skipUnless(.gpt);
    const config: Config = .{
        .family = .gemma,
        .hidden_size = 2560,
        .num_hidden_layers = 42,
        .num_kv_shared_layers = 18,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .position_encoding = .rope,
        .sliding_window = 512,
        .sliding_window_pattern = 6,
    };
    const dc: DecodeContext = .{
        .attention_mode = .paged_prefill,
        .total_sequence_len = 8192,
        .query_sequence_len = 2048,
        .kv_sequence_len = 8192,
        .kv_cache = .{ .sequence_id = 1, .pool_id = 0, .logical_block_count = 512, .tail_tokens = 0 },
    };
    try std.testing.expectEqual(@as(?usize, 24), sharedKvPrefillBoundary(config, dc));
    var other = dc;
    other.selection_query_capture = .{
        .ctx = undefined,
        .allocator = std.testing.allocator,
        .horizon = 32,
        .captureFn = struct {
            fn capture(_: *anyopaque, _: usize, _: usize, _: usize, _: usize, _: usize, _: []const f32) anyerror!void {
                return error.UnexpectedQueryCapture;
            }
        }.capture,
    };
    try std.testing.expect(sharedKvPrefillBoundary(config, other) == null);
    other = dc;
    other.attention_mode = .paged_decode;
    try std.testing.expect(sharedKvPrefillBoundary(config, other) == null);
    other = dc;
    other.kv_cache = null;
    try std.testing.expect(sharedKvPrefillBoundary(config, other) == null);
    other = dc;
    other.kv_batch = &.{};
    try std.testing.expect(sharedKvPrefillBoundary(config, other) == null);
    other = dc;
    other.attn_or_mask = &.{1};
    try std.testing.expect(sharedKvPrefillBoundary(config, other) == null);
    other = dc;
    other.query_sequence_len = 1;
    try std.testing.expect(sharedKvPrefillBoundary(config, other) == null);
    other.query_sequence_len = 8193;
    try std.testing.expect(sharedKvPrefillBoundary(config, other) == null);
    other = dc;
    other.input_ids = &.{};
    try std.testing.expect(sharedKvPrefillBoundary(config, other) == null);
    var model = config;
    model.num_kv_shared_layers = 0;
    try std.testing.expect(sharedKvPrefillBoundary(model, dc) == null);
    model.num_kv_shared_layers = 43;
    try std.testing.expect(sharedKvPrefillBoundary(model, dc) == null);
    model = config;
    model.gemma4_mtp_assistant = true;
    try std.testing.expect(sharedKvPrefillBoundary(model, dc) == null);
}

test "E4B shared KV last row retains absolute positions and full donor KV extent" {
    try built_architectures.skipUnless(.gpt);
    const ids = [_]i64{ 11, 22, 33 };
    const dc: DecodeContext = .{
        .attention_mode = .paged_prefill,
        .total_sequence_len = 32717,
        .query_sequence_len = 3,
        .kv_sequence_len = 32717,
        .kv_position_offset = 96,
        .decoder_runtime_resident_kv_sequence_len = 32717,
        .decoder_runtime_resident_kv_position_offset = 96,
        .input_ids = &ids,
    };
    const last = sharedKvLastRowContext(dc);
    try std.testing.expectEqual(@as(usize, 32716), positionOffset(32717, last.query_sequence_len, &last));
    try std.testing.expectEqual(dc.kv_sequence_len, last.kv_sequence_len);
    try std.testing.expectEqual(dc.kv_position_offset, last.kv_position_offset);
    try std.testing.expectEqual(dc.decoder_runtime_resident_kv_sequence_len, last.decoder_runtime_resident_kv_sequence_len);
    try std.testing.expectEqual(dc.decoder_runtime_resident_kv_position_offset, last.decoder_runtime_resident_kv_position_offset);
    try std.testing.expectEqualSlices(i64, &.{33}, last.input_ids.?);
    try std.testing.expectEqual(@as(usize, 3), dc.query_sequence_len);
    try std.testing.expectEqualSlices(i64, &ids, dc.input_ids.?);
}

pub const PrefillHeadResult = struct {
    last_logits: ?[]f32 = null,
    greedy_token: ?usize = null,
};

/// Borrow normalized hidden rows and publish exactly the requested head ABI.
/// Unsupported fused heads retain the existing projection/selection fallback;
/// a submitted prefix is never replayed to change its consumer representation.
pub fn projectPrefillHead(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, hidden: HiddenTensorResult, intent: PrefillOutputIntent) !PrefillHeadResult {
    return switch (intent) {
        .kv_only => .{},
        .last_logits, .last_logits_and_hidden => .{ .last_logits = try projectLastHiddenLogits(cb, allocator, config, hidden) },
        .greedy_token, .greedy_token_and_hidden => blk: {
            const result = try greedyLastTokenTensorFromFinalHiddenRetain(cb, allocator, config, hidden);
            defer if (result.token_tensor) |token| cb.free(token);
            break :blk .{ .greedy_token = result.token_id };
        },
    };
}

/// A prompt chunk over a plain cache (`dc.plain_kv`), as a planned prefill
/// runs it: the chunk's rows through every layer that writes KV, and a
/// model's shared layers (which read a donor's rows) for the last row only,
/// or not at all when the chunk's output is the KV. Generic over decoders;
/// the plan the caller runs it under chooses the backend's fused entries.
pub fn plainKvPrefill(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    dc: *const DecodeContext,
    intent: PrefillOutputIntent,
) !PrefillHeadResult {
    if (dc.plain_kv == null or intent.capturesHidden() or input_ids.len == 0 or input_ids.len != dc.query_sequence_len) return error.UnsupportedShape;
    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = try lookupScaledTokenEmbeddings(cb, allocator, config, embed_w, input_ids, input_ids.len, config.hidden_size);
    var owns_hidden = true;
    errdefer if (owns_hidden) cb.free(hidden);
    const ple = try computePleVectors(cb, allocator, config, input_ids, hidden, input_ids.len);
    defer if (ple) |tensor| cb.free(tensor);
    const pruned = !disableSharedKvDebug() and sharedKvPrefillBoundaryForBackend(cb, config, dc.*) != null;
    const output: SharedKvPrefillOutput = if (!pruned) .all else if (intent == .kv_only) .kv_only else .last;
    owns_hidden = false;
    const result = try forwardFinalHiddenWithSharedKvOutput(cb, allocator, config, hidden, .{}, 1, dc.total_sequence_len, dc, ple, null, null, output);
    defer cb.free(result.hidden);
    return projectPrefillHead(cb, allocator, config, result, intent);
}

/// A shared suffix produces no KV. KV-only chunks can omit it, and a
/// final-logit chunk only needs its last row. Null always precedes KV writes;
/// errors after execution begins must be handled by the caller's rollback.
pub fn trySharedKvPrefill(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    seq_len: usize,
    dc: *const DecodeContext,
    intent: PrefillOutputIntent,
) !?PrefillHeadResult {
    if (disableSharedKvDebug() or intent.capturesHidden()) return null;
    const want_last_row = intent != .kv_only;
    const enabled = switch (cb.kind()) {
        .native => nativeSharedKvPrefillEnabled(config),
        .metal => platform.env.getenvBoolDefault("ANTFLY_INFERENCE_METAL_SHARED_KV_PREFILL", true),
        .cuda => if (comptime build_options.enable_cuda) @import("../ops/cuda/cuda_compute.zig").CudaCompute.gemma4SharedKvPrefillEnabled(cb) else false,
        else => false,
    };
    if (!enabled) return null;
    // This entry consumes actual token embeddings. Prepared media embeddings
    // use the positioned-embedding entry instead; a checkpoint having a vision
    // tower must not disable pruning for its ordinary text requests.
    if (dc.attn_or_mask != null) return null;
    for (input_ids) |token| {
        if ((config.image_token_index >= 0 and token == config.image_token_index) or
            (config.video_token_index >= 0 and token == config.video_token_index) or
            (config.boi_token_index >= 0 and token == config.boi_token_index)) return null;
    }
    if (input_ids.len != dc.query_sequence_len or seq_len != dc.total_sequence_len) return null;
    if (cb.kind() == .metal and config.isGemma4E2bDenseLayout()) {
        const decoder = @import("../backends/decoder_gated_runtime.zig");
        if (!decoder.metalSharedKvLastRowEligible(cb, config, input_ids, seq_len, dc)) return null;
        // The eager decoder hands off through paged storage. A gathered
        // runtime view cannot outlive this attempt or a chunk-size retry.
        try cb.decoderRuntimeResetState();
        errdefer cb.decoderRuntimeResetState() catch {};
        const layers = config.num_hidden_layers;
        const prepared = try cb.decoderRuntimePrepareOrReuseFamily(allocator, config, dc.kv_sequence_len, layers);
        const result = if (prepared.prepared)
            try decoder.tryMetalSharedKvPrefill(cb, allocator, config, layers, input_ids, seq_len, dc, intent)
        else
            null;
        errdefer if (result) |value| {
            if (value.last_logits) |logits| allocator.free(logits);
        };
        try cb.decoderRuntimeResetState();
        return result;
    }
    _ = sharedKvPrefillBoundaryForBackend(cb, config, dc.*) orelse return null;
    if (cb.kind() == .metal) {
        if (want_last_row) return null;
        const prepared = cb.decoderRuntimePrepareOrReuseFamily(allocator, config, seq_len, config.num_hidden_layers) catch return null;
        if (!prepared.prepared) return null;
        var rows = (try @import("../backends/decoder_gated_runtime.zig").forwardFinalHiddenRowsKvOnly(cb, allocator, config, config.num_hidden_layers, input_ids, seq_len, dc)) orelse return null;
        rows.deinit(cb);
        return .{};
    }
    const embed_w = try getEmbeddingWeight(cb, config);
    defer cb.free(embed_w);
    const hidden = try lookupScaledTokenEmbeddings(cb, allocator, config, embed_w, input_ids, input_ids.len, config.hidden_size);
    var owns_hidden = true;
    errdefer if (owns_hidden) cb.free(hidden);
    const ple = try computePleVectors(cb, allocator, config, input_ids, hidden, input_ids.len);
    defer if (ple) |tensor| cb.free(tensor);
    std.log.info("shared_kv_prefill backend={s} query_rows={d} donor_layers={d} shared_layers={d} output={s}", .{
        @tagName(cb.kind()), input_ids.len, config.num_hidden_layers - config.num_kv_shared_layers, config.num_kv_shared_layers,
        @tagName(intent),
    });
    owns_hidden = false;
    const result = try forwardFinalHiddenWithSharedKvOutput(
        cb,
        allocator,
        config,
        hidden,
        .{},
        1,
        seq_len,
        dc,
        ple,
        null,
        null,
        if (want_last_row) .last else .kv_only,
    );
    defer cb.free(result.hidden);
    if (!want_last_row) return .{};
    if (result.total_rows != 1) return error.ShapeMismatch;
    return try projectPrefillHead(cb, allocator, config, result, intent);
}

fn forwardFinalHiddenTensorFromPositionedEmbeddingsWithOptionalLayer0Overrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    pre_norm_out: ?*CT,
    trace_sink: ?*ActivationTraceSink,
) !HiddenTensorResult {
    return forwardFinalHiddenWithSharedKvOutput(cb, allocator, config, hidden_input, overrides, batch, seq_len, decode_context, ple_vectors, pre_norm_out, trace_sink, .all);
}

pub fn forwardFinalHiddenWithSharedKvOutput(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    provided_overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    provided_decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    pre_norm_out: ?*CT,
    trace_sink: ?*ActivationTraceSink,
    output: SharedKvPrefillOutput,
) anyerror!HiddenTensorResult {
    return forwardFinalHiddenWithSharedKvOutputAndFinalNorm(cb, allocator, config, hidden_input, provided_overrides, batch, seq_len, provided_decode_context, ple_vectors, pre_norm_out, trace_sink, output, true);
}

/// Layers one Metal prefill frame carries for a chunk of `rows` tokens: the
/// whole stack up to the qualified 896-row chunk, then fewer in proportion.
fn prefillStackFrameLayers(layers: usize, rows: usize) usize {
    const qualified_rows: usize = 896;
    if (rows <= qualified_rows) return layers;
    return @max(1, layers * qualified_rows / rows);
}

test "Metal prefill stack frames shrink with chunks above the qualified rows" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(@as(usize, 30), prefillStackFrameLayers(30, 19));
    try std.testing.expectEqual(@as(usize, 30), prefillStackFrameLayers(30, 896));
    try std.testing.expectEqual(@as(usize, 15), prefillStackFrameLayers(30, 1792));
    try std.testing.expectEqual(@as(usize, 1), prefillStackFrameLayers(30, 100_000));
}

pub fn forwardFinalHiddenWithSharedKvOutputAndFinalNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    provided_overrides: Layer0DecoderOverrides,
    batch: usize,
    seq_len: usize,
    provided_decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    pre_norm_out: ?*CT,
    trace_sink: ?*ActivationTraceSink,
    output: SharedKvPrefillOutput,
    final_norm: bool,
) anyerror!HiddenTensorResult {
    const env_scope = ForwardEnvScope.enter();
    defer env_scope.exit();
    var hidden = hidden_input;
    var owns_hidden = true;
    errdefer if (owns_hidden) cb.free(hidden);
    // Ownership transfers before every fallible preparation step. Positioned
    // absolute embeddings obey the declared context, not a historical stack size.
    if (config.position_encoding == .absolute and seq_len > config.max_position_embeddings) return error.SequenceTooLong;
    const trace_cpu = cb.kind() == .metal and provided_decode_context != null and
        provided_decode_context.?.attention_mode == .paged_prefill and getenvBool("ANTFLY_INFERENCE_METAL_PREFILL_CPU_TRACE");
    const trace_rows = if (provided_decode_context) |dc| dc.query_sequence_len else seq_len;
    if (trace_cpu) metalPrefillTimestamp("hidden_ready", trace_rows);
    var forward_kv: ?@import("../execution/forward_kv_reuse.zig").Scope = null;
    defer if (forward_kv) |*scope| scope.deinit();
    var complete_context = if (provided_decode_context) |context| context.* else DecodeContext{ .total_sequence_len = seq_len, .query_sequence_len = seq_len, .kv_sequence_len = seq_len };
    // A plain cache reads a shared layer's rows from its donor's view.
    if (config.num_kv_shared_layers != 0 and !disableSharedKvDebug() and complete_context.attention_mode == .full_recompute and complete_context.forward_kv_reuse == null and complete_context.plain_kv == null and complete_context.plain_kv_batch == null) {
        const ownership = decoderOverridesWithCleanup(provided_overrides, provided_decode_context);
        forward_kv = try @import("../execution/forward_kv_reuse.zig").Scope.init(allocator, cb, config.num_hidden_layers, ownership.cleanup);
        complete_context.forward_kv_reuse = forward_kv.?.context();
    }
    const decode_context: ?*const DecodeContext = if (forward_kv != null) &complete_context else provided_decode_context;
    const overrides = decoderOverridesWithCleanup(provided_overrides, decode_context);
    try validateDecoderForwardCleanup(cb, overrides.cleanup, decode_context);
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    var total = try std.math.mul(usize, batch, query_seq_len);
    try validatePackedQwenContext(config, batch, query_seq_len, decode_context);
    if (decode_context) |dc| if (dc.packed_terminal_rows != null and ((cb.kind() != .cuda and cb.kind() != .metal) or trace_sink != null or pre_norm_out != null or output != .all))
        return error.InvalidPackedQueryShape;
    // Both full-row consumers (including text/MTP) and last-row media consumers
    // enter the same functional prefix owner. Its output ABI is specialized;
    // never prune rows that an ordinary hidden-state consumer may still need.
    if (comptime build_options.enable_cuda) {
        if (batch == 1 and output != .kv_only and pre_norm_out == null and trace_sink == null and
            layer0DecoderOverridesEmpty(overrides))
        {
            if (decode_context) |context| {
                if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.tryCapturedPrefillOutput(cb, allocator, config, hidden, ple_vectors, context, .{ .last_row = output == .last, .final_norm = final_norm })) |captured| {
                    cb.free(hidden);
                    owns_hidden = false;
                    return .{ .hidden = captured, .total_rows = if (output == .last) 1 else total };
                }
            }
        }
    }
    const shared_boundary: ?usize = if (output == .all) null else blk: {
        if (batch != 1 or pre_norm_out != null or trace_sink != null) return error.UnsupportedShape;
        break :blk sharedKvPrefillBoundaryForBackend(cb, config, (decode_context orelse return error.UnsupportedShape).*) orelse return error.UnsupportedShape;
    };
    var shared_context: DecodeContext = undefined;
    var layer_context = decode_context;
    var layer_ple = ple_vectors;
    var selected_ple: ?CT = null;
    defer if (selected_ple) |tensor| cb.free(tensor);
    // CUDA row slices borrow the backing allocation. Keep the donor output
    // alive until the selected row has passed through the shared suffix.
    var selected_hidden_owner: ?CT = null;
    defer if (selected_hidden_owner) |tensor| cb.free(tensor);

    if (config.family == .deepseek_v4 and config.deepseek_v4_hc_mult > 0) {
        if (!final_norm) return error.UnsupportedShape;
        // Ownership of hidden_input transfers to the callee, which frees it as soon as
        // it has split the hyper-connection streams. Leaving owns_hidden set means any
        // later error in there comes back here and frees it a second time, so the real
        // failure is replaced by a segfault in freeTensor.
        owns_hidden = false;
        return forwardDeepSeekV4FinalHiddenWithStreams(
            cb,
            allocator,
            config,
            hidden_input,
            batch,
            seq_len,
            decode_context,
            pre_norm_out,
        );
    }

    const cuda_overrides = try maybePrepareCudaGemmaDecoderOverrides(
        cb,
        allocator,
        config,
        overrides,
        seq_len,
        decode_context,
        trace_sink,
    );
    const effective_overrides = try maybePrepareMetalQwen3VlDecoderOverrides(
        cb,
        allocator,
        config,
        cuda_overrides,
        seq_len,
        decode_context,
        trace_sink,
    );
    var layer0_attn_norm_pending = effective_overrides.attn_norm;
    var layer0_fused_qkv_pending = effective_overrides.fused_qkv;
    var layer0_q_pending = effective_overrides.q;
    var layer0_k_pending = effective_overrides.k;
    var layer0_v_pending = effective_overrides.v;
    errdefer if (layer0_attn_norm_pending) |override| cb.free(override);
    errdefer if (layer0_fused_qkv_pending) |override| cb.free(override);
    errdefer if (layer0_q_pending) |override| cb.free(override);
    errdefer if (layer0_k_pending) |override| cb.free(override);
    errdefer if (layer0_v_pending) |override| cb.free(override);

    // A long-lived Metal frame may recycle a released buffer immediately for
    // a later encoded layer even though an earlier command still reads it.
    // Keep prior hidden tensors owned until frame completion; this retains the
    // no-blit cross-layer path without allowing same-frame storage reuse.
    var deferred_a4b_hidden_frees = std.ArrayListUnmanaged(CT).empty;
    defer {
        for (deferred_a4b_hidden_frees.items) |tensor| cb.free(tensor);
        deferred_a4b_hidden_frees.deinit(allocator);
    }
    var a4b_replay_checkpoint: ?CT = null;
    defer if (a4b_replay_checkpoint) |checkpoint| cb.free(checkpoint);

    // A4B keeps one frame across the stack so routing misses can be
    // resolved from a checkpoint after the terminal wait.
    const Submission = @import("../execution/submission.zig").Scope;
    // A planned step's frames belong to the plan, and its routes never miss
    // (they stay on the device), so it takes neither the frame nor a checkpoint.
    const frame_needed = cb.kind() == .metal and isDecodeStep(decode_context) and
        decode_context.?.plain_kv == null and decode_context.?.plain_kv_batch == null and
        gemma4_runtime.isQualifiedA4bArchitecture(config) and
        !@import("../util/resident_experts.zig").scheduleOff("layer_frame") and
        !@import("../util/resident_experts.zig").scheduleOff("forward_frame");
    const a4b_metal_prefill = cb.kind() == .metal and batch == 1 and trace_sink == null and
        decode_context != null and decode_context.?.attention_mode == .paged_prefill and query_seq_len > 1 and
        gemma4_runtime.isQualifiedA4bArchitecture(config) and resident_experts.fastPathFor(config.resident_experts) and
        !@import("../util/resident_experts.zig").scheduleOff("prefill_layer_frame");
    const prefill_frame_layers: usize = if (a4b_metal_prefill) blk: {
        // These resident prompt chunks fit one command frame on the qualified M4 Max.
        const resident_chunk = resident_experts.resident_decode_request and
            decode_context.?.kv_batch == null and decode_context.?.selection_query_capture == null and
            (query_seq_len == 870 or query_seq_len == 896 or query_seq_len == 166);
        // Every other single-sequence chunk also takes the stack in one frame:
        // a frame per layer costs a wait and a synchronous hidden-state copy
        // per layer with the device idle through both, which is most of a
        // short prompt's prefill. Chunks above the qualified 896 rows take
        // proportionally fewer layers per frame, so a frame's device time
        // does not grow with the chunk.
        const stack_chunk = !resident_chunk and decode_context.?.kv_batch == null and
            decode_context.?.selection_query_capture == null and
            !@import("../util/resident_experts.zig").scheduleOff("prefill_stack_frame");
        const large_frames = platform.env.getenvBoolDefault("ANTFLY_INFERENCE_METAL_PREFILL_LARGE_FRAMES", resident_chunk or stack_chunk);
        const limit: usize = if (large_frames) @max(8, config.num_hidden_layers) else 8;
        const default_layers: usize = if (platform.env.getenv("ANTFLY_INFERENCE_METAL_PREFILL_PAIR_LAYERS") != null)
            if (getenvBool("ANTFLY_INFERENCE_METAL_PREFILL_PAIR_LAYERS")) 2 else 1
        else if (large_frames and resident_chunk)
            config.num_hidden_layers
        else if (large_frames and stack_chunk)
            prefillStackFrameLayers(config.num_hidden_layers, query_seq_len)
        else
            1;
        break :blk std.math.clamp(platform.env.getenvUsize("ANTFLY_INFERENCE_METAL_PREFILL_LAYERS_PER_FRAME") orelse default_layers, 1, limit);
    } else 1;
    const group_prefill_layers = prefill_frame_layers > 1;
    const stream_prefill_layers = group_prefill_layers and
        !@import("../util/resident_experts.zig").scheduleOff("prefill_stream_layers");
    if (trace_cpu) metalPrefillTimestamp("frame_begin", trace_rows);
    var a4b_frame: Submission = if (frame_needed or group_prefill_layers) try Submission.begin(cb) else .{ .backend = cb };
    defer a4b_frame.deinit();
    if (a4b_frame.owns) try cb.decoderRuntimeSetActiveFrameRegime(if (group_prefill_layers) .prefill else .decode);

    // Keep a frame active across eager Qwen3-VL decode layers. This coalesces
    // adjacent work around required runtime drains while preserving mRoPE,
    // barriers, and the alternating hidden-state carrier. Disabling the decode
    // gate restores per-layer boundaries; prepared prefill remains an opt-in.
    const qwen3vl_forward_context = decode_context;
    const qwen3vl_eager_decode_frame = isDecodeStep(decode_context) and
        qwen3VlMetalDecodeFrameEnabled() and
        platform.env.getenvBoolDefault("ANTFLY_METAL_ENABLE_QWEN3VL_FORWARD_DECODE_FRAME", true);
    const qwen3vl_prepared_prefill_frame = qwen3VlMetalForwardFrameEnabled() and
        qwen3vl_forward_context != null and
        qwen3vl_forward_context.?.attention_mode == .paged_prefill and
        qwen3vl_forward_context.?.query_sequence_len > 1;
    // Qwen3.5's host recurrent core drains and reopens an active frame at
    // each readback. Batch the surrounding GPU projections, attention, and
    // FFN work across those required boundaries instead of waiting per op.
    const qwen35_forward_frame = config.hasQwen35VisionArchitectureContract() and
        qwen3vl_forward_context != null and
        !getenvBool("ANTFLY_METAL_DISABLE_QWEN35_FORWARD_FRAME");
    const qwen_frame_needed = cb.kind() == .metal and trace_sink == null and
        ((config.family == .qwen3_vl and (qwen3vl_eager_decode_frame or qwen3vl_prepared_prefill_frame)) or qwen35_forward_frame);
    var qwen_frame: Submission = if (qwen_frame_needed) try Submission.begin(cb) else .{ .backend = cb };
    const track_prefill = qwen_frame.owns and lightOnPrefillSplitEligible(config, batch, query_seq_len, decode_context != null and decode_context.?.attention_mode == .paged_prefill, true, 1);
    defer qwen_frame.deinit();
    if (qwen_frame.owns) try cb.decoderRuntimeSetActiveFrameRegime(if (isDecodeStep(decode_context)) .decode else .prefill);

    const prefill_stream_layers: usize = if (comptime build_options.enable_metal) blk: {
        const layers = metal_compute_mod.MetalCompute.lightOnPrefillStreamLayers(cb);
        break :blk if (lightOnPrefillSplitEligible(config, batch, query_seq_len, decode_context != null and decode_context.?.attention_mode == .paged_prefill, qwen_frame.owns, layers) and trace_sink == null and
            !prefillTraceEnabled() and !forceLayerCloneDebug() and !debugLastRowEnabled() and
            !debugTensorStatsEnabled()) layers else 0;
    } else 0;
    const stream_first_layers: usize = if (prefill_stream_layers != 0) prefill_stream_layers else if (comptime build_options.enable_metal) blk: {
        const layers = metal_compute_mod.MetalCompute.lightOnStreamFirstLayers(cb);
        // Only the explicit native greedy-stream owner may lend its frame.
        // Ordinary borrowed frames retain the existing no-submit contract.
        const can_stream_frame = qwen_frame.owns or
            (metal_compute_mod.MetalCompute.lightOnGpuGreedyStreamEnabled(cb) and
                cb.decoderRuntimeHasActiveFrame() and !metal_compute_mod.MetalCompute.lightOnHasSubmittedFrame(cb));
        break :blk if (lightOnForwardSplitEligible(config, batch, isDecodeStep(decode_context), can_stream_frame, layers) and
            metal_compute_mod.MetalCompute.lightOnPreparedStreamReady(cb, config, batch)) layers else 0;
    } else 0;
    const stream_chunks = prefill_stream_layers != 0 or (if (comptime build_options.enable_metal) metal_compute_mod.MetalCompute.lightOnStreamChunksEnabled(cb) else false);
    // A Qwen3.5 prompt that is one frame used to reach the device only after
    // the host had encoded every layer of it: about 15 ms of a 0.8B page
    // prompt with the device idle. Each layer's commands now go to the device
    // when the layer is encoded; the frame, its storage and its one wait are
    // unchanged. `ANTFLY_METAL_DISABLE_QWEN35_PREFILL_STREAM_LAYERS=1`
    // commits the frame whole again.
    const qwen_prefill_stream_layers = qwen_frame.owns and stream_first_layers == 0 and cb.kind() == .metal and
        qwen35_forward_frame and !isDecodeStep(decode_context) and trace_sink == null and
        !getenvBool("ANTFLY_METAL_DISABLE_QWEN35_PREFILL_STREAM_LAYERS");
    if (comptime build_options.enable_metal) metal_compute_mod.MetalCompute.setLightOnExpectedStreamFrames(cb, @intCast(lightOnStreamFrameCount(config.num_hidden_layers, stream_first_layers, stream_chunks)));
    // At most one submitted prefix and one active suffix exist. Drain the
    // submitted prefix on every exit before releasing any borrowed context.
    var qwen_pending: @import("../execution/submission.zig").Pending = .{ .backend = cb };
    const borrowed_stream = stream_first_layers != 0 and !qwen_frame.owns;
    defer {
        qwen_pending.wait() catch {
            if (qwen_pending.active) platform.inference_process_supervisor.restartWorker();
        };
    }

    if (a4b_frame.owns) {
        try deferred_a4b_hidden_frees.ensureTotalCapacity(
            allocator,
            config.num_hidden_layers * 2 + 2,
        );
    }

    var a4b_moe_checkpoint_started = false;
    if (cb.kind() == .metal and isDecodeStep(decode_context) and
        getenvBool("ANTFLY_INFERENCE_METAL_TRACE_EXPERT_SLOT_CHECKPOINT"))
    {
        std.log.info("Metal expert checkpoint frame needed={} owned={} foreign={} intermediate_output={} trace={} weight_overrides={}", .{
            frame_needed,                                      a4b_frame.owns, a4b_frame.foreign, pre_norm_out != null, trace_sink != null,
            !layer0DecoderOverridesEmpty(effective_overrides),
        });
    }
    if (frame_needed and a4b_frame.owns and pre_norm_out == null and trace_sink == null and
        layer0DecoderOverridesEmpty(effective_overrides))
    {
        const top_k: usize = @intCast(config.num_experts_per_tok);
        a4b_moe_checkpoint_started = try cb.decoderRuntimeBeginMoeCheckpoint(
            config.num_hidden_layers,
            top_k,
        );
        if (a4b_moe_checkpoint_started) {
            // A real device copy is required: a retained tensor view would
            // alias storage that decoder ops are allowed to recycle.
            a4b_replay_checkpoint = (try cb.copyTensorFromBackend(cb, hidden)) orelse
                return error.A4bMoeCheckpointCopyUnavailable;
        }
    }

    // The reserved carrier copies every layer result into alternating fixed
    // buffers. Those copies are useful for per-layer frames, but inside this
    // cross-layer frame they add one blit and a long dependency chain per
    // layer. Let the naturally device-resident result flow directly instead.
    // A shared-KV suffix can change the row count. An unnormalized return
    // must also outlive reuse of both runtime-owned banks.
    // Without an owned stack frame, direct handoff requires the per-layer
    // frames to retire before the next layer can recycle the hidden buffer.
    const direct_prefill_hidden = a4b_metal_prefill and getenvBool("ANTFLY_INFERENCE_METAL_PREFILL_DIRECT_HIDDEN") and
        !cb.decoderRuntimeHasActiveFrame() and !cb.decoderRuntimeHasSubmittedFrame();
    var reserved_hidden: ?ReservedHiddenCarrier = if (a4b_frame.owns or direct_prefill_hidden or !final_norm or shared_boundary != null)
        null
    else
        try ReservedHiddenCarrier.init(cb, hidden, total, hidden_size);
    errdefer if (reserved_hidden) |*carrier| carrier.deinit(cb);
    if (reserved_hidden) |*carrier| {
        cb.free(hidden);
        hidden = carrier.active();
        owns_hidden = false;
    }
    try cb.debugCudaTraceTensor("gpt.decoder_input", hidden);
    if (!isDecodeStep(decode_context)) {
        try maybeGemma4PromptSnapshotTensor(cb, allocator, config, "input", hidden, hidden_size);
    }
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "input", null, hidden, hidden_size);

    // 3. Decoder blocks
    const eval_stride = decoderLayerEvalStride(config, decode_context);
    prefetchGemmaCudaLayerWindow(cb, config, 0);
    if (trace_cpu) metalPrefillTimestamp("first_layer_begin", trace_rows);
    // A planned chunk's last donor layer writes every row's keys and values
    // but only the rows the shared layers read go on: none for a chunk whose
    // output is the KV, else the last row's 32-row tile and at least 64 rows
    // before it, so the last row takes the kernels a full chunk does.
    const full_rows = total;
    var donor_tail_context: DecodeContext = undefined;
    const donor_tail_rows: ?usize = if (shared_boundary) |boundary| rows: {
        const dc = decode_context orelse break :rows null;
        if (dc.plain_kv == null or boundary == 0 or batch != 1) break :rows null;
        if (output == .kv_only) break :rows 0;
        if (total < 128) break :rows null;
        break :rows total - @min(total - 1, (total - 64) / 32 * 32);
    } else null;
    if (donor_tail_rows) |rows| {
        donor_tail_context = decode_context.?.*;
        donor_tail_context.plain_kv_output_rows = rows;
    }
    for (0..config.num_hidden_layers) |layer| {
        if (shared_boundary != null and layer == shared_boundary.?) {
            if (output == .kv_only) break;
            const last_hidden = try cb.sliceRows2D(allocator, hidden, total - 1, 1, hidden_size);
            if (last_hidden != hidden) selected_hidden_owner = hidden;
            hidden = last_hidden;
            if (ple_vectors) |ple| {
                const width = try std.math.mul(usize, config.ple_hidden_size, config.num_hidden_layers);
                selected_ple = try cb.sliceRows2D(allocator, ple, full_rows - 1, 1, width);
                layer_ple = selected_ple;
            }
            shared_context = sharedKvLastRowContext(decode_context.?.*);
            layer_context = &shared_context;
            total = 1;
        }
        prefetchGemmaCudaLayerWindow(cb, config, layer + 1);
        const layer_started_at = monotonicNowNs();
        if (prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill) {
            debugPrint("prefill-trace: gpt decoderBlock layer={d} start\n", .{layer});
        }
        const num_kv_heads = config.effectiveKVHeadsForLayer(layer);
        const head_dim = config.effectiveHeadDimForLayer(layer);
        const donor_tail = donor_tail_rows != null and layer + 1 == shared_boundary.?;
        const block_hidden = try decoderBlock(
            cb,
            allocator,
            config,
            hidden,
            batch,
            seq_len,
            num_kv_heads,
            head_dim,
            layer,
            if (donor_tail) &donor_tail_context else layer_context,
            layer_ple,
            &effective_overrides,
            layer0_attn_norm_pending,
            layer0_fused_qkv_pending,
            layer0_q_pending,
            layer0_k_pending,
            layer0_v_pending,
            trace_sink,
        );
        if (layer + 1 == config.num_hidden_layers) {
            if (layer_context) |dc| if (dc.packed_terminal_rows) |terminal| {
                if (terminal.applied) {
                    // The fixed banks still own the full prefix. Transfer the
                    // input to ordinary cleanup before publishing fewer rows.
                    if (reserved_hidden != null) {
                        hidden = ReservedHiddenCarrier.takeActive(&reserved_hidden, cb);
                        owns_hidden = true;
                    }
                    total = terminal.indices.len;
                    if (terminal.discard_output) {
                        // The terminal layer wrote all pages and returned an owned,
                        // empty device view. No normalization/output is requested.
                        errdefer cb.free(block_hidden);
                        try finishQwenForwardFrame(cb, track_prefill, &qwen_frame, &qwen_pending);
                        cb.free(hidden);
                        owns_hidden = false;
                        return .{ .hidden = block_hidden, .total_rows = 0 };
                    }
                }
            };
        }
        if (trace_cpu and layer == 0) metalPrefillTimestamp("first_layer_encoded", trace_rows);
        var new_hidden = block_hidden;
        var owns_new_hidden = new_hidden != hidden;
        errdefer if (owns_new_hidden) cb.free(new_hidden);
        if (try applyQwen3VlDeepstack(cb, allocator, config, block_hidden, total, layer, decode_context)) |injected| {
            if (injected != block_hidden and block_hidden != hidden) {
                cb.free(block_hidden);
                owns_new_hidden = false;
            }
            new_hidden = injected;
            owns_new_hidden = new_hidden != hidden;
        }
        if (donor_tail) total = @min(total, @max(donor_tail_rows.?, 1));
        if (layer == 0) layer0_attn_norm_pending = null;
        if (layer == 0) layer0_fused_qkv_pending = null;
        if (layer == 0) layer0_q_pending = null;
        if (layer == 0) layer0_k_pending = null;
        if (layer == 0) layer0_v_pending = null;
        if (reserved_hidden) |*carrier| {
            try carrier.replaceActive(cb, new_hidden);
            owns_new_hidden = false;
            hidden = carrier.active();
            owns_hidden = false;
        } else {
            if (new_hidden != hidden) {
                if (a4b_frame.owns)
                    deferred_a4b_hidden_frees.appendAssumeCapacity(hidden)
                else if (donor_tail and donor_tail_rows.? == 0 and selected_hidden_owner == null)
                    // A donor layer that only wrote returns a row of its input.
                    selected_hidden_owner = hidden
                else
                    cb.free(hidden);
            }
            hidden = new_hidden;
            owns_hidden = true;
            owns_new_hidden = false;
        }
        if (cb.kind() == .metal and forceLayerCloneDebug()) {
            const cloned_hidden = try cloneTensorMaterialized(cb, allocator, hidden);
            if (owns_hidden) {
                if (a4b_frame.owns)
                    deferred_a4b_hidden_frees.appendAssumeCapacity(hidden)
                else
                    cb.free(hidden);
            }
            hidden = cloned_hidden;
            owns_hidden = true;
        }
        if (group_prefill_layers and a4b_frame.owns and (layer + 1) % prefill_frame_layers == 0 and layer + 1 < config.num_hidden_layers) {
            if (trace_cpu) metalPrefillTimestamp("frame_finish_begin", trace_rows);
            try a4b_frame.finish();
            for (deferred_a4b_hidden_frees.items) |tensor| cb.free(tensor);
            deferred_a4b_hidden_frees.clearRetainingCapacity();
            try cb.checkExecutionControl();
            a4b_frame = try Submission.beginDecoder(cb, .prefill, false, false);
        } else if (group_prefill_layers and a4b_frame.owns and stream_prefill_layers and layer + 1 < config.num_hidden_layers) {
            // Hand the device this layer while the host encodes the next:
            // a stack that is committed whole leaves the device idle for the
            // encode and the scheduling of all of it.
            cb.decoderRuntimeStreamFrame();
        }
        if (qwen_prefill_stream_layers and layer + 1 < config.num_hidden_layers) cb.decoderRuntimeStreamFrame();
        if (lightOnStreamBoundary(layer + 1, config.num_hidden_layers, stream_first_layers, stream_chunks)) {
            try cb.checkExecutionControl();
            // Finish the prior submitted group before promoting this active
            // group. Only the existing two storage banks can be in flight.
            try qwen_pending.wait();
            if (borrowed_stream) {
                try qwen_pending.submitBorrowed();
                if (!try cb.decoderRuntimeBeginFrame()) return error.StreamedForwardFrameUnavailable;
            } else {
                try qwen_frame.submitInto(&qwen_pending);
                qwen_frame = try Submission.beginPipelined(cb);
                if (!qwen_frame.owns) return error.StreamedForwardFrameUnavailable;
            }
            // Preserve the prefill BF16 input policy across every new group.
            try cb.decoderRuntimeSetActiveFrameRegime(if (prefill_stream_layers != 0) .prefill else .decode);
            if (comptime build_options.enable_metal) {
                if (prefill_stream_layers != 0) {
                    metal_compute_mod.MetalCompute.noteLightOnPrefillStreamSplit(cb);
                } else {
                    if (metal_compute_mod.MetalCompute.lightOnGpuGreedyStreamEnabled(cb) and
                        @import("antfly_platform").env.getenvBoolDefault("ANTFLY_LIGHTONOCR3_TOKEN_ENCODER", true))
                        _ = try cb.decoderRuntimeBeginPlannedComputeScope();
                    metal_compute_mod.MetalCompute.noteLightOnStreamSplit(cb);
                }
            }
        }
        // Materialize layer groups on lazy backends when the policy asks for a
        // bounded graph. Dense decode can leave this disabled and let the final
        // token read force evaluation of the full stack.
        if (shouldEvalDecoderLayer(eval_stride, layer, config.num_hidden_layers)) {
            const eval_started_at = monotonicNowNs();
            try cb.evalTensor(hidden);
            debug_timing_stats.eval_nanos += @intCast(monotonicNowNs() - eval_started_at);
            debug_timing_stats.eval_count += 1;
        }
        try maybeDebugLayerTensorLastRow(cb, allocator, layer, "out", hidden, hidden_size);
        try maybeDebugLayerTensor(cb, allocator, layer, "out", hidden);
        if (!isDecodeStep(decode_context)) {
            try maybeGemma4PromptSnapshotLayer(cb, allocator, config, layer, "out", hidden, hidden_size);
        }
        try maybeCaptureActivationTrace(trace_sink, cb, allocator, "out", layer, hidden, hidden_size);
        if (prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill) {
            debugPrint("prefill-trace: gpt decoderBlock layer={d} done\n", .{layer});
        }
        if (cudaPrefillProfileEnabled() and cb.kind() == .cuda and ((layer + 1) % cudaPrefillProfileIntervalLayers() == 0 or layer + 1 == config.num_hidden_layers)) {
            debugPrint("cuda_prefill_layer: layer={d} elapsed_ms={d}\n", .{ layer, (monotonicNowNs() - layer_started_at) / std.time.ns_per_ms });
            cb.debugProfileCheckpoint("decoder_layer", layer);
        }
        if (cudaPrefillStopLayer()) |stop_layer| {
            if (cb.kind() == .cuda and stop_layer > 0 and layer + 1 >= stop_layer) {
                if (cudaPrefillProfileEnabled()) cb.debugProfileCheckpoint("stop_layer", layer);
                return error.CudaPrefillStopLayerReached;
            }
        }
    }

    var captured_pre_norm = false;
    errdefer if (captured_pre_norm) {
        if (pre_norm_out) |out| cb.free(out.*);
    };
    if (pre_norm_out) |out| {
        out.* = try cloneTensorMaterialized(cb, allocator, hidden);
        captured_pre_norm = true;
    }
    if (!isDecodeStep(decode_context)) {
        try maybeGemma4PromptSnapshotTensor(cb, allocator, config, "pre_final_norm", hidden, hidden_size);
    }
    try cb.debugCudaTraceTensor("gpt.pre_final_norm", hidden);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "pre_final_norm", null, hidden, hidden_size);

    // 4. Final layer norm
    if (!is_freestanding and prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill) {
        debugPrint("prefill-trace: gpt final norm start\n", .{});
    }
    const final_hidden = if (final_norm) try applyFinalNormInternal(cb, allocator, config, hidden, null, trace_sink == null and decode_context != null and decode_context.?.prepared_lighton_decode) else hidden;
    if (reserved_hidden) |*carrier| {
        carrier.deinit(cb);
        reserved_hidden = null;
        owns_hidden = true;
    } else if (final_hidden != hidden) {
        if (a4b_frame.owns)
            deferred_a4b_hidden_frees.appendAssumeCapacity(hidden)
        else
            cb.free(hidden);
    }
    hidden = final_hidden;
    try finishQwenForwardFrame(cb, track_prefill, &qwen_frame, &qwen_pending);
    if (!is_freestanding and prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill) {
        debugPrint("prefill-trace: gpt final norm done\n", .{});
    }
    try maybeDebugTensorLastRow(cb, allocator, "final_norm", hidden, hidden_size);
    try maybeDebugTensor(cb, allocator, "final_norm_full", hidden);
    if (!isDecodeStep(decode_context)) {
        try maybeGemma4PromptSnapshotTensor(cb, allocator, config, "final_norm", hidden, hidden_size);
    }
    try cb.debugCudaTraceTensor("gpt.final_hidden", hidden);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "final_norm", null, hidden, hidden_size);
    if (a4b_frame.owns) {
        if (trace_cpu) metalPrefillTimestamp("frame_finish_begin", trace_rows);
        try a4b_frame.finish();
        for (deferred_a4b_hidden_frees.items) |tensor| cb.free(tensor);
        deferred_a4b_hidden_frees.clearRetainingCapacity();
        const replay_required = if (a4b_moe_checkpoint_started)
            try cb.decoderRuntimeFinishMoeCheckpoint()
        else
            false;
        a4b_moe_checkpoint_started = false;
        if (replay_required) {
            const replay_input = a4b_replay_checkpoint orelse return error.A4bMoeCheckpointCopyUnavailable;
            a4b_replay_checkpoint = null;
            if (owns_hidden) cb.free(hidden);
            owns_hidden = false;
            try cb.decoderRuntimeSetMoeReplayMode(true);
            defer cb.decoderRuntimeSetMoeReplayMode(false) catch {};
            // Replay uses the identical decode context and token position.
            // Metal paged-KV writes are positional overwrites, and their
            // SlotBinding commit accepts equal token/position watermarks; no
            // host sequence/page counters are advanced by this recursive
            // forward. Keep that invariant explicit because replay correctness
            // depends on it.
            return forwardFinalHiddenTensorFromPositionedEmbeddingsWithOptionalLayer0Overrides(
                cb,
                allocator,
                config,
                replay_input,
                overrides,
                batch,
                seq_len,
                decode_context,
                ple_vectors,
                pre_norm_out,
                trace_sink,
            );
        }
    }

    return .{
        .hidden = hidden,
        .total_rows = total,
    };
}

/// Run encoder-style forward pass (return hidden states, not logits).
/// Used for embedding extraction from decoder-only models.
pub fn hiddenForward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) ![]f32 {
    const hidden = try hiddenForwardResident(cb, allocator, config, input_ids, batch, seq_len, decode_context);
    defer cb.free(hidden);
    return cb.toFloat32(hidden, allocator);
}

/// Host F32 hidden states with an optional intermediate-layer tap.
/// `last_hidden_state` is the output after the final norm, `[batch, seq, H]`.
/// `tap` is HF `hidden_states[k]`: the residual stream after 0-based decoder
/// layer `k - 1`, before the final norm, same geometry. Null when no tap was
/// requested.
pub const TappedHidden = struct {
    last_hidden_state: []f32,
    tap: ?[]f32,

    pub fn deinit(self: *TappedHidden, allocator: std.mem.Allocator) void {
        allocator.free(self.last_hidden_state);
        if (self.tap) |values| allocator.free(values);
        self.* = undefined;
    }
};

/// Resident variant of `TappedHidden`: the final hidden stays on the backend,
/// the tap is already a host F32 copy (taken right after its layer ran).
pub const TappedResident = struct {
    hidden: CT,
    tap: ?[]f32,
};

/// `hiddenForward` plus HF `hidden_states[tap_layer]` as a second host tensor.
/// `tap_layer` must be in `1..=num_hidden_layers` (`0`, the embeddings, is not
/// served); a null tap takes exactly the `hiddenForward` path.
pub fn hiddenForwardTapped(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    tap_layer: ?usize,
) !TappedHidden {
    return hiddenForwardTappedWithLora(cb, allocator, config, input_ids, batch, seq_len, decode_context, tap_layer, null);
}

/// `hiddenForwardTapped` with optional run-scoped q/v adapters (`EncoderLora`,
/// one entry per layer). A null adapter set takes exactly the plain path.
pub fn hiddenForwardTappedWithLora(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    tap_layer: ?usize,
    lora: ?*const EncoderLora,
) !TappedHidden {
    if (lora) |set| if (config.family != .qwen3 or set.layers.len != config.num_hidden_layers) return error.UnsupportedEncoderLora;
    const resident = try hiddenForwardResidentWithOverridesTapped(cb, allocator, config, input_ids, batch, seq_len, decode_context, .{ .encoder_lora = lora }, tap_layer);
    defer cb.free(resident.hidden);
    errdefer if (resident.tap) |values| allocator.free(values);
    const last_hidden_state = try cb.toFloat32(resident.hidden, allocator);
    return .{ .last_hidden_state = last_hidden_state, .tap = resident.tap };
}

pub fn hiddenForwardResident(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
) !CT {
    return hiddenForwardResidentWithOverrides(cb, allocator, config, input_ids, batch, seq_len, decode_context, .{});
}

/// Dense Qwen3's prepared prefill has RMS-normalized Q/K, full causal
/// attention and gated SiLU FFNs. Admit only the geometry/semantics the
/// resident graph actually implements; other configurations keep eager ops.
pub fn denseQwen3PrefillEligible(config: Config) bool {
    if (config.family != .qwen3 or config.usesMoe() or config.hasPle() or config.isMultimodal()) return false;
    if (config.num_hidden_layers == 0 or config.num_hidden_layers > 256 or
        config.hidden_size == 0 or config.num_attention_heads == 0 or config.intermediate_size == 0) return false;
    if (config.num_kv_shared_layers != 0 or config.global_head_dim != 0 or
        config.num_global_key_value_heads != 0 or config.sliding_window != 0) return false;
    if (config.norm_type != .rms_norm or config.position_encoding != .rope or config.activation != .silu or
        config.norm_weight_offset != 0 or config.attention_k_eq_v or config.mrope_interleaved) return false;
    if (config.attention_head_dim == 0 and config.hidden_size % config.num_attention_heads != 0) return false;
    const head_dim = config.headDim();
    if (head_dim == 0 or head_dim % 2 != 0 or config.num_attention_heads % config.effectiveKVHeads() != 0) return false;
    if (!std.math.isFinite(config.norm_eps) or config.norm_eps <= 0 or
        !std.math.isFinite(config.rope_theta) or config.rope_theta <= 0 or
        !std.math.isFinite(config.rope_freq_scale) or config.rope_freq_scale <= 0 or
        !std.math.isFinite(config.rope_partial_factor) or config.rope_partial_factor <= 0 or config.rope_partial_factor > 1) return false;
    return true;
}

fn lightOnForwardSplitEligible(config: Config, batch: usize, decode: bool, owns_frame: bool, layers: usize) bool {
    return decode and owns_frame and batch >= 2 and batch <= 64 and layers >= 1 and layers <= 16 and
        layers < config.num_hidden_layers and config.hasQwen35VisionArchitectureContract() and
        ((config.hidden_size == 1024 and config.num_hidden_layers == 24) or
            (config.hidden_size == 2560 and config.num_hidden_layers == 32));
}

fn finishQwenForwardFrame(cb: *const ComputeBackend, track_prefill: bool, frame: *@import("../execution/submission.zig").Scope, pending: *@import("../execution/submission.zig").Pending) !void {
    if (!frame.owns) return;
    try pending.wait();
    try frame.finish();
    if (comptime build_options.enable_metal) {
        if (track_prefill) metal_compute_mod.MetalCompute.noteLightOnPrefillComplete(cb);
    }
}

fn lightOnPrefillSplitEligible(config: Config, batch: usize, query: usize, paged_prefill: bool, owns_frame: bool, layers: usize) bool {
    return paged_prefill and owns_frame and batch == 1 and query > 1 and query <= 1024 and
        config.recurrent_device_only_state and layers >= 1 and layers <= 16 and
        layers < config.num_hidden_layers and config.hasQwen35VisionArchitectureContract() and
        ((config.hidden_size == 1024 and config.num_hidden_layers == 24) or
            (config.hidden_size == 2560 and config.num_hidden_layers == 32));
}

test "LightOnOCR3 prefill streaming preserves prompt and frame eligibility" {
    try built_architectures.skipUnless(.gpt);
    inline for (.{ "../models/testdata/lightonocr3/config.json", "../models/testdata/lightonocr3/config-4b.json" }) |path| {
        var config = try gpt_config.parseConfig(std.testing.allocator, @embedFile(path));
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 1, 512, true, true, 8));
        config.recurrent_device_only_state = true;
        for ([_]usize{ 2, 432, 554, 662, 1024 }) |query| {
            for ([_]usize{ 1, 2, 4, 8, 16 }) |layers| {
                try std.testing.expect(lightOnPrefillSplitEligible(config, 1, query, true, true, layers));
                try std.testing.expectEqual(1 + (config.num_hidden_layers - 1) / layers, lightOnStreamFrameCount(config.num_hidden_layers, layers, true));
            }
        }
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 2, 512, true, true, 8));
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 1, 1, true, true, 8));
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 1, 1025, true, true, 8));
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 1, 512, false, true, 8));
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 1, 512, true, false, 8));
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 1, 512, true, true, 0));
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 1, 512, true, true, 17));
        config.family = .qwen3;
        try std.testing.expect(!lightOnPrefillSplitEligible(config, 1, 512, true, true, 8));
    }
}

fn lightOnStreamFrameCount(total_layers: usize, first_layers: usize, chunks: bool) usize {
    if (first_layers == 0 or first_layers >= total_layers) return 1;
    return if (chunks) 1 + (total_layers - 1) / first_layers else 2;
}

fn lightOnStreamBoundary(completed_layers: usize, total_layers: usize, first_layers: usize, chunks: bool) bool {
    if (first_layers == 0 or completed_layers == 0 or completed_layers >= total_layers) return false;
    return if (chunks) completed_layers % first_layers == 0 else completed_layers == first_layers;
}

test "LightOnOCR3 rolling chunks omit empty final frames and preserve prefix mode" {
    try built_architectures.skipUnless(.gpt);
    var boundaries: [32]usize = undefined;
    var count: usize = 0;
    for (0..33) |completed| {
        if (lightOnStreamBoundary(completed, 32, 4, true)) {
            boundaries[count] = completed;
            count += 1;
        }
    }
    try std.testing.expectEqualSlices(usize, &.{ 4, 8, 12, 16, 20, 24, 28 }, boundaries[0..count]);
    try std.testing.expectEqual(@as(usize, 8), lightOnStreamFrameCount(32, 4, true));
    try std.testing.expectEqual(@as(usize, 6), lightOnStreamFrameCount(24, 4, true));
    try std.testing.expectEqual(@as(usize, 7), lightOnStreamFrameCount(32, 5, true));
    try std.testing.expectEqual(@as(usize, 32), lightOnStreamFrameCount(32, 1, true));
    try std.testing.expectEqual(@as(usize, 2), lightOnStreamFrameCount(24, 16, true));
    try std.testing.expectEqual(@as(usize, 2), lightOnStreamFrameCount(32, 4, false));
    try std.testing.expect(!lightOnStreamBoundary(8, 32, 4, false));
    try std.testing.expect(lightOnStreamBoundary(4, 32, 4, false));
    try std.testing.expect(!lightOnStreamBoundary(32, 32, 4, true));
    try std.testing.expectEqual(@as(usize, 1), lightOnStreamFrameCount(32, 0, true));
    try std.testing.expectEqual(@as(usize, 1), lightOnStreamFrameCount(0, 4, true));
}

fn decoderOverridesWithCleanup(overrides: Layer0DecoderOverrides, decode: ?*const DecodeContext) Layer0DecoderOverrides {
    if (overrides.cleanup != null) return overrides;
    const context = decode orelse return overrides;
    if (context.cleanup.boundary == null and context.cleanup.operation == null and !context.cleanup.outside_execution) return overrides;
    var current = overrides;
    current.cleanup = &context.cleanup;
    return current;
}

inline fn validateForwardCleanup(cb: *const ComputeBackend, cleanup: ?*const @import("../execution/cleanup_context.zig").Context) !void {
    return validateDecoderForwardCleanup(cb, cleanup, null);
}

inline fn validateDecoderForwardCleanup(cb: *const ComputeBackend, cleanup: ?*const @import("../execution/cleanup_context.zig").Context, decode: ?*const DecodeContext) !void {
    if (cleanup) |current| {
        if (current.outside_execution or current.boundary == null) return error.MissingCurrentCleanupEpoch;
        if (comptime build_options.enable_cuda) if (decode) |context| if (context.dense_ffn_program) |program| if (cb.kind() == .cuda) {
            // A private Model/cohort receiver has no Engine token. Its actual
            // program independently validates the receiving Session and held
            // waiter/cohort before any SDK work; B is metadata retirement only.
            try @import("../ops/cuda/cuda_compute.zig").CudaCompute.validateDenseDecoderCleanup(cb, program, current.*);
            return;
        };
        _ = try current.operationFor(cb);
    }
}

fn freeTensorWithCleanup(cb: *const ComputeBackend, tensor: CT, cleanup: ?*const @import("../execution/cleanup_context.zig").Context) void {
    if (cleanup) |current| cb.freeWithCleanup(tensor, current.*) else cb.free(tensor);
}

pub const DenseQwen3PrefillOptions = struct {
    /// Actual caller cleanup B, explicitly forwarded by this invocation.
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context = null,
    /// Optional flattened rows, one per right-padded sequence. Gathering is
    /// encoded in the same frame; only these rows leave the resident graph.
    output_rows: ?[]const i64 = null,
    /// Borrowed [1, hidden_size] yes-minus-no head, prepared before the frame.
    /// The caller retains it until this synchronous operation returns.
    score_weight: ?CT = null,
    /// Embedding-only L2 tail, encoded before the decoder frame is submitted.
    /// Requires selected rows and cannot be combined with a score head.
    normalize_selected_rows: bool = false,
    profile: bool = false,
};

fn denseQwen3RightPaddingValid(mask: anytype, batch: usize, seq_len: usize) bool {
    const total = std.math.mul(usize, batch, seq_len) catch return false;
    if (batch == 0 or seq_len == 0 or mask.len != total) return false;
    for (0..batch) |b| {
        var active: usize = 0;
        var padding = false;
        for (mask[b * seq_len ..][0..seq_len]) |value| {
            if (value == 0) {
                padding = true;
            } else if (value == 1 and !padding) {
                active += 1;
            } else return false;
        }
        if (active == 0) return false;
    }
    return true;
}

/// Shared synchronous hidden-state prefill for text embeddings and reranking.
/// A null result means the prepared contract was declined and the caller may
/// use its generic path. Every started frame is completed or cancelled before
/// returning, including partial execution and tail errors. Request tensors
/// stay alive through that boundary; no frame borrows caller scratch later.
pub fn tryDenseQwen3Prefill(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    attention_mask: anytype,
    batch: usize,
    seq_len: usize,
    options: DenseQwen3PrefillOptions,
) !?CT {
    try validateForwardCleanup(cb, options.cleanup);
    try cb.checkExecutionControl();
    if (cb.kind() != .metal or !denseQwen3PrefillEligible(config) or
        getenvBool("ANTFLY_METAL_DISABLE_QWEN3_PREPARED_PREFILL")) return null;
    const total = std.math.mul(usize, batch, seq_len) catch return error.ShapeMismatch;
    if (input_ids.len != total) return error.ShapeMismatch;
    if (options.normalize_selected_rows and (options.output_rows == null or options.score_weight != null)) return error.ShapeMismatch;
    if (total <= 1 or !denseQwen3RightPaddingValid(attention_mask, batch, seq_len)) return null;
    if (options.output_rows) |rows| {
        if (rows.len != batch) return error.ShapeMismatch;
        for (rows, 0..) |row, b| {
            const flat = std.math.cast(usize, row) orelse return error.ShapeMismatch;
            if (flat < b * seq_len or flat >= (b + 1) * seq_len or attention_mask[flat] != 1) return error.ShapeMismatch;
            // Only the final active row is qualified for a selected task tail.
            if (flat + 1 < (b + 1) * seq_len and attention_mask[flat + 1] != 0) return error.ShapeMismatch;
        }
    } else if (options.score_weight != null) return error.ShapeMismatch;

    const row_indices = if (options.output_rows != null) try allocator.alloc(u32, batch) else null;
    defer if (row_indices) |indices| allocator.free(indices);
    if (options.output_rows) |rows| {
        for (rows, row_indices.?) |row, *index| {
            index.* = std.math.cast(u32, row) orelse return null;
            // The shared gather kernel represents row IDs as F32.
            if (index.* > 1 << 24) return null;
        }
    }

    const prepared = try cb.decoderRuntimePrepareOrReuseTextPrefill(allocator, config, config.num_hidden_layers);
    if (!prepared.prepared) return null;
    try cb.checkExecutionControl();
    var layer_storage: [256]ops.DecoderRuntimeLayerSpec = undefined;
    const layers = try decoder_gated_runtime.fillDenseQwen3LayerSpecs(config, config.num_hidden_layers, &layer_storage);
    if (!try cb.decoderRuntimePlanPrefillFrame(&.{
        .contract = .qwen3_dense_text_prefill,
        .layer_count = layers.len,
        .rows = total,
        .batch = batch,
        .seq_len = seq_len,
        .hidden_size = config.hidden_size,
        .vocab_size = config.vocab_size,
        .num_attention_heads = config.num_attention_heads,
        .global_head_dim = 0,
        .ple_hidden_size = 0,
        .final_norm_slot = decoder_gated_runtime.finalNormSlot(config.num_hidden_layers),
        .final_lm_head_slot = 0,
        .include_tail = false,
        .layers = layers,
    })) return null;

    if (options.score_weight) |weight| {
        // Slot preparation may read a device-produced difference weight back
        // to the host. Finish that before the frame so the compact head does
        // not split the decoder submission. A backend without this optional
        // callback keeps the established linearNoBias fallback below.
        _ = try cb.decoderRuntimeEnsureLinearSlot(&.{
            .weight = weight,
            .bias = null,
            .in_dim = config.hidden_size,
            .out_dim = 1,
        });
        try cb.checkExecutionControl();
    }

    const embedding_weight = try getEmbeddingWeight(cb, config);
    defer freeTensorWithCleanup(cb, embedding_weight, options.cleanup);
    const embedded = try cb.embeddingLookup(embedding_weight, input_ids, total, config.hidden_size);
    defer freeTensorWithCleanup(cb, embedded, options.cleanup);
    var graph_hidden: ?CT = null;
    defer if (graph_hidden) |value| freeTensorWithCleanup(cb, value, options.cleanup);
    var selected: ?CT = null;
    defer if (selected) |value| freeTensorWithCleanup(cb, value, options.cleanup);
    var scores: ?CT = null;
    defer if (scores) |value| freeTensorWithCleanup(cb, value, options.cleanup);
    var normalized: ?CT = null;
    defer if (normalized) |value| freeTensorWithCleanup(cb, value, options.cleanup);
    var frame = try @import("../execution/submission.zig").Scope.begin(cb);
    if (!frame.owns) return null;
    // Runs before any tensor defer, including when execution returned false.
    defer frame.deinit();
    if (options.profile) try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
    if (!try cb.decoderRuntimeExecuteGraphCommandPlanFrame(&.{
        .cleanup = options.cleanup,
        .contract = .qwen3_dense_text_prefill,
        .layer_count = layers.len,
        .rows = total,
        .batch = batch,
        .seq_len = seq_len,
        .hidden_size = config.hidden_size,
        .vocab_size = config.vocab_size,
        .num_attention_heads = config.num_attention_heads,
        .global_head_dim = 0,
        .ple_hidden_size = 0,
        .final_norm_slot = decoder_gated_runtime.finalNormSlot(config.num_hidden_layers),
        .norm_eps = config.norm_eps,
        .rope_freq_scale = config.rope_freq_scale,
        .rope_consecutive_pairs = config.rope_layout == .consecutive_pairs,
        .activation = decoderRuntimeActivationKind(config.activation),
        .attention = .{
            .mode = .dense_causal,
            .total_sequence_len = seq_len,
            .query_sequence_len = seq_len,
            .kv_sequence_len = seq_len,
        },
        .hidden = embedded,
        .layers = layers,
        .output_hidden = &graph_hidden,
        .execution_control = cb.execution_control,
    })) return null;
    const hidden = graph_hidden orelse return error.NoOutputTensors;
    try cb.checkExecutionControl();
    if (options.output_rows) |rows| {
        // takeRows reads this exact request tensor. Embedding lookup prepares
        // a persistent table cache whose identity contract is for weights.
        selected = (try cb.takeRows(hidden, row_indices.?, rows.len, config.hidden_size)) orelse return null;
        if (options.score_weight) |weight| {
            scores = try cb.linearNoBias(selected.?, weight, rows.len, config.hidden_size, 1);
        }
        if (options.normalize_selected_rows) {
            normalized = try resident_ops.l2NormalizeLastDimWithCleanup(allocator, cb, selected.?, &.{ @intCast(rows.len), @intCast(config.hidden_size) }, options.cleanup);
        }
    }
    try cb.checkExecutionControl();
    try frame.finish();
    try cb.checkExecutionControl();
    if (scores) |value| {
        scores = null;
        return value;
    }
    if (normalized) |value| {
        normalized = null;
        return value;
    }
    if (selected) |value| {
        selected = null;
        return value;
    }
    graph_hidden = null;
    return hidden;
}

pub fn activeFinalRowIndices(
    comptime T: type,
    allocator: std.mem.Allocator,
    attention_mask: []const T,
    batch: usize,
    seq_len: usize,
) ![]i64 {
    const total = std.math.mul(usize, batch, seq_len) catch
        return error.InvalidRerankerInputShape;
    if (batch == 0 or seq_len == 0 or attention_mask.len != total) {
        return error.InvalidRerankerInputShape;
    }
    const rows = try allocator.alloc(i64, batch);
    errdefer allocator.free(rows);
    for (0..batch) |batch_index| {
        const mask = attention_mask[batch_index * seq_len ..][0..seq_len];
        var active: usize = 0;
        var saw_padding = false;
        for (mask) |value| {
            switch (value) {
                1 => {
                    // Right padding is required: causal active tokens must not
                    // attend to synthetic padding inserted before them.
                    if (saw_padding) return error.InvalidRerankerAttentionMask;
                    active += 1;
                },
                0 => saw_padding = true,
                else => return error.InvalidRerankerAttentionMask,
            }
        }
        if (active == 0) return error.InvalidRerankerAttentionMask;
        const flat_row = std.math.add(
            usize,
            std.math.mul(usize, batch_index, seq_len) catch
                return error.InvalidRerankerInputShape,
            active - 1,
        ) catch return error.InvalidRerankerInputShape;
        rows[batch_index] = std.math.cast(i64, flat_row) orelse
            return error.InvalidRerankerInputShape;
    }
    return rows;
}

fn qwen3VlTextMropePositions(
    allocator: std.mem.Allocator,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
) ![]u32 {
    const total = std.math.mul(usize, batch, seq_len) catch
        return error.InvalidRerankerInputShape;
    if (batch == 0 or seq_len == 0 or attention_mask.len != total) {
        return error.InvalidRerankerInputShape;
    }
    const position_count = std.math.mul(usize, total, 3) catch
        return error.InvalidRerankerInputShape;
    const positions = try allocator.alloc(u32, position_count);
    errdefer allocator.free(positions);
    @memset(positions, 0);

    for (0..batch) |batch_index| {
        const row_base = batch_index * seq_len;
        var logical_position: u32 = 0;
        var saw_padding = false;
        for (attention_mask[row_base..][0..seq_len], 0..) |value, column| {
            switch (value) {
                1 => {
                    if (saw_padding) return error.InvalidRerankerAttentionMask;
                    const flat_row = row_base + column;
                    inline for (0..3) |axis| {
                        positions[axis * total + flat_row] = logical_position;
                    }
                    logical_position = std.math.add(u32, logical_position, 1) catch
                        return error.InvalidRerankerInputShape;
                },
                0 => saw_padding = true,
                else => return error.InvalidRerankerAttentionMask,
            }
        }
        if (logical_position == 0) return error.InvalidRerankerAttentionMask;
    }
    return positions;
}

/// Exact Qwen3 generative-reranker head: select the final active hidden row
/// and keep only `(W_yes - W_no)` on the backend. This avoids materializing
/// the full vocabulary logits and preserves the official pointwise scoring
/// contract for both text-only Qwen3 and Qwen3-VL rerankers.
pub fn qwen3RerankerLogits(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
) ![]f32 {
    if ((config.family != .qwen3 and config.family != .qwen3_vl) or
        qwen3vl_reranker.yes_token_id >= config.vocab_size or
        qwen3vl_reranker.no_token_id >= config.vocab_size)
    {
        return error.UnsupportedRerankerArchitecture;
    }
    const total = std.math.mul(usize, batch, seq_len) catch
        return error.InvalidRerankerInputShape;
    if (input_ids.len != total) return error.InvalidRerankerInputShape;

    const active_rows = try activeFinalRowIndices(i64, allocator, attention_mask, batch, seq_len);
    defer allocator.free(active_rows);
    const profile = getenvBool("ANTFLY_INFERENCE_PROFILE_QWEN3_RERANKER");
    const before = if (profile) cb.debugTimingSnapshot().provider else null;
    var prepared_route = false;
    defer if (before) |previous| {
        const current = cb.debugTimingSnapshot().provider;
        debugPrint("qwen3_reranker_profile: batch={d} seq={d} prepared={} plan_ok={d} plan_fail={d} execute_ok={d} execute_fail={d} hd128={d} frames={d} submits={d} wait_ns={d} gpu_ns={d} readbacks={d} download_bytes={d}\n", .{
            batch,                                                                                   seq_len,                                                                                             prepared_route,
            current.prefill_frame_plan_successes -| previous.prefill_frame_plan_successes,           current.prefill_frame_plan_failures -| previous.prefill_frame_plan_failures,                         current.prefill_frame_execute_successes -| previous.prefill_frame_execute_successes,
            current.prefill_frame_execute_failures -| previous.prefill_frame_execute_failures,       current.metal_dense_causal_hd128_dispatches -| previous.metal_dense_causal_hd128_dispatches,         current.decoder_runtime_frame_begins -| previous.decoder_runtime_frame_begins,
            current.decoder_runtime_frame_submits -| previous.decoder_runtime_frame_submits,         current.decoder_runtime_frame_wait_nanos -| previous.decoder_runtime_frame_wait_nanos,               current.decoder_runtime_frame_gpu_nanos -| previous.decoder_runtime_frame_gpu_nanos,
            current.metal_tensor_to_host_device_calls -| previous.metal_tensor_to_host_device_calls, current.metal_tensor_host_mirror_download_bytes -| previous.metal_tensor_host_mirror_download_bytes,
        });
    };
    if (config.family == .qwen3 and cb.kind() == .metal and denseQwen3PrefillEligible(config) and
        !getenvBool("ANTFLY_METAL_DISABLE_QWEN3_PREPARED_PREFILL"))
    {
        // Build this tiny head outside the frame: its generic fallback may
        // read weights on the host. It is retained until all encoded uses end.
        const difference_weight = try qwen3RerankerDifferenceWeight(cb, allocator, config);
        defer {
            // The synchronous helper submits or cancels before returning.
            // Retire its temporary head slot before the buffer can be reused.
            cb.freeProjectionInput(difference_weight, .transient);
        }
        if (try tryDenseQwen3Prefill(cb, allocator, config, input_ids, attention_mask, batch, seq_len, .{
            .output_rows = active_rows,
            .score_weight = difference_weight,
            .profile = profile,
        })) |scores| {
            prepared_route = true;
            defer cb.free(scores);
            return readQwen3RerankerLogits(cb, allocator, scores, batch);
        }
    }
    const hidden = switch (config.family) {
        .qwen3 => try hiddenForwardResident(
            cb,
            allocator,
            config,
            input_ids,
            batch,
            seq_len,
            null,
        ),
        .qwen3_vl => blk: {
            const mrope_positions = try qwen3VlTextMropePositions(
                allocator,
                attention_mask,
                batch,
                seq_len,
            );
            defer allocator.free(mrope_positions);
            const decode_context = DecodeContext{
                .attention_mode = .full_recompute,
                .total_sequence_len = seq_len,
                .query_sequence_len = seq_len,
                .kv_sequence_len = seq_len,
                // Explicit axis-major positions are required for batches. The
                // scalar rope API cannot infer the head count separately from
                // batch size and therefore cannot reconstruct per-row
                // positions from a flattened tensor.
                .mrope_positions = mrope_positions,
            };
            break :blk try hiddenForwardResident(
                cb,
                allocator,
                config,
                input_ids,
                batch,
                seq_len,
                &decode_context,
            );
        },
        else => unreachable,
    };
    defer cb.free(hidden);
    return qwen3RerankerLogitsFromHiddenRows(
        cb,
        allocator,
        config,
        hidden,
        active_rows,
    );
}

/// Backward-compatible entry point for Qwen3-VL callers that must remain
/// unable to route a text-only Qwen3 checkpoint by accident.
pub fn qwen3VlRerankerLogits(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
) ![]f32 {
    if (config.family != .qwen3_vl) return error.UnsupportedRerankerArchitecture;
    return qwen3RerankerLogits(
        cb,
        allocator,
        config,
        input_ids,
        attention_mask,
        batch,
        seq_len,
    );
}

/// Score one fully expanded Qwen3-VL reranker prompt. `input_embeddings` is
/// consumed on every return path, matching the resident decoder forward
/// ownership contract. The caller must clear its owning optional before the
/// call so later cleanup cannot free the same backend tensor twice.
pub fn qwen3VlRerankerLogitFromMultimodalEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_embeddings: CT,
    seq_len: usize,
    mrope_positions: []const u32,
    visual_mask: []const bool,
    deepstack_embeddings: []const f32,
    deepstack_layer_count: usize,
) !f32 {
    const position_count = std.math.mul(usize, seq_len, 3) catch {
        cb.free(input_embeddings);
        return error.InvalidRerankerInputShape;
    };
    var visual_tokens: usize = 0;
    for (visual_mask) |is_visual| {
        if (is_visual) visual_tokens = std.math.add(usize, visual_tokens, 1) catch {
            cb.free(input_embeddings);
            return error.InvalidDeepstackContext;
        };
    }
    const feature_stride = std.math.mul(usize, visual_tokens, config.hidden_size) catch {
        cb.free(input_embeddings);
        return error.InvalidDeepstackContext;
    };
    const expected_deepstack = std.math.mul(usize, feature_stride, deepstack_layer_count) catch {
        cb.free(input_embeddings);
        return error.InvalidDeepstackContext;
    };
    if (config.family != .qwen3_vl or seq_len == 0 or
        mrope_positions.len != position_count or visual_mask.len != seq_len or
        visual_tokens == 0 or deepstack_layer_count == 0 or
        deepstack_embeddings.len != expected_deepstack)
    {
        cb.free(input_embeddings);
        return error.InvalidRerankerInputShape;
    }

    const decode_context = DecodeContext{
        .attention_mode = .full_recompute,
        .total_sequence_len = seq_len,
        .query_sequence_len = seq_len,
        .kv_sequence_len = seq_len,
        .mrope_positions = mrope_positions,
        .qwen3vl_visual_mask = visual_mask,
        .qwen3vl_deepstack_embeddings = deepstack_embeddings,
        .qwen3vl_deepstack_layer_count = deepstack_layer_count,
    };
    const hidden = try hiddenForwardFromEmbeddingsResident(
        cb,
        allocator,
        config,
        input_embeddings,
        1,
        seq_len,
        &decode_context,
        null,
    );
    defer cb.free(hidden);
    const final_row = [_]i64{@intCast(seq_len - 1)};
    const result = try qwen3RerankerLogitsFromHiddenRows(
        cb,
        allocator,
        config,
        hidden,
        &final_row,
    );
    defer allocator.free(result);
    if (result.len != 1) return error.InvalidRerankerScoreShape;
    return result[0];
}

fn gatherRerankerHiddenRows(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    hidden: CT,
    active_rows: []const i64,
    hidden_size: usize,
) !CT {
    if (hidden_size == 0 or active_rows.len == 0) return error.InvalidRerankerScoreShape;
    const indices = try allocator.alloc(u32, active_rows.len);
    defer allocator.free(indices);
    var representable = true;
    for (active_rows, indices) |row, *index| {
        const value = std.math.cast(u32, row) orelse {
            representable = false;
            continue;
        };
        index.* = value;
        if (value > 1 << 24) representable = false;
    }
    if (representable) {
        if (try cb.takeRows(hidden, indices, active_rows.len, hidden_size)) |selected| return selected;
    }
    // Unsupported gathers retain a synchronous host fallback. Do not use the
    // embedding-table cache for transient hidden-state tensors: a reused raw
    // buffer handle is not a persistent model-weight identity.
    const source = try cb.toFloat32(hidden, allocator);
    defer allocator.free(source);
    if (source.len % hidden_size != 0) return error.InvalidRerankerScoreShape;
    const count = std.math.mul(usize, active_rows.len, hidden_size) catch return error.InvalidRerankerScoreShape;
    const selected = try allocator.alloc(f32, count);
    defer allocator.free(selected);
    for (active_rows, 0..) |row, output_row| {
        const index = std.math.cast(usize, row) orelse return error.InvalidRerankerScoreShape;
        if (index >= source.len / hidden_size) return error.InvalidRerankerScoreShape;
        @memcpy(selected[output_row * hidden_size ..][0..hidden_size], source[index * hidden_size ..][0..hidden_size]);
    }
    const shape = [_]i32{
        std.math.cast(i32, active_rows.len) orelse return error.InvalidRerankerScoreShape,
        std.math.cast(i32, hidden_size) orelse return error.InvalidRerankerScoreShape,
    };
    return cb.fromFloat32Shape(selected, &shape);
}

fn qwen3RerankerLogitsFromHiddenRows(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    active_rows: []const i64,
) ![]f32 {
    if (active_rows.len == 0) return error.InvalidRerankerScoreShape;
    const final_hidden = try gatherRerankerHiddenRows(cb, allocator, hidden, active_rows, config.hidden_size);
    defer cb.free(final_hidden);

    const difference_weight = try qwen3RerankerDifferenceWeight(cb, allocator, config);
    defer {
        cb.freeProjectionInput(difference_weight, .transient);
    }

    const logits = try cb.linearNoBias(
        final_hidden,
        difference_weight,
        active_rows.len,
        config.hidden_size,
        1,
    );
    defer cb.free(logits);
    return readQwen3RerankerLogits(cb, allocator, logits, active_rows.len);
}

fn readQwen3RerankerLogits(cb: *const ComputeBackend, allocator: std.mem.Allocator, logits: CT, batch: usize) ![]f32 {
    const result = try cb.toFloat32(logits, allocator);
    errdefer allocator.free(result);
    if (result.len != batch) return error.InvalidRerankerScoreShape;
    for (result) |value| {
        if (!std.math.isFinite(value)) return error.NonFiniteRerankerScore;
    }
    return result;
}

fn qwen3RerankerDifferenceRows(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    weights: CT,
    yes_row: i64,
    no_row: i64,
    hidden_size: usize,
) !CT {
    const yes_id = [_]i64{yes_row};
    const no_id = [_]i64{no_row};
    const yes_weight = try cb.embeddingLookup(weights, &yes_id, 1, hidden_size);
    var free_yes_weight = true;
    defer if (free_yes_weight) cb.free(yes_weight);
    const no_weight = try cb.embeddingLookup(weights, &no_id, 1, hidden_size);
    var free_no_weight = true;
    defer if (free_no_weight) cb.free(no_weight);

    return if (try cb.subtractConsumeLeft(yes_weight, no_weight)) |difference| blk: {
        if (difference == yes_weight) free_yes_weight = false;
        if (difference == no_weight) free_no_weight = false;
        break :blk difference;
    } else blk: {
        const yes_host = try cb.toFloat32(yes_weight, allocator);
        defer allocator.free(yes_host);
        const no_host = try cb.toFloat32(no_weight, allocator);
        defer allocator.free(no_host);
        if (yes_host.len != hidden_size or no_host.len != hidden_size) {
            return error.InvalidRerankerScoreShape;
        }
        const difference = try allocator.alloc(f32, hidden_size);
        defer allocator.free(difference);
        for (difference, yes_host, no_host) |*value, yes, no| value.* = yes - no;
        const shape = [_]i32{ 1, @intCast(hidden_size) };
        break :blk try cb.fromFloat32Shape(difference, &shape);
    };
}

/// llama.cpp's Qwen3 reranker conversion stores the exact `yes` and `no`
/// output rows as `cls.output.weight`. Prefer that compact semantic head when
/// present. Safetensors checkpoints retain the original LM head instead, so
/// their established token-row path remains the explicit fallback.
fn qwen3RerankerDifferenceWeight(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
) !CT {
    const classifier = cb.getWeight("cls.output.weight") catch |err| switch (err) {
        error.MissingWeight => null,
        else => return err,
    };
    if (classifier) |weights| {
        defer cb.free(weights);
        return qwen3RerankerDifferenceRows(
            cb,
            allocator,
            weights,
            0,
            1,
            config.hidden_size,
        );
    }

    const lm_head = try getLmHeadWeight(cb, config);
    defer cb.free(lm_head);
    return qwen3RerankerDifferenceRows(
        cb,
        allocator,
        lm_head,
        @intCast(qwen3vl_reranker.yes_token_id),
        @intCast(qwen3vl_reranker.no_token_id),
        config.hidden_size,
    );
}

pub fn hiddenForwardResidentWithOverrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    provided_overrides: Layer0DecoderOverrides,
) !CT {
    const result = try hiddenForwardResidentWithOverridesTapped(cb, allocator, config, input_ids, batch, seq_len, decode_context, provided_overrides, null);
    std.debug.assert(result.tap == null);
    return result.hidden;
}

pub fn hiddenForwardResidentWithOverridesTapped(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    provided_overrides: Layer0DecoderOverrides,
    tap_layer: ?usize,
) !TappedResident {
    const raw_overrides = decoderOverridesWithCleanup(provided_overrides, decode_context);
    try validateDecoderForwardCleanup(cb, raw_overrides.cleanup, decode_context);
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;

    const embed_w = try getEmbeddingWeight(cb, config);
    defer freeTensorWithCleanup(cb, embed_w, raw_overrides.cleanup);
    const embedded = try cb.embeddingLookup(embed_w, input_ids, total, hidden_size);
    try maybeDebugTensorLastRow(cb, allocator, "embed", embedded, hidden_size);
    const hidden = try maybeScaleTokenEmbeddingsWithCleanup(cb, allocator, config, embedded, total, hidden_size, raw_overrides.cleanup);
    if (hidden != embedded) try maybeDebugTensorLastRow(cb, allocator, "embed_scaled", hidden, hidden_size);

    const ple_vectors = try computePleVectors(cb, allocator, config, input_ids, hidden, total);
    defer if (ple_vectors) |pv| freeTensorWithCleanup(cb, pv, raw_overrides.cleanup);

    return hiddenForwardFromEmbeddingsResidentWithOverridesTapped(cb, allocator, config, hidden, batch, seq_len, decode_context, ple_vectors, raw_overrides, tap_layer);
}

pub fn hiddenForwardFromEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) ![]f32 {
    const hidden = try hiddenForwardFromEmbeddingsResident(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors);
    defer cb.free(hidden);
    return cb.toFloat32(hidden, allocator);
}

pub fn hiddenForwardFromEmbeddingsResident(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !CT {
    return hiddenForwardFromEmbeddingsResidentWithOverrides(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors, .{});
}

pub fn hiddenForwardFromEmbeddingsResidentWithOverrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    provided_overrides: Layer0DecoderOverrides,
) !CT {
    const result = try hiddenForwardFromEmbeddingsResidentWithOverridesTapped(cb, allocator, config, hidden_input, batch, seq_len, decode_context, ple_vectors, provided_overrides, null);
    std.debug.assert(result.tap == null);
    return result.hidden;
}

/// `tap_layer` (HF `hidden_states[k]` index, `1..=num_hidden_layers`) copies
/// the residual stream to host F32 right after decoder layer `k - 1` ran and
/// before the final norm. Null performs no extra work and no allocation.
pub fn hiddenForwardFromEmbeddingsResidentWithOverridesTapped(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    provided_overrides: Layer0DecoderOverrides,
    tap_layer: ?usize,
) !TappedResident {
    const env_scope = ForwardEnvScope.enter();
    defer env_scope.exit();
    const raw_overrides = decoderOverridesWithCleanup(provided_overrides, decode_context);
    try validateDecoderForwardCleanup(cb, raw_overrides.cleanup, decode_context);
    const hidden_size = config.hidden_size;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    var hidden = hidden_input;
    errdefer freeTensorWithCleanup(cb, hidden, raw_overrides.cleanup);
    if (tap_layer) |k| {
        if (k == 0 or k > config.num_hidden_layers) return error.InvalidHiddenStateTap;
    }
    var tap_host: ?[]f32 = null;
    errdefer if (tap_host) |values| allocator.free(values);

    // 2. Position embeddings (absolute only)
    if (config.position_encoding == .absolute) {
        const position_offset = positionOffset(seq_len, query_seq_len, decode_context);
        var pos_ids_buf: [2048]i64 = undefined;
        if (total > 2048) return error.SequenceTooLong;
        const pos_ids = pos_ids_buf[0..total];
        for (0..total) |i| pos_ids[i] = @intCast(position_offset + (i % query_seq_len));

        const pos_w = try cb.getWeight("wpe.weight");
        defer freeTensorWithCleanup(cb, pos_w, raw_overrides.cleanup);
        const pos_emb = try cb.embeddingLookup(pos_w, pos_ids, total, hidden_size);
        defer freeTensorWithCleanup(cb, pos_emb, raw_overrides.cleanup);

        const with_pos = try cb.add(hidden, pos_emb);
        if (with_pos != hidden) freeTensorWithCleanup(cb, hidden, raw_overrides.cleanup);
        hidden = with_pos;
    }

    // 3. Decoder blocks
    const eval_stride = decoderLayerEvalStride(config, decode_context);
    prefetchGemmaCudaLayerWindow(cb, config, 0);
    for (0..config.num_hidden_layers) |layer| {
        prefetchGemmaCudaLayerWindow(cb, config, layer + 1);
        const layer_started_at = monotonicNowNs();
        const num_kv_heads = config.effectiveKVHeadsForLayer(layer);
        const head_dim = config.effectiveHeadDimForLayer(layer);
        const block_hidden = try decoderBlock(
            cb,
            allocator,
            config,
            hidden,
            batch,
            seq_len,
            num_kv_heads,
            head_dim,
            layer,
            decode_context,
            ple_vectors,
            &raw_overrides,
            null,
            null,
            null,
            null,
            null,
            null,
        );
        var new_hidden = block_hidden;
        var owns_new_hidden = new_hidden != hidden;
        errdefer if (owns_new_hidden) freeTensorWithCleanup(cb, new_hidden, raw_overrides.cleanup);
        if (try applyQwen3VlDeepstack(cb, allocator, config, block_hidden, total, layer, decode_context)) |injected| {
            if (injected != block_hidden and block_hidden != hidden) {
                freeTensorWithCleanup(cb, block_hidden, raw_overrides.cleanup);
                owns_new_hidden = false;
            }
            new_hidden = injected;
            owns_new_hidden = new_hidden != hidden;
        }
        if (new_hidden != hidden) freeTensorWithCleanup(cb, hidden, raw_overrides.cleanup);
        hidden = new_hidden;
        owns_new_hidden = false;
        if (cb.kind() == .metal and forceLayerCloneDebug()) {
            const cloned_hidden = try cloneTensorMaterialized(cb, allocator, hidden);
            freeTensorWithCleanup(cb, hidden, raw_overrides.cleanup);
            hidden = cloned_hidden;
        }
        if (tap_layer) |k| {
            // HF hidden_states[k]: output of 0-based layer k-1, pre final norm.
            if (k == layer + 1) tap_host = try cb.toFloat32(hidden, allocator);
        }
        if (shouldEvalDecoderLayer(eval_stride, layer, config.num_hidden_layers)) {
            try cb.evalTensor(hidden);
        }
        if (cudaPrefillProfileEnabled() and cb.kind() == .cuda and ((layer + 1) % cudaPrefillProfileIntervalLayers() == 0 or layer + 1 == config.num_hidden_layers)) {
            debugPrint("cuda_prefill_layer: layer={d} elapsed_ms={d}\n", .{ layer, (monotonicNowNs() - layer_started_at) / std.time.ns_per_ms });
            cb.debugProfileCheckpoint("decoder_layer", layer);
        }
        if (cudaPrefillStopLayer()) |stop_layer| {
            if (cb.kind() == .cuda and stop_layer > 0 and layer + 1 >= stop_layer) {
                if (cudaPrefillProfileEnabled()) cb.debugProfileCheckpoint("stop_layer", layer);
                return error.CudaPrefillStopLayerReached;
            }
        }
    }

    // 4. Final layer norm
    const final_hidden = try applyFinalNormWithCleanup(cb, allocator, config, hidden, raw_overrides.cleanup);
    if (final_hidden != hidden) freeTensorWithCleanup(cb, hidden, raw_overrides.cleanup);
    hidden = final_hidden;

    if (tap_layer != null and tap_host == null) return error.InvalidHiddenStateTap;
    return .{ .hidden = hidden, .tap = tap_host };
}

// --- Decoder block ---

fn deepSeekV4DecoderBlockAfterAttnNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    normed: CT,
    hidden: CT,
    batch: usize,
    seq_len: usize,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    decode_context: ?*const DecodeContext,
    name_buf: *[256]u8,
) !CT {
    const path = try deepseek_v4.attentionPathForLayer(config, layer);
    return deepSeekV4AttentionDecoderBlock(
        cb,
        allocator,
        config,
        normed,
        hidden,
        batch,
        seq_len,
        num_kv_heads,
        head_dim,
        layer,
        path,
        decode_context,
        name_buf,
    );
}

fn deepSeekV4AttentionDecoderBlock(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    normed: CT,
    hidden: CT,
    batch: usize,
    seq_len: usize,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    path: deepseek_v4.AttentionPath,
    decode_context: ?*const DecodeContext,
    name_buf: *[256]u8,
) !CT {
    var runtime_adapter = DeepSeekV4RuntimeAdapter.init(cb, config);
    const deepseek_runtime = runtime_adapter.runtime();

    const projected = try deepSeekV4AttentionUpdate(cb, allocator, config, deepseek_runtime, normed, batch, seq_len, num_kv_heads, head_dim, layer, path, decode_context, name_buf);
    defer cb.free(projected);

    const total = batch * actualQuerySeqLen(seq_len, decode_context);
    const attn_res = try deepseek_v4.applyLayerHyperResidualFallback(cb, allocator, config, deepseek_runtime, hidden, projected, total, layer, "attn_hc", name_buf);
    errdefer cb.free(attn_res);

    const ffn_normed = try applyFFNNorm(cb, allocator, config, attn_res, layer, name_buf);
    defer cb.free(ffn_normed);
    const ffn_out = try deepseek_v4.feedForward(cb, allocator, config, deepseek_runtime, ffn_normed, total, layer, name_buf, deepSeekV4MoeContext(decode_context));
    defer cb.free(ffn_out);

    const result = try deepseek_v4.applyLayerHyperResidualFallback(cb, allocator, config, deepseek_runtime, attn_res, ffn_out, total, layer, "ffn_hc", name_buf);
    cb.free(attn_res);
    return result;
}

fn deepSeekV4AttentionUpdate(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    deepseek_runtime: deepseek_v4.Runtime,
    normed: CT,
    batch: usize,
    seq_len: usize,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    path: deepseek_v4.AttentionPath,
    decode_context: ?*const DecodeContext,
    name_buf: *[256]u8,
) !CT {
    const weights = try deepseek_v4.slidingWeights(cb, deepseek_runtime, layer, name_buf);
    defer weights.deinit(cb);

    const shape = try deepseek_v4.validateSlidingWeightShapes(
        cb,
        allocator,
        config,
        weights,
        num_kv_heads,
        head_dim,
    );

    const total = batch * actualQuerySeqLen(seq_len, decode_context);
    const hidden_size: usize = @intCast(config.hidden_size);
    const num_heads: usize = @intCast(config.num_attention_heads);
    const q_dim = num_heads * @as(usize, head_dim);

    const q_a = try cb.linearNoBias(normed, weights.q_a, total, hidden_size, shape.q_lora_rank);
    defer cb.free(q_a);
    const q_a_normed = try cb.rmsNorm(q_a, weights.q_a_norm, shape.q_lora_rank, config.norm_eps);
    defer cb.free(q_a_normed);
    const q_projected = try cb.linearNoBias(q_a_normed, weights.q_b, total, shape.q_lora_rank, q_dim);
    defer cb.free(q_projected);
    const q_normed = try deepseek_v4.unweightedRmsHeads(cb, allocator, q_projected, total, num_heads, head_dim, config.norm_eps);
    defer cb.free(q_normed);

    const kv_projected = try cb.linearNoBias(normed, weights.kv, total, hidden_size, shape.kv_cache_width);
    defer cb.free(kv_projected);
    const kv_normed = try cb.rmsNorm(kv_projected, weights.kv_norm, shape.kv_cache_width, config.norm_eps);
    defer cb.free(kv_normed);

    const rope_dim: usize = @intCast(config.deepseek_v4_qk_rope_head_dim);
    const rope_theta = config.layerRopeTheta(layer);
    const sequence_context = deepSeekV4SequenceContext(decode_context);
    const q_rope = try deepseek_v4.applyTrailingRopeTensor(cb, allocator, q_normed, batch, seq_len, num_heads, head_dim, rope_dim, rope_theta, sequence_context, false);
    defer cb.free(q_rope);
    const k_rope = try deepseek_v4.applyTrailingRopeTensor(cb, allocator, kv_normed, batch, seq_len, @intCast(num_kv_heads), head_dim, rope_dim, rope_theta, sequence_context, false);
    defer cb.free(k_rope);

    var attention_config = config;
    attention_config.position_encoding = .absolute;
    attention_config.sliding_window = if (path == .sliding) config.sliding_window else 0;
    const attn_started_at = monotonicNowNs();
    const attn_out_rotated = if (path == .sliding)
        try applyAttentionWithSink(cb, attention_config, q_rope, k_rope, k_rope, weights.sinks, batch, seq_len, config.num_attention_heads, num_kv_heads, head_dim, layer, layer, false, decode_context)
    else
        try deepSeekV4CompressedAttentionReference(cb, allocator, config, normed, q_a_normed, q_rope, k_rope, weights.sinks, batch, seq_len, total, num_heads, @intCast(num_kv_heads), @intCast(head_dim), layer, path, decode_context, name_buf);
    defer cb.free(attn_out_rotated);
    debug_timing_stats.attention_core_nanos += @intCast(monotonicNowNs() - attn_started_at);

    const attn_out = try deepseek_v4.applyTrailingRopeTensor(cb, allocator, attn_out_rotated, batch, seq_len, num_heads, head_dim, rope_dim, rope_theta, sequence_context, true);
    defer cb.free(attn_out);
    return deepseek_v4.groupedOutputProject(cb, allocator, attn_out, weights.o_a, weights.o_b, total, num_heads, head_dim, shape.o_lora_rank, hidden_size, config.deepseek_v4_o_groups);
}

const DeepSeekV4CompressedPool = struct {
    data: []f32,
    positions: []u32,

    pub fn deinit(self: DeepSeekV4CompressedPool, allocator: std.mem.Allocator) void {
        allocator.free(self.data);
        allocator.free(self.positions);
    }
};

fn deepSeekV4CompressedAttentionReference(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    normed: CT,
    q_lora: CT,
    q_rope: CT,
    local_k_rope: CT,
    sinks: CT,
    batch: usize,
    seq_len: usize,
    total: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    layer: usize,
    path: deepseek_v4.AttentionPath,
    decode_context: ?*const DecodeContext,
    name_buf: *[256]u8,
) !CT {
    if (decode_context) |dc| {
        if (dc.deepseek_v4_compressed_cache) |cache| {
            if (dc.isMixedBatch()) return error.UnsupportedDeepSeekV4MixedBatchCompressedAttention;
            if (dc.query_sequence_len == 0 or dc.query_sequence_len > dc.total_sequence_len) return error.DeepSeekV4TensorShapeMismatch;
            const layer_state = try cache.layer(layer);
            if (try deepSeekV4CompressedAttentionDeviceFastPath(
                cb,
                allocator,
                config,
                @intFromPtr(cache),
                normed,
                q_lora,
                q_rope,
                local_k_rope,
                sinks,
                batch,
                total,
                num_heads,
                num_kv_heads,
                head_dim,
                layer,
                path,
                dc,
                name_buf,
            )) |fast| {
                layer_state.device_resident = true;
                layer_state.token_count = dc.total_sequence_len;
                return fast;
            }
            if (layer_state.device_resident and dc.total_sequence_len > dc.query_sequence_len) {
                return error.DeepSeekV4CompressedDeviceCacheUnavailable;
            }
            if (!layer_state.device_resident and layer_state.token_count != 0 and layer_state.token_count != dc.total_sequence_len - dc.query_sequence_len) {
                return error.DeepSeekV4CompressedCacheStateMismatch;
            }
            return deepSeekV4CompressedAttentionCached(
                cb,
                allocator,
                config,
                cache,
                normed,
                q_lora,
                q_rope,
                local_k_rope,
                sinks,
                batch,
                seq_len,
                total,
                num_heads,
                num_kv_heads,
                head_dim,
                layer,
                path,
                dc,
                name_buf,
            );
        }
        if (dc.usesPagedKv()) return error.DeepSeekV4CompressedPagedAttentionRequiresV4CacheState;
        if (dc.isMixedBatch()) return error.UnsupportedDeepSeekV4MixedBatchCompressedAttention;
    }
    if (batch == 0 or total != batch * seq_len) return error.DeepSeekV4TensorShapeMismatch;
    if (num_kv_heads != 1) return error.DeepSeekV4TensorShapeMismatch;

    const compress_rate: usize = @intCast(config.deepseekV4CompressRateForLayer(layer));
    if (compress_rate <= 1) return error.DeepSeekV4TensorShapeMismatch;

    var compressor_pool = try deepSeekV4BuildCompressedPool(cb, allocator, config, normed, batch, seq_len, layer, "compressor", compress_rate, head_dim, config.layerRopeTheta(layer), name_buf);
    defer compressor_pool.deinit(allocator);

    var index_pool: ?DeepSeekV4CompressedPool = null;
    var index_query: ?[]f32 = null;
    var index_head_weights: ?[]f32 = null;
    defer if (index_pool) |pool| pool.deinit(allocator);
    defer if (index_query) |buf| allocator.free(buf);
    defer if (index_head_weights) |buf| allocator.free(buf);
    if (path == .compressed_sparse and config.deepseek_v4_index_n_heads > 0 and config.deepseek_v4_index_head_dim > 0) {
        index_pool = try deepSeekV4BuildCompressedPool(cb, allocator, config, normed, batch, seq_len, layer, "compressor.indexer", compress_rate, @intCast(config.deepseek_v4_index_head_dim), config.layerRopeTheta(layer), name_buf);
        index_query = try deepSeekV4BuildIndexerQuery(cb, allocator, config, q_lora, total, layer, name_buf);
        index_head_weights = try deepSeekV4BuildIndexerHeadWeights(cb, allocator, config, normed, total, layer, name_buf);
    }

    const q_data = try cb.toFloat32(q_rope, allocator);
    defer allocator.free(q_data);
    const local_k_data = try cb.toFloat32(local_k_rope, allocator);
    defer allocator.free(local_k_data);
    const sink_data = try cb.toFloat32(sinks, allocator);
    defer allocator.free(sink_data);
    if (q_data.len != total * num_heads * head_dim) return error.DeepSeekV4TensorShapeMismatch;
    if (local_k_data.len != total * head_dim) return error.DeepSeekV4TensorShapeMismatch;
    if (sink_data.len != num_heads) return error.DeepSeekV4TensorShapeMismatch;

    const out = try allocator.alloc(f32, q_data.len);
    defer allocator.free(out);
    const top_k: usize = if (path == .compressed_sparse and config.deepseek_v4_index_topk > 0)
        @intCast(config.deepseek_v4_index_topk)
    else
        std.math.maxInt(usize);

    try deepSeekV4CompressedAttentionRows(
        allocator,
        out,
        q_data,
        local_k_data,
        compressor_pool.data,
        compressor_pool.positions,
        if (index_pool) |pool| pool.data else null,
        if (index_pool) |pool| pool.positions else null,
        index_query,
        index_head_weights,
        sink_data,
        batch,
        seq_len,
        num_heads,
        head_dim,
        if (config.sliding_window > 0) @as(usize, @intCast(config.sliding_window)) else seq_len,
        top_k,
        if (config.deepseek_v4_index_n_heads > 0) @as(usize, @intCast(config.deepseek_v4_index_n_heads)) else 0,
        if (config.deepseek_v4_index_head_dim > 0) @as(usize, @intCast(config.deepseek_v4_index_head_dim)) else 0,
    );
    const shape = [_]i32{ @intCast(total), @intCast(num_heads * head_dim) };
    return cb.fromFloat32Shape(out, &shape);
}

fn deepSeekV4CompressedAttentionCached(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    cache: *DeepSeekV4CompressedCache,
    normed: CT,
    q_lora: CT,
    q_rope: CT,
    local_k_rope: CT,
    sinks: CT,
    batch: usize,
    seq_len: usize,
    total: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    layer: usize,
    path: deepseek_v4.AttentionPath,
    decode_context: *const DecodeContext,
    name_buf: *[256]u8,
) !CT {
    _ = seq_len;
    if (batch != 1) return error.UnsupportedDeepSeekV4MixedBatchCompressedAttention;
    if (num_kv_heads != 1) return error.DeepSeekV4TensorShapeMismatch;
    const query_rows = decode_context.query_sequence_len;
    if (total != query_rows) return error.DeepSeekV4TensorShapeMismatch;
    const total_tokens = decode_context.total_sequence_len;
    if (query_rows == 0 or query_rows > total_tokens) return error.DeepSeekV4TensorShapeMismatch;
    const query_abs_start = total_tokens - query_rows;

    const compress_rate: usize = @intCast(config.deepseekV4CompressRateForLayer(layer));
    if (compress_rate <= 1) return error.DeepSeekV4TensorShapeMismatch;

    const layer_state = try cache.layer(layer);
    if (layer_state.device_resident and query_abs_start != 0) return error.DeepSeekV4CompressedDeviceCacheUnavailable;
    if (query_abs_start == 0 and layer_state.device_resident) layer_state.reset();
    layer_state.device_resident = false;
    try layer_state.ensureLocalCapacity(allocator, total_tokens, head_dim);

    const local_k_data = try cb.toFloat32(local_k_rope, allocator);
    defer allocator.free(local_k_data);
    if (local_k_data.len != query_rows * head_dim) return error.DeepSeekV4TensorShapeMismatch;
    for (0..query_rows) |row| {
        const dst = (query_abs_start + row) * head_dim;
        @memcpy(layer_state.local_kv[dst..][0..head_dim], local_k_data[row * head_dim ..][0..head_dim]);
    }
    layer_state.token_count = @max(layer_state.token_count, total_tokens);

    const compressed_rows = try deepSeekV4UpdateCompressedComponent(
        cb,
        allocator,
        config,
        normed,
        query_rows,
        layer,
        "compressor",
        compress_rate,
        head_dim,
        config.layerRopeTheta(layer),
        query_abs_start,
        total_tokens,
        &layer_state.compressor,
        name_buf,
    );
    layer_state.compressed_rows = compressed_rows;

    var index_rows: usize = 0;
    var index_query: ?[]f32 = null;
    var index_head_weights: ?[]f32 = null;
    defer if (index_query) |buf| allocator.free(buf);
    defer if (index_head_weights) |buf| allocator.free(buf);
    if (path == .compressed_sparse and config.deepseek_v4_index_n_heads > 0 and config.deepseek_v4_index_head_dim > 0) {
        index_rows = try deepSeekV4UpdateCompressedComponent(
            cb,
            allocator,
            config,
            normed,
            query_rows,
            layer,
            "compressor.indexer",
            compress_rate,
            @intCast(config.deepseek_v4_index_head_dim),
            config.layerRopeTheta(layer),
            query_abs_start,
            total_tokens,
            &layer_state.indexer,
            name_buf,
        );
        layer_state.index_rows = index_rows;
        index_query = try deepSeekV4BuildIndexerQuery(cb, allocator, config, q_lora, query_rows, layer, name_buf);
        index_head_weights = try deepSeekV4BuildIndexerHeadWeights(cb, allocator, config, normed, query_rows, layer, name_buf);
    }

    const q_data = try cb.toFloat32(q_rope, allocator);
    defer allocator.free(q_data);
    const sink_data = try cb.toFloat32(sinks, allocator);
    defer allocator.free(sink_data);
    if (q_data.len != query_rows * num_heads * head_dim) return error.DeepSeekV4TensorShapeMismatch;
    if (sink_data.len != num_heads) return error.DeepSeekV4TensorShapeMismatch;

    const out = try allocator.alloc(f32, q_data.len);
    defer allocator.free(out);
    const top_k: usize = if (path == .compressed_sparse and config.deepseek_v4_index_topk > 0)
        @intCast(config.deepseek_v4_index_topk)
    else
        std.math.maxInt(usize);

    try deepSeekV4CompressedAttentionCachedRows(
        allocator,
        out,
        q_data,
        layer_state.local_kv[0 .. layer_state.token_count * head_dim],
        layer_state.compressor.compressed[0 .. compressed_rows * head_dim],
        layer_state.compressor.positions[0..compressed_rows],
        if (index_rows > 0) layer_state.indexer.compressed[0 .. index_rows * @as(usize, @intCast(config.deepseek_v4_index_head_dim))] else null,
        if (index_rows > 0) layer_state.indexer.positions[0..index_rows] else null,
        index_query,
        index_head_weights,
        sink_data,
        query_abs_start,
        query_rows,
        layer_state.token_count,
        num_heads,
        head_dim,
        if (config.sliding_window > 0) @as(usize, @intCast(config.sliding_window)) else layer_state.token_count,
        top_k,
        if (config.deepseek_v4_index_n_heads > 0) @as(usize, @intCast(config.deepseek_v4_index_n_heads)) else 0,
        if (config.deepseek_v4_index_head_dim > 0) @as(usize, @intCast(config.deepseek_v4_index_head_dim)) else 0,
    );
    const shape = [_]i32{ @intCast(query_rows), @intCast(num_heads * head_dim) };
    return cb.fromFloat32Shape(out, &shape);
}

fn deepSeekV4CompressedAttentionDeviceFastPath(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    cache_key: usize,
    normed: CT,
    q_lora: CT,
    q_rope: CT,
    local_k_rope: CT,
    sinks: CT,
    batch: usize,
    total: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    layer: usize,
    path: deepseek_v4.AttentionPath,
    decode_context: *const DecodeContext,
    name_buf: *[256]u8,
) !?CT {
    if (cb.kind() != .metal) return null;
    if (batch != 1 or num_kv_heads != 1) return null;
    const query_rows = decode_context.query_sequence_len;
    if (total != query_rows) return error.DeepSeekV4TensorShapeMismatch;
    const total_tokens = decode_context.total_sequence_len;
    if (query_rows == 0 or query_rows > total_tokens) return error.DeepSeekV4TensorShapeMismatch;
    const query_abs_start = total_tokens - query_rows;
    const compress_rate: usize = @intCast(config.deepseekV4CompressRateForLayer(layer));
    if (compress_rate <= 1) return error.DeepSeekV4TensorShapeMismatch;
    const hidden_size: usize = @intCast(config.hidden_size);

    const comp_kv_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.kv_proj.weight", .{layer}) catch return error.NameTooLong;
    const comp_kv_w = try getModelWeight(cb, config, comp_kv_name);
    defer cb.free(comp_kv_w);
    const comp_gate_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.gate_proj.weight", .{layer}) catch return error.NameTooLong;
    const comp_gate_w = try getModelWeight(cb, config, comp_gate_name);
    defer cb.free(comp_gate_w);
    const comp_bias_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.position_bias", .{layer}) catch return error.NameTooLong;
    const comp_bias = try getModelWeight(cb, config, comp_bias_name);
    defer cb.free(comp_bias);
    const comp_norm_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.kv_norm.weight", .{layer}) catch return error.NameTooLong;
    const comp_norm = try getModelWeight(cb, config, comp_norm_name);
    defer cb.free(comp_norm);

    const comp_gate_shape = try deepseek_v4.tensorShape(cb, allocator, comp_gate_w);
    defer allocator.free(comp_gate_shape);
    try deepseek_v4.expectRank(comp_gate_shape, 2);
    const comp_gate_width = try deepseek_v4.positiveDim(comp_gate_shape, 0);
    try deepseek_v4.expectGateWidth(comp_gate_width, compress_rate);
    const comp_projected = try cb.linearNoBias(normed, comp_kv_w, query_rows, hidden_size, head_dim);
    defer cb.free(comp_projected);
    const comp_gate_projected = try cb.linearNoBias(normed, comp_gate_w, query_rows, hidden_size, comp_gate_width);
    defer cb.free(comp_gate_projected);

    var index_component: ?ops.DeepSeekV4CompressedComponentRequest = null;
    var index_projected: ?CT = null;
    var index_gate_projected: ?CT = null;
    var index_bias: ?CT = null;
    var index_norm: ?CT = null;
    var index_query: ?CT = null;
    var index_head_weights: ?CT = null;
    defer if (index_projected) |tensor| cb.free(tensor);
    defer if (index_gate_projected) |tensor| cb.free(tensor);
    defer if (index_bias) |tensor| cb.free(tensor);
    defer if (index_norm) |tensor| cb.free(tensor);
    defer if (index_query) |tensor| cb.free(tensor);
    defer if (index_head_weights) |tensor| cb.free(tensor);

    if (path == .compressed_sparse and config.deepseek_v4_index_n_heads > 0 and config.deepseek_v4_index_head_dim > 0) {
        const index_dim: usize = @intCast(config.deepseek_v4_index_head_dim);
        const idx_kv_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.indexer.kv_proj.weight", .{layer}) catch return error.NameTooLong;
        const idx_kv_w = try getModelWeight(cb, config, idx_kv_name);
        defer cb.free(idx_kv_w);
        const idx_gate_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.indexer.gate_proj.weight", .{layer}) catch return error.NameTooLong;
        const idx_gate_w = try getModelWeight(cb, config, idx_gate_name);
        defer cb.free(idx_gate_w);
        const idx_bias_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.indexer.position_bias", .{layer}) catch return error.NameTooLong;
        index_bias = try getModelWeight(cb, config, idx_bias_name);
        const idx_norm_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.indexer.kv_norm.weight", .{layer}) catch return error.NameTooLong;
        index_norm = try getModelWeight(cb, config, idx_norm_name);
        const idx_gate_shape = try deepseek_v4.tensorShape(cb, allocator, idx_gate_w);
        defer allocator.free(idx_gate_shape);
        try deepseek_v4.expectRank(idx_gate_shape, 2);
        const idx_gate_width = try deepseek_v4.positiveDim(idx_gate_shape, 0);
        try deepseek_v4.expectGateWidth(idx_gate_width, compress_rate);
        index_projected = try cb.linearNoBias(normed, idx_kv_w, query_rows, hidden_size, index_dim);
        index_gate_projected = try cb.linearNoBias(normed, idx_gate_w, query_rows, hidden_size, idx_gate_width);

        const idx_q_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.indexer.q_b_proj.weight", .{layer}) catch return error.NameTooLong;
        const idx_q_w = try getModelWeight(cb, config, idx_q_name);
        defer cb.free(idx_q_w);
        const idx_weight_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.indexer.weights_proj.weight", .{layer}) catch return error.NameTooLong;
        const idx_weight_w = try getModelWeight(cb, config, idx_weight_name);
        defer cb.free(idx_weight_w);
        index_query = try cb.linearNoBias(q_lora, idx_q_w, query_rows, @intCast(config.deepseek_v4_q_lora_rank), @as(usize, @intCast(config.deepseek_v4_index_n_heads)) * index_dim);
        index_head_weights = try cb.linearNoBias(normed, idx_weight_w, query_rows, hidden_size, @intCast(config.deepseek_v4_index_n_heads));

        index_component = .{
            .projected = index_projected.?,
            .gate = index_gate_projected.?,
            .bias = index_bias.?,
            .norm = index_norm.?,
            .row_dim = index_dim,
            .gate_width = idx_gate_width,
        };
    }

    return cb.runDeepSeekV4CompressedAttention(&.{
        .cache_key = cache_key,
        .layer_index = layer,
        .path = switch (path) {
            .heavily_compressed => .heavily_compressed,
            .compressed_sparse => .compressed_sparse,
            .sliding => return null,
        },
        .q = q_rope,
        .local_kv = local_k_rope,
        .sinks = sinks,
        .compressor = .{
            .projected = comp_projected,
            .gate = comp_gate_projected,
            .bias = comp_bias,
            .norm = comp_norm,
            .row_dim = head_dim,
            .gate_width = comp_gate_width,
        },
        .indexer = index_component,
        .index_query = index_query,
        .index_head_weights = index_head_weights,
        .query_abs_start = query_abs_start,
        .query_rows = query_rows,
        .total_tokens = total_tokens,
        .num_heads = num_heads,
        .head_dim = head_dim,
        .sliding_window = if (config.sliding_window > 0) @intCast(config.sliding_window) else total_tokens,
        .compress_rate = compress_rate,
        .top_k = if (path == .compressed_sparse and config.deepseek_v4_index_topk > 0) @intCast(config.deepseek_v4_index_topk) else 0,
        .index_heads = if (config.deepseek_v4_index_n_heads > 0) @intCast(config.deepseek_v4_index_n_heads) else 0,
        .index_head_dim = if (config.deepseek_v4_index_head_dim > 0) @intCast(config.deepseek_v4_index_head_dim) else 0,
        .rope_dim = @intCast(config.deepseek_v4_qk_rope_head_dim),
        .rope_theta = config.layerRopeTheta(layer),
        .rope_freq_scale = 1.0,
        .rope_consecutive_pairs = true,
        .eps = config.norm_eps,
    });
}

fn deepSeekV4UpdateCompressedComponent(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    normed: CT,
    query_rows: usize,
    layer: usize,
    prefix: []const u8,
    compress_rate: usize,
    row_dim: usize,
    rope_theta: f32,
    query_abs_start: usize,
    total_tokens: usize,
    component: *DeepSeekV4CompressedCache.Component,
    name_buf: *[256]u8,
) !usize {
    const hidden_size: usize = @intCast(config.hidden_size);
    const kv_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.{s}.kv_proj.weight", .{ layer, prefix }) catch return error.NameTooLong;
    const kv_w = try getModelWeight(cb, config, kv_name);
    defer cb.free(kv_w);
    const gate_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.{s}.gate_proj.weight", .{ layer, prefix }) catch return error.NameTooLong;
    const gate_w = try getModelWeight(cb, config, gate_name);
    defer cb.free(gate_w);
    const bias_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.{s}.position_bias", .{ layer, prefix }) catch return error.NameTooLong;
    const bias_w = try getModelWeight(cb, config, bias_name);
    defer cb.free(bias_w);
    const norm_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.{s}.kv_norm.weight", .{ layer, prefix }) catch return error.NameTooLong;
    const norm_w = try getModelWeight(cb, config, norm_name);
    defer cb.free(norm_w);

    const gate_shape = try deepseek_v4.tensorShape(cb, allocator, gate_w);
    defer allocator.free(gate_shape);
    try deepseek_v4.expectRank(gate_shape, 2);
    const gate_width = try deepseek_v4.positiveDim(gate_shape, 0);
    try deepseek_v4.expectGateWidth(gate_width, compress_rate);

    const row_count = DeepSeekV4CompressedCache.rowsForTokens(total_tokens, compress_rate);
    try component.ensureCapacity(allocator, total_tokens, row_count, row_dim, gate_width);

    const kv_projected = try cb.linearNoBias(normed, kv_w, query_rows, hidden_size, row_dim);
    defer cb.free(kv_projected);
    const gate_projected = try cb.linearNoBias(normed, gate_w, query_rows, hidden_size, gate_width);
    defer cb.free(gate_projected);

    const kv_data = try cb.toFloat32(kv_projected, allocator);
    defer allocator.free(kv_data);
    const gate_data = try cb.toFloat32(gate_projected, allocator);
    defer allocator.free(gate_data);
    const bias_data = try cb.toFloat32(bias_w, allocator);
    defer allocator.free(bias_data);
    const norm_data = try cb.toFloat32(norm_w, allocator);
    defer allocator.free(norm_data);
    if (kv_data.len != query_rows * row_dim) return error.DeepSeekV4TensorShapeMismatch;
    if (gate_data.len != query_rows * gate_width) return error.DeepSeekV4TensorShapeMismatch;
    if (norm_data.len != row_dim) return error.DeepSeekV4TensorShapeMismatch;

    for (0..query_rows) |row| {
        const abs_pos = query_abs_start + row;
        @memcpy(component.projected[abs_pos * row_dim ..][0..row_dim], kv_data[row * row_dim ..][0..row_dim]);
        @memcpy(component.gate[abs_pos * gate_width ..][0..gate_width], gate_data[row * gate_width ..][0..gate_width]);
    }

    const first_block = query_abs_start / compress_rate;
    const last_block = (total_tokens - 1) / compress_rate;
    for (first_block..last_block + 1) |block| {
        const start = block * compress_rate;
        const end = @min(total_tokens, start + compress_rate);
        const out_row = block * row_dim;
        @memset(component.compressed[out_row..][0..row_dim], 0.0);
        var denom: f32 = 0.0;
        for (start..end) |pos| {
            const gate_slot = if (gate_width == compress_rate) pos - start else 0;
            const gate = deepseek_v4_host.sigmoid(component.gate[pos * gate_width + gate_slot]);
            denom += gate;
            for (0..row_dim) |d| {
                const bias = if (bias_data.len == compress_rate * row_dim)
                    bias_data[(pos - start) * row_dim + d]
                else if (bias_data.len == row_dim)
                    bias_data[d]
                else
                    0.0;
                component.compressed[out_row + d] += gate * (component.projected[pos * row_dim + d] + bias);
            }
        }
        if (denom > 0.0) {
            for (0..row_dim) |d| component.compressed[out_row + d] /= denom;
        }
        deepSeekV4RmsNormRow(component.compressed[out_row..][0..row_dim], norm_data, config.norm_eps);
        component.positions[block] = @intCast(@min(total_tokens - 1, end - 1));
        const positions = [_]u32{component.positions[block]};
        deepseek_v4_host.applyTrailingRopeRows(component.compressed[out_row..][0..row_dim], &positions, 1, row_dim, @intCast(config.deepseek_v4_qk_rope_head_dim), rope_theta);
    }
    return row_count;
}

fn deepSeekV4BuildCompressedPool(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    normed: CT,
    batch: usize,
    seq_len: usize,
    layer: usize,
    prefix: []const u8,
    compress_rate: usize,
    head_dim: usize,
    rope_theta: f32,
    name_buf: *[256]u8,
) !DeepSeekV4CompressedPool {
    const hidden_size: usize = @intCast(config.hidden_size);
    const kv_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.{s}.kv_proj.weight", .{ layer, prefix }) catch return error.NameTooLong;
    const kv_w = try getModelWeight(cb, config, kv_name);
    defer cb.free(kv_w);
    const gate_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.{s}.gate_proj.weight", .{ layer, prefix }) catch return error.NameTooLong;
    const gate_w = try getModelWeight(cb, config, gate_name);
    defer cb.free(gate_w);
    const bias_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.{s}.position_bias", .{ layer, prefix }) catch return error.NameTooLong;
    const bias_w = try getModelWeight(cb, config, bias_name);
    defer cb.free(bias_w);
    const norm_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.{s}.kv_norm.weight", .{ layer, prefix }) catch return error.NameTooLong;
    const norm_w = try getModelWeight(cb, config, norm_name);
    defer cb.free(norm_w);

    const gate_shape = try deepseek_v4.tensorShape(cb, allocator, gate_w);
    defer allocator.free(gate_shape);
    try deepseek_v4.expectRank(gate_shape, 2);
    const gate_width = try deepseek_v4.positiveDim(gate_shape, 0);
    try deepseek_v4.expectGateWidth(gate_width, compress_rate);

    const total = batch * seq_len;
    const kv_projected = try cb.linearNoBias(normed, kv_w, total, hidden_size, head_dim);
    defer cb.free(kv_projected);
    const gate_projected = try cb.linearNoBias(normed, gate_w, total, hidden_size, gate_width);
    defer cb.free(gate_projected);

    const kv_data = try cb.toFloat32(kv_projected, allocator);
    defer allocator.free(kv_data);
    const gate_data = try cb.toFloat32(gate_projected, allocator);
    defer allocator.free(gate_data);
    const bias_data = try cb.toFloat32(bias_w, allocator);
    defer allocator.free(bias_data);
    const norm_data = try cb.toFloat32(norm_w, allocator);
    defer allocator.free(norm_data);
    if (kv_data.len != total * head_dim) return error.DeepSeekV4TensorShapeMismatch;
    if (gate_data.len != total * gate_width) return error.DeepSeekV4TensorShapeMismatch;
    if (norm_data.len != head_dim) return error.DeepSeekV4TensorShapeMismatch;

    const rows_per_batch = (seq_len + compress_rate - 1) / compress_rate;
    const pool_rows = batch * rows_per_batch;
    const pooled = try allocator.alloc(f32, pool_rows * head_dim);
    errdefer allocator.free(pooled);
    const positions = try allocator.alloc(u32, pool_rows);
    errdefer allocator.free(positions);

    for (0..batch) |b| {
        for (0..rows_per_batch) |pool_idx| {
            const start = pool_idx * compress_rate;
            const end = @min(seq_len, start + compress_rate);
            const out_row = (b * rows_per_batch + pool_idx) * head_dim;
            @memset(pooled[out_row..][0..head_dim], 0.0);
            var denom: f32 = 0.0;
            for (start..end) |pos| {
                const token = b * seq_len + pos;
                const gate_slot = if (gate_width == compress_rate) pos - start else 0;
                const gate = deepseek_v4_host.sigmoid(gate_data[token * gate_width + gate_slot]);
                denom += gate;
                for (0..head_dim) |d| {
                    const bias = if (bias_data.len == compress_rate * head_dim)
                        bias_data[(pos - start) * head_dim + d]
                    else if (bias_data.len == head_dim)
                        bias_data[d]
                    else
                        0.0;
                    pooled[out_row + d] += gate * (kv_data[token * head_dim + d] + bias);
                }
            }
            if (denom > 0.0) {
                for (0..head_dim) |d| pooled[out_row + d] /= denom;
            }
            deepSeekV4RmsNormRow(pooled[out_row..][0..head_dim], norm_data, config.norm_eps);
            positions[b * rows_per_batch + pool_idx] = @intCast(@min(seq_len - 1, end - 1));
        }
    }
    deepseek_v4_host.applyTrailingRopeRows(pooled, positions, 1, head_dim, @intCast(config.deepseek_v4_qk_rope_head_dim), rope_theta);
    return .{ .data = pooled, .positions = positions };
}

fn deepSeekV4BuildIndexerQuery(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    q_lora: CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
) ![]f32 {
    const n_heads: usize = @intCast(config.deepseek_v4_index_n_heads);
    const head_dim: usize = @intCast(config.deepseek_v4_index_head_dim);
    const q_lora_rank: usize = @intCast(config.deepseek_v4_q_lora_rank);
    const q_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.indexer.q_b_proj.weight", .{layer}) catch return error.NameTooLong;
    const q_w = try getModelWeight(cb, config, q_name);
    defer cb.free(q_w);
    const projected = try cb.linearNoBias(q_lora, q_w, total, q_lora_rank, n_heads * head_dim);
    defer cb.free(projected);
    return cb.toFloat32(projected, allocator);
}

fn deepSeekV4BuildIndexerHeadWeights(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    normed: CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
) ![]f32 {
    const hidden_size: usize = @intCast(config.hidden_size);
    const n_heads: usize = @intCast(config.deepseek_v4_index_n_heads);
    const w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.self_attn.compressor.indexer.weights_proj.weight", .{layer}) catch return error.NameTooLong;
    const w = try getModelWeight(cb, config, w_name);
    defer cb.free(w);
    const projected = try cb.linearNoBias(normed, w, total, hidden_size, n_heads);
    defer cb.free(projected);
    return cb.toFloat32(projected, allocator);
}

fn deepSeekV4RmsNormRow(row: []f32, weight: []const f32, eps: f32) void {
    var sum_sq: f32 = 0.0;
    for (row) |value| sum_sq += value * value;
    const inv = 1.0 / @sqrt(sum_sq / @as(f32, @floatFromInt(row.len)) + eps);
    for (row, 0..) |*value, i| value.* *= inv * weight[i];
}

fn deepSeekV4CompressedAttentionRows(
    allocator: std.mem.Allocator,
    output: []f32,
    query: []const f32,
    local_kv: []const f32,
    compressed_kv: []const f32,
    compressed_positions: []const u32,
    index_kv: ?[]const f32,
    index_positions: ?[]const u32,
    index_query: ?[]const f32,
    index_head_weights: ?[]const f32,
    sinks: []const f32,
    batch: usize,
    seq_len: usize,
    num_heads: usize,
    head_dim: usize,
    sliding_window: usize,
    top_k: usize,
    index_heads: usize,
    index_head_dim: usize,
) !void {
    const q_width = num_heads * head_dim;
    const comp_rows_per_batch = compressed_positions.len / batch;
    if (compressed_positions.len != batch * comp_rows_per_batch) return error.DeepSeekV4TensorShapeMismatch;
    if (compressed_kv.len != compressed_positions.len * head_dim) return error.DeepSeekV4TensorShapeMismatch;
    if (local_kv.len != batch * seq_len * head_dim or query.len != batch * seq_len * q_width or output.len != query.len) return error.DeepSeekV4TensorShapeMismatch;
    if (sinks.len != num_heads) return error.DeepSeekV4TensorShapeMismatch;
    const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const selected = try allocator.alloc(usize, comp_rows_per_batch);
    defer allocator.free(selected);
    const selected_scores = try allocator.alloc(f32, comp_rows_per_batch);
    defer allocator.free(selected_scores);

    for (0..batch) |b| {
        for (0..seq_len) |row| {
            const global_row = b * seq_len + row;
            const comp_start = b * comp_rows_per_batch;
            const comp_end = comp_start + comp_rows_per_batch;
            const selected_count = deepSeekV4SelectCompressedRows(
                selected,
                selected_scores,
                compressed_positions[comp_start..comp_end],
                index_kv,
                index_positions,
                index_query,
                index_head_weights,
                b,
                row,
                global_row,
                comp_start,
                comp_rows_per_batch,
                top_k,
                index_heads,
                index_head_dim,
            );
            for (0..num_heads) |head| {
                const local_start = if (sliding_window > 0 and row + 1 > sliding_window) row + 1 - sliding_window else 0;
                var max_logit = sinks[head];
                for (local_start..row + 1) |key_row| {
                    const logit = deepSeekV4CompressedAttentionDot(query, local_kv, global_row, b * seq_len + key_row, head, 0, q_width, head_dim, head_dim) * scale;
                    max_logit = @max(max_logit, logit);
                }
                for (selected[0..selected_count]) |comp_idx| {
                    const logit = deepSeekV4CompressedAttentionDot(query, compressed_kv, global_row, comp_idx, head, 0, q_width, head_dim, head_dim) * scale;
                    max_logit = @max(max_logit, logit);
                }

                var denom: f32 = @exp(sinks[head] - max_logit);
                for (local_start..row + 1) |key_row| {
                    const logit = deepSeekV4CompressedAttentionDot(query, local_kv, global_row, b * seq_len + key_row, head, 0, q_width, head_dim, head_dim) * scale;
                    denom += @exp(logit - max_logit);
                }
                for (selected[0..selected_count]) |comp_idx| {
                    const logit = deepSeekV4CompressedAttentionDot(query, compressed_kv, global_row, comp_idx, head, 0, q_width, head_dim, head_dim) * scale;
                    denom += @exp(logit - max_logit);
                }

                for (0..head_dim) |d| {
                    var sum: f32 = 0.0;
                    for (local_start..row + 1) |key_row| {
                        const abs_key_row = b * seq_len + key_row;
                        const logit = deepSeekV4CompressedAttentionDot(query, local_kv, global_row, abs_key_row, head, 0, q_width, head_dim, head_dim) * scale;
                        sum += (@exp(logit - max_logit) / denom) * local_kv[abs_key_row * head_dim + d];
                    }
                    for (selected[0..selected_count]) |comp_idx| {
                        const logit = deepSeekV4CompressedAttentionDot(query, compressed_kv, global_row, comp_idx, head, 0, q_width, head_dim, head_dim) * scale;
                        sum += (@exp(logit - max_logit) / denom) * compressed_kv[comp_idx * head_dim + d];
                    }
                    output[global_row * q_width + head * head_dim + d] = sum;
                }
            }
        }
    }
}

fn deepSeekV4CompressedAttentionCachedRows(
    allocator: std.mem.Allocator,
    output: []f32,
    query: []const f32,
    local_kv: []const f32,
    compressed_kv: []const f32,
    compressed_positions: []const u32,
    index_kv: ?[]const f32,
    index_positions: ?[]const u32,
    index_query: ?[]const f32,
    index_head_weights: ?[]const f32,
    sinks: []const f32,
    query_abs_start: usize,
    query_rows: usize,
    token_count: usize,
    num_heads: usize,
    head_dim: usize,
    sliding_window: usize,
    top_k: usize,
    index_heads: usize,
    index_head_dim: usize,
) !void {
    const q_width = num_heads * head_dim;
    if (query.len != query_rows * q_width or output.len != query.len) return error.DeepSeekV4TensorShapeMismatch;
    if (local_kv.len != token_count * head_dim) return error.DeepSeekV4TensorShapeMismatch;
    if (compressed_kv.len != compressed_positions.len * head_dim) return error.DeepSeekV4TensorShapeMismatch;
    if (sinks.len != num_heads) return error.DeepSeekV4TensorShapeMismatch;
    const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(head_dim)));
    const selected = try allocator.alloc(usize, compressed_positions.len);
    defer allocator.free(selected);
    const selected_scores = try allocator.alloc(f32, compressed_positions.len);
    defer allocator.free(selected_scores);

    for (0..query_rows) |query_row| {
        const query_abs = query_abs_start + query_row;
        const selected_count = deepSeekV4SelectCompressedRows(
            selected,
            selected_scores,
            compressed_positions,
            index_kv,
            index_positions,
            index_query,
            index_head_weights,
            0,
            query_abs,
            query_row,
            0,
            compressed_positions.len,
            top_k,
            index_heads,
            index_head_dim,
        );
        for (0..num_heads) |head| {
            const local_start = if (sliding_window > 0 and query_abs + 1 > sliding_window) query_abs + 1 - sliding_window else 0;
            const local_end = @min(query_abs + 1, token_count);
            var max_logit = sinks[head];
            for (local_start..local_end) |key_row| {
                const logit = deepSeekV4CompressedAttentionDot(query, local_kv, query_row, key_row, head, 0, q_width, head_dim, head_dim) * scale;
                max_logit = @max(max_logit, logit);
            }
            for (selected[0..selected_count]) |comp_idx| {
                const logit = deepSeekV4CompressedAttentionDot(query, compressed_kv, query_row, comp_idx, head, 0, q_width, head_dim, head_dim) * scale;
                max_logit = @max(max_logit, logit);
            }

            var denom: f32 = @exp(sinks[head] - max_logit);
            for (local_start..local_end) |key_row| {
                const logit = deepSeekV4CompressedAttentionDot(query, local_kv, query_row, key_row, head, 0, q_width, head_dim, head_dim) * scale;
                denom += @exp(logit - max_logit);
            }
            for (selected[0..selected_count]) |comp_idx| {
                const logit = deepSeekV4CompressedAttentionDot(query, compressed_kv, query_row, comp_idx, head, 0, q_width, head_dim, head_dim) * scale;
                denom += @exp(logit - max_logit);
            }

            for (0..head_dim) |d| {
                var sum: f32 = 0.0;
                for (local_start..local_end) |key_row| {
                    const logit = deepSeekV4CompressedAttentionDot(query, local_kv, query_row, key_row, head, 0, q_width, head_dim, head_dim) * scale;
                    sum += (@exp(logit - max_logit) / denom) * local_kv[key_row * head_dim + d];
                }
                for (selected[0..selected_count]) |comp_idx| {
                    const logit = deepSeekV4CompressedAttentionDot(query, compressed_kv, query_row, comp_idx, head, 0, q_width, head_dim, head_dim) * scale;
                    sum += (@exp(logit - max_logit) / denom) * compressed_kv[comp_idx * head_dim + d];
                }
                output[query_row * q_width + head * head_dim + d] = sum;
            }
        }
    }
}

fn deepSeekV4SelectCompressedRows(
    selected: []usize,
    selected_scores: []f32,
    compressed_positions: []const u32,
    index_kv: ?[]const f32,
    index_positions: ?[]const u32,
    index_query: ?[]const f32,
    index_head_weights: ?[]const f32,
    batch_index: usize,
    query_pos: usize,
    global_query_row: usize,
    comp_start: usize,
    comp_rows_per_batch: usize,
    top_k: usize,
    index_heads: usize,
    index_head_dim: usize,
) usize {
    var count: usize = 0;
    for (compressed_positions, 0..) |position, local_idx| {
        if (position > query_pos) continue;
        const abs_idx = comp_start + local_idx;
        const score: f32 = if (index_kv != null and index_positions != null and index_query != null and index_head_weights != null and index_heads > 0 and index_head_dim > 0)
            deepSeekV4IndexerScore(index_query.?, index_kv.?, index_head_weights.?, global_query_row, abs_idx, index_heads, index_head_dim)
        else
            -@as(f32, @floatFromInt(query_pos - position));
        if (count < selected.len) {
            selected[count] = abs_idx;
            selected_scores[count] = score;
            count += 1;
        }
    }
    const limit = @min(count, top_k);
    var i: usize = 0;
    while (i < limit) : (i += 1) {
        var best = i;
        var j = i + 1;
        while (j < count) : (j += 1) {
            if (selected_scores[j] > selected_scores[best]) best = j;
        }
        std.mem.swap(usize, &selected[i], &selected[best]);
        std.mem.swap(f32, &selected_scores[i], &selected_scores[best]);
    }
    _ = batch_index;
    _ = comp_rows_per_batch;
    return limit;
}

fn deepSeekV4IndexerScore(
    index_query: []const f32,
    index_kv: []const f32,
    index_head_weights: []const f32,
    query_row: usize,
    comp_row: usize,
    index_heads: usize,
    index_head_dim: usize,
) f32 {
    var score: f32 = 0.0;
    const query_width = index_heads * index_head_dim;
    for (0..index_heads) |head| {
        var dot: f32 = 0.0;
        for (0..index_head_dim) |d| {
            dot += index_query[query_row * query_width + head * index_head_dim + d] * index_kv[comp_row * index_head_dim + d];
        }
        score += deepseek_v4_host.sigmoid(index_head_weights[query_row * index_heads + head]) * dot;
    }
    return score / @sqrt(@as(f32, @floatFromInt(index_head_dim)));
}

fn deepSeekV4CompressedAttentionDot(
    query: []const f32,
    key: []const f32,
    query_row: usize,
    key_row: usize,
    query_head: usize,
    kv_head: usize,
    query_width: usize,
    key_width: usize,
    head_dim: usize,
) f32 {
    var dot: f32 = 0.0;
    const q_base = query_row * query_width + query_head * head_dim;
    const k_base = key_row * key_width + kv_head * head_dim;
    for (0..head_dim) |d| dot += query[q_base + d] * key[k_base + d];
    return dot;
}

fn forwardDeepSeekV4FinalHiddenWithStreams(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden_input: CT,
    batch: usize,
    seq_len: usize,
    decode_context: ?*const DecodeContext,
    pre_norm_out: ?*CT,
) !HiddenTensorResult {
    const hidden_size: usize = @intCast(config.hidden_size);
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const total = batch * query_seq_len;
    var name_buf: [256]u8 = undefined;
    var owns_hidden_input = true;
    errdefer if (owns_hidden_input) cb.free(hidden_input);

    var runtime_adapter = DeepSeekV4RuntimeAdapter.init(cb, config);
    const deepseek_runtime = runtime_adapter.runtime();
    const streams = try deepseek_v4.initHyperStreams(cb, allocator, config, hidden_input, total);
    defer allocator.free(streams);
    cb.free(hidden_input);
    owns_hidden_input = false;

    const eval_stride = decoderLayerEvalStride(config, decode_context);
    for (0..config.num_hidden_layers) |layer| {
        if (prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill) {
            debugPrint("prefill-trace: deepseek_v4 stream layer={d} start\n", .{layer});
        }
        const num_kv_heads = config.effectiveKVHeadsForLayer(layer);
        const head_dim = config.effectiveHeadDimForLayer(layer);
        const path = try deepseek_v4.attentionPathForLayer(config, layer);

        const attn_input = try deepseek_v4.hyperPreReduceStreams(cb, allocator, config, deepseek_runtime, streams, total, layer, "attn_hc", &name_buf);
        defer cb.free(attn_input);
        const attn_normed = try applyAttnNorm(cb, allocator, config, attn_input, layer, &name_buf);
        defer cb.free(attn_normed);
        const attn_update = try deepSeekV4AttentionUpdate(cb, allocator, config, deepseek_runtime, attn_normed, batch, seq_len, num_kv_heads, head_dim, layer, path, decode_context, &name_buf);
        defer cb.free(attn_update);
        try deepseek_v4.hyperPostUpdateStreams(cb, allocator, config, deepseek_runtime, streams, attn_update, total, layer, "attn_hc", &name_buf);

        const ffn_input = try deepseek_v4.hyperPreReduceStreams(cb, allocator, config, deepseek_runtime, streams, total, layer, "ffn_hc", &name_buf);
        defer cb.free(ffn_input);
        const ffn_normed = try applyFFNNorm(cb, allocator, config, ffn_input, layer, &name_buf);
        defer cb.free(ffn_normed);
        const ffn_update = try deepseek_v4.feedForward(cb, allocator, config, deepseek_runtime, ffn_normed, total, layer, &name_buf, deepSeekV4MoeContext(decode_context));
        defer cb.free(ffn_update);
        try deepseek_v4.hyperPostUpdateStreams(cb, allocator, config, deepseek_runtime, streams, ffn_update, total, layer, "ffn_hc", &name_buf);

        if (shouldEvalDecoderLayer(eval_stride, layer, config.num_hidden_layers)) {
            const layer_hidden = try deepseek_v4.applyHyperHeadToStreams(cb, allocator, config, deepseek_runtime, streams, total);
            defer cb.free(layer_hidden);
            const eval_started_at = monotonicNowNs();
            try cb.evalTensor(layer_hidden);
            debug_timing_stats.eval_nanos += @intCast(monotonicNowNs() - eval_started_at);
            debug_timing_stats.eval_count += 1;
        }
    }

    const collapsed = try deepseek_v4.applyHyperHeadToStreams(cb, allocator, config, deepseek_runtime, streams, total);
    defer cb.free(collapsed);
    if (pre_norm_out) |out| {
        out.* = try cloneTensorMaterialized(cb, allocator, collapsed);
    }

    const base_w = try getModelWeight(cb, config, "model.norm.weight");
    defer cb.free(base_w);
    const w = try maybeAdjustNormWeight(cb, allocator, config, base_w, hidden_size);
    defer if (w != base_w) cb.free(w);
    const final_hidden = try cb.rmsNorm(collapsed, w, hidden_size, config.norm_eps);
    return .{ .hidden = final_hidden, .total_rows = total };
}

const DeepSeekV4RuntimeAdapter = struct {
    cb: *const ComputeBackend,
    config: Config,

    fn init(cb: *const ComputeBackend, config: Config) @This() {
        return .{ .cb = cb, .config = config };
    }

    fn runtime(self: *@This()) deepseek_v4.Runtime {
        return .{
            .ptr = self,
            .get_weight = getWeight,
            .apply_activation = applyActivationForConfig,
        };
    }

    fn getWeight(ptr: *anyopaque, name: []const u8) anyerror!CT {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return getModelWeight(self.cb, self.config, name);
    }

    fn applyActivationForConfig(ptr: *anyopaque, input: CT) anyerror!CT {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return applyActivation(self.cb, self.config, input);
    }
};

fn deepSeekV4SequenceContext(decode_context: ?*const DecodeContext) deepseek_v4.SequenceContext {
    if (decode_context) |dc| {
        return .{
            .query_sequence_len = dc.query_sequence_len,
            .total_sequence_len = dc.total_sequence_len,
            .mixed_batch = dc.isMixedBatch(),
        };
    }
    return .{};
}

fn deepSeekV4MoeContext(decode_context: ?*const DecodeContext) deepseek_v4.MoeContext {
    if (decode_context) |dc| return .{ .input_ids = dc.input_ids };
    return .{};
}

test "deepseek v4 dispatch rejects unsupported non-sliding attention kinds" {
    try built_architectures.skipUnless(.gpt);
    var csa = Config{ .family = .deepseek_v4 };
    csa.deepseek_v4_attention_schedule_len = 1;
    csa.deepseek_v4_attention_schedule[0] = .compressed_sparse_attention;
    try deepSeekV4AttentionKindUnsupported(csa, 0);

    var hca = Config{ .family = .deepseek_v4 };
    hca.deepseek_v4_attention_schedule_len = 1;
    hca.deepseek_v4_attention_schedule[0] = .heavily_compressed_attention;
    try deepSeekV4AttentionKindUnsupported(hca, 0);
}

test "deepseek v4 cached compressed attention rows match full prefix rows" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    const seq_len: usize = 3;
    const num_heads: usize = 2;
    const head_dim: usize = 2;
    const q_width = num_heads * head_dim;
    const query = [_]f32{
        0.2, 0.1,  0.4,  -0.2,
        0.3, 0.5,  -0.1, 0.2,
        0.6, -0.3, 0.2,  0.7,
    };
    const local = [_]f32{
        0.1, 0.0,
        0.0, 0.2,
        0.3, -0.1,
    };
    const compressed = [_]f32{
        0.05, 0.15,
        0.25, -0.05,
    };
    const positions = [_]u32{ 1, 2 };
    const sinks = [_]f32{ -1.0, -0.5 };

    var full: [seq_len * q_width]f32 = undefined;
    try deepSeekV4CompressedAttentionRows(
        allocator,
        &full,
        &query,
        &local,
        &compressed,
        &positions,
        null,
        null,
        null,
        null,
        &sinks,
        1,
        seq_len,
        num_heads,
        head_dim,
        seq_len,
        std.math.maxInt(usize),
        0,
        0,
    );

    var cached_full: [seq_len * q_width]f32 = undefined;
    try deepSeekV4CompressedAttentionCachedRows(
        allocator,
        &cached_full,
        &query,
        &local,
        &compressed,
        &positions,
        null,
        null,
        null,
        null,
        &sinks,
        0,
        seq_len,
        seq_len,
        num_heads,
        head_dim,
        seq_len,
        std.math.maxInt(usize),
        0,
        0,
    );
    for (full, cached_full) |expected, actual| {
        try std.testing.expectApproxEqAbs(expected, actual, 1e-6);
    }

    var cached_decode: [q_width]f32 = undefined;
    try deepSeekV4CompressedAttentionCachedRows(
        allocator,
        &cached_decode,
        query[2 * q_width ..][0..q_width],
        &local,
        &compressed,
        &positions,
        null,
        null,
        null,
        null,
        &sinks,
        2,
        1,
        seq_len,
        num_heads,
        head_dim,
        seq_len,
        std.math.maxInt(usize),
        0,
        0,
    );
    for (full[2 * q_width ..][0..q_width], cached_decode) |expected, actual| {
        try std.testing.expectApproxEqAbs(expected, actual, 1e-6);
    }
}

const DeepSeekV4DeviceFastPathTestBackend = struct {
    const Record = struct {
        accept: bool = true,
        calls: usize = 0,
        cache_key: usize = 0,
        layer_index: usize = 0,
        path: ?ops.DeepSeekV4CompressedAttentionPath = null,
        query_abs_start: usize = 0,
        query_rows: usize = 0,
        total_tokens: usize = 0,
        num_heads: usize = 0,
        head_dim: usize = 0,
        sliding_window: usize = 0,
        compress_rate: usize = 0,
        top_k: usize = 0,
        index_heads: usize = 0,
        index_head_dim: usize = 0,
        rope_dim: usize = 0,
        rope_theta: f32 = 0.0,
        rope_consecutive_pairs: bool = false,
        eps: f32 = 0.0,
        compressor_gate_width: usize = 0,
        has_indexer: bool = false,
    };

    var active: ?*Record = null;

    const vtable = blk: {
        var vt = native_compute_mod.vtable_impl;
        vt.backendKind = backendKind;
        vt.runDeepSeekV4CompressedAttention = runDeepSeekV4CompressedAttention;
        break :blk vt;
    };

    fn backendKind(_: *anyopaque) ops.BackendKind {
        return .metal;
    }

    fn runDeepSeekV4CompressedAttention(ctx: *anyopaque, request: *const ops.DeepSeekV4CompressedAttentionRequest) anyerror!?CT {
        const record = active orelse return error.MissingDeepSeekV4DeviceFastPathRecorder;
        record.calls += 1;
        record.cache_key = request.cache_key;
        record.layer_index = request.layer_index;
        record.path = request.path;
        record.query_abs_start = request.query_abs_start;
        record.query_rows = request.query_rows;
        record.total_tokens = request.total_tokens;
        record.num_heads = request.num_heads;
        record.head_dim = request.head_dim;
        record.sliding_window = request.sliding_window;
        record.compress_rate = request.compress_rate;
        record.top_k = request.top_k;
        record.index_heads = request.index_heads;
        record.index_head_dim = request.index_head_dim;
        record.rope_dim = request.rope_dim;
        record.rope_theta = request.rope_theta;
        record.rope_consecutive_pairs = request.rope_consecutive_pairs;
        record.eps = request.eps;
        record.compressor_gate_width = request.compressor.gate_width;
        record.has_indexer = request.indexer != null;
        if (!record.accept) return null;

        const out_len = request.query_rows * request.num_heads * request.head_dim;
        if (out_len > 16) return error.TestOutputTooLarge;
        var out = @as([16]f32, @splat(0));
        for (out[0..out_len], 0..) |*value, idx| value.* = 100.0 + @as(f32, @floatFromInt(idx));
        const shape = [_]i32{ @intCast(request.query_rows), @intCast(request.num_heads * request.head_dim) };
        return native_compute_mod.vtable_impl.fromFloat32Shape(ctx, out[0..out_len], &shape);
    }
};

fn deinitDenseTestWeightStore(allocator: std.mem.Allocator, store: *native_compute_mod.WeightStore) void {
    native_compute_mod.deinitPrefetchQueue(store);
    var resident_it = store.resident_weights.iterator();
    while (resident_it.next()) |entry| {
        allocator.free(entry.key_ptr.*);
        entry.value_ptr.deinit();
    }
    store.resident_weights.deinit(allocator);
    store.lazy_weights.deinit(allocator);
}

fn putDenseTestWeight(
    allocator: std.mem.Allocator,
    store: *native_compute_mod.WeightStore,
    name: []const u8,
    shape: []const i64,
    data: []const f32,
) !void {
    const owned_name = try allocator.dupe(u8, name);
    errdefer allocator.free(owned_name);
    var tensor = try tensor_mod.Tensor.initFloat32(allocator, owned_name, shape, data);
    errdefer tensor.deinit();
    try store.resident_weights.put(allocator, owned_name, weight_source_mod.LoadedWeight{ .tensor = tensor });
}

test "deepseek v4 compressed attention dispatches resident backend request and fails closed after device ownership" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &DeepSeekV4DeviceFastPathTestBackend.vtable };

    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.kv_proj.weight", &.{ 2, 2 }, &.{
        1.0, 0.0,
        0.0, 1.0,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.gate_proj.weight", &.{ 1, 2 }, &.{
        0.5, -0.25,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.position_bias", &.{2}, &.{
        0.0, 0.0,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.kv_norm.weight", &.{2}, &.{
        1.0, 1.0,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.indexer.kv_proj.weight", &.{ 2, 2 }, &.{
        1.0, 0.0,
        0.0, 1.0,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.indexer.gate_proj.weight", &.{ 1, 2 }, &.{
        0.25, 0.75,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.indexer.position_bias", &.{2}, &.{
        0.0, 0.0,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.indexer.kv_norm.weight", &.{2}, &.{
        1.0, 1.0,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.indexer.q_b_proj.weight", &.{ 4, 2 }, &.{
        1.0, 0.0,
        0.0, 1.0,
        0.5, 0.0,
        0.0, 0.5,
    });
    try putDenseTestWeight(allocator, &store, "model.layers.0.self_attn.compressor.indexer.weights_proj.weight", &.{ 2, 2 }, &.{
        1.0, 0.0,
        0.0, 1.0,
    });

    var config = Config{
        .family = .deepseek_v4,
        .hidden_size = 2,
        .num_hidden_layers = 1,
        .num_attention_heads = 1,
        .num_key_value_heads = 1,
        .attention_head_dim = 2,
        .sliding_window = 4,
        .deepseek_v4_qk_rope_head_dim = 2,
        .deepseek_v4_q_lora_rank = 2,
        .deepseek_v4_compress_rate_hca = 2,
        .deepseek_v4_compress_rate_csa = 2,
        .deepseek_v4_compress_rope_theta = 160_000.0,
        .deepseek_v4_heavily_compressed_attention_layers = 1,
        .norm_eps = 1e-6,
    };
    config.deepseek_v4_attention_schedule_len = 1;
    config.deepseek_v4_attention_schedule[0] = .heavily_compressed_attention;

    var cache = try DeepSeekV4CompressedCache.init(allocator, 1);
    defer cache.deinit();
    var record = DeepSeekV4DeviceFastPathTestBackend.Record{};
    DeepSeekV4DeviceFastPathTestBackend.active = &record;
    defer DeepSeekV4DeviceFastPathTestBackend.active = null;

    const normed = try cb.fromFloat32Shape(&.{
        0.2, 0.4,
        0.6, 0.8,
    }, &.{ 2, 2 });
    defer cb.free(normed);
    const q_rope = try cb.fromFloat32Shape(&.{
        0.1, 0.2,
        0.3, 0.4,
    }, &.{ 2, 2 });
    defer cb.free(q_rope);
    const local_k = try cb.fromFloat32Shape(&.{
        0.5, 0.6,
        0.7, 0.8,
    }, &.{ 2, 2 });
    defer cb.free(local_k);
    const sinks = try cb.fromFloat32Shape(&.{-1.0}, &.{1});
    defer cb.free(sinks);

    var ctx = DecodeContext{
        .attention_mode = .paged_prefill,
        .total_sequence_len = 2,
        .query_sequence_len = 2,
        .kv_sequence_len = 2,
        .deepseek_v4_compressed_cache = &cache,
    };
    var name_buf: [256]u8 = undefined;
    const out = try deepSeekV4CompressedAttentionReference(
        &cb,
        allocator,
        config,
        normed,
        q_rope,
        q_rope,
        local_k,
        sinks,
        1,
        2,
        2,
        1,
        1,
        2,
        0,
        .heavily_compressed,
        &ctx,
        &name_buf,
    );
    defer cb.free(out);

    try std.testing.expectEqual(@as(usize, 1), record.calls);
    try std.testing.expectEqual(@as(usize, @intFromPtr(&cache)), record.cache_key);
    try std.testing.expectEqual(@as(usize, 0), record.layer_index);
    try std.testing.expectEqual(ops.DeepSeekV4CompressedAttentionPath.heavily_compressed, record.path.?);
    try std.testing.expectEqual(@as(usize, 0), record.query_abs_start);
    try std.testing.expectEqual(@as(usize, 2), record.query_rows);
    try std.testing.expectEqual(@as(usize, 2), record.total_tokens);
    try std.testing.expectEqual(@as(usize, 1), record.num_heads);
    try std.testing.expectEqual(@as(usize, 2), record.head_dim);
    try std.testing.expectEqual(@as(usize, 4), record.sliding_window);
    try std.testing.expectEqual(@as(usize, 2), record.compress_rate);
    try std.testing.expectEqual(@as(usize, 0), record.top_k);
    try std.testing.expectEqual(@as(usize, 0), record.index_heads);
    try std.testing.expectEqual(@as(usize, 0), record.index_head_dim);
    try std.testing.expectEqual(@as(usize, 2), record.rope_dim);
    try std.testing.expectApproxEqAbs(@as(f32, 160_000.0), record.rope_theta, 1e-3);
    try std.testing.expect(record.rope_consecutive_pairs);
    try std.testing.expectApproxEqAbs(@as(f32, 1e-6), record.eps, 1e-9);
    try std.testing.expectEqual(@as(usize, 1), record.compressor_gate_width);
    try std.testing.expect(!record.has_indexer);
    try std.testing.expect(cache.layers[0].device_resident);
    try std.testing.expectEqual(@as(usize, 2), cache.layers[0].token_count);

    var sparse_config = config;
    sparse_config.deepseek_v4_heavily_compressed_attention_layers = 0;
    sparse_config.deepseek_v4_compressed_sparse_attention_layers = 1;
    sparse_config.deepseek_v4_index_n_heads = 2;
    sparse_config.deepseek_v4_index_head_dim = 2;
    sparse_config.deepseek_v4_index_topk = 512;
    sparse_config.deepseek_v4_attention_schedule[0] = .compressed_sparse_attention;
    var sparse_cache = try DeepSeekV4CompressedCache.init(allocator, 1);
    defer sparse_cache.deinit();
    record = .{};
    var sparse_ctx = DecodeContext{
        .attention_mode = .paged_prefill,
        .total_sequence_len = 2,
        .query_sequence_len = 2,
        .kv_sequence_len = 2,
        .deepseek_v4_compressed_cache = &sparse_cache,
    };
    const sparse_out = try deepSeekV4CompressedAttentionReference(
        &cb,
        allocator,
        sparse_config,
        normed,
        q_rope,
        q_rope,
        local_k,
        sinks,
        1,
        2,
        2,
        1,
        1,
        2,
        0,
        .compressed_sparse,
        &sparse_ctx,
        &name_buf,
    );
    defer cb.free(sparse_out);
    try std.testing.expectEqual(@as(usize, 1), record.calls);
    try std.testing.expectEqual(ops.DeepSeekV4CompressedAttentionPath.compressed_sparse, record.path.?);
    try std.testing.expectEqual(@as(usize, 512), record.top_k);
    try std.testing.expectEqual(@as(usize, 2), record.index_heads);
    try std.testing.expectEqual(@as(usize, 2), record.index_head_dim);
    try std.testing.expect(record.has_indexer);
    try std.testing.expect(sparse_cache.layers[0].device_resident);

    const decode_normed = try cb.fromFloat32Shape(&.{ 1.0, 1.1 }, &.{ 1, 2 });
    defer cb.free(decode_normed);
    const decode_q = try cb.fromFloat32Shape(&.{ 0.9, 0.8 }, &.{ 1, 2 });
    defer cb.free(decode_q);
    const decode_local = try cb.fromFloat32Shape(&.{ 0.7, 0.6 }, &.{ 1, 2 });
    defer cb.free(decode_local);
    ctx = .{
        .attention_mode = .paged_decode,
        .total_sequence_len = 3,
        .query_sequence_len = 1,
        .kv_sequence_len = 3,
        .deepseek_v4_compressed_cache = &cache,
    };
    record.accept = false;
    try std.testing.expectError(error.DeepSeekV4CompressedDeviceCacheUnavailable, deepSeekV4CompressedAttentionReference(
        &cb,
        allocator,
        config,
        decode_normed,
        decode_q,
        decode_q,
        decode_local,
        sinks,
        1,
        3,
        1,
        1,
        1,
        2,
        0,
        .heavily_compressed,
        &ctx,
        &name_buf,
    ));
    try std.testing.expectEqual(@as(usize, 2), record.calls);
}

fn deepSeekV4AttentionKindUnsupported(config: Config, layer: usize) !void {
    switch (config.deepseekV4AttentionKind(layer)) {
        .sliding_attention, .compressed_sparse_attention, .heavily_compressed_attention => {},
        .unknown => return error.UnsupportedDeepSeekV4AttentionSchedule,
    }
}

fn finishGemmaDenseNoPleFfnTail(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    sa_out: CT,
    total: usize,
    hidden_size: usize,
    layer: usize,
    ffn_norm_slot: ?usize,
    mlp_gate_slot: ?usize,
    mlp_up_slot: ?usize,
    mlp_down_slot: ?usize,
    mlp_sub_norm_slot: ?usize,
    ple_vectors: ?CT,
    decode_context: ?*const DecodeContext,
    trace_sink: ?*ActivationTraceSink,
) !?CT {
    if (config.family != .gemma or config.usesMoe()) return null;
    if (config.hasPle() and ple_vectors == null) return null;
    if (trace_sink != null) return null;

    var name_buf: [256]u8 = undefined;
    defer cb.free(sa_out);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "attn-residual", sa_out, hidden_size);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "attn_residual", layer, sa_out, hidden_size);

    const ffn_normed = if (ffn_norm_slot) |slot| blk: {
        const raw_norm = try cb.decoderRuntimeApplyRmsNorm(&.{
            .slot = slot,
            .input = sa_out,
            .hidden_size = hidden_size,
            .eps = config.norm_eps,
        });
        break :blk raw_norm orelse try applyGemmaFfnPreNorm(cb, allocator, config, sa_out, layer, &name_buf);
    } else try applyGemmaFfnPreNorm(cb, allocator, config, sa_out, layer, &name_buf);
    defer cb.free(ffn_normed);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-norm", ffn_normed, hidden_size);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_norm", layer, ffn_normed, hidden_size);

    const ffn_started_at = monotonicNowNs();
    if (!disableDecoderRuntimeActivationDebug() and mlp_gate_slot != null and mlp_up_slot != null and mlp_down_slot != null and mlp_sub_norm_slot != null) {
        const ffn_output_scale = if (config.hasPle() or branchGemma4LayerOutputScaleDebug())
            null
        else
            try getLayerOutputScaleWeight(cb, config, layer);
        defer if (ffn_output_scale) |scale| cb.free(scale);
        if (try cb.runGatedFfnResidual(&.{
            .gate_linear_slot = mlp_gate_slot.?,
            .up_linear_slot = mlp_up_slot.?,
            .down_linear_slot = mlp_down_slot.?,
            .input = ffn_normed,
            .residual = sa_out,
            .post_down_rms_norm_slot = mlp_sub_norm_slot,
            .output_scale = ffn_output_scale,
            .hidden_size = hidden_size,
            .intermediate_size = config.intermediateSize(layer),
            .eps = config.norm_eps,
            .activation = decoderRuntimeActivationKind(config.activation),
        })) |ffn_residual| {
            debug_timing_stats.ffn_nanos += @intCast(monotonicNowNs() - ffn_started_at);
            try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-residual", ffn_residual, hidden_size);
            try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_residual", layer, ffn_residual, hidden_size);

            var layer_result = ffn_residual;
            var layer_result_output_scaled = ffn_output_scale != null;
            if (config.hasPle()) {
                const ple = ple_vectors.?;
                const output_scale = try getLayerOutputScaleWeight(cb, config, layer);
                defer if (output_scale) |scale| cb.free(scale);
                const ple_result = try applyPle(cb, allocator, config, layer_result, ple, total, layer, output_scale, &name_buf);
                layer_result_output_scaled = output_scale != null;
                cb.free(layer_result);
                layer_result = ple_result;
            }

            const scaled = if (branchGemma4LayerOutputScaleDebug() or layer_result_output_scaled)
                layer_result
            else
                try applyLayerOutputScale(cb, allocator, config, layer_result, total, hidden_size, layer);
            try maybeDumpGatedLayerStageStats(cb, allocator, layer, "output-scale", scaled, hidden_size);
            try maybeCaptureActivationTrace(trace_sink, cb, allocator, "output_scale", layer, scaled, hidden_size);
            try dumpLayerLastRowStats(cb, allocator, layer, scaled, hidden_size);
            return scaled;
        }
    }

    const ffn_out_raw = try feedForward(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context);
    defer cb.free(ffn_out_raw);
    try maybeDebugLayerTensorLastRow(cb, allocator, layer, "ffn_raw", ffn_out_raw, hidden_size);
    try maybeDebugLayerTensor(cb, allocator, layer, "ffn_raw", ffn_out_raw);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-raw", ffn_out_raw, hidden_size);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_raw", layer, ffn_out_raw, hidden_size);
    debug_timing_stats.ffn_nanos += @intCast(monotonicNowNs() - ffn_started_at);

    const ffn_residual = residual_blk: {
        if (allowGemmaRmsNormAddResidualFusion(trace_sink) and (config.hasPle() or !branchGemma4LayerOutputScaleDebug())) {
            if (try applyGemmaFfnPostNormResidual(cb, allocator, config, ffn_out_raw, sa_out, layer, &name_buf)) |fused| {
                break :residual_blk fused;
            }
        }
        const ffn_out = try applyGemmaFfnPostNorm(cb, allocator, config, ffn_out_raw, layer, &name_buf);
        defer if (ffn_out != ffn_out_raw) cb.free(ffn_out);
        try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-post", ffn_out, hidden_size);
        try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_post", layer, ffn_out, hidden_size);
        if (config.hasPle() or !branchGemma4LayerOutputScaleDebug()) {
            break :residual_blk try cb.residualAdd(ffn_out, sa_out);
        }
        break :residual_blk try addLayerOutputScaledBranch(cb, allocator, config, ffn_out, sa_out, total, hidden_size, layer);
    };
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-residual", ffn_residual, hidden_size);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_residual", layer, ffn_residual, hidden_size);

    var layer_result = ffn_residual;
    var layer_result_output_scaled = false;
    if (config.hasPle()) {
        const ple = ple_vectors.?;
        const output_scale = try getLayerOutputScaleWeight(cb, config, layer);
        defer if (output_scale) |scale| cb.free(scale);
        const ple_result = try applyPle(cb, allocator, config, layer_result, ple, total, layer, output_scale, &name_buf);
        layer_result_output_scaled = output_scale != null;
        cb.free(layer_result);
        layer_result = ple_result;
    }

    const scaled = if (branchGemma4LayerOutputScaleDebug() or layer_result_output_scaled)
        layer_result
    else
        try applyLayerOutputScale(cb, allocator, config, layer_result, total, hidden_size, layer);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "output-scale", scaled, hidden_size);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "output_scale", layer, scaled, hidden_size);
    try dumpLayerLastRowStats(cb, allocator, layer, scaled, hidden_size);
    return scaled;
}

/// Takes ownership of the incoming hidden rows. Each layer owns its KV on
/// this backend. The stage protocol currently admits only independent A4B
/// layers without per-layer inputs or shared KV donors.
pub fn forwardA4bStage(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    begin: usize,
    end: usize,
    context: *const DecodeContext,
) !CT {
    const env_scope = ForwardEnvScope.enter();
    defer env_scope.exit();
    var hidden = input;
    errdefer cb.free(hidden);
    if (!gemma4_runtime.isQualifiedA4bArchitecture(config) or config.num_kv_shared_layers != 0 or
        config.ple_hidden_size != 0 or begin >= end or end > config.num_hidden_layers) return error.UnsupportedShape;
    const group_decode = cb.kind() == .metal and isDecodeStep(context) and end - begin > 1 and
        getenvBool("ANTFLY_METAL_ENABLE_A4B_STAGE_DECODE_FRAME");
    var retained = std.ArrayListUnmanaged(CT).empty;
    defer {
        for (retained.items) |tensor| cb.free(tensor);
        retained.deinit(allocator);
    }
    const Submission = @import("../execution/submission.zig").Scope;
    var frame = if (group_decode) try Submission.beginDecoder(cb, .decode, false, false) else Submission{ .backend = cb };
    defer frame.deinit();
    if (frame.owns) try retained.ensureTotalCapacity(allocator, end - begin);
    for (begin..end) |layer| {
        const next = try decoderBlock(cb, allocator, config, hidden, 1, context.total_sequence_len, config.effectiveKVHeadsForLayer(layer), config.effectiveHeadDimForLayer(layer), layer, context, null, &.{}, null, null, null, null, null, null);
        if (next != hidden) {
            if (frame.owns) retained.appendAssumeCapacity(hidden) else cb.free(hidden);
        }
        hidden = next;
    }
    try frame.finish();
    return hidden;
}

fn decoderBlock(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    batch: usize,
    seq_len: usize,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    raw_overrides: *const Layer0DecoderOverrides,
    layer0_attn_norm_override: ?CT,
    layer0_fused_qkv_override: ?CT,
    layer0_q_override: ?CT,
    layer0_k_override: ?CT,
    layer0_v_override: ?CT,
    trace_sink: ?*ActivationTraceSink,
) !CT {
    // A4B needs host synchronization to read the selected experts and a few
    // scalar weights. Keep the device work framed across those explicit
    // boundaries: host readbacks flush and reopen the active frame. This
    // replaces the per-op synchronous command buffers used by the generic
    // path without changing routing or residency.
    const layer_regime: ?ops.DecoderRuntimeFrameRegime = regime: {
        if (cb.kind() != .metal) break :regime null;
        const decode = isDecodeStep(decode_context);
        if (decode and gemma4_runtime.isQualifiedA4bArchitecture(config) and
            !@import("../util/resident_experts.zig").scheduleOff("layer_frame")) break :regime .decode;
        if (batch == 1 and decode_context != null and decode_context.?.attention_mode == .paged_prefill and
            decode_context.?.query_sequence_len > 1 and gemma4_runtime.isQualifiedA4bArchitecture(config) and
            !@import("../util/resident_experts.zig").scheduleOff("prefill_layer_frame") and
            (getenvBool("ANTFLY_METAL_ENABLE_A4B_PREFILL_LAYER_FRAME") or
                resident_experts.fastPathFor(config.resident_experts))) break :regime .prefill;
        if (config.family == .qwen3_vl) {
            if (decode and qwen3VlMetalDecodeFrameEnabled()) break :regime .decode;
            if (qwen3VlMetalPrefillFastPathEnabled() and
                decoderOverrideLayerSlot(&raw_overrides.attn_q_slots, layer) != null and
                decoderOverrideLayerSlot(&raw_overrides.mlp_down_slots, layer) != null and
                decode_context != null and decode_context.?.attention_mode == .paged_prefill and
                decode_context.?.query_sequence_len > 1) break :regime .prefill;
        }
        if (decode and config.family == .gemma and config.hasPle() and config.usesGemma4Channels() and
            batch <= 4 and decode_context != null and decode_context.?.kv_batch != null and
            !getenvBool("ANTFLY_GEMMA4_METAL_OCR_DISABLE_LAYER_FRAMES")) break :regime .decode;
        break :regime null;
    };
    const Submission = @import("../execution/submission.zig").Scope;
    var frame: Submission = if (layer_regime != null) try Submission.begin(cb) else .{ .backend = cb };
    defer frame.deinit();
    if (frame.owns) try cb.decoderRuntimeSetActiveFrameRegime(layer_regime.?);

    const owns_ocr_prefill_scope = if (config.hasQwen35VisionArchitectureContract() and
        decode_context != null and decode_context.?.attention_mode == .paged_prefill and
        decode_context.?.query_sequence_len > 1)
        try metal_compute_mod.MetalCompute.beginOcrEncoderScope(cb, .prefill)
    else
        false;
    defer if (owns_ocr_prefill_scope) cb.decoderRuntimeEndPlannedComputeScope();

    const result = try decoderBlockImpl(
        cb,
        allocator,
        config,
        hidden,
        batch,
        seq_len,
        num_kv_heads,
        head_dim,
        layer,
        decode_context,
        ple_vectors,
        raw_overrides,
        layer0_attn_norm_override,
        layer0_fused_qkv_override,
        layer0_q_override,
        layer0_k_override,
        layer0_v_override,
        trace_sink,
    );
    errdefer cb.free(result);
    try frame.finish();
    return result;
}

fn decoderBlockImpl(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    batch: usize,
    seq_len: usize,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
    raw_overrides: *const Layer0DecoderOverrides,
    layer0_attn_norm_override: ?CT,
    layer0_fused_qkv_override: ?CT,
    layer0_q_override: ?CT,
    layer0_k_override: ?CT,
    layer0_v_override: ?CT,
    trace_sink: ?*ActivationTraceSink,
) !CT {
    const attn_started_at = monotonicNowNs();
    var compute_region_scope = try cb.decoderRuntimePushComputeRegion(.attention);
    defer compute_region_scope.deinit();
    const hidden_size = config.hidden_size;
    const num_heads = config.num_attention_heads;
    const query_seq_len = actualQuerySeqLen(seq_len, decode_context);
    const input_rows = batch * query_seq_len;
    var total = input_rows;

    if (comptime build_options.enable_metal) {
        if (trace_sink == null and decode_context != null and decode_context.?.prepared_lighton_decode and
            query_seq_len == 1 and batch >= 1 and batch <= 64 and config.hasQwen35VisionArchitectureContract() and
            config.layerUsesQwen35LinearAttention(layer) and layer < 32 and no_overrides: {
            inline for (.{ "attn_norm_slots", "attn_q_slots", "attn_k_slots", "attn_v_slots", "fused_qkv_linear_slots", "attn_out_proj_linear_slots", "attn_sub_norm_slots", "ffn_norm_slots", "mlp_fc1_slots", "mlp_fc2_slots", "mlp_gate_slots", "mlp_up_slots", "mlp_sub_norm_slots", "mlp_down_slots" }) |name| {
                if (@field(raw_overrides, name)[layer] != null) break :no_overrides false;
            }
            break :no_overrides true;
        } and
            layer0_attn_norm_override == null and layer0_fused_qkv_override == null and layer0_q_override == null and layer0_k_override == null and layer0_v_override == null)
        {
            var states: [64]*metal_compute_mod.MetalRecurrentState = undefined;
            var count: usize = 0;
            if (batch == 1) {
                if (decode_context.?.recurrent_state_cache) |cache| if (cache.layerState(layer)) |state| {
                    states[0] = &state.device;
                    count = 1;
                };
            } else if (decode_context.?.qwen35_linear_batch) |caches| {
                if (caches.len == batch) for (caches) |cache| {
                    const state = if (cache) |value| value.layerState(layer) else null;
                    if (state == null) break;
                    states[count] = &state.?.device;
                    count += 1;
                };
            }
            const Weights = struct {
                cb: *const ComputeBackend,
                config: Config,
                layer: usize,
                pub fn weight(source: @This(), suffix: []const u8) !CT {
                    var name: [256]u8 = undefined;
                    return getModelWeight(source.cb, source.config, try std.fmt.bufPrint(&name, "model.layers.{d}.{s}", .{ source.layer, suffix }));
                }
            };
            if (count == batch) if (try metal_compute_mod.MetalCompute.lightOnPreparedLinearBlock(cb, config, hidden, states[0..count], layer, Weights{ .cb = cb, .config = config, .layer = layer })) |result| return result;
        }
    }

    var name_buf: [256]u8 = undefined;
    var attn_norm_slot = decoderOverrideLayerSlot(&raw_overrides.attn_norm_slots, layer);
    var attn_q_slot = decoderOverrideLayerSlot(&raw_overrides.attn_q_slots, layer);
    var attn_k_slot = decoderOverrideLayerSlot(&raw_overrides.attn_k_slots, layer);
    var attn_v_slot = decoderOverrideLayerSlot(&raw_overrides.attn_v_slots, layer);
    var fused_qkv_linear_slot = decoderOverrideLayerSlot(&raw_overrides.fused_qkv_linear_slots, layer);
    var attn_out_proj_linear_slot = decoderOverrideLayerSlot(&raw_overrides.attn_out_proj_linear_slots, layer);
    var attn_sub_norm_slot = decoderOverrideLayerSlot(&raw_overrides.attn_sub_norm_slots, layer);
    var ffn_norm_slot = decoderOverrideLayerSlot(&raw_overrides.ffn_norm_slots, layer);
    var mlp_fc1_slot = decoderOverrideLayerSlot(&raw_overrides.mlp_fc1_slots, layer);
    var mlp_fc2_slot = decoderOverrideLayerSlot(&raw_overrides.mlp_fc2_slots, layer);
    var mlp_gate_slot = decoderOverrideLayerSlot(&raw_overrides.mlp_gate_slots, layer);
    var mlp_up_slot = decoderOverrideLayerSlot(&raw_overrides.mlp_up_slots, layer);
    var mlp_sub_norm_slot = decoderOverrideLayerSlot(&raw_overrides.mlp_sub_norm_slots, layer);
    var mlp_down_slot = decoderOverrideLayerSlot(&raw_overrides.mlp_down_slots, layer);
    if (disablePreparedDecoderSlotsDebug()) {
        attn_norm_slot = null;
        attn_q_slot = null;
        attn_k_slot = null;
        attn_v_slot = null;
        fused_qkv_linear_slot = null;
        attn_out_proj_linear_slot = null;
        attn_sub_norm_slot = null;
        ffn_norm_slot = null;
        mlp_fc1_slot = null;
        mlp_fc2_slot = null;
        mlp_gate_slot = null;
        mlp_up_slot = null;
        mlp_sub_norm_slot = null;
        mlp_down_slot = null;
    }
    // --- Self-attention sublayer ---
    // Pre-norm
    const attn_norm_started_at = monotonicNowNs();
    const normed = if (layer == 0 and layer0_attn_norm_override != null)
        layer0_attn_norm_override.?
    else if (attn_norm_slot != null) blk: {
        const raw_norm = switch (config.norm_type) {
            .layer_norm => try cb.decoderRuntimeApplyLayerNorm(&.{
                .slot = attn_norm_slot.?,
                .input = hidden,
                .hidden_size = hidden_size,
                .eps = config.norm_eps,
            }),
            .rms_norm => try cb.decoderRuntimeApplyRmsNorm(&.{
                .slot = attn_norm_slot.?,
                .input = hidden,
                .hidden_size = hidden_size,
                .eps = config.norm_eps,
            }),
        };
        break :blk raw_norm orelse try applyAttnNorm(cb, allocator, config, hidden, layer, &name_buf);
    } else try applyAttnNorm(cb, allocator, config, hidden, layer, &name_buf);
    defer freeTensorWithCleanup(cb, normed, raw_overrides.cleanup);
    debug_timing_stats.attention_norm_nanos += @intCast(monotonicNowNs() - attn_norm_started_at);
    try maybeDebugLayerTensorLastRow(cb, allocator, layer, "attn_norm", normed, hidden_size);
    try maybeDebugLayerTensor(cb, allocator, layer, "attn_norm", normed);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "attn-norm", normed, hidden_size);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "attn_norm", layer, normed, hidden_size);
    if (prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill and layer == 0) {
        debugPrint("prefill-trace: gpt layer0 attn norm done\n", .{});
    }

    if (config.family == .deepseek_v4) {
        return try deepSeekV4DecoderBlockAfterAttnNorm(
            cb,
            allocator,
            config,
            normed,
            hidden,
            batch,
            seq_len,
            num_kv_heads,
            head_dim,
            layer,
            decode_context,
            &name_buf,
        );
    }

    // Q, K, V projections
    const attn_qkv_started_at = monotonicNowNs();
    if (config.layerUsesQwen35LinearAttention(layer)) {
        const fuse_residual = if (comptime build_options.enable_cuda)
            trace_sink == null and config.hasQwen35VisionArchitectureContract() and @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnProjectionResidualEnabled(cb)
        else
            false;
        const attn_out = try qwen35LinearAttentionWithResidual(cb, allocator, config, normed, batch, query_seq_len, layer, decode_context, &name_buf, if (fuse_residual) hidden else null);
        defer if (!fuse_residual) freeTensorWithCleanup(cb, attn_out, raw_overrides.cleanup);
        const attn_res = if (fuse_residual) attn_out else try layerResidual(cb, attn_out, hidden, .attention);
        errdefer freeTensorWithCleanup(cb, attn_res, raw_overrides.cleanup);

        compute_region_scope.deinit();
        compute_region_scope = try cb.decoderRuntimePushComputeRegion(.ffn_norm);
        if (try tryDenseSiluFfnBlock(cb, config, attn_res, total, total, layer, &name_buf, decode_context, raw_overrides.cleanup)) |result| {
            freeTensorWithCleanup(cb, attn_res, raw_overrides.cleanup);
            return result;
        }
        const ffn_normed = try applyFFNNorm(cb, allocator, config, attn_res, layer, &name_buf);
        defer freeTensorWithCleanup(cb, ffn_normed, raw_overrides.cleanup);
        compute_region_scope.deinit();
        compute_region_scope = try cb.decoderRuntimePushComputeRegion(.ffn);
        const ffn_started_at = monotonicNowNs();
        const ffn_out = try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
        defer freeTensorWithCleanup(cb, ffn_out, raw_overrides.cleanup);
        debug_timing_stats.ffn_nanos += @intCast(monotonicNowNs() - ffn_started_at);

        const result = try layerResidual(cb, ffn_out, attn_res, .layer_output);
        freeTensorWithCleanup(cb, attn_res, raw_overrides.cleanup);
        try dumpLayerLastRowStats(cb, allocator, layer, result, hidden_size);
        return result;
    }

    const shares_kv = config.layerSharesKv(layer) and !disableSharedKvDebug();
    const kv_source_layer = if (shares_kv) config.kvDonorLayerIndex(layer).? else layer;
    const kv_layer_index = config.compactQwen35KvStorageLayerIndex(kv_source_layer) orelse return error.InvalidKvLayerIndex;
    if (config.gemma4_mtp_assistant and traceGemma4MtpDonorDebug()) {
        const mode_name = if (decode_context) |ctx| @tagName(ctx.attention_mode) else "none";
        const total_sequence_len = if (decode_context) |ctx| ctx.total_sequence_len else seq_len;
        const query_sequence_len = if (decode_context) |ctx| ctx.query_sequence_len else query_seq_len;
        const kv_sequence_len = if (decode_context) |ctx| ctx.kv_sequence_len else seq_len;
        const has_kv_cache = if (decode_context) |ctx| ctx.kv_cache != null else false;
        const has_kv_storage = if (decode_context) |ctx| ctx.kv_storage != null else false;
        std.debug.print(
            "gemma4_mtp_donor: layer={d} sliding={} shares_kv={} donor={d} mode={s} total={d} query={d} kv={d} has_kv_cache={} has_kv_storage={}\n",
            .{ layer, config.layerUsesSlidingAttention(layer), shares_kv, kv_layer_index, mode_name, total_sequence_len, query_sequence_len, kv_sequence_len, has_kv_cache, has_kv_storage },
        );
    }

    // Shared KV layers read K/V from their donor layer's cache — create placeholder zeros.
    const kv_dim: usize = @as(usize, num_kv_heads) * head_dim;
    const q_dim: usize = @as(usize, num_heads) * head_dim;
    if ((decode_context == null or decode_context.?.forward_kv_reuse == null) and !disableDecoderRuntimeActivationDebug() and !shares_kv and config.family != .gpt2 and
        config.family != .qwen3 and config.family != .qwen3_vl and config.family != .qwen3_5 and
        attn_q_slot != null and attn_k_slot != null and attn_v_slot != null and
        attn_out_proj_linear_slot != null and mlp_gate_slot != null and
        mlp_up_slot != null and mlp_down_slot != null and
        (!config.hasPle() or cb.kind() != .cuda or platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_GATED_BLOCK")))
    {
        if (prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill and layer == 0) {
            debugPrint("prefill-trace: gpt layer0 gated block attempt input path\n", .{});
        }
        var block_ple_input: ?CT = null;
        defer if (block_ple_input) |ple_ct| freeTensorWithCleanup(cb, ple_ct, raw_overrides.cleanup);
        var block_output_scale: ?CT = null;
        defer if (block_output_scale) |scale| freeTensorWithCleanup(cb, scale, raw_overrides.cleanup);
        if (config.family == .gemma and config.hasPle()) {
            if (ple_vectors) |ple| {
                const ple_dim: usize = config.ple_hidden_size;
                const ple_offset = layer * ple_dim;
                block_ple_input = try cb.sliceLastDim(ple, ple_offset, ple_offset + ple_dim);
                block_output_scale = try getLayerOutputScaleWeight(cb, config, layer);
            }
        }
        const block_rope_active_dim = if (config.family == .gemma and config.position_encoding == .rope)
            config.layerRopeActiveDim(layer)
        else
            0;
        const block_rope_theta = if (block_rope_active_dim != 0)
            config.layerRopeEffectiveTheta(layer)
        else
            10000.0;
        const block_started_at = monotonicNowNs();
        debug_timing_stats.gated_block_attempts += 1;
        debug_timing_stats.gated_block_input_attempts += 1;
        if (try cb.runGatedDecoderBlock(&.{
            .attention_input = normed,
            .residual = hidden,
            .attention = blk: {
                var attention = attentionContext(seq_len, decode_context);
                attention.layer_index = kv_layer_index;
                attention.skip_kv_write = shares_kv;
                setLayerAttentionWindow(&attention, config, layer, decode_context);
                if (disableSlidingAttentionDebug()) attention.sliding_window = 0;
                break :blk attention;
            },
            .num_heads = num_heads,
            .num_kv_heads = num_kv_heads,
            .head_dim = head_dim,
            .q_linear_slot = attn_q_slot.?,
            .k_linear_slot = attn_k_slot.?,
            .v_linear_slot = attn_v_slot.?,
            .rope_active_dim = block_rope_active_dim,
            .rope_theta = block_rope_theta,
            .rope_freq_scale = config.rope_freq_scale,
            .rope_consecutive_pairs = config.rope_layout == .consecutive_pairs,
            .global_head_dim = config.global_head_dim,
            .attention_linear_slot = attn_out_proj_linear_slot.?,
            .attention_post_linear_rms_norm_slot = if (config.family == .gemma) attn_sub_norm_slot else null,
            .hidden_size = hidden_size,
            .eps = config.norm_eps,
            .ffn_layer_norm_slot = if (config.norm_type == .layer_norm) ffn_norm_slot.? else null,
            .ffn_rms_norm_slot = if (config.norm_type == .rms_norm) ffn_norm_slot.? else null,
            .ffn_post_gate_rms_norm_slot = if (config.family == .bitnet) mlp_sub_norm_slot else null,
            .ffn_post_down_rms_norm_slot = if (config.family == .gemma) mlp_sub_norm_slot else null,
            .gate_ffn_linear_slot = mlp_gate_slot.?,
            .up_ffn_linear_slot = mlp_up_slot.?,
            .down_ffn_linear_slot = mlp_down_slot.?,
            .intermediate_size = config.intermediateSize(layer),
            .activation = decoderRuntimeActivationKind(config.activation),
            .ple = block_ple_input,
            .ple_hidden_size = if (block_ple_input != null) config.ple_hidden_size else 0,
            .output_scale = block_output_scale,
            .graph_plan_tail_vocab_size = config.vocab_size,
        })) |block_out| {
            debug_timing_stats.gated_block_successes += 1;
            debug_timing_stats.gated_block_input_successes += 1;
            const block_elapsed = monotonicNowNs() - block_started_at;
            debug_timing_stats.attention_nanos += @intCast(block_elapsed);
            debug_timing_stats.ffn_nanos += @intCast(block_elapsed);
            if (decode_context) |ctx| {
                switch (ctx.attention_mode) {
                    .paged_prefill => debug_timing_stats.gated_block_input_prefill_nanos += @intCast(block_elapsed),
                    .paged_decode => debug_timing_stats.gated_block_input_decode_nanos += @intCast(block_elapsed),
                    else => {},
                }
            }
            if (prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill and layer == 0) {
                debugPrint("prefill-trace: gpt layer0 gated block input success\n", .{});
            }
            return block_out;
        }
        if (prefillTraceEnabled() and decode_context != null and decode_context.?.attention_mode == .paged_prefill and layer == 0) {
            debugPrint("prefill-trace: gpt layer0 gated block input null\n", .{});
        }
    }
    if (allowDenseBlockFastPath(decode_context) and
        !disableDecoderRuntimeActivationDebug() and !shares_kv and config.family == .gpt2 and
        fused_qkv_linear_slot != null and attn_out_proj_linear_slot != null and
        mlp_fc1_slot != null and mlp_fc2_slot != null)
    {
        const block_started_at = monotonicNowNs();
        debug_timing_stats.dense_block_attempts += 1;
        if (try cb.runDenseDecoderBlock(&.{
            .attention_input = normed,
            .residual = hidden,
            .attention = blk: {
                var attention = attentionContext(seq_len, decode_context);
                attention.layer_index = kv_layer_index;
                attention.skip_kv_write = shares_kv;
                setLayerAttentionWindow(&attention, config, layer, decode_context);
                if (disableSlidingAttentionDebug()) attention.sliding_window = 0;
                break :blk attention;
            },
            .num_heads = num_heads,
            .num_kv_heads = num_kv_heads,
            .head_dim = head_dim,
            .fused_qkv_linear_slot = fused_qkv_linear_slot.?,
            .attention_linear_slot = attn_out_proj_linear_slot.?,
            .hidden_size = hidden_size,
            .eps = config.norm_eps,
            .ffn_layer_norm_slot = if (config.norm_type == .layer_norm) ffn_norm_slot.? else null,
            .ffn_rms_norm_slot = if (config.norm_type == .rms_norm) ffn_norm_slot.? else null,
            .first_ffn_linear_slot = mlp_fc1_slot.?,
            .second_ffn_linear_slot = mlp_fc2_slot.?,
            .intermediate_size = config.intermediateSize(layer),
            .activation = decoderRuntimeActivationKind(config.activation),
        })) |block_out| {
            debug_timing_stats.dense_block_successes += 1;
            const block_elapsed = monotonicNowNs() - block_started_at;
            debug_timing_stats.attention_nanos += @intCast(block_elapsed);
            debug_timing_stats.ffn_nanos += @intCast(block_elapsed);
            return block_out;
        }
    }
    const fused_qkv_override_active = layer == 0 and layer0_fused_qkv_override != null and !shares_kv and config.family == .gpt2;
    const fused_qkv_linear_slot_active = fused_qkv_linear_slot != null and !shares_kv and config.family == .gpt2;
    const split_qkv_override_active = layer == 0 and layer0_q_override != null and layer0_k_override != null and layer0_v_override != null and !shares_kv;
    const AttentionProjectionSet = struct {
        q: CT,
        q_gate: ?CT = null,
        k: CT,
        v_omitted: bool = false,
        v: CT,
        prepared_rope: bool = false,
        gate_sigmoid: bool = false,
    };
    var projected: AttentionProjectionSet = if (fused_qkv_override_active) blk: {
        const fused_qkv = layer0_fused_qkv_override.?;
        defer freeTensorWithCleanup(cb, fused_qkv, raw_overrides.cleanup);
        const q = try cb.sliceLastDim(fused_qkv, 0, q_dim);
        errdefer freeTensorWithCleanup(cb, q, raw_overrides.cleanup);
        const k = try cb.sliceLastDim(fused_qkv, q_dim, q_dim + kv_dim);
        errdefer freeTensorWithCleanup(cb, k, raw_overrides.cleanup);
        const v = try cb.sliceLastDim(fused_qkv, q_dim + kv_dim, q_dim + kv_dim * 2);
        break :blk .{ .q = q, .k = k, .v = v };
    } else if (fused_qkv_linear_slot_active) blk: {
        const fused_qkv = (try cb.decoderRuntimeApplyLinear(&.{
            .slot = fused_qkv_linear_slot.?,
            .input = normed,
            .in_dim = hidden_size,
            .out_dim = q_dim + kv_dim * 2,
        })) orelse break :blk blk_fallback: {
            const q = try attnProject(cb, allocator, config, normed, total, hidden_size, num_heads * head_dim, layer, "q", &name_buf);
            errdefer freeTensorWithCleanup(cb, q, raw_overrides.cleanup);
            const k = try attnProject(cb, allocator, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "k", &name_buf);
            errdefer freeTensorWithCleanup(cb, k, raw_overrides.cleanup);
            const projected_v = try attnProject(cb, allocator, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "v", &name_buf);
            break :blk_fallback .{ .q = q, .k = k, .v = projected_v };
        };
        defer freeTensorWithCleanup(cb, fused_qkv, raw_overrides.cleanup);
        const q = try cb.sliceLastDim(fused_qkv, 0, q_dim);
        errdefer freeTensorWithCleanup(cb, q, raw_overrides.cleanup);
        const k = try cb.sliceLastDim(fused_qkv, q_dim, q_dim + kv_dim);
        errdefer freeTensorWithCleanup(cb, k, raw_overrides.cleanup);
        const v = try cb.sliceLastDim(fused_qkv, q_dim + kv_dim, q_dim + kv_dim * 2);
        break :blk .{ .q = q, .k = k, .v = v };
    } else if (split_qkv_override_active) blk: {
        break :blk .{ .q = layer0_q_override.?, .k = layer0_k_override.?, .v = layer0_v_override.? };
    } else blk: {
        const q_projection_dim: usize = if (config.family == .qwen3_5 and config.qwen35_attn_output_gate) q_dim * 2 else q_dim;
        if (config.family == .gemma and !shares_kv and !config.layerOmitsVProj(layer) and
            q_projection_dim == q_dim and attn_q_slot != null and attn_k_slot != null and attn_v_slot != null)
        {
            if (try cb.decoderRuntimeApplyLinearQkv(&.{
                .q_slot = attn_q_slot.?,
                .k_slot = attn_k_slot.?,
                .v_slot = attn_v_slot.?,
                .input = normed,
                .in_dim = hidden_size,
                .q_out_dim = q_dim,
                .kv_out_dim = kv_dim,
            })) |qkv| {
                break :blk .{ .q = qkv.first, .k = qkv.second, .v = qkv.third };
            }
        }
        // A backend with a fused Q/K/V entry (CUDA stages the shared
        // activation once; Metal projects one row through the three slots in
        // one kernel) takes the three no-bias projections together. Qwen3-VL
        // has the same projection contract as Gemma here, so keep it on the
        // existing BF16/Q4-aware triple route instead of converting the
        // activation three times.
        const use_fused_qkv = config.family == .gemma or config.family == .qwen3_vl;
        if ((cb.kind() == .cuda or cb.kind() == .graph or cb.vtable.linearNoBiasQkv != null) and use_fused_qkv and !shares_kv and !config.layerOmitsVProj(layer) and q_projection_dim == q_dim) {
            const q_name = std.fmt.bufPrint(&name_buf, "model.layers.{d}.self_attn.q_proj.weight", .{layer}) catch return error.NameTooLong;
            const q_w = try getModelWeight(cb, config, q_name);
            defer freeTensorWithCleanup(cb, q_w, raw_overrides.cleanup);
            var k_name_buf: [256]u8 = undefined;
            const k_name = std.fmt.bufPrint(&k_name_buf, "model.layers.{d}.self_attn.k_proj.weight", .{layer}) catch return error.NameTooLong;
            const k_w = try getModelWeight(cb, config, k_name);
            defer freeTensorWithCleanup(cb, k_w, raw_overrides.cleanup);
            var v_name_buf: [256]u8 = undefined;
            const v_name = std.fmt.bufPrint(&v_name_buf, "model.layers.{d}.self_attn.v_proj.weight", .{layer}) catch return error.NameTooLong;
            const v_w = try getModelWeight(cb, config, v_name);
            defer freeTensorWithCleanup(cb, v_w, raw_overrides.cleanup);
            const qkv = try cb.linearNoBiasQkv(normed, q_w, k_w, v_w, total, hidden_size, q_dim, kv_dim);
            break :blk .{ .q = qkv.first, .k = qkv.second, .v = qkv.third };
        }
        const q_projected = if (attn_q_slot != null)
            (try cb.decoderRuntimeApplyLinear(&.{
                .slot = attn_q_slot.?,
                .input = normed,
                .in_dim = hidden_size,
                .out_dim = q_projection_dim,
            })) orelse try attnProject(cb, allocator, config, normed, total, hidden_size, @intCast(q_projection_dim), layer, "q", &name_buf)
        else
            try attnProject(cb, allocator, config, normed, total, hidden_size, @intCast(q_projection_dim), layer, "q", &name_buf);
        var q_projected_owned = true;
        defer if (q_projected_owned) freeTensorWithCleanup(cb, q_projected, raw_overrides.cleanup);
        const separate_kv_prefill = cb.kind() == .metal and resident_experts.resident_decode_request and
            total > 1 and hidden_size == 2816 and num_kv_heads * head_dim == 2048 and
            (getenvBool("ANTFLY_INFERENCE_METAL_PREFILL_SEPARATE_KV") or
                (total == 870 and getenvBool("ANTFLY_INFERENCE_METAL_PREFILL_F32_KV")));
        const k: CT, const v_omitted_local: bool, const v_local: CT = if (shares_kv)
            .{ try createZeroCT(cb, allocator, total, kv_dim), false, try createZeroCT(cb, allocator, total, kv_dim) }
        else if (attn_k_slot != null and attn_v_slot != null and (config.family == .qwen3 or config.family == .qwen3_vl)) blk_kv: {
            // The dense K/V pair slot path is not Qwen3-correct for Jina v5;
            // individual prepared slots match the dynamic Metal projections.
            const k_local = (try cb.decoderRuntimeApplyLinear(&.{
                .slot = attn_k_slot.?,
                .input = normed,
                .in_dim = hidden_size,
                .out_dim = num_kv_heads * head_dim,
            })) orelse try attnProject(cb, allocator, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "k", &name_buf);
            errdefer freeTensorWithCleanup(cb, k_local, raw_overrides.cleanup);
            const v_local = (try cb.decoderRuntimeApplyLinear(&.{
                .slot = attn_v_slot.?,
                .input = normed,
                .in_dim = hidden_size,
                .out_dim = num_kv_heads * head_dim,
            })) orelse try attnProject(cb, allocator, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "v", &name_buf);
            break :blk_kv .{ k_local, false, v_local };
        } else if (attn_k_slot != null and attn_v_slot != null and config.family != .gemma) blk_kv: {
            const kv = (try cb.decoderRuntimeApplyLinearPair(&.{
                .slot_a = attn_k_slot.?,
                .slot_b = attn_v_slot.?,
                .input = normed,
                .in_dim = hidden_size,
                .out_dim = num_kv_heads * head_dim,
            })) orelse try attnProjectPair(cb, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "k", "v", &name_buf);
            break :blk_kv .{ kv.first, false, kv.second };
        } else if (config.family == .gemma and !config.layerOmitsVProj(layer) and !separate_kv_prefill) blk_kv: {
            if (attn_k_slot != null and attn_v_slot != null) {
                const kv = (try cb.decoderRuntimeApplyLinearPair(&.{
                    .slot_a = attn_k_slot.?,
                    .slot_b = attn_v_slot.?,
                    .input = normed,
                    .in_dim = hidden_size,
                    .out_dim = num_kv_heads * head_dim,
                })) orelse try attnProjectPair(cb, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "k", "v", &name_buf);
                break :blk_kv .{ kv.first, false, kv.second };
            }
            const kv = try attnProjectPair(cb, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "k", "v", &name_buf);
            break :blk_kv .{ kv.first, false, kv.second };
        } else if (config.family == .bitnet) blk_kv: {
            const kv = try attnProjectPair(cb, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "k", "v", &name_buf);
            break :blk_kv .{ kv.first, false, kv.second };
        } else blk_kv: {
            const k_local = try attnProject(cb, allocator, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "k", &name_buf);
            errdefer freeTensorWithCleanup(cb, k_local, raw_overrides.cleanup);
            const projected_v = attnProject(cb, allocator, config, normed, total, hidden_size, num_kv_heads * head_dim, layer, "v", &name_buf);
            break :blk_kv if (projected_v) |v|
                .{ k_local, false, v }
            else |err| switch (err) {
                error.MissingWeight, error.WeightNotFound => if (config.layerOmitsVProj(layer))
                    .{ k_local, true, k_local } // Gemma 4 checkpoints may omit v_proj on some full-attention layers.
                else
                    return err,
                else => return err,
            };
        };
        errdefer freeTensorWithCleanup(cb, k, raw_overrides.cleanup);
        errdefer if (!v_omitted_local) freeTensorWithCleanup(cb, v_local, raw_overrides.cleanup);
        if (comptime @import("build_options").enable_cuda) {
            if (trace_sink == null and !shares_kv and !v_omitted_local and q_projection_dim == q_dim * 2 and
                !config.layerUsesSlidingAttention(layer))
            {
                if (try tryLightOnAttentionInputs(cb, allocator, config, q_projected, k, total, num_heads, num_kv_heads, head_dim, layer, decode_context)) |prepared| {
                    freeTensorWithCleanup(cb, k, raw_overrides.cleanup);
                    break :blk .{ .q = prepared.query, .k = prepared.key, .q_gate = prepared.gate, .v = v_local, .prepared_rope = true, .gate_sigmoid = true };
                }
            }
        }
        const q, const q_gate: ?CT = if (q_projection_dim == q_dim) transfer_q: {
            q_projected_owned = false;
            break :transfer_q .{ q_projected, null };
        } else split_q: {
            if (cb.decoderWorkspace()) |workspace| {
                if (config.hasQwen35VisionArchitectureContract()) {
                    if (try workspace.splitQueryGate(cb, q_projected, total, num_heads, head_dim)) |assigned|
                        break :split_q .{ assigned[0], assigned[1] };
                }
            }
            const split = try cb.splitPerHeadGate(q_projected, total, num_heads, head_dim);
            break :split_q .{ split.query, split.gate };
        };
        break :blk .{ .q = q, .q_gate = q_gate, .k = k, .v_omitted = v_omitted_local, .v = v_local };
    };
    if (raw_overrides.encoder_lora) |lora| {
        errdefer {
            cb.free(projected.q);
            if (projected.q_gate) |gate| cb.free(gate);
            cb.free(projected.k);
            if (!projected.v_omitted) cb.free(projected.v);
        }
        // Adapters act on raw dense Qwen3 projections only: no fused, gated,
        // shared or pre-roped route may silently skip them.
        if (config.family != .qwen3 or shares_kv or fused_qkv_override_active or fused_qkv_linear_slot_active or split_qkv_override_active or
            projected.prepared_rope or projected.q_gate != null or projected.v_omitted) return error.UnsupportedEncoderLora;
        projected.q = try lora.adapt(cb, layer, .q, normed, projected.q, total, hidden_size, q_dim);
        projected.v = try lora.adapt(cb, layer, .v, normed, projected.v, total, hidden_size, kv_dim);
    }
    const Q = projected.q;
    const K = projected.k;
    const V = projected.v;
    const q_gate = projected.q_gate;
    const v_omitted = projected.v_omitted;
    defer freeTensorWithCleanup(cb, Q, raw_overrides.cleanup);
    defer if (q_gate) |gate| freeTensorWithCleanup(cb, gate, raw_overrides.cleanup);
    defer freeTensorWithCleanup(cb, K, raw_overrides.cleanup);

    const paged_heads: ?CT = if (comptime build_options.enable_metal) fused: {
        if ((total != 896 and total != 166) or trace_sink != null or cb.kind() != .metal or
            batch != 1 or shares_kv or q_gate != null or !gemma4_runtime.isQualifiedA4bArchitecture(config) or
            config.global_head_dim == 0 or config.position_encoding != .rope or config.rope_layout == .consecutive_pairs) break :fused null;
        errdefer if (!v_omitted) freeTensorWithCleanup(cb, V, raw_overrides.cleanup);
        const dc = decode_context orelse break :fused null;
        if (dc.selection_query_capture != null or dc.forward_kv_reuse != null or dc.kv_batch != null or
            (layer + 1 == config.num_hidden_layers and (dc.discard_a4b_prefill_tail or dc.packed_terminal_rows != null))) break :fused null;
        const metal = @import("../ops/metal/families/gemma4.zig");
        if (!metal.prefillSplitHeadsAvailable(cb) or debugTensorStatsEnabled() or debugLastRowEnabled() or shouldDumpGatedLayer(layer) or
            getenvBool("ANTFLY_METAL_DISABLE_PAGED_SLOT_ATTENTION") or getenvBool("ANTFLY_METAL_DISABLE_RUNTIME_ATTENTION_F32") or
            getenvBool("ANTFLY_METAL_DISABLE_ACTIVE_PAGED_SLOT_ATTENTION_DEFERRED") or @import("../util/resident_experts.zig").scheduleOff("head_norm_rope_fusion")) break :fused null;
        var weights: [2]CT = undefined;
        var count: usize = 0;
        defer for (weights[0..count]) |weight| cb.free(weight);
        for ([_][]const u8{ "q", "k" }, 0..) |proj, i| {
            const name = try std.fmt.bufPrint(&name_buf, "model.layers.{d}.self_attn.{s}_norm.weight", .{ layer, proj });
            const base = getModelWeight(cb, config, name) catch |err| switch (err) {
                error.MissingWeight, error.WeightNotFound => break :fused null,
                else => return err,
            };
            errdefer cb.free(base);
            weights[i] = try adjustDecoderNormWeight(cb, allocator, config, base, head_dim, if (i == 0) .query else .key);
            if (weights[i] != base) cb.free(base);
            count += 1;
        }
        var attention = attentionContext(seq_len, dc);
        attention.layer_index = kv_layer_index;
        setLayerAttentionWindow(&attention, config, layer, dc);
        if (disableSlidingAttentionDebug()) attention.sliding_window = 0;
        break :fused try metal.trySplitHeadPrefillAttention(cb, Q, K, V, weights[0], weights[1], attention, num_heads, num_kv_heads, head_dim, config.layerRopeActiveDim(layer), config.layerRopeEffectiveTheta(layer), config.rope_freq_scale, config.norm_eps);
    } else null;
    defer if (paged_heads) |out| freeTensorWithCleanup(cb, out, raw_overrides.cleanup);

    // Gemma 4: apply bare RMS normalization to V (no weight, matching HF v_norm with_scale=False).
    // Use all-ones weight since bare RMS norm is rmsNorm(x, ones, dim, eps).
    // One token's Q and K head norms + RoPE and V's bare norm, as one entry
    // where the backend has it (Metal's fused head kernel in a plan frame).
    var fused_qkv_q: ?CT = null;
    var fused_qkv_k: ?CT = null;
    const V_normed = blk: {
        if (paged_heads != null or config.global_head_dim == 0 or shares_kv) break :blk V;
        defer if (!v_omitted) freeTensorWithCleanup(cb, V, raw_overrides.cleanup);
        const v_dim: usize = head_dim;
        if (!v_omitted and total == 1 and batch == 1 and trace_sink == null and cb.vtable.rmsNormQkvHeadsRope != null and
            config.family == .gemma and config.position_encoding == .rope and config.rope_layout != .consecutive_pairs and
            !(decode_context != null and decode_context.?.plain_kv_batch != null) and !projected.prepared_rope)
        qkv: {
            const q_name = std.fmt.bufPrint(&name_buf, "model.layers.{d}.self_attn.q_norm.weight", .{layer}) catch return error.NameTooLong;
            const q_base = getModelWeight(cb, config, q_name) catch |err| switch (err) {
                error.MissingWeight, error.WeightNotFound => break :qkv,
                else => return err,
            };
            defer cb.free(q_base);
            const q_w = try adjustDecoderNormWeight(cb, allocator, config, q_base, head_dim, .query);
            defer if (q_w != q_base) cb.free(q_w);
            const k_name = std.fmt.bufPrint(&name_buf, "model.layers.{d}.self_attn.k_norm.weight", .{layer}) catch return error.NameTooLong;
            const k_base = getModelWeight(cb, config, k_name) catch |err| switch (err) {
                error.MissingWeight, error.WeightNotFound => break :qkv,
                else => return err,
            };
            defer cb.free(k_base);
            const k_w = try adjustDecoderNormWeight(cb, allocator, config, k_base, head_dim, .key);
            defer if (k_w != k_base) cb.free(k_w);
            const fused = (try cb.rmsNormQkvHeadsRope(&.{
                .q = Q,
                .k = K,
                .v = V,
                .q_weight = q_w,
                .k_weight = k_w,
                .heads = num_heads,
                .kv_heads = num_kv_heads,
                .head_dim = head_dim,
                .rope_dim = config.layerRopeActiveDim(layer),
                .eps = config.norm_eps,
                .theta = config.layerRopeEffectiveTheta(layer),
                .freq_scale = config.rope_freq_scale,
                .position_offset = positionOffset(seq_len, total, decode_context),
                .q_scale = if (config.global_head_dim != 0) @sqrt(@as(f32, @floatFromInt(head_dim))) else 1.0,
            })) orelse break :qkv;
            fused_qkv_q = fused.first;
            fused_qkv_k = fused.second;
            break :blk fused.third;
        }
        if (try cb.reshape2d(V, total * num_kv_heads, v_dim)) |reshaped| {
            defer freeTensorWithCleanup(cb, reshaped, raw_overrides.cleanup);
            if (try cb.rmsNormBare(reshaped, v_dim, config.norm_eps)) |normed_flat| {
                defer freeTensorWithCleanup(cb, normed_flat, raw_overrides.cleanup);
                const result = try reshape2dOwnedWithCleanup(cb, allocator, normed_flat, total, kv_dim, decode_context, raw_overrides.cleanup);
                break :blk result;
            }
        }
        // Create ones weight for bare RMS norm.
        const ones = try allocator.alloc(f32, v_dim);
        defer allocator.free(ones);
        @memset(ones, 1.0);
        const ones_shape = [_]i32{@intCast(v_dim)};
        const ones_ct = try cb.fromFloat32Shape(ones, &ones_shape);
        defer freeTensorWithCleanup(cb, ones_ct, raw_overrides.cleanup);

        if (try cb.reshape2d(V, total * num_kv_heads, v_dim)) |reshaped| {
            // GPU path: reshape so last dim matches weight, then rmsNorm on GPU.
            defer freeTensorWithCleanup(cb, reshaped, raw_overrides.cleanup);
            const normed_flat = try cb.rmsNorm(reshaped, ones_ct, v_dim, config.norm_eps);
            defer freeTensorWithCleanup(cb, normed_flat, raw_overrides.cleanup);
            const result = try reshape2dOwnedWithCleanup(cb, allocator, normed_flat, total, kv_dim, decode_context, raw_overrides.cleanup);
            break :blk result;
        }
        // CPU fallback (native — rmsNorm handles chunked dim natively).
        const result = try cb.rmsNorm(V, ones_ct, v_dim, config.norm_eps);
        break :blk result;
    };
    defer if (V_normed != K) freeTensorWithCleanup(cb, V_normed, raw_overrides.cleanup);

    try maybeDebugLayerTensorLastRow(cb, allocator, layer, "q", Q, num_heads * head_dim);
    try maybeDebugLayerTensorLastRow(cb, allocator, layer, "k", K, num_kv_heads * head_dim);
    try maybeDebugLayerTensorLastRow(cb, allocator, layer, "v", V_normed, num_kv_heads * head_dim);
    try maybeDebugLayerTensor(cb, allocator, layer, "q", Q);
    try maybeDebugLayerTensor(cb, allocator, layer, "k", K);
    try maybeDebugLayerTensor(cb, allocator, layer, "v", V_normed);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "q_raw", layer, Q, num_heads * head_dim);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "k_raw", layer, K, num_kv_heads * head_dim);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "v_norm", layer, V_normed, num_kv_heads * head_dim);

    var qk_already_roped = paged_heads != null or projected.prepared_rope or fused_qkv_q != null;
    var fused_q_rope: ?CT = fused_qkv_q;
    var fused_k_rope: ?CT = fused_qkv_k;
    // A layer that reads its keys from a donor layer (Gemma 4's shared-KV
    // layers, and an assistant's layers reading the target's) normalizes,
    // rotates and scales only its queries, in the fused kernel. Without it
    // each layer normalizes and rotates its queries and a zero key apart and
    // scales the queries in a call of its own. Planned steps only
    // (`plain_kv`), which read the donor rows and take no keys.
    const fuse_queries_only = shares_kv and
        decode_context != null and decode_context.?.plain_kv != null;
    // A row-batched plain-KV step (a speculative verify, even of one row)
    // rotates each row at its own position (`plainKvBatchAttention`); the
    // fused norm and RoPE take one offset from the decode context.
    const row_batched = decode_context != null and decode_context.?.plain_kv_batch != null;
    if (fused_qkv_q == null and paged_heads == null and !row_batched and (!shares_kv or fuse_queries_only) and config.family == .gemma and config.position_encoding == .rope and batch == 1) fused_blk: {
        const rope_dim = config.layerRopeActiveDim(layer);
        const rope_theta = config.layerRopeEffectiveTheta(layer);
        const offset = positionOffset(seq_len, total, decode_context);
        const consecutive_pairs = config.rope_layout == .consecutive_pairs;
        const q_scale = if (config.global_head_dim != 0) @sqrt(@as(f32, @floatFromInt(head_dim))) else 1.0;
        fused_q_rope = try maybeApplyQKHeadNormRope(cb, allocator, config, Q, total, num_heads * head_dim, layer, "q", head_dim, rope_dim, rope_theta, config.rope_freq_scale, offset, total, consecutive_pairs, q_scale, &name_buf);
        if (fused_q_rope == null) break :fused_blk;
        if (fuse_queries_only) {
            qk_already_roped = true;
            break :fused_blk;
        }
        fused_k_rope = try maybeApplyQKHeadNormRope(cb, allocator, config, K, total, num_kv_heads * head_dim, layer, "k", head_dim, rope_dim, rope_theta, config.rope_freq_scale, offset, total, consecutive_pairs, 1.0, &name_buf);
        if (fused_k_rope == null) {
            if (fused_q_rope) |tensor| freeTensorWithCleanup(cb, tensor, raw_overrides.cleanup);
            fused_q_rope = null;
            break :fused_blk;
        }
        qk_already_roped = true;
    }

    const Q_attn = if (paged_heads != null or projected.prepared_rope)
        Q
    else if (fused_q_rope) |roped_q|
        roped_q
    else if (try maybeApplyQKHeadNormWithCleanup(cb, allocator, config, Q, total, num_heads * head_dim, layer, "q", head_dim, &name_buf, decode_context, raw_overrides.cleanup)) |normed_q|
        normed_q
    else
        Q;
    defer if (Q_attn != Q) freeTensorWithCleanup(cb, Q_attn, raw_overrides.cleanup);

    // Shared KV layers skip K head norm (K is read from the donor layer's cache).
    const K_attn = if (paged_heads != null or projected.prepared_rope)
        K
    else if (fused_k_rope) |roped_k|
        roped_k
    else if (!shares_kv)
        if (try maybeApplyQKHeadNormWithCleanup(cb, allocator, config, K, total, num_kv_heads * head_dim, layer, "k", head_dim, &name_buf, decode_context, raw_overrides.cleanup)) |normed_k|
            normed_k
        else
            K
    else
        K;
    defer if (K_attn != K) freeTensorWithCleanup(cb, K_attn, raw_overrides.cleanup);

    // Gemma 4 attention scale correction: HF Gemma4 uses scaling=1.0 (no 1/sqrt(head_dim)),
    // but the backend always computes attention as QK^T / sqrt(head_dim).
    // Pre-scale Q by sqrt(head_dim) to cancel the backend's division.
    const Q_for_attn = blk: {
        if (!shouldScaleGemma4QBeforeAttention(config, qk_already_roped)) break :blk Q_attn;
        const scale = @sqrt(@as(f32, @floatFromInt(head_dim)));
        if (try cb.multiplyScalar(Q_attn, scale)) |scaled| break :blk scaled;
        if (cb.vtable.reshape2d != null) {
            // GPU path: scalar broadcast multiply avoids GPU→CPU sync.
            const scale_shape = [_]i32{1};
            const scale_ct = try cb.fromFloat32Shape(&[_]f32{scale}, &scale_shape);
            defer freeTensorWithCleanup(cb, scale_ct, raw_overrides.cleanup);
            break :blk try cb.multiply(Q_attn, scale_ct);
        }
        // CPU fallback (native — no GPU sync penalty).
        const q_data = try cb.toFloat32(Q_attn, allocator);
        defer allocator.free(q_data);
        for (q_data) |*v| v.* *= scale;
        const shape = [_]i32{ @intCast(total), @intCast(@as(usize, num_heads) * head_dim) };
        break :blk try cb.fromFloat32Shape(q_data, &shape);
    };
    defer if (Q_for_attn != Q_attn) freeTensorWithCleanup(cb, Q_for_attn, raw_overrides.cleanup);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "q", Q_for_attn, num_heads * head_dim);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "k", K_attn, num_kv_heads * head_dim);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "v", V_normed, num_kv_heads * head_dim);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "q_attn", layer, Q_for_attn, num_heads * head_dim);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "k_attn", layer, K_attn, num_kv_heads * head_dim);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "v_attn", layer, V_normed, num_kv_heads * head_dim);
    if (qk_already_roped and !config.layerUsesSlidingAttention(layer))
        try captureSelectionQueries(cb, decode_context, Q_for_attn, kv_layer_index, layer, num_heads, head_dim);
    debug_timing_stats.attention_qkv_nanos += @intCast(monotonicNowNs() - attn_qkv_started_at);

    if ((decode_context == null or decode_context.?.forward_kv_reuse == null) and !disableDecoderRuntimeActivationDebug() and attn_out_proj_linear_slot != null and ffn_norm_slot != null) {
        switch (config.family) {
            .gpt2 => {
                if (allowDenseBlockFastPath(decode_context) and mlp_fc1_slot != null and mlp_fc2_slot != null) {
                    const block_started_at = monotonicNowNs();
                    debug_timing_stats.dense_block_attempts += 1;
                    if (try cb.runDenseDecoderBlock(&.{
                        .q = Q_for_attn,
                        .k = K_attn,
                        .v = V_normed,
                        .residual = hidden,
                        .attention = blk: {
                            var attention = attentionContext(seq_len, decode_context);
                            attention.layer_index = kv_layer_index;
                            attention.skip_kv_write = shares_kv;
                            setLayerAttentionWindow(&attention, config, layer, decode_context);
                            if (disableSlidingAttentionDebug()) attention.sliding_window = 0;
                            break :blk attention;
                        },
                        .num_heads = num_heads,
                        .num_kv_heads = num_kv_heads,
                        .head_dim = head_dim,
                        .attention_linear_slot = attn_out_proj_linear_slot.?,
                        .hidden_size = hidden_size,
                        .eps = config.norm_eps,
                        .ffn_layer_norm_slot = if (config.norm_type == .layer_norm) ffn_norm_slot.? else null,
                        .ffn_rms_norm_slot = if (config.norm_type == .rms_norm) ffn_norm_slot.? else null,
                        .first_ffn_linear_slot = mlp_fc1_slot.?,
                        .second_ffn_linear_slot = mlp_fc2_slot.?,
                        .intermediate_size = config.intermediateSize(layer),
                        .activation = decoderRuntimeActivationKind(config.activation),
                    })) |block_out| {
                        debug_timing_stats.dense_block_successes += 1;
                        const block_elapsed = monotonicNowNs() - block_started_at;
                        debug_timing_stats.attention_nanos += @intCast(block_elapsed);
                        debug_timing_stats.ffn_nanos += @intCast(block_elapsed);
                        return block_out;
                    }
                }
            },
            .llama, .mistral, .qwen2, .qwen3, .qwen3_vl, .bitnet => {
                if (mlp_gate_slot != null and mlp_up_slot != null and mlp_down_slot != null) {
                    const block_started_at = monotonicNowNs();
                    debug_timing_stats.gated_block_attempts += 1;
                    debug_timing_stats.gated_block_qkv_attempts += 1;
                    if (try cb.runGatedDecoderBlock(&.{
                        .q = Q_for_attn,
                        .k = K_attn,
                        .v = V_normed,
                        .residual = hidden,
                        .attention = blk: {
                            var attention = attentionContext(seq_len, decode_context);
                            attention.layer_index = kv_layer_index;
                            attention.skip_kv_write = shares_kv;
                            setLayerAttentionWindow(&attention, config, layer, decode_context);
                            if (disableSlidingAttentionDebug()) attention.sliding_window = 0;
                            break :blk attention;
                        },
                        .num_heads = num_heads,
                        .num_kv_heads = num_kv_heads,
                        .head_dim = head_dim,
                        .attention_linear_slot = attn_out_proj_linear_slot.?,
                        .hidden_size = hidden_size,
                        .eps = config.norm_eps,
                        .ffn_layer_norm_slot = if (config.norm_type == .layer_norm) ffn_norm_slot.? else null,
                        .ffn_rms_norm_slot = if (config.norm_type == .rms_norm) ffn_norm_slot.? else null,
                        .ffn_post_gate_rms_norm_slot = if (config.family == .bitnet) mlp_sub_norm_slot else null,
                        .ffn_post_down_rms_norm_slot = if (config.family == .gemma) mlp_sub_norm_slot else null,
                        .gate_ffn_linear_slot = mlp_gate_slot.?,
                        .up_ffn_linear_slot = mlp_up_slot.?,
                        .down_ffn_linear_slot = mlp_down_slot.?,
                        .intermediate_size = config.intermediateSize(layer),
                        .activation = decoderRuntimeActivationKind(config.activation),
                        .graph_plan_tail_vocab_size = config.vocab_size,
                    })) |block_out| {
                        debug_timing_stats.gated_block_successes += 1;
                        debug_timing_stats.gated_block_qkv_successes += 1;
                        const block_elapsed = monotonicNowNs() - block_started_at;
                        debug_timing_stats.attention_nanos += @intCast(block_elapsed);
                        debug_timing_stats.ffn_nanos += @intCast(block_elapsed);
                        return block_out;
                    }
                }
            },
            else => {},
        }
    }

    var attn_res = blk: {
        if (attn_out_proj_linear_slot != null and config.family == .gemma and
            attn_sub_norm_slot != null and !config.usesMoe() and
            (!config.hasPle() or ple_vectors != null) and allowGemmaRmsNormAddResidualFusion(trace_sink))
        {
            const fused_attn_started_at = monotonicNowNs();
            const fused_sa_out = if (qk_already_roped)
                try applyPreparedAttentionResidual(
                    cb,
                    config,
                    Q_for_attn,
                    K_attn,
                    V_normed,
                    hidden,
                    batch,
                    seq_len,
                    num_heads,
                    num_kv_heads,
                    head_dim,
                    hidden_size,
                    layer,
                    kv_layer_index,
                    shares_kv,
                    attn_out_proj_linear_slot.?,
                    null,
                    attn_sub_norm_slot,
                    decode_context,
                )
            else
                try applyAttentionResidualWithCleanup(cb, config, Q_for_attn, K_attn, V_normed, hidden, batch, seq_len, num_heads, num_kv_heads, head_dim, hidden_size, layer, kv_layer_index, shares_kv, attn_out_proj_linear_slot.?, null, attn_sub_norm_slot, decode_context, raw_overrides.cleanup);
            if (fused_sa_out) |sa_out| {
                const fused_attn_elapsed = monotonicNowNs() - fused_attn_started_at;
                debug_timing_stats.attention_nanos += @intCast(monotonicNowNs() - attn_started_at);
                debug_timing_stats.attention_core_nanos += @intCast(fused_attn_elapsed);
                if (try finishGemmaDenseNoPleFfnTail(
                    cb,
                    allocator,
                    config,
                    sa_out,
                    total,
                    hidden_size,
                    layer,
                    ffn_norm_slot,
                    mlp_gate_slot,
                    mlp_up_slot,
                    mlp_down_slot,
                    mlp_sub_norm_slot,
                    ple_vectors,
                    decode_context,
                    trace_sink,
                )) |layer_out| {
                    return layer_out;
                }
                freeTensorWithCleanup(cb, sa_out, raw_overrides.cleanup);
            }
        }

        if (!qk_already_roped and attn_out_proj_linear_slot != null and config.family != .qwen3_vl and config.family != .qwen3_5 and config.family != .gemma) {
            const fused_attn_started_at = monotonicNowNs();
            if (try applyAttentionResidualWithCleanup(cb, config, Q_for_attn, K_attn, V_normed, hidden, batch, seq_len, num_heads, num_kv_heads, head_dim, hidden_size, layer, kv_layer_index, shares_kv, attn_out_proj_linear_slot.?, if (config.family == .bitnet) attn_sub_norm_slot else null, if (config.family == .gemma) ffn_norm_slot else null, decode_context, raw_overrides.cleanup)) |fused_attn_res| {
                debug_timing_stats.attention_nanos += @intCast(monotonicNowNs() - attn_started_at);
                debug_timing_stats.attention_core_nanos += @intCast(monotonicNowNs() - fused_attn_started_at);
                break :blk fused_attn_res;
            }
        }

        if (decode_context) |dc| {
            if (dc.discard_a4b_prefill_tail and layer + 1 == config.num_hidden_layers and
                trace_sink == null and dc.selection_query_capture == null and !shares_kv and
                dc.kv_batch == null and getenvBool("ANTFLY_METAL_A4B_SEED_FINAL_PREFILL_KV"))
            {
                var attention = attentionContext(seq_len, dc);
                attention.layer_index = kv_layer_index;
                attention.sliding_window = if (!disableSlidingAttentionDebug() and config.layerUsesSlidingAttention(layer)) config.sliding_window else 0;
                const key = if (qk_already_roped) K_attn else try applyUniformBatchRope(cb, K_attn, batch, dc.query_sequence_len, head_dim, config.layerRopeActiveDim(layer), config.layerRopeEffectiveTheta(layer), config.rope_freq_scale, positionOffset(seq_len, dc.query_sequence_len, dc), config.rope_layout == .consecutive_pairs);
                defer if (key != K_attn) freeTensorWithCleanup(cb, key, raw_overrides.cleanup);
                // Seed the same rotated key and normalized value used by attention.
                // A backend that declines continues through ordinary attention.
                if (try cb.seedPagedAttentionSpan(&.{ .k = key, .v = V_normed, .attention = attention, .num_kv_heads = num_kv_heads, .head_dim = head_dim }))
                    return cb.sliceRows2D(allocator, hidden, 0, total, hidden_size);
            }
        }

        // A planned chunk's last donor layer whose rows no later layer reads
        // (a chunk whose output is the KV) only writes its keys and values.
        const plain_output_rows: ?usize = if (decode_context) |dc| if (dc.plain_kv != null and !shares_kv and batch == 1 and config.family == .gemma) dc.plain_kv_output_rows else null else null;
        if (plain_output_rows) |rows| if (rows == 0 and qk_already_roped) {
            try decode_context.?.plain_kv.?.write(cb, kv_layer_index, K_attn, V_normed, total, @as(usize, num_kv_heads) * head_dim);
            return cb.sliceRows2D(allocator, hidden, total - 1, 1, hidden_size);
        };

        // Attention (with optional RoPE)
        const attn_core_started_at = monotonicNowNs();
        const attn_out = paged_heads orelse if (qk_already_roped)
            try applyPreparedAttention(cb, config, Q_for_attn, K_attn, V_normed, batch, seq_len, num_heads, num_kv_heads, head_dim, layer, kv_layer_index, shares_kv, decode_context)
        else
            try applyAttentionWithCleanup(cb, config, Q_for_attn, K_attn, V_normed, batch, seq_len, num_heads, num_kv_heads, head_dim, layer, kv_layer_index, shares_kv, decode_context, raw_overrides.cleanup);
        defer if (paged_heads == null) freeTensorWithCleanup(cb, attn_out, raw_overrides.cleanup);
        debug_timing_stats.attention_core_nanos += @intCast(monotonicNowNs() - attn_core_started_at);
        if (decode_context) |dc| {
            if (dc.discard_a4b_prefill_tail and layer + 1 == config.num_hidden_layers and trace_sink == null) {
                // The caller discards the hidden tensor. Return an owned view so
                // frame completion and tensor retirement follow the ordinary path.
                return cb.sliceRows2D(allocator, hidden, 0, total, hidden_size);
            }
        }
        // This consumer has no output rows, but the ordinary attention call
        // above must finish publishing every page's K/V before dropping the
        // pointwise tail. Metal keeps the command frame's normal completion.
        if (layer + 1 == config.num_hidden_layers) if (decode_context) |dc| if (dc.packed_terminal_rows) |demand| {
            if (demand.discard_output) {
                demand.applied = true;
                return cb.sliceRows2D(allocator, hidden, 0, 0, hidden_size);
            }
        };
        try maybeDumpGatedLayerStageStats(cb, allocator, layer, "attn-raw", attn_out, num_heads * head_dim);
        const terminal: ?*PackedTerminalRows = if (decode_context) |dc|
            if (dc.packed_terminal_rows) |demand| if (demand.attention_applied) demand else null else null
        else
            null;
        const Selected = @import("../execution/decoder_forward.zig").SelectedHeadInput;
        if (terminal) |demand| {
            total = demand.indices.len;
            demand.applied = true;
        }
        const residual: Selected = if (terminal) |demand|
            try Selected.select(cb, allocator, hidden, input_rows, hidden_size, demand.indices)
        else
            .{ .tensor = hidden, .owned = false };
        defer if (residual.owned) freeTensorWithCleanup(cb, residual.tensor, raw_overrides.cleanup);
        // The last donor layer's attention gave its last rows only; the
        // block's residual and per-layer inputs follow them.
        const output_rows: ?usize = if (plain_output_rows) |rows| if (@max(rows, 1) < total) @max(rows, 1) else null else null;
        const block_hidden = if (output_rows) |rows| try cb.sliceRows2D(allocator, hidden, total - rows, rows, hidden_size) else hidden;
        defer if (block_hidden != hidden) freeTensorWithCleanup(cb, block_hidden, raw_overrides.cleanup);
        const block_ple = if (output_rows) |rows| if (ple_vectors) |ple| try cb.sliceRows2D(allocator, ple, total - rows, rows, try std.math.mul(usize, config.ple_hidden_size, config.num_hidden_layers)) else null else ple_vectors;
        defer if (block_ple != ple_vectors) if (block_ple) |tensor| freeTensorWithCleanup(cb, tensor, raw_overrides.cleanup);
        if (output_rows) |rows| total = rows;
        const gated_attn_out = if (q_gate) |full_gate| blk_gate: {
            const selected_gate: Selected = if (terminal) |demand|
                try Selected.select(cb, allocator, full_gate, input_rows, num_heads * head_dim, demand.indices)
            else
                .{ .tensor = full_gate, .owned = false };
            defer if (selected_gate.owned) freeTensorWithCleanup(cb, selected_gate.tensor, raw_overrides.cleanup);
            const gate = selected_gate.tensor;
            try maybeDumpGatedLayerStageStats(cb, allocator, layer, "gate", gate, num_heads * head_dim);
            if (cb.decoderWorkspace()) |workspace| {
                if (try workspace.applyAttentionGate(cb, attn_out, gate, projected.gate_sigmoid)) break :blk_gate attn_out;
            }
            const sigmoid_gate = if (projected.gate_sigmoid) gate else try cb.sigmoid(gate);
            defer if (sigmoid_gate != gate) freeTensorWithCleanup(cb, sigmoid_gate, raw_overrides.cleanup);
            break :blk_gate try cb.multiply(attn_out, sigmoid_gate);
        } else attn_out;
        defer if (gated_attn_out != attn_out) freeTensorWithCleanup(cb, gated_attn_out, raw_overrides.cleanup);
        try maybeDebugLayerTensorLastRow(cb, allocator, layer, "attn_out", gated_attn_out, num_heads * head_dim);
        try maybeDebugLayerTensor(cb, allocator, layer, "attn_out", gated_attn_out);
        try maybeDumpGatedLayerStageStats(cb, allocator, layer, "attn-out", gated_attn_out, num_heads * head_dim);
        try maybeCaptureActivationTrace(trace_sink, cb, allocator, "attn_out", layer, gated_attn_out, num_heads * head_dim);

        const attn_proj_input = if (config.family == .bitnet)
            if (attn_sub_norm_slot != null)
                (try cb.decoderRuntimeApplyRmsNorm(&.{
                    .slot = attn_sub_norm_slot.?,
                    .input = gated_attn_out,
                    .hidden_size = hidden_size,
                    .eps = config.norm_eps,
                })) orelse try applyBitNetAttentionSubNorm(cb, allocator, config, gated_attn_out, layer, &name_buf)
            else
                try applyBitNetAttentionSubNorm(cb, allocator, config, gated_attn_out, layer, &name_buf)
        else
            gated_attn_out;
        defer if (attn_proj_input != gated_attn_out) freeTensorWithCleanup(cb, attn_proj_input, raw_overrides.cleanup);

        // Output projection
        const attn_out_proj_started_at = monotonicNowNs();
        if (comptime build_options.enable_cuda) {
            if (trace_sink == null and config.hasQwen35VisionArchitectureContract() and @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnProjectionResidualEnabled(cb)) {
                const output_name = try std.fmt.bufPrint(&name_buf, "model.layers.{d}.self_attn.o_proj.weight", .{layer});
                const output_weight = try getModelWeight(cb, config, output_name);
                defer freeTensorWithCleanup(cb, output_weight, raw_overrides.cleanup);
                if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnProjectionResidual(cb, attn_proj_input, output_weight, residual.tensor, total, num_heads * head_dim, hidden_size)) |fused| {
                    debug_timing_stats.attention_out_proj_nanos += @intCast(monotonicNowNs() - attn_out_proj_started_at);
                    debug_timing_stats.attention_nanos += @intCast(monotonicNowNs() - attn_started_at);
                    break :blk fused;
                }
            }
        }
        const proj = if (attn_out_proj_linear_slot != null)
            (try cb.decoderRuntimeApplyLinear(&.{
                .slot = attn_out_proj_linear_slot.?,
                .input = attn_proj_input,
                .in_dim = @as(usize, num_heads) * head_dim,
                .out_dim = hidden_size,
            })) orelse try attnOutputProject(cb, allocator, config, attn_proj_input, total, num_heads * head_dim, hidden_size, layer, &name_buf)
        else
            try attnOutputProject(cb, allocator, config, attn_proj_input, total, num_heads * head_dim, hidden_size, layer, &name_buf);
        defer freeTensorWithCleanup(cb, proj, raw_overrides.cleanup);
        debug_timing_stats.attention_out_proj_nanos += @intCast(monotonicNowNs() - attn_out_proj_started_at);
        try maybeDebugLayerTensorLastRow(cb, allocator, layer, "attn_proj", proj, hidden_size);
        try maybeDebugLayerTensor(cb, allocator, layer, "attn_proj", proj);
        try maybeDumpGatedLayerStageStats(cb, allocator, layer, "attn-proj", proj, hidden_size);
        try maybeCaptureActivationTrace(trace_sink, cb, allocator, "attn_proj", layer, proj, hidden_size);
        debug_timing_stats.attention_nanos += @intCast(monotonicNowNs() - attn_started_at);

        if (config.family == .gemma) {
            const sa_out = blk_sa_out: {
                if (allowGemmaRmsNormAddResidualFusion(trace_sink)) {
                    if (try applyGemmaPostAttentionNormResidual(cb, allocator, config, proj, block_hidden, layer, &name_buf)) |fused| {
                        break :blk_sa_out fused;
                    }
                }

                const attn_post = try applyGemmaPostAttentionNorm(cb, allocator, config, proj, layer, &name_buf);
                defer if (attn_post != proj) freeTensorWithCleanup(cb, attn_post, raw_overrides.cleanup);
                try maybeDumpGatedLayerStageStats(cb, allocator, layer, "attn-post", attn_post, hidden_size);
                try maybeCaptureActivationTrace(trace_sink, cb, allocator, "attn_post", layer, attn_post, hidden_size);
                break :blk_sa_out try cb.residualAdd(attn_post, block_hidden);
            };
            try maybeDumpGatedLayerStageStats(cb, allocator, layer, "attn-residual", sa_out, hidden_size);
            try maybeCaptureActivationTrace(trace_sink, cb, allocator, "attn_residual", layer, sa_out, hidden_size);

            if (config.usesMoe() and config.hasSharedExpert()) {
                // Gemma 4 three-sublayer block: attention → shared expert FFN → MoE routed experts.
                // Each sublayer has its own pre/post norms and residual connection.

                compute_region_scope.deinit();
                compute_region_scope = try cb.decoderRuntimePushComputeRegion(.ffn);

                // Gemma 4 parallel FFN: shared expert and MoE both branch from attn_out,
                // their outputs are summed, then an overall post-norm + residual is applied.
                //
                // Shared expert path: RMSNorm → dense FFN → RMSNorm
                var norm_started_at = monotonicNowNs();
                const parallel_ffn_norms = try applyGemmaParallelFfnPreNorms(cb, allocator, config, sa_out, layer, total);
                defer if (parallel_ffn_norms) |norms| {
                    freeTensorWithCleanup(cb, norms.first, raw_overrides.cleanup);
                    freeTensorWithCleanup(cb, norms.second, raw_overrides.cleanup);
                    freeTensorWithCleanup(cb, norms.third, raw_overrides.cleanup);
                };
                const shared_normed = if (parallel_ffn_norms) |norms|
                    norms.first
                else
                    try applyGemmaFfnPreNorm(cb, allocator, config, sa_out, layer, &name_buf);
                defer if (parallel_ffn_norms == null) freeTensorWithCleanup(cb, shared_normed, raw_overrides.cleanup);
                try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-shared-pre", shared_normed, hidden_size);
                debug_timing_stats.norm_nanos += @intCast(monotonicNowNs() - norm_started_at);
                const shared_ffn_started_at = monotonicNowNs();
                const shared_out = try denseFeedForward(cb, allocator, config, shared_normed, total, layer, &name_buf);
                defer freeTensorWithCleanup(cb, shared_out, raw_overrides.cleanup);
                try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-shared", shared_out, hidden_size);
                const shared_ffn_elapsed = monotonicNowNs() - shared_ffn_started_at;
                debug_timing_stats.ffn_nanos += @intCast(shared_ffn_elapsed);
                debug_timing_stats.shared_expert_ffn_nanos += @intCast(shared_ffn_elapsed);

                // MoE routed expert path: RMSNorm → MoE → RMSNorm (branches from sa_out too)
                const moe_normed = if (parallel_ffn_norms) |norms|
                    norms.second
                else
                    try applyGemmaMoeFfnPreNorm(cb, allocator, config, sa_out, layer, &name_buf);
                defer if (parallel_ffn_norms == null) freeTensorWithCleanup(cb, moe_normed, raw_overrides.cleanup);
                try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-routed-pre", moe_normed, hidden_size);
                if (parallel_ffn_norms) |norms| {
                    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-router-pre", norms.third, hidden_size);
                }
                debug_timing_stats.norm_nanos += @intCast(monotonicNowNs() - norm_started_at);
                const moe_started_at = monotonicNowNs();
                const precomputed_router_input: ?CT = if (parallel_ffn_norms) |norms| norms.third else null;
                const moe_out = try moeFeedForwardRoutedOnly(cb, allocator, config, moe_normed, sa_out, precomputed_router_input, total, layer, &name_buf, decode_context);
                defer freeTensorWithCleanup(cb, moe_out, raw_overrides.cleanup);
                try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-routed", moe_out, hidden_size);
                debug_timing_stats.ffn_nanos += @intCast(monotonicNowNs() - moe_started_at);

                if (layer == 0 and cb.kind() == .metal and decode_context != null and
                    decode_context.?.attention_mode == .paged_prefill and prefillTraceEnabled())
                {
                    debugPrint("prefill-trace: gpt layer0 host_us attention_to_ffn={d} shared_ffn={d} routed_ffn={d} rows={d}\n", .{
                        (shared_ffn_started_at - attn_norm_started_at) / std.time.ns_per_us,
                        shared_ffn_elapsed / std.time.ns_per_us,
                        (monotonicNowNs() - moe_started_at) / std.time.ns_per_us,
                        total,
                    });
                }

                var layer_result_output_scaled = false;
                const use_branch_output_scale = config.family == .gemma and branchGemma4LayerOutputScaleDebug();
                norm_started_at = monotonicNowNs();
                var layer_result = blk_parallel_post: {
                    if (allowGemmaRmsNormAddResidualFusion(trace_sink) and
                        (config.hasPle() or !use_branch_output_scale))
                    {
                        if (try applyGemmaParallelFfnPostResidual(
                            cb,
                            allocator,
                            config,
                            shared_out,
                            moe_out,
                            sa_out,
                            layer,
                        )) |fused| break :blk_parallel_post fused;
                    }

                    const shared_post = try applyGemmaSharedFfnPostNorm(cb, allocator, config, shared_out, layer, &name_buf);
                    defer if (shared_post != shared_out) freeTensorWithCleanup(cb, shared_post, raw_overrides.cleanup);
                    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-shared-post", shared_post, hidden_size);
                    const moe_post = try applyGemmaMoeFfnPostNorm(cb, allocator, config, moe_out, layer, &name_buf);
                    defer if (moe_post != moe_out) freeTensorWithCleanup(cb, moe_post, raw_overrides.cleanup);
                    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-routed-post", moe_post, hidden_size);

                    // Combine: shared + MoE, then overall FFN post-norm, then residual.
                    const combined = try cb.add(shared_post, moe_post);
                    defer freeTensorWithCleanup(cb, combined, raw_overrides.cleanup);
                    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-combined", combined, hidden_size);
                    const combined_normed = try applyGemmaFfnPostNorm(cb, allocator, config, combined, layer, &name_buf);
                    defer if (combined_normed != combined) freeTensorWithCleanup(cb, combined_normed, raw_overrides.cleanup);
                    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-combined-post", combined_normed, hidden_size);
                    break :blk_parallel_post if (config.hasPle() or !use_branch_output_scale)
                        try cb.residualAdd(combined_normed, sa_out)
                    else
                        try addLayerOutputScaledBranch(cb, allocator, config, combined_normed, sa_out, total, hidden_size, layer);
                };
                debug_timing_stats.norm_nanos += @intCast(monotonicNowNs() - norm_started_at);
                freeTensorWithCleanup(cb, sa_out, raw_overrides.cleanup);

                if (config.hasPle()) {
                    if (block_ple) |ple| {
                        const output_scale = try getLayerOutputScaleWeight(cb, config, layer);
                        defer if (output_scale) |scale| freeTensorWithCleanup(cb, scale, raw_overrides.cleanup);
                        const ple_result = try applyPle(cb, allocator, config, layer_result, ple, total, layer, output_scale, &name_buf);
                        layer_result_output_scaled = output_scale != null;
                        freeTensorWithCleanup(cb, layer_result, raw_overrides.cleanup);
                        layer_result = ple_result;
                    }
                }
                const scaled = if (layer_result_output_scaled or (!config.hasPle() and use_branch_output_scale)) layer_result else try applyLayerOutputScale(cb, allocator, config, layer_result, total, hidden_size, layer);
                try dumpLayerLastRowStats(cb, allocator, layer, scaled, hidden_size);
                return scaled;
            }

            const ffn_normed = try applyGemmaFfnPreNorm(cb, allocator, config, sa_out, layer, &name_buf);
            defer freeTensorWithCleanup(cb, ffn_normed, raw_overrides.cleanup);
            try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-norm", ffn_normed, hidden_size);
            try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_norm", layer, ffn_normed, hidden_size);

            var layer_result_output_scaled = false;
            const ffn_residual = residual_blk: {
                const ffn_started_at = monotonicNowNs();
                if (allowGemmaRmsNormAddResidualFusion(trace_sink) and
                    !disableDecoderRuntimeActivationDebug() and
                    (config.hasPle() or !branchGemma4LayerOutputScaleDebug()) and
                    mlp_gate_slot != null and mlp_up_slot != null and mlp_down_slot != null)
                {
                    if (try cb.runGatedFfnResidual(&.{
                        .gate_linear_slot = mlp_gate_slot.?,
                        .up_linear_slot = mlp_up_slot.?,
                        .down_linear_slot = mlp_down_slot.?,
                        .input = ffn_normed,
                        .residual = sa_out,
                        .post_down_rms_norm_slot = mlp_sub_norm_slot,
                        .hidden_size = hidden_size,
                        .intermediate_size = config.intermediateSize(layer),
                        .eps = config.norm_eps,
                        .activation = decoderRuntimeActivationKind(config.activation),
                    })) |fused| {
                        debug_timing_stats.ffn_nanos += @intCast(monotonicNowNs() - ffn_started_at);
                        break :residual_blk fused;
                    }
                }

                const ffn_out_raw = try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
                defer freeTensorWithCleanup(cb, ffn_out_raw, raw_overrides.cleanup);
                try maybeDebugLayerTensorLastRow(cb, allocator, layer, "ffn_raw", ffn_out_raw, hidden_size);
                try maybeDebugLayerTensor(cb, allocator, layer, "ffn_raw", ffn_out_raw);
                try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-raw", ffn_out_raw, hidden_size);
                try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_raw", layer, ffn_out_raw, hidden_size);
                debug_timing_stats.ffn_nanos += @intCast(monotonicNowNs() - ffn_started_at);

                if (block_ple == null) {
                    if (allowGemmaRmsNormAddResidualFusion(trace_sink) and (config.hasPle() or !branchGemma4LayerOutputScaleDebug())) {
                        if (try applyGemmaFfnPostNormResidual(cb, allocator, config, ffn_out_raw, sa_out, layer, &name_buf)) |fused| {
                            break :residual_blk fused;
                        }
                    }
                    const ffn_out = try applyGemmaFfnPostNorm(cb, allocator, config, ffn_out_raw, layer, &name_buf);
                    defer if (ffn_out != ffn_out_raw) freeTensorWithCleanup(cb, ffn_out, raw_overrides.cleanup);
                    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-post", ffn_out, hidden_size);
                    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_post", layer, ffn_out, hidden_size);
                    if (config.hasPle() or !branchGemma4LayerOutputScaleDebug()) {
                        break :residual_blk try cb.residualAdd(ffn_out, sa_out);
                    }
                    break :residual_blk try addLayerOutputScaledBranch(cb, allocator, config, ffn_out, sa_out, total, hidden_size, layer);
                }

                if (allowGemmaRmsNormAddResidualFusion(trace_sink)) {
                    if (try applyGemmaFfnPostNormResidual(cb, allocator, config, ffn_out_raw, sa_out, layer, &name_buf)) |fused| {
                        break :residual_blk fused;
                    }
                }

                const ffn_out = try applyGemmaFfnPostNorm(cb, allocator, config, ffn_out_raw, layer, &name_buf);
                defer if (ffn_out != ffn_out_raw) freeTensorWithCleanup(cb, ffn_out, raw_overrides.cleanup);
                try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-post", ffn_out, hidden_size);
                try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_post", layer, ffn_out, hidden_size);
                break :residual_blk try cb.residualAdd(ffn_out, sa_out);
            };
            freeTensorWithCleanup(cb, sa_out, raw_overrides.cleanup);
            try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ffn-residual", ffn_residual, hidden_size);
            try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_residual", layer, ffn_residual, hidden_size);

            var layer_result = ffn_residual;
            if (config.hasPle()) {
                if (block_ple) |ple| {
                    const output_scale = try getLayerOutputScaleWeight(cb, config, layer);
                    defer if (output_scale) |scale| freeTensorWithCleanup(cb, scale, raw_overrides.cleanup);
                    const ple_result = try applyPle(cb, allocator, config, ffn_residual, ple, total, layer, output_scale, &name_buf);
                    layer_result_output_scaled = output_scale != null;
                    freeTensorWithCleanup(cb, ffn_residual, raw_overrides.cleanup);
                    layer_result = ple_result;
                }
            }
            try maybeDumpGatedLayerStageStats(cb, allocator, layer, "ple", layer_result, hidden_size);
            try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ple", layer, layer_result, hidden_size);
            const scaled = if (layer_result_output_scaled or (!config.hasPle() and branchGemma4LayerOutputScaleDebug())) layer_result else try applyLayerOutputScale(cb, allocator, config, layer_result, total, hidden_size, layer);
            try maybeDumpGatedLayerStageStats(cb, allocator, layer, "output-scale", scaled, hidden_size);
            try maybeCaptureActivationTrace(trace_sink, cb, allocator, "output_scale", layer, scaled, hidden_size);
            try dumpLayerLastRowStats(cb, allocator, layer, scaled, hidden_size);
            return scaled;
        }

        // Residual
        break :blk try layerResidual(cb, proj, residual.tensor, .attention);
    };
    var attn_res_owned = true;
    errdefer if (attn_res_owned) freeTensorWithCleanup(cb, attn_res, raw_overrides.cleanup);
    // Keep the complete producer alive while the contiguous Metal view feeds
    // the normal prefill FFN. Its original dtype and frame regime survive.
    var full_residual: ?CT = null;
    defer if (full_residual) |source| freeTensorWithCleanup(cb, source, raw_overrides.cleanup);
    if (cb.kind() == .metal and layer + 1 == config.num_hidden_layers) if (decode_context) |dc| if (dc.packed_terminal_rows) |demand| {
        if (demand.contiguousStart()) |start| {
            const compact = try cb.sliceRows2D(allocator, attn_res, start, demand.indices.len, hidden_size);
            full_residual = attn_res;
            attn_res = compact;
            total = demand.indices.len;
            demand.applied = true;
        }
    };
    // Every prefix has already published its final K/V here. Do not touch
    // the recurrent/paged history or rerun attention if the FFN declines.
    if (trace_sink == null and layer + 1 == config.num_hidden_layers and cb.kind() == .cuda) {
        if (decode_context) |dc| if (dc.packed_terminal_rows) |terminal| {
            if (!terminal.applied and terminal.indices.len != 0) {
                const selection = try @import("../execution/decoder_forward.zig").SelectedHeadInput.select(cb, allocator, attn_res, total, hidden_size, terminal.indices);
                defer if (selection.owned) freeTensorWithCleanup(cb, selection.tensor, raw_overrides.cleanup);
                if (try tryDenseSiluFfnBlock(cb, config, selection.tensor, terminal.indices.len, total, layer, &name_buf, decode_context, raw_overrides.cleanup)) |result| {
                    terminal.applied = true;
                    freeTensorWithCleanup(cb, attn_res, raw_overrides.cleanup);
                    return result;
                }
            }
        };
    }

    if (trace_sink == null) {
        if (try tryDenseSiluFfnBlock(cb, config, attn_res, total, input_rows, layer, &name_buf, decode_context, raw_overrides.cleanup)) |result| {
            freeTensorWithCleanup(cb, attn_res, raw_overrides.cleanup);
            return result;
        }
    }

    // --- FFN sublayer ---
    compute_region_scope.deinit();
    compute_region_scope = try cb.decoderRuntimePushComputeRegion(.ffn_norm);
    const ffn_normed = if (ffn_norm_slot != null) blk: {
        const raw_norm = switch (config.norm_type) {
            .layer_norm => try cb.decoderRuntimeApplyLayerNorm(&.{
                .slot = ffn_norm_slot.?,
                .input = attn_res,
                .hidden_size = hidden_size,
                .eps = config.norm_eps,
            }),
            .rms_norm => try cb.decoderRuntimeApplyRmsNorm(&.{
                .slot = ffn_norm_slot.?,
                .input = attn_res,
                .hidden_size = hidden_size,
                .eps = config.norm_eps,
            }),
        };
        break :blk raw_norm orelse try applyFFNNorm(cb, allocator, config, attn_res, layer, &name_buf);
    } else try applyFFNNorm(cb, allocator, config, attn_res, layer, &name_buf);
    defer freeTensorWithCleanup(cb, ffn_normed, raw_overrides.cleanup);
    try maybeDebugLayerTensorLastRow(cb, allocator, layer, "ffn_norm", ffn_normed, hidden_size);
    compute_region_scope.deinit();
    compute_region_scope = try cb.decoderRuntimePushComputeRegion(.ffn);
    const ffn_started_at = monotonicNowNs();
    var ffn_out_includes_residual = false;
    const ffn_out = if (mlp_fc1_slot != null and mlp_fc2_slot != null) blk: {
        const inter_size = config.intermediateSize(layer);
        const activation_kind = decoderRuntimeActivationKind(config.activation);
        if (debugDenseFfnCompareEnabled() and config.family == .gpt2 and decode_context != null and decode_context.?.attention_mode == .paged_decode) {
            if (try cb.runDenseFfnResidual(&.{
                .first_linear_slot = mlp_fc1_slot.?,
                .second_linear_slot = mlp_fc2_slot.?,
                .input = ffn_normed,
                .residual = attn_res,
                .hidden_size = hidden_size,
                .intermediate_size = inter_size,
                .activation = activation_kind,
            })) |fused| {
                defer freeTensorWithCleanup(cb, fused, raw_overrides.cleanup);
                const fallback_ffn = try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
                defer freeTensorWithCleanup(cb, fallback_ffn, raw_overrides.cleanup);
                const fallback_residual = try cb.residualAdd(fallback_ffn, attn_res);
                defer freeTensorWithCleanup(cb, fallback_residual, raw_overrides.cleanup);
                try maybeDebugTensorLastRowDiff(cb, allocator, "dense_ffn_compare", fused, fallback_residual, hidden_size);
            }
        }
        if (!disableDecoderRuntimeActivationDebug() and allowDenseFfnResidualFastPath(config, decode_context)) {
            if (try cb.runDenseFfnResidual(&.{
                .first_linear_slot = mlp_fc1_slot.?,
                .second_linear_slot = mlp_fc2_slot.?,
                .input = ffn_normed,
                .residual = attn_res,
                .hidden_size = hidden_size,
                .intermediate_size = inter_size,
                .activation = activation_kind,
            })) |fused| {
                ffn_out_includes_residual = true;
                break :blk fused;
            }
        }

        const fc1_out = (try cb.decoderRuntimeApplyLinear(&.{
            .slot = mlp_fc1_slot.?,
            .input = ffn_normed,
            .in_dim = hidden_size,
            .out_dim = inter_size,
        })) orelse break :blk try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
        defer freeTensorWithCleanup(cb, fc1_out, raw_overrides.cleanup);

        const activated = try applyActivation(cb, config, fc1_out);
        defer freeTensorWithCleanup(cb, activated, raw_overrides.cleanup);

        break :blk (try cb.decoderRuntimeApplyLinear(&.{
            .slot = mlp_fc2_slot.?,
            .input = activated,
            .in_dim = inter_size,
            .out_dim = hidden_size,
        })) orelse try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
    } else if (mlp_gate_slot != null and mlp_up_slot != null and mlp_down_slot != null and switch (config.family) {
        .llama, .mistral, .qwen2, .gemma => true,
        .qwen3_vl => qwen3VlMetalPreparedFfnEnabled(),
        else => false,
    }) blk: {
        const inter_size = config.intermediateSize(layer);
        if (!disableDecoderRuntimeActivationDebug() and (config.family != .gemma or mlp_sub_norm_slot != null)) {
            if (try cb.runGatedFfnResidual(&.{
                .gate_linear_slot = mlp_gate_slot.?,
                .up_linear_slot = mlp_up_slot.?,
                .down_linear_slot = mlp_down_slot.?,
                .input = ffn_normed,
                .residual = attn_res,
                .post_down_rms_norm_slot = if (config.family == .gemma) mlp_sub_norm_slot else null,
                .hidden_size = hidden_size,
                .intermediate_size = inter_size,
                .eps = config.norm_eps,
                .activation = decoderRuntimeActivationKind(config.activation),
            })) |fused| {
                ffn_out_includes_residual = true;
                break :blk fused;
            }
        }
        break :blk try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
    } else if (config.family == .bitnet and mlp_gate_slot != null and mlp_up_slot != null and mlp_sub_norm_slot != null and mlp_down_slot != null) blk: {
        const inter_size = config.intermediateSize(layer);
        const gate_up = (try cb.decoderRuntimeApplyLinearPair(&.{
            .slot_a = mlp_gate_slot.?,
            .slot_b = mlp_up_slot.?,
            .input = ffn_normed,
            .in_dim = hidden_size,
            .out_dim = inter_size,
        })) orelse break :blk try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
        const gate_proj = gate_up.first;
        defer freeTensorWithCleanup(cb, gate_proj, raw_overrides.cleanup);
        const up_proj = gate_up.second;
        defer freeTensorWithCleanup(cb, up_proj, raw_overrides.cleanup);

        const activated = try applyActivation(cb, config, gate_proj);
        defer freeTensorWithCleanup(cb, activated, raw_overrides.cleanup);

        const gated = try cb.multiply(activated, up_proj);
        defer freeTensorWithCleanup(cb, gated, raw_overrides.cleanup);

        const normed_gated = (try cb.decoderRuntimeApplyRmsNorm(&.{
            .slot = mlp_sub_norm_slot.?,
            .input = gated,
            .hidden_size = inter_size,
            .eps = config.norm_eps,
        })) orelse break :blk try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
        defer freeTensorWithCleanup(cb, normed_gated, raw_overrides.cleanup);

        break :blk (try cb.decoderRuntimeApplyLinear(&.{
            .slot = mlp_down_slot.?,
            .input = normed_gated,
            .in_dim = inter_size,
            .out_dim = hidden_size,
        })) orelse try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
    } else try feedForwardWithCleanup(cb, allocator, config, ffn_normed, total, layer, &name_buf, decode_context, raw_overrides.cleanup);
    var free_ffn_out = true;
    defer if (free_ffn_out) freeTensorWithCleanup(cb, ffn_out, raw_overrides.cleanup);
    try maybeDebugLayerTensorLastRow(cb, allocator, layer, "ffn_out", ffn_out, hidden_size);
    try maybeDebugLayerTensor(cb, allocator, layer, "ffn_out", ffn_out);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "ffn_out", layer, ffn_out, hidden_size);
    debug_timing_stats.ffn_nanos += @intCast(monotonicNowNs() - ffn_started_at);

    // Residual
    const result = if (ffn_out_includes_residual) blk: {
        free_ffn_out = false;
        break :blk ffn_out;
    } else try layerResidual(cb, ffn_out, attn_res, .layer_output);
    errdefer freeTensorWithCleanup(cb, result, raw_overrides.cleanup);
    freeTensorWithCleanup(cb, attn_res, raw_overrides.cleanup);
    attn_res_owned = false;

    try dumpLayerLastRowStats(cb, allocator, layer, result, hidden_size);
    try maybeCaptureActivationTrace(trace_sink, cb, allocator, "result", layer, result, hidden_size);
    return result;
}

pub fn debugDecoderBlockNoOverrides(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    batch: usize,
    seq_len: usize,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    decode_context: ?*const DecodeContext,
    ple_vectors: ?CT,
) !CT {
    return decoderBlock(
        cb,
        allocator,
        config,
        hidden,
        batch,
        seq_len,
        num_kv_heads,
        head_dim,
        layer,
        decode_context,
        ple_vectors,
        &.{},
        null,
        null,
        null,
        null,
        null,
        null,
    );
}

pub fn debugGemmaFfnPreNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    return applyGemmaFfnPreNorm(cb, allocator, config, hidden, layer, buf);
}

pub fn debugFeedForward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    layer: usize,
    buf: *[256]u8,
    decode_context: ?*const DecodeContext,
) !CT {
    return feedForward(cb, allocator, config, input, total, layer, buf, decode_context);
}

pub fn debugAttentionProject(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    in_dim: u32,
    out_dim: u32,
    layer: usize,
    proj: []const u8,
    buf: *[256]u8,
) !CT {
    return attnProject(cb, allocator, config, input, total, in_dim, out_dim, layer, proj, buf);
}

pub fn debugAttentionOutputProject(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    in_dim: u32,
    out_dim: u32,
    layer: usize,
    buf: *[256]u8,
) !CT {
    return attnOutputProject(cb, allocator, config, input, total, in_dim, out_dim, layer, buf);
}

pub fn debugGemmaPostAttentionNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    return applyGemmaPostAttentionNorm(cb, allocator, config, hidden, layer, buf);
}

pub fn debugGemmaFfnPostNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    return applyGemmaFfnPostNorm(cb, allocator, config, hidden, layer, buf);
}

fn tryLightOnAttentionInputs(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    query_gate: CT,
    key: CT,
    rows: usize,
    heads: u32,
    kv_heads: u32,
    head_dim: u32,
    layer: usize,
    dc: ?*const DecodeContext,
) !?@import("../ops/cuda/cuda_compute.zig").CudaCompute.LightOnAttentionInputs {
    const cuda = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
    if (cb.kind() != .cuda or !config.hasQwen35VisionArchitectureContract() or
        !cuda.lightOnProjectionResidualEnabled(cb) or head_dim != 256 or config.norm_eps != 1e-6 or
        config.layerRopeActiveDim(layer) != 64 or config.layerRopeEffectiveTheta(layer) != 10000000 or
        config.rope_freq_scale != 1 or !std.mem.eql(u32, &config.mrope_section, &.{ 11, 11, 10 })) return null;
    const positions = if (dc) |context| context.mrope_positions orelse return null else return null;
    var buf: [256]u8 = undefined;
    const q_name = std.fmt.bufPrint(&buf, "model.layers.{d}.self_attn.q_norm.weight", .{layer}) catch return error.NameTooLong;
    const q_base = getModelWeight(cb, config, q_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => return null,
        else => return err,
    };
    defer cb.free(q_base);
    const k_name = std.fmt.bufPrint(&buf, "model.layers.{d}.self_attn.k_norm.weight", .{layer}) catch return error.NameTooLong;
    const k_base = getModelWeight(cb, config, k_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => return null,
        else => return err,
    };
    defer cb.free(k_base);
    const qw = try adjustDecoderNormWeight(cb, allocator, config, q_base, head_dim, .query);
    defer if (qw != q_base) cb.free(qw);
    const kw = try adjustDecoderNormWeight(cb, allocator, config, k_base, head_dim, .key);
    defer if (kw != k_base) cb.free(kw);
    return cuda.lightOnAttentionInputs(cb, query_gate, key, qw, kw, positions, rows, heads, kv_heads);
}

pub fn maybeApplyQKHeadNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    tensor: CT,
    total_rows: usize,
    total_dim: u32,
    layer: usize,
    proj: []const u8,
    head_dim: u32,
    buf: *[256]u8,
) !?CT {
    return maybeApplyQKHeadNormWithCleanup(cb, allocator, config, tensor, total_rows, total_dim, layer, proj, head_dim, buf, null, null);
}

fn maybeApplyQKHeadNormWithCleanup(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    tensor: CT,
    total_rows: usize,
    total_dim: u32,
    layer: usize,
    proj: []const u8,
    head_dim: u32,
    buf: *[256]u8,
    decode_context: ?*const DecodeContext,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !?CT {
    switch (config.family) {
        .gemma, .qwen3, .qwen3_vl, .qwen3_5 => {},
        else => return null,
    }

    const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_norm.weight", .{ layer, proj }) catch return error.NameTooLong;
    const base_weight = getModelWeight(cb, config, name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => return null,
        else => return err,
    };
    defer freeTensorWithCleanup(cb, base_weight, cleanup);
    const adjusted_weight = try adjustDecoderNormWeight(cb, allocator, config, base_weight, head_dim, if (std.mem.eql(u8, proj, "q")) .query else .key);
    defer if (adjusted_weight != base_weight) freeTensorWithCleanup(cb, adjusted_weight, cleanup);

    const num_heads_for_norm = total_dim / head_dim;
    if (try cb.reshape2d(tensor, total_rows * num_heads_for_norm, head_dim)) |reshaped| {
        // GPU path: reshape so last dim matches weight [head_dim], rmsNorm on GPU.
        defer freeTensorWithCleanup(cb, reshaped, cleanup);
        const normed_flat = try cb.rmsNorm(reshaped, adjusted_weight, head_dim, config.norm_eps);
        defer freeTensorWithCleanup(cb, normed_flat, cleanup);
        return try reshape2dOwnedWithCleanup(cb, allocator, normed_flat, total_rows, total_dim, decode_context, cleanup);
    }

    // CPU fallback (native — rmsNorm handles chunked dim natively).
    const tensor_data = try cb.toFloat32(tensor, allocator);
    defer allocator.free(tensor_data);
    const weight_data = try cb.toFloat32(adjusted_weight, allocator);
    defer allocator.free(weight_data);

    const output = try allocator.dupe(f32, tensor_data);
    defer allocator.free(output);
    activations.rmsNorm(output, weight_data, head_dim, config.norm_eps);

    const shape = [_]i32{ @intCast(total_rows), @intCast(total_dim) };
    return try cb.fromFloat32Shape(output, &shape);
}

pub fn maybeApplyQKHeadNormRope(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    tensor: CT,
    total_rows: usize,
    total_dim: u32,
    layer: usize,
    proj: []const u8,
    head_dim: u32,
    rope_dim: usize,
    rope_theta: f32,
    freq_scale: f32,
    position_offset: usize,
    seq_len: usize,
    consecutive_pairs: bool,
    scale: f32,
    buf: *[256]u8,
) !?CT {
    switch (config.family) {
        .gemma, .qwen3, .qwen3_vl, .qwen3_5 => {},
        else => return null,
    }
    if (config.position_encoding != .rope) return null;

    const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_norm.weight", .{ layer, proj }) catch return error.NameTooLong;
    const base_weight = getModelWeight(cb, config, name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => return null,
        else => return err,
    };
    defer cb.free(base_weight);
    const adjusted_weight = try adjustDecoderNormWeight(cb, allocator, config, base_weight, head_dim, if (std.mem.eql(u8, proj, "q")) .query else .key);
    defer if (adjusted_weight != base_weight) cb.free(adjusted_weight);

    return try cb.rmsNormHeadsRope(
        tensor,
        adjusted_weight,
        total_rows,
        total_dim,
        head_dim,
        rope_dim,
        config.norm_eps,
        rope_theta,
        freq_scale,
        position_offset,
        seq_len,
        consecutive_pairs,
        scale,
    );
}

pub fn maybeScaleTokenEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    embeddings: CT,
    total_rows: usize,
    dim: usize,
) !CT {
    return maybeScaleTokenEmbeddingsWithCleanup(cb, allocator, config, embeddings, total_rows, dim, null);
}

pub fn maybeScaleTokenEmbeddingsWithCleanup(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    embeddings: CT,
    total_rows: usize,
    dim: usize,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !CT {
    const scale = config.tokenEmbeddingScale();
    if (std.math.approxEqAbs(f32, scale, 1.0, 1e-6)) return embeddings;

    if (try cb.multiplyScalar(embeddings, scale)) |scaled| {
        freeTensorWithCleanup(cb, embeddings, cleanup);
        return scaled;
    }

    if (cb.kind() == .graph or cb.kind() == .metal or cb.kind() == .cuda) {
        // Graph tracing and device backends should avoid materializing device
        // embeddings just to apply a scalar.
        const scale_data: [1]f32 = .{scale};
        const scale_tensor = try cb.fromFloat32(&scale_data);
        defer freeTensorWithCleanup(cb, scale_tensor, cleanup);
        const result = try cb.multiply(embeddings, scale_tensor);
        freeTensorWithCleanup(cb, embeddings, cleanup);
        return result;
    }

    const data = try cb.toFloat32(embeddings, allocator);
    defer allocator.free(data);
    const scaled = try allocator.alloc(f32, data.len);
    errdefer allocator.free(scaled);
    for (data, 0..) |value, i| scaled[i] = value * scale;

    const shape = [_]i32{ @intCast(total_rows), @intCast(dim) };
    const result = try cb.fromFloat32Shape(scaled, &shape);
    allocator.free(scaled);
    freeTensorWithCleanup(cb, embeddings, cleanup);
    return result;
}

pub fn lookupScaledTokenEmbeddings(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    embed_w: CT,
    input_ids: []const i64,
    total: usize,
    hidden_size: usize,
) !CT {
    const trace_cpu = total > 1 and cb.kind() == .metal and getenvBool("ANTFLY_INFERENCE_METAL_PREFILL_CPU_TRACE");
    if (trace_cpu) metalPrefillTimestamp("embedding_begin", total);
    defer if (trace_cpu) metalPrefillTimestamp("embedding_encoded", total);
    const scale = config.tokenEmbeddingScale();
    if (try cb.embeddingLookupScaled(embed_w, input_ids, total, hidden_size, scale)) |scaled| return scaled;
    const embedded = try cb.embeddingLookup(embed_w, input_ids, total, hidden_size);
    return try maybeScaleTokenEmbeddings(cb, allocator, config, embedded, total, hidden_size);
}

pub fn lookupScaledTokenEmbeddingsTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    embed_w: CT,
    input_token: CT,
    total: usize,
    hidden_size: usize,
) !?CT {
    const scale = config.tokenEmbeddingScale();
    if (try cb.embeddingLookupTensorScaled(embed_w, input_token, total, hidden_size, scale)) |scaled| return scaled;
    const embedded = (try cb.embeddingLookupTensor(embed_w, input_token, total, hidden_size)) orelse return null;
    return try maybeScaleTokenEmbeddings(cb, allocator, config, embedded, total, hidden_size);
}

fn adjustDecoderNormWeight(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, weight: CT, dim: usize, kind: ops.DecoderWorkspace.NormWeight) !CT {
    if (cb.decoderWorkspace()) |workspace| {
        if (config.hasQwen35VisionArchitectureContract() and !std.math.approxEqAbs(f32, config.norm_weight_offset, 0, 1e-6)) {
            if (try workspace.adjustNormWeight(cb, weight, dim, config.norm_weight_offset, kind)) |assigned| return assigned;
        }
    }
    return maybeAdjustNormWeight(cb, allocator, config, weight, dim);
}

pub fn maybeAdjustNormWeight(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    weight: CT,
    dim: usize,
) !CT {
    if (std.math.approxEqAbs(f32, config.norm_weight_offset, 0.0, 1e-6)) return weight;

    if (comptime @import("build_options").enable_cuda) {
        if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnAdjustedNormWeight(cb, weight, dim, config.norm_weight_offset)) |adjusted| return adjusted;
    }

    if (try cb.addScalar(weight, config.norm_weight_offset)) |adjusted| return adjusted;

    if (cb.kind() == .graph) {
        // Graph tracing: use GPU add to avoid toFloat32 which registers spurious outputs.
        const offset_data: [1]f32 = .{config.norm_weight_offset};
        const offset_tensor = try cb.fromFloat32(&offset_data);
        defer cb.free(offset_tensor);
        return cb.add(weight, offset_tensor);
    }

    const weight_data = try cb.toFloat32(weight, allocator);
    defer allocator.free(weight_data);
    const adjusted = try allocator.alloc(f32, weight_data.len);
    errdefer allocator.free(adjusted);
    for (weight_data, 0..) |value, i| adjusted[i] = value + config.norm_weight_offset;

    const shape = [_]i32{@intCast(dim)};
    const result = try cb.fromFloat32Shape(adjusted, &shape);
    allocator.free(adjusted);
    return result;
}

pub const FinalLogitTransform = struct { scale: f32 = 1, softcap: f32 = 0 };

pub fn finalLogitTransform(config: Config) FinalLogitTransform {
    return .{
        .scale = if (config.family == .gemma and config.weight_tying and scaleGemma4TiedLogitsDebug()) 1.0 / config.tokenEmbeddingScale() else 1,
        .softcap = config.final_logit_softcapping,
    };
}

fn applyFinalLogitSoftcap(config: Config, logits: []f32) void {
    const transform = finalLogitTransform(config);
    if (transform.scale != 1) for (logits) |*value| {
        value.* *= transform.scale;
    };
    if (transform.softcap <= 0.0) return;
    const softcap = transform.softcap;
    for (logits) |*value| {
        value.* = std.math.tanh(value.* / softcap) * softcap;
    }
}

fn shouldScaleGemma4QBeforeAttention(config: Config, qk_already_roped: bool) bool {
    if (config.global_head_dim == 0) return false;
    if (qk_already_roped) return false;
    if (config.position_encoding == .rope) return false;
    return true;
}

/// The switches below are debugging aids that a forward consults for every
/// layer, several times each. Inside a forward each name is read from the
/// process environment once. Outside one every read is live, so a caller that
/// changes the environment between forwards sees the change.
const ForwardEnvScope = struct {
    outer: u32,

    threadlocal var active: u32 = 0;
    threadlocal var last: u32 = 0;

    fn enter() ForwardEnvScope {
        if (comptime is_freestanding) return .{ .outer = 0 };
        const outer = active;
        if (outer == 0) {
            last = if (last == std.math.maxInt(u32)) 1 else last + 1;
            active = last;
        }
        return .{ .outer = outer };
    }

    fn exit(self: ForwardEnvScope) void {
        if (comptime is_freestanding) return;
        active = self.outer;
    }
};

fn ForwardEnvSlot(comptime name: [*:0]const u8, comptime T: type) type {
    return struct {
        const env_name = name;
        threadlocal var scope: u32 = 0;
        threadlocal var value: T = undefined;
    };
}

fn forwardEnv(comptime name: [*:0]const u8, comptime T: type, comptime read: fn ([*:0]const u8) T) T {
    const scope = ForwardEnvScope.active;
    if (scope == 0) return read(name);
    const Slot = ForwardEnvSlot(name, T);
    if (Slot.scope != scope) {
        Slot.value = read(name);
        Slot.scope = scope;
    }
    return Slot.value;
}

fn getenvBool(comptime name: [*:0]const u8) bool {
    if (comptime is_freestanding) return false;
    return forwardEnv(name, bool, platform.env.getenvBool);
}

fn a4bParallelFfnFusionEnabled(
    cb: *const ComputeBackend,
    config: Config,
    comptime property: []const u8,
) bool {
    return switch (cb.kind()) {
        .metal => resident_experts.featureFor(config.resident_experts, property),
        .cuda => true,
        else => false,
    };
}

fn getenvUsize(comptime name: [*:0]const u8) ?usize {
    if (comptime is_freestanding) return null;
    return forwardEnv(name, ?usize, platform.env.getenvUsize);
}

fn isDecodeStep(decode_context: ?*const DecodeContext) bool {
    const dc = decode_context orelse return false;
    // A row-batched plain-KV step (`plain_kv_batch`) carries each sequence's
    // real length in its own cache, not in `kv_sequence_len`/
    // `total_sequence_len` (those stay 1, one query row per sequence): it is
    // still a decode step and must take the same one-planned-frame path as
    // a single plain-KV decode, or the mid-stack eval-stride fallback below
    // mistakes it for prefill and splits it into per-layer-group segments.
    return dc.attention_mode == .paged_decode or
        dc.plain_kv_batch != null or
        (dc.query_sequence_len == 1 and dc.kv_sequence_len > dc.query_sequence_len);
}

/// Add one Qwen3-VL DeepStack tap to visual rows after the corresponding text
/// decoder layer. The dense staging tensor is a correctness fallback shared by
/// native and accelerator backends; the addition itself remains backend-side.
/// Admission is strict so a mask/feature mismatch can never shift features
/// onto ordinary text tokens.
fn applyQwen3VlDeepstack(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    total_rows: usize,
    layer: usize,
    decode_context: ?*const DecodeContext,
) !?CT {
    if (config.family != .qwen3_vl) return null;
    const dc = decode_context orelse return null;
    const mask = dc.qwen3vl_visual_mask orelse {
        if (dc.qwen3vl_deepstack_embeddings != null or dc.qwen3vl_deepstack_layer_count != 0)
            return error.InvalidDeepstackContext;
        return null;
    };
    const features = dc.qwen3vl_deepstack_embeddings orelse return error.InvalidDeepstackContext;
    if (isDecodeStep(decode_context)) return error.DeepstackProvidedDuringDecode;
    if (mask.len != total_rows or dc.qwen3vl_deepstack_layer_count == 0 or
        dc.qwen3vl_deepstack_layer_count > @as(usize, config.vision_deepstack_visual_indexes_len))
    {
        return error.InvalidDeepstackContext;
    }
    if (layer >= dc.qwen3vl_deepstack_layer_count) return null;

    var visual_rows: usize = 0;
    for (mask) |is_visual| if (is_visual) {
        visual_rows += 1;
    };
    if (visual_rows == 0) return error.InvalidDeepstackContext;
    const hidden_size: usize = @intCast(config.hidden_size);
    const feature_stride = std.math.mul(usize, visual_rows, hidden_size) catch return error.InvalidDeepstackContext;
    const expected = std.math.mul(usize, feature_stride, dc.qwen3vl_deepstack_layer_count) catch
        return error.InvalidDeepstackContext;
    if (features.len != expected) return error.InvalidDeepstackContext;
    const dense_len = std.math.mul(usize, total_rows, hidden_size) catch return error.InvalidDeepstackContext;
    const dense = try allocator.alloc(f32, dense_len);
    defer allocator.free(dense);
    @memset(dense, 0.0);
    const layer_features = features[layer * feature_stride ..][0..feature_stride];
    var visual_index: usize = 0;
    for (mask, 0..) |is_visual, row| {
        if (!is_visual) continue;
        const source = visual_index * hidden_size;
        const destination = row * hidden_size;
        for (layer_features[source..][0..hidden_size]) |value| {
            if (!std.math.isFinite(value)) return error.NonFiniteDeepstackFeature;
        }
        @memcpy(dense[destination..][0..hidden_size], layer_features[source..][0..hidden_size]);
        visual_index += 1;
    }
    if (visual_index != visual_rows) return error.InvalidDeepstackContext;
    const shape = [_]i32{ @intCast(total_rows), @intCast(hidden_size) };
    const update = try cb.fromFloat32Shape(dense, &shape);
    defer cb.free(update);
    return cb.residualAdd(hidden, update);
}

fn decoderLayerEvalStride(config: Config, decode_context: ?*const DecodeContext) usize {
    if (isDecodeStep(decode_context)) {
        // A plain-KV step (single or row-batched) routes experts on the
        // device and runs as one planned frame; evaluating mid-step would
        // split it into submit-and-wait pieces.
        if (config.usesMoe() and decode_context.?.plain_kv == null and decode_context.?.plain_kv_batch == null) {
            const stride = getenvUsize("ANTFLY_MOE_DECODE_EVAL_STRIDE") orelse default_moe_decode_eval_stride;
            return @max(@as(usize, 1), stride);
        }
        return getenvUsize("ANTFLY_DENSE_DECODE_EVAL_STRIDE") orelse 0;
    }
    // A planned prefill chunk over a plain cache runs as the plan's frames;
    // an evaluation every other layer would end a segment there and wait.
    if (decode_context) |dc| if (dc.plain_kv != null and !config.usesMoe()) return 0;
    if (config.usesMoe() or decode_context != null) return 2;
    return 1;
}

fn shouldEvalDecoderLayer(eval_stride: usize, layer: usize, num_hidden_layers: usize) bool {
    if (eval_stride == 0) return false;
    return layer % eval_stride == eval_stride - 1 or layer == num_hidden_layers - 1;
}

test "a row-batched plain-KV decode step is recognized as decode, same as a single plain-KV step" {
    try built_architectures.skipUnless(.gpt);
    const fixture = @import("../execution/testing/decoder.zig");
    const dense_cfg = fixture.config();
    try std.testing.expect(!dense_cfg.usesMoe());
    var moe_cfg = dense_cfg;
    moe_cfg.num_local_experts = 8;
    moe_cfg.num_experts_per_tok = 2;
    try std.testing.expect(moe_cfg.usesMoe());

    var cache: PlainKvCache = undefined;
    const solo = DecodeContext{ .total_sequence_len = 5, .query_sequence_len = 1, .kv_sequence_len = 5, .plain_kv = &cache };
    const views = [_]*const PlainKvCache{&cache};
    // Mirrors `PlannedBatch.forward`/`checkPlainKvBatchSteps`: the batch's
    // scalar lengths stay 1 (one query row per sequence); each sequence's
    // real length lives in its own cache, not here.
    const batched = DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = &views };

    try std.testing.expect(isDecodeStep(&solo));
    try std.testing.expect(isDecodeStep(&batched));

    // Dense: both stay unbounded (eval_stride 0) so a guided decode step
    // keeps the whole stack lazy and stays one plan segment.
    try std.testing.expectEqual(@as(usize, 0), decoderLayerEvalStride(dense_cfg, &solo));
    try std.testing.expectEqual(@as(usize, 0), decoderLayerEvalStride(dense_cfg, &batched));

    // MoE: both take the same bounded mid-stack eval stride, since expert
    // routing on a plain-KV step (solo or row-batched) stays on the device
    // either way.
    try std.testing.expectEqual(
        decoderLayerEvalStride(moe_cfg, &solo),
        decoderLayerEvalStride(moe_cfg, &batched),
    );

    // A step with no plain-KV cache at all (ordinary prefill/non-decode)
    // keeps the old "not yet known to be one planned frame" fallback.
    const prefill = DecodeContext{ .total_sequence_len = 8, .query_sequence_len = 8, .kv_sequence_len = 8 };
    try std.testing.expect(!isDecodeStep(&prefill));
}

fn disableSlidingAttentionDebug() bool {
    return getenvBool("ANTFLY_DISABLE_SLIDING_ATTENTION");
}

fn disableSharedKvDebug() bool {
    return getenvBool("ANTFLY_DISABLE_SHARED_KV");
}

fn traceGemma4MtpDonorDebug() bool {
    return getenvBool("ANTFLY_GEMMA4_MTP_TRACE_DONOR");
}

fn disablePleDebug() bool {
    return getenvBool("ANTFLY_DISABLE_PLE");
}

fn disableDecoderRuntimeActivationDebug() bool {
    return getenvBool("ANTFLY_METAL_DECODER_RUNTIME_DISABLE_ACTIVATION") or
        getenvBool("ANTFLY_METAL_WHOLE_TOKEN_DISABLE_ACTIVATION");
}

fn disableDenseBlockFastPathDebug() bool {
    return getenvBool("ANTFLY_METAL_DISABLE_DENSE_BLOCK");
}

fn disableReservedHiddenCarrierDebug() bool {
    return getenvBool("ANTFLY_METAL_DISABLE_RESERVED_HIDDEN_CARRIER");
}

fn forceLayerCloneDebug() bool {
    return getenvBool("ANTFLY_METAL_FORCE_LAYER_CLONE");
}

fn disablePreparedDecoderSlotsDebug() bool {
    return getenvBool("ANTFLY_METAL_DISABLE_PREPARED_DECODER_SLOTS") or
        getenvBool("ANTFLY_INFERENCE_CUDA_DISABLE_PREPARED_DECODER_SLOTS");
}

fn allowDenseBlockFastPath(decode_context: ?*const DecodeContext) bool {
    if (disableDenseBlockFastPathDebug()) return false;
    const ctx = decode_context orelse return true;
    // GPT-2 paged prefill now matches native on the dense whole-block path, but
    // paged decode still has a late-step correctness regression there. Keep the
    // fast path for prefill and route decode through the smaller, correct paths
    // until the direct dense decode block is fixed.
    return ctx.attention_mode != .paged_decode;
}

fn allowDenseFfnResidualFastPath(config: Config, decode_context: ?*const DecodeContext) bool {
    const ctx = decode_context orelse return true;
    // The smaller dense FFN residual fast path is still not decode-correct for
    // GPT-2 under paged decode, even when routed through the fused runtime
    // kernel. Keep it available elsewhere and continue using the unfused path
    // here until the fused FFN output matches native.
    return !(config.family == .gpt2 and ctx.attention_mode == .paged_decode);
}

fn prefillTraceEnabled() bool {
    return getenvBool("ANTFLY_METAL_PREFILL_TRACE");
}

fn debugLastRowEnabled() bool {
    return getenvBool("ANTFLY_DEBUG_GPT_LAST_ROW");
}

fn debugTopLogitsEnabled() bool {
    return getenvBool("ANTFLY_DEBUG_TOP_LOGITS");
}

fn debugTopLogitRowsEnabled() bool {
    return getenvBool("ANTFLY_DEBUG_TOP_LOGIT_ROWS");
}

fn debugTensorStatsEnabled() bool {
    return getenvBool("ANTFLY_DEBUG_GPT_STATS");
}

fn gemma4PromptSnapshotEnabled() bool {
    return getenvBool("ANTFLY_INFERENCE_GEMMA4_PROMPT_SNAPSHOT");
}

fn shouldSnapshotGemma4PromptLayer(config: Config, layer: usize) bool {
    if (!gemma4PromptSnapshotEnabled()) return false;
    if (getenvUsize("ANTFLY_INFERENCE_GEMMA4_PROMPT_SNAPSHOT_LAYER")) |target| return layer == target;
    if (getenvUsize("ANTFLY_INFERENCE_GEMMA4_PROMPT_SNAPSHOT_INTERVAL_LAYERS")) |interval| {
        if (interval > 0 and (layer + 1) % interval == 0) return true;
    }

    return layer == 0 or
        layer == 1 or
        layer == 5 or
        layer == 6 or
        layer == 11 or
        layer == 12 or
        layer == 23 or
        layer == 35 or
        layer + 1 == config.num_hidden_layers;
}

fn disableGemma4LayerOutputScaleDebug() bool {
    return getenvBool("ANTFLY_INFERENCE_GEMMA4_DISABLE_LAYER_OUTPUT_SCALE") or
        getenvBool("ANTFLY_GEMMA4_DISABLE_LAYER_OUTPUT_SCALE");
}

fn branchGemma4LayerOutputScaleDebug() bool {
    return getenvBool("ANTFLY_INFERENCE_GEMMA4_BRANCH_LAYER_OUTPUT_SCALE");
}

fn disableGemmaRmsNormAddResidualFusionDebug() bool {
    return getenvBool("ANTFLY_INFERENCE_GEMMA4_DISABLE_RMSNORM_ADD_FUSION") or
        getenvBool("ANTFLY_GEMMA4_DISABLE_RMSNORM_ADD_FUSION");
}

fn allowGemmaRmsNormAddResidualFusion(trace_sink: ?*ActivationTraceSink) bool {
    if (disableGemmaRmsNormAddResidualFusionDebug()) return false;
    if (trace_sink != null) return false;
    if (debugTensorStatsEnabled()) return false;
    if (debugTensorSampleIndex() != null) return false;
    if (dumpGatedLayerTarget() != null) return false;
    return true;
}

fn scaleGemma4TiedLogitsDebug() bool {
    return getenvBool("ANTFLY_INFERENCE_GEMMA4_SCALE_TIED_LOGITS");
}

fn debugDenseFfnCompareEnabled() bool {
    return getenvBool("ANTFLY_DEBUG_DENSE_FFN_COMPARE");
}

fn debugTensorSampleIndex() ?usize {
    return getenvUsize("ANTFLY_DEBUG_GPT_SAMPLE_INDEX");
}

fn dumpGatedLayerTarget() ?usize {
    return getenvUsize("ANTFLY_METAL_DUMP_GATED_LAYER");
}

fn shouldDumpGatedLayer(layer: usize) bool {
    return if (dumpGatedLayerTarget()) |target| target == layer else false;
}

pub fn maybeDumpGatedLayerStageStats(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    layer: usize,
    stage: []const u8,
    tensor: CT,
    row_dim: usize,
) !void {
    if (!shouldDumpGatedLayer(layer)) return;
    const values = try cb.toFloat32(tensor, allocator);
    defer allocator.free(values);
    if (comptime @import("builtin").is_test) {
        if (platform.env.getenv("ANTFLY_TEST_GATED_TENSOR_DIR")) |directory| {
            const name = try std.fmt.allocPrint(allocator, "{s}-layer{d}-{s}.f32", .{ @tagName(cb.kind()), layer, stage });
            defer allocator.free(name);
            const path = try std.fs.path.join(allocator, &.{ directory, name });
            defer allocator.free(path);
            try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = path, .data = std.mem.sliceAsBytes(values) });
        }
    }
    if (values.len < row_dim or row_dim == 0) return;
    const row_count = values.len / row_dim;
    if (row_count == 0) return;
    const row = values[(row_count - 1) * row_dim ..][0..row_dim];
    var min_value: f32 = row[0];
    var max_value: f32 = row[0];
    var sum: f64 = 0;
    var sum_abs: f64 = 0;
    for (row) |value| {
        min_value = @min(min_value, value);
        max_value = @max(max_value, value);
        sum += value;
        sum_abs += @abs(value);
    }
    const hash = std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(row));
    debugPrint(
        "gated-family-dump layer-{d}-{s}: row_dim={d} hash=0x{x} min={d:.6} max={d:.6} mean={d:.6} mean_abs={d:.6}\n",
        .{
            layer,
            stage,
            row.len,
            hash,
            min_value,
            max_value,
            sum / @as(f64, @floatFromInt(row.len)),
            sum_abs / @as(f64, @floatFromInt(row.len)),
        },
    );
}

fn dumpLayerLastRowStats(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    layer: usize,
    tensor: CT,
    row_dim: usize,
) !void {
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "hidden", tensor, row_dim);
}

fn maybeDebugTopLogits(logits: []const f32, vocab_size: usize) void {
    if (!debugTopLogitsEnabled()) return;
    if (vocab_size == 0 or logits.len < vocab_size) return;
    const row_count = logits.len / vocab_size;
    if (row_count == 0) return;
    if (debugTopLogitRowsEnabled()) {
        debugTopLogitsRow("top_logits_row0", logits[0..vocab_size]);
        if (row_count > 1) {
            debugTopLogitsRow("top_logits_row_last", logits[(row_count - 1) * vocab_size ..][0..vocab_size]);
        }
    }
    const row = logits[(row_count - 1) * vocab_size ..][0..vocab_size];
    debugTopLogitsRow("top_logits", row);
}

fn debugTopLogitsRow(label: []const u8, row: []const f32) void {
    if (is_freestanding) return;
    var top_ids = @as([8]usize, @splat(0));
    var top_vals = @as([8]f32, @splat(-std.math.inf(f32)));
    for (row, 0..) |logit, idx| {
        var insert_at: ?usize = null;
        for (top_vals, 0..) |current, slot| {
            if (logit > current) {
                insert_at = slot;
                break;
            }
        }
        if (insert_at) |slot| {
            var i: usize = top_vals.len - 1;
            while (i > slot) : (i -= 1) {
                top_vals[i] = top_vals[i - 1];
                top_ids[i] = top_ids[i - 1];
            }
            top_vals[slot] = logit;
            top_ids[slot] = idx;
        }
    }
    debugPrint("{s}:", .{label});
    for (top_ids, top_vals) |id, value| {
        debugPrint(" {d}:{d:.6}", .{ id, value });
    }
    debugPrint("\n", .{});
}

fn maybeDebugTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    label: []const u8,
    tensor: CT,
) !void {
    if (is_freestanding) return;
    if (!debugTensorStatsEnabled()) return;
    const values = try cb.toFloat32(tensor, allocator);
    defer allocator.free(values);
    if (values.len == 0) return;

    var sum: f64 = 0.0;
    var l2: f64 = 0.0;
    var max_abs: f32 = 0.0;
    var max_abs_idx: usize = 0;
    var nan_count: usize = 0;
    var inf_count: usize = 0;
    var first_nan_idx: ?usize = null;
    var first_inf_idx: ?usize = null;
    for (values, 0..) |value, idx| {
        if (std.math.isNan(value)) {
            nan_count += 1;
            if (first_nan_idx == null) first_nan_idx = idx;
            continue;
        }
        if (!std.math.isFinite(value)) {
            inf_count += 1;
            if (first_inf_idx == null) first_inf_idx = idx;
            continue;
        }
        sum += value;
        l2 += @as(f64, value) * @as(f64, value);
        const abs_value = @abs(value);
        if (abs_value > max_abs) {
            max_abs = abs_value;
            max_abs_idx = idx;
        }
    }
    const hash = std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(values));
    debugPrint(
        "{s} stats: len={d} hash=0x{x} sum={d:.6} l2={d:.6} max_abs={d:.6}@{d} nan={d}@{any} inf={d}@{any}\n",
        .{ label, values.len, hash, sum, l2, max_abs, max_abs_idx, nan_count, first_nan_idx, inf_count, first_inf_idx },
    );
    if (debugTensorSampleIndex()) |sample_idx| {
        if (sample_idx < values.len) {
            debugPrint("{s} sample[{d}]={d}\n", .{ label, sample_idx, values[sample_idx] });
        }
    }
}

fn maybeDebugTensorLastRow(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    label: []const u8,
    tensor: CT,
    row_dim: usize,
) !void {
    if (is_freestanding) return;
    if (!debugLastRowEnabled()) return;
    const values = try cb.toFloat32(tensor, allocator);
    defer allocator.free(values);
    if (values.len < row_dim or row_dim == 0) return;
    const row_count = values.len / row_dim;
    if (row_count == 0) return;
    const row = values[(row_count - 1) * row_dim ..][0..row_dim];
    const limit = @min(row_dim, 8);
    debugPrint("{s} last_row:", .{label});
    for (row[0..limit]) |value| {
        debugPrint(" {d:.6}", .{value});
    }
    debugPrint("\n", .{});
}

fn maybeGemma4PromptSnapshotTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    label: []const u8,
    tensor: CT,
    row_dim: usize,
) !void {
    if (is_freestanding) return;
    if (config.family != .gemma or !gemma4PromptSnapshotEnabled()) return;

    const values = try cb.toFloat32(tensor, allocator);
    defer allocator.free(values);
    if (row_dim == 0 or values.len < row_dim) return;
    const row_count = values.len / row_dim;
    if (row_count == 0) return;
    const row = values[(row_count - 1) * row_dim ..][0..row_dim];

    var min_value: f32 = row[0];
    var max_value: f32 = row[0];
    var max_abs: f32 = 0;
    var max_abs_idx: usize = 0;
    var sum: f64 = 0;
    var l2: f64 = 0;
    var nan_count: usize = 0;
    var inf_count: usize = 0;
    for (row, 0..) |value, idx| {
        if (std.math.isNan(value)) {
            nan_count += 1;
            continue;
        }
        if (!std.math.isFinite(value)) {
            inf_count += 1;
            continue;
        }
        min_value = @min(min_value, value);
        max_value = @max(max_value, value);
        const abs_value = @abs(value);
        if (abs_value > max_abs) {
            max_abs = abs_value;
            max_abs_idx = idx;
        }
        sum += value;
        l2 += @as(f64, value) * @as(f64, value);
    }

    const hash = std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(row));
    debugPrint(
        "gemma4_prompt_snapshot: {s} rows={d} row_dim={d} hash=0x{x} min={d:.6} max={d:.6} mean={d:.6} l2={d:.6} max_abs={d:.6}@{d} nan={d} inf={d} first",
        .{
            label,
            row_count,
            row_dim,
            hash,
            min_value,
            max_value,
            sum / @as(f64, @floatFromInt(row.len)),
            l2,
            max_abs,
            max_abs_idx,
            nan_count,
            inf_count,
        },
    );
    const limit = @min(row.len, 8);
    for (row[0..limit]) |value| debugPrint(" {d:.6}", .{value});
    debugPrint("\n", .{});
}

fn maybeGemma4PromptSnapshotLayer(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    layer: usize,
    suffix: []const u8,
    tensor: CT,
    row_dim: usize,
) !void {
    if (config.family != .gemma or !shouldSnapshotGemma4PromptLayer(config, layer)) return;
    var label_buf: [64]u8 = undefined;
    const label = std.fmt.bufPrint(&label_buf, "layer{d}_{s}", .{ layer, suffix }) catch return;
    try maybeGemma4PromptSnapshotTensor(cb, allocator, config, label, tensor, row_dim);
}

fn maybeDebugTensorLastRowDiff(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    label: []const u8,
    lhs: CT,
    rhs: CT,
    row_dim: usize,
) !void {
    if (is_freestanding) return;
    if (!debugDenseFfnCompareEnabled()) return;
    const lhs_values = try cb.toFloat32(lhs, allocator);
    defer allocator.free(lhs_values);
    const rhs_values = try cb.toFloat32(rhs, allocator);
    defer allocator.free(rhs_values);
    if (lhs_values.len != rhs_values.len or lhs_values.len < row_dim or row_dim == 0) return;
    const row_count = lhs_values.len / row_dim;
    if (row_count == 0) return;
    const lhs_row = lhs_values[(row_count - 1) * row_dim ..][0..row_dim];
    const rhs_row = rhs_values[(row_count - 1) * row_dim ..][0..row_dim];
    var max_abs: f32 = 0.0;
    var max_idx: usize = 0;
    var sum_abs: f64 = 0.0;
    for (lhs_row, rhs_row, 0..) |l, r, idx| {
        const abs_value = @abs(l - r);
        sum_abs += abs_value;
        if (abs_value > max_abs) {
            max_abs = abs_value;
            max_idx = idx;
        }
    }
    debugPrint(
        "{s} diff: row_dim={d} max_abs={d:.6}@{d} mean_abs={d:.6}\n",
        .{ label, row_dim, max_abs, max_idx, sum_abs / @as(f64, @floatFromInt(row_dim)) },
    );
    const limit = @min(row_dim, 8);
    debugPrint("{s} lhs:", .{label});
    for (lhs_row[0..limit]) |value| debugPrint(" {d:.6}", .{value});
    debugPrint("\n", .{});
    debugPrint("{s} rhs:", .{label});
    for (rhs_row[0..limit]) |value| debugPrint(" {d:.6}", .{value});
    debugPrint("\n", .{});
}

pub fn reshape2dOwned(cb: *const ComputeBackend, allocator: std.mem.Allocator, tensor: CT, rows: usize, cols: usize) !CT {
    return reshape2dOwnedWithCleanup(cb, allocator, tensor, rows, cols, null, null);
}

fn reshape2dOwnedWithCleanup(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    tensor: CT,
    rows: usize,
    cols: usize,
    decode_context: ?*const DecodeContext,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !CT {
    try validateDecoderForwardCleanup(cb, cleanup, decode_context);
    const shape = [_]i32{ @intCast(rows), @intCast(cols) };
    if (try cb.cloneTensorShape(tensor, &shape)) |cloned| return cloned;

    const reshaped = (try cb.reshape2d(tensor, rows, cols)) orelse return error.ReshapeFailed;
    defer freeTensorWithCleanup(cb, reshaped, cleanup);
    // A planned step copies the rows on the device: the host round trip
    // ends a plan segment (a Gemma 4 assistant's normed queries, whose
    // clone the Metal backend declines, broke every draft layer's segment).
    if (decode_context) |dc| if (dc.plain_kv != null or dc.plain_kv_batch != null) {
        return try cb.sliceRows2D(allocator, reshaped, 0, rows, cols);
    };
    return try cloneTensorMaterialized(cb, allocator, reshaped);
}

fn cloneTensorMaterialized(cb: *const ComputeBackend, allocator: std.mem.Allocator, tensor: CT) !CT {
    const values = try cb.toFloat32(tensor, allocator);
    defer allocator.free(values);
    const shape_i64 = try cb.tensorShape(tensor, allocator);
    defer allocator.free(shape_i64);
    const shape_i32 = try allocator.alloc(i32, shape_i64.len);
    defer allocator.free(shape_i32);
    for (shape_i64, 0..) |dim, idx| shape_i32[idx] = @intCast(dim);
    return cb.fromFloat32Shape(values, shape_i32);
}

pub const max_packed_qwen_items = 128;

pub fn packedQueryRowCount(lengths: []const usize) !usize {
    if (lengths.len == 0 or lengths.len > max_packed_qwen_items) return error.InvalidPackedQueryShape;
    var total: usize = 0;
    for (lengths) |len| {
        if (len == 0) return error.InvalidPackedQueryShape;
        total = std.math.add(usize, total, len) catch return error.InvalidPackedQueryShape;
    }
    if (total > 4096) return error.InvalidPackedQueryShape;
    return total;
}

// Validate the complete packed layout before the first layer can update any
// recurrent or KV history. A malformed later page must not partially execute.
fn validatePackedQwenContext(config: Config, batch: usize, query_rows: usize, maybe_context: ?*const DecodeContext) !void {
    const context = maybe_context orelse return;
    const lengths = context.packed_query_lengths orelse {
        if (context.packed_terminal_rows != null) return error.InvalidPackedQueryShape;
        return;
    };
    const total = try packedQueryRowCount(lengths);
    if (context.packed_terminal_rows) |terminal| {
        if (!config.hasQwen35VisionArchitectureContract() or config.num_hidden_layers == 0 or
            config.layerUsesQwen35LinearAttention(config.num_hidden_layers - 1) or
            context.qwen3vl_deepstack_embeddings != null or context.dense_ffn_program != null)
            return error.InvalidPackedQueryShape;
        try terminal.validate(lengths, total);
    }
    if (config.family != .qwen3_5 or batch != 1 or total != query_rows or context.query_sequence_len != total or
        context.attention_mode != .paged_prefill or context.attn_or_mask != null) return error.InvalidPackedQueryShape;
    const positions = context.mrope_positions orelse return error.InvalidPackedQueryShape;
    if (positions.len != 3 * total) return error.InvalidPackedQueryShape;
    const views = context.kv_batch orelse return error.InvalidPackedQueryShape;
    const caches = context.qwen35_linear_batch orelse return error.InvalidPackedQueryShape;
    if (views.len != lengths.len or caches.len != lengths.len) return error.InvalidPackedQueryShape;
    var packed_offset: usize = 0;
    for (views, lengths, caches, 0..) |view, len, cache, index| {
        const total_len = view.per_item_total_len orelse return error.InvalidPackedQueryShape;
        const kv_len = view.per_item_kv_len orelse return error.InvalidPackedQueryShape;
        const offset = view.per_item_kv_position_offset orelse return error.InvalidPackedQueryShape;
        const mode = view.per_item_mode orelse return error.InvalidPackedQueryShape;
        if (cache == null or view.per_item_query_len != len or total_len < len or offset > total_len or kv_len > total_len - offset or
            mode == .dense_causal or (mode == .paged_decode and len != 1)) return error.InvalidPackedQueryShape;
        if (mode == .paged_decode) if (context.packed_terminal_rows) |terminal| {
            if (terminal.narrow_attention and std.mem.indexOfScalar(i64, terminal.indices, @intCast(packed_offset + len - 1)) == null)
                return error.InvalidPackedQueryShape;
        };
        packed_offset += len;
        for (views[0..index], caches[0..index]) |prior, prior_cache| {
            if (cache == prior_cache or (view.kv_manager == prior.kv_manager and view.kv_cache.pool_id == prior.kv_cache.pool_id and
                view.kv_cache.sequence_id == prior.kv_cache.sequence_id)) return error.InvalidPackedQueryShape;
        }
    }
}

pub fn qwen35LinearAttention(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    physical_batch: usize,
    seq_len: usize,
    layer: usize,
    decode_context: ?*const DecodeContext,
    name_buf: *[256]u8,
) !CT {
    return qwen35LinearAttentionWithResidual(cb, allocator, config, input, physical_batch, seq_len, layer, decode_context, name_buf, null);
}

fn qwen35OutputProjection(cb: *const ComputeBackend, core: CT, weight: CT, residual: ?CT, rows: usize, in_dim: usize, hidden: usize) !CT {
    if (residual) |prior| {
        if (comptime build_options.enable_cuda) {
            if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnProjectionResidual(cb, core, weight, prior, rows, in_dim, hidden)) |fused| return fused;
        }
        const projected = try layerAttentionProjection(cb, core, weight, rows, in_dim, hidden);
        defer cb.free(projected);
        return layerResidual(cb, projected, prior, .attention);
    }
    return layerAttentionProjection(cb, core, weight, rows, in_dim, hidden);
}

fn recurrentInputProjection(cb: *const ComputeBackend, input: CT, weight: CT, rows: usize, hidden: usize, width: usize, kind: ops.DecoderWorkspace.RecurrentProjection) !CT {
    if (cb.decoderWorkspace()) |workspace| {
        if (try workspace.inputProjection(cb, input, weight, rows, hidden, width, .{ .recurrent = kind })) |result| return result;
    }
    return cb.linearNoBias(input, weight, rows, hidden, width);
}

fn qwen35LinearAttentionWithResidual(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    physical_batch: usize,
    seq_len: usize,
    layer: usize,
    decode_context: ?*const DecodeContext,
    name_buf: *[256]u8,
    residual: ?CT,
) !CT {
    const packed_lengths = if (decode_context) |dc| dc.packed_query_lengths else null;
    if (packed_lengths) |lengths| {
        if (physical_batch != 1 or try packedQueryRowCount(lengths) != seq_len) return error.InvalidPackedQueryShape;
        if (decode_context.?.qwen35_linear_batch == null or decode_context.?.qwen35_linear_batch.?.len != lengths.len) return error.InvalidPackedQueryShape;
        for (decode_context.?.qwen35_linear_batch.?) |cache| if (cache == null) return error.InvalidPackedQueryShape;
    }
    const batch = if (packed_lengths) |lengths| lengths.len else physical_batch;
    if (batch > 1 and (decode_context == null or
        decode_context.?.qwen35_linear_batch == null or decode_context.?.qwen35_linear_batch.?.len != batch))
        return error.UnsupportedQwen35LinearAttentionBatch;
    if (config.qwen35_linear_conv_kernel_dim == 0 or
        config.qwen35_linear_key_head_dim == 0 or
        config.qwen35_linear_value_head_dim == 0 or
        config.qwen35_linear_num_key_heads == 0 or
        config.qwen35_linear_num_value_heads == 0)
    {
        return error.InvalidQwen35LinearAttentionConfig;
    }

    if (packed_lengths == null and batch > 1 and seq_len > 1) if (decode_context.?.kv_batch) |views| for (views) |view| {
        // A padded query must never advance another page's recurrent history.
        if (view.per_item_query_len != 0 and view.per_item_query_len != seq_len) return error.UnsupportedQwen35LinearAttentionBatch;
    };
    if (batch > 1) for (decode_context.?.qwen35_linear_batch.?) |cache| {
        if (cache == null) return error.InvalidQwen35LinearAttentionConfig;
    };
    const hidden_size: usize = config.hidden_size;
    const key_heads: usize = @intCast(config.qwen35_linear_num_key_heads);
    const value_heads: usize = @intCast(config.qwen35_linear_num_value_heads);
    const key_head_dim: usize = @intCast(config.qwen35_linear_key_head_dim);
    const value_head_dim: usize = @intCast(config.qwen35_linear_value_head_dim);
    const key_dim = key_heads * key_head_dim;
    const value_dim = value_heads * value_head_dim;
    const conv_dim = key_dim * 2 + value_dim;
    const total = physical_batch * seq_len;
    if (total == 0) return error.InvalidSequenceLength;
    if (value_heads % key_heads != 0) return error.InvalidQwen35LinearAttentionConfig;

    const mixed_w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.in_proj_qkv.weight", .{layer}) catch return error.NameTooLong;
    const mixed_w = try getModelWeight(cb, config, mixed_w_name);
    defer cb.free(mixed_w);
    const z_w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.in_proj_z.weight", .{layer}) catch return error.NameTooLong;
    const z_w = try getModelWeight(cb, config, z_w_name);
    defer cb.free(z_w);
    const b_w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.in_proj_b.weight", .{layer}) catch return error.NameTooLong;
    const b_w = try getModelWeight(cb, config, b_w_name);
    defer cb.free(b_w);
    const a_w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.in_proj_a.weight", .{layer}) catch return error.NameTooLong;
    const a_w = try getModelWeight(cb, config, a_w_name);
    defer cb.free(a_w);
    const fused_projections: ?[4]CT = if (comptime @import("build_options").enable_cuda)
        try @import("../ops/cuda/cuda_compute.zig").CudaCompute.lightOnInputProjections(cb, input, .{ mixed_w, z_w, b_w, a_w }, total, hidden_size, conv_dim, value_dim, value_heads)
    else
        null;
    defer if (fused_projections) |projections| for (projections) |projection| cb.free(projection);
    const mixed = if (fused_projections) |projections| projections[0] else try recurrentInputProjection(cb, input, mixed_w, total, hidden_size, conv_dim, .mixed);
    defer if (fused_projections == null) cb.free(mixed);

    const z = if (fused_projections) |projections| projections[1] else try recurrentInputProjection(cb, input, z_w, total, hidden_size, value_dim, .gate);
    defer if (fused_projections == null) cb.free(z);

    const beta_proj = if (fused_projections) |projections| projections[2] else try recurrentInputProjection(cb, input, b_w, total, hidden_size, value_heads, .beta);
    defer if (fused_projections == null) cb.free(beta_proj);

    const a_proj = if (fused_projections) |projections| projections[3] else try recurrentInputProjection(cb, input, a_w, total, hidden_size, value_heads, .decay);
    defer if (fused_projections == null) cb.free(a_proj);

    if (comptime build_options.enable_metal) {
        if (packed_lengths == null and seq_len == 1 and cb.kind() == .metal) {
            const request = .{
                .mixed = mixed,
                .z = z,
                .beta = beta_proj,
                .a = a_proj,
                .key_heads = key_heads,
                .value_heads = value_heads,
                .dim = key_head_dim,
                .value_dim = value_head_dim,
                .conv_kernel = config.qwen35_linear_conv_kernel_dim,
                .seq_len = seq_len,
                .eps = config.norm_eps,
            };
            const resident_core = core: {
                if (batch == 1) {
                    if (getenvBool("ANTFLY_METAL_DISABLE_QWEN35_RECURRENT_CORE")) break :core null;
                    const dc = decode_context orelse break :core null;
                    const cache = dc.recurrent_state_cache orelse break :core null;
                    const state = cache.layerState(layer) orelse break :core null;
                    break :core try metal_compute_mod.MetalCompute.gatedDeltaLinearCore(cb, &state.device, request);
                }
                if (batch > 16 or !metal_compute_mod.MetalCompute.lightOnDirectCoreOutputEnabled(cb)) break :core null;
                var states: [16]*metal_compute_mod.MetalRecurrentState = undefined;
                for (decode_context.?.qwen35_linear_batch.?, 0..) |cache, row| {
                    const state = cache.?.layerState(layer) orelse break :core null;
                    states[row] = &state.device;
                }
                break :core try metal_compute_mod.MetalCompute.lightOnPackedCore(cb, states[0..batch], request);
            };
            if (resident_core) |core| {
                defer cb.free(core);
                const out_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.out_proj.weight", .{layer}) catch return error.NameTooLong;
                const out_weight = try getModelWeight(cb, config, out_name);
                defer cb.free(out_weight);
                return qwen35OutputProjection(cb, core, out_weight, residual, total, value_dim, hidden_size);
            }
        }
    }
    const conv_w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.conv1d.weight", .{layer}) catch return error.NameTooLong;
    const conv_w = try getModelWeight(cb, config, conv_w_name);
    defer cb.free(conv_w);
    const a_log_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.A_log", .{layer}) catch return error.NameTooLong;
    const a_log_w = try getModelWeight(cb, config, a_log_name);
    defer cb.free(a_log_w);
    const dt_bias_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.dt_bias", .{layer}) catch return error.NameTooLong;
    const dt_bias_w = try getModelWeight(cb, config, dt_bias_name);
    defer cb.free(dt_bias_w);
    const norm_w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.norm.weight", .{layer}) catch return error.NameTooLong;
    const norm_w = try getModelWeight(cb, config, norm_w_name);
    defer cb.free(norm_w);

    if (decode_context) |dc| if (dc.plain_kv != null or dc.plain_kv_batch != null) {
        // A planned step's state lives in `plain_recurrent`, never the eager cache.
        const plain = dc.plain_recurrent orelse return error.UnsupportedPlainKvAttention;
        if (packed_lengths != null or batch != 1 or total != 1 or layer >= plain.conv.len) return error.UnsupportedPlainKvAttention;
        // The step at row `p` reads slot `p % 2` (`PlainRecurrentState`).
        const parity = (dc.total_sequence_len - 1) % 2;
        const core = (try cb.gatedDeltaStep(&.{
            .mixed = mixed,
            .z = z,
            .beta = beta_proj,
            .a = a_proj,
            .conv_weight = conv_w,
            .a_log = a_log_w,
            .dt_bias = dt_bias_w,
            .norm_weight = norm_w,
            .conv_in = plain.conv[layer][parity] orelse return error.UnsupportedPlainKvAttention,
            .conv_out = plain.conv[layer][1 - parity] orelse return error.UnsupportedPlainKvAttention,
            .recurrent_in = plain.recurrent[layer][parity] orelse return error.UnsupportedPlainKvAttention,
            .recurrent_out = plain.recurrent[layer][1 - parity] orelse return error.UnsupportedPlainKvAttention,
            .rows = total,
            .key_heads = key_heads,
            .value_heads = value_heads,
            .key_head_dim = key_head_dim,
            .value_head_dim = value_head_dim,
            .kernel = config.qwen35_linear_conv_kernel_dim,
            .eps = config.norm_eps,
        })) orelse return error.UnsupportedPlainKvAttention;
        defer cb.free(core);
        const out_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.out_proj.weight", .{layer}) catch return error.NameTooLong;
        const out_weight = try getModelWeight(cb, config, out_name);
        defer cb.free(out_weight);
        return qwen35OutputProjection(cb, core, out_weight, residual, total, value_dim, hidden_size);
    };

    if (comptime build_options.enable_cuda) {
        if (packed_lengths == null and seq_len > 1 and batch > 1 and batch <= 16 and platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_BATCHED_PREFIX") and cb.kind() == .cuda and config.recurrent_device_only_state) {
            var states: [16]*@import("../ops/cuda/gated_delta.zig").State = undefined;
            var count: usize = 0;
            if (decode_context) |dc| if (dc.qwen35_linear_batch) |caches| {
                if (caches.len != batch) return error.InvalidBatchDecodeState;
                for (caches) |cache| {
                    const state = if (cache) |c| c.layerState(layer) else null;
                    if (state == null or !state.?.device_only) break;
                    states[count] = &state.?.cuda_device;
                    count += 1;
                }
            };
            if (count == batch) if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.gatedDeltaLinearCorePrefillBatch(cb, states[0..count], .{
                .mixed = mixed,
                .z = z,
                .beta = beta_proj,
                .a = a_proj,
                .conv_weight = conv_w,
                .a_log = a_log_w,
                .dt_bias = dt_bias_w,
                .norm_weight = norm_w,
                .key_heads = key_heads,
                .value_heads = value_heads,
                .dim = key_head_dim,
                .value_dim = value_head_dim,
                .conv_kernel = config.qwen35_linear_conv_kernel_dim,
                .seq_len = seq_len,
                .device_state_admitted = true,
                .eps = config.norm_eps,
            })) |core| {
                defer cb.free(core);
                const out_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.out_proj.weight", .{layer}) catch return error.NameTooLong;
                const out_weight = try getModelWeight(cb, config, out_name);
                defer cb.free(out_weight);
                return qwen35OutputProjection(cb, core, out_weight, residual, total, value_dim, hidden_size);
            };
        }
    }
    if (comptime build_options.enable_cuda) {
        if (packed_lengths == null and seq_len == 1 and batch > 1 and batch <= 64 and cb.kind() == .cuda and config.recurrent_device_only_state) {
            var states: [64]*@import("../ops/cuda/gated_delta.zig").State = undefined;
            var count: usize = 0;
            if (decode_context) |dc| if (dc.qwen35_linear_batch) |caches| {
                if (caches.len != batch) return error.InvalidBatchDecodeState;
                for (caches) |cache| {
                    const state = if (cache) |c| c.layerState(layer) else null;
                    if (state == null or !state.?.device_only) break;
                    states[count] = &state.?.cuda_device;
                    count += 1;
                }
            };
            if (count == batch) if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.gatedDeltaLinearCoreBatch(cb, states[0..count], .{
                .mixed = mixed,
                .z = z,
                .beta = beta_proj,
                .a = a_proj,
                .conv_weight = conv_w,
                .a_log = a_log_w,
                .dt_bias = dt_bias_w,
                .norm_weight = norm_w,
                .key_heads = key_heads,
                .value_heads = value_heads,
                .dim = key_head_dim,
                .value_dim = value_head_dim,
                .conv_kernel = config.qwen35_linear_conv_kernel_dim,
                .eps = config.norm_eps,
            })) |core| {
                defer cb.free(core);
                const out_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.out_proj.weight", .{layer}) catch return error.NameTooLong;
                const out_weight = try getModelWeight(cb, config, out_name);
                defer cb.free(out_weight);
                return qwen35OutputProjection(cb, core, out_weight, residual, total, value_dim, hidden_size);
            };
        }
    }
    if (packed_lengths) |lengths| {
        const core = try qwen35PackedProjectedCore(cb, allocator, config, mixed, z, beta_proj, a_proj, conv_w, a_log_w, dt_bias_w, norm_w, decode_context.?, layer, lengths);
        defer cb.free(core);
        const out_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.out_proj.weight", .{layer}) catch return error.NameTooLong;
        const out_weight = try getModelWeight(cb, config, out_name);
        defer cb.free(out_weight);
        return qwen35OutputProjection(cb, core, out_weight, residual, total, value_dim, hidden_size);
    }
    if (packed_lengths == null and batch == 1) {
        const state = if (decode_context) |dc| if (dc.recurrent_state_cache) |cache| cache.layerState(layer) else null else null;
        const core = try qwen35ProjectedCore(cb, allocator, config, mixed, z, beta_proj, a_proj, conv_w, a_log_w, dt_bias_w, norm_w, state, seq_len, null);
        defer cb.free(core);
        const out_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.out_proj.weight", .{layer}) catch return error.NameTooLong;
        const out_weight = try getModelWeight(cb, config, out_name);
        defer cb.free(out_weight);
        return qwen35OutputProjection(cb, core, out_weight, residual, total, value_dim, hidden_size);
    }
    // Batch the weight-heavy projections; each page keeps its own DeltaNet
    // history. Device row slices and core assembly never read state to the host.
    var assembled: ?CT = null;
    defer if (assembled) |tensor| cb.free(tensor);
    const cores = try allocator.alloc(CT, batch);
    defer allocator.free(cores);
    var core_count: usize = 0;
    defer for (cores[0..core_count]) |core| cb.free(core);
    const parallel_cores = if (comptime build_options.enable_metal)
        if (seq_len == 1 and key_head_dim == 128 and value_head_dim == 128 and config.qwen35_linear_conv_kernel_dim == 4 and config.norm_eps == 1e-6)
            try metal_compute_mod.MetalCompute.beginQwen35LinearBatch(cb, batch)
        else
            false
    else
        false;
    // A single destination lets each independent core write its final row
    // directly. The old concatenation grows and copies every earlier row once
    // per newcomer, opening a blit encoder at each join.
    if (comptime build_options.enable_metal) {
        if (parallel_cores and metal_compute_mod.MetalCompute.lightOnDirectCoreOutputEnabled(cb))
            assembled = try cb.allocUninitF32Shape(&.{ @intCast(total), @intCast(value_dim) });
    }
    if (comptime build_options.enable_cuda) {
        if (cb.kind() == .cuda and config.recurrent_device_only_state and
            key_head_dim == 128 and value_head_dim == 128 and config.qwen35_linear_conv_kernel_dim == 4)
        {
            var resident_states = true;
            if (decode_context) |dc| {
                if (dc.qwen35_linear_batch) |caches| {
                    if (caches.len != batch) return error.InvalidBatchDecodeState;
                    for (caches) |cache| {
                        const state = if (cache) |value| value.layerState(layer) else null;
                        resident_states = resident_states and state != null and state.?.device_only;
                    }
                } else resident_states = false;
            } else resident_states = false;
            if (resident_states) assembled = try cb.allocUninitF32Shape(&.{ @intCast(total), @intCast(value_dim) });
        }
    }
    const direct_output = assembled != null;
    var pending_cores = parallel_cores;
    defer if (comptime build_options.enable_metal) {
        if (pending_cores) metal_compute_mod.MetalCompute.abortQwen35LinearBatch(cb);
    };
    for (0..batch) |row| {
        const state = if (decode_context) |dc| blk: {
            const cache = if (dc.qwen35_linear_batch) |caches| caches[row] else dc.recurrent_state_cache;
            break :blk if (cache) |c| c.layerState(layer) else null;
        } else null;
        const mixed_row = try cb.sliceRows2D(allocator, mixed, row * seq_len, seq_len, conv_dim);
        defer cb.free(mixed_row);
        const z_row = try cb.sliceRows2D(allocator, z, row * seq_len, seq_len, value_dim);
        defer cb.free(z_row);
        const beta_row = try cb.sliceRows2D(allocator, beta_proj, row * seq_len, seq_len, value_heads);
        defer cb.free(beta_row);
        const a_row = try cb.sliceRows2D(allocator, a_proj, row * seq_len, seq_len, value_heads);
        defer cb.free(a_row);
        const destination = if (direct_output and assembled != null)
            try cb.sliceRows2D(allocator, assembled.?, row * seq_len, seq_len, value_dim)
        else
            null;
        defer if (destination) |tensor| cb.free(tensor);
        cores[row] = try qwen35ProjectedCore(cb, allocator, config, mixed_row, z_row, beta_row, a_row, conv_w, a_log_w, dt_bias_w, norm_w, state, seq_len, destination);
        core_count += 1;
    }
    if (comptime build_options.enable_metal) {
        if (parallel_cores) {
            try metal_compute_mod.MetalCompute.endQwen35LinearBatch(cb);
            pending_cores = false;
        }
    }
    for (cores, 0..) |core, row| {
        if (direct_output and assembled != null) {
            if (cb.kind() == .cuda) continue;
            if (comptime build_options.enable_metal) {
                // A declined device core may use the established fallback.
                // Only those rows need a copy, after all collected cores run.
                if (!metal_compute_mod.MetalCompute.debugSharesStorage(cb, core, assembled.?)) {
                    if (!try cb.copyRows2D(allocator, assembled.?, row * seq_len, core, 0, seq_len, value_dim))
                        return error.UnsupportedTensorType;
                }
            }
            continue;
        }
        if (assembled) |previous| {
            const joined = try cb.concatRows2D(allocator, previous, core, row * seq_len, seq_len, value_dim);
            cb.free(previous);
            assembled = joined;
        } else assembled = try cb.sliceRows2D(allocator, core, 0, seq_len, value_dim);
    }
    const out_w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.linear_attn.out_proj.weight", .{layer}) catch return error.NameTooLong;
    const out_w = try getModelWeight(cb, config, out_w_name);
    defer cb.free(out_w);
    return qwen35OutputProjection(cb, assembled.?, out_w, residual, total, value_dim, hidden_size);
}

// Dense projections already span the complete packed tensor. Warm adjacent
// decode rows can use one existing packed core workspace instead of allocating
// conv/gates/core/output tensors for every page at every layer.
fn qwen35PackedProjectedCore(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    mixed: CT,
    z: CT,
    beta: CT,
    a_proj: CT,
    conv_w: CT,
    a_log: CT,
    dt_bias: CT,
    norm_w: CT,
    context: *const DecodeContext,
    layer: usize,
    lengths: []const usize,
) !CT {
    const total = try packedQueryRowCount(lengths);
    const key_heads: usize = config.qwen35_linear_num_key_heads;
    const value_heads: usize = config.qwen35_linear_num_value_heads;
    const key_dim: usize = config.qwen35_linear_key_head_dim;
    const value_head_dim: usize = config.qwen35_linear_value_head_dim;
    const channels = 2 * key_heads * key_dim + value_heads * value_head_dim;
    const width = value_heads * value_head_dim;
    const caches = context.qwen35_linear_batch orelse return error.InvalidPackedQueryShape;
    if (comptime build_options.enable_cuda) {
        const CudaCompute = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
        const verified: ?*CudaCompute.VerifiedPair = if (context.verified_greedy_transaction) |ptr| @ptrCast(@alignCast(ptr)) else null;
        if (config.recurrent_device_only_state and CudaCompute.lightOnRaggedCoreEnabled(cb)) ragged: {
            if (caches.len != lengths.len) return error.InvalidPackedQueryShape;
            var states: [max_packed_qwen_items]*@import("../ops/cuda/gated_delta.zig").State = undefined;
            for (caches, 0..) |cache, index| {
                const state = (cache orelse return error.InvalidPackedQueryShape).layerState(layer) orelse return error.InvalidPackedQueryShape;
                if (!state.device_only) break :ragged;
                states[index] = &state.cuda_device;
            }
            if (try CudaCompute.gatedDeltaLinearCoreRaggedBatch(cb, states[0..lengths.len], lengths, .{
                .device_state_admitted = true,
                .verified_transaction = verified,
                .mixed = mixed,
                .z = z,
                .beta = beta,
                .a = a_proj,
                .conv_weight = conv_w,
                .a_log = a_log,
                .dt_bias = dt_bias,
                .norm_weight = norm_w,
                .key_heads = key_heads,
                .value_heads = value_heads,
                .dim = key_dim,
                .value_dim = value_head_dim,
                .conv_kernel = config.qwen35_linear_conv_kernel_dim,
                .eps = config.norm_eps,
            })) |core| {
                // Count independent page bindings; query rows have a separate
                // CUDA counter because prefixes contribute more than one row.
                if (context.packed_recurrent_groups) |counter| counter.* += 1;
                if (context.packed_recurrent_rows) |counter| counter.* += lengths.len;
                return core;
            }
        }
    }
    if (context.verified_greedy_transaction != null) return error.InvalidExecutionPlan;
    const output = (try cb.allocUninitF32Shape(&.{ @intCast(total), @intCast(width) })) orelse return error.UnsupportedTensorType;
    errdefer cb.free(output);
    var index: usize = 0;
    var offset: usize = 0;
    while (index < lengths.len) {
        if (comptime build_options.enable_metal) {
            if (lengths[index] == 1 and key_dim == 128 and value_head_dim == 128 and key_heads == 16 and
                (value_heads == 16 or value_heads == 32) and config.qwen35_linear_conv_kernel_dim == 4 and config.norm_eps == 1e-6)
            grouped: {
                var count: usize = 1;
                while (count < metal_compute_mod.MetalCompute.lightOnRecurrentGroupRows(cb) and index + count < lengths.len and lengths[index + count] == 1) : (count += 1) {}
                if (count < 2) break :grouped;
                var states: [64]*metal_compute_mod.MetalRecurrentState = undefined;
                for (0..count) |row| {
                    const cache = caches[index + row] orelse break :grouped;
                    const state = cache.layerState(layer) orelse break :grouped;
                    states[row] = &state.device;
                }
                const mq = try cb.sliceRows2D(allocator, mixed, offset, count, channels);
                defer cb.free(mq);
                const zz = try cb.sliceRows2D(allocator, z, offset, count, width);
                defer cb.free(zz);
                const bb = try cb.sliceRows2D(allocator, beta, offset, count, value_heads);
                defer cb.free(bb);
                const aa = try cb.sliceRows2D(allocator, a_proj, offset, count, value_heads);
                defer cb.free(aa);
                if (try metal_compute_mod.MetalCompute.lightOnPackedCore(cb, states[0..count], .{ .mixed = mq, .z = zz, .beta = bb, .a = aa, .key_heads = key_heads, .value_heads = value_heads, .dim = key_dim, .value_dim = value_head_dim, .conv_kernel = config.qwen35_linear_conv_kernel_dim, .eps = config.norm_eps })) |core| {
                    defer cb.free(core);
                    if (!try cb.copyRows2D(allocator, output, offset, core, 0, count, width)) return error.UnsupportedTensorType;
                    if (context.packed_recurrent_groups) |counter| counter.* += 1;
                    if (context.packed_recurrent_rows) |counter| counter.* += count;
                    index += count;
                    offset += count;
                    continue;
                }
            }
        }
        if (comptime build_options.enable_cuda) {
            if (cb.kind() == .cuda and config.recurrent_device_only_state and lengths[index] == 1 and
                key_dim == 128 and value_head_dim == 128 and key_heads == 16 and
                (value_heads == 16 or value_heads == 32) and config.qwen35_linear_conv_kernel_dim == 4)
            cuda_grouped: {
                var count: usize = 1;
                while (count < 64 and index + count < lengths.len and lengths[index + count] == 1) : (count += 1) {}
                if (count < 2) break :cuda_grouped;
                var states: [64]*@import("../ops/cuda/gated_delta.zig").State = undefined;
                for (0..count) |row| {
                    const cache = caches[index + row] orelse break :cuda_grouped;
                    const state = cache.layerState(layer) orelse break :cuda_grouped;
                    if (!state.device_only) break :cuda_grouped;
                    states[row] = &state.cuda_device;
                }
                const mq = try cb.sliceRows2D(allocator, mixed, offset, count, channels);
                defer cb.free(mq);
                const zz = try cb.sliceRows2D(allocator, z, offset, count, width);
                defer cb.free(zz);
                const bb = try cb.sliceRows2D(allocator, beta, offset, count, value_heads);
                defer cb.free(bb);
                const aa = try cb.sliceRows2D(allocator, a_proj, offset, count, value_heads);
                defer cb.free(aa);
                if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.gatedDeltaLinearCoreBatch(cb, states[0..count], .{
                    .mixed = mq,
                    .z = zz,
                    .beta = bb,
                    .a = aa,
                    .conv_weight = conv_w,
                    .a_log = a_log,
                    .dt_bias = dt_bias,
                    .norm_weight = norm_w,
                    .key_heads = key_heads,
                    .value_heads = value_heads,
                    .dim = key_dim,
                    .value_dim = value_head_dim,
                    .conv_kernel = config.qwen35_linear_conv_kernel_dim,
                    .eps = config.norm_eps,
                })) |core| {
                    defer cb.free(core);
                    if (!try cb.copyRows2D(allocator, output, offset, core, 0, count, width)) return error.UnsupportedTensorType;
                    if (context.packed_recurrent_groups) |counter| counter.* += 1;
                    if (context.packed_recurrent_rows) |counter| counter.* += count;
                    index += count;
                    offset += count;
                    continue;
                }
            }
        }
        const len = lengths[index];
        const mq = try cb.sliceRows2D(allocator, mixed, offset, len, channels);
        defer cb.free(mq);
        const zz = try cb.sliceRows2D(allocator, z, offset, len, width);
        defer cb.free(zz);
        const bb = try cb.sliceRows2D(allocator, beta, offset, len, value_heads);
        defer cb.free(bb);
        const aa = try cb.sliceRows2D(allocator, a_proj, offset, len, value_heads);
        defer cb.free(aa);
        const cache = caches[index] orelse return error.InvalidPackedQueryShape;
        const core = try qwen35ProjectedCore(cb, allocator, config, mq, zz, bb, aa, conv_w, a_log, dt_bias, norm_w, cache.layerState(layer), len, null);
        defer cb.free(core);
        if (!try cb.copyRows2D(allocator, output, offset, core, 0, len, width)) return error.UnsupportedTensorType;
        index += 1;
        offset += len;
    }
    return output;
}

fn qwen35ProjectedCore(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    mixed: CT,
    z: CT,
    beta_proj: CT,
    a_proj: CT,
    conv_w: CT,
    a_log_w: CT,
    dt_bias_w: CT,
    norm_w: CT,
    maybe_state: ?*RecurrentLayerState,
    seq_len: usize,
    destination: ?CT,
) !CT {
    const key_heads: usize = @intCast(config.qwen35_linear_num_key_heads);
    const value_heads: usize = @intCast(config.qwen35_linear_num_value_heads);
    const key_head_dim: usize = @intCast(config.qwen35_linear_key_head_dim);
    const value_head_dim: usize = @intCast(config.qwen35_linear_value_head_dim);
    const value_dim = value_heads * value_head_dim;
    const conv_dim = key_heads * key_head_dim * 2 + value_dim;
    const conv_kernel: usize = @intCast(config.qwen35_linear_conv_kernel_dim);
    const total = seq_len;
    // Full-prefix graph execution owns zero state for this invocation. Keep
    // the complete F32 recurrent core behind its semantic operation, so
    // capture cannot specialize host arithmetic on dummy tensor values.
    if (maybe_state == null) {
        if (try cb.depthwiseGatedDelta(&.{
            .mixed = mixed,
            .z = z,
            .beta = beta_proj,
            .a = a_proj,
            .conv_weight = conv_w,
            .a_log = a_log_w,
            .dt_bias = dt_bias_w,
            .norm_weight = norm_w,
            .geometry = .{ .rows = @intCast(total), .key_heads = @intCast(key_heads), .value_heads = @intCast(value_heads), .key_dim = @intCast(key_head_dim), .value_dim = @intCast(value_head_dim) },
            .kernel = @intCast(conv_kernel),
            .eps = config.norm_eps,
        })) |core| return core;
    }
    if (comptime build_options.enable_cuda) {
        if (cb.kind() == .cuda and (config.recurrent_device_only_state or
            (maybe_state != null and (maybe_state.?.cuda_device.initialized or maybe_state.?.cuda_device.failed))))
        {
            // Session.run, comparison tools and other full-prefix forwards
            // have no decode cache. Give that invocation a fresh device owner;
            // unlike cached histories it has no caller-owned persistent lease.
            var temporary_state: RecurrentLayerState = undefined;
            const state = maybe_state orelse state: {
                temporary_state = .{ .device_only = true };
                break :state &temporary_state;
            };
            defer if (maybe_state == null) {
                if (cb.call_context) |active| {
                    temporary_state.deinitWithCleanup(allocator, active.cleanup) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
                } else temporary_state.deinit(allocator);
            };
            if (state.initialized and !state.cuda_device.initialized) return error.CudaRecurrentStateMigrationUnavailable;
            if (try @import("../ops/cuda/cuda_compute.zig").CudaCompute.gatedDeltaLinearCore(cb, &state.cuda_device, .{
                .temporary_state = maybe_state == null,
                .device_state_admitted = maybe_state != null and state.device_only,
                .destination = destination,
                .mixed = mixed,
                .z = z,
                .beta = beta_proj,
                .a = a_proj,
                .conv_weight = conv_w,
                .a_log = a_log_w,
                .dt_bias = dt_bias_w,
                .norm_weight = norm_w,
                .seq_len = seq_len,
                .key_heads = key_heads,
                .value_heads = value_heads,
                .dim = key_head_dim,
                .value_dim = value_head_dim,
                .conv_kernel = conv_kernel,
                .eps = config.norm_eps,
            })) |core| return core;
        }
    }
    if (comptime build_options.enable_metal) {
        if (cb.kind() == .metal and !getenvBool("ANTFLY_METAL_DISABLE_QWEN35_RECURRENT_CORE")) {
            if (maybe_state) |state| {
                if (try metal_compute_mod.MetalCompute.gatedDeltaLinearCore(cb, &state.device, .{
                    .destination = destination,
                    .mixed = mixed,
                    .z = z,
                    .beta = beta_proj,
                    .a = a_proj,
                    .conv_weight = conv_w,
                    .a_log = a_log_w,
                    .dt_bias = dt_bias_w,
                    .norm_weight = norm_w,
                    .seq_len = seq_len,
                    .key_heads = key_heads,
                    .value_heads = value_heads,
                    .dim = key_head_dim,
                    .value_dim = value_head_dim,
                    .conv_kernel = conv_kernel,
                    .eps = config.norm_eps,
                })) |core| {
                    return core;
                }
            }
        }
    }

    // A resident page has no host matrices to fall back to. Never restart its
    // history from zero, or allocate unadmitted host state after a GPU decline.
    if (config.recurrent_device_only_state or
        (maybe_state != null and maybe_state.?.device_only))
    {
        if (getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
            std.debug.print("LIGHTONOCR3 recurrent_core_declined backend={s} direct_metal={} state={} rows={d} key_dim={d} value_dim={d} conv_kernel={d} eps={e}\n", .{ @tagName(cb.kind()), cb.isDirect(.metal), maybe_state != null, seq_len, key_head_dim, value_head_dim, conv_kernel, config.norm_eps });
        return error.ResidentImageOperationUnavailable;
    }

    // Decode rows are small: collect the four projection results on-device
    // and read them in one transfer. Prefill keeps separate dense host views
    // so the convolution can stream contiguous rows without an unpack copy.
    const packed_host: ?[]f32 = if (cb.kind() == .metal and total == 1) blk: {
        const qkv_z = try cb.concat(mixed, z, total, conv_dim, value_dim);
        defer cb.free(qkv_z);
        const ba = try cb.concat(beta_proj, a_proj, total, value_heads, value_heads);
        defer cb.free(ba);
        const combined = try cb.concat(qkv_z, ba, total, conv_dim + value_dim, value_heads * 2);
        defer cb.free(combined);
        break :blk try cb.toFloat32(combined, allocator);
    } else null;
    defer if (packed_host) |data| allocator.free(data);
    // Long native prefixes can consume Q/K/V as each head filters them.
    // The persistent convolution history keeps its checkpoint channel order.
    const stream_heads = cb.kind() == .native and @import("builtin").os.tag == .linux and
        @import("builtin").cpu.arch == .aarch64 and seq_len >= 64 and key_heads != 0 and key_heads == value_heads and
        key_head_dim == 128 and value_head_dim == 128 and conv_kernel == 4;
    const borrowed_mixed = if (stream_heads) try cb.hostFloat32Read(mixed) else null;
    const borrowed_gate = if (stream_heads) try cb.hostFloat32Read(z) else null;
    const mixed_host = if (packed_host) |data| data[0..conv_dim] else borrowed_mixed orelse try cb.toFloat32(mixed, allocator);
    defer if (packed_host == null and borrowed_mixed == null) allocator.free(mixed_host);
    const z_host = if (packed_host) |data| data[conv_dim..][0..value_dim] else borrowed_gate orelse try cb.toFloat32(z, allocator);
    defer if (packed_host == null and borrowed_gate == null) allocator.free(z_host);
    const beta_host = if (packed_host) |data| data[conv_dim + value_dim ..][0..value_heads] else try cb.toFloat32(beta_proj, allocator);
    defer if (packed_host == null) allocator.free(beta_host);
    const a_host = if (packed_host) |data| data[conv_dim + value_dim + value_heads ..][0..value_heads] else try cb.toFloat32(a_proj, allocator);
    defer if (packed_host == null) allocator.free(a_host);
    const conv_weight = try cb.toFloat32(conv_w, allocator);
    defer allocator.free(conv_weight);
    const a_log = try cb.toFloat32(a_log_w, allocator);
    defer allocator.free(a_log);
    const dt_bias = try cb.toFloat32(dt_bias_w, allocator);
    defer allocator.free(dt_bias);
    // DeltaNet's gated RMSNorm has an ordinary scale initialized to one.
    // Only Qwen3.5's decoder RMSNorms use the (1 + weight) convention.
    const norm_weight = try cb.toFloat32(norm_w, allocator);
    defer allocator.free(norm_weight);

    const core_shape = [_]i32{ @intCast(total), @intCast(value_dim) };
    if (stream_heads) {
        if (try cb.allocUninitF32Shape(&core_shape)) |result| {
            errdefer cb.free(result);
            if (try cb.hostFloat32Write(result)) |target| {
                const history = if (maybe_state) |state| state.conv else null;
                const initialized = if (maybe_state) |state| state.initialized else false;
                if (conv_weight.len < conv_dim * 4 or z_host.len != total * value_dim or norm_weight.len < 128 or
                    (history != null and history.?.len != conv_dim * 4)) return error.InvalidTensorShape;
                try qwen35RecurrentGatedDeltaRuleHost(
                    cb.getIo(),
                    mixed_host,
                    beta_host,
                    a_host,
                    a_log,
                    dt_bias,
                    if (maybe_state) |state| state.recurrent else null,
                    initialized,
                    target,
                    seq_len,
                    key_heads,
                    value_heads,
                    128,
                    128,
                    .{
                        .weights = conv_weight,
                        .prior = if (initialized) history else null,
                        .gate = z_host,
                        .norm_weight = norm_weight,
                        .eps = config.norm_eps,
                    },
                );
                if (history) |h| updateConvHistory(mixed_host, h, initialized, seq_len, conv_dim, 4);
                if (maybe_state) |state| state.initialized = true;
                return result;
            }
            cb.free(result);
        }
    }

    const conv_out = try allocator.alloc(f32, total * conv_dim);
    defer allocator.free(conv_out);
    try qwen35CausalDepthwiseConv1d(
        mixed_host,
        conv_weight,
        if (maybe_state) |state| state.conv else null,
        if (maybe_state) |state| state.initialized else false,
        conv_out,
        seq_len,
        conv_dim,
        conv_kernel,
    );

    const recurrent_state = if (maybe_state) |state| state.recurrent else null;
    const recurrent_initialized = if (maybe_state) |state| state.initialized else false;
    const core = try allocator.alloc(f32, total * value_dim);
    defer allocator.free(core);
    try qwen35RecurrentGatedDeltaRuleHost(
        if (cb.kind() == .native) cb.getIo() else null,
        conv_out,
        beta_host,
        a_host,
        a_log,
        dt_bias,
        recurrent_state,
        recurrent_initialized,
        core,
        seq_len,
        key_heads,
        value_heads,
        key_head_dim,
        value_head_dim,
        null,
    );

    if (maybe_state) |state| state.initialized = true;

    qwen35RmsNormGatedHost(core, z_host, norm_weight, config.norm_eps, total, value_heads, value_head_dim);
    // Resume on the device after the host recurrence. A host carrier here
    // selects a synchronous host-I/O linear and pulls its output back again.
    const core_ct = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(core, &core_shape));
    return core_ct;
}

/// `ops.GatedDeltaStepRequest` over host slices, as the host decode path
/// computes it: causal conv with SiLU from the carried history, the gated
/// delta recurrence on the carried state, then the gated RMS norm. Both
/// states are updated in place; zero states are a fresh sequence.
pub fn gatedDeltaStepHost(
    mixed: []const f32,
    z: []const f32,
    beta: []const f32,
    a: []const f32,
    conv_weight: []const f32,
    a_log: []const f32,
    dt_bias: []const f32,
    norm_weight: []const f32,
    conv_state: []f32,
    recurrent_state: []f32,
    output: []f32,
    rows: usize,
    key_heads: usize,
    value_heads: usize,
    key_head_dim: usize,
    value_head_dim: usize,
    kernel: usize,
    eps: f32,
    head_map: ops.GatedDeltaStepRequest.HeadMap,
    gate: ops.GatedDeltaStepRequest.Gate,
) !void {
    const conv_dim = key_heads * key_head_dim * 2 + value_heads * value_head_dim;
    const conv_out = try std.heap.page_allocator.alloc(f32, rows * conv_dim);
    defer std.heap.page_allocator.free(conv_out);
    try qwen35CausalDepthwiseConv1d(mixed, conv_weight, conv_state, true, conv_out, rows, conv_dim, kernel);
    try gatedDeltaRuleHost(null, conv_out, beta, a, a_log, dt_bias, recurrent_state, true, output, rows, key_heads, value_heads, key_head_dim, value_head_dim, null, head_map == .tiled);
    switch (gate) {
        .silu => qwen35RmsNormGatedHost(output, z, norm_weight, eps, rows, value_heads, value_head_dim),
        .sigmoid => for (0..rows * value_heads) |head| {
            const chunk = output[head * value_head_dim ..][0..value_head_dim];
            var sum_sq: f32 = 0;
            for (chunk) |value| sum_sq += value * value;
            const inv_rms = 1.0 / @sqrt(sum_sq / @as(f32, @floatFromInt(value_head_dim)) + eps);
            for (chunk, z[head * value_head_dim ..][0..value_head_dim], 0..) |*value, gate_value, i|
                value.* = value.* * inv_rms * norm_weight[i] * (1.0 / (1.0 + @exp(-gate_value)));
        },
    }
}

fn qwen35CausalDepthwiseConv1d(
    input: []const f32,
    weight: []const f32,
    state: ?[]f32,
    state_initialized: bool,
    output: []f32,
    seq_len: usize,
    channels: usize,
    kernel: usize,
) !void {
    if (input.len != seq_len * channels or output.len != input.len) return error.InvalidTensorShape;
    if (weight.len < channels * kernel) return error.InvalidTensorShape;
    if (state) |s| if (s.len != channels * kernel) return error.InvalidTensorShape;

    for (0..seq_len) |t| {
        for (0..channels) |c| {
            var sum: f32 = 0;
            for (0..kernel) |kk| {
                const x = if (state != null and state_initialized) blk: {
                    const combined_index = t + 1 + kk;
                    if (combined_index < kernel) {
                        break :blk state.?[c * kernel + combined_index];
                    }
                    const input_t = combined_index - kernel;
                    if (input_t >= seq_len) break :blk @as(f32, 0);
                    break :blk input[input_t * channels + c];
                } else blk: {
                    const padded_index: isize = @as(isize, @intCast(t)) + @as(isize, @intCast(kk)) + 1 - @as(isize, @intCast(kernel));
                    if (padded_index < 0 or padded_index >= @as(isize, @intCast(seq_len))) break :blk @as(f32, 0);
                    break :blk input[@as(usize, @intCast(padded_index)) * channels + c];
                };
                sum += x * weight[c * kernel + kk];
            }
            output[t * channels + c] = sum;
        }
    }
    activations.silu(output);

    if (state) |s| updateConvHistory(input, s, state_initialized, seq_len, channels, kernel);
}

fn updateConvHistory(input: []const f32, s: []f32, state_initialized: bool, seq_len: usize, channels: usize, kernel: usize) void {
    for (0..channels) |c| {
        for (0..kernel) |slot| {
            // History has one representation for every partition: the
            // last kernel samples, with zeros on the left after reset.
            const src = seq_len + slot;
            s[c * kernel + slot] = if (src < kernel)
                (if (state_initialized) s[c * kernel + src] else 0)
            else
                input[(src - kernel) * channels + c];
        }
    }
}

fn qwen35RecurrentGatedDeltaRuleHost(
    io: ?std.Io,
    input: []const f32,
    beta_projection: []const f32,
    a_projection: []const f32,
    a_log: []const f32,
    dt_bias: []const f32,
    state: ?[]f32,
    state_initialized: bool,
    output: []f32,
    seq_len: usize,
    key_heads: usize,
    value_heads: usize,
    key_head_dim: usize,
    value_head_dim: usize,
    stencil: ?DeltaHeadStream.Stencil,
) !void {
    return gatedDeltaRuleHost(io, input, beta_projection, a_projection, a_log, dt_bias, state, state_initialized, output, seq_len, key_heads, value_heads, key_head_dim, value_head_dim, stencil, false);
}

/// The Gated DeltaNet recurrence over a token stream on the host. With
/// `tiled_heads` value head `h` reads key head `h % key_heads`.
fn gatedDeltaRuleHost(
    io: ?std.Io,
    input: []const f32,
    beta_projection: []const f32,
    a_projection: []const f32,
    a_log: []const f32,
    dt_bias: []const f32,
    state: ?[]f32,
    state_initialized: bool,
    output: []f32,
    seq_len: usize,
    key_heads: usize,
    value_heads: usize,
    key_head_dim: usize,
    value_head_dim: usize,
    stencil: ?DeltaHeadStream.Stencil,
    tiled_heads: bool,
) !void {
    const key_dim = key_heads * key_head_dim;
    const value_dim = value_heads * value_head_dim;
    const conv_dim = key_dim * 2 + value_dim;
    if (input.len != seq_len * conv_dim) return error.InvalidTensorShape;
    if (beta_projection.len != seq_len * value_heads or a_projection.len != beta_projection.len) return error.InvalidTensorShape;
    if (a_log.len < value_heads or dt_bias.len < value_heads) return error.InvalidTensorShape;
    if (output.len != seq_len * value_dim) return error.InvalidTensorShape;
    if (state) |s| {
        if (s.len != value_heads * key_head_dim * value_head_dim) return error.InvalidTensorShape;
        if (!state_initialized) @memset(s, 0);
    }

    var stack_state: [4096]f32 = undefined;
    var heap_state: ?[]f32 = null;
    defer if (heap_state) |buf| std.heap.page_allocator.free(buf);
    const recurrent = if (state) |s|
        s
    else blk: {
        const len = value_heads * key_head_dim * value_head_dim;
        if (len <= stack_state.len) {
            @memset(stack_state[0..len], 0);
            break :blk stack_state[0..len];
        }
        heap_state = try std.heap.page_allocator.alloc(f32, len);
        @memset(heap_state.?, 0);
        break :blk heap_state.?;
    };

    if (key_head_dim > 512) return error.UnsupportedQwen35HeadDim;
    const work = DeltaHeadStream{
        .input = input,
        .stencil = stencil,
        .beta_projection = beta_projection,
        .a_projection = a_projection,
        .a_log = a_log,
        .dt_bias = dt_bias,
        .recurrent = recurrent,
        .output = output,
        .seq_len = seq_len,
        .key_heads = key_heads,
        .value_heads = value_heads,
        .key_head_dim = key_head_dim,
        .value_head_dim = value_head_dim,
        .tiled_heads = tiled_heads,
    };
    const pool = @import("inference_linalg").pool;
    if (@import("builtin").os.tag == .linux and @import("builtin").cpu.arch == .aarch64 and
        seq_len >= 64 and key_head_dim == 128 and value_head_dim == 128)
    {
        if (io) |handle| {
            const workers = @min(value_heads, pool.cachedCpuCount(), pool.max_workers);
            if (workers > 1) {
                var ranges: [pool.max_workers]DeltaHeadStream.Range = undefined;
                var jobs: [pool.max_workers]pool.Job = undefined;
                for (0..workers) |i| {
                    ranges[i] = .{ .stream = &work, .begin = i * value_heads / workers, .end = (i + 1) * value_heads / workers };
                    jobs[i] = .{ .fn_ptr = DeltaHeadStream.Range.run, .ctx = &ranges[i] };
                }
                return pool.dispatchJobsIo(handle, jobs[0..workers]);
            }
        }
    }
    work.run(0, value_heads);
}

const DeltaHeadStream = struct {
    const Stencil = struct {
        weights: []const f32,
        prior: ?[]const f32,
        gate: []const f32,
        norm_weight: []const f32,
        eps: f32,
    };
    input: []const f32,
    stencil: ?Stencil,
    beta_projection: []const f32,
    a_projection: []const f32,
    a_log: []const f32,
    dt_bias: []const f32,
    recurrent: []f32,
    output: []f32,
    seq_len: usize,
    key_heads: usize,
    value_heads: usize,
    key_head_dim: usize,
    value_head_dim: usize,
    /// Value head `h` reads key head `h % key_heads` instead of `h / repeat`.
    tiled_heads: bool = false,

    const Range = struct {
        stream: *const DeltaHeadStream,
        begin: usize,
        end: usize,

        fn run(raw: *anyopaque) void {
            const range: *@This() = @ptrCast(@alignCast(raw));
            range.stream.run(range.begin, range.end);
        }
    };

    fn run(self: *const DeltaHeadStream, begin: usize, end: usize) void {
        if (self.stencil != null) self.runHeads(true, begin, end) else self.runHeads(false, begin, end);
    }

    fn runHeads(self: *const DeltaHeadStream, comptime fused: bool, begin: usize, end: usize) void {
        const key_dim = self.key_heads * self.key_head_dim;
        const value_dim = self.value_heads * self.value_head_dim;
        const conv_dim = key_dim * 2 + value_dim;
        const repeat = self.value_heads / self.key_heads;
        const q_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(self.key_head_dim)));
        var q_buf_stack: [512]f32 = undefined;
        var k_buf_stack: [512]f32 = undefined;
        const q_buf = q_buf_stack[0..self.key_head_dim];
        const k_buf = k_buf_stack[0..self.key_head_dim];

        // Heads are independent. Finish one head's token stream while its
        // self.recurrent matrix is hot in L1, instead of cycling through every head's
        // matrix for each token.
        for (begin..end) |vh| {
            const kh = if (self.tiled_heads) vh % self.key_heads else vh / repeat;
            const offsets = [3]usize{ kh * self.key_head_dim, key_dim + kh * self.key_head_dim, 2 * key_dim + vh * self.value_head_dim };
            const Filter = @import("../ops/gated_delta_recurrence.zig").CausalFourTap128;
            var filters: if (fused) [3]Filter else void = undefined;
            if (fused) for (&filters, offsets) |*filter, c| {
                const stencil = self.stencil.?;
                filter.init(stencil.weights[4 * c ..], if (stencil.prior) |prior| prior[4 * c ..] else null);
            };
            for (0..self.seq_len) |t| {
                const row = self.input[t * conv_dim ..][0..conv_dim];
                var values: if (fused) [3][128]f32 else void = undefined;
                if (fused) for (&filters, offsets, &values) |*filter, c, *result| {
                    filter.step(t, row[c..][0..128], result);
                };
                const q_src = if (fused) &values[0] else row[offsets[0]..][0..self.key_head_dim];
                const k_src = if (fused) &values[1] else row[offsets[1]..][0..self.key_head_dim];
                l2NormInto(q_src, q_buf);
                l2NormInto(k_src, k_buf);
                for (q_buf) |*value| value.* *= q_scale;

                const beta = 1.0 / (1.0 + @exp(-self.beta_projection[t * self.value_heads + vh]));
                const g = -@exp(self.a_log[vh]) * softplus(self.a_projection[t * self.value_heads + vh] + self.dt_bias[vh]);
                const g_exp = @exp(g);
                const state_head = self.recurrent[vh * self.key_head_dim * self.value_head_dim ..][0 .. self.key_head_dim * self.value_head_dim];
                const v_src = if (fused) &values[2] else row[offsets[2]..][0..self.value_head_dim];
                const out_dst = self.output[t * value_dim + vh * self.value_head_dim ..][0..self.value_head_dim];
                qwen35DeltaHead(state_head, k_buf, q_buf, v_src, out_dst, g_exp, beta);
                if (fused) {
                    const stencil = self.stencil.?;
                    qwen35RmsNormGatedHost(out_dst, stencil.gate[(t * self.value_heads + vh) * 128 ..][0..128], stencil.norm_weight, stencil.eps, 1, 1, 128);
                }
            }
        }
    }
};

const qwen35DeltaHead = @import("../ops/gated_delta_recurrence.zig").head;

test "four-tap gated delta head streams match materialized prefill and continuation" {
    try built_architectures.skipUnless(.gpt);
    const alloc = std.testing.allocator;
    const heads = 3;
    const dim = 128;
    const channels = 3 * heads * dim;
    const rows = 67;
    const mixed = try alloc.alloc(f32, rows * channels);
    defer alloc.free(mixed);
    const filtered = try alloc.alloc(f32, mixed.len);
    defer alloc.free(filtered);
    const gate = try alloc.alloc(f32, rows * heads * dim);
    defer alloc.free(gate);
    const expected = try alloc.alloc(f32, gate.len);
    defer alloc.free(expected);
    const actual = try alloc.alloc(f32, gate.len);
    defer alloc.free(actual);
    const state = try alloc.alloc(f32, heads * dim * dim);
    defer alloc.free(state);
    const reference = try alloc.alloc(f32, state.len);
    defer alloc.free(reference);
    var history: [4 * channels]f32 = undefined;
    var reference_history: [4 * channels]f32 = undefined;
    var weights: [4 * channels]f32 = undefined;
    var norm: [dim]f32 = undefined;
    var beta: [rows * heads]f32 = undefined;
    var a: [rows * heads]f32 = undefined;
    const log = [_]f32{ -1, 0.3, -0.1 };
    const bias = [_]f32{ -0.2, 0, 0.5 };
    var rng = std.Random.DefaultPrng.init(297);
    for ([_][]f32{ &weights, &norm, &beta, &a, gate, mixed }) |slice|
        for (slice) |*v| {
            v.* = rng.random().float(f32) - 0.5;
        };
    for ([_]usize{ 1, 67, 3, 65 }, 0..) |len, i| {
        const initialized = i != 0;
        const input = mixed[0 .. len * channels];
        const conv = filtered[0..input.len];
        const out = actual[0 .. len * heads * dim];
        const want = expected[0..out.len];
        const controls = len * heads;
        try qwen35CausalDepthwiseConv1d(input, &weights, &reference_history, initialized, conv, len, channels, 4);
        try qwen35RecurrentGatedDeltaRuleHost(null, conv, beta[0..controls], a[0..controls], &log, &bias, reference, initialized, want, len, heads, heads, dim, dim, null);
        qwen35RmsNormGatedHost(want, gate, &norm, 1e-6, len, heads, dim);
        try qwen35RecurrentGatedDeltaRuleHost(std.testing.io, input, beta[0..controls], a[0..controls], &log, &bias, state, initialized, out, len, heads, heads, dim, dim, .{ .weights = &weights, .prior = if (initialized) &history else null, .gate = gate, .norm_weight = &norm, .eps = 1e-6 });
        updateConvHistory(input, &history, initialized, len, channels, 4);
        try std.testing.expectEqualSlices(f32, want, out);
        try std.testing.expectEqualSlices(f32, reference, state);
        try std.testing.expectEqualSlices(f32, &reference_history, &history);
    }
}

test "gated delta parallel head streams preserve prefill and continuation" {
    try built_architectures.skipUnless(.gpt);
    const alloc = std.testing.allocator;
    const rows = 65;
    const heads = 3;
    const dim = 128;
    const channels = (2 + heads) * dim;
    const mixed = try alloc.alloc(f32, rows * channels);
    defer alloc.free(mixed);
    const out = try alloc.alloc(f32, rows * heads * dim);
    defer alloc.free(out);
    const expected = try alloc.alloc(f32, out.len);
    defer alloc.free(expected);
    const state = try alloc.alloc(f32, heads * dim * dim);
    defer alloc.free(state);
    const reference = try alloc.alloc(f32, state.len);
    defer alloc.free(reference);
    var random = std.Random.DefaultPrng.init(42);
    for (mixed) |*v| v.* = random.random().float(f32) - 0.5;
    var beta: [rows * heads]f32 = undefined;
    var a: [rows * heads]f32 = undefined;
    for (&beta, &a) |*b, *x| {
        b.* = random.random().float(f32);
        x.* = random.random().float(f32);
    }
    const a_log = [_]f32{ -0.7, 0.1, -0.3 };
    const bias = [_]f32{ 0.2, -0.1, 0.3 };
    for ([_]bool{ false, true }) |initialized| {
        try qwen35RecurrentGatedDeltaRuleHost(null, mixed, &beta, &a, &a_log, &bias, reference, initialized, expected, rows, 1, heads, dim, dim, null);
        try qwen35RecurrentGatedDeltaRuleHost(std.testing.io, mixed, &beta, &a, &a_log, &bias, state, initialized, out, rows, 1, heads, dim, dim, null);
        try std.testing.expectEqualSlices(f32, expected, out);
        try std.testing.expectEqualSlices(f32, reference, state);
    }
}

test "LightOnOCR3 Metal recurrent core matches CPU prefill continuation and reset without readbacks" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    const metal_runtime = @import("../backends/metal_runtime.zig");
    if (!metal_runtime.metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = @import("../ops/gpu_hosted_store.zig").WeightStore{ .allocator = a, .prefix = "", .lazy_weights = .empty };
    defer store.lazy_weights.deinit(a);
    var compute = try metal_compute_mod.MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    var state: metal_compute_mod.MetalRecurrentState = .{};
    defer state.deinit();
    var peer_state: metal_compute_mod.MetalRecurrentState = .{};
    defer peer_state.deinit();
    const seq = 6;
    const key_heads = 1;
    const value_heads = 2;
    const dim = 128;
    const channels = (2 * key_heads + value_heads) * dim;
    const value_width = value_heads * dim;
    var mixed: [seq * channels]f32 = undefined;
    var z: [seq * value_width]f32 = undefined;
    var beta: [seq * value_heads]f32 = undefined;
    var ap: [seq * value_heads]f32 = undefined;
    var conv_weight: [channels * 4]f32 = undefined;
    var norm_weight: [dim]f32 = undefined;
    const alog = [_]f32{ -0.8, 0.1 };
    const dt = [_]f32{ 0.2, -0.1 };
    for (&mixed, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.013) * 0.7;
    for (&z, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.017);
    for (&beta, &ap, 0..) |*b, *p, i| {
        b.* = @as(f32, @floatFromInt(i % 5)) * 0.2 - 0.4;
        p.* = @as(f32, @floatFromInt(i % 7)) * 0.1 - 0.3;
    }
    for (&conv_weight, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 9)) * 0.04 - 0.16;
    for (&norm_weight, 0..) |*v, i| v.* = 0.5 + @as(f32, @floatFromInt(i % 7)) * 0.1;
    var conv: [seq * channels]f32 = undefined;
    var expected: [seq * value_width]f32 = undefined;
    const recurrent = try a.alloc(f32, value_heads * dim * dim);
    defer a.free(recurrent);
    try qwen35CausalDepthwiseConv1d(&mixed, &conv_weight, null, false, &conv, seq, channels, 4);
    try qwen35RecurrentGatedDeltaRuleHost(null, &conv, &beta, &ap, &alog, &dt, recurrent, false, &expected, seq, key_heads, value_heads, dim, dim, null);
    qwen35RmsNormGatedHost(&expected, &z, &norm_weight, 1e-6, seq, value_heads, dim);
    const cw = try cb.fromFloat32(&conv_weight);
    defer cb.free(cw);
    const al = try cb.fromFloat32(&alog);
    defer cb.free(al);
    const bias = try cb.fromFloat32(&dt);
    defer cb.free(bias);
    const nw = try cb.fromFloat32(&norm_weight);
    defer cb.free(nw);
    // A prefix shorter than the convolution kernel exercises left padding.
    // Repeat from a reset state to ensure old GPU buffers cannot leak history.
    for (0..3) |round| {
        // Qualify both the separate encoders and the shared encoder against
        // the same independent CPU history, including reset and continuation.
        metal_runtime.antfly_metal_decode_runtime_set_qwen35_ocr_vector_loads(compute.provider_impl.raw_decode_runtime, @intFromBool(round != 0));
        state.reset();
        peer_state.reset();
        var offset: usize = 0;
        for ([_]usize{ 2, 1, 3 }) |count| {
            const x = try cb.fromFloat32Shape(mixed[offset * channels ..][0 .. count * channels], &.{ @intCast(count), channels });
            defer cb.free(x);
            const gate = try cb.fromFloat32Shape(z[offset * value_width ..][0 .. count * value_width], &.{ @intCast(count), value_width });
            defer cb.free(gate);
            const b = try cb.fromFloat32Shape(beta[offset * value_heads ..][0 .. count * value_heads], &.{ @intCast(count), value_heads });
            defer cb.free(b);
            const p = try cb.fromFloat32Shape(ap[offset * value_heads ..][0 .. count * value_heads], &.{ @intCast(count), value_heads });
            defer cb.free(p);
            try std.testing.expect(try cb.decoderRuntimeBeginFrame());
            errdefer cb.decoderRuntimeCancelFrame() catch {};
            // Prefill leaves large released private buffers in the frame pool.
            // Persistent history must not capture these oversized allocations.
            const check_storage = round == 0 and offset == 0 and platform.env.getenvBoolDefault("ANTFLY_METAL_BUFFER_REUSE", true);
            var oversized: [7]?*anyopaque = @splat(null);
            if (check_storage) {
                const Tensor = @import("../backends/metal_tensor.zig").MetalTensor;
                const raw_runtime: *anyopaque = @ptrCast(compute.provider_impl.raw_decode_runtime.?);
                for (&oversized) |*handle| {
                    var temporary = try Tensor.deviceAllocateFreshWithAllocator(a, raw_runtime, 4 * 1024 * 1024, .private, &.{1024 * 1024});
                    handle.* = temporary.deviceHandle();
                    temporary.deinit();
                }
                var probe = try Tensor.deviceAllocateWithAllocator(a, raw_runtime, 512, .private, &.{128});
                defer probe.deinit();
                try std.testing.expect(std.mem.indexOfScalar(?*anyopaque, &oversized, probe.deviceHandle()) != null);
            }
            const queued = round == 2 and count == 1 and try metal_compute_mod.MetalCompute.beginQwen35LinearBatch(&cb, 2);
            var pending = queued;
            defer if (pending) metal_compute_mod.MetalCompute.abortQwen35LinearBatch(&cb);
            var audit: @import("../backends/metal_tensor.zig").TransferAudit = .{};
            const outputs = blk: {
                try @import("../backends/metal_tensor.zig").beginTransferAudit(&audit);
                defer @import("../backends/metal_tensor.zig").endTransferAudit();
                const request = .{
                    .mixed = x,
                    .z = gate,
                    .beta = b,
                    .a = p,
                    .conv_weight = cw,
                    .a_log = al,
                    .dt_bias = bias,
                    .norm_weight = nw,
                    .seq_len = count,
                    .key_heads = @as(usize, key_heads),
                    .value_heads = @as(usize, value_heads),
                    .dim = @as(usize, dim),
                    .value_dim = @as(usize, dim),
                    .conv_kernel = @as(usize, 4),
                    .eps = @as(f32, 1e-6),
                };
                // The serving continuation omits all four checkpoint lookups.
                // A cold request must decline without creating a state. Compare
                // a warm call to a peer supplying the checkpoint tensors.
                const resident_request = .{
                    .mixed = x,
                    .z = gate,
                    .beta = b,
                    .a = p,
                    .seq_len = @as(usize, 1),
                    .key_heads = @as(usize, key_heads),
                    .value_heads = @as(usize, value_heads),
                    .dim = @as(usize, dim),
                    .value_dim = @as(usize, dim),
                    .conv_kernel = @as(usize, 4),
                    .eps = @as(f32, 1e-6),
                };
                if (offset == 0) {
                    try std.testing.expect((try metal_compute_mod.MetalCompute.gatedDeltaLinearCore(&cb, &state, resident_request)) == null);
                    try std.testing.expect(!state.initialized);
                }
                const first = (if (count == 1)
                    try metal_compute_mod.MetalCompute.gatedDeltaLinearCore(&cb, &state, resident_request)
                else
                    try metal_compute_mod.MetalCompute.gatedDeltaLinearCore(&cb, &state, request)) orelse return error.UnexpectedNull;
                errdefer cb.free(first);
                if (check_storage) {
                    for (state.conv) |tensor| try std.testing.expect(std.mem.indexOfScalar(?*anyopaque, &oversized, tensor.?.deviceHandle()) == null);
                    try std.testing.expect(std.mem.indexOfScalar(?*anyopaque, &oversized, state.recurrent.?.deviceHandle()) == null);
                    for (state.weights) |tensor| try std.testing.expect(std.mem.indexOfScalar(?*anyopaque, &oversized, tensor.?.deviceHandle()) == null);
                }
                const peer = (try metal_compute_mod.MetalCompute.gatedDeltaLinearCore(&cb, &peer_state, request)) orelse return error.UnexpectedNull;
                errdefer cb.free(peer);
                if (queued) {
                    try metal_compute_mod.MetalCompute.endQwen35LinearBatch(&cb);
                    pending = false;
                }
                break :blk [_]CT{ first, peer };
            };
            const output = outputs[0];
            defer for (outputs) |tensor| cb.free(tensor);
            try std.testing.expectEqual(@as(usize, 0), audit.download_calls);
            try std.testing.expect(metal_compute_mod.MetalCompute.debugHasDeviceTensor(&cb, output));
            try cb.decoderRuntimeSubmitAndWaitFrame();
            const actual = try cb.toFloat32(output, a);
            defer a.free(actual);
            for (actual, expected[offset * value_width ..][0 .. count * value_width]) |got, want| try std.testing.expectApproxEqAbs(want, got, 3e-4);
            const peer_actual = try cb.toFloat32(outputs[1], a);
            defer a.free(peer_actual);
            for (peer_actual, expected[offset * value_width ..][0 .. count * value_width]) |got, want| try std.testing.expectApproxEqAbs(want, got, 3e-4);
            offset += count;
        }
        const actual_state = try state.recurrent.?.toHostSlice();
        for (actual_state, recurrent) |got, want| try std.testing.expectApproxEqAbs(want, got, 3e-5);
        const actual_conv = try state.conv[0].?.toHostSlice();
        for (0..channels) |channel| for (0..4) |slot| try std.testing.expectEqual(mixed[(seq - 4 + slot) * channels + channel], actual_conv[channel * 4 + slot]);
    }
}

test "LightOnOCR3 SIMD recurrent update matches scalar reference with tails and cached state" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    for ([_]usize{ 1, 7, 8, 13, 128 }) |value_dim| {
        const key_dim = 5;
        const key = [_]f32{ 0.2, -0.1, 0.4, 0.3, -0.5 };
        const query = [_]f32{ -0.1, 0.3, 0.2, -0.4, 0.1 };
        const value = try allocator.alloc(f32, value_dim);
        defer allocator.free(value);
        const state = try allocator.alloc(f32, key_dim * value_dim);
        defer allocator.free(state);
        const expected_state = try allocator.alloc(f32, state.len);
        defer allocator.free(expected_state);
        const output = try allocator.alloc(f32, value_dim);
        defer allocator.free(output);
        const expected = try allocator.alloc(f32, value_dim);
        defer allocator.free(expected);
        for (state, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 23)) / 23 - 0.5;
        @memcpy(expected_state, state);
        for (value, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 11)) / 11;
        // Repeat to verify updates to the persistent state as well as output.
        for (0..3) |_| {
            const decay: f32 = 0.8;
            const beta: f32 = 0.65;
            for (expected_state) |*v| v.* *= decay;
            for (0..value_dim) |col| {
                var memory: f32 = 0;
                for (0..key_dim) |row| memory += expected_state[row * value_dim + col] * key[row];
                const delta = (value[col] - memory) * beta;
                var result: f32 = 0;
                for (0..key_dim) |row| {
                    expected_state[row * value_dim + col] += key[row] * delta;
                    result += expected_state[row * value_dim + col] * query[row];
                }
                expected[col] = result;
            }
            qwen35DeltaHead(state, &key, &query, value, output, decay, beta);
            for (output, expected) |actual, want| try std.testing.expectApproxEqAbs(want, actual, 1e-6);
            for (state, expected_state) |actual, want| try std.testing.expectApproxEqAbs(want, actual, 1e-6);
        }
    }
}

fn qwen35RmsNormGatedHost(
    data: []f32,
    gate: []const f32,
    weight: []const f32,
    eps: f32,
    rows: usize,
    heads: usize,
    head_dim: usize,
) void {
    const value_dim = heads * head_dim;
    for (0..rows) |row| {
        for (0..heads) |head| {
            const start = row * value_dim + head * head_dim;
            const chunk = data[start..][0..head_dim];
            var sum_sq: f32 = 0;
            for (chunk) |value| sum_sq += value * value;
            const inv_rms = 1.0 / @sqrt(sum_sq / @as(f32, @floatFromInt(head_dim)) + eps);
            const lanes = @import("inference_linalg").primitives.vec_len;
            const Vec = @Vector(lanes, f32);
            var idx: usize = 0;
            while (idx + lanes <= head_dim) : (idx += lanes) {
                const values: Vec = chunk[idx..][0..lanes].*;
                const scale: Vec = weight[idx..][0..lanes].*;
                const z: Vec = gate[start + idx ..][0..lanes].*;
                const silu = z / (@as(Vec, @splat(1)) + activations.expVec(-z));
                chunk[idx..][0..lanes].* = values * @as(Vec, @splat(inv_rms)) * scale * silu;
            }
            while (idx < head_dim) : (idx += 1) {
                const z = gate[start + idx];
                chunk[idx] = chunk[idx] * inv_rms * weight[idx] * (z / (1.0 + @exp(-z)));
            }
        }
    }
}

fn l2NormInto(src: []const f32, dst: []f32) void {
    var sum_sq: f32 = 0;
    for (src) |value| sum_sq += value * value;
    const inv_norm = 1.0 / @sqrt(sum_sq + 1e-6);
    for (src, dst) |s, *d| d.* = s * inv_norm;
}

fn softplus(x: f32) f32 {
    if (x > 20.0) return x;
    if (x < -20.0) return @exp(x);
    return @log(1.0 + @exp(x));
}

test "qwen3.5 causal depthwise conv updates rolling state" {
    try built_architectures.skipUnless(.gpt);
    const input = [_]f32{ 1, 2, 3 };
    const weight = [_]f32{ 1, 10 };
    var state = [_]f32{ 0, 0 };
    var output = @as([3]f32, @splat(0));
    try qwen35CausalDepthwiseConv1d(&input, &weight, &state, false, &output, 3, 1, 2);

    const expected_raw = [_]f32{ 10, 21, 32 };
    for (output, expected_raw) |got, raw| {
        const want = raw / (1.0 + @exp(-raw));
        try std.testing.expectApproxEqAbs(want, got, 1e-5);
    }
    try std.testing.expectApproxEqAbs(@as(f32, 2), state[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 3), state[1], 1e-6);

    const next = [_]f32{4};
    var next_out = [_]f32{0};
    try qwen35CausalDepthwiseConv1d(&next, &weight, &state, true, &next_out, 1, 1, 2);
    const want = @as(f32, 43) / (1.0 + @exp(-@as(f32, 43)));
    try std.testing.expectApproxEqAbs(want, next_out[0], 1e-5);
    try std.testing.expectApproxEqAbs(@as(f32, 3), state[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 4), state[1], 1e-6);
}

test "LightOnOCR3 causal convolution short initial prefixes preserve contiguous and split execution after reset" {
    try built_architectures.skipUnless(.gpt);
    const channels = 3;
    const kernel = 4;
    const count = 9;
    var input: [count * channels]f32 = undefined;
    var weight: [channels * kernel]f32 = undefined;
    for (&input, 0..) |*x, n| x.* = @as(f32, @floatFromInt(n + 1)) / 8;
    for (&weight, 0..) |*x, n| x.* = @as(f32, @floatFromInt(n % 7 + 1)) / 4;
    var reference: [count * channels]f32 = undefined;
    var reference_history: [channels * kernel]f32 = @splat(std.math.nan(f32));
    try qwen35CausalDepthwiseConv1d(&input, &weight, &reference_history, false, &reference, count, channels, kernel);
    for (1..kernel) |initial| {
        for ([_]usize{ 1, count }) |chunk| {
            for ([_]bool{ false, true }) |reset| {
                var history: [channels * kernel]f32 = @splat(std.math.nan(f32));
                var actual: [count * channels]f32 = undefined;
                if (reset) {
                    var discarded: [5 * channels]f32 = undefined;
                    try qwen35CausalDepthwiseConv1d(input[0 .. 5 * channels], &weight, &history, false, &discarded, 5, channels, kernel);
                }
                try qwen35CausalDepthwiseConv1d(input[0 .. initial * channels], &weight, &history, false, actual[0 .. initial * channels], initial, channels, kernel);
                for (0..channels) |c| for (0..kernel) |slot| {
                    const expected: f32 = if (slot < kernel - initial) 0 else input[(slot - (kernel - initial)) * channels + c];
                    try std.testing.expectEqual(expected, history[c * kernel + slot]);
                };
                var start = initial;
                while (start < count) {
                    const end: usize = @min(start + chunk, count);
                    try qwen35CausalDepthwiseConv1d(input[start * channels .. end * channels], &weight, &history, true, actual[start * channels .. end * channels], end - start, channels, kernel);
                    start = end;
                }
                for (reference, actual) |expected, got| try std.testing.expectApproxEqAbs(expected, got, 1e-6);
                try std.testing.expectEqualSlices(f32, &reference_history, &history);
            }
        }
    }
    const unit_weights = [_]f32{ 1, 1, 1, 1 };
    var history = [_]f32{ 0, 0, 0, 0 };
    var first: [1]f32 = undefined;
    var second: [1]f32 = undefined;
    try qwen35CausalDepthwiseConv1d(&.{1}, &unit_weights, &history, false, &first, 1, 1, 4);
    try qwen35CausalDepthwiseConv1d(&.{2}, &unit_weights, &history, true, &second, 1, 1, 4);
    try std.testing.expectApproxEqAbs(@as(f32, 3) / (1 + @exp(-@as(f32, 3))), second[0], 1e-6);
}

test "qwen3.5 recurrent gated delta rule updates state" {
    try built_architectures.skipUnless(.gpt);
    // conv layout per token: [q, k, v] for one key head and one value head.
    const conv_out = [_]f32{
        2, 3, 2,
        4, 5, 3,
    };
    const beta = [_]f32{ 100, 100 };
    const a_proj = [_]f32{ -100, -100 };
    const a_log = [_]f32{0};
    const dt_bias = [_]f32{0};
    var state = [_]f32{0};
    var output = @as([2]f32, @splat(0));

    try qwen35RecurrentGatedDeltaRuleHost(
        null,
        &conv_out,
        &beta,
        &a_proj,
        &a_log,
        &dt_bias,
        &state,
        false,
        &output,
        2,
        1,
        1,
        1,
        1,
        null,
    );

    try std.testing.expectApproxEqAbs(@as(f32, 2), output[0], 1e-4);
    try std.testing.expectApproxEqAbs(@as(f32, 3), output[1], 1e-4);
    try std.testing.expectApproxEqAbs(@as(f32, 3), state[0], 1e-4);
}

fn maybeDebugLayerTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    layer: usize,
    suffix: []const u8,
    tensor: CT,
) !void {
    var label_buf: [64]u8 = undefined;
    const label = std.fmt.bufPrint(&label_buf, "layer{d}_{s}", .{ layer, suffix }) catch return;
    try maybeDebugTensor(cb, allocator, label, tensor);
}

fn maybeDebugLayerTensorLastRow(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    layer: usize,
    suffix: []const u8,
    tensor: CT,
    row_dim: usize,
) !void {
    var label_buf: [64]u8 = undefined;
    const label = std.fmt.bufPrint(&label_buf, "layer{d}_{s}", .{ layer, suffix }) catch return;
    try maybeDebugTensorLastRow(cb, allocator, label, tensor, row_dim);
}

// --- Attention with optional RoPE ---

/// Whether a layer rotates its heads' leading `rope_dim` channels as one
/// rotate-half block, channel j paired with j + rope_dim / 2 (Qwen 3.5's
/// partial rotary, as its prompt keys are rotated by `partialMrope`).
/// `ComputeBackend.rope` and `ropePerItem` pair a partial rotation across a
/// head's halves instead (j with j + head_dim / 2, Gemma 4's proportional
/// layout), so these layers rotate the prefix as a head of its own.
fn rotatesHeadPrefix(config: Config, head_dim: usize, rope_dim: usize) bool {
    return config.family == .qwen3_5 and rope_dim < head_dim and config.rope_layout != .consecutive_pairs;
}

const HeadPrefixPositions = union(enum) {
    /// Every row of a batch-1 forward from one offset.
    uniform: struct { seq_len: usize, position_offset: usize },
    /// Rows of `batch` items of `max_q_len` rows, each from its own offset.
    per_item: struct { batch: usize, max_q_len: usize, lengths: []const usize, offsets: []const usize },
};

/// Rotate the first `rope_dim` channels of each of `heads` heads in
/// `rows` rows of `[rows, heads * head_dim]` and keep the rest.
fn ropeHeadPrefix(cb: *const ComputeBackend, input: CT, rows: usize, heads: usize, head_dim: usize, rope_dim: usize, theta: f32, freq_scale: f32, positions: HeadPrefixPositions) !CT {
    const head_rows = try std.math.mul(usize, rows, heads);
    const per_head = (try cb.reshape2d(input, head_rows, head_dim)) orelse return error.UnsupportedOperation;
    defer cb.free(per_head);
    const prefix = try cb.sliceLastDim(per_head, 0, rope_dim);
    defer cb.free(prefix);
    const tail = try cb.sliceLastDim(per_head, rope_dim, head_dim);
    defer cb.free(tail);
    // The rope entries take a token's heads from a `[rows, heads * width]`
    // shape; a `[rows * heads, width]` one would give each head its own row.
    const shaped = (try cb.reshape2d(prefix, rows, heads * rope_dim)) orelse return error.UnsupportedOperation;
    defer cb.free(shaped);
    const rows_rotated = switch (positions) {
        .uniform => |uniform| try cb.rope(shaped, uniform.seq_len, rope_dim, rope_dim, theta, freq_scale, uniform.position_offset, false),
        .per_item => |items| try cb.ropePerItem(shaped, items.batch, items.max_q_len, rope_dim, rope_dim, theta, freq_scale, items.lengths, items.offsets, false),
    };
    defer cb.free(rows_rotated);
    const rotated = (try cb.reshape2d(rows_rotated, head_rows, rope_dim)) orelse return error.UnsupportedOperation;
    defer cb.free(rotated);
    const joined = try cb.concat(rotated, tail, head_rows, rope_dim, head_dim - rope_dim);
    defer cb.free(joined);
    return (try cb.reshape2d(joined, rows, heads * head_dim)) orelse error.UnsupportedOperation;
}

/// `applyUniformBatchRope` in the layer's own rotary layout.
fn applyUniformBatchRopeForLayer(
    cb: *const ComputeBackend,
    config: Config,
    input: CT,
    batch: usize,
    seq_len: usize,
    heads: usize,
    head_dim: usize,
    rope_dim: usize,
    theta: f32,
    freq_scale: f32,
    position_offset: usize,
    consecutive_pairs: bool,
) !CT {
    if (!rotatesHeadPrefix(config, head_dim, rope_dim))
        return applyUniformBatchRope(cb, input, batch, seq_len, head_dim, rope_dim, theta, freq_scale, position_offset, consecutive_pairs);
    if (batch <= 1) return ropeHeadPrefix(cb, input, seq_len, heads, head_dim, rope_dim, theta, freq_scale, .{ .uniform = .{ .seq_len = seq_len, .position_offset = position_offset } });
    const allocator = std.heap.page_allocator;
    const arrays = try allocator.alloc(usize, batch * 2);
    defer allocator.free(arrays);
    @memset(arrays[0..batch], seq_len);
    @memset(arrays[batch..], position_offset);
    return ropeHeadPrefix(cb, input, try std.math.mul(usize, batch, seq_len), heads, head_dim, rope_dim, theta, freq_scale, .{ .per_item = .{ .batch = batch, .max_q_len = seq_len, .lengths = arrays[0..batch], .offsets = arrays[batch..] } });
}

fn applyUniformBatchRope(
    cb: *const ComputeBackend,
    input: CT,
    batch: usize,
    seq_len: usize,
    head_dim: usize,
    rope_dim: usize,
    theta: f32,
    freq_scale: f32,
    position_offset: usize,
    consecutive_pairs: bool,
) !CT {
    if (batch <= 1) {
        return cb.rope(input, seq_len, head_dim, rope_dim, theta, freq_scale, position_offset, consecutive_pairs);
    }

    // The scalar rope contract receives only seq_len. For a flattened
    // [batch, seq, heads * head_dim] tensor it therefore cannot distinguish
    // batch from heads and derives batch * heads chunks per position. Use the
    // explicit batch-aware contract even when every item has the same length
    // and offset so positions restart at zero for each batch row.
    const allocator = std.heap.page_allocator;
    const query_lengths = try allocator.alloc(usize, batch);
    defer allocator.free(query_lengths);
    const position_offsets = try allocator.alloc(usize, batch);
    defer allocator.free(position_offsets);
    @memset(query_lengths, seq_len);
    @memset(position_offsets, position_offset);
    return cb.ropePerItem(
        input,
        batch,
        seq_len,
        head_dim,
        rope_dim,
        theta,
        freq_scale,
        query_lengths,
        position_offsets,
        consecutive_pairs,
    );
}

pub fn applyAttention(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    batch: usize,
    seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    kv_layer_index: usize,
    skip_kv_write: bool,
    decode_context: ?*const DecodeContext,
) !CT {
    return applyAttentionWithCleanup(cb, config, Q, K, V, batch, seq_len, num_heads, num_kv_heads, head_dim, layer, kv_layer_index, skip_kv_write, decode_context, null);
}

pub fn applyAttentionWithCleanup(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    batch: usize,
    seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    kv_layer_index: usize,
    skip_kv_write: bool,
    decode_context: ?*const DecodeContext,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !CT {
    try validateDecoderForwardCleanup(cb, cleanup, decode_context);
    return applyAttentionWithSinkWithCleanup(cb, config, Q, K, V, null, batch, seq_len, num_heads, num_kv_heads, head_dim, layer, kv_layer_index, skip_kv_write, decode_context, cleanup);
}

pub fn applyPreparedAttention(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    batch: usize,
    seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    kv_layer_index: usize,
    skip_kv_write: bool,
    decode_context: ?*const DecodeContext,
) !CT {
    var attention = attentionContext(seq_len, decode_context);
    attention.layer_index = kv_layer_index;
    attention.skip_kv_write = skip_kv_write;
    setLayerAttentionWindow(&attention, config, layer, decode_context);
    if (disableSlidingAttentionDebug()) attention.sliding_window = 0;
    if (decode_context) |dc| if (dc.plain_kv) |plain| {
        // Heads already normalized and rotated (Gemma's fused head norm).
        if (batch == 1 and attention.attn_or_mask == null)
            return plain.attend(cb, kv_layer_index, Q, K, V, attention.query_sequence_len, attention.total_sequence_len, num_heads, num_kv_heads, head_dim, skip_kv_write, attention.sliding_window, dc.plain_kv_output_rows);
        return error.UnsupportedPlainKvAttention;
    };
    if (config.hasQwen35VisionArchitectureContract() and attention.sliding_window == 0) {
        if (decode_context) |dc| if (dc.packed_query_lengths) |lengths| {
            if (batch != 1 or try packedQueryRowCount(lengths) != attention.query_sequence_len) return error.InvalidPackedQueryShape;
            return runPackedQwenAttention(cb, Q, K, V, attention, .{}, lengths, num_heads, num_kv_heads, head_dim, dc, if (layer + 1 == config.num_hidden_layers) dc.packed_terminal_rows else null);
        };
    }
    if (attention.forward_kv_reuse == null and attention.mode == .dense_causal and attention.sliding_window == 0 and attention.attn_or_mask == null) {
        const gqa_started_at = monotonicNowNs();
        const result = try cb.gqaCausalAttention(Q, K, V, null, batch, attention.query_sequence_len, num_heads, num_kv_heads, head_dim);
        debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
        return result;
    }
    if (try cb.runAttention(&.{
        .q = Q,
        .k = K,
        .v = V,
        .attention = attention,
        .attention_sink = .{},
        .num_heads = num_heads,
        .num_kv_heads = num_kv_heads,
        .head_dim = head_dim,
    })) |result| {
        return result;
    }
    const gqa_started_at = monotonicNowNs();
    const result = try cb.gqaPagedAttention(Q, K, V, null, attention, batch, num_heads, num_kv_heads, head_dim);
    debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
    return result;
}

fn attentionQueryRopeScale(global_head_dim: u32, head_dim: u32) ?f32 {
    if (global_head_dim == 0) return null;
    return @sqrt(@as(f32, @floatFromInt(head_dim)));
}

fn captureSelectionQueries(
    cb: *const ComputeBackend,
    decode_context: ?*const DecodeContext,
    q_rope: CT,
    donor_layer: usize,
    consumer_layer: usize,
    num_heads: usize,
    head_dim: usize,
) !void {
    const dc = decode_context orelse return;
    const capture = dc.selection_query_capture orelse return;
    if (capture.horizon == 0 or dc.query_sequence_len == 0) return;
    const capture_started = if (capture.metrics != null) monotonicNowNs() else 0;
    defer if (capture.metrics) |metrics| {
        metrics.calls += 1;
        metrics.host_wait_ns += @intCast(monotonicNowNs() - capture_started);
    };
    const rows = @min(capture.horizon, dc.query_sequence_len);
    const start_row = dc.query_sequence_len - rows;
    const width = try std.math.mul(usize, num_heads, head_dim);
    const allocator = capture.allocator;
    const tail = try cb.sliceRows2D(allocator, q_rope, start_row, rows, width);
    defer cb.free(tail);
    const values = try cb.toFloat32(tail, allocator);
    defer allocator.free(values);
    if (values.len != rows * width) return error.UnexpectedOutputShape;
    if (capture.metrics) |metrics| metrics.bytes += values.len * @sizeOf(f32);
    const first_position = dc.total_sequence_len - dc.query_sequence_len + start_row;
    const callback_started = if (capture.metrics != null) monotonicNowNs() else 0;
    defer if (capture.metrics) |metrics| {
        metrics.callback_ns += @intCast(monotonicNowNs() - callback_started);
    };
    try capture.captureFn(capture.ctx, donor_layer, consumer_layer, first_position, num_heads, head_dim, values);
}

fn runPreparedAttentionWithSinkMetadata(
    cb: *const ComputeBackend,
    Q: CT,
    K: CT,
    V: CT,
    attention: ops.AttentionContext,
    sink_metadata: backend_contracts.AttentionSinkMetadata,
    batch: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
) !CT {
    if (attention.forward_kv_reuse == null and !sink_metadata.hasMetadata() and attention.mode == .dense_causal and
        attention.sliding_window == 0 and attention.attn_or_mask == null)
    {
        const gqa_started_at = monotonicNowNs();
        const result = try cb.gqaCausalAttention(Q, K, V, null, batch, attention.query_sequence_len, num_heads, num_kv_heads, head_dim);
        debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
        return result;
    }
    if (try cb.runAttention(&.{
        .q = Q,
        .k = K,
        .v = V,
        .attention = attention,
        .attention_sink = sink_metadata,
        .num_heads = num_heads,
        .num_kv_heads = num_kv_heads,
        .head_dim = head_dim,
    })) |result| return result;

    if (sink_metadata.hasMetadata()) {
        if (sink_metadata.per_head_tensor) |sink| {
            if (attention.mode == .dense_causal and attention.kv_batch == null and
                attention.kv_cache == null and attention.kv_manager == null and
                attention.kv_storage == null and attention.query_sequence_len == attention.kv_sequence_len and
                attention.kv_position_offset == 0)
            {
                return deepSeekV4SinkAwareAttentionFallback(
                    cb,
                    Q,
                    K,
                    V,
                    sink,
                    batch,
                    attention.query_sequence_len,
                    attention.kv_sequence_len,
                    num_heads,
                    num_kv_heads,
                    head_dim,
                    attention.sliding_window,
                );
            }
        }
        if ((cb.kind() == .native or cb.kind() == .metal) and
            (attention.kv_batch != null or attention.kv_cache != null or
                attention.kv_manager != null or attention.kv_storage != null))
        {
            const gqa_started_at = monotonicNowNs();
            const result = try cb.gqaPagedAttention(Q, K, V, null, attention, batch, num_heads, num_kv_heads, head_dim);
            debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
            return result;
        }
        return error.AttentionSinkBackendFeatureRequired;
    }
    const gqa_started_at = monotonicNowNs();
    const result = try cb.gqaPagedAttention(Q, K, V, null, attention, batch, num_heads, num_kv_heads, head_dim);
    debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
    return result;
}

// Q/K already contain each token's explicit multimodal position. Split only
// the stateful attention operation; output rows retain their packed order.
fn runPackedQwenAttention(
    cb: *const ComputeBackend,
    Q: CT,
    K: CT,
    V: CT,
    attention: ops.AttentionContext,
    sink: backend_contracts.AttentionSinkMetadata,
    lengths: []const usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    context: ?*const DecodeContext,
    terminal: ?*PackedTerminalRows,
) !CT {
    const total = try packedQueryRowCount(lengths);
    const views = attention.kv_batch orelse return error.InvalidPackedQueryShape;
    if (views.len != lengths.len or attention.query_sequence_len != total or attention.attn_or_mask != null) return error.InvalidPackedQueryShape;
    for (lengths, views) |len, view| {
        if (view.per_item_query_len != len or view.per_item_total_len == null or view.per_item_kv_len == null or
            view.per_item_kv_position_offset == null or view.per_item_mode == null) return error.InvalidPackedQueryShape;
    }
    if (context) |dc| if (dc.verified_greedy_transaction) |raw| {
        if (comptime !build_options.enable_cuda) return error.UnsupportedOperation;
        if (sink.hasMetadata() or terminal != null) return error.InvalidExecutionPlan;
        const cuda = @import("../ops/cuda/cuda_compute.zig");
        const transaction: *cuda.CudaCompute.VerifiedPair = @ptrCast(@alignCast(raw));
        return cuda.runVerifiedPairAttention(transaction.attention orelse return error.InvalidExecutionPlan, cb, Q, K, V, attention, num_heads, num_kv_heads, head_dim);
    };
    const a = std.heap.page_allocator;
    const width = num_heads * head_dim;
    const kv_width = num_kv_heads * head_dim;
    const workspace = if (sink.hasMetadata()) null else cb.decoderWorkspace();
    const assigned_output = if (workspace) |owner| try owner.packedAttentionOutput(cb, total, width) else null;
    const compact = if (comptime build_options.enable_cuda)
        assigned_output == null and terminal != null and terminal.?.narrow_attention and !sink.hasMetadata() and !attention.skip_kv_write and
            attention.forward_kv_reuse == null and attention.sliding_window == 0 and
            @import("../ops/cuda/cuda_compute.zig").supportsTerminalPagedQueries(cb, views, attention.layer_index, num_heads, num_kv_heads, head_dim)
    else
        false;
    const output_rows = if (compact) terminal.?.indices.len else total;
    if (comptime build_options.enable_cuda) if (compact) {
        try terminal.?.validate(lengths, total);
        try @import("../ops/cuda/cuda_compute.zig").validatePackedQueryOperands(Q, K, V, total, width, kv_width);
    };
    const result = assigned_output orelse if (output_rows == 0)
        try cb.sliceRows2D(a, Q, 0, 0, width)
    else
        (try cb.allocUninitF32Shape(&.{ @intCast(output_rows), @intCast(width) })) orelse return error.UnsupportedTensorType;
    errdefer cb.free(result);
    var offset: usize = 0;
    var index: usize = 0;
    var written: usize = 0;
    var evaluated: usize = 0;
    const max_cuda_packet_rows = @import("../ops/kernel_geometry.zig").cuda_paged_decode_packet_rows;
    while (index < lengths.len) {
        const view = views[index];
        const len = lengths[index];
        var count: usize = 1;
        if (len == 1 and view.per_item_mode == .paged_decode) {
            // An admitted output owns the complete cohort. Its provider
            // partitions attention by the stable physical page-table plan.
            while ((assigned_output != null or cb.kind() != .cuda or count < max_cuda_packet_rows) and index + count < lengths.len and lengths[index + count] == 1 and views[index + count].per_item_mode == .paged_decode) : (count += 1) {}
        }
        const rows = if (count > 1) count else len;
        var item = attention;
        if (count > 1) {
            // Every query is one token, so this contiguous subrange has the
            // exact [batch, 1] layout consumed by the existing batched paged
            // attention kernels. Per-page KV/position overrides stay intact.
            item.kv_batch = views[index..][0..count];
            item.kv_cache = null;
            item.kv_manager = null;
            item.mode = .paged_decode;
            item.query_sequence_len = 1;
            item.total_sequence_len = 0;
            item.kv_sequence_len = 0;
            item.kv_position_offset = 0;
            for (item.kv_batch.?) |peer| {
                item.total_sequence_len = @max(item.total_sequence_len, peer.per_item_total_len.?);
                item.kv_sequence_len = @max(item.kv_sequence_len, peer.per_item_kv_len.?);
            }
        } else {
            item.kv_batch = null;
            item.kv_cache = view.kv_cache;
            item.kv_manager = view.kv_manager;
            item.kv_storage = view.kv_storage;
            item.mode = view.per_item_mode.?;
            item.query_sequence_len = len;
            item.total_sequence_len = view.per_item_total_len.?;
            item.kv_sequence_len = view.per_item_kv_len.?;
            item.kv_position_offset = view.per_item_kv_position_offset.?;
        }
        if (comptime build_options.enable_cuda) {
            if (compact and count == 1 and view.per_item_mode != .paged_decode) {
                const wanted = written < output_rows and terminal.?.indices[written] == @as(i64, @intCast(offset + len - 1));
                const queries = PackedTerminalRows.suffixQueries(wanted, len);
                const k = try cb.sliceRows2D(a, K, offset, len, kv_width);
                defer cb.free(k);
                const v = try cb.sliceRows2D(a, V, offset, len, kv_width);
                defer cb.free(v);
                const cuda = @import("../ops/cuda/cuda_compute.zig");
                try cuda.appendTerminalPagedKv(cb, view, attention.layer_index, k, v, num_kv_heads, head_dim);
                if (queries != 0) {
                    const q = try cb.sliceRows2D(a, Q, offset + len - queries, queries, width);
                    defer cb.free(q);
                    item.skip_kv_write = true;
                    item.query_sequence_len = queries;
                    const output = try cuda.readTerminalPagedQueries(cb, q, k, v, item, num_heads, num_kv_heads, head_dim);
                    defer cb.free(output);
                    if (!try cb.copyRows2D(a, result, written, output, queries - 1, 1, width)) return error.UnsupportedTensorType;
                    written += 1;
                    evaluated += queries;
                }
                offset += len;
                index += 1;
                continue;
            }
        }
        const assigned = !compact and count > 1 and workspace != null and
            try workspace.?.packedAttentionInto(cb, Q, K, V, item, num_heads, num_kv_heads, head_dim, result, offset);
        if (!assigned) {
            if (assigned_output != null) return error.InvalidExecutionPlan;
            const q = try cb.sliceRows2D(a, Q, offset, rows, width);
            defer cb.free(q);
            const k = try cb.sliceRows2D(a, K, offset, rows, kv_width);
            defer cb.free(k);
            const v = try cb.sliceRows2D(a, V, offset, rows, kv_width);
            defer cb.free(v);
            const output = try runPreparedAttentionWithSinkMetadata(cb, q, k, v, item, sink, count, num_heads, num_kv_heads, head_dim);
            defer cb.free(output);
            if (!try cb.copyRows2D(a, result, written, output, 0, rows, width)) return error.UnsupportedTensorType;
        }
        if (count > 1) if (context) |dc| {
            if (dc.packed_attention_groups) |counter| counter.* += 1;
            if (dc.packed_attention_rows) |counter| counter.* += count;
        };
        offset += rows;
        written += rows;
        evaluated += rows;
        index += count;
    }
    if (compact) {
        if (written != output_rows) return error.InvalidPackedQueryShape;
        terminal.?.attention_rows = evaluated;
        terminal.?.attention_applied = true;
    }
    return result;
}

fn applyAttentionWithSink(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    attention_sink: ?CT,
    batch: usize,
    seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    kv_layer_index: usize,
    skip_kv_write: bool,
    decode_context: ?*const DecodeContext,
) !CT {
    return applyAttentionWithSinkWithCleanup(cb, config, Q, K, V, attention_sink, batch, seq_len, num_heads, num_kv_heads, head_dim, layer, kv_layer_index, skip_kv_write, decode_context, null);
}

fn applyAttentionWithSinkWithCleanup(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    attention_sink: ?CT,
    batch: usize,
    seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    layer: usize,
    kv_layer_index: usize,
    skip_kv_write: bool,
    decode_context: ?*const DecodeContext,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !CT {
    var attention = attentionContext(seq_len, decode_context);
    attention.layer_index = kv_layer_index;
    attention.skip_kv_write = skip_kv_write;
    setLayerAttentionWindow(&attention, config, layer, decode_context);
    if (disableSlidingAttentionDebug()) {
        attention.sliding_window = 0;
    }
    const sink_metadata: backend_contracts.AttentionSinkMetadata = if (attention_sink) |sink| .{ .per_head_tensor = sink } else .{};
    if (sink_metadata.hasMetadata()) {
        attention.attention_sink = sink_metadata;
    }
    const rope_dim: usize = config.layerRopeActiveDim(layer);
    const rope_consecutive_pairs = config.rope_layout == .consecutive_pairs;
    const rope_theta = config.layerRopeEffectiveTheta(layer);

    // Mixed batch: per-item RoPE with different position offsets.
    const is_mixed = if (decode_context) |dc| dc.isMixedBatch() else false;

    if (decode_context) |dc| if (dc.plain_kv_batch) |caches| {
        if (config.position_encoding != .rope or dc.plain_kv != null or sink_metadata.hasMetadata() or attention.attn_or_mask != null or
            caches.len != batch or attention.query_sequence_len != 1) return error.UnsupportedPlainKvAttention;
        return plainKvBatchAttention(cb, config, Q, K, V, caches, kv_layer_index, num_heads, num_kv_heads, head_dim, rope_dim, rope_theta, rope_consecutive_pairs, skip_kv_write, attention.sliding_window, cleanup);
    };

    if (config.position_encoding == .rope) {
        if (config.isQwen3Vl() or (config.isQwen35() and decode_context != null and decode_context.?.mrope_positions != null)) {
            if (!config.hasQwen3VlArchitectureContract() and !config.hasQwen35VisionArchitectureContract()) return error.InvalidQwen3VlArchitectureContract;
            if (is_mixed and !config.isQwen35()) return error.Qwen3VlMixedBatchMropeUnsupported;
            const dc = decode_context orelse return error.Qwen3VlMropePositionsRequired;
            const token_count = std.math.mul(usize, batch, attention.query_sequence_len) catch
                return error.InvalidQwen3VlMropeShape;
            if (dc.mrope_positions == null) {
                if (!dc.qwen3vl_text_only) return error.Qwen3VlMropePositionsRequired;
                const offset = positionOffset(seq_len, attention.query_sequence_len, decode_context);
                const Q_rope = if (rotatesHeadPrefix(config, head_dim, rope_dim)) try applyUniformBatchRopeForLayer(cb, config, Q, batch, attention.query_sequence_len, num_heads, head_dim, rope_dim, rope_theta, config.rope_freq_scale, offset, false) else try cb.rope(Q, attention.query_sequence_len, head_dim, rope_dim, rope_theta, config.rope_freq_scale, offset, false);
                defer freeTensorWithCleanup(cb, Q_rope, cleanup);
                const K_rope = if (rotatesHeadPrefix(config, head_dim, rope_dim)) try applyUniformBatchRopeForLayer(cb, config, K, batch, attention.query_sequence_len, num_kv_heads, head_dim, rope_dim, rope_theta, config.rope_freq_scale, offset, false) else try cb.rope(K, attention.query_sequence_len, head_dim, rope_dim, rope_theta, config.rope_freq_scale, offset, false);
                defer freeTensorWithCleanup(cb, K_rope, cleanup);
                return runPreparedAttentionWithSinkMetadata(
                    cb,
                    Q_rope,
                    K_rope,
                    V,
                    attention,
                    sink_metadata,
                    batch,
                    num_heads,
                    num_kv_heads,
                    head_dim,
                );
            }
            const positions = dc.mrope_positions.?;
            const expected_position_count = std.math.mul(usize, token_count, 3) catch
                return error.InvalidQwen3VlMropeShape;
            if (positions.len != expected_position_count) return error.InvalidQwen3VlMropeShape;
            const rope_started_at = monotonicNowNs();
            const Q_rope = (try cb.partialMrope(
                Q,
                token_count,
                num_heads,
                head_dim,
                rope_theta,
                config.rope_freq_scale,
                positions,
                config.mrope_section,
            )) orelse return error.Qwen3VlMropeBackendRequired;
            defer freeTensorWithCleanup(cb, Q_rope, cleanup);
            const K_rope = (try cb.partialMrope(
                K,
                token_count,
                num_kv_heads,
                head_dim,
                rope_theta,
                config.rope_freq_scale,
                positions,
                config.mrope_section,
            )) orelse return error.Qwen3VlMropeBackendRequired;
            defer freeTensorWithCleanup(cb, K_rope, cleanup);
            try maybeDumpGatedLayerStageStats(cb, std.heap.page_allocator, layer, "q-rope", Q_rope, num_heads * head_dim);
            try maybeDumpGatedLayerStageStats(cb, std.heap.page_allocator, layer, "k-rope", K_rope, num_kv_heads * head_dim);
            debug_timing_stats.attention_rope_nanos += @intCast(monotonicNowNs() - rope_started_at);
            try maybeDebugLayerTensorLastRow(cb, std.heap.page_allocator, layer, "q_mrope", Q_rope, num_heads * head_dim);
            try maybeDebugLayerTensorLastRow(cb, std.heap.page_allocator, layer, "k_mrope", K_rope, num_kv_heads * head_dim);
            if (dc.packed_query_lengths) |lengths| {
                if (batch != 1 or try packedQueryRowCount(lengths) != token_count) return error.InvalidPackedQueryShape;
                return runPackedQwenAttention(cb, Q_rope, K_rope, V, attention, sink_metadata, lengths, num_heads, num_kv_heads, head_dim, dc, if (layer + 1 == config.num_hidden_layers) dc.packed_terminal_rows else null);
            }
            return runPreparedAttentionWithSinkMetadata(
                cb,
                Q_rope,
                K_rope,
                V,
                attention,
                sink_metadata,
                batch,
                num_heads,
                num_kv_heads,
                head_dim,
            );
        }
        if (is_mixed) {
            // Apply RoPE per-item with per-item position offsets, then reassemble.
            const dc = decode_context.?;
            const kv_batch_views = dc.kv_batch.?;
            const max_q_len = attention.query_sequence_len;
            const rope_started_at = monotonicNowNs();
            const unscaled_q_rope = try applyPerItemRope(cb, config, Q, kv_batch_views, batch, max_q_len, num_heads * head_dim, head_dim, rope_dim, rope_theta, config.rope_freq_scale, rope_consecutive_pairs);
            defer freeTensorWithCleanup(cb, unscaled_q_rope, cleanup);
            const scaled_q_rope: ?CT = if (attentionQueryRopeScale(config.global_head_dim, head_dim)) |scale| blk: {
                if (try cb.multiplyScalar(unscaled_q_rope, scale)) |scaled| break :blk scaled;
                const scale_shape = [_]i32{1};
                const scale_ct = try cb.fromFloat32Shape(&[_]f32{scale}, &scale_shape);
                defer freeTensorWithCleanup(cb, scale_ct, cleanup);
                break :blk try cb.multiply(unscaled_q_rope, scale_ct);
            } else null;
            defer if (scaled_q_rope) |scaled| freeTensorWithCleanup(cb, scaled, cleanup);
            const Q_rope = scaled_q_rope orelse unscaled_q_rope;
            const K_rope = try applyPerItemRope(cb, config, K, kv_batch_views, batch, max_q_len, num_kv_heads * head_dim, head_dim, rope_dim, rope_theta, config.rope_freq_scale, rope_consecutive_pairs);
            defer freeTensorWithCleanup(cb, K_rope, cleanup);
            debug_timing_stats.attention_rope_nanos += @intCast(monotonicNowNs() - rope_started_at);
            try maybeDebugLayerTensorLastRow(cb, std.heap.page_allocator, layer, "q_rope", Q_rope, num_heads * head_dim);
            try maybeDebugLayerTensorLastRow(cb, std.heap.page_allocator, layer, "k_rope", K_rope, num_kv_heads * head_dim);
            try maybeDebugLayerTensor(cb, std.heap.page_allocator, layer, "q_rope", Q_rope);
            try maybeDebugLayerTensor(cb, std.heap.page_allocator, layer, "k_rope", K_rope);
            const gqa_started_at = monotonicNowNs();
            const result = try cb.gqaPagedAttention(Q_rope, K_rope, V, null, attention, batch, num_heads, num_kv_heads, head_dim);
            debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
            return result;
        }

        const position_offset = positionOffset(seq_len, attention.query_sequence_len, decode_context);
        const rope_started_at = monotonicNowNs();
        const Q_rope = if (attentionQueryRopeScale(config.global_head_dim, head_dim)) |scale| blk: {
            if (batch == 1 and !rotatesHeadPrefix(config, head_dim, rope_dim)) {
                if (try cb.ropeScaled(Q, scale, attention.query_sequence_len, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs)) |scaled_rope| break :blk scaled_rope;
            }
            const scaled = if (try cb.multiplyScalar(Q, scale)) |scaled_q|
                scaled_q
            else scaled_blk: {
                const scale_shape = [_]i32{1};
                const scale_ct = try cb.fromFloat32Shape(&[_]f32{scale}, &scale_shape);
                defer freeTensorWithCleanup(cb, scale_ct, cleanup);
                break :scaled_blk try cb.multiply(Q, scale_ct);
            };
            defer freeTensorWithCleanup(cb, scaled, cleanup);
            break :blk try applyUniformBatchRopeForLayer(cb, config, scaled, batch, attention.query_sequence_len, num_heads, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs);
        } else try applyUniformBatchRopeForLayer(cb, config, Q, batch, attention.query_sequence_len, num_heads, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs);
        defer freeTensorWithCleanup(cb, Q_rope, cleanup);
        const K_rope = try applyUniformBatchRopeForLayer(cb, config, K, batch, attention.query_sequence_len, num_kv_heads, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs);
        defer freeTensorWithCleanup(cb, K_rope, cleanup);
        debug_timing_stats.attention_rope_nanos += @intCast(monotonicNowNs() - rope_started_at);
        try maybeDumpGatedLayerStageStats(cb, std.heap.page_allocator, layer, "q-rope", Q_rope, num_heads * head_dim);
        try maybeDumpGatedLayerStageStats(cb, std.heap.page_allocator, layer, "k-rope", K_rope, num_kv_heads * head_dim);
        try maybeDebugLayerTensorLastRow(cb, std.heap.page_allocator, layer, "q_rope", Q_rope, num_heads * head_dim);
        try maybeDebugLayerTensorLastRow(cb, std.heap.page_allocator, layer, "k_rope", K_rope, num_kv_heads * head_dim);
        try maybeDebugLayerTensor(cb, std.heap.page_allocator, layer, "q_rope", Q_rope);
        try maybeDebugLayerTensor(cb, std.heap.page_allocator, layer, "k_rope", K_rope);
        if (!config.layerUsesSlidingAttention(layer))
            try captureSelectionQueries(cb, decode_context, Q_rope, kv_layer_index, layer, num_heads, head_dim);
        if (decode_context) |dc| if (dc.plain_kv) |plain| {
            if (batch == 1 and !sink_metadata.hasMetadata() and attention.attn_or_mask == null)
                return plain.attend(cb, kv_layer_index, Q_rope, K_rope, V, attention.query_sequence_len, attention.total_sequence_len, num_heads, num_kv_heads, head_dim, skip_kv_write, attention.sliding_window, dc.plain_kv_output_rows);
            return error.UnsupportedPlainKvAttention;
        };
        if (attention.forward_kv_reuse == null and !sink_metadata.hasMetadata() and attention.mode == .dense_causal and attention.sliding_window == 0 and attention.attn_or_mask == null) {
            const gqa_started_at = monotonicNowNs();
            const result = try cb.gqaCausalAttention(Q_rope, K_rope, V, null, batch, attention.query_sequence_len, num_heads, num_kv_heads, head_dim);
            debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
            return result;
        }
        if (try cb.runAttention(&.{
            .q = Q_rope,
            .k = K_rope,
            .v = V,
            .attention = attention,
            .attention_sink = sink_metadata,
            .num_heads = num_heads,
            .num_kv_heads = num_kv_heads,
            .head_dim = head_dim,
        })) |result| {
            return result;
        }
        if (sink_metadata.hasMetadata()) {
            if (sink_metadata.per_head_tensor) |sink| {
                if (attention.mode == .dense_causal and attention.kv_batch == null and attention.kv_cache == null and attention.kv_manager == null and attention.kv_storage == null and attention.query_sequence_len == attention.kv_sequence_len and attention.kv_position_offset == 0) {
                    return deepSeekV4SinkAwareAttentionFallback(cb, Q_rope, K_rope, V, sink, batch, attention.query_sequence_len, attention.kv_sequence_len, num_heads, num_kv_heads, head_dim, attention.sliding_window);
                }
            }
            if ((cb.kind() == .native or cb.kind() == .metal or cb.kind() == .metal) and (attention.kv_batch != null or attention.kv_cache != null or attention.kv_manager != null or attention.kv_storage != null)) {
                const gqa_started_at = monotonicNowNs();
                const result = try cb.gqaPagedAttention(Q_rope, K_rope, V, null, attention, batch, num_heads, num_kv_heads, head_dim);
                debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
                return result;
            }
            return error.AttentionSinkBackendFeatureRequired;
        }
        const gqa_started_at = monotonicNowNs();
        const result = try cb.gqaPagedAttention(Q_rope, K_rope, V, null, attention, batch, num_heads, num_kv_heads, head_dim);
        debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
        return result;
    }
    if (attention.forward_kv_reuse == null and !sink_metadata.hasMetadata() and attention.mode == .dense_causal and attention.sliding_window == 0 and attention.attn_or_mask == null) {
        const gqa_started_at = monotonicNowNs();
        const result = try cb.gqaCausalAttention(Q, K, V, null, batch, attention.query_sequence_len, num_heads, num_kv_heads, head_dim);
        debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
        return result;
    }
    if (try cb.runAttention(&.{
        .q = Q,
        .k = K,
        .v = V,
        .attention = attention,
        .attention_sink = sink_metadata,
        .num_heads = num_heads,
        .num_kv_heads = num_kv_heads,
        .head_dim = head_dim,
    })) |result| {
        return result;
    }
    if (sink_metadata.hasMetadata()) {
        if (sink_metadata.per_head_tensor) |sink| {
            if (attention.mode == .dense_causal and attention.kv_batch == null and attention.kv_cache == null and attention.kv_manager == null and attention.kv_storage == null and attention.query_sequence_len == attention.kv_sequence_len and attention.kv_position_offset == 0) {
                return deepSeekV4SinkAwareAttentionFallback(cb, Q, K, V, sink, batch, attention.query_sequence_len, attention.kv_sequence_len, num_heads, num_kv_heads, head_dim, attention.sliding_window);
            }
        }
        if ((cb.kind() == .native or cb.kind() == .metal or cb.kind() == .metal) and (attention.kv_batch != null or attention.kv_cache != null or attention.kv_manager != null or attention.kv_storage != null)) {
            const gqa_started_at = monotonicNowNs();
            const result = try cb.gqaPagedAttention(Q, K, V, null, attention, batch, num_heads, num_kv_heads, head_dim);
            debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
            return result;
        }
        return error.AttentionSinkBackendFeatureRequired;
    }
    const gqa_started_at = monotonicNowNs();
    const result = try cb.gqaPagedAttention(Q, K, V, null, attention, batch, num_heads, num_kv_heads, head_dim);
    debug_timing_stats.attention_gqa_nanos += @intCast(monotonicNowNs() - gqa_started_at);
    return result;
}

fn deepSeekV4SinkAwareAttentionFallback(
    cb: *const ComputeBackend,
    Q: CT,
    K: CT,
    V: CT,
    sink: CT,
    batch: usize,
    query_seq_len: usize,
    kv_seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    sliding_window: usize,
) !CT {
    const allocator = std.heap.page_allocator;
    const q_heads: usize = @intCast(num_heads);
    const kv_heads: usize = @intCast(num_kv_heads);
    const dim: usize = @intCast(head_dim);
    if (q_heads == 0 or kv_heads == 0 or dim == 0 or q_heads % kv_heads != 0) return error.DeepSeekV4TensorShapeMismatch;
    const q_width = q_heads * dim;
    const kv_width = kv_heads * dim;
    const q_data = try cb.toFloat32(Q, allocator);
    defer allocator.free(q_data);
    const k_data = try cb.toFloat32(K, allocator);
    defer allocator.free(k_data);
    const v_data = try cb.toFloat32(V, allocator);
    defer allocator.free(v_data);
    const sink_data = try cb.toFloat32(sink, allocator);
    defer allocator.free(sink_data);
    if (q_data.len != batch * query_seq_len * q_width) return error.DeepSeekV4TensorShapeMismatch;
    if (k_data.len != batch * kv_seq_len * kv_width or v_data.len != batch * kv_seq_len * kv_width) return error.DeepSeekV4TensorShapeMismatch;
    if (sink_data.len != q_heads) return error.DeepSeekV4TensorShapeMismatch;

    const out = try allocator.alloc(f32, q_data.len);
    defer allocator.free(out);
    const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(dim)));
    for (0..batch) |b| {
        const q_batch = q_data[b * query_seq_len * q_width ..][0 .. query_seq_len * q_width];
        const k_batch = k_data[b * kv_seq_len * kv_width ..][0 .. kv_seq_len * kv_width];
        const v_batch = v_data[b * kv_seq_len * kv_width ..][0 .. kv_seq_len * kv_width];
        const out_batch = out[b * query_seq_len * q_width ..][0 .. query_seq_len * q_width];
        deepSeekV4SinkAwareAttentionRows(out_batch, q_batch, k_batch, v_batch, sink_data, query_seq_len, kv_seq_len, q_heads, kv_heads, dim, sliding_window, scale);
    }
    const shape = [_]i32{ @intCast(batch * query_seq_len), @intCast(q_width) };
    return cb.fromFloat32Shape(out, &shape);
}

fn deepSeekV4SinkAwareAttentionRows(
    output: []f32,
    query: []const f32,
    key: []const f32,
    value: []const f32,
    sinks: []const f32,
    query_rows: usize,
    key_rows: usize,
    num_query_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    sliding_window: usize,
    scale: f32,
) void {
    const q_width = num_query_heads * head_dim;
    const kv_width = num_kv_heads * head_dim;
    @memset(output, 0.0);
    for (0..query_rows) |query_row| {
        const query_abs = key_rows - query_rows + query_row;
        const key_end = @min(query_abs + 1, key_rows);
        const key_start = if (sliding_window > 0 and key_end > sliding_window) key_end - sliding_window else 0;
        for (0..num_query_heads) |query_head| {
            const kv_head = query_head / (num_query_heads / num_kv_heads);
            var max_logit = sinks[query_head];
            for (key_start..key_end) |key_row| {
                const logit = deepSeekV4AttentionRowDot(query, key, query_row, key_row, query_head, kv_head, q_width, kv_width, head_dim) * scale;
                max_logit = @max(max_logit, logit);
            }
            var denom: f32 = @exp(sinks[query_head] - max_logit);
            for (key_start..key_end) |key_row| {
                const logit = deepSeekV4AttentionRowDot(query, key, query_row, key_row, query_head, kv_head, q_width, kv_width, head_dim) * scale;
                denom += @exp(logit - max_logit);
            }
            for (0..head_dim) |col| {
                var sum: f32 = 0.0;
                for (key_start..key_end) |key_row| {
                    const logit = deepSeekV4AttentionRowDot(query, key, query_row, key_row, query_head, kv_head, q_width, kv_width, head_dim) * scale;
                    const weight = @exp(logit - max_logit) / denom;
                    sum += weight * value[key_row * kv_width + kv_head * head_dim + col];
                }
                output[query_row * q_width + query_head * head_dim + col] = sum;
            }
        }
    }
}

fn deepSeekV4AttentionRowDot(
    query: []const f32,
    key: []const f32,
    query_row: usize,
    key_row: usize,
    query_head: usize,
    kv_head: usize,
    q_width: usize,
    kv_width: usize,
    head_dim: usize,
) f32 {
    var dot: f32 = 0.0;
    const q_base = query_row * q_width + query_head * head_dim;
    const k_base = key_row * kv_width + kv_head * head_dim;
    for (0..head_dim) |col| dot += query[q_base + col] * key[k_base + col];
    return dot;
}

// A causal verification suffix uses the same projection, normalization and
// FFN slots as single-token decode. Ordinary prefill still uses its own path.
fn canFuseDecodeAttention(cb: *const ComputeBackend, attention: ops.AttentionContext, batch: usize) bool {
    if (batch != 1 or attention.attn_or_mask != null) return false;
    if (attention.mode == .paged_decode and attention.query_sequence_len == 1) return true;
    if (comptime !build_options.enable_cuda) return false;
    return attention.mode == .paged_prefill and
        @import("../ops/cuda/cuda_compute.zig").CudaCompute.CausalDecodeScope.active(cb, attention.query_sequence_len);
}

pub fn applyAttentionResidual(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    residual: CT,
    batch: usize,
    seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    hidden_size: usize,
    layer: usize,
    kv_layer_index: usize,
    skip_kv_write: bool,
    out_proj_linear_slot: usize,
    pre_linear_rms_norm_slot: ?usize,
    post_linear_rms_norm_slot: ?usize,
    decode_context: ?*const DecodeContext,
) !?CT {
    return applyAttentionResidualWithCleanup(cb, config, Q, K, V, residual, batch, seq_len, num_heads, num_kv_heads, head_dim, hidden_size, layer, kv_layer_index, skip_kv_write, out_proj_linear_slot, pre_linear_rms_norm_slot, post_linear_rms_norm_slot, decode_context, null);
}

pub fn applyAttentionResidualWithCleanup(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    residual: CT,
    batch: usize,
    seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    hidden_size: usize,
    layer: usize,
    kv_layer_index: usize,
    skip_kv_write: bool,
    out_proj_linear_slot: usize,
    pre_linear_rms_norm_slot: ?usize,
    post_linear_rms_norm_slot: ?usize,
    decode_context: ?*const DecodeContext,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !?CT {
    // The fused residual path currently accepts only scalar 1-D RoPE
    // positions. Qwen3-VL must route through applyAttentionWithSink so both Q
    // and K consume the explicit three-axis position tensor.
    if (config.isQwen3Vl()) return null;
    // A row-batched plain-KV step (a speculative verify) attends each row
    // through its own cache view (`plainKvBatchAttention`); the fused path
    // reads only the decode context, whose lengths stand for one row, and
    // would attend a row to itself and write no cache rows.
    if (decode_context) |dc| if (dc.plain_kv_batch != null) return null;
    var attention = attentionContext(seq_len, decode_context);
    attention.layer_index = kv_layer_index;
    attention.skip_kv_write = skip_kv_write;
    setLayerAttentionWindow(&attention, config, layer, decode_context);
    if (disableSlidingAttentionDebug()) {
        attention.sliding_window = 0;
    }
    if (!canFuseDecodeAttention(cb, attention, batch)) return null;
    if (decode_context) |dc| {
        if (dc.isMixedBatch()) return null;
    }

    if (config.position_encoding == .rope) {
        const rope_dim: usize = config.layerRopeActiveDim(layer);
        const rope_consecutive_pairs = config.rope_layout == .consecutive_pairs;
        const rope_theta = config.layerRopeEffectiveTheta(layer);
        const position_offset = positionOffset(seq_len, attention.query_sequence_len, decode_context);
        const prefix = rotatesHeadPrefix(config, head_dim, rope_dim);
        const rope_started_at = monotonicNowNs();
        const Q_rope = if (attentionQueryRopeScale(config.global_head_dim, head_dim)) |scale| blk: {
            if (!prefix) if (try cb.ropeScaled(Q, scale, attention.query_sequence_len, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs)) |scaled_rope| break :blk scaled_rope;
            const scaled = if (try cb.multiplyScalar(Q, scale)) |scaled_q|
                scaled_q
            else scaled_blk: {
                const scale_shape = [_]i32{1};
                const scale_ct = try cb.fromFloat32Shape(&[_]f32{scale}, &scale_shape);
                defer freeTensorWithCleanup(cb, scale_ct, cleanup);
                break :scaled_blk try cb.multiply(Q, scale_ct);
            };
            defer freeTensorWithCleanup(cb, scaled, cleanup);
            break :blk if (prefix) try applyUniformBatchRopeForLayer(cb, config, scaled, batch, attention.query_sequence_len, num_heads, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs) else try cb.rope(scaled, attention.query_sequence_len, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs);
        } else if (prefix) try applyUniformBatchRopeForLayer(cb, config, Q, batch, attention.query_sequence_len, num_heads, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs) else try cb.rope(Q, attention.query_sequence_len, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs);
        defer freeTensorWithCleanup(cb, Q_rope, cleanup);
        const K_rope = if (prefix) try applyUniformBatchRopeForLayer(cb, config, K, batch, attention.query_sequence_len, num_kv_heads, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs) else try cb.rope(K, attention.query_sequence_len, head_dim, rope_dim, rope_theta, config.rope_freq_scale, position_offset, rope_consecutive_pairs);
        defer freeTensorWithCleanup(cb, K_rope, cleanup);
        debug_timing_stats.attention_rope_nanos += @intCast(monotonicNowNs() - rope_started_at);
        try maybeDumpGatedLayerStageStats(cb, std.heap.page_allocator, layer, "q-rope", Q_rope, num_heads * head_dim);
        try maybeDumpGatedLayerStageStats(cb, std.heap.page_allocator, layer, "k-rope", K_rope, num_kv_heads * head_dim);
        if (!config.layerUsesSlidingAttention(layer))
            try captureSelectionQueries(cb, decode_context, Q_rope, kv_layer_index, layer, num_heads, head_dim);
        return cb.runAttentionResidual(&.{
            .q = Q_rope,
            .k = K_rope,
            .v = V,
            .residual = residual,
            .attention = attention,
            .num_heads = num_heads,
            .num_kv_heads = num_kv_heads,
            .head_dim = head_dim,
            .linear_slot = out_proj_linear_slot,
            .pre_linear_rms_norm_slot = pre_linear_rms_norm_slot,
            .post_linear_rms_norm_slot = post_linear_rms_norm_slot,
            .hidden_size = hidden_size,
            .eps = config.norm_eps,
        });
    }

    return cb.runAttentionResidual(&.{
        .q = Q,
        .k = K,
        .v = V,
        .residual = residual,
        .attention = attention,
        .num_heads = num_heads,
        .num_kv_heads = num_kv_heads,
        .head_dim = head_dim,
        .linear_slot = out_proj_linear_slot,
        .pre_linear_rms_norm_slot = pre_linear_rms_norm_slot,
        .post_linear_rms_norm_slot = post_linear_rms_norm_slot,
        .hidden_size = hidden_size,
        .eps = config.norm_eps,
    });
}

pub fn applyPreparedAttentionResidual(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    residual: CT,
    batch: usize,
    seq_len: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    hidden_size: usize,
    layer: usize,
    kv_layer_index: usize,
    skip_kv_write: bool,
    out_proj_linear_slot: usize,
    pre_linear_rms_norm_slot: ?usize,
    post_linear_rms_norm_slot: ?usize,
    decode_context: ?*const DecodeContext,
) !?CT {
    // As `applyAttentionResidualWithCleanup`: a row-batched plain-KV step
    // attends through its rows' own cache views.
    if (decode_context) |dc| if (dc.plain_kv_batch != null) return null;
    var attention = attentionContext(seq_len, decode_context);
    attention.layer_index = kv_layer_index;
    attention.skip_kv_write = skip_kv_write;
    setLayerAttentionWindow(&attention, config, layer, decode_context);
    if (disableSlidingAttentionDebug()) {
        attention.sliding_window = 0;
    }
    if (!canFuseDecodeAttention(cb, attention, batch)) return null;
    if (decode_context) |dc| {
        if (dc.isMixedBatch()) return null;
    }

    return cb.runAttentionResidual(&.{
        .q = Q,
        .k = K,
        .v = V,
        .residual = residual,
        .attention = attention,
        .num_heads = num_heads,
        .num_kv_heads = num_kv_heads,
        .head_dim = head_dim,
        .linear_slot = out_proj_linear_slot,
        .pre_linear_rms_norm_slot = pre_linear_rms_norm_slot,
        .post_linear_rms_norm_slot = post_linear_rms_norm_slot,
        .hidden_size = hidden_size,
        .eps = config.norm_eps,
    });
}

/// Apply RoPE per-item with per-item position offsets for mixed prefill+decode batches.
/// Input tensor is [batch * max_q_len, num_heads_dim]. Each item is padded to max_q_len.
/// Returns a new tensor with RoPE applied per-item using each item's position offset.
///
/// A batched step over plain caches: each sequence's one query row is
/// rotated at that sequence's position, then attends over its own cache.
/// The rows come back in batch order.
fn plainKvBatchAttention(
    cb: *const ComputeBackend,
    config: Config,
    Q: CT,
    K: CT,
    V: CT,
    caches: []const *const PlainKvCache,
    kv_layer_index: usize,
    num_heads: u32,
    num_kv_heads: u32,
    head_dim: u32,
    rope_dim: usize,
    rope_theta: f32,
    consecutive_pairs: bool,
    skip_kv_write: bool,
    window: usize,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !CT {
    const allocator = caches[0].allocator;
    const rows = try allocator.alloc(usize, caches.len * 2);
    defer allocator.free(rows);
    const lengths = rows[0..caches.len];
    const positions = rows[caches.len..];
    @memset(lengths, 1);
    for (caches, positions) |cache, *position| position.* = cache.positions;
    const q_rotated = try cb.ropePerItem(Q, caches.len, 1, head_dim, rope_dim, rope_theta, config.rope_freq_scale, lengths, positions, consecutive_pairs);
    defer freeTensorWithCleanup(cb, q_rotated, cleanup);
    const q_scaled: ?CT = if (attentionQueryRopeScale(config.global_head_dim, head_dim)) |scale| blk: {
        if (try cb.multiplyScalar(q_rotated, scale)) |scaled| break :blk scaled;
        const scale_ct = try cb.fromFloat32Shape(&[_]f32{scale}, &.{1});
        defer freeTensorWithCleanup(cb, scale_ct, cleanup);
        break :blk try cb.multiply(q_rotated, scale_ct);
    } else null;
    defer if (q_scaled) |scaled| freeTensorWithCleanup(cb, scaled, cleanup);
    const queries = q_scaled orelse q_rotated;
    // A layer reading another's rows has none of its own to rotate.
    const keys: ?CT = if (skip_kv_write) null else try cb.ropePerItem(K, caches.len, 1, head_dim, rope_dim, rope_theta, config.rope_freq_scale, lengths, positions, consecutive_pairs);
    defer if (keys) |rotated| freeTensorWithCleanup(cb, rotated, cleanup);
    const views = try allocator.alloc(CT, caches.len * 2);
    defer allocator.free(views);
    const k_views = views[0..caches.len];
    const v_views = views[caches.len..];
    for (caches, k_views, v_views) |cache, *k_view, *v_view| {
        if (kv_layer_index >= cache.k.len or cache.positions + 1 > cache.capacity) return error.SequenceTooLong;
        k_view.* = cache.k[kv_layer_index];
        v_view.* = cache.v[kv_layer_index];
    }
    if (keys) |rotated| return cb.cacheAppendAttentionRows(allocator, queries, rotated, V, k_views, v_views, positions, num_heads, num_kv_heads, head_dim, window);
    // Each sequence reads through its own newest row.
    for (positions) |*position| position.* += 1;
    return cb.cacheAttentionRows(allocator, queries, k_views, v_views, positions, num_heads, num_kv_heads, head_dim, window);
}

fn applyPerItemRope(
    cb: *const ComputeBackend,
    config: Config,
    input: CT,
    kv_batch_views: []const DecodeContext.KvBatchView,
    batch: usize,
    max_q_len: usize,
    num_heads_dim: usize,
    head_dim: u32,
    rope_dim: usize,
    rope_theta: f32,
    rope_freq_scale: f32,
    rope_consecutive_pairs: bool,
) !CT {
    const prefix_heads: ?usize = if (rotatesHeadPrefix(config, head_dim, rope_dim)) num_heads_dim / head_dim else null;
    // Single-item fast path: delegate to the backend's rope() directly.
    if (batch == 1) {
        const item_q_len = kv_batch_views[0].per_item_query_len orelse max_q_len;
        const item_total_len = kv_batch_views[0].per_item_total_len orelse max_q_len;
        const item_offset = item_total_len - item_q_len;
        if (prefix_heads) |heads| return ropeHeadPrefix(cb, input, max_q_len, heads, head_dim, rope_dim, rope_theta, rope_freq_scale, .{ .uniform = .{ .seq_len = max_q_len, .position_offset = item_offset } });
        return cb.rope(input, max_q_len, head_dim, rope_dim, rope_theta, rope_freq_scale, item_offset, rope_consecutive_pairs);
    }

    const allocator = std.heap.page_allocator;
    const query_lengths = try allocator.alloc(usize, batch);
    defer allocator.free(query_lengths);
    const position_offsets = try allocator.alloc(usize, batch);
    defer allocator.free(position_offsets);
    for (0..batch) |b| {
        const item_q_len = kv_batch_views[b].per_item_query_len orelse max_q_len;
        const item_total_len = kv_batch_views[b].per_item_total_len orelse max_q_len;
        query_lengths[b] = item_q_len;
        position_offsets[b] = item_total_len - item_q_len;
    }
    if (prefix_heads) |heads| return ropeHeadPrefix(cb, input, try std.math.mul(usize, batch, max_q_len), heads, head_dim, rope_dim, rope_theta, rope_freq_scale, .{ .per_item = .{ .batch = batch, .max_q_len = max_q_len, .lengths = query_lengths, .offsets = position_offsets } });
    return cb.ropePerItem(input, batch, max_q_len, head_dim, rope_dim, rope_theta, rope_freq_scale, query_lengths, position_offsets, rope_consecutive_pairs);
}

/// Preserve token rows even for operands supplied by a donor cache. Rotary
/// capture and physical shape validation must see the same matrix as attention.
fn createZeroCT(cb: *const ComputeBackend, allocator: std.mem.Allocator, rows: usize, columns: usize) !CT {
    const shape = [_]i32{ std.math.cast(i32, rows) orelse return error.UnsupportedShape, std.math.cast(i32, columns) orelse return error.UnsupportedShape };
    const len = try std.math.mul(usize, rows, columns);
    if (try cb.zeroTensor(rows, columns)) |ct| return ct;
    const zeros = try allocator.alloc(f32, len);
    defer allocator.free(zeros);
    @memset(zeros, 0);
    return cb.fromFloat32Shape(zeros, &shape);
}

test "shared KV placeholder rows preserve BF16 rotary capture geometry" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var tracer = @import("../graph/tracing_compute.zig").TracingCompute.init(a);
    defer tracer.deinit();
    tracer.precision = .bf16;
    const cb = tracer.backend();
    const placeholder = try createZeroCT(&cb, a, 3, 8);
    defer cb.free(placeholder);
    const rotated = try cb.rope(placeholder, 3, 4, 4, 10000, 1, 0, false);
    defer cb.free(rotated);
    const shape = try cb.tensorShape(rotated, a);
    defer a.free(shape);
    try std.testing.expectEqualSlices(i64, &.{ 3, 8 }, shape);
}

/// Build an AttentionContext from a DecodeContext. Public for the graph
/// interpreter's ExecuteOptions.
pub fn attentionContextFromDecode(dc: *const DecodeContext) ops.AttentionContext {
    return attentionContext(dc.total_sequence_len, dc);
}

fn setLayerAttentionWindow(attention: *ops.AttentionContext, config: Config, layer: usize, decode_context: ?*const DecodeContext) void {
    attention.sliding_window = if (config.layerUsesSlidingAttention(layer)) config.sliding_window else 0;
    // Gemma 4 applies frame visibility on sliding layers. Global layers
    // retain the causal mask for every modality.
    if (attention.sliding_window == 0) {
        attention.visible_spans = null;
        if (decode_context) |context| {
            if (context.frame_visibility_on_sliding_layers) attention.attn_or_mask = null;
        }
    }
}

test "Gemma 4 frame visibility is omitted only on global layers" {
    try built_architectures.skipUnless(.gpt);
    const cfg = Config{ .family = .gemma, .gemma4_channel_protocol = true, .sliding_window = 1024, .sliding_window_pattern = 2 };
    const mask = [_]u8{ 0, 1, 0, 0 };
    var decode = DecodeContext{ .total_sequence_len = 2, .query_sequence_len = 2, .kv_sequence_len = 2, .attn_or_mask = &mask };
    var global = attentionContext(2, &decode);
    setLayerAttentionWindow(&global, cfg, 1, &decode);
    try std.testing.expectEqualSlices(u8, &mask, global.attn_or_mask.?);

    decode.frame_visibility_on_sliding_layers = true;
    setLayerAttentionWindow(&global, cfg, 1, &decode);
    try std.testing.expect(global.attn_or_mask == null);
    var sliding = attentionContext(2, &decode);
    setLayerAttentionWindow(&sliding, cfg, 0, &decode);
    try std.testing.expectEqual(@as(usize, 1024), sliding.sliding_window);
    try std.testing.expectEqualSlices(u8, &mask, sliding.attn_or_mask.?);
}

test "Gemma 4 visible spans travel to sliding layers' attention calls only" {
    try built_architectures.skipUnless(.gpt);
    const cfg = Config{ .family = .gemma, .gemma4_channel_protocol = true, .sliding_window = 1024, .sliding_window_pattern = 2 };
    const spans = [_][2]u32{ .{ 3, 9 }, .{ 12, 20 } };
    const decode = DecodeContext{ .total_sequence_len = 24, .query_sequence_len = 24, .kv_sequence_len = 24, .visible_spans = &spans };
    var sliding = attentionContext(24, &decode);
    setLayerAttentionWindow(&sliding, cfg, 0, &decode);
    try std.testing.expectEqual(@as(usize, 1024), sliding.sliding_window);
    try std.testing.expectEqualSlices([2]u32, &spans, sliding.visible_spans.?);
    var global = attentionContext(24, &decode);
    setLayerAttentionWindow(&global, cfg, 1, &decode);
    try std.testing.expectEqual(@as(usize, 0), global.sliding_window);
    try std.testing.expect(global.visible_spans == null);
}

fn attentionContext(seq_len: usize, decode_context: ?*const DecodeContext) ops.AttentionContext {
    const dc = decode_context orelse return .{
        .mode = .dense_causal,
        .total_sequence_len = seq_len,
        .query_sequence_len = seq_len,
        .kv_sequence_len = seq_len,
    };

    return .{
        .forward_kv_reuse = dc.forward_kv_reuse,
        .read_only_kv_owner = dc.read_only_kv_owner,
        .mode = switch (dc.attention_mode) {
            .full_recompute => .dense_causal,
            .paged_prefill => .paged_prefill,
            .paged_decode => .paged_decode,
        },
        .total_sequence_len = dc.total_sequence_len,
        .query_sequence_len = dc.query_sequence_len,
        .kv_sequence_len = dc.kv_sequence_len,
        .kv_position_offset = dc.kv_position_offset,
        .decoder_runtime_resident_kv_sequence_len = dc.decoder_runtime_resident_kv_sequence_len,
        .decoder_runtime_resident_kv_position_offset = dc.decoder_runtime_resident_kv_position_offset,
        .sliding_window = dc.sliding_window,
        .attn_or_mask = dc.attn_or_mask,
        .visible_spans = dc.visible_spans,
        .kv_manager = dc.kv_manager,
        .kv_storage = dc.kv_storage,
        .kv_batch = dc.kv_batch,
        .kv_cache = if (dc.kv_cache) |kv|
            .{
                .sequence_id = kv.sequence_id,
                .pool_id = kv.pool_id,
                .logical_block_count = kv.logical_block_count,
                .tail_tokens = kv.tail_tokens,
                .position_offset = kv.position_offset,
                .max_inflight_tokens = kv.max_inflight_tokens,
                .allow_swa_ring = kv.allow_swa_ring,
                .logical_blocks = kv.logical_blocks,
                .kv_storage = kv.kv_storage,
            }
        else
            null,
    };
}

fn actualQuerySeqLen(seq_len: usize, decode_context: ?*const DecodeContext) usize {
    const dc = decode_context orelse return seq_len;
    return dc.query_sequence_len;
}

pub fn positionOffset(seq_len: usize, query_seq_len: usize, decode_context: ?*const DecodeContext) usize {
    const dc = decode_context orelse return 0;
    _ = seq_len;
    const row = dc.total_sequence_len - query_seq_len;
    if (dc.position_delta == 0) return row;
    return @intCast(@as(i64, @intCast(row)) + dc.position_delta);
}

// --- Feed-forward network ---

/// Dense gated FFN using the standard mlp.gate/up/down_proj weights.
/// Used for the shared expert sublayer in Gemma 4 MoE blocks.
fn denseFeedForward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
) !CT {
    const hidden_size = config.hidden_size;
    const inter_size = config.intermediateSize(layer);
    _ = allocator;

    const gate_w = try getFFNWeight(cb, config, layer, "gate", name_buf);
    defer cb.free(gate_w);
    const up_w = try getFFNWeight(cb, config, layer, "up", name_buf);
    defer cb.free(up_w);
    const down_w = try getFFNWeight(cb, config, layer, "down", name_buf);
    defer cb.free(down_w);

    if (try cb.gatedFfnNoBias(&.{
        .input = input,
        .gate_weight = gate_w,
        .up_weight = up_w,
        .down_weight = down_w,
        .rows = total,
        .hidden_size = hidden_size,
        .intermediate_size = inter_size,
        .activation = decoderRuntimeActivationKind(config.activation),
    })) |fused| return fused;

    const gate_proj = try cb.linearNoBias(input, gate_w, total, hidden_size, inter_size);
    defer cb.free(gate_proj);
    const up_proj = try cb.linearNoBias(input, up_w, total, hidden_size, inter_size);
    defer cb.free(up_proj);

    const gated = if (try cb.activationMultiply(gate_proj, up_proj, decoderRuntimeActivationKind(config.activation))) |fused|
        fused
    else if (config.activation == .silu) blk: {
        if (try cb.siluMultiply(gate_proj, up_proj)) |fused| break :blk fused;
        const gate_act = try applyActivation(cb, config, gate_proj);
        defer cb.free(gate_act);
        break :blk try cb.multiply(gate_act, up_proj);
    } else blk: {
        const gate_act = try applyActivation(cb, config, gate_proj);
        defer cb.free(gate_act);
        break :blk try cb.multiply(gate_act, up_proj);
    };
    defer cb.free(gated);

    return cb.linearNoBias(gated, down_w, total, inter_size, hidden_size);
}

fn feedForward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
    decode_context: ?*const DecodeContext,
) !CT {
    return feedForwardWithCleanup(cb, allocator, config, input, total, layer, name_buf, decode_context, null);
}

fn feedForwardWithCleanup(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
    decode_context: ?*const DecodeContext,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !CT {
    const hidden_size = config.hidden_size;
    const inter_size = config.intermediateSize(layer);

    if (config.usesMoe()) {
        return moeFeedForward(cb, allocator, config, input, total, layer, name_buf, decode_context);
    }

    switch (config.family) {
        .bitnet => {
            const gate_w = try getFFNWeight(cb, config, layer, "gate", name_buf);
            defer freeTensorWithCleanup(cb, gate_w, cleanup);
            const up_w = try getFFNWeight(cb, config, layer, "up", name_buf);
            defer freeTensorWithCleanup(cb, up_w, cleanup);
            debug_timing_stats.ffn_project_pair_calls += 1;
            const gate_up = try cb.linearNoBiasPair(input, gate_w, up_w, total, hidden_size, inter_size);
            const gate_proj = gate_up.first;
            defer freeTensorWithCleanup(cb, gate_proj, cleanup);
            const gate_act = try applyActivation(cb, config, gate_proj);
            defer freeTensorWithCleanup(cb, gate_act, cleanup);
            const up_proj = gate_up.second;
            defer freeTensorWithCleanup(cb, up_proj, cleanup);

            const gated = try cb.multiply(gate_act, up_proj);
            defer freeTensorWithCleanup(cb, gated, cleanup);

            const ffn_sub_norm_w_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.mlp.ffn_sub_norm.weight", .{layer}) catch return error.NameTooLong;
            const ffn_sub_norm_base_w = try getModelWeight(cb, config, ffn_sub_norm_w_name);
            defer freeTensorWithCleanup(cb, ffn_sub_norm_base_w, cleanup);
            const ffn_sub_norm_w = try maybeAdjustNormWeight(cb, allocator, config, ffn_sub_norm_base_w, inter_size);
            defer if (ffn_sub_norm_w != ffn_sub_norm_base_w) freeTensorWithCleanup(cb, ffn_sub_norm_w, cleanup);
            const normed_gated = try cb.rmsNorm(gated, ffn_sub_norm_w, inter_size, config.norm_eps);
            defer freeTensorWithCleanup(cb, normed_gated, cleanup);

            const down_w = try getFFNWeight(cb, config, layer, "down", name_buf);
            defer freeTensorWithCleanup(cb, down_w, cleanup);
            return cb.linearNoBias(normed_gated, down_w, total, inter_size, hidden_size);
        },
        .llama, .mistral, .qwen2, .qwen3, .qwen3_vl, .qwen3_5, .gemma => {
            // Gated FFN: gate = silu(x @ gate_w), up = x @ up_w, out = (gate * up) @ down_w
            const gate_w = try getFFNWeight(cb, config, layer, "gate", name_buf);
            defer freeTensorWithCleanup(cb, gate_w, cleanup);
            const up_w = try getFFNWeight(cb, config, layer, "up", name_buf);
            defer freeTensorWithCleanup(cb, up_w, cleanup);
            const down_w = try getFFNWeight(cb, config, layer, "down", name_buf);
            defer freeTensorWithCleanup(cb, down_w, cleanup);
            // Both integrated OCR decoders have qualified gate/up + SiLU
            // kernels. Keep the paired projection fallback on other profiles.
            // Long-prompt FFNs also reach the backend's optional packed-prefill
            // selector. The backend owns feature flags and frame/capability guards.
            const packed_prefill_candidate = !isDecodeStep(decode_context) and
                total >= 128 and total <= 1024 and hidden_size == 2560;
            if (total >= 1 and ((cb.kind() == .cuda and total <= 8192) or packed_prefill_candidate or total <= 8 or
                (isDecodeStep(decode_context) and total <= 64 and
                    (hidden_size != 2560 or total < 64 or cb.kind() == .cuda or platform.env.getenvBool("ANTFLY_METAL_ENABLE_LIGHTONOCR3_FULL64_GATE_UP")))) and
                config.hasQwen35VisionArchitectureContract() and
                ((hidden_size == 1024 and inter_size == 3584 and config.num_hidden_layers == 24) or
                    (hidden_size == 2560 and inter_size == 9216 and config.num_hidden_layers == 32)))
            {
                if (try cb.gatedFfnNoBias(&.{
                    .input = input,
                    .gate_weight = gate_w,
                    .up_weight = up_w,
                    .down_weight = down_w,
                    .rows = total,
                    .hidden_size = hidden_size,
                    .intermediate_size = inter_size,
                    .activation = decoderRuntimeActivationKind(config.activation),
                })) |fused| return fused;
            }
            // Multi-row CUDA SiLU FFNs offer the backend its fused gated FFN
            // first (the Memorilla BF16-matrix research mode takes it; every
            // other CUDA profile declines). The vision-contract OCR decoders
            // keep their own guarded call above.
            if (cb.kind() == .cuda and total > 1 and config.activation == .silu and !config.hasQwen35VisionArchitectureContract()) {
                if (try cb.gatedFfnNoBias(&.{
                    .input = input,
                    .gate_weight = gate_w,
                    .up_weight = up_w,
                    .down_weight = down_w,
                    .rows = total,
                    .hidden_size = hidden_size,
                    .intermediate_size = inter_size,
                    .activation = .silu,
                })) |fused| return fused;
            }
            // A multi-row Gemma 4 FFN over Q4_0 weights is one CUDA program
            // on int8 activation tiles; the backend declines every other case.
            if (cb.kind() == .cuda and total > 1 and config.usesGemma4Channels() and config.activation != .silu) {
                if (try cb.gatedFfnNoBias(&.{
                    .input = input,
                    .gate_weight = gate_w,
                    .up_weight = up_w,
                    .down_weight = down_w,
                    .rows = total,
                    .hidden_size = hidden_size,
                    .intermediate_size = inter_size,
                    .activation = decoderRuntimeActivationKind(config.activation),
                })) |fused| return fused;
            }
            // One row, or a prompt chunk on Metal: a backend with a fused
            // gated FFN for the weights' format (Metal's Q4_0 gate/up +
            // activation kernels into the down projection) runs the block; it
            // declines every other format and shape. CUDA's single-row FFN
            // keeps its qualified pair route.
            if ((total == 1 and cb.kind() != .cuda) or (total > 1 and cb.kind() == .metal)) {
                if (try cb.gatedFfnNoBias(&.{
                    .input = input,
                    .gate_weight = gate_w,
                    .up_weight = up_w,
                    .down_weight = down_w,
                    .rows = total,
                    .hidden_size = hidden_size,
                    .intermediate_size = inter_size,
                    .activation = decoderRuntimeActivationKind(config.activation),
                })) |fused| return fused;
            }
            debug_timing_stats.ffn_project_pair_calls += 1;
            const gate_up = try cb.linearNoBiasPair(input, gate_w, up_w, total, hidden_size, inter_size);
            const gate_proj = gate_up.first;
            defer freeTensorWithCleanup(cb, gate_proj, cleanup);

            const up_proj = gate_up.second;
            defer freeTensorWithCleanup(cb, up_proj, cleanup);

            const gated = if (try cb.activationMultiply(gate_proj, up_proj, decoderRuntimeActivationKind(config.activation))) |fused|
                fused
            else if (config.activation == .silu) blk: {
                if (try cb.siluMultiply(gate_proj, up_proj)) |fused| break :blk fused;
                const gate_act = try applyActivation(cb, config, gate_proj);
                defer freeTensorWithCleanup(cb, gate_act, cleanup);
                break :blk try cb.multiply(gate_act, up_proj);
            } else blk: {
                const gate_act = try applyActivation(cb, config, gate_proj);
                defer freeTensorWithCleanup(cb, gate_act, cleanup);
                break :blk try cb.multiply(gate_act, up_proj);
            };
            defer freeTensorWithCleanup(cb, gated, cleanup);

            const output = try cb.linearNoBias(gated, down_w, total, inter_size, hidden_size);
            return output;
        },
        else => {
            // Standard FFN: fc1 → activation → fc2
            const fc1_w = try getFFNWeight(cb, config, layer, "fc1", name_buf);
            defer freeTensorWithCleanup(cb, fc1_w, cleanup);

            const fc1_out = if (config.family == .gpt2 or config.family == .gpt_neo or config.family == .opt) blk: {
                const fc1_b = try getFFNBias(cb, config, layer, "fc1", name_buf);
                defer freeTensorWithCleanup(cb, fc1_b, cleanup);
                break :blk try cb.linear(input, fc1_w, fc1_b, total, hidden_size, inter_size);
            } else try cb.linearNoBias(input, fc1_w, total, hidden_size, inter_size);
            defer freeTensorWithCleanup(cb, fc1_out, cleanup);

            const activated = try applyActivation(cb, config, fc1_out);
            defer freeTensorWithCleanup(cb, activated, cleanup);

            const fc2_w = try getFFNWeight(cb, config, layer, "fc2", name_buf);
            defer freeTensorWithCleanup(cb, fc2_w, cleanup);

            return if (config.family == .gpt2 or config.family == .gpt_neo or config.family == .opt) blk: {
                const fc2_b = try getFFNBias(cb, config, layer, "fc2", name_buf);
                defer freeTensorWithCleanup(cb, fc2_b, cleanup);
                break :blk try cb.linear(activated, fc2_w, fc2_b, total, inter_size, hidden_size);
            } else try cb.linearNoBias(activated, fc2_w, total, inter_size, hidden_size);
        },
    }
}

const MoeSelection = struct {
    count: usize,
    indices: [8]u32,
    weights: [8]f32,
};

const ExpertBatch = struct {
    rows: []u32,
    route_weights: []f32,
};

const GroupedExpertBatch = struct {
    rows: []u32,
    expert_ids: []u32,
    route_weights: []f32,
    expert_tile_ids: []const u32,
    tile_row_starts: []const u32,
    tile_row_counts: []const u32,
};

const GroupedRowTiles = @import("antfly_tile").native_projection.GroupedRowTiles;

pub const DebugTimingStats = struct {
    attention_nanos: u128 = 0,
    attention_norm_nanos: u128 = 0,
    attention_qkv_nanos: u128 = 0,
    attention_project_pair_calls: u64 = 0,
    attention_core_nanos: u128 = 0,
    attention_rope_nanos: u128 = 0,
    attention_gqa_nanos: u128 = 0,
    attention_out_proj_nanos: u128 = 0,
    ffn_nanos: u128 = 0,
    moe_router_weight_fetch_nanos: u128 = 0,
    moe_router_proj_nanos: u128 = 0,
    moe_router_download_nanos: u128 = 0,
    moe_route_select_nanos: u128 = 0,
    moe_expert_scale_download_nanos: u128 = 0,
    moe_expert_weight_fetch_nanos: u128 = 0,
    moe_input_download_nanos: u128 = 0,
    moe_prepare_layer_nanos: u128 = 0,
    moe_append_route_nanos: u128 = 0,
    moe_finalize_layer_nanos: u128 = 0,
    moe_prefetch_hint_nanos: u128 = 0,
    moe_grouped_attempts: u64 = 0,
    moe_grouped_successes: u64 = 0,
    moe_grouped_nanos: u128 = 0,
    moe_fallback_nanos: u128 = 0,
    moe_grouped_input_copy_nanos: u128 = 0,
    moe_grouped_input_upload_nanos: u128 = 0,
    moe_grouped_ops_nanos: u128 = 0,
    moe_grouped_sync_w1_nanos: u128 = 0,
    moe_grouped_sync_w3_nanos: u128 = 0,
    moe_grouped_sync_gate_nanos: u128 = 0,
    moe_grouped_sync_w2_nanos: u128 = 0,
    moe_grouped_sync_ops_nanos: u128 = 0,
    moe_grouped_output_download_nanos: u128 = 0,
    moe_grouped_scatter_nanos: u128 = 0,
    moe_grouped_sync_scatter_nanos: u128 = 0,
    moe_grouped_cleanup_nanos: u128 = 0,
    eval_nanos: u128 = 0,
    eval_count: u64 = 0,
    shared_expert_ffn_nanos: u128 = 0,
    norm_nanos: u128 = 0,
    ffn_project_pair_calls: u64 = 0,
    dense_block_attempts: u64 = 0,
    dense_block_successes: u64 = 0,
    gated_block_attempts: u64 = 0,
    gated_block_successes: u64 = 0,
    gated_block_input_attempts: u64 = 0,
    gated_block_input_successes: u64 = 0,
    gated_block_input_prefill_nanos: u128 = 0,
    gated_block_input_decode_nanos: u128 = 0,
    gated_block_qkv_attempts: u64 = 0,
    gated_block_qkv_successes: u64 = 0,
};

var debug_timing_stats = DebugTimingStats{};

pub fn resetDebugTimingStats() void {
    debug_timing_stats = .{};
}

pub fn getDebugTimingStats() DebugTimingStats {
    return debug_timing_stats;
}

fn enableMoeSyncProfileDebug() bool {
    return getenvBool("ANTFLY_MOE_SYNC_PROFILE");
}

fn moeFeedForward(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
    decode_context: ?*const DecodeContext,
) !CT {
    return moeFeedForwardInner(cb, allocator, config, input, null, null, total, layer, name_buf, decode_context, false);
}

/// MoE feed-forward that skips the shared expert addition (used when the caller
/// already handles the shared expert in a separate sublayer, e.g. Gemma 4).
/// Gemma 4 routes from the attention residual, independently of the learned
/// pre-FFN norm used as the expert input.
fn moeFeedForwardRoutedOnly(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    router_source: CT,
    precomputed_router_input: ?CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
    decode_context: ?*const DecodeContext,
) !CT {
    return moeFeedForwardInner(cb, allocator, config, input, router_source, precomputed_router_input, total, layer, name_buf, decode_context, true);
}

fn moeFeedForwardInner(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    router_source: ?CT,
    precomputed_router_input: ?CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
    decode_context: ?*const DecodeContext,
    skip_shared_expert: bool,
) !CT {
    const hidden_size = config.hidden_size;
    const inter_size = config.expertIntermediateSize();
    const num_experts: usize = config.num_local_experts;
    const top_k: usize = @min(@as(usize, @intCast(config.num_experts_per_tok)), num_experts);
    if (num_experts == 0 or top_k == 0) return error.InvalidMoeConfig;
    const router_weight_fetch_started_at = monotonicNowNs();
    const router_w = try getMoeRouterWeight(cb, config, layer, name_buf);
    debug_timing_stats.moe_router_weight_fetch_nanos += @intCast(monotonicNowNs() - router_weight_fetch_started_at);
    defer cb.free(router_w);

    const raw_router_input = router_source orelse input;
    // Move Gemma's positive 1/sqrt(hidden) factor through the bias-free router
    // projection and apply it inside route selection. This preserves routing
    // math while avoiding a separate device multiply in the framed decode path.
    const defer_router_hidden_scale = config.family == .gemma and
        (cb.kind() == .metal or cb.kind() == .cuda);
    const router_logit_scale: f32 = if (defer_router_hidden_scale)
        1.0 / @sqrt(@as(f32, @floatFromInt(hidden_size)))
    else
        1.0;
    const router_input = precomputed_router_input orelse
        try scaleMoeRouterInput(cb, config, raw_router_input, hidden_size, layer, name_buf, !defer_router_hidden_scale);
    defer if (precomputed_router_input == null and router_input != raw_router_input) cb.free(router_input);

    const router_proj_started_at = monotonicNowNs();
    const router_logits_ct = try cb.linearNoBias(router_input, router_w, total, hidden_size, num_experts);
    defer cb.free(router_logits_ct);
    try maybeDumpGatedLayerStageStats(cb, allocator, layer, "a4b-router-logits", router_logits_ct, num_experts);
    debug_timing_stats.moe_router_proj_nanos += @intCast(monotonicNowNs() - router_proj_started_at);

    // Backends own the exact activation/geometry qualification for this
    // optional whole-MoE contract. In particular, qualified Gemma A4B uses
    // gelu_new rather than SiLU. The graph backend records the pair as
    // nodes the interpreter runs on the real backend.
    if (cb.vtable.moeRoutedExperts != null) {
        const trace_moe_weights = total > 1 and cb.kind() == .metal and getenvBool("ANTFLY_INFERENCE_METAL_TRACE_ROUTED_PREFILL_HOST");
        const weights_start = if (trace_moe_weights) monotonicNowNs() else 0;
        const w1 = try optionalMoeExpertWeight(cb, config, layer, 0, "w1", name_buf);
        defer if (w1) |w| cb.free(w);
        const w3 = try optionalMoeExpertWeight(cb, config, layer, 0, "w3", name_buf);
        defer if (w3) |w| cb.free(w);
        const w2 = try optionalMoeExpertWeight(cb, config, layer, 0, "w2", name_buf);
        defer if (w2) |w| cb.free(w);
        if (w1 != null and w3 != null and w2 != null) {
            const expert_scale_ct: ?CT = blk: {
                const sn = std.fmt.bufPrint(name_buf, "model.layers.{d}.block_sparse_moe.expert_output_scale", .{layer}) catch break :blk null;
                break :blk try optionalModelWeight(cb, config, sn);
            };
            defer if (expert_scale_ct) |s| cb.free(s);
            if (trace_moe_weights) std.debug.print("metal_routed_prefill_weights: layer={d} rows={d} lookup_ns={d}\n", .{
                layer, total, monotonicNowNs() -| weights_start,
            });
            const moe_request: ops.MoeForwardFusedRequest = .{
                .layer_index = layer,
                .input = input,
                .router_logits = router_logits_ct,
                .w1 = w1.?,
                .w3 = w3.?,
                .w2 = w2.?,
                .expert_scale = expert_scale_ct,
                .total = total,
                .hidden_size = hidden_size,
                .inter_size = inter_size,
                .num_experts = num_experts,
                .top_k = top_k,
                .router_logit_scale = router_logit_scale,
                .activation = decoderRuntimeActivationKind(config.activation),
            };
            // A planned step records the routes as tensors and has no host
            // readback to fall back on.
            if (decode_context != null and decode_context.?.plain_kv != null) {
                const routed_output = (try cb.moeDeviceRouted(&moe_request)) orelse return error.PlanMoeRoutesUnavailable;
                if (skip_shared_expert) return routed_output;
                return maybeAddSharedExpert(cb, allocator, config, input, routed_output, total, layer, name_buf);
            }
            // Device-routed experts: the backend picks a model's tuned
            // schedule (A4B's mapped decode and grouped prefill) or the
            // generic routed experts (any packed Q4_0/Q4_K/Q6_K geometry,
            // grouped tiles for prompts). ANTFLY_GPT_HOST_MOE_ROUTES=1 keeps
            // host routing.
            if (!platform.env.getenvBool("ANTFLY_GPT_HOST_MOE_ROUTES")) {
                if (try cb.moeDeviceRouted(&moe_request)) |routed_output| {
                    if (skip_shared_expert) return routed_output;
                    return maybeAddSharedExpert(cb, allocator, config, input, routed_output, total, layer, name_buf);
                }
            }
        }
    }

    const route_select_started_at = monotonicNowNs();
    const backend_routes = try cb.moeSelectRoutes(layer, router_logits_ct, total, num_experts, top_k, router_logit_scale, allocator);
    debug_timing_stats.moe_route_select_nanos += @intCast(monotonicNowNs() - route_select_started_at);
    defer if (backend_routes) |routes| {
        allocator.free(routes.expert_ids);
        allocator.free(routes.route_weights);
    };
    const router_logits = if (backend_routes == null) blk: {
        const router_download_started_at = monotonicNowNs();
        const downloaded = try cb.toFloat32(router_logits_ct, allocator);
        debug_timing_stats.moe_router_download_nanos += @intCast(monotonicNowNs() - router_download_started_at);
        break :blk downloaded;
    } else null;
    defer if (router_logits) |downloaded| allocator.free(downloaded);

    // Gemma 4: per-expert output scale (ffn_down_exps.scale).
    // Folded into route weights: effective_weight = route_weight * expert_scale[expert_id].
    // In graph mode, pass the scale tensor to the backend so the interpreter
    // can apply it during fused_moe_scatter_add execution.
    if (cb.kind() == .graph) {
        const scale_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.block_sparse_moe.expert_output_scale", .{layer}) catch null;
        if (scale_name) |sn| {
            if (try optionalModelWeight(cb, config, sn)) |scale_w| {
                cb.setMoeExpertScale(scale_w);
                cb.free(scale_w);
            }
        }
    }
    const expert_output_scale: ?[]const f32 = if (cb.kind() == .graph) null else blk: {
        const scale_download_started_at = monotonicNowNs();
        const scale_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.block_sparse_moe.expert_output_scale", .{layer}) catch break :blk null;
        const scale_w = (try optionalModelWeight(cb, config, scale_name)) orelse break :blk null;
        defer cb.free(scale_w);
        const result = try cb.toFloat32(scale_w, allocator);
        debug_timing_stats.moe_expert_scale_download_nanos += @intCast(monotonicNowNs() - scale_download_started_at);
        break :blk result;
    };
    defer if (expert_output_scale) |s| allocator.free(s);

    const request_moe = if (decode_context) |dc| dc.moe_runtime else null;
    const routed_output = if (request_moe) |moe_runtime| routed: {
        const prepare_started_at = monotonicNowNs();
        try moe_runtime.prepareLayer(layer, num_experts);
        debug_timing_stats.moe_prepare_layer_nanos += @intCast(monotonicNowNs() - prepare_started_at);
        for (0..total) |row| {
            const selection = if (backend_routes) |routes|
                selectionFromFlatRoutes(routes, row)
            else blk: {
                const downloaded = router_logits.?;
                const routing_logits = downloaded[row * num_experts ..][0..num_experts];
                break :blk try selectTopExperts(allocator, routing_logits, top_k, router_logit_scale);
            };
            const append_started_at = monotonicNowNs();
            for (0..selection.count) |i| {
                var weight = selection.weights[i];
                if (expert_output_scale) |eos| {
                    const eid = selection.indices[i];
                    if (eid < eos.len) weight *= eos[eid];
                }
                try moe_runtime.appendRoute(layer, selection.indices[i], @intCast(row), weight);
            }
            debug_timing_stats.moe_append_route_nanos += @intCast(monotonicNowNs() - append_started_at);
        }
        const finalize_started_at = monotonicNowNs();
        try moe_runtime.finalizeLayer(layer, top_k);
        debug_timing_stats.moe_finalize_layer_nanos += @intCast(monotonicNowNs() - finalize_started_at);
        const prefetch_started_at = monotonicNowNs();
        prefetchMoeExperts(cb, layer, moe_runtime.predictedExperts(layer), moe_runtime.predictedExpertScores(layer), name_buf);
        debug_timing_stats.moe_prefetch_hint_nanos += @intCast(monotonicNowNs() - prefetch_started_at);
        break :routed try runMoeWithRuntimeBatches(cb, allocator, config, moe_runtime, input, total, layer, hidden_size, inter_size, name_buf);
    } else try runMoeWithLocalBatches(cb, allocator, config, router_logits, backend_routes, input, total, layer, num_experts, top_k, hidden_size, inter_size, name_buf, expert_output_scale, router_logit_scale);
    if (skip_shared_expert) return routed_output;
    return maybeAddSharedExpert(cb, allocator, config, input, routed_output, total, layer, name_buf);
}

/// Add shared expert output to the routed expert output if the model has a shared expert.
/// The shared expert runs on every token and its output is simply added to the MoE output.
fn maybeAddSharedExpert(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    routed_output: CT,
    total: usize,
    layer: usize,
    name_buf: *[256]u8,
) !CT {
    if (!config.hasSharedExpert()) return routed_output;
    errdefer cb.free(routed_output);
    const hidden_size = config.hidden_size;
    const shared_inter = if (config.shared_expert_intermediate_size > 0)
        config.shared_expert_intermediate_size
    else
        config.intermediate_size;

    // Shared expert: gated FFN with gate, up, down projections.
    const gate_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.block_sparse_moe.shared_expert.gate_proj.weight", .{layer}) catch return routed_output;
    const gate_w = getModelWeight(cb, config, gate_name) catch return routed_output;
    defer cb.free(gate_w);
    const gate_proj = try cb.linearNoBias(input, gate_w, total, hidden_size, shared_inter);
    defer cb.free(gate_proj);

    const up_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.block_sparse_moe.shared_expert.up_proj.weight", .{layer}) catch return routed_output;
    const up_w = getModelWeight(cb, config, up_name) catch return routed_output;
    defer cb.free(up_w);
    const up_proj = try cb.linearNoBias(input, up_w, total, hidden_size, shared_inter);
    defer cb.free(up_proj);

    const gate_act = try applyActivation(cb, config, gate_proj);
    defer cb.free(gate_act);
    const gated = try cb.multiply(gate_act, up_proj);
    defer cb.free(gated);

    const down_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.block_sparse_moe.shared_expert.down_proj.weight", .{layer}) catch return routed_output;
    const down_w = getModelWeight(cb, config, down_name) catch return routed_output;
    defer cb.free(down_w);
    const shared_out = try cb.linearNoBias(gated, down_w, total, shared_inter, hidden_size);
    defer cb.free(shared_out);

    _ = allocator;
    const result = try cb.add(routed_output, shared_out);
    cb.free(routed_output);
    return result;
}

fn downloadMoeInput(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    input: CT,
) ![]f32 {
    const input_download_started_at = monotonicNowNs();
    const input_data = try cb.toFloat32(input, allocator);
    debug_timing_stats.moe_input_download_nanos += @intCast(monotonicNowNs() - input_download_started_at);
    return input_data;
}

fn runMoeWithLocalBatches(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    router_logits: ?[]const f32,
    backend_routes: ?ops.MoeRouteSelection,
    input: CT,
    total: usize,
    layer: usize,
    num_experts: usize,
    top_k: usize,
    hidden_size: usize,
    inter_size: usize,
    name_buf: *[256]u8,
    expert_output_scale: ?[]const f32,
    router_logit_scale: f32,
) !CT {
    const selections = try allocator.alloc(MoeSelection, total);
    defer allocator.free(selections);

    var expert_counts = try allocator.alloc(usize, num_experts);
    defer allocator.free(expert_counts);
    @memset(expert_counts, 0);

    for (0..total) |row| {
        const selection = if (backend_routes) |routes|
            selectionFromFlatRoutes(routes, row)
        else blk: {
            const downloaded = router_logits.?;
            const routing_logits_row = downloaded[row * num_experts ..][0..num_experts];
            break :blk try selectTopExperts(allocator, routing_logits_row, top_k, router_logit_scale);
        };
        selections[row] = selection;
        for (selection.indices[0..selection.count]) |expert_index| {
            expert_counts[expert_index] += 1;
        }
    }

    const cursors = try allocator.alloc(usize, num_experts);
    defer allocator.free(cursors);
    var grouped_count: usize = 0;
    for (expert_counts, cursors) |count, *cursor| {
        cursor.* = grouped_count;
        grouped_count += count;
    }
    if (grouped_count == 0) return emptyMoeOutput(cb, allocator, total, hidden_size);

    const grouped_rows = try allocator.alloc(u32, grouped_count);
    defer allocator.free(grouped_rows);
    const grouped_expert_ids = try allocator.alloc(u32, grouped_count);
    defer allocator.free(grouped_expert_ids);
    const grouped_route_weights = try allocator.alloc(f32, grouped_count);
    defer allocator.free(grouped_route_weights);
    for (selections, 0..) |selection, row| {
        for (0..selection.count) |i| {
            const expert = selection.indices[i];
            const index = cursors[expert];
            var weight = selection.weights[i];
            if (expert_output_scale) |scales| {
                if (expert < scales.len) weight *= scales[expert];
            }
            grouped_rows[index] = @intCast(row);
            grouped_expert_ids[index] = expert;
            grouped_route_weights[index] = weight;
            cursors[expert] += 1;
        }
    }
    const representative_expert = grouped_expert_ids[0];
    const grouped_tiles: ?GroupedRowTiles = if (cb.vtable.moeLinearNoBias != null)
        try GroupedRowTiles.init(allocator, grouped_expert_ids, 4)
    else
        null;
    defer if (grouped_tiles) |tiles| tiles.deinit(allocator);

    if (try runGroupedExpertBatchTensor(
        cb,
        allocator,
        config,
        input,
        total,
        layer,
        representative_expert,
        .{
            .rows = grouped_rows,
            .expert_ids = grouped_expert_ids,
            .route_weights = grouped_route_weights,
            .expert_tile_ids = if (grouped_tiles) |tiles| tiles.expert_ids else &.{},
            .tile_row_starts = if (grouped_tiles) |tiles| tiles.row_starts else &.{},
            .tile_row_counts = if (grouped_tiles) |tiles| tiles.row_counts else &.{},
        },
        hidden_size,
        inter_size,
        name_buf,
    )) |result| {
        return result;
    }
    const output = try allocator.alloc(f32, total * hidden_size);
    defer allocator.free(output);
    @memset(output, 0.0);
    const input_data = try downloadMoeInput(cb, allocator, input);
    defer allocator.free(input_data);
    if (try runGroupedExpertBatch(
        cb,
        allocator,
        config,
        input_data,
        output,
        total,
        layer,
        representative_expert,
        .{
            .rows = grouped_rows,
            .expert_ids = grouped_expert_ids,
            .route_weights = grouped_route_weights,
            .expert_tile_ids = if (grouped_tiles) |tiles| tiles.expert_ids else &.{},
            .tile_row_starts = if (grouped_tiles) |tiles| tiles.row_starts else &.{},
            .tile_row_counts = if (grouped_tiles) |tiles| tiles.row_counts else &.{},
        },
        hidden_size,
        inter_size,
        name_buf,
    )) {
        return cb.fromFloat32Shape(output, &.{ @intCast(total), @intCast(hidden_size) });
    }
    for (expert_counts, cursors, 0..) |count, end, expert| {
        if (count == 0) continue;
        const batch = ExpertBatch{ .rows = grouped_rows[end - count .. end], .route_weights = grouped_route_weights[end - count .. end] };
        try runExpertBatch(cb, allocator, config, input_data, output, layer, expert, batch, hidden_size, inter_size, name_buf);
    }
    return cb.fromFloat32Shape(output, &.{ @intCast(total), @intCast(hidden_size) });
}

fn emptyMoeOutput(cb: *const ComputeBackend, allocator: std.mem.Allocator, total: usize, hidden_size: usize) !CT {
    const output = try allocator.alloc(f32, total * hidden_size);
    defer allocator.free(output);
    @memset(output, 0.0);
    return cb.fromFloat32Shape(output, &.{ @intCast(total), @intCast(hidden_size) });
}

fn runMoeWithRuntimeBatches(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    moe_runtime: *runtime.moe.runtime.MoeRuntime,
    input: CT,
    total: usize,
    layer: usize,
    hidden_size: usize,
    inter_size: usize,
    name_buf: *[256]u8,
) !CT {
    debug_timing_stats.moe_grouped_attempts += 1;
    const active_experts = moe_runtime.activeExperts(layer);
    var grouped_count: usize = 0;
    for (active_experts) |expert_index| {
        const batch = moe_runtime.batchView(layer, expert_index);
        grouped_count += batch.rows.len;
    }
    if (grouped_count == 0) return emptyMoeOutput(cb, allocator, total, hidden_size);

    const grouped = try allocator.alloc(u32, grouped_count);
    defer allocator.free(grouped);
    const grouped_expert_ids = try allocator.alloc(u32, grouped_count);
    defer allocator.free(grouped_expert_ids);
    const grouped_route_weights = try allocator.alloc(f32, grouped_count);
    defer allocator.free(grouped_route_weights);

    var cursor: usize = 0;
    for (active_experts) |expert_index| {
        const batch = moe_runtime.batchView(layer, expert_index);
        for (batch.rows, batch.route_weights, 0..) |row_index, route_weight, batch_row| {
            grouped[cursor + batch_row] = row_index;
            grouped_expert_ids[cursor + batch_row] = expert_index;
            grouped_route_weights[cursor + batch_row] = route_weight;
        }
        cursor += batch.rows.len;
    }
    const grouped_tiles: ?GroupedRowTiles = if (cb.vtable.moeLinearNoBias != null)
        try GroupedRowTiles.init(allocator, grouped_expert_ids, 4)
    else
        null;
    defer if (grouped_tiles) |tiles| tiles.deinit(allocator);

    if (try runGroupedExpertBatchTensor(
        cb,
        allocator,
        config,
        input,
        total,
        layer,
        @intCast(active_experts[0]),
        .{
            .rows = grouped,
            .expert_ids = grouped_expert_ids,
            .route_weights = grouped_route_weights,
            .expert_tile_ids = if (grouped_tiles) |tiles| tiles.expert_ids else &.{},
            .tile_row_starts = if (grouped_tiles) |tiles| tiles.row_starts else &.{},
            .tile_row_counts = if (grouped_tiles) |tiles| tiles.row_counts else &.{},
        },
        hidden_size,
        inter_size,
        name_buf,
    )) |result| {
        debug_timing_stats.moe_grouped_successes += 1;
        return result;
    }
    const input_data = try downloadMoeInput(cb, allocator, input);
    defer allocator.free(input_data);
    const output = try allocator.alloc(f32, total * hidden_size);
    defer allocator.free(output);
    @memset(output, 0.0);
    const ok = try runGroupedExpertBatch(
        cb,
        allocator,
        config,
        input_data,
        output,
        total,
        layer,
        @intCast(active_experts[0]),
        .{
            .rows = grouped,
            .expert_ids = grouped_expert_ids,
            .route_weights = grouped_route_weights,
            .expert_tile_ids = if (grouped_tiles) |tiles| tiles.expert_ids else &.{},
            .tile_row_starts = if (grouped_tiles) |tiles| tiles.row_starts else &.{},
            .tile_row_counts = if (grouped_tiles) |tiles| tiles.row_counts else &.{},
        },
        hidden_size,
        inter_size,
        name_buf,
    );
    if (ok) {
        debug_timing_stats.moe_grouped_successes += 1;
    } else {
        for (active_experts) |expert_index| {
            const batch = moe_runtime.batchView(layer, expert_index);
            try runExpertBatch(cb, allocator, config, input_data, output, layer, expert_index, batch, hidden_size, inter_size, name_buf);
        }
    }
    return cb.fromFloat32Shape(output, &.{ @intCast(total), @intCast(hidden_size) });
}

pub fn selectTopExperts(allocator: std.mem.Allocator, router_logits: []const f32, top_k: usize, logit_scale: f32) !MoeSelection {
    const num_experts = router_logits.len;
    if (top_k == 0 or top_k > 8 or top_k > num_experts) return error.InvalidMoeConfig;
    var local_probs: [128]f32 = undefined;
    const probs_buf = if (num_experts <= local_probs.len) local_probs[0..num_experts] else try allocator.alloc(f32, num_experts);
    defer if (num_experts > local_probs.len) allocator.free(probs_buf);
    if (logit_scale == 1.0) {
        @memcpy(probs_buf, router_logits);
    } else {
        for (router_logits, probs_buf) |logit, *prob| {
            prob.* = logit * logit_scale;
        }
    }
    activations.softmax(probs_buf, num_experts);

    var selection = MoeSelection{
        .count = top_k,
        .indices = @as([8]u32, @splat(0)),
        .weights = @as([8]f32, @splat(0.0)),
    };
    var weight_sum: f32 = 0.0;

    for (0..top_k) |slot| {
        var best_index: usize = 0;
        var best_value: f32 = -std.math.inf(f32);
        for (probs_buf, 0..) |value, idx| {
            if (value > best_value) {
                best_value = value;
                best_index = idx;
            }
        }
        probs_buf[best_index] = -std.math.inf(f32);
        selection.indices[slot] = @intCast(best_index);
        selection.weights[slot] = best_value;
        weight_sum += best_value;
    }

    if (weight_sum > 0.0) {
        for (selection.weights[0..selection.count]) |*weight| {
            weight.* /= weight_sum;
        }
    }
    return selection;
}

fn selectionFromFlatRoutes(routes: ops.MoeRouteSelection, row: usize) MoeSelection {
    var selection = MoeSelection{
        .count = routes.top_k,
        .indices = @as([8]u32, @splat(0)),
        .weights = @as([8]f32, @splat(0.0)),
    };
    const base = row * routes.top_k;
    for (0..routes.top_k) |i| {
        selection.indices[i] = routes.expert_ids[base + i];
        selection.weights[i] = routes.route_weights[base + i];
    }
    return selection;
}

fn runExpertBatch(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_data: []const f32,
    output: []f32,
    layer: usize,
    expert_index: usize,
    batch: anytype,
    hidden_size: usize,
    inter_size: usize,
    name_buf: *[256]u8,
) !void {
    const started_at = monotonicNowNs();
    const batch_size = batch.rows.len;
    const expert_input = try allocator.alloc(f32, batch_size * hidden_size);
    defer allocator.free(expert_input);
    for (batch.rows, 0..) |row_index, batch_row| {
        const src = input_data[@as(usize, row_index) * hidden_size ..][0..hidden_size];
        const dst = expert_input[batch_row * hidden_size ..][0..hidden_size];
        @memcpy(dst, src);
    }

    const input_shape = [_]i32{ @intCast(batch_size), @intCast(hidden_size) };
    const expert_input_ct = try cb.fromFloat32Shape(expert_input, &input_shape);
    defer cb.free(expert_input_ct);

    const expert_weight_fetch_started_at = monotonicNowNs();
    const w1 = try getMoeExpertWeight(cb, config, layer, expert_index, "w1", name_buf);
    defer cb.free(w1);
    const w2 = try getMoeExpertWeight(cb, config, layer, expert_index, "w2", name_buf);
    defer cb.free(w2);
    const w3 = try getMoeExpertWeight(cb, config, layer, expert_index, "w3", name_buf);
    defer cb.free(w3);
    debug_timing_stats.moe_expert_weight_fetch_nanos += @intCast(monotonicNowNs() - expert_weight_fetch_started_at);

    const gate_proj = try cb.linearNoBias(expert_input_ct, w1, batch_size, hidden_size, inter_size);
    defer cb.free(gate_proj);
    const gate_act = try applyActivation(cb, config, gate_proj);
    defer cb.free(gate_act);
    const up_proj = try cb.linearNoBias(expert_input_ct, w3, batch_size, hidden_size, inter_size);
    defer cb.free(up_proj);
    const gated = try cb.multiply(gate_act, up_proj);
    defer cb.free(gated);
    const expert_out_ct = try cb.linearNoBias(gated, w2, batch_size, inter_size, hidden_size);
    defer cb.free(expert_out_ct);

    const expert_out = try cb.toFloat32(expert_out_ct, allocator);
    defer allocator.free(expert_out);

    if (expert_out.len != batch_size * hidden_size) return error.InvalidMoeBatchOutput;

    for (batch.rows, batch.route_weights, 0..) |row_index, route_weight, batch_row| {
        const src = expert_out[batch_row * hidden_size ..][0..hidden_size];
        const dst = output[@as(usize, row_index) * hidden_size ..][0..hidden_size];
        for (dst, src) |*out_value, in_value| {
            out_value.* += route_weight * in_value;
        }
    }
    debug_timing_stats.moe_fallback_nanos += @intCast(monotonicNowNs() - started_at);
}

fn runGroupedExpertBatch(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_data: []const f32,
    output: []f32,
    total_rows: usize,
    layer: usize,
    representative_expert: usize,
    grouped: GroupedExpertBatch,
    hidden_size: usize,
    inter_size: usize,
    name_buf: *[256]u8,
) !bool {
    const started_at = monotonicNowNs();
    if (cb.vtable.moeLinearNoBias == null) return false;
    if (cb.kind() == .native and !gemma4_runtime.isQualifiedA4bArchitecture(config)) return false;
    if (grouped.rows.len == 0) return true;

    const batch_size = grouped.rows.len;
    const input_copy_started_at = monotonicNowNs();
    const expert_input = try allocator.alloc(f32, batch_size * hidden_size);
    defer allocator.free(expert_input);
    for (grouped.rows, 0..) |row_index, batch_row| {
        const src = input_data[@as(usize, row_index) * hidden_size ..][0..hidden_size];
        const dst = expert_input[batch_row * hidden_size ..][0..hidden_size];
        @memcpy(dst, src);
    }
    debug_timing_stats.moe_grouped_input_copy_nanos += @intCast(monotonicNowNs() - input_copy_started_at);

    const input_shape = [_]i32{ @intCast(batch_size), @intCast(hidden_size) };
    const input_upload_started_at = monotonicNowNs();
    const expert_input_ct = try cb.fromFloat32Shape(expert_input, &input_shape);
    debug_timing_stats.moe_grouped_input_upload_nanos += @intCast(monotonicNowNs() - input_upload_started_at);
    defer cb.free(expert_input_ct);

    const ops_started_at = monotonicNowNs();
    const expert_weight_fetch_started_at = monotonicNowNs();
    const w1 = try getMoeExpertWeight(cb, config, layer, representative_expert, "w1", name_buf);
    defer cb.free(w1);
    const w3 = try getMoeExpertWeight(cb, config, layer, representative_expert, "w3", name_buf);
    defer cb.free(w3);
    debug_timing_stats.moe_expert_weight_fetch_nanos += @intCast(monotonicNowNs() - expert_weight_fetch_started_at);
    const gate_up_pair = try cb.moeLinearNoBiasPair(
        expert_input_ct,
        grouped.expert_ids,
        w1,
        w3,
        batch_size,
        hidden_size,
        inter_size,
    );
    const gate_proj = if (gate_up_pair) |pair|
        pair.first
    else
        (try cb.moeLinearNoBias(expert_input_ct, grouped.expert_ids, grouped.expert_tile_ids, grouped.tile_row_starts, grouped.tile_row_counts, w1, batch_size, hidden_size, inter_size)) orelse return false;
    defer cb.free(gate_proj);
    const up_proj = if (gate_up_pair) |pair|
        pair.second
    else
        (try cb.moeLinearNoBias(expert_input_ct, grouped.expert_ids, grouped.expert_tile_ids, grouped.tile_row_starts, grouped.tile_row_counts, w3, batch_size, hidden_size, inter_size)) orelse return false;
    defer cb.free(up_proj);
    const gate_act = try applyActivation(cb, config, gate_proj);
    defer cb.free(gate_act);

    const gated = try cb.multiply(gate_act, up_proj);
    defer cb.free(gated);

    const down_weight_fetch_started_at = monotonicNowNs();
    const w2 = try getMoeExpertWeight(cb, config, layer, representative_expert, "w2", name_buf);
    defer cb.free(w2);
    debug_timing_stats.moe_expert_weight_fetch_nanos += @intCast(monotonicNowNs() - down_weight_fetch_started_at);
    const expert_out_ct = (try cb.moeLinearNoBias(gated, grouped.expert_ids, grouped.expert_tile_ids, grouped.tile_row_starts, grouped.tile_row_counts, w2, batch_size, inter_size, hidden_size)) orelse return false;
    defer cb.free(expert_out_ct);
    debug_timing_stats.moe_grouped_ops_nanos += @intCast(monotonicNowNs() - ops_started_at);

    if (cb.vtable.moeScatterAdd != null) {
        const scatter_started_at = monotonicNowNs();
        const output_ct = if (try cb.zeroTensor(total_rows, hidden_size)) |zero_ct|
            zero_ct
        else blk: {
            const zero_output = try allocator.alloc(f32, total_rows * hidden_size);
            defer allocator.free(zero_output);
            @memset(zero_output, 0.0);
            const output_shape = [_]i32{ @intCast(total_rows), @intCast(hidden_size) };
            break :blk try cb.fromFloat32Shape(zero_output, &output_shape);
        };
        defer cb.free(output_ct);

        if (try cb.moeScatterAdd(output_ct, grouped.rows, grouped.route_weights, expert_out_ct, batch_size, hidden_size)) |scattered_ct| {
            defer cb.free(scattered_ct);
            debug_timing_stats.moe_grouped_scatter_nanos += @intCast(monotonicNowNs() - scatter_started_at);

            const output_download_started_at = monotonicNowNs();
            const scattered_out = try cb.toFloat32(scattered_ct, allocator);
            debug_timing_stats.moe_grouped_output_download_nanos += @intCast(monotonicNowNs() - output_download_started_at);
            defer allocator.free(scattered_out);
            if (scattered_out.len != output.len) return error.InvalidMoeBatchOutput;
            @memcpy(output, scattered_out);
            debug_timing_stats.moe_grouped_nanos += @intCast(monotonicNowNs() - started_at);
            return true;
        }
    }

    const output_download_started_at = monotonicNowNs();
    const expert_out = try cb.toFloat32(expert_out_ct, allocator);
    debug_timing_stats.moe_grouped_output_download_nanos += @intCast(monotonicNowNs() - output_download_started_at);
    defer allocator.free(expert_out);
    if (expert_out.len != batch_size * hidden_size) return error.InvalidMoeBatchOutput;

    const scatter_started_at = monotonicNowNs();
    for (grouped.rows, grouped.route_weights, 0..) |row_index, route_weight, batch_row| {
        const src = expert_out[batch_row * hidden_size ..][0..hidden_size];
        const dst = output[@as(usize, row_index) * hidden_size ..][0..hidden_size];
        for (dst, src) |*out_value, in_value| {
            out_value.* += route_weight * in_value;
        }
    }
    debug_timing_stats.moe_grouped_scatter_nanos += @intCast(monotonicNowNs() - scatter_started_at);
    debug_timing_stats.moe_grouped_nanos += @intCast(monotonicNowNs() - started_at);
    return true;
}

fn runGroupedExpertBatchTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total_rows: usize,
    layer: usize,
    representative_expert: usize,
    grouped: GroupedExpertBatch,
    hidden_size: usize,
    inter_size: usize,
    name_buf: *[256]u8,
) !?CT {
    const started_at = monotonicNowNs();
    if (cb.vtable.moeLinearNoBias == null or cb.vtable.moeScatterAdd == null) return null;
    if (grouped.rows.len == 0) return null;

    // A4B's routed FFN is a compact sequence of device-only operations. Keep
    // the pair projection, activation/multiply, down projection, and scatter
    // in one command buffer instead of paying a synchronous submission for
    // every operation. Other MoE layouts retain their existing scheduling.
    const Submission = @import("../execution/submission.zig").Scope;
    const frame_needed = cb.kind() == .metal and gemma4_runtime.supportsRuntimeConfig(config);
    var frame: Submission = if (frame_needed) try Submission.begin(cb) else .{ .backend = cb };
    defer frame.deinit();
    if (frame.owns) try cb.decoderRuntimeSetActiveFrameRegime(if (total_rows > 1) .prefill else .decode);

    const batch_size = grouped.rows.len;
    const input_upload_started_at = monotonicNowNs();
    const expert_input_ct = (try cb.takeRows(input, grouped.rows, batch_size, hidden_size)) orelse return null;
    debug_timing_stats.moe_grouped_input_upload_nanos += @intCast(monotonicNowNs() - input_upload_started_at);
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(expert_input_ct);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }

    const ops_started_at = monotonicNowNs();
    const expert_weight_fetch_started_at = monotonicNowNs();
    const w1 = try getMoeExpertWeight(cb, config, layer, representative_expert, "w1", name_buf);
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(w1);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }
    const w3 = try getMoeExpertWeight(cb, config, layer, representative_expert, "w3", name_buf);
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(w3);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }
    debug_timing_stats.moe_expert_weight_fetch_nanos += @intCast(monotonicNowNs() - expert_weight_fetch_started_at);
    const gate_up_pair = try cb.moeLinearNoBiasPair(
        expert_input_ct,
        grouped.expert_ids,
        w1,
        w3,
        batch_size,
        hidden_size,
        inter_size,
    );
    const gate_proj = if (gate_up_pair) |pair|
        pair.first
    else
        (try cb.moeLinearNoBias(expert_input_ct, grouped.expert_ids, grouped.expert_tile_ids, grouped.tile_row_starts, grouped.tile_row_counts, w1, batch_size, hidden_size, inter_size)) orelse return null;
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(gate_proj);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }
    const up_proj = if (gate_up_pair) |pair|
        pair.second
    else
        (try cb.moeLinearNoBias(expert_input_ct, grouped.expert_ids, grouped.expert_tile_ids, grouped.tile_row_starts, grouped.tile_row_counts, w3, batch_size, hidden_size, inter_size)) orelse return null;
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(up_proj);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }
    if (enableMoeSyncProfileDebug()) {
        const sync_started_at = monotonicNowNs();
        try cb.evalTensor(gate_proj);
        debug_timing_stats.moe_grouped_sync_w1_nanos += @intCast(monotonicNowNs() - sync_started_at);
    }
    if (enableMoeSyncProfileDebug()) {
        const sync_started_at = monotonicNowNs();
        try cb.evalTensor(up_proj);
        debug_timing_stats.moe_grouped_sync_w3_nanos += @intCast(monotonicNowNs() - sync_started_at);
    }

    const gate_act = try applyActivation(cb, config, gate_proj);
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(gate_act);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }

    const gated = try cb.multiply(gate_act, up_proj);
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(gated);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }
    if (enableMoeSyncProfileDebug()) {
        const sync_started_at = monotonicNowNs();
        try cb.evalTensor(gated);
        debug_timing_stats.moe_grouped_sync_gate_nanos += @intCast(monotonicNowNs() - sync_started_at);
    }

    const down_weight_fetch_started_at = monotonicNowNs();
    const w2 = try getMoeExpertWeight(cb, config, layer, representative_expert, "w2", name_buf);
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(w2);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }
    debug_timing_stats.moe_expert_weight_fetch_nanos += @intCast(monotonicNowNs() - down_weight_fetch_started_at);
    const expert_out_ct = (try cb.moeLinearNoBias(gated, grouped.expert_ids, grouped.expert_tile_ids, grouped.tile_row_starts, grouped.tile_row_counts, w2, batch_size, inter_size, hidden_size)) orelse return null;
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(expert_out_ct);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }
    if (enableMoeSyncProfileDebug()) {
        const sync_started_at = monotonicNowNs();
        try cb.evalTensor(expert_out_ct);
        debug_timing_stats.moe_grouped_sync_w2_nanos += @intCast(monotonicNowNs() - sync_started_at);
        debug_timing_stats.moe_grouped_sync_ops_nanos += @intCast(monotonicNowNs() - sync_started_at);
    }
    debug_timing_stats.moe_grouped_ops_nanos += @intCast(monotonicNowNs() - ops_started_at);

    const scatter_started_at = monotonicNowNs();
    const output_ct = if (try cb.zeroTensor(total_rows, hidden_size)) |zero_ct|
        zero_ct
    else blk: {
        const zero_output = try allocator.alloc(f32, total_rows * hidden_size);
        defer allocator.free(zero_output);
        @memset(zero_output, 0.0);
        const output_shape = [_]i32{ @intCast(total_rows), @intCast(hidden_size) };
        break :blk try cb.fromFloat32Shape(zero_output, &output_shape);
    };
    defer {
        const cleanup_started_at = monotonicNowNs();
        cb.free(output_ct);
        debug_timing_stats.moe_grouped_cleanup_nanos += @intCast(monotonicNowNs() - cleanup_started_at);
    }

    const scattered_ct = (try cb.moeScatterAdd(output_ct, grouped.rows, grouped.route_weights, expert_out_ct, batch_size, hidden_size)) orelse return null;
    debug_timing_stats.moe_grouped_scatter_nanos += @intCast(monotonicNowNs() - scatter_started_at);
    errdefer cb.free(scattered_ct);
    try frame.finish();
    if (enableMoeSyncProfileDebug()) {
        const sync_started_at = monotonicNowNs();
        try cb.evalTensor(scattered_ct);
        debug_timing_stats.moe_grouped_sync_scatter_nanos += @intCast(monotonicNowNs() - sync_started_at);
    }
    debug_timing_stats.moe_grouped_nanos += @intCast(monotonicNowNs() - started_at);
    return scattered_ct;
}

// --- Normalization helpers ---

fn layerAttentionProjection(cb: *const ComputeBackend, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) !CT {
    if (cb.decoderWorkspace()) |workspace| {
        if (try workspace.attentionProjection(cb, input, weight, rows, in_dim, out_dim)) |assigned| return assigned;
    }
    return cb.linearNoBias(input, weight, rows, in_dim, out_dim);
}

fn layerResidual(cb: *const ComputeBackend, projected: CT, hidden: CT, kind: ops.DecoderWorkspace.Residual) !CT {
    if (cb.decoderWorkspace()) |workspace| {
        if (try workspace.residual(cb, projected, hidden, kind)) |assigned| return assigned;
    }
    return cb.residualAdd(projected, hidden);
}

fn applyAttnNorm(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, hidden: CT, layer: usize, buf: *[256]u8) !CT {
    return applyNormAt(cb, allocator, config, hidden, layer, "attn", buf);
}

fn tryDenseSiluFfnBlock(cb: *const ComputeBackend, config: Config, input: CT, rows: usize, policy_rows: usize, layer: usize, name_buf: *[256]u8, decode_context: ?*const DecodeContext, cleanup: ?*const @import("../execution/cleanup_context.zig").Context) !?CT {
    if (comptime !build_options.enable_cuda) return null;
    const CudaCompute = @import("../ops/cuda/cuda_compute.zig").CudaCompute;
    if (!config.hasQwen35VisionArchitectureContract() or config.activation != .silu or config.usesMoe() or !CudaCompute.lightOnFfnBlockEnabled(cb)) return null;
    const norm_name = try std.fmt.bufPrint(name_buf, "model.layers.{d}.post_attention_layernorm.weight", .{layer});
    const norm = try getModelWeight(cb, config, norm_name);
    defer cb.free(norm);
    const gate = try getFFNWeight(cb, config, layer, "gate", name_buf);
    defer cb.free(gate);
    const up = try getFFNWeight(cb, config, layer, "up", name_buf);
    defer cb.free(up);
    const down = try getFFNWeight(cb, config, layer, "down", name_buf);
    defer cb.free(down);
    return CudaCompute.denseSiluFfnBlock(cb, .{ .input = input, .norm = norm, .weights = .{ gate, up, down }, .rows = rows, .policy_rows = policy_rows, .hidden = config.hidden_size, .intermediate = config.intermediateSize(layer), .eps = config.norm_eps, .weight_offset = config.norm_weight_offset, .program = if (decode_context) |context| context.dense_ffn_program else null, .cleanup = if (cleanup) |value| value.* else .{} });
}

fn applyFFNNorm(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, hidden: CT, layer: usize, buf: *[256]u8) !CT {
    return applyNormAt(cb, allocator, config, hidden, layer, "ffn", buf);
}

fn applyNormAt(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, hidden: CT, layer: usize, which: []const u8, buf: *[256]u8) !CT {
    const dim = config.hidden_size;
    const is_attn = std.mem.eql(u8, which, "attn");

    switch (config.family) {
        .llama, .mistral, .qwen2, .qwen3, .qwen3_vl, .qwen3_5, .gemma, .bitnet => {
            const suffix = if (is_attn) "input_layernorm.weight" else "post_attention_layernorm.weight";
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.{s}", .{ layer, suffix }) catch return error.NameTooLong;
            const base_w = try getModelWeight(cb, config, name);
            defer cb.free(base_w);
            const w = try adjustDecoderNormWeight(cb, allocator, config, base_w, dim, .hidden);
            defer if (w != base_w) cb.free(w);
            if (cb.decoderWorkspace()) |workspace| {
                if (config.hasQwen35VisionArchitectureContract()) {
                    if (try workspace.layerNorm(cb, hidden, w, dim, config.norm_eps)) |assigned| return assigned;
                }
            }
            return cb.rmsNorm(hidden, w, dim, config.norm_eps);
        },
        .gpt2 => {
            const suffix = if (is_attn) "ln_1" else "ln_2";
            const w_name = std.fmt.bufPrint(buf, "h.{d}.{s}.weight", .{ layer, suffix }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, w_name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "h.{d}.{s}.bias", .{ layer, suffix }) catch return error.NameTooLong;
            const b = try getModelWeight(cb, config, b_name);
            defer cb.free(b);
            return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
        },
        .gpt_neo => {
            const suffix = if (is_attn) "ln_1" else "ln_2";
            const w_name = std.fmt.bufPrint(buf, "h.{d}.{s}.weight", .{ layer, suffix }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, w_name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "h.{d}.{s}.bias", .{ layer, suffix }) catch return error.NameTooLong;
            const b = try getModelWeight(cb, config, b_name);
            defer cb.free(b);
            return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
        },
        .phi => {
            const suffix = if (is_attn) "input_layernorm.weight" else "post_attention_layernorm.weight";
            const w_name = std.fmt.bufPrint(buf, "model.layers.{d}.{s}", .{ layer, suffix }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, w_name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "model.layers.{d}.{s}", .{ layer, @as([]const u8, if (is_attn) "input_layernorm.bias" else "post_attention_layernorm.bias") }) catch return error.NameTooLong;
            const b = try getModelWeight(cb, config, b_name);
            defer cb.free(b);
            return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
        },
        .gptj, .gpt_neox => {
            const suffix = if (is_attn) "input_layernorm.weight" else "post_attention_layernorm.weight";
            const w_name = std.fmt.bufPrint(buf, "model.layers.{d}.{s}", .{ layer, suffix }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, w_name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "model.layers.{d}.{s}", .{ layer, @as([]const u8, if (is_attn) "input_layernorm.bias" else "post_attention_layernorm.bias") }) catch return error.NameTooLong;
            const b = try getModelWeight(cb, config, b_name);
            defer cb.free(b);
            return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
        },
        else => {
            // Generic: try RMS norm first, fall back to layer norm
            if (config.norm_type == .rms_norm) {
                const name = std.fmt.bufPrint(buf, "model.layers.{d}.{s}", .{ layer, @as([]const u8, if (is_attn) "input_layernorm.weight" else "post_attention_layernorm.weight") }) catch return error.NameTooLong;
                const base_w = try getModelWeight(cb, config, name);
                defer cb.free(base_w);
                const w = try maybeAdjustNormWeight(cb, allocator, config, base_w, dim);
                defer if (w != base_w) cb.free(w);
                return cb.rmsNorm(hidden, w, dim, config.norm_eps);
            } else {
                const w_name = std.fmt.bufPrint(buf, "model.layers.{d}.{s}", .{ layer, @as([]const u8, if (is_attn) "input_layernorm.weight" else "post_attention_layernorm.weight") }) catch return error.NameTooLong;
                const w = try getModelWeight(cb, config, w_name);
                defer cb.free(w);
                const b_name = std.fmt.bufPrint(buf, "model.layers.{d}.{s}", .{ layer, @as([]const u8, if (is_attn) "input_layernorm.bias" else "post_attention_layernorm.bias") }) catch return error.NameTooLong;
                const b = try getModelWeight(cb, config, b_name);
                defer cb.free(b);
                return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
            }
        },
    }
}

pub fn applyFinalNorm(cb: *const ComputeBackend, allocator: std.mem.Allocator, config: Config, hidden: CT) !CT {
    return applyFinalNormWithCleanup(cb, allocator, config, hidden, null);
}

pub fn applyFinalNormWithCleanup(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
) !CT {
    return applyFinalNormInternal(cb, allocator, config, hidden, cleanup, false);
}

fn applyFinalNormInternal(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context,
    reuse_graph_input: bool,
) !CT {
    const dim = config.hidden_size;
    switch (config.family) {
        .deepseek_v4 => {
            var runtime_adapter = DeepSeekV4RuntimeAdapter.init(cb, config);
            const headed = try deepseek_v4.applyHyperHeadFallback(cb, allocator, config, runtime_adapter.runtime(), hidden);
            defer if (headed != hidden) freeTensorWithCleanup(cb, headed, cleanup);
            const base_w = try getModelWeight(cb, config, "model.norm.weight");
            defer freeTensorWithCleanup(cb, base_w, cleanup);
            const w = try maybeAdjustNormWeight(cb, allocator, config, base_w, dim);
            defer if (w != base_w) freeTensorWithCleanup(cb, w, cleanup);
            return cb.rmsNorm(headed, w, dim, config.norm_eps);
        },
        .llama, .mistral, .qwen2, .qwen3, .qwen3_vl, .qwen3_5, .gemma, .bitnet => {
            const base_w = try getModelWeight(cb, config, "model.norm.weight");
            defer freeTensorWithCleanup(cb, base_w, cleanup);
            const w = try adjustDecoderNormWeight(cb, allocator, config, base_w, dim, .hidden);
            defer if (w != base_w) freeTensorWithCleanup(cb, w, cleanup);
            if (cb.decoderWorkspace()) |workspace| {
                if (reuse_graph_input) {
                    if (try workspace.finalNorm(cb, hidden, w, dim, config.norm_eps)) |assigned| return assigned;
                }
            }
            const result = try cb.rmsNorm(hidden, w, dim, config.norm_eps);
            return result;
        },
        .gpt2 => {
            const w = try cb.getWeight("ln_f.weight");
            defer freeTensorWithCleanup(cb, w, cleanup);
            const b = try cb.getWeight("ln_f.bias");
            defer freeTensorWithCleanup(cb, b, cleanup);
            return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
        },
        .gpt_neo => {
            const w = try cb.getWeight("ln_f.weight");
            defer freeTensorWithCleanup(cb, w, cleanup);
            const b = try cb.getWeight("ln_f.bias");
            defer freeTensorWithCleanup(cb, b, cleanup);
            return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
        },
        .phi => {
            const w = try getModelWeight(cb, config, "model.norm.weight");
            defer freeTensorWithCleanup(cb, w, cleanup);
            const b = try getModelWeight(cb, config, "model.norm.bias");
            defer freeTensorWithCleanup(cb, b, cleanup);
            return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
        },
        .gptj, .gpt_neox => {
            const w = try getModelWeight(cb, config, "model.norm.weight");
            defer freeTensorWithCleanup(cb, w, cleanup);
            const b = try getModelWeight(cb, config, "model.norm.bias");
            defer freeTensorWithCleanup(cb, b, cleanup);
            return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
        },
        else => {
            // Try common patterns
            if (try optionalModelWeight(cb, config, "model.norm.weight")) |base_w| {
                defer freeTensorWithCleanup(cb, base_w, cleanup);
                const w = try maybeAdjustNormWeight(cb, allocator, config, base_w, dim);
                defer if (w != base_w) freeTensorWithCleanup(cb, w, cleanup);
                return cb.rmsNorm(hidden, w, dim, config.norm_eps);
            }
            if (try optionalWeight(cb, "ln_f.weight")) |w| {
                defer freeTensorWithCleanup(cb, w, cleanup);
                const b = try cb.getWeight("ln_f.bias");
                defer freeTensorWithCleanup(cb, b, cleanup);
                return cb.layerNorm(hidden, w, b, dim, config.norm_eps);
            }
            return error.MissingFinalNormWeight;
        },
    }
}

fn applyBitNetAttentionSubNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.attn_sub_norm.weight", .{layer}) catch return error.NameTooLong;
    const base_w = try getModelWeight(cb, config, name);
    defer cb.free(base_w);
    const w = try maybeAdjustNormWeight(cb, allocator, config, base_w, config.hidden_size);
    defer if (w != base_w) cb.free(w);
    return cb.rmsNorm(hidden, w, config.hidden_size, config.norm_eps);
}

fn applyGemmaPostAttentionNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    return (try applyOptionalAdjustedRmsNormByNames(cb, allocator, config, hidden, config.hidden_size, &.{
        std.fmt.bufPrint(buf, "model.layers.{d}.post_attention_layernorm.weight", .{layer}) catch return error.NameTooLong,
    })) orelse hidden;
}

fn applyGemmaPostAttentionNormResidual(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    residual: CT,
    layer: usize,
    buf: *[256]u8,
) !?CT {
    return try applyOptionalAdjustedRmsNormAddResidualByNames(cb, allocator, config, hidden, residual, config.hidden_size, &.{
        std.fmt.bufPrint(buf, "model.layers.{d}.post_attention_layernorm.weight", .{layer}) catch return error.NameTooLong,
    });
}

fn applyGemmaFfnPreNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    var primary_buf: [256]u8 = undefined;
    const primary = std.fmt.bufPrint(&primary_buf, "model.layers.{d}.pre_feedforward_layernorm.weight", .{layer}) catch return error.NameTooLong;
    const fallback = std.fmt.bufPrint(buf, "model.layers.{d}.post_attention_layernorm.weight", .{layer}) catch return error.NameTooLong;
    return (try applyOptionalAdjustedRmsNormByNames(cb, allocator, config, hidden, config.hidden_size, &.{ primary, fallback })) orelse error.MissingLayerNormWeight;
}

fn applyGemmaFfnPostNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    return (try applyOptionalAdjustedRmsNormByNames(cb, allocator, config, hidden, config.hidden_size, &.{
        std.fmt.bufPrint(buf, "model.layers.{d}.post_feedforward_layernorm.weight", .{layer}) catch return error.NameTooLong,
    })) orelse hidden;
}

fn applyGemmaFfnPostNormResidual(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    residual: CT,
    layer: usize,
    buf: *[256]u8,
) !?CT {
    return try applyOptionalAdjustedRmsNormAddResidualByNames(cb, allocator, config, hidden, residual, config.hidden_size, &.{
        std.fmt.bufPrint(buf, "model.layers.{d}.post_feedforward_layernorm.weight", .{layer}) catch return error.NameTooLong,
    });
}

/// Gemma 4: post-norm for the shared expert FFN sublayer (post_ffw_norm_1).
fn applyGemmaSharedFfnPostNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    var primary_buf: [256]u8 = undefined;
    const primary = std.fmt.bufPrint(&primary_buf, "model.layers.{d}.post_feedforward_layernorm_1.weight", .{layer}) catch return error.NameTooLong;
    const fallback = std.fmt.bufPrint(buf, "model.layers.{d}.post_feedforward_layernorm.weight", .{layer}) catch return error.NameTooLong;
    return (try applyOptionalAdjustedRmsNormByNames(cb, allocator, config, hidden, config.hidden_size, &.{ primary, fallback })) orelse hidden;
}

/// Gemma 4: pre-norm for the MoE routed expert sublayer (pre_ffw_norm_2).
fn applyGemmaMoeFfnPreNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    return (try applyOptionalAdjustedRmsNormByNames(cb, allocator, config, hidden, config.hidden_size, &.{
        std.fmt.bufPrint(buf, "model.layers.{d}.pre_feedforward_layernorm_2.weight", .{layer}) catch return error.NameTooLong,
    })) orelse error.MissingLayerNormWeight;
}

fn applyGemmaParallelFfnPreNorms(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    rows: usize,
) !?ops.RmsNormTripleResult {
    const ordered_prefill = cb.kind() == .metal and rows > 32 and rows <= 896 and
        gemma4_runtime.isQualifiedA4bArchitecture(config) and
        getenvBool("ANTFLY_INFERENCE_METAL_PREFILL_ORDERED_TRIPLE_RMS") and
        !@import("../util/resident_experts.zig").scheduleOff("parallel_ffn_norms");
    if (!ordered_prefill and !a4bParallelFfnFusionEnabled(
        cb,
        config,
        "parallel_ffn_norms",
    )) return null;

    var shared_primary_buf: [256]u8 = undefined;
    var shared_fallback_buf: [256]u8 = undefined;
    const shared_primary = std.fmt.bufPrint(
        &shared_primary_buf,
        "model.layers.{d}.pre_feedforward_layernorm.weight",
        .{layer},
    ) catch return error.NameTooLong;
    const shared_fallback = std.fmt.bufPrint(
        &shared_fallback_buf,
        "model.layers.{d}.post_attention_layernorm.weight",
        .{layer},
    ) catch return error.NameTooLong;
    const shared_weight = (try getAdjustedNormWeightByNames(
        cb,
        allocator,
        config,
        config.hidden_size,
        &.{ shared_primary, shared_fallback },
    )) orelse return null;
    defer cb.free(shared_weight);

    var routed_buf: [256]u8 = undefined;
    const routed_name = std.fmt.bufPrint(
        &routed_buf,
        "model.layers.{d}.pre_feedforward_layernorm_2.weight",
        .{layer},
    ) catch return error.NameTooLong;
    const routed_weight = (try getAdjustedNormWeightByNames(
        cb,
        allocator,
        config,
        config.hidden_size,
        &.{routed_name},
    )) orelse return null;
    defer cb.free(routed_weight);

    var router_buf: [256]u8 = undefined;
    const router_name = std.fmt.bufPrint(
        &router_buf,
        "model.layers.{d}.block_sparse_moe.gate.input_scale",
        .{layer},
    ) catch return error.NameTooLong;
    const router_weight = getModelWeight(cb, config, router_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => return null,
        else => return err,
    };
    defer cb.free(router_weight);

    return cb.rmsNormTriple(
        hidden,
        shared_weight,
        routed_weight,
        router_weight,
        config.hidden_size,
        config.norm_eps,
    );
}

/// Gemma 4: post-norm for the MoE routed expert sublayer (post_ffw_norm_2).
fn applyGemmaMoeFfnPostNorm(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    layer: usize,
    buf: *[256]u8,
) !CT {
    return (try applyOptionalAdjustedRmsNormByNames(cb, allocator, config, hidden, config.hidden_size, &.{
        std.fmt.bufPrint(buf, "model.layers.{d}.post_feedforward_layernorm_2.weight", .{layer}) catch return error.NameTooLong,
    })) orelse hidden;
}

fn applyGemmaParallelFfnPostResidual(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    shared: CT,
    routed: CT,
    residual: CT,
    layer: usize,
) !?CT {
    if (!a4bParallelFfnFusionEnabled(
        cb,
        config,
        "parallel_ffn_post_fusion",
    )) return null;

    var shared_primary_buf: [256]u8 = undefined;
    var shared_fallback_buf: [256]u8 = undefined;
    const shared_primary = std.fmt.bufPrint(
        &shared_primary_buf,
        "model.layers.{d}.post_feedforward_layernorm_1.weight",
        .{layer},
    ) catch return error.NameTooLong;
    const shared_fallback = std.fmt.bufPrint(
        &shared_fallback_buf,
        "model.layers.{d}.post_feedforward_layernorm.weight",
        .{layer},
    ) catch return error.NameTooLong;
    const shared_weight = (try getAdjustedNormWeightByNames(
        cb,
        allocator,
        config,
        config.hidden_size,
        &.{ shared_primary, shared_fallback },
    )) orelse return null;
    defer cb.free(shared_weight);

    var routed_buf: [256]u8 = undefined;
    const routed_name = std.fmt.bufPrint(
        &routed_buf,
        "model.layers.{d}.post_feedforward_layernorm_2.weight",
        .{layer},
    ) catch return error.NameTooLong;
    const routed_weight = (try getAdjustedNormWeightByNames(
        cb,
        allocator,
        config,
        config.hidden_size,
        &.{routed_name},
    )) orelse return null;
    defer cb.free(routed_weight);

    var combined_buf: [256]u8 = undefined;
    const combined_name = std.fmt.bufPrint(
        &combined_buf,
        "model.layers.{d}.post_feedforward_layernorm.weight",
        .{layer},
    ) catch return error.NameTooLong;
    const combined_weight = (try getAdjustedNormWeightByNames(
        cb,
        allocator,
        config,
        config.hidden_size,
        &.{combined_name},
    )) orelse return null;
    defer cb.free(combined_weight);

    return cb.parallelFfnPostResidual(&.{
        .shared = shared,
        .shared_weight = shared_weight,
        .routed = routed,
        .routed_weight = routed_weight,
        .combined_weight = combined_weight,
        .residual = residual,
        .dim = config.hidden_size,
        .eps = config.norm_eps,
    });
}

fn applyOptionalAdjustedRmsNormByNames(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    dim: usize,
    names: []const []const u8,
) !?CT {
    const weight = (try getAdjustedNormWeightByNames(cb, allocator, config, dim, names)) orelse return null;
    defer cb.free(weight);
    return try cb.rmsNorm(hidden, weight, dim, config.norm_eps);
}

fn getAdjustedNormWeightByNames(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    dim: usize,
    names: []const []const u8,
) !?CT {
    for (names) |name| {
        const base_weight = getModelWeight(cb, config, name) catch |err| switch (err) {
            error.MissingWeight, error.WeightNotFound => continue,
            else => return err,
        };
        const adjusted_weight = maybeAdjustNormWeight(cb, allocator, config, base_weight, dim) catch |err| {
            cb.free(base_weight);
            return err;
        };
        if (adjusted_weight != base_weight) cb.free(base_weight);
        return adjusted_weight;
    }
    return null;
}

fn applyOptionalAdjustedRmsNormAddResidualByNames(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    residual: CT,
    dim: usize,
    names: []const []const u8,
) !?CT {
    for (names) |name| {
        const base_w = getModelWeight(cb, config, name) catch |err| switch (err) {
            error.MissingWeight, error.WeightNotFound => continue,
            else => return err,
        };
        defer cb.free(base_w);
        const w = try maybeAdjustNormWeight(cb, allocator, config, base_w, dim);
        defer if (w != base_w) cb.free(w);
        return try cb.rmsNormAddTensor(hidden, w, residual, dim, config.norm_eps);
    }
    return null;
}

// --- Attention projection helpers ---

fn attnProject(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    in_dim: u32,
    out_dim: u32,
    layer: usize,
    proj: []const u8, // "q", "k", "v"
    buf: *[256]u8,
) !CT {
    switch (config.family) {
        .llama, .mistral, .gemma, .bitnet => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, name);
            defer cb.free(w);
            const projected = try cb.linearNoBias(input, w, total, in_dim, out_dim);
            return projected;
        },
        .qwen2 => {
            // Qwen2 q/k/v_proj carry biases (unlike LLaMA/Mistral/Gemma).
            const w_name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, w_name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.bias", .{ layer, proj }) catch return error.NameTooLong;
            const b = try getModelWeight(cb, config, b_name);
            defer cb.free(b);
            return cb.linear(input, w, b, total, in_dim, out_dim);
        },
        .qwen3, .qwen3_vl, .qwen3_5 => {
            // Qwen3 dropped the q/k/v_proj biases that Qwen2 had. QK-norm is
            // applied separately in maybeApplyQKHeadNorm before RoPE.
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, name);
            defer cb.free(w);
            if (cb.decoderWorkspace()) |workspace| {
                if (config.hasQwen35VisionArchitectureContract()) {
                    const projection: ops.DecoderWorkspace.AttentionProjection =
                        if (std.mem.eql(u8, proj, "q")) .query else if (std.mem.eql(u8, proj, "k")) .key else .value;
                    if (try workspace.inputProjection(cb, input, w, total, in_dim, out_dim, .{ .attention = projection })) |assigned| return assigned;
                }
            }
            return cb.linearNoBias(input, w, total, in_dim, out_dim);
        },
        .gpt2 => {
            // Try individual projections first (common in modern GPT-2 checkpoints)
            const w_name = std.fmt.bufPrint(buf, "h.{d}.attn.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            if (try optionalWeight(cb, w_name)) |w| {
                defer cb.free(w);
                const b_name = std.fmt.bufPrint(buf, "h.{d}.attn.{s}_proj.bias", .{ layer, proj }) catch return error.NameTooLong;
                const b = try getModelWeight(cb, config, b_name);
                defer cb.free(b);
                return cb.linear(input, w, b, total, in_dim, out_dim);
            } else {
                // Fused c_attn: single [3*hidden, hidden] weight + [3*hidden] bias
                return fusedCAttnProject(cb, allocator, input, total, in_dim, out_dim, layer, proj, buf);
            }
        },
        .gpt_neo => {
            const w_name = std.fmt.bufPrint(buf, "h.{d}.attn.attention.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, w_name);
            defer cb.free(w);

            const b_name = std.fmt.bufPrint(buf, "h.{d}.attn.attention.{s}_proj.bias", .{ layer, proj }) catch return error.NameTooLong;
            if (try optionalWeight(cb, b_name)) |b| {
                defer cb.free(b);
                return cb.linear(input, w, b, total, in_dim, out_dim);
            } else {
                return cb.linearNoBias(input, w, total, in_dim, out_dim);
            }
        },
        .phi => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.bias", .{ layer, proj }) catch return error.NameTooLong;
            const b = try getModelWeight(cb, config, b_name);
            defer cb.free(b);
            return cb.linear(input, w, b, total, in_dim, out_dim);
        },
        .gptj, .gpt_neox => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.bias", .{ layer, proj }) catch return error.NameTooLong;
            if (try optionalWeight(cb, b_name)) |b| {
                defer cb.free(b);
                return cb.linear(input, w, b, total, in_dim, out_dim);
            } else {
                return cb.linearNoBias(input, w, total, in_dim, out_dim);
            }
        },
        else => {
            // Generic: try no-bias first (most common for modern models)
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, name);
            defer cb.free(w);
            return cb.linearNoBias(input, w, total, in_dim, out_dim);
        },
    }
}

fn attnProjectPair(
    cb: *const ComputeBackend,
    config: Config,
    input: CT,
    total: usize,
    in_dim: u32,
    out_dim: u32,
    layer: usize,
    proj_a: []const u8,
    proj_b: []const u8,
    buf: *[256]u8,
) !ops.LinearNoBiasPairResult {
    switch (config.family) {
        .llama, .mistral, .gemma, .bitnet => {
            const name_a = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.{s}_proj.weight", .{ layer, proj_a }) catch return error.NameTooLong;
            const w_a = try getModelWeight(cb, config, name_a);
            defer cb.free(w_a);
            var second_buf: [256]u8 = undefined;
            const name_b = std.fmt.bufPrint(&second_buf, "model.layers.{d}.self_attn.{s}_proj.weight", .{ layer, proj_b }) catch return error.NameTooLong;
            const w_b = try getModelWeight(cb, config, name_b);
            defer cb.free(w_b);
            debug_timing_stats.attention_project_pair_calls += 1;
            return cb.linearNoBiasPair(input, w_a, w_b, total, in_dim, out_dim);
        },
        else => return error.UnsupportedTensorType,
    }
}

/// Split a fused c_attn weight [3*hidden, hidden] into Q/K/V chunks and project.
fn fusedCAttnProject(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    input: CT,
    total: usize,
    in_dim: u32,
    out_dim: u32,
    layer: usize,
    proj: []const u8,
    buf: *[256]u8,
) !CT {
    const chunk_idx: usize = if (std.mem.eql(u8, proj, "q")) 0 else if (std.mem.eql(u8, proj, "k")) 1 else 2;

    // Load fused weight [3*out_dim, in_dim] and bias [3*out_dim]
    const fused_w_name = std.fmt.bufPrint(buf, "h.{d}.attn.c_attn.weight", .{layer}) catch return error.NameTooLong;
    const fused_w = try cb.getWeight(fused_w_name);
    defer cb.free(fused_w);
    const fused_b_name = std.fmt.bufPrint(buf, "h.{d}.attn.c_attn.bias", .{layer}) catch return error.NameTooLong;
    const fused_b = try cb.getWeight(fused_b_name);
    defer cb.free(fused_b);
    if (layer == 0) {
        try maybeDebugTensor(cb, allocator, "layer0_c_attn_weight", fused_w);
        try maybeDebugTensor(cb, allocator, "layer0_c_attn_bias", fused_b);
    }

    if (cb.kind() == .graph) {
        const fused_out_dim: usize = @as(usize, out_dim) * 3;
        const projected = try cb.linear(input, fused_w, fused_b, total, in_dim, fused_out_dim);
        defer cb.free(projected);
        const start = chunk_idx * @as(usize, out_dim);
        return cb.sliceLastDim(projected, start, start + @as(usize, out_dim));
    }

    // Convert to f32 for slicing
    const w_data = try cb.toFloat32(fused_w, allocator);
    defer allocator.free(w_data);
    const b_data = try cb.toFloat32(fused_b, allocator);
    defer allocator.free(b_data);

    // Slice weight: row [chunk_idx*out_dim .. (chunk_idx+1)*out_dim] of [3*out_dim, in_dim]
    const w_slice = try allocator.alloc(f32, out_dim * in_dim);
    defer allocator.free(w_slice);
    const row_start = chunk_idx * out_dim;
    for (0..out_dim) |r| {
        @memcpy(w_slice[r * in_dim ..][0..in_dim], w_data[(row_start + r) * in_dim ..][0..in_dim]);
    }

    // Slice bias: [chunk_idx*out_dim .. (chunk_idx+1)*out_dim]
    const b_slice = try allocator.alloc(f32, out_dim);
    defer allocator.free(b_slice);
    @memcpy(b_slice, b_data[row_start..][0..out_dim]);

    // Wrap as CT and do linear
    const w_shape = [_]i32{ @intCast(out_dim), @intCast(in_dim) };
    const w_ct = try cb.fromFloat32Shape(w_slice, &w_shape);
    defer cb.free(w_ct);
    const b_shape = [_]i32{@intCast(out_dim)};
    const b_ct = try cb.fromFloat32Shape(b_slice, &b_shape);
    defer cb.free(b_ct);
    if (layer == 0 and chunk_idx == 0) {
        try maybeDebugTensor(cb, allocator, "layer0_c_attn_q_weight", w_ct);
        try maybeDebugTensor(cb, allocator, "layer0_c_attn_q_bias", b_ct);
    }

    return cb.linear(input, w_ct, b_ct, total, in_dim, out_dim);
}

fn attnOutputProject(
    cb: *const ComputeBackend,
    _: std.mem.Allocator,
    config: Config,
    input: CT,
    total: usize,
    in_dim: u32,
    out_dim: u32,
    layer: usize,
    buf: *[256]u8,
) !CT {
    switch (config.family) {
        .llama, .mistral, .qwen2, .qwen3, .qwen3_vl, .qwen3_5, .gemma, .bitnet => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.o_proj.weight", .{layer}) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, name);
            defer cb.free(w);
            if (config.hasQwen35VisionArchitectureContract()) return layerAttentionProjection(cb, input, w, total, in_dim, out_dim);
            return cb.linearNoBias(input, w, total, in_dim, out_dim);
        },
        .gpt2 => {
            const w_name = std.fmt.bufPrint(buf, "h.{d}.attn.c_proj.weight", .{layer}) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, w_name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "h.{d}.attn.c_proj.bias", .{layer}) catch return error.NameTooLong;
            const b = try getModelWeight(cb, config, b_name);
            defer cb.free(b);
            return cb.linear(input, w, b, total, in_dim, out_dim);
        },
        .gpt_neo => {
            const w_name = std.fmt.bufPrint(buf, "h.{d}.attn.attention.out_proj.weight", .{layer}) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, w_name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "h.{d}.attn.attention.out_proj.bias", .{layer}) catch return error.NameTooLong;
            if (try optionalWeight(cb, b_name)) |b| {
                defer cb.free(b);
                return cb.linear(input, w, b, total, in_dim, out_dim);
            } else {
                return cb.linearNoBias(input, w, total, in_dim, out_dim);
            }
        },
        .gptj, .gpt_neox => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.o_proj.weight", .{layer}) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, name);
            defer cb.free(w);
            const b_name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.o_proj.bias", .{layer}) catch return error.NameTooLong;
            if (try optionalWeight(cb, b_name)) |b| {
                defer cb.free(b);
                return cb.linear(input, w, b, total, in_dim, out_dim);
            } else {
                return cb.linearNoBias(input, w, total, in_dim, out_dim);
            }
        },
        else => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.o_proj.weight", .{layer}) catch return error.NameTooLong;
            const w = try getModelWeight(cb, config, name);
            defer cb.free(w);
            return cb.linearNoBias(input, w, total, in_dim, out_dim);
        },
    }
}

/// Resolve traced parameter names with the checkpoint's tied heads, optional
/// scales and omitted projections. Execution/task schedulers do not own these
/// artifact conventions. Returned handles transfer to the caller.
pub fn getTracedWeight(allocator: std.mem.Allocator, cb: *const ComputeBackend, config: *const Config, name: []const u8) !CT {
    const weight = if (config.weight_prefix.len != 0 and std.mem.startsWith(u8, name, "model."))
        getModelWeight(cb, config.*, name)
    else
        cb.getWeight(name);
    return weight catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => {
            if (std.mem.eql(u8, name, "lm_head.weight")) {
                return switch (config.family) {
                    .gpt2 => cb.getWeight("wte.weight"),
                    .llama, .mistral, .qwen2, .qwen3, .qwen3_5, .gemma, .phi => getEmbeddingWeight(cb, config.*),
                    else => (try optionalWeight(cb, "model.embed_tokens.weight")) orelse try cb.getWeight("wte.weight"),
                };
            }
            var fallback_buf: [128]u8 = undefined;
            if (tracedOmittedValueProjection(config, name, &fallback_buf)) |fallback_name| {
                return cb.getWeight(fallback_name);
            }
            if (tracedOptionalRouterScale(name)) {
                const ones = try allocator.alloc(f32, config.hidden_size);
                defer allocator.free(ones);
                @memset(ones, 1.0);
                const shape = [_]i32{@intCast(config.hidden_size)};
                return cb.fromFloat32Shape(ones, &shape);
            }
            if (tracedOptionalExpertScale(config, name)) {
                const ones = try allocator.alloc(f32, config.num_local_experts);
                defer allocator.free(ones);
                @memset(ones, 1.0);
                const shape = [_]i32{@intCast(config.num_local_experts)};
                return cb.fromFloat32Shape(ones, &shape);
            }
            return err;
        },
        else => return err,
    };
}

fn tracedOptionalRouterScale(name: []const u8) bool {
    const prefix = "model.layers.";
    const suffix = ".block_sparse_moe.gate.input_scale";
    return std.mem.startsWith(u8, name, prefix) and std.mem.endsWith(u8, name, suffix);
}

fn tracedOptionalExpertScale(config: *const Config, name: []const u8) bool {
    if (config.num_local_experts == 0) return false;
    const prefix = "model.layers.";
    const suffix = ".block_sparse_moe.expert_output_scale";
    return std.mem.startsWith(u8, name, prefix) and std.mem.endsWith(u8, name, suffix);
}

fn tracedOmittedValueProjection(config: *const Config, name: []const u8, buf: *[128]u8) ?[]const u8 {
    const prefix = "model.layers.";
    const suffix = ".self_attn.v_proj.weight";
    if (!std.mem.startsWith(u8, name, prefix) or !std.mem.endsWith(u8, name, suffix)) return null;
    const layer_text = name[prefix.len .. name.len - suffix.len];
    const layer = std.fmt.parseInt(usize, layer_text, 10) catch return null;
    if (!config.layerOmitsVProj(layer)) return null;
    return std.fmt.bufPrint(buf, "model.layers.{d}.self_attn.k_proj.weight", .{layer}) catch null;
}

test "traced weight adapter preserves tied heads optional scales and declared projection aliases" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &store);
    var compute = native_compute_mod.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };
    try putDenseTestWeight(a, &store, "model.embed_tokens.weight", &.{ 1, 4 }, &.{ 1, 2, 3, 4 });
    try putDenseTestWeight(a, &store, "model.layers.0.self_attn.k_proj.weight", &.{ 1, 4 }, &.{ 5, 6, 7, 8 });
    try putDenseTestWeight(a, &store, "decoder.layers.0.norm.weight", &.{4}, &.{ 9, 10, 11, 12 });
    const Check = struct {
        fn run(allocator: std.mem.Allocator, backend: *const ComputeBackend, config: *const Config, name: []const u8, expected_shape: []const i64, expected: []const f32) !void {
            const tensor = try getTracedWeight(allocator, backend, config, name);
            defer backend.free(tensor);
            const shape = try backend.tensorShape(tensor, allocator);
            defer allocator.free(shape);
            const values = try backend.toFloat32(tensor, allocator);
            defer allocator.free(values);
            try std.testing.expectEqualSlices(i64, expected_shape, shape);
            try std.testing.expectEqualSlices(f32, expected, values);
        }
    };
    var config = Config{ .family = .llama, .hidden_size = 4, .num_local_experts = 3 };
    try Check.run(a, &cb, &config, "lm_head.weight", &.{ 1, 4 }, &.{ 1, 2, 3, 4 });
    try Check.run(a, &cb, &config, "model.layers.0.block_sparse_moe.gate.input_scale", &.{4}, &.{ 1, 1, 1, 1 });
    try Check.run(a, &cb, &config, "model.layers.0.block_sparse_moe.expert_output_scale", &.{3}, &.{ 1, 1, 1 });
    config.weight_prefix = "decoder";
    try Check.run(a, &cb, &config, "model.layers.0.norm.weight", &.{4}, &.{ 9, 10, 11, 12 });
    config = .{ .family = .gemma, .hidden_size = 4, .sliding_window = 64, .sliding_window_pattern = 1, .attention_k_eq_v = true, .global_head_dim = 4 };
    try Check.run(a, &cb, &config, "model.layers.0.self_attn.v_proj.weight", &.{ 1, 4 }, &.{ 5, 6, 7, 8 });
    config.attention_k_eq_v = false;
    try std.testing.expectError(error.MissingWeight, getTracedWeight(a, &cb, &config, "model.layers.0.self_attn.v_proj.weight"));
}

// --- FFN weight helpers ---

fn maybePrefixedModelName(config: Config, name: []const u8, buf: *[256]u8) ![]const u8 {
    if (config.weight_prefix.len == 0) return name;
    if (!std.mem.startsWith(u8, name, "model.")) return name;
    return std.fmt.bufPrint(buf, "{s}.{s}", .{ config.weight_prefix, name["model.".len..] });
}

/// Only a genuine missing checkpoint tensor licenses an alias or optional
/// weight. Allocation, cancellation, unsupported data and IO failures retain
/// their original errors instead of selecting a different model/kernel.
fn isMissingWeight(err: anyerror) bool {
    return err == error.MissingWeight or err == error.WeightNotFound;
}

fn optionalWeight(cb: *const ComputeBackend, name: []const u8) !?CT {
    return cb.getWeight(name) catch |err| {
        if (isMissingWeight(err)) return null;
        return err;
    };
}

fn optionalModelWeight(cb: *const ComputeBackend, config: Config, name: []const u8) !?CT {
    return getModelWeight(cb, config, name) catch |err| {
        if (isMissingWeight(err)) return null;
        return err;
    };
}

pub fn getModelWeight(cb: *const ComputeBackend, config: Config, name: []const u8) !CT {
    if (config.weight_prefix.len != 0 and std.mem.startsWith(u8, name, "model.")) {
        var buf: [256]u8 = undefined;
        const prefixed = try maybePrefixedModelName(config, name, &buf);
        return cb.getWeight(prefixed);
    }
    return getModelWeightUnprefixedFallback(cb, name);
}

/// Gather-only weights retain raw quantized storage instead of allocating
/// matrix panels for every vocabulary row (notably Gemma's PLE table).
pub fn getModelEmbeddingWeight(cb: *const ComputeBackend, config: Config, name: []const u8) !CT {
    if (config.weight_prefix.len != 0 and std.mem.startsWith(u8, name, "model.")) {
        var buf: [256]u8 = undefined;
        const prefixed = try maybePrefixedModelName(config, name, &buf);
        return cb.getEmbeddingWeight(prefixed);
    }
    return getModelEmbeddingWeightUnprefixed(cb, name);
}

pub fn getPerLayerEmbeddingWeight(cb: *const ComputeBackend, config: Config) !CT {
    return getModelEmbeddingWeight(cb, config, "model.per_layer_input.per_layer_token_embd.weight") catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => getModelEmbeddingWeight(cb, config, "model.embed_tokens_per_layer.weight"),
        else => err,
    };
}

fn getModelEmbeddingWeightUnprefixed(cb: *const ComputeBackend, name: []const u8) !CT {
    return cb.getEmbeddingWeight(name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => if (modelPrefixStrippedName(name)) |stripped| cb.getEmbeddingWeight(stripped) else err,
        else => err,
    };
}

fn getModelWeightUnprefixedFallback(cb: *const ComputeBackend, name: []const u8) !CT {
    return cb.getWeight(name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => if (modelPrefixStrippedName(name)) |stripped| cb.getWeight(stripped) else err,
        else => err,
    };
}

fn modelPrefixStrippedName(name: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, name, "model.")) return null;
    return name["model.".len..];
}

test "model weight fallback strips model prefix for bare Jina/Qwen backbones" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqualStrings("embed_tokens.weight", modelPrefixStrippedName("model.embed_tokens.weight") orelse return error.MissingFallback);
    try std.testing.expectEqualStrings("layers.0.self_attn.q_proj.weight", modelPrefixStrippedName("model.layers.0.self_attn.q_proj.weight") orelse return error.MissingFallback);
    try std.testing.expect(modelPrefixStrippedName("embed_tokens.weight") == null);
}

pub fn getFFNWeight(cb: *const ComputeBackend, config: Config, layer: usize, proj: []const u8, buf: *[256]u8) !CT {
    switch (config.family) {
        .llama, .mistral, .qwen2, .qwen3, .qwen3_vl, .qwen3_5, .gemma, .bitnet => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.mlp.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            return getModelWeight(cb, config, name);
        },
        .gpt2 => {
            // GPT-2: h.N.mlp.c_fc.weight / h.N.mlp.c_proj.weight
            const suffix = if (std.mem.eql(u8, proj, "fc1")) "c_fc" else "c_proj";
            const name = std.fmt.bufPrint(buf, "h.{d}.mlp.{s}.weight", .{ layer, suffix }) catch return error.NameTooLong;
            return getModelWeight(cb, config, name);
        },
        .gpt_neo => {
            const suffix = if (std.mem.eql(u8, proj, "fc1")) "c_fc" else "c_proj";
            const name = std.fmt.bufPrint(buf, "h.{d}.mlp.{s}.weight", .{ layer, suffix }) catch return error.NameTooLong;
            return getModelWeight(cb, config, name);
        },
        .gptj, .gpt_neox => {
            const suffix = if (std.mem.eql(u8, proj, "fc1")) "fc1_proj" else "fc2_proj";
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.mlp.{s}.weight", .{ layer, suffix }) catch return error.NameTooLong;
            return getModelWeight(cb, config, name);
        },
        else => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.mlp.{s}_proj.weight", .{ layer, proj }) catch return error.NameTooLong;
            return getModelWeight(cb, config, name);
        },
    }
}

fn getMoeRouterWeight(cb: *const ComputeBackend, config: Config, layer: usize, buf: *[256]u8) !CT {
    const primary = std.fmt.bufPrint(buf, "model.layers.{d}.block_sparse_moe.gate.weight", .{layer}) catch return error.NameTooLong;
    return getModelWeight(cb, config, primary);
}

fn optionalMoeExpertWeight(cb: *const ComputeBackend, config: Config, layer: usize, expert_index: usize, proj: []const u8, buf: *[256]u8) !?CT {
    return getMoeExpertWeight(cb, config, layer, expert_index, proj, buf) catch |err| {
        if (isMissingWeight(err)) return null;
        return err;
    };
}

fn getMoeExpertWeight(cb: *const ComputeBackend, config: Config, layer: usize, expert_index: usize, proj: []const u8, buf: *[256]u8) !CT {
    const packed_name = std.fmt.bufPrint(buf, "model.layers.{d}.block_sparse_moe.packed.{s}.weight", .{ layer, proj }) catch return error.NameTooLong;
    return getModelWeight(cb, config, packed_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => {
            const primary = std.fmt.bufPrint(buf, "model.layers.{d}.block_sparse_moe.experts.{d}.{s}.weight", .{ layer, expert_index, proj }) catch return error.NameTooLong;
            return getModelWeight(cb, config, primary);
        },
        else => err,
    };
}

fn prefetchMoeExperts(cb: *const ComputeBackend, layer: usize, expert_indices: []const u32, expert_scores: []const u32, buf: *[256]u8) void {
    if (cb.vtable.moeLinearNoBias != null and cb.vtable.moeScatterAdd != null) return;
    for (expert_indices, 0..) |expert_index, rank| {
        const score = if (rank < expert_scores.len) expert_scores[rank] else 0;
        const expert_hint = prefetchHintForExpertPrediction(expert_indices.len, rank, score);
        prefetchMoeExpertWeight(cb, layer, expert_index, "w1", expert_hint + 3, buf);
        prefetchMoeExpertWeight(cb, layer, expert_index, "w2", expert_hint + 1, buf);
        prefetchMoeExpertWeight(cb, layer, expert_index, "w3", expert_hint + 2, buf);
    }
}

fn prefetchGemmaCudaLayerWeights(cb: *const ComputeBackend, config: Config, layer: usize, hint: u32) void {
    if (cb.kind() != .cuda or config.family != .gemma or layer >= config.num_hidden_layers) return;
    var buf: [256]u8 = undefined;
    prefetchFormattedModelWeight(cb, config, &buf, hint, "model.layers.{d}.input_layernorm.weight", .{layer});
    prefetchFormattedModelWeight(cb, config, &buf, hint, "model.layers.{d}.post_attention_layernorm.weight", .{layer});
    prefetchFormattedModelWeight(cb, config, &buf, hint, "model.layers.{d}.pre_feedforward_layernorm.weight", .{layer});
    prefetchFormattedModelWeight(cb, config, &buf, hint / 2 + 1, "model.layers.{d}.post_feedforward_layernorm.weight", .{layer});
    prefetchFormattedModelWeight(cb, config, &buf, hint + 4, "model.layers.{d}.self_attn.q_proj.weight", .{layer});
    prefetchFormattedModelWeight(cb, config, &buf, hint + 4, "model.layers.{d}.self_attn.k_proj.weight", .{layer});
    if (!config.layerOmitsVProj(layer)) {
        prefetchFormattedModelWeight(cb, config, &buf, hint + 4, "model.layers.{d}.self_attn.v_proj.weight", .{layer});
    }
    prefetchFormattedModelWeight(cb, config, &buf, hint + 2, "model.layers.{d}.self_attn.o_proj.weight", .{layer});
    prefetchFormattedModelWeight(cb, config, &buf, hint + 3, "model.layers.{d}.mlp.gate_proj.weight", .{layer});
    prefetchFormattedModelWeight(cb, config, &buf, hint + 3, "model.layers.{d}.mlp.up_proj.weight", .{layer});
    prefetchFormattedModelWeight(cb, config, &buf, hint + 1, "model.layers.{d}.mlp.down_proj.weight", .{layer});
}

fn prefetchGemmaCudaLayerWindow(cb: *const ComputeBackend, config: Config, first_layer: usize) void {
    if (cb.kind() != .cuda or config.family != .gemma or first_layer >= config.num_hidden_layers) return;
    const lookahead = gemmaCudaPrefetchLookaheadLayers();
    for (0..lookahead) |offset| {
        const layer = first_layer + offset;
        if (layer >= config.num_hidden_layers) break;
        const offset_usize: usize = offset;
        const priority_drop: usize = @min(offset_usize, @as(usize, 7)) * @as(usize, 12);
        const base_hint: u32 = @intCast(@max(@as(usize, 16), @as(usize, 112) - priority_drop));
        prefetchGemmaCudaLayerWeights(cb, config, layer, base_hint);
    }
}

fn prefetchFormattedModelWeight(cb: *const ComputeBackend, config: Config, buf: *[256]u8, hint: u32, comptime fmt: []const u8, args: anytype) void {
    const name = std.fmt.bufPrint(buf, fmt, args) catch return;
    if (config.weight_prefix.len != 0 and std.mem.startsWith(u8, name, "model.")) {
        var prefixed_buf: [256]u8 = undefined;
        const prefixed = maybePrefixedModelName(config, name, &prefixed_buf) catch return;
        cb.prefetchWeightHint(prefixed, hint);
        return;
    }
    cb.prefetchWeightHint(name, hint);
}

fn prefetchMoeExpertWeight(cb: *const ComputeBackend, layer: usize, expert_index: u32, proj: []const u8, hint: u32, buf: *[256]u8) void {
    const name = std.fmt.bufPrint(buf, "model.layers.{d}.block_sparse_moe.experts.{d}.{s}.weight", .{ layer, expert_index, proj }) catch return;
    cb.prefetchWeightHint(name, hint);
}

fn prefetchHintForExpertPrediction(total: usize, rank: usize, score: u32) u32 {
    const clamped_rank = @min(rank, total);
    const remaining = total -| clamped_rank;
    const rank_hint: usize = @max(@as(usize, 1), remaining * 16);
    const score_hint: usize = @min(@as(usize, score), 255);
    return @intCast(rank_hint + score_hint);
}

fn getFFNBias(cb: *const ComputeBackend, config: Config, layer: usize, proj: []const u8, buf: *[256]u8) !CT {
    switch (config.family) {
        .gpt2, .gpt_neo => {
            const suffix = if (std.mem.eql(u8, proj, "fc1")) "c_fc" else "c_proj";
            const name = std.fmt.bufPrint(buf, "h.{d}.mlp.{s}.bias", .{ layer, suffix }) catch return error.NameTooLong;
            return getModelWeight(cb, config, name);
        },
        .gptj, .gpt_neox => {
            const suffix = if (std.mem.eql(u8, proj, "fc1")) "fc1_proj" else "fc2_proj";
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.mlp.{s}.bias", .{ layer, suffix }) catch return error.NameTooLong;
            return getModelWeight(cb, config, name);
        },
        else => {
            const name = std.fmt.bufPrint(buf, "model.layers.{d}.mlp.{s}_proj.bias", .{ layer, proj }) catch return error.NameTooLong;
            return getModelWeight(cb, config, name);
        },
    }
}

pub fn getLayerOutputScaleWeight(
    cb: *const ComputeBackend,
    config: Config,
    layer: usize,
) !?CT {
    var name_buf: [256]u8 = undefined;
    const scale_name = std.fmt.bufPrint(&name_buf, "model.layers.{d}.per_layer_input.layer_output_scale.weight", .{layer}) catch return error.NameTooLong;
    return getModelWeight(cb, config, scale_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => blk: {
            var fallback_buf: [256]u8 = undefined;
            const fallback = std.fmt.bufPrint(&fallback_buf, "model.layers.{d}.layer_scalar", .{layer}) catch return error.NameTooLong;
            // The per-layer output scale is a Gemma 4 tensor. Gemma 3 carries neither
            // name, and this returns an optional precisely so callers can skip the
            // scale; propagating MissingWeight here failed every Gemma 3 prefill.
            break :blk getModelWeight(cb, config, fallback) catch |fallback_err| switch (fallback_err) {
                error.MissingWeight, error.WeightNotFound => null,
                else => return fallback_err,
            };
        },
        else => return err,
    };
}

/// Apply per-layer output scale (HF: self.layer_scalar / skip_scale).
/// Multiplies hidden by a scalar loaded from layer_output_scale.weight.
/// Returns the input unchanged if the weight is ~1.0.
pub fn applyLayerOutputScale(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    total: usize,
    hidden_size: usize,
    layer: usize,
) !CT {
    if (config.family == .gemma and disableGemma4LayerOutputScaleDebug()) return hidden;

    const scale_w = (try getLayerOutputScaleWeight(cb, config, layer)) orelse return hidden;

    if (cb.kind() == .graph) {
        // Graph tracing: always emit the multiply. Avoid toFloat32 which
        // creates a spurious graph output and, via the fused_to_float32
        // pass-through, aliases the weight handle — causing use-after-free
        // when ExecutionResult.deinit frees the output.
        const result = try cb.residualScale(hidden, scale_w);
        cb.free(scale_w);
        cb.free(hidden);
        return result;
    }

    if (cb.vtable.reshape2d != null) {
        // GPU path: keep the scalar multiply on device. Downloading the scalar
        // every layer to check for ~1.0 introduces synchronization in the hot
        // path and is more expensive than the multiply we would skip.
        const result = try cb.residualScale(hidden, scale_w);
        cb.free(scale_w);
        cb.free(hidden);
        return result;
    }

    // CPU fallback (native — no GPU sync penalty).
    defer cb.free(scale_w);
    const scale_data = try cb.toFloat32(scale_w, allocator);
    defer allocator.free(scale_data);
    const scale_val = scale_data[0];

    if (std.math.approxEqAbs(f32, scale_val, 1.0, 1e-6)) return hidden;

    const data = try cb.toFloat32(hidden, allocator);
    defer allocator.free(data);
    for (data) |*v| v.* *= scale_val;

    const shape = [_]i32{ @intCast(total), @intCast(hidden_size) };
    const result = try cb.fromFloat32Shape(data, &shape);
    cb.free(hidden);
    return result;
}

pub fn addLayerOutputScaledBranch(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    branch: CT,
    residual: CT,
    total: usize,
    hidden_size: usize,
    layer: usize,
) !CT {
    if (config.family == .gemma and disableGemma4LayerOutputScaleDebug()) return cb.residualAdd(branch, residual);

    const scale_w = (try getLayerOutputScaleWeight(cb, config, layer)) orelse return cb.residualAdd(branch, residual);
    defer cb.free(scale_w);

    if (try cb.residualAddScale(branch, residual, scale_w)) |scaled| return scaled;

    if (cb.vtable.reshape2d != null or cb.kind() == .graph) {
        const branch_scaled = try cb.multiply(branch, scale_w);
        defer cb.free(branch_scaled);
        return try cb.residualAdd(branch_scaled, residual);
    }

    const scale_data = try cb.toFloat32(scale_w, allocator);
    defer allocator.free(scale_data);
    const scale_val = scale_data[0];
    if (std.math.approxEqAbs(f32, scale_val, 1.0, 1e-6)) return cb.residualAdd(branch, residual);

    const branch_data = try cb.toFloat32(branch, allocator);
    defer allocator.free(branch_data);
    const residual_data = try cb.toFloat32(residual, allocator);
    defer allocator.free(residual_data);
    if (branch_data.len != residual_data.len) return error.InvalidTensorShape;
    const output = try allocator.alloc(f32, branch_data.len);
    defer allocator.free(output);
    for (branch_data, residual_data, output) |branch_value, residual_value, *out| {
        out.* = branch_value * scale_val + residual_value;
    }

    const shape = [_]i32{ @intCast(total), @intCast(hidden_size) };
    return try cb.fromFloat32Shape(output, &shape);
}

// --- Per-Layer Embeddings (PLE) ---

/// Pre-compute combined PLE vectors for all layers at once.
/// Returns a CPU f32 array of [total * ple_hidden_size * num_hidden_layers], or null if PLE is disabled.
///
/// HF reference (Gemma4TextModel):
///   token_path  = embed_tokens_per_layer(input_ids) * sqrt(ple_dim)   # ScaledWordEmbedding
///   context_path = per_layer_model_projection(hidden) * (1/sqrt(hidden_size))
///   context_path = RMSNorm(context_path, per_layer_projection_norm)   # norm on ple_dim chunks
///   combined    = (context_path + token_path) * (1/sqrt(2))
pub fn computePleVectors(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_ids: []const i64,
    hidden: CT,
    total: usize,
) !?CT {
    if (!config.hasPle() or disablePleDebug()) return null;
    const ple_dim: usize = config.ple_hidden_size;
    const num_layers: usize = config.num_hidden_layers;
    const ple_total_dim: usize = ple_dim * num_layers;

    // Token-identity path: look up concatenated per-layer token embeddings,
    // then scale by sqrt(ple_dim) (Gemma4TextScaledWordEmbedding).
    const token_w = try getPerLayerEmbeddingWeight(cb, config);
    defer cb.free(token_w);
    const token_embd_raw = try cb.embeddingLookup(token_w, input_ids, total, ple_total_dim);
    defer cb.free(token_embd_raw);

    return try computePleVectorsFromTokenPath(cb, allocator, config, token_embd_raw, hidden, total, ple_dim, num_layers, ple_total_dim);
}

pub fn computePleVectorsFromTokenTensor(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    input_token: CT,
    hidden: CT,
    total: usize,
) !?CT {
    if (!config.hasPle() or disablePleDebug()) return null;
    const ple_dim: usize = config.ple_hidden_size;
    const num_layers: usize = config.num_hidden_layers;
    const ple_total_dim: usize = ple_dim * num_layers;

    const token_w = try getPerLayerEmbeddingWeight(cb, config);
    defer cb.free(token_w);

    if (try computePleVectorsFromTokenEmbeddingTensorPath(cb, allocator, config, token_w, input_token, hidden, total, ple_dim, num_layers, ple_total_dim)) |fused| {
        return fused;
    }

    const token_embd_raw = (try cb.embeddingLookupTensor(token_w, input_token, total, ple_total_dim)) orelse return null;
    defer cb.free(token_embd_raw);

    return try computePleVectorsFromTokenPath(cb, allocator, config, token_embd_raw, hidden, total, ple_dim, num_layers, ple_total_dim);
}

/// The offline qualification executable can observe the exact context-projection
/// input and select its baseline epsilon. Serving builds fold this to the model constant.
pub fn gemmaPleProjectionEpsilon(cb: *const ComputeBackend, hidden: CT, rows: usize, config: Config) !f32 {
    const root = @import("root");
    if (comptime @hasDecl(root, "qualifyGemmaPleProjection"))
        return root.qualifyGemmaPleProjection(cb, hidden, rows, config);
    return config.pleProjectionNormEps();
}

fn computePleVectorsFromTokenEmbeddingTensorPath(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    token_w: CT,
    input_token: CT,
    hidden: CT,
    total: usize,
    ple_dim: usize,
    num_layers: usize,
    ple_total_dim: usize,
) !?CT {
    if (cb.kind() != .cuda) return null;
    const proj_w = getModelWeight(cb, config, "model.per_layer_input.per_layer_model_proj.weight") catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => try getModelWeight(cb, config, "model.per_layer_model_projection.weight"),
        else => return err,
    };
    defer cb.free(proj_w);
    const projection_epsilon = try gemmaPleProjectionEpsilon(cb, hidden, total, config);
    const model_proj_raw = try cb.linearNoBias(hidden, proj_w, total, config.hidden_size, ple_total_dim);
    defer cb.free(model_proj_raw);

    const proj_norm_base_w = getModelWeight(cb, config, "model.per_layer_input.per_layer_proj_norm.weight") catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => try getModelWeight(cb, config, "model.per_layer_projection_norm.weight"),
        else => return err,
    };
    defer cb.free(proj_norm_base_w);
    const proj_norm_w = try maybeAdjustNormWeight(cb, allocator, config, proj_norm_base_w, ple_dim);
    defer if (proj_norm_w != proj_norm_base_w) cb.free(proj_norm_w);

    const embed_scale_val = @sqrt(@as(f32, @floatFromInt(ple_dim)));
    const combine_scale_val: f32 = 1.0 / @sqrt(2.0);
    if (try cb.rmsNormAddWeightedEmbeddingTensor(model_proj_raw, proj_norm_w, token_w, input_token, total, num_layers, ple_dim, projection_epsilon, embed_scale_val * combine_scale_val, combine_scale_val)) |fused| {
        return fused;
    }

    if (try cb.reshape2d(model_proj_raw, total * num_layers, ple_dim)) |reshaped| {
        defer cb.free(reshaped);

        const normed_flat = try cb.rmsNorm(reshaped, proj_norm_w, ple_dim, projection_epsilon);
        defer cb.free(normed_flat);

        const normed_proj = (try cb.reshape2d(normed_flat, total, ple_total_dim)) orelse
            return error.ReshapeFailed;
        defer cb.free(normed_proj);

        return try cb.addWeightedEmbeddingTensor(token_w, input_token, normed_proj, total, ple_total_dim, embed_scale_val * combine_scale_val, combine_scale_val);
    }

    return null;
}

fn computePleVectorsFromTokenPath(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    token_embd_raw: CT,
    hidden: CT,
    total: usize,
    ple_dim: usize,
    num_layers: usize,
    ple_total_dim: usize,
) !CT {

    // Context-aware path: project hidden → all-layer PLE space,
    // then scale by 1/sqrt(hidden_size).
    const proj_w = getModelWeight(cb, config, "model.per_layer_input.per_layer_model_proj.weight") catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => try getModelWeight(cb, config, "model.per_layer_model_projection.weight"),
        else => return err,
    };
    defer cb.free(proj_w);
    const projection_epsilon = try gemmaPleProjectionEpsilon(cb, hidden, total, config);
    const model_proj_raw = try cb.linearNoBias(hidden, proj_w, total, config.hidden_size, ple_total_dim);
    defer cb.free(model_proj_raw);

    // RMSNorm the projection on ple_dim-sized chunks (before combining with token path).
    // Metal fused rms_norm requires weight size == last dim. Reshape
    // [total, ple_total_dim] → [total*num_layers, ple_dim] so weight [ple_dim] matches,
    // then reshape back after normalization.
    const proj_norm_base_w = getModelWeight(cb, config, "model.per_layer_input.per_layer_proj_norm.weight") catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => try getModelWeight(cb, config, "model.per_layer_projection_norm.weight"),
        else => return err,
    };
    defer cb.free(proj_norm_base_w);
    const proj_norm_w = try maybeAdjustNormWeight(cb, allocator, config, proj_norm_base_w, ple_dim);
    defer if (proj_norm_w != proj_norm_base_w) cb.free(proj_norm_w);

    // GPU-native path: reshape → rmsNorm → reshape back → scale/combine on GPU.
    if (try cb.reshape2d(model_proj_raw, total * num_layers, ple_dim)) |reshaped| {
        defer cb.free(reshaped);

        const normed_flat = try cb.rmsNorm(reshaped, proj_norm_w, ple_dim, projection_epsilon);
        defer cb.free(normed_flat);

        const normed_proj = (try cb.reshape2d(normed_flat, total, ple_total_dim)) orelse
            return error.ReshapeFailed;
        defer cb.free(normed_proj);

        // HF: (RMSNorm(proj) + embed * sqrt(ple_dim)) * (1/sqrt(2))
        // Fold the pre-norm scale into epsilon: RMSNorm(x/sqrt(H), eps)
        // equals RMSNorm(x, H*eps), including low-variance projection rows.
        const embed_scale_val = @sqrt(@as(f32, @floatFromInt(ple_dim)));
        const combine_scale_val: f32 = 1.0 / @sqrt(2.0);
        if (try cb.addWeightedScalars(token_embd_raw, normed_proj, embed_scale_val * combine_scale_val, combine_scale_val)) |fused| {
            return fused;
        }

        const scale_shape = [_]i32{1};
        const combined = blk: {
            const embed_scale_ct = try cb.fromFloat32Shape(&[_]f32{embed_scale_val}, &scale_shape);
            defer cb.free(embed_scale_ct);
            if (try cb.addMultiplyScalarTensor(token_embd_raw, normed_proj, embed_scale_ct)) |fused| break :blk fused;
            const token_scaled = try cb.multiply(token_embd_raw, embed_scale_ct);
            defer cb.free(token_scaled);
            break :blk try cb.add(token_scaled, normed_proj);
        };
        defer cb.free(combined);

        if (try cb.multiplyScalar(combined, combine_scale_val)) |scaled| return scaled;

        const combine_ct = try cb.fromFloat32Shape(&[_]f32{combine_scale_val}, &scale_shape);
        defer cb.free(combine_ct);
        return try cb.multiply(combined, combine_ct);
    }

    // CPU fallback (native path): rmsNorm handles chunked dim natively.
    const normed_proj = try cb.rmsNorm(model_proj_raw, proj_norm_w, ple_dim, projection_epsilon);
    defer cb.free(normed_proj);

    const token_data = try cb.toFloat32(token_embd_raw, allocator);
    defer allocator.free(token_data);
    const proj_data = try cb.toFloat32(normed_proj, allocator);
    defer allocator.free(proj_data);

    const embed_scale = @sqrt(@as(f32, @floatFromInt(ple_dim)));
    const combine_scale: f32 = 1.0 / @sqrt(2.0);

    for (proj_data, 0..) |*v, i| {
        v.* = (token_data[i] * embed_scale + v.*) * combine_scale;
    }
    const result_shape = [_]i32{ @intCast(total), @intCast(ple_total_dim) };
    const result = try cb.fromFloat32Shape(proj_data, &result_shape);
    return result;
}

/// Apply PLE conditioning to a layer's hidden state.
/// ple_vectors is a CT of shape [total, ple_total_dim] from computePleVectors.
///
/// HF reference (Gemma4TextDecoderLayer):
///   gate    = act_fn(per_layer_input_gate(hidden))     # hidden_size → ple_dim, using config.hidden_activation
///   gated   = gate * per_layer_input                   # element-wise with PLE conditioning vector
///   proj    = per_layer_projection(gated)              # ple_dim → hidden_size
///   normed  = post_per_layer_input_norm(proj)          # RMSNorm on hidden_size
///   result  = hidden + normed                          # residual
pub fn applyPle(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: Config,
    hidden: CT,
    ple_vectors: CT,
    total: usize,
    layer: usize,
    output_scale: ?CT,
    buf: *[256]u8,
) !CT {
    const ple_dim: usize = config.ple_hidden_size;
    const hidden_size: usize = config.hidden_size;
    const ple_offset = layer * ple_dim;

    // 1. Gate: project hidden → ple_dim and apply the model's configured activation.
    const gate_name = std.fmt.bufPrint(buf, "model.layers.{d}.per_layer_input.inp_gate.weight", .{layer}) catch return error.NameTooLong;
    const gate_w = getModelWeight(cb, config, gate_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => blk: {
            var fallback_buf: [256]u8 = undefined;
            const fallback = std.fmt.bufPrint(&fallback_buf, "model.layers.{d}.per_layer_input_gate.weight", .{layer}) catch return error.NameTooLong;
            break :blk try getModelWeight(cb, config, fallback);
        },
        else => return err,
    };
    defer cb.free(gate_w);

    // 2. Element-wise multiply gate with this layer's PLE conditioning vector.
    const activation_kind = decoderRuntimeActivationKind(config.activation);
    const gated = if (try cb.linearNoBiasActivationSliceLastDim(hidden, gate_w, ple_vectors, total, hidden_size, ple_dim, ple_offset, activation_kind)) |fused| fused else blk: {
        const gate_proj = try cb.linearNoBias(hidden, gate_w, total, hidden_size, ple_dim);
        defer cb.free(gate_proj);
        const ple_ct = try cb.sliceLastDim(ple_vectors, ple_offset, ple_offset + ple_dim);
        defer cb.free(ple_ct);
        if (try cb.activationMultiply(gate_proj, ple_ct, activation_kind)) |fused| {
            break :blk fused;
        }
        const gate = try applyActivation(cb, config, gate_proj);
        defer cb.free(gate);
        break :blk try cb.multiply(gate, ple_ct);
    };
    defer cb.free(gated);

    // 3. Load projection and post-norm weights.
    var proj_buf: [256]u8 = undefined;
    const proj_name = std.fmt.bufPrint(&proj_buf, "model.layers.{d}.per_layer_input.proj.weight", .{layer}) catch return error.NameTooLong;
    const proj_w = getModelWeight(cb, config, proj_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => blk: {
            var fallback_buf: [256]u8 = undefined;
            const fallback = std.fmt.bufPrint(&fallback_buf, "model.layers.{d}.per_layer_projection.weight", .{layer}) catch return error.NameTooLong;
            break :blk try getModelWeight(cb, config, fallback);
        },
        else => return err,
    };
    defer cb.free(proj_w);

    var norm_name_buf: [256]u8 = undefined;
    const norm_name = std.fmt.bufPrint(&norm_name_buf, "model.layers.{d}.per_layer_input.post_norm.weight", .{layer}) catch return error.NameTooLong;
    const post_norm_base_w = getModelWeight(cb, config, norm_name) catch |err| switch (err) {
        error.MissingWeight, error.WeightNotFound => blk: {
            var fallback_buf: [256]u8 = undefined;
            const fallback = std.fmt.bufPrint(&fallback_buf, "model.layers.{d}.post_per_layer_input_norm.weight", .{layer}) catch return error.NameTooLong;
            break :blk try getModelWeight(cb, config, fallback);
        },
        else => return err,
    };
    defer cb.free(post_norm_base_w);
    const post_norm_w = try maybeAdjustNormWeight(cb, allocator, config, post_norm_base_w, hidden_size);
    defer if (post_norm_w != post_norm_base_w) cb.free(post_norm_w);

    // 4. Project back to hidden_size and apply post-PLE RMSNorm.
    const projected = try cb.linearNoBias(gated, proj_w, total, ple_dim, hidden_size);
    defer cb.free(projected);

    if (output_scale) |scale| {
        if (try cb.rmsNormAddOutputScaleTensor(projected, post_norm_w, hidden, scale, hidden_size, config.norm_eps)) |fused| {
            return fused;
        }
        if (try cb.rmsNormAddTensor(projected, post_norm_w, hidden, hidden_size, config.norm_eps)) |residual| {
            defer cb.free(residual);
            return try cb.residualScale(residual, scale);
        }
    } else if (try cb.rmsNormAddTensor(projected, post_norm_w, hidden, hidden_size, config.norm_eps)) |fused| {
        return fused;
    }

    const normed = try cb.rmsNorm(projected, post_norm_w, hidden_size, config.norm_eps);
    defer cb.free(normed);

    // 5. Residual add, then optional whole-layer output scale.
    if (output_scale) |scale| {
        const residual = try cb.residualAdd(hidden, normed);
        defer cb.free(residual);
        return try cb.residualScale(residual, scale);
    }

    const result = try cb.residualAdd(hidden, normed);
    return result;
}

// --- Activation helper ---

// `.gelu_new` is the tanh-approx GELU variant used by GGUF's
// `gelu_pytorch_tanh` metadata.
fn applyGeluNew(cb: *const ComputeBackend, input: CT) !CT {
    return cb.geluNew(input);
}

fn scaleMoeRouterInput(
    cb: *const ComputeBackend,
    config: Config,
    input: CT,
    hidden_size: usize,
    layer: usize,
    name_buf: *[256]u8,
    apply_hidden_scale: bool,
) !CT {
    const scale_name = std.fmt.bufPrint(name_buf, "model.layers.{d}.block_sparse_moe.gate.input_scale", .{layer}) catch return error.NameTooLong;
    const scale_w = getModelWeight(cb, config, scale_name) catch |err| {
        // Gemma 4's learned router scale is part of the architecture, not an
        // optional optimization. Other MoE families retain their legacy
        // unscaled fallback when no such tensor exists.
        if ((config.family == .gemma and config.usesMoe()) or !isMissingWeight(err)) return err;
        return input;
    };
    defer cb.free(scale_w);

    if (config.family == .gemma) {
        // Gemma 4 routing is independent of pre_feedforward_layernorm_2:
        // rms_norm(attention_residual) * router.scale / sqrt(hidden_size).
        // Folding router.scale into the RMSNorm weight saves one device op.
        const normed_scaled = try cb.rmsNorm(input, scale_w, hidden_size, config.norm_eps);
        if (!apply_hidden_scale) return normed_scaled;
        defer cb.free(normed_scaled);

        const inv_sqrt_hidden = 1.0 / @sqrt(@as(f32, @floatFromInt(hidden_size)));
        if (try cb.multiplyScalar(normed_scaled, inv_sqrt_hidden)) |result| return result;

        const scalar_shape = [_]i32{1};
        const scalar = try cb.fromFloat32Shape(&.{inv_sqrt_hidden}, &scalar_shape);
        defer cb.free(scalar);
        return cb.multiply(normed_scaled, scalar);
    }

    return cb.multiply(input, scale_w);
}

pub fn applyActivation(cb: *const ComputeBackend, config: Config, input: CT) !CT {
    return switch (config.activation) {
        .gelu => cb.gelu(input),
        .gelu_new => applyGeluNew(cb, input),
        .silu => cb.silu(input),
        .relu => cb.relu(input),
        .relu_squared => applyReluSquared(cb, input),
    };
}

pub fn decoderRuntimeActivationKind(activation: ActivationType) ops.DecoderRuntimeActivationKind {
    return switch (activation) {
        .gelu => .gelu,
        .gelu_new => .gelu_new,
        .silu => .silu,
        .relu => .relu,
        .relu_squared => .relu_squared,
    };
}

fn applyReluSquared(cb: *const ComputeBackend, input: CT) !CT {
    const relu = try cb.relu(input);
    defer cb.free(relu);
    return cb.multiply(relu, relu);
}

// --- Embedding weight helper ---

test "Gemma4 PLE context normalization preserves projection scale with nonzero epsilon" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &store);
    var compute = native_compute_mod.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const matrix = [_]f32{ 0.01, 0, 0, 0, 0, 0.02, 0, 0, 0, 0, 0.03, 0, 0, 0, 0, 0.04 };
    const tokens = [_]f32{ 0.2, -0.3, 0.4, -0.5, -0.1, 0.2, -0.3, 0.4 };
    const norm_weight = [_]f32{ 1.25, 0.75 };
    try putDenseTestWeight(a, &store, "model.embed_tokens_per_layer.weight", &.{ 2, 4 }, &tokens);
    try putDenseTestWeight(a, &store, "model.per_layer_model_projection.weight", &.{ 4, 4 }, &matrix);
    try putDenseTestWeight(a, &store, "model.per_layer_projection_norm.weight", &.{2}, &norm_weight);
    const hidden_values = [_]f32{ 0.5, -0.25, 0.125, -0.0625, 0.125, 0.25, -0.5, 0.0625 };
    const hidden = try cb.fromFloat32Shape(&hidden_values, &.{ 2, 4 });
    defer cb.free(hidden);
    for ([_]f32{ 0, 1e-6, 1e-3 }) |epsilon| {
        const cfg = Config{ .family = .gemma, .hidden_size = 4, .num_hidden_layers = 2, .ple_hidden_size = 2, .norm_eps = epsilon };
        const output = (try computePleVectors(&cb, a, cfg, &.{ 0, 1 }, hidden, 2)).?;
        defer cb.free(output);
        const values = try cb.toFloat32(output, a);
        defer a.free(values);
        // Independent literal reference: scale the projection before RMSNorm,
        // rather than using the production epsilon transformation.
        for (0..2) |row| for (0..2) |layer| {
            var scaled: [2]f32 = undefined;
            for (0..2) |d| {
                const col = layer * 2 + d;
                var dot: f32 = 0;
                for (0..4) |k| dot += hidden_values[row * 4 + k] * matrix[col * 4 + k];
                scaled[d] = dot / @sqrt(@as(f32, 4));
            }
            const inv = 1.0 / @sqrt((scaled[0] * scaled[0] + scaled[1] * scaled[1]) / 2 + epsilon);
            for (0..2) |d| {
                const i = row * 4 + layer * 2 + d;
                const expected = (scaled[d] * inv * norm_weight[d] + tokens[i] * @sqrt(@as(f32, 2))) / @sqrt(@as(f32, 2));
                try std.testing.expectApproxEqAbs(expected, values[i], 2e-6);
            }
        };
    }
}

test "gemma4 q attention scale is not duplicated for rope attention" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(attentionQueryRopeScale(0, 256) == null);
    try std.testing.expectEqual(@as(f32, 16.0), attentionQueryRopeScale(256, 256).?);

    const llama_cfg: Config = .{ .family = .llama };
    try std.testing.expect(!shouldScaleGemma4QBeforeAttention(llama_cfg, false));

    const gemma4_rope_cfg: Config = .{
        .family = .gemma,
        .position_encoding = .rope,
        .global_head_dim = 512,
    };
    try std.testing.expect(!shouldScaleGemma4QBeforeAttention(gemma4_rope_cfg, false));

    var gemma4_absolute_cfg = gemma4_rope_cfg;
    gemma4_absolute_cfg.position_encoding = .absolute;
    try std.testing.expect(shouldScaleGemma4QBeforeAttention(gemma4_absolute_cfg, false));
    try std.testing.expect(!shouldScaleGemma4QBeforeAttention(gemma4_absolute_cfg, true));
}

test "final logit softcap greedy argmax fast path policy is Gemma-only" {
    try built_architectures.skipUnless(.gpt);
    const uncapped: Config = .{};
    try std.testing.expect(canUseFastGreedyArgmaxForConfig(uncapped));

    const capped: Config = .{ .final_logit_softcapping = 30.0 };
    try std.testing.expect(!canUseFastGreedyArgmaxForConfig(capped));
    const gemma_capped: Config = .{
        .family = .gemma,
        .final_logit_softcapping = 30.0,
    };
    try std.testing.expect(canUseFastGreedyArgmaxForConfig(gemma_capped));

    var logits = [_]f32{ 1.0e20, 2.0e20 };
    try std.testing.expectEqual(@as(usize, 1), activations.argmax(&logits));
    applyFinalLogitSoftcap(capped, &logits);
    try std.testing.expectEqual(@as(f32, 30.0), logits[0]);
    try std.testing.expectEqual(@as(f32, 30.0), logits[1]);
    try std.testing.expectEqual(@as(usize, 0), activations.argmax(&logits));
}

test "Qwen 3.5 decode RoPE rotates each head's leading channels as the prompt's partial M-RoPE does" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };

    // Two rows of two heads of eight channels; the first four rotate.
    const rows = 2;
    const heads = 2;
    const head_dim = 8;
    const rope_dim = 4;
    const theta: f32 = 10_000.0;
    const offset = 5;
    var values: [rows * heads * head_dim]f32 = undefined;
    for (&values, 0..) |*value, index| value.* = @as(f32, @floatFromInt(index % 13)) * 0.25 - 1.0;
    const input = try cb.fromFloat32Shape(&values, &.{ rows, heads * head_dim });
    defer cb.free(input);
    const qwen35 = Config{ .family = .qwen3_5 };
    try std.testing.expect(rotatesHeadPrefix(qwen35, head_dim, rope_dim));
    try std.testing.expect(!rotatesHeadPrefix(qwen35, head_dim, head_dim));
    try std.testing.expect(!rotatesHeadPrefix(.{ .family = .gemma }, head_dim, rope_dim));

    const rotated = try applyUniformBatchRopeForLayer(&cb, qwen35, input, 1, rows, heads, head_dim, rope_dim, theta, 1.0, offset, false);
    defer cb.free(rotated);
    const got = try cb.toFloat32(rotated, allocator);
    defer allocator.free(got);
    // Channel j pairs with j + rope_dim / 2 inside the prefix; the rest is kept.
    for (0..rows) |row| for (0..heads) |head| {
        const base = (row * heads + head) * head_dim;
        for (0..rope_dim / 2) |j| {
            const frequency = 1.0 / std.math.pow(f32, theta, @as(f32, @floatFromInt(2 * j)) / @as(f32, @floatFromInt(rope_dim)));
            const angle = @as(f32, @floatFromInt(offset + row)) * frequency;
            const x0 = values[base + j];
            const x1 = values[base + j + rope_dim / 2];
            try std.testing.expectApproxEqAbs(x0 * @cos(angle) - x1 * @sin(angle), got[base + j], 1e-5);
            try std.testing.expectApproxEqAbs(x1 * @cos(angle) + x0 * @sin(angle), got[base + j + rope_dim / 2], 1e-5);
        }
        for (rope_dim..head_dim) |channel| try std.testing.expectEqual(values[base + channel], got[base + channel]);
    };

    // The prompt's keys: partial M-RoPE with all three axes at the text position.
    var positions: [3 * rows]u32 = undefined;
    for (0..3) |axis| for (0..rows) |row| {
        positions[axis * rows + row] = @intCast(offset + row);
    };
    const prompt = (try cb.partialMrope(input, rows, heads, head_dim, theta, 1.0, &positions, .{ 1, 1, 0 })).?;
    defer cb.free(prompt);
    const expected = try cb.toFloat32(prompt, allocator);
    defer allocator.free(expected);
    for (expected, got) |want, actual| try std.testing.expectApproxEqAbs(want, actual, 1e-5);

    // `ComputeBackend.rope` pairs across the head's halves (Gemma 4), which
    // is what the planned Qwen 3.5 step used before.
    const halves = try cb.rope(input, rows, head_dim, rope_dim, theta, 1.0, offset, false);
    defer cb.free(halves);
    const across = try cb.toFloat32(halves, allocator);
    defer allocator.free(across);
    try std.testing.expect(!std.mem.eql(f32, across, got));

    // Per-item offsets: each item's one row at its own position.
    const batched = try applyUniformBatchRopeForLayer(&cb, qwen35, input, 2, 1, heads, head_dim, rope_dim, theta, 1.0, offset, false);
    defer cb.free(batched);
    const per_item = try cb.toFloat32(batched, allocator);
    defer allocator.free(per_item);
    for (0..rows) |row| {
        const single = try cb.fromFloat32Shape(values[row * heads * head_dim ..][0 .. heads * head_dim], &.{ 1, heads * head_dim });
        defer cb.free(single);
        const one = try applyUniformBatchRopeForLayer(&cb, qwen35, single, 1, 1, heads, head_dim, rope_dim, theta, 1.0, offset, false);
        defer cb.free(one);
        const want = try cb.toFloat32(one, allocator);
        defer allocator.free(want);
        for (want, per_item[row * heads * head_dim ..][0 .. heads * head_dim]) |a, b| try std.testing.expectApproxEqAbs(a, b, 1e-6);
    }
}

test "uniform batched RoPE restarts positions for each item" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };

    const first_values = [_]f32{ 1.0, 0.0, 0.0, 1.0 };
    const second_values = [_]f32{ 2.0, 0.0, 0.0, 2.0 };
    const batched_values = first_values ++ second_values;
    const batched_input = try cb.fromFloat32Shape(&batched_values, &.{ 4, 2 });
    defer cb.free(batched_input);
    const first_input = try cb.fromFloat32Shape(&first_values, &.{ 2, 2 });
    defer cb.free(first_input);
    const second_input = try cb.fromFloat32Shape(&second_values, &.{ 2, 2 });
    defer cb.free(second_input);

    const batched = try applyUniformBatchRope(&cb, batched_input, 2, 2, 2, 2, 10_000.0, 1.0, 0, false);
    defer cb.free(batched);
    const first = try cb.rope(first_input, 2, 2, 2, 10_000.0, 1.0, 0, false);
    defer cb.free(first);
    const second = try cb.rope(second_input, 2, 2, 2, 10_000.0, 1.0, 0, false);
    defer cb.free(second);

    const batched_host = try cb.toFloat32(batched, allocator);
    defer allocator.free(batched_host);
    const first_host = try cb.toFloat32(first, allocator);
    defer allocator.free(first_host);
    const second_host = try cb.toFloat32(second, allocator);
    defer allocator.free(second_host);

    try std.testing.expectEqualSlices(f32, first_host, batched_host[0..first_host.len]);
    try std.testing.expectEqualSlices(f32, second_host, batched_host[first_host.len..]);
}

test "Gemma 4 router independently RMS-normalizes and hidden-scales its source" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };

    try putDenseTestWeight(
        allocator,
        &store,
        "model.layers.0.block_sparse_moe.gate.input_scale",
        &.{4},
        &.{ 2.0, 3.0, 4.0, 5.0 },
    );

    const source = try cb.fromFloat32Shape(&.{ 3.0, 4.0, 0.0, 0.0 }, &.{ 1, 4 });
    defer cb.free(source);
    const config: Config = .{
        .family = .gemma,
        .hidden_size = 4,
        .num_local_experts = 2,
        .num_experts_per_tok = 1,
        .norm_eps = 0.0,
    };
    var name_buf: [256]u8 = undefined;
    const router_input = try scaleMoeRouterInput(&cb, config, source, 4, 0, &name_buf, true);
    defer cb.free(router_input);
    const actual = try cb.toFloat32(router_input, allocator);
    defer allocator.free(actual);

    // rms([3, 4, 0, 0]) = 2.5, followed by learned scale and 1/sqrt(4).
    try std.testing.expectEqual(@as(usize, 4), actual.len);
    try std.testing.expectApproxEqAbs(@as(f32, 1.2), actual[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 2.4), actual[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), actual[2], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), actual[3], 1e-6);
}

test "Qwen3-VL attention requires and consumes explicit M-RoPE positions" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };

    const q = try cb.fromFloat32Shape(&.{ 1, 0, 0, 0, 1, 0, 1, 0, 0, 0, 1, 0 }, &.{ 2, 6 });
    defer cb.free(q);
    const k = try cb.fromFloat32Shape(&.{ 1, 0, 0, 0, 1, 0, 1, 0, 0, 0, 1, 0 }, &.{ 2, 6 });
    defer cb.free(k);
    const v = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6, 6, 5, 4, 3, 2, 1 }, &.{ 2, 6 });
    defer cb.free(v);

    var config: Config = .{
        .family = .qwen3_vl,
        .hidden_size = 6,
        .num_attention_heads = 1,
        .num_key_value_heads = 1,
        .attention_head_dim = 6,
        .position_encoding = .rope,
        .image_token_index = 100,
        .video_token_index = 101,
        .boi_token_index = 102,
        .eoi_token_index = 103,
        .vision_patch_size = 16,
        .vision_temporal_patch_size = 2,
        .vision_spatial_merge_size = 2,
        .vision_hidden_size = 4,
        .vision_out_hidden_size = 6,
        .vision_num_hidden_layers = 1,
        .vision_num_attention_heads = 1,
        .vision_intermediate_size = 8,
        .vision_num_position_embeddings = 4,
        .vision_deepstack_visual_indexes_len = 1,
        .mrope_interleaved = true,
        .mrope_section = .{ 1, 1, 1 },
    };
    config.vision_deepstack_visual_indexes[0] = 0;
    const positions = [_]u32{ 0, 4, 0, 7, 0, 9 };
    const dc: DecodeContext = .{
        .total_sequence_len = 2,
        .query_sequence_len = 2,
        .kv_sequence_len = 2,
        .mrope_positions = &positions,
    };

    const output = try applyAttention(&cb, config, q, k, v, 1, 2, 1, 1, 6, 0, 0, false, &dc);
    defer cb.free(output);
    const values = try cb.toFloat32(output, allocator);
    defer allocator.free(values);
    try std.testing.expectEqual(@as(usize, 12), values.len);
    for (values) |value| try std.testing.expect(std.math.isFinite(value));

    var missing_positions = dc;
    missing_positions.mrope_positions = null;
    try std.testing.expectError(
        error.Qwen3VlMropePositionsRequired,
        applyAttention(&cb, config, q, k, v, 1, 2, 1, 1, 6, 0, 0, false, &missing_positions),
    );
}

test "Qwen3-VL DeepStack adds features only to visual rows" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };
    const hidden = try cb.fromFloat32Shape(&.{ 1, 2, 10, 20, 100, 200 }, &.{ 3, 2 });
    defer cb.free(hidden);
    var config: Config = .{
        .family = .qwen3_vl,
        .hidden_size = 2,
        .vision_deepstack_visual_indexes_len = 1,
    };
    config.vision_deepstack_visual_indexes[0] = 5;
    const dc: DecodeContext = .{
        .total_sequence_len = 3,
        .query_sequence_len = 3,
        .kv_sequence_len = 3,
        .qwen3vl_visual_mask = &.{ false, true, false },
        .qwen3vl_deepstack_embeddings = &.{ 0.5, -1.0 },
        .qwen3vl_deepstack_layer_count = 1,
    };
    const result = (try applyQwen3VlDeepstack(&cb, allocator, config, hidden, 3, 0, &dc)) orelse return error.UnexpectedNull;
    defer cb.free(result);
    const values = try cb.toFloat32(result, allocator);
    defer allocator.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 10.5, 19, 100, 200 }, values);

    var bad = dc;
    bad.qwen3vl_visual_mask = &.{ true, true };
    try std.testing.expectError(error.InvalidDeepstackContext, applyQwen3VlDeepstack(&cb, allocator, config, hidden, 3, 0, &bad));
}

test "host grouped MoE result is accumulated once with and without request routing state" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var table = native_compute_mod.vtable_impl;
    table.moeScatterAdd = null;
    table.moeLinearNoBiasPair = null;
    table.moeLinearNoBias = struct {
        fn project(ctx: *anyopaque, req: *const ops.MoeLinearNoBiasRequest) anyerror!?CT {
            return try native_compute_mod.vtable_impl.linearNoBias(ctx, req.input, req.weight, req.rows, req.in_dim, req.out_dim);
        }
    }.project;
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &table };
    for ([_][]const u8{ "gate", "experts.0.w1", "experts.0.w2", "experts.0.w3" }) |name| {
        var buf: [128]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "model.layers.0.block_sparse_moe.{s}.weight", .{name});
        try putDenseTestWeight(allocator, &store, key, &.{ 1, 1 }, &.{1});
    }
    const config = Config{ .family = .gemma, .hidden_size = 1, .intermediate_size = 1, .num_local_experts = 1, .num_experts_per_tok = 1, .activation = .relu };
    const input = try cb.fromFloat32Shape(&.{ 2, 3 }, &.{ 2, 1 });
    defer cb.free(input);
    var routing = runtime.moe.runtime.MoeRuntime.init(allocator, null);
    defer routing.deinit();
    const dc = DecodeContext{ .moe_runtime = &routing, .total_sequence_len = 2, .query_sequence_len = 2, .kv_sequence_len = 2 };
    for ([_]?*const DecodeContext{ null, &dc }) |context| {
        var name_buf: [256]u8 = undefined;
        const out = try moeFeedForwardRoutedOnly(&cb, allocator, config, input, input, input, 2, 0, &name_buf, context);
        defer cb.free(out);
        const values = try cb.toFloat32(out, allocator);
        defer allocator.free(values);
        try std.testing.expectEqualSlices(f32, &.{ 4, 9 }, values);
    }

    // Force per-expert fallback with a hole in the directory and a different
    // expert order on the second row. Expert 2 triples its down projection.
    table.moeLinearNoBias = null;
    for ([_][]const u8{ "w1", "w2", "w3" }, [_]f32{ 1, 3, 1 }) |proj, value| {
        var buf: [128]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "model.layers.0.block_sparse_moe.experts.2.{s}.weight", .{proj});
        try putDenseTestWeight(allocator, &store, key, &.{ 1, 1 }, &.{value});
    }
    var ids = [_]u32{ 2, 0, 0, 2 };
    var weights = [_]f32{ 0.25, 0.75, 0.5, 0.5 };
    const routes = ops.MoeRouteSelection{ .expert_ids = &ids, .route_weights = &weights, .rows = 2, .top_k = 2 };
    var name_buf: [256]u8 = undefined;
    const out = try runMoeWithLocalBatches(&cb, allocator, config, null, routes, input, 2, 0, 3, 2, 1, 1, &name_buf, &.{ 1, 0, 2 }, 1);
    defer cb.free(out);
    const values = try cb.toFloat32(out, allocator);
    defer allocator.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 9, 31.5 }, values);
}

test "selectTopExperts picks correct top-k from 8 experts" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    const logits = [_]f32{ 1.0, 3.0, 0.5, 2.0, 4.0, 0.1, 0.2, 1.5 };
    const sel = try selectTopExperts(allocator, &logits, 2, 1.0);
    try std.testing.expectEqual(@as(usize, 2), sel.count);
    // top-1 should be index 4 (value 4.0), top-2 should be index 1 (value 3.0)
    try std.testing.expectEqual(@as(u32, 4), sel.indices[0]);
    try std.testing.expectEqual(@as(u32, 1), sel.indices[1]);
    // weights should be normalized to sum to 1.0
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), sel.weights[0] + sel.weights[1], 1e-5);
}

test "selectTopExperts applies a deferred positive router-logit scale" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    const logits = [_]f32{ 0.0, 2.0, 1.0 };
    const sel = try selectTopExperts(allocator, &logits, 2, 0.5);

    try std.testing.expectEqual(@as(u32, 1), sel.indices[0]);
    try std.testing.expectEqual(@as(u32, 2), sel.indices[1]);
    try std.testing.expectApproxEqAbs(@as(f32, 0.62245935), sel.weights[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.37754068), sel.weights[1], 1e-6);
}

test "host top-k keeps tie order across stack and heap workspace sizes" {
    try built_architectures.skipUnless(.gpt);
    const logits: [129]f32 = @splat(0);
    for ([_]usize{ 128, 129 }) |count| {
        const selected = try selectTopExperts(std.testing.allocator, logits[0..count], 8, 0.25);
        for (0..8) |i| {
            try std.testing.expectEqual(@as(u32, @intCast(i)), selected.indices[i]);
            try std.testing.expectApproxEqAbs(@as(f32, 0.125), selected.weights[i], 1e-6);
        }
    }
}

test "selectTopExperts handles 128 experts with top_k=8" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var logits: [128]f32 = undefined;
    for (&logits, 0..) |*v, i| {
        v.* = @floatFromInt(i);
    }
    // Highest values: 127, 126, 125, ..., 120
    const sel = try selectTopExperts(allocator, &logits, 8, 1.0);
    try std.testing.expectEqual(@as(usize, 8), sel.count);
    try std.testing.expectEqual(@as(u32, 127), sel.indices[0]);
    try std.testing.expectEqual(@as(u32, 126), sel.indices[1]);
    try std.testing.expectEqual(@as(u32, 120), sel.indices[7]);
    // weights should sum to 1.0
    var sum: f32 = 0.0;
    for (sel.weights[0..8]) |w| sum += w;
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), sum, 1e-5);
}

const DenseQwen3PrefillProbe = struct {
    const Failure = enum { none, decline_execute, decline_gather, tail_oom, submit_error, cancel_prepare, cancel_execute };
    tokens: [5]u8 = .{ 0, 1, 2, 3, 4 },
    freed: [5]bool = @splat(false),
    active: bool = false,
    cancelled: bool = false,
    cancels: usize = 0,
    submits: usize = 0,
    prepares: usize = 0,
    head_prepares: usize = 0,
    failure: Failure = .none,

    fn self(raw: *anyopaque) *@This() {
        return @ptrCast(@alignCast(raw));
    }
    fn kind(_: *anyopaque) ops.BackendKind {
        return .metal;
    }
    fn getWeight(raw: *anyopaque, _: []const u8) !CT {
        return &self(raw).tokens[0];
    }
    fn free(raw: *anyopaque, tensor: CT) void {
        const probe = self(raw);
        if (probe.active) @panic("Qwen3 prefill released a tensor before frame completion");
        for (&probe.tokens, 0..) |*token, i| {
            if (tensor == @as(CT, @ptrCast(token))) {
                if (probe.freed[i]) @panic("Qwen3 prefill released a tensor twice");
                probe.freed[i] = true;
                return;
            }
        }
        @panic("Qwen3 prefill released an unknown tensor");
    }
    fn embedding(raw: *anyopaque, weight: CT, _: []const i64, _: usize, _: usize) !CT {
        const probe = self(raw);
        try std.testing.expect(!probe.active);
        try std.testing.expect(weight == @as(CT, @ptrCast(&probe.tokens[0])));
        return &probe.tokens[1];
    }
    fn takeRows(raw: *anyopaque, request: *const ops.TakeRowsRequest) !?CT {
        const probe = self(raw);
        try std.testing.expect(probe.active);
        try std.testing.expect(request.input == @as(CT, @ptrCast(&probe.tokens[2])));
        try std.testing.expectEqual(@as(usize, 2), request.rows);
        try std.testing.expectEqualSlices(u32, &.{ 1, 3 }, request.row_ids);
        if (probe.failure == .decline_gather) return null;
        return &probe.tokens[3];
    }
    fn linear(raw: *anyopaque, input: CT, _: CT, rows: usize, _: usize, cols: usize) !CT {
        const probe = self(raw);
        try std.testing.expect(probe.active);
        try std.testing.expect(input == @as(CT, @ptrCast(&probe.tokens[3])));
        try std.testing.expectEqual(@as(usize, 2), rows);
        try std.testing.expectEqual(@as(usize, 1), cols);
        if (probe.failure == .tail_oom) return error.OutOfMemory;
        return &probe.tokens[4];
    }
    fn prepare(raw: *anyopaque, _: std.mem.Allocator, _: Config, _: usize, control: ?@import("../execution_control.zig").InferenceExecutionControl) !ops.DecoderRuntimePrepareReuseResult {
        const probe = self(raw);
        probe.prepares += 1;
        if (probe.failure == .cancel_prepare) {
            probe.cancelled = true;
            try control.?.check();
        }
        return .{ .prepared = true };
    }
    fn plan(_: *anyopaque, request: *const ops.DecoderRuntimePrefillFramePlanRequest) !bool {
        try std.testing.expectEqual(ops.DecoderRuntimeDecodeContract.qwen3_dense_text_prefill, request.contract);
        try std.testing.expect(!request.include_tail);
        return true;
    }
    fn prepareHead(raw: *anyopaque, request: *const ops.DecoderRuntimeEnsureLinearSlotRequest) !?usize {
        const probe = self(raw);
        try std.testing.expect(!probe.active);
        try std.testing.expect(probe.prepares > 0);
        try std.testing.expect(request.weight == @as(CT, @ptrCast(&probe.tokens[0])));
        try std.testing.expectEqual(@as(?CT, null), request.bias);
        try std.testing.expectEqual(@as(usize, 4), request.in_dim);
        try std.testing.expectEqual(@as(usize, 1), request.out_dim);
        probe.head_prepares += 1;
        return 123;
    }
    fn begin(raw: *anyopaque) !bool {
        const probe = self(raw);
        try std.testing.expect(!probe.active);
        probe.active = true;
        return true;
    }
    // A frame owner must report its active frame; submission scopes take
    // ownership only from backends that can (#1404).
    fn hasActive(raw: *anyopaque) bool {
        return self(raw).active;
    }
    fn execute(raw: *anyopaque, request: *const ops.DecoderRuntimeGraphCommandPlanFrameRequest) !bool {
        const probe = self(raw);
        try std.testing.expect(probe.active);
        try std.testing.expectEqual(@as(usize, 6), request.rows);
        request.output_hidden.* = &probe.tokens[2];
        if (probe.failure == .cancel_execute) {
            probe.cancelled = true;
            try request.execution_control.?.check();
        }
        return probe.failure != .decline_execute;
    }
    fn submit(raw: *anyopaque) !void {
        const probe = self(raw);
        try std.testing.expect(probe.active);
        if (probe.failure == .submit_error) return error.DeviceLost;
        probe.submits += 1;
        probe.active = false;
    }
    fn cancel(raw: *anyopaque) !void {
        const probe = self(raw);
        try std.testing.expect(probe.active);
        probe.cancels += 1;
        probe.active = false;
    }
    fn check(raw: ?*anyopaque) !void {
        if (self(raw.?).cancelled) return error.Cancelled;
    }
    fn vtable() ComputeBackend.VTable {
        var table = native_compute_mod.vtable_impl;
        table.backendKind = kind;
        table.getWeight = getWeight;
        table.freeTensor = free;
        table.embeddingLookup = embedding;
        table.takeRows = takeRows;
        table.linearNoBias = linear;
        table.regions.decoder.prepareOrReuseTextPrefill = prepare;
        table.regions.decoder.planPrefillFrame = plan;
        table.regions.decoder.ensureLinearSlot = prepareHead;
        table.regions.commands.beginFrame = begin;
        table.regions.commands.hasActiveFrame = hasActive;
        table.regions.decoder.executeGraphCommandPlanFrame = execute;
        table.regions.commands.submitAndWaitFrame = submit;
        table.regions.commands.cancelFrame = cancel;
        return table;
    }
    const config: Config = .{
        .family = .qwen3,
        .hidden_size = 4,
        .num_attention_heads = 1,
        .num_key_value_heads = 1,
        .num_hidden_layers = 1,
        .intermediate_size = 8,
        .norm_type = .rms_norm,
        .position_encoding = .rope,
        .activation = .silu,
    };
    const ids = [_]i64{ 1, 2, 0, 3, 0, 0 };
    const mask = [_]i64{ 1, 1, 0, 1, 0, 0 };
};

test "Qwen3 prepared prefill retains tensors through compact batched tail completion" {
    try built_architectures.skipUnless(.gpt);
    var probe = DenseQwen3PrefillProbe{};
    const table = DenseQwen3PrefillProbe.vtable();
    const cb = ComputeBackend{ .ptr = &probe, .vtable = &table };
    const result = (try tryDenseQwen3Prefill(&cb, std.testing.allocator, DenseQwen3PrefillProbe.config, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{
        .output_rows = &.{ 1, 3 },
        .score_weight = &probe.tokens[0],
    })) orelse return error.UnexpectedNull;
    try std.testing.expect(result == @as(CT, @ptrCast(&probe.tokens[4])));
    try std.testing.expectEqual(@as(usize, 1), probe.submits);
    try std.testing.expectEqual(@as(usize, 1), probe.head_prepares);
    try std.testing.expectEqual(@as(usize, 0), probe.cancels);
    try std.testing.expectEqualSlices(bool, &.{ true, true, true, true, false }, &probe.freed);
    cb.free(result);
    try std.testing.expect(probe.freed[4]);
}

test "Qwen3 prepared prefill compact head supports a backend without optional slot preparation" {
    try built_architectures.skipUnless(.gpt);
    var probe = DenseQwen3PrefillProbe{};
    var table = DenseQwen3PrefillProbe.vtable();
    table.regions.decoder.ensureLinearSlot = null;
    const cb = ComputeBackend{ .ptr = &probe, .vtable = &table };
    const result = (try tryDenseQwen3Prefill(&cb, std.testing.allocator, DenseQwen3PrefillProbe.config, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{
        .output_rows = &.{ 1, 3 },
        .score_weight = &probe.tokens[0],
    })) orelse return error.UnexpectedNull;
    defer cb.free(result);
    try std.testing.expectEqual(@as(usize, 0), probe.head_prepares);
    try std.testing.expectEqual(@as(usize, 1), probe.submits);
}

test "Qwen3 prepared prefill declines and errors cancel before release then recover" {
    try built_architectures.skipUnless(.gpt);
    const table = DenseQwen3PrefillProbe.vtable();
    inline for (.{ .decline_execute, .decline_gather, .tail_oom, .submit_error, .cancel_execute }) |failure| {
        var probe = DenseQwen3PrefillProbe{ .failure = failure };
        const cb = ComputeBackend{
            .ptr = &probe,
            .vtable = &table,
            .execution_control = .{ .ptr = &probe, .check_fn = DenseQwen3PrefillProbe.check },
        };
        const result = tryDenseQwen3Prefill(&cb, std.testing.allocator, DenseQwen3PrefillProbe.config, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{
            .output_rows = &.{ 1, 3 },
            .score_weight = &probe.tokens[0],
        });
        switch (failure) {
            .decline_execute, .decline_gather => try std.testing.expectEqual(@as(?CT, null), try result),
            .tail_oom => try std.testing.expectError(error.OutOfMemory, result),
            .submit_error => try std.testing.expectError(error.DeviceLost, result),
            .cancel_execute => try std.testing.expectError(error.Cancelled, result),
            else => unreachable,
        }
        try std.testing.expectEqual(@as(usize, 1), probe.cancels);
        try std.testing.expect(!probe.active);
        try std.testing.expect(probe.freed[0] and probe.freed[1] and probe.freed[2]);
        // A subsequent request on the same backend can own a fresh frame.
        probe.failure = .none;
        probe.cancelled = false;
        @memset(&probe.freed, false);
        const recovered = (try tryDenseQwen3Prefill(&cb, std.testing.allocator, DenseQwen3PrefillProbe.config, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{})) orelse return error.UnexpectedNull;
        cb.free(recovered);
        try std.testing.expectEqual(@as(usize, 1), probe.submits);
    }
}

test "Qwen3 prepared prefill forwards cold preparation cancellation and recovers" {
    try built_architectures.skipUnless(.gpt);
    var probe = DenseQwen3PrefillProbe{ .failure = .cancel_prepare };
    const table = DenseQwen3PrefillProbe.vtable();
    const cb = ComputeBackend{
        .ptr = &probe,
        .vtable = &table,
        .execution_control = .{ .ptr = &probe, .check_fn = DenseQwen3PrefillProbe.check },
    };
    try std.testing.expectError(error.Cancelled, tryDenseQwen3Prefill(&cb, std.testing.allocator, DenseQwen3PrefillProbe.config, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{}));
    try std.testing.expect(!probe.active);
    try std.testing.expectEqual(@as(usize, 0), probe.cancels);
    try std.testing.expectEqual(@as(usize, 0), probe.submits);
    probe.failure = .none;
    probe.cancelled = false;
    const recovered = (try tryDenseQwen3Prefill(&cb, std.testing.allocator, DenseQwen3PrefillProbe.config, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{})) orelse return error.UnexpectedNull;
    cb.free(recovered);
    try std.testing.expectEqual(@as(usize, 2), probe.prepares);
    try std.testing.expectEqual(@as(usize, 1), probe.submits);
}

test "Qwen3 prepared prefill rejects incompatible semantics masks and selected rows" {
    try built_architectures.skipUnless(.gpt);
    const base = DenseQwen3PrefillProbe.config;
    try std.testing.expect(denseQwen3PrefillEligible(base));
    inline for (.{ "num_attention_heads", "hidden_size", "num_hidden_layers", "intermediate_size" }) |field| {
        var changed = base;
        @field(changed, field) = 0;
        try std.testing.expect(!denseQwen3PrefillEligible(changed));
    }
    var changed = base;
    changed.norm_type = .layer_norm;
    try std.testing.expect(!denseQwen3PrefillEligible(changed));
    changed = base;
    changed.sliding_window = 32;
    try std.testing.expect(!denseQwen3PrefillEligible(changed));
    changed = base;
    changed.family = .qwen3_vl;
    try std.testing.expect(!denseQwen3PrefillEligible(changed));
    changed = base;
    changed.rope_freq_scale = std.math.nan(f32);
    try std.testing.expect(!denseQwen3PrefillEligible(changed));

    var probe = DenseQwen3PrefillProbe{};
    const table = DenseQwen3PrefillProbe.vtable();
    const cb = ComputeBackend{ .ptr = &probe, .vtable = &table };
    const invalid = [_]i32{ 0, 1, 1, 1, 0, 0 };
    try std.testing.expectEqual(@as(?CT, null), try tryDenseQwen3Prefill(&cb, std.testing.allocator, base, &DenseQwen3PrefillProbe.ids, &invalid, 2, 3, .{}));
    try std.testing.expectError(error.ShapeMismatch, tryDenseQwen3Prefill(&cb, std.testing.allocator, base, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{ .output_rows = &.{ 0, 3 } }));
    try std.testing.expectError(error.ShapeMismatch, tryDenseQwen3Prefill(&cb, std.testing.allocator, base, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{ .output_rows = &.{ 2, 3 } }));
    try std.testing.expectError(error.ShapeMismatch, tryDenseQwen3Prefill(&cb, std.testing.allocator, base, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{ .normalize_selected_rows = true }));
    try std.testing.expectError(error.ShapeMismatch, tryDenseQwen3Prefill(&cb, std.testing.allocator, base, &DenseQwen3PrefillProbe.ids, &DenseQwen3PrefillProbe.mask, 2, 3, .{ .output_rows = &.{ 1, 3 }, .score_weight = &probe.tokens[0], .normalize_selected_rows = true }));
    try std.testing.expectEqual(@as(usize, 0), probe.prepares);
}

test "Qwen3 reranker compact head scores unequal right-padded rows independently" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    const cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };
    try putDenseTestWeight(allocator, &store, "cls.output.weight", &.{ 2, 2 }, &.{ 3, 5, 1, 2 });
    const hidden = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, 999, 999, 5, 6, 999, 999, 999, 999 }, &.{ 6, 2 });
    defer cb.free(hidden);
    const rows = try activeFinalRowIndices(i32, allocator, &.{ 1, 1, 0, 1, 0, 0 }, 2, 3);
    defer allocator.free(rows);
    const scores = try qwen3RerankerLogitsFromHiddenRows(&cb, allocator, .{ .family = .qwen3, .hidden_size = 2 }, hidden, rows);
    defer allocator.free(scores);
    try std.testing.expectEqualSlices(f32, &.{ 18, 28 }, scores);
}

test "Qwen3-VL reranker selects only right-padded final active rows" {
    try built_architectures.skipUnless(.gpt);
    const mask = [_]i64{
        1, 1, 1, 0,
        1, 1, 0, 0,
    };
    const rows = try activeFinalRowIndices(
        i64,
        std.testing.allocator,
        &mask,
        2,
        4,
    );
    defer std.testing.allocator.free(rows);
    try std.testing.expectEqualSlices(i64, &.{ 2, 5 }, rows);

    const positions = try qwen3VlTextMropePositions(
        std.testing.allocator,
        &mask,
        2,
        4,
    );
    defer std.testing.allocator.free(positions);
    const expected_axis = [_]u32{ 0, 1, 2, 0, 0, 1, 0, 0 };
    try std.testing.expectEqualSlices(u32, &expected_axis, positions[0..8]);
    try std.testing.expectEqualSlices(u32, &expected_axis, positions[8..16]);
    try std.testing.expectEqualSlices(u32, &expected_axis, positions[16..24]);

    try std.testing.expectError(
        error.InvalidRerankerAttentionMask,
        activeFinalRowIndices(i64, std.testing.allocator, &.{ 0, 1 }, 1, 2),
    );
    try std.testing.expectError(
        error.InvalidRerankerAttentionMask,
        qwen3VlTextMropePositions(std.testing.allocator, &.{ 0, 1 }, 1, 2),
    );
    try std.testing.expectError(
        error.InvalidRerankerAttentionMask,
        activeFinalRowIndices(i64, std.testing.allocator, &.{ 0, 0 }, 1, 2),
    );
}

test "Qwen3 reranker prefers converted two-row classifier head" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(allocator, &store);
    var compute = native_compute_mod.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };

    try putDenseTestWeight(
        allocator,
        &store,
        "cls.output.weight",
        &.{ 2, 3 },
        &.{ 4.0, 6.0, 8.0, 1.0, 2.0, 3.0 },
    );
    const difference = try qwen3RerankerDifferenceWeight(
        &cb,
        allocator,
        .{ .family = .qwen3_vl, .hidden_size = 3 },
    );
    defer cb.free(difference);
    const actual = try cb.toFloat32(difference, allocator);
    defer allocator.free(actual);
    try std.testing.expectEqualSlices(f32, &.{ 3.0, 4.0, 5.0 }, actual);
}

pub fn getEmbeddingWeight(cb: *const ComputeBackend, config: Config) !CT {
    return switch (config.family) {
        .gpt2 => cb.getWeight("wte.weight"),
        .llama, .mistral, .qwen2, .qwen3, .qwen3_vl, .qwen3_5, .gemma, .bitnet, .phi => getModelWeight(cb, config, "model.embed_tokens.weight"),
        else => (try optionalModelWeight(cb, config, "model.embed_tokens.weight")) orelse try cb.getWeight("wte.weight"),
    };
}

pub fn getLmHeadWeight(cb: *const ComputeBackend, config: Config) !CT {
    if (config.weight_tying) {
        return try getEmbeddingWeight(cb, config);
    }
    return (try optionalWeight(cb, "lm_head.weight")) orelse try getEmbeddingWeight(cb, config);
}

test "LightOnOCR3 DeltaNet gated norm uses its scale directly without a plus-one shift" {
    try built_architectures.skipUnless(.gpt);
    var data = [_]f32{ 3, 4 };
    const gate = [_]f32{ 1, 2 };
    const weight = [_]f32{ 0.5, 2 };
    qwen35RmsNormGatedHost(&data, &gate, &weight, 1e-6, 1, 1, 2);
    const inv_rms = 1.0 / @sqrt(@as(f32, 12.5 + 1e-6));
    try std.testing.expectApproxEqAbs(@as(f32, 3) * inv_rms * 0.5 / (1 + @exp(@as(f32, -1))), data[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 4) * inv_rms * 2 * 2 / (1 + @exp(@as(f32, -2))), data[1], 1e-6);
}

test "LightOnOCR3 batched DeltaNet projections match independent histories across decode and retirement" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &store);
    var compute = native_compute_mod.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const cfg = Config{ .family = .qwen3_5, .hidden_size = 4, .num_hidden_layers = 1, .qwen35_has_linear_attention = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 2, .qwen35_linear_value_head_dim = 2, .qwen35_linear_conv_kernel_dim = 4 };
    const prefix = "model.layers.0.linear_attn.";
    inline for (.{
        .{ "in_proj_qkv.weight", 6, 4 }, .{ "in_proj_z.weight", 2, 4 },
        .{ "in_proj_b.weight", 1, 4 },   .{ "in_proj_a.weight", 1, 4 },
        .{ "conv1d.weight", 6, 4 },      .{ "out_proj.weight", 4, 2 },
    }) |spec| {
        var values: [spec[1] * spec[2]]f32 = undefined;
        for (&values, 0..) |*value, idx| value.* = @sin(@as(f32, @floatFromInt(idx + 1))) * 0.2;
        try putDenseTestWeight(a, &store, prefix ++ spec[0], &.{ spec[1], spec[2] }, &values);
    }
    try putDenseTestWeight(a, &store, prefix ++ "A_log", &.{1}, &.{-0.2});
    try putDenseTestWeight(a, &store, prefix ++ "dt_bias", &.{1}, &.{0.1});
    try putDenseTestWeight(a, &store, prefix ++ "norm.weight", &.{2}, &.{ 1, 0.8 });
    var caches: [4]RecurrentStateCache = undefined;
    for (&caches) |*cache| cache.* = try RecurrentStateCache.init(a, cfg);
    defer for (&caches) |*cache| cache.deinit();
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    var views: [2]DecodeContext.KvBatchView = undefined;
    for (&views, 0..) |*view, row| view.* = .{ .kv_manager = &manager, .kv_cache = .{ .sequence_id = @intCast(row), .pool_id = 0, .logical_block_count = 0, .tail_tokens = 0 } };
    const batch_caches = [_]?*RecurrentStateCache{ &caches[2], &caches[3] };
    var name: [256]u8 = undefined;
    // Equal-length prefill batches must preserve each page's complete history.
    const prefix_len = 3;
    for (&views) |*view| view.per_item_query_len = prefix_len;
    const prefix_values = [_]f32{ 0.1, -0.2, 0.3, 0.4, 0.3, 0.8, -0.4, 0.2, 0.9, -0.5, 0.1, 0.6, 1.1, -0.2, 0.3, 0.4, -0.7, 0.2, 0.8, 0.1, 0.4, 0.3, -0.6, 0.9 };
    const prefix_input = try cb.fromFloat32Shape(&prefix_values, &.{ 6, 4 });
    defer cb.free(prefix_input);
    const prefix_context = DecodeContext{ .total_sequence_len = prefix_len, .query_sequence_len = prefix_len, .kv_sequence_len = 0, .kv_batch = &views, .qwen35_linear_batch = &batch_caches };
    const prefix_batch = try qwen35LinearAttention(&cb, a, cfg, prefix_input, 2, prefix_len, 0, &prefix_context, &name);
    defer cb.free(prefix_batch);
    const prefix_actual = try cb.toFloat32(prefix_batch, a);
    defer a.free(prefix_actual);
    for (0..2) |row| {
        const input = try cb.fromFloat32Shape(prefix_values[row * 12 ..][0..12], &.{ 3, 4 });
        defer cb.free(input);
        const context = DecodeContext{ .total_sequence_len = prefix_len, .query_sequence_len = prefix_len, .kv_sequence_len = 0, .recurrent_state_cache = &caches[row] };
        const output = try qwen35LinearAttention(&cb, a, cfg, input, 1, prefix_len, 0, &context, &name);
        defer cb.free(output);
        const expected = try cb.toFloat32(output, a);
        defer a.free(expected);
        for (expected, prefix_actual[row * 12 ..][0..12]) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-5);
        for (caches[row].layers[0].recurrent, caches[row + 2].layers[0].recurrent) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
        for (caches[row].layers[0].conv, caches[row + 2].layers[0].conv) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
    }
    for (&views) |*view| view.per_item_query_len = 1;
    for (0..4) |step| {
        const values = [_]f32{ 0.2, @as(f32, @floatFromInt(step)) * 0.1, -0.1, 0.8, 0.7, 0.3, -0.2, 0.4 };
        const input = try cb.fromFloat32Shape(&values, &.{ 2, 4 });
        defer cb.free(input);
        const context = DecodeContext{ .total_sequence_len = step + prefix_len + 1, .query_sequence_len = 1, .kv_sequence_len = step + prefix_len, .kv_batch = &views, .qwen35_linear_batch = &batch_caches };
        const batch = try qwen35LinearAttention(&cb, a, cfg, input, 2, 1, 0, &context, &name);
        defer cb.free(batch);
        const actual = try cb.toFloat32(batch, a);
        defer a.free(actual);
        for (0..2) |row| {
            const single_input = try cb.fromFloat32Shape(values[row * 4 ..][0..4], &.{ 1, 4 });
            defer cb.free(single_input);
            const single_context = DecodeContext{ .total_sequence_len = step + prefix_len + 1, .query_sequence_len = 1, .kv_sequence_len = step + prefix_len, .recurrent_state_cache = &caches[row] };
            const single = try qwen35LinearAttention(&cb, a, cfg, single_input, 1, 1, 0, &single_context, &name);
            defer cb.free(single);
            const expected = try cb.toFloat32(single, a);
            defer a.free(expected);
            for (expected, actual[row * 4 ..][0..4]) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-5);
            for (caches[row].layers[0].recurrent, caches[row + 2].layers[0].recurrent) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
            for (caches[row].layers[0].conv, caches[row + 2].layers[0].conv) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
        }
    }
    // A three-token prefill chunk and one decode token share projections,
    // while retaining both pages' complete recurrent histories.
    const packed_lengths = [_]usize{ 3, 1 };
    const packed_values = prefix_values[0..16];
    const packed_input = try cb.fromFloat32Shape(packed_values, &.{ 4, 4 });
    defer cb.free(packed_input);
    views[0].per_item_query_len = 3;
    views[1].per_item_query_len = 1;
    const packed_context = DecodeContext{ .total_sequence_len = 10, .query_sequence_len = 4, .kv_sequence_len = 7, .kv_batch = &views, .qwen35_linear_batch = &batch_caches, .packed_query_lengths = &packed_lengths };
    const packed_output = try qwen35LinearAttention(&cb, a, cfg, packed_input, 1, 4, 0, &packed_context, &name);
    defer cb.free(packed_output);
    const packed_actual = try cb.toFloat32(packed_output, a);
    defer a.free(packed_actual);
    var packed_offset: usize = 0;
    for (packed_lengths, 0..) |len, row| {
        const single_input = try cb.fromFloat32Shape(packed_values[packed_offset * 4 ..][0 .. len * 4], &.{ @intCast(len), 4 });
        defer cb.free(single_input);
        const single_context = DecodeContext{ .total_sequence_len = 7 + len, .query_sequence_len = len, .kv_sequence_len = 7, .recurrent_state_cache = &caches[row] };
        const single = try qwen35LinearAttention(&cb, a, cfg, single_input, 1, len, 0, &single_context, &name);
        defer cb.free(single);
        const expected = try cb.toFloat32(single, a);
        defer a.free(expected);
        for (expected, packed_actual[packed_offset * 4 ..][0 .. len * 4]) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-5);
        for (caches[row].layers[0].recurrent, caches[row + 2].layers[0].recurrent) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
        for (caches[row].layers[0].conv, caches[row + 2].layers[0].conv) |want, got| try std.testing.expectApproxEqAbs(want, got, 1e-6);
        packed_offset += len;
    }
    // Retiring/resetting one page must leave its peer's history intact.
    const before = try a.dupe(f32, caches[3].layers[0].recurrent);
    defer a.free(before);
    caches[2].reset();
    try std.testing.expectEqualSlices(f32, before, caches[3].layers[0].recurrent);
}

test "LightOnOCR3 device recurrent cache omits CPU matrices and refuses host fallback" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const cfg = Config{ .family = .qwen3_5, .hidden_size = 4, .num_hidden_layers = 5, .qwen35_has_linear_attention = true, .recurrent_device_only_state = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 2, .qwen35_linear_value_head_dim = 2, .qwen35_linear_conv_kernel_dim = 4 };
    var cache = try RecurrentStateCache.init(a, cfg);
    defer cache.deinit();
    for (cache.layers, 0..) |layer, index| {
        try std.testing.expectEqual(cfg.layerUsesQwen35LinearAttention(index), layer.device_only);
        try std.testing.expectEqual(@as(usize, 0), layer.conv.len);
        try std.testing.expectEqual(@as(usize, 0), layer.recurrent.len);
    }
    try std.testing.expect(cache.layerState(0) != null);
    try std.testing.expect(cache.layerState(3) == null);
    var store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &store);
    var compute = native_compute_mod.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const placeholder = try cb.fromFloat32Shape(&.{0}, &.{1});
    defer cb.free(placeholder);
    // Reject at the real fallback boundary before any history download or
    // unadmitted allocation of a fresh zeroed host history.
    try std.testing.expectError(error.ResidentImageOperationUnavailable, qwen35ProjectedCore(
        &cb,
        a,
        cfg,
        placeholder,
        placeholder,
        placeholder,
        placeholder,
        placeholder,
        placeholder,
        placeholder,
        placeholder,
        cache.layerState(0),
        1,
        null,
    ));
    cache.reset();
    for (cache.layers) |layer| {
        try std.testing.expectEqual(@as(usize, 0), layer.conv.len + layer.recurrent.len);
    }
}

test "LightOnOCR3 device recurrent cache unwinds descriptor allocation failure" {
    try built_architectures.skipUnless(.gpt);
    const Check = struct {
        fn run(allocator: std.mem.Allocator) !void {
            var cache = try RecurrentStateCache.init(allocator, .{ .family = .qwen3_5, .num_hidden_layers = 5, .qwen35_has_linear_attention = true, .recurrent_device_only_state = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 2, .qwen35_linear_value_head_dim = 2, .qwen35_linear_conv_kernel_dim = 4 });
            defer cache.deinit();
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "LightOnOCR3 page cache initialization releases every earlier layer on allocation failure" {
    try built_architectures.skipUnless(.gpt);
    const Check = struct {
        fn run(allocator: std.mem.Allocator) !void {
            var cache = try RecurrentStateCache.init(allocator, .{ .family = .qwen3_5, .num_hidden_layers = 5, .qwen35_has_linear_attention = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 2, .qwen35_linear_value_head_dim = 2, .qwen35_linear_conv_kernel_dim = 4 });
            defer cache.deinit();
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "LightOnOCR3 forward prefix streaming only splits owned batched decode frames" {
    try built_architectures.skipUnless(.gpt);
    inline for (.{ "../models/testdata/lightonocr3/config.json", "../models/testdata/lightonocr3/config-4b.json" }) |path| {
        const config = try gpt_config.parseConfig(std.testing.allocator, @embedFile(path));
        try std.testing.expect(lightOnForwardSplitEligible(config, 2, true, true, 4));
        try std.testing.expect(lightOnForwardSplitEligible(config, 16, true, true, 8));
        try std.testing.expect(!lightOnForwardSplitEligible(config, 1, true, true, 4));
        try std.testing.expect(lightOnForwardSplitEligible(config, 17, true, true, 4));
        try std.testing.expect(lightOnForwardSplitEligible(config, 32, true, true, 4));
        try std.testing.expect(lightOnForwardSplitEligible(config, 33, true, true, 4));
        try std.testing.expect(lightOnForwardSplitEligible(config, 64, true, true, 4));
        try std.testing.expect(!lightOnForwardSplitEligible(config, 65, true, true, 4));
        try std.testing.expect(!lightOnForwardSplitEligible(config, 2, false, true, 4));
        try std.testing.expect(!lightOnForwardSplitEligible(config, 2, true, false, 4));
        try std.testing.expect(!lightOnForwardSplitEligible(config, 2, true, true, 0));
        try std.testing.expect(!lightOnForwardSplitEligible(config, 2, true, true, config.num_hidden_layers));
    }
}

test "packed terminal FFN selects only ordered final page rows" {
    try built_architectures.skipUnless(.gpt);
    const lengths = [_]usize{ 256, 1, 127, 1 };
    try (PackedTerminalRows{ .indices = &.{ 256, 383, 384 } }).validate(&lengths, 385);
    try (PackedTerminalRows{ .indices = &.{}, .discard_output = true }).validate(&lengths, 385);
    try std.testing.expectEqual(@as(?usize, 383), (PackedTerminalRows{ .indices = &.{ 383, 384 } }).contiguousStart());
    try std.testing.expectEqual(@as(?usize, null), (PackedTerminalRows{ .indices = &.{ 256, 384 } }).contiguousStart());
    try (PackedTerminalRows{ .indices = &.{255} }).validate(&lengths, 385);
    for ([_][]const i64{ &.{}, &.{-1}, &.{254}, &.{ 255, 255 }, &.{ 383, 256 }, &.{385} }) |bad|
        try std.testing.expectError(error.InvalidPackedQueryShape, (PackedTerminalRows{ .indices = bad }).validate(&lengths, 385));
    try std.testing.expectError(error.InvalidPackedQueryShape, (PackedTerminalRows{ .indices = &.{255}, .applied = true }).validate(&lengths, 385));
}

test "LightOnOCR3 Metal terminal discard completes owned writes and preserves borrowed frames" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = @import("../ops/gpu_hosted_store.zig").WeightStore{ .allocator = a, .prefix = "", .lazy_weights = .empty };
    defer store.lazy_weights.deinit(a);
    var compute = try metal_compute_mod.MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const S = @import("../execution/submission.zig");
    const src = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&.{ 2, 5, 7, 11 }, &.{ 2, 2 }));
    defer cb.free(src);
    const dest = (try cb.allocUninitF32Shape(&.{ 2, 2 })).?;
    defer cb.free(dest);
    var owned = try S.Scope.begin(&cb);
    defer owned.deinit();
    try std.testing.expect(owned.owns);
    try std.testing.expect(try cb.copyRows2D(a, dest, 0, src, 0, 2, 2));
    const empty = try cb.sliceRows2D(a, dest, 0, 0, 2);
    defer cb.free(empty);
    var borrowed = try S.Scope.begin(&cb);
    defer borrowed.deinit();
    try std.testing.expect(!borrowed.owns);
    var pending: S.Pending = .{ .backend = &cb };
    try finishQwenForwardFrame(&cb, false, &borrowed, &pending);
    try std.testing.expect(cb.decoderRuntimeHasActiveFrame());
    try finishQwenForwardFrame(&cb, false, &owned, &pending);
    try std.testing.expect(!cb.decoderRuntimeHasActiveFrame());
    const values = try cb.toFloat32(dest, a);
    defer a.free(values);
    try std.testing.expectEqualSlices(f32, &.{ 2, 5, 7, 11 }, values);
}

test "Metal packed terminal rows retire full hidden banks after selection or discard" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !build_options.enable_metal) return error.SkipZigTest;
    if (!@import("../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;
    const a = std.testing.allocator;
    var store = @import("../ops/gpu_hosted_store.zig").WeightStore{ .allocator = a, .prefix = "", .lazy_weights = .empty };
    defer store.lazy_weights.deinit(a);
    var compute = try metal_compute_mod.MetalCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const input = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&.{ 2, 5, 7, 11 }, &.{ 2, 2 }));
    defer cb.free(input);
    try std.testing.expectError(error.InvalidTensorShape, ReservedHiddenCarrier.init(&cb, input, 1, 2));
    for ([_]usize{ 1, 0 }) |rows| {
        var owner = try ReservedHiddenCarrier.init(&cb, input, 2, 2);
        defer if (owner) |*carrier| carrier.deinit(&cb);
        var frame = try @import("../execution/submission.zig").Scope.begin(&cb);
        defer frame.deinit();
        try owner.?.replaceActive(&cb, try cb.add(input, input));
        const compact = try cb.sliceRows2D(a, owner.?.active(), 1, rows, 2);
        defer cb.free(compact);
        // The same full-row copy that feeds intermediate layers must refuse
        // this output. The selected view remains live after both banks retire.
        try std.testing.expectError(error.InvalidTensorShape, owner.?.replaceActive(&cb, compact));
        cb.free(ReservedHiddenCarrier.takeActive(&owner, &cb));
        try std.testing.expect(owner == null);
        try frame.finish();
        if (rows != 0) {
            const values = try cb.toFloat32(compact, a);
            defer a.free(values);
            try std.testing.expectEqualSlices(f32, &.{ 14, 22 }, values);
        } else try std.testing.expect(try cb.tensorShapeMatches(compact, &.{ 0, 2 }) orelse false);
    }
}

test "LightOnOCR3 packed query bounds reject empty zero overflowing and oversized groups" {
    try built_architectures.skipUnless(.gpt);
    var lengths: [64]usize = @splat(1);
    lengths[0] = 554;
    try std.testing.expectEqual(@as(usize, 617), try packedQueryRowCount(&lengths));
    try std.testing.expectEqual(@as(usize, 4096), try packedQueryRowCount(&.{ 2048, 2048 }));
    try std.testing.expectError(error.InvalidPackedQueryShape, packedQueryRowCount(&.{}));
    try std.testing.expectError(error.InvalidPackedQueryShape, packedQueryRowCount(&.{ 1, 0 }));
    try std.testing.expectError(error.InvalidPackedQueryShape, packedQueryRowCount(&.{ 4096, 1 }));
    try std.testing.expectError(error.InvalidPackedQueryShape, packedQueryRowCount(&.{ std.math.maxInt(usize), 1 }));
    const widest: [max_packed_qwen_items]usize = @splat(1);
    try std.testing.expectEqual(@as(usize, 128), try packedQueryRowCount(&widest));
    const excessive: [max_packed_qwen_items + 1]usize = @splat(1);
    try std.testing.expectError(error.InvalidPackedQueryShape, packedQueryRowCount(&excessive));
}

test "LightOnOCR3 CUDA terminal packed queries retain full prefix KV for discarded and selected pages" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.initWithKernelJitForProfile(a, .{}, .lightonocr3) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    try compute.requireProfile(.lightonocr3);
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const lengths = [_]usize{ 17, 19, 1 };
    const total = 37;
    for ([_]usize{ 8, 16 }) |heads| {
        const kv_heads = heads / 4;
        const width = heads * 256;
        const kv_width = kv_heads * 256;
        var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(a, .{ .backend = .cuda, .dtype = .f16, .page_size_tokens = 16, .num_layers_packed = 1, .num_kv_heads = @intCast(kv_heads), .head_dim = 256 });
        defer storage.deinit();
        try cb.provisionKvDeviceWriteHook(&storage);
        var views: [3][lengths.len]ops.KvBatchView = undefined;
        for (&views) |*arm| for (arm, lengths, 0..) |*view, n, page| {
            const id = try storage.attachSequence(0);
            try storage.appendTokens(id, @intCast(n));
            const table = storage.blockTable(id).?;
            view.* = .{ .kv_manager = &manager, .kv_storage = &storage, .kv_cache = .{ .sequence_id = id, .pool_id = 0, .logical_block_count = table.len(), .tail_tokens = table.tail_tokens, .logical_blocks = table.blocks.items, .kv_storage = &storage }, .per_item_kv_len = n, .per_item_total_len = n, .per_item_query_len = n, .per_item_kv_position_offset = 0, .per_item_mode = if (page == 2) .paged_decode else .paged_prefill };
        };
        const qs = try a.alloc(f32, total * width);
        defer a.free(qs);
        const ks = try a.alloc(f32, total * kv_width);
        defer a.free(ks);
        const vs = try a.alloc(f32, total * kv_width);
        defer a.free(vs);
        for (qs, 0..) |*x, n| x.* = @as(f32, @floatFromInt(@as(i32, @intCast(n % 29)) - 14)) / 32;
        for (ks, vs, 0..) |*k, *v, n| {
            k.* = @as(f32, @floatFromInt(@as(i32, @intCast(n % 19)) - 9)) / 16;
            v.* = @as(f32, @floatFromInt(@as(i32, @intCast(n % 23)) - 11)) / 16;
        }
        const q = try cb.fromFloat32Shape(qs, &.{ total, @intCast(width) });
        defer cb.free(q);
        const k = try cb.fromFloat32Shape(ks, &.{ total, @intCast(kv_width) });
        defer cb.free(k);
        const v = try cb.fromFloat32Shape(vs, &.{ total, @intCast(kv_width) });
        defer cb.free(v);
        var attention = ops.AttentionContext{ .mode = .paged_prefill, .total_sequence_len = 19, .kv_sequence_len = 19, .query_sequence_len = total, .kv_batch = &views[0] };
        try std.testing.expect(cuda.supportsTerminalPagedQueries(&cb, &views[0], 0, heads, kv_heads, 256));
        var invalid = views[0];
        invalid[2].per_item_kv_len = 100;
        try std.testing.expect(!cuda.supportsTerminalPagedQueries(&cb, &invalid, 0, heads, kv_heads, 256));
        invalid = views[0];
        invalid[2].per_item_kv_position_offset = 1;
        try std.testing.expect(!cuda.supportsTerminalPagedQueries(&cb, &invalid, 0, heads, kv_heads, 256));
        const full = try runPackedQwenAttention(&cb, q, k, v, attention, .{}, &lengths, @intCast(heads), @intCast(kv_heads), 256, null, null);
        defer cb.free(full);
        var demand = PackedTerminalRows{ .indices = &.{ 16, 36 }, .narrow_attention = true };
        attention.kv_batch = &views[1];
        const selected = try runPackedQwenAttention(&cb, q, k, v, attention, .{}, &lengths, @intCast(heads), @intCast(kv_heads), 256, null, &demand);
        defer cb.free(selected);
        try std.testing.expect(demand.attention_applied);
        try std.testing.expectEqual(@as(usize, 3), demand.attention_rows);
        const expected = try cb.toFloat32(full, a);
        defer a.free(expected);
        const actual = try cb.toFloat32(selected, a);
        defer a.free(actual);
        try std.testing.expectEqual(2 * width, actual.len);
        for (demand.indices, 0..) |index, dest| {
            const row: usize = @intCast(index);
            for (expected[row * width ..][0..width], actual[dest * width ..][0..width]) |want, got|
                try std.testing.expectApproxEqAbs(want, got, 0.002);
        }
        // A whole frame of partial prefixes has no consumer rows at all.
        const prefix_count = lengths[0] + lengths[1];
        const pq = try cb.sliceRows2D(a, q, 0, prefix_count, width);
        defer cb.free(pq);
        const pk = try cb.sliceRows2D(a, k, 0, prefix_count, kv_width);
        defer cb.free(pk);
        const pv = try cb.sliceRows2D(a, v, 0, prefix_count, kv_width);
        defer cb.free(pv);
        attention.kv_batch = views[2][0..2];
        attention.query_sequence_len = prefix_count;
        var discard = PackedTerminalRows{ .indices = &.{}, .narrow_attention = true, .discard_output = true };
        const empty = try runPackedQwenAttention(&cb, pq, pk, pv, attention, .{}, lengths[0..2], @intCast(heads), @intCast(kv_heads), 256, null, &discard);
        defer cb.free(empty);
        try std.testing.expect(discard.attention_applied);
        try std.testing.expectEqual(@as(usize, 0), discard.attention_rows);
        // A later query with changed operands must see the same entire logical
        // history even for the page for which no earlier query was evaluated.
        const next_q = try cb.sliceRows2D(a, q, 1, 1, width);
        defer cb.free(next_q);
        const next_k = try cb.sliceRows2D(a, k, 3, 1, kv_width);
        defer cb.free(next_k);
        const next_v = try cb.sliceRows2D(a, v, 5, 1, kv_width);
        defer cb.free(next_v);
        for (lengths, 0..) |n, page| {
            var reference: ?[]f32 = null;
            defer if (reference) |r| a.free(r);
            for (views[0..(if (page < 2) @as(usize, 3) else 2)]) |arm| {
                var cache = arm[page].kv_cache;
                try storage.appendTokens(cache.sequence_id, 1);
                const table = storage.blockTable(cache.sequence_id).?;
                cache.logical_blocks = table.blocks.items;
                cache.logical_block_count = table.len();
                cache.tail_tokens = table.tail_tokens;
                const next = try cb.gqaPagedAttention(next_q, next_k, next_v, null, .{ .mode = .paged_decode, .total_sequence_len = n + 1, .query_sequence_len = 1, .kv_sequence_len = n + 1, .kv_cache = cache, .kv_storage = &storage }, 1, @intCast(heads), @intCast(kv_heads), 256);
                defer cb.free(next);
                const values = try cb.toFloat32(next, a);
                if (reference) |r| {
                    defer a.free(values);
                    try std.testing.expectEqualSlices(f32, r, values);
                } else reference = values;
            }
        }
    }
}

test "LightOnOCR3 packed full attention preserves causal page boundaries" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &store);
    var compute = native_compute_mod.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const q = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, 5, 6, -4, -5 }, &.{ 4, 2 });
    defer cb.free(q);
    const k = try cb.fromFloat32Shape(&.{ 2, 1, 4, 3, 6, 5, 10, 11 }, &.{ 4, 2 });
    defer cb.free(k);
    const v = try cb.fromFloat32Shape(&.{ 3, 7, 4, 8, 5, 9, -100, -200 }, &.{ 4, 2 });
    defer cb.free(v);
    const lengths = [_]usize{ 3, 1 };
    var views: [2]DecodeContext.KvBatchView = undefined;
    for (&views, lengths, 0..) |*view, len, index| view.* = .{ .kv_manager = &manager, .kv_cache = .{ .sequence_id = @intCast(index), .pool_id = 0, .logical_block_count = 0, .tail_tokens = 0 }, .per_item_query_len = len, .per_item_total_len = len, .per_item_kv_len = len, .per_item_kv_position_offset = 0, .per_item_mode = .dense_causal };
    const context = ops.AttentionContext{ .total_sequence_len = 4, .query_sequence_len = 4, .kv_sequence_len = 4, .kv_batch = &views };
    const result = try runPackedQwenAttention(&cb, q, k, v, context, .{}, &lengths, 1, 1, 2, null, null);
    defer cb.free(result);
    const actual = try cb.toFloat32(result, a);
    defer a.free(actual);
    var offset: usize = 0;
    for (lengths) |len| {
        const qs = try cb.sliceRows2D(a, q, offset, len, 2);
        defer cb.free(qs);
        const ks = try cb.sliceRows2D(a, k, offset, len, 2);
        defer cb.free(ks);
        const vs = try cb.sliceRows2D(a, v, offset, len, 2);
        defer cb.free(vs);
        const output = try cb.gqaCausalAttention(qs, ks, vs, null, 1, len, 1, 1, 2);
        defer cb.free(output);
        const expected = try cb.toFloat32(output, a);
        defer a.free(expected);
        try std.testing.expectEqualSlices(f32, expected, actual[offset * 2 ..][0 .. len * 2]);
        offset += len;
    }
    try std.testing.expectEqualSlices(f32, &.{ -100, -200 }, actual[6..8]);
    views[1].per_item_query_len = 2;
    try std.testing.expectError(error.InvalidPackedQueryShape, runPackedQwenAttention(&cb, q, k, v, context, .{}, &lengths, 1, 1, 2, null, null));
}

test "LightOnOCR3 packed metadata rejects aliases and malformed later pages before execution" {
    try built_architectures.skipUnless(.gpt);
    var manager = runtime.kv.manager.KvManager.init(std.testing.allocator);
    defer manager.deinit();
    // Metadata validation never dereferences a layer cache or a KV block.
    var cache_storage: [2]RecurrentStateCache = undefined;
    var caches = [_]?*RecurrentStateCache{ &cache_storage[0], &cache_storage[1] };
    const lengths = [_]usize{ 3, 1 };
    const positions: [12]u32 = @splat(0);
    var views: [2]DecodeContext.KvBatchView = undefined;
    for (&views, lengths, 0..) |*view, len, index| view.* = .{ .kv_manager = &manager, .kv_cache = .{ .sequence_id = @intCast(index), .pool_id = 0, .logical_block_count = 0, .tail_tokens = 0 }, .per_item_query_len = len, .per_item_total_len = len, .per_item_kv_len = len, .per_item_kv_position_offset = 0, .per_item_mode = if (index == 0) .paged_prefill else .paged_decode };
    const cfg = Config{ .family = .qwen3_5 };
    var context = DecodeContext{ .attention_mode = .paged_prefill, .total_sequence_len = 3, .query_sequence_len = 4, .kv_sequence_len = 3, .kv_batch = &views, .qwen35_linear_batch = &caches, .mrope_positions = &positions, .packed_query_lengths = &lengths };
    try validatePackedQwenContext(cfg, 1, 4, &context);
    try std.testing.expectError(error.InvalidPackedQueryShape, validatePackedQwenContext(.{ .family = .llama }, 1, 4, &context));
    try std.testing.expectError(error.InvalidPackedQueryShape, validatePackedQwenContext(cfg, 2, 4, &context));
    try std.testing.expectError(error.InvalidPackedQueryShape, validatePackedQwenContext(cfg, 1, 3, &context));
    caches[1] = caches[0];
    try std.testing.expectError(error.InvalidPackedQueryShape, validatePackedQwenContext(cfg, 1, 4, &context));
    caches[1] = &cache_storage[1];
    views[1].kv_cache.sequence_id = 0;
    try std.testing.expectError(error.InvalidPackedQueryShape, validatePackedQwenContext(cfg, 1, 4, &context));
    views[1].kv_cache.sequence_id = 1;
    views[1].per_item_total_len = 0;
    try std.testing.expectError(error.InvalidPackedQueryShape, validatePackedQwenContext(cfg, 1, 4, &context));
    views[1].per_item_total_len = 1;
    context.mrope_positions = positions[0..11];
    try std.testing.expectError(error.InvalidPackedQueryShape, validatePackedQwenContext(cfg, 1, 4, &context));
}

test "LightOnOCR3 packed decode attention grouping preserves independent KV writes" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var weights = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &weights);
    var compute = native_compute_mod.NativeCompute.init(a, &weights, null);
    defer compute.deinit();
    var cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };
    const pool_config = runtime.kv.pool.KvPoolConfig{ .backend = .native, .dtype = .f32, .page_size_tokens = 4, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 2 };
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool_id = try manager.addPool(pool_config);
    var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(a, pool_config);
    defer storage.deinit();
    var views: [6]DecodeContext.KvBatchView = undefined;
    for (&views, 0..) |*view, index| {
        const id = try manager.attachSequence(pool_id);
        try std.testing.expectEqual(id, try storage.attachSequence(storage.poolId()));
        try manager.appendTokens(id, 2);
        try storage.appendTokens(id, 2);
        const page = @as(f32, @floatFromInt(index % 3 + 1));
        try storage.writeLayerKvSuffix(id, 0, 1, 1, &.{ page, -page }, &.{ page * 100, page * 200 });
        const table = manager.blockTable(id).?;
        view.* = .{ .kv_manager = &manager, .kv_storage = &storage, .kv_cache = .{ .sequence_id = id, .pool_id = pool_id, .logical_block_count = table.blocks.items.len, .tail_tokens = table.tail_tokens, .logical_blocks = table.blocks.items, .kv_storage = &storage }, .per_item_query_len = 1, .per_item_total_len = 2, .per_item_kv_len = 2, .per_item_kv_position_offset = 0, .per_item_mode = .paged_decode };
    }
    const q = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4, -1, -2 }, &.{ 3, 2 });
    defer cb.free(q);
    const k = try cb.fromFloat32Shape(&.{ 2, 1, 4, 3, -2, -1 }, &.{ 3, 2 });
    defer cb.free(k);
    const v = try cb.fromFloat32Shape(&.{ 7, 8, 9, 10, 11, 12 }, &.{ 3, 2 });
    defer cb.free(v);
    const lengths = [_]usize{ 1, 1, 1 };
    const attention = ops.AttentionContext{ .mode = .paged_prefill, .total_sequence_len = 2, .query_sequence_len = 3, .kv_sequence_len = 2, .kv_batch = views[0..3], .kv_storage = &storage };
    const grouped = try runPackedQwenAttention(&cb, q, k, v, attention, .{}, &lengths, 1, 1, 2, null, null);
    defer cb.free(grouped);
    const actual = try cb.toFloat32(grouped, a);
    defer a.free(actual);
    for (0..3) |index| {
        const qs = try cb.sliceRows2D(a, q, index, 1, 2);
        defer cb.free(qs);
        const ks = try cb.sliceRows2D(a, k, index, 1, 2);
        defer cb.free(ks);
        const vs = try cb.sliceRows2D(a, v, index, 1, 2);
        defer cb.free(vs);
        const serial_attention = ops.AttentionContext{ .mode = .paged_decode, .total_sequence_len = 2, .query_sequence_len = 1, .kv_sequence_len = 2, .kv_manager = &manager, .kv_storage = &storage, .kv_cache = views[index + 3].kv_cache };
        const output = try runPreparedAttentionWithSinkMetadata(&cb, qs, ks, vs, serial_attention, .{}, 1, 1, 1, 2);
        defer cb.free(output);
        const expected = try cb.toFloat32(output, a);
        defer a.free(expected);
        try std.testing.expectEqualSlices(f32, expected, actual[index * 2 ..][0..2]);
        const packed_kv = try storage.gatherLayerKv(a, views[index].kv_cache.sequence_id, 0, 2);
        defer a.free(packed_kv.k);
        defer a.free(packed_kv.v);
        const serial_kv = try storage.gatherLayerKv(a, views[index + 3].kv_cache.sequence_id, 0, 2);
        defer a.free(serial_kv.k);
        defer a.free(serial_kv.v);
        try std.testing.expectEqualSlices(f32, serial_kv.k, packed_kv.k);
        try std.testing.expectEqualSlices(f32, serial_kv.v, packed_kv.v);
        const page = @as(f32, @floatFromInt(index + 1));
        try std.testing.expectEqualSlices(f32, &.{ page * 100, page * 200 }, packed_kv.v[0..2]);
    }
}

test "LightOnOCR3 CUDA recurrent core preserves continuation reset and device residency" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    var controller = runtime.tier.memory.AdmissionController{};
    compute.ctx.video_cache_budget.admission = .{
        .controller = &controller,
        .limits = .{ .backend_limit_bytes = 1024 * 1024 * 1024 },
        .check_live_memory = false,
    };
    var state: @import("../ops/cuda/gated_delta.zig").State = .{};
    defer {
        state.deinit();
        std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes) catch unreachable;
    }
    const kh = 1;
    const vh = 2;
    const channels = (kh * 2 + vh) * 128;
    const width = vh * 128;
    var cw: [channels * 4]f32 = undefined;
    var nw: [128]f32 = undefined;
    const alog = [_]f32{ -0.8, 0.1 };
    const dt = [_]f32{ 0.2, -0.1 };
    for (&cw, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i % 9)) * 0.04 - 0.16;
    for (&nw, 0..) |*v, i| v.* = 0.5 + @as(f32, @floatFromInt(i % 7)) * 0.1;
    const dcw = try cb.fromFloat32(&cw);
    defer cb.free(dcw);
    const dnw = try cb.fromFloat32(&nw);
    defer cb.free(dnw);
    const dal = try cb.fromFloat32(&alog);
    defer cb.free(dal);
    const ddt = try cb.fromFloat32(&dt);
    defer cb.free(ddt);
    const host_state = try a.alloc(f32, vh * 128 * 128);
    defer a.free(host_state);
    const host_history = try a.alloc(f32, channels * 4);
    defer a.free(host_history);
    for (0..2) |round| {
        state.reset();
        var initialized = false;
        for ([_]usize{ 3, 1, 6, 1 }) |seq| {
            const mixed = try a.alloc(f32, seq * channels);
            defer a.free(mixed);
            const gate = try a.alloc(f32, seq * width);
            defer a.free(gate);
            const beta = try a.alloc(f32, seq * vh);
            defer a.free(beta);
            const ap = try a.alloc(f32, seq * vh);
            defer a.free(ap);
            for (mixed, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.013) * 0.7;
            for (gate, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.017);
            for (beta, ap, 0..) |*b, *p, i| {
                b.* = @as(f32, @floatFromInt(i % 5)) * 0.2 - 0.4;
                p.* = @as(f32, @floatFromInt(i % 7)) * 0.1 - 0.3;
            }
            const conv = try a.alloc(f32, seq * channels);
            defer a.free(conv);
            const expected = try a.alloc(f32, seq * width);
            defer a.free(expected);
            try qwen35CausalDepthwiseConv1d(mixed, &cw, host_history, initialized, conv, seq, channels, 4);
            try qwen35RecurrentGatedDeltaRuleHost(null, conv, beta, ap, &alog, &dt, host_state, initialized, expected, seq, kh, vh, 128, 128, null);
            qwen35RmsNormGatedHost(expected, gate, &nw, 1e-6, seq, vh, 128);
            const dx = try cb.fromFloat32Shape(mixed, &.{ @intCast(seq), channels });
            defer cb.free(dx);
            const dz = try cb.fromFloat32Shape(gate, &.{ @intCast(seq), width });
            defer cb.free(dz);
            const db = try cb.fromFloat32Shape(beta, &.{ @intCast(seq), vh });
            defer cb.free(db);
            const da = try cb.fromFloat32Shape(ap, &.{ @intCast(seq), vh });
            defer cb.free(da);
            var destination: ?CT = if (round == 1) (try cb.allocUninitF32Shape(&.{ @intCast(seq), width })).? else null;
            defer if (destination) |tensor| cb.free(tensor);
            const readbacks = compute.stats.d2h_bytes;
            const uploads = compute.stats.h2d_bytes;
            const request = .{
                .destination = destination,
                .mixed = dx,
                .z = dz,
                .beta = db,
                .a = da,
                .conv_weight = dcw,
                .a_log = dal,
                .dt_bias = ddt,
                .norm_weight = dnw,
                .seq_len = seq,
                .key_heads = @as(usize, kh),
                .value_heads = @as(usize, vh),
                .dim = @as(usize, 128),
                .value_dim = @as(usize, 128),
                .conv_kernel = @as(usize, 4),
                .eps = @as(f32, 1e-6),
            };
            if (round == 0 and !initialized) {
                const original = compute.ctx.video_cache_budget.admission;
                defer compute.ctx.video_cache_budget.admission = original;
                compute.ctx.video_cache_budget.admission.?.limits.backend_limit_bytes = 16;
                var denied: @import("../ops/cuda/gated_delta.zig").State = .{};
                defer denied.deinit();
                try std.testing.expectError(error.ResourceLimitExceeded, cuda.CudaCompute.gatedDeltaLinearCore(&cb, &denied, request));
                try std.testing.expect(denied.ctx == null and !denied.initialized);
                try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
            }
            const output = (try cuda.CudaCompute.gatedDeltaLinearCore(&cb, &state, request)).?;
            defer cb.free(output);
            try std.testing.expect(controller.snapshot().backend_scratch_bytes > 0);
            if (round == 0 and !initialized) {
                const original = compute.ctx.video_cache_budget.admission;
                defer compute.ctx.video_cache_budget.admission = original;
                const held = controller.snapshot().backend_scratch_bytes;
                compute.ctx.video_cache_budget.admission.?.limits.backend_limit_bytes = held;
                var denied: @import("../ops/cuda/gated_delta.zig").State = .{};
                defer denied.deinit();
                try std.testing.expectError(error.ResourceTemporarilyUnavailable, cuda.CudaCompute.gatedDeltaLinearCore(&cb, &denied, request));
                try std.testing.expect(denied.ctx == null and !denied.initialized);
                try std.testing.expectEqual(held, controller.snapshot().backend_scratch_bytes);
            }
            // The returned output owns a retained destination handle.
            if (destination) |tensor| cb.free(tensor);
            destination = null;
            try std.testing.expectEqual(readbacks, compute.stats.d2h_bytes);
            try std.testing.expectEqual(uploads, compute.stats.h2d_bytes);
            const actual = try cb.toFloat32(output, a);
            defer a.free(actual);
            for (expected, actual) |want, got| try std.testing.expectApproxEqAbs(want, got, 2e-5);
            var invalid = request;
            const alias = try cb.sliceRows2D(a, dx, 0, seq, width);
            defer cb.free(alias);
            invalid.destination = alias;
            try std.testing.expectError(error.InvalidTensorShape, cuda.CudaCompute.gatedDeltaLinearCore(&cb, &state, invalid));
            try std.testing.expect(!state.failed);
            compute.debug_cuda_graph_capture_active = true;
            defer compute.debug_cuda_graph_capture_active = false;
            try std.testing.expectError(error.CudaGraphCaptureUnsafeTempAlloc, cuda.CudaCompute.gatedDeltaLinearCore(&cb, &state, request));
            compute.debug_cuda_graph_capture_active = false;
            try std.testing.expect(!state.failed);
            initialized = true;
        }
    }
}

test "LightOnOCR3 CUDA sampler downloads IDs and preserves suppression and lowest-index ties" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    const vocab = 248320;
    const values = try a.alloc(f32, 3 * vocab);
    defer a.free(values);
    @memset(values, -1000);
    values[1] = 100;
    values[17] = 20;
    values[23] = 10;
    values[vocab + 18] = 10;
    values[vocab + 29] = 10;
    values[2 * vocab] = 10;
    values[3 * vocab - 1] = 9;
    const logits = try cb.fromFloat32Shape(values, &.{ 3, vocab });
    defer cb.free(logits);
    const before = compute.stats.d2h_bytes;
    const choices = (try cb.argmaxRowsSuppress(logits, 0, 3, vocab, &.{ 1, 17 }, a)).?;
    defer a.free(choices);
    try std.testing.expectEqualSlices(u32, &.{ 23, 18, 0 }, choices);
    try std.testing.expectEqual(@as(usize, 3 * @sizeOf(u32)), compute.stats.d2h_bytes - before);
}

test "LightOnOCR3 CUDA packed recurrent groups preserve ragged continuations and permuted page ownership" {
    try built_architectures.skipUnless(.gpt);
    try checkCudaPackedRecurrent(false, false);
}

test "LightOnOCR3 CUDA compact recurrent batch preserves fresh resets and ragged independent page ownership" {
    try built_architectures.skipUnless(.gpt);
    try checkCudaPackedRecurrent(true, false);
}

test "LightOnOCR3 CUDA fully fused mixed GDN decode preserves fresh resets and permuted page ownership" {
    try built_architectures.skipUnless(.gpt);
    try checkCudaPackedRecurrent(true, true);
}

fn checkCudaPackedRecurrent(ragged: bool, fused_decode: bool) !void {
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    for ([_]u32{ 16, 32 }) |vh| {
        var compute = cuda.CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
            error.CudaUnavailable => return error.SkipZigTest,
            else => return err,
        };
        defer compute.deinit();
        compute.capability_profile = .lightonocr3;
        compute.lighton.recurrent_batch_enabled = true;
        compute.lighton.ragged_recurrent_enabled = ragged;
        compute.lighton.fused_gdn_decode_enabled = fused_decode;
        compute.lighton.fused_batch_recurrent = true;
        compute.lighton.cached_recurrent_gates = true;
        const cb = compute.computeBackend();
        const cfg = Config{ .family = .qwen3_5, .num_hidden_layers = 1, .qwen35_has_linear_attention = true, .recurrent_device_only_state = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 16, .qwen35_linear_num_value_heads = vh, .qwen35_linear_key_head_dim = 128, .qwen35_linear_value_head_dim = 128, .qwen35_linear_conv_kernel_dim = 4, .norm_eps = 1e-6 };
        const channels = (32 + vh) * 128;
        const width = vh * 128;
        const counts = [_]usize{ channels * 4, vh, vh, 128 };
        var weights: [4]CT = undefined;
        var loaded: usize = 0;
        defer for (weights[0..loaded]) |weight| cb.free(weight);
        for (counts, 0..) |count, wi| {
            const values = try a.alloc(f32, count);
            defer a.free(values);
            for (values, 0..) |*value, i| value.* = switch (wi) {
                1 => -0.8,
                2 => 0.1,
                3 => 1,
                else => @as(f32, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) / 64,
            };
            if (ragged) {
                const name = try std.fmt.allocPrint(a, "ragged-test.weight.{d}", .{wi});
                const shape = [_]i64{@intCast(count)};
                const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(values), .dtype = .f32, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
                try compute.insertWeightFromTensor(name, &tensor);
                weights[wi] = try cb.getWeight(name);
            } else weights[wi] = try cb.fromFloat32(values);
            loaded += 1;
        }
        var caches: [6]RecurrentStateCache = undefined;
        var initialized: usize = 0;
        defer for (caches[0..initialized]) |*cache| cache.deinit();
        for (&caches) |*cache| {
            cache.* = try RecurrentStateCache.init(a, cfg);
            initialized += 1;
        }
        // Seed every state through the independently qualified single-page
        // CUDA implementation before exercising ragged continuation groups.
        const widths = [_]usize{ channels, width, vh, vh };
        var seed: [4]CT = undefined;
        var seeded: usize = 0;
        defer for (seed[0..seeded]) |tensor| cb.free(tensor);
        for (widths, 0..) |dim, which| {
            const values = try a.alloc(f32, 3 * dim);
            defer a.free(values);
            for (values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i + which * 17)) * 0.013) * 0.2;
            seed[which] = try cb.fromFloat32Shape(values, &.{ 3, @intCast(dim) });
            seeded += 1;
        }
        for (&caches) |*cache| {
            const output = (try cuda.CudaCompute.gatedDeltaLinearCore(&cb, &cache.layers[0].cuda_device, .{
                .device_state_admitted = false,
                .destination = @as(?CT, null),
                .mixed = seed[0],
                .z = seed[1],
                .beta = seed[2],
                .a = seed[3],
                .conv_weight = weights[0],
                .a_log = weights[1],
                .dt_bias = weights[2],
                .norm_weight = weights[3],
                .seq_len = @as(usize, 3),
                .key_heads = @as(usize, 16),
                .value_heads = @as(usize, vh),
                .dim = @as(usize, 128),
                .value_dim = @as(usize, 128),
                .conv_kernel = @as(usize, 4),
                .eps = @as(f32, 1e-6),
            })).?;
            cb.free(output);
        }
        var group_count: usize = 0;
        var group_rows: usize = 0;
        for ([_][3]usize{ .{ 3, 1, 1 }, .{ 1, 4, 1 }, .{ 1, 1, 1 } }, 0..) |lengths, round| {
            if (ragged and round == 1) {
                caches[0].reset();
                caches[3].reset();
            }
            const order: [3]usize = if (round == 2) .{ 2, 0, 1 } else .{ 0, 1, 2 };
            const total = lengths[0] + lengths[1] + lengths[2];
            var inputs: [4]CT = undefined;
            var filled: usize = 0;
            defer for (inputs[0..filled]) |tensor| cb.free(tensor);
            for (widths, 0..) |dim, which| {
                const values = try a.alloc(f32, total * dim);
                defer a.free(values);
                for (values, 0..) |*value, i| value.* = @cos(@as(f32, @floatFromInt(i + round * 37 + which * 17)) * 0.019) * 0.3;
                inputs[which] = try cb.fromFloat32Shape(values, &.{ @intCast(total), @intCast(dim) });
                filled += 1;
            }
            var pages: [3]?*RecurrentStateCache = undefined;
            for (&pages, order) |*page, id| page.* = &caches[id];
            const context = DecodeContext{ .total_sequence_len = total, .query_sequence_len = total, .kv_sequence_len = total, .qwen35_linear_batch = &pages, .packed_recurrent_groups = &group_count, .packed_recurrent_rows = &group_rows };
            if (ragged and round == 2) {
                const before = compute.ctx.stats.kernel_launches;
                var aliases = pages;
                aliases[1] = aliases[0];
                var invalid = context;
                invalid.qwen35_linear_batch = &aliases;
                try std.testing.expectError(error.InvalidTensorShape, qwen35PackedProjectedCore(&cb, a, cfg, inputs[0], inputs[1], inputs[2], inputs[3], weights[0], weights[1], weights[2], weights[3], &invalid, 0, &lengths));
                try std.testing.expectEqual(before, compute.ctx.stats.kernel_launches);
                compute.debug_cuda_graph_capture_active = true;
                defer compute.debug_cuda_graph_capture_active = false;
                try std.testing.expectError(error.CudaGraphCaptureUnsafeTempAlloc, qwen35PackedProjectedCore(&cb, a, cfg, inputs[0], inputs[1], inputs[2], inputs[3], weights[0], weights[1], weights[2], weights[3], &context, 0, &lengths));
                try std.testing.expectEqual(before, compute.ctx.stats.kernel_launches);
            }
            const result = try qwen35PackedProjectedCore(&cb, a, cfg, inputs[0], inputs[1], inputs[2], inputs[3], weights[0], weights[1], weights[2], weights[3], &context, 0, &lengths);
            defer cb.free(result);
            const actual = try cb.toFloat32(result, a);
            defer a.free(actual);
            var offset: usize = 0;
            for (lengths, order) |len, id| {
                var row_inputs: [4]CT = undefined;
                var sliced: usize = 0;
                defer for (row_inputs[0..sliced]) |tensor| cb.free(tensor);
                for (inputs, widths, 0..) |input, dim, which| {
                    row_inputs[which] = try cb.sliceRows2D(a, input, offset, len, dim);
                    sliced += 1;
                }
                const reference = if (ragged) (try cuda.CudaCompute.gatedDeltaLinearCore(&cb, &caches[id + 3].layers[0].cuda_device, .{
                    .device_state_admitted = false,
                    .destination = @as(?CT, null),
                    .mixed = row_inputs[0],
                    .z = row_inputs[1],
                    .beta = row_inputs[2],
                    .a = row_inputs[3],
                    .conv_weight = weights[0],
                    .a_log = weights[1],
                    .dt_bias = weights[2],
                    .norm_weight = weights[3],
                    .seq_len = len,
                    .key_heads = @as(usize, 16),
                    .value_heads = @as(usize, vh),
                    .dim = @as(usize, 128),
                    .value_dim = @as(usize, 128),
                    .conv_kernel = @as(usize, 4),
                    .eps = @as(f32, 1e-6),
                })).? else try qwen35ProjectedCore(&cb, a, cfg, row_inputs[0], row_inputs[1], row_inputs[2], row_inputs[3], weights[0], weights[1], weights[2], weights[3], &caches[id + 3].layers[0], len, null);
                defer cb.free(reference);
                const expected = try cb.toFloat32(reference, a);
                defer a.free(expected);
                try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected), std.mem.sliceAsBytes(actual[offset * width ..][0 .. len * width]));
                const left = &caches[id].layers[0].cuda_device;
                const right = &caches[id + 3].layers[0].cuda_device;
                for ([_]@import("../ops/cuda/buffer.zig").DeviceBuffer{ left.history[0], left.recurrent }, [_]@import("../ops/cuda/buffer.zig").DeviceBuffer{ right.history[0], right.recurrent }) |got, want| {
                    const x = try a.alloc(u8, got.len);
                    defer a.free(x);
                    const y = try a.alloc(u8, want.len);
                    defer a.free(y);
                    try got.copyToHost(&compute.ctx, x);
                    try want.copyToHost(&compute.ctx, y);
                    try compute.ctx.synchronize();
                    try std.testing.expectEqualSlices(u8, y, x);
                }
                offset += len;
            }
        }
        try std.testing.expectEqual(@as(usize, if (ragged) 3 else 2), group_count);
        try std.testing.expectEqual(@as(usize, if (ragged) 9 else 5), group_rows);
        if (ragged) try std.testing.expectEqual(@as(usize, 3), compute.lighton.recurrent.ragged_batch_calls);
        try std.testing.expectEqual(@as(usize, if (fused_decode) 3 else 0), compute.lighton.recurrent.fused_decode_calls);
    }
}

test "LightOnOCR3 default CUDA dispatch keeps admitted recurrent histories on device" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    if (!qwen35_execution.cudaCoreEnabled()) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    for ([_][]const u8{ @embedFile("../models/testdata/lightonocr3/config.json"), @embedFile("../models/testdata/lightonocr3/config-4b.json") }) |json| {
        var cfg = try gpt_config.parseConfig(a, json);
        const decision = qwen35_execution.apply(&cfg, compute.ctx.info.compute_major, qwen35_execution.cudaCoreEnabled());
        try std.testing.expectEqual(.cuda, decision.placement);
        var controller = runtime.tier.memory.AdmissionController{};
        defer controller.deinit();
        const limits = runtime.tier.memory.Limits{ .backend_limit_bytes = 128 * 1024 * 1024 };
        const state_bytes = try runtime.tier.memory.gptRecurrentBackendStateBytes(.cuda, cfg);
        var lease = try controller.tryAcquire(.gpu, limits, .{ .backend_scratch_bytes = state_bytes }, false);
        defer lease.release();
        compute.ctx.video_cache_budget.admission = .{ .controller = &controller, .limits = limits, .check_live_memory = false };
        defer compute.ctx.video_cache_budget.admission = null;
        var cache = try RecurrentStateCache.init(a, cfg);
        defer cache.deinit();
        try std.testing.expectEqual(@as(usize, 0), cache.layers[0].conv.len);
        try std.testing.expectEqual(@as(usize, 0), cache.layers[0].recurrent.len);
        const kh: usize = cfg.qwen35_linear_num_key_heads;
        const vh: usize = cfg.qwen35_linear_num_value_heads;
        const channels = (2 * kh + vh) * 128;
        const width = vh * 128;
        const counts = [_]usize{ 3 * channels, 3 * width, 3 * vh, 3 * vh, channels * 4, vh, vh, 128 };
        var tensors: [8]CT = undefined;
        var loaded: usize = 0;
        defer for (tensors[0..loaded]) |t| cb.free(t);
        for (counts, 0..) |count, i| {
            const values = try a.alloc(f32, count);
            defer a.free(values);
            @memset(values, if (i == 7) 1 else 0);
            tensors[i] = try cb.fromFloat32(values);
            loaded += 1;
        }
        const before = compute.stats.d2h_bytes;
        const output = try qwen35ProjectedCore(&cb, a, cfg, tensors[0], tensors[1], tensors[2], tensors[3], tensors[4], tensors[5], tensors[6], tensors[7], &cache.layers[0], 3, null);
        defer cb.free(output);
        try std.testing.expect(cache.layers[0].cuda_device.initialized);
        try std.testing.expectEqual(before, compute.stats.d2h_bytes);
        try std.testing.expectEqual(state_bytes, controller.snapshot().backend_scratch_bytes);
        const actual = try cb.toFloat32(output, a);
        defer a.free(actual);
        for (actual) |value| try std.testing.expectEqual(@as(f32, 0), value);
    }
}

test "LightOnOCR3 CUDA uncached hidden and logits forwards own admitted temporary recurrence" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const Tensor = @import("../backends/tensor.zig").Tensor;
    const a = std.testing.allocator;
    var compute = cuda.CudaCompute.init(a) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer compute.deinit();
    const cb = compute.computeBackend();
    const Fixture = struct {
        fn weight(c: *cuda.CudaCompute, name: []const u8, shape: []const i64, norm: bool) !void {
            var count: usize = 1;
            for (shape) |dim| count *= @intCast(dim);
            const values = try a.alloc(f32, count);
            defer a.free(values);
            for (values, 0..) |*value, i| value.* = if (norm) 1 else @sin(@as(f32, @floatFromInt(i + 1)) * 0.17) * 0.1;
            var tensor = try Tensor.initFloat32(a, name, shape, values);
            defer tensor.deinit();
            const key = try a.dupe(u8, name);
            errdefer a.free(key);
            try c.insertWeightFromTensor(key, &tensor);
        }
    };
    var cfg = Config{ .family = .qwen3_5, .hidden_size = 4, .intermediate_size = 8, .vocab_size = 8, .num_hidden_layers = 1, .num_attention_heads = 1, .num_key_value_heads = 1, .max_position_embeddings = 64, .position_encoding = .rope, .norm_type = .rms_norm, .activation = .silu, .qwen35_has_linear_attention = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 128, .qwen35_linear_value_head_dim = 128, .qwen35_linear_conv_kernel_dim = 4 };
    try std.testing.expectEqual(.cuda, qwen35_execution.apply(&cfg, compute.ctx.info.compute_major, true).placement);
    inline for (.{
        .{ "model.embed_tokens.weight", 8, 4 },
        .{ "lm_head.weight", 8, 4 },
        .{ "model.layers.0.linear_attn.in_proj_qkv.weight", 384, 4 },
        .{ "model.layers.0.linear_attn.in_proj_z.weight", 128, 4 },
        .{ "model.layers.0.linear_attn.in_proj_b.weight", 1, 4 },
        .{ "model.layers.0.linear_attn.in_proj_a.weight", 1, 4 },
        .{ "model.layers.0.linear_attn.conv1d.weight", 384, 4 },
        .{ "model.layers.0.linear_attn.out_proj.weight", 4, 128 },
        .{ "model.layers.0.mlp.gate_proj.weight", 8, 4 },
        .{ "model.layers.0.mlp.up_proj.weight", 8, 4 },
        .{ "model.layers.0.mlp.down_proj.weight", 4, 8 },
    }) |spec| try Fixture.weight(&compute, spec[0], &.{ spec[1], spec[2] }, false);
    inline for (.{ "model.norm.weight", "model.layers.0.input_layernorm.weight", "model.layers.0.post_attention_layernorm.weight" }) |name|
        try Fixture.weight(&compute, name, &.{4}, true);
    try Fixture.weight(&compute, "model.layers.0.linear_attn.norm.weight", &.{128}, true);
    try Fixture.weight(&compute, "model.layers.0.linear_attn.A_log", &.{1}, false);
    try Fixture.weight(&compute, "model.layers.0.linear_attn.dt_bias", &.{1}, false);

    var controller = runtime.tier.memory.AdmissionController{};
    defer controller.deinit();
    const limits = runtime.tier.memory.Limits{ .backend_limit_bytes = 16 * 1024 * 1024 };
    compute.ctx.video_cache_budget.admission = .{ .controller = &controller, .limits = limits, .check_live_memory = false };
    defer compute.ctx.video_cache_budget.admission = null;
    const ids = [_]i64{ 1, 3, 2 };
    // The same null-context entry points used by Session.run and compare-generate.
    const hidden = try hiddenForward(&cb, a, cfg, &ids, 1, ids.len, null);
    defer a.free(hidden);
    try std.testing.expectEqual(@as(usize, ids.len * cfg.hidden_size), hidden.len);
    try std.testing.expectEqualDeep(runtime.tier.memory.AdmissionAmounts{}, controller.snapshot());
    const logits = try forward(&cb, a, cfg, &ids, 1, ids.len, null);
    defer a.free(logits);
    try std.testing.expectEqualDeep(runtime.tier.memory.AdmissionAmounts{}, controller.snapshot());
    const repeated = try forward(&cb, a, cfg, &ids, 1, ids.len, null);
    defer a.free(repeated);
    try std.testing.expectEqualSlices(f32, logits, repeated);
    var nonzero = false;
    for (logits) |value| {
        try std.testing.expect(std.math.isFinite(value));
        nonzero = nonzero or @abs(value) > 1e-6;
    }
    try std.testing.expect(nonzero);

    {
        var lease = try controller.tryAcquire(.gpu, limits, .{ .backend_scratch_bytes = try runtime.tier.memory.gptRecurrentBackendStateBytes(.cuda, cfg) }, false);
        defer lease.release();
        var cache = try RecurrentStateCache.init(a, cfg);
        defer cache.deinit();
        const context = DecodeContext{ .total_sequence_len = ids.len, .query_sequence_len = ids.len, .kv_sequence_len = 0, .recurrent_state_cache = &cache };
        const cached = try forward(&cb, a, cfg, &ids, 1, ids.len, &context);
        defer a.free(cached);
        try std.testing.expectEqualSlices(f32, logits, cached);
    }

    compute.ctx.video_cache_budget.admission.?.limits.backend_limit_bytes = 1;
    const downloads = compute.stats.d2h_bytes;
    try std.testing.expectError(error.ResourceLimitExceeded, forward(&cb, a, cfg, &ids, 1, ids.len, null));
    try std.testing.expectEqual(downloads, compute.stats.d2h_bytes);
    try std.testing.expectEqualDeep(runtime.tier.memory.AdmissionAmounts{}, controller.snapshot());
}

const EncoderLoraTestModel = struct {
    const hidden: usize = 8;
    const heads: usize = 2;
    const kv_heads: usize = 1;
    const head_dim: usize = 4;
    const inter: usize = 16;
    const vocab: usize = 16;
    const layers: usize = 2;
    const rank: usize = 2;
    const scale: f32 = 2.0;
    const q_dim = heads * head_dim;
    const kv_dim = kv_heads * head_dim;

    fn config() Config {
        return .{ .family = .qwen3, .hidden_size = hidden, .intermediate_size = inter, .num_hidden_layers = layers, .num_attention_heads = heads, .num_key_value_heads = kv_heads, .attention_head_dim = head_dim, .vocab_size = vocab, .max_position_embeddings = 64, .norm_type = .rms_norm, .position_encoding = .rope, .activation = .silu };
    }

    /// Deterministic pseudo-random values in roughly [-amp, amp].
    fn fill(values: []f32, seed: u32, amp: f32) void {
        for (values, 0..) |*value, i| value.* = @sin(@as(f32, @floatFromInt(i * 7 + seed * 131 + 1)) * 0.37) * amp;
    }

    fn adapter(which: EncoderLora.Projection, layer: usize, part: enum { a, b }, out: []f32) void {
        fill(out, @intCast(1000 + layer * 10 + @as(usize, @backingInt(which)) * 4 + @as(usize, @backingInt(part))), 0.3);
    }

    /// `merged = true` stores `W + scale * B A` for q/v, the offline merge the
    /// research encoder used; otherwise the stock W.
    fn build(a: std.mem.Allocator, store: *native_compute_mod.WeightStore, merged: bool) !void {
        var embed: [vocab * hidden]f32 = undefined;
        fill(&embed, 1, 0.5);
        try putDenseTestWeight(a, store, "model.embed_tokens.weight", &.{ vocab, hidden }, &embed);
        var norm: [hidden]f32 = undefined;
        for (&norm, 0..) |*value, i| value.* = 1 + 0.05 * @as(f32, @floatFromInt(i));
        try putDenseTestWeight(a, store, "model.norm.weight", &.{hidden}, &norm);
        var name: [128]u8 = undefined;
        for (0..layers) |layer| {
            const seed: u32 = @intCast(layer * 50);
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.input_layernorm.weight", .{layer}), &.{hidden}, &norm);
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.post_attention_layernorm.weight", .{layer}), &.{hidden}, &norm);
            var head_norm: [head_dim]f32 = undefined;
            for (&head_norm, 0..) |*value, i| value.* = 0.9 + 0.04 * @as(f32, @floatFromInt(i));
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.self_attn.q_norm.weight", .{layer}), &.{head_dim}, &head_norm);
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.self_attn.k_norm.weight", .{layer}), &.{head_dim}, &head_norm);
            inline for (.{ .{ "q", q_dim, EncoderLora.Projection.q }, .{ "v", kv_dim, EncoderLora.Projection.v } }) |spec| {
                var weight: [spec[1] * hidden]f32 = undefined;
                fill(&weight, seed + @as(u32, if (spec[2] == .q) 2 else 3), 0.4);
                if (merged) {
                    var down: [rank * hidden]f32 = undefined;
                    var up: [spec[1] * rank]f32 = undefined;
                    adapter(spec[2], layer, .a, &down);
                    adapter(spec[2], layer, .b, &up);
                    for (0..spec[1]) |o| for (0..hidden) |i| {
                        var delta: f32 = 0;
                        for (0..rank) |r| delta += up[o * rank + r] * down[r * hidden + i];
                        weight[o * hidden + i] += scale * delta;
                    };
                }
                try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.self_attn." ++ spec[0] ++ "_proj.weight", .{layer}), &.{ spec[1], hidden }, &weight);
            }
            var k: [kv_dim * hidden]f32 = undefined;
            fill(&k, seed + 4, 0.4);
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.self_attn.k_proj.weight", .{layer}), &.{ kv_dim, hidden }, &k);
            var o: [hidden * q_dim]f32 = undefined;
            fill(&o, seed + 5, 0.3);
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.self_attn.o_proj.weight", .{layer}), &.{ hidden, q_dim }, &o);
            var gate: [inter * hidden]f32 = undefined;
            fill(&gate, seed + 6, 0.3);
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.mlp.gate_proj.weight", .{layer}), &.{ inter, hidden }, &gate);
            var up_w: [inter * hidden]f32 = undefined;
            fill(&up_w, seed + 7, 0.3);
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.mlp.up_proj.weight", .{layer}), &.{ inter, hidden }, &up_w);
            var down_w: [hidden * inter]f32 = undefined;
            fill(&down_w, seed + 8, 0.3);
            try putDenseTestWeight(a, store, try std.fmt.bufPrint(&name, "model.layers.{d}.mlp.down_proj.weight", .{layer}), &.{ hidden, inter }, &down_w);
        }
    }

    fn maxRelativeError(actual: []const f32, expected: []const f32) f32 {
        var worst: f32 = 0;
        var scale_max: f32 = 0;
        for (expected) |value| scale_max = @max(scale_max, @abs(value));
        for (actual, expected) |got, want| worst = @max(worst, @abs(got - want));
        return worst / @max(scale_max, 1e-12);
    }
};

test "encoder LoRA at run time equals the merged q/v weights and leaves the plain forward unchanged" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const M = EncoderLoraTestModel;
    const cfg = M.config();
    var stock_store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &stock_store);
    try M.build(a, &stock_store, false);
    var merged_store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &merged_store);
    try M.build(a, &merged_store, true);
    var stock_compute = native_compute_mod.NativeCompute.init(a, &stock_store, null);
    defer stock_compute.deinit();
    const stock = stock_compute.computeBackend();
    var merged_compute = native_compute_mod.NativeCompute.init(a, &merged_store, null);
    defer merged_compute.deinit();
    const merged = merged_compute.computeBackend();

    // Two right-padded rows, as the per-token encoder batch is laid out.
    const ids = [_]i64{ 1, 5, 9, 3, 2, 7, 4, 4, 11, 6 };
    const batch: usize = 2;
    const seq_len: usize = 5;

    // Packed host layout per layer: q_A, q_B, v_A, v_B.
    const per_layer = comptime EncoderLora.packedLayerElements(M.hidden, M.q_dim, M.kv_dim, M.rank) catch unreachable;
    try std.testing.expectEqual(@as(usize, 2 * (2 * 8) + (8 + 4) * 2), per_layer);
    try std.testing.expectEqual(M.rank, try EncoderLora.packedRank(cfg, per_layer));
    try std.testing.expectError(error.InvalidEncoderLora, EncoderLora.packedRank(cfg, per_layer + 1));
    try std.testing.expectError(error.InvalidEncoderLora, EncoderLora.packedRank(cfg, 0));
    var packed_values: [M.layers * per_layer]f32 = undefined;
    for (0..M.layers) |layer| {
        const out = packed_values[layer * per_layer ..][0..per_layer];
        const down = M.rank * M.hidden;
        M.adapter(.q, layer, .a, out[0..down]);
        M.adapter(.q, layer, .b, out[down..][0 .. M.q_dim * M.rank]);
        M.adapter(.v, layer, .a, out[down + M.q_dim * M.rank ..][0..down]);
        M.adapter(.v, layer, .b, out[2 * down + M.q_dim * M.rank ..][0 .. M.kv_dim * M.rank]);
    }
    var owned = try OwnedEncoderLora.upload(&stock, a, cfg, &packed_values, M.layers, M.scale);
    defer owned.deinit(&stock);
    const lora = owned.lora;
    try std.testing.expectEqual(M.rank, lora.rank);
    try std.testing.expectError(error.UnsupportedEncoderLora, OwnedEncoderLora.upload(&stock, a, cfg, &packed_values, 1, M.scale));
    try std.testing.expectError(error.InvalidEncoderLora, OwnedEncoderLora.upload(&stock, a, cfg, packed_values[0 .. 2 * per_layer - 2], M.layers, M.scale));
    var poisoned = packed_values;
    poisoned[3] = std.math.nan(f32);
    try std.testing.expectError(error.InvalidEncoderLora, OwnedEncoderLora.upload(&stock, a, cfg, &poisoned, M.layers, M.scale));

    var adapted = try hiddenForwardTappedWithLora(&stock, a, cfg, &ids, batch, seq_len, null, 1, &lora);
    defer adapted.deinit(a);
    var reference = try hiddenForwardTapped(&merged, a, cfg, &ids, batch, seq_len, null, 1);
    defer reference.deinit(a);
    try std.testing.expect(M.maxRelativeError(adapted.last_hidden_state, reference.last_hidden_state) <= 1e-5);
    try std.testing.expect(M.maxRelativeError(adapted.tap.?, reference.tap.?) <= 1e-5);

    // No adapters: the tapped plain path equals the ordinary hidden forward
    // bit for bit and differs from the adapted one.
    var plain = try hiddenForwardTappedWithLora(&stock, a, cfg, &ids, batch, seq_len, null, 1, null);
    defer plain.deinit(a);
    const ordinary = try hiddenForward(&stock, a, cfg, &ids, batch, seq_len, null);
    defer a.free(ordinary);
    try std.testing.expectEqualSlices(f32, ordinary, plain.last_hidden_state);
    try std.testing.expect(M.maxRelativeError(plain.last_hidden_state, adapted.last_hidden_state) > 1e-3);

    // The adapter set must cover every layer of a dense Qwen3 model.
    const short = EncoderLora{ .rank = M.rank, .scale = M.scale, .layers = owned.layers[0..1] };
    try std.testing.expectError(error.UnsupportedEncoderLora, hiddenForwardTappedWithLora(&stock, a, cfg, &ids, batch, seq_len, null, 1, &short));
    var other = cfg;
    other.family = .llama;
    try std.testing.expectError(error.UnsupportedEncoderLora, hiddenForwardTappedWithLora(&stock, a, other, &ids, batch, seq_len, null, 1, &lora));
}

/// Native backend whose FFN projections fail (out_dim 16, the test layer's
/// intermediate size), as a CUDA FFN fails when a request exhausts its device
/// budget.
const FailingFfnTestBackend = struct {
    const vtable = blk: {
        var vt = native_compute_mod.vtable_impl;
        vt.linearNoBias = linearNoBias;
        vt.linearNoBiasPair = null;
        break :blk vt;
    };

    fn linearNoBias(ctx: *anyopaque, input: CT, weight: CT, rows: usize, in_dim: usize, out_dim: usize) anyerror!CT {
        if (out_dim == 16) return error.ResourceLimitExceeded;
        return native_compute_mod.vtable_impl.linearNoBias(ctx, input, weight, rows, in_dim, out_dim);
    }
};

test "dense decoder block releases its attention residual when the FFN fails" {
    try built_architectures.skipUnless(.gpt);
    // A Qwen3-shaped layer on the native backend whose FFN projections fail
    // after the attention residual exists. Plan 8.28: on CUDA a span batch
    // exhausted its device budget in the FFN, the residual leaked and the
    // request cleanup panicked. The testing allocator reports any leak.
    const a = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &store);
    const config: Config = .{ .family = .qwen3, .hidden_size = 8, .intermediate_size = 16, .num_hidden_layers = 1, .num_attention_heads = 2, .num_key_value_heads = 1, .attention_head_dim = 4, .vocab_size = 16, .max_position_embeddings = 64, .norm_type = .rms_norm, .position_encoding = .rope, .activation = .silu };
    const Weight = struct { name: []const u8, rows: i64, cols: i64 };
    const weights = [_]Weight{
        .{ .name = "model.layers.0.input_layernorm.weight", .rows = 8, .cols = 0 },
        .{ .name = "model.layers.0.self_attn.q_proj.weight", .rows = 8, .cols = 8 },
        .{ .name = "model.layers.0.self_attn.k_proj.weight", .rows = 4, .cols = 8 },
        .{ .name = "model.layers.0.self_attn.v_proj.weight", .rows = 4, .cols = 8 },
        .{ .name = "model.layers.0.self_attn.o_proj.weight", .rows = 8, .cols = 8 },
        .{ .name = "model.layers.0.self_attn.q_norm.weight", .rows = 4, .cols = 0 },
        .{ .name = "model.layers.0.self_attn.k_norm.weight", .rows = 4, .cols = 0 },
        .{ .name = "model.layers.0.post_attention_layernorm.weight", .rows = 8, .cols = 0 },
        .{ .name = "model.layers.0.mlp.gate_proj.weight", .rows = 16, .cols = 8 },
        .{ .name = "model.layers.0.mlp.up_proj.weight", .rows = 16, .cols = 8 },
        .{ .name = "model.layers.0.mlp.down_proj.weight", .rows = 8, .cols = 16 },
    };
    var values: [16 * 16]f32 = undefined;
    for (&values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i64, @intCast((i * 7) % 13)) - 6)) / 16.0;
    for (weights) |w| {
        const count: usize = @intCast(if (w.cols == 0) w.rows else w.rows * w.cols);
        if (w.cols == 0) {
            try putDenseTestWeight(a, &store, w.name, &.{w.rows}, values[0..count]);
        } else {
            try putDenseTestWeight(a, &store, w.name, &.{ w.rows, w.cols }, values[0..count]);
        }
    }
    var compute = native_compute_mod.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const hidden_values = values[0..24];
    // The same layer runs on the plain native backend.
    {
        const cb = compute.computeBackend();
        const hidden = try cb.fromFloat32Shape(hidden_values, &.{ 3, 8 });
        defer cb.free(hidden);
        const out = try debugDecoderBlockNoOverrides(&cb, a, config, hidden, 1, 3, 1, 4, 0, null, null);
        cb.free(out);
    }
    const failing = ComputeBackend{ .ptr = &compute, .vtable = &FailingFfnTestBackend.vtable };
    const hidden = try failing.fromFloat32Shape(hidden_values, &.{ 3, 8 });
    defer failing.free(hidden);
    try std.testing.expectError(error.ResourceLimitExceeded, debugDecoderBlockNoOverrides(&failing, a, config, hidden, 1, 3, 1, 4, 0, null, null));
}

test "Qwen explicit cleanup refuses absent authority before backend or model access" {
    try built_architectures.skipUnless(.gpt);
    const cleanup_mod = @import("../execution/cleanup_context.zig");
    const sink_mod = @import("../execution/retirement_sink.zig");
    var unused_context: u8 = 0;
    // No callback table can be touched on either invalid-capability path.
    const backend: ComputeBackend = .{ .ptr = &unused_context, .vtable = undefined };
    const missing: cleanup_mod.Context = .{};
    try std.testing.expectError(error.MissingCurrentCleanupEpoch, tryDenseQwen3Prefill(&backend, std.testing.allocator, undefined, &.{}, @as([]const i32, &.{}), 0, 0, .{ .cleanup = &missing }));
    var reference = try sink_mod.Ref.create();
    defer reference.release();
    var guard = try reference.enter();
    defer guard.finish();
    var epoch = try guard.retainEpoch();
    defer epoch.release();
    const boundary_without_operation: cleanup_mod.Context = .{ .boundary = &epoch };
    try std.testing.expectError(error.BackendCleanupAuthorityRequired, tryDenseQwen3Prefill(&backend, std.testing.allocator, undefined, &.{}, @as([]const i32, &.{}), 0, 0, .{ .cleanup = &boundary_without_operation }));
    try std.testing.expectError(error.MissingCurrentCleanupEpoch, applyAttentionWithCleanup(&backend, undefined, undefined, undefined, undefined, 0, 0, 0, 0, 0, 0, 0, false, null, &missing));
    try std.testing.expectError(error.BackendCleanupAuthorityRequired, applyAttentionWithCleanup(&backend, undefined, undefined, undefined, undefined, 0, 0, 0, 0, 0, 0, 0, false, null, &boundary_without_operation));
    // A decode context without a private program uses the same explicit
    // operation requirement, without consulting the poisoned callback table.
    const no_program = DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 0 };
    try std.testing.expectError(error.BackendCleanupAuthorityRequired, applyAttentionWithCleanup(&backend, undefined, undefined, undefined, undefined, 0, 0, 0, 0, 0, 0, 0, false, &no_program, &boundary_without_operation));
    try std.testing.expectError(error.BackendCleanupAuthorityRequired, reshape2dOwnedWithCleanup(&backend, std.testing.allocator, undefined, 0, 0, &no_program, &boundary_without_operation));
    try std.testing.expectError(error.BackendCleanupAuthorityRequired, validateDecoderForwardCleanup(&backend, &boundary_without_operation, &no_program));
    // The ordinary caller without an explicit cleanup stays a no-op here.
    try validateDecoderForwardCleanup(&backend, null, &no_program);
}

const WeightLookupProbe = struct {
    paths: []const []const u8,
    failures: []const ?anyerror,
    cursor: usize = 0,
    live: usize = 0,
    math: usize = 0,
    marker: u8 = 0,
    kind_value: ops.BackendKind = .native,
    fn self(raw: *anyopaque) *@This() {
        return @ptrCast(@alignCast(raw));
    }
    fn kind(raw: *anyopaque) ops.BackendKind {
        return self(raw).kind_value;
    }
    fn get(raw: *anyopaque, name: []const u8) !CT {
        const probe = self(raw);
        try std.testing.expect(probe.cursor < probe.paths.len);
        try std.testing.expectEqualStrings(probe.paths[probe.cursor], name);
        const failure = probe.failures[probe.cursor];
        probe.cursor += 1;
        if (failure) |err| return err;
        probe.live += 1;
        return @ptrCast(&probe.marker);
    }
    fn free(raw: *anyopaque, _: CT) void {
        const probe = self(raw);
        std.debug.assert(probe.live != 0);
        probe.live -= 1;
    }
    fn result(raw: *anyopaque) CT {
        const probe = self(raw);
        probe.math += 1;
        probe.live += 1;
        return @ptrCast(&probe.marker);
    }
    fn linear(raw: *anyopaque, _: CT, _: CT, _: CT, _: usize, _: usize, _: usize) !CT {
        return result(raw);
    }
    fn linearNoBias(raw: *anyopaque, _: CT, _: CT, _: usize, _: usize, _: usize) !CT {
        return result(raw);
    }
    fn rms(raw: *anyopaque, _: CT, _: CT, _: usize, _: f32) !CT {
        return result(raw);
    }
    fn layer(raw: *anyopaque, _: CT, _: CT, _: CT, _: usize, _: f32) !CT {
        return result(raw);
    }
    fn table() ComputeBackend.VTable {
        var value = native_compute_mod.vtable_impl;
        value.backendKind = kind;
        value.getWeight = get;
        value.acquireWeight = get;
        value.getEmbeddingWeight = get;
        value.freeTensor = free;
        value.linear = linear;
        value.linearNoBias = linearNoBias;
        value.rmsNorm = rms;
        value.layerNorm = layer;
        return value;
    }
    fn check(self_probe: *@This(), count: usize, math_count: usize) !void {
        try std.testing.expectEqual(count, self_probe.cursor);
        try std.testing.expectEqual(math_count, self_probe.math);
        try std.testing.expectEqual(@as(usize, 0), self_probe.live);
    }
};

test "GPT weight lookup aliases propagate real failure without alternate lookup or math" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const table = WeightLookupProbe.table();
    const input: CT = @ptrFromInt(8);
    const cfg = Config{ .family = .opt, .hidden_size = 4 };
    for ([_]ops.BackendKind{ .native, .metal, .cuda }) |kind| for ([_]anyerror{ error.OutOfMemory, error.Cancelled, error.UnsupportedTensorType, error.InvalidTensorData, error.InputOutput, error.ResourceLimitExceeded, error.ResourceTemporarilyUnavailable }) |err| {
        var name: [256]u8 = undefined;
        var probe = WeightLookupProbe{ .paths = &.{"lm_head.weight"}, .failures = &.{err}, .kind_value = kind };
        const cb = ComputeBackend{ .ptr = &probe, .vtable = &table };
        try std.testing.expectError(err, getLmHeadWeight(&cb, cfg));
        try probe.check(1, 0);
        probe = .{ .paths = &.{ "lm_head.weight", "model.embed_tokens.weight" }, .failures = &.{ error.MissingWeight, err }, .kind_value = kind };
        try std.testing.expectError(err, getLmHeadWeight(&cb, cfg));
        try probe.check(2, 0);
        probe = .{ .paths = &.{"model.embed_tokens.weight"}, .failures = &.{err}, .kind_value = kind };
        try std.testing.expectError(err, getEmbeddingWeight(&cb, cfg));
        try probe.check(1, 0);
        probe = .{ .paths = &.{ "model.embed_tokens.weight", "embed_tokens.weight" }, .failures = &.{ error.WeightNotFound, err }, .kind_value = kind };
        try std.testing.expectError(err, getEmbeddingWeight(&cb, cfg));
        try probe.check(2, 0);
        probe = .{ .paths = &.{"language.norm.weight"}, .failures = &.{err}, .kind_value = kind };
        var prefixed = cfg;
        prefixed.weight_prefix = "language";
        try std.testing.expectError(err, getModelWeight(&cb, prefixed, "model.norm.weight"));
        try probe.check(1, 0);
        probe = .{ .paths = &.{"lm_head.weight"}, .failures = &.{err}, .kind_value = kind };
        try std.testing.expectError(err, getTracedWeight(a, &cb, &cfg, "lm_head.weight"));
        try probe.check(1, 0);
        probe = .{ .paths = &.{"model.norm.weight"}, .failures = &.{err}, .kind_value = kind };
        try std.testing.expectError(err, applyFinalNorm(&cb, a, cfg, input));
        try probe.check(1, 0);
        probe = .{ .paths = &.{ "model.norm.weight", "norm.weight", "ln_f.weight", "ln_f.bias" }, .failures = &.{ error.MissingWeight, error.WeightNotFound, null, err }, .kind_value = kind };
        try std.testing.expectError(err, applyFinalNorm(&cb, a, cfg, input));
        try probe.check(4, 0);
        probe = .{ .paths = &.{"h.0.attn.q_proj.weight"}, .failures = &.{err}, .kind_value = kind };
        var gpt2 = cfg;
        gpt2.family = .gpt2;
        try std.testing.expectError(err, attnProject(&cb, a, gpt2, input, 1, 4, 4, 0, "q", &name));
        try probe.check(1, 0);
        probe = .{ .paths = &.{ "h.0.attn.attention.q_proj.weight", "h.0.attn.attention.q_proj.bias" }, .failures = &.{ null, err }, .kind_value = kind };
        var neo = cfg;
        neo.family = .gpt_neo;
        try std.testing.expectError(err, attnProject(&cb, a, neo, input, 1, 4, 4, 0, "q", &name));
        try probe.check(2, 0);
        probe = .{ .paths = &.{ "h.0.attn.attention.out_proj.weight", "h.0.attn.attention.out_proj.bias" }, .failures = &.{ null, err }, .kind_value = kind };
        try std.testing.expectError(err, attnOutputProject(&cb, a, neo, input, 1, 4, 4, 0, &name));
        try probe.check(2, 0);
        probe = .{ .paths = &.{"model.layers.0.block_sparse_moe.packed.w1.weight"}, .failures = &.{err}, .kind_value = kind };
        try std.testing.expectError(err, optionalMoeExpertWeight(&cb, cfg, 0, 0, "w1", &name));
        try probe.check(1, 0);
        probe = .{ .paths = &.{"model.layers.0.block_sparse_moe.gate.input_scale"}, .failures = &.{err}, .kind_value = kind };
        try std.testing.expectError(err, scaleMoeRouterInput(&cb, cfg, input, 4, 0, &name, true));
        try probe.check(1, 0);
    };
}

test "GPT weight lookup missing aliases tying and optional bias preserve exact lookup order and owners" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    const table = WeightLookupProbe.table();
    const input: CT = @ptrFromInt(8);
    const cfg = Config{ .family = .opt, .hidden_size = 4 };
    for ([_]anyerror{ error.MissingWeight, error.WeightNotFound }) |missing| {
        var probe = WeightLookupProbe{ .paths = &.{ "lm_head.weight", "model.embed_tokens.weight", "embed_tokens.weight" }, .failures = &.{ missing, missing, null } };
        const cb = ComputeBackend{ .ptr = &probe, .vtable = &table };
        var llama = cfg;
        llama.family = .llama;
        cb.free(try getLmHeadWeight(&cb, llama));
        try probe.check(3, 0);
        probe = .{ .paths = &.{"model.embed_tokens.weight"}, .failures = &.{null} };
        llama.weight_tying = true;
        cb.free(try getLmHeadWeight(&cb, llama));
        try probe.check(1, 0);
        probe = .{ .paths = &.{ "model.embed_tokens.weight", "embed_tokens.weight", "wte.weight" }, .failures = &.{ missing, missing, null } };
        cb.free(try getEmbeddingWeight(&cb, cfg));
        try probe.check(3, 0);
        probe = .{ .paths = &.{ "lm_head.weight", "model.embed_tokens.weight", "wte.weight" }, .failures = &.{ missing, missing, null } };
        cb.free(try getTracedWeight(a, &cb, &cfg, "lm_head.weight"));
        try probe.check(3, 0);
        probe = .{ .paths = &.{ "model.norm.weight", "norm.weight", "ln_f.weight", "ln_f.bias" }, .failures = &.{ missing, missing, null, null } };
        cb.free(try applyFinalNorm(&cb, a, cfg, input));
        try probe.check(4, 1);
        probe = .{ .paths = &.{ "model.norm.weight", "norm.weight", "ln_f.weight" }, .failures = &.{ missing, missing, missing } };
        try std.testing.expectError(error.MissingFinalNormWeight, applyFinalNorm(&cb, a, cfg, input));
        try probe.check(3, 0);
        var name: [256]u8 = undefined;
        probe = .{ .paths = &.{ "h.0.attn.attention.q_proj.weight", "h.0.attn.attention.q_proj.bias" }, .failures = &.{ null, missing } };
        var neo = cfg;
        neo.family = .gpt_neo;
        cb.free(try attnProject(&cb, a, neo, input, 1, 4, 4, 0, "q", &name));
        try probe.check(2, 1);
        probe = .{ .paths = &.{ "h.0.attn.attention.out_proj.weight", "h.0.attn.attention.out_proj.bias" }, .failures = &.{ null, missing } };
        cb.free(try attnOutputProject(&cb, a, neo, input, 1, 4, 4, 0, &name));
        try probe.check(2, 1);
        probe = .{ .paths = &.{ "model.layers.0.block_sparse_moe.packed.w1.weight", "layers.0.block_sparse_moe.packed.w1.weight", "model.layers.0.block_sparse_moe.experts.0.w1.weight" }, .failures = &.{ missing, missing, null } };
        cb.free((try optionalMoeExpertWeight(&cb, cfg, 0, 0, "w1", &name)).?);
        try probe.check(3, 0);
        // A prefixed name that is missing stays missing.
        probe = .{ .paths = &.{"language.norm.weight"}, .failures = &.{missing} };
        var prefixed = cfg;
        prefixed.weight_prefix = "language";
        try std.testing.expectError(missing, getModelWeight(&cb, prefixed, "model.norm.weight"));
        try probe.check(1, 0);
        probe = .{ .paths = &.{ "model.layers.0.block_sparse_moe.gate.input_scale", "layers.0.block_sparse_moe.gate.input_scale" }, .failures = &.{ missing, missing } };
        try std.testing.expectEqual(input, try scaleMoeRouterInput(&cb, cfg, input, 4, 0, &name, true));
        try probe.check(2, 0);
    }
}

test "decoder cleanup fallback preserves explicit override authority" {
    try built_architectures.skipUnless(.gpt);
    const supplied = @import("../execution/cleanup_context.zig").Context{ .outside_execution = true };
    // Only pointer presence/selection is inspected; this aligned fixture is
    // never read and cannot authorize an operation or epoch retirement.
    const boundary: @import("../execution/retirement_sink.zig").Epoch = undefined;
    const decode = DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .cleanup = .{ .boundary = &boundary } };
    const selected = decoderOverridesWithCleanup(.{ .cleanup = &supplied }, &decode);
    try std.testing.expect(selected.cleanup == &supplied);
    const cb: ComputeBackend = undefined;
    try std.testing.expectError(error.MissingCurrentCleanupEpoch, validateDecoderForwardCleanup(&cb, selected.cleanup, &decode));
    const inherited = decoderOverridesWithCleanup(.{}, &decode);
    try std.testing.expect(inherited.cleanup == &decode.cleanup);
    try std.testing.expect(decoderOverridesWithCleanup(.{}, null).cleanup == null);
}

test "forward env scope reads a switch once per forward and live outside one" {
    try built_architectures.skipUnless(.gpt);
    if (comptime is_freestanding) return error.SkipZigTest;
    const c = struct {
        extern "c" fn setenv([*:0]const u8, [*:0]const u8, c_int) c_int;
        extern "c" fn unsetenv([*:0]const u8) c_int;
    };
    const name = "ANTFLY_GPT_TEST_FORWARD_ENV_SCOPE";
    try std.testing.expectEqual(@as(c_int, 0), c.setenv(name, "1", 1));
    defer _ = c.unsetenv(name);
    try std.testing.expect(getenvBool(name));
    {
        const scope = ForwardEnvScope.enter();
        defer scope.exit();
        try std.testing.expect(getenvBool(name));
        try std.testing.expectEqual(@as(c_int, 0), c.setenv(name, "0", 1));
        try std.testing.expect(getenvBool(name));
        // A forward that runs inside another one keeps the outer scope.
        const nested = ForwardEnvScope.enter();
        try std.testing.expect(getenvBool(name));
        nested.exit();
        try std.testing.expect(getenvBool(name));
    }
    try std.testing.expect(!getenvBool(name));
    {
        const scope = ForwardEnvScope.enter();
        defer scope.exit();
        try std.testing.expect(!getenvBool(name));
        try std.testing.expectEqual(@as(c_int, 0), c.setenv(name, "1", 1));
        try std.testing.expect(!getenvBool(name));
    }
    try std.testing.expect(getenvBool(name));
}

test "gated delta step carries conv and recurrent state across chunks exactly" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &store);
    var compute = native_compute_mod.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };
    const kh = 2;
    const vh = 2;
    const dk = 8;
    const dv = 8;
    const kernel = 4;
    const rows = 8;
    const conv_dim = kh * dk * 2 + vh * dv;
    const value_dim = vh * dv;
    var prng = std.Random.DefaultPrng.init(0x9a7ed);
    const random = prng.random();
    const fill = struct {
        fn f(r: std.Random, buf: []f32, scale: f32) void {
            for (buf) |*v| v.* = (r.float(f32) * 2 - 1) * scale;
        }
    }.f;
    var mixed: [rows * conv_dim]f32 = undefined;
    var z: [rows * value_dim]f32 = undefined;
    var beta: [rows * vh]f32 = undefined;
    var a_proj: [rows * vh]f32 = undefined;
    var conv_w: [conv_dim * kernel]f32 = undefined;
    var a_log: [vh]f32 = undefined;
    var dt_bias: [vh]f32 = undefined;
    var norm_w: [dv]f32 = undefined;
    fill(random, &mixed, 1);
    fill(random, &z, 1);
    fill(random, &beta, 1);
    fill(random, &a_proj, 1);
    fill(random, &conv_w, 0.5);
    fill(random, &a_log, 0.5);
    fill(random, &dt_bias, 0.5);
    fill(random, &norm_w, 1);
    const Run = struct {
        fn chunks(backend: *const ComputeBackend, allocator: std.mem.Allocator, sizes: []const usize, inputs: anytype, out: []f32) !void {
            const zero_conv = @as([conv_dim * kernel]f32, @splat(0));
            const zero_rec = @as([vh * dk * dv]f32, @splat(0));
            const conv_states = [_]CT{ try backend.fromFloat32Shape(&zero_conv, &.{ conv_dim, kernel }), try backend.fromFloat32Shape(&zero_conv, &.{ conv_dim, kernel }) };
            defer for (conv_states) |state| backend.free(state);
            const rec_states = [_]CT{ try backend.fromFloat32Shape(&zero_rec, &.{ vh, dk * dv }), try backend.fromFloat32Shape(&zero_rec, &.{ vh, dk * dv }) };
            defer for (rec_states) |state| backend.free(state);
            var parity: usize = 0;
            const conv_weight = try backend.fromFloat32Shape(inputs.conv_w, &.{ conv_dim, kernel });
            defer backend.free(conv_weight);
            const a_log_t = try backend.fromFloat32Shape(inputs.a_log, &.{vh});
            defer backend.free(a_log_t);
            const dt_t = try backend.fromFloat32Shape(inputs.dt_bias, &.{vh});
            defer backend.free(dt_t);
            const norm_t = try backend.fromFloat32Shape(inputs.norm_w, &.{dv});
            defer backend.free(norm_t);
            var at: usize = 0;
            for (sizes) |n| {
                const mixed_t = try backend.fromFloat32Shape(inputs.mixed[at * conv_dim ..][0 .. n * conv_dim], &.{ @intCast(n), conv_dim });
                defer backend.free(mixed_t);
                const z_t = try backend.fromFloat32Shape(inputs.z[at * value_dim ..][0 .. n * value_dim], &.{ @intCast(n), value_dim });
                defer backend.free(z_t);
                const beta_t = try backend.fromFloat32Shape(inputs.beta[at * vh ..][0 .. n * vh], &.{ @intCast(n), vh });
                defer backend.free(beta_t);
                const a_t = try backend.fromFloat32Shape(inputs.a_proj[at * vh ..][0 .. n * vh], &.{ @intCast(n), vh });
                defer backend.free(a_t);
                const core = (try backend.gatedDeltaStep(&.{
                    .mixed = mixed_t,
                    .z = z_t,
                    .beta = beta_t,
                    .a = a_t,
                    .conv_weight = conv_weight,
                    .a_log = a_log_t,
                    .dt_bias = dt_t,
                    .norm_weight = norm_t,
                    .conv_in = conv_states[parity],
                    .conv_out = conv_states[1 - parity],
                    .recurrent_in = rec_states[parity],
                    .recurrent_out = rec_states[1 - parity],
                    .rows = n,
                    .key_heads = kh,
                    .value_heads = vh,
                    .key_head_dim = dk,
                    .value_head_dim = dv,
                    .kernel = kernel,
                    .eps = 1e-6,
                })) orelse return error.TestUnexpectedResult;
                defer backend.free(core);
                const values = try backend.toFloat32(core, allocator);
                defer allocator.free(values);
                @memcpy(out[at * value_dim ..][0 .. n * value_dim], values);
                at += n;
                parity = 1 - parity;
            }
        }
    };
    const inputs = .{ .mixed = &mixed, .z = &z, .beta = &beta, .a_proj = &a_proj, .conv_w = &conv_w, .a_log = &a_log, .dt_bias = &dt_bias, .norm_w = &norm_w };
    var whole: [rows * value_dim]f32 = undefined;
    var stepped: [rows * value_dim]f32 = undefined;
    try Run.chunks(&cb, a, &.{rows}, inputs, &whole);
    try Run.chunks(&cb, a, &.{ 5, 1, 1, 1 }, inputs, &stepped);
    try std.testing.expectEqualSlices(f32, &whole, &stepped);
}

test "gated delta step with tiled heads and sigmoid gate carries state across chunks exactly" {
    try built_architectures.skipUnless(.gpt);
    // Qwen4's recurrent layers use head_map=.tiled (value head h reads key
    // head h % key_heads, so value_heads is a multiple of key_heads, unlike
    // the .grouped default) and gate=.sigmoid (not .silu). Neither is
    // exercised by the test above; repeat its exact chunking-equivalence
    // check under Qwen4's actual configuration before qwen4_ops.zig's
    // multi-row prefill relies on it.
    const a = std.testing.allocator;
    var store = native_compute_mod.WeightStore{ .allocator = a, .resident_weights = .{}, .lazy_weights = .{} };
    defer deinitDenseTestWeightStore(a, &store);
    var compute = native_compute_mod.NativeCompute.init(a, &store, null);
    defer compute.deinit();
    const cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute_mod.vtable_impl };
    const kh = 4;
    const vh = 8;
    const dk = 8;
    const dv = 8;
    const kernel = 4;
    const rows = 8;
    const conv_dim = kh * dk * 2 + vh * dv;
    const value_dim = vh * dv;
    var prng = std.Random.DefaultPrng.init(0x9a7ed2026);
    const random = prng.random();
    const fill = struct {
        fn f(r: std.Random, buf: []f32, scale: f32) void {
            for (buf) |*v| v.* = (r.float(f32) * 2 - 1) * scale;
        }
    }.f;
    var mixed: [rows * conv_dim]f32 = undefined;
    var z: [rows * value_dim]f32 = undefined;
    var beta: [rows * vh]f32 = undefined;
    var a_proj: [rows * vh]f32 = undefined;
    var conv_w: [conv_dim * kernel]f32 = undefined;
    var a_log: [vh]f32 = undefined;
    var dt_bias: [vh]f32 = undefined;
    var norm_w: [dv]f32 = undefined;
    fill(random, &mixed, 1);
    fill(random, &z, 1);
    fill(random, &beta, 1);
    fill(random, &a_proj, 1);
    fill(random, &conv_w, 0.5);
    fill(random, &a_log, 0.5);
    fill(random, &dt_bias, 0.5);
    fill(random, &norm_w, 1);
    const Run = struct {
        fn chunks(backend: *const ComputeBackend, allocator: std.mem.Allocator, sizes: []const usize, inputs: anytype, out: []f32) !void {
            const zero_conv = @as([conv_dim * kernel]f32, @splat(0));
            const zero_rec = @as([vh * dk * dv]f32, @splat(0));
            const conv_states = [_]CT{ try backend.fromFloat32Shape(&zero_conv, &.{ conv_dim, kernel }), try backend.fromFloat32Shape(&zero_conv, &.{ conv_dim, kernel }) };
            defer for (conv_states) |state| backend.free(state);
            const rec_states = [_]CT{ try backend.fromFloat32Shape(&zero_rec, &.{ vh, dk * dv }), try backend.fromFloat32Shape(&zero_rec, &.{ vh, dk * dv }) };
            defer for (rec_states) |state| backend.free(state);
            var parity: usize = 0;
            const conv_weight = try backend.fromFloat32Shape(inputs.conv_w, &.{ conv_dim, kernel });
            defer backend.free(conv_weight);
            const a_log_t = try backend.fromFloat32Shape(inputs.a_log, &.{vh});
            defer backend.free(a_log_t);
            const dt_t = try backend.fromFloat32Shape(inputs.dt_bias, &.{vh});
            defer backend.free(dt_t);
            const norm_t = try backend.fromFloat32Shape(inputs.norm_w, &.{dv});
            defer backend.free(norm_t);
            var at: usize = 0;
            for (sizes) |n| {
                const mixed_t = try backend.fromFloat32Shape(inputs.mixed[at * conv_dim ..][0 .. n * conv_dim], &.{ @intCast(n), conv_dim });
                defer backend.free(mixed_t);
                const z_t = try backend.fromFloat32Shape(inputs.z[at * value_dim ..][0 .. n * value_dim], &.{ @intCast(n), value_dim });
                defer backend.free(z_t);
                const beta_t = try backend.fromFloat32Shape(inputs.beta[at * vh ..][0 .. n * vh], &.{ @intCast(n), vh });
                defer backend.free(beta_t);
                const a_t = try backend.fromFloat32Shape(inputs.a_proj[at * vh ..][0 .. n * vh], &.{ @intCast(n), vh });
                defer backend.free(a_t);
                const core = (try backend.gatedDeltaStep(&.{
                    .mixed = mixed_t,
                    .z = z_t,
                    .beta = beta_t,
                    .a = a_t,
                    .conv_weight = conv_weight,
                    .a_log = a_log_t,
                    .dt_bias = dt_t,
                    .norm_weight = norm_t,
                    .conv_in = conv_states[parity],
                    .conv_out = conv_states[1 - parity],
                    .recurrent_in = rec_states[parity],
                    .recurrent_out = rec_states[1 - parity],
                    .rows = n,
                    .key_heads = kh,
                    .value_heads = vh,
                    .key_head_dim = dk,
                    .value_head_dim = dv,
                    .kernel = kernel,
                    .eps = 1e-6,
                    .head_map = .tiled,
                    .gate = .sigmoid,
                })) orelse return error.TestUnexpectedResult;
                defer backend.free(core);
                const values = try backend.toFloat32(core, allocator);
                defer allocator.free(values);
                @memcpy(out[at * value_dim ..][0 .. n * value_dim], values);
                at += n;
                parity = 1 - parity;
            }
        }
    };
    const inputs = .{ .mixed = &mixed, .z = &z, .beta = &beta, .a_proj = &a_proj, .conv_w = &conv_w, .a_log = &a_log, .dt_bias = &dt_bias, .norm_w = &norm_w };
    var whole: [rows * value_dim]f32 = undefined;
    var stepped: [rows * value_dim]f32 = undefined;
    try Run.chunks(&cb, a, &.{rows}, inputs, &whole);
    try Run.chunks(&cb, a, &.{ 5, 1, 1, 1 }, inputs, &stepped);
    try std.testing.expectEqualSlices(f32, &whole, &stepped);
}

const built_architectures = @import("built.zig");
