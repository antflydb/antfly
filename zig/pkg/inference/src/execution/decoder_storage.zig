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

//! Physical KV storage policy, shared by task admission and decoder runtimes.
const std = @import("std");
const Config = @import("../models/gpt.zig").Config;
const pool = @import("../runtime/kv/pool.zig");
const CapacityPolicy = @import("../runtime/tier/memory.zig").GenerationKvCapacityPolicy;

pub const Options = struct {
    shared_kv: bool = true,
    /// Existing whole-model runtimes address every architectural layer. The
    /// compact recurrent route instead assigns slots only to stored KV layers.
    layer_layout: enum { architectural, stored } = .stored,
    force_sliding_trim: bool = false,
    host_mirrors: bool = true,
};

pub fn poolPlan(backend: pool.BackendKind, dtype: pool.KvDType, config: *const Config, options: Options) pool.KvPoolConfig {
    var plan = pool.KvPoolConfig{
        .backend = backend,
        .dtype = dtype,
        .page_size_tokens = 16,
        .num_layers_packed = @intCast(switch (options.layer_layout) {
            .architectural => config.num_hidden_layers,
            .stored => config.kvStorageLayerCount(),
        }),
        .num_kv_heads = config.maxKvHeads(),
        .head_dim = config.maxHeadDim(),
        .sliding_window_size = config.kvPoolSlidingWindowSize(options.force_sliding_trim),
        .store_cpu_bytes = options.host_mirrors,
    };
    // The device write hook owns a CUDA page's numbers. Its host mirror is
    // read only by fallbacks, so it is mapped and left untouched: cleared
    // allocations were 69 KB a token on Gemma 4 E2B and 165 on E4B, 9 and
    // 21 GB of resident memory at their 131072-token context.
    if (backend == .cuda) {
        plan.demand_paged_host_blocks = true;
        plan.demand_paged_min_key_bytes = cuda_demand_paged_min_key_bytes;
    }
    return plan;
}

/// Smallest key block of a CUDA pool that is mapped instead of cleared: every
/// Gemma 4 page (245 KB of keys on E2B) and anything over a few host pages.
const cuda_demand_paged_min_key_bytes: usize = 64 * 1024;

/// A CUDA request manager owns logical positions; the numerical owner supplies
/// device KV hooks. Shared prompt-cache pools retain their existing storage.
pub fn requestMetadataPool(storage_config: pool.KvPoolConfig) pool.KvPoolConfig {
    var config = storage_config;
    if (config.backend == .cuda) config.store_cpu_bytes = false;
    return config;
}

/// Checkpoint preparation/restore preserves every original logical position.
/// Numerical KV is snapshotted through its device reader, without host mirrors.
pub fn checkpointPool(dtype: pool.KvDType, config: Config) pool.KvPoolConfig {
    var result = poolPlan(.cuda, dtype, &config, .{ .host_mirrors = false });
    result.sliding_window_size = null;
    return result;
}

/// `metal_device`: a Metal request outside the whole-model route (planned
/// and eager steps). Its paged storage keeps a sliding layer's window ring
/// whenever the request is ring eligible (`prepareChunkWindow`), as the
/// whole-model route's does, so both budget the same split ring.
pub const Route = enum { standard, metal_whole_model, metal_device, cuda_device };

/// The storage route of a request that is not on the compiled whole-model
/// route or CUDA's device route.
pub fn pagedRoute(backend: pool.BackendKind) Route {
    return if (backend == .metal) .metal_device else .standard;
}

/// CUDA keeps only the window's rows of a sliding layer for a request that
/// owns its KV alone and never reads or shares its history: no prompt cache,
/// compaction, speculation or draft. The rows it keeps are exact, so sampled
/// and grammar requests qualify.
pub fn cudaWindowEnabled() bool {
    return @import("antfly_platform").env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_KV_WINDOW", true);
}

/// A model whose sliding layers sit beside global ones: the predicate the
/// Metal ring uses.
pub fn cudaWindowConfig(config: Config) bool {
    return config.supportsSplitSwaGlobalKvRing();
}

/// The window a CUDA request's sliding layers may keep in place of their
/// history, zero when the model or the process setting rules it out.
pub fn cudaWindowRows(config: Config) usize {
    if (comptime !@import("build_options").enable_cuda) return 0;
    return if (cudaWindowConfig(config) and !slidingTrimForced() and cudaWindowEnabled()) @intCast(config.sliding_window) else 0;
}

/// Whether a request of `prompt_rows` and `output_rows` may replay its decode
/// steps on CUDA. A window store holds the prompt's last rows and
/// `device_window_decode_headroom_tokens` of answer; a longer answer moves
/// rows mid-decode, which a captured step holding their addresses cannot
/// follow, so that request's steps are launched one by one.
pub fn cudaWindowAllowsReplay(device_window: usize, prompt_rows: usize, output_rows: usize) bool {
    const storage_runtime = @import("../runtime/kv/storage_runtime.zig");
    if (device_window == 0 or output_rows <= storage_runtime.device_window_decode_headroom_tokens) return true;
    return storage_runtime.deviceWindowKeepsHistory(device_window, prompt_rows +| output_rows) catch false;
}

test "a CUDA request whose answer outruns its window store does not replay, and a short request keeps its history and does" {
    // E2B's window: 16 windows of rows are 8,448 tokens.
    try std.testing.expect(cudaWindowAllowsReplay(0, 100000, 8192));
    try std.testing.expect(cudaWindowAllowsReplay(512, 100000, 1024));
    try std.testing.expect(!cudaWindowAllowsReplay(512, 100000, 1025));
    try std.testing.expect(cudaWindowAllowsReplay(512, 100, 4096));
    try std.testing.expect(cudaWindowAllowsReplay(512, 4352, 4096));
    try std.testing.expect(!cudaWindowAllowsReplay(512, 4353, 4096));
}

pub fn cudaWindowEligible(config: Config, request: Request, dtype: pool.KvDType) bool {
    if (comptime !@import("build_options").enable_cuda) return false;
    return dtype == .f16 and cudaWindowConfig(config) and
        !request.prompt_cache and !request.compaction and !request.speculationReadsHistory() and
        !slidingTrimForced() and cudaWindowEnabled();
}

/// Task policy supplies request eligibility; execution owns the physical choice.
pub fn capacityPolicy(route: Route, split_ring_eligible: bool) CapacityPolicy {
    return if ((route == .metal_whole_model or route == .metal_device) and split_ring_eligible) .split_swa_ring else .full_history;
}

pub fn lazyDeviceReservation(config: Config) bool {
    if (config.family != .gemma or !config.hasPle()) return false;
    const mixed_width = config.hasGlobalAttentionLayers() and
        (config.maxKvHeads() != config.effectiveKVHeads() or config.maxHeadDim() != config.headDim());
    return mixed_width or config.num_kv_shared_layers > 0;
}

test "decoder storage preserves physical geometry and metadata-only CUDA owners" {
    const model = Config{
        .num_hidden_layers = 8,
        .num_attention_heads = 4,
        .num_key_value_heads = 2,
        .attention_head_dim = 32,
        .sliding_window = 64,
        .position_encoding = .rope,
    };
    for ([_]pool.BackendKind{ .native, .metal, .cuda }) |backend| {
        const plan = poolPlan(backend, .f16, &model, .{});
        try std.testing.expectEqual(@as(u16, 8), plan.num_layers_packed);
        try std.testing.expectEqual(@as(u32, 2), plan.num_kv_heads);
        try std.testing.expectEqual(@as(u32, 32), plan.head_dim);
        try std.testing.expectEqual(@as(?u32, 64), plan.sliding_window_size);
        const logical = requestMetadataPool(plan);
        try std.testing.expectEqual(backend != .cuda, logical.store_cpu_bytes);
        try std.testing.expect(plan.store_cpu_bytes);
        try std.testing.expectEqual(backend == .cuda, plan.demand_paged_host_blocks);
    }
    const checkpoint = checkpointPool(.f16, model);
    try std.testing.expect(!checkpoint.store_cpu_bytes);
    try std.testing.expect(checkpoint.sliding_window_size == null);
    try std.testing.expectEqual(CapacityPolicy.full_history, capacityPolicy(.standard, true));
    try std.testing.expectEqual(CapacityPolicy.full_history, capacityPolicy(.metal_whole_model, false));
    try std.testing.expectEqual(CapacityPolicy.split_swa_ring, capacityPolicy(.metal_whole_model, true));
    try std.testing.expectEqual(CapacityPolicy.split_swa_ring, capacityPolicy(.metal_device, true));
    try std.testing.expectEqual(CapacityPolicy.full_history, capacityPolicy(.metal_device, false));
    try std.testing.expectEqual(Route.metal_device, pagedRoute(.metal));
    try std.testing.expectEqual(Route.standard, pagedRoute(.native));
}

/// Task semantics supplied before choosing a physical cache layout. This
/// record contains no tokenizer, pipeline or task configuration dependency.
pub const Request = struct {
    pure_greedy: bool,
    grammar: bool,
    prompt_cache: bool,
    compaction: bool,
    speculation: bool,
    draft: bool,
    /// The speculation runs as planned rounds (`planned_speculation`): the
    /// drafter reads only the target's rows inside the sliding window, and a
    /// round's rejected rows are rewritten before any later query reads
    /// them, so the window's ring or window store serves it.
    planned_speculation: bool = false,

    fn speculationReadsHistory(self: Request) bool {
        return (self.speculation or self.draft) and !self.planned_speculation;
    }
};

/// The KV pool a generation request decodes with: `poolPlan`, with the
/// device KV the only copy where a Metal model's planned or prepared route
/// owns it (as the server's resident Metal pools: a host mirror would read
/// rows a planned frame has not run yet, and a pipelined step writes one row
/// past the host's block table), or where it decodes through planned steps
/// (`decoder_routes.plannedDecodeRequested`). The CLI and the dev CLI both
/// take it.
pub fn generationPoolPlan(backend: pool.BackendKind, dtype: pool.KvDType, config: *const Config) pool.KvPoolConfig {
    var plan = poolPlan(backend, dtype, config, .{ .force_sliding_trim = slidingTrimForced() });
    const routes = @import("decoder_routes.zig");
    if (backend == .metal and (routes.metalDeviceOnlyKv(config.*, dtype) or routes.plannedDecodeRequested(config.*))) plan.store_cpu_bytes = false;
    return plan;
}

/// A model's prompt-cache storage, charged for the layers that hold KV: a
/// layer that reads an earlier layer's KV (Gemma 4's shared tail) stores
/// none.
pub fn ensurePromptCacheStorage(cache: *PrefixCache, config: pool.KvPoolConfig, model: *const Config) !?@import("../runtime/kv/prompt_cache.zig").StorageEnsureResult {
    var stored: usize = 0;
    for (0..model.num_hidden_layers) |layer| {
        if (!model.layerSharesKv(layer)) stored += 1;
    }
    cache.setDeviceKvLayers(@intCast(@min(stored, config.num_layers_packed)));
    return cache.ensureStorage(config);
}

test "a Metal pool keeps no host KV mirror for a request that decodes through planned steps" {
    if (comptime !@import("build_options").enable_metal) return error.SkipZigTest;
    const env = @import("../backends/metal_runtime.zig").TestEnvOverride;
    const config = Config{ .family = .qwen3, .num_hidden_layers = 2, .num_attention_heads = 2, .num_key_value_heads = 1, .hidden_size = 64, .position_encoding = .rope };
    {
        const unset = try env.set("ANTFLY_GPT_PLAIN_KV", "0");
        defer unset.restore();
        try std.testing.expect(generationPoolPlan(.metal, .f16, &config).store_cpu_bytes);
    }
    const planned = try env.set("ANTFLY_GPT_PLAIN_KV", "1");
    defer planned.restore();
    try std.testing.expect(!generationPoolPlan(.metal, .f16, &config).store_cpu_bytes);
    // Other backends keep their own policy.
    try std.testing.expect(generationPoolPlan(.native, .f16, &config).store_cpu_bytes);
}

pub fn slidingTrimForced() bool {
    return @import("antfly_platform").env.getenvBoolDefault("ANTFLY_INFERENCE_KV_SLIDING_TRIM", false);
}

pub fn ringRequestEligible(request: Request, sampled_qualified: bool) bool {
    // Select full-history storage before prefill for unsupported consumers;
    // never switch layouts or weaken the read guard after ring eviction.
    return ((request.pure_greedy and !request.grammar) or sampled_qualified) and
        !request.prompt_cache and !request.compaction and !request.speculationReadsHistory();
}

/// The opt-in sampled or grammar ring is a direct eager route. A scheduler
/// or a compiled executor can still require contiguous full-history storage.
pub fn validateSampledRingExecution(request: Request, sampled_qualified: bool, requires_contiguous: bool) !void {
    if (sampled_qualified and requires_contiguous and (!request.pure_greedy or request.grammar))
        return error.UnsupportedKvCachePolicy;
}

pub fn splitRingRequestEligible(config: Config, request: Request, sampled_qualified: bool) bool {
    if (comptime !@import("build_options").enable_metal) return false;
    const sampled_or_grammar = !request.pure_greedy or request.grammar;
    return config.supportsSplitSwaGlobalKvRing() and
        (!sampled_or_grammar or config.num_local_experts == 0) and
        !@import("../architectures/gemma4_runtime.zig").wholeFramePrefillExplicitlyDisabled() and
        ringRequestEligible(request, sampled_qualified) and
        !slidingTrimForced() and
        @import("../backends/metal_kv_storage.zig").MetalKvStorage.splitSwaKvRingEnabled();
}

pub fn splitRingEligible(config: Config, request: Request, dtype: pool.KvDType, sampled_qualified: bool) bool {
    if (comptime !@import("build_options").enable_metal) return false;
    return splitRingRequestEligible(config, request, sampled_qualified) and
        @import("../backends/metal_kv_storage.zig").KeyFormat.fromKvDType(dtype) != null;
}

pub fn routeCapacityPolicy(route: Route, config: Config, request: Request, dtype: pool.KvDType, sampled_qualified: bool) CapacityPolicy {
    if (route == .standard) return .full_history;
    if (route == .cuda_device) return if (cudaWindowEligible(config, request, dtype)) .split_swa_ring else .full_history;
    return capacityPolicy(route, splitRingEligible(config, request, dtype, sampled_qualified));
}

test "a CUDA request that owns its KV alone keeps a sliding layer's window, whatever its sampling" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    if (slidingTrimForced() or !cudaWindowEnabled()) return error.SkipZigTest;
    const config = Config{
        .family = .gemma,
        .hidden_size = 1536,
        .num_hidden_layers = 35,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .vocab_size = 1,
        .sliding_window = 512,
        .sliding_window_pattern = 5,
        .ple_hidden_size = 256,
        .position_encoding = .rope,
    };
    const sampled = Request{ .pure_greedy = false, .grammar = true, .prompt_cache = false, .compaction = false, .speculation = false, .draft = false };
    try std.testing.expectEqual(CapacityPolicy.split_swa_ring, routeCapacityPolicy(.cuda_device, config, sampled, .f16, false));
    // Readers and sharers of history keep it, and so do the other layouts.
    inline for (.{ "prompt_cache", "compaction", "speculation", "draft" }) |field| {
        var request = sampled;
        @field(request, field) = true;
        try std.testing.expectEqual(CapacityPolicy.full_history, routeCapacityPolicy(.cuda_device, config, request, .f16, false));
    }
    try std.testing.expectEqual(CapacityPolicy.full_history, routeCapacityPolicy(.cuda_device, config, sampled, .int8, false));
    try std.testing.expectEqual(CapacityPolicy.full_history, routeCapacityPolicy(.standard, config, sampled, .f16, false));
    var global_only = config;
    global_only.sliding_window = 0;
    try std.testing.expectEqual(CapacityPolicy.full_history, routeCapacityPolicy(.cuda_device, global_only, sampled, .f16, false));
    // The routed-expert layout has no per-layer embedding and takes the
    // window by its channel protocol; a model with neither keeps history.
    var no_ple = config;
    no_ple.ple_hidden_size = 0;
    try std.testing.expect(!no_ple.supportsSplitSwaGlobalKvRing());
    try std.testing.expectEqual(CapacityPolicy.full_history, routeCapacityPolicy(.cuda_device, no_ple, sampled, .f16, false));
    no_ple.gemma4_channel_protocol = true;
    try std.testing.expectEqual(CapacityPolicy.split_swa_ring, routeCapacityPolicy(.cuda_device, no_ple, sampled, .f16, false));
}

pub fn selectedPeakBytes(config: Config, dtype: pool.KvDType, gpu_oracle: bool) !usize {
    const policy = @import("../runtime/kv/selection.zig").defaults;
    const transient = try policy.transientRows();
    var resident_device: usize = 0;
    var largest_row_bytes: usize = 0;
    var largest_key_width: usize = 0;
    var largest_query_width: usize = 0;
    var query_capture: usize = 0;
    for (0..@as(usize, @intCast(config.num_hidden_layers))) |layer| {
        const geometry = try config.kvDonorGeometry(layer);
        if (!config.layerUsesSlidingAttention(layer)) {
            const query_width = try std.math.mul(usize, @intCast(config.num_attention_heads), @intCast(geometry.head_dim));
            largest_query_width = @max(largest_query_width, query_width);
            query_capture = try std.math.add(usize, query_capture, try std.math.mul(usize, policy.query_horizon, try std.math.mul(usize, query_width, @sizeOf(f32))));
        }
        if (!config.isKvDonorLayer(layer) or geometry.sliding) continue;
        const row_bytes = try dtype.bytesForTokenPairChecked(geometry.num_kv_heads, geometry.head_dim);
        resident_device = try std.math.add(usize, resident_device, try std.math.mul(usize, transient, row_bytes));
        largest_row_bytes = @max(largest_row_bytes, row_bytes);
        largest_key_width = @max(largest_key_width, try std.math.mul(usize, @intCast(geometry.num_kv_heads), @intCast(geometry.head_dim)));
    }
    const staged_device = try std.math.mul(usize, transient, largest_row_bytes);
    // Positions, accumulator, GPU result, ranking records, keep bitmap, and
    // retained source/position arrays, rounded upward for alignment overhead.
    const host_selection = try std.math.mul(usize, transient, 80);
    // Metal owns copies of Q and positions, per-query/head normalization, and
    // scores. Consumer dispatches are serial, so only the largest is live.
    const gpu_q = try std.math.mul(usize, policy.query_horizon, try std.math.mul(usize, largest_query_width, @sizeOf(f32)));
    const gpu_query_positions = try std.math.mul(usize, policy.query_horizon, @sizeOf(u32));
    const gpu_key_positions = try std.math.mul(usize, transient, @sizeOf(u32));
    const gpu_norm = try std.math.mul(usize, policy.query_horizon, try std.math.mul(usize, @intCast(config.num_attention_heads), 2 * @sizeOf(f32)));
    const gpu_scores = try std.math.mul(usize, transient, @sizeOf(f32));
    var scorer = try std.math.add(usize, gpu_q, gpu_query_positions);
    scorer = try std.math.add(usize, scorer, gpu_key_positions);
    scorer = try std.math.add(usize, scorer, gpu_norm);
    scorer = try std.math.add(usize, scorer, gpu_scores);
    var oracle: usize = 0;
    if (gpu_oracle) {
        oracle = try std.math.mul(usize, transient, try std.math.mul(usize, largest_key_width, @sizeOf(f32)));
        oracle = try std.math.add(usize, oracle, try std.math.mul(usize, transient, @sizeOf(f64)));
    }
    var total = try std.math.add(usize, resident_device, staged_device);
    total = try std.math.add(usize, total, query_capture);
    total = try std.math.add(usize, total, host_selection);
    total = try std.math.add(usize, total, scorer);
    return std.math.add(usize, total, oracle);
}

/// Enumerate only actual KV owners. Recurrent layers and shared-tail consumers
/// do not acquire duplicate physical planes; the existing model metadata maps
/// donors into architectural or compact stored indices. Backend code sees only
/// typed IDs/head rows, never model family names or inferred dense numbering.
pub fn requiredKvGeometry(config: *const Config, options: Options) !@import("../runtime/kv/device_capacity.zig").Geometry {
    var result = @import("../runtime/kv/device_capacity.zig").Geometry{};
    for (0..config.num_hidden_layers) |layer| {
        if (config.layerUsesQwen35LinearAttention(layer)) continue;
        const donor = if (options.shared_kv) try config.kvStorageLayerIndex(layer) else layer;
        if (donor != layer) continue;
        const geometry = if (options.shared_kv) try config.kvDonorGeometry(layer) else Config.KvDonorGeometry{
            .donor_layer = layer,
            .sliding = config.layerUsesSlidingAttention(layer),
            .num_kv_heads = config.effectiveKVHeadsForLayer(layer),
            .head_dim = config.effectiveHeadDimForLayer(layer),
        };
        // Ring/selected/private layouts need their separate actual ownership
        // contract. Full-history storage may still have a sliding model mask.
        const storage_index = switch (options.layer_layout) {
            .architectural => donor,
            .stored => config.compactQwen35KvStorageLayerIndex(donor) orelse return error.InvalidDeviceCapacityLayout,
        };
        try result.append(.{ .index = std.math.cast(u16, storage_index) orelse return error.InvalidDeviceCapacityLayout, .num_kv_heads = geometry.num_kv_heads, .head_dim = geometry.head_dim });
    }
    return result;
}

test "decoder KV capacity geometry preserves sparse architectural layers and compact stored owners" {
    var model = Config{ .family = .qwen3_5, .num_hidden_layers = 8, .num_attention_heads = 4, .num_key_value_heads = 2, .attention_head_dim = 32, .qwen35_full_attention_interval = 4, .qwen35_has_linear_attention = true };
    const architectural = try requiredKvGeometry(&model, .{ .layer_layout = .architectural });
    try std.testing.expectEqual(@as(u16, 2), architectural.count);
    try std.testing.expectEqual(@as(u16, 3), architectural.layers[0].index);
    try std.testing.expectEqual(@as(u16, 7), architectural.layers[1].index);
    try std.testing.expectEqual(@as(usize, 64), try architectural.layers[0].width());
    model.compact_qwen35_kv = true;
    // A compact flag alone cannot change the validated architecture contract.
    const unsupported_compact = try requiredKvGeometry(&model, .{});
    try std.testing.expectEqual(@as(u16, 3), unsupported_compact.layers[0].index);
    var compact = try @import("../models/gpt.zig").parseConfig(std.testing.allocator, @embedFile("../models/testdata/lightonocr3/config.json"));
    compact.num_hidden_layers = 8;
    compact.compact_qwen35_kv = true;
    try std.testing.expect(compact.usesCompactQwen35Kv());
    const stored = try requiredKvGeometry(&compact, .{});
    try std.testing.expectEqual(@as(u16, 2), stored.count);
    try std.testing.expectEqual(@as(u16, 0), stored.layers[0].index);
    try std.testing.expectEqual(@as(u16, 1), stored.layers[1].index);
    const ordinary = Config{ .num_hidden_layers = 3, .num_attention_heads = 4, .num_key_value_heads = 2, .attention_head_dim = 32 };
    const dense = try requiredKvGeometry(&ordinary, .{});
    try std.testing.expectEqual(@as(u16, 3), dense.count);
    for (dense.items(), 0..) |layer, index| try std.testing.expectEqual(index, layer.index);
}

const DecodeState = @import("decode_state_runtime.zig").NativeDecodeState;
const PrefixCache = @import("../runtime/kv/prompt_cache.zig").PromptPrefixCache;
const Control = @import("../execution_control.zig").InferenceExecutionControl;

const ComputeBackend = @import("../ops/ops.zig").ComputeBackend;
const MetadataStorage = @import("../runtime/kv/storage_runtime.zig").KvStorageRuntime;

pub const PagedReplayRequest = struct {
    exclusive: bool,
    compiled: bool,
    speculative: bool,
    shared_prefix: bool,
    checkpoint: bool,
    exact_history: bool,
    allow_default: bool,
    /// `cudaWindowRows` of the model.
    device_window: usize = 0,
};

/// Install the backend and logical-state bounds together before any KV writes.
/// Interleaved requests and existing sequences keep their current placement.
pub fn preparePagedReplay(backend: *const ComputeBackend, state: *DecodeState, dtype: ?pool.KvDType, request: PagedReplayRequest, prompt_rows: usize, output_rows: usize) !void {
    if (comptime !@import("build_options").enable_cuda) return;
    if (backend.kind() != .cuda or backend.execution_owner != 0 or
        !request.exclusive or request.compiled or request.speculative or request.shared_prefix or request.checkpoint or
        !request.exact_history or dtype != .f16 or !state.isPaged() or
        state.total_tokens != 0 or state.sequence_id != null) return;
    if (!cudaWindowAllowsReplay(request.device_window, prompt_rows, output_rows)) return;
    const fit_probe = @import("antfly_platform").env.getenvBool("ANTFLY_INFERENCE_ATTENTION_MATCH_FIT_PROBE");
    state.cuda_request_replay_capacity = try @import("../ops/cuda/cuda_compute.zig").CudaCompute.configureGemma4RequestReplayCapacity(
        backend,
        prompt_rows,
        output_rows,
        request.allow_default and !fit_probe,
    );
}

/// Borrowed only by the constructing request. Server owns the exact local
/// metadata object, backend and state through generation and subsequent close.
/// It is neither a model identity nor permission to substitute another storage.
pub const NativePrefixBinding = struct {
    backend_ptr: *anyopaque,
    backend_table: *const ComputeBackend.VTable,
    cache: *PrefixCache,
    state: *DecodeState,
    metadata: *MetadataStorage,
    phase: enum { fresh, manager_only, closed } = .fresh,

    pub fn init(backend: *const ComputeBackend, cache: ?*PrefixCache, state: *DecodeState, metadata: ?*MetadataStorage) ?NativePrefixBinding {
        const owner = cache orelse return null;
        const local = metadata orelse return null;
        if (!canonicalNative(backend) or !managerMatches(state, owner) or owner.storagePtr() != null or
            state.kv_storage != local or state.sequence_id != null or state.total_tokens != 0 or !emptyNativeMetadata(local, owner)) return null;
        return .{ .backend_ptr = backend.ptr, .backend_table = backend.vtable, .cache = owner, .state = state, .metadata = local };
    }
    /// Invalidate even when generation exits before attempting cache reuse.
    pub fn deinit(self: *NativePrefixBinding) void {
        self.phase = .closed;
    }
    fn matches(self: *const NativePrefixBinding, backend: *const ComputeBackend, state: *const DecodeState, owner: *PrefixCache) bool {
        if (self.phase == .closed or self.state != state or self.cache != owner or
            self.backend_ptr != backend.ptr or self.backend_table != backend.vtable or !canonicalNative(backend) or
            !managerMatches(state, owner) or owner.storagePtr() != null or !nativeMetadataGeometry(self.metadata, owner)) return false;
        return switch (self.phase) {
            .fresh => state.kv_storage == self.metadata,
            .manager_only => state.kv_storage == null,
            .closed => false,
        };
    }
};
fn canonicalNative(backend: *const ComputeBackend) bool {
    return @import("../ops/native_compute.zig").isCanonicalVTable(backend.vtable) and backend.kind() == .native;
}
fn managerMatches(state: *const DecodeState, cache: *PrefixCache) bool {
    if (state.kv_manager != cache.managerPtr() or state.pool_id != cache.pool_id) return false;
    const storage = cache.manager.getPool(cache.pool_id orelse return false) orelse return false;
    return storage.config.backend == .native and storage.config.store_cpu_bytes;
}
fn nativeMetadataGeometry(metadata: *const MetadataStorage, owner: *PrefixCache) bool {
    const config = owner.pool_config orelse return false;
    return metadata.device_write_hook == null and metadata.storage.config.backend == .native and metadata.storage.config.compatible(config);
}
fn emptyNativeMetadata(metadata: *const MetadataStorage, owner: *PrefixCache) bool {
    if (!nativeMetadataGeometry(metadata, owner) or metadata.storage.liveBlocks() != 0) return false;
    for (metadata.sequences.items) |sequence| if (sequence.active) return false;
    return true;
}

/// Validate physical selected-position support before task request allocation.
pub fn validateSelectedRoute(selected: bool, backend: @import("../ops/ops.zig").BackendKind, scheduled: bool) !void {
    if (selected and (backend != .metal or scheduled)) return error.UnsupportedKvCachePolicy;
}

pub fn validateSelectedTokenBudget(selected: bool, max_tokens: usize, protected: []const @import("../runtime/kv/selection.zig").ProtectedSpan) !void {
    if (!selected) return;
    const selection = @import("../runtime/kv/selection.zig");
    if (try selection.mandatoryRowCount(selection.defaults, @intCast(max_tokens), protected) > selection.defaults.target_rows)
        return error.ProtectedRowsExceedTarget;
}

/// Cooperative metadata scopes require a shared prefix cache and a provider
/// that can drain its current batch without replacing the execution owner.
pub fn kvMetadataPhase(backend: *const ComputeBackend, has_prefix_cache: bool) @import("../ops/execution_scope.zig").Phase {
    return if (has_prefix_cache and backend.execution_batch_drain != null and
        @import("antfly_platform").env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_KV_METADATA_SCOPE", true)) .metadata else .step;
}

/// Borrowed request lifetime, not a new execution engine. The loaded runtime
/// owns state and model configuration; no allocation occurs on the ordinary path.
pub const SelectedRequest = struct {
    state: ?*DecodeState = null,
    model: ?*const Config = null,
    enabled: bool = false,
    gpu_oracle: bool = false,

    pub const CommitContext = struct {
        has_prefix_cache: bool = false,
        execution: @import("../execution_control.zig").ExecutionAccess = .{},
        cleanup_owner: ?*const @import("cleanup_owner.zig").Owner = null,
        backend: *const ComputeBackend,
    };

    pub fn begin(enabled: bool, backend: *const ComputeBackend, scheduled: bool, state: *DecodeState, model: *const Config, dtype: ?pool.KvDType, peak_limit: usize, gpu_oracle: bool, protected: []const @import("../runtime/kv/selection.zig").ProtectedSpan) !SelectedRequest {
        var guard = SelectedRequest{ .state = state, .model = model, .enabled = enabled, .gpu_oracle = gpu_oracle };
        if (!enabled) return guard;
        state.selection_protected_spans = protected;
        errdefer guard.deinit();
        try validateSelectedRoute(true, backend.kind(), scheduled);
        const peak = try selectedPeakBytes(model.*, dtype orelse return error.UnsupportedKvCachePolicy, gpu_oracle);
        if (peak > peak_limit) return error.MemoryBudgetExceeded;
        try state.prepareSelectedGlobalDonors(model.*);
        return guard;
    }

    /// Maintenance sees the just-completed forward, before the accepted token
    /// extends logical KV. One execution scope excludes both physical changes;
    /// each canonical state helper takes its own KV lock inside that scope.
    /// The request borrows no epoch or provider across operations.
    pub fn commitGeneratedToken(self: *const SelectedRequest, cursor: *@import("decode_state_runtime.zig").BorrowedDecodeStateRuntime, context: CommitContext) !usize {
        return self.commitGeneratedTokenUsing(cursor, context);
    }

    fn commitGeneratedTokenUsing(self: *const SelectedRequest, cursor: anytype, context: CommitContext) !usize {
        const state = self.state orelse return error.InvalidDecodeStorageRequest;
        if (state != cursor.state) return error.InvalidDecodeStorageRequest;
        const model = if (self.enabled) self.model orelse return error.InvalidDecodeStorageRequest else null;
        var access = context.execution;
        // Preserve the ordinary unshared path. Selected maintenance also needs
        // the model's execution exclusion, even without shared KV metadata.
        if (!self.enabled and state.kv_lock == null) access.mutex = null;
        if (access.mutex != null and access.mutex == state.kv_lock) return error.InvalidDecodeStorageRequest;
        var scope = try access.acquireScopeForPhase(kvMetadataPhase(context.backend, context.has_prefix_cache and !self.enabled));
        defer if (scope) |*held| held.deinit();
        if (access.control) |control| try control.check();
        // A parked caller can rotate B while acquireScope waits. Read only the
        // actual caller's now-current owner after acquiring its execution lane.
        const current = @import("cleanup_context.zig").Context{
            .boundary = if (context.cleanup_owner) |owner| owner.epoch() else null,
            .operation = context.backend.operationToken(),
        };
        if (model) |configuration| try state.compactSelectedGlobalDonors(configuration.*, access.control, self.gpu_oracle);
        if (access.control) |control| try control.check();
        return cursor.appendGeneratedTokenWithCleanup(current);
    }

    pub fn deinit(self: *SelectedRequest) void {
        const state = self.state orelse return;
        self.state = null;
        if (!self.enabled) return;
        state.selection_capture_enabled = false;
        state.selection_protected_spans = &.{};
        state.clearSelectionQueries();
    }
};

/// Task supplies privacy/semantic eligibility and an opaque caller namespace.
/// Runtime alone validates the physical state/cache ownership and supported model.
pub const PrefixRequest = struct {
    enabled: bool,
    namespace: ?[]const u8,
    has_media: bool,
    speculation: bool,
    compaction: bool,
    compiled: bool,
};

fn prefixStorageMatches(backend: *const ComputeBackend, binding: ?*const NativePrefixBinding, state: *const DecodeState, cache: *PrefixCache) bool {
    if (state.kv_manager != cache.managerPtr() or state.pool_id != cache.pool_id) return false;
    if (cache.storagePtr()) |shared| return state.kv_storage == shared;
    const native = binding orelse return false;
    return native.matches(backend, state, cache);
}

fn prefixReusable(backend: *const ComputeBackend, binding: ?*const NativePrefixBinding, state: *const DecodeState, model: *const Config, owner: *PrefixCache, request: PrefixRequest) bool {
    return request.enabled and request.namespace != null and !request.has_media and !request.speculation and !request.compaction and !request.compiled and
        !DecodeState.requiresDeepSeekV4CompressedCache(model.*) and !model.isQwen35() and state.isPaged() and prefixStorageMatches(backend, binding, state, owner);
}

/// Cache hits become state-owned only after seeding succeeds. The temporary hit
/// is rolled back on cancellation or seed refusal, preserving the reusable entry.
/// `ANTFLY_GEN_STAGE_DEBUG=1`: why a prompt-cache lookup or store did not happen.
fn tracePrefix(comptime what: []const u8, args: anytype) void {
    if (!@import("antfly_platform").env.getenvBool("ANTFLY_GEN_STAGE_DEBUG")) return;
    std.debug.print("prompt_prefix " ++ what ++ "\n", args);
}

fn traceReusable(comptime op: []const u8, backend: *const ComputeBackend, binding: ?*const NativePrefixBinding, state: *const DecodeState, owner: *PrefixCache, request: PrefixRequest) void {
    tracePrefix(op ++ " declined enabled={} keyed={} media={} speculation={} compaction={} compiled={} paged={} same_manager={} same_pool={} shared_storage={} storage_matches={} binding={}", .{
        request.enabled,            request.namespace != null,                            request.has_media,
        request.speculation,        request.compaction,                                   request.compiled,
        state.isPaged(),            state.kv_manager == owner.managerPtr(),               state.pool_id == owner.pool_id,
        owner.storagePtr() != null, prefixStorageMatches(backend, binding, state, owner), binding != null,
    });
}

pub fn attachPromptPrefix(backend: *const ComputeBackend, binding: ?*NativePrefixBinding, state: *DecodeState, model: *const Config, cache: ?*PrefixCache, request: PrefixRequest, tokens: []const i64, control: ?Control) !usize {
    const owner = cache orelse return 0;
    if (!prefixReusable(backend, binding, state, model, owner, request)) {
        traceReusable("attach", backend, binding, state, owner, request);
        return 0;
    }
    if (state.sequence_id != null) {
        tracePrefix("attach declined: the state already has a sequence", .{});
        return 0;
    }
    const page_size = owner.pageSize() orelse return 0;
    if (page_size == 0 or tokens.len <= page_size) {
        tracePrefix("attach declined: prompt {d} tokens, page {d}", .{ tokens.len, page_size });
        return 0;
    }
    if (binding) |native| if (owner.storagePtr() == null) {
        if (native.phase != .fresh or state.total_tokens != 0 or !emptyNativeMetadata(native.metadata, owner)) {
            tracePrefix("attach declined: native binding phase={s} total={d}", .{ @tagName(native.phase), state.total_tokens });
            return 0;
        }
    };
    if (control) |active| try active.check();
    const hit = (owner.attachLongestPrefix(request.namespace.?, tokens, tokens.len - page_size) catch |err| {
        std.log.warn("prompt cache lookup failed; continuing without reuse: {s}", .{@errorName(err)});
        return 0;
    }) orelse {
        tracePrefix("attach miss: no stored prefix over {d} tokens", .{tokens.len});
        return 0;
    };
    var seeded = false;
    defer if (!seeded) owner.releaseAttachedPrefix(hit);
    if (control) |active| try active.check();
    if (binding) |native| if (owner.storagePtr() == null) {
        if (!native.matches(backend, state, owner) or native.phase != .fresh or state.sequence_id != null or state.total_tokens != 0 or !emptyNativeMetadata(native.metadata, owner)) return 0;
    };
    // Native numerical attention owns its host payload in the shared manager.
    // The exact constructor-bound local metadata is unused before prefill.
    const previous_metadata = state.kv_storage;
    if (owner.storagePtr() == null) state.kv_storage = null;
    state.seedAttachedPrefix(hit.sequence_id, hit.token_count) catch |err| {
        state.kv_storage = previous_metadata;
        std.log.warn("prompt cache seed failed; continuing without reuse: {s}", .{@errorName(err)});
        return 0;
    };
    if (binding) |native| if (owner.storagePtr() == null) {
        native.phase = .manager_only;
    };
    seeded = true;
    return hit.token_count;
}

/// Insertion remains an optional acceleration after successful prefill. Task
/// semantics may prohibit sharing even when the storage would otherwise match.
pub fn storePromptPrefix(backend: *const ComputeBackend, binding: ?*const NativePrefixBinding, state: *const DecodeState, cache: ?*PrefixCache, request: PrefixRequest, tokens: []const i64) void {
    const owner = cache orelse return;
    if (!request.enabled or request.namespace == null or request.has_media or !prefixStorageMatches(backend, binding, state, owner)) {
        traceReusable("store", backend, binding, state, owner, request);
        return;
    }
    const sequence = state.sequence_id orelse {
        tracePrefix("store declined: no sequence", .{});
        return;
    };
    tracePrefix("store {d} tokens", .{tokens.len});
    owner.storeFromSequence(request.namespace.?, tokens, sequence) catch |err| {
        std.log.warn("prompt cache store failed; continuing without insertion: {s}", .{@errorName(err)});
    };
}

/// Current executable/storage capabilities, supplied by the owning runtime.
/// No family-name inference or task configuration is part of physical routing.
pub const ActiveRoute = struct {
    backend: @import("../ops/ops.zig").BackendKind,
    compiled_backend: ?@import("../ops/ops.zig").BackendKind,
    whole_model: bool,
    has_graph: bool,
    dtype: ?pool.KvDType,
    pub fn storageRoute(self: ActiveRoute, state: *const DecodeState) Route {
        return if (self.compiled_backend == .metal and self.whole_model and self.has_graph and
            state.isPaged() and self.backend == .metal and self.dtype != null) .metal_whole_model else .standard;
    }
};

/// Task excludes the final sampled-but-unmaterialized token before calling.
/// Runtime retains only qualified current storage and the cache's radix policy.
pub fn storeGeneratedPromptPrefix(backend: *const ComputeBackend, binding: ?*const NativePrefixBinding, state: *const DecodeState, model: *const Config, cache: ?*PrefixCache, request: PrefixRequest, materialized_tokens: []const i64) void {
    const owner = cache orelse return;
    if (!prefixReusable(backend, binding, state, model, owner, request)) return;
    const sequence = state.sequence_id orelse return;
    owner.storeGeneratedPrefixFromSequence(request.namespace.?, materialized_tokens, sequence) catch |err| {
        std.log.warn("radix continuation cache store failed: {s}", .{@errorName(err)});
    };
}

const PrefixFixture = struct {
    const model = Config{ .hidden_size = 2, .num_hidden_layers = 1, .num_attention_heads = 1, .num_key_value_heads = 1, .attention_head_dim = 2 };
    fn populate(backend: *const ComputeBackend, cache: *PrefixCache) !void {
        cache.configure(.{ .enabled = true, .mode = .simple, .min_tokens = 2, .max_bytes = 1 << 20 });
        const ensured = (try cache.ensureStorage(.{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 2 })).?;
        var state = DecodeState.initPaged(std.testing.allocator, cache.managerPtr(), cache.pool_id.?, null);
        state.kv_storage = ensured.storage;
        defer state.deinit();
        const sequence = try cache.manager.attachSequence(cache.pool_id.?);
        state.sequence_id = sequence;
        try cache.manager.appendTokens(sequence, 4);
        const stored_sequence = try ensured.storage.attachSequence(ensured.storage.poolId());
        try std.testing.expectEqual(sequence, stored_sequence);
        try ensured.storage.appendTokens(sequence, 4);
        state.total_tokens = 4;
        try ensured.storage.writeFullLayerKv(sequence, 0, 4, &.{ 1, 2, 3, 4, 5, 6, 7, 8 }, &.{ 11, 12, 13, 14, 15, 16, 17, 18 });
        storePromptPrefix(backend, null, &state, cache, request, &.{ 1, 2, 3, 4 });
        try std.testing.expectEqual(@as(usize, 1), cache.stats().live_entries);
    }
    const request = PrefixRequest{ .enabled = true, .namespace = "tenant-a", .has_media = false, .speculation = false, .compaction = false, .compiled = false };
    fn activeSequences(cache: *PrefixCache) usize {
        var count: usize = 0;
        for (cache.manager.sequences.items) |sequence| if (sequence.active) {
            count += 1;
        };
        return count;
    }
};

test "decoder storage prefix runtime refuses unsupported model policy foreign storage and private namespace before attachment" {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    var cache = PrefixCache.init(std.testing.allocator);
    defer cache.deinit();
    try PrefixFixture.populate(&backend, &cache);
    var state = DecodeState.initPaged(std.testing.allocator, cache.managerPtr(), cache.pool_id.?, null);
    state.kv_storage = cache.storagePtr();
    defer state.deinit();
    const tokens = [_]i64{ 1, 2, 3, 9 };
    const wrong_model = Config{ .family = .qwen3_5 };
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, null, &state, &wrong_model, &cache, PrefixFixture.request, &tokens, null));
    const model = PrefixFixture.model;
    const storage = state.kv_storage;
    state.kv_storage = null;
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, null, &state, &model, &cache, PrefixFixture.request, &tokens, null));
    state.kv_storage = storage;
    var foreign = PrefixCache.init(std.testing.allocator);
    defer foreign.deinit();
    try PrefixFixture.populate(&backend, &foreign);
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, null, &state, &model, &foreign, PrefixFixture.request, &tokens, null));
    var private_request = PrefixFixture.request;
    private_request.enabled = false;
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, null, &state, &model, &cache, private_request, &tokens, null));
    private_request = PrefixFixture.request;
    private_request.namespace = "tenant-b";
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, null, &state, &model, &cache, private_request, &tokens, null));
    try std.testing.expect(state.sequence_id == null);
    try std.testing.expectEqual(@as(usize, 0), PrefixFixture.activeSequences(&cache));
    try std.testing.expectEqual(@as(u64, 0), cache.stats().hits);
}

test "decoder storage prefix cancellation releases attached sequence and leaves cached prefix reusable" {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    var cache = PrefixCache.init(std.testing.allocator);
    defer cache.deinit();
    try PrefixFixture.populate(&backend, &cache);
    var state = DecodeState.initPaged(std.testing.allocator, cache.managerPtr(), cache.pool_id.?, null);
    state.kv_storage = cache.storagePtr();
    defer state.deinit();
    const model = PrefixFixture.model;
    const Cancel = struct {
        cache: *PrefixCache,
        checks: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.checks += 1;
            if (self.checks == 2) {
                try std.testing.expectEqual(@as(usize, 1), PrefixFixture.activeSequences(self.cache));
                return error.Cancelled;
            }
        }
    };
    var cancel = Cancel{ .cache = &cache };
    try std.testing.expectError(error.Cancelled, attachPromptPrefix(&backend, null, &state, &model, &cache, PrefixFixture.request, &.{ 1, 2, 3, 9 }, .{ .ptr = &cancel, .check_fn = Cancel.check }));
    try std.testing.expectEqual(@as(usize, 2), cancel.checks);
    try std.testing.expect(state.sequence_id == null and state.total_tokens == 0);
    try std.testing.expectEqual(@as(usize, 0), PrefixFixture.activeSequences(&cache));
    try std.testing.expectEqual(@as(usize, 1), cache.stats().live_entries);
    try std.testing.expectEqual(@as(usize, 2), try attachPromptPrefix(&backend, null, &state, &model, &cache, PrefixFixture.request, &.{ 1, 2, 3, 9 }, null));
}

test "decoder storage seeded prefix retains actual Native KV payload after cache eviction" {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    const a = std.testing.allocator;
    var cache = PrefixCache.init(a);
    defer cache.deinit();
    try PrefixFixture.populate(&backend, &cache);
    var state = DecodeState.initPaged(a, cache.managerPtr(), cache.pool_id.?, null);
    state.kv_storage = cache.storagePtr();
    defer state.deinit();
    const model = PrefixFixture.model;
    try std.testing.expectEqual(@as(usize, 2), try attachPromptPrefix(&backend, null, &state, &model, &cache, PrefixFixture.request, &.{ 1, 2, 3, 9 }, null));
    cache.configure(.{ .enabled = true, .mode = .simple, .min_tokens = 2, .max_bytes = 0 });
    try std.testing.expectEqual(@as(usize, 0), cache.stats().live_entries);
    try std.testing.expectEqual(@as(usize, 2), state.total_tokens);
    try std.testing.expectEqual(@as(?usize, 2), cache.manager.tokenCount(state.sequence_id.?));
    const values = try state.kv_storage.?.gatherLayerKv(a, state.sequence_id.?, 0, 2);
    defer a.free(values.k);
    defer a.free(values.v);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, values.k);
    try std.testing.expectEqualSlices(f32, &.{ 11, 12, 13, 14 }, values.v);
}

test "decoder selected request rejects unsupported physical routes and unwinds actual captured queries on preparation failure" {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    try validateSelectedRoute(false, .native, false);
    try std.testing.expectError(error.UnsupportedKvCachePolicy, validateSelectedRoute(true, .cuda, false));
    try std.testing.expectError(error.UnsupportedKvCachePolicy, validateSelectedRoute(true, .metal, true));
    var state = DecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    const model = PrefixFixture.model;
    var disabled = try SelectedRequest.begin(false, &backend, false, &state, &model, null, 0, false, &.{});
    disabled.deinit();
    state.selection_capture_enabled = true;
    try DecodeState.captureSelectionQueries(&state, 0, 0, 0, 1, 2, &.{ 3, 4 });
    try std.testing.expectEqual(@as(usize, 1), state.selection_queries.items.len);
    try std.testing.expectError(error.UnsupportedKvCachePolicy, SelectedRequest.begin(true, &backend, false, &state, &model, null, std.math.maxInt(usize), false, &.{}));
    try std.testing.expect(!state.selection_capture_enabled and state.selection_protected_spans.len == 0);
    try std.testing.expectEqual(@as(usize, 0), state.selection_queries.items.len);
    try std.testing.expectError(error.UnsupportedKvCachePolicy, SelectedRequest.begin(true, &backend, false, &state, &model, .f16, std.math.maxInt(usize), false, &.{}));
    try std.testing.expect(!state.selection_capture_enabled);
}

test "decoder storage physical route requires current backend executable and paged owner" {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    var state = DecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    var route = ActiveRoute{ .backend = .metal, .compiled_backend = .metal, .whole_model = true, .has_graph = true, .dtype = .f16 };
    try std.testing.expectEqual(Route.standard, route.storageRoute(&state));
    var cache = PrefixCache.init(std.testing.allocator);
    defer cache.deinit();
    try PrefixFixture.populate(&backend, &cache);
    var paged = DecodeState.initPaged(std.testing.allocator, cache.managerPtr(), cache.pool_id.?, null);
    paged.kv_storage = cache.storagePtr();
    defer paged.deinit();
    try std.testing.expectEqual(Route.metal_whole_model, route.storageRoute(&paged));
    route.backend = .native;
    try std.testing.expectEqual(Route.standard, route.storageRoute(&paged));
    route.backend = .metal;
    route.has_graph = false;
    try std.testing.expectEqual(Route.standard, route.storageRoute(&paged));
    route.has_graph = true;
    route.dtype = null;
    try std.testing.expectEqual(Route.standard, route.storageRoute(&paged));
}

test "decoder storage ordinary disabled policies perform no allocator requests" {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var state = DecodeState.initContiguous(failing.allocator());
    defer state.deinit();
    var cache = PrefixCache.init(failing.allocator());
    defer cache.deinit();
    const model = PrefixFixture.model;
    var selected = try SelectedRequest.begin(false, &backend, false, &state, &model, null, 0, false, &.{});
    var cursor = @import("decode_state_runtime.zig").BorrowedDecodeStateRuntime.init(&state);
    try std.testing.expectEqual(@as(usize, 1), try selected.commitGeneratedToken(&cursor, .{ .backend = &backend }));
    selected.deinit();
    var request = PrefixFixture.request;
    request.enabled = false;
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, null, &state, &model, &cache, request, &.{ 1, 2, 3, 4 }, null));
    storePromptPrefix(&backend, null, &state, &cache, request, &.{ 1, 2, 3, 4 });
    storeGeneratedPromptPrefix(&backend, null, &state, &model, &cache, request, &.{ 1, 2, 3, 4 });
    try std.testing.expectEqual(@as(usize, 0), failing.allocated_bytes);
    try std.testing.expect(!failing.has_induced_failure);
}

test "decoder storage token commit rejects foreign and closed requests before execution hooks" {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    var state = DecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    var foreign = DecodeState.initContiguous(std.testing.allocator);
    defer foreign.deinit();
    const model = PrefixFixture.model;
    var request = try SelectedRequest.begin(false, &backend, false, &state, &model, null, 0, false, &.{});
    defer request.deinit();
    const Counter = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
        }
    };
    var counter = Counter{};
    const commit = SelectedRequest.CommitContext{ .backend = &backend, .execution = .{ .control = .{ .ptr = &counter, .check_fn = Counter.check } } };
    var cursor = @import("decode_state_runtime.zig").BorrowedDecodeStateRuntime.init(&foreign);
    try std.testing.expectError(error.InvalidDecodeStorageRequest, request.commitGeneratedToken(&cursor, commit));
    var mutex = std.atomic.Mutex.unlocked;
    state.kv_lock = &mutex;
    cursor = .init(&state);
    var recursive = commit;
    recursive.execution.mutex = &mutex;
    try std.testing.expectError(error.InvalidDecodeStorageRequest, request.commitGeneratedToken(&cursor, recursive));
    state.kv_lock = null;
    request.deinit();
    cursor = .init(&state);
    try std.testing.expectError(error.InvalidDecodeStorageRequest, request.commitGeneratedToken(&cursor, commit));
    try std.testing.expectEqual(@as(usize, 0), counter.calls);
    try std.testing.expectEqual(@as(usize, 0), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 0), foreign.total_tokens);
}

test "decoder storage failed selected maintenance never appends and releases execution exclusion" {
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    var state = DecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    state.selection_capture_enabled = true;
    const model = PrefixFixture.model;
    // A prepared request whose device storage has become unavailable. Exercise
    // the actual maintenance failure, not a replacement compaction function.
    var request = SelectedRequest{ .state = &state, .model = &model, .enabled = true };
    defer request.deinit();
    var mutex = std.atomic.Mutex.unlocked;
    const Observe = struct {
        mutex: *std.atomic.Mutex,
        checks: usize = 0,
        cancel: bool = false,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.mutex.tryLock()) {
                self.mutex.unlock();
                return error.ExecutionExclusionMissing;
            }
            self.checks += 1;
            if (self.cancel) return error.Cancelled;
        }
    };
    var observe = Observe{ .mutex = &mutex };
    const commit = SelectedRequest.CommitContext{ .backend = &backend, .execution = .{ .mutex = &mutex, .control = .{ .ptr = &observe, .check_fn = Observe.check } } };
    var cursor = @import("decode_state_runtime.zig").BorrowedDecodeStateRuntime.init(&state);
    try std.testing.expectError(error.DeviceWriteUnsupported, request.commitGeneratedToken(&cursor, commit));
    try std.testing.expect(observe.checks != 0);
    try std.testing.expectEqual(@as(usize, 0), state.total_tokens);
    try std.testing.expect(mutex.tryLock());
    mutex.unlock();
    observe.cancel = true;
    try std.testing.expectError(error.Cancelled, request.commitGeneratedToken(&cursor, commit));
    try std.testing.expectEqual(@as(usize, 0), state.total_tokens);
    try std.testing.expect(mutex.tryLock());
    mutex.unlock();
}

test "decoder storage token commit observes actual caller epoch rotated while waiting" {
    const sink = @import("retirement_sink.zig");
    const Cleanup = @import("cleanup_context.zig").Context;
    const Owner = @import("cleanup_owner.zig").Owner;
    var retained = try sink.Ref.create();
    defer retained.release();
    var first = try retained.enter();
    defer first.finish();
    var second = try retained.enter();
    defer second.finish();
    var owner = Owner{ .owned_epoch = try first.retainEpoch() };
    defer owner.finishAfterUnlock();
    const old_nonce = owner.epoch().?.nonce;
    var context = try @import("../backends/compute_context.zig").BackendContext.init(std.testing.allocator, .native, null);
    defer context.deinit(std.testing.allocator);
    const backend = context.computeBackend();
    var state = DecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    var mutex = std.atomic.Mutex.unlocked;
    var kv_mutex = std.atomic.Mutex.unlocked;
    state.kv_lock = &kv_mutex;
    const model = PrefixFixture.model;
    var request = try SelectedRequest.begin(false, &backend, false, &state, &model, null, 0, false, &.{});
    defer request.deinit();
    const Rotate = struct {
        owner: *Owner,
        next: *sink.Guard,
        mutex: *std.atomic.Mutex,
        rotated: bool = false,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.rotated) return;
            self.owner.owned_epoch.?.release();
            self.owner.owned_epoch = try self.next.retainEpoch();
            self.rotated = true;
            self.mutex.unlock();
        }
    };
    const ObserveAppend = struct {
        state: *DecodeState,
        nonce: u64 = 0,
        fn appendGeneratedTokenWithCleanup(self: *@This(), current: Cleanup) !usize {
            self.nonce = (current.boundary orelse return error.MissingCurrentCleanupEpoch).nonce;
            // Actual canonical append; observe only its explicit capabilities.
            try self.state.appendGeneratedTokenWithCleanup(current);
            return self.state.total_tokens;
        }
    };
    var rotate = Rotate{ .owner = &owner, .next = &second, .mutex = &mutex };
    var cursor = ObserveAppend{ .state = &state };
    try std.testing.expect(mutex.tryLock());
    try std.testing.expectEqual(@as(usize, 1), try request.commitGeneratedTokenUsing(&cursor, .{
        .backend = &backend,
        .cleanup_owner = &owner,
        .execution = .{ .mutex = &mutex, .control = .{ .ptr = &rotate, .check_fn = Rotate.check } },
    }));
    try std.testing.expect(rotate.rotated);
    try std.testing.expect(cursor.nonce != old_nonce);
    try std.testing.expectEqual(owner.epoch().?.nonce, cursor.nonce);
    try std.testing.expect(mutex.tryLock());
    mutex.unlock();
}

const NativePrefixFixture = struct {
    const config = pool.KvPoolConfig{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 2 };
    /// Mirrors both server constructors: ensurePool, request-local metadata,
    /// canonical Native backend, shared manager and matching request state.
    fn populate(cache: *PrefixCache) !void {
        const a = std.testing.allocator;
        var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
        defer context.deinit(a);
        const backend = context.computeBackend();
        cache.configure(.{ .enabled = true, .mode = .simple, .min_tokens = 2, .max_bytes = 1 << 20 });
        const pool_id = (try cache.ensurePool(config)).?;
        var metadata = try MetadataStorage.init(a, config);
        defer metadata.deinit();
        var state = DecodeState.initPaged(a, cache.managerPtr(), pool_id, null);
        state.kv_storage = &metadata;
        defer state.deinit();
        var binding = NativePrefixBinding.init(&backend, cache, &state, &metadata).?;
        defer binding.deinit();
        var cursor = @import("decode_state_runtime.zig").BorrowedDecodeStateRuntime.init(&state);
        try cursor.notePrefill(4);
        // Actual Native attention writes this manager, not the local mirror.
        try cache.manager.writeFullLayerKv(state.sequence_id.?, 0, 4, &.{ 1, 2, 3, 4, 5, 6, 7, 8 }, &.{ 11, 12, 13, 14, 15, 16, 17, 18 });
        storePromptPrefix(&backend, &binding, &state, cache, PrefixFixture.request, &.{ 1, 2, 3, 4 });
        try std.testing.expect(cache.storagePtr() == null);
        try std.testing.expectEqual(@as(usize, 1), cache.stats().live_entries);
        // State, its local metadata and actual source Native context all close.
    }
};

test "decoder Native prefix binding reuses server ensurePool payload after source close and cache eviction" {
    const a = std.testing.allocator;
    var cache = PrefixCache.init(a);
    defer cache.deinit();
    try NativePrefixFixture.populate(&cache);
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    var metadata = try MetadataStorage.init(a, NativePrefixFixture.config);
    defer metadata.deinit();
    var state = DecodeState.initPaged(a, cache.managerPtr(), cache.pool_id.?, null);
    state.kv_storage = &metadata;
    defer state.deinit();
    var binding = NativePrefixBinding.init(&backend, &cache, &state, &metadata).?;
    defer binding.deinit();
    try std.testing.expectEqual(@as(usize, 2), try attachPromptPrefix(&backend, &binding, &state, &PrefixFixture.model, &cache, PrefixFixture.request, &.{ 1, 2, 3, 9 }, null));
    try std.testing.expect(state.kv_storage == null and binding.phase == .manager_only);
    try std.testing.expectEqual(@as(usize, 0), metadata.storage.liveBlocks());
    cache.configure(.{ .enabled = true, .mode = .simple, .min_tokens = 2, .max_bytes = 0 });
    try std.testing.expectEqual(@as(usize, 0), cache.stats().live_entries);
    const values = try cache.manager.gatherLayerKv(a, state.sequence_id.?, 0, 2);
    defer a.free(values.k);
    defer a.free(values.v);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, values.k);
    try std.testing.expectEqualSlices(f32, &.{ 11, 12, 13, 14 }, values.v);
    // Continue through the same runtime with no duplicate local KV store.
    var cursor = @import("decode_state_runtime.zig").BorrowedDecodeStateRuntime.init(&state);
    try cursor.appendPrefillChunk(2);
    try cache.manager.writeLayerKvSuffix(state.sequence_id.?, 0, 4, 2, &.{ 9, 10, 11, 12 }, &.{ 19, 20, 21, 22 });
    try std.testing.expectEqual(@as(usize, 0), metadata.storage.liveBlocks());
    try std.testing.expectEqual(@as(usize, 4), state.total_tokens);
}

test "decoder Native prefix cancellation preserves exact request metadata and rejected foreign or closed bindings never attach" {
    const a = std.testing.allocator;
    var cache = PrefixCache.init(a);
    defer cache.deinit();
    try NativePrefixFixture.populate(&cache);
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    var metadata = try MetadataStorage.init(a, NativePrefixFixture.config);
    defer metadata.deinit();
    var foreign = try MetadataStorage.init(a, NativePrefixFixture.config);
    defer foreign.deinit();
    var state = DecodeState.initPaged(a, cache.managerPtr(), cache.pool_id.?, null);
    state.kv_storage = &metadata;
    defer state.deinit();
    var binding = NativePrefixBinding.init(&backend, &cache, &state, &metadata).?;
    defer binding.deinit();
    state.kv_storage = &foreign;
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, &binding, &state, &PrefixFixture.model, &cache, PrefixFixture.request, &.{ 1, 2, 3, 9 }, null));
    try std.testing.expect(state.kv_storage == &foreign);
    state.kv_storage = &metadata;
    const original_pool = state.pool_id;
    state.pool_id = original_pool.? + 1;
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, &binding, &state, &PrefixFixture.model, &cache, PrefixFixture.request, &.{ 1, 2, 3, 9 }, null));
    state.pool_id = original_pool;
    var copied_table = backend.vtable.*;
    std.mem.doNotOptimizeAway(&copied_table);
    try std.testing.expect(@intFromPtr(&copied_table) != @intFromPtr(backend.vtable));
    var forged = backend;
    forged.vtable = &copied_table;
    try std.testing.expect(NativePrefixBinding.init(&forged, &cache, &state, &metadata) == null);
    const Cancel = struct {
        checks: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.checks += 1;
            if (self.checks == 2) return error.Cancelled;
        }
    };
    var cancel = Cancel{};
    try std.testing.expectError(error.Cancelled, attachPromptPrefix(&backend, &binding, &state, &PrefixFixture.model, &cache, PrefixFixture.request, &.{ 1, 2, 3, 9 }, .{ .ptr = &cancel, .check_fn = Cancel.check }));
    try std.testing.expect(state.kv_storage == &metadata and state.sequence_id == null and state.total_tokens == 0 and binding.phase == .fresh);
    try std.testing.expectEqual(@as(usize, 0), PrefixFixture.activeSequences(&cache));
    binding.deinit();
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, &binding, &state, &PrefixFixture.model, &cache, PrefixFixture.request, &.{ 1, 2, 3, 9 }, null));
    try std.testing.expect(state.kv_storage == &metadata);
}

test "decoder Native populated cache disabled request makes no allocator requests and no hit" {
    const a = std.testing.allocator;
    var cache = PrefixCache.init(a);
    defer cache.deinit();
    try NativePrefixFixture.populate(&cache);
    var context = try @import("../backends/compute_context.zig").BackendContext.init(a, .native, null);
    defer context.deinit(a);
    const backend = context.computeBackend();
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    var state = DecodeState.initPaged(failing.allocator(), cache.managerPtr(), cache.pool_id.?, null);
    defer state.deinit();
    var request = PrefixFixture.request;
    request.enabled = false;
    var selected = try SelectedRequest.begin(false, &backend, false, &state, &PrefixFixture.model, null, 0, false, &.{});
    selected.deinit();
    try std.testing.expectEqual(@as(usize, 0), try attachPromptPrefix(&backend, null, &state, &PrefixFixture.model, &cache, request, &.{ 1, 2, 3, 9 }, null));
    storePromptPrefix(&backend, null, &state, &cache, request, &.{ 1, 2, 3, 9 });
    storeGeneratedPromptPrefix(&backend, null, &state, &PrefixFixture.model, &cache, request, &.{ 1, 2, 3, 9 });
    try std.testing.expectEqual(@as(usize, 0), failing.allocated_bytes);
    try std.testing.expect(!failing.has_induced_failure);
    try std.testing.expectEqual(@as(u64, 0), cache.stats().hits);
    try std.testing.expectEqual(@as(usize, 1), cache.stats().live_entries);
}

test "a CUDA request's host KV mirror is mapped, not cleared, for every Gemma 4 page" {
    if (@import("builtin").os.tag != .linux and @import("builtin").os.tag != .macos) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    // E2B's pool: 15 stored layers, one KV head of width 512, 16-token pages.
    const e2b = Config{
        .num_hidden_layers = 15,
        .num_attention_heads = 8,
        .num_key_value_heads = 1,
        .attention_head_dim = 512,
        .position_encoding = .rope,
    };
    const plan = poolPlan(.cuda, .f16, &e2b, .{});
    var mapped = pool.KvPool.init(plan);
    defer mapped.deinit(allocator);
    try std.testing.expect(mapped.bytesPerKeyBlock() < 1024 * 1024);
    const id = try mapped.acquire(allocator);
    try std.testing.expect(mapped.storage(id).?.mapping != null);
    const row = try mapped.readEncodedToken(id, 14, 15);
    try std.testing.expect(std.mem.allEqual(u8, row.k_bytes, 0));
    try std.testing.expect(std.mem.allEqual(u8, row.v_bytes, 0));
    // The host backends keep their cleared allocations.
    var host = pool.KvPool.init(poolPlan(.native, .f16, &e2b, .{}));
    defer host.deinit(allocator);
    try std.testing.expect(host.storage(try host.acquire(allocator)).?.mapping == null);
}
