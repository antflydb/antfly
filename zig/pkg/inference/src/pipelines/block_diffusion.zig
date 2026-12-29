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

// Request-local token decisions for the 256-position DiffusionGemma canvas.
// Intermediate canvas IDs never enter the encoder cache. The caller encodes
// the final argmax IDs once and supplies a fresh canvas for the next block.
const std = @import("std");
const monotonicNs = @import("antfly_platform").time.monotonicNs;

pub const model = @import("../architectures/diffusion_gemma.zig");
const planned_forward = @import("../architectures/diffusion_gemma_ops.zig");

pub const canvas_length = 256;
pub const Tokens = [canvas_length]u32;
pub const Entropies = [canvas_length]f32;

/// Compute categorical statistics for one position. The weights slice may
/// alias the logits row. Keep the full self-conditioning tensor
/// in BF16, as the next decoder pass reads the processed logits at that dtype.
pub const Position = struct {
    argmax: u32,
    sampled: u32,
    entropy: f32,

    pub fn fromLogits(
        logits: []const f32,
        temperature_value: f32,
        uniform: f32,
        weights: []f32,
        conditioning: []u16,
    ) !Position {
        if (logits.len == 0 or logits.len > std.math.maxInt(u32) or weights.len != logits.len or
            conditioning.len != logits.len or !std.math.isFinite(temperature_value) or temperature_value <= 0 or
            !(uniform >= 0 and uniform < 1)) return error.InvalidSamplingParameters;
        var peak: f32 = -std.math.inf(f32);
        var best: u32 = 0;
        for (logits, weights, conditioning, 0..) |logit, *processed, *signal, index| {
            const value = logit / temperature_value;
            if (!std.math.isFinite(value)) return error.InvalidLogits;
            processed.* = value;
            const bits: u32 = @bitCast(value);
            signal.* = @truncate((bits +% 0x7fff +% ((bits >> 16) & 1)) >> 16);
            if (value > peak) {
                peak = value;
                best = @intCast(index);
            }
        }
        var sum: f64 = 0;
        var weighted_delta: f64 = 0;
        for (weights) |*weight| {
            const delta = weight.* - peak;
            weight.* = @exp(delta);
            sum += weight.*;
            if (weight.* > 0) weighted_delta += @as(f64, weight.*) * delta;
        }
        const threshold = uniform * sum;
        var cumulative: f64 = 0;
        for (weights, 0..) |weight, index| {
            cumulative += weight;
            if (cumulative > threshold) return .{
                .argmax = best,
                .sampled = @intCast(index),
                .entropy = @floatCast(@log(sum) - weighted_delta / sum),
            };
        }
        unreachable; // uniform < 1 and the peak contributes unit mass
    }
};

pub const Refinement = struct {
    previous_argmax: ?Tokens = null,
    completed_steps: u32 = 0,
    committed: bool = false,

    // Number of consecutive transitions with identical argmax IDs across
    // every position. Comparing this count also supports stability > 1.
    stable_transitions: u32 = 0,

    pub const Config = struct {
        max_steps: u32 = 48,
        entropy_bound: f32 = 0.1,
        confidence_threshold: f32 = 0.005,
        stability_threshold: u32 = 1,
        temperature_max: f32 = 0.8,
        temperature_min: f32 = 0.4,
    };

    pub fn temperature(self: Refinement, config: Config) f32 {
        const remaining: f32 = @floatFromInt(config.max_steps - self.completed_steps);
        return config.temperature_min + (config.temperature_max - config.temperature_min) *
            (remaining / @as(f32, @floatFromInt(config.max_steps)));
    }

    pub const Decision = enum { refine, commit };

    pub fn advance(
        self: *Refinement,
        config: Config,
        entropy: *const Entropies,
        argmax: *const Tokens,
        sampled: *const Tokens,
        noise: *const Tokens,
        canvas: *Tokens,
    ) !Decision {
        if (self.committed or self.completed_steps >= config.max_steps) return error.RefinementExhausted;
        var total: f64 = 0;
        var order: [canvas_length]u8 = undefined;
        for (entropy, &order, 0..) |value, *index, i| {
            if (!std.math.isFinite(value) or value < 0) return error.InvalidEntropy;
            index.* = @intCast(i);
            total += value;
        }
        self.stable_transitions = if (self.previous_argmax) |*prev|
            if (std.mem.eql(u32, prev, argmax)) self.stable_transitions + 1 else 0
        else
            0;
        self.previous_argmax = argmax.*;
        self.completed_steps += 1;
        if (self.completed_steps == config.max_steps or
            (self.stable_transitions >= config.stability_threshold and total / canvas_length < config.confidence_threshold))
        {
            self.committed = true;
            canvas.* = argmax.*;
            return .commit;
        }
        std.mem.sort(u8, &order, entropy, struct {
            fn less(values: *const Entropies, a: u8, b: u8) bool {
                return values[a] < values[b];
            }
        }.less);
        // The largest selected entropy is excluded from the cumulative bound.
        // Acceptance is recomputed from scratch on every pass.
        var cumulative: f64 = 0;
        for (order) |i| {
            cumulative += entropy[i];
            const others = @as(f32, @floatCast(cumulative)) - entropy[i];
            canvas[i] = if (others <= config.entropy_bound) sampled[i] else noise[i];
        }
        return .refine;
    }
};

pub const Pass = struct {
    entropy: Entropies,
    argmax: Tokens,
    sampled: Tokens,
    noise: Tokens,
};

pub const Generation = struct {
    emitted_tokens: usize = 0,
    committed_blocks: usize = 0,
    decoder_passes: usize = 0,
    // Host elapsed time at phase boundaries, including any device waits already
    // required by that phase. No extra GPU synchronization is introduced.
    prompt_prefill_ns: u64 = 0,
    refinement_ns: u64 = 0,
    committed_block_encode_ns: u64 = 0,
    reason: enum { length, eos } = .length,
};

pub const TextMemoryPlan = struct {
    host_weights: usize,
    backend_weights: usize,
    request: @import("../runtime/tier/memory.zig").Estimate,
};

/// Rows the encoder processes at once: a text prompt runs in chunks of
/// `TextModel.prompt_chunk_rows`, a media prompt as one, a canvas block as
/// `canvas_length`.
pub fn prefillRows(prompt_tokens: usize, media: bool) usize {
    return @max(if (media) prompt_tokens else @min(prompt_tokens, model.TextModel.prompt_chunk_rows), canvas_length);
}

/// Sizes obtained from the GGUF directory once, before uploading any tensors.
pub const CheckpointMemory = struct {
    host_weights: usize,
    backend_weights: usize,
    largest_dense_upload: usize,
    compact_upload: usize,
    expert_slice: usize,
    vocab: usize,
    mapped_expert_bytes: usize = 0,
    mapped_expert_pages: usize = 0,

    pub fn inspect(store: @import("../models/tensor_store.zig").TensorStore, backend: @import("../backends/backends.zig").BackendType) !CheckpointMemory {
        const file = store.ggufFile() orelse return error.InvalidCheckpoint;
        var dense: usize = 0;
        var largest_upload: usize = 0;
        var compact_upload: usize = 0;
        var expert: usize = 0;
        var streamed_bytes: usize = 0;
        var mapped_experts: usize = 0;
        var mapped_pages: usize = 0;
        var vocab: usize = 0;
        const retain_experts = backend == .cuda and model.cudaResidentBf16ExpertSources();
        for (file.tensors) |t| {
            var size: usize = @sizeOf(f32);
            for (t.dimensions) |d| size = try std.math.mul(usize, size, std.math.cast(usize, d) orelse return error.InvalidTensorShape);
            if (std.mem.endsWith(u8, t.name, "_exps.weight")) {
                if (t.dimensions.len != 3 or t.dimensions[2] == 0) return error.InvalidTensorShape;
                if (retain_experts and t.tensor_type == .known and t.tensor_type.known == .BF16) {
                    const bank_bytes = size / 2;
                    dense = try std.math.add(usize, dense, bank_bytes);
                    if (comptime @import("build_options").enable_cuda) {
                        if (store.streamedGgufDescriptor() != null)
                            largest_upload = @max(largest_upload, @min(bank_bytes, @import("../ops/cuda/cuda_compute.zig").mapped_weight_upload_chunk_bytes));
                    }
                }
                if (store.streamedGgufDescriptor() != null and
                    (std.mem.endsWith(u8, t.name, ".ffn_gate_up_exps.weight") or std.mem.endsWith(u8, t.name, ".ffn_down_exps.weight")))
                {
                    const bytes = @import("../gguf/tensor_types.zig").byteLen(t.tensor_type, t.dimensions) orelse return error.InvalidTensorShape;
                    streamed_bytes = try std.math.add(usize, streamed_bytes, std.math.cast(usize, bytes) orelse return error.InvalidTensorShape);
                    if (retain_experts and t.tensor_type == .known and t.tensor_type.known == .BF16 and t.data_offset % 16 == 0) {
                        const n = std.math.cast(usize, bytes) orelse return error.InvalidTensorShape;
                        const offset = std.math.cast(usize, t.data_offset) orelse return error.InvalidTensorShape;
                        mapped_experts = try std.math.add(usize, mapped_experts, n);
                        mapped_pages = try std.math.add(usize, mapped_pages, try @import("../ops/cuda/mapped_readonly_bank.zig").Bank.pageCharge(offset, n));
                    }
                }
                expert = @max(expert, size / @as(usize, @intCast(t.dimensions[2])));
            } else {
                const bf16 = t.tensor_type == .known and t.tensor_type.known == .BF16;
                const compact = bf16 and backend == .cuda and t.dimensions.len == 2 and model.cudaCompactProjection(t.name);
                dense = try std.math.add(usize, dense, if (compact) size / 2 else size);
                // CUDA widens compact BF16 on-device. Metal initializes the
                // token table directly in its final shared F32 allocation.
                if (bf16 and backend == .cuda) compact_upload = @max(compact_upload, size / 2);
                const direct_table = bf16 and (backend == .metal or backend == .cuda) and std.mem.eql(u8, t.name, "token_embd.weight");
                if (!direct_table) largest_upload = @max(largest_upload, size);
            }
            if (std.mem.eql(u8, t.name, "token_embd.weight") and t.dimensions.len == 2) vocab = @intCast(t.dimensions[1]);
        }
        if (vocab == 0) return error.InvalidCheckpoint;
        const bytes = store.ggufArtifactBytes() orelse return error.InvalidCheckpoint;
        return .{
            .host_weights = try std.math.sub(usize, bytes.len, streamed_bytes),
            .backend_weights = dense,
            .mapped_expert_bytes = mapped_experts,
            .mapped_expert_pages = mapped_pages,
            .largest_dense_upload = largest_upload,
            .compact_upload = compact_upload,
            .expert_slice = expert,
            .vocab = vocab,
        };
    }

    pub fn requestEstimate(self: CheckpointMemory, cfg: @import("../models/gpt.zig").Config, prompt_tokens: usize, aligned_output: usize, media: bool) !@import("../runtime/tier/memory.zig").Estimate {
        // The encoder transaction holds old and pending K/V. A global layer
        // holds the entire prefix; a sliding layer its window plus the rows
        // being encoded (a prompt chunk or a canvas block).
        const context = try std.math.add(usize, prompt_tokens, aligned_output);
        const rows = prefillRows(prompt_tokens, media);
        var kv: usize = 0;
        for (0..cfg.num_hidden_layers) |layer| {
            const retained = if (cfg.layerUsesSlidingAttention(layer) and cfg.sliding_window != 0) @min(context, cfg.sliding_window +| rows) else context;
            kv +|= retained *| 16 *| cfg.effectiveKVHeadsForLayer(layer) *| cfg.effectiveHeadDimForLayer(layer);
        }
        // Attention materializes one query block of scores at a time.
        const scores = model.attentionBlockRows(cfg.num_attention_heads, rows, context) *| context *| cfg.num_attention_heads *| 4;
        const route_indices = (rows *| cfg.num_experts_per_tok +| cfg.num_local_experts) *| @sizeOf(usize);
        const logits = canvas_length *| self.vocab *| 4;
        const refinement_scratch = 4 *| logits +| 4 *| scores +| 3 *| self.expert_slice +| rows *| 64 *| @max(cfg.hidden_size, cfg.intermediateSize(0));
        return .{
            .prompt_tokens = prompt_tokens,
            .retained_tokens = context,
            .kv_tier = .backend,
            .kv_bytes = kv,
            .scratch_tier = .backend,
            .scratch_bytes = refinement_scratch,
            .host_metadata_bytes = logits *| 2 +| 2 *| self.expert_slice +| route_indices,
        };
    }
};

fn cudaDeviceSamplingRequested() bool {
    return @import("../architectures/diffusion_gemma_arithmetic.zig").residentOption("ANTFLY_DIFFUSIONGEMMA_CUDA_DEVICE_SAMPLING");
}

fn reuseBlockRotaryTables() bool {
    return @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_CUDA_BLOCK_ROTARY_TABLES");
}

pub fn reserveCudaReferenceWorkspace(estimate: *@import("../runtime/tier/memory.zig").Estimate, cfg: @import("../models/gpt.zig").Config, media: bool) void {
    if (reuseBlockRotaryTables()) {
        // Both attention geometries retain a cosine and sine table while refining the block.
        estimate.scratch_bytes +|= canvas_length *| @as(usize, cfg.maxHeadDim()) *| 4 *| @sizeOf(f32);
    }
    if (cudaDeviceSamplingRequested()) {
        // Widened BF16 conditioning, row uniforms and three-word sample results.
        estimate.scratch_bytes +|= canvas_length *| (@as(usize, cfg.vocab_size) *| 4 +| 16);
    }
    if (model.cudaFullConditioning()) {
        // Full F32 scores and probabilities and the GEMM's packed BF16 input.
        estimate.scratch_bytes +|= canvas_length *| @as(usize, cfg.vocab_size) *| 10;
    }
    if (model.cudaGroupedExpertTransfers()) {
        const rows = prefillRows(estimate.prompt_tokens, media);
        const routes = rows *| cfg.num_experts_per_tok;
        const row_bytes = @as(usize, cfg.hidden_size) *| @sizeOf(f32);
        estimate.scratch_bytes +|= (routes *| 2 +| rows) *| row_bytes +| routes *| @sizeOf(i64);
        estimate.host_metadata_bytes +|= routes *| (row_bytes +| @sizeOf(i64));
        if (model.cudaGroupedExpertActivation()) {
            estimate.scratch_bytes +|= routes *| cfg.expertIntermediateSize() *| 8 *| @sizeOf(f32);
            if (model.cudaPackExpertRows()) {
                // The gate/up projection has the larger packed output. A skewed
                // router can put an entire canvas into a single weight group.
                estimate.scratch_bytes +|= routes *| (@as(usize, cfg.hidden_size) +| 2 *| @as(usize, cfg.expertIntermediateSize())) *| @sizeOf(u16);
            }
        }
        if (cfg.num_experts_per_tok == 8 and model.cudaDeviceExpertMix()) {
            estimate.scratch_bytes +|= rows *| (8 *| row_bytes +| @sizeOf(f32));
            estimate.host_metadata_bytes +|= routes *| @sizeOf(i64) +| rows *| @sizeOf(f32);
        }
    }
    reserveCudaBf16Attention(estimate, cfg, media);
    if (model.arithmetic.cudaEnabled()) {
        // The output embedding is the largest projection. cuBLAS needs packed
        // BF16 operands, a BF16 result, its vendor workspace and span alignment.
        const width: usize = cfg.hidden_size;
        const vocab: usize = cfg.vocab_size;
        estimate.scratch_bytes +|= 2 *| (width *| vocab +| canvas_length *| width +| canvas_length *| vocab) +|
            @import("../ops/cuda/libraries.zig").MatmulArithmetic.maximum_workspace_bytes +| 1024;
    }
    if (cfg.num_experts_per_tok == 8 and model.cudaReferenceExpertMixEnabled()) {
        const rows = prefillRows(estimate.prompt_tokens, media);
        estimate.host_metadata_bytes +|= rows *| @as(usize, cfg.hidden_size) *| 8 *| @sizeOf(f32);
    }
}

pub fn reserveCudaBf16Attention(estimate: *@import("../runtime/tier/memory.zig").Estimate, cfg: @import("../models/gpt.zig").Config, media: bool) void {
    if (!model.cudaBf16AttentionEnabled()) return;
    var dim: usize = 0;
    for (0..cfg.num_hidden_layers) |layer| dim = @max(dim, cfg.effectiveHeadDimForLayer(layer));
    const heads: usize = cfg.num_attention_heads;
    const rows = prefillRows(estimate.prompt_tokens, media);
    const keys = estimate.retained_tokens;
    const block = model.attentionBlockRows(heads, rows, keys);
    // Repeat K or V as F32, pack both operands and the result as BF16.
    // Scores and value mixtures have the same three packed extents.
    estimate.scratch_bytes +|= heads *| (6 *| keys *| dim +| 2 *| rows *| dim +| 2 *| block *| keys) +| 1024;
}

/// CLI admission spans upload and generation. A resident session can reserve
/// request workspace separately after the one-time upload buffers retire.
pub fn estimateTextMemory(store: @import("../models/tensor_store.zig").TensorStore, backend: @import("../backends/backends.zig").BackendType, cfg: @import("../models/gpt.zig").Config, prompt_tokens: usize, aligned_output: usize, media: bool) !TextMemoryPlan {
    const checkpoint = try CheckpointMemory.inspect(store, backend);
    var request = try checkpoint.requestEstimate(cfg, prompt_tokens, aligned_output, media);
    if (backend == .cuda) reserveCudaReferenceWorkspace(&request, cfg, media);
    request.scratch_bytes = @max(request.scratch_bytes, checkpoint.compact_upload);
    request.host_metadata_bytes +|= checkpoint.largest_dense_upload;
    return .{ .host_weights = checkpoint.host_weights, .backend_weights = checkpoint.backend_weights, .request = request };
}

test "resident diffusion request sizes retain pending KV and omit one-time upload staging" {
    const checkpoint = CheckpointMemory{
        .host_weights = 100,
        .backend_weights = 200,
        .largest_dense_upload = std.math.maxInt(usize),
        .compact_upload = std.math.maxInt(usize),
        .expert_slice = 256,
        .vocab = 1024,
    };
    const cfg = @import("../models/gpt.zig").Config{ .hidden_size = 16, .num_hidden_layers = 2, .num_attention_heads = 4, .num_key_value_heads = 2, .intermediate_size = 32, .num_local_experts = 128, .num_experts_per_tok = 8 };
    const first = try checkpoint.requestEstimate(cfg, 10, 256, false);
    const second = try checkpoint.requestEstimate(cfg, 10, 512, false);
    try std.testing.expectEqual(@as(usize, 266 * 16 * 2 * 4 * 2), first.kv_bytes);
    try std.testing.expectEqual(@as(usize, 256 * 16 * 2 * 4 * 2), second.kv_bytes - first.kv_bytes);
    try std.testing.expectEqual(@as(usize, 2 * 256 * 1024 * 4 + 512 + (256 * 8 + 128) * @sizeOf(usize)), first.host_metadata_bytes);
    try std.testing.expect(second.scratch_bytes > first.scratch_bytes and second.scratch_bytes < checkpoint.compact_upload);
    try std.testing.expectError(error.Overflow, checkpoint.requestEstimate(cfg, std.math.maxInt(usize), 256, false));
}

/// Request-local state for the checkpoint-backed text decoder. The model
/// and prompt outlive the request. The sink receives finalized IDs.
pub const TextRequest = struct {
    const ops = @import("../ops/ops.zig");
    pub const Sink = struct {
        context: *anyopaque,
        control: ?*const @import("../execution_control.zig").InferenceExecutionControl = null,
        publish: *const fn (*anyopaque, []const u32) anyerror!void,
        first_refinement: ?*const fn (*anyopaque, []const i64, *const Tokens, []const f32) anyerror!void = null,
    };
    allocator: std.mem.Allocator,
    cb: *const ops.ComputeBackend,
    weights: *const model.TextModel,
    prompt: []const i64,
    vision: ?model.VisionPrompt = null,
    cache: []model.EncoderLayerCache,
    rng: std.Random.DefaultPrng,
    signal: []u16,
    has_signal: bool = false,
    device_sampling: bool = false,
    device_signal: ?ops.CT = null,
    block_rotary: ?model.RotaryTableCache = null,
    /// The planned forward (`diffusion_gemma_ops.Planned`) the session serves
    /// from; null keeps the resident session's forward.
    planned: ?*planned_forward.Planned = null,
    planned_cache: ?planned_forward.Cache = null,
    sink: Sink,

    pub fn init(allocator: std.mem.Allocator, cb: *const ops.ComputeBackend, weights: *const model.TextModel, prompt: []const i64, seed: u64, sink: Sink) !TextRequest {
        if (prompt.len == 0 or weights.cfg.vocab_size == 0) return error.InvalidShape;
        const cache = try allocator.alloc(model.EncoderLayerCache, weights.layers.len);
        errdefer allocator.free(cache);
        @memset(cache, .{});
        const use_device = @import("build_options").enable_cuda and cudaDeviceSamplingRequested() and
            @import("../ops/cuda/cuda_compute.zig").supportsCategoricalEntropyRows(cb);
        const signal = try allocator.alloc(u16, if (use_device) 0 else try std.math.mul(usize, canvas_length, weights.cfg.vocab_size));
        return .{ .allocator = allocator, .cb = cb, .weights = weights, .prompt = prompt, .cache = cache, .rng = std.Random.DefaultPrng.init(seed), .signal = signal, .device_sampling = use_device, .block_rotary = if (cb.kind() == .cuda and reuseBlockRotaryTables()) .{} else null, .sink = sink };
    }

    pub fn deinit(self: *TextRequest) void {
        if (self.planned_cache) |*cache| cache.deinit(self.allocator, self.cb);
        if (self.block_rotary) |*tables| tables.deinit(self.cb);
        for (self.cache) |*entry| entry.deinit(self.cb);
        self.allocator.free(self.cache);
        self.allocator.free(self.signal);
        self.clearDeviceSignal();
    }

    pub fn check(self: *TextRequest) !void {
        if (self.sink.control) |c| try c.check();
    }

    pub fn encodePrompt(self: *TextRequest) !void {
        model.tracePhase("begin", "prompt_prefill");
        defer model.tracePhase("end", "prompt_prefill");
        if (self.planned) |planned| {
            if (self.planned_cache == null) self.planned_cache = try planned_forward.Cache.init(self.allocator, self.weights.layers.len);
            try self.encodePlannedPrompt(planned);
            if (self.cb.kind() == .cuda and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES")) try self.cb.synchronize();
            return;
        }
        try self.weights.encodePrompt(self.cb, self.prompt, self.cache, self.sink.control, self.vision);
        if (self.cb.kind() == .cuda and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES")) try self.cb.synchronize();
    }

    fn encodePlannedPrompt(self: *TextRequest, planned: *planned_forward.Planned) !void {
        const vision = self.vision orelse return planned.encode(self.prompt, &self.planned_cache.?, null);
        const starts = try vision.offsets(self.allocator, self.prompt);
        defer self.allocator.free(starts);
        const projected = vision.rows;
        const resident = if (projected.source == .resident) projected.source.resident.rows else null;
        const rows = resident orelse uploaded: {
            var total: usize = 0;
            for (projected.rows_per_item) |count| total += count;
            break :uploaded try self.cb.ensureDeviceResidentOwned(try self.cb.fromFloat32Shape(projected.source.host, &.{ @intCast(total), @intCast(projected.width) }));
        };
        defer if (resident == null) self.cb.free(rows);
        try planned.encode(self.prompt, &self.planned_cache.?, .{ .rows = rows, .starts = starts, .counts = projected.rows_per_item });
    }

    fn clearDeviceSignal(self: *TextRequest) void {
        if (self.device_signal) |prior| self.cb.free(prior);
        self.device_signal = null;
    }

    pub fn beginCanvas(self: *TextRequest, canvas: *Tokens) !void {
        self.clearDeviceSignal();
        self.has_signal = false;
        for (canvas) |*id| id.* = self.rng.random().uintLessThan(u32, self.weights.cfg.vocab_size);
    }

    pub fn encodeBlock(self: *TextRequest, canvas: *const Tokens) !void {
        if (self.block_rotary) |*tables| tables.deinit(self.cb);
        var ids: [canvas_length]i64 = undefined;
        for (&ids, canvas) |*dst, id| dst.* = id;
        if (self.planned) |planned| return planned.encode(&ids, &self.planned_cache.?, null);
        try self.weights.encode(self.cb, &ids, self.cache, self.sink.control);
    }

    pub fn emitCommitted(self: *TextRequest, ids: []const u32) !void {
        self.clearDeviceSignal();
        self.has_signal = false;
        try self.sink.publish(self.sink.context, ids);
    }

    pub fn decodePass(self: *TextRequest, canvas: *const Tokens, temperature_value: f32, pass: *Pass) !void {
        var ids: [canvas_length]i64 = undefined;
        for (&ids, canvas) |*dst, id| dst.* = id;
        model.tracePhase("begin", "refine_logits");
        const logits = logits: {
            // Under the phase trace the projection is timed on the device.
            const timed = @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES") and (self.device_signal != null or self.has_signal);
            if (timed) {
                try self.cb.synchronize();
                model.tracePhase("begin", "signal_projection");
            }
            const soft = if (self.device_signal) |signal|
                try self.weights.projectDeviceSignal(self.cb, signal, canvas_length, self.sink.control)
            else if (self.has_signal)
                try self.weights.projectSignalWithControl(self.cb, self.signal, self.sink.control)
            else
                null;
            if (timed) {
                try self.cb.synchronize();
                model.tracePhase("end", "signal_projection");
            }
            defer if (soft) |value| self.cb.free(value);
            self.clearDeviceSignal();
            if (self.planned) |planned| break :logits try planned.refine(&ids, &self.planned_cache.?, soft);
            if (self.block_rotary) |*tables| break :logits try self.weights.refineWithRotaryTables(self.cb, &ids, self.cache, soft, self.sink.control, tables);
            break :logits try self.weights.refine(self.cb, &ids, self.cache, soft, self.sink.control);
        };
        var logits_live = true;
        defer if (logits_live) self.cb.free(logits);
        if (self.cb.kind() == .cuda and @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PHASES")) try self.cb.synchronize();
        model.tracePhase("end", "refine_logits");
        model.tracePhase("begin", "sample");
        defer model.tracePhase("end", "sample");
        try self.check();
        const data = if (!self.device_sampling or self.sink.first_refinement != null) try self.cb.toFloat32(logits, self.allocator) else null;
        defer if (data) |values| self.allocator.free(values);
        if (!self.device_sampling) {
            self.cb.free(logits);
            logits_live = false;
        }
        if (self.sink.first_refinement) |observe| {
            try observe(self.sink.context, self.prompt, canvas, data.?);
            self.sink.first_refinement = null;
        }
        var uniforms: [canvas_length]f32 = undefined;
        for (&uniforms, &pass.noise) |*uniform, *noise| {
            uniform.* = self.rng.random().float(f32);
            noise.* = self.rng.random().uintLessThan(u32, self.weights.cfg.vocab_size);
        }
        const vocab = self.weights.cfg.vocab_size;
        if (@import("build_options").enable_cuda and self.device_sampling) {
            const cuda = @import("../ops/cuda/cuda_compute.zig");
            var outcomes: [canvas_length]cuda.CategoricalPosition = undefined;
            try self.check();
            self.device_signal = try cuda.sampleCategoricalEntropyRows(self.cb, logits, &uniforms, &outcomes, vocab, temperature_value);
            errdefer self.clearDeviceSignal();
            if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PASSES")) {
                std.debug.print("diffusion CUDA sampler rows={d} conditioning_bytes={d} result_readback_bytes={d}\n", .{ outcomes.len, @as(usize, vocab) * outcomes.len * @sizeOf(f32), @sizeOf(@TypeOf(outcomes)) });
            }
            try self.check();
            for (outcomes, 0..) |position, row| {
                pass.argmax[row] = position.argmax;
                pass.sampled[row] = position.sampled;
                pass.entropy[row] = position.entropy;
            }
        } else {
            if (data.?.len != self.signal.len) return error.InvalidShape;
            try sampleCanvas(data.?, self.signal, vocab, temperature_value, &uniforms, pass, self.sink.control);
        }
        self.has_signal = true;
    }
};

/// Sample disjoint position ranges. Only the calling thread checks the
/// request control, whose callback can borrow thread-local serving state.
fn sampleCanvas(
    logits: []f32,
    signal: []u16,
    vocab: usize,
    temperature_value: f32,
    uniforms: *const [canvas_length]f32,
    pass: *Pass,
    control: ?*const @import("../execution_control.zig").InferenceExecutionControl,
) !void {
    if (control) |c| try c.check();
    const workers = if (@import("builtin").single_threaded) 1 else 8;
    const rows_per_worker = canvas_length / workers;
    const Worker = struct {
        logits: []f32,
        signal: []u16,
        uniforms: []const f32,
        entropy: []f32,
        argmax: []u32,
        sampled: []u32,
        temperature: f32,
        width: usize,
        stopped: *std.atomic.Value(bool),
        failure: ?anyerror = null,

        fn run(self: *@This(), request_control: @TypeOf(control)) void {
            self.sample(request_control) catch |err| {
                self.failure = err;
                self.stopped.store(true, .monotonic);
            };
        }

        fn sample(self: *@This(), request_control: @TypeOf(control)) !void {
            for (self.uniforms, 0..) |uniform, i| {
                if (self.stopped.load(.monotonic)) return;
                if (request_control) |c| try c.check();
                const offset = i * self.width;
                const row = self.logits[offset..][0..self.width];
                const pos = try Position.fromLogits(row, self.temperature, uniform, row, self.signal[offset..][0..self.width]);
                self.entropy[i] = pos.entropy;
                self.argmax[i] = pos.argmax;
                self.sampled[i] = pos.sampled;
            }
        }
    };
    var stopped = std.atomic.Value(bool).init(false);
    var jobs: [workers]Worker = undefined;
    var threads: [workers - 1]?std.Thread = @splat(null);
    for (&jobs, 0..) |*job, index| {
        const start = index * rows_per_worker;
        const stop = start + rows_per_worker;
        job.* = .{
            .logits = logits[start * vocab .. stop * vocab],
            .signal = signal[start * vocab .. stop * vocab],
            .uniforms = uniforms[start..stop],
            .entropy = pass.entropy[start..stop],
            .argmax = pass.argmax[start..stop],
            .sampled = pass.sampled[start..stop],
            .temperature = temperature_value,
            .width = vocab,
            .stopped = &stopped,
        };
        if (comptime workers > 1) {
            if (index < threads.len) {
                threads[index] = std.Thread.spawn(.{}, Worker.run, .{ job, null }) catch null;
                if (threads[index] != null) continue;
            }
        }
        job.run(control);
    }
    for (threads) |thread| if (thread) |t| t.join();
    if (control) |c| try c.check();
    for (jobs) |job| if (job.failure) |err| return err;
}

/// The request owns its encoder cache and conditioning scratch until return.
/// encodePrompt may include projected media. Only encodeBlock extends that
/// cache after prefill. beginCanvas resets previous-pass conditioning.
pub fn generate(request: anytype, max_new_tokens: usize, eos_ids: []const u32, config: Refinement.Config) !Generation {
    if (config.max_steps == 0 or !std.math.isFinite(config.temperature_max) or
        !std.math.isFinite(config.temperature_min) or config.temperature_min <= 0 or
        config.temperature_max < config.temperature_min or !std.math.isFinite(config.entropy_bound) or
        config.entropy_bound < 0 or !std.math.isFinite(config.confidence_threshold) or
        config.confidence_threshold < 0) return error.InvalidSamplingParameters;
    var result: Generation = .{};
    try request.check();
    if (max_new_tokens == 0) return result;
    const prefill_start = monotonicNs();
    try request.encodePrompt();
    result.prompt_prefill_ns = monotonicNs() - prefill_start;
    const trace_passes = @import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_TRACE_PASSES");
    var canvas: Tokens = undefined;
    var pass: Pass = undefined;
    while (result.emitted_tokens < max_new_tokens) {
        try request.check();
        const refinement_start = monotonicNs();
        try request.beginCanvas(&canvas);
        var refinement: Refinement = .{};
        while (true) {
            try request.check();
            try request.decodePass(&canvas, refinement.temperature(config), &pass);
            if (trace_passes) {
                const hash = std.hash.Wyhash.hash;
                std.log.info("diffusion_pass block={d} pass={d} canvas={x:0>16} argmax={x:0>16} sampled={x:0>16} entropy={x:0>16} noise={x:0>16}", .{
                    result.committed_blocks,                 refinement.completed_steps,
                    hash(0, std.mem.asBytes(&canvas)),       hash(0, std.mem.asBytes(&pass.argmax)),
                    hash(0, std.mem.asBytes(&pass.sampled)), hash(0, std.mem.asBytes(&pass.entropy)),
                    hash(0, std.mem.asBytes(&pass.noise)),
                });
            }
            result.decoder_passes += 1;
            if (try refinement.advance(config, &pass.entropy, &pass.argmax, &pass.sampled, &pass.noise, &canvas) == .commit) break;
        }
        try request.check();
        result.refinement_ns += monotonicNs() - refinement_start;
        const remaining = max_new_tokens - result.emitted_tokens;
        var count: usize = @min(remaining, canvas_length);
        for (canvas[0..count], 0..) |token, i| {
            if (std.mem.indexOfScalar(u32, eos_ids, token) != null) {
                count = i;
                result.reason = .eos;
                break;
            }
        }
        if (count != 0) try request.emitCommitted(canvas[0..count]);
        result.emitted_tokens += count;
        result.committed_blocks += 1;
        if (result.reason == .eos or result.emitted_tokens == max_new_tokens) break;
        try request.check();
        const encode_start = monotonicNs();
        try request.encodeBlock(&canvas);
        result.committed_block_encode_ns += monotonicNs() - encode_start;
    }
    return result;
}

test "generation encodes committed context once and only publishes final bounded tokens" {
    const Fixture = struct {
        prompt: bool = false,
        cached_blocks: usize = 0,
        canvases: usize = 0,
        passes: usize = 0,
        published: usize = 0,
        eos: bool = false,
        cancel: bool = false,

        fn check(self: *@This()) !void {
            if (self.cancel and self.passes == 1) return error.Cancelled;
        }
        fn encodePrompt(self: *@This()) !void {
            try std.testing.expect(!self.prompt);
            self.prompt = true;
        }
        fn beginCanvas(self: *@This(), canvas: *Tokens) !void {
            try std.testing.expect(self.prompt);
            try std.testing.expectEqual(self.canvases, self.cached_blocks);
            self.canvases += 1;
            canvas.* = @splat(0);
        }
        fn decodePass(self: *@This(), canvas: *const Tokens, _: f32, pass: *Pass) !void {
            try std.testing.expectEqual(self.cached_blocks * canvas_length, self.published);
            if (self.passes % 2 == 0) try std.testing.expectEqual(0, canvas[0]);
            self.passes += 1;
            const token: u32 = @intCast(10 + self.cached_blocks);
            pass.* = .{ .entropy = @splat(1), .argmax = @splat(token), .sampled = @splat(99), .noise = @splat(88) };
            if (self.eos and self.cached_blocks == 1) pass.argmax[2] = 3;
        }
        fn emitCommitted(self: *@This(), ids: []const u32) !void {
            for (ids) |id| try std.testing.expectEqual(10 + self.cached_blocks, id);
            self.published += ids.len;
        }
        fn encodeBlock(self: *@This(), ids: *const Tokens) !void {
            for (ids) |id| try std.testing.expectEqual(10 + self.cached_blocks, id);
            self.cached_blocks += 1;
            try std.testing.expectEqual(self.cached_blocks * canvas_length, self.published);
        }
    };
    const cfg: Refinement.Config = .{ .max_steps = 2 };
    var request: Fixture = .{};
    const two = try generate(&request, 512, &.{3}, cfg);
    try std.testing.expectEqual(512, two.emitted_tokens);
    try std.testing.expectEqual(4, two.decoder_passes);
    try std.testing.expectEqual(2, two.committed_blocks);
    try std.testing.expectEqual(1, request.cached_blocks);
    request = .{ .eos = true };
    const stopped = try generate(&request, 512, &.{ 1, 3 }, cfg);
    try std.testing.expectEqual(.eos, stopped.reason);
    try std.testing.expectEqual(258, request.published);
    request = .{};
    try std.testing.expectEqual(1, (try generate(&request, 1, &.{}, cfg)).emitted_tokens);
    try std.testing.expectEqual(0, request.cached_blocks);
    request = .{ .cancel = true };
    try std.testing.expectError(error.Cancelled, generate(&request, 512, &.{}, cfg));
    try std.testing.expectEqual(0, request.published);
    try std.testing.expectEqual(0, request.cached_blocks);
}

test "entropy bound, stability and final argmax govern canvas refinement" {
    const sampled = @as(Tokens, @splat(10));
    const noise = @as(Tokens, @splat(20));
    const argmax = @as(Tokens, @splat(30));
    var entropies = @as(Entropies, @splat(2));
    entropies[73] = 0.0625;
    entropies[22] = 0.125;
    var canvas: Tokens = undefined;
    var state: Refinement = .{};
    const config: Refinement.Config = .{ .stability_threshold = 2 };
    try std.testing.expectApproxEqAbs(@as(f32, 0.8), state.temperature(config), 0.00001);
    try std.testing.expectEqual(.refine, try state.advance(config, &entropies, &argmax, &sampled, &noise, &canvas));
    for (canvas, 0..) |token, i| try std.testing.expectEqual(if (i == 73 or i == 22) sampled[i] else noise[i], token);
    entropies = @splat(0);
    try std.testing.expectEqual(.refine, try state.advance(config, &entropies, &argmax, &sampled, &noise, &canvas));
    try std.testing.expectEqual(.commit, try state.advance(config, &entropies, &argmax, &sampled, &noise, &canvas));
    try std.testing.expectEqualSlices(u32, &argmax, &canvas);
    try std.testing.expectError(error.RefinementExhausted, state.advance(config, &entropies, &argmax, &sampled, &noise, &canvas));
}

test "step limit commits even with high entropy and invalid entropies do not advance" {
    const ids = @as(Tokens, @splat(8));
    const noise = @as(Tokens, @splat(22));
    var entropy = @as(Entropies, @splat(3));
    var canvas: Tokens = undefined;
    var state: Refinement = .{};
    const config: Refinement.Config = .{ .max_steps = 1 };
    entropy[10] = std.math.nan(f32);
    try std.testing.expectError(error.InvalidEntropy, state.advance(config, &entropy, &ids, &ids, &noise, &canvas));
    try std.testing.expectEqual(0, state.completed_steps);
    entropy[10] = 3;
    try std.testing.expectEqual(.commit, try state.advance(config, &entropy, &ids, &ids, &noise, &canvas));
    try std.testing.expectEqualSlices(u32, &ids, &canvas);
    try std.testing.expectError(error.RefinementExhausted, state.advance(config, &entropy, &ids, &ids, &noise, &canvas));
}

test "canvas sampling keeps scaled BF16 conditioning and samples the categorical CDF" {
    var scratch: [3]f32 = undefined;
    var signal: [3]u16 = undefined;
    const logits = [_]f32{ 0, 1, 1 };
    const result = try Position.fromLogits(&logits, 0.5, 0.75, &scratch, &signal);
    try std.testing.expectEqual(1, result.argmax);
    try std.testing.expectEqual(2, result.sampled);
    try std.testing.expectApproxEqAbs(@as(f32, 0.88538155), result.entropy, 1e-6);
    try std.testing.expectEqualSlices(u16, &.{ 0, 0x4000, 0x4000 }, &signal);

    var owned_row = logits;
    var in_place_signal: [3]u16 = undefined;
    const in_place = try Position.fromLogits(&owned_row, 0.5, 0.75, &owned_row, &in_place_signal);
    try std.testing.expectEqual(result, in_place);
    try std.testing.expectEqualSlices(f32, &scratch, &owned_row);
    try std.testing.expectEqualSlices(u16, &signal, &in_place_signal);
}

test "canvas sampling partitions preserve every serial decision and conditioning score" {
    const width = 5;
    var logits: [canvas_length * width]f32 = undefined;
    var signal: [logits.len]u16 = undefined;
    var uniforms: [canvas_length]f32 = undefined;
    var pass: Pass = undefined;
    for (&logits, 0..) |*value, i| value.* = @floatFromInt(@as(i32, @intCast(i % 13)) - 6);
    for (&uniforms, 0..) |*uniform, i| uniform.* = @as(f32, @floatFromInt(i)) / canvas_length;
    var copy = logits;
    try sampleCanvas(&copy, &signal, width, 0.75, &uniforms, &pass, null);
    for (uniforms, 0..) |uniform, i| {
        var scratch: [width]f32 = undefined;
        var expected_signal: [width]u16 = undefined;
        const offset = i * width;
        const pos = try Position.fromLogits(logits[offset..][0..width], 0.75, uniform, &scratch, &expected_signal);
        try std.testing.expectEqual(pos.argmax, pass.argmax[i]);
        try std.testing.expectEqual(pos.sampled, pass.sampled[i]);
        try std.testing.expectEqual(pos.entropy, pass.entropy[i]);
        try std.testing.expectEqualSlices(u16, &expected_signal, signal[offset..][0..width]);
    }
    logits[width] = std.math.nan(f32);
    try std.testing.expectError(error.InvalidLogits, sampleCanvas(&logits, &signal, width, 0.75, &uniforms, &pass, null));
}

test "canvas sampler checks cancellation on the requesting thread" {
    const Control = @import("../execution_control.zig").InferenceExecutionControl;
    const Probe = struct {
        owner: std.Thread.Id,
        calls: usize = 0,
        fn cancelled(ptr: ?*anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            std.debug.assert(std.Thread.getCurrentId() == self.owner);
            self.calls += 1;
            return self.calls >= 2;
        }
    };
    var probe = Probe{ .owner = std.Thread.getCurrentId() };
    const control = Control{ .cancellation = .{ .ptr = &probe, .is_cancelled_fn = Probe.cancelled } };
    var logits: [canvas_length]f32 = @splat(0);
    var signal: [canvas_length]u16 = undefined;
    const uniforms: [canvas_length]f32 = @splat(0.5);
    var pass: Pass = undefined;
    try std.testing.expectError(error.Cancelled, sampleCanvas(&logits, &signal, 1, 1, &uniforms, &pass, &control));
    try std.testing.expect(probe.calls >= 2);
}

test "CUDA categorical entropy and BF16 conditioning match ordered host sampling" {
    if (!@import("build_options").enable_cuda or !cudaDeviceSamplingRequested()) return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const allocator = std.testing.allocator;
    var compute = try cuda.CudaCompute.testing.init(allocator);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const width = 517; // Include a partial final lane and tied maxima.
    const rows = 4;
    var values: [rows * width]f32 = undefined;
    for (&values, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 29)) - 13)) / 9;
    @memset(values[width..][0..width], 3);
    const logits = try cb.fromFloat32Shape(&values, &.{ rows, width });
    defer cb.free(logits);
    const uniforms = [_]f32{ 0, 0.5, 0.99999994, 0.017 };
    var positions: [rows]cuda.CategoricalPosition = undefined;
    const signal = try cuda.sampleCategoricalEntropyRows(&cb, logits, &uniforms, &positions, width, 0.73);
    defer cb.free(signal);
    const actual_signal = try cb.toFloat32(signal, allocator);
    defer allocator.free(actual_signal);
    var scratch: [width]f32 = undefined;
    var expected_signal: [width]u16 = undefined;
    for (uniforms, positions, 0..) |uniform, actual, row| {
        const expected = try Position.fromLogits(values[row * width ..][0..width], 0.73, uniform, &scratch, &expected_signal);
        try std.testing.expectEqual(expected.argmax, actual.argmax);
        try std.testing.expectEqual(expected.sampled, actual.sampled);
        try std.testing.expectApproxEqAbs(expected.entropy, actual.entropy, 1e-6);
        for (expected_signal, actual_signal[row * width ..][0..width]) |bf16, widened| {
            try std.testing.expectEqual(@as(u32, bf16) << 16, @as(u32, @bitCast(widened)));
        }
    }
    const invalid = try cb.fromFloat32Shape(&.{std.math.nan(f32)}, &.{ 1, 1 });
    defer cb.free(invalid);
    try std.testing.expectError(error.InvalidLogits, cuda.sampleCategoricalEntropyRows(&cb, invalid, uniforms[0..1], positions[0..1], 1, 1));
}

test "CUDA categorical entropy matches full captured refinement logits" {
    if (!@import("build_options").enable_cuda or !cudaDeviceSamplingRequested()) return error.SkipZigTest;
    const fixture = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_CUDA_SAMPLE_FIXTURE") orelse return error.SkipZigTest;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const allocator = std.testing.allocator;
    var reader = try @import("../models/safetensors.zig").MMapReader.openFileAbsolute(allocator, fixture);
    defer reader.deinit();
    var captured = try reader.readTensor("first_logits");
    defer captured.deinit();
    const values = captured.asFloat32();
    if (values.len != canvas_length * 262144) return error.InvalidFixture;
    const width = values.len / canvas_length;
    var compute = try cuda.CudaCompute.testing.init(allocator);
    defer compute.deinit();
    const cb = compute.computeBackend();
    const logits = try cb.fromFloat32Shape(values, &.{ canvas_length, @intCast(width) });
    defer cb.free(logits);
    var uniforms: [canvas_length]f32 = undefined;
    var random = std.Random.DefaultPrng.init(17);
    for (&uniforms) |*u| u.* = random.random().float(f32);
    const scratch = try allocator.alloc(f32, width);
    defer allocator.free(scratch);
    const expected_signal = try allocator.alloc(u16, width);
    defer allocator.free(expected_signal);
    for ([_]f32{ 0.4, 0.8 }) |temperature| {
        var positions: [canvas_length]cuda.CategoricalPosition = undefined;
        const signal = try cuda.sampleCategoricalEntropyRows(&cb, logits, &uniforms, &positions, width, temperature);
        defer cb.free(signal);
        const actual_signal = try cb.toFloat32(signal, allocator);
        defer allocator.free(actual_signal);
        var argmax_errors: usize = 0;
        var sample_errors: usize = 0;
        var signal_errors: usize = 0;
        var max_entropy_error: f32 = 0;
        for (uniforms, positions, 0..) |uniform, position, row| {
            const start = row * width;
            const host = try Position.fromLogits(values[start..][0..width], temperature, uniform, scratch, expected_signal);
            argmax_errors += @intFromBool(host.argmax != position.argmax);
            sample_errors += @intFromBool(host.sampled != position.sampled);
            max_entropy_error = @max(max_entropy_error, @abs(host.entropy - position.entropy));
            for (expected_signal, actual_signal[start..][0..width]) |bits, actual| signal_errors += @intFromBool(@as(u32, bits) << 16 != @as(u32, @bitCast(actual)));
        }
        std.debug.print("CUDA categorical temperature={d} rows={d} values={d} argmax_errors={d} sample_errors={d} conditioning_errors={d} max_entropy_error={e}\n", .{ temperature, canvas_length, values.len, argmax_errors, sample_errors, signal_errors, max_entropy_error });
        try std.testing.expectEqual(@as(usize, 0), argmax_errors + sample_errors + signal_errors);
        try std.testing.expect(max_entropy_error <= 1e-5);
        if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_BENCHMARK_SAMPLER"))
            try benchmarkCapturedSampler(&cb, logits, width, &uniforms, temperature);
    }
}

/// Each arm starts from the same device-resident logits. The host request
/// already owns its BF16 signal buffer. The device request allocates its result
/// inside the timed operation and synchronizes when reading the row outcomes.
fn benchmarkCapturedSampler(
    cb: *const @import("../ops/ops.zig").ComputeBackend,
    logits: @import("../ops/ops.zig").CT,
    width: usize,
    uniforms: *const [canvas_length]f32,
    temperature: f32,
) !void {
    const now = @import("antfly_platform").time.monotonicNs;
    const cuda = @import("../ops/cuda/cuda_compute.zig");
    const allocator = std.testing.allocator;
    const host_signal = try allocator.alloc(u16, canvas_length * width);
    defer allocator.free(host_signal);
    var host: Pass = undefined;
    var device: [canvas_length]cuda.CategoricalPosition = undefined;
    for (0..4) |pair| {
        for (0..2) |arm| {
            if ((pair + arm) % 2 == 0) {
                const start = now();
                const rows = try cb.toFloat32(logits, allocator);
                defer allocator.free(rows);
                const downloaded = now();
                try sampleCanvas(rows, host_signal, width, temperature, uniforms, &host, null);
                const finish = now();
                std.debug.print("CUDA captured sampler pair={d} temp={d} arm=host download_us={d} sample_us={d} total_us={d}\n", .{
                    pair, temperature, (downloaded - start) / std.time.ns_per_us, (finish - downloaded) / std.time.ns_per_us, (finish - start) / std.time.ns_per_us,
                });
            } else {
                const start = now();
                const signal = try cuda.sampleCategoricalEntropyRows(cb, logits, uniforms, &device, width, temperature);
                defer cb.free(signal);
                const finish = now();
                std.debug.print("CUDA captured sampler pair={d} temp={d} arm=device total_us={d}\n", .{ pair, temperature, (finish - start) / std.time.ns_per_us });
            }
        }
        for (device, 0..) |row, i| {
            try std.testing.expectEqual(host.argmax[i], row.argmax);
            try std.testing.expectEqual(host.sampled[i], row.sampled);
            try std.testing.expectApproxEqAbs(host.entropy[i], row.entropy, 1e-5);
        }
    }
}
