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

//! Resident fixed-loop text decoder with request-private CUDA state.
const std = @import("std");
const checkpoint = @import("inkling2_checkpoint.zig");
const MmapRegion = @import("../util/c_file.zig").MmapRegion;
const attention = @import("inkling2_attention_cuda.zig");
const resident_plan = @import("resident_plan.zig");
const plan_mod = @import("../plan/root.zig");
const moe = @import("inkling2_moe_cuda.zig");
const dspark = @import("inkling2_dspark_cuda.zig");
const buffer = @import("../ops/cuda/buffer.zig");
const cuda_graph = @import("../ops/cuda/graph.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Blas = @import("../ops/cuda/cublaslt.zig").CublasLt;
const dense_matvec = @import("../ops/cuda/dense_bf16_matvec.zig");
const Dense = dense_matvec.Module;
const Arena = @import("../ops/cuda/pinned_input_arena.zig").Arena;
const cache = @import("../ops/cuda/hybrid_paged_kv.zig");
const convolution = @import("../ops/cuda/causal_depthwise4_bf16.zig");
const relative = @import("../ops/cuda/paged_relative_attention.zig");
const residual = @import("../ops/cuda/residual_block_mix_bf16.zig");
const training = @import("inkling2_training_cuda.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const HostBuffer = buffer.HostBuffer;

const streams = 4;
const block_slots = training.block_slots;
pub const training_readout_sources = block_slots;
const page_tokens = 16;
pub const prefill_chunk_rows = 16;
pub const max_prefill_chunk_rows = attention.max_relative_rows;
pub const native_prefill_min_rows = relative.wide_query_rows;
pub const decode_batch_rows = 4;

/// Serving prefills a batched prompt from its first token in chunks of up to
/// 2,304 rows. Sixteen-row chunks re-read nearly every routed expert per
/// chunk: a 3,855-token prompt took 19.5 s that way and 1.05 s in wide
/// chunks, and the wide continuation matched vLLM's greedy ids where the
/// sixteen-row one parted at its first token (a 0.06-nat near tie).
pub fn preferredPrefillRows(prompt_tokens: usize, wide_supported: bool) u32 {
    return if (wide_supported and prompt_tokens > prefill_chunk_rows) max_prefill_chunk_rows else prefill_chunk_rows;
}

/// Training feature capture keeps the schedule its qualification measured:
/// wide chunks from 8,192 tokens, after a 64-token prefix in sixteen-row chunks.
const training_wide_min_tokens = 8192;
const training_narrow_prefix_tokens = 64;

pub fn trainingPrefillRows(prompt_tokens: usize, wide_supported: bool) u32 {
    return if (wide_supported and prompt_tokens >= training_wide_min_tokens) max_prefill_chunk_rows else prefill_chunk_rows;
}

pub fn trainingRowsAtPosition(position: usize, capacity: u32) u32 {
    if (capacity > prefill_chunk_rows and position < training_narrow_prefix_tokens)
        return @intCast(@min(prefill_chunk_rows, training_narrow_prefix_tokens - position));
    return capacity;
}

test "Inkling CUDA serving prefills batched prompts in wide chunks from the first token" {
    try built_architectures.skipUnless(.inkling2);
    try std.testing.expectEqual(max_prefill_chunk_rows, preferredPrefillRows(136, true));
    try std.testing.expectEqual(max_prefill_chunk_rows, preferredPrefillRows(3_859, true));
    try std.testing.expectEqual(max_prefill_chunk_rows, preferredPrefillRows(35_224, true));
    try std.testing.expectEqual(@as(u32, prefill_chunk_rows), preferredPrefillRows(prefill_chunk_rows, true));
    try std.testing.expectEqual(@as(u32, prefill_chunk_rows), preferredPrefillRows(3_859, false));
    // Training feature capture is unchanged.
    try std.testing.expectEqual(@as(u32, prefill_chunk_rows), trainingPrefillRows(3_859, true));
    try std.testing.expectEqual(max_prefill_chunk_rows, trainingPrefillRows(8_192, true));
    try std.testing.expectEqual(@as(u32, prefill_chunk_rows), trainingRowsAtPosition(0, max_prefill_chunk_rows));
    try std.testing.expectEqual(max_prefill_chunk_rows, trainingRowsAtPosition(64, max_prefill_chunk_rows));
}

pub fn speculativeBlockContextSupported(text: checkpoint.TextConfig, tokens: usize) bool {
    // The multirow target verifier has diverged from row-one greedy decoding
    // in the long-context log-scaling regime.
    return tokens <= text.log_scaling_n_floor;
}
const Stream = checkpoint.ControllerStream;

const ModelWeight = enum {
    embed,
    unembed,
    embed_norm,
    final_norm,
    output_query,
    cross_queries,
    cross_kv_queries,

    fn name(self: ModelWeight) []const u8 {
        return switch (self) {
            .embed => "model.llm.embed.weight",
            .unembed => "model.llm.unembed.weight",
            .embed_norm => "model.llm.embed_norm.weight",
            .final_norm => "model.llm.norm.weight",
            .output_query => "model.llm.attn_res.output_query",
            .cross_queries => "model.llm.middle_cycle_cross_pass_queries",
            .cross_kv_queries => "model.llm.middle_cycle_cross_pass_kv_queries",
        };
    }
};
const LayerWeight = checkpoint.ResidualWeight;
const ControllerWeight = enum { down, gain_forget };

fn Weights(comptime Kind: type) type {
    return [@typeInfo(Kind).@"enum".field_names.len]DeviceBuffer;
}

fn sub(parent: DeviceBuffer, offset: usize, length: usize) DeviceBuffer {
    std.debug.assert(offset <= parent.len and length <= parent.len - offset);
    return .{ .ptr = parent.ptr + offset, .len = length, .borrowed = true };
}

fn row(parent: DeviceBuffer, index: usize, bytes: usize) DeviceBuffer {
    return sub(parent, index * bytes, bytes);
}

const Layer = struct {
    attn: attention.Layer,
    ffn: moe.Layer,
    weights: Weights(LayerWeight) = @splat(.{}),
    controllers: [streams]Weights(ControllerWeight) = @splat(@splat(.{})),
    attention_controller_down: DeviceBuffer = .{},

    fn load(allocator: std.mem.Allocator, ctx: *Context, source: *const checkpoint.Checkpoint, arena: *Arena, layer: usize) !Layer {
        var attn = try attention.Layer.load(allocator, ctx, source, arena, layer);
        const ffn = moe.Layer.load(ctx, source, arena, layer) catch |err| {
            attn.deinit(ctx);
            return err;
        };
        var result: Layer = .{ .attn = attn, .ffn = ffn };
        errdefer result.deinit(ctx);
        for (std.enums.values(LayerWeight), &result.weights) |weight_key, *destination| {
            if (try source.residualWeight(layer, attn.local, weight_key)) |bytes|
                destination.* = try arena.uploadWeight(ctx, bytes);
        }
        const text = source.config.value.text_config;
        const core = text.loop_config;
        if (layer >= core.core_start and layer < core.core_end) {
            const down_bytes = 4 * @as(usize, text.hidden_size) * core.gate_rank;
            result.attention_controller_down = try DeviceBuffer.allocWithPurpose(ctx, 3 * down_bytes, .model_cache);
            errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            inline for (std.enums.values(Stream)) |stream| {
                const controller = &result.controllers[@backingInt(stream)];
                const weights = try source.controller(layer, stream);
                if (stream == .mlp) {
                    controller[@backingInt(ControllerWeight.down)] = try arena.uploadWeight(ctx, weights.down);
                } else {
                    const destination = row(result.attention_controller_down, @backingInt(stream), down_bytes);
                    try arena.copyWeight(ctx, destination, weights.down);
                    controller[@backingInt(ControllerWeight.down)] = destination;
                }
                const each_bytes = @as(usize, text.hidden_size) * core.gate_rank * 2;
                const gate_weights = try DeviceBuffer.allocWithPurpose(ctx, 2 * each_bytes, .model_cache);
                controller[@backingInt(ControllerWeight.gain_forget)] = gate_weights;
                errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
                for ([_][]const u8{ weights.gain, weights.forget }, 0..) |gate, index|
                    try arena.copyWeight(ctx, row(gate_weights, index, each_bytes), gate);
            }
        }
        try ctx.synchronize();
        return result;
    }

    fn deinit(self: *Layer, ctx: *Context) void {
        for (&self.controllers) |*controller| for (controller) |*allocation| allocation.free(ctx);
        self.attention_controller_down.free(ctx);
        for (&self.weights) |*allocation| allocation.free(ctx);
        self.ffn.deinit(ctx);
        self.attn.deinit(ctx);
    }

    fn weight(self: *const Layer, key: LayerWeight) DeviceBuffer {
        return self.weights[@backingInt(key)];
    }
};

const controller_ir = @import("ml").graph.training.regions;

pub const Decoder = struct {
    controller_plan: controller_ir.Program(controller_ir.Controller),
    ctx: *Context,
    blas: Blas,
    text: checkpoint.TextConfig,
    schedule: [checkpoint.visit_count]checkpoint.Visit,
    training_graph: bool = false,
    expert_activation_precision: moe.ActivationPrecision = .block_scaled,
    layers: [checkpoint.layer_count]Layer = undefined,
    loaded_layers: usize = 0,
    weights: Weights(ModelWeight) = @splat(.{}),
    attn: attention.Forward = .{},
    matvec: Dense = .{},
    packed_head: dense_matvec.Packed = .{},
    head_shortlist: dense_matvec.Shortlist = .{},
    /// BF16 scratch for GEMMs over Q8 block attention weights.
    attention_restore: DeviceBuffer = .{},
    ffn: moe.Forward = .{},
    conv: convolution.Module = .{},
    mix: residual.Module = .{},

    pub const LoadOptions = struct {
        quantized_expert_activations: bool = false,
        pack_attention_weights: bool = false,
        attention_pack_mode: dense_matvec.PackMode = .lossless_bf16,
        retain_raw_head: bool = false,
        prepare_greedy: bool = false,
        /// Keep the raw expert layouts for the differentiable FFN forward.
        training_graph: bool = false,
    };

    /// Serving keeps the attention projections as Q8 blocks, their only
    /// resident copy (llama.cpp's Q8_0 arithmetic for the same tensors).
    /// `ANTFLY_INKLING2_LOSSLESS_ATTENTION=1` restores the BF16 checkpoint
    /// bits and their losslessly packed decode copy.
    pub fn servingAttentionPackMode() dense_matvec.PackMode {
        return if (@import("inkling2_attention_weights.zig").servingKeepsBf16Attention()) .lossless_bf16 else .q8_blocks;
    }

    pub fn load(allocator: std.mem.Allocator, ctx: *Context, source: *const checkpoint.Checkpoint, options: LoadOptions) !Decoder {
        var model: Decoder = .{
            .controller_plan = try controller_ir.controller(allocator, .forward),
            .ctx = ctx,
            .blas = try Blas.openWithAllocator(allocator, ctx),
            .text = source.config.value.text_config,
            .schedule = source.schedule,
            .training_graph = options.training_graph,
        };
        // The packed BF16 expert path is qualified on GB10.
        if (!options.quantized_expert_activations and ctx.info.compute_major == 12 and ctx.info.compute_minor == 1)
            model.expert_activation_precision = .bf16;
        // The config tag belongs to the parsed checkpoint; all other text
        // configuration is stored by value.
        model.text.model_type = "inkling2_loop_text";
        model.blas.attention_plan_cache_enabled = true;
        errdefer model.deinit();
        var arena: Arena = .{};
        defer arena.deinit(ctx);
        // Resident loading scans almost the entire shard. Restore readahead
        // for the upload, then return the mapping to its default policy.
        const mapping = if (source.reader.mmap_region) |region| region.data else null;
        var upload_read = MmapRegion.SequentialRead.begin(mapping, source.reader.file_bytes);
        defer upload_read.deinit();
        inline for (std.enums.values(ModelWeight)) |key| {
            model.weights[@backingInt(key)] = try arena.uploadWeight(ctx, try source.reader.rawTensorBytes(key.name()));
        }
        for (&model.layers, 0..) |*layer, i| {
            layer.* = try Layer.load(allocator, ctx, source, &arena, i);
            model.loaded_layers += 1;
            if (!options.training_graph) try model.ffn.prepareResident(ctx, model.text, &layer.ffn);
        }
        if (!options.training_graph)
            model.packed_head = try model.matvec.tryPack(ctx, model.weight(.unembed), model.text.hidden_size, model.text.unpadded_vocab_size, .f32);
        if (options.prepare_greedy and model.text.final_logit_softcapping >= 0x1p-16 and model.text.final_logit_softcapping <= 0x1p16) {
            model.head_shortlist = try model.matvec.tryPrepareShortlist(ctx, model.weight(.unembed), model.packed_head);
        }
        if (model.packed_head.storage.ptr != 0 and !options.retain_raw_head) model.weights[@backingInt(ModelWeight.unembed)].free(ctx);
        if (options.pack_attention_weights) {
            for (&model.layers) |*layer| try layer.attn.preparePackedWeights(ctx, &model.matvec, model.text, options.attention_pack_mode);
            if (options.attention_pack_mode == .q8_blocks)
                model.attention_restore = try DeviceBuffer.allocWithPurpose(ctx, attention.Layer.restoreBytes(model.text), .command_workspace);
        }
        return model;
    }

    pub fn deinit(self: *Decoder) void {
        const ctx = self.ctx;
        self.mix.deinit(ctx);
        self.conv.deinit(ctx);
        self.ffn.deinit(ctx);
        self.attn.deinit(ctx);
        self.matvec.deinit(ctx);
        self.head_shortlist.deinit(ctx);
        self.attention_restore.free(ctx);
        self.packed_head.deinit(ctx);
        for (self.layers[0..self.loaded_layers]) |*layer| layer.deinit(ctx);
        for (&self.weights) |*allocation| allocation.free(ctx);
        self.blas.deinit();
    }

    /// Include inactive padding rows when exporting a complete matrix.
    pub fn paddedTrainingHead(self: *const Decoder) !DeviceBuffer {
        const head = self.weight(.unembed);
        if (head.ptr == 0) return error.InvalidInkling2TrainingHead;
        return head;
    }

    /// Raw, frozen BF16 vocabulary projection for supervised training.
    /// Load with retain_raw_head and borrow only the unpadded vocabulary rows.
    pub fn trainingHead(self: *const Decoder) !DeviceBuffer {
        const head = self.weight(.unembed);
        if (head.ptr == 0) return error.InvalidInkling2TrainingHead;
        return sub(head, 0, @as(usize, self.text.unpadded_vocab_size) * self.text.hidden_size * 2);
    }

    /// Backpropagate the final block mixer into the retained decoder stack.
    /// Inputs are source-major BF16 blocks, and each output plane is F32.
    pub fn trainingReadoutVjp(self: *Decoder, rows: u32, blocks: DeviceBuffer, upstream: DeviceBuffer, gradients: DeviceBuffer) !void {
        const values = try std.math.mul(usize, rows, self.text.hidden_size);
        const bytes = try std.math.mul(usize, values, 2);
        try self.mix.mixInputVjp(self.ctx, .{
            .shape = .{ .rows = rows, .width = self.text.hidden_size },
            .blocks = blocks,
            .last = try blocks.borrowRange((block_slots - 1) * bytes, bytes),
            .sources = block_slots,
            .query = self.weight(.output_query),
            .gamma = self.weight(.final_norm),
            .epsilon = self.text.rms_norm_eps,
            .upstream = upstream,
            .output = gradients,
        });
    }

    pub fn trainingQueryNormalizationVjp(self: *Decoder, ordinal: usize, rows: u32, raw: DeviceBuffer, upstream: DeviceBuffer, output: DeviceBuffer) !void {
        if (ordinal >= self.schedule.len) return error.InvalidInkling2Layer;
        const visit = self.schedule[ordinal];
        try self.attn.queryNormalizationVjp(self.ctx, self.text, &self.layers[visit.weight_layer].attn, rows, 0, raw, upstream, output);
    }

    pub fn trainingAttentionVjp(self: *Decoder, ordinal: usize, workspace: *@import("inkling2_attention_backward_cuda.zig").Workspace, request: @import("inkling2_attention_backward_cuda.zig").Request) !void {
        if (comptime @import("builtin").is_test) {
            if (workspace.projection_trace) |*trace| trace.visit = ordinal;
        }
        if (ordinal >= self.schedule.len or workspace.ctx != self.ctx) return error.InvalidInkling2Layer;
        try workspace.run(&self.blas, &self.layers[self.schedule[ordinal].weight_layer].attn, request);
    }

    fn controllerQuery(self: *const Decoder, layer_id: usize, stream: Stream) DeviceBuffer {
        const key: ModelWeight = if (stream == .k or stream == .v) .cross_kv_queries else .cross_queries;
        const lane: usize = @intFromBool(stream == .v or stream == .mlp);
        return row(self.weight(key), 2 * (layer_id - self.text.loop_config.core_start) + lane, @as(usize, self.text.hidden_size) * 4);
    }

    fn controllerPair(self: *Decoder, shape: residual.Shape, id: usize, stream: Stream, first: DeviceBuffer, second: DeviceBuffer, dest: DeviceBuffer, message: DeviceBuffer, pair: DeviceBuffer) !void {
        if (self.mix.training_schedule != null) {
            const bytes = @as(usize, shape.width) * 4;
            const offset = (id - self.text.loop_config.core_start) * 2 * bytes;
            const queries = [2]DeviceBuffer{
                try self.weight(.cross_queries).borrowRange(offset, 2 * bytes),
                try self.weight(.cross_kv_queries).borrowRange(offset, 2 * bytes),
            };
            return self.mix.trainingControllerPair(self.ctx, shape, .{ first, second }, queries, @backingInt(stream), dest, message, pair);
        }
        try self.mix.mixPair(self.ctx, shape, first, second, self.controllerQuery(id, stream), dest, message, pair);
    }

    fn trainingControllerGate(self: *Decoder, shape: residual.Shape, hidden: DeviceBuffer, gate_weights: DeviceBuffer, output: DeviceBuffer) !bool {
        if (self.mix.training_schedule != null) {
            try self.mix.trainingControllerGate(self.ctx, shape, self.text.loop_config.gate_rank, hidden, gate_weights, output);
            return true;
        }
        return false;
    }

    fn trainingControllerVjp(self: *Decoder, tape: *training.Tape, id: usize, stream: Stream, bank: [2]usize, gamma: DeviceBuffer, upstream: DeviceBuffer, publish_pair: bool, grouped_message: DeviceBuffer, prior_dest: DeviceBuffer) !DeviceBuffer {
        const ctx = self.ctx;
        const shape: residual.Shape = .{ .rows = tape.rows, .width = tape.width };
        const bytes = @as(usize, tape.values) * 4;
        const rank = self.text.loop_config.gate_rank;
        const query = self.controllerQuery(id, stream);
        const first = tape.residualValue(bank[0]);
        const second = tape.residualValue(bank[1]);
        const weights = self.layers[id].controllers[@backingInt(stream)];
        const down = weights[@backingInt(ControllerWeight.down)];
        const gate = weights[@backingInt(ControllerWeight.gain_forget)];
        const dest = tape.get(.mix);
        const message = tape.get(.message);
        const pair = tape.get(.pair);
        const hidden = tape.get(.rank);
        const blas = tape.get(.blas);
        const weight_elements: u32 = tape.width * rank;
        const rank_values = tape.rows * rank;
        const d_dest = tape.get(.mix_grad);
        const d_message = tape.get(.message_grad);
        const dg = [2]DeviceBuffer{ row(tape.get(.gate_grads), 0, bytes), row(tape.get(.gate_grads), 1, bytes) };
        const d_rank = tape.get(.rank_grad);
        const d_rank_alt = tape.get(.rank_extra);
        const d_pair = tape.get(.pair_grad);
        const grouped = grouped_message.len == 4 * bytes;
        const plan = if (grouped) &tape.controller_grouped else &tape.controller_separate;
        for (plan.steps()) |step| switch (step.dst) {
            .pair => try self.controllerPair(shape, id, stream, first, second, dest, message, pair),
            .hidden => try self.blas.matmulBf16WeightBf16Out(ctx, hidden, pair, down, blas, tape.rows, 2 * @as(usize, tape.width), rank),
            .gates => {
                if (!try self.trainingControllerGate(shape, hidden, gate, tape.get(.gates))) {
                    for (0..2) |lane| {
                        try self.blas.matmulBf16WeightF32Out(ctx, row(tape.get(.gates), lane, bytes), hidden, row(gate, lane, @as(usize, weight_elements) * 2), blas, tape.rows, rank, tape.width);
                    }
                }
            },
            .direct => {
                try self.mix.blendInputVjp(ctx, .{
                    .shape = shape,
                    .input = dest,
                    .message = message,
                    .gain = row(tape.get(.gates), 0, bytes),
                    .forget = row(tape.get(.gates), 1, bytes),
                    .gamma = gamma,
                    .epsilon = self.text.rms_norm_eps,
                    .upstream = upstream,
                    .output = .{ d_dest, d_message, dg[0], dg[1] },
                });
                if (prior_dest.ptr != 0) try tape.math.accumulateF32(ctx, d_dest, prior_dest, tape.values);
            },
            .d_gain, .d_forget => {
                const lane: usize = if (step.args[1] == .gain) 0 else 1;
                const source_grad = dg[lane];
                const output = if (step.dst == .d_gain) d_rank else d_rank_alt;
                const matrix = tape.get(.gate_weights);
                try tape.math.convertBf16(ctx, matrix, row(gate, lane, @as(usize, weight_elements) * 2), weight_elements);
                try self.blas.matmulAttentionStridedTyped(ctx, output, source_grad, matrix, blas, tape.rows, rank, tape.width, tape.width, rank, rank, 1, 0, 0, 0, false, false, true, 1, .f32);
            },
            .sum => try tape.math.accumulateF32(ctx, d_rank, d_rank_alt, rank_values),
            .rank_grad => try tape.math.convertF32(ctx, tape.get(.rank_bf16), d_rank, rank_values),
            .pair_grad => {
                if (self.blas.training_classic_bf16) |schedule| {
                    try schedule.blas.linearBf16(ctx.stream, @ptrFromInt(pair.ptr), @ptrFromInt(tape.get(.rank_bf16).ptr), @ptrFromInt(down.ptr), tape.rows, rank, 2 * @as(usize, tape.width), schedule.arithmetic, @ptrFromInt(schedule.workspace.ptr), schedule.workspace.len, ctx.info.compute_major, .{ .weight_layout = .column_major, .output_type = .bf16 });
                    try tape.math.convertBf16(ctx, d_pair, pair, tape.values * 2);
                } else _ = try self.blas.matmulBf16WeightInputGradientF32OutWithTuning(ctx, d_pair, tape.get(.rank_bf16), down, blas, tape.rows, 2 * @as(usize, tape.width), rank, .{});
                if (publish_pair) try tape.math.roundF32ThroughBf16(ctx, d_pair, d_pair, tape.values * 2);
            },
            .sources => {
                try self.mix.accumulatePairInputVjp(ctx, shape, .{ dest, message }, d_pair, .{ d_dest, d_message });
                if (grouped) try row(grouped_message, @backingInt(stream), bytes).copyFromDevice(ctx, d_message, bytes);
            },
            .bank_grad => {
                const d_bank = tape.get(.mixed_grads);
                try self.mix.mixInputVjp(ctx, .{
                    .shape = shape,
                    .blocks = first,
                    .last = second,
                    .sources = 2,
                    .query = query,
                    .upstream = d_message,
                    .output = d_bank,
                });
                for (bank, 0..) |index, lane| {
                    const gradient = row(d_bank, lane, bytes);
                    if (grouped_message.ptr == 0) {
                        try tape.addResidualGradient(index, gradient);
                    } else {
                        try tape.math.accumulateF32(ctx, row(grouped_message, lane, bytes), gradient, tape.values);
                    }
                }
            },
            else => return error.InvalidTrainingGraph,
        };
        return d_dest;
    }

    const StackAdjoints = struct {
        tape: *training.Tape,
        storage: DeviceBuffer,
        temp: DeviceBuffer,
        bytes: usize,

        fn init(self: *Decoder, tape: *training.Tape, bytes: usize) !StackAdjoints {
            var result: StackAdjoints = .{ .tape = tape, .storage = .{}, .temp = .{}, .bytes = bytes };
            const planes = tape.plan.versions * block_slots;
            result.storage = try DeviceBuffer.alloc(self.ctx, (planes + 1) * bytes);
            errdefer result.storage.free(self.ctx);
            result.temp = try result.storage.borrowRange(planes * bytes, bytes);
            try tape.math.zeroF32(self.ctx, result.storage, @intCast(result.storage.len / 4));
            return result;
        }
        fn plane(self: *StackAdjoints, node: usize, slot: usize) DeviceBuffer {
            return row(self.storage, node * block_slots + slot, self.bytes);
        }
        fn add(self: *StackAdjoints, node: usize, slot: usize, incoming: DeviceBuffer) !void {
            const dst = self.plane(node, slot);
            const tape = self.tape;
            try tape.math.roundF32ThroughBf16(tape.ctx, self.temp, incoming, tape.values);
            try tape.math.accumulateF32(tape.ctx, dst, self.temp, tape.values);
            try tape.math.roundF32ThroughBf16(tape.ctx, dst, dst, tape.values);
        }
    };

    const TrainingMix = struct {
        prefix: []const usize,
        stack_adjoints: ?*StackAdjoints = null,
        stack_node: usize = 0,
        stack_depth: usize = 0,
        last: DeviceBuffer,
        addend: ?usize = null,
        query: DeviceBuffer,
        gamma: DeviceBuffer,
        track_last: ?usize = null,
        defer_addend: bool = false,
        publish_controller_pair: bool = false,
        grouped_query_mix: DeviceBuffer = .{},
        grouped_message_mix: DeviceBuffer = .{},
        publish_prefix: bool = false,
    };

    fn trainingMixVjp(self: *Decoder, tape: *training.Tape, visit: checkpoint.Visit, captured: *const checkpoint.TrainingPlan.Step, stream: Stream, mix: TrainingMix, upstream: DeviceBuffer) !DeviceBuffer {
        const shape: residual.Shape = .{ .rows = tape.rows, .width = tape.width };
        const bytes = @as(usize, tape.values) * 4;
        const blocks = try tape.gatherStack(mix.prefix);
        const add = if (mix.addend) |index| tape.residualValue(index) else DeviceBuffer{};
        const count: u32 = @intCast(mix.prefix.len + 1);
        var incoming = upstream;
        var gamma = mix.gamma;
        if (visit.pass > 0) {
            const layer = &self.layers[visit.weight_layer];
            // A full-attention controller takes its input from the grouped
            // Q/K/V mix. Recompute that same schedule before differentiating it.
            if (self.mix.training_schedule != null and stream != .mlp and !layer.attn.local)
                try self.mix.trainingThree(self.ctx, shape, blocks, mix.last, count, layer.weight(.attn_query), null, self.text.rms_norm_eps, @backingInt(stream), tape.get(.mix))
            else
                try self.mix.mix(self.ctx, shape, blocks, mix.last, add, count, mix.query, tape.get(.mix));
            incoming = try self.trainingControllerVjp(tape, visit.weight_layer, stream, captured.bank, gamma, upstream, mix.publish_controller_pair, mix.grouped_message_mix, .{});
            gamma = .{};
        }
        const grads = tape.get(.mixed_grads);
        try self.mix.mixInputVjp(self.ctx, .{
            .shape = shape,
            .blocks = blocks,
            .last = mix.last,
            .addend = add,
            .sources = count,
            .query = mix.query,
            .gamma = gamma,
            .epsilon = self.text.rms_norm_eps,
            .upstream = incoming,
            .output = grads,
        });
        const last = row(grads, mix.prefix.len, bytes);
        if (mix.grouped_query_mix.ptr != 0) {
            for (0..count) |slot| try tape.math.accumulateF32(self.ctx, row(mix.grouped_query_mix, slot, bytes), row(grads, slot, bytes), tape.values);
            return last;
        }
        for (mix.prefix, 0..) |source, slot| {
            const gradient = row(grads, slot, bytes);
            if (mix.stack_adjoints) |stack_adjoints| {
                if (slot < mix.stack_depth) {
                    try stack_adjoints.add(mix.stack_node, slot, gradient);
                    continue;
                }
            }
            if (mix.publish_prefix) try tape.math.roundF32ThroughBf16(self.ctx, gradient, gradient, tape.values);
            try tape.addResidualGradient(source, gradient);
        }
        if (mix.track_last) |source| try tape.addResidualGradient(source, last);
        if (!mix.defer_addend) if (mix.addend) |source| try tape.addResidualGradient(source, last);
        return last;
    }

    /// Backpropagate the seeded vocabulary loss through the saved residual
    /// versions and tied visits. Each stored adapter is written once, then
    /// additional visits add into that same gradient before the optimizer.
    pub fn trainingGraphVjp(self: *Decoder, tape: *training.Tape) !void {
        if (!self.training_graph or !tape.ready or tape.ctx != self.ctx or tape.width != self.text.hidden_size)
            return error.InvalidInkling2TrainingState;
        tape.ready = false;
        const ctx = self.ctx;
        const bytes = @as(usize, tape.values) * 4;
        const reference = self.mix.training_schedule != null;
        var version_storage = if (reference) try StackAdjoints.init(self, tape, bytes) else undefined;
        defer if (reference) version_storage.storage.free(self.ctx);
        const versions: ?*StackAdjoints = if (reference) &version_storage else null;
        tape.round_residual_updates = reference;
        tape.attention_backward.reference_arithmetic = reference;
        tape.attention_backward.norm.reference_arithmetic = reference;
        var grouped_storage = if (reference) try DeviceBuffer.alloc(ctx, (tape.plan.stack.len + 6) * bytes) else DeviceBuffer{};
        defer grouped_storage.free(ctx);
        const grouped_query = if (reference) try grouped_storage.borrowRange(0, tape.plan.stack.len * bytes) else DeviceBuffer{};
        const grouped_message = if (reference) try grouped_storage.borrowRange(tape.plan.stack.len * bytes, 4 * bytes) else DeviceBuffer{};
        const residual_grads = tape.get(.residual_grads);
        try tape.math.zeroF32(ctx, residual_grads, @intCast(residual_grads.len / 4));
        const stack = try tape.gatherStack(&tape.plan.stack);
        const seed = tape.get(.mixed_grads);
        try self.trainingReadoutVjp(tape.rows, stack, tape.get(.feature_grad), seed);
        for (tape.plan.stack, 0..) |source, slot| {
            const part = row(seed, slot, bytes);
            if (versions) |v| if (slot + 1 < tape.plan.stack.len) {
                try v.add(tape.plan.steps[self.schedule.len - 1].after, slot, part);
                continue;
            };
            if (reference) try tape.math.roundF32ThroughBf16(ctx, part, part, tape.values);
            try tape.addResidualGradient(source, part);
        }

        var adjoint = checkpoint.Visit.Adjoint{ .pending = &self.schedule };
        while (try adjoint.next()) |instruction| {
            const ordinal = instruction.ordinal;
            const visit = instruction.visit;
            const id = visit.weight_layer;
            const layer = &self.layers[id];
            const captured = &tape.plan.steps[ordinal];
            const depth = captured.depth;
            const boundary = captured.publishes();
            if (versions) |v| if (boundary) {
                for (0..depth) |slot| try v.add(captured.before, slot, v.plane(captured.after, slot));
                try tape.addResidualGradient(captured.stack[depth], v.plane(captured.after, depth));
            };
            const previous = if (boundary) null else captured.stack[depth];
            const d_block = try tape.residualGradient(ordinal + 1);
            const d_ffn = tape.get(.ffn_grad);
            const d_ffn_input = tape.get(.attention_grad);
            const conv_scale = 1.0 / @sqrt(@as(f32, 5.0));
            const d_proj = tape.get(.attention_grad);
            const shared = layer.attn.local and visit.pass == 0;
            const loop = self.text.loop_config;
            const shared_bf16 = shared and (id < loop.core_start or id >= loop.core_end);
            const d_q = tape.get(.q_grad);
            const d_k = tape.get(.k_grad);
            const d_v = tape.get(.v_grad);
            var d_attn: DeviceBuffer = undefined;
            const program = tape.programs.getPtrConst(if (id == 0) .first else if (visit.pass > 0) .revisit else .shared);
            for (program.steps()) |step| switch (step.op) {
                .stencil_residual_vjp => {
                    if (visit.pass > 0 and grouped_message.ptr != 0) try tape.math.zeroF32(ctx, grouped_message, tape.values * 2);
                    // Publish the completed block cotangent before the residual and FFN consume it.
                    if (reference) try tape.math.roundF32ThroughBf16(ctx, d_block, d_block, tape.values);
                    try tape.traceBackward(ordinal, .residual, d_block);
                    if (!reference) if (previous) |source| try tape.addResidualGradient(source, d_block);
                    try self.conv.staticInputVjp(ctx, tape.rows, tape.width, conv_scale, layer.weight(.mlp_taps), d_block, d_ffn, reference);
                    try tape.traceBackward(ordinal, .ffn_output, d_ffn);
                },
                .routed_experts_vjp => {
                    try tape.ffn.run(&self.blas, &layer.ffn, tape.visits[ordinal].ffn_input, d_ffn, d_ffn_input);
                    try tape.traceBackward(ordinal, .ffn_input, d_ffn_input);
                },
                .stack_mixer_vjp => {
                    d_attn = try self.trainingMixVjp(tape, visit, captured, .mlp, .{
                        .prefix = captured.stack[0 .. depth + @as(usize, @intFromBool(boundary))],
                        .stack_adjoints = versions,
                        .stack_node = captured.before,
                        .stack_depth = depth,
                        .last = tape.visits[ordinal].convolved_attention,
                        .addend = previous,
                        .query = layer.weight(.mlp_query),
                        .gamma = layer.weight(.mlp_norm),
                        .defer_addend = reference,
                        .publish_controller_pair = grouped_message.ptr != 0,
                        .grouped_message_mix = grouped_message,
                        .publish_prefix = reference,
                    }, d_ffn_input);
                    try tape.math.accumulateF32(ctx, d_attn, d_block, tape.values);
                    try tape.traceBackward(ordinal, .attention_stencil, d_attn);
                },
                .stencil_vjp => {
                    if (reference) if (previous) |source| {
                        try tape.math.roundF32ThroughBf16(ctx, d_proj, d_attn, tape.values);
                        try tape.addResidualGradient(source, d_proj);
                    };
                    try self.conv.staticInputVjp(ctx, tape.rows, tape.width, conv_scale, layer.weight(.attn_taps), d_attn, d_proj, reference);
                    try tape.traceBackward(ordinal, .attention_projected, d_proj);
                },
                .stack_attention_vjp => {
                    const partials = try tape.pendingAdapters(id, instruction.accumulate);
                    try self.trainingAttentionVjp(ordinal, &tape.attention_backward, .{
                        .capture = tape.visits[ordinal].attention,
                        .upstream = d_proj,
                        .adapters = partials,
                        .publish_inputs = reference,
                        .shared_bf16_input = shared_bf16,
                        .publish_static_stencil = reference,
                        .publish_dynamic_stencil = reference,
                        .inputs = .{ .q = d_q, .k = d_k, .v = d_v },
                    });
                    if (instruction.accumulate) try tape.addAdapterGradients(id, partials);
                },
                .stack_sources_vjp => {
                    if (!shared_bf16) {
                        try tape.traceBackward(ordinal, .query_source, d_q);
                        try tape.traceBackward(ordinal, .key_source, d_k);
                        try tape.traceBackward(ordinal, .value_source, d_v);
                    }
                    const d_query = blk: {
                        if (shared and !reference) {
                            try tape.math.accumulateF32(ctx, d_q, d_k, tape.values);
                            try tape.math.accumulateF32(ctx, d_q, d_v, tape.values);
                        } else if (shared and !shared_bf16) {
                            // Loop visits cast each projection input independently
                            // from the shared F32 mixer output.
                            try tape.math.accumulateF32(ctx, d_v, d_k, tape.values);
                            try tape.math.accumulateF32(ctx, d_v, d_q, tape.values);
                            break :blk d_v;
                        }
                        break :blk d_q;
                    };
                    if (shared_bf16) {
                        try tape.traceBackward(ordinal, .query_source, d_query);
                        try tape.traceBackward(ordinal, .key_source, d_query);
                        try tape.traceBackward(ordinal, .value_source, d_query);
                    }

                    const partial = captured.stack[depth];
                    const query_bytes = @as(usize, tape.width) * 4;
                    const streams_and_norms = [_]struct { Stream, LayerWeight, DeviceBuffer }{
                        .{ .attn, .q_norm, d_query }, .{ .k, .k_norm, d_k }, .{ .v, .v_norm, d_v },
                    };
                    if (grouped_query.ptr != 0) try tape.math.zeroF32(ctx, grouped_query, @intCast((depth + 1) * @as(usize, tape.values)));
                    if (reference and visit.pass > 0) {
                        const shape: residual.Shape = .{ .rows = tape.rows, .width = tape.width };
                        const prefix = try tape.gatherStack(captured.stack[0..depth]);
                        const last = tape.residualValue(partial);
                        const count: u32 = @intCast(depth + 1);
                        const query = layer.weight(.attn_query);
                        const accumulator = try grouped_query.borrowRange(0, bytes);
                        for (0..streams_and_norms.len) |i| {
                            const lane = if (layer.attn.local) streams_and_norms.len - 1 - i else i;
                            const stream = streams_and_norms[lane];
                            if (layer.attn.local) {
                                try self.mix.mix(ctx, shape, prefix, last, .{}, count, query, tape.get(.mix));
                            } else {
                                try self.mix.trainingThree(ctx, shape, prefix, last, count, query, null, self.text.rms_norm_eps, @intCast(lane), tape.get(.mix));
                            }
                            // For a shared input, autograd adds a gate's direct contribution, then
                            // the direct and radial normalization contributions, into the same adjoint.
                            const prior: DeviceBuffer = if (layer.attn.local and i != 0) accumulator else .{};
                            const upstream = try self.trainingControllerVjp(tape, id, stream[0], captured.bank, layer.weight(if (layer.attn.local) .q_norm else stream[1]), stream[2], true, grouped_message, prior);
                            if (layer.attn.local) {
                                try accumulator.copyFromDevice(ctx, upstream, bytes);
                            } else {
                                try stream[2].copyFromDevice(ctx, upstream, bytes);
                            }
                        }
                        if (layer.attn.local) {
                            try d_v.copyFromDevice(ctx, accumulator, bytes);
                            try self.mix.mixInputVjp(ctx, .{ .shape = shape, .blocks = prefix, .last = last, .sources = count, .query = query, .upstream = d_v, .output = grouped_query });
                        } else {
                            try self.mix.groupInputVjp(3, ctx, shape, prefix, last, count, query, .{ .{}, .{}, .{} }, .{ d_query, d_k, d_v }, grouped_query, self.text.rms_norm_eps);
                        }
                    } else if (reference and !layer.attn.local and visit.pass == 0) {
                        const prefix = try tape.gatherStack(captured.stack[0..depth]);
                        try self.mix.groupInputVjp(3, ctx, .{ .rows = tape.rows, .width = tape.width }, prefix, tape.residualValue(partial), @intCast(depth + 1), layer.weight(.attn_query), .{ layer.weight(.q_norm), layer.weight(.k_norm), layer.weight(.v_norm) }, .{ d_query, d_k, d_v }, grouped_query, self.text.rms_norm_eps);
                    } else for (streams_and_norms[0..if (shared) 1 else 3], 0..) |stream, lane| {
                        const query = row(layer.weight(.attn_query), if (layer.attn.local) 0 else lane, query_bytes);
                        _ = try self.trainingMixVjp(tape, visit, captured, stream[0], .{
                            .prefix = captured.stack[0..depth],
                            .last = tape.residualValue(partial),
                            .track_last = partial,
                            .query = query,
                            .gamma = layer.weight(if (layer.attn.local) .q_norm else stream[1]),
                            .publish_controller_pair = grouped_message.ptr != 0,
                            .grouped_query_mix = grouped_query,
                            .grouped_message_mix = grouped_message,
                            .publish_prefix = reference,
                        }, stream[2]);
                    }
                    if (grouped_query.ptr != 0) for (captured.stack[0 .. depth + 1], 0..) |source, slot| {
                        const gradient = row(grouped_query, slot, bytes);
                        if (versions) |v| if (slot < depth) {
                            try v.add(captured.before, slot, gradient);
                            continue;
                        };
                        try tape.math.roundF32ThroughBf16(ctx, gradient, gradient, tape.values);
                        try tape.addResidualGradient(source, gradient);
                    };
                },
                .controller_bank_vjp => {
                    var bank_gradients = grouped_message;
                    if (reference and visit.pass > 0) {
                        const query_stride = @as(usize, tape.width) * 4;
                        const queries = try tape.get(.gate_weights).borrowRange(0, 4 * query_stride);
                        var incoming: [4]DeviceBuffer = undefined;
                        for ([_]Stream{ .attn, .k, .v, .mlp }, 0..) |stream, lane| {
                            try row(queries, lane, query_stride).copyFromDevice(ctx, self.controllerQuery(id, stream), query_stride);
                            incoming[lane] = row(grouped_message, lane, bytes);
                        }
                        bank_gradients = try grouped_storage.borrowRange((tape.plan.stack.len + 4) * bytes, 2 * bytes);
                        try self.mix.groupInputVjp(4, ctx, .{ .rows = tape.rows, .width = tape.width }, tape.residualValue(captured.bank[0]), tape.residualValue(captured.bank[1]), 2, queries, @splat(.{}), incoming, bank_gradients, self.text.rms_norm_eps);
                    }
                    if (visit.pass > 0 and grouped_message.ptr != 0) for (captured.bank, 0..) |source, slot| {
                        const gradient = row(bank_gradients, slot, bytes);
                        if (versions) |v| if (slot == 0) {
                            try v.add(captured.bank_version, captured.bank_slot, gradient);
                            continue;
                        };
                        try tape.math.roundF32ThroughBf16(ctx, gradient, gradient, tape.values);
                        try tape.addResidualGradient(source, gradient);
                    };
                },
                else => unreachable,
            };
        }
    }

    pub fn sharedDraftWeights(self: *const Decoder) dspark.SharedWeights {
        return .{
            .embed = self.weight(.embed),
            .embed_norm = self.weight(.embed_norm),
            .unembed = self.weight(.unembed),
            .vocab = self.text.unpadded_vocab_size,
            .padded_vocab = self.text.vocab_size,
            .logit_cap = self.text.final_logit_softcapping,
        };
    }

    fn weight(self: *const Decoder, key: ModelWeight) DeviceBuffer {
        return self.weights[@backingInt(key)];
    }
};

const Temp = enum { stack, prelude, bank, inputs, mix, message, pair, rank, gain_forget, raw, attn, mlp, normalized, logits, blas, relative, router, routed, pages, cohort, position, attention_planes };

/// A request is bound to one CUDA stream. Initialize it in place and keep it
/// at that address until deinit so the cache can retain its internal owners.
fn requestCacheConfig(text: checkpoint.TextConfig, max_tokens: u32, chunk_rows: u32) cache.Config {
    return .{
        .layout = .{ .page_tokens = page_tokens, .window_tokens = text.sliding_window_size, .max_tokens = max_tokens, .max_append_tokens = chunk_rows },
        .full_slots = checkpoint.full_slot_count,
        .sliding_slots = checkpoint.sliding_slot_count,
        .kv_heads = text.num_key_value_heads,
        .head_dim = text.head_dim,
    };
}

/// Cold layout used by both admission and allocation. Kernel dispatch only
/// receives the individual buffers described by this plan.
pub const RequestPlan = struct {
    model: *Decoder,
    max_tokens: u32,
    chunk_rows: u32,
    kv: cache.Config,
    attention_space: attention.Workspace.Layout,
    history_bytes: usize,
    page_table_bytes: usize,
    logits_bytes: usize,
    shortlist_bytes: usize,
    workspace: buffer.WorkspaceLayout(Temp),
    replay_enabled: bool,
    rolling_replay: bool,

    pub fn init(model: *Decoder, max_tokens: u32, chunk_rows: u32) !RequestPlan {
        return initForPrefill(model, max_tokens, chunk_rows, chunk_rows >= native_prefill_min_rows);
    }

    pub fn initForPrefill(model: *Decoder, max_tokens: u32, chunk_rows: u32, native_prefill: bool) !RequestPlan {
        const text = model.text;
        if (max_tokens == 0 or max_tokens > text.model_max_length or chunk_rows == 0 or
            chunk_rows > @min(max_prefill_chunk_rows, max_tokens)) return error.InvalidInkling2Context;
        const ctx = model.ctx;
        const short_replay = @min(max_tokens, text.sliding_window_size) >= 5 and
            (max_tokens <= text.sliding_window_size or ctx.info.compute_minor == 1);
        const long_replay = ctx.info.compute_minor == 1 and max_tokens > relative.shared_decode_replay_min_position and
            text.sliding_window_size == relative.shared_decode_window and text.num_attention_heads == 3 * text.num_key_value_heads;
        const replay_enabled = ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1 and (short_replay or long_replay);
        const controller_rows: usize = @max(chunk_rows, if (Request.supportsGroupedControllers(ctx)) @as(u32, 3) else 1);
        const hidden = @as(usize, text.hidden_size) * 2;
        const kv_row = @as(usize, text.num_key_value_heads) * text.head_dim * 2;
        const head_bytes = @as(usize, text.num_attention_heads) * text.head_dim * 2;
        const page_table_bytes = (try std.math.divCeil(usize, max_tokens, page_tokens)) * 8;
        const precision = if (native_prefill) .block_scaled else model.expert_activation_precision;
        const nv = try moe.scratchBytes(.nvfp4, text, chunk_rows, precision);
        const mx = try moe.scratchBytes(.mxfp8, text, chunk_rows, precision);
        const attention_space = try attention.Workspace.layout(text, chunk_rows);
        const activation_bytes = hidden * chunk_rows;
        return .{
            .model = model,
            .max_tokens = max_tokens,
            .chunk_rows = chunk_rows,
            .kv = requestCacheConfig(text, max_tokens, chunk_rows),
            .attention_space = attention_space,
            .history_bytes = 2 * checkpoint.visit_count * 6 * (hidden + kv_row),
            .page_table_bytes = page_table_bytes,
            .logits_bytes = @as(usize, text.unpadded_vocab_size) * 4,
            .shortlist_bytes = model.head_shortlist.workspaceBytes(),
            .replay_enabled = replay_enabled,
            .rolling_replay = long_replay,
            .workspace = try .init(.init(.{
                .attention_planes = attention_space.storage.bytes,
                .stack = block_slots * activation_bytes,
                .prelude = activation_bytes,
                .bank = 2 * activation_bytes,
                .inputs = 3 * activation_bytes,
                .mix = 2 * hidden * controller_rows,
                .message = 2 * hidden * controller_rows,
                .pair = 2 * hidden * controller_rows,
                .rank = @as(usize, text.loop_config.gate_rank) * 2 * controller_rows,
                .gain_forget = 4 * hidden * controller_rows,
                .raw = activation_bytes,
                .cohort = if (chunk_rows >= 2) (head_bytes + hidden) * @min(chunk_rows, decode_batch_rows) else 0,
                .attn = activation_bytes,
                .mlp = activation_bytes,
                .normalized = activation_bytes,
                .logits = @as(usize, text.vocab_size) * 4,
                .blas = 8 * 1024 * 1024,
                .relative = try relativeScratchBytes(text, max_tokens, chunk_rows),
                .router = @max(nv.logits, mx.logits),
                .routed = @max(nv.routed, mx.routed),
                .pages = page_table_bytes,
                .position = if (replay_enabled) 4 else 0,
            })),
        };
    }

    pub fn memory(self: RequestPlan, speculative: bool, batched_verification: bool) !struct { host: usize, kv: usize, workspace: usize } {
        var workspace = try std.math.add(usize, self.workspace.bytes, self.shortlist_bytes);
        if (speculative) {
            workspace = try std.math.add(usize, workspace, dspark.Draft.requestWorkspaceBytes(self.chunk_rows));
            if (batched_verification and speculativeBlockContextSupported(self.model.text, self.max_tokens))
                workspace = try std.math.add(usize, workspace, verificationHistoryBytes(self.model.text));
        }
        return .{
            .host = @max(self.logits_bytes + self.page_table_bytes + @as(usize, if (self.replay_enabled) 4 else 0), 16 * self.page_table_bytes + @as(usize, self.model.text.vocab_size) * 4),
            .kv = try self.kv.deviceBytes(.full) + try self.kv.deviceBytes(.sliding) + self.history_bytes,
            .workspace = workspace,
        };
    }
};

pub fn verificationHistoryBytes(text: checkpoint.TextConfig) usize {
    const widths = @as(usize, text.hidden_size) + @as(usize, text.num_key_value_heads) * text.head_dim;
    return 4 * widths * checkpoint.visit_count * dspark.block_rows;
}

fn relativeScratchBytes(text: checkpoint.TextConfig, max_tokens: u32, chunk_rows: u32) !usize {
    var relative_bytes: usize = 0;
    // Split count is constant within each of these row ranges.
    for ([_]u32{ @min(7, chunk_rows), chunk_rows }) |rows| {
        relative_bytes = @max(relative_bytes, try relative.scratchBytes(.{
            .rows = rows,
            .start = max_tokens - rows,
            .q_heads = text.num_attention_heads,
            .kv_heads = text.num_key_value_heads,
            .relative_extent = text.rel_extent,
            .score_scale = 1,
        }, 0, max_tokens));
    }
    return relative_bytes;
}

pub const Request = struct {
    model: *Decoder,
    kv: cache.Cache = undefined,
    workspace: attention.Workspace = undefined,
    append_capacity: u32 = 1,
    /// Chunk the first 64 prompt tokens in sixteen rows, as training's
    /// feature capture was qualified.
    training_prefill_prefix: bool = false,
    max_tokens: u32 = 0,
    pages: HostBuffer = .{},
    replay_position: HostBuffer = .{},
    replay_graphs: [2][2]cuda_graph.CapturedGraph = @splat(@splat(.{})),
    replay_enabled: bool = false,
    rolling_replay: bool = false,
    single_row_prepared: bool = false,
    logits: HostBuffer = .{},
    shortlist_workspace: DeviceBuffer = .{},
    history: DeviceBuffer = .{},
    verification_history: DeviceBuffer = .{},
    record_history: bool = false,
    attention_trace: ?struct {
        visit: usize,
        capture: attention.TrainingCapture,
        adapters: ?attention.TrainingAdapters,
    } = null,
    training_tape: ?*training.Tape = null,
    batched_verification: bool = false,
    draft: ?*dspark.Draft = null,
    command_workspace: DeviceBuffer = .{},
    temps: Weights(Temp) = @splat(.{}),
    history_side: usize = 0,
    /// Opt in to a different BF16 dot-product reduction order.
    use_dense: bool = false,
    use_native_prefill: bool = false,
    use_reference_head: bool = false,
    use_packed_weights: bool = true,
    use_separate_controllers: bool = false,
    /// Replayed steps as planned forwards of the 48 visits
    /// (`resident_plan.zig`); null keeps the request's own graphs.
    planner: ?*resident_plan.Planner = null,
    planned_step: ?resident_plan.Step = null,
    planned_replay: ?attention.Replay = null,
    planned_cursor: VisitCursor = .{},

    pub fn init(self: *Request, allocator: std.mem.Allocator, model: *Decoder, max_tokens: u32) !void {
        try self.initWithPrefill(allocator, model, max_tokens, 1);
    }

    pub fn initWithPrefill(self: *Request, allocator: std.mem.Allocator, model: *Decoder, max_tokens: u32, chunk_rows: u32) !void {
        try self.initWithPlan(allocator, try RequestPlan.init(model, max_tokens, chunk_rows));
    }

    pub fn initWithPlan(self: *Request, allocator: std.mem.Allocator, plan: RequestPlan) !void {
        const ctx = plan.model.ctx;
        self.* = .{
            .model = plan.model,
            .max_tokens = plan.max_tokens,
            .append_capacity = plan.chunk_rows,
            .replay_enabled = plan.replay_enabled,
            .rolling_replay = plan.rolling_replay,
        };
        try self.kv.init(allocator, ctx, plan.kv);
        errdefer self.kv.deinit() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        errdefer self.freeBuffers();
        self.command_workspace = try DeviceBuffer.allocWithPurpose(ctx, plan.workspace.bytes, .command_workspace);
        self.temps = try plan.workspace.bind(self.command_workspace);
        self.workspace = try attention.Workspace.bind(plan.attention_space, self.get(.attention_planes));
        self.workspace.rows = 1;
        self.history = try DeviceBuffer.allocWithPurpose(ctx, plan.history_bytes, .kv_state);
        self.pages = try HostBuffer.alloc(ctx, plan.page_table_bytes);
        if (plan.replay_enabled) self.replay_position = try HostBuffer.alloc(ctx, 4);
        self.logits = try HostBuffer.alloc(ctx, plan.logits_bytes);
        if (plan.shortlist_bytes != 0) {
            self.shortlist_workspace = DeviceBuffer.allocWithPurpose(ctx, plan.shortlist_bytes, .command_workspace) catch |err| switch (err) {
                error.CudaMemoryLimitExceeded => .{},
                else => return err,
            };
        }
    }

    pub fn deinit(self: *Request) !void {
        const ctx = self.model.ctx;
        const done = try cache.Cache.Completion.wait(ctx);
        if (self.planner) |planner| if (self.planned_step) |registered| planner.unregister(registered);
        self.planned_step = null;
        for (&self.replay_graphs) |*phase| for (phase) |*owner| try owner.deinitChecked(ctx);
        self.kv.deinitCompleted(done);
        self.freeBuffers();
    }

    fn freeBuffers(self: *Request) void {
        const ctx = self.model.ctx;
        self.command_workspace.free(ctx);
        self.history.free(ctx);
        self.verification_history.free(ctx);
        self.shortlist_workspace.free(ctx);
        self.logits.free(ctx);
        self.pages.free(ctx);
        self.replay_position.free(ctx);
    }

    /// Attach before the first append so every prompt row can seed the
    /// drafter. Request graphs borrow the drafter's feature staging planes.
    pub fn attachDraft(self: *Request, draft: *dspark.Draft) !void {
        return self.attachDraftWithVerification(draft, .batched);
    }

    pub const DraftVerification = enum { exact_greedy, batched };

    pub fn attachDraftWithVerification(self: *Request, draft: *dspark.Draft, verification: DraftVerification) !void {
        if (self.position() != 0 or self.draft != null or draft.ctx != self.model.ctx or
            draft.capacity != self.max_tokens or draft.position != 0) return error.InvalidInkling2DraftContext;
        const text = self.model.text;
        for (draft.stage) |plane| {
            if (plane.len < @as(usize, self.append_capacity) * text.hidden_size * 2) return error.InvalidInkling2DraftContext;
        }
        if (verification == .batched and speculativeBlockContextSupported(text, self.max_tokens))
            try self.prepareBlockVerification();
        self.draft = draft;
    }

    /// Only the target's convolution history is staged for prompt lookup.
    /// No assistant features or assistant KV are involved.
    pub fn prepareBlockVerification(self: *Request) !void {
        if (self.position() != 0 or self.verification_history.ptr != 0 or
            !speculativeBlockContextSupported(self.model.text, self.max_tokens)) return error.InvalidInkling2DraftContext;
        self.verification_history = try DeviceBuffer.allocWithPurpose(self.model.ctx, verificationHistoryBytes(self.model.text), .command_workspace);
        self.batched_verification = true;
    }

    pub fn position(self: *const Request) usize {
        return self.kv.committedTokens();
    }

    fn get(self: *const Request, temp: Temp) DeviceBuffer {
        return self.temps[@backingInt(temp)];
    }

    fn shape(self: *const Request) residual.Shape {
        return .{ .rows = self.workspace.rows, .width = self.model.text.hidden_size };
    }

    fn blockBytes(self: *const Request) usize {
        return @as(usize, self.model.text.hidden_size) * 2 * self.workspace.rows;
    }

    fn block(self: *const Request, index: usize) DeviceBuffer {
        return row(self.get(.stack), index, self.blockBytes());
    }

    fn pageTable(self: *const Request, group: cache.Group) DeviceBuffer {
        const storage = self.get(.pages);
        return row(storage, @intFromBool(group == .full), storage.len / 2);
    }

    fn publishPages(self: *Request) !void {
        const capacity = self.pages.len / 2;
        for ([_]cache.Group{ .sliding, .full }, 0..) |group, index| {
            const host: []align(@alignOf(u32)) u8 = @alignCast(self.pages.bytes()[index * capacity ..][0..capacity]);
            const count = try self.kv.stagedPageIds(group, std.mem.bytesAsSlice(u32, host));
            try self.pageTable(group).copyFromHost(self.model.ctx, host[0 .. count * @sizeOf(u32)]);
        }
    }

    fn histories(self: *const Request, visit: usize, side: usize) [4]DeviceBuffer {
        const text = self.model.text;
        const kv = 6 * @as(usize, text.num_key_value_heads) * text.head_dim;
        const hidden = 6 * @as(usize, text.hidden_size);
        const base = (side * checkpoint.visit_count + visit) * 2 * (kv + hidden);
        return .{
            sub(self.history, base, kv),              sub(self.history, base + kv, kv),
            sub(self.history, base + 2 * kv, hidden), sub(self.history, base + 2 * kv + hidden, hidden),
        };
    }

    fn verificationHistory(self: *const Request, visit: usize) [4]DeviceBuffer {
        const text = self.model.text;
        const kv = dspark.block_rows * @as(usize, text.num_key_value_heads) * text.head_dim * 2;
        const hidden = dspark.block_rows * @as(usize, text.hidden_size) * 2;
        const base = visit * 2 * (kv + hidden);
        return .{
            sub(self.verification_history, base, kv),
            sub(self.verification_history, base + kv, kv),
            sub(self.verification_history, base + 2 * kv, hidden),
            sub(self.verification_history, base + 2 * kv + hidden, hidden),
        };
    }

    fn retainHistoryPrefix(self: *Request, count: u32) !void {
        const ctx = self.model.ctx;
        for (0..checkpoint.visit_count) |visit| {
            const old = self.histories(visit, self.history_side);
            const next = self.histories(visit, 1 - self.history_side);
            const projected = self.verificationHistory(visit);
            for (old, next, projected) |before, after, source| {
                const bytes = after.len / 3;
                const newest = @min(count, 3);
                const from_old = 3 - newest;
                if (from_old != 0)
                    try sub(after, 0, from_old * bytes).copyFromDevice(ctx, sub(before, newest * bytes, from_old * bytes), from_old * bytes);
                try sub(after, from_old * bytes, newest * bytes).copyFromDevice(ctx, sub(source, (count - newest) * bytes, newest * bytes), newest * bytes);
            }
        }
    }

    fn hiddenConv(self: *Request, weight: DeviceBuffer, old: DeviceBuffer, next: DeviceBuffer, input: DeviceBuffer, output: DeviceBuffer) !void {
        try self.model.conv.run(self.model.ctx, .{
            .rows = self.workspace.rows,
            .channels = self.model.text.hidden_size,
            .head_size = self.model.text.hidden_size,
            .input = input,
            .weight = weight,
            .history = old,
            .next_history = next,
            .output = output,
            .valid_history = @intCast(@min(3, self.position())),
            .output_scale = 1.0 / @sqrt(@as(f32, 5.0)),
        });
    }

    fn supportsGroupedControllers(ctx: *const Context) bool {
        return ctx.info.compute_major == 12 and ctx.info.compute_minor <= 1;
    }

    fn projectControllerDown(self: *Request, layer: *const Layer, stream: Stream, pair: DeviceBuffer, hidden: DeviceBuffer) !void {
        const m = self.model;
        const weights = layer.controllers[@backingInt(stream)];
        if (self.record_history and self.draft == null) {
            const rank = m.text.loop_config.gate_rank;
            const width = 2 * @as(usize, m.text.hidden_size);
            for (0..self.workspace.rows) |lane| {
                try m.blas.matmulBf16WeightBf16Out(m.ctx, row(hidden, lane, rank * 2), row(pair, lane, width * 2), weights[@backingInt(ControllerWeight.down)], self.get(.blas), 1, width, rank);
            }
            return;
        }
        try m.blas.matmulBf16WeightBf16Out(m.ctx, hidden, pair, weights[@backingInt(ControllerWeight.down)], self.get(.blas), self.workspace.rows, 2 * @as(usize, m.text.hidden_size), m.text.loop_config.gate_rank);
    }

    fn projectControllerGates(self: *Request, layer: *const Layer, stream: Stream, hidden: DeviceBuffer, gate: DeviceBuffer) !void {
        const m = self.model;
        const text = m.text;
        const ctx = m.ctx;
        const width = text.hidden_size;
        const rank = text.loop_config.gate_rank;
        const bytes = @as(usize, width) * 2;
        const blas_space = self.get(.blas);
        const weights = layer.controllers[@backingInt(stream)];
        const gate_weight = weights[@backingInt(ControllerWeight.gain_forget)];
        if (try m.trainingControllerGate(self.shape(), hidden, gate_weight, gate)) return;
        if (self.record_history and self.draft == null) {
            // Keep the single-token rank-64 reduction in both gate planes.
            const plane_bytes = @as(usize, width) * 4;
            for (0..2) |plane| {
                const weights_plane = row(gate_weight, plane, @as(usize, rank) * bytes);
                for (0..self.workspace.rows) |lane| {
                    const dst = row(gate, plane * self.workspace.rows + lane, plane_bytes);
                    if (!try m.matvec.tryRun(ctx, dst, row(hidden, lane, @as(usize, rank) * 2), weights_plane, rank, width, .f32))
                        return error.InvalidShape;
                }
            }
        } else if (self.use_dense and self.workspace.rows == 1) {
            if (!try m.matvec.tryRun(ctx, gate, hidden, gate_weight, rank, @as(u32, width) * 2, .f32))
                try m.blas.matmulBf16WeightF32Out(ctx, gate, hidden, gate_weight, blas_space, 1, rank, @as(usize, width) * 2);
        } else {
            const weight_bytes = @as(usize, rank) * bytes;
            const gate_bytes = self.blockBytes() * 2;
            try m.blas.matmulBf16WeightF32Out(ctx, row(gate, 0, gate_bytes), hidden, row(gate_weight, 0, weight_bytes), blas_space, self.workspace.rows, rank, width);
            try m.blas.matmulBf16WeightF32Out(ctx, row(gate, 1, gate_bytes), hidden, row(gate_weight, 1, weight_bytes), blas_space, self.workspace.rows, rank, width);
        }
    }

    fn controller(self: *Request, layer: *const Layer, layer_id: usize, stream: Stream, gamma: DeviceBuffer, output: DeviceBuffer) !void {
        const m = self.model;
        const bytes = self.blockBytes();
        const bank = self.get(.bank);
        const input = self.get(.mix);
        const msg = self.get(.message);
        const pair = self.get(.pair);
        const gate = self.get(.gain_forget);
        for (m.controller_plan.steps()) |instruction| switch (instruction.dst) {
            .pair => try m.controllerPair(self.shape(), layer_id, stream, row(bank, 0, bytes), row(bank, 1, bytes), input, msg, pair),
            .hidden => try self.projectControllerDown(layer, stream, pair, self.get(.rank)),
            .gates => try self.projectControllerGates(layer, stream, self.get(.rank), gate),
            .output => try m.mix.blend(m.ctx, self.shape(), input, msg, row(gate, 0, bytes * 2), row(gate, 1, bytes * 2), gamma, m.text.rms_norm_eps, output),
            else => return error.InvalidTrainingGraph,
        };
    }

    fn groupControllers(self: *Request, layer: *const Layer, layer_id: usize, gammas: [3]DeviceBuffer) !void {
        const m = self.model;
        const bytes = @as(usize, m.text.hidden_size) * 2;
        const bank = self.get(.bank);
        const dest = self.get(.mix);
        const messages = self.get(.message);
        const pairs = self.get(.pair);
        const gates = self.get(.gain_forget);
        const attention_streams = [_]Stream{ .attn, .k, .v };
        var queries: [3]DeviceBuffer = undefined;
        for (attention_streams, &queries) |stream, *query| query.* = m.controllerQuery(layer_id, stream);
        const group: residual.RowGroup = .{ .width = m.text.hidden_size, .broadcast_destination = layer.attn.local };
        const rank_rows = self.get(.rank);
        const rank: usize = m.text.loop_config.gate_rank;
        const dense64 = self.use_dense and rank == 64;
        // The grouped decoder has three independent rank rows. Bind the
        // same controller program by stage, even when strided GEMM declines.
        for (m.controller_plan.steps()) |instruction| switch (instruction.dst) {
            .pair => try m.mix.mixThreePairs(m.ctx, group, row(bank, 0, bytes), row(bank, 1, bytes), queries, dest, messages, pairs),
            .hidden => {
                const columns = @as(usize, m.text.hidden_size) * 2;
                const batched = dense64 and blk: {
                    m.blas.matmulAttentionStridedTyped(
                        m.ctx,
                        rank_rows,
                        pairs,
                        layer.attention_controller_down,
                        self.get(.blas),
                        1,
                        rank,
                        columns,
                        columns,
                        columns,
                        rank,
                        3,
                        columns,
                        columns * rank,
                        rank,
                        false,
                        true,
                        false,
                        1.0,
                        .bf16,
                    ) catch |err| switch (err) {
                        error.CublasLtUnsupported => break :blk false,
                        else => return err,
                    };
                    break :blk true;
                };

                if (!batched) for (attention_streams, 0..) |stream, i| {
                    try self.projectControllerDown(layer, stream, row(pairs, i, 2 * bytes), row(rank_rows, i, rank * 2));
                };
            },
            .gates => {
                if (dense64) {
                    var weights: [3]DeviceBuffer = undefined;
                    for (attention_streams, 0..) |stream, i| weights[i] = layer.controllers[@backingInt(stream)][@backingInt(ControllerWeight.gain_forget)];
                    try m.matvec.runThreeF32x64(m.ctx, gates, rank_rows, weights, @as(u32, m.text.hidden_size) * 2);
                } else {
                    for (attention_streams, 0..) |stream, i| try self.projectControllerGates(layer, stream, row(rank_rows, i, rank * 2), row(gates, i, 4 * bytes));
                }
            },
            .output => try m.mix.blendThree(m.ctx, group, dest, messages, gates, gammas, m.text.rms_norm_eps, self.get(.inputs)),
            else => return error.InvalidTrainingGraph,
        };
    }

    fn prepareAttention(self: *Request, visit: checkpoint.Visit, ordinal: usize, stack_depth: usize, replay: ?attention.Replay, raw_heads: ?DeviceBuffer) !void {
        const m = self.model;
        const ctx = m.ctx;
        const text = m.text;
        const i = visit.weight_layer;
        const layer = &m.layers[i];
        const looped = visit.pass > 0;
        const partial = self.block(stack_depth);
        const bytes = self.blockBytes();
        const query_bytes = @as(usize, text.hidden_size) * 4;
        const eps = text.rms_norm_eps;
        const grouped = looped and self.workspace.rows == 1 and !self.use_separate_controllers and self.training_tape == null and supportsGroupedControllers(ctx);
        var input: [3]DeviceBuffer = undefined;
        var gammas: [3]DeviceBuffer = undefined;
        const training_group = m.mix.training_schedule != null;
        const materialized_group = !layer.attn.local and !looped and i > 0 and training_group;
        if (materialized_group) {
            const group_gammas = [3]DeviceBuffer{ layer.weight(.q_norm), layer.weight(.k_norm), layer.weight(.v_norm) };
            try m.mix.trainingThree(ctx, self.shape(), self.get(.stack), partial, @intCast(stack_depth + 1), layer.weight(.attn_query), group_gammas, eps, 0, self.get(.inputs));
        }
        for ([_]Stream{ .attn, .k, .v }, [_]LayerWeight{ .q_norm, .k_norm, .v_norm }, 0..) |stream, norm_key, channel| {
            if (layer.attn.local and channel > 0 and !looped) {
                input[channel] = input[0];
                continue;
            }
            const gamma = layer.weight(if (layer.attn.local) .q_norm else norm_key);
            input[channel] = row(self.get(.inputs), channel, bytes);
            if (materialized_group) continue;
            if (i == 0) {
                try m.mix.norm(ctx, self.shape(), partial, .bf16, gamma, eps, input[channel]);
                continue;
            }
            if (looped) {
                gammas[channel] = gamma;
                if (!layer.attn.local or channel == 0) {
                    const query = row(layer.weight(.attn_query), channel, query_bytes);
                    const mixed = if (grouped) row(self.get(.mix), channel, bytes * 2) else self.get(.mix);
                    const staged = if (training_group and !layer.attn.local) blk: {
                        try m.mix.trainingThree(ctx, self.shape(), self.get(.stack), partial, @intCast(stack_depth + 1), layer.weight(.attn_query), null, eps, @intCast(channel), mixed);
                        break :blk true;
                    } else false;
                    if (!staged) try m.mix.mix(ctx, self.shape(), self.get(.stack), partial, .{}, @intCast(stack_depth + 1), query, mixed);
                }
                if (!grouped) try self.controller(layer, i, stream, gamma, input[channel]);
            } else {
                const query = row(layer.weight(.attn_query), channel, query_bytes);
                try m.mix.mixAndNorm(ctx, self.shape(), self.get(.stack), partial, .{}, @intCast(stack_depth + 1), query, gamma, eps, input[channel]);
            }
        }
        if (grouped) try self.groupControllers(layer, i, gammas);
        const old = self.histories(ordinal, self.history_side);
        const next = self.histories(ordinal, 1 - self.history_side);
        const trace = if (self.attention_trace != null and self.attention_trace.?.visit == ordinal) self.attention_trace else null;
        const tape = self.training_tape;
        // A merged training binding must bypass packed inference caches
        // and the split LoRA branch, including single-token requests.
        const merged = if (tape) |active| active.adapters[i][0].merged != null else false;
        var effective: attention.Layer = undefined;
        if (merged) {
            effective = layer.attn;
            for (tape.?.adapters[i], @import("inkling2_attention_weights.zig").lora_projection_weights) |binding, key|
                effective.weights[@backingInt(key)] = binding.merged orelse return error.InvalidInkling2TrainingState;
        }
        try m.attn.run(ctx, &m.blas, text, if (merged) &effective else &layer.attn, .{
            .training_capture = if (tape) |active| active.visits[ordinal].attention else if (trace) |capture| capture.capture else null,
            .merged_output_scratch = if (merged) tape.?.attention_backward.get(.d_projection) else null,
            .training_adapters = if (merged) null else if (tape) |active| active.attention_backward.forwardAdapters(active.adapters[i]) else if (trace) |capture| capture.adapters else null,
            .training_attention = if (tape) |active| if (active.attention_backward.tape.bf16_probability_context) .{
                .module = &active.attention_backward.gqa,
                .tape = &active.attention_backward.tape,
            } else null else null,
            .matvec = if (self.use_dense and !merged) &m.matvec else null,
            .use_packed = self.use_packed_weights,
            .weight_restore = if (m.attention_restore.ptr != 0) .{ .module = &m.matvec, .scratch = m.attention_restore } else null,
            .decode_projections = self.record_history and self.draft == null,
            .use_native_prefill = self.use_native_prefill and self.workspace.rows >= native_prefill_min_rows,
            .input = .{ .q = input[0], .k = input[1], .v = input[2] },
            .output = raw_heads orelse self.get(.raw),
            .project_output = raw_heads == null,
            .workspace = self.workspace,
            .blas_space = self.get(.blas),
            .attention_space = self.get(.relative),
            .cache_owner = &self.kv,
            .visit = .{ .group = visit.group, .slot = visit.slot },
            .page_ids_device = self.pageTable(visit.group),
            .replay = replay,
            .old_history = .{ .key = old[0], .value = old[1] },
            .next_history = .{ .key = next[0], .value = next[1] },
        });
        if (self.record_history) {
            const stage = self.verificationHistory(ordinal);
            const raw_kv = self.workspace.rawKv();
            const kv_bytes = stage[0].len / dspark.block_rows * self.workspace.rows;
            try stage[0].copyFromDevice(ctx, raw_kv.key, kv_bytes);
            try stage[1].copyFromDevice(ctx, raw_kv.value, kv_bytes);
            try stage[2].copyFromDevice(ctx, self.get(.raw), self.blockBytes());
        }
    }

    fn prepareFfn(self: *Request, visit: checkpoint.Visit, ordinal: usize, stack_depth: usize, projected_attention: DeviceBuffer, mlp_input: DeviceBuffer) !usize {
        const m = self.model;
        const ctx = m.ctx;
        const text = m.text;
        const i = visit.weight_layer;
        const layer = &m.layers[i];
        const eps = text.rms_norm_eps;
        const old = self.histories(ordinal, self.history_side);
        const next = self.histories(ordinal, 1 - self.history_side);
        const attn = self.get(.attn);
        try self.hiddenConv(layer.weight(.attn_taps), old[2], next[2], projected_attention, attn);
        const boundary = i % text.n_layers_per_attn_res_block == 0;
        const completed = stack_depth + @intFromBool(boundary);
        const previous = if (boundary) DeviceBuffer{} else self.block(stack_depth);
        if (visit.pass > 0) {
            try m.mix.mix(ctx, self.shape(), self.get(.stack), attn, previous, @intCast(completed + 1), layer.weight(.mlp_query), self.get(.mix));
            try self.controller(layer, i, .mlp, layer.weight(.mlp_norm), mlp_input);
        } else {
            try m.mix.mixAndNorm(ctx, self.shape(), self.get(.stack), attn, previous, @intCast(completed + 1), layer.weight(.mlp_query), layer.weight(.mlp_norm), eps, mlp_input);
        }
        return completed;
    }

    fn finishVisit(self: *Request, visit: checkpoint.Visit, ordinal: usize, completed: usize, mlp_output: DeviceBuffer) !void {
        const m = self.model;
        const ctx = m.ctx;
        const text = m.text;
        const layer = &m.layers[visit.weight_layer];
        const old = self.histories(ordinal, self.history_side);
        const next = self.histories(ordinal, 1 - self.history_side);
        const previous = if (visit.weight_layer % text.n_layers_per_attn_res_block == 0) DeviceBuffer{} else self.block(completed);
        if (self.record_history) try self.verificationHistory(ordinal)[3].copyFromDevice(ctx, mlp_output, self.blockBytes());
        try self.hiddenConv(layer.weight(.mlp_taps), old[3], next[3], mlp_output, self.get(.mlp));
        try m.mix.sum(ctx, self.shape(), previous, self.get(.attn), self.get(.mlp), self.block(completed));
    }

    fn runVisit(self: *Request, visit: checkpoint.Visit, ordinal: usize, stack_depth: usize, replay: ?attention.Replay) !usize {
        const m = self.model;
        if (self.training_tape) |tape| {
            const dst = &tape.visits[ordinal];
            const ffn_input = self.get(.normalized);
            const output = self.get(.raw);
            const bytes = self.blockBytes();
            const planned = tape.plan.steps[ordinal];
            if (stack_depth != planned.depth) return error.InvalidResidualSchedule;
            const completed = planned.depth + @as(usize, @intFromBool(planned.publishes()));
            for (tape.programs.getPtrConst(.forward).steps()) |node| switch (node.op) {
                .stack_attention => try self.prepareAttention(visit, ordinal, stack_depth, replay, null),
                .stack_mixer => {
                    if (try self.prepareFfn(visit, ordinal, stack_depth, output, ffn_input) != completed) return error.InvalidResidualSchedule;
                    try dst.ffn_input.copyFromDevice(m.ctx, ffn_input, bytes);
                    try dst.convolved_attention.copyFromDevice(m.ctx, self.get(.attn), bytes);
                },
                .routed_experts => try tape.ffn.forward(&m.blas, &m.layers[visit.weight_layer].ffn, ffn_input, output),
                .stencil_residual => {
                    try self.finishVisit(visit, ordinal, completed, output);
                    try dst.residual.copyFromDevice(m.ctx, self.block(completed), bytes);
                },
                else => unreachable,
            };
            return completed;
        }
        try self.prepareAttention(visit, ordinal, stack_depth, replay, null);
        const completed = try self.prepareFfn(visit, ordinal, stack_depth, self.get(.raw), self.get(.normalized));
        try m.ffn.run(m.ctx, &m.blas, m.text, &m.layers[visit.weight_layer].ffn, self.workspace.rows, self.get(.normalized), self.get(.raw), .{
            .logits = self.get(.router),
            .blas = self.get(.blas),
            .routed = self.get(.routed),
            .use_pipelined_projection = self.use_native_prefill,
            .rowwise_router = self.record_history and self.draft == null,
            .activation_precision = if (self.use_native_prefill) .block_scaled else m.expert_activation_precision,
        });
        try self.finishVisit(visit, ordinal, completed, self.get(.raw));
        return completed;
    }

    /// Commit prompt tokens whose logits will not be consumed.
    pub fn append(self: *Request, token: u32) !void {
        try self.run(.{ .tokens = &.{token} }, 1, .none);
    }

    /// Run a token through all visits. The logit buffer is owned by the request.
    pub fn step(self: *Request, token: u32) ![]const f32 {
        try self.run(.{ .tokens = &.{token} }, 1, .logits);
        return self.hostLogits();
    }

    fn hostLogits(self: *const Request) []const f32 {
        const bytes: []align(@alignOf(f32)) const u8 = @alignCast(self.logits.constBytes());
        return std.mem.bytesAsSlice(f32, bytes);
    }

    pub fn canBatchGreedy(self: *const Request) bool {
        return self.use_dense and self.get(.cohort).ptr != 0 and self.draft == null and self.shortlist_workspace.ptr != 0 and
            !self.use_reference_head and self.use_packed_weights;
    }

    /// Share the attention output projection and routed FFN. Attention scores,
    /// convolution histories and vocabulary heads stay per sequence.
    pub fn stepGreedyBatch(requests: []const *Request, tokens: []const u32, results: []u32) !void {
        if (requests.len < 2 or requests.len > decode_batch_rows or tokens.len != requests.len or results.len != requests.len) return error.InvalidInkling2DecodeBatch;
        const leader = requests[0];
        if (requests.len > leader.append_capacity) return error.InvalidInkling2DecodeBatch;
        const m = leader.model;
        const ctx = m.ctx;
        const text = m.text;
        const hidden = @as(usize, text.hidden_size) * 2;
        for (requests, tokens, 0..) |request, token, index| {
            if (request.model != m or !request.canBatchGreedy() or request.workspace.rows != 1 or
                std.mem.indexOfScalar(*Request, requests[0..index], request) != null) return error.InvalidInkling2DecodeBatch;
            try request.validateInput(.{ .tokens = &.{token} }, 1);
        }
        var staged: usize = 0;
        var completion: ?cache.Cache.Completion = null;
        errdefer if (staged != 0) {
            const done = completion orelse cache.Cache.Completion.wait(ctx) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            for (requests[0..staged]) |request| done.abort(&request.kv);
        };
        for (requests, tokens) |request, token| {
            try request.kv.prepareAppend(1);
            staged += 1;
            try request.stageInput(.{ .tokens = &.{token} });
        }
        const head_bytes = @as(usize, text.num_attention_heads) * text.head_dim * 2;
        const heads = sub(leader.get(.cohort), 0, requests.len * head_bytes);
        // Once the output projection consumes the heads, its input storage
        // becomes the FFN input. The projected rows are consumed before the
        // FFN writes its outputs back into the second region.
        const inputs = sub(heads, 0, requests.len * hidden);
        const outputs = sub(leader.get(.cohort), heads.len, requests.len * hidden);
        var cursor_storage: [decode_batch_rows]VisitCursor = @splat(.{});
        const cursors = cursor_storage[0..requests.len];
        for (m.schedule, 0..) |visit, ordinal| {
            const layer = &m.layers[visit.weight_layer];
            for (requests, cursors, 0..) |request, *cursor, lane| {
                try request.advanceVisit(visit, ordinal, cursor);
                try request.prepareAttention(visit, ordinal, cursor.depth, null, row(heads, lane, head_bytes));
            }
            try attention.Forward.projectOutputBatch(&m.matvec, &m.blas, ctx, text, &layer.attn, @intCast(requests.len), heads, outputs, leader.get(.blas));
            for (requests, cursors, 0..) |request, *cursor, lane| {
                cursor.depth = try request.prepareFfn(visit, ordinal, cursor.depth, row(outputs, lane, hidden), row(inputs, lane, hidden));
            }
            try m.ffn.run(ctx, &m.blas, text, &layer.ffn, @intCast(requests.len), inputs, outputs, .{
                .logits = leader.get(.router),
                .blas = leader.get(.blas),
                .routed = leader.get(.routed),
                .activation_precision = m.expert_activation_precision,
                .rowwise_router = true,
            });
            for (requests, cursors, 0..) |request, cursor, lane| {
                try request.finishVisit(visit, ordinal, cursor.depth, row(outputs, lane, hidden));
            }
        }
        for (requests, cursors) |request, cursor| {
            try request.normalizeOutput(cursor.depth);
            try request.submitGreedy();
        }
        for (requests) |request| try request.kv.requireFullAppend(1);
        completion = try cache.Cache.Completion.wait(ctx);
        var selected: [decode_batch_rows]u32 = undefined;
        for (requests, selected[0..requests.len]) |request, *token| token.* = try request.greedyToken();
        for (requests) |request| {
            completion.?.commitFull(&request.kv);
            request.advanceCommittedState(1);
        }
        @memcpy(results, selected[0..requests.len]);
    }

    /// The shortlist certifies which rows may tie or beat an exact capped
    /// score. The returned index always comes from the original BF16 dot.
    pub fn stepGreedy(self: *Request, token: u32) !u32 {
        var result: u32 = undefined;
        try self.run(.{ .tokens = &.{token} }, 1, .{ .greedy = .{
            .result = &result,
            .shortlist = self.shortlist_workspace.ptr != 0 and !self.use_reference_head and self.use_packed_weights,
        } });
        return result;
    }

    fn bestHostToken(self: *const Request) !u32 {
        const logits = self.hostLogits();
        var best: usize = 0;
        for (logits, 0..) |logit, index| {
            if (!std.math.isFinite(logit)) return error.NonFiniteInkling2Logit;
            if (logit > logits[best]) best = index;
        }
        return @intCast(best);
    }

    fn greedyToken(self: *const Request) !u32 {
        const best = std.mem.readInt(u32, self.logits.constBytes()[0..4], .little);
        if (best >= self.model.text.unpadded_vocab_size) return error.NonFiniteInkling2Logit;
        return best;
    }

    /// Append a projected vision row in the decoder's embedding space.
    pub fn appendEmbedding(self: *Request, embedding: DeviceBuffer) !void {
        try self.run(.{ .embedding = embedding }, 1, .none);
    }

    /// Commit prompt tokens in bounded chunks. A failed chunk leaves the
    /// preceding committed prefix available.
    pub fn appendTokens(self: *Request, tokens: []const u32) !void {
        if (tokens.len > self.max_tokens - self.position()) return error.InvalidInkling2Context;
        var offset: usize = 0;
        while (offset < tokens.len) {
            const capacity = if (self.training_prefill_prefix) trainingRowsAtPosition(self.position(), self.append_capacity) else self.append_capacity;
            const rows: u32 = @intCast(@min(capacity, tokens.len - offset));
            try self.run(.{ .tokens = tokens[offset..][0..rows] }, rows, .none);
            offset += rows;
        }
    }

    /// Commit contiguous BF16 vision embeddings in decoder row order.
    /// Queue the same final normalized features used by the inference head.
    /// The caller owns the destination through the append's stream fence.
    pub fn appendTrainingFeatures(self: *Request, tokens: []const u32, destination: DeviceBuffer) !void {
        try self.appendTrainingReadout(tokens, destination, .{});
    }

    /// Optionally retain the five pre-normalization residual sources for the VJP.
    pub fn appendTrainingReadout(self: *Request, tokens: []const u32, features: DeviceBuffer, blocks: DeviceBuffer) !void {
        if (tokens.len == 0 or tokens.len > self.append_capacity) return error.InvalidInkling2Context;
        const bytes = tokens.len * self.model.text.hidden_size * 2;
        const stack_bytes = if (blocks.ptr == 0) 0 else block_slots * bytes;
        try buffer.validateRegions(4, .{ self.get(.normalized), self.get(.stack), features, blocks }, .{ bytes, stack_bytes, bytes, stack_bytes }, @splat(2), 2);
        try self.run(.{ .tokens = tokens }, @intCast(tokens.len), .{ .features = .{ .output = features, .blocks = blocks } });
    }

    /// Full-sequence replay of one stored attention visit's training operands.
    /// The visit ordinal distinguishes passes even when their weights are tied.
    pub fn appendTrainingTrace(self: *Request, tokens: []const u32, features: DeviceBuffer, blocks: DeviceBuffer, visit: usize, capture: attention.TrainingCapture, adapters: ?attention.TrainingAdapters) !void {
        if (self.position() != 0 or self.draft != null or visit >= self.model.schedule.len) return error.InvalidInkling2Context;
        self.attention_trace = .{ .visit = visit, .capture = capture, .adapters = adapters };
        defer self.attention_trace = null;
        try self.appendTrainingReadout(tokens, features, blocks);
    }

    /// Record the differentiable full-sequence forward in the actual visit
    /// schedule. The request, tape, and adapters share one CUDA stream.
    pub fn appendTrainingGraph(self: *Request, tokens: []const u32, tape: *training.Tape) !void {
        if (!self.model.training_graph or self.position() != 0 or self.draft != null or
            self.attention_trace != null or tape.ctx != self.model.ctx or tape.rows != tokens.len or tape.width != self.model.text.hidden_size)
            return error.InvalidInkling2TrainingState;
        tape.ready = false;
        tape.plan = try checkpoint.trainingPlan(&self.model.schedule, self.model.text);
        self.training_tape = tape;
        defer self.training_tape = null;
        try self.appendTrainingFeatures(tokens, tape.features);
        tape.ready = true;
    }

    pub fn appendEmbeddings(self: *Request, embeddings: DeviceBuffer, rows: u32) !void {
        return self.appendEmbeddingsWithControl(embeddings, rows, null);
    }

    pub fn appendEmbeddingsWithControl(self: *Request, embeddings: DeviceBuffer, rows: u32, control: ?@import("../execution_control.zig").InferenceExecutionControl) !void {
        if (rows == 0) return;
        if (rows > self.max_tokens - self.position()) return error.InvalidInkling2Context;
        const row_bytes = @as(usize, self.model.text.hidden_size) * 2;
        try buffer.validateRegions(1, .{embeddings}, .{@as(usize, rows) * row_bytes}, .{2}, 1);
        var offset: u32 = 0;
        while (offset < rows) {
            if (control) |active| try active.check();
            const count = @min(self.append_capacity, rows - offset);
            const chunk = sub(embeddings, @as(usize, offset) * row_bytes, @as(usize, count) * row_bytes);
            try self.run(.{ .embedding = chunk }, count, .none);
            offset += count;
        }
    }

    const Input = union(enum) { tokens: []const u32, embedding: DeviceBuffer };
    const Output = union(enum) {
        none,
        logits,
        greedy: struct { result: *u32, shortlist: bool },
        features: struct { output: DeviceBuffer, blocks: DeviceBuffer },
        verify: *Verification,
    };

    pub const Verification = struct {
        ids: [dspark.block_rows]u32,
        count: u32,
    };

    /// The final returned token is the continuation after the last accepted
    /// input. It has not been appended to the cache.
    pub fn verifyDraft(self: *Request, anchor: u32, proposed: []const u32) !Verification {
        if (self.draft == null) return error.InvalidInkling2DraftContext;
        return self.verifyTarget(anchor, proposed);
    }

    pub fn verifyTarget(self: *Request, anchor: u32, proposed: []const u32) !Verification {
        if (self.draft == null and (!self.batched_verification or !self.canBatchGreedy())) return error.InvalidInkling2DraftContext;
        if (proposed.len == 0 or proposed.len >= dspark.block_rows or
            proposed.len >= self.append_capacity) return error.InvalidInkling2DraftContext;
        var tokens: [dspark.block_rows]u32 = undefined;
        tokens[0] = anchor;
        @memcpy(tokens[1..][0..proposed.len], proposed);
        const input = tokens[0 .. proposed.len + 1];
        if (!self.batched_verification) return self.verifyDraftGreedy(input);
        if (self.verification_history.ptr == 0 or
            !speculativeBlockContextSupported(self.model.text, self.max_tokens)) return error.InvalidInkling2DraftContext;
        var result: Verification = undefined;
        try self.run(.{ .tokens = input }, @intCast(input.len), .{ .verify = &result });
        return result;
    }

    fn verifyDraftGreedy(self: *Request, tokens: []const u32) !Verification {
        if (tokens.len > self.max_tokens - self.position()) return error.InvalidInkling2Context;
        try self.validateInput(.{ .tokens = tokens }, @intCast(tokens.len));
        var verification: Verification = .{ .ids = undefined, .count = 0 };
        for (tokens, 0..) |token, index| {
            const next = try self.stepGreedy(token);
            verification.ids[index] = next;
            verification.count += 1;
            if (index + 1 < tokens.len and next != tokens[index + 1]) break;
        }
        return verification;
    }

    const VisitCursor = struct {
        depth: usize = 0,
        prelude_depth: usize = undefined,
        tap: usize = 0,
    };

    fn advanceVisit(self: *Request, visit: checkpoint.Visit, ordinal: usize, cursor: *VisitCursor) !void {
        const m = self.model;
        const hidden = self.blockBytes();
        switch (visit.preludeAction(m.text.loop_config.core_start)) {
            .none => {},
            .save => {
                cursor.prelude_depth = cursor.depth;
                try self.get(.prelude).copyFromDevice(m.ctx, self.block(cursor.depth), hidden);
            },
            .restore => {
                std.debug.assert(cursor.depth == cursor.prelude_depth + 2);
                try self.get(.bank).copyFromDevice(m.ctx, sub(self.get(.stack), (cursor.prelude_depth + 1) * hidden, 2 * hidden), 2 * hidden);
                cursor.depth = cursor.prelude_depth;
                try self.block(cursor.depth).copyFromDevice(m.ctx, self.get(.prelude), hidden);
            },
        }
        if (self.draft) |draft| {
            if (cursor.tap < draft.taps.len and ordinal == draft.taps[cursor.tap]) {
                try draft.stage[cursor.tap].copyFromDevice(m.ctx, self.block(cursor.depth), hidden);
                cursor.tap += 1;
            }
        }
    }

    fn runVisits(self: *Request, replay: ?attention.Replay) !usize {
        var cursor: VisitCursor = .{};
        if (self.training_tape) |tape|
            try tape.input.copyFromDevice(self.model.ctx, self.block(0), self.blockBytes());
        for (self.model.schedule, 0..) |visit, ordinal| {
            try self.advanceVisit(visit, ordinal, &cursor);
            cursor.depth = try self.runVisit(visit, ordinal, cursor.depth, replay);
        }
        return cursor.depth;
    }

    fn captureVisits(self: *Request, end: u32) !cuda_graph.CapturedGraph {
        const ctx = self.model.ctx;
        try cuda_graph.beginCapture(ctx);
        const depth = self.runVisits(.{ .position = self.get(.position), .end = end }) catch |err| {
            cuda_graph.discardRecording(ctx);
            return err;
        };
        if (depth != block_slots - 1) {
            cuda_graph.discardRecording(ctx);
            return error.InvalidInkling2Layer;
        }
        return cuda_graph.endCapture(ctx);
    }

    fn replayVisits(self: *Request, output: Output) !bool {
        // Batched prefill may reach decoding before the row-one BLAS plans exist.
        if (!self.replay_enabled or !self.single_row_prepared or self.workspace.rows != 1 or self.position() < 3) return false;
        const window = self.model.text.sliding_window_size;
        const rolling = self.position() >= window;
        if (self.max_tokens > window and (output != .greedy or !self.use_dense or
            self.use_native_prefill or self.draft != null)) return false;
        if (rolling and (!self.rolling_replay or self.position() < relative.shared_decode_replay_min_position)) return false;
        const ctx = self.model.ctx;
        if (self.planner) |planner| {
            try self.plannedVisits(planner, rolling, if (rolling) self.max_tokens else @min(self.max_tokens, window));
            try self.kv.markReplaySubmitted();
            return true;
        }
        const owner = &self.replay_graphs[@intFromBool(rolling)][self.history_side];
        if (owner.exec == null) {
            owner.* = self.captureVisits(if (rolling) self.max_tokens else @min(self.max_tokens, window)) catch |err| {
                std.log.warn("Inkling CUDA graph capture unavailable: {s}", .{@errorName(err)});
                self.replay_enabled = false;
                return false;
            };
        }
        const stage = self.replay_position.bytes();
        std.mem.writeInt(u32, stage[0..4], @intCast(self.position()), .little);
        try self.get(.position).copyFromHost(ctx, stage);
        try owner.launch(ctx);
        try self.kv.markReplaySubmitted();
        return true;
    }

    /// A replayed step as a planned forward: the visits `captureVisits`
    /// records, one stage each, on the planner's stream. The plan's key
    /// holds what a recording bakes in (the rolling mode, the history side
    /// and the capture bound), so each recording is relaunched only where
    /// the request's own graph would be.
    fn plannedVisits(self: *Request, planner: *resident_plan.Planner, rolling: bool, end: u32) !void {
        planner.lock();
        defer planner.unlock();
        const ctx = self.model.ctx;
        // The planner runs on this model's stream (`Planner.create`).
        std.debug.assert(planner.stream() == ctx.stream);
        // Stream ordered, ahead of the step's frame.
        const stage = self.replay_position.bytes();
        std.mem.writeInt(u32, stage[0..4], @intCast(self.position()), .little);
        try self.get(.position).copyFromHost(ctx, stage);
        const registered = self.planned_step orelse made: {
            self.planned_step = try planner.register(self, plannedVisit, self.get(.position).ptr);
            break :made self.planned_step.?;
        };
        self.planned_replay = .{ .position = self.get(.position), .end = end };
        defer self.planned_replay = null;
        try planner.run(registered, @intCast(self.model.schedule.len), plan_mod.key("inkling2-step", &.{ @intFromBool(rolling), self.history_side, end, @intCast(registered.id) }));
    }

    fn plannedVisit(context: *anyopaque, stage: u32) anyerror!void {
        const self: *Request = @ptrCast(@alignCast(context));
        const replay = self.planned_replay orelse return error.InvalidExecutionPlan;
        if (stage == 0) self.planned_cursor = .{};
        const ordinal: usize = stage;
        const visit = self.model.schedule[ordinal];
        try self.advanceVisit(visit, ordinal, &self.planned_cursor);
        self.planned_cursor.depth = try self.runVisit(visit, ordinal, self.planned_cursor.depth, replay);
        if (ordinal + 1 == self.model.schedule.len and self.planned_cursor.depth != block_slots - 1) return error.InvalidInkling2Layer;
    }

    fn projectLogits(self: *Request, logits: DeviceBuffer, normalized: DeviceBuffer) !void {
        const m = self.model;
        const text = m.text;
        const ctx = m.ctx;
        if (!self.use_reference_head) {
            if (self.use_packed_weights and try m.matvec.tryRunPacked(ctx, logits, normalized, m.packed_head, 0, text.unpadded_vocab_size, .f32)) return;
            if (try m.matvec.tryRun(ctx, logits, normalized, m.weight(.unembed), text.hidden_size, text.unpadded_vocab_size, .f32)) return;
        }
        try m.blas.matmulBf16WeightF32Out(ctx, logits, normalized, m.weight(.unembed), self.get(.blas), 1, text.hidden_size, text.vocab_size);
    }

    fn validateInput(self: *Request, input: Input, rows: u32) !void {
        const text = self.model.text;
        const hidden = @as(usize, text.hidden_size) * 2;
        switch (input) {
            .tokens => |tokens| for (tokens) |token| {
                if (token >= text.unpadded_vocab_size) return error.InvalidInkling2Token;
            },
            .embedding => |embedding| try buffer.validateRegions(1, .{embedding}, .{hidden * rows}, .{2}, 1),
        }
    }

    fn stageInput(self: *Request, input: Input) !void {
        const m = self.model;
        const text = m.text;
        const ctx = m.ctx;
        const hidden = @as(usize, text.hidden_size) * 2;
        try self.publishPages();
        switch (input) {
            .tokens => |tokens| {
                if (self.use_native_prefill and tokens.len >= native_prefill_min_rows) {
                    // The logits host buffer and attention scratch are available until their first consumers.
                    const ids = std.mem.sliceAsBytes(tokens);
                    const staging = self.logits.bytes()[0..ids.len];
                    @memcpy(staging, ids);
                    const device_ids = sub(self.get(.relative), 0, ids.len);
                    try device_ids.copyFromHost(ctx, staging);
                    try m.mix.gatherNorm(ctx, self.shape(), m.weight(.embed), text.unpadded_vocab_size, device_ids, m.weight(.embed_norm), text.rms_norm_eps, self.block(0));
                } else for (tokens, 0..) |token, index| {
                    try m.mix.norm(ctx, .{ .width = text.hidden_size }, row(m.weight(.embed), token, hidden), .bf16, m.weight(.embed_norm), text.rms_norm_eps, row(self.block(0), index, hidden));
                }
            },
            .embedding => |embedding| try self.block(0).copyFromDevice(ctx, embedding, self.blockBytes()),
        }
    }

    fn run(self: *Request, input: Input, rows: u32, output: Output) !void {
        std.debug.assert(rows > 0 and rows <= self.append_capacity and (rows == 1 or output == .none or output == .features or output == .verify));
        try self.validateInput(input, rows);
        self.workspace.rows = rows;
        defer self.workspace.rows = 1;
        self.record_history = output == .verify;
        defer self.record_history = false;
        try self.kv.prepareAppend(rows);
        errdefer self.kv.abortSubmitted() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try self.stageInput(input);
        const depth = if (try self.replayVisits(output)) block_slots - 1 else try self.runVisits(null);
        try self.finishAppend(input, rows, output, depth);
        if (rows == 1) self.single_row_prepared = true;
    }

    fn finishAppend(self: *Request, input: Input, rows: u32, output: Output, depth: usize) !void {
        const m = self.model;
        const text = m.text;
        const ctx = m.ctx;
        const normalized = self.get(.normalized);
        if (output != .none or self.draft != null) try self.normalizeOutput(depth);
        var committed = rows;
        switch (output) {
            .none => {},
            .features => |capture| {
                try capture.output.copyFromDevice(ctx, normalized, self.blockBytes());
                if (capture.blocks.ptr != 0) {
                    if (depth + 1 != block_slots) return error.InvalidInkling2Layer;
                    try capture.blocks.copyFromDevice(ctx, self.get(.stack), block_slots * self.blockBytes());
                }
            },
            .greedy, .logits => if (output == .greedy and output.greedy.shortlist) {
                try self.submitGreedy();
            } else {
                const logits = self.get(.logits);
                try self.projectLogits(logits, normalized);
                try m.mix.softcap(ctx, logits, text.unpadded_vocab_size, text.final_logit_softcapping);
                try logits.copyToHost(ctx, self.logits.bytes());
            },
            .verify => |verification| {
                const best = if (self.draft) |draft| try draft.selectTarget(&m.blas, normalized, rows) else try self.selectGreedyRows(normalized, rows);
                committed = 1;
                while (committed < rows and best[committed - 1] == input.tokens[committed]) : (committed += 1) {}
                verification.* = .{ .ids = best, .count = committed };
                if (committed < rows) try self.retainHistoryPrefix(committed);
            },
        }
        if (self.draft) |draft| {
            try draft.stage[3].copyFromDevice(ctx, normalized, self.blockBytes());
            try draft.stageContext(&m.blas, @intCast(self.position()), committed);
        }
        if (output == .greedy) {
            try self.kv.requireFullAppend(committed);
            const done = try cache.Cache.Completion.wait(ctx);
            errdefer done.abort(&self.kv);
            const selected = if (output.greedy.shortlist) try self.greedyToken() else try self.bestHostToken();
            done.commitFull(&self.kv);
            output.greedy.result.* = selected;
        } else try self.kv.commitPrefix(committed);
        self.advanceCommittedState(committed);
    }

    fn normalizeOutput(self: *Request, depth: usize) !void {
        const m = self.model;
        try m.mix.mixAndNorm(m.ctx, self.shape(), self.get(.stack), self.block(depth), .{}, @intCast(depth + 1), m.weight(.output_query), m.weight(.final_norm), m.text.rms_norm_eps, self.get(.normalized));
    }

    fn selectGreedyRows(self: *Request, normalized: DeviceBuffer, rows: u32) ![dspark.block_rows]u32 {
        const m = self.model;
        var best: [dspark.block_rows]u32 = undefined;
        const bytes = @as(usize, m.text.hidden_size) * 2;
        // Use the same exact capped shortlist head as stepGreedy. The stream
        // orders reuse of its scratch and only token IDs cross to the host.
        for (0..rows) |i| {
            try m.matvec.runGreedy(m.ctx, row(normalized, i, bytes), m.packed_head, m.head_shortlist, self.shortlist_workspace, self.logits.bytes()[4 * i ..][0..4], m.text.final_logit_softcapping);
        }
        try m.ctx.synchronize();
        for (best[0..rows], 0..) |*id, i| {
            id.* = std.mem.readInt(u32, self.logits.constBytes()[4 * i ..][0..4], .little);
            if (id.* >= m.text.unpadded_vocab_size) return error.NonFiniteInkling2Logit;
        }
        return best;
    }

    fn submitGreedy(self: *Request) !void {
        const m = self.model;
        try m.matvec.runGreedy(m.ctx, self.get(.normalized), m.packed_head, m.head_shortlist, self.shortlist_workspace, self.logits.bytes()[0..4], m.text.final_logit_softcapping);
    }

    fn advanceCommittedState(self: *Request, committed: u32) void {
        if (self.draft) |draft| draft.commitContext(committed);
        self.history_side = 1 - self.history_side;
    }
};

const built_architectures = @import("built.zig");
