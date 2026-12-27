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

//! One resident Inkling attention sublayer. The decoder owns its normalized
//! inputs, per-visit convolution history, and the transactional KV append.
const std = @import("std");
const model = @import("inkling2_checkpoint.zig");
const buffer = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Blas = @import("../ops/cuda/cublaslt.zig").CublasLt;
const dense_matvec = @import("../ops/cuda/dense_bf16_matvec.zig");
const Dense = dense_matvec.Module;
const Arena = @import("../ops/cuda/pinned_input_arena.zig").Arena;
const cache = @import("../ops/cuda/hybrid_paged_kv.zig");
const norm = @import("../ops/cuda/head_norm_bf16.zig");
const conv = @import("../ops/cuda/causal_depthwise4_bf16.zig");
const lora = @import("../ops/cuda/linear_lora_f32.zig");
const TrainingMath = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;
const relative = @import("../ops/cuda/paged_relative_attention.zig");
const training_gqa = @import("../ops/cuda/causal_relative_gqa_training.zig");
const DeviceBuffer = buffer.DeviceBuffer;

const checkpoint_weights = @import("inkling2_attention_weights.zig");
const Weight = checkpoint_weights.Weight;
const query_weights = checkpoint_weights.query_weights;
const projection_weights = checkpoint_weights.projection_weights;
const projectionWidth = checkpoint_weights.projectionWidth;
const projectionSize = checkpoint_weights.projectionSize;

fn view(parent: DeviceBuffer, offset: usize, bytes: usize) DeviceBuffer {
    return .{ .ptr = parent.ptr + offset, .len = bytes, .borrowed = true };
}

const WeightArray = [@typeInfo(Weight).@"enum".field_names.len]DeviceBuffer;

pub const Layer = struct {
    weights: WeightArray = @splat(.{}),
    local: bool,
    packed_projection: DeviceBuffer = .{},
    packed_input_weights: dense_matvec.Packed = .{},
    packed_output_weights: dense_matvec.Packed = .{},
    /// The checkpoint BF16 projections were freed after Q8 block packing;
    /// GEMMs read them back through `Request.weight_restore`.
    raw_released: bool = false,

    pub fn get(self: *const Layer, key: Weight) DeviceBuffer {
        return self.weights[@backingInt(key)];
    }

    pub fn load(allocator: std.mem.Allocator, ctx: *Context, source: *const model.Checkpoint, staging: *Arena, layer: usize) !Layer {
        const text = source.config.value.text_config;
        const local = try checkpoint_weights.isLocal(text, layer);
        var result: Layer = .{ .local = local };
        errdefer result.deinit(ctx);
        const packed_bytes = @as(usize, text.hidden_size) * projectionSize(text, &projection_weights) * 2;
        result.packed_projection = try DeviceBuffer.allocWithPurpose(ctx, packed_bytes, .model_cache);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        var offset: usize = 0;
        for (projection_weights) |key| {
            const bytes = @as(usize, text.hidden_size) * projectionWidth(text, key) * 2;
            const destination = view(result.packed_projection, offset, bytes);
            const tensor = try source.layerTensor(layer, checkpoint_weights.tensorName(key, local));
            try staging.copyWeight(ctx, destination, tensor);
            result.weights[@backingInt(key)] = destination;
            offset += bytes;
        }
        for ([_]Weight{ .out, .q_scale, .r_scale, .k_taps, .v_taps }) |key|
            result.weights[@backingInt(key)] = try staging.uploadWeight(ctx, try source.layerTensor(layer, checkpoint_weights.tensorName(key, local)));
        if (!local) for ([_]Weight{ .k_dynamic, .v_dynamic }) |key| {
            result.weights[@backingInt(key)] = try staging.uploadWeight(ctx, try source.layerTensor(layer, checkpoint_weights.tensorName(key, local)));
        };
        const basis = try source.layerTensor(layer, checkpoint_weights.tensorName(.relative_basis, local));
        const transposed = try checkpoint_weights.transposeRelative(allocator, basis, text.d_rel, text.rel_extent);
        defer allocator.free(transposed);
        result.weights[@backingInt(Weight.relative_basis)] = try staging.uploadWeight(ctx, transposed);
        try ctx.synchronize();
        return result;
    }

    pub fn preparePackedWeights(self: *Layer, ctx: *Context, dense: *Dense, text: model.TextConfig, mode: dense_matvec.PackMode) !void {
        const inputs = projectionSize(text, &projection_weights);
        const heads = projectionWidth(text, .q);
        switch (mode) {
            .lossless_bf16 => {
                self.packed_input_weights = try dense.tryPack(ctx, self.packed_projection, text.hidden_size, inputs, .bf16);
                self.packed_output_weights = try dense.tryPack(ctx, self.get(.out), heads, text.hidden_size, .bf16);
            },
            .int8 => {
                self.packed_input_weights = try dense.tryPackInt8(ctx, self.packed_projection, text.hidden_size, inputs);
                self.packed_output_weights = try dense.tryPackInt8(ctx, self.get(.out), heads, text.hidden_size);
                if (self.packed_input_weights.storage.ptr == 0 or self.packed_output_weights.storage.ptr == 0)
                    return error.UnsupportedInkling2Int8Attention;
            },
            .q8_blocks => {
                self.packed_input_weights = try dense.tryPackQ8Blocks(ctx, self.packed_projection, text.hidden_size, inputs);
                self.packed_output_weights = try dense.tryPackQ8Blocks(ctx, self.get(.out), heads, text.hidden_size);
                if (self.packed_input_weights.storage.ptr == 0 or self.packed_output_weights.storage.ptr == 0)
                    return error.UnsupportedInkling2Int8Attention;
                // One resident copy: release the checkpoint bits.
                for (projection_weights ++ [_]Weight{.out}) |key| {
                    self.weights[@backingInt(key)].free(ctx);
                    self.weights[@backingInt(key)] = .{};
                }
                self.packed_projection.free(ctx);
                self.packed_projection = .{};
                self.raw_released = true;
            },
        }
    }

    /// Bytes of BF16 scratch `restore` writes: the input projections, then
    /// the output projection.
    pub fn restoreBytes(text: model.TextConfig) usize {
        return @as(usize, text.hidden_size) * (projectionSize(text, &projection_weights) + projectionWidth(text, .q)) * 2;
    }

    /// A view of this layer whose projection weights are the BF16 products
    /// of its Q8 blocks, written to `scratch` in the checkpoint layout.
    pub fn restore(self: *const Layer, ctx: *Context, dense: *Dense, text: model.TextConfig, scratch: DeviceBuffer) !Layer {
        if (!self.raw_released or scratch.len < restoreBytes(text)) return error.InvalidShape;
        var result = self.*;
        const input_bytes = @as(usize, text.hidden_size) * projectionSize(text, &projection_weights) * 2;
        result.packed_projection = view(scratch, 0, input_bytes);
        try dense.restoreBf16(ctx, result.packed_projection, self.packed_input_weights, 0, self.packed_input_weights.n);
        var offset: usize = 0;
        for (projection_weights) |key| {
            const bytes = @as(usize, text.hidden_size) * projectionWidth(text, key) * 2;
            result.weights[@backingInt(key)] = view(scratch, offset, bytes);
            offset += bytes;
        }
        const output_bytes = @as(usize, projectionWidth(text, .q)) * text.hidden_size * 2;
        result.weights[@backingInt(Weight.out)] = view(scratch, input_bytes, output_bytes);
        try dense.restoreBf16(ctx, result.weights[@backingInt(Weight.out)], self.packed_output_weights, 0, self.packed_output_weights.n);
        return result;
    }

    pub fn deinit(self: *Layer, ctx: *Context) void {
        self.packed_input_weights.deinit(ctx);
        self.packed_output_weights.deinit(ctx);
        for (&self.weights) |*weight| weight.free(ctx);
        self.packed_projection.free(ctx);
    }
};

const Temp = enum { projection, q, q_norm, k, v, k_norm, v_norm, r, r_norm, sink, gate, dynamic, rel_logits, attention };
const TempArray = [@typeInfo(Temp).@"enum".field_names.len]DeviceBuffer;
pub const max_relative_rows = 2304;

pub const Workspace = struct {
    backing: DeviceBuffer,
    slices: TempArray,
    rows: u32,

    pub const Layout = struct {
        storage: buffer.WorkspaceLayout(Temp),
        rows: u32,
    };

    pub fn layout(text: model.TextConfig, rows: u32) !Layout {
        if (rows == 0 or rows > max_relative_rows) return error.InvalidShape;
        const q = @as(usize, text.num_attention_heads) * text.head_dim;
        const kv = @as(usize, text.num_key_value_heads) * text.head_dim;
        const rel = @as(usize, text.num_attention_heads) * text.d_rel;
        const widths = [_]usize{
            projectionSize(text, &projection_weights),
            q,
            q,
            kv,
            kv,
            kv,
            kv,
            rel,
            rel,
            text.num_attention_heads,
            q,
            @as(usize, text.num_key_value_heads) * text.sconv_kernel_size,
            @as(usize, text.num_attention_heads) * text.rel_extent,
            q,
        };
        var lengths: std.EnumArray(Temp, usize) = undefined;
        for (&lengths.values, widths) |*length, width| length.* = @as(usize, rows) * width * 2;
        return .{ .storage = try .init(lengths), .rows = rows };
    }

    pub fn init(ctx: *Context, text: model.TextConfig, rows: u32) !Workspace {
        const plan = try layout(text, rows);
        var backing = try DeviceBuffer.allocWithPurpose(ctx, plan.storage.bytes, .command_workspace);
        errdefer backing.free(ctx);
        return bind(plan, backing);
    }

    pub fn bind(plan: Layout, backing: DeviceBuffer) !Workspace {
        return .{ .backing = backing, .slices = try plan.storage.bind(backing), .rows = plan.rows };
    }

    pub fn deinit(self: *Workspace, ctx: *Context) void {
        self.backing.free(ctx);
    }

    /// The multi-row path keeps the unconvolved K/V rows in their own
    /// projection planes through the end of the visit.
    pub fn rawKv(self: Workspace) cache.Planes {
        std.debug.assert(self.rows > 1);
        return .{ .key = self.get(.k), .value = self.get(.v) };
    }

    fn get(self: Workspace, temp: Temp) DeviceBuffer {
        return self.slices[@backingInt(temp)];
    }
};

pub const Input = struct { q: DeviceBuffer, k: DeviceBuffer, v: DeviceBuffer };
pub const Replay = struct { position: DeviceBuffer, end: u32 };
/// Capture the exact materialized operands and the gated pre-projection
/// output of one native attention visit. Buffers are caller-owned.
pub const TrainingCapture = struct {
    operands: @import("../ops/cuda/causal_relative_gqa_training.zig").Input,
    output: DeviceBuffer,
    query_source: DeviceBuffer = .{},
    query_projection: DeviceBuffer = .{},

    key_source: DeviceBuffer = .{},
    value_source: DeviceBuffer = .{},
    key_projection: DeviceBuffer = .{},
    value_projection: DeviceBuffer = .{},
    relative_projection: DeviceBuffer = .{},
    projected_output: DeviceBuffer = .{},
    relative_normalized: DeviceBuffer = .{},

    fn planes(self: TrainingCapture) [16]DeviceBuffer {
        return .{
            self.operands.query,   self.operands.key,        self.operands.value, self.operands.relative, self.operands.sinks, self.operands.gate,    self.output,
            self.query_source,     self.key_source,          self.value_source,   self.query_projection,  self.key_projection, self.value_projection, self.relative_projection,
            self.projected_output, self.relative_normalized,
        };
    }

    fn record(self: TrainingCapture, ctx: *Context, from: TrainingCapture, rows: u32, text: model.TextConfig) !void {
        const input = from.planes();
        const output = self.planes();
        const h = @as(usize, rows) * text.hidden_size * 2;
        const q = @as(usize, rows) * projectionWidth(text, .q) * 2;
        const k = @as(usize, rows) * projectionWidth(text, .k) * 2;
        const r = @as(usize, rows) * projectionWidth(text, .r) * 2;
        const sinks = @as(usize, rows) * text.num_attention_heads * 2;
        var sizes = [_]usize{ q, k, k, sinks * text.rel_extent, sinks, q, q, h, h, h, q, k, k, r, h, r };
        if (self.operands.relative.ptr == 0) {
            if (self.relative_normalized.ptr == 0) return error.InvalidShape;
            sizes[3] = 0;
        }
        for (output[7..], sizes[7..]) |destination, *bytes| {
            if (destination.ptr == 0) bytes.* = 0;
        }
        try buffer.validateRegions(input.len + output.len, input ++ output, sizes ++ sizes, @splat(2), input.len);
        for (input, output, sizes) |source, destination, bytes|
            if (bytes != 0) try destination.copyFromDevice(ctx, source, bytes);
    }
};

pub const Request = struct {
    training_capture: ?TrainingCapture = null,
    training_adapters: ?TrainingAdapters = null,
    /// Merged training still needs the same BF16 output contraction as
    /// split training, including its F32 fallback scratch. Only skip BA.
    merged_output_scratch: ?DeviceBuffer = null,
    training_attention: ?struct { module: *training_gqa.Module, tape: *training_gqa.Tape } = null,
    use_native_prefill: bool = false,
    input: Input,
    matvec: ?*Dense = null,
    use_packed: bool = true,
    decode_projections: bool = false,
    /// Required when the layer released its BF16 projections.
    weight_restore: ?struct { module: *Dense, scratch: DeviceBuffer } = null,
    output: DeviceBuffer,
    project_output: bool = true,
    workspace: Workspace,
    blas_space: DeviceBuffer,
    attention_space: DeviceBuffer,
    cache_owner: *cache.Cache,
    visit: cache.Visit,
    page_ids_device: DeviceBuffer,
    replay: ?Replay = null,
    old_history: cache.Planes,
    next_history: cache.Planes,
};

pub const TrainingAdapters = struct {
    q: lora.Factors,
    k: lora.Factors,
    v: lora.Factors,
    out: lora.Factors,
    scratch: lora.ForwardScratch,
};

const WeightSlice = struct {
    raw: DeviceBuffer,
    encoded: dense_matvec.Packed,
    first_row: u32 = 0,
};

fn projectBf16(ctx: *Context, blas: *Blas, r: Request, output: DeviceBuffer, input: DeviceBuffer, weight: WeightSlice, k: u32, n: u32) !void {
    if (r.workspace.rows == 1) {
        if (r.matvec) |dense| {
            if (r.use_packed and try dense.tryRunPacked(ctx, output, input, weight.encoded, weight.first_row, n, .bf16)) return;
            if (try dense.tryRun(ctx, output, input, weight.raw, k, n, .bf16)) return;
        }
    }
    try blas.matmulBf16WeightBf16Out(ctx, output, input, weight.raw, r.blas_space, r.workspace.rows, k, n);
}

pub const Forward = struct {
    normalization: norm.Module = .{},
    convolution: conv.Module = .{},
    attention: relative.Module = .{},
    training_math: TrainingMath = .{},

    pub fn deinit(self: *Forward, ctx: *Context) void {
        self.training_math.deinit(ctx);
        self.attention.deinit(ctx);
        self.convolution.deinit(ctx);
        self.normalization.deinit(ctx);
    }

    pub fn projectOutputBatch(dense: *Dense, blas: *Blas, ctx: *Context, text: model.TextConfig, layer: *const Layer, rows: u32, input: DeviceBuffer, output: DeviceBuffer, scratch: DeviceBuffer) !void {
        if (try dense.tryRunPackedBatch(ctx, output, input, layer.packed_output_weights, rows)) return;
        const heads = projectionWidth(text, .q);
        const input_bytes = @as(usize, heads) * 2;
        const output_bytes = @as(usize, text.hidden_size) * 2;
        for (0..rows) |lane| {
            const source = view(input, lane * input_bytes, input_bytes);
            const destination = view(output, lane * output_bytes, output_bytes);
            if (try dense.tryRunPacked(ctx, destination, source, layer.packed_output_weights, 0, text.hidden_size, .bf16)) continue;
            if (try dense.tryRun(ctx, destination, source, layer.get(.out), heads, text.hidden_size, .bf16)) continue;
            try blas.matmulBf16WeightBf16Out(ctx, destination, source, layer.get(.out), scratch, 1, heads, text.hidden_size);
        }
    }

    /// Project frozen attention weights before applying the LoRA residual.
    pub fn projectTrainingOutput(self: *Forward, ctx: *Context, blas: *Blas, text: model.TextConfig, layer: *const Layer, rows: u32, heads: DeviceBuffer, output: DeviceBuffer, workspace: DeviceBuffer, f32_scratch: DeviceBuffer) !void {
        const q_width = projectionWidth(text, .q);
        const weight = layer.get(.out);
        _ = blas.matmulBf16WeightBf16OutWithTuning(ctx, output, heads, weight, workspace, rows, q_width, text.hidden_size, .{ .bf16_compute_type_reduction = true }) catch |err| {
            if (err != error.CublasLtUnsupported) return err;
            // Reuse the LoRA scratch on cuBLASLt builds that have no
            // compute-type reduction plan with BF16 output.
            try blas.matmulBf16WeightF32Out(ctx, f32_scratch, heads, weight, workspace, rows, q_width, text.hidden_size);
            return self.training_math.convertF32(ctx, output, f32_scratch, rows * @as(u32, text.hidden_size));
        };
    }

    pub fn queryNormalizationVjp(self: *Forward, ctx: *Context, text: model.TextConfig, layer: *const Layer, rows: u32, position: u32, raw: DeviceBuffer, upstream: DeviceBuffer, output: DeviceBuffer) !void {
        try self.normalization.inputVjp(ctx, .{
            .input = raw,
            .output = output,
            .gamma = layer.get(.q_scale),
            .rows = rows,
            .heads = text.num_attention_heads,
            .dim = text.head_dim,
            .position = position,
            .log_floor = if (layer.local) 0 else text.log_scaling_n_floor,
            .log_alpha = text.log_scaling_alpha,
            .clip = text.qk_l2_clip_threshold,
            .eps = text.rms_norm_eps,
        }, upstream);
    }

    pub fn run(self: *Forward, ctx: *Context, blas: *Blas, text: model.TextConfig, resident: *const Layer, r: Request) !void {
        if ((r.visit.group == .sliding) != resident.local) return error.InvalidInkling2Layer;
        // Packed matvecs read the Q8 blocks directly; GEMMs and fallbacks
        // read their BF16 products.
        var restored: Layer = undefined;
        const layer = if (resident.raw_released and (r.matvec == null or !r.use_packed or (r.workspace.rows > 1 and !r.decode_projections))) blk: {
            const source = r.weight_restore orelse return error.InvalidShape;
            restored = try resident.restore(ctx, source.module, text, source.scratch);
            break :blk &restored;
        } else resident;
        if (r.training_adapters != null and (r.replay != null or !r.project_output)) return error.InvalidShape;
        const replay = if (r.replay) |capture| try r.cache_owner.replayBinding(r.visit, capture.end) else null;
        const replay_position = if (r.replay) |capture| capture.position else DeviceBuffer{};
        const position: u32 = if (replay) |binding| @intCast(binding.range.visible_end - 1) else @intCast(r.cache_owner.committedTokens());
        const rows = r.workspace.rows;
        const q_width = @as(u32, text.num_attention_heads) * text.head_dim;
        const kv_width = @as(u32, text.num_key_value_heads) * text.head_dim;
        const query_sources = r.input.q.ptr == r.input.k.ptr and r.input.q.ptr == r.input.v.ptr;
        const output_keys = [_]Temp{ .q, .r, .gate, .sink, .k, .v };
        var projected = r.workspace.slices;
        const fused = rows == 1 and r.matvec != null;
        var skipped: usize = 0;
        if (r.decode_projections) {
            // Multirow GEMM rounds differently from the packed decode matvec.
            // Preserve its accumulation order and scatter the six projections
            // into the causal block layout, including the rollback K/V planes.
            const dense = r.matvec orelse return error.InvalidShape;
            const packed_output = r.workspace.get(.projection);
            const stride = @as(usize, text.hidden_size) * 2;
            for (0..rows) |lane| {
                const offset = lane * stride;
                if (!try dense.tryRunSegmented(ctx, packed_output, .{
                    view(r.input.q, offset, stride), view(r.input.k, offset, stride), view(r.input.v, offset, stride),
                }, layer.packed_input_weights, .{ projectionSize(text, &query_weights), kv_width, kv_width })) return error.InvalidShape;
                var start: usize = 0;
                for (projection_weights, output_keys) |weight, key| {
                    const bytes = @as(usize, projectionWidth(text, weight)) * 2;
                    try view(r.workspace.get(key), lane * bytes, bytes).copyFromDevice(ctx, view(packed_output, start, bytes), bytes);
                    start += bytes;
                }
            }
            skipped = projection_weights.len;
        } else if (fused) {
            const packed_output = r.workspace.get(.projection);
            const segmented = !query_sources and r.use_packed and try r.matvec.?.tryRunSegmented(ctx, packed_output, .{
                r.input.q, r.input.k, r.input.v,
            }, layer.packed_input_weights, .{ projectionSize(text, &query_weights), kv_width, kv_width });
            const keys: []const Weight = if (query_sources or segmented) &projection_weights else &query_weights;
            skipped = keys.len;
            if (!segmented) {
                const output_width = projectionSize(text, keys);
                const weights: WeightSlice = .{
                    .raw = view(layer.packed_projection, 0, @as(usize, output_width) * text.hidden_size * 2),
                    .encoded = layer.packed_input_weights,
                };
                try projectBf16(ctx, blas, r, packed_output, r.input.q, weights, text.hidden_size, output_width);
            }
            var offset: usize = 0;
            for (keys, output_keys[0..keys.len]) |weight, key| {
                const bytes = @as(usize, projectionWidth(text, weight)) * 2;
                projected[@backingInt(key)] = view(packed_output, offset, bytes);
                offset += bytes;
            }
        }
        const inputs = [_]DeviceBuffer{ r.input.q, r.input.q, r.input.q, r.input.q, r.input.k, r.input.v };
        var first_row = projectionSize(text, projection_weights[0..skipped]);
        for (projection_weights[skipped..], output_keys[skipped..], inputs[skipped..]) |weight, key, input| {
            const width = projectionWidth(text, weight);
            try projectBf16(ctx, blas, r, projected[@backingInt(key)], input, .{
                .raw = layer.get(weight),
                .encoded = layer.packed_input_weights,
                .first_row = first_row,
            }, text.hidden_size, width);
            first_row += width;
        }
        if (r.training_adapters) |adapter| {
            for ([_]Temp{ .q, .k, .v }, [_]DeviceBuffer{ r.input.q, r.input.k, r.input.v }, [_]lora.Factors{ adapter.q, adapter.k, adapter.v }, [_]u32{ q_width, kv_width, kv_width }) |key, input, factors, width|
                try adapter.scratch.add(ctx, blas, &self.training_math, rows, text.hidden_size, width, input, projected[@backingInt(key)], factors);
        }
        var query_norm: [2]norm.Request = undefined;
        for ([_]struct { Temp, Temp, Weight, u16, f32 }{
            .{ .q, .q_norm, .q_scale, text.head_dim, text.qk_l2_clip_threshold },
            .{ .r, .r_norm, .r_scale, text.d_rel, text.rel_l2_clip_threshold },
        }, &query_norm) |op, *request| request.* = .{
            .input = projected[@backingInt(op[0])],
            .output = r.workspace.get(op[1]),
            .gamma = layer.get(op[2]),
            .rows = rows,
            .heads = text.num_attention_heads,
            .dim = op[3],
            .position = position,
            .log_floor = if (layer.local) 0 else text.log_scaling_n_floor,
            .log_alpha = text.log_scaling_alpha,
            .clip = op[4],
            .eps = text.rms_norm_eps,
        };
        try self.normalization.runPair(ctx, query_norm[0], query_norm[1], replay_position);
        if (r.visit.group == .full) if (r.cache_owner.matching) |*owner| {
            if (position < owner.plan.prefix) try owner.observe(r.visit.slot, position, rows, r.workspace.get(.q_norm));
        };
        for ([_]struct { Temp, Temp, Weight, Weight, DeviceBuffer, DeviceBuffer, DeviceBuffer, f32 }{
            .{ .k, .k_norm, .k_taps, .k_dynamic, r.input.k, r.old_history.key, r.next_history.key, text.qk_l2_clip_threshold },
            .{ .v, .v_norm, .v_taps, .v_dynamic, r.input.v, r.old_history.value, r.next_history.value, 0 },
        }) |op| {
            const dynamic = if (layer.local) DeviceBuffer{} else r.workspace.get(.dynamic);
            if (!layer.local and r.decode_projections) {
                const channels = @as(usize, text.num_key_value_heads) * text.sconv_kernel_size;
                const stride = @as(usize, text.hidden_size) * 2;
                for (0..rows) |lane| try blas.matmulBf16WeightBf16Out(ctx, view(dynamic, lane * channels * 2, channels * 2), view(op[4], lane * stride, stride), layer.get(op[3]), r.blas_space, 1, text.hidden_size, channels);
            } else if (!layer.local) try blas.matmulBf16WeightBf16Out(ctx, dynamic, op[4], layer.get(op[3]), r.blas_space, rows, text.hidden_size, @as(u32, text.num_key_value_heads) * text.sconv_kernel_size);
            try self.convolution.runHeadNorm(ctx, .{
                .input = projected[@backingInt(op[0])],
                .weight = layer.get(op[2]),
                .history = op[5],
                .dynamic_taps = dynamic,
                .output = r.workspace.get(op[1]),
                .next_history = op[6],
                .rows = rows,
                .channels = kv_width,
                .head_size = text.head_dim,
                .valid_history = @min(3, position),
                .output_scale = if (layer.local) 1.0 / @sqrt(@as(f32, 5.0)) else 1.0 / 3.0,
            }, op[7], text.rms_norm_eps);
        }
        const probe_bias = r.visit.group == .full and r.cache_owner.matching != null and r.cache_owner.matching.?.probesBias(r.visit.slot);
        const fuse_relative = !probe_bias and r.training_capture == null and r.use_native_prefill and replay == null and (layer.local or rows >= 512) and text.rel_extent != 0 and
            text.d_rel == relative.relative_width and
            self.attention.supportsRelativeProjection(ctx, rows, text.num_attention_heads, text.num_key_value_heads);
        if (r.decode_projections) {
            const input_bytes = @as(usize, text.num_attention_heads) * text.d_rel * 2;
            const output_bytes = @as(usize, text.num_attention_heads) * text.rel_extent * 2;
            for (0..rows) |lane| try blas.matmulBf16WeightBf16Out(ctx, view(r.workspace.get(.rel_logits), lane * output_bytes, output_bytes), view(r.workspace.get(.r_norm), lane * input_bytes, input_bytes), layer.get(.relative_basis), r.blas_space, text.num_attention_heads, text.d_rel, text.rel_extent);
        } else if (!fuse_relative)
            try blas.matmulBf16WeightBf16Out(ctx, r.workspace.get(.rel_logits), r.workspace.get(.r_norm), layer.get(.relative_basis), r.blas_space, @as(usize, rows) * text.num_attention_heads, text.d_rel, text.rel_extent);
        if (probe_bias) try r.cache_owner.matching.?.observeBias(r.visit.slot, position, rows, r.workspace.get(.rel_logits), projected[@backingInt(Temp.sink)]);
        const staged: cache.Planes = .{ .key = r.workspace.get(.k_norm), .value = r.workspace.get(.v_norm) };
        const decode_append = rows == 1 and position >= text.sliding_window_size and
            ctx.info.compute_major == 12 and ctx.info.compute_minor == 1;
        const binding = if (replay) |binding| blk: {
            const window = if (layer.local) text.sliding_window_size else 0;
            try self.attention.appendReplay(ctx, binding, replay_position, r.page_ids_device, staged, text.num_key_value_heads, window);
            break :blk binding;
        } else if (decode_append or (rows >= 16 and ctx.info.compute_major >= 8)) blk: {
            break :blk try r.cache_owner.queueWriteWithPages(r.visit, staged, r.page_ids_device, &self.attention);
        } else blk: {
            try r.cache_owner.queueWrite(r.visit, staged);
            break :blk try r.cache_owner.stagedBinding(r.visit);
        };
        if (r.training_attention) |training| {
            if (position != 0 or replay != null or fuse_relative or training.tape.ctx != ctx or training.tape.geometry.query.rows != rows)
                return error.InvalidShape;
            training.tape.geometry.query.window = if (layer.local) text.sliding_window_size else 0;
            try training.module.forward(training.tape, .{
                .query = r.workspace.get(.q_norm),
                .key = staged.key,
                .value = staged.value,
                .relative = r.workspace.get(.rel_logits),
                .sinks = projected[@backingInt(Temp.sink)],
                .gate = projected[@backingInt(Temp.gate)],
            }, if (r.project_output) r.workspace.get(.attention) else r.output);
        } else if (r.decode_projections) {
            // Split-K boundaries depend on the live prefix of each query.
            // Reuse the ordinary decode plan for each row of the staged KV.
            const heads = @as(usize, text.num_attention_heads);
            const q_bytes = @as(usize, q_width) * 2;
            const rel_bytes = heads * text.rel_extent * 2;
            for (0..rows) |lane| {
                try self.attention.run(ctx, .{
                    .geometry = .{
                        .rows = 1,
                        .start = position - binding.position_offset + @as(u32, @intCast(lane)),
                        .q_heads = text.num_attention_heads,
                        .kv_heads = text.num_key_value_heads,
                        .window = if (layer.local) text.sliding_window_size else 0,
                        .relative_extent = text.rel_extent,
                        .score_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(text.head_dim))),
                    },
                    .kv = binding,
                    .device_page_ids = r.page_ids_device,
                    .query = view(r.workspace.get(.q_norm), lane * q_bytes, q_bytes),
                    .relative = view(r.workspace.get(.rel_logits), lane * rel_bytes, rel_bytes),
                    .sinks = view(projected[@backingInt(Temp.sink)], lane * heads * 2, heads * 2),
                    .gate = view(projected[@backingInt(Temp.gate)], lane * q_bytes, q_bytes),
                    .scratch = r.attention_space,
                    .output = view(r.workspace.get(.attention), lane * q_bytes, q_bytes),
                });
            }
        } else try self.attention.run(ctx, .{
            .geometry = .{
                .rows = rows,
                .start = position - binding.position_offset,
                .q_heads = text.num_attention_heads,
                .kv_heads = text.num_key_value_heads,
                .window = if (layer.local) text.sliding_window_size else 0,
                .relative_extent = text.rel_extent,
                .score_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(text.head_dim))),
            },
            .kv = binding,
            .device_page_ids = r.page_ids_device,
            .replay_position = replay_position,
            .use_native_prefill = r.use_native_prefill,
            .query = r.workspace.get(.q_norm),
            .relative = if (fuse_relative) .{} else r.workspace.get(.rel_logits),
            .relative_projection = if (fuse_relative) .{
                .query = r.workspace.get(.r_norm),
                .basis = layer.get(.relative_basis),
            } else null,
            .sinks = projected[@backingInt(Temp.sink)],
            .gate = projected[@backingInt(Temp.gate)],
            .scratch = r.attention_space,
            .output = if (r.project_output) r.workspace.get(.attention) else r.output,
        });
        if (r.project_output) {
            const heads = r.workspace.get(.attention);
            if (r.training_adapters) |adapter| {
                try self.projectTrainingOutput(ctx, blas, text, layer, rows, heads, r.output, r.blas_space, adapter.scratch.base);
                try adapter.scratch.add(ctx, blas, &self.training_math, rows, q_width, text.hidden_size, heads, r.output, adapter.out);
            } else if (r.merged_output_scratch) |scratch| {
                try self.projectTrainingOutput(ctx, blas, text, layer, rows, heads, r.output, r.blas_space, scratch);
            } else if (r.decode_projections) {
                try projectOutputBatch(r.matvec.?, blas, ctx, text, layer, rows, heads, r.output, r.blas_space);
            } else try projectBf16(ctx, blas, r, r.output, heads, .{
                .raw = layer.get(.out),
                .encoded = layer.packed_output_weights,
            }, q_width, text.hidden_size);
        }
        if (r.training_capture) |capture| {
            try capture.record(ctx, .{
                .operands = .{
                    .query = r.workspace.get(.q_norm),
                    .key = staged.key,
                    .value = staged.value,
                    .relative = r.workspace.get(.rel_logits),
                    .sinks = projected[@backingInt(Temp.sink)],
                    .gate = projected[@backingInt(Temp.gate)],
                },
                .output = if (r.project_output) r.workspace.get(.attention) else r.output,
                .query_source = r.input.q,
                .key_source = r.input.k,
                .value_source = r.input.v,
                .query_projection = projected[@backingInt(Temp.q)],
                .key_projection = projected[@backingInt(Temp.k)],
                .value_projection = projected[@backingInt(Temp.v)],
                .relative_projection = projected[@backingInt(Temp.r)],
                .projected_output = if (r.project_output) r.output else .{},
                .relative_normalized = r.workspace.get(.r_norm),
            }, rows, text);
        }
    }
};
