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

//! Reverse a full captured attention visit from its projected output to the
//! three controller inputs. LoRA partials remain separate until loop visits
//! sharing a stored layer have all contributed.
const std = @import("std");
const attention = @import("inkling2_attention_cuda.zig");
const checkpoint = @import("inkling2_checkpoint.zig");
const weights = @import("inkling2_attention_weights.zig");
const cuda = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Blas = @import("../ops/cuda/cublaslt.zig").CublasLt;
const Gqa = @import("../ops/cuda/causal_relative_gqa_training.zig");
const Norm = @import("../ops/cuda/head_norm_bf16.zig").Module;
const Convolution = @import("../ops/cuda/causal_depthwise4_bf16.zig").Module;
const Math = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;
const lora = @import("../ops/cuda/linear_lora_f32.zig");
const Buffer = cuda.DeviceBuffer;

pub const Adapter = struct {
    a: Buffer,
    b: Buffer,
    gradients: lora.ParameterGradients,
    /// Effective BF16 weight already includes both adapter factors.
    merged: ?Buffer = null,

    fn factors(self: Adapter) lora.Factors {
        return .{ .a = self.a, .b = self.b };
    }
};

pub const Adapters = [weights.lora_projection_weights.len]Adapter;

pub const Request = struct {
    capture: attention.TrainingCapture,
    upstream: Buffer,
    /// Q, K, V and O in checkpoint target order. They describe the factors
    /// used to produce the capture. Frozen-decoder captures require zero B.
    adapters: Adapters,
    /// The caller combines these three F32 results if the controller inputs
    /// alias in forward. Distinct planes also cover looped controller inputs.
    inputs: attention.Input,
    publish_inputs: bool = false,
    shared_bf16_input: bool = false,
    publish_static_stencil: bool = false,
    publish_dynamic_stencil: bool = false,
};

const Temp = enum {
    replay_output,
    d_attention,
    dq,
    dk,
    dv,
    d_relative,
    d_sinks,
    d_gate,
    d_projection,
    d_aux,
    d_input,
    adapter_input,
    auxiliary_bf16,
    rounded,
    x,
    z,
    dz,
    convolved,
    history,
    taps,
    d_taps,
    blas,
};

pub const ProjectionOperands = struct {
    upstream: Buffer,
    features: Buffer,
    rank_gradient: Buffer,
    gradients: lora.ParameterGradients,
};

pub const ProjectionTrace = struct {
    sink: *anyopaque,
    write: *const fn (*anyopaque, *Context, usize, weights.Weight, ProjectionOperands) anyerror!void,
    visit: usize = 0,
};

pub const Workspace = struct {
    projection_trace: if (@import("builtin").is_test) ?ProjectionTrace else void = if (@import("builtin").is_test) null else {},
    reference_arithmetic: bool = false,
    ctx: *Context,
    text: checkpoint.TextConfig,
    rows: u32,
    rank: u32,
    tape: Gqa.Tape,
    gqa: Gqa.Module = .{},
    norm: Norm = .{},
    convolution: Convolution = .{},
    math: Math = .{},
    storage: Buffer,
    temps: std.EnumArray(Temp, Buffer),

    pub fn init(ctx: *Context, text: checkpoint.TextConfig, rows: u32, rank: u32) !Workspace {
        if (rank == 0 or text.head_dim != Gqa.head_dim) return error.InvalidShape;
        var tape = try Gqa.Tape.init(ctx, .{
            .query = .{
                .rows = rows,
                .start = 0,
                .q_heads = text.num_attention_heads,
                .kv_heads = text.num_key_value_heads,
                .relative_extent = text.rel_extent,
                .score_scale = 1.0 / @sqrt(@as(f32, @floatFromInt(text.head_dim))),
            },
            .key_start = 0,
            .keys = rows,
        });
        errdefer tape.deinit();
        const g = tape.layout;
        const h = @as(usize, rows) * text.hidden_size;
        const max_values = @max(h, @max(g.query_values, g.key_values));
        const taps = @as(usize, rows) * text.num_key_value_heads * text.sconv_kernel_size;
        const sizes = std.EnumArray(Temp, usize).init(.{
            .replay_output = g.query_values * 2,
            .d_attention = g.query_values * 4,
            .dq = g.query_values * 4,
            .dk = g.key_values * 4,
            .dv = g.key_values * 4,
            .d_relative = g.relative_values * 4,
            .d_sinks = g.row_heads * 4,
            .d_gate = g.query_values * 4,
            .d_projection = max_values * 4,
            .d_aux = max_values * 4,
            .d_input = h * 4,
            .adapter_input = max_values * 4,
            .auxiliary_bf16 = max_values * 2,
            .rounded = @max(g.relative_values, @max(max_values, taps)) * 2,
            .x = max_values * 4,
            .z = @as(usize, rows) * rank * 4,
            .dz = @as(usize, rows) * rank * 4,
            .convolved = g.key_values * 2,
            .history = 3 * @as(usize, weights.projectionWidth(text, .k)) * 2,
            .taps = taps * 2,
            .d_taps = taps * 4,
            .blas = 8 * 1024 * 1024,
        });
        var offsets: std.EnumArray(Temp, usize) = undefined;
        var bytes: usize = 0;
        for (std.enums.values(Temp)) |temp| {
            bytes = std.mem.alignForward(usize, bytes, 256);
            offsets.set(temp, bytes);
            bytes = try std.math.add(usize, bytes, sizes.get(temp));
        }
        var storage = try Buffer.alloc(ctx, bytes);
        errdefer storage.free(ctx);
        var temps: std.EnumArray(Temp, Buffer) = undefined;
        for (std.enums.values(Temp)) |temp|
            temps.set(temp, try storage.borrowRange(offsets.get(temp), sizes.get(temp)));
        return .{ .ctx = ctx, .text = text, .rows = rows, .rank = rank, .tape = tape, .storage = storage, .temps = temps };
    }

    pub fn deinit(self: *Workspace) void {
        self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        self.math.deinit(self.ctx);
        self.convolution.deinit(self.ctx);
        self.norm.deinit(self.ctx);
        self.gqa.deinit(self.ctx);
        self.tape.deinit();
        self.storage.free(self.ctx);
    }

    pub fn get(self: *const Workspace, temp: Temp) Buffer {
        return self.temps.get(temp);
    }

    pub fn forwardAdapters(self: *const Workspace, adapters: Adapters) attention.TrainingAdapters {
        return .{
            .q = adapters[0].factors(),
            .k = adapters[1].factors(),
            .v = adapters[2].factors(),
            .out = adapters[3].factors(),
            .scratch = .{
                .rank = self.rank,
                .input = self.get(.x),
                .rank_values = self.get(.z),
                .base = self.get(.d_projection),
                .residual = self.get(.adapter_input),
                .blas = self.get(.blas),
            },
        };
    }

    fn values(self: *const Workspace, width: u32) u32 {
        // The released configuration and the GQA row limit bound all widths.
        return self.rows * width;
    }

    fn frozenLinear(self: *Workspace, blas: *Blas, dx: Buffer, dy: Buffer, weight: Buffer, rows: u32, in_dim: u32, out_dim: u32) !void {
        // Round the adjoint at the frozen BF16 contraction boundary. Low-rank
        // computations and accumulation still use the original F32 adjoint.
        try self.math.convertF32(self.ctx, self.get(.rounded), dy, try std.math.mul(u32, rows, out_dim));
        if (self.reference_arithmetic) if (blas.training_classic_bf16) |schedule| {
            return schedule.blas.linearBf16(self.ctx.stream, @ptrFromInt(dx.ptr), @ptrFromInt(self.get(.rounded).ptr), @ptrFromInt(weight.ptr), rows, out_dim, in_dim, schedule.arithmetic, @ptrFromInt(schedule.workspace.ptr), schedule.workspace.len, self.ctx.info.compute_major, .{ .weight_layout = .column_major, .output_type = .f32 });
        };
        _ = try blas.matmulBf16WeightInputGradientF32OutWithTuning(self.ctx, dx, self.get(.rounded), weight, self.get(.blas), rows, in_dim, out_dim, .{});
    }

    fn auxiliaryLinear(self: *Workspace, blas: *Blas, dx: Buffer, dy: Buffer, weight: Buffer, rows: u32, in_dim: u32, out_dim: u32) !void {
        if (self.reference_arithmetic) {
            if (blas.training_classic_bf16) |schedule| {
                const rounded = self.get(.rounded);
                const result = self.get(.auxiliary_bf16);
                try self.math.convertF32(self.ctx, rounded, dy, rows * out_dim);
                try schedule.blas.linearBf16(self.ctx.stream, @ptrFromInt(result.ptr), @ptrFromInt(rounded.ptr), @ptrFromInt(weight.ptr), rows, out_dim, in_dim, schedule.arithmetic, @ptrFromInt(schedule.workspace.ptr), schedule.workspace.len, self.ctx.info.compute_major, .{ .weight_layout = .column_major, .output_type = .bf16 });
                return self.math.convertBf16(self.ctx, dx, result, rows * in_dim);
            }
        }
        return self.frozenLinear(blas, dx, dy, weight, rows, in_dim, out_dim);
    }

    const Projection = struct {
        in_dim: u32,
        out_dim: u32,
        weight: Buffer,
        source: Buffer,
        upstream: Buffer,
        output: Buffer,
        adapter: Adapter,
    };

    fn projectionVjp(self: *Workspace, blas: *Blas, comptime kind: weights.Weight, p: Projection) !void {
        const n = self.values(p.in_dim);
        // Q/K/V/O adapter outputs are published in BF16. Both the frozen
        // projection and the F32 LoRA VJP consume the published cotangent.
        const upstream = if (self.tape.tiled_bf16_probability_context) adjoint: {
            const rounded = self.get(.d_aux);
            try self.math.roundF32ThroughBf16(self.ctx, rounded, p.upstream, self.values(p.out_dim));
            break :adjoint rounded;
        } else p.upstream;
        try self.math.convertBf16(self.ctx, self.get(.x), p.source, n);
        try blas.matmulF32WeightF32OutWithWorkspace(self.ctx, self.get(.z), self.get(.x), p.adapter.a, self.get(.blas), self.rows, p.in_dim, self.rank);
        try lora.backward(self.ctx, blas, .{
            .shape = .{ .rows = self.rows, .input_width = p.in_dim, .output_width = p.out_dim, .rank = self.rank },
            .state = .{ .input = self.get(.x), .rank_values = self.get(.z), .a = p.adapter.a, .b = p.adapter.b },
            .upstream = upstream,
            .rank_gradient = self.get(.dz),
            .workspace = self.get(.blas),
            .weights = p.adapter.gradients,
            .input = if (p.adapter.merged == null) self.get(.adapter_input) else .{},
        });
        if (comptime @import("builtin").is_test) {
            if (self.projection_trace) |trace| {
                const rank_bytes = @as(usize, self.values(self.rank)) * @sizeOf(f32);
                try trace.write(trace.sink, self.ctx, trace.visit, kind, .{
                    .upstream = try upstream.borrowRange(0, @as(usize, self.values(p.out_dim)) * @sizeOf(f32)),
                    .features = try self.get(.z).borrowRange(0, rank_bytes),
                    .rank_gradient = try self.get(.dz).borrowRange(0, rank_bytes),
                    .gradients = p.adapter.gradients,
                });
            }
        }
        try self.frozenLinear(blas, p.output, upstream, p.adapter.merged orelse p.weight, self.rows, p.in_dim, p.out_dim);
        if (p.adapter.merged == null) try self.math.accumulateF32(self.ctx, p.output, self.get(.adapter_input), n);
    }

    fn normalizedVjp(self: *Workspace, layer: *const attention.Layer, raw: Buffer, upstream: Buffer, comptime key: weights.Weight) !void {
        const text = self.text;
        const relative = key == .r;
        try self.norm.inputVjp(self.ctx, .{
            .input = raw,
            .output = self.get(.d_projection),
            .gamma = layer.get(if (relative) .r_scale else .q_scale),
            .rows = self.rows,
            .heads = text.num_attention_heads,
            .dim = if (relative) text.d_rel else text.head_dim,
            .position = 0,
            .log_floor = if (layer.local) 0 else text.log_scaling_n_floor,
            .log_alpha = text.log_scaling_alpha,
            .clip = if (relative) text.rel_l2_clip_threshold else text.qk_l2_clip_threshold,
            .eps = text.rms_norm_eps,
        }, upstream);
    }

    const KeyValue = struct {
        raw: Buffer,
        upstream: Buffer,
        source: Buffer,
        output: Buffer,
        adapter: Adapter,
        publish_input: bool = false,
        publish_static_stencil: bool = false,
        publish_dynamic_stencil: bool = false,
    };

    fn keyValueVjp(self: *Workspace, blas: *Blas, layer: *const attention.Layer, comptime key: weights.Weight, r: KeyValue) !void {
        const text = self.text;
        const width = weights.projectionWidth(text, key);
        const dynamic_key: weights.Weight = if (key == .k) .k_dynamic else .v_dynamic;
        const taps = if (layer.local) Buffer{} else self.get(.taps);
        const tap_width: u32 = @as(u32, text.num_key_value_heads) * text.sconv_kernel_size;
        if (!layer.local) try blas.matmulBf16WeightBf16Out(self.ctx, taps, r.source, layer.get(dynamic_key), self.get(.blas), self.rows, text.hidden_size, tap_width);
        const stencil: @import("../ops/cuda/causal_depthwise4_bf16.zig").Request = .{
            .input = r.raw,
            .weight = layer.get(if (key == .k) .k_taps else .v_taps),
            .history = .{},
            .dynamic_taps = taps,
            .output = self.get(.convolved),
            .next_history = self.get(.history),
            .rows = self.rows,
            .channels = width,
            .head_size = text.head_dim,
            .valid_history = 0,
            .output_scale = if (layer.local) 1.0 / @sqrt(@as(f32, 5.0)) else 1.0 / 3.0,
        };
        // Recompute the same BF16 publication before differentiating clip/RMS.
        self.convolution.reference_arithmetic = self.reference_arithmetic;
        try self.convolution.run(self.ctx, stencil);
        try self.norm.inputVjp(self.ctx, .{
            .input = stencil.output,
            .output = self.get(.d_aux),
            .rows = self.rows,
            .heads = text.num_key_value_heads,
            .dim = text.head_dim,
            .position = 0,
            .clip = if (key == .k) text.qk_l2_clip_threshold else 0,
            .eps = text.rms_norm_eps,
        }, r.upstream);
        const conv_upstream = self.get(.d_aux);
        const d_projection = self.get(.d_projection);
        if (layer.local and r.publish_static_stencil) {
            try self.convolution.staticInputVjp(self.ctx, self.rows, width, stencil.output_scale, stencil.weight, conv_upstream, d_projection, true);
        } else {
            const published_dynamic = !layer.local and r.publish_dynamic_stencil;
            if (published_dynamic) try self.math.roundF32ThroughBf16(self.ctx, conv_upstream, conv_upstream, self.values(width));
            try self.convolution.inputVjp(self.ctx, stencil, conv_upstream, d_projection, if (layer.local) .{} else self.get(.d_taps), published_dynamic);
        }
        try self.projectionVjp(blas, key, .{
            .in_dim = text.hidden_size,
            .out_dim = width,
            .weight = layer.get(key),
            .source = r.source,
            .upstream = self.get(.d_projection),
            .output = r.output,
            .adapter = r.adapter,
        });
        if (r.publish_input) try self.publishSource(r.output);
        if (!layer.local) try self.addFrozen(blas, r.output, self.get(.d_taps), layer.get(dynamic_key), tap_width, r.publish_input);
    }

    fn publishSource(self: *Workspace, value: Buffer) !void {
        try self.math.roundF32ThroughBf16(self.ctx, value, value, self.values(self.text.hidden_size));
    }

    fn addSource(self: *Workspace, output: Buffer, partial: Buffer, publish: bool) !void {
        if (publish) try self.publishSource(partial);
        try self.math.accumulateF32(self.ctx, output, partial, self.values(self.text.hidden_size));
        if (publish) try self.publishSource(output);
    }

    fn addFrozen(self: *Workspace, blas: *Blas, output: Buffer, upstream: Buffer, weight: Buffer, width: u32, publish: bool) !void {
        const partial = self.get(.d_input);
        try self.auxiliaryLinear(blas, partial, upstream, weight, self.rows, self.text.hidden_size, width);
        try self.addSource(output, partial, publish);
    }

    pub fn run(self: *Workspace, blas: *Blas, layer: *const attention.Layer, r: Request) !void {
        const text = self.text;
        const c = r.capture;
        const q_width = weights.projectionWidth(text, .q);
        const h = @as(usize, self.values(text.hidden_size)) * 2;
        try cuda.validateRegions(7, .{ r.upstream, c.query_source, c.key_source, c.value_source, r.inputs.q, r.inputs.k, r.inputs.v }, .{
            h * 2, h, h, h, h * 2, h * 2, h * 2,
        }, .{ 4, 2, 2, 2, 4, 4, 4 }, 4);

        try self.projectionVjp(blas, .out, .{
            .in_dim = q_width,
            .out_dim = text.hidden_size,
            .weight = layer.get(.out),
            .source = c.output,
            .upstream = r.upstream,
            .output = self.get(.d_attention),
            .adapter = r.adapters[3],
        });
        self.tape.geometry.query.window = if (layer.local) text.sliding_window_size else 0;
        var operands = c.operands;
        if (operands.relative.ptr == 0) {
            const rows: usize = @as(usize, self.rows) * text.num_attention_heads;
            operands.relative = self.get(.rounded);
            try blas.matmulBf16WeightBf16Out(self.ctx, operands.relative, c.relative_normalized, layer.get(.relative_basis), self.get(.blas), rows, text.d_rel, text.rel_extent);
        }
        try self.gqa.forward(&self.tape, operands, self.get(.replay_output));
        if (self.reference_arithmetic) {
            const gradient = self.get(.d_attention);
            try self.math.roundF32ThroughBf16(self.ctx, gradient, gradient, self.values(q_width));
        }
        try self.gqa.backwardContractions(&self.tape, self.get(.d_attention), .{
            .query = self.get(.dq),
            .key = self.get(.dk),
            .value = self.get(.dv),
            .relative = self.get(.d_relative),
            .sinks = self.get(.d_sinks),
            .gate = self.get(.d_gate),
        });

        const d_query = if (r.publish_inputs) try self.get(.d_attention).borrowRange(0, h * 2) else r.inputs.q;
        try self.normalizedVjp(layer, c.query_projection, self.get(.dq), .q);
        try self.projectionVjp(blas, .q, .{
            .in_dim = text.hidden_size,
            .out_dim = q_width,
            .weight = layer.get(.q),
            .source = c.query_source,
            .upstream = self.get(.d_projection),
            .output = d_query,
            .adapter = r.adapters[0],
        });
        if (r.publish_inputs) {
            try self.auxiliaryLinear(blas, r.inputs.q, self.get(.d_gate), layer.get(.gate), self.rows, text.hidden_size, q_width);
            try self.publishSource(r.inputs.q);
            try self.addFrozen(blas, r.inputs.q, self.get(.d_sinks), layer.get(.sink), text.num_attention_heads, true);
        }
        const relative_rows = self.rows * text.num_attention_heads;
        try self.auxiliaryLinear(blas, self.get(.d_aux), self.get(.d_relative), layer.get(.relative_basis), relative_rows, text.d_rel, text.rel_extent);
        if (self.reference_arithmetic) try self.math.roundF32ThroughBf16(self.ctx, self.get(.d_aux), self.get(.d_aux), relative_rows * text.d_rel);
        try self.normalizedVjp(layer, c.relative_projection, self.get(.d_aux), .r);
        try self.addFrozen(blas, r.inputs.q, self.get(.d_projection), layer.get(.r), weights.projectionWidth(text, .r), r.publish_inputs);
        if (!r.publish_inputs) {
            try self.addFrozen(blas, r.inputs.q, self.get(.d_sinks), layer.get(.sink), text.num_attention_heads, false);
            try self.addFrozen(blas, r.inputs.q, self.get(.d_gate), layer.get(.gate), q_width, false);
        }

        try self.keyValueVjp(blas, layer, .k, .{
            .raw = c.key_projection,
            .upstream = self.get(.dk),
            .source = c.key_source,
            .output = r.inputs.k,
            .adapter = r.adapters[1],
            .publish_input = r.publish_inputs,
            .publish_static_stencil = r.publish_static_stencil,
            .publish_dynamic_stencil = r.publish_dynamic_stencil,
        });
        try self.keyValueVjp(blas, layer, .v, .{
            .raw = c.value_projection,
            .upstream = self.get(.dv),
            .source = c.value_source,
            .output = r.inputs.v,
            .adapter = r.adapters[2],
            .publish_input = r.publish_inputs,
            .publish_static_stencil = r.publish_static_stencil,
            .publish_dynamic_stencil = r.publish_dynamic_stencil,
        });
        if (r.publish_inputs) {
            if (r.shared_bf16_input) {
                try self.addSource(r.inputs.q, r.inputs.v, true);
                try self.addSource(r.inputs.q, r.inputs.k, true);
            }
            try self.addSource(r.inputs.q, d_query, true);
        }
    }
};
