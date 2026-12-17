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

//! Full-sequence decoder training tape. Residual references name the original
//! visit result, including versions retained by a cross-pass restore.
const std = @import("std");
const builtin = @import("builtin");
const checkpoint = @import("inkling2_checkpoint.zig");
const attention = @import("inkling2_attention_cuda.zig");
const attn_backward = @import("inkling2_attention_backward_cuda.zig");
const weights = @import("inkling2_attention_weights.zig");
const moe = @import("inkling2_moe_backward_cuda.zig");
const cuda = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Math = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;
const Buffer = cuda.DeviceBuffer;

pub const block_slots = checkpoint.residual_slots;
pub const Bindings = [checkpoint.layer_count]attn_backward.Adapters;
const captured_slots = checkpoint.visit_count + 1;

pub const Visit = struct {
    attention: attention.TrainingCapture,
    ffn_input: Buffer,
    convolved_attention: Buffer,
    residual: Buffer,
};

pub const Temp = enum {
    feature_grad,
    residual_grads,
    blocks,
    mixed_grads,
    ffn_grad,
    attention_grad,
    q_grad,
    k_grad,
    v_grad,
    mix,
    message,
    pair,
    rank,
    gates,
    mix_grad,
    message_grad,
    gate_grads,
    rank_grad,
    rank_extra,
    rank_bf16,
    pair_grad,
    gate_weights,
    blas,
    a_grad,
    b_grad,
};

pub const BackwardStage = enum { ffn_output, ffn_input, attention_stencil, attention_projected, query_source, key_source, value_source, residual };

const ir = @import("ml").graph.training.regions;
const VisitPlans = std.EnumArray(ir.VisitMode, ir.Program(ir.Visit));

pub const Tape = struct {
    programs: VisitPlans,
    controller_separate: ir.Program(ir.Controller),
    controller_grouped: ir.Program(ir.Controller),
    round_residual_updates: bool = false,
    ctx: *Context,
    rows: u32,
    width: u32,
    values: u32,
    forward_storage: Buffer,
    scratch: Buffer,
    regions: std.EnumArray(Temp, Buffer),
    visits: [checkpoint.visit_count]Visit,
    input: Buffer,
    features: Buffer,
    attention_backward: attn_backward.Workspace,
    ffn: moe.Workspace,
    math: Math = .{},
    adapters: *const Bindings,
    plan: checkpoint.TrainingPlan = undefined,
    ready: bool = false,
    backward_replay: if (builtin.is_test) ?struct { stage: BackwardStage, values: Buffer } else void = if (builtin.is_test) null else {},
    backward_trace: if (builtin.is_test) Buffer else void = if (builtin.is_test) .{} else {},

    pub fn init(ctx: *Context, text: checkpoint.TextConfig, rows: u32, rank: u32, adapters: *const Bindings) !Tape {
        if (rows == 0 or rows > attention.max_relative_rows or rank == 0) return error.InvalidInkling2TrainingLength;
        var attn = try attn_backward.Workspace.init(ctx, text, rows, rank);
        errdefer attn.deinit();
        attn.tape.bf16_probability_context = rows <= @import("../ops/cuda/causal_relative_gqa_training.zig").max_single_tile_keys;
        var ffn = try moe.Workspace.init(ctx, text, rows, .nvfp4);
        errdefer ffn.deinit();
        const layout = attn.tape.layout;
        const values = try std.math.mul(u32, rows, text.hidden_size);
        const b = @as(usize, values) * 2;
        const q = layout.query_values * 2;
        const k = layout.key_values * 2;
        const s = layout.row_heads * 2;
        const raw_r = layout.row_heads * text.d_rel * 2;
        const per_visit = 4 * q + 4 * k + s + 2 * raw_r + 6 * b;
        var forward = try Buffer.alloc(ctx, checkpoint.visit_count * per_visit + 2 * b);
        errdefer forward.free(ctx);
        var offset: usize = 0;
        const initial = try take(forward, &offset, b);
        const features = try take(forward, &offset, b);
        var visits: [checkpoint.visit_count]Visit = undefined;
        for (&visits) |*visit| {
            visit.* = .{
                .attention = .{
                    .operands = .{
                        .query = try take(forward, &offset, q),
                        .key = try take(forward, &offset, k),
                        .value = try take(forward, &offset, k),
                        .relative = .{},
                        .sinks = try take(forward, &offset, s),
                        .gate = try take(forward, &offset, q),
                    },
                    .output = try take(forward, &offset, q),
                    .query_source = try take(forward, &offset, b),
                    .key_source = try take(forward, &offset, b),
                    .value_source = try take(forward, &offset, b),
                    .query_projection = try take(forward, &offset, q),
                    .key_projection = try take(forward, &offset, k),
                    .value_projection = try take(forward, &offset, k),
                    .relative_projection = try take(forward, &offset, raw_r),
                    .relative_normalized = try take(forward, &offset, raw_r),
                },
                .ffn_input = try take(forward, &offset, b),
                .convolved_attention = try take(forward, &offset, b),
                .residual = try take(forward, &offset, b),
            };
        }
        std.debug.assert(offset == forward.len);
        const f = b * 2;
        const controller = @as(usize, rows) * text.loop_config.gate_rank * 4;
        const adapter = @max(@as(usize, text.hidden_size), weights.projectionWidth(text, .q)) * rank * 4;
        const sizes = std.EnumArray(Temp, usize).init(.{
            .feature_grad = f,
            .residual_grads = f * captured_slots,
            .blocks = b * block_slots,
            .mixed_grads = f * block_slots,
            .ffn_grad = f,
            .attention_grad = f,
            .q_grad = f,
            .k_grad = f,
            .v_grad = f,
            .mix = f,
            .message = f,
            .pair = f,
            .rank = controller / 2,
            .gates = f * 2,
            .mix_grad = f,
            .message_grad = f,
            .gate_grads = f * 2,
            .rank_grad = controller,
            .rank_extra = controller,
            .rank_bf16 = controller / 2,
            .pair_grad = f * 2,
            .gate_weights = @as(usize, text.hidden_size) * text.loop_config.gate_rank * 4,
            .blas = 8 * 1024 * 1024,
            .a_grad = adapter * weights.lora_projection_weights.len,
            .b_grad = adapter * weights.lora_projection_weights.len,
        });
        const plan = try cuda.WorkspaceLayout(Temp).init(sizes);
        var scratch = try Buffer.alloc(ctx, plan.bytes);
        errdefer scratch.free(ctx);
        var programs = VisitPlans.initUndefined();
        for (std.meta.tags(ir.VisitMode)) |mode| programs.set(mode, try ir.routedVisit(std.heap.smp_allocator, mode));
        const regions = try plan.bindNamed(scratch);
        return .{
            .ctx = ctx,
            .rows = rows,
            .width = text.hidden_size,
            .values = values,
            .forward_storage = forward,
            .scratch = scratch,
            .regions = regions,
            .programs = programs,
            .controller_separate = try ir.controller(std.heap.smp_allocator, .separate),
            .controller_grouped = try ir.controller(std.heap.smp_allocator, .grouped),
            .visits = visits,
            .input = initial,
            .features = features,
            .attention_backward = attn,
            .ffn = ffn,
            .adapters = adapters,
        };
    }

    pub fn deinit(self: *Tape) void {
        self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        self.math.deinit(self.ctx);
        self.ffn.deinit();
        self.attention_backward.deinit();
        self.scratch.free(self.ctx);
        self.forward_storage.free(self.ctx);
    }

    pub fn get(self: *const Tape, id: Temp) Buffer {
        return self.regions.get(id);
    }

    pub fn residualValue(self: *const Tape, index: usize) Buffer {
        return if (index == 0) self.input else self.visits[index - 1].residual;
    }

    pub fn residualGradient(self: *const Tape, index: usize) !Buffer {
        const bytes = @as(usize, self.values) * 4;
        return self.get(.residual_grads).borrowRange(index * bytes, bytes);
    }

    pub fn backwardTraceSlice(self: *const Tape, visit: usize, stage: BackwardStage) !Buffer {
        const bytes = @as(usize, self.values) * 4;
        const index = visit * @typeInfo(BackwardStage).@"enum".field_names.len + @backingInt(stage);
        return self.backward_trace.borrowRange(index * bytes, bytes);
    }

    pub fn traceBackward(self: *const Tape, visit: usize, stage: BackwardStage, value: Buffer) !void {
        if (comptime builtin.is_test) {
            if (self.backward_trace.ptr == 0) return;
            const destination = try self.backwardTraceSlice(visit, stage);
            try destination.copyFromDevice(self.ctx, value, destination.len);
            if (self.backward_replay) |replay| if (replay.stage == stage) {
                const seed = try replay.values.borrowRange(visit * destination.len, destination.len);
                try value.copyFromDevice(self.ctx, seed, destination.len);
            };
        }
    }

    pub fn gatherStack(self: *const Tape, sources: []const usize) !Buffer {
        const bytes = @as(usize, self.values) * 2;
        const target = self.get(.blocks);
        for (sources, 0..) |source, index| {
            const dest = try target.borrowRange(index * bytes, bytes);
            try dest.copyFromDevice(self.ctx, self.residualValue(source), bytes);
        }
        return target;
    }

    pub fn addResidualGradient(self: *Tape, index: usize, gradient: Buffer) !void {
        // The embedding is frozen and has no trainable ancestors.
        if (index == 0) return;
        const dest = try self.residualGradient(index);
        try self.math.accumulateF32(self.ctx, dest, gradient, self.values);
        if (self.round_residual_updates) try self.math.roundF32ThroughBf16(self.ctx, dest, dest, self.values);
    }

    pub fn pendingAdapters(self: *Tape, layer: usize, accumulate: bool) !attn_backward.Adapters {
        var adapters = self.adapters[layer];
        if (!accumulate) return adapters;
        const width = self.get(.a_grad).len / adapters.len;
        for (&adapters, 0..) |*adapter, i| {
            adapter.gradients = .{
                .a = try self.get(.a_grad).borrowRange(i * width, adapter.gradients.a.len),
                .b = try self.get(.b_grad).borrowRange(i * width, adapter.gradients.b.len),
            };
        }
        return adapters;
    }

    pub fn addAdapterGradients(self: *Tape, layer: usize, partials: attn_backward.Adapters) !void {
        for (self.adapters[layer], partials) |total, partial| {
            try self.math.accumulateF32(self.ctx, total.gradients.a, partial.gradients.a, @intCast(total.gradients.a.len / 4));
            try self.math.accumulateF32(self.ctx, total.gradients.b, partial.gradients.b, @intCast(total.gradients.b.len / 4));
        }
    }
};

fn take(allocation: Buffer, offset: *usize, bytes: usize) !Buffer {
    const result = try allocation.borrowRange(offset.*, bytes);
    offset.* += bytes;
    return result;
}
