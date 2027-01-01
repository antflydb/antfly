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

//! Full-sequence input VJP for the frozen routed FFN. Recompute packed
//! projections in stable expert order and differentiate the selected
//! router weights while holding the discrete top-k IDs fixed.
const std = @import("std");
const graph = @import("ml").graph.training;
const regions = graph.regions;
const checkpoint = @import("inkling2_checkpoint.zig");
const moe = @import("inkling2_moe_cuda.zig");
const buffer = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Cublas = @import("../ops/cuda/libraries.zig").Cublas;
const Blas = @import("../ops/cuda/cublaslt.zig").CublasLt;
const routed = @import("../ops/cuda/routed_block_scaled_projection.zig");
const Packed = @import("../ops/cuda/block_scaled_projection_training.zig");
const Math = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;
const Buffer = buffer.DeviceBuffer;

const lora = @import("../ops/cuda/linear_lora_f32.zig");

pub const Projection = enum { gate_up, down };
pub const ExpertAdapter = struct {
    layer: *const moe.Layer,
    id: u32,
    projection: Projection,
    rank: u32,
    factors: lora.Factors,
    gradients: lora.ParameterGradients,
    merged: Buffer = .{},
};

const Temp = enum {
    logits,
    d_logits,
    ids,
    weights,
    permutation,
    d_weights,
    expert_inputs,
    expert_upstream,
    gate_up,
    activated,
    projected,
    d_activated,
    d_gate,
    d_expert,
    router_or_gate,
    expanded_down,
    blas,
};
const threads: u32 = 128;

pub const Workspace = struct {
    ctx: *Context,
    text: checkpoint.TextConfig,
    rows: u32,
    routes: u32,
    gate: Packed.Geometry,
    down: Packed.Geometry,
    storage: Buffer,
    temps: std.EnumArray(Temp, Buffer),
    route_host: buffer.HostBuffer,
    order: Buffer,
    inverse: Buffer,
    operations: routed.Module = .{},
    packed_projection: Packed.Module = .{},
    forward_plan: regions.Program(regions.Expert),
    backward_plan: regions.Program(regions.Expert),
    math: Math = .{},
    training_blas: ?*Cublas = null,
    expert_adapter: ?ExpertAdapter = null,
    // Backward route counts identify idle targets without copying activations.
    expert_routes: [256]u32 = @splat(0),
    factor_vjp: lora.MergedBackward = .{},

    pub fn init(ctx: *Context, text: checkpoint.TextConfig, rows: u32, format: routed.Format) !Workspace {
        const topk = text.num_experts_per_tok;
        const experts = text.n_routed_experts;
        if (rows == 0 or experts == 0 or experts > 256 or topk == 0 or topk > @min(8, experts) or
            !std.math.isFinite(text.mlp_gate_softcap) or text.mlp_gate_softcap <= 0 or
            !std.math.isFinite(text.mlp_up_softcap) or text.mlp_up_softcap <= 0) return error.InvalidShape;
        const routes = try std.math.mul(u32, rows, topk);
        if (routes > 65535) return error.InvalidShape;
        const have_hidden = @as(usize, routes) * text.hidden_size;
        const have_intermediate = @as(usize, routes) * text.intermediate_size;
        const logits = @as(usize, rows) * experts * 4;
        const metadata = @as(usize, routes) * 4;
        const gate: Packed.Geometry = .{
            .format = format,
            .experts = experts,
            .in_dim = text.hidden_size,
            .out_dim = @as(u32, text.intermediate_size) * 2,
            .split_pairs = true,
        };
        const down: Packed.Geometry = .{
            .format = format,
            .experts = experts,
            .in_dim = text.intermediate_size,
            .out_dim = text.hidden_size,
        };
        const sizes = std.EnumArray(Temp, usize).init(.{
            .logits = logits,
            .d_logits = logits,
            .ids = metadata,
            .weights = metadata,
            .permutation = 2 * metadata,
            .d_weights = metadata,
            .expert_inputs = have_hidden * 2,
            .expert_upstream = have_hidden * 2,
            .gate_up = have_intermediate * 4,
            .activated = have_intermediate * 2,
            .projected = have_hidden * 2,
            .d_activated = have_intermediate * 4,
            .d_gate = have_intermediate * 4,
            .d_expert = have_hidden * 4,
            // Router weights are widened before dispatch and again after
            // all gate adjoints. No expert reads them between those points.
            .router_or_gate = @max(try gate.expansionBytes(), @as(usize, experts) * text.hidden_size * 4),
            .expanded_down = try down.expansionBytes(),
            .blas = 8 * 1024 * 1024,
        });
        const layout = try buffer.WorkspaceLayout(Temp).init(sizes);
        var storage = try Buffer.alloc(ctx, layout.bytes);
        errdefer storage.free(ctx);
        const temps = try layout.bindNamed(storage);
        // Both permutations are scalar u32 arrays uploaded in a single copy.
        const permutation = temps.get(.permutation);
        return .{
            .ctx = ctx,
            .text = text,
            .rows = rows,
            .routes = routes,
            .gate = gate,
            .down = down,
            .storage = storage,
            .temps = temps,
            .order = try permutation.borrowRange(0, metadata),
            .inverse = try permutation.borrowRange(metadata, metadata),
            .forward_plan = try regions.expert(std.heap.smp_allocator, false),
            .backward_plan = try regions.expert(std.heap.smp_allocator, true),
            .route_host = try buffer.HostBuffer.alloc(ctx, metadata * 3),
        };
    }

    pub fn deinit(self: *Workspace) void {
        self.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        self.math.deinit(self.ctx);
        self.packed_projection.deinit(self.ctx);
        self.operations.deinit(self.ctx);
        self.route_host.free(self.ctx);
        self.factor_vjp.storage.free(self.ctx);
        self.storage.free(self.ctx);
    }

    fn get(self: *const Workspace, temp: Temp) Buffer {
        return self.temps.get(temp);
    }

    /// Selected expert IDs from the last successful call, in token order.
    pub fn selectedExperts(self: *const Workspace) Buffer {
        return self.get(.ids);
    }

    pub fn backwardTrace(self: *const Workspace) [14]struct { name: []const u8, buffer: Buffer } {
        comptime if (!@import("builtin").is_test) @compileError("Expert backward tracing is test-only");
        return .{
            .{ .name = "logits.f32", .buffer = self.get(.logits) },
            .{ .name = "ids.u32", .buffer = self.get(.ids) },
            .{ .name = "weights.f32", .buffer = self.get(.weights) },
            .{ .name = "order.u32", .buffer = self.order },
            .{ .name = "expert_inputs.bf16", .buffer = self.get(.expert_inputs) },
            .{ .name = "expert_upstream.bf16", .buffer = self.get(.expert_upstream) },
            .{ .name = "gate_up.bf16", .buffer = self.get(.gate_up) },
            .{ .name = "activated.bf16", .buffer = self.get(.activated) },
            .{ .name = "projected.bf16", .buffer = self.get(.projected) },
            .{ .name = "d_activated.f32", .buffer = self.get(.d_activated) },
            .{ .name = "d_gate.bf16", .buffer = self.get(.d_gate) },
            .{ .name = "d_expert.f32", .buffer = self.get(.d_expert) },
            .{ .name = "d_weights.f32", .buffer = self.get(.d_weights) },
            .{ .name = "d_logits.f32", .buffer = self.get(.d_logits) },
        };
    }

    fn segment(self: *const Workspace, temp: Temp, start: u32, count: u32, row_bytes: usize) !Buffer {
        return self.get(temp).borrowRange(@as(usize, start) * row_bytes, @as(usize, count) * row_bytes);
    }

    fn sortRoutes(self: *Workspace) ![257]u32 {
        const route_bytes = @as(usize, self.routes) * 4;
        const data: []align(@alignOf(u32)) u8 = @alignCast(self.route_host.bytes());
        try self.get(.ids).copyIndexMetadataToHost(self.ctx, data[0..route_bytes]);
        try self.ctx.synchronize();
        const metadata = std.mem.bytesAsSlice(u32, data);
        const ids = metadata[0..self.routes];
        const order = metadata[self.routes..][0..self.routes];
        const inverse = metadata[2 * self.routes ..][0..self.routes];
        const n = self.text.n_routed_experts;
        const topk = self.text.num_experts_per_tok;
        var starts: [257]u32 = @splat(0);
        try graph.groupRoutes(ids, topk, starts[0 .. @as(usize, n) + 1], order, inverse);
        try self.get(.permutation).copyFromHost(self.ctx, data[route_bytes..][0 .. 2 * route_bytes]);
        return starts;
    }

    fn stageRoutes(self: *Workspace, input: Buffer, upstream: Buffer) !void {
        var ptrs = [_]u64{ self.get(.expert_inputs).ptr, self.get(.expert_upstream).ptr, input.ptr, upstream.ptr, self.order.ptr, self.get(.weights).ptr };
        var width: u32 = self.text.hidden_size;
        var topk: u32 = self.text.num_experts_per_tok;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &width, &topk };
        try self.operations.program.launch(self.ctx, .training_pack, (width - 1) / threads + 1, self.routes, threads, &args);
    }

    fn activate(self: *Workspace, start: u32, count: u32, x: Temp, dy: ?Temp) !Temp {
        var width: u32 = self.text.intermediate_size;
        const source = try self.segment(x, start, count, @as(usize, width) * 4);
        const output = if (dy != null) try self.segment(.d_gate, start, count, @as(usize, width) * 4) else try self.segment(.activated, start, count, @as(usize, width) * 2);
        var ptr = [_]u64{ output.ptr, source.ptr };
        var gate_cap = self.text.mlp_gate_softcap;
        var up_cap = self.text.mlp_up_softcap;
        const blocks = (width - 1) / threads + 1;
        if (dy) |gradient| {
            var upstream = (try self.segment(gradient, start, count, @as(usize, width) * 4)).ptr;
            var args = [_]?*anyopaque{ &ptr[0], &ptr[1], &upstream, &width, &gate_cap, &up_cap };
            const fused_gate = self.training_blas != null;
            try self.operations.program.launch(self.ctx, if (fused_gate) .training_activation_fused_gate_vjp else .training_activation_vjp, blocks, count, threads, &args);
        } else {
            var args = [_]?*anyopaque{ &ptr[0], &ptr[1], &width, &gate_cap, &up_cap };
            try self.operations.program.launch(self.ctx, .training_activation, blocks, count, threads, &args);
        }
        return if (dy == null) .activated else .d_gate;
    }

    fn expand(self: *Workspace, bank: routed.PackedWeights, g: Packed.Geometry, expert: u32, start: u32, count: u32, input: Temp, output: Temp, expansion: Temp, adapter: ?ExpertAdapter) !Packed.Prepared {
        var req = Packed.Request{
            .geometry = g,
            .weight = bank,
            .expert = expert,
            .rows = count,
            .input = try self.segment(input, start, count, @as(usize, g.in_dim) * 2),
            .output = try self.segment(output, start, count, @as(usize, g.out_dim) * 2),
            .expansion = self.get(expansion),
            .workspace = self.get(.blas),
        };
        if (adapter) |active| {
            _ = try buffer.validateRegion(active.merged, try g.expansionBytes(), 4);
            req.expansion = active.merged;
            return .{ .request = req, .direction = .forward };
        }
        return self.packed_projection.expand(self.ctx, req, .forward);
    }

    fn adjoint(self: *Workspace, blas: *Blas, projected: Packed.Expanded, start: u32, upstream: Temp, output: Temp) !void {
        const g = projected.geometry;
        const classic = if (self.training_blas != null) blas.training_classic_bf16 else null;
        try projected.inputGradient(self.ctx, blas, try self.segment(upstream, start, projected.rows, @as(usize, g.out_dim) * 2), try self.segment(output, start, projected.rows, @as(usize, g.in_dim) * 4), classic);
    }

    fn finish(self: *Workspace, blas: *Blas, layer: *const moe.Layer, upstream: Buffer, output: Buffer) !void {
        var hidden: u32 = self.text.hidden_size;
        var experts: u32 = self.text.n_routed_experts;
        var topk: u32 = self.text.num_experts_per_tok;
        var scale = self.text.route_scale;
        var weight_ptr = [_]u64{ self.get(.d_weights).ptr, self.get(.projected).ptr, upstream.ptr, self.order.ptr };
        var weight_args = [_]?*anyopaque{ &weight_ptr[0], &weight_ptr[1], &weight_ptr[2], &weight_ptr[3], &hidden, &topk };
        const reference = self.training_blas;
        // The reference forward selects distinct top-8 routes. Its adjoint
        // publishes the same routing reduction and BF16 expert scatter.
        if (reference != null) {
            const reduction_threads = 512 / std.math.floorPowerOfTwo(u32, @min(self.routes, 16));
            try self.operations.program.launch(self.ctx, .training_weight_vjp_vec4, self.routes, 1, reduction_threads, &weight_args);
        } else {
            try self.operations.program.launch(self.ctx, .training_weight_vjp, self.routes, 1, 32, &weight_args);
        }

        var router_ptr = [_]u64{ self.get(.d_logits).ptr, self.get(.logits).ptr, self.get(.ids).ptr, self.get(.weights).ptr, self.get(.d_weights).ptr };
        var router_args = [_]?*anyopaque{ &router_ptr[0], &router_ptr[1], &router_ptr[2], &router_ptr[3], &router_ptr[4], &experts, &topk, &scale };
        if (reference != null) {
            var args = [_]?*anyopaque{ &router_ptr[0], &router_ptr[1], &router_ptr[2], &router_ptr[4], &experts, &scale };
            try self.operations.program.launch(self.ctx, .training_router_vjp_top8, self.rows, 1, 128, &args);
        } else {
            try self.operations.program.launch(self.ctx, .training_router_vjp, self.rows, 1, threads, &router_args);
        }
        try self.math.convertBf16(self.ctx, self.get(.router_or_gate), layer.router_weight, experts * hidden);
        if (reference) |classic| {
            try classic.matrix(self.ctx.stream, @ptrFromInt(output.ptr), @ptrFromInt(self.get(.d_logits).ptr), @ptrFromInt(self.get(.router_or_gate).ptr), self.rows, experts, hidden, false, false, false);
        } else {
            try blas.matmulAttentionStridedTyped(self.ctx, output, self.get(.d_logits), self.get(.router_or_gate), self.get(.blas), self.rows, hidden, experts, experts, hidden, hidden, 1, 0, 0, 0, false, false, true, 1, .f32);
        }

        var combine_ptr = [_]u64{ output.ptr, self.get(.d_expert).ptr, self.inverse.ptr };
        var combine_args = [_]?*anyopaque{ &combine_ptr[0], &combine_ptr[1], &combine_ptr[2], &hidden, &topk };
        try self.operations.program.launch(self.ctx, if (reference != null) .training_combine_vjp_bf16 else .training_combine_vjp, (hidden - 1) / threads + 1, self.rows, threads, &combine_args);
    }

    pub fn forward(self: *Workspace, blas: *Blas, layer: *const moe.Layer, input: Buffer, output: Buffer) !void {
        try self.replay(blas, layer, input, .{}, output, false);
        var pointers = [4]u64{ output.ptr, self.get(.projected).ptr, self.get(.weights).ptr, self.inverse.ptr };
        var width: u32 = self.text.hidden_size;
        var topk: u32 = self.text.num_experts_per_tok;
        var args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &pointers[3], &width, &topk };
        try self.operations.program.launch(self.ctx, if (self.training_blas != null) .training_combine_four_partials else .training_combine, (width - 1) / threads + 1, self.rows, threads, &args);
    }

    pub fn run(self: *Workspace, blas: *Blas, layer: *const moe.Layer, input: Buffer, upstream: Buffer, output: Buffer) !void {
        if (upstream.ptr == 0) return error.InvalidShape;
        try self.replay(blas, layer, input, upstream, output, true);
        try self.finish(blas, layer, upstream, output);
    }

    // Both expanded banks are borrowed until the graph finishes this
    // group. The next expert can immediately reuse them on the same stream.
    fn factorGradient(self: *Workspace, blas: *Blas, adapter: ExpertAdapter, r: Packed.Request, start: u32, temp: Temp) !void {
        const g = r.geometry;
        const shape = lora.Shape{ .input_width = g.in_dim, .output_width = g.out_dim, .rank = adapter.rank, .rows = r.rows };
        if (self.factor_vjp.storage.ptr == 0) {
            var capacity = shape;
            // The router selects each expert at most once per token.
            capacity.rows = self.rows;
            self.factor_vjp = try lora.MergedBackward.init(self.ctx, capacity);
        }
        if (r.rows > self.rows) return error.InvalidShape;
        const dy = try self.segment(temp, start, r.rows, @as(usize, g.out_dim) * 2);
        try self.factor_vjp.run(self.ctx, blas, &self.math, r.workspace, shape, r.input, dy, adapter.factors, adapter.gradients);
    }

    fn runExpert(self: *Workspace, plan: *const regions.Program(regions.Expert), blas: *Blas, layer: *const moe.Layer, id: u32, start: u32, count: u32) !void {
        var gate_adapter: ?ExpertAdapter = null;
        var down_adapter: ?ExpertAdapter = null;
        if (self.expert_adapter) |active| {
            if (active.layer == layer and active.id == id) switch (active.projection) {
                .gate_up => gate_adapter = active,
                .down => down_adapter = active,
            };
        }
        var gate: Packed.Prepared = undefined;
        var down: Packed.Prepared = undefined;
        for (plan.steps()) |step| switch (step.op) {
            .expand_block_scaled => switch (step.args[0]) {
                .gate_bank => gate = try self.expand(layer.gate_up, self.gate, id, start, count, .expert_inputs, .gate_up, .router_or_gate, gate_adapter),
                .down_bank => down = try self.expand(layer.down, self.down, id, start, count, .activated, .projected, .expanded_down, down_adapter),
                else => return error.InvalidTrainingGraph,
            },
            .project_bf16 => switch (step.args[1]) {
                .gate => try gate.project(self.ctx, blas),
                .down => try down.project(self.ctx, blas),
                else => return error.InvalidTrainingGraph,
            },
            .softcap_gate => _ = try self.activate(start, count, .gate_up, null),
            .softcap_gate_vjp => _ = try self.activate(start, count, .gate_up, .d_activated),
            .project_input_vjp => switch (step.args[1]) {
                .gate => {
                    if (gate_adapter) |active| try self.factorGradient(blas, active, gate.request, start, .d_gate);
                    try self.adjoint(blas, gate.weight(), start, .d_gate, .d_expert);
                },
                .down => {
                    if (down_adapter) |active| try self.factorGradient(blas, active, down.request, start, .expert_upstream);
                    try self.adjoint(blas, down.weight(), start, .expert_upstream, .d_activated);
                },
                else => return error.InvalidTrainingGraph,
            },
            else => return error.InvalidTrainingGraph,
        };
    }

    fn replay(self: *Workspace, blas: *Blas, layer: *const moe.Layer, input: Buffer, upstream: Buffer, output: Buffer, comptime backward: bool) !void {
        if (layer.format == .q8_0 or layer.gate_up.interleaved or layer.down.interleaved) return error.InvalidShape;
        self.gate.format = layer.format;
        self.down.format = layer.format;
        const hidden = self.text.hidden_size;
        const experts = self.text.n_routed_experts;
        const values = @as(usize, self.rows) * hidden;
        try buffer.validateRegions(4, .{ input, upstream, output, self.storage }, .{
            values * 2, if (backward) values * 4 else 0, values * @as(usize, if (backward) 4 else 2), self.storage.len,
        }, .{ 2, 4, if (backward) 4 else 2, 16 }, 2);
        try self.selectTrainingRoutes(blas, layer, input);
        const starts = try self.sortRoutes();
        if (backward) if (self.expert_adapter) |active| {
            if (active.layer == layer) {
                for (0..experts) |i| self.expert_routes[i] += starts[i + 1] - starts[i];
            }
        };
        try self.stageRoutes(input, upstream);
        for (0..experts) |expert| {
            const start = starts[expert];
            const count = starts[expert + 1] - start;
            if (count == 0) continue;
            try self.runExpert(if (backward) &self.backward_plan else &self.forward_plan, blas, layer, @intCast(expert), start, count);
        }
    }

    fn selectTrainingRoutes(self: *Workspace, blas: *Blas, layer: *const moe.Layer, input: Buffer) !void {
        const hidden = self.text.hidden_size;
        const experts = self.text.n_routed_experts;
        const logits = self.get(.logits);
        const ids = self.get(.ids);
        const weights = self.get(.weights);
        if (self.training_blas) |classic| {
            const inputs = try self.get(.d_expert).borrowRange(0, @as(usize, self.rows) * hidden * 4);
            const router = self.get(.router_or_gate);
            var expert_count: u32 = experts;
            var topk: u32 = self.text.num_experts_per_tok;
            if (topk != 8 or experts > 256) return error.InvalidShape;
            try self.math.convertBf16(self.ctx, inputs, input, self.rows * hidden);
            try self.math.convertBf16(self.ctx, router, layer.router_weight, experts * hidden);
            try classic.linear(self.ctx.stream, @ptrFromInt(logits.ptr), @ptrFromInt(inputs.ptr), @ptrFromInt(router.ptr), self.rows, hidden, experts, false);
            try self.operations.program.init(self.ctx);
            var ptrs = [_]u64{ ids.ptr, weights.ptr, logits.ptr, layer.router_bias.ptr };
            var scale = self.text.route_scale;
            var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &expert_count, &topk, &scale };
            return self.operations.program.launch(self.ctx, .training_gather_routes, self.rows, 1, 256, &args);
        }
        try blas.matmulBf16WeightF32Out(self.ctx, logits, input, layer.router_weight, self.get(.blas), self.rows, hidden, experts);
        try self.operations.selectRoutes(self.ctx, .{
            .logits = logits,
            .bias = layer.router_bias,
            .ids = ids,
            .weights = weights,
            .rows = self.rows,
            .experts = experts,
            .topk = self.text.num_experts_per_tok,
            .scale = self.text.route_scale,
        });
    }
};
