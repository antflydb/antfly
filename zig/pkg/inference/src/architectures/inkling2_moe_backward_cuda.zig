// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Full-sequence input VJP for the frozen routed FFN. Recompute packed
//! projections in stable expert order and differentiate the selected
//! router weights while holding the discrete top-k IDs fixed.
const std = @import("std");
const checkpoint = @import("inkling2_checkpoint.zig");
const moe = @import("inkling2_moe_cuda.zig");
const buffer = @import("../ops/cuda/buffer.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const Blas = @import("../ops/cuda/cublaslt.zig").CublasLt;
const routed = @import("../ops/cuda/routed_block_scaled_projection.zig");
const Packed = @import("../ops/cuda/block_scaled_projection_training.zig");
const Math = @import("../ops/cuda/softcapped_cross_entropy.zig").Module;
const Buffer = buffer.DeviceBuffer;

const Temp = enum {
    logits,
    d_logits,
    router_f32,
    ids,
    weights,
    order,
    inverse,
    d_weights,
    expert_inputs,
    expert_upstream,
    gate_up,
    activated,
    projected,
    d_activated,
    d_gate,
    d_expert,
    expanded_gate,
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
    operations: routed.Module = .{},
    packed_projection: Packed.Module = .{},
    math: Math = .{},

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
            .router_f32 = @as(usize, experts) * text.hidden_size * 4,
            .ids = metadata,
            .weights = metadata,
            .order = metadata,
            .inverse = metadata,
            .d_weights = metadata,
            .expert_inputs = have_hidden * 2,
            .expert_upstream = have_hidden * 2,
            .gate_up = have_intermediate * 4,
            .activated = have_intermediate * 2,
            .projected = have_hidden * 2,
            .d_activated = have_intermediate * 4,
            .d_gate = have_intermediate * 4,
            .d_expert = have_hidden * 4,
            .expanded_gate = try gate.expansionBytes(),
            .expanded_down = try down.expansionBytes(),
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
        return .{
            .ctx = ctx,
            .text = text,
            .rows = rows,
            .routes = routes,
            .gate = gate,
            .down = down,
            .storage = storage,
            .temps = temps,
            .route_host = try buffer.HostBuffer.alloc(ctx, metadata * 3),
        };
    }

    pub fn deinit(self: *Workspace) void {
        self.ctx.synchronize() catch {};
        self.math.deinit(self.ctx);
        self.packed_projection.deinit(self.ctx);
        self.operations.deinit(self.ctx);
        self.route_host.free(self.ctx);
        self.storage.free(self.ctx);
    }

    fn get(self: *const Workspace, temp: Temp) Buffer {
        return self.temps.get(temp);
    }

    /// Selected expert IDs from the last successful call, in token order.
    pub fn selectedExperts(self: *const Workspace) Buffer {
        return self.get(.ids);
    }

    fn segment(self: *const Workspace, temp: Temp, start: u32, count: u32, row_bytes: usize) !Buffer {
        return self.get(temp).borrowRange(@as(usize, start) * row_bytes, @as(usize, count) * row_bytes);
    }

    fn sortRoutes(self: *Workspace) ![257]u32 {
        const route_bytes = @as(usize, self.routes) * 4;
        const data: []align(@alignOf(u32)) u8 = @alignCast(self.route_host.bytes());
        try self.get(.ids).copyIndexMetadataToHost(self.ctx, data[0..route_bytes]);
        try self.ctx.synchronize();
        const ids = std.mem.bytesAsSlice(u32, data[0..route_bytes]);
        const order = std.mem.bytesAsSlice(u32, data[route_bytes..][0..route_bytes]);
        const inverse = std.mem.bytesAsSlice(u32, data[2 * route_bytes ..][0..route_bytes]);
        const n = self.text.n_routed_experts;
        const topk = self.text.num_experts_per_tok;
        var starts: [257]u32 = @splat(0);
        var row: usize = 0;
        while (row < ids.len) : (row += topk) {
            const selected = ids[row..][0..topk];
            for (selected, 0..) |expert, i| {
                if (expert >= n or std.mem.indexOfScalar(u32, selected[0..i], expert) != null) return error.InvalidTrainingRoute;
                starts[expert + 1] += 1;
            }
        }
        for (0..n) |i| starts[i + 1] += starts[i];
        var next = starts;
        for (ids, 0..) |expert, route| {
            const index = next[expert];
            order[index] = @intCast(route);
            inverse[route] = index;
            next[expert] += 1;
        }
        try self.get(.order).copyFromHost(self.ctx, std.mem.sliceAsBytes(order));
        try self.get(.inverse).copyFromHost(self.ctx, std.mem.sliceAsBytes(inverse));
        return starts;
    }

    fn stageRoutes(self: *Workspace, input: Buffer, upstream: Buffer) !void {
        var ptrs = [_]u64{ self.get(.expert_inputs).ptr, self.get(.expert_upstream).ptr, input.ptr, upstream.ptr, self.get(.order).ptr, self.get(.weights).ptr };
        var width: u32 = self.text.hidden_size;
        var topk: u32 = self.text.num_experts_per_tok;
        var args = [_]?*anyopaque{ &ptrs[0], &ptrs[1], &ptrs[2], &ptrs[3], &ptrs[4], &ptrs[5], &width, &topk };
        try self.operations.program.launch(self.ctx, .training_pack, (width - 1) / threads + 1, self.routes, threads, &args);
    }

    fn activation(self: *Workspace, start: u32, count: u32, backward: bool) !void {
        var width: u32 = self.text.intermediate_size;
        const source = try self.segment(.gate_up, start, count, @as(usize, width) * 4);
        const output = if (backward) try self.segment(.d_gate, start, count, @as(usize, width) * 4) else try self.segment(.activated, start, count, @as(usize, width) * 2);
        var ptr = [_]u64{ output.ptr, source.ptr };
        var gate_cap = self.text.mlp_gate_softcap;
        var up_cap = self.text.mlp_up_softcap;
        const blocks = (width - 1) / threads + 1;
        if (backward) {
            var upstream = (try self.segment(.d_activated, start, count, @as(usize, width) * 4)).ptr;
            var args = [_]?*anyopaque{ &ptr[0], &ptr[1], &upstream, &width, &gate_cap, &up_cap };
            try self.operations.program.launch(self.ctx, .training_activation_vjp, blocks, count, threads, &args);
        } else {
            var args = [_]?*anyopaque{ &ptr[0], &ptr[1], &width, &gate_cap, &up_cap };
            try self.operations.program.launch(self.ctx, .training_activation, blocks, count, threads, &args);
        }
    }

    fn project(self: *Workspace, blas: *Blas, bank: routed.PackedWeights, g: Packed.Geometry, expert: u32, start: u32, count: u32, input: Temp, output: Temp, expansion: Temp) !Packed.Expanded {
        return self.packed_projection.expandAndRun(self.ctx, blas, .{
            .geometry = g,
            .weight = bank,
            .expert = expert,
            .rows = count,
            .input = try self.segment(input, start, count, @as(usize, g.in_dim) * 2),
            .output = try self.segment(output, start, count, @as(usize, g.out_dim) * 2),
            .expansion = self.get(expansion),
            .workspace = self.get(.blas),
        }, .forward);
    }

    fn adjoint(self: *Workspace, blas: *Blas, projected: Packed.Expanded, start: u32, upstream: Temp, output: Temp) !void {
        const g = projected.geometry;
        try projected.inputGradient(self.ctx, blas, try self.segment(upstream, start, projected.rows, @as(usize, g.out_dim) * 2), try self.segment(output, start, projected.rows, @as(usize, g.in_dim) * 4));
    }

    fn finish(self: *Workspace, blas: *Blas, layer: *const moe.Layer, upstream: Buffer, output: Buffer) !void {
        var hidden: u32 = self.text.hidden_size;
        var experts: u32 = self.text.n_routed_experts;
        var topk: u32 = self.text.num_experts_per_tok;
        var scale = self.text.route_scale;
        var weight_ptr = [_]u64{ self.get(.d_weights).ptr, self.get(.projected).ptr, upstream.ptr, self.get(.order).ptr };
        var weight_args = [_]?*anyopaque{ &weight_ptr[0], &weight_ptr[1], &weight_ptr[2], &weight_ptr[3], &hidden, &topk };
        try self.operations.program.launch(self.ctx, .training_weight_vjp, self.routes, 1, 32, &weight_args);

        var router_ptr = [_]u64{ self.get(.d_logits).ptr, self.get(.logits).ptr, self.get(.ids).ptr, self.get(.weights).ptr, self.get(.d_weights).ptr };
        var router_args = [_]?*anyopaque{ &router_ptr[0], &router_ptr[1], &router_ptr[2], &router_ptr[3], &router_ptr[4], &experts, &topk, &scale };
        try self.operations.program.launch(self.ctx, .training_router_vjp, self.rows, 1, threads, &router_args);
        try self.math.convertBf16(self.ctx, self.get(.router_f32), layer.router_weight, experts * hidden);
        try blas.matmulAttentionStridedTyped(self.ctx, output, self.get(.d_logits), self.get(.router_f32), self.get(.blas), self.rows, hidden, experts, experts, hidden, hidden, 1, 0, 0, 0, false, false, true, 1, .f32);

        var combine_ptr = [_]u64{ output.ptr, self.get(.d_expert).ptr, self.get(.inverse).ptr };
        var combine_args = [_]?*anyopaque{ &combine_ptr[0], &combine_ptr[1], &combine_ptr[2], &hidden, &topk };
        try self.operations.program.launch(self.ctx, .training_combine_vjp, (hidden - 1) / threads + 1, self.rows, threads, &combine_args);
    }

    pub fn forward(self: *Workspace, blas: *Blas, layer: *const moe.Layer, input: Buffer, output: Buffer) !void {
        try self.replay(blas, layer, input, .{}, output, false);
        var pointers = [4]u64{ output.ptr, self.get(.projected).ptr, self.get(.weights).ptr, self.get(.inverse).ptr };
        var width: u32 = self.text.hidden_size;
        var topk: u32 = self.text.num_experts_per_tok;
        var args = [_]?*anyopaque{ &pointers[0], &pointers[1], &pointers[2], &pointers[3], &width, &topk };
        try self.operations.program.launch(self.ctx, .training_combine, (width - 1) / threads + 1, self.rows, threads, &args);
    }

    pub fn run(self: *Workspace, blas: *Blas, layer: *const moe.Layer, input: Buffer, upstream: Buffer, output: Buffer) !void {
        if (upstream.ptr == 0) return error.InvalidShape;
        try self.replay(blas, layer, input, upstream, output, true);
        try self.finish(blas, layer, upstream, output);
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
        try blas.matmulBf16WeightF32Out(self.ctx, self.get(.logits), input, layer.router_weight, self.get(.blas), self.rows, hidden, experts);
        try self.operations.selectRoutes(self.ctx, .{
            .logits = self.get(.logits),
            .bias = layer.router_bias,
            .ids = self.get(.ids),
            .weights = self.get(.weights),
            .rows = self.rows,
            .experts = experts,
            .topk = self.text.num_experts_per_tok,
            .scale = self.text.route_scale,
        });
        const starts = try self.sortRoutes();
        try self.stageRoutes(input, upstream);
        for (0..experts) |expert| {
            const start = starts[expert];
            const count = starts[expert + 1] - start;
            if (count == 0) continue;
            const gate = try self.project(blas, layer.gate_up, self.gate, @intCast(expert), start, count, .expert_inputs, .gate_up, .expanded_gate);
            try self.activation(start, count, false);
            const down = try self.project(blas, layer.down, self.down, @intCast(expert), start, count, .activated, .projected, .expanded_down);
            if (backward) {
                try self.adjoint(blas, down, start, .expert_upstream, .d_activated);
                try self.activation(start, count, true);
                try self.adjoint(blas, gate, start, .d_gate, .d_expert);
            }
        }
    }
};
