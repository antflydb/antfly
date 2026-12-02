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

//! Contiguous BF16 causal GQA forward and deterministic F32 adjoints.
const std = @import("std");
const context = @import("context.zig");
const Context = context.CudaContext;
const buffer = @import("buffer.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const Buffer = buffer.DeviceBuffer;
const Query = @import("../paged_relative_attention.zig").Query;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.causal_relative_gqa_training).image;
}, catalog.causal_relative_gqa_training_entries);

pub const head_dim = 128;
const threads: u32 = 32;

fn blockThreads(rows: u32) u32 {
    return if (rows >= 256) 4 * threads else threads;
}

pub const max_single_tile_keys = 32;
pub const max_contraction_rows = 2048;

pub const Input = struct {
    query: Buffer,
    key: Buffer,
    value: Buffer,
    relative: Buffer,
    sinks: Buffer,
    gate: Buffer,
};

pub const Gradients = struct {
    query: Buffer,
    key: Buffer,
    value: Buffer,
    relative: Buffer,
    sinks: Buffer,
    gate: Buffer,
};

pub const Geometry = struct {
    query: Query,
    key_start: u32,
    keys: u32,

    pub fn layout(self: Geometry) !Layout {
        if (self.keys == 0) return error.InvalidAttentionGeometry;
        const end = try std.math.add(u32, self.key_start, self.keys);
        const coverage = try self.query.coverage(self.key_start, end);
        return .{
            .query_values = @as(usize, coverage.row_heads) * head_dim,
            .key_values = @as(usize, self.keys) * self.query.kv_heads * head_dim,
            .relative_values = @as(usize, coverage.row_heads) * self.query.relative_extent,
            .row_heads = coverage.row_heads,
        };
    }
};

pub const Layout = struct {
    query_values: usize,
    key_values: usize,
    relative_values: usize,
    row_heads: usize,

    pub fn tapeBytes(self: Layout) !usize {
        return std.math.mul(usize, 2 * self.query_values + 3 * self.row_heads, 4);
    }
};

/// Inputs must remain unchanged until the backward stream fence. The caller
/// may reuse this allocation for successive forwards with the same geometry.
pub const Tape = struct {
    ctx: *Context,
    geometry: Geometry,
    layout: Layout,
    storage: Buffer,
    input: ?Input = null,
    bf16_probability_context: bool = false,
    tiled_bf16_probability_context: bool = false,

    pub fn init(ctx: *Context, geometry: Geometry) !Tape {
        const layout = try geometry.layout();
        return .{ .ctx = ctx, .geometry = geometry, .layout = layout, .storage = try Buffer.alloc(ctx, try layout.tapeBytes()) };
    }

    pub fn deinit(self: *Tape) void {
        self.storage.free(self.ctx);
        self.input = null;
    }

    fn addresses(self: *const Tape, input: Input) Params {
        return .{
            .q = input.query.ptr,
            .k = input.key.ptr,
            .v = input.value.ptr,
            .relative = input.relative.ptr,
            .sinks = input.sinks.ptr,
            .gate = input.gate.ptr,
            .ungated = self.storage.ptr,
            .normalizers = self.storage.ptr + self.layout.query_values * 4,
            .center = self.storage.ptr + (self.layout.query_values + 2 * self.layout.row_heads) * 4,
            .gated_upstream = self.storage.ptr + (self.layout.query_values + 3 * self.layout.row_heads) * 4,
            .rows = self.geometry.query.rows,
            .keys = self.geometry.keys,
            .q_start = self.geometry.query.start,
            .k_start = self.geometry.key_start,
            .q_heads = self.geometry.query.q_heads,
            .kv_heads = self.geometry.query.kv_heads,
            .window = self.geometry.query.window,
            .extent = self.geometry.query.relative_extent,
            .score_scale = self.geometry.query.score_scale,
            .probability_context = if (self.tiled_bf16_probability_context) .tiled_bf16 else if (self.bf16_probability_context) .single_tile_bf16 else .f32,
        };
    }
};

const Params = extern struct {
    q: u64,
    k: u64,
    v: u64,
    relative: u64,
    sinks: u64,
    gate: u64,
    output: u64 = 0,
    ungated: u64,
    normalizers: u64,
    upstream: u64 = 0,
    center: u64,
    dq: u64 = 0,
    dk: u64 = 0,
    dv: u64 = 0,
    dr: u64 = 0,
    dsink: u64 = 0,
    dgate: u64 = 0,
    gated_upstream: u64,
    rows: u32,
    keys: u32,
    q_start: u32,
    k_start: u32,
    q_heads: u32,
    kv_heads: u32,
    window: u32,
    extent: u32,
    score_scale: f32,
    probability_context: enum(u32) { f32, single_tile_bf16, tiled_bf16 },
};
comptime {
    std.debug.assert(@sizeOf(Params) == 184);
}

pub const Module = struct {
    program: Program = .{},
    tensor_scratch: Buffer = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.tensor_scratch.free(ctx);
        self.program.deinit(ctx);
    }

    pub fn forward(self: *Module, tape: *Tape, input: Input, output: Buffer) !void {
        tape.input = null;
        const l = tape.layout;
        if (tape.bf16_probability_context and tape.geometry.keys > max_single_tile_keys and !tape.tiled_bf16_probability_context)
            return error.InvalidAttentionGeometry;
        try buffer.validateRegions(8, .{
            input.query, input.key, input.value, input.relative, input.sinks, input.gate, output, tape.storage,
        }, .{
            l.query_values * 2, l.key_values * 2,   l.key_values * 2,   l.relative_values * 2,
            l.row_heads * 2,    l.query_values * 2, l.query_values * 2, try l.tapeBytes(),
        }, .{ 2, 2, 2, 2, 2, 2, 2, 4 }, 6);
        if (tape.ctx.info.compute_major < 8) return error.UnsupportedCudaDevice;
        try self.program.init(tape.ctx);
        var params = tape.addresses(input);
        params.output = output.ptr;
        var args = [_]?*anyopaque{&params};
        if (tape.bf16_probability_context) {
            try self.program.launch(tape.ctx, if (tape.tiled_bf16_probability_context) .forward_tiled_bf16 else .forward_single_tile, params.rows, params.q_heads, 128, &args);
        } else try self.program.launch(tape.ctx, .forward, params.rows, params.q_heads, blockThreads(params.rows), &args);
        tape.input = input;
    }

    // Keep each full-sequence Q/K/V contraction in K8 order. A batch contains
    // complete groups of query heads so the KV sum is published exactly once.
    pub fn backwardContractions(self: *Module, tape: *const Tape, upstream: Buffer, g: Gradients) !void {
        var params = try self.backwardParams(tape, upstream, g);
        if (!tape.tiled_bf16_probability_context or params.q_start != 0 or params.k_start != 0 or
            params.rows != params.keys or params.rows > max_contraction_rows) return self.streamingBackward(tape.ctx, &params);
        const rows: usize = params.rows;
        const vec = rows * head_dim;
        const sq = rows * rows;
        const group_size = @divExact(params.q_heads, params.kv_heads);
        const group_bytes = @as(usize, group_size) * (7 * vec * 2 + 3 * sq * 4);
        const scratch_limit = 192 * 1024 * 1024;
        const groups_per_batch = @min(params.kv_heads, scratch_limit / group_bytes);
        if (groups_per_batch == 0) return self.streamingBackward(tape.ctx, &params);
        const heads: u32 = @intCast(groups_per_batch * group_size);
        const vec_bytes = heads * vec * 2;
        const score_bytes = heads * sq * 4;
        const size = vec_bytes * 7 + score_bytes * 3;
        const ctx = tape.ctx;
        if (self.tensor_scratch.len < size) {
            const replacement = try Buffer.alloc(ctx, size);
            self.tensor_scratch.free(ctx);
            self.tensor_scratch = replacement;
        }
        var vector: [7]Buffer = undefined;
        for (&vector, 0..) |*v, index| v.* = try self.tensor_scratch.borrowRange(index * vec_bytes, vec_bytes);
        const score = try self.tensor_scratch.borrowRange(7 * vec_bytes, score_bytes);
        const d_weight = try self.tensor_scratch.borrowRange(7 * vec_bytes + score_bytes, score_bytes);
        const probability = try self.tensor_scratch.borrowRange(7 * vec_bytes + 2 * score_bytes, score_bytes / 2);
        const d_score = try self.tensor_scratch.borrowRange(7 * vec_bytes + 5 * score_bytes / 2, score_bytes / 2);
        var prepare_args = [_]?*anyopaque{&params};
        try self.program.launch(ctx, .adjoint_prepare, params.rows, params.q_heads, threads, &prepare_args);
        var first_head: u32 = 0;
        while (first_head < params.q_heads) {
            const batch_heads = @min(heads, params.q_heads - first_head);
            var pointers = [_]u64{ vector[0].ptr, vector[1].ptr, vector[2].ptr, vector[3].ptr };
            var matrix_rows: u32 = params.rows;
            var pack_args = [_]?*anyopaque{ &params, &pointers[0], &pointers[1], &pointers[2], &pointers[3], &matrix_rows, &first_head };
            try self.program.launch(ctx, .adjoint_pack, matrix_rows, batch_heads, head_dim, &pack_args);
            for ([_]Buffer{ vector[0], vector[3] }, [_]Buffer{ vector[1], vector[2] }, [_]Buffer{ score, d_weight }) |lhs, rhs, dst| {
                var dim: u32 = head_dim;
                var score_product: u32 = 2;
                var operands = [_]u64{ dst.ptr, lhs.ptr, rhs.ptr };
                var args = [_]?*anyopaque{ &operands[0], &operands[1], &operands[2], &matrix_rows, &matrix_rows, &dim, &score_product };
                try self.program.launch(ctx, .adjoint_contract_k8, (matrix_rows + 15) / 16, batch_heads * ((matrix_rows + 7) / 8), 32, &args);
            }
            var scores = [_]u64{ score.ptr, d_weight.ptr, probability.ptr, d_score.ptr };
            var weight_args = [_]?*anyopaque{ &params, &scores[0], &scores[1], &scores[2], &scores[3], &matrix_rows, &first_head };
            try self.program.launch(ctx, .adjoint_weights, matrix_rows, batch_heads, 128, &weight_args);
            for ([_]Buffer{ d_score, d_score, probability }, [_]Buffer{ vector[1], vector[0], vector[3] }, vector[4..7], [_]bool{ false, true, true }) |lhs, rhs, dst, transpose| {
                var m = matrix_rows;
                var n: u32 = head_dim;
                var k = matrix_rows;
                var tr: u32 = @intFromBool(transpose);
                var operands = [_]u64{ dst.ptr, lhs.ptr, rhs.ptr };
                var args = [_]?*anyopaque{ &operands[0], &operands[1], &operands[2], &m, &n, &k, &tr };
                try self.program.launch(ctx, .adjoint_contract_k8, (m + 15) / 16, batch_heads * ((n + 7) / 8), 32, &args);
            }
            var grads = [_]u64{ vector[4].ptr, vector[5].ptr, vector[6].ptr };
            var publish_args = [_]?*anyopaque{ &params, &grads[0], &grads[1], &grads[2], &matrix_rows, &first_head };
            try self.program.launch(ctx, .adjoint_publish, params.rows, batch_heads, head_dim, &publish_args);
            first_head += batch_heads;
        }
    }

    pub fn backward(self: *Module, tape: *const Tape, upstream: Buffer, g: Gradients) !void {
        var params = try self.backwardParams(tape, upstream, g);
        try self.streamingBackward(tape.ctx, &params);
    }

    fn backwardParams(self: *Module, tape: *const Tape, upstream: Buffer, g: Gradients) !Params {
        const input = tape.input orelse return error.AttentionTrainingTapeMissing;
        const l = tape.layout;
        try buffer.validateRegions(14, .{
            input.query,  input.key, input.value, input.relative, input.sinks, input.gate, upstream,
            tape.storage, g.query,   g.key,       g.value,        g.relative,  g.sinks,    g.gate,
        }, .{
            l.query_values * 2, l.key_values * 2,   l.key_values * 2,   l.relative_values * 2,
            l.row_heads * 2,    l.query_values * 2, l.query_values * 4, try l.tapeBytes(),
            l.query_values * 4, l.key_values * 4,   l.key_values * 4,   l.relative_values * 4,
            l.row_heads * 4,    l.query_values * 4,
        }, .{ 2, 2, 2, 2, 2, 2, 4, 4, 4, 4, 4, 4, 4, 4 }, 7);
        try self.program.init(tape.ctx);
        var params = tape.addresses(input);
        params.upstream = upstream.ptr;
        params.dq = g.query.ptr;
        params.dk = g.key.ptr;
        params.dv = g.value.ptr;
        params.dr = g.relative.ptr;
        params.dsink = g.sinks.ptr;
        params.dgate = g.gate.ptr;
        return params;
    }

    fn streamingBackward(self: *Module, ctx: *Context, params: *Params) !void {
        var args = [_]?*anyopaque{params};
        try self.program.launch(ctx, .query_vjp, params.rows, params.q_heads, blockThreads(params.rows), &args);
        try self.program.launch(ctx, .kv_vjp, params.keys, params.kv_heads, blockThreads(params.rows), &args);
    }
};
