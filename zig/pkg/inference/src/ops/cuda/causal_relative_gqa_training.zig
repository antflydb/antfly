// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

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
            .bf16_probability_context = @intFromBool(self.bf16_probability_context),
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
    bf16_probability_context: u32,
};
comptime {
    std.debug.assert(@sizeOf(Params) == 184);
}

pub const Module = struct {
    program: Program = .{},

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }

    pub fn forward(self: *Module, tape: *Tape, input: Input, output: Buffer) !void {
        tape.input = null;
        const l = tape.layout;
        if (tape.bf16_probability_context and tape.geometry.keys > max_single_tile_keys) return error.InvalidAttentionGeometry;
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
            try self.program.launch(tape.ctx, .forward_single_tile, params.rows, params.q_heads, 128, &args);
        } else try self.program.launch(tape.ctx, .forward, params.rows, params.q_heads, blockThreads(params.rows), &args);
        tape.input = input;
    }

    pub fn backward(self: *Module, tape: *const Tape, upstream: Buffer, g: Gradients) !void {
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
        var args = [_]?*anyopaque{&params};
        try self.program.launch(tape.ctx, .query_vjp, params.rows, params.q_heads, blockThreads(params.rows), &args);
        try self.program.launch(tape.ctx, .kv_vjp, params.keys, params.kv_heads, blockThreads(params.rows), &args);
    }
};
