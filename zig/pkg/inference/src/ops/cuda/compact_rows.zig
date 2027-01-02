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

//! Compact token rows (`compact_rows.cu`, described by
//! `antfly_tile.compact_rows`): head preparation at explicit positions over
//! packed projection rows, segment and masked means, and prefix truncation
//! with L2 normalization in F32; packed Q/K/V heads to F16 attention rows
//! and a per-layer input gate, BF16 in and out. The program is PTX for compute
//! 8.0, compiled by the driver at load.

const std = @import("std");
const context = @import("context.zig");
const driver = @import("driver.zig");
const Buffer = @import("buffer.zig").DeviceBuffer;

const Entry = enum(u4) { heads, segment_mean, masked_mean, prefix_l2, packed_qkv, gated_norm, norm_bf16, residual_norm_pair, causal_qkv, norm_warp_bf16 };
const names = [_][*:0]const u8{ "antfly_head_rms_rope_rows_f32_sg32", "antfly_segment_mean_rows_f32", "antfly_masked_mean_rows_f32", "antfly_rows_prefix_l2_f32", "antfly_packed_qkv_rms_rope_rows_f16_sg32", "antfly_scaled_rms_gelu_product_rows_bf16", "antfly_rms_norm_rows_bf16", "antfly_residual_rms_norm_pair_rows_f32_bf16", "antfly_qkv_rms_rope_rows_f16kv_sg32", "antfly_rms_norm_warp_rows_bf16" };

/// `antfly_head_rows_params`, by value.
pub const HeadParams = extern struct {
    rows: u32,
    heads: u32,
    source_heads: u32,
    dim: u32,
    stride: u32,
    start: u32,
    sequence: u32,
    rotate: u32,
    gather: u32,
    weighted: u32,
    eps: f32,
    theta: f32,
    scale: f32,
};

/// `antfly_packed_qkv_params`, by value.
pub const PackedQkvParams = extern struct {
    rows: u32,
    heads: u32,
    kv_heads: u32,
    dim: u32,
    sequence: u32,
    explicit_positions: u32,
    bf16_input: u32,
    eps: f32,
    theta: f32,
    /// A launch over rows `[first_row, first_row + rows)` of a request of
    /// `plane_rows` rows (0: `rows`): `input` starts at the launch's first
    /// row, `out` and `positions` are the request's.
    first_row: u32 = 0,
    plane_rows: u32 = 0,
};

pub const CausalQkvParams = extern struct {
    rows: u32,
    heads: u32,
    kv_heads: u32,
    dim: u32,
    sequence: u32,
    /// 0: row `r` at `r % sequence`; 1: at `positions[r]`; 2: M-RoPE over
    /// axis-major `positions` [3, rows] with these interleaved sections.
    positions: u32 = 0,
    section_height: u32 = 0,
    section_width: u32 = 0,
    /// The launch's rows are rows `[first_row, first_row + rows)` of a
    /// request of `position_rows` rows (positions and `r % sequence` read
    /// the request's row; the buffers start at the launch's first row).
    first_row: u32 = 0,
    position_rows: u32 = 0,
    eps: f32,
    theta: f32,
    freq_scale: f32 = 1,
};

pub const Module = struct {
    module: driver.CUmodule = null,
    functions: [names.len]driver.CUfunction = @splat(null),
    calls: usize = 0,

    pub fn deinit(self: *Module, ctx: *context.CudaContext) void {
        if (self.module != null) {
            ctx.makeCurrent() catch {};
            _ = ctx.driver.fns.cuModuleUnload(self.module);
            self.* = .{};
        }
    }

    fn function(self: *Module, ctx: *context.CudaContext, entry: Entry) !driver.CUfunction {
        if (self.module == null) {
            var loaded: driver.CUmodule = null;
            const image = @embedFile("compact_rows.ptx") ++ "\x00";
            try ctx.driver.check(ctx.driver.fns.cuModuleLoadDataEx(&loaded, image.ptr, 0, null, null));
            self.module = loaded;
        }
        const index = @backingInt(entry);
        if (self.functions[index] == null) {
            var found: driver.CUfunction = null;
            try ctx.driver.check(ctx.driver.fns.cuModuleGetFunction(&found, self.module, names[index]));
            self.functions[index] = found;
        }
        return self.functions[index];
    }

    fn launch(self: *Module, ctx: *context.CudaContext, entry: Entry, blocks: usize, threads: c_uint, args: []?*anyopaque) !void {
        if (blocks == 0) return;
        if (blocks > std.math.maxInt(c_int)) return error.InvalidShape;
        try ctx.makeCurrent();
        const f = try self.function(ctx, entry);
        try ctx.driver.check(ctx.driver.fns.cuLaunchKernel(f, @intCast(blocks), 1, 1, threads, 1, 1, 0, ctx.stream, args.ptr, null));
        ctx.noteKernelLaunch();
        self.calls += 1;
    }

    /// `out` [rows * heads, dim] from `input` [source rows, stride]; `ids`
    /// holds one i32 per row when `p.gather != 0`.
    pub fn heads(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, weight: ?Buffer, ids: ?Buffer, p: HeadParams) !void {
        if (p.dim == 0 or p.dim % 2 != 0 or p.heads == 0 or p.source_heads == 0 or p.heads % p.source_heads != 0 or p.sequence == 0 or
            (p.gather != 0) != (ids != null) or (p.weighted != 0) != (weight != null)) return error.InvalidShape;
        const pairs = try std.math.mul(usize, p.rows, p.heads);
        if (pairs > std.math.maxInt(u32) or out.len < try std.math.mul(usize, pairs, p.dim * @sizeOf(f32))) return error.InvalidShape;
        if (ids) |b| if (b.len < @as(usize, p.rows) * @sizeOf(i32)) return error.InvalidShape;
        if (weight) |b| if (b.len < @as(usize, p.dim) * @sizeOf(f32)) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var w: driver.CUdeviceptr = if (weight) |b| b.ptr else 0;
        var g: driver.CUdeviceptr = if (ids) |b| b.ptr else 0;
        var params = p;
        var args = [_]?*anyopaque{ &i, &w, &g, &o, &params };
        try self.launch(ctx, .heads, std.math.divCeil(usize, pairs, 4) catch unreachable, 128, &args);
    }

    /// `out` F16: [rows * heads, dim] query rows, then [rows * kv_heads, dim]
    /// key rows and as many value rows, from packed projection rows `input`
    /// [rows, (heads + 2 * kv_heads) * dim] (F32, or BF16 when
    /// `p.bf16_input`). `positions` holds one i32 per row when
    /// `p.explicit_positions`.
    pub fn packedQkv(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, q_weight: Buffer, k_weight: Buffer, positions: ?Buffer, p: PackedQkvParams) !void {
        if (p.dim == 0 or p.dim % 2 != 0 or p.heads == 0 or p.kv_heads == 0 or p.sequence == 0 or p.rows == 0 or
            (p.explicit_positions != 0) != (positions != null)) return error.InvalidShape;
        const slots = try std.math.mul(usize, p.rows, @as(usize, p.heads) + 2 * @as(usize, p.kv_heads));
        const values = try std.math.mul(usize, slots, p.dim);
        const plane: usize = if (p.plane_rows != 0) p.plane_rows else p.rows;
        if (@as(usize, p.first_row) + p.rows > plane) return error.InvalidShape;
        const out_values = try std.math.mul(usize, try std.math.mul(usize, plane, @as(usize, p.heads) + 2 * @as(usize, p.kv_heads)), p.dim);
        if (slots > std.math.maxInt(u32) or out.len < out_values * 2 or input.len < values * @as(usize, if (p.bf16_input != 0) 2 else 4)) return error.InvalidShape;
        if (q_weight.len < @as(usize, p.dim) * 4 or k_weight.len < @as(usize, p.dim) * 4) return error.InvalidShape;
        if (positions) |b| if (b.len < plane * @sizeOf(i32)) return error.InvalidShape;
        var i = input.ptr;
        var q = q_weight.ptr;
        var k = k_weight.ptr;
        var g: driver.CUdeviceptr = if (positions) |b| b.ptr else 0;
        var o = out.ptr;
        var params = p;
        var args = [_]?*anyopaque{ &i, &q, &k, &g, &o, &params };
        try self.launch(ctx, .packed_qkv, std.math.divCeil(usize, slots, 4) catch unreachable, 128, &args);
    }

    /// Causal attention inputs from separate F32 projections: `q` [rows,
    /// heads * dim] normalized and rotated in place (or into F16 `q_half`), `k` [rows, kv_heads *
    /// dim] normalized and rotated into F16 `k_out`, `v` copied into F16
    /// `v_out`. `positions` holds one i32 per row (`p.positions` 1) or three
    /// (2, axis-major).
    pub fn causalQkv(self: *Module, ctx: *context.CudaContext, q: Buffer, k: Buffer, v: Buffer, q_weight: Buffer, k_weight: Buffer, positions: ?Buffer, k_out: Buffer, v_out: Buffer, q_half: ?Buffer, p: CausalQkvParams) !void {
        if (p.dim == 0 or p.dim % 4 != 0 or p.dim > 1024 or p.heads == 0 or p.kv_heads == 0 or p.sequence == 0 or p.rows == 0 or
            p.positions > 2 or (p.positions != 0) != (positions != null)) return error.InvalidShape;
        const query_values = try std.math.mul(usize, try std.math.mul(usize, p.rows, p.heads), p.dim);
        const key_values = try std.math.mul(usize, try std.math.mul(usize, p.rows, p.kv_heads), p.dim);
        const slots = try std.math.mul(usize, p.rows, @as(usize, p.heads) + 2 * @as(usize, p.kv_heads));
        if (slots > std.math.maxInt(u32) or q.len < query_values * 4 or k.len < key_values * 4 or v.len < key_values * 4 or
            k_out.len < key_values * 2 or v_out.len < key_values * 2) return error.InvalidShape;
        if (q_weight.len < @as(usize, p.dim) * 4 or k_weight.len < @as(usize, p.dim) * 4) return error.InvalidShape;
        if ((q.ptr | k.ptr) & 15 != 0) return error.InvalidShape;
        if (q_half) |b| if (b.len < query_values * 2) return error.InvalidShape;
        if (@as(usize, p.first_row) + p.rows > @max(p.position_rows, p.rows)) return error.InvalidShape;
        if (positions) |b| if (b.len < @as(usize, @max(p.position_rows, p.rows)) * @sizeOf(i32) * @as(usize, if (p.positions == 2) 3 else 1)) return error.InvalidShape;
        var qp = q.ptr;
        var kp = k.ptr;
        var vp = v.ptr;
        var qw = q_weight.ptr;
        var kw = k_weight.ptr;
        var g: driver.CUdeviceptr = if (positions) |b| b.ptr else 0;
        var ko = k_out.ptr;
        var vo = v_out.ptr;
        var qh: driver.CUdeviceptr = if (q_half) |b| b.ptr else 0;
        var params = p;
        if (params.position_rows == 0) params.position_rows = p.rows;
        var args = [_]?*anyopaque{ &qp, &kp, &vp, &qw, &kw, &g, &ko, &vo, &qh, &params };
        try self.launch(ctx, .causal_qkv, std.math.divCeil(usize, slots, 4) catch unreachable, 128, &args);
    }

    /// `out` BF16 [rows, width] = gelu(`gate`) * (`weight` * rmsNorm(`scale`
    /// * `input`)), `gate` BF16 and `input`, `weight` F32.
    pub fn gatedNorm(self: *Module, ctx: *context.CudaContext, out: Buffer, gate: Buffer, input: Buffer, weight: Buffer, rows: usize, width: usize, scale: f32, eps: f32) !void {
        if (rows > std.math.maxInt(u32) or width == 0 or width > std.math.maxInt(u32)) return error.InvalidShape;
        const values = try std.math.mul(usize, rows, width);
        if (out.len < values * 2 or gate.len < values * 2 or input.len < values * 4 or weight.len < width * 4) return error.InvalidShape;
        var o = out.ptr;
        var g = gate.ptr;
        var i = input.ptr;
        var w = weight.ptr;
        var n: u32 = @intCast(rows);
        var c: u32 = @intCast(width);
        var s = scale;
        var e = eps;
        var args = [_]?*anyopaque{ &o, &g, &i, &w, &n, &c, &s, &e };
        try self.launch(ctx, .gated_norm, rows, 256, &args);
    }

    /// `out` BF16 [rows, width]: the warp-row F32 RMS norm
    /// (`antfly_rms_norm_f32_warp_rows`) narrowed as `antfly_f32_to_bf16`
    /// narrows it, without the F32 rows. `width` a multiple of four, at most
    /// 1,024.
    pub fn normWarpRowsBf16(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, weight: Buffer, rows: usize, width: usize, eps: f32) !void {
        if (rows == 0 or rows > std.math.maxInt(u32) or width == 0 or width % 4 != 0 or width > 1024) return error.InvalidShape;
        const values = try std.math.mul(usize, rows, width);
        if (out.len < values * 2 or input.len < values * 4 or weight.len < width * 4 or (out.ptr | input.ptr | weight.ptr) & 15 != 0) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var w = weight.ptr;
        var n: u32 = @intCast(rows);
        var c: u32 = @intCast(width);
        var e = eps;
        var args = [_]?*anyopaque{ &o, &i, &w, &n, &c, &e };
        try self.launch(ctx, .norm_warp_bf16, std.math.divCeil(usize, rows, 8) catch unreachable, 256, &args);
    }

    /// `out` BF16 [rows, width] = `weight` * rmsNorm(`input`), F32 in.
    pub fn normBf16(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, weight: Buffer, rows: usize, width: usize, eps: f32) !void {
        if (rows > std.math.maxInt(u32) or width == 0 or width > std.math.maxInt(u32)) return error.InvalidShape;
        const values = try std.math.mul(usize, rows, width);
        if (out.len < values * 2 or input.len < values * 4 or weight.len < width * 4) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var w = weight.ptr;
        var n: u32 = @intCast(rows);
        var c: u32 = @intCast(width);
        var e = eps;
        var args = [_]?*anyopaque{ &o, &i, &w, &n, &c, &e };
        try self.launch(ctx, .norm_bf16, rows, 256, &args);
    }

    /// `residual` F32 = `input` + `first_weight` * rmsNorm(`added`), then
    /// `out` BF16 = `second_weight` * rmsNorm(`residual`), [rows, width].
    pub fn residualNormPair(self: *Module, ctx: *context.CudaContext, residual: Buffer, out: Buffer, input: Buffer, added: Buffer, first_weight: Buffer, second_weight: Buffer, rows: usize, width: usize, eps: f32) !void {
        if (rows > std.math.maxInt(u32) or width == 0 or width > std.math.maxInt(u32)) return error.InvalidShape;
        const values = try std.math.mul(usize, rows, width);
        if (residual.len < values * 4 or out.len < values * 2 or input.len < values * 4 or added.len < values * 4 or
            first_weight.len < width * 4 or second_weight.len < width * 4) return error.InvalidShape;
        var r = residual.ptr;
        var o = out.ptr;
        var i = input.ptr;
        var a = added.ptr;
        var w1 = first_weight.ptr;
        var w2 = second_weight.ptr;
        var n: u32 = @intCast(rows);
        var c: u32 = @intCast(width);
        var e = eps;
        var args = [_]?*anyopaque{ &r, &o, &i, &a, &w1, &w2, &n, &c, &e };
        try self.launch(ctx, .residual_norm_pair, rows, 256, &args);
    }

    /// `out` [items, width]: the mean of rows [offsets[i], offsets[i + 1]).
    pub fn segmentMean(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, offsets: Buffer, items: usize, width: usize) !void {
        if (items > std.math.maxInt(u32) or width > std.math.maxInt(u32) or out.len < try std.math.mul(usize, items, width * @sizeOf(f32)) or
            offsets.len < (items + 1) * @sizeOf(u32)) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var f = offsets.ptr;
        var n: u32 = @intCast(items);
        var w: u32 = @intCast(width);
        var args = [_]?*anyopaque{ &o, &i, &f, &n, &w };
        try self.launch(ctx, .segment_mean, items, 256, &args);
    }

    /// `out` [batch, width]: the mean of each sequence's unmasked rows
    /// (`mask` i64 [batch, sequence], or every row).
    pub fn maskedMean(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, mask: ?Buffer, batch: usize, sequence: usize, width: usize) !void {
        if (batch > std.math.maxInt(u32) or sequence > std.math.maxInt(u32) or width > std.math.maxInt(u32) or
            out.len < try std.math.mul(usize, batch, width * @sizeOf(f32))) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var m: driver.CUdeviceptr = if (mask) |b| b.ptr else 0;
        var n: u32 = @intCast(batch);
        var s: u32 = @intCast(sequence);
        var w: u32 = @intCast(width);
        var args = [_]?*anyopaque{ &o, &i, &m, &n, &s, &w };
        try self.launch(ctx, .masked_mean, batch, 256, &args);
    }

    /// `out` [rows, dims]: each row's first `dims` of `width`, L2-normalized
    /// when `normalize`.
    pub fn prefixL2(self: *Module, ctx: *context.CudaContext, out: Buffer, input: Buffer, rows: usize, width: usize, dims: usize, normalize: bool) !void {
        if (dims == 0 or dims > width or rows > std.math.maxInt(u32) or width > std.math.maxInt(u32) or
            out.len < try std.math.mul(usize, rows, dims * @sizeOf(f32))) return error.InvalidShape;
        var o = out.ptr;
        var i = input.ptr;
        var n: u32 = @intCast(rows);
        var w: u32 = @intCast(width);
        var d: u32 = @intCast(dims);
        var l: u32 = @intFromBool(normalize);
        var args = [_]?*anyopaque{ &o, &i, &n, &w, &d, &l };
        try self.launch(ctx, .prefix_l2, rows, 256, &args);
    }
};

test "compact rows artifact matches its CUDA source" {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(@embedFile("compact_rows.cu"), &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    const artifact = @embedFile("compact_rows.ptx");
    const marker = "// source-sha256: ";
    const offset = std.mem.indexOf(u8, artifact, marker) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings(&hex, artifact[offset + marker.len ..][0..64]);
    for (names) |name| try std.testing.expect(std.mem.indexOf(u8, artifact, std.mem.span(name)) != null);
}
