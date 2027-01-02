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

//! The shared vision encoder block on `ComputeBackend` ops: pre-norm ViT
//! layers (attention through `visionAttention`, an MLP, optional per-column
//! layer scales), a two-layer projector and the planned encode that records
//! a tower once per image shape. A model supplies its weights as `Layer`
//! values, its geometry as `Config` and its embedding stage; nothing here is
//! named after a model.
//!
//! Two precisions share the layer:
//! - BF16 rows (`Precision.bf16`) run on the patch transformer's norm and
//!   scaled-residual stages, `bf16Linear` and `visionAttention`, whose head
//!   width, scale and rotary positions come from `Config`, so a backend
//!   picks its attention tiles by shape.
//! - F32 rows (`Precision.f32`) run on `layerNorm`, `linear` (in row chunks
//!   above the backend's `projection_row_limit`), `add`, a fused QKV split
//!   with two-axis rotary positions and the unmasked vision attention. CUDA's
//!   plan rewrites match this chain (`families/qwen35/lightonocr`), so its
//!   order is part of the contract.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const plan_mod = @import("../plan/root.zig");

const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

/// A BF16 projection `[out, in]` with an optional BF16 `[out]` bias.
pub const Linear = struct { weight: CT, bias: ?CT = null };

/// A LayerNorm's scale and bias (`[width]` each).
pub const Norm = struct { gamma: CT, beta: CT };

/// One pre-norm encoder layer: `h += s1 * out(attn(norm1(h)))`, then
/// `h += s2 * down(act(up(norm2(h))))`. BF16 layers take separate Q, K and V
/// projections and both per-column scales; F32 layers one fused `qkv`
/// (`[3 * width, width]`, biased) and no scales.
pub const Layer = struct {
    attention_norm: Norm,
    q: ?Linear = null,
    k: ?Linear = null,
    v: ?Linear = null,
    qkv: ?Linear = null,
    out: Linear,
    /// Per-column scale of the attention update (`[width]`).
    attention_scale: ?CT = null,
    mlp_norm: Norm,
    up: Linear,
    down: Linear,
    /// Per-column scale of the MLP update (`[width]`).
    mlp_scale: ?CT = null,
};

/// A bias-free projection whose input and output may be clamped to scalar
/// bounds (a clipped linear).
pub const ClippedLinear = struct {
    weight: CT,
    input_min: ?f32 = null,
    input_max: ?f32 = null,
    output_min: ?f32 = null,
    output_max: ?f32 = null,

    fn clipsInput(self: ClippedLinear) bool {
        return self.input_min != null or self.input_max != null;
    }

    fn clipsOutput(self: ClippedLinear) bool {
        return self.output_min != null or self.output_max != null;
    }
};

/// One RMS sandwich layer, F32 rows: `h += post1(out(attn(q, k, v)))` with
/// `q = rotary(head_norm(q(norm1(h))))` (scaled by `sqrt(head_dim)`, the
/// attention's own scale undoing it), `k` the same unscaled and `v` head
/// normed with a unit weight; then `h += post2(down(gelu(gate(n) * up(n))))`
/// with `n = norm2(h)`. Every norm is an RMS norm.
pub const SandwichLayer = struct {
    attention_norm: CT,
    q: ClippedLinear,
    k: ClippedLinear,
    v: ClippedLinear,
    q_norm: CT,
    k_norm: CT,
    /// `[head_dim]` ones.
    v_norm: CT,
    out: ClippedLinear,
    attention_post_norm: CT,
    mlp_norm: CT,
    gate: ClippedLinear,
    up: ClippedLinear,
    down: ClippedLinear,
    mlp_post_norm: CT,
};

/// The attention schedule of RMS sandwich layers, all unmasked with F32
/// output: F32 operands, or the backend's qualified reduced-storage schedule
/// (`video_batch`: its schedule for batches of equal video frames).
pub const SandwichAttention = enum { f32, reduced, video_batch };

pub const Precision = enum { bf16, f32 };

/// The F32 MLP's GELU: tanh-approximated, or exact erf where the backend has
/// it (tanh otherwise).
pub const Gelu = enum { tanh, exact };

pub const Config = struct {
    width: u32,
    heads: u32,
    head_dim: u32,
    /// MLP width.
    inner: u32,
    epsilon: f32,
    precision: Precision = .bf16,
    /// The BF16 MLP's activation, applied to the up projection's output.
    activation: ops.Bf16LinearActivation = .gelu,
    /// The F32 MLP's activation.
    gelu: Gelu = .tanh,
    /// BF16 attention's rotary positions; F32 rows always take two-axis
    /// positions (`Shape.positions`) at `rope_theta`.
    rotary: ops.VisionAttentionRotary = .none,
    rope_theta: f32 = 0,
    /// RMS sandwich layers' attention schedule.
    attention: SandwichAttention = .f32,

    fn scale(self: Config) f32 {
        return 1.0 / @sqrt(@as(f32, @floatFromInt(self.head_dim)));
    }
};

/// The rows of one encode: `rows` hidden rows, of which `lead_rows` (class
/// rows) come before a `grid_x` by `grid_y` patch grid.
pub const Shape = struct {
    rows: u32,
    grid_x: u32 = 0,
    grid_y: u32 = 0,
    lead_rows: u32 = 0,
    /// Images of equal geometry packed in `rows` (F32 rows).
    images: u32 = 1,
    /// Two-axis rotary positions, `[2][rows]` (F32 rows).
    positions: []const u32 = &.{},
};

/// Where an encode's time goes, for a model's stage profile.
pub const Stage = enum { projections, attention, other };
pub const Marker = ?*const fn (cb: *const ComputeBackend, stage: Stage) void;

/// Called with each layer's output rows (`layer` from 0) as `layers` makes
/// them, for per-layer reference checks; the rows stay the encoder's.
pub const Capture = struct {
    context: *anyopaque,
    call: *const fn (context: *anyopaque, layer: usize, hidden: CT) anyerror!void,
};

pub const Encoder = struct {
    cb: *const ComputeBackend,
    config: Config,
    shape: Shape,
    marker: Marker = null,
    capture: ?Capture = null,
    /// Host scratch of the F32 reshapes, splits and row chunks.
    allocator: std.mem.Allocator = std.heap.page_allocator,

    fn mark(self: Encoder, stage: Stage) void {
        if (self.marker) |m| m(self.cb, stage);
    }

    pub fn patchStage(self: Encoder, request: ops.PatchTransformerStageRequest) !CT {
        var r = request;
        r.grid_x = self.shape.grid_x;
        r.grid_y = self.shape.grid_y;
        return (try self.cb.patchTransformerStage(&r)) orelse error.UnsupportedOperation;
    }

    pub fn linear(self: Encoder, input: CT, projection: Linear, rows: u32, in_width: u32, out_width: u32, activation: ops.Bf16LinearActivation) !CT {
        return (try self.cb.bf16Linear(&.{ .input = input, .weight = projection.weight, .bias = projection.bias, .rows = rows, .in_width = in_width, .out_width = out_width, .activation = activation })) orelse error.UnsupportedOperation;
    }

    pub fn norm(self: Encoder, input: CT, n: Norm, rows: u32) !CT {
        return self.patchStage(.{ .stage = .norm, .input = input, .second = n.gamma, .third = n.beta, .rows = rows, .width = self.config.width, .epsilon = self.config.epsilon });
    }

    fn scaledResidual(self: Encoder, hidden: CT, update: CT, scale: CT) !CT {
        return self.patchStage(.{ .stage = .residual, .input = hidden, .second = update, .third = scale, .rows = self.shape.rows, .width = self.config.width });
    }

    fn attention(self: Encoder, q: CT, k: CT, v: CT) !CT {
        const c = self.config;
        return (try self.cb.visionAttention(&.{
            .query = q,
            .keys = k,
            .values = v,
            .rows = self.shape.rows,
            .heads = c.heads,
            .head_dim = c.head_dim,
            .scale = c.scale(),
            .rotary = c.rotary,
            .grid_x = self.shape.grid_x,
            .grid_y = self.shape.grid_y,
            .lead_rows = self.shape.lead_rows,
        })) orelse error.UnsupportedOperation;
    }

    /// One layer; consumes `hidden`.
    pub fn layer(self: Encoder, hidden: CT, l: *const Layer) !CT {
        return self.layerOwned(hidden, l, true);
    }

    fn layerOwned(self: Encoder, hidden: CT, l: *const Layer, consume: bool) !CT {
        return switch (self.config.precision) {
            .bf16 => if (consume) self.layerBf16(hidden, l) else error.InvalidShape,
            .f32 => self.layerF32(hidden, l, consume),
        };
    }

    fn layerBf16(self: Encoder, hidden: CT, l: *const Layer) !CT {
        const cb = self.cb;
        // Consumed on every return: freed here on errors until the attention
        // residual takes it.
        var hidden_live = true;
        errdefer if (hidden_live) cb.free(hidden);
        if (l.q == null or l.k == null or l.v == null or l.attention_scale == null or l.mlp_scale == null) return error.InvalidShape;
        const rows = self.shape.rows;
        const w = self.config.width;
        var normalized = try self.norm(hidden, l.attention_norm, rows);
        self.mark(.other);
        var q: ?CT = null;
        var k: ?CT = null;
        var v: ?CT = null;
        defer for ([_]?CT{ q, k, v }) |t| if (t) |x| cb.free(x);
        {
            defer cb.free(normalized);
            q = try self.linear(normalized, l.q.?, rows, w, w, .none);
            k = try self.linear(normalized, l.k.?, rows, w, w, .none);
            v = try self.linear(normalized, l.v.?, rows, w, w, .none);
        }
        self.mark(.projections);
        const attended = try self.attention(q.?, k.?, v.?);
        self.mark(.attention);
        for ([_]*?CT{ &q, &k, &v }) |slot| {
            cb.free(slot.*.?);
            slot.* = null;
        }
        const update = blk: {
            defer cb.free(attended);
            break :blk try self.linear(attended, l.out, rows, w, w, .none);
        };
        self.mark(.projections);
        const after_attention = blk: {
            hidden_live = false;
            defer cb.free(update);
            defer cb.free(hidden);
            break :blk try self.scaledResidual(hidden, update, l.attention_scale.?);
        };
        var after_live = true;
        errdefer if (after_live) cb.free(after_attention);
        normalized = try self.norm(after_attention, l.mlp_norm, rows);
        self.mark(.other);
        const wide = blk: {
            defer cb.free(normalized);
            break :blk try self.linear(normalized, l.up, rows, w, self.config.inner, self.config.activation);
        };
        const down = blk: {
            defer cb.free(wide);
            break :blk try self.linear(wide, l.down, rows, self.config.inner, w, .none);
        };
        self.mark(.projections);
        after_live = false;
        defer cb.free(down);
        defer cb.free(after_attention);
        defer self.mark(.other);
        return self.scaledResidual(after_attention, down, l.mlp_scale.?);
    }

    /// Every layer in order. Consumes `hidden` when `consume` is set (BF16
    /// rows always do); otherwise the caller keeps it.
    pub fn layers(self: Encoder, hidden: CT, all: []const Layer, consume: bool) !CT {
        var h = hidden;
        for (all, 0..) |*l, index| {
            // Rows a layer made are the encoder's until returned; a layer
            // that fails has already released its input.
            self.cb.checkExecutionControl() catch |err| {
                if (h != hidden) self.cb.free(h);
                return err;
            };
            h = try self.layerOwned(h, l, consume or index != 0);
            if (self.capture) |c| c.call(c.context, index, h) catch |err| {
                self.cb.free(h);
                return err;
            };
        }
        return h;
    }

    // F32 rows.

    fn chunkRows(self: Encoder) usize {
        const limit = self.cb.traits().projection_row_limit;
        return if (limit == 0 or !self.cb.supportsCopyRows2D()) std.math.maxInt(usize) else limit;
    }

    /// A biased F32 projection; above the backend's row limit, in chunks of
    /// that many rows.
    pub fn linearRows(self: Encoder, input: CT, projection: Linear, rows: usize, depth: usize, columns: usize) !CT {
        const cb = self.cb;
        const bias = projection.bias orelse return error.InvalidShape;
        const chunk = self.chunkRows();
        if (rows <= chunk) return cb.linear(input, projection.weight, bias, rows, depth, columns);
        const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(columns) })) orelse return error.UnsupportedOperation;
        errdefer cb.free(output);
        var start: usize = 0;
        while (start < rows) : (start += chunk) {
            const count = @min(chunk, rows - start);
            const part = try cb.sliceRows2D(std.heap.page_allocator, input, start, count, depth);
            defer cb.free(part);
            const projected = try cb.linear(part, projection.weight, bias, count, depth, columns);
            defer cb.free(projected);
            if (!try cb.copyRows2D(std.heap.page_allocator, output, start, projected, 0, count, columns)) return error.UnsupportedOperation;
        }
        return output;
    }

    /// `layerNorm`, fused QKV, two-axis rotary, attention, `out` and the
    /// residual, then the MLP (`mlpF32`). Consumes `x` once the layer's
    /// output exists.
    fn layerF32(self: Encoder, x: CT, l: *const Layer, consume: bool) !CT {
        if (l.qkv == null or l.attention_scale != null or l.mlp_scale != null) return error.InvalidShape;
        defer if (consume) self.cb.free(x);
        const cb = self.cb;
        const c = self.config;
        const hidden_size: usize = c.width;
        const rows: usize = self.shape.rows;
        const head_dim: usize = c.head_dim;
        const positions = self.shape.positions;
        const normed = try cb.layerNorm(x, l.attention_norm.gamma, l.attention_norm.beta, hidden_size, c.epsilon);
        const qkv = qkv: {
            defer cb.free(normed);
            break :qkv try self.linearRows(normed, l.qkv.?, rows, hidden_size, 3 * hidden_size);
        };
        const planes = planes: {
            defer cb.free(qkv);
            if (try cb.splitRotaryQkv(qkv, rows, hidden_size, head_dim, c.rope_theta, positions)) |rotated| break :planes rotated;
            // One three-plane split where the backend has it; slices
            // otherwise (its generic split goes through the host).
            const split: ops.SplitLastDim3Result = if (cb.vtable.splitLastDim3 != null)
                try cb.splitLastDim3(self.allocator, qkv, rows, hidden_size)
            else sliced: {
                const first = try cb.sliceLastDim(qkv, 0, hidden_size);
                errdefer cb.free(first);
                const second = try cb.sliceLastDim(qkv, hidden_size, 2 * hidden_size);
                errdefer cb.free(second);
                break :sliced .{ .first = first, .second = second, .third = try cb.sliceLastDim(qkv, 2 * hidden_size, 3 * hidden_size) };
            };
            const q_plane = split.first;
            defer cb.free(q_plane);
            const k_plane = split.second;
            defer cb.free(k_plane);
            const v_plane = split.third;
            errdefer cb.free(v_plane);
            const q = (try cb.visionRope(q_plane, rows, head_dim, c.rope_theta, positions)) orelse return error.UnsupportedVisionRopeBackend;
            errdefer cb.free(q);
            const k = (try cb.visionRope(k_plane, rows, head_dim, c.rope_theta, positions)) orelse return error.UnsupportedVisionRopeBackend;
            break :planes ops.SplitLastDim3Result{ .first = q, .second = k, .third = v_plane };
        };
        self.mark(.projections);
        const images: usize = self.shape.images;
        const attended = attended: {
            defer cb.free(planes.first);
            defer cb.free(planes.second);
            defer cb.free(planes.third);
            break :attended try cb.scaledDotProductAttentionQwen3VlVision(planes.first, planes.second, planes.third, images, rows / images, c.heads, head_dim);
        };
        self.mark(.attention);
        const projected = projected: {
            defer cb.free(attended);
            break :projected try self.linearRows(attended, l.out, rows, hidden_size, hidden_size);
        };
        const residual = residual: {
            defer cb.free(projected);
            break :residual try cb.add(x, projected);
        };
        defer cb.free(residual);
        defer self.mark(.projections);
        if (rows > self.chunkRows()) return self.mlpF32Chunked(residual, l, rows);
        return self.mlpF32(residual, l, rows);
    }

    /// `residual + down(act(up(layerNorm(residual))))`.
    fn mlpF32(self: Encoder, residual: CT, l: *const Layer, rows: usize) !CT {
        const cb = self.cb;
        const c = self.config;
        const hidden_size: usize = c.width;
        const intermediate: usize = c.inner;
        const normed = try cb.layerNorm(residual, l.mlp_norm.gamma, l.mlp_norm.beta, hidden_size, c.epsilon);
        const up = up: {
            defer cb.free(normed);
            break :up try self.linearRows(normed, l.up, rows, hidden_size, intermediate);
        };
        const activated = activated: {
            defer cb.free(up);
            break :activated switch (c.gelu) {
                .tanh => try cb.gelu(up),
                .exact => (try cb.geluExact(up)) orelse try cb.gelu(up),
            };
        };
        const down = down: {
            defer cb.free(activated);
            break :down try self.linearRows(activated, l.down, rows, intermediate, hidden_size);
        };
        defer cb.free(down);
        return cb.add(residual, down);
    }

    fn mlpF32Chunked(self: Encoder, residual: CT, l: *const Layer, rows: usize) !CT {
        const cb = self.cb;
        const hidden_size: usize = self.config.width;
        const output = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(hidden_size) })) orelse return error.UnsupportedOperation;
        errdefer cb.free(output);
        const chunk = self.chunkRows();
        var start: usize = 0;
        while (start < rows) : (start += chunk) {
            const count = @min(chunk, rows - start);
            const part = try cb.sliceRows2D(self.allocator, residual, start, count, hidden_size);
            defer cb.free(part);
            const sum = try self.mlpF32(part, l, count);
            defer cb.free(sum);
            if (!try cb.copyRows2D(self.allocator, output, start, sum, 0, count, hidden_size)) return error.UnsupportedOperation;
        }
        return output;
    }

    // RMS sandwich layers.

    /// A bias-free projection, its input and output optionally clamped to
    /// scalar bounds (`clippedLinear` where the backend has it).
    fn clippedProjection(self: Encoder, input: CT, p: ClippedLinear, rows: usize, in_width: usize, out_width: usize) !CT {
        const cb = self.cb;
        if (!p.clipsInput() and !p.clipsOutput()) return cb.linearNoBias(input, p.weight, rows, in_width, out_width);
        if (try self.fusedClippedLinear(input, p, rows, in_width, out_width)) |result| return result;
        const clamped = if (p.clipsInput()) (try cb.clampScalar(input, p.input_min, p.input_max)) orelse return error.UnsupportedOperation else input;
        defer if (clamped != input) cb.free(clamped);
        // A backend whose clipped linear takes only an output clip (Metal's
        // BF16 tiles clip in their store) serves the rest once the input
        // clip has run.
        if (p.clipsInput() and p.clipsOutput()) {
            var output_only = p;
            output_only.input_min = null;
            output_only.input_max = null;
            if (try self.fusedClippedLinear(clamped, output_only, rows, in_width, out_width)) |result| return result;
        }
        const output = try cb.linearNoBias(clamped, p.weight, rows, in_width, out_width);
        if (!p.clipsOutput()) return output;
        defer cb.free(output);
        return (try cb.clampScalar(output, p.output_min, p.output_max)) orelse error.UnsupportedOperation;
    }

    /// Projections of one input, each clipping it to the same scalar bounds
    /// (Gemma 4's Q, K and V, or its gate and up): where the backend's
    /// clipped linear declines (it would clip in its own load), the input is
    /// clipped once and every projection reads that copy. `out` receives the
    /// projections in order; the caller frees them.
    fn sharedClippedProjections(self: Encoder, input: CT, ps: []const ClippedLinear, rows: usize, in_width: usize, out_width: usize, out: []CT) !void {
        const cb = self.cb;
        const same_bounds = for (ps) |p| {
            if (!p.clipsInput() or p.input_min != ps[0].input_min or p.input_max != ps[0].input_max) break false;
        } else true;
        const shared = ps.len > 1 and same_bounds;
        var made: usize = 0;
        errdefer for (out[0..made]) |t| cb.free(t);
        if (!shared) {
            for (ps, out) |p, *slot| {
                slot.* = try self.clippedProjection(input, p, rows, in_width, out_width);
                made += 1;
            }
            return;
        }
        // The first projection asks for the fused clipped linear; a backend
        // that serves it serves the rest the same way.
        if (try self.fusedClippedLinear(input, ps[0], rows, in_width, out_width)) |first| {
            out[0] = first;
            made = 1;
            for (ps[1..], out[1..]) |p, *slot| {
                slot.* = try self.clippedProjection(input, p, rows, in_width, out_width);
                made += 1;
            }
            return;
        }
        const clamped = (try cb.clampScalar(input, ps[0].input_min, ps[0].input_max)) orelse return error.UnsupportedOperation;
        defer cb.free(clamped);
        for (ps, out) |p, *slot| {
            var unclipped_input = p;
            unclipped_input.input_min = null;
            unclipped_input.input_max = null;
            slot.* = try self.clippedProjection(clamped, unclipped_input, rows, in_width, out_width);
            made += 1;
        }
    }

    fn fusedClippedLinear(self: Encoder, input: CT, p: ClippedLinear, rows: usize, in_width: usize, out_width: usize) !?CT {
        return self.cb.clippedLinear(input, p.weight, .{
            .rows = std.math.cast(u32, rows) orelse return error.InvalidShape,
            .in_dim = std.math.cast(u32, in_width) orelse return error.InvalidShape,
            .out_dim = std.math.cast(u32, out_width) orelse return error.InvalidShape,
            .flags = @as(u32, @intFromBool(p.input_min != null)) | (@as(u32, @intFromBool(p.input_max != null)) << 1) | (@as(u32, @intFromBool(p.output_min != null)) << 2) | (@as(u32, @intFromBool(p.output_max != null)) << 3),
            .input_min = p.input_min orelse 0,
            .input_max = p.input_max orelse 0,
            .output_min = p.output_min orelse 0,
            .output_max = p.output_max orelse 0,
        });
    }

    /// Per-head RMS norm (`weight`, `[head_dim]`) and two-axis rotary
    /// positions over the patch grid, with the rows scaled by `sqrt(head_dim)`
    /// when `compensate` is set (the queries of an attention scaled by one).
    fn headNormRotary(self: Encoder, input: CT, weight: CT, compensate: bool) !CT {
        const cb = self.cb;
        const c = self.config;
        const rows: usize = self.shape.rows;
        const width: usize = c.width;
        const head_dim: usize = c.head_dim;
        const root = @sqrt(@as(f32, @floatFromInt(head_dim)));
        if (head_dim % 4 != 0 or width % head_dim != 0) return error.InvalidShape;
        if (try cb.visionNormRope(input, weight, .{ .rows = self.shape.rows, .hidden = c.width, .head_dim = c.head_dim, .grid_x = self.shape.grid_x, .grid_y = self.shape.grid_y, .eps = c.epsilon, .theta = c.rope_theta, .scale = if (compensate) root else 1 })) |output| return output;
        // Per-head norm, then each half of a head's rotary pairs in place.
        const heads = width / head_dim;
        const chunks = try cb.primReshape(input, &.{ @intCast(rows * heads), @intCast(head_dim) });
        defer cb.free(chunks);
        const normed = try cb.rmsNorm(chunks, weight, head_dim, c.epsilon);
        defer cb.free(normed);
        const layout = [_]i64{ @intCast(rows), @intCast(heads), 2, 2, @intCast(head_dim / 4) };
        const shaped = try cb.primReshape(normed, &layout);
        defer cb.free(shaped);
        const reordered = try cb.primTranspose(shaped, &.{ 0, 1, 3, 2, 4 }, &layout);
        defer cb.free(reordered);
        const flat = try cb.primReshape(reordered, &.{ @intCast(rows), @intCast(width) });
        defer cb.free(flat);
        const positions = try self.allocator.alloc(u32, 2 * rows);
        defer self.allocator.free(positions);
        const grid_x: usize = self.shape.grid_x;
        const grid_y: usize = self.shape.grid_y;
        for (0..rows) |row| {
            positions[row] = @intCast(row % grid_x);
            positions[rows + row] = @intCast((row / grid_x) % grid_y);
        }
        const rotated = (try cb.visionRope(flat, rows, head_dim, c.rope_theta, positions)) orelse return error.UnsupportedOperation;
        defer cb.free(rotated);
        const rotated_shape = try cb.primReshape(rotated, &layout);
        defer cb.free(rotated_shape);
        const restored = try cb.primTranspose(rotated_shape, &.{ 0, 1, 3, 2, 4 }, &layout);
        defer cb.free(restored);
        const result = try cb.primReshape(restored, &.{ @intCast(rows), @intCast(width) });
        if (!compensate) return result;
        defer cb.free(result);
        return (try cb.multiplyScalar(result, root)) orelse error.UnsupportedOperation;
    }

    /// Per-head RMS norm with a unit `weight` (`[head_dim]` ones).
    fn headNorm(self: Encoder, input: CT, weight: CT) !CT {
        const cb = self.cb;
        const rows: usize = self.shape.rows;
        const width: usize = self.config.width;
        const head_dim: usize = self.config.head_dim;
        const chunks = try cb.primReshape(input, &.{ @intCast(rows * (width / head_dim)), @intCast(head_dim) });
        defer cb.free(chunks);
        const normed = try cb.rmsNorm(chunks, weight, head_dim, self.config.epsilon);
        defer cb.free(normed);
        return cb.primReshape(normed, &.{ @intCast(rows), @intCast(width) });
    }

    /// Unmasked attention over each image's rows, scaled by `1/sqrt(head_dim)`.
    fn sandwichAttention(self: Encoder, q: CT, k: CT, v: CT) !CT {
        const cb = self.cb;
        const c = self.config;
        const images: usize = self.shape.images;
        const sequence: usize = self.shape.rows / self.shape.images;
        return switch (c.attention) {
            .f32 => cb.scaledDotProductAttentionUnmaskedF32(q, k, v, images, sequence, c.heads, c.head_dim),
            .reduced => cb.scaledDotProductAttentionUnmaskedReduced(q, k, v, images, sequence, c.heads, c.head_dim),
            .video_batch => cb.scaledDotProductAttentionUnmaskedVideoBatch(q, k, v, images, sequence, c.heads, c.head_dim),
        };
    }

    /// `h + post_norm(x)`.
    fn normedResidual(self: Encoder, hidden: CT, update: CT, weight: CT) !CT {
        const cb = self.cb;
        const normed = try cb.rmsNorm(update, weight, self.config.width, self.config.epsilon);
        defer cb.free(normed);
        return cb.add(hidden, normed);
    }

    /// One RMS sandwich layer; the caller keeps `hidden`.
    pub fn sandwichLayer(self: Encoder, hidden: CT, l: *const SandwichLayer) !CT {
        const cb = self.cb;
        const c = self.config;
        const rows: usize = self.shape.rows;
        const w: usize = c.width;
        const after_attention = blk: {
            const normalized = try cb.rmsNorm(hidden, l.attention_norm, w, c.epsilon);
            var q: ?CT = null;
            var k: ?CT = null;
            var v: ?CT = null;
            defer for ([_]?CT{ q, k, v }) |t| if (t) |x| cb.free(x);
            {
                defer cb.free(normalized);
                var raw: [3]CT = undefined;
                try self.sharedClippedProjections(normalized, &.{ l.q, l.k, l.v }, rows, w, w, &raw);
                defer for (raw) |t| cb.free(t);
                q = try self.headNormRotary(raw[0], l.q_norm, true);
                k = try self.headNormRotary(raw[1], l.k_norm, false);
                v = try self.headNorm(raw[2], l.v_norm);
            }
            self.mark(.projections);
            const attended = try self.sandwichAttention(q.?, k.?, v.?);
            self.mark(.attention);
            defer cb.free(attended);
            const update = try self.clippedProjection(attended, l.out, rows, w, w);
            defer cb.free(update);
            self.mark(.projections);
            break :blk try self.normedResidual(hidden, update, l.attention_post_norm);
        };
        defer cb.free(after_attention);
        const normalized = try cb.rmsNorm(after_attention, l.mlp_norm, w, c.epsilon);
        // A backend with the bounded product applies the gate and up output
        // clips and the down projection's input clip in the product's pass.
        const bounded = cb.vtable.activationMultiplyBounded != null and
            (l.gate.clipsOutput() or l.up.clipsOutput() or l.down.clipsInput());
        var down_linear = l.down;
        const gated = blk: {
            defer cb.free(normalized);
            var gate_up: [2]CT = undefined;
            var gate_linear = l.gate;
            var up_linear = l.up;
            if (bounded) {
                gate_linear.output_min = null;
                gate_linear.output_max = null;
                up_linear.output_min = null;
                up_linear.output_max = null;
            }
            try self.sharedClippedProjections(normalized, &.{ gate_linear, up_linear }, rows, w, c.inner, &gate_up);
            defer for (gate_up) |t| cb.free(t);
            if (bounded) {
                if (try cb.activationMultiplyBounded(&.{
                    .gate = gate_up[0],
                    .up = gate_up[1],
                    .activation = .gelu,
                    .gate_bounds = .{ .min = l.gate.output_min, .max = l.gate.output_max },
                    .up_bounds = .{ .min = l.up.output_min, .max = l.up.output_max },
                    .output_bounds = .{ .min = l.down.input_min, .max = l.down.input_max },
                })) |product| {
                    down_linear.input_min = null;
                    down_linear.input_max = null;
                    break :blk product;
                }
            }
            const gate = if (bounded and l.gate.clipsOutput()) (try cb.clampScalar(gate_up[0], l.gate.output_min, l.gate.output_max)) orelse return error.UnsupportedOperation else gate_up[0];
            defer if (gate != gate_up[0]) cb.free(gate);
            const up = if (bounded and l.up.clipsOutput()) (try cb.clampScalar(gate_up[1], l.up.output_min, l.up.output_max)) orelse return error.UnsupportedOperation else gate_up[1];
            defer if (up != gate_up[1]) cb.free(up);
            if (try cb.activationMultiply(gate, up, .gelu)) |product| break :blk product;
            const activated = try cb.gelu(gate);
            defer cb.free(activated);
            break :blk try cb.multiply(activated, up);
        };
        const down = blk: {
            defer cb.free(gated);
            break :blk try self.clippedProjection(gated, down_linear, rows, c.inner, w);
        };
        defer cb.free(down);
        self.mark(.projections);
        defer self.mark(.other);
        return self.normedResidual(after_attention, down, l.mlp_post_norm);
    }

    /// Every RMS sandwich layer in order; the caller keeps `hidden`.
    pub fn sandwichLayers(self: Encoder, hidden: CT, all: []const SandwichLayer) !CT {
        var h = hidden;
        errdefer if (h != hidden) self.cb.free(h);
        for (all, 0..) |*l, index| {
            try self.cb.checkExecutionControl();
            const next = try self.sandwichLayer(h, l);
            if (h != hidden) self.cb.free(h);
            h = next;
            if (self.capture) |c| try c.call(c.context, index, h);
        }
        return h;
    }
};

/// The F32 spatial merger: `out(gelu_exact(in(merge(layerNorm(h)))))`, where
/// `merge` packs each `merge * merge` run of consecutive patch rows into one
/// row (the patches arrive in merge-block order).
pub const SpatialMerger = struct {
    norm: Norm,
    in: Linear,
    out: Linear,
    merge: u32,
    out_width: u32,

    /// Consumes `hidden` once its norm exists.
    pub fn project(self: SpatialMerger, e: Encoder, hidden: CT, merged_rows: usize) !CT {
        const cb = e.cb;
        const c = e.config;
        const normed = blk: {
            defer cb.free(hidden);
            break :blk try cb.layerNorm(hidden, self.norm.gamma, self.norm.beta, c.width, c.epsilon);
        };
        defer cb.free(normed);
        const merged_width: usize = @as(usize, c.width) * self.merge * self.merge;
        const merged = try cb.reshape2D(e.allocator, normed, e.shape.rows, c.width, merged_rows, merged_width);
        defer cb.free(merged);
        const first = try e.linearRows(merged, self.in, merged_rows, merged_width, merged_width);
        defer cb.free(first);
        // The merger keeps its exact-erf GELU whatever the layers use.
        const activated = (try cb.geluExact(first)) orelse try cb.gelu(first);
        defer cb.free(activated);
        return e.linearRows(activated, self.out, merged_rows, merged_width, self.out_width);
    }
};

/// `out(act(in(rows)))`, the merged rows into the decoder's width; consumes
/// nothing.
pub const Projector = struct {
    in: Linear,
    out: Linear,
    in_width: u32,
    inner: u32,
    out_width: u32,
    activation: ops.Bf16LinearActivation = .gelu,

    pub fn project(self: Projector, e: Encoder, merged: CT, rows: u32) !CT {
        const wide = try e.linear(merged, self.in, rows, self.in_width, self.inner, self.activation);
        defer e.cb.free(wide);
        return e.linear(wide, self.out, rows, self.inner, self.out_width, .none);
    }
};

/// The plan key of a tower forward over one image shape: `tower` names the
/// model's tower, `dims` its shape (grid and pixel size).
pub fn planKey(comptime tower: []const u8, dims: []const u64) u64 {
    return plan_mod.key("vision-encoder:" ++ tower, dims);
}

/// `forward(cb, context)` through a recorded plan under `key`, so a backend
/// with command frames or stream capture replays the tower. The result
/// comes back detached to `cb`; the caller frees it on `cb`.
pub fn encodePlanned(cb: *const ComputeBackend, plan: *plan_mod.PlanCompute, key: u64, context: anytype, comptime forward: fn (*const ComputeBackend, @TypeOf(context)) anyerror!CT) !CT {
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.begin(key);
        var planned = plan.backend();
        const failure: anyerror = blk: {
            const rows = forward(&planned, context) catch |err| break :blk err;
            const raw = plan.detach(rows) catch |err| {
                planned.free(rows);
                break :blk err;
            };
            plan.end() catch |err| {
                cb.free(raw);
                break :blk err;
            };
            return raw;
        };
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
        switch (failure) {
            error.PlanDiverged => if (attempt != 0) return failure,
            else => return failure,
        }
    }
}

test "a consuming BF16 layer releases its input when it fails before the attention residual" {
    const native_compute = @import("../ops/native_compute.zig");
    const allocator = std.testing.allocator;
    var store = native_compute.WeightStore{ .allocator = allocator, .resident_weights = .{}, .lazy_weights = .{} };
    defer native_compute.deinitPrefetchQueue(&store);
    var compute = native_compute.NativeCompute.init(allocator, &store, null);
    defer compute.deinit();
    const cb = ComputeBackend{ .ptr = &compute, .vtable = &native_compute.vtable_impl };
    const weight = try cb.fromFloat32Shape(&.{ 1, 0, 0, 1 }, &.{ 2, 2 });
    defer cb.free(weight);
    const norm: Norm = .{ .gamma = weight, .beta = weight };
    const projection: Linear = .{ .weight = weight };
    // No Q/K/V projections: the layer refuses the shape before any stage.
    const layer: Layer = .{ .attention_norm = norm, .out = projection, .mlp_norm = norm, .up = projection, .down = projection };
    const e: Encoder = .{ .cb = &cb, .config = .{ .width = 2, .heads = 1, .head_dim = 2, .inner = 2, .epsilon = 1e-6 }, .shape = .{ .rows = 2 } };
    // Two layers: the first input is the caller's, consumed on the error
    // too; std.testing.allocator reports the leak otherwise.
    const hidden = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
    try std.testing.expectError(error.InvalidShape, e.layers(hidden, &.{ layer, layer }, true));
}
