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
//! BF16 activations run on the patch transformer's norm and scaled-residual
//! stages and `bf16Linear`; the attention's head width, scale and rotary
//! positions come from `Config`, so a backend picks its attention tiles by
//! shape.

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
/// `h += s2 * down(act(up(norm2(h))))`.
pub const Layer = struct {
    attention_norm: Norm,
    q: Linear,
    k: Linear,
    v: Linear,
    out: Linear,
    /// Per-column scale of the attention update (`[width]`).
    attention_scale: CT,
    mlp_norm: Norm,
    up: Linear,
    down: Linear,
    /// Per-column scale of the MLP update (`[width]`).
    mlp_scale: CT,
};

pub const Config = struct {
    width: u32,
    heads: u32,
    head_dim: u32,
    /// MLP width.
    inner: u32,
    epsilon: f32,
    /// The MLP's activation, applied to the up projection's BF16 output.
    activation: ops.Bf16LinearActivation = .gelu,
    rotary: ops.VisionAttentionRotary = .none,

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
};

/// Where an encode's time goes, for a model's stage profile.
pub const Stage = enum { projections, attention, other };
pub const Marker = ?*const fn (cb: *const ComputeBackend, stage: Stage) void;

pub const Encoder = struct {
    cb: *const ComputeBackend,
    config: Config,
    shape: Shape,
    marker: Marker = null,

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
        const cb = self.cb;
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
            q = try self.linear(normalized, l.q, rows, w, w, .none);
            k = try self.linear(normalized, l.k, rows, w, w, .none);
            v = try self.linear(normalized, l.v, rows, w, w, .none);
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
            defer cb.free(update);
            defer cb.free(hidden);
            break :blk try self.scaledResidual(hidden, update, l.attention_scale);
        };
        errdefer cb.free(after_attention);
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
        defer cb.free(down);
        defer cb.free(after_attention);
        defer self.mark(.other);
        return self.scaledResidual(after_attention, down, l.mlp_scale);
    }

    /// Every layer in order; consumes `hidden`.
    pub fn layers(self: Encoder, hidden: CT, all: []const Layer) !CT {
        var h = hidden;
        for (all) |*l| h = try self.layer(h, l);
        return h;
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
