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

//! CUDA graph for unpadded visual requests. Serving and fine-tuning use
//! the same precision boundaries. Only a differentiable request retains
//! block inputs, adjoints or low-rank factors.
const std = @import("std");
const graph = @import("ml").graph.training;
const ops = @import("../ops/ops.zig");
const kernels = @import("../ops/cuda/bidirectional_delta_training.zig");
const Frame = kernels.Frame;
const CT = ops.CT;
const A = std.mem.Allocator;
const projector = @import("qwen3vl_projector.zig");
const gpt = @import("gpt.zig");
const plan = @import("qwen3vl_plan.zig");
const Model = @import("../models/gpt.zig").Config;
const Tensor = @import("../backends/tensor.zig").Tensor;

pub fn upload(f: *Frame, x: []const f32, r: usize, c: usize) !CT {
    return f.own(try f.d.cb.fromFloat32Shape(x, &.{ @intCast(r), @intCast(c) }));
}
pub fn positions(f: *Frame, x: []const u32) !CT {
    return upload(f, @ptrCast(x), 1, x.len);
}
fn sliced(f: *Frame, x: CT, start: usize, end: usize) !CT {
    return f.own(try f.d.cb.sliceLastDim(x, start, end));
}
fn concat(f: *Frame, x: CT, y: CT, r: usize, a: usize, b: usize) !CT {
    return f.own(try f.d.cb.concat(x, y, r, a, b));
}

pub const DecoderLayer = struct {
    f: *Frame,
    config: Model,
    layer: usize,
    n: usize,
    pos: CT,
    saved: ?*Saved = null,
    fn savedMixer(l: DecoderLayer) ?*Saved {
        const state = l.saved orelse return null;
        return if (state.save_projections) state else null;
    }

    pub const Saved = struct {
        block: Frame.BlockState,
        save_projections: bool = true,
        save_core: bool = false,
        inputs: [4]CT = undefined,
        core: ?CT = null,
    };

    fn recurrentWidths(c: Model) [4]usize {
        const kh: usize = c.qwen35_linear_num_key_heads;
        const vh: usize = c.qwen35_linear_num_value_heads;
        return .{ (2 * kh + vh) * 128, vh * 128, vh, vh };
    }

    pub fn savedBytes(c: Model, layer: usize, n: usize) !usize {
        var width: usize = c.hidden_size;
        width += 2 * @as(usize, c.intermediate_size);
        if (c.layerUsesQwen35LinearAttention(layer)) {
            for (recurrentWidths(c)) |w| width += w;
        } else {
            width += 2 * (@as(usize, c.num_attention_heads) + c.effectiveKVHeads()) * c.headDim();
        }
        return std.math.mul(usize, n, width * @sizeOf(f32));
    }

    // These raw projections are read-only in both mixers. The saved frame
    // owns them through the corresponding input adjoint, including failures.
    fn mixerInput(l: DecoderLayer, group: *Frame.ProjectionGroup, index: usize, x: CT, w: CT, width: usize, backward: bool, keep_packed: bool) !CT {
        const saved = l.savedMixer() orelse return group.linearOutput(l.f, x, w, l.n, l.config.hidden_size, width, keep_packed);
        if (!backward) {
            const value = try group.linearOutput(l.f, x, w, l.n, l.config.hidden_size, width, l.f.d.compact_training);
            saved.inputs[index] = try l.f.checkpoint(value, &saved.block.owner);
        }
        if (keep_packed) return saved.inputs[index];
        return l.f.expanded(saved.inputs[index], l.n, width);
    }

    // The publisher visits the independent projections in reverse creation
    // order during backward. Each addition to the shared input gradient
    // rounds to BF16. Keep this diagnostic opt-in until the independent
    // vision gradient trajectories also agree with the publisher.
    pub fn mixerInputGrad(f: *Frame, rows: usize, hidden: usize, comptime count: usize, grads: [count]CT, weights: [count]CT, widths: [count]usize) !CT {
        var dx: ?CT = null;
        for (0..count) |step| {
            const i = if (f.d.decoder_autograd_order) count - 1 - step else step;
            const part = try f.residualProjection(grads[i], weights[i], rows, widths[i], hidden, true);
            if (dx) |prev| {
                dx = try f.add(prev, part);
                f.release(prev);
                f.release(part);
            } else dx = part;
        }
        return dx.?;
    }

    fn weight(l: DecoderLayer, comptime suffix: []const u8) !CT {
        var buf: [192]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "model.layers.{d}." ++ suffix, .{l.layer});
        return l.f.own(try gpt.getModelWeight(l.f.d.cb, l.config, key));
    }
    fn rms(l: DecoderLayer, x: CT, w: CT, dy: ?CT, dim: usize) !CT {
        return l.f.norm(x, w, null, dy, dim, l.config.norm_eps, l.config.norm_weight_offset);
    }
    fn recurrent(l: DecoderLayer, x: CT, dy: ?CT) !CT {
        var group = Frame.ProjectionGroup{};
        const f = l.f;
        const c = l.config;
        const kh: usize = c.qwen35_linear_num_key_heads;
        const vh: usize = c.qwen35_linear_num_value_heads;
        const h = c.hidden_size;
        const widths = recurrentWidths(c);
        const tiled = f.d.deltaLayout(l.n, vh) != null;
        const names = .{ "qkv", "z", "b", "a" };
        var weights: [4]CT = undefined;
        var v: [4]CT = undefined;
        inline for (names, 0..) |name, i| {
            weights[i] = try l.weight("linear_attn.in_proj_" ++ name ++ ".weight");
            v[i] = try l.mixerInput(&group, i, x, weights[i], widths[i], dy != null, tiled and i < 2);
        }
        const out = try l.weight("linear_attn.out_proj.weight");
        const state = l.saved;
        const tape: ?Frame.DeltaTape = if (state != null and state.?.save_core)
            .{ .owner = &state.?.block.owner, .core = &state.?.core }
        else
            null;
        const upstream = if (dy) |g| blk: {
            if (tiled) break :blk try f.residualProjection(g, out, l.n, h, vh * 128, true);
            break :blk try f.inputGrad(g, out, l.n, vh * 128, h);
        } else null;
        const result = try f.delta(.{
            .tape = tape,
            .packed_output = tiled,
            .n = l.n,
            .kh = kh,
            .vh = vh,
            .mixed = v[0],
            .z = v[1],
            .b = v[2],
            .a = v[3],
            .conv = try l.weight("linear_attn.conv1d.weight"),
            .log_a = try l.weight("linear_attn.A_log"),
            .bias = try l.weight("linear_attn.dt_bias"),
            .w = try l.weight("linear_attn.norm.weight"),
            .eps = c.norm_eps,
        }, upstream);
        if (dy == null) return f.residualProjection(result.output, out, l.n, vh * 128, h, false);
        return mixerInputGrad(f, l.n, h, 4, result.grad, weights, widths);
    }
    fn full(l: DecoderLayer, x: CT, dy: ?CT) !CT {
        var group = Frame.ProjectionGroup{};
        const f = l.f;
        const c = l.config;
        const n = l.n;
        const heads: usize = c.num_attention_heads;
        const kv: usize = c.effectiveKVHeads();
        const d: usize = c.headDim();
        const h = c.hidden_size;
        const qd = heads * d;
        const kd = kv * d;
        const qw = try l.weight("self_attn.q_proj.weight");
        const kw = try l.weight("self_attn.k_proj.weight");
        const vw = try l.weight("self_attn.v_proj.weight");
        const ow = try l.weight("self_attn.o_proj.weight");
        const qnw = try l.weight("self_attn.q_norm.weight");
        const knw = try l.weight("self_attn.k_norm.weight");
        const qg = try f.reshape(try l.mixerInput(&group, 0, x, qw, 2 * qd, dy != null, false), n * heads, 2 * d);
        const q = try sliced(f, qg, 0, d);
        const gate = try f.reshape(try sliced(f, qg, d, 2 * d), n, qd);
        const k = try l.mixerInput(&group, 1, x, kw, kd, dy != null, false);
        const v = try l.mixerInput(&group, 2, x, vw, kd, dy != null, false);
        const s = c.mrope_section;
        const p = Frame.Attention{ .n = n, .heads = heads, .kv = kv, .dim = d, .rotary = 2 * (s[0] + s[1] + s[2]), .theta = c.rope_theta, .height = @intCast(s[1]), .width = @intCast(s[2]), .pos = l.pos };
        const attention = try f.selfAttention(p, try l.rms(q, qnw, null, d), try l.rms(k, knw, null, d), v, dy != null);
        const mix = attention.output;
        const dg, const dm = try f.activate(.sigmoid, gate, mix, if (dy) |g| try f.inputGrad(g, ow, n, qd, h) else null);
        if (dy == null) return f.residualProjection(dg, ow, n, qd, h, false);
        const dq, const dk, const dv = try f.selfAttentionGrad(p, attention.tape.?, dm.?);
        const joined = try concat(f, try l.rms(q, qnw, dq, d), try f.reshape(dg, n * heads, d), n * heads, d, d);
        return mixerInputGrad(f, n, h, 3, .{
            try f.reshape(joined, n, 2 * qd),
            try f.reshape(try l.rms(k, knw, dk, d), n, kd),
            dv,
        }, .{ qw, kw, vw }, .{ 2 * qd, kd, kd });
    }
    pub fn applyMixer(l: DecoderLayer, x: CT, dy: ?CT) !CT {
        // Reclaim the attention workspace before the MLP or the adjoint.
        var scope = Frame{ .d = l.f.d };
        defer scope.deinit();
        var sub = l;
        sub.f = &scope;
        const result = if (l.config.layerUsesQwen35LinearAttention(l.layer)) try sub.recurrent(x, dy) else try sub.full(x, dy);
        return l.f.own(scope.take(result));
    }
    pub fn apply(l: DecoderLayer, x: CT, dy: ?CT) !CT {
        return l.f.gatedBlock(.{
            .input_norm = try l.weight("input_layernorm.weight"),
            .post_norm = try l.weight("post_attention_layernorm.weight"),
            .gate = try l.weight("mlp.gate_proj.weight"),
            .up = try l.weight("mlp.up_proj.weight"),
            .down = try l.weight("mlp.down_proj.weight"),
            .rows = l.n,
            .hidden = l.config.hidden_size,
            .intermediate = l.config.intermediate_size,
            .eps = l.config.norm_eps,
            .offset = l.config.norm_weight_offset,
        }, l, x, dy, if (l.saved) |s| &s.block else null);
    }
};

pub const Adapter = struct {
    name: []const u8,
    input: usize,
    output: usize,
    rank: usize,
    scale: f32,
    left: CT = undefined,
    right: CT = undefined,
    dense: ?CT = null,
    request_dw: ?CT = null,

    pub fn factors(a: Adapter) Frame.Factors {
        return .{ .left = a.left, .right = a.right, .inputs = a.input, .outputs = a.output, .rank = a.rank, .scale = a.scale };
    }
    pub fn effective(a: Adapter, f: *Frame, base: CT) !CT {
        return f.materialize(a.factors(), base);
    }
    pub fn accumulate(a: *Adapter, f: *Frame, x: CT, dy: CT, n: usize) !void {
        const product = (graph.Linear{ .rows = n, .outputs = a.output, .inputs = a.input }).weightGradient();
        const dw = try f.dot(dy, x, product.m, product.k, product.n, product.transpose_left, false);
        // The publisher projects all images of a state together. Reduce
        // their partial weight adjoints in F32 before a single BF16 cast.
        const dst = if (f.d.projection_math == .bf16) &a.request_dw else &a.dense;
        if (dst.*) |old| {
            const sum = try f.own(try f.d.cb.add(old, dw));
            f.d.cb.free(old);
            dst.* = f.take(sum);
        } else dst.* = f.take(dw);
    }
    pub fn finishRequest(a: *Adapter, f: *Frame) !void {
        const dw = a.request_dw orelse return error.DisconnectedVisionAdapter;
        a.request_dw = null;
        const rounded = try f.publish(try f.own(dw));
        if (a.dense) |old| {
            const sum = try f.add(old, rounded);
            f.d.cb.free(old);
            a.dense = f.take(sum);
        } else a.dense = f.take(rounded);
    }
    pub fn clear(a: *Adapter, cb: *ops.ComputeBackend) void {
        if (a.request_dw) |v| cb.free(v);
        a.request_dw = null;
        if (a.dense) |v| cb.free(v);
        a.dense = null;
    }
};

const Projection = struct {
    weight: CT,
    bias: CT,
    adapter: ?*Adapter,
    rows: usize,
    input: usize,
    output: usize,

    fn forward(p: Projection, f: *Frame, x: CT) !CT {
        return f.project(x, p.weight, p.bias, p.rows, p.input, p.output);
    }
    fn backward(p: Projection, f: *Frame, x: CT, dy: CT) !CT {
        if (p.adapter) |a| try a.accumulate(f, x, dy, p.rows);
        return f.inputGrad(dy, p.weight, p.rows, p.input, p.output);
    }
};

pub const DenseBlock = struct {
    frame: *Frame,
    expand: Projection,
    project: Projection,
    op: Frame.Activation,

    pub fn linear(b: DenseBlock, comptime layer: graph.FeedForward.Layer, x: CT) !CT {
        return @field(b, @tagName(layer)).forward(b.frame, x);
    }
    pub fn linearVjp(b: DenseBlock, comptime layer: graph.FeedForward.Layer, x: CT, dy: CT) !CT {
        return @field(b, @tagName(layer)).backward(b.frame, x, dy);
    }
    pub fn activation(b: DenseBlock, x: CT) !CT {
        return (try b.frame.activate(b.op, x, null, null))[0];
    }
    pub fn activationVjp(b: DenseBlock, x: CT, dy: CT) !CT {
        return (try b.frame.activate(b.op, x, null, dy))[0];
    }
};

// At the first trainable block, when only the final projection is
// adapted, its incoming activation suffices for the weight adjoint.
// The residual and all earlier inputs have no trainable ancestors.
const ProjectionBoundary = struct {
    owner: *Frame,
    saved: ?struct { adapter: *Adapter, input: CT } = null,
};

const VisionLayer = struct {
    boundary: ?*ProjectionBoundary = null,
    f: *Frame,
    adapters: []Adapter,
    c: Model,
    prefix: []const u8,
    n: usize,
    pos: ?CT,

    fn weight(l: VisionLayer, comptime suffix: []const u8) !CT {
        var buf: [192]u8 = undefined;
        const name = try std.fmt.bufPrint(&buf, "{s}." ++ suffix, .{l.prefix});
        return l.f.own(try l.f.d.cb.getWeight(name));
    }
    fn projection(l: VisionLayer, comptime module: []const u8, rows: usize, input: usize, output: usize) !Projection {
        var buf: [192]u8 = undefined;
        const name = try std.fmt.bufPrint(&buf, "{s}." ++ module ++ ".weight", .{l.prefix});
        const w = try l.weight(module ++ ".weight");
        const a: ?*Adapter = for (l.adapters) |*item| {
            if (std.mem.eql(u8, name, item.name)) break item;
        } else null;
        return .{ .weight = if (a) |item| try item.effective(l.f, w) else w, .bias = try l.weight(module ++ ".bias"), .adapter = a, .rows = rows, .input = input, .output = output };
    }
    fn norm(l: VisionLayer, x: CT, comptime name: []const u8, dy: ?CT) !CT {
        return l.f.norm(x, try l.weight(name ++ ".weight"), try l.weight(name ++ ".bias"), dy, l.c.vision_hidden_size, 1e-6, 0);
    }
    fn run(l: VisionLayer, x: CT, dy: ?CT, comptime merge: bool) !CT {
        const f = l.f;
        const area: usize = l.c.vision_spatial_merge_size * l.c.vision_spatial_merge_size;
        const h: usize = l.c.vision_hidden_size;
        const k = if (merge) h * area else h;
        const size = if (merge) k else l.c.vision_intermediate_size;
        const rows = if (merge) l.n / area else l.n;
        const prefix = if (merge) "" else "mlp.";
        const name = if (merge) "norm" else "norm2";
        const heads = l.c.vision_num_attention_heads;
        const p = if (!merge) Frame.Attention{ .n = l.n, .heads = heads, .kv = heads, .dim = h / heads, .rotary = h / heads, .theta = 10000, .height = -1, .width = 0, .pos = l.pos orelse return error.InvalidShape } else undefined;
        const V = graph.regions.Vision;
        var reg = std.EnumArray(V, CT).initUndefined();
        reg.set(.x, x);
        if (dy) |g| reg.set(.dy, g);
        const qkv = if (!merge) try l.projection("attn.qkv", l.n, h, h * 3) else undefined;
        const out = if (!merge) try l.projection("attn.proj", l.n, h, h) else undefined;
        const dense = DenseBlock{
            .frame = f,
            .expand = try l.projection(prefix ++ "linear_fc1", rows, k, size),
            .project = try l.projection(prefix ++ "linear_fc2", rows, size, if (merge) l.c.hidden_size else h),
            .op = if (!merge and l.c.vision_use_gelu_tanh) .gelu_tanh else .gelu,
        };
        var saved: ?Frame.Tape = null;
        const forward_only_sdpa = f.d.vision_sdpa and dy == null;
        const program = &f.d.vision_plans[@intFromBool(merge)][@intFromBool(dy != null)];
        for (program.steps()) |step| {
            const a = reg.get(step.args[0]);
            const b = step.args[1];
            const value = switch (step.op) {
                .affine_norm => if (b == .pre) try l.norm(a, "norm1", null) else try f.reshape(try l.norm(a, name, null), rows, k),
                .affine_norm_vjp => if (b == .pre) try l.norm(a, "norm1", reg.get(step.args[2])) else try l.norm(a, name, reg.get(step.args[2])),
                .dense => switch (b) {
                    .expand => try dense.linear(.expand, a),
                    .project => blk: {
                        if (!merge and l.boundary != null and dense.project.adapter != null and
                            qkv.adapter == null and out.adapter == null and dense.expand.adapter == null)
                        {
                            const boundary = l.boundary.?;
                            boundary.saved = .{
                                .adapter = dense.project.adapter.?,
                                .input = try f.checkpoint(a, boundary.owner),
                            };
                        }
                        break :blk try dense.linear(.project, a);
                    },
                    .qkv => if (merge) return error.InvalidTrainingGraph else try qkv.forward(f, a),
                    .output => if (merge) return error.InvalidTrainingGraph else try out.forward(f, a),
                    else => return error.InvalidTrainingGraph,
                },
                .dense_vjp => blk: {
                    const g = reg.get(step.args[2]);
                    break :blk switch (b) {
                        .expand => try dense.linearVjp(.expand, a, g),
                        .project => try dense.linearVjp(.project, a, g),
                        .qkv => if (merge) return error.InvalidTrainingGraph else try qkv.backward(f, a, g),
                        .output => if (merge) return error.InvalidTrainingGraph else try out.backward(f, a, g),
                        else => return error.InvalidTrainingGraph,
                    };
                },
                .activation => try dense.activation(a),
                .activation_vjp => try dense.activationVjp(a, reg.get(step.args[2])),
                .residual => try f.add(a, reg.get(b)),
                .packed_attention => blk: {
                    if (merge) return error.InvalidTrainingGraph;
                    const q = try sliced(f, a, 0, h);
                    const key = try sliced(f, a, h, 2 * h);
                    const v = try sliced(f, a, 2 * h, 3 * h);
                    defer f.release(q);
                    defer f.release(key);
                    defer f.release(v);
                    if (forward_only_sdpa) break :blk try f.visionForward(p, q, key, v);
                    const attention = try f.selfAttention(p, q, key, v, true);
                    saved = attention.tape;
                    break :blk attention.output;
                },
                .packed_attention_vjp => blk: {
                    if (merge) return error.InvalidTrainingGraph;
                    const dq, const dk, const dv = try f.selfAttentionGrad(p, saved orelse return error.InvalidTrainingGraph, reg.get(step.args[2]));
                    break :blk try concat(f, try concat(f, dq, dk, l.n, h, h), dv, l.n, h * 2, h);
                },
                else => return error.InvalidTrainingGraph,
            };
            reg.set(step.dst, value);
            for (step.args, step.retire) |arg, last| {
                if (!last) continue;
                f.release(reg.get(arg));
                if (arg == .context and !forward_only_sdpa) {
                    const tape = saved orelse return error.InvalidTrainingGraph;
                    tape.release(f);
                    saved = null;
                }
            }
        }
        return reg.get(program.steps()[program.len - 1].dst);
    }
};

pub fn visualPrefix(c: Model) []const u8 {
    return if (std.mem.eql(u8, c.weight_prefix, "language_model")) "visual" else "model.visual";
}

// Only the prefix before the first trainable layer is immutable across
// optimizer steps. Spend the remaining budget on a suffix of decoder
// blocks for one state, so the first backward blocks free space promptly.
pub const ActivationCache = struct {
    owner: Frame,
    limit: usize,
    frozen_bytes: usize = 0,
    peak_bytes: usize = 0,
    prefix_hits: usize = 0,
    saved_blocks: usize = 0,
    compact: bool = false,
    replay_peak_bytes: usize = 0,
    longest_training_rows: usize = 0,

    /// Cache only the immutable, post-block vision residual. On the
    /// compact path it has already been rounded to BF16. The original
    /// wide tensor remains on the request tape when packing makes a copy.
    pub fn storePrefix(cache: *ActivationCache, tape: *Frame, slot: *?CT, x: CT) !void {
        if (slot.* != null) return;
        const element_bytes: usize = if (tape.d.compact_training) @sizeOf(u16) else @sizeOf(f32);
        const bytes = try std.math.mul(usize, kernels.count(x), element_bytes);
        if (bytes > cache.limit - cache.frozen_bytes) return;
        slot.* = try tape.checkpoint(x, &cache.owner);
        cache.frozen_bytes += bytes;
        cache.peak_bytes = @max(cache.peak_bytes, cache.frozen_bytes);
    }

    // Spend the slack in a single replay stripe before the reverse
    // pass. The compact recurrent output avoids an entire triangular
    // solve sequence. Then retain pairs of MLP inputs. Never duplicate
    // values already owned by the optional full-cache suffix.
    pub fn planReplay(c: Model, rows: usize, longest: usize, states: []DecoderLayer.Saved, layout: ?kernels.DeltaTensor) !usize {
        const heads: usize = c.qwen35_linear_num_value_heads;
        // The temporary pool can hold a large stripe between requests.
        // Use only slack common to the current and largest training scan
        // so alternating shapes do not displace that working set.
        var spare = @min(Frame.spareReplayBytes(rows, heads), Frame.spareReplayBytes(@max(rows, longest), heads));
        if (layout) |p| {
            spare = @min(spare, Frame.replay_bytes - p.workspaceBytes());
            if (kernels.DeltaTensor.select(true, longest, heads, Frame.replay_bytes)) |largest|
                spare = @min(spare, Frame.replay_bytes - largest.workspaceBytes());
        }
        if (spare == 0 or !c.qwen35_has_linear_attention) return 0;
        var left = spare;
        const core = if (layout) |p| p.tapeBytes() else try std.math.mul(usize, rows, heads * 128 * @sizeOf(u16));
        var i = states.len;
        while (i > 0 and left >= core) {
            i -= 1;
            if (!c.layerUsesQwen35LinearAttention(i)) continue;
            states[i].save_core = true;
            left -= core;
        }
        const pair = try std.math.mul(usize, rows, @as(usize, c.intermediate_size) * 2 * @sizeOf(u16));
        i = states.len;
        while (i > 0 and left >= pair) {
            i -= 1;
            states[i].block.residual_only = false;
            left -= pair;
        }
        return spare - left;
    }

    pub fn suffix(cache: *ActivationCache, c: Model, rows: usize, layout: ?kernels.DeltaTensor) !usize {
        var used = cache.frozen_bytes;
        var i: usize = c.num_hidden_layers;
        while (i > 0) : (i -= 1) {
            var bytes = try DecoderLayer.savedBytes(c, i - 1, rows);
            if (cache.compact and rows >= 64 and c.layerUsesQwen35LinearAttention(i - 1)) {
                const width = @as(usize, c.qwen35_linear_num_value_heads) * 128;
                bytes = try std.math.add(usize, bytes, if (layout) |p| 2 * p.tapeBytes() else try std.math.mul(usize, rows, width * @sizeOf(f32)));
            }
            // The two packed residual streams are the mandatory block
            // checkpoint. Only charge optional mixer and MLP tensors.
            if (cache.compact) bytes = bytes / 2 - rows * @as(usize, c.hidden_size) * 2;
            if (bytes > cache.limit - used) break;
            used += bytes;
        }
        cache.peak_bytes = @max(cache.peak_bytes, used);
        const blocks = c.num_hidden_layers - i;
        cache.saved_blocks += blocks;
        return blocks;
    }
};

pub const Request = struct {
    a: A,
    d: *kernels.Device,
    c: Model,
    adapters: []Adapter = &.{},
    first: usize = 0,
    cache: ?*ActivationCache = null,
    frozen: []?CT = &.{},
    /// Job-owned frozen rows indexed by the supplied lookup IDs.
    embedding_rows: ?CT = null,

    const Image = struct { pos: CT, n: usize, inputs: []CT, boundary: ?*ProjectionBoundary = null };
    fn vision(j: Request, f: *Frame, image: ?Image, i: usize, x: CT, dy: ?CT) !CT {
        const merge = i == j.c.vision_num_hidden_layers;
        var buf: [100]u8 = undefined;
        const l = VisionLayer{
            .boundary = if (dy == null and i == j.first and image != null) image.?.boundary else null,
            .f = f,
            .c = j.c,
            .adapters = j.adapters,
            .n = if (image) |img| img.n else kernels.count(x) / j.c.vision_hidden_size,
            .pos = if (image) |img| img.pos else null,
            .prefix = if (merge) try std.fmt.bufPrint(&buf, "{s}.merger", .{visualPrefix(j.c)}) else try std.fmt.bufPrint(&buf, "{s}.blocks.{d}", .{ visualPrefix(j.c), i }),
        };
        return if (merge) l.run(x, dy, true) else l.run(x, dy, false);
    }

    pub const Pass = struct {
        hidden: CT,
        norm: CT,
        pos: CT,
        images: []Image,
        merger_input: ?CT,
        visual_rows: usize,
        checkpoints: []CT,
        states: []DecoderLayer.Saved,

        pub fn deinit(pass: *Pass) void {
            for (pass.states) |*state| state.block.owner.deinit();
            pass.* = undefined;
        }
    };

    const Prefix = struct { hidden: CT, pos: CT, images: []Image, merger_input: ?CT, visual_rows: usize };
    pub const Input = struct {
        ids: []const i64,
        tensors: []const Tensor,
        geometry: []const projector.Geometry,
        layout: plan.RequestPlan,
        markers: []const i64,
    };

    /// The adapter graph owns the forward and reverse order. The readout
    /// binding selects features, scores or a supervised input cotangent.
    pub fn execute(j: Request, a: A, tape: *Frame, schedule: *const graph.adapters.Plan, input: Input, backward: bool, readout: anytype) !void {
        if (schedule.input != .multimodal or input.markers.len == 0) return error.InvalidTrainingGraph;
        var previous: i64 = -1;
        for (input.markers) |index| {
            if (index <= previous or index >= input.ids.len) return error.InvalidDeciderReadoutIndex;
            previous = index;
        }
        var prefix: ?Prefix = null;
        var pass: ?Pass = null;
        defer if (pass) |*p| p.deinit();
        var dy: ?CT = null;
        for (schedule.execution(backward)) |node| switch (node.op) {
            .vision => prefix = try j.encode(a, tape, input.ids, input.tensors, input.geometry, input.layout, backward),
            .decoder => pass = try j.decode(a, tape, input.ids.len, prefix orelse return error.InvalidTrainingGraph, backward),
            .readout_vjp => {
                var f = Frame{ .d = j.d };
                defer f.deinit();
                const c = j.c;
                const h = c.hidden_size;
                const cb = j.d.cb;
                const p = pass orelse return error.InvalidTrainingGraph;
                const last = try f.alloc(input.markers.len, h);
                for (input.markers, 0..) |index, i| {
                    if (!try cb.copyRows2D(j.a, last, i, p.hidden, @intCast(index), 1, h)) return error.UnsupportedResidentQwenVision;
                }
                const final = try f.norm(last, p.norm, null, null, h, c.norm_eps, c.norm_weight_offset);
                const seed = try readout.apply(&f, final);
                if (!backward) continue;
                const grad = try f.norm(last, p.norm, null, seed orelse return error.InvalidTrainingGraph, h, c.norm_eps, c.norm_weight_offset);
                dy = try tape.own((try cb.zeroTensor(input.ids.len, h)) orelse return error.UnsupportedOperation);
                for (input.markers, 0..) |index, i| {
                    if (!try cb.copyRows2D(j.a, dy.?, @intCast(index), grad, i, 1, h)) return error.UnsupportedResidentQwenVision;
                }
            },
            .decoder_vjp => dy = try j.decoderVjp(tape, input.layout, &pass.?, dy orelse return error.InvalidTrainingGraph),
            .vision_vjp => try j.visionVjp(tape, input.layout, &pass.?, dy orelse return error.InvalidTrainingGraph),
        };
        if (backward and j.d.projection_math == .bf16) for (j.adapters) |*adapter| {
            var scope = Frame{ .d = j.d };
            defer scope.deinit();
            try adapter.finishRequest(&scope);
        };
    }

    fn encode(j: Request, a: A, tape: *Frame, ids: []const i64, tensors: []const Tensor, geometry: []const projector.Geometry, layout: plan.RequestPlan, retain: bool) !Prefix {
        if (layout.tokenCount() != ids.len or layout.visual_spans.len != geometry.len or tensors.len != geometry.len or
            (j.frozen.len != 0 and (j.frozen.len != tensors.len or j.cache == null))) return error.InvalidInputShape;
        const cb = j.d.cb;
        const c = j.c;
        const h = c.hidden_size;
        const n = ids.len;
        const bf16 = j.d.projection_math == .bf16;
        const pos = try positions(tape, layout.mrope_positions);
        const embedding = j.embedding_rows orelse try tape.own(try gpt.getEmbeddingWeight(cb, c));
        const hidden = try tape.own(try cb.embeddingLookup(embedding, ids, n, h));
        const depth = c.vision_num_hidden_layers;
        const images = try a.alloc(Image, geometry.len);
        // Attention stays image-local. The merger is a single GEMM batch
        // across the request. Splitting its rows changes BF16 accumulation.
        const joint = j.d.bf16_vision and images.len > 1;
        var patch_rows: usize = 0;
        var visual_rows: usize = 0;
        if (joint) {
            for (geometry, layout.visual_spans) |geo, span| {
                patch_rows = try std.math.add(usize, patch_rows, geo.patchCount());
                visual_rows = try std.math.add(usize, visual_rows, span.token_count);
            }
        }
        const merger_input = if (joint) try tape.alloc(patch_rows, c.vision_hidden_size) else null;
        var patch_offset: usize = 0;
        for (images, tensors, geometry, layout.visual_spans, 0..) |*image, img, geo, span, index| {
            const count = geo.patchCount();
            image.* = .{ .n = count, .pos = try positions(tape, try projector.visionPositions(a, geo, c.vision_spatial_merge_size)), .inputs = try a.alloc(CT, if (retain) depth + 1 else 0) };
            if (retain and j.d.compact_training and j.first < depth) {
                image.boundary = try a.create(ProjectionBoundary);
                image.boundary.?.* = .{ .owner = tape };
            }
            const slot = if (j.frozen.len > 0) &j.frozen[index] else null;
            const cached = if (slot) |s| s.* else null;
            var x = if (cached) |entry| try tape.expanded(entry, count, c.vision_hidden_size) else blk: {
                const patch = try upload(tape, img.asFloat32(), count, @intCast(img.shape[2]));
                break :blk try tape.own(try projector.embedTrainingPatches(cb, j.a, c, patch, geo, tape, bf16));
            };
            if (cached != null) j.cache.?.prefix_hits += 1;
            const start = if (cached != null) j.first else 0;
            for (start..depth + 1) |i| {
                try cb.checkExecutionControl();
                var f = Frame{ .d = j.d };
                defer f.deinit();
                var borrowed = false;
                if (i == j.first) if (slot) |s| {
                    try j.cache.?.storePrefix(tape, s, x);
                    // Only a wide, zero-copy hit aliases the cached tensor.
                    borrowed = s.* == x;
                };
                if (i == depth and joint) {
                    if (!try cb.copyRows2D(j.a, merger_input.?, patch_offset, x, 0, count, c.vision_hidden_size)) return error.UnsupportedResidentQwenVision;
                    patch_offset += count;
                    if (!borrowed) tape.release(x);
                    break;
                }
                if (retain) image.inputs[i] = x;
                const out = try j.vision(&f, image.*, i, x, null);
                const saved_input = i == j.first and image.boundary != null and image.boundary.?.saved != null;
                if (!borrowed and (!retain or i < j.first or saved_input)) tape.release(x);
                x = try tape.own(f.take(out));
            }
            if (!joint and !try cb.copyRows2D(j.a, hidden, span.token_offset, x, 0, span.token_count, h)) return error.UnsupportedResidentQwenVision;
        }
        if (merger_input) |input| {
            try cb.checkExecutionControl();
            var f = Frame{ .d = j.d };
            defer f.deinit();
            const merged = try j.vision(&f, null, depth, input, null);
            var offset: usize = 0;
            for (layout.visual_spans) |span| {
                if (!try cb.copyRows2D(j.a, hidden, span.token_offset, merged, offset, span.token_count, h)) return error.UnsupportedResidentQwenVision;
                offset += span.token_count;
            }
            if (!retain) tape.release(input);
        }

        return .{ .hidden = hidden, .pos = pos, .images = images, .merger_input = merger_input, .visual_rows = visual_rows };
    }

    fn decode(j: Request, a: A, tape: *Frame, n: usize, prefix: Prefix, retain: bool) !Pass {
        const cb = j.d.cb;
        const c = j.c;
        const h = c.hidden_size;
        var hidden = prefix.hidden;
        const pos = prefix.pos;
        const visits: usize = c.num_hidden_layers;
        const checkpoints = try a.alloc(CT, if (retain) visits else 0);
        const delta_layout = j.d.deltaLayout(n, c.qwen35_linear_num_value_heads);
        const retained = if (retain and j.cache != null and j.cache.?.limit != 0) try j.cache.?.suffix(c, n, delta_layout) else 0;
        // One F32 checkpoint per block becomes two BF16 streams: the
        // layer input and the post-mixer residual. Keep the original first
        // embedding in its own precision.
        const count = if (retain and j.d.compact_training) visits else retained;
        const first_saved = visits - count;
        const states = try a.alloc(DecoderLayer.Saved, count);
        for (states, 0..) |*s, i| {
            const full = i >= count - retained;
            s.* = .{
                .block = .{ .owner = .{ .d = j.d }, .residual_only = !full },
                .save_projections = full,
                .save_core = full and j.d.compact_training and n >= 64,
            };
        }
        if (count > retained and j.d.compact_training) {
            const longest = if (j.cache) |cache| cache.longest_training_rows else n;
            const used = try ActivationCache.planReplay(c, n, longest, states[0 .. count - retained], delta_layout);
            if (j.cache) |cache| cache.replay_peak_bytes = @max(cache.replay_peak_bytes, used);
        }
        errdefer for (states) |*s| s.block.owner.deinit();
        var bank: Frame.ResidualBank = .{};
        for (0..visits) |i| {
            try cb.checkExecutionControl();
            var f = Frame{ .d = j.d };
            defer f.deinit();
            if (retain) checkpoints[i] = hidden;
            const layer = DecoderLayer{ .f = &f, .config = c, .layer = i, .n = n, .pos = pos, .saved = if (i >= first_saved) &states[i - first_saved] else null };
            if (j.d.compact_training) if (layer.saved) |state| try bank.assign(&state.block, n, h, visits - i);
            const out = try layer.apply(hidden, null);
            if (!retain) cb.free(tape.take(hidden));
            hidden = try tape.own(f.take(out));
        }
        if (j.d.compact_training) {
            const wide = try tape.expanded(hidden, n, h);
            if (wide != hidden) tape.release(hidden);
            hidden = wide;
        }
        const w = try tape.own(try gpt.getModelWeight(cb, c, "model.norm.weight"));

        return .{ .hidden = hidden, .norm = w, .pos = pos, .images = prefix.images, .merger_input = prefix.merger_input, .visual_rows = prefix.visual_rows, .checkpoints = checkpoints, .states = states };
    }

    fn decoderVjp(j: Request, tape: *Frame, layout: plan.RequestPlan, pass: *Pass, seed_hidden: CT) !CT {
        const cb = j.d.cb;
        const c = j.c;
        const n = layout.tokenCount();
        const pos = pass.pos;
        const checkpoints = pass.checkpoints;
        var reverse = try graph.LayerVjp.compile(checkpoints.len, 0, 0, pass.states.len);
        var dy = seed_hidden;
        while (reverse.next()) |instruction| {
            const visit = instruction.index;
            var f = Frame{ .d = j.d };
            defer f.deinit();
            const layer = DecoderLayer{ .f = &f, .config = c, .layer = visit, .n = n, .pos = pos, .saved = if (instruction.saved) |slot| &pass.states[slot] else null };
            const dx = try layer.apply(checkpoints[visit], dy);
            if (layer.saved) |s| {
                s.block.owner.deinit();
                pass.states = pass.states[0 .. pass.states.len - 1];
            }
            cb.free(tape.take(dy));
            cb.free(tape.take(checkpoints[visit]));
            dy = try tape.own(f.take(dx));
        }
        return dy;
    }

    fn visionVjp(j: Request, tape: *Frame, layout: plan.RequestPlan, pass: *Pass, dy: CT) !void {
        const cb = j.d.cb;
        const c = j.c;
        const h = c.hidden_size;
        const images = pass.images;
        const merger_input = pass.merger_input;
        const joint = merger_input != null;
        const visual_rows = pass.visual_rows;
        const depth = c.vision_num_hidden_layers;
        const merged_dx = if (merger_input) |input| blk: {
            var f = Frame{ .d = j.d };
            defer f.deinit();
            const seed = try f.alloc(visual_rows, h);
            var offset: usize = 0;
            for (layout.visual_spans) |span| {
                if (!try cb.copyRows2D(j.a, seed, offset, dy, span.token_offset, span.token_count, h)) return error.UnsupportedResidentQwenVision;
                offset += span.token_count;
            }
            const dx = try j.vision(&f, null, depth, input, seed);
            tape.release(input);
            break :blk try tape.own(f.take(dx));
        } else null;
        var patch_offset: usize = 0;
        for (images, layout.visual_spans) |image, span| {
            if (joint and j.first == depth) break;
            var g = if (merged_dx) |dx|
                try tape.own(try cb.sliceRows2D(j.a, dx, patch_offset, image.n, c.vision_hidden_size))
            else
                try tape.own(try cb.sliceRows2D(j.a, dy, span.token_offset, span.token_count, h));
            patch_offset += image.n;
            const count: usize = if (joint) depth else depth + 1;
            var reverse = try graph.LayerVjp.compile(count, j.first, count, 0);
            while (reverse.next()) |instruction| {
                const i = instruction.index;
                var f = Frame{ .d = j.d };
                defer f.deinit();
                if (instruction.boundary) {
                    if (image.boundary) |boundary| if (boundary.saved) |saved| {
                        const input = try f.expanded(saved.input, image.n, saved.adapter.input);
                        try saved.adapter.accumulate(&f, input, g, image.n);
                        tape.release(saved.input);
                        tape.release(g);
                        break;
                    };
                }
                const dx = try j.vision(&f, image, i, image.inputs[i], g);
                cb.free(tape.take(g));
                g = try tape.own(f.take(dx));
            }
        }
    }
};

/// Row-local markers refer to the packed, unpadded input of each request.
/// Images are shared by the rows in a batch.
pub const ImageBatch = struct {
    ids: []const i64,
    lengths: []const usize,
    markers: []const i64,
    modes: []const u8,
    grids: []const plan.VisionGrid,
    geometry: []const projector.Geometry,
    images: []const Tensor,
    project: bool,
};

const Output = struct {
    a: A,
    dest: []f32,
    weight: ?CT,
    rows: usize,
    hidden: usize,

    pub fn apply(out: Output, frame: *Frame, final: CT) !?CT {
        const values = if (out.weight) |w| try frame.publish(try frame.dot(final, w, out.rows, out.hidden, out.dest.len / out.rows, false, true)) else final;
        const host = try frame.d.cb.toFloat32(values, out.a);
        defer out.a.free(host);
        @memcpy(out.dest, host);
        return null;
    }
};

/// Serving and training must agree on the activation and projection
/// boundaries. Only training records a tape for attention backward.
pub fn configureBf16(d: *kernels.Device, c: Model, backward: bool) !void {
    if (c.vision_num_attention_heads != 0) {
        const dim = c.vision_hidden_size / c.vision_num_attention_heads;
        if (dim != 64 and dim != 72) return error.UnsupportedVisionGeometry;
    }
    d.projection_math = .bf16;
    d.bf16_decoder = true;
    d.bf16_vision = true;
    d.vision_sdpa = true;
    d.enableOnlineAttention(c.headDim(), backward);
    try @import("../ops/cuda/cuda_compute.zig").prepareBf16SourceOperations(d.cb);
}

/// Preserve the unpadded matrix shapes and per-request recurrence of the
/// differentiable forward. Padding and neighbouring requests must never
/// enter either attention or the recurrent state.
pub fn featureRows(cb: *ops.ComputeBackend, a: A, c: Model, batch: ImageBatch) ![]f32 {
    if (batch.lengths.len == 0 or batch.markers.len == 0 or batch.markers.len % batch.lengths.len != 0 or
        batch.ids.len != batch.modes.len or batch.images.len != batch.grids.len or batch.images.len != batch.geometry.len)
        return error.InvalidInputShape;
    var d = try kernels.Device.init(cb);
    defer d.deinit();
    try configureBf16(&d, c, false);
    try d.compute.enableResidentTrainingMath();

    const request = Request{ .a = a, .d = &d, .c = c };
    const schedule = try graph.adapters.Plan.compile(a, .multimodal, .{ .vision = true });
    const decider = @import("../models/decider.zig");
    const weight = if (batch.project) blk: {
        const base = try cb.getWeight(decider.readout_weight);
        defer cb.free(base);
        break :blk try cb.tryRoundBf16F32(base) orelse return error.UnsupportedDeciderBackend;
    } else null;
    defer if (weight) |w| cb.free(w);
    const h = c.hidden_size;
    const width = if (batch.project) decider.max_options else h;
    const result = try a.alloc(f32, try std.math.mul(usize, batch.markers.len, width));
    errdefer a.free(result);
    const questions = batch.markers.len / batch.lengths.len;
    var start: usize = 0;
    for (batch.lengths, 0..) |len, row| {
        if (len > batch.ids.len - start) return error.InvalidInputShape;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var tape = Frame{ .d = &d };
        defer tape.deinit();
        const layout = try plan.buildRequestPlan(arena.allocator(), batch.modes[start..][0..len], batch.grids, c.vision_spatial_merge_size, .{
            .max_input_tokens = len,
            .max_images = batch.images.len,
            .max_visual_tokens = len,
        });
        const out = Output{ .a = a, .dest = result[row * questions * width ..][0 .. questions * width], .weight = weight, .rows = questions, .hidden = h };
        try request.execute(arena.allocator(), &tape, &schedule, .{
            .ids = batch.ids[start..][0..len],
            .tensors = batch.images,
            .geometry = batch.geometry,
            .layout = layout,
            .markers = batch.markers[row * questions ..][0..questions],
        }, false, out);
        start += len;
    }
    if (start != batch.ids.len) return error.InvalidInputShape;
    return result;
}
