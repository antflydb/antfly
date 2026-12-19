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

//! Vision LoRA through the frozen hybrid decoder. A row is unpadded. Only
//! block boundaries survive the forward pass. Backward replays each block
//! with the same projection, rotary, gating and interpolation operations.
const std = @import("std");
const graph = @import("ml").graph.training;
const train = @import("glide_training.zig");
const ops = @import("../ops/ops.zig");
const parallel = @import("../ops/cuda/data_parallel.zig");
const kernels = @import("../ops/cuda/bidirectional_delta_training.zig");
const Frame = kernels.Frame;
const CT = ops.CT;
const A = std.mem.Allocator;
const projector = @import("../architectures/qwen3vl_projector.zig");
const decoder = @import("../architectures/glide_decoder.zig");
const gpt = @import("../architectures/gpt.zig");
const plan = @import("../architectures/qwen3vl_plan.zig");
const factory = @import("../architectures/session_factory.zig");
const glide = @import("../models/glide.zig");
const prompt = @import("../pipelines/glide_prompt.zig");
const Model = @import("../models/gpt.zig").Config;
const Session = @import("../backends/session.zig").Session;
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const controller = @import("seeded_gradient_trainer.zig");
const checkpoint = @import("safetensors_checkpoint.zig");
const Staging = @import("checkpoint_publication.zig").OwnedStagingDir;
const modules = [_][]const u8{ "attn.qkv", "attn.proj", "mlp.linear_fc1", "mlp.linear_fc2", "merger.linear_fc1", "merger.linear_fc2" };

pub fn validateModules(names: []const []const u8) !void {
    for (names, 0..) |name, i| {
        if (!contains(&modules, name) or contains(names[0..i], name)) return error.InvalidGlideVisionModule;
    }
}
fn contains(names: []const []const u8, name: []const u8) bool {
    for (names) |s| if (std.mem.eql(u8, s, name)) return true;
    return false;
}
fn upload(f: *Frame, x: []const f32, r: usize, c: usize) !CT {
    return f.own(try f.d.cb.fromFloat32Shape(x, &.{ @intCast(r), @intCast(c) }));
}
fn positions(f: *Frame, x: []const u32) !CT {
    return upload(f, @ptrCast(x), 1, x.len);
}
fn sliced(f: *Frame, x: CT, start: usize, end: usize) !CT {
    return f.own(try f.d.cb.sliceLastDim(x, start, end));
}
fn concat(f: *Frame, x: CT, y: CT, r: usize, a: usize, b: usize) !CT {
    return f.own(try f.d.cb.concat(x, y, r, a, b));
}

const DecoderLayer = struct {
    f: *Frame,
    config: Model,
    layer: usize,
    n: usize,
    pos: CT,

    fn weight(l: DecoderLayer, comptime suffix: []const u8) !CT {
        var buf: [192]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "model.layers.{d}." ++ suffix, .{l.layer});
        return l.f.own(try gpt.getModelWeight(l.f.d.cb, l.config, key));
    }
    fn rms(l: DecoderLayer, x: CT, w: CT, dy: ?CT, dim: usize) !CT {
        return l.f.norm(x, w, null, dy, dim, l.config.norm_eps, l.config.norm_weight_offset);
    }
    fn recurrent(l: DecoderLayer, x: CT, dy: ?CT) !CT {
        const f = l.f;
        const c = l.config;
        const kh: usize = c.qwen35_linear_num_key_heads;
        const vh: usize = c.qwen35_linear_num_value_heads;
        const h = c.hidden_size;
        const widths = [_]usize{ (2 * kh + vh) * 128, vh * 128, vh, vh };
        const names = .{ "qkv", "z", "b", "a" };
        var weights: [4]CT = undefined;
        var v: [4]CT = undefined;
        inline for (names, 0..) |name, i| {
            weights[i] = try l.weight("linear_attn.in_proj_" ++ name ++ ".weight");
            v[i] = try f.project(x, weights[i], null, l.n, h, widths[i]);
        }
        const out = try l.weight("linear_attn.out_proj.weight");
        const result = try f.delta(.{ .n = l.n, .kh = kh, .vh = vh, .mixed = v[0], .z = v[1], .b = v[2], .a = v[3], .conv = try l.weight("linear_attn.conv1d.weight"), .log_a = try l.weight("linear_attn.A_log"), .bias = try l.weight("linear_attn.dt_bias"), .w = try l.weight("linear_attn.norm.weight"), .eps = c.norm_eps }, if (dy) |g| try f.inputGrad(g, out, l.n, vh * 128, h) else null);
        if (dy == null) return f.project(result.output, out, null, l.n, vh * 128, h);
        var dx: ?CT = null;
        for (result.grad, weights, widths) |g, w, width| {
            const part = try f.inputGrad(g, w, l.n, h, width);
            dx = if (dx) |prev| try f.add(prev, part) else part;
        }
        return dx.?;
    }
    fn full(l: DecoderLayer, x: CT, dy: ?CT) !CT {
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
        const qg = try f.reshape(try f.project(x, qw, null, n, h, 2 * qd), n * heads, 2 * d);
        const q = try sliced(f, qg, 0, d);
        const gate = try f.reshape(try sliced(f, qg, d, 2 * d), n, qd);
        const k = try f.project(x, kw, null, n, h, kd);
        const v = try f.project(x, vw, null, n, h, kd);
        const s = c.mrope_section;
        const p = Frame.Attention{ .n = n, .heads = heads, .kv = kv, .dim = d, .rotary = 2 * (s[0] + s[1] + s[2]), .theta = c.rope_theta, .height = @intCast(s[1]), .width = @intCast(s[2]), .pos = l.pos };
        const a = try f.attention(p, try l.rms(q, qnw, null, d), try l.rms(k, knw, null, d), v);
        const mix = try f.attend(p, a);
        const dg, const dm = try f.activate(.sigmoid, gate, mix, if (dy) |g| try f.inputGrad(g, ow, n, qd, h) else null);
        if (dy == null) return f.project(dg, ow, null, n, qd, h);
        const dq, const dk, const dv = try f.attentionGrad(p, a, dm.?);
        const joined = try concat(f, try l.rms(q, qnw, dq, d), try f.reshape(dg, n * heads, d), n * heads, d, d);
        const dx = try f.inputGrad(try f.reshape(joined, n, 2 * qd), qw, n, h, 2 * qd);
        const dxk = try f.inputGrad(try f.reshape(try l.rms(k, knw, dk, d), n, kd), kw, n, h, kd);
        return f.add(try f.add(dx, dxk), try f.inputGrad(dv, vw, n, h, kd));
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
    fn apply(l: DecoderLayer, x: CT, dy: ?CT) !CT {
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
        }, l, x, dy);
    }
};

const Adapter = struct {
    name: []const u8,
    input: usize,
    output: usize,
    rank: usize,
    scale: f32,
    left: CT = undefined,
    right: CT = undefined,
    dense: ?CT = null,
    simulate: bool = false,
    format: @import("qat.zig").Format = .q8_0,
    alpha: f32 = 1,

    fn factors(a: Adapter) Frame.Factors {
        return .{ .left = a.left, .right = a.right, .inputs = a.input, .outputs = a.output, .rank = a.rank, .scale = a.scale };
    }
    fn effective(a: Adapter, f: *Frame, base: CT) !CT {
        if (a.simulate) return f.own(try @import("qat.zig").mergedOperand(f.d.compute.allocator, f.d.cb, base, a.left, a.right, .{ .name = a.name, .rows = a.output, .cols = a.input, .alpha = a.alpha, .rank = a.rank }, a.format, .bf16, false));
        return f.materialize(a.factors(), base);
    }
    fn accumulate(a: *Adapter, f: *Frame, x: CT, dy: CT, n: usize) !void {
        const product = (graph.Linear{ .rows = n, .outputs = a.output, .inputs = a.input }).weightGradient();
        const dw = try f.dot(dy, x, product.m, product.k, product.n, product.transpose_left, false);
        if (a.dense) |old| {
            const sum = try f.add(old, dw);
            f.d.cb.free(old);
            a.dense = f.take(sum);
        } else a.dense = f.take(dw);
    }
    fn clear(a: *Adapter, cb: *ops.ComputeBackend) void {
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

const DenseBlock = struct {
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

const VisionLayer = struct {
    f: *Frame,
    adapters: []Adapter,
    c: Model,
    prefix: []const u8,
    n: usize,
    pos: CT,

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
        const p = if (!merge) Frame.Attention{ .n = l.n, .heads = heads, .kv = heads, .dim = h / heads, .rotary = h / heads, .theta = 10000, .height = -1, .width = 0, .pos = l.pos } else undefined;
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
        var saved: ?Frame.Heads = null;
        const program = &f.d.vision_plans[@intFromBool(merge)][@intFromBool(dy != null)];
        for (program.steps()) |step| {
            const a = reg.get(step.args[0]);
            const b = step.args[1];
            const value = switch (step.op) {
                .affine_norm => if (b == .pre) try l.norm(a, "norm1", null) else try f.reshape(try l.norm(a, name, null), rows, k),
                .affine_norm_vjp => if (b == .pre) try l.norm(a, "norm1", reg.get(step.args[2])) else try l.norm(a, name, reg.get(step.args[2])),
                .dense => switch (b) {
                    .expand => try dense.linear(.expand, a),
                    .project => try dense.linear(.project, a),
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
                    saved = try f.attention(p, try sliced(f, a, 0, h), try sliced(f, a, h, 2 * h), try sliced(f, a, 2 * h, 3 * h));
                    break :blk try f.attend(p, saved.?);
                },
                .packed_attention_vjp => blk: {
                    if (merge) return error.InvalidTrainingGraph;
                    const dq, const dk, const dv = try f.attentionGrad(p, saved orelse return error.InvalidTrainingGraph, reg.get(step.args[2]));
                    break :blk try concat(f, try concat(f, dq, dk, l.n, h, h), dv, l.n, h * 2, h);
                },
                else => return error.InvalidTrainingGraph,
            };
            reg.set(step.dst, value);
            for (step.args, step.retire) |arg, last| {
                if (!last) continue;
                f.release(reg.get(arg));
                if (arg == .context) {
                    const tape = saved orelse return error.InvalidTrainingGraph;
                    for ([_]CT{ tape.q, tape.k, tape.v, tape.prob }) |item| f.release(item);
                    saved = null;
                }
            }
        }
        return reg.get(program.steps()[program.len - 1].dst);
    }
};

const Row = struct { record: train.Record, digest: [32]u8 };
const Split = struct { file: []const u8, rows: []const Row };
const Job = struct {
    a: A,
    io: std.Io,
    d: *kernels.Device,
    session: Session,
    tok: Tokenizer,
    head: *const glide.Head,
    c: Model,
    adapters: []Adapter,
    first: usize,

    fn load(j: Job, tmp: A, file: []const u8, ids: *train.Digests, training: bool) !Split {
        const bytes = try std.Io.Dir.cwd().readFileAlloc(j.io, file, tmp, .limited(64 * 1024 * 1024));
        var lines = std.mem.tokenizeAny(u8, bytes, "\r\n");
        var rows: std.ArrayList(Row) = .empty;
        var any = false;
        while (lines.next()) |line| {
            const r = try std.json.parseFromSliceLeaky(train.Record, tmp, line, .{});
            var arena = std.heap.ArenaAllocator.init(j.a);
            defer arena.deinit();
            var ex = try train.prepareExample(arena.allocator(), j.a, j.io, file, j.session, j.tok, j.head, r);
            defer ex.deinit(j.a);
            if (training) try ids.put(ex.digest, {}) else if (ids.contains(ex.digest)) return error.OverlappingGlideTrainingSplit;
            any = any or ex.media.count > 0;
            try rows.append(tmp, .{ .record = r, .digest = ex.digest });
        }
        if (rows.items.len == 0) return error.EmptyGlideTrainingSplit;
        if (training and !any) return error.GlideVisionTrainingRequiresImages;
        return .{ .file = file, .rows = rows.items };
    }

    const Image = struct { pos: CT, n: usize, inputs: []CT };
    fn vision(j: Job, f: *Frame, image: Image, i: usize, x: CT, dy: ?CT) !CT {
        const merge = i == j.c.vision_num_hidden_layers;
        var buf: [100]u8 = undefined;
        const l = VisionLayer{ .f = f, .c = j.c, .adapters = j.adapters, .n = image.n, .pos = image.pos, .prefix = if (merge) "model.visual.merger" else try std.fmt.bufPrint(&buf, "model.visual.blocks.{d}", .{i}) };
        return if (merge) l.run(x, dy, true) else l.run(x, dy, false);
    }
    fn row(j: Job, file: []const u8, r: Row, denominator: usize) !train.Metrics {
        var arena = std.heap.ArenaAllocator.init(j.a);
        defer arena.deinit();
        const a = arena.allocator();
        var ex = try train.prepareExample(a, j.a, j.io, file, j.session, j.tok, j.head, r.record);
        defer ex.deinit(j.a);
        if (!std.mem.eql(u8, &ex.digest, &r.digest)) return error.GlideTrainingInputChanged;
        const cb = j.d.cb;
        var tape = Frame{ .d = j.d };
        defer tape.deinit();
        const backward = denominator > 0 and ex.media.count != 0;
        const n = ex.tokens.len;
        const c = j.c;
        const h = c.hidden_size;
        const ids = try a.alloc(i64, n);
        const readout: usize = @intCast(try prompt.packReadoutRow(&j.head.config, ex.tokens, 0, ids, try a.alloc(i64, n)));
        const modes = try a.alloc(u8, n);
        for (ids, modes) |id, *m| m.* = if (id == c.image_token_index) plan.image_modality else plan.text_modality;
        const grids = try a.alloc(plan.VisionGrid, ex.media.count);
        const geometry = try a.alloc(projector.Geometry, grids.len);
        for (ex.media.tensors, grids, geometry) |img, *grid, *geo| {
            geo.* = try decoder.imageGeometry(c, img.dtype, img.shape);
            grid.* = .{ .temporal = 1, .height = @intCast(geo.grid_y), .width = @intCast(geo.grid_x) };
        }
        const layout = try plan.buildRequestPlan(a, modes, grids, c.vision_spatial_merge_size, .{ .max_input_tokens = n, .max_images = grids.len, .max_visual_tokens = n });
        const pos = try positions(&tape, layout.mrope_positions);
        const embedding = try tape.own(try gpt.getEmbeddingWeight(cb, c));
        var hidden = try tape.own(try cb.embeddingLookup(embedding, ids, n, h));
        const depth = c.vision_num_hidden_layers;
        const images = try a.alloc(Image, grids.len);
        for (images, ex.media.tensors, geometry, layout.visual_spans) |*image, img, geo, span| {
            const count = geo.patchCount();
            image.* = .{ .n = count, .pos = try positions(&tape, try projector.visionPositions(a, geo, c.vision_spatial_merge_size)), .inputs = try a.alloc(CT, depth + 1) };
            const patch = try upload(&tape, img.asFloat32(), count, @intCast(img.shape[2]));
            var x = try tape.own(try projector.embedTrainingPatches(cb, j.a, c, patch, geo));
            for (0..depth + 1) |i| {
                var f = Frame{ .d = j.d };
                defer f.deinit();
                image.inputs[i] = x;
                const out = try j.vision(&f, image.*, i, x, null);
                if (!backward or i < j.first) cb.free(tape.take(x));
                x = try tape.own(f.take(out));
            }
            if (!try cb.copyRows2D(j.a, hidden, span.token_offset, x, 0, span.token_count, h)) return error.UnsupportedResidentQwenVision;
        }

        var checkpoints: [88]CT = undefined;
        var skip: ?CT = null;
        for (&checkpoints, 0..) |*saved, i| {
            const step = decoder.layerStep(i, true);
            var f = Frame{ .d = j.d };
            defer f.deinit();
            saved.* = hidden;
            if (step.save_input) skip = hidden;
            const layer = DecoderLayer{ .f = &f, .config = c, .layer = step.layer, .n = n, .pos = pos };
            var out = try layer.apply(hidden, null);
            if (step.interpolate) {
                out = try f.scale(try f.add(out, skip.?), 0.5);
                if (!backward) cb.free(tape.take(skip.?));
                skip = null;
            }
            if (!backward and !step.save_input) cb.free(tape.take(hidden));
            hidden = try tape.own(f.take(out));
        }
        const last = try tape.own(try cb.sliceRows2D(j.a, hidden, readout, 1, h));
        const w = try tape.own(try gpt.getModelWeight(cb, c, "model.norm.weight"));
        const final = try tape.norm(last, w, null, null, h, c.norm_eps, c.norm_weight_offset);
        const values = try cb.toFloat32(final, a);
        const options = r.record.options.len;
        const scores = try a.alloc(f32, options);
        const seed = try a.alloc(f32, options);
        try j.head.applyOptions(values, 1, options, scores);
        const m = try train.objective(scores, options, &.{.{ .options = options, .target = r.record.target }}, j.head.config.temperature, if (backward) seed else null);
        if (!backward) return m;
        const d = try a.alloc(f32, h);
        @memset(d, 0);
        for (seed, 0..) |s, i| for (d, j.head.readout[i * h ..][0..h]) |*v, weight| {
            v.* += s * weight / @as(f32, @floatFromInt(denominator));
        };
        const grad = try tape.norm(last, w, null, try upload(&tape, d, 1, h), h, c.norm_eps, c.norm_weight_offset);
        const zeros = try a.alloc(f32, n * h);
        @memset(zeros, 0);
        var dy = try upload(&tape, zeros, n, h);
        if (!try cb.copyRows2D(j.a, dy, readout, grad, 0, 1, h)) return error.UnsupportedResidentQwenVision;
        var visit: usize = checkpoints.len;
        while (visit != 0) {
            visit -= 1;
            const step = decoder.layerStep(visit, true);
            var f = Frame{ .d = j.d };
            defer f.deinit();
            if (step.interpolate) {
                skip = try tape.own(f.take(try f.scale(dy, 0.5)));
                cb.free(tape.take(dy));
                dy = skip.?;
            }
            const layer = DecoderLayer{ .f = &f, .config = c, .layer = step.layer, .n = n, .pos = pos };
            var dx = try layer.apply(checkpoints[visit], dy);
            if (step.save_input) {
                dx = try f.add(dx, skip.?);
                cb.free(tape.take(skip.?));
                skip = null;
            }
            if (!step.interpolate) cb.free(tape.take(dy));
            cb.free(tape.take(checkpoints[visit]));
            dy = try tape.own(f.take(dx));
        }
        for (images, layout.visual_spans) |image, span| {
            var g = try tape.own(try cb.sliceRows2D(j.a, dy, span.token_offset, span.token_count, h));
            var i: usize = depth + 1;
            while (i > j.first) {
                i -= 1;
                var f = Frame{ .d = j.d };
                defer f.deinit();
                const dx = try j.vision(&f, image, i, image.inputs[i], g);
                cb.free(tape.take(g));
                g = try tape.own(f.take(dx));
            }
        }
        return m;
    }
    fn metrics(j: Job, split: Split, training: bool) !train.Metrics {
        var result = train.Metrics{ .rows = split.rows.len, .nll = 0, .correct = 0 };
        for (split.rows) |r| {
            const m = try j.row(split.file, r, if (training) split.rows.len else 0);
            result.nll += m.nll;
            result.correct += m.correct;
        }
        result.nll /= @as(f64, @floatFromInt(result.rows));
        return result;
    }
};

fn selectedModules(cfg: train.Config) []const []const u8 {
    if (cfg.vision_modules.len != 0) return cfg.vision_modules;
    // GLiDE-27B fc2 has 4304 input columns, fc1 has 1152 and
    // the merger has 4608. Select a full-block default for each format.
    if (cfg.qat) |q| return switch (q.format) {
        .q4_k => &.{"merger.linear_fc2"},
        .q8_0 => &.{"mlp.linear_fc1"},
    };
    return &.{"mlp.linear_fc2"};
}

pub fn preflightQat(a: A, io: std.Io, cfg: train.Config) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const path = try std.fs.path.join(tmp, &.{ cfg.model_dir, "config.json" });
    const data = try std.Io.Dir.cwd().readFileAlloc(io, path, tmp, .limited(16 * 1024 * 1024));
    const c = try @import("../models/gpt.zig").parseConfig(tmp, data);
    _ = try targets(tmp, c, cfg);
}

fn targets(a: A, c: Model, cfg: train.Config) ![]Adapter {
    const requested = selectedModules(cfg);
    if (c.vision_num_hidden_layers == 0 or c.vision_hidden_size == 0 or c.vision_intermediate_size == 0) return error.UnsupportedGlideBackbone;
    const depth = c.vision_num_hidden_layers;
    const h: usize = c.vision_hidden_size;
    const m: usize = c.vision_intermediate_size;
    const k = h * c.vision_spatial_merge_size * c.vision_spatial_merge_size;
    const shapes = [_][2]usize{ .{ h, 3 * h }, .{ h, h }, .{ h, m }, .{ m, h }, .{ k, k }, .{ k, c.hidden_size } };
    var list: std.ArrayList(Adapter) = .empty;
    for ((if (cfg.vision_layers == .all) @as(usize, 0) else depth - 1)..depth + 1) |i| {
        for (modules, shapes, 0..) |name, shape, index| {
            if ((index >= 4) != (i == depth) or !contains(requested, name)) continue;
            if (cfg.qat != null and shape[0] % cfg.qat.?.format.width() != 0) return error.UnalignedQatVisionProjection;
            if (cfg.rank > @min(shape[0], shape[1])) return error.InvalidGlideAdapterConfig;
            const path = if (i == depth) try std.fmt.allocPrint(a, "model.visual.{s}.weight", .{name}) else try std.fmt.allocPrint(a, "model.visual.blocks.{d}.{s}.weight", .{ i, name });
            try list.append(a, .{ .name = path, .input = shape[0], .output = shape[1], .rank = cfg.rank, .scale = cfg.alpha / @as(f32, @floatFromInt(cfg.rank)) });
        }
    }
    return list.items;
}

fn initTrainer(a: A, cb: *ops.ComputeBackend, adapters: []Adapter, cfg: train.Config) !controller.Trainer {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    var params: std.ArrayList(controller.Parameter) = .empty;
    for (adapters, 0..) |item, i| {
        const layer = try @import("lora_adapter_set.zig").LoRALayer.init(tmp, @intCast(i), item.name, item.input, item.output, cfg.rank);
        try params.append(tmp, .{ .name = try std.fmt.allocPrint(tmp, "{s}.lora_A", .{item.name}), .values = layer.A, .dimensions = try tmp.dupe(i32, &.{ @intCast(item.rank), @intCast(item.input) }), .group = 0 });
        try params.append(tmp, .{ .name = try std.fmt.allocPrint(tmp, "{s}.lora_B", .{item.name}), .values = layer.B, .dimensions = try tmp.dupe(i32, &.{ @intCast(item.output), @intCast(item.rank) }), .group = 0 });
    }
    return controller.Trainer.init(a, cb, params.items, .{ .groups = &.{.{ .optimizer = .{ .weight_decay = 0 }, .schedule = .{ .constant = @floatCast(cfg.learning_rate) } }}, .max_grad_norm = 0, .execution = .resident_cuda });
}

fn bind(j: Job, t: *controller.Trainer) void {
    const slots = t.owner.regular_params.items;
    for (j.adapters, 0..) |*item, i| {
        item.left = slots[2 * i].device.?.weight;
        item.right = slots[2 * i + 1].device.?.weight;
    }
}
fn snapshot(j: Job, t: *controller.Trainer, dir: []const u8, file: []const u8, gradients: []const controller.ResidentGradient) !void {
    var arena = std.heap.ArenaAllocator.init(j.a);
    defer arena.deinit();
    const a = arena.allocator();
    try t.ensureHostState(null);
    var tensors: std.ArrayList(checkpoint.NamedTensor) = .empty;
    for (t.owner.regular_params.items, 0..) |slot, i| {
        const shape = try a.alloc(usize, 2);
        for (shape, slot.dims) |*d, v| d.* = @intCast(v);
        try tensors.append(a, .{ .name = slot.name, .shape = shape, .data = slot.weights });
        if (gradients.len != 0) try tensors.append(a, .{ .name = try std.fmt.allocPrint(a, "grad.{s}", .{slot.name}), .shape = shape, .data = try j.d.cb.toFloat32(gradients[i].value.tensor, a) });
    }
    if (gradients.len != 0) for (j.adapters) |item| {
        try tensors.append(a, .{ .name = try std.fmt.allocPrint(a, "grad.{s}", .{item.name}), .shape = try a.dupe(usize, &.{ item.output, item.input }), .data = try j.d.cb.toFloat32(item.dense.?, a) });
    };
    try checkpoint.save(j.a, try std.fs.path.join(a, &.{ dir, file }), tensors.items);
}
fn update(j: Job, t: *controller.Trainer, batch: Split, capture: ?[]const u8) !f64 {
    defer for (j.adapters) |*item| item.clear(j.d.cb);
    var f = Frame{ .d = j.d };
    defer f.deinit();
    const m = try j.metrics(batch, true);
    const slots = t.owner.regular_params.items;
    const gradients = try j.a.alloc(controller.ResidentGradient, slots.len);
    defer j.a.free(gradients);
    for (j.adapters, 0..) |*item, i| {
        if (item.dense == null) {
            for (batch.rows) |r| if (r.record.image_paths.len > 0) return error.DisconnectedVisionAdapter;
            const zeros = try j.a.alloc(f32, item.input * item.output);
            defer j.a.free(zeros);
            @memset(zeros, 0);
            item.dense = f.take(try upload(&f, zeros, item.output, item.input));
        }
        const da, const db = try f.factorGradients(item.factors(), item.dense.?);
        gradients[2 * i] = .{ .name = slots[2 * i].name, .value = .{ .tensor = da } };
        gradients[2 * i + 1] = .{ .name = slots[2 * i + 1].name, .value = .{ .tensor = db } };
    }
    const result = try t.submitResident(t.identity(), @floatCast(m.nll), gradients, null);
    if (!result.optimizer_stepped) return error.MissingGlideOptimizerUpdate;
    bind(j, t);
    if (capture) |dir| {
        var buf: [96]u8 = undefined;
        try snapshot(j, t, dir, try std.fmt.bufPrint(&buf, "step-{d}.safetensors", .{result.identity.optimizer_step}), gradients);
    }
    return m.nll;
}

pub fn run(a: A, io: std.Io, cfg: train.Config, collective: ?*parallel.Group, session: Session, cb: *ops.ComputeBackend, tok: Tokenizer, head: *const glide.Head) !void {
    const c = factory.getGptConfig(session) orelse return error.UnsupportedGlideBackbone;
    if (!head.config.midloop or !c.hasQwen35VisionArchitectureContract() or c.num_hidden_layers != 64 or
        c.qwen35_linear_key_head_dim != 128 or c.qwen35_linear_value_head_dim != 128 or c.qwen35_linear_conv_kernel_dim != 4 or
        c.vision_num_hidden_layers == 0 or c.visionDeepstackVisualIndexes().len != 0) return error.UnsupportedGlideBackbone;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    var d = try kernels.Device.init(cb);
    defer d.deinit();
    try d.compute.enableResidentTrainingMath();
    const adapters = try targets(tmp, c, cfg);
    const first = if (std.mem.startsWith(u8, adapters[0].name, "model.visual.merger.")) c.vision_num_hidden_layers else if (cfg.vision_layers == .all) 0 else c.vision_num_hidden_layers - 1;
    const j = Job{ .a = a, .io = io, .d = &d, .c = c, .tok = tok, .session = session, .head = head, .adapters = adapters, .first = first };
    var ids = train.Digests.init(tmp);
    const global = try j.load(tmp, cfg.train_file, &ids, true);
    const evaluation = try j.load(tmp, cfg.eval_file, &ids, false);
    // Validate the complete ordered input before any rank starts its local
    // forward. A shard may contain only text, even when the global job
    // contains images. It must still submit every zero factor gradient.
    const world: parallel.World = if (collective) |group| group.world else .{};
    if (global.rows.len % world.size != 0) return error.TrainingBatchNotDivisibleByWorldSize;
    var digest = std.crypto.hash.sha2.Sha256.init(.{});
    digest.update(std.mem.sliceAsBytes(head.readout));
    for ([_]Split{ global, evaluation }) |split| {
        digest.update(std.mem.asBytes(&split.rows.len));
        for (split.rows) |r| {
            digest.update(&r.digest);
            digest.update(std.mem.asBytes(&r.record.target));
        }
    }
    const identity = digest.finalResult();
    if (collective) |group| try group.agree(&d.compute.ctx, identity);
    const local = try tmp.alloc(Row, global.rows.len / world.size);
    for (local, 0..) |*r, i| r.* = global.rows[world.rank + i * world.size];
    const training = Split{ .file = global.file, .rows = local };
    if (cfg.qat) |q| {
        try q.check(cfg.epochs * try std.math.divCeil(usize, training.rows.len, cfg.batch_size));
        for (adapters) |*item| {
            item.alpha = cfg.alpha;
            item.format = q.format;
            item.simulate = true;
        }
    }
    var t = try initTrainer(a, cb, adapters, cfg);
    t.collective = collective;
    defer t.deinit();
    bind(j, &t);
    var stage = try Staging.create(a, io, cfg.output_dir, "training");
    defer stage.deinit();
    if (cfg.capture_trajectory) try snapshot(j, &t, stage.path, "initial.safetensors", &.{});
    const initial_train = try train.globalMetrics(collective, &d.compute.ctx, try j.metrics(training, false));
    const initial_eval = try j.metrics(evaluation, false);
    var losses: std.ArrayList(f64) = .empty;
    const update_window = try @import("cuda_training_window.zig").Window.begin(&d.compute.ctx);
    for (0..cfg.epochs) |_| {
        var start: usize = 0;
        while (start < training.rows.len) : (start += cfg.batch_size) {
            const batch = Split{ .file = training.file, .rows = training.rows[start..@min(start + cfg.batch_size, training.rows.len)] };
            if (cfg.qat) |q| for (adapters) |*item| {
                item.simulate = q.active(t.identity().optimizer_step);
            };
            const loss = try update(j, &t, batch, if (cfg.capture_trajectory) stage.path else null);
            try losses.append(tmp, if (collective) |group| try group.meanLoss(&d.compute.ctx, loss) else loss);
        }
    }
    try update_window.finish(&d.compute.ctx, losses.items.len);
    if (collective) |group| try group.agree(&d.compute.ctx, try t.stateFingerprint(identity, null));
    if (cfg.qat != null) for (adapters) |*item| {
        item.simulate = true;
    };
    const final_train = try train.globalMetrics(collective, &d.compute.ctx, try j.metrics(training, false));
    const final_eval = try j.metrics(evaluation, false);
    if (world.rank != 0) return;
    try snapshot(j, &t, stage.path, "adapter_model.safetensors", &.{});
    const names = try tmp.alloc([]const u8, adapters.len);
    for (adapters, names) |item, *name| name.* = item.name;
    const report = try std.json.Stringify.valueAlloc(tmp, .{
        .backend = "cuda",
        .trainer = "zig",
        .world_size = world.size,
        .training_metrics = "global",
        .method = "lora",
        .target = "vision",
        .backbone = "decoder",
        .vision_layers = cfg.vision_layers,
        .vision_modules = selectedModules(cfg),
        .target_weights = names,
        .rank = cfg.rank,
        .alpha = cfg.alpha,
        .projection_dtype = "bf16",
        .readout_dtype = "f32",
        .quantization = "none",
        .qat = cfg.qat,
        .qat_updates = if (cfg.qat) |q| q.count(losses.items.len) else 0,
        .updates = losses.items.len,
        .step_nll = losses.items,
        .initial_train = initial_train,
        .initial_eval = initial_eval,
        .final_train = final_train,
        .final_eval = final_eval,
        .attention_kernel = "cuda_f32",
        .trajectory_dense_gradient = "F32 cotangent of BF16 effective weights, summed over the mean batch loss",
    }, .{ .whitespace = .indent_2 });
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = try std.fs.path.join(tmp, &.{ stage.path, "report.json" }), .data = report });
    try stage.publish(cfg.output_dir);
    std.debug.print("GLiDE CUDA vision LoRA, {d} updates, train NLL {d:.5} -> {d:.5}, eval NLL {d:.5} -> {d:.5}\n", .{ losses.items.len, initial_train.nll, final_train.nll, initial_eval.nll, final_eval.nll });
}

test "QAT GLiDE CUDA vision validates the selected width before weight loading" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const a = std.testing.allocator;
    const io = std.testing.io;
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const config = try std.json.Stringify.valueAlloc(a, .{ .model_type = "qwen3_5", .text_config = .{ .hidden_size = 5120 }, .vision_config = .{ .hidden_size = 1152, .depth = 27, .spatial_merge_size = 2, .intermediate_size = 4304 } }, .{});
    defer a.free(config);
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = config });
    var cfg = train.Config{ .model_dir = path, .output_dir = "run", .train_file = "train", .eval_file = "eval", .method = .lora, .target = .vision, .qat = .{ .format = .q8_0 } };
    try std.testing.expectEqualStrings("mlp.linear_fc1", selectedModules(cfg)[0]);
    try preflightQat(a, io, cfg);
    cfg.qat.?.format = .q4_k;
    try std.testing.expectEqualStrings("merger.linear_fc2", selectedModules(cfg)[0]);
    try preflightQat(a, io, cfg);
    cfg.vision_modules = &.{"mlp.linear_fc1"};
    try std.testing.expectError(error.UnalignedQatVisionProjection, preflightQat(a, io, cfg));
    cfg.qat.?.format = .q8_0;
    cfg.vision_modules = &.{"mlp.linear_fc2"};
    try std.testing.expectError(error.UnalignedQatVisionProjection, preflightQat(a, io, cfg));
}

test "GLiDE CUDA vision selects every projection once and rejects invalid jobs" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var cfg = train.Config{ .model_dir = "base", .output_dir = "run", .train_file = "train", .eval_file = "eval", .method = .lora, .target = .vision };
    var c: Model = .{};
    c.vision_hidden_size = 1152;
    c.vision_num_hidden_layers = 27;
    c.vision_spatial_merge_size = 2;
    c.hidden_size = 5120;
    c.vision_intermediate_size = 4304;
    const one = try targets(arena.allocator(), c, cfg);
    try std.testing.expectEqual(1, one.len);
    try std.testing.expectEqualStrings("model.visual.blocks.26.mlp.linear_fc2.weight", one[0].name);
    cfg.vision_layers = .all;
    cfg.vision_modules = &modules;
    const all = try targets(arena.allocator(), c, cfg);
    try std.testing.expectEqual(110, all.len);
    try std.testing.expectEqualStrings("model.visual.merger.linear_fc2.weight", all[109].name);
    try std.testing.expectEqual(4608, all[109].input);
    try std.testing.expectError(error.InvalidGlideVisionModule, validateModules(&.{ "attn.qkv", "attn.qkv" }));
    try std.testing.expectError(error.InvalidGlideVisionModule, validateModules(&.{"linear_fc1"}));
}

fn testData(f: *Frame, n: usize, phase: usize) !CT {
    const a = std.testing.allocator;
    const values = try a.alloc(f32, n);
    defer a.free(values);
    for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt((i * 59 + phase * 23 + i * i % 53) % 349)) * 0.18) * 0.6;
    return upload(f, values, 1, n);
}
fn inner(f: *Frame, x: CT, y: CT) !f64 {
    const a = std.testing.allocator;
    const xs = try f.d.cb.toFloat32(x, a);
    defer a.free(xs);
    const ys = try f.d.cb.toFloat32(y, a);
    defer a.free(ys);
    var sum: f64 = 0;
    for (xs, ys) |u, v| sum += @as(f64, u) * v;
    return sum;
}

test "GLiDE CUDA hybrid adjoints match directional differences for repeated heads and four causal taps" {
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(std.testing.allocator);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    var f = Frame{ .d = &d };
    defer f.deinit();
    const n = 6;
    const v = 3;
    const k = 1;
    const w = (2 * k + v) * 128;
    const p = Frame.Delta{ .n = n, .kh = k, .vh = v, .mixed = try testData(&f, n * w, 1), .z = try testData(&f, n * v * 128, 2), .a = try testData(&f, n * v, 3), .b = try testData(&f, n * v, 4), .conv = try testData(&f, w * 4, 5), .log_a = try testData(&f, v, 6), .bias = try testData(&f, v, 7), .w = try testData(&f, 128, 8), .eps = 1e-6 };
    const dy = try testData(&f, n * v * 128, 9);
    const gradients = (try f.delta(p, dy)).grad;
    const eps = 0.002;
    inline for (.{ "mixed", "z", "b", "a" }, 0..) |field, i| {
        const base = @field(p, field);
        const tangent = try testData(&f, kernels.count(base), 13 + i);
        var pair: [2]f64 = undefined;
        for ([_]f32{ eps, -eps }, 0..) |sign, j| {
            var probe = p;
            @field(probe, field) = try f.add(base, try f.scale(tangent, sign));
            pair[j] = try inner(&f, (try f.delta(probe, null)).output, dy);
        }
        const numeric = (pair[0] - pair[1]) / (2 * eps);
        const analytic = try inner(&f, gradients[i], tangent);
        try std.testing.expectApproxEqAbs(numeric, analytic, 0.001 + 0.003 * @abs(numeric));
    }
    const pos = [_]u32{ 0, 1, 2, 3, 4, 5, 0, 1, 1, 2, 3, 4, 0, 1, 2, 1, 3, 4 };
    const att = Frame.Attention{ .n = n, .heads = v, .kv = k, .dim = 16, .rotary = 12, .theta = 10000, .height = 2, .width = 2, .pos = try positions(&f, &pos) };
    const inputs = [_]CT{ try testData(&f, n * v * 16, 21), try testData(&f, n * k * 16, 22), try testData(&f, n * k * 16, 23) };
    const seed = try testData(&f, n * v * 16, 24);
    const heads = try f.attention(att, inputs[0], inputs[1], inputs[2]);
    const grads = try f.attentionGrad(att, heads, seed);
    for (inputs, grads, 0..) |base, g, i| {
        const t = try testData(&f, kernels.count(base), 25 + i);
        var pair: [2]f64 = undefined;
        for ([_]f32{ eps, -eps }, 0..) |sign, j| {
            var probe = inputs;
            probe[i] = try f.add(base, try f.scale(t, sign));
            const h = try f.attention(att, probe[0], probe[1], probe[2]);
            pair[j] = try inner(&f, try f.attend(att, h), seed);
        }
        try std.testing.expectApproxEqAbs((pair[0] - pair[1]) / (2 * eps), try inner(&f, g, t), 0.001);
    }
}

test "GLiDE CUDA vision factor gradients cross the resident optimizer boundary" {
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    try d.compute.enableResidentTrainingMath();
    var f = Frame{ .d = &d };
    defer f.deinit();
    const cfg = train.Config{ .model_dir = "base", .output_dir = "out", .train_file = "train", .eval_file = "eval", .method = .lora, .target = .vision, .rank = 2, .alpha = 4, .learning_rate = 0.001 };
    var adapters = [_]Adapter{.{ .name = "model.visual.merger.linear_fc2.weight", .input = 8, .output = 4, .rank = cfg.rank, .scale = 2 }};
    var t = try initTrainer(a, &cb, &adapters, cfg);
    defer t.deinit();
    const slots = t.owner.regular_params.items;
    const left = slots[0].device.?.weight;
    const right = slots[1].device.?.weight;
    const step = try f.reshape(try testData(&f, 32, 17), 4, 8);
    const expected_a = try f.factorGradient(try f.dot(right, step, 2, 4, 8, true, false), 2);
    const expected_b = try f.factorGradient(try f.dot(step, left, 4, 8, 2, false, true), 2);
    adapters[0].left = left;
    adapters[0].right = right;
    const da, const db = try f.factorGradients(adapters[0].factors(), step);
    for ([_]CT{ da, db }, [_]CT{ expected_a, expected_b }) |actual, expected| {
        const x = try cb.toFloat32(actual, a);
        defer a.free(x);
        const y = try cb.toFloat32(expected, a);
        defer a.free(y);
        try std.testing.expectEqualSlices(f32, y, x);
    }
    const result = try t.submitResident(t.identity(), 0.5, &.{
        .{ .name = slots[0].name, .value = .{ .tensor = da } },
        .{ .name = slots[1].name, .value = .{ .tensor = db } },
    }, null);
    try std.testing.expect(result.optimizer_stepped);
    try t.ensureHostState(null);
    for (t.owner.regular_params.items[1].weights) |value| try std.testing.expectApproxEqAbs(@as(f32, 0.001), @abs(value), 1e-6);
}

test "GLiDE CUDA vision shared block matches directional derivatives for inputs and both adapter weights" {
    const a = std.testing.allocator;
    var device = try @import("../graph/resident_training_fixture.zig").CudaDevice.init(a);
    defer device.deinit();
    var cb = device.backend.computeBackend();
    var d = try kernels.Device.init(&cb);
    defer d.deinit();
    try d.compute.enableResidentTrainingMath();
    for ([_]Frame.Activation{ .gelu_tanh, .gelu }) |op| {
        var f = Frame{ .d = &d };
        defer f.deinit();
        var expand = Adapter{ .name = "expand", .input = 8, .output = 16, .rank = 2, .scale = 1 };
        var project = Adapter{ .name = "project", .input = 16, .output = 4, .rank = 2, .scale = 1 };
        defer expand.clear(&cb);
        defer project.clear(&cb);
        const block = DenseBlock{
            .frame = &f,
            .op = op,
            .expand = .{
                .weight = try f.reshape(try testData(&f, 16 * 8, 1), 16, 8),
                .bias = try testData(&f, 16, 2),
                .adapter = &expand,
                .rows = 3,
                .input = 8,
                .output = 16,
            },
            .project = .{
                .weight = try f.reshape(try testData(&f, 4 * 16, 3), 4, 16),
                .bias = try testData(&f, 4, 4),
                .adapter = &project,
                .rows = 3,
                .input = 16,
                .output = 4,
            },
        };
        const x = try f.reshape(try testData(&f, 24, 5), 3, 8);
        const dy = try f.reshape(try testData(&f, 12, 6), 3, 4);
        const dx = try graph.FeedForward.run(.backward, block, x, dy);
        // Perturb the effective weights directly. This isolates dW before
        // the separate conversion to low-rank factor gradients.
        for ([_]CT{ dx, expand.dense.?, project.dense.? }, 0..) |grad, i| {
            const rows = [_]usize{ 3, 16, 4 };
            const cols = [_]usize{ 8, 8, 16 };
            const tangent = try f.reshape(try testData(&f, kernels.count(grad), 7 + i), rows[i], cols[i]);
            const eps = 0.002;
            var pair: [2]f64 = undefined;
            for ([_]f32{ eps, -eps }, 0..) |sign, side| {
                var trial = block;
                var input = x;
                const slot = switch (i) {
                    0 => &input,
                    1 => &trial.expand.weight,
                    else => &trial.project.weight,
                };
                slot.* = try f.add(slot.*, try f.scale(tangent, sign));
                pair[side] = try inner(&f, try graph.FeedForward.run(.forward, trial, input, {}), dy);
            }
            const numeric = (pair[0] - pair[1]) / (2 * eps);
            try std.testing.expectApproxEqAbs(numeric, try inner(&f, grad, tangent), 0.001 + 0.003 * @abs(numeric));
        }
    }
}
