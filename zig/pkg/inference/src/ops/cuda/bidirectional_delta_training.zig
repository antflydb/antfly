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

//! Layer-scoped storage for checkpointed training. Frozen projections keep
//! their inference layout. Only activations, cotangents and factors are F32.
const std = @import("std");
const graph = @import("ml").graph.training;
const regions = graph.regions;
const ops = @import("../ops.zig");
const cuda = @import("cuda_compute.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const CT = ops.CT;
const tensor = cuda.tensorFromCt;
const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.bidirectional_delta_training).image;
}, catalog.bidirectional_delta_training_entries);

pub const Device = struct {
    cb: *ops.ComputeBackend,
    compute: *cuda.CudaCompute,
    program: Program = .{},
    vision_plans: [2][2]regions.Program(regions.Vision),
    adapter_forward: regions.Program(regions.DenseAdapter),
    adapter_backward: regions.Program(regions.DenseAdapter),
    block_forward: regions.Program(regions.Block),
    block_backward: regions.Program(regions.Block),
    heads_forward: regions.Program(regions.Heads),
    heads_backward: regions.Program(regions.Heads),
    delta_forward: regions.Program(regions.Delta),
    delta_backward: regions.Program(regions.Delta),

    pub fn init(cb: *ops.ComputeBackend) !Device {
        if (!cb.isDirect(.cuda)) return error.ExpectedCudaBackend;
        const compute: *cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
        var d = Device{
            .cb = cb,
            .compute = compute,
            .vision_plans = .{
                .{ try regions.vision(compute.allocator, false, false), try regions.vision(compute.allocator, false, true) },
                .{ try regions.vision(compute.allocator, true, false), try regions.vision(compute.allocator, true, true) },
            },
            .adapter_forward = try regions.denseAdapter(compute.allocator, false),
            .adapter_backward = try regions.denseAdapter(compute.allocator, true),
            .block_forward = try regions.gatedBlock(compute.allocator, false),
            .block_backward = try regions.gatedBlock(compute.allocator, true),
            .heads_forward = try regions.heads(compute.allocator, false),
            .heads_backward = try regions.heads(compute.allocator, true),
            .delta_forward = try regions.delta(compute.allocator, false),
            .delta_backward = try regions.delta(compute.allocator, true),
        };
        _ = try cuda.trainingBlas(d.compute);
        try d.program.init(&d.compute.ctx);
        return d;
    }
    pub fn deinit(d: *Device) void {
        d.program.deinit(&d.compute.ctx);
    }
};

pub fn count(x: CT) usize {
    return tensor(x).elem_count;
}
fn ptr(x: ?CT) u64 {
    return if (x) |v| tensor(v).buffer.ptr else 0;
}
fn size(n: usize) !u32 {
    return std.math.cast(u31, n) orelse error.InvalidShape;
}
fn blocks(n: usize) usize {
    return (n + 255) / 256;
}
fn check(x: CT, n: usize) !void {
    try cuda.ensureF32(tensor(x));
    if (count(x) != n or n == 0 or n > std.math.maxInt(i32) or tensor(x).buffer.len < n * 4) return error.InvalidShape;
}

pub const Frame = struct {
    d: *Device,
    owned: std.ArrayList(CT) = .empty,

    pub fn deinit(f: *Frame) void {
        while (f.owned.pop()) |v| f.d.cb.free(v);
        f.owned.deinit(f.d.compute.allocator);
    }
    pub fn own(f: *Frame, x: CT) !CT {
        errdefer f.d.cb.free(x);
        try f.owned.append(f.d.compute.allocator, x);
        return x;
    }
    pub fn take(f: *Frame, x: CT) CT {
        const i = std.mem.indexOfScalar(CT, f.owned.items, x) orelse unreachable;
        return f.owned.swapRemove(i);
    }
    pub fn release(f: *Frame, x: CT) void {
        f.d.cb.free(f.take(x));
    }
    pub fn alloc(f: *Frame, r: usize, c: usize) !CT {
        _ = try size(try std.math.mul(usize, r, c));
        if (r == 0 or c == 0) return error.InvalidShape;
        return f.own((try f.d.cb.allocUninitF32Shape(&.{ @intCast(r), @intCast(c) })) orelse return error.UnsupportedOperation);
    }
    fn launch(f: *Frame, entry: Program.Entry, grid: usize, threads: u32, values: anytype) !void {
        var args = values;
        var refs: [values.len]?*anyopaque = undefined;
        inline for (0..values.len) |i| {
            comptime if (@sizeOf(@TypeOf(values[i])) != 4 and @sizeOf(@TypeOf(values[i])) != 8) @compileError("unexpected CUDA ABI");
            refs[i] = @ptrCast(&args[i]);
        }
        try f.d.program.launch(&f.d.compute.ctx, entry, try size(grid), 1, threads, &refs);
    }
    pub fn reshape(f: *Frame, x: CT, r: usize, c: usize) !CT {
        return f.own((try f.d.cb.reshape2d(x, r, c)) orelse return error.InvalidShape);
    }
    pub fn add(f: *Frame, x: CT, y: CT) !CT {
        return f.own(try f.d.cb.add(x, y));
    }
    pub fn scale(f: *Frame, x: CT, s: f32) !CT {
        return f.own((try f.d.cb.multiplyScalar(x, s)) orelse return error.UnsupportedOperation);
    }
    pub const Factors = struct {
        left: CT,
        right: CT,
        inputs: usize,
        outputs: usize,
        rank: usize,
        scale: f32,
    };

    pub fn materialize(f: *Frame, factors: Factors, base: CT) !CT {
        var reg = std.EnumArray(regions.DenseAdapter, CT).initUndefined();
        reg.set(.left, factors.left);
        reg.set(.right, factors.right);
        reg.set(.base, base);
        for (f.d.adapter_forward.steps()) |step| {
            const lhs = reg.get(step.args[0]);
            const rhs = reg.get(step.args[1]);
            reg.set(step.dst, switch (step.op) {
                .matrix_product => try f.dot(lhs, rhs, factors.outputs, factors.rank, factors.inputs, false, false),
                .add_low_rank_bf16 => blk: {
                    try f.effective(rhs, lhs, factors.scale);
                    break :blk lhs;
                },
                else => return error.InvalidTrainingGraph,
            });
        }
        return reg.get(.effective);
    }

    pub fn factorGradients(f: *Frame, factors: Factors, dw: CT) ![2]CT {
        var reg = std.EnumArray(regions.DenseAdapter, CT).initUndefined();
        reg.set(.left, factors.left);
        reg.set(.right, factors.right);
        reg.set(.dw, dw);
        for (f.d.adapter_backward.steps()) |step| {
            const lhs = reg.get(step.args[0]);
            reg.set(step.dst, switch (step.op) {
                .linear_weight_vjp => try f.dot(lhs, reg.get(step.args[1]), factors.rank, factors.outputs, factors.inputs, true, false),
                .linear => try f.dot(lhs, reg.get(step.args[1]), factors.outputs, factors.inputs, factors.rank, false, true),
                .gradient_scale => try f.factorGradient(lhs, factors.scale),
                else => return error.InvalidTrainingGraph,
            });
            for (step.args, step.retire) |arg, retire| if (retire) f.release(reg.get(arg));
        }
        return .{ reg.get(.scaled_a), reg.get(.scaled_b) };
    }

    // The optimizer verifies ownership even on the same CUDA context. Write
    // the scaled factor gradient directly into its resident allocation.
    pub fn factorGradient(f: *Frame, x: CT, factor: f32) !CT {
        const c = f.d.compute;
        const input = tensor(x);
        try check(x, input.elem_count);
        const out = try f.own(try @import("resident_structured.zig").allocGradientF32(c, input.shape));
        try c.kernels.launchScaleF32(&c.ctx, tensor(out).buffer, input.buffer, input.elem_count, factor);
        return out;
    }

    pub fn dot(f: *Frame, x: CT, w: CT, m: usize, k: usize, n: usize, tx: bool, tw: bool) !CT {
        return f.batched(x, w, 1, m, k, n, tx, tw);
    }
    fn batched(f: *Frame, x: CT, w: CT, b: usize, m: usize, k: usize, n: usize, tx: bool, tw: bool) !CT {
        try check(x, b * m * k);
        try check(w, b * n * k);
        const out = try f.alloc(b * m, n);
        const c = f.d.compute;
        const blas = try cuda.trainingBlas(c);
        try blas.batched(c.ctx.stream, @ptrFromInt(ptr(out)), @ptrFromInt(ptr(x)), @ptrFromInt(ptr(w)), b, m, k, n, tx, tw);
        return out;
    }
    pub fn effective(f: *Frame, w: CT, adjustment: CT, s: f32) !void {
        const n = count(w);
        try check(adjustment, n);
        const dtype: u32 = switch (tensor(w).dtype) {
            .f32 => 0,
            .f16 => 1,
            .bf16 => 2,
            else => return error.UnsupportedTensorType,
        };
        if (tensor(w).buffer.len < n * (if (dtype == 0) @as(usize, 4) else 2)) return error.InvalidShape;
        try f.launch(.add_low_rank_bf16, blocks(n), 256, .{ ptr(w), ptr(adjustment), s, dtype, try size(n) });
    }
    pub fn project(f: *Frame, x: CT, w: CT, bias: ?CT, m: usize, k: usize, n: usize) !CT {
        try check(x, m * k);
        if (count(w) != k * n) return error.InvalidShape;
        if (bias) |b| {
            try check(b, n);
            return f.own(try f.d.cb.linear(x, w, b, m, k, n));
        }
        return f.own(try f.d.cb.linearNoBias(x, w, m, k, n));
    }
    pub fn inputGrad(f: *Frame, dy: CT, w: CT, m: usize, k: usize, n: usize) !CT {
        const weight = tensor(w);
        if (weight.dtype == .f32) return f.dot(dy, w, m, n, k, false, false);
        try check(dy, m * n);
        if (count(w) != k * n or weight.buffer.len < k * n * 2) return error.InvalidShape;
        const out = try f.alloc(m, k);
        const c = f.d.compute;
        const lt = if (c.cublaslt) |*blas| blas else return error.CudaKernelUnavailable;
        switch (weight.dtype) {
            .f16 => {
                const tmp = try f.alloc(m, (n + 1) / 2);
                defer f.release(tmp);
                try cuda.convertF16ActivationForCublasLt(c, tensor(dy), tensor(tmp).buffer, m, n);
                try lt.matmulF16WeightInputGradientF32Out(&c.ctx, tensor(out).buffer, tensor(tmp).buffer, weight.buffer, cuda.cublasLtWorkspace(c), m, k, n);
            },
            .bf16 => {
                const tmp = (try cuda.stageBf16ActivationForCublasLt(c, tensor(dy), m, n)) orelse return error.CudaKernelUnavailable;
                _ = try lt.matmulBf16WeightInputGradientF32OutWithTuning(&c.ctx, tensor(out).buffer, tmp, weight.buffer, cuda.cublasLtWorkspace(c), m, k, n, .{});
            },
            else => return error.UnsupportedTensorType,
        }
        return out;
    }
    pub fn norm(f: *Frame, x: CT, w: CT, b: ?CT, dy: ?CT, width: usize, eps: f32, offset: f32) !CT {
        const n = count(x);
        try check(x, n);
        try check(w, width);
        if (b) |bias| try check(bias, width);
        if (dy) |g| try check(g, n);
        if (n % width != 0) return error.InvalidShape;
        const out = try f.alloc(n / width, width);
        try f.launch(.row_norm_f32_vjp, n / width, 256, .{ ptr(x), ptr(w), ptr(b), ptr(dy), ptr(out), try size(width), eps, offset });
        return out;
    }
    pub const Activation = enum(u32) { silu, sigmoid, gelu_tanh, gelu };
    pub fn activate(f: *Frame, op: Activation, x: CT, y: ?CT, dy: ?CT) !struct { CT, ?CT } {
        const n = count(x);
        try check(x, n);
        if ((@backingInt(op) < 2) != (y != null)) return error.InvalidShape;
        if (y) |v| try check(v, n);
        if (dy) |g| try check(g, n);
        const rows: usize = @intCast(tensor(x).shape[0]);
        const out = try f.alloc(rows, n / rows);
        const other = if (dy != null and y != null) try f.alloc(rows, n / rows) else null;
        try f.launch(.activation_product_f32_vjp, blocks(n), 256, .{ ptr(x), ptr(y), ptr(dy), ptr(out), ptr(other), try size(n), @backingInt(op) });
        return .{ out, other };
    }

    pub const BlockWeights = struct {
        input_norm: CT,
        post_norm: CT,
        gate: CT,
        up: CT,
        down: CT,
        rows: usize,
        hidden: usize,
        intermediate: usize,
        eps: f32,
        offset: f32,
    };

    /// Mixer outputs join this frame. Its private replay workspace is
    /// released by the mixer before the next scheduled operation.
    pub fn gatedBlock(f: *Frame, w: BlockWeights, mixer: anytype, x: CT, dy: ?CT) !CT {
        const program = if (dy == null) &f.d.block_forward else &f.d.block_backward;
        var reg = std.EnumArray(regions.Block, CT).initUndefined();
        reg.set(.x, x);
        if (dy) |g| reg.set(.dy, g);
        reg.set(.input_norm, w.input_norm);
        reg.set(.post_norm, w.post_norm);
        reg.set(.gate_weight, w.gate);
        reg.set(.up_weight, w.up);
        reg.set(.down_weight, w.down);
        const h = w.hidden;
        const k = w.intermediate;
        var other: ?CT = null;
        for (program.steps()) |step| {
            const a = reg.get(step.args[0]);
            const b = step.args[1];
            const out = switch (step.op) {
                .rms, .rms_vjp => try f.norm(a, reg.get(b), null, if (step.op == .rms_vjp) reg.get(step.args[2]) else null, h, w.eps, w.offset),
                .mixer, .mixer_vjp => try mixer.applyMixer(a, if (step.op == .mixer_vjp) reg.get(step.args[2]) else null),
                .residual => try f.add(a, reg.get(b)),
                .linear => if (b == .down_weight) try f.project(a, reg.get(b), null, w.rows, k, h) else try f.project(a, reg.get(b), null, w.rows, h, k),
                .linear_input_vjp => try f.inputGrad(a, reg.get(b), w.rows, k, h),
                .gate_input_vjp => try f.inputGrad(a, reg.get(b), w.rows, h, k),
                .up_input_vjp => try f.inputGrad(other orelse return error.InvalidTrainingGraph, reg.get(b), w.rows, h, k),
                .silu_product, .silu_product_vjp => blk: {
                    const first, other = try f.activate(.silu, a, reg.get(b), if (step.op == .silu_product_vjp) reg.get(step.args[2]) else null);
                    break :blk first;
                },
                else => return error.InvalidTrainingGraph,
            };
            reg.set(step.dst, out);
            for (step.args, step.retire) |arg, retire| {
                if (!retire) continue;
                f.release(reg.get(arg));
                if (arg == .branches) f.release(other.?);
            }
        }
        return reg.get(if (dy == null) .output else .dx);
    }

    pub const Attention = struct {
        n: usize,
        heads: usize,
        kv: usize,
        dim: usize,
        rotary: usize,
        theta: f32,
        height: i32,
        width: i32,
        pos: CT,
    };
    fn layout(f: *Frame, p: Attention, x: CT, h: usize, rot: usize, inverse: bool) !CT {
        const len = p.n * h * p.dim;
        const big = p.n * p.heads * p.dim;
        try check(x, if (inverse) big else len);
        const out = try f.alloc(p.n, if (inverse) h * p.dim else p.heads * p.dim);
        try f.launch(.rotary_grouped_heads_f32, blocks(len), 256, .{ ptr(x), ptr(out), ptr(p.pos), try size(p.n), try size(h), try size(p.heads / h), try size(p.dim), try size(rot), p.theta, p.height, p.width, @as(u32, @intFromBool(inverse)) });
        return out;
    }
    pub const Heads = struct { q: CT, k: CT, v: CT, prob: CT };
    pub fn attention(f: *Frame, p: Attention, q: CT, k: CT, v: CT) !Heads {
        const n = p.n;
        if (p.kv == 0 or p.heads % p.kv != 0 or p.rotary > p.dim or p.rotary % 4 != 0) return error.InvalidShape;
        try check(p.pos, n * (if (p.height < 0) @as(usize, 2) else 3));
        var reg = HeadRegisters.initUndefined();
        reg.set(.raw_q, q);
        reg.set(.raw_k, k);
        reg.set(.raw_v, v);
        try f.runHeads(p, &f.d.heads_forward, &reg);
        return .{ .q = reg.get(.q), .k = reg.get(.k), .v = reg.get(.v), .prob = reg.get(.p) };
    }

    const HeadRegisters = std.EnumArray(regions.Heads, CT);
    fn runHeads(f: *Frame, p: Attention, plan: *const regions.Program(regions.Heads), reg: *HeadRegisters) !void {
        const shape = graph.Attention{ .rows = try size(p.n), .width = try size(p.dim) };
        for (plan.steps()) |step| {
            const x = reg.get(step.args[0]);
            const y = switch (step.op) {
                .rotary_heads, .rotary_heads_vjp => blk: {
                    const h = switch (step.args[1]) {
                        .q_layout, .context_layout => p.heads,
                        .k_layout, .v_layout => p.kv,
                        else => return error.InvalidTrainingGraph,
                    };
                    const rot = if (step.args[1] == .q_layout or step.args[1] == .k_layout) p.rotary else 0;
                    break :blk try f.layout(p, x, h, rot, step.op == .rotary_heads_vjp);
                },
                .scaled_softmax, .scaled_softmax_vjp => blk: {
                    try f.softmax(p, x, if (step.op == .scaled_softmax) null else reg.get(step.args[1]));
                    break :blk x;
                },
                inline .attention_scores, .attention_dv, .attention_dp, .attention_dq, .attention_dk => |op| blk: {
                    const product = shape.product(switch (op) {
                        .attention_scores => .score,
                        .attention_dv => .dv,
                        .attention_dp => .dp,
                        .attention_dq => .dq,
                        .attention_dk => .dk,
                        else => unreachable,
                    });
                    break :blk try f.batched(x, reg.get(step.args[1]), p.heads, product.m, product.k, product.n, product.transpose_left, product.transpose_right);
                },
                else => return error.InvalidTrainingGraph,
            };
            reg.set(step.dst, y);
            for (step.args, step.retire) |arg, retire| if (retire) f.release(reg.get(arg));
        }
    }
    fn softmax(f: *Frame, p: Attention, x: CT, prob: ?CT) !void {
        const factor = 1 / @sqrt(@as(f32, @floatFromInt(p.dim)));
        try f.launch(.softmax_rows_scaled_f32_vjp, p.heads * p.n, 256, .{ ptr(x), ptr(prob), try size(p.n), factor });
    }
    pub fn attend(f: *Frame, p: Attention, h: Heads) !CT {
        return f.layout(p, try f.batched(h.prob, h.v, p.heads, p.n, p.n, p.dim, false, false), p.heads, 0, true);
    }
    pub fn attentionGrad(f: *Frame, p: Attention, h: Heads, dy: CT) ![3]CT {
        var reg = HeadRegisters.initUndefined();
        reg.set(.q, h.q);
        reg.set(.k, h.k);
        reg.set(.v, h.v);
        reg.set(.p, h.prob);
        reg.set(.dy, dy);
        try f.runHeads(p, &f.d.heads_backward, &reg);
        return .{ reg.get(.out_q), reg.get(.out_k), reg.get(.out_v) };
    }

    pub const Delta = struct { n: usize, kh: usize, vh: usize, mixed: CT, z: CT, b: CT, a: CT, conv: CT, log_a: CT, bias: CT, w: CT, eps: f32 };
    /// dy is the cotangent of the gated, normalized recurrent output.
    pub fn delta(f: *Frame, p: Delta, dy: ?CT) !union(enum) { output: CT, grad: [4]CT } {
        const n = p.n;
        const kh = p.kh;
        const vh = p.vh;
        if (kh == 0 or vh == 0 or vh % kh != 0 or vh / kh > 3) return error.InvalidShape;
        const width = (2 * kh + vh) * 128;
        try check(p.mixed, n * width);
        try check(p.z, n * vh * 128);
        try check(p.a, n * vh);
        try check(p.b, n * vh);
        const filter = tensor(p.conv);
        if (filter.quant_type != null or filter.elem_count != width * 4) return error.InvalidShape;
        const conv = switch (filter.dtype) {
            .f32 => p.conv,
            .f16, .bf16 => blk: {
                if (filter.buffer.len < width * 8) return error.InvalidShape;
                const result = try f.alloc(width, 4);
                const c = f.d.compute;
                try c.scalar_clamp_kernel.widen16Bit(&c.ctx, filter.buffer.ptr, ptr(result), width * 4, filter.dtype == .bf16);
                break :blk result;
            },
            else => return error.UnsupportedTensorType,
        };
        try check(conv, width * 4);
        try check(p.log_a, vh);
        try check(p.bias, vh);
        const qkv = try f.alloc(n, width);
        const gates = try f.alloc(n * vh, 2);
        const core = try f.alloc(n * vh, 128);
        const residual = try f.alloc(n * vh, 128);
        const rows = try size(n);
        const keys = try size(kh);
        const values = try size(vh);
        const plan = if (dy == null) &f.d.delta_forward else &f.d.delta_backward;
        var dz: CT = undefined;
        var dc: CT = undefined;
        var grad: CT = undefined;
        var dg: CT = undefined;
        var da: CT = undefined;
        var db: CT = undefined;
        var dx: CT = undefined;
        for (plan.steps()) |step| switch (step.op) {
            .depthwise_l2 => try f.launch(.causal_depthwise4_l2_f32_vjp, n * (2 * kh + vh), 128, .{ ptr(p.mixed), ptr(conv), ptr(qkv), ptr(null), keys, values }),
            .delta_gates => try f.launch(.delta_gates_f32, blocks(n * vh), 256, .{ ptr(p.a), ptr(p.b), ptr(p.log_a), ptr(p.bias), ptr(gates), values, try size(n * vh) }),
            .delta_scan => try f.launch(.delta128_innovation_f32, vh * 128, 32, .{ ptr(qkv), ptr(gates), ptr(core), ptr(residual), rows, keys, values }),
            .gated_rms, .gated_rms_vjp => {
                const normed = try f.norm(core, p.w, null, null, 128, p.eps, 0);
                const result = try f.activate(.silu, p.z, normed, dy);
                if (step.op == .gated_rms) return .{ .output = result[0] };
                dz = result[0];
                dc = try f.norm(core, p.w, null, result[1].?, 128, p.eps, 0);
            },
            .delta_scan_vjp => {
                // One striped operation. Each key adjoint consumes its value
                // adjoint before the next stripe reuses the state workspace.
                grad = try f.alloc(n, width);
                dg = try f.alloc(n * vh, 128);
                da = try f.alloc(n, vh);
                db = try f.alloc(n, vh);
                dx = try f.alloc(n, width);
                const group = vh / kh;
                const stripe = @min(kh, @max(1, (256 * 1024 * 1024) / (n * group * 128 * 128 * 4)));
                const ds = try f.alloc(n * stripe * group, 128 * 128);
                var start: usize = 0;
                while (start < kh) : (start += stripe) {
                    const heads = @min(kh - start, stripe);
                    try f.launch(.delta128_value_adjoint_f32, heads * group * 128, 32, .{ ptr(qkv), ptr(gates), ptr(dc), ptr(ds), ptr(grad), rows, keys, values, try size(start * group) });
                    try f.launch(.delta128_key_adjoint_f32, heads * 128, 128, .{ ptr(qkv), ptr(gates), ptr(dc), ptr(residual), ptr(ds), ptr(grad), ptr(dg), rows, keys, values, try size(start * group) });
                }
            },
            .delta_gates_vjp => try f.launch(.delta128_gate_adjoint_f32, n * vh, 128, .{ ptr(p.a), ptr(p.log_a), ptr(p.bias), ptr(gates), ptr(residual), ptr(dg), ptr(grad), ptr(da), ptr(db), keys, values }),
            .depthwise_l2_vjp => {
                try f.launch(.causal_depthwise4_l2_f32_vjp, n * (2 * kh + vh), 128, .{ ptr(p.mixed), ptr(conv), ptr(qkv), ptr(grad), keys, values });
                try f.launch(.causal_depthwise4_f32_adjoint, blocks(n * width), 256, .{ ptr(grad), ptr(conv), ptr(dx), try size(width), try size(n * width) });
            },
            else => return error.InvalidTrainingGraph,
        };
        return .{ .grad = .{ dx, dz, db, da } };
    }
};
