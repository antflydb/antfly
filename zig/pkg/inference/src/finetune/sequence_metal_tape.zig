// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Reverse-mode launches for one training segment. Borrowed gradient buffers
//! accumulate across fan-out and repeated uses of a physical weight.
const std = @import("std");
const metal = @import("../backends/metal_runtime.zig");
const tensors = @import("../backends/metal_tensor.zig");
pub const Tensor = tensors.MetalTensor;
pub const Runtime = metal.RawMetalDecodeRuntime;
pub const ExpertState = struct { input: Tensor, ids: Tensor, weights: Tensor };

pub const Value = struct {
    v: *const Tensor,
    g: ?*Tensor = null,

    pub fn len(x: Value) u32 {
        return @intCast(x.v.elemCount());
    }
};
pub const Shape = extern struct {
    rows: u32 = 1,
    width: u32 = 1,
    depth: u32 = 1,
    stride: u32 = 0,
    offset: u32 = 0,
    flags: u32 = 0,
    heads: u32 = 1,
    groups: u32 = 1,
    scale: f32 = 1,
    epsilon: f32 = 1e-6,
    clip: f32 = 0,
    alpha: f32 = 0,
};
const Program = enum(c_uint) { copy, zero, matrix, pair, norm, softmax, weighted, taps, scores, context, expert_transpose, gate_vjp, router_vjp, reduce };
const View = extern struct { handle: ?*anyopaque = null, offset: usize = 0, bytes: usize = 0 };
extern fn antfly_metal_training_dispatch(*Runtime, Program, [*]const View, u32, *const Shape, u32, u32, u32, u32) c_int;
const Launch = struct {
    program: Program,
    views: [8]View,
    count: u32,
    p: Shape,
    grid: [2]u32,
    threads: [2]u32,
    fn run(l: *const Launch, rt: *Runtime) !void {
        if (antfly_metal_training_dispatch(rt, l.program, &l.views, l.count, &l.p, l.grid[0], l.grid[1], l.threads[0], l.threads[1]) != 0) {
            std.log.err("Metal training dispatch {s} failed", .{@tagName(l.program)});
            return error.MetalKernelDispatchFailed;
        }
    }
};
pub const Tape = struct {
    arena: std.heap.ArenaAllocator,
    rt: *Runtime,
    training: bool,
    storage: std.ArrayList(*Tensor) = .empty,
    reverse: std.ArrayList(Launch) = .empty,

    pub fn init(rt: *Runtime, training: bool) Tape {
        return .{ .arena = .init(std.heap.c_allocator), .rt = rt, .training = training };
    }
    pub fn deinit(t: *Tape) void {
        for (t.storage.items) |v| v.deinit();
        t.arena.deinit();
    }
    pub fn tensor(t: *Tape, dtype: tensors.DType, n: u32) !*Tensor {
        return t.allocate(dtype, n, .private);
    }
    fn allocate(t: *Tape, dtype: tensors.DType, n: u32, mode: tensors.StorageMode) !*Tensor {
        const a = t.arena.allocator();
        try t.storage.ensureUnusedCapacity(a, 1);
        const v = try a.create(Tensor);
        v.* = try Tensor.deviceAllocateTyped(std.heap.c_allocator, t.rt, dtype, mode, &.{std.math.cast(i32, n) orelse return error.InvalidShape});
        t.storage.appendAssumeCapacity(v);
        return v;
    }
    fn value(t: *Tape, n: u32, grad: bool) !Value {
        const v = try t.tensor(.f32, n);
        const g = if (t.training and grad) try t.tensor(.f32, n) else null;
        if (g) |dst| try t.zero(dst);
        return .{ .v = v, .g = g };
    }
    pub fn zero(t: *Tape, dst: *Tensor) !void {
        const n: u32 = @intCast(dst.elemCount());
        try t.point(false, .zero, .{ .width = n }, &.{dst}, n);
    }
    fn emit(t: *Tape, back: bool, k: Program, p: Shape, vs: []const *const Tensor, grid: [2]u32, threads: [2]u32) !void {
        if (back and !t.training) return;
        if (vs.len == 0 or vs.len > 8 or vs[vs.len - 1].isReadOnlyPhysical()) return error.InvalidTrainingView;
        var cmd: Launch = .{ .program = k, .p = p, .count = @intCast(vs.len), .grid = grid, .threads = threads, .views = @splat(.{}) };
        for (vs, 0..) |v, i| cmd.views[i] = .{ .handle = v.deviceHandle() orelse return error.InvalidTrainingView, .offset = v.deviceByteOffset(), .bytes = v.deviceByteLen() };
        if (back) try t.reverse.append(t.arena.allocator(), cmd) else try cmd.run(t.rt);
    }
    fn point(t: *Tape, back: bool, k: Program, p: Shape, vs: []const *const Tensor, n: u32) !void {
        try t.emit(back, k, p, vs, .{ std.math.divCeil(u32, n, 128) catch unreachable, 1 }, .{ 128, 1 });
    }
    fn simd(t: *Tape, back: bool, k: Program, p: Shape, vs: []const *const Tensor) !void {
        try t.emit(back, k, p, vs, .{ p.rows, 1 }, .{ 32, 1 });
    }
    pub fn backward(t: *Tape) !void {
        var i = t.reverse.items.len;
        while (i > 0) {
            i -= 1;
            try t.reverse.items[i].run(t.rt);
        }
    }
    pub fn copy(t: *Tape, back: bool, src: *const Tensor, dst: *const Tensor, rows: u32, width: u32, stride: u32, offset: u32, gather: bool, add: bool) !void {
        if (rows == 0 or width == 0 or offset > stride or width > stride - offset) return error.InvalidShape;
        const span = @as(u64, rows - 1) * stride + offset + width;
        const compact = @as(u64, rows) * width;
        if (src.elemCount() < (if (gather) span else compact) or dst.elemCount() < (if (gather) compact else span) or
            (src.dtype != .f32 and src.dtype != .i16) or (dst.dtype != .f32 and dst.dtype != .i16) or
            (add and dst.dtype != .f32)) return error.InvalidTrainingView;
        try t.point(back, .copy, .{ .rows = rows, .width = width, .stride = stride, .offset = offset, .flags = @as(u32, @intFromBool(gather)) |
            (if (src.dtype == .i16) @as(u32, 2) else 0) | (if (dst.dtype == .i16) @as(u32, 4) else 0) | (if (add) @as(u32, 8) else 0) }, &.{ src, dst }, rows * width);
    }
    pub fn cast(t: *Tape, src: *const Tensor, dtype: tensors.DType) !*Tensor {
        const n: u32 = @intCast(src.elemCount());
        const dst = try t.tensor(dtype, n);
        try t.copy(false, src, dst, 1, n, n, 0, false, false);
        return dst;
    }
    pub fn slice(t: *Tape, x: Value, rows: u32, width: u32, offset: u32) !Value {
        const stride = x.len() / rows;
        if (offset + width > stride) return error.InvalidShape;
        const y = try t.value(rows * width, x.g != null);
        try t.copy(false, x.v, y.v, rows, width, stride, offset, true, false);
        if (y.g) |dy| try t.copy(true, dy, x.g.?, rows, width, stride, offset, false, true);
        return y;
    }
    pub fn concat(t: *Tape, rows: u32, xs: []const Value) !Value {
        var total: u32 = 0;
        var grad = false;
        for (xs) |x| {
            total += x.len();
            grad = grad or x.g != null;
        }
        const y = try t.value(total, grad);
        var offset: u32 = 0;
        for (xs) |x| {
            const width = x.len() / rows;
            try t.copy(false, x.v, y.v, rows, width, total / rows, offset, false, false);
            if (y.g) |dy| if (x.g) |dx| try t.copy(true, dy, dx, rows, width, total / rows, offset, true, true);
            offset += width;
        }
        return y;
    }
    pub const Pair = enum(u32) { add, multiply, sigmoid_gate, tanh_gate, forget_gate, round };
    pub fn pair(t: *Tape, op: Pair, a: Value, b: Value) !Value {
        if (a.len() != b.len()) return error.InvalidShape;
        const y = try t.value(a.len(), a.g != null or b.g != null);
        var p: Shape = .{ .width = a.len(), .flags = @backingInt(op) };
        try t.point(false, .pair, p, &.{ a.v, b.v, a.v, y.v }, p.width);
        if (y.g) |dy| {
            if (a.g) |dx| {
                p.offset = 1;
                try t.point(true, .pair, p, &.{ a.v, b.v, dy, dx }, p.width);
            }
            if (b.g) |dx| {
                p.offset = 2;
                try t.point(true, .pair, p, &.{ a.v, b.v, dy, dx }, p.width);
            }
        }
        return y;
    }
    pub fn rounded(t: *Tape, x: Value) !Value {
        return t.pair(.round, x, .{ .v = x.v });
    }
    fn product(t: *Tape, back: bool, a: *const Tensor, b: *const Tensor, c: *const Tensor, m: u32, n: u32, k: u32, at: bool, bt: bool, add: bool, scale: f32) !void {
        if (a.elemCount() != @as(usize, m) * k or b.elemCount() != @as(usize, n) * k or c.elemCount() != @as(usize, m) * n) return error.InvalidMatrixShape;
        const mma = m >= 8 and n >= 8 and k >= 32;
        const flags = (if (mma) @as(u32, 32) else 0) | @as(u32, @intFromBool(at)) | (@as(u32, @intFromBool(bt)) << 1) | (if (a.dtype == .i16) @as(u32, 4) else 0) |
            (if (b.dtype == .i16) @as(u32, 8) else 0) | (if (add) @as(u32, 16) else 0);
        try t.emit(back, .matrix, .{ .rows = m, .width = n, .depth = k, .flags = flags, .scale = scale }, &.{ a, b, c }, .{ (n + 15) / 16, (m + 15) / 16 }, .{ 16, if (mma) 8 else @as(u32, 16) });
    }
    /// Project the base and FP32 adapter independently. Round or softcap once
    /// after adding the adapter contribution, as in the training readout.
    pub fn applyAdapter(t: *Tape, x: *const Tensor, w: *const Tensor, a: *const Tensor, b: *const Tensor, dst: *Tensor, rows: u32, logical_rows: u32, scale: f32, cap: f32) !void {
        if (rows == 0 or x.dtype != .i16 or w.dtype != .i16 or a.dtype != .f32 or b.dtype != .f32 or (dst.dtype != .f32 and dst.dtype != .i16)) return error.InvalidShape;
        const input: u32 = @intCast(x.elemCount() / rows);
        const width: u32 = @intCast(dst.elemCount() / rows);
        if (input == 0 or width == 0) return error.InvalidShape;
        const rank: u32 = @intCast(a.elemCount() / input);
        const hidden = try t.tensor(.f32, rows * rank);
        const sum = try t.tensor(.f32, rows * width);
        const projection: metal.DenseBf16Projection = .{ .ordered_dot = dst.dtype == .i16, .logical_rows = logical_rows, .rows = rows, .input_width = input, .output_width = width };
        if (dst.dtype == .i16) {
            try projection.encode(t.rt, x, w, dst);
            try t.copy(false, dst, sum, rows, width, width, 0, false, false);
        } else try projection.encode(t.rt, x, w, sum);
        try t.product(false, x, a, hidden, rows, rank, input, false, true, false, 1);
        try t.product(false, hidden, b, sum, rows, width, rank, false, true, true, scale);
        try t.point(false, .copy, .{ .rows = rows, .width = width, .stride = width, .clip = cap, .flags = if (dst.dtype == .i16) 4 else 0 }, &.{ sum, dst }, rows * width);
    }
    /// Materialize a BF16 row range as round_bf16(W + scale * B @ A).
    pub fn mergeRows(t: *Tape, w: *const Tensor, a: *const Tensor, b: *const Tensor, rows: u32, scale: f32) !*Tensor {
        const width: u32 = @intCast(w.elemCount() / rows);
        const rank: u32 = @intCast(b.elemCount() / rows);
        const delta = try t.tensor(.f32, rows * width);
        try t.product(false, b, a, delta, rows, width, rank, false, false, false, scale);
        const base = try t.cast(w, .f32);
        const sum = try t.pair(.add, .{ .v = base }, .{ .v = delta });
        return t.cast(sum.v, .i16);
    }
    pub fn linear(t: *Tape, x: Value, w: Value, rows: u32, scale: f32) !Value {
        return t.linearWithOrder(x, w, rows, scale, false);
    }
    pub fn linearWithOrder(t: *Tape, x: Value, w: Value, rows: u32, scale: f32, ordered: bool) !Value {
        const k = x.len() / rows;
        const n = w.len() / k;
        const y = try t.value(rows * n, x.g != null or w.g != null);
        if (w.v.dtype == .i16 and scale == 1) {
            const bf = try t.cast(x.v, .i16);
            const projection: metal.DenseBf16Projection = .{ .ordered_dot = ordered, .rows = rows, .input_width = k, .output_width = n };
            try projection.encode(t.rt, bf, w.v, @constCast(y.v));
        } else try t.product(false, x.v, w.v, y.v, rows, n, k, false, true, false, scale);
        if (y.g) |dy| {
            if (x.g) |dx| try t.product(true, dy, w.v, dx, rows, k, n, false, false, true, scale);
            if (w.g) |dw| try t.product(true, dy, x.v, dw, n, k, rows, true, false, true, scale);
        }
        return y;
    }
    pub fn norm(t: *Tape, x: Value, gamma: ?*const Tensor, shape: Shape) !Value {
        var p = shape;
        p.rows = x.len() / p.width;
        const y = try t.value(x.len(), x.g != null);
        try t.simd(false, .norm, p, &.{ x.v, gamma orelse x.v, x.v, y.v });
        if (y.g) |dy| {
            p.offset = 1;
            try t.simd(true, .norm, p, &.{ x.v, gamma orelse x.v, dy, x.g.? });
        }
        return y;
    }
    pub fn softmax(t: *Tape, x: Value, width: u32) !Value {
        const y = try t.value(x.len(), x.g != null);
        var p: Shape = .{ .rows = x.len() / width, .width = width };
        try t.simd(false, .softmax, p, &.{ x.v, x.v, y.v });
        if (y.g) |dy| {
            p.flags = 1;
            try t.simd(true, .softmax, p, &.{ y.v, dy, x.g.? });
        }
        return y;
    }
    pub fn weighted(t: *Tape, x: Value, w: Value, rows: u32, depth: u32) !Value {
        const width = x.len() / (rows * depth);
        const y = try t.value(rows * width, x.g != null or w.g != null);
        var p: Shape = .{ .rows = rows, .width = width, .depth = depth };
        try t.point(false, .weighted, p, &.{ x.v, w.v, x.v, y.v }, y.len());
        if (y.g) |dy| {
            if (x.g) |dx| {
                p.flags = 1;
                try t.point(true, .weighted, p, &.{ x.v, w.v, dy, dx }, x.len());
            }
            if (w.g) |dw| {
                p.flags = 2;
                try t.point(true, .weighted, p, &.{ x.v, w.v, dy, dw }, w.len());
            }
        }
        return y;
    }
    pub fn causalTaps(t: *Tape, x: Value, w: *const Tensor, dynamic: ?Value, rows: u32, heads: u32, scale: f32) !Value {
        const taps = dynamic orelse Value{ .v = x.v };
        const y = try t.value(x.len(), x.g != null or taps.g != null);
        var p: Shape = .{ .rows = rows, .width = x.len() / rows, .heads = heads, .scale = scale, .flags = @intFromBool(dynamic != null) };
        try t.point(false, .taps, p, &.{ x.v, w, taps.v, x.v, y.v }, y.len());
        if (y.g) |dy| {
            if (x.g) |dx| {
                p.offset = 1;
                try t.point(true, .taps, p, &.{ x.v, w, taps.v, dy, dx }, x.len());
            }
            if (taps.g) |dt| {
                p.offset = 2;
                try t.point(true, .taps, p, &.{ x.v, w, taps.v, dy, dt }, taps.len());
            }
        }
        return y;
    }
    pub fn attention(t: *Tape, q: Value, k: Value, v: Value, rel: Value, sink: Value, gate: Value, shape: Shape) !Value {
        var p = shape;
        const rows = p.rows * p.heads;
        const n = try std.math.mul(u32, rows, p.rows + 1);
        const scores = try t.value(n, q.g != null or k.g != null or rel.g != null or sink.g != null);
        try t.point(false, .scores, p, &.{ q.v, k.v, rel.v, sink.v, q.v, scores.v }, n);
        if (scores.g) |dy| for ([_]Value{ q, k, rel, sink }, 1..) |x, i| {
            if (x.g) |dx| {
                p.flags = @intCast(i);
                try t.point(true, .scores, p, &.{ q.v, k.v, rel.v, sink.v, dy, dx }, x.len());
            }
        };
        const prob = try t.rounded(try t.softmax(scores, p.rows + 1));
        const ctx = try t.value(q.len(), prob.g != null or v.g != null);
        p.flags = 0;
        try t.point(false, .context, p, &.{ prob.v, v.v, prob.v, ctx.v }, ctx.len());
        if (ctx.g) |dy| {
            if (prob.g) |dx| {
                p.flags = 1;
                try t.point(true, .context, p, &.{ prob.v, v.v, dy, dx }, prob.len());
            }
            if (v.g) |dx| {
                p.flags = 2;
                try t.point(true, .context, p, &.{ prob.v, v.v, dy, dx }, v.len());
            }
        }
        return t.rounded(try t.pair(.sigmoid_gate, try t.rounded(ctx), gate));
    }
    fn sharedBytes(src: *const Tensor) ![]u8 {
        const abi = struct {
            extern fn termite_metal_buffer_contents(*anyopaque) ?*anyopaque;
        };
        const base = abi.termite_metal_buffer_contents(src.deviceHandle() orelse return error.InvalidTrainingView) orelse return error.ExpectedSharedExpertStorage;
        return @as([*]u8, @ptrCast(base))[src.deviceByteOffset()..][0..src.deviceByteLen()];
    }
    fn gatherExpertRows(t: *Tape, src: *const Tensor, experts: u32, ids: []const u32) !*Tensor {
        const raw = try sharedBytes(src);
        if (raw.len % experts != 0) return error.InvalidShape;
        const stride = raw.len / experts;
        const out = try t.allocate(src.dtype, @intCast(stride * ids.len / src.dtype.byteSize()), .shared);
        const dest = try sharedBytes(out);
        for (ids, 0..) |id, i| @memcpy(dest[i * stride ..][0..stride], raw[id * stride ..][0..stride]);
        return out;
    }
    fn gatherWeights(t: *Tape, w: metal.RoutedBlockScaledFfn.Weights, experts: u32, ids: []const u32) !metal.RoutedBlockScaledFfn.Weights {
        return .{ .values = try t.gatherExpertRows(w.values, experts, ids), .scales = try t.gatherExpertRows(w.scales, experts, ids), .amax = if (w.amax) |amax| try t.gatherExpertRows(amax, experts, ids) else null, .denominator = w.denominator };
    }
    fn transposeGroups(t: *Tape, ids: []const u32, experts: u32) !?*Tensor {
        if (ids.len < 32) return null;
        var counts: [256]u32 = @splat(0);
        for (ids) |id| counts[id] += 1;
        var starts: [256]u32 = undefined;
        var groups: u32 = 0;
        for (counts[0..experts], 0..) |n, expert| {
            starts[expert] = groups;
            groups += (n + 7) / 8;
        }
        if (groups * 3 > ids.len) return null;
        const entries = try t.arena.allocator().alloc(u32, groups * 9);
        @memset(entries, std.math.maxInt(u32));
        @memset(&counts, 0);
        for (ids, 0..) |expert, route| {
            const n = counts[expert];
            counts[expert] += 1;
            const base = (starts[expert] + n / 8) * 9;
            entries[base] = expert;
            entries[base + 1 + n % 8] = @intCast(route);
        }
        const result = try t.allocate(.i32, @intCast(entries.len), .shared);
        try result.uploadBytes(std.mem.sliceAsBytes(entries));
        return result;
    }

    fn expertTranspose(t: *Tape, shape: Shape, dy: *const Tensor, weights: metal.RoutedBlockScaledFfn.Weights, ids: *const Tensor, groups: ?*Tensor, out: *Tensor) !void {
        var p = shape;
        if (groups != null) p.flags |= 2;
        const vs = [_]*const Tensor{ dy, weights.values, weights.scales, groups orelse ids, weights.amax orelse dy, weights.denominator orelse dy, out };
        if (groups) |table| {
            try t.emit(true, .expert_transpose, p, &vs, .{ (p.width + 31) / 32, @intCast(table.elemCount() / 9) }, .{ 128, 1 });
        } else try t.point(true, .expert_transpose, p, &vs, p.rows * p.width);
    }

    pub fn routed(t: *Tape, x: Value, ffn: metal.RoutedBlockScaledFfn, router: *const Tensor, bias: *const Tensor, gate: metal.RoutedBlockScaledFfn.Weights, down: metal.RoutedBlockScaledFfn.Weights) !Value {
        return t.routedSaved(x, ffn, router, bias, gate, down, null);
    }

    pub fn routedSaved(t: *Tape, x: Value, ffn: metal.RoutedBlockScaledFfn, router: *const Tensor, bias: *const Tensor, gate: metal.RoutedBlockScaledFfn.Weights, down: metal.RoutedBlockScaledFfn.Weights, saved: ?*ExpertState) !Value {
        const rows = ffn.rows;
        const h = ffn.hidden;
        const m = ffn.intermediate;
        const top = ffn.top_k;
        const nr = rows * top;
        const shape = try ffn.scratchShape();
        const group_elements = try ffn.groupElements();
        var scratch: metal.RoutedBlockScaledFfn.Workspace = .{
            .groups = if (group_elements > 0) try t.tensor(.i32, @intCast(group_elements)) else null,
            .selected = if (saved) |s| &s.ids else try t.tensor(.i32, nr),
            .weights = if (saved) |s| &s.weights else try t.tensor(.f32, nr),
            .gate_up = try t.tensor(.i16, @intCast(shape.gate_up)),
            .activated = try t.tensor(.i16, @intCast(shape.activated)),
            .projected = try t.tensor(.i16, @intCast(shape.projected)),
        };
        const bx = if (saved) |s| &s.input else try t.cast(x.v, .i16);
        const by = try t.tensor(.i16, rows * h);
        const logits = try t.tensor(.f32, rows * ffn.experts);
        var resident_gate = gate;
        var resident_down = down;
        const original_ids = scratch.selected;
        var geometry = ffn;
        var transpose_groups: ?*Tensor = null;
        const compact = gate.values.isReadOnlyPhysical() and !@import("antfly_platform").env.getenvBool("ANTFLY_METAL_TRAINING_DIRECT_EXPERT_MAP");
        if (compact) {
            const projection: metal.DenseBf16Projection = .{ .ordered_dot = ffn.ordered_dot, .rows = rows, .input_width = h, .output_width = ffn.experts };
            try projection.encode(t.rt, bx, router, logits);
            if (saved == null) try ffn.select(t.rt, logits, bias, original_ids, scratch.weights);
            try metal.submitFrame(t.rt);
            try metal.waitFrame(t.rt);
            const ids = try t.arena.allocator().alloc(u32, nr);
            try original_ids.downloadBytesInto(std.mem.sliceAsBytes(ids));
            var counts: [256]bool = @splat(false);
            for (ids) |id| {
                if (id >= ffn.experts) return error.InvalidExpertId;
                counts[id] = true;
            }
            var active: [256]u32 = undefined;
            var lookup: [256]u32 = undefined;
            var num: usize = 0;
            for (counts[0..ffn.experts], 0..) |used, id| if (used) {
                active[num] = @intCast(id);
                lookup[id] = @intCast(num);
                num += 1;
            };
            const used = active[0..num];
            resident_gate = try t.gatherWeights(gate, ffn.experts, used);
            resident_down = try t.gatherWeights(down, ffn.experts, used);
            for (ids) |*id| id.* = lookup[id.*];
            scratch.selected = try t.allocate(.i32, nr, .shared);
            try scratch.selected.uploadBytes(std.mem.sliceAsBytes(ids));
            geometry.experts = @intCast(num);
            if (x.g != null) transpose_groups = try t.transposeGroups(ids, geometry.experts);
            try metal.beginFrame(t.rt);
            try geometry.encodeSelected(t.rt, bx, resident_gate, resident_down, scratch, by);
        } else if (saved != null) {
            const projection: metal.DenseBf16Projection = .{ .ordered_dot = ffn.ordered_dot, .rows = rows, .input_width = h, .output_width = ffn.experts };
            try projection.encode(t.rt, bx, router, logits);
            try ffn.encodeSelected(t.rt, bx, gate, down, scratch, by);
        } else try ffn.encodeWithRouter(t.rt, bx, .{ .weight = router, .bias = bias, .logits = logits }, gate, down, scratch, by);
        const y = try t.value(x.len(), x.g != null);
        try t.copy(false, by, y.v, 1, y.len(), y.len(), 0, false, false);
        if (y.g) |dy| {
            const da = try t.tensor(.f32, nr * m);
            const dp = try t.tensor(.f32, nr * m * 2);
            const dw = try t.tensor(.f32, nr);
            const dl = try t.tensor(.f32, rows * ffn.experts);
            const dh = try t.tensor(.f32, nr * h);
            const first = t.reverse.items.len;
            const format: u32 = if (ffn.format == .nvfp4) 0 else if (ffn.format == .mxfp8) 1 else return error.UnsupportedWeightFormat;
            const publish_bf16: u32 = if (ffn.weight_after_projection) 4 else 0;
            const down_dy = if (ffn.weight_after_projection) blk: {
                const scaled_gradient = try t.tensor(.f32, nr * h);
                try t.point(true, .gate_vjp, .{ .rows = nr, .width = h, .stride = top, .flags = 3 }, &.{ scratch.projected, scratch.weights, dy, scaled_gradient }, nr * h);
                break :blk scaled_gradient;
            } else dy;
            try t.expertTranspose(.{ .rows = nr, .width = m, .depth = h, .stride = if (ffn.weight_after_projection) 1 else top, .flags = format | publish_bf16 }, down_dy, resident_down, scratch.selected, transpose_groups, da);
            var gp: Shape = .{ .rows = nr, .width = m, .clip = ffn.gate_cap, .alpha = ffn.up_cap, .flags = publish_bf16 };
            try t.point(true, .gate_vjp, gp, &.{ scratch.gate_up, scratch.weights, da, dp }, nr * m);
            if (ffn.weight_after_projection) {
                try t.point(true, .gate_vjp, .{ .rows = nr, .width = h, .stride = top, .flags = 2 }, &.{ scratch.projected, scratch.weights, dy, dw }, nr);
            } else {
                gp.flags = 1;
                const dweight_values = try t.tensor(.f32, nr * m);
                try t.point(true, .gate_vjp, gp, &.{ scratch.gate_up, scratch.weights, da, dweight_values }, nr * m);
                try t.point(true, .reduce, .{ .rows = nr, .width = 1, .depth = m }, &.{ dweight_values, dw }, nr);
            }
            try t.point(true, .router_vjp, .{ .rows = rows, .width = ffn.experts, .depth = top, .scale = ffn.route_scale }, &.{ logits, original_ids, scratch.weights, dw, dl }, rows * ffn.experts);
            try t.product(true, dl, router, x.g.?, rows, h, ffn.experts, false, false, true, 1);
            try t.expertTranspose(.{ .rows = nr, .width = h, .depth = m * 2, .stride = 1, .flags = format | publish_bf16 }, dp, resident_gate, scratch.selected, transpose_groups, dh);
            try t.point(true, .reduce, .{ .rows = rows, .width = h, .depth = top, .flags = 1 }, &.{ dh, x.g.? }, rows * h);
            // A composite VJP executes its internal launches in dependency order.
            std.mem.reverse(Launch, t.reverse.items[first..]);
        }
        return y;
    }
};

test "Metal sequence tape grouped packed transposes resolve mixed experts and incomplete tiles" {
    if (!metal.metalDeviceAvailable()) return error.SkipZigTest;
    var provider = try @import("../backends/metal_native_provider.zig").MetalNativeProvider.create();
    defer provider.deinitOwned();
    const rt = provider.raw_decode_runtime.?;
    var tape = Tape.init(rt, true);
    defer tape.deinit();
    const routes = 35;
    const width = 32;
    const depth = 19;
    var ids: [routes]u32 = undefined;
    for (&ids, 0..) |*id, i| id.* = @intCast(i % 3);
    const groups = (try tape.transposeGroups(&ids, 3)).?;
    const indices = try tape.allocate(.i32, routes, .shared);
    try indices.uploadBytes(std.mem.asBytes(&ids));
    var dy: [routes * depth]f32 = undefined;
    for (&dy, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 13)) - 6)) / 16;
    const upstream = try tape.allocate(.f32, dy.len, .shared);
    try upstream.uploadBytes(std.mem.asBytes(&dy));
    var codes: [3 * depth * width]u8 = undefined;
    for (&codes, 0..) |*v, i| v.* = if ((i / width + i % width + i / (width * depth)) % 2 == 0) 0x38 else 0xb8;
    const values = try tape.allocate(.u8, codes.len, .shared);
    try values.uploadBytes(&codes);
    const scales = try tape.allocate(.u8, 3 * depth, .shared);
    try scales.uploadBytes(&@as([3 * depth]u8, @splat(127)));
    const output = try tape.allocate(.f32, routes * width, .shared);
    const weights: metal.RoutedBlockScaledFfn.Weights = .{ .values = values, .scales = scales };
    try metal.beginFrame(rt);
    errdefer metal.cancelFrame(rt) catch {};
    try tape.expertTranspose(.{ .rows = routes, .width = width, .depth = depth, .stride = 2, .flags = 1 }, upstream, weights, indices, groups, output);
    try tape.backward();
    try metal.submitFrame(rt);
    try metal.waitFrame(rt);
    var actual: [routes * width]f32 = undefined;
    try output.downloadF32Into(&actual);
    for (actual, 0..) |value, i| {
        const route = i / width;
        var expected: f32 = 0;
        for (0..depth) |k| {
            const code = codes[(ids[route] * depth + k) * width + i % width];
            expected += dy[route / 2 * depth + k] * (if (code == 0x38) @as(f32, 1) else -1);
        }
        try std.testing.expectEqual(expected, value);
    }
}
