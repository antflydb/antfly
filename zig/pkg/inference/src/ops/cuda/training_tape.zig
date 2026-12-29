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

//! A host-visible adjoint tape for short native training prefixes.
//! Frozen matrix contractions and the causal scan use the same CUDA
//! programs as resident training. Each invocation owns its saved rows.
const std = @import("std");
const graph = @import("ml").graph.training;
const Context = @import("context.zig").CudaContext;
const Buffer = @import("buffer.zig").DeviceBuffer;
const Blas = @import("cublaslt.zig").CublasLt;
const Packed = @import("block_scaled_projection_training.zig");
const Program = @import("bidirectional_delta_training.zig").Program;
const Allocator = std.mem.Allocator;
pub const Row = struct {
    v: []f32,
    g: []f32,
    pub fn sub(x: Row, offset: usize, n: usize) Row {
        return .{ .v = x.v[offset..][0..n], .g = if (x.g.len == 0) &.{} else x.g[offset..][0..n] };
    }
};
pub const Matrix = struct { w: Buffer, scales: Buffer = .{}, factor: Buffer = .{}, k: usize, n: usize };
pub const Engine = struct {
    ctx: *Context,
    blas: *Blas,
    cache: std.ArrayList(Buffer) = .empty,
    a: Allocator,
    workspace: Buffer = .{},
    input: Buffer = .{},
    output: Buffer = .{},
    expansion: Buffer = .{},
    one: Buffer = .{},
    decoder: Packed.Module = .{},
    program: Program = .{},
    routes: @import("routed_block_scaled_projection.zig").Module = .{},
    math: @import("softcapped_cross_entropy.zig").Module = .{},
    saved: std.ArrayList(Buffer) = .empty,
    used: usize = 0,
    scratch: Buffer = .{},
    metrics: Metrics = .{},
    scan: graph.regions.DeltaCore = undefined,
    readout: graph.regions.Program(graph.regions.Readout) = .{},

    next: usize = 0,
    staging: std.ArrayList(u16) = .empty,
    pub const Metrics = struct {
        reused_input_bytes: usize = 0,
        retained_scan_vjps: usize = 0,
        matrix_fences: usize = 0,
        routed_fences: usize = 0,
        routed_groups: usize = 0,
        saved_bytes: usize = 0,
        scratch_bytes: usize = 0,
    };
    pub fn init(e: *Engine) !void {
        e.scan = try graph.regions.deltaCore(e.a);
        e.readout = try graph.regions.frozenReadout(e.a);
        e.workspace = try Buffer.alloc(e.ctx, 8 << 20);
        e.expansion = try Buffer.alloc(e.ctx, 8 << 20);
        e.input = try Buffer.alloc(e.ctx, 32 << 20);
        e.output = try Buffer.alloc(e.ctx, 64 << 20);
        const one: f32 = 1;
        e.one = try e.store(std.mem.asBytes(&one));
        try e.ctx.synchronize();
        try e.program.init(e.ctx);
    }
    pub fn deinit(e: *Engine) void {
        e.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        e.math.deinit(e.ctx);
        e.routes.deinit(e.ctx);
        for (e.saved.items) |*b| b.free(e.ctx);
        e.saved.deinit(e.a);
        e.scratch.free(e.ctx);
        e.program.deinit(e.ctx);
        e.decoder.deinit(e.ctx);
        for (e.cache.items) |*b| b.free(e.ctx);
        e.cache.deinit(e.a);
        e.staging.deinit(e.a);
        e.workspace.free(e.ctx);
        e.expansion.free(e.ctx);
        e.input.free(e.ctx);
        e.output.free(e.ctx);
    }
    // Source bytes are immutable, borrowed through the next stream fence.
    pub fn store(e: *Engine, data: []const u8) !Buffer {
        if (e.cache.items.len == 0 or e.cache.items[e.cache.items.len - 1].len -| e.next < data.len) {
            try e.cache.ensureUnusedCapacity(e.a, 1);
            e.cache.appendAssumeCapacity(try Buffer.alloc(e.ctx, @max(data.len, 64 << 20)));
            e.next = 0;
        }
        const view = try e.cache.items[e.cache.items.len - 1].borrowRange(e.next, data.len);
        e.next = std.mem.alignForward(usize, e.next + data.len, 256);
        try view.copyFromHost(e.ctx, data);
        return view;
    }
    fn product(e: *Engine, m: Matrix, x: []const f32, y: []f32, back: bool) !void {
        const cols = if (back) m.n else m.k;
        const rows = x.len / cols;
        if (rows == 0 or rows * cols != x.len or y.len != rows * (if (back) m.k else m.n) or x.len > e.input.len / 2 or y.len > e.output.len / 4) return error.InvalidShape;
        try e.staging.resize(e.a, x.len);
        const tmp = e.staging.items;
        for (x, tmp) |v, *p| p.* = bf(v);
        try e.input.copyFromHost(e.ctx, std.mem.sliceAsBytes(tmp));
        errdefer e.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try e.contract(m, e.input, e.output, rows, back);
        e.metrics.matrix_fences += 1;
        try e.output.copyToHost(e.ctx, std.mem.sliceAsBytes(y));
        try e.ctx.synchronize();
    }
    // Stream-ordered projection. The expansion is borrowed until the GEMM
    // consumes it. No fence is needed between users of the same stream.
    fn contract(e: *Engine, m: Matrix, src: Buffer, dst: Buffer, rows: usize, back: bool) !void {
        var weight = m.w;
        if (m.scales.len != 0) {
            try e.decoder.decode(e.ctx, .{ .format = .nvfp4, .experts = 1, .in_dim = @intCast(m.k), .out_dim = @intCast(m.n) }, .{ .values = m.w, .scales = m.scales, .amax = m.factor, .denominator = e.one }, 0, e.expansion);
            weight = e.expansion;
        }
        if (back) {
            _ = try e.blas.matmulBf16WeightInputGradientF32OutWithTuning(e.ctx, dst, src, weight, e.workspace, rows, m.k, m.n, .{});
        } else try e.blas.matmulBf16WeightF32Out(e.ctx, dst, src, weight, e.workspace, rows, m.k, m.n);
    }

    // All region entry points drain their stream before returning to the
    // host, including error exits. Rewind only after the invocation ends.
    pub fn finishInvocation(e: *Engine) void {
        e.used = 0;
    }
    fn reserve(e: *Engine, bytes: usize, retain: bool) !Buffer {
        if (retain and e.used == e.saved.items.len) try e.saved.append(e.a, .{});
        const slot = if (retain) &e.saved.items[e.used] else &e.scratch;
        if (slot.len < bytes) {
            const replacement = try Buffer.alloc(e.ctx, bytes);
            if (retain) e.metrics.saved_bytes += bytes - slot.len else e.metrics.scratch_bytes = bytes;
            slot.free(e.ctx);
            slot.* = replacement;
        }
        if (retain) e.used += 1;
        return slot.*;
    }
    fn launch(e: *Engine, entry: Program.Entry, grid: usize, threads: u32, args: anytype) !void {
        var data: [args.len]u64 = @splat(0);
        var refs: [args.len]?*anyopaque = undefined;
        inline for (0..args.len) |i| {
            data[i] = args[i];
            refs[i] = @ptrCast(&data[i]);
        }
        try e.program.launch(e.ctx, entry, @intCast(grid), 1, threads, &refs);
    }
};
pub fn bf(x: f32) u16 {
    const u: u32 = @bitCast(x);
    return @truncate((u +% 0x7fff +% ((u >> 16) & 1)) >> 16);
}
pub fn widen(x: u16) f32 {
    return @bitCast(@as(u32, x) << 16);
}
pub fn dot(x: []const f32, y: []const f32) f32 {
    @setFloatMode(.optimized);
    var r: f32 = 0;
    for (x, y) |u, v| r += u * v;
    return r;
}
pub fn add(x: []f32, y: []const f32, s: f32) void {
    for (x, y) |*u, v| u.* += v * s;
}
const lora = @import("linear_lora_f32.zig");
pub const Factors = struct { values: lora.Factors, gradients: lora.ParameterGradients, rank: u32 };

/// Keep X and XAᵀ in FP32 until the last consumer in the LowRank plan.
/// The frozen branch alone sees the BF16 operand. Adjoint products write
/// partials before accumulating, including when factors are tied.
const Adapted = struct {
    e: *Engine,
    x: Row,
    y: Row,
    m: Matrix,
    factors: Factors,
    state: lora.ForwardState,
    rows: u32,

    const Projection = struct {
        e: *Engine,
        pub fn project(self: @This(), shape: graph.Linear, dst: Buffer, x: Buffer, w: Buffer) !void {
            const e = self.e;
            try e.blas.matmulF32WeightF32OutWithWorkspace(e.ctx, dst, x, w, e.workspace, shape.rows, shape.inputs, shape.outputs);
        }
    };

    fn forward(t: *Tape, x: Row, y: Row, m: Matrix, f: Factors) !Adapted {
        const e = t.e;
        const rows: u32 = @intCast(x.v.len / m.k);
        const rank_count = try std.math.mul(usize, rows, f.rank);
        const bytes = x.v.len * 4;
        if (rows == 0 or f.rank == 0 or f.values.a.len != m.k * f.rank * 4 or f.values.b.len != m.n * f.rank * 4 or f.gradients.a.len != f.values.a.len or f.gradients.b.len != f.values.b.len or bytes / 2 > e.input.len or y.v.len > e.output.len / 4) return error.InvalidShape;
        const key = Tape.Input{ .address = @intFromPtr(x.v.ptr), .len = x.v.len };
        const saved = if (t.record) t.inputs.get(key) else null;
        const layout = try @import("buffer.zig").WorkspaceLayout(2).init(.{ if (saved == null) bytes else 0, rank_count * 4 });
        const slab = try e.reserve(layout.bytes, true);
        if (!t.record) e.used -= 1;
        const fresh, const z = try layout.bind(slab);
        const input = saved orelse fresh;
        const temp = try e.reserve(y.v.len * 4, false);
        const ctx = e.ctx;
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        if (saved == null) {
            try input.copyFromHost(ctx, std.mem.sliceAsBytes(x.v));
            if (t.record) try t.inputs.put(t.a, key, input);
        } else e.metrics.reused_input_bytes += bytes;
        try e.math.convertF32(ctx, e.input, input, @intCast(x.v.len));
        try e.contract(m, e.input, e.output, rows, false);
        const rule = graph.LowRank{ .linear = .{ .rows = rows, .inputs = m.k, .outputs = m.n }, .rank = f.rank };
        try rule.forward(.{ .x = input, .a = f.values.a, .b = f.values.b, .z = z, .delta = temp }, Projection{ .e = e });
        try e.math.accumulateF32(ctx, e.output, temp, @intCast(y.v.len));
        try e.output.copyToHost(ctx, std.mem.sliceAsBytes(y.v));
        try ctx.synchronize();
        e.metrics.matrix_fences += 1;
        return .{ .e = e, .x = x, .y = y, .m = m, .factors = f, .state = .{ .input = input, .rank_values = z, .a = f.values.a, .b = f.values.b }, .rows = rows };
    }

    pub fn reverse(d: @This()) !void {
        const e = d.e;
        const ctx = e.ctx;
        const f = d.factors;
        const layout = try @import("buffer.zig").WorkspaceLayout(5).init(.{
            d.y.g.len * 4, d.state.rank_values.len, d.x.g.len * 4, f.gradients.a.len, f.gradients.b.len,
        });
        const dy, const dz, const dx, const da, const db = try layout.bind(try e.reserve(layout.bytes, false));
        const g = try e.a.alloc(f32, d.x.g.len);
        defer e.a.free(g);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try dy.copyFromHost(ctx, std.mem.sliceAsBytes(d.y.g));
        try e.math.convertF32(ctx, e.input, dy, @intCast(d.y.g.len));
        try e.contract(d.m, e.input, e.output, d.rows, true);
        try lora.backward(ctx, e.blas, .{
            .shape = .{ .rows = d.rows, .input_width = @intCast(d.m.k), .output_width = @intCast(d.m.n), .rank = f.rank },
            .state = d.state,
            .upstream = dy,
            .rank_gradient = dz,
            .workspace = e.workspace,
            .weights = .{ .a = da, .b = db },
            .input = dx,
        });
        try e.math.accumulateF32(ctx, f.gradients.a, da, @intCast(da.len / 4));
        try e.math.accumulateF32(ctx, f.gradients.b, db, @intCast(db.len / 4));
        try e.math.accumulateF32(ctx, e.output, dx, @intCast(g.len));
        try e.output.copyToHost(ctx, std.mem.sliceAsBytes(g));
        try ctx.synchronize();
        e.metrics.matrix_fences += 1;
        add(d.x.g, g, 1);
    }
};

pub const Tape = struct {
    a: Allocator,
    e: *Engine,
    record: bool = true,
    reverse_plan: graph.ReverseTape = .{},
    // As with the adjoints, recorded inputs are immutable and arena-owned
    // through backward. Never reuse a binding on another tape or in scoring.
    inputs: std.AutoHashMapUnmanaged(Input, Buffer) = .empty,
    const Input = struct { address: usize, len: usize };
    pub fn save(t: *Tape, data: anytype) !void {
        if (t.record) try t.reverse_plan.save(t.a, data);
    }
    pub fn backward(t: *Tape) !void {
        try t.reverse_plan.backward();
    }
    pub fn zeros(t: *Tape, n: usize) ![]f32 {
        const x = try t.a.alloc(f32, n);
        @memset(x, 0);
        return x;
    }
    pub fn row(t: *Tape, n: usize) !Row {
        return .{ .v = try t.zeros(n), .g = if (t.record) try t.zeros(n) else &.{} };
    }
    pub fn linear(t: *Tape, x: Row, m: Matrix, f: ?Factors) !Row {
        if (m.k == 0 or m.n == 0 or x.v.len % m.k != 0) return error.InvalidShape;
        const rows = x.v.len / m.k;
        const y = try t.row(rows * m.n);
        if (f) |factors| {
            try t.save(try Adapted.forward(t, x, y, m, factors));
            return y;
        }
        try t.e.product(m, x.v, y.v, false);
        const Op = struct {
            e: *Engine,
            x: Row,
            y: Row,
            m: Matrix,
            pub fn reverse(d: @This()) !void {
                const g = try d.e.a.alloc(f32, d.x.g.len);
                defer d.e.a.free(g);
                try d.e.product(d.m, d.y.g, g, true);
                add(d.x.g, g, 1);
            }
        };
        try t.save(Op{ .e = t.e, .x = x, .y = y, .m = m });
        return y;
    }
    pub fn sum(t: *Tape, x: Row, y: Row) !Row {
        const out = try t.row(x.v.len);
        for (out.v, x.v, y.v) |*p, u, v| p.* = u + v;
        const Op = struct {
            x: Row,
            y: Row,
            out: Row,
            pub fn reverse(d: @This()) !void {
                add(d.x.g, d.out.g, 1);
                add(d.y.g, d.out.g, 1);
            }
        };
        try t.save(Op{ .x = x, .y = y, .out = out });
        return out;
    }
    pub const Act = enum { sigmoid, silu, gelu_tanh, gelu, identity, root };
    pub fn act(t: *Tape, x: Row, op: Act, s: f32) !Row {
        const y = try t.row(x.v.len);
        const deriv = try t.zeros(x.v.len);
        for (x.v, y.v, deriv) |u, *v, *g| {
            const z = u * s;
            switch (op) {
                .identity => {
                    v.* = z;
                    g.* = s;
                },
                .sigmoid, .silu => {
                    const h = 1 / (1 + @exp(-z));
                    v.* = if (op == .silu) z * h else h;
                    g.* = s * h * (if (op == .silu) 1 + z * (1 - h) else 1 - h);
                },
                .gelu_tanh => {
                    const h = std.math.tanh(0.79788456 * z * (1 + 0.044715 * z * z));
                    v.* = 0.5 * z * (1 + h);
                    g.* = 0.5 * s * (1 + h + z * (1 - h * h) * 0.79788456 * (1 + 3 * 0.044715 * z * z));
                },
                .gelu => {
                    const h = 0.5 * (1 + @as(f32, @floatCast(@import("antfly_tile").vmath.erfF64(z * 0.70710678))));
                    v.* = z * h;
                    g.* = s * (h + z * 0.39894228 * @exp(-0.5 * z * z));
                },
                .root => {
                    const a = @sqrt(@max(@abs(z), 1e-6));
                    v.* = std.math.copysign(a, z);
                    g.* = if (@abs(z) < 1e-6) 0 else s * 0.5 / a;
                },
            }
        }
        const Op = struct {
            x: Row,
            y: Row,
            deriv: []f32,
            pub fn reverse(d: @This()) !void {
                for (d.x.g, d.y.g, d.deriv) |*p, v, g| p.* += v * g;
            }
        };
        try t.save(Op{ .x = x, .y = y, .deriv = deriv });
        return y;
    }
    pub fn norm(t: *Tape, x: Row, w: []const f32, b: ?[]const f32, k: usize, offset: f32) !Row {
        const y = try t.row(x.v.len);
        const h = try t.zeros(x.v.len);
        if (k == 0 or x.v.len % k != 0 or w.len == 0 or w.len % k != 0 or (b != null and b.?.len != k)) return error.InvalidShape;
        const inv = try t.zeros(x.v.len / k);
        const scale = 1 / @as(f32, @floatFromInt(k));
        for (inv, 0..) |*r, i| {
            const v = x.v[i * k ..][0..k];
            var mean: f32 = 0;
            if (b != null) {
                for (v) |p| mean += p;
                mean *= scale;
            }
            var ss: f32 = 0;
            for (v) |p| ss += (p - mean) * (p - mean);
            r.* = 1 / @sqrt(ss * scale + 1e-6);
            for (v, 0..) |p, j| {
                const ix = i * k + j;
                h[ix] = (p - mean) * r.*;
                y.v[ix] = h[ix] * (w[ix % w.len] + offset) + if (b) |bias| bias[j] else 0;
            }
        }
        const Op = struct {
            x: Row,
            y: Row,
            w: []const f32,
            k: usize,
            offset: f32,
            h: []f32,
            inv: []f32,
            center: bool,
            pub fn reverse(d: @This()) !void {
                const div = 1 / @as(f32, @floatFromInt(d.k));
                for (d.inv, 0..) |r, i| {
                    var corr: f32 = 0;
                    var mean: f32 = 0;
                    for (i * d.k..(i + 1) * d.k) |j| {
                        const v = d.y.g[j] * (d.w[j % d.w.len] + d.offset);
                        corr += v * d.h[j];
                        if (d.center) mean += v;
                    }
                    for (i * d.k..(i + 1) * d.k) |j| d.x.g[j] += r * (d.y.g[j] * (d.w[j % d.w.len] + d.offset) - (corr * d.h[j] + mean) * div);
                }
            }
        };
        try t.save(Op{ .x = x, .y = y, .w = w, .k = k, .offset = offset, .h = h, .inv = inv, .center = b != null });
        return y;
    }

    // Broadcast either a scalar per block or a repeated row. Reductions
    // may contract the contiguous inner dimension or the outer copies.
    pub fn product(t: *Tape, x: Row, y: Row, cols: usize, block: usize) !Row {
        if (cols == 0 or block == 0 or x.v.len < cols or y.v.len == 0) return error.InvalidShape;
        const r = x.v.len / cols;
        const k = y.v.len / r;
        if (k > cols / block or r * cols != x.v.len or r * k != y.v.len) return error.InvalidShape;
        const o = try t.row(x.v.len);
        for (o.v, 0..) |*p, i| p.* = x.v[i] * y.v[(i / cols) * k + (i % cols) / block % k];
        const Op = struct {
            x: Row,
            y: Row,
            o: Row,
            c: usize,
            b: usize,
            k: usize,
            pub fn reverse(d: @This()) !void {
                for (d.o.g, 0..) |v, i| {
                    const j = (i / d.c) * d.k + (i % d.c) / d.b % d.k;
                    d.x.g[i] += v * d.y.v[j];
                    d.y.g[j] += v * d.x.v[i];
                }
            }
        };
        try t.save(Op{ .x = x, .y = y, .o = o, .c = cols, .b = block, .k = k });
        return o;
    }
    pub fn reduce(t: *Tape, x: Row, cols: usize, k: usize, block: usize, s: f32) !Row {
        if (cols == 0 or k == 0 or block == 0 or k > cols / block or x.v.len % cols != 0) return error.InvalidShape;
        const o = try t.row(x.v.len / cols * k);
        for (x.v, 0..) |v, i| o.v[(i / cols) * k + (i % cols) / block % k] += s * v;
        const Op = struct {
            x: Row,
            o: Row,
            c: usize,
            b: usize,
            k: usize,
            s: f32,
            pub fn reverse(d: @This()) !void {
                for (d.x.g, 0..) |*p, i| p.* += d.s * d.o.g[(i / d.c) * d.k + (i % d.c) / d.b % d.k];
            }
        };
        try t.save(Op{ .x = x, .o = o, .c = cols, .b = block, .k = k, .s = s });
        return o;
    }
    pub fn move(t: *Tape, x: Row, y: Row, k: usize, src: []const usize, dst: []const usize, acc: bool) !void {
        if (k == 0 or src.len != dst.len) return error.InvalidShape;
        for (src, dst) |i, j| {
            if (i >= x.v.len / k or j >= y.v.len / k) return error.InvalidShape;
            const from = x.v[i * k ..][0..k];
            const to = y.v[j * k ..][0..k];
            if (acc) add(to, from, 1) else @memcpy(to, from);
        }
        const Op = struct {
            x: Row,
            y: Row,
            k: usize,
            src: []const usize,
            dst: []const usize,
            pub fn reverse(d: @This()) !void {
                for (d.src, d.dst) |i, j| add(d.x.g[i * d.k ..][0..d.k], d.y.g[j * d.k ..][0..d.k], 1);
            }
        };
        try t.save(Op{ .x = x, .y = y, .k = k, .src = src, .dst = dst });
    }
    pub fn indices(t: *Tape, n: usize, base: usize, stride: usize) ![]usize {
        const v = try t.a.alloc(usize, n);
        for (v, 0..) |*p, i| p.* = base + stride * i;
        return v;
    }
    pub fn slice(t: *Tape, x: Row, k: usize, offset: usize, width: usize) !Row {
        const n = x.v.len / k;
        const o = try t.row(n * width);
        for (0..n) |i| @memcpy(o.v[i * width ..][0..width], x.v[i * k + offset ..][0..width]);
        const Op = struct {
            x: Row,
            o: Row,
            k: usize,
            offset: usize,
            w: usize,
            pub fn reverse(d: @This()) !void {
                for (0..d.x.g.len / d.k) |i| add(d.x.g[i * d.k + d.offset ..][0..d.w], d.o.g[i * d.w ..][0..d.w], 1);
            }
        };
        try t.save(Op{ .x = x, .o = o, .k = k, .offset = offset, .w = width });
        return o;
    }
    pub fn causalConv(t: *Tape, x: Row, w: []const f32, k: usize, dilation: usize) !Row {
        const o = try t.row(x.v.len);
        const taps = w.len / k;
        for (o.v, 0..) |*p, i| {
            for (0..taps) |j| {
                const shift = dilation * k * (taps - 1 - j);
                if (i >= shift) p.* += x.v[i - shift] * w[(i % k) * taps + j];
            }
        }
        const Op = struct {
            x: Row,
            o: Row,
            k: usize,
            taps: usize,
            w: []const f32,
            stride: usize,
            pub fn reverse(d: @This()) !void {
                for (d.o.g, 0..) |v, i| {
                    for (0..d.taps) |j| {
                        const shift = d.stride * d.k * (d.taps - 1 - j);
                        if (i >= shift) d.x.g[i - shift] += v * d.w[i % d.k * d.taps + j];
                    }
                }
            }
        };
        try t.save(Op{ .x = x, .o = o, .k = k, .taps = taps, .w = w, .stride = dilation });
        return o;
    }
    pub fn softmax(x: []f32) void {
        var max: f32 = -std.math.inf(f32);
        for (x) |v| max = @max(max, v);
        var s: f32 = 0;
        for (x) |*p| {
            p.* = @exp(p.* - max);
            s += p.*;
        }
        for (x) |*p| p.* /= s;
    }
    pub fn probabilities(t: *Tape, x: Row, k: usize) !Row {
        const o = try t.row(x.v.len);
        @memcpy(o.v, x.v);
        for (0..x.v.len / k) |i| softmax(o.v[i * k ..][0..k]);
        const Op = struct {
            x: Row,
            o: Row,
            k: usize,
            pub fn reverse(d: @This()) !void {
                for (0..d.x.v.len / d.k) |i| {
                    const v = d.o.sub(i * d.k, d.k);
                    const r = dot(v.v, v.g);
                    for (d.x.g[i * d.k ..][0..d.k], v.v, v.g) |*p, u, g| p.* += u * (g - r);
                }
            }
        };
        try t.save(Op{ .x = x, .o = o, .k = k });
        return o;
    }
    pub fn rotate(t: *Tape, x: Row, angles: []const f32, n: usize, k: usize) !Row {
        if (n == 0 or k == 0 or angles.len % n != 0) return error.InvalidShape;
        const h = angles.len / n;
        const heads = x.v.len / n / k;
        if (2 * h > k or x.v.len != n * k * heads) return error.InvalidShape;
        const o = try t.row(x.v.len);
        @memcpy(o.v, x.v);
        const Op = struct {
            x: Row,
            o: Row,
            k: usize,
            heads: usize,
            angles: []const f32,
            h: usize,
            fn apply(d: @This(), comptime rev: bool) void {
                for (0..d.x.v.len / d.k) |i| {
                    const a = i * d.k;
                    const base = i / d.heads * d.h;
                    for (d.angles[base..][0..d.h], 0..) |theta, j| {
                        const u = a + j;
                        const v = u + d.h;
                        const c = @cos(theta);
                        const s = @sin(theta);
                        if (rev) {
                            d.x.g[u] += d.o.g[u] * c + d.o.g[v] * s;
                            d.x.g[v] += d.o.g[v] * c - d.o.g[u] * s;
                        } else {
                            d.o.v[u] = d.x.v[u] * c - d.x.v[v] * s;
                            d.o.v[v] = d.x.v[v] * c + d.x.v[u] * s;
                        }
                    }
                    if (rev) add(d.x.g[a + 2 * d.h ..][0 .. d.k - 2 * d.h], d.o.g[a + 2 * d.h ..][0 .. d.k - 2 * d.h], 1);
                }
            }
            pub fn reverse(d: @This()) !void {
                d.apply(true);
            }
        };
        const op = Op{ .x = x, .o = o, .k = k, .heads = heads, .angles = angles, .h = h };
        op.apply(false);
        try t.save(op);
        return o;
    }
    pub fn attention(t: *Tape, q: Row, key: Row, v: Row, n: usize, k: usize, causal: bool) !Row {
        if (n == 0 or k == 0 or v.v.len == 0 or key.v.len != v.v.len or q.v.len == 0 or q.v.len % v.v.len != 0 or v.v.len % n != 0 or (v.v.len / n) % k != 0) return error.InvalidShape;
        const h = q.v.len / n / k;
        const kv = v.v.len / n / k;
        const scale = 1 / @sqrt(@as(f32, @floatFromInt(k)));
        const o = try t.row(q.v.len);
        const prob = try t.zeros(n * h * n);
        const Op = struct {
            q: Row,
            key: Row,
            v: Row,
            o: Row,
            n: usize,
            k: usize,
            h: usize,
            kv: usize,
            scale: f32,
            p: []f32,
            causal: bool,
            fn apply(d: @This(), comptime rev: bool) void {
                for (0..d.n * d.h) |i| {
                    const count = if (d.causal) i / d.h + 1 else d.n;
                    const r = d.q.sub(i * d.k, d.k);
                    const out = d.o.sub(i * d.k, d.k);
                    const p = d.p[i * d.n ..][0..count];
                    const head = i % d.h / (d.h / d.kv);
                    if (!rev) {
                        for (p, 0..) |*w, j| w.* = dot(r.v, d.key.sub((j * d.kv + head) * d.k, d.k).v) * d.scale;
                        softmax(p);
                    }
                    const baseline = if (rev) dot(out.v, out.g) else 0;
                    for (p, 0..) |w, j| {
                        const off = (j * d.kv + head) * d.k;
                        const value = d.v.sub(off, d.k);
                        if (rev) {
                            const keyrow = d.key.sub(off, d.k);
                            const ds = d.scale * w * (dot(value.v, out.g) - baseline);
                            add(r.g, keyrow.v, ds);
                            add(keyrow.g, r.v, ds);
                            add(value.g, out.g, w);
                        } else add(out.v, value.v, w);
                    }
                }
            }
            pub fn reverse(d: @This()) !void {
                d.apply(true);
            }
        };
        const op = Op{ .q = q, .key = key, .v = v, .o = o, .n = n, .k = k, .h = h, .kv = kv, .scale = scale, .p = prob, .causal = causal };
        op.apply(false);
        try t.save(op);
        return o;
    }
    /// Vocabulary logits and their adjoint never leave the device. Return
    /// summed loss for reporting and seed the supervised rows with mean dX.
    pub fn seedReadout(t: *Tape, x: Row, m: Matrix, labels: []const i32) !f64 {
        const e = t.e;
        const ctx = e.ctx;
        const rows = labels.len;
        if (!t.record or m.n == 0 or m.k == 0 or rows == 0 or rows * m.k != x.v.len or x.g.len != x.v.len) return error.InvalidShape;
        for (labels) |id| if (id < 0 or id >= m.n) return error.InvalidTrainingLabel;
        const count = try std.math.mul(usize, rows, m.n);
        if (count > e.output.len / 4 or count > e.input.len / 2 or x.v.len > e.output.len / 4 or x.v.len > e.input.len / 2) return error.InvalidShape;
        const layout = try @import("buffer.zig").WorkspaceLayout(4).init(.{ x.v.len * 4, count * 4, rows * 4, rows * 4 });
        const features, const seed, const targets, const losses = try layout.bind(try e.reserve(layout.bytes, false));
        const host = try t.a.alloc(f32, rows);
        const dx = try t.a.alloc(f32, x.g.len);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try targets.copyFromHost(ctx, std.mem.sliceAsBytes(labels));
        try features.copyFromHost(ctx, std.mem.sliceAsBytes(x.v));
        for (e.readout.steps()) |step| switch (step.op) {
            .frozen_projection => {
                try e.math.convertF32(ctx, e.input, features, @intCast(x.v.len));
                try e.contract(m, e.input, e.output, rows, false);
            },
            .zeros_like => try e.math.zeroF32(ctx, seed, @intCast(count)),
            .vocabulary_loss_vjp => {
                try e.math.lossAndVjp(ctx, seed, losses, e.output, targets, @intCast(rows), @intCast(m.n), 1, .uncapped);
            },
            .frozen_projection_vjp => {
                try e.math.convertF32(ctx, e.input, seed, @intCast(count));
                try e.contract(m, e.input, e.output, rows, true);
            },
            else => return error.InvalidTrainingGraph,
        };
        try losses.copyToHost(ctx, std.mem.sliceAsBytes(host));
        try e.output.copyToHost(ctx, std.mem.sliceAsBytes(dx));
        try ctx.synchronize();
        e.metrics.matrix_fences += 1;
        var total_loss: f64 = 0;
        for (host) |v| total_loss += v;
        if (!std.math.isFinite(total_loss)) return error.NonfiniteLoss;
        add(x.g, dx, 1);
        return total_loss;
    }
    pub fn routed(t: *Tape, x: Row, weights: Row, plan: graph.RoutedFeedForward, experts: []const Expert) !Row {
        if (plan.groups.len == 0 or experts.len != plan.groups.len or weights.v.len != plan.order.len or plan.order.len > 65535) return error.InvalidShape;
        try plan.validate();
        const k = experts[0].gate.k;
        const h = experts[0].gate.n;
        if (k == 0 or h == 0 or k > 65535 or h > 65535 or x.v.len != plan.rows * k) return error.InvalidShape;
        for (experts) |expert| {
            if (expert.gate.k != k or expert.up.k != k or expert.gate.n != h or expert.up.n != h or expert.down.k != h or expert.down.n != k) return error.InvalidShape;
        }
        const o = try t.row(x.v.len);
        const op = try Routed.init(t.e, x, weights, o, plan, experts, k, h, t.record);
        try op.run(false);
        try t.save(op);
        return o;
    }
    pub fn delta(t: *Tape, x: Row, a: Row, b: Row, w: []const f32, log: []const f32, bias: []const f32) !Row {
        if (log.len == 0 or log.len > 1024 or a.v.len == 0 or a.v.len % log.len != 0 or a.v.len / log.len > 1024) return error.InvalidShape;
        const n = a.v.len / log.len;
        if (x.v.len % n != 0 or x.v.len / n > 3 * 128 * log.len) return error.InvalidShape;
        const o = try t.row(a.v.len * 128);
        var op = Scan{ .e = t.e, .x = x, .a = a, .b = b, .o = o, .w = w, .log = log, .bias = bias };
        op.state = try op.apply(false, t.record);
        try t.save(op);
        return o;
    }
};

const Scan = struct {
    e: *Engine,
    x: Row,
    a: Row,
    b: Row,
    o: Row,
    w: []const f32,
    log: []const f32,
    bias: []const f32,
    state: Buffer = .{},
    pub fn reverse(d: @This()) !void {
        _ = try d.apply(true, true);
    }
    fn apply(d: @This(), comptime rev: bool, retain: bool) !Buffer {
        const e = d.e;
        const ctx = e.ctx;
        const vh: u32 = @intCast(d.log.len);
        const n: u32 = @intCast(d.a.v.len / vh);
        const width: u32 = @intCast(d.x.v.len / n);
        if (width % 128 != 0 or width <= 128 * vh or n == 0 or n > 1024 or d.b.v.len != n * vh or d.w.len != width * 4 or d.bias.len != vh) return error.InvalidShape;
        const kh = (width / 128 - vh) / 2;
        if (kh == 0 or vh % kh != 0 or (2 * kh + vh) * 128 != width) return error.InvalidShape;
        const count = n * vh;
        const m = n * width;
        const y = count * 128;
        const Layout = @import("buffer.zig").WorkspaceLayout;
        const layout = try Layout(10).init(.{ m * 4, count * 4, count * 4, width * 16, vh * 4, vh * 4, m * 4, count * 8, y * 4, y * 4 });
        const state = if (rev) d.state else try e.reserve(layout.bytes, retain);
        const x, const a, const b, const w, const log, const bias, const qkv, const gates, const core, const residual = try layout.bind(state);
        const contributions = if (rev) try e.a.alloc(f32, m + 2 * count) else &.{};
        defer if (rev) e.a.free(contributions);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        const wide: u32 = 0;
        if (!rev) {
            inline for (.{ x, a, b, w, log, bias }, .{ d.x.v, d.a.v, d.b.v, d.w, d.log, d.bias }) |buf, v| try buf.copyFromHost(ctx, std.mem.sliceAsBytes(v));
            for (e.scan.forward()) |step| switch (step.op) {
                .depthwise_l2 => try e.launch(.causal_depthwise4_l2_f32_vjp, n * (2 * kh + vh), 128, .{ x.ptr, w.ptr, qkv.ptr, @as(u64, 0), kh, vh, wide }),
                .delta_gates => try e.launch(.delta_gates_f32, (count + 255) / 256, 256, .{ a.ptr, b.ptr, log.ptr, bias.ptr, gates.ptr, vh, count, wide }),
                .delta_scan => try e.launch(.delta128_innovation_f32, vh * 128, 32, .{ qkv.ptr, gates.ptr, core.ptr, residual.ptr, n, kh, vh }),
                else => return error.InvalidTrainingGraph,
            };
            try core.copyToHost(ctx, std.mem.sliceAsBytes(d.o.v));
        } else {
            const tmp = try Layout(6).init(.{ m * 4, y * 4, count * 4, count * 4, m * 4, n * (vh / kh) * 128 * 128 * 4 });
            const grad, const dg, const da, const db, const dx, const ds = try tmp.bind(try e.reserve(tmp.bytes, false));
            // Only the innovation residual is live from the output bundle.
            const dc = core;
            try dc.copyFromHost(ctx, std.mem.sliceAsBytes(d.o.g));
            for (e.scan.backward()) |step| switch (step.op) {
                .delta_scan_vjp => for (0..kh) |i| {
                    const first: u32 = @intCast(i * (vh / kh));
                    try e.launch(.delta128_value_adjoint_f32, vh / kh * 128, 32, .{ qkv.ptr, gates.ptr, dc.ptr, ds.ptr, grad.ptr, n, kh, vh, first });
                    try e.launch(.delta128_key_adjoint_f32, 128, 128, .{ qkv.ptr, gates.ptr, dc.ptr, residual.ptr, ds.ptr, grad.ptr, dg.ptr, n, kh, vh, first });
                },
                .delta_gates_vjp => try e.launch(.delta128_gate_adjoint_f32, count, 128, .{ a.ptr, log.ptr, bias.ptr, gates.ptr, residual.ptr, dg.ptr, grad.ptr, da.ptr, db.ptr, kh, vh, wide }),
                .depthwise_l2_vjp => {
                    try e.launch(.causal_depthwise4_l2_f32_vjp, n * (2 * kh + vh), 128, .{ x.ptr, w.ptr, qkv.ptr, grad.ptr, kh, vh, wide });
                    try e.launch(.causal_depthwise4_f32_adjoint, (m + 255) / 256, 256, .{ grad.ptr, w.ptr, dx.ptr, width, m });
                },
                else => return error.InvalidTrainingGraph,
            };
            // Other uses of these rows may already have contributed gradients.
            const parts = .{ contributions[0..m], contributions[m..][0..count], contributions[m + count ..] };
            inline for (.{ dx, da, db }, parts) |buf, v| try buf.copyToHost(ctx, std.mem.sliceAsBytes(v));
            try ctx.synchronize();
            inline for (.{ d.x.g, d.a.g, d.b.g }, parts) |g, v| add(g, v, 1);
            e.metrics.retained_scan_vjps += 1;
            return state;
        }
        try ctx.synchronize();
        return state;
    }
};

/// Matrices for one active group, ordered by RoutedFeedForward.groups.
pub const Expert = struct { gate: Matrix, up: Matrix, down: Matrix };

const Routed = struct {
    const Plan = graph.RoutedFeedForward;
    const Layout = @import("buffer.zig").WorkspaceLayout;
    const State = enum { order, slots, weights, gate, up, projected };
    const Temp = enum { token, grouped, hidden, activation_bf16, packed_up, dx_gate, dx_up, dw };
    e: *Engine,
    plan: Plan,
    experts: []const Expert,
    x: Row,
    weights: Row,
    out: Row,
    k: usize,
    h: usize,
    state: std.EnumArray(State, Buffer),

    fn init(e: *Engine, x: Row, weights: Row, out: Row, plan: Plan, experts: []const Expert, k: usize, h: usize, retain: bool) !Routed {
        const r = plan.order.len;
        const layout = try Layout(State).init(.init(.{ .order = r * 4, .slots = r * 4, .weights = r * 4, .gate = r * h * 4, .up = r * h * 4, .projected = r * k * 4 }));
        // Inference needs this storage only until the forward fence.
        const slab = try e.reserve(layout.bytes, true);
        if (!retain) e.used -= 1;
        return .{ .e = e, .plan = plan, .experts = experts, .x = x, .weights = weights, .out = out, .k = k, .h = h, .state = try layout.bindNamed(slab) };
    }

    pub fn reverse(d: @This()) !void {
        try d.run(true);
    }
    fn run(d: @This(), comptime rev: bool) !void {
        const e = d.e;
        const ctx = e.ctx;
        const r = d.plan.order.len;
        const rh = r * d.h;
        const rk = r * d.k;
        const layout = try Layout(Temp).init(.init(.{
            .token = d.x.v.len * 4,
            .grouped = rk * 2,
            .hidden = if (rev) rh * 4 else 0,
            .activation_bf16 = rh * 2,
            .packed_up = if (rev) rh * 2 else 0,
            .dx_gate = if (rev) rk * 4 else 0,
            .dx_up = if (rev) rk * 4 else 0,
            .dw = if (rev) r * 4 else 0,
        }));
        const tmp = try layout.bindNamed(try e.reserve(layout.bytes, false));
        const backend = Commands{ .d = &d, .tmp = tmp };
        const host = if (rev) try e.a.alloc(f32, d.x.v.len + r) else d.out.v;
        defer if (rev) e.a.free(host);
        try e.routes.program.init(ctx);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        try tmp.get(.token).copyFromHost(ctx, std.mem.sliceAsBytes(if (rev) d.out.g else d.x.v));
        if (rev) {
            try d.plan.backward(backend);
            try tmp.get(.dw).copyToHost(ctx, std.mem.sliceAsBytes(host[d.x.v.len..]));
        } else {
            try d.state.get(.order).copyFromHost(ctx, std.mem.sliceAsBytes(d.plan.order));
            try d.state.get(.slots).copyFromHost(ctx, std.mem.sliceAsBytes(d.plan.slots));
            try d.state.get(.weights).copyFromHost(ctx, std.mem.sliceAsBytes(d.weights.v));
            try d.plan.forward(backend);
        }
        try tmp.get(.token).copyToHost(ctx, std.mem.sliceAsBytes(host[0..d.x.v.len]));
        try ctx.synchronize();
        e.metrics.routed_groups += d.plan.groups.len;
        e.metrics.routed_fences += 1;
        if (rev) {
            add(d.weights.g, host[d.x.v.len..], 1);
            add(d.x.g, host[0..d.x.v.len], 1);
        }
    }

    const Commands = struct {
        d: *const Routed,
        tmp: std.EnumArray(Temp, Buffer),

        fn launch(c: @This(), comptime entry: anytype, n: usize, rows: usize, args: anytype) !void {
            var data: [args.len]u64 = undefined;
            var refs: [args.len]?*anyopaque = undefined;
            inline for (0..args.len) |i| {
                data[i] = args[i];
                refs[i] = @ptrCast(&data[i]);
            }
            try c.d.e.routes.program.launch(c.d.e.ctx, entry, @intCast((n + 255) / 256), @intCast(rows), 256, &refs);
        }
        pub fn gather(c: @This(), comptime rev: bool) !void {
            const d = c.d;
            try c.launch(.training_gather_f32, d.k, d.plan.order.len, .{ c.tmp.get(.grouped).ptr, c.tmp.get(.token).ptr, d.state.get(.order).ptr, if (rev) d.state.get(.weights).ptr else @as(u64, 0), d.k, d.plan.top_k });
        }
        pub fn combine(c: @This(), comptime rev: bool) !void {
            const d = c.d;
            try c.launch(.training_mix_f32, d.k, d.plan.rows, .{ c.tmp.get(.token).ptr, if (rev) c.tmp.get(.dx_gate).ptr else d.state.get(.projected).ptr, if (rev) c.tmp.get(.dx_up).ptr else @as(u64, 0), d.state.get(.weights).ptr, d.state.get(.order).ptr, d.state.get(.slots).ptr, d.k, d.plan.top_k });
        }
        pub fn routeVjp(c: @This()) !void {
            const d = c.d;
            try c.launch(.training_weights_f32, d.plan.order.len, 1, .{ c.tmp.get(.dw).ptr, d.state.get(.projected).ptr, c.tmp.get(.token).ptr, d.state.get(.order).ptr, d.k, d.plan.top_k, d.plan.order.len });
        }
        fn part(buf: Buffer, g: Plan.Group, stride: usize) !Buffer {
            return buf.borrowRange(g.start * stride, g.count * stride);
        }
        pub fn expand(c: @This(), g: Plan.Group, i: usize) !void {
            const d = c.d;
            const src = try part(c.tmp.get(.grouped), g, d.k * 2);
            try d.e.contract(d.experts[i].up, src, try part(d.state.get(.up), g, d.h * 4), g.count, false);
            try d.e.contract(d.experts[i].gate, src, try part(d.state.get(.gate), g, d.h * 4), g.count, false);
        }
        pub fn project(c: @This(), g: Plan.Group, i: usize, comptime rev: bool) !void {
            const d = c.d;
            const src = if (rev) try part(c.tmp.get(.grouped), g, d.k * 2) else try part(c.tmp.get(.activation_bf16), g, d.h * 2);
            const dst = if (rev) try part(c.tmp.get(.hidden), g, d.h * 4) else try part(d.state.get(.projected), g, d.k * 4);
            try d.e.contract(d.experts[i].down, src, dst, g.count, rev);
        }
        pub fn activate(c: @This(), comptime rev: bool) !void {
            const d = c.d;
            const n = d.plan.order.len * d.h;
            try c.launch(.training_silu_ordered, n, 1, .{
                d.state.get(.gate).ptr,          d.state.get(.up).ptr,                                if (rev) c.tmp.get(.hidden).ptr else @as(u64, 0),
                c.tmp.get(.activation_bf16).ptr, if (rev) c.tmp.get(.packed_up).ptr else @as(u64, 0), n,
            });
        }
        pub fn expandVjp(c: @This(), g: Plan.Group, i: usize) !void {
            const d = c.d;
            try d.e.contract(d.experts[i].gate, try part(c.tmp.get(.activation_bf16), g, d.h * 2), try part(c.tmp.get(.dx_gate), g, d.k * 4), g.count, true);
            try d.e.contract(d.experts[i].up, try part(c.tmp.get(.packed_up), g, d.h * 2), try part(c.tmp.get(.dx_up), g, d.k * 4), g.count, true);
        }
    };
};
