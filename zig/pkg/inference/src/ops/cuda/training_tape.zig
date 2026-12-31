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

//! Device rows live until the training invocation has consumed every
//! adjoint. Uploads borrow arena-owned storage through the invocation fence.
const std = @import("std");
const graph = @import("ml").graph.training;
const Context = @import("context.zig").CudaContext;
const Buffer = @import("buffer.zig").DeviceBuffer;
const Blas = @import("cublaslt.zig").CublasLt;
const Packed = @import("block_scaled_projection_training.zig");
const delta_training = @import("bidirectional_delta_training.zig");
const Program = delta_training.Program;
const Allocator = std.mem.Allocator;
pub const Row = struct {
    v: Buffer,
    slot: ?*Gradient = null,
    offset: usize = 0,
    n: usize,

    // Views share the whole gradient. Materialize it only at the first
    // contributing edge, zeroing even the prefix outside a suffix view.
    const Gradient = struct {
        e: *Engine,
        bytes: usize,
        backing: Buffer = .{},
        retired: bool = false,
    };
    pub fn grad(x: Row) !Buffer {
        const slot = x.slot orelse return error.MissingTrainingGradient;
        if (slot.retired) return error.RetiredTrainingGradient;
        if (slot.backing.len == 0) {
            slot.backing = try slot.e.acquireGradient(slot.bytes);
            try slot.e.math.zeroF32(slot.e.ctx, slot.backing, @intCast(slot.bytes / 4));
        }
        return slot.backing.borrowRange(x.offset, x.v.len);
    }
    pub fn retireGradient(x: Row) !void {
        const slot = x.slot orelse return error.MissingTrainingGradient;
        if (slot.retired or x.offset != 0 or x.v.len != slot.bytes) return error.InvalidGradientOwner;
        if (slot.backing.len != 0) try slot.e.free_gradients.append(slot.e.a, slot.backing);
        slot.retired = true;
    }
    pub fn sub(x: Row, offset: usize, n: usize) Row {
        std.debug.assert(offset <= x.n and n <= x.n - offset);
        return .{ .v = x.v.borrowRange(offset * 4, n * 4) catch unreachable, .slot = x.slot, .offset = x.offset + offset * 4, .n = n };
    }
};
fn bits(v: f32) u32 {
    return @bitCast(v);
}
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

    activations: graph.ActivationPolicy = .retained,
    expert_schedule: graph.RoutedFeedForward.Schedule = .auto,
    slab: Buffer = .{},
    next: usize = 0,
    cursor: usize = 0,
    free_gradients: std.ArrayList(Buffer) = .empty,
    pub const Metrics = struct {
        attention_vjps: usize = 0,
        routing_readbacks: usize = 0,
        device_routes: usize = 0,
        bank_products: usize = 0,
        bank_uploads: usize = 0,
        label_readbacks: usize = 0,
        update_reports: usize = 0,
        replayed_regions: usize = 0,
        gradient_reuses: usize = 0,
        retired_activation_bytes: usize = 0,
        projection_calls: usize = 0,
        retained_scan_vjps: usize = 0,
        chunked_scan_vjps: usize = 0,
        readbacks: usize = 0,
        readback_bytes: usize = 0,
        routed_groups: usize = 0,
        saved_bytes: usize = 0,
        scratch_bytes: usize = 0,
    };
    pub fn init(e: *Engine) !void {
        e.expert_schedule = try e.expert_schedule.resolve(ExpertBank.support(e.ctx));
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
        e.free_gradients.deinit(e.a);
        e.scratch.free(e.ctx);
        e.program.deinit(e.ctx);
        e.decoder.deinit(e.ctx);
        for (e.cache.items) |*b| b.free(e.ctx);
        e.cache.deinit(e.a);

        e.workspace.free(e.ctx);
        e.expansion.free(e.ctx);
        e.input.free(e.ctx);
        e.output.free(e.ctx);
    }
    // Source bytes are immutable, borrowed through the next stream fence.
    pub fn store(e: *Engine, data: []const u8) !Buffer {
        // Large mapped transfers own their exact allocation. Keep the
        // current small-object slab open for subsequent descriptors and
        // dense matrices, even when the next expert span is 64 MiB.
        const capacity = 64 << 20;
        if (data.len >= capacity / 2) {
            try e.cache.ensureUnusedCapacity(e.a, 1);
            const owned = try Buffer.alloc(e.ctx, data.len);
            e.cache.appendAssumeCapacity(owned);
            const view = try owned.borrowRange(0, data.len);
            try view.copyFromHost(e.ctx, data);
            return view;
        }
        if (e.slab.len -| e.next < data.len) {
            try e.cache.ensureUnusedCapacity(e.a, 1);
            const slab = try Buffer.alloc(e.ctx, capacity);
            e.cache.appendAssumeCapacity(slab);
            e.slab = try slab.borrowRange(0, capacity);
            e.next = 0;
        }
        const view = try e.slab.borrowRange(e.next, data.len);
        e.next = std.mem.alignForward(usize, e.next + data.len, 256);
        try view.copyFromHost(e.ctx, data);
        return view;
    }
    // Stream-ordered projection. The expansion is borrowed until the GEMM
    // consumes it. No fence is needed between users of the same stream.
    fn contract(e: *Engine, m: Matrix, src: Buffer, dst: Buffer, rows: usize, back: bool) !void {
        e.metrics.projection_calls += 1;
        var weight = m.w;
        if (m.scales.len != 0) {
            try e.decoder.decode(e.ctx, .{ .format = .nvfp4, .experts = 1, .in_dim = @intCast(m.k), .out_dim = @intCast(m.n) }, .{ .values = m.w, .scales = m.scales, .amax = m.factor, .denominator = e.one }, 0, e.expansion);
            weight = e.expansion;
        }
        if (back) {
            _ = try e.blas.matmulBf16WeightInputGradientF32OutWithTuning(e.ctx, dst, src, weight, e.workspace, rows, m.k, m.n, .{});
        } else try e.blas.matmulBf16WeightF32Out(e.ctx, dst, src, weight, e.workspace, rows, m.k, m.n);
    }

    // A failed launch must also drain outstanding copies before freeing
    // host staging data or rewinding device storage.
    pub fn finishInvocation(e: *Engine) void {
        e.ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        e.rewind();
    }

    // A synchronous final report already drains all borrowed uploads.
    pub fn finishWithReport(e: *Engine, result: Buffer, host: []u8) !void {
        if (result.len != host.len) return error.InvalidShape;
        try e.download(result, host);
        e.metrics.update_reports += 1;
        e.rewind();
    }

    fn rewind(e: *Engine) void {
        e.free_gradients.clearRetainingCapacity();
        e.used = 0;
        e.cursor = 0;
    }

    // The same stream consumes the old gradient before the zero for
    // its next owner. Return an exact-size view even when reusing a
    // larger slab, and preserve the slab capacity for later users.
    fn acquireGradient(e: *Engine, bytes: usize) !Buffer {
        var best: ?usize = null;
        for (e.free_gradients.items, 0..) |b, i| {
            if (b.len < bytes) continue;
            if (best == null or b.len < e.free_gradients.items[best.?].len) best = i;
            if (b.len == bytes) break;
        }
        if (best) |i| {
            e.metrics.gradient_reuses += 1;
            return e.free_gradients.swapRemove(i);
        }
        return e.reserve(bytes, true);
    }
    fn reserve(e: *Engine, bytes: usize, retain: bool) !Buffer {
        if (bytes == 0) return .{};
        if (!retain) {
            if (e.scratch.len < bytes) {
                const next = try Buffer.alloc(e.ctx, @max(bytes, 64 << 20));
                e.scratch.free(e.ctx);
                e.scratch = next;
                e.metrics.scratch_bytes = next.len;
            }
            return e.scratch.borrowRange(0, bytes);
        }
        const capacity = 64 << 20;
        if (bytes > capacity) return error.InvalidShape;
        if (e.cursor + bytes > capacity) {
            e.used += 1;
            e.cursor = 0;
        }
        if (e.used == e.saved.items.len) {
            try e.saved.ensureUnusedCapacity(e.a, 1);
            e.saved.appendAssumeCapacity(try Buffer.alloc(e.ctx, capacity));
            e.metrics.saved_bytes += capacity;
        }
        const b = try e.saved.items[e.used].borrowRange(e.cursor, bytes);
        e.cursor = std.mem.alignForward(usize, e.cursor + bytes, 256);
        return b;
    }
    fn upload(e: *Engine, bytes: []const u8) !Buffer {
        const b = try e.reserve(bytes.len, true);
        if (bytes.len != 0) try b.copyFromHost(e.ctx, bytes);
        return b;
    }
    fn download(e: *Engine, b: Buffer, bytes: []u8) !void {
        try b.copyToHost(e.ctx, bytes);
        try e.ctx.synchronize();
        e.metrics.readbacks += 1;
        e.metrics.readback_bytes += bytes.len;
    }
    fn accumulate(e: *Engine, dst: Buffer, src: Buffer) !void {
        if (dst.len != src.len or dst.len == 0) return error.InvalidShape;
        try e.math.accumulateF32(e.ctx, dst, src, @intCast(dst.len / 4));
    }
    fn point(e: *Engine, entry: Program.Entry, n: usize, args: anytype) !void {
        try e.launch(entry, (n + 255) / 256, 256, args);
    }
    fn launch(e: *Engine, entry: Program.Entry, grid: usize, threads: u32, args: anytype) !void {
        try e.gridLaunch(entry, grid, 1, threads, args);
    }
    fn gridLaunch(e: *Engine, entry: Program.Entry, grid: usize, planes: usize, threads: u32, args: anytype) !void {
        var data: [args.len]u64 = @splat(0);
        var refs: [args.len]?*anyopaque = undefined;
        inline for (0..args.len) |i| {
            data[i] = args[i];
            refs[i] = @ptrCast(&data[i]);
        }
        try e.program.launch(e.ctx, entry, @intCast(grid), @intCast(planes), threads, &refs);
    }
};
pub fn bf(x: f32) u16 {
    const u: u32 = @bitCast(x);
    return @truncate((u +% 0x7fff +% ((u >> 16) & 1)) >> 16);
}
pub fn widen(x: u16) f32 {
    return @bitCast(@as(u32, x) << 16);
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
        const rows: u32 = @intCast(x.n / m.k);
        if (f.rank == 0 or f.values.a.len != m.k * f.rank * 4 or f.values.b.len != m.n * f.rank * 4 or f.gradients.a.len != f.values.a.len or f.gradients.b.len != f.values.b.len) return error.InvalidShape;
        const z = try e.reserve(@as(usize, rows) * f.rank * 4, true);
        const temp = try e.reserve(y.v.len, false);
        const rule = graph.LowRank{ .linear = .{ .rows = rows, .inputs = m.k, .outputs = m.n }, .rank = f.rank };
        try rule.forward(.{ .x = x.v, .a = f.values.a, .b = f.values.b, .z = z, .delta = temp }, Projection{ .e = e });
        try e.accumulate(y.v, temp);
        return .{ .e = e, .x = x, .y = y, .m = m, .factors = f, .state = .{ .input = x.v, .rank_values = z, .a = f.values.a, .b = f.values.b }, .rows = rows };
    }
    pub fn reverse(d: @This()) !void {
        const e = d.e;
        const ctx = e.ctx;
        const f = d.factors;
        const layout = try @import("buffer.zig").WorkspaceLayout(4).init(.{ d.state.rank_values.len, d.x.v.len, f.gradients.a.len, f.gradients.b.len });
        const dz, const dx, const da, const db = try layout.bind(try e.reserve(layout.bytes, false));
        const dy = try d.y.grad();
        try e.math.convertF32(ctx, e.input, dy, @intCast(d.y.n));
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
        const base = try e.output.borrowRange(0, d.x.v.len);
        try e.accumulate(base, dx);
        try e.accumulate(try d.x.grad(), base);
    }
};

/// The graph retains a range of the forward arena through the matching
/// pullback. After that instruction the same stream may reuse it for
/// gradients. Reverse scratch and the loss report live past the last mark.
pub const ActivationLease = struct {
    const Mark = struct { page: usize, offset: usize };
    start: Mark = undefined,
    end: ?Mark = null,

    fn mark(e: *Engine) Mark {
        return .{ .page = e.used, .offset = e.cursor };
    }
    pub fn begin(lease: *ActivationLease, e: *Engine) void {
        lease.start = mark(e);
    }
    pub fn seal(lease: *ActivationLease, e: *Engine) void {
        lease.end = mark(e);
    }
    pub fn release(lease: *ActivationLease, e: *Engine) void {
        const end = lease.end orelse return;
        lease.end = null;
        for (lease.start.page..end.page + 1) |i| {
            const start = if (i == lease.start.page) lease.start.offset else 0;
            const limit = if (i == end.page) end.offset else e.saved.items[i].len;
            if (start >= limit) continue;
            const part = e.saved.items[i].borrowRange(start, limit - start) catch unreachable;
            // Reuse is optional on host allocation failure.
            e.free_gradients.append(e.a, part) catch return;
            e.metrics.retired_activation_bytes += part.len;
        }
    }
};

pub const Tape = struct {
    a: Allocator,
    e: *Engine,
    record: bool = true,
    planned: ?graph.ActivationPolicy.Schedule = null,
    reverse_plan: graph.ReverseTape = .{},
    fn save(t: *Tape, result: Row, data: anytype) !void {
        if (t.record) try t.reverse_plan.saveResult(t.a, result, data);
    }
    /// A region is pure with one differentiable input. Weights and
    /// metadata outlive the pass. The last operation must own its output.
    /// Stream order makes rewinding the device stack safe without a fence.
    pub fn region(t: *Tape, x: Row, op: anytype) !Row {
        const schedule = t.planned orelse t.e.activations.schedule(t.record);
        if (schedule == .capture) return op.forward(t, x);
        const Op = @TypeOf(op);
        const Replay = struct {
            a: Allocator,
            e: *Engine,
            x: Row,
            y: Row,
            op: Op,
            pub fn reverse(d: @This()) !void {
                const e = d.e;
                // Only boundary gradients may escape the rewind. Allocate
                // both before the mark and isolate the local free list.
                const dy = try d.y.grad();
                _ = try d.x.grad();
                const saved = e.free_gradients;
                e.free_gradients = .empty;
                const page = e.used;
                const offset = e.cursor;
                defer {
                    e.free_gradients.deinit(e.a);
                    e.free_gradients = saved;
                    e.used = page;
                    e.cursor = offset;
                }
                var local = Tape{ .a = d.a, .e = e };
                const y = try d.op.forward(&local, d.x);
                if (y.n != d.y.n or y.slot == d.x.slot or y.offset != 0) return error.InvalidCheckpointRegion;
                try (try y.grad()).copyFromDevice(e.ctx, dy, dy.len);
                try local.backward();
                e.metrics.replayed_regions += 1;
            }
        };
        const out = try t.row(x.n);
        const page = t.e.used;
        const offset = t.e.cursor;
        defer {
            t.e.used = page;
            t.e.cursor = offset;
        }
        var forward = Tape{ .a = t.a, .e = t.e, .record = false };
        const result = try op.forward(&forward, x);
        if (result.n != x.n or result.v.ptr == x.v.ptr or result.offset != 0) return error.InvalidCheckpointRegion;
        try out.v.copyFromDevice(t.e.ctx, result.v, out.v.len);
        if (schedule == .checkpoint) try t.save(out, Replay{ .a = t.a, .e = t.e, .x = x, .y = out, .op = op });
        return out;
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
        if (n == 0 or n > std.math.maxInt(u32)) return error.InvalidShape;
        const v = try t.e.reserve(n * 4, true);
        const slot = if (t.record) try t.a.create(Row.Gradient) else null;
        if (slot) |g| g.* = .{ .e = t.e, .bytes = v.len };
        return .{ .v = v, .slot = slot, .n = n };
    }
    pub fn input(t: *Tape, values: []const f32) !Row {
        const x = try t.row(values.len);
        try x.v.copyFromHost(t.e.ctx, std.mem.sliceAsBytes(values));
        return x;
    }
    pub fn read(t: *Tape, b: Buffer) ![]f32 {
        const out = try t.a.alloc(f32, b.len / 4);
        try t.e.download(b, std.mem.sliceAsBytes(out));
        return out;
    }
    pub fn linear(t: *Tape, x: Row, m: Matrix, f: ?Factors) !Row {
        const e = t.e;
        if (m.k == 0 or m.n == 0 or x.n % m.k != 0) return error.InvalidShape;
        const rows = x.n / m.k;
        const n = try std.math.mul(usize, rows, m.n);
        if (@max(x.n, n) > @min(e.input.len / 2, e.output.len / 4)) return error.InvalidShape;
        const y = try t.row(n);
        try e.math.convertF32(e.ctx, e.input, x.v, @intCast(x.n));
        try e.contract(m, e.input, y.v, rows, false);
        if (f) |factors| {
            try t.save(y, try Adapted.forward(t, x, y, m, factors));
        } else {
            const Op = struct {
                e: *Engine,
                x: Row,
                y: Row,
                m: Matrix,
                pub fn reverse(d: @This()) !void {
                    try d.e.math.convertF32(d.e.ctx, d.e.input, try d.y.grad(), @intCast(d.y.n));
                    try d.e.contract(d.m, d.e.input, d.e.output, d.x.n / d.m.k, true);
                    try d.e.accumulate(try d.x.grad(), try d.e.output.borrowRange(0, d.x.v.len));
                }
            };
            try t.save(y, Op{ .e = e, .x = x, .y = y, .m = m });
        }
        return y;
    }
    pub fn addBias(t: *Tape, x: Row, b: []const f32) !void {
        if (b.len == 0 or x.n % b.len != 0) return error.InvalidShape;
        const w = try t.e.upload(std.mem.sliceAsBytes(b));
        try t.e.point(.add_periodic_f32, x.n, .{ x.v.ptr, x.v.ptr, w.ptr, x.n, b.len, bits(1) });
    }
    pub fn sum(t: *Tape, x: Row, y: Row) !Row {
        if (x.n != y.n) return error.InvalidShape;
        const out = try t.row(x.n);
        try t.e.point(.add_periodic_f32, x.n, .{ out.v.ptr, x.v.ptr, y.v.ptr, x.n, x.n, bits(1) });
        const Op = struct {
            e: *Engine,
            x: Row,
            y: Row,
            o: Row,
            pub fn reverse(d: @This()) !void {
                try d.e.accumulate(try d.x.grad(), try d.o.grad());
                try d.e.accumulate(try d.y.grad(), try d.o.grad());
            }
        };
        try t.save(out, Op{ .e = t.e, .x = x, .y = y, .o = out });
        return out;
    }
    pub const Act = enum(u32) { sigmoid, silu, identity, root, gelu_tanh, gelu };
    pub fn act(t: *Tape, x: Row, kind: Act, scale: f32) !Row {
        const Op = struct {
            e: *Engine,
            x: Row,
            y: Row,
            kind: Act,
            scale: f32,
            fn run(d: @This(), comptime rev: bool) !void {
                const seed = if (rev) (try d.y.grad()).ptr else @as(u64, 0);
                try d.e.point(.scaled_gate_f32_vjp, d.x.n, .{ if (rev) (try d.x.grad()).ptr else d.y.v.ptr, d.x.v.ptr, seed, d.x.n, bits(d.scale), @backingInt(d.kind) });
            }
            pub fn reverse(d: @This()) !void {
                try d.run(true);
            }
        };
        const op = Op{ .e = t.e, .x = x, .y = try t.row(x.n), .kind = kind, .scale = scale };
        try op.run(false);
        try t.save(op.y, op);
        return op.y;
    }
    pub fn norm(t: *Tape, x: Row, w: []const f32, b: ?[]const f32, k: usize, offset: f32) !Row {
        if (k == 0 or w.len == 0 or w.len % k != 0 or x.n % w.len != 0 or w.len / k > 65535 or (b != null and b.?.len != k)) return error.InvalidShape;
        const Op = struct {
            e: *Engine,
            x: Row,
            y: Row,
            w: Buffer,
            b: Buffer,
            k: usize,
            offset: f32,
            fn run(d: @This(), comptime rev: bool) !void {
                const dst = if (rev) try d.x.grad() else d.y.v;
                try d.e.gridLaunch(.norm_ordered_f32, d.x.v.len / d.w.len, d.w.len / 4 / d.k, 256, .{ d.x.v.ptr, d.w.ptr, d.b.ptr, if (rev) (try d.y.grad()).ptr else @as(u64, 0), dst.ptr, d.k, bits(1e-6), bits(d.offset) });
            }
            pub fn reverse(d: @This()) !void {
                try d.run(true);
            }
        };
        const op = Op{ .e = t.e, .x = x, .y = try t.row(x.n), .w = try t.e.upload(std.mem.sliceAsBytes(w)), .b = if (b) |a| try t.e.upload(std.mem.sliceAsBytes(a)) else .{}, .k = k, .offset = offset };
        try op.run(false);
        try t.save(op.y, op);
        return op.y;
    }
    const Blocks = struct {
        e: *Engine,
        mode: enum { product, repeat, reduce },
        wide: Row,
        small: Row,
        out: Row,
        c: usize,
        b: usize,
        k: usize,
        scale: f32,
        fn expand(d: @This(), dst: Buffer, x: Buffer, y: Buffer, rev: bool) !void {
            try d.e.point(.broadcast_product_f32_vjp, d.wide.n, .{ dst.ptr, x.ptr, y.ptr, d.wide.n, d.c, d.k, d.b, @as(u32, @intFromBool(rev)), bits(d.scale) });
        }
        fn collapse(d: @This(), dst: Buffer, x: Buffer, dy: Buffer) !void {
            const n = d.wide.n / d.c * d.k;
            try d.e.point(.reduce_blocks_f32, n, .{ dst.ptr, x.ptr, dy.ptr, n, d.c, d.k, d.b, bits(d.scale) });
        }
        pub fn reverse(d: @This()) !void {
            if (d.mode == .reduce) return d.expand(try d.wide.grad(), .{}, try d.out.grad(), true);
            if (d.mode == .repeat) {
                const temp = try d.e.reserve(d.small.v.len, false);
                try d.collapse(temp, try d.out.grad(), .{});
                return d.e.accumulate(try d.small.grad(), temp);
            }
            try d.expand(try d.wide.grad(), try d.out.grad(), d.small.v, true);
            try d.collapse(try d.small.grad(), d.wide.v, try d.out.grad());
        }
    };
    pub fn product(t: *Tape, x: Row, y: Row, cols: usize, block: usize) !Row {
        if (cols == 0 or block == 0 or x.n % cols != 0 or y.n % (x.n / cols) != 0) return error.InvalidShape;
        const k = y.n / (x.n / cols);
        if (k == 0 or k > cols / block) return error.InvalidShape;
        const op = Blocks{ .mode = .product, .e = t.e, .wide = x, .small = y, .out = try t.row(x.n), .c = cols, .k = k, .b = block, .scale = 1 };
        try op.expand(op.out.v, x.v, y.v, false);
        try t.save(op.out, op);
        return op.out;
    }
    /// Repeat is the transpose of grouped column reduction. Its input
    /// gradient may already contain contributions from sibling paths.
    pub fn repeat(t: *Tape, x: Row, cols: usize, k: usize) !Row {
        if (cols == 0 or k == 0 or cols % k != 0 or x.n % k != 0) return error.InvalidShape;
        const o = try t.row(try std.math.mul(usize, x.n / k, cols));
        const op = Blocks{ .mode = .repeat, .e = t.e, .wide = .{ .v = .{}, .n = o.n }, .small = x, .out = o, .c = cols, .b = 1, .k = k, .scale = 1 };
        try op.expand(o.v, .{}, x.v, false);
        try t.save(o, op);
        return o;
    }
    pub fn reduce(t: *Tape, x: Row, cols: usize, k: usize, block: usize, s: f32) !Row {
        if (cols == 0 or block == 0 or k == 0 or k > cols / block or x.n % cols != 0) return error.InvalidShape;
        const op = Blocks{ .mode = .reduce, .e = t.e, .wide = x, .small = .{ .v = .{}, .n = 0 }, .out = try t.row(x.n / cols * k), .c = cols, .k = k, .b = block, .scale = s };
        try op.collapse(op.out.v, x.v, .{});
        try t.save(op.out, op);
        return op.out;
    }
    pub fn splice(t: *Tape, x: Row, y: Row, offset: usize) !void {
        if (x.n > y.n or offset > y.n - x.n) return error.InvalidShape;
        const dst = y.sub(offset, x.n);
        try dst.v.copyFromDevice(t.e.ctx, x.v, x.v.len);
        const Op = struct {
            e: *Engine,
            src: Row,
            dst: Row,
            pub fn reverse(d: @This()) !void {
                try d.e.accumulate(try d.src.grad(), try d.dst.grad());
            }
        };
        // A splice borrows an existing destination. Its producer owns retirement.
        if (t.record and x.slot != null) try t.reverse_plan.save(t.a, Op{ .e = t.e, .src = x, .dst = dst });
    }
    pub fn slice(t: *Tape, x: Row, k: usize, offset: usize, width: usize) !Row {
        if (k == 0 or x.n % k != 0 or offset > k or width > k - offset) return error.InvalidShape;
        const Op = struct {
            e: *Engine,
            x: Row,
            y: Row,
            k: usize,
            offset: usize,
            width: usize,
            fn run(d: @This(), comptime rev: bool) !void {
                try d.e.point(.strided_rows_f32_vjp, d.y.n, .{ if (rev) (try d.x.grad()).ptr else d.y.v.ptr, if (rev) (try d.y.grad()).ptr else d.x.v.ptr, d.y.n, d.k, d.offset, d.width, @intFromBool(rev) });
            }
            pub fn reverse(d: @This()) !void {
                try d.run(true);
            }
        };
        const op = Op{ .e = t.e, .x = x, .y = try t.row(x.n / k * width), .k = k, .offset = offset, .width = width };
        try op.run(false);
        try t.save(op.y, op);
        return op.y;
    }
    pub fn causalConv(t: *Tape, x: Row, w: []const f32, k: usize, dilation: usize) !Row {
        if (k == 0 or dilation == 0 or w.len == 0 or x.n % k != 0 or w.len % k != 0 or w.len > (std.math.maxInt(u32) - x.n) / dilation) return error.InvalidShape;
        const Op = struct {
            e: *Engine,
            x: Row,
            y: Row,
            w: Buffer,
            k: usize,
            dilation: usize,
            fn run(d: @This(), comptime rev: bool) !void {
                try d.e.point(.causal_depthwise_dilated_f32_vjp, d.y.n, .{ if (rev) (try d.x.grad()).ptr else d.y.v.ptr, if (rev) (try d.y.grad()).ptr else d.x.v.ptr, d.w.ptr, d.y.n, d.k, d.w.len / 4 / d.k, d.dilation, @intFromBool(rev) });
            }
            pub fn reverse(d: @This()) !void {
                try d.run(true);
            }
        };
        const op = Op{ .e = t.e, .x = x, .y = try t.row(x.n), .w = try t.e.upload(std.mem.sliceAsBytes(w)), .k = k, .dilation = dilation };
        try op.run(false);
        try t.save(op.y, op);
        return op.y;
    }
    pub const Selection = struct { weights: Row, indices: Buffer, plan: graph.RoutedFeedForward.Device };
    pub fn select(t: *Tape, x: Row, width: usize, top: usize) !Selection {
        if (width == 0 or x.n % width != 0) return error.InvalidShape;
        const plan = try graph.RoutedFeedForward.Device.init(x.n / width, top, width);
        const Op = struct {
            e: *Engine,
            x: Row,
            y: Row,
            ids: Buffer,
            width: usize,
            k: usize,
            pub fn reverse(d: @This()) !void {
                // The softmax center is dot(weights, seed) for each top-k row.
                const seed = (try d.y.grad()).ptr;
                try d.e.launch(.thd_softmax_f32_ordered_vjp, d.x.n / d.width, 256, .{ seed, d.y.v.ptr, d.y.v.ptr, seed, d.k, d.k, bits(1) });
                try d.e.launch(.route_topk_rows_f32_vjp, d.x.n / d.width, 256, .{ d.ids.ptr, (try d.x.grad()).ptr, (try d.y.grad()).ptr, d.width, d.k, 1 });
            }
        };
        const rows = x.n / width;
        const k = top;
        const y = try t.row(plan.routes());
        const indices = try t.e.reserve(plan.routes() * 4, true);
        try t.e.launch(.route_topk_rows_f32_vjp, rows, 256, .{ indices.ptr, y.v.ptr, x.v.ptr, width, k, 0 });
        try t.e.launch(.thd_softmax_f32_ordered_vjp, rows, 256, .{ y.v.ptr, 0, 0, 0, k, k, bits(1) });
        try t.save(y, Op{ .e = t.e, .x = x, .y = y, .ids = indices, .width = width, .k = k });
        return .{ .weights = y, .indices = indices, .plan = plan };
    }
    pub fn routedBank(t: *Tape, x: Row, selected: Selection, bank: ExpertBank) !Row {
        const plan = selected.plan;
        const checked = try graph.RoutedFeedForward.Device.init(plan.rows, plan.top_k, bank.experts);
        if (plan.experts != bank.experts or x.n != plan.rows * bank.k or selected.weights.n != checked.routes() or selected.indices.len != checked.routes() * 4) return error.InvalidShape;
        if (bank.host) |weights| {
            // The grouped schedule reads only IDs for the cuBLAS plan.
            // It also serves devices without the packed PTX image.
            if (weights.len != plan.experts) return error.InvalidShape;
            const ids = try t.a.alloc(u32, plan.routes());
            try t.e.download(selected.indices, std.mem.sliceAsBytes(ids));
            t.e.metrics.routing_readbacks += 1;
            const groups = try graph.RoutedFeedForward.compile(t.a, ids, plan.top_k, plan.experts);
            const active = try t.a.alloc(Expert, groups.groups.len);
            for (active, groups.groups) |*dst, group| dst.* = weights[group.expert];
            return t.routed(x, selected.weights, groups, active);
        }
        if (bank.table.len != bank.experts * 3 * @sizeOf([3]u64)) return error.InvalidShape;
        const out = try t.row(x.n);
        const op = try Routed.init(t.e, x, selected.weights, out, .{ .device = .{ .plan = plan, .ids = selected.indices, .bank = bank } }, bank.k, bank.h);
        try op.run(false);
        try t.save(out, op);
        return out;
    }
    pub fn rotate(t: *Tape, x: Row, angles: []const f32, n: usize, k: usize) !Row {
        if (n == 0 or k == 0 or x.n % n != 0 or x.n / n % k != 0 or angles.len % n != 0 or angles.len / n > k / 2) return error.InvalidShape;
        const Op = struct {
            e: *Engine,
            x: Row,
            y: Row,
            angles: Buffer,
            n: usize,
            k: usize,
            fn run(d: @This(), comptime rev: bool) !void {
                try d.e.point(.rotary_angles_thd_f32_vjp, d.y.n, .{ if (rev) (try d.x.grad()).ptr else d.y.v.ptr, if (rev) (try d.y.grad()).ptr else d.x.v.ptr, d.angles.ptr, d.y.n, d.x.n / d.n / d.k, d.k, d.angles.len / 4 / d.n, @intFromBool(rev) });
            }
            pub fn reverse(d: @This()) !void {
                try d.run(true);
            }
        };
        const op = Op{ .e = t.e, .x = x, .y = try t.row(x.n), .angles = try t.e.upload(std.mem.sliceAsBytes(angles)), .n = n, .k = k };
        try op.run(false);
        try t.save(op.y, op);
        return op.y;
    }
    pub fn attention(t: *Tape, q: Row, key: Row, v: Row, n: usize, k: usize, causal: bool) !Row {
        const plan = try graph.Attention.Grouped.init(q.n, key.n, v.n, n, k, causal);
        const op = AttentionRows{ .e = t.e, .plan = plan, .q = q, .key = key, .v = v, .out = try t.row(q.n), .p = try t.e.reserve(plan.scores() * 4, true) };
        inline for (graph.Attention.Grouped.forward) |step| switch (step) {
            .score => try op.contract(.thd_score_f32, op.p, q.v, key.v, causal),
            .softmax => try op.normalize(op.p, .{}),
            .context => try op.contract(.thd_context_f32, op.out.v, op.p, v.v, false),
        };
        try t.save(op.out, op);
        return op.out;
    }
    const AttentionRows = struct {
        e: *Engine,
        plan: graph.Attention.Grouped,
        q: Row,
        key: Row,
        v: Row,
        out: Row,
        p: Buffer,
        fn contract(d: @This(), comptime entry: Program.Entry, dst: Buffer, x: Buffer, y: Buffer, mask: bool) !void {
            const p = d.plan;
            const n = p.shape.rows;
            const width = p.shape.width;
            const cols = if (entry == .thd_score_f32) n else width;
            const heads = if (entry == .thd_grouped_adjoint_f32) p.kv else p.heads;
            const tiles = @as(usize, (n + 15) / 16) * ((cols + 15) / 16) * heads;
            try d.e.launch(entry, tiles, 256, .{ dst.ptr, x.ptr, y.ptr, n, p.heads, p.kv, width, @intFromBool(mask) });
        }
        fn normalize(d: @This(), x: Buffer, p: Buffer) !void {
            const scale = 1 / @sqrt(@as(f32, @floatFromInt(d.plan.shape.width)));
            const seed = if (p.len != 0) (try d.out.grad()).ptr else 0;
            try d.e.launch(.thd_softmax_f32_ordered_vjp, d.plan.shape.rows * d.plan.heads, 256, .{ x.ptr, p.ptr, d.out.v.ptr, seed, d.plan.shape.rows, d.plan.shape.width, bits(scale) });
        }
        pub fn reverse(d: @This()) !void {
            const layout = try @import("buffer.zig").WorkspaceLayout(2).init(.{ d.p.len, d.q.v.len });
            const dp, const dq = try layout.bind(try d.e.reserve(layout.bytes, false));
            inline for (comptime graph.Attention.backward(.saved)) |dst| switch (dst) {
                .dv => try d.contract(.thd_grouped_adjoint_f32, try d.v.grad(), d.p, try d.out.grad(), false),
                .dp => try d.contract(.thd_score_f32, dp, try d.out.grad(), d.v.v, false),
                .ds => try d.normalize(dp, d.p),
                .dq => {
                    try d.contract(.thd_context_f32, dq, dp, d.key.v, false);
                    try d.e.accumulate(try d.q.grad(), dq);
                },
                .dk => try d.contract(.thd_grouped_adjoint_f32, try d.key.grad(), dp, d.q.v, false),
                else => @compileError("unsupported saved attention schedule"),
            };
            d.e.metrics.attention_vjps += 1;
        }
    };
    /// Vocabulary logits and their adjoint never leave the device. Return
    /// summed loss for reporting and seed the supervised rows with mean dX.
    pub fn seedReadout(t: *Tape, x: Row, m: Matrix, labels: []const i32) !f64 {
        const losses = try t.seedReadoutDevice(x, m, labels);
        const host = try t.read(losses);
        t.e.metrics.label_readbacks += 1;
        var total_loss: f64 = 0;
        for (host) |v| total_loss += v;
        if (!std.math.isFinite(total_loss)) return error.NonfiniteLoss;
        return total_loss;
    }
    pub fn seedReadoutDevice(t: *Tape, x: Row, m: Matrix, labels: []const i32) !Buffer {
        const e = t.e;
        const ctx = e.ctx;
        const rows = labels.len;
        if (!t.record or m.n == 0 or m.k == 0 or rows == 0 or rows * m.k != x.n or x.slot == null) return error.InvalidShape;
        for (labels) |id| if (id < 0 or id >= m.n) return error.InvalidTrainingLabel;
        const count = try std.math.mul(usize, rows, m.n);
        if (count > e.output.len / 4 or count > e.input.len / 2 or x.n > e.output.len / 4 or x.n > e.input.len / 2) return error.InvalidShape;
        const layout = try @import("buffer.zig").WorkspaceLayout(2).init(.{ count * 4, rows * 4 });
        const seed, const targets = try layout.bind(try e.reserve(layout.bytes, false));
        const losses = try e.reserve(rows * 4, true);
        try targets.copyFromHost(ctx, std.mem.sliceAsBytes(labels));
        const features = x.v;
        for (e.readout.steps()) |step| switch (step.op) {
            .frozen_projection => {
                try e.math.convertF32(ctx, e.input, features, @intCast(x.n));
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
        try e.accumulate(try x.grad(), try e.output.borrowRange(0, x.v.len));
        return losses;
    }
    pub fn routed(t: *Tape, x: Row, weights: Row, plan: graph.RoutedFeedForward, experts: []const Expert) !Row {
        if (plan.groups.len == 0 or experts.len != plan.groups.len or weights.n != plan.order.len or plan.order.len > 65535) return error.InvalidShape;
        try plan.validate();
        const k = experts[0].gate.k;
        const h = experts[0].gate.n;
        if (k == 0 or h == 0 or k > 65535 or h > 65535 or x.n != plan.rows * k) return error.InvalidShape;
        for (experts) |expert| {
            if (expert.gate.k != k or expert.up.k != k or expert.gate.n != h or expert.up.n != h or expert.down.k != h or expert.down.n != k) return error.InvalidShape;
        }
        const o = try t.row(x.n);
        const op = try Routed.init(t.e, x, weights, o, .{ .host = .{ .plan = plan, .experts = experts } }, k, h);
        try op.run(false);
        try t.save(o, op);
        return o;
    }
    pub fn delta(t: *Tape, x: Row, a: Row, b: Row, w: []const f32, log: []const f32, bias: []const f32) !Row {
        if (log.len == 0 or log.len > 1024 or a.n == 0 or a.n % log.len != 0 or a.n / log.len > 1024) return error.InvalidShape;
        const n = a.n / log.len;
        if (x.n % n != 0 or x.n / n > 3 * 128 * log.len) return error.InvalidShape;
        const o = try t.row(a.n * 128);
        var op = Scan{ .e = t.e, .x = x, .a = a, .b = b, .o = o, .w = w, .log = log, .bias = bias };
        op.state = try op.apply(false, t.record);
        try t.save(o, op);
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
        const n: u32 = @intCast(d.a.n / vh);
        const width: u32 = @intCast(d.x.n / n);
        if (width % 128 != 0 or width <= 128 * vh or n == 0 or n > 1024 or d.b.n != n * vh or d.w.len != width * 4 or d.bias.len != vh) return error.InvalidShape;
        const kh = (width / 128 - vh) / 2;
        if (kh == 0 or vh % kh != 0 or vh / kh > delta_training.Adjoint.max_group or (2 * kh + vh) * 128 != width) return error.InvalidShape;
        const count = n * vh;
        const m = n * width;
        const y = count * 128;
        const Layout = @import("buffer.zig").WorkspaceLayout;
        const layout = try Layout(6).init(.{ width * 16, vh * 4, vh * 4, m * 4, count * 8, y * 4 });
        const state = if (rev) d.state else try e.reserve(layout.bytes, retain);
        const w, const log, const bias, const qkv, const gates, const residual = try layout.bind(state);
        const x = d.x.v;
        const a = d.a.v;
        const b = d.b.v;
        const core = d.o.v;
        const wide: u32 = 0;
        if (!rev) {
            inline for (.{ w, log, bias }, .{ d.w, d.log, d.bias }) |buf, v| try buf.copyFromHost(ctx, std.mem.sliceAsBytes(v));
            for (e.scan.forward()) |step| switch (step.op) {
                .depthwise_l2 => try e.launch(.causal_depthwise4_l2_f32_vjp, n * (2 * kh + vh), 128, .{ x.ptr, w.ptr, qkv.ptr, @as(u64, 0), kh, vh, wide }),
                .delta_gates => try e.launch(.delta_gates_f32, (count + 255) / 256, 256, .{ a.ptr, b.ptr, log.ptr, bias.ptr, gates.ptr, vh, count, wide }),
                .delta_scan => try e.launch(.delta128_innovation_f32, vh * 128, 32, .{ qkv.ptr, gates.ptr, core.ptr, residual.ptr, n, kh, vh }),
                else => return error.InvalidTrainingGraph,
            };
        } else {
            // Bound both schedules by the old single-key state allocation.
            // Internal boundaries let the replay stripe cover several keys.
            const budget = @as(usize, n) * (vh / kh) * delta_training.Adjoint.matrix_bytes;
            const layout_vjp = try delta_training.DeltaScan.plan(ctx, n, kh, vh, budget);
            const tmp = try Layout(6).init(.{ m * 4, y * 4, count * 4, count * 4, m * 4, layout_vjp.bytes });
            const grad, const dg, const da, const db, const dx, const ds = try tmp.bind(try e.reserve(tmp.bytes, false));
            const dc = try d.o.grad();
            for (e.scan.backward()) |step| switch (step.op) {
                .delta_scan_vjp => {
                    const reverse_scan = delta_training.DeltaScan{ .qkv = qkv.ptr, .gates = gates.ptr, .seed = dc.ptr, .residual = residual.ptr, .grad = grad.ptr, .decay_grad = dg.ptr };
                    try reverse_scan.backward(&e.program, ctx, layout_vjp, ds);
                    if (layout_vjp.edges != 0) e.metrics.chunked_scan_vjps += 1;
                },
                .delta_gates_vjp => try e.launch(.delta128_gate_adjoint_f32, count, 128, .{ a.ptr, log.ptr, bias.ptr, gates.ptr, residual.ptr, dg.ptr, grad.ptr, da.ptr, db.ptr, kh, vh, wide }),
                .depthwise_l2_vjp => {
                    try e.launch(.causal_depthwise4_l2_f32_vjp, n * (2 * kh + vh), 128, .{ x.ptr, w.ptr, qkv.ptr, grad.ptr, kh, vh, wide });
                    try e.launch(.causal_depthwise4_f32_adjoint, (m + 255) / 256, 256, .{ grad.ptr, w.ptr, dx.ptr, width, m });
                },
                else => return error.InvalidTrainingGraph,
            };
            inline for (.{ try d.x.grad(), try d.a.grad(), try d.b.grad() }, .{ dx, da, db }) |g, v| try e.accumulate(g, v);
            e.metrics.retained_scan_vjps += 1;
        }
        return state;
    }
};

/// Matrices for one active group, ordered by RoutedFeedForward.groups.
pub const Expert = struct { gate: Matrix, up: Matrix, down: Matrix };

/// The descriptor plane for each projection consists of triples of device
/// addresses. The bank borrows immutable matrices through the last VJP.
pub const ExpertBank = struct {
    table: Buffer,
    // Borrow the matrix descriptors for the full binding lifetime.
    host: ?[]const Expert = null,

    experts: usize,
    k: usize,
    h: usize,
    pub fn support(ctx: *const Context) graph.RoutedFeedForward.Schedule.Support {
        if (ctx.info.compute_major != 12) return .grouped;
        return switch (ctx.info.compute_minor) {
            0 => .packed_tiles,
            1 => .ordered_tiles,
            else => .grouped,
        };
    }
    pub fn init(arena: Allocator, engine: *Engine, experts: []const Expert) !ExpertBank {
        if (experts.len == 0 or experts.len > 256) return error.InvalidShape;
        const k = experts[0].gate.k;
        const h = experts[0].gate.n;
        if (k == 0 or h == 0 or k % 16 != 0 or h % 16 != 0 or k > 65535 or h > 65535) return error.InvalidShape;
        const addresses = try arena.alloc([3]u64, experts.len * 3);
        for (experts, 0..) |exp, i| {
            inline for (.{ exp.gate, exp.up, exp.down }, 0..) |m, j| {
                if (m.k != (if (j == 2) h else k) or m.n != (if (j == 2) k else h) or
                    m.w.len != k * h / 2 or m.scales.len != k * h / 16 or m.factor.len != 4 or m.factor.ptr % 4 != 0) return error.InvalidShape;
                addresses[j * experts.len + i] = .{ m.w.ptr, m.scales.ptr, m.factor.ptr };
            }
        }
        if (engine.expert_schedule == .grouped) return .{ .host = experts, .table = .{}, .experts = experts.len, .k = k, .h = h };
        return .{ .table = try engine.store(std.mem.sliceAsBytes(addresses)), .experts = experts.len, .k = k, .h = h };
    }
};

const Routed = struct {
    const Plan = graph.RoutedFeedForward;
    const Layout = @import("buffer.zig").WorkspaceLayout;
    const State = enum { order, slots, runs, gate, up, projected };
    const Temp = enum { token, grouped, hidden, activation_bf16, packed_up, dx_gate, dx_up, dw };
    const Binding = union(enum) {
        host: struct { plan: Plan, experts: []const Expert },
        device: struct { plan: Plan.Device, ids: Buffer, bank: ExpertBank },
    };
    e: *Engine,
    binding: Binding,
    rows: usize,
    top: usize,
    x: Row,
    weights: Row,
    out: Row,
    k: usize,
    h: usize,
    state: std.EnumArray(State, Buffer),

    fn init(e: *Engine, x: Row, weights: Row, out: Row, binding: Binding, k: usize, h: usize) !Routed {
        const r = weights.n;
        const top = switch (binding) {
            inline else => |b| b.plan.top_k,
        };
        const runs = if (binding == .device) (binding.device.plan.capacity() + 1) * 16 else 0;
        const layout = try Layout(State).init(.init(.{ .order = r * 4, .slots = r * 4, .runs = runs, .gate = r * h * 4, .up = r * h * 4, .projected = r * k * 4 }));

        const slab = try e.reserve(layout.bytes, true);

        return .{ .e = e, .binding = binding, .rows = r / top, .top = top, .x = x, .weights = weights, .out = out, .k = k, .h = h, .state = try layout.bindNamed(slab) };
    }

    pub fn reverse(d: @This()) !void {
        try d.run(true);
    }
    fn run(d: @This(), comptime rev: bool) !void {
        const e = d.e;
        const ctx = e.ctx;
        const r = d.weights.n;
        const rh = r * d.h;
        const rk = r * d.k;
        const layout = try Layout(Temp).init(.init(.{
            .token = d.x.n * 4,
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
        try e.routes.program.init(ctx);
        const token = tmp.get(.token);
        if (rev) {
            try token.copyFromDevice(ctx, try d.out.grad(), token.len);
            switch (d.binding) {
                .host => |b| try b.plan.backward(backend),
                .device => |b| try b.plan.execute(backend, true),
            }
            try e.accumulate(try d.weights.grad(), tmp.get(.dw));
            try e.accumulate(try d.x.grad(), token);
        } else {
            try token.copyFromDevice(ctx, d.x.v, token.len);
            switch (d.binding) {
                .host => |b| {
                    try d.state.get(.order).copyFromHost(ctx, std.mem.sliceAsBytes(b.plan.order));
                    try d.state.get(.slots).copyFromHost(ctx, std.mem.sliceAsBytes(b.plan.slots));
                    try b.plan.forward(backend);
                },
                .device => |b| {
                    try e.routes.matvec.init(ctx);
                    try backend.bankLaunch(.training_group_stable, 1, 1, 256, .{ d.state.get(.order).ptr, d.state.get(.slots).ptr, d.state.get(.runs).ptr, b.ids.ptr, r, d.top, b.plan.experts });
                    try b.plan.execute(backend, false);
                    e.metrics.device_routes += r;
                },
            }
            try d.out.v.copyFromDevice(ctx, token, token.len);
        }
        if (d.binding == .host) e.metrics.routed_groups += d.binding.host.plan.groups.len;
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
        fn bankLaunch(c: @This(), comptime entry: anytype, grid: usize, planes: usize, threads: u32, args: anytype) !void {
            var data: [args.len]u64 = undefined;
            var refs: [args.len]?*anyopaque = undefined;
            inline for (0..args.len) |i| {
                data[i] = args[i];
                refs[i] = @ptrCast(&data[i]);
            }
            try c.d.e.routes.matvec.launch(c.d.e.ctx, entry, @intCast(grid), @intCast(planes), threads, &refs);
        }
        fn contractBank(c: @This(), comptime plane: usize, src: Buffer, dst: Buffer, comptime rev: bool) !void {
            const d = c.d;
            const bank = d.binding.device.bank;
            const wide = (plane == 2) != rev;
            const in = if (wide) d.h else d.k;
            const out = if (wide) d.k else d.h;
            const table = bank.table.ptr + plane * bank.experts * @sizeOf([3]u64);
            if (src.len != d.weights.n * in * 2 or dst.len != d.weights.n * out * 4) return error.InvalidShape;
            const args = .{ dst.ptr, src.ptr, table, d.state.get(.runs).ptr, in, out, @intFromBool(rev) };
            const grid = (out + 63) / 64;
            const runs = d.binding.device.plan.capacity();
            if (d.e.expert_schedule == .ordered_tiles and d.k == 2048 and d.h == 512) {
                try c.bankLaunch(.training_nvfp4_ordered, grid, runs, 128, args);
            } else {
                try c.bankLaunch(.training_nvfp4_mma, grid, runs, 128, args);
            }
            d.e.metrics.bank_products += 1;
        }
        pub fn projectBank(c: @This(), comptime stage: enum { expand, down }, comptime rev: bool) !void {
            if (stage == .down) {
                if (rev) try c.contractBank(2, c.tmp.get(.grouped), c.tmp.get(.hidden), true) else try c.contractBank(2, c.tmp.get(.activation_bf16), c.d.state.get(.projected), false);
            } else if (rev) {
                try c.contractBank(0, c.tmp.get(.activation_bf16), c.tmp.get(.dx_gate), true);
                try c.contractBank(1, c.tmp.get(.packed_up), c.tmp.get(.dx_up), true);
            } else {
                try c.contractBank(0, c.tmp.get(.grouped), c.d.state.get(.gate), false);
                try c.contractBank(1, c.tmp.get(.grouped), c.d.state.get(.up), false);
            }
        }
        pub fn gather(c: @This(), comptime rev: bool) !void {
            const d = c.d;
            try c.launch(.training_gather_f32, d.k, d.weights.n, .{ c.tmp.get(.grouped).ptr, c.tmp.get(.token).ptr, d.state.get(.order).ptr, if (rev) d.weights.v.ptr else @as(u64, 0), d.k, d.top });
        }
        pub fn combine(c: @This(), comptime rev: bool) !void {
            const d = c.d;
            try c.launch(.training_mix_f32, d.k, d.rows, .{ c.tmp.get(.token).ptr, if (rev) c.tmp.get(.dx_gate).ptr else d.state.get(.projected).ptr, if (rev) c.tmp.get(.dx_up).ptr else @as(u64, 0), d.weights.v.ptr, d.state.get(.order).ptr, d.state.get(.slots).ptr, d.k, d.top });
        }
        pub fn routeVjp(c: @This()) !void {
            const d = c.d;
            try c.launch(.training_weights_f32, d.weights.n, 1, .{ c.tmp.get(.dw).ptr, d.state.get(.projected).ptr, c.tmp.get(.token).ptr, d.state.get(.order).ptr, d.k, d.top, d.weights.n });
        }
        fn part(buf: Buffer, g: Plan.Group, stride: usize) !Buffer {
            return buf.borrowRange(g.start * stride, g.count * stride);
        }
        pub fn expand(c: @This(), g: Plan.Group, i: usize) !void {
            const d = c.d;
            const src = try part(c.tmp.get(.grouped), g, d.k * 2);
            try d.e.contract(d.binding.host.experts[i].up, src, try part(d.state.get(.up), g, d.h * 4), g.count, false);
            try d.e.contract(d.binding.host.experts[i].gate, src, try part(d.state.get(.gate), g, d.h * 4), g.count, false);
        }
        pub fn project(c: @This(), g: Plan.Group, i: usize, comptime rev: bool) !void {
            const d = c.d;
            const src = if (rev) try part(c.tmp.get(.grouped), g, d.k * 2) else try part(c.tmp.get(.activation_bf16), g, d.h * 2);
            const dst = if (rev) try part(c.tmp.get(.hidden), g, d.h * 4) else try part(d.state.get(.projected), g, d.k * 4);
            try d.e.contract(d.binding.host.experts[i].down, src, dst, g.count, rev);
        }
        pub fn activate(c: @This(), comptime rev: bool) !void {
            const d = c.d;
            const n = d.weights.n * d.h;
            try c.launch(.training_silu_ordered, n, 1, .{
                d.state.get(.gate).ptr,          d.state.get(.up).ptr,                                if (rev) c.tmp.get(.hidden).ptr else @as(u64, 0),
                c.tmp.get(.activation_bf16).ptr, if (rev) c.tmp.get(.packed_up).ptr else @as(u64, 0), n,
            });
        }
        pub fn expandVjp(c: @This(), g: Plan.Group, i: usize) !void {
            const d = c.d;
            try d.e.contract(d.binding.host.experts[i].gate, try part(c.tmp.get(.activation_bf16), g, d.h * 2), try part(c.tmp.get(.dx_gate), g, d.k * 4), g.count, true);
            try d.e.contract(d.binding.host.experts[i].up, try part(c.tmp.get(.packed_up), g, d.h * 2), try part(c.tmp.get(.dx_up), g, d.k * 4), g.count, true);
        }
    };
};
