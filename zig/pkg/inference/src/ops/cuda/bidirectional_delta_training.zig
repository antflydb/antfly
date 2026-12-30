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
//! their checkpoint layout. BF16 MLP intermediates can stay packed between
//! projections. Optimizer factors and reductions always use F32.
const std = @import("std");
const graph = @import("ml").graph.training;
const regions = graph.regions;
const ops = @import("../ops.zig");
const cuda = @import("cuda_compute.zig");
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const OnlineAttention = catalog.Bf16HeadMajorAttention;
const VectorRowNorm = catalog.VectorRowNorm;
const Chunk = catalog.DeltaChunk;
pub const DeltaTensor = catalog.DeltaTensor;
const Adjoint = catalog.DeltaAdjoint;
const CT = ops.CT;
const tensor = cuda.tensorFromCt;
pub const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.bidirectional_delta_training).image;
}, catalog.bidirectional_delta_training_entries);

pub const Device = struct {
    cb: *ops.ComputeBackend,
    compute: *cuda.CudaCompute,
    // Long reverse paths can lose small cotangents when both operands
    // are narrowed before every projection. Keep storage independent of math.
    projection_math: enum { storage, f32, bf16 } = .storage,
    decoder_autograd_order: bool = false,
    online_bf16_attention: bool = false,
    online_bf16_backward: bool = false,
    bf16_decoder: bool = false,
    compact_training: bool = false,
    tensor_delta: bool = true,
    delta_tensor_scans: usize = 0,
    delta_tensor_backwards: usize = 0,
    delta_tensor_tape_hits: usize = 0,

    bf16_vision: bool = false,
    projection_workspace: ?CT = null,
    bf16_gradient_projections: usize = 0,
    bf16_forward_projections: usize = 0,
    vision_sdpa: bool = false,
    vision_plans: [2][2]regions.Program(regions.Vision),
    adapter_forward: regions.Program(regions.DenseAdapter),
    adapter_backward: regions.Program(regions.DenseAdapter),
    block_forward: regions.Program(regions.Block),
    block_backward: regions.Program(regions.Block),
    residual_save: regions.Program(regions.Block),
    residual_reuse: regions.Program(regions.Block),
    block_save: regions.Program(regions.Block),
    block_reuse: regions.Program(regions.Block),
    heads_forward: regions.Program(regions.Heads),
    heads_backward: regions.Program(regions.Heads),
    delta_forward: regions.Program(regions.Delta),
    delta_backward: regions.Program(regions.Delta),

    pub fn deltaLayout(d: *const Device, rows: usize, heads: usize) ?DeltaTensor {
        const info = d.compute.ctx.info;
        return DeltaTensor.select(d.tensor_delta and d.compact_training and d.bf16_decoder and
            d.projection_math == .bf16 and info.compute_major == 12 and info.compute_minor == 1, rows, heads, Frame.replay_bytes);
    }

    pub fn enableOnlineAttention(d: *Device, dim: usize, backward: bool) void {
        d.online_bf16_attention = d.projection_math == .bf16 and dim == OnlineAttention.dim;
        d.online_bf16_backward = d.online_bf16_attention and backward;
    }

    pub fn init(cb: *ops.ComputeBackend) !Device {
        if (!cb.isDirect(.cuda)) return error.ExpectedCudaBackend;
        const compute: *cuda.CudaCompute = @ptrCast(@alignCast(cb.ptr));
        const d = Device{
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
            .residual_save = try regions.checkpointedBlock(compute.allocator, false, .residual),
            .residual_reuse = try regions.checkpointedBlock(compute.allocator, true, .residual),
            .block_save = try regions.gatedBlockPlan(compute.allocator, false, true),
            .block_reuse = try regions.gatedBlockPlan(compute.allocator, true, true),
            .heads_forward = try regions.heads(compute.allocator, false),
            .heads_backward = try regions.heads(compute.allocator, true),
            .delta_forward = try regions.delta(compute.allocator, false),
            .delta_backward = try regions.delta(compute.allocator, true),
        };
        _ = try cuda.trainingBlas(d.compute);
        try d.compute.delta_training.init(&d.compute.ctx);
        return d;
    }
    pub fn deinit(d: *Device) void {
        if (d.projection_workspace) |workspace| d.cb.free(workspace);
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
        try f.d.compute.delta_training.launch(&f.d.compute.ctx, entry, try size(grid), 1, threads, &refs);
    }
    pub fn reshape(f: *Frame, x: CT, r: usize, c: usize) !CT {
        return f.own((try f.d.cb.reshape2d(x, r, c)) orelse return error.InvalidShape);
    }
    fn checkPacked(x: CT, n: usize) !void {
        const t = tensor(x);
        if (t.dtype != .bf16 or t.quant_type != null or count(x) != n or n == 0 or
            n > std.math.maxInt(i32) or t.buffer.len < n * 2) return error.InvalidShape;
    }

    // Only values already rounded by the BF16 graph are eligible. Retain
    // packed GEMM outputs directly and compress the F32 fallback once.
    pub fn checkpoint(f: *Frame, x: CT, owner: *Frame) !CT {
        if (f.d.compact_training and tensor(x).dtype != .bf16)
            return owner.own(try cuda.packSourceBf16(f.d.cb, x));
        return owner.own(f.take(x));
    }

    pub fn expanded(f: *Frame, x: CT, rows: usize, cols: usize) !CT {
        if (tensor(x).dtype != .bf16) return x;
        const n = try std.math.mul(usize, rows, cols);
        try checkPacked(x, n);
        const out = try f.alloc(rows, cols);
        try f.d.compute.scalar_clamp_kernel.widen16Bit(&f.d.compute.ctx, ptr(x), ptr(out), n, true);
        return out;
    }

    pub fn add(f: *Frame, x: CT, y: CT) !CT {
        return f.addResidual(x, y, false, null);
    }

    fn addResidual(f: *Frame, x: CT, y: CT, compact: bool, slot: ?ResidualSlot) !CT {
        if (compact or tensor(x).dtype == .bf16 or tensor(y).dtype == .bf16) {
            const shape = tensor(x).shape;
            const n = count(x);
            if (!f.d.compact_training or shape.len != 2 or n % 2 != 0 or !std.mem.eql(i64, shape, tensor(y).shape)) return error.InvalidShape;
            const read_packed = tensor(x).dtype == .bf16;
            if (read_packed) try checkPacked(x, n) else try check(x, n);
            const rhs = if (tensor(y).dtype == .bf16) y else try f.own(try cuda.packSourceBf16(f.d.cb, y));
            defer if (rhs != y) f.release(rhs);
            try checkPacked(rhs, n);
            const rows: usize = @intCast(shape[0]);
            const cols: usize = @intCast(shape[1]);
            const out = if (slot) |dst|
                try f.own(try f.d.compute.bf16BankSlice(dst.bank, dst.offset, shape, .bf16))
            else if (compact) try f.allocBf16(rows, cols) else try f.alloc(rows, cols);
            try f.launch(.add_residual, blocks(n / 2), 256, .{ ptr(x), ptr(rhs), ptr(out), try size(n / 2), @as(u32, @intFromBool(read_packed)), @as(u32, @intFromBool(compact)) });
            return out;
        }
        if (f.d.compact_training and tensor(x).dtype == .f32 and tensor(y).dtype == .f32 and
            tensor(x).shape.len == 2 and std.mem.eql(i64, tensor(x).shape, tensor(y).shape))
        {
            const n = count(x);
            try check(x, n);
            try check(y, n);
            const out = try f.alloc(@intCast(tensor(x).shape[0]), @intCast(tensor(x).shape[1]));
            try f.launch(.add_round, blocks(n), 256, .{ ptr(x), ptr(y), ptr(out), try size(n) });
            return out;
        }
        return f.publish(try f.own(try f.d.cb.add(x, y)));
    }
    fn narrow(f: *Frame) u32 {
        return @intFromBool(f.d.projection_math == .bf16);
    }
    /// Only pass a newly computed frame-owned value. Never mutate a view
    /// of a saved block input, a weight, or an optimizer tensor.
    pub fn publish(f: *Frame, value: CT) !CT {
        if (f.d.projection_math != .bf16 or try f.d.cb.tryRoundOwnedBf16F32(value)) return value;
        const rounded = try f.own((try f.d.cb.tryRoundBf16F32(value)) orelse return error.UnsupportedOperation);
        f.release(value);
        return rounded;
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
    fn wideWeight(f: *Frame, w: CT, rows: usize, cols: usize) !CT {
        const weight = tensor(w);
        const len = try std.math.mul(usize, rows, cols);
        if (weight.quant_type != null or weight.elem_count != len) return error.InvalidShape;
        if (weight.dtype == .f32) return w;
        if (weight.dtype != .bf16 and weight.dtype != .f16) return error.UnsupportedTensorType;
        if (weight.buffer.len < try std.math.mul(usize, len, 2)) return error.InvalidShape;
        const wide = try f.alloc(rows, cols);
        const c = f.d.compute;
        try c.scalar_clamp_kernel.widen16Bit(&c.ctx, weight.buffer.ptr, ptr(wide), len, weight.dtype == .bf16);
        return wide;
    }

    /// NCTHW patches, one output per filter. Keep the BF16 convolution
    /// boundary separate from the channel bias and position additions.
    pub fn patchConv3d(f: *Frame, x: CT, w: CT, rows: usize, channels: usize, depth: usize, side: usize, width: usize) !CT {
        const conv = @import("cudnn_conv.zig");
        const key = conv.Key{ .storage = .bf16, .bias = .none, .batch = rows, .inputs = channels, .outputs = width, .patch_depth = depth, .height = side, .width = side, .kernel = side, .stride = side, .padding = 0 };
        if (depth == 0 or !key.eligible() or f.narrow() == 0) return error.InvalidShape;
        const k = channels * depth * side * side;
        try check(x, rows * k);
        if (count(w) != width * k) return error.InvalidShape;
        const c = f.d.compute;
        if (try c.ctx.streamCaptureActive()) return error.CudaGraphCaptureUnsafeTempAlloc;
        if (c.vendor_convolution == null) c.vendor_convolution = try conv.Module.init(c.ctx.stream);
        const module = &c.vendor_convolution.?;
        if (module.needsRetirement(key)) {
            try c.ctx.synchronize();
            module.retireOldestAfterCompletion();
        }
        const plan = (try module.plan(key)) orelse return error.CudnnUnavailable;
        const packed_w = if (tensor(w).dtype == .bf16) null else try f.alloc(width, (k + 1) / 2);
        defer if (packed_w) |buf| f.release(buf);
        if (packed_w) |buf| {
            try check(w, width * k);
            try c.kernels.launchF32ToBf16(&c.ctx, tensor(buf).buffer, tensor(w).buffer, count(w));
        }
        const weight = tensor(packed_w orelse w).buffer;
        const out = try f.alloc(rows, width);
        const tmp = try f.alloc(rows, (width + 1) / 2);
        defer f.release(tmp);
        const workspace = if (plan.workspace_bytes == 0) null else try f.alloc(1, (plan.workspace_bytes + 3) / 4);
        defer if (workspace) |buf| f.release(buf);
        const input = (try cuda.stageBf16ActivationForCublasLt(c, tensor(x), rows, k)) orelse return error.CudaKernelUnavailable;
        try module.run(plan, .{
            .input = .{ .ptr = input.ptr, .bytes = input.len },
            .weight = .{ .ptr = weight.ptr, .bytes = weight.len },
            .output = .{ .ptr = ptr(tmp), .bytes = tensor(tmp).buffer.len },
            .workspace = .{ .ptr = ptr(workspace), .bytes = plan.workspace_bytes },
        });
        try c.scalar_clamp_kernel.widen16Bit(&c.ctx, ptr(tmp), ptr(out), rows * width, true);
        return out;
    }

    /// One immutable activation feeding several projections. Its packed
    /// storage belongs to this frame, independent of the BLAS staging
    /// buffer, which other operations can overwrite between consumers.
    pub const ProjectionGroup = struct {
        source: ?CT = null,
        bf16_input: ?CT = null,

        pub fn linear(group: *ProjectionGroup, f: *Frame, x: CT, w: CT, m: usize, k: usize, n: usize) !CT {
            return group.linearOutput(f, x, w, m, k, n, false);
        }

        pub fn linearOutput(group: *ProjectionGroup, f: *Frame, x: CT, w: CT, m: usize, k: usize, n: usize, compact: bool) !CT {
            if (!f.d.bf16_decoder or f.narrow() == 0 or tensor(w).dtype != .bf16)
                return f.project(x, w, null, m, k, n);
            try check(x, try std.math.mul(usize, m, k));
            if (count(w) != try std.math.mul(usize, k, n)) return error.InvalidShape;
            if (group.source == null) {
                group.bf16_input = try f.own(try cuda.packSourceBf16(f.d.cb, x));
                group.source = x;
            }
            if (group.source != x) return error.InvalidTrainingGraph;
            return f.bf16Projection(x, group.bf16_input, w, m, k, n, .{}, compact);
        }
    };

    pub fn project(f: *Frame, x: CT, w: CT, bias: ?CT, m: usize, k: usize, n: usize) !CT {
        try check(x, m * k);
        if (count(w) != k * n) return error.InvalidShape;
        if (f.d.projection_math == .f32) {
            const wide = try f.wideWeight(w, n, k);
            defer if (wide != w) f.release(wide);
            const y = try f.dot(x, wide, m, k, n, false, true);
            if (bias) |b| {
                try check(b, n);
                const biased = (try f.d.cb.addBiasRowsConsume(y, b, m, n)) orelse return error.UnsupportedOperation;
                if (biased != y) {
                    _ = f.take(y);
                    return f.own(biased);
                }
            }
            return y;
        }
        if (bias) |b| {
            try check(b, n);
            if (f.d.bf16_vision and f.narrow() != 0) {
                // The BF16 bias epilogue selects a different accumulation
                // order from F32-output GEMM followed by a separate cast.
                return f.own(try cuda.sourceLinearWithBiasWorkspace(f.d.compute, .{
                    .input = x,
                    .weight = w,
                    .bias = b,
                    .rows = m,
                    .width = k,
                    .columns = n,
                    .cache_workspace = true,
                }, .source_1mib));
            }
            return f.publish(try f.own(try f.d.cb.linear(x, w, b, m, k, n)));
        }
        if (f.d.bf16_decoder and f.narrow() != 0 and tensor(w).dtype == .bf16) {
            return f.bf16Projection(x, null, w, m, k, n, .{}, false);
        }
        return f.publish(try f.own(try f.d.cb.linearNoBias(x, w, m, k, n)));
    }
    fn bf16Projection(f: *Frame, x: CT, bf16_input: ?CT, w: CT, m: usize, k: usize, n: usize, program: @import("libraries.zig").Bf16GemmProgram, compact: bool) !CT {
        // The classic BF16-output GEMM can select a different reduction
        // from the general inference projection. Widen only after it
        // has published the result. Both temporaries stay on this stream.
        const weight = tensor(w);
        if (weight.dtype != .bf16 or count(w) != try std.math.mul(usize, k, n)) return error.InvalidShape;
        const elements = try std.math.mul(usize, m, k);
        if (bf16_input) |v| {
            if (tensor(v).dtype != .bf16 or count(v) != elements or tensor(v).buffer.len < try std.math.mul(usize, elements, 2)) return error.InvalidShape;
        } else try check(x, elements);
        if (weight.quant_type != null or weight.buffer.len < try std.math.mul(usize, count(w), 2)) return error.InvalidShape;
        const c = f.d.compute;
        const blas = try cuda.trainingBlas(c);
        const packed_out = if (compact) try f.allocBf16(m, n) else try f.alloc(m, (n + 1) / 2);
        defer if (!compact) f.release(packed_out);
        const input = if (bf16_input) |v| tensor(v).buffer else (try cuda.stageBf16ActivationForCublasLt(c, tensor(x), m, k)) orelse return error.CudaKernelUnavailable;
        // Workspace capacity affects the reduction chosen for narrow
        // projections. Bind it only for this GEMM, but keep its backing
        // alive across frames for reuse on the training stream.
        const arithmetic = @import("libraries.zig").MatmulArithmetic.bf16_reduced;
        const major = c.ctx.info.compute_major;
        const bytes = try arithmetic.workspaceBytes(major);
        if (f.d.projection_workspace == null)
            f.d.projection_workspace = f.take(try f.alloc(1, bytes / @sizeOf(f32)));
        const gradient = program.weight_layout == .column_major;
        const selected = if (f.d.compact_training and c.cublaslt != null and
            program.input_layout == .row_major and program.addend == .zero and program.output_type == .bf16)
            try c.cublaslt.?.tryBf16TrainingProjection(&c.ctx, .{
                .dst = tensor(packed_out).buffer,
                .input = input,
                .weight = weight.buffer,
                .workspace = try tensor(f.d.projection_workspace.?).buffer.borrowRange(0, bytes),
            }, m, if (gradient) n else k, if (gradient) k else n, gradient)
        else
            false;
        if (selected) {
            if (gradient) f.d.bf16_gradient_projections += 1 else f.d.bf16_forward_projections += 1;
        } else {
            try blas.linearBf16(c.ctx.stream, @ptrFromInt(ptr(packed_out)), @ptrFromInt(input.ptr), @ptrFromInt(weight.buffer.ptr), m, k, n, arithmetic, @ptrFromInt(ptr(f.d.projection_workspace)), bytes, major, program);
        }
        if (compact) return packed_out;
        const out = try f.alloc(m, n);
        try c.scalar_clamp_kernel.widen16Bit(&c.ctx, ptr(packed_out), ptr(out), m * n, true);
        return out;
    }
    // Use typed tensors even for intermediates that never leave this frame.
    // Frame.own handles failures after the tensor has taken both resources.
    fn allocBf16(f: *Frame, rows: usize, cols: usize) !CT {
        const c = f.d.compute;
        const n = try size(try std.math.mul(usize, rows, cols));
        if (n == 0) return error.InvalidShape;
        const value = blk: {
            const shape = try c.allocator.dupe(i64, &.{ @intCast(rows), @intCast(cols) });
            errdefer c.allocator.free(shape);
            var buf = try cuda.allocDeviceBuffer(c, @as(usize, n) * 2);
            errdefer cuda.discardUnpublishedDeviceBuffer(c, &buf);
            break :blk try cuda.createTensorWithDType(c, buf, shape, n, .bf16);
        };
        return f.own(value);
    }

    fn siluPair(f: *Frame, gate: CT, up: CT, dy: ?CT, rows: usize, cols: usize) !struct { CT, ?CT } {
        const n = try size(try std.math.mul(usize, rows, cols));
        if (n % 2 != 0) return error.InvalidShape;
        for ([_]?CT{ gate, up, dy }) |opt| if (opt) |x| {
            if (tensor(x).dtype != .bf16 or count(x) != n) return error.InvalidShape;
        };
        const out = try f.allocBf16(rows, cols);
        const other = if (dy != null) try f.allocBf16(rows, cols) else null;
        try f.launch(.silu_pair, blocks(n / 2), 256, .{ ptr(gate), ptr(up), ptr(dy), ptr(out), ptr(other), n / 2 });
        return .{ out, other };
    }

    /// Preserve the GEMM output storage until the following residual sum.
    pub fn residualProjection(f: *Frame, x: CT, w: CT, m: usize, k: usize, n: usize, transpose: bool) !CT {
        if (f.d.compact_training and tensor(w).dtype == .bf16)
            return f.bf16Projection(x, if (tensor(x).dtype == .bf16) x else null, w, m, k, n, if (transpose) .{ .weight_layout = .column_major } else .{}, true);
        const wide = try f.expanded(x, m, k);
        return if (transpose) f.inputGrad(wide, w, m, n, k) else f.project(wide, w, null, m, k, n);
    }

    pub fn inputGrad(f: *Frame, dy: CT, w: CT, m: usize, k: usize, n: usize) !CT {
        const weight = tensor(w);
        if (weight.dtype == .f32) return f.publish(try f.dot(dy, w, m, n, k, false, false));
        if (f.d.projection_math == .f32) {
            const wide = try f.wideWeight(w, n, k);
            defer f.release(wide);
            return f.dot(dy, wide, m, n, k, false, false);
        }
        try check(dy, m * n);
        if (count(w) != k * n or weight.buffer.len < k * n * 2) return error.InvalidShape;
        // dX = dY W. Interpret the same physical matrix as the transpose
        // of the forward weight without allocating a transposed copy.
        if (f.d.bf16_decoder and f.narrow() != 0 and weight.dtype == .bf16)
            return f.bf16Projection(dy, null, w, m, n, k, .{ .weight_layout = .column_major }, false);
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
        return f.publish(out);
    }
    pub fn norm(f: *Frame, x: CT, w: CT, b: ?CT, dy: ?CT, width: usize, eps: f32, offset: f32) !CT {
        return f.normImpl(x, w, b, dy, width, eps, offset, false);
    }
    fn vectorRms(f: *Frame, x: CT, w: CT, dy: ?CT, width: usize, eps: f32, offset: f32, gate: ?CT) !struct { CT, ?CT } {
        const n = count(x);
        const packed_input = tensor(x).dtype == .bf16;
        if (packed_input) {
            if (!f.d.compact_training or gate != null) return error.InvalidShape;
            try checkPacked(x, n);
        } else try check(x, n);
        try check(w, width);
        if (dy) |g| try check(g, n);
        if (gate) |z| try check(z, n);
        if (width % VectorRowNorm.elements != 0 or n % width != 0) return error.InvalidShape;
        const out = try f.alloc(n / width, width);
        const dz = if (gate != null and dy != null) try f.alloc(n / width, width) else null;
        if (packed_input)
            try f.launch(.rms_packed, n / width, VectorRowNorm.threads, .{ ptr(x), ptr(w), ptr(dy), ptr(out), try size(width), eps, offset })
        else
            try f.launch(.rms_vec4, n / width, VectorRowNorm.threads, .{ ptr(x), ptr(w), ptr(dy), ptr(out), try size(width), eps, offset, ptr(gate), ptr(dz) });
        return .{ out, dz };
    }
    fn normImpl(f: *Frame, x: CT, w: CT, b: ?CT, dy: ?CT, width: usize, eps: f32, offset: f32, gated: bool) !CT {
        // Affine LayerNorm and scalar tails keep their existing schedules.
        if (f.d.bf16_decoder and f.narrow() != 0 and b == null and !gated and width % VectorRowNorm.elements == 0)
            return (try f.vectorRms(x, w, dy, width, eps, offset, null))[0];
        const n = count(x);
        try check(x, n);
        try check(w, width);
        if (b) |bias| try check(bias, width);
        if (dy) |g| try check(g, n);
        if (n % width != 0) return error.InvalidShape;
        const out = try f.alloc(n / width, width);
        // The BF16 vision tower uses affine LayerNorm with float statistics.
        // Match the publisher's vectorized Welford reduction before rounding.
        if (f.d.compute.decider.vision_byte_welford and f.narrow() != 0 and b != null and offset == 0 and !gated and width % 4 == 0) {
            if (f.d.bf16_vision and dy == null) {
                try f.launch(.affine_vec4, n / width, 128, .{ ptr(out), ptr(x), ptr(w), ptr(b), try size(width), eps });
                return out;
            }
            const c = f.d.compute;
            const stats = if (dy != null) try f.alloc(2, n / width) else null;
            defer if (stats) |s| f.release(s);
            try c.kernels.launchTrainingWelfordLayerNormF32(&c.ctx, .{
                tensor(out).buffer,
                tensor(x).buffer,
                tensor(w).buffer,
                tensor(b.?).buffer,
                if (dy) |g| tensor(g).buffer else .{},
                if (stats) |s| tensor(s).buffer else .{},
            }, try size(n / width), try size(width), eps, if (dy != null) .input_gradient else .forward);
            return f.publish(out);
        }
        try f.launch(.row_norm_f32_vjp, n / width, 256, .{ ptr(x), ptr(w), ptr(b), ptr(dy), ptr(out), try size(width), eps, offset, f.narrow(), if (gated) f.narrow() else @as(u32, 0) });
        return out;
    }
    pub const Activation = enum(u32) { silu, sigmoid, gelu_tanh, gelu };
    pub fn activate(f: *Frame, op: Activation, x: CT, y: ?CT, dy: ?CT) !struct { CT, ?CT } {
        return f.activateImpl(op, x, y, dy, false);
    }
    fn activateImpl(f: *Frame, op: Activation, x: CT, y: ?CT, dy: ?CT, float_gate: bool) !struct { CT, ?CT } {
        const n = count(x);
        try check(x, n);
        if ((@backingInt(op) < 2) != (y != null)) return error.InvalidShape;
        if (y) |v| try check(v, n);
        if (dy) |g| try check(g, n);
        const rows: usize = @intCast(tensor(x).shape[0]);
        const out = try f.alloc(rows, n / rows);
        const other = if (dy != null and y != null) try f.alloc(rows, n / rows) else null;
        try f.launch(.activation_product_f32_vjp, blocks(n), 256, .{ ptr(x), ptr(y), ptr(dy), ptr(out), ptr(other), try size(n), @backingInt(op), f.narrow(), @as(u32, @intFromBool(float_gate)) });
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

    const ResidualSlot = struct { bank: CT, offset: usize };

    /// Group adjacent checkpoints so many small BF16 allocations cannot
    /// pin oversized temporary buffers for the entire reverse pass. Each
    /// view retains its parent. A group retires with its last live view.
    pub const ResidualBank = struct {
        buffer: ?CT = null,
        remaining: usize = 0,

        pub fn assign(bank: *ResidualBank, state: *BlockState, rows: usize, width: usize, left: usize) !void {
            const elements = try std.math.mul(usize, rows, width);
            const pair = try std.math.mul(usize, elements, 2);
            if (pair == 0 or left == 0) return error.InvalidShape;
            if (bank.remaining == 0) {
                const group: usize = @min(left, 8, std.math.maxInt(i32) / pair);
                if (group == 0) return;
                bank.buffer = try state.owner.allocBf16(group * 2 * rows, width);
                bank.remaining = group;
            }
            bank.remaining -= 1;
            state.slots = .{ .bank = bank.buffer.?, .offset = bank.remaining * pair * 2 };
        }
    };

    /// Owns the forward outputs borrowed by one reverse block.
    pub const BlockState = struct {
        owner: Frame,
        residual_only: bool = false,
        slots: ?ResidualSlot = null,
        res: CT = undefined,
        gate: CT = undefined,
        up: CT = undefined,
    };

    /// Mixer outputs join this frame. Its private replay workspace is
    /// released by the mixer before the next scheduled operation.
    pub fn gatedBlock(f: *Frame, w: BlockWeights, mixer: anytype, x: CT, dy: ?CT, saved: ?*BlockState) !CT {
        const program = if (saved) |s|
            (if (s.residual_only)
                (if (dy == null) &f.d.residual_save else &f.d.residual_reuse)
            else
                (if (dy == null) &f.d.block_save else &f.d.block_reuse))
        else if (dy == null) &f.d.block_forward else &f.d.block_backward;
        const h = w.hidden;
        const k = w.intermediate;
        const compact = f.d.compact_training and k % 2 == 0 and
            tensor(w.gate).dtype == .bf16 and tensor(w.up).dtype == .bf16 and tensor(w.down).dtype == .bf16;
        var reg = std.EnumArray(regions.Block, CT).initUndefined();
        reg.set(.x, x);
        if (dy) |g| {
            reg.set(.dy, g);
            if (saved) |s| {
                reg.set(.res, s.res);
                if (!s.residual_only) {
                    reg.set(.gate, if (compact) s.gate else try f.expanded(s.gate, w.rows, k));
                    reg.set(.up, if (compact) s.up else try f.expanded(s.up, w.rows, k));
                }
            }
        }
        reg.set(.input_norm, w.input_norm);
        reg.set(.post_norm, w.post_norm);
        reg.set(.gate_weight, w.gate);
        reg.set(.up_weight, w.up);
        reg.set(.down_weight, w.down);
        const transposed = @import("libraries.zig").Bf16GemmProgram{ .weight_layout = .column_major };
        var gate_up = ProjectionGroup{};
        defer if (gate_up.bf16_input) |v| f.release(v);
        var other: ?CT = null;
        for (program.steps()) |step| {
            const a = reg.get(step.args[0]);
            const b = step.args[1];
            const out = switch (step.op) {
                .rms, .rms_vjp => try f.norm(a, reg.get(b), null, if (step.op == .rms_vjp) reg.get(step.args[2]) else null, h, w.eps, w.offset),
                .mixer, .mixer_vjp => try mixer.applyMixer(a, if (step.op == .mixer_vjp) reg.get(step.args[2]) else null),
                .residual => blk: {
                    const pack = f.d.compact_training and dy == null;
                    var dst = if (pack and saved != null) saved.?.slots else null;
                    if (step.dst == .output) {
                        if (dst) |*slot| slot.offset += count(a) * @sizeOf(u16);
                    }
                    break :blk try f.addResidual(a, reg.get(b), pack, dst);
                },
                .linear => if (b != .down_weight)
                    try gate_up.linearOutput(f, a, reg.get(b), w.rows, h, k, compact)
                else if (compact)
                    try f.bf16Projection(a, a, w.down, w.rows, k, h, .{}, true)
                else
                    try f.project(a, w.down, null, w.rows, k, h),
                .linear_input_vjp => if (compact)
                    try f.bf16Projection(a, null, w.down, w.rows, h, k, transposed, true)
                else
                    try f.inputGrad(a, w.down, w.rows, k, h),
                .gate_input_vjp, .up_input_vjp => blk: {
                    const grad = if (step.op == .gate_input_vjp) a else other orelse return error.InvalidTrainingGraph;
                    break :blk if (compact)
                        try f.bf16Projection(grad, grad, reg.get(b), w.rows, k, h, transposed, true)
                    else
                        try f.inputGrad(grad, reg.get(b), w.rows, h, k);
                },
                .silu_product, .silu_product_vjp => blk: {
                    const seed = if (step.op == .silu_product_vjp) reg.get(step.args[2]) else null;
                    const first, other = if (compact)
                        try f.siluPair(a, reg.get(b), seed, w.rows, k)
                    else
                        try f.activate(.silu, a, reg.get(b), seed);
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
        if (dy == null) if (saved) |s| {
            s.res = try s.owner.own(f.take(reg.get(.res)));
            if (!s.residual_only) {
                s.gate = try f.checkpoint(reg.get(.gate), &s.owner);
                s.up = try f.checkpoint(reg.get(.up), &s.owner);
            }
        };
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
        const precise = if (p.height < 0) f.d.bf16_vision else f.d.bf16_decoder;
        if (precise and f.narrow() != 0 and rot != 0) {
            if (p.height < 0 and (rot != p.dim or p.theta != catalog.GroupedRotary.axial_theta or
                (rot != OnlineAttention.flash64.width and rot != OnlineAttention.flash72.width))) return error.InvalidShape;
            const threads = catalog.GroupedRotary.threads;
            try f.launch(.rotary_grouped_bf16, (len + threads - 1) / threads, threads, .{ ptr(x), ptr(out), ptr(p.pos), try size(p.n), try size(h), try size(p.heads / h), try size(p.dim), try size(rot), p.theta, p.height, p.width, @as(u32, @intFromBool(inverse)) });
            return out;
        }
        try f.launch(.rotary_grouped_heads_f32, blocks(len), 256, .{ ptr(x), ptr(out), ptr(p.pos), try size(p.n), try size(h), try size(p.heads / h), try size(p.dim), try size(rot), p.theta, p.height, p.width, @as(u32, @intFromBool(inverse)), f.narrow() });
        return out;
    }
    pub const Heads = struct { q: CT, k: CT, v: CT, prob: CT };
    const OnlineTape = struct { qkvo: CT, lse: CT };
    pub const Tape = union(enum) {
        dense: Heads,
        online: OnlineTape,

        pub fn release(tape: Tape, f: *Frame) void {
            switch (tape) {
                .dense => |h| for ([_]CT{ h.q, h.k, h.v, h.prob }) |item| f.release(item),
                .online => |h| {
                    f.release(h.qkvo);
                    f.release(h.lse);
                },
            }
        }
    };
    pub const Context = struct { output: CT, tape: ?Tape };

    /// Full, unmasked attention. Rotary layout already expands grouped K/V to
    /// contiguous [head, row, channel]. Only the dense adjoint saves a
    /// quadratic probability matrix. Replay uses the same online forward.
    pub fn selfAttention(f: *Frame, p: Attention, q: CT, k: CT, v: CT, save: bool) !Context {
        const online = f.d.online_bf16_attention and f.d.projection_math == .bf16 and
            p.height >= 0 and p.dim == OnlineAttention.dim;
        const flash = f.d.bf16_vision and p.height < 0;
        if (flash or (online and (!save or f.d.online_bf16_backward))) {
            if (flash and (p.kv != p.heads or p.dim != p.rotary or f.narrow() == 0 or
                (p.dim != OnlineAttention.flash64.width and p.dim != OnlineAttention.flash72.width))) return error.InvalidShape;
            try validateAttention(p);
            const hq = try f.layout(p, q, p.heads, p.rotary, false);
            defer f.release(hq);
            const hk = try f.layout(p, k, p.kv, p.rotary, false);
            defer f.release(hk);
            const hv = try f.layout(p, v, p.kv, 0, false);
            defer f.release(hv);
            return f.onlineContext(p, hq, hk, hv, save);
        }
        const h = try f.attention(p, q, k, v);
        return .{
            .output = if (online) (try f.onlineContext(p, h.q, h.k, h.v, false)).output else try f.attend(p, h),
            .tape = if (save) .{ .dense = h } else null,
        };
    }

    fn onlineContext(f: *Frame, p: Attention, q: CT, k: CT, v: CT, save: bool) !Context {
        const c = f.d.compute;
        const rows = try size(p.n);
        const heads = try size(p.heads);
        const tile: u32 = if (p.dim == OnlineAttention.dim) OnlineAttention.query_tile else OnlineAttention.flash_rows;
        if (rows == 0) return error.InvalidShape;
        const tiles = (rows - 1) / tile + 1;
        if (heads > 65535 or tiles > 65535) return error.InvalidShape;
        const elements = std.math.mul(usize, p.n * p.heads, p.dim) catch return error.InvalidShape;
        const bytes = elements * @sizeOf(u16);
        // Pack Q/K/V and output in one frame-owned allocation. The F32
        // carriers already contain BF16 values, including the rotary pairs.
        const storage = try f.alloc(elements, 2);
        defer if (!save) f.release(storage);
        const lse = if (save) try f.alloc(p.heads, p.n) else null;
        const buf = tensor(storage).buffer;
        for ([_]CT{ q, k, v }, 0..) |src, i| {
            try check(src, elements);
            try c.kernels.launchF32ToBf16(&c.ctx, try buf.borrowRange(i * bytes, bytes), tensor(src).buffer, elements);
        }
        const dst = try buf.borrowRange(3 * bytes, bytes);
        const inputs = .{ dst.ptr, buf.ptr, buf.ptr + bytes, buf.ptr + 2 * bytes, rows };
        const abi = @import("launch_abi.zig");
        const info = c.ctx.info;
        const entry: Program.Entry = switch (p.dim) {
            OnlineAttention.dim => .sdpa_hsd_bf16,
            OnlineAttention.flash64.width => .sdpa_hsd_bf16_d64,
            OnlineAttention.flash72.width => if (OnlineAttention.splitKeys(info.compute_major == 12 and info.compute_minor == 1, heads, rows, p.dim)) .sdpa_hsd_bf16_split72 else .sdpa_hsd_bf16_d72,
            else => return error.InvalidShape,
        };
        const shared = if (p.dim == OnlineAttention.dim)
            try @import("encoder_multimodal.zig").attentionSharedMemoryBytes(.efficient_bf16, OnlineAttention.dim)
        else
            0;
        var values = inputs ++ .{ptr(lse)};
        var args = abi.fields(&values);
        try c.ctx.launchKernel(f.d.compute.delta_training.function(entry), 1, tiles, heads, OnlineAttention.threads, 1, 1, shared, c.ctx.stream, &args, null);
        c.ctx.noteKernelLaunch();
        const context = try f.alloc(p.n, p.heads * p.dim);
        defer f.release(context);
        try c.scalar_clamp_kernel.widen16Bit(&c.ctx, dst.ptr, ptr(context), elements, true);
        return .{
            .output = try f.layout(p, context, p.heads, 0, true),
            .tape = if (lse) |normalizer| .{ .online = .{ .qkvo = storage, .lse = normalizer } } else null,
        };
    }

    pub fn selfAttentionGrad(f: *Frame, p: Attention, tape: Tape, dy: CT) ![3]CT {
        return switch (tape) {
            .dense => |h| f.attentionGrad(p, h, dy),
            .online => |h| f.onlineGrad(p, h, dy),
        };
    }

    fn onlineGrad(f: *Frame, p: Attention, tape: OnlineTape, dy: CT) ![3]CT {
        const c = f.d.compute;
        const blas = try cuda.trainingBlas(c);
        const flash: ?OnlineAttention.Flash = switch (p.dim) {
            OnlineAttention.dim => null,
            OnlineAttention.flash64.width => OnlineAttention.flash64,
            OnlineAttention.flash72.width => OnlineAttention.flash72,
            else => return error.InvalidShape,
        };
        const shape = graph.Attention{ .rows = try size(p.n), .width = try size(p.dim) };
        const elements = p.heads * p.n * p.dim;
        const bytes = elements * @sizeOf(u16);
        try check(tape.qkvo, 2 * elements);
        try check(tape.lse, p.heads * p.n);
        const grads = try f.alloc(elements, 2);
        defer f.release(grads);
        {
            const dc = try f.layout(p, dy, p.heads, 0, false);
            defer f.release(dc);
            try c.kernels.launchF32ToBf16(&c.ctx, try tensor(grads).buffer.borrowRange(0, bytes), tensor(dc).buffer, elements);
        }

        // At most 64 MiB per F32 plane unless a single head exceeds that.
        // Two BF16 planes share the third allocation, including odd row counts.
        const square = try std.math.mul(usize, p.n, p.n);
        const batch = @min(p.heads, @max(1, (16 * 1024 * 1024) / square));
        const scores = try f.alloc(batch, square);
        defer f.release(scores);
        const dp = try f.alloc(batch, square);
        defer f.release(dp);
        const weights = try f.alloc(batch, square);
        defer f.release(weights);
        // QK and dO·V must traverse complete K16 fragments in forward
        // order. cuBLAS can accumulate a short K tail first, changing
        // rounded probabilities. Pad just these two contractions and
        // reuse the same two operand slots for every replay batch.
        const inner = std.mem.alignForward(usize, p.dim, 16);
        const pad_words = (inner - p.dim) / 2;
        const padded = if (pad_words != 0) try f.alloc(batch * p.n, inner) else null;
        defer if (padded) |buf| f.release(buf);
        const zeros = if (pad_words != 0) try f.alloc(batch * p.n, pad_words) else null;
        defer if (zeros) |buf| f.release(buf);
        if (zeros) |buf| try c.kernels.launchFillF32(&c.ctx, tensor(buf).buffer, batch * p.n * pad_words, 0);
        var first: usize = 0;
        while (first < p.heads) : (first += batch) {
            const heads = @min(batch, p.heads - first);
            const offset = first * p.n * p.dim * @sizeOf(u16);
            const q = ptr(tape.qkvo) + offset;
            const dc = ptr(grads) + offset;
            const reg = graph.Attention.Registers(u64).init(.{
                .q = q,
                .k = q + bytes,
                .v = q + 2 * bytes,
                .dc = dc,
                .dq = dc + bytes,
                .dk = dc + 2 * bytes,
                .dv = dc + 3 * bytes,
                .score = ptr(scores),
                .dp = ptr(dp),
                .p = ptr(weights),
                .ds = ptr(weights) + batch * square * @sizeOf(u16),
            });
            inline for (comptime graph.Attention.backward(.replay_scores)) |dst| {
                if (dst == .ds) {
                    const lse = ptr(tape.lse) + first * p.n * @sizeOf(f32);
                    const inputs = .{ reg.get(.p), reg.get(.ds), reg.get(.score), reg.get(.dp), q + 3 * bytes, dc, lse, shape.rows };
                    if (flash) |spec| {
                        try f.launch(.sdpa_hsd_bf16_flash_vjp, heads * p.n, OnlineAttention.threads, inputs ++ .{ shape.width, spec.log2Scale() });
                    } else {
                        try f.launch(.sdpa_hsd_bf16_score_vjp, heads * p.n, OnlineAttention.dim, inputs);
                    }
                } else {
                    const op = shape.product(dst);
                    const replay = dst == .score or dst == .dp;
                    var inputs = [2]u64{ reg.get(op.left), reg.get(op.right) };
                    if (replay and padded != null) {
                        const rows = heads * p.n;
                        const stride = rows * inner * @sizeOf(u16);
                        // The layout kernel copies 32-bit words verbatim.
                        // Each word carries two already published BF16 lanes.
                        inline for (.{ op.left, op.right }, 0..) |operand, i| {
                            const src = tensor(if (operand == .dc) grads else tape.qkvo).buffer;
                            const slice = try src.borrowRange(inputs[i] - src.ptr, rows * p.dim * @sizeOf(u16));
                            const target = try tensor(padded.?).buffer.borrowRange(i * stride, stride);
                            try c.kernels.launchConcatLastDimF32(&c.ctx, target, slice, tensor(zeros.?).buffer, rows, p.dim / 2, pad_words);
                            inputs[i] = target.ptr;
                        }
                    }
                    try blas.batchedBf16(c.ctx.stream, @ptrFromInt(reg.get(dst)), @ptrFromInt(inputs[0]), @ptrFromInt(inputs[1]), heads, op.m, if (replay) inner else op.k, op.n, .{
                        .transpose_lhs = op.transpose_left,
                        .transpose_rhs = op.transpose_right,
                        .output_f32 = replay,
                        .alpha = if ((dst == .dq or dst == .dk) and flash != null) flash.?.scale() else 1,
                    });
                }
            }
        }

        // The grouped inverse layout sums published per-query-head gradients.
        const wide = try f.alloc(p.n, p.heads * p.dim);
        defer f.release(wide);
        var result: [3]CT = undefined;
        for (&result, 0..) |*out, i| {
            try c.scalar_clamp_kernel.widen16Bit(&c.ctx, ptr(grads) + (i + 1) * bytes, ptr(wide), elements, true);
            out.* = try f.layout(p, wide, if (i == 0) p.heads else p.kv, if (i == 2) 0 else p.rotary, true);
        }
        return result;
    }

    fn validateAttention(p: Attention) !void {
        if (p.heads == 0 or p.kv == 0 or p.heads % p.kv != 0 or p.rotary > p.dim or p.rotary % 4 != 0) return error.InvalidShape;
        try check(p.pos, p.n * (if (p.height < 0) @as(usize, 2) else 3));
    }
    pub fn attention(f: *Frame, p: Attention, q: CT, k: CT, v: CT) !Heads {
        try validateAttention(p);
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
    /// Frozen vision blocks need only the SDPA output. Avoid constructing
    /// a quadratic probability tape unless the block is being reversed.
    pub fn visionForward(f: *Frame, p: Attention, raw_q: CT, raw_k: CT, v: CT) !CT {
        if (!f.d.vision_sdpa or p.height >= 0 or p.heads != p.kv or p.rotary != p.dim or p.dim % 4 != 0) return error.InvalidShape;
        if (f.d.bf16_vision) return (try f.selfAttention(p, raw_q, raw_k, v, false)).output;
        try check(p.pos, p.n * 2);
        const q = try f.layout(p, raw_q, p.heads, p.rotary, false);
        defer f.release(q);
        const k = try f.layout(p, raw_k, p.heads, p.rotary, false);
        defer f.release(k);
        return f.visionContext(p, q, k, v);
    }
    fn visionContext(f: *Frame, p: Attention, head_q: CT, head_k: CT, v: CT) !CT {
        const q = try f.layout(p, head_q, p.heads, 0, true);
        defer f.release(q);
        const k = try f.layout(p, head_k, p.heads, 0, true);
        defer f.release(k);
        return f.publish(try f.own(try f.d.cb.scaledDotProductAttentionQwen3VlVision(q, k, v, 1, p.n, p.heads, p.dim)));
    }
    pub fn attend(f: *Frame, p: Attention, h: Heads) !CT {
        // The vision dispatcher accepts token-major operands. Keep the
        // head-major F32 softmax on the tape for the explicit adjoint.
        if (f.d.vision_sdpa and p.height < 0 and p.kv == p.heads) {
            const v = try f.layout(p, h.v, p.heads, 0, true);
            defer f.release(v);
            return f.visionContext(p, h.q, h.k, v);
        }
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

    /// Replay stores the rounded core. The tensor schedule also checkpoints
    /// the triangular operators, innovations and state boundaries.
    pub const DeltaTape = struct { owner: *Frame, core: *?CT };
    pub const Delta = struct { tape: ?DeltaTape = null, packed_output: bool = false, n: usize, kh: usize, vh: usize, mixed: CT, z: CT, b: CT, a: CT, conv: CT, log_a: CT, bias: CT, w: CT, eps: f32 };

    /// Compute one chunk across all value heads. The two unit lower solves
    /// share L = I + tril(decay * (beta K) K^T, -1). Their solutions produce
    /// the value update and the read from the preceding chunk's state.
    fn chunkDelta(f: *Frame, p: Delta, qkv: CT, gates: CT, prefix: CT, core: CT, keys: u32) !void {
        const t = Chunk.rows;
        const d = Chunk.dim;
        const h = p.vh;
        const rows = try size(p.n);
        const heads = try size(h);

        // All operands are contiguous batches. Retain the state across
        // chunks and reuse the remaining planes on the same stream.
        const state = try f.alloc(h * d, d);
        defer f.release(state);
        const tmp = try f.alloc(h * d, d);
        defer f.release(tmp);
        const q = try f.alloc(h * t, d);
        defer f.release(q);
        const k = try f.alloc(h * t, d);
        defer f.release(k);
        const kb = try f.alloc(h * t, d);
        defer f.release(kb);
        const vb = try f.alloc(h * t, d);
        defer f.release(vb);
        const system = try f.alloc(h * t, t);
        defer f.release(system);
        const weights_qk = try f.alloc(h * t, t);
        defer f.release(weights_qk);
        const tables = try f.alloc(4 * h, @sizeOf(u64) / @sizeOf(f32));
        defer f.release(tables);
        const c = f.d.compute;
        const blas = try cuda.trainingBlas(c);
        const stream = c.ctx.stream;
        var first: usize = 0;
        while (first < p.n) : (first += t) {
            const start = try size(first);
            const decay = ptr(prefix) + first * h * @sizeOf(f32);
            try f.launch(.chunk_pack, h * t, d, .{
                ptr(qkv), ptr(gates), ptr(q), ptr(k), ptr(kb), ptr(vb), ptr(state), ptr(system), ptr(tables), start, rows, keys, heads,
            });
            try blas.batched(stream, @ptrFromInt(ptr(system)), @ptrFromInt(ptr(kb)), @ptrFromInt(ptr(k)), h, t, d, t, false, true);
            try blas.batched(stream, @ptrFromInt(ptr(weights_qk)), @ptrFromInt(ptr(q)), @ptrFromInt(ptr(k)), h, t, d, t, false, true);
            try f.launch(.chunk_decay, h * t, d, .{ decay, ptr(q), ptr(k), ptr(kb), ptr(system), ptr(weights_qk) });
            // Both RHS batches share the same read-only triangular systems.
            // With zero initial state, K's solve and both state reads vanish.
            const rhs_offset: usize = if (first == 0) 3 else 2;
            const rhs = ptr(tables) + rhs_offset * h * @sizeOf(u64);
            try blas.solveUnitLowerBatchedF32(stream, @ptrFromInt(ptr(tables)), @ptrFromInt(rhs), if (first == 0) h else 2 * h, t, d);
            if (first != 0) {
                // Consume kb before reusing it for the inter-chunk output.
                try blas.batched(stream, @ptrFromInt(ptr(tmp)), @ptrFromInt(ptr(kb)), @ptrFromInt(ptr(state)), h, t, d, d, false, false);
                try f.launch(.chunk_innovation, h * t, d, .{ ptr(vb), ptr(tmp) });
                try blas.batched(stream, @ptrFromInt(ptr(kb)), @ptrFromInt(ptr(q)), @ptrFromInt(ptr(state)), h, t, d, d, false, false);
            }
            try blas.batched(stream, @ptrFromInt(ptr(q)), @ptrFromInt(ptr(weights_qk)), @ptrFromInt(ptr(vb)), h, t, t, d, false, false);
            if (p.n - first > t)
                try blas.batched(stream, @ptrFromInt(ptr(tmp)), @ptrFromInt(ptr(k)), @ptrFromInt(ptr(vb)), h, d, t, d, true, false);
            try f.launch(.chunk_update, h * t, d, .{ ptr(kb), ptr(q), decay, ptr(tmp), ptr(state), ptr(core), start, rows, heads });
        }
    }
    fn depthwiseL2(f: *Frame, p: Delta, conv: CT, qkv: CT, grad: ?CT, copies: usize) !void {
        const grid = p.n * (2 * p.kh + p.vh);
        const keys = try size(p.kh);
        const values = try size(p.vh);
        if (f.d.bf16_decoder and f.narrow() != 0) {
            try f.launch(.depthwise_l2_vec4, grid, VectorRowNorm.threads, .{ ptr(p.mixed), ptr(conv), ptr(qkv), ptr(grad), keys, values, try size(copies) });
        } else {
            try f.launch(.causal_depthwise4_l2_f32_vjp, grid, 128, .{ ptr(p.mixed), ptr(conv), ptr(qkv), ptr(grad), keys, values, f.narrow() });
        }
    }
    // The chunked forward already provides the output. Reconstruct the
    // prediction error together with dV, keeping only internal boundaries
    // of the two independent scans. The next stripe reuses the same buffer.
    fn replayDelta(f: *Frame, n: usize, heads: usize, qkv: CT, gates: CT, dc: CT, residual: CT, grad: CT, dg: CT) !void {
        const slices = Adjoint.boundaries(n);
        const dim = Adjoint.dim;
        // The two scans publish internal edges, followed by one packed
        // update per token and head. All three planes share one lease.
        const per_head = try replayHeadBytes(n);
        const stripe = @min(heads, @max(1, replay_bytes / per_head));
        const boundary = try f.alloc(stripe, per_head / @sizeOf(f32));
        defer f.release(boundary);
        const updates = try tensor(boundary).buffer.borrowRange(stripe * 2 * slices * matrix_bytes, stripe * n * dim * @sizeOf(f32));
        const rows = try size(n);
        const values = try size(heads);
        var start: usize = 0;
        while (start < heads) : (start += stripe) {
            const channels = @min(heads - start, stripe) * dim;
            try f.launch(.delta_boundaries, 2 * (channels / Adjoint.channels), Adjoint.threads, .{ ptr(qkv), ptr(gates), ptr(dc), ptr(residual), ptr(grad), ptr(boundary), updates.ptr, rows, values, try size(start) });
            try f.launch(.delta_replay, (slices + 1) * channels, Adjoint.threads, .{ ptr(qkv), ptr(gates), ptr(dc), updates.ptr, ptr(boundary), ptr(grad), ptr(dg), rows, values, try size(start) });
        }
    }

    const matrix_bytes = @sizeOf(f32) * Adjoint.dim * Adjoint.dim;
    pub const replay_bytes = 256 * 1024 * 1024;

    fn replayHeadBytes(n: usize) !usize {
        const edges = try std.math.mul(usize, Adjoint.boundaries(n), 2 * matrix_bytes);
        const updates = try std.math.mul(usize, n, Adjoint.dim * @sizeOf(f32));
        return std.math.add(usize, edges, updates);
    }

    // A short scan needs fewer than the full stripe's worth of state
    // matrices. Budget the actual boundary payload before assigning
    // any of the remaining space to per-request checkpoints. Long
    // scans and the unstriped fallback retain their original schedules.
    pub fn spareReplayBytes(n: usize, heads: usize) usize {
        if (heads == 0 or !Adjoint.useReplay(true, n, heads, heads)) return 0;
        const per_head = replayHeadBytes(n) catch return 0;
        if (per_head > replay_bytes / heads) return 0;
        return replay_bytes - per_head * heads;
    }

    fn deltaStripe(heads: usize, matrices: usize) usize {
        const capacity = replay_bytes / matrix_bytes;
        return @min(heads, @max(1, capacity / matrices));
    }

    pub const DeltaResult = union(enum) { output: CT, grad: [4]CT };

    fn packedActivation(f: *Frame, value: CT, n: usize) !CT {
        if (tensor(value).dtype == .bf16) {
            try checkPacked(value, n);
            return value;
        }
        try check(value, n);
        return f.own(try cuda.packSourceBf16(f.d.cb, value));
    }

    /// Lower the same gated-delta region to 16x16 fragments. The only
    /// inter-chunk dependency is the state scan, striped by value channel.
    /// A checkpoint owns one contiguous allocation. Without a checkpoint
    /// the backward frame reconstructs exactly the same five planes and per-tile policy words.
    fn tensorDelta(f: *Frame, p: Delta, dy: ?CT, conv: CT, tiles: DeltaTensor) !DeltaResult {
        const h = p.vh;
        const width = (2 * p.kh + h) * DeltaTensor.dim;
        const rows = try size(p.n);
        const heads = try size(h);
        const keys = try size(p.kh);
        const chunks = try size(tiles.chunks);
        const padded = tiles.chunks * DeltaTensor.rows;
        const tokens = padded * h;
        const stride = tiles.plane * @sizeOf(u16);
        const mixed = try f.packedActivation(p.mixed, p.n * width);
        const z = try f.packedActivation(p.z, p.n * h * DeltaTensor.dim);
        try check(p.w, DeltaTensor.dim);
        const upstream = if (dy) |v| try f.packedActivation(v, p.n * h * DeltaTensor.dim) else null;
        const reused = p.tape != null and dy != null;
        const saved = if (p.tape) |t| blk: {
            if (reused) {
                const buffer = t.core.* orelse return error.InvalidTrainingGraph;
                try checkPacked(buffer, tiles.tapeBytes() / @sizeOf(u16));
                break :blk buffer;
            }
            if (t.core.* != null) return error.InvalidTrainingGraph;
            t.core.* = try t.owner.allocBf16(1, tiles.tapeBytes() / @sizeOf(u16));
            break :blk t.core.*.?;
        } else try f.allocBf16(1, tiles.tapeBytes() / @sizeOf(u16));
        // Keep the variable-length policy array last so every matrix
        // starts at a 16-byte aligned address, even for a single tile.
        const u = ptr(saved);
        const states = u + stride;
        const core = states + 2 * stride;
        const system = core + stride;
        const qkv = try f.allocBf16(3, tiles.plane);
        const prefix = try f.alloc(tiles.tiles, DeltaTensor.rows);
        const gates = try f.alloc(p.n * h, 2);
        const program = if (dy == null) &f.d.delta_forward else &f.d.delta_backward;
        const warp = DeltaTensor.warp;
        const stripes = h * DeltaTensor.key_tiles;
        var seed: CT = undefined;
        var dz: CT = undefined;
        var dv: CT = undefined;
        var qk: CT = undefined;
        var partial: CT = undefined;
        var da: CT = undefined;
        var db: CT = undefined;
        var dx: CT = undefined;
        for (program.steps()) |step| switch (step.op) {
            .depthwise_l2 => try f.launch(.delta_tensor_depthwise, padded * (2 * p.kh + h), warp, .{ ptr(mixed), ptr(conv), ptr(qkv), ptr(null), ptr(null), keys, heads, rows }),
            .delta_gates => try f.launch(.chunk_prefix, tiles.tiles, warp, .{ ptr(p.a), ptr(p.b), ptr(p.log_a), ptr(p.bias), ptr(gates), ptr(prefix), rows, heads }),
            .delta_scan => if (!reused) {
                try f.launch(.delta_tensor_system, tiles.tiles, warp * DeltaTensor.row_tiles, .{ ptr(qkv), ptr(prefix), ptr(gates), system, rows, heads });
                f.d.delta_tensor_scans += 1;
                try f.launch(.delta_tensor_forward, stripes, warp, .{ ptr(qkv), ptr(prefix), system, u, states, core, chunks, heads, ptr(gates), rows });
            },
            .gated_rms, .gated_rms_vjp => {
                const out = try f.allocBf16(if (dy == null) p.n * h else tokens, DeltaTensor.dim);
                const gate_grad = if (dy != null) try f.allocBf16(p.n * h, DeltaTensor.dim) else null;
                try f.launch(.delta_tensor_norm, tokens, warp, .{ core, ptr(p.w), ptr(z), ptr(upstream), ptr(out), ptr(gate_grad), rows, heads, p.eps });
                if (dy == null) return .{ .output = if (p.packed_output) out else try f.expanded(out, p.n, h * DeltaTensor.dim) };
                // Retire only frame-owned staging copies before allocating
                // the scan scratch. Packed inputs belong to the caller.
                if (z != p.z) f.release(z);
                if (upstream.? != dy.?) f.release(upstream.?);
                dz = gate_grad.?;
                seed = out;
            },
            .delta_scan_vjp => {
                dv = try f.allocBf16(1, tiles.plane);
                const dh = try f.allocBf16(2, tiles.plane);
                defer f.release(dh);
                const pairs = try f.allocBf16(1, tiles.plane);
                defer f.release(pairs);
                qk = try f.allocBf16(2, tiles.plane);
                partial = try f.alloc(tiles.tiles * (DeltaTensor.rows + 1), 2 * DeltaTensor.key_tiles);
                f.d.delta_tensor_backwards += 1;
                if (reused) f.d.delta_tensor_tape_hits += 1;
                try f.launch(.delta_tensor_reverse, stripes, warp, .{ ptr(qkv), ptr(prefix), system, ptr(seed), ptr(dv), ptr(dh), chunks, heads, ptr(gates), rows, core, ptr(partial) });
                const grid = tiles.tiles * DeltaTensor.row_tiles;
                try f.launch(.delta_tensor_pairs, grid, warp * DeltaTensor.row_tiles, .{ ptr(seed), u, ptr(dv), ptr(prefix), ptr(pairs) });
                try f.launch(.delta_tensor_finish, grid, warp * DeltaTensor.key_tiles, .{ ptr(qkv), ptr(prefix), ptr(seed), u, ptr(dv), states, ptr(dh), ptr(pairs), ptr(qk), ptr(partial), chunks, heads, system });
                f.release(seed);
                f.release(qkv);
                f.release(prefix);
                if (p.tape == null) f.release(saved);
            },
            .delta_gates_vjp => {
                da = try f.alloc(p.n, h);
                db = try f.alloc(p.n, h);
                try f.launch(.delta_tensor_gates, tiles.tiles, DeltaTensor.rows, .{ ptr(partial), ptr(gates), ptr(da), ptr(db), ptr(p.a), ptr(p.log_a), ptr(p.bias), rows, heads });
                f.release(partial);
                f.release(gates);
            },
            .depthwise_l2_vjp => {
                const local = try f.allocBf16(p.n, width);
                defer f.release(local);
                try f.launch(.delta_tensor_depthwise, p.n * (2 * p.kh + h), warp, .{ ptr(mixed), ptr(conv), ptr(local), ptr(qk), ptr(dv), keys, heads, rows });
                if (mixed != p.mixed) f.release(mixed);
                f.release(qk);
                f.release(dv);
                dx = try f.allocBf16(p.n, width);
                try f.launch(.delta_tensor_conv, blocks(p.n * width), 256, .{ ptr(local), ptr(conv), ptr(dx), try size(width), try size(p.n * width) });
            },
            else => return error.InvalidTrainingGraph,
        };
        if (!p.packed_output) {
            dx = try f.expanded(dx, p.n, width);
            dz = try f.expanded(dz, p.n, h * DeltaTensor.dim);
        }
        return .{ .grad = .{ dx, dz, db, da } };
    }

    /// dy is the cotangent of the gated, normalized recurrent output.
    pub fn delta(f: *Frame, p: Delta, dy: ?CT) !DeltaResult {
        const n = p.n;
        const kh = p.kh;
        const vh = p.vh;
        if (kh == 0 or vh == 0 or vh % kh != 0 or vh / kh > 3) return error.InvalidShape;
        const width = (2 * kh + vh) * 128;
        try check(p.a, n * vh);
        try check(p.b, n * vh);
        const conv = try f.wideWeight(p.conv, width, 4);
        try check(conv, width * 4);
        try check(p.log_a, vh);
        try check(p.bias, vh);
        if (f.d.deltaLayout(n, vh)) |tiles| return f.tensorDelta(p, dy, conv, tiles);
        try check(p.mixed, n * width);
        try check(p.z, n * vh * 128);
        // Forward can share normalized Q/K. Backward needs separate
        // cotangents at the cast between repeat_interleave and L2 norm.
        const precise = f.d.bf16_decoder and f.narrow() != 0;
        const copies = if (precise and dy != null) vh / kh else 1;
        const scan_keys = kh * copies;
        const info = f.d.compute.ctx.info;
        // The checkpointed schedule expects independent (expanded) heads.
        const replay = precise and dy != null and Adjoint.useReplay(info.compute_major == 12 and info.compute_minor == 1, n, scan_keys, vh);
        const scan_width = (2 * scan_keys + vh) * 128;
        const qkv = try f.alloc(n, scan_width);
        const gates = try f.alloc(n * vh, 2);
        const borrowed = if (p.tape) |t| blk: {
            if (dy == null) {
                if (t.core.* != null) return error.InvalidTrainingGraph;
                break :blk null;
            }
            if (!replay) return error.InvalidTrainingGraph;
            const value = t.core.* orelse return error.InvalidTrainingGraph;
            break :blk try f.expanded(value, n * vh, 128);
        } else null;
        const core = borrowed orelse try f.alloc(n * vh, 128);
        const chunks = (n + Chunk.rows - 1) / Chunk.rows;
        const prefix = if (precise) try f.alloc(chunks * vh, Chunk.rows) else null;
        defer if (prefix) |s| f.release(s);
        const residual = if (!precise or dy != null) try f.alloc(n * vh, 128) else null;
        const rows = try size(n);
        const keys = try size(scan_keys);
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
            .depthwise_l2 => try f.depthwiseL2(p, conv, qkv, null, copies),
            .delta_gates => if (prefix) |s| {
                try f.launch(.chunk_prefix, chunks * vh, Chunk.rows / 2, .{ ptr(p.a), ptr(p.b), ptr(p.log_a), ptr(p.bias), ptr(gates), ptr(s), rows, values });
            } else {
                try f.launch(.delta_gates_f32, blocks(n * vh), 256, .{ ptr(p.a), ptr(p.b), ptr(p.log_a), ptr(p.bias), ptr(gates), values, try size(n * vh), f.narrow() });
            },
            .delta_scan => {
                // Replay defers the prediction error until the output
                // cotangent is available. The chunk scan supplies core.
                if (residual != null and !replay)
                    try f.launch(.delta128_innovation_f32, vh * 128, 32, .{ ptr(qkv), ptr(gates), ptr(core), ptr(residual), rows, keys, values });
                if (borrowed == null) {
                    if (prefix) |s| try f.chunkDelta(p, qkv, gates, s, core, keys);
                }
            },
            .gated_rms, .gated_rms_vjp => {
                // Delta accumulation and normalization reductions stay in
                // F32. The recurrent gate has its own F32 SiLU boundary.
                const published = borrowed orelse try f.publish(core);
                if (dy == null) if (p.tape) |t| {
                    t.core.* = try t.owner.own(try cuda.packSourceBf16(f.d.cb, published));
                };
                if (precise) {
                    const result = try f.vectorRms(published, p.w, dy, 128, p.eps, 0, p.z);
                    if (step.op == .gated_rms) return .{ .output = result[0] };
                    dc = result[0];
                    dz = result[1].?;
                    continue;
                }
                const normed = try f.normImpl(published, p.w, null, null, 128, p.eps, 0, true);
                const result = try f.activateImpl(.silu, p.z, normed, dy, true);
                if (step.op == .gated_rms) return .{ .output = result[0] };
                dz = result[0];
                dc = try f.normImpl(published, p.w, null, result[1].?, 128, p.eps, 0, true);
            },
            .delta_scan_vjp => {
                // One striped operation. Each key adjoint consumes its value
                // adjoint before the next stripe reuses the state workspace.
                grad = try f.alloc(n, scan_width);
                dg = try f.alloc(n * vh, 128);
                if (replay) {
                    try f.replayDelta(n, vh, qkv, gates, dc, residual.?, grad, dg);
                    continue;
                }
                const group = vh / scan_keys;
                const stripe = deltaStripe(scan_keys, n * group);
                const ds = try f.alloc(n * stripe * group, 128 * 128);
                var start: usize = 0;
                while (start < scan_keys) : (start += stripe) {
                    const heads = @min(scan_keys - start, stripe);
                    try f.launch(.delta128_value_adjoint_f32, heads * group * 128, 32, .{ ptr(qkv), ptr(gates), ptr(dc), ptr(ds), ptr(grad), rows, keys, values, try size(start * group) });
                    try f.launch(.delta128_key_adjoint_f32, heads * 128, 128, .{ ptr(qkv), ptr(gates), ptr(dc), ptr(residual), ptr(ds), ptr(grad), ptr(dg), rows, keys, values, try size(start * group) });
                }
            },
            .delta_gates_vjp => {
                // The scan workspace is dead before the gate and convolution gradients.
                f.release(dc);
                da = try f.alloc(n, vh);
                db = try f.alloc(n, vh);
                try f.launch(.delta128_gate_adjoint_f32, n * vh, 128, .{ ptr(p.a), ptr(p.log_a), ptr(p.bias), ptr(gates), ptr(residual), ptr(dg), ptr(grad), ptr(da), ptr(db), keys, values, f.narrow() });
                f.release(dg);
                f.release(gates);
                f.release(residual.?);
            },
            .depthwise_l2_vjp => {
                // The vector kernel folds expanded heads into the now dead
                // QKV buffer. The original schedule updates grad in place.
                try f.depthwiseL2(p, conv, qkv, grad, copies);
                dx = try f.alloc(n, width);
                try f.launch(.causal_depthwise4_f32_adjoint, blocks(n * width), 256, .{ ptr(if (precise) qkv else grad), ptr(conv), ptr(dx), try size(width), try size(n * width) });
            },
            else => return error.InvalidTrainingGraph,
        };
        return .{ .grad = .{ try f.publish(dx), dz, db, da } };
    }
};
