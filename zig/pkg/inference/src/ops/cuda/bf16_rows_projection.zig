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

//! One to eight BF16 rows times a BF16 weight with row-count-invariant
//! outputs (`zig/lib/tile/src/bf16_rows_projection.zig`, standalone image
//! `bf16_rows_projection`). Decode and speculative verification both take
//! it, so a verifier's row equals the one-row step bit for bit.
const std = @import("std");
const buffer = @import("buffer.zig");
const DeviceBuffer = buffer.DeviceBuffer;
const Context = @import("context.zig").CudaContext;
const embedded = @import("embedded_module.zig");
const catalog = @import("../../tile/cuda_standalone.zig");
const description = @import("antfly_tile").bf16_rows_projection;

const Program = embedded.EmbeddedModule(struct {
    pub const image = embedded.profile(catalog.bf16_rows_projection).image;
}, catalog.bf16_rows_projection_entries);

const threads = 256;

pub const Module = struct {
    program: Program = .{},

    /// Whether a projection of this shape and placement can run here.
    pub fn admits(rows: usize, in_width: usize, input: DeviceBuffer, weight: DeviceBuffer) bool {
        return rows >= 1 and rows <= description.max_rows and in_width % description.width_multiple == 0 and in_width > 0 and
            input.ptr % 16 == 0 and weight.ptr % 16 == 0;
    }

    /// `schedule_width`: the whole call's output width when this projects
    /// one plane of a stacked projection, so every plane and the unsplit
    /// call sum in the same order; otherwise `out_width`.
    pub fn project(self: *Module, ctx: *Context, out: DeviceBuffer, input: DeviceBuffer, weight: DeviceBuffer, bias: ?DeviceBuffer, rows: usize, in_width: usize, out_width: usize, f32_output: bool, schedule_width: usize) !void {
        return self.projectWith(ctx, description.Schedule.forInputs(in_width, schedule_width), out, input, weight, bias, rows, in_width, out_width, f32_output);
    }

    /// `project` at a given schedule (tests compare schedules).
    pub fn projectWith(self: *Module, ctx: *Context, schedule: description.Schedule, out: DeviceBuffer, input: DeviceBuffer, weight: DeviceBuffer, bias: ?DeviceBuffer, rows: usize, in_width: usize, out_width: usize, f32_output: bool) !void {
        if (!admits(rows, in_width, input, weight) or out_width == 0) return error.InvalidShape;
        const out_size: usize = if (f32_output) 4 else 2;
        if (out.len < rows * out_width * out_size or input.len < rows * in_width * 2 or weight.len < out_width * in_width * 2 or out.ptr % out_size != 0) return error.InvalidShape;
        if (bias) |b| if (b.len < out_width * 2 or b.ptr % 2 != 0) return error.InvalidShape;
        try self.program.init(ctx);
        var dst = out.ptr;
        var x = input.ptr;
        var w = weight.ptr;
        var bias_ptr: u64 = if (bias) |b| b.ptr else 0;
        var row_count: u32 = @intCast(rows);
        var k: u32 = @intCast(in_width);
        var n: u32 = @intCast(out_width);
        var has_bias: u32 = @intFromBool(bias != null);
        var args = [_]?*anyopaque{ &dst, &x, &w, &bias_ptr, &row_count, &k, &n, &has_bias };
        const blocks = std.math.divCeil(u32, n, schedule.outputsPerBlock()) catch unreachable;
        // Column groups by row count; the schedule (and so every output's
        // summation order) is the same at every width.
        const split32 = [3][2]Program.Entry{
            .{ .f32_split32, .bf16_split32 },
            .{ .f32_split32_rows16, .bf16_split32_rows16 },
            .{ .f32_split32_rows24, .bf16_split32_rows24 },
        };
        const split2 = [3][2]Program.Entry{
            .{ .f32_split2, .bf16_split2 },
            .{ .f32_split2_rows16, .bf16_split2_rows16 },
            .{ .f32_split2_rows24, .bf16_split2_rows24 },
        };
        if (schedule.tiles != 1 or (schedule.split != 32 and schedule.split != 2)) return error.InvalidShape;
        const table = if (schedule.split == 2) split2 else split32;
        const entry = table[description.groups(rows) - 1][@intFromBool(!f32_output)];
        try self.program.launch(ctx, entry, blocks, 1, schedule.threads(), &args);
    }

    /// Whether a Q8_0 rows weight (`description.q8RowBytes(in_width)` bytes
    /// a row) of this shape can run here.
    pub fn admitsQ8(rows: usize, in_width: usize, input: DeviceBuffer, weight: DeviceBuffer) bool {
        return rows >= 1 and rows <= description.max_rows and in_width % description.q8_width_multiple == 0 and in_width > 0 and
            input.ptr % 16 == 0 and weight.ptr % 8 == 0;
    }

    /// `project` over a Q8_0 rows weight: the same schedule by
    /// `schedule_width`, so a plane split keeps every output's bits.
    pub fn projectQ8(self: *Module, ctx: *Context, out: DeviceBuffer, input: DeviceBuffer, weight: DeviceBuffer, rows: usize, in_width: usize, out_width: usize, f32_output: bool, schedule_width: usize) !void {
        if (!admitsQ8(rows, in_width, input, weight) or out_width == 0) return error.InvalidShape;
        const out_size: usize = if (f32_output) 4 else 2;
        if (out.len < rows * out_width * out_size or input.len < rows * in_width * 2 or weight.len < out_width * description.q8RowBytes(in_width) or out.ptr % out_size != 0) return error.InvalidShape;
        try self.program.init(ctx);
        var dst = out.ptr;
        var x = input.ptr;
        var w = weight.ptr;
        var row_count: u32 = @intCast(rows);
        var k: u32 = @intCast(in_width);
        var n: u32 = @intCast(out_width);
        var args = [_]?*anyopaque{ &dst, &x, &w, &row_count, &k, &n };
        const schedule = description.Schedule.choose(schedule_width);
        const blocks = std.math.divCeil(u32, n, schedule.outputsPerBlock()) catch unreachable;
        const entries = [3][2]Program.Entry{
            .{ .q8_f32_split32, .q8_bf16_split32 },
            .{ .q8_f32_split32_rows16, .q8_bf16_split32_rows16 },
            .{ .q8_f32_split32_rows24, .q8_bf16_split32_rows24 },
        };
        const entry = entries[description.groups(rows) - 1][@intFromBool(!f32_output)];
        try self.program.launch(ctx, entry, blocks, 1, schedule.threads(), &args);
    }

    /// `out_width` rows of a Q8_0 rows weight as row-major BF16 products of
    /// code and scale (`[out_width, in_width]`), for a wide call's GEMM.
    pub fn restoreQ8(self: *Module, ctx: *Context, out: DeviceBuffer, weight: DeviceBuffer, in_width: usize, out_width: usize) !void {
        if (in_width % description.q8_width_multiple != 0 or out_width == 0 or weight.ptr % 8 != 0 or out.ptr % 16 != 0) return error.InvalidShape;
        if (out.len < out_width * in_width * 2 or weight.len < out_width * description.q8RowBytes(in_width)) return error.InvalidShape;
        try self.program.init(ctx);
        var dst = out.ptr;
        var w = weight.ptr;
        var k: u32 = @intCast(in_width);
        var n: u32 = @intCast(out_width);
        var args = [_]?*anyopaque{ &dst, &w, &k, &n };
        const items = in_width / 8 * out_width;
        try self.program.launch(ctx, .q8_restore_bf16, @intCast((items + threads - 1) / threads), 1, threads, &args);
    }

    pub fn deinit(self: *Module, ctx: *Context) void {
        self.program.deinit(ctx);
    }
};

fn testBits(prng: *std.Random.DefaultPrng, values: []u16, scale: f32) void {
    for (values) |*v| v.* = @truncate(@as(u32, @bitCast((prng.random().float(f32) - 0.5) * scale)) >> 16);
}

test "BF16 rows projection gives every row the bits of its one-row projection at every row count up to 24" {
    const build_options = @import("build_options");
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var ctx = Context.initDefault() catch return error.SkipZigTest;
    defer ctx.deinit();
    var module: Module = .{};
    defer module.deinit(&ctx);
    const k = 2304;
    for ([_]usize{ 1027, 200, 9000 }) |n| try checkRows(allocator, &ctx, &module, k, n);
    // The two-warp schedule of 64 inputs (the controller rank).
    try checkRows(allocator, &ctx, &module, 64, 4608);
}

test "BF16 rows projection of 64 inputs gives the 32-warp schedule's sums with two warps" {
    const build_options = @import("build_options");
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var ctx = Context.initDefault() catch return error.SkipZigTest;
    defer ctx.deinit();
    var module: Module = .{};
    defer module.deinit(&ctx);
    const k = 64;
    const n = 4608;
    var prng = std.Random.DefaultPrng.init(23);
    const x = try allocator.alloc(u16, description.max_rows * k);
    defer allocator.free(x);
    const w = try allocator.alloc(u16, n * k);
    defer allocator.free(w);
    testBits(&prng, x, 4);
    testBits(&prng, w, 0.2);
    var dx = try DeviceBuffer.allocWithPurpose(&ctx, x.len * 2, .command_workspace);
    defer dx.free(&ctx);
    var dw = try DeviceBuffer.allocWithPurpose(&ctx, w.len * 2, .command_workspace);
    defer dw.free(&ctx);
    try dx.copyFromHost(&ctx, std.mem.sliceAsBytes(x));
    try dw.copyFromHost(&ctx, std.mem.sliceAsBytes(w));
    var two = try DeviceBuffer.allocWithPurpose(&ctx, description.max_rows * n * 4, .command_workspace);
    defer two.free(&ctx);
    var wide = try DeviceBuffer.allocWithPurpose(&ctx, description.max_rows * n * 4, .command_workspace);
    defer wide.free(&ctx);
    const got_two = try allocator.alloc(f32, description.max_rows * n);
    defer allocator.free(got_two);
    const got_wide = try allocator.alloc(f32, description.max_rows * n);
    defer allocator.free(got_wide);
    try std.testing.expectEqual(@as(u32, 2), description.Schedule.forInputs(k, n).split);
    for ([_]usize{ 1, 2, 8, 9, 24 }) |rows| for ([_]bool{ true, false }) |f32_output| {
        try module.projectWith(&ctx, .{ .split = 2, .tiles = 1 }, two, dx, dw, null, rows, k, n, f32_output);
        try module.projectWith(&ctx, .{ .split = 32, .tiles = 1 }, wide, dx, dw, null, rows, k, n, f32_output);
        const bytes = rows * n * @as(usize, if (f32_output) 4 else 2);
        try two.copyToHost(&ctx, std.mem.sliceAsBytes(got_two)[0..bytes]);
        try wide.copyToHost(&ctx, std.mem.sliceAsBytes(got_wide)[0..bytes]);
        // Equal values: the same bits, or two zeros of either sign.
        if (f32_output) {
            for (got_two[0 .. rows * n], got_wide[0 .. rows * n]) |a, b| try std.testing.expect(a == b and !std.math.isNan(a));
        } else {
            const a16 = std.mem.bytesAsSlice(u16, std.mem.sliceAsBytes(got_two)[0..bytes]);
            const b16 = std.mem.bytesAsSlice(u16, std.mem.sliceAsBytes(got_wide)[0..bytes]);
            for (a16, b16) |a, b| try std.testing.expect(a == b or ((a | b) & 0x7fff) == 0);
        }
    };
    const reps = 200;
    for ([_]description.Schedule{ .{ .split = 32, .tiles = 1 }, .{ .split = 2, .tiles = 1 } }) |schedule| {
        try ctx.synchronize();
        const started = @import("antfly_platform").time.monotonicNs();
        for (0..reps) |_| try module.projectWith(&ctx, schedule, two, dx, dw, null, 1, k, n, true);
        try ctx.synchronize();
        std.debug.print("rows projection 64x4608 one row, split {d}: {d:.2} us\n", .{ schedule.split, @as(f64, @floatFromInt(@import("antfly_platform").time.monotonicNs() - started)) / 1000 / reps });
    }
}

fn checkRows(allocator: std.mem.Allocator, ctx: *Context, module: *Module, k: usize, n: usize) !void {
    var prng = std.Random.DefaultPrng.init(7);
    const x = try allocator.alloc(u16, description.max_rows * k);
    defer allocator.free(x);
    const w = try allocator.alloc(u16, n * k);
    defer allocator.free(w);
    const bias = try allocator.alloc(u16, n);
    defer allocator.free(bias);
    testBits(&prng, x, 4);
    testBits(&prng, w, 0.2);
    testBits(&prng, bias, 1);
    var dx = try DeviceBuffer.allocWithPurpose(ctx, x.len * 2, .command_workspace);
    defer dx.free(ctx);
    var dw = try DeviceBuffer.allocWithPurpose(ctx, w.len * 2, .command_workspace);
    defer dw.free(ctx);
    var db = try DeviceBuffer.allocWithPurpose(ctx, bias.len * 2, .command_workspace);
    defer db.free(ctx);
    try dx.copyFromHost(ctx, std.mem.sliceAsBytes(x));
    try dw.copyFromHost(ctx, std.mem.sliceAsBytes(w));
    try db.copyFromHost(ctx, std.mem.sliceAsBytes(bias));
    var many = try DeviceBuffer.allocWithPurpose(ctx, description.max_rows * n * 4, .command_workspace);
    defer many.free(ctx);
    var one = try DeviceBuffer.allocWithPurpose(ctx, n * 4, .command_workspace);
    defer one.free(ctx);
    const got_many = try allocator.alloc(f32, description.max_rows * n);
    defer allocator.free(got_many);
    const got_one = try allocator.alloc(f32, n);
    defer allocator.free(got_one);
    for (1..description.max_rows + 1) |rows| {
        try module.project(ctx, many, dx, dw, db, rows, k, n, true, n);
        try many.copyToHost(ctx, std.mem.sliceAsBytes(got_many[0 .. rows * n]));
        for (0..rows) |r| {
            try module.project(ctx, one, try dx.borrowRange(r * k * 2, k * 2), dw, db, 1, k, n, true, n);
            try one.copyToHost(ctx, std.mem.sliceAsBytes(got_one));
            for (0..n) |c| {
                try std.testing.expectEqual(@as(u32, @bitCast(got_one[c])), @as(u32, @bitCast(got_many[r * n + c])));
                if (rows == 1) {
                    // Tensor-core sums have no host order to predict; check
                    // them against an f64 dot product.
                    const bias_value: f32 = @bitCast(@as(u32, bias[c]) << 16);
                    var exact: f64 = bias_value;
                    for (0..k) |i| exact += @as(f64, @as(f32, @bitCast(@as(u32, x[r * k + i]) << 16))) * @as(f64, @as(f32, @bitCast(@as(u32, w[c * k + i]) << 16)));
                    try std.testing.expectApproxEqAbs(exact, got_one[c], 1e-3 * @max(1, @abs(exact)));
                }
            }
        }
    }
}

/// Row-major BF16 `[n, k]` as Q8_0 rows (`description.q8RowBytes(k)` a row):
/// GGUF Q8_0 codes and scales (`quantizeQ8Blocks`'s arithmetic).
fn testQ8Rows(allocator: std.mem.Allocator, w: []const u16, n: usize, k: usize) ![]u8 {
    const out = try allocator.alloc(u8, n * description.q8RowBytes(k));
    for (0..n) |row| {
        const dst = out[row * description.q8RowBytes(k) ..][0..description.q8RowBytes(k)];
        for (0..k / 32) |block| {
            const values = w[row * k + block * 32 ..][0..32];
            var max_value: f32 = 0;
            for (values) |bits| max_value = @max(max_value, @abs(@as(f32, @bitCast(@as(u32, bits) << 16))));
            const scale_half: f16 = @floatCast(max_value / 127.0);
            const scale: f32 = scale_half;
            std.mem.writeInt(u16, dst[k + 2 * block ..][0..2], @bitCast(scale_half), .little);
            for (values, 0..) |bits, i| {
                const ratio = if (scale == 0) 0 else @as(f32, @bitCast(@as(u32, bits) << 16)) / scale;
                dst[block * 32 + i] = @bitCast(@as(i8, @intFromFloat(std.math.clamp(@round(ratio), -127, 127))));
            }
        }
    }
    return out;
}

test "Q8 rows projection gives every row the bits of its one-row projection and restores exact BF16 products" {
    const build_options = @import("build_options");
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var ctx = Context.initDefault() catch return error.SkipZigTest;
    defer ctx.deinit();
    var module: Module = .{};
    defer module.deinit(&ctx);
    for ([_][2]usize{ .{ 2304, 1027 }, .{ 3072, 200 }, .{ 2304, 9000 } }) |shape| {
        const k = shape[0];
        const n = shape[1];
        var prng = std.Random.DefaultPrng.init(11);
        const x = try allocator.alloc(u16, description.max_rows * k);
        defer allocator.free(x);
        const w = try allocator.alloc(u16, n * k);
        defer allocator.free(w);
        testBits(&prng, x, 4);
        testBits(&prng, w, 0.2);
        const q8 = try testQ8Rows(allocator, w, n, k);
        defer allocator.free(q8);
        var dx = try DeviceBuffer.allocWithPurpose(&ctx, x.len * 2, .command_workspace);
        defer dx.free(&ctx);
        var dw = try DeviceBuffer.allocWithPurpose(&ctx, q8.len, .command_workspace);
        defer dw.free(&ctx);
        try dx.copyFromHost(&ctx, std.mem.sliceAsBytes(x));
        try dw.copyFromHost(&ctx, q8);
        var many = try DeviceBuffer.allocWithPurpose(&ctx, description.max_rows * n * 4, .command_workspace);
        defer many.free(&ctx);
        var one = try DeviceBuffer.allocWithPurpose(&ctx, n * 4, .command_workspace);
        defer one.free(&ctx);
        const got_many = try allocator.alloc(f32, description.max_rows * n);
        defer allocator.free(got_many);
        const got_one = try allocator.alloc(f32, n);
        defer allocator.free(got_one);
        for (1..description.max_rows + 1) |rows| {
            try module.projectQ8(&ctx, many, dx, dw, rows, k, n, true, n);
            try many.copyToHost(&ctx, std.mem.sliceAsBytes(got_many[0 .. rows * n]));
            for (0..rows) |r| {
                try module.projectQ8(&ctx, one, try dx.borrowRange(r * k * 2, k * 2), dw, 1, k, n, true, n);
                try one.copyToHost(&ctx, std.mem.sliceAsBytes(got_one));
                for (0..n) |c| {
                    try std.testing.expectEqual(@as(u32, @bitCast(got_one[c])), @as(u32, @bitCast(got_many[r * n + c])));
                    if (rows != 1) continue;
                    const row = q8[c * description.q8RowBytes(k) ..][0..description.q8RowBytes(k)];
                    var exact: f64 = 0;
                    for (0..k) |i| {
                        const scale: f16 = @bitCast(std.mem.readInt(u16, row[k + 2 * (i / 32) ..][0..2], .little));
                        const code: i8 = @bitCast(row[i]);
                        exact += @as(f64, @as(f32, @bitCast(@as(u32, x[r * k + i]) << 16))) * @as(f64, @floatFromInt(code)) * @as(f64, scale);
                    }
                    try std.testing.expectApproxEqAbs(exact, got_one[c], 1e-3 * @max(1, @abs(exact)));
                }
            }
        }
        var restored = try DeviceBuffer.allocWithPurpose(&ctx, n * k * 2, .command_workspace);
        defer restored.free(&ctx);
        try module.restoreQ8(&ctx, restored, dw, k, n);
        const got = try allocator.alloc(u16, n * k);
        defer allocator.free(got);
        try restored.copyToHost(&ctx, std.mem.sliceAsBytes(got));
        for (0..n) |c| for (0..k) |i| {
            const row = q8[c * description.q8RowBytes(k) ..][0..description.q8RowBytes(k)];
            const scale: f16 = @bitCast(std.mem.readInt(u16, row[k + 2 * (i / 32) ..][0..2], .little));
            const code: i8 = @bitCast(row[i]);
            const product: f32 = @as(f32, @floatFromInt(code)) * @as(f32, scale);
            const bits: u32 = @bitCast(product);
            const rounded: u16 = @truncate((bits +% (0x7fff + ((bits >> 16) & 1))) >> 16);
            try std.testing.expectEqual(rounded, got[c * k + i]);
        };
    }
}

test "BF16 rows projection at one row against cuBLASLt on decode shapes" {
    const build_options = @import("build_options");
    if (comptime !build_options.enable_cuda) return error.SkipZigTest;
    const platform = @import("antfly_platform");
    if (!platform.env.getenvBool("ANTFLY_CUDA_BF16_ROWS_BENCH")) return error.SkipZigTest;
    const allocator = std.testing.allocator;
    var ctx = Context.initDefault() catch return error.SkipZigTest;
    defer ctx.deinit();
    var blas = try @import("cublaslt.zig").CublasLt.open(&ctx);
    defer blas.deinit();
    var module: Module = .{};
    defer module.deinit(&ctx);
    var workspace = try DeviceBuffer.allocWithPurpose(&ctx, 32 * 1024 * 1024, .command_workspace);
    defer workspace.free(&ctx);
    // Inkling 2 decode shapes: keys/values, queries with their siblings,
    // the output projection, the router and the vocabulary head.
    const shapes = [_][2]usize{ .{ 2304, 1024 }, .{ 2304, 3072 }, .{ 3072, 2304 }, .{ 2304, 128 }, .{ 2304, 200064 }, .{ 2304, 9216 }, .{ 9216, 2304 } };
    for (shapes) |shape| {
        const k = shape[0];
        const n = shape[1];
        var x = try DeviceBuffer.allocWithPurpose(&ctx, description.max_rows * k * 2, .command_workspace);
        defer x.free(&ctx);
        var w = try DeviceBuffer.allocWithPurpose(&ctx, n * k * 2, .command_workspace);
        defer w.free(&ctx);
        var out = try DeviceBuffer.allocWithPurpose(&ctx, description.max_rows * n * 4, .command_workspace);
        defer out.free(&ctx);
        const fill = try allocator.alloc(u16, n * k);
        defer allocator.free(fill);
        var prng = std.Random.DefaultPrng.init(3);
        testBits(&prng, fill, 0.1);
        try w.copyFromHost(&ctx, std.mem.sliceAsBytes(fill));
        try x.copyFromHost(&ctx, std.mem.sliceAsBytes(fill[0 .. description.max_rows * k]));
        const reps = 200;
        // Speculative verify widths: one row, a full group, and 9 to 17 rows.
        const row_counts = [_]usize{ 1, 8, 9, 12, 16, 17, 24 };
        var times: [2 * row_counts.len]f64 = undefined;
        for (&times, 0..) |*t, arm| {
            const rows = row_counts[arm / 2];
            for (0..5) |_| try runArm(&module, &blas, &ctx, arm, out, x, w, workspace, rows, k, n);
            try ctx.synchronize();
            const started = platform.time.monotonicNs();
            for (0..reps) |_| try runArm(&module, &blas, &ctx, arm, out, x, w, workspace, rows, k, n);
            try ctx.synchronize();
            t.* = @as(f64, @floatFromInt(platform.time.monotonicNs() - started)) / reps / 1000.0;
        }
        for (row_counts, 0..) |rows, i| std.debug.print("bf16-rows bench k={d} n={d} rows={d}: ours={d:.2}us cublas={d:.2}us\n", .{ k, n, rows, times[2 * i], times[2 * i + 1] });
    }
}

fn runArm(module: *Module, blas: anytype, ctx: *Context, arm: usize, out: DeviceBuffer, x: DeviceBuffer, w: DeviceBuffer, workspace: DeviceBuffer, rows: usize, k: usize, n: usize) !void {
    if (arm % 2 == 0) return module.project(ctx, out, x, w, null, rows, k, n, true, n);
    try blas.matmulBf16WeightF32Out(ctx, out, x, w, workspace, rows, k, n);
}
