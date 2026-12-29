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
        const schedule = description.Schedule.choose(schedule_width);
        const blocks = std.math.divCeil(u32, n, schedule.outputsPerBlock()) catch unreachable;
        // Column groups by row count; the schedule (and so every output's
        // summation order) by width only.
        const entries = [3][6]Program.Entry{
            .{ .f32_split32, .bf16_split32, .f32_split8_tiles4, .bf16_split8_tiles4, .f32_split8, .bf16_split8 },
            .{ .f32_split32_rows16, .bf16_split32_rows16, .f32_split8_tiles4_rows16, .bf16_split8_tiles4_rows16, .f32_split8_rows16, .bf16_split8_rows16 },
            .{ .f32_split32_rows24, .bf16_split32_rows24, .f32_split8_tiles4_rows24, .bf16_split8_tiles4_rows24, .f32_split8_rows24, .bf16_split8_rows24 },
        };
        const base: usize = if (schedule.split == 32) 0 else if (schedule.tiles == 4) 2 else 4;
        const form = base + @intFromBool(!f32_output);
        const entry = entries[description.groups(rows) - 1][form];
        try self.program.launch(ctx, entry, blocks, 1, schedule.threads(), &args);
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
