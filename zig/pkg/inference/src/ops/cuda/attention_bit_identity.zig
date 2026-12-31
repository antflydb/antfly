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

//! Frozen-original bit identity for attention kernels replaced by tile
//! descriptions (docs/design/inference/attention-tile-descriptions.md).
//! The reference is the shipped binary: a baseline commit's
//! `inference_cuda_kernels.fatbin`, loaded into its own module from
//! `ANTFLY_ATTENTION_FROZEN_FATBIN` and launched through its historical
//! symbol with the geometry its launcher used. The candidate is the
//! generated kernel through its production launcher. Every output word must
//! match, and both sides must agree with the F64 `reference` of the
//! description. Without the environment variable the tests skip.

const std = @import("std");
const builtin = @import("builtin");
const cuda_enabled = @import("build_options").enable_cuda;
const platform = @import("antfly_platform");
const tile_attention = @import("antfly_tile").attention;
const attention_unmasked = @import("../../tile/attention_unmasked.zig");
const buffer_mod = @import("buffer.zig");
const driver_mod = @import("driver.zig");
const CudaCompute = @import("cuda_compute.zig").CudaCompute;

/// The baseline image's module, unloaded by `deinit`.
pub const Frozen = struct {
    module: driver_mod.CUmodule = null,
    compute: *CudaCompute,

    pub fn load(compute: *CudaCompute, allocator: std.mem.Allocator) !?Frozen {
        const path = platform.env.getenv("ANTFLY_ATTENTION_FROZEN_FATBIN") orelse return null;
        const compat = @import("../../io/compat.zig");
        const bytes = try compat.cwd().readFileAlloc(compat.io(), path, allocator, .limited(512 * 1024 * 1024));
        defer allocator.free(bytes);
        var frozen: Frozen = .{ .compute = compute };
        try compute.ctx.makeCurrent();
        try compute.ctx.driver.check(compute.ctx.driver.fns.cuModuleLoadDataEx(&frozen.module, bytes.ptr, 0, null, null));
        return frozen;
    }

    pub fn function(self: *const Frozen, name: [:0]const u8) !driver_mod.CUfunction {
        var f: driver_mod.CUfunction = null;
        try self.compute.ctx.driver.check(self.compute.ctx.driver.fns.cuModuleGetFunction(&f, self.module, name.ptr));
        return f;
    }

    pub fn deinit(self: *Frozen) void {
        if (self.module != null) _ = self.compute.ctx.driver.fns.cuModuleUnload(self.module);
    }
};

pub const Mismatch = struct { count: usize = 0, first: ?usize = null, max_ulp: u32 = 0 };

pub fn compareBits(frozen: []const f32, candidate: []const f32) Mismatch {
    var m: Mismatch = .{};
    for (frozen, candidate, 0..) |a, b, i| {
        const x: u32 = @bitCast(a);
        const y: u32 = @bitCast(b);
        if (x == y) continue;
        m.count += 1;
        if (m.first == null) m.first = i;
        const ix: i64 = @as(i32, @bitCast(x));
        const iy: i64 = @as(i32, @bitCast(y));
        m.max_ulp = @max(m.max_ulp, @as(u32, @intCast(@min(@abs(ix - iy), std.math.maxInt(u32)))));
    }
    return m;
}

/// Seeded value classes: uniform, saturating (scaled query), near ties
/// (repeated key rows) and exact zeros.
pub const Values = enum { uniform, saturating, ties, zeros };

pub fn fill(values: []f32, seed: u32, class: Values, operand: usize, row_width: usize) void {
    var rng = seed *% 2654435761 +% @as(u32, @intCast(operand));
    for (values, 0..) |*v, i| {
        rng = rng *% 1664525 +% 1013904223;
        const u = @as(f32, @floatFromInt(rng >> 8)) / 8388608.0 - 1;
        v.* = switch (class) {
            .uniform => u,
            .saturating => if (operand == 0) u * 30 else u,
            .ties => if (operand == 1) values[i % row_width] else u,
            .zeros => if (operand == 1) 0 else u,
        };
        if (class == .ties and operand == 1 and i < row_width) v.* = u;
    }
}

fn upload(compute: *CudaCompute, values: anytype) !buffer_mod.DeviceBuffer {
    const bytes = std.mem.sliceAsBytes(values);
    var buffer = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, bytes.len);
    errdefer buffer.free(&compute.ctx);
    try buffer.copyFromHost(&compute.ctx, bytes);
    return buffer;
}

const WindowCase = struct { batch: usize, seq: usize, heads: usize, dim: usize, radius: usize, padded: usize, masked: bool, values: Values, oracle: bool };

test "attention bit identity: windowed rows match the frozen warp attention" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    var frozen = (try Frozen.load(&compute, a)) orelse return error.SkipZigTest;
    defer frozen.deinit();
    const encoder = try frozen.function("antfly_gliner_encoder_attention_f32");
    const local = try frozen.function("antfly_laya_attention_warp_f32");
    const cases = [_]WindowCase{
        .{ .batch = 1, .seq = 1, .heads = 2, .dim = 64, .radius = 1, .padded = 0, .masked = false, .values = .uniform, .oracle = true },
        .{ .batch = 2, .seq = 31, .heads = 3, .dim = 128, .radius = 31, .padded = 5, .masked = true, .values = .uniform, .oracle = true },
        .{ .batch = 2, .seq = 257, .heads = 8, .dim = 64, .radius = 257, .padded = 0, .masked = false, .values = .saturating, .oracle = true },
        .{ .batch = 1, .seq = 374, .heads = 8, .dim = 64, .radius = 374, .padded = 0, .masked = false, .values = .ties, .oracle = true },
        .{ .batch = 2, .seq = 512, .heads = 4, .dim = 128, .radius = 64, .padded = 40, .masked = true, .values = .uniform, .oracle = true },
        .{ .batch = 2, .seq = 513, .heads = 4, .dim = 64, .radius = 0, .padded = 7, .masked = true, .values = .zeros, .oracle = true },
        .{ .batch = 1, .seq = 684, .heads = 8, .dim = 64, .radius = 683, .padded = 0, .masked = false, .values = .uniform, .oracle = true },
        .{ .batch = 1, .seq = 1101, .heads = 8, .dim = 64, .radius = 1101, .padded = 0, .masked = false, .values = .saturating, .oracle = true },
        .{ .batch = 2, .seq = 2048, .heads = 12, .dim = 64, .radius = 128, .padded = 100, .masked = true, .values = .uniform, .oracle = false },
        .{ .batch = 1, .seq = 7999, .heads = 28, .dim = 64, .radius = 7999, .padded = 0, .masked = true, .values = .uniform, .oracle = false },
    };
    var failures: usize = 0;
    for (cases, 0..) |c, case_index| {
        const width = c.heads * c.dim;
        const count = c.batch * c.seq * width;
        const host = try a.alloc(f32, 3 * count);
        defer a.free(host);
        const q = host[0..count];
        const k = host[count .. 2 * count];
        const v = host[2 * count ..];
        fill(q, @intCast(case_index + 1), c.values, 0, width);
        fill(k, @intCast(case_index + 1), c.values, 1, width);
        fill(v, @intCast(case_index + 1), c.values, 2, width);
        const mask = try a.alloc(i64, c.batch * c.seq);
        defer a.free(mask);
        for (mask, 0..) |*m, n| m.* = if (n % c.seq + c.padded * (n / c.seq + 1) >= c.seq) 0 else 1;
        var qd = try upload(&compute, q);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, k);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, v);
        defer vd.free(&compute.ctx);
        var md = try upload(&compute, mask);
        defer md.free(&compute.ctx);
        var frozen_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer frozen_out.free(&compute.ctx);
        var candidate_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer candidate_out.free(&compute.ctx);
        const mask_arg: buffer_mod.DeviceBuffer = if (c.masked) md else .{};
        // Both originals where they admit the case: the encoder kernel up to
        // 8,192 keys (null mask allowed), the local one up to 512 (mask required).
        const originals = [_]struct { f: driver_mod.CUfunction, ok: bool, dynamic: bool }{
            .{ .f = encoder, .ok = true, .dynamic = true },
            .{ .f = local, .ok = c.seq <= 512 and c.masked, .dynamic = false },
        };
        try compute.kernels.launchGeneratedWindowRows(&compute.ctx, candidate_out, qd, kd, vd, mask_arg, c.batch, c.seq, c.heads, c.dim, c.radius);
        try compute.ctx.synchronize();
        const candidate = try a.alloc(f32, count);
        defer a.free(candidate);
        try candidate_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(candidate));
        const reference = try a.alloc(f32, count);
        defer a.free(reference);
        for (originals) |o| {
            if (!o.ok) continue;
            var dst = frozen_out.ptr;
            var qp = qd.ptr;
            var kp = kd.ptr;
            var vp = vd.ptr;
            var mp = mask_arg.ptr;
            var batch: u32 = @intCast(c.batch);
            var seq: u32 = @intCast(c.seq);
            var heads: u32 = @intCast(c.heads);
            var dim: u32 = @intCast(c.dim);
            var radius: u32 = @intCast(c.radius);
            var params = [_]?*anyopaque{ @ptrCast(&dst), @ptrCast(&qp), @ptrCast(&kp), @ptrCast(&vp), @ptrCast(&mp), @ptrCast(&batch), @ptrCast(&seq), @ptrCast(&heads), @ptrCast(&dim), @ptrCast(&radius) };
            const shared: c_uint = if (o.dynamic) @intCast(@min(c.seq, c.radius *| 2 +| 1) * 4) else 0;
            try compute.ctx.makeCurrent();
            try compute.ctx.launchKernel(o.f, @intCast(c.batch * c.seq * c.heads), 1, 1, 128, 1, 1, shared, compute.ctx.stream, &params, null);
            try compute.ctx.synchronize();
            try frozen_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(reference));
            const m = compareBits(reference, candidate);
            if (m.count != 0) {
                failures += 1;
                std.debug.print("window rows case {d} ({s}): {d} of {d} words differ, first {?d}, max {d} ulp\n", .{ case_index, if (o.dynamic) "encoder" else "local", m.count, count, m.first, m.max_ulp });
            }
        }
        if (c.oracle) {
            const oracle = try a.alloc(f32, count);
            defer a.free(oracle);
            @memset(oracle, 0);
            try tile_attention.reference(attention_unmasked.window_rows, .{ .q = q, .k = k, .v = v, .out = oracle, .tq = c.seq, .tk = c.seq, .heads = c.heads, .ld_q = width, .ld_k = width, .ld_v = width, .ld_o = width, .scale = 0, .batch = c.batch, .key_mask = if (c.masked) mask else null, .window = c.radius, .head_dim = c.dim });
            var worst: f32 = 0;
            for (candidate, oracle) |x, y| worst = @max(worst, @abs(x - y));
            if (!(worst <= 2e-5)) {
                failures += 1;
                std.debug.print("window rows case {d}: max |candidate - f64| = {e}\n", .{ case_index, worst });
            }
        }
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

test "attention tiles match the F64 oracle at BERT, width-72 vision and long-sequence shapes" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major < 8) return error.SkipZigTest;
    const Case = struct { batch: usize, seq: usize, heads: usize, dim: usize, head_major: bool, padded: usize };
    const cases = [_]Case{
        .{ .batch = 8, .seq = 510, .heads = 12, .dim = 32, .head_major = false, .padded = 37 },
        .{ .batch = 4, .seq = 510, .heads = 12, .dim = 64, .head_major = true, .padded = 0 },
        .{ .batch = 2, .seq = 77, .heads = 4, .dim = 128, .head_major = false, .padded = 9 },
        .{ .batch = 1, .seq = 1100, .heads = 16, .dim = 72, .head_major = false, .padded = 0 },
        // The long schedule (`tilesLong`, 2,048 keys or more, token-major).
        .{ .batch = 1, .seq = 2304, .heads = 2, .dim = 64, .head_major = false, .padded = 0 },
        .{ .batch = 2, .seq = 2077, .heads = 2, .dim = 72, .head_major = false, .padded = 13 },
    };
    var failures: usize = 0;
    for (cases, 0..) |c, case_index| {
        const width = c.heads * c.dim;
        const count = c.batch * c.seq * width;
        const host = try a.alloc(f32, 3 * count);
        defer a.free(host);
        const q = host[0..count];
        const k = host[count .. 2 * count];
        const v = host[2 * count ..];
        fill(q, @intCast(case_index + 101), .uniform, 0, width);
        fill(k, @intCast(case_index + 101), .uniform, 1, width);
        fill(v, @intCast(case_index + 101), .uniform, 2, width);
        for (q) |*x| x.* *= 3;
        const mask = try a.alloc(i64, c.batch * c.seq);
        defer a.free(mask);
        for (mask, 0..) |*m, n| m.* = if (n % c.seq + c.padded * (n / c.seq) >= c.seq) 0 else 1;
        var qd = try upload(&compute, q);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, k);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, v);
        defer vd.free(&compute.ctx);
        var md = try upload(&compute, mask);
        defer md.free(&compute.ctx);
        var out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer out.free(&compute.ctx);
        const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(c.dim)));
        const masked = c.padded != 0;
        if (!try compute.kernels.launchAttentionTilesF16(&compute.ctx, out, qd, kd, vd, if (masked) md else .{}, c.batch, c.seq, c.heads, c.dim, c.head_major, scale)) return error.TestUnexpectedResult;
        try compute.ctx.synchronize();
        const got = try a.alloc(f32, count);
        defer a.free(got);
        try out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(got));
        const oracle = try a.alloc(f32, count);
        defer a.free(oracle);
        @memset(oracle, 0);
        const args: tile_attention.Args = .{ .q = q, .k = k, .v = v, .out = oracle, .tq = c.seq, .tk = c.seq, .heads = c.heads, .ld_q = width, .ld_k = width, .ld_v = width, .ld_o = width, .scale = scale, .batch = c.batch, .key_mask = if (masked) mask else null };
        inline for (attention_unmasked.tile_widths) |w| inline for (attention_unmasked.tile_layouts) |l| {
            if (c.dim == w and c.head_major == (l == .head_major)) try tile_attention.reference(attention_unmasked.tiles(w, l), args);
        };
        var worst: f32 = 0;
        for (got, oracle) |x, y| worst = @max(worst, @abs(x - y));
        std.debug.print("attention tiles case {d} (d{d}, {d} rows): max |gpu - f64| = {e}\n", .{ case_index, c.dim, c.seq, worst });
        if (!(worst <= 4e-3)) failures += 1;
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

// The F16 key/value long tiles (`tilesLongF16Kv`, `cp.async` staging, 128
// queries a block) against the F32 long tiles on the same inputs: K and V
// rounded to F16 by `launchF32ToF16` give the same output bits, including a
// ragged last query block and key tile. The F64 bound covers both.
test "attention F16 key/value long tiles match the F32 long tiles bit for bit" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major < 8) return error.SkipZigTest;
    if (compute.kernels.attention_tiles_long_f16kv_d64_token_major == null) return error.TestUnexpectedResult;
    const Case = struct { batch: usize, seq: usize, heads: usize };
    const cases = [_]Case{ .{ .batch = 1, .seq = 2048, .heads = 2 }, .{ .batch = 2, .seq = 2341, .heads = 3 }, .{ .batch = 1, .seq = 4100, .heads = 1 } };
    for (cases, 0..) |c, case_index| {
        const dim: usize = 64;
        const width = c.heads * dim;
        const count = c.batch * c.seq * width;
        const host = try a.alloc(f32, 3 * count);
        defer a.free(host);
        const q = host[0..count];
        const k = host[count .. 2 * count];
        const v = host[2 * count ..];
        fill(q, @intCast(case_index + 301), .uniform, 0, width);
        fill(k, @intCast(case_index + 301), .uniform, 1, width);
        fill(v, @intCast(case_index + 301), .uniform, 2, width);
        for (q) |*x| x.* *= 3;
        var qd = try upload(&compute, q);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, k);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, v);
        defer vd.free(&compute.ctx);
        var k16 = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 2);
        defer k16.free(&compute.ctx);
        var v16 = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 2);
        defer v16.free(&compute.ctx);
        var expected_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer expected_out.free(&compute.ctx);
        var got_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer got_out.free(&compute.ctx);
        const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(dim)));
        if (!try compute.kernels.launchAttentionTilesF16(&compute.ctx, expected_out, qd, kd, vd, .{}, c.batch, c.seq, c.heads, dim, false, scale)) return error.TestUnexpectedResult;
        try compute.kernels.launchF32ToF16(&compute.ctx, k16, kd, count);
        try compute.kernels.launchF32ToF16(&compute.ctx, v16, vd, count);
        if (!try compute.kernels.launchAttentionTilesLongF16Kv(&compute.ctx, got_out, qd, k16, v16, .{}, c.batch, c.seq, c.heads, dim, scale)) return error.TestUnexpectedResult;
        try compute.ctx.synchronize();
        const expected = try a.alloc(f32, count);
        defer a.free(expected);
        const got = try a.alloc(f32, count);
        defer a.free(got);
        try expected_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(expected));
        try got_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(got));
        const mismatch = compareBits(expected, got);
        const oracle = try a.alloc(f32, count);
        defer a.free(oracle);
        @memset(oracle, 0);
        try tile_attention.reference(attention_unmasked.tiles(64, .token_major), .{ .q = q, .k = k, .v = v, .out = oracle, .tq = c.seq, .tk = c.seq, .heads = c.heads, .ld_q = width, .ld_k = width, .ld_v = width, .ld_o = width, .scale = scale, .batch = c.batch });
        var worst: f32 = 0;
        for (got, oracle) |x, y| worst = @max(worst, @abs(x - y));
        std.debug.print("attention F16 key/value long tiles case {d} ({d}x{d} rows, {d} heads): {d} differing bits, max |gpu - f64| = {e}\n", .{ case_index, c.batch, c.seq, c.heads, mismatch.count, worst });
        try std.testing.expectEqual(@as(usize, 0), mismatch.count);
        try std.testing.expect(worst <= 4e-3);
    }
}

// The fused vision split (`splitRotaryQkv` on CUDA): rotated F32 Q equal to
// `splitLastDim3` then `visionRope`, K and V equal to the rotated K and the
// V plane rounded to F16; then attention over those planes equals the F32
// long tiles over the F32 planes, bit for bit.
test "CUDA fused vision split gives the split, rope and F16 rounding bits and the same attention" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major < 8) return error.SkipZigTest;
    const cb = compute.computeBackend();
    const tensorFromCt = @import("cuda_compute.zig").tensorFromCt;
    const grid_x: usize = 64;
    const rows: usize = grid_x * 33; // 2,112 patches
    const heads: usize = 3;
    const dim: usize = 64;
    const hidden = heads * dim;
    const host = try a.alloc(f32, rows * 3 * hidden);
    defer a.free(host);
    fill(host, 401, .uniform, 0, 3 * hidden);
    const positions = try a.alloc(u32, 2 * rows);
    defer a.free(positions);
    for (0..rows) |r| {
        positions[r] = @intCast(r / grid_x);
        positions[rows + r] = @intCast(r % grid_x);
    }
    const qkv = try cb.fromFloat32Shape(host, &.{ @intCast(rows), @intCast(3 * hidden) });
    defer cb.free(qkv);
    const fused = (try cb.splitRotaryQkv(qkv, rows, hidden, dim, 10000, positions)) orelse return error.TestUnexpectedResult;
    defer cb.free(fused.first);
    defer cb.free(fused.second);
    defer cb.free(fused.third);
    try std.testing.expectEqual(@import("../../backends/tensor.zig").DType.f16, tensorFromCt(fused.second).dtype);
    const split = try cb.splitLastDim3(a, qkv, rows, hidden);
    defer cb.free(split.first);
    defer cb.free(split.second);
    defer cb.free(split.third);
    const q = (try cb.visionRope(split.first, rows, dim, 10000, positions)).?;
    defer cb.free(q);
    const k = (try cb.visionRope(split.second, rows, dim, 10000, positions)).?;
    defer cb.free(k);
    const count = rows * hidden;
    var k16 = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 2);
    defer k16.free(&compute.ctx);
    var v16 = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 2);
    defer v16.free(&compute.ctx);
    try compute.kernels.launchF32ToF16(&compute.ctx, k16, tensorFromCt(k).buffer, count);
    try compute.kernels.launchF32ToF16(&compute.ctx, v16, tensorFromCt(split.third).buffer, count);
    try compute.ctx.synchronize();
    const want_q = try cb.downloadFloat32(q, a, count);
    defer a.free(want_q);
    const got_q = try cb.downloadFloat32(fused.first, a, count);
    defer a.free(got_q);
    try std.testing.expectEqual(@as(usize, 0), compareBits(want_q, got_q).count);
    const halves = try a.alloc(u16, 4 * count);
    defer a.free(halves);
    try k16.copyToHost(&compute.ctx, std.mem.sliceAsBytes(halves[0..count]));
    try tensorFromCt(fused.second).buffer.copyToHost(&compute.ctx, std.mem.sliceAsBytes(halves[count .. 2 * count]));
    try v16.copyToHost(&compute.ctx, std.mem.sliceAsBytes(halves[2 * count .. 3 * count]));
    try tensorFromCt(fused.third).buffer.copyToHost(&compute.ctx, std.mem.sliceAsBytes(halves[3 * count ..]));
    try std.testing.expectEqualSlices(u16, halves[0..count], halves[count .. 2 * count]);
    try std.testing.expectEqualSlices(u16, halves[2 * count .. 3 * count], halves[3 * count ..]);
    // Attention: F16 planes against the F32 planes (the F32 long tiles).
    const want = try cb.scaledDotProductAttentionQwen3VlVision(q, k, split.third, 1, rows, heads, dim);
    defer cb.free(want);
    const got = try cb.scaledDotProductAttentionQwen3VlVision(fused.first, fused.second, fused.third, 1, rows, heads, dim);
    defer cb.free(got);
    const want_out = try cb.downloadFloat32(want, a, count);
    defer a.free(want_out);
    const got_out = try cb.downloadFloat32(got, a, count);
    defer a.free(got_out);
    const mismatch = compareBits(want_out, got_out);
    std.debug.print("fused vision split: attention {d} differing bits of {d}\n", .{ mismatch.count, count });
    try std.testing.expectEqual(@as(usize, 0), mismatch.count);
    // Packed pages shorter than the long tiles widen K and V and still serve.
    const short = try cb.scaledDotProductAttentionQwen3VlVision(fused.first, fused.second, fused.third, 3, rows / 3, heads, dim);
    defer cb.free(short);
}

fn toBf16(x: f32) u16 {
    const bits: u32 = @bitCast(x);
    return @intCast((bits + 0x7fff + ((bits >> 16) & 1)) >> 16);
}

fn fromBf16(x: u16) f32 {
    return @bitCast(@as(u32, x) << 16);
}

// BF16 buffers through the width-72 tiles: the F64 oracle runs the F16
// tile's description on the BF16-rounded inputs; the output's BF16 store
// adds at most half a BF16 unit (|out| < 1 here).
test "attention BF16 tiles match the F64 oracle at width-64 and width-72 vision shapes" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major < 8) return error.SkipZigTest;
    const Case = struct { batch: usize, seq: usize, heads: usize, dim: usize, head_major: bool, padded: usize };
    const cases = [_]Case{
        .{ .batch = 1, .seq = 2520, .heads = 16, .dim = 72, .head_major = false, .padded = 0 },
        .{ .batch = 2, .seq = 333, .heads = 16, .dim = 72, .head_major = true, .padded = 11 },
        .{ .batch = 1, .seq = 3072, .heads = 16, .dim = 64, .head_major = false, .padded = 0 },
        // Token-major under 2,048 keys keeps the short schedules.
        .{ .batch = 1, .seq = 1500, .heads = 2, .dim = 64, .head_major = false, .padded = 0 },
        .{ .batch = 1, .seq = 2047, .heads = 2, .dim = 72, .head_major = false, .padded = 0 },
        .{ .batch = 2, .seq = 333, .heads = 16, .dim = 64, .head_major = true, .padded = 11 },
    };
    var failures: usize = 0;
    for (cases, 0..) |c, case_index| {
        const dim = c.dim;
        const width = c.heads * dim;
        const count = c.batch * c.seq * width;
        const host = try a.alloc(f32, 3 * count);
        defer a.free(host);
        const q = host[0..count];
        const k = host[count .. 2 * count];
        const v = host[2 * count ..];
        fill(q, @intCast(case_index + 201), .uniform, 0, width);
        fill(k, @intCast(case_index + 201), .uniform, 1, width);
        fill(v, @intCast(case_index + 201), .uniform, 2, width);
        for (q) |*x| x.* *= 3;
        const packed_inputs = try a.alloc(u16, 3 * count);
        defer a.free(packed_inputs);
        for (host, packed_inputs) |*x, *b| {
            b.* = toBf16(x.*);
            x.* = fromBf16(b.*);
        }
        const mask = try a.alloc(i64, c.batch * c.seq);
        defer a.free(mask);
        for (mask, 0..) |*m, n| m.* = if (n % c.seq + c.padded * (n / c.seq) >= c.seq) 0 else 1;
        var qd = try upload(&compute, packed_inputs[0..count]);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, packed_inputs[count .. 2 * count]);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, packed_inputs[2 * count ..]);
        defer vd.free(&compute.ctx);
        var md = try upload(&compute, mask);
        defer md.free(&compute.ctx);
        var out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 2);
        defer out.free(&compute.ctx);
        const scale = 1.0 / @sqrt(@as(f32, @floatFromInt(dim)));
        const masked = c.padded != 0;
        if (!try compute.kernels.launchAttentionTilesBf16(&compute.ctx, out, qd, kd, vd, if (masked) md else .{}, c.batch, c.seq, c.heads, dim, c.head_major, scale)) return error.TestUnexpectedResult;
        try compute.ctx.synchronize();
        const got = try a.alloc(u16, count);
        defer a.free(got);
        try out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(got));
        const oracle = try a.alloc(f32, count);
        defer a.free(oracle);
        @memset(oracle, 0);
        const args: tile_attention.Args = .{ .q = q, .k = k, .v = v, .out = oracle, .tq = c.seq, .tk = c.seq, .heads = c.heads, .ld_q = width, .ld_k = width, .ld_v = width, .ld_o = width, .scale = scale, .batch = c.batch, .key_mask = if (masked) mask else null };
        inline for (attention_unmasked.tile_bf16_widths) |w| inline for (attention_unmasked.tile_layouts) |l| {
            if (dim == w and c.head_major == (l == .head_major)) try tile_attention.reference(attention_unmasked.tiles(w, l), args);
        };
        var worst: f32 = 0;
        for (got, oracle) |x, y| worst = @max(worst, @abs(fromBf16(x) - y));
        std.debug.print("attention BF16 tiles case {d} (d{d}, {d} rows, {s}): max |gpu - f64| = {e}\n", .{ case_index, dim, c.seq, if (c.head_major) "head-major" else "token-major", worst });
        if (!(worst <= 6e-3)) failures += 1;
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

fn medianUs(samples: []u64) u64 {
    std.mem.sort(u64, samples, {}, std.sort.asc(u64));
    return samples[samples.len / 2];
}

// Paired kernel timing: `ANTFLY_ATTENTION_TIMING=1` under the GPU timing
// lock. Each pair alternates baseline and candidate launches and reports
// medians of 21 event-timed runs after a warm-up.
test "attention timing: frozen and generated attention kernels" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    if (!platform.env.getenvBoolDefault("ANTFLY_ATTENTION_TIMING", false)) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    var frozen = (try Frozen.load(&compute, a)) orelse return error.SkipZigTest;
    defer frozen.deinit();
    const encoder = try frozen.function("antfly_gliner_encoder_attention_f32");
    const Case = struct { batch: usize, seq: usize, heads: usize, dim: usize, masked: bool, what: enum { window, tiles } };
    const cases = [_]Case{
        .{ .batch = 1, .seq = 374, .heads = 8, .dim = 64, .masked = false, .what = .window },
        .{ .batch = 1, .seq = 1101, .heads = 8, .dim = 64, .masked = false, .what = .window },
        .{ .batch = 1, .seq = 7999, .heads = 28, .dim = 64, .masked = true, .what = .window },
        .{ .batch = 8, .seq = 510, .heads = 12, .dim = 32, .masked = true, .what = .tiles },
        .{ .batch = 8, .seq = 510, .heads = 12, .dim = 64, .masked = true, .what = .tiles },
        .{ .batch = 1, .seq = 2520, .heads = 16, .dim = 72, .masked = false, .what = .tiles },
    };
    for (cases, 0..) |c, case_index| {
        const width = c.heads * c.dim;
        const count = c.batch * c.seq * width;
        const host = try a.alloc(f32, count);
        defer a.free(host);
        fill(host, @intCast(case_index + 7), .uniform, 0, width);
        const mask = try a.alloc(i64, c.batch * c.seq);
        defer a.free(mask);
        @memset(mask, 1);
        var qd = try upload(&compute, host);
        defer qd.free(&compute.ctx);
        var md = try upload(&compute, mask);
        defer md.free(&compute.ctx);
        var out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer out.free(&compute.ctx);
        const mask_arg: buffer_mod.DeviceBuffer = if (c.masked) md else .{};
        var base: [21]u64 = undefined;
        var cand: [21]u64 = undefined;
        for (0..23) |rep| {
            for (0..2) |side| {
                const pair = try compute.ctx.beginProfileEventPair();
                if ((side == 0) == (rep % 2 == 0)) {
                    switch (c.what) {
                        .window => {
                            var dst = out.ptr;
                            var qp = qd.ptr;
                            var mp = mask_arg.ptr;
                            var batch: u32 = @intCast(c.batch);
                            var seq: u32 = @intCast(c.seq);
                            var heads: u32 = @intCast(c.heads);
                            var dim: u32 = @intCast(c.dim);
                            var radius: u32 = @intCast(c.seq);
                            var params = [_]?*anyopaque{ @ptrCast(&dst), @ptrCast(&qp), @ptrCast(&qp), @ptrCast(&qp), @ptrCast(&mp), @ptrCast(&batch), @ptrCast(&seq), @ptrCast(&heads), @ptrCast(&dim), @ptrCast(&radius) };
                            try compute.ctx.launchKernel(encoder, @intCast(c.batch * c.seq * c.heads), 1, 1, 128, 1, 1, @intCast(c.seq * 4), compute.ctx.stream, &params, null);
                        },
                        .tiles => try compute.kernels.launchAttentionF32(&compute.ctx, out, qd, qd, qd, mask_arg, .{}, c.batch, c.seq, c.heads, c.dim, false, c.masked, 0, false),
                    }
                    const us = try compute.ctx.endProfileEventPairUs(pair);
                    if (rep >= 2) base[rep - 2] = us;
                } else {
                    switch (c.what) {
                        .window => try compute.kernels.launchGeneratedWindowRows(&compute.ctx, out, qd, qd, qd, mask_arg, c.batch, c.seq, c.heads, c.dim, c.seq),
                        .tiles => _ = try compute.kernels.launchAttentionTilesF16(&compute.ctx, out, qd, qd, qd, mask_arg, c.batch, c.seq, c.heads, c.dim, false, 1.0 / @sqrt(@as(f32, @floatFromInt(c.dim)))),
                    }
                    const us = try compute.ctx.endProfileEventPairUs(pair);
                    if (rep >= 2) cand[rep - 2] = us;
                }
            }
        }
        std.debug.print("attention timing {s} {d}x{d} heads {d} d{d}: baseline {d} us, generated {d} us\n", .{ @tagName(c.what), c.batch, c.seq, c.heads, c.dim, medianUs(&base), medianUs(&cand) });
    }
}

const TileCase = struct { batch: usize, seq: usize, heads: usize, radius: usize, padded: usize, values: Values, which: enum { window32, window64, registers } };

test "attention bit identity: F16 window and register tiles match the frozen tensor-core attention" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major < 8) return error.SkipZigTest;
    var frozen = (try Frozen.load(&compute, a)) orelse return error.SkipZigTest;
    defer frozen.deinit();
    const tc32 = try frozen.function("antfly_gliner_encoder_attention_tc_f16");
    const tc64 = try frozen.function("antfly_gliner_encoder_attention_tc_f16_m64");
    const registers = frozen.function("antfly_gemma4_vision_attention_registers") catch null;
    const cases = [_]TileCase{
        .{ .batch = 1, .seq = 1, .heads = 2, .radius = 1, .padded = 0, .values = .uniform, .which = .window32 },
        .{ .batch = 2, .seq = 257, .heads = 8, .radius = 257, .padded = 0, .values = .saturating, .which = .window32 },
        .{ .batch = 1, .seq = 374, .heads = 8, .radius = 374, .padded = 0, .values = .uniform, .which = .window32 },
        .{ .batch = 2, .seq = 600, .heads = 28, .radius = 128, .padded = 33, .values = .uniform, .which = .window32 },
        .{ .batch = 1, .seq = 1101, .heads = 8, .radius = 1101, .padded = 0, .values = .ties, .which = .window32 },
        .{ .batch = 1, .seq = 2048, .heads = 12, .radius = 2048, .padded = 0, .values = .uniform, .which = .window64 },
        .{ .batch = 1, .seq = 7999, .heads = 28, .radius = 7999, .padded = 60, .values = .saturating, .which = .window64 },
        .{ .batch = 1, .seq = 512, .heads = 12, .radius = 512, .padded = 0, .values = .uniform, .which = .registers },
        .{ .batch = 4, .seq = 3136, .heads = 12, .radius = 3136, .padded = 0, .values = .saturating, .which = .registers },
        .{ .batch = 2, .seq = 777, .heads = 12, .radius = 777, .padded = 0, .values = .zeros, .which = .registers },
    };
    var failures: usize = 0;
    for (cases, 0..) |c, case_index| {
        if (c.which == .registers and (registers == null or compute.kernels.attention_register_tiles_f16_d64 == null)) continue;
        const width = c.heads * 64;
        const count = c.batch * c.seq * width;
        const host = try a.alloc(f32, 3 * count);
        defer a.free(host);
        const q = host[0..count];
        const k = host[count .. 2 * count];
        const v = host[2 * count ..];
        fill(q, @intCast(case_index + 51), c.values, 0, width);
        fill(k, @intCast(case_index + 51), c.values, 1, width);
        fill(v, @intCast(case_index + 51), c.values, 2, width);
        const mask = try a.alloc(i64, c.batch * c.seq);
        defer a.free(mask);
        for (mask, 0..) |*m, n| m.* = if (n % c.seq + c.padded * (n / c.seq + 1) >= c.seq) 0 else 1;
        var qd = try upload(&compute, q);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, k);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, v);
        defer vd.free(&compute.ctx);
        var md = try upload(&compute, mask);
        defer md.free(&compute.ctx);
        var frozen_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer frozen_out.free(&compute.ctx);
        var candidate_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer candidate_out.free(&compute.ctx);
        switch (c.which) {
            .window32, .window64 => try compute.kernels.launchWindowTilesF16(&compute.ctx, candidate_out, qd, kd, vd, md, c.batch, c.seq, c.heads, 64, c.radius),
            .registers => try compute.kernels.launchRegisterTilesF16(&compute.ctx, candidate_out, qd, kd, vd, md, c.batch, c.seq, c.heads),
        }
        var dst = frozen_out.ptr;
        var qp = qd.ptr;
        var kp = kd.ptr;
        var vp = vd.ptr;
        var mp = md.ptr;
        var batch: u32 = @intCast(c.batch);
        var seq: u32 = @intCast(c.seq);
        var heads: u32 = @intCast(c.heads);
        var dim: u32 = 64;
        var radius: u32 = @intCast(@min(c.radius, c.seq));
        var params = [_]?*anyopaque{ @ptrCast(&dst), @ptrCast(&qp), @ptrCast(&kp), @ptrCast(&vp), @ptrCast(&mp), @ptrCast(&batch), @ptrCast(&seq), @ptrCast(&heads), @ptrCast(&dim), @ptrCast(&radius) };
        const tile: usize = if (c.which == .window32) 32 else 64;
        const f = switch (c.which) {
            .window32 => tc32,
            .window64 => tc64,
            .registers => registers.?,
        };
        try compute.ctx.makeCurrent();
        try compute.ctx.launchKernel(f, @intCast(c.batch * c.heads * ((c.seq + tile - 1) / tile)), 1, 1, 256, 1, 1, 0, compute.ctx.stream, &params, null);
        try compute.ctx.synchronize();
        const reference = try a.alloc(f32, count);
        defer a.free(reference);
        const candidate = try a.alloc(f32, count);
        defer a.free(candidate);
        try frozen_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(reference));
        try candidate_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(candidate));
        const m = compareBits(reference, candidate);
        if (m.count != 0) {
            failures += 1;
            std.debug.print("F16 tiles case {d} ({s}): {d} of {d} words differ, first {?d}, max {d} ulp\n", .{ case_index, @tagName(c.which), m.count, count, m.first, m.max_ulp });
        }
        if (c.seq <= 1101 and c.values != .saturating) {
            const oracle = try a.alloc(f32, count);
            defer a.free(oracle);
            @memset(oracle, 0);
            const args: tile_attention.Args = .{ .q = q, .k = k, .v = v, .out = oracle, .tq = c.seq, .tk = c.seq, .heads = c.heads, .ld_q = width, .ld_k = width, .ld_v = width, .ld_o = width, .scale = 0, .batch = c.batch, .key_mask = mask, .window = @min(c.radius, c.seq) };
            switch (c.which) {
                .window32, .window64 => try tile_attention.reference(attention_unmasked.window_tiles_f16, args),
                .registers => try tile_attention.reference(attention_unmasked.register_tiles_f16, args),
            }
            var worst: f32 = 0;
            for (candidate, oracle) |x, y| worst = @max(worst, @abs(x - y));
            if (!(worst <= 8e-3)) {
                failures += 1;
                std.debug.print("F16 tiles case {d}: max |candidate - f64| = {e}\n", .{ case_index, worst });
            }
        }
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

const DenseCase = struct { batch: usize, seq: usize, heads: usize, dim: usize, head_major: bool, causal: bool, padded: usize, bias_mode: u32, values: Values, local_radius: ?usize = null };

test "attention bit identity: dense rows and threads match the frozen dense attention" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    var frozen = (try Frozen.load(&compute, a)) orelse return error.SkipZigTest;
    defer frozen.deinit();
    const block = try frozen.function("antfly_attention_f32_block");
    const threads = try frozen.function("antfly_attention_f32");
    const local = try frozen.function("antfly_laya_local_attention_f32");
    const cases = [_]DenseCase{
        .{ .batch = 1, .seq = 1, .heads = 1, .dim = 2, .head_major = false, .causal = false, .padded = 0, .bias_mode = 0, .values = .uniform },
        .{ .batch = 2, .seq = 3, .heads = 2, .dim = 7, .head_major = true, .causal = false, .padded = 1, .bias_mode = 0, .values = .uniform },
        .{ .batch = 2, .seq = 77, .heads = 4, .dim = 64, .head_major = false, .causal = true, .padded = 0, .bias_mode = 0, .values = .saturating },
        .{ .batch = 3, .seq = 128, .heads = 2, .dim = 32, .head_major = true, .causal = false, .padded = 9, .bias_mode = 1, .values = .uniform },
        .{ .batch = 2, .seq = 200, .heads = 3, .dim = 72, .head_major = false, .causal = false, .padded = 13, .bias_mode = 2, .values = .ties },
        .{ .batch = 8, .seq = 510, .heads = 12, .dim = 32, .head_major = false, .causal = false, .padded = 40, .bias_mode = 0, .values = .uniform },
        .{ .batch = 1, .seq = 512, .heads = 2, .dim = 128, .head_major = true, .causal = true, .padded = 0, .bias_mode = 0, .values = .zeros },
        .{ .batch = 1, .seq = 513, .heads = 8, .dim = 64, .head_major = false, .causal = false, .padded = 0, .bias_mode = 0, .values = .uniform },
        .{ .batch = 2, .seq = 700, .heads = 2, .dim = 80, .head_major = true, .causal = true, .padded = 11, .bias_mode = 2, .values = .uniform },
        .{ .batch = 1, .seq = 64, .heads = 2, .dim = 160, .head_major = false, .causal = false, .padded = 0, .bias_mode = 1, .values = .saturating },
        .{ .batch = 2, .seq = 300, .heads = 4, .dim = 64, .head_major = false, .causal = false, .padded = 20, .bias_mode = 0, .values = .uniform, .local_radius = 37 },
        .{ .batch = 2, .seq = 512, .heads = 2, .dim = 128, .head_major = false, .causal = false, .padded = 0, .bias_mode = 0, .values = .uniform, .local_radius = 0 },
    };
    var failures: usize = 0;
    for (cases, 0..) |c, case_index| {
        const width = c.heads * c.dim;
        const count = c.batch * c.seq * width;
        const host = try a.alloc(f32, 3 * count);
        defer a.free(host);
        const q = host[0..count];
        const k = host[count .. 2 * count];
        const v = host[2 * count ..];
        fill(q, @intCast(case_index + 201), c.values, 0, if (c.head_major) c.dim else width);
        fill(k, @intCast(case_index + 201), c.values, 1, if (c.head_major) c.dim else width);
        fill(v, @intCast(case_index + 201), c.values, 2, if (c.head_major) c.dim else width);
        const mask = try a.alloc(i64, c.batch * c.seq);
        defer a.free(mask);
        for (mask, 0..) |*m, n| m.* = if (n % c.seq + c.padded * (n / c.seq + 1) >= c.seq) 0 else 1;
        const bias_len: usize = switch (c.bias_mode) {
            0 => 1,
            1 => c.heads * c.seq * c.seq,
            else => c.batch * c.heads * c.seq * c.seq,
        };
        const bias = try a.alloc(f32, bias_len);
        defer a.free(bias);
        fill(bias, @intCast(case_index + 301), .uniform, 2, 1);
        var qd = try upload(&compute, q);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, k);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, v);
        defer vd.free(&compute.ctx);
        var md = try upload(&compute, mask);
        defer md.free(&compute.ctx);
        var bd = try upload(&compute, bias);
        defer bd.free(&compute.ctx);
        var frozen_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer frozen_out.free(&compute.ctx);
        var candidate_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer candidate_out.free(&compute.ctx);
        const has_mask = c.padded != 0 or c.local_radius != null;
        var dst = frozen_out.ptr;
        var qp = qd.ptr;
        var kp = kd.ptr;
        var vp = vd.ptr;
        var mp = md.ptr;
        var bp = if (c.bias_mode != 0) bd.ptr else 0;
        var batch: u32 = @intCast(c.batch);
        var seq: u32 = @intCast(c.seq);
        var heads: u32 = @intCast(c.heads);
        var dim: u32 = @intCast(c.dim);
        var causal: u32 = @intFromBool(c.causal);
        var has_mask_u32: u32 = @intFromBool(has_mask);
        var bias_mode = c.bias_mode;
        var head_major: u32 = @intFromBool(c.head_major);
        try compute.ctx.makeCurrent();
        if (c.local_radius) |r| {
            var radius: u32 = @intCast(r);
            var params = [_]?*anyopaque{ @ptrCast(&dst), @ptrCast(&qp), @ptrCast(&kp), @ptrCast(&vp), @ptrCast(&mp), @ptrCast(&batch), @ptrCast(&seq), @ptrCast(&heads), @ptrCast(&dim), @ptrCast(&radius) };
            try compute.ctx.launchKernel(local, @intCast(c.batch * c.seq * c.heads), 1, 1, 128, 1, 1, 0, compute.ctx.stream, &params, null);
            try compute.kernels.launchLayaLocalAttentionF32(&compute.ctx, candidate_out, qd, kd, vd, md, c.batch, c.seq, c.heads, c.dim, r);
        } else {
            var params = [_]?*anyopaque{ @ptrCast(&dst), @ptrCast(&qp), @ptrCast(&kp), @ptrCast(&vp), @ptrCast(&mp), @ptrCast(&bp), @ptrCast(&batch), @ptrCast(&seq), @ptrCast(&heads), @ptrCast(&dim), @ptrCast(&causal), @ptrCast(&has_mask_u32), @ptrCast(&bias_mode), @ptrCast(&head_major) };
            if (c.seq <= 512 and c.dim <= 128)
                try compute.ctx.launchKernel(block, @intCast(c.batch * c.seq * c.heads), 1, 1, 128, 1, 1, 0, compute.ctx.stream, &params, null)
            else
                try compute.ctx.launchKernel(threads, @intCast((count + 255) / 256), 1, 1, 256, 1, 1, 0, compute.ctx.stream, &params, null);
            try compute.kernels.launchAttentionF32(&compute.ctx, candidate_out, qd, kd, vd, md, if (c.bias_mode != 0) bd else .{}, c.batch, c.seq, c.heads, c.dim, c.causal, has_mask, c.bias_mode, c.head_major);
        }
        try compute.ctx.synchronize();
        const reference = try a.alloc(f32, count);
        defer a.free(reference);
        const candidate = try a.alloc(f32, count);
        defer a.free(candidate);
        try frozen_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(reference));
        try candidate_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(candidate));
        const m = compareBits(reference, candidate);
        if (m.count != 0) {
            failures += 1;
            std.debug.print("dense case {d}: {d} of {d} words differ, first {?d}, max {d} ulp\n", .{ case_index, m.count, count, m.first, m.max_ulp });
        }
        if (c.values != .saturating and c.seq <= 700) {
            const oracle = try a.alloc(f32, count);
            defer a.free(oracle);
            @memset(oracle, 0);
            const desc = comptime attention_unmasked.dense_threads;
            const args: tile_attention.Args = .{ .q = q, .k = k, .v = v, .out = oracle, .tq = c.seq, .tk = c.seq, .heads = c.heads, .ld_q = width, .ld_k = width, .ld_v = width, .ld_o = width, .scale = 0, .causal = c.causal, .batch = c.batch, .key_mask = if (has_mask) mask else null, .bias = if (c.bias_mode != 0) bias else null, .bias_strides = .{ if (c.bias_mode == 2) c.heads * c.seq * c.seq else 0, c.seq * c.seq, c.seq, 1 }, .bias_present = c.bias_mode != 0, .head_dim = c.dim, .window = c.local_radius orelse std.math.maxInt(u32) };
            const windowed = comptime blk: {
                var d = desc;
                d.mask.window = true;
                break :blk d;
            };
            if (c.head_major) try tile_attention.reference(windowed.withLayout(.head_major, .rows), args) else try tile_attention.reference(windowed, args);
            var worst: f32 = 0;
            for (candidate, oracle) |x, y| worst = @max(worst, @abs(x - y));
            if (!(worst <= 2e-5)) {
                failures += 1;
                std.debug.print("dense case {d}: max |candidate - f64| = {e}\n", .{ case_index, worst });
            }
        }
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

test "attention bit identity: exact encoder rows, query tiles and region rows match the frozen kernels" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    var frozen = (try Frozen.load(&compute, a)) orelse return error.SkipZigTest;
    defer frozen.deinit();
    var failures: usize = 0;
    // Exact encoder rows: [batch, heads, 256, 64].
    const exact = [_]struct { name: [:0]const u8, threads: u32, queries: usize }{
        .{ .name = "antfly_attention_f32_bert_prefill_s256_hd64", .threads = 256, .queries = 1 },
        .{ .name = "antfly_attention_f32_bert_prefill_s256_hd64_q8", .threads = 256, .queries = 8 },
        .{ .name = "antfly_attention_f32_bert_prefill_s256_hd64_q16", .threads = 512, .queries = 16 },
    };
    for ([_][2]usize{ .{ 1, 12 }, .{ 5, 16 } }, 0..) |shape, shape_index| {
        const batch = shape[0];
        const heads = shape[1];
        const count = batch * heads * 256 * 64;
        const host = try a.alloc(f32, 3 * count);
        defer a.free(host);
        for (0..3) |operand| fill(host[operand * count .. (operand + 1) * count], @intCast(shape_index + 401), if (shape_index == 0) .uniform else .saturating, operand, 64);
        var qd = try upload(&compute, host[0..count]);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, host[count .. 2 * count]);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, host[2 * count ..]);
        defer vd.free(&compute.ctx);
        var frozen_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer frozen_out.free(&compute.ctx);
        var candidate_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer candidate_out.free(&compute.ctx);
        for (exact) |e| {
            var dst = frozen_out.ptr;
            var qp = qd.ptr;
            var kp = kd.ptr;
            var vp = vd.ptr;
            var nul: driver_mod.CUdeviceptr = 0;
            var b32: u32 = @intCast(batch);
            var s32: u32 = 256;
            var h32: u32 = @intCast(heads);
            var d32: u32 = 64;
            var zero: u32 = 0;
            var one: u32 = 1;
            var params = [_]?*anyopaque{ @ptrCast(&dst), @ptrCast(&qp), @ptrCast(&kp), @ptrCast(&vp), @ptrCast(&nul), @ptrCast(&nul), @ptrCast(&b32), @ptrCast(&s32), @ptrCast(&h32), @ptrCast(&d32), @ptrCast(&zero), @ptrCast(&zero), @ptrCast(&zero), @ptrCast(&one) };
            const blocks: usize = if (e.queries == 1) batch * 256 * heads else batch * heads * 256 / e.queries;
            try compute.ctx.makeCurrent();
            try compute.ctx.launchKernel(try frozen.function(e.name), @intCast(blocks), 1, 1, e.threads, 1, 1, 0, compute.ctx.stream, &params, null);
            switch (e.queries) {
                1 => try compute.kernels.launchExactAttention(attention_unmasked.exact_rows, compute.kernels.attention_exact_rows_f32_d64, &compute.ctx, candidate_out, qd, kd, vd, batch, heads),
                8 => try compute.kernels.launchExactAttention(comptime attention_unmasked.exactQueryTile(8), compute.kernels.attention_exact_query_tile8_f32_d64, &compute.ctx, candidate_out, qd, kd, vd, batch, heads),
                else => try compute.kernels.launchExactAttention(comptime attention_unmasked.exactQueryTile(16), compute.kernels.attention_exact_query_tile16_f32_d64, &compute.ctx, candidate_out, qd, kd, vd, batch, heads),
            }
            try compute.ctx.synchronize();
            const reference = try a.alloc(f32, count);
            defer a.free(reference);
            const candidate = try a.alloc(f32, count);
            defer a.free(candidate);
            try frozen_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(reference));
            try candidate_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(candidate));
            const m = compareBits(reference, candidate);
            if (m.count != 0) {
                failures += 1;
                std.debug.print("exact {s} shape {d}: {d} of {d} words differ, first {?d}, max {d} ulp\n", .{ e.name, shape_index, m.count, count, m.first, m.max_ulp });
            }
        }
    }
    // Region rows: [batch_heads, rows, width], keys as rows or columns, optional bias.
    const region = [_]struct { batch_heads: usize, heads: usize, queries: usize, keys: usize, dim: usize, columns: bool, bias: bool }{
        .{ .batch_heads = 12, .heads = 12, .queries = 50, .keys = 50, .dim = 64, .columns = false, .bias = false },
        .{ .batch_heads = 8, .heads = 4, .queries = 17, .keys = 300, .dim = 40, .columns = true, .bias = true },
        .{ .batch_heads = 3, .heads = 3, .queries = 128, .keys = 1024, .dim = 256, .columns = false, .bias = true },
        .{ .batch_heads = 2, .heads = 1, .queries = 9, .keys = 33, .dim = 7, .columns = true, .bias = false },
    };
    for (region, 0..) |c, case_index| {
        const qn = c.batch_heads * c.queries * c.dim;
        const kn = c.batch_heads * c.keys * c.dim;
        const bn = c.batch_heads * c.queries * c.keys;
        const host = try a.alloc(f32, qn + 2 * kn + bn);
        defer a.free(host);
        fill(host, @intCast(case_index + 501), .uniform, 0, c.dim);
        var qd = try upload(&compute, host[0..qn]);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, host[qn .. qn + kn]);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, host[qn + kn .. qn + 2 * kn]);
        defer vd.free(&compute.ctx);
        var bd = try upload(&compute, host[qn + 2 * kn ..]);
        defer bd.free(&compute.ctx);
        var frozen_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, qn * 4);
        defer frozen_out.free(&compute.ctx);
        var candidate_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, qn * 4);
        defer candidate_out.free(&compute.ctx);
        const strides = [4]u32{ @intCast(c.heads * c.queries * c.keys), @intCast(c.queries * c.keys), @intCast(c.keys), 1 };
        var dst = frozen_out.ptr;
        var qp = qd.ptr;
        var kp = kd.ptr;
        var vp = vd.ptr;
        var bp: driver_mod.CUdeviceptr = if (c.bias) bd.ptr else 0;
        var rows: u32 = @intCast(c.queries);
        var keys: u32 = @intCast(c.keys);
        var heads: u32 = @intCast(c.heads);
        var dim: u32 = @intCast(c.dim);
        var scale: f32 = 1.0 / @sqrt(@as(f32, @floatFromInt(c.dim)));
        var last: u32 = @intFromBool(!c.columns);
        var s0 = strides[0];
        var s1 = strides[1];
        var s2 = strides[2];
        var s3 = strides[3];
        var params = [_]?*anyopaque{ @ptrCast(&dst), @ptrCast(&qp), @ptrCast(&kp), @ptrCast(&vp), @ptrCast(&bp), @ptrCast(&rows), @ptrCast(&keys), @ptrCast(&heads), @ptrCast(&dim), @ptrCast(&scale), @ptrCast(&last), @ptrCast(&s0), @ptrCast(&s1), @ptrCast(&s2), @ptrCast(&s3) };
        try compute.ctx.makeCurrent();
        try compute.ctx.launchKernel(try frozen.function("antfly_head_major_attention_f32"), @intCast(c.batch_heads * c.queries), 1, 1, 128, 1, 1, @intCast(4 * c.keys), compute.ctx.stream, &params, null);
        try compute.kernels.launchGeneratedRegionRows(&compute.ctx, candidate_out, qd, kd, vd, if (c.bias) bd else .{}, c.batch_heads, c.heads, c.queries, c.keys, c.dim, scale, !c.columns, .{ strides[0], strides[1], strides[2], strides[3] });
        try compute.ctx.synchronize();
        const reference = try a.alloc(f32, qn);
        defer a.free(reference);
        const candidate = try a.alloc(f32, qn);
        defer a.free(candidate);
        try frozen_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(reference));
        try candidate_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(candidate));
        const m = compareBits(reference, candidate);
        if (m.count != 0) {
            failures += 1;
            std.debug.print("region case {d}: {d} of {d} words differ, first {?d}, max {d} ulp\n", .{ case_index, m.count, qn, m.first, m.max_ulp });
        }
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

test "attention bit identity: score softmax matches the frozen row softmax" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    var frozen = (try Frozen.load(&compute, a)) orelse return error.SkipZigTest;
    defer frozen.deinit();
    const function = try frozen.function("antfly_attention_softmax_training_f32");
    var failures: usize = 0;
    const cases = [_]struct { rows: usize, width: usize, schedule: @import("kernels.zig").KernelModule.WideSoftmaxSchedule }{
        .{ .rows = 2 * 1100 + 37, .width = 1100, .schedule = .warp_32 },
        .{ .rows = 4096, .width = 4096, .schedule = .warp_32 },
        .{ .rows = 3 * 2500, .width = 2500, .schedule = .register_block_1024 },
        .{ .rows = 1025 + 5, .width = 1025, .schedule = .register_block_1024 },
    };
    for (cases, 0..) |c, case_index| {
        const count = c.rows * c.width;
        const host = try a.alloc(f32, count);
        defer a.free(host);
        fill(host, @intCast(case_index + 601), .saturating, 0, c.width);
        var input = try upload(&compute, host);
        defer input.free(&compute.ctx);
        var frozen_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer frozen_out.free(&compute.ctx);
        var candidate_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer candidate_out.free(&compute.ctx);
        // The original launcher's chunking: groups of `width` rows as heads.
        var first: usize = 0;
        while (first < c.rows) {
            const groups = (c.rows - first) / c.width;
            const live = if (groups == 0) c.rows - first else groups * c.width;
            var out_ptr = frozen_out.ptr + first * c.width * 4;
            var in_ptr = input.ptr + first * c.width * 4;
            var nul: driver_mod.CUdeviceptr = 0;
            var one: u32 = 1;
            var seq: u32 = @intCast(c.width);
            var heads: u32 = @intCast(@max(groups, 1));
            var radius: u32 = 0;
            var params = [_]?*anyopaque{ @ptrCast(&out_ptr), @ptrCast(&in_ptr), @ptrCast(&nul), @ptrCast(&one), @ptrCast(&seq), @ptrCast(&heads), @ptrCast(&radius) };
            try compute.ctx.makeCurrent();
            try compute.ctx.launchKernel(function, @intCast(if (groups == 0) live else c.width), heads, 1, if (c.schedule == .warp_32) 32 else 1024, 1, 1, 0, compute.ctx.stream, &params, null);
            first += live;
        }
        _ = try compute.kernels.launchRowSoftmaxF32WithWideSchedule(&compute.ctx, candidate_out, input, c.rows, c.width, c.schedule);
        try compute.ctx.synchronize();
        const reference = try a.alloc(f32, count);
        defer a.free(reference);
        const candidate = try a.alloc(f32, count);
        defer a.free(candidate);
        try frozen_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(reference));
        try candidate_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(candidate));
        const m = compareBits(reference, candidate);
        if (m.count != 0) {
            failures += 1;
            std.debug.print("score softmax case {d}: {d} of {d} words differ, first {?d}, max {d} ulp\n", .{ case_index, m.count, count, m.first, m.max_ulp });
        }
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

test "attention bit identity: flash rows match the frozen width-64 flash attention" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major < 8) return error.SkipZigTest;
    var frozen = (try Frozen.load(&compute, a)) orelse return error.SkipZigTest;
    defer frozen.deinit();
    var failures: usize = 0;
    for ([_][3]usize{ .{ 1, 1500, 20 }, .{ 2, 333, 6 }, .{ 1, 64, 16 }, .{ 3, 1, 4 } }, 0..) |shape, case_index| {
        const batch = shape[0];
        const seq = shape[1];
        const heads = shape[2];
        const count = batch * seq * heads * 64;
        const host = try a.alloc(f32, 3 * count);
        defer a.free(host);
        for (0..3) |operand| fill(host[operand * count .. (operand + 1) * count], @intCast(case_index + 701), if (case_index == 1) .saturating else .uniform, operand, heads * 64);
        var qd = try upload(&compute, host[0..count]);
        defer qd.free(&compute.ctx);
        var kd = try upload(&compute, host[count .. 2 * count]);
        defer kd.free(&compute.ctx);
        var vd = try upload(&compute, host[2 * count ..]);
        defer vd.free(&compute.ctx);
        var frozen_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer frozen_out.free(&compute.ctx);
        var candidate_out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, count * 4);
        defer candidate_out.free(&compute.ctx);
        for ([_]u32{ 4, 8 }) |warps| {
            var dst = frozen_out.ptr;
            var qp = qd.ptr;
            var kp = kd.ptr;
            var vp = vd.ptr;
            var s32: u32 = @intCast(seq);
            var h32: u32 = @intCast(heads);
            var scale: f32 = 0.125;
            var params = [_]?*anyopaque{ @ptrCast(&dst), @ptrCast(&qp), @ptrCast(&kp), @ptrCast(&vp), @ptrCast(&s32), @ptrCast(&h32), @ptrCast(&scale) };
            const rows = 16 * warps;
            try compute.ctx.makeCurrent();
            try compute.ctx.launchKernel(try frozen.function(if (warps == 4) "antfly_flash_attention_unmasked_f16_hd64_w4" else "antfly_flash_attention_unmasked_f16_hd64_w8"), @intCast(batch * heads * ((seq + rows - 1) / rows)), 1, 1, 32 * warps, 1, 1, 0, compute.ctx.stream, &params, null);
            if (warps == 4)
                try compute.kernels.launchFlashRows(comptime attention_unmasked.flashRows(4), compute.kernels.attention_flash_rows_f16_d64_w4, &compute.ctx, candidate_out, qd, kd, vd, batch, seq, heads)
            else
                try compute.kernels.launchFlashRows(comptime attention_unmasked.flashRows(8), compute.kernels.attention_flash_rows_f16_d64_w8, &compute.ctx, candidate_out, qd, kd, vd, batch, seq, heads);
            try compute.ctx.synchronize();
            const reference = try a.alloc(f32, count);
            defer a.free(reference);
            const candidate = try a.alloc(f32, count);
            defer a.free(candidate);
            try frozen_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(reference));
            try candidate_out.copyToHost(&compute.ctx, std.mem.sliceAsBytes(candidate));
            const m = compareBits(reference, candidate);
            if (m.count != 0) {
                failures += 1;
                std.debug.print("flash rows w{d} case {d}: {d} of {d} words differ, first {?d}, max {d} ulp\n", .{ warps, case_index, m.count, count, m.first, m.max_ulp });
            }
        }
    }
    try std.testing.expectEqual(@as(usize, 0), failures);
}

const TimedCase = enum { window_tiles32, window_tiles64, register_tiles, dense_rows, dense_threads, exact_q16, exact_q8, region_rows, score_softmax32, score_softmax1024, flash_w4, flash_w8, tiles_bert_d32, tiles_bert_d64, tiles_vision_d72 };

fn frozenLaunch(compute: *CudaCompute, f: driver_mod.CUfunction, blocks: usize, threads: u32, shared: u32, params: []?*anyopaque) !void {
    try compute.ctx.makeCurrent();
    try compute.ctx.launchKernel(f, @intCast(blocks), 1, 1, threads, 1, 1, shared, compute.ctx.stream, params.ptr, null);
}

// Paired timing of every migrated family against its frozen original
// (ANTFLY_ATTENTION_TIMING=1, under the GPU timing lock), medians of 21
// alternated event-timed launches after two warm-ups.
test "attention timing: migrated families against their frozen originals" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    if (!platform.env.getenvBoolDefault("ANTFLY_ATTENTION_TIMING", false)) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("testing/device.zig").unavailable(err);
    defer compute.deinit();
    var frozen = (try Frozen.load(&compute, a)) orelse return error.SkipZigTest;
    defer frozen.deinit();
    const elems: usize = 8 * 3136 * 12 * 64;
    const host = try a.alloc(f32, elems);
    defer a.free(host);
    fill(host, 9, .uniform, 0, 64);
    var buf = try upload(&compute, host);
    defer buf.free(&compute.ctx);
    var out = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, elems * 4);
    defer out.free(&compute.ctx);
    const ones = try a.alloc(i64, 8 * 4096);
    defer a.free(ones);
    @memset(ones, 1);
    var mask = try upload(&compute, ones);
    defer mask.free(&compute.ctx);
    const k = &compute.kernels;
    const ctx = &compute.ctx;
    inline for (@typeInfo(TimedCase).@"enum".field_names) |case_name| {
        const case = @field(TimedCase, case_name);
        var base: [21]u64 = undefined;
        var cand: [21]u64 = undefined;
        for (0..23) |rep| for (0..2) |side| {
            const baseline_side = (side == 0) == (rep % 2 == 0);
            const pair = try ctx.beginProfileEventPair();
            var o = out.ptr;
            var p = buf.ptr;
            var mp = mask.ptr;
            var nul: driver_mod.CUdeviceptr = 0;
            var zero: u32 = 0;
            var one: u32 = 1;
            switch (case) {
                .window_tiles32, .window_tiles64, .register_tiles => {
                    const seq: usize = if (case == .window_tiles32) 1101 else if (case == .window_tiles64) 4096 else 3136;
                    const heads: usize = if (case == .register_tiles) 12 else 16;
                    const batch: usize = if (case == .register_tiles) 4 else 1;
                    if (baseline_side) {
                        var b32: u32 = @intCast(batch);
                        var s32: u32 = @intCast(seq);
                        var h32: u32 = @intCast(heads);
                        var d32: u32 = 64;
                        var r32: u32 = @intCast(seq);
                        var params = [_]?*anyopaque{ @ptrCast(&o), @ptrCast(&p), @ptrCast(&p), @ptrCast(&p), @ptrCast(&mp), @ptrCast(&b32), @ptrCast(&s32), @ptrCast(&h32), @ptrCast(&d32), @ptrCast(&r32) };
                        const tile: usize = if (case == .window_tiles32) 32 else 64;
                        const name = switch (case) {
                            .window_tiles32 => "antfly_gliner_encoder_attention_tc_f16",
                            .window_tiles64 => "antfly_gliner_encoder_attention_tc_f16_m64",
                            else => "antfly_gemma4_vision_attention_registers",
                        };
                        try frozenLaunch(&compute, try frozen.function(name), batch * heads * ((seq + tile - 1) / tile), 256, 0, &params);
                    } else if (case == .register_tiles) {
                        try k.launchRegisterTilesF16(ctx, out, buf, buf, buf, mask, batch, seq, heads);
                    } else {
                        try k.launchWindowTilesF16(ctx, out, buf, buf, buf, mask, batch, seq, heads, 64, seq);
                    }
                },
                .dense_rows, .dense_threads => {
                    const seq: usize = if (case == .dense_rows) 510 else 1100;
                    const batch: usize = if (case == .dense_rows) 8 else 1;
                    if (baseline_side) {
                        var b32: u32 = @intCast(batch);
                        var s32: u32 = @intCast(seq);
                        var h32: u32 = 12;
                        var d32: u32 = 64;
                        var params = [_]?*anyopaque{ @ptrCast(&o), @ptrCast(&p), @ptrCast(&p), @ptrCast(&p), @ptrCast(&mp), @ptrCast(&nul), @ptrCast(&b32), @ptrCast(&s32), @ptrCast(&h32), @ptrCast(&d32), @ptrCast(&zero), @ptrCast(&one), @ptrCast(&zero), @ptrCast(&zero) };
                        if (case == .dense_rows)
                            try frozenLaunch(&compute, try frozen.function("antfly_attention_f32_block"), batch * seq * 12, 128, 0, &params)
                        else
                            try frozenLaunch(&compute, try frozen.function("antfly_attention_f32"), (batch * seq * 12 * 64 + 255) / 256, 256, 0, &params);
                    } else try k.launchAttentionF32(ctx, out, buf, buf, buf, mask, .{}, batch, seq, 12, 64, false, true, 0, false);
                },
                .exact_q16, .exact_q8 => {
                    if (baseline_side) {
                        var b32: u32 = 16;
                        var s32: u32 = 256;
                        var h32: u32 = 12;
                        var d32: u32 = 64;
                        var params = [_]?*anyopaque{ @ptrCast(&o), @ptrCast(&p), @ptrCast(&p), @ptrCast(&p), @ptrCast(&nul), @ptrCast(&nul), @ptrCast(&b32), @ptrCast(&s32), @ptrCast(&h32), @ptrCast(&d32), @ptrCast(&zero), @ptrCast(&zero), @ptrCast(&zero), @ptrCast(&one) };
                        if (case == .exact_q16)
                            try frozenLaunch(&compute, try frozen.function("antfly_attention_f32_bert_prefill_s256_hd64_q16"), 16 * 12 * 16, 512, 0, &params)
                        else
                            try frozenLaunch(&compute, try frozen.function("antfly_attention_f32_bert_prefill_s256_hd64_q8"), 16 * 12 * 32, 256, 0, &params);
                    } else if (case == .exact_q16)
                        try k.launchExactAttention(comptime attention_unmasked.exactQueryTile(16), k.attention_exact_query_tile16_f32_d64, ctx, out, buf, buf, buf, 16, 12)
                    else
                        try k.launchExactAttention(comptime attention_unmasked.exactQueryTile(8), k.attention_exact_query_tile8_f32_d64, ctx, out, buf, buf, buf, 16, 12);
                },
                .region_rows => {
                    if (baseline_side) {
                        var rows: u32 = 300;
                        var keys: u32 = 300;
                        var heads: u32 = 12;
                        var dim: u32 = 64;
                        var scale: f32 = 0.125;
                        var params = [_]?*anyopaque{ @ptrCast(&o), @ptrCast(&p), @ptrCast(&p), @ptrCast(&p), @ptrCast(&nul), @ptrCast(&rows), @ptrCast(&keys), @ptrCast(&heads), @ptrCast(&dim), @ptrCast(&scale), @ptrCast(&one), @ptrCast(&zero), @ptrCast(&zero), @ptrCast(&zero), @ptrCast(&zero) };
                        try frozenLaunch(&compute, try frozen.function("antfly_head_major_attention_f32"), 24 * 300, 128, 4 * 300, &params);
                    } else try k.launchGeneratedRegionRows(ctx, out, buf, buf, buf, .{}, 24, 12, 300, 300, 64, 0.125, true, .{ 0, 0, 0, 0 });
                },
                .score_softmax32, .score_softmax1024 => {
                    const width: usize = if (case == .score_softmax32) 4096 else 2520;
                    // Fewer rows than the width: the original launcher's
                    // single chunk (grid rows x 1).
                    const rows: usize = 1024;
                    if (baseline_side) {
                        var b32: u32 = 1;
                        var s32: u32 = @intCast(width);
                        var h32: u32 = 1;
                        var params = [_]?*anyopaque{ @ptrCast(&o), @ptrCast(&p), @ptrCast(&nul), @ptrCast(&b32), @ptrCast(&s32), @ptrCast(&h32), @ptrCast(&zero) };
                        try ctx.makeCurrent();
                        try ctx.launchKernel(try frozen.function("antfly_attention_softmax_training_f32"), @intCast(rows), 1, 1, if (case == .score_softmax32) 32 else 1024, 1, 1, 0, ctx.stream, &params, null);
                    } else _ = try k.launchRowSoftmaxF32WithWideSchedule(ctx, out, buf, rows, width, if (case == .score_softmax32) .warp_32 else .register_block_1024);
                },
                .flash_w4, .flash_w8 => {
                    const warps: u32 = if (case == .flash_w4) 4 else 8;
                    if (baseline_side) {
                        var s32: u32 = 1500;
                        var h32: u32 = 20;
                        var scale: f32 = 0.125;
                        var params = [_]?*anyopaque{ @ptrCast(&o), @ptrCast(&p), @ptrCast(&p), @ptrCast(&p), @ptrCast(&s32), @ptrCast(&h32), @ptrCast(&scale) };
                        try frozenLaunch(&compute, try frozen.function(if (warps == 4) "antfly_flash_attention_unmasked_f16_hd64_w4" else "antfly_flash_attention_unmasked_f16_hd64_w8"), 20 * ((1500 + 16 * warps - 1) / (16 * warps)), 32 * warps, 0, &params);
                    } else if (warps == 4)
                        try k.launchFlashRows(comptime attention_unmasked.flashRows(4), k.attention_flash_rows_f16_d64_w4, ctx, out, buf, buf, buf, 1, 1500, 20)
                    else
                        try k.launchFlashRows(comptime attention_unmasked.flashRows(8), k.attention_flash_rows_f16_d64_w8, ctx, out, buf, buf, buf, 1, 1500, 20);
                },
                .tiles_bert_d32, .tiles_bert_d64, .tiles_vision_d72 => {
                    const dim: usize = if (case == .tiles_bert_d32) 32 else if (case == .tiles_bert_d64) 64 else 72;
                    const seq: usize = if (case == .tiles_vision_d72) 2520 else 510;
                    const batch: usize = if (case == .tiles_vision_d72) 1 else 8;
                    const heads: usize = if (case == .tiles_vision_d72) 16 else 12;
                    const masked = case != .tiles_vision_d72;
                    if (baseline_side) {
                        if (case == .tiles_vision_d72) {
                            // The F16 window tiles at width 64 as a tensor-core reference point.
                            try k.launchWindowTilesF16(ctx, out, buf, buf, buf, mask, batch, seq, heads, 64, seq);
                        } else try k.launchAttentionF32(ctx, out, buf, buf, buf, mask, .{}, batch, seq, heads, dim, false, masked, 0, false);
                    } else _ = try k.launchAttentionTilesF16(ctx, out, buf, buf, buf, if (masked) mask else .{}, batch, seq, heads, dim, false, 1.0 / @sqrt(@as(f32, @floatFromInt(dim))));
                },
            }
            const us = try ctx.endProfileEventPairUs(pair);
            if (rep >= 2) {
                if (baseline_side) base[rep - 2] = us else cand[rep - 2] = us;
            }
        };
        std.debug.print("attention timing {s}: frozen {d} us, generated {d} us\n", .{ case_name, medianUs(&base), medianUs(&cand) });
    }
}
