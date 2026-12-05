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

//! Opt-in source arithmetic for DiffusionGemma on an Apple GPU.
//! A synchronous invocation scopes its provider to one thread. It takes only
//! numerical operands and shapes, and has no access to reference tensors.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;

const Matrix = *const fn ([*]const f32, [*]const f32, [*]f32, usize, usize, usize) callconv(.c) c_int;
const DeviceRms = *const fn (*anyopaque, ?*anyopaque, *anyopaque, usize, usize, f32) callconv(.c) c_int;
const DeviceMatrix = *const fn (*anyopaque, *anyopaque, *anyopaque, usize, usize, usize) callconv(.c) c_int;
const Vector = *const fn ([*]const f32, [*]const f32, [*]f32, usize, usize) callconv(.c) c_int;
const Bmm = *const fn ([*]const f32, [*]const f32, [*]f32, usize, usize, usize, usize, usize, bool) callconv(.c) c_int;
const Probabilities = *const fn ([*]const f32, [*]f32, usize, usize, usize) callconv(.c) c_int;

pub fn configuredPath() ?[]const u8 {
    if (comptime !@import("build_options").enable_metal) return null;
    const path = @import("antfly_platform").env.getenv("ANTFLY_DIFFUSIONGEMMA_MPS_REFERENCE") orelse return null;
    return if (path.len > 0) path else null;
}

/// Additional peak workspace for the largest BF16 weight bank conversion
/// and canvas output packing, plus the FP32 ranked expert contributions.
pub fn reserveWorkspace(estimate: *@import("../runtime/tier/memory.zig").Estimate, width: usize, vocab: usize, ranks: usize) void {
    const rows = @max(estimate.prompt_tokens, @import("../pipelines/block_diffusion.zig").canvas_length);
    estimate.scratch_bytes +|= 2 *| (width *| vocab +| rows *| width +| rows *| vocab);
    estimate.host_metadata_bytes +|= rows *| width *| ranks *| @sizeOf(f32);
}

pub const Provider = struct {
    allocator: std.mem.Allocator,
    lib: std.DynLib,
    matrix: Matrix,
    vector: Vector,
    bmm: Bmm,
    probabilities: Probabilities,
    device_matrix: ?DeviceMatrix,
    device_rms: ?DeviceRms,
    norms_direct: usize = 0,
    norms_staged: usize = 0,
    resident_calls: usize = 0,
    staged_calls: usize = 0,
    pub fn open(allocator: std.mem.Allocator, path: []const u8) !Provider {
        var lib = try std.DynLib.open(path);
        errdefer lib.close();
        return .{
            .allocator = allocator,
            .lib = lib,
            .device_rms = lib.lookup(DeviceRms, "antfly_reference_device_rms"),
            .device_matrix = lib.lookup(DeviceMatrix, "antfly_reference_device_bf16_matrix"),
            .matrix = lib.lookup(Matrix, "antfly_reference_bf16_matrix") orelse return error.InvalidReferenceProvider,
            .vector = lib.lookup(Vector, "antfly_reference_bf16_vector") orelse return error.InvalidReferenceProvider,
            .bmm = lib.lookup(Bmm, "antfly_reference_bf16_bmm") orelse return error.InvalidReferenceProvider,
            .probabilities = lib.lookup(Probabilities, "antfly_reference_softmax") orelse return error.InvalidReferenceProvider,
        };
    }
    pub fn activate(self: *Provider) !void {
        if (session != null) return error.ReferenceProviderAlreadyActive;
        session = self;
    }
    pub fn close(self: *Provider) void {
        if (session == self) {
            session = null;
            std.debug.print("reference linear resident={d} staged={d} RMS resident={d} staged={d}\n", .{ self.resident_calls, self.staged_calls, self.norms_direct, self.norms_staged });
        }
        self.lib.close();
    }
};

threadlocal var session: ?*Provider = null;
pub inline fn active() bool {
    return @import("build_options").enable_metal and @import("builtin").os.tag == .macos and session != null;
}

pub fn linear(cb: *const ops.ComputeBackend, input: CT, weight: CT, rows: usize, width: usize, columns: usize) !CT {
    if (!active()) return cb.linearNoBias(input, weight, rows, width, columns);
    if (session.?.device_matrix) |device_matrix| {
        if (try deviceMatrix(cb, input, weight, rows, width, columns, device_matrix)) |output| {
            session.?.resident_calls += 1;
            return output;
        }
    }
    session.?.staged_calls += 1;
    const a = session.?.allocator;
    const x = try cb.toFloat32(input, a);
    defer a.free(x);
    const w = try cb.toFloat32(weight, a);
    defer a.free(w);
    const y = try a.alloc(f32, rows * columns);
    defer a.free(y);
    const status = if (rows == 1) session.?.vector(x.ptr, w.ptr, y.ptr, width, columns) else session.?.matrix(x.ptr, w.ptr, y.ptr, rows, width, columns);
    if (status != 0) return error.SourceArithmeticUnavailable;
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(y, &.{ @intCast(rows), @intCast(columns) }));
}

// The runtime may hand the test a view or host tensor. The external provider
// accepts contiguous F32 spans. Synchronize producers before another Metal queue
// borrows those buffers, and keep each reference until the synchronous write ends.
fn deviceMatrix(cb: *const ops.ComputeBackend, input: CT, weight: CT, rows: usize, width: usize, columns: usize, run: DeviceMatrix) !?CT {
    if (comptime !@import("build_options").enable_metal) return null;
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    var x = (try preparedTensor(cb, input)) orelse return null;
    defer x.deinit();
    var w = (try preparedTensor(cb, weight)) orelse return null;
    defer w.deinit();
    if (x.dtype != .f32 or w.dtype != .f32 or x.deviceByteOffset() != 0 or w.deviceByteOffset() != 0 or x.deviceByteLen() != rows * width * 4 or w.deviceByteLen() != columns * width * 4) return null;
    const target = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(columns) })) orelse return null;
    var owned = true;
    defer if (owned) cb.free(target);
    var y = (try metal.retainDenseDeviceTensor(target)) orelse return null;
    defer y.deinit();
    if (y.dtype != .f32 or y.deviceByteOffset() != 0 or y.deviceByteLen() != rows * columns * 4) return null;
    try cb.synchronize();
    if (run(x.deviceHandle().?, w.deviceHandle().?, y.deviceHandle().?, rows, width, columns) != 0) return error.SourceArithmeticUnavailable;
    y.noteDeviceWrite();
    owned = false;
    return target;
}

const MetalTensor = @import("../backends/metal_tensor.zig").MetalTensor;
fn preparedTensor(cb: *const ops.ComputeBackend, input: CT) !?MetalTensor {
    if (comptime !@import("build_options").enable_metal) return null;
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    var tensor = (try metal.retainDenseDeviceTensor(input)) orelse upload: {
        const staged = (try cb.ensureDeviceResident(input)) orelse return null;
        defer cb.free(staged);
        break :upload (try metal.retainDenseDeviceTensor(staged)) orelse return null;
    };
    if (tensor.deviceByteOffset() == 0) return tensor;
    defer tensor.deinit();
    return try tensor.copiedView(0, tensor.deviceByteLen(), tensor.shape());
}

fn deviceRms(cb: *const ops.ComputeBackend, input: CT, weight: ?CT, width: usize, eps: f32, run: DeviceRms) !?CT {
    if (comptime !@import("build_options").enable_metal) return null;
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    var x = (try preparedTensor(cb, input)) orelse return null;
    defer x.deinit();
    var w = if (weight) |v| (try preparedTensor(cb, v)) orelse return null else null;
    defer if (w) |*v| v.deinit();
    if (x.dtype != .f32 or x.elemCount() % width != 0 or (if (w) |v| v.dtype != .f32 or v.elemCount() != width else false)) return null;
    const rows = x.elemCount() / width;
    if (rows == 0) return error.InvalidShape;
    const target = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(width) })) orelse return null;
    var owned = true;
    defer if (owned) cb.free(target);
    var y = (try metal.retainDenseDeviceTensor(target)) orelse return null;
    defer y.deinit();
    if (y.dtype != .f32 or y.deviceByteOffset() != 0 or y.elemCount() != rows * width) return null;
    try cb.synchronize();
    if (run(x.deviceHandle().?, if (w) |v| v.deviceHandle().? else null, y.deviceHandle().?, rows, width, eps) != 0) return error.SourceArithmeticUnavailable;
    y.noteDeviceWrite();
    owned = false;
    return target;
}

pub fn linearPair(cb: *const ops.ComputeBackend, input: CT, gate: CT, up: CT, rows: usize, width: usize, columns: usize) !ops.LinearNoBiasPairResult {
    if (!active()) return cb.linearNoBiasPair(input, gate, up, rows, width, columns);
    const first = try linear(cb, input, gate, rows, width, columns);
    errdefer cb.free(first);
    return .{ .first = first, .second = try linear(cb, input, up, rows, width, columns) };
}

pub fn rmsNorm(cb: *const ops.ComputeBackend, x: CT, w: CT, width: usize, eps: f32) !CT {
    if (!active() or (width != 2816 and width != 256 and width != 512)) return cb.rmsNorm(x, w, width, eps);
    return splitNorm(cb, x, w, width, eps);
}

pub fn rmsNormBare(cb: *const ops.ComputeBackend, x: CT, width: usize, eps: f32) !?CT {
    if (!active() or (width != 2816 and width != 256 and width != 512)) return cb.rmsNormBare(x, width, eps);
    return try splitNorm(cb, x, null, width, eps);
}

// MPS splits a 2,816-wide reduction across up to 44 chunks with a budget
// of 8,192 threadgroups. Rows of heads instead follow the two paths below.
fn splitNorm(cb: *const ops.ComputeBackend, x: CT, weight: ?CT, width: usize, eps: f32) !CT {
    @setFloatMode(.strict);
    if (session.?.device_rms) |run| if (try deviceRms(cb, x, weight, width, eps, run)) |result| {
        session.?.norms_direct += 1;
        return result;
    };
    session.?.norms_staged += 1;
    const a = session.?.allocator;
    const input = try cb.toFloat32(x, a);
    defer a.free(input);
    const rows = input.len / width;
    if (rows == 0) return error.InvalidShape;
    const w: []const f32 = if (weight) |v| try cb.toFloat32(v, a) else &.{};
    defer if (weight != null) a.free(w);
    const result = try a.alloc(f32, input.len);
    defer a.free(result);
    const wanted = @min(@as(usize, 44), std.math.divCeil(usize, 8192, rows) catch unreachable);
    const chunk = std.math.divCeil(usize, width, wanted) catch unreachable;
    const n = std.math.divCeil(usize, width, chunk) catch unreachable;
    for (0..rows) |i| {
        var final: [32]f32 = @splat(0);
        const row = input[i * width ..][0..width];
        if (width < 2816) {
            const reduced = headSum(row, rows);
            const inv = 1.0 / @sqrt(reduced / @as(f32, @floatFromInt(width)) + eps);
            for (row, result[i * width ..][0..width], 0..) |v, *dst, k| dst.* = (v * inv) * (if (weight != null) w[k] else 1.0);
            continue;
        }
        for (0..n) |j| {
            const part = row[j * chunk .. @min(width, (j + 1) * chunk)];
            var lanes: [32]f32 = @splat(0);
            for (part, 0..) |v, k| lanes[k % 32] += v * v;
            inline for (.{ 16, 8, 4, 2, 1 }) |stride| for (0..stride) |k| {
                lanes[k] += lanes[k + stride];
            };
            final[j % 32] += lanes[0];
        }
        inline for (.{ 1, 2, 4, 8, 16 }) |stride| {
            for (0..32 / (2 * stride)) |j| {
                const k = j * (2 * stride);
                final[k] += final[k + stride];
            }
        }
        const inv = 1.0 / @sqrt(final[0] / @as(f32, @floatFromInt(width)) + eps);
        for (row, result[i * width ..][0..width], 0..) |v, *dst, k| dst.* = (v * inv) * (if (weight != null) w[k] else 1.0);
    }
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(result, &.{ @intCast(rows), @intCast(width) }));
}

// Preserve vector component accumulation and simd-tree order before rounding
// the corresponding normalized Q, K and V outputs to BF16.
fn headSum(row: []const f32, rows: usize) f32 {
    @setFloatMode(.strict);
    var lanes: [32]f32 = @splat(0);
    if (row.len == 256 and rows * row.len >= 65536) {
        for (0..16) |lane| {
            for (0..4) |block| {
                const i = (lane + block * 16) * 4;
                for (row[i..][0..4]) |v| lanes[lane] += v * v;
            }
        }
        inline for (.{ 8, 4, 2, 1 }) |stride| for (0..stride) |k| {
            lanes[k] += lanes[k + stride];
        };
    } else {
        for (0..32) |lane| {
            var acc: [8]f32 = @splat(0);
            for (0..row.len / 256) |block| {
                const b = block * 256 + lane * 8;
                for (row[b..][0..8], &acc) |v, *dst| dst.* += v * v;
            }
            for (acc) |v| lanes[lane] += v;
        }
        inline for (.{ 1, 2, 4, 8, 16 }) |stride| for (0..32 / (2 * stride)) |j| {
            const k = j * 2 * stride;
            lanes[k] += lanes[k + stride];
        };
    }
    return lanes[0];
}

pub fn softmax(cb: *const ops.ComputeBackend, x: CT, width: usize, heads: i64, rows: i64) !CT {
    if (!active()) return cb.primSoftmax(x, @intCast(width));
    const a = session.?.allocator;
    const values = try cb.toFloat32(x, a);
    defer a.free(values);
    const y = try a.alloc(f32, values.len);
    defer a.free(y);
    if (session.?.probabilities(values.ptr, y.ptr, @intCast(heads), @intCast(rows), width) != 0) return error.SourceArithmeticUnavailable;
    if (heads == 0) return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(y, &.{ @intCast(rows), @intCast(width) }));
    const shape = (try cb.tensorShapeFixed(3, x)) orelse return error.InvalidShape;
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(y, &.{ @intCast(shape[0]), @intCast(shape[1]), @intCast(shape[2]) }));
}

pub fn attentionDot(cb: *const ops.ComputeBackend, lhs: CT, rhs: CT, q: [3]i64, k: [3]i64, value: bool) !CT {
    const grouped: [3]i64 = .{ k[0], @divExact(q[0], k[0]) * q[1], if (value) k[1] else k[2] };
    if (!active()) {
        const dot = try cb.primDotGeneral(lhs, rhs, &grouped, &k, &.{2}, if (value) &.{1} else &.{2}, &.{0}, &.{0});
        defer cb.free(dot);
        return (try cb.tryRoundBf16F32(dot)) orelse error.UnsupportedBackendOp;
    }
    const a = session.?.allocator;
    const x = try cb.toFloat32(lhs, a);
    defer a.free(x);
    const w = try cb.toFloat32(rhs, a);
    defer a.free(w);
    const columns = if (value) k[2] else k[1];
    const y = try a.alloc(f32, @intCast(q[0] * q[1] * columns));
    defer a.free(y);
    if (session.?.bmm(x.ptr, w.ptr, y.ptr, @intCast(q[0]), @intCast(k[0]), @intCast(q[1]), @intCast(k[1]), @intCast(k[2]), value) != 0) return error.SourceArithmeticUnavailable;
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(y, &.{ @intCast(grouped[0]), @intCast(grouped[1]), @intCast(columns) }));
}

pub fn stableTopEight(scores: *const [128]f32) [8]u32 {
    var indices: [128]u32 = undefined;
    for (&indices, 0..) |*id, i| id.* = @intCast(i);
    std.sort.insertion(u32, &indices, scores, struct {
        fn descending(p: *const [128]f32, a: u32, b: u32) bool {
            return p[a] > p[b];
        }
    }.descending);
    return indices[0..8].*;
}

pub fn routeTotal(scores: *const [128]f32, chosen: [8]u32) f32 {
    @setFloatMode(.strict);
    var lanes: [8]f32 = undefined;
    for (chosen, 0..) |expert, i| lanes[i] = scores[expert];
    inline for (.{ 1, 2, 4 }) |stride| for (0..8 / (2 * stride)) |j| {
        const k = j * 2 * stride;
        lanes[k] += lanes[k + stride];
    };
    return lanes[0];
}
pub fn sumRanked(contributions: []const f32, result: []f32, rows: usize, width: usize, ranks: usize) void {
    @setFloatMode(.strict);
    const round = @import("antfly_tile").fexpr.roundBf16Value;
    for (0..rows) |row| {
        const dest = result[row * width ..][0..width];
        for (0..ranks) |rank| for (dest, contributions[(row * ranks + rank) * width ..][0..width]) |*sum, v| {
            sum.* += v;
        };
        for (dest) |*sum| sum.* = round(sum.*);
    }
}
