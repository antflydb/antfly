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

//! BF16 source arithmetic for DiffusionGemma on an Apple GPU.
//! A synchronous invocation scopes its provider to one thread. It takes only
//! numerical operands and shapes, and has no access to reference tensors.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const CT = ops.CT;
const platform_env = @import("antfly_platform").env;
const supports_mps = @import("build_options").enable_metal and @import("builtin").os.tag == .macos;
const native_profile = @import("diffusion_gemma_arithmetic.zig");

const Matrix = *const fn ([*]const f32, [*]const f32, [*]f32, usize, usize, usize) callconv(.c) c_int;
const DeviceRms = *const fn (*anyopaque, ?*anyopaque, *anyopaque, usize, usize, f32) callconv(.c) c_int;
const DeviceMatrix = *const fn (*anyopaque, *anyopaque, *anyopaque, usize, usize, usize) callconv(.c) c_int;
const FileMatrix = *const fn (*anyopaque, *anyopaque, c_int, u64, usize, usize, usize) callconv(.c) c_int;
const Vector = *const fn ([*]const f32, [*]const f32, [*]f32, usize, usize) callconv(.c) c_int;
const DeviceBmm = *const fn (*anyopaque, *anyopaque, *anyopaque, usize, usize, usize, usize, usize, bool) callconv(.c) c_int;
const Bmm = *const fn ([*]const f32, [*]const f32, [*]f32, usize, usize, usize, usize, usize, bool) callconv(.c) c_int;
const DeviceSoftmax = *const fn (*anyopaque, *anyopaque, usize, usize, usize) callconv(.c) c_int;
const Probabilities = *const fn ([*]const f32, [*]f32, usize, usize, usize) callconv(.c) c_int;

const provider_variable = "ANTFLY_DIFFUSIONGEMMA_MPS_REFERENCE";

pub fn configuredPath() ?[]const u8 {
    if (comptime !supports_mps) return null;
    const path = platform_env.getenv(provider_variable) orelse return null;
    return if (path.len == 0 or std.mem.eql(u8, path, "0")) null else path;
}

pub const Configuration = struct {
    path: []const u8,
    native_defaults: bool = false,
};

/// Match request admission and execution to the same source arithmetic policy.
pub fn select(store: @import("../models/tensor_store.zig").TensorStore) ?Configuration {
    if (comptime !supports_mps) return null;
    if (platform_env.getenv(provider_variable) != null) {
        return .{ .path = configuredPath() orelse return null };
    }
    if (!native_profile.hasCanonicalBf16Weights(store)) return null;
    const is_qualified_device = @extern(*const fn () callconv(.c) bool, .{ .name = "antfly_mps_bf16_matches_qualified_device" });
    return if (is_qualified_device()) .{ .path = "builtin", .native_defaults = true } else null;
}

fn setting(name: [:0]const u8, native_default: bool) bool {
    return if (platform_env.getenv(name) == null) native_default else platform_env.getenvBool(name);
}

/// Numeric and scheduling options in the validated built-in BF16 profile.
pub fn nativeOption(name: [:0]const u8) bool {
    return setting(name, if (session) |provider| provider.native_defaults else false);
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
    lib: ?std.DynLib,
    native_defaults: bool = false,
    matrix: Matrix,
    vector: Vector,
    bmm: Bmm,
    device_bmm: ?DeviceBmm,
    resident_bmm_calls: usize = 0,
    resident_softmax_calls: usize = 0,
    probabilities: Probabilities,
    device_softmax: ?DeviceSoftmax,
    device_matrix: ?DeviceMatrix,
    file_matrix: ?FileMatrix,
    device_rms: ?DeviceRms,
    norms_direct: usize = 0,
    norms_staged: usize = 0,
    resident_calls: usize = 0,
    file_matrix_calls: usize = 0,
    file_vector_calls: usize = 0,
    file_projector_calls: usize = 0,
    file_view_calls: usize = 0,
    file_projection_batches: usize = 0,
    staged_calls: usize = 0,
    pub fn open(allocator: std.mem.Allocator, path: []const u8) !Provider {
        return openProfile(allocator, .{ .path = path });
    }

    fn openProfile(allocator: std.mem.Allocator, profile: Configuration) !Provider {
        const path = profile.path;
        if (std.mem.eql(u8, path, "builtin")) {
            if (comptime !supports_mps) return error.InvalidReferenceProvider;
            return .{
                .allocator = allocator,
                .lib = null,
                .native_defaults = profile.native_defaults,
                .device_rms = @extern(DeviceRms, .{ .name = "antfly_reference_device_rms" }),
                .file_matrix = if (setting("ANTFLY_DIFFUSIONGEMMA_METAL_COMPACT_EXPERT_READ", profile.native_defaults)) @extern(FileMatrix, .{ .name = "antfly_reference_bf16_matrix_file_weight" }) else null,
                .device_matrix = @extern(DeviceMatrix, .{ .name = "antfly_reference_device_bf16_matrix" }),
                .matrix = @extern(Matrix, .{ .name = "antfly_reference_bf16_matrix" }),
                .vector = @extern(Vector, .{ .name = "antfly_reference_bf16_vector" }),
                .device_bmm = if (setting("ANTFLY_DIFFUSIONGEMMA_METAL_RESIDENT_BMM", profile.native_defaults)) @extern(DeviceBmm, .{ .name = "antfly_reference_device_bf16_bmm" }) else null,
                .bmm = @extern(Bmm, .{ .name = "antfly_reference_bf16_bmm" }),
                .device_softmax = if (setting("ANTFLY_DIFFUSIONGEMMA_METAL_RESIDENT_SOFTMAX", profile.native_defaults)) @extern(DeviceSoftmax, .{ .name = "antfly_reference_device_softmax" }) else null,
                .probabilities = @extern(Probabilities, .{ .name = "antfly_reference_softmax" }),
            };
        }
        var lib = try std.DynLib.open(path);
        errdefer lib.close();
        return .{
            .allocator = allocator,
            .lib = lib,
            .device_rms = lib.lookup(DeviceRms, "antfly_reference_device_rms"),
            .file_matrix = if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_METAL_COMPACT_EXPERT_READ")) lib.lookup(FileMatrix, "antfly_reference_bf16_matrix_file_weight") else null,
            .device_matrix = lib.lookup(DeviceMatrix, "antfly_reference_device_bf16_matrix"),
            .matrix = lib.lookup(Matrix, "antfly_reference_bf16_matrix") orelse return error.InvalidReferenceProvider,
            .vector = lib.lookup(Vector, "antfly_reference_bf16_vector") orelse return error.InvalidReferenceProvider,
            .device_bmm = if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_METAL_RESIDENT_BMM")) lib.lookup(DeviceBmm, "antfly_reference_device_bf16_bmm") else null,
            .bmm = lib.lookup(Bmm, "antfly_reference_bf16_bmm") orelse return error.InvalidReferenceProvider,
            .device_softmax = if (@import("antfly_platform").env.getenvBool("ANTFLY_DIFFUSIONGEMMA_METAL_RESIDENT_SOFTMAX")) lib.lookup(DeviceSoftmax, "antfly_reference_device_softmax") else null,
            .probabilities = lib.lookup(Probabilities, "antfly_reference_softmax") orelse return error.InvalidReferenceProvider,
        };
    }
    pub fn openConfigured(allocator: std.mem.Allocator, selected: ?Configuration) !?Provider {
        const profile = selected orelse return null;
        if (!std.mem.eql(u8, profile.path, "builtin") and !std.fs.path.isAbsolute(profile.path)) return error.InvalidReferenceProvider;
        var provider = try openProfile(allocator, profile);
        errdefer provider.close();
        if (provider.device_matrix == null or provider.device_rms == null) return error.InvalidReferenceProvider;
        return provider;
    }

    fn setMetalProfile(enabled: bool) void {
        if (comptime supports_mps) {
            const set_bound_result = @extern(*const fn (bool) callconv(.c) void, .{ .name = "antfly_mps_set_native_bf16_defaults" });
            set_bound_result(enabled);
        }
    }

    pub fn deactivate(self: *Provider) void {
        std.debug.assert(session == self);
        if (self.native_defaults) setMetalProfile(false);
        session = null;
    }

    pub fn activate(self: *Provider) !void {
        if (session != null) return error.ReferenceProviderAlreadyActive;
        session = self;
        if (self.native_defaults) setMetalProfile(true);
    }
    pub fn close(self: *Provider) void {
        if (session == self) {
            self.deactivate();
            if (self.device_softmax != null or self.device_bmm != null) std.debug.print("reference resident softmax={d} bmm={d}\n", .{ self.resident_softmax_calls, self.resident_bmm_calls });
            if (self.file_matrix != null) std.debug.print("reference compact expert matrices={d} vectors={d}\n", .{ self.file_matrix_calls, self.file_vector_calls });
            if (self.file_projection_batches > 0) std.debug.print("reference file projection batches={d}\n", .{self.file_projection_batches});
            if (self.file_view_calls > 0) std.debug.print("reference file projection views={d}\n", .{self.file_view_calls});
            if (self.file_projector_calls > 0) std.debug.print("reference file projector matrices={d}\n", .{self.file_projector_calls});
            std.debug.print("reference linear resident={d} staged={d} RMS resident={d} staged={d}\n", .{ self.resident_calls, self.staged_calls, self.norms_direct, self.norms_staged });
        }
        if (self.lib) |*lib| lib.close();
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
    var w = (try preparedTensor(cb, weight)) orelse return null;
    defer w.deinit();
    if (w.dtype != .f32 or w.deviceByteLen() != columns * width * 4) return null;
    return runDeviceMatrix(cb, input, .{ .buffer = .{ .handle = w.deviceHandle().?, .run = run } }, rows, width, columns);
}

const MatrixWeight = union(enum) {
    buffer: struct { handle: *anyopaque, run: DeviceMatrix },
    file: struct { fd: c_int, offset: u64, run: FileMatrix },
};

/// Stream an immutable GGUF matrix into the same BF16 buffer consumed by MPS.
pub fn linearFile(cb: *const ops.ComputeBackend, input: CT, fd: std.posix.fd_t, offset: u64, rows: usize, width: usize, columns: usize) !?CT {
    if (comptime !@import("build_options").enable_metal) return null;
    if (cb.kind() != .metal or !active() or rows == 0) return null;
    // Older external providers implement the file ABI only for matrices.
    if (rows == 1 and (session.?.lib != null or width % 8 != 0 or !nativeOption("ANTFLY_DIFFUSIONGEMMA_METAL_COMPACT_EXPERT_VECTOR"))) return null;
    const run = session.?.file_matrix orelse return null;
    const result = try runDeviceMatrix(cb, input, .{ .file = .{ .fd = fd, .offset = offset, .run = run } }, rows, width, columns);
    if (result != null) {
        if (rows == 1) session.?.file_vector_calls += 1 else session.?.file_matrix_calls += 1;
    }
    return result;
}

/// Pass a canonical BF16 projector matrix directly to the MPS matrix path.
pub fn linearProjectorFile(cb: *const ops.ComputeBackend, input: CT, fd: std.posix.fd_t, offset: u64, rows: usize, width: usize, columns: usize) !?CT {
    if (comptime !supports_mps) return null;
    if (cb.kind() != .metal or !active() or rows < 2 or session.?.lib != null) return null;
    const run = session.?.file_matrix orelse return null;
    const result = try runDeviceMatrix(cb, input, .{ .file = .{ .fd = fd, .offset = offset, .run = run } }, rows, width, columns);
    if (result != null) session.?.file_projector_calls += 1;
    return result;
}

/// Project a compact expert into its contiguous run in the shared layer output.
pub fn linearFileInto(cb: *const ops.ComputeBackend, input: CT, output: CT, first_row: usize, fd: std.posix.fd_t, offset: u64, rows: usize, width: usize, columns: usize) !bool {
    if (comptime !@import("build_options").enable_metal or @import("builtin").os.tag != .macos) return false;
    if (cb.kind() != .metal or !active() or session.?.lib != null or session.?.file_matrix == null) return false;
    if (rows == 1 and (width % 8 != 0 or !nativeOption("ANTFLY_DIFFUSIONGEMMA_METAL_COMPACT_EXPERT_VECTOR"))) return false;
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    var x = (try metal.retainDenseDeviceTensor(input)) orelse return false;
    defer x.deinit();
    var y = (try metal.retainDenseDeviceTensor(output)) orelse return false;
    defer y.deinit();
    if (x.dtype != .f32 or y.dtype != .f32 or x.elemCount() != try std.math.mul(usize, rows, width)) return false;
    const end = try std.math.add(usize, first_row, rows);
    if (columns == 0 or end > y.elemCount() / columns) return error.InvalidShape;
    const byte_offset = try std.math.mul(usize, first_row * columns, @sizeOf(f32));
    const output_offset = try std.math.add(usize, y.deviceByteOffset(), byte_offset);
    const Run = *const fn (*anyopaque, usize, *anyopaque, usize, c_int, u64, usize, usize, usize) callconv(.c) c_int;
    const run = @extern(Run, .{ .name = "antfly_bf16_file_projection_f32_views" });
    try cb.synchronize();
    if (run(x.deviceHandle().?, x.deviceByteOffset(), y.deviceHandle().?, output_offset, fd, offset, rows, width, columns) != 0) return error.SourceArithmeticUnavailable;
    y.noteDeviceWrite();
    if (rows == 1) session.?.file_vector_calls += 1 else session.?.file_matrix_calls += 1;
    session.?.file_view_calls += 1;
    return true;
}

/// Submit adjacent expert matrices together. Producers complete before MPS
/// borrows the layer buffers, and each bounded batch completes before reuse.
pub fn linearFileBankInto(cb: *const ops.ComputeBackend, input: CT, output: CT, fd: std.posix.fd_t, offset: u64, expert_bytes: usize, ends: []const usize, width: usize, columns: usize, control: ?*const @import("../execution_control.zig").InferenceExecutionControl) !bool {
    if (comptime !@import("build_options").enable_metal or @import("builtin").os.tag != .macos) return false;
    if (cb.kind() != .metal or !active() or session.?.lib != null or session.?.file_matrix == null or ends.len == 0) return false;
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    var x = (try metal.retainDenseDeviceTensor(input)) orelse return false;
    defer x.deinit();
    var y = (try metal.retainDenseDeviceTensor(output)) orelse return false;
    defer y.deinit();
    const rows = ends[ends.len - 1];
    if (x.dtype != .f32 or y.dtype != .f32 or x.elemCount() != try std.math.mul(usize, rows, width) or y.elemCount() != try std.math.mul(usize, rows, columns)) return false;
    const vector = width % 8 == 0 and nativeOption("ANTFLY_DIFFUSIONGEMMA_METAL_COMPACT_EXPERT_VECTOR");
    var prev: usize = 0;
    for (ends) |end| {
        if (end < prev or end > rows) return error.InvalidShape;
        if (end - prev == 1 and !vector) return false;
        prev = end;
    }
    const Run = *const fn (*anyopaque, usize, *anyopaque, usize, c_int, [*]const u64, [*]const usize, usize, usize, usize) callconv(.c) c_int;
    const run = @extern(Run, .{ .name = "antfly_bf16_file_projection_batch_f32_views" });
    try cb.synchronize();
    var begin: usize = 0;
    while (begin < ends.len) {
        if (control) |c| try c.check();
        var offsets: [8]u64 = undefined;
        var counts: [8]usize = undefined;
        const batch = ends[begin..][0..@min(ends.len - begin, counts.len)];
        const first = if (begin == 0) 0 else ends[begin - 1];
        prev = first;
        for (batch, 0..) |end, i| {
            offsets[i] = try std.math.add(u64, offset, try std.math.mul(u64, begin + i, expert_bytes));
            counts[i] = end - prev;
            prev = end;
        }
        if (prev != first) {
            const x_offset = try std.math.add(usize, x.deviceByteOffset(), try std.math.mul(usize, first * width, @sizeOf(f32)));
            const y_offset = try std.math.add(usize, y.deviceByteOffset(), try std.math.mul(usize, first * columns, @sizeOf(f32)));
            if (run(x.deviceHandle().?, x_offset, y.deviceHandle().?, y_offset, fd, &offsets, &counts, batch.len, width, columns) != 0) return error.SourceArithmeticUnavailable;
            y.noteDeviceWrite();
            session.?.file_projection_batches += 1;
            for (counts[0..batch.len]) |count| {
                if (count == 0) continue;
                if (count == 1) session.?.file_vector_calls += 1 else session.?.file_matrix_calls += 1;
                session.?.file_view_calls += 1;
            }
        }
        begin += batch.len;
    }
    return true;
}

fn runDeviceMatrix(cb: *const ops.ComputeBackend, input: CT, weight: MatrixWeight, rows: usize, width: usize, columns: usize) !?CT {
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    var x = (try preparedTensor(cb, input)) orelse return null;
    defer x.deinit();
    if (x.dtype != .f32 or x.deviceByteLen() != rows * width * 4) return null;
    const target = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(columns) })) orelse return null;
    var owned = true;
    defer if (owned) cb.free(target);
    var y = (try metal.retainDenseDeviceTensor(target)) orelse return null;
    defer y.deinit();
    if (y.dtype != .f32 or y.deviceByteOffset() != 0 or y.deviceByteLen() != rows * columns * 4) return null;
    try cb.synchronize();
    const status = switch (weight) {
        .buffer => |w| w.run(x.deviceHandle().?, w.handle, y.deviceHandle().?, rows, width, columns),
        .file => |w| w.run(x.deviceHandle().?, y.deviceHandle().?, w.fd, w.offset, rows, width, columns),
    };
    if (status != 0) return error.SourceArithmeticUnavailable;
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
    const status = run(x.deviceHandle().?, if (w) |v| v.deviceHandle().? else null, y.deviceHandle().?, rows, width, eps);
    // Earlier providers only handle the text widths. Use the same staged
    // reduction when that provider declines a vision tensor.
    if (status == 1 and (width == 72 or width == 1152)) return null;
    if (status != 0) return error.SourceArithmeticUnavailable;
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

fn sourceNormWidth(width: usize) bool {
    return switch (width) {
        256, 512, 2816 => true,
        72, 1152 => nativeOption("ANTFLY_DIFFUSIONGEMMA_METAL_VISION_SOURCE_RMS"),
        else => false,
    };
}

pub fn rmsNorm(cb: *const ops.ComputeBackend, x: CT, w: CT, width: usize, eps: f32) !CT {
    if (!active() or !sourceNormWidth(width)) return cb.rmsNorm(x, w, width, eps);
    return splitNorm(cb, x, w, width, eps);
}

pub fn rmsNormBare(cb: *const ops.ComputeBackend, x: CT, width: usize, eps: f32) !?CT {
    if (!active() or !sourceNormWidth(width)) return cb.rmsNormBare(x, width, eps);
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
            for (&lanes, 0..) |*sum, lane| sum.* = chunkLaneSquareSum(part, lane);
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

// MPS reduces complete groups of four strided elements independently. A
// short tail contributes to the first accumulator before the pairwise fold.
fn chunkLaneSquareSum(part: []const f32, lane: usize) f32 {
    @setFloatMode(.strict);
    var acc: [4]f32 = @splat(0);
    var k = lane;
    while (k + 3 * 32 < part.len) : (k += 4 * 32) {
        inline for (0..4) |component| {
            const value = part[k + component * 32];
            acc[component] += value * value;
        }
    }
    while (k < part.len) : (k += 32) acc[0] += part[k] * part[k];
    return (acc[0] + acc[1]) + (acc[2] + acc[3]);
}

test "split RMS lane keeps the MPS four-accumulator rounding boundary" {
    var part: [129]f32 = @splat(1);
    part[0] = 4096;
    try std.testing.expectEqual(@as(f32, 16777216), chunkLaneSquareSum(part[0..96], 0));
    try std.testing.expectEqual(@as(f32, 16777218), chunkLaneSquareSum(part[0..97], 0));
    try std.testing.expectEqual(@as(f32, 16777218), chunkLaneSquareSum(&part, 0));
    try std.testing.expectEqual(@as(f32, 0), chunkLaneSquareSum(part[0..7], 7));
}

// Preserve vector component accumulation and simd-tree order before rounding
// the corresponding normalized Q, K and V outputs to BF16.
fn headSum(row: []const f32, rows: usize) f32 {
    @setFloatMode(.strict);
    var lanes: [32]f32 = @splat(0);
    if ((row.len == 72 or row.len == 256) and rows * row.len >= 65536) {
        const active_lanes: usize = if (row.len == 72) 8 else 16;
        for (0..active_lanes) |lane| {
            var quad = lane;
            while (quad < row.len / 4) : (quad += active_lanes) {
                for (row[quad * 4 ..][0..4]) |v| lanes[lane] += v * v;
            }
        }
        var stride = active_lanes / 2;
        while (stride != 0) : (stride /= 2) {
            for (0..stride) |k| lanes[k] += lanes[k + stride];
        }
    } else {
        for (0..32) |lane| {
            var acc: [8]f32 = @splat(0);
            for (0..row.len / 256) |block| {
                const b = block * 256 + lane * 8;
                for (row[b..][0..8], &acc) |v, *dst| dst.* += v * v;
            }
            var tail = row.len / 256 * 256 + lane;
            while (tail < row.len) : (tail += 32) {
                const v = row[tail];
                acc[0] += v * v;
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
    return softmaxPaddedWidth(cb, x, width, heads, rows, width);
}

fn deviceSoftmax(cb: *const ops.ComputeBackend, input: CT, width: usize, heads: i64, rows: i64, physical: usize, run: DeviceSoftmax) !?CT {
    if (comptime !@import("build_options").enable_metal) return null;
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    const count = try std.math.mul(usize, @intCast(@max(heads, 1)), @intCast(rows));
    const elements = try std.math.mul(usize, count, physical);
    if (count > std.math.maxInt(i32) or physical > std.math.maxInt(i32)) return error.InvalidShape;
    const shape3 = if (heads > 0) (try cb.tensorShapeFixed(3, input)) orelse return error.InvalidShape else null;
    const flat = try cb.primReshape(input, &.{ @intCast(count), @intCast(width) });
    defer cb.free(flat);
    const padded = if (physical > width) blk: {
        const missing = physical - width;
        const fill = try cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(&.{-std.math.inf(f32)}, &.{1}));
        defer cb.free(fill);
        const mask = try cb.primBroadcastInDim(fill, &.{ @intCast(count), @intCast(missing) }, &.{1}, &.{1});
        defer cb.free(mask);
        break :blk try cb.concat(flat, mask, count, width, missing);
    } else null;
    defer if (padded) |value| cb.free(value);
    var x = (try preparedTensor(cb, padded orelse flat)) orelse return null;
    defer x.deinit();
    if (x.dtype != .f32 or x.elemCount() != elements) return error.InvalidShape;
    const target = (try cb.allocUninitF32Shape(&.{ @intCast(count), @intCast(physical) })) orelse return null;
    defer cb.free(target);
    var y = (try metal.retainDenseDeviceTensor(target)) orelse return null;
    defer y.deinit();
    if (y.dtype != .f32 or y.deviceByteOffset() != 0 or y.elemCount() != elements) return null;
    try cb.synchronize();
    if (run(x.deviceHandle().?, y.deviceHandle().?, @intCast(heads), @intCast(rows), physical) != 0) return error.SourceArithmeticUnavailable;
    y.noteDeviceWrite();
    const compact = if (physical > width) try cb.sliceLastDim(target, 0, width) else null;
    defer if (compact) |value| cb.free(value);
    if (shape3) |shape| return try cb.primReshape(compact orelse target, &shape);
    return try cb.primReshape(compact orelse target, &.{ rows, @intCast(width) });
}

pub fn softmaxPaddedWidth(cb: *const ops.ComputeBackend, x: CT, width: usize, heads: i64, rows: i64, physical: usize) !CT {
    if (width == 0 or physical < width or rows <= 0 or heads < 0) return error.InvalidShape;
    if (!active()) {
        if (physical != width) return error.SourceArithmeticUnavailable;
        return cb.primSoftmax(x, @intCast(width));
    }
    if (session.?.device_softmax) |run| if (try deviceSoftmax(cb, x, width, heads, rows, physical, run)) |result| {
        session.?.resident_softmax_calls += 1;
        return result;
    };
    const a = session.?.allocator;
    const values = try cb.toFloat32(x, a);
    defer a.free(values);
    const count = try std.math.mul(usize, @intCast(@max(heads, 1)), @intCast(rows));
    if (values.len != try std.math.mul(usize, count, width)) return error.InvalidShape;
    const elements = try std.math.mul(usize, count, physical);
    const padded = if (physical == width) null else try a.alloc(f32, elements);
    defer if (padded) |buffer| a.free(buffer);
    if (padded) |buffer| {
        for (0..count) |r| {
            const row = buffer[r * physical ..][0..physical];
            @memcpy(row[0..width], values[r * width ..][0..width]);
            @memset(row[width..], -std.math.inf(f32));
        }
    }
    const result = try a.alloc(f32, elements);
    defer a.free(result);
    if (session.?.probabilities((padded orelse values).ptr, result.ptr, @intCast(heads), @intCast(rows), physical) != 0) return error.SourceArithmeticUnavailable;
    if (physical != width) {
        for (0..count) |r| @memcpy(values[r * width ..][0..width], result[r * physical ..][0..width]);
    }
    const y = if (physical == width) result else values;
    if (heads == 0) return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(y, &.{ @intCast(rows), @intCast(width) }));
    const shape = (try cb.tensorShapeFixed(3, x)) orelse return error.InvalidShape;
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(y, &.{ @intCast(shape[0]), @intCast(shape[1]), @intCast(shape[2]) }));
}

fn deviceAttentionDot(cb: *const ops.ComputeBackend, lhs: CT, rhs: CT, q: [3]i64, k: [3]i64, grouped: [3]i64, value: bool, run: DeviceBmm) !?CT {
    if (comptime !@import("build_options").enable_metal) return null;
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    var x = (try preparedTensor(cb, lhs)) orelse return null;
    defer x.deinit();
    var w = (try preparedTensor(cb, rhs)) orelse return null;
    defer w.deinit();
    // For probability × V the left operand spans keys, including cached positions.
    // Both products already fold consecutive query heads into the row dimension.
    for ([_]MetalTensor{ x, w }, [_][3]i64{ grouped, k }) |tensor, shape| {
        var count: usize = 1;
        for (shape) |size| {
            if (size <= 0) return error.InvalidShape;
            count = try std.math.mul(usize, count, @intCast(size));
        }
        if (tensor.dtype != .f32 or tensor.elemCount() != count) return error.InvalidShape;
    }
    const columns = if (value) k[2] else k[1];
    const dims = [_]i32{ @intCast(grouped[0]), @intCast(grouped[1]), @intCast(columns) };
    const target = (try cb.allocUninitF32Shape(&dims)) orelse return null;
    var owned = true;
    defer if (owned) cb.free(target);
    var y = (try metal.retainDenseDeviceTensor(target)) orelse return null;
    defer y.deinit();
    if (y.dtype != .f32 or y.deviceByteOffset() != 0) return null;
    try cb.synchronize();
    if (run(x.deviceHandle().?, w.deviceHandle().?, y.deviceHandle().?, @intCast(q[0]), @intCast(k[0]), @intCast(q[1]), @intCast(k[1]), @intCast(k[2]), value) != 0) return error.SourceArithmeticUnavailable;
    y.noteDeviceWrite();
    owned = false;
    return target;
}

pub fn attentionDot(cb: *const ops.ComputeBackend, lhs: CT, rhs: CT, q: [3]i64, k: [3]i64, value: bool) !CT {
    const grouped: [3]i64 = .{ k[0], @divExact(q[0], k[0]) * q[1], if (value) k[1] else k[2] };
    if (!active()) {
        const dot = try cb.primDotGeneral(lhs, rhs, &grouped, &k, &.{2}, if (value) &.{1} else &.{2}, &.{0}, &.{0});
        defer cb.free(dot);
        return (try cb.tryRoundBf16F32(dot)) orelse error.UnsupportedBackendOp;
    }
    if (session.?.device_bmm) |run| if (try deviceAttentionDot(cb, lhs, rhs, q, k, grouped, value, run)) |result| {
        session.?.resident_bmm_calls += 1;
        return result;
    };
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
    // The caller checks that every router probability is finite. Strict
    // comparison retains the earlier expert ID at every tied score.
    var chosen = [8]u32{ 0, 1, 2, 3, 4, 5, 6, 7 };
    for (1..scores.len) |index| {
        const expert: u32 = @intCast(index);
        var rank = @min(index, chosen.len - 1);
        if (index >= chosen.len and scores[expert] <= scores[chosen[rank]]) continue;
        while (rank > 0 and scores[expert] > scores[chosen[rank - 1]]) : (rank -= 1) {
            chosen[rank] = chosen[rank - 1];
        }
        chosen[rank] = expert;
    }
    return chosen;
}

test "stable eight-expert selection preserves tied cutoff and rank order" {
    var scores: [128]f32 = undefined;
    for ([_]usize{ 1, 2, 7, 8, 9, 31, 127 }, 0..) |modulus, offset| {
        for (&scores, 0..) |*score, i| score.* = @floatFromInt((i * 37 + offset) % modulus);
        var expected: [128]u32 = undefined;
        for (&expected, 0..) |*id, i| id.* = @intCast(i);
        std.sort.insertion(u32, &expected, &scores, struct {
            fn descending(p: *const [128]f32, a: u32, b: u32) bool {
                return p[a] > p[b];
            }
        }.descending);
        try std.testing.expectEqual(expected[0..8].*, stableTopEight(&scores));
    }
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

/// Apply the same two BF16 boundaries and ordered FP32 sum as sumRanked.
pub fn mixGroupedRanks(
    cb: *const ops.ComputeBackend,
    allocator: std.mem.Allocator,
    grouped: CT,
    indices: []const usize,
    weights: []const f32,
    rows: usize,
    width: usize,
) !?CT {
    if (comptime !supports_mps) return null;
    if (cb.kind() != .metal or session == null or session.?.lib != null) return null;
    if (rows < 256) return null;
    const routes = try std.math.mul(usize, rows, 8);
    const elements = try std.math.mul(usize, routes, width);
    if (rows == 0 or width == 0 or indices.len != routes or weights.len != routes or
        elements > std.math.maxInt(u32)) return error.InvalidShape;
    const metal = @import("../ops/metal_compute.zig").MetalCompute;
    var x = (try metal.retainDenseDeviceTensor(grouped)) orelse return null;
    defer x.deinit();
    if (x.dtype != .f32 or x.elemCount() != elements) return null;
    const slots = try allocator.alloc(u32, routes);
    defer allocator.free(slots);
    @memset(slots, std.math.maxInt(u32));
    for (indices, 0..) |route, slot| {
        if (route >= routes or slots[route] != std.math.maxInt(u32)) return error.InvalidShape;
        slots[route] = @intCast(slot);
    }
    const target = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(width) })) orelse return null;
    var keep_target = false;
    defer if (!keep_target) cb.free(target);
    var y = (try metal.retainDenseDeviceTensor(target)) orelse return null;
    defer y.deinit();
    if (y.dtype != .f32 or y.elemCount() != rows * width) return null;
    const Run = *const fn (*anyopaque, usize, *anyopaque, usize, [*]const u32, [*]const f32, usize, usize) callconv(.c) c_int;
    const run = @extern(Run, .{ .name = "antfly_metal_indexed_weighted_bf16_fold8_f32" });
    try cb.synchronize();
    if (run(x.deviceHandle().?, x.deviceByteOffset(), y.deviceHandle().?, y.deviceByteOffset(), slots.ptr, weights.ptr, rows, width) != 0)
        return error.SourceArithmeticUnavailable;
    y.noteDeviceWrite();
    keep_target = true;
    return target;
}
