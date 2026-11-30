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

//! Ownership and transport of a published F32 activation between session stages.
const std = @import("std");
const session_mod = @import("../backends/session.zig");
const ops = @import("../ops/ops.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const Transfer = @import("diagnostics.zig").StagePlacement.Transfer;
pub const Result = struct { values: union(enum) { resident: session_mod.ResidentOutputs, host: []Tensor }, transfer: Transfer };

fn directSupported(source: *const ops.ComputeBackend, target: *const ops.ComputeBackend) bool {
    if (source.ptr == target.ptr) return false;
    if (@import("../ops/native_compute.zig").isCanonicalVTable(source.vtable)) {
        const kernels = target.vtable.kernels orelse return false;
        return (target.kind() == .metal or target.kind() == .cuda) and kernels.accepts(target.vtable) and kernels.writePhysicalFloat32 != null;
    }
    if (@import("../ops/native_compute.zig").isCanonicalVTable(target.vtable)) {
        const kernels = source.vtable.kernels orelse return false;
        return (source.kind() == .metal or source.kind() == .cuda) and kernels.accepts(source.vtable) and kernels.readFloat32Into != null;
    }
    if (source.kind() != target.kind()) return false;
    const options = @import("build_options");
    switch (target.kind()) {
        .cuda => if (comptime options.enable_cuda) {
            const cuda = @import("../ops/cuda/cuda_compute.zig");
            const dst = cuda.foreignTensorCopyTarget(target) orelse return false;
            return dst.matches(cuda.foreignTensorCopyTarget(source) orelse return false);
        },
        .metal => if (comptime options.enable_metal) {
            const metal = @import("../ops/metal_compute.zig").MetalCompute;
            return metal.canCopyPeerStage(target, source);
        },
        else => {},
    }
    return false;
}

fn canBridge(source: *const ops.ComputeBackend, target: *const ops.ComputeBackend) bool {
    if (source.ptr == target.ptr) return false;
    if ((source.kind() != .metal and source.kind() != .cuda) or (target.kind() != .metal and target.kind() != .cuda)) return false;
    const read = source.vtable.kernels orelse return false;
    const write = target.vtable.kernels orelse return false;
    return read.accepts(source.vtable) and read.readFloat32Into != null and write.accepts(target.vtable) and
        write.writePhysicalFloat32 != null and write.physicalTensorView != null;
}

pub fn supported(source: *const ops.ComputeBackend, target: *const ops.ComputeBackend) bool {
    return directSupported(source, target) or canBridge(source, target);
}

/// Publish one destination-owned encoder activation for the entire decoder
/// request. Both streams keep their normal kernels and ordering. A busy peer
/// declines before submission, without waiting for a second provider gate.
pub fn copy(allocator: std.mem.Allocator, source: *const session_mod.ResidentOutputs, shape: []const i64, encoder: session_mod.Session, decoder: session_mod.Session, control: ?Control) !?Result {
    const operation = @import("backend_operation.zig");
    const storage = @import("../ops/physical_storage.zig");
    const shared = decoder.shared_compute_context orelse return null;
    const target = shared.stableBackend();
    const bridge = !directSupported(source.backend, target);
    if (bridge and (!canBridge(source.backend, target) or source.backend.operationToken() != null or target.operationToken() != null)) return null;
    if (control) |active| try active.check();
    const kernels = target.vtable.kernels orelse return null;
    const view = kernels.physicalTensorView orelse return null;
    var dimensions: [@import("ml").graph.shape.max_rank]i32 = undefined;
    if (source.outputs.len != 1 or shape.len == 0 or shape.len > dimensions.len) return error.InvalidStageShape;
    var bytes: usize = @sizeOf(f32);
    for (shape, dimensions[0..shape.len]) |dim, *out| {
        if (dim <= 0) return error.InvalidStageShape;
        out.* = std.math.cast(i32, dim) orelse return error.InvalidEncoderOutput;
        bytes = try std.math.mul(usize, bytes, @intCast(dim));
    }
    const upload = source.backend.kind() == .native;
    const usage: storage.Usage = if ((upload or bridge) and target.kind() == .metal) .host_input else .ordinary;
    const bound = storage.reservationBytes(target.*, .{ .byte_size = bytes, .usage = usage }) catch |err| switch (err) {
        error.UnsupportedPhysicalStorageUsage => return null,
        else => return err,
    };
    const download = target.kind() == .native;
    var permit = if (download) try decoder.admitRetainedMedia(bound, 0) else try decoder.admitRetainedMedia(0, bound);
    defer permit.deinit();
    try permit.prepareResidentOutputRetirement();
    const handles = try allocator.alloc(ops.CT, 1);
    var published = false;
    defer if (!published) allocator.free(handles);
    var guard = if (control) |active| try active.enterUninterruptible(if (bridge) .uninterruptible else if (download) encoder.interruption() else decoder.interruption()) else null;
    defer if (guard) |*scope| scope.deinit();

    var staging_permit: ?session_mod.RunPermit = null;
    defer if (staging_permit) |*held| held.deinit();
    var staged: ?[]f32 = null;
    defer if (staged) |data| allocator.free(data);
    var from: operation.Scope = undefined;
    operation.enterInto(source.backend, null, source.backend.operationToken(), .managed, &from) catch |err| switch (err) {
        error.QueueFull, error.UnknownExternalOperationFrame => return null,
        else => return err,
    };
    defer from.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    if (try source.backend.tensorDType(source.outputs[0]) != .f32) return error.InvalidStageShape;
    if (try source.backend.tensorShapeMatches(source.outputs[0], shape)) |matches| {
        if (!matches) return error.InvalidStageShape;
    }
    const borrowed = if (upload) try source.backend.hostFloat32Read(source.outputs[0]) else null;
    if (borrowed) |data| if (data.len != bytes / @sizeOf(f32)) return error.InvalidStageShape;
    const options = @import("build_options");
    const mapped_gather = if (comptime options.enable_metal) upload and borrowed == null and
        @import("../ops/metal_compute.zig").MetalCompute.isCanonicalVTable(target.vtable) else false;
    if (bridge or (upload and borrowed == null and !mapped_gather)) {
        staging_permit = try encoder.admitRetainedMedia(bytes, 0);
        staged = try source.backend.downloadFloat32(source.outputs[0], allocator, bytes / @sizeOf(f32));
        try from.finish();
        try from.deinitChecked();
        from = .{};
        if (control) |active| try active.check();
    }
    const host_source: ?[]const f32 = borrowed orelse staged;
    receiver: {
        var to: operation.Scope = undefined;
        operation.enterInto(target, null, target.operationToken(), .managed, &to) catch |err| switch (err) {
            error.QueueFull, error.UnknownExternalOperationFrame => break :receiver,
            else => return err,
        };
        defer to.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        const bank = (if (mapped_gather and comptime options.enable_metal)
            try @import("../ops/metal_compute.zig").MetalCompute.createStageFromNative(allocator, target, source.backend, source.outputs[0], bytes, bound)
        else
            try storage.Lease.createAdmittedWithUsage(allocator, target.*, bytes, null, .activation, null, usage)) orelse break :receiver;
        defer bank.release();
        if ((bank.backing_byte_size orelse break :receiver) > bound) return error.PhysicalStorageExceededReservation;
        if (download) {
            // Fill the sole writable owner before creating a shaped alias.
            const host = (try target.hostFloat32Write(bank.tensor)) orelse break :receiver;
            const count = bytes / @sizeOf(f32);
            if (host.len < count) return error.InvalidPhysicalStorageReservation;
            if (!try source.backend.readFloat32Into(source.outputs[0], host[0..count])) return null;
        }
        handles[0] = (try view(target.ptr, .{ .storage = bank, .shape = dimensions[0..shape.len] })) orelse {
            if (download) return error.InvalidPhysicalStorageReservation;
            break :receiver;
        };
        defer if (!published) target.free(handles[0]);
        // A submission error can follow an accepted copy. Drain the operations
        // before either tensor's error cleanup can return its backing.
        errdefer {
            to.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            from.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        }
        const copied = if (mapped_gather) true else if (host_source) |data| uploaded: {
            try kernels.writePhysicalFloat32.?(target.ptr, handles[0], data);
            break :uploaded true;
        } else switch (target.kind()) {
            .native => true,
            .cuda => if (comptime options.enable_cuda) try @import("../ops/cuda/cuda_compute.zig").copyPeerStageInto(target, source.backend, source.outputs[0], handles[0]) else false,
            .metal => if (comptime options.enable_metal) try @import("../ops/metal_compute.zig").MetalCompute.copyPeerStageInto(target, source.backend, source.outputs[0], handles[0]) else false,
            else => false,
        };
        if (!copied) break :receiver;
        try from.finish();
        try to.finish();
        var result = shared.ownOutputs(handles, allocator);
        decoder.pinResident(&result);
        result.resource_lease = permit.lease;
        permit.lease = null;
        result.retirement_shell = permit.output_retirement_shell;
        permit.output_retirement_shell = null;
        published = true;
        errdefer result.deinit();
        if (control) |active| try active.check();
        return .{ .values = .{ .resident = result }, .transfer = .{ .transport = if (staged != null) .host_bridge else if (download) .download else if (upload) .upload else .device_copy, .logical_bytes = bytes, .receiver_backing_bytes = bank.backing_byte_size.?, .temporary_host_bytes = if (staged != null) bytes else 0 } };
    }
    // The read already completed. Publish the same admitted host allocation
    // if the destination cannot accept it, without reading the source again.
    const data = staged orelse return null;
    if (control) |active| try active.check();
    const outputs = try allocator.alloc(Tensor, 1);
    errdefer allocator.free(outputs);
    const info = encoder.outputInfo();
    outputs[0] = try Tensor.initFloat32Owned(allocator, if (info.len == 1) info[0].name else "", shape, data);
    staged = null;
    errdefer outputs[0].deinit();
    const owned = try staging_permit.?.attachHostOutputs(outputs, allocator);
    return .{ .values = .{ .host = owned }, .transfer = .{ .transport = .host_publication, .logical_bytes = bytes, .receiver_backing_bytes = bytes, .temporary_host_bytes = 0 } };
}
