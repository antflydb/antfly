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
const storage = @import("../ops/physical_storage.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const transfer_audit = @import("transfer_audit.zig");
const Transfer = @import("diagnostics.zig").StagePlacement.Transfer;
const Outcome = union(enum) {
    transferred: struct { values: session_mod.ResidentOutputs, transfer: Transfer },
    declined: @import("diagnostics.zig").StagePlacement.Reason,
};

const StageStorage = @import("../ops/kernel_backend.zig").StageStorage;
const Route = enum { upload, download, peer, bridge };

fn routeFor(source: *const ops.ComputeBackend, target: *const ops.ComputeBackend, value: ?ops.CT) ?Route {
    if (source.ptr == target.ptr) return null;
    const producer = StageStorage.forBackend(source) orelse return null;
    const receiver = StageStorage.forBackend(target) orelse return null;
    const read = source.vtable.kernels.?.readFloat32Into != null;
    const write = target.vtable.kernels.?.writePhysicalFloat32 != null;
    if (target.vtable.kernels.?.physicalTensorView == null) return null;
    if (producer.domain == .host) return if (receiver.domain == .device and write) .upload else null;
    if (receiver.domain == .host) return if (read) .download else null;
    if (receiver.peer) |peer| if (peer.accepts(target, source, value)) return .peer;
    return if (read and receiver.gather != null) .bridge else null;
}

pub fn acceptsHostPublication(target: *const ops.ComputeBackend) bool {
    const policy = StageStorage.forBackend(target) orelse return false;
    const kernels = target.vtable.kernels.?;
    return policy.domain == .device and kernels.physicalTensorView != null and kernels.writePhysicalFloat32 != null;
}

// Only enabled transfers enter these process-lifetime ledgers. The permanent
// root lets a receiver view retire after either session or diagnostic owner.
const accounting = @import("storage_accounting.zig");
const BackendType = @import("../backends/backends.zig").BackendType;
const backend_count = @typeInfo(BackendType).@"enum".field_names.len;
var bank_ledgers: [backend_count][backend_count]accounting.Ledger = @splat(@splat(.{ .allocator = std.heap.page_allocator }));

pub fn bankLedger(source: BackendType, destination: BackendType) *accounting.Ledger {
    return &bank_ledgers[@backingInt(source)][@backingInt(destination)];
}

pub const Source = union(enum) {
    resident: *const session_mod.ResidentOutputs,
    host: *const @import("../backends/tensor.zig").Tensor,
};

pub fn observer(encoder: session_mod.Session, decoder: session_mod.Session) ?*@import("diagnostics.zig").Diagnostics {
    // One receipt belongs to the request. A decoder can be the only observed
    // stage when the encoder is served by an external implementation.
    for ([_]?@import("invocation_observation.zig").Binding{ encoder.invocation_diagnostics, decoder.invocation_diagnostics }) |entry| {
        if (entry) |binding| if (binding.diagnostics.isEnabled()) return binding.diagnostics;
    }
    return null;
}

pub fn supported(source: *const ops.ComputeBackend, target: *const ops.ComputeBackend) bool {
    return routeFor(source, target, null) != null;
}

/// The enclosing decoder already admitted both envelopes. It owns the
/// provider operation and the returned view through cross-cache preparation.
pub fn gatherAdmitted(allocator: std.mem.Allocator, target: *const ops.ComputeBackend, source: *const ops.ComputeBackend, input: ops.CT, shape: []const i32, bytes: usize, backing_limit: usize, host_limit: usize, control: ?Control, cleanup: @import("cleanup_context.zig").Context) !?struct { value: ops.CT, staging_bytes: usize } {
    const policy = StageStorage.forBackend(target) orelse return null;
    const gather = policy.gather orelse return null;
    const view = target.vtable.kernels.?.physicalTensorView orelse return null;
    const staging_bytes = @min(bytes, gather.staging_limit_bytes);
    if (staging_bytes > host_limit) return null;
    const bound = storage.reservationBytes(target.*, .{ .byte_size = bytes, .usage = policy.upload_usage }) catch |err| switch (err) {
        error.UnsupportedPhysicalStorageUsage => return null,
        else => return err,
    };
    if (bound > backing_limit) return null;
    const bank = (try storage.Lease.createAdmittedWithUsage(allocator, target.*, bytes, null, .activation, null, policy.upload_usage)) orelse return null;
    defer bank.releaseWithCleanup(cleanup);
    if ((bank.backing_byte_size orelse return null) > bound) return error.PhysicalStorageExceededReservation;
    if (!try gather.fill(bank, source, input, staging_bytes, control)) return null;
    return .{ .value = (try view(target.ptr, .{ .storage = bank, .shape = shape })) orelse return error.InvalidPhysicalStorageReservation, .staging_bytes = staging_bytes };
}

/// Publish one destination-owned encoder activation for the entire decoder
/// request. Both streams keep their normal kernels and ordering. A busy peer
/// declines before submission, without waiting for a second provider gate.
pub fn copy(allocator: std.mem.Allocator, source: Source, shape: []const i64, encoder: session_mod.Session, decoder: session_mod.Session, control: ?Control) !Outcome {
    const operation = @import("backend_operation.zig");
    const shared = decoder.shared_compute_context orelse return .{ .declined = .no_destination_context };
    const target = shared.stableBackend();
    const route: Route = switch (source) {
        .resident => |values| route: {
            if (values.outputs.len != 1) return error.InvalidStageShape;
            break :route routeFor(values.backend, target, values.outputs[0]) orelse return .{ .declined = .stage_representation };
        },
        .host => if (acceptsHostPublication(target)) .upload else return .{ .declined = .stage_representation },
    };
    const receiver = target.vtable.kernels.?.stage_storage.?;
    const bridge = route == .bridge;
    if (bridge and receiver.gather.?.staging_limit_bytes != 0 and target.operationToken() != null) return .{ .declined = .stage_operation_boundary };
    if (bridge and
        (source.resident.backend.decoderRuntimeHasActiveFrame() or source.resident.backend.decoderRuntimeHasSubmittedFrame() or
            target.decoderRuntimeHasActiveFrame() or target.decoderRuntimeHasSubmittedFrame())) return .{ .declined = .stage_operation_boundary };
    if (control) |active| try active.check();
    const kernels = target.vtable.kernels.?;
    const view = kernels.physicalTensorView.?;
    var dimensions: [@import("ml").graph.shape.max_rank]i32 = undefined;
    if (shape.len == 0 or shape.len > dimensions.len) return error.InvalidStageShape;
    var bytes: usize = @sizeOf(f32);
    for (shape, dimensions[0..shape.len]) |dim, *out| {
        if (dim <= 0) return error.InvalidStageShape;
        out.* = std.math.cast(i32, dim) orelse return error.InvalidEncoderOutput;
        bytes = try std.math.mul(usize, bytes, @intCast(dim));
    }
    if (source == .host) {
        const tensor = source.host;
        if (tensor.dtype != .f32 or tensor.data.len != bytes or !std.mem.eql(i64, tensor.shape, shape)) return error.InvalidEncoderOutput;
    }
    const upload = route == .upload;
    const usage: storage.Usage = if (upload or bridge) receiver.upload_usage else .ordinary;
    const bound = storage.reservationBytes(target.*, .{ .byte_size = bytes, .usage = usage }) catch |err| switch (err) {
        error.UnsupportedPhysicalStorageUsage => return .{ .declined = .stage_storage },
        else => return err,
    };
    const download = route == .download;
    var permit = decoder.admitRetainedMedia(if (download) bound else 0, if (download) 0 else bound) catch |err| {
        if (source == .host and (err == error.ResourceLimitExceeded or err == error.ResourceTemporarilyUnavailable))
            return .{ .declined = .stage_storage };
        return err;
    };
    defer permit.deinit();
    try permit.prepareResidentOutputRetirement();
    const handles = try allocator.alloc(ops.CT, 1);
    var published = false;
    defer if (!published) allocator.free(handles);
    var guard = if (control) |active| try active.enterUninterruptible(if (bridge) .uninterruptible else if (download) encoder.interruption() else decoder.interruption()) else null;
    defer if (guard) |*scope| scope.deinit();

    // Release model pins and admission callbacks outside both provider gates.
    var staging_permit: ?session_mod.RunPermit = null;
    defer if (staging_permit) |*held| held.deinit();
    var retained_bank: ?*storage.Lease = null;
    defer if (retained_bank) |bank| bank.release();
    var view_created = false;
    defer if (view_created and !published) target.free(handles[0]);

    // Drain before returning any staged storage, including on a capability
    // decline, cancellation, or failure after partial transfer.
    var from: operation.Scope = .{};
    defer from.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    if (source == .resident) {
        const values = source.resident;
        operation.enterInto(values.backend, null, values.backend.operationToken(), .managed, &from) catch |err| switch (err) {
            error.QueueFull => return .{ .declined = .stage_provider_busy },
            error.UnknownExternalOperationFrame => return .{ .declined = .stage_operation_boundary },
            else => return err,
        };
        if (try values.backend.tensorDType(values.outputs[0]) != .f32) return error.InvalidStageShape;
        if (try values.backend.tensorShapeMatches(values.outputs[0], shape)) |matches| {
            if (!matches) return error.InvalidStageShape;
        }
    }
    var audit: transfer_audit.Audit = .{};
    const observe = observer(encoder, decoder) != null;
    if (observe) try transfer_audit.begin(&audit);
    defer if (observe) transfer_audit.end();
    var aligned_host: ?[]f32 = null;
    defer if (aligned_host) |aligned| allocator.free(aligned);
    const borrowed: ?[]const f32 = switch (source) {
        .host => |tensor| host: {
            if (tensor.asFloat32IfAligned()) |data| break :host data;
            staging_permit = encoder.admitRetainedMedia(bytes, 0) catch |err| switch (err) {
                error.ResourceLimitExceeded, error.ResourceTemporarilyUnavailable => return .{ .declined = .stage_storage },
                else => return err,
            };
            const aligned = try allocator.alloc(f32, bytes / @sizeOf(f32));
            aligned_host = aligned;
            @memcpy(std.mem.sliceAsBytes(aligned), tensor.data);
            break :host aligned;
        },
        .resident => |values| if (upload) try values.backend.hostFloat32Read(values.outputs[0]) else null,
    };
    if (borrowed) |data| if (data.len != bytes / @sizeOf(f32)) return error.InvalidStageShape;
    const gather = bridge or (upload and borrowed == null);
    var to: operation.Scope = undefined;
    operation.enterInto(target, null, target.operationToken(), .managed, &to) catch |err| switch (err) {
        error.QueueFull => return .{ .declined = .stage_provider_busy },
        error.UnknownExternalOperationFrame => return .{ .declined = .stage_operation_boundary },
        else => return err,
    };
    defer to.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    const ledger = if (observe) bankLedger(encoder.backend(), decoder.backend()) else null;
    const bank = (try storage.Lease.createAdmittedWithUsage(allocator, target.*, bytes, ledger, .activation, null, usage)) orelse return .{ .declined = .stage_storage };
    retained_bank = bank;
    if ((bank.backing_byte_size orelse return .{ .declined = .stage_storage }) > bound) return error.PhysicalStorageExceededReservation;
    if (download) {
        // Fill the sole writable owner before creating a shaped alias.
        const host = (try target.hostFloat32Write(bank.tensor)) orelse return .{ .declined = .stage_storage };
        const count = bytes / @sizeOf(f32);
        if (host.len < count) return error.InvalidPhysicalStorageReservation;
        if (!try source.resident.backend.readFloat32Into(source.resident.outputs[0], host[0..count])) return .{ .declined = .stage_representation };
    }
    const temporary_bytes = if (gather) transfer: {
        const policy = receiver.gather orelse return .{ .declined = .stage_representation };
        const staging_bytes = @min(bytes, policy.staging_limit_bytes);
        if (staging_bytes != 0) staging_permit = try encoder.admitRetainedMedia(staging_bytes, 0);
        if (!try policy.fill(bank, source.resident.backend, source.resident.outputs[0], staging_bytes, control)) return .{ .declined = .stage_representation };
        break :transfer staging_bytes;
    } else if (aligned_host != null) bytes else 0;
    handles[0] = (try view(target.ptr, .{ .storage = bank, .shape = dimensions[0..shape.len] })) orelse {
        if (download or gather) return error.InvalidPhysicalStorageReservation;
        return .{ .declined = .stage_storage };
    };
    view_created = true;
    if (borrowed) |data| {
        try kernels.writePhysicalFloat32.?(target.ptr, handles[0], data);
    } else if (route == .peer and !try receiver.peer.?.copy(target, source.resident.backend, source.resident.outputs[0], handles[0])) return .{ .declined = .stage_representation };
    try from.finish();
    try to.finish();
    if (control) |active| try active.check();
    var result = shared.ownOutputs(handles, allocator);
    decoder.pinResident(&result);
    result.resource_lease = permit.lease;
    permit.lease = null;
    result.retirement_shell = permit.output_retirement_shell;
    permit.output_retirement_shell = null;
    published = true;
    return .{ .transferred = .{ .values = result, .transfer = .{ .transport = if ((gather and temporary_bytes != 0) or bridge) .host_bridge else if (download) .download else if (upload) .upload else .device_copy, .logical_bytes = bytes, .receiver_backing_bytes = bank.backing_byte_size.?, .temporary_host_bytes = temporary_bytes, .observed_process_pair_banks = if (ledger) |banks| banks.snapshot().activation else null, .observed_transfers = if (observe) audit.measurements() else null } } };
}
