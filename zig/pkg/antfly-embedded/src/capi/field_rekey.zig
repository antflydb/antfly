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

//! The catalog keeps serving the source until a complete, verified successor
//! is durable. Only the encrypted successor stores the last copied row key.
const std = @import("std");
const h = @import("handles.zig");
const tables = @import("tables.zig");
const protected = @import("protected_tables.zig");
const catalog = @import("../storage/lite/embedded_catalog.zig");
const copy = @import("../storage/lite/protected_copy.zig");
const values = @import("../storage/lite/protected_documents.zig");

pub const Request = struct {
    operation_id: []const u8,
    expected_file_id: []const u8,
    file_key_id: []const u8,
    field_key_id: []const u8,
    max_rows: u32 = 128,
    cancel: bool = false,
    /// A stage-only turn stops after the successor has passed a cold reopen.
    /// Supplying the receipt requires this exact, already completed copy.
    stage_only: bool = false,
    /// Expected durable cursor before this bounded copy turn.
    after_rows: ?u64 = null,
    copy_limits: ?copy.Limits = null,
    verified_successor: ?struct { file_id: []const u8, rows_copied: u64 } = null,

    fn start(self: Request, io: std.Io) !copy.Work {
        if (self.max_rows == 0 or self.max_rows > 256) return error.InvalidArgument;
        if (self.after_rows != null and (!self.stage_only or self.verified_successor != null)) return error.InvalidArgument;
        if (self.cancel) {
            if (self.stage_only or self.verified_successor != null) return error.InvalidArgument;
            if (self.copy_limits) |limits| {
                if (limits.timeout_ms == null or limits.max_batch_bytes != null) return error.InvalidArgument;
            }
        }
        const limits: copy.Limits = self.copy_limits orelse .{};
        return limits.start(io);
    }
};

const Result = struct {
    rows_copied: u64 = 0,
    complete: bool = false,
    cancelled: bool = false,
    file_id: [16]u8,
    cleanup: ?Cleanup = null,
    staged_file_id: ?[16]u8 = null,

    pub fn jsonStringify(self: Result, writer: anytype) !void {
        try writer.beginObject();
        inline for (.{ "rows_copied", "complete", "cancelled" }) |field| {
            try writer.objectField(field);
            try writer.write(@field(self, field));
        }
        try writer.objectField("file_id");
        try writer.write(std.fmt.bytesToHex(self.file_id, .lower)[0..]);
        if (self.staged_file_id) |id| {
            try writer.objectField("staged_file_id");
            try writer.write(std.fmt.bytesToHex(id, .lower)[0..]);
        }
        if (self.cleanup) |cleanup| {
            try writer.objectField("cleanup");
            try writer.write(cleanup);
        }
        try writer.endObject();
    }
};

const Cleanup = enum { removed, absent, deferred };

fn cleanupCancelled(handle: *h.Handle, id: u64, protection: catalog.Protection, file: catalog.RetiredGeneration, secret: []const u8, work: copy.Work) Cleanup {
    const removed = protected.reclaimCancelledRekey(handle, id, protection, file, secret, work) catch return .deferred;
    return if (removed) .removed else .absent;
}

fn decodeId(hex: []const u8) ![16]u8 {
    if (hex.len != 32) return error.InvalidArgument;
    var id: [16]u8 = undefined;
    _ = std.fmt.hexToBytes(&id, hex) catch return error.InvalidArgument;
    if (std.mem.allEqual(u8, &id, 0)) return error.InvalidArgument;
    return id;
}

fn fence(owner: protected.Owner, secret: []const u8, successor: [16]u8, mode: values.Table.FenceMode) !void {
    switch (owner) {
        inline else => |t| try t.fieldRekeyFence(secret, successor, mode),
    }
}

fn destinationRecord(desc: catalog.Protection, job: catalog.FieldRekey) catalog.Record {
    var target = desc;
    target.enrolled_file_id = null;
    target.enrollment_tag = null;
    target.retired_generations = null;
    target.file_rotation = .{ .version = job.successor.file_id, .wrapping_key_id = job.file_key_id };
    return .{ .id = desc.policy.table_id, .name = desc.policy.table, .protection = target };
}

pub fn advance(handle: *h.Handle, name: []const u8, secret: []const u8, request: Request) !Result {
    const authority = handle.protected_authority orelse return error.Forbidden;
    try values.requireOperator(authority.secret, secret);
    if (!h.liteOpenModeCanWrite(handle.open_mode)) return error.ReadOnly;
    const work = try request.start(authority.io.io());
    inline for (.{ request.file_key_id, request.field_key_id }) |id| try @import("../common/secret_contract.zig").validateName(id);
    const operation = try decodeId(request.operation_id);
    const expected = try decodeId(request.expected_file_id);
    try tables.loadCatalog(handle);
    const id = handle.embedded_table_records.get(name) orelse return error.UndefinedTable;
    const entry = handle.protected_records.getPtr(id) orelse return error.InvalidProtectedFieldPolicy;
    try authority.verifyCatalogEnrollment(entry.value);
    if (entry.value.file_rewrap != null) return error.FileBusy;
    if (entry.value.retired_generations) |history| {
        for (history.files) |file| {
            const cancelled = file.cancelled_rekey orelse continue;
            if (!std.mem.eql(u8, &cancelled.operation_id, &operation)) continue;
            if (!request.cancel or !std.mem.eql(u8, &cancelled.source_file_id, &expected) or
                !std.mem.eql(u8, file.keys.file_wrapping_key_id, request.file_key_id) or
                !std.mem.eql(u8, file.keys.field_wrapping_key_id, request.field_key_id)) return error.InvalidProtectedFieldPolicy;
            return .{
                .cancelled = true,
                .file_id = entry.value.enrolled_file_id orelse return error.InvalidProtectedFieldPolicy,
                .cleanup = cleanupCancelled(handle, id, entry.value, file, secret, work),
            };
        }
    }
    const source = try tables.getProtected(handle, name);
    const active = switch (source) {
        inline else => |t| try t.confirmEnrollment(secret),
    };
    if (request.verified_successor) |claim| {
        const candidate = entry.value.field_rekey orelse return error.SourceFileChanged;
        const claimed_id = try decodeId(claim.file_id);
        if (!candidate.source_fenced or !std.mem.eql(u8, &candidate.operation_id, &operation) or
            !std.mem.eql(u8, &claimed_id, &candidate.successor.file_id)) return error.SourceFileChanged;
        if (candidate.rows_copied) |rows| if (rows != claim.rows_copied) return error.SourceFileChanged;
    }
    var matching = false;
    if (entry.value.field_rekey) |job| {
        matching = std.mem.eql(u8, &operation, &job.operation_id);
        if (matching) {
            if (!std.mem.eql(u8, &job.source_file_id, &expected) or
                !std.mem.eql(u8, job.file_key_id, request.file_key_id) or
                !std.mem.eql(u8, job.field_key_id, request.field_key_id)) return error.InvalidProtectedFieldPolicy;
            if (job.rows_copied) |rows| {
                if (request.cancel or request.stage_only or !std.mem.eql(u8, &job.successor.file_id, &active)) return error.InvalidProtectedFieldPolicy;
                return .{ .complete = true, .rows_copied = rows, .file_id = active };
            }
        } else if (job.rows_copied == null) return error.FileBusy;
    }
    if (!std.mem.eql(u8, &expected, &active)) return error.SourceFileChanged;
    if (request.cancel) {
        if (matching) {
            var stable = entry.value;
            const job = stable.field_rekey.?;
            const candidate: catalog.RetiredGeneration = .{
                .version = job.successor.file_id,
                .keys = .{
                    .file_id = job.successor.file_id,
                    .file_cipher = stable.file_cipher orelse .aes256_gcm,
                    .file_wrapping_key_id = request.file_key_id,
                    .field_wrapping_key_id = request.field_key_id,
                },
                .cancelled_rekey = .{ .operation_id = operation, .source_file_id = expected },
            };
            var scratch = std.heap.ArenaAllocator.init(handle.alloc);
            defer scratch.deinit();
            try stable.appendRetiredFile(scratch.allocator(), entry.value.retired_generations, candidate, secret);
            // Finish the fence release and signed cancellation together.
            // If cleanup later expires, a retry uses that exact record.
            try work.check();
            try fence(source, secret, job.successor.file_id, .release);
            stable.field_rekey = null;
            try tables.replaceProtection(handle, id, stable);
            return .{ .cancelled = true, .file_id = active, .cleanup = cleanupCancelled(handle, id, entry.value, candidate, secret, work) };
        }
        return .{ .cancelled = true, .file_id = active };
    }
    var file_wrapping = authority.disk;
    var field_wrapping = authority.field orelse return error.ProtectedFieldKeyRequired;
    file_wrapping.wrapping_key_id = request.file_key_id;
    field_wrapping.wrapping_key_id = request.field_key_id;
    try file_wrapping.validate();
    try field_wrapping.validate();
    try work.check();
    if (!matching) {
        if ((request.after_rows orelse 0) != 0) return error.SourceFileChanged;
        var admitted = entry.value;
        admitted.enrolled_file_id = active;
        const reservation = try protected.reserve(handle, admitted);
        var plan: catalog.FieldRekey = .{ .operation_id = operation, .source_file_id = active, .successor = reservation.reservation, .file_key_id = request.file_key_id, .field_key_id = request.field_key_id };
        plan.tag = try plan.authenticate(handle.alloc, admitted.policy.id, secret);
        admitted.field_rekey = plan;
        try tables.replaceProtection(handle, id, admitted);
    }
    var job = entry.value.field_rekey.?;
    if (!job.source_fenced) {
        try fence(source, secret, job.successor.file_id, .install);
        job.source_fenced = true;
        job.tag = try job.authenticate(handle.alloc, entry.value.policy.id, secret);
        var frozen = entry.value;
        frozen.field_rekey = job;
        try tables.replaceProtection(handle, id, frozen);
        job = entry.value.field_rekey.?;
    }
    var destination = destinationRecord(entry.value, job);
    {
        const target = try protected.mountNamed(handle, destination, .{ .provision = .{
            .reservation = job.successor,
            .wrappers = .{ .file = &file_wrapping, .field = &field_wrapping },
        } });
        defer target.close();
        const window: values.Table.RekeyWindow = if (request.verified_successor) |verified|
            .{ .sealed_rows = verified.rows_copied }
        else if (request.after_rows) |rows|
            .{ .after_rows = rows }
        else
            .next;
        const progress = switch (source) {
            inline else => |t, kind| page: {
                const successor = @field(target, @tagName(kind));
                try successor.verifyFieldWrapper(secret, job.field_key_id);
                break :page try t.advanceFieldRekey(successor, secret, request.max_rows, window, work);
            },
        };
        try work.check();
        if (!progress.complete) return .{ .rows_copied = progress.rows_copied, .file_id = active };
        const receipt = switch (target) {
            inline else => |t| try t.signedEnrollment(secret),
        };
        try job.successor.confirm(receipt);
        job.rows_copied = progress.rows_copied;
        job.tag = try job.authenticate(handle.alloc, entry.value.policy.id, secret);
        destination.protection.?.field_rekey = job;
        destination.protection.?.enrolled_file_id = receipt.file_id;
        destination.protection.?.enrollment_tag = receipt.tag;
    }
    var scratch = std.heap.ArenaAllocator.init(handle.alloc);
    defer scratch.deinit();
    try tables.rememberRetiredGeneration(scratch.allocator(), entry.value, &destination.protection.?, source, secret);
    const reopened = try protected.mountNamed(handle, destination, .open);
    errdefer reopened.close();
    switch (reopened) {
        inline else => |t| {
            if (!std.mem.eql(u8, &try t.verifiedArchiveFileId(secret), &job.successor.file_id)) return error.SourceFileChanged;
            try t.verifyFieldWrapper(secret, job.field_key_id);
        },
    }
    try fence(source, secret, job.successor.file_id, .verify);
    try work.check();
    if (request.stage_only) {
        reopened.close();
        return .{ .file_id = active, .rows_copied = job.rows_copied.?, .staged_file_id = job.successor.file_id };
    }
    try tables.replaceProtection(handle, id, destination.protection.?);
    handle.protected_owners.getPtr(id).?.* = reopened;
    source.close();
    return .{ .complete = true, .rows_copied = job.rows_copied.?, .file_id = job.successor.file_id };
}

test "field rekey cancellation accepts a cleanup deadline without a copy window" {
    const t = std.testing;
    var request: Request = .{
        .operation_id = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        .expected_file_id = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        .file_key_id = "next-file",
        .field_key_id = "next-field",
        .cancel = true,
    };
    try t.expect((try request.start(t.io)).deadline == null);
    request.copy_limits = .{ .timeout_ms = 10_000 };
    var work = try request.start(t.io);
    try t.expect(work.deadline != null);
    work.deadline.?.ns = std.math.minInt(i96);
    try t.expectError(error.Canceled, work.check());
    try t.expectError(error.Canceled, work.cancellation().check());
    request.copy_limits = .{ .timeout_ms = 1, .max_batch_bytes = 1 };
    try t.expectError(error.InvalidArgument, request.start(t.io));
    request.copy_limits = .{ .timeout_ms = 0 };
    try t.expectError(error.InvalidArgument, request.start(t.io));
    request.copy_limits = .{ .timeout_ms = 1 };
    request.stage_only = true;
    try t.expectError(error.InvalidArgument, request.start(t.io));
}
