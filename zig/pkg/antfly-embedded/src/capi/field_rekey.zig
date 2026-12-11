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
const values = @import("../storage/lite/protected_documents.zig");

pub const Request = struct {
    operation_id: []const u8,
    expected_file_id: []const u8,
    file_key_id: []const u8,
    field_key_id: []const u8,
    max_rows: u32 = 128,
    cancel: bool = false,
};

const Result = struct {
    rows_copied: u64 = 0,
    complete: bool = false,
    cancelled: bool = false,
    file_id: [16]u8,

    pub fn jsonStringify(self: Result, writer: anytype) !void {
        try writer.write(.{ .rows_copied = self.rows_copied, .complete = self.complete, .cancelled = self.cancelled, .file_id = std.fmt.bytesToHex(self.file_id, .lower)[0..] });
    }
};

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
    if (request.max_rows == 0 or request.max_rows > 256) return error.InvalidArgument;
    inline for (.{ request.file_key_id, request.field_key_id }) |id| try @import("../common/secret_contract.zig").validateName(id);
    const operation = try decodeId(request.operation_id);
    const expected = try decodeId(request.expected_file_id);
    const source = try tables.getProtected(handle, name);
    const id = handle.embedded_table_records.get(name).?;
    const entry = handle.protected_records.getPtr(id).?;
    try authority.verifyCatalogEnrollment(entry.value);
    const active = switch (source) {
        inline else => |t| try t.confirmEnrollment(secret),
    };
    var matching = false;
    if (entry.value.field_rekey) |job| {
        matching = std.mem.eql(u8, &operation, &job.operation_id);
        if (matching) {
            if (!std.mem.eql(u8, &job.source_file_id, &expected) or
                !std.mem.eql(u8, job.file_key_id, request.file_key_id) or
                !std.mem.eql(u8, job.field_key_id, request.field_key_id)) return error.InvalidProtectedFieldPolicy;
            if (job.rows_copied) |rows| {
                if (request.cancel or !std.mem.eql(u8, &job.successor.file_id, &active)) return error.InvalidProtectedFieldPolicy;
                return .{ .complete = true, .rows_copied = rows, .file_id = active };
            }
        } else if (job.rows_copied == null) return error.FileBusy;
    }
    if (!std.mem.eql(u8, &expected, &active)) return error.SourceFileChanged;
    if (request.cancel) {
        if (matching) {
            var stable = entry.value;
            try fence(source, secret, stable.field_rekey.?.successor.file_id, .release);
            stable.field_rekey = null;
            try tables.replaceProtection(handle, id, stable);
        }
        return .{ .cancelled = true, .file_id = active };
    }
    var file_wrapping = authority.disk;
    var field_wrapping = authority.field orelse return error.ProtectedFieldKeyRequired;
    file_wrapping.wrapping_key_id = request.file_key_id;
    field_wrapping.wrapping_key_id = request.field_key_id;
    try file_wrapping.validate();
    try field_wrapping.validate();
    if (!matching) {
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
        const progress = switch (source) {
            inline else => |t, kind| page: {
                const successor = @field(target, @tagName(kind));
                try successor.verifyFieldWrapper(secret, job.field_key_id);
                break :page try t.copyFieldRekeyPage(successor, secret, request.max_rows);
            },
        };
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
    try tables.replaceProtection(handle, id, destination.protection.?);
    handle.protected_owners.getPtr(id).?.* = reopened;
    source.close();
    return .{ .complete = true, .rows_copied = job.rows_copied.?, .file_id = job.successor.file_id };
}
