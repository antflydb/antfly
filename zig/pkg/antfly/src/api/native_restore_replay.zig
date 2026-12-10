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

const std = @import("std");
const birth = @import("../metadata/native_primary_birth.zig");
const local = @import("antfly_local_sources");
const operation = local.api_operation;
const point = @import("native_point_operations.zig");

pub const path = @import("../internal/routes.zig").native_primary_restore_replay;
pub const max_request_bytes = point.max_write_request_bytes + 16 * 1024;
pub const max_rows = 256;
pub const timeout_ms: u32 = 10_000;
pub const Put = point.WriteRequest.Put;
pub const Position = local.storage_portable_backup.DocumentReplayPosition;

pub const Progress = struct {
    rows: u64 = 0,
    last: ?point.WriteReceipt = null,
    next: Position = .{},
};

pub const Request = struct {
    expected: birth.RestoreRoute.Binding,
    rows: []const Put,

    pub fn validate(self: Request) !void {
        try self.expected.request.validate();
        if (self.rows.len == 0 or self.rows.len > max_rows) return error.InvalidBatchRequest;
    }
};

pub const Port = struct {
    ptr: *anyopaque,
    apply_fn: *const fn (*anyopaque, std.mem.Allocator, Request, operation.RequestContext) anyerror!point.WriteReceipt,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct { apply: @FieldType(Port, "apply_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    pub fn apply(self: Port, alloc: std.mem.Allocator, request: Request, context: operation.RequestContext) !point.WriteReceipt {
        return Boundary.call("apply", self.boundary_dispatch, self.apply_fn, .{ self.ptr, alloc, request, context });
    }
};
