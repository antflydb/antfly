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

//! Private admission contract for identified document writes that need DAG coordination.
const std = @import("std");
const local = @import("antfly_local_sources");
const metadata = @import("../metadata/api.zig");
const types = local.storage_db_types;

pub const Claim = enum { ordinary_applied, graph_reserved };

pub const Port = struct {
    ptr: *anyopaque,
    claim_fn: *const fn (*anyopaque, std.mem.Allocator, metadata.CatalogRouteFence, []const u8, types.BatchRequest, types.CancellationToken, u128) anyerror!Claim,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    pub const VTable = struct { claim: @FieldType(Port, "claim_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    pub fn claim(self: Port, alloc: std.mem.Allocator, fence: metadata.CatalogRouteFence, table: []const u8, batch: types.BatchRequest, id: u128, context: local.api_operation.RequestContext) !Claim {
        try context.ensureActive();
        try fence.validate();
        if (fence.route.execution != .replicated or fence.protocol == metadata.CatalogRouteFence.decision_protocol) return error.InvalidCatalogRouteFence;
        if (id == 0 or table.len == 0 or table.len > 1024 or batch.sync_level != .write or !batch.hasOnlyOrdinaryDocumentEffects()) return error.InvalidBatchRequest;
        var bounded = fence;
        bounded.admission_deadline_ns = context.deadline_ns;
        bounded.admission_deadline_io = context.deadline_io;
        bounded.admission_cancellation = context.cancellation;
        return Boundary.call("claim", self.boundary_dispatch, self.claim_fn, .{ self.ptr, alloc, bounded, table, batch, context.cancellation, id });
    }
};

pub fn parseRequestId(encoded: []const u8) !u128 {
    if (encoded.len != 32) return error.InvalidBatchRequest;
    for (encoded) |byte| if (!std.ascii.isHex(byte)) return error.InvalidBatchRequest;
    const id = std.fmt.parseInt(u128, encoded, 16) catch return error.InvalidBatchRequest;
    if (id == 0) return error.InvalidBatchRequest;
    return id;
}
