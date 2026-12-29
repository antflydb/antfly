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

//! Private data-server transport for a reserved split destination.
const std = @import("std");
const local = @import("antfly_local_sources");
const types = local.storage_db_types;
const Context = local.api_operation.RequestContext;

pub const suffix = "/shard-ops/split-import";
pub const max_request_bytes = 16 * 1024 * 1024;

pub const Request = struct {
    table: []const u8,
    catalog: @import("../metadata/api.zig").CatalogIdentity,
    replication: types.SplitReplicationContext,
    checkpoint: ?types.SplitReplicationCheckpoint = null,
    relational_topology: ?local.storage_db_relational_integrity_topology_contract.Command = null,
    writes: []const types.BatchWrite = &.{},
    deletes: []const []const u8 = &.{},

    pub fn batch(self: Request) types.BatchRequest {
        return .{
            .sync_level = .write,
            .split_replication = self.replication,
            .split_checkpoint = self.checkpoint,
            .relational_topology = self.relational_topology,
            .writes = self.writes,
            .deletes = self.deletes,
        };
    }
};

pub const Port = struct {
    ptr: *anyopaque,
    apply_fn: @FieldType(VTable, "apply"),
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct {
        apply: *const fn (*anyopaque, std.mem.Allocator, u64, Request, Context) anyerror!void,
    };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    pub fn apply(self: Port, alloc: std.mem.Allocator, group: u64, request: Request, context: Context) !void {
        return Boundary.call("apply", self.boundary_dispatch, self.apply_fn, .{ self.ptr, alloc, group, request, context });
    }
};
