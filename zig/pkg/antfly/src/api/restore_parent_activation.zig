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

//! Private parent-owner activation boundary. The request identifies the
//! pending local fence only; it carries no metadata decision or bearer proof.
//! The receiving leader must fetch its own read-index authority before it
//! proposes the irreversible generation tombstones.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const callback_abi = @import("antfly_local_sources").runtime_callback_abi;
const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;

pub const Request = struct {
    plan_id: [16]u8,
    fence: topology.Fence,
    /// Phase two confirms that metadata durably stored the exact owner receipt.
    /// The owner obtains that proof itself through a fresh read-index request.
    acknowledge: bool = false,
    preparation: ?enum { stage, cancel } = null,
    /// Delivery hint only. The receiver rejoins the current native image and
    /// the exact external parent reservation before accepting the decision.
    native_owner: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = null,
    /// A private generation operation carries only the requested step.
    /// The receiver rebuilds the command from its own fresh catalog read.
    generation_control: ?@import("../metadata/restore_staging.zig").NativeGenerationControl = null,
    /// Only routes to the assigned shard worker. The receiver independently
    /// checks the durable metadata decision before issuing a mutation.
    owner: ?@import("../replication/shard_work_routing.zig").Assignment = null,

    pub fn jsonStringify(self: Request, writer: anytype) @TypeOf(writer.*).Error!void {
        // Keep the existing request shape for Raft and native receivers.
        try @import("../metadata/initial_placement.zig").writePlacementJson(self, writer, &.{ "owner", "generation_control" });
    }

    pub fn validate(self: Request, group_id: u64) !void {
        if (std.mem.allEqual(u8, &self.plan_id, 0) or self.fence.owner_group_id != group_id) return error.InvalidRestoreStaging;
        if (self.generation_control) |action| {
            const native = self.native_owner orelse return error.InvalidRestoreStaging;
            try native.validate();
            if (self.preparation != null or self.acknowledge or self.owner != null or
                self.fence.peer_group_id == group_id or self.fence.peer_group_id == 0 or
                self.fence.transition_id != std.mem.readInt(u64, self.plan_id[0..8], .little) or
                self.fence.attempt != std.mem.readInt(u64, self.plan_id[8..16], .little)) return error.InvalidRestoreStaging;
            if (action.donor() != null) {
                if (self.fence.role != .rewrite_source) return error.InvalidRestoreStaging;
            } else if (self.fence.role != .rewrite_destination) return error.InvalidRestoreStaging;
            _ = try self.fence.encode();
            return;
        }
        // A native schema-only overwrite uses the same private transport,
        // with no caller-supplied command, receipt, or activation capability.
        // An older receiver rejects this role before touching the owner.
        switch (self.fence.role) {
            .truncate_parent => {},
            .backup_snapshot => {
                const previous = self.native_owner orelse return error.InvalidRestoreStaging;
                if (previous.kind != .unlogged or self.preparation == null or self.owner != null or
                    self.fence.peer_group_id != group_id or self.fence.attempt != std.mem.readInt(u64, self.plan_id[8..16], .little))
                    return error.InvalidRestoreStaging;
            },
            else => return error.InvalidRestoreStaging,
        }
        if (self.preparation != null and (self.acknowledge or self.native_owner == null)) return error.InvalidRestoreStaging;
        if (self.native_owner) |descriptor| try descriptor.validate();
        _ = try self.fence.encode();
    }
};

pub const Response = struct {
    /// Binds the exact decision, donor command or installed owner receipt.
    receipt: [32]u8,
};

pub const Port = struct {
    ptr: *anyopaque,
    execute_fn: *const fn (*anyopaque, std.mem.Allocator, []const u8, u64, Request, operation.RequestContext) anyerror!Response,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,
    const VTable = struct { execute_fn: *const fn (*anyopaque, std.mem.Allocator, []const u8, u64, Request, operation.RequestContext) anyerror!Response };
    const BoundaryAbi = callback_abi.Boundary(VTable);

    pub fn execute(self: Port, alloc: std.mem.Allocator, table_name: []const u8, group_id: u64, input: Request, context: operation.RequestContext) !Response {
        try context.ensureActive();
        try input.validate(group_id);
        return BoundaryAbi.call("execute_fn", self.boundary_dispatch, self.execute_fn, .{ self.ptr, alloc, table_name, group_id, input, context });
    }
};
