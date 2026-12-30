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

//! Wire command for the atomic catalog transition from QuePaxa to Raft.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const handoff = @import("../replication/handoff.zig");
pub const readiness = @import("../replication/return_readiness.zig");
const group_ids = @import("antfly_local_sources").common_group_ids;

// Up to 255 destination voters, each with a base64 ML-DSA-87 proof.
pub const max_bytes = 3 * 1024 * 1024;

pub const Command = struct {
    plan: handoff.ReturnPlan,
    scope: readiness.Scope,
    ready: []const readiness.Receipt,

    pub fn validate(self: Command) !void {
        try group_ids.requireDataGroupId(self.plan.target_group);
        if (self.plan.source_group != self.plan.target_group or self.plan.source_epoch != 1 or
            self.scope.metadata_group == 0 or self.scope.table_id == 0 or
            self.scope.target_group != self.plan.target_group or
            !std.mem.eql(u8, &self.scope.metadata_incarnation, &self.plan.source_incarnation) or
            !std.mem.eql(u8, &self.scope.plan_digest, &try self.plan.digest()) or
            self.ready.len != self.plan.target_voters.len)
            return error.InvalidNativeReturnCutover;
        for (self.plan.target_voters) |node| {
            if (std.mem.indexOfScalar(u64, self.plan.source_voters, node) != null) return error.InvalidNativeReturnCutover;
        }
    }

    pub fn destination(self: Command, node: u64) ?*const readiness.Receipt {
        for (self.ready) |*item| if (item.node_id == node) return item;
        return null;
    }

    pub fn decode(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Command) {
        if (bytes.len > max_bytes) return error.InvalidNativeReturnCutover;
        var parsed = try record_reader.parseFromSlice(Command, a, bytes, .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        try parsed.value.validate();
        return parsed;
    }
};
