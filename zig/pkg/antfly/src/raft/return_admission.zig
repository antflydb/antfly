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

//! Admit commands by request identity on a Raft replica returned from QuePaxa.
const std = @import("std");
const raft = @import("raft_engine");
const handoff = @import("../replication/handoff.zig");
const request_identity = @import("../replication/request_identity.zig");
const writes = @import("../common/replicated_write.zig");

pub const Invocation = union(enum) {
    admitted: []const u8,
    canonical: []const u8,
};

/// Borrowed durable application verifier for an explicitly authorized shard.
pub const Format = enum { raw, native };

pub const Application = struct {
    format: Format = .raw,
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        verify: *const fn (*anyopaque, u64, u64, [32]u8, u64) anyerror!void,
        outcome: *const fn (*anyopaque, std.mem.Allocator, u64, [32]u8, u128, Invocation) anyerror!?writes.CommandResult,
    };

    pub fn verifyRaftReturn(self: Application, group: u64, cut: u64, plan: [32]u8, applied: u64) !void {
        try self.vtable.verify(self.ptr, group, cut, plan, applied);
    }
};

/// Operator-provisioned plan and its independently approved digest.
pub const NativeAuthorization = struct {
    plan: handoff.ReturnPlan,
    authorized: [32]u8,

    pub fn validate(self: NativeAuthorization) !void {
        if (!std.mem.eql(u8, &try self.plan.digest(), &self.authorized)) return error.ConflictingHandoff;
    }
};

pub const NativeAuthorizations = struct {
    arena: std.heap.ArenaAllocator,
    entries: []const NativeAuthorization,

    pub fn load(alloc: std.mem.Allocator, io: std.Io, path: []const u8) !NativeAuthorizations {
        const encoded = try std.Io.Dir.cwd().readFileAlloc(io, path, alloc, .limited(1024 * 1024));
        defer alloc.free(encoded);
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const scratch = arena.allocator();
        const Item = struct { plan: handoff.ReturnPlan, authorized: []const u8 };
        const supplied = try std.json.parseFromSliceLeaky([]const Item, scratch, encoded, .{ .allocate = .alloc_always });
        const entries = try scratch.alloc(NativeAuthorization, supplied.len);
        for (entries, supplied) |*entry, item| {
            entry.plan = item.plan;
            if (item.authorized.len != 64) return error.ConflictingHandoff;
            _ = std.fmt.hexToBytes(&entry.authorized, item.authorized) catch return error.ConflictingHandoff;
            try entry.validate();
        }
        return .{ .arena = arena, .entries = entries };
    }

    pub fn deinit(self: *NativeAuthorizations) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub const Binding = struct {
    plan: handoff.ReturnPlan,
    authorized: [32]u8,
    application: Application,
};

pub fn validateBindings(bindings: []const Binding) !void {
    for (bindings, 0..) |binding, i| {
        if (binding.plan.identified_rows and binding.application.format != .native) return error.WrongHandoffApplication;
        if (!std.mem.eql(u8, &try binding.plan.digest(), &binding.authorized)) return error.ConflictingHandoff;
        for (bindings[0..i]) |previous| {
            if (previous.plan.target_group == binding.plan.target_group) return error.ConflictingHandoff;
        }
    }
}

/// Holds the lifetime of the mounted WAL. Inspecting a preloaded projection
/// never grants authority to mount a different or ordinary replica root.
pub const Guard = struct {
    alloc: std.mem.Allocator,
    group: u64,
    plan: [32]u8,
    application: Application,
    downstream: ?raft.core.ProposalAdmission,
    identified_rows: bool = false,

    pub fn admission(self: *Guard) raft.core.ProposalAdmission {
        return .{ .ptr = self, .check = check };
    }

    pub fn fromAdmission(value: ?raft.core.ProposalAdmission) ?*Guard {
        const current = value orelse return null;
        if (current.check != &check) return null;
        return @ptrCast(@alignCast(current.ptr));
    }

    pub fn outcome(self: *const Guard, command: writes.Command) !?writes.CommandResult {
        return self.lookup(command.request_id, .{ .admitted = command.bytes });
    }

    pub fn lookup(self: *const Guard, request_id: u128, invocation: Invocation) !?writes.CommandResult {
        return self.application.vtable.outcome(self.application.ptr, self.alloc, self.group, self.plan, request_id, invocation);
    }

    fn check(ptr: *anyopaque, context: raft.core.ProposalAdmission.Context) !void {
        const self: *Guard = @ptrCast(@alignCast(ptr));
        if (context.group_id != self.group) return error.ConflictingHandoff;
        for (context.proposed_entries) |entry| {
            switch (entry.entry_type) {
                // A new member must have a durable guard before it can vote.
                // Only the voters staged by the authorized plan have one.
                .conf_change, .conf_change_v2 => return error.MembershipChangeFenced,
                .normal => if (entry.data.len == 0) continue,
            }
            if (self.application.format == .native and context.origin != .local)
                return error.ReturnRequestIdentityRequired;
            if (try request_identity.RaftRequest.decode(entry.data)) |request| {
                if (self.application.format != .native or !self.identified_rows) return error.IdentifiedBatchUnsupported;
                if (context.request_id != request.id or context.proposed_entries.len != 1)
                    return error.ReturnRequestIdentityRequired;
                if (entry.data.len > @import("../storage/data_raft_projection_wire.zig").max_committed_entry_bytes)
                    return error.InvalidBatchRequest;
                var rows = try @import("../data/raft_batch.zig").decodeReturnedRows(self.alloc, request.admitted);
                defer rows.deinit(self.alloc);
                if (try self.outcome(.{ .request_id = request.id, .bytes = entry.data }) != null)
                    return error.ReturnRequestAlreadyApplied;
                continue;
            }
            if (context.request_id) |id| {
                if (context.proposed_entries.len != 1) return error.ReturnRequestIdentityRequired;
                if (try self.outcome(.{ .request_id = id, .bytes = entry.data }) != null)
                    return error.ReturnRequestAlreadyApplied;
                if (self.application.format == .native) return error.IdentifiedBatchUnsupported;
            } else {
                if (self.application.format != .native or try request_identity.fromAdmitted(entry.data) != null)
                    return error.ReturnRequestIdentityRequired;
            }
        }
        if (self.downstream) |next| try next.check(next.ptr, context);
    }
};
