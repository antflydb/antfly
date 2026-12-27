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

//! One bounded unit of recovery owned by a hosted catalog. Both metadata
//! servers supply the assignment captured at queue admission. The API kernel
//! owns the cursor, transport and transaction participants.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;

const time = @import("antfly_platform").time;
const capture = @import("logical_replication_capture_worker.zig");
const installation = @import("../system_catalog/replication/installation.zig");

pub const Kind = enum { logical_publication, subscription_apply, backup_cohort };

pub const Task = struct {
    kind: Kind,
    context: operation.RequestContext,

    pub fn assignment(self: Task, group: u64) !operation.GroupWorkToken {
        try self.context.ensureActive();
        if (!self.context.setting_admin) return error.Forbidden;
        const owner = self.context.metadata_work orelse return error.NotLeader;
        if (owner.group != group or owner.generation == 0) return error.NotLeader;
        return owner;
    }
};

pub const Driver = struct {
    ptr: *anyopaque,
    run: *const fn (*anyopaque, Task) anyerror!void,

    pub fn init(server: anytype) Driver {
        const Bridge = struct {
            fn run(raw: *anyopaque, job: Task) !void {
                const api: @TypeOf(server) = @ptrCast(@alignCast(raw));
                try api.runCatalogRecovery(job);
            }
        };
        return .{ .ptr = server, .run = Bridge.run };
    }
};

/// Alternate collection and capture while either has work. No scan
/// position crosses a reassignment, even if the same node owns it again.
pub const Publication = struct {
    owner: ?operation.GroupWorkToken = null,
    after: ?installation.Address = null,
    collection_after: ?capture.CollectionCursor = null,
    collection_turn: bool = false,

    pub fn assign(self: *Publication, owner: ?operation.GroupWorkToken) void {
        if (!std.meta.eql(self.owner, owner)) self.* = .{ .owner = owner };
    }

    pub fn advance(self: *Publication, a: std.mem.Allocator, source: anytype, driver: capture.Driver, context: operation.RequestContext) !void {
        try context.ensureActive();
        self.assign(context.metadata_work);
        if (self.owner != null) {
            self.collection_turn = !self.collection_turn;
            if (self.collection_turn) {
                const collected = capture.stepCollection(a, source, driver, &self.collection_after, context) catch |err| switch (err) {
                    error.TableTopologyProtocolUpgradeRequired => false,
                    else => return err,
                };
                if (collected) return;
            }
        }
        try context.ensureActive();
        try capture.step(a, source, driver, &self.after, context);
    }
};

fn resumeDecisions(self: anytype, context: operation.RequestContext) !void {
    const worker = @import("replication_subscription_apply.zig");
    // Bound the burst so active decisions advance promptly without
    // starving the snapshot, WAL and unrelated maintenance workers.
    const slice_end = time.monotonicNs() +| 50 * std.time.ns_per_ms;
    for (0..8) |_| {
        const result = try worker.stepPending(self, self.alloc, &self.subscription_apply_after, context);
        if (result != .advanced or time.monotonicNs() >= slice_end) break;
    }
}

/// Keep every stage bound to the caller's deadline and assignment. One
/// busy decision cannot monopolize WAL capture or pin a canceled snapshot.
pub fn advanceSubscriptions(self: anytype, context: operation.RequestContext) !void {
    try context.ensureActive();
    @import("replication_subscription_apply.zig").stepInitialSnapshot(self, self.alloc, &self.subscription_initial_after, context) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded, error.GroupLeaderUnavailable, error.CatalogGenerationChanged, error.ExternalTransactionDecisionChanged, error.MetadataMutationOutcomeUnknown, error.TableTopologyProtocolUpgradeRequired => {},
        else => std.log.warn("subscription initial snapshot deferred err={s}", .{@errorName(err)}),
    };
    try context.ensureActive();
    resumeDecisions(self, context) catch |err| switch (err) {
        error.Canceled,
        error.DeadlineExceeded,
        error.GroupLeaderUnavailable,
        error.CatalogGenerationChanged,
        error.MetadataMutationOutcomeUnknown,
        error.RaftBatchWriteOutcomeUnknown,
        error.TableTopologyProtocolUpgradeRequired,
        => {},
        else => std.log.warn("subscription apply maintenance deferred err={s}", .{@errorName(err)}),
    };
    try context.ensureActive();
    @import("replication_subscription_apply.zig").stepWal(self, self.alloc, &self.subscription_wal_after, context) catch |err| switch (err) {
        error.Canceled, error.DeadlineExceeded, error.GroupLeaderUnavailable, error.CatalogGenerationChanged, error.ExternalTransactionDecisionChanged, error.MetadataMutationOutcomeUnknown, error.ReplicationCutoverAuthorityLost, error.TableTopologyProtocolUpgradeRequired => {},
        else => std.log.warn("subscription WAL maintenance deferred err={s}", .{@errorName(err)}),
    };
}

test "catalog recovery binds each hosted job to a live group and an internal assignment" {
    const owner = operation.GroupWorkToken{ .group = 7, .node = 5, .generation = 4, .incarnation = @splat(3), .engine = .quepaxa };
    var stopped = std.atomic.Value(bool).init(false);
    inline for (@typeInfo(Kind).@"enum".field_names) |name| {
        var task = Task{ .kind = @field(Kind, name), .context = .{} };
        try std.testing.expectError(error.Forbidden, task.assignment(7));
        task.context.setting_admin = true;
        try std.testing.expectError(error.NotLeader, task.assignment(7));
        task.context.metadata_work = owner;
        try std.testing.expectError(error.NotLeader, task.assignment(9));
        try std.testing.expectEqualDeep(owner, try task.assignment(7));
        task.context.cancellation = .fromAtomic(&stopped);
        stopped.store(true, .release);
        try std.testing.expectError(error.Canceled, task.assignment(7));
        stopped.store(false, .release);
    }
}
