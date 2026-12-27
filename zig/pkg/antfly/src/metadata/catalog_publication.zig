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

//! Run schema validation and relational index work on a single bounded
//! scheduling lane. The engine supplies the live authority and data routes.
//! A queued job cannot be re-bound to a newer owner at publication time.
const std = @import("std");
const index = @import("relational_index/worker.zig");
const validation = @import("schema_validation/coordinator.zig");
const resources = @import("antfly_local_sources").storage_resource_manager;
const time = @import("antfly_platform").time;

pub const Scheduler = struct {
    indices: index.Coordinator = .{},
    schema: validation.Coordinator = .{},

    pub fn deinit(self: *Scheduler, io: std.Io) void {
        self.indices.deinit(io);
    }

    pub fn suspendAssignment(self: *Scheduler, io: std.Io) bool {
        self.indices.clearAssignment(io);
        self.schema = .{};
        return false;
    }

    fn prepareAssignment(self: *Scheduler, io: std.Io, observed: ?index.Authority) bool {
        const current = observed orelse return self.suspendAssignment(io);
        if (self.indices.authority == null or !std.meta.eql(self.indices.authority.?, current)) {
            // A follower may have missed the entire intervening assignment.
            // Rewind cursors even if the same node owns the same incarnation.
            _ = self.suspendAssignment(io);
        }
        // The index coordinator reacquires the authority under its own
        // lock before dispatch. This observation cannot authorize publication.
        return true;
    }

    /// The caller serializes scheduling. The job coordinator may drop its
    /// lock for RPCs and must validate the captured lease again on return.
    pub fn step(
        self: *Scheduler,
        io: std.Io,
        a: std.mem.Allocator,
        group: u64,
        manager: ?*resources.ResourceManager,
        schema_host: anytype,
        index_host: anytype,
        transport: anytype,
    ) !bool {
        if (!self.prepareAssignment(io, try index_host.currentAuthority())) return false;
        var schema_error: ?anyerror = null;
        const schema_advanced = self.schema.step(a, group, schema_host, time.monotonicNs()) catch |err| blk: {
            schema_error = err;
            break :blk false;
        };
        // A pending schema job must not starve unrelated index work. Both
        // hosts independently fence publication against their captured owner.
        const index_advanced = try self.indices.step(io, a, manager, index_host, transport, time.monotonicNs());
        if (schema_error) |err| if (!validation.isDeferred(err)) return err;
        return schema_advanced or index_advanced;
    }

    fn deferred(err: anyerror) bool {
        return validation.isDeferred(err) or switch (err) {
            error.NotLeader,
            error.UnsupportedNativeIndexOwner,
            error.GenerationAdmissionPending,
            error.MetadataSnapshotUnavailable,
            error.TopologyChanged,
            error.GroupLeaderUnavailable,
            error.NoAvailableReplica,
            error.PrivateIndexRootRecoveryRequired,
            => true,
            else => false,
        };
    }

    pub fn run(self: *Scheduler, io: std.Io, stop: *const std.atomic.Value(bool), driver: anytype, comptime advance: anytype) void {
        var last_error: ?anyerror = null;
        while (!stop.load(.acquire)) {
            const advanced = advance(driver, self, io) catch |err| blk: {
                if (err == error.Canceled or err == error.Cancelled) io.checkCancel() catch return;
                if (err == error.NotLeader) _ = self.suspendAssignment(io);
                if (!deferred(err) and (last_error == null or last_error.? != err))
                    std.log.warn("metadata publication deferred err={s}", .{@errorName(err)});
                last_error = err;
                break :blk false;
            };
            if (advanced) {
                last_error = null;
                continue;
            }
            if (stop.load(.acquire)) return;
            io.sleep(.fromMilliseconds(250), .awake) catch return;
        }
    }
};

test "catalog publication preserves renewals and forgets work after ownership returns" {
    const io = std.testing.io;
    const incarnation: [32]u8 = @splat(0x3d);
    var lease = @import("reconcile_lease.zig").Stats{
        .held_by_local = true,
        .owner_node_id = 4,
        .acquisition_count = 7,
        .expires_at_ms = 100,
        .enabled = true,
    };
    const raft = index.Authority.metadataLease(incarnation, 1, 4, 19, lease, 10).?;
    lease.expires_at_ms += 100;
    try std.testing.expectEqualDeep(raft, index.Authority.metadataLease(incarnation, 1, 4, 19, lease, 11).?);
    lease.acquisition_count += 1;
    const returned = index.Authority.metadataLease(incarnation, 1, 4, 19, lease, 12).?;
    const qp = index.Authority.metadataQuePaxa(.{ .group = 1, .node = 4, .engine = .quepaxa, .generation = 19, .incarnation = incarnation });
    const next = index.Authority.metadataQuePaxa(.{ .group = 1, .node = 4, .engine = .quepaxa, .generation = 21, .incarnation = incarnation });
    for ([_]index.Authority{ raft, qp }, [_]index.Authority{ returned, next }) |initial, resumed| {
        var scheduler: Scheduler = .{};
        defer scheduler.deinit(io);
        scheduler.indices.authority = initial;
        scheduler.indices.after_table = 51;
        scheduler.indices.discover_at_ns = 71;
        scheduler.indices.prefer_discovery = false;
        scheduler.schema.idle_until_ns = 81;
        try std.testing.expect(scheduler.prepareAssignment(io, initial));
        try std.testing.expectEqual(@as(u64, 51), scheduler.indices.after_table);
        try std.testing.expectEqual(@as(u64, 81), scheduler.schema.idle_until_ns);

        try std.testing.expect(scheduler.prepareAssignment(io, resumed));
        try std.testing.expectEqual(null, scheduler.indices.authority);
        try std.testing.expectEqual(@as(u64, 0), scheduler.indices.after_table);
        try std.testing.expectEqual(@as(u64, 0), scheduler.indices.discover_at_ns);
        try std.testing.expect(scheduler.indices.prefer_discovery);
        try std.testing.expectEqual(@as(u64, 0), scheduler.schema.idle_until_ns);

        scheduler.indices.authority = resumed;
        scheduler.schema.idle_until_ns = 91;
        var restored = resumed;
        restored.metadata_incarnation[0] ^= 1;
        try std.testing.expect(scheduler.prepareAssignment(io, restored));
        try std.testing.expectEqual(@as(u64, 0), scheduler.schema.idle_until_ns);
        scheduler.indices.authority = restored;
        try std.testing.expect(!scheduler.prepareAssignment(io, null));
        try std.testing.expectEqual(null, scheduler.indices.authority);
    }
}
