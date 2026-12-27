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

//! An eligible feed is only a candidate for resetting an exhausted grant.
//! The catalog checks current evidence at the commit boundary, even when
//! an older gateway reports a pressure hint.
const std = @import("std");
const operation = @import("antfly_local_sources").api_operation;
const Context = operation.RequestContext;
const feed = @import("changefeed_control.zig");
const pressure = @import("../api/changefeed_pressure.zig");
const session = @import("catalog_session.zig");

pub const Scan = struct {
    after: ?feed.Id = null,
    next_ns: u64 = 0,

    pub fn step(self: *Scan, svc: anytype, now: u64, now_ns: u64, context: Context) !void {
        if (now == 0 or now_ns < self.next_ns) return;
        try context.ensureActive();
        self.next_ns = now_ns +| 5 * std.time.ns_per_s;
        try svc.ensureLinearizableReadWithContext(context);
        const store = svc.projectedStore() orelse return error.MissingMetadataStore;
        const page = try store.scanChangefeedCandidates(svc.alloc, svc.metadata_group_id, now, self.after, true);
        try self.visit(page, svc, now, now_ns, context, inspect);
    }

    fn visit(self: *Scan, page: feed.MaintenanceScan, svc: anytype, now: u64, now_ns: u64, context: Context, comptime run: anytype) !void {
        for (page.items()) |id| {
            try context.ensureActive();
            try session.validateWorkAuthority(svc, context);
            // One blocked store must not starve the rest of the page. An
            // uncertain reset is observed from durable state on the next scan.
            self.after = id;
            run(svc, id, now, context) catch |err| switch (@as(anyerror, err)) {
                error.ChangefeedConflict,
                error.ChangefeedResynchronizationRequired,
                error.HistoryResynchronizationRequired,
                error.HistoryConsumerConflict,
                error.MetadataMutationNotApplied,
                error.TopologyChanged,
                error.NoPressureReadTarget,
                => continue,
                else => return err,
            };
        }
        self.after = page.next;
        if (page.next != null) self.next_ns = now_ns +| std.time.ns_per_s;
    }
};

fn inspect(svc: anytype, id: feed.Id, now: u64, context: Context) !void {
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const a = svc.alloc;
    const bytes = try store.getChangefeedControl(a, svc.metadata_group_id, id);
    defer a.free(bytes);
    var parsed = try feed.parse(a, bytes);
    defer parsed.deinit();
    const state = parsed.value;
    if (!std.mem.eql(u8, &id, &state.id)) return error.ChangefeedCorrupt;
    if (!state.needsPressureProbe(now)) return;
    const definition = state.definition.?;
    const write = feed.Write{
        .id = id,
        .authority = state.authority,
        .owner = definition.owner,
        .authorization = definition.authorization,
        .expected_revision = state.revision,
        .expected_epoch = state.epoch,
        .mutation = .{ .reset = .quota },
    };
    try svc.resetChangefeedPressure(state, write, now, context);
}

/// Both engines use the same signed peer transport, bounded by the original
/// deadline, to read the physical grant at the catalog route.
pub fn observe(
    svc: anytype,
    source: @import("../api/table_catalog.zig").CatalogSource,
    transport: @import("managed_cohort_coordinator.zig").ReplicaTransport,
    a: std.mem.Allocator,
    state: feed.State,
    now: u64,
    input: Context,
) !?pressure.Observation {
    if (!state.needsPressureProbe(now)) return null;
    const context = try input.platformDeadline();
    var snapshot = try svc.adminSnapshotWithBudget(.{ .deadline_ns = context.deadline_ns });
    defer svc.freeAdminSnapshot(&snapshot);
    var peers = pressure.PeerSource{
        .snapshot = &snapshot,
        .credentials = .{
            .secret = transport.secret orelse return error.MissingInternalServiceAuth,
            .issuer = transport.issuer orelse return error.MissingInternalServiceAuth,
        },
        .transport = transport.executor,
    };
    return pressure.probe(source, .{ .ptr = &peers, .read_fn = pressure.PeerSource.read }, &peers, a, state, now, context);
}

test "catalog maintenance pressure scan keeps the original assignment and advances past a blocked destination" {
    const Fixture = struct {
        current: operation.GroupWorkToken,
        seen: usize = 0,
        fail: bool = true,

        pub fn acquireCatalogWork(self: *@This(), _: Context) !operation.GroupWorkToken {
            return self.current;
        }

        fn run(self: *@This(), id: feed.Id, _: u64, request: Context) !void {
            try std.testing.expectEqualDeep(self.current, request.metadata_work.?);
            self.seen += 1;
            if (id[0] == 1) return error.NoPressureReadTarget;
            if (self.fail) return error.MetadataMutationOutcomeUnknown;
        }
    };
    inline for (.{ .raft, .quepaxa }) |engine| {
        var svc = Fixture{ .current = .{ .engine = engine, .group = 1, .node = 2, .incarnation = @splat(6), .generation = 5 } };
        const context = Context{ .metadata_work = svc.current };
        var scan = Scan{};
        var page = feed.MaintenanceScan{ .count = 3, .next = @splat(4) };
        for (0..3) |i| page.ids[i] = @splat(@intCast(i + 1));
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, scan.visit(page, &svc, 1, 10, context, Fixture.run));
        try std.testing.expectEqualDeep(page.ids[1], scan.after.?);
        try std.testing.expectEqual(@as(usize, 2), svc.seen);
        svc.current.generation += 2;
        try std.testing.expectError(error.NotLeader, scan.visit(page, &svc, 1, 11, context, Fixture.run));
        try std.testing.expectEqual(@as(usize, 2), svc.seen);
        // A sparse page advances its exclusive cursor too.
        page.count = 0;
        try scan.visit(page, &svc, 1, 12, .{ .metadata_work = svc.current }, Fixture.run);
        try std.testing.expectEqualDeep(page.next, scan.after);
        try std.testing.expectEqual(@as(u64, 12 + std.time.ns_per_s), scan.next_ns);
    }
}
