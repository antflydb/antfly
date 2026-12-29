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
const catalog = @import("../api/table_catalog.zig");
const metadata = @import("../metadata/api.zig");
const topology = @import("antfly_local_sources").common_topology_records;

/// Only abort-only discovery reads use this classification. An ambiguous
/// proposal is not a read retry and must retain its ordinary outcome handling.
pub fn isDeferredRead(err: anyerror) bool {
    return switch (err) {
        error.StorageBusy, error.StorageReadTemporarilyUnavailable, error.ReadUnavailable, error.NotLeader, error.GroupLeaderUnavailable, error.Timeout, error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout, error.ResourceBudgetExceeded => true,
        else => false,
    };
}

// The runtime and its linked consumer both import this module.
const implementation_tests = if (@hasDecl(@import("antfly_source_root"), "consumer_tests_only") and
    @import("antfly_source_root").consumer_tests_only) struct {} else struct {
    test "graph endpoint cleanup defers bounded read pressure without hiding corruption or mutation uncertainty" {
        try checkDeferredReads();
    }
    test "leann replication skips both pending shards and resumes after timeline activation" {
        const alloc = std.testing.allocator;
        const realm: [32]u8 = @splat('a');
        var tables = [_]topology.TableRecord{
            .{ .table_id = 7, .name = "events", .requires_statement_timeline = true },
            .{ .table_id = 8, .name = "legacy", .indexes_json = "{\"v\":{\"type\":\"embeddings\",\"algorithm\":\"leann\"}}" },
        };
        var ranges = [_]topology.RangeRecord{
            .{ .table_id = 7, .group_id = 11, .start_key = "", .end_key = "m" },
            .{ .table_id = 7, .group_id = 12, .start_key = "m" },
            .{ .table_id = 8, .group_id = 13, .start_key = "" },
        };
        var round: Sweep.Round = .{};
        defer round.deinit();
        var sweep: Sweep = .{};
        defer sweep.deinit();
        for ([_]bool{ false, true }) |active| {
            if (active) tables[0].statement_timeline = try topology.TableRecord.StatementTimeline.derive(realm, 7, 1);
            sweep.generation = try catalog.RoutingGeneration.create(alloc, .{
                .metadata_group_id = 1,
                .metadata_incarnation = realm,
                .catalog_revision = if (active) 2 else 1,
                .tables = &tables,
                .ranges = &ranges,
            }, .{});
            var jobs: usize = 0;
            while (try sweep.next(&round, alloc, catalog.emptyCatalogSource(), null)) |visit| {
                try std.testing.expectEqual(0, visit.table.?.indexes_json.len);
                const eligible = visit.leannTable() != null;
                try std.testing.expectEqual(active or visit.range.table_id == 8, eligible);
                if (eligible) jobs += 1;
            }
            try std.testing.expectEqual(@as(usize, if (active) 3 else 1), jobs);
            try std.testing.expect(sweep.generation == null);
        }
    }
    test "graph endpoint cleanup routing retains one capture for ten thousand groups and refreshes topology" {
        try checkRoutingSweep();
    }
};
comptime {
    if (@import("builtin").is_test) _ = implementation_tests;
}

fn checkDeferredReads() !void {
    for ([_]anyerror{ error.StorageBusy, error.StorageReadTemporarilyUnavailable, error.ReadUnavailable, error.NotLeader, error.GroupLeaderUnavailable, error.Timeout, error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout, error.ResourceBudgetExceeded }) |err| try std.testing.expect(isDeferredRead(err));
    for ([_]anyerror{ error.InvalidCatalogRecord, error.OutOfMemory, error.MetadataMutationOutcomeUnknown, error.InvalidReplicatedBatch }) |err| try std.testing.expect(!isDeferredRead(err));
}

/// A bounded worker round resumes this immutable routing generation rather
/// than recapturing or searching the catalog for every visited group.
pub const Sweep = struct {
    generation: ?*catalog.RoutingGeneration = null,
    cursor: usize = 0,
    retry_at_ns: u64 = 0,

    /// The four maintenance workers on one server discover work from the
    /// same eventual catalog. Share its first acquisition in this control
    /// round only. Each sweep keeps its own position and retained reference.
    /// This view never grants write authority.
    pub const Round = struct {
        generation: ?*catalog.RoutingGeneration = null,
        retry_at_ns: u64 = 0,

        pub fn deinit(self: *Round) void {
            if (self.generation) |generation| generation.release();
            self.* = .{};
        }
    };

    pub fn roundDeadline(self: *Sweep, round: *const Round, now_ns: u64) ?u64 {
        // A failed discovery should yield to foreground work. A worker
        // already visiting a retained generation can still make progress.
        if (self.generation == null) self.retry_at_ns = @max(self.retry_at_ns, round.retry_at_ns);
        if (now_ns < self.retry_at_ns) return null;
        return now_ns +| 100 * std.time.ns_per_ms;
    }

    pub const Visit = struct {
        range: topology.RangeRecord,
        table: ?topology.TableRecord,

        // The compact projection omits indexes, but preserves the CREATE
        // activation gate. A planner cannot read an unactivated owner.
        // The next generation revisits it without changing other sweeps.
        pub fn leannTable(visit: *const Visit) ?*const topology.TableRecord {
            if (visit.table) |*record| {
                if (!record.awaitingStatementTimeline()) return record;
            }
            return null;
        }
    };

    pub fn deinit(self: *Sweep) void {
        if (self.generation) |generation| generation.release();
        self.* = .{};
    }

    fn capture(alloc: std.mem.Allocator, source: catalog.CatalogSource, deadline: ?u64) !*catalog.RoutingGeneration {
        if (source.vtable.acquire_routing_generation) |acquire| return acquire(source.ptr, source.budget(deadline), false);
        const routing = try source.routingSource();
        var snapshot = try routing.eventualSnapshot(deadline);
        defer snapshot.deinit();
        return catalog.RoutingGeneration.create(alloc, snapshot.value, source.budget(deadline));
    }

    pub fn containsTable(self: *const Sweep, table_id: u64) bool {
        const generation = self.generation orelse return false;
        return generation.indexed.table_id_indexes.get(table_id) != null;
    }

    /// Inspect the retained generation without consuming a visit or
    /// refreshing a potentially different generation at a slice boundary.
    pub fn nextBelongsTo(self: *const Sweep, table_id: u64) bool {
        const generation = self.generation orelse return false;
        const ranges = generation.indexed.snapshot.value.ranges;
        return self.cursor < ranges.len and ranges[self.cursor].table_id == table_id;
    }

    pub fn exhausted(self: *const Sweep) bool {
        const generation = self.generation orelse return false;
        return self.cursor == generation.indexed.snapshot.value.ranges.len;
    }

    /// Release the generation at a dispatch boundary after the caller has
    /// finished using its last borrowed visit. A full slice ending exactly
    /// at the last range should not require a separate empty dispatch.
    pub fn finishIfExhausted(self: *Sweep) bool {
        if (!self.exhausted()) return false;
        self.deinit();
        return true;
    }

    /// Returned strings are borrowed until the next call that ends the sweep.
    /// Null marks its end; the following call captures the current topology.
    pub fn next(self: *Sweep, round: *Round, alloc: std.mem.Allocator, source: catalog.CatalogSource, deadline: ?u64) !?Visit {
        if (self.generation == null) {
            if (round.generation == null) {
                round.generation = capture(alloc, source, deadline) catch |err| {
                    if (isDeferredRead(err)) {
                        round.retry_at_ns = source.budget(null).nowNs() +| std.time.ns_per_s;
                        self.retry_at_ns = round.retry_at_ns;
                    }
                    return err;
                };
            }
            self.generation = round.generation;
            self.generation.?.retain();
        }
        const indexed = &self.generation.?.indexed;
        const snapshot = indexed.snapshot.value;
        if (self.finishIfExhausted()) return null;
        const range = snapshot.ranges[self.cursor];
        self.cursor += 1;
        return .{ .range = range, .table = if (indexed.table_id_indexes.get(range.table_id)) |index| snapshot.tables[index] else null };
    }
};

fn checkRoutingSweep() !void {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const ranges = try arena.allocator().alloc(topology.RangeRecord, 10_000);
    for (ranges, 0..) |*range, i| range.* = .{
        .table_id = 7,
        .group_id = @intCast(ranges.len - i),
        .start_key = if (i == 0) "" else try std.fmt.allocPrint(arena.allocator(), "{d:0>5}", .{i}),
        .end_key = if (i + 1 == ranges.len) null else try std.fmt.allocPrint(arena.allocator(), "{d:0>5}", .{i + 1}),
    };
    var initial_tables = [_]topology.TableRecord{.{ .table_id = 7, .name = "facts" }};
    const initial = try catalog.RoutingGeneration.create(alloc, .{ .tables = &initial_tables, .ranges = ranges }, .{});
    defer initial.release();
    var replacement_tables = [_]topology.TableRecord{.{ .table_id = 9, .name = "new" }};
    var replacement_ranges = [_]topology.RangeRecord{.{ .table_id = 9, .group_id = 20_000, .start_key = "" }};
    const replacement = try catalog.RoutingGeneration.create(alloc, .{ .tables = &replacement_tables, .ranges = &replacement_ranges }, .{});
    defer replacement.release();
    const Provider = struct {
        current: *catalog.RoutingGeneration,
        captures: usize = 0,
        fail_capture: ?anyerror = null,
        fn acquire(ptr: *anyopaque, _: catalog.RoutingBudget, authoritative: bool) !*catalog.RoutingGeneration {
            try std.testing.expect(!authoritative);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.captures += 1;
            if (self.fail_capture) |err| return err;
            self.current.retain();
            return self.current;
        }
        fn admin(_: *anyopaque) !metadata.AdminSnapshot {
            return error.UnexpectedAdminSnapshot;
        }
        fn freeAdmin(_: *anyopaque, _: *metadata.AdminSnapshot) void {
            unreachable;
        }
    };
    var provider = Provider{ .current = initial };
    const source = catalog.CatalogSource{ .ptr = &provider, .vtable = &.{ .admin_snapshot = Provider.admin, .free_admin_snapshot = Provider.freeAdmin, .acquire_routing_generation = Provider.acquire } };
    var round: Sweep.Round = .{};
    defer round.deinit();
    var sweep = Sweep{};
    defer sweep.deinit();
    var sibling = Sweep{};
    defer sibling.deinit();
    var seen = try alloc.alloc(bool, ranges.len);
    defer alloc.free(seen);
    @memset(seen, false);
    var count: usize = 0;
    try std.testing.expect(!sweep.nextBelongsTo(7));
    while (try sweep.next(&round, alloc, source, null)) |visit| {
        try std.testing.expect(sweep.containsTable(7));
        try std.testing.expectEqual(count + 1 < ranges.len, sweep.nextBelongsTo(7));
        try std.testing.expect(!sweep.nextBelongsTo(8));
        try std.testing.expectEqualStrings("facts", visit.table.?.name);
        const index = visit.range.group_id - 1;
        try std.testing.expect(!seen[index]);
        seen[index] = true;
        count += 1;
        // Topology replacement halfway through must not reset or skip work.
        if (count == 5000) {
            provider.current = replacement;
            const first = (try sibling.next(&round, alloc, source, null)).?;
            try std.testing.expectEqualStrings("facts", first.table.?.name);
            try std.testing.expectEqual(@as(usize, 1), sibling.cursor);
        }
        try std.testing.expectEqual(@as(usize, 1), provider.captures);
    }
    round.deinit();
    try std.testing.expectEqual(ranges.len, count);
    // A later round can use a newer view while the slow sweep still owns
    // the old one. Losing the new read never cancels the retained pass.
    try std.testing.expectEqual(@as(usize, 2), initial.refs.load(.acquire));
    const next = (try sweep.next(&round, alloc, source, null)).?;
    try std.testing.expectEqual(@as(u64, 20_000), next.range.group_id);
    try std.testing.expectEqualStrings("new", next.table.?.name);
    try std.testing.expect(!sweep.containsTable(7));
    try std.testing.expect(sweep.containsTable(9));
    try std.testing.expectEqual(@as(usize, 2), provider.captures);
    // The single replacement range fills a dispatch exactly.
    try std.testing.expect(!sweep.nextBelongsTo(next.range.table_id));
    try std.testing.expect(sweep.finishIfExhausted());
    try std.testing.expect(!sweep.finishIfExhausted());
    try std.testing.expect(!sweep.containsTable(9));
    // The new round still owns the shared generation. A sibling remains
    // on the old generation while this sweep and its round shut down.
    try std.testing.expectEqual(@as(usize, 2), replacement.refs.load(.acquire));
    sweep.deinit();
    round.deinit();
    try std.testing.expectEqual(@as(usize, 1), replacement.refs.load(.acquire));
    try std.testing.expectEqual(@as(usize, 2), initial.refs.load(.acquire));
    provider.fail_capture = error.CatalogRoutingSnapshotTimeout;
    try std.testing.expectError(error.CatalogRoutingSnapshotTimeout, sweep.next(&round, alloc, source, null));
    try std.testing.expect(sweep.roundDeadline(&round, sweep.retry_at_ns - 1) == null);
    try std.testing.expect(sweep.roundDeadline(&round, sweep.retry_at_ns) != null);
    var blocked: Sweep = .{};
    defer blocked.deinit();
    const before_retry = sweep.retry_at_ns - 1;
    try std.testing.expect(blocked.roundDeadline(&round, before_retry) == null);
    try std.testing.expectEqual(sweep.retry_at_ns, blocked.retry_at_ns);
    try std.testing.expect(sibling.roundDeadline(&round, before_retry) != null);
    const retained = (try sibling.next(&round, alloc, source, null)).?;
    try std.testing.expectEqualStrings("facts", retained.table.?.name);
    try std.testing.expectEqual(@as(usize, 3), provider.captures);
    sibling.deinit();
    try std.testing.expectEqual(@as(usize, 1), initial.refs.load(.acquire));

    round.deinit();
    provider.fail_capture = error.InvalidCatalogRecord;
    try std.testing.expectError(error.InvalidCatalogRecord, sibling.next(&round, alloc, source, null));
    try std.testing.expectEqual(@as(u64, 0), round.retry_at_ns);
    provider.fail_capture = null;
    try std.testing.expect(blocked.roundDeadline(&round, before_retry) == null);
    try std.testing.expect(blocked.roundDeadline(&round, before_retry + 1) != null);
    const refreshed = (try blocked.next(&round, alloc, source, null)).?;
    try std.testing.expectEqualStrings("new", refreshed.table.?.name);
}
