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

//! Post-commit convergence across local catalog sessions and data gateways.
//! Each driver owns its snapshots and the proof for the first observation.
//! Subsequent projection waits cannot change the original submission result.
const std = @import("std");
const metadata_api = @import("api.zig");
const metadata_table_manager = @import("table_manager.zig");
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;
const indexes_api = @import("../api/indexes.zig");
const json_helpers = @import("antfly_local_sources").api_json_helpers;

pub const LifecycleReconcileHook = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        run: *const fn (ptr: *anyopaque) anyerror!void,
    };

    pub fn run(self: LifecycleReconcileHook) !void {
        try self.vtable.run(self.ptr);
    }
};

pub const TableLifecycleExpectation = enum {
    present,
    absent,
};

pub const TableProjectionExpectation = struct {
    schema_json: ?[]const u8 = null,
    indexes_json: ?[]const u8 = null,
};

pub fn runRequestedLifecycleReconcile(optional_hook: ?LifecycleReconcileHook, requested: *std.atomic.Value(bool)) !void {
    const hook = optional_hook orelse return;
    if (!requested.swap(false, .acq_rel)) return;
    hook.run() catch |err| {
        // Consuming a wake is not completing its durable work. Preserve it for
        // the next scheduled control round without spinning or requiring new
        // external catalog activity to recover from temporary unavailability.
        requested.store(true, .release);
        return err;
    };
}

fn runPostMutationRound(svc: anytype) !void {
    // The production HTTP service has a dedicated Raft ticker, so this path
    // must not become a second clock owner. The in-process service used by
    // embedded callers and tests owns its Raft clock and must run the complete
    // round to make the accepted proposal observable.
    if (comptime @hasDecl(@TypeOf(svc.*), "runControlRoundOnly")) {
        try svc.runControlRoundOnly();
    } else {
        try svc.runRound();
    }
}

/// The mutation method is the commit boundary. This round only accelerates
/// projection/reconciliation and therefore cannot revoke an acknowledged
/// commit or its exact stamp when authority moves immediately afterward.
pub fn afterCommit(svc: anytype, name: []const u8) void {
    runPostMutationRound(svc) catch |err| {
        if (comptime @hasDecl(@TypeOf(svc.*), "requestLifecycleReconcile")) svc.requestLifecycleReconcile();
        std.log.warn("catalog mutation committed, scheduling reconciliation operation={s} err={s}", .{ name, @errorName(err) });
    };
}

pub const Demand = union(enum) {
    lifecycle: TableLifecycleExpectation,
    projection: TableProjectionExpectation,

    pub fn matches(self: Demand, snapshot: *const metadata_api.AdminSnapshot, name: []const u8, scope: enum { local, routed }) bool {
        const record = findProjectedTableByName(snapshot.tables, name);
        switch (self) {
            .lifecycle => |expected| {
                if (expected == .absent) return record == null;
                const table = record orelse return false;
                // Object tables do not have native ranges.
                return table.storage.engine == .object or tableRangesReady(snapshot, table.table_id, scope == .routed);
            },
            .projection => |expected| {
                const table = record orelse return false;
                if (expected.schema_json) |schema| {
                    if (!schemaEqual(table.schema_json, schema)) return false;
                }
                if (expected.indexes_json) |indexes| {
                    if (!indexesEqual(table.indexes_json, indexes)) return false;
                }
                return true;
            },
        }
    }
};

pub const Budget = struct {
    timeout_ns: u64 = 30 * std.time.ns_per_s,
    interval_ns: u64 = 10 * std.time.ns_per_ms,
};

/// An observation must release all borrowed state before waiting for progress.
/// The first call must complete its read barrier or return the error. No
/// caller may quietly replace a failed fence with a stale cache lookup.
pub fn wait(driver: anytype, name: []const u8, demand: Demand, budget: Budget) !void {
    const deadline = driver.nowNs() +| budget.timeout_ns;
    var first = true;
    while (true) {
        if (try driver.observe(name, demand, first)) return;
        first = false;
        const remaining = deadline -| driver.nowNs();
        if (remaining == 0) return error.TableVisibilityTimeout;
        try driver.advance(name, @min(remaining, budget.interval_ns));
    }
}

fn Local(comptime Ptr: type) type {
    return struct {
        service: Ptr,

        pub fn nowNs(_: @This()) u64 {
            return platform_time.monotonicNs();
        }

        pub fn observe(self: @This(), name: []const u8, demand: Demand, _: bool) !bool {
            var snapshot = try self.service.adminSnapshot();
            defer self.service.freeAdminSnapshot(&snapshot);
            return demand.matches(&snapshot, name, .local);
        }

        pub fn advance(self: @This(), name: []const u8, delay: u64) !void {
            try awaitLifecycleProgress(self.service, name, delay);
        }
    };
}

pub fn waitForTableLifecycleConvergence(service: anytype, table_name: []const u8, expected: TableLifecycleExpectation) !void {
    return wait(Local(@TypeOf(service)){ .service = service }, table_name, .{ .lifecycle = expected }, .{});
}

pub fn waitForTableProjectionConvergence(service: anytype, table_name: []const u8, expected: TableProjectionExpectation) !void {
    return wait(Local(@TypeOf(service)){ .service = service }, table_name, .{ .projection = expected }, .{});
}

fn awaitLifecycleProgress(service: anytype, table_name: ?[]const u8, wait_ns: u64) !void {
    const ServiceType = @TypeOf(service);
    const ServiceDeclType = switch (@typeInfo(ServiceType)) {
        .pointer => |pointer| pointer.child,
        else => ServiceType,
    };

    if (@hasDecl(ServiceDeclType, "captureLifecycleSignal") and @hasDecl(ServiceDeclType, "waitForLifecycleSignal")) {
        const observed = service.captureLifecycleSignal(table_name);
        service.waitForLifecycleSignal(observed, wait_ns);
        const current = service.captureLifecycleSignal(table_name);
        if (current.global_epoch != observed.global_epoch or current.table_epoch != observed.table_epoch) return;
    }

    try service.runLifecycleRound();
    if (!(@hasDecl(ServiceDeclType, "captureLifecycleSignal") and @hasDecl(ServiceDeclType, "waitForLifecycleSignal"))) {
        platform_clock.Clock.real().sleepMs(@max(@as(u64, 1), @divFloor(wait_ns + std.time.ns_per_ms - 1, std.time.ns_per_ms)));
    }
}

fn schemaEqual(lhs_json: []const u8, rhs_json: []const u8) bool {
    if (std.mem.eql(u8, lhs_json, rhs_json)) return true;

    var lhs = std.json.parseFromSlice(std.json.Value, std.heap.page_allocator, lhs_json, .{}) catch return false;
    defer lhs.deinit();
    var rhs = std.json.parseFromSlice(std.json.Value, std.heap.page_allocator, rhs_json, .{}) catch return false;
    defer rhs.deinit();
    return json_helpers.jsonValuesEqual(lhs.value, rhs.value);
}

fn indexesEqual(lhs_json: []const u8, rhs_json: []const u8) bool {
    if (std.mem.eql(u8, lhs_json, rhs_json)) return true;
    return indexes_api.equivalentIndexConfigJson(std.heap.page_allocator, lhs_json, rhs_json) catch false;
}

fn findProjectedTableByName(
    tables: []const metadata_table_manager.TableRecord,
    table_name: []const u8,
) ?metadata_table_manager.TableRecord {
    for (tables) |table| {
        if (std.mem.eql(u8, table.name, table_name)) return table;
    }
    return null;
}

fn tableRangesReady(
    snapshot: *const metadata_api.AdminSnapshot,
    table_id: u64,
    require_route: bool,
) bool {
    var range_count: usize = 0;
    for (snapshot.ranges) |range| {
        if (range.table_id != table_id) continue;
        range_count += 1;
        if (!groupReadyForTableLifecycle(snapshot, range.group_id, require_route)) return false;
    }
    return range_count > 0;
}

fn groupReadyForTableLifecycle(
    snapshot: *const metadata_api.AdminSnapshot,
    group_id: u64,
    require_route: bool,
) bool {
    const status = blk: {
        for (snapshot.merged_group_statuses) |candidate| {
            if (candidate.group_id == group_id) break :blk candidate;
        }
        return false;
    };

    if (status.updated_at_millis == 0) return false;
    if (require_route and !status.leader_known) return false;
    if (status.joint_consensus) return false;
    if (status.restore_pending) return false;
    if (status.transition_pending) return false;
    if (status.replay_required and !status.replay_caught_up) return false;

    var expected: u16 = 0;
    for (snapshot.placement_intents) |intent| {
        if (intent.record.group_id == group_id) expected +|= 1;
    }

    if (status.voter_count_known) {
        if (expected > 0 and status.voter_count != expected) return false;
        return status.healthy_voter_reports >= status.voter_count;
    }

    if (expected == 0) return true;

    var healthy_reporting: usize = 0;
    for (snapshot.stores) |store| {
        if (!store.live) continue;
        if (!std.mem.eql(u8, store.health_class, "healthy")) continue;
        for (store.group_statuses) |group_status| {
            if (group_status.group_id != group_id) continue;
            healthy_reporting += 1;
            break;
        }
    }
    return healthy_reporting >= expected;
}

test "catalog convergence respects the first fence and one deadline" {
    const Driver = struct {
        now: u64 = 10,
        reads: u32 = 0,
        fail_first: bool = false,

        pub fn nowNs(self: *@This()) u64 {
            return self.now;
        }

        pub fn observe(self: *@This(), _: []const u8, _: Demand, first: bool) !bool {
            try std.testing.expectEqual(self.reads == 0, first);
            self.reads += 1;
            if (self.fail_first) return error.NotLeader;
            return false;
        }

        pub fn advance(self: *@This(), _: []const u8, delay: u64) !void {
            self.now += delay;
        }
    };
    var driver: Driver = .{};
    try std.testing.expectError(error.TableVisibilityTimeout, wait(&driver, "docs", .{ .lifecycle = .present }, .{ .timeout_ns = 15, .interval_ns = 10 }));
    try std.testing.expectEqual(@as(u64, 25), driver.now);
    try std.testing.expectEqual(@as(u32, 3), driver.reads);
    driver = .{ .fail_first = true };
    try std.testing.expectError(error.NotLeader, wait(&driver, "docs", .{ .lifecycle = .absent }, .{}));
    try std.testing.expectEqual(@as(u32, 1), driver.reads);
}

test "catalog convergence blocks restoring ranges locally and at the gateway" {
    var tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 1, .name = "docs" }};
    var ranges = [_]metadata_table_manager.RangeRecord{.{ .group_id = 3, .table_id = 1, .range_id = 2, .start_key = "" }};
    var statuses = [_]@import("reconciler.zig").MergedGroupStatus{.{ .group_id = 3, .updated_at_millis = 2, .restore_pending = true, .leader_known = true }};
    const snapshot = metadata_api.AdminSnapshot{
        .status = .{ .metadata_group_id = 1, .metadata_epoch = 1, .metrics = .{} },
        .tables = &tables,
        .ranges = &ranges,
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
        .merged_group_statuses = &statuses,
    };
    const demand = Demand{ .lifecycle = .present };
    try std.testing.expect(!demand.matches(&snapshot, "docs", .local));
    try std.testing.expect(!demand.matches(&snapshot, "docs", .routed));
    statuses[0].restore_pending = false;
    try std.testing.expect(demand.matches(&snapshot, "docs", .routed));
    statuses[0].leader_known = false;
    try std.testing.expect(!demand.matches(&snapshot, "docs", .routed));
    try std.testing.expect(demand.matches(&snapshot, "docs", .local));
    statuses[0].replay_required = true;
    statuses[0].replay_caught_up = false;
    try std.testing.expect(!demand.matches(&snapshot, "docs", .local));
}
