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
const operation = @import("antfly_local_sources").api_operation;
const extensions = @import("../extensions/mod.zig");
const indexes_api = @import("../api/indexes.zig");
const table_api = @import("../api/tables.zig");
const readiness = @import("catalog_readiness.zig");
const Signal = @import("catalog_watch.zig").Signal;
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

    // A pending timeline reserves the name but cannot serve statements.
    pub fn matchesProjection(self: @This(), record: ?*const metadata_table_manager.TableRecord) bool {
        return switch (self) {
            .absent => record == null,
            .present => if (record) |table| !table.awaitingStatementTimeline() else false,
        };
    }
};

pub const TableProjectionExpectation = struct {
    schema_json: ?[]const u8 = null,
    indexes_json: ?[]const u8 = null,

    pub fn matches(self: @This(), table: metadata_table_manager.TableRecord) bool {
        if (self.schema_json) |schema| if (!schemaEqual(table.schema_json, schema)) return false;
        if (self.indexes_json) |indexes| if (!indexesEqual(table.indexes_json, indexes)) return false;
        return true;
    }
};

/// A replacement can recreate a name with the same schema version. Do not
/// install local state for the old table on that new physical identity.
pub const CommittedSchema = struct {
    table_id: u64,
    version: u32,
    schema_json: []const u8,

    pub fn matches(self: @This(), a: std.mem.Allocator, table: metadata_table_manager.TableRecord) !bool {
        if (self.table_id != table.table_id) return error.TableGenerationChanged;
        const observed = try table_api.schemaVersion(table.schema_json);
        if (observed > self.version) return error.TableGenerationChanged;
        if (observed < self.version) return false;
        return table_api.schemasSemanticallyEqual(a, table.schema_json, self.schema_json);
    }
};

/// Producers only set the pending bit. The serialized control loop owns
/// the hook. Consuming the bit before calling the hook keeps wakeups issued
/// during a running reconciliation, including after a failed attempt.
pub const ReconcileSignal = struct {
    pending: std.atomic.Value(bool) = .init(false),
    hook: ?LifecycleReconcileHook = null,

    pub fn request(self: *@This()) void {
        self.pending.store(true, .release);
    }

    pub fn install(self: *@This(), hook: ?LifecycleReconcileHook) void {
        self.hook = hook;
        self.request();
    }

    pub fn pump(self: *@This()) !void {
        const hook = self.hook orelse return;
        if (!self.pending.swap(false, .acq_rel)) return;
        hook.run() catch |err| {
            self.request();
            return err;
        };
    }
};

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

/// A previously installed version can retain its name and package across
/// configuration or capability changes. Check the committed record, then
/// wait for the extension's member projection.
pub const ExtensionProjection = struct {
    expected: *const extensions.InstalledExtension,

    pub fn matches(self: @This(), installed: []const extensions.InstalledExtension, packages: []const extensions.PackageManifest, members: []const extensions.ExtensionMember) bool {
        const expected = self.expected.*;
        for (installed) |actual| {
            if (!std.mem.eql(u8, actual.name, expected.name)) continue;
            if (!extensions.installedExtensionsEqual(expected, actual)) return false;
            for (packages) |manifest| {
                if (!std.mem.eql(u8, manifest.name, expected.package_name) or
                    !std.mem.eql(u8, manifest.version, expected.package_version)) continue;
                if (!std.mem.eql(u8, manifest.digest, expected.package_digest)) return false;
                const count = manifest.install.shapes.len + manifest.install.objects.len;
                var ready: usize = 0;
                for (members) |member| {
                    if (std.mem.eql(u8, member.extension_name, expected.name)) ready += 1;
                }
                return ready >= count;
            }
            // A catalog imported without local packages still exposes its
            // durable installation record.
            return true;
        }
        return false;
    }
};

pub const Demand = union(enum) {
    lifecycle: TableLifecycleExpectation,
    /// A committed drop retires an identity. The name may already be in use
    /// again by the time a gateway observes the committed projection.
    retired_table: u64,
    projection: TableProjectionExpectation,
    committed_schema: CommittedSchema,
    extension: ExtensionProjection,
    write_quorum,

    pub fn matches(self: Demand, a: std.mem.Allocator, snapshot: *const metadata_api.AdminSnapshot, name: []const u8, scope: enum { local, routed }) !bool {
        const record = switch (self) {
            .retired_table, .extension => null,
            else => findProjectedTableByName(snapshot.tables, name),
        };
        switch (self) {
            .lifecycle => |expected| {
                if (!expected.matchesProjection(if (record) |*table| table else null)) return false;
                const table = record orelse return true;
                if (table.storage.engine == .object or table.sql_persistence != null) return true;
                return readiness.projected(a, snapshot, table.table_id, if (scope == .routed) .routed else .local);
            },
            .retired_table => |id| {
                // Observing retirement never authorizes deleting a group.
                // Storage separately checks its current linearizable owner.
                if (id == 0) return error.InvalidTableId;
                for (snapshot.tables) |table| if (table.table_id == id) return false;
                return true;
            },
            .extension => |expected| return expected.matches(snapshot.installed_extensions, snapshot.extension_packages, snapshot.extension_members),
            .projection => |expected| return expected.matches(record orelse return false),
            .committed_schema => |expected| return expected.matches(a, record orelse return false),
            .write_quorum => {
                const table = record orelse return false;
                if (table.awaitingStatementTimeline()) return false;
                if (table.storage.engine == .object or table.sql_persistence != null) return true;
                return readiness.projected(a, snapshot, table.table_id, .write_quorum);
            },
        }
    }
};

/// Borrowed for one synchronous post-commit observation. The deadline
/// travels with its clock until the provider translates it once.
pub const Request = struct {
    name: []const u8,
    demand: Demand,
    context: operation.RequestContext = .{},
};

pub const Budget = struct {
    timeout_ns: u64 = 30 * std.time.ns_per_s,
    interval_ns: u64 = 10 * std.time.ns_per_ms,
    /// Absolute deadline on the driver's clock, if supplied by its caller.
    deadline_ns: ?u64 = null,
};

/// Only a failed observation is retried here. An explicit loss of authority,
/// cancellation, or application error belongs to the caller. Never retry the
/// original mutation or replace a failed initial barrier with a cached read.
fn retryableObservation(err: anyerror) bool {
    return switch (err) {
        error.MetadataLinearizableReadTimeout,
        error.MetadataSnapshotHeadMismatch,
        error.MetadataSnapshotUnavailable,
        => true,
        else => false,
    };
}

pub fn wait(driver: anytype, name: []const u8, demand: Demand, budget: Budget) !void {
    const now = driver.nowNs();
    const deadline = @min(now +| budget.timeout_ns, budget.deadline_ns orelse std.math.maxInt(u64));
    if (now >= deadline) return error.TableVisibilityTimeout;
    var first = true;
    var failed: u8 = 0;
    while (true) {
        const ready = driver.observe(name, demand, first, deadline) catch |err| {
            const remaining = deadline -| driver.nowNs();
            if (remaining == 0 or !retryableObservation(err) or failed >= 4) return err;
            const delay = budget.interval_ns *| (@as(u64, 1) << @intCast(failed));
            failed += 1;
            try driver.advance(name, @min(remaining, delay), false);
            if (driver.nowNs() >= deadline) return err;
            continue;
        };
        if (ready) return;
        first = false;
        failed = 0;
        const remaining = deadline -| driver.nowNs();
        if (remaining == 0) return error.TableVisibilityTimeout;
        try driver.advance(name, @min(remaining, budget.interval_ns), true);
        if (driver.nowNs() >= deadline) return error.TableVisibilityTimeout;
    }
}

fn Local(comptime Ptr: type) type {
    return struct {
        service: Ptr,
        context: operation.RequestContext,
        progress: ?*Signal,
        observed: u64 = 0,

        pub fn nowNs(_: @This()) u64 {
            return platform_time.monotonicNs();
        }

        pub fn observe(self: *@This(), name: []const u8, demand: Demand, _: bool, deadline: u64) !bool {
            try self.context.ensureActive();
            // A commit can race the read itself. Capture first so a stale
            // observation cannot sleep past the matching projection.
            if (self.progress) |progress| self.observed = progress.snapshot();
            if (demand == .committed_schema) {
                // Prove identity on a fresh cut before calling a different
                // table ID a superseding commit. Reuse the narrow table read.
                var context = self.context;
                context.deadline_ns = deadline;
                try self.service.ensureLinearizableReadWithContext(context);
                const a = self.service.alloc;
                const table = (try self.service.tableRecord(a, name)) orelse return false;
                defer metadata_table_manager.freeTable(a, table);
                return demand.committed_schema.matches(a, table);
            }
            var snapshot = if (@hasDecl(@TypeOf(self.service.*), "adminSnapshotWithBudget"))
                try self.service.adminSnapshotWithBudget(.{ .deadline_ns = deadline })
            else
                try self.service.adminSnapshot();
            defer self.service.freeAdminSnapshot(&snapshot);
            return demand.matches(self.service.alloc, &snapshot, name, .local);
        }

        pub fn advance(self: @This(), _: []const u8, delay: u64, assist: bool) !void {
            try self.context.ensureActive();
            if (self.progress) |progress| {
                progress.wait(self.observed, delay);
                try self.context.ensureActive();
                if (progress.snapshot() != self.observed) return;
            }
            // In-process drivers can assist after an idle wait. Hosts
            // with their own control tasks need no extra read barrier.
            if (assist and @hasDecl(@TypeOf(self.service.*), "runLifecycleRound"))
                try self.service.runLifecycleRound();
            if (self.progress == null)
                platform_clock.Clock.real().sleepMs(@max(@as(u64, 1), @divFloor(delay + std.time.ns_per_ms - 1, std.time.ns_per_ms)));
        }
    };
}

pub fn waitLocal(service: anytype, request: Request) !void {
    const context = try request.context.platformDeadline();
    try context.ensureActive();
    var driver = Local(@TypeOf(service)){
        .service = service,
        .context = context,
        .progress = service.lifecycleProgress(),
    };
    return wait(&driver, request.name, request.demand, .{ .deadline_ns = context.deadline_ns });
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

test "catalog convergence respects the first fence and one deadline" {
    const Driver = struct {
        now: u64 = 10,
        reads: u32 = 0,
        fail_first: bool = false,

        pub fn nowNs(self: *@This()) u64 {
            return self.now;
        }

        pub fn observe(self: *@This(), _: []const u8, _: Demand, first: bool, _: u64) !bool {
            try std.testing.expectEqual(self.reads == 0, first);
            self.reads += 1;
            if (self.fail_first) return error.NotLeader;
            return false;
        }

        pub fn advance(self: *@This(), _: []const u8, delay: u64, _: bool) !void {
            self.now += delay;
        }
    };
    var driver: Driver = .{};
    try std.testing.expectError(error.TableVisibilityTimeout, wait(&driver, "docs", .{ .lifecycle = .present }, .{ .timeout_ns = 15, .interval_ns = 10 }));
    try std.testing.expectEqual(@as(u64, 25), driver.now);
    try std.testing.expectEqual(@as(u32, 2), driver.reads);
    driver = .{};
    try std.testing.expectError(error.TableVisibilityTimeout, wait(&driver, "docs", .{ .lifecycle = .present }, .{ .deadline_ns = 10 }));
    try std.testing.expectEqual(@as(u32, 0), driver.reads);
    try std.testing.expectError(error.TableVisibilityTimeout, wait(&driver, "docs", .{ .lifecycle = .present }, .{ .deadline_ns = 18 }));
    try std.testing.expectEqual(@as(u64, 18), driver.now);
    driver = .{ .fail_first = true };
    try std.testing.expectError(error.NotLeader, wait(&driver, "docs", .{ .lifecycle = .absent }, .{}));
    try std.testing.expectEqual(@as(u32, 1), driver.reads);
}

test "catalog convergence observes the dropped identity through name reuse" {
    var tables = [_]metadata_table_manager.TableRecord{.{ .table_id = 7, .name = "docs" }};
    var snapshot = metadata_api.AdminSnapshot{
        .status = .{ .metadata_group_id = 1, .metadata_epoch = 1, .metrics = .{} },
        .tables = &tables,
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
    const demand: Demand = .{ .retired_table = 7 };
    const by_name: Demand = .{ .lifecycle = .absent };
    inline for (.{ .local, .routed }) |scope| {
        tables[0].table_id = 7;
        snapshot.tables = &tables;
        try std.testing.expect(!try demand.matches(std.testing.allocator, &snapshot, "docs", scope));
        tables[0].table_id = 8;
        try std.testing.expect(try demand.matches(std.testing.allocator, &snapshot, "docs", scope));
        try std.testing.expect(!try by_name.matches(std.testing.allocator, &snapshot, "docs", scope));
        snapshot.tables = &.{};
        try std.testing.expect(try demand.matches(std.testing.allocator, &snapshot, "docs", scope));
    }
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
    try std.testing.expect(!try demand.matches(std.testing.allocator, &snapshot, "docs", .local));
    try std.testing.expect(!try demand.matches(std.testing.allocator, &snapshot, "docs", .routed));
    statuses[0].restore_pending = false;
    tables[0].requires_statement_timeline = true;
    const absent = Demand{ .lifecycle = .absent };
    const write: Demand = .write_quorum;
    try std.testing.expect(!TableLifecycleExpectation.present.matchesProjection(&tables[0]));
    try std.testing.expect(!TableLifecycleExpectation.absent.matchesProjection(&tables[0]));
    inline for (.{ .local, .routed }) |scope| {
        try std.testing.expect(!try demand.matches(std.testing.allocator, &snapshot, "docs", scope));
        try std.testing.expect(!try absent.matches(std.testing.allocator, &snapshot, "docs", scope));
        try std.testing.expect(!try write.matches(std.testing.allocator, &snapshot, "docs", scope));
        try std.testing.expect(try absent.matches(std.testing.allocator, &snapshot, "missing", scope));
    }
    tables[0].statement_timeline = .{ .lineage = @splat(7), .activation_epoch = 1 };
    try std.testing.expect(TableLifecycleExpectation.present.matchesProjection(&tables[0]));
    try std.testing.expect(try demand.matches(std.testing.allocator, &snapshot, "docs", .routed));
    statuses[0].leader_known = false;
    try std.testing.expect(!try demand.matches(std.testing.allocator, &snapshot, "docs", .routed));
    try std.testing.expect(try demand.matches(std.testing.allocator, &snapshot, "docs", .local));
    statuses[0].replay_required = true;
    statuses[0].replay_caught_up = false;
    try std.testing.expect(!try demand.matches(std.testing.allocator, &snapshot, "docs", .local));
}

test "catalog convergence recovers transient reads without weakening the initial barrier" {
    const Probe = struct {
        now: u64 = 100,
        reads: u8 = 0,
        progress: u8 = 0,
        unavailable: bool = false,
        expected_deadline: u64 = 160,

        pub fn nowNs(self: *@This()) u64 {
            return self.now;
        }

        pub fn observe(self: *@This(), _: []const u8, _: Demand, first: bool, deadline: u64) !bool {
            try std.testing.expectEqual(self.expected_deadline, deadline);
            self.reads += 1;
            if (self.unavailable) return error.MetadataSnapshotUnavailable;
            try std.testing.expectEqual(self.reads <= 2, first);
            return switch (self.reads) {
                1 => error.MetadataSnapshotUnavailable,
                2 => false,
                3 => error.MetadataSnapshotHeadMismatch,
                else => true,
            };
        }

        pub fn advance(self: *@This(), _: []const u8, delay: u64, assist: bool) !void {
            if (assist) self.progress += 1;
            self.now += delay;
        }
    };
    var driver: Probe = .{};
    try wait(&driver, "orders", .{ .lifecycle = .present }, .{ .timeout_ns = 60, .interval_ns = 10 });
    try std.testing.expectEqual(@as(u8, 4), driver.reads);
    try std.testing.expectEqual(@as(u8, 1), driver.progress);
    driver = .{ .unavailable = true };
    try std.testing.expectError(error.MetadataSnapshotUnavailable, wait(&driver, "orders", .{ .lifecycle = .absent }, .{ .timeout_ns = 60, .interval_ns = 10 }));
    try std.testing.expectEqual(@as(u64, 160), driver.now);
    try std.testing.expectEqual(@as(u8, 0), driver.progress);
    driver = .{ .unavailable = true, .expected_deadline = 1100 };
    try std.testing.expectError(error.MetadataSnapshotUnavailable, wait(&driver, "orders", .{ .lifecycle = .absent }, .{ .timeout_ns = 1000, .interval_ns = 10 }));
    try std.testing.expectEqual(@as(u8, 5), driver.reads);
}

test "metadata lifecycle reconciles hidden generation after a transient control failure" {
    const Capture = struct {
        signal: *ReconcileSignal,
        calls: usize = 0,
        fn run(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (self.calls == 1) return error.StorageReadTemporarilyUnavailable;
            if (self.calls == 2) self.signal.request();
        }
    };
    var signal = ReconcileSignal{};
    var capture: Capture = .{ .signal = &signal };
    signal.request();
    try signal.pump();
    try std.testing.expect(signal.pending.load(.acquire));
    signal.install(.{ .ptr = &capture, .vtable = &.{ .run = Capture.run } });
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, signal.pump());
    try std.testing.expect(signal.pending.load(.acquire));
    try signal.pump();
    try std.testing.expect(signal.pending.load(.acquire));
    try signal.pump();
    try std.testing.expect(!signal.pending.load(.acquire));
    try signal.pump();
    try std.testing.expectEqual(@as(usize, 3), capture.calls);
}

test "catalog convergence observes progress during the read before assisting an idle driver" {
    const Host = struct {
        alloc: std.mem.Allocator = std.testing.allocator,
        signal: Signal = .{},
        notify: bool = true,
        assists: u32 = 0,

        pub fn adminSnapshot(self: *@This()) !metadata_api.AdminSnapshot {
            // A concurrent apply publishes just after the snapshot's cut.
            if (self.notify) self.signal.notify();
            return .{
                .status = .{ .metadata_group_id = 1, .metadata_epoch = 1, .metrics = .{} },
                .tables = &.{},
                .ranges = &.{},
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        pub fn freeAdminSnapshot(_: *@This(), _: *metadata_api.AdminSnapshot) void {}
        pub fn ensureLinearizableReadWithContext(_: *@This(), _: operation.RequestContext) !void {
            unreachable;
        }
        pub fn tableRecord(_: *@This(), _: std.mem.Allocator, _: []const u8) !?metadata_table_manager.TableRecord {
            unreachable;
        }
        pub fn runLifecycleRound(self: *@This()) !void {
            self.assists += 1;
        }
    };
    var host: Host = .{};
    var driver = Local(*Host){ .service = &host, .context = .{}, .progress = &host.signal };
    for ([_]bool{ true, false }) |notify| {
        host.notify = notify;
        try std.testing.expect(!try driver.observe("docs", .{ .lifecycle = .present }, false, std.math.maxInt(u64)));
        try driver.advance("docs", 0, true);
        try std.testing.expectEqual(@as(u32, @intFromBool(!notify)), host.assists);
    }
}
