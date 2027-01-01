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

//! Query-role execution service. Shared records, rather than a particular pod,
//! own accepted outputs. Dispatch can be HTTP, a queue, or in-process calls.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const storage = @import("objectstore");
const local = @import("antfly_local_sources");
const plan = @import("plan.zig");
const physical = @import("physical.zig");
const state = @import("state.zig");
const exchange = @import("exchange.zig");
const runner = @import("runner.zig");
const A = std.mem.Allocator;
const Context = local.serverless_query_lake_read_context.Context;
const digest = local.serverless_external_source_mod.lake_catalog.types.digestHex;
/// A task delivery can outlive its query phase, lease, or retained namespace.
/// Acknowledging retirement only ends delivery; durable task state still decides
/// query progress. These authority outcomes say nothing about endpoint health.
pub fn retiredTaskDelivery(err: anyerror) bool {
    return err == error.SqlExecutionFenced or err == error.SqlQueryExpired or err == error.SqlExecutionNotFound or err == error.SqlExecutionFailed;
}
pub const Clock = struct {
    ptr: ?*anyopaque = null,
    read: *const fn (?*anyopaque) u64 = realtime,
    fn realtime(_: ?*anyopaque) u64 {
        return @intCast(@import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
    }
    pub fn now(self: Clock) u64 {
        return self.read(self.ptr);
    }
};
pub const Retention = struct {
    ptr: *anyopaque,
    /// Resolve and validate every authorized input capability and retain its
    /// base through spec.expires_ms. Accepted WAL images belong to the durable
    /// capability. Retention survives coordinator loss without periodic renewal.
    ensure: *const fn (*anyopaque, A, plan.Plan, Context) anyerror!void,
};
pub const Dispatcher = struct {
    ptr: *anyopaque,
    /// Bounded fan-out; delivery may duplicate or lose a response. Replaying
    /// deterministic tickets recovers dispatch without an external queue.
    dispatch: *const fn (*anyopaque, []const plan.Ticket, Context) anyerror!void,
};
pub const Result = struct { version: u16 = 2, query: state.Query, pages: []const state.Output = &.{}, manifests: []const state.Output = &.{}, rows: u64 };
pub const Factory = struct {
    ptr: *anyopaque,
    /// Returns a borrowed process-owned service for this authenticated scope.
    /// owner is a unique boot incarnation; stores must be scope-isolated.
    open: *const fn (*anyopaque, A, plan.Digest, Context) anyerror!Service,
    dispatcher: Dispatcher,
};
/// Best-effort local scheduling hint. Durable records remain authoritative;
/// notifications must not allocate or make an accepted write fail.
pub const Notification = struct {
    ptr: *anyopaque,
    notify: *const fn (*anyopaque, state.Digest, state.Query) void,
    /// A liveness nudge restores missing work without overriding an active
    /// turn, heartbeat, or provider backoff. Legacy embedders retain notify.
    ensure_scheduled: ?*const fn (*anyopaque, state.Digest, state.Query) void = null,
    pub fn ensureScheduled(self: Notification, tenant: state.Digest, query: state.Query) void {
        (self.ensure_scheduled orelse self.notify)(self.ptr, tenant, query);
    }
};
/// Process-local exclusion supplements durable epoch fencing: foreground and
/// recovery turns must not race using the same boot owner and lease epoch.
pub const Coordination = struct {
    ptr: *anyopaque,
    enter: *const fn (*anyopaque, state.Query) bool,
    leave: *const fn (*anyopaque, state.Query) void,
    delivery_pending: *const fn (*anyopaque, state.Query) bool,
    delivery_ready: *const fn (*anyopaque, state.Query) bool,
    has_progress: *const fn (*anyopaque, state.Query) bool,
    retry: *const fn (*anyopaque, state.Query) void,
    retire: ?*const fn (*anyopaque, state.Query) void = null,
};
pub const Service = struct {
    build_cache: ?*@import("build_cache.zig").Cache = null,
    a: A,
    state_store: state.Store,
    exchange_store: exchange.Store,
    tenant: state.Digest,
    role: @import("../api/types.zig").RuntimeRole,
    owner: []const u8,
    clock: Clock = .{},
    context: Context = .{},
    retention: Retention,
    source: runner.Source,
    spill: ?*local.sql_spill.Manager = null,
    task_memory_ceiling: u64 = 1024 * 1024 * 1024,
    notification: ?Notification = null,
    coordination: ?Coordination = null,
    /// Native RPCs schedule work; only the bounded driver executes metadata turns.
    async_control: bool = false,
    worker_cancellation: ?*@import("cancellation.zig").Registry = null,
    poll_query_cancellation: bool = false,
    pub fn retire(self: Service, query: state.Query) void {
        if (self.worker_cancellation) |registry| registry.retire(query);
        if (self.coordination) |coordination| if (coordination.retire) |callback| callback(coordination.ptr, query);
    }
    fn notify(self: Service, query: state.Query) void {
        if (self.notification) |notification| notification.notify(notification.ptr, self.tenant, query);
    }
    fn store(self: Service) state.Store {
        var result = self.state_store;
        result.now_ms = self.clock.now();
        result.tenant = self.tenant;
        result.context = self.context;
        return result;
    }
    pub fn authorize(self: Service, query: state.Query, record: state.Record) !void {
        if (!std.meta.eql(record.plan, query.id) or record.expires_ms != query.expires_ms) return error.InvalidSqlExecutionState;
        if (!std.meta.eql(record.tenant orelse return error.SqlExecutionUnauthorized, self.tenant)) return error.SqlExecutionUnauthorized;
    }
    fn requireQueryRole(self: Service) !void {
        if (self.role != .query_only and self.role != .combined) return error.SqlQueryRoleRequired;
    }
    fn planKey(self: Service, a: A, query: state.Query) ![]const u8 {
        try query.validate();
        return std.fmt.allocPrint(a, "{s}/sql-execution-v2/{d:0>20}/{s}/plan.json", .{ self.state_store.prefix, query.expires_ms, query.id });
    }
    fn immutable(self: Service, a: A, key: []const u8, bytes: []const u8, limit: usize) !void {
        if (bytes.len > limit) return error.SqlJoinBudgetExceeded;
        try self.context.ensureActive();
        var client = self.state_store.client;
        client.allocator = a;
        var stored = client.putObject(self.state_store.bucket, key, bytes, .{ .if_none_match = true, .cancellation = local.serverless_external_source_mod.lake_catalog.types.contextCancellation(&self.context) }) catch |err| {
            var existing = client.getObject(self.state_store.bucket, key, .{ .skip_metadata_probe = true, .max_response_bytes = limit, .cancellation = local.serverless_external_source_mod.lake_catalog.types.contextCancellation(&self.context) }) catch return err;
            defer existing.deinit(a);
            if (!std.mem.eql(u8, existing.body, bytes)) return error.SqlExecutionIdReused;
            return;
        };
        stored.deinit(a);
    }
    pub fn submit(self: Service, specification: plan.Plan) !state.Query {
        try self.requireQueryRole();
        try specification.validate(self.clock.now());
        if (specification.reduce_boundaries.len != 0 or specification.skew.len != 0) return error.InvalidSqlDistributedPlan;
        if (specification.limits.task_memory > self.task_memory_ceiling) return error.SqlJoinBudgetExceeded;
        if (!std.mem.eql(u8, &self.tenant, &specification.tenant)) return error.SqlExecutionUnauthorized;
        try self.retention.ensure(self.retention.ptr, self.a, specification, self.context);
        const bytes = try specification.encode(self.a);
        defer self.a.free(bytes);
        if (bytes.len > 1024 * 1024) return error.SqlJoinBudgetExceeded;
        const query: state.Query = .{ .id = digest(bytes), .expires_ms = specification.expires_ms };
        const key = try self.planKey(self.a, query);
        defer self.a.free(key);
        // Expiry index precedes every durable write so failed submissions are
        // discoverable without listing every active query or exchange object.
        const expiry_key = try std.fmt.allocPrint(self.a, "{s}/sql-query-expiry/{d:0>20}/{s}.json", .{ self.state_store.prefix, specification.expires_ms, query.id });
        defer self.a.free(expiry_key);
        try self.immutable(self.a, expiry_key, "{}", 1024);
        try self.store().publishAdmission(self.a, query, specification.limits.max_attempts);
        try self.immutable(self.a, key, bytes, 1024 * 1024);
        const query_key = try self.store().key(self.a, query, null, 0);
        defer self.a.free(query_key);
        try self.store().create(self.a, query_key, query.id, specification.expires_ms);
        self.notify(query);
        return query;
    }
    fn retryLimit(self: Service, a: A, query: state.Query) !u16 {
        const key = try self.store().admissionKey(a, query);
        defer a.free(key);
        var client = self.state_store.client;
        client.allocator = a;
        var object = client.getObject(self.state_store.bucket, key, .{ .skip_metadata_probe = true, .max_response_bytes = 1024, .cancellation = local.serverless_external_source_mod.lake_catalog.types.contextCancellation(&self.context) }) catch |err| switch (err) {
            error.NotFound, error.ObjectNotFound, error.FileNotFound => return error.SqlTaskAdmissionUnavailable,
            else => return err,
        };
        defer object.deinit(a);
        const value = try record_reader.parseFromSliceLeaky(state.Admission, a, object.body, .{ .allocate = .alloc_always, .ignore_unknown_fields = true });
        if (value.version != 1 or !std.meta.eql(value.query, query) or value.task_attempt_limit == 0 or value.task_attempt_limit > state.max_task_attempts) return error.InvalidSqlExecutionState;
        if (!std.meta.eql(value.tenant, self.tenant)) return error.SqlExecutionUnauthorized;
        return value.task_attempt_limit;
    }
    pub fn loadPlan(self: Service, a: A, query: state.Query) !plan.Plan {
        const key = try self.planKey(a, query);
        defer a.free(key);
        var client = self.state_store.client;
        client.allocator = a;
        var object = try client.getObject(self.state_store.bucket, key, .{ .skip_metadata_probe = true, .max_response_bytes = 1024 * 1024, .cancellation = local.serverless_external_source_mod.lake_catalog.types.contextCancellation(&self.context) });
        defer object.deinit(a);
        if (!std.mem.eql(u8, &digest(object.body), &query.id)) return error.InvalidSqlDistributedPlan;
        const specification = try record_reader.parseFromSliceLeaky(plan.Plan, a, object.body, .{ .allocate = .alloc_always });
        if (specification.expires_ms != query.expires_ms) return error.InvalidSqlDistributedPlan;
        if (!std.mem.eql(u8, &self.tenant, &specification.tenant)) return error.SqlExecutionUnauthorized;
        try specification.validate(self.clock.now());
        if (specification.limits.task_memory > self.task_memory_ceiling) return error.SqlJoinBudgetExceeded;
        return specification;
    }
    pub fn acquire(self: Service, query: state.Query) !?state.Claim {
        try self.requireQueryRole();
        const key = try self.store().key(self.a, query, null, 0);
        defer self.a.free(key);
        var current = (try self.store().load(self.a, key)) orelse return error.SqlExecutionNotFound;
        defer current.deinit(self.a);
        try self.authorize(query, current.value);
        return self.store().claim(self.a, key, self.owner, 60_000);
    }
    fn tasks(spec: plan.Plan, stage: u32) !u32 {
        return spec.stageTasks(stage);
    }
    fn taskFor(spec: plan.Plan, stage: u32, task: u32) !plan.Task {
        if (task >= try tasks(spec, stage)) return error.InvalidSqlDistributedPlan;
        if (stage > spec.outputStage()) return .{ .stage = stage, .task = task, .kind = .aggregate, .finalize = stage + 1 == spec.finalStage() };
        if (spec.skew.len != 0 and stage == spec.outputStage()) {
            const pairs = try physical.pairCount(spec.skew, spec.reduceCount());
            if (task < pairs) return .{ .stage = stage, .task = task, .kind = .passthrough, .dependent = task };
            var next = task - pairs;
            for (spec.skew, 0..) |part, index| {
                if (spec.join.preservesProbe() or spec.join.kind == .semi) {
                    if (next < part.leftCount()) return .{ .stage = stage, .task = task, .kind = .finalize_probe, .physical_part = @intCast(index), .tile_left = next };
                    next -= @intCast(part.leftCount());
                }
                if (spec.join.preservesBuild()) {
                    if (next < part.rightCount()) return .{ .stage = stage, .task = task, .kind = .finalize_build, .physical_part = @intCast(index), .tile_right = next };
                    next -= @intCast(part.rightCount());
                }
            }
            return error.InvalidSqlExecutionState;
        }
        if (spec.skew.len != 0 and stage > spec.joinStage() and stage < spec.outputStage()) {
            var next = task;
            for (spec.skew, 0..) |part, index| {
                inline for (.{ false, true }) |build| {
                    if (if (build) spec.join.preservesBuild() else (spec.join.preservesProbe() or spec.join.kind == .semi)) {
                        const groups = plan.Plan.witnessGroups(if (build) part.leftCount() else part.rightCount(), stage - spec.joinStage());
                        const tiles = if (build) part.rightCount() else part.leftCount();
                        const count = try std.math.mul(u32, groups, tiles);
                        if (next < count) return .{ .stage = stage, .task = task, .kind = if (build) .merge_build_matches else .merge_probe_matches, .physical_part = @intCast(index), .tile_left = if (build) 0 else next / groups, .tile_right = if (build) next / groups else 0, .witness_group = next % groups };
                        next -= count;
                    }
                }
            }
            return error.InvalidSqlExecutionState;
        }
        if (spec.skew.len != 0 and stage == spec.joinStage()) {
            switch (try physical.work(spec.skew, spec.reduce_boundaries, spec.reduceCount(), task)) {
                .pair => |pair| return .{ .stage = stage, .task = task, .kind = .tile_pair, .physical_part = pair.part, .tile_left = pair.left, .tile_right = pair.right },
                .reduce => |reducer| return .{ .stage = stage, .task = task, .kind = .reduce, .reducer = try spec.ordinaryOrdinal(reducer), .build_count = if (spec.inputLevels() != 0) 1 else null, .partition = spec.reduce_boundaries[reducer], .partition_end = spec.reduce_boundaries[reducer + 1] },
            }
        }
        if (stage > 0 and stage < spec.joinStage()) {
            const right = plan.Plan.inputGroups(spec.right.splits, stage);
            const left = if (spec.strategy == .broadcast) 0 else plan.Plan.inputGroups(spec.left.splits, stage);
            const ordinal = task / (right + left);
            const group = task % (right + left);
            const reducer = if (spec.strategy == .broadcast) 0 else try spec.ordinaryReducer(ordinal);
            return .{ .stage = stage, .task = task, .kind = .consolidate, .build = group < right, .dependent = if (group < right) group else group - right, .reducer = ordinal, .partition = if (spec.reduce_boundaries.len == 0) @intCast(reducer) else spec.reduce_boundaries[reducer], .partition_end = if (spec.reduce_boundaries.len == 0) @intCast(reducer + 1) else spec.reduce_boundaries[reducer + 1] };
        }
        if (spec.strategy == .bucket) return .{ .stage = stage, .task = task, .kind = .bucket_join, .partition = @intCast(task), .partition_end = @intCast(task + 1) };
        if (stage == 0) return .{ .stage = stage, .task = task, .kind = if (spec.strategy == .broadcast) .scan_build else if (task < spec.right.splits) .map_right else .map_left, .split = if (task < spec.right.splits) task else task - spec.right.splits };
        return .{ .stage = stage, .task = task, .kind = if (spec.strategy == .broadcast) .broadcast_probe else .reduce, .reducer = if (spec.strategy == .broadcast) 0 else task, .build_count = if (spec.inputLevels() != 0) 1 else null, .split = task, .partition = if (spec.strategy == .shuffle) (if (spec.reduce_boundaries.len != 0) spec.reduce_boundaries[task] else @intCast(task)) else 0, .partition_end = if (spec.strategy == .shuffle) (if (spec.reduce_boundaries.len != 0) spec.reduce_boundaries[task + 1] else @intCast(task + 1)) else 1 };
    }
    /// One bounded coordinator turn. A caller schedules subsequent turns while
    /// pending, renews ownership, and may move ownership to any query pod.
    pub fn tick(self: Service, query: state.Query, claim: state.Claim, dispatcher: Dispatcher) !bool {
        try self.requireQueryRole();
        var arena = std.heap.ArenaAllocator.init(self.a);
        defer arena.deinit();
        const a = arena.allocator();
        var spec = try self.loadPlan(a, query);
        const query_key = try self.store().key(a, query, null, 0);
        try self.store().renew(a, query_key, claim, 60_000);
        var current = (try self.store().load(a, query_key)) orelse return error.SqlExecutionNotFound;
        defer current.deinit(a);
        if (current.value.cancel_requested) {
            try self.store().terminate(a, query_key, claim, .cancelled, "Cancelled");
            self.retire(query);
            return true;
        }
        // submit() retained both inputs through the immutable query expiry.
        // Workers revalidate their scanned capability on open. Reducer/control
        // turns consume accepted exchange, without reopening source catalogs.
        spec = self.resolvePhysical(a, spec, current.value) catch |err| {
            if (err != error.SqlJoinBudgetExceeded) return err;
            try self.store().terminate(a, query_key, claim, .failed, "SqlJoinBudgetExceeded");
            return true;
        };
        if (current.value.stage == spec.finalStage()) {
            return self.assembleResult(a, spec, query, query_key, claim, current.value.result_progress);
        }
        const count = try tasks(spec, current.value.stage);
        var cursor = current.value.cursor;
        var tickets: std.ArrayList(plan.Ticket) = .empty;
        var pending: std.ArrayList(u32) = .empty;
        // Only unresolved tasks are revisited. A slow first task cannot pin a
        // sliding window or force repeated GETs of an ever-growing prefix.
        for (current.value.pending) |id| if (id >= count) return error.InvalidSqlExecutionState;
        var keep: [256]bool = @splat(true);
        if (current.value.pending.len > keep.len) return error.InvalidSqlExecutionState;
        var scan: usize = 0;
        var pending_after = current.value.pending_after;
        if (pending_after) |after| {
            while (scan < current.value.pending.len and current.value.pending[scan] <= after) scan += 1;
            if (scan == current.value.pending.len) {
                scan = 0;
                pending_after = null;
            }
        }
        const scan_start = scan;
        var work = self;
        const admission_context = self.metadataWorkContext();
        work.context = admission_context;
        const admission_turn = current.value.pending.len == 0 or (current.value.pending_admission and cursor < count and current.value.pending.len < spec.limits.concurrency);
        var wave_ns: u64 = 0;
        var deferred_read = false;
        while (!admission_turn and scan < current.value.pending.len) {
            if (scan != scan_start) {
                work.context.ensureActive() catch break;
                if (wave_ns > work.context.deadline_ns.? -| @import("antfly_platform").time.monotonicNs()) break;
            }
            const wave_started = @import("antfly_platform").time.monotonicNs();
            const width: usize = if (work.context.io != null and !@import("builtin").single_threaded) 16 else if (work.state_store.client.vtable.get_objects != null) 8 else 1;
            const end = @min(current.value.pending.len, scan + width);
            const statuses = work.store().taskStatuses(a, query, current.value.stage, current.value.pending[scan..end], work.context.io) catch |err| {
                if (scan != scan_start and (err == error.DeadlineExceeded or err == error.Canceled or err == error.Cancelled)) {
                    try self.context.ensureActive();
                    break;
                }
                return err;
            };
            for (current.value.pending[scan..end], statuses, scan..) |id, status, index| {
                if (status.read_error) |err| {
                    if (err == error.DeadlineExceeded or err == error.Canceled or err == error.Cancelled) {
                        try self.context.ensureActive();
                        // Only our exhausted work quantum is a deferred read.
                        // Immediate backend failures keep the driver's backoff.
                        var exhausted = false;
                        work.context.ensureActive() catch {
                            exhausted = true;
                        };
                        if (exhausted) {
                            deferred_read = true;
                            continue;
                        }
                    }
                    return err;
                }
                if (status.status == .failed or status.status == .cancelled) {
                    try self.store().terminate(a, query_key, claim, .failed, status.failure orelse "TaskFailed");
                    return true;
                }
                if (status.status == .succeeded) keep[index] = false else if (status.status != .running or status.until_ms +| 30_000 < self.clock.now()) try tickets.append(a, .{ .tenant = self.tenant, .query = query, .stage = current.value.stage, .task = id, .attempt = status.epoch });
            }
            wave_ns = @import("antfly_platform").time.monotonicNs() -| wave_started;
            scan = end;
            pending_after = if (scan == current.value.pending.len) null else current.value.pending[scan - 1];
        }
        for (current.value.pending, keep[0..current.value.pending.len]) |id, retain| if (retain) try pending.append(a, id);
        // Unvisited records remain pending. Progress and dispatch intent share
        // one fenced CAS, so retries/takeover resume after the durable task ID.
        if (pending.items.len == 0) pending_after = null;
        const free = spec.limits.concurrency -| pending.items.len;
        const admission_end = @min(count, cursor +| @as(u32, @intCast(@min(free, if (self.coordination != null) @as(usize, 8) else 256))));
        const ids = try a.alloc(u32, admission_end - cursor);
        for (ids, cursor..) |*id, value| id.* = @intCast(value);
        var admission_check = false;
        work.context = admission_context;
        // Admission shares the work budget and advances only after each
        // completed wave. Partial CAS success is replayable from the old cursor.
        admission: while (cursor < admission_end) {
            if (!admission_turn and wave_ns > work.context.deadline_ns.? -| @import("antfly_platform").time.monotonicNs()) break;
            work.context.ensureActive() catch |err| {
                if (scan != scan_start or cursor != current.value.cursor) break :admission;
                return err;
            };
            const parallel = self.coordination != null and self.context.io != null and !@import("builtin").single_threaded;
            const width: usize = if (parallel) 8 else 1;
            const offset = cursor - current.value.cursor;
            const wave = ids[offset..@min(ids.len, offset + width)];
            const admitted = work.store().admitTasks(a, query, current.value.stage, wave, if (parallel) self.context.io else null) catch |err| {
                if ((scan != scan_start or cursor != current.value.cursor) and (err == error.DeadlineExceeded or err == error.Canceled or err == error.Cancelled)) {
                    try self.context.ensureActive();
                    break :admission;
                }
                return err;
            };
            for (wave, admitted) |id, status| {
                cursor = id + 1;
                if (status.status == .failed or status.status == .cancelled) {
                    try self.store().terminate(a, query_key, claim, .failed, status.failure orelse "TaskFailed");
                    return true;
                }
                if (status.status == .succeeded) continue;
                try pending.append(a, id);
                if (status.needs_check) admission_check = true else if (status.status != .running or status.until_ms +| 30_000 < self.clock.now()) try tickets.append(a, .{ .tenant = self.tenant, .query = query, .stage = current.value.stage, .task = id, .attempt = status.epoch });
            }
        }
        const pending_admission = !admission_turn and cursor == current.value.cursor and cursor < count and pending.items.len < spec.limits.concurrency;
        // Persist the dispatch intent first. Lost acknowledgements and process
        // loss replay only this bounded set, without relying on queue delivery.
        if (pending.items.len == 0 and cursor == count) {
            var resolved: ?state.Output = null;
            if (current.value.stage == 0 and spec.strategy == .shuffle) {
                // First persist the completed scan cursor, then checkpoint at
                // most sixteen authenticated map directories per turn.
                try self.store().checkpointTasks(a, query_key, claim, 0, cursor, &.{});
                const resolution = self.coalesce(a, spec, query, current.value.adaptive) catch |err| {
                    if (err != error.SqlJoinBudgetExceeded) return err;
                    try self.store().terminate(a, query_key, claim, .failed, "SqlJoinBudgetExceeded");
                    return true;
                };
                switch (resolution) {
                    .pending => |output| {
                        try self.store().saveAdaptive(a, query_key, claim, output);
                        return false;
                    },
                    .done => |value| {
                        resolved = value.reference;
                        _ = spec.withPhysical(value.index.boundaries, value.index.skew) catch |err| {
                            if (err != error.SqlJoinBudgetExceeded) return err;
                            try self.store().terminate(a, query_key, claim, .failed, "SqlJoinBudgetExceeded");
                            return true;
                        };
                    },
                }
            }
            try self.store().checkpointResolved(a, query_key, claim, current.value.stage + 1, 0, &.{}, null, null, resolved);
        } else try self.store().checkpointTasksPhase(a, query_key, claim, current.value.stage, cursor, pending.items, pending_after, pending_admission);
        if (tickets.items.len != 0) try dispatcher.dispatch(dispatcher.ptr, tickets.items, self.context);
        if (pending_admission or deferred_read or admission_check or pending_after != null or (cursor < count and pending.items.len < spec.limits.concurrency)) if (self.coordination) |coordination| coordination.retry(coordination.ptr, query);
        return false;
    }
    /// Invoke only after authenticating the internal caller. Tickets contain no
    /// caller-controlled scan URLs or credentials; the shared plan is authority.
    pub fn execute(self: Service, ticket: plan.Ticket) !void {
        var watch: @import("cancellation.zig").Task = .{ .a = self.a, .store = self.state_store, .query = ticket.query, .tenant = self.tenant, .clock = self.clock, .registry = self.worker_cancellation, .hosted = self.poll_query_cancellation, .parent = self.context };
        defer watch.deinit();
        self.executeTask(ticket, &watch) catch |err| {
            if (watch.isCancelled()) return;
            return err;
        };
    }
    const TaskPreparation = struct {
        spec: ?plan.Plan = null,
        failure: ?anyerror = null,
        spill: ?*local.sql_spill.Manager = null,
    };
    fn executeTask(self: Service, ticket: plan.Ticket, watch: *@import("cancellation.zig").Task) !void {
        try self.requireQueryRole();
        if (!std.mem.eql(u8, &ticket.tenant, &self.tenant)) return error.SqlExecutionUnauthorized;
        var task_memory: local.sql_memory_budget = .{ .backing = self.a, .limit = @intCast(self.task_memory_ceiling) };
        const task_allocator = task_memory.allocator();
        defer std.debug.assert(task_memory.live == 0);
        var arena = std.heap.ArenaAllocator.init(task_allocator);
        defer arena.deinit();
        const a = arena.allocator();
        const query_key = try self.store().key(a, ticket.query, null, 0);
        var query = (try self.store().load(a, query_key)) orelse return error.SqlExecutionNotFound;
        defer query.deinit(a);
        try self.authorize(ticket.query, query.value);
        if (query.value.expires_ms <= self.clock.now()) return error.SqlQueryExpired;
        if (query.value.terminal() or query.value.cancel_requested) return;
        try watch.enter();
        if (watch.isCancelled()) return;
        if (query.value.stage != ticket.stage or !std.mem.eql(u8, &query.value.plan, &ticket.query.id)) return error.SqlExecutionFenced;
        const key = try self.store().key(a, ticket.query, ticket.stage, ticket.task);
        var context = self.context;
        const remaining: u64 = @min(query.value.expires_ms -| self.clock.now(), 55_000);
        const deadline = @import("antfly_platform").time.monotonicNs() +| remaining *| std.time.ns_per_ms;
        context.deadline_ns = if (context.deadline_ns) |parent| @min(parent, deadline) else deadline;
        context = watch.scoped(context);
        var scoped_service = self;
        scoped_service.context = context;
        var preparation: TaskPreparation = .{};
        var task_spill: ?local.sql_spill.Manager = null;
        defer if (task_spill) |*manager| manager.deinit();
        const Retry = struct {
            service: Service,
            allocator: A,
            task_allocator: A,
            ticket: plan.Ticket,
            preparation: *TaskPreparation,
            spill: *?local.sql_spill.Manager,
            fn load(raw: *anyopaque) !u16 {
                const value: *const @This() = @ptrCast(@alignCast(raw));
                return value.service.retryLimit(value.allocator, value.ticket.query);
            }
            fn prepare(raw: *anyopaque, epoch: u64, limit: u16) !void {
                const value: *@This() = @ptrCast(@alignCast(raw));
                const parent = value.service.spill orelse return;
                // Exhausted tasks must terminate without waiting for capacity.
                if (epoch > limit) return;
                const spec = value.service.loadPlan(value.allocator, value.ticket.query) catch |err| {
                    // The durable execution failure path accounts for plan
                    // errors. No reservation is needed when execution cannot run.
                    value.preparation.failure = err;
                    return;
                };
                value.preparation.spec = spec;
                // Logical map stages are invariant under physical skew layout
                // hydration and stream bounded blocks without local spill.
                if (value.ticket.stage != 0 or spec.strategy == .bucket)
                    value.spill.* = parent.admit(value.task_allocator, spec.limits.task_spill_bytes) orelse return error.SqlTaskAdmissionUnavailable;
            }
        };
        var retry: Retry = .{ .service = scoped_service, .allocator = a, .task_allocator = task_allocator, .ticket = ticket, .preparation = &preparation, .spill = &task_spill };
        const admitted = (try scoped_service.store().claimTask(a, key, self.owner, 60_000, .{ .ptr = &retry, .load = Retry.load, .prepare = Retry.prepare })) orelse return;
        if (task_spill) |*manager| {
            manager.context = &context;
            manager.checkpoint = struct {
                fn check(raw: *anyopaque) !void {
                    const value: *const Context = @ptrCast(@alignCast(raw));
                    try value.ensureActive();
                }
            }.check;
        }
        const claim = admitted.claim;
        self.executeClaimed(ticket, a, task_allocator, &task_memory, query.value, key, claim, admitted.attempt_limit, context, .{ .spec = preparation.spec, .failure = preparation.failure, .spill = if (task_spill) |*manager| manager else null }) catch |raw_error| {
            const err = if (raw_error == error.OutOfMemory and task_memory.exhausted) error.SqlJoinBudgetExceeded else raw_error;
            switch (err) {
                error.SqlJoinBudgetExceeded, error.SqlProgramLimitExceeded, error.InvalidSqlBackendResponse, error.InvalidSqlExchange, error.SqlExecutionUnauthorized, error.InvalidSqlExecutionState, error.InvalidSqlDistributedPlan, error.TaskRetryBudgetExceeded => {
                    std.log.warn("distributed SQL task failed query={s} stage={d} task={d} err={s}", .{ ticket.query.id, ticket.stage, ticket.task, @errorName(err) });
                    try self.store().terminate(self.a, key, claim, .failed, @errorName(err));
                },
                else => return err,
            }
        };
    }
    fn executeClaimed(self: Service, ticket: plan.Ticket, a: A, task_allocator: A, task_memory: *local.sql_memory_budget, query: state.Record, key: []const u8, claim: state.Claim, attempt_limit: u16, task_context: Context, preparation: TaskPreparation) !void {
        // Retry admission is resolved before acquiring the lease; a successful
        // first attempt never reads the sidecar.
        if (claim.epoch > attempt_limit) return error.TaskRetryBudgetExceeded;
        const context = task_context;
        var scoped_service = self;
        scoped_service.context = context;
        if (preparation.failure) |err| return err;
        var spec = preparation.spec orelse try scoped_service.loadPlan(a, ticket.query);
        if (claim.epoch > spec.limits.max_attempts) return error.TaskRetryBudgetExceeded;
        if (task_memory.live > spec.limits.task_memory) return error.SqlJoinBudgetExceeded;
        task_memory.limit = @intCast(spec.limits.task_memory);
        spec = try scoped_service.resolvePhysical(a, spec, query);
        const task = try scoped_service.hydrateTask(a, spec, try taskFor(spec, ticket.stage, ticket.task));
        const inputs = try scoped_service.loadDependencies(a, spec, ticket.query, task);
        var objects = self.exchange_store;
        objects.context = context;
        const executor: runner.Runner = .{ .a = task_allocator, .source = self.source, .exchange_store = objects, .context = context, .spill = preparation.spill, .build_cache = self.build_cache };
        const output = try executor.run(ticket.query.id, spec, task, inputs);
        defer task_allocator.free(output.key);
        defer if (output.matches) |witness| task_allocator.free(witness.key);
        try context.ensureActive();
        // Uses a fresh wall-clock reading, never the claim's stale timestamp.
        try scoped_service.store().complete(self.a, key, claim, output);
    }
    // Mutable CAS records hold only hashes/references. Statistics are fixed by
    // virtual partition count; tile pages are immutable and capped at 128 rows.
    const Adaptive = struct {
        cursor: u32 = 0,
        bytes: []u64,
        rows: []u64,
        right_bytes: []u64,
        left_counts: []u32,
        right_counts: []u32,
        boundaries: []const u16 = &.{},
        parts: []physical.Part = &.{},
        part: u16 = 0,
        map: u32 = 0,
        // Released checkpoints serialize both empty arrays, including during the counting pass.
        left_buffer: [0]physical.Tile = .{},
        right_buffer: [0]physical.Tile = .{},
        shared_tiles: bool = false,
        tile_buffers: ?state.Output = null,

        fn validate(self: Adaptive, partitions: usize, maps: u32) !void {
            if (self.bytes.len != partitions or self.rows.len != partitions or self.right_bytes.len != partitions or
                self.left_counts.len != partitions or self.right_counts.len != partitions or self.cursor > maps or
                self.map > maps or self.part > self.parts.len)
                return error.InvalidSqlExecutionState;
            // Each processed map contributes at most once per partition.
            for (self.left_counts, self.right_counts) |left, right|
                if (@as(u64, left) + right > self.cursor) return error.InvalidSqlExecutionState;
            if (self.boundaries.len == 0) {
                if (self.shared_tiles or self.parts.len != 0 or self.map != 0 or self.tile_buffers != null)
                    return error.InvalidSqlExecutionState;
                return;
            }
            if (!self.shared_tiles or self.cursor != maps or self.boundaries.len < 2 or
                self.boundaries[0] != 0 or self.boundaries[self.boundaries.len - 1] != partitions)
                return error.InvalidSqlExecutionState;
            for (self.boundaries[1..], self.boundaries[0 .. self.boundaries.len - 1]) |end, begin|
                if (end <= begin) return error.InvalidSqlExecutionState;
            if (self.part != 0 and (self.part != self.parts.len or self.map != maps or self.tile_buffers != null))
                return error.InvalidSqlExecutionState;
            for (self.parts, 0..) |part, i| {
                if (part.partition >= partitions or (i != 0 and self.parts[i - 1].partition >= part.partition)) return error.InvalidSqlExecutionState;
                inline for (.{ part.left_pages, part.right_pages }, .{ self.left_counts[part.partition], self.right_counts[part.partition] }) |pages, total| {
                    var written: u32 = 0;
                    for (pages, 0..) |page, page_index| {
                        if (page.first != written or page.count == 0 or page.count > physical.page_tiles or
                            (page.count < physical.page_tiles and (self.map != maps or page_index + 1 != pages.len)) or
                            page.count > total - written) return error.InvalidSqlExecutionState;
                        written += page.count;
                    }
                }
            }
        }
    };
    const Resolution = union(enum) { pending: state.Output, done: struct { reference: state.Output, index: physical.Index } };
    fn putMetadata(self: Service, a: A, query: state.Query, label: []const u8, bytes: []const u8, limit: usize) !state.Output {
        if (bytes.len > limit) return error.SqlJoinBudgetExceeded;
        const hash = digest(bytes);
        const key = try std.fmt.allocPrint(a, "{s}/sql-exchange/{d:0>20}/{s}/{s}.{s}.json", .{ self.exchange_store.prefix, query.expires_ms, query.id, hash, label });
        var writer = self;
        writer.state_store.client = self.exchange_store.client;
        writer.state_store.bucket = self.exchange_store.bucket;
        try writer.immutable(a, key, bytes, limit);
        return .{ .key = key, .hash = hash, .bytes = bytes.len };
    }
    fn getMetadata(self: Service, a: A, ref: state.Output, limit: usize) ![]const u8 {
        if (ref.bytes > limit) return error.SqlJoinBudgetExceeded;
        var client = self.exchange_store.client;
        client.allocator = a;
        var object = try client.getObject(self.exchange_store.bucket, ref.key, .{ .skip_metadata_probe = true, .max_response_bytes = limit, .cancellation = local.serverless_external_source_mod.lake_catalog.types.contextCancellation(&self.context) });
        defer object.deinit(a);
        if (object.body.len != ref.bytes or !std.mem.eql(u8, &digest(object.body), &ref.hash)) return error.InvalidSqlExchange;
        return a.dupe(u8, object.body);
    }
    pub fn resolvePhysical(self: Service, a: A, spec: plan.Plan, record: state.Record) !plan.Plan {
        if (record.physical) |ref| {
            const index = try record_reader.parseFromSliceLeaky(physical.Index, a, try self.getMetadata(a, ref, physical.max_index_bytes), .{ .allocate = .alloc_always });
            return spec.withPhysical(index.boundaries, index.skew);
        }
        return spec.withPhysical(record.reduce_boundaries, record.skew);
    }
    fn metadataWorkContext(self: Service) Context {
        var context = self.context;
        const now = @import("antfly_platform").time.monotonicNs();
        // Leave half of the remaining turn for immutable metadata publication
        // and the query CAS. Child cancellation must not cancel that checkpoint.
        const budget = if (context.deadline_ns) |deadline| @min(3 * std.time.ns_per_s, (deadline -| now) / 2) else 3 * std.time.ns_per_s;
        context.deadline_ns = now +| budget;
        return context;
    }
    const Metadata = struct { output: state.Output, partitions: []const exchange.Partition = &.{} };
    const metadata_width = 8;
    /// One native wave uses private arenas, never concurrent allocation into the
    /// caller's turn arena. Hosted execution remains serial and operation-bounded.
    fn metadataWindow(self: Service, a: A, query: state.Query, stage: u32, first: u32, count: usize, directories: bool) ![]Metadata {
        if (count > metadata_width) return error.InvalidSqlExecutionState;
        const Job = struct {
            service: Service,
            arena: std.heap.ArenaAllocator,
            query: state.Query,
            stage: u32,
            id: u32,
            directories: bool,
            value: ?Metadata = null,
            failure: ?anyerror = null,
            fn run(job: *@This()) void {
                job.value = job.read() catch |err| {
                    job.failure = err;
                    return;
                };
            }
            fn read(job: *@This()) !Metadata {
                const allocator = job.arena.allocator();
                const ref = try job.service.loadAccepted(allocator, job.query, job.stage, job.id);
                if (!job.directories) return .{ .output = ref };
                var objects = job.service.exchange_store;
                objects.context = job.service.context;
                const footer = try objects.footer(allocator, ref);
                return .{ .output = ref, .partitions = footer.partitions };
            }
        };
        var jobs: [metadata_width]Job = undefined;
        for (jobs[0..count], 0..) |*job, offset| job.* = .{ .service = self, .arena = .init(self.a), .query = query, .stage = stage, .id = first + @as(u32, @intCast(offset)), .directories = directories };
        defer for (jobs[0..count]) |*job| job.arena.deinit();
        if (!@import("builtin").single_threaded and self.context.io != null) {
            const io = self.context.io.?;
            var group: std.Io.Group = .init;
            defer group.cancel(io);
            for (jobs[0..count]) |*job| try group.concurrent(io, Job.run, .{job});
            try group.await(io);
        } else for (jobs[0..count]) |*job| job.run();
        const result = try a.alloc(Metadata, count);
        // The caller owns a turn arena; every borrowed job field is copied out
        // before the private arenas are retired, including optional witnesses.
        for (jobs[0..count], result) |job, *item| {
            if (job.failure) |err| return err;
            item.* = job.value.?;
            item.output.key = try a.dupe(u8, item.output.key);
            if (item.output.matches) |*witness| witness.key = try a.dupe(u8, witness.key);
            item.partitions = try a.dupe(exchange.Partition, item.partitions);
        }
        return result;
    }
    fn loadTile(self: Service, a: A, part: physical.Part, build: bool, ordinal: u32) !physical.Tile {
        const inline_tiles = if (build) part.right else part.left;
        if (inline_tiles.len != 0) {
            if (ordinal >= inline_tiles.len) return error.InvalidSqlExecutionState;
            return inline_tiles[ordinal];
        }
        const pages = if (build) part.right_pages else part.left_pages;
        const page_id = ordinal / physical.page_tiles;
        if (page_id >= pages.len) return error.InvalidSqlExecutionState;
        const page = pages[page_id];
        if (page.first > ordinal or ordinal - page.first >= page.count or page.count > physical.page_tiles) return error.InvalidSqlExecutionState;
        const tiles = try record_reader.parseFromSliceLeaky([]const physical.Tile, a, try self.getMetadata(a, page.output, 8192), .{ .allocate = .alloc_always });
        if (tiles.len != page.count) return error.InvalidSqlExecutionState;
        return tiles[ordinal - page.first];
    }
    fn hydrateTask(self: Service, a: A, spec: plan.Plan, original: plan.Task) !plan.Task {
        var task = original;
        if (task.kind == .tile_pair or task.kind == .finalize_probe or task.kind == .merge_probe_matches) task.left_tile = try self.loadTile(a, spec.skew[task.physical_part], false, task.tile_left);
        if (task.kind == .tile_pair or task.kind == .finalize_build or task.kind == .merge_build_matches) task.right_tile = try self.loadTile(a, spec.skew[task.physical_part], true, task.tile_right);
        return task;
    }
    fn flushTiles(self: Service, a: A, query: state.Query, part: *physical.Part, build: bool, buffer: *[]const physical.Tile) !void {
        if (buffer.len == 0) return;
        const pages = if (build) &part.right_pages else &part.left_pages;
        const first: u32 = if (pages.len == 0) 0 else pages.*[pages.len - 1].first + pages.*[pages.len - 1].count;
        const ref = try self.putMetadata(a, query, "tiles", try std.json.Stringify.valueAlloc(a, buffer.*, .{}), 8192);
        const appended = try a.alloc(physical.TilePage, pages.len + 1);
        @memcpy(appended[0..pages.len], pages.*);
        appended[pages.len] = .{ .first = first, .count = @intCast(buffer.len), .output = ref };
        pages.* = appended;
        buffer.* = &.{};
    }
    const TileBuffers = struct { left: []const physical.Tile = &.{}, right: []const physical.Tile = &.{} };
    // At most 127 retained tiles plus one eight-map wave per side/partition.
    // Packed entries avoid the allocation amplification of JSON tile objects.
    const max_tile_buffer_bytes = 4 * 1024 * 1024;
    fn readTileBuffers(self: Service, a: A, progress: Adaptive, spec: plan.Plan) ![]TileBuffers {
        const buffers = try a.alloc(TileBuffers, progress.parts.len);
        @memset(buffers, .{});
        const ref = progress.tile_buffers orelse return buffers;
        const bytes = try self.getMetadata(a, ref, max_tile_buffer_bytes);
        if (bytes.len < 2 or std.mem.readInt(u16, bytes[0..2], .little) != buffers.len) return error.InvalidSqlExecutionState;
        var offset: usize = 2;
        for (buffers) |*buffer| {
            inline for (.{ false, true }) |build| {
                if (bytes.len - offset < 2) return error.InvalidSqlExecutionState;
                const size = std.mem.readInt(u16, bytes[offset..][0..2], .little);
                offset += 2;
                if (size >= physical.page_tiles + metadata_width or @as(usize, size) * 12 > bytes.len - offset) return error.InvalidSqlExecutionState;
                const tiles = try a.alloc(physical.Tile, size);
                var previous: ?u32 = null;
                for (tiles) |*tile| {
                    const id = std.mem.readInt(u32, bytes[offset..][0..4], .little);
                    const rows = std.mem.readInt(u64, bytes[offset + 4 ..][0..8], .little);
                    if (id >= progress.map or (id < spec.right.splits) != build or rows == 0 or (if (previous) |prior| id <= prior else false)) return error.InvalidSqlExecutionState;
                    tile.* = .{ .map = id, .rows = rows };
                    previous = id;
                    offset += 12;
                }
                if (build) buffer.right = tiles else buffer.left = tiles;
            }
        }
        if (offset != bytes.len) return error.InvalidSqlExecutionState;
        return buffers;
    }
    fn writeTileBuffers(self: Service, a: A, query: state.Query, buffers: []const TileBuffers) !state.Output {
        var size: usize = 2 + buffers.len * 4;
        for (buffers) |buffer| size += (buffer.left.len + buffer.right.len) * 12;
        if (size > max_tile_buffer_bytes) return error.SqlJoinBudgetExceeded;
        const bytes = try a.alloc(u8, size);
        std.mem.writeInt(u16, bytes[0..2], @intCast(buffers.len), .little);
        var offset: usize = 2;
        for (buffers) |buffer| {
            for ([_][]const physical.Tile{ buffer.left, buffer.right }) |tiles| {
                std.mem.writeInt(u16, bytes[offset..][0..2], @intCast(tiles.len), .little);
                offset += 2;
                for (tiles) |tile| {
                    std.mem.writeInt(u32, bytes[offset..][0..4], tile.map.?, .little);
                    std.mem.writeInt(u64, bytes[offset + 4 ..][0..8], tile.rows, .little);
                    offset += 12;
                }
            }
        }
        return self.putMetadata(a, query, "tile-buffers", bytes, max_tile_buffer_bytes);
    }
    fn coalesceShared(self: Service, a: A, spec: plan.Plan, query: state.Query, progress: *Adaptive, count: u32) !void {
        if (progress.map > count) return error.InvalidSqlExecutionState;
        const buffers = try self.readTileBuffers(a, progress.*, spec);
        var flushed: usize = 0;
        var work = self;
        work.context = self.metadataWorkContext();
        // Flush at most eight immutable pages in a turn. A wave that fills many
        // partitions cannot turn into hundreds of serial PUTs before checkpoint.
        flush: for (buffers, progress.parts) |*buffer, *part| {
            inline for (.{ false, true }) |build| {
                const pending = if (build) &buffer.right else &buffer.left;
                if (flushed < metadata_width and (pending.len >= physical.page_tiles or (progress.map == count and pending.len != 0))) {
                    if (flushed != 0) work.context.ensureActive() catch break :flush;
                    const end = @min(physical.page_tiles, pending.len);
                    var page = pending.*[0..end];
                    work.flushTiles(a, query, part, build, &page) catch |err| {
                        if (flushed != 0 and (err == error.DeadlineExceeded or err == error.Canceled or err == error.Cancelled)) {
                            try self.context.ensureActive();
                            break :flush;
                        }
                        return err;
                    };
                    pending.* = pending.*[end..];
                    flushed += 1;
                }
            }
        }
        if (flushed == 0 and progress.map < count) {
            const end = @min(count, progress.map + metadata_width);
            const metadata = try self.metadataWindow(a, query, 0, progress.map, end - progress.map, true);
            for (metadata, progress.map..) |directory, id| {
                if (directory.partitions.len != spec.partitions) return error.InvalidSqlExchange;
                for (buffers, progress.parts) |*buffer, part| {
                    const rows = directory.partitions[part.partition].rows;
                    if (rows == 0) continue;
                    const pending = if (id < spec.right.splits) &buffer.right else &buffer.left;
                    const appended = try a.alloc(physical.Tile, pending.len + 1);
                    @memcpy(appended[0..pending.len], pending.*);
                    appended[pending.len] = .{ .map = @intCast(id), .rows = rows };
                    pending.* = appended;
                }
            }
            progress.map = end;
        }
        const empty = for (buffers) |buffer| {
            if (buffer.left.len != 0 or buffer.right.len != 0) break false;
        } else true;
        if (progress.map == count and empty) {
            progress.part = @intCast(progress.parts.len);
            progress.tile_buffers = null;
        } else progress.tile_buffers = try self.writeTileBuffers(a, query, buffers);
    }
    fn coalesce(self: Service, a: A, spec: plan.Plan, query: state.Query, previous: ?state.Output) !Resolution {
        var progress: Adaptive = if (previous) |ref|
            try record_reader.parseFromSliceLeaky(Adaptive, a, try self.getMetadata(a, ref, physical.max_index_bytes), .{ .allocate = .alloc_always })
        else blk: {
            const bytes = try a.alloc(u64, spec.partitions);
            @memset(bytes, 0);
            const rows = try a.alloc(u64, spec.partitions);
            @memset(rows, 0);
            const right_bytes = try a.alloc(u64, spec.partitions);
            @memset(right_bytes, 0);
            const left_counts = try a.alloc(u32, spec.partitions);
            @memset(left_counts, 0);
            const right_counts = try a.alloc(u32, spec.partitions);
            @memset(right_counts, 0);
            break :blk .{ .bytes = bytes, .rows = rows, .right_bytes = right_bytes, .left_counts = left_counts, .right_counts = right_counts };
        };
        const count = try spec.stageTasks(0);
        try progress.validate(spec.partitions, count);
        if (progress.boundaries.len == 0) {
            const end = @min(count, progress.cursor + metadata_width);
            const metadata = try self.metadataWindow(a, query, 0, progress.cursor, end - progress.cursor, true);
            for (metadata, progress.cursor..) |directory, id| {
                if (directory.partitions.len != spec.partitions) return error.InvalidSqlExchange;
                for (directory.partitions, 0..) |partition, index| {
                    progress.bytes[index] +|= partition.retained_bytes;
                    progress.rows[index] +|= partition.rows;
                    if (id < spec.right.splits) progress.right_bytes[index] +|= partition.retained_bytes;
                    if (partition.rows != 0) {
                        if (id < spec.right.splits) progress.right_counts[index] += 1 else progress.left_counts[index] += 1;
                    }
                }
            }
            progress.cursor = end;
            if (end == count) {
                var boundaries: std.ArrayList(u16) = .empty;
                try boundaries.append(a, 0);
                var total_bytes: u64 = 0;
                var total_rows: u64 = 0;
                for (progress.bytes, progress.rows, 0..) |size, row_count, index| {
                    if (index > boundaries.items[boundaries.items.len - 1] and (total_bytes +| size > spec.limits.task_memory / 8 or total_rows +| row_count > spec.limits.task_scan_rows / 2)) {
                        try boundaries.append(a, @intCast(index));
                        total_bytes = 0;
                        total_rows = 0;
                    }
                    total_bytes +|= size;
                    total_rows +|= row_count;
                }
                try boundaries.append(a, spec.partitions);
                progress.boundaries = boundaries.items;
                var parts: std.ArrayList(physical.Part) = .empty;
                for (0..spec.partitions) |index| {
                    if (progress.bytes[index] <= spec.limits.task_memory / 8 and progress.rows[index] <= spec.limits.task_scan_rows / 2) continue;
                    const left = progress.left_counts[index];
                    const right = progress.right_counts[index];
                    try parts.append(a, .{ .partition = @intCast(index), .left_count = if (left == 0) null else left, .right_count = if (right == 0) null else right, .left = if (left == 0) &.{.{}} else &.{}, .right = if (right == 0) &.{.{}} else &.{} });
                }
                progress.parts = parts.items;
                progress.shared_tiles = true;
                _ = spec.withPhysical(progress.boundaries, progress.parts) catch |err| switch (err) {
                    error.Overflow => return error.SqlJoinBudgetExceeded,
                    else => return err,
                };
            }
        } else if (progress.part < progress.parts.len) {
            try self.coalesceShared(a, spec, query, &progress, count);
        }
        if (progress.boundaries.len != 0 and progress.part == progress.parts.len) {
            const index: physical.Index = .{ .boundaries = progress.boundaries, .skew = progress.parts };
            const ref = try self.putMetadata(a, query, "physical", try std.json.Stringify.valueAlloc(a, index, .{}), physical.max_index_bytes);
            return .{ .done = .{ .reference = ref, .index = index } };
        }
        return .{ .pending = try self.putMetadata(a, query, "adaptive", try std.json.Stringify.valueAlloc(a, progress, .{}), physical.max_index_bytes) };
    }
    pub const ResultPage = struct { pages: []const state.Output, rows: u64, previous: ?state.Output = null };
    const ResultProgress = struct { cursor: u32 = 0, rows: u64 = 0, head: ?state.Output = null };
    pub fn readResultPage(self: Service, a: A, ref: state.Output) !ResultPage {
        return record_reader.parseFromSliceLeaky(ResultPage, a, try self.getMetadata(a, ref, 128 * 1024), .{ .allocate = .alloc_always });
    }
    fn assembleResult(self: Service, a: A, spec: plan.Plan, query: state.Query, query_key: []const u8, claim: state.Claim, previous: ?state.Output) !bool {
        var progress: ResultProgress = if (previous) |ref| try record_reader.parseFromSliceLeaky(ResultProgress, a, try self.getMetadata(a, ref, physical.max_index_bytes), .{ .allocate = .alloc_always }) else .{};
        const count = try tasks(spec, spec.finalStage() - 1);
        if (progress.cursor > count) return error.InvalidSqlExecutionState;
        const capacity = @min(count - progress.cursor, 64);
        const storage_ = try a.alloc(state.Output, capacity);
        var used: usize = 0;
        var rows: u64 = 0;
        var work = self;
        work.context = self.metadataWorkContext();
        while (used < capacity) {
            if (used != 0) work.context.ensureActive() catch break;
            const parallel = !@import("builtin").single_threaded and work.context.io != null;
            const width = @min(capacity - used, if (parallel) @as(usize, metadata_width) else 1);
            const metadata = work.metadataWindow(a, query, spec.finalStage() - 1, progress.cursor + @as(u32, @intCast(used)), width, false) catch |err| {
                if (used != 0 and (err == error.DeadlineExceeded or err == error.Canceled or err == error.Cancelled)) {
                    try self.context.ensureActive();
                    break;
                }
                return err;
            };
            for (metadata) |item| {
                storage_[used] = item.output;
                storage_[used].matches = null;
                rows = try std.math.add(u64, rows, item.output.rows);
                used += 1;
            }
        }
        const pages = storage_[0..used];
        const end = progress.cursor + @as(u32, @intCast(used));
        progress.rows = try std.math.add(u64, progress.rows, rows);
        if (progress.head == null and progress.cursor == 0 and end == count) return self.completeResult(a, query, query_key, claim, .{ .query = query, .pages = pages, .rows = progress.rows });
        const page_ref = try self.putMetadata(a, query, "result-page", try std.json.Stringify.valueAlloc(a, ResultPage{ .pages = pages, .rows = rows, .previous = progress.head }, .{}), 128 * 1024);
        progress.head = page_ref;
        progress.cursor = end;
        if (end == count) return self.completeResult(a, query, query_key, claim, .{ .query = query, .manifests = &.{page_ref}, .rows = progress.rows });
        const checkpoint = try self.putMetadata(a, query, "result-progress", try std.json.Stringify.valueAlloc(a, progress, .{}), physical.max_index_bytes);
        try self.store().saveResultProgress(a, query_key, claim, checkpoint);
        return false;
    }
    fn completeResult(self: Service, a: A, query: state.Query, query_key: []const u8, claim: state.Claim, result: Result) !bool {
        const bytes = try std.json.Stringify.valueAlloc(a, result, .{});
        const ref = try self.putMetadata(a, query, "result", bytes, physical.max_index_bytes);
        var output = ref;
        output.rows = result.rows;
        try self.store().complete(a, query_key, claim, output);
        return true;
    }
    fn loadAccepted(self: Service, a: A, query: state.Query, stage: u32, id: u32) !state.Output {
        const key = try self.store().key(a, query, stage, id);
        var loaded = (try self.store().load(a, key)) orelse return error.InvalidSqlExecutionState;
        defer loaded.deinit(a);
        if (loaded.value.status != .succeeded) return error.InvalidSqlExecutionState;
        var result = loaded.value.output.?;
        result.key = try a.dupe(u8, result.key);
        if (result.matches) |*witness| witness.key = try a.dupe(u8, witness.key);
        return result;
    }
    fn loadDependencies(self: Service, a: A, spec: plan.Plan, query: state.Query, descriptor: plan.Task) ![]const state.Output {
        const stage = descriptor.stage;
        const task = descriptor.task;
        if (descriptor.kind == .passthrough) {
            const refs = try a.alloc(state.Output, 1);
            refs[0] = try self.loadAccepted(a, query, spec.joinStage(), descriptor.dependent);
            return refs;
        }
        if (descriptor.kind == .tile_pair or descriptor.kind == .finalize_probe or descriptor.kind == .finalize_build or descriptor.kind == .merge_probe_matches or descriptor.kind == .merge_build_matches) {
            var refs: std.ArrayList(state.Output) = .empty;
            const part = spec.skew[descriptor.physical_part];
            if (descriptor.kind == .tile_pair) {
                if (descriptor.left_tile.map) |id| try refs.append(a, try self.loadAccepted(a, query, 0, id));
                if (descriptor.right_tile.map) |id| try refs.append(a, try self.loadAccepted(a, query, 0, id));
            } else {
                const build = descriptor.kind == .finalize_build or descriptor.kind == .merge_build_matches;
                const merging = descriptor.kind == .merge_probe_matches or descriptor.kind == .merge_build_matches;
                const tile = if (build) descriptor.right_tile else descriptor.left_tile;
                if (!merging) if (tile.map) |id| try refs.append(a, try self.loadAccepted(a, query, 0, id));
                const opposite = if (build) part.leftCount() else part.rightCount();
                const level = if (merging) descriptor.stage - spec.joinStage() - 1 else plan.Plan.witnessLevels(opposite);
                const groups = plan.Plan.witnessGroups(opposite, level);
                const begin = if (merging) descriptor.witness_group * 32 else 0;
                const end = if (merging) @min(groups, begin + 32) else groups;
                const ordinal = if (build) descriptor.tile_right else descriptor.tile_left;
                for (begin..end) |index| {
                    if (level == 0) {
                        const pair_id = try physical.pairId(spec.skew, spec.reduce_boundaries, spec.reduceCount(), .{ .part = descriptor.physical_part, .left = if (build) @intCast(index) else ordinal, .right = if (build) ordinal else @intCast(index) });
                        try refs.append(a, try self.loadAccepted(a, query, spec.joinStage(), pair_id));
                    } else {
                        const id = try spec.witnessOffset(descriptor.physical_part, build, level) + ordinal * groups + @as(u32, @intCast(index));
                        try refs.append(a, try self.loadAccepted(a, query, spec.joinStage() + level, id));
                    }
                }
            }
            return refs.items;
        }
        if (descriptor.kind == .consolidate or (stage == spec.joinStage() and spec.inputLevels() != 0 and descriptor.kind != .bucket_join)) {
            var refs: std.ArrayList(state.Output) = .empty;
            if (descriptor.kind == .consolidate) {
                const previous = stage - 1;
                const right = plan.Plan.inputGroups(spec.right.splits, previous);
                const left = if (spec.strategy == .broadcast) 0 else plan.Plan.inputGroups(spec.left.splits, previous);
                const begin = descriptor.dependent * 32;
                const end = @min(if (descriptor.build) right else left, begin + 32);
                const base = (if (previous == 0) @as(u32, 0) else descriptor.reducer * (right + left)) + (if (descriptor.build) @as(u32, 0) else right);
                for (begin..end) |id| try refs.append(a, try self.loadAccepted(a, query, previous, base + @as(u32, @intCast(id))));
            } else {
                const reducer = descriptor.reducer;
                const width: u32 = if (spec.strategy == .broadcast) 1 else 2;
                for (0..width) |id| try refs.append(a, try self.loadAccepted(a, query, stage - 1, reducer * width + @as(u32, @intCast(id))));
            }
            return refs.items;
        }
        var dependencies: std.ArrayList(state.Output) = .empty;
        if (stage >= 1) {
            const previous = stage - 1;
            const count = try tasks(spec, previous);
            const begin = if (stage > spec.outputStage()) task * 32 else 0;
            const end = if (stage > spec.outputStage()) @min(count, begin + 32) else count;
            for (begin..end) |id| {
                const dependency_key = try self.store().key(a, query, previous, @intCast(id));
                var dependency = (try self.store().load(a, dependency_key)) orelse return error.InvalidSqlExecutionState;
                defer dependency.deinit(a);
                if (dependency.value.status != .succeeded) return error.InvalidSqlExecutionState;
                var output = dependency.value.output.?;
                output.key = try a.dupe(u8, output.key);
                try dependencies.append(a, output);
            }
        }
        return dependencies.items;
    }
    pub fn turn(self: Service, query: state.Query, dispatcher: Dispatcher) !bool {
        if (self.async_control) {
            const key = try self.store().key(self.a, query, null, 0);
            defer self.a.free(key);
            var current = (try self.store().load(self.a, key)) orelse return error.SqlExecutionNotFound;
            defer current.deinit(self.a);
            try self.authorize(query, current.value);
            if (current.value.terminal()) self.retire(query);
            if (current.value.status == .succeeded) return true;
            if (current.value.terminal()) return error.SqlExecutionFailed;
            if (self.notification) |notification| notification.ensureScheduled(self.tenant, query);
            return false;
        }
        var scoped = self;
        if (self.coordination != null) {
            const deadline = @import("antfly_platform").time.monotonicNs() +| 10_000 * std.time.ns_per_ms;
            scoped.context.deadline_ns = if (scoped.context.deadline_ns) |parent| @min(parent, deadline) else deadline;
        }
        return scoped.turnBounded(query, dispatcher) catch |err| {
            if (self.coordination != null and (err == error.Canceled or err == error.Cancelled or err == error.DeadlineExceeded)) {
                // A scheduling quantum is not the statement deadline. Persisted
                // intent is replayable; allow the caller to keep polling.
                self.context.ensureActive() catch return err;
                self.notify(query);
                return false;
            }
            return err;
        };
    }
    fn turnBounded(self: Service, query: state.Query, dispatcher: Dispatcher) !bool {
        if (self.coordination) |coordination| if (!coordination.enter(coordination.ptr, query)) return false;
        defer if (self.coordination) |coordination| coordination.leave(coordination.ptr, query);
        errdefer if (self.coordination) |coordination| coordination.retry(coordination.ptr, query);
        const key = try self.store().key(self.a, query, null, 0);
        defer self.a.free(key);
        var current = (try self.store().load(self.a, key)) orelse return error.SqlExecutionNotFound;
        defer current.deinit(self.a);
        try self.authorize(query, current.value);
        if (current.value.terminal()) self.retire(query);
        if (current.value.status == .succeeded) return true;
        if (current.value.status == .failed or current.value.status == .cancelled) return error.SqlExecutionFailed;
        // Native delivery completion wakes orchestration. While a bounded
        // dispatch window is outstanding, avoid rereading every task on each
        // foreground poll. Keep twenty seconds of lease margin and always let
        // durable cancellation through. Hosted dispatch has no local registry.
        if (!current.value.pending_admission and current.value.pending_after == null and !current.value.cancel_requested and current.value.pending.len != 0 and current.value.status == .running and std.mem.eql(u8, current.value.owner, self.owner) and current.value.until_ms > self.clock.now() +| 20_000) {
            if (self.coordination) |coordination| if (!coordination.delivery_ready(coordination.ptr, query)) return false;
        }
        const claim: state.Claim = if (current.value.status == .running and std.mem.eql(u8, current.value.owner, self.owner) and current.value.until_ms > self.clock.now()) .{ .owner = self.owner, .epoch = current.value.epoch } else (try self.store().claim(self.a, key, self.owner, 60_000)) orelse return false;
        self.notify(query);
        return self.tick(query, claim, dispatcher);
    }
    pub fn requestCancel(self: Service, query: state.Query) !void {
        var arena = std.heap.ArenaAllocator.init(self.a);
        defer arena.deinit();
        const a = arena.allocator();
        const key = try self.store().key(a, query, null, 0);
        var current = (try self.store().load(a, key)) orelse return error.SqlExecutionNotFound;
        defer current.deinit(a);
        try self.authorize(query, current.value);
        try self.store().requestCancel(a, key);
        self.retire(query);
        self.notify(query);
    }
    pub fn cancel(self: Service, query: state.Query, claim: state.Claim) !void {
        const key = try self.store().key(self.a, query, null, 0);
        defer self.a.free(key);
        var current = (try self.store().load(self.a, key)) orelse return error.SqlExecutionNotFound;
        defer current.deinit(self.a);
        try self.authorize(query, current.value);
        try self.store().terminate(self.a, key, claim, .cancelled, "Cancelled");
        self.retire(query);
    }
    pub fn pollResult(self: Service, a: A, query: state.Query) !?Result {
        const key = try self.store().key(a, query, null, 0);
        defer a.free(key);
        var current = (try self.store().load(a, key)) orelse return error.SqlExecutionNotFound;
        defer current.deinit(a);
        try self.authorize(query, current.value);
        if (current.value.terminal()) self.retire(query);
        if (current.value.expires_ms <= self.clock.now()) return error.SqlQueryExpired;
        if (current.value.status == .failed) {
            if (current.value.failure) |failure| {
                if (std.mem.eql(u8, failure, "SqlJoinBudgetExceeded") or std.mem.eql(u8, failure, "SqlProgramLimitExceeded")) return error.SqlJoinBudgetExceeded;
            }
            return error.SqlExecutionFailed;
        }
        if (current.value.status == .cancelled) return error.Canceled;
        if (current.value.status != .succeeded) return null;
        const output = current.value.output.?;
        var client = self.exchange_store.client;
        client.allocator = a;
        var object = try client.getObject(self.exchange_store.bucket, output.key, .{ .skip_metadata_probe = true, .max_response_bytes = 4 * 1024 * 1024, .cancellation = local.serverless_external_source_mod.lake_catalog.types.contextCancellation(&self.context) });
        defer object.deinit(a);
        if (!std.mem.eql(u8, &digest(object.body), &output.hash)) return error.InvalidSqlExchange;
        const value = try record_reader.parseFromSliceLeaky(Result, a, object.body, .{ .allocate = .alloc_always });
        if (value.version != 2 or !std.meta.eql(value.query, query) or value.rows != output.rows) return error.InvalidSqlExchange;
        return value;
    }
};

test "distributed SQL resumes released adaptive checkpoint phases" {
    const a = std.testing.allocator;
    // The released writer included both empty buffers during counting and tiling.
    const fields = "\"bytes\":[0],\"rows\":[0],\"right_bytes\":[0],\"left_counts\":[0],\"right_counts\":[0],\"left_buffer\":[],\"right_buffer\":[]";
    const counting = try std.json.parseFromSlice(Service.Adaptive, a, "{" ++ fields ++ ",\"shared_tiles\":false}", .{});
    defer counting.deinit();
    try counting.value.validate(1, 1);
    const tiling = try std.json.parseFromSlice(Service.Adaptive, a, "{" ++ fields ++ ",\"cursor\":1,\"boundaries\":[0,1],\"shared_tiles\":true}", .{});
    defer tiling.deinit();
    try tiling.value.validate(1, 1);
    var invalid = tiling.value;
    var parts = [_]physical.Part{.{ .partition = 1 }};
    invalid.parts = &parts;
    try std.testing.expectError(error.InvalidSqlExecutionState, invalid.validate(1, 1));
    invalid = tiling.value;
    invalid.boundaries = &.{ 0, 0, 1 };
    try std.testing.expectError(error.InvalidSqlExecutionState, invalid.validate(1, 1));
    invalid = counting.value;
    var invalid_counts = [_]u32{std.math.maxInt(u32)};
    invalid.left_counts = &invalid_counts;
    try std.testing.expectError(error.InvalidSqlExecutionState, invalid.validate(1, 1));
    invalid = tiling.value;
    const output: state.Output = .{ .key = "tiles", .hash = @splat(1), .bytes = 64 };
    var pages = [_]physical.TilePage{.{ .first = std.math.maxInt(u32), .count = 1, .output = output }};
    parts[0] = .{ .partition = 0, .left_pages = &pages };
    invalid.parts = &parts;
    try std.testing.expectError(error.InvalidSqlExecutionState, invalid.validate(1, 1));
    invalid_counts[0] = 1;
    invalid.left_counts = &invalid_counts;
    invalid.map = 1;
    pages[0].first = 0;
    try invalid.validate(1, 1);
    var retired = tiling.value;
    retired.shared_tiles = false;
    try std.testing.expectError(error.InvalidSqlExecutionState, retired.validate(1, 1));
}
