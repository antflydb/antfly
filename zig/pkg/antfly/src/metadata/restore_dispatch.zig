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

//! Rebuild the durable job queue before admitting work for an assignment.
//! The host serializes transitions and proves authority using its own engine.
//! Cancellation probes must never enter consensus or wait on queue recovery.
const std = @import("std");
const sync = @import("antfly_platform").sync;
const Token = @import("antfly_local_sources").api_operation.GroupWorkToken;
const maintenance = @import("catalog_maintenance.zig");
const population = @import("query_population_job.zig");
const Context = @import("antfly_local_sources").api_operation.RequestContext;

const storage = @import("storage/mod.zig");

/// One consumer per hosted catalog. The generation is also observed by
/// the API's durable queue. Never poll, acquire authority or allocate from
/// the projection callback, which runs under the apply store lock.
pub const Progress = struct {
    generation: std.atomic.Value(u64) = .init(1),
    event: std.Io.Event = .unset,

    pub fn observe(self: *Progress, io: std.Io, signal: storage.apply_store.ProjectionSignal) void {
        if (!signal.wakesRestoreWorker()) return;
        _ = self.generation.fetchAdd(1, .release);
        self.event.set(io);
    }

    pub fn interrupt(self: *Progress, io: std.Io) void {
        self.event.set(io);
    }

    /// Capture observed before polling. Reset before comparing so a
    /// notification racing the end of the poll cannot disappear. An
    /// expired interval always yields to the host's periodic obligations.
    pub fn wait(
        self: *Progress,
        io: std.Io,
        stop: *const std.atomic.Value(bool),
        observed: u64,
        remaining_ns: u64,
    ) enum { changed, elapsed, stopped } {
        self.event.reset();
        if (stop.load(.acquire)) return .stopped;
        io.checkCancel() catch return .stopped;
        if (remaining_ns == 0) return .elapsed;
        if (self.generation.load(.acquire) != observed) return .changed;
        self.event.waitTimeout(io, .{ .duration = .{
            .raw = .fromNanoseconds(@intCast(remaining_ns)),
            .clock = .awake,
        } }) catch |err| switch (err) {
            error.Timeout => return .elapsed,
            error.Canceled => return .stopped,
        };
        return if (stop.load(.acquire)) .stopped else .changed;
    }

    /// Between ownership checks, local apply may wake the same assignment.
    /// A hint never installs a new owner. Yield to the host to acquire one
    /// through its normal authority check, even on a handback to this node.
    pub fn pollAssigned(
        self: *Progress,
        io: std.Io,
        stop: *const std.atomic.Value(bool),
        owner: Token,
        refresh_at: u64,
        group: anytype,
        worker: anytype,
    ) void {
        while (!stop.load(.acquire)) {
            const observed = self.generation.load(.acquire);
            worker.update(worker.ptr, owner, stop);
            const remaining = refresh_at -| @import("antfly_platform").time.monotonicNs();
            switch (self.wait(io, stop, observed, remaining)) {
                .elapsed, .stopped => return,
                .changed => {
                    if (std.meta.eql(@as(?Token, owner), group.localWork())) continue;
                    worker.update(worker.ptr, null, stop);
                    return;
                },
            }
        }
    }
};

/// Hosts without an existing projection observer attach this listener
/// for the same lifetime as their public application.
pub const Listener = struct {
    progress: Progress = .{},
    io: std.Io,
    registration: storage.apply_store.LifecycleListenerRegistration = undefined,

    pub fn attach(self: *Listener, store: *storage.ApplyStore) !void {
        self.registration = try store.addLifecycleListeners(
            .{ .ptr = self, .vtable = &.{ .on_projection_signal = observe } },
            .{ .ptr = self, .vtable = &.{ .matches_key = noKeys, .on_committed_key = unusedKey } },
        );
    }

    pub fn detach(self: *Listener, store: *storage.ApplyStore) void {
        // Synchronous removal drains any callbacks before the runtime is freed.
        if (!store.removeLifecycleListeners(self.registration)) unreachable;
    }

    fn observe(ptr: *anyopaque, signal: storage.apply_store.ProjectionSignal) void {
        const self: *Listener = @ptrCast(@alignCast(ptr));
        self.progress.observe(self.io, signal);
    }

    fn noKeys(_: *anyopaque, _: storage.apply_store.CommittedKeySignal) bool {
        return false;
    }

    fn unusedKey(_: *anyopaque, _: storage.apply_store.CommittedKeySignal) void {
        unreachable;
    }
};

/// Synchronize only the copy. No callers hold this lock over an RPC, an
/// authority read or a wait for an old dispatcher to stop.
pub const Assignment = struct {
    mutex: std.atomic.Mutex = .unlocked,
    token: ?Token = null,

    pub fn set(self: *Assignment, token: ?Token) void {
        sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        self.token = token;
    }

    pub fn get(self: *Assignment) ?Token {
        sync.lockYielding(&self.mutex);
        defer self.mutex.unlock();
        return self.token;
    }

    pub fn matches(self: *Assignment, token: Token) bool {
        return std.meta.eql(self.get() orelse return false, token);
    }
};

pub const Dispatch = struct {
    owner: Assignment = .{},
    active: std.atomic.Value(u64) = .init(0),
    ready: std.atomic.Value(u64) = .init(0),

    pub fn suspendWork(self: *Dispatch) void {
        self.ready.store(0, .release);
        self.active.store(0, .release);
        self.owner.set(null);
    }

    /// Fast cancellation hint only. Capture and admission check the full token.
    pub fn current(self: *const Dispatch, generation: u64) bool {
        return generation != 0 and self.active.load(.acquire) == generation;
    }

    pub fn available(self: *const Dispatch) bool {
        return self.current(self.ready.load(.acquire));
    }

    pub fn readyFor(self: *Dispatch, token: Token) bool {
        return self.ready.load(.acquire) == token.generation and self.current(token.generation) and self.owner.matches(token);
    }

    pub fn prepare(self: *Dispatch, api: anytype, token: Token) !void {
        if (self.readyFor(token)) return;
        self.suspendWork();
        if (token.generation == 0 or token.group == 0 or token.node == 0) return error.NotLeader;
        self.owner.set(token);
        self.active.store(token.generation, .release);
        errdefer self.suspendWork();
        // A fenced attempt can exit after dequeue. Rebuild the durable FIFO
        // even if the same assignment returns after a loss of quorum.
        try api.prepareRestoreLeadership(token.generation);
        self.ready.store(token.generation, .release);
    }
};

/// All hosted job operations use the catalog's validation, decoder and
/// consistent-read path. The scheduler may have changed while it ran, so
/// prove ownership again before invoking the application exactly once.
pub fn populationPort(host: anytype, comptime acquire: anytype) population.Port {
    const Host = @TypeOf(host);
    const Adapter = struct {
        fn execute(raw: *anyopaque, a: std.mem.Allocator, context: Context, job: population.Request) anyerror![]u8 {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            const self: Host = @ptrCast(@alignCast(raw));
            // Leadership loss before dispatch is a proven routing failure.
            // A stale queued token must instead fail at its coordinator.
            const owner = try acquire(self, context);
            try context.ensureActive();
            if (!self.dispatch.readyFor(owner)) return error.NotLeader;
            if (context.restore_work) |scheduled| {
                if (!std.meta.eql(owner, scheduled)) return error.MetadataMutationNotApplied;
            }
            if (context.metadata_work) |scheduled| {
                if (!std.meta.eql(owner, scheduled)) return error.MetadataMutationNotApplied;
            }
            var owned = context;
            owned.restore_work = owner;
            // The native planner can submit catalog commands of its own.
            if (job.isNativeRecovery()) owned.metadata_work = owner;
            // From here on the destination owns the submission outcome.
            return self.app.server.executeQueryPopulationJob(a, owned, job);
        }
    };
    return .{ .ptr = host, .execute = Adapter.execute };
}

/// Poll once per host wake. Session renewal is local. Only a prepared
/// worker may dispatch restore jobs. A failed wake is retried by the next
/// progress notification or periodic tick, never by replaying a mutation.
pub const Poller = struct {
    last_error: ?anyerror = null,

    pub fn tick(self: *Poller, api: anytype, stop: *const std.atomic.Value(bool), comptime prepare: anytype, args: anytype) void {
        if (stop.load(.acquire)) return;
        const assigned = @call(.auto, prepare, args) catch |err| {
            if (stop.load(.acquire)) return;
            maintenance.scheduleSessions(api);
            self.deferred(err);
            return;
        };
        if (stop.load(.acquire)) return;
        maintenance.scheduleSessions(api);
        if (assigned and !stop.load(.acquire)) {
            api.pollRestoreJobsOnce() catch |err| return self.deferred(err);
        }
        self.last_error = null;
    }

    fn deferred(self: *Poller, err: anyerror) void {
        if (err != error.Canceled and err != error.Cancelled and !@import("authority.zig").isRetryableError(err) and
            (self.last_error == null or self.last_error.? != err))
            std.log.warn("metadata job dispatch deferred err={s}", .{@errorName(err)});
        self.last_error = err;
    }
};

test "catalog restore dispatch recovers after a failed wake, suspension and incarnation change" {
    const Api = struct {
        dispatch: Dispatch = .{},
        token: Token,
        fail: bool = true,
        prepared: usize = 0,
        renewed: usize = 0,
        dispatched: usize = 0,

        pub fn prepareRestoreLeadership(self: *@This(), generation: u64) !void {
            try std.testing.expect(self.dispatch.current(generation));
            try std.testing.expect(!self.dispatch.available());
            if (self.fail) return error.NotLeader;
            self.prepared += 1;
        }

        fn admit(self: *@This()) !bool {
            try self.dispatch.prepare(self, self.token);
            return self.dispatch.readyFor(self.token);
        }

        pub fn scheduleSessionMaintenance(self: *@This()) !void {
            self.renewed += 1;
        }

        pub fn pollRestoreJobsOnce(self: *@This()) !void {
            try std.testing.expect(self.dispatch.readyFor(self.token));
            self.dispatched += 1;
        }
    };
    inline for (.{ .raft, .quepaxa }) |engine| {
        var api: Api = .{ .token = .{ .engine = engine, .group = 13, .node = 1, .generation = 7, .incarnation = @splat(1) } };
        var stop = std.atomic.Value(bool).init(false);
        var poller: Poller = .{};
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expect(!api.dispatch.available());
        try std.testing.expectEqual(0, api.dispatched);
        api.fail = false;
        poller.tick(&api, &stop, Api.admit, .{&api});
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expectEqual(1, api.prepared);
        api.dispatch.suspendWork();
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expectEqual(2, api.prepared);
        const paused = api.token;
        api.token.incarnation = @splat(2);
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expect(!api.dispatch.readyFor(paused));
        try std.testing.expectEqual(3, api.prepared);
        stop.store(true, .release);
        poller.tick(&api, &stop, Api.admit, .{&api});
        try std.testing.expectEqual(4, api.dispatched);
        try std.testing.expectEqual(5, api.renewed);
    }
}

test "catalog restore dispatch proves native authority at the read cut and never replays execution" {
    const a = std.testing.allocator;
    const Api = struct {
        executed: usize = 0,
        owner: ?Token = null,

        pub fn prepareRestoreLeadership(_: *@This(), _: u64) !void {}
        pub fn executeQueryPopulationJob(self: *@This(), _: std.mem.Allocator, ctx: Context, job: population.Request) ![]u8 {
            try std.testing.expect(job.isNativeRecovery());
            try std.testing.expectEqualDeep(self.owner, ctx.restore_work);
            try std.testing.expectEqualDeep(self.owner, ctx.metadata_work);
            self.executed += 1;
            ctx.markSQLSubmission();
            return error.MetadataSnapshotUnavailable;
        }
    };
    const Host = struct {
        app: struct { server: Api = .{} } = .{},
        dispatch: Dispatch = .{},
        token: Token,
        decoder: usize = 0,
        reads: usize = 0,
        captures: usize = 0,
        lost: bool = false,

        pub fn ensureTableTopologyProtocolReadyWithContext(self: *@This(), _: Context, version: u16) !u16 {
            self.decoder += 1;
            return version;
        }
        pub fn ensureLinearizableReadWithContext(self: *@This(), _: Context) !void {
            self.reads += 1;
            if (self.reads == 1) return error.MetadataSnapshotUnavailable;
        }
        fn capture(self: *@This(), _: Context) !Token {
            self.captures += 1;
            if (self.lost) return error.NotLeader;
            return self.token;
        }
        fn run(self: *@This(), context: Context, request: population.Request) ![]u8 {
            return @import("../system_catalog/operations.zig").callQueryPopulationJob(self, std.testing.allocator, context, request, populationPort(self, capture));
        }
    };
    const job = try population.testLostNative();
    try job.validate(a);
    inline for (.{ .raft, .quepaxa }) |engine| {
        var host: Host = .{ .token = .{ .engine = engine, .group = 17, .node = 1, .generation = 8, .incarnation = @splat(1) } };
        var submitted = false;
        var context: Context = .{ .setting_admin = true, .sql_completion_submission = &submitted };
        try std.testing.expectError(error.Forbidden, host.run(.{}, job));
        try std.testing.expectEqual(0, host.decoder);
        try host.dispatch.prepare(&host.app.server, host.token);
        host.lost = true;
        try std.testing.expectError(error.NotLeader, host.run(context, job));
        try std.testing.expectEqual(2, host.reads);
        try std.testing.expectEqual(1, host.captures);
        host.lost = false;
        const stale = host.token;
        host.token.incarnation = @splat(7);
        try std.testing.expectError(error.NotLeader, host.run(context, job));
        try host.dispatch.prepare(&host.app.server, host.token);
        context.restore_work = stale;
        try std.testing.expectError(error.MetadataMutationNotApplied, host.run(context, job));
        context.restore_work = null;
        context.metadata_work = stale;
        try std.testing.expectError(error.MetadataMutationNotApplied, host.run(context, job));
        context.metadata_work = null;
        try std.testing.expect(!submitted);
        try std.testing.expectEqual(0, host.app.server.executed);
        host.app.server.owner = host.token;
        try std.testing.expectError(error.MetadataSnapshotUnavailable, host.run(context, job));
        try std.testing.expect(submitted);
        try std.testing.expectEqual(1, host.app.server.executed);
        try std.testing.expectEqual(5, host.captures);
        try std.testing.expectEqual(5, host.decoder);
        try std.testing.expectEqual(6, host.reads);
    }
}

test "catalog restore progress cannot lose a racing apply or postpone an expired ownership check" {
    const io = std.testing.io;
    var progress: Progress = .{};
    var stop = std.atomic.Value(bool).init(false);
    const observed = progress.generation.load(.acquire);
    progress.observe(io, .{ .kind = .store, .metadata_group_id = 1, .store_reports_changed = false });
    progress.observe(io, .{ .kind = .table, .metadata_group_id = 1 });
    try std.testing.expectEqual(observed, progress.generation.load(.acquire));
    try std.testing.expect(!progress.event.isSet());

    // Both signals arrive during execution, before the waiter resets.
    progress.observe(io, .{ .kind = .restore_job, .metadata_group_id = 1 });
    progress.observe(io, .{ .kind = .restore_progress, .metadata_group_id = 1 });
    try std.testing.expect(progress.event.isSet());
    try std.testing.expectEqual(.changed, progress.wait(io, &stop, observed, std.time.ns_per_s));
    const latest = progress.generation.load(.acquire);
    try std.testing.expectEqual(observed + 2, latest);
    try std.testing.expectEqual(.elapsed, progress.wait(io, &stop, latest, std.time.ns_per_ms));
    progress.observe(io, .{ .kind = .schema_progress, .metadata_group_id = 1 });
    try std.testing.expectEqual(.elapsed, progress.wait(io, &stop, latest, 0));
    stop.store(true, .release);
    progress.interrupt(io);
    try std.testing.expectEqual(.stopped, progress.wait(io, &stop, latest, std.time.ns_per_s));
    try std.testing.expectEqual(latest + 1, progress.generation.load(.acquire));
}

test "catalog restore progress suspends an original assignment after same-node handback" {
    const Host = struct {
        progress: Progress = .{},
        current: Token,
        polls: usize = 0,
        suspended: usize = 0,

        pub fn localWork(self: *@This()) ?Token {
            return self.current;
        }

        fn update(self: *@This(), token: ?Token, _: *const std.atomic.Value(bool)) void {
            if (token == null) {
                self.suspended += 1;
                return;
            }
            self.polls += 1;
            if (self.polls == 2) self.current.generation += 2;
            if (self.polls <= 2)
                self.progress.observe(std.testing.io, .{ .kind = .restore_job, .metadata_group_id = 9 });
        }
    };
    inline for (.{ .raft, .quepaxa }) |engine| {
        var host: Host = .{ .current = .{ .engine = engine, .group = 9, .node = 3, .generation = 7, .incarnation = @splat(2) } };
        var stop = std.atomic.Value(bool).init(false);
        const refresh_at = @import("antfly_platform").time.monotonicNs() +| std.time.ns_per_s;
        host.progress.pollAssigned(std.testing.io, &stop, host.current, refresh_at, &host, .{ .ptr = &host, .update = Host.update });
        try std.testing.expectEqual(2, host.polls);
        try std.testing.expectEqual(1, host.suspended);
    }
}
