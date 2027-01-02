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

const builtin = @import("builtin");
const std = @import("std");
const platform_time = @import("antfly_platform").time;
const managed_host = @import("managed_host.zig");
const metadata_view = @import("metadata_view.zig");
const service = @import("service.zig");
const reconciler = @import("reconciler.zig");

/// Borrowed only while the driver's source owns its progress lane.
pub const ProgressWake = struct {
    ptr: *anyopaque,
    notify_fn: *const fn (*anyopaque) void,

    pub fn notify(self: ProgressWake) void {
        self.notify_fn(self.ptr);
    }
};

pub const ProgressSource = struct {
    ptr: *anyopaque,
    run_once: *const fn (ptr: *anyopaque) anyerror!void,
    /// On-demand Ready processing must not advance election/heartbeat time.
    run_progress_once: ?*const fn (*anyopaque) anyerror!void = null,
    acquire_owner: ?*const fn (*anyopaque, ProgressWake) anyerror!void = null,
    release_owner: ?*const fn (*anyopaque) void = null,

    pub fn runOnce(self: ProgressSource) !void {
        return try self.run_once(self.ptr);
    }
};

pub const RuntimeCadence = struct {
    pub const default_raft_tick_ms: u64 = 100;
    pub const default_control_tick_ms: u64 = 100;
    pub const min_raft_tick_ms: u64 = 1;
    pub const max_raft_tick_ms: u64 = 1_000;
    pub const min_control_tick_ms: u64 = 1;
    pub const max_control_tick_ms: u64 = 60_000;

    raft_tick_ns: u64,
    control_tick_ns: u64,

    pub fn fromMillis(raft_tick_ms: u64, control_tick_ms: u64) !RuntimeCadence {
        if (raft_tick_ms < min_raft_tick_ms or raft_tick_ms > max_raft_tick_ms)
            return error.InvalidRaftTickInterval;
        if (control_tick_ms < min_control_tick_ms or control_tick_ms > max_control_tick_ms)
            return error.InvalidControlTickInterval;
        return .{
            .raft_tick_ns = std.math.mul(u64, raft_tick_ms, std.time.ns_per_ms) catch
                return error.InvalidRaftTickInterval,
            .control_tick_ns = std.math.mul(u64, control_tick_ms, std.time.ns_per_ms) catch
                return error.InvalidControlTickInterval,
        };
    }
};

/// Owns the dedicated scheduling lane for one Raft runtime. The source retains
/// semantic ownership of the Raft service and its synchronization; this driver
/// owns only cadence, failure propagation, cancellation, and task lifetime.
/// A driver is one-shot: construct a new driver for a new runtime generation.
pub const ManagedProgressDriver = struct {
    const State = enum {
        initialized,
        running,
        stopped,
    };

    io: std.Io,
    source: ProgressSource,
    interval_ns: u64,
    // Progress must remain independent of capacity in the caller's executor.
    scheduling_io: ?std.Io = null,
    progress_io: ?std.Io.Threaded = null,
    future: ?std.Io.Future(void) = null,
    state: State = .initialized,
    stop_event: std.Io.Event = .unset,
    wake_event: std.Io.Event = .unset,
    progress_requested: std.atomic.Value(bool) = .init(false),
    source_owned: bool = false,
    failure_event: std.Io.Event = .unset,
    /// Optional borrowed notice for a serving loop that also waits on
    /// maintenance. Installed before start and kept alive through deinit.
    failure_wake: ?ProgressWake = null,
    failed: std.atomic.Value(bool) = .init(false),
    /// Even generations are idle; odd generations identify one active round.
    /// The generation brackets `round_started_ns`, giving observers a stable
    /// snapshot instead of racing separate in-progress/completion atomics.
    round_generation: std.atomic.Value(u64) = .init(0),
    round_started_ns: std.atomic.Value(u64) = .init(0),
    stall_timeout_ns: u64,
    failure: ?anyerror = null,

    pub fn init(io: std.Io, source: ProgressSource, interval_ns: u64) ManagedProgressDriver {
        return initWithStallTimeout(
            io,
            source,
            interval_ns,
            @max(5 * std.time.ns_per_s, std.math.mul(u64, interval_ns, 10) catch std.math.maxInt(u64)),
        );
    }

    fn initWithStallTimeout(
        io: std.Io,
        source: ProgressSource,
        interval_ns: u64,
        stall_timeout_ns: u64,
    ) ManagedProgressDriver {
        return .{
            .io = io,
            .source = source,
            .interval_ns = interval_ns,
            .stall_timeout_ns = stall_timeout_ns,
        };
    }

    fn schedulingIo(self: *ManagedProgressDriver) std.Io {
        return self.scheduling_io orelse self.progress_io.?.io();
    }

    pub fn start(self: *ManagedProgressDriver) !void {
        if (self.state != .initialized) return error.AlreadyStarted;
        if (self.interval_ns == 0) return error.InvalidInterval;
        if (comptime builtin.single_threaded) return error.UnsupportedPlatform;
        if ((self.source.acquire_owner == null) != (self.source.release_owner == null))
            return error.InvalidProgressOwnership;
        if (self.source.acquire_owner != null and self.source.run_progress_once == null)
            return error.InvalidProgressOwnership;

        if (self.scheduling_io == null) self.progress_io = std.Io.Threaded.init(std.heap.page_allocator, .{
            .async_limit = .nothing,
            .concurrent_limit = .limited(1),
        });
        errdefer {
            if (self.progress_io) |*owned| owned.deinit();
            self.progress_io = null;
        }
        if (self.source.acquire_owner) |acquire| {
            try acquire(self.source.ptr, .{ .ptr = self, .notify_fn = requestProgress });
            self.source_owned = true;
        }
        errdefer self.releaseSourceOwnership();
        self.future = try self.schedulingIo().concurrent(run, .{self});
        self.state = .running;
    }

    pub fn check(self: *const ManagedProgressDriver) !void {
        try self.checkFailure();
        if (self.isStalled(platform_time.monotonicNs()))
            return error.RaftProgressDriverStalled;
    }

    /// Reports terminal source failures. A long round makes readiness unhealthy,
    /// but elapsed time alone cannot prove that durable I/O failed. Supervision
    /// must let the active owner finish rather than restart during a slow sync.
    pub fn checkFailure(self: *const ManagedProgressDriver) !void {
        if (self.failed.load(.acquire))
            return self.failure orelse error.RaftProgressDriverFailed;
    }

    pub fn isHealthy(self: *const ManagedProgressDriver) bool {
        self.check() catch return false;
        return true;
    }

    /// Sleeps for control-plane cadence while remaining immediately responsive
    /// to a fatal progress-lane failure.
    pub fn waitForFailureOrTimeout(self: *ManagedProgressDriver, timeout_ns: u64) !void {
        try self.checkFailure();
        self.failure_event.waitTimeout(self.io, .{
            .duration = .{
                .raw = std.Io.Duration.fromNanoseconds(timeout_ns),
                .clock = .awake,
            },
        }) catch |err| switch (err) {
            error.Timeout => {
                try self.checkFailure();
                return;
            },
            error.Canceled => return error.Canceled,
        };
        try self.checkFailure();
    }

    pub fn stop(self: *ManagedProgressDriver) void {
        if (self.state != .running) return;
        self.stop_event.set(self.io);
        self.wake_event.set(self.io);
        if (self.future) |*future| future.await(self.schedulingIo());
        self.future = null;
        self.releaseSourceOwnership();
        if (self.progress_io) |*owned| owned.deinit();
        self.progress_io = null;
        self.state = .stopped;
    }

    pub fn deinit(self: *ManagedProgressDriver) void {
        self.stop();
        self.* = undefined;
    }

    /// Request a progress-only turn without accelerating Raft ticks.
    pub fn requestWake(self: *ManagedProgressDriver) void {
        requestProgress(self);
    }

    fn releaseSourceOwnership(self: *ManagedProgressDriver) void {
        if (!self.source_owned) return;
        self.source.release_owner.?(self.source.ptr);
        self.source_owned = false;
    }

    fn requestProgress(raw: *anyopaque) void {
        const self: *ManagedProgressDriver = @ptrCast(@alignCast(raw));
        self.progress_requested.store(true, .release);
        self.wake_event.set(self.io);
    }

    fn prepareProgressTurn(self: *ManagedProgressDriver) bool {
        // Reset before observing stop. A stop preceding reset remains visible
        // in stop_event; a later stop leaves wake_event set for the wait.
        // Progress debt likewise survives reset in progress_requested.
        self.wake_event.reset();
        return !self.stop_event.isSet();
    }

    fn run(self: *ManagedProgressDriver) void {
        var next_tick_ns: u64 = 0;
        while (self.prepareProgressTurn()) {
            const started_ns = platform_time.monotonicNs();
            const tick_due = started_ns >= next_tick_ns;
            const requested = self.progress_requested.swap(false, .acq_rel);
            if (tick_due or (requested and self.source.run_progress_once != null)) {
                self.round_started_ns.store(started_ns, .release);
                _ = self.round_generation.fetchAdd(1, .acq_rel);
                const result = if (tick_due) self.source.runOnce() else self.source.run_progress_once.?(self.source.ptr);
                result catch |err| {
                    self.publishFailure(err);
                    return;
                };
                _ = self.round_generation.fetchAdd(1, .release);
                // A long durable round must not synthesize catch-up ticks.
                // Request wakes never move this cadence deadline.
                if (tick_due) next_tick_ns = started_ns +| self.interval_ns;
                continue;
            }
            self.wake_event.waitTimeout(self.io, .{
                .duration = .{
                    .raw = std.Io.Duration.fromNanoseconds(next_tick_ns - started_ns),
                    .clock = .awake,
                },
            }) catch |err| switch (err) {
                error.Timeout => continue,
                error.Canceled => {
                    if (self.stop_event.isSet()) return;
                    self.publishFailure(err);
                    return;
                },
            };
        }
    }

    fn publishFailure(self: *ManagedProgressDriver, err: anyerror) void {
        self.failure = err;
        self.failed.store(true, .release);
        self.failure_event.set(self.io);
        if (self.failure_wake) |wake| wake.notify();
    }

    fn isStalled(self: *const ManagedProgressDriver, now_ns: u64) bool {
        const generation = self.round_generation.load(.acquire);
        if ((generation & 1) == 0) return false;
        const started_ns = self.round_started_ns.load(.acquire);
        if (self.round_generation.load(.acquire) != generation) return false;
        return now_ns -| started_ns >= self.stall_timeout_ns;
    }
};

pub const MetadataUpdateSource = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        drain_updates: *const fn (ptr: *anyopaque, alloc: std.mem.Allocator, max_updates: usize) anyerror![]metadata_view.MetadataUpdate,
        free_updates: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, updates: []metadata_view.MetadataUpdate) void = null,
    };

    pub fn drainUpdates(self: MetadataUpdateSource, alloc: std.mem.Allocator, max_updates: usize) ![]metadata_view.MetadataUpdate {
        return try self.vtable.drain_updates(self.ptr, alloc, max_updates);
    }

    pub fn freeUpdates(self: MetadataUpdateSource, alloc: std.mem.Allocator, updates: []metadata_view.MetadataUpdate) void {
        if (self.vtable.free_updates) |free_updates| {
            free_updates(self.ptr, alloc, updates);
            return;
        }
        for (updates) |*update| update.deinit(alloc);
        alloc.free(updates);
    }
};

pub const MetadataUpdateSink = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        submit_update: *const fn (ptr: *anyopaque, update: metadata_view.MetadataUpdate) anyerror!void,
        submit_batch: ?*const fn (ptr: *anyopaque, updates: []const metadata_view.MetadataUpdate) anyerror!void = null,
    };

    pub fn submit(self: MetadataUpdateSink, update: metadata_view.MetadataUpdate) !void {
        return try self.vtable.submit_update(self.ptr, update);
    }

    pub fn submitBatch(self: MetadataUpdateSink, updates: []const metadata_view.MetadataUpdate) !void {
        if (self.vtable.submit_batch) |submit_batch| {
            return try submit_batch(self.ptr, updates);
        }
        for (updates) |update| try self.submit(update);
    }
};

pub const RuntimeLoopConfig = struct {
    max_updates_per_step: usize = 64,
};

pub const RuntimeStepResult = struct {
    drained_updates: usize = 0,
    reconcile: reconciler.ReconcileResult = .{},
    runtime: managed_host.ManagedSyncResult = .{
        .reconcile = .{},
        .runtime = .{},
    },
};

pub const MemoryUpdateSource = struct {
    alloc: std.mem.Allocator,
    pending: std.ArrayListUnmanaged(metadata_view.MetadataUpdate) = .empty,

    pub fn init(alloc: std.mem.Allocator) MemoryUpdateSource {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *MemoryUpdateSource) void {
        for (self.pending.items) |*update| update.deinit(self.alloc);
        self.pending.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn source(self: *MemoryUpdateSource) MetadataUpdateSource {
        return .{
            .ptr = self,
            .vtable = &.{
                .drain_updates = drainUpdates,
                .free_updates = freeUpdates,
            },
        };
    }

    pub fn sink(self: *MemoryUpdateSource) MetadataUpdateSink {
        return .{
            .ptr = self,
            .vtable = &.{
                .submit_update = submitUpdate,
                .submit_batch = submitBatchUpdates,
            },
        };
    }

    pub fn push(self: *MemoryUpdateSource, update: metadata_view.MetadataUpdate) !void {
        try self.pending.append(self.alloc, try update.clone(self.alloc));
    }

    pub fn pushBatch(self: *MemoryUpdateSource, updates: []const metadata_view.MetadataUpdate) !void {
        for (updates) |update| try self.push(update);
    }

    fn drainUpdates(ptr: *anyopaque, alloc: std.mem.Allocator, max_updates: usize) ![]metadata_view.MetadataUpdate {
        const self: *MemoryUpdateSource = @ptrCast(@alignCast(ptr));
        const take = @min(max_updates, self.pending.items.len);
        const out = try alloc.alloc(metadata_view.MetadataUpdate, take);
        errdefer alloc.free(out);
        for (self.pending.items[0..take], 0..) |update, i| out[i] = try update.clone(alloc);
        for (self.pending.items[0..take]) |*update| update.deinit(self.alloc);
        if (take < self.pending.items.len) {
            std.mem.copyForwards(metadata_view.MetadataUpdate, self.pending.items[0 .. self.pending.items.len - take], self.pending.items[take..]);
        }
        self.pending.items.len -= take;
        return out;
    }

    fn freeUpdates(_: *anyopaque, alloc: std.mem.Allocator, updates: []metadata_view.MetadataUpdate) void {
        for (updates) |*update| update.deinit(alloc);
        alloc.free(updates);
    }

    fn submitUpdate(ptr: *anyopaque, update: metadata_view.MetadataUpdate) !void {
        const self: *MemoryUpdateSource = @ptrCast(@alignCast(ptr));
        try self.push(update);
    }

    fn submitBatchUpdates(ptr: *anyopaque, updates: []const metadata_view.MetadataUpdate) !void {
        const self: *MemoryUpdateSource = @ptrCast(@alignCast(ptr));
        try self.pushBatch(updates);
    }
};

pub const ManagedHostRuntime = struct {
    alloc: std.mem.Allocator,
    cfg: RuntimeLoopConfig,
    update_source: MetadataUpdateSource,
    svc: service.ManagedHostService,

    pub fn init(
        alloc: std.mem.Allocator,
        host_cfg: managed_host.ManagedHostConfig,
        host_deps: managed_host.ManagedHostDeps,
        svc_cfg: service.ManagedServiceConfig,
        svc_deps: service.ManagedServiceDeps,
        update_source: MetadataUpdateSource,
        cfg: RuntimeLoopConfig,
    ) !ManagedHostRuntime {
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .update_source = update_source,
            .svc = try service.ManagedHostService.init(alloc, host_cfg, host_deps, svc_cfg, svc_deps),
        };
    }

    pub fn deinit(self: *ManagedHostRuntime) void {
        self.svc.deinit();
        self.* = undefined;
    }

    pub fn stepOnce(self: *ManagedHostRuntime) !RuntimeStepResult {
        const updates = try self.update_source.drainUpdates(self.alloc, self.cfg.max_updates_per_step);
        defer self.update_source.freeUpdates(self.alloc, updates);

        if (updates.len > 0) try self.svc.submitBatch(updates);

        var result = RuntimeStepResult{ .drained_updates = updates.len };
        if (self.svc.pending_updates.items.len > 0) {
            result.runtime = try self.svc.syncPending();
            result.reconcile = result.runtime.reconcile;
        } else {
            try self.svc.runRound();
        }
        return result;
    }
};

pub const ManagedHttpHostRuntime = struct {
    alloc: std.mem.Allocator,
    cfg: RuntimeLoopConfig,
    update_source: MetadataUpdateSource,
    svc: service.ManagedHttpHostService,

    pub fn init(
        alloc: std.mem.Allocator,
        host_cfg: managed_host.ManagedHttpHostConfig,
        host_deps: managed_host.ManagedHttpHostDeps,
        svc_cfg: service.ManagedServiceConfig,
        svc_deps: service.ManagedServiceDeps,
        update_source: MetadataUpdateSource,
        cfg: RuntimeLoopConfig,
    ) !ManagedHttpHostRuntime {
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .update_source = update_source,
            .svc = try service.ManagedHttpHostService.init(alloc, host_cfg, host_deps, svc_cfg, svc_deps),
        };
    }

    pub fn deinit(self: *ManagedHttpHostRuntime) void {
        self.svc.deinit();
        self.* = undefined;
    }

    pub fn start(self: *ManagedHttpHostRuntime) !void {
        try self.svc.start();
    }

    pub fn stop(self: *ManagedHttpHostRuntime) void {
        self.svc.stop();
    }

    pub fn baseUri(self: *ManagedHttpHostRuntime, alloc: std.mem.Allocator) ![]u8 {
        return try self.svc.baseUri(alloc);
    }

    pub fn stepOnce(self: *ManagedHttpHostRuntime) !RuntimeStepResult {
        const updates = try self.update_source.drainUpdates(self.alloc, self.cfg.max_updates_per_step);
        defer self.update_source.freeUpdates(self.alloc, updates);

        if (updates.len > 0) try self.svc.submitBatch(updates);

        var result = RuntimeStepResult{ .drained_updates = updates.len };
        if (self.svc.pending_updates.items.len > 0) {
            result.runtime = try self.svc.syncPending();
            result.reconcile = result.runtime.reconcile;
        } else {
            try self.svc.runRound();
        }
        return result;
    }
};

test "managed raft progress driver advances independently and joins on stop" {
    if (builtin.single_threaded) return error.SkipZigTest;

    const Counter = struct {
        count: std.atomic.Value(u64) = .init(0),

        fn runOnce(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.count.fetchAdd(1, .release);
        }
    };

    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{
        .async_limit = .nothing,
        .concurrent_limit = .nothing,
    });
    defer io_impl.deinit();
    var reserved = std.Io.Threaded.init(std.testing.allocator, .{ .async_limit = .nothing, .concurrent_limit = .limited(1) });
    defer reserved.deinit();
    var counter = Counter{};
    var driver = ManagedProgressDriver.init(io_impl.io(), .{
        .ptr = &counter,
        .run_once = Counter.runOnce,
    }, std.time.ns_per_ms);
    driver.scheduling_io = reserved.io();
    defer driver.deinit();
    try driver.start();
    try std.testing.expect(driver.progress_io == null);

    const deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s;
    while (counter.count.load(.acquire) < 3) {
        try driver.check();
        if (platform_time.monotonicNs() >= deadline_ns) return error.TestExpectedEqual;
        try io_impl.io().sleep(.fromMilliseconds(1), .awake);
    }

    driver.stop();
    const stopped_count = counter.count.load(.acquire);
    try io_impl.io().sleep(.fromMilliseconds(5), .awake);
    try std.testing.expectEqual(stopped_count, counter.count.load(.acquire));
    try std.testing.expectError(error.AlreadyStarted, driver.start());
}

test "managed raft progress driver wakes immediately when deferred apply owner opens" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const Counter = struct {
        count: std.atomic.Value(u64) = .init(0),
        fn runOnce(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.count.fetchAdd(1, .release);
        }
    };
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var counter = Counter{};
    var driver = ManagedProgressDriver.init(io, .{ .ptr = &counter, .run_once = Counter.runOnce, .run_progress_once = Counter.runOnce }, std.time.ns_per_hour);
    defer driver.deinit();
    try driver.start();
    const deadline = platform_time.monotonicNs() + std.time.ns_per_s;
    while (counter.count.load(.acquire) == 0) {
        if (platform_time.monotonicNs() >= deadline) return error.TestProgressDidNotStart;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    driver.requestWake();
    while (counter.count.load(.acquire) < 2) {
        if (platform_time.monotonicNs() >= deadline) return error.TestOwnerWakeDidNotAdvanceProgress;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try driver.checkFailure();
}

test "managed raft progress driver publishes source failure" {
    if (builtin.single_threaded) return error.SkipZigTest;

    const FailingSource = struct {
        count: std.atomic.Value(u64) = .init(0),

        fn runOnce(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.count.fetchAdd(1, .acq_rel) >= 2) return error.InjectedFailure;
        }
    };

    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    var source = FailingSource{};
    var driver = ManagedProgressDriver.init(io_impl.io(), .{
        .ptr = &source,
        .run_once = FailingSource.runOnce,
    }, std.time.ns_per_ms);
    var notified: std.atomic.Value(bool) = .init(false);
    driver.failure_wake = .{
        .ptr = &notified,
        .notify_fn = struct {
            fn notify(raw: *anyopaque) void {
                const flag: *std.atomic.Value(bool) = @ptrCast(@alignCast(raw));
                flag.store(true, .release);
            }
        }.notify,
    };
    defer driver.deinit();
    try driver.start();

    const deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s;
    while (!notified.load(.acquire)) {
        if (platform_time.monotonicNs() >= deadline_ns) return error.TestExpectedEqual;
        try io_impl.io().sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectError(error.InjectedFailure, driver.check());
    try std.testing.expectError(error.InjectedFailure, driver.checkFailure());
    try std.testing.expect(!driver.isHealthy());
    try std.testing.expectError(error.InjectedFailure, driver.waitForFailureOrTimeout(std.time.ns_per_s));
}

test "managed raft progress driver reports a wedged round unhealthy" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const Noop = struct {
        fn runOnce(_: *anyopaque) !void {}
    };
    var driver = ManagedProgressDriver.initWithStallTimeout(io_impl.io(), .{
        .ptr = undefined,
        .run_once = Noop.runOnce,
    }, std.time.ns_per_ms, std.time.ns_per_ms);
    defer driver.deinit();

    driver.round_started_ns.store(platform_time.monotonicNs() -| (2 * std.time.ns_per_ms), .release);
    driver.round_generation.store(1, .release);
    try std.testing.expectError(error.RaftProgressDriverStalled, driver.check());
    try driver.checkFailure();
    try std.testing.expect(!driver.isHealthy());
}

test "managed raft progress driver recovers readiness after a slow successful round" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const SlowSource = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,

        fn runOnce(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.entered.set(self.io);
            try self.release.wait(self.io);
        }
    };
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var source = SlowSource{ .io = io };
    var driver = ManagedProgressDriver.initWithStallTimeout(io, .{
        .ptr = &source,
        .run_once = SlowSource.runOnce,
    }, std.time.ns_per_hour, std.time.ns_per_ms);
    defer driver.deinit();
    try driver.start();
    defer source.release.set(io);
    try source.entered.waitTimeout(io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
    // Model a durable sync which crosses the watchdog. Supervision must keep
    // the owner alive and sleep its normal cadence while readiness is false.
    try io.sleep(.fromMilliseconds(2), .awake);
    try std.testing.expect(!driver.isHealthy());
    try driver.checkFailure();
    const before = platform_time.monotonicNs();
    try driver.waitForFailureOrTimeout(2 * std.time.ns_per_ms);
    try std.testing.expect(platform_time.monotonicNs() -| before >= std.time.ns_per_ms);
    try std.testing.expect(!driver.isHealthy());
    source.release.set(io);
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while ((driver.round_generation.load(.acquire) & 1) != 0) {
        if (platform_time.monotonicNs() >= deadline) return error.TestExpectedEqual;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expect(driver.isHealthy());
    try driver.checkFailure();
}

test "managed raft progress driver ignores a completed observed generation" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const Noop = struct {
        fn runOnce(_: *anyopaque) !void {}
    };
    var driver = ManagedProgressDriver.initWithStallTimeout(io_impl.io(), .{
        .ptr = undefined,
        .run_once = Noop.runOnce,
    }, std.time.ns_per_ms, std.time.ns_per_ms);
    defer driver.deinit();

    driver.round_started_ns.store(platform_time.monotonicNs() -| (2 * std.time.ns_per_ms), .release);
    driver.round_generation.store(2, .release);
    try driver.check();
    try std.testing.expect(driver.isHealthy());
}

test "managed raft progress driver stop interrupts a long cadence wait" {
    if (builtin.single_threaded) return error.SkipZigTest;

    const Counter = struct {
        count: std.atomic.Value(u64) = .init(0),

        fn runOnce(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = self.count.fetchAdd(1, .release);
        }
    };

    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    var counter = Counter{};
    var driver = ManagedProgressDriver.init(io_impl.io(), .{
        .ptr = &counter,
        .run_once = Counter.runOnce,
    }, std.time.ns_per_hour);
    defer driver.deinit();
    try driver.start();

    const deadline_ns = platform_time.monotonicNs() + std.time.ns_per_s;
    while (counter.count.load(.acquire) == 0) {
        if (platform_time.monotonicNs() >= deadline_ns) return error.TestExpectedEqual;
        try io_impl.io().sleep(.fromMilliseconds(1), .awake);
    }

    const stop_started_ns = platform_time.monotonicNs();
    driver.stop();
    try std.testing.expect(platform_time.monotonicNs() -| stop_started_ns < 100 * std.time.ns_per_ms);
}

test "raft runtime cadence validates independent intervals" {
    const cadence = try RuntimeCadence.fromMillis(25, 250);
    try std.testing.expectEqual(@as(u64, 25 * std.time.ns_per_ms), cadence.raft_tick_ns);
    try std.testing.expectEqual(@as(u64, 250 * std.time.ns_per_ms), cadence.control_tick_ns);
    try std.testing.expectError(error.InvalidRaftTickInterval, RuntimeCadence.fromMillis(0, 100));
    try std.testing.expectError(error.InvalidRaftTickInterval, RuntimeCadence.fromMillis(1_001, 100));
    try std.testing.expectError(error.InvalidControlTickInterval, RuntimeCadence.fromMillis(100, 0));
    try std.testing.expectError(error.InvalidControlTickInterval, RuntimeCadence.fromMillis(100, 60_001));
}

test "managed host runtime deterministically drains metadata updates" {
    const raft_engine = @import("raft_engine");
    const catalog = @import("storage/catalog.zig");
    const host_mod = @import("host.zig");

    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var source = MemoryUpdateSource.init(std.testing.allocator);
    defer source.deinit();
    try source.push(.{
        .replica_intent = .{
            .upsert = .{
                .record = .{
                    .group_id = 901,
                    .replica_id = 1,
                    .local_node_id = 1,
                },
                .peer_node_ids = &.{},
            },
        },
    });

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var runtime = try ManagedHostRuntime.init(
        std.testing.allocator,
        .{ .host = .{ .local_node_id = 1 } },
        .{ .host = .{ .descriptor_factory = factory.iface() } },
        .{},
        .{},
        source.source(),
        .{},
    );
    defer runtime.deinit();

    const result = try runtime.stepOnce();
    try std.testing.expectEqual(@as(usize, 1), result.drained_updates);
    try std.testing.expectEqual(@as(usize, 1), result.reconcile.ensured);
    try std.testing.expectEqual(@as(usize, 0), source.pending.items.len);
    try std.testing.expectEqual(@as(usize, 1), runtime.svc.metrics.applied_updates);
}

test "metadata update sink feeds deterministic source queue" {
    var source = MemoryUpdateSource.init(std.testing.allocator);
    defer source.deinit();

    const sink = source.sink();
    try sink.submit(.{
        .replica_intent = .{
            .upsert = .{
                .record = .{
                    .group_id = 910,
                    .replica_id = 2,
                    .local_node_id = 3,
                },
                .peer_node_ids = &.{ 3, 4 },
            },
        },
    });

    const drained = try source.source().drainUpdates(std.testing.allocator, 16);
    defer source.source().freeUpdates(std.testing.allocator, drained);

    try std.testing.expectEqual(@as(usize, 1), drained.len);
    try std.testing.expectEqual(@as(u64, 910), drained[0].replica_intent.upsert.record.group_id);
}

test "runtime loop module compiles" {
    _ = MetadataUpdateSource;
    _ = MetadataUpdateSink;
    _ = RuntimeLoopConfig;
    _ = RuntimeStepResult;
    _ = MemoryUpdateSource;
    _ = ManagedHostRuntime;
    _ = ManagedHttpHostRuntime;
}

const ProgressOwnershipProbe = struct {
    owned: std.atomic.Value(bool) = .init(false),
    ticks: std.atomic.Value(usize) = .init(0),
    drains: std.atomic.Value(usize) = .init(0),
    releases: usize = 0,
    wake: ?ProgressWake = null,

    fn source(self: *@This()) ProgressSource {
        return .{ .ptr = self, .run_once = tick, .run_progress_once = drain, .acquire_owner = acquire, .release_owner = release };
    }
    fn acquire(raw: *anyopaque, wake: ProgressWake) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.owned.swap(true, .acq_rel)) return error.AlreadyOwned;
        self.wake = wake;
    }
    fn release(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.wake = null;
        self.releases += 1;
        self.owned.store(false, .release);
    }
    fn tick(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (!self.owned.load(.acquire)) return error.ProgressWithoutOwner;
        _ = self.ticks.fetchAdd(1, .release);
    }
    fn drain(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (!self.owned.load(.acquire)) return error.ProgressWithoutOwner;
        _ = self.drains.fetchAdd(1, .release);
    }
};

test "managed raft progress driver coalesces request wakes without accelerating ticks" {
    if (builtin.single_threaded) return error.SkipZigTest;
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var probe = ProgressOwnershipProbe{};
    var driver = ManagedProgressDriver.init(io, probe.source(), 60 * std.time.ns_per_s);
    defer driver.deinit();
    try driver.start();
    var deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (probe.ticks.load(.acquire) == 0) {
        try driver.checkFailure();
        if (platform_time.monotonicNs() >= deadline) return error.ProgressDidNotStart;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    for (0..1_000) |_| probe.wake.?.notify();
    deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (probe.drains.load(.acquire) == 0) {
        try driver.checkFailure();
        if (platform_time.monotonicNs() >= deadline) return error.ProgressWakeLost;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectEqual(@as(usize, 1), probe.ticks.load(.acquire));
    driver.stop();
    try std.testing.expect(!probe.owned.load(.acquire));
    try std.testing.expect(probe.wake == null);
    try std.testing.expectEqual(@as(usize, 1), probe.releases);
    driver.stop();
    try std.testing.expectEqual(@as(usize, 1), probe.releases);
}

test "managed raft progress driver releases source ownership after startup refusal" {
    if (builtin.single_threaded) return error.SkipZigTest;
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{ .async_limit = .nothing, .concurrent_limit = .nothing });
    defer io_impl.deinit();
    var probe = ProgressOwnershipProbe{};
    var driver = ManagedProgressDriver.init(io_impl.io(), probe.source(), std.time.ns_per_ms);
    driver.scheduling_io = io_impl.io();
    defer driver.deinit();
    try std.testing.expectError(error.ConcurrencyUnavailable, driver.start());
    try std.testing.expect(!probe.owned.load(.acquire));
    try std.testing.expect(probe.wake == null);
    try std.testing.expectEqual(@as(usize, 1), probe.releases);
    try std.testing.expectEqual(@as(usize, 0), probe.ticks.load(.acquire));
}

test "managed raft progress driver retains stop across wake reset" {
    var driver = ManagedProgressDriver.init(std.testing.io, undefined, 60 * std.time.ns_per_s);
    // Reproduce stop after the previous turn's stop observation but before
    // reset. No clock advancement or watchdog is needed to prove the race.
    driver.stop_event.set(driver.io);
    driver.wake_event.set(driver.io);
    try std.testing.expect(!driver.prepareProgressTurn());
    try std.testing.expect(!driver.wake_event.isSet());
    driver.stop_event.reset();
    driver.progress_requested.store(true, .release);
    driver.wake_event.set(driver.io);
    try std.testing.expect(driver.prepareProgressTurn());
    try std.testing.expect(driver.progress_requested.swap(false, .acq_rel));
    // A stop after the reset is retained for the next wait instead.
    driver.stop_event.set(driver.io);
    driver.wake_event.set(driver.io);
    try std.testing.expect(driver.wake_event.isSet());
    try std.testing.expect(!driver.prepareProgressTurn());
}
