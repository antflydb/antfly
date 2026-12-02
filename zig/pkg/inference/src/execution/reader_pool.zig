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

//! A bounded active reader epoch. New pages can replace finished pages while
//! peers continue decoding. The last lease destroys the shared backend state.
const std = @import("std");
const platform = @import("antfly_platform");
const Control = @import("../execution_control.zig").InferenceExecutionControl;

pub const Refill = union(enum) {
    none,
    shared_unified: usize,
    live_host: usize,

    fn blockedEpoch(self: Refill, capacity: *@import("../runtime/tier/memory.zig").AdmissionController) ?u32 {
        return switch (self) {
            .none => null,
            .shared_unified => |bytes| capacity.blockedUnifiedRefillEpoch(bytes),
            .live_host => |bytes| capacity.blockedLiveRefillEpoch(bytes),
        };
    }
};

/// Only observed numerical cohort progress extends admission grace; retrying
/// the same denied lease is not progress. Cold creators have no running cohort.
pub const AdmissionWait = struct {
    last_progress_ns: u64,
    observed_progress: u64 = 0,
    retry_delay_ns: u64 = std.time.ns_per_ms,
    retried_changed_epoch: bool = false,

    pub fn nextRetryDelayNs(self: *AdmissionWait) u64 {
        const delay = self.retry_delay_ns;
        self.retry_delay_ns = @min(delay * 2, 10 * std.time.ns_per_ms);
        return delay;
    }

    /// External pressure and progress can change without a ledger refund.
    const watchdog_ns = 100 * std.time.ns_per_ms;

    pub fn canRetry(self: *AdmissionWait, now: u64, progress: ?u64, deadline: ?u64) bool {
        if (self.expired(now, progress)) return false;
        return if (deadline) |end| end -| now > watchdog_ns else true;
    }

    pub fn waitForRetry(
        self: *AdmissionWait,
        control: Control,
        controller: ?*@import("../runtime/tier/memory.zig").AdmissionController,
        observed_capacity: u32,
        now: u64,
        refill: Refill,
    ) !void {
        if (controller) |capacity| {
            const remaining = if (control.deadline_ns) |end| end -| now else std.math.maxInt(u64);
            if (refill.blockedEpoch(capacity)) |initial_epoch| {
                // A rollback can change the epoch while this page still lacks
                // capacity. The watchdog also covers external pressure and a
                // change in the set of shared peaks this page needs to grow.
                self.retried_changed_epoch = false;
                const probe_at = now +| @min(watchdog_ns, remaining -| watchdog_ns);
                var epoch = initial_epoch;
                while (true) {
                    try control.check();
                    const delay = probe_at -| platform.time.monotonicNs();
                    if (delay == 0) break;
                    if (control.io) |io|
                        try capacity.waitForCapacityChange(io, epoch, delay)
                    else
                        platform.time.sleepNs(@min(self.nextRetryDelayNs(), delay));
                    epoch = refill.blockedEpoch(capacity) orelse break;
                }
                return control.check();
            }
            if (refill == .live_host) return control.check();
            if (control.io) |io| {
                const current = capacity.capacityEpoch();
                if (current != observed_capacity and !self.retried_changed_epoch) {
                    self.retried_changed_epoch = true;
                    return;
                }
                // A failed compound reservation can refund its own charge.
                // Repeated self-refunds must not turn the wait into a spin.
                self.retried_changed_epoch = false;
                try capacity.waitForCapacityChange(io, current, @min(watchdog_ns, remaining -| watchdog_ns));
                return;
            }
        }
        platform.time.sleepNs(self.nextRetryDelayNs());
    }

    pub fn expired(self: *AdmissionWait, now: u64, progress: ?u64) bool {
        if (progress) |current| {
            if (current != self.observed_progress) {
                self.observed_progress = current;
                self.last_progress_ns = now;
            }
        }
        return now -| self.last_progress_ns >= 30 * std.time.ns_per_s;
    }
};

const TestRefunds = struct {
    const memory = @import("../runtime/tier/memory.zig");
    small: *memory.AdmissionLease,
    large: *memory.AdmissionLease,
    waits: usize = 0,

    fn wait(raw: ?*anyopaque, _: *const u32, _: u32, _: std.Io.Timeout) std.Io.Cancelable!void {
        const self: *@This() = @ptrCast(@alignCast(raw.?));
        self.waits += 1;
        switch (self.waits) {
            1 => self.small.release(),
            2 => self.large.release(),
            else => return error.Canceled,
        }
    }
    fn wake(_: ?*anyopaque, _: *const u32, _: u32) void {}
    fn waitForRefill(self: *@This(), controller: *memory.AdmissionController, observed: u32, refill: Refill) !void {
        var table = std.testing.io.vtable.*;
        table.futexWait = wait;
        table.futexWake = wake;
        const io: std.Io = .{ .vtable = &table, .userdata = self };
        var waiting: AdmissionWait = .{ .last_progress_ns = 0 };
        // The fake I/O delivers both real refunds synchronously.
        try waiting.waitForRetry(.{ .io = io }, controller, observed, std.math.maxInt(u64), refill);
        try std.testing.expectEqual(@as(usize, 2), self.waits);
    }
};

test "reader live refill ignores policy-only rollback and wakes when pending bytes are released" {
    const memory = @import("../runtime/tier/memory.zig");
    var ctl = memory.AdmissionController{ .live_epoch = 1, .live_capacity_bytes = 100, .live_refresh_after_ns = std.math.maxInt(u64) };
    defer ctl.deinit();
    var held = try ctl.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 65 }, true);
    defer held.release();
    var unrelated = try ctl.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 1 }, false);
    defer unrelated.release();
    var peer = try ctl.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 25 }, true);
    defer peer.release();
    const observed = ctl.capacityEpoch();
    var pressure: ?memory.AdmissionPressure = null;
    const req: memory.AdmissionRequest = .{ .backend_class = .cpu, .device_start = .refill, .limits = .{}, .amounts = .{ .host_scratch_bytes = 35 } };
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, ctl.tryAcquireRequestsWithPressure(&.{req}, true, &pressure));
    try std.testing.expect(pressure.? == .live_host);
    var refunds = TestRefunds{ .small = &unrelated, .large = &peer };
    try refunds.waitForRefill(&ctl, observed, .{ .live_host = 35 });
    var admitted = try ctl.tryAcquireRequests(&.{req}, true);
    defer admitted.release();
    try std.testing.expectEqual(@as(usize, 35), admitted.live_reserved_bytes);
}

test "reader unified refill waits through small refunds and retries once its bytes fit" {
    const memory = @import("../runtime/tier/memory.zig");
    var controller: memory.AdmissionController = .{};
    defer controller.deinit();
    controller.configureSharedLimits(.{ .unified_limit_bytes = 100 });
    var shared = try controller.tryAcquire(.gpu, .{}, .{ .backend_scratch_bytes = 65 }, false);
    defer shared.release();
    var small = try controller.tryAcquire(.cpu, .{}, .{ .host_scratch_bytes = 1 }, false);
    defer small.release();
    var large = try controller.tryAcquire(.gpu, .{}, .{ .backend_kv_bytes = 25 }, false);
    defer large.release();
    const request: memory.AdmissionRequest = .{ .backend_class = .gpu, .device_start = .refill, .limits = .{}, .amounts = .{ .host_scratch_bytes = 10, .backend_kv_bytes = 25 } };
    var pressure: ?memory.AdmissionPressure = null;
    const observed = controller.capacityEpoch();
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, controller.tryAcquireRequestsWithPressure(&.{request}, false, &pressure));
    try std.testing.expect(pressure.? == .shared_unified);
    var queued: memory.DeviceWaiter = .{};
    try controller.enqueueDeviceStart(&queued);
    try std.testing.expect(controller.blockedUnifiedRefillEpoch(35) == null);
    controller.dequeueDeviceStart(&queued);
    try std.testing.expect(controller.blockedUnifiedRefillEpoch(101) == null);
    var refunds = TestRefunds{ .small = &small, .large = &large };
    try refunds.waitForRefill(&controller, observed, .{ .shared_unified = 35 });
    var admitted = try controller.tryAcquireRequests(&.{request}, false);
    defer admitted.release();
    try std.testing.expectEqual(@as(usize, 25), controller.snapshot().backend_kv_bytes);
}

pub const Pool = struct {
    pub const max_capacity: usize = 128;
    mutex: std.atomic.Mutex = .unlocked,
    context: ?*anyopaque = null,
    /// Only construction owns this reservation. SDK and factory callbacks
    /// execute unlocked; no second caller can publish the same empty epoch.
    creating: bool = false,
    /// Compatibility draining belongs to its queued head. Retirement draining
    /// owns adopted resources and cannot be revoked by waiter cancellation.
    drain: union(enum) { open, incompatible: *Waiter, retiring } = .open,
    users: usize = 0,
    retiring: usize = 0,
    joins: usize = 0,
    max_epoch_joins: usize = 64,
    destroy_fn: ?*const fn (*anyopaque) void = null,
    waiters: ?*Waiter = null,
    event_waits: std.atomic.Value(usize) = .init(0),
    poll_waits: std.atomic.Value(usize) = .init(0),

    const Waiter = struct {
        next: ?*Waiter = null,
        io: ?std.Io,
        ready: std.Io.Event = .unset,
    };

    fn detach(self: *Pool, waiter: *Waiter) void {
        var link = &self.waiters;
        while (link.*) |current| {
            if (current == waiter) {
                if (self.drain == .incompatible and self.drain.incompatible == current) self.drain = .open;
                link.* = current.next;
                waiter.next = null;
                return;
            }
            link = &current.next;
        }
        unreachable;
    }

    fn wakeWaiters(self: *Pool) void {
        var next = self.waiters;
        while (next) |waiter| : (next = waiter.next) {
            if (waiter.io) |io| waiter.ready.set(io);
        }
    }

    /// A departing shared page keeps its context alive while releasing its
    /// own quota outside numerical lanes. A concurrent final page transfers its
    /// lease into that context; the last retirement invokes ordinary destruction
    /// and that context releases the final page only after SDK/model cleanup.
    pub const Retirement = struct {
        owner: *Pool,
        context: *anyopaque,
        pub fn finish(self: *Retirement) void {
            const owner = self.owner;
            const context = self.context;
            platform.sync.lockYielding(&owner.mutex);
            std.debug.assert(owner.context == context and owner.retiring > 0);
            owner.retiring -= 1;
            const destroy = if (owner.users == 0 and owner.retiring == 0) owner.detachContextLocked() else null;
            owner.wakeWaiters();
            owner.mutex.unlock();
            if (destroy) |finish_context| finish_context(context);
            // Destruction may free an embedded Pool. Do not access it again.
        }
    };

    fn detachContextLocked(self: *Pool) ?*const fn (*anyopaque) void {
        const destroy = self.destroy_fn;
        std.debug.assert(self.users == 0 and self.retiring == 0 and destroy != null);
        self.context = null;
        self.destroy_fn = null;
        self.joins = 0;
        self.drain = .open;
        self.max_epoch_joins = 64;
        return destroy;
    }

    pub const Lease = struct {
        owner: *Pool,
        context: *anyopaque,

        /// adopt_final is a synchronous pure metadata move under Poolmutex:
        /// no allocation, SDK, quota/provider callbacks or nested lock. It is
        /// called only when prior shared retirements keep the final context
        /// alive, and transfers the final page resource to that exact owner.
        /// A returned Retirement retains context until finish; otherwise this
        /// call may already have destroyed it and callers must not dereference.
        pub fn depart(self: *Lease, resource: anytype, comptime adopt_final: fn (*anyopaque, @TypeOf(resource)) void) ?Retirement {
            return self.departInternal(resource, adopt_final, true);
        }
        fn departInternal(self: *Lease, resource: anytype, comptime adopt_final: fn (*anyopaque, @TypeOf(resource)) void, comptime retain_shared: bool) ?Retirement {
            const owner = self.owner;
            const context = self.context;
            platform.sync.lockYielding(&owner.mutex);
            std.debug.assert(owner.context == context and owner.users > 0);
            owner.users -= 1;
            const shared = owner.users != 0;
            var destroy: ?*const fn (*anyopaque) void = null;
            if (shared) {
                if (retain_shared) owner.retiring += 1;
            } else if (owner.retiring == 0) {
                destroy = owner.detachContextLocked();
            } else {
                // New refills wait for the pending final context destruction;
                // no caller blocks waiting on an admission callback's stack.
                owner.drain = .retiring;
                adopt_final(context, resource);
            }
            owner.wakeWaiters();
            owner.mutex.unlock();
            if (destroy) |finish_context| finish_context(context);
            return if (retain_shared and shared) .{ .owner = owner, .context = context } else null;
        }
        pub fn release(self: *Lease) void {
            const Empty = struct {
                fn adopt(_: *anyopaque, _: void) void {}
            };
            _ = self.departInternal({}, Empty.adopt, false);
        }
    };

    pub fn join(self: *Pool, control: Control, capacity: usize, factory: *anyopaque, create: *const fn (*anyopaque) anyerror!*anyopaque, destroy: *const fn (*anyopaque) void) !Lease {
        return self.joinBounded(control, capacity, 64, factory, create, destroy);
    }

    pub fn joinBounded(self: *Pool, control: Control, capacity: usize, max_epoch_joins: usize, factory: *anyopaque, create: *const fn (*anyopaque) anyerror!*anyopaque, destroy: *const fn (*anyopaque) void) !Lease {
        return self.joinBoundedMatching(control, capacity, max_epoch_joins, factory, create, destroy, alwaysCompatible);
    }

    fn alwaysCompatible(_: *const anyopaque, _: *const anyopaque) bool {
        return true;
    }

    /// compatible examines immutable values pinned by the context/factory.
    /// It must not allocate, call SDK/quota providers, or acquire other locks.
    /// Incompatible requests wait for a new epoch rather than growing a live
    /// bank. FIFO admission prevents compatible refills from starving them.
    pub fn joinBoundedMatching(self: *Pool, control: Control, capacity: usize, max_epoch_joins: usize, factory: *anyopaque, create: *const fn (*anyopaque) anyerror!*anyopaque, destroy: *const fn (*anyopaque) void, comptime compatible: fn (*const anyopaque, *const anyopaque) bool) !Lease {
        return self.joinBoundedWithCapacity(control, capacity, max_epoch_joins, factory, create, destroy, compatible, null);
    }

    /// A funded device window may be smaller than the configured HTTP
    /// concurrency. The callback reads immutable owner metadata under the
    /// pool mutex; waiters occupy no device slots until an earlier PAGE leaves.
    pub fn joinBoundedWithCapacity(self: *Pool, control: Control, capacity: usize, max_epoch_joins: usize, factory: *anyopaque, create: *const fn (*anyopaque) anyerror!*anyopaque, destroy: *const fn (*anyopaque) void, comptime compatible: fn (*const anyopaque, *const anyopaque) bool, comptime fundedCapacity: ?*const fn (*const anyopaque) usize) !Lease {
        if (capacity == 0 or capacity > max_capacity or max_epoch_joins < capacity or max_epoch_joins > 256) return error.InvalidReaderCapacity;
        var waiter = Waiter{ .io = control.io };
        var attached = false;
        defer if (attached) {
            platform.sync.lockYielding(&self.mutex);
            self.detach(&waiter);
            self.wakeWaiters();
            self.mutex.unlock();
        };
        while (true) {
            try control.lock(&self.mutex);
            if (self.context != null and self.max_epoch_joins != max_epoch_joins) {
                self.mutex.unlock();
                return error.InvalidReaderCapacity;
            }
            const first = self.waiters == null or (attached and self.waiters == &waiter);
            if (first and self.drain != .retiring and self.context != null and !compatible(self.context.?, factory)) self.drain = .{ .incompatible = &waiter };
            // Bound each epoch as well as its instantaneous occupancy so a
            // permanent stream cannot monopolize the model execution lane.
            const live = if (fundedCapacity) |funded| if (self.context) |ctx| @min(capacity, funded(ctx)) else capacity else capacity;
            if (first and !self.creating and self.drain == .open and self.users + self.retiring < live and (self.context == null or self.joins < self.max_epoch_joins)) {
                const new_epoch = self.context == null;
                if (new_epoch) {
                    self.creating = true;
                    self.mutex.unlock();
                    const created = create(factory) catch |err| {
                        platform.sync.lockYielding(&self.mutex);
                        self.creating = false;
                        self.wakeWaiters();
                        self.mutex.unlock();
                        return err;
                    };
                    platform.sync.lockYielding(&self.mutex);
                    std.debug.assert(self.creating and self.context == null and self.users == 0 and self.retiring == 0);
                    self.context = created;
                    self.destroy_fn = destroy;
                    self.max_epoch_joins = max_epoch_joins;
                    self.creating = false;
                }
                self.users += 1;
                self.joins += 1;
                if (new_epoch) self.wakeWaiters();
                if (attached) {
                    self.detach(&waiter);
                    attached = false;
                    self.wakeWaiters();
                }
                const result = Lease{ .owner = self, .context = self.context.? };
                self.mutex.unlock();
                return result;
            }
            if (!attached) {
                var tail = &self.waiters;
                while (tail.*) |current| tail = &current.next;
                tail.* = &waiter;
                attached = true;
            }
            if (control.io != null) {
                waiter.ready.reset();
                _ = self.event_waits.fetchAdd(1, .monotonic);
            }
            self.mutex.unlock();
            try control.check();
            if (control.io) |io| {
                // Release wakes immediately. A bounded timeout also observes
                // callback cancellation without a separate Io wake signal.
                const remaining = if (control.deadline_ns) |deadline|
                    @min(10 * std.time.ns_per_ms, deadline -| platform.time.monotonicNs())
                else
                    10 * std.time.ns_per_ms;
                waiter.ready.waitTimeout(io, .{ .duration = .{ .raw = .fromNanoseconds(@intCast(remaining)), .clock = .awake } }) catch |err| switch (err) {
                    error.Timeout => {},
                    else => return err,
                };
            } else {
                _ = self.poll_waits.fetchAdd(1, .monotonic);
                platform.time.sleepNs(100 * std.time.ns_per_us);
            }
        }
    }
};

test "LightOnOCR3 shared reader pool refills before the longest page retires" {
    const Fake = struct {
        created: std.atomic.Value(usize) = .init(0),
        destroyed: std.atomic.Value(usize) = .init(0),
        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.created.fetchAdd(1, .monotonic);
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.destroyed.fetchAdd(1, .monotonic);
        }
    };
    var fake = Fake{};
    var pool = Pool{};
    var long = try pool.join(.{}, 2, &fake, Fake.create, Fake.destroy);
    var short = try pool.join(.{}, 2, &fake, Fake.create, Fake.destroy);
    short.release();
    for (0..20) |_| {
        var refill = try pool.join(.{}, 2, &fake, Fake.create, Fake.destroy);
        try std.testing.expectEqual(long.context, refill.context);
        refill.release();
    }
    try std.testing.expectEqual(@as(usize, 1), fake.created.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), fake.destroyed.load(.acquire));
    long.release();
    try std.testing.expectEqual(@as(usize, 1), fake.destroyed.load(.acquire));
    try std.testing.expect(pool.context == null);
    var next = try pool.join(.{}, 2, &fake, Fake.create, Fake.destroy);
    next.release();
    try std.testing.expectEqual(@as(usize, 2), fake.created.load(.acquire));
    try std.testing.expectEqual(@as(usize, 2), fake.destroyed.load(.acquire));
}

test "LightOnOCR3 shared reader pool rejects canceled joins and unwinds failed creation" {
    const Fake = struct {
        fn create(_: *anyopaque) !*anyopaque {
            return error.OutOfMemory;
        }
        fn destroy(_: *anyopaque) void {
            unreachable;
        }
    };
    var pool = Pool{};
    var value: u8 = 0;
    try std.testing.expectError(error.OutOfMemory, pool.join(.{}, 1, &value, Fake.create, Fake.destroy));
    try std.testing.expect(pool.context == null and pool.users == 0);
    try std.testing.expectError(error.Timeout, pool.join(.{ .deadline_ns = 0 }, 1, &value, Fake.create, Fake.destroy));
}

test "LightOnOCR3 shared reader pool parks joins and wakes on slot or epoch retirement" {
    const Fake = struct {
        created: std.atomic.Value(usize) = .init(0),
        destroyed: std.atomic.Value(usize) = .init(0),
        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.created.fetchAdd(1, .monotonic);
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.destroyed.fetchAdd(1, .monotonic);
        }
        fn join(pool: *Pool, fake: *@This(), capacity: usize, limit: usize) !void {
            var lease = try pool.joinBounded(.{ .io = std.testing.io }, capacity, limit, fake, create, destroy);
            lease.release();
        }
        fn waitQueued(pool: *Pool) !void {
            const deadline = platform.time.monotonicNs() + 5 * std.time.ns_per_s;
            while (true) {
                platform.sync.lockYielding(&pool.mutex);
                const queued = pool.waiters != null;
                pool.mutex.unlock();
                if (queued) return;
                if (platform.time.monotonicNs() >= deadline) return error.Timeout;
                try std.testing.io.sleep(.fromMilliseconds(1), .awake);
            }
        }
    };
    // The refill must join the live epoch; a bounded full epoch must instead
    // retire before its waiter can create the next one.
    for ([_]bool{ false, true }) |retire_epoch| {
        var fake = Fake{};
        var pool = Pool{};
        const capacity: usize = if (retire_epoch) 1 else 2;
        const limit: usize = if (retire_epoch) 1 else 4;
        var held = try pool.joinBounded(.{}, capacity, limit, &fake, Fake.create, Fake.destroy);
        var held_live = true;
        defer if (held_live) held.release();
        var short: ?Pool.Lease = if (retire_epoch) null else try pool.joinBounded(.{}, capacity, limit, &fake, Fake.create, Fake.destroy);
        defer if (short) |*lease| lease.release();
        var worker = try std.testing.io.concurrent(Fake.join, .{ &pool, &fake, capacity, limit });
        defer worker.cancel(std.testing.io) catch {};
        try Fake.waitQueued(&pool);
        if (short) |*lease| {
            lease.release();
            short = null;
        } else {
            held.release();
            held_live = false;
        }
        try worker.await(std.testing.io);
        try std.testing.expect(pool.waiters == null);
        try std.testing.expect(pool.event_waits.load(.monotonic) > 0);
        try std.testing.expectEqual(@as(usize, 0), pool.poll_waits.load(.monotonic));
        try std.testing.expectEqual(@as(usize, if (retire_epoch) 2 else 1), fake.created.load(.acquire));
        if (held_live) {
            held.release();
            held_live = false;
        }
        try std.testing.expectEqual(fake.created.load(.acquire), fake.destroyed.load(.acquire));
        try std.testing.expect(pool.context == null and pool.users == 0);
    }
}

test "LightOnOCR3 shared reader pool removes cancelled and expired parked joins" {
    const Fake = struct {
        checks: usize = 0,
        fn create(raw: *anyopaque) !*anyopaque {
            return raw;
        }
        fn destroy(_: *anyopaque) void {}
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.checks += 1;
            if (self.checks >= 6) return error.Cancelled;
        }
    };
    var fake = Fake{};
    var pool = Pool{};
    var held = try pool.join(.{}, 1, &fake, Fake.create, Fake.destroy);
    defer held.release();
    try std.testing.expectError(error.Cancelled, pool.join(.{ .io = std.testing.io, .ptr = &fake, .check_fn = Fake.check }, 1, &fake, Fake.create, Fake.destroy));
    try std.testing.expect(pool.waiters == null and pool.users == 1);
    try std.testing.expect(pool.event_waits.load(.monotonic) > 0);
    try std.testing.expectError(error.Timeout, pool.join(.{ .io = std.testing.io, .deadline_ns = platform.time.monotonicNs() + std.time.ns_per_ms }, 1, &fake, Fake.create, Fake.destroy));
    try std.testing.expect(pool.waiters == null and pool.users == 1);
    try std.testing.expectEqual(@as(usize, 0), pool.poll_waits.load(.monotonic));
}

/// One serialized workspace peak held until the shared runtime is destroyed.
/// The caller serializes growth; each successful increment retains its exact
/// admission lease, so cancellation and later page retirement cannot uncharge
/// a workspace still owned by peers. An explicitly extended epoch accepts at most 256 page joins.
pub fn SharedPeak(comptime Lease: type) type {
    return struct {
        bytes: usize = 0,
        count: usize = 0,
        max_increments: usize = 64,
        leases: [256]Lease = undefined,

        pub const Mark = struct { bytes: usize, count: usize };
        pub fn mark(self: *const @This()) Mark {
            return .{ .bytes = self.bytes, .count = self.count };
        }
        /// Only before any consumer can enqueue work using the new capacity.
        /// The epoch gate makes admission growth transactional with the page.
        pub fn rollback(self: *@This(), before: Mark) void {
            std.debug.assert(before.count <= self.count and before.bytes <= self.bytes);
            for (self.leases[before.count..self.count]) |*lease| lease.release();
            self.count = before.count;
            self.bytes = before.bytes;
        }

        pub fn grow(self: *@This(), target: usize, context: anytype, comptime acquire: anytype) !void {
            if (target <= self.bytes) return;
            if (self.count >= @min(self.max_increments, self.leases.len)) return error.ResourceLimitExceeded;
            const lease = try acquire(context, target - self.bytes);
            self.leases[self.count] = lease;
            self.count += 1;
            self.bytes = target;
        }

        pub fn deinit(self: *@This()) void {
            for (self.leases[0..self.count]) |*lease| lease.release();
            self.bytes = 0;
            self.count = 0;
        }
    };
}

test "LightOnOCR3 shared vision peak preserves caps and reservations across page retirement" {
    const memory = @import("../runtime/tier/memory.zig");
    const Factory = struct {
        fn acquire(controller: *memory.AdmissionController, bytes: usize) !memory.AdmissionLease {
            return controller.tryAcquire(.gpu, .{ .backend_limit_bytes = 100, .scratch_limit_bytes = 100 }, .{ .backend_scratch_bytes = bytes }, false);
        }
    };
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var peak = SharedPeak(memory.AdmissionLease){};
    defer peak.deinit();
    try peak.grow(80, &controller, Factory.acquire);
    var first = try Factory.acquire(&controller, 10);
    defer first.release();
    try peak.grow(80, &controller, Factory.acquire);
    var second = try Factory.acquire(&controller, 10);
    defer second.release();
    try std.testing.expectEqual(@as(usize, 100), controller.admitted.backend_scratch_bytes);
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, peak.grow(90, &controller, Factory.acquire));
    try std.testing.expectEqual(@as(usize, 80), peak.bytes);
    try std.testing.expectEqual(@as(usize, 1), peak.count);
    first.release();
    try peak.grow(90, &controller, Factory.acquire);
    second.release();
    try std.testing.expectEqual(@as(usize, 90), controller.admitted.backend_scratch_bytes);
    peak.deinit();
    try std.testing.expectEqual(@as(usize, 0), controller.admitted.backend_scratch_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, peak.grow(101, &controller, Factory.acquire));
    try std.testing.expectEqual(@as(usize, 0), peak.count);
    for (1..65) |target| try peak.grow(target, &controller, Factory.acquire);
    try std.testing.expectError(error.ResourceLimitExceeded, peak.grow(65, &controller, Factory.acquire));
}

test "reader pool queues at actual funded KV capacity even if HTTP asks for a wider window" {
    const Bank = struct {
        pool: Pool = .{},
        waits: usize = 0,
        fn create(raw: *anyopaque) !*anyopaque {
            return raw;
        }
        fn destroy(_: *anyopaque) void {}
        fn available(_: *const anyopaque) usize {
            return 1;
        }
        fn interruptWhenQueued(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            if (self.pool.waiters != null) {
                self.waits += 1;
                return error.Cancelled;
            }
        }
    };
    var bank = Bank{};
    {
        var active = try bank.pool.joinBoundedWithCapacity(.{}, 8, 64, &bank, Bank.create, Bank.destroy, Pool.alwaysCompatible, Bank.available);
        defer active.release();
        try std.testing.expectError(error.Cancelled, bank.pool.joinBoundedWithCapacity(.{ .ptr = &bank, .check_fn = Bank.interruptWhenQueued }, 8, 64, &bank, Bank.create, Bank.destroy, Pool.alwaysCompatible, Bank.available));
        try std.testing.expectEqual(@as(usize, 1), bank.waits);
        try std.testing.expectEqual(@as(usize, 1), bank.pool.users);
    }
    var next = try bank.pool.joinBoundedWithCapacity(.{}, 8, 64, &bank, Bank.create, Bank.destroy, Pool.alwaysCompatible, Bank.available);
    next.release();
}

test "LightOnOCR3 logical window keeps thirty-two independent leases bounded" {
    const Fake = struct {
        created: std.atomic.Value(usize) = .init(0),
        destroyed: std.atomic.Value(usize) = .init(0),
        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.created.fetchAdd(1, .monotonic);
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.destroyed.fetchAdd(1, .monotonic);
        }
    };
    var fake = Fake{};
    var pool = Pool{};
    try std.testing.expectError(error.InvalidReaderCapacity, pool.join(.{}, 65, &fake, Fake.create, Fake.destroy));
    var leases: [32]Pool.Lease = undefined;
    for (&leases) |*lease| lease.* = try pool.join(.{}, 32, &fake, Fake.create, Fake.destroy);
    try std.testing.expectEqual(@as(usize, 32), pool.users);
    try std.testing.expectEqual(@as(usize, 1), fake.created.load(.acquire));
    for (1..32) |i| {
        leases[i].release();
        leases[i] = try pool.join(.{}, 32, &fake, Fake.create, Fake.destroy);
        try std.testing.expectEqual(leases[0].context, leases[i].context);
    }
    try std.testing.expectEqual(@as(usize, 0), fake.destroyed.load(.acquire));
    for (&leases) |*lease| lease.release();
    try std.testing.expectEqual(@as(usize, 1), fake.destroyed.load(.acquire));
    try std.testing.expect(pool.context == null and pool.users == 0);
}

test "LightOnOCR3 logical window keeps sixty-four independent leases bounded" {
    const Fake = struct {
        created: std.atomic.Value(usize) = .init(0),
        destroyed: std.atomic.Value(usize) = .init(0),
        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.created.fetchAdd(1, .monotonic);
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.destroyed.fetchAdd(1, .monotonic);
        }
    };
    var fake = Fake{};
    var pool = Pool{};
    try std.testing.expectError(error.InvalidReaderCapacity, pool.joinBounded(.{}, 129, 256, &fake, Fake.create, Fake.destroy));
    var leases: [64]Pool.Lease = undefined;
    for (&leases) |*lease| lease.* = try pool.joinBounded(.{}, 64, 256, &fake, Fake.create, Fake.destroy);
    try std.testing.expectEqual(@as(usize, 64), pool.users);
    try std.testing.expectEqual(@as(usize, 1), fake.created.load(.acquire));
    for (1..64) |i| {
        leases[i].release();
        leases[i] = try pool.joinBounded(.{}, 64, 256, &fake, Fake.create, Fake.destroy);
        try std.testing.expectEqual(leases[0].context, leases[i].context);
    }
    try std.testing.expectEqual(@as(usize, 0), fake.destroyed.load(.acquire));
    for (&leases) |*lease| lease.release();
    try std.testing.expectEqual(@as(usize, 1), fake.destroyed.load(.acquire));
    try std.testing.expect(pool.context == null and pool.users == 0);
}

test "LightOnOCR3 extended epoch refills beyond sixty-four pages without changing its bound" {
    const Fake = struct {
        created: std.atomic.Value(usize) = .init(0),
        destroyed: std.atomic.Value(usize) = .init(0),
        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.created.fetchAdd(1, .monotonic);
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.destroyed.fetchAdd(1, .monotonic);
        }
    };
    var fake = Fake{};
    var pool = Pool{};
    try std.testing.expectError(error.InvalidReaderCapacity, pool.joinBounded(.{}, 2, 257, &fake, Fake.create, Fake.destroy));
    var long = try pool.joinBounded(.{}, 2, 256, &fake, Fake.create, Fake.destroy);
    for (0..200) |_| {
        var page = try pool.joinBounded(.{}, 2, 256, &fake, Fake.create, Fake.destroy);
        try std.testing.expectEqual(long.context, page.context);
        page.release();
    }
    try std.testing.expectEqual(@as(usize, 201), pool.joins);
    try std.testing.expectEqual(@as(usize, 1), fake.created.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), fake.destroyed.load(.acquire));
    try std.testing.expectError(error.InvalidReaderCapacity, pool.join(.{}, 2, &fake, Fake.create, Fake.destroy));
    long.release();
    try std.testing.expectEqual(@as(usize, 1), fake.destroyed.load(.acquire));
    var ordinary = try pool.join(.{}, 2, &fake, Fake.create, Fake.destroy);
    try std.testing.expectEqual(@as(usize, 64), pool.max_epoch_joins);
    ordinary.release();
}

test "LightOnOCR3 extended epoch retains every vision increment until teardown" {
    const memory = @import("../runtime/tier/memory.zig");
    const Factory = struct {
        fn acquire(controller: *memory.AdmissionController, bytes: usize) !memory.AdmissionLease {
            return controller.tryAcquire(.gpu, .{ .backend_limit_bytes = 300, .scratch_limit_bytes = 300 }, .{ .backend_scratch_bytes = bytes }, false);
        }
    };
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var peak = SharedPeak(memory.AdmissionLease){ .max_increments = 256 };
    defer peak.deinit();
    for (1..257) |target| try peak.grow(target, &controller, Factory.acquire);
    try std.testing.expectEqual(@as(usize, 256), controller.admitted.backend_scratch_bytes);
    try std.testing.expectError(error.ResourceLimitExceeded, peak.grow(257, &controller, Factory.acquire));
    try std.testing.expectEqual(@as(usize, 256), peak.bytes);
    peak.deinit();
    try std.testing.expectEqual(@as(usize, 0), controller.admitted.backend_scratch_bytes);
}

test "LightOnOCR3 shared host and device vision peaks preserve the combined scratch cap" {
    const memory = @import("../runtime/tier/memory.zig");
    const Factory = struct {
        fn host(controller: *memory.AdmissionController, bytes: usize) !memory.AdmissionLease {
            return controller.tryAcquire(.gpu, .{ .combined_limit_bytes = 220, .host_limit_bytes = 100, .backend_limit_bytes = 200, .scratch_limit_bytes = 220 }, .{ .host_scratch_bytes = bytes }, false);
        }
        fn device(controller: *memory.AdmissionController, bytes: usize) !memory.AdmissionLease {
            return controller.tryAcquire(.gpu, .{ .combined_limit_bytes = 220, .host_limit_bytes = 100, .backend_limit_bytes = 200, .scratch_limit_bytes = 220 }, .{ .backend_scratch_bytes = bytes }, false);
        }
    };
    var controller = memory.AdmissionController{};
    defer controller.deinit();
    var host = SharedPeak(memory.AdmissionLease){};
    defer host.deinit();
    var device = SharedPeak(memory.AdmissionLease){};
    defer device.deinit();
    try device.grow(128, &controller, Factory.device);
    try host.grow(64, &controller, Factory.host);
    var page = try Factory.host(&controller, 20);
    defer page.release();
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, host.grow(80, &controller, Factory.host));
    try std.testing.expectEqual(@as(usize, 64), host.bytes);
    try std.testing.expectEqual(@as(usize, 1), host.count);
    page.release();
    try host.grow(80, &controller, Factory.host);
    try std.testing.expectEqual(@as(usize, 128), controller.admitted.backend_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 80), controller.admitted.host_scratch_bytes);
    var edge = try Factory.device(&controller, 12);
    defer edge.release();
    try std.testing.expectError(error.ResourceTemporarilyUnavailable, device.grow(129, &controller, Factory.device));
    try std.testing.expectEqual(@as(usize, 128), device.bytes);
    edge.release();
    try device.grow(129, &controller, Factory.device);
    device.deinit();
    try std.testing.expectEqual(@as(usize, 80), controller.admitted.host_scratch_bytes);
    try std.testing.expectEqual(@as(usize, 0), controller.admitted.backend_scratch_bytes);
    host.deinit();
    try std.testing.expectEqual(@as(usize, 0), controller.admitted.hostTotalBytes() + controller.admitted.backendTotalBytes());
}

test "LightOnOCR3 128 page reader pool refills within the existing 256 join epoch" {
    const Fake = struct {
        created: std.atomic.Value(usize) = .init(0),
        destroyed: std.atomic.Value(usize) = .init(0),
        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.created.fetchAdd(1, .monotonic);
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.destroyed.fetchAdd(1, .monotonic);
        }
    };
    var fake = Fake{};
    var pool = Pool{};
    var leases: [128]Pool.Lease = undefined;
    for (&leases) |*lease| lease.* = try pool.joinBounded(.{}, 128, 256, &fake, Fake.create, Fake.destroy);
    try std.testing.expectEqual(@as(usize, 128), pool.users);
    leases[64].release();
    leases[64] = try pool.joinBounded(.{}, 128, 256, &fake, Fake.create, Fake.destroy);
    try std.testing.expectEqual(@as(usize, 129), pool.joins);
    for (&leases) |*lease| lease.release();
    try std.testing.expectEqual(@as(usize, 0), pool.users);
    try std.testing.expectEqual(@as(usize, 1), fake.created.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), fake.destroyed.load(.acquire));
}

test "shared peak admission rollback releases only unconsumed growth" {
    const Fake = struct {
        released: usize = 0,
        const Lease = struct {
            owner: *usize,
            fn release(self: *@This()) void {
                self.owner.* += 1;
            }
        };
        fn acquire(self: *@This(), _: usize) !Lease {
            return .{ .owner = &self.released };
        }
    };
    var owner = Fake{};
    var peak = SharedPeak(Fake.Lease){};
    try peak.grow(10, &owner, Fake.acquire);
    const before = peak.mark();
    try peak.grow(20, &owner, Fake.acquire);
    peak.rollback(before);
    try std.testing.expectEqual(@as(usize, 10), peak.bytes);
    try std.testing.expectEqual(@as(usize, 1), peak.count);
    try std.testing.expectEqual(@as(usize, 1), owner.released);
    peak.deinit();
    try std.testing.expectEqual(@as(usize, 2), owner.released);
}

test "reader pool factories and retired cleanup reenter outside metadata exclusion" {
    const Probe = struct {
        pool: *Pool,
        created: usize = 0,
        destroyed: usize = 0,
        reentered: bool = false,
        fail_next: bool = false,
        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            {
                try std.testing.expect(self.pool.mutex.tryLock());
                defer self.pool.mutex.unlock();
                try std.testing.expect(self.pool.creating and self.pool.context == null and self.pool.users == 0);
            }
            // A producer can perform a bounded join during creation without
            // recursively waiting on the callback that is constructing it.
            try std.testing.expectError(error.Timeout, self.pool.join(.{ .deadline_ns = 0 }, 2, raw, create, destroy));
            if (self.fail_next) {
                self.fail_next = false;
                return error.OutOfMemory;
            }
            self.created += 1;
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.pool.mutex.tryLock()) @panic("reader cleanup held pool metadata lock");
            std.debug.assert(self.pool.context == null and self.pool.users == 0);
            self.pool.mutex.unlock();
            self.destroyed += 1;
            if (!self.reentered) {
                self.reentered = true;
                var nested = self.pool.join(.{}, 2, raw, create, destroy) catch @panic("reader cleanup cannot reenter");
                nested.release();
            }
        }
    };
    var pool = Pool{};
    var probe = Probe{ .pool = &pool };
    var first = try pool.join(.{}, 2, &probe, Probe.create, Probe.destroy);
    first.release();
    try std.testing.expectEqual(@as(usize, 2), probe.created);
    try std.testing.expectEqual(probe.created, probe.destroyed);
    try std.testing.expect(pool.context == null and !pool.creating and pool.users == 0);
    probe.fail_next = true;
    try std.testing.expectError(error.OutOfMemory, pool.join(.{}, 2, &probe, Probe.create, Probe.destroy));
    try std.testing.expect(pool.context == null and !pool.creating and pool.users == 0);
    var recovered = try pool.join(.{}, 2, &probe, Probe.create, Probe.destroy);
    recovered.release();
    try std.testing.expectEqual(@as(usize, 3), probe.created);
    try std.testing.expectEqual(probe.created, probe.destroyed);
}

test "reader pool failed unlocked construction notifies a queued join and retries exactly once" {
    const Probe = struct {
        pool: *Pool,
        deadline_ns: u64,
        entered: std.atomic.Value(bool) = .init(false),
        allow_failure: std.atomic.Value(bool) = .init(false),
        calls: std.atomic.Value(usize) = .init(0),
        destroyed: std.atomic.Value(usize) = .init(0),
        notified: std.atomic.Value(bool) = .init(false),
        // Borrowed only while the second join is inside create: its Waiter
        // remains in that join's stack even if detached before publication.
        queued_event: ?*const std.Io.Event = null,

        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const call = self.calls.fetchAdd(1, .acq_rel);
            if (call == 0) {
                self.entered.store(true, .release);
                while (!self.allow_failure.load(.acquire)) {
                    if (platform.time.monotonicNs() >= self.deadline_ns) return error.Timeout;
                    try std.testing.io.sleep(.fromMilliseconds(1), .awake);
                }
                return error.OutOfMemory;
            }
            if (call != 1) return error.UnexpectedReaderConstruction;
            // Prove a real release notification, rather than passing because
            // the join's periodic 10ms cancellation timeout eventually fired.
            platform.sync.lockYielding(&self.pool.mutex);
            const event = self.queued_event orelse {
                self.pool.mutex.unlock();
                return error.MissingQueuedReader;
            };
            const signalled = event.isSet();
            self.pool.mutex.unlock();
            if (!signalled) return error.ReaderCreationFailureDidNotWakeWaiter;
            self.notified.store(true, .release);
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.destroyed.fetchAdd(1, .acq_rel);
        }
        fn first(self: *@This()) !void {
            const result = self.pool.join(.{ .io = std.testing.io, .deadline_ns = self.deadline_ns }, 1, self, create, destroy);
            if (result) |lease| {
                var unexpected = lease;
                unexpected.release();
                return error.ExpectedReaderConstructionFailure;
            } else |err| {
                if (err != error.OutOfMemory) return err;
            }
        }
        fn second(self: *@This()) !void {
            var lease = try self.pool.join(.{ .io = std.testing.io, .deadline_ns = self.deadline_ns }, 1, self, create, destroy);
            defer lease.release();
            try std.testing.expectEqual(@as(*anyopaque, @ptrCast(self)), lease.context);
        }
    };
    var pool = Pool{};
    var probe = Probe{ .pool = &pool, .deadline_ns = platform.time.monotonicNs() + 5 * std.time.ns_per_s };
    var first = try std.testing.io.concurrent(Probe.first, .{&probe});
    // Every error path releases the blocked creator BEFORE waiting/canceling
    // either future, including failure to start the queued second task.
    defer {
        probe.allow_failure.store(true, .release);
        first.cancel(std.testing.io) catch {};
    }
    while (!probe.entered.load(.acquire)) {
        if (platform.time.monotonicNs() >= probe.deadline_ns) return error.Timeout;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    var second = try std.testing.io.concurrent(Probe.second, .{&probe});
    defer {
        probe.allow_failure.store(true, .release);
        second.cancel(std.testing.io) catch {};
    }
    while (true) {
        platform.sync.lockYielding(&pool.mutex);
        if (pool.waiters) |waiter| {
            probe.queued_event = &waiter.ready;
            const reserved = pool.creating and pool.context == null and pool.users == 0;
            pool.mutex.unlock();
            try std.testing.expect(reserved);
            break;
        }
        pool.mutex.unlock();
        if (platform.time.monotonicNs() >= probe.deadline_ns) return error.Timeout;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    try std.testing.expectEqual(@as(usize, 1), probe.calls.load(.acquire));
    probe.allow_failure.store(true, .release);
    try first.await(std.testing.io);
    try second.await(std.testing.io);
    try std.testing.expect(probe.notified.load(.acquire));
    try std.testing.expectEqual(@as(usize, 2), probe.calls.load(.acquire));
    try std.testing.expectEqual(@as(usize, 1), probe.destroyed.load(.acquire));
    try std.testing.expect(pool.context == null and !pool.creating and pool.users == 0 and pool.waiters == null);
    try std.testing.expect(pool.event_waits.load(.acquire) > 0);
    try std.testing.expectEqual(@as(usize, 0), pool.poll_waits.load(.acquire));
}

test "reader pool incompatible frozen geometry drains before FIFO compatible refills" {
    const Shared = struct {
        created: std.atomic.Value(usize) = .init(0),
        destroyed: std.atomic.Value(usize) = .init(0),
        finish: std.atomic.Value(bool) = .init(false),
    };
    const Request = struct {
        tokens: usize,
        shared: *Shared,
        fn create(raw: *anyopaque) !*anyopaque {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.shared.created.fetchAdd(1, .monotonic);
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.shared.destroyed.fetchAdd(1, .monotonic);
        }
        fn covers(raw: *const anyopaque, wanted: *const anyopaque) bool {
            const available: *const @This() = @ptrCast(@alignCast(raw));
            const request: *const @This() = @ptrCast(@alignCast(wanted));
            return available.tokens >= request.tokens;
        }
        fn join(pool: *Pool, request: *@This()) !void {
            var lease = try pool.joinBoundedMatching(.{ .io = std.testing.io, .deadline_ns = platform.time.monotonicNs() + 5 * std.time.ns_per_s }, 3, 64, request, create, destroy, covers);
            defer lease.release();
            while (!request.shared.finish.load(.acquire)) try std.testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        fn waitQueued(pool: *Pool, count: usize) !void {
            const deadline = platform.time.monotonicNs() + std.time.ns_per_s;
            while (true) {
                platform.sync.lockYielding(&pool.mutex);
                var n: usize = 0;
                var next = pool.waiters;
                while (next) |w| : (next = w.next) n += 1;
                pool.mutex.unlock();
                if (n == count) return;
                if (platform.time.monotonicNs() >= deadline) return error.Timeout;
                try std.testing.io.sleep(.fromMilliseconds(1), .awake);
            }
        }
    };
    var shared = Shared{};
    var small = Request{ .tokens = 8, .shared = &shared };
    var large = Request{ .tokens = 32, .shared = &shared };
    var refill = Request{ .tokens = 4, .shared = &shared };
    var pool = Pool{};
    var held = try pool.joinBoundedMatching(.{}, 3, 64, &small, Request.create, Request.destroy, Request.covers);
    var held_live = true;
    defer if (held_live) held.release();
    var first = try std.testing.io.concurrent(Request.join, .{ &pool, &large });
    defer {
        shared.finish.store(true, .release);
        first.cancel(std.testing.io) catch {};
    }
    try Request.waitQueued(&pool, 1);
    var second = try std.testing.io.concurrent(Request.join, .{ &pool, &refill });
    defer {
        shared.finish.store(true, .release);
        second.cancel(std.testing.io) catch {};
    }
    try Request.waitQueued(&pool, 2);
    platform.sync.lockYielding(&pool.mutex);
    const drained = pool.drain != .open and pool.users == 1 and pool.joins == 1;
    pool.mutex.unlock();
    try std.testing.expect(drained);
    held.release();
    held_live = false;
    const deadline = platform.time.monotonicNs() + std.time.ns_per_s;
    while (true) {
        platform.sync.lockYielding(&pool.mutex);
        const both_joined = pool.users == 2;
        const correct = pool.context == @as(*anyopaque, &large) and pool.joins == 2 and pool.drain == .open;
        pool.mutex.unlock();
        if (both_joined) {
            try std.testing.expect(correct);
            break;
        }
        if (platform.time.monotonicNs() >= deadline) return error.Timeout;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
    shared.finish.store(true, .release);
    try first.await(std.testing.io);
    try second.await(std.testing.io);
    try std.testing.expectEqual(@as(usize, 2), shared.created.load(.acquire));
    try std.testing.expectEqual(@as(usize, 2), shared.destroyed.load(.acquire));
    try std.testing.expect(pool.context == null and pool.waiters == null);
}

test "reader pool concurrent final page transfers quota until the last shared retirement destroys backing" {
    const Fake = struct {
        pool: *Pool,
        final_quota: bool = false,
        backing_live: bool = true,
        destroyed: usize = 0,
        released_final: bool = false,
        fn create(raw: *anyopaque) !*anyopaque {
            return raw;
        }
        fn adopt(raw: *anyopaque, resource: *bool) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(!self.final_quota and resource.*);
            self.final_quota = resource.*;
            resource.* = false;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(self.pool.context == null and self.pool.users == 0 and self.pool.retiring == 0);
            self.backing_live = false;
            self.destroyed += 1;
            self.released_final = self.final_quota;
            self.final_quota = false;
        }
    };
    var pool = Pool{};
    var fake = Fake{ .pool = &pool };
    var first = try pool.join(.{}, 2, &fake, Fake.create, Fake.destroy);
    var last = try pool.join(.{}, 2, &fake, Fake.create, Fake.destroy);
    var first_quota = true;
    var last_quota = true;
    var retirement = first.depart(&first_quota, Fake.adopt) orelse return error.ExpectedSharedRetirement;
    var cancelled = Pool.Waiter{ .io = null };
    pool.waiters = &cancelled;
    pool.drain = .{ .incompatible = &cancelled };
    try std.testing.expect(last.depart(&last_quota, Fake.adopt) == null);
    platform.sync.lockYielding(&pool.mutex);
    pool.detach(&cancelled);
    pool.mutex.unlock();
    try std.testing.expect(pool.drain == .retiring and pool.waiters == null);

    try std.testing.expect(!last_quota and fake.final_quota);
    try std.testing.expect(fake.backing_live and fake.destroyed == 0);
    // A quota callback can reenter pool metadata; no numerical or metadata lock
    // is held, and a new epoch does not replace this pending final context.
    try std.testing.expect(pool.mutex.tryLock());
    pool.mutex.unlock();
    try std.testing.expectError(error.Timeout, pool.join(.{ .deadline_ns = 0 }, 2, &fake, Fake.create, Fake.destroy));
    first_quota = false;
    retirement.finish();
    try std.testing.expect(!first_quota and !fake.backing_live and fake.released_final);
    try std.testing.expectEqual(@as(usize, 1), fake.destroyed);
    try std.testing.expect(pool.context == null and pool.users == 0 and pool.retiring == 0);
}

test "reader pool cancelled incompatible head releases only its compatibility drain" {
    const Request = struct {
        rows: usize,
        destroyed: usize = 0,
        fn create(raw: *anyopaque) !*anyopaque {
            return raw;
        }
        fn destroy(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.destroyed += 1;
        }
        fn compatible(raw: *const anyopaque, wanted: *const anyopaque) bool {
            const have: *const @This() = @ptrCast(@alignCast(raw));
            const need: *const @This() = @ptrCast(@alignCast(wanted));
            return have.rows >= need.rows;
        }
        fn cancel(raw: ?*anyopaque) !void {
            const count: *usize = @ptrCast(@alignCast(raw.?));
            count.* += 1;
            if (count.* >= 6) return error.Cancelled;
        }
    };
    var pool = Pool{};
    var small = Request{ .rows = 8 };
    var large = Request{ .rows = 32 };
    var refill = Request{ .rows = 4 };
    var held = try pool.joinBoundedMatching(.{}, 3, 64, &small, Request.create, Request.destroy, Request.compatible);
    defer held.release();
    var checks: usize = 0;
    const control = Control{ .ptr = &checks, .check_fn = Request.cancel };
    try std.testing.expectError(error.Cancelled, pool.joinBoundedMatching(control, 3, 64, &large, Request.create, Request.destroy, Request.compatible));
    try std.testing.expect(pool.waiters == null and pool.drain == .open and pool.users == 1);
    checks = 0;
    var next = try pool.joinBoundedMatching(control, 3, 64, &refill, Request.create, Request.destroy, Request.compatible);
    try std.testing.expectEqual(held.context, next.context);
    next.release();
    try std.testing.expectEqual(@as(usize, 0), small.destroyed);
}
