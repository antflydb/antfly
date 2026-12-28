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
const builtin = @import("builtin");
const Io = std.Io;
const Allocator = std.mem.Allocator;
const backend_erased = @import("../../backend_erased.zig");
const transactions_mod = @import("../../transactions.zig");
const types = @import("../types.zig");
const ownership_mod = @import("../ownership.zig");
const background_runtime_mod = @import("../../background_runtime.zig");

pub const default_lease_key = "\x00\x00__metadata__:transaction_recovery_lease";

pub const RunSummary = struct {
    recovery: transactions_mod.RecoveryStats = .{},
    notification_attempts: u64 = 0,
    notification_successes: u64 = 0,
    notification_failures: u64 = 0,
    record_failures: u64 = 0,
    next_scan_after: ?transactions_mod.TxnId = null,
    // The durable scan can request a point recheck after a transient
    // failure or a lost background delivery. The full cursor still advances.
    pending_delivery: ?transactions_mod.TxnId = null,
};

/// A small advisory FIFO, with no heap allocation or request pointers.
/// Apply records a per-ID eligibility time under the queue lock. Only the
/// worker schedules wakes. The durable cursor still covers dropped hints.
pub const DeliverySchedule = struct {
    const Id = transactions_mod.TxnId;
    pub const capacity = 32;
    pub const quantum = 8;
    const initial_ms = 250;

    mutex: std.atomic.Mutex = .unlocked,
    ids: [capacity]Id = undefined,
    eligible_ms: [capacity]u64 = undefined,
    count: usize = 0,
    // Limit a sweep to the IDs present at its start. A full queue of
    // unresolved work must still back off between sweeps.
    remaining: usize = 0,
    retry_pending: bool = false,
    point_due: ?u64 = null,
    scan_due: u64 = 0,
    retry_ms: u64 = initial_ms,

    /// A retry already had its initial window. The worker owns its backoff.
    pub fn offer(self: *@This(), id: Id) bool {
        return self.enqueue(id, 0);
    }

    /// A new decision must not inherit an older transaction's nearly expired
    /// delay. A duplicate must not postpone the original decision either.
    pub fn offerAt(self: *@This(), id: Id, now: u64) bool {
        return self.enqueue(id, now +| initial_ms);
    }

    // Only the first arrival needs a wake. Apply never waits behind the
    // maintenance worker or takes a reference to its registration.
    fn enqueue(self: *@This(), id: Id, eligible: u64) bool {
        if (!self.mutex.tryLock()) return false;
        defer self.mutex.unlock();
        if (self.count == capacity) return false;
        for (self.ids[0..self.count]) |prior| if (std.mem.eql(u8, &prior, &id)) return false;
        self.ids[self.count] = id;
        self.eligible_ms[self.count] = eligible;
        self.count += 1;
        return self.count == 1;
    }

    fn firstDue(self: *const @This(), now: u64) u64 {
        return if (self.eligible_ms[0] != 0) self.eligible_ms[0] else now +| initial_ms;
    }

    pub fn take(self: *@This(), now: u64, dest: []Id) usize {
        if (!self.mutex.tryLock()) {
            self.point_due = @max(self.point_due orelse 0, now +| 1);
            return 0;
        }
        defer self.mutex.unlock();
        if (self.count == 0) {
            self.point_due = null;
            return 0;
        }
        self.point_due = @max(self.point_due orelse self.firstDue(now), self.eligible_ms[0]);
        if (self.point_due.? > now) return 0;
        // Freeze just the mature FIFO prefix. Further arrivals cannot extend
        // a sweep or move its wake, including when every record must retry.
        if (self.remaining == 0) {
            while (self.remaining < self.count and self.eligible_ms[self.remaining] <= now)
                self.remaining += 1;
        }
        const n = @min(self.remaining, dest.len);
        self.remaining -= n;
        @memcpy(dest[0..n], self.ids[0..n]);
        self.count -= n;
        std.mem.copyForwards(Id, self.ids[0..self.count], self.ids[n..][0..self.count]);
        std.mem.copyForwards(u64, self.eligible_ms[0..self.count], self.eligible_ms[n..][0..self.count]);
        self.point_due = if (self.remaining > 0) now +| 25 else if (self.count > 0) self.firstDue(now) else null;
        return n;
    }

    pub fn fromScan(self: *@This(), id: Id, now: u64) void {
        _ = self.offerAt(id, now);
        if (self.point_due == null) self.point_due = now +| initial_ms;
    }

    pub fn finish(self: *@This(), now: u64, pending: bool) void {
        self.retry_pending = self.retry_pending or pending;
        if (self.remaining > 0) return;
        if (self.retry_pending) {
            self.retry_pending = false;
            self.point_due = now +| self.retry_ms;
            self.retry_ms = @min(1000, self.retry_ms * 2);
        } else {
            self.retry_ms = initial_ms;
        }
    }

    pub fn delay(self: *const @This(), now: u64) u64 {
        return @max(1, @min(self.scan_due, self.point_due orelse std.math.maxInt(u64)) -| now);
    }
};

pub const RuntimeStoreHandle = struct {
    store: backend_erased.Store,
    owned: bool,

    pub fn deinit(self: *@This()) void {
        if (self.owned) self.store.deinit();
    }
};

pub fn initRuntimeStore(alloc: Allocator, store: anytype) !RuntimeStoreHandle {
    const T = @TypeOf(store);
    if (T == backend_erased.Store) return .{ .store = store, .owned = true };
    if (T == *backend_erased.Store) return .{ .store = store.*, .owned = false };

    switch (@typeInfo(T)) {
        .pointer => |ptr| {
            if (@hasDecl(ptr.child, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
        else => {
            if (@hasDecl(T, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
    }

    return .{
        .store = try backend_erased.storeFrom(alloc, store),
        .owned = true,
    };
}

/// Shared scheduling, lease and draining lifecycle. Policy supplies only validation
/// and a bounded recovery pass; the driver has no participant or coordinator types.
pub fn Driver(comptime Policy: type) type {
    const Config = Policy.Config;
    return if (builtin.os.tag == .freestanding) struct {
        config: Config,
        stats_value: types.TransactionRecoveryStats = .{},

        pub fn init(
            alloc: Allocator,
            store: anytype,
            _: *background_runtime_mod.BackendRuntime,
            config: Config,
        ) !@This() {
            try Policy.validate(config);
            _ = alloc;
            _ = store;
            return .{
                .config = config,
                .stats_value = .{
                    .enabled = config.enabled,
                },
            };
        }

        pub fn deinit(self: *@This()) void {
            self.* = undefined;
        }

        pub fn start(self: *@This()) !void {
            if (self.config.enabled) return error.UnsupportedPlatform;
        }

        pub fn beginTeardown(_: *@This()) void {}
        pub fn notifyDelivery(_: *@This(), _: transactions_mod.TxnId) void {}

        pub fn stop(_: *@This()) bool {
            return false;
        }

        pub fn pause(_: *@This()) bool {
            return false;
        }

        pub fn resumeAfterPause(_: *@This()) !void {}

        pub fn ensureRunning(_: *@This()) !bool {
            return true;
        }

        pub fn isStarted(_: *const @This()) bool {
            return false;
        }

        pub fn stats(self: *@This()) types.TransactionRecoveryStats {
            return self.stats_value;
        }

        pub fn runOnce(self: *@This()) !void {
            if (self.config.enabled) return error.UnsupportedPlatform;
        }
    } else struct {
        const Self = @This();
        alloc: Allocator,
        /// Borrowed backend-neutral executor. The owning BackendRuntime keeps the
        /// implementation alive through this runtime's deinit, so the same worker
        /// lifecycle runs on Threaded and deterministic VoprIo backends.
        io: ?Io,
        store: backend_erased.Store,
        owns_store: bool,
        config: Config,
        ownership: ownership_mod.State,
        mutex: Io.Mutex = .init,
        lifecycle_mutex: std.atomic.Mutex = .unlocked,
        desired_running: bool = false,
        paused: bool = false,
        shutdown: std.atomic.Value(bool) = .init(false),
        stats_value: types.TransactionRecoveryStats = .{},
        future: ?background_runtime_mod.MaintenanceScheduler.Handle = null,
        backend_runtime: ?*background_runtime_mod.BackendRuntime = null,
        scan_after: ?transactions_mod.TxnId = null,
        delivery_schedule: if (@hasDecl(Policy, "deliver")) DeliverySchedule else void = if (@hasDecl(Policy, "deliver")) .{} else {},

        pub fn init(
            alloc: Allocator,
            store: anytype,
            backend_runtime: *background_runtime_mod.BackendRuntime,
            config: Config,
        ) !Self {
            try Policy.validate(config);
            const io = backend_runtime.io();
            if (config.enabled and io == null) return error.MissingBackendRuntimeIo;
            var runtime_store = try initRuntimeStore(alloc, store);
            errdefer runtime_store.deinit();
            return .{
                .alloc = alloc,
                .io = io,
                .backend_runtime = backend_runtime,
                .store = runtime_store.store,
                .owns_store = runtime_store.owned,
                .config = config,
                .ownership = try ownership_mod.State.init(alloc, store, default_lease_key, .{
                    .lease_owned = config.lease_owned,
                    .owner_id = config.owner_id,
                    .lease_ttl_ms = config.lease_ttl_ms,
                }),
                .stats_value = .{
                    .enabled = config.enabled,
                },
            };
        }

        pub fn deinit(self: *Self) void {
            _ = self.stop();
            self.ownership.deinit(self.alloc);
            if (self.owns_store) self.store.deinit();
            self.* = undefined;
        }

        pub fn start(self: *Self) !void {
            if (!self.config.enabled) return;
            lockAtomicWithBackoff(&self.lifecycle_mutex);
            defer self.lifecycle_mutex.unlock();
            self.desired_running = true;
            self.paused = false;
            try self.startLocked();
        }

        pub fn stop(self: *Self) bool {
            if (!self.config.enabled) return false;
            lockAtomicWithBackoff(&self.lifecycle_mutex);
            defer self.lifecycle_mutex.unlock();
            self.desired_running = false;
            self.paused = true;
            return self.stopLocked();
        }

        pub fn pause(self: *Self) bool {
            if (!self.config.enabled) return false;
            lockAtomicWithBackoff(&self.lifecycle_mutex);
            defer self.lifecycle_mutex.unlock();
            self.paused = true;
            const desired = self.desired_running;
            _ = self.stopLocked();
            return desired;
        }

        pub fn resumeAfterPause(self: *Self) !void {
            if (!self.config.enabled) return;
            lockAtomicWithBackoff(&self.lifecycle_mutex);
            defer self.lifecycle_mutex.unlock();
            self.paused = false;
            if (self.desired_running) try self.startLocked();
        }

        pub fn ensureRunning(self: *Self) !bool {
            if (!self.config.enabled) return true;
            lockAtomicWithBackoff(&self.lifecycle_mutex);
            defer self.lifecycle_mutex.unlock();
            if (!self.desired_running) return true;
            if (self.paused) return false;
            try self.startLocked();
            return true;
        }

        pub fn isStarted(self: *const Self) bool {
            return self.future != null;
        }

        fn startLocked(self: *Self) !void {
            if (self.future != null or self.paused or !self.desired_running) return;
            const io = self.io orelse return error.MissingBackendRuntimeIo;
            self.mutex.lockUncancelable(io);
            self.shutdown.store(false, .release);
            self.mutex.unlock(io);
            if (comptime @hasDecl(Policy, "deliver")) self.delivery_schedule.scan_due = 0;
            self.future = try (try self.backend_runtime.?.maintenanceScheduler()).register(self, workerStep);
        }

        fn stopLocked(self: *Self) bool {
            const io = self.io orelse return false;
            if (self.future == null) return false;
            self.mutex.lockUncancelable(io);
            self.shutdown.store(true, .release);
            self.mutex.unlock(io);
            self.future.?.cancel(io);
            self.future = null;
            self.ownership.release();
            return true;
        }

        /// Publish shutdown without joining the worker. Borrowed deterministic
        /// schedulers use this before draining fibers; ordinary owners continue to
        /// use `stop`, which publishes the same flag and joins the future.
        pub fn beginTeardown(self: *Self) void {
            self.shutdown.store(true, .release);
        }

        pub fn stats(self: *Self) types.TransactionRecoveryStats {
            const maybe_io = self.io;
            if (maybe_io) |io| self.mutex.lockUncancelable(io);
            defer if (maybe_io) |io| self.mutex.unlock(io);
            var snapshot = self.stats_value;
            const ownership_stats = self.ownership.stats();
            snapshot.lease_owned = ownership_stats.lease_owned;
            snapshot.has_lease = ownership_stats.has_lease;
            snapshot.acquisition_count = ownership_stats.acquisition_count;
            snapshot.lease_acquire_failures = ownership_stats.lease_acquire_failures;
            snapshot.lost_leases = ownership_stats.lost_leases;
            snapshot.last_acquired_ms = ownership_stats.last_acquired_ms;
            return snapshot;
        }

        pub fn runOnce(self: *Self) !void {
            if (!self.config.enabled) return;
            const now_ns = self.config.clock.nowRealtimeNs();
            if (!ensureLease(self, now_ns)) return;
            const summary = try runRecovery(self, now_ns);
            recordRun(self, now_ns, summary, false);
        }
        pub fn notifyDelivery(runtime: *Self, id: transactions_mod.TxnId) void {
            if (isShutdown(runtime)) return;
            if (comptime @hasDecl(Policy, "deliver")) {
                if (!runtime.config.enabled or !runtime.config.timeline_enqueue_only) return;
                if (!runtime.delivery_schedule.offerAt(id, runtime.awakeMs())) return;
                // Registration is stable while this lock is held. During
                // pause or stop the next start scans durable decisions.
                if (!runtime.lifecycle_mutex.tryLock()) return;
                defer runtime.lifecycle_mutex.unlock();
                if (runtime.future) |handle| handle.notify();
            }
        }

        fn awakeMs(runtime: *Self) u64 {
            return @intCast(@max(0, @divTrunc(Io.Clock.awake.now(runtime.io.?).nanoseconds, std.time.ns_per_ms)));
        }

        fn workDelivery(runtime: *Self, now_ns: u64) u64 {
            const schedule = &runtime.delivery_schedule;
            const now = runtime.awakeMs();
            const idle = @max(1, runtime.config.interval_ms);
            var batch: [DeliverySchedule.quantum]transactions_mod.TxnId = undefined;
            const limit = @min(batch.len, @max(1, runtime.config.max_records_per_run));
            const n = schedule.take(now, batch[0..limit]);
            if (n == 0 and now < schedule.scan_due) return schedule.delay(now);
            if (!ensureLease(runtime, now_ns)) {
                for (batch[0..n]) |id| _ = schedule.offer(id);
                return idle;
            }
            if (n != 0) {
                var pending = false;
                for (batch[0..n]) |id| {
                    if (isShutdown(runtime)) break;
                    const summary = Policy.deliver(runtime.alloc, runtime.store, runtime.config, id, now_ns) catch |err| {
                        recordRun(runtime, now_ns, .{}, true);
                        if (err == error.InvalidTimelineDecision) continue;
                        _ = schedule.offer(id);
                        pending = true;
                        continue;
                    };
                    recordRun(runtime, now_ns, summary, false);
                    if (summary.pending_delivery) |active| {
                        _ = schedule.offer(active);
                        pending = true;
                    }
                }
                schedule.finish(runtime.awakeMs(), pending);
            }
            // An endless stream of hints cannot defer ordinary maintenance,
            // advance its cursor, or amplify one point into a full scan.
            if (now >= schedule.scan_due) {
                if (runRecovery(runtime, now_ns)) |summary| {
                    recordRun(runtime, now_ns, summary, false);
                    if (summary.pending_delivery) |id| schedule.fromScan(id, runtime.awakeMs());
                } else |_| recordRun(runtime, now_ns, .{}, true);
                schedule.scan_due = runtime.awakeMs() +| idle;
            }
            return schedule.delay(runtime.awakeMs());
        }

        fn workerStep(runtime: *Self) ?u64 {
            if (isShutdown(runtime)) return null;
            const now_ns = runtime.config.clock.nowRealtimeNs();
            if (comptime @hasDecl(Policy, "deliver")) {
                if (runtime.config.timeline_enqueue_only) return runtime.workDelivery(now_ns);
            }
            if (ensureLease(runtime, now_ns)) {
                const summary = runRecovery(runtime, now_ns) catch {
                    recordRun(runtime, now_ns, .{}, true);
                    return @max(1, runtime.config.interval_ms);
                };
                recordRun(runtime, now_ns, summary, false);
            }
            return @max(1, runtime.config.interval_ms);
        }

        fn ensureLease(runtime: *Self, now_ns: u64) bool {
            const now_ms: u64 = @intCast(now_ns / std.time.ns_per_ms);
            const io = runtime.io orelse return false;
            runtime.mutex.lockUncancelable(io);
            defer runtime.mutex.unlock(io);
            const acquired = runtime.ownership.ensureLease(now_ms) catch {
                runtime.ownership.noteAcquireFailure();
                return false;
            };
            return acquired;
        }

        fn runRecovery(runtime: *Self, now_ns: u64) !RunSummary {
            const summary = try Policy.runPage(
                runtime.alloc,
                runtime.store,
                runtime.config,
                now_ns,
                runtime.scan_after,
                @max(1, runtime.config.max_records_per_run),
            );
            runtime.scan_after = summary.next_scan_after;
            return summary;
        }

        fn isShutdown(runtime: *Self) bool {
            return runtime.shutdown.load(.acquire);
        }

        fn recordRun(runtime: *Self, now_ns: u64, summary: RunSummary, failed: bool) void {
            const maybe_io = runtime.io;
            if (maybe_io) |io| runtime.mutex.lockUncancelable(io);
            defer if (maybe_io) |io| runtime.mutex.unlock(io);
            runtime.stats_value.runs += 1;
            runtime.stats_value.scanned_records += summary.recovery.scanned_records;
            runtime.stats_value.auto_aborted += summary.recovery.auto_aborted;
            runtime.stats_value.resolved_finalized += summary.recovery.resolved_finalized;
            runtime.stats_value.cleaned_records += summary.recovery.cleaned_records;
            runtime.stats_value.kept_recent_pending += summary.recovery.kept_recent_pending;
            runtime.stats_value.deferred_unresolved += summary.recovery.deferred_unresolved;
            runtime.stats_value.notification_attempts += summary.notification_attempts;
            runtime.stats_value.notification_successes += summary.notification_successes;
            runtime.stats_value.notification_failures += summary.notification_failures;
            runtime.stats_value.last_run_ns = now_ns;
            runtime.stats_value.error_count += summary.record_failures;
            if (failed) runtime.stats_value.error_count += 1;
        }

        fn lockAtomicWithBackoff(mutex: *std.atomic.Mutex) void {
            while (!mutex.tryLock()) @import("antfly_platform").time.yieldNow();
        }
    };
}
