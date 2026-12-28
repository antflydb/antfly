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
const replay_source_mod = @import("replay_source.zig");
const derived_worker = @import("derived_worker.zig");
const catch_up_policy = @import("catch_up_policy.zig");
const backlog_tracker_mod = @import("backlog_tracker.zig");
const resource_manager_mod = @import("../../resource_manager.zig");
const index_manager_mod = @import("../catalog/index_manager.zig");
const types = @import("../types.zig");
const runtime_types = @import("runtime_types.zig");
const change_journal_mod = @import("change_journal.zig");
const derived_types = @import("derived_types.zig");
const threaded_io_limits = @import("antfly_runtime_fs").threaded_io_limits;
const platform_time = @import("antfly_platform").time;
const Scheduler = @import("../../../common/maintenance_scheduler.zig").Scheduler;

pub const RuntimeError = runtime_types.RuntimeError;
pub const ApplyFn = runtime_types.ApplyFn;
pub const PersistFn = runtime_types.PersistFn;
pub const TruncateFn = runtime_types.TruncateFn;
pub const BeginCatchUpFn = runtime_types.BeginCatchUpFn;
pub const FinishCatchUpFn = runtime_types.FinishCatchUpFn;
pub const CanAdvanceToTargetFn = runtime_types.CanAdvanceToTargetFn;
pub const AppliedSequenceAdvancedFn = runtime_types.AppliedSequenceAdvancedFn;
pub const CatchUpSessionToken = runtime_types.CatchUpSessionToken;
pub const CatchUpFinishResult = runtime_types.CatchUpFinishResult;

const Worker = struct {
    runtime: *DerivedRuntime,
    name: []u8,
    kind: index_manager_mod.ManagedIndexRef,
    applied_sequence: u64,
    persisted_sequence: u64,
    target_sequence: u64,
    stop: bool = false,
    // Accessed only by this worker's serial dispatch.
    dense_apply_budget: @import("replay_quantum.zig").DenseApplyBudget = .{},
    test_interactive_replay: if (builtin.is_test) bool else void = if (builtin.is_test) false else {},
    test_dense_apply_ns: if (builtin.is_test) ?u64 else void = if (builtin.is_test) null else {},
    test_record_boundaries: if (builtin.is_test) ?bool else void = if (builtin.is_test) null else {},
    paused: bool = false,
    dispatch_active: bool = false,
    // Held while a foreground barrier publishes this registration's
    // progress outside the runtime mutex. Structural owners drain it.
    visibility_flush_active: bool = false,
    future: ?Scheduler.Handle = null,
    next_delay_ms: ?u64 = 0,
    idle_since_ns: ?u64 = null,
    catch_up_open: bool = false,
    catch_up_token: CatchUpSessionToken = .{},
    catch_up_close_requested: bool = false,
    catch_up_close_active: bool = false,
    catch_up_close_failed: bool = false,
    replay_cursor: ?replay_source_mod.MatchingCursor = null,
    replay_cursor_open_sequence: u64 = 0,
    catch_up_active: bool = false,
    last_replay_tail_records: u64 = 0,
    recoverable_retry_backoff: catch_up_policy.RecoverableRetryBackoff = .{},
    checkpoint_wait_backoff: catch_up_policy.RecoverableRetryBackoff = .{},
    capacity_wait_backoff: catch_up_policy.RecoverableRetryBackoff = .{},
    capacity_state: std.atomic.Value(enum(u8) { ready, waiting, stalled }) = .init(.ready),
    retry_not_before_ns: u64 = 0,
    dependency_wait_epoch: ?u64 = null,
    dispatch_notification_epoch: u64 = 0,
    notification_epoch: u64 = 0,
    last_error_name: ?[]const u8 = null,
};

fn forcePersistAppliedSequence(worker: *const Worker) bool {
    return catch_up_policy.forIndex(worker.kind, worker.runtime.backlog.resource_manager).force_persist_applied_sequence;
}

fn canAdvanceToTarget(runtime: *DerivedRuntime, worker: *Worker, from_sequence: u64, target_sequence: u64, replayed_through_sequence: u64) !bool {
    if (runtime.can_advance_to_target_fn) |callback| {
        return try callback(runtime.ctx, worker.kind, from_sequence, target_sequence, replayed_through_sequence);
    }
    return true;
}

fn indexNameInList(name: []const u8, index_names: []const []const u8) bool {
    for (index_names) |candidate| {
        if (std.mem.eql(u8, name, candidate)) return true;
    }
    return false;
}

pub const DerivedRuntime = if (builtin.os.tag == .freestanding) struct {
    pub fn init(
        alloc: Allocator,
        replay_source: replay_source_mod.Source,
        ctx: *anyopaque,
        apply_fn: ApplyFn,
        persist_fn: PersistFn,
        truncate_fn: TruncateFn,
        begin_catch_up_fn: ?BeginCatchUpFn,
        finish_catch_up_fn: ?FinishCatchUpFn,
        can_advance_to_target_fn: ?CanAdvanceToTargetFn,
        applied_sequence_advanced_fn: ?AppliedSequenceAdvancedFn,
        resource_manager: ?*resource_manager_mod.ResourceManager,
        persist_batch_fn: ?runtime_types.PersistBatchFn,
    ) @This() {
        _ = alloc;
        _ = replay_source;
        _ = ctx;
        _ = apply_fn;
        _ = persist_fn;
        _ = truncate_fn;
        _ = begin_catch_up_fn;
        _ = finish_catch_up_fn;
        _ = can_advance_to_target_fn;
        _ = applied_sequence_advanced_fn;
        _ = resource_manager;
        _ = persist_batch_fn;
        return .{};
    }

    pub fn deinit(self: *@This()) void {
        self.* = undefined;
    }

    pub fn beginShutdown(_: *@This()) void {}

    pub fn hasWorkers(_: *@This()) bool {
        return false;
    }

    pub fn failIfUnhealthy(_: *@This()) !void {}

    pub fn pauseWorker(_: *@This(), _: []const u8) !bool {
        return false;
    }

    pub fn pausedWorkerCovers(_: *@This(), _: []const u8, _: u64) bool {
        return false;
    }

    pub fn resumeWorker(_: *@This(), _: []const u8, _: ?runtime_types.WorkerActivation) void {}

    pub fn addWorker(self: *@This(), name: []const u8, kind: index_manager_mod.ManagedIndexRef, applied_sequence: u64) !void {
        _ = self;
        _ = name;
        _ = kind;
        _ = applied_sequence;
        return error.UnsupportedPlatform;
    }

    pub fn removeWorker(self: *@This(), name: []const u8) void {
        _ = self;
        _ = name;
    }

    pub fn appliedSequence(self: *@This(), name: []const u8) ?u64 {
        _ = self;
        _ = name;
        return null;
    }

    pub fn advanceAppliedSequenceIfContiguous(self: *@This(), name: []const u8, sequence: u64) bool {
        _ = self;
        _ = name;
        _ = sequence;
        return false;
    }

    pub fn fastForwardAppliedSequence(self: *@This(), name: []const u8, expected: u64, sequence: u64) bool {
        _ = self;
        _ = name;
        _ = expected;
        _ = sequence;
        return false;
    }

    pub fn adoptDurableProgress(_: *@This(), _: []const u8, _: u64) bool {
        return false;
    }

    pub fn snapshotStats(_: *@This()) types.DerivedWorkerStats {
        return .{};
    }

    pub fn requestSequence(self: *@This(), sequence: u64) void {
        self.notifySequence(sequence);
    }
    pub fn requestIndexes(self: *@This(), sequence: u64, names: []const []const u8) void {
        self.notifyIndexes(sequence, names);
    }

    pub fn notifySequence(self: *@This(), sequence: u64) void {
        _ = self;
        _ = sequence;
    }

    pub fn notifyIndexes(self: *@This(), sequence: u64, index_names: []const []const u8) void {
        _ = self;
        _ = sequence;
        _ = index_names;
    }

    pub fn prioritizeBacklog(self: *@This(), sequence: u64) void {
        self.forceSequence(sequence);
    }

    pub fn forceSequence(self: *@This(), sequence: u64) void {
        _ = self;
        _ = sequence;
    }

    pub fn trackBacklogBytes(self: *@This(), sequence: u64, bytes: u64) !void {
        _ = self;
        _ = sequence;
        _ = bytes;
    }

    pub fn backlogThrottleTargetSequence(_: *@This()) ?u64 {
        return null;
    }

    pub fn releaseBacklogThrough(self: *@This(), sequence: u64) void {
        _ = self;
        _ = sequence;
    }

    pub fn waitForAll(self: *@This(), sequence: u64) !void {
        _ = self;
        _ = sequence;
        return error.UnsupportedPlatform;
    }

    pub fn waitForAllWithVisibilityWait(
        self: *@This(),
        sequence: u64,
        wait: runtime_types.VisibilityWait,
    ) !void {
        _ = wait;
        return try self.waitForAll(sequence);
    }

    pub fn waitForIndexes(self: *@This(), sequence: u64, index_names: []const []const u8) !void {
        _ = self;
        _ = sequence;
        _ = index_names;
        return error.UnsupportedPlatform;
    }

    pub fn waitForIndexesWithVisibilityWait(
        self: *@This(),
        sequence: u64,
        index_names: []const []const u8,
        wait: runtime_types.VisibilityWait,
    ) !void {
        _ = wait;
        return try self.waitForIndexes(sequence, index_names);
    }
} else struct {
    const IoOwner = enum {
        owned,
        borrowed,
    };

    alloc: Allocator,
    threaded: *Io.Threaded,
    threaded_owner: IoOwner,
    scheduler: ?*Scheduler = null,
    owns_scheduler: bool = false,
    replay_source: replay_source_mod.Source,
    ctx: *anyopaque,
    apply_fn: ApplyFn,
    persist_fn: PersistFn,
    persist_batch_fn: ?runtime_types.PersistBatchFn = null,
    truncate_fn: TruncateFn,
    begin_catch_up_fn: ?BeginCatchUpFn,
    finish_catch_up_fn: ?FinishCatchUpFn,
    can_advance_to_target_fn: ?CanAdvanceToTargetFn,
    applied_sequence_advanced_fn: ?AppliedSequenceAdvancedFn,
    mutex: Io.Mutex = .init,
    cond: Io.Condition = .init,
    capacity_blocks: std.atomic.Value(usize) = .init(0),
    workers: std.ArrayListUnmanaged(*Worker) = .empty,
    // A replacement with the same name must establish its own watermark
    // when a visibility flush runs outside the mutex.
    roster_revision: u64 = 0,
    visibility_waiters: usize = 0,
    shutdown: bool = false,
    last_error_name: ?[]const u8 = null,
    // Claims exclude duplicate cleanup; completion alone releases backlog credit.
    last_claimed_truncate_sequence: u64 = 0,
    last_truncated_sequence: u64 = 0,
    // Shared cleanup backoff survives worker yields and foreground wakes.
    truncate_retry_not_before_ns: u64 = 0,
    truncate_retry_backoff: catch_up_policy.RecoverableRetryBackoff = .{},
    truncate_retry_error: ?anyerror = null,
    force_catch_up_sequence: u64 = 0,
    // Pressure skips coalescing, but cannot turn a bounded replay window
    // into a visibility barrier for an unrelated later target.
    backlog_pressure_sequence: u64 = 0,
    last_notified_sequence: u64 = 0,
    truncates_in_flight: usize = 0,
    backlog: backlog_tracker_mod.Tracker,
    recoverable_retry_counters: catch_up_policy.RecoverableRetryCounters = .{},

    pub fn init(
        alloc: Allocator,
        replay_source: replay_source_mod.Source,
        ctx: *anyopaque,
        apply_fn: ApplyFn,
        persist_fn: PersistFn,
        truncate_fn: TruncateFn,
        begin_catch_up_fn: ?BeginCatchUpFn,
        finish_catch_up_fn: ?FinishCatchUpFn,
        can_advance_to_target_fn: ?CanAdvanceToTargetFn,
        applied_sequence_advanced_fn: ?AppliedSequenceAdvancedFn,
        resource_manager: ?*resource_manager_mod.ResourceManager,
        persist_batch_fn: ?runtime_types.PersistBatchFn,
    ) !DerivedRuntime {
        const threaded = try alloc.create(Io.Threaded);
        errdefer alloc.destroy(threaded);
        // Standalone users own a bounded I/O lane and lazily create a shared
        // scheduler. Database-backed runtimes borrow both from BackendRuntime.
        threaded.* = threaded_io_limits.initService(alloc);
        return initWithIo(
            alloc,
            threaded,
            .owned,
            replay_source,
            ctx,
            apply_fn,
            persist_fn,
            truncate_fn,
            begin_catch_up_fn,
            finish_catch_up_fn,
            can_advance_to_target_fn,
            applied_sequence_advanced_fn,
            resource_manager,
            persist_batch_fn,
        );
    }

    pub fn initBorrowed(
        alloc: Allocator,
        threaded: *Io.Threaded,
        replay_source: replay_source_mod.Source,
        ctx: *anyopaque,
        apply_fn: ApplyFn,
        persist_fn: PersistFn,
        truncate_fn: TruncateFn,
        begin_catch_up_fn: ?BeginCatchUpFn,
        finish_catch_up_fn: ?FinishCatchUpFn,
        can_advance_to_target_fn: ?CanAdvanceToTargetFn,
        applied_sequence_advanced_fn: ?AppliedSequenceAdvancedFn,
        resource_manager: ?*resource_manager_mod.ResourceManager,
        persist_batch_fn: ?runtime_types.PersistBatchFn,
    ) DerivedRuntime {
        return initWithIo(
            alloc,
            threaded,
            .borrowed,
            replay_source,
            ctx,
            apply_fn,
            persist_fn,
            truncate_fn,
            begin_catch_up_fn,
            finish_catch_up_fn,
            can_advance_to_target_fn,
            applied_sequence_advanced_fn,
            resource_manager,
            persist_batch_fn,
        );
    }

    fn initWithIo(
        alloc: Allocator,
        threaded: *Io.Threaded,
        threaded_owner: IoOwner,
        replay_source: replay_source_mod.Source,
        ctx: *anyopaque,
        apply_fn: ApplyFn,
        persist_fn: PersistFn,
        truncate_fn: TruncateFn,
        begin_catch_up_fn: ?BeginCatchUpFn,
        finish_catch_up_fn: ?FinishCatchUpFn,
        can_advance_to_target_fn: ?CanAdvanceToTargetFn,
        applied_sequence_advanced_fn: ?AppliedSequenceAdvancedFn,
        resource_manager: ?*resource_manager_mod.ResourceManager,
        persist_batch_fn: ?runtime_types.PersistBatchFn,
    ) DerivedRuntime {
        return .{
            .alloc = alloc,
            .threaded = threaded,
            .threaded_owner = threaded_owner,
            .replay_source = replay_source,
            .ctx = ctx,
            .apply_fn = apply_fn,
            .persist_fn = persist_fn,
            .persist_batch_fn = persist_batch_fn,
            .truncate_fn = truncate_fn,
            .begin_catch_up_fn = begin_catch_up_fn,
            .finish_catch_up_fn = finish_catch_up_fn,
            .can_advance_to_target_fn = can_advance_to_target_fn,
            .applied_sequence_advanced_fn = applied_sequence_advanced_fn,
            .backlog = backlog_tracker_mod.Tracker.init(resource_manager),
        };
    }

    fn ioContext(self: *DerivedRuntime) Io {
        return self.threaded.io();
    }

    fn signalWorkers(self: *DerivedRuntime, io: Io) void {
        self.cond.broadcast(io);
        if (self.scheduler) |scheduler| for (self.workers.items) |worker| {
            if (worker.last_error_name == null) scheduler.wake(worker);
        };
    }

    pub fn deinit(self: *DerivedRuntime) void {
        const io = self.ioContext();
        self.beginShutdown();

        // The waiters can be inside a borrowed progress callback or
        // performing journal retirement without the runtime mutex.
        self.mutex.lockUncancelable(io);
        while (self.visibility_waiters != 0) self.cond.waitUncancelable(io, &self.mutex);
        self.mutex.unlock(io);

        // An in-flight dispatch can still scan every worker to compute the
        // journal watermark. Keep the entire roster alive until all callbacks
        // have returned, and never hold the runtime mutex while joining.
        for (self.workers.items) |worker| {
            if (worker.future) |*future| _ = future.await(io);
            worker.future = null;
        }
        for (self.workers.items) |worker| {
            finalizeWorkerStateOnShutdown(self, worker, io);
        }
        for (self.workers.items) |worker| {
            self.alloc.free(worker.name);
            self.alloc.destroy(worker);
        }
        self.workers.deinit(self.alloc);
        self.backlog.deinit(self.alloc);
        if (self.owns_scheduler) if (self.scheduler) |scheduler| scheduler.destroy();
        if (self.threaded_owner == .owned) {
            self.threaded.deinit();
            self.alloc.destroy(self.threaded);
        }
        self.* = undefined;
    }

    /// Shutdown cannot wait out a persistently unavailable dependency the
    /// way a live dispatch's backoff does, but it must still give a
    /// transient fault (`isRecoverableCatchUpError`/`isRecoverablePersistError`
    /// -- the same classes every other retry site in this file treats as
    /// recoverable, see `isRecoverablePersistError`'s doc comment) a real
    /// chance to clear before giving up. A single swallowed attempt here
    /// used to silently drop `worker.applied_sequence` -- content this
    /// process had already applied and made visible -- leaving the durable
    /// checkpoint stuck at the older `persisted_sequence` for the next open
    /// to resume from, with nothing to say recovery is still owed.
    ///
    /// Deliberately never sleeps the computed backoff delay (unlike every
    /// other recoverable-retry site in this file): close()/shutdown must
    /// return promptly, not wait out a paced backoff for a dependency nothing
    /// here can make less busy by waiting. `recordRecoverableRetry` still
    /// runs each attempt (stats/counters stay accurate), and every attempt
    /// still re-enters the write path, which transparently reconciles an
    /// ambiguous publication outcome before retrying -- so a genuinely
    /// transient fault still gets `shutdown_final_persist_max_attempts`
    /// immediate chances to clear, just without burning real wall-clock
    /// time pacing them.
    const shutdown_final_persist_max_attempts: usize = 8;

    fn finalizeWorkerStateOnShutdown(self: *DerivedRuntime, worker: *Worker, io: Io) void {
        _ = io;
        var close_backoff = catch_up_policy.RecoverableRetryBackoff{};
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            if (closeWorkerCatchUpState(self, worker, null, true)) |_| break else |err| {
                if (attempt + 1 < shutdown_final_persist_max_attempts and isRecoverableCatchUpError(worker, err)) {
                    _ = catch_up_policy.recordRecoverableRetry(&self.recoverable_retry_counters, self.backlog.resource_manager, &close_backoff, err);
                    continue;
                }
                std.log.warn("derived worker final catch-up close failed worker={s}: {s}", .{ worker.name, @errorName(err) });
                break;
            }
        }

        if (worker.applied_sequence <= worker.persisted_sequence) return;
        var persist_backoff = catch_up_policy.RecoverableRetryBackoff{};
        attempt = 0;
        while (true) : (attempt += 1) {
            if (self.persist_fn(self.ctx, worker.name, worker.applied_sequence, true)) |_| return else |err| {
                if (attempt + 1 < shutdown_final_persist_max_attempts and isRecoverablePersistError(err)) {
                    _ = catch_up_policy.recordRecoverableRetry(&self.recoverable_retry_counters, self.backlog.resource_manager, &persist_backoff, err);
                    continue;
                }
                std.log.warn("derived worker final applied-sequence persist failed worker={s}: {s}", .{ worker.name, @errorName(err) });
                return;
            }
        }
    }

    pub fn beginShutdown(self: *DerivedRuntime) void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        self.shutdown = true;
        for (self.workers.items) |worker| worker.stop = true;
        self.signalWorkers(io);
        self.mutex.unlock(io);
    }

    pub fn hasWorkers(self: *DerivedRuntime) bool {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.workers.items.len > 0;
    }

    pub fn failIfUnhealthy(self: *DerivedRuntime) !void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.last_error_name != null) return RuntimeError.AsyncWorkerFailed;
        for (self.workers.items) |worker| if (worker.last_error_name != null) return RuntimeError.AsyncWorkerFailed;
    }

    pub fn addWorker(self: *DerivedRuntime, name: []const u8, kind: index_manager_mod.ManagedIndexRef, applied_sequence: u64) !void {
        const io = self.ioContext();

        const worker = try self.alloc.create(Worker);
        errdefer self.alloc.destroy(worker);
        worker.* = .{
            .runtime = self,
            .name = try self.alloc.dupe(u8, name),
            .kind = .{
                .name = undefined,
                .kind = kind.kind,
                .estimated_dense_vector_bytes = kind.estimated_dense_vector_bytes,
                .dense_replay_working_set_factor = kind.dense_replay_working_set_factor,
            },
            .applied_sequence = applied_sequence,
            .persisted_sequence = applied_sequence,
            .target_sequence = applied_sequence,
        };
        errdefer self.alloc.free(worker.name);
        worker.kind.name = worker.name;

        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        // Publish only a fully registered worker. On registration failure
        // no visibility waiter can have borrowed its name or cursor.
        try self.workers.ensureUnusedCapacity(self.alloc, 1);
        worker.target_sequence = @max(worker.target_sequence, self.last_notified_sequence);
        if (self.scheduler == null) {
            self.scheduler = try Scheduler.create(self.alloc, io, 8);
            self.owns_scheduler = true;
        }
        worker.future = try self.scheduler.?.registerClass(.derived, worker, workerStep);
        self.workers.appendAssumeCapacity(worker);
        self.roster_revision +%= 1;
    }

    /// Keep the worker in the retention set while its scheduler callback drains.
    /// Dispatch admission and pause share the runtime mutex; after the drain
    /// only this structural owner may touch the worker's retained session.
    pub fn pauseWorker(self: *DerivedRuntime, name: []const u8) !bool {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        const worker = for (self.workers.items) |candidate| {
            if (std.mem.eql(u8, candidate.name, name)) break candidate;
        } else {
            self.mutex.unlock(io);
            return false;
        };
        if (worker.paused) {
            self.mutex.unlock(io);
            return error.DerivedWorkerAlreadyPaused;
        }
        worker.paused = true;
        self.roster_revision +%= 1;
        while (worker.dispatch_active or worker.visibility_flush_active)
            self.cond.waitUncancelable(io, &self.mutex);
        const close_failed = worker.catch_up_close_failed;
        self.mutex.unlock(io);
        errdefer self.resumeWorker(name, null);
        if (close_failed) return RuntimeError.AsyncWorkerFailed;
        // Structural callers drain cleanup without occupying a shared scheduler
        // slot. Keep this paused worker in the retention set until completion.
        while (true) {
            self.mutex.lockUncancelable(io);
            const stopping = self.shutdown or worker.stop;
            const pending = self.computeMinPersistedLocked() > self.last_truncated_sequence;
            // A structural owner cannot park here indefinitely while holding
            // the catalog. Count failures by other dispatchers too, since
            // they may win every retry claim. Leave the backlog and healthy
            // registration intact so cleanup can recover after the rollback.
            const exhausted = if (self.truncate_retry_backoff.exhausted()) self.truncate_retry_error else null;
            const delay = self.truncate_retry_not_before_ns -| platform_time.awakeNs(io);
            self.mutex.unlock(io);
            if (stopping) return error.WorkerStopping;
            if (!pending) break;
            if (exhausted) |err| return err;
            if (delay > 0) {
                io.sleep(Io.Duration.fromNanoseconds(@intCast(delay)), .awake) catch {};
            } else {
                attemptPendingTruncate(self, io) catch |err| {
                    self.recordError(io, worker, "pause_truncate", err);
                    return err;
                };
                io.sleep(.fromMilliseconds(1), .awake) catch {};
            }
        }
        _ = closeWorkerCatchUpState(self, worker, null, true) catch |err| {
            self.recordError(io, worker, "pause_close_session", err);
            return err;
        };
        return true;
    }

    pub fn pausedWorkerCovers(self: *DerivedRuntime, name: []const u8, sequence: u64) bool {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.shutdown or self.last_error_name != null) return false;
        for (self.workers.items) |worker| {
            if (!std.mem.eql(u8, worker.name, name)) continue;
            return worker.paused and !worker.stop and worker.last_error_name == null and
                !worker.dispatch_active and !worker.visibility_flush_active and
                worker.applied_sequence >= sequence and worker.persisted_sequence >= sequence;
        }
        return false;
    }

    pub fn resumeWorker(self: *DerivedRuntime, name: []const u8, replacement: ?runtime_types.WorkerActivation) void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (self.workers.items) |worker| {
            if (!std.mem.eql(u8, worker.name, name)) continue;
            if (replacement) |generation| {
                // The old cursor and session were drained before the swap.
                // The scheduler's pointer remains valid and notifications
                // arriving while paused still bound the new replay target.
                std.debug.assert(worker.paused and !worker.dispatch_active and !worker.visibility_flush_active);
                std.debug.assert(!worker.catch_up_open and worker.replay_cursor == null);
                setCapacityBlocked(worker, false);
                const successor: Worker = .{
                    .runtime = self,
                    .name = worker.name,
                    .kind = worker.kind,
                    .future = worker.future,
                    .stop = worker.stop,
                    .applied_sequence = generation.sequence,
                    .persisted_sequence = if (generation.checkpoint_saved) generation.sequence else 0,
                    .target_sequence = @max(worker.target_sequence, generation.sequence),
                };
                // A parked scheduler callback may read runtime before
                // taking this mutex, even with dispatch_active clear.
                // Never overwrite the registration to reset a generation.
                inline for (comptime std.meta.fieldNames(Worker)) |field| {
                    if (comptime (std.mem.eql(u8, field, "runtime") or
                        std.mem.eql(u8, field, "name") or
                        std.mem.eql(u8, field, "kind") or
                        std.mem.eql(u8, field, "future") or
                        std.mem.eql(u8, field, "stop"))) continue;
                    @field(worker, field) = @field(successor, field);
                }
            }
            worker.paused = false;
            self.roster_revision +%= 1;
            // Wake the original scheduler registration; no restart allocation.
            if (self.scheduler) |scheduler| scheduler.wake(worker);
            self.cond.broadcast(io);
            return;
        }
    }

    pub fn removeWorker(self: *DerivedRuntime, name: []const u8) void {
        const io = self.ioContext();

        self.mutex.lockUncancelable(io);
        const idx = for (self.workers.items, 0..) |worker, i| {
            if (std.mem.eql(u8, worker.name, name)) break i;
        } else {
            self.mutex.unlock(io);
            return;
        };
        const worker = self.workers.items[idx];
        worker.stop = true;
        self.roster_revision +%= 1;
        // A named flush must finish while this registration still owns
        // its name. Waiting releases the mutex, so re-find the slot.
        while (worker.visibility_flush_active) self.cond.waitUncancelable(io, &self.mutex);
        for (self.workers.items, 0..) |candidate, i| {
            if (candidate != worker) continue;
            _ = self.workers.orderedRemove(i);
            break;
        } else unreachable;
        self.roster_revision +%= 1;
        self.signalWorkers(io);
        self.mutex.unlock(io);

        if (worker.future) |*future| _ = future.await(io);
        _ = closeWorkerCatchUpState(self, worker, null, true) catch |err| {
            std.log.warn("derived worker final catch-up close failed worker={s}: {s}", .{ worker.name, @errorName(err) });
        };
        setCapacityBlocked(worker, false);
        self.alloc.free(worker.name);
        self.alloc.destroy(worker);
    }

    pub fn capacityBlocked(self: *DerivedRuntime, name: []const u8) bool {
        if (self.capacity_blocks.load(.acquire) == 0) return false;
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (self.workers.items) |worker| {
            if (std.mem.eql(u8, worker.name, name)) return worker.applied_sequence < worker.target_sequence and worker.capacity_state.load(.acquire) != .ready;
        }
        return false;
    }

    pub fn appliedSequence(self: *DerivedRuntime, name: []const u8) ?u64 {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (self.workers.items) |worker| {
            if (std.mem.eql(u8, worker.name, name)) return worker.applied_sequence;
        }
        return null;
    }

    /// WS4 phase 2 (inline publication with workers running): a publication
    /// that just durably installed its own effects for `name` at `sequence`
    /// in the primary write's own native transaction may fast-forward this
    /// worker's in-memory bookkeeping instead of letting it redundantly
    /// re-tokenize/re-apply a batch it would otherwise find in the journal.
    ///
    /// Safe only when the worker's own applied sequence is EXACTLY
    /// `sequence - 1`: this proves (monotonically -- `applied_sequence`
    /// only ever advances) that every earlier sequence affecting `name` has
    /// already been applied, so jumping straight to `sequence` cannot skip
    /// real work. If there is a gap (the worker is behind on some earlier
    /// sequence that was never inline-published), this call is a no-op and
    /// the worker's normal catch-up remains the only path -- it must still
    /// walk the gap for itself.
    ///
    /// Deliberately leaves `persisted_sequence` untouched: that field
    /// bounds journal retirement (`computeMinPersistedLocked`), and this
    /// publication's progress record becomes durable through its own
    /// native-transaction write (`apply_state.contributeProgressTxn`), not
    /// through this worker's `persist_fn`. Advancing `persisted_sequence`
    /// here without that flush actually having happened could let
    /// retirement race ahead of what this worker could recover after a
    /// crash. The ordinary idle-persist path (`workerMain`) still notices
    /// `applied_sequence > persisted_sequence` and flushes it later via
    /// `.advance` (max) semantics, which never regresses.
    pub fn advanceAppliedSequenceIfContiguous(self: *DerivedRuntime, name: []const u8, sequence: u64) bool {
        if (sequence == 0) return false;
        return self.fastForwardAppliedSequence(name, sequence - 1, sequence);
    }

    /// `Executor.fastForwardAppliedSequence`.
    pub fn fastForwardAppliedSequence(self: *DerivedRuntime, name: []const u8, expected: u64, sequence: u64) bool {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (self.workers.items) |worker| {
            if (!std.mem.eql(u8, worker.name, name)) continue;
            if (worker.applied_sequence != expected or sequence < expected) return false;
            worker.applied_sequence = sequence;
            worker.target_sequence = @max(worker.target_sequence, sequence);
            return true;
        }
        return false;
    }

    pub fn adoptDurableProgress(self: *DerivedRuntime, name: []const u8, sequence: u64) bool {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        for (self.workers.items) |worker| {
            if (!std.mem.eql(u8, worker.name, name)) continue;
            if (worker.dispatch_active or worker.catch_up_open or worker.paused)
                return worker.applied_sequence >= sequence;
            worker.applied_sequence = @max(worker.applied_sequence, sequence);
            worker.persisted_sequence = @max(worker.persisted_sequence, sequence);
            worker.target_sequence = @max(worker.target_sequence, sequence);
            return true;
        }
        return false;
    }

    pub fn snapshotStats(self: *DerivedRuntime) types.DerivedWorkerStats {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        var stats = types.DerivedWorkerStats{
            .workers = @intCast(self.workers.items.len),
        };
        for (self.workers.items) |worker| {
            if (worker.last_error_name != null) stats.failed_workers += 1;
            if (worker.dependency_wait_epoch != null) stats.workers_waiting_for_replay_input += 1;
            const lag = worker.target_sequence -| worker.applied_sequence;
            if (lag > 0) stats.workers_with_replay_debt += 1;
            stats.max_replay_lag_sequences = @max(stats.max_replay_lag_sequences, lag);
        }
        const retries = self.recoverable_retry_counters.snapshot();
        stats.recoverable_retries = retries.total;
        stats.writer_locked_retries = retries.writer_locked;
        stats.resource_budget_retries = retries.resource_budget;
        stats.replay_document_not_visible_retries = retries.replay_document_not_visible;
        stats.artifact_repair_required_retries = retries.artifact_repair_required;
        stats.not_found_retries = retries.not_found;
        return stats;
    }

    /// Visibility requests only advance targets; they do not certify that a
    /// previously missing source has changed. Commit and repair notifications
    /// explicitly invalidate dependency waits, including same-sequence repairs.
    pub fn requestSequence(self: *DerivedRuntime, sequence: u64) void {
        self.updateTargets(sequence, null, false);
    }
    pub fn requestIndexes(self: *DerivedRuntime, sequence: u64, names: []const []const u8) void {
        if (names.len == 0) return;
        self.updateTargets(sequence, names, false);
    }
    pub fn notifySequence(self: *DerivedRuntime, sequence: u64) void {
        self.updateTargets(sequence, null, true);
    }
    pub fn notifyIndexes(self: *DerivedRuntime, sequence: u64, names: []const []const u8) void {
        if (names.len == 0) return;
        self.updateTargets(sequence, names, true);
    }
    fn updateTargets(self: *DerivedRuntime, sequence: u64, names: ?[]const []const u8, input_changed: bool) void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (names == null) self.last_notified_sequence = @max(self.last_notified_sequence, sequence);
        var changed = false;
        for (self.workers.items) |worker| {
            if (names) |selected| if (!indexNameInList(worker.name, selected)) continue;
            if (input_changed or sequence > worker.target_sequence) {
                worker.notification_epoch +%= 1;
                changed = true;
            }
            worker.target_sequence = @max(worker.target_sequence, sequence);
        }
        if (changed) self.signalWorkers(io);
    }

    pub fn notifyExceptKind(self: *DerivedRuntime, sequence: u64, excluded_kind: types.IndexKind) void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);

        self.last_notified_sequence = @max(self.last_notified_sequence, sequence);
        var changed = false;
        for (self.workers.items) |worker| {
            if (worker.kind.kind == excluded_kind) continue;
            worker.notification_epoch +%= 1;
            changed = true;
            const next = @max(worker.target_sequence, sequence);
            worker.target_sequence = next;
        }
        if (changed) self.signalWorkers(io);
    }

    pub fn forceSequence(self: *DerivedRuntime, sequence: u64) void {
        self.signalUrgency(sequence, .visibility);
    }

    pub fn prioritizeBacklog(self: *DerivedRuntime, sequence: u64) void {
        self.signalUrgency(sequence, .pressure);
    }

    fn signalUrgency(self: *DerivedRuntime, sequence: u64, reason: enum { visibility, pressure }) void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);

        self.last_notified_sequence = @max(self.last_notified_sequence, sequence);
        switch (reason) {
            .visibility => self.force_catch_up_sequence = @max(self.force_catch_up_sequence, sequence),
            .pressure => self.backlog_pressure_sequence = @max(self.backlog_pressure_sequence, sequence),
        }
        var changed = false;
        for (self.workers.items) |worker| {
            worker.notification_epoch +%= 1;
            changed = true;
            const next = @max(worker.target_sequence, sequence);
            worker.target_sequence = next;
        }
        if (changed) self.signalWorkers(io);
    }

    pub fn trackBacklogBytes(self: *DerivedRuntime, sequence: u64, bytes: u64) !void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return try self.backlog.track(self.alloc, sequence, bytes);
    }

    pub fn admitBacklogBytes(self: *DerivedRuntime, bytes: u64) !backlog_tracker_mod.Tracker.Admission {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return try self.backlog.admit(self.alloc, bytes);
    }

    pub fn commitBacklogAdmission(
        self: *DerivedRuntime,
        sequence: u64,
        admission: *backlog_tracker_mod.Tracker.Admission,
    ) void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.backlog.commitAdmission(sequence, admission);
    }

    pub fn backlogThrottleTargetSequence(self: *DerivedRuntime) ?u64 {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.backlog.throttleTargetSequence();
    }

    pub fn releaseBacklogThrough(self: *DerivedRuntime, sequence: u64) void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        self.backlog.releaseThrough(sequence);
    }

    pub fn waitForAll(self: *DerivedRuntime, sequence: u64) !void {
        return try self.waitForAllWithVisibilityWait(sequence, .{});
    }

    /// Returns with the mutex held on every path, including allocator and
    /// callback failures. Durable workers still constrain journal cleanup.
    fn persistDirtyLocked(self: *DerivedRuntime, io: Io, selection: ?[]const []const u8) !bool {
        const roster = self.roster_revision;
        var leased: std.MultiArrayList(struct {
            worker: *Worker,
            snapshot: runtime_types.PersistSnapshotArg,
        }) = .empty;
        defer leased.deinit(self.alloc);
        for (self.workers.items) |worker| {
            if (worker.applied_sequence <= worker.persisted_sequence) continue;
            if (selection) |names| if (!indexNameInList(worker.name, names)) continue;
            std.debug.assert(!worker.visibility_flush_active and !worker.paused and !worker.stop);
            try leased.append(self.alloc, .{
                .worker = worker,
                .snapshot = .{ .index_name = worker.name, .sequence = worker.applied_sequence },
            });
        }
        if (leased.len == 0) return true;

        // One caller owns each selected dirty worker until publication
        // resolves. Disjoint barriers and replay remain independently
        // runnable. Names remain borrowed through the callback only.
        const workers = leased.items(.worker);
        const snapshots = leased.items(.snapshot);
        for (workers) |worker| worker.visibility_flush_active = true;
        defer {
            for (workers) |worker| worker.visibility_flush_active = false;
            self.cond.broadcast(io);
        }
        if (self.persist_batch_fn) |batch| {
            self.mutex.unlock(io);
            const persisted = flush: {
                defer self.mutex.lockUncancelable(io);
                break :flush try batch(self.ctx, snapshots, true);
            };
            if (!persisted) return false;
        }

        // Credit only this registration and the value we submitted.
        // Replay can advance and unrelated workers can change meanwhile.
        var complete = true;
        for (workers, snapshots) |worker, snapshot| {
            const persisted = if (self.persist_batch_fn == null) flush: {
                self.mutex.unlock(io);
                defer self.mutex.lockUncancelable(io);
                break :flush try self.persist_fn(self.ctx, snapshot.index_name, snapshot.sequence, true);
            } else true;
            if (persisted) {
                worker.persisted_sequence = @max(worker.persisted_sequence, snapshot.sequence);
            } else complete = false;
        }
        return complete and self.roster_revision == roster;
    }

    pub fn waitForAllWithVisibilityWait(
        self: *DerivedRuntime,
        sequence: u64,
        wait: runtime_types.VisibilityWait,
    ) !void {
        return self.waitForVisibility(sequence, null, wait);
    }

    pub fn waitForIndexes(self: *DerivedRuntime, sequence: u64, index_names: []const []const u8) !void {
        return try self.waitForIndexesWithVisibilityWait(sequence, index_names, .{});
    }

    pub fn waitForIndexesWithVisibilityWait(
        self: *DerivedRuntime,
        sequence: u64,
        index_names: []const []const u8,
        wait: runtime_types.VisibilityWait,
    ) !void {
        if (index_names.len == 0) return;
        return self.waitForVisibility(sequence, index_names, wait);
    }

    fn waitForVisibility(
        self: *DerivedRuntime,
        sequence: u64,
        selection: ?[]const []const u8,
        wait: runtime_types.VisibilityWait,
    ) !void {
        const io = self.ioContext();
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (self.shutdown) return error.WorkerStopping;
        self.visibility_waiters += 1;
        defer {
            self.visibility_waiters -= 1;
            if (self.shutdown and self.visibility_waiters == 0) self.cond.broadcast(io);
        }
        if (selection == null) self.force_catch_up_sequence = @max(self.force_catch_up_sequence, sequence);
        var requested: ?u64 = null;
        while (true) {
            if (self.shutdown) return error.WorkerStopping;
            const roster = self.roster_revision;
            if (requested != roster) {
                var changed = false;
                for (self.workers.items) |worker| {
                    if (selection) |names| if (!indexNameInList(worker.name, names)) continue;
                    if (sequence <= worker.target_sequence) continue;
                    worker.notification_epoch +%= 1;
                    worker.target_sequence = sequence;
                    changed = true;
                }
                if (changed or selection == null) self.signalWorkers(io);
                requested = roster;
            }
            if (self.last_error_name != null) return RuntimeError.AsyncWorkerFailed;

            var all_applied = true;
            for (self.workers.items) |worker| {
                if (selection) |names| if (!indexNameInList(worker.name, names)) continue;
                if (worker.last_error_name != null) return RuntimeError.AsyncWorkerFailed;
                if (worker.applied_sequence < sequence and worker.capacity_state.load(.acquire) == .stalled)
                    return error.CapacityUnavailable;
                if (worker.catch_up_open) {
                    worker.catch_up_close_requested = true;
                }
                if (worker.paused or worker.stop or worker.visibility_flush_active or worker.applied_sequence < sequence or worker.catch_up_active or worker.catch_up_open or worker.catch_up_close_active or worker.catch_up_close_failed) {
                    all_applied = false;
                }
            }
            if (all_applied and self.truncates_in_flight == 0) {
                try wait.check();
                if (!try self.persistDirtyLocked(io, selection)) {
                    self.mutex.unlock(io);
                    io.sleep(Io.Duration.zero, .awake) catch {};
                    self.mutex.lockUncancelable(io);
                    try wait.check();
                    continue;
                }
                if (self.shutdown) return error.WorkerStopping;
                try wait.check();
                if (self.truncates_in_flight != 0) {
                    self.mutex.unlock(io);
                    io.sleep(Io.Duration.fromMilliseconds(1), .awake) catch {};
                    self.mutex.lockUncancelable(io);
                    try wait.check();
                    continue;
                }
                const truncate_sequence = truncate: {
                    const min_persisted = self.computeMinPersistedLocked();
                    if (min_persisted > self.last_claimed_truncate_sequence) {
                        self.last_claimed_truncate_sequence = min_persisted;
                        break :truncate min_persisted;
                    }
                    break :truncate 0;
                };
                if (truncate_sequence > 0) {
                    self.truncates_in_flight += 1;
                    self.mutex.unlock(io);
                    truncateWithVisibilityWait(self, truncate_sequence, wait, io) catch |err| {
                        self.mutex.lockUncancelable(io);
                        self.truncates_in_flight -= 1;
                        self.last_claimed_truncate_sequence = self.last_truncated_sequence;
                        self.signalWorkers(io);
                        return err;
                    };
                    self.mutex.lockUncancelable(io);
                    self.last_truncated_sequence = @max(self.last_truncated_sequence, truncate_sequence);
                    self.backlog.releaseThrough(truncate_sequence);
                    self.truncates_in_flight -= 1;
                    self.truncate_retry_not_before_ns = 0;
                    self.truncate_retry_backoff.reset();
                    self.truncate_retry_error = null;
                    self.cond.broadcast(io);
                    if (self.shutdown) return error.WorkerStopping;
                    try wait.check();
                    if (self.roster_revision != roster) continue;
                }
                return;
            }
            try wait.check();
            self.mutex.unlock(io);
            io.sleep(Io.Duration.fromNanoseconds(std.time.ns_per_ms), .awake) catch {};
            self.mutex.lockUncancelable(io);
        }
    }

    fn recordError(self: *DerivedRuntime, io: Io, worker: *Worker, stage: []const u8, err: anyerror) void {
        std.log.err("derived worker failed worker={s} stage={s}: {s}", .{ worker.name, stage, @errorName(err) });
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        // Attribute to the registration itself, never a name lookup that
        // could accidentally poison a newer incarnation with the same name.
        if (worker.last_error_name == null) worker.last_error_name = @errorName(err);
        self.signalWorkers(io);
    }

    fn computeMinPersistedLocked(self: *DerivedRuntime) u64 {
        if (self.workers.items.len == 0) return 0;
        var min_persisted: u64 = std.math.maxInt(u64);
        for (self.workers.items) |worker| {
            min_persisted = @min(min_persisted, worker.persisted_sequence);
        }
        return min_persisted;
    }
};

test "derived enrichment visibility guard observes cancellation and deadline" {
    var cancelled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(
        error.EnrichmentWaitCanceled,
        (runtime_types.VisibilityWait{ .cancellation = types.CancellationToken.fromAtomic(&cancelled) }).check(),
    );
    cancelled.store(false, .release);
    try std.testing.expectError(
        error.EnrichmentWaitTimeout,
        (runtime_types.VisibilityWait{ .deadline_ns = platform_time.monotonicNs() }).check(),
    );
    var clock = @import("antfly_platform").clock.ManualClock{};
    clock.setRealtimeNs(100);
    const wait = runtime_types.VisibilityWait{ .clock = clock.clock(), .deadline_ns = 200 };
    try wait.check();
    clock.setRealtimeNs(200);
    try std.testing.expectError(error.EnrichmentWaitTimeout, wait.check());
}

fn workerStep(worker: *Worker) ?u64 {
    const runtime = worker.runtime;
    const io = runtime.ioContext();
    runtime.mutex.lockUncancelable(io);
    if (worker.paused) {
        runtime.mutex.unlock(io);
        return null;
    }
    worker.dispatch_active = true;
    runtime.mutex.unlock(io);
    defer {
        runtime.mutex.lockUncancelable(io);
        worker.dispatch_active = false;
        runtime.cond.broadcast(io);
        runtime.mutex.unlock(io);
    }
    worker.next_delay_ms = 0;
    workerMain(worker);
    if (workerIsStopping(worker.runtime, worker, worker.runtime.ioContext())) return null;
    return worker.next_delay_ms;
}

fn workerMain(worker: *Worker) void {
    const runtime = worker.runtime;
    const io = runtime.ioContext();
    var close_success = true;
    defer if (!close_success or workerIsStopping(runtime, worker, io)) {
        _ = closeWorkerCatchUpState(runtime, worker, null, close_success) catch |err| {
            runtime.recordError(io, worker, "close_session", err);
        };
    };

    // One replay window per dispatch. Session state belongs to the worker
    // registration and survives yields; no physical thread is pinned at idle.
    for (0..1) |_| {
        runtime.mutex.lockUncancelable(io);
        if (worker.dependency_wait_epoch) |epoch| {
            if (epoch == worker.notification_epoch and !runtime.shutdown and !worker.stop and !worker.paused) {
                worker.next_delay_ms = null;
                runtime.mutex.unlock(io);
                return;
            }
            worker.dependency_wait_epoch = null;
        }
        worker.dispatch_notification_epoch = worker.notification_epoch;
        const retry_remaining = if (worker.retry_not_before_ns == 0) 0 else worker.retry_not_before_ns -| platform_time.awakeNs(io);
        if (!runtime.shutdown and !worker.stop and !worker.paused and runtime.last_error_name == null and worker.last_error_name == null and retry_remaining > 0) {
            // Foreground notifications may wake a delayed registration. Preserve
            // its retry deadline instead of letting hot writers defeat backoff.
            worker.next_delay_ms = @max(1, (retry_remaining +| (std.time.ns_per_ms - 1)) / std.time.ns_per_ms);
            runtime.mutex.unlock(io);
            return;
        }
        if (!runtime.shutdown and !worker.stop and !worker.paused and runtime.last_error_name == null and worker.last_error_name == null and worker.target_sequence <= worker.applied_sequence) {
            if (worker.applied_sequence > worker.persisted_sequence or
                (runtime.truncates_in_flight == 0 and runtime.computeMinPersistedLocked() > runtime.last_claimed_truncate_sequence))
            {
                const sequence = worker.applied_sequence;
                const needs_persistence = sequence > worker.persisted_sequence;
                const cleanup_delay = runtime.truncate_retry_not_before_ns -| platform_time.awakeNs(io);
                if (worker.applied_sequence <= worker.persisted_sequence and cleanup_delay > 0) {
                    worker.next_delay_ms = delayMilliseconds(cleanup_delay);
                    runtime.mutex.unlock(io);
                    return;
                }
                runtime.mutex.unlock(io);
                const persisted = (if (needs_persistence)
                    persistIdleAppliedSequence(runtime, worker, sequence, io)
                else
                    cleanupIdleAppliedSequence(runtime, io)) catch |err| {
                    if (err == error.WorkerStopping) return;
                    if (isRecoverablePersistError(err)) {
                        if (scheduleRecoverableCatchUpRetry(worker, err)) return;
                        runtime.recordError(io, worker, "idle_persist_exhausted", err);
                        return;
                    }
                    runtime.recordError(io, worker, "idle_persist", err);
                    return;
                };
                setCapacityBlocked(worker, false);
                worker.recoverable_retry_backoff.reset();
                worker.retry_not_before_ns = 0;
                runtime.mutex.lockUncancelable(io);
                const remaining = runtime.truncate_retry_not_before_ns -| platform_time.awakeNs(io);
                runtime.mutex.unlock(io);
                worker.next_delay_ms = if (remaining > 0) delayMilliseconds(remaining) else if (persisted) 0 else 50;
                return;
            }
            if (!worker.catch_up_open) {
                runtime.mutex.unlock(io);
                worker.next_delay_ms = null;
                return;
            }
            const close_requested = worker.catch_up_close_requested;
            runtime.mutex.unlock(io);
            const timestamp = platform_time.monotonicNs();
            if (worker.idle_since_ns == null) worker.idle_since_ns = timestamp;
            const policy = catch_up_policy.forIndex(worker.kind, runtime.backlog.resource_manager);
            const idle_ns = catch_up_policy.sessionIdleMaxWaitNs(policy, worker.last_replay_tail_records);
            const remaining = idle_ns -| (timestamp -| worker.idle_since_ns.?);
            if (!close_requested and remaining > 0) {
                worker.next_delay_ms = @max(1, remaining / std.time.ns_per_ms);
                return;
            }
            _ = closeWorkerCatchUpState(runtime, worker, null, true) catch |err| {
                close_success = false;
                runtime.recordError(io, worker, "idle_close", err);
                return;
            };
            worker.idle_since_ns = null;
            worker.next_delay_ms = null;
            return;
        }
        if (runtime.shutdown or worker.stop or worker.paused or runtime.last_error_name != null or worker.last_error_name != null) {
            runtime.mutex.unlock(io);
            return;
        }
        const from_sequence = worker.applied_sequence;
        worker.idle_since_ns = null;
        const target_sequence = worker.target_sequence;
        const replay_tail_records = target_sequence -| from_sequence;
        if (replay_tail_records > 0) worker.last_replay_tail_records = replay_tail_records;
        worker.catch_up_active = true;
        runtime.mutex.unlock(io);

        // Do not pin the primary replay generation until the coalescing wait
        // has collected its batch. Otherwise a stable cursor can only observe
        // the pre-wait tail and every newly arrived record forces another
        // publication cycle.
        waitForReplayWindow(runtime, worker, from_sequence, io);
        const window = prepareWorkerReplayWindow(runtime, worker) catch |err| {
            runtime.mutex.lockUncancelable(io);
            worker.catch_up_active = false;
            runtime.cond.broadcast(io);
            runtime.mutex.unlock(io);
            if (workerIsStopping(runtime, worker, io)) return;
            if (isRecoverableCatchUpError(worker, err)) {
                if (scheduleRecoverableCatchUpRetry(worker, err)) {
                    _ = closeWorkerCatchUpState(runtime, worker, null, false) catch |close_err| {
                        close_success = false;
                        runtime.recordError(io, worker, "recoverable_begin_catch_up_close", close_err);
                        return;
                    };
                    continue;
                }
                close_success = false;
                runtime.recordError(io, worker, "begin_catch_up_session_exhausted", err);
                return;
            }
            close_success = false;
            runtime.recordError(io, worker, "begin_catch_up_session", err);
            return;
        };
        const pace_start = if (interactiveReplay(runtime, worker, window)) platform_time.monotonicNs() else null;
        var stats = catchUpWorker(runtime, worker, window) catch |err| {
            if (err == error.WorkerStopping) close_success = false;
            runtime.mutex.lockUncancelable(io);
            worker.catch_up_active = false;
            runtime.cond.broadcast(io);
            runtime.mutex.unlock(io);
            if (workerIsStopping(runtime, worker, io)) return;
            if (isRecoverableCatchUpError(worker, err)) {
                if (scheduleRecoverableCatchUpRetry(worker, err)) {
                    _ = closeWorkerCatchUpState(runtime, worker, null, false) catch |close_err| {
                        close_success = false;
                        runtime.recordError(io, worker, "recoverable_catch_up_close", close_err);
                        return;
                    };
                    continue;
                }
                close_success = false;
                runtime.recordError(io, worker, "catch_up_exhausted", err);
                return;
            }
            close_success = false;
            runtime.recordError(io, worker, "catch_up", err);
            return;
        };
        if (stats.last_sequence == 0 and window.target > window.applied) {
            if (worker.replay_cursor != null) {
                if (worker.replay_cursor.?.canFollowTail()) {
                    const target_visible = runtime.replay_source.isSequenceVisible(window.target) catch |err| {
                        runtime.mutex.lockUncancelable(io);
                        worker.catch_up_active = false;
                        runtime.cond.broadcast(io);
                        runtime.mutex.unlock(io);
                        close_success = false;
                        if (workerIsStopping(runtime, worker, io)) return;
                        if (scheduleCoverageReadRetry(worker, err)) return;
                        runtime.recordError(io, worker, "target_visibility", err);
                        return;
                    };
                    if (!target_visible) {
                        runtime.mutex.lockUncancelable(io);
                        worker.catch_up_active = false;
                        runtime.cond.broadcast(io);
                        runtime.mutex.unlock(io);
                        io.sleep(Io.Duration.zero, .awake) catch {};
                        continue;
                    }
                }
                closeWorkerReplayCursor(runtime, worker);
                ensureWorkerCatchUpState(runtime, worker, window.applied) catch |err| {
                    runtime.mutex.lockUncancelable(io);
                    worker.catch_up_active = false;
                    runtime.cond.broadcast(io);
                    runtime.mutex.unlock(io);
                    if (workerIsStopping(runtime, worker, io)) return;
                    if (isRecoverableCatchUpError(worker, err)) {
                        if (scheduleRecoverableCatchUpRetry(worker, err)) {
                            _ = closeWorkerCatchUpState(runtime, worker, null, false) catch |close_err| {
                                close_success = false;
                                runtime.recordError(io, worker, "recoverable_refresh_replay_cursor_close", close_err);
                                return;
                            };
                            continue;
                        }
                        close_success = false;
                        runtime.recordError(io, worker, "refresh_replay_cursor_exhausted", err);
                        return;
                    }
                    close_success = false;
                    runtime.recordError(io, worker, "refresh_replay_cursor", err);
                    return;
                };
                stats = catchUpWorker(runtime, worker, window) catch |err| {
                    if (err == error.WorkerStopping) close_success = false;
                    runtime.mutex.lockUncancelable(io);
                    worker.catch_up_active = false;
                    runtime.cond.broadcast(io);
                    runtime.mutex.unlock(io);
                    if (workerIsStopping(runtime, worker, io)) return;
                    if (isRecoverableCatchUpError(worker, err)) {
                        if (scheduleRecoverableCatchUpRetry(worker, err)) {
                            _ = closeWorkerCatchUpState(runtime, worker, null, false) catch |close_err| {
                                close_success = false;
                                runtime.recordError(io, worker, "recoverable_refreshed_catch_up_close", close_err);
                                return;
                            };
                            continue;
                        }
                        close_success = false;
                        runtime.recordError(io, worker, "catch_up_refreshed_exhausted", err);
                        return;
                    }
                    close_success = false;
                    runtime.recordError(io, worker, "catch_up_refreshed", err);
                    return;
                };
            }
        }
        runtime.mutex.lockUncancelable(io);
        worker.catch_up_active = false;
        runtime.cond.broadcast(io);
        runtime.mutex.unlock(io);
        if (stats.last_sequence == 0 and worker.replay_cursor != null and !worker.replay_cursor.?.canFollowTail()) {
            closeWorkerReplayCursor(runtime, worker);
        }

        const target_advance_allowed = if (stats.shouldTryTargetAdvance(window.applied, window.target))
            canAdvanceToTarget(runtime, worker, window.applied, window.target, stats.targetAdvanceFromSequence(window.applied, window.target)) catch |err| {
                close_success = false;
                if (workerIsStopping(runtime, worker, io)) return;
                if (scheduleCoverageReadRetry(worker, err)) return;
                runtime.recordError(io, worker, "target_advance", err);
                return;
            }
        else
            false;
        const caught_up_sequence = if (stats.appliedSequenceAdvance(window.applied)) |sequence|
            sequence
        else if (target_advance_allowed)
            window.target
        else
            window.applied;
        if (caught_up_sequence == window.applied and stats.shouldTryTargetAdvance(window.applied, window.target)) {
            _ = closeWorkerCatchUpState(runtime, worker, null, false) catch |err| {
                close_success = false;
                runtime.recordError(io, worker, "coverage_gap_close", err);
                return;
            };
            io.sleep(Io.Duration.fromNanoseconds(50 * std.time.ns_per_ms), .awake) catch {};
            continue;
        }

        var persisted = false;
        if (caught_up_sequence > window.applied) {
            const finish_result = closeWorkerCatchUpState(runtime, worker, caught_up_sequence, true) catch |err| {
                if (isRecoverablePublishError(worker, err)) {
                    if (scheduleRecoverableCatchUpRetry(worker, err)) continue;
                    close_success = false;
                    runtime.recordError(io, worker, "publish_catch_up_exhausted", err);
                    return;
                }
                close_success = false;
                runtime.recordError(io, worker, "publish_catch_up", err);
                return;
            };
            persisted = finish_result.applied_sequence_persisted;
        }

        if (caught_up_sequence > window.applied and !persisted) {
            persisted = runtime.persist_fn(runtime.ctx, worker.name, caught_up_sequence, forcePersistAppliedSequence(worker)) catch |err| {
                if (isRecoverablePersistError(err)) {
                    if (scheduleRecoverableCatchUpRetry(worker, err)) continue;
                    runtime.recordError(io, worker, "persist_exhausted", err);
                    return;
                }
                runtime.recordError(io, worker, "persist", err);
                return;
            };
        }

        // Count successful durable publications, distinct from collection
        // attempts that can still be rolled back or retried.
        if (window.separate_records and persisted and caught_up_sequence > window.applied and stats.applied_entries != 0) {
            index_manager_mod.IndexManager.logDenseBenchmark("dense replay records persisted records={} items={} forced={} checkpoint_yield={}", .{
                stats.applied_entries, stats.applied_items, window.forced, stats.checkpoint_yield,
            });
        }

        var truncate_sequence: u64 = 0;
        runtime.mutex.lockUncancelable(io);
        const applied_sequence_advanced = caught_up_sequence > worker.applied_sequence;
        if (applied_sequence_advanced) {
            worker.applied_sequence = caught_up_sequence;
            // Use the current target under the runtime lock. A new write
            // during publication may have overtaken the dispatched window.
            if (worker.kind.kind == .dense_vector) {
                if (runtime.backlog.resource_manager) |manager|
                    manager.noteDenseReplayAdvance(caught_up_sequence, worker.target_sequence);
            }
        }
        if (persisted and caught_up_sequence > worker.persisted_sequence) {
            worker.persisted_sequence = caught_up_sequence;
        }
        if (runtime.truncates_in_flight == 0 and platform_time.awakeNs(io) >= runtime.truncate_retry_not_before_ns and worker.persisted_sequence > runtime.last_claimed_truncate_sequence) {
            const min_persisted = runtime.computeMinPersistedLocked();
            if (min_persisted > runtime.last_claimed_truncate_sequence) {
                runtime.last_claimed_truncate_sequence = min_persisted;
                truncate_sequence = min_persisted;
            }
        }
        if (truncate_sequence > 0) {
            runtime.truncates_in_flight += 1;
        } else {
            runtime.cond.broadcast(io);
        }
        runtime.mutex.unlock(io);
        if (applied_sequence_advanced) if (runtime.applied_sequence_advanced_fn) |callback| {
            callback(runtime.ctx, worker.name, caught_up_sequence);
        };

        if (shouldRefreshReplayCursor(worker, caught_up_sequence)) {
            closeWorkerReplayCursor(runtime, worker);
        }

        if (truncate_sequence > 0) {
            completeWorkerTruncateAttempt(runtime, truncate_sequence, io) catch |err| {
                runtime.recordError(io, worker, "truncate", err);
                return;
            };
        }
        setCapacityBlocked(worker, false);
        worker.recoverable_retry_backoff.reset();
        worker.checkpoint_wait_backoff.reset();
        worker.retry_not_before_ns = 0;
        if (pace_start) |start| {
            if (applied_sequence_advanced and interactiveReplay(runtime, worker, window)) {
                // Return the scheduler slot after publication. Notifications
                // remain able to expedite a newly requested forced barrier.
                runtime.mutex.lockUncancelable(io);
                defer runtime.mutex.unlock(io);
                worker.next_delay_ms = @import("replay_quantum.zig").delayMs(platform_time.monotonicNs() -| start, true, @max(runtime.force_catch_up_sequence, runtime.backlog_pressure_sequence) > worker.applied_sequence, worker.target_sequence > worker.applied_sequence and worker.notification_epoch == worker.dispatch_notification_epoch);
            }
        }
    }
}

fn cleanupIdleAppliedSequence(runtime: *DerivedRuntime, io: Io) !bool {
    try attemptPendingTruncate(runtime, io);
    return true;
}

fn persistIdleAppliedSequence(runtime: *DerivedRuntime, worker: *Worker, sequence: u64, io: Io) !bool {
    const persisted = try runtime.persist_fn(runtime.ctx, worker.name, sequence, false);
    runtime.mutex.lockUncancelable(io);
    if (persisted and sequence > worker.persisted_sequence) {
        worker.persisted_sequence = sequence;
    }
    const truncate_sequence = claimPendingTruncateLocked(runtime);
    if (truncate_sequence == 0) runtime.cond.broadcast(io);
    runtime.mutex.unlock(io);
    if (truncate_sequence != 0) try completeWorkerTruncateAttempt(runtime, truncate_sequence, io);
    return persisted;
}

/// Caller holds the runtime mutex. Durable publication and cleanup admission
/// use the same critical section without an additional lock per idle dispatch.
fn claimPendingTruncateLocked(runtime: *DerivedRuntime) u64 {
    if (runtime.truncates_in_flight != 0 or platform_time.awakeNs(runtime.ioContext()) < runtime.truncate_retry_not_before_ns) return 0;
    const minimum = runtime.computeMinPersistedLocked();
    if (minimum <= runtime.last_claimed_truncate_sequence) return 0;
    runtime.last_claimed_truncate_sequence = minimum;
    runtime.truncates_in_flight += 1;
    return minimum;
}

/// Cleanup does not need to re-persist an already durable worker watermark.
/// All callers share one exclusive claim and one contention backoff.
fn attemptPendingTruncate(runtime: *DerivedRuntime, io: Io) !void {
    runtime.mutex.lockUncancelable(io);
    const sequence = claimPendingTruncateLocked(runtime);
    if (sequence == 0) runtime.cond.broadcast(io);
    runtime.mutex.unlock(io);
    if (sequence != 0) try completeWorkerTruncateAttempt(runtime, sequence, io);
}

fn truncateWithVisibilityWait(runtime: *DerivedRuntime, sequence: u64, wait: runtime_types.VisibilityWait, io: Io) !void {
    while (true) {
        try wait.check();
        runtime.mutex.lockUncancelable(io);
        const remaining = runtime.truncate_retry_not_before_ns -| platform_time.awakeNs(io);
        const stopping = runtime.shutdown;
        runtime.mutex.unlock(io);
        if (stopping) return error.WorkerStopping;
        if (remaining != 0) {
            var sleep_ns = @min(remaining, 10 * std.time.ns_per_ms);
            if (wait.deadline_ns) |deadline| {
                const now = if (wait.clock) |clock| clock.nowRealtimeNs() else platform_time.monotonicNs();
                sleep_ns = @min(sleep_ns, deadline -| now);
            }
            io.sleep(Io.Duration.fromNanoseconds(@intCast(sleep_ns)), .awake) catch {};
            continue;
        }
        runtime.truncate_fn(runtime.ctx, sequence) catch |err| {
            if (!isRecoverablePersistError(err)) return err;
            runtime.mutex.lockUncancelable(io);
            runtime.truncate_retry_error = err;
            const delay = catch_up_policy.recordRecoverableRetry(&runtime.recoverable_retry_counters, runtime.backlog.resource_manager, &runtime.truncate_retry_backoff, err);
            // Never loop forever on a permanently (not just momentarily)
            // failing truncate_fn: this wait blocks a foreground caller's
            // own write ack (the sync_level contract a "retirement turn"
            // test exercises), so a bounded number of attempts already
            // gave a transient fault its chance (every retry re-enters the
            // write path, which transparently reconciles an ambiguous
            // publication outcome first) before this surfaces the error
            // instead of hanging the caller.
            if (runtime.truncate_retry_backoff.exhausted()) {
                runtime.mutex.unlock(io);
                return err;
            }
            runtime.truncate_retry_not_before_ns = platform_time.awakeNs(io) +| delay;
            runtime.mutex.unlock(io);
            continue;
        };
        return;
    }
}

fn delayMilliseconds(ns: u64) u64 {
    return @max(1, (ns +| (std.time.ns_per_ms - 1)) / std.time.ns_per_ms);
}

/// A scheduler dispatch attempts cleanup once. Credit and the completion
/// watermark remain unchanged on failure; another worker can retry the claim
/// only after the shared backoff expires. No sleep holds a derived-work slot.
fn completeWorkerTruncateAttempt(runtime: *DerivedRuntime, sequence: u64, io: Io) !void {
    runtime.truncate_fn(runtime.ctx, sequence) catch |err| {
        runtime.mutex.lockUncancelable(io);
        defer runtime.mutex.unlock(io);
        runtime.truncates_in_flight -= 1;
        runtime.last_claimed_truncate_sequence = runtime.last_truncated_sequence;
        if (isRecoverablePersistError(err)) {
            runtime.truncate_retry_error = err;
            const delay = catch_up_policy.recordRecoverableRetry(&runtime.recoverable_retry_counters, runtime.backlog.resource_manager, &runtime.truncate_retry_backoff, err);
            runtime.truncate_retry_not_before_ns = platform_time.awakeNs(io) +| delay;
            runtime.signalWorkers(io);
            runtime.cond.broadcast(io);
            return;
        }
        runtime.cond.broadcast(io);
        return err;
    };
    runtime.mutex.lockUncancelable(io);
    defer runtime.mutex.unlock(io);
    runtime.last_truncated_sequence = @max(runtime.last_truncated_sequence, sequence);
    runtime.backlog.releaseThrough(sequence);
    runtime.truncates_in_flight -= 1;
    runtime.truncate_retry_not_before_ns = 0;
    runtime.truncate_retry_backoff.reset();
    runtime.truncate_retry_error = null;
    runtime.cond.broadcast(io);
}

fn ensureWorkerCatchUpState(runtime: *DerivedRuntime, worker: *Worker, from_sequence: u64) !void {
    // Once the index has refused this window for checkpoint work, retry
    // admission before opening a cursor. A deferred worker would otherwise
    // collect and discard the same records on every timer tick. Resume
    // normal deferred collection after this window makes progress.
    if (worker.checkpoint_wait_backoff.failures != 0 or
        !catch_up_policy.deferSourceCapture(worker.kind, runtime.backlog.resource_manager))
        try ensureWorkerSourceCapture(runtime, worker);
    if (worker.replay_cursor == null) {
        worker.replay_cursor = try runtime.replay_source.openMatchingCursor(
            runtime.alloc,
            from_sequence,
            derived_worker.targetHintForManagedIndex(worker.kind),
        );
        worker.replay_cursor_open_sequence = from_sequence;
    }
}

fn ensureWorkerSourceCapture(runtime: *DerivedRuntime, worker: *Worker) !void {
    if (!worker.catch_up_open) {
        const io = runtime.ioContext();
        runtime.mutex.lockUncancelable(io);
        worker.catch_up_close_failed = false;
        runtime.mutex.unlock(io);
        worker.catch_up_token = if (runtime.begin_catch_up_fn) |begin_catch_up|
            try begin_catch_up(runtime.ctx, worker.kind)
        else
            .{};
        runtime.mutex.lockUncancelable(io);
        worker.catch_up_open = true;
        runtime.mutex.unlock(io);
    }
}

fn beginCollectedWindowCapture(ctx: *anyopaque, _: index_manager_mod.ManagedIndexRef) !void {
    const worker: *Worker = @ptrCast(@alignCast(ctx));
    // Called after collection and before any apply callback. Subsequent chunks
    // borrow this same token; no source record or coalesced transaction is split.
    try ensureWorkerSourceCapture(worker.runtime, worker);
}

fn closeWorkerReplayCursor(runtime: *DerivedRuntime, worker: *Worker) void {
    const io = runtime.ioContext();
    runtime.mutex.lockUncancelable(io);
    var replay_cursor = worker.replay_cursor;
    worker.replay_cursor = null;
    worker.replay_cursor_open_sequence = 0;
    runtime.mutex.unlock(io);

    if (replay_cursor) |*cursor| cursor.deinit(runtime.alloc);
}

fn closeWorkerCatchUpState(
    runtime: *DerivedRuntime,
    worker: *Worker,
    completed_sequence: ?u64,
    success: bool,
) !CatchUpFinishResult {
    const io = runtime.ioContext();
    runtime.mutex.lockUncancelable(io);
    const applied_sequence = completed_sequence orelse worker.applied_sequence;
    var replay_cursor = worker.replay_cursor;
    const catch_up_open = worker.catch_up_open;
    const token = worker.catch_up_token;
    worker.replay_cursor = null;
    worker.replay_cursor_open_sequence = 0;
    worker.catch_up_open = false;
    worker.catch_up_token = .{};
    worker.catch_up_close_requested = false;
    if (catch_up_open) {
        worker.catch_up_close_active = true;
        worker.catch_up_close_failed = false;
    }
    worker.last_replay_tail_records = 0;
    runtime.mutex.unlock(io);

    if (replay_cursor) |*cursor| cursor.deinit(runtime.alloc);
    if (!catch_up_open) return .{};

    var finish_result: CatchUpFinishResult = .{};
    if (runtime.finish_catch_up_fn) |finish_catch_up| {
        finish_result = finish_catch_up(runtime.ctx, worker.kind, token, applied_sequence, success) catch |err| {
            runtime.mutex.lockUncancelable(io);
            worker.catch_up_close_active = false;
            worker.catch_up_close_failed = true;
            runtime.cond.broadcast(io);
            runtime.mutex.unlock(io);
            return err;
        };
    }
    {
        runtime.mutex.lockUncancelable(io);
        worker.catch_up_close_active = false;
        worker.catch_up_close_failed = false;
        runtime.cond.broadcast(io);
        runtime.mutex.unlock(io);
    }
    if (worker.kind.kind == .dense_vector and @import("../../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_CAPTURE_STAGES"))
        std.log.info("dense replay capture finish token={} sequence={} success={} applied_sequence_persisted={}", .{
            token.value, applied_sequence, success, finish_result.applied_sequence_persisted,
        });
    return finish_result;
}

/// `persist_fn`/`truncate_fn` are themselves write/sync operations on the
/// same primary store a derived worker's own journal_apply retries already
/// treat `catch_up_policy.isTransientIoError` (OutcomeUnknown, InputOutput,
/// NoSpaceLeft, DiskQuota, OutcomeReconciliationRequired) as recoverable
/// for -- see that function's doc comment. Every call site below used to
/// check only `isRecoverableAdmissionError`, so a transient I/O fault that
/// landed on the *persist* or *truncate* step specifically (rather than the
/// apply step) fell through to `recordError`/a propagated error, which
/// latches `last_error_name` and permanently stops the worker: the backlog
/// it had just (successfully) applied in memory never gets durably
/// checkpointed, and no further retry ever runs even after the underlying
/// I/O recovers. That is exactly "derived catch_up failed ... err=
/// OutcomeUnknown" repeating for the same journal sequence until the worker
/// gives up: the apply step keeps retrying correctly, but the very next
/// persist of that same successful apply does not.
fn isRecoverablePersistError(err: anyerror) bool {
    return catch_up_policy.isRecoverableAdmissionError(err) or catch_up_policy.isTransientIoError(err);
}

fn isRecoverablePublishError(worker: *const Worker, err: anyerror) bool {
    if (catch_up_policy.isRecoverableAdmissionError(err)) return true;
    if (catch_up_policy.isTransientIoError(err)) return true;
    return switch (err) {
        // Structural reconciliation can retire the old HBC streaming session
        // after replay work completes but before this worker publishes it.
        // The applied checkpoint is advanced only after a successful close,
        // so reopening and replaying is idempotent and preserves visibility.
        error.NoActiveWriteSession => true,
        error.NotFound => catch_up_policy.forIndex(worker.kind, worker.runtime.backlog.resource_manager).not_found_is_recoverable,
        error.ReplayDocumentNotVisible,
        error.ArtifactRepairRequired,
        => true,
        else => false,
    };
}

fn isRecoverableCatchUpError(worker: *const Worker, err: anyerror) bool {
    if (catch_up_policy.isRecoverableAdmissionError(err)) return true;
    if (catch_up_policy.isTransientIoError(err)) return true;
    return switch (err) {
        error.ReplayDocumentNotVisible,
        error.PostingWalCaptureOwnershipConflict,
        error.ArtifactRepairRequired,
        => true,
        error.NotFound => catch_up_policy.forIndex(worker.kind, worker.runtime.backlog.resource_manager).not_found_is_recoverable,
        else => false,
    };
}

fn scheduleCoverageReadRetry(worker: *Worker, err: anyerror) bool {
    if (!catch_up_policy.isRecoverableCoverageReadError(err)) return false;
    return scheduleRecoverableCatchUpRetry(worker, err);
}

fn workerIsStopping(runtime: *DerivedRuntime, worker: *const Worker, io: Io) bool {
    runtime.mutex.lockUncancelable(io);
    defer runtime.mutex.unlock(io);
    return runtime.shutdown or worker.stop or worker.paused or runtime.last_error_name != null or worker.last_error_name != null;
}

/// Returns `true` once a retry has been scheduled (`worker.retry_not_before_ns`/
/// `worker.next_delay_ms` set; the caller must still back off and retry) or
/// `false` once this retry site's budget (`RecoverableRetryBackoff
/// .exhausted`) is used up -- the caller must then give up and surface
/// `err` (`DerivedRuntime.recordError`) instead of scheduling yet another
/// retry. Every attempt already made before exhaustion re-entered the
/// write path, which transparently reconciles an ambiguous publication
/// outcome before retrying (`NativeFile.reconcilePublicationUncertainty`,
/// reached through `beginTransaction`) -- so by the time the budget is
/// gone, a resolvable ambiguity already had every chance to resolve.
///
/// `worker.retry_not_before_ns` (and every other backoff-gating deadline in
/// this file: `runtime.truncate_retry_not_before_ns`) is always computed
/// from `platform_time.awakeNs(io)` -- the DB's own borrowed `Io`'s notion
/// of "now" -- never raw `platform_time.monotonicNs()`. The maintenance
/// scheduler that actually paces re-dispatch (`Scheduler.now()`,
/// maintenance_scheduler.zig) already keys off the same `Io.Clock.awake`;
/// mixing a real-OS-time delay into an Io-clock timestamp would defeat a
/// caller running this `Io` under accelerated or simulated time -- the gate
/// would keep reporting time remaining long after the scheduler's own
/// clock says the deadline passed, burning real wall-clock seconds a
/// virtual clock was supposed to let the caller skip.
fn scheduleRecoverableCatchUpRetry(worker: *Worker, err: anyerror) bool {
    // No storage was admitted. Surface sustained denial to synchronous
    // waiters without poisoning the replay group. The scheduler owns the
    // next bounded probe. Never reset or spend the I/O failure budget here.
    if (err == error.CapacityUnavailable) {
        const delay = catch_up_policy.recordRecoverableRetry(
            &worker.runtime.recoverable_retry_counters,
            worker.runtime.backlog.resource_manager,
            &worker.capacity_wait_backoff,
            err,
        );
        setCapacityBlocked(worker, true);
        worker.retry_not_before_ns = platform_time.awakeNs(worker.runtime.ioContext()) +| delay;
        worker.next_delay_ms = delayMilliseconds(delay);
        return true;
    }
    setCapacityBlocked(worker, false);
    // A live builder or the publication fence it needs can take
    // minutes on a capped device. Yield and recheck on each dispatch.
    // Neither spend nor replenish the failure budget for these waits.
    // Actual build and publication errors still use the policy below.
    if (worker.kind.kind == .dense_vector and
        (err == error.PostingCheckpointInFlight or err == error.PostingPublicationFenceBusy))
    {
        const wait_ns = worker.checkpoint_wait_backoff.nextDelayNs();
        worker.retry_not_before_ns = platform_time.awakeNs(worker.runtime.ioContext()) +| wait_ns;
        worker.next_delay_ms = delayMilliseconds(wait_ns);
        return true;
    }
    worker.checkpoint_wait_backoff.reset();
    const delay_ns = catch_up_policy.recordRecoverableRetry(
        &worker.runtime.recoverable_retry_counters,
        worker.runtime.backlog.resource_manager,
        &worker.recoverable_retry_backoff,
        err,
    );
    if (err == error.ReplayDocumentNotVisible) {
        // The unadvanced durable checkpoint is the repair debt. Retry after a
        // source/producer commit (including explicit same-sequence repair), or
        // once on reopen. Capture the pre-read epoch to avoid losing a commit
        // that races the failed replay read. Keep the retry deadline as well:
        // unrelated commits must not repeatedly decode this blocked window.
        // No event means no timer, even after the deadline has elapsed.
        const runtime = worker.runtime;
        const io = runtime.ioContext();
        runtime.mutex.lockUncancelable(io);
        defer runtime.mutex.unlock(io);
        worker.dependency_wait_epoch = worker.dispatch_notification_epoch;
        worker.retry_not_before_ns = platform_time.awakeNs(io) +| delay_ns;
        worker.next_delay_ms = if (worker.notification_epoch == worker.dispatch_notification_epoch) null else delayMilliseconds(delay_ns);
        return true;
    }
    if (worker.recoverable_retry_backoff.exhausted()) return false;
    if (worker.recoverable_retry_backoff.shouldLog()) std.log.warn(
        "derived worker retrying recoverable failure worker={s} error={s} failures={} retry_ms={}",
        .{ worker.name, @errorName(err), worker.recoverable_retry_backoff.failures, delay_ns / std.time.ns_per_ms },
    );
    worker.retry_not_before_ns = platform_time.awakeNs(worker.runtime.ioContext()) +| delay_ns;
    worker.next_delay_ms = @max(1, delay_ns / std.time.ns_per_ms);
    return true;
}

fn waitForReplayWindow(runtime: *DerivedRuntime, worker: *Worker, from_sequence: u64, io: Io) void {
    // The window already coalesced before the checkpoint refusal. Its
    // scheduled retry has also backed off. Recheck admission promptly,
    // even when new records keep arriving throughout the wait.
    if (worker.checkpoint_wait_backoff.failures != 0) return;
    const policy = catch_up_policy.forIndex(worker.kind, runtime.backlog.resource_manager);
    const delay_ns = policy.coalesce_delay_ns;
    if (delay_ns == 0) return;

    var waited_ns: u64 = 0;
    while (true) {
        runtime.mutex.lockUncancelable(io);
        const shutdown = runtime.shutdown or worker.stop or worker.paused or runtime.last_error_name != null or worker.last_error_name != null;
        const target = worker.target_sequence;
        const pending_records = target -| from_sequence;
        const force_sequence = @max(runtime.force_catch_up_sequence, runtime.backlog_pressure_sequence);
        runtime.mutex.unlock(io);

        const max_wait_ns = catch_up_policy.replayWindowMaxWaitNs(policy, pending_records);
        if (shutdown or pending_records == 0 or max_wait_ns == 0 or force_sequence > from_sequence or waited_ns >= max_wait_ns) return;

        const sleep_ns = @min(delay_ns, max_wait_ns - waited_ns);
        io.sleep(Io.Duration.fromNanoseconds(@intCast(sleep_ns)), .awake) catch {};
        waited_ns +|= sleep_ns;

        runtime.mutex.lockUncancelable(io);
        const target_advanced = worker.target_sequence > target;
        runtime.mutex.unlock(io);
        if (!target_advanced) return;
    }
}

const WorkerReplayWindow = struct {
    // The number of windows and the per-window byte and time budgets form
    // one dispatch decision. Capture may block or admit a foreground query.
    // A second policy lookup could multiply the original byte envelope.
    policy: catch_up_policy.Policy,
    separate_records: bool,
    applied: u64,
    target: u64,
    max_windows: usize,
    forced: bool,
    checkpoint_epoch: ?u64,
    apply_budget_ns: ?u64,
};

fn prepareWorkerReplayWindow(runtime: *DerivedRuntime, worker: *Worker) !WorkerReplayWindow {
    const policy = catch_up_policy.forIndex(worker.kind, runtime.backlog.resource_manager);
    // Capture may admit foreground writes. Freeze the dispatch fence before
    // opening either the source session or its matching cursor.
    const test_limit: ?u64 = if (builtin.is_test) worker.test_dense_apply_ns else null;
    const apply_budget_ns: ?u64 = if (worker.kind.kind == .dense_vector and
        (test_limit != null or @import("../../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_DENSE_APPLY_BUDGET")))
        test_limit orelse @import("replay_quantum.zig").DenseApplyBudget.target
    else
        null;
    const override = if (builtin.is_test) worker.test_record_boundaries else @as(?bool, null);
    const separate_records = worker.kind.kind == .dense_vector and
        (override orelse @import("../../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_DENSE_RECORD_BOUNDARIES"));
    var window: WorkerReplayWindow = blk: {
        const io = runtime.ioContext();
        runtime.mutex.lockUncancelable(io);
        defer runtime.mutex.unlock(io);
        // Shutdown can arrive during the coalescing wait.
        if (runtime.shutdown or worker.stop) return error.WorkerStopping;
        const manager = runtime.backlog.resource_manager;
        // For legacy scheduling, pressure retains its old force semantics.
        // A real visibility request always overrides cooperative slicing.
        const yield_on_completion = worker.kind.kind == .dense_vector and manager != null and manager.?.dense_checkpoint_yield;
        const forced_through = if (apply_budget_ns != null or yield_on_completion) runtime.force_catch_up_sequence else @max(runtime.force_catch_up_sequence, runtime.backlog_pressure_sequence);
        break :blk .{
            .policy = policy,
            .separate_records = separate_records,
            // Include completions during cursor opening and source capture.
            .apply_budget_ns = apply_budget_ns,
            .checkpoint_epoch = if (yield_on_completion and
                manager.?.dense_checkpoint_builders.load(.acquire) != 0)
                manager.?.dense_checkpoint_ready.snapshot()
            else
                null,
            .forced = forced_through > worker.applied_sequence,
            .applied = worker.applied_sequence,
            .target = worker.target_sequence,
            .max_windows = if (forced_through >= worker.target_sequence) 0 else policy.max_windows_per_publish,
        };
    };
    // Consult storage outside the scheduler mutex. Leave the real target
    // intact so the next dispatch continues through the rest of the backlog.
    if (worker.kind.kind == .full_text) {
        if (runtime.replay_source.publication_boundary) |boundary| {
            if (boundary(runtime.ctx, worker.name)) |seq| {
                if (seq > window.applied) window.target = @min(window.target, seq);
            }
        }
    }
    try ensureWorkerCatchUpState(runtime, worker, window.applied);
    return window;
}

fn interactiveReplay(runtime: *DerivedRuntime, worker: *Worker, window: WorkerReplayWindow) bool {
    if (comptime !builtin.is_test) return false;
    return worker.test_interactive_replay and worker.kind.kind == .dense_vector and !window.forced and
        runtime.backlog.resource_manager != null and
        runtime.backlog.resource_manager.?.foreground_query_sessions.load(.acquire) != 0;
}

fn catchUpWorker(runtime: *DerivedRuntime, worker: *Worker, window: WorkerReplayWindow) !derived_worker.CatchUpStats {
    var span = @import("../operation_trace.zig").Span.begin(.replay);
    defer span.finish(null);
    return replayWorkerWindow(runtime, worker, window) catch |failure| {
        span.failure = failure;
        return failure;
    };
}

fn replayWorkerWindow(runtime: *DerivedRuntime, worker: *Worker, window: WorkerReplayWindow) !derived_worker.CatchUpStats {
    const saved_origin = resource_manager_mod.LinkedAllocationProbe.enter(switch (worker.kind.kind) {
        .dense_vector => .dense_replay,
        .full_text => .text_replay,
        else => .other,
    });
    defer saved_origin.leave();
    const policy = window.policy;
    const interactive = interactiveReplay(runtime, worker, window);
    const quantum = @import("replay_quantum.zig").quantum(policy.max_chunk_bytes, window.max_windows, interactive, window.forced);
    const deferred_capture = catch_up_policy.deferSourceCapture(worker.kind, runtime.backlog.resource_manager);
    const adaptive = window.apply_budget_ns != null and !window.forced and quantum.windows == 1;
    const item_limit = if (adaptive) worker.dense_apply_budget.limit(policy.max_items_per_window) else policy.max_items_per_window;
    // Checkpoint completion cannot invalidate the pinned mutation base
    // midway through an apply. Offer a fenced handoff between complete
    // chunks, sharing the same capture and sync when no builder finishes.
    // A notification from another index can only shorten the transaction.
    // The last completed batch cannot predict the first cold one. Poll
    // cumulative apply time between complete slices even without a builder.
    // Preserve the original item and byte envelopes and one capture per call.
    // Keep bootstrap and forced visibility barriers unchanged. A supplied
    // embedding typically charges both a document and an artifact key.
    // Divide the existing capture envelope, never multiply its byte limit.
    // Adaptive time slicing takes precedence when enabled separately.
    const split_replay = !adaptive and window.applied != 0 and worker.kind.kind == .dense_vector and
        runtime.backlog.resource_manager != null and runtime.backlog.resource_manager.?.dense_replay_slices;
    const max_slices: usize = if (adaptive) 32 else if (split_replay) 16 else 8;
    const items_per_slice: usize = if (adaptive) 768 else if (split_replay) 1536 else 2048;
    const slices: usize = if ((adaptive or split_replay or window.checkpoint_epoch != null) and !window.forced and quantum.windows == 1 and
        item_limit > 2048 and quantum.bytes >= max_slices and
        (policy.max_work_chunk_bytes == 0 or policy.max_work_chunk_bytes >= max_slices))
        @min(max_slices, 1 + (item_limit - 1) / items_per_slice)
    else
        1;
    const apply_limit_ns = if (adaptive and slices > 1) window.apply_budget_ns else null;
    const ApplySession = struct {
        runtime: *DerivedRuntime,
        worker: *Worker,

        fn apply(ptr: *anyopaque, batch: derived_types.DerivedBatch, index_ref: index_manager_mod.ManagedIndexRef) anyerror!bool {
            const session: *@This() = @ptrCast(@alignCast(ptr));
            // Deferred capture can open during collection. Read the token at
            // callback time, after beginCollectedWindowCapture has installed it.
            // Collection and capture can block. Recheck before starting an
            // indivisible dense apply, never in the middle of a record.
            if (index_ref.kind == .dense_vector) {
                const io = session.runtime.ioContext();
                session.runtime.mutex.lockUncancelable(io);
                const stopping = session.runtime.shutdown or session.worker.stop;
                session.runtime.mutex.unlock(io);
                if (stopping) return error.WorkerStopping;
            }
            const old_class = resource_manager_mod.StorageIo.current;
            resource_manager_mod.StorageIo.current = .replay;
            defer resource_manager_mod.StorageIo.current = old_class;
            return session.runtime.apply_fn(session.runtime.ctx, batch, index_ref, session.worker.catch_up_token);
        }
    };
    var session = ApplySession{ .runtime = runtime, .worker = worker };
    const capture_before_collection = worker.catch_up_open;
    const stats = try derived_worker.catchUpIndexFromMatchingCursor(
        runtime.alloc,
        &worker.replay_cursor.?,
        worker.kind,
        &session,
        ApplySession.apply,
        .{
            .resource_manager = runtime.backlog.resource_manager,
            .window_ctx = worker,
            .begin_window_fn = if (deferred_capture) beginCollectedWindowCapture else null,
            .max_windows_per_call = if (slices > 1) slices else quantum.windows,
            .dense_checkpoint_epoch = if (slices > 1) window.checkpoint_epoch else null,
            .dense_apply_ns = apply_limit_ns,
            .bounded_dense_slices = slices > 1,
            .dense_record_boundaries = window.separate_records,
            .max_call_ns = policy.max_call_ns,
            .max_call_bytes = if (slices > 1 and policy.max_call_bytes == 0) quantum.bytes else policy.max_call_bytes,
            .max_items_per_window = item_limit / slices,
            .max_chunk_bytes = quantum.bytes / slices,
            .estimated_dense_vector_bytes = policy.estimated_dense_vector_bytes,
            .max_work_chunk_bytes = policy.max_work_chunk_bytes / slices,
            .dense_replay_working_set_factor = policy.dense_replay_working_set_factor,
            .target_sequence = window.target,
        },
    );
    if (split_replay and slices > 1 and stats.applied_entries > 1) {
        index_manager_mod.IndexManager.logDenseBenchmark("dense replay sliced apply windows={} items={} apply_ns={} collect_ns={}", .{
            stats.applied_entries, stats.applied_items, stats.apply_ns, stats.window_collect_ns,
        });
    }
    if (adaptive) {
        worker.dense_apply_budget.observe(policy.max_items_per_window, stats.applied_items, stats.apply_ns);
        if (apply_limit_ns != null and stats.apply_ns >= apply_limit_ns.? and !stats.checkpoint_yield and
            stats.last_sequence < window.target and stats.applied_entries < slices)
        {
            index_manager_mod.IndexManager.logDenseBenchmark("dense replay apply yield apply_ns={} items={} applied_windows={} slices={}", .{
                stats.apply_ns, stats.applied_items, stats.applied_entries, slices,
            });
        }
    }
    if (worker.kind.kind == .dense_vector and @import("../../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_CAPTURE_STAGES"))
        index_manager_mod.IndexManager.logDenseBenchmark("dense replay collection token={} sequence={} records={} applied_windows={} deferred_capture={} capture_before_collection={} collect_ns={} apply_ns={} items={} limit={} slices={} checkpoint_yield={}", .{
            worker.catch_up_token.value, stats.last_sequence,     stats.scanned_entries, stats.applied_entries, deferred_capture,
            capture_before_collection,   stats.window_collect_ns, stats.apply_ns,        stats.applied_items,   item_limit,
            slices,                      stats.checkpoint_yield,
        });
    return stats;
}

fn shouldRefreshReplayCursor(worker: *const Worker, caught_up_sequence: u64) bool {
    const cursor = worker.replay_cursor orelse return false;
    if (cursor.canFollowTail()) return false;
    if (caught_up_sequence <= worker.replay_cursor_open_sequence) return false;
    // Primary-store replay cursors pin an LSM read snapshot. Refresh them
    // after each successful catch-up window so hot ingest does not hold a
    // cloned mutable memtable open across unrelated writes.
    return true;
}

fn stopAndJoinWorker(runtime: *DerivedRuntime, worker: *Worker, io: Io) void {
    runtime.mutex.lockUncancelable(io);
    worker.stop = true;
    runtime.signalWorkers(io);
    runtime.mutex.unlock(io);
    if (worker.future) |*future| _ = future.await(io);
}

test "derived shutdown joins all workers before final persistence" {
    const Probe = struct {
        peer: *Worker = undefined,
        peer_joined: bool = false,

        fn apply(_: *anyopaque, _: derived_types.DerivedBatch, _: index_manager_mod.ManagedIndexRef, _: CatchUpSessionToken) !bool {
            unreachable;
        }

        fn truncate(_: *anyopaque, _: u64) !void {
            unreachable;
        }

        fn persist(raw: *anyopaque, _: []const u8, _: u64, force: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (force) self.peer_joined = self.peer.future == null;
            return true;
        }
    };
    var probe = Probe{};
    {
        var runtime = try DerivedRuntime.init(std.testing.allocator, undefined, &probe, Probe.apply, Probe.persist, Probe.truncate, null, null, null, null, null, null);
        defer runtime.deinit();
        try runtime.addWorker("text", .{ .name = "text", .kind = .full_text }, 0);
        try runtime.addWorker("peer", .{ .name = "peer", .kind = .graph }, 0);
        runtime.beginShutdown();
        const io = runtime.ioContext();
        runtime.mutex.lockUncancelable(io);
        defer runtime.mutex.unlock(io);
        probe.peer = runtime.workers.items[1];
        runtime.workers.items[0].applied_sequence = 1;
    }
    try std.testing.expect(probe.peer_joined);
}

const TestThreadedRuntimeCapture = struct {
    notify_checkpoint: ?*resource_manager_mod.ResourceManager = null,
    require_capture_worker: ?*Worker = null,
    fail_next_begin: bool = false,
    checkpoint_cursor_opens: usize = 0,
    publication_fence_busy: bool = false,
    missing_replay_input: bool = false,
    empty_coverage_checks: @import("antfly_platform").atomic.Value(u64) = .init(0),
    runtime: ?*DerivedRuntime = null,
    apply_calls: @import("antfly_platform").atomic.Value(u64) = .init(0),
    begin_calls: @import("antfly_platform").atomic.Value(u64) = .init(0),
    finish_calls: @import("antfly_platform").atomic.Value(u64) = .init(0),
    publish_failures: @import("antfly_platform").atomic.Value(u64) = .init(0),
    apply_not_found_failures: @import("antfly_platform").atomic.Value(u64) = .init(0),
    resource_budget_failures: @import("antfly_platform").atomic.Value(u64) = .init(0),
    persisted_sequence: @import("antfly_platform").atomic.Value(u64) = .init(0),
    truncate_calls: @import("antfly_platform").atomic.Value(u64) = .init(0),
    truncated_sequence: @import("antfly_platform").atomic.Value(u64) = .init(0),
    advanced_sequence: @import("antfly_platform").atomic.Value(u64) = .init(0),
    callback_observed_applied_sequence: @import("antfly_platform").atomic.Value(u64) = .init(0),
    fail_next_forced_persist: std.atomic.Value(bool) = .init(false),
    fail_next_dense_apply_not_found: std.atomic.Value(bool) = .init(false),
    hold_capacity: std.atomic.Value(bool) = .init(false),
    fail_next_apply_resource_budget: std.atomic.Value(bool) = .init(false),
    apply_admission_error: anyerror = error.ResourceBudgetExceeded,
    fail_next_apply_would_block: std.atomic.Value(bool) = .init(false),
    would_block_failures: std.atomic.Value(u64) = .init(0),
    fail_next_publish: std.atomic.Value(bool) = .init(false),
    fail_next_truncate_writer_locked: std.atomic.Value(bool) = .init(false),
    /// Counter-based (not one-shot) transient-I/O fault for the ordinary
    /// (non-forced) `persist_fn` call: decrements on every call until it
    /// reaches zero, then persists normally. Lets a regression test drive
    /// several consecutive recoverable failures before the fault clears,
    /// instead of only ever exercising a single retry.
    persist_fail_remaining: std.atomic.Value(u32) = .init(0),
    persist_fail_err: anyerror = error.OutcomeUnknown,
    persist_fail_calls: std.atomic.Value(u64) = .init(0),
    block_finish: std.atomic.Value(bool) = .init(false),
    finish_entered: std.atomic.Value(bool) = .init(false),
    release_finish: std.atomic.Value(bool) = .init(false),
};

fn testThreadedRuntimeAppliedSequenceAdvanced(ctx: *anyopaque, index_name: []const u8, sequence: u64) void {
    const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
    capture.advanced_sequence.store(sequence, .release);
    const runtime = capture.runtime orelse return;
    capture.callback_observed_applied_sequence.store(runtime.appliedSequence(index_name) orelse 0, .release);
}

fn testThreadedRuntimeApply(ctx: *anyopaque, batch: derived_types.DerivedBatch, index_ref: index_manager_mod.ManagedIndexRef, token: CatchUpSessionToken) !bool {
    _ = batch;
    const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
    if (capture.require_capture_worker) |worker| {
        try std.testing.expect(worker.catch_up_open);
        try std.testing.expect(!worker.catch_up_token.isNone());
        try std.testing.expectEqual(worker.catch_up_token, token);
        try std.testing.expect(worker.replay_cursor != null);
    }
    if (capture.apply_calls.fetchAdd(1, .monotonic) == 0) {
        if (capture.notify_checkpoint) |manager| manager.dense_checkpoint_ready.notify();
    }
    if (capture.missing_replay_input) return error.ReplayDocumentNotVisible;
    if (capture.fail_next_apply_would_block.swap(false, .monotonic)) {
        _ = capture.would_block_failures.fetchAdd(1, .monotonic);
        return error.WouldBlock;
    }
    if (capture.hold_capacity.load(.acquire) or capture.fail_next_apply_resource_budget.swap(false, .monotonic)) {
        _ = capture.resource_budget_failures.fetchAdd(1, .monotonic);
        return capture.apply_admission_error;
    }
    if (index_ref.kind == .dense_vector and capture.fail_next_dense_apply_not_found.swap(false, .monotonic)) {
        _ = capture.apply_not_found_failures.fetchAdd(1, .monotonic);
        return error.NotFound;
    }
    return true;
}

fn testThreadedRuntimePersist(ctx: *anyopaque, index_name: []const u8, sequence: u64, force: bool) !bool {
    _ = index_name;
    const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
    if (force and capture.fail_next_forced_persist.swap(false, .monotonic)) return error.Canceled;
    if (!force) {
        _ = capture.persist_fail_calls.fetchAdd(1, .monotonic);
        var remaining = capture.persist_fail_remaining.load(.monotonic);
        while (remaining > 0) {
            remaining = capture.persist_fail_remaining.cmpxchgWeak(remaining, remaining - 1, .monotonic, .monotonic) orelse return capture.persist_fail_err;
        }
    }
    capture.persisted_sequence.store(sequence, .monotonic);
    return true;
}

fn testThreadedRuntimeTruncate(ctx: *anyopaque, sequence: u64) !void {
    const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
    _ = capture.truncate_calls.fetchAdd(1, .monotonic);
    if (capture.fail_next_truncate_writer_locked.swap(false, .monotonic)) return error.WriterLocked;
    capture.truncated_sequence.store(sequence, .monotonic);
}

fn testThreadedRuntimeBeginCatchUp(ctx: *anyopaque, index_ref: index_manager_mod.ManagedIndexRef) !CatchUpSessionToken {
    _ = index_ref;
    const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
    if (capture.fail_next_begin) {
        capture.fail_next_begin = false;
        return error.ResourceBudgetExceeded;
    }
    return .{ .value = capture.begin_calls.fetchAdd(1, .monotonic) + 1 };
}

fn testThreadedRuntimeFinishCatchUp(
    ctx: *anyopaque,
    index_ref: index_manager_mod.ManagedIndexRef,
    token: CatchUpSessionToken,
    applied_sequence: u64,
    success: bool,
) !CatchUpFinishResult {
    _ = index_ref;
    _ = token;
    _ = applied_sequence;
    const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
    _ = capture.finish_calls.fetchAdd(1, .monotonic);
    if (capture.block_finish.load(.acquire)) {
        capture.finish_entered.store(true, .release);
        while (!capture.release_finish.load(.acquire)) std.atomic.spinLoopHint();
    }
    if (success and capture.fail_next_publish.swap(false, .monotonic)) {
        _ = capture.publish_failures.fetchAdd(1, .monotonic);
        return error.NotFound;
    }
    return .{};
}

fn testThreadedRuntimeJournalOpenOptions() change_journal_mod.OpenOptions {
    return .{
        .backend = .lsm_memory,
        .lsm_options = .{
            .flush_threshold = 512,
            .compact_threshold_runs = 256,
            .wal_enabled = false,
            .obsolete_retention_ns = 0,
        },
    };
}

fn appendTestThreadedRuntimeRecord(log: *change_journal_mod.Journal, alloc: Allocator, record: change_journal_mod.Record) !void {
    const payload = try change_journal_mod.encodeRecord(alloc, record);
    defer alloc.free(payload);
    _ = try log.appendOpaque(payload);
}

test "io threaded replay keeps the target sampled before source capture" {
    // Allow both records in the forced dispatch if the target fence is lost.
    try exerciseInteractiveReplay(true, true);
}

test "interactive replay yields only after publication and advances under continuous foreground demand" {
    try exerciseInteractiveReplay(false, false);
    try exerciseInteractiveReplay(false, true);
}

fn exerciseInteractiveReplay(forced: bool, paced: bool) !void {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/capture-target", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{ .dense_vector, .full_text },
    });
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:b"},
        .target_hints = &.{ .dense_vector, .full_text },
    });
    const change_target = struct {
        fn begin(ctx: *anyopaque, index: index_manager_mod.ManagedIndexRef) !CatchUpSessionToken {
            const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
            const worker = capture.require_capture_worker.?;
            const io = worker.runtime.ioContext();
            worker.runtime.mutex.lockUncancelable(io);
            worker.target_sequence = 2;
            worker.runtime.mutex.unlock(io);
            return testThreadedRuntimeBeginCatchUp(ctx, index);
        }
    }.begin;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    manager.dense_deferred_source_capture = false;
    var capture: TestThreadedRuntimeCapture = .{};
    var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, change_target, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
    defer runtime.deinit();
    var name = "dense".*;
    var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 1 };
    manager.foreground_query_sessions.store(1, .release);
    defer manager.foreground_query_sessions.store(0, .release);
    worker.test_interactive_replay = paced;
    runtime.force_catch_up_sequence = if (forced) 2 else 0;
    capture.require_capture_worker = &worker;
    defer _ = closeWorkerCatchUpState(&runtime, &worker, 0, false) catch {};
    const delay = workerStep(&worker) orelse return error.MissingReplayWake;
    if (!forced and paced) {
        try std.testing.expect(delay > 0 and delay <= 50);
    } else try std.testing.expectEqual(0, delay);
    try std.testing.expect(!worker.catch_up_open and worker.replay_cursor == null);
    try std.testing.expectEqual(@as(u64, 1), worker.applied_sequence);
    _ = workerStep(&worker);
    try std.testing.expectEqual(@as(u64, 2), worker.applied_sequence);
}

test "io threaded deferred source capture excludes preparation and preserves failure ownership" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/late-capture", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{ .dense_vector, .full_text },
    });
    for ([_]bool{ false, true }) |enabled| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        manager.dense_deferred_source_capture = enabled;
        var capture: TestThreadedRuntimeCapture = .{};
        var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
        defer runtime.deinit();
        var name = "dense".*;
        var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 1 };
        defer _ = closeWorkerCatchUpState(&runtime, &worker, 0, false) catch {};
        capture.require_capture_worker = &worker;

        try ensureWorkerCatchUpState(&runtime, &worker, 0);
        try std.testing.expect(worker.replay_cursor != null);
        try std.testing.expectEqual(!enabled, worker.catch_up_open);
        const stats = try catchUpWorker(&runtime, &worker, try prepareWorkerReplayWindow(&runtime, &worker));
        try std.testing.expectEqual(@as(u64, 1), stats.last_sequence);
        try std.testing.expectEqual(@as(u64, 1), capture.begin_calls.load(.monotonic));
        try std.testing.expectEqual(@as(u64, 1), capture.apply_calls.load(.monotonic));
        const first_token = worker.catch_up_token;
        // More collected windows retain the exact owner, never mint a borrower
        // capable of closing a later transaction or publish before finish.
        try beginCollectedWindowCapture(&worker, worker.kind);
        try std.testing.expectEqual(first_token, worker.catch_up_token);
        try std.testing.expectEqual(@as(u64, 0), capture.finish_calls.load(.monotonic));
        _ = try closeWorkerCatchUpState(&runtime, &worker, 1, true);
        try std.testing.expect(worker.replay_cursor == null and !worker.catch_up_open);
        try std.testing.expectEqual(@as(u64, 1), capture.finish_calls.load(.monotonic));

        // An empty cursor does not need a mutation lease in the deferred path.
        try ensureWorkerCatchUpState(&runtime, &worker, 1);
        const empty = try catchUpWorker(&runtime, &worker, try prepareWorkerReplayWindow(&runtime, &worker));
        try std.testing.expectEqual(@as(u64, 0), empty.last_sequence);
        try std.testing.expectEqual(!enabled, worker.catch_up_open);
        _ = try closeWorkerCatchUpState(&runtime, &worker, 1, true);

        if (enabled) {
            capture.fail_next_begin = true;
            try ensureWorkerCatchUpState(&runtime, &worker, 0);
            try std.testing.expectError(error.ResourceBudgetExceeded, catchUpWorker(&runtime, &worker, try prepareWorkerReplayWindow(&runtime, &worker)));
            try std.testing.expect(!worker.catch_up_open and worker.catch_up_token.isNone());
            try std.testing.expectEqual(@as(u64, 1), capture.apply_calls.load(.monotonic));
            _ = try closeWorkerCatchUpState(&runtime, &worker, 0, false);
            try std.testing.expect(worker.replay_cursor == null);
            // Retry starts from the persisted boundary, not the consumed cursor.
            try ensureWorkerCatchUpState(&runtime, &worker, 0);
            _ = try catchUpWorker(&runtime, &worker, try prepareWorkerReplayWindow(&runtime, &worker));
            try std.testing.expect(worker.catch_up_token.value > first_token.value);
            _ = try closeWorkerCatchUpState(&runtime, &worker, 1, true);
        }
        worker.kind.kind = .full_text;
        try ensureWorkerCatchUpState(&runtime, &worker, 0);
        try std.testing.expect(worker.catch_up_open); // unchanged non-dense policy
        _ = try closeWorkerCatchUpState(&runtime, &worker, 0, false);
    }
}

test "io threaded deferred source capture advances empty targets only through coverage guard" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/empty-late-capture", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"text:only"},
        .target_hints = &.{.full_text},
    });
    const Coverage = struct {
        fn allow(ctx: *anyopaque, _: index_manager_mod.ManagedIndexRef, from: u64, target: u64, _: u64) !bool {
            const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
            try std.testing.expectEqual(@as(u64, 0), from);
            try std.testing.expectEqual(@as(u64, 1), target);
            // The first guard refusal must leave the durable boundary at 0.
            return capture.empty_coverage_checks.fetchAdd(1, .monotonic) != 0;
        }
    };
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    manager.dense_deferred_source_capture = true;
    var capture: TestThreadedRuntimeCapture = .{};
    var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, Coverage.allow, null, &manager, null);
    defer runtime.deinit();
    try runtime.addWorker("dense", .{ .name = "dense", .kind = .dense_vector }, 0);
    try runtime.waitForAllWithVisibilityWait(1, .{ .deadline_ns = platform_time.monotonicNs() + 5 * std.time.ns_per_s });
    try std.testing.expectEqual(@as(u64, 2), capture.empty_coverage_checks.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 0), capture.begin_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 0), capture.apply_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 0), capture.finish_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), capture.persisted_sequence.load(.monotonic));
}

test "db pending producer replay resumes full text after transient coverage read errors" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/coverage-read", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"dense:only"},
        .target_hints = &.{.dense_vector},
    });
    const Coverage = struct {
        fn allow(ctx: *anyopaque, _: index_manager_mod.ManagedIndexRef, _: u64, _: u64, _: u64) !bool {
            const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
            const attempt = capture.empty_coverage_checks.fetchAdd(1, .monotonic);
            try std.testing.expectEqual(attempt, capture.finish_calls.load(.monotonic));
            try std.testing.expectEqual(@as(u64, 0), capture.persisted_sequence.load(.monotonic));
            return switch (attempt) {
                0 => error.ProcessFdQuotaExceeded,
                1 => error.InputOutput,
                else => true,
            };
        }
    };
    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, Coverage.allow, null, null, null);
    defer runtime.deinit();
    try runtime.addWorker("text", .{ .name = "text", .kind = .full_text }, 0);
    try runtime.waitForAllWithVisibilityWait(1, .{ .deadline_ns = platform_time.monotonicNs() + 5 * std.time.ns_per_s });
    try runtime.failIfUnhealthy();
    try std.testing.expectEqual(@as(u64, 3), capture.empty_coverage_checks.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 3), capture.finish_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 0), capture.apply_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), capture.persisted_sequence.load(.monotonic));
}

test "io threaded worker keeps the dense replay working-set factor" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/working-set-factor", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    var capture: TestThreadedRuntimeCapture = .{};
    var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
    defer runtime.deinit();
    const kind: index_manager_mod.ManagedIndexRef = .{
        .name = "dense",
        .kind = .dense_vector,
        .estimated_dense_vector_bytes = 8 * 1536 * @sizeOf(f32),
        .dense_replay_working_set_factor = 8,
    };
    try runtime.addWorker("dense", kind, 0);
    const worker = runtime.workers.items[0];
    try std.testing.expectEqual(@as(u64, 8), worker.kind.dense_replay_working_set_factor);
    // The policy the worker replays under pairs the scaled estimate with the
    // scaled ceiling, exactly as the catalog's index reference does.
    const from_worker = catch_up_policy.forIndex(worker.kind, null);
    const from_catalog = catch_up_policy.forIndex(kind, null);
    try std.testing.expectEqual(from_catalog.max_chunk_bytes, from_worker.max_chunk_bytes);
    try std.testing.expectEqual(from_catalog.estimated_dense_vector_bytes, from_worker.estimated_dense_vector_bytes);
}

test "io threaded scheduled terminal pass releases its retained session" {
    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(
        std.testing.allocator,
        undefined,
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        null,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();
    var worker = Worker{
        .runtime = &runtime,
        .name = @constCast("terminal"),
        .kind = .{ .name = "terminal", .kind = .full_text },
        .applied_sequence = 0,
        .persisted_sequence = 0,
        .target_sequence = 0,
        .catch_up_open = true,
    };
    runtime.last_error_name = "TerminalProbe";
    try std.testing.expectEqual(@as(?u64, null), workerStep(&worker));
    try std.testing.expect(!worker.catch_up_open);
    try std.testing.expectEqual(@as(u64, 1), capture.finish_calls.load(.monotonic));
}

// Eliminate races with a scheduler while simulating exact recovery, apply
// and replacement boundaries under the same mutex as a real worker.
fn addVisibilityTestWorker(runtime: *DerivedRuntime, name: []const u8, applied: u64, durable: u64) !*Worker {
    const io = runtime.ioContext();
    runtime.mutex.lockUncancelable(io);
    defer runtime.mutex.unlock(io);
    const worker = try runtime.alloc.create(Worker);
    errdefer runtime.alloc.destroy(worker);
    const owned = try runtime.alloc.dupe(u8, name);
    errdefer runtime.alloc.free(owned);
    worker.* = .{
        .runtime = runtime,
        .name = owned,
        .kind = .{ .name = owned, .kind = .full_text },
        .applied_sequence = applied,
        .target_sequence = applied,
        .persisted_sequence = durable,
    };
    try runtime.workers.append(runtime.alloc, worker);
    runtime.roster_revision +%= 1;
    return worker;
}

test "io threaded visibility waits flush only dirty workers and keep the common retirement floor" {
    const Probe = struct {
        flushes: usize = 0,
        retired: u64 = 0,

        fn persist(_: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            return error.UnexpectedIndividualFlush;
        }
        fn batch(raw: *anyopaque, snapshots: []const runtime_types.PersistSnapshotArg, force: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(force);
            try std.testing.expectEqual(1, snapshots.len);
            try std.testing.expectEqualStrings("text", snapshots[0].index_name);
            try std.testing.expectEqual(9, snapshots[0].sequence);
            self.flushes += 1;
            // First flush is inconclusive. Only the next can advance the floor.
            return self.flushes != 1;
        }
        fn truncate(raw: *anyopaque, sequence: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(sequence > self.retired);
            self.retired = sequence;
        }
    };

    for ([_]bool{ false, true }) |selected| {
        var probe: Probe = .{};
        var runtime = try DerivedRuntime.init(std.testing.allocator, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, null, Probe.batch);
        defer runtime.deinit();
        const current = try addVisibilityTestWorker(&runtime, "durable", 9, 9);
        const pending = try addVisibilityTestWorker(&runtime, "text", 9, 7);
        try runtime.waitForIndexes(9, &.{"durable"});
        try std.testing.expectEqual(0, probe.flushes);
        try std.testing.expectEqual(7, probe.retired);
        if (selected) try runtime.waitForIndexes(9, &.{"text"}) else try runtime.waitForAll(9);
        try std.testing.expectEqual(9, pending.persisted_sequence);
        try std.testing.expectEqual(9, probe.retired);
        try runtime.waitForAll(9);
        try runtime.waitForIndexes(9, &.{ "text", "durable" });
        try std.testing.expectEqual(2, probe.flushes);
        // Skipping an already durable write must not skip worker health.
        current.last_error_name = "test failure";
        try std.testing.expectError(RuntimeError.AsyncWorkerFailed, runtime.waitForAll(9));
        current.last_error_name = null;
    }
}

test "io threaded visibility waits preserve dirty progress across repair and rebind sealed workers" {
    var capture: TestThreadedRuntimeCapture = .{};
    var runtime = try DerivedRuntime.init(std.testing.allocator, undefined, &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, null, null, null, null, null, null);
    defer runtime.deinit();
    const worker = try addVisibilityTestWorker(&runtime, "text", 9, 7);
    // Budget expiration before an install resumes both cursors as they
    // were. A live position is not evidence that it is safe to retire.
    try std.testing.expect(try runtime.pauseWorker("text"));
    try std.testing.expect(runtime.pausedWorkerCovers("text", 7));
    try std.testing.expect(!runtime.pausedWorkerCovers("text", 9));
    runtime.resumeWorker("text", null);
    try std.testing.expect(!runtime.pausedWorkerCovers("text", 7));
    try std.testing.expectEqual(9, worker.applied_sequence);
    try std.testing.expectEqual(7, worker.persisted_sequence);
    try std.testing.expectEqual(7, runtime.last_truncated_sequence);
    capture.fail_next_forced_persist.store(true, .monotonic);
    try std.testing.expectError(error.Canceled, runtime.waitForAll(9));
    try std.testing.expect(!worker.visibility_flush_active);
    try std.testing.expectEqual(7, runtime.last_truncated_sequence);
    try runtime.waitForAll(9);
    try std.testing.expectEqual(9, runtime.last_truncated_sequence);

    // A pointer swap without its final checkpoint still needs a flush.
    try std.testing.expect(try runtime.pauseWorker("text"));
    runtime.resumeWorker("text", .{ .sequence = 11 });
    try std.testing.expectEqual(11, worker.applied_sequence);
    try runtime.waitForIndexes(11, &.{"text"});
    try std.testing.expectEqual(11, capture.persisted_sequence.load(.acquire));
    try std.testing.expectEqual(11, runtime.last_truncated_sequence);

    // An already checkpointed swap needs no second publication, and a
    // later write received while paused must stay on the replay schedule.
    try std.testing.expect(try runtime.pauseWorker("text"));
    runtime.notifyIndexes(15, &.{"text"});
    runtime.resumeWorker("text", .{ .sequence = 13, .checkpoint_saved = true });
    try std.testing.expectEqual(15, worker.target_sequence);
    try runtime.waitForAll(13);
    try std.testing.expectEqual(13, worker.applied_sequence);
    try std.testing.expectEqual(11, capture.persisted_sequence.load(.acquire));
    try std.testing.expectEqual(13, runtime.last_truncated_sequence);
}

test "io threaded visibility waits release progress leases on shutdown during a blocked flush" {
    const Probe = struct {
        runtime: *DerivedRuntime = undefined,
        fn persist(raw: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            const runtime = self.runtime;
            runtime.beginShutdown();
            const io = runtime.ioContext();
            runtime.mutex.lockUncancelable(io);
            defer runtime.mutex.unlock(io);
            try std.testing.expectEqual(1, runtime.visibility_waiters);
            try std.testing.expect(runtime.workers.items[0].visibility_flush_active);
            return true;
        }
        fn truncate(_: *anyopaque, _: u64) !void {}
    };
    var probe = Probe{};
    var runtime = try DerivedRuntime.init(std.testing.allocator, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, null, null);
    defer runtime.deinit();
    probe.runtime = &runtime;
    const worker = try addVisibilityTestWorker(&runtime, "text", 7, 4);
    try std.testing.expectError(error.WorkerStopping, runtime.waitForAll(7));
    try std.testing.expectEqual(0, runtime.visibility_waiters);
    try std.testing.expect(!worker.visibility_flush_active);
    try std.testing.expectError(error.WorkerStopping, runtime.waitForIndexes(7, &.{"text"}));
}

test "io threaded visibility waits never credit a replacement with an earlier flush" {
    const Probe = struct {
        io: Io,
        entered: Io.Event = .unset,
        release: Io.Event = .unset,
        paused: Io.Event = .unset,
        flushes: std.atomic.Value(u32) = .init(0),

        fn persist(raw: *anyopaque, name: []const u8, sequence: u64, force: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(force);
            try std.testing.expectEqual(7, sequence);
            if (self.flushes.fetchAdd(1, .monotonic) == 0) {
                self.entered.set(self.io);
                self.release.waitUncancelable(self.io);
            }
            try std.testing.expectEqualStrings("text", name);
            return true;
        }
        fn batch(raw: *anyopaque, snapshots: []const runtime_types.PersistSnapshotArg, force: bool) !bool {
            try std.testing.expectEqual(1, snapshots.len);
            return persist(raw, snapshots[0].index_name, snapshots[0].sequence, force);
        }
        fn truncate(_: *anyopaque, _: u64) !void {}
        fn flush(runtime: *DerivedRuntime) !bool {
            const io = runtime.ioContext();
            runtime.mutex.lockUncancelable(io);
            defer runtime.mutex.unlock(io);
            return runtime.persistDirtyLocked(io, null);
        }
        fn pause(self: *@This(), runtime: *DerivedRuntime) !void {
            try std.testing.expect(try runtime.pauseWorker("text"));
            self.paused.set(self.io);
        }
    };
    for ([_]bool{ false, true }) |batched| {
        var probe: Probe = undefined;
        var runtime = try DerivedRuntime.init(std.testing.allocator, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, null, if (batched) Probe.batch else null);
        defer runtime.deinit();
        const io = runtime.ioContext();
        probe = .{ .io = io };
        const old = try addVisibilityTestWorker(&runtime, "text", 7, 4);
        const timeout: Io.Timeout = .{ .duration = .{ .raw = Io.Duration.fromSeconds(10), .clock = .awake } };
        var flushing = try io.concurrent(Probe.flush, .{&runtime});
        defer {
            probe.release.set(io);
            _ = flushing.await(io) catch {};
        }
        try probe.entered.waitTimeout(io, timeout);
        // A second waiter must honor its own deadline without submitting
        // another copy of the progress record.
        {
            runtime.mutex.lockUncancelable(io);
            defer runtime.mutex.unlock(io);
            try std.testing.expect(old.visibility_flush_active);
            try std.testing.expectEqual(7, old.applied_sequence);
            try std.testing.expect(old.persisted_sequence < 7);
        }
        const second_deadline = platform_time.monotonicNs() + 4 * std.time.ns_per_ms;
        try std.testing.expectError(error.EnrichmentWaitTimeout, runtime.waitForAllWithVisibilityWait(7, .{ .deadline_ns = second_deadline }));
        try std.testing.expectEqual(1, probe.flushes.load(.acquire));
        var pausing = try io.concurrent(Probe.pause, .{ &probe, &runtime });
        defer {
            probe.release.set(io);
            pausing.await(io) catch {};
        }
        const deadline = platform_time.monotonicNs() + 10 * std.time.ns_per_s;
        while (true) {
            runtime.mutex.lockUncancelable(io);
            const draining = old.paused;
            runtime.mutex.unlock(io);
            if (draining) break;
            if (platform_time.monotonicNs() >= deadline) return error.TestUnexpectedResult;
            try io.sleep(.fromMilliseconds(1), .awake);
        }
        try std.testing.expect(!probe.paused.isSet());
        probe.release.set(io);
        try pausing.await(io);
        // Our callback was authoritative only for the old registration.
        try std.testing.expect(!try flushing.await(io));
        try std.testing.expectEqual(7, old.persisted_sequence);
        runtime.removeWorker("text");
        _ = try addVisibilityTestWorker(&runtime, "text", 7, 4);
        try runtime.waitForAll(7);
        try std.testing.expectEqual(2, probe.flushes.load(.acquire));
        try std.testing.expectEqual(7, runtime.last_truncated_sequence);
    }
}

test "io threaded forced persist errors unwind snapshot ownership safely" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-forced-persist-error-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();

    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        null,
        null,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    const worker = try addVisibilityTestWorker(&runtime, "text_idx", 1, 0);

    capture.fail_next_forced_persist.store(true, .monotonic);
    try std.testing.expectError(error.Canceled, runtime.waitForAll(1));

    capture.fail_next_forced_persist.store(true, .monotonic);
    try std.testing.expectError(error.Canceled, runtime.waitForIndexes(1, &.{"text_idx"}));
    try std.testing.expectEqual(0, worker.persisted_sequence);
    try runtime.waitForAll(1);
    try std.testing.expectEqual(1, worker.persisted_sequence);
    try std.testing.expectEqual(1, runtime.last_truncated_sequence);
}

test "io threaded applied callback observes published watermark outside runtime lock" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-applied-callback-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.full_text},
    });

    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        null,
        null,
        null,
        testThreadedRuntimeAppliedSequenceAdvanced,
        null,
        null,
    );
    capture.runtime = &runtime;
    defer runtime.deinit();

    try std.testing.expectEqual(
        Io.Limit.limited(threaded_io_limits.service),
        runtime.threaded.concurrent_limit,
    );

    try runtime.addWorker("text_idx", .{ .name = "text_idx", .kind = .full_text }, 0);
    runtime.notifySequence(1);
    try runtime.waitForAll(1);
    try runtime.failIfUnhealthy();

    try std.testing.expectEqual(@as(u64, 1), capture.advanced_sequence.load(.acquire));
    try std.testing.expectEqual(@as(u64, 1), capture.callback_observed_applied_sequence.load(.acquire));
}

test "io threaded wait observes worker-owned catch-up close" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-worker-lifetime-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.dense_vector},
    });

    var capture = TestThreadedRuntimeCapture{};
    capture.block_finish.store(true, .release);
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("dense_idx", .{ .name = "dense_idx", .kind = .dense_vector }, 0);
    const io = runtime.ioContext();

    const Race = struct {
        runtime: *DerivedRuntime,
        wait_started: std.atomic.Value(bool) = .init(false),
        wait_failed: std.atomic.Value(bool) = .init(false),
        wait_done: std.atomic.Value(bool) = .init(false),

        fn wait(self: *@This()) void {
            self.wait_started.store(true, .release);
            self.runtime.waitForAll(1) catch {
                self.wait_failed.store(true, .release);
            };
            self.wait_done.store(true, .release);
        }
    };
    var race = Race{ .runtime = &runtime };
    var wait_thread = try std.testing.io.concurrent(Race.wait, .{&race});
    var wait_joined = false;
    defer if (!wait_joined) {
        capture.release_finish.store(true, .release);
        wait_thread.await(std.testing.io);
    };

    for (0..5_000) |_| {
        if (capture.finish_entered.load(.acquire)) break;
        io.sleep(Io.Duration.fromMilliseconds(1), .awake) catch {};
    } else return error.TestTimeout;
    for (0..5_000) |_| {
        if (race.wait_started.load(.acquire)) break;
        io.sleep(Io.Duration.fromMilliseconds(1), .awake) catch {};
    } else return error.TestTimeout;

    // A waiter may observe the applied watermark while its worker still owns
    // the corresponding publish callback. It must not steal that session or
    // report completion until the worker finishes closing it. It also must not
    // leave a close request behind for the next session while this one closes.
    io.sleep(Io.Duration.fromMilliseconds(25), .awake) catch {};
    try std.testing.expect(!race.wait_done.load(.acquire));
    {
        runtime.mutex.lockUncancelable(io);
        defer runtime.mutex.unlock(io);
        try std.testing.expect(runtime.workers.items[0].catch_up_close_active);
        try std.testing.expect(!runtime.workers.items[0].catch_up_close_requested);
    }

    capture.release_finish.store(true, .release);
    wait_thread.await(std.testing.io);
    wait_joined = true;

    try std.testing.expect(!race.wait_failed.load(.acquire));
    try std.testing.expect(race.wait_done.load(.acquire));
    {
        runtime.mutex.lockUncancelable(io);
        defer runtime.mutex.unlock(io);
        try std.testing.expect(!runtime.workers.items[0].catch_up_close_failed);
        try std.testing.expect(!runtime.workers.items[0].catch_up_close_requested);
    }
}

test "io threaded wait requests prompt worker catch-up close" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-worker-close-request-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();

    var capture = TestThreadedRuntimeCapture{};
    capture.block_finish.store(true, .release);
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("dense_idx", .{ .name = "dense_idx", .kind = .dense_vector }, 1);
    const io = runtime.ioContext();
    runtime.mutex.lockUncancelable(io);
    runtime.workers.items[0].catch_up_open = true;
    runtime.signalWorkers(io);
    runtime.mutex.unlock(io);

    const Wait = struct {
        runtime: *DerivedRuntime,
        failed: std.atomic.Value(bool) = .init(false),
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.runtime.waitForAll(1) catch {
                self.failed.store(true, .release);
            };
            self.done.store(true, .release);
        }
    };
    var wait = Wait{ .runtime = &runtime };
    var wait_thread = try std.testing.io.concurrent(Wait.run, .{&wait});
    var wait_joined = false;
    defer if (!wait_joined) {
        capture.release_finish.store(true, .release);
        wait_thread.await(std.testing.io);
    };

    // Dense workers normally retain an idle session for reuse. A synchronous
    // wait must ask the owner to publish promptly instead of inheriting that
    // multi-second idle window.
    for (0..1_000) |_| {
        if (capture.finish_entered.load(.acquire)) break;
        io.sleep(Io.Duration.fromMilliseconds(1), .awake) catch {};
    } else return error.TestTimeout;
    try std.testing.expect(!wait.done.load(.acquire));

    capture.release_finish.store(true, .release);
    wait_thread.await(std.testing.io);
    wait_joined = true;
    try std.testing.expect(!wait.failed.load(.acquire));
    try std.testing.expect(wait.done.load(.acquire));
}

test "io threaded wait observes failed worker-owned catch-up close" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-worker-close-failure-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();

    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("dense_idx", .{ .name = "dense_idx", .kind = .dense_vector }, 1);
    const io = runtime.ioContext();
    runtime.mutex.lockUncancelable(io);
    const worker = runtime.workers.items[0];
    worker.catch_up_open = true;
    runtime.mutex.unlock(io);
    capture.fail_next_publish.store(true, .release);

    try std.testing.expectError(error.NotFound, closeWorkerCatchUpState(&runtime, worker, null, true));
    {
        runtime.mutex.lockUncancelable(io);
        defer runtime.mutex.unlock(io);
        try std.testing.expect(!worker.catch_up_close_active);
        try std.testing.expect(worker.catch_up_close_failed);
    }

    const Wait = struct {
        runtime: *DerivedRuntime,
        saw_expected_error: std.atomic.Value(bool) = .init(false),
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.runtime.waitForAll(1) catch |err| {
                self.saw_expected_error.store(err == RuntimeError.AsyncWorkerFailed, .release);
            };
            self.done.store(true, .release);
        }

        fn failRuntime(self: *@This()) void {
            const runtime_io = self.runtime.ioContext();
            self.runtime.mutex.lockUncancelable(runtime_io);
            if (self.runtime.last_error_name == null) self.runtime.last_error_name = @errorName(error.NotFound);
            self.runtime.cond.broadcast(runtime_io);
            self.runtime.mutex.unlock(runtime_io);
        }
    };
    var wait = Wait{ .runtime = &runtime };
    var wait_thread = try std.testing.io.concurrent(Wait.run, .{&wait});
    var wait_joined = false;
    defer if (!wait_joined) {
        wait.failRuntime();
        wait_thread.await(std.testing.io);
    };

    io.sleep(Io.Duration.fromMilliseconds(25), .awake) catch {};
    try std.testing.expect(!wait.done.load(.acquire));

    wait.failRuntime();
    wait_thread.await(std.testing.io);
    wait_joined = true;
    try std.testing.expect(wait.done.load(.acquire));
    try std.testing.expect(wait.saw_expected_error.load(.acquire));
}

test "io threaded worker backoffs and retries replay truncation writer lock" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-truncate-writer-lock-retry-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.full_text},
    });

    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    var capture = TestThreadedRuntimeCapture{};
    capture.fail_next_truncate_writer_locked.store(true, .monotonic);
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        &manager,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("text_idx", .{ .name = "text_idx", .kind = .full_text }, 0);
    runtime.notifySequence(1);
    try runtime.waitForAll(1);
    try runtime.failIfUnhealthy();

    try std.testing.expectEqual(@as(u64, 2), capture.truncate_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), capture.truncated_sequence.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 1), runtime.snapshotStats().writer_locked_retries);
    try std.testing.expectEqual(@as(u64, 1), manager.derivedRecoverableRetryStats().writer_locked);
    const io = runtime.ioContext();
    runtime.mutex.lockUncancelable(io);
    defer runtime.mutex.unlock(io);
    try std.testing.expectEqual(@as(u8, 0), runtime.workers.items[0].recoverable_retry_backoff.failures);
}

test "io threaded dense catch-up NotFound closes session before retry" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-dense-catch-up-retry-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.dense_vector},
    });

    var capture = TestThreadedRuntimeCapture{};
    capture.fail_next_dense_apply_not_found.store(true, .monotonic);
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("dense_idx", .{ .name = "dense_idx", .kind = .dense_vector }, 0);
    runtime.notifySequence(1);
    try runtime.waitForAll(1);
    try runtime.failIfUnhealthy();

    try std.testing.expectEqual(@as(u64, 1), capture.apply_not_found_failures.load(.monotonic));
    try std.testing.expect(capture.apply_calls.load(.monotonic) >= 2);
    try std.testing.expect(capture.begin_calls.load(.monotonic) >= 2);
    try std.testing.expect(capture.finish_calls.load(.monotonic) >= 2);
    try std.testing.expectEqual(@as(u64, 1), runtime.appliedSequence("dense_idx").?);
    try std.testing.expectEqual(@as(u64, 1), capture.persisted_sequence.load(.monotonic));
}

test "io threaded dense publish NotFound retries with a fresh session" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-dense-publish-retry-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.dense_vector},
    });

    var capture = TestThreadedRuntimeCapture{};
    capture.fail_next_publish.store(true, .monotonic);
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("dense_idx", .{ .name = "dense_idx", .kind = .dense_vector }, 0);
    runtime.notifySequence(1);
    try runtime.waitForAll(1);
    try runtime.failIfUnhealthy();

    try std.testing.expectEqual(@as(u64, 1), capture.publish_failures.load(.monotonic));
    try std.testing.expect(capture.apply_calls.load(.monotonic) >= 2);
    try std.testing.expect(capture.begin_calls.load(.monotonic) >= 2);
    try std.testing.expect(capture.finish_calls.load(.monotonic) >= 2);
    try std.testing.expectEqual(@as(u64, 1), runtime.appliedSequence("dense_idx").?);
    try std.testing.expectEqual(@as(u64, 1), capture.persisted_sequence.load(.monotonic));
}

test "io threaded full-text resource pressure retries without poisoning runtime" {
    try testFullTextAdmissionRetry(error.ResourceBudgetExceeded, false);
}

test "issue1015 issue1431 full-text capacity pressure retries and persists progress" {
    for ([_]anyerror{ error.CapacityUnavailable, error.CapacityObservationStale }) |err| {
        try testFullTextAdmissionRetry(err, false);
    }
}

test "statement replay resumes after prolonged storage capacity pressure without restart" {
    try testFullTextAdmissionRetry(error.CapacityUnavailable, true);
}

fn testFullTextAdmissionRetry(admission_error: anyerror, prolonged: bool) !void {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/io-threaded-full-text-resource-retry-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.full_text},
    });

    var capture = TestThreadedRuntimeCapture{ .apply_admission_error = admission_error };
    capture.fail_next_apply_resource_budget.store(!prolonged, .monotonic);
    capture.hold_capacity.store(prolonged, .release);
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("text_idx", .{ .name = "text_idx", .kind = .full_text }, 0);
    runtime.notifySequence(1);
    if (prolonged) {
        const wait = runtime_types.VisibilityWait{ .deadline_ns = platform_time.monotonicNs() + 15 * std.time.ns_per_s };
        try std.testing.expectError(error.CapacityUnavailable, runtime.waitForAllWithVisibilityWait(1, wait));
        try std.testing.expectError(error.CapacityUnavailable, runtime.waitForIndexesWithVisibilityWait(1, &.{"text_idx"}, wait));
        try runtime.failIfUnhealthy();
        try std.testing.expect(runtime.capacityBlocked("text_idx"));
        try std.testing.expectEqual(0, capture.persisted_sequence.load(.acquire));
        // Waiters leave early even when the worker must keep probing past
        // the ordinary failure budget. Verify both sides independently.
        try std.testing.expect(capture.apply_calls.load(.acquire) < 30);
        while (capture.apply_calls.load(.acquire) <= 30) {
            try std.testing.expect(platform_time.monotonicNs() < wait.deadline_ns.?);
            try std.testing.io.sleep(.fromMilliseconds(10), .awake);
        }
        try runtime.failIfUnhealthy();
        capture.hold_capacity.store(false, .release);
        // Do not notify or reopen. Background replay still owns the debt.
        const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
        while (runtime.appliedSequence("text_idx").? == 0) {
            try std.testing.expect(platform_time.monotonicNs() < deadline);
            try std.testing.io.sleep(.fromMilliseconds(5), .awake);
        }
    }
    try runtime.waitForAll(1);
    try std.testing.expect(!runtime.capacityBlocked("text_idx"));
    try runtime.failIfUnhealthy();

    if (!prolonged) try std.testing.expectEqual(@as(u64, 1), capture.resource_budget_failures.load(.monotonic));
    try std.testing.expect(capture.apply_calls.load(.monotonic) >= 2);
    try std.testing.expect(capture.begin_calls.load(.monotonic) >= 2);
    try std.testing.expect(capture.finish_calls.load(.monotonic) >= 2);
    try std.testing.expectEqual(@as(u64, 1), runtime.appliedSequence("text_idx").?);
    try std.testing.expectEqual(@as(u64, 1), capture.persisted_sequence.load(.monotonic));
}

test "derived worker pause retains registration watermark and allocation-free resume" {
    const alloc = std.testing.allocator;
    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, null, null, null, null, null, null);
    defer runtime.deinit();
    try runtime.addWorker("paused", .{ .name = "paused", .kind = .graph }, 1);
    try runtime.addWorker("other", .{ .name = "other", .kind = .graph }, 4);
    const worker = runtime.workers.items[0];
    const registration = worker.future.?.task;
    try std.testing.expect(try runtime.pauseWorker("paused"));
    try std.testing.expectEqual(@as(u64, 1), runtime.computeMinPersistedLocked());
    runtime.notifyIndexes(1, &.{"paused"});
    try std.testing.expectError(error.EnrichmentWaitTimeout, runtime.waitForIndexesWithVisibilityWait(4, &.{"paused"}, .{ .deadline_ns = 0 }));
    setCapacityBlocked(worker, true);
    try std.testing.expect(runtime.capacityBlocked("paused"));
    try std.testing.expect(!runtime.capacityBlocked("other"));
    setCapacityBlocked(worker, false);
    try std.testing.expect(!runtime.capacityBlocked("paused"));
    // The visibility wait retains its target. Reset it only because this unit
    // test has no replay source; the DB regressions exercise that pending debt.
    const io = runtime.ioContext();
    runtime.mutex.lockUncancelable(io);
    worker.target_sequence = 1;
    runtime.mutex.unlock(io);
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    runtime.alloc = failing.allocator();
    runtime.resumeWorker("paused", null);
    // Pause once more before examining fields that the resumed dispatch owns.
    try std.testing.expect(try runtime.pauseWorker("paused"));
    runtime.alloc = alloc;
    try std.testing.expect(!failing.has_induced_failure);
    try std.testing.expectEqual(registration, worker.future.?.task);
    try std.testing.expectEqual(@as(u64, 1), worker.target_sequence);
    runtime.removeWorker("paused");
    try std.testing.expectEqual(@as(u64, 4), runtime.computeMinPersistedLocked());
}

test "derived worker pause session close failure keeps retention and fails health closed" {
    const alloc = std.testing.allocator;
    const Failure = struct {
        fn finish(_: *anyopaque, _: index_manager_mod.ManagedIndexRef, _: CatchUpSessionToken, _: u64, _: bool) !CatchUpFinishResult {
            return error.OutOfMemory;
        }
    };
    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, null, Failure.finish, null, null, null, null);
    defer runtime.deinit();
    const worker = try alloc.create(Worker);
    worker.* = .{ .runtime = &runtime, .name = try alloc.dupe(u8, "paused"), .kind = .{ .name = "paused", .kind = .graph }, .applied_sequence = 1, .persisted_sequence = 1, .target_sequence = 1, .catch_up_open = true };
    try runtime.workers.append(alloc, worker);
    @import("antfly_test_error_logs").expectErrorLogs(1);
    try std.testing.expectError(error.OutOfMemory, runtime.pauseWorker("paused"));
    try std.testing.expectError(RuntimeError.AsyncWorkerFailed, runtime.failIfUnhealthy());
    try std.testing.expectEqual(@as(?u64, 1), runtime.appliedSequence("paused"));
    try std.testing.expectEqual(@as(u64, 1), runtime.computeMinPersistedLocked());
    try std.testing.expect(!worker.paused);
}

test "io threaded visibility waits roll back a pause after cleanup retries are exhausted" {
    const Probe = struct {
        calls: usize = 0,
        fn persist(_: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            return error.UnexpectedProgressFlush;
        }
        fn truncate(raw: *anyopaque, sequence: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(7, sequence);
            self.calls += 1;
            if (self.calls == 1) return error.InputOutput;
        }
    };
    const alloc = std.testing.allocator;
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    var probe: Probe = .{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, &manager, null);
    defer runtime.deinit();
    const worker = try addVisibilityTestWorker(&runtime, "text", 7, 7);
    try runtime.trackBacklogBytes(7, 64);
    const retained = runtime.backlog.retained_bytes;
    try std.testing.expect(retained > 0);

    // Start at the last permitted attempt, without sleeping through backoff.
    while (!runtime.truncate_retry_backoff.exhausted()) _ = runtime.truncate_retry_backoff.nextDelayNs();
    runtime.truncate_retry_backoff.failures -= 1;
    try std.testing.expectError(error.InputOutput, runtime.pauseWorker("text"));
    try std.testing.expectEqual(1, probe.calls);
    try std.testing.expect(!worker.paused);
    try runtime.failIfUnhealthy();
    try std.testing.expectEqual(7, worker.persisted_sequence);
    try std.testing.expectEqual(0, runtime.truncates_in_flight);
    try std.testing.expectEqual(0, runtime.last_claimed_truncate_sequence);
    try std.testing.expectEqual(retained, runtime.backlog.retained_bytes);

    runtime.truncate_retry_not_before_ns = 0;
    try runtime.waitForAll(7);
    try std.testing.expectEqual(2, probe.calls);
    try std.testing.expectEqual(0, runtime.backlog.retained_bytes);
    try std.testing.expect(try runtime.pauseWorker("text"));
    runtime.resumeWorker("text", null);
}

test "derived worker pause drains active truncation retries and releases backlog" {
    const alloc = std.testing.allocator;
    const Probe = struct {
        io: std.Io,
        entered: std.Io.Event = .unset,
        release: std.Io.Event = .unset,
        paused: std.Io.Event = .unset,
        pause_error: ?anyerror = null,
        truncate_calls: usize = 0,
        fn persist(_: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            return true;
        }
        fn truncate(ptr: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.entered.set(self.io);
            self.release.waitUncancelable(self.io);
            self.truncate_calls += 1;
            if (self.truncate_calls == 1) return error.WriterLocked;
        }
        fn pause(self: *@This(), runtime: *DerivedRuntime) void {
            _ = runtime.pauseWorker("active") catch |err| {
                self.pause_error = err;
                self.paused.set(self.io);
                return;
            };
            self.paused.set(self.io);
        }
    };
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    var probe: Probe = undefined;
    var runtime = try DerivedRuntime.init(alloc, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, &manager, null);
    defer runtime.deinit();
    const io = runtime.ioContext();
    probe = .{ .io = io };
    try runtime.trackBacklogBytes(1, 64);
    try runtime.addWorker("active", .{ .name = "active", .kind = .graph }, 0);
    const worker = runtime.workers.items[0];
    runtime.mutex.lockUncancelable(io);
    worker.applied_sequence = 1;
    worker.target_sequence = 1;
    runtime.signalWorkers(io);
    runtime.mutex.unlock(io);
    const timeout: std.Io.Timeout = .{ .duration = .{ .raw = std.Io.Duration.fromSeconds(10), .clock = .awake } };
    // Ensure test failure can never strand a callback or its pause joiner.
    defer probe.release.set(io);
    try probe.entered.waitTimeout(io, timeout);
    var pause_task = try io.concurrent(Probe.pause, .{ &probe, &runtime });
    defer {
        probe.release.set(io);
        pause_task.await(io);
    }
    const deadline = platform_time.monotonicNs() + 10 * std.time.ns_per_s;
    while (true) {
        runtime.mutex.lockUncancelable(io);
        const admitted = worker.paused;
        const active = worker.dispatch_active;
        runtime.mutex.unlock(io);
        if (admitted) {
            try std.testing.expect(active);
            break;
        }
        if (platform_time.monotonicNs() >= deadline) return error.TestUnexpectedResult;
        try io.sleep(std.Io.Duration.fromMilliseconds(1), .awake);
    }
    probe.release.set(io);
    try probe.paused.waitTimeout(io, timeout);
    try std.testing.expect(probe.pause_error == null);
    try std.testing.expect(!worker.dispatch_active);
    try std.testing.expect(worker.paused);
    try std.testing.expectEqual(@as(usize, 2), probe.truncate_calls);
    try std.testing.expectEqual(@as(u64, 0), runtime.backlog.retained_bytes);
    runtime.removeWorker("active");
}

test "issue1015 full-text catch-up WouldBlock retries without poisoning worker" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/issue1015-would-block-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.full_text},
    });

    var capture = TestThreadedRuntimeCapture{};
    capture.fail_next_apply_would_block.store(true, .monotonic);
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("text_idx", .{ .name = "text_idx", .kind = .full_text }, 0);
    runtime.notifySequence(1);
    try runtime.waitForAllWithVisibilityWait(1, .{ .deadline_ns = platform_time.monotonicNs() + 10 * std.time.ns_per_s });
    try runtime.failIfUnhealthy();

    try std.testing.expectEqual(@as(u64, 1), capture.would_block_failures.load(.monotonic));
    try std.testing.expect(capture.apply_calls.load(.monotonic) >= 2);
    try std.testing.expect(capture.begin_calls.load(.monotonic) >= 2);
    try std.testing.expect(capture.finish_calls.load(.monotonic) >= 2);
    try std.testing.expectEqual(@as(u64, 1), runtime.appliedSequence("text_idx").?);
    try std.testing.expectEqual(@as(u64, 1), capture.persisted_sequence.load(.monotonic));
}

// Regression for the lwa-catchup-gate bug: `workerMain`'s ordinary
// (non-forced) `persist_fn` call used to check only
// `catch_up_policy.isRecoverableAdmissionError`, not
// `isTransientIoError` (OutcomeUnknown, InputOutput, NoSpaceLeft,
// DiskQuota, OutcomeReconciliationRequired) -- the exact class every
// *other* retry site in this file (`isRecoverableCatchUpError`/
// `isRecoverablePublishError`, and now `isRecoverablePersistError`)
// already treats as recoverable. A single transient persist failure
// after a *successful* apply used to call `recordError`, latching
// `worker.last_error_name` forever: the backlog had already been
// applied (visible in memory) but the worker stopped retrying before it
// was ever durably checkpointed, and no amount of waiting recovered it
// -- exactly "derived catch_up failed ... err=OutcomeUnknown" repeating
// for the same journal sequence until the worker gives up.
//
// Injects `persist_fail_attempts` consecutive OutcomeUnknown failures
// from the ordinary persist path, then lets it clear, and asserts the
// worker keeps retrying (never poisoned) until the backlog is both
// applied *and* durably persisted.
test "issue-lwa-catchup-gate derived worker persist OutcomeUnknown retries repeatedly without poisoning worker" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/issue-lwa-catchup-gate-persist-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.full_text},
    });

    var capture = TestThreadedRuntimeCapture{};
    const persist_fail_attempts: u32 = 5;
    capture.persist_fail_remaining.store(persist_fail_attempts, .monotonic);
    capture.persist_fail_err = error.OutcomeUnknown;
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("text_idx", .{ .name = "text_idx", .kind = .full_text }, 0);
    runtime.notifySequence(1);
    try runtime.waitForAllWithVisibilityWait(1, .{ .deadline_ns = platform_time.monotonicNs() + 10 * std.time.ns_per_s });

    // The gate check task 2 asks for: a worker that is still behind must
    // never look healthy. At this point the fault has cleared and
    // `waitForAllWithVisibilityWait` proves catch-up actually reached the
    // target, so health and full durable coverage must both hold now.
    try runtime.failIfUnhealthy();
    try std.testing.expectEqual(@as(u64, 1), runtime.appliedSequence("text_idx").?);
    try std.testing.expectEqual(@as(u64, 1), capture.persisted_sequence.load(.monotonic));
    // Proves this actually retried through the repeated fault rather than
    // succeeding on the first (uninjected) call: at least the N injected
    // failures plus the one call that finally landed.
    try std.testing.expect(capture.persist_fail_calls.load(.monotonic) >= persist_fail_attempts + 1);
    try std.testing.expectEqual(@as(u32, 0), capture.persist_fail_remaining.load(.monotonic));
}

// Companion to the "retries repeatedly without poisoning worker" test just
// above: that one proves a *transient* OutcomeUnknown (clears after 5
// attempts) never poisons the worker. This proves the other half -- a
// *permanent* one (never clears) must not retry forever either.
// `RecoverableRetryBackoff.exhausted`/`scheduleRecoverableCatchUpRetry`'s
// own retry cap is what makes this test terminate at all: before that cap
// existed, a persistently failing persist_fn kept the worker retrying at
// its backed-off 250ms ceiling indefinitely, exactly the
// "derived catch_up failed ... err=OutcomeUnknown" unbounded loop a
// deterministic test could only ever time out on, never assert against.
test "issue-lwa-maint-cap derived worker gives up after a persistent OutcomeUnknown and reports it" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const journal_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/issue-lwa-maint-cap-journal", .{tmp.sub_path});
    defer alloc.free(journal_path);
    const journal_path_z = try alloc.dupeSentinel(u8, journal_path, 0);
    defer alloc.free(journal_path_z);

    var journal = try change_journal_mod.Journal.open(journal_path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.full_text},
    });

    var capture = TestThreadedRuntimeCapture{};
    // Far more than the retry cap (`catch_up_policy`'s
    // `recoverable_retry_max_attempts`), so this never clears within the
    // test -- a permanent fault, not a transient one.
    capture.persist_fail_remaining.store(10_000, .monotonic);
    @import("antfly_test_error_logs").expectErrorLogs(1);
    capture.persist_fail_err = error.OutcomeUnknown;
    var runtime = try DerivedRuntime.init(
        alloc,
        replay_source_mod.Source.fromJournal(&journal),
        &capture,
        testThreadedRuntimeApply,
        testThreadedRuntimePersist,
        testThreadedRuntimeTruncate,
        testThreadedRuntimeBeginCatchUp,
        testThreadedRuntimeFinishCatchUp,
        null,
        null,
        null,
        null,
    );
    defer runtime.deinit();

    try runtime.addWorker("text_idx", .{ .name = "text_idx", .kind = .full_text }, 0);
    runtime.notifySequence(1);

    // Must give up and surface the failure within a bounded deadline --
    // this is the deterministic assertion an unbounded retry loop could
    // never let a test make (the only alternative before this fix was
    // "wait and see if it still hasn't happened after an arbitrarily
    // long time," which is indistinguishable from a hang).
    const deadline_ns = platform_time.monotonicNs() + 15 * std.time.ns_per_s;
    while (runtime.workers.items[0].last_error_name == null and platform_time.monotonicNs() < deadline_ns) {
        try std.testing.io.sleep(.fromMilliseconds(5), .awake);
    }
    try std.testing.expect(runtime.workers.items[0].last_error_name != null);
    try std.testing.expectError(RuntimeError.AsyncWorkerFailed, runtime.failIfUnhealthy());
    // The apply itself ran (content was handed to the index), but
    // `worker.applied_sequence`'s own watermark only advances once the
    // whole dispatch -- apply, finish/publish, and persist -- completes;
    // giving up mid-persist (exactly like a non-recoverable persist
    // failure already did before this change) never reaches that update,
    // so the watermark correctly stays put and the content was never
    // durably checkpointed.
    try std.testing.expect(capture.apply_calls.load(.monotonic) >= 1);
    try std.testing.expectEqual(@as(u64, 0), runtime.appliedSequence("text_idx").?);
    try std.testing.expectEqual(@as(u64, 0), capture.persisted_sequence.load(.monotonic));
}

test "issue1015 terminal worker failure leaves unrelated worker operational and retains journal" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/isolated-worker-journal", .{tmp.sub_path});
    defer alloc.free(path);
    const path_z = try alloc.dupeSentinel(u8, path, 0);
    defer alloc.free(path_z);
    var journal = try change_journal_mod.Journal.open(path_z, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{ .sequence = 1, .changed_doc_keys = &.{"doc:a"}, .target_hints = &.{.full_text} });
    const Apply = struct {
        fn apply(ctx: *anyopaque, batch: derived_types.DerivedBatch, index: index_manager_mod.ManagedIndexRef, token: CatchUpSessionToken) !bool {
            if (std.mem.eql(u8, index.name, "failed")) return error.InvalidData;
            return testThreadedRuntimeApply(ctx, batch, index, token);
        }
    };
    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, Apply.apply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, null, null);
    defer runtime.deinit();
    @import("antfly_test_error_logs").expectErrorLogs(2);
    try runtime.addWorker("failed", .{ .name = "failed", .kind = .full_text }, 0);
    try runtime.addWorker("healthy", .{ .name = "healthy", .kind = .full_text }, 0);
    runtime.notifySequence(1);
    try runtime.waitForIndexesWithVisibilityWait(1, &.{"healthy"}, .{ .deadline_ns = platform_time.monotonicNs() + 10 * std.time.ns_per_s });
    // Wait for the failing worker too, with a deadline so regressions cannot hang.
    try std.testing.expectError(RuntimeError.AsyncWorkerFailed, runtime.waitForIndexesWithVisibilityWait(1, &.{"failed"}, .{ .deadline_ns = platform_time.monotonicNs() + 10 * std.time.ns_per_s }));
    try std.testing.expectError(RuntimeError.AsyncWorkerFailed, runtime.failIfUnhealthy());
    try std.testing.expectEqual(@as(?u64, 0), runtime.appliedSequence("failed"));
    try std.testing.expectEqual(@as(?u64, 1), runtime.appliedSequence("healthy"));
    try std.testing.expectEqual(@as(u64, 1), runtime.snapshotStats().failed_workers);
    try std.testing.expectEqual(@as(u64, 0), capture.truncated_sequence.load(.monotonic));
}

test "issue1015 foreground notifications cannot defeat worker contention backoff" {
    const alloc = std.testing.allocator;
    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, null, null, null, null, null, null);
    defer runtime.deinit();
    var worker = Worker{ .runtime = &runtime, .name = @constCast("delayed"), .kind = .{ .name = "delayed", .kind = .full_text }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 1 };
    worker.retry_not_before_ns = platform_time.awakeNs(runtime.ioContext()) + std.time.ns_per_s;
    // No replay source exists: every early wake must yield before opening it.
    for (0..100) |_| try std.testing.expect((workerStep(&worker) orelse 0) > 0);
    try std.testing.expectEqual(@as(u64, 0), capture.apply_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 0), capture.begin_calls.load(.monotonic));
}

test "issue1015 truncation contention recovers credit and failed claims remain retryable" {
    const alloc = std.testing.allocator;
    const Probe = struct {
        failure: anyerror,
        calls: usize = 0,
        fn persist(_: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            return true;
        }
        fn truncate(ptr: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (self.calls == 1) return self.failure;
        }
    };
    for ([_]anyerror{ error.WouldBlock, error.FileBusy, error.InvalidData }) |failure| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        var probe = Probe{ .failure = failure };
        var runtime = try DerivedRuntime.init(alloc, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, &manager, null);
        defer runtime.deinit();
        const worker = try alloc.create(Worker);
        worker.* = .{ .runtime = &runtime, .name = try alloc.dupe(u8, "cleanup"), .kind = .{ .name = "cleanup", .kind = .graph }, .applied_sequence = 10, .persisted_sequence = 0, .target_sequence = 10 };
        try runtime.workers.append(alloc, worker);
        try runtime.trackBacklogBytes(10, 64);
        const retained = runtime.backlog.retained_bytes;
        try std.testing.expect(retained >= 64);
        const io = runtime.ioContext();
        if (failure == error.InvalidData) {
            try std.testing.expectError(failure, persistIdleAppliedSequence(&runtime, worker, 10, io));
        } else {
            try std.testing.expect(try persistIdleAppliedSequence(&runtime, worker, 10, io));
            // Notifications and other workers must not defeat runtime backoff.
            runtime.truncate_retry_not_before_ns = platform_time.awakeNs(runtime.ioContext()) + std.time.ns_per_s;
            for (0..100) |_| _ = try persistIdleAppliedSequence(&runtime, worker, 10, io);
            try std.testing.expectEqual(@as(usize, 1), probe.calls);
            runtime.truncate_retry_not_before_ns = 0;
        }
        try std.testing.expectEqual(@as(u64, 0), runtime.last_truncated_sequence);
        try std.testing.expectEqual(@as(u64, 0), runtime.last_claimed_truncate_sequence);
        try std.testing.expectEqual(retained, runtime.backlog.retained_bytes);
        try std.testing.expect(try persistIdleAppliedSequence(&runtime, worker, 10, io));
        try std.testing.expectEqual(@as(usize, 2), probe.calls);
        try std.testing.expectEqual(@as(u64, 10), runtime.last_truncated_sequence);
        try std.testing.expectEqual(@as(u64, 0), runtime.backlog.retained_bytes);
        try runtime.failIfUnhealthy();
    }
}

test "issue1015 failed registrations stay parked during primary notifications" {
    const alloc = std.testing.allocator;
    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, null, null, null, null, null, null);
    defer runtime.deinit();
    const io = runtime.ioContext();
    runtime.scheduler = try Scheduler.create(alloc, io, 8);
    runtime.owns_scheduler = true;
    const worker = try alloc.create(Worker);
    worker.* = .{ .runtime = &runtime, .name = try alloc.dupe(u8, "failed"), .kind = .{ .name = "failed", .kind = .full_text }, .applied_sequence = 1, .persisted_sequence = 1, .target_sequence = 1, .last_error_name = "InvalidData" };
    try runtime.workers.append(alloc, worker);
    worker.future = try runtime.scheduler.?.registerClass(.derived, worker, workerStep);
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        const stats = runtime.scheduler.?.snapshot();
        if (stats.dispatches == 1 and stats.active == 0) break;
        if (platform_time.monotonicNs() >= deadline) return error.TestUnexpectedResult;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    for (2..100) |sequence| runtime.notifySequence(sequence);
    try io.sleep(.fromMilliseconds(20), .awake);
    try std.testing.expectEqual(@as(u64, 1), runtime.scheduler.?.snapshot().dispatches);
    try std.testing.expectEqual(@as(u64, 0), capture.apply_calls.load(.monotonic));
}

test "issue1015 visibility truncation timeouts release claims and retain cleanup credit" {
    const alloc = std.testing.allocator;
    const Probe = struct {
        fail: bool = true,
        fn persist(_: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            return true;
        }
        fn truncate(ptr: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.fail) return error.WouldBlock;
        }
    };
    for ([_]bool{ false, true }) |selected| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        var probe = Probe{};
        var runtime = try DerivedRuntime.init(alloc, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, &manager, null);
        defer runtime.deinit();
        const worker = try alloc.create(Worker);
        worker.* = .{ .runtime = &runtime, .name = try alloc.dupe(u8, "cleanup"), .kind = .{ .name = "cleanup", .kind = .graph }, .applied_sequence = 10, .persisted_sequence = 10, .target_sequence = 10 };
        try runtime.workers.append(alloc, worker);
        try runtime.trackBacklogBytes(10, 64);
        const retained = runtime.backlog.retained_bytes;
        const wait = runtime_types.VisibilityWait{ .deadline_ns = platform_time.monotonicNs() + 2 * std.time.ns_per_ms };
        if (selected) {
            try std.testing.expectError(error.EnrichmentWaitTimeout, runtime.waitForIndexesWithVisibilityWait(10, &.{"cleanup"}, wait));
        } else {
            try std.testing.expectError(error.EnrichmentWaitTimeout, runtime.waitForAllWithVisibilityWait(10, wait));
        }
        try std.testing.expectEqual(@as(usize, 0), runtime.truncates_in_flight);
        try std.testing.expectEqual(@as(u64, 0), runtime.last_claimed_truncate_sequence);
        try std.testing.expectEqual(@as(u64, 0), runtime.last_truncated_sequence);
        try std.testing.expectEqual(retained, runtime.backlog.retained_bytes);
        probe.fail = false;
        if (selected) try runtime.waitForIndexes(10, &.{"cleanup"}) else try runtime.waitForAll(10);
        try std.testing.expectEqual(@as(u64, 10), runtime.last_truncated_sequence);
        try std.testing.expectEqual(@as(u64, 0), runtime.backlog.retained_bytes);
    }
}

test "issue1015 cleanup contention yields the shared derived scheduler slot" {
    const alloc = std.testing.allocator;
    const Probe = struct {
        allow_cleanup: std.atomic.Value(bool) = .init(false),
        cleanup_calls: std.atomic.Value(u32) = .init(0),
        peer_calls: std.atomic.Value(u32) = .init(0),
        fn persist(_: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            return true;
        }
        fn truncate(raw: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.cleanup_calls.fetchAdd(1, .monotonic);
            if (!self.allow_cleanup.load(.acquire)) return error.WouldBlock;
        }
        fn peer(self: *@This()) ?u64 {
            _ = self.peer_calls.fetchAdd(1, .monotonic);
            return null;
        }
    };
    var probe = Probe{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, null, null);
    const io = runtime.ioContext();
    // Four slots is the CPU-limited production scheduler minimum: one per class.
    const scheduler = try Scheduler.create(alloc, io, 4);
    runtime.scheduler = scheduler;
    runtime.owns_scheduler = true;
    defer runtime.deinit();
    defer probe.allow_cleanup.store(true, .release);
    const worker = try alloc.create(Worker);
    worker.* = .{ .runtime = &runtime, .name = try alloc.dupe(u8, "cleanup"), .kind = .{ .name = "cleanup", .kind = .graph }, .applied_sequence = 1, .persisted_sequence = 0, .target_sequence = 1 };
    try runtime.workers.append(alloc, worker);
    worker.future = try scheduler.registerClass(.derived, worker, workerStep);
    var deadline = platform_time.monotonicNs() + std.time.ns_per_s;
    while (probe.cleanup_calls.load(.monotonic) == 0) {
        if (platform_time.monotonicNs() >= deadline) return error.TestUnexpectedResult;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    var peer = try scheduler.registerClass(.derived, &probe, Probe.peer);
    defer peer.await(io);
    // Release cleanup before joining the peer, including on assertion failure.
    defer probe.allow_cleanup.store(true, .release);
    deadline = platform_time.monotonicNs() + 200 * std.time.ns_per_ms;
    while (probe.peer_calls.load(.monotonic) == 0 and platform_time.monotonicNs() < deadline) try io.sleep(.fromMilliseconds(1), .awake);
    std.debug.print("FRESH_CLEANUP_FAIRNESS cleanup_retries={d} peer_dispatches={d} active_derived={d}\n", .{ probe.cleanup_calls.load(.monotonic), probe.peer_calls.load(.monotonic), scheduler.snapshot().active_by_class[@backingInt(Scheduler.Class.derived)] });
    try std.testing.expect(probe.peer_calls.load(.monotonic) != 0);
    probe.allow_cleanup.store(true, .release);
    deadline = platform_time.monotonicNs() + 10 * std.time.ns_per_s;
    while (true) {
        runtime.mutex.lockUncancelable(io);
        const complete = runtime.last_truncated_sequence == 1;
        runtime.mutex.unlock(io);
        if (complete) break;
        if (platform_time.monotonicNs() >= deadline) return error.TestUnexpectedResult;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
}

test "issue1015 failed registration can still pause and retire retained cleanup" {
    const alloc = std.testing.allocator;
    var capture = TestThreadedRuntimeCapture{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, null, null, null, null, null, null);
    defer runtime.deinit();
    const worker = try alloc.create(Worker);
    worker.* = .{ .runtime = &runtime, .name = try alloc.dupe(u8, "failed"), .kind = .{ .name = "failed", .kind = .graph }, .applied_sequence = 1, .persisted_sequence = 1, .target_sequence = 1, .last_error_name = "InvalidData" };
    try runtime.workers.append(alloc, worker);
    try std.testing.expectError(RuntimeError.AsyncWorkerFailed, runtime.failIfUnhealthy());
    try std.testing.expect(try runtime.pauseWorker("failed"));
    try std.testing.expectEqual(@as(u64, 1), runtime.last_truncated_sequence);
    runtime.removeWorker("failed");
    try runtime.failIfUnhealthy();
}

test "issue1015 pause cleanup bypasses persistence for a durable worker" {
    const alloc = std.testing.allocator;
    const Probe = struct {
        persist_calls: usize = 0,
        fn persist(raw: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.persist_calls += 1;
            return error.WouldBlock;
        }
        fn truncate(_: *anyopaque, _: u64) !void {}
    };
    var probe = Probe{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, null, null);
    defer runtime.deinit();
    const worker = try alloc.create(Worker);
    worker.* = .{ .runtime = &runtime, .name = try alloc.dupe(u8, "healthy"), .kind = .{ .name = "healthy", .kind = .full_text }, .applied_sequence = 1, .persisted_sequence = 1, .target_sequence = 1 };
    try runtime.workers.append(alloc, worker);
    try std.testing.expect(try runtime.pauseWorker("healthy"));
    try std.testing.expectEqual(@as(usize, 0), probe.persist_calls);
    try std.testing.expectEqual(@as(u64, 1), runtime.last_truncated_sequence);
    std.debug.print("FRESH_PAUSE_HEALTH durable_sequence={d} persist_calls={d} worker_error={s} paused={any}\n", .{ worker.persisted_sequence, probe.persist_calls, worker.last_error_name orelse "none", worker.paused });
    // A transient race must not permanently disable an already-durable index.
    try runtime.failIfUnhealthy();
}

test "issue1015 foreground visibility cleanup preserves runtime backoff" {
    const alloc = std.testing.allocator;
    const Probe = struct {
        calls: usize = 0,
        fn persist(_: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            return true;
        }
        fn truncate(raw: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return error.WouldBlock;
        }
    };
    var probe = Probe{};
    var runtime = try DerivedRuntime.init(alloc, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, null, null);
    defer runtime.deinit();
    const worker = try alloc.create(Worker);
    worker.* = .{ .runtime = &runtime, .name = try alloc.dupe(u8, "cleanup"), .kind = .{ .name = "cleanup", .kind = .graph }, .applied_sequence = 1, .persisted_sequence = 1, .target_sequence = 1 };
    try runtime.workers.append(alloc, worker);
    runtime.truncate_retry_not_before_ns = platform_time.awakeNs(runtime.ioContext()) + 10 * std.time.ns_per_s;
    for (0..20) |_| {
        try std.testing.expectError(error.EnrichmentWaitTimeout, runtime.waitForAllWithVisibilityWait(1, .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_ms }));
    }
    for (0..20) |_| {
        try std.testing.expectError(error.EnrichmentWaitTimeout, runtime.waitForIndexesWithVisibilityWait(1, &.{"cleanup"}, .{ .deadline_ns = platform_time.monotonicNs() + std.time.ns_per_ms }));
    }
    std.debug.print("FRESH_FOREGROUND_BACKOFF requests=20 truncate_calls={d} claim={d} complete={d}\n", .{ probe.calls, runtime.last_claimed_truncate_sequence, runtime.last_truncated_sequence });
    try std.testing.expectEqual(@as(usize, 0), probe.calls);
}

test "issue1015 durable idle cleanup skips persistence" {
    const a = std.testing.allocator;
    const Probe = struct {
        persist_calls: usize = 0,
        truncate_calls: usize = 0,
        fn persist(raw: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.persist_calls += 1;
            return true;
        }
        fn truncate(raw: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.truncate_calls += 1;
            if (self.truncate_calls < 4) return error.WouldBlock;
        }
    };
    var probe = Probe{};
    var runtime = try DerivedRuntime.init(a, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, null, null);
    defer runtime.deinit();
    const worker = try a.create(Worker);
    worker.* = .{ .runtime = &runtime, .name = try a.dupe(u8, "durable"), .kind = .{ .name = "durable", .kind = .graph }, .applied_sequence = 1, .persisted_sequence = 1, .target_sequence = 1 };
    try runtime.workers.append(a, worker);
    // Simulate dispatches after each shared cleanup deadline expires.
    for (0..4) |dispatch| {
        runtime.truncate_retry_not_before_ns = 0;
        workerMain(worker);
        if (dispatch < 3) {
            runtime.truncate_retry_not_before_ns = platform_time.awakeNs(runtime.ioContext()) + 10 * std.time.ns_per_s;
            workerMain(worker);
            try std.testing.expectEqual(dispatch + 1, probe.truncate_calls);
        }
    }
    try runtime.failIfUnhealthy();
    try std.testing.expectEqual(@as(usize, 4), probe.truncate_calls);
    try std.testing.expectEqual(@as(u64, 1), runtime.last_truncated_sequence);
    std.debug.print("LITE_IDLE_CLEANUP durable_sequence=1 dispatches=4 persist_calls={d} truncate_calls={d}\n", .{ probe.persist_calls, probe.truncate_calls });
    try std.testing.expectEqual(@as(usize, 0), probe.persist_calls);
}

test "issue1015 idle cleanup persists a new watermark once" {
    const a = std.testing.allocator;
    const Probe = struct {
        persist_calls: usize = 0,
        truncate_calls: usize = 0,
        fn persist(raw: *anyopaque, _: []const u8, _: u64, _: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.persist_calls += 1;
            return true;
        }
        fn truncate(raw: *anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.truncate_calls += 1;
            if (self.truncate_calls < 4) return error.WouldBlock;
        }
    };
    var probe = Probe{};
    var runtime = try DerivedRuntime.init(a, undefined, &probe, testThreadedRuntimeApply, Probe.persist, Probe.truncate, null, null, null, null, null, null);
    defer runtime.deinit();
    const worker = try a.create(Worker);
    worker.* = .{ .runtime = &runtime, .name = try a.dupe(u8, "durable"), .kind = .{ .name = "durable", .kind = .graph }, .applied_sequence = 1, .persisted_sequence = 0, .target_sequence = 1 };
    try runtime.workers.append(a, worker);
    // Simulate dispatches after each shared cleanup deadline expires.
    for (0..4) |dispatch| {
        runtime.truncate_retry_not_before_ns = 0;
        workerMain(worker);
        if (dispatch < 3) {
            runtime.truncate_retry_not_before_ns = platform_time.awakeNs(runtime.ioContext()) + 10 * std.time.ns_per_s;
            workerMain(worker);
            try std.testing.expectEqual(dispatch + 1, probe.truncate_calls);
        }
    }
    try runtime.failIfUnhealthy();
    try std.testing.expectEqual(@as(usize, 4), probe.truncate_calls);
    try std.testing.expectEqual(@as(u64, 1), runtime.last_truncated_sequence);
    std.debug.print("LITE_IDLE_CLEANUP durable_sequence=1 dispatches=4 persist_calls={d} truncate_calls={d}\n", .{ probe.persist_calls, probe.truncate_calls });
    try std.testing.expectEqual(@as(usize, 1), probe.persist_calls);
}

test "db pending producer replay parks missing input and wakes on same sequence repair" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/parked-replay", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{ .sequence = 1, .changed_doc_keys = &.{"doc:a"}, .target_hints = &.{.full_text} });
    var capture = TestThreadedRuntimeCapture{};
    capture.apply_admission_error = error.ReplayDocumentNotVisible;
    capture.fail_next_apply_resource_budget.store(true, .monotonic);
    var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, null, null);
    defer runtime.deinit();
    try runtime.addWorker("text", .{ .name = "text", .kind = .full_text }, 0);
    runtime.notifySequence(1);
    const io = runtime.ioContext();
    const deadline = platform_time.monotonicNs() + 10 * std.time.ns_per_s;
    while (true) {
        runtime.mutex.lockUncancelable(io);
        const parked = runtime.workers.items[0].dependency_wait_epoch != null;
        runtime.mutex.unlock(io);
        if (parked) break;
        if (platform_time.monotonicNs() >= deadline) return error.TestUnexpectedResult;
        try io.sleep(Io.Duration.fromMilliseconds(1), .awake);
    }
    for (0..100) |_| {
        runtime.requestSequence(1);
        runtime.requestIndexes(1, &.{"text"});
        try std.testing.expectError(error.EnrichmentWaitTimeout, runtime.waitForIndexesWithVisibilityWait(1, &.{"text"}, .{ .deadline_ns = platform_time.monotonicNs() }));
    }
    try io.sleep(Io.Duration.fromMilliseconds(100), .awake);
    try std.testing.expectEqual(@as(u64, 1), capture.apply_calls.load(.monotonic));
    try std.testing.expectEqual(@as(?u64, 0), runtime.appliedSequence("text"));
    try std.testing.expectEqual(@as(u64, 0), capture.truncated_sequence.load(.monotonic));
    runtime.notifyIndexes(1, &.{"text"});
    try runtime.waitForIndexesWithVisibilityWait(1, &.{"text"}, .{ .deadline_ns = deadline });
    try std.testing.expectEqual(@as(?u64, 1), runtime.appliedSequence("text"));

    // A commit racing the failed read retains a scheduled retry and backoff.
    var probe_name = "probe".*;
    var probe: Worker = .{ .runtime = &runtime, .name = &probe_name, .kind = .{ .name = &probe_name, .kind = .full_text }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 1, .notification_epoch = 1 };
    _ = scheduleRecoverableCatchUpRetry(&probe, error.ReplayDocumentNotVisible);
    try std.testing.expect(probe.next_delay_ms != null and probe.next_delay_ms.? > 0);
    try std.testing.expect(probe.retry_not_before_ns > 0);
}

test "db pending producer replay bounds retries under unrelated commits without idle polling" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/busy-missing-input", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{ .sequence = 1, .changed_doc_keys = &.{"missing"}, .target_hints = &.{.full_text} });
    var capture = TestThreadedRuntimeCapture{ .missing_replay_input = true };
    var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, null, null);
    defer runtime.deinit();
    // Dispatch manually so deadline boundaries are deterministic. The worker
    // remains in the real notification/retention sets, without a timer thread.
    const worker = owned: {
        const value = try alloc.create(Worker);
        errdefer alloc.destroy(value);
        const name = try alloc.dupe(u8, "text");
        errdefer alloc.free(name);
        value.* = .{ .runtime = &runtime, .name = name, .kind = .{ .name = name, .kind = .full_text }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 1 };
        try runtime.workers.append(alloc, value);
        break :owned value;
    };
    runtime.notifySequence(1);
    workerMain(worker);
    try std.testing.expectEqual(@as(u64, 1), capture.apply_calls.load(.monotonic));
    try std.testing.expect(worker.retry_not_before_ns > 0);
    try std.testing.expectEqual(@as(?u64, null), worker.next_delay_ms);

    // Model a not-yet-expired deadline without depending on host speed. Real
    // unrelated journal commits must not bypass it or advance the checkpoint.
    const deadline = platform_time.awakeNs(runtime.ioContext()) + 60 * std.time.ns_per_s;
    worker.retry_not_before_ns = deadline;
    for (2..34) |sequence| {
        try appendTestThreadedRuntimeRecord(&journal, alloc, .{ .sequence = sequence, .changed_doc_keys = &.{"unrelated"}, .target_hints = &.{.full_text} });
        switch (sequence % 4) {
            0 => runtime.notifySequence(sequence),
            1 => runtime.notifyIndexes(sequence, &.{"text"}),
            2 => runtime.notifyExceptKind(sequence, .dense_vector),
            else => runtime.forceSequence(sequence),
        }
        workerMain(worker);
        try std.testing.expectEqual(deadline, worker.retry_not_before_ns);
        try std.testing.expect(worker.next_delay_ms != null and worker.next_delay_ms.? > 0);
        try std.testing.expectEqual(@as(u64, 1), capture.apply_calls.load(.monotonic));
        try std.testing.expectEqual(@as(u64, 0), worker.applied_sequence);
    }
    // An expired deadline with pending notifications permits one retry.
    worker.retry_not_before_ns = 0;
    workerMain(worker);
    try std.testing.expectEqual(@as(u64, 2), capture.apply_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u8, 2), worker.recoverable_retry_backoff.failures);
    try std.testing.expect(worker.retry_not_before_ns > 0);
    try std.testing.expectEqual(@as(?u64, null), worker.next_delay_ms);
    try std.testing.expectEqual(@as(u64, 0), capture.truncated_sequence.load(.monotonic));

    // The clock alone cannot make the worker poll an unchanged dependency.
    worker.retry_not_before_ns = 0;
    for (0..32) |_| workerMain(worker);
    try std.testing.expectEqual(@as(u64, 2), capture.apply_calls.load(.monotonic));
    try std.testing.expectEqual(@as(?u64, null), worker.next_delay_ms);
    capture.missing_replay_input = false;
    runtime.notifyIndexes(33, &.{"text"});
    workerMain(worker);
    try std.testing.expectEqual(@as(u64, 3), capture.apply_calls.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 33), worker.applied_sequence);
    try std.testing.expectEqual(@as(u64, 33), capture.persisted_sequence.load(.monotonic));
    try std.testing.expectEqual(@as(u8, 0), worker.recoverable_retry_backoff.failures);
    try std.testing.expect(worker.dependency_wait_epoch == null);
}

test "io threaded shutdown during dense capture leaves collected records replayable" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/shutdown-capture", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{ .dense_vector, .full_text },
    });

    const stopOnCapture = struct {
        fn begin(ctx: *anyopaque, index: index_manager_mod.ManagedIndexRef) !CatchUpSessionToken {
            const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
            const token = try testThreadedRuntimeBeginCatchUp(ctx, index);
            capture.runtime.?.beginShutdown();
            return token;
        }
    }.begin;
    for ([_]bool{ false, true }) |deferred| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        manager.dense_deferred_source_capture = deferred;
        for ([_]bool{ true, false }) |interrupt| {
            var capture: TestThreadedRuntimeCapture = .{};
            var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, if (interrupt) stopOnCapture else testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
            defer runtime.deinit();
            capture.runtime = &runtime;
            var name = "dense".*;
            var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 1 };
            defer _ = closeWorkerCatchUpState(&runtime, &worker, null, false) catch {};
            _ = workerStep(&worker);
            const expected: u64 = if (interrupt) 0 else 1;
            try std.testing.expectEqual(expected, capture.apply_calls.load(.monotonic));
            try std.testing.expectEqual(expected, worker.applied_sequence);
            try std.testing.expectEqual(@as(u64, 1), capture.finish_calls.load(.monotonic));
            try std.testing.expect(worker.replay_cursor == null and !worker.catch_up_open);
            try runtime.failIfUnhealthy();
        }
    }
}

test "io threaded dense replay slices wait for a live builder beyond the fault budget" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/checkpoint-wait", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.dense_vector},
    });
    const begin = struct {
        fn call(ctx: *anyopaque, index: index_manager_mod.ManagedIndexRef) !CatchUpSessionToken {
            const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
            if (capture.require_capture_worker.?.replay_cursor != null) capture.checkpoint_cursor_opens += 1;
            if (capture.publication_fence_busy) return error.PostingPublicationFenceBusy;
            if (capture.fail_next_begin) return error.PostingCheckpointInFlight;
            if (capture.missing_replay_input) return error.PostingRowBackpressure;
            return testThreadedRuntimeBeginCatchUp(ctx, index);
        }
    }.call;
    const finish = struct {
        fn call(ctx: *anyopaque, index: index_manager_mod.ManagedIndexRef, token: CatchUpSessionToken, sequence: u64, success: bool) !CatchUpFinishResult {
            const capture: *TestThreadedRuntimeCapture = @ptrCast(@alignCast(ctx));
            const result = try testThreadedRuntimeFinishCatchUp(ctx, index, token, sequence, success);
            try std.testing.expect(success);
            try std.testing.expectEqual(1, sequence);
            if (capture.finish_calls.load(.monotonic) == 1) {
                // Publication exhausted WAL space after applying the window.
                // Later admission sees the live builder until it hands off.
                capture.fail_next_begin = true;
                return error.PostingWalTooLarge;
            }
            return result;
        }
    }.call;
    const Outcome = enum { resume_replay, shutdown, persistent_fault };
    for ([_]bool{ false, true }) |deferred| for ([_]Outcome{ .resume_replay, .shutdown, .persistent_fault }) |outcome| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        manager.dense_deferred_source_capture = deferred;
        var capture: TestThreadedRuntimeCapture = .{};
        var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, begin, finish, null, null, &manager, null);
        defer runtime.deinit();
        var name = "dense".*;
        var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 1 };
        defer _ = closeWorkerCatchUpState(&runtime, &worker, null, false) catch {};
        capture.require_capture_worker = &worker;
        // Dispatch the actual publish failure. It must leave the journal
        // prefix available and neither advance nor persist the failed cut.
        try std.testing.expect(workerStep(&worker) != null);
        try std.testing.expectEqual(1, capture.finish_calls.load(.monotonic));
        try std.testing.expect(worker.catch_up_close_failed);
        try std.testing.expectEqual(0, worker.persisted_sequence);
        try std.testing.expectEqual(0, capture.persisted_sequence.load(.monotonic));
        try std.testing.expectEqual(0, capture.truncate_calls.load(.monotonic));
        capture.checkpoint_cursor_opens = 0;
        for (0..80) |turn| {
            // The checkpoint finishes but a backup still owns the fence.
            // Each wait alone exceeds the ordinary failure budget.
            if (turn == 40) {
                capture.fail_next_begin = false;
                capture.publication_fence_busy = true;
            }
            worker.retry_not_before_ns = 0;
            const delay = workerStep(&worker) orelse return error.CheckpointWaitStoppedWorker;
            try std.testing.expect(delay > 0 and delay <= 250);
            try std.testing.expectEqual(1, worker.recoverable_retry_backoff.failures);
            try std.testing.expect(!worker.catch_up_open and worker.replay_cursor == null);
            try std.testing.expectEqual(0, worker.applied_sequence);
            try runtime.failIfUnhealthy();
        }
        try std.testing.expectEqual(1, capture.apply_calls.load(.monotonic));
        try std.testing.expectEqual(@as(usize, @intFromBool(deferred)), capture.checkpoint_cursor_opens);
        if (outcome == .shutdown) {
            // Stop must bypass the outstanding timer without opening a session.
            runtime.beginShutdown();
            try std.testing.expect(workerStep(&worker) == null);
            try std.testing.expect(!worker.dispatch_active and !worker.catch_up_active);
            try std.testing.expectEqual(1, capture.begin_calls.load(.monotonic));
            try std.testing.expectEqual(0, worker.persisted_sequence);
            continue;
        }
        capture.publication_fence_busy = false;
        if (outcome == .persistent_fault) {
            // Drive the genuine failure policy without sleeping for each
            // fresh coalescing interval after the builder finishes.
            runtime.force_catch_up_sequence = 1;
            capture.missing_replay_input = true;
            @import("antfly_test_error_logs").expectErrorLogs(1);
            for (0..40) |_| {
                worker.retry_not_before_ns = 0;
                if (workerStep(&worker) == null) break;
            }
            try std.testing.expectEqualStrings("PostingRowBackpressure", worker.last_error_name.?);
            try std.testing.expect(worker.recoverable_retry_backoff.exhausted());
            try std.testing.expectEqual(0, worker.checkpoint_wait_backoff.failures);
            try std.testing.expectEqual(1, capture.apply_calls.load(.monotonic));
            try std.testing.expectEqual(0, worker.persisted_sequence);
            continue;
        }
        worker.retry_not_before_ns = 0;
        _ = workerStep(&worker);
        try runtime.failIfUnhealthy();
        try std.testing.expectEqual(1, worker.persisted_sequence);
        try std.testing.expectEqual(2, capture.apply_calls.load(.monotonic));
        try std.testing.expectEqual(2, capture.finish_calls.load(.monotonic));
        try std.testing.expectEqual(1, capture.persisted_sequence.load(.monotonic));
        try std.testing.expect(!worker.catch_up_close_failed);
        try std.testing.expectEqual(0, worker.checkpoint_wait_backoff.failures);
        try std.testing.expectEqual(0, worker.recoverable_retry_backoff.failures);
    };
}

test "io threaded dense replay slices preserve record boundaries across a checkpoint handoff" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/record-slices", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    for (1..10) |seq| try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = seq,
        .changed_doc_keys = &.{ "doc:a", "doc:b" },
        .target_hints = &.{.dense_vector},
    });
    for ([_]bool{ false, true }) |share| for ([_]bool{ false, true }) |notify| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        manager.dense_replay_slices = share;
        manager.dense_checkpoint_yield = share;
        manager.dense_deferred_source_capture = true;
        manager.dense_checkpoint_builders.store(1, .release);
        defer manager.dense_checkpoint_builders.store(0, .release);
        var capture: TestThreadedRuntimeCapture = .{ .notify_checkpoint = if (notify) &manager else null };
        var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
        defer runtime.deinit();
        var name = "dense".*;
        var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 1, .persisted_sequence = 1, .target_sequence = 9, .test_record_boundaries = true };
        defer _ = closeWorkerCatchUpState(&runtime, &worker, null, false) catch {};
        capture.require_capture_worker = &worker;
        _ = workerStep(&worker);
        const first: u64 = if (share and !notify) 9 else 2;
        try std.testing.expectEqual(first, worker.persisted_sequence);
        try std.testing.expectEqual(first - 1, capture.apply_calls.load(.monotonic));
        try std.testing.expectEqual(1, capture.finish_calls.load(.monotonic));
        for (0..7) |_| {
            if (worker.applied_sequence == 9) break;
            _ = workerStep(&worker);
        }
        try std.testing.expectEqual(9, worker.applied_sequence);
        try std.testing.expectEqual(9, worker.persisted_sequence);
        try std.testing.expectEqual(8, capture.apply_calls.load(.monotonic));
        const publications: u64 = if (!share) 8 else if (notify) 2 else 1;
        try std.testing.expectEqual(publications, capture.begin_calls.load(.monotonic));
        try std.testing.expectEqual(publications, capture.finish_calls.load(.monotonic));
        try runtime.failIfUnhealthy();
    };
}

test "io threaded dense replay slices share one capture and preserve bootstrap and forced drains" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/dense-slice", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    const keys: [256][]const u8 = @splat("doc:a");
    for (1..49) |sequence| try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = sequence,
        .changed_doc_keys = &keys,
        .target_hints = &.{.dense_vector},
    });
    const oversized: [4096][]const u8 = @splat("doc:b");
    for (49..64) |sequence| try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = sequence,
        .changed_doc_keys = if (sequence == 49) &oversized else &keys,
        .target_hints = &.{.dense_vector},
    });
    for ([_]bool{ false, true }) |enabled| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        manager.dense_replay_slices = enabled;
        manager.dense_deferred_source_capture = true;
        var capture: TestThreadedRuntimeCapture = .{};
        var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
        defer runtime.deinit();
        var name = "dense".*;
        var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 12 };
        defer _ = closeWorkerCatchUpState(&runtime, &worker, null, false) catch {};
        capture.require_capture_worker = &worker;
        _ = workerStep(&worker);
        try std.testing.expectEqual(12, worker.persisted_sequence);
        try std.testing.expectEqual(1, capture.apply_calls.load(.monotonic));
        worker.target_sequence = 48;
        _ = workerStep(&worker);
        try std.testing.expectEqual(48, worker.persisted_sequence);
        try std.testing.expectEqual(@as(u64, if (enabled) 7 else 2), capture.apply_calls.load(.monotonic));
        try std.testing.expectEqual(2, capture.begin_calls.load(.monotonic));
        try std.testing.expectEqual(2, capture.finish_calls.load(.monotonic));
        worker.target_sequence = 50;
        _ = workerStep(&worker);
        try std.testing.expectEqual(@as(u64, if (enabled) 49 else 50), worker.persisted_sequence);
        const before = capture.apply_calls.load(.monotonic);
        worker.target_sequence = 63;
        runtime.forceSequence(63);
        _ = workerStep(&worker);
        try std.testing.expectEqual(63, worker.persisted_sequence);
        try std.testing.expectEqual(before + 1, capture.apply_calls.load(.monotonic));
        try runtime.failIfUnhealthy();
    }
}

test "io threaded dense completion yields a durable prefix without breaking source capture" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/dense-yield", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    const keys: [256][]const u8 = @splat("doc:a");
    for (1..49) |sequence| try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = sequence,
        .changed_doc_keys = &keys,
        .target_hints = &.{.dense_vector},
    });
    const oversized: [4096][]const u8 = @splat("doc:b");
    for (49..51) |sequence| try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = sequence,
        .changed_doc_keys = if (sequence == 49) &oversized else &keys,
        .target_hints = &.{.dense_vector},
    });
    for ([_]bool{ false, true }) |enabled| for ([_]bool{ false, true }) |notify| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        manager.dense_checkpoint_yield = enabled;
        manager.dense_checkpoint_builders.store(1, .release);
        defer manager.dense_checkpoint_builders.store(0, .release);
        manager.dense_deferred_source_capture = true;
        var capture: TestThreadedRuntimeCapture = .{ .notify_checkpoint = if (notify) &manager else null };
        var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
        defer runtime.deinit();
        var name = "dense".*;
        var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 48 };
        defer _ = closeWorkerCatchUpState(&runtime, &worker, null, false) catch {};
        capture.require_capture_worker = &worker;
        _ = workerStep(&worker);
        const adaptive = @import("../../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_DENSE_APPLY_BUDGET");
        const expected: u64 = if (enabled and notify) (if (adaptive) 3 else 12) else 48;
        try std.testing.expectEqual(expected, worker.applied_sequence);
        try std.testing.expectEqual(expected, worker.persisted_sequence);
        try std.testing.expectEqual(1, capture.begin_calls.load(.monotonic));
        try std.testing.expectEqual(1, capture.finish_calls.load(.monotonic));
        const calls: u64 = if (enabled and notify) 1 else if (adaptive) 16 else if (enabled) 4 else 1;
        try std.testing.expectEqual(calls, capture.apply_calls.load(.monotonic));
        if (expected < 48) {
            _ = workerStep(&worker);
            try std.testing.expectEqual(48, worker.persisted_sequence);
            try std.testing.expectEqual(2, capture.finish_calls.load(.monotonic));
        }
        worker.target_sequence = 50;
        _ = workerStep(&worker);
        // The first record may exceed a slice. Do not admit a second slice
        // after that exception, even without another checkpoint completion.
        try std.testing.expectEqual(@as(u64, if (enabled or adaptive) 49 else 50), worker.persisted_sequence);
        if (enabled or adaptive) {
            _ = workerStep(&worker);
            try std.testing.expectEqual(50, worker.persisted_sequence);
        }
        try runtime.failIfUnhealthy();
    };
}

test "io threaded dense apply checks time before a full first capture with no checkpoint" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/first-apply", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    const keys: [256][]const u8 = @splat("doc:a");
    for (1..98) |sequence| try appendTestThreadedRuntimeRecord(&journal, alloc, .{
        .sequence = sequence,
        .changed_doc_keys = &keys,
        .target_hints = &.{.dense_vector},
    });
    for ([_]bool{ false, true }) |slow| {
        var manager = resource_manager_mod.ResourceManager.init(.{});
        defer manager.deinit(alloc);
        manager.dense_deferred_source_capture = true;
        var capture: TestThreadedRuntimeCapture = .{};
        var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
        defer runtime.deinit();
        var name = "dense".*;
        var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 97 };
        defer _ = closeWorkerCatchUpState(&runtime, &worker, null, false) catch {};
        capture.require_capture_worker = &worker;
        // Force expiry after one group even on a coarse monotonic clock.
        worker.test_dense_apply_ns = if (slow) 0 else std.math.maxInt(u64);
        // Producer pressure requests an urgent prefix, not full visibility.
        // The replay target can already be much further ahead.
        runtime.prioritizeBacklog(16);
        try std.testing.expectEqual(16, runtime.backlog_pressure_sequence);
        try std.testing.expectEqual(0, runtime.force_catch_up_sequence);
        _ = workerStep(&worker);
        // 32 slices of 781 items each fit 96 complete 256-item records.
        if (slow and worker.persisted_sequence > 3) return error.UnboundedFirstCapture;
        try std.testing.expectEqual(@as(u64, if (slow) 3 else 96), worker.persisted_sequence);
        try std.testing.expectEqual(worker.persisted_sequence, worker.applied_sequence);
        try std.testing.expectEqual(1, capture.begin_calls.load(.monotonic));
        try std.testing.expectEqual(1, capture.finish_calls.load(.monotonic));
        runtime.forceSequence(97);
        runtime.prioritizeBacklog(32);
        _ = workerStep(&worker);
        try std.testing.expectEqual(97, worker.persisted_sequence);
        try std.testing.expectEqual(2, capture.finish_calls.load(.monotonic));
        try runtime.failIfUnhealthy();
    }
}

test "io threaded dense apply budget respects complete records and catches up" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(alloc, ".zig-cache/tmp/{s}/dense-budget", .{tmp.sub_path}, 0);
    defer alloc.free(path);
    var journal = try change_journal_mod.Journal.open(path, testThreadedRuntimeJournalOpenOptions());
    defer journal.close();
    // Repeat keys deliberately. Window admission charges input items before
    // deduplication. An oversized first record must still make progress.
    const keys: [256][]const u8 = @splat("doc:a");
    const oversized: [2048][]const u8 = @splat("doc:b");
    for (1..98) |sequence| {
        try appendTestThreadedRuntimeRecord(&journal, alloc, .{
            .sequence = sequence,
            .changed_doc_keys = if (sequence == 4) &oversized else &keys,
            .target_hints = &.{ .dense_vector, .full_text },
        });
    }
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(alloc);
    var capture: TestThreadedRuntimeCapture = .{};
    var runtime = try DerivedRuntime.init(alloc, replay_source_mod.Source.fromJournal(&journal), &capture, testThreadedRuntimeApply, testThreadedRuntimePersist, testThreadedRuntimeTruncate, testThreadedRuntimeBeginCatchUp, testThreadedRuntimeFinishCatchUp, null, null, &manager, null);
    defer runtime.deinit();
    var name = "dense".*;
    var worker: Worker = .{ .runtime = &runtime, .name = &name, .kind = .{ .name = &name, .kind = .dense_vector }, .applied_sequence = 0, .persisted_sequence = 0, .target_sequence = 97 };
    defer _ = closeWorkerCatchUpState(&runtime, &worker, null, false) catch {};
    worker.dense_apply_budget.observe(25_000, 97 * 256, 79 * std.time.ns_per_s);
    const adaptive = @import("../../dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_DENSE_APPLY_BUDGET");
    _ = workerStep(&worker);
    // No builder is registered. Even with checkpoint yielding enabled
    // the full 25,000-item window must still fit the original 90 records.
    const prefix: u64 = if (adaptive) 3 else 90;
    try std.testing.expectEqual(prefix, worker.applied_sequence);
    try std.testing.expectEqual(prefix, worker.persisted_sequence);
    if (adaptive) {
        _ = workerStep(&worker);
        try std.testing.expectEqual(@as(u64, 4), worker.applied_sequence);
    }
    runtime.force_catch_up_sequence = 97;
    _ = workerStep(&worker);
    try std.testing.expectEqual(@as(u64, 97), worker.applied_sequence);
    try std.testing.expectEqual(@as(u64, 97), worker.persisted_sequence);
    try runtime.failIfUnhealthy();
}

// Keep the ordinary read path lock-free when no worker is blocked.
fn setCapacityBlocked(worker: *Worker, blocked: bool) void {
    if (!blocked) worker.capacity_wait_backoff.reset();
    const previous = worker.capacity_state.load(.monotonic);
    // Give a transient reservation conflict one retry. Rebuilding a large
    // postings run on every probe can cost seconds. Synchronous waiters
    // must not inherit the background worker's entire retry budget.
    const state: @TypeOf(previous) = if (!blocked) .ready else if (previous == .ready) .waiting else .stalled;
    if (previous == state) return;
    worker.capacity_state.store(state, .release);
    if ((previous != .ready) == blocked) return;
    if (blocked) {
        _ = worker.runtime.capacity_blocks.fetchAdd(1, .release);
    } else {
        _ = worker.runtime.capacity_blocks.fetchSub(1, .release);
    }
}
