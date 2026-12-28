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
const Allocator = std.mem.Allocator;
const replay_source_mod = @import("replay_source.zig");
const derived_types = @import("derived_types.zig");
const wal_trace = @import("../../write_amplification_trace.zig");
const backlog_tracker_mod = @import("backlog_tracker.zig");
const resource_manager_mod = @import("../../resource_manager.zig");
const runtime_backend = @import("../../runtime_backend.zig");
const background_runtime_mod = @import("../../background_runtime.zig");
const index_manager_mod = @import("../catalog/index_manager.zig");
const types = @import("../types.zig");

pub const VisibilityWait = runtime_types.VisibilityWait;
pub const WorkerActivation = runtime_types.WorkerActivation;

const runtime_types = @import("runtime_types.zig");
const derived_worker = @import("derived_worker.zig");
const io_threaded_runtime_mod = @import("io_threaded_runtime.zig");

pub const ApplyFn = runtime_types.ApplyFn;
pub const PersistFn = runtime_types.PersistFn;
pub const PersistBatchFn = runtime_types.PersistBatchFn;
pub const PersistSnapshotArg = runtime_types.PersistSnapshotArg;
pub const TruncateFn = runtime_types.TruncateFn;
pub const BeginCatchUpFn = runtime_types.BeginCatchUpFn;
pub const FinishCatchUpFn = runtime_types.FinishCatchUpFn;
pub const CanAdvanceToTargetFn = runtime_types.CanAdvanceToTargetFn;
pub const AppliedSequenceAdvancedFn = runtime_types.AppliedSequenceAdvancedFn;
pub const RuntimeError = runtime_types.RuntimeError;
pub const CatchUpSessionToken = runtime_types.CatchUpSessionToken;
pub const CatchUpFinishResult = runtime_types.CatchUpFinishResult;
pub const BacklogAdmission = backlog_tracker_mod.Tracker.Admission;

pub const Backend = runtime_backend.Backend;

pub const Config = struct {
    backend: Backend = runtime_backend.defaultExecutorBackend(),
};

pub const Executor = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    // In workerless mode the caller drives the journal. Use the same
    // single-consumer discipline from cursor selection through persistence
    // that a worker provides. This never guards primary writes or readers.
    caller_replay: @import("../apply_rw_lock.zig").ApplyRwLock = .{},

    pub const ReplayLease = struct {
        executor: ?*Executor = null,

        pub fn release(self: *@This()) void {
            const executor = self.executor orelse return;
            self.executor = null;
            executor.caller_replay.unlockExclusive();
        }
    };

    pub fn claimCallerReplay(self: *Executor, wait: VisibilityWait, restore: ?types.RepairCancelCheck) !ReplayLease {
        if (self.hasWorkers()) return .{};
        const Control = struct {
            wait: VisibilityWait,
            restore: ?types.RepairCancelCheck,

            fn check(this: @This()) !void {
                if (this.restore) |check_restore| if (check_restore.requested()) return error.Canceled;
                try this.wait.check();
            }

            pub fn isCancelled(this: @This()) bool {
                this.check() catch return true;
                return false;
            }
        };
        const control = Control{ .wait = wait, .restore = restore };
        try control.check();
        if (!self.caller_replay.tryLockExclusive()) {
            if (comptime builtin.os.tag == .freestanding or builtin.single_threaded) return error.ResourceTemporarilyUnavailable;
            try self.acquireContendedCallerReplay(control);
        }
        errdefer self.caller_replay.unlockExclusive();
        try control.check();
        return .{ .executor = self };
    }

    fn acquireContendedCallerReplay(self: *Executor, control: anytype) !void {
        const io = self.caller_replay.io orelse std.Io.Threaded.global_single_threaded.io();
        self.caller_replay.lockExclusiveIo(io, @as(?@TypeOf(control), control)) catch |err| switch (err) {
            error.Cancelled => {
                try control.check();
                return error.Canceled;
            },
            else => return err,
        };
    }

    const VTable = struct {
        begin_shutdown: *const fn (ptr: *anyopaque) void,
        deinit: *const fn (ptr: *anyopaque, alloc: Allocator) void,
        has_workers: *const fn (ptr: *anyopaque) bool,
        fail_if_unhealthy: *const fn (ptr: *anyopaque) anyerror!void,
        add_worker: *const fn (ptr: *anyopaque, name: []const u8, kind: index_manager_mod.ManagedIndexRef, applied_sequence: u64) anyerror!void,
        pause_worker: *const fn (ptr: *anyopaque, name: []const u8) anyerror!bool,
        paused_worker_covers: *const fn (ptr: *anyopaque, name: []const u8, sequence: u64) bool,
        resume_worker: *const fn (ptr: *anyopaque, name: []const u8, replacement: ?WorkerActivation) void,
        remove_worker: *const fn (ptr: *anyopaque, name: []const u8) void,
        capacity_blocked: ?*const fn (*anyopaque, []const u8) bool = null,
        applied_sequence: *const fn (ptr: *anyopaque, name: []const u8) ?u64,
        adopt_durable_progress: *const fn (*anyopaque, []const u8, u64) bool,
        advance_applied_sequence_if_contiguous: *const fn (ptr: *anyopaque, name: []const u8, sequence: u64) bool,
        fast_forward_applied_sequence: *const fn (ptr: *anyopaque, name: []const u8, expected: u64, sequence: u64) bool,
        snapshot_stats: *const fn (ptr: *anyopaque) types.DerivedWorkerStats,
        request_sequence: *const fn (ptr: *anyopaque, sequence: u64) void,
        request_indexes: *const fn (ptr: *anyopaque, sequence: u64, index_names: []const []const u8) void,
        notify_sequence: *const fn (ptr: *anyopaque, sequence: u64) void,
        notify_indexes: *const fn (ptr: *anyopaque, sequence: u64, index_names: []const []const u8) void,
        notify_except_kind: *const fn (ptr: *anyopaque, sequence: u64, excluded_kind: types.IndexKind) void,
        force_sequence: *const fn (ptr: *anyopaque, sequence: u64) void,
        prioritize_backlog: *const fn (ptr: *anyopaque, sequence: u64) void,
        admit_backlog_bytes: *const fn (ptr: *anyopaque, bytes: u64) anyerror!BacklogAdmission,
        commit_backlog_admission: *const fn (ptr: *anyopaque, sequence: u64, admission: *BacklogAdmission) void,
        track_backlog_bytes: *const fn (ptr: *anyopaque, sequence: u64, bytes: u64) anyerror!void,
        backlog_throttle_target_sequence: *const fn (ptr: *anyopaque) ?u64,
        release_backlog_through: *const fn (ptr: *anyopaque, sequence: u64) void,
        wait_for_all: *const fn (ptr: *anyopaque, sequence: u64, wait: VisibilityWait) anyerror!void,
        wait_for_indexes: *const fn (ptr: *anyopaque, sequence: u64, index_names: []const []const u8, wait: VisibilityWait) anyerror!void,
    };

    /// Close worker admission and wake idle workers without joining them.
    /// Owners use this phase before shutting down dependencies that an active
    /// publisher may currently be waiting on.
    pub fn beginShutdown(self: *Executor) void {
        self.vtable.begin_shutdown(self.ptr);
    }

    pub fn deinit(self: *Executor, alloc: Allocator) void {
        self.vtable.deinit(self.ptr, alloc);
        self.* = undefined;
    }

    pub fn hasWorkers(self: *Executor) bool {
        return self.vtable.has_workers(self.ptr);
    }

    pub fn failIfUnhealthy(self: *Executor) !void {
        return try self.vtable.fail_if_unhealthy(self.ptr);
    }

    /// Primary durability does not require a healthy secondary-index worker.
    /// Journal/backlog admission still bounds debt; index visibility requests
    /// fail closed before committing if their derived runtime is unhealthy.
    pub fn checkSyncLevelHealth(self: *Executor, level: types.SyncLevel) !void {
        switch (level) {
            .full_text, .full_index => try self.failIfUnhealthy(),
            .propose, .write, .enrichments => {},
        }
    }

    pub fn addWorker(self: *Executor, name: []const u8, kind: index_manager_mod.ManagedIndexRef, applied_sequence: u64) !void {
        return try self.vtable.add_worker(self.ptr, name, kind, applied_sequence);
    }

    /// Drain execution without releasing the registration or replay watermark.
    /// The structural owner must resume it or remove it after catalog commit.
    pub fn pauseWorker(self: *Executor, name: []const u8) !bool {
        return try self.vtable.pause_worker(self.ptr, name);
    }

    /// A registration can change after a visibility barrier and before the
    /// structural owner pauses it. Verify the durable cursor of that owner.
    pub fn pausedWorkerCovers(self: *Executor, name: []const u8, sequence: u64) bool {
        return self.vtable.paused_worker_covers(self.ptr, name, sequence);
    }

    /// Rollback reuses the existing registration and never allocates.
    pub fn resumeWorker(self: *Executor, name: []const u8) void {
        self.vtable.resume_worker(self.ptr, name, null);
    }

    pub fn resumeRepairedWorker(self: *Executor, name: []const u8, replacement: ?WorkerActivation) void {
        self.vtable.resume_worker(self.ptr, name, replacement);
    }

    pub fn removeWorker(self: *Executor, name: []const u8) void {
        self.vtable.remove_worker(self.ptr, name);
    }

    pub fn capacityBlocked(self: *Executor, name: []const u8) bool {
        const check = self.vtable.capacity_blocked orelse return false;
        return check(self.ptr, name);
    }

    pub fn appliedSequence(self: *Executor, name: []const u8) ?u64 {
        return self.vtable.applied_sequence(self.ptr, name);
    }

    /// WS4 phase 2: fast-forward a worker's in-memory applied sequence to
    /// `sequence` without a journal scan, when an inline publication has
    /// just durably installed `name`'s effects for `sequence` in the
    /// primary write's own native transaction. Returns `false` (safe
    /// no-op) whenever there is no worker for `name`, or the worker is
    /// not exactly caught up to `sequence - 1`, in which case its own
    /// catch-up path remains the only way forward for the gap.
    /// Only for a proven durable peer publication of an installed index.
    pub fn adoptDurableProgress(self: *Executor, name: []const u8, sequence: u64) bool {
        return self.vtable.adopt_durable_progress(self.ptr, name, sequence);
    }

    pub fn advanceAppliedSequenceIfContiguous(self: *Executor, name: []const u8, sequence: u64) bool {
        return self.vtable.advance_applied_sequence_if_contiguous(self.ptr, name, sequence);
    }

    /// Moves a worker that has applied exactly `expected` straight to
    /// `sequence`, when the caller proved no record in between has work
    /// for it. False (no change) when the worker moved meanwhile.
    pub fn fastForwardAppliedSequence(self: *Executor, name: []const u8, expected: u64, sequence: u64) bool {
        return self.vtable.fast_forward_applied_sequence(self.ptr, name, expected, sequence);
    }

    pub fn snapshotStats(self: *Executor) types.DerivedWorkerStats {
        return self.vtable.snapshot_stats(self.ptr);
    }

    pub fn requestSequence(self: *Executor, sequence: u64) void {
        self.vtable.request_sequence(self.ptr, sequence);
    }
    pub fn requestIndexes(self: *Executor, sequence: u64, names: []const []const u8) void {
        self.vtable.request_indexes(self.ptr, sequence, names);
    }

    pub fn notifySequence(self: *Executor, sequence: u64) void {
        self.vtable.notify_sequence(self.ptr, sequence);
    }

    pub fn notifyIndexes(self: *Executor, sequence: u64, index_names: []const []const u8) void {
        self.vtable.notify_indexes(self.ptr, sequence, index_names);
    }

    pub fn notifyExceptKind(self: *Executor, sequence: u64, excluded_kind: types.IndexKind) void {
        self.vtable.notify_except_kind(self.ptr, sequence, excluded_kind);
    }

    pub fn prioritizeBacklog(self: *Executor, sequence: u64) void {
        self.vtable.prioritize_backlog(self.ptr, sequence);
    }

    pub fn forceSequence(self: *Executor, sequence: u64) void {
        self.vtable.force_sequence(self.ptr, sequence);
    }

    pub fn trackBacklogBytes(self: *Executor, sequence: u64, bytes: u64) !void {
        return try self.vtable.track_backlog_bytes(self.ptr, sequence, bytes);
    }

    pub fn admitBacklogBytes(self: *Executor, bytes: u64) !BacklogAdmission {
        return try self.vtable.admit_backlog_bytes(self.ptr, bytes);
    }

    pub fn commitBacklogAdmission(self: *Executor, sequence: u64, admission: *BacklogAdmission) void {
        self.vtable.commit_backlog_admission(self.ptr, sequence, admission);
    }

    pub fn backlogThrottleTargetSequence(self: *Executor) ?u64 {
        return self.vtable.backlog_throttle_target_sequence(self.ptr);
    }

    pub fn releaseBacklogThrough(self: *Executor, sequence: u64) void {
        self.vtable.release_backlog_through(self.ptr, sequence);
    }

    pub fn waitForAll(self: *Executor, sequence: u64) !void {
        return try self.waitForAllWithVisibilityWait(sequence, .{});
    }

    pub fn waitForAllWithVisibilityWait(self: *Executor, sequence: u64, wait: VisibilityWait) !void {
        return try self.vtable.wait_for_all(self.ptr, sequence, wait);
    }

    pub fn waitForIndexes(self: *Executor, sequence: u64, index_names: []const []const u8) !void {
        return try self.waitForIndexesWithVisibilityWait(sequence, index_names, .{});
    }

    pub fn waitForIndexesWithVisibilityWait(self: *Executor, sequence: u64, index_names: []const []const u8, wait: VisibilityWait) !void {
        return try self.vtable.wait_for_indexes(self.ptr, sequence, index_names, wait);
    }
};

pub fn init(
    alloc: Allocator,
    config: Config,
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
    backend_runtime: ?*background_runtime_mod.BackendRuntime,
    persist_batch_fn: ?runtime_types.PersistBatchFn,
) !Executor {
    try runtime_backend.ensureExecutorBackendAvailable(config.backend);
    return switch (config.backend) {
        .manual => try initManual(alloc, replay_source, ctx, apply_fn, persist_fn, truncate_fn, begin_catch_up_fn, finish_catch_up_fn, can_advance_to_target_fn, applied_sequence_advanced_fn, resource_manager, persist_batch_fn),
        .io_threaded => try initIoThreaded(alloc, replay_source, ctx, apply_fn, persist_fn, truncate_fn, begin_catch_up_fn, finish_catch_up_fn, can_advance_to_target_fn, applied_sequence_advanced_fn, resource_manager, backend_runtime, persist_batch_fn),
    };
}

const ManualWorker = struct {
    name: []u8,
    kind: index_manager_mod.ManagedIndexRef,
    applied_sequence: u64,
    persisted_sequence: u64,
    target_sequence: u64,
    paused: bool = false,
};

const ManualRuntime = struct {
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
    backlog: backlog_tracker_mod.Tracker,
    backlog_mutex: std.atomic.Mutex = .unlocked,
    workers: std.ArrayListUnmanaged(ManualWorker) = .empty,

    pub fn deinit(self: *ManualRuntime) void {
        for (self.workers.items) |*worker| {
            self.alloc.free(worker.name);
        }
        self.backlog.deinit(self.alloc);
        self.workers.deinit(self.alloc);
        self.* = undefined;
    }

    fn hasWorkers(self: *ManualRuntime) bool {
        return self.workers.items.len > 0;
    }

    fn failIfUnhealthy(_: *ManualRuntime) !void {}

    fn addWorker(self: *ManualRuntime, name: []const u8, kind: index_manager_mod.ManagedIndexRef, applied_sequence: u64) !void {
        try self.workers.ensureUnusedCapacity(self.alloc, 1);
        self.workers.appendAssumeCapacity(.{
            .name = try self.alloc.dupe(u8, name),
            .kind = .{
                .name = undefined,
                .kind = kind.kind,
            },
            .applied_sequence = applied_sequence,
            .persisted_sequence = applied_sequence,
            .target_sequence = applied_sequence,
        });
        self.workers.items[self.workers.items.len - 1].kind.name = self.workers.items[self.workers.items.len - 1].name;
    }

    fn pauseWorker(self: *ManualRuntime, name: []const u8) !bool {
        for (self.workers.items) |*worker| {
            if (!std.mem.eql(u8, worker.name, name)) continue;
            if (worker.paused) return error.DerivedWorkerAlreadyPaused;
            worker.paused = true;
            return true;
        }
        return false;
    }

    fn resumeWorker(self: *ManualRuntime, name: []const u8, replacement: ?WorkerActivation) void {
        for (self.workers.items) |*worker| {
            if (!std.mem.eql(u8, worker.name, name)) continue;
            if (replacement) |generation| {
                worker.applied_sequence = generation.sequence;
                worker.persisted_sequence = if (generation.checkpoint_saved) generation.sequence else 0;
                worker.target_sequence = @max(worker.target_sequence, generation.sequence);
            }
            worker.paused = false;
        }
    }

    fn removeWorker(self: *ManualRuntime, name: []const u8) void {
        const idx = for (self.workers.items, 0..) |worker, i| {
            if (std.mem.eql(u8, worker.name, name)) break i;
        } else return;
        var worker = self.workers.orderedRemove(idx);
        self.alloc.free(worker.name);
        worker = undefined;
    }

    fn appliedSequence(self: *ManualRuntime, name: []const u8) ?u64 {
        for (self.workers.items) |worker| {
            if (std.mem.eql(u8, worker.name, name)) return worker.applied_sequence;
        }
        return null;
    }

    /// See `DerivedRuntime.advanceAppliedSequenceIfContiguous` (io_threaded_runtime.zig)
    /// for the safety argument; this manual backend mirrors it exactly.
    fn advanceAppliedSequenceIfContiguous(self: *ManualRuntime, name: []const u8, sequence: u64) bool {
        if (sequence == 0) return false;
        return self.fastForwardAppliedSequence(name, sequence - 1, sequence);
    }

    fn fastForwardAppliedSequence(self: *ManualRuntime, name: []const u8, expected: u64, sequence: u64) bool {
        for (self.workers.items) |*worker| {
            if (!std.mem.eql(u8, worker.name, name)) continue;
            if (worker.applied_sequence != expected or sequence < expected) return false;
            worker.applied_sequence = sequence;
            worker.target_sequence = @max(worker.target_sequence, sequence);
            return true;
        }
        return false;
    }

    fn adoptDurableProgress(self: *ManualRuntime, name: []const u8, sequence: u64) bool {
        for (self.workers.items) |*worker| {
            if (!std.mem.eql(u8, worker.name, name)) continue;
            // Inline publications and no-work advances can leave the local
            // worker ahead of the authoritative persisted replay watermark.
            if (worker.paused) return worker.applied_sequence >= sequence;
            worker.applied_sequence = @max(worker.applied_sequence, sequence);
            worker.persisted_sequence = @max(worker.persisted_sequence, sequence);
            worker.target_sequence = @max(worker.target_sequence, sequence);
            return true;
        }
        return false;
    }

    fn snapshotStats(self: *ManualRuntime) types.DerivedWorkerStats {
        var stats = types.DerivedWorkerStats{
            .workers = @intCast(self.workers.items.len),
        };
        for (self.workers.items) |worker| {
            const lag = worker.target_sequence -| worker.applied_sequence;
            if (lag > 0) stats.workers_with_replay_debt += 1;
            stats.max_replay_lag_sequences = @max(stats.max_replay_lag_sequences, lag);
        }
        return stats;
    }

    fn notifySequence(self: *ManualRuntime, sequence: u64) void {
        for (self.workers.items) |*worker| {
            worker.target_sequence = @max(worker.target_sequence, sequence);
        }
    }

    fn notifyIndexes(self: *ManualRuntime, sequence: u64, index_names: []const []const u8) void {
        for (self.workers.items) |*worker| {
            if (!indexNameInList(worker.name, index_names)) continue;
            worker.target_sequence = @max(worker.target_sequence, sequence);
        }
    }

    fn notifyExceptKind(self: *ManualRuntime, sequence: u64, excluded_kind: types.IndexKind) void {
        for (self.workers.items) |*worker| {
            if (worker.kind.kind == excluded_kind) continue;
            worker.target_sequence = @max(worker.target_sequence, sequence);
        }
    }

    fn forceSequence(self: *ManualRuntime, sequence: u64) void {
        self.notifySequence(sequence);
    }

    fn trackBacklogBytes(self: *ManualRuntime, sequence: u64, bytes: u64) !void {
        @import("antfly_platform").sync.lockYielding(&self.backlog_mutex);
        defer self.backlog_mutex.unlock();
        return try self.backlog.track(self.alloc, sequence, bytes);
    }

    fn admitBacklogBytes(self: *ManualRuntime, bytes: u64) !BacklogAdmission {
        @import("antfly_platform").sync.lockYielding(&self.backlog_mutex);
        defer self.backlog_mutex.unlock();
        return try self.backlog.admit(self.alloc, bytes);
    }

    fn commitBacklogAdmission(self: *ManualRuntime, sequence: u64, admission: *BacklogAdmission) void {
        @import("antfly_platform").sync.lockYielding(&self.backlog_mutex);
        defer self.backlog_mutex.unlock();
        self.backlog.commitAdmission(sequence, admission);
    }

    fn backlogThrottleTargetSequence(self: *ManualRuntime) ?u64 {
        @import("antfly_platform").sync.lockYielding(&self.backlog_mutex);
        defer self.backlog_mutex.unlock();
        return self.backlog.throttleTargetSequence();
    }

    fn releaseBacklogThrough(self: *ManualRuntime, sequence: u64) void {
        @import("antfly_platform").sync.lockYielding(&self.backlog_mutex);
        defer self.backlog_mutex.unlock();
        self.backlog.releaseThrough(sequence);
    }

    fn canAdvanceToTarget(self: *ManualRuntime, worker: *ManualWorker, from_sequence: u64, target_sequence: u64, replayed_through_sequence: u64) !bool {
        if (self.can_advance_to_target_fn) |callback| {
            return try callback(self.ctx, worker.kind, from_sequence, target_sequence, replayed_through_sequence);
        }
        return true;
    }

    const CatchUpResult = struct {
        stats: derived_worker.CatchUpStats,
        token: CatchUpSessionToken,
    };

    fn catchUpWorker(self: *ManualRuntime, worker: *ManualWorker, sequence: u64) !CatchUpResult {
        wal_trace.recordOp(.derived_worker_turn);
        const token = if (self.begin_catch_up_fn) |begin_catch_up|
            try begin_catch_up(self.ctx, worker.kind)
        else
            CatchUpSessionToken{};
        var catch_up_open = true;
        errdefer {
            if (catch_up_open) if (self.finish_catch_up_fn) |finish_catch_up| {
                _ = finish_catch_up(self.ctx, worker.kind, token, worker.applied_sequence, false) catch {};
            };
        }
        const ApplySession = struct {
            runtime: *ManualRuntime,
            token: CatchUpSessionToken,

            fn apply(ptr: *anyopaque, batch: derived_types.DerivedBatch, index_ref: index_manager_mod.ManagedIndexRef) anyerror!bool {
                const session: *@This() = @ptrCast(@alignCast(ptr));
                return session.runtime.apply_fn(session.runtime.ctx, batch, index_ref, session.token);
            }
        };
        var session = ApplySession{ .runtime = self, .token = token };
        const stats = try derived_worker.catchUpIndexWithOptions(
            self.alloc,
            self.replay_source,
            worker.kind,
            worker.applied_sequence,
            &session,
            ApplySession.apply,
            .{
                .resource_manager = self.backlog.resource_manager,
                .target_sequence = sequence,
            },
        );
        catch_up_open = false;
        return .{ .stats = stats, .token = token };
    }

    fn waitForAll(self: *ManualRuntime, sequence: u64, wait: VisibilityWait) !void {
        return self.waitForVisibility(sequence, null, wait);
    }

    fn waitForIndexes(self: *ManualRuntime, sequence: u64, index_names: []const []const u8, wait: VisibilityWait) !void {
        if (index_names.len == 0) return;
        return self.waitForVisibility(sequence, index_names, wait);
    }

    fn persistThrough(self: *ManualRuntime, worker: *ManualWorker, sequence: u64, wait: VisibilityWait) !void {
        while (true) {
            try wait.check();
            if (try self.persist_fn(self.ctx, worker.name, sequence, true)) break;
            std.atomic.spinLoopHint();
        }
        worker.persisted_sequence = sequence;
    }

    fn replayThrough(self: *ManualRuntime, worker: *ManualWorker, sequence: u64, wait: VisibilityWait) !void {
        // The last applicable record can precede the requested fence. Close
        // its session before proving the remaining suffix in a fresh pass.
        while (worker.applied_sequence < sequence) {
            try wait.check();
            const result = try self.catchUpWorker(worker, sequence);
            var session_open = true;
            defer {
                if (session_open) if (self.finish_catch_up_fn) |finish_catch_up| {
                    _ = finish_catch_up(self.ctx, worker.kind, result.token, worker.applied_sequence, false) catch {};
                };
            }
            const stats = result.stats;
            try wait.check();
            const caught_up_sequence = if (stats.appliedSequenceAdvance(worker.applied_sequence)) |applied_sequence|
                applied_sequence
            else if (stats.shouldTryTargetAdvance(worker.applied_sequence, sequence) and
                try self.canAdvanceToTarget(worker, worker.applied_sequence, sequence, stats.targetAdvanceFromSequence(worker.applied_sequence, sequence)))
                sequence
            else
                worker.applied_sequence;
            session_open = false;
            const finish_result = if (self.finish_catch_up_fn) |finish_catch_up|
                try finish_catch_up(self.ctx, worker.kind, result.token, caught_up_sequence, true)
            else
                CatchUpFinishResult{};
            // A missing producer or readiness proof needs another owner to
            // make progress. A manual caller cannot wait on its own thread.
            if (caught_up_sequence <= worker.applied_sequence) return error.EnrichmentRetryInProgress;
            if (finish_result.applied_sequence_persisted)
                worker.persisted_sequence = caught_up_sequence
            else
                try self.persistThrough(worker, caught_up_sequence, wait);
            worker.applied_sequence = caught_up_sequence;
            if (worker.kind.kind == .dense_vector) {
                if (self.backlog.resource_manager) |manager|
                    manager.noteDenseReplayAdvance(caught_up_sequence, worker.target_sequence);
            }
            if (self.applied_sequence_advanced_fn) |callback| callback(self.ctx, worker.name, caught_up_sequence);
        }
    }

    fn waitForVisibility(self: *ManualRuntime, sequence: u64, selection: ?[]const []const u8, wait: VisibilityWait) !void {
        for (self.workers.items) |*worker| {
            if (selection) |names| if (!indexNameInList(worker.name, names)) continue;
            worker.target_sequence = @max(worker.target_sequence, sequence);
            if (worker.paused) return error.DerivedWorkerPaused;
            try wait.check();
            try self.replayThrough(worker, sequence, wait);
            // An inline advance or a failed post-swap checkpoint can
            // leave the live cursor ahead even without work to replay.
            if (worker.persisted_sequence < worker.applied_sequence)
                try self.persistThrough(worker, worker.applied_sequence, wait);
        }

        try wait.check();
        const floor = computeMinPersisted(self.workers.items);
        if (floor > 0) {
            try self.truncate_fn(self.ctx, floor);
            self.releaseBacklogThrough(floor);
        }
    }
};

fn indexNameInList(name: []const u8, index_names: []const []const u8) bool {
    for (index_names) |candidate| {
        if (std.mem.eql(u8, name, candidate)) return true;
    }
    return false;
}

fn computeMinPersisted(workers: []const ManualWorker) u64 {
    if (workers.len == 0) return 0;
    var floor: u64 = std.math.maxInt(u64);
    for (workers) |worker| floor = @min(floor, worker.persisted_sequence);
    return floor;
}

test "statement repair manual visibility requires coverage of the requested suffix" {
    const journal_mod = @import("change_journal.zig");
    const Probe = struct {
        allow: bool = false,
        checks: usize = 0,
        saved: u64 = 0,
        retired: u64 = 0,

        fn apply(_: *anyopaque, _: derived_types.DerivedBatch, _: index_manager_mod.ManagedIndexRef, _: CatchUpSessionToken) !bool {
            return true;
        }
        fn coverage(raw: *anyopaque, _: index_manager_mod.ManagedIndexRef, from: u64, target: u64, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(1, from);
            try std.testing.expectEqual(2, target);
            self.checks += 1;
            return self.allow;
        }
        fn persist(raw: *anyopaque, _: []const u8, sequence: u64, _: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.saved = sequence;
            return true;
        }
        fn truncate(raw: *anyopaque, sequence: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(sequence <= self.saved);
            self.retired = sequence;
        }
    };
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrintSentinel(a, ".zig-cache/tmp/{s}/manual-visibility", .{tmp.sub_path}, 0);
    defer a.free(path);
    var journal = try journal_mod.Journal.open(path, .{ .backend = .lsm_memory, .lsm_options = .{ .wal_enabled = false } });
    defer journal.close();
    const payload = try journal_mod.encodeRecord(a, .{ .sequence = 1, .changed_doc_keys = &.{"a"}, .target_hints = &.{.full_text} });
    defer a.free(payload);
    _ = try journal.appendOpaque(payload);
    var probe: Probe = .{};
    var executor = try initManual(a, replay_source_mod.Source.fromJournal(&journal), &probe, Probe.apply, Probe.persist, Probe.truncate, null, null, Probe.coverage, null, null, null);
    defer executor.deinit(a);
    try executor.addWorker("text", .{ .name = "text", .kind = .full_text }, 0);
    executor.requestSequence(3);
    try std.testing.expectError(error.EnrichmentRetryInProgress, executor.waitForIndexes(2, &.{"text"}));
    try std.testing.expectEqual(1, probe.checks);
    try std.testing.expectEqual(1, probe.saved);
    try std.testing.expectEqual(1, executor.appliedSequence("text").?);
    try std.testing.expectError(error.EnrichmentRetryInProgress, executor.waitForAll(2));
    try std.testing.expectEqual(0, probe.retired);
    probe.allow = true;
    try executor.waitForAll(2);
    try std.testing.expectEqual(2, executor.appliedSequence("text").?);
    try std.testing.expectEqual(2, probe.saved);
    try std.testing.expectEqual(2, probe.retired);
    try std.testing.expectEqual(1, executor.snapshotStats().max_replay_lag_sequences);
}

test "statement repair manual barriers require a durable checkpoint after a sealed generation swap" {
    const Probe = struct {
        attempts: usize = 0,
        saved: u64 = 0,
        floor: u64 = 0,
        fn persist(raw: *anyopaque, name: []const u8, sequence: u64, force: bool) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(force);
            try std.testing.expectEqualStrings("text", name);
            self.attempts += 1;
            if (self.attempts == 1) return error.InjectedCheckpointFailure;
            self.saved = sequence;
            return true;
        }
        fn truncate(raw: *anyopaque, sequence: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(sequence <= self.saved);
            self.floor = sequence;
        }
    };
    var probe: Probe = .{};
    const a = std.testing.allocator;
    var executor = try initManual(a, undefined, &probe, undefined, Probe.persist, Probe.truncate, null, null, null, null, null, null);
    defer executor.deinit(a);
    try executor.addWorker("text", .{ .name = "text", .kind = .full_text }, 4);
    try executor.addWorker("other", .{ .name = "other", .kind = .full_text }, 12);

    try std.testing.expect(try executor.pauseWorker("text"));
    executor.resumeRepairedWorker("text", .{ .sequence = 7 });
    try executor.waitForIndexes(7, &.{"other"});
    try std.testing.expectEqual(0, probe.attempts);
    try std.testing.expectEqual(0, probe.floor);
    try std.testing.expectError(error.InjectedCheckpointFailure, executor.waitForIndexes(7, &.{"text"}));
    try executor.waitForIndexes(7, &.{"other"});
    try std.testing.expectEqual(0, probe.floor);
    try executor.waitForAll(7);
    try std.testing.expectEqual(7, probe.floor);
    try executor.waitForIndexes(7, &.{"text"});
    try std.testing.expectEqual(2, probe.attempts);

    try std.testing.expect(executor.fastForwardAppliedSequence("text", 7, 9));
    try executor.waitForIndexes(9, &.{"other"});
    try std.testing.expectEqual(7, probe.floor);
    try executor.waitForIndexes(9, &.{"text"});
    try std.testing.expectEqual(9, probe.floor);
    try std.testing.expect(try executor.pauseWorker("text"));
    probe.saved = 11;
    executor.resumeRepairedWorker("text", .{ .sequence = 11, .checkpoint_saved = true });
    try executor.waitForAll(11);
    try std.testing.expectEqual(11, probe.floor);
    try std.testing.expectEqual(3, probe.attempts);
}

fn initManual(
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
) !Executor {
    // ManualRuntime interleaves each worker's own persist call with that
    // worker's catch-up work (see `waitForIndexes`/`waitForAll` above), so
    // there is no "collect every consumer, then flush once" point to hook
    // a batch variant into the way `io_threaded_runtime.zig`'s wait loops
    // have -- unused here on purpose.
    _ = persist_batch_fn;
    const runtime = try alloc.create(ManualRuntime);
    errdefer alloc.destroy(runtime);
    runtime.* = .{
        .alloc = alloc,
        .replay_source = replay_source,
        .ctx = ctx,
        .apply_fn = apply_fn,
        .persist_fn = persist_fn,
        .truncate_fn = truncate_fn,
        .begin_catch_up_fn = begin_catch_up_fn,
        .finish_catch_up_fn = finish_catch_up_fn,
        .can_advance_to_target_fn = can_advance_to_target_fn,
        .applied_sequence_advanced_fn = applied_sequence_advanced_fn,
        .backlog = backlog_tracker_mod.Tracker.init(resource_manager),
    };
    return .{
        .ptr = runtime,
        .vtable = &manual_vtable,
    };
}

const manual_vtable = Executor.VTable{
    .begin_shutdown = manualBeginShutdown,
    .deinit = manualDeinit,
    .has_workers = manualHasWorkers,
    .fail_if_unhealthy = manualFailIfUnhealthy,
    .add_worker = manualAddWorker,
    .pause_worker = manualPauseWorker,
    .paused_worker_covers = manualPausedWorkerCovers,
    .resume_worker = manualResumeWorker,
    .remove_worker = manualRemoveWorker,
    .applied_sequence = manualAppliedSequence,
    .adopt_durable_progress = manualAdoptDurableProgress,
    .advance_applied_sequence_if_contiguous = manualAdvanceAppliedSequenceIfContiguous,
    .fast_forward_applied_sequence = manualFastForwardAppliedSequence,
    .snapshot_stats = manualSnapshotStats,
    .request_sequence = manualNotifySequence,
    .request_indexes = manualNotifyIndexes,
    .notify_sequence = manualNotifySequence,
    .notify_indexes = manualNotifyIndexes,
    .notify_except_kind = manualNotifyExceptKind,
    .force_sequence = manualForceSequence,
    .prioritize_backlog = manualForceSequence,
    .admit_backlog_bytes = manualAdmitBacklogBytes,
    .commit_backlog_admission = manualCommitBacklogAdmission,
    .track_backlog_bytes = manualTrackBacklogBytes,
    .backlog_throttle_target_sequence = manualBacklogThrottleTargetSequence,
    .release_backlog_through = manualReleaseBacklogThrough,
    .wait_for_all = manualWaitForAll,
    .wait_for_indexes = manualWaitForIndexes,
};

fn manualBeginShutdown(_: *anyopaque) void {}

fn manualDeinit(ptr: *anyopaque, alloc: Allocator) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.deinit();
    alloc.destroy(runtime);
}

fn manualHasWorkers(ptr: *anyopaque) bool {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return runtime.hasWorkers();
}

fn manualFailIfUnhealthy(ptr: *anyopaque) !void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.failIfUnhealthy();
}

fn manualAddWorker(ptr: *anyopaque, name: []const u8, kind: index_manager_mod.ManagedIndexRef, applied_sequence: u64) !void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.addWorker(name, kind, applied_sequence);
}

fn manualPauseWorker(ptr: *anyopaque, name: []const u8) !bool {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.pauseWorker(name);
}

fn manualPausedWorkerCovers(ptr: *anyopaque, name: []const u8, sequence: u64) bool {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    for (runtime.workers.items) |worker| {
        if (std.mem.eql(u8, worker.name, name))
            return worker.paused and worker.applied_sequence >= sequence and worker.persisted_sequence >= sequence;
    }
    return false;
}

fn manualResumeWorker(ptr: *anyopaque, name: []const u8, replacement: ?WorkerActivation) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.resumeWorker(name, replacement);
}

fn manualRemoveWorker(ptr: *anyopaque, name: []const u8) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.removeWorker(name);
}

fn manualAppliedSequence(ptr: *anyopaque, name: []const u8) ?u64 {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return runtime.appliedSequence(name);
}

fn manualAdoptDurableProgress(ptr: *anyopaque, name: []const u8, sequence: u64) bool {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return runtime.adoptDurableProgress(name, sequence);
}

fn manualAdvanceAppliedSequenceIfContiguous(ptr: *anyopaque, name: []const u8, sequence: u64) bool {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return runtime.advanceAppliedSequenceIfContiguous(name, sequence);
}

fn manualFastForwardAppliedSequence(ptr: *anyopaque, name: []const u8, expected: u64, sequence: u64) bool {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return runtime.fastForwardAppliedSequence(name, expected, sequence);
}

fn manualSnapshotStats(ptr: *anyopaque) types.DerivedWorkerStats {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return runtime.snapshotStats();
}

fn manualNotifySequence(ptr: *anyopaque, sequence: u64) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.notifySequence(sequence);
}

fn manualNotifyIndexes(ptr: *anyopaque, sequence: u64, index_names: []const []const u8) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.notifyIndexes(sequence, index_names);
}

fn manualNotifyExceptKind(ptr: *anyopaque, sequence: u64, excluded_kind: types.IndexKind) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.notifyExceptKind(sequence, excluded_kind);
}

fn manualForceSequence(ptr: *anyopaque, sequence: u64) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.forceSequence(sequence);
}

fn manualTrackBacklogBytes(ptr: *anyopaque, sequence: u64, bytes: u64) !void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.trackBacklogBytes(sequence, bytes);
}

fn manualAdmitBacklogBytes(ptr: *anyopaque, bytes: u64) !BacklogAdmission {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.admitBacklogBytes(bytes);
}

fn manualCommitBacklogAdmission(ptr: *anyopaque, sequence: u64, admission: *BacklogAdmission) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.commitBacklogAdmission(sequence, admission);
}

fn manualBacklogThrottleTargetSequence(ptr: *anyopaque) ?u64 {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return runtime.backlogThrottleTargetSequence();
}

fn manualReleaseBacklogThrough(ptr: *anyopaque, sequence: u64) void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    runtime.releaseBacklogThrough(sequence);
}

fn manualWaitForAll(ptr: *anyopaque, sequence: u64, wait: VisibilityWait) !void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.waitForAll(sequence, wait);
}

fn manualWaitForIndexes(ptr: *anyopaque, sequence: u64, index_names: []const []const u8, wait: VisibilityWait) !void {
    const runtime: *ManualRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.waitForIndexes(sequence, index_names, wait);
}

fn initIoThreaded(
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
    backend_runtime: ?*background_runtime_mod.BackendRuntime,
    persist_batch_fn: ?runtime_types.PersistBatchFn,
) !Executor {
    if (comptime builtin.os.tag == .freestanding) return error.UnsupportedPlatform;

    const runtime = try alloc.create(io_threaded_runtime_mod.DerivedRuntime);
    errdefer alloc.destroy(runtime);
    if (backend_runtime) |bg| {
        const io_impl = bg.io_impl orelse return error.MissingBackendRuntimeIo;
        runtime.* = io_threaded_runtime_mod.DerivedRuntime.initBorrowed(alloc, io_impl, replay_source, ctx, apply_fn, persist_fn, truncate_fn, begin_catch_up_fn, finish_catch_up_fn, can_advance_to_target_fn, applied_sequence_advanced_fn, resource_manager, persist_batch_fn);
        runtime.scheduler = try bg.maintenanceScheduler();
    } else {
        runtime.* = try io_threaded_runtime_mod.DerivedRuntime.init(alloc, replay_source, ctx, apply_fn, persist_fn, truncate_fn, begin_catch_up_fn, finish_catch_up_fn, can_advance_to_target_fn, applied_sequence_advanced_fn, resource_manager, persist_batch_fn);
    }
    return .{
        .ptr = runtime,
        .vtable = &io_threaded_vtable,
    };
}

const io_threaded_vtable = Executor.VTable{
    .begin_shutdown = ioThreadedBeginShutdown,
    .deinit = ioThreadedDeinit,
    .has_workers = ioThreadedHasWorkers,
    .fail_if_unhealthy = ioThreadedFailIfUnhealthy,
    .add_worker = ioThreadedAddWorker,
    .pause_worker = ioThreadedPauseWorker,
    .paused_worker_covers = ioThreadedPausedWorkerCovers,
    .resume_worker = ioThreadedResumeWorker,
    .remove_worker = ioThreadedRemoveWorker,
    .capacity_blocked = ioThreadedCapacityBlocked,
    .applied_sequence = ioThreadedAppliedSequence,
    .adopt_durable_progress = ioThreadedAdoptDurableProgress,
    .advance_applied_sequence_if_contiguous = ioThreadedAdvanceAppliedSequenceIfContiguous,
    .fast_forward_applied_sequence = ioThreadedFastForwardAppliedSequence,
    .snapshot_stats = ioThreadedSnapshotStats,
    .request_sequence = ioThreadedRequestSequence,
    .request_indexes = ioThreadedRequestIndexes,
    .notify_sequence = ioThreadedNotifySequence,
    .notify_indexes = ioThreadedNotifyIndexes,
    .notify_except_kind = ioThreadedNotifyExceptKind,
    .force_sequence = ioThreadedForceSequence,
    .prioritize_backlog = ioThreadedPrioritizeBacklog,
    .admit_backlog_bytes = ioThreadedAdmitBacklogBytes,
    .commit_backlog_admission = ioThreadedCommitBacklogAdmission,
    .track_backlog_bytes = ioThreadedTrackBacklogBytes,
    .backlog_throttle_target_sequence = ioThreadedBacklogThrottleTargetSequence,
    .release_backlog_through = ioThreadedReleaseBacklogThrough,
    .wait_for_all = ioThreadedWaitForAll,
    .wait_for_indexes = ioThreadedWaitForIndexes,
};

fn ioThreadedBeginShutdown(ptr: *anyopaque) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.beginShutdown();
}

fn ioThreadedDeinit(ptr: *anyopaque, alloc: Allocator) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.deinit();
    alloc.destroy(runtime);
}

fn ioThreadedHasWorkers(ptr: *anyopaque) bool {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return runtime.hasWorkers();
}

fn ioThreadedFailIfUnhealthy(ptr: *anyopaque) !void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.failIfUnhealthy();
}

fn ioThreadedAddWorker(ptr: *anyopaque, name: []const u8, kind: index_manager_mod.ManagedIndexRef, applied_sequence: u64) !void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.addWorker(name, kind, applied_sequence);
}

fn ioThreadedPauseWorker(ptr: *anyopaque, name: []const u8) !bool {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.pauseWorker(name);
}

fn ioThreadedPausedWorkerCovers(ptr: *anyopaque, name: []const u8, sequence: u64) bool {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return runtime.pausedWorkerCovers(name, sequence);
}

fn ioThreadedResumeWorker(ptr: *anyopaque, name: []const u8, replacement: ?WorkerActivation) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.resumeWorker(name, replacement);
}

fn ioThreadedRemoveWorker(ptr: *anyopaque, name: []const u8) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.removeWorker(name);
}

fn ioThreadedCapacityBlocked(ptr: *anyopaque, name: []const u8) bool {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    if (comptime !@hasDecl(io_threaded_runtime_mod.DerivedRuntime, "capacityBlocked")) return false;
    return runtime.capacityBlocked(name);
}

fn ioThreadedAppliedSequence(ptr: *anyopaque, name: []const u8) ?u64 {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return runtime.appliedSequence(name);
}

fn ioThreadedAdoptDurableProgress(ptr: *anyopaque, name: []const u8, sequence: u64) bool {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return runtime.adoptDurableProgress(name, sequence);
}

fn ioThreadedAdvanceAppliedSequenceIfContiguous(ptr: *anyopaque, name: []const u8, sequence: u64) bool {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return runtime.advanceAppliedSequenceIfContiguous(name, sequence);
}

fn ioThreadedFastForwardAppliedSequence(ptr: *anyopaque, name: []const u8, expected: u64, sequence: u64) bool {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return runtime.fastForwardAppliedSequence(name, expected, sequence);
}

fn ioThreadedSnapshotStats(ptr: *anyopaque) types.DerivedWorkerStats {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return runtime.snapshotStats();
}

fn ioThreadedRequestSequence(ptr: *anyopaque, sequence: u64) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.requestSequence(sequence);
}
fn ioThreadedRequestIndexes(ptr: *anyopaque, sequence: u64, names: []const []const u8) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.requestIndexes(sequence, names);
}

fn ioThreadedNotifySequence(ptr: *anyopaque, sequence: u64) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.notifySequence(sequence);
}

fn ioThreadedNotifyIndexes(ptr: *anyopaque, sequence: u64, index_names: []const []const u8) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.notifyIndexes(sequence, index_names);
}

fn ioThreadedNotifyExceptKind(ptr: *anyopaque, sequence: u64, excluded_kind: types.IndexKind) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.notifyExceptKind(sequence, excluded_kind);
}

fn ioThreadedPrioritizeBacklog(ptr: *anyopaque, sequence: u64) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.prioritizeBacklog(sequence);
}

fn ioThreadedForceSequence(ptr: *anyopaque, sequence: u64) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.forceSequence(sequence);
}

fn ioThreadedTrackBacklogBytes(ptr: *anyopaque, sequence: u64, bytes: u64) !void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.trackBacklogBytes(sequence, bytes);
}

fn ioThreadedAdmitBacklogBytes(ptr: *anyopaque, bytes: u64) !BacklogAdmission {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.admitBacklogBytes(bytes);
}

fn ioThreadedCommitBacklogAdmission(ptr: *anyopaque, sequence: u64, admission: *BacklogAdmission) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.commitBacklogAdmission(sequence, admission);
}

fn ioThreadedBacklogThrottleTargetSequence(ptr: *anyopaque) ?u64 {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return runtime.backlogThrottleTargetSequence();
}

fn ioThreadedReleaseBacklogThrough(ptr: *anyopaque, sequence: u64) void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    runtime.releaseBacklogThrough(sequence);
}

fn ioThreadedWaitForAll(ptr: *anyopaque, sequence: u64, wait: VisibilityWait) !void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.waitForAllWithVisibilityWait(sequence, wait);
}

fn ioThreadedWaitForIndexes(ptr: *anyopaque, sequence: u64, index_names: []const []const u8, wait: VisibilityWait) !void {
    const runtime: *io_threaded_runtime_mod.DerivedRuntime = @ptrCast(@alignCast(ptr));
    return try runtime.waitForIndexesWithVisibilityWait(sequence, index_names, wait);
}
