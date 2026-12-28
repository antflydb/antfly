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

//! Per-DB admission barrier for revision-consistent native snapshots.
//!
//! Ownership belongs to an operation, never to an OS thread. Independent Io
//! tasks acquire independent leases. Nested helpers explicitly retain their
//! caller's lease, even when a waiting capture has closed reader admission.

const std = @import("std");
const builtin = @import("builtin");
const apply_rw_lock_mod = @import("apply_rw_lock.zig");

pub const SnapshotAdmission = struct {
    // Native read transactions retain files through their storage owner.
    // File images also stop compaction and atomic projections.
    // A logical reader pins their storage versions instead.
    // Blocking acquisition order is physical, then logical.
    physical_lock: apply_rw_lock_mod.ApplyRwLock = .{},
    lock: apply_rw_lock_mod.ApplyRwLock = .{},
    mutation_revision: @import("antfly_platform").atomic.Value(u64) = .init(0),

    active_mutations: @import("antfly_platform").atomic.Value(u64) = .init(0),

    // Only the primary admission publishes the pair. Each ranked caller
    // retains its own reference while checking debt and pinning its view.
    ranked: RankedPair = .{},

    // Per-primary diagnostics. Do not infer the reason from a later
    // observation of a lock or a transaction that may have resolved.
    conflicts: [3]@import("antfly_platform").atomic.Value(u64) = @splat(.init(0)),

    pub const Conflict = enum { primary, replay, transaction };

    pub fn recordConflict(self: *SnapshotAdmission, reason: Conflict, group: u64) void {
        const count = self.conflicts[@backingInt(reason)].fetchAdd(1, .monotonic) +% 1;
        // Only report sustained contention and bound output per owner.
        if (count >= 256 and std.math.isPowerOfTwo(count))
            std.log.warn("statement capture contention shard={d} cause={s} cumulative={d}", .{ group, @tagName(reason), count });
    }

    pub fn conflictCount(self: *const SnapshotAdmission, reason: Conflict) u64 {
        return self.conflicts[@backingInt(reason)].load(.monotonic);
    }

    fn markMutation(self: *SnapshotAdmission) void {
        _ = self.active_mutations.fetchAdd(1, .acq_rel);
        _ = self.mutation_revision.fetchAdd(1, .release);
    }

    /// Matching samples under full capture bracket a mutation-free
    /// interval. Logical capture permits versioned projections, so an
    /// optimistic reader without a native pin must use quietRevision.
    /// Retains share the original interval and need no extra increment.
    pub fn mutationRevision(self: *const @This()) u64 {
        return self.mutation_revision.load(.monotonic);
    }

    /// Observe a quiet admission without competing with other observers.
    /// Physical maintenance shares capture exclusion without changing query
    /// inputs. Logical writers mark their activity before accessing storage.
    pub fn quietRevision(self: *const @This()) ?u64 {
        const before = self.mutation_revision.load(.acquire);
        if (self.active_mutations.load(.acquire) != 0 or self.lock.exclusiveAdmissionClosed()) return null;
        const after = self.mutation_revision.load(.acquire);
        return if (before == after) after else null;
    }

    pub const MutationLease = struct {
        admission: *SnapshotAdmission,
        // Capture-owned helpers are scoped borrows: they must finish before
        // the capture releases. Ordinary shared retains have independent life.
        capture: ?*const CaptureLease = null,
        active: bool = true,
        versioned: bool = false,

        fn protection(self: *const @This()) *apply_rw_lock_mod.ApplyRwLock {
            return if (self.versioned) &self.admission.physical_lock else &self.admission.lock;
        }

        pub fn retain(self: *const @This()) @This() {
            std.debug.assert(self.active);
            if (self.capture) |capture| {
                std.debug.assert(capture.active);
            } else {
                self.protection().retainShared();
            }
            _ = self.admission.active_mutations.fetchAdd(1, .acq_rel);
            return .{ .admission = self.admission, .capture = self.capture, .versioned = self.versioned };
        }

        // Move this owned admission without retaining another shared reader.
        pub fn take(self: *@This()) @This() {
            std.debug.assert(self.active);
            const owned = self.*;
            self.active = false;
            return owned;
        }

        pub fn release(self: *@This()) void {
            if (!self.active) return;
            _ = self.admission.active_mutations.fetchSub(1, .acq_rel);
            if (self.capture) |capture| {
                std.debug.assert(capture.active);
            } else {
                self.protection().unlockShared();
            }
            self.active = false;
        }

        pub fn deinit(self: *@This()) void {
            self.release();
        }
    };

    pub const CaptureLease = struct {
        physical: bool = true,
        admission: *SnapshotAdmission,
        active: bool = true,

        pub fn borrowMutation(self: *const @This()) !MutationLease {
            if (!self.active) return error.InvalidArgument;
            self.admission.markMutation();
            return .{ .admission = self.admission, .capture = self };
        }

        pub fn release(self: *@This()) void {
            if (!self.active) return;
            self.admission.unlockCapture(self.physical);
            self.active = false;
        }

        pub fn deinit(self: *@This()) void {
            self.release();
        }
    };

    fn unlockCapture(self: *SnapshotAdmission, physical: bool) void {
        self.lock.unlockExclusive();
        if (physical) self.physical_lock.unlockExclusive();
    }

    /// One bounded group of ranked readers may retain the same exclusion.
    /// It owns no request, policy, transaction, snapshot or consensus proof.
    /// The first departure closes the group so overlapping arrivals cannot
    /// extend its lifetime indefinitely, even for a nonblocking apply owner.
    pub const RankedPair = struct {
        pub const limit: u32 = 8;
        const draining: u32 = 1 << 31;
        readers: std.atomic.Value(u32) = .init(0),
        owner: *const anyopaque = undefined,
        primary: *SnapshotAdmission = undefined,
        replay: *SnapshotAdmission = undefined,

        pub fn publish(self: *@This(), owner: *const anyopaque, primary: *CaptureLease, replay: *CaptureLease) void {
            if (!primary.active or !primary.physical or &primary.admission.ranked != self or !replay.active or replay.physical)
                @panic("invalid ranked capture transfer");
            std.debug.assert(self.readers.load(.monotonic) == 0);
            self.owner = owner;
            self.primary = primary.admission;
            self.replay = replay.admission;
            primary.active = false;
            replay.active = false;
            self.readers.store(1, .release);
        }

        fn queued(lock: *const apply_rw_lock_mod.ApplyRwLock) bool {
            return lock.shared_waiters.load(.acquire) != 0 or lock.exclusive_waiters.load(.acquire) != 0;
        }

        pub fn tryJoin(self: *@This(), owner: *const anyopaque, replay: *SnapshotAdmission) bool {
            const count = self.readers.load(.acquire);
            if (count == 0 or count >= limit) return false;
            // A successful increment owns the pair current at the CAS, even
            // if an earlier group drained between the load and increment.
            // Only now may we inspect its immutable fields.
            if (self.readers.cmpxchgStrong(count, count + 1, .acq_rel, .acquire) != null) return false;
            const primary = self.primary;
            if (self.owner != owner or self.replay != replay or
                queued(&primary.physical_lock) or queued(&primary.lock) or queued(&replay.lock))
            {
                self.release();
                return false;
            }
            return true;
        }

        pub fn release(self: *@This()) void {
            var state = self.readers.load(.acquire);
            while (true) {
                const count = state & ~draining;
                std.debug.assert(count != 0 and count <= limit);
                const next: u32 = if (count == 1) 0 else draining | (count - 1);
                if (self.readers.cmpxchgWeak(state, next, .acq_rel, .acquire)) |observed| {
                    state = observed;
                    continue;
                }
                if (next != 0) return;
                // No new publisher can replace these fields until primary
                // unlocks. Do not touch the group after that point.
                self.replay.unlockCapture(false);
                self.primary.unlockCapture(true);
                return;
            }
        }
    };

    /// Only operations that preserve logical records and index publications
    /// may use this lease. Snapshot capture still excludes their physical I/O.
    pub const PhysicalMaintenanceLease = struct {
        admission: *SnapshotAdmission,

        /// Promote a verified logical operation before its first write.
        pub fn tryBeginMutation(self: *const @This()) ?MutationLease {
            return self.admission.tryAcquireMutation();
        }

        pub fn release(self: *@This()) void {
            self.admission.physical_lock.unlockShared();
            self.* = undefined;
        }
    };

    pub fn acquirePhysicalMaintenance(self: *@This()) PhysicalMaintenanceLease {
        self.physical_lock.lockShared();
        return .{ .admission = self };
    }

    pub fn acquirePhysicalMaintenanceIo(self: *@This(), io: std.Io, cancellation: anytype) !PhysicalMaintenanceLease {
        try self.physical_lock.lockSharedIo(io, cancellation);
        return .{ .admission = self };
    }

    pub fn tryAcquirePhysicalMaintenance(self: *@This()) ?PhysicalMaintenanceLease {
        if (!self.physical_lock.tryLockShared()) return null;
        return .{ .admission = self };
    }

    /// Only for replay whose entire visible effect and coverage marker
    /// commit in one native storage transaction. Statement readers see the
    /// old or the new version. File images still exclude this work, and
    /// unpinned optimistic readers still observe an active mutation.
    pub fn acquireVersionedProjection(self: *@This(), io: ?std.Io, cancellation: anytype) !MutationLease {
        if (io) |runtime| {
            try self.physical_lock.lockSharedIo(runtime, cancellation);
        } else {
            self.physical_lock.lockShared();
        }
        self.markMutation();
        return .{ .admission = self, .versioned = true };
    }

    pub fn acquireMutation(self: *@This()) MutationLease {
        self.lock.lockShared();
        self.markMutation();
        return .{ .admission = self };
    }

    /// Committed apply must yield instead of retaining consensus ownership
    /// while another operation owns or is waiting for a snapshot capture.
    pub fn tryAcquireMutation(self: *@This()) ?MutationLease {
        if (!self.lock.tryLockShared()) return null;
        self.markMutation();
        return .{ .admission = self };
    }

    pub fn acquireMutationIo(self: *@This(), io: std.Io, cancellation: anytype) !MutationLease {
        try self.lock.lockSharedIo(io, cancellation);
        self.markMutation();
        return .{ .admission = self };
    }

    pub fn acquireCapture(self: *@This()) CaptureLease {
        self.physical_lock.lockExclusive();
        self.lock.lockExclusive();
        return .{ .admission = self };
    }

    /// Distributed capture never waits for another owner while retaining a
    /// partial set of fences. The coordinator releases all acquired leases
    /// before parking/retrying when any owner cannot admit capture immediately.
    pub fn tryAcquireCapture(self: *@This()) ?CaptureLease {
        if (!self.physical_lock.tryLockExclusive()) return null;
        if (!self.lock.tryLockExclusive()) {
            self.physical_lock.unlockExclusive();
            return null;
        }
        return .{ .admission = self };
    }

    pub fn tryAcquireLogicalCapture(self: *@This()) ?CaptureLease {
        if (!self.lock.tryLockExclusive()) return null;
        return .{ .admission = self, .physical = false };
    }

    pub fn acquireCaptureIo(self: *@This(), io: std.Io, cancellation: anytype) !CaptureLease {
        try self.physical_lock.lockExclusiveIo(io, cancellation);
        errdefer self.physical_lock.unlockExclusive();
        try self.lock.lockExclusiveIo(io, cancellation);
        return .{ .admission = self };
    }
};

test "storage.db snapshot admission versioned replay preserves image and optimistic exclusion until final release" {
    var gate = SnapshotAdmission{};
    const revision = gate.quietRevision().?;
    var replay = try gate.acquireVersionedProjection(null, null);
    defer replay.release();
    var retained = replay.retain();
    var moved = retained.take();
    defer moved.release();
    replay.release();
    retained.release();
    try std.testing.expect(gate.quietRevision() == null);
    try std.testing.expect(gate.tryAcquireCapture() == null);
    var logical = gate.tryAcquireLogicalCapture().?;
    defer logical.release();
    try std.testing.expect(gate.tryAcquireMutation() == null);
    try std.testing.expect(!gate.lock.sharedHoldersPresent());
    try std.testing.expect(gate.physical_lock.sharedHoldersPresent());
    logical.release();
    try std.testing.expect(gate.quietRevision() == null);
    moved.release();
    try std.testing.expectEqual(@as(?u64, revision + 1), gate.quietRevision());
    var image = gate.tryAcquireCapture().?;
    image.release();
}

test "storage.db snapshot admission logical capture overlaps physical work but excludes promotion" {
    var admission: SnapshotAdmission = .{};
    var physical = admission.tryAcquirePhysicalMaintenance().?;
    var read = admission.tryAcquireLogicalCapture().?;
    try std.testing.expect(physical.tryBeginMutation() == null);
    try std.testing.expect(admission.tryAcquireMutation() == null);
    try std.testing.expect(admission.tryAcquireCapture() == null);
    read.release();
    var promoted = physical.tryBeginMutation().?;
    physical.release();
    try std.testing.expect(admission.tryAcquireLogicalCapture() == null);
    try std.testing.expect(admission.tryAcquireCapture() == null);
    promoted.release();
    var image = admission.tryAcquireCapture().?;
    defer image.release();
    try std.testing.expect(admission.tryAcquirePhysicalMaintenance() == null);
    try std.testing.expect(admission.tryAcquireLogicalCapture() == null);
}

test "storage.db snapshot admission excludes capture during physical maintenance" {
    var admission: SnapshotAdmission = .{};
    const before = admission.quietRevision();
    var physical = admission.tryAcquirePhysicalMaintenance().?;
    try std.testing.expectEqual(before, admission.quietRevision());
    try std.testing.expect(admission.tryAcquireCapture() == null);
    var mutation = admission.tryAcquireMutation().?;
    try std.testing.expect(admission.quietRevision() == null);
    mutation.release();
    try std.testing.expectEqual(@as(?u64, before.? + 1), admission.quietRevision());
    physical.release();
    var capture = admission.tryAcquireCapture().?;
    defer capture.release();
    try std.testing.expect(admission.tryAcquirePhysicalMaintenance() == null);
}

test "storage.db snapshot admission capture revisions include nonblocking mutations" {
    var admission: SnapshotAdmission = .{};
    var before = admission.tryAcquireCapture().?;
    const revision = admission.mutationRevision();
    try std.testing.expect(admission.quietRevision() == null);
    try std.testing.expect(admission.tryAcquireMutation() == null);
    try std.testing.expectEqual(revision, admission.mutationRevision());
    before.release();
    try std.testing.expectEqual(@as(?u64, revision), admission.quietRevision());
    try std.testing.expectEqual(@as(?u64, revision), admission.quietRevision());

    var mutation = admission.tryAcquireMutation().?;
    try std.testing.expect(admission.quietRevision() == null);
    var retained = mutation.retain();
    mutation.release();
    try std.testing.expect(admission.tryAcquireCapture() == null);
    retained.release();
    try std.testing.expectEqual(@as(?u64, revision + 1), admission.quietRevision());

    var after = admission.tryAcquireCapture().?;
    defer after.release();
    try std.testing.expectEqual(revision + 1, admission.mutationRevision());
}

test "storage.db snapshot admission retained mutation survives its original lease" {
    var admission: SnapshotAdmission = .{};
    var outer = admission.acquireMutation();
    var inner = outer.retain();
    outer.release();
    try std.testing.expect(!admission.lock.tryLockExclusive());
    inner.release();
    try std.testing.expect(admission.lock.tryLockExclusive());
    admission.lock.unlockExclusive();
}

test "storage.db snapshot admission capture explicitly lends maintenance permission" {
    var admission: SnapshotAdmission = .{};
    var capture = admission.acquireCapture();
    defer capture.release();
    var maintenance = try capture.borrowMutation();
    defer maintenance.release();
    var nested = maintenance.retain();
    defer nested.release();
    try std.testing.expect(!admission.lock.tryLockShared());
}

const AdmissionVoprHarness = if (builtin.is_test) struct {
    const vopr = @import("vopr");
    runtime: *vopr.vopr_io.VoprIo,

    fn resumeTask(self: @This(), future: std.Io.Future(anyerror!void)) !void {
        const actor = self.runtime.futureTaskSnapshot(future.any_future.?).?.id;
        var enabled: vopr.transition.List = .{};
        defer enabled.deinit(std.testing.allocator);
        var events: vopr.event.Sink = .{};
        defer events.deinit(std.testing.allocator);
        try self.runtime.scheduler().enumerateReady(&enabled, std.testing.allocator);
        for (enabled.items.items) |candidate| {
            if (candidate.actor_id == actor and std.mem.eql(u8, candidate.name, "vopr-io.task_resume")) {
                try self.runtime.scheduler().executeReady(candidate.id, &events, std.testing.allocator);
                return;
            }
        }
        return error.AdmissionTaskNotReady;
    }

    fn drain(self: @This()) !void {
        var enabled: vopr.transition.List = .{};
        defer enabled.deinit(std.testing.allocator);
        var events: vopr.event.Sink = .{};
        defer events.deinit(std.testing.allocator);
        for (0..64) |_| {
            if (self.runtime.scheduler().quiescent()) return;
            enabled.items.clearRetainingCapacity();
            try self.runtime.scheduler().enumerateReady(&enabled, std.testing.allocator);
            try enabled.canonicalize();
            if (enabled.items.items.len == 0) return error.AdmissionTasksBlocked;
            try self.runtime.scheduler().executeReady(enabled.items.items[0].id, &events, std.testing.allocator);
        }
        return error.AdmissionTasksDidNotComplete;
    }
} else struct {};

test "storage.db snapshot admission VOPR capture excludes another task and cancellation retires its waiter" {
    const Work = struct {
        admission: *SnapshotAdmission,
        io: std.Io,
        capture_active: bool = false,
        mutation_done: bool = false,
        mutation_overlapped: bool = false,

        fn capture(self: *@This()) anyerror!void {
            var lease = try self.admission.acquireCaptureIo(self.io, null);
            defer lease.release();
            self.capture_active = true;
            defer self.capture_active = false;
            // Both tasks run on this OS thread while capture owns admission.
            try self.io.sleep(.fromMilliseconds(10), .awake);
        }

        fn mutate(self: *@This()) anyerror!void {
            var lease = try self.admission.acquireMutationIo(self.io, null);
            defer lease.release();
            self.mutation_overlapped = self.capture_active;
            self.mutation_done = true;
        }
    };
    for ([_]bool{ false, true }) |cancel| {
        var runtime = try AdmissionVoprHarness.vopr.vopr_io.VoprIo.init(.{});
        defer runtime.deinit();
        const io = runtime.io();
        const harness: AdmissionVoprHarness = .{ .runtime = &runtime };
        var admission: SnapshotAdmission = .{ .lock = .{ .io = io } };
        var work: Work = .{ .admission = &admission, .io = io };
        var capture = io.async(Work.capture, .{&work});
        defer {
            _ = runtime.cancelAndDrainTasksForTeardown(std.testing.allocator, 64) catch @panic("admission cleanup failed");
            _ = capture.cancel(io) catch {};
        }
        try harness.resumeTask(capture);
        try std.testing.expect(work.capture_active);
        var mutation = io.async(Work.mutate, .{&work});
        defer {
            _ = runtime.cancelAndDrainTasksForTeardown(std.testing.allocator, 64) catch @panic("admission cleanup failed");
            _ = mutation.cancel(io) catch {};
        }
        try harness.resumeTask(mutation);
        try std.testing.expect(!work.mutation_done);
        try std.testing.expect(runtime.futureTaskSnapshot(mutation.any_future.?).?.waiting_on_futex);
        if (cancel) runtime.tasks.requestCancelAll();
        try harness.drain();
        if (cancel) {
            try std.testing.expectError(error.Canceled, capture.await(io));
            try std.testing.expectError(error.Canceled, mutation.await(io));
        } else {
            try capture.await(io);
            try mutation.await(io);
        }
        try std.testing.expectEqual(!cancel, work.mutation_done);
        try std.testing.expect(!work.mutation_overlapped);
        try std.testing.expectEqual(@as(u32, 0), admission.lock.parked_waiters.load(.acquire));
        try std.testing.expect(admission.lock.tryLockExclusive());
        admission.lock.unlockExclusive();
        try runtime.ensureNoCapabilityViolation();
    }
}

test "storage.db snapshot admission VOPR explicit retain passes a queued capture without admitting unrelated mutations" {
    const Work = struct {
        fn capture(admission: *SnapshotAdmission, io: std.Io, done: *bool) anyerror!void {
            var lease = try admission.acquireCaptureIo(io, null);
            defer lease.release();
            done.* = true;
        }
    };
    var runtime = try AdmissionVoprHarness.vopr.vopr_io.VoprIo.init(.{});
    defer runtime.deinit();
    const io = runtime.io();
    const harness: AdmissionVoprHarness = .{ .runtime = &runtime };
    var admission: SnapshotAdmission = .{ .lock = .{ .io = io } };
    var outer = try admission.acquireMutationIo(io, null);
    defer outer.release();
    var done = false;
    var capture = io.async(Work.capture, .{ &admission, io, &done });
    defer {
        outer.release();
        _ = runtime.cancelAndDrainTasksForTeardown(std.testing.allocator, 64) catch @panic("admission cleanup failed");
        _ = capture.cancel(io) catch {};
    }
    try harness.resumeTask(capture);
    try std.testing.expect(runtime.futureTaskSnapshot(capture.any_future.?).?.waiting_on_futex);
    // Retain does not re-enter the closed gate, so this cannot deadlock behind
    // the capture waiting for our original operation to complete.
    var inner = outer.retain();
    defer inner.release();
    outer.release();
    try std.testing.expect(!done);
    try std.testing.expect(!admission.lock.tryLockShared());
    inner.release();
    try harness.drain();
    try capture.await(io);
    try std.testing.expect(done);
    try std.testing.expectEqual(@as(i96, 0), std.Io.Clock.awake.now(io).nanoseconds);
}

test "storage.db snapshot admission VOPR ranked captures yield to queued primary and replay writers" {
    const Work = struct {
        fn mutate(admission: *SnapshotAdmission, io: std.Io, done: *bool) anyerror!void {
            var writer = try admission.acquireMutationIo(io, null);
            defer writer.release();
            done.* = true;
        }
    };
    for ([_]bool{ false, true }) |write_replay| {
        var runtime = try AdmissionVoprHarness.vopr.vopr_io.VoprIo.init(.{});
        defer runtime.deinit();
        const io = runtime.io();
        const harness: AdmissionVoprHarness = .{ .runtime = &runtime };
        var primary: SnapshotAdmission = .{ .lock = .{ .io = io }, .physical_lock = .{ .io = io } };
        var replay: SnapshotAdmission = .{ .lock = .{ .io = io } };
        var source = primary.tryAcquireCapture().?;
        var logical = replay.tryAcquireLogicalCapture().?;
        primary.ranked.publish(&primary, &source, &logical);
        var held = true;
        var done = false;
        var writer = io.async(Work.mutate, .{ if (write_replay) &replay else &primary, io, &done });
        defer {
            if (held) primary.ranked.release();
            _ = runtime.cancelAndDrainTasksForTeardown(std.testing.allocator, 64) catch @panic("admission cleanup failed");
            _ = writer.cancel(io) catch {};
        }
        try harness.resumeTask(writer);
        try std.testing.expect(runtime.futureTaskSnapshot(writer.any_future.?).?.waiting_on_futex);
        try std.testing.expect(!primary.ranked.tryJoin(&primary, &replay));
        try std.testing.expect(!done);
        primary.ranked.release();
        held = false;
        try harness.drain();
        try writer.await(io);
        try std.testing.expect(done);
        try std.testing.expectEqual(@as(i96, 0), std.Io.Clock.awake.now(io).nanoseconds);
    }
}

test "storage.db snapshot admission lease can be released by another Io worker" {
    const Work = struct {
        fn release(lease: *SnapshotAdmission.MutationLease) void {
            lease.release();
        }
    };
    var admission: SnapshotAdmission = .{ .lock = .{ .io = std.testing.io } };
    var lease = admission.acquireMutation();
    defer lease.release();
    var task = try std.testing.io.concurrent(Work.release, .{&lease});
    task.await(std.testing.io);
    try std.testing.expect(admission.lock.tryLockExclusive());
    admission.lock.unlockExclusive();
}

test "storage.db snapshot admission nonblocking mutation yields to capture" {
    var admission: SnapshotAdmission = .{};
    var first = admission.tryAcquireMutation().?;
    var second = admission.tryAcquireMutation().?;
    try std.testing.expect(admission.tryAcquireCapture() == null);
    first.release();
    second.release();
    var capture = admission.tryAcquireCapture().?;
    try std.testing.expect(admission.tryAcquireMutation() == null);
    capture.release();
    var resumed = admission.tryAcquireMutation().?;
    resumed.release();
    var complete = admission.tryAcquireCapture().?;
    complete.release();
}

test "storage.db snapshot mutation move releases its sole reader before capture" {
    var admission: SnapshotAdmission = .{};
    var outer = admission.acquireMutation();
    var inner = outer.take();
    try std.testing.expect(!outer.active and inner.active);
    outer.release();
    try std.testing.expect(admission.tryAcquireCapture() == null);
    inner.release();
    var capture = admission.tryAcquireCapture() orelse return error.TestUnexpectedResult;
    capture.release();
}
