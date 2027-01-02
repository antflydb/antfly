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

//! Shared callback contracts for manual and Io-derived execution.

const derived_types = @import("derived_types.zig");
const index_manager_mod = @import("../catalog/index_manager.zig");
pub const RuntimeError = error{AsyncWorkerFailed};

/// A pointer swap installs a sealed generation. A failure between the
/// swap and checkpoint publication must not give it retirement credit.
pub const WorkerActivation = struct {
    sequence: u64,
    checkpoint_saved: bool = false,
};

/// A batch carries the session opened by BeginCatchUpFn. Its token is explicit
/// even when callbacks resume on another worker or share one cooperative thread.
pub const ApplyFn = *const fn (ctx: *anyopaque, batch: derived_types.DerivedBatch, index_ref: index_manager_mod.ManagedIndexRef, token: CatchUpSessionToken) anyerror!bool;
pub const PersistFn = *const fn (ctx: *anyopaque, index_name: []const u8, sequence: u64, force: bool) anyerror!bool;
/// One consumer's target in a `PersistBatchFn` call.
pub const PersistSnapshotArg = struct {
    index_name: []const u8,
    sequence: u64,
};
/// Commit the dirty watermarks in one forced visibility flush. Full and
/// selected waits both use DerivedRuntime.persistDirtyLocked. A true result
/// certifies all submitted sequences, including their publication effects.
pub const PersistBatchFn = *const fn (ctx: *anyopaque, snapshots: []const PersistSnapshotArg, force: bool) anyerror!bool;
/// Called from `derived_executor.ManualRuntime.waitForAll`/`waitForIndexes`
/// once every worker has caught up to its target, with the minimum applied
/// sequence across them. WS5: this runs on the foreground/ack path, so the
/// bound function (`db.truncateReplaySequenceAsync`) only raises the
/// journal-retirement watermark -- it never physically deletes. Physical
/// retirement happens later, off this path, in the owner-only
/// `DocStore.serviceRetirement`.
pub const TruncateFn = *const fn (ctx: *anyopaque, sequence: u64) anyerror!void;
pub const CatchUpSessionToken = struct {
    value: u64 = 0,

    pub fn isNone(self: @This()) bool {
        return self.value == 0;
    }
};
pub const CatchUpFinishResult = struct {
    applied_sequence_persisted: bool = false,
};
pub const BeginCatchUpFn = *const fn (ctx: *anyopaque, index_ref: index_manager_mod.ManagedIndexRef) anyerror!CatchUpSessionToken;
pub const FinishCatchUpFn = *const fn (ctx: *anyopaque, index_ref: index_manager_mod.ManagedIndexRef, token: CatchUpSessionToken, applied_sequence: u64, success: bool) anyerror!CatchUpFinishResult;
pub const CanAdvanceToTargetFn = *const fn (ctx: *anyopaque, index_ref: index_manager_mod.ManagedIndexRef, from_sequence: u64, target_sequence: u64, replayed_through_sequence: u64) anyerror!bool;
/// A synchronous writer can change the catalog as soon as it observes the
/// applied watermark. Offer the immutable text reader before that handoff.
/// Lifecycle callbacks still require the new live watermark. Neither hook
/// may run under the scheduler lock or wait for DB apply admission.
pub const AppliedSequenceObserver = struct {
    pub const Preparation = union(enum) {
        done,
        busy,
        // Only the owner of the completion edge may retry this exact
        // primary. The catalog may change or disappear after the watermark.
        reserved: *index_manager_mod.IndexManager.TextIndex.PendingCut,

        pub fn reservation(self: Preparation) ?*index_manager_mod.IndexManager.TextIndex.PendingCut {
            return if (self == .reserved) self.reserved else null;
        }

        pub fn finish(self: Preparation) void {
            if (self.reservation()) |pin| pin.finish();
        }
    };
    publish_text: *const fn (*anyopaque, []const u8, u64) Preparation,
    advanced: *const fn (*anyopaque, []const u8, u64, Preparation) void,

    pub fn prepare(observer: ?AppliedSequenceObserver, ctx: *anyopaque, index: index_manager_mod.ManagedIndexRef, sequence: u64) Preparation {
        const self = observer orelse return .done;
        if (index.kind != .full_text) return .done;
        return self.publish_text(ctx, index.name, sequence);
    }
};

const std = @import("std");
const types = @import("../types.zig");
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;

/// Deadline and its clock travel together across executor implementations.
pub const VisibilityWait = struct {
    cancellation: types.CancellationToken = .none,
    deadline_ns: ?u64 = null,
    clock: ?platform_clock.Clock = null,

    pub fn check(self: @This()) !void {
        if (self.cancellation.isCancelled()) return error.EnrichmentWaitCanceled;
        if (self.deadline_ns) |deadline_ns| {
            const now_ns = if (self.clock) |clock|
                clock.nowRealtimeNs()
            else
                platform_time.monotonicNs();
            if (now_ns >= deadline_ns) return error.EnrichmentWaitTimeout;
        }
    }
};

test "derived visibility wait retains its deadline clock and cancellation" {
    var clock = platform_clock.ManualClock{};
    var cancelled = std.atomic.Value(bool).init(false);
    const wait = VisibilityWait{
        .clock = clock.clock(),
        .deadline_ns = 100,
        .cancellation = types.CancellationToken.fromAtomic(&cancelled),
    };
    try wait.check();
    clock.advanceNs(99);
    try wait.check();
    clock.advanceNs(1);
    try std.testing.expectError(error.EnrichmentWaitTimeout, wait.check());
    cancelled.store(true, .release);
    try std.testing.expectError(error.EnrichmentWaitCanceled, wait.check());
}
