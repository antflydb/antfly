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

//! Bound the visibility wait for an already-applied shard write.
const std = @import("std");
const types = @import("antfly_local_sources").storage_db_types;
const catalog = @import("../api/table_catalog.zig");
const abi = @import("kernel_owner_abi");

/// A journal sequence is meaningful only inside the root that persisted
/// the participant. Zero retains the ordinary owner-head capture.
pub const AppliedTarget = struct {
    root: u128,
    sequence: u64 = 0,
};

/// Bind the first sequence capture to the owner that proved the decision.
/// Both calls borrow the same lease. Reading the binding only copies local
/// metadata. Later slices are checked against the root stored in SyncTarget.
pub fn waitSlice(owner: anytype, group: u64, table: []const u8, level: abi.SyncLevel, target: *abi.SyncTarget, expected: ?AppliedTarget, cancellation: types.CancellationToken) !void {
    if (target.captured == 0) {
        if (expected) |cut| {
            try cancellation.check();
            const timeline = try owner.timelineOwner(table, group);
            if (cut.root == 0 or timeline.binding.root != cut.root) return error.StorageKernelOwnerStaleDescriptor;
            std.mem.writeInt(u128, &target.root_incarnation_le, cut.root, .little);
            target.sequence = cut.sequence;
        }
    }
    try owner.waitForSyncTargetWithCancellation(table, level, target, cancellation);
}

pub const VisibilityWait = struct {
    clock: catalog.RoutingBudget,
    cancellation: types.CancellationToken,

    /// Only after a confirmed apply, leave room to release the owner,
    /// serialize the pending receipt and deliver it to the forwarding peer.
    /// Owner waits yield in 50 ms slices. The transport reserve alone is
    /// also 50 ms and can be consumed by one such slice under contention.
    pub fn afterApply(budget: catalog.RoutingBudget, cancellation: types.CancellationToken) VisibilityWait {
        var clock = budget;
        if (clock.deadline_ns) |deadline| {
            const remaining = deadline -| clock.nowNs();
            const reserve = @min(remaining / 4, 250 * std.time.ns_per_ms);
            clock.deadline_ns = deadline - reserve;
        }
        return .{ .clock = clock, .cancellation = cancellation };
    }

    pub fn waitOwner(self: *const VisibilityWait, owner: anytype, group: u64, table: []const u8, level: types.SyncLevel) !void {
        if (level == .propose or level == .write) return;
        owner.waitForCurrentSyncGroupLocalWithContext(group, table, level, self.requestContext()) catch |err| return self.classify(err);
    }

    pub fn waitAppliedOwner(self: *const VisibilityWait, owner: anytype, group: u64, table: []const u8, level: types.SyncLevel, expected: ?AppliedTarget) !void {
        if (level == .propose or level == .write) return;
        const cut = expected orelse return self.waitOwner(owner, group, table, level);
        owner.waitForSyncGroupLocalAtRoot(group, table, level, self.requestContext(), cut) catch |err| return self.classify(err);
    }

    pub fn token(self: *const VisibilityWait) types.CancellationToken {
        return .{ .ptr = self, .is_cancelled_fn = isCancelled };
    }

    pub fn requestContext(self: *const VisibilityWait) @import("antfly_local_sources").api_operation.RequestContext {
        return .{
            .deadline_ns = self.clock.deadline_ns,
            .deadline_io = self.clock.io,
            .cancellation = self.token(),
        };
    }

    fn isCancelled(ptr: *const anyopaque) bool {
        const self: *const VisibilityWait = @ptrCast(@alignCast(ptr));
        return self.cancellation.isCancelled() or self.clock.cancellation.isCancelled() or self.expired();
    }

    fn expired(self: VisibilityWait) bool {
        const deadline = self.clock.deadline_ns orelse return false;
        return self.clock.nowNs() >= deadline;
    }

    pub fn classify(self: VisibilityWait, err: anyerror) anyerror {
        return switch (err) {
            error.Canceled, error.Cancelled, error.EnrichmentWaitCanceled => if (self.expired()) error.EnrichmentWaitTimeout else error.EnrichmentWaitCanceled,
            error.Timeout, error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout => error.EnrichmentWaitTimeout,
            error.EnrichmentWaitTimeout, error.EnrichmentRetryInProgress, error.EnrichmentWorkerFailed => err,
            error.StorageUnavailable,
            error.StorageReadTemporarilyUnavailable,
            error.StorageBusy,
            error.StorageOwnerAdmissionPending,
            error.StorageKernelOwnerStaleDescriptor,
            error.StorageKernelOwnerTransitionRequired,
            error.StorageKernelOwnerUnavailable,
            error.ResourceBudgetExceeded,
            error.OutOfMemory,
            => error.EnrichmentRetryInProgress,
            else => {
                std.log.warn("applied write visibility requires repair err={s}", .{@errorName(err)});
                return error.EnrichmentWorkerFailed;
            },
        };
    }
};

test "retained read client search cohort binds the first projection wait to the terminal owner" {
    const Owner = struct {
        root: u128,
        captures: usize = 0,
        const Timeline = struct { binding: struct { root: u128 } };

        pub fn timelineOwner(self: *@This(), table: []const u8, group: u64) !Timeline {
            try std.testing.expectEqualStrings("docs", table);
            try std.testing.expectEqual(7, group);
            return .{ .binding = .{ .root = self.root } };
        }

        pub fn waitForSyncTargetWithCancellation(self: *@This(), _: []const u8, level: abi.SyncLevel, target: ?*abi.SyncTarget, cancellation: types.CancellationToken) !void {
            try cancellation.check();
            try std.testing.expectEqual(abi.SyncLevel.full_index, level);
            self.captures += 1;
            target.?.captured = 1;
            std.mem.writeInt(u128, &target.?.root_incarnation_le, self.root, .little);
        }
    };
    const original: u128 = 41;
    var lease = Owner{ .root = original };
    var target: abi.SyncTarget = .{};
    const wait = VisibilityWait{ .clock = .{}, .cancellation = .none };

    // The replacement would report success immediately on its empty root.
    // No target or replay budget may be captured there for the old receipt.
    lease.root += 1;
    const replacement = waitSlice(&lease, 7, "docs", .full_index, &target, .{ .root = original }, wait.token());
    if (replacement) |_| return error.MissingOwnerFence else |err| {
        try std.testing.expectEqual(error.StorageKernelOwnerStaleDescriptor, err);
        try std.testing.expectEqual(error.EnrichmentRetryInProgress, wait.classify(err));
    }
    try std.testing.expectEqual(0, lease.captures);
    try std.testing.expectEqualDeep(abi.SyncTarget{}, target);

    // Reacquiring the owner cannot give an expired request more time.
    const expired = VisibilityWait{ .clock = .{ .deadline_ns = 0 }, .cancellation = .none };
    try std.testing.expectError(error.Canceled, waitSlice(&lease, 7, "docs", .full_index, &target, .{ .root = lease.root }, expired.token()));
    try std.testing.expectEqual(error.EnrichmentWaitTimeout, expired.classify(error.Canceled));
    try std.testing.expectEqual(0, lease.captures);

    // A fresh proof on the replacement can start its own bounded wait.
    try waitSlice(&lease, 7, "docs", .full_index, &target, .{ .root = lease.root }, wait.token());
    try std.testing.expectEqual(1, lease.captures);
    try std.testing.expectEqual(lease.root, std.mem.readInt(u128, &target.root_incarnation_le, .little));
}

test "retained read client search cohort resumes the committed replay cut after a publication yield" {
    const Owner = struct {
        root: u128 = 41,
        head: u64 = 11,
        waits: usize = 0,
        const Timeline = struct { binding: struct { root: u128 } };

        pub fn timelineOwner(self: *@This(), _: []const u8, _: u64) !Timeline {
            return .{ .binding = .{ .root = self.root } };
        }

        pub fn waitForSyncTargetWithCancellation(self: *@This(), _: []const u8, _: abi.SyncLevel, supplied: ?*abi.SyncTarget, cancellation: types.CancellationToken) !void {
            try cancellation.check();
            const target = supplied.?;
            try target.capture(self.root, self.head, 400 + @as(u64, @intCast(self.waits)));
            self.waits += 1;
            try std.testing.expectEqual(400, target.deadline_ns);
            if (self.waits == 1) {
                try std.testing.expectEqual(1, target.captured);
                try std.testing.expectEqual(7, target.sequence);
                // The grouped enrichment published through 9 before the
                // bounded owner lease yielded to a different operation.
                target.captured = 2;
                target.sequence = 9;
                return error.EnrichmentWaitCanceled;
            }
            try std.testing.expectEqual(2, target.captured);
            try std.testing.expectEqual(9, target.sequence);
        }
    };
    var owner: Owner = .{};
    const cut = AppliedTarget{ .root = owner.root, .sequence = 7 };
    var target: abi.SyncTarget = .{};
    try std.testing.expectError(error.EnrichmentWaitCanceled, waitSlice(&owner, 7, "docs", .full_index, &target, cut, .none));
    const saved = target;
    owner.root += 1;
    owner.head = 15;
    try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, waitSlice(&owner, 7, "docs", .full_index, &target, cut, .none));
    try std.testing.expectEqualDeep(saved, target);
    owner.root = cut.root;
    try waitSlice(&owner, 7, "docs", .full_index, &target, cut, .none);
    try std.testing.expectEqual(2, owner.waits);

    // A cold restore or an unrelated root cannot certify the source cut.
    var invalid = abi.SyncTarget{ .sequence = 7 };
    try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, invalid.capture(owner.root, 11, 400));
    std.mem.writeInt(u128, &invalid.root_incarnation_le, owner.root, .little);
    try std.testing.expectError(error.StorageKernelOwnerStaleDescriptor, invalid.capture(owner.root, 6, 400));
    try std.testing.expectEqual(0, invalid.captured);
    var legacy: abi.SyncTarget = .{};
    try legacy.capture(owner.root, 11, 400);
    try std.testing.expectEqual(11, legacy.sequence);
}
