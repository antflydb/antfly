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

// A maintenance hint owns no database lease and never determines the
// outcome. Every phase is driven from current authenticated Raft reads.
const std = @import("std");
const Probe = @import("statement_entry.zig").ParticipantProbe;

// Coalesce duplicate work across both stages. Retirement uses at most
// half the shared lane. Resolution has a separate worker budget and can
// still run when retirement saturates its allowance.
pub const HintAdmission = struct {
    const recovery_capacity = @import("antfly_runtime_fs").threaded_io_limits.backend_runtime_transaction_recovery;

    // A bit identifies a reservation, never a hash of a transaction. The
    // first slots are reserved for resolution so sealed work cannot claim
    // them. Serialize only the bounded key scan and slot assignment. Worker
    // teardown only clears a bit and never needs the admission gate.
    pub const Key = struct { coordinator: u64, id: [16]u8 };
    const recovery_mask: u64 = (1 << recovery_capacity) - 1;
    gate: std.atomic.Mutex = .unlocked,
    keys: [64]Key = undefined,
    active: std.atomic.Value(u64) = .init(0),
    followers: std.atomic.Value(u8) = .init(0),

    fn reserve(self: *@This(), key: Key, lane: u64, capacity: u32, used_slots: ?*u8) !u64 {
        @import("antfly_platform").sync.lockYielding(&self.gate);
        defer self.gate.unlock();
        const used = self.active.load(.acquire);
        const free = lane & ~used;
        // Sample the same pre-reservation mask used to decide admission.
        // Release is lock-free, so a second load could describe a later state.
        const in_use = @popCount(used & lane) + if (lane == recovery_mask)
            @as(u8, 0)
        else
            self.followers.load(.acquire);
        if (used_slots) |count| count.* = in_use;
        // A duplicate is already represented. It must not stop the
        // durable scan ahead of unrelated work, even at full capacity.
        var occupied = used;
        while (occupied != 0) : (occupied &= occupied - 1) {
            if (std.meta.eql(self.keys[@ctz(occupied)], key)) return error.TimelineHintActive;
        }
        if (free == 0 or in_use >= capacity) return error.ResourceBudgetExceeded;
        const slot = free & (0 -% free);
        self.keys[@ctz(slot)] = key;
        _ = self.active.fetchOr(slot, .release);
        return slot;
    }

    pub fn retirementCapacity(workers: u32) u8 {
        return @intCast(@min(workers / 2, @popCount(~recovery_mask)));
    }

    // Count follower work against the same maintenance budget as its
    // parent. Never queue waiting for a child slot. The parent can make
    // progress alone, and resolution has independent admission.
    pub fn borrowFollowers(self: *@This(), workers: u32, requested: usize) u8 {
        @import("antfly_platform").sync.lockYielding(&self.gate);
        defer self.gate.unlock();
        const parents = @popCount(self.active.load(.acquire) & ~recovery_mask);
        const used = self.followers.load(.acquire);
        const capacity = retirementCapacity(workers);
        // Leave at least half of this allowance for independent decisions.
        const count: u8 = @intCast(@min(requested, capacity / 2 -| used, capacity -| parents -| used));
        // The parent runs one delivery itself. Even one child can overlap it.
        if (count == 0) return 0;
        _ = self.followers.fetchAdd(count, .acq_rel);
        return count;
    }

    pub fn returnFollowers(self: *@This(), count: u8) void {
        const used = self.followers.fetchSub(count, .release);
        // A partial dispatch returns its unused tail before joining the
        // submitted prefix. Either part can consist of a single follower.
        std.debug.assert(count != 0 and used >= count);
    }

    pub fn reserveRetirement(self: *@This(), key: Key, workers: u32, used_slots: ?*u8) !u64 {
        return self.reserve(key, ~recovery_mask, retirementCapacity(workers), used_slots);
    }

    pub fn retirement(self: *@This(), key: Key, workers: u32) !u64 {
        return self.reserveRetirement(key, workers, null) catch |err| switch (err) {
            error.TimelineHintActive => error.ResourceBudgetExceeded,
            else => err,
        };
    }

    pub fn recovery(self: *@This(), key: Key) !u64 {
        return self.reserve(key, recovery_mask, recovery_capacity, null);
    }

    pub fn release(self: *@This(), slot: u64) void {
        const prior = self.active.fetchAnd(~slot, .release);
        std.debug.assert(@popCount(slot) == 1 and prior & slot != 0);
    }
};

test "retained read client search cohort distinguishes duplicate retirement from capacity at admission" {
    var slots: HintAdmission = .{};
    const first: HintAdmission.Key = .{ .coordinator = 7, .id = @splat(0) };
    const second: HintAdmission.Key = .{ .coordinator = 8, .id = first.id };
    var used: u8 = 99;
    const resolving = try slots.recovery(first);
    defer slots.release(resolving);
    try std.testing.expectError(error.TimelineHintActive, slots.reserveRetirement(first, 2, &used));
    try std.testing.expectEqual(0, used);
    const retiring = try slots.reserveRetirement(second, 2, &used);
    defer slots.release(retiring);
    try std.testing.expectEqual(0, used);
    try std.testing.expectError(error.TimelineHintActive, slots.reserveRetirement(second, 2, &used));
    try std.testing.expectEqual(1, used);
    try std.testing.expectError(error.ResourceBudgetExceeded, slots.reserveRetirement(.{ .coordinator = 9, .id = first.id }, 2, &used));
    try std.testing.expectEqual(HintAdmission.retirementCapacity(2), used);
    try std.testing.expectEqual(@as(u8, @popCount(~HintAdmission.recovery_mask)), HintAdmission.retirementCapacity(std.math.maxInt(u32)));
}

test "retained read client search cohort charges retirement followers without consuming resolution" {
    var slots: HintAdmission = .{};
    const key: HintAdmission.Key = .{ .coordinator = 7, .id = @splat(0) };
    const parent = try slots.retirement(key, 12);
    defer slots.release(parent);
    try std.testing.expectEqual(1, slots.borrowFollowers(12, 1));
    slots.returnFollowers(1);
    const group = slots.borrowFollowers(12, 8);
    try std.testing.expectEqual(3, group);
    try std.testing.expectEqual(0, slots.borrowFollowers(12, 2));
    var used: u8 = 0;
    const other = try slots.reserveRetirement(.{ .coordinator = 8, .id = key.id }, 12, &used);
    defer slots.release(other);
    try std.testing.expectEqual(4, used);
    const third = try slots.retirement(.{ .coordinator = 9, .id = key.id }, 12);
    defer slots.release(third);
    const next: HintAdmission.Key = .{ .coordinator = 10, .id = key.id };
    try std.testing.expectError(error.ResourceBudgetExceeded, slots.retirement(next, 12));
    const resolution = try slots.recovery(next);
    slots.release(resolution);
    // A rejected tail frees a slot for an independent decision even
    // while two accepted deliveries are outstanding.
    slots.returnFollowers(1);
    const fourth = try slots.reserveRetirement(next, 12, &used);
    defer slots.release(fourth);
    try std.testing.expectEqual(5, used);
    try std.testing.expectEqual(0, slots.borrowFollowers(12, 8));
    slots.returnFollowers(group - 1);
    const pair = slots.borrowFollowers(12, 8);
    try std.testing.expectEqual(2, pair);
    slots.returnFollowers(pair);
    try std.testing.expectEqual(0, slots.followers.load(.acquire));
}

test "retained read client search cohort bounds recovery fanout independently of hint hash" {
    var slots: HintAdmission = .{};
    const first: HintAdmission.Key = .{ .coordinator = 7, .id = @splat(0) };
    const other: HintAdmission.Key = .{ .coordinator = 8, .id = first.id };
    // Pick a distinct transaction mapping to the same legacy hash bit.
    var collision = first;
    for (1..65536) |n| {
        std.mem.writeInt(u16, collision.id[0..2], @intCast(n), .little);
        if (std.hash.Wyhash.hash(7, &first.id) & 63 == std.hash.Wyhash.hash(7, &collision.id) & 63) break;
    } else return error.MissingCollision;
    const retired = try slots.retirement(first, 2);
    try std.testing.expectError(error.ResourceBudgetExceeded, slots.retirement(other, 2));
    try std.testing.expectError(error.TimelineHintActive, slots.recovery(first));
    const a = try slots.recovery(collision);
    const b = try slots.recovery(other);
    // A duplicate of an admitted job must still be distinguishable
    // from a third transaction that cannot fit in the recovery lane.
    try std.testing.expectError(error.TimelineHintActive, slots.recovery(collision));
    const busy = slots.active.load(.acquire);
    try std.testing.expectEqual(@as(u32, 3), @as(u32, @popCount(busy)));
    slots.release(retired);
    try std.testing.expectError(error.ResourceBudgetExceeded, slots.recovery(first));
    try std.testing.expectError(error.ResourceBudgetExceeded, slots.retirement(collision, 2));
    const c = try slots.retirement(first, 2);
    slots.release(a);
    const replacement = try slots.recovery(collision);
    slots.release(replacement);
    slots.release(b);
    slots.release(c);
    try std.testing.expectEqual(@as(u64, 0), slots.active.load(.acquire));
}

pub fn retryStatementObservation(err: anyerror) bool {
    return switch (err) {
        error.ReadUnavailable, error.StorageBusy, error.RaftApplyWriterUnavailable => true,
        else => false,
    };
}

/// Classify only descriptor, prefix and admission reads. An identical
/// storage error after proposal is ambiguous and must never enter here.
fn replicaStorageFailure(err: anyerror) bool {
    return switch (err) {
        error.RecoveryRequired, error.ApplicationRecoveryRequired, error.NoSpaceLeft, error.DiskQuota, error.ApplyStorageFull => true,
        else => false,
    };
}

/// Normalize storage failures only during read or pre-dispatch admission.
pub fn replicaStorageAvailabilityError(err: anyerror) anyerror {
    return if (replicaStorageFailure(err)) error.StorageReadTemporarilyUnavailable else err;
}

pub fn beforeMountedProposal(err: anyerror) anyerror {
    return switch (replicaStorageAvailabilityError(err)) {
        // A failed quorum read cannot admit the command. Let the caller
        // look for a reachable owner instead of polling a partitioned
        // voter as if it were a warming mount. Never classify a proposal
        // or a lost reply by its underlying transport error.
        error.QuorumUnavailable => error.StorageReadTemporarilyUnavailable,
        error.ReadUnavailable, error.StorageReadTemporarilyUnavailable, error.StorageOwnerAdmissionPending, error.UnknownGroup, error.TableNotMounted, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ReadApplyBudgetExhausted => error.MountedOwnerPending,
        else => err,
    };
}

/// A timed-out catalog read while sampling a BEGIN is proof about this
/// attempt only. Pass that fact up to the participant worker. Once choice
/// starts, neither delivery nor apply may infer it from a timeout.
pub fn beforeMountedMutation(rows: ?*const @import("antfly_local_sources").storage_db_types.BatchRequest, err: anyerror) anyerror {
    if (err != error.CatalogRoutingSnapshotTimeout) return beforeMountedProposal(err);
    const request = rows orelse return err;
    const txn = request.transaction orelse return err;
    return if (txn == .begin) error.PreDispatchDecisionAdmissionUnavailable else err;
}

/// Only for admission and explicitly rejected conditional proposals.
/// A BEGIN that could not have won its slot can visit another candidate.
/// Transport errors and application failures have no such proof.
pub fn mountedAdmissionFailure(begins: bool, err: anyerror) anyerror {
    if (!begins) return err;
    return switch (err) {
        error.StorageReadTemporarilyUnavailable, error.PreDispatchDecisionAdmissionUnavailable => error.GroupLeaderUnavailable,
        else => err,
    };
}

/// These mount-local failures occur while gathering the prefix or
/// reserving a proposal, before dispatch. Translate them while still in
/// the storage unit. They have no portable callback error identities.
/// A dispatched command without a proven receipt already carries the
/// distinct RaftBatchWriteOutcomeUnknown outcome, which must pass through.
pub fn mountedDelivery(result: anyerror!void) !void {
    result catch |err| return switch (err) {
        // A sealed configuration refuses new proposals. Refresh routing on
        // both local and forwarded requests before crossing the storage ABI.
        error.ConfigurationSealed => error.TopologyChanged,
        error.MountedOwnerPending,
        error.TableNotMounted,
        error.ReadSlotUnavailable,
        error.PayloadUnavailable,
        error.ProposalBudgetExhausted,
        error.ReadApplyBudgetExhausted,
        => error.StorageReadTemporarilyUnavailable,
        // A raw storage failure escaping the proposal path has no proof of
        // rejection. Preserve ambiguity, including across the storage ABI.
        else => if (replicaStorageFailure(err)) error.RaftBatchWriteOutcomeUnknown else err,
    };
}

test "retained read client search cohort preserves uncertainty at the mounted delivery boundary" {
    for ([_]anyerror{
        error.MountedOwnerPending, error.TableNotMounted,         error.ReadSlotUnavailable,
        error.PayloadUnavailable,  error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted,
    }) |failure| try std.testing.expectError(error.StorageReadTemporarilyUnavailable, mountedDelivery(failure));
    for ([_]anyerror{
        error.RaftBatchWriteOutcomeUnknown, error.DecisionConflict, error.EnrichmentWaitTimeout,
        error.DeadlineExceeded,             error.Canceled,         error.PreDispatchDecisionAdmissionUnavailable,
    }) |failure| try std.testing.expectError(failure, mountedDelivery(failure));
    try std.testing.expectError(error.TopologyChanged, mountedDelivery(error.ConfigurationSealed));
    for ([_]anyerror{ error.RecoveryRequired, error.ApplicationRecoveryRequired, error.NoSpaceLeft, error.DiskQuota, error.ApplyStorageFull }) |failure| {
        try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, replicaStorageAvailabilityError(failure));
        try std.testing.expectEqual(error.MountedOwnerPending, beforeMountedProposal(failure));
        try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, mountedDelivery(failure));
    }
    const isolated = beforeMountedProposal(error.QuorumUnavailable);
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, mountedDelivery(isolated));
    try std.testing.expectEqual(error.GroupLeaderUnavailable, mountedAdmissionFailure(true, isolated));
    // A raw error after dispatch is not proof of non-delivery.
    try std.testing.expectError(error.QuorumUnavailable, mountedDelivery(error.QuorumUnavailable));
    try mountedDelivery({});
}

/// Used only between read-only attempts after releasing owner and Raft
/// locks. Never wrap an append, a delivery or a transaction in this loop.
pub const ObservationBudget = struct {
    deadline: u64,
    pause: u64 = std.time.ns_per_ms,
    owner_pause: u64 = std.time.ns_per_ms,
    // A fresh, anonymous document proposal can only lose its exact slot
    // before dispatch or to a different chosen value. Other gateways and
    // background closes may keep advancing that slot under contention.
    follow_prefix: bool = false,

    pub fn delay(self: *@This(), err: anyerror, now: u64) !u64 {
        if (err == error.MountedOwnerPending) {
            // Reacquiring a cold owner may outlast a single latch conflict.
            // No lease or prepared proposal is held between observations.
            const wait = self.owner_pause;
            if (self.deadline -| now <= wait) return error.StorageReadTemporarilyUnavailable;
            self.owner_pause = @min(25 * std.time.ns_per_ms, wait * 2);
            return wait;
        }
        // A failed prefix comparison proves this proposal did not win
        // the slot. Preserve that fact if the short retry budget expires.
        const prefix_moved = err == error.PrefixChanged;
        const wait = self.pause;
        if (prefix_moved and self.follow_prefix) {
            if (self.deadline -| now <= wait) return exhausted(err);
            self.pause = @min(16 * std.time.ns_per_ms, wait * 2);
            return wait;
        }
        if (!prefix_moved and !retryStatementObservation(err)) return err;
        if (wait > 4 * std.time.ns_per_ms or self.deadline -| now <= wait) return exhausted(err);
        self.pause *= 2;
        return wait;
    }

    pub fn exhausted(err: anyerror) anyerror {
        return switch (err) {
            error.PrefixChanged, error.MountedOwnerPending => error.StorageReadTemporarilyUnavailable,
            else => err,
        };
    }
};

test "mounted document admission follows competing choices only within the original deadline" {
    const ms = std.time.ns_per_ms;
    var b = ObservationBudget{ .deadline = 80 * ms, .follow_prefix = true };
    var now: u64 = 0;
    for ([_]u64{ 1, 2, 4, 8, 16, 16, 16 }) |delay| {
        try std.testing.expectEqual(delay * ms, try b.delay(error.PrefixChanged, now));
        now += delay * ms;
    }
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, b.delay(error.PrefixChanged, now + ms));
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, b.delay(error.RaftBatchWriteOutcomeUnknown, now));
    try std.testing.expectError(error.Canceled, b.delay(error.Canceled, now));
    try std.testing.expectEqual(80 * ms, b.deadline);
}

test "retained read client search cohort bounds coordinator recapture without renewing observation deadline" {
    const ms = std.time.ns_per_ms;
    var b = ObservationBudget{ .deadline = 10 * ms };
    try std.testing.expectError(error.NotLeader, b.delay(error.NotLeader, 0));
    try std.testing.expectError(error.TopologyChanged, b.delay(error.TopologyChanged, 0));
    try std.testing.expectError(error.Canceled, b.delay(error.Canceled, 0));
    try std.testing.expectEqual(ms, try b.delay(error.ReadUnavailable, 0));
    try std.testing.expectEqual(2 * ms, try b.delay(error.StorageBusy, ms));
    try std.testing.expectEqual(4 * ms, try b.delay(error.RaftApplyWriterUnavailable, 3 * ms));
    try std.testing.expectError(error.ReadUnavailable, b.delay(error.ReadUnavailable, 7 * ms));
    var short = ObservationBudget{ .deadline = ms };
    try std.testing.expectError(error.ReadUnavailable, short.delay(error.ReadUnavailable, 0));
}

test "retained read client search cohort certifies catalog timeout only before a mounted BEGIN" {
    const Request = @import("antfly_local_sources").storage_db_types.BatchRequest;
    const begin: Request = .{ .transaction = .{ .begin = .{
        .txn_id = @splat(1),
        .begin_timestamp = 1,
        .created_at_ns = 2,
        .topology_epoch = 3,
        .participants = &.{ "docs", "audit" },
        .ordinary_producer = true,
    } } };
    const timeout = error.CatalogRoutingSnapshotTimeout;
    const proof = beforeMountedMutation(&begin, timeout);
    try std.testing.expectEqual(error.PreDispatchDecisionAdmissionUnavailable, proof);
    try std.testing.expectEqual(error.GroupLeaderUnavailable, mountedAdmissionFailure(true, proof));
    try std.testing.expectEqual(timeout, beforeMountedMutation(null, timeout));
    const prepare: Request = .{ .transaction = .{ .prepare = .{ .txn_id = @splat(1), .topology_epoch = 3 } } };
    const resolve: Request = .{ .transaction = .{ .resolve = .{ .txn_id = @splat(1), .status = .committed, .commit_version = 4 } } };
    for ([_]*const Request{ &.{}, &prepare, &resolve }) |other|
        try std.testing.expectEqual(timeout, beforeMountedMutation(other, timeout));

    // A raw error after a submission must never be treated as admission
    // evidence. A cancelled request also keeps its original error.
    try std.testing.expectEqual(timeout, mountedAdmissionFailure(true, timeout));
    try std.testing.expectError(timeout, mountedDelivery(timeout));
    for ([_]anyerror{ error.RaftBatchWriteOutcomeUnknown, error.ConnectionResetByPeer, error.Canceled, error.Timeout, error.DeadlineExceeded }) |err|
        try std.testing.expectEqual(err, beforeMountedMutation(&begin, err));
}

test "retained read client search cohort distinguishes exhausted mounted prefix from an uncertain delivery" {
    const ms = std.time.ns_per_ms;
    var b = ObservationBudget{ .deadline = 100 * ms };
    for ([_]u64{ 1, 2, 4 }) |pause| try std.testing.expectEqual(pause * ms, try b.delay(error.PrefixChanged, 0));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, b.delay(error.PrefixChanged, 0));
    try std.testing.expectEqual(error.MountedOwnerPending, beforeMountedProposal(error.ReadUnavailable));
    for ([_]anyerror{ ObservationBudget.exhausted(error.PrefixChanged), ObservationBudget.exhausted(error.MountedOwnerPending), error.PreDispatchDecisionAdmissionUnavailable }) |err| {
        try std.testing.expectEqual(error.GroupLeaderUnavailable, mountedAdmissionFailure(true, err));
        try std.testing.expectEqual(err, mountedAdmissionFailure(false, err));
    }
    for ([_]anyerror{ error.RaftBatchWriteOutcomeUnknown, error.Timeout, error.Canceled, error.DecisionConflict }) |err|
        try std.testing.expectEqual(err, mountedAdmissionFailure(true, err));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, mountedDelivery(error.StorageReadTemporarilyUnavailable));
    try std.testing.expectError(error.ReadUnavailable, mountedDelivery(error.ReadUnavailable));
    try std.testing.expectError(error.RaftBatchWriteOutcomeUnknown, b.delay(error.RaftBatchWriteOutcomeUnknown, 0));
}

test "retained read client search cohort bounds cold admission without retrying ambiguous writes" {
    const ms = std.time.ns_per_ms;
    var budget = ObservationBudget{ .deadline = 100 * ms };
    for ([_]anyerror{ error.RaftBatchWriteOutcomeUnknown, error.Canceled, error.TopologyChanged, error.RowPolicyDenied, error.ConnectionResetByPeer }) |failure| {
        try std.testing.expectError(failure, budget.delay(beforeMountedProposal(failure), 0));
    }
    // A partitioned voter must yield to the caller without spending
    // either local wait budget. After dispatch the outcome stays unknown.
    const isolated = beforeMountedProposal(error.QuorumUnavailable);
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, budget.delay(isolated, 0));
    try std.testing.expectEqual(error.GroupLeaderUnavailable, mountedAdmissionFailure(true, isolated));
    try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, mountedAdmissionFailure(false, isolated));
    try std.testing.expectError(error.QuorumUnavailable, budget.delay(error.QuorumUnavailable, 0));
    try std.testing.expectError(error.QuorumUnavailable, mountedDelivery(error.QuorumUnavailable));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, budget.delay(error.StorageReadTemporarilyUnavailable, 0));
    var now: u64 = 0;
    for ([_]u64{ 1, 2, 4, 8, 16, 25, 25 }) |pause| {
        const failure = if (now == 0) error.TableNotMounted else error.StorageReadTemporarilyUnavailable;
        try std.testing.expectEqual(pause * ms, try budget.delay(beforeMountedProposal(failure), now));
        now += pause * ms;
    }
    // Owner recovery cannot consume the independent prefix-conflict
    // allowance. Both attempts still spend the same absolute deadline.
    try std.testing.expectEqual(ms, try budget.delay(error.ReadUnavailable, now));
    now += ms;
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, budget.delay(beforeMountedProposal(error.UnknownGroup), now));
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, budget.delay(beforeMountedProposal(error.QuorumUnavailable), now));
}

// Recovery has at most three passes over a validated, fixed-size roster.
// Bound each call independently so a completed prefix of slow, healthy
// participants cannot consume every retry before the last participant.
pub fn operationDeadline(now: u64) u64 {
    return now +| 5 * std.time.ns_per_s;
}

const Proof = @import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.FrozenProof;

/// Recovery operations read a fresh durable decision and take independent
/// proposal barriers. Their leader lease must survive their own completed
/// seal and retirement entries. This is never an append or read proof.
pub fn checkContinuation(previous: Proof, current: Proof) !void {
    if (previous.local_mount == null or previous.incarnation == 0 or previous.applied_index == 0 or previous.term == 0)
        return error.ReadUnavailable;
    try previous.requireMount(current.local_mount);
    if (previous.incarnation != current.incarnation or previous.term != current.term) return error.NotLeader;
    if (current.applied_index < previous.applied_index) return error.ReadUnavailable;
}

// The local catalog is process-local evidence, independent of the Raft
// prefix. Both halves of one participant observation must agree.
pub fn checkParticipantCatalog(before: Proof, after: Proof) !void {
    if (before.local_catalog != after.local_catalog) return error.ReadUnavailable;
}

/// The quorum round must span one Raft leadership and mount. Completed
/// entries before sampling are allowed. The caller must still validate
/// the exact sampled prefix after reading the participant.
pub fn checkParticipantReadStart(before: Proof, sample: Proof) !void {
    if (before.quepaxa != null or sample.quepaxa != null or before.native != null or sample.native != null) return error.ReadUnavailable;
    try checkParticipantCatalog(before, sample);
    try checkContinuation(before, sample);
}

test "retained read client search cohort participant binds the post-quorum prefix" {
    const before: Proof = .{ .incarnation = 2, .term = 3, .applied_index = 10, .local_mount = 5, .local_catalog = 9 };
    var sample = before;
    sample.applied_index += 1;
    try checkParticipantReadStart(before, sample);
    try sample.validate(2, 3, true, 11);
    try std.testing.expectError(error.ReadUnavailable, sample.validate(2, 3, true, 12));
    try std.testing.expectError(error.ReadUnavailable, checkParticipantReadStart(sample, before));
    var replaced = sample;
    replaced.term += 1;
    try std.testing.expectError(error.NotLeader, checkParticipantReadStart(before, replaced));
    replaced = sample;
    replaced.local_catalog = 10;
    try std.testing.expectError(error.ReadUnavailable, checkParticipantReadStart(before, replaced));
    try sample.validate(replaced.incarnation, replaced.term, true, replaced.applied_index);
    try checkParticipantCatalog(sample, sample);
    try std.testing.expectError(error.ReadUnavailable, checkParticipantCatalog(sample, replaced));
    replaced.local_catalog = null;
    try std.testing.expectError(error.ReadUnavailable, checkParticipantCatalog(sample, replaced));
    try std.testing.expectError(error.ReadUnavailable, checkParticipantCatalog(replaced, sample));
}

test "retained read client search cohort recovery continues beyond its own seal on the same leader" {
    const initial: Proof = .{ .incarnation = 2, .term = 3, .applied_index = 10, .local_mount = 5 };
    var sealed = initial;
    sealed.applied_index += 1;
    try checkContinuation(initial, initial);
    try checkContinuation(initial, sealed);
    // Append barriers still require the exact sampled position.
    try std.testing.expectError(error.ReadUnavailable, initial.validate(sealed.incarnation, sealed.term, true, sealed.applied_index));
    try std.testing.expectError(error.ReadUnavailable, checkContinuation(sealed, initial));
    var next = sealed;
    next.applied_index += 1;
    try checkContinuation(sealed, next);
    next.local_mount = null;
    try std.testing.expectError(error.NotLeader, checkContinuation(sealed, next));
    next.local_mount = 6;
    try std.testing.expectError(error.NotLeader, checkContinuation(sealed, next));
    next = sealed;
    next.incarnation += 1;
    try std.testing.expectError(error.NotLeader, checkContinuation(sealed, next));
    next = sealed;
    next.term += 1;
    try std.testing.expectError(error.NotLeader, checkContinuation(sealed, next));
}

pub const Action = enum { resolve, seal, retire, purge };

fn sameDecision(a: Probe, b: Probe) bool {
    return a.count == b.count and a.timestamp == b.timestamp and a.phase == b.phase and
        std.meta.eql(a.logical, b.logical) and a.sameRoster(&b);
}

const Recovery = @import("antfly_local_sources").api_query_contract.operation_trace.Recovery;
const nowNs = @import("antfly_platform").time.monotonicNs;

fn deliver(driver: anytype, stats: *Recovery, group: u64, action: Action) !void {
    const start = nowNs();
    defer stats.observe(switch (action) {
        .resolve => .resolve,
        .seal => .seal,
        .retire => .retire,
        .purge => .purge,
    }, group, nowNs() -| start);
    return driver.send(group, action);
}

fn coordinator(driver: anytype, stats: *Recovery, hint: Probe) !Probe {
    const start = nowNs();
    defer stats.observe(.coordinator, hint.groups[0], nowNs() -| start);
    const current = try driver.coordinator();
    try current.validate(hint.groups[0]);
    if (current.ordinal != 0 or !sameDecision(hint, current)) return error.InvalidTimelineDecision;
    return current;
}

fn follower(driver: anytype, stats: *Recovery, first: Probe, ordinal: usize, action: Action) !Probe {
    const group = first.groups[ordinal];
    const start = nowNs();
    defer stats.observe(.participant, group, nowNs() -| start);
    try driver.beginOperation();
    const observed = try driver.read(group, action);
    try observed.validate(group);
    if (observed.phase == .absent) return observed;
    if (observed.ordinal != ordinal or observed.count != first.count or
        !observed.sameRoster(&first))
        return error.InvalidTimelineDecision;
    if (observed.phase == .committed or observed.phase == .aborted) {
        if (!sameDecision(first, observed)) return error.InvalidTimelineDecision;
    }
    return observed;
}

/// A failure at any send leaves a prefix of durable results. Restart
/// from storage, including when the receiver applied a lost message.
pub fn resumeDecision(driver: anytype, hint: Probe, retry_cut: u64) !void {
    var telemetry = @import("antfly_local_sources").api_query_contract.operation_trace.Span.begin(.recovery);
    var phases: Recovery = .{};
    telemetry.recovery = &phases;
    defer telemetry.finish(null);
    return resumeDecisionInner(driver, &phases, hint, retry_cut) catch |failure| {
        telemetry.failure = failure;
        return failure;
    };
}

fn resumeDecisionInner(driver: anytype, stats: *Recovery, hint: Probe, retry_cut: u64) !void {
    try hint.validate(hint.groups[0]);
    if (hint.ordinal != 0 or (hint.phase != .aborted and hint.phase != .committed)) return error.InvalidTimelineDecision;
    var first = try coordinator(driver, stats, hint);
    const leader = first.groups[0];
    const purge = retry_cut != 0 and first.timestamp < retry_cut;
    const others = first.groups[1..first.count];
    // Trust only the live coordinator. A pre-existing seal can hide an
    // interrupted retirement, even when the incoming hint predates it.
    var already_sealed = first.certified != 0;
    if (!already_sealed) {
        for (others, 1..) |group, i| {
            const member = try follower(driver, stats, first, i, .resolve);
            if (member.retired != 0) {
                // Foreground completion or another voter may have sealed
                // and retired a follower since our coordinator read. Only
                // a fresh matching coordinator seal proves that advance.
                first = try coordinator(driver, stats, hint);
                if (first.certified == 0) return error.InvalidTimelineDecision;
                already_sealed = true;
                break;
            }
            if (member.phase == first.phase) continue;
            if (first.phase == .committed and member.phase != .prepared) return error.IncompletePrepare;
            try deliver(driver, stats, group, .resolve);
        } else {
            try deliver(driver, stats, leader, .seal);
            first = try coordinator(driver, stats, hint);
            if (first.certified == 0) return error.IncompleteDelivery;
        }
    }
    if (first.retired == 0) {
        for (others, 1..) |group, i| {
            // The seal just verified the entire terminal roster. As in
            // foreground delivery, each receiver rechecks the seal and
            // handles a concurrent retirement through terminal replay.
            if (already_sealed) {
                const member = try follower(driver, stats, first, i, .retire);
                if (member.phase != first.phase) return error.IncompleteDelivery;
                if (member.retired != 0) continue;
            }
            try deliver(driver, stats, group, .retire);
        }
        // The terminal batch returns after ordered apply or verified
        // idempotent replay. A lost reply propagates to the recovery loop.
        // A fresh coordinator proof is needed only to authorize deletion.
        try deliver(driver, stats, leader, .retire);
        if (!purge) return;
        first = try coordinator(driver, stats, hint);
        if (first.retired == 0) return error.IncompleteDelivery;
    }
    if (!purge) return;
    for (others, 1..) |group, i| {
        const member = try follower(driver, stats, first, i, .purge);
        if (member.phase == .absent) continue;
        if (member.retired == 0) return error.IncompleteDelivery;
        try deliver(driver, stats, group, .purge);
    }
    try deliver(driver, stats, leader, .purge);
}

test "retained read client search cohort recovers through a delayed completed prefix" {
    const Fake = struct {
        root: Probe,
        now: u64 = 0,
        expires: u64 = operationDeadline(0),
        resolved: bool = false,
        retired: u32 = 0,

        pub fn coordinator(self: *@This()) !Probe {
            return self.root;
        }

        pub fn beginOperation(self: *@This()) !void {
            self.expires = operationDeadline(self.now);
        }

        pub fn read(self: *@This(), group: u64, action: Action) !Probe {
            try std.testing.expectEqual(Action.resolve, action);
            self.now += 350 * std.time.ns_per_ms;
            if (self.now >= self.expires) return error.Timeout;
            if (group == 16 and !self.resolved) return .{};
            var member = self.root;
            member.ordinal = @intCast(group - 1);
            member.certified = 0;
            return member;
        }

        pub fn send(self: *@This(), group: u64, action: Action) !void {
            switch (action) {
                .resolve => {
                    try std.testing.expectEqual(16, group);
                    self.resolved = true;
                },
                .seal => {
                    try std.testing.expect(self.resolved and group == 1);
                    self.root.certified = 1;
                },
                .retire => if (group == 1) {
                    try std.testing.expectEqual(15, self.retired);
                    self.root.retired = 1;
                } else {
                    self.retired += 1;
                },
                .purge => return error.UnexpectedPurge,
            }
        }
    };
    var hint = Probe{ .phase = .aborted, .timestamp = 9, .count = 16 };
    for (hint.groups[0..16], 1..) |*group, i| group.* = i;
    var driver = Fake{ .root = hint };
    try resumeDecision(&driver, hint, 0);
    try std.testing.expect(driver.root.retired == 1 and driver.now > operationDeadline(0));
    // One probe per follower. The newly confirmed seal covers delivery.
    try std.testing.expectEqual(15 * 350 * std.time.ns_per_ms, driver.now);
}

test "retained read client search cohort resumes a single participant after either lost ACK" {
    const local = @import("antfly_local_sources");
    const ordered = @import("statement_entry.zig");
    const Driver = struct {
        record: Probe,
        ack: local.storage_db_types.BatchRequest,
        drop: ?Action = null,
        sent: usize = 0,
        observations: usize = 0,
        leave_unretired: bool = false,

        pub fn coordinator(self: *@This()) !Probe {
            self.observations += 1;
            return self.record;
        }
        pub fn beginOperation(_: *@This()) !void {}
        pub fn read(_: *@This(), _: u64, _: Action) !Probe {
            return error.UnexpectedFollower;
        }
        pub fn send(self: *@This(), group: u64, action: Action) !void {
            try std.testing.expectEqual(7, group);
            try std.testing.expect(!try ordered.terminalReplay(std.testing.allocator, "docs", group, self.ack, self.record));
            switch (action) {
                .seal => {
                    try std.testing.expectEqual(0, self.record.certified);
                    self.record.certified = 1;
                },
                .retire => {
                    try std.testing.expectEqual(1, self.record.certified);
                    if (!self.leave_unretired) self.record.retired = 1;
                },
                else => return error.UnexpectedDelivery,
            }
            self.sent += 1;
            if (action == self.drop) return error.LostReply;
        }
    };
    const name = try local.api_local_transaction_contract.participantIdForGroup(std.testing.allocator, "docs", 7);
    defer std.testing.allocator.free(name);
    // On a one-shard roster, the seal and retirement ACK are byte-identical.
    // Only the durable decision determines which effect is still outstanding.
    const ack = local.storage_db_types.BatchRequest{ .sync_level = .write, .transaction = .{ .acknowledge_many = .{ .txn_id = @splat(7), .participants = &.{name} } } };
    var hint = Probe{ .count = 1, .timestamp = 9, .phase = .committed, .logical = @splat(8) };
    hint.groups[0] = 7;
    for ([_]u64{ 0, hint.timestamp }) |cutoff| {
        var completed = Driver{ .record = hint, .ack = ack };
        try resumeDecision(&completed, hint, cutoff);
        try std.testing.expectEqual(1, completed.record.retired);
        try std.testing.expectEqual(2, completed.observations); // decision and seal
    }
    // Even a success reply cannot replace a retirement proof for purge.
    var unconfirmed = Driver{ .record = hint, .ack = ack, .leave_unretired = true };
    try std.testing.expectError(error.IncompleteDelivery, resumeDecision(&unconfirmed, hint, hint.timestamp + 1));
    try std.testing.expectEqual(3, unconfirmed.observations);
    try std.testing.expectEqual(2, unconfirmed.sent);
    for ([_]Action{ .seal, .retire }) |cut| {
        var before = Driver{ .record = hint, .ack = ack, .drop = cut };
        try std.testing.expectError(error.LostReply, resumeDecision(&before, hint, 0));
        var after = Driver{ .record = before.record, .ack = ack };
        try resumeDecision(&after, hint, 0);
        try std.testing.expectEqual(1, after.observations);
        try resumeDecision(&after, hint, 0);
        try std.testing.expectEqual(2, after.observations);
        try std.testing.expectEqual(2, before.sent + after.sent);
        try std.testing.expect(try ordered.terminalReplay(std.testing.allocator, "docs", 7, ack, after.record));
    }
}

test "retained read client search cohort restarts every completion phase from durable state" {
    const Fake = struct {
        root: Probe,
        other: Probe = .{},
        sends: u32 = 0,
        drop: u32,
        interrupt_before_apply: bool = false,
        race: enum { none, unsealed, conflict, follower, all } = .none,
        reads: usize = 0,

        pub fn beginOperation(_: *@This()) !void {}

        pub fn coordinator(self: *@This()) !Probe {
            return self.root;
        }
        pub fn read(self: *@This(), group: u64, action: Action) !Probe {
            try std.testing.expectEqual(2, group);
            try std.testing.expectEqual(if (self.root.retired != 0) Action.purge else if (self.root.certified != 0) Action.retire else Action.resolve, action);
            self.reads += 1;
            if (action == .resolve and self.race != .none) {
                self.other.retired = 1;
                if (self.race != .unsealed) self.root.certified = 1;
                if (self.race == .all) self.root.retired = 1;
                if (self.race == .conflict) self.root.timestamp += 1;
            }
            return self.other;
        }
        pub fn send(self: *@This(), group: u64, action: Action) !void {
            const local = if (group == 1) &self.root else &self.other;
            switch (action) {
                .resolve => {
                    try std.testing.expect(group == 2 and self.root.certified == 0);
                    if (self.root.phase == .committed) {
                        try std.testing.expect(self.other.phase == .prepared);
                    } else try std.testing.expect(self.other.phase == .absent);
                    if (self.interrupt_before_apply) return error.LostReply;
                    self.other = self.root;
                    self.other.ordinal = 1;
                },
                .seal => {
                    try std.testing.expect(group == 1 and sameDecision(self.root, self.other) and self.root.certified == 0);
                    self.root.certified = 1;
                },
                .retire => {
                    try std.testing.expect(self.root.certified == 1 and local.retired == 0);
                    if (group == 1) try std.testing.expectEqual(1, self.other.retired);
                    local.retired = 1;
                },
                .purge => {
                    try std.testing.expect(self.root.retired == 1 and local.retired == 1);
                    if (group == 1) try std.testing.expect(self.other.phase == .absent);
                    local.* = .{};
                },
            }
            self.sends += 1;
            if (self.sends == self.drop) return error.LostReply;
        }
    };
    var hint = Probe{ .phase = .aborted, .timestamp = 9, .count = 2 };
    hint.groups[0] = 1;
    hint.groups[1] = 2;
    for (1..7) |drop| {
        var durable = Fake{ .root = hint, .drop = @intCast(drop) };
        try std.testing.expectError(error.LostReply, resumeDecision(&durable, hint, 10));
        if (durable.root.phase != .absent) try resumeDecision(&durable, hint, 10);
        try std.testing.expectEqual(6, durable.sends);
        try std.testing.expect(durable.root.phase == .absent and durable.other.phase == .absent);
    }
    // The same ambiguous response may precede or follow participant
    // apply. Replace the worker with only durable probes, dropping all
    // progress counters and fault state. Even a stale hint after retirement
    // must not cause a second delivery or a second decision.
    var commit = hint;
    commit.phase = .committed;
    commit.logical = @splat(7);
    var vote = commit;
    vote.phase = .prepared;
    vote.ordinal = 1;
    vote.logical = @splat(5);
    for (0..5) |boundary| {
        var original = Fake{
            .root = commit,
            .other = vote,
            .interrupt_before_apply = boundary == 0,
            .drop = @intCast(boundary),
        };
        try std.testing.expectError(error.LostReply, resumeDecision(&original, commit, 0));
        try std.testing.expectEqual(boundary, original.sends);
        var replacement = Fake{ .root = original.root, .other = original.other, .drop = 0 };
        var conflicting = commit;
        conflicting.logical = @splat(8);
        try std.testing.expectError(error.InvalidTimelineDecision, resumeDecision(&replacement, conflicting, 0));
        try std.testing.expectEqual(0, replacement.sends);
        try resumeDecision(&replacement, commit, 0);
        // A lost seal or follower retirement reply requires a fresh
        // observation. A fully retired coordinator requires no probes.
        try std.testing.expectEqual(@as(usize, if (boundary == 4) 0 else 1), replacement.reads);
        try std.testing.expect(sameDecision(commit, replacement.root) and sameDecision(commit, replacement.other));
        try std.testing.expect(replacement.root.certified == 1 and replacement.root.retired == 1 and replacement.other.retired == 1);
        try std.testing.expectEqual(4, original.sends + replacement.sends);
        try resumeDecision(&replacement, commit, 0);
        try std.testing.expectEqual(4, original.sends + replacement.sends);
    }

    // A second worker advances completion between the coordinator
    // and follower observations. Never reseal from a partial roster.
    var delivered = commit;
    delivered.ordinal = 1;
    var raced = Fake{ .root = commit, .other = delivered, .drop = 0, .race = .follower };
    try resumeDecision(&raced, commit, 0);
    try std.testing.expect(raced.sends == 1 and raced.root.retired == 1);
    raced = .{ .root = commit, .other = delivered, .drop = 0, .race = .all };
    try resumeDecision(&raced, commit, 0);
    try std.testing.expect(raced.sends == 0 and raced.reads == 1);
    inline for (.{ .unsealed, .conflict }) |fault| {
        raced = .{ .root = commit, .other = delivered, .drop = 0, .race = fault };
        try std.testing.expectError(error.InvalidTimelineDecision, resumeDecision(&raced, commit, 0));
        try std.testing.expectEqual(0, raced.sends);
    }

    var fresh = Fake{ .root = hint, .drop = 0 };
    try resumeDecision(&fresh, hint, 9);
    try std.testing.expectEqual(4, fresh.sends);
    try resumeDecision(&fresh, hint, 0);
    try std.testing.expectEqual(4, fresh.sends);
    fresh.root.timestamp = 10;
    try std.testing.expectError(error.InvalidTimelineDecision, resumeDecision(&fresh, hint, 11));
    try std.testing.expectEqual(4, fresh.sends);
}

test "retained read client search cohort replaces both range leaders after lost completion replies" {
    try checkLeaderReplacement(false);
    try checkLeaderReplacement(true);
}

fn checkLeaderReplacement(multiple_tables: bool) !void {
    const Plan = @import("statement_entry.zig").DecisionPlan;
    const id: [16]u8 = @splat(8);
    const Ranges = struct {
        state: [2]Probe,
        leaders: [2]Proof,
        applied: [4]u8 = @splat(0),

        fn slot(group: u64) !usize {
            return switch (group) {
                11 => 0,
                22 => 1,
                else => error.InvalidTimelineOwner,
            };
        }
    };
    const Witness = struct {
        ranges: *Ranges,
        held: [2]Proof,

        pub fn read(self: *const @This(), group: u64, txn: [16]u8) !Probe {
            if (!std.meta.eql(id, txn)) return error.InvalidTimelineDecision;
            const i = try Ranges.slot(group);
            try checkParticipantReadStart(self.held[i], self.ranges.leaders[i]);
            return self.ranges.state[i];
        }
    };
    const Driver = struct {
        witness: Witness,
        lose: ?Action = null,

        pub fn beginOperation(self: *@This()) !void {
            try checkContinuation(self.witness.held[0], self.witness.ranges.leaders[0]);
        }

        pub fn coordinator(self: *@This()) !Probe {
            try self.beginOperation();
            return self.witness.read(11, id);
        }

        pub fn read(self: *@This(), group: u64, _: Action) !Probe {
            return self.witness.read(group, id);
        }

        pub fn send(self: *@This(), group: u64, action: Action) !void {
            try self.beginOperation();
            const i = try Ranges.slot(group);
            const here = try self.witness.read(group, id);
            const ranges = self.witness.ranges;
            const index: usize = switch (action) {
                .resolve => blk: {
                    try std.testing.expect(i == 1 and here.phase == .prepared);
                    const plan = try Plan.collect(id, true, ranges.state[0].timestamp, here, &self.witness);
                    ranges.state[i].phase = .committed;
                    ranges.state[i].timestamp = plan.resolve.timestamp;
                    ranges.state[i].logical = plan.resolve.logical.?;
                    break :blk 0;
                },
                .seal, .retire => blk: {
                    _ = try Plan.collectCompletion(id, group, here, &self.witness);
                    if (action == .seal) {
                        try std.testing.expect(i == 0 and here.certified == 0);
                        ranges.state[0].certified = 1;
                        break :blk 1;
                    }
                    ranges.state[i].retired = 1;
                    break :blk if (i == 1) 2 else 3;
                },
                .purge => return error.UnexpectedPurge,
            };
            ranges.leaders[i].applied_index += 1;
            ranges.applied[index] += 1;
            if (self.lose == action) return error.LostReply;
        }
    };

    var decision = Probe{ .phase = .committed, .timestamp = 9, .count = 2, .logical = @splat(7) };
    decision.groups[0] = 11;
    decision.groups[1] = 22;
    if (multiple_tables) {
        decision.lineages[0] = @splat(23);
        decision.lineages[1] = @splat(24);
    }
    var vote = decision;
    vote.phase = .prepared;
    vote.ordinal = 1;
    vote.logical = @splat(5);
    for ([_]Action{ .resolve, .seal, .retire }) |loss| {
        var ranges = Ranges{
            .state = .{ decision, vote },
            .leaders = .{
                .{ .incarnation = 2, .term = 3, .local_mount = 5, .applied_index = 10 },
                .{ .incarnation = 7, .term = 8, .local_mount = 9, .applied_index = 20 },
            },
        };
        var first = Driver{ .witness = .{ .ranges = &ranges, .held = ranges.leaders }, .lose = loss };
        try std.testing.expectError(error.LostReply, resumeDecision(&first, decision, 0));
        const applied = ranges.applied;

        // The transaction roster is immutable across changes of physical
        // leaders. Replacing just the coordinator cannot renew a peer read.
        for (&ranges.leaders) |*proof| {
            proof.term += 1;
            proof.incarnation += 10;
            proof.local_mount = proof.local_mount.? + 10;
        }
        try std.testing.expectError(error.NotLeader, resumeDecision(&first, decision, 0));
        var next = Driver{ .witness = first.witness };
        next.witness.held[0] = ranges.leaders[0];
        try std.testing.expectError(error.NotLeader, resumeDecision(&next, decision, 0));
        try std.testing.expectEqualDeep(applied, ranges.applied);

        next.witness.held[1] = ranges.leaders[1];
        var moved = decision;
        moved.groups[1] = 23;
        try std.testing.expectError(error.InvalidTimelineDecision, resumeDecision(&next, moved, 0));
        if (multiple_tables) {
            // A fresh owner is admissible. A restored table with a new
            // authority at the very same group is not the former voter.
            ranges.state[1].lineages[1][0] ^= 1;
            try std.testing.expectError(error.InvalidTimelineDecision, resumeDecision(&next, decision, 0));
            try std.testing.expectEqualDeep(applied, ranges.applied);
            ranges.state[1].lineages[1][0] ^= 1;
        }
        try resumeDecision(&next, decision, 0);
        try resumeDecision(&next, decision, 0);
        try std.testing.expectEqualDeep([4]u8{ 1, 1, 1, 1 }, ranges.applied);
        try std.testing.expectEqual(1, ranges.state[0].certified);
        for (ranges.state) |state| try std.testing.expect(state.retired == 1 and sameDecision(decision, state));
    }
}

test "retained read client search cohort recovers a partial roster without satisfying a full index wait" {
    const ordered = @import("statement_entry.zig");
    const types = @import("antfly_local_sources").storage_db_types;
    const Context = @import("antfly_local_sources").api_operation.RequestContext;
    const id: [16]u8 = @splat(81);
    const Owners = struct {
        records: [3]Probe,
        fail_after: ?Action = null,
        sends: usize = 0,
        indexed: bool = false,
        waits: usize = 0,

        pub fn coordinator(self: *@This()) !Probe {
            return self.records[0];
        }
        pub fn beginOperation(_: *@This()) !void {}
        pub fn read(self: *@This(), group: u64, _: Action) !Probe {
            return self.records[@intCast(group - 1)];
        }
        pub fn send(self: *@This(), group: u64, action: Action) !void {
            const local = &self.records[@intCast(group - 1)];
            switch (action) {
                .resolve => {
                    try std.testing.expect(local.phase == .prepared and group != 1);
                    const ordinal = local.ordinal;
                    local.* = self.records[0];
                    local.ordinal = ordinal;
                },
                .seal, .retire => {
                    // Use the same roster checks as the receiving owner.
                    _ = try ordered.DecisionPlan.collectCompletion(id, group, local.*, View{ .records = &self.records });
                    if (action == .seal) {
                        try std.testing.expect(group == 1 and local.certified == 0);
                        local.certified = 1;
                    } else local.retired = 1;
                },
                .purge => return error.UnexpectedPurge,
            }
            self.sends += 1;
            if (group == 2 and self.fail_after == action) return error.LostReply;
        }
        pub fn waitForCurrentSyncGroupLocalWithContext(_: *@This(), _: u64, _: []const u8, _: types.SyncLevel, _: Context) !void {
            return error.MissingOwnerFence;
        }
        pub fn waitForSyncGroupLocalAtRoot(self: *@This(), group: u64, table: []const u8, level: types.SyncLevel, ctx: Context, cut: @import("visibility_wait.zig").AppliedTarget) !void {
            try ctx.cancellation.check();
            try std.testing.expectEqualStrings("docs", table);
            try std.testing.expect(group == 2 and level == .full_index and self.records[1].retired == 1);
            if (cut.root != 42) return error.StorageKernelOwnerStaleDescriptor;
            self.waits += 1;
            if (!self.indexed) return error.EnrichmentRetryInProgress;
        }

        const View = struct {
            records: *const [3]Probe,
            pub fn read(self: @This(), group: u64, key: [16]u8) !Probe {
                try std.testing.expectEqualDeep(id, key);
                return self.records[@intCast(group - 1)];
            }
            pub fn readCurrent(self: @This(), group: u64, key: [16]u8) !Probe {
                return self.read(group, key);
            }
        };
    };
    var first = Probe{ .phase = .committed, .timestamp = 91, .count = 3, .logical = @splat(7) };
    first.groups[0..3].* = .{ 1, 2, 3 };
    var second = first;
    second.phase = .prepared;
    second.logical = @splat(5);
    second.ordinal = 1;
    var third = second;
    third.ordinal = 2;
    const wait = @import("visibility_wait.zig").VisibilityWait{ .clock = .{}, .cancellation = .none };
    // Retire only after delivery. A conflicting hint can still be lost
    // between reservation and dispatch. Discard both volatile jobs, then
    // let a new owner discover the committed roster in its durable scan.
    {
        const key = HintAdmission.Key{ .coordinator = first.groups[0], .id = id };
        var slots = HintAdmission{};
        const pending = try slots.recovery(key);
        try std.testing.expectError(error.TimelineHintActive, slots.reserveRetirement(key, 2, null));
        slots.release(pending);
        var restored = Owners{ .records = .{ first, first, first } };
        restored.records[1].ordinal = 1;
        restored.records[2].ordinal = 2;
        const hint = try restored.coordinator();
        const retry = try slots.recovery(key);
        defer slots.release(retry);
        try resumeDecision(&restored, hint, 0);
        try std.testing.expectEqual(4, restored.sends);
        try std.testing.expectEqual(1, restored.records[0].certified);
        for (restored.records) |record| try std.testing.expectEqual(1, record.retired);
        try std.testing.expectError(error.EnrichmentRetryInProgress, wait.waitAppliedOwner(&restored, 2, "docs", .full_index, .{ .root = 42 }));
    }
    for ([_]Action{ .resolve, .retire }) |phase| {
        var old = Owners{ .records = .{ first, second, third }, .fail_after = phase };
        // Foreground collects its decision before the background worker wins.
        const plan = try ordered.DecisionPlan.collect(id, true, first.timestamp, second, Owners.View{ .records = &old.records });
        try std.testing.expectError(error.LostReply, resumeDecision(&old, first, 0));
        // Only the first follower advanced. Discard all coordinator state.
        try std.testing.expect(old.records[1].phase != old.records[2].phase or old.records[1].retired != old.records[2].retired);
        var next = Owners{ .records = old.records };
        try resumeDecision(&next, first, 0);
        try resumeDecision(&next, first, 0);
        try std.testing.expectEqual(6, old.sends + next.sends);
        for (next.records) |member| try std.testing.expect(sameDecision(first, member) and member.retired == 1);

        // A recovered terminal record covers application only. The original
        // foreground request still needs the projection on the proven root.
        const req = types.BatchRequest{ .transaction = .{ .resolve = .{ .txn_id = id, .status = .committed, .commit_version = first.timestamp } }, .sync_level = .full_index };
        try std.testing.expect(try ordered.confirmReplay(std.testing.allocator, "docs", 2, req, next.records[1], &plan, Owners.View{ .records = &next.records }));
        try std.testing.expectError(error.EnrichmentRetryInProgress, wait.waitAppliedOwner(&next, 2, "docs", req.sync_level, .{ .root = 42 }));
        next.indexed = true;
        try std.testing.expectError(error.EnrichmentRetryInProgress, wait.waitAppliedOwner(&next, 2, "docs", req.sync_level, .{ .root = 43 }));
        try wait.waitAppliedOwner(&next, 2, "docs", req.sync_level, .{ .root = 42 });
        try std.testing.expectEqual(2, next.waits);
    }
}

/// Wall time only permits proposing an abort. It never decides visibility.
/// A changed vote, roster, identity or begin timestamp cancels the attempt.
pub fn requireExpired(expected: Probe, current: Probe, now: u64, timeout: u64) !void {
    try current.validate(current.groups[0]);
    if (current.ordinal != 0 or (current.phase != .begun and current.phase != .prepared) or
        !std.meta.eql(expected, current) or timeout == 0 or current.created_at == 0 or current.created_at >= now -| timeout)
        return error.InvalidTimelineDecision;
}

test "retained read client search cohort only expires unchanged coordinator reservations" {
    var state = Probe{ .phase = .begun, .timestamp = 10, .created_at = 20, .count = 2 };
    state.groups[0] = 1;
    state.groups[1] = 2;
    try std.testing.expectError(error.InvalidTimelineDecision, requireExpired(state, state, 30, 10));
    try requireExpired(state, state, 31, 10);
    var changed = state;
    changed.timestamp += 1;
    try std.testing.expectError(error.InvalidTimelineDecision, requireExpired(state, changed, 31, 10));
    changed.ordinal = 1;
    try std.testing.expectError(error.InvalidTimelineDecision, requireExpired(changed, changed, 31, 10));
}
