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

//! Drive one committed membership change at a time. The retained log,
//! metadata reservation and activated predecessor are the restart cursor.
//! Only locally verified acknowledgments are cached. They never cross the
//! control channel or survive a new election or a changed roster report.
const std = @import("std");
const raft = @import("raft_engine").core;
const Host = @import("../raft/host.zig").Host;
const Wal = @import("../raft/storage/wal_replica_state.zig").WalReplicaState;
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const signer = @import("../raft/transport/managed_checkpoint_signer.zig");
const keys = @import("antfly_local_sources").storage_db_root_signing_identity;
const successor = @import("../metadata/managed_checkpoint_successor.zig");
const Phase = @import("../metadata/managed_membership_intent.zig").Phase;
const max_replicas = @import("../metadata/managed_replica_cohort.zig").max_replicas;
const Mount = @import("runtime.zig").IncomingLearnerMount;
const A = std.mem.Allocator;

pub const Request = struct {
    operation: [32]u8,
    phase: Phase,
    barrier: activation.Cut,
    node: u64,

    /// The authenticated peer supplies only the requested cut. The voter
    /// independently reconstructs the message from its own committed WAL.
    pub fn acknowledge(
        self: Request,
        a: A,
        io: std.Io,
        root: []const u8,
        requester: u64,
        prepared: *const successor.Prepared,
        wal: *Wal,
        status: raft.Status,
        owner: Wal.PlacementOwner,
    ) !activation.Approval {
        if (self.phase == .learner or requester == 0 or requester != self.barrier.leader or
            self.node != owner.node or owner.replica == 0 or owner.replica > prepared.voters.len or
            !std.meta.eql(self.operation, prepared.operation))
            return error.CheckpointActivationChanged;
        const voter = prepared.voters[@intCast(owner.replica - 1)];
        const message = try prepared.acknowledgmentMessage(a, wal, status, owner, self.phase);
        if (!std.meta.eql(message, try voter.message(self.barrier))) return error.CheckpointActivationChanged;
        var identity = try keys.load(a, io, root);
        defer std.crypto.secureZero(u8, &identity.seed);
        if (identity.root_incarnation != voter.physical_root or
            !std.meta.eql(identity.public_key, voter.classical_key)) return error.StoreRootEnrollmentChanged;
        const local: signer.Owner = .{ .incarnation = voter.physical_root, .classical_public_key = voter.classical_key };
        return .{
            .classical = try identity.sign(&message),
            .pq = try local.sign(a, io, root, voter.pq_key_id, &message, .raft_checkpoint_policy_activation),
        };
    }
};

/// Only emitted before proposal admission. An uncertain submission can
/// never turn into a permission to try the same step again.
const Waiting = struct { phase: Phase, leader: u64, term: u64, applied: u64 };

pub const Action = union(enum) {
    request: Request,
    waiting: Waiting,
    proposed: Host.MembershipProposal,
    exited,
};

pub const Round = struct {
    const Barrier = struct {
        operation: [32]u8,
        phase: Phase,
        cut: activation.Cut,
    };

    active: ?Barrier = null,
    count: usize = 0,
    receipts: [max_replicas]activation.Verified = undefined,

    pub fn reset(self: *Round) void {
        self.count = 0;
        self.active = null;
    }

    /// Return the next missing voter in canonical order. A different
    /// barrier invalidates the entire set, even for unchanged voters.
    pub fn next(self: *Round, prepared: *const successor.Prepared, phase: Phase, cut: activation.Cut) !?Request {
        if (phase == .learner or prepared.count == 0 or prepared.count > max_replicas or
            prepared.voters.len != prepared.count or prepared.keys.len != prepared.count or
            !std.meta.eql(cut.metadata_incarnation, prepared.cluster) or cut.data_group != prepared.cut.group or
            cut.catalog_revision != prepared.catalog_revision or !std.meta.eql(cut.cohort, prepared.successor))
            return error.CheckpointActivationChanged;
        const expected: Barrier = .{ .phase = phase, .cut = cut, .operation = prepared.operation };
        if (self.active == null or !std.meta.eql(self.active.?, expected)) {
            self.reset();
            self.active = expected;
        }
        if (self.count == prepared.count) return null;
        if (self.count > prepared.count) return error.CheckpointActivationChanged;
        return .{
            .operation = prepared.operation,
            .phase = phase,
            .barrier = cut,
            .node = prepared.voters[self.count].node,
        };
    }

    /// Accept one response to the outstanding request. Retry of an
    /// authenticated response is harmless and cannot replace a missing vote.
    pub fn accept(self: *Round, prepared: *const successor.Prepared, request: Request, proof: *const activation.Approval) !void {
        const active = self.active orelse return error.CheckpointActivationChanged;
        if (!std.meta.eql(active.operation, prepared.operation) or !std.meta.eql(active.operation, request.operation) or
            active.phase != request.phase or !std.meta.eql(active.cut, request.barrier) or
            active.cut.catalog_revision != prepared.catalog_revision or self.count > prepared.count or
            prepared.count > max_replicas or prepared.keys.len != prepared.count or prepared.voters.len != prepared.count)
            return error.CheckpointActivationChanged;
        const authenticated = try prepared.verifyAcknowledgment(active.cut, request.node, proof);
        for (self.receipts[0..self.count]) |receipt| {
            if (receipt.node != request.node) continue;
            if (!std.meta.eql(receipt, authenticated)) return error.CheckpointActivationChanged;
            return;
        }
        if (self.count == prepared.count or prepared.voters[self.count].node != request.node)
            return error.CheckpointActivationChanged;
        self.receipts[self.count] = authenticated;
        self.count += 1;
    }

    pub fn verified(self: *const Round) []const activation.Verified {
        return self.receipts[0..self.count];
    }

    /// Call on the serialized owner lane after refreshing the authenticated
    /// reservation. No network waits occur under the Raft lock. An uncertain
    /// proposal is resolved by observing the WAL on the next call.
    pub fn advance(self: *Round, a: A, mount: *Mount, replacement: successor.Replacement) !Action {
        try mount.floor.require(replacement);
        const prepared = try replacement.prepare(a);
        return self.advancePrepared(a, mount, &prepared);
    }

    fn advancePrepared(self: *Round, a: A, mount: *Mount, prepared: *const successor.Prepared) !Action {
        try requireMounted(mount, prepared);
        const host = mount.host.raft.host;
        const replica = &mount.host.replica;
        const owner = replica.membership_slot.?.owner;
        const status = host.raftStatus(owner.group_id) orelse return error.UnknownGroup;
        if (status.soft.role != .leader or status.soft.leader_id != owner.node) return error.NotLeader;
        const phase = try prepared.observe(a, &replica.wal, status, owner) orelse {
            self.reset();
            return .exited;
        };
        if (phase == .learner) {
            self.reset();
        } else {
            const barrier = try prepared.pendingBarrier(a, &replica.wal, status, owner);
            if (try self.next(prepared, phase, barrier)) |request| return .{ .request = request };
        }
        try mount.requireCurrent();
        // A heartbeat interval can clear recent_active after the operator's
        // status read. Inspect it under the same lock as the proposal.
        const group = host.runtime_host.group(owner.group_id) orelse return error.UnknownGroup;
        if (prepared.waitingForPeers(&group.raw_node.raft, phase)) return .{ .waiting = .{
            .phase = phase,
            .leader = owner.node,
            .term = status.hard.current_term,
            .applied = status.applied_index,
        } };
        const proposed = try host.proposeManagedMembership(replica, prepared, self.verified()) orelse
            return error.CheckpointActivationChanged;
        self.reset();
        return .{ .proposed = proposed };
    }
};

/// The caller obtains this reservation from the metadata owner, never from
/// the peer making an acknowledgment request. The applied log still has to
/// agree with the observed operation on every step.
fn requireMounted(mount: *Mount, prepared: *const successor.Prepared) !void {
    try mount.requireCurrent();
    const host = mount.host.raft.host;
    const replica = &mount.host.replica;
    if (!host.storage_only or host.controlled_cohort != replica or !mount.link.membership_only)
        return error.ManagedPrimaryKeyPolicyUnavailable;
    const slot = replica.membership_slot orelse return error.PlacementNotReady;
    try slot.requirePrepared(prepared);
    try slot.requireMounted(&replica.wal, replica.placement);
    if (mount.link.local_node != slot.owner.node or mount.link.group != slot.owner.group_id or
        !std.meta.eql(mount.link.commitment, @import("../raft/transport/managed_cohort.zig").Link.membershipCommitment(prepared))) return error.CheckpointActivationChanged;
}

pub fn acknowledgeMounted(
    a: A,
    mount: *Mount,
    replacement: successor.Replacement,
    root: []const u8,
    requester: u64,
    request: Request,
) !activation.Approval {
    try mount.floor.require(replacement);
    const prepared = try replacement.prepare(a);
    return acknowledgePrepared(a, mount, &prepared, root, requester, request);
}

fn acknowledgePrepared(a: A, mount: *Mount, prepared: *const successor.Prepared, root: []const u8, requester: u64, request: Request) !activation.Approval {
    try requireMounted(mount, prepared);
    const replica = &mount.host.replica;
    const owner = replica.membership_slot.?.owner;
    const status = mount.host.raft.host.raftStatus(owner.group_id) orelse return error.UnknownGroup;
    const approval = try request.acknowledge(a, mount.link.io, root, requester, prepared, &replica.wal, status, owner);
    try mount.requireCurrent();
    return approval;
}

const change = @import("../metadata/managed_checkpoint_change.zig");

/// The mount drains the private route before releasing this borrowed source.
pub const Observer = struct {
    pub const Context = @import("antfly_local_sources").api_operation.RequestContext;
    ptr: *anyopaque,
    // A mounted observer outlives each operator request. Borrow cancellation
    // and the deadline for this read only, never store them on the mount.
    read: *const fn (*anyopaque, A, change.Reference, ?Context) anyerror!change.Observation,

    pub fn observe(self: Observer, a: A, ref: change.Reference, request: ?Context) !change.Observation {
        if (request) |context| try context.ensureActive();
        const result = try self.read(self.ptr, a, ref, request);
        if (request) |context| try context.ensureActive();
        return result;
    }
};

pub const Progress = union(enum) {
    acknowledged: struct { node: u64, phase: Phase },
    waiting: Waiting,
    proposed: Host.MembershipProposal,
    exited,
};

/// Capture the term and leader with the committed membership. The converted
/// checkpoint and recipient receipts arrive only after installation.
pub const Completion = struct {
    current: successor.Current,
    leader: u64,
    term: u64,

    pub fn ballot(self: *const Completion, a: A, target: successor.Target) !successor.Decision {
        var current = self.current;
        current.target = target;
        return successor.plan(a, current, self.leader, self.term);
    }
};

/// One instance per private owner. The caller keeps the mount alive through
/// remote I/O. Router pins receiver calls. A single control task advances the
/// leader and the progress lock serializes Raft with inbound acknowledgments.
pub const Driver = struct {
    alloc: A,
    lock: std.Io.Mutex = .init,
    observer: ?Observer = null,
    ref: change.Reference,
    // Owned, immutable enrollment for opening the donor's private link.
    // Reporter refreshes update only the separate live voter slice.
    replacement: successor.Replacement,
    prepared: successor.Prepared,
    local_reporter: u64,
    local_root: []const u8,
    voters: []activation.Voter,
    round: Round = .{},

    pub fn init(a: A, replacement: successor.Replacement, reporter: u64, root: []const u8) !Driver {
        if (reporter == 0 or root.len == 0) return error.StoreRootEnrollmentChanged;
        var prepared = try replacement.prepare(a);
        const voters = try a.dupe(activation.Voter, prepared.voters);
        errdefer a.free(voters);
        prepared.voters = voters;
        prepared.keys = try a.dupe(keys.PqPublicKey, prepared.keys);
        errdefer a.free(prepared.keys);
        // No slice may point into the caller's parsed assignment or into
        // this by-value Driver. Only the immutable verifier array is shared.
        const Replica = @import("../metadata/managed_replica_cohort.zig").Replica;
        var owned = replacement;
        owned.keys = prepared.keys;
        owned.previous.replicas = try a.dupe(Replica, replacement.previous.replicas);
        errdefer a.free(owned.previous.replicas);
        owned.successor.replicas = try a.dupe(Replica, replacement.successor.replicas);
        errdefer a.free(owned.successor.replicas);
        owned.voters = try a.dupe(activation.Voter, replacement.voters);
        errdefer a.free(owned.voters);
        return .{
            .alloc = a,
            .ref = .{ .data_group = prepared.cut.group, .operation = prepared.operation },
            .replacement = owned,
            .prepared = prepared,
            .voters = voters,
            .local_root = try a.dupe(u8, root),
            .local_reporter = reporter,
        };
    }

    pub fn deinit(self: *Driver) void {
        self.alloc.free(self.replacement.previous.replicas);
        self.alloc.free(self.replacement.successor.replicas);
        self.alloc.free(self.replacement.voters);
        self.alloc.free(self.prepared.keys);
        self.alloc.free(self.voters);
        self.alloc.free(self.local_root);
        self.* = undefined;
    }

    pub fn bind(self: *Driver, mount: *Mount, source: Observer) !void {
        self.lock.lockUncancelable(mount.link.io);
        defer self.lock.unlock(mount.link.io);
        if (self.observer != null) return error.CheckpointActivationChanged;
        try requireMounted(mount, &self.prepared);
        self.observer = source;
    }

    fn observe(self: *Driver, mount: *Mount) !change.Observation {
        try mount.requireCurrent();
        const source = blk: {
            self.lock.lockUncancelable(mount.link.io);
            defer self.lock.unlock(mount.link.io);
            break :blk self.observer orelse return error.ReadUnavailable;
        };
        return source.observe(self.alloc, self.ref, null);
    }

    /// Called with the owner lock. The operation and signing pins are
    /// immutable. Refresh only independently observed reporter identities.
    fn update(self: *Driver, mount: *Mount, live: *const change.Observation) !void {
        try requireMounted(mount, &self.prepared);
        try live.validate();
        if (live.catalog_revision < self.prepared.catalog_revision or live.count != self.voters.len)
            return error.CheckpointActivationChanged;
        const reporters = live.reporters[0..live.count];
        for (self.voters, reporters) |voter, reporter| {
            if (voter.node == mount.link.local_node and reporter != self.local_reporter)
                return error.StoreRootEnrollmentChanged;
        }
        for (self.voters, reporters) |*voter, reporter| {
            if (voter.reporter != reporter) self.round.reset();
            voter.reporter = reporter;
        }
        self.prepared.catalog_revision = live.catalog_revision;
    }

    pub fn respond(self: *Driver, mount: *Mount, requester: u64, request: Request) !activation.Approval {
        if (request.node != mount.link.local_node or !std.meta.eql(request.operation, self.ref.operation))
            return error.CheckpointActivationChanged;
        const live = try self.observe(mount);
        self.lock.lockUncancelable(mount.link.io);
        defer self.lock.unlock(mount.link.io);
        try self.update(mount, &live);
        return acknowledgePrepared(self.alloc, mount, &self.prepared, self.local_root, requester, request);
    }

    /// Reconstruct the post-exit state without an operator-supplied index.
    /// The result borrows the authority's roster, never the engine's slices.
    pub fn recoverExit(self: *Driver, mount: *Mount, original: successor.Replacement) !Completion {
        if (self != &mount.driver) return error.PlacementIdentityMismatch;
        const live = try self.observe(mount);
        self.lock.lockUncancelable(mount.link.io);
        defer self.lock.unlock(mount.link.io);
        try self.update(mount, &live);
        try mount.floor.require(original);
        if (original.catalog_revision > live.catalog_revision or original.voters.len != self.voters.len or
            !std.meta.eql(self.ref.operation, try successor.operationFor(original.predecessor, original.authorized_revision, original.sealed, original.generation, self.prepared.successor)))
            return error.CheckpointActivationChanged;
        for (original.voters, self.voters) |expected, actual| {
            if (!std.meta.eql(expected, actual)) return error.CheckpointActivationChanged;
        }
        const status = mount.host.raft.host.raftStatus(self.ref.data_group) orelse return error.UnknownGroup;
        if (status.soft.role != .leader or status.soft.leader_id != status.id) return error.NotLeader;
        if (status.last_term != status.hard.current_term) return error.PlacementNotReady;
        const replica = &mount.host.replica;
        const slot = replica.membership_slot orelse return error.PlacementNotReady;
        var fresh = original;
        fresh.catalog_revision = live.catalog_revision;
        return .{
            .current = try fresh.mounted(self.alloc, &replica.wal, status, slot.owner),
            .leader = status.id,
            .term = status.hard.current_term,
        };
    }

    /// Each invocation proposes at most one change or authenticates one
    /// voter. Never hold the progress lock while contacting another owner.
    pub fn drive(self: *Driver, mount: *Mount, timeout_ms: u32) !Progress {
        if (timeout_ms == 0) return error.DeadlineExceeded;
        const live = try self.observe(mount);
        const io = mount.link.io;
        const action = blk: {
            self.lock.lockUncancelable(io);
            defer self.lock.unlock(io);
            try self.update(mount, &live);
            break :blk try self.round.advancePrepared(self.alloc, mount, &self.prepared);
        };
        const request = switch (action) {
            .exited => return .exited,
            .waiting => |waiting| return .{ .waiting = waiting },
            .proposed => |position| return .{ .proposed = position },
            .request => |needed| needed,
        };
        const reply = if (request.node == mount.link.local_node)
            try self.respond(mount, request.node, request)
        else
            try mount.link.requestMembershipBarrier(mount.link.executor, request, timeout_ms);
        const after = try self.observe(mount);
        self.lock.lockUncancelable(io);
        defer self.lock.unlock(io);
        try self.update(mount, &after);
        const replica = &mount.host.replica;
        const owner = replica.membership_slot.?.owner;
        const status = mount.host.raft.host.raftStatus(owner.group_id) orelse return error.UnknownGroup;
        const barrier = try self.prepared.pendingBarrier(self.alloc, &replica.wal, status, owner);
        if (!std.meta.eql(barrier, request.barrier)) {
            self.round.reset();
            return error.CheckpointActivationChanged;
        }
        try self.round.accept(&self.prepared, request, &reply);
        return .{ .acknowledged = .{ .node = request.node, .phase = request.phase } };
    }
};
