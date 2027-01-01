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

//! A separate authorization for replacing one managed Raft voter after
//! checkpoint activation. The existing floor remains in force until the
//! metadata owner commits the decision, successor slots and new floor together.
const std = @import("std");
const local = @import("antfly_local_sources");
const signing = local.storage_db_root_signing_identity;
const checkpoint = @import("../data/storage/managed_apply_snapshot.zig");
const selection = @import("../data/cohort_selection.zig");
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const cohort = @import("managed_replica_cohort.zig");
const policy = @import("managed_checkpoint_policy.zig");
const A = std.mem.Allocator;

/// The shared checkpoint identity excludes any recipient-local key rotation.
/// The owner must still qualify the exact files and committed Raft position.
pub const Seal = struct {
    cut: checkpoint.CohortCut,
    manifest_sha256: [32]u8,

    pub fn open(a: A, authority: checkpoint.Authority, expected: checkpoint.CohortCut, encrypted: []const u8) !Seal {
        const manifest = try authority.openCohortManifest(a, expected, encrypted);
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(encrypted, &digest, .{});
        return .{ .cut = manifest.cut, .manifest_sha256 = digest };
    }
};

/// Derived from the enrolled file, its authenticated placement and the
/// wrapping policy of the newly opened primary. Ordered by replica ID.
pub const Recipient = struct {
    slot: u64,
    node: u64,
    root_generation: u64,
    file_id: [16]u8,
    installed_digest: [32]u8,
    wrapping_sha256: [32]u8,

    fn commitment(voters: []const activation.Voter, recipients: []const Recipient) ![32]u8 {
        if (recipients.len < 2 or recipients.len > cohort.max_replicas or recipients.len != voters.len)
            return error.IncompleteCheckpointActivation;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/managed-checkpoint-recipients/v1");
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, recipients.len, .big);
        hash.update(&bytes);
        for (recipients, voters, 0..) |*recipient, *voter, i| {
            if (recipient.slot != i + 1 or recipient.node == 0 or recipient.node != voter.node or
                recipient.root_generation == 0 or std.mem.allEqual(u8, &recipient.file_id, 0) or
                std.mem.allEqual(u8, &recipient.installed_digest, 0) or std.mem.allEqual(u8, &recipient.wrapping_sha256, 0))
                return error.CheckpointActivationChanged;
            for (recipients[0..i]) |*prior| {
                if (std.meta.eql(prior.file_id, recipient.file_id) or std.meta.eql(prior.installed_digest, recipient.installed_digest))
                    return error.CheckpointActivationChanged;
            }
            inline for (.{ recipient.slot, recipient.node, recipient.root_generation }) |value| {
                std.mem.writeInt(u64, &bytes, value, .big);
                hash.update(&bytes);
            }
            hash.update(&recipient.file_id);
            hash.update(&recipient.installed_digest);
            hash.update(&recipient.wrapping_sha256);
        }
        var out: [32]u8 = undefined;
        hash.final(&out);
        return out;
    }
};

/// The converted checkpoint and every new file are fixed before requesting
/// any final approval. Rotation receipts remain with their original files.
pub const Target = struct {
    converted: Seal,
    recipients_sha256: [32]u8,

    pub fn init(converted: Seal, voters: []const activation.Voter, recipients: []const Recipient) !Target {
        return .{ .converted = converted, .recipients_sha256 = try Recipient.commitment(voters, recipients) };
    }

    fn validate(self: Target, membership: Membership, cut: activation.Cut) !void {
        const checkpoint_cut = self.converted.cut;
        try selection.validateSelection(cut.data_group, cut.cohort, .{
            .cut = checkpoint_cut,
            .manifest_sha256 = self.converted.manifest_sha256,
        });
        if (std.mem.allEqual(u8, &self.recipients_sha256, 0) or checkpoint_cut.term > cut.leader_term or
            checkpoint_cut.index < membership.exit_index or checkpoint_cut.term < membership.exit_term or
            (checkpoint_cut.index == membership.exit_index and checkpoint_cut.term != membership.exit_term))
            return error.InvalidCheckpointActivation;
    }

    const encoded_size = 3 * @sizeOf(u64) + 2 * 32;

    fn encode(self: Target) [encoded_size]u8 {
        var bytes: [encoded_size]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.converted.cut.term, .big);
        std.mem.writeInt(u64, bytes[8..16], self.converted.cut.index, .big);
        std.mem.writeInt(u64, bytes[16..24], self.converted.cut.donor, .big);
        bytes[24..56].* = self.converted.manifest_sha256;
        bytes[56..88].* = self.recipients_sha256;
        return bytes;
    }

    fn decode(bytes: *const [encoded_size]u8, cut: activation.Cut) Target {
        return .{
            .converted = .{
                .cut = .{
                    .group = cut.data_group,
                    .cohort = cut.cohort,
                    .term = std.mem.readInt(u64, bytes[0..8], .big),
                    .index = std.mem.readInt(u64, bytes[8..16], .big),
                    .donor = std.mem.readInt(u64, bytes[16..24], .big),
                },
                .manifest_sha256 = bytes[24..56].*,
            },
            .recipients_sha256 = bytes[56..88].*,
        };
    }
};

/// The local storage owner supplies this only after reopening the staged
/// pair with the installed primary and checking historical decoder receipts.
pub const ColdInstallation = struct {
    selected: selection.CohortSelection,
    recipient: Recipient,

    fn require(self: ColdInstallation, target: Target, voters: []const activation.Voter, recipients: []const Recipient, owner: WalState.PlacementOwner) !void {
        if (owner.replica == 0 or owner.replica > recipients.len or
            self.selected.rotation != null or !std.meta.eql(self.selected.cut, target.converted.cut) or
            !std.meta.eql(self.selected.manifest_sha256, target.converted.manifest_sha256) or
            !std.meta.eql(self.recipient, recipients[@intCast(owner.replica - 1)]) or
            !std.meta.eql(try Recipient.commitment(voters, recipients), target.recipients_sha256))
            return error.CheckpointActivationChanged;
    }
};

/// One committed joint configuration followed by an explicit stable exit.
/// These indexes are in the data group's log. They cannot be compared to
/// catalog revisions or inferred from an arbitrary application watermark.
pub const Membership = struct {
    generation: u64,
    joint_term: u64,
    joint_index: u64,
    exit_term: u64,
    exit_index: u64,

    const encoded_size = 5 * @sizeOf(u64);

    fn validate(self: Membership, cut: checkpoint.CohortCut, leader_term: u64) !void {
        if (self.generation == 0 or self.joint_term < cut.term or self.joint_index <= cut.index or
            self.exit_term < self.joint_term or self.exit_index <= self.joint_index or self.exit_term > leader_term)
            return error.InvalidCheckpointActivation;
    }

    fn encode(self: Membership) [encoded_size]u8 {
        var bytes: [encoded_size]u8 = undefined;
        inline for (.{ self.generation, self.joint_term, self.joint_index, self.exit_term, self.exit_index }, 0..) |value, i|
            std.mem.writeInt(u64, bytes[i * 8 ..][0..8], value, .big);
        return bytes;
    }

    fn decode(bytes: []const u8) Membership {
        return .{
            .generation = std.mem.readInt(u64, bytes[0..8], .big),
            .joint_term = std.mem.readInt(u64, bytes[8..16], .big),
            .joint_index = std.mem.readInt(u64, bytes[16..24], .big),
            .exit_term = std.mem.readInt(u64, bytes[24..32], .big),
            .exit_index = std.mem.readInt(u64, bytes[32..40], .big),
        };
    }
};

/// Independently resolved metadata, never taken from a proposed decision.
/// For replay use the authenticated historical rows at the decision revision.
/// The predecessor floor authenticates its original canonical roster. The new
/// keys and live reporter identities come from the enrollment transaction.
pub const Current = struct {
    predecessor: policy.Activation,
    authorized_revision: u64,
    sealed: Seal,
    membership: Membership,
    target: ?Target = null,
    previous: cohort.Cohort,
    successor: cohort.Cohort,
    voters: []const activation.Voter,
    keys: []const signing.PqPublicKey,
    catalog_revision: u64,

    pub fn replacement(self: Current) Replacement {
        return .{
            .predecessor = self.predecessor,
            .authorized_revision = self.authorized_revision,
            .sealed = self.sealed,
            .generation = self.membership.generation,
            .catalog_revision = self.catalog_revision,
            .previous = self.previous,
            .successor = self.successor,
            .voters = self.voters,
            .keys = self.keys,
        };
    }
};

/// Resolved from a single metadata revision, before the Raft positions
/// and the leader for the final approvals are known.
pub const Replacement = struct {
    predecessor: policy.Activation,
    authorized_revision: u64,
    sealed: Seal,
    generation: u64,
    catalog_revision: u64,
    previous: cohort.Cohort,
    successor: cohort.Cohort,
    voters: []const activation.Voter,
    keys: []const signing.PqPublicKey,

    pub fn prepare(self: Replacement, a: A) !Prepared {
        if (self.authorized_revision == 0 or self.authorized_revision > self.catalog_revision) return error.InvalidCheckpointActivation;
        if (!std.meta.eql(try commitment(a, self.previous), self.predecessor.cohort))
            return error.CheckpointActivationChanged;
        const next = try commitment(a, self.successor);
        try requireReplacement(self);
        try selection.validateSelection(self.predecessor.scope.data_group, self.predecessor.cohort, .{
            .cut = self.sealed.cut,
            .manifest_sha256 = self.sealed.manifest_sha256,
        });

        // Reporters may restart and are bound at final approval. Intent
        // binds group, generation and every slot to this operation.
        var result: Prepared = .{
            .cut = self.sealed.cut,
            .successor = next,
            .generation = self.generation,
            .transition_generation = self.previous.scope.transition_generation,
            .count = self.previous.replicas.len,
            .cluster = self.predecessor.scope.metadata_incarnation,
            .authorized_revision = self.authorized_revision,
            .catalog_revision = self.catalog_revision,
            .voters = self.voters,
            .keys = self.keys,
        };
        result.operation = try operationFor(self.predecessor, self.authorized_revision, self.sealed, self.generation, next);
        for (self.previous.replicas, self.successor.replicas, 0..) |*old, *new, i| {
            result.before[i] = old.identity.node_id;
            result.after[i] = new.identity.node_id;
        }
        try result.intent().validate();
        return result;
    }

    /// Recover the exact configuration positions after an uncertain exit
    /// or an election. The caller holds the local owner lock. In particular,
    /// neither the last applied index nor a coordinator estimate identifies
    /// the exit when the suffix contains election entries.
    pub fn mounted(self: Replacement, a: A, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner) !Current {
        const prepared = try self.prepare(a);
        return self.fromPrepared(a, &prepared, wal, status, owner);
    }

    fn fromPrepared(self: Replacement, a: A, prepared: *const Prepared, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner) !Current {
        var prefix = try prepared.readPrefix(a, wal, status, owner);
        defer prefix.deinit();
        if (try prefix.next(owner, status.conf_state) != null or wal.managed_joint == null)
            return error.MembershipEntryUnavailable;
        // A complete validated intent contains learner, joint, then exit.
        const joint = prefix.positions[1];
        const exit = prefix.positions[2];
        const result: Current = .{
            .predecessor = self.predecessor,
            .authorized_revision = self.authorized_revision,
            .sealed = self.sealed,
            .membership = .{
                .generation = self.generation,
                .joint_term = joint.term,
                .joint_index = joint.index,
                .exit_term = exit.term,
                .exit_index = exit.index,
            },
            .previous = self.previous,
            .successor = self.successor,
            .voters = self.voters,
            .keys = self.keys,
            .catalog_revision = self.catalog_revision,
        };
        try result.membership.validate(self.sealed.cut, status.hard.current_term);
        try requirePair(result, owner.node, try wal.committedMembershipPair(status, owner, exit.index));
        return result;
    }
};

/// Recompute a retry identity after the previous live roster has moved
/// to the signed archive. This digest alone cannot authorize a change.
pub fn operationFor(predecessor: policy.Activation, authorized_revision: u64, sealed: Seal, generation: u64, next: [32]u8) ![32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/managed-checkpoint-membership/v1");
    hash.update(&try predecessor.encode());
    hash.update(&next);
    hash.update(&sealed.manifest_sha256);
    for ([_]u64{ authorized_revision, generation, sealed.cut.term, sealed.cut.index, sealed.cut.donor }) |value| {
        var field: [8]u8 = undefined;
        std.mem.writeInt(u64, &field, value, .big);
        hash.update(&field);
    }
    var operation: [32]u8 = undefined;
    hash.final(&operation);
    return operation;
}

const membership_prefix = @import("managed_membership_prefix.zig");
const membership_intent = @import("managed_membership_intent.zig");
const WalState = @import("../raft/storage/wal_replica_state.zig").WalReplicaState;
const Core = @import("raft_engine").core;

/// Barrier request shared by the transport and the local membership
/// round. Verifying the requested cut needs the prepared successor and
/// the voter's WAL, without a mounted learner or the data server.
pub const MembershipRequest = struct {
    operation: [32]u8,
    phase: membership_intent.Phase,
    barrier: activation.Cut,
    node: u64,

    /// The authenticated peer supplies only the requested cut. The voter
    /// independently reconstructs the message from its own committed WAL.
    pub fn acknowledge(
        self: MembershipRequest,
        a: A,
        io: std.Io,
        root: []const u8,
        requester: u64,
        prepared: *const Prepared,
        wal: *WalState,
        status: Core.Status,
        owner: WalState.PlacementOwner,
    ) !activation.Approval {
        if (self.phase == .learner or requester == 0 or requester != self.barrier.leader or
            self.node != owner.node or owner.replica == 0 or owner.replica > prepared.voters.len or
            !std.meta.eql(self.operation, prepared.operation))
            return error.CheckpointActivationChanged;
        const voter = prepared.voters[@intCast(owner.replica - 1)];
        const message = try prepared.acknowledgmentMessage(a, wal, status, owner, self.phase);
        if (!std.meta.eql(message, try voter.message(self.barrier))) return error.CheckpointActivationChanged;
        var identity = try signing.load(a, io, root);
        defer std.crypto.secureZero(u8, &identity.seed);
        return activation.Approval.issue(a, io, root, voter, self.barrier, &identity);
    }
};

/// Rebuild from authenticated metadata on every resume. Only the entries
/// applied by this exact owner determine the next step.
pub const Prepared = struct {
    cut: checkpoint.CohortCut,
    successor: [32]u8,
    generation: u64,
    // Bound by the predecessor's signed cohort. Zero is a valid initial
    // placement, independent of the strictly newer membership generation.
    transition_generation: u64,
    count: usize,
    cluster: [32]u8,
    authorized_revision: u64,
    catalog_revision: u64,
    voters: []const activation.Voter,
    keys: []const signing.PqPublicKey,
    operation: [32]u8 = undefined,
    before: [cohort.max_replicas]u64 = undefined,
    after: [cohort.max_replicas]u64 = undefined,

    fn intent(self: *const Prepared) membership_intent.Intent {
        return .{
            .group_id = self.cut.group,
            .generation = self.generation,
            .operation = self.operation,
            .previous = self.before[0..self.count],
            .successor = self.after[0..self.count],
        };
    }

    const Phase = membership_intent.Phase;
    const PhaseCut = struct {
        phase: Phase,
        positions: [2]membership_prefix.Seal,

        fn init(phase: Phase, prefix: *const membership_prefix.Prefix) PhaseCut {
            var positions: [2]membership_prefix.Seal = @splat(.{ .index = 0, .term = 0 });
            for (0..prefix.count) |i| positions[i] = prefix.positions[i];
            return .{ .phase = phase, .positions = positions };
        }
    };

    fn readPrefix(self: *const Prepared, a: A, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner) !membership_prefix.Prefix {
        const entries = try wal.managedMembershipSuffix(status, owner, self.cut.index, self.cut.term);
        return membership_prefix.validate(a, self.intent(), .{ .index = self.cut.index, .term = self.cut.term }, entries);
    }

    /// The outgoing voter participates through the exit. Only successors
    /// may sign their own application and durable pin acknowledgments.
    fn observeCut(self: *const Prepared, a: A, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner) !?PhaseCut {
        var prefix = try self.readPrefix(a, wal, status, owner);
        defer prefix.deinit();
        const phase = try prefix.next(owner, status.conf_state) orelse {
            if (wal.managed_joint == null) return error.MembershipEntryUnavailable;
            return null;
        };
        if (phase == .exit and std.mem.indexOfScalar(u64, self.after[0..self.count], owner.node) != null)
            try wal.pinManagedJoint(status, owner);
        return .init(phase, &prefix);
    }

    pub fn observe(self: *const Prepared, a: A, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner) !?Phase {
        return (try self.observeCut(a, wal, status, owner) orelse return null).phase;
    }

    fn acknowledgmentCut(self: *const Prepared, status: Core.Status, prefix: PhaseCut) !activation.Cut {
        const leader = status.soft.leader_id orelse return error.PlacementNotReady;
        if (prefix.phase == .learner or status.last_term != status.hard.current_term or
            std.mem.indexOfScalar(u64, self.after[0..self.count], leader) == null or
            status.soft.role != (if (status.id == leader) @as(Core.types.StateRole, .leader) else .follower))
            return error.PlacementNotReady;
        var cut: activation.Cut = .{
            .metadata_incarnation = self.cluster,
            .data_group = self.cut.group,
            .catalog_revision = self.catalog_revision,
            .leader_term = status.hard.current_term,
            .leader = leader,
            .cohort = self.successor,
            .nonce = self.operation,
        };
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/managed-membership-applied/v1");
        hash.update(&.{@backingInt(prefix.phase)});
        for ([_]u64{ self.generation, status.applied_index, prefix.positions[0].index, prefix.positions[0].term, prefix.positions[1].index, prefix.positions[1].term }) |value| {
            var field: [8]u8 = undefined;
            std.mem.writeInt(u64, &field, value, .big);
            hash.update(&field);
        }
        for (self.voters) |voter| hash.update(&try voter.message(cut));
        hash.final(&cut.nonce);
        return cut;
    }

    pub fn acknowledgmentMessage(self: *const Prepared, a: A, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner, phase: Phase) !@import("../raft/transport/managed_checkpoint_proof.zig").RouteDigest {
        const prefix = try self.observeCut(a, wal, status, owner) orelse return error.CheckpointActivationChanged;
        const voter = self.voters[@intCast(owner.replica - 1)];
        if (prefix.phase != phase or voter.node != owner.node) return error.CheckpointActivationChanged;
        return voter.message(try self.acknowledgmentCut(status, prefix));
    }

    /// Snapshot the exact barrier under the lock. Raw signatures can
    /// then be checked outside the lock, before re-reading the local cut.
    pub fn pendingBarrier(self: *const Prepared, a: A, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner) !activation.Cut {
        if (status.soft.role != .leader) return error.PlacementNotReady;
        const prefix = try self.observeCut(a, wal, status, owner) orelse return error.CheckpointActivationChanged;
        return self.acknowledgmentCut(status, prefix);
    }

    pub fn verifyAcknowledgment(self: *const Prepared, cut: activation.Cut, node: u64, proof: *const activation.Approval) !activation.Verified {
        for (self.voters, self.keys) |voter, *key| {
            if (voter.node == node) return activation.verify(cut, voter, key, proof);
        }
        return error.InvalidCheckpointActivation;
    }

    fn hasQuorum(status: Core.Status, peers: []const u64, progress: []const Core.types.Progress, voters: []const u64) bool {
        var ready: usize = 0;
        for (voters) |node| {
            if (caughtUp(status, peers, progress, node)) ready += 1;
        }
        return ready > voters.len / 2;
    }

    pub fn caughtUp(status: Core.Status, peers: []const u64, progress: []const Core.types.Progress, node: u64) bool {
        if (node == status.id) return true;
        if (peers.len != progress.len) return false;
        const i = std.mem.indexOfScalar(u64, peers, node) orelse return false;
        const peer = progress[i];
        return peer.recent_active and peer.pending_snapshot_attempt == null and peer.match_index >= status.last_index;
    }

    fn canLead(self: *const Prepared, engine: *const Core.raft.Raft, status: Core.Status) bool {
        return engine.lead_transferee == null and engine.pending_conf_index <= status.applied_index and
            engine.pending_snapshot == null and !engine.snapshot_in_progress and
            status.soft.role == .leader and status.soft.leader_id == status.id and
            status.last_term == status.hard.current_term and engine.peers.len == engine.progress.len and
            std.mem.indexOfScalar(u64, self.after[0..self.count], status.id) != null;
    }

    fn replicated(self: *const Prepared, engine: *const Core.raft.Raft, status: Core.Status, phase: Phase) bool {
        const peers = engine.peers;
        const progress = engine.progress;
        if (!hasQuorum(status, peers, progress, status.conf_state.voters) or
            (phase == .exit and !hasQuorum(status, peers, progress, status.conf_state.voters_outgoing)))
            return false;
        // The Raft voter counters do not cover a learner.
        if (phase != .learner) {
            for (self.voters) |voter| if (!caughtUp(status, peers, progress, voter.node)) return false;
        }
        return true;
    }

    /// A false result does not grant permission to propose. nextChange still
    /// verifies the cut, replication and every required acknowledgment.
    pub fn waitingForPeers(self: *const Prepared, engine: *const Core.raft.Raft, phase: Phase) bool {
        const status = engine.status();
        return self.canLead(engine, status) and !self.replicated(engine, status, phase);
    }

    /// A leader's local apply can precede the last required append reply.
    /// Sample under the owner lock without flushing a watermark, pinning the
    /// joint witness or signing a barrier. nextChange rechecks at proposal.
    pub fn replicatedPhase(self: *const Prepared, a: A, wal: *WalState, engine: *const Core.raft.Raft, owner: WalState.PlacementOwner) !?Phase {
        const status = engine.status();
        if (!self.canLead(engine, status) or wal.durableCompletedAppliedIndex() < status.applied_index) return null;
        var prefix = self.readPrefix(a, wal, status, owner) catch |err| switch (err) {
            error.PlacementNotReady => return null,
            else => return err,
        };
        defer prefix.deinit();
        const phase = try prefix.next(owner, status.conf_state) orelse return null;
        return if (self.replicated(engine, status, phase)) phase else null;
    }

    /// Under the owner lock, immediately before proposing. Accept only
    /// receipts produced locally by verifyAcknowledgment, never wire claims.
    pub fn nextChange(self: *const Prepared, a: A, wal: *WalState, engine: *const Core.raft.Raft, owner: WalState.PlacementOwner, verified: []const activation.Verified) !?Core.ConfChangeV2 {
        const status = engine.status();
        if (!self.canLead(engine, status)) return error.PlacementNotReady;
        const prefix = try self.observeCut(a, wal, status, owner) orelse return null;
        if (!self.replicated(engine, status, prefix.phase)) return error.PlacementNotReady;
        if (prefix.phase != .learner) {
            try activation.requireAll(try self.acknowledgmentCut(status, prefix), self.voters, verified);
        } else if (verified.len != 0) return error.CheckpointActivationChanged;
        return try self.intent().change(a, prefix.phase);
    }
};

pub fn commitment(a: A, members: cohort.Cohort) ![32]u8 {
    try members.validate(a);
    const bytes = try std.json.Stringify.valueAlloc(a, members, .{});
    defer a.free(bytes);
    if (bytes.len > cohort.max_bytes) return error.InvalidCheckpointActivation;
    return cohort.durableDigest(bytes);
}

fn requireReplacement(current: Replacement) !void {
    const previous = current.previous.replicas;
    const next = current.successor.replicas;
    if (!std.meta.eql(current.previous.scope, current.successor.scope) or
        previous.len != next.len or next.len != current.voters.len or next.len != current.keys.len)
        return error.CheckpointActivationChanged;
    const range = current.previous.scope.range;
    if (range.group_id != current.predecessor.scope.data_group or
        !std.meta.eql(range.metadata_incarnation, current.predecessor.scope.metadata_incarnation))
        return error.CheckpointActivationChanged;

    // Sorting by node ID also assigns the replica ID. A replacement may
    // neither renumber a survivor nor reuse a departed signing identity.
    var changed = false;
    var donor = false;
    for (previous, next, current.voters, current.keys) |*prior, *member, voter, *key| {
        const old = prior.identity;
        const id = member.identity;
        if (id.node_id == old.node_id) {
            donor = donor or old.node_id == current.sealed.cut.donor;
            if (!std.meta.eql(id, old) or !std.meta.eql(member.activation_key_id, prior.activation_key_id))
                return error.CheckpointActivationChanged;
        } else {
            if (changed or id.store_id == old.store_id or id.root_incarnation == old.root_incarnation or
                std.meta.eql(id.public_key, old.public_key) or std.meta.eql(member.activation_key_id, prior.activation_key_id))
                return error.CheckpointActivationChanged;
            changed = true;
        }
        if (voter.node != id.node_id or voter.store != id.store_id or voter.physical_root != id.root_incarnation or
            !std.meta.eql(voter.classical_key, id.public_key) or !std.meta.eql(voter.pq_key_id, member.activation_key_id))
            return error.CheckpointActivationChanged;
        if (id.pq_key_id) |pin| if (!std.meta.eql(pin, voter.pq_key_id)) return error.InvalidCheckpointVerifier;
        try member.verifyPq(current.successor.scope, key);
    }
    if (!changed or !donor) return error.CheckpointActivationChanged;
}

pub fn plan(a: A, current: Current, leader: u64, leader_term: u64) !Decision {
    const prepared = try current.replacement().prepare(a);
    return planPrepared(current, &prepared, leader, leader_term);
}

fn planPrepared(current: Current, prepared: *const Prepared, leader: u64, leader_term: u64) !Decision {
    const previous = current.predecessor;
    const next = prepared.successor;
    const target = current.target orelse return error.IncompleteCheckpointActivation;
    const donor = target.converted.cut.donor;
    if (std.mem.indexOfScalar(u64, prepared.before[0..prepared.count], donor) == null or
        std.mem.indexOfScalar(u64, prepared.after[0..prepared.count], donor) == null or
        std.meta.eql(target.converted.manifest_sha256, current.sealed.manifest_sha256))
        return error.CheckpointActivationChanged;
    var decision: Decision = .{
        .predecessor = previous,
        .authorized_revision = current.authorized_revision,
        .sealed = current.sealed,
        .membership = current.membership,
        .target = target,
        .cut = .{
            .metadata_incarnation = previous.scope.metadata_incarnation,
            .data_group = previous.scope.data_group,
            .catalog_revision = current.catalog_revision,
            .leader = leader,
            .leader_term = leader_term,
            .cohort = next,
            .nonce = current.sealed.manifest_sha256,
        },
    };
    // Bind the full predecessor, seal and all current reporters into the
    // shared activation transcript. A changed reporter invalidates every vote.
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/managed-checkpoint-successor/v1");
    hash.update(&try decision.encode());
    var saw_leader = false;
    for (current.voters) |voter| {
        saw_leader = saw_leader or voter.node == leader;
        hash.update(&try voter.message(decision.cut));
    }
    if (!saw_leader) return error.InvalidCheckpointActivation;
    hash.final(&decision.cut.nonce);
    return decision;
}

/// Capture the replayable membership evidence before converting the
/// sealed files. No transfer or approval is authorized by this alone.
pub fn requireMountedReplacement(a: A, current: Current, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner) !Prepared {
    const prepared = try current.replacement().prepare(a);
    const mounted = try requireMounted(a, current, &prepared, wal, status, owner);
    if (!std.meta.eql(mounted, current.membership)) return error.CheckpointActivationChanged;
    return prepared;
}

fn requireMounted(a: A, current: Current, prepared: *const Prepared, wal: *WalState, status: Core.Status, owner: WalState.PlacementOwner) !Membership {
    try current.membership.validate(current.sealed.cut, status.hard.current_term);
    if (owner.group_id != current.predecessor.scope.data_group or owner.generation != current.membership.generation or
        owner.replica == 0 or owner.replica > current.voters.len or current.voters[@intCast(owner.replica - 1)].node != owner.node)
        return error.CheckpointActivationChanged;
    const observed = try current.replacement().fromPrepared(a, prepared, wal, status, owner);
    if (observed.membership.exit_index != current.membership.exit_index) return error.MembershipEntryUnavailable;
    return observed.membership;
}

/// The incoming voter and every survivor must have the same joint and
/// exit records. The owner lock protects the borrowed WAL voter lists.
fn requirePair(current: Current, node: u64, pair: WalState.MembershipPair) !void {
    const joint = pair.joint;
    const stable = pair.stable;
    if (node == 0 or joint.node_id != node or stable.node_id != node or
        joint.group_id != current.predecessor.scope.data_group or stable.group_id != current.predecessor.scope.data_group or
        joint.relocation_generation != current.membership.generation or stable.relocation_generation != current.membership.generation or
        pair.joint_term != current.membership.joint_term or pair.exit_term != current.membership.exit_term or
        joint.membership_index != current.membership.joint_index or stable.membership_index != current.membership.exit_index or
        joint.applied_index < joint.membership_index or joint.applied_index >= stable.membership_index or
        stable.applied_index < stable.membership_index or stable.outgoing.len != 0 or
        joint.outgoing.len != current.previous.replicas.len or joint.voters.len != current.successor.replicas.len or
        !std.mem.eql(u64, joint.voters, stable.voters) or std.mem.indexOfScalar(u64, stable.voters, node) == null)
        return error.CheckpointActivationChanged;
    for (current.previous.replicas, joint.outgoing) |*member, voter| {
        if (member.identity.node_id != voter) return error.CheckpointActivationChanged;
    }
    for (current.successor.replicas, joint.voters) |*member, voter| {
        if (member.identity.node_id != voter) return error.CheckpointActivationChanged;
    }
}

pub const Decision = struct {
    version: u8 = 1,
    predecessor: policy.Activation,
    authorized_revision: u64,
    sealed: Seal,
    membership: Membership,
    target: Target,
    cut: activation.Cut,

    const magic = "AFMCS";
    const floor_at = magic.len + 1;
    const seal_at = floor_at + policy.Activation.encoded_size;
    const membership_at = seal_at + 4 * @sizeOf(u64) + 32;
    const target_at = membership_at + Membership.encoded_size;
    const cut_at = target_at + Target.encoded_size;
    pub const encoded_size = cut_at + activation.Cut.encoded_size;

    /// Structural decoding alone does not authorize installation.
    pub fn encode(self: Decision) ![encoded_size]u8 {
        const scope = self.predecessor.scope;
        if (self.version != 1 or self.authorized_revision == 0 or self.authorized_revision > self.cut.catalog_revision or
            self.cut.data_group != scope.data_group or
            !std.meta.eql(self.cut.metadata_incarnation, scope.metadata_incarnation) or
            std.meta.eql(self.cut.cohort, self.predecessor.cohort) or self.cut.leader_term < self.sealed.cut.term)
            return error.InvalidCheckpointActivation;
        try selection.validateSelection(scope.data_group, self.predecessor.cohort, .{
            .cut = self.sealed.cut,
            .manifest_sha256 = self.sealed.manifest_sha256,
        });
        try self.membership.validate(self.sealed.cut, self.cut.leader_term);
        try self.target.validate(self.membership, self.cut);
        var out: [encoded_size]u8 = undefined;
        out[0..magic.len].* = magic.*;
        out[magic.len] = self.version;
        out[floor_at..seal_at].* = try self.predecessor.encode();
        const fields = out[seal_at..membership_at];
        std.mem.writeInt(u64, fields[0..8], self.sealed.cut.term, .big);
        std.mem.writeInt(u64, fields[8..16], self.sealed.cut.index, .big);
        std.mem.writeInt(u64, fields[16..24], self.sealed.cut.donor, .big);
        fields[24..56].* = self.sealed.manifest_sha256;
        std.mem.writeInt(u64, fields[56..64], self.authorized_revision, .big);
        out[membership_at..target_at].* = self.membership.encode();
        out[target_at..cut_at].* = self.target.encode();
        out[cut_at..].* = try self.cut.encode();
        return out;
    }

    pub fn decode(bytes: []const u8) !Decision {
        if (bytes.len != encoded_size or !std.mem.startsWith(u8, bytes, magic) or bytes[magic.len] != 1)
            return error.InvalidCheckpointActivation;
        const previous = try policy.Activation.decode(bytes[floor_at..seal_at]);
        const fields = bytes[seal_at..membership_at];
        const cut = try activation.Cut.decode(bytes[cut_at..]);
        const result: Decision = .{
            .predecessor = previous,
            .authorized_revision = std.mem.readInt(u64, fields[56..64], .big),
            .sealed = .{
                .cut = .{
                    .group = previous.scope.data_group,
                    .cohort = previous.cohort,
                    .term = std.mem.readInt(u64, fields[0..8], .big),
                    .index = std.mem.readInt(u64, fields[8..16], .big),
                    .donor = std.mem.readInt(u64, fields[16..24], .big),
                },
                .manifest_sha256 = fields[24..56].*,
            },
            .membership = Membership.decode(bytes[membership_at..target_at]),
            .target = Target.decode(bytes[target_at..cut_at], cut),
            .cut = cut,
        };
        _ = try result.encode();
        return result;
    }

    pub fn requireRetry(self: Decision, previous: Decision) !void {
        if (!std.meta.eql(self, previous)) return error.CheckpointActivationChanged;
    }

    pub fn validate(self: Decision, a: A, current: Current) !void {
        try self.requireRetry(try plan(a, current, self.cut.leader, self.cut.leader_term));
    }

    const Wal = @import("../raft/storage/wal_replica_state.zig").WalReplicaState;

    /// Check the local owner immediately before authorizing its vote. An
    /// ordinary activation or a checkpoint seeded with a new set cannot
    /// supply committedMembershipPair. Never accept a pair from the wire.
    pub fn mountedMessage(self: Decision, a: A, current: Current, wal: *Wal, status: Core.Status, owner: Wal.PlacementOwner, recipients: []const Recipient, cold: ColdInstallation) !@import("../raft/transport/managed_checkpoint_proof.zig").RouteDigest {
        const prepared = try current.replacement().prepare(a);
        try self.requireRetry(try planPrepared(current, &prepared, self.cut.leader, self.cut.leader_term));
        const expected_role: @TypeOf(status.soft.role) = if (status.id == self.cut.leader) .leader else .follower;
        if (status.hard.current_term != self.cut.leader_term or status.soft.leader_id != self.cut.leader or
            status.soft.role != expected_role) return error.CheckpointActivationChanged;
        const mounted = try requireMounted(a, current, &prepared, wal, status, owner);
        if (!std.meta.eql(mounted, self.membership)) return error.CheckpointActivationChanged;
        const position = self.target.converted.cut;
        if (position.index > status.applied_index or position.index > wal.durableCompletedAppliedIndex() or
            !try wal.confirmsCommit(position.index, position.term)) return error.MembershipEntryUnavailable;
        try cold.require(self.target, current.voters, recipients, owner);
        return current.voters[@intCast(owner.replica - 1)].message(self.cut);
    }

    /// Verify one vote against the admitted decision. Publication rechecks
    /// the whole decision and the exact set of ordered receipts.
    pub fn verifyApproval(self: Decision, current: Current, node: u64, proof: *const activation.Approval) !activation.Verified {
        if (current.voters.len != current.keys.len) return error.InvalidCheckpointVerifier;
        for (current.voters, current.keys) |voter, *key| {
            if (voter.node == node) return activation.verify(self.cut, voter, key, proof);
        }
        return error.InvalidCheckpointActivation;
    }

    /// As in managed_checkpoint_rollout.apply, verified must be read from
    /// authenticated metadata, never accepted as wire claims from a peer.
    pub fn publish(self: Decision, a: A, current: Current, verified: []const activation.Verified, commit_index: u64) !policy.Activation {
        try self.validate(a, current);
        if (commit_index <= self.predecessor.revision or commit_index <= self.cut.catalog_revision)
            return error.CheckpointProofDowngrade;
        try activation.requireAll(self.cut, current.voters, verified);
        const next: policy.Activation = .{ .scope = self.predecessor.scope, .revision = commit_index, .cohort = self.cut.cohort };
        try policy.requireRetained(next.scope, &try self.predecessor.encode(), &try next.encode(), commit_index);
        return next;
    }

    /// The record's committed decision index is independent of a later
    /// snapshot index. A retry cannot advance the floor a second time.
    pub fn requirePublished(self: Decision, a: A, current: Current, verified: []const activation.Verified, commit_index: u64, actual: policy.Activation) !void {
        const expected = try self.publish(a, current, verified, commit_index);
        if (!std.meta.eql(expected, actual)) return error.CheckpointActivationChanged;
    }
};

test "managed checkpoint activation successor binds the previous floor, sealed cut and every new slot across cold decode" {
    @setEvalBranchQuota(4000);
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(directory);
    const cluster = "0123456789abcdef0123456789abcdef".*;
    const scope: cohort.Scope = .{
        .range = .{ .metadata_group_id = 1, .metadata_incarnation = cluster, .group_id = 37, .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 11 } },
        .primary_policy = @splat(2),
        .field_policy = @splat(3),
        .definition_digest = @splat(4),
        .transition_generation = 1,
    };
    const filename = std.fmt.bytesToHex(scope.primary_policy, .lower) ++ ".json";
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, filename, a);
    defer a.free(key_path);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const authority: checkpoint.Authority = .{ .scope = try scope.range.scope(.{ .bytes = scope.primary_policy }), .provider = ring.provider() };

    const members = try a.alloc(cohort.Replica, 4);
    defer a.free(members);
    var roots: [4]signing.State = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&roots));
    var pq: [4]signing.PqIdentity = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pq));
    for (members, &roots, &pq, 1..) |*member, *root, *identity, node| {
        const name = [_]u8{'0' + @as(u8, @intCast(node))};
        try tmp.dir.createDir(io, &name, .default_dir);
        const path = try tmp.dir.realPathFileAlloc(io, &name, a);
        defer a.free(path);
        root.* = try signing.loadOrCreate(a, io, path);
        identity.* = try signing.preparePqIdentity(a, io, path);
        member.* = try cohort.Replica.attest(a, io, .{ .directory = directory }, path, scope, .{
            .metadata_incarnation = cluster,
            .node_id = node,
            .store_id = node + 10,
            .root_incarnation = root.root_incarnation,
            .public_key = root.public_key,
        }, node + 20, identity);
    }
    const previous: cohort.Cohort = .{ .scope = scope, .replicas = members[0..3] };
    const old: policy.Activation = .{
        .scope = .{ .metadata_incarnation = cluster, .data_group = 37 },
        .revision = 51,
        .cohort = try commitment(a, previous),
    };
    const cut: checkpoint.CohortCut = .{ .group = 37, .term = 8, .index = 1, .donor = 1, .cohort = old.cohort };
    const encrypted = try authority.sealCohortManifest(a, io, .{
        .cut = cut,
        .primary_receipt = null,
        .decoder = .{},
        .projection = .{ .bytes = 100, .sha256 = @splat(7) },
        .primary = .{ .bytes = 200, .sha256 = @splat(9) },
    });
    defer a.free(encrypted);
    const sealed = try Seal.open(a, authority, cut, encrypted);
    var wrong_cut = cut;
    wrong_cut.cohort[0] ^= 1;
    try t.expectError(error.InvalidSnapshot, Seal.open(a, authority, wrong_cut, encrypted));

    const slots = [_]usize{ 0, 1, 3 };
    const next = try a.alloc(cohort.Replica, slots.len);
    defer a.free(next);
    var voters: [slots.len]activation.Voter = undefined;
    var keys: [slots.len]signing.PqPublicKey = undefined;
    for (slots, next, &voters, &keys) |i, *member, *voter, *key| {
        member.* = members[i];
        voter.* = .{
            .node = member.identity.node_id,
            .store = member.identity.store_id,
            .physical_root = member.identity.root_incarnation,
            .reporter = member.reporter_incarnation,
            .classical_key = member.identity.public_key,
            .pq_key_id = member.activation_key_id,
        };
        key.* = try pq[i].verifier();
    }
    var current: Current = .{
        .predecessor = old,
        .authorized_revision = 53,
        .sealed = sealed,
        .membership = .{ .generation = 9, .joint_term = 8, .joint_index = 3, .exit_term = 9, .exit_index = 5 },
        .previous = previous,
        .successor = .{ .scope = scope, .replicas = next },
        .voters = &voters,
        .keys = &keys,
        .catalog_revision = 55,
    };
    const prepared = try current.replacement().prepare(a);
    try t.expectError(error.IncompleteCheckpointActivation, plan(a, current, 2, 9));
    const next_cut: checkpoint.CohortCut = .{ .group = cut.group, .index = 6, .term = 9, .donor = 2, .cohort = prepared.successor };
    // The donor's seal and the conversion can straddle a wrapping-key
    // change. Both keys must outlive a subsequent change of the active key.
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data =
        \\{"active":"k-next","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
        \\{"id":"k-next","key":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"}]}
    });
    const next_encrypted = try authority.sealCohortManifest(a, io, .{
        .cut = next_cut,
        .primary_receipt = null,
        .decoder = .{},
        .projection = .{ .bytes = 120, .sha256 = @splat(8) },
        .primary = .{ .bytes = 200, .sha256 = @splat(10) },
    });
    defer a.free(next_encrypted);
    const converted = try Seal.open(a, authority, next_cut, next_encrypted);
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data =
        \\{"active":"k-live","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
        \\{"id":"k-next","key":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"},
        \\{"id":"k-live","key":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"}]}
    });
    const files = @import("managed_successor_files.zig");
    const installations = try a.alloc(files.Installation, slots.len);
    defer a.free(installations);
    var recipients: [slots.len]Recipient = undefined;
    for (installations, &recipients, next, voters, slots, 1..) |*destination, *recipient, *member, voter, i, slot| {
        destination.* = try files.testing.install(a, scope, prepared.successor, member, slot, voter.reporter, roots[i], &pq[i]);
        recipient.* = destination.recipient();
    }
    current.target = try Target.init(converted, &voters, &recipients);
    const decision = try plan(a, current, 2, 9);
    var incomplete = current;
    incomplete.target.?.converted.cut.index = 4;
    try t.expectError(error.InvalidCheckpointActivation, plan(a, incomplete, 2, 9));
    incomplete = current;
    incomplete.target.?.converted.cut.donor = 4;
    try t.expectError(error.CheckpointActivationChanged, plan(a, incomplete, 2, 9));
    var duplicate = recipients;
    duplicate[2].file_id = recipients[0].file_id;
    try t.expectError(error.CheckpointActivationChanged, Target.init(converted, &voters, &duplicate));
    try t.expectError(error.IncompleteCheckpointActivation, Target.init(converted, &voters, recipients[1..]));

    var receipts: [slots.len]activation.Verified = undefined;
    var approvals: [slots.len]activation.Approval = undefined;
    const Fixture = struct {
        fn statusOf(wal: *const WalState, owner: WalState.PlacementOwner) Core.Status {
            return .{
                .id = owner.node,
                .group_id = owner.group_id,
                .hard = wal.store.hard_state,
                .soft = .{ .leader_id = 2, .role = if (owner.node == 2) .leader else .follower },
                .conf_state = wal.store.conf_state,
                .last_index = wal.durable_last_index,
                .last_term = wal.store.hard_state.current_term,
                .applied_index = wal.completedAppliedIndex(),
            };
        }

        fn applied(wal: *WalState, group: u64, term: u64, end: u64, entries: []const Core.Entry, conf: Core.ConfState) !void {
            try wal.groupStorage().persistReady(group, .{
                .hard_state = .{ .current_term = term, .commit_index = end },
                .entries = entries,
                .conf_state = conf,
            });
            try wal.setAppliedIndex(end);
        }

        fn open(allocator: A, base: []const u8, key: []const u8, owner: WalState.PlacementOwner) !WalState {
            var layout = try @import("../raft/storage/mod.zig").ReplicaPathLayout.initForReplica(allocator, base, owner.group_id, owner.replica);
            defer layout.deinit(allocator);
            const domain = switch (owner.replica) {
                1 => "successor-group37-1",
                2 => "successor-group37-2",
                3 => "successor-group37-3",
                else => unreachable,
            };
            var wal = try WalState.init(allocator, layout, .{
                .wal = .{ .directory_keyring = .{ .owner = domain, .keyring_path = key } },
                .managed_row_log = true,
                .applied_watermark_persist_interval = 0,
            });
            wal.bindPlacement(owner);
            return wal;
        }
    };
    const intent = prepared.intent();
    var learner = try intent.change(a, .learner);
    defer learner.deinit(a);
    const add = try learner.encode(a);
    defer a.free(add);
    var joint = try intent.change(a, .joint);
    defer joint.deinit(a);
    const enter = try joint.encode(a);
    defer a.free(enter);
    var leave = try intent.change(a, .exit);
    defer leave.deinit(a);
    const exit = try leave.encode(a);
    defer a.free(exit);
    var old_ids = [_]u64{ 1, 2, 3 };
    var new_ids = [_]u64{ 1, 2, 4 };
    const owners = [_]WalState.PlacementOwner{
        .{ .group_id = cut.group, .node = 1, .replica = 1, .generation = current.membership.generation },
        .{ .group_id = cut.group, .node = 2, .replica = 2, .generation = current.membership.generation },
        .{ .group_id = cut.group, .node = 4, .replica = 3, .generation = current.membership.generation },
    };
    for (owners) |owner| {
        var wal = try Fixture.open(a, directory, key_path, owner);
        defer wal.deinit();
        try wal.seedMembershipIfEmpty(&old_ids, &.{});
        try Fixture.applied(&wal, cut.group, 8, 1, &.{.{ .term = 8, .index = 1 }}, .{ .voters = &old_ids });
    }
    const leader = owners[1];
    var prior_votes: [slots.len]activation.Verified = undefined;
    const rounds = if (@import("builtin").is_test) @import("../data/managed_membership_round.zig") else struct {};
    var round: rounds.Round = .{};
    var prior_request: ?rounds.Request = null;
    var prior_proof: activation.Approval = undefined;
    for ([_]membership_intent.Phase{ .learner, .joint, .exit }, [_][]u8{ add, enter, exit }) |phase, expected| {
        var wal = try Fixture.open(a, directory, key_path, leader);
        defer wal.deinit();
        // Reopen the committed storage every round. Here only the
        // election result and progress reports are simulated.
        var engine = try Core.raft.Raft.init(a, .{
            .group_id = cut.group,
            .id = leader.node,
            .peers = if (phase == .learner) &old_ids else &.{ 1, 2, 3, 4 },
            .applied = wal.completedAppliedIndex(),
            .conf_state_covers_applied = true,
        }, wal.storage());
        defer engine.deinit();
        engine.soft_state = .{ .leader_id = leader.node, .role = .leader };
        for (engine.progress) |*peer| peer.* = .{ .match_index = wal.completedAppliedIndex(), .recent_active = true };
        // Querying replication progress never advances a joint witness.
        const pinned = wal.managed_joint != null;
        try t.expectEqual(@as(?membership_intent.Phase, phase), try prepared.replicatedPhase(a, &wal, &engine, leader));
        try t.expect(!prepared.waitingForPeers(&engine, phase));
        try t.expectEqual(pinned, wal.managed_joint != null);
        engine.soft_state.role = .follower;
        try t.expect(!prepared.waitingForPeers(&engine, phase));
        try t.expect(try prepared.replicatedPhase(a, &wal, &engine, leader) == null);
        engine.soft_state.role = .leader;
        if (phase == .learner) {
            for (engine.progress) |*peer| peer.recent_active = false;
            try t.expect(prepared.waitingForPeers(&engine, phase));
            try t.expect(try prepared.replicatedPhase(a, &wal, &engine, leader) == null);
            for (engine.progress) |*peer| peer.recent_active = true;
        }
        var votes: [slots.len]activation.Verified = undefined;
        const required: []const activation.Verified = if (phase == .learner) &.{} else &votes;
        if (phase != .learner) {
            const barrier = try prepared.pendingBarrier(a, &wal, engine.status(), leader);
            for (slots, owners, &votes) |i, owner, *vote| {
                var other_wal: ?WalState = if (owner.node == leader.node) null else try Fixture.open(a, directory, key_path, owner);
                defer if (other_wal) |*other| other.deinit();
                const replica = if (other_wal) |*other| other else &wal;
                const status = Fixture.statusOf(replica, owner);
                var other_operation = prepared;
                other_operation.operation[0] ^= 1;
                try t.expectError(error.CheckpointActivationChanged, other_operation.observe(a, replica, status, owner));
                const request = (try round.next(&prepared, phase, barrier)).?;
                try t.expectEqual(owner.node, request.node);
                try t.expectEqual(request, (try round.next(&prepared, phase, barrier)).?);
                if (prior_request) |stale| if (stale.phase != request.phase) {
                    try t.expectEqual(@as(usize, 0), round.verified().len);
                    try t.expectError(error.CheckpointActivationChanged, round.accept(&prepared, stale, &prior_proof));
                };
                const root = try tmp.dir.realPathFileAlloc(io, &.{'1' + @as(u8, @intCast(i))}, a);
                defer a.free(root);
                try t.expectError(error.CheckpointActivationChanged, request.acknowledge(a, io, root, 3, &prepared, replica, status, owner));
                var changed = request;
                changed.barrier.nonce[0] ^= 1;
                try t.expectError(error.CheckpointActivationChanged, changed.acknowledge(a, io, root, leader.node, &prepared, replica, status, owner));
                const proof = try request.acknowledge(a, io, root, leader.node, &prepared, replica, status, owner);
                try round.accept(&prepared, request, &proof);
                try round.accept(&prepared, request, &proof);
                try t.expectEqual(owner.replica, round.verified().len);
                vote.* = round.verified()[round.verified().len - 1];
                prior_request = request;
                prior_proof = proof;
            }
            try t.expect((try round.next(&prepared, phase, barrier)) == null);
            try activation.requireAll(barrier, &voters, round.verified());
            try t.expectError(error.IncompleteCheckpointActivation, prepared.nextChange(a, &wal, &engine, leader, votes[0..2]));
            if (phase == .exit) try t.expectError(error.InvalidCheckpointActivation, prepared.nextChange(a, &wal, &engine, leader, &prior_votes));
            prior_votes = votes;
            const incoming = std.mem.indexOfScalar(u64, engine.peers, 4).?;
            const saved = engine.progress[incoming];
            engine.progress[incoming].recent_active = false;
            try t.expect(prepared.waitingForPeers(&engine, phase));
            try t.expect(try prepared.replicatedPhase(a, &wal, &engine, leader) == null);
            engine.progress[incoming] = saved;
            engine.progress[incoming].match_index -= 1;
            try t.expect(prepared.waitingForPeers(&engine, phase));
            try t.expect(try prepared.replicatedPhase(a, &wal, &engine, leader) == null);
            try t.expectError(error.PlacementNotReady, prepared.nextChange(a, &wal, &engine, leader, required));
            engine.progress[incoming] = saved;
        }
        engine.pending_conf_index = wal.completedAppliedIndex() + 1;
        try t.expect(!prepared.waitingForPeers(&engine, phase));
        try t.expect(try prepared.replicatedPhase(a, &wal, &engine, leader) == null);
        try t.expectError(error.PlacementNotReady, prepared.nextChange(a, &wal, &engine, leader, required));
        engine.pending_conf_index = 0;
        var proposal = (try prepared.nextChange(a, &wal, &engine, leader, required)).?;
        defer proposal.deinit(a);
        const bytes = try proposal.encode(a);
        defer a.free(bytes);
        try t.expectEqualSlices(u8, expected, bytes);
        for (owners) |owner| {
            var other_wal: ?WalState = if (owner.node == leader.node) null else try Fixture.open(a, directory, key_path, owner);
            defer if (other_wal) |*other| other.deinit();
            const replica = if (other_wal) |*other| other else &wal;
            switch (phase) {
                .learner => try Fixture.applied(replica, cut.group, 8, 2, &.{.{ .term = 8, .index = 2, .entry_type = .conf_change_v2, .data = bytes }}, .{ .voters = &old_ids, .learners = new_ids[2..] }),
                .joint => try Fixture.applied(replica, cut.group, 8, 4, &.{ .{ .term = 8, .index = 3, .entry_type = .conf_change_v2, .data = bytes }, .{ .term = 8, .index = 4 } }, .{ .voters = &new_ids, .voters_outgoing = &old_ids }),
                .exit => try Fixture.applied(replica, cut.group, 9, 6, &.{ .{ .term = 9, .index = 5, .entry_type = .conf_change_v2, .data = bytes }, .{ .term = 9, .index = 6 } }, .{ .voters = &new_ids }),
            }
            try t.expect(try replica.ensureDurablyAppliedThrough(replica.store.hard_state.current_term, replica.completedAppliedIndex()));
        }
    }
    for (slots, voters, owners, &receipts, 1..) |i, voter, owner, *receipt, slot| {
        var wal = try Fixture.open(a, directory, key_path, owner);
        defer wal.deinit();
        const status = Fixture.statusOf(&wal, owner);
        try t.expect(try prepared.observe(a, &wal, status, owner) == null);
        const recovered = try current.replacement().mounted(a, &wal, status, owner);
        try t.expectEqualDeep(current.membership, recovered.membership);
        try t.expect(recovered.membership.exit_index < status.applied_index);
        try t.expect(recovered.target == null);
        var stale = status;
        stale.applied_index -= 1;
        try t.expectError(error.PlacementNotReady, current.replacement().mounted(a, &wal, stale, owner));
        const cold: ColdInstallation = .{
            .selected = .{ .cut = next_cut, .manifest_sha256 = converted.manifest_sha256 },
            .recipient = recipients[slot - 1],
        };
        const message = try decision.mountedMessage(a, current, &wal, status, owner, &recipients, cold);
        var swapped = cold;
        swapped.recipient.wrapping_sha256[2] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, decision.mountedMessage(a, current, &wal, status, owner, &recipients, swapped));
        swapped = cold;
        swapped.selected.manifest_sha256[4] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, decision.mountedMessage(a, current, &wal, status, owner, &recipients, swapped));
        var changed_files = recipients;
        changed_files[slot % slots.len].root_generation += 1;
        try t.expectError(error.CheckpointActivationChanged, decision.mountedMessage(a, current, &wal, status, owner, &changed_files, cold));
        var elected = status;
        elected.hard.current_term += 1;
        try t.expectError(error.CheckpointActivationChanged, decision.mountedMessage(a, current, &wal, elected, owner, &recipients, cold));
        var changed = current;
        changed.membership.exit_index = status.applied_index;
        const another = try plan(a, changed, 2, 9);
        try t.expectError(error.MembershipEntryUnavailable, another.mountedMessage(a, changed, &wal, status, owner, &recipients, cold));
        const approval: activation.Approval = .{
            .classical = try roots[i].sign(&message),
            .pq = try pq[i].sign(&message, activation.context),
        };
        approvals[slot - 1] = approval;
        receipt.* = try decision.verifyApproval(current, voter.node, &approval);
        try t.expectError(error.InvalidCheckpointActivation, decision.verifyApproval(current, 3, &approval));
    }
    try t.expectError(error.IncompleteCheckpointActivation, decision.publish(a, current, receipts[0..2], 56));
    try t.expectError(error.CheckpointProofDowngrade, decision.publish(a, current, &receipts, old.revision));
    const published = try decision.publish(a, current, &receipts, 56);
    try @import("managed_checkpoint_history.zig").testing.testRecord(a, decision, current, &.{ try pq[0].verifier(), try pq[1].verifier(), try pq[2].verifier() }, &approvals, published);
    try files.testing.testFiles(a, .{
        .decision = decision,
        .current = current,
        .published = published,
        .approvals = &approvals,
        .installations = installations,
        .source_manifest = encrypted,
        .converted_manifest = next_encrypted,
    }, authority, &roots, &pq);
    try @import("../data/storage/managed_decoder_lineage.zig").testing.testLineage(a, directory, current, &roots, &pq);
    const encoded = try decision.encode();
    const restored = try Decision.decode(&encoded);
    try restored.requireRetry(decision);
    try restored.requirePublished(a, current, &receipts, 56, try policy.Activation.decode(&try published.encode()));
    try t.expectError(error.CheckpointActivationChanged, restored.requirePublished(a, current, &receipts, 57, published));
    try t.expectError(error.InvalidCheckpointActivation, Decision.decode(encoded[0 .. encoded.len - 1]));
    var unknown = encoded;
    unknown[Decision.magic.len] += 1;
    try t.expectError(error.InvalidCheckpointActivation, Decision.decode(&unknown));

    var stale = current;
    stale.target.?.converted.manifest_sha256[5] ^= 1;
    const resealed = try plan(a, stale, 2, 9);
    try t.expectError(error.InvalidCheckpointActivation, resealed.publish(a, stale, &receipts, 56));
    stale = current;
    stale.target.?.recipients_sha256[0] ^= 1;
    const reinstalled = try plan(a, stale, 2, 9);
    try t.expectError(error.InvalidCheckpointActivation, reinstalled.publish(a, stale, &receipts, 56));
    stale = current;
    stale.authorized_revision = 56;
    try t.expectError(error.InvalidCheckpointActivation, stale.replacement().prepare(a));
    stale.authorized_revision = 54;
    const other_approval = try stale.replacement().prepare(a);
    try t.expectError(error.CheckpointActivationChanged, other_approval.intent().verify(.learner, learner));
    try t.expectError(error.CheckpointActivationChanged, restored.validate(a, stale));
    stale = current;
    stale.catalog_revision += 1;
    const after_restart = try stale.replacement().prepare(a);
    try after_restart.intent().verify(.joint, joint);
    try t.expectError(error.CheckpointActivationChanged, restored.validate(a, stale));
    stale = current;
    stale.membership.joint_index = cut.index;
    try t.expectError(error.InvalidCheckpointActivation, plan(a, stale, 2, 9));
    stale = current;
    stale.membership.exit_term = 10;
    try t.expectError(error.InvalidCheckpointActivation, plan(a, stale, 2, 9));
    stale = current;
    stale.membership.generation += 1;
    const moved = try plan(a, stale, 2, 9);
    try t.expectError(error.CheckpointActivationChanged, restored.requireRetry(moved));
    try t.expectError(error.InvalidCheckpointActivation, moved.publish(a, stale, &receipts, 56));
    stale = current;
    stale.predecessor.revision += 1;
    try t.expectError(error.CheckpointActivationChanged, restored.validate(a, stale));
    stale = current;
    stale.sealed.manifest_sha256[0] ^= 1;
    try t.expectError(error.CheckpointActivationChanged, restored.validate(a, stale));
    const other = try plan(a, stale, 2, 9);
    try t.expectError(error.CheckpointActivationChanged, restored.requireRetry(other));
    try t.expectError(error.InvalidCheckpointActivation, other.publish(a, stale, &receipts, 56));
    var restarted = voters;
    restarted[0].reporter += 1;
    stale = current;
    stale.voters = &restarted;
    const renewed = try plan(a, stale, 2, 9);
    try t.expectError(error.InvalidCheckpointActivation, renewed.publish(a, stale, &receipts, 56));
    stale = current;
    stale.successor = previous;
    try t.expectError(error.CheckpointActivationChanged, plan(a, stale, 2, 9));
    stale.successor.replicas = members[1..];
    try t.expectError(error.CheckpointActivationChanged, plan(a, stale, 2, 9));
}
