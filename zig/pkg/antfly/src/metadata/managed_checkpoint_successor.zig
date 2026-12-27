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
    sealed: Seal,
    membership: Membership,
    previous: cohort.Cohort,
    successor: cohort.Cohort,
    voters: []const activation.Voter,
    keys: []const signing.PqPublicKey,
    catalog_revision: u64,
};

fn commitment(a: A, members: cohort.Cohort) ![32]u8 {
    try members.validate(a);
    const bytes = try std.json.Stringify.valueAlloc(a, members, .{});
    defer a.free(bytes);
    if (bytes.len > cohort.max_bytes) return error.InvalidCheckpointActivation;
    return cohort.durableDigest(bytes);
}

fn requireReplacement(current: Current) !void {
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
        donor = donor or old.node_id == current.sealed.cut.donor;
        if (id.node_id == old.node_id) {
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
    const previous = current.predecessor;
    if (!std.meta.eql(try commitment(a, current.previous), previous.cohort))
        return error.CheckpointActivationChanged;
    const next = try commitment(a, current.successor);
    try requireReplacement(current);
    var decision: Decision = .{
        .predecessor = previous,
        .sealed = current.sealed,
        .membership = current.membership,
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

pub const Decision = struct {
    version: u8 = 1,
    predecessor: policy.Activation,
    sealed: Seal,
    membership: Membership,
    cut: activation.Cut,

    const magic = "AFMCS";
    const floor_at = magic.len + 1;
    const seal_at = floor_at + policy.Activation.encoded_size;
    const membership_at = seal_at + 3 * @sizeOf(u64) + 32;
    const cut_at = membership_at + Membership.encoded_size;
    pub const encoded_size = cut_at + activation.Cut.encoded_size;

    /// Structural decoding alone does not authorize installation.
    pub fn encode(self: Decision) ![encoded_size]u8 {
        const scope = self.predecessor.scope;
        if (self.version != 1 or self.cut.data_group != scope.data_group or
            !std.meta.eql(self.cut.metadata_incarnation, scope.metadata_incarnation) or
            std.meta.eql(self.cut.cohort, self.predecessor.cohort) or self.cut.leader_term < self.sealed.cut.term)
            return error.InvalidCheckpointActivation;
        try selection.validateSelection(scope.data_group, self.predecessor.cohort, .{
            .cut = self.sealed.cut,
            .manifest_sha256 = self.sealed.manifest_sha256,
        });
        try self.membership.validate(self.sealed.cut, self.cut.leader_term);
        var out: [encoded_size]u8 = undefined;
        out[0..magic.len].* = magic.*;
        out[magic.len] = self.version;
        out[floor_at..seal_at].* = try self.predecessor.encode();
        const fields = out[seal_at..membership_at];
        std.mem.writeInt(u64, fields[0..8], self.sealed.cut.term, .big);
        std.mem.writeInt(u64, fields[8..16], self.sealed.cut.index, .big);
        std.mem.writeInt(u64, fields[16..24], self.sealed.cut.donor, .big);
        fields[24..56].* = self.sealed.manifest_sha256;
        out[membership_at..cut_at].* = self.membership.encode();
        out[cut_at..].* = try self.cut.encode();
        return out;
    }

    pub fn decode(bytes: []const u8) !Decision {
        if (bytes.len != encoded_size or !std.mem.startsWith(u8, bytes, magic) or bytes[magic.len] != 1)
            return error.InvalidCheckpointActivation;
        const previous = try policy.Activation.decode(bytes[floor_at..seal_at]);
        const fields = bytes[seal_at..membership_at];
        const result: Decision = .{
            .predecessor = previous,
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
            .membership = Membership.decode(bytes[membership_at..cut_at]),
            .cut = try activation.Cut.decode(bytes[cut_at..]),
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

    /// The incoming voter and every survivor must have the same joint and
    /// exit records. The owner lock protects the borrowed WAL voter lists.
    fn requirePair(self: Decision, current: Current, node: u64, pair: Wal.MembershipPair) !void {
        const joint = pair.joint;
        const stable = pair.stable;
        if (node == 0 or joint.node_id != node or stable.node_id != node or
            joint.group_id != self.cut.data_group or stable.group_id != self.cut.data_group or
            joint.relocation_generation != self.membership.generation or stable.relocation_generation != self.membership.generation or
            pair.joint_term != self.membership.joint_term or pair.exit_term != self.membership.exit_term or
            joint.membership_index != self.membership.joint_index or stable.membership_index != self.membership.exit_index or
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

    const Wal = @import("../raft/storage/wal_replica_state.zig").WalReplicaState;

    /// Check the local owner immediately before authorizing its vote. An
    /// ordinary activation or a checkpoint seeded with a new set cannot
    /// supply committedMembershipPair. Never accept a pair from the wire.
    pub fn mountedMessage(self: Decision, a: A, current: Current, wal: *const Wal, status: @import("raft_engine").core.Status, owner: Wal.PlacementOwner) !@import("../raft/transport/managed_checkpoint_proof.zig").RouteDigest {
        try self.validate(a, current);
        const expected_role: @TypeOf(status.soft.role) = if (status.id == self.cut.leader) .leader else .follower;
        if (status.hard.current_term != self.cut.leader_term or status.soft.leader_id != self.cut.leader or
            status.soft.role != expected_role or
            owner.group_id != self.cut.data_group or owner.generation != self.membership.generation or
            owner.replica == 0 or owner.replica > current.voters.len or current.voters[@intCast(owner.replica - 1)].node != owner.node)
            return error.CheckpointActivationChanged;
        const pair = try wal.committedMembershipPair(status, owner, self.membership.exit_index);
        try self.requirePair(current, owner.node, pair);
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
    const authority: checkpoint.Authority = .{ .scope = @splat(7), .provider = ring.provider() };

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
    const current: Current = .{
        .predecessor = old,
        .sealed = sealed,
        .membership = .{ .generation = 9, .joint_term = 8, .joint_index = 2, .exit_term = 9, .exit_index = 4 },
        .previous = previous,
        .successor = .{ .scope = scope, .replicas = next },
        .voters = &voters,
        .keys = &keys,
        .catalog_revision = 55,
    };
    const decision = try plan(a, current, 2, 9);
    var receipts: [slots.len]activation.Verified = undefined;
    const raft = @import("raft_engine").core;
    var added = [_]raft.ConfChangeSingle{
        .{ .change_type = .add_node, .node_id = 4 },
        .{ .change_type = .remove_node, .node_id = 3 },
    };
    const enter = try (raft.ConfChangeV2{ .transition = .joint_explicit, .changes = &added }).encode(a);
    defer a.free(enter);
    const exit = try (raft.ConfChangeV2{}).encode(a);
    defer a.free(exit);
    var old_ids = [_]u64{ 1, 2, 3 };
    var new_ids = [_]u64{ 1, 2, 4 };
    for (slots, voters, &receipts, 1..) |i, voter, *receipt, slot| {
        const owner: Decision.Wal.PlacementOwner = .{ .group_id = cut.group, .node = voter.node, .replica = slot, .generation = current.membership.generation };
        var layout = try @import("../raft/storage/mod.zig").ReplicaPathLayout.initForReplica(a, directory, cut.group, slot);
        defer layout.deinit(a);
        const wal_owner = try std.fmt.allocPrint(a, "successor-group37-{d}", .{slot});
        defer a.free(wal_owner);
        var wal = try Decision.Wal.init(a, layout, .{
            .wal = .{ .directory_keyring = .{ .owner = wal_owner, .keyring_path = key_path } },
            .managed_row_log = true,
            .applied_watermark_persist_interval = 0,
        });
        defer wal.deinit();
        wal.bindPlacement(owner);
        try wal.seedMembershipIfEmpty(&old_ids, &.{4});
        try wal.groupStorage().persistReady(cut.group, .{
            .hard_state = .{ .current_term = 8, .commit_index = 3 },
            .entries = &.{ .{ .term = 8, .index = 1 }, .{ .term = 8, .index = 2, .entry_type = .conf_change_v2, .data = enter }, .{ .term = 8, .index = 3 } },
            .conf_state = .{ .voters = &new_ids, .voters_outgoing = &old_ids },
        });
        try wal.setAppliedIndex(3);
        try wal.groupStorage().persistReady(cut.group, .{
            .hard_state = .{ .current_term = 9, .commit_index = 5 },
            .entries = &.{ .{ .term = 9, .index = 4, .entry_type = .conf_change_v2, .data = exit }, .{ .term = 9, .index = 5 } },
            .conf_state = .{ .voters = &new_ids },
        });
        try wal.setAppliedIndex(5);
        try t.expect(try wal.ensureDurablyAppliedThrough(9, 5));
        const status: raft.Status = .{
            .id = voter.node,
            .group_id = cut.group,
            .hard = wal.store.hard_state,
            .soft = .{ .leader_id = decision.cut.leader, .role = if (voter.node == decision.cut.leader) .leader else .follower },
            .conf_state = wal.store.conf_state,
            .last_index = wal.durable_last_index,
            .applied_index = wal.completedAppliedIndex(),
        };
        const message = try decision.mountedMessage(a, current, &wal, status, owner);
        var elected = status;
        elected.hard.current_term += 1;
        try t.expectError(error.CheckpointActivationChanged, decision.mountedMessage(a, current, &wal, elected, owner));
        var changed = current;
        changed.membership.exit_index = status.applied_index;
        const another = try plan(a, changed, 2, 9);
        try t.expectError(error.MembershipEntryUnavailable, another.mountedMessage(a, changed, &wal, status, owner));
        const approval: activation.Approval = .{
            .classical = try roots[i].sign(&message),
            .pq = try pq[i].sign(&message, activation.context),
        };
        receipt.* = try decision.verifyApproval(current, voter.node, &approval);
        try t.expectError(error.InvalidCheckpointActivation, decision.verifyApproval(current, 3, &approval));
    }
    try t.expectError(error.IncompleteCheckpointActivation, decision.publish(a, current, receipts[0..2], 56));
    try t.expectError(error.CheckpointProofDowngrade, decision.publish(a, current, &receipts, old.revision));
    const published = try decision.publish(a, current, &receipts, 56);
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
