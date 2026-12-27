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

/// Independently resolved metadata, never taken from a proposed decision.
/// For replay use the authenticated historical rows at the decision revision.
/// The predecessor floor authenticates its original canonical roster. The new
/// keys and live reporter identities come from the enrollment transaction.
pub const Current = struct {
    predecessor: policy.Activation,
    sealed: Seal,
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
    cut: activation.Cut,

    const magic = "AFMCS";
    const floor_at = magic.len + 1;
    const seal_at = floor_at + policy.Activation.encoded_size;
    const cut_at = seal_at + 3 * @sizeOf(u64) + 32;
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
        var out: [encoded_size]u8 = undefined;
        out[0..magic.len].* = magic.*;
        out[magic.len] = self.version;
        out[floor_at..seal_at].* = try self.predecessor.encode();
        const fields = out[seal_at..cut_at];
        std.mem.writeInt(u64, fields[0..8], self.sealed.cut.term, .big);
        std.mem.writeInt(u64, fields[8..16], self.sealed.cut.index, .big);
        std.mem.writeInt(u64, fields[16..24], self.sealed.cut.donor, .big);
        fields[24..56].* = self.sealed.manifest_sha256;
        out[cut_at..].* = try self.cut.encode();
        return out;
    }

    pub fn decode(bytes: []const u8) !Decision {
        if (bytes.len != encoded_size or !std.mem.startsWith(u8, bytes, magic) or bytes[magic.len] != 1)
            return error.InvalidCheckpointActivation;
        const previous = try policy.Activation.decode(bytes[floor_at..seal_at]);
        const fields = bytes[seal_at..cut_at];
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
    const cut: checkpoint.CohortCut = .{ .group = 37, .term = 8, .index = 111, .donor = 1, .cohort = old.cohort };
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
        .previous = previous,
        .successor = .{ .scope = scope, .replicas = next },
        .voters = &voters,
        .keys = &keys,
        .catalog_revision = 55,
    };
    const decision = try plan(a, current, 2, 9);
    var receipts: [slots.len]activation.Verified = undefined;
    for (slots, voters, &receipts) |i, voter, *receipt| {
        const message = try voter.message(decision.cut);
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
