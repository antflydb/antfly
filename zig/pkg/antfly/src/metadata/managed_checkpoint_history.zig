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

//! Committed evidence for one managed checkpoint roster change. The metadata
//! owner assembles this row from individually admitted votes. It is never a
//! proposal payload or an independent source of authority for a live route.
const std = @import("std");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const cohort = @import("managed_replica_cohort.zig");
const policy = @import("managed_checkpoint_policy.zig");
const successor = @import("managed_checkpoint_successor.zig");
const A = std.mem.Allocator;

// All integers are big endian. Keep the actual hybrid signatures so that
// a cold verifier never has to trust an unverified receipt digest.
const magic = "AFMCH\x01";
const commit_at = magic.len + successor.Decision.encoded_size;
const length_at = commit_at + 8;
const count_at = length_at + 4;
const header_size = count_at + 1;
const vote_size = 16 + activation.Approval.encoded_size;
pub const max_bytes = header_size + cohort.max_bytes + cohort.max_replicas * vote_size;

pub const Commit = struct {
    current: successor.Current,
    previous_keys: []const signing.PqPublicKey,
    published: policy.Activation,
};

/// Read these from authenticated metadata, independently of the witness.
/// Retain the exact approved cut to distinguish two attempts to activate
/// the same successor. Resolve both key arrays by the historical enrollment
/// for each slot, including the departed root.
pub const Anchors = struct {
    predecessor: policy.Activation,
    previous: cohort.Cohort,
    previous_keys: []const signing.PqPublicKey,
    next: cohort.Cohort,
    next_keys: []const signing.PqPublicKey,
    approved: activation.Cut,
    target: successor.Target,
    published: policy.Activation,
    snapshot_index: u64,
};

/// Borrowed structural view only. previous_bytes may be used for enrollment
/// lookup once the independently retained predecessor floor matches. No public
/// verifier embedded in a roster can vouch for itself.
pub const Record = struct {
    decision: successor.Decision,
    commit_index: u64,
    previous_bytes: []const u8,
    votes: []const u8,

    fn count(self: Record) usize {
        return self.votes.len / vote_size;
    }

    fn vote(self: Record, i: usize) *const [vote_size]u8 {
        return self.votes[i * vote_size ..][0..vote_size];
    }

    /// Compare the complete record with the live metadata cut on write or
    /// with the reconstructed historical cut on read. Verify each slot once
    /// without searching the roster or allocating an array of signatures.
    fn requireCommit(self: Record, a: A, commit: Commit) !void {
        const current = commit.current;
        if (!std.meta.eql(self.decision.predecessor, current.predecessor) or
            self.commit_index != commit.published.revision or
            !std.meta.eql(commit.published.scope, current.predecessor.scope) or
            !std.meta.eql(commit.published.cohort, self.decision.cut.cohort))
            return error.CheckpointActivationChanged;
        const n = self.count();
        if (current.previous.replicas.len != n or current.successor.replicas.len != n or
            current.voters.len != n or current.keys.len != n or commit.previous_keys.len != n)
            return error.IncompleteCheckpointActivation;
        // Decision.requirePublished validates the predecessor commitment and
        // both ordered rosters. It verifies the new PQ attestations. Also
        // require the original enrollment of each predecessor in this row.
        for (current.previous.replicas, commit.previous_keys) |*member, *public| {
            if (member.identity.pq_key_id) |pin| if (!std.meta.eql(pin, member.activation_key_id))
                return error.InvalidCheckpointVerifier;
            try member.verifyPq(current.previous.scope, public);
        }
        const receipts = try a.alloc(activation.Verified, n);
        defer a.free(receipts);
        for (current.voters, current.keys, receipts, 0..) |voter, *public, *receipt, i| {
            const raw = self.vote(i);
            if (voter.node != std.mem.readInt(u64, raw[0..8], .big) or voter.reporter != std.mem.readInt(u64, raw[8..16], .big))
                return error.CheckpointActivationChanged;
            const approval = try activation.Approval.decode(raw[16..]);
            receipt.* = try activation.verify(self.decision.cut, voter, public, &approval);
        }
        try self.decision.requirePublished(a, current, receipts, self.commit_index, commit.published);
    }
};

pub fn decode(bytes: []const u8) !Record {
    if (bytes.len < header_size or bytes.len > max_bytes or !std.mem.startsWith(u8, bytes, magic))
        return error.InvalidCheckpointActivation;
    const n: usize = bytes[count_at];
    const len: usize = std.mem.readInt(u32, bytes[length_at..count_at], .big);
    if (n == 0 or n > cohort.max_replicas or len == 0 or len > cohort.max_bytes or
        bytes.len != header_size + len + n * vote_size) return error.InvalidCheckpointActivation;
    const decision = try successor.Decision.decode(bytes[magic.len..commit_at]);
    const commit_index = std.mem.readInt(u64, bytes[commit_at..length_at], .big);
    if (commit_index <= decision.predecessor.revision or commit_index <= decision.cut.catalog_revision)
        return error.CheckpointProofDowngrade;
    const previous = bytes[header_size..][0..len];
    if (!std.meta.eql(cohort.durableDigest(previous), decision.predecessor.cohort)) return error.CheckpointActivationChanged;
    const result: Record = .{
        .decision = decision,
        .commit_index = commit_index,
        .previous_bytes = previous,
        .votes = bytes[header_size + len ..],
    };
    var last: u64 = 0;
    for (0..n) |i| {
        const slot = result.vote(i);
        const node = std.mem.readInt(u64, slot[0..8], .big);
        if (node <= last or std.mem.readInt(u64, slot[8..16], .big) == 0) return error.InvalidCheckpointActivation;
        last = node;
    }
    return result;
}

pub fn encode(a: A, decision: successor.Decision, commit: Commit, approvals: []const activation.Approval) ![]u8 {
    const current = commit.current;
    const n = approvals.len;
    if (n == 0 or n > cohort.max_replicas or n != current.voters.len or n != current.previous.replicas.len)
        return error.IncompleteCheckpointActivation;
    const previous = try std.json.Stringify.valueAlloc(a, current.previous, .{});
    defer a.free(previous);
    if (previous.len > cohort.max_bytes) return error.CatalogCommandTooLarge;
    const bytes = try a.alloc(u8, header_size + previous.len + n * vote_size);
    errdefer a.free(bytes);
    bytes[0..magic.len].* = magic.*;
    bytes[magic.len..commit_at].* = try decision.encode();
    std.mem.writeInt(u64, bytes[commit_at..length_at], commit.published.revision, .big);
    std.mem.writeInt(u32, bytes[length_at..count_at], @intCast(previous.len), .big);
    bytes[count_at] = @intCast(n);
    @memcpy(bytes[header_size..][0..previous.len], previous);
    for (current.voters, approvals, 0..) |voter, *approval, i| {
        const slot = bytes[header_size + previous.len + i * vote_size ..][0..vote_size];
        std.mem.writeInt(u64, slot[0..8], voter.node, .big);
        std.mem.writeInt(u64, slot[8..16], voter.reporter, .big);
        slot[16..].* = approval.encode();
    }
    const record = try decode(bytes);
    try record.requireCommit(a, commit);
    return bytes;
}

/// Reconstruct the signed reporters without consulting process identities
/// that may have changed after the commit. A later snapshot cannot advance
/// the revision of a previously published decision.
pub fn verify(a: A, bytes: []const u8, expected: Anchors) !void {
    const record = try decode(bytes);
    if (record.commit_index > expected.snapshot_index) return error.InvalidCheckpointProofPolicy;
    if (!std.meta.eql(record.decision.cut, expected.approved) or !std.meta.eql(record.decision.target, expected.target) or
        expected.next.replicas.len != record.count())
        return error.CheckpointActivationChanged;
    const voters = try a.alloc(activation.Voter, record.count());
    defer a.free(voters);
    for (voters, expected.next.replicas, 0..) |*voter, *member, i| {
        const identity = member.identity;
        voter.* = .{
            .node = identity.node_id,
            .store = identity.store_id,
            .physical_root = identity.root_incarnation,
            .reporter = std.mem.readInt(u64, record.vote(i)[8..16], .big),
            .classical_key = identity.public_key,
            .pq_key_id = member.activation_key_id,
        };
    }
    try record.requireCommit(a, .{
        .current = .{
            .predecessor = expected.predecessor,
            .authorized_revision = record.decision.authorized_revision,
            .sealed = record.decision.sealed,
            .target = expected.target,
            .membership = record.decision.membership,
            .previous = expected.previous,
            .successor = expected.next,
            .voters = voters,
            .keys = expected.next_keys,
            .catalog_revision = expected.approved.catalog_revision,
        },
        .previous_keys = expected.previous_keys,
        .published = expected.published,
    });
}

pub const testing = if (@import("builtin").is_test) struct {
    /// Reuse the durable joint-consensus fixture so the witness exercises the
    /// very approvals used for publication, including the incoming root.
    pub fn testRecord(a: A, decision: successor.Decision, current: successor.Current, previous_keys: []const signing.PqPublicKey, approvals: []const activation.Approval, published: policy.Activation) !void {
        const t = std.testing;
        const commit: Commit = .{ .current = current, .previous_keys = previous_keys, .published = published };
        const bytes = try encode(a, decision, commit, approvals);
        defer a.free(bytes);
        const repeated = try encode(a, decision, commit, approvals);
        defer a.free(repeated);
        try t.expectEqualSlices(u8, bytes, repeated);
        try t.expectError(error.IncompleteCheckpointActivation, encode(a, decision, commit, approvals[1..]));

        const record = try decode(bytes);
        try t.expectEqual(decision, record.decision);
        try t.expectEqual(published.revision, record.commit_index);
        var prior = try cohort.checked(a, record.previous_bytes);
        defer prior.deinit();
        const expected: Anchors = .{
            .predecessor = current.predecessor,
            .previous = prior.value,
            .previous_keys = previous_keys,
            .next = current.successor,
            .next_keys = current.keys,
            .approved = decision.cut,
            .target = decision.target,
            .published = published,
            .snapshot_index = published.revision + 8,
        };
        try verify(a, bytes, expected);
        var stale = expected;
        stale.target.converted.manifest_sha256[0] ^= 1;
        try std.testing.expectError(error.CheckpointActivationChanged, verify(a, bytes, stale));
        stale = expected;
        stale.target.recipients_sha256[2] ^= 1;
        try std.testing.expectError(error.CheckpointActivationChanged, verify(a, bytes, stale));
        stale = expected;
        stale.snapshot_index = published.revision - 1;
        try t.expectError(error.InvalidCheckpointProofPolicy, verify(a, bytes, stale));
        stale = expected;
        stale.published.revision += 1;
        try t.expectError(error.CheckpointActivationChanged, verify(a, bytes, stale));
        stale = expected;
        stale.predecessor.revision += 1;
        try t.expectError(error.CheckpointActivationChanged, verify(a, bytes, stale));
        stale = expected;
        stale.approved.nonce[0] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, verify(a, bytes, stale));
        stale = expected;
        stale.previous_keys = current.keys;
        try t.expectError(error.StoreRootEnrollmentChanged, verify(a, bytes, stale));
        stale = expected;
        stale.next_keys = previous_keys;
        try t.expectError(error.InvalidCheckpointVerifier, verify(a, bytes, stale));

        try t.expectError(error.InvalidCheckpointActivation, decode(bytes[0 .. bytes.len - 1]));
        repeated[magic.len - 1] += 1;
        try t.expectError(error.InvalidCheckpointActivation, decode(repeated));
        @memcpy(repeated, bytes);
        std.mem.writeInt(u32, repeated[length_at..count_at], cohort.max_bytes + 1, .big);
        try t.expectError(error.InvalidCheckpointActivation, decode(repeated));
        @memcpy(repeated, bytes);
        repeated[header_size] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, verify(a, repeated, expected));
        @memcpy(repeated, bytes);
        const first = header_size + record.previous_bytes.len;
        const second = first + vote_size;
        @memcpy(repeated[second..][0..8], bytes[first..][0..8]);
        try t.expectError(error.InvalidCheckpointActivation, decode(repeated));
        @memcpy(repeated, bytes);
        std.mem.writeInt(u64, repeated[first + 8 ..][0..8], current.voters[0].reporter + 1, .big);
        try t.expectError(error.SignatureVerificationFailed, verify(a, repeated, expected));
        @memcpy(repeated, bytes);
        // A valid classical signature cannot stand in for the PQ signature
        // bound to this slot.
        const pq_at = 16 + approvals[0].classical.len;
        @memcpy(repeated[first + pq_at .. second], bytes[second + pq_at .. second + vote_size]);
        try t.expectError(error.SignatureVerificationFailed, verify(a, repeated, expected));
    }
} else struct {};
