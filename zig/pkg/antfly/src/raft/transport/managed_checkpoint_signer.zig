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

//! Store-root signing for hosted checkpoint control. The verifier comes
//! from the current metadata cut, and signing never creates or replaces it.
const std = @import("std");
const root_signing = @import("antfly_local_sources").storage_db_root_signing_identity;
const proof = @import("managed_checkpoint_proof.zig");

/// Keep the strongest policy observed by a mounted group. The catalog
/// remains authoritative after a restart. Only a successful authenticated
/// response is an observation; a transport failure has no legacy value.
pub const RetainedFloor = struct {
    newest: std.atomic.Value(u64) = .init(0),

    pub fn activated(self: *const RetainedFloor) bool {
        return self.newest.load(.acquire) != 0;
    }

    pub fn observe(self: *RetainedFloor, durable_revision: ?u64) !void {
        if (durable_revision) |revision| {
            if (revision == 0) return error.InvalidCheckpointProofPolicy;
            if (self.newest.fetchMax(revision, .acq_rel) > revision)
                return error.CheckpointProofDowngrade;
            return;
        }
        if (self.activated()) return error.CheckpointProofDowngrade;
    }
};

pub const Owner = struct {
    incarnation: u128,
    classical_public_key: [32]u8,

    pub fn signOffer(self: Owner, a: std.mem.Allocator, io: std.Io, root_path: []const u8, transcript: proof.Transcript) !proof.Signature {
        if (transcript.purpose != .checkpoint_offer) return error.InvalidCheckpointProof;
        return self.sign(a, io, root_path, transcript.sender_key_id, &transcript.digest(), transcript.purpose.family());
    }

    pub fn sign(self: Owner, a: std.mem.Allocator, io: std.Io, root_path: []const u8, key_id: proof.KeyId, digest: *const proof.RouteDigest, family: proof.Family) !proof.Signature {
        try self.requirePhysicalRoot(a, io, root_path);
        var pq = (try root_signing.loadPqIdentity(a, io, root_path, self.incarnation)) orelse return error.MissingCheckpointSigningIdentity;
        defer std.crypto.secureZero(u8, &pq.seed);
        if (!std.crypto.timing_safe.eql(proof.KeyId, key_id, pq.key_id))
            return error.InvalidCheckpointVerifier;
        const signature = try family.signRaw(&pq, digest);
        // Reject an owner replacement during the separate checkpoint reads.
        try self.requirePhysicalRoot(a, io, root_path);
        return signature;
    }

    fn requirePhysicalRoot(self: Owner, a: std.mem.Allocator, io: std.Io, root_path: []const u8) !void {
        var current = try root_signing.load(a, io, root_path);
        defer std.crypto.secureZero(u8, &current.seed);
        if (current.root_incarnation != self.incarnation or
            !std.crypto.timing_safe.eql([32]u8, self.classical_public_key, current.public_key))
            return error.CheckpointSigningRootChanged;
    }
};

test "hosted checkpoint signer uses the prepared enrolled physical root" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var original = t.tmpDir(.{});
    defer original.cleanup();
    var replacement = t.tmpDir(.{});
    defer replacement.cleanup();
    const source = try original.dir.realPathFileAlloc(io, ".", a);
    defer a.free(source);
    const other = try replacement.dir.realPathFileAlloc(io, ".", a);
    defer a.free(other);

    const ed = try root_signing.loadOrCreate(a, io, source);
    _ = try root_signing.loadOrCreate(a, io, other);
    const owner: Owner = .{ .incarnation = ed.root_incarnation, .classical_public_key = ed.public_key };
    var transcript: proof.Transcript = .{
        .purpose = .checkpoint_offer,
        .sender_key_id = @splat(1),
        .recipient_key_id = @splat(2),
        .route_digest = proof.routeDigest(.checkpoint_offer, &.{"checkpoint"}),
        .classical_signature = @splat(3),
    };
    try t.expectError(error.MissingCheckpointSigningIdentity, owner.signOffer(a, io, source, transcript));
    try t.expect(try root_signing.loadPqIdentity(a, io, source, ed.root_incarnation) == null);
    var pq = try root_signing.preparePqIdentity(a, io, source);
    defer std.crypto.secureZero(u8, &pq.seed);
    const public = (try proof.MLDSA87.KeyPair.generateDeterministic(pq.seed)).public_key.toBytes();
    transcript.sender_key_id = pq.key_id;
    const signature = try owner.signOffer(a, io, source, transcript);
    try root_signing.verifyPq(&public, &transcript.digest(), transcript.purpose.context(), &signature);

    const activation = @import("managed_checkpoint_activation.zig");
    var voter: activation.Voter = .{
        .node = 1,
        .store = 2,
        .physical_root = ed.root_incarnation,
        .classical_key = ed.public_key,
        .reporter = 3,
        .pq_key_id = pq.key_id,
    };
    var cut: activation.Cut = .{
        .metadata_incarnation = @splat(1),
        .data_group = 37,
        .catalog_revision = 9,
        .leader_term = 4,
        .leader = voter.node,
        .cohort = @splat(2),
        .nonce = @splat(3),
    };
    const issued = try activation.Approval.issue(a, io, source, voter, cut, &ed);
    const restored = try activation.Approval.decode(&issued.encode());
    const approval = try activation.verify(cut, voter, &public, &restored);
    try activation.requireAll(cut, &.{voter}, &.{approval});
    cut.leader_term += 1;
    try t.expectError(error.InvalidCheckpointActivation, activation.requireAll(cut, &.{voter}, &.{approval}));
    try t.expectError(error.CheckpointSigningRootChanged, activation.Approval.issue(a, io, other, voter, cut, &ed));
    voter.pq_key_id[0] ^= 1;
    try t.expectError(error.InvalidCheckpointVerifier, activation.Approval.issue(a, io, source, voter, cut, &ed));
    voter.classical_key[0] ^= 1;
    try t.expectError(error.StoreRootEnrollmentChanged, activation.Approval.issue(a, io, source, voter, cut, &ed));

    try t.expectError(error.CheckpointSigningRootChanged, owner.signOffer(a, io, other, transcript));
    var wrong_owner = owner;
    wrong_owner.classical_public_key[0] ^= 1;
    try t.expectError(error.CheckpointSigningRootChanged, wrong_owner.signOffer(a, io, source, transcript));
    transcript.sender_key_id[0] ^= 1;
    try t.expectError(error.InvalidCheckpointVerifier, owner.signOffer(a, io, source, transcript));
    transcript.purpose = .snapshot_receipt;
    try t.expectError(error.InvalidCheckpointProof, owner.signOffer(a, io, source, transcript));
}

test "hosted checkpoint floor rejects delayed and missing policy revisions" {
    const t = std.testing;
    var observed: RetainedFloor = .{};
    try observed.observe(null);
    try t.expectError(error.InvalidCheckpointProofPolicy, observed.observe(0));
    try observed.observe(11);
    try t.expectError(error.CheckpointProofDowngrade, observed.observe(null));
    try t.expectError(error.CheckpointProofDowngrade, observed.observe(10));
    try observed.observe(11);
    try observed.observe(14);
    try t.expectError(error.CheckpointProofDowngrade, observed.observe(11));
}
