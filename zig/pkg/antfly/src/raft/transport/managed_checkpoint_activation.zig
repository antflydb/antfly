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

//! Voter approvals for activating the ML-DSA-87 checkpoint floor. Persist
//! approved votes individually so large cohorts do not need a single Raft
//! command containing every signature.
const std = @import("std");
const proof = @import("managed_checkpoint_proof.zig");
const Ed25519 = std.crypto.sign.Ed25519;

pub const context = proof.activation_context;

pub const Cut = struct {
    metadata_incarnation: [32]u8,
    data_group: u64,
    catalog_revision: u64,
    leader_term: u64,
    leader: u64,
    cohort: [32]u8,
    nonce: [32]u8,

    pub const encoded_size = 128;

    pub fn encode(self: Cut) ![encoded_size]u8 {
        if (self.data_group == 0 or self.catalog_revision == 0 or self.leader_term == 0 or self.leader == 0 or
            std.mem.allEqual(u8, &self.metadata_incarnation, 0) or std.mem.allEqual(u8, &self.cohort, 0) or
            std.mem.allEqual(u8, &self.nonce, 0)) return error.InvalidCheckpointActivation;
        var output: [encoded_size]u8 = undefined;
        output[0..32].* = self.metadata_incarnation;
        std.mem.writeInt(u64, output[32..40], self.data_group, .big);
        std.mem.writeInt(u64, output[40..48], self.catalog_revision, .big);
        std.mem.writeInt(u64, output[48..56], self.leader_term, .big);
        std.mem.writeInt(u64, output[56..64], self.leader, .big);
        output[64..96].* = self.cohort;
        output[96..128].* = self.nonce;
        return output;
    }

    pub fn decode(bytes: []const u8) !Cut {
        if (bytes.len != encoded_size) return error.InvalidCheckpointActivation;
        const cut: Cut = .{
            .metadata_incarnation = bytes[0..32].*,
            .data_group = std.mem.readInt(u64, bytes[32..40], .big),
            .catalog_revision = std.mem.readInt(u64, bytes[40..48], .big),
            .leader_term = std.mem.readInt(u64, bytes[48..56], .big),
            .leader = std.mem.readInt(u64, bytes[56..64], .big),
            .cohort = bytes[64..96].*,
            .nonce = bytes[96..128].*,
        };
        _ = try cut.encode();
        return cut;
    }

    fn digest(self: Cut) !proof.RouteDigest {
        var hash = std.crypto.hash.sha2.Sha384.init(.{});
        hash.update("antfly/raft/checkpoint-policy-activation-cut/v1");
        hash.update(&try self.encode());
        return hash.finalResult();
    }
};

pub const Voter = struct {
    node: u64,
    store: u64,
    physical_root: u128,
    reporter: u64,
    classical_key: [Ed25519.PublicKey.encoded_length]u8,
    pq_key_id: proof.KeyId,

    pub fn message(self: Voter, cut: Cut) !proof.RouteDigest {
        if (self.node == 0 or self.store == 0 or self.physical_root == 0 or self.reporter == 0 or
            std.mem.allEqual(u8, &self.pq_key_id, 0)) return error.InvalidCheckpointActivation;
        var hash = std.crypto.hash.sha2.Sha384.init(.{});
        hash.update("antfly/raft/checkpoint-policy-activation-voter/v1");
        hash.update(&try cut.digest());
        updateNumber(&hash, u64, self.node);
        updateNumber(&hash, u64, self.store);
        updateNumber(&hash, u128, self.physical_root);
        updateNumber(&hash, u64, self.reporter);
        hash.update(&self.classical_key);
        hash.update(&self.pq_key_id);
        return hash.finalResult();
    }
};

fn updateNumber(hash: *std.crypto.hash.sha2.Sha384, comptime T: type, value: T) void {
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .big);
    hash.update(&bytes);
}

pub const Approval = struct {
    classical: proof.ClassicalSignature,
    pq: proof.Signature,

    pub const encoded_size = @sizeOf(proof.ClassicalSignature) + @sizeOf(proof.Signature);

    /// All approval routes use the enrolled voter and its typed cut. No
    /// caller can select the signing domain or receive a partial approval.
    pub fn issue(
        a: std.mem.Allocator,
        io: std.Io,
        path: []const u8,
        voter: Voter,
        cut: Cut,
        root: *const @import("antfly_local_sources").storage_db_root_signing_identity.State,
    ) !Approval {
        if (root.root_incarnation != voter.physical_root or
            !std.crypto.timing_safe.eql([32]u8, root.public_key, voter.classical_key))
            return error.StoreRootEnrollmentChanged;
        const message = try voter.message(cut);
        const signer: @import("managed_checkpoint_signer.zig").Owner = .{
            .incarnation = voter.physical_root,
            .classical_public_key = voter.classical_key,
        };
        // The checkpoint signer checks the physical owner both before and
        // after reading the PQ identity, including on membership retries.
        const pq = try signer.sign(a, io, path, voter.pq_key_id, &message, .raft_checkpoint_policy_activation);
        return .{ .classical = try root.sign(&message), .pq = pq };
    }

    pub fn encode(self: *const Approval) [encoded_size]u8 {
        return self.classical ++ self.pq;
    }

    pub fn decode(bytes: []const u8) !Approval {
        if (bytes.len != encoded_size) return error.InvalidCheckpointActivation;
        return .{ .classical = bytes[0..64].*, .pq = bytes[64..][0..@sizeOf(proof.Signature)].* };
    }
};

/// A persisted result of authenticating an approval. Bind it to the exact
/// cut and current voter identity so later publication cannot reuse it.
pub const Verified = struct {
    node: u64,
    message: proof.RouteDigest,
};

/// The metadata owner supplies the nonce and current voter from its
/// authorized activation intent and committed cohort. A learner or a
/// retired root cannot become a voter by presenting a valid signature.
pub fn verify(cut: Cut, voter: Voter, public: *const proof.PublicKey, approval: *const Approval) !Verified {
    const message = try voter.message(cut);
    try proof.verifyActivation(voter.pq_key_id, public, voter.classical_key, &message, approval.classical, &approval.pq);
    return .{ .node = voter.node, .message = message };
}

/// Verify the exact ordered roster against verified approvals read in the
/// same metadata transaction as the activation write.
pub fn requireAll(cut: Cut, voters: []const Voter, verified: []const Verified) !void {
    if (voters.len == 0 or voters.len != verified.len) return error.IncompleteCheckpointActivation;
    var last: u64 = 0;
    var saw_leader = false;
    for (voters, verified) |voter, receipt| {
        if (voter.node <= last or voter.node != receipt.node or !std.mem.eql(u8, &receipt.message, &try voter.message(cut)))
            return error.InvalidCheckpointActivation;
        last = voter.node;
        saw_leader = saw_leader or voter.node == cut.leader;
    }
    if (!saw_leader) return error.InvalidCheckpointActivation;
}

test "managed checkpoint activation requires fresh approvals from every voter" {
    const t = std.testing;
    const cut: Cut = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .data_group = 37,
        .catalog_revision = 52,
        .leader_term = 17,
        .leader = 1,
        .cohort = @splat(8),
        .nonce = @splat(23),
    };
    const encoded = try cut.encode();
    try t.expectEqual(cut, try Cut.decode(&encoded));
    try t.expectError(error.InvalidCheckpointActivation, Cut.decode(encoded[0..127]));
    var voters: [3]Voter = undefined;
    var approved: [3]Verified = undefined;
    for (&voters, &approved, 1..) |*voter, *verified, offset| {
        const node: u8 = @intCast(offset);
        const ed = try Ed25519.KeyPair.generateDeterministic(@splat(node));
        const pq = try proof.MLDSA87.KeyPair.generateDeterministic(@splat(node + 3));
        const public = pq.public_key.toBytes();
        voter.* = .{ .node = node, .store = node + 5, .physical_root = node + 10, .reporter = node + 20, .classical_key = ed.public_key.toBytes(), .pq_key_id = proof.keyId(&public) };
        const message = try voter.message(cut);
        const approval: Approval = .{ .classical = (try ed.sign(&message, null)).toBytes(), .pq = (try pq.signWithContext(&message, null, context)).toBytes() };
        verified.* = try verify(cut, voter.*, &public, &approval);
        var changed_key = public;
        changed_key[0] ^= 1;
        try t.expectError(error.InvalidCheckpointVerifier, verify(cut, voter.*, &changed_key, &approval));
        var wrong_cut = cut;
        wrong_cut.nonce[0] ^= 1;
        try t.expectError(error.SignatureVerificationFailed, verify(wrong_cut, voter.*, &public, &approval));
        const wrong_context: Approval = .{ .classical = approval.classical, .pq = (try pq.signWithContext(&message, null, proof.Purpose.capability_response.context())).toBytes() };
        try t.expectError(error.SignatureVerificationFailed, verify(cut, voter.*, &public, &wrong_context));
    }
    try requireAll(cut, &voters, &approved);
    try t.expectError(error.IncompleteCheckpointActivation, requireAll(cut, &voters, approved[0..2]));
    var forged = approved;
    forged[2] = forged[0];
    try t.expectError(error.InvalidCheckpointActivation, requireAll(cut, &voters, &forged));
    var new_reporters = voters;
    new_reporters[0].reporter += 1;
    try t.expectError(error.InvalidCheckpointActivation, requireAll(cut, &new_reporters, &approved));
    var new_term = cut;
    new_term.leader_term += 1;
    try t.expectError(error.InvalidCheckpointActivation, requireAll(new_term, &voters, &approved));
}
