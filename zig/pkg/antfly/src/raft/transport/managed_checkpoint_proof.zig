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

//! Post-quantum countersignatures for managed Raft peer traffic and checkpoint control.
//! The existing Ed25519 proof still authenticates the full route transcript.
//! These proofs also bind the exact classical signature and both enrolled roots.

const std = @import("std");

const root_signing = @import("antfly_local_sources").storage_db_root_signing_identity;

pub const MLDSA87 = root_signing.MLDSA87;
pub const PublicKey = root_signing.PqPublicKey;
pub const Signature = root_signing.PqSignature;
pub const KeyId = [32]u8;
pub const RouteDigest = [48]u8;
pub const ClassicalSignature = [64]u8;

pub const Family = @import("../../metadata/detached_proof.zig").Family;

pub const Purpose = enum {
    checkpoint_offer,
    checkpoint_activation_request,
    rotation_readiness_request,
    rotation_readiness_response,
    snapshot_request,
    snapshot_grant,
    snapshot_receipt,
    capability_request,
    capability_response,
    cohort_open,
    cohort_accept,
    cohort_batch,
    snapshot_publication,
    snapshot_upload,
    membership_barrier_request,
    membership_barrier_response,

    pub fn family(self: Purpose) Family {
        return switch (self) {
            .membership_barrier_request => .raft_membership_barrier_request,
            .membership_barrier_response => .raft_membership_barrier_response,
            .cohort_open => .raft_cohort_open,
            .cohort_accept => .raft_cohort_accept,
            .cohort_batch => .raft_cohort_batch,
            .checkpoint_offer => .raft_checkpoint_offer,
            .checkpoint_activation_request => .raft_checkpoint_activation_request,
            .rotation_readiness_request => .raft_rotation_readiness_request,
            .rotation_readiness_response => .raft_rotation_readiness_response,
            .snapshot_request => .raft_snapshot_request,
            .snapshot_grant => .raft_snapshot_grant,
            .snapshot_upload => .raft_snapshot_upload,
            .snapshot_publication => .raft_snapshot_publication,
            .snapshot_receipt => .raft_snapshot_receipt,
            .capability_request => .raft_capability_request,
            .capability_response => .raft_capability_response,
        };
    }

    pub fn context(self: Purpose) []const u8 {
        return self.family().context();
    }
};

const hybrid_suite: u8 = 2;

/// Construct this from current administrative root enrollment and the exact
/// classical proof already validated by the route. Route digest must commit
/// to the full request or response, including any replay controls.
pub const Transcript = struct {
    purpose: Purpose,
    sender_key_id: KeyId,
    recipient_key_id: KeyId,
    route_digest: RouteDigest,
    classical_signature: ClassicalSignature,

    pub fn digest(self: Transcript) RouteDigest {
        var hash = std.crypto.hash.sha2.Sha384.init(.{});
        hash.update("antfly/raft/managed-checkpoint-proof/v2");
        hash.update(self.purpose.context());
        hash.update(&.{hybrid_suite});
        hash.update(&self.sender_key_id);
        hash.update(&self.recipient_key_id);
        hash.update(&self.route_digest);
        hash.update(&self.classical_signature);
        return hash.finalResult();
    }
};

/// Hash the canonical route fields directly so the stronger proof does not
/// inherit collision resistance from the classical transcript hash.
pub fn routeDigest(purpose: Purpose, fields: []const []const u8) RouteDigest {
    var hash = std.crypto.hash.sha2.Sha384.init(.{});
    hash.update("antfly/raft/managed-checkpoint-route/v2");
    hash.update(purpose.context());
    var length: [8]u8 = undefined;
    std.mem.writeInt(u64, &length, fields.len, .big);
    hash.update(&length);
    for (fields) |field| {
        std.mem.writeInt(u64, &length, field.len, .big);
        hash.update(&length);
        hash.update(field);
    }
    return hash.finalResult();
}

pub const hybrid_size = 1 + @sizeOf(Signature);

pub fn encodeHybrid(signature: *const Signature, output: *[hybrid_size]u8) void {
    output[0] = hybrid_suite;
    output[1..].* = signature.*;
}

pub const Authority = struct {
    transcript: Transcript,
    public: *const PublicKey,
};

fn signatureBytes(input: []const u8) !*const Signature {
    if (input.len == 0) return error.CheckpointProofDowngrade;
    if (input.len != hybrid_size or input[0] != hybrid_suite) return error.InvalidCheckpointProof;
    return input[1..][0..@sizeOf(Signature)];
}

/// Live checkpoint traffic always binds the independently verified
/// Ed25519 proof to the enrolled ML-DSA-87 verifier.
pub fn verifyExtension(input: []const u8, authority: Authority) !void {
    try verify(authority.transcript, authority.public, try signatureBytes(input));
}

/// Validate against the root-key fingerprint enrolled in metadata. The
/// caller must check the current metadata floor before accepting any suite.
fn verify(transcript: Transcript, public: *const PublicKey, signature: *const Signature) !void {
    if (std.mem.allEqual(u8, &transcript.recipient_key_id, 0)) return error.InvalidCheckpointVerifier;
    try verifyEnrolled(transcript.sender_key_id, public, &transcript.digest(), transcript.purpose.family(), signature);
}

fn verifyEnrolled(expected: KeyId, public: *const PublicKey, message: *const RouteDigest, family: Family, signature: *const Signature) !void {
    family.verifyEnrolled(expected, public, message, signature) catch |err| switch (err) {
        error.RootVerifierMismatch => return error.InvalidCheckpointVerifier,
        else => return err,
    };
}

pub const activation_context = Family.raft_checkpoint_policy_activation.context();

/// Activation voters sign the same cut with both keys. Keep this domain
/// separate from the route extension that commits to a classical signature.
pub fn verifyActivation(expected: KeyId, public: *const PublicKey, classical_key: [32]u8, message: *const RouteDigest, classical_signature: ClassicalSignature, pq: *const Signature) !void {
    try root_signing.verify(classical_key, message, classical_signature);
    try verifyEnrolled(expected, public, message, .raft_checkpoint_policy_activation, pq);
}

pub const keyId = root_signing.pqKeyId;

test "managed checkpoint proof rejects malformed and downgraded suites" {
    const t = std.testing;
    try t.expectError(error.CheckpointProofDowngrade, signatureBytes(""));
    try t.expectError(error.InvalidCheckpointProof, signatureBytes(&.{1}));
    try t.expectError(error.InvalidCheckpointProof, signatureBytes(&.{2}));
    var encoded: [hybrid_size]u8 = @splat(0);
    encoded[0] = hybrid_suite + 1;
    try t.expectError(error.InvalidCheckpointProof, signatureBytes(&encoded));
}

test "managed checkpoint proof binds both enrollments and the exact route proof" {
    const t = std.testing;
    const sender = try MLDSA87.KeyPair.generateDeterministic(@splat(7));
    const recipient = try MLDSA87.KeyPair.generateDeterministic(@splat(8));
    const public = sender.public_key.toBytes();
    const other = recipient.public_key.toBytes();
    const transcript: Transcript = .{
        .purpose = .checkpoint_offer,
        .sender_key_id = keyId(&public),
        .recipient_key_id = keyId(&other),
        .route_digest = routeDigest(.checkpoint_offer, &.{ "cohort", "channel", "checkpoint" }),
        .classical_signature = @splat(10),
    };
    const signature = (try sender.signWithContext(&transcript.digest(), null, transcript.purpose.context())).toBytes();
    var encoded: [hybrid_size]u8 = undefined;
    encodeHybrid(&signature, &encoded);
    const enrolled: Authority = .{ .transcript = transcript, .public = &public };
    try verifyExtension(&encoded, enrolled);
    try t.expectError(error.CheckpointProofDowngrade, verifyExtension("", enrolled));
    try t.expectError(error.InvalidCheckpointVerifier, verifyExtension(&encoded, .{ .transcript = transcript, .public = &other }));

    var changed = enrolled;
    changed.transcript.purpose = .snapshot_grant;
    try t.expectError(error.SignatureVerificationFailed, verifyExtension(&encoded, changed));
    changed = enrolled;
    changed.transcript.recipient_key_id = keyId(&public);
    try t.expectError(error.SignatureVerificationFailed, verifyExtension(&encoded, changed));
    changed = enrolled;
    changed.transcript.route_digest = routeDigest(.checkpoint_offer, &.{ "cohort", "channel", "other-checkpoint" });
    try t.expectError(error.SignatureVerificationFailed, verifyExtension(&encoded, changed));
    changed = enrolled;
    changed.transcript.classical_signature[0] ^= 1;
    try t.expectError(error.SignatureVerificationFailed, verifyExtension(&encoded, changed));
}

test "managed checkpoint route digest preserves field boundaries" {
    const t = std.testing;
    const first = routeDigest(.snapshot_request, &.{ "a", "bc" });
    try t.expect(!std.mem.eql(u8, &first, &routeDigest(.snapshot_request, &.{ "ab", "c" })));
    try t.expect(!std.mem.eql(u8, &first, &routeDigest(.snapshot_request, &.{ "a", "bc", "" })));
    try t.expect(!std.mem.eql(u8, &first, &routeDigest(.capability_request, &.{ "a", "bc" })));
}

test "managed checkpoint proof registry preserves the deployed route and activation domains" {
    try std.testing.expectEqualStrings("antfly/raft/membership-barrier-request/v1/ml-dsa-87", Purpose.membership_barrier_request.context());
    try std.testing.expectEqualStrings("antfly/raft/membership-barrier-response/v1/ml-dsa-87", Purpose.membership_barrier_response.context());
    try std.testing.expectEqualStrings("antfly/raft/cohort/open/v2/ml-dsa-87", Purpose.cohort_open.context());
    try std.testing.expectEqualStrings("antfly/raft/cohort/accept/v2/ml-dsa-87", Purpose.cohort_accept.context());
    try std.testing.expectEqualStrings("antfly/raft/cohort/batch/v2/ml-dsa-87", Purpose.cohort_batch.context());
    try std.testing.expectEqualStrings("antfly/raft/checkpoint-offer/v2/ml-dsa-87", Purpose.checkpoint_offer.context());
    try std.testing.expectEqualStrings("antfly/raft/checkpoint-activation-request/v1/ml-dsa-87", Purpose.checkpoint_activation_request.context());
    try std.testing.expectEqualStrings("antfly/raft/rotation-readiness-request/v1/ml-dsa-87", Purpose.rotation_readiness_request.context());
    try std.testing.expectEqualStrings("antfly/raft/rotation-readiness-response/v1/ml-dsa-87", Purpose.rotation_readiness_response.context());
    try std.testing.expectEqualStrings("antfly/raft/snapshot-request/v2/ml-dsa-87", Purpose.snapshot_request.context());
    try std.testing.expectEqualStrings("antfly/raft/snapshot-grant/v2/ml-dsa-87", Purpose.snapshot_grant.context());
    try std.testing.expectEqualStrings("antfly/raft/snapshot-upload/v1/ml-dsa-87", Purpose.snapshot_upload.context());
    try std.testing.expectEqualStrings("antfly/raft/snapshot-publication/v2/ml-dsa-87", Purpose.snapshot_publication.context());
    try std.testing.expectEqualStrings("antfly/raft/snapshot-receipt/v2/ml-dsa-87", Purpose.snapshot_receipt.context());
    try std.testing.expectEqualStrings("antfly/raft/checkpoint-capability-request/v2/ml-dsa-87", Purpose.capability_request.context());
    try std.testing.expectEqualStrings("antfly/raft/checkpoint-capability-response/v2/ml-dsa-87", Purpose.capability_response.context());
    try std.testing.expectEqualStrings("antfly/raft/checkpoint-policy-activation/v1/ml-dsa-87", activation_context);
}
