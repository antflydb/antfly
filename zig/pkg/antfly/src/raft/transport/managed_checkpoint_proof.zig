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

    pub fn context(self: Purpose) []const u8 {
        return switch (self) {
            .cohort_open => "antfly/raft/cohort/open/v2/ml-dsa-87",
            .cohort_accept => "antfly/raft/cohort/accept/v2/ml-dsa-87",
            .cohort_batch => "antfly/raft/cohort/batch/v2/ml-dsa-87",
            .checkpoint_offer => "antfly/raft/checkpoint-offer/v2/ml-dsa-87",
            .checkpoint_activation_request => "antfly/raft/checkpoint-activation-request/v1/ml-dsa-87",
            .rotation_readiness_request => "antfly/raft/rotation-readiness-request/v1/ml-dsa-87",
            .rotation_readiness_response => "antfly/raft/rotation-readiness-response/v1/ml-dsa-87",
            .snapshot_request => "antfly/raft/snapshot-request/v2/ml-dsa-87",
            .snapshot_grant => "antfly/raft/snapshot-grant/v2/ml-dsa-87",
            .snapshot_publication => "antfly/raft/snapshot-publication/v2/ml-dsa-87",
            .snapshot_receipt => "antfly/raft/snapshot-receipt/v2/ml-dsa-87",
            .capability_request => "antfly/raft/checkpoint-capability-request/v2/ml-dsa-87",
            .capability_response => "antfly/raft/checkpoint-capability-response/v2/ml-dsa-87",
        };
    }
};

const hybrid_suite: u8 = 2;

pub const Floor = enum {
    legacy_allowed,
    mldsa87_required,
};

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

/// An empty extension is the original Ed25519 wire format. The route must
/// separately verify its Ed25519 proof and load the current retained floor.
/// A hybrid extension is always authenticated, even during the rolling upgrade.
pub fn verifyExtension(input: []const u8, floor: Floor, enrolled: ?Authority) !void {
    if (input.len == 0) {
        if (floor == .mldsa87_required) return error.CheckpointProofDowngrade;
        return;
    }
    if (input.len != hybrid_size or input[0] != hybrid_suite)
        return error.InvalidCheckpointProof;
    const authority = enrolled orelse return error.InvalidCheckpointVerifier;
    try verify(authority.transcript, authority.public, input[1..][0..@sizeOf(Signature)]);
}

/// Validate against the root-key fingerprint enrolled in metadata. The
/// caller must check the current metadata floor before accepting any suite.
fn verify(transcript: Transcript, public: *const PublicKey, signature: *const Signature) !void {
    if (!std.crypto.timing_safe.eql(KeyId, transcript.sender_key_id, keyId(public)) or
        std.mem.allEqual(u8, &transcript.recipient_key_id, 0))
        return error.InvalidCheckpointVerifier;
    try root_signing.verifyPq(public, &transcript.digest(), transcript.purpose.context(), signature);
}

pub const keyId = root_signing.pqKeyId;

test "managed checkpoint proof rejects malformed and downgraded suites" {
    const t = std.testing;
    try verifyExtension("", .legacy_allowed, null);
    try t.expectError(error.CheckpointProofDowngrade, verifyExtension("", .mldsa87_required, null));
    try t.expectError(error.InvalidCheckpointProof, verifyExtension(&.{1}, .legacy_allowed, null));
    try t.expectError(error.InvalidCheckpointProof, verifyExtension(&.{2}, .mldsa87_required, null));
    var encoded: [hybrid_size]u8 = @splat(0);
    encoded[0] = hybrid_suite;
    try t.expectError(error.InvalidCheckpointVerifier, verifyExtension(&encoded, .legacy_allowed, null));
    encoded[0] = hybrid_suite + 1;
    try t.expectError(error.InvalidCheckpointProof, verifyExtension(&encoded, .legacy_allowed, null));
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
    try verifyExtension(&encoded, .mldsa87_required, enrolled);
    try verifyExtension(&encoded, .legacy_allowed, enrolled);
    try t.expectError(error.InvalidCheckpointVerifier, verifyExtension(&encoded, .mldsa87_required, .{ .transcript = transcript, .public = &other }));

    var changed = enrolled;
    changed.transcript.purpose = .snapshot_grant;
    try t.expectError(error.SignatureVerificationFailed, verifyExtension(&encoded, .mldsa87_required, changed));
    changed = enrolled;
    changed.transcript.recipient_key_id = keyId(&public);
    try t.expectError(error.SignatureVerificationFailed, verifyExtension(&encoded, .mldsa87_required, changed));
    changed = enrolled;
    changed.transcript.route_digest = routeDigest(.checkpoint_offer, &.{ "cohort", "channel", "other-checkpoint" });
    try t.expectError(error.SignatureVerificationFailed, verifyExtension(&encoded, .mldsa87_required, changed));
    changed = enrolled;
    changed.transcript.classical_signature[0] ^= 1;
    try t.expectError(error.SignatureVerificationFailed, verifyExtension(&encoded, .legacy_allowed, changed));
}

test "managed checkpoint route digest preserves field boundaries" {
    const t = std.testing;
    const first = routeDigest(.snapshot_request, &.{ "a", "bc" });
    try t.expect(!std.mem.eql(u8, &first, &routeDigest(.snapshot_request, &.{ "ab", "c" })));
    try t.expect(!std.mem.eql(u8, &first, &routeDigest(.snapshot_request, &.{ "a", "bc", "" })));
    try t.expect(!std.mem.eql(u8, &first, &routeDigest(.capability_request, &.{ "a", "bc" })));
}
