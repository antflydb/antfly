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

//! Hybrid authorization for one immutable checkpoint read. A short token
//! travels with chunks and the signed receipt is retained for cutover.
const std = @import("std");
const proof = @import("managed_checkpoint_proof.zig");
const capability = @import("managed_checkpoint_read_capability.zig");

pub const Context = struct {
    scope: capability.Scope,
    donor_public: *const proof.PublicKey,
    recipient_public: *const proof.PublicKey,

    pub fn request(self: Context, capsule: []const u8, classical: proof.ClassicalSignature) proof.Transcript {
        return self.transcript(.snapshot_request, &.{capsule}, classical);
    }

    pub fn grant(self: Context, challenge: *const [32]u8, token: *const capability.Header, classical: proof.ClassicalSignature) proof.Transcript {
        return self.transcript(.snapshot_grant, &.{ challenge, token }, classical);
    }

    /// Expiry is enforced by the donor when it serves bytes. Cutover checks
    /// the receipt against current authority without using the donor's clock.
    pub fn receipt(self: Context, classical: proof.ClassicalSignature) proof.Transcript {
        return self.transcript(.snapshot_receipt, &.{}, classical);
    }

    /// The recipient authorizes publication of this exact donor receipt.
    /// Both proofs remain local evidence for rechecking the cut at activation.
    pub fn publication(self: Context, classical: proof.ClassicalSignature, donor_receipt: *const proof.ClassicalSignature, donor_extension: *const [proof.hybrid_size]u8) proof.Transcript {
        return self.transcript(.snapshot_publication, &.{ donor_receipt, donor_extension }, classical);
    }

    pub fn verifyPublication(self: Context, classical: proof.ClassicalSignature, donor_receipt: *const proof.ClassicalSignature, donor_extension: *const [proof.hybrid_size]u8, extension: []const u8) !void {
        try proof.verifyExtension(extension, .{
            .transcript = self.publication(classical, donor_receipt, donor_extension),
            .public = self.recipient_public,
        });
    }

    pub fn upload(self: Context, classical: proof.ClassicalSignature) proof.Transcript {
        return self.transcript(.snapshot_upload, &.{}, classical);
    }

    pub fn verifyUpload(self: Context, classical: proof.ClassicalSignature, extension: []const u8) !void {
        try proof.verifyExtension(extension, .{ .transcript = self.upload(classical), .public = self.donor_public });
    }

    pub fn probeRequest(self: Context, capsule: []const u8, classical: proof.ClassicalSignature) proof.Transcript {
        return self.transcript(.capability_request, &.{capsule}, classical);
    }

    pub fn probeResponse(self: Context, challenge: *const [32]u8, classical: proof.ClassicalSignature) proof.Transcript {
        return self.transcript(.capability_response, &.{challenge}, classical);
    }

    pub fn verifyProbe(self: Context, transcript_value: proof.Transcript, extension: []const u8) !void {
        const public = switch (transcript_value.purpose) {
            .capability_request => self.donor_public,
            .capability_response => self.recipient_public,
            else => return error.InvalidCheckpointProof,
        };
        try proof.verifyExtension(extension, .{ .transcript = transcript_value, .public = public });
    }

    fn transcript(self: Context, purpose: proof.Purpose, fields: []const []const u8, classical: proof.ClassicalSignature) proof.Transcript {
        const scope_digest = self.scope.digest();
        const details = proof.routeDigest(purpose, fields);
        const requesting = purpose == .snapshot_request or purpose == .snapshot_publication or purpose == .capability_response;
        return .{
            .purpose = purpose,
            .sender_key_id = if (requesting) self.scope.recipient.key_id else self.scope.donor.key_id,
            .recipient_key_id = if (requesting) self.scope.donor.key_id else self.scope.recipient.key_id,
            .route_digest = proof.routeDigest(purpose, &.{ &scope_digest, &details }),
            .classical_signature = classical,
        };
    }

    pub fn verifyRequest(self: Context, capsule: []const u8, classical: proof.ClassicalSignature, extension: []const u8) !void {
        try proof.verifyExtension(extension, .{ .transcript = self.request(capsule, classical), .public = self.recipient_public });
    }

    pub fn verifyGrant(self: Context, challenge: *const [32]u8, token: *const capability.Header, classical: proof.ClassicalSignature, extension: []const u8) !void {
        try proof.verifyExtension(extension, .{ .transcript = self.grant(challenge, token, classical), .public = self.donor_public });
    }

    pub fn verifyReceipt(self: Context, classical: proof.ClassicalSignature, extension: []const u8) !void {
        try proof.verifyExtension(extension, .{ .transcript = self.receipt(classical), .public = self.donor_public });
    }
};

test "managed checkpoint grant binds the request, token, and final receipt" {
    const t = std.testing;
    const donor = try proof.MLDSA87.KeyPair.generateDeterministic(@splat(4));
    const recipient = try proof.MLDSA87.KeyPair.generateDeterministic(@splat(5));
    const donor_public = donor.public_key.toBytes();
    const recipient_public = recipient.public_key.toBytes();
    const ctx: Context = .{
        .scope = .{
            .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
            .data_group = 21,
            .leader_term = 8,
            .policy_revision = 35,
            .cohort = @splat(7),
            .generation = @splat(8),
            .key_scope = @splat(9),
            .donor = .{ .node = 1, .store = 11, .physical_root = 19, .key_id = proof.keyId(&donor_public) },
            .recipient = .{ .node = 2, .store = 31, .physical_root = 71, .key_id = proof.keyId(&recipient_public) },
        },
        .donor_public = &donor_public,
        .recipient_public = &recipient_public,
    };
    const capsule = "authenticated secret challenge";
    const classical: proof.ClassicalSignature = @splat(6);
    const request = ctx.request(capsule, classical);
    const request_signature = (try recipient.signWithContext(&request.digest(), null, request.purpose.context())).toBytes();
    var encoded_request: [proof.hybrid_size]u8 = undefined;
    proof.encodeHybrid(&request_signature, &encoded_request);
    try ctx.verifyRequest(capsule, classical, &encoded_request);
    try t.expectError(error.CheckpointProofDowngrade, ctx.verifyRequest(capsule, classical, ""));
    try t.expectError(error.SignatureVerificationFailed, ctx.verifyRequest("changed capsule", classical, &encoded_request));

    const challenge: [32]u8 = @splat(1);
    var issuer: capability.Issuer = .{ .key = @splat(3) };
    defer issuer.deinit();
    const token = try issuer.issue(ctx.scope, 30, 5);
    const grant = ctx.grant(&challenge, &token, classical);
    const grant_signature = (try donor.signWithContext(&grant.digest(), null, grant.purpose.context())).toBytes();
    var encoded_grant: [proof.hybrid_size]u8 = undefined;
    proof.encodeHybrid(&grant_signature, &encoded_grant);
    try ctx.verifyGrant(&challenge, &token, classical, &encoded_grant);
    try issuer.verify(&token, ctx.scope, 34);
    const replacement = try issuer.issue(ctx.scope, 31, 5);
    try t.expectError(error.SignatureVerificationFailed, ctx.verifyGrant(&challenge, &replacement, classical, &encoded_grant));

    const receipt = ctx.receipt(classical);
    const receipt_signature = (try donor.signWithContext(&receipt.digest(), null, receipt.purpose.context())).toBytes();
    var encoded_receipt: [proof.hybrid_size]u8 = undefined;
    proof.encodeHybrid(&receipt_signature, &encoded_receipt);
    try ctx.verifyReceipt(classical, &encoded_receipt);
    try t.expectError(error.SignatureVerificationFailed, ctx.verifyReceipt(classical, &encoded_grant));
    try t.expectError(error.ExpiredCheckpointCapability, issuer.verify(&token, ctx.scope, 35));
    var changed = ctx;
    changed.scope.policy_revision += 1;
    try t.expectError(error.SignatureVerificationFailed, changed.verifyReceipt(classical, &encoded_receipt));
    const publication = ctx.publication(classical, &classical, &encoded_receipt);
    const publication_signature = (try recipient.signWithContext(&publication.digest(), null, publication.purpose.context())).toBytes();
    var encoded_publication: [proof.hybrid_size]u8 = undefined;
    proof.encodeHybrid(&publication_signature, &encoded_publication);
    try ctx.verifyPublication(classical, &classical, &encoded_receipt, &encoded_publication);
    try t.expectError(error.CheckpointProofDowngrade, ctx.verifyPublication(classical, &classical, &encoded_receipt, ""));
    try t.expectError(error.SignatureVerificationFailed, ctx.verifyPublication(classical, &classical, &encoded_grant, &encoded_publication));
    try t.expectError(error.SignatureVerificationFailed, ctx.verifyPublication(classical, &classical, &encoded_receipt, &encoded_request));
    try t.expectError(error.SignatureVerificationFailed, changed.verifyPublication(classical, &classical, &encoded_receipt, &encoded_publication));
    const probe_request = ctx.probeRequest(capsule, classical);
    const probe_response = ctx.probeResponse(&challenge, classical);
    const donor_signature = (try donor.signWithContext(&probe_request.digest(), null, probe_request.purpose.context())).toBytes();
    const recipient_signature = (try recipient.signWithContext(&probe_response.digest(), null, probe_response.purpose.context())).toBytes();
    {
        var extension: [proof.hybrid_size]u8 = undefined;
        proof.encodeHybrid(&donor_signature, &extension);
        try ctx.verifyProbe(probe_request, &extension);
        try t.expectError(error.SignatureVerificationFailed, ctx.verifyProbe(probe_response, &extension));
        proof.encodeHybrid(&recipient_signature, &extension);
        try ctx.verifyProbe(probe_response, &extension);
    }
}
