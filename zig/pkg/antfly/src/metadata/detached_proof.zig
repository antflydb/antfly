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

//! Detached root countersignatures. Only the transcript and enrollment
//! lookup belong to the calling adapter. Domains are registered here, never supplied by the wire.
const std = @import("std");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;

const base64 = std.base64.standard_no_pad;
pub const EncodedSignature = signing.EncodedSignature;
pub const encodeSignature = signing.encodeSignature;
pub const decodeSignature = signing.decodeSignature;

/// A retained receipt can enter a predecessor digest before the enrolled
/// verifier is available. Reject absent or noncanonical wire bytes here.
/// Admission still requires Evidence.verify with the enrolled verifier.
pub fn requireCanonicalSignature(encoded: *const ?EncodedSignature) !void {
    if (encoded.*) |*signature| {
        try validateSignatureEncoding(signature);
    } else return error.Forbidden;
}

/// Structural check only. Keep the large signature borrowed for required
/// fields as well as the optional extensions in historical wire formats.
pub fn validateSignatureEncoding(signature: *const EncodedSignature) !void {
    _ = try decodeSignature(signature);
}

fn requiredBytes(encoded: ?[]const u8) !*const EncodedSignature {
    const bytes = encoded orelse return error.Forbidden;
    if (bytes.len != @sizeOf(EncodedSignature)) return error.Forbidden;
    return bytes[0..@sizeOf(EncodedSignature)];
}

/// Borrow a variable-length receipt field before the catalog can resolve
/// its key. The catalog still verifies the original bytes against enrollment.
pub fn requireCanonicalSlice(encoded: ?[]const u8) !void {
    try validateSignatureEncoding(try requiredBytes(encoded));
}

pub const Family = enum {
    index_owner_ack,
    index_target_claim,
    index_source_closure,
    index_source_consumption,
    index_source_batch,
    index_physical_audit,
    fk_generation,
    source_apply,
    source_physical_ack,
    logical_capture_abort_fence,
    logical_capture_capacity,
    logical_capture_observation,
    logical_capture_outbox,
    logical_capture_owner,
    logical_capture_terminal,
    schema_bootstrap,
    schema_native,
    schema_preparation,
    schema_raft,
    schema_snapshot_parent,
    logical_collection,
    activation_request,
    activation_approval,
    install,
    offer,
    read,
    cohort,
    fk_ack,
    fk_page,
    boot,
    native_reporter,
    binding,
    cdc,
    restore,
    initial_child,
    cutover,
    selection,
    cancellation,
    native_proof,
    native_mount,
    native_retirement_support,
    native_retirement_applied,
    native_restore_completion,
    native_canceled_drain,
    native_retirement_drain,
    schema_source_outbox,
    agent_backup_admission,
    quepaxa_schema_replay,
    quepaxa_split_cutover,
    quepaxa_successor_readiness,
    raft_return_readiness,
    statement_owner,
    statement_copy,
    statement_freeze,
    statement_ack,
    store_root_enrollment,
    raft_cohort_open,
    raft_cohort_accept,
    raft_cohort_batch,
    raft_checkpoint_offer,
    raft_checkpoint_activation_request,
    raft_rotation_readiness_request,
    raft_rotation_readiness_response,
    raft_snapshot_request,
    raft_snapshot_grant,
    raft_snapshot_upload,
    raft_snapshot_publication,
    raft_snapshot_receipt,
    raft_capability_request,
    raft_capability_response,
    raft_checkpoint_policy_activation,
    raft_membership_barrier_request,
    raft_membership_barrier_response,
    raft_checkpoint_relay_frame,

    pub fn domain(self: Family) []const u8 {
        return switch (self) {
            .index_owner_ack => "antfly/index-build-owner-ack",
            .index_target_claim => "antfly/index-claim-delivery",
            .index_source_closure => "antfly/index-source-closure",
            .index_source_consumption => "antfly/index-source-consumption",
            .index_source_batch => "antfly/index-source-batch",
            .index_physical_audit => "antfly/index-physical-audit",
            .raft_checkpoint_relay_frame => "antfly/raft/checkpoint-relay-frame/v1/ml-dsa-87",
            .raft_membership_barrier_request => "antfly/raft/membership-barrier-request/v1/ml-dsa-87",
            .raft_membership_barrier_response => "antfly/raft/membership-barrier-response/v1/ml-dsa-87",
            .raft_cohort_open => "antfly/raft/cohort/open/v2/ml-dsa-87",
            .raft_cohort_accept => "antfly/raft/cohort/accept/v2/ml-dsa-87",
            .raft_cohort_batch => "antfly/raft/cohort/batch/v2/ml-dsa-87",
            .raft_checkpoint_offer => "antfly/raft/checkpoint-offer/v2/ml-dsa-87",
            .raft_checkpoint_activation_request => "antfly/raft/checkpoint-activation-request/v1/ml-dsa-87",
            .raft_rotation_readiness_request => "antfly/raft/rotation-readiness-request/v1/ml-dsa-87",
            .raft_rotation_readiness_response => "antfly/raft/rotation-readiness-response/v1/ml-dsa-87",
            .raft_snapshot_request => "antfly/raft/snapshot-request/v2/ml-dsa-87",
            .raft_snapshot_grant => "antfly/raft/snapshot-grant/v2/ml-dsa-87",
            .raft_snapshot_upload => "antfly/raft/snapshot-upload/v1/ml-dsa-87",
            .raft_snapshot_publication => "antfly/raft/snapshot-publication/v2/ml-dsa-87",
            .raft_snapshot_receipt => "antfly/raft/snapshot-receipt/v2/ml-dsa-87",
            .raft_capability_request => "antfly/raft/checkpoint-capability-request/v2/ml-dsa-87",
            .raft_capability_response => "antfly/raft/checkpoint-capability-response/v2/ml-dsa-87",
            .raft_checkpoint_policy_activation => "antfly/raft/checkpoint-policy-activation/v1/ml-dsa-87",
            .store_root_enrollment => "antfly/store-root-enrollment/v2/ml-dsa-87",
            .native_proof => "antfly/native-primary-readiness/receipt/v1",
            .native_mount => "antfly/native-primary-readiness/mount/v1",
            .native_retirement_support => "antfly/native-primary-retirement/support/v1",
            .native_retirement_applied => "antfly/native-primary-retirement/applied/v1",
            .native_restore_completion => "antfly/native-primary-restore/completion/v1",
            .native_canceled_drain => "antfly/native-primary-canceled-restore/drained-v1",
            .native_retirement_drain => "antfly/native-primary-retirement/drain/v1",
            .fk_generation => "antfly/fk-generation-native-receipt",
            .source_apply => "antfly/source-apply",
            .source_physical_ack => "antfly/source-physical-ack",
            .logical_capture_abort_fence => "antfly/logical-capture-abort-fence",
            .logical_capture_capacity => "antfly/logical-capture-capacity",
            .logical_capture_observation => "antfly/logical-capture-observation",
            .logical_capture_outbox => "antfly/logical-capture-outbox",
            .logical_capture_owner => "antfly/logical-capture-owner",
            .logical_capture_terminal => "antfly/logical-capture-terminal",
            .agent_backup_admission => "antfly/agent-backup-admission",
            .quepaxa_schema_replay => "antfly/schema-validation-quepaxa-replay-assignment",
            .quepaxa_split_cutover => "antfly/quepaxa-split-cutover",
            .quepaxa_successor_readiness => "antfly/quepaxa-successor-readiness",
            .raft_return_readiness => "antfly/native-raft-return-readiness",
            .statement_owner => "antfly/statement/owner",
            .statement_copy => "antfly/statement/copy",
            .statement_freeze => "antfly/statement/freeze",
            .statement_ack => "antfly/statement/ack",
            .schema_source_outbox => "antfly/schema-validation-source-outbox",
            .schema_bootstrap => "antfly/schema-validation-bootstrap",
            .schema_native => "antfly/schema-validation-native",
            .schema_preparation => "antfly/schema-validation-preparation",
            .schema_raft => "antfly/schema-validation-raft",
            .schema_snapshot_parent => "antfly/schema-validation-snapshot-parent",
            .logical_collection => "antfly/logical-collection",
            .activation_request => "antfly/managed-raft/activation-request",
            .activation_approval => "antfly/managed-raft/activation-approval",
            .install => "antfly/managed-table/accepted-install",
            .offer => "antfly/managed-table/file-reservation-offer",
            .read => "antfly/managed-table/catalog-read",
            .cohort => "antfly/managed-table/initial-cohort",
            .fk_ack => "antfly/initial-fk-retirement-ack",
            .fk_page => "antfly/initial-fk-retirement-page",
            .boot => "antfly/sql-relation-boot",
            .native_reporter => "antfly/standalone-native-reporter",
            .binding => "antfly/sql-relation-native-durable-binding",
            .cdc => "antfly/cdc-source-initialization-ready",
            .restore => "antfly/native-restore-acceptance",
            .initial_child => "antfly/initial-child-root-receipt/v1",
            .cutover => "antfly/managed-table/rotation-cutover/v2",
            .selection => "antfly/managed-table/rotation-selection/v2",
            .cancellation => "antfly/managed-table/rotation-cancellation/v2",
        };
    }

    pub fn context(self: Family) []const u8 {
        return switch (self) {
            .raft_membership_barrier_request, .raft_membership_barrier_response, .raft_checkpoint_relay_frame => self.domain(),
            .raft_cohort_open, .raft_cohort_accept, .raft_cohort_batch, .raft_checkpoint_offer, .raft_checkpoint_activation_request, .raft_rotation_readiness_request, .raft_rotation_readiness_response, .raft_snapshot_request, .raft_snapshot_grant, .raft_snapshot_upload, .raft_snapshot_publication, .raft_snapshot_receipt, .raft_capability_request, .raft_capability_response, .raft_checkpoint_policy_activation => self.domain(),
            .store_root_enrollment, .native_proof, .native_mount, .native_retirement_support, .native_retirement_applied, .native_restore_completion, .native_canceled_drain, .native_retirement_drain => self.domain(),
            inline else => |family| comptime family.domain() ++ "/mldsa87/v1",
        };
    }

    /// Binary records can carry a verifier for offline recovery. Its trust
    /// anchor must be supplied independently of the record being checked.
    pub fn signWithVerifier(self: Family, root: *const signing.PqIdentity, message: []const u8, public: *signing.PqPublicKey) !signing.PqSignature {
        return root.signWithPublic(message, self.context(), public);
    }

    pub fn verifyPinned(self: Family, pin: [32]u8, public: *const signing.PqPublicKey, message: []const u8, raw: *const signing.PqSignature) !void {
        self.verifyEnrolled(pin, public, message, raw) catch return error.Forbidden;
    }

    /// Transport distinguishes an enrollment change from an invalid signature.
    pub fn verifyEnrolled(self: Family, pin: [32]u8, public: *const signing.PqPublicKey, message: []const u8, raw: *const signing.PqSignature) !void {
        try signing.verifyPinnedPq(pin, public, message, self.context(), raw);
    }

    pub fn signRaw(self: Family, root: *const signing.PqIdentity, message: []const u8) !signing.PqSignature {
        return root.sign(message, self.context());
    }

    pub fn sign(self: Family, root: *const signing.PqIdentity, message: []const u8) !EncodedSignature {
        return encodeSignature(&try self.signRaw(root, message));
    }

    /// Borrow both inputs until verification so a large encoded signature
    /// never has to be copied into an optional result. The caller has already
    /// checked the classical proof and selected the verifier from enrollment.
    pub const Evidence = struct {
        family: Family,
        public: *const signing.PqPublicKey,
        encoded: *const EncodedSignature,

        pub fn keyId(self: Evidence) [32]u8 {
            return signing.pqKeyId(self.public);
        }

        pub fn verify(self: Evidence, message: []const u8) !void {
            try self.family.verifyRaw(self.public, message, &try decodeSignature(self.encoded));
        }
    };

    /// Neither missing input selects a historical policy. Retained readers
    /// must resolve their activation and enrollment rules before admission.
    pub fn admit(self: Family, public: ?*const signing.PqPublicKey, encoded: *const ?EncodedSignature) !Evidence {
        if (public) |key| return try self.require(key, encoded);
        return error.Forbidden;
    }

    /// Variable-length wire fields borrow the request arena. Apply the same
    /// presence and canonical encoding rules as fixed-size proof fields.
    pub fn admitSlice(self: Family, public: ?*const signing.PqPublicKey, encoded: ?[]const u8) !Evidence {
        if (public) |key| return try self.requireSlice(key, encoded);
        return error.Forbidden;
    }

    pub fn requireSlice(self: Family, public: *const signing.PqPublicKey, encoded: ?[]const u8) !Evidence {
        return self.bind(public, try requiredBytes(encoded));
    }

    pub fn require(self: Family, public: *const signing.PqPublicKey, encoded: *const ?EncodedSignature) !Evidence {
        if (encoded.*) |*signature| return self.bind(public, signature);
        return error.Forbidden;
    }

    pub fn bind(self: Family, public: *const signing.PqPublicKey, encoded: *const EncodedSignature) Evidence {
        return .{ .family = self, .public = public, .encoded = encoded };
    }

    pub fn verifyRaw(self: Family, public: *const signing.PqPublicKey, message: []const u8, raw: *const signing.PqSignature) !void {
        signing.verifyPq(public, message, self.context(), raw) catch return error.Forbidden;
    }
};

comptime {
    @setEvalBranchQuota(200000);
    const families = std.meta.tags(Family);
    for (families, 0..) |family, i| {
        const context = family.context();
        if (context.len == 0 or context.len > 255) @compileError("invalid ML-DSA context");
        for (families[0..i]) |other| {
            if (std.mem.eql(u8, context, other.context())) @compileError("duplicate ML-DSA context for " ++ @tagName(family) ++ " and " ++ @tagName(other));
        }
    }
}

test "detached proof families preserve wire domains and reject substitution" {
    try std.testing.expectError(error.Forbidden, requireCanonicalSlice(null));
    const families = comptime std.meta.tags(Family).*;
    const public = (try signing.MLDSA87.KeyPair.generateDeterministic(@splat(51))).public_key.toBytes();
    const pq: signing.PqIdentity = .{ .seed = @splat(51), .root_incarnation = 5, .key_id = signing.pqKeyId(&public) };
    inline for (families, 0..) |family, i| {
        const encoded = try family.sign(&pq, "receipt");
        const present: ?EncodedSignature = encoded;
        const absent: ?EncodedSignature = null;
        try std.testing.expectError(error.Forbidden, family.admit(null, &absent));
        try std.testing.expectError(error.Forbidden, family.admit(&public, &absent));
        try std.testing.expectError(error.Forbidden, family.admit(null, &present));
        try std.testing.expectError(error.Forbidden, family.admitSlice(null, null));
        try std.testing.expectError(error.Forbidden, family.admitSlice(&public, null));
        try std.testing.expectError(error.Forbidden, family.admitSlice(null, &encoded));
        try std.testing.expectError(error.Forbidden, family.requireSlice(&public, null));
        try std.testing.expectError(error.Forbidden, family.requireSlice(&public, encoded[1..]));
        const borrowed = try family.requireSlice(&public, &encoded);
        try std.testing.expect(borrowed.encoded == &encoded);
        const admitted = try family.admitSlice(&public, &encoded);
        try std.testing.expect(admitted.encoded == &encoded);
        const evidence = try family.admit(&public, &present);
        try std.testing.expectEqual(pq.key_id, evidence.keyId());
        try evidence.verify("receipt");
        try std.testing.expectError(error.Forbidden, families[(i + 1) % families.len].bind(&public, &encoded).verify("receipt"));
        var malformed = encoded;
        malformed[0] = '!';
        try requireCanonicalSlice(&encoded);
        try std.testing.expectError(error.Forbidden, requireCanonicalSlice(encoded[1..]));
        try std.testing.expectError(error.Forbidden, requireCanonicalSlice(&malformed));
        try std.testing.expectError(error.Forbidden, decodeSignature(&malformed));
    }
}

/// A coordinator may check a quorum before opening a catalog transaction.
/// The catalog additionally checks each verifier against the enrolled root
/// at admission and against retained enrollment during snapshot installation.
pub const ConsensusProof = struct {
    const Public = [base64.Encoder.calcSize(@sizeOf(signing.PqPublicKey))]u8;
    signature: [64]u8,
    public: Public,
    mldsa87: EncodedSignature,

    pub fn jsonStringify(self: *const ConsensusProof, writer: anytype) @TypeOf(writer.*).Error!void {
        try writer.write(.{ .signature = self.signature, .public = @as([]const u8, &self.public), .mldsa87 = @as([]const u8, &self.mldsa87) });
    }

    fn transcript(comptime family: Family, pubkey: [32]u8, pin: [32]u8, digest: [32]u8) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(family.context());
        hash.update(&pubkey);
        hash.update(&pin);
        hash.update(&digest);
        return hash.finalResult();
    }

    pub fn sign(comptime family: Family, root: signing.State, pq: *const signing.PqIdentity, digest: [32]u8) !ConsensusProof {
        if (root.root_incarnation == 0 or root.root_incarnation != pq.root_incarnation) return error.WrongReplicaRoot;
        const message = transcript(family, root.public_key, pq.key_id, digest);
        var public: signing.PqPublicKey = undefined;
        const raw = try family.signWithVerifier(pq, &message, &public);
        var proof: ConsensusProof = .{ .signature = try root.sign(&message), .public = undefined, .mldsa87 = encodeSignature(&raw) };
        _ = base64.Encoder.encode(&proof.public, &public);
        return proof;
    }

    /// A relay already has the complete enrolled verifier. Only carry the
    /// signatures over the wire and restore the key from local authority.
    pub const Detached = struct {
        signature: [64]u8,
        mldsa87: EncodedSignature,

        pub fn verifyEnrolled(self: *const Detached, comptime family: Family, classical: [32]u8, enrolled: *const signing.PqPublicKey, digest: [32]u8) !void {
            var proof: ConsensusProof = .{ .signature = self.signature, .public = undefined, .mldsa87 = self.mldsa87 };
            _ = base64.Encoder.encode(&proof.public, enrolled);
            try proof.verify(family, classical, digest);
        }
    };

    pub fn detach(self: *const ConsensusProof, enrolled: *const signing.PqPublicKey) !Detached {
        if (!self.matchesEnrollment(enrolled)) return error.StoreRootEnrollmentChanged;
        return .{ .signature = self.signature, .mldsa87 = self.mldsa87 };
    }

    pub fn keyId(self: *const ConsensusProof) ![32]u8 {
        var public: signing.PqPublicKey = undefined;
        base64.Decoder.decode(&public, &self.public) catch return error.Forbidden;
        if (!self.matchesEnrollment(&public)) return error.Forbidden;
        return signing.pqKeyId(&public);
    }

    pub fn matchesEnrollment(self: *const ConsensusProof, enrolled: *const signing.PqPublicKey) bool {
        var expected: Public = undefined;
        return std.mem.eql(u8, &self.public, base64.Encoder.encode(&expected, enrolled));
    }

    pub fn verify(self: *const ConsensusProof, comptime family: Family, classical_public: [32]u8, digest: [32]u8) !void {
        var public: signing.PqPublicKey = undefined;
        base64.Decoder.decode(&public, &self.public) catch return error.Forbidden;
        if (!self.matchesEnrollment(&public)) return error.Forbidden;
        const message = transcript(family, classical_public, signing.pqKeyId(&public), digest);
        signing.verify(classical_public, &message, self.signature) catch return error.Forbidden;
        try family.bind(&public, &self.mldsa87).verify(&message);
    }
};
