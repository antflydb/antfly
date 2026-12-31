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

//! Immutable regular UNIQUE-build plan and owned metadata admission postimage.
//! No public operation is enabled here. Admission must independently verify
//! current catalog/name authority, the complete live owner cut, capabilities
//! and conflicting lifecycle jobs before staging these records in ONE txn.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const records = local.common_topology_records;
const names = local.system_catalog_relation_names;
const domain = local.system_catalog_domain;
const manager = @import("../table_manager.zig");
const progress = local.storage_db_relational_index_publication_progress;
const candidate_mod = @import("candidate.zig");
const shape = @import("../schema_publication_shape.zig");
const lifecycle = @import("../table_lifecycle_lock.zig");
const Allocator = std.mem.Allocator;
const native_control = local.storage_db_relational_index_owner_control;
const raft_control = local.storage_db_relational_index_raft_contract;
const readers = local.common_schema_readers;
const root_enrollment = @import("../store_root_enrollment.zig");
const SignedBinding = @import("../sql/relation_lifecycle/attestation.zig").SignedBinding;
const CommandFence = @import("../../system_catalog/command_fence.zig").Fence;

fn readerRequirements(before: records.TableRecord, after: records.TableRecord) !?readers.ReaderRequirements {
    var joined: readers.ReaderFloor = .{};
    if (before.schema_reader_requirements) |requirements| joined = try joined.include(requirements);
    if (after.schema_reader_requirements) |requirements| joined = try joined.include(requirements);
    return if (joined.active()) .{ .semantic_version = joined.semantic_version, .encoding_version = joined.encoding_version } else null;
}
pub const Id = progress.Id;
pub const Digest = progress.Digest;
/// A decision selects only the already admitted immutable successor. It cannot
/// introduce a different schema, owner cohort or validation receipt.
/// Exact immutable admission identity. A job ID alone cannot resolve a lost
/// reply: the caller must retain the plan commitment and catalog incarnation.
pub const AdmissionRequest = struct {
    table_id: u64,
    id: Id,
    plan_digest: Digest,
    metadata_incarnation: [32]u8,

    pub fn validate(self: @This()) !void {
        if (self.table_id == 0 or std.mem.allEqual(u8, &self.id, 0) or
            std.mem.allEqual(u8, &self.plan_digest, 0) or std.mem.allEqual(u8, &self.metadata_incarnation, 0))
            return error.InvalidGenerationPublication;
    }
};

/// Compact observation, not permission to execute an owner operation. Absence
/// is only an observation at this read cut, never authority to retry a mutation
/// whose original proposal may still be in flight.
pub const AdmissionStatus = struct {
    pub const max_wire_bytes = 2048;
    metadata_incarnation: [32]u8,
    head: ?progress.Head = null,
    replication_pending: bool = false,

    pub fn isAdmitted(self: @This(), request: AdmissionRequest) !bool {
        try request.validate();
        if (!std.mem.eql(u8, &self.metadata_incarnation, &request.metadata_incarnation))
            return error.GenerationPublicationChanged;
        const head = self.head orelse return false;
        try head.validate();
        if (head.table_id != request.table_id or !std.mem.eql(u8, &head.plan_id, &request.id) or
            !std.mem.eql(u8, &head.plan_digest, &request.plan_digest)) return error.GenerationPublicationChanged;
        return !self.replication_pending;
    }
};

/// Public recovery is lowered to this body-bound private read only after
/// authorizing the current logical table. A handle is not read authority.
pub const StatusRequest = struct {
    guard: domain.RelationMutationGuard,
    index_name: []const u8,
    admission: AdmissionRequest,

    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        try self.admission.validate();
        if (self.guard.owner.kind != .table or self.guard.hasDefinitionIntent() or
            self.guard.owner.table_id != self.admission.table_id) return error.InvalidGenerationPublication;
        try (names.Key{ .namespace_id = 1, .name = self.index_name }).validate();
    }
};

test "relational index publication admission status binds the immutable plan and incarnation" {
    const request: AdmissionRequest = .{ .table_id = 17, .id = @splat(1), .plan_digest = @splat(2), .metadata_incarnation = @splat(3) };
    var status: AdmissionStatus = .{ .metadata_incarnation = request.metadata_incarnation };
    try std.testing.expect(!try status.isAdmitted(request));
    status.head = .{ .table_id = request.table_id, .plan_id = request.id, .plan_digest = request.plan_digest, .candidate_digest = @splat(4), .reservation_digest = @splat(5), .owner_count = 1 };
    try std.testing.expect(try status.isAdmitted(request));
    status.replication_pending = true;
    try std.testing.expect(!try status.isAdmitted(request));
    status.replication_pending = false;
    var changed = request;
    changed.plan_digest[0] ^= 1;
    try std.testing.expectError(error.GenerationPublicationChanged, status.isAdmitted(changed));
    changed = request;
    changed.id[0] ^= 1;
    try std.testing.expectError(error.GenerationPublicationChanged, status.isAdmitted(changed));
    changed = request;
    changed.metadata_incarnation[0] ^= 1;
    try std.testing.expectError(error.GenerationPublicationChanged, status.isAdmitted(changed));
    changed = request;
    changed.table_id += 1;
    try std.testing.expectError(error.GenerationPublicationChanged, status.isAdmitted(changed));
    changed.table_id = 0;
    try std.testing.expectError(error.InvalidGenerationPublication, status.isAdmitted(changed));
    const bytes = try std.json.Stringify.valueAlloc(std.testing.allocator, status, .{});
    defer std.testing.allocator.free(bytes);
    try std.testing.expect(bytes.len <= AdmissionStatus.max_wire_bytes);
}

pub const DecidePublish = struct {
    table_id: u64,
    id: Id,
    expected_revision: u64,

    pub fn validate(self: @This()) !void {
        if (self.table_id == 0 or std.mem.allEqual(u8, &self.id, 0) or self.expected_revision == 0 or
            self.expected_revision == std.math.maxInt(u64)) return error.InvalidGenerationPublication;
    }
};
pub const RootProof = @import("root_attestation.zig").Proof;

pub const CancelIdentity = struct { metadata_incarnation: [32]u8, plan_digest: Digest };

pub const CancelDecision = struct {
    table_id: u64,
    id: Id,
    expected_revision: u64,
    failure: progress.Failure,
    /// SQL cancellation binds the exact observed incarnation/commitment.
    /// Owner-failure cancellation already carries its current worker authority.
    expected: ?CancelIdentity = null,

    pub fn validate(self: @This()) !void {
        try (DecidePublish{ .table_id = self.table_id, .id = self.id, .expected_revision = self.expected_revision }).validate();
        if (self.failure == .none) return error.InvalidGenerationPublication;
        if (self.expected) |identity| if (!local.metadata_incarnation.isValid(identity.metadata_incarnation) or std.mem.allEqual(u8, &identity.plan_digest, 0)) return error.InvalidGenerationPublication;
    }
};

/// Cancellation admission is not cleanup completion or permission to lift a
/// physical fence. An unmirrored decision is never reported as confirmed.
pub const CancellationStatus = struct {
    pub const max_wire_bytes = 2048;
    head: progress.Head,
    replication_pending: bool = false,

    pub fn isCanceled(self: @This(), request: CancelDecision) !bool {
        try request.validate();
        try self.head.validate();
        if (request.expected) |identity| if (!std.mem.eql(u8, &identity.plan_digest, &self.head.plan_digest)) return error.GenerationPublicationChanged;
        if (self.head.table_id != request.table_id or !std.mem.eql(u8, &self.head.plan_id, &request.id) or
            self.head.revision < request.expected_revision) return error.GenerationPublicationChanged;
        const canceled = self.head.phase == .canceling or self.head.phase == .cancel_releasing or self.head.phase == .canceled;
        if (canceled and (self.head.failure != request.failure or self.head.revision <= request.expected_revision)) return error.GenerationPublicationChanged;
        return canceled and !self.replication_pending;
    }
};

/// Exact observation of an admitted job's irreversible decision. A metadata
/// outbox obligation withholds completion even if the local head advanced.
pub const DecisionStatus = struct {
    pub const max_wire_bytes = 2048;
    head: progress.Head,
    replication_pending: bool = false,

    pub fn isDecided(self: @This(), request: DecidePublish) !bool {
        try request.validate();
        try self.head.validate();
        if (self.head.table_id != request.table_id or !std.mem.eql(u8, &self.head.plan_id, &request.id) or
            self.head.revision < request.expected_revision) return error.GenerationPublicationChanged;
        const decided = self.head.phase == .installing or self.head.phase == .releasing or self.head.phase == .published;
        if (decided and self.head.revision <= request.expected_revision) return error.GenerationPublicationChanged;
        return decided and !self.replication_pending;
    }
};

test "relational index publication decision requires an exact nonzero job and usable revision" {
    const valid: DecidePublish = .{ .table_id = 1, .id = @splat(2), .expected_revision = 3 };
    try valid.validate();
    var invalid = valid;
    invalid.table_id = 0;
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.validate());
    invalid = valid;
    invalid.id = @splat(0);
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.validate());
    invalid = valid;
    invalid.expected_revision = 0;
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.validate());
    invalid.expected_revision = std.math.maxInt(u64);
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.validate());
}

/// Compact physical witness. The outcome is carried once in the enclosing
/// progress reply; the signature binds every field through its ready digest.
/// This is not a logical validation ACK or an installation/publication grant.
pub const SignedAudit = struct {
    outcome_digest: Digest,
    proof: RootProof,
    audit_mldsa87: ?[]const u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return hybrid_proof.Family.index_physical_audit.skipAbsent(self, field);
    }
    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("../store_root_enrollment.zig").writeFields(self, writer);
    }
    pub fn requireVerifier(self: @This(), public: ?*const signing_keys.PqPublicKey) !void {
        hybrid_proof.requireVerifier(self.audit_mldsa87, public) catch return error.InvalidIndexOwnerReceipt;
    }
    pub fn boundCommitment(self: @This(), logical: Digest) !Digest {
        return hybrid_proof.deliveryCommitment(.index_physical_audit, try self.proof.commitment(logical), self.audit_mldsa87) catch return error.InvalidIndexOwnerReceipt;
    }

    pub fn countersign(self: *@This(), a: Allocator, pq: *const signing_keys.PqIdentity) !void {
        if (self.audit_mldsa87 != null) return error.InvalidIndexOwnerReceipt;
        self.audit_mldsa87 = try hybrid_proof.signAlloc(.index_physical_audit, a, pq, self.proof, self.outcome_digest, self.outcome_digest);
    }
    pub fn verifiedDigest(self: @This(), outcome: native_control.AuditOutcome) !Digest {
        const actual = try outcome.readyDigest();
        if ((self.proof.authority == .native) != (outcome.binding.authority == .native) or !std.mem.eql(u8, &actual, &self.outcome_digest) or
            self.proof.identity.root_incarnation != outcome.audit.root_incarnation or
            !std.mem.eql(u8, &self.proof.identity.metadata_incarnation, &outcome.expected.metadata_incarnation)) return error.InvalidIndexOwnerReceipt;
        if (self.proof.authority == .native) try (NativeSigningView{ .identity = self.proof.identity, .reporter_incarnation = self.proof.reporter_incarnation, .binding_digest = self.proof.authority.native, .native_pin = self.proof.native_pin }).validate(outcome.expected.metadata_incarnation);
        hybrid_proof.verifyDelivery(.index_physical_audit, self.proof, actual, self.audit_mldsa87) catch return error.InvalidIndexOwnerReceipt;
        return actual;
    }
    pub fn commitment(self: @This(), outcome: native_control.AuditOutcome) !Digest {
        return self.boundCommitment(try self.verifiedDigest(outcome));
    }
};

test {
    _ = @import("work.zig");
    _ = @import("worker.zig");
}

/// Provenance for one actual canonical source batch. This is not a source ACK,
/// complete-stream seal, or current placement/enrollment authority.
pub const SignedSourceBatch = struct {
    binding: local.storage_db_relational_index_owner_job.Binding,
    header: local.storage_db_relational_index_owner_job.private_claims.SourceStream.Header,
    proof: RootProof,
    source_mldsa87: ?[]const u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return hybrid_proof.Family.index_source_batch.skipAbsent(self, field);
    }
    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("../store_root_enrollment.zig").writeFields(self, writer);
    }
    pub fn requireVerifier(self: @This(), public: ?*const signing_keys.PqPublicKey) !void {
        hybrid_proof.requireVerifier(self.source_mldsa87, public) catch return error.InvalidPrivateIndexClaimReceipt;
    }
    pub fn boundCommitment(self: @This(), logical: Digest) !Digest {
        return hybrid_proof.deliveryCommitment(.index_source_batch, try self.proof.commitment(logical), self.source_mldsa87) catch return error.InvalidPrivateIndexClaimReceipt;
    }

    pub fn verifyFor(self: SignedSourceBatch, read: *const native_control.SourceRead) !void {
        _ = try self.verifiedDigest(read);
    }

    /// Retain the authenticated digest across current-authority reads so an
    /// accepting transaction need not hash the complete body a second time.
    pub fn verifiedDigest(self: SignedSourceBatch, read: *const native_control.SourceRead) !Digest {
        const batch = if (read.batch) |*value| value else return error.InvalidPrivateIndexClaimReceipt;
        if ((self.proof.authority == .native) != (read.binding.authority == .native) or !std.mem.eql(u8, &try self.binding.encode(), &try read.binding.encode()) or
            !std.mem.eql(u8, &self.header.bytes, &batch.header.bytes)) return error.InvalidPrivateIndexClaimReceipt;
        if (self.proof.authority == .native) (NativeSigningView{ .identity = self.proof.identity, .reporter_incarnation = self.proof.reporter_incarnation, .binding_digest = self.proof.authority.native, .native_pin = self.proof.native_pin }).validate(self.proof.identity.metadata_incarnation) catch return error.InvalidPrivateIndexClaimReceipt;
        if (self.proof.quepaxa_prefix) |cut| {
            if (!cut.covers(try self.header.orderedPosition())) return error.InvalidPrivateIndexClaimReceipt;
        }
        const logical_digest = try read.digest();
        hybrid_proof.verifyDelivery(.index_source_batch, self.proof, logical_digest, self.source_mldsa87) catch return error.InvalidPrivateIndexClaimReceipt;
        return logical_digest;
    }

    pub fn commitment(self: SignedSourceBatch, read: *const native_control.SourceRead) !Digest {
        return self.boundCommitment(try self.verifiedDigest(read));
    }
};

/// Exact durable target delivery, not a source ACK or publication receipt.
/// Verification must additionally read current enrollment, placement, root and
/// observed cut in the transaction that will accept the delivery.
pub const SignedClaimDelivery = struct {
    outcome: native_control.DeliveredClaims,
    proof: RootProof,

    claim_mldsa87: ?[]const u8 = null,

    pub const signature_bytes = hybrid_proof.encoded_len;

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return hybrid_proof.Family.index_target_claim.skipAbsent(self, field);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try root_enrollment.writeFields(self, writer);
    }

    pub fn clone(self: @This(), a: Allocator) !@This() {
        var result = self;
        if (self.claim_mldsa87) |encoded| result.claim_mldsa87 = try a.dupe(u8, encoded);
        return result;
    }

    pub fn freeCountersignature(self: @This(), a: Allocator) void {
        if (self.claim_mldsa87) |encoded| a.free(encoded);
    }

    pub fn countersign(self: *@This(), a: Allocator, pq: *const signing_keys.PqIdentity) !void {
        if (self.claim_mldsa87 != null or self.proof.identity.root_incarnation != pq.root_incarnation) return error.InvalidPrivateIndexClaimReceipt;
        const logical = try self.outcome.deliveryDigest();
        self.claim_mldsa87 = try hybrid_proof.signAlloc(.index_target_claim, a, pq, self.proof, logical, logical);
    }

    fn verifySignatures(self: @This()) !void {
        hybrid_proof.verifyDelivery(.index_target_claim, self.proof, try self.outcome.deliveryDigest(), self.claim_mldsa87) catch return error.InvalidPrivateIndexClaimReceipt;
    }

    pub fn requireVerifier(self: @This(), public: ?*const signing_keys.PqPublicKey) !void {
        hybrid_proof.requireVerifier(self.claim_mldsa87, public) catch return error.InvalidPrivateIndexClaimReceipt;
    }

    pub fn verifyFor(self: SignedClaimDelivery, command: native_control.ClaimCommand) !void {
        try self.outcome.validateFor(command);
        if ((self.proof.authority == .native) != (self.outcome.binding.authority == .native)) return error.InvalidPrivateIndexClaimReceipt;
        if (self.proof.quepaxa_prefix) |cut| if (!cut.covers(self.outcome.position)) return error.InvalidPrivateIndexClaimReceipt;
        if (self.proof.authority == .native) (NativeSigningView{ .identity = self.proof.identity, .reporter_incarnation = self.proof.reporter_incarnation, .binding_digest = self.proof.authority.native, .native_pin = self.proof.native_pin }).validate(self.proof.identity.metadata_incarnation) catch
            return error.InvalidPrivateIndexClaimReceipt;
        try self.verifySignatures();
    }

    pub fn verifyPartition(self: SignedClaimDelivery, plan: *const local.storage_db_relational_index_owner_job.private_claims.delivery.Plan, cohort: anytype, group_index: usize) !void {
        try plan.requireTarget(cohort, group_index, self.outcome.binding);
        try self.verifyFor(.{ .binding = self.outcome.binding, .claims = try plan.groupClaims(group_index) });
    }

    pub fn commitment(self: SignedClaimDelivery) !Digest {
        const legacy = try self.proof.commitment(try self.outcome.deliveryDigest());
        return hybrid_proof.deliveryCommitment(.index_target_claim, legacy, self.claim_mldsa87) catch return error.InvalidPrivateIndexClaimReceipt;
    }

    /// Use only within a source-root-signed complete delivery statement, which
    /// authenticates the relation between this exact set and actual source rows.
    pub fn verifyRecorded(self: SignedClaimDelivery, logical_rows: usize) !void {
        try self.validateRecordedShape(logical_rows);
        try self.verifySignatures();
    }

    pub fn validateRecordedShape(self: SignedClaimDelivery, logical_rows: usize) !void {
        if (logical_rows == 0 or logical_rows > local.storage_db_relational_index_owner_job.private_claims.max_claims or
            self.outcome.claims_added > logical_rows or self.outcome.duplicate != (self.outcome.claims_added == 0) or (self.proof.authority == .native) != (self.outcome.binding.authority == .native))
            return error.InvalidPrivateIndexClaimReceipt;
        if (self.proof.quepaxa_prefix) |cut| if (!cut.covers(self.outcome.position)) return error.InvalidPrivateIndexClaimReceipt;
        if (self.proof.authority == .native) (NativeSigningView{ .identity = self.proof.identity, .reporter_incarnation = self.proof.reporter_incarnation, .binding_digest = self.proof.authority.native, .native_pin = self.proof.native_pin }).validate(self.proof.identity.metadata_incarnation) catch return error.InvalidPrivateIndexClaimReceipt;
        _ = try self.outcome.deliveryDigest();
    }
};

/// Signature verification alone is not authority. The metadata apply adapter
/// must also check the enrolled current root/reporter and exact live placement
/// in the SAME transaction as its progress CAS. Never accept a service ACK or
/// caller-supplied verification boolean in place of those reads.
const signing_keys = local.storage_db_root_signing_identity;
const hybrid_proof = @import("../hybrid_proof.zig");
pub const OwnerPqBinding = hybrid_proof.Binding;

pub const SignedReceipt = struct {
    pub const encoded_len = 512;
    receipt: progress.Receipt,
    proof: RootProof,
    quepaxa: ?QuePaxaPrefix = null,
    mldsa87: ?OwnerPqBinding = null,

    pub const QuePaxaPrefix = @import("../store_root_attestation.zig").QuePaxaPrefix;

    /// The logical action receipt remains stable if a successor re-attests it.
    /// The accepting signature also commits the exact prefix used to attest it.
    pub fn evidenceDigest(self: SignedReceipt) !Digest {
        try self.validateShape();
        const logical = try self.receipt.digest();
        const cut = self.quepaxa orelse return logical;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly:index-owner-quepaxa-prefix:v1");
        hash.update(&logical);
        hash.update(&cut.encode());
        var result: Digest = undefined;
        hash.final(&result);
        return result;
    }

    fn signOrdered(receipt: progress.Receipt, identity: @import("../store_root_enrollment.zig").Identity, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !SignedReceipt {
        var signed: SignedReceipt = .{
            .receipt = receipt,
            .proof = .{
                .identity = identity,
                .reporter_incarnation = actual.reporter_incarnation,
                .authority = .{ .raft = actual.replica_id },
                .root_generation = actual.root_generation,
                .signature = undefined,
            },
        };
        if (actual.quepaxa_prefix) |completed| {
            const cut = completed.quepaxa orelse return error.InvalidIndexOwnerReceipt;
            if (completed.applied_index != actual.completed_index or cut.configuration != actual.leader_term or
                completed.native != null or completed.incarnation != 0 or completed.term != 0)
                return error.InvalidIndexOwnerReceipt;
            signed.quepaxa = .{ .incarnation = cut.incarnation, .configuration = cut.configuration, .index = completed.applied_index, .hash = cut.prefix };
        }
        signed.proof = try signed.proof.sign(root, try signed.evidenceDigest());
        return signed;
    }

    pub fn completedPrefix(self: SignedReceipt) ?local.storage_read_consistency.ReadSafetyBarrier.FrozenProof {
        const cut = self.quepaxa orelse return null;
        return .{
            .applied_index = cut.index,
            .quepaxa = .{ .incarnation = cut.incarnation, .configuration = cut.configuration, .prefix = cut.hash },
        };
    }

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "mldsa87") and self.mldsa87 == null) or
            (std.mem.eql(u8, field, "quepaxa") and self.quepaxa == null);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try root_enrollment.writeFields(self, writer);
    }

    fn classicalCommitment(self: *const SignedReceipt) !Digest {
        return self.proof.commitment(try self.evidenceDigest());
    }

    pub fn commitment(self: *const SignedReceipt) !Digest {
        const legacy = try self.classicalCommitment();
        const binding = self.mldsa87 orelse return legacy;
        return digest(&hybrid_proof.message(.index_owner_ack, legacy, binding.key_id, binding.evidence));
    }

    pub fn requireVerifier(self: *const SignedReceipt, trusted: ?*const signing_keys.PqPublicKey) !void {
        hybrid_proof.requireBinding(self.mldsa87, trusted) catch return error.InvalidIndexOwnerReceipt;
    }

    fn validateShape(self: SignedReceipt) !void {
        self.receipt.owner.validate() catch return error.InvalidIndexOwnerReceipt;
        self.receipt.position.requireNamespace(self.receipt.owner.namespace) catch return error.InvalidIndexOwnerReceipt;
        self.proof.identity.validate() catch return error.InvalidIndexOwnerReceipt;
        if ((self.receipt.owner.authority == .native) != (self.receipt.position == .native) or
            self.proof.reporter_incarnation == 0 or self.proof.root_generation == 0 or
            std.mem.allEqual(u8, &self.receipt.candidate_digest, 0) or std.mem.allEqual(u8, &self.receipt.reservation_digest, 0) or
            std.mem.allEqual(u8, &self.receipt.evidence_digest, 0)) return error.InvalidIndexOwnerReceipt;
        if (self.proof.quepaxa_prefix != null) return error.InvalidIndexOwnerReceipt;
        if (self.receipt.owner.authority != switch (self.proof.authority) {
            .raft => progress.Authority.raft,
            .native => progress.Authority.native,
        }) return error.InvalidIndexOwnerReceipt;
        if (self.quepaxa) |cut| {
            if (self.receipt.position != .raft or self.proof.native_pin != null or
                !std.mem.eql(u8, &cut.incarnation, &self.proof.identity.metadata_incarnation) or
                cut.configuration < self.receipt.position.raft.term or cut.index < self.receipt.position.raft.index or
                std.mem.allEqual(u8, &cut.hash, 0)) return error.InvalidIndexOwnerReceipt;
        }
        if (self.proof.native_pin) |pin| {
            const namespace = self.receipt.owner.namespace;
            if (pin.table_id != namespace.table_id or pin.shard_id != namespace.shard_id or pin.range_id != namespace.range_id) return error.InvalidIndexOwnerReceipt;
        }
        switch (self.proof.authority) {
            .raft => |replica| if (replica == 0) return error.InvalidIndexOwnerReceipt,
            .native => |binding| if (std.mem.allEqual(u8, &binding, 0)) return error.InvalidIndexOwnerReceipt,
        }
    }

    pub fn verifySignature(self: SignedReceipt) !void {
        try self.validateShape();
        const logical_digest = self.evidenceDigest() catch return error.InvalidIndexOwnerReceipt;
        self.proof.verify(logical_digest) catch return error.InvalidIndexOwnerReceipt;
        // Grants carry only a reference checked against the metadata commitment.
        // ACK admission and StoredProof.decode verify the detached signature.
        if (self.mldsa87) |binding| {
            if (std.mem.allEqual(u8, &binding.key_id, 0) or std.mem.allEqual(u8, &binding.evidence, 0)) return error.InvalidIndexOwnerReceipt;
        }
    }

    /// Canonical physical representation, not an ownership grant. Admission
    /// verifies the signature/current root before staging this fixed record.
    pub const pinned_encoded_len = encoded_len + 48;
    pub const quepaxa_encoded_len = encoded_len + QuePaxaPrefix.wire_size;
    pub const Encoded = struct {
        bytes: [quepaxa_encoded_len]u8,
        len: usize,
        pub fn slice(self: *const @This()) []const u8 {
            return self.bytes[0..self.len];
        }
    };
    pub fn encode(self: SignedReceipt) ![encoded_len]u8 {
        if (self.proof.native_pin != null or self.quepaxa != null) return error.InvalidIndexOwnerReceipt;
        return self.encodeFixed();
    }
    fn encodeDurable(self: SignedReceipt) !Encoded {
        const fixed = try self.encodeFixed();
        var result: Encoded = .{ .bytes = undefined, .len = encoded_len };
        @memcpy(result.bytes[0..encoded_len], &fixed);
        if (self.proof.native_pin) |pin| {
            result.len = pinned_encoded_len;
            result.bytes[4] = 2;
            @memcpy(result.bytes[480..528], &try pin.encode());
            @memcpy(result.bytes[528..560], &digest(result.bytes[0..528]));
        } else if (self.quepaxa) |cut| {
            result.len = quepaxa_encoded_len;
            result.bytes[4] = 3;
            const end = quepaxa_encoded_len - 32;
            @memcpy(result.bytes[480..end], &cut.encode());
            @memcpy(result.bytes[end..][0..32], &digest(result.bytes[0..end]));
        }
        return result;
    }
    fn encodeFixed(self: SignedReceipt) ![encoded_len]u8 {
        try self.validateShape();
        if (self.mldsa87 != null or self.proof.identity.pq_key_id != null) return error.InvalidIndexOwnerReceipt;
        var bytes: [encoded_len]u8 = @splat(0);
        @memcpy(bytes[0..4], "AIPR");
        bytes[4] = 1;
        bytes[5] = @backingInt(self.receipt.action);
        bytes[6] = @backingInt(self.receipt.owner.authority);
        @memcpy(bytes[8..24], &self.receipt.owner.plan_id);
        @memcpy(bytes[24..56], &self.receipt.owner.plan_digest);
        std.mem.writeInt(u16, bytes[56..58], self.receipt.owner.ordinal, .little);
        for ([_]u64{ self.receipt.owner.group_id, self.receipt.owner.namespace.table_id, self.receipt.owner.namespace.shard_id, self.receipt.owner.namespace.range_id }, 0..) |value, i|
            std.mem.writeInt(u64, bytes[64 + i * 8 ..][0..8], value, .little);
        @memcpy(bytes[96..128], &self.receipt.owner.fence_digest);
        @memcpy(bytes[128..161], &try self.receipt.position.encode());
        @memcpy(bytes[168..200], &self.receipt.candidate_digest);
        @memcpy(bytes[200..232], &self.receipt.reservation_digest);
        @memcpy(bytes[232..264], &self.receipt.evidence_digest);
        @memcpy(bytes[264..296], &self.proof.identity.metadata_incarnation);
        std.mem.writeInt(u64, bytes[296..304], self.proof.identity.node_id, .little);
        std.mem.writeInt(u64, bytes[304..312], self.proof.identity.store_id, .little);
        std.mem.writeInt(u128, bytes[312..328], self.proof.identity.root_incarnation, .little);
        @memcpy(bytes[328..360], &self.proof.identity.public_key);
        std.mem.writeInt(u64, bytes[360..368], self.proof.reporter_incarnation, .little);
        bytes[368] = @backingInt(self.receipt.owner.authority);
        switch (self.proof.authority) {
            .raft => |replica| std.mem.writeInt(u64, bytes[376..384], replica, .little),
            .native => |binding| @memcpy(bytes[376..408], &binding),
        }
        std.mem.writeInt(u64, bytes[408..416], self.proof.root_generation, .little);
        @memcpy(bytes[416..480], &self.proof.signature);
        @memcpy(bytes[480..512], &digest(bytes[0..480]));
        return bytes;
    }

    pub fn decode(bytes: []const u8) !SignedReceipt {
        if (bytes.len == pinned_encoded_len or bytes.len == quepaxa_encoded_len) {
            const has_prefix = bytes.len == quepaxa_encoded_len;
            const version: u8 = if (has_prefix) 3 else 2;
            const end = bytes.len - 32;
            if (!std.mem.eql(u8, bytes[0..4], "AIPR") or bytes[4] != version or !std.mem.eql(u8, &digest(bytes[0..end]), bytes[end..])) return error.InvalidCatalogRecord;
            var legacy: [encoded_len]u8 = undefined;
            @memcpy(legacy[0..480], bytes[0..480]);
            legacy[4] = 1;
            @memcpy(legacy[480..512], &digest(legacy[0..480]));
            var value = try decodeFixed(&legacy, false);
            if (has_prefix) {
                value.quepaxa = QuePaxaPrefix.decode(bytes[480..][0..QuePaxaPrefix.wire_size]);
            } else {
                value.proof.native_pin = local.common_topology_records.RelationPersistence.PhysicalPin.decode(bytes[480..528]) catch return error.InvalidCatalogRecord;
            }
            value.verifySignature() catch return error.InvalidCatalogRecord;
            return value;
        }
        return decodeFixed(bytes, true);
    }
    fn decodeFixed(bytes: []const u8, verify: bool) !SignedReceipt {
        if (bytes.len != encoded_len or !std.mem.eql(u8, bytes[0..4], "AIPR") or bytes[4] != 1 or bytes[7] != 0 or
            !std.mem.allEqual(u8, bytes[58..64], 0) or !std.mem.allEqual(u8, bytes[161..168], 0) or
            !std.mem.allEqual(u8, bytes[369..376], 0) or !std.mem.eql(u8, &digest(bytes[0..480]), bytes[480..512])) return error.InvalidCatalogRecord;
        if (bytes[368] == @backingInt(progress.Authority.raft) and !std.mem.allEqual(u8, bytes[384..408], 0)) return error.InvalidCatalogRecord;
        const value: SignedReceipt = .{
            .receipt = .{
                .owner = .{
                    .plan_id = bytes[8..24].*,
                    .plan_digest = bytes[24..56].*,
                    .ordinal = std.mem.readInt(u16, bytes[56..58], .little),
                    .group_id = std.mem.readInt(u64, bytes[64..72], .little),
                    .namespace = .{ .table_id = std.mem.readInt(u64, bytes[72..80], .little), .shard_id = std.mem.readInt(u64, bytes[80..88], .little), .range_id = std.mem.readInt(u64, bytes[88..96], .little) },
                    .authority = std.enums.fromInt(progress.Authority, bytes[6]) orelse return error.InvalidCatalogRecord,
                    .fence_digest = bytes[96..128].*,
                },
                .action = std.enums.fromInt(progress.Action, bytes[5]) orelse return error.InvalidCatalogRecord,
                .position = local.storage_db_receipt_position.Position.decode(bytes[128..161]) catch return error.InvalidCatalogRecord,
                .candidate_digest = bytes[168..200].*,
                .reservation_digest = bytes[200..232].*,
                .evidence_digest = bytes[232..264].*,
            },
            .proof = .{
                .identity = .{ .metadata_incarnation = bytes[264..296].*, .node_id = std.mem.readInt(u64, bytes[296..304], .little), .store_id = std.mem.readInt(u64, bytes[304..312], .little), .root_incarnation = std.mem.readInt(u128, bytes[312..328], .little), .public_key = bytes[328..360].* },
                .reporter_incarnation = std.mem.readInt(u64, bytes[360..368], .little),
                .authority = switch (bytes[368]) {
                    1 => .{ .raft = std.mem.readInt(u64, bytes[376..384], .little) },
                    2 => .{ .native = bytes[376..408].* },
                    else => return error.InvalidCatalogRecord,
                },
                .root_generation = std.mem.readInt(u64, bytes[408..416], .little),
                .signature = bytes[416..480].*,
            },
        };
        if (verify) value.verifySignature() catch return error.InvalidCatalogRecord;
        return value;
    }
};
pub const max_bytes = 8 * 1024 * 1024;
pub const max_command_bytes = max_bytes + 16 * 1024;
pub const max_ack_bytes = 48 * 1024;

pub const ValidationWitness = struct {
    outcome: native_control.AuditOutcome,
    signed: SignedAudit,

    /// Consistency and signatures only. Accepting apply must independently
    /// join frozen provenance and current root authority in its transaction.
    pub fn verifyFor(self: @This(), receipt: SignedReceipt) !void {
        if (receipt.receipt.action != .validated) return error.InvalidIndexOwnerReceipt;
        try receipt.verifySignature();
        return self.verifyPhysicalAndScope(receipt);
    }
    fn verifyPhysicalAndScope(self: @This(), receipt: SignedReceipt) !void {
        const command = try self.outcome.logicalCommand();
        if (!std.meta.eql(try command.receiptAt(receipt.receipt.position), receipt.receipt)) return error.InvalidIndexOwnerReceipt;
        try (AuditEvidence{ .outcome = self.outcome, .signed = self.signed }).verifyScope(receipt);
    }
};

pub const AuditEvidence = struct {
    outcome: native_control.AuditOutcome,
    signed: SignedAudit,

    fn verifyScope(self: @This(), receipt: SignedReceipt) !void {
        // Nested physical evidence is covered by the owner's canonical ACK.
        // Never persist a second detached, independently mutable proof here.
        if (self.signed.audit_mldsa87 != null) return error.InvalidIndexOwnerReceipt;
        _ = try self.signed.verifiedDigest(self.outcome);
        if (!std.meta.eql(self.signed.proof.identity, receipt.proof.identity) or
            !std.meta.eql(self.signed.proof.authority, receipt.proof.authority) or
            self.signed.proof.reporter_incarnation != receipt.proof.reporter_incarnation or
            self.signed.proof.root_generation != receipt.proof.root_generation) return error.InvalidIndexOwnerReceipt;
    }
};

/// The installed logical cut is distinct from the original generation audit.
/// Metadata must additionally join this command to its retained validation and
/// durable publication decision, under the successor catalog's ownership.
pub const InstallationWitness = struct {
    outcome: native_control.AuditOutcome,
    command: local.storage_db_relational_index_validation.InstallCommand,
    signed: SignedAudit,

    pub fn verifyFor(self: @This(), receipt: SignedReceipt) !void {
        if (receipt.receipt.action != .installed) return error.InvalidIndexOwnerReceipt;
        try receipt.verifySignature();
        try self.verifyPhysicalAndScope(receipt);
    }
    fn verifyPhysicalAndScope(self: @This(), receipt: SignedReceipt) !void {
        try self.command.validate();
        if (!std.meta.eql(self.command.validation.command, try self.outcome.logicalCommand()) or
            !std.meta.eql(try self.command.receiptAt(receipt.receipt.position), receipt.receipt)) return error.InvalidIndexOwnerReceipt;
        try (AuditEvidence{ .outcome = self.outcome, .signed = self.signed }).verifyScope(receipt);
    }
};

/// One signature covers the complete canonical cleanup record. It is physical
/// evidence, not an independent permission to cancel or lift the source fence.
pub const CancellationWitness = struct {
    record: local.storage_db_relational_index_owner_job.Canceled,
    /// Exact metadata-retained pre-cancellation root commitment. This is a
    /// lineage join, not a caller-selected permission or a new logical cut.
    predecessor_commitment: ?Digest = null,
    pub fn verifyFor(self: @This(), signed: SignedReceipt) !void {
        try signed.verifySignature();
        try self.verifyScope(signed);
    }
    fn verifyScope(self: @This(), signed: SignedReceipt) !void {
        if (signed.receipt.action != .canceled or
            !std.meta.eql(try self.record.receipt(), signed.receipt)) return error.InvalidIndexOwnerReceipt;
        if (self.predecessor_commitment) |digest_| if (std.mem.allEqual(u8, &digest_, 0)) return error.InvalidIndexOwnerReceipt;
    }
};

pub fn cancellationPredecessorCommitment(owner: progress.OwnerState) !?Digest {
    try owner.validate();
    for ([_]progress.Action{ .validated, .reserved, .fenced }) |action| {
        if (std.mem.allEqual(u8, &owner.receipts[@backingInt(action)], 0)) continue;
        const commitment = owner.attestations[@backingInt(action)];
        if (std.mem.allEqual(u8, &commitment, 0)) return error.InvalidCatalogRecord;
        return commitment;
    }
    return null;
}

/// A replacement root cannot repeat a historical build audit after release:
/// ordinary writes are already allowed. The held owner instead verifies this
/// retained terminal record against its actual durable apply marker. Metadata
/// separately rejoins its all-owner decision and accepted predecessor receipt.
pub const TerminalRecord = union(enum) {
    release: raft_control.Release.Record,
    cancel_release: raft_control.Release.CancellationRecord,

    pub fn receipt(self: @This()) !progress.Receipt {
        return switch (self) {
            inline else => |record| record.intent.receiptAt(record.position),
        };
    }
};

/// A fixed commitment, not another copy of the large immutable predecessor.
/// Metadata reconstructs the exact canonical record from its accepted cut,
/// cohort decision and the signed terminal position before accepting this.
pub const TerminalWitness = struct {
    record_digest: Digest,

    pub fn fromRecord(record: TerminalRecord) !@This() {
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly/index-terminal-record/v1");
        switch (record) {
            .release => |value| {
                const encoded = try value.encode();
                state.update(encoded.slice());
            },
            .cancel_release => |value| state.update(&try value.encode()),
        }
        var result: @This() = undefined;
        state.final(&result.record_digest);
        return result;
    }

    /// A clean UNLOGGED restart can change the reporter without replacing
    /// the physical image. The new terminal signature must cover the exact
    /// prior hybrid attestation as well as the durable release record. An
    /// older reader expecting a Raft recovery witness rejects this digest.
    pub fn fromNativeAdoption(record: TerminalRecord, predecessor: Digest) !@This() {
        if ((try record.receipt()).position != .native or std.mem.allEqual(u8, &predecessor, 0)) return error.InvalidIndexOwnerReceipt;
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly/index-terminal-native-adoption/v1");
        state.update(&(try fromRecord(record)).record_digest);
        state.update(&predecessor);
        var result: @This() = undefined;
        state.final(&result.record_digest);
        return result;
    }

    fn requireRecord(self: @This(), record: TerminalRecord, prior: SignedReceipt, signed: SignedReceipt) !void {
        try self.verifyScope(signed);
        if (prior.proof.native_pin == null and signed.proof.native_pin == null) {
            // Ordinary replacement-root recovery uses the existing record
            // commitment. It cannot move to or from a scoped native image.
            if (!std.meta.eql(self, try fromRecord(record))) return error.IndexOwnerReceiptChanged;
            return;
        }
        const before = prior.proof;
        const after = signed.proof;
        if (before.authority != .native or after.authority != .native or before.native_pin == null or
            before.reporter_incarnation == after.reporter_incarnation or before.root_generation != after.root_generation or
            !std.meta.eql(before.identity, after.identity) or !std.meta.eql(before.authority, after.authority) or
            !std.meta.eql(before.native_pin, after.native_pin) or
            !std.mem.eql(u8, &(prior.mldsa87 orelse return error.IndexOwnerReceiptChanged).key_id, &(signed.mldsa87 orelse return error.IndexOwnerReceiptChanged).key_id) or
            !std.meta.eql(self, try fromNativeAdoption(record, try prior.commitment()))) return error.IndexOwnerReceiptChanged;
    }

    pub fn verifyFor(self: @This(), signed: SignedReceipt) !void {
        try signed.verifySignature();
        try self.verifyScope(signed);
    }
    fn verifyScope(self: @This(), signed: SignedReceipt) !void {
        if ((signed.receipt.action != .released and signed.receipt.action != .cancel_released) or std.mem.allEqual(u8, &self.record_digest, 0)) return error.InvalidIndexOwnerReceipt;
    }
};

fn requireWitnesses(signed: SignedReceipt, validation: ?ValidationWitness, installation: ?InstallationWitness, cancellation: ?CancellationWitness, terminal: ?TerminalWitness) !void {
    if ((signed.receipt.action == .validated) != (validation != null) or
        (signed.receipt.action == .installed) != (installation != null) or
        (signed.receipt.action == .canceled) != (cancellation != null)) return error.InvalidIndexOwnerReceipt;
    if (terminal != null and signed.receipt.action != .released and signed.receipt.action != .cancel_released) return error.InvalidIndexOwnerReceipt;
}

/// One retained stage record, not a second independently committed journal.
/// Native validation/installation retain mandatory bounded physical witnesses;
/// neither bare receipts nor older private witness formats are accepted.
pub const StoredProof = struct {
    pub const hybrid_magic = "AIPQ\x01\x00\x00\x00";
    const hybrid_prefix = hybrid_magic.len + hybrid_proof.encoded_len;
    const magic = "AIVP\x05\x00\x00\x00";
    bytes: [max_ack_bytes]u8,
    len: usize,
    const Witnesses = struct { validation: ?ValidationWitness, installation: ?InstallationWitness, cancellation: ?CancellationWitness, terminal: ?TerminalWitness };
    pub const Decoded = struct { signed: SignedReceipt, validation: ?ValidationWitness, installation: ?InstallationWitness = null, cancellation: ?CancellationWitness = null, terminal: ?TerminalWitness = null };

    pub fn slice(self: *const @This()) []const u8 {
        return self.bytes[0..self.len];
    }
    /// Recreate pre-activation records for historical replay tests only.
    pub fn encode(signed: SignedReceipt, validation: ?ValidationWitness, installation: ?InstallationWitness, cancellation: ?CancellationWitness, terminal: ?TerminalWitness) !@This() {
        if (!@import("builtin").is_test) @compileError("new index proof records require Ack.storedProof and ML-DSA-87");
        try requireWitnesses(signed, validation, installation, cancellation, terminal);
        if (validation) |witness| try witness.verifyFor(signed) else if (installation) |witness| try witness.verifyFor(signed) else if (cancellation) |witness| try witness.verifyFor(signed) else try signed.verifySignature();
        if (terminal) |witness| try witness.verifyScope(signed);
        if (signed.mldsa87 != null) return error.InvalidIndexOwnerReceipt;
        return encodeCanonical(signed, validation, installation, cancellation, terminal);
    }
    fn encodeCanonical(signed: SignedReceipt, validation: ?ValidationWitness, installation: ?InstallationWitness, cancellation: ?CancellationWitness, terminal: ?TerminalWitness) !StoredProof {
        var result: @This() = .{ .bytes = undefined, .len = 0 };
        const fixed = try signed.encodeDurable();
        if (validation != null or installation != null or cancellation != null or terminal != null) {
            @memcpy(result.bytes[0..8], magic);
            @memcpy(result.bytes[8..][0..fixed.len], fixed.slice());
            var writer = std.Io.Writer.fixed(result.bytes[8 + fixed.len ..]);
            std.json.Stringify.value(Witnesses{ .validation = validation, .installation = installation, .cancellation = cancellation, .terminal = terminal }, .{}, &writer) catch return error.InvalidIndexOwnerReceipt;
            result.len = 8 + fixed.len + writer.end;
        } else {
            @memcpy(result.bytes[0..fixed.len], fixed.slice());
            result.len = fixed.len;
        }
        return result;
    }
    fn receiptBytes(raw: []const u8) []const u8 {
        const inner = if (raw.len > hybrid_prefix and std.mem.startsWith(u8, raw, hybrid_magic)) raw[hybrid_prefix..] else raw;
        return if (std.mem.startsWith(u8, inner, magic)) inner[magic.len..] else inner;
    }

    pub fn hasNativePin(raw: []const u8) bool {
        const signed = receiptBytes(raw);
        return signed.len >= SignedReceipt.pinned_encoded_len and std.mem.startsWith(u8, signed, "AIPR") and signed[4] == 2;
    }

    pub fn hasQuePaxaPrefix(raw: []const u8) bool {
        const signed = receiptBytes(raw);
        return signed.len >= SignedReceipt.quepaxa_encoded_len and std.mem.startsWith(u8, signed, "AIPR") and signed[4] == 3;
    }

    pub fn decode(alloc: Allocator, raw: []const u8) !Decoded {
        if (!std.mem.startsWith(u8, raw, hybrid_magic)) return decodeClassical(alloc, raw);
        if (raw.len <= hybrid_prefix or raw.len > max_ack_bytes) return error.InvalidCatalogRecord;
        const inner = raw[hybrid_prefix..];
        var decoded = try decodeClassical(alloc, inner);
        const legacy = decoded.signed.classicalCommitment() catch return error.InvalidCatalogRecord;
        const binding = hybrid_proof.verify(.index_owner_ack, raw[hybrid_magic.len..hybrid_prefix], legacy, digest(inner)) catch return error.InvalidCatalogRecord;
        decoded.signed.mldsa87 = binding;
        decoded.signed.verifySignature() catch return error.InvalidCatalogRecord;
        return decoded;
    }
    fn decodeClassical(alloc: Allocator, raw: []const u8) !Decoded {
        if ((raw.len == SignedReceipt.encoded_len or raw.len == SignedReceipt.pinned_encoded_len or raw.len == SignedReceipt.quepaxa_encoded_len) and std.mem.eql(u8, raw[0..4], "AIPR")) {
            const signed = try SignedReceipt.decode(raw);
            requireWitnesses(signed, null, null, null, null) catch return error.InvalidCatalogRecord;
            return .{ .signed = signed, .validation = null };
        }
        if (raw.len <= 8 + SignedReceipt.encoded_len or raw.len > max_ack_bytes or !std.mem.eql(u8, raw[0..8], magic)) return error.InvalidCatalogRecord;
        const receipt_len: usize = switch (raw[12]) {
            1 => SignedReceipt.encoded_len,
            2 => SignedReceipt.pinned_encoded_len,
            3 => SignedReceipt.quepaxa_encoded_len,
            else => return error.InvalidCatalogRecord,
        };
        if (raw.len <= 8 + receipt_len) return error.InvalidCatalogRecord;
        const signed = try SignedReceipt.decode(raw[8..][0..receipt_len]);
        var parsed = record_reader.parseFromSlice(Witnesses, alloc, raw[8 + receipt_len ..], .{ .ignore_unknown_fields = false, .max_value_len = 128 }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidCatalogRecord,
        };
        defer parsed.deinit();
        // The fixed receipt decoder already verified its logical signature.
        const witnesses = parsed.value;
        requireWitnesses(signed, witnesses.validation, witnesses.installation, witnesses.cancellation, witnesses.terminal) catch return error.InvalidCatalogRecord;
        if (witnesses.validation) |witness| witness.verifyPhysicalAndScope(signed) catch return error.InvalidCatalogRecord;
        if (witnesses.installation) |witness| witness.verifyPhysicalAndScope(signed) catch return error.InvalidCatalogRecord;
        if (witnesses.cancellation) |witness| witness.verifyScope(signed) catch return error.InvalidCatalogRecord;
        if (witnesses.terminal) |witness| witness.verifyScope(signed) catch return error.InvalidCatalogRecord;
        const canonical = try encodeCanonical(signed, witnesses.validation, witnesses.installation, witnesses.cancellation, witnesses.terminal);
        if (!std.mem.eql(u8, raw, canonical.slice())) return error.InvalidCatalogRecord;
        return .{ .signed = signed, .validation = witnesses.validation, .installation = witnesses.installation, .cancellation = witnesses.cancellation, .terminal = witnesses.terminal };
    }
};
pub const max_ack_status_bytes = 8192;

/// Only use for reads or definitely-not-proposed mutations. The transport
/// outcome header takes precedence over any apparently retryable error body.
pub fn ownerAckHttpFailure(status: u16, body: []const u8) ?anyerror {
    const failures: []const anyerror = switch (status) {
        400 => &.{ error.InvalidIndexOwnerReceipt, error.InvalidGenerationPublication },
        409 => &.{ error.IndexOwnerReceiptChanged, error.GenerationPublicationChanged, error.GenerationPublicationNotFound, error.MetadataReplicationPending },
        503 => &.{error.MetadataReplicationPending},
        500 => &.{error.InvalidCatalogRecord},
        501 => &.{error.UnsupportedNativeIndexOwner},
        else => return null,
    };
    for (failures) |err| if (std.mem.eql(u8, body, @errorName(err))) return err;
    return null;
}
/// A planless, bounded owner acknowledgement. The admitted head and ordinal
/// directory, not request fields, determine the records that may change.
pub const Ack = struct {
    table_id: u64,
    expected_revision: u64,
    signed: SignedReceipt,
    validation: ?ValidationWitness = null,
    installation: ?InstallationWitness = null,
    cancellation: ?CancellationWitness = null,
    terminal: ?TerminalWitness = null,

    owner_mldsa87: ?[]const u8 = null,

    pub fn decoderVersion(self: *const Ack) u16 {
        const protocol = @import("../topology_protocol.zig");
        if (self.signed.proof.native_pin != null or
            (self.validation != null and self.validation.?.signed.proof.native_pin != null) or
            (self.installation != null and self.installation.?.signed.proof.native_pin != null))
            return protocol.index_command_fence_version;
        if (self.signed.mldsa87 != null or self.owner_mldsa87 != null) return hybrid_proof.Policy.index_publication.version();
        return if (self.signed.quepaxa != null) protocol.quepaxa_index_receipt_version else protocol.index_publication_head_version;
    }

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return hybrid_proof.Family.index_owner_ack.skipAbsent(self, field);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try root_enrollment.writeFields(self, writer);
    }

    pub fn countersign(self: *Ack, a: Allocator, pq: *const signing_keys.PqIdentity) !void {
        if (self.signed.mldsa87 != null or
            self.signed.proof.identity.root_incarnation != pq.root_incarnation) return error.InvalidIndexOwnerReceipt;
        try self.validate();
        const canonical = try StoredProof.encodeCanonical(self.signed, self.validation, self.installation, self.cancellation, self.terminal);
        if (canonical.len > max_ack_bytes - StoredProof.hybrid_prefix) return error.InvalidIndexOwnerReceipt;
        const evidence = digest(canonical.slice());
        self.owner_mldsa87 = try hybrid_proof.signAlloc(.index_owner_ack, a, pq, self.signed.proof, try self.signed.evidenceDigest(), evidence);
        self.signed.mldsa87 = .{ .key_id = pq.key_id, .evidence = evidence };
    }

    pub fn freeCountersignature(self: *const Ack, a: Allocator) void {
        if (self.owner_mldsa87) |encoded| a.free(encoded);
    }

    pub fn storedProof(self: *const Ack) !StoredProof {
        // validate also accepts the in-memory input to countersign. Only a
        // complete, verified pair may be serialized as a new durable record.
        const encoded = self.owner_mldsa87 orelse return error.InvalidIndexOwnerReceipt;
        try self.validate();
        var classical = self.signed;
        classical.mldsa87 = null;
        var result = try StoredProof.encodeCanonical(classical, self.validation, self.installation, self.cancellation, self.terminal);
        const proof_offset = StoredProof.hybrid_prefix;
        if (result.len > max_ack_bytes - proof_offset) return error.InvalidIndexOwnerReceipt;
        std.mem.copyBackwards(u8, result.bytes[proof_offset..][0..result.len], result.slice());
        @memcpy(result.bytes[0..StoredProof.hybrid_magic.len], StoredProof.hybrid_magic);
        @memcpy(result.bytes[StoredProof.hybrid_magic.len..proof_offset], encoded);
        result.len += proof_offset;
        return result;
    }

    pub fn verifyEnrolled(self: *const Ack, trusted: ?*const signing_keys.PqPublicKey) !void {
        try self.signed.requireVerifier(trusted);
        try self.validate();
    }

    pub fn validate(self: Ack) !void {
        if (self.table_id == 0 or self.signed.receipt.owner.namespace.table_id != self.table_id or
            self.expected_revision == 0 or self.expected_revision == std.math.maxInt(u64)) return error.InvalidGenerationPublication;
        try (progress.OwnerState{ .owner = self.signed.receipt.owner }).validate();
        try requireWitnesses(self.signed, self.validation, self.installation, self.cancellation, self.terminal);
        if (self.validation) |witness| try witness.verifyFor(self.signed) else if (self.installation) |witness| try witness.verifyFor(self.signed) else if (self.cancellation) |witness| try witness.verifyFor(self.signed) else try self.signed.verifySignature();
        if (self.terminal) |witness| try witness.verifyScope(self.signed);
        if (self.signed.mldsa87) |binding| {
            const encoded = self.owner_mldsa87 orelse return error.InvalidIndexOwnerReceipt;
            var classical = self.signed;
            classical.mldsa87 = null;
            const canonical = try StoredProof.encodeCanonical(classical, self.validation, self.installation, self.cancellation, self.terminal);
            const verified = hybrid_proof.verify(.index_owner_ack, encoded, try self.signed.classicalCommitment(), digest(canonical.slice())) catch return error.InvalidIndexOwnerReceipt;
            if (!std.meta.eql(binding, verified)) return error.InvalidIndexOwnerReceipt;
        } else if (self.owner_mldsa87 != null) return error.InvalidIndexOwnerReceipt;
    }

    pub fn auditEvidence(self: @This()) ?AuditEvidence {
        if (self.validation) |witness| return .{ .outcome = witness.outcome, .signed = witness.signed };
        if (self.installation) |witness| return .{ .outcome = witness.outcome, .signed = witness.signed };
        return null;
    }
};

/// Fixed-size exact receipt observation. Later owners may advance the head;
/// neither a matching revision nor a phase alone proves this receipt committed.
pub const AckStatus = struct {
    head: progress.Head,
    owner: progress.OwnerState,
    validation_digest: ?Digest = null,
    installation_digest: ?Digest = null,
    terminal_digest: ?Digest = null,
    cancellation_predecessor: ?Digest = null,
    replication_pending: bool = false,

    pub fn isAcknowledged(self: AckStatus, request: Ack) !bool {
        try request.validate();
        try self.head.validate();
        try self.owner.validate();
        for (self.owner.receipts, self.owner.attestations) |logical, physical| {
            if (!std.mem.allEqual(u8, &logical, 0) and std.mem.allEqual(u8, &physical, 0)) return error.InvalidCatalogRecord;
        }
        for (self.head.counts, 0..) |count, i| {
            const present = self.owner.flags & (@as(u8, 1) << @as(u3, @intCast(i))) != 0;
            if ((count == 0 and present) or (count == self.head.owner_count and !present)) return error.InvalidCatalogRecord;
        }
        const receipt = request.signed.receipt;
        if (self.head.table_id != request.table_id or self.head.revision < request.expected_revision or
            !std.mem.eql(u8, &self.head.plan_id, &receipt.owner.plan_id) or
            !std.mem.eql(u8, &self.head.plan_digest, &receipt.owner.plan_digest) or
            !std.mem.eql(u8, &self.head.candidate_digest, &receipt.candidate_digest) or
            !std.mem.eql(u8, &self.head.reservation_digest, &receipt.reservation_digest) or
            receipt.owner.ordinal >= self.head.owner_count or !std.meta.eql(self.owner.owner, receipt.owner)) return error.GenerationPublicationChanged;
        const stored = self.owner.receipts[@backingInt(receipt.action)];
        if (std.mem.allEqual(u8, &stored, 0)) return false;
        if (!std.mem.eql(u8, &stored, &try receipt.digest())) return error.GenerationPublicationChanged;
        const root = self.owner.attestations[@backingInt(receipt.action)];
        if (std.mem.allEqual(u8, &root, 0)) return error.InvalidCatalogRecord;
        if (request.validation) |witness| {
            const retained = self.validation_digest orelse return error.InvalidCatalogRecord;
            if (!std.mem.eql(u8, &retained, &witness.signed.outcome_digest)) return false;
        }
        if (request.installation) |witness| {
            const retained = self.installation_digest orelse return error.InvalidCatalogRecord;
            if (!std.mem.eql(u8, &retained, &witness.signed.outcome_digest)) return false;
        }
        if (request.terminal) |witness| {
            const retained = self.terminal_digest orelse return false;
            if (!std.mem.eql(u8, &retained, &witness.record_digest)) return false;
        }
        if (request.cancellation) |witness| if (!std.meta.eql(witness.predecessor_commitment, self.cancellation_predecessor)) return false;
        return !self.replication_pending and std.mem.eql(u8, &root, &try request.signed.commitment());
    }
};

pub const OwnerOperation = enum { fence, reserve, build, validate, install, release, cancel, cancel_release };
pub const CancellationControlEffect = enum { fenced, reserved };
pub const OwnerRequest = struct {
    table_id: u64,
    group_id: u64,
    id: Id,
    operation: OwnerOperation,
    projection: enum { permission, admission } = .permission,
    /// At most the destinations touched by one bounded source batch. The
    /// metadata service derives their routes; callers never supply descriptors.
    claim_groups: ?ClaimGroups = null,
    /// Trusted receiver selects its own registration. This is only a lookup
    /// key; metadata derives and verifies replica/root authority independently.
    raft_reporter: ?RaftReporter = null,

    pub fn validate(self: OwnerRequest) !void {
        if (self.table_id == 0 or self.group_id == 0 or std.mem.allEqual(u8, &self.id, 0) or
            (self.projection == .admission and self.operation != .fence and self.operation != .cancel))
            return error.InvalidGenerationPublication;
        if (self.claim_groups) |groups| {
            if (self.operation != .build or self.projection != .permission) return error.InvalidGenerationPublication;
            try groups.validate();
        }
        if (self.raft_reporter) |reporter| try reporter.validate();
    }
};

pub const RaftReporter = @import("../store_root_attestation.zig").RaftReporter;

pub const ClaimGroups = struct {
    items: []const u64,
    pub fn validate(self: ClaimGroups) !void {
        if (self.items.len > local.storage_db_relational_index_owner_job.private_claims.max_claims) return error.InvalidGenerationPublication;
        var previous: u64 = 0;
        for (self.items) |group| {
            if (group <= previous) return error.InvalidGenerationPublication;
            previous = group;
        }
    }
    pub fn jsonStringify(self: ClaimGroups, jw: anytype) !void {
        try jw.write(self.items);
    }
    pub fn jsonParse(alloc: Allocator, source: anytype, options: std.json.ParseOptions) !ClaimGroups {
        if (try source.next() != .array_begin) return error.UnexpectedToken;
        var items: std.ArrayList(u64) = .empty;
        var previous: u64 = 0;
        while (try source.peekNextTokenType() != .array_end) {
            if (items.items.len >= local.storage_db_relational_index_owner_job.private_claims.max_claims) return error.LengthMismatch;
            const group = try std.json.innerParse(u64, alloc, source, options);
            if (group <= previous) return error.UnexpectedToken;
            previous = group;
            try items.append(alloc, group);
        }
        _ = try source.next();
        return .{ .items = try items.toOwnedSlice(alloc) };
    }
};

pub const ClaimRoutes = struct {
    items: []const local.storage_db_relational_index_owner_job.private_claims.delivery.Target,
    pub fn jsonStringify(self: ClaimRoutes, jw: anytype) !void {
        try jw.write(self.items);
    }
    pub fn jsonParse(alloc: Allocator, source: anytype, options: std.json.ParseOptions) !ClaimRoutes {
        if (try source.next() != .array_begin) return error.UnexpectedToken;
        const TargetRoute = local.storage_db_relational_index_owner_job.private_claims.delivery.Target;
        var items: std.ArrayList(TargetRoute) = .empty;
        var limited = options;
        limited.max_value_len = @min(options.max_value_len orelse std.math.maxInt(usize), 33);
        while (try source.peekNextTokenType() != .array_end) {
            if (items.items.len >= local.storage_db_relational_index_owner_job.private_claims.max_claims) return error.LengthMismatch;
            const target = try record_reader.innerParse(TargetRoute, alloc, source, limited);
            if (target.start.len > 33 or target.end.len > 33) return error.LengthMismatch;
            try items.append(alloc, target);
        }
        _ = try source.next();
        return .{ .items = try items.toOwnedSlice(alloc) };
    }
};
/// Fixed-size authority observed in the permission transaction. This is not
/// enrollment or a lease: metadata independently revalidates every ACK.
pub const NativeSigningView = @import("../store_root_attestation.zig").NativeView;

/// Fixed-size enrolled reporter/placement facts from the permission read.
/// Neither this view nor a status report is a current Raft leader lease.
/// The receiver separately pins its actual leader term and physical owner root.
pub const RaftLocalScope = @import("../store_root_attestation.zig").RaftLocalScope;

pub const RaftSigningView = struct {
    identity: @import("../store_root_enrollment.zig").Identity,
    reporter_incarnation: u64,
    group_id: u64,
    namespace: local.storage_db_doc_identity.Namespace,
    replica_id: u64,
    root_generation: u64,
    reported_term: u64,
    reported_applied_index: u64,
    quepaxa_configuration: ?u64 = null,

    ack_pq_key_id: ?Digest = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "ack_pq_key_id") and self.ack_pq_key_id == null) or
            (std.mem.eql(u8, field, "quepaxa_configuration") and self.quepaxa_configuration == null);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try root_enrollment.writeFields(self, writer);
    }

    pub fn validate(self: RaftSigningView, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, owner: progress.Owner) !void {
        try owner.validate();
        self.identity.validate() catch return error.InvalidCatalogRecord;
        if (owner.authority != .raft or self.group_id != owner.group_id or !self.namespace.eql(owner.namespace) or
            self.reporter_incarnation == 0 or self.replica_id == 0 or self.root_generation == 0 or
            (if (self.quepaxa_configuration) |epoch| epoch == 0 or self.reported_term != 0 or self.reported_applied_index != 0 else self.reported_term == 0) or
            !std.mem.eql(u8, &self.identity.metadata_incarnation, &incarnation)) return error.InvalidCatalogRecord;
    }

    /// These are trusted local-host/leased-owner facts, never RPC fields.
    /// Matching a report does not pin leadership: proposal must still CAS the
    /// exact local term and cross the durable all-member capability barrier.
    pub fn requireLocal(self: RaftSigningView, actual: RaftLocalScope) !void {
        try actual.reporter.validate();
        if (actual.group_id != self.group_id or !actual.namespace.eql(self.namespace) or
            actual.reporter.node_id != self.identity.node_id or actual.reporter.store_id != self.identity.store_id or
            actual.reporter_incarnation != self.reporter_incarnation or actual.replica_id != self.replica_id or actual.replica_catalog_revision == 0 or
            actual.root_generation != self.root_generation or actual.leader_term < self.reported_term or
            actual.completed_index < self.reported_applied_index) return error.IndexOwnerReceiptChanged;
        if (self.quepaxa_configuration) |epoch| {
            const completed = actual.quepaxa_prefix orelse return error.IndexOwnerReceiptChanged;
            const cut = completed.quepaxa orelse return error.IndexOwnerReceiptChanged;
            if (cut.configuration != epoch or actual.leader_term != epoch or completed.applied_index != actual.completed_index or
                !std.mem.eql(u8, &cut.incarnation, &self.identity.metadata_incarnation)) return error.IndexOwnerReceiptChanged;
        } else if (actual.quepaxa_prefix != null) return error.IndexOwnerReceiptChanged;
    }
};

/// Root-independent logical install input derived only from metadata's retained
/// accepted validation proof. Not a physical audit, transport authentication or
/// permission to adopt a replacement root. ACK revisions do not change its ID.
pub const InstallGrant = struct {
    validation: local.storage_db_relational_index_validation.Seal,
    decision_digest: Digest,

    pub fn decisionDigest(group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head) !Digest {
        try head.validate();
        if (group == 0 or !local.metadata_incarnation.isValid(incarnation) or
            (head.phase != .installing and head.phase != .releasing and head.phase != .published)) return error.InvalidCatalogRecord;
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly/index-install-decision/v1");
        state.update(&incarnation);
        state.update(&head.plan_id);
        state.update(&head.plan_digest);
        state.update(&head.candidate_digest);
        state.update(&head.reservation_digest);
        var numbers: [24]u8 = undefined;
        std.mem.writeInt(u64, numbers[0..8], group, .little);
        std.mem.writeInt(u64, numbers[8..16], head.table_id, .little);
        std.mem.writeInt(u64, numbers[16..24], head.completion_revision, .little);
        state.update(&numbers);
        var result: Digest = undefined;
        state.final(&result);
        return result;
    }

    pub fn validateFor(self: @This(), group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState) !void {
        try owner.validate();
        const receipt = try self.validation.command.receiptAt(self.validation.position);
        const expected = self.validation.command.expected;
        if (!std.mem.eql(u8, &self.decision_digest, &try decisionDigest(group, incarnation, head)) or
            owner.owner.namespace.table_id != head.table_id or owner.owner.ordinal >= head.owner_count or
            !std.mem.eql(u8, &owner.owner.plan_id, &head.plan_id) or !std.mem.eql(u8, &owner.owner.plan_digest, &head.plan_digest) or
            head.completed_sources != head.owner_count or head.completion_revision == 0 or !owner.source_completed or
            std.mem.allEqual(u8, &owner.receipts[@backingInt(progress.Action.validated)], 0) or !std.meta.eql(receipt.owner, owner.owner) or
            !std.mem.eql(u8, &receipt.candidate_digest, &head.candidate_digest) or
            !std.mem.eql(u8, &receipt.reservation_digest, &head.reservation_digest) or
            !std.mem.eql(u8, &try receipt.digest(), &owner.receipts[@backingInt(progress.Action.validated)]) or
            !std.mem.eql(u8, &expected.metadata_incarnation, &incarnation) or
            expected.completion_revision != head.completion_revision) return error.InvalidCatalogRecord;
    }
};

/// Release is a separate all-owner decision, not permission inferred from one
/// owner's installation. Reconstruct it from metadata's exact retained cut.
/// The immutable all-owner cleanup cut is separate from the moving ACK CAS
/// revision and from source EOF (a failed build need never reach EOF).
pub fn cancellationReleaseDecisionDigest(group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head) !Digest {
    try head.validate();
    if (group == 0 or !local.metadata_incarnation.isValid(incarnation) or
        (head.phase != .cancel_releasing and head.phase != .canceled) or
        head.counts[@backingInt(progress.Action.canceled)] != head.owner_count) return error.InvalidCatalogRecord;
    var state = std.crypto.hash.Blake3.init(.{});
    state.update("antfly/index-cancellation-release-decision/v1");
    state.update(&incarnation);
    state.update(&head.plan_id);
    state.update(&head.plan_digest);
    state.update(&head.candidate_digest);
    state.update(&head.reservation_digest);
    var numbers: [27]u8 = undefined;
    std.mem.writeInt(u64, numbers[0..8], group, .little);
    std.mem.writeInt(u64, numbers[8..16], head.table_id, .little);
    std.mem.writeInt(u64, numbers[16..24], head.cancellation_revision, .little);
    std.mem.writeInt(u16, numbers[24..26], head.owner_count, .little);
    numbers[26] = @backingInt(head.failure);
    state.update(&numbers);
    var result: Digest = undefined;
    state.final(&result);
    return result;
}

pub const ReleaseGrant = struct {
    installed: local.storage_db_relational_index_validation.Installed,
    decision_digest: Digest,
    installation_proof: RootProof,
    installation_quepaxa: ?SignedReceipt.QuePaxaPrefix = null,
    predecessor_pq: ?OwnerPqBinding = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "predecessor_pq") and self.predecessor_pq == null) or
            (std.mem.eql(u8, field, "installation_quepaxa") and self.installation_quepaxa == null);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try root_enrollment.writeFields(self, writer);
    }

    pub fn decisionDigest(group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head) !Digest {
        try head.validate();
        if (group == 0 or !local.metadata_incarnation.isValid(incarnation) or
            (head.phase != .releasing and head.phase != .published) or
            head.counts[@backingInt(progress.Action.installed)] != head.owner_count) return error.InvalidCatalogRecord;
        var state = std.crypto.hash.Blake3.init(.{});
        state.update("antfly/index-release-decision/v1");
        state.update(&try InstallGrant.decisionDigest(group, incarnation, head));
        var result: Digest = undefined;
        state.final(&result);
        return result;
    }

    pub fn intent(self: @This()) @FieldType(native_control.ReleaseOutcome, "intent") {
        return .{ .installed = self.installed, .metadata_decision = self.decision_digest };
    }

    pub fn validateFor(self: @This(), group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState) !void {
        try (InstallGrant{ .validation = self.installed.command.validation, .decision_digest = self.installed.command.metadata_decision }).validateFor(group, incarnation, head, owner);
        const receipt = try self.installed.command.receiptAt(self.installed.position);
        const signed: SignedReceipt = .{ .receipt = receipt, .proof = self.installation_proof, .mldsa87 = self.predecessor_pq, .quepaxa = self.installation_quepaxa };
        signed.verifySignature() catch return error.InvalidCatalogRecord;
        if (!std.mem.eql(u8, &self.decision_digest, &try decisionDigest(group, incarnation, head)) or
            !std.mem.eql(u8, &self.installation_proof.identity.metadata_incarnation, &incarnation) or
            !std.meta.eql(receipt.owner, owner.owner) or
            !std.mem.eql(u8, &try signed.commitment(), &owner.attestations[@backingInt(progress.Action.installed)]) or
            !std.mem.eql(u8, &try receipt.digest(), &owner.receipts[@backingInt(progress.Action.installed)])) return error.InvalidCatalogRecord;
        try self.intent().validate();
    }
};

/// Shared live-apply and recovery check. Root replacement requires a distinct
/// physical recovery protocol; a release signature cannot adopt an old cut.
pub fn requireReleaseReceipt(group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState, installed: StoredProof.Decoded, signed: SignedReceipt, terminal: ?TerminalWitness) !void {
    const witness = installed.installation orelse return error.InvalidCatalogRecord;
    const grant: ReleaseGrant = .{
        .installed = .{ .command = witness.command, .position = installed.signed.receipt.position },
        .decision_digest = try ReleaseGrant.decisionDigest(group, incarnation, head),
        .installation_proof = installed.signed.proof,
        .predecessor_pq = installed.signed.mldsa87,
        .installation_quepaxa = installed.signed.quepaxa,
    };
    try grant.validateFor(group, incarnation, head, owner);
    if (!std.meta.eql(try grant.intent().receiptAt(signed.receipt.position), signed.receipt)) return error.IndexOwnerReceiptChanged;
    if (terminal) |physical| {
        return physical.requireRecord(.{ .release = .{ .intent = grant.intent(), .position = signed.receipt.position } }, installed.signed, signed);
    }
    if (!std.meta.eql(installed.signed.proof.identity, signed.proof.identity) or
        !std.meta.eql(installed.signed.proof.authority, signed.proof.authority) or
        installed.signed.proof.root_generation != signed.proof.root_generation or
        installed.signed.proof.reporter_incarnation != signed.proof.reporter_incarnation) return error.IndexOwnerReceiptChanged;
}

/// Shared live/recovery binding. Unvisited owners need no invented prior cut;
/// visited owners must either retain the original signing root or explicitly
/// rejoin its exact metadata commitment. Current enrollment/physical prefix are
/// verified independently by the accepting transaction; cleanup is not a new
/// build audit or permission to release the fence.
pub fn requireCancellationWitness(group: u64, head: progress.Head, owner: progress.OwnerState, dispatch: Dispatch, witness: CancellationWitness, signed: SignedReceipt, prior: ?StoredProof.Decoded) !void {
    if (group == 0) return error.InvalidCatalogRecord;
    try head.validate();
    try owner.validate();
    try dispatch.requireOwner(owner.owner);
    // Live apply validated the ACK; recovery decoded the signed fixed proof.
    // Rejoin immutable scope here without repeating signature verification.
    try witness.verifyScope(signed);
    if (head.phase != .canceling and head.phase != .cancel_releasing and head.phase != .canceled) return error.GenerationPublicationChanged;
    const decision: OwnerDecision = .{ .metadata_group_id = group, .metadata_incarnation = signed.proof.identity.metadata_incarnation, .head = head, .owner = owner, .disposition = .execute, .dispatch = dispatch };
    const binding = witness.record.binding;
    try decision.requireRetainedBinding(binding, owner.owner.authority);
    if (witness.record.cleanup.claim_allocation != dispatch.native_claim_allocation) return error.PrivateIndexOwnerJobChanged;
    if (prior) |accepted| {
        const previous = accepted.signed;
        if (!witness.record.cleanup.position.strictlyAfter(previous.receipt.position)) return error.IndexOwnerReceiptChanged;
        if (witness.predecessor_commitment) |commitment| {
            if (!std.mem.eql(u8, &commitment, &try previous.commitment())) return error.IndexOwnerReceiptChanged;
            // A control-stage predecessor commits the precise local physical
            // allocation as well as the plan. Adoption cannot substitute a
            // different job that merely has the same logical metadata IDs.
            if (previous.receipt.action == .fenced or previous.receipt.action == .reserved) {
                if (previous.receipt.position == .raft) {
                    const effect: raft_control.Effect = if (previous.receipt.action == .fenced) .fenced else .reserved;
                    if (!std.mem.eql(u8, &previous.receipt.evidence_digest, &try raft_control.effectEvidence(binding, effect, previous.receipt.position))) return error.PrivateIndexOwnerJobChanged;
                } else try local.storage_db_relational_index_owner_job.validateNativeReceipt(binding, if (previous.receipt.action == .fenced) .fenced else .reserved, previous.receipt.position.native, previous.receipt);
            }
        } else if (!std.meta.eql(previous.proof.identity, signed.proof.identity) or !std.meta.eql(previous.proof.authority, signed.proof.authority) or
            previous.proof.root_generation != signed.proof.root_generation or previous.proof.reporter_incarnation != signed.proof.reporter_incarnation) return error.IndexOwnerReceiptChanged;
        if (accepted.validation) |validation| if (!std.meta.eql(validation.outcome.binding, binding)) return error.PrivateIndexOwnerJobChanged;
    } else if (witness.predecessor_commitment != null) return error.IndexOwnerReceiptChanged;
}

/// Metadata's accepted cleanup cut plus the root generation that must be
/// pinned BEFORE a receiver releases anything. This is not root adoption.
pub const CancellationReleaseGrant = struct {
    canceled: local.storage_db_relational_index_owner_job.Canceled,
    decision_digest: Digest,
    cleanup_proof: RootProof,
    cleanup_quepaxa: ?SignedReceipt.QuePaxaPrefix = null,
    predecessor_pq: ?OwnerPqBinding = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "predecessor_pq") and self.predecessor_pq == null) or
            (std.mem.eql(u8, field, "cleanup_quepaxa") and self.cleanup_quepaxa == null);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try root_enrollment.writeFields(self, writer);
    }

    pub fn intent(self: @This()) @FieldType(native_control.CancellationReleaseOutcome, "intent") {
        return .{ .canceled = self.canceled, .metadata_decision = self.decision_digest };
    }

    pub fn validateFor(self: @This(), group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState) !void {
        try owner.validate();
        const receipt = try self.canceled.receipt();
        const signed: SignedReceipt = .{ .receipt = receipt, .proof = self.cleanup_proof, .mldsa87 = self.predecessor_pq, .quepaxa = self.cleanup_quepaxa };
        signed.verifySignature() catch return error.InvalidCatalogRecord;
        if (!std.mem.eql(u8, &self.cleanup_proof.identity.metadata_incarnation, &incarnation) or !std.meta.eql(receipt.owner, owner.owner) or
            !std.mem.eql(u8, &receipt.candidate_digest, &head.candidate_digest) or
            !std.mem.eql(u8, &receipt.reservation_digest, &head.reservation_digest) or
            !std.mem.eql(u8, &try receipt.digest(), &owner.receipts[@backingInt(progress.Action.canceled)]) or
            !std.mem.eql(u8, &try signed.commitment(), &owner.attestations[@backingInt(progress.Action.canceled)]) or
            !std.mem.eql(u8, &self.decision_digest, &try cancellationReleaseDecisionDigest(group, incarnation, head))) return error.InvalidCatalogRecord;
    }
};

/// Reconstruct terminal cancellation from the accepted cleanup checkpoint.
/// A signed action tag alone is not evidence of the cohort release decision.
pub fn requireCancellationReleaseReceipt(group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState, canceled: StoredProof.Decoded, signed: SignedReceipt, terminal: ?TerminalWitness) !void {
    const witness = canceled.cancellation orelse return error.InvalidCatalogRecord;
    const grant: CancellationReleaseGrant = .{ .canceled = witness.record, .cleanup_proof = canceled.signed.proof, .predecessor_pq = canceled.signed.mldsa87, .cleanup_quepaxa = canceled.signed.quepaxa, .decision_digest = try cancellationReleaseDecisionDigest(group, incarnation, head) };
    try grant.validateFor(group, incarnation, head, owner);
    if (!std.meta.eql(try grant.intent().receiptAt(signed.receipt.position), signed.receipt)) return error.IndexOwnerReceiptChanged;
    if (terminal) |physical| {
        return physical.requireRecord(.{ .cancel_release = .{ .intent = grant.intent(), .position = signed.receipt.position } }, canceled.signed, signed);
    }
    if (!std.meta.eql(canceled.signed.proof.identity, signed.proof.identity) or
        !std.meta.eql(canceled.signed.proof.authority, signed.proof.authority) or
        canceled.signed.proof.root_generation != signed.proof.root_generation or
        canceled.signed.proof.reporter_incarnation != signed.proof.reporter_incarnation) return error.IndexOwnerReceiptChanged;
}

/// Observe a terminal record under the current root, never execute an old
/// root's release decision. Only already-committed companion retirement may
/// advance under this grant; the fence-lifting effect itself stays forbidden.
pub const RaftTerminalGrant = struct {
    pub const Intent = union(enum) { release: raft_control.Release.Intent, cancel_release: raft_control.Release.CancellationIntent };
    metadata_decision: Digest,
    predecessor_proof: RootProof,
    predecessor_quepaxa: ?SignedReceipt.QuePaxaPrefix = null,
    predecessor_pq: ?OwnerPqBinding = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "predecessor_pq") and self.predecessor_pq == null) or
            (std.mem.eql(u8, field, "predecessor_quepaxa") and self.predecessor_quepaxa == null);
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try root_enrollment.writeFields(self, writer);
    }

    pub fn intent(self: @This(), retained: RaftRecoveryGrant.Retained) !Intent {
        return switch (retained) {
            .installation => |installed| .{ .release = .{ .installed = installed, .metadata_decision = self.metadata_decision } },
            .cancellation => |witness| .{ .cancel_release = .{ .canceled = witness.record, .metadata_decision = self.metadata_decision } },
            else => error.InvalidCatalogRecord,
        };
    }
    pub fn validateFor(self: @This(), group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState, retained: RaftRecoveryGrant.Retained) !void {
        switch (try self.intent(retained)) {
            .release => |value| try (ReleaseGrant{ .installed = value.installed, .decision_digest = value.metadata_decision, .installation_proof = self.predecessor_proof, .predecessor_pq = self.predecessor_pq, .installation_quepaxa = self.predecessor_quepaxa }).validateFor(group, incarnation, head, owner),
            .cancel_release => |value| try (CancellationReleaseGrant{ .canceled = value.canceled, .decision_digest = value.metadata_decision, .cleanup_proof = self.predecessor_proof, .predecessor_pq = self.predecessor_pq, .cleanup_quepaxa = self.predecessor_quepaxa }).validateFor(group, incarnation, head, owner),
        }
    }

    pub fn requireRecord(self: @This(), record: TerminalRecord, retained: RaftRecoveryGrant.Retained) !void {
        switch (try self.intent(retained)) {
            .release => |value| if (record != .release or !std.meta.eql(record.release.intent, value)) return error.IndexOwnerReceiptChanged,
            .cancel_release => |value| if (record != .cancel_release or !std.meta.eql(record.cancel_release.intent, value)) return error.IndexOwnerReceiptChanged,
        }
        _ = try record.receipt();
    }
};

pub const RaftRecoveryGrant = struct {
    /// One retained stage, not the sum of every mutually exclusive witness.
    pub const Retained = union(enum) {
        control,
        validation: local.storage_db_relational_index_validation.Seal,
        installation: local.storage_db_relational_index_validation.Installed,
        cancellation: CancellationWitness,
    };
    table_name: []const u8,
    intent: raft_control.Admission,
    accepted: SignedReceipt,
    signing: RaftSigningView,
    retained: Retained = .control,
    terminal: ?RaftTerminalGrant = null,

    pub fn init(incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState, dispatch: Dispatch, accepted: SignedReceipt, signing: RaftSigningView) !@This() {
        try dispatch.requireOwner(owner.owner);
        const result: @This() = .{ .table_name = dispatch.table_name, .intent = .{ .id = head.plan_id, .plan_digest = head.plan_digest, .owner_digest = owner.owner.fence_digest, .ordinal = owner.owner.ordinal, .fence = try privateIndexFence(dispatch.id, dispatch.owner), .candidate_digest = head.candidate_digest, .reservation_digest = head.reservation_digest }, .accepted = accepted, .signing = signing };
        try result.validateFor(incarnation, head, owner);
        return result;
    }

    pub fn initRetained(incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState, dispatch: Dispatch, retained: StoredProof.Decoded, signing: RaftSigningView) !@This() {
        try dispatch.requireOwner(owner.owner);
        var result: @This() = .{ .table_name = dispatch.table_name, .intent = .{ .id = head.plan_id, .plan_digest = head.plan_digest, .owner_digest = owner.owner.fence_digest, .ordinal = owner.owner.ordinal, .fence = try privateIndexFence(dispatch.id, dispatch.owner), .candidate_digest = head.candidate_digest, .reservation_digest = head.reservation_digest }, .accepted = retained.signed, .signing = signing };
        if (retained.validation) |witness| {
            try witness.verifyFor(retained.signed);
            result.retained = .{ .validation = .{ .command = try witness.outcome.logicalCommand(), .position = retained.signed.receipt.position } };
        }
        if (retained.installation) |witness| {
            try witness.verifyFor(retained.signed);
            result.retained = .{ .installation = .{ .command = witness.command, .position = retained.signed.receipt.position } };
        }
        if (retained.cancellation) |witness| {
            try witness.verifyFor(retained.signed);
            result.retained = .{ .cancellation = .{ .record = witness.record, .predecessor_commitment = try cancellationPredecessorCommitment(owner) } };
        }
        try result.validateFor(incarnation, head, owner);
        return result;
    }

    pub fn initTerminal(group: u64, incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState, dispatch: Dispatch, accepted: SignedReceipt, predecessor: StoredProof.Decoded, metadata_decision: Digest, signing: RaftSigningView) !@This() {
        try dispatch.requireOwner(owner.owner);
        const terminal: RaftTerminalGrant = .{ .metadata_decision = metadata_decision, .predecessor_proof = predecessor.signed.proof, .predecessor_pq = predecessor.signed.mldsa87, .predecessor_quepaxa = predecessor.signed.quepaxa };
        var result: @This() = .{ .table_name = dispatch.table_name, .intent = .{ .id = head.plan_id, .plan_digest = head.plan_digest, .owner_digest = owner.owner.fence_digest, .ordinal = owner.owner.ordinal, .fence = try privateIndexFence(dispatch.id, dispatch.owner), .candidate_digest = head.candidate_digest, .reservation_digest = head.reservation_digest }, .accepted = accepted, .signing = signing, .terminal = terminal };
        if (predecessor.installation) |witness| result.retained = .{ .installation = .{ .command = witness.command, .position = predecessor.signed.receipt.position } } else if (predecessor.cancellation) |witness| result.retained = .{ .cancellation = .{ .record = witness.record, .predecessor_commitment = try cancellationPredecessorCommitment(owner) } } else return error.InvalidCatalogRecord;
        try terminal.validateFor(group, incarnation, head, owner, result.retained);
        try result.validateFor(incarnation, head, owner);
        return result;
    }

    pub fn identity(self: @This()) raft_control.Identity {
        return (raft_control.CancellationRequest{ .cancel = self.intent }).identity();
    }
    pub fn validateFor(self: @This(), incarnation: local.metadata_incarnation.MetadataClusterIncarnation, head: progress.Head, owner: progress.OwnerState) !void {
        try self.intent.validate();
        try self.accepted.verifySignature();
        try self.signing.validate(incarnation, owner.owner);
        const action = self.accepted.receipt.action;
        if ((action != .fenced and action != .reserved and action != .validated and action != .installed and action != .canceled and action != .released and action != .cancel_released) or self.table_name.len == 0 or !std.meta.eql(self.accepted.receipt.owner, owner.owner) or
            (try owner.latestReceiptAction()) != action or !std.mem.eql(u8, &try self.accepted.receipt.digest(), &owner.receipts[@backingInt(action)]) or
            !std.mem.eql(u8, &try self.accepted.commitment(), &owner.attestations[@backingInt(action)]) or
            !std.mem.eql(u8, &self.intent.id, &head.plan_id) or !std.mem.eql(u8, &self.intent.plan_digest, &head.plan_digest) or
            !std.mem.eql(u8, &self.intent.owner_digest, &owner.owner.fence_digest) or self.intent.ordinal != owner.owner.ordinal or
            !self.intent.fence.namespace.eql(owner.owner.namespace) or self.intent.fence.owner_group_id != owner.owner.group_id or
            !std.mem.eql(u8, &self.intent.candidate_digest, &head.candidate_digest) or !std.mem.eql(u8, &self.intent.reservation_digest, &head.reservation_digest)) return error.InvalidCatalogRecord;
        switch (action) {
            .fenced, .reserved => if (self.retained != .control or self.terminal != null) return error.InvalidCatalogRecord,
            .validated => if (self.retained != .validation or self.terminal != null) return error.InvalidCatalogRecord,
            .installed, .released => if (self.retained != .installation) return error.InvalidCatalogRecord,
            .canceled, .cancel_released => if (self.retained != .cancellation) return error.InvalidCatalogRecord,
        }
        if ((action == .released or action == .cancel_released) and self.terminal == null) return error.InvalidCatalogRecord;
        const predecessor: ?progress.Receipt = switch (self.retained) {
            .control => null,
            .validation => |seal| try seal.command.receiptAt(seal.position),
            .installation => |installed| try installed.command.receiptAt(installed.position),
            .cancellation => |witness| blk: {
                if ((head.phase != .canceling and head.phase != .cancel_releasing) or !std.meta.eql(witness.predecessor_commitment, try cancellationPredecessorCommitment(owner))) return error.InvalidCatalogRecord;
                break :blk try witness.record.receipt();
            },
        };
        if (action != .released and action != .cancel_released) if (predecessor) |receipt| if (!std.meta.eql(receipt, self.accepted.receipt)) return error.InvalidCatalogRecord;
    }

    pub fn terminalIntent(self: @This()) !RaftTerminalGrant.Intent {
        return (self.terminal orelse return error.PrivateIndexRootRecoveryRequired).intent(self.retained);
    }

    /// Completion already retired this exact physical job. Verify the held
    /// owner's full retained cleanup state; never repeat a row/index audit or
    /// invent a cleanup cut merely because its original signer restarted.
    pub fn signCanceled(self: @This(), revision: u64, state: local.storage_db_relational_index_owner_job.RaftCancellationState, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        if (self.retained != .cancellation or self.accepted.receipt.action != .canceled) return error.PrivateIndexRootRecoveryRequired;
        try self.signing.requireLocal(actual);
        try state.validate(self.identity());
        const record = state.completed orelse return error.PrivateIndexCancellationPending;
        const witness = self.retained.cancellation;
        if (!std.meta.eql(record, witness.record) or !raft_control.Admission.fromBinding(record.binding).eql(self.intent)) return error.PrivateIndexOwnerJobChanged;
        const receipt = try record.receipt();
        if (!std.meta.eql(receipt, self.accepted.receipt) or receipt.position.raft.term > actual.leader_term or receipt.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const result: Ack = .{ .table_id = receipt.owner.namespace.table_id, .expected_revision = revision, .signed = try SignedReceipt.signOrdered(receipt, self.signing.identity, actual, root), .cancellation = witness };
        try result.validate();
        return result;
    }

    pub fn requireRetirementGC(self: @This(), command: raft_control.Command) !void {
        const terminal = self.terminal orelse return error.PrivateIndexRootRecoveryRequired;
        if (command != .release_gc) return error.PrivateIndexRootRecoveryRequired;
        try command.validate();
        try terminal.requireRecord(.{ .release = command.release_gc.record }, self.retained);
        if (self.accepted.receipt.action == .released and !std.meta.eql(try command.release_gc.record.intent.receiptAt(command.release_gc.record.position), self.accepted.receipt)) return error.IndexOwnerReceiptChanged;
    }

    pub fn signTerminal(self: @This(), revision: u64, record: TerminalRecord, retired: bool, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        const terminal = self.terminal orelse return error.PrivateIndexRootRecoveryRequired;
        try terminal.requireRecord(record, self.retained);
        try self.signing.requireLocal(actual);
        if (!retired) return error.GenerationRetirementPending;
        const receipt = try record.receipt();
        if (receipt.position != .raft or receipt.position.raft.term > actual.leader_term or receipt.position.raft.index > actual.completed_index or
            ((self.accepted.receipt.action == .released or self.accepted.receipt.action == .cancel_released) and !std.meta.eql(self.accepted.receipt, receipt))) return error.IndexOwnerReceiptChanged;
        const result: Ack = .{ .table_id = receipt.owner.namespace.table_id, .expected_revision = revision, .signed = try SignedReceipt.signOrdered(receipt, self.signing.identity, actual, root), .terminal = try TerminalWitness.fromRecord(record) };
        try result.validate();
        return result;
    }

    pub fn auditRequest(self: @This(), budget: local.storage_db_relational_index_jobs.Budget) !raft_control.BuildRequest {
        const seal = switch (self.retained) {
            .validation => |seal| seal,
            .installation => |installed| installed.command.validation,
            else => return error.InvalidCatalogRecord,
        };
        var result = try raft_control.BuildRequest.initRaft(self.identity(), seal.command.binding, budget);
        result.target_expectation = seal.command.expected;
        try result.validate();
        return result;
    }

    /// Only a freshly completed root-local audit plus the original retained
    /// validation/installation cut may refresh a physical stage. This grants
    /// neither a seal/install proposal nor permission to release the fence.
    pub fn signPhysical(self: @This(), revision: u64, audit: native_control.AuditOutcome, seal: ?local.storage_db_relational_index_validation.Seal, installed: ?local.storage_db_relational_index_validation.Installed, physical_root_incarnation: u128, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        try self.signing.requireLocal(actual);
        try audit.validateForRaft(try self.auditRequest(.{}));
        if (physical_root_incarnation == 0 or audit.audit.physical_root_incarnation != physical_root_incarnation or audit.audit.root_incarnation != self.signing.identity.root_incarnation) return error.IndexOwnerReceiptChanged;
        const canonical = audit.audit.canonical_position orelse return error.PrivateIndexTargetValidationRequired;
        if (canonical != .raft or canonical.raft.term > actual.leader_term or canonical.raft.index > actual.completed_index or
            self.accepted.receipt.position.raft.term > actual.leader_term or self.accepted.receipt.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const logical = try audit.logicalCommand();
        if (self.retained == .validation) {
            const accepted = self.retained.validation;
            if (installed != null or !std.meta.eql(seal orelse return error.PrivateIndexTargetValidationRequired, accepted) or !std.meta.eql(logical, accepted.command)) return error.PrivateIndexAuditScopeChanged;
        } else {
            if (self.retained != .installation) return error.InvalidCatalogRecord;
            const accepted = self.retained.installation;
            if (seal != null or !std.meta.eql(installed orelse return error.PrivateIndexTargetValidationRequired, accepted) or !std.meta.eql(logical, accepted.command.validation.command)) return error.PrivateIndexAuditScopeChanged;
        }
        const proof: RootProof = .{ .identity = self.signing.identity, .reporter_incarnation = actual.reporter_incarnation, .authority = .{ .raft = actual.replica_id }, .root_generation = actual.root_generation, .signature = undefined };
        const physical: SignedAudit = .{ .outcome_digest = try audit.readyDigest(), .proof = try proof.sign(root, try audit.readyDigest()) };
        var ack: Ack = .{ .table_id = self.accepted.receipt.owner.namespace.table_id, .expected_revision = revision, .signed = try SignedReceipt.signOrdered(self.accepted.receipt, self.signing.identity, actual, root) };
        if (self.retained == .validation) ack.validation = .{ .outcome = audit, .signed = physical } else ack.installation = .{ .outcome = audit, .command = self.retained.installation.command, .signed = physical };
        try ack.validate();
        return ack;
    }

    /// The inspection is returned by the held physical owner lease. Matching
    /// an old receipt alone never grants a mutation or invents a new apply cut.
    pub fn sign(self: @This(), revision: u64, state: local.storage_db_relational_index_owner_job.RaftCancellationState, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        try self.signing.requireLocal(actual);
        try state.validate(self.identity());
        const binding = state.binding orelse return error.PrivateIndexRootRecoveryRequired;
        if (!raft_control.Admission.fromBinding(binding).eql(self.intent)) return error.PrivateIndexOwnerJobChanged;
        const receipt = try raftControlReceipt(state, self.accepted.receipt.action);
        if (!std.meta.eql(receipt, self.accepted.receipt) or receipt.position.raft.term > actual.leader_term or receipt.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const ack: Ack = .{ .table_id = receipt.owner.namespace.table_id, .expected_revision = revision, .signed = try SignedReceipt.signOrdered(receipt, self.signing.identity, actual, root) };
        try ack.validate();
        return ack;
    }
};

pub fn raftControlReceipt(state: local.storage_db_relational_index_owner_job.RaftCancellationState, action: progress.Action) !progress.Receipt {
    const binding = state.binding orelse return error.PrivateIndexRootRecoveryRequired;
    const identity = (raft_control.CancellationRequest{ .cancel = raft_control.Admission.fromBinding(binding) }).identity();
    try state.validate(identity);
    const effect: raft_control.Effect, const position = switch (action) {
        .fenced => .{ .fenced, state.fenced orelse return error.PrivateIndexRootRecoveryRequired },
        .reserved => .{ .reserved, state.reserved orelse return error.PrivateIndexRootRecoveryRequired },
        else => return error.InvalidIndexOwnerReceipt,
    };
    return .{ .owner = .{ .plan_id = binding.id, .plan_digest = binding.plan_digest, .ordinal = binding.ordinal, .group_id = binding.fence.owner_group_id, .namespace = binding.fence.namespace, .authority = .raft, .fence_digest = binding.owner_digest }, .action = action, .position = position, .candidate_digest = binding.integrity_candidate, .reservation_digest = binding.integrity_reserved, .evidence_digest = try raft_control.effectEvidence(binding, effect, position) };
}

test "relational index publication recovery retains one stage and a fixed terminal commitment" {
    try std.testing.expectEqual(@as(usize, 32), @sizeOf(TerminalWitness));
    try std.testing.expect(@sizeOf(RaftRecoveryGrant) <= 4096);
    try std.testing.expect(@sizeOf(RaftRecoveryGrant.Retained) < @sizeOf(local.storage_db_relational_index_validation.Seal) + @sizeOf(local.storage_db_relational_index_validation.Installed) + @sizeOf(local.storage_db_relational_index_owner_job.Canceled));
}

/// The sole allowed native reporter handoff is a signed clean adoption of
/// the same UNLOGGED image. Metadata verifies the enrolled, detached ML-DSA
/// proof at both the permission read and the ACK CAS. The receiver also
/// checks the signed binding against its grant before touching the image.
pub fn requireNativeReleaseAuthority(group: u64, view: NativeSigningView, proof: RootProof, pq: ?OwnerPqBinding, adoption: ?SignedBinding) !void {
    if (proof.authority != .native or !std.meta.eql(proof.identity, view.identity) or
        !std.meta.eql(proof.native_pin, view.native_pin) or !std.mem.eql(u8, &proof.authority.native, &view.binding_digest))
        return error.InvalidCatalogRecord;
    if (proof.reporter_incarnation == view.reporter_incarnation) {
        if (adoption != null) return error.InvalidCatalogRecord;
        return;
    }
    const binding = adoption orelse return error.InvalidCatalogRecord;
    const pin = view.native_pin orelse return error.InvalidCatalogRecord;
    const previous = pq orelse return error.InvalidCatalogRecord;
    const key_id = view.ack_pq_key_id orelse return error.InvalidCatalogRecord;
    binding.verify() catch return error.InvalidCatalogRecord;
    const descriptor = binding.binding.descriptor;
    if (binding.version != 2 or binding.kind != .adopted or descriptor.kind != .unlogged or
        binding.metadata_group_id != group or binding.reporter_incarnation != view.reporter_incarnation or
        !std.meta.eql(binding.identity, view.identity) or !std.mem.eql(u8, &previous.key_id, &key_id) or
        !std.mem.eql(u8, &(binding.previous_descriptor_fingerprint orelse return error.InvalidCatalogRecord), &try descriptor.fingerprint()) or
        !pin.eql(try records.RelationPersistence.PhysicalPin.fromBinding(binding.binding))) return error.InvalidCatalogRecord;
}

pub const OwnerDecision = struct {
    pub const Attestation = struct {
        table_name: []const u8,
        identity: native_control.Identity,
        signing: NativeSigningView,
    };
    metadata_group_id: u64,
    metadata_incarnation: local.metadata_incarnation.MetadataClusterIncarnation,
    head: progress.Head,
    owner: progress.OwnerState,
    disposition: enum { execute, acknowledged },
    dispatch: ?Dispatch = null,
    inputs: ?Inputs = null,
    native_signing: ?NativeSigningView = null,
    raft_signing: ?RaftSigningView = null,
    claim_routes: ?ClaimRoutes = null,
    target_expectation: ?local.storage_db_relational_index_owner_job.private_claims.TargetExpectation = null,
    installation: ?InstallGrant = null,
    release: ?ReleaseGrant = null,
    cancellation_release: ?CancellationReleaseGrant = null,
    native_adoption: ?SignedBinding = null,
    /// Read-only recovery of an already accepted latest stage. This is never
    /// execution permission, schema input, or an index allocation request.
    attestation: ?Attestation = null,
    raft_recovery: ?RaftRecoveryGrant = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "native_adoption") and self.native_adoption == null;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try root_enrollment.writeFields(self, writer);
    }

    pub fn requireRequest(self: OwnerDecision, request: OwnerRequest) !void {
        try request.validate();
        if (self.metadata_group_id == 0 or !local.metadata_incarnation.isValid(self.metadata_incarnation)) return error.InvalidGenerationPublication;
        if (self.head.table_id != request.table_id or self.owner.owner.group_id != request.group_id or
            !std.mem.eql(u8, &self.head.plan_id, &request.id)) return error.GenerationPublicationChanged;
        if (try ownerPermission(self.head, self.owner, request.operation) != self.disposition) return error.InvalidCatalogRecord;
        if (self.native_adoption != null and (self.owner.owner.authority != .native or self.disposition != .execute or
            self.head.owner_count != 1 or (request.operation != .release and request.operation != .cancel_release))) return error.InvalidCatalogRecord;
        if (self.raft_recovery) |grant| {
            if (self.dispatch != null or self.inputs != null or self.native_signing != null or self.raft_signing != null or self.attestation != null or
                self.target_expectation != null or self.installation != null or self.release != null or self.cancellation_release != null or self.claim_routes != null or request.claim_groups != null) return error.InvalidCatalogRecord;
            try grant.validateFor(self.metadata_incarnation, self.head, self.owner);
            if (grant.terminal) |terminal| try terminal.validateFor(self.metadata_group_id, self.metadata_incarnation, self.head, self.owner, grant.retained);
            const reporter = request.raft_reporter orelse return error.InvalidCatalogRecord;
            if (reporter.node_id != grant.signing.identity.node_id or reporter.store_id != grant.signing.identity.store_id) return error.InvalidCatalogRecord;
            return;
        }
        if (request.operation == .validate and self.disposition == .execute) {
            const expected = self.target_expectation orelse return error.InvalidCatalogRecord;
            try expected.validate();
            if (self.head.completed_sources != self.head.owner_count or !self.owner.source_completed or
                expected.completion_revision != self.head.completion_revision or
                !std.mem.eql(u8, &expected.metadata_incarnation, &self.metadata_incarnation)) return error.InvalidCatalogRecord;
        } else if (self.target_expectation != null) return error.InvalidCatalogRecord;
        if (request.operation == .install and self.disposition == .execute) {
            const grant = self.installation orelse return error.InvalidCatalogRecord;
            try grant.validateFor(self.metadata_group_id, self.metadata_incarnation, self.head, self.owner);
        } else if (self.installation != null) return error.InvalidCatalogRecord;
        if (request.operation == .release and self.disposition == .execute) {
            const grant = self.release orelse return error.InvalidCatalogRecord;
            try grant.validateFor(self.metadata_group_id, self.metadata_incarnation, self.head, self.owner);
            try self.requireRetainedBinding(grant.installed.command.validation.command.binding, self.owner.owner.authority);
            if (self.owner.owner.authority == .native) {
                const view = self.native_signing orelse return error.InvalidCatalogRecord;
                try requireNativeReleaseAuthority(self.metadata_group_id, view, grant.installation_proof, grant.predecessor_pq, self.native_adoption);
            } else if (self.raft_signing) |view| {
                if (!std.meta.eql(grant.installation_proof.identity, view.identity) or grant.installation_proof.reporter_incarnation != view.reporter_incarnation or
                    grant.installation_proof.authority != .raft or grant.installation_proof.authority.raft != view.replica_id or grant.installation_proof.root_generation != view.root_generation) return error.InvalidCatalogRecord;
            } else return error.InvalidCatalogRecord;
        } else if (self.release != null) return error.InvalidCatalogRecord;
        if (request.operation == .cancel_release and self.disposition == .execute) {
            const grant = self.cancellation_release orelse return error.InvalidCatalogRecord;
            try grant.validateFor(self.metadata_group_id, self.metadata_incarnation, self.head, self.owner);
            try self.requireRetainedBinding(grant.canceled.binding, self.owner.owner.authority);
            if (self.owner.owner.authority == .native) {
                const view = self.native_signing orelse return error.InvalidCatalogRecord;
                try requireNativeReleaseAuthority(self.metadata_group_id, view, grant.cleanup_proof, grant.predecessor_pq, self.native_adoption);
            } else if (self.raft_signing) |view| {
                if (!std.meta.eql(grant.cleanup_proof.identity, view.identity) or grant.cleanup_proof.reporter_incarnation != view.reporter_incarnation or
                    grant.cleanup_proof.authority != .raft or grant.cleanup_proof.authority.raft != view.replica_id or grant.cleanup_proof.root_generation != view.root_generation) return error.InvalidCatalogRecord;
            } else return error.InvalidCatalogRecord;
        } else if (self.cancellation_release != null) return error.InvalidCatalogRecord;
        if (request.claim_groups) |groups| {
            if (self.disposition == .execute) {
                const routes = self.claim_routes orelse return error.InvalidCatalogRecord;
                if (routes.items.len != groups.items.len) return error.InvalidCatalogRecord;
                for (routes.items, groups.items) |target, group| {
                    try target.owner.validate();
                    const peer = target.owner;
                    if (peer.group_id != group or peer.ordinal >= self.head.owner_count or peer.namespace.table_id != request.table_id or
                        !std.mem.eql(u8, &peer.plan_id, &self.head.plan_id) or !std.mem.eql(u8, &peer.plan_digest, &self.head.plan_digest) or
                        target.start.len > 33 or target.end.len > 33 or (target.end.len != 0 and std.mem.order(u8, target.start, target.end) != .lt)) return error.InvalidCatalogRecord;
                }
            } else if (self.claim_routes != null) return error.InvalidCatalogRecord;
        } else if (self.claim_routes != null) return error.InvalidCatalogRecord;
        if (self.native_signing) |view| {
            if (self.disposition != .execute or self.owner.owner.authority != .native) return error.InvalidCatalogRecord;
            try view.validate(self.metadata_incarnation);
        }
        if (request.raft_reporter) |reporter| {
            if (self.owner.owner.authority != .raft) return error.InvalidGenerationPublication;
            if (self.raft_signing) |view| {
                if (self.disposition != .execute) return error.InvalidCatalogRecord;
                try view.validate(self.metadata_incarnation, self.owner.owner);
                if (view.identity.node_id != reporter.node_id or view.identity.store_id != reporter.store_id) return error.InvalidCatalogRecord;
            }
        } else if (self.raft_signing != null) return error.InvalidCatalogRecord;
        if (self.attestation) |grant| {
            if (self.disposition != .acknowledged or self.owner.owner.authority != .native or
                self.dispatch != null or self.inputs != null or self.native_signing != null or grant.table_name.len == 0)
                return error.InvalidCatalogRecord;
            const action: progress.Action = switch (request.operation) {
                .fence => .fenced,
                .reserve => .reserved,
                else => return error.InvalidCatalogRecord,
            };
            if ((try self.owner.latestReceiptAction()) != action or std.mem.allEqual(u8, &self.owner.attestations[@backingInt(action)], 0)) return error.InvalidCatalogRecord;
            try grant.identity.validate();
            if (!std.mem.eql(u8, &grant.identity.id, &self.head.plan_id) or
                !std.mem.eql(u8, &grant.identity.plan_digest, &self.head.plan_digest) or
                !std.mem.eql(u8, &grant.identity.owner_digest, &self.owner.owner.fence_digest) or
                grant.identity.ordinal != self.owner.owner.ordinal or grant.identity.owner_group_id != request.group_id or
                !grant.identity.namespace.eql(self.owner.owner.namespace)) return error.InvalidCatalogRecord;
            try grant.signing.validate(self.metadata_incarnation);
        }
    }

    /// Bind a fresh permission response to the receiver's independently parsed
    /// request before acquiring storage. A response for another table, owner or
    /// attempt is not interchangeable, even if it is otherwise well formed.
    /// This is neither transport authentication nor a cancellation lease.
    pub fn nativeExecutionIdentity(self: OwnerDecision, request: OwnerRequest) !native_control.Identity {
        return self.executionIdentity(request, .native);
    }

    pub fn raftExecutionIdentity(self: OwnerDecision, request: OwnerRequest) !raft_control.Identity {
        return self.executionIdentity(request, .raft);
    }

    /// The request's reporter is selected by the receiving server's local
    /// registration, not an RPC body. Missing enrollment/membership/reporting
    /// facts cannot fall back to a native binding or unsigned execution.
    pub fn raftSigningView(self: OwnerDecision, request: OwnerRequest) !RaftSigningView {
        _ = try self.raftExecutionIdentity(request);
        _ = request.raft_reporter orelse return error.InvalidGenerationPublication;
        return self.raft_signing orelse return error.IndexOwnerReceiptChanged;
    }

    /// Sign only a phase cut read from the leased physical owner's validated
    /// observation. The receiver obtains both decision and observation itself;
    /// neither is accepted from a remote mutation body. A signing error is not
    /// evidence that an already committed effect aborted.
    pub fn signRaftControl(self: OwnerDecision, request: OwnerRequest, observed: raft_control.Observation, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        const view = try self.raftSigningView(request);
        const identity = try self.raftExecutionIdentity(request);
        try observed.validate(identity);
        const binding = observed.binding orelse return error.PrivateIndexRootRecoveryRequired;
        _ = try self.raftControl(request, binding);
        const receipt = (switch (request.operation) {
            .fence => observed.fenced,
            .reserve => observed.reserved,
            else => return error.InvalidGenerationPublication,
        }) orelse return error.PrivateIndexRootRecoveryRequired;
        try view.requireLocal(actual);
        if (receipt.position.raft.term > actual.leader_term or receipt.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const ack: Ack = .{ .table_id = request.table_id, .expected_revision = self.head.revision, .signed = try SignedReceipt.signOrdered(receipt, view.identity, actual, root) };
        try ack.validate();
        return ack;
    }

    fn signOrderedDelivery(view: RaftSigningView, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State, logical_digest: Digest) !RootProof {
        var proof: RootProof = .{
            .identity = view.identity,
            .reporter_incarnation = actual.reporter_incarnation,
            .authority = .{ .raft = actual.replica_id },
            .root_generation = actual.root_generation,
            .signature = undefined,
        };
        if (actual.quepaxa_prefix) |completed| {
            const cut = completed.quepaxa orelse return error.IndexOwnerReceiptChanged;
            proof.quepaxa_prefix = .{ .incarnation = cut.incarnation, .configuration = cut.configuration, .index = completed.applied_index, .hash = cut.prefix };
        }
        return proof.sign(root, logical_digest);
    }

    /// Header commitment includes its payload hash and original producer cut.
    /// The receiver obtains the wire from its held owner lease; consumers must
    /// still decode/verify the body, and metadata must recheck live enrollment.
    pub fn signRaftSource(self: OwnerDecision, request: OwnerRequest, wire: native_control.SourceWire, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !RootProof {
        const identity = try self.raftExecutionIdentity(request);
        try wire.requireRaftIdentity(identity);
        _ = try self.raftBuild(request, wire.binding, .{});
        const view = try self.raftSigningView(request);
        try view.requireLocal(actual);
        const header = wire.header orelse return error.InvalidPrivateIndexClaimReceipt;
        if (header.bytes[184] == @backingInt(local.storage_db_relational_index_owner_job.private_claims.SourceStream.State.failed)) return error.InvalidPrivateIndexClaimReceipt;
        const position = try header.orderedPosition();
        if (position != .raft or position.raft.term > actual.leader_term or position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        return signOrderedDelivery(view, actual, root, try wire.headerCommitment());
    }

    /// Complete coverage is reconstructed from the leased source body before
    /// signing. Metadata independently rechecks each target's live authority
    /// when accepting this statement; a source signature cannot grant it.
    pub fn signRaftClosure(self: OwnerDecision, request: OwnerRequest, data: @import("source_delivery.zig").Data, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !RootProof {
        _ = try self.raftBuild(request, data.source, .{});
        const view = try self.raftSigningView(request);
        try view.requireLocal(actual);
        const position = try data.header.orderedPosition();
        if (position != .raft or position.raft.term > actual.leader_term or position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        return signOrderedDelivery(view, actual, root, try data.digest());
    }

    fn executionIdentity(self: OwnerDecision, request: OwnerRequest, authority: progress.Authority) !raft_control.Identity {
        if (self.raft_recovery != null) return error.PrivateIndexRootRecoveryRequired;
        if (self.disposition != .execute) return error.InvalidGenerationPublication;
        try self.requireRequest(request);
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        const identity = try dispatch.executionIdentity(self.owner.owner, authority);
        try dispatch.requireIncarnation(self.metadata_incarnation);
        return identity;
    }

    /// Use only a binding read from the physical owner's typed inspection, not
    /// one supplied by the RPC caller. Hot controls require no manifest/schema
    /// projection and never choose a physical index allocation. Storage still
    /// CASes this binding against its durable job in the effect transaction.
    pub fn nativeControl(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding) !native_control.Command {
        const effect: local.storage_db_relational_index_owner_job.NativeEffect = switch (request.operation) {
            .fence => .fenced,
            .reserve => .reserved,
            else => return error.InvalidGenerationPublication,
        };
        return self.boundNativeControl(request, observed, effect);
    }

    /// The receiver obtains this decision independently and inspects the real
    /// local job. The command contains no claimed term, position or grant bit;
    /// committed apply must still CAS the binding against its own durable job.
    pub fn raftControl(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding) !raft_control.Control {
        const effect: raft_control.Effect = switch (request.operation) {
            .fence => .fenced,
            .reserve => .reserved,
            else => return error.InvalidGenerationPublication,
        };
        _ = try self.raftExecutionIdentity(request);
        try self.requireRetainedBinding(observed, .raft);
        if (observed.phase != .fencing and observed.phase != .reserved) return error.PrivateIndexOwnerJobChanged;
        var command: raft_control.Control = .{ .effect = effect, .binding = observed };
        command.binding.phase = .fencing;
        try command.validate();
        return command;
    }

    /// Local proposal admission consumes an independently fetched decision,
    /// not the command's ability to pass a decoder. Recheck the exact immutable
    /// manifest on cold admission; hot controls need no schema-sized copy.
    pub fn requireRaftProposal(self: OwnerDecision, alloc: Allocator, table_name: []const u8, request: OwnerRequest, command: raft_control.Control) !void {
        _ = try self.raftExecutionIdentity(request);
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, dispatch.table_name, table_name)) return error.GenerationPublicationChanged;
        try command.validate();
        if (command.effect != .admitted) {
            if (!std.meta.eql(command, try self.raftControl(request, command.binding))) return error.PrivateIndexOwnerJobChanged;
            return;
        }
        if (request.operation != .fence or request.projection != .admission) return error.InvalidGenerationPublication;
        const header = try self.raftAdmission();
        return self.requireRaftManifest(alloc, header, command);
    }

    fn requireRaftManifest(self: OwnerDecision, alloc: Allocator, header: raft_control.Admission, command: raft_control.Control) !void {
        if (!header.eql(raft_control.Admission.fromBinding(command.binding))) return error.PrivateIndexOwnerJobChanged;
        const input = self.inputs orelse return error.InvalidGenerationPublication;
        var manifest = try input.prepareManifest(alloc, self.head);
        defer manifest.deinit();
        if (!std.mem.eql(u8, &command.binding.inputs_digest, &local.storage_db_relational_index_inputs.digest(manifest.bytes))) return error.InvalidPrivateIndexInputs;
        const encoded = command.inputs_b64 orelse return error.InvalidPrivateIndexInputs;
        const length = std.base64.standard.Decoder.calcSizeForSlice(encoded) catch return error.InvalidPrivateIndexInputs;
        if (length != manifest.bytes.len) return error.InvalidPrivateIndexInputs;
        const decoded = try alloc.alloc(u8, length);
        defer alloc.free(decoded);
        std.base64.standard.Decoder.decode(decoded, encoded) catch return error.InvalidPrivateIndexInputs;
        if (!std.mem.eql(u8, decoded, manifest.bytes)) return error.InvalidPrivateIndexInputs;
    }

    pub fn nativeCancellationControl(self: OwnerDecision, observed: local.storage_db_relational_index_owner_job.Binding, effect: CancellationControlEffect) !native_control.Command {
        return self.boundNativeControl(.{
            .table_id = self.head.table_id,
            .group_id = self.owner.owner.group_id,
            .id = self.head.plan_id,
            .operation = .cancel,
        }, observed, switch (effect) {
            .fenced => .fenced,
            .reserved => .reserved,
        });
    }

    fn boundNativeControl(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding, effect: local.storage_db_relational_index_owner_job.NativeEffect) !native_control.Command {
        try self.requireNativeBinding(request, observed);
        var command: native_control.Command = .{ .effect = effect, .binding = observed };
        // Command identity is the admitted preimage even on a reserved retry;
        // do not rewrite or regress the phase of the durable observed job.
        command.binding.phase = .fencing;
        try command.validate();
        return command;
    }

    /// Claims are produced only during build, against the actual reserved job.
    /// The caller supplies values, never an allocation, fence or physical cut.
    pub fn nativeClaims(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding, claims: @FieldType(native_control.ClaimCommand, "claims")) !native_control.ClaimCommand {
        if (request.operation != .build) return error.InvalidGenerationPublication;
        try self.requireNativeBinding(request, observed);
        const command: native_control.ClaimCommand = .{ .binding = observed, .claims = claims };
        try command.validate();
        return command;
    }

    /// Build dispatch binds actual reserved state to freshly observed metadata
    /// permission. No physical allocation or schema manifest enters the body.
    pub fn nativeBuild(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding, budget: local.storage_db_relational_index_jobs.Budget) !native_control.BuildRequest {
        if (request.operation != .build) return error.InvalidGenerationPublication;
        try self.requireNativeBinding(request, observed);
        return native_control.BuildRequest.init(try self.nativeExecutionIdentity(request), observed, budget);
    }

    pub fn raftBuild(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding, budget: local.storage_db_relational_index_jobs.Budget) !raft_control.BuildRequest {
        if (request.operation != .build) return error.InvalidGenerationPublication;
        const identity = try self.raftExecutionIdentity(request);
        try self.requireRetainedBinding(observed, .raft);
        return raft_control.BuildRequest.initRaft(identity, observed, budget);
    }

    pub fn raftClaims(self: OwnerDecision, request: OwnerRequest, binding: local.storage_db_relational_index_owner_job.Binding, claims: @FieldType(native_control.ClaimCommand, "claims")) !native_control.ClaimCommand {
        _ = try self.raftBuild(request, binding, .{});
        const command: native_control.ClaimCommand = .{ .binding = binding, .claims = claims };
        try command.validate();
        return command;
    }

    pub fn requireRaftClaimsProposal(self: OwnerDecision, table_name: []const u8, request: OwnerRequest, command: native_control.ClaimCommand) !void {
        _ = try self.raftClaims(request, command.binding, command.claims);
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, dispatch.table_name, table_name)) return error.GenerationPublicationChanged;
    }

    /// The receiver supplies only a decision it independently read from the
    /// metadata journal. This process-local permission is never forwarded.
    pub fn requireRaftConsumptionProposal(self: OwnerDecision, table_name: []const u8, request: OwnerRequest, command: native_control.ConsumeCommand, accepted: local.storage_db_relational_index_owner_job.private_claims.SourceStream.Accepted) !void {
        _ = try self.raftBuild(request, command.binding, .{});
        try command.validate();
        try accepted.validate();
        if (!std.mem.eql(u8, &try command.accepted.encode(), &try accepted.encode()) or
            !std.mem.eql(u8, &accepted.metadata_incarnation, &self.metadata_incarnation) or
            std.mem.allEqual(u8, &self.owner.source_delivery, 0)) return error.InvalidPrivateIndexClaimReceipt;
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, dispatch.table_name, table_name)) return error.GenerationPublicationChanged;
    }

    pub fn signRaftConsumption(self: OwnerDecision, request: OwnerRequest, binding: local.storage_db_relational_index_owner_job.Binding, record: local.storage_db_relational_index_owner_job.private_claims.SourceStream.Consumption, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !RootProof {
        _ = try self.raftBuild(request, binding, .{});
        try record.requireFor(binding);
        if (!std.mem.eql(u8, &record.accepted.metadata_incarnation, &self.metadata_incarnation)) return error.InvalidPrivateIndexClaimReceipt;
        const view = try self.raftSigningView(request);
        try view.requireLocal(actual);
        if (record.position != .raft or record.position.raft.term > actual.leader_term or record.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        return signOrderedDelivery(view, actual, root, try record.prefix().digest());
    }

    pub fn signRaftClaims(self: OwnerDecision, request: OwnerRequest, command: native_control.ClaimCommand, outcome: native_control.DeliveredClaims, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !RootProof {
        _ = try self.raftClaims(request, command.binding, command.claims);
        try outcome.validateFor(command);
        const view = try self.raftSigningView(request);
        try view.requireLocal(actual);
        if (outcome.position != .raft or outcome.position.raft.term > actual.leader_term or outcome.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        return signOrderedDelivery(view, actual, root, try outcome.deliveryDigest());
    }

    pub fn requireRaftBuildProposal(self: OwnerDecision, table_name: []const u8, request: OwnerRequest, command: local.storage_db_relational_index_jobs.Page.PrivateCommand) !void {
        try command.validate();
        _ = try self.raftBuild(request, command.binding, .{});
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, dispatch.table_name, table_name) or !std.mem.eql(u8, command.source.table_name, table_name)) return error.GenerationPublicationChanged;
    }

    /// Frozen metadata input only; a receiver must inspect the physical binding
    /// independently, then core must scan/seal the actual generation and claims.
    pub fn nativeTargetExpectation(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding) !local.storage_db_relational_index_owner_job.private_claims.TargetExpectation {
        if (request.operation != .validate) return error.InvalidGenerationPublication;
        try self.requireNativeBinding(request, observed);
        const expected = self.target_expectation orelse return error.InvalidCatalogRecord;
        try expected.requireBinding(observed);
        return expected;
    }
    pub fn raftInventoryValidation(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding, budget: local.storage_db_relational_index_jobs.Budget) !native_control.BuildRequest {
        if (request.operation != .validate) return error.InvalidGenerationPublication;
        _ = try self.raftExecutionIdentity(request);
        try self.requireRetainedRaftBinding(observed);
        const expected = self.target_expectation orelse return error.InvalidCatalogRecord;
        try expected.requireOwnerBinding(observed);
        var result = try native_control.BuildRequest.initRaft(try self.raftExecutionIdentity(request), observed, budget);
        result.target_expectation = expected;
        try result.validate();
        return result;
    }

    pub fn requireRaftValidationProposal(self: OwnerDecision, table_name: []const u8, request: OwnerRequest, command: raft_control.Command, audited: ?local.storage_db_relational_index_validation.SealCommand) !void {
        const binding, const expected = switch (command) {
            inline .inventory_validation, .generation_validation, .validation_seal => |value| .{ value.binding, value.expected },
            else => return error.InvalidGenerationPublication,
        };
        try command.validate();
        const authorized = try self.raftInventoryValidation(request, binding, .{});
        if (!std.mem.eql(u8, &try expected.digest(), &try authorized.target_expectation.?.digest())) return error.GenerationPublicationChanged;
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, dispatch.table_name, table_name)) return error.GenerationPublicationChanged;
        if (command == .validation_seal and !std.meta.eql(command.validation_seal, audited orelse return error.PrivateIndexTargetValidationRequired)) return error.PrivateIndexAuditScopeChanged;
    }

    pub fn signRaftValidation(self: OwnerDecision, request: OwnerRequest, audited: raft_control.AuditProgress, physical_root_incarnation: u128, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        const validation_request = try self.raftInventoryValidation(request, audited.outcome.binding, .{});
        try audited.validateFor(validation_request);
        const seal = audited.seal orelse return error.PrivateIndexTargetValidationRequired;
        if (seal.position.raft.term > actual.leader_term or seal.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const physical = try self.signRaftAudit(request, audited.outcome, physical_root_incarnation, actual, root);
        const view = try self.raftSigningView(request);
        const receipt = try seal.command.receiptAt(seal.position);
        const ack: Ack = .{ .table_id = request.table_id, .expected_revision = self.head.revision, .signed = try SignedReceipt.signOrdered(receipt, view.identity, actual, root), .validation = .{ .outcome = audited.outcome, .signed = physical } };
        try ack.validate();
        return ack;
    }

    pub fn signRaftAudit(self: OwnerDecision, request: OwnerRequest, outcome: native_control.AuditOutcome, physical_root_incarnation: u128, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !SignedAudit {
        const validation_request = if (request.operation == .install) blk: {
            const intent = try self.raftInstallationIntent(request, outcome.binding);
            var prepared = try native_control.BuildRequest.initRaft(try self.raftExecutionIdentity(request), intent.validation.command.binding, .{});
            prepared.target_expectation = intent.validation.command.expected;
            break :blk prepared;
        } else try self.raftInventoryValidation(request, outcome.binding, .{});
        try outcome.validateForRaft(validation_request);
        const digest_ = try outcome.readyDigest();
        const view = try self.raftSigningView(request);
        try view.requireLocal(actual);
        if (physical_root_incarnation == 0 or outcome.audit.physical_root_incarnation != physical_root_incarnation or outcome.audit.root_incarnation != view.identity.root_incarnation) return error.IndexOwnerReceiptChanged;
        const position = outcome.audit.canonical_position.?.raft;
        if (position.term > actual.leader_term or position.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const signed: SignedAudit = .{ .outcome_digest = digest_, .proof = try (RootProof{ .identity = view.identity, .reporter_incarnation = actual.reporter_incarnation, .authority = .{ .raft = actual.replica_id }, .root_generation = actual.root_generation, .signature = undefined }).sign(root, digest_) };
        _ = try signed.verifiedDigest(outcome);
        return signed;
    }

    pub fn nativeInstallationIntent(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding) !local.storage_db_relational_index_validation.InstallIntent {
        try self.requireNativeBinding(request, observed);
        return self.installationIntent(request, observed);
    }

    pub fn raftInstallationIntent(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding) !local.storage_db_relational_index_validation.InstallIntent {
        _ = try self.raftExecutionIdentity(request);
        try self.requireRetainedRaftBinding(observed);
        return self.installationIntent(request, observed);
    }

    fn installationIntent(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding) !local.storage_db_relational_index_validation.InstallIntent {
        if (request.operation != .install) return error.InvalidGenerationPublication;
        if (observed.phase != .reserved and observed.phase != .installed) return error.PrivateIndexOwnerJobChanged;
        var reserved = observed;
        reserved.phase = .reserved;
        const grant = self.installation orelse return error.InvalidCatalogRecord;
        if (!std.meta.eql(reserved, grant.validation.command.binding)) return error.PrivateIndexOwnerJobChanged;
        const intent: local.storage_db_relational_index_validation.InstallIntent = .{ .validation = grant.validation, .metadata_decision = grant.decision_digest };
        try intent.validate();
        return intent;
    }

    /// A metadata grant alone cannot authorize installation of caller-selected
    /// bytes: the receiver must also retain this root's exact audited command.
    pub fn requireRaftInstallationProposal(self: OwnerDecision, table_name: []const u8, request: OwnerRequest, command: local.storage_db_relational_index_validation.InstallCommand, audited: ?local.storage_db_relational_index_validation.InstallCommand) !void {
        const intent = try self.raftInstallationIntent(request, command.validation.command.binding);
        try command.validate();
        if (!std.meta.eql(intent, command.intent())) return error.GenerationPublicationChanged;
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, dispatch.table_name, table_name)) return error.GenerationPublicationChanged;
        if (!std.meta.eql(command, audited orelse return error.PrivateIndexTargetValidationRequired)) return error.PrivateIndexAuditScopeChanged;
    }

    pub fn signRaftInstallation(self: OwnerDecision, request: OwnerRequest, installed: local.storage_db_relational_index_validation.Installed, outcome: native_control.AuditOutcome, physical_root_incarnation: u128, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        const intent = try self.raftInstallationIntent(request, outcome.binding);
        if (!std.meta.eql(intent, installed.command.intent()) or
            !std.meta.eql(try outcome.logicalCommand(), installed.command.validation.command)) return error.PrivateIndexAuditScopeChanged;
        const receipt = try installed.command.receiptAt(installed.position);
        if (installed.position != .raft or installed.position.raft.term > actual.leader_term or installed.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const physical = try self.signRaftAudit(request, outcome, physical_root_incarnation, actual, root);
        const view = try self.raftSigningView(request);
        const ack: Ack = .{ .table_id = request.table_id, .expected_revision = self.head.revision, .signed = try SignedReceipt.signOrdered(receipt, view.identity, actual, root), .installation = .{ .outcome = outcome, .command = installed.command, .signed = physical } };
        try ack.validate();
        return ack;
    }
    pub fn nativeInventoryValidation(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding, budget: local.storage_db_relational_index_jobs.Budget) !native_control.BuildRequest {
        const expected = try self.nativeTargetExpectation(request, observed);
        var result = try native_control.BuildRequest.init(try self.nativeExecutionIdentity(request), observed, budget);
        result.target_expectation = expected;
        try result.validate();
        return result;
    }

    /// Retries after job retirement match the native terminal release record;
    /// a caller-supplied binding or native position is never required.
    pub fn nativeReleaseIntent(self: OwnerDecision, request: OwnerRequest) !@FieldType(native_control.ReleaseOutcome, "intent") {
        if (request.operation != .release) return error.InvalidGenerationPublication;
        _ = try self.nativeExecutionIdentity(request);
        const grant = self.release orelse return error.InvalidCatalogRecord;
        try self.requireRetainedNativeBinding(grant.installed.command.validation.command.binding);
        return grant.intent();
    }

    fn requireNativeBinding(self: OwnerDecision, request: OwnerRequest, observed: local.storage_db_relational_index_owner_job.Binding) !void {
        _ = try self.nativeExecutionIdentity(request);
        try self.requireRetainedNativeBinding(observed);
    }

    pub fn raftReleaseIntent(self: OwnerDecision, request: OwnerRequest) !@FieldType(native_control.ReleaseOutcome, "intent") {
        if (request.operation != .release) return error.InvalidGenerationPublication;
        _ = try self.raftExecutionIdentity(request);
        const grant = self.release orelse return error.InvalidCatalogRecord;
        try self.requireRetainedRaftBinding(grant.installed.command.validation.command.binding);
        return grant.intent();
    }

    pub fn requireRaftReleaseProposal(self: OwnerDecision, table_name: []const u8, request: OwnerRequest, command: raft_control.Command) !void {
        if (self.raft_recovery) |grant| {
            try self.requireRequest(request);
            if (request.operation != .release or !std.mem.eql(u8, table_name, grant.table_name)) return error.GenerationPublicationChanged;
            return grant.requireRetirementGC(command);
        }
        const intent = try self.raftReleaseIntent(request);
        try command.validate();
        const supplied = switch (command) {
            .release => |value| value,
            .release_gc => |value| value.record.intent,
            else => return error.InvalidGenerationPublication,
        };
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (!std.meta.eql(intent, supplied) or !std.mem.eql(u8, dispatch.table_name, table_name)) return error.GenerationPublicationChanged;
    }

    pub fn signRaftRelease(self: OwnerDecision, request: OwnerRequest, progress_: raft_control.ReleaseProgress, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        const intent = try self.raftReleaseIntent(request);
        try progress_.validateFor(intent);
        if (!progress_.retired) return error.GenerationRetirementPending;
        const record = progress_.record orelse return error.GenerationRetirementPending;
        const view = try self.raftSigningView(request);
        try view.requireLocal(actual);
        if (record.position.raft.term > actual.leader_term or record.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const receipt = try intent.receiptAt(record.position);
        const ack: Ack = .{ .table_id = request.table_id, .expected_revision = self.head.revision, .signed = try SignedReceipt.signOrdered(receipt, view.identity, actual, root) };
        try ack.validate();
        return ack;
    }

    /// Immutable identity only, not live execution permission. Checkpoints use
    /// this for retained acceptance after cancellation or publication as well.
    pub fn requireRetainedNativeBinding(self: OwnerDecision, observed: local.storage_db_relational_index_owner_job.Binding) !void {
        try self.requireRetainedBinding(observed, .native);
    }
    pub fn requireRetainedRaftBinding(self: OwnerDecision, observed: local.storage_db_relational_index_owner_job.Binding) !void {
        try self.requireRetainedBinding(observed, .raft);
    }

    fn requireRetainedBinding(self: OwnerDecision, observed: local.storage_db_relational_index_owner_job.Binding, authority: progress.Authority) !void {
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        try dispatch.requireBinding(self.head, self.owner.owner, observed, authority, self.metadata_incarnation);
    }

    /// Cancel a never-visited owner without loading schema-sized inputs. This
    /// is permission to persist intent, not proof of cleanup or a canceled ACK.
    pub fn nativeCancellationIntent(self: OwnerDecision) !native_control.Admission {
        return self.cancellationIntentFor(.native);
    }
    pub fn raftCancellationIntent(self: OwnerDecision) !raft_control.Admission {
        return self.cancellationIntentFor(.raft);
    }
    fn cancellationIntentFor(self: OwnerDecision, authority: progress.Authority) !native_control.Admission {
        const identity = try self.executionIdentity(.{
            .table_id = self.head.table_id,
            .group_id = self.owner.owner.group_id,
            .id = self.head.plan_id,
            .operation = .cancel,
            .raft_reporter = if (self.raft_signing) |view| .{ .node_id = view.identity.node_id, .store_id = view.identity.store_id } else null,
        }, authority);
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        const intent: native_control.Admission = .{
            .id = identity.id,
            .plan_digest = identity.plan_digest,
            .owner_digest = identity.owner_digest,
            .ordinal = identity.ordinal,
            .fence = try privateIndexFence(dispatch.id, dispatch.owner),
            .candidate_digest = self.head.candidate_digest,
            .reservation_digest = self.head.reservation_digest,
        };
        try intent.validate();
        return intent;
    }

    /// Convert an independently authenticated admission projection, not a
    /// caller-chosen physical binding. A fresh decision remains a permission
    /// observation, not a lease against later metadata cancellation.
    pub fn nativeAdmission(self: OwnerDecision) !native_control.Admission {
        return self.admissionImpl(.native, false);
    }

    pub fn nativeCancellationAdmission(self: OwnerDecision) !native_control.Admission {
        return self.admissionImpl(.native, true);
    }

    pub fn raftCancellationAdmission(self: OwnerDecision) !raft_control.Admission {
        return self.admissionImpl(.raft, true);
    }

    pub fn raftCancellationReleaseIntent(self: OwnerDecision, request: OwnerRequest) !@FieldType(native_control.CancellationReleaseOutcome, "intent") {
        if (request.operation != .cancel_release) return error.InvalidGenerationPublication;
        _ = try self.raftExecutionIdentity(request);
        const grant = self.cancellation_release orelse return error.InvalidCatalogRecord;
        try self.requireRetainedRaftBinding(grant.canceled.binding);
        return grant.intent();
    }

    pub fn requireRaftCancellationProposal(self: OwnerDecision, alloc: Allocator, table_name: []const u8, request: OwnerRequest, command: raft_control.Command) !void {
        _ = try self.raftExecutionIdentity(request);
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (!std.mem.eql(u8, table_name, dispatch.table_name)) return error.GenerationPublicationChanged;
        try command.validate();
        if (request.operation == .cancel_release) {
            if (command != .cancel_release or !std.meta.eql(command.cancel_release, try self.raftCancellationReleaseIntent(request))) return error.InvalidGenerationPublication;
            return;
        }
        if (request.operation != .cancel) return error.InvalidGenerationPublication;
        switch (command) {
            .cancel_intent => |intent| if (!intent.eql(try self.raftCancellationIntent())) return error.PrivateIndexOwnerJobChanged,
            .cancel_control => |control| {
                try self.requireRetainedRaftBinding(control.binding);
                if (control.effect == .admitted) {
                    if (request.projection != .admission) return error.InvalidGenerationPublication;
                    try self.requireRaftManifest(alloc, try self.raftCancellationAdmission(), control);
                }
            },
            .cancel_cleanup, .cancel_complete => |binding| try self.requireRetainedRaftBinding(binding),
            inline .cancel_artifacts, .cancel_claims => |selection| try self.requireRetainedRaftBinding(selection.binding),
            else => return error.InvalidGenerationPublication,
        }
    }

    pub fn signRaftCancellation(self: OwnerDecision, request: OwnerRequest, record: local.storage_db_relational_index_owner_job.Canceled, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        if (request.operation != .cancel) return error.InvalidGenerationPublication;
        _ = try self.raftExecutionIdentity(request);
        try self.requireRetainedRaftBinding(record.binding);
        try record.validate();
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        if (record.cleanup.claim_allocation != dispatch.native_claim_allocation) return error.PrivateIndexOwnerJobChanged;
        if (record.position != .raft or record.position.raft.term > actual.leader_term or record.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const view = try self.raftSigningView(request);
        try view.requireLocal(actual);
        const receipt = try record.receipt();
        const ack: Ack = .{ .table_id = request.table_id, .expected_revision = self.head.revision, .signed = try SignedReceipt.signOrdered(receipt, view.identity, actual, root), .cancellation = .{ .record = record, .predecessor_commitment = try cancellationPredecessorCommitment(self.owner) } };
        try ack.validate();
        return ack;
    }

    pub fn signRaftCancellationRelease(self: OwnerDecision, request: OwnerRequest, record: raft_control.Release.CancellationRecord, actual: RaftLocalScope, root: local.storage_db_root_signing_identity.State) !Ack {
        const intent = try self.raftCancellationReleaseIntent(request);
        if (!std.meta.eql(intent, record.intent)) return error.PrivateIndexOwnerJobChanged;
        const receipt = try intent.receiptAt(record.position);
        if (record.position != .raft or record.position.raft.term > actual.leader_term or record.position.raft.index > actual.completed_index) return error.IndexOwnerReceiptChanged;
        const view = try self.raftSigningView(request);
        try view.requireLocal(actual);
        const ack: Ack = .{ .table_id = request.table_id, .expected_revision = self.head.revision, .signed = try SignedReceipt.signOrdered(receipt, view.identity, actual, root) };
        try ack.validate();
        return ack;
    }

    pub fn raftAdmission(self: OwnerDecision) !raft_control.Admission {
        return self.admissionImpl(.raft, false);
    }

    fn admissionImpl(self: OwnerDecision, authority: progress.Authority, comptime canceling: bool) !raft_control.Admission {
        const identity = try self.executionIdentity(.{
            .table_id = self.head.table_id,
            .group_id = self.owner.owner.group_id,
            .id = self.head.plan_id,
            .operation = if (canceling) .cancel else .fence,
            .projection = .admission,
            .raft_reporter = if (self.raft_signing) |view| .{ .node_id = view.identity.node_id, .store_id = view.identity.store_id } else null,
        }, authority);
        const dispatch = self.dispatch orelse return error.InvalidGenerationPublication;
        const inputs = self.inputs orelse return error.InvalidGenerationPublication;
        try inputs.requireHead(self.head);
        if (inputs.namespace_id != dispatch.namespace_id or
            !std.mem.eql(u8, &digest(inputs.index_name), &dispatch.index_name_digest) or
            !std.mem.eql(u8, inputs.before.name, dispatch.table_name) or
            !std.mem.eql(u8, &digest(inputs.before.schema_json), &dispatch.table_guard.owner.schema_digest) or
            !std.mem.eql(u8, &digest(inputs.after.schema_json), &dispatch.successor_schema_digest)) return error.InvalidCatalogRecord;
        return .{
            .id = identity.id,
            .plan_digest = identity.plan_digest,
            .owner_digest = identity.owner_digest,
            .ordinal = identity.ordinal,
            .fence = try privateIndexFence(dispatch.id, dispatch.owner),
            .candidate_digest = self.head.candidate_digest,
            .reservation_digest = self.head.reservation_digest,
        };
    }
};

/// Pure phase permission, not remote authentication or a lease. Data apply
/// rechecks its local job/fence/cursor, and metadata ACK rechecks the live head.
pub fn ownerPermission(head: progress.Head, owner: progress.OwnerState, operation: OwnerOperation) !@FieldType(OwnerDecision, "disposition") {
    try head.validate();
    try owner.validate();
    if (owner.owner.namespace.table_id != head.table_id or owner.owner.ordinal >= head.owner_count or
        !std.mem.eql(u8, &owner.owner.plan_id, &head.plan_id) or !std.mem.eql(u8, &owner.owner.plan_digest, &head.plan_digest))
        return error.InvalidCatalogRecord;
    for (head.counts, 0..) |count, index| {
        const present = owner.flags & (@as(u8, 1) << @as(u3, @intCast(index))) != 0;
        if ((count == 0 and present) or (count == head.owner_count and !present)) return error.InvalidCatalogRecord;
    }
    const action: progress.Action = switch (operation) {
        .fence => .fenced,
        .reserve => .reserved,
        .build, .validate => .validated,
        .install => .installed,
        .release => .released,
        .cancel => .canceled,
        .cancel_release => .cancel_released,
    };
    if (owner.flags & (@as(u8, 1) << @as(u3, @intCast(@backingInt(action)))) != 0) return .acknowledged;
    const allowed = switch (operation) {
        .fence => head.phase == .fencing,
        .reserve => head.phase == .reserving,
        .build, .validate => head.phase == .building,
        .install => head.phase == .installing,
        .release => head.phase == .releasing,
        .cancel => head.phase == .canceling,
        .cancel_release => head.phase == .cancel_releasing,
    };
    if (!allowed) return error.GenerationPublicationChanged;
    return .execute;
}

/// The namespace's pending-name source disappears at the publication decision,
/// while the index lifecycle lock remains through install/release. ACK and
/// dispatch must agree on this distinction; absence is not blanket authority.
pub fn requireActivePointer(txn: anytype, group: u64, head: progress.Head) !void {
    var buf: [160]u8 = undefined;
    const active = try optionalGet(txn, try activeKey(&buf, group, head.table_id));
    const pending = switch (head.phase) {
        .installing, .releasing, .published, .canceled => false,
        else => true,
    };
    if (pending) {
        if (active == null or !std.mem.eql(u8, active.?, &head.plan_id)) return error.GenerationPublicationChanged;
    } else if (active != null) return error.GenerationPublicationChanged;
}
const prefix = "\x00\x00__metadata__:relational_index_publication:v1:";
pub fn allGroupsPrefix() []const u8 {
    return prefix;
}
pub fn groupFromKey(key: []const u8) !?u64 {
    if (!std.mem.startsWith(u8, key, prefix)) return null;
    var parts = std.mem.splitScalar(u8, key[prefix.len..], ':');
    const kind = parts.next() orelse return error.InvalidCatalogRecord;
    if (!std.mem.eql(u8, kind, "plan") and !std.mem.eql(u8, kind, "head") and
        !std.mem.eql(u8, kind, "active") and !std.mem.eql(u8, kind, "owner") and !std.mem.eql(u8, kind, "group") and
        !std.mem.eql(u8, kind, "inputs") and !std.mem.eql(u8, kind, "dispatch") and !std.mem.eql(u8, kind, "proof")) return error.InvalidCatalogRecord;
    const number = parts.next() orelse return error.InvalidCatalogRecord;
    const group = std.fmt.parseInt(u64, number, 10) catch return error.InvalidCatalogRecord;
    var buf: [20]u8 = undefined;
    if (group == 0 or !std.mem.eql(u8, number, try std.fmt.bufPrint(&buf, "{d}", .{group}))) return error.InvalidCatalogRecord;
    _ = try tableSuffix(parts.next() orelse return error.InvalidCatalogRecord);
    if (std.mem.eql(u8, kind, "owner") or std.mem.eql(u8, kind, "dispatch") or std.mem.eql(u8, kind, "proof")) {
        const ordinal = parts.next() orelse return error.InvalidCatalogRecord;
        if (ordinal.len != 4) return error.InvalidCatalogRecord;
        const value = std.fmt.parseInt(u16, ordinal, 16) catch return error.InvalidCatalogRecord;
        var ordinal_buf: [4]u8 = undefined;
        if (value >= progress.max_owners or !std.mem.eql(u8, ordinal, try std.fmt.bufPrint(&ordinal_buf, "{x:0>4}", .{value}))) return error.InvalidCatalogRecord;
        if (std.mem.eql(u8, kind, "proof")) {
            const action = parts.next() orelse return error.InvalidCatalogRecord;
            if (action.len != 1 or action[0] < '0' or action[0] > '6') return error.InvalidCatalogRecord;
        }
    } else if (std.mem.eql(u8, kind, "group")) {
        _ = try tableSuffix(parts.next() orelse return error.InvalidCatalogRecord);
    }
    if (parts.next() != null) return error.InvalidCatalogRecord;
    return group;
}

pub fn planPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}plan:{d}:", .{ prefix, group });
}
pub fn activePrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}active:{d}:", .{ prefix, group });
}
pub fn headPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}head:{d}:", .{ prefix, group });
}
pub fn ownersPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}owner:{d}:", .{ prefix, group });
}
pub fn ownerGroupsPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}group:{d}:", .{ prefix, group });
}
pub fn inputsPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}inputs:{d}:", .{ prefix, group });
}
pub fn dispatchPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}dispatch:{d}:", .{ prefix, group });
}
pub fn proofsPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}proof:{d}:", .{ prefix, group });
}
pub fn proofKey(buf: []u8, group: u64, table: u64, ordinal: u16, action: progress.Action) ![]const u8 {
    if (ordinal >= progress.max_owners or table == 0) return error.InvalidIndexPublicationCandidate;
    return std.fmt.bufPrint(buf, "{s}proof:{d}:{x:0>16}:{x:0>4}:{d}", .{ prefix, group, table, ordinal, @backingInt(action) });
}

/// Read accepted evidence under its original enrollment. The current
/// reporter may already have changed, so a fresh signing grant cannot
/// stand in for the historical verifier. Decode before subsequent reads
/// invalidate the transaction's borrowed proof bytes.
pub fn readRetainedProof(alloc: Allocator, reader: anytype, group: u64, head: progress.Head, owner: progress.OwnerState, action: progress.Action) !StoredProof.Decoded {
    var buf: [192]u8 = undefined;
    const bytes = (try optionalGet(reader, try proofKey(&buf, group, head.table_id, owner.owner.ordinal, action))) orelse return error.InvalidCatalogRecord;
    const decoded = try storedProof(alloc, bytes, head, owner, action);
    const signed = &decoded.signed;
    const confirmed = try hybrid_proof.retainedEnrollment(alloc, reader, group, signed.proof.identity);
    const public = try hybrid_proof.ReleasedRecord.indexOwnerVerifier(reader, group, confirmed, signed);
    signed.requireVerifier(public) catch return error.InvalidCatalogRecord;
    return decoded;
}

/// Check the encoded proof against the owner record. Callers must also
/// confirm the original enrollment, cached per owner in verifyOwned.
fn storedProof(alloc: Allocator, bytes: []const u8, head: progress.Head, owner: progress.OwnerState, action: progress.Action) !StoredProof.Decoded {
    const decoded = try StoredProof.decode(alloc, bytes);
    const signed = decoded.signed;
    if (signed.receipt.action != action or !std.meta.eql(signed.receipt.owner, owner.owner) or
        !std.mem.eql(u8, &signed.receipt.candidate_digest, &head.candidate_digest) or
        !std.mem.eql(u8, &signed.receipt.reservation_digest, &head.reservation_digest) or
        !std.mem.eql(u8, &try signed.receipt.digest(), &owner.receipts[@backingInt(action)]) or
        !std.mem.eql(u8, &try signed.commitment(), &owner.attestations[@backingInt(action)])) return error.InvalidCatalogRecord;
    return decoded;
}
pub fn inputsKey(buf: []u8, group: u64, table: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}inputs:{d}:{x:0>16}", .{ prefix, group, table });
}
pub fn dispatchKey(buf: []u8, group: u64, table: u64, ordinal: u16) ![]const u8 {
    if (ordinal >= progress.max_owners) return error.InvalidIndexPublicationCandidate;
    return std.fmt.bufPrint(buf, "{s}dispatch:{d}:{x:0>16}:{x:0>4}", .{ prefix, group, table, ordinal });
}
pub fn ownerGroupKey(buf: []u8, group: u64, table: u64, owner_group: u64) ![]const u8 {
    if (table == 0 or owner_group == 0) return error.InvalidCatalogRecord;
    return std.fmt.bufPrint(buf, "{s}group:{d}:{x:0>16}:{x:0>16}", .{ prefix, group, table, owner_group });
}

/// Fixed-size point directory, shared by owner dispatch and reverse cohort
/// verification. It is not a namespace source or independent job authority.
pub fn ownerOrdinal(reader: anytype, group: u64, table: u64, owner_group: u64) !u16 {
    var buf: [160]u8 = undefined;
    const bytes = try reader.get(try ownerGroupKey(&buf, group, table, owner_group));
    if (bytes.len != 2) return error.InvalidCatalogRecord;
    const ordinal = std.mem.readInt(u16, bytes[0..2], .big);
    if (ordinal >= progress.max_owners) return error.InvalidCatalogRecord;
    return ordinal;
}
pub fn planKey(buf: []u8, group: u64, table: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}plan:{d}:{x:0>16}", .{ prefix, group, table });
}
pub fn activeKey(buf: []u8, group: u64, table: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}active:{d}:{x:0>16}", .{ prefix, group, table });
}
pub fn headKey(buf: []u8, group: u64, table: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}head:{d}:{x:0>16}", .{ prefix, group, table });
}
pub fn ownerKey(buf: []u8, group: u64, table: u64, ordinal: u16) ![]const u8 {
    if (ordinal >= progress.max_owners) return error.InvalidIndexPublicationCandidate;
    return std.fmt.bufPrint(buf, "{s}owner:{d}:{x:0>16}:{x:0>4}", .{ prefix, group, table, ordinal });
}

pub const SourceKey = union(enum) { plan: u64, active: u64 };
pub fn sourceKey(key: []const u8, group: u64) !?SourceKey {
    var buf: [160]u8 = undefined;
    const plans = try planPrefix(&buf, group);
    if (std.mem.startsWith(u8, key, plans)) return .{ .plan = try tableSuffix(key[plans.len..]) };
    const active = try activePrefix(&buf, group);
    if (std.mem.startsWith(u8, key, active)) return .{ .active = try tableSuffix(key[active.len..]) };
    return null;
}
fn tableSuffix(bytes: []const u8) !u64 {
    if (bytes.len != 16) return error.InvalidCatalogRecord;
    for (bytes) |c| if (!(c >= '0' and c <= '9') and !(c >= 'a' and c <= 'f')) return error.InvalidCatalogRecord;
    const id = std.fmt.parseInt(u64, bytes, 16) catch return error.InvalidCatalogRecord;
    if (id == 0) return error.InvalidCatalogRecord;
    return id;
}

/// A fresh begin CASes the exact terminal predecessor head (or true absence).
/// Random job IDs alone cannot prevent replay after multiple canceled attempts
/// against an unchanged public schema. Old owner rows are replaced/trimmed in
/// the same transaction, keeping retained storage bounded after DDL churn.
pub const Begin = struct {
    expected_head: ?[progress.Head.encoded_len]u8 = null,
    plan: Plan,
};

/// Private coordinator admission. Ingress must own this recovery identity
/// before submission; an ambiguous begin is resolved by admission_status.
pub const BeginRequest = struct {
    metadata_incarnation: [32]u8,
    begin: Begin,

    pub fn observation(self: @This(), prepared: *const Prepared) !AdmissionRequest {
        // An observation is computed from a prepared frame. Never pair that
        // frame with a different command, even if the plan ID was reused.
        const plan = self.begin.plan;
        try plan.validateCommandFence();
        if (!std.meta.eql(plan.index_command_fence, prepared.index_command_fence)) return error.InvalidGenerationPublication;
        if (plan.index_command_fence) |fence| {
            const expected = std.fmt.bytesToHex(fence.backend.incarnation, .lower);
            if (!std.mem.eql(u8, &expected, &self.metadata_incarnation)) return error.InvalidGenerationPublication;
        }
        const request: AdmissionRequest = .{ .metadata_incarnation = self.metadata_incarnation, .table_id = self.begin.plan.before.table_id, .id = self.begin.plan.id, .plan_digest = prepared.head.plan_digest };
        try request.validate();
        if (prepared.head.table_id != request.table_id or !std.mem.eql(u8, &prepared.head.plan_id, &request.id))
            return error.InvalidGenerationPublication;
        return request;
    }
};

/// Trusted ingress supplies logical intent, never topology or receipt authority.
pub const PrepareRequest = struct {
    guard: domain.RelationMutationGuard,
    index_name: []const u8,

    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        if (self.guard.owner.kind != .table or self.guard.hasDefinitionIntent() or
            !std.mem.eql(u8, self.guard.target.name, self.guard.logical_table)) return error.InvalidCatalogMutation;
        try (names.Key{ .namespace_id = 1, .name = self.index_name }).validate();
    }
};

/// One metadata snapshot, scoped to one authorized table. This is preparation
/// evidence, not a durable reservation, owner receipt or root-adoption grant.
pub const PrepareCut = struct {
    pub const max_wire_bytes = max_bytes;
    /// The catalog group that supplied the table and range identities.
    metadata_group_id: u64,
    metadata_incarnation: [32]u8,
    namespace_id: u64,
    table_guard: domain.RelationMutationGuard,
    before: records.TableRecord,
    ranges: []const records.RangeRecord,
    authority: progress.Authority,
    expected_head: ?[progress.Head.encoded_len]u8 = null,

    pub fn requireRequest(self: @This(), alloc: Allocator, request: PrepareRequest) !void {
        try request.validate();
        try self.table_guard.validate();
        const expected = request.guard;
        const actual = self.table_guard;
        if (self.metadata_group_id == 0) return error.InvalidCatalogRecord;
        if (self.namespace_id == 0 or !local.metadata_incarnation.isValid(self.metadata_incarnation) or
            !actual.owner.eql(expected.owner) or !std.mem.eql(u8, &actual.incarnation, &expected.incarnation) or
            !std.mem.eql(u8, actual.target.database, expected.target.database) or
            !std.mem.eql(u8, actual.target.namespace, expected.target.namespace) or
            !std.mem.eql(u8, actual.target.name, expected.target.name) or
            !std.mem.eql(u8, actual.logical_table, expected.logical_table) or actual.hasDefinitionIntent() or
            self.before.table_id != expected.owner.table_id or self.before.name.len == 0 or
            !std.mem.eql(u8, &digest(self.before.schema_json), &expected.owner.schema_digest)) return error.CatalogGenerationChanged;
        // Authority comes from the metadata snapshot. The plan retains it for
        // every owner; Raft observations must never become native aliases.
        var relation_incarnation: [16]u8 = undefined;
        _ = std.fmt.hexToBytes(&relation_incarnation, &self.metadata_incarnation) catch return error.InvalidMetadataIncarnation;
        if (!std.mem.eql(u8, &relation_incarnation, &actual.incarnation)) return error.CatalogGenerationChanged;
        if (self.ranges.len == 0 or self.ranges.len > progress.max_owners) return error.InvalidGenerationPublication;
        var groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer groups.deinit(alloc);
        for (self.ranges) |range| {
            if (range.table_id != self.before.table_id or range.group_id == 0 or
                (try groups.getOrPut(alloc, range.group_id)).found_existing) return error.GenerationPublicationChanged;
        }
        try manager.validateCompleteKeyspaceRanges(self.ranges);
        if (self.expected_head) |bytes| {
            const head = try progress.Head.decode(&bytes);
            if (head.table_id != self.before.table_id or (head.phase != .published and head.phase != .canceled))
                return error.GenerationPublicationChanged;
        }
    }

    pub fn encode(self: @This(), alloc: Allocator) ![]u8 {
        return @constCast(try encodeBounded(alloc, self));
    }
};

/// Namespace readers need definitions, not owner receipt arrays. Allocate the
/// projected strings independently: a subsequent transactional point read may
/// invalidate a borrowed store value.
pub const Projection = struct {
    format_version: u16 = 1,
    index_command_fence: ?CommandFence = null,
    id: Id,
    namespace_id: u64,
    before: Table,
    after: Table,
    const Table = struct { table_id: u64, name: []const u8, schema_json: []const u8, indexes_json: []const u8 = "{}", sql_native_indexes_json: []const u8 = "" };

    pub fn decode(a: Allocator, bytes: []const u8, table_id: u64) !std.json.Parsed(Projection) {
        if (bytes.len == 0 or bytes.len > max_bytes) return error.InvalidCatalogRecord;
        var parsed = try record_reader.parseFromSlice(Projection, a, bytes, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
        errdefer parsed.deinit();
        const p = parsed.value;
        validatePlanFormat(p.format_version, p.index_command_fence) catch return error.InvalidCatalogRecord;
        if (std.mem.allEqual(u8, &p.id, 0) or p.namespace_id == 0 or table_id == 0 or
            p.before.table_id != table_id or p.after.table_id != table_id or
            !std.mem.eql(u8, p.before.name, p.after.name) or p.before.schema_json.len == 0 or p.after.schema_json.len == 0)
            return error.InvalidCatalogRecord;
        return parsed;
    }

    pub fn sourceDigest(self: Projection, a: Allocator) !Digest {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly.relation-index-source.v1");
        if (self.index_command_fence) |fence| fence.hashInto(&hash);
        hash.update(&self.id);
        var number: [8]u8 = undefined;
        for ([_]u64{ self.namespace_id, self.before.table_id }) |n| {
            std.mem.writeInt(u64, &number, n, .big);
            hash.update(&number);
        }
        for ([_][]const u8{ self.before.name, self.before.schema_json, self.after.schema_json }) |bytes| {
            std.mem.writeInt(u64, &number, bytes.len, .big);
            hash.update(&number);
            hash.update(bytes);
        }
        for ([_]Table{ self.before, self.after }) |table| {
            if (table.sql_native_indexes_json.len == 0) continue;
            var bindings = try local.system_catalog_relation_names.native_indexes.read(a, table.sql_native_indexes_json, table.indexes_json);
            defer bindings.deinit();
            hash.update("native-index-names");
            for (bindings.entries) |binding| {
                std.mem.writeInt(u64, &number, binding.name.len, .big);
                hash.update(&number);
                hash.update(binding.name);
                std.mem.writeInt(u64, &number, binding.incarnation, .big);
                hash.update(&number);
            }
        }
        var out: Digest = undefined;
        hash.final(&out);
        return out;
    }
};

fn digest(bytes: []const u8) Digest {
    var out: Digest = undefined;
    std.crypto.hash.Blake3.hash(bytes, &out, .{});
    return out;
}

/// Counting writer rejects oversized/escaped plans before the first frame
/// allocation. It also bounds work for callers constructing plans in memory,
/// not just for a network decoder which already checked the incoming frame.
const FrameBudget = struct {
    remaining: usize = max_bytes,
    writer: std.Io.Writer = .{ .vtable = &.{ .drain = drain }, .buffer = &.{} },

    fn drain(w: *std.Io.Writer, data: []const []const u8, splat: usize) std.Io.Writer.Error!usize {
        const self: *FrameBudget = @alignCast(@fieldParentPtr("writer", w));
        var count = std.math.mul(usize, data[data.len - 1].len, splat) catch return error.WriteFailed;
        for (data[0 .. data.len - 1]) |bytes| count = std.math.add(usize, count, bytes.len) catch return error.WriteFailed;
        if (count > self.remaining) return error.WriteFailed;
        self.remaining -= count;
        return count;
    }
};

fn encodeBounded(alloc: Allocator, value: anytype) ![]const u8 {
    var budget: FrameBudget = .{};
    std.json.Stringify.value(value, .{}, &budget.writer) catch return error.IndexPublicationTooLarge;
    const bytes = try alloc.alloc(u8, max_bytes - budget.remaining);
    errdefer alloc.free(bytes);
    var writer: std.Io.Writer = .fixed(bytes);
    std.json.Stringify.value(value, .{}, &writer) catch return error.InvalidIndexPublicationCandidate;
    if (writer.end != bytes.len) return error.InvalidIndexPublicationCandidate;
    return bytes;
}

pub const Owner = struct {
    range: records.RangeRecord,
    namespace: local.storage_db_doc_identity.Namespace,
    admission_epoch: u64,
    catalog_digest: Digest,
    receipt_authority: progress.Authority,
};

/// The decision needs table declarations, not a second owned copy of the
/// potentially multi-megabyte base64 predecessor catalog. Project from the
/// existing immutable inputs without reading/decoding the owner cohort.
pub const DecisionInputs = struct {
    format_version: u16 = 1,
    id: Id,
    plan_digest: Digest,
    namespace_id: u64,
    index_name: []const u8,
    table_guard: domain.RelationMutationGuard,
    before: records.TableRecord,
    after: records.TableRecord,
};

fn requireInputsHead(input: anytype, head: progress.Head) !void {
    try head.validate();
    if (!std.meta.eql(try readerRequirements(input.before, input.after), head.reader_requirements)) return error.InvalidCatalogRecord;
    if (input.format_version != 1 or !std.mem.eql(u8, &input.id, &head.plan_id) or
        !std.mem.eql(u8, &input.plan_digest, &head.plan_digest) or input.namespace_id == 0 or
        input.before.table_id != head.table_id or input.after.table_id != head.table_id or
        input.index_name.len == 0) return error.InvalidCatalogRecord;
}

/// Shared, immutable worker input. Decode once at admission, not once per page
/// and not once per owner inside the durable metadata representation.
pub const Inputs = struct {
    format_version: u16 = 1,
    id: Id,
    plan_digest: Digest,
    namespace_id: u64,
    index_name: []const u8,
    table_guard: domain.RelationMutationGuard,
    before: records.TableRecord,
    after: records.TableRecord,
    catalog_before_b64: []const u8,

    /// Pack immutable bytes once for owner admission. The physical owner
    /// compiles the candidate against its actual catalog and verifies the head
    /// fingerprints; doing that compilation here as well would duplicate work.
    pub fn prepareNativeManifest(self: Inputs, a: Allocator, head: progress.Head) !native_control.Manifest {
        return self.prepareManifest(a, head);
    }

    pub fn prepareManifest(self: Inputs, a: Allocator, head: progress.Head) !local.storage_db_relational_index_inputs.Prepared {
        try self.requireHead(head);
        try self.table_guard.validate();
        var budget: FrameBudget = .{};
        std.json.Stringify.value(self, .{}, &budget.writer) catch return error.IndexPublicationTooLarge;
        const length = std.base64.standard.Decoder.calcSizeForSlice(self.catalog_before_b64) catch return error.InvalidIndexPublicationCandidate;
        if (length == 0 or length > local.storage_db_relational_integrity_catalog.max_catalog_bytes) return error.InvalidIndexPublicationCandidate;
        const predecessor = try a.alloc(u8, length);
        defer a.free(predecessor);
        std.base64.standard.Decoder.decode(predecessor, self.catalog_before_b64) catch return error.InvalidIndexPublicationCandidate;
        return native_control.Manifest.init(a, .{
            .before_json = self.before.schema_json,
            .after_json = self.after.schema_json,
            .predecessor = predecessor,
            .name = self.index_name,
        });
    }

    /// Admission rebuilds the typed logical candidate and verifies BOTH admitted
    /// fingerprints. The projected plan ID/checksum is not a substitute for
    /// schema, index-pair and catalog validation. No owner-cohort decode occurs.
    pub fn prepareCandidate(self: Inputs, a: Allocator, head: progress.Head) !candidate_mod.Candidate {
        try self.requireHead(head);
        var budget: FrameBudget = .{};
        std.json.Stringify.value(self, .{}, &budget.writer) catch return error.IndexPublicationTooLarge;
        var candidate = try prepareInputCandidate(a, self);
        errdefer candidate.deinit();
        if (!std.mem.eql(u8, &digest(candidate.next.value), &head.candidate_digest) or
            !std.mem.eql(u8, &digest(candidate.reservation.value), &head.reservation_digest)) return error.InvalidIndexPublicationCandidate;
        return candidate;
    }

    fn requireHead(self: Inputs, head: progress.Head) !void {
        try requireInputsHead(self, head);
    }
};

/// The hot owner projection contains no schema/catalog JSON or owner cohort.
/// The table guard and successor identity support indexed live-catalog checks;
/// the complete owner descriptor is independently bound by fence_digest.
pub const Dispatch = struct {
    format_version: u16 = 3,
    id: Id,
    plan_digest: Digest,
    ordinal: u16,
    namespace_id: u64,
    index_name_digest: Digest,
    table_guard: domain.RelationMutationGuard,
    table_name: []const u8,
    successor_schema_version: u32,
    successor_schema_digest: Digest,
    native_inputs_digest: Digest,
    native_schema_digest: Digest,
    native_claim_allocation: u64,
    owner: Owner,

    pub fn nativeIdentity(self: Dispatch, expected: progress.Owner) !native_control.Identity {
        return self.executionIdentity(expected, .native);
    }

    fn executionIdentity(self: Dispatch, expected: progress.Owner, authority: progress.Authority) !raft_control.Identity {
        try self.requireOwner(expected);
        if (self.owner.receipt_authority != authority) return error.InvalidGenerationPublication;
        const identity: raft_control.Identity = .{
            .id = self.id,
            .plan_digest = self.plan_digest,
            .owner_digest = expected.fence_digest,
            .ordinal = self.ordinal,
            .namespace = self.owner.namespace,
            .owner_group_id = self.owner.range.group_id,
        };
        try identity.validate();
        return identity;
    }

    /// Immutable provenance verification, not live permission. Recovery passes
    /// its actual historical incarnation without fabricating an OwnerDecision.
    pub fn requireBinding(self: Dispatch, head: progress.Head, identity: progress.Owner, observed: local.storage_db_relational_index_owner_job.Binding, authority: progress.Authority, incarnation: Digest) !void {
        try head.validate();
        if (head.table_id != identity.namespace.table_id or identity.ordinal >= head.owner_count or
            !std.mem.eql(u8, &head.plan_id, &identity.plan_id) or !std.mem.eql(u8, &head.plan_digest, &identity.plan_digest)) return error.InvalidCatalogRecord;
        try self.requireOwner(identity);
        try self.requireIncarnation(incarnation);
        _ = try observed.encode();
        if (observed.authority != authority or identity.authority != authority or !std.mem.eql(u8, &observed.id, &identity.plan_id) or
            !std.mem.eql(u8, &observed.plan_digest, &identity.plan_digest) or
            !std.mem.eql(u8, &observed.owner_digest, &identity.fence_digest) or observed.ordinal != identity.ordinal or
            !observed.fence.eql(try privateIndexFence(self.id, self.owner)) or
            !std.mem.eql(u8, &observed.integrity_candidate, &head.candidate_digest) or
            !std.mem.eql(u8, &observed.integrity_reserved, &head.reservation_digest) or
            !std.mem.eql(u8, &observed.schema_before, &self.native_schema_digest) or
            !std.mem.eql(u8, &observed.inputs_digest, &self.native_inputs_digest) or
            observed.physical_reserved.schema_version != self.table_guard.owner.schema_version or
            observed.physical_candidate.schema_version != self.successor_schema_version) return error.PrivateIndexOwnerJobChanged;
    }

    fn requireIncarnation(self: Dispatch, expected: Digest) !void {
        const incarnation = std.fmt.bytesToHex(self.table_guard.incarnation, .lower);
        if (!std.mem.eql(u8, &expected, &incarnation)) return error.GenerationPublicationChanged;
    }

    fn requireOwner(d: Dispatch, expected: progress.Owner) !void {
        try (progress.OwnerState{ .owner = expected }).validate();
        if (d.format_version != 3 or std.mem.allEqual(u8, &d.index_name_digest, 0) or d.native_claim_allocation == 0 or std.mem.allEqual(u8, &d.native_schema_digest, 0) or std.mem.allEqual(u8, &d.native_inputs_digest, 0) or !std.mem.eql(u8, &d.id, &expected.plan_id) or
            !std.mem.eql(u8, &d.plan_digest, &expected.plan_digest) or d.ordinal != expected.ordinal or
            d.namespace_id == 0 or d.table_name.len == 0 or d.successor_schema_version == 0 or
            d.owner.range.group_id != expected.group_id or !d.owner.namespace.eql(expected.namespace) or
            d.owner.range.table_id != expected.namespace.table_id or
            manager.rangeDocIdentityShardId(d.owner.range) != expected.namespace.shard_id or
            manager.rangeDocIdentityRangeId(d.owner.range) != expected.namespace.range_id or
            d.owner.receipt_authority != expected.authority or
            !std.mem.eql(u8, &try ownerFenceDigest(d.owner), &expected.fence_digest)) return error.InvalidCatalogRecord;
        try d.table_guard.validate();
        if (d.table_guard.owner.kind != .table or d.table_guard.owner.table_id != expected.namespace.table_id or
            d.table_guard.hasDefinitionIntent() or
            d.successor_schema_version != (std.math.add(u32, d.table_guard.owner.schema_version, 1) catch return error.InvalidCatalogRecord) or
            !std.mem.eql(u8, d.table_guard.target.name, d.table_guard.logical_table)) return error.InvalidCatalogRecord;
        _ = privateIndexFence(d.id, d.owner) catch return error.InvalidCatalogRecord;
    }
};

/// Preserve both halves of the full publication ID, matching the existing
/// generation-publication fence convention. Never synthesize Raft positions
/// from these control identities or the separately admitted source epoch.
fn privateIndexFence(id: Id, owner: Owner) !local.storage_db_relational_integrity_topology_contract.Fence {
    const fence: local.storage_db_relational_integrity_topology_contract.Fence = .{
        .role = .index_build,
        .transition_id = std.mem.readInt(u64, id[0..8], .little),
        .attempt = std.mem.readInt(u64, id[8..16], .little),
        .admission_epoch = owner.admission_epoch,
        .peer_group_id = owner.range.group_id,
        .owner_group_id = owner.range.group_id,
        .namespace = owner.namespace,
        .catalog_digest = owner.catalog_digest,
    };
    _ = try fence.encode();
    return fence;
}

/// These reads own every decoded string before another transactional get can
/// invalidate borrowed bytes. A projection is not authority by itself: callers
/// must independently recheck the live phase, lifecycle lock and catalog cut.
pub fn readDecisionInputs(a: Allocator, txn: anytype, group: u64, head: progress.Head) !std.json.Parsed(DecisionInputs) {
    try head.validate();
    var buf: [160]u8 = undefined;
    const bytes = try txn.get(try inputsKey(&buf, group, head.table_id));
    if (bytes.len == 0 or bytes.len > max_bytes) return error.InvalidCatalogRecord;
    var parsed = try record_reader.parseFromSlice(DecisionInputs, a, bytes, .{ .ignore_unknown_fields = true, .allocate = .alloc_always });
    errdefer parsed.deinit();
    try requireInputsHead(parsed.value, head);
    try parsed.value.table_guard.validate();
    return parsed;
}

pub fn readInputs(a: Allocator, txn: anytype, group: u64, head: progress.Head) !std.json.Parsed(Inputs) {
    try head.validate();
    var buf: [160]u8 = undefined;
    const bytes = try txn.get(try inputsKey(&buf, group, head.table_id));
    if (bytes.len == 0 or bytes.len > max_bytes) return error.InvalidCatalogRecord;
    var parsed = try record_reader.parseFromSlice(Inputs, a, bytes, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    try parsed.value.requireHead(head);
    try parsed.value.table_guard.validate();
    return parsed;
}

pub fn readDispatch(a: Allocator, txn: anytype, group: u64, expected: progress.Owner) !std.json.Parsed(Dispatch) {
    try (progress.OwnerState{ .owner = expected }).validate();
    var buf: [160]u8 = undefined;
    const bytes = try txn.get(try dispatchKey(&buf, group, expected.namespace.table_id, expected.ordinal));
    if (bytes.len == 0 or bytes.len > max_bytes) return error.InvalidCatalogRecord;
    var parsed = try record_reader.parseFromSlice(Dispatch, a, bytes, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    try parsed.value.requireOwner(expected);
    return parsed;
}

/// Call only for an owner from a bounded, validated frame. Hash directly into
/// the writer, without allocating another serialized copy per owner.
pub fn ownerFenceDigest(owner: Owner) !Digest {
    var hasher = std.crypto.hash.Blake3.init(.{});
    hasher.update("antfly:index-build-owner:v1");
    var hashing = std.Io.Writer.Hashing(std.crypto.hash.Blake3).initHasher(hasher, &.{});
    try std.json.Stringify.value(owner, .{}, &hashing.writer);
    var out: Digest = undefined;
    hashing.hasher.final(&out);
    return out;
}

/// Shared validation for original admission and its independently fetched
/// worker input. Candidate allocations cannot retain this temporary arena.
fn prepareInputCandidate(alloc: Allocator, input: anytype) !candidate_mod.Candidate {
    // The caller validates either the admission plan or the independent
    // worker projection. Only the former may carry a live command fence.
    if (input.index_name.len == 0 or input.index_name.len > names.max_name_bytes)
        return error.InvalidIndexPublicationCandidate;
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const s = scratch.allocator();
    try input.table_guard.validate();
    if (input.table_guard.owner.kind != .table or input.table_guard.hasDefinitionIntent() or
        input.table_guard.owner.table_id != input.before.table_id or
        !std.mem.eql(u8, input.table_guard.target.name, input.table_guard.logical_table) or
        input.table_guard.owner.schema_version != try @import("../../api/tables.zig").schemaVersion(input.before.schema_json) or
        !std.mem.eql(u8, &input.table_guard.owner.schema_digest, &digest(input.before.schema_json)))
        return error.InvalidIndexPublicationCandidate;
    try shape.requireTableImages(s, input.before, input.after);
    const length = std.base64.standard.Decoder.calcSizeForSlice(input.catalog_before_b64) catch return error.InvalidIndexPublicationCandidate;
    if (length == 0 or length > local.storage_db_relational_integrity_catalog.max_catalog_bytes) return error.InvalidIndexPublicationCandidate;
    const predecessor = try s.alloc(u8, length);
    std.base64.standard.Decoder.decode(predecessor, input.catalog_before_b64) catch return error.InvalidIndexPublicationCandidate;
    var candidate = try candidate_mod.Candidate.prepare(alloc, input.before.table_id, input.before.schema_json, input.after.schema_json, predecessor, input.index_name);
    errdefer candidate.deinit();
    if (!try @import("../../api/tables.zig").foreignKeyPublicationIndexesValid(s, input.before.name, input.before.indexes_json, input.after.indexes_json, input.after.schema_json, candidate.next.catalog.schema_version, input.before.full_text_read_index))
        return error.InvalidIndexPublicationCandidate;
    return candidate;
}

fn validatePlanFormat(version: u16, scope: ?CommandFence) !void {
    if (scope) |fence| {
        if (version != Plan.scoped_format_version) return error.InvalidIndexPublicationCandidate;
        fence.validate() catch return error.InvalidIndexPublicationCandidate;
    } else if (version != 1) return error.InvalidIndexPublicationCandidate;
}

pub const Plan = struct {
    // Version one readers must reject a scoped plan even if a reader
    // projects fields with ignore_unknown_fields. Keep unscoped v1 frames
    // byte-for-byte identical so their existing head digests still verify.
    pub const scoped_format_version: u16 = 2;

    format_version: u16 = 1,
    index_command_fence: ?CommandFence = null,
    id: Id,
    namespace_id: u64,
    index_name: []const u8,
    table_guard: domain.RelationMutationGuard,
    before: records.TableRecord,
    after: records.TableRecord,
    catalog_before_b64: []const u8,
    /// Keyspace order, not arrival order. Full range descriptors bind restore,
    /// placement and physical identity fields, not only routing boundaries.
    owners: []const Owner,

    pub fn beginDecoderVersion(self: Plan) u16 {
        return @import("../topology_protocol.zig").indexPublicationBeginVersion(self.index_command_fence != null or
            self.before.sql_persistence != null or self.after.sql_persistence != null);
    }

    pub fn nativeJsonSkipField(self: Plan, comptime field: []const u8) bool {
        return (comptime std.mem.eql(u8, field, "index_command_fence")) and self.index_command_fence == null;
    }

    pub fn jsonStringify(self: Plan, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(Plan).@"struct".field_names) |field| {
            if (!self.nativeJsonSkipField(field)) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }

    pub fn validateCommandFence(self: Plan) !void {
        try validatePlanFormat(self.format_version, self.index_command_fence);
        if (self.index_command_fence) |fence| {
            if (!std.mem.eql(u8, &fence.backend.incarnation, &self.table_guard.incarnation)) return error.InvalidIndexPublicationCandidate;
        }
    }

    pub fn prepare(self: Plan, alloc: Allocator) !Prepared {
        try self.validateCommandFence();
        if (std.mem.allEqual(u8, &self.id, 0) or
            self.namespace_id == 0 or self.index_name.len == 0 or self.index_name.len > names.max_name_bytes or
            self.owners.len == 0 or self.owners.len > progress.max_owners)
            return error.InvalidIndexPublicationCandidate;
        // The catalog selects a single initialized image for TEMP and
        // UNLOGGED. A request cannot replace that owner with a Raft route.
        if (self.before.sql_persistence != null and (self.owners.len != 1 or self.owners[0].receipt_authority != .native))
            return error.InvalidIndexPublicationCandidate;
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const a = arena.allocator();
        const frame = try encodeBounded(a, self);
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const s = scratch.allocator();
        var candidate = try prepareInputCandidate(alloc, self);
        errdefer candidate.deinit();
        const ranges = try s.alloc(records.RangeRecord, self.owners.len);
        // Membership checks are linear even for the maximum owner cohort.
        var groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer groups.deinit(s);
        const before_digest = digest(candidate.reservation.expected.?);
        for (self.owners, ranges) |owner, *range| {
            range.* = owner.range;
            _ = privateIndexFence(self.id, owner) catch return error.InvalidIndexPublicationCandidate;
            if (owner.range.table_id != self.before.table_id or owner.range.group_id == 0 or owner.admission_epoch == 0 or
                owner.namespace.table_id != self.before.table_id or
                owner.namespace.shard_id != manager.rangeDocIdentityShardId(owner.range) or
                owner.namespace.range_id != manager.rangeDocIdentityRangeId(owner.range) or
                !std.mem.eql(u8, &owner.catalog_digest, &before_digest)) return error.InvalidIndexPublicationCandidate;
            if ((try groups.getOrPut(s, owner.range.group_id)).found_existing) return error.InvalidIndexPublicationCandidate;
        }
        manager.validateCompleteKeyspaceRanges(ranges) catch return error.InvalidIndexPublicationCandidate;
        // Each owner and worker receives the commitment to the command,
        // never its live authorization. Recovery can finish an admitted
        // publication after the originating statement has completed.
        const plan_digest = digest(frame);
        const owners = try a.alloc(progress.OwnerState, self.owners.len);
        for (self.owners, owners, 0..) |owner, *state, ordinal| {
            // The head's plan digest binds namespace, exact before/after images
            // and all owners. This owner digest also binds its full local cut.
            state.* = .{ .owner = .{
                .plan_id = self.id,
                .plan_digest = plan_digest,
                .ordinal = @intCast(ordinal),
                .group_id = owner.range.group_id,
                .namespace = owner.namespace,
                .authority = owner.receipt_authority,
                .fence_digest = try ownerFenceDigest(owner),
            } };
            try state.validate();
        }
        const head: progress.Head = .{
            .reader_requirements = try readerRequirements(self.before, self.after),
            .plan_id = self.id,
            .plan_digest = plan_digest,
            .candidate_digest = digest(candidate.next.value),
            .reservation_digest = digest(candidate.reservation.value),
            .table_id = self.before.table_id,
            .owner_count = @intCast(self.owners.len),
        };
        try head.validate();
        const inputs = try encodeBounded(a, Inputs{
            .id = self.id,
            .plan_digest = plan_digest,
            .namespace_id = self.namespace_id,
            .index_name = self.index_name,
            .table_guard = self.table_guard,
            .before = self.before,
            .after = self.after,
            .catalog_before_b64 = self.catalog_before_b64,
        });
        const dispatch = try a.alloc([]const u8, self.owners.len);
        const successor_version = try @import("../../api/tables.zig").schemaVersion(self.after.schema_json);
        const successor_digest = digest(self.after.schema_json);
        const native_inputs_digest = digest(candidate.inputs.bytes);
        const native_claim_allocation = (try local.storage_db_relational_integrity_catalog.privateIndexAllocationFromReservation(candidate.reservation.value, head.reservation_digest, head.table_id)).allocation;
        for (self.owners, dispatch, 0..) |owner, *bytes, ordinal| bytes.* = try encodeBounded(a, Dispatch{
            .id = self.id,
            .plan_digest = plan_digest,
            .ordinal = @intCast(ordinal),
            .namespace_id = self.namespace_id,
            .table_guard = self.table_guard,
            .table_name = self.before.name,
            .index_name_digest = digest(self.index_name),
            .successor_schema_version = successor_version,
            .successor_schema_digest = successor_digest,
            .native_inputs_digest = native_inputs_digest,
            .native_schema_digest = candidate.native_before_schema_digest,
            .native_claim_allocation = native_claim_allocation,
            .owner = owner,
        });
        const reservation: names.Entry.Reservation = .{ .successor = .{
            .table_id = self.before.table_id,
            .schema_version = candidate.next.catalog.schema_version,
            .schema_digest = digest(self.after.schema_json),
            .publication_id = self.id,
            .kind = .index,
            .phase = .reserved,
        } };
        try reservation.validate();
        return .{
            .arena = arena,
            .frame = frame,
            .index_command_fence = self.index_command_fence,
            .inputs = inputs,
            .dispatch = dispatch,
            .candidate = candidate,
            .head = head,
            .owners = owners,
            .name_key = .{ .namespace_id = self.namespace_id, .name = try a.dupe(u8, self.index_name) },
            .name_reservation = reservation,
        };
    }
};

/// All returned slices are owned. Progress application does not retain or
/// reserialize the immutable frame; it uses head + one owner record per ACK.
pub const Prepared = struct {
    arena: std.heap.ArenaAllocator,
    frame: []const u8,
    index_command_fence: ?CommandFence,
    inputs: []const u8,
    dispatch: []const []const u8,
    candidate: candidate_mod.Candidate,
    head: progress.Head,
    owners: []const progress.OwnerState,
    name_key: names.Key,
    name_reservation: names.Entry.Reservation,

    /// The caller must first revalidate the live table/name guard, complete
    /// range cut and protocol admission in this SAME transaction. Any error
    /// during staging requires abort; this helper never independently commits.
    const Predecessor = struct { count: u16, id: Id };

    /// Shared read-only CAS/exclusion checks. Preflight is not a lease: stage
    /// repeats these checks in the transaction that reserves the namespace.
    pub fn requireBegin(self: *const Prepared, txn: anytype, group: u64, expected_head: ?[progress.Head.encoded_len]u8) !Predecessor {
        if (self.index_command_fence) |fence| {
            if (fence.group != group) return error.CatalogGenerationChanged;
        }
        var buf: [160]u8 = undefined;
        const prior_bytes = txn.get(try headKey(&buf, group, self.head.table_id)) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        var old_count: u16 = 0;
        var old_id: Id = @splat(0);
        if (expected_head) |expected| {
            if (prior_bytes == null or !std.mem.eql(u8, prior_bytes.?, &expected)) return error.GenerationPublicationChanged;
            const prior = try progress.Head.decode(&expected);
            if (prior.table_id != self.head.table_id or (prior.phase != .published and prior.phase != .canceled) or
                std.mem.eql(u8, &prior.plan_id, &self.head.plan_id)) return error.GenerationPublicationChanged;
            old_count = prior.owner_count;
            old_id = prior.plan_id;
        } else {
            if (prior_bytes != null) return error.GenerationPublicationChanged;
            if (try optionalGet(txn, try planKey(&buf, group, self.head.table_id)) != null) return error.InvalidCatalogRecord;
            if (try optionalGet(txn, try inputsKey(&buf, group, self.head.table_id)) != null) return error.InvalidCatalogRecord;
            const owner_prefix = try std.fmt.bufPrint(&buf, "{s}owner:{d}:{x:0>16}:", .{ prefix, group, self.head.table_id });
            if (try txn.hasPrefix(owner_prefix)) return error.InvalidCatalogRecord;
            const group_prefix = try std.fmt.bufPrint(&buf, "{s}group:{d}:{x:0>16}:", .{ prefix, group, self.head.table_id });
            if (try txn.hasPrefix(group_prefix)) return error.InvalidCatalogRecord;
            const dispatch_prefix = try std.fmt.bufPrint(&buf, "{s}dispatch:{d}:{x:0>16}:", .{ prefix, group, self.head.table_id });
            if (try txn.hasPrefix(dispatch_prefix)) return error.InvalidCatalogRecord;
            const proofs_prefix = try std.fmt.bufPrint(&buf, "{s}proof:{d}:{x:0>16}:", .{ prefix, group, self.head.table_id });
            if (try txn.hasPrefix(proofs_prefix)) return error.InvalidCatalogRecord;
        }
        if (try optionalGet(txn, try activeKey(&buf, group, self.head.table_id)) != null) return error.GenerationPublicationChanged;
        if (try lifecycle.read(txn, group, self.head.table_id) != null) return error.GenerationPublicationChanged;
        return .{ .count = old_count, .id = old_id };
    }

    pub fn stageBegin(self: *const Prepared, txn: anytype, group: u64, expected_head: ?[progress.Head.encoded_len]u8) !void {
        const prior = try self.requireBegin(txn, group, expected_head);
        const old_count = prior.count;
        const old_id = prior.id;
        var buf: [160]u8 = undefined;
        try lifecycle.acquire(txn, group, self.head.table_id, .{ .kind = .index_build, .id = self.head.plan_id });
        // Remove the predecessor's group directory before overwriting ordinal
        // rows. Its cohort may have changed completely during terminal DDL.
        for (0..old_count) |i| {
            const old = try progress.OwnerState.decode(try txn.get(try ownerKey(&buf, group, self.head.table_id, @intCast(i))));
            if (old.owner.ordinal != i or !std.mem.eql(u8, &old.owner.plan_id, &old_id)) return error.InvalidCatalogRecord;
            try deleteProofs(txn, group, self.head.table_id, old);
            try txn.delete(try ownerGroupKey(&buf, group, self.head.table_id, old.owner.group_id));
        }
        try txn.put(try planKey(&buf, group, self.head.table_id), self.frame);
        try txn.put(try inputsKey(&buf, group, self.head.table_id), self.inputs);
        try txn.put(try headKey(&buf, group, self.head.table_id), &try self.head.encode());
        for (self.owners, 0..) |owner, i| {
            try txn.put(try ownerKey(&buf, group, self.head.table_id, @intCast(i)), &try owner.encode());
            try txn.put(try dispatchKey(&buf, group, self.head.table_id, @intCast(i)), self.dispatch[i]);
            var ordinal: [2]u8 = undefined;
            std.mem.writeInt(u16, &ordinal, @intCast(i), .big);
            try txn.put(try ownerGroupKey(&buf, group, self.head.table_id, owner.owner.group_id), &ordinal);
        }
        for (self.owners.len..@max(self.owners.len, old_count)) |i| {
            try txn.delete(try ownerKey(&buf, group, self.head.table_id, @intCast(i)));
            try txn.delete(try dispatchKey(&buf, group, self.head.table_id, @intCast(i)));
        }
        try txn.put(try activeKey(&buf, group, self.head.table_id), &self.head.plan_id);
    }

    pub fn deinit(self: *Prepared) void {
        self.candidate.deinit();
        self.arena.deinit();
        self.* = undefined;
    }
};

fn optionalGet(txn: anytype, key: []const u8) !?[]const u8 {
    return txn.get(key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

/// DROP removes the one retained terminal attempt, not an unbounded history.
/// Active jobs must finish their owner cleanup before ordinary table deletion.
fn deleteProofs(txn: anytype, group: u64, table: u64, owner: progress.OwnerState) !void {
    try @import("delivery_journal.zig").deleteOwner(txn, group, table, owner);
    var buf: [160]u8 = undefined;
    for (owner.attestations, 0..) |commitment, action| {
        if (!std.mem.allEqual(u8, &commitment, 0)) try txn.delete(try proofKey(&buf, group, table, owner.owner.ordinal, @fromBackingInt(@intCast(action))));
    }
}

pub fn deleteTerminal(txn: anytype, group: u64, table: u64) !bool {
    var buf: [160]u8 = undefined;
    const bytes = (try optionalGet(txn, try headKey(&buf, group, table))) orelse return false;
    const head = try progress.Head.decode(bytes);
    if (head.table_id != table or (head.phase != .published and head.phase != .canceled) or
        try optionalGet(txn, try activeKey(&buf, group, table)) != null) return error.GenerationPublicationChanged;
    for (0..head.owner_count) |i| {
        const owner = try progress.OwnerState.decode(try txn.get(try ownerKey(&buf, group, table, @intCast(i))));
        if (owner.owner.ordinal != i or !std.mem.eql(u8, &owner.owner.plan_id, &head.plan_id)) return error.InvalidCatalogRecord;
        try deleteProofs(txn, group, table, owner);
        try txn.delete(try ownerGroupKey(&buf, group, table, owner.owner.group_id));
        try txn.delete(try ownerKey(&buf, group, table, @intCast(i)));
        try txn.delete(try dispatchKey(&buf, group, table, @intCast(i)));
    }
    try txn.delete(try headKey(&buf, group, table));
    try txn.delete(try planKey(&buf, group, table));
    try txn.delete(try inputsKey(&buf, group, table));
    return true;
}

/// A checkpoint verifies the complete immutable cohort once. Normal owner ACKs
/// use only their fixed-size head/owner CAS and never invoke this full verifier.
pub fn verifyJob(a: Allocator, txn: anytype, group: u64, table: u64) !progress.Head {
    var verified = try verifyOwned(a, txn, group, table);
    defer verified.deinit();
    return verified.head;
}

pub const Verified = struct {
    plan: std.json.Parsed(Plan),
    prepared: Prepared,
    head: progress.Head,
    receipt_count: usize,
    delivery_counts: [2]usize,

    pub fn deinit(self: *Verified) void {
        self.prepared.deinit();
        self.plan.deinit();
        self.* = undefined;
    }
};

/// Historical table-scoped work has one initialized physical image. Its
/// reporter may change on clean adoption, but the image cannot. A pin was
/// never eligible for the historical classical-only policy.
pub const RetainedNativeImage = struct {
    descriptor: ?records.RelationPersistence.Descriptor = null,
    pin: ?records.RelationPersistence.PhysicalPin = null,

    pub fn require(self: *@This(), owner: progress.Owner, proof: RootProof, countersigned: bool) !void {
        const descriptor = self.descriptor orelse {
            if (proof.native_pin != null) return error.InvalidCatalogRecord;
            return;
        };
        const pin = proof.native_pin orelse return error.InvalidCatalogRecord;
        if (!countersigned or owner.authority != .native or proof.authority != .native or
            descriptor.owner_node_id != proof.identity.node_id or descriptor.owner_store_id != proof.identity.store_id or
            descriptor.data_generation != pin.data_generation or pin.table_id != owner.namespace.table_id or
            pin.shard_id != owner.namespace.shard_id or pin.range_id != owner.namespace.range_id)
            return error.InvalidCatalogRecord;
        if (self.pin) |previous| if (!previous.eql(pin)) return error.InvalidCatalogRecord;
        self.pin = pin;
    }
};

/// Keep the independently decoded plan alive for the metadata adapter's
/// current table/range/namespace checks, without parsing the frame a second time.
pub fn verifyOwned(a: Allocator, txn: anytype, group: u64, table: u64) !Verified {
    var buf: [160]u8 = undefined;
    const frame = try txn.get(try planKey(&buf, group, table));
    if (frame.len == 0 or frame.len > max_bytes) return error.InvalidCatalogRecord;
    const frame_digest = digest(frame);
    var parsed = record_reader.parseFromSlice(Plan, a, frame, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCatalogRecord,
    };
    errdefer parsed.deinit();
    if (parsed.value.index_command_fence) |fence| {
        if (fence.group != group) return error.InvalidCatalogRecord;
    }
    var prepared = parsed.value.prepare(a) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCatalogRecord,
    };
    errdefer prepared.deinit();
    const head = progress.Head.decode(try txn.get(try headKey(&buf, group, table))) catch return error.InvalidCatalogRecord;
    if (table != prepared.head.table_id or head.table_id != table or
        !std.mem.eql(u8, &head.plan_id, &prepared.head.plan_id) or
        !std.mem.eql(u8, &head.plan_digest, &frame_digest) or !std.mem.eql(u8, &head.plan_digest, &prepared.head.plan_digest) or
        !std.mem.eql(u8, &head.candidate_digest, &prepared.head.candidate_digest) or
        !std.mem.eql(u8, &head.reservation_digest, &prepared.head.reservation_digest) or head.owner_count != prepared.head.owner_count or
        !std.meta.eql(head.reader_requirements, prepared.head.reader_requirements))
        return error.InvalidCatalogRecord;
    if (!std.mem.eql(u8, try txn.get(try inputsKey(&buf, group, table)), prepared.inputs)) return error.InvalidCatalogRecord;
    var counts: [7]u16 = @splat(0);
    var receipt_count: usize = 0;
    var delivery_counts: [2]usize = @splat(0);
    var delivery_rows: [2]u64 = @splat(0);
    var completed_sources: u16 = 0;
    var cached_enrollment: ?root_enrollment.Identity = null;
    var image: RetainedNativeImage = .{ .descriptor = parsed.value.before.sql_persistence };
    for (prepared.owners, 0..) |expected, i| {
        const owner = progress.OwnerState.decode(try txn.get(try ownerKey(&buf, group, table, @intCast(i)))) catch return error.InvalidCatalogRecord;
        if (!std.meta.eql(owner.owner, expected.owner)) return error.InvalidCatalogRecord;
        if (try ownerOrdinal(txn, group, table, owner.owner.group_id) != i) return error.InvalidCatalogRecord;
        if (!std.mem.eql(u8, try txn.get(try dispatchKey(&buf, group, table, @intCast(i))), prepared.dispatch[i])) return error.InvalidCatalogRecord;
        const accepted = try @import("delivery_journal.zig").verifyOwner(a, txn, group, head, owner, std.fmt.bytesToHex(parsed.value.table_guard.incarnation, .lower), &image);
        delivery_counts[0] += accepted.sources;
        completed_sources += accepted.completed;
        delivery_counts[1] += accepted.targets;
        delivery_rows[0] = std.math.add(u64, delivery_rows[0], accepted.source_rows) catch return error.InvalidCatalogRecord;
        delivery_rows[1] = std.math.add(u64, delivery_rows[1], accepted.target_rows) catch return error.InvalidCatalogRecord;
        var installed_proof: ?StoredProof.Decoded = null;
        var prior_cleanup: ?StoredProof.Decoded = null;
        var hybrid_required = false;
        for (owner.receipts, 0..) |logical, action_index| {
            const action: progress.Action = @fromBackingInt(@intCast(action_index));
            if (std.mem.allEqual(u8, &logical, 0)) {
                if (!std.mem.allEqual(u8, &owner.attestations[action_index], 0)) return error.InvalidCatalogRecord;
                continue;
            }
            const proof_bytes = try optionalGet(txn, try proofKey(&buf, group, table, @intCast(i), action));
            const retained = try storedProof(a, proof_bytes orelse return error.InvalidCatalogRecord, head, owner, action);
            const signed = retained.signed;
            // Actions are ordered by publication stage, including the cancel
            // branch. A replacement root cannot reset an admitted PQ floor.
            if (hybrid_required and signed.mldsa87 == null) return error.InvalidCatalogRecord;
            hybrid_required = signed.mldsa87 != null;
            try image.require(owner.owner, signed.proof, signed.mldsa87 != null);
            if (action == .installed) installed_proof = retained;
            if (action == .fenced or action == .reserved or action == .validated) prior_cleanup = retained;
            if (retained.terminal != null and image.descriptor != null and image.descriptor.?.kind != .unlogged)
                return error.InvalidCatalogRecord;
            if (retained.cancellation) |witness| {
                var dispatch = try readDispatch(a, txn, group, owner.owner);
                defer dispatch.deinit();
                requireCancellationWitness(group, head, owner, dispatch.value, witness, signed, prior_cleanup) catch return error.InvalidCatalogRecord;
            }
            if (action == .cancel_released) {
                const cleanup = try storedProof(a, (try optionalGet(txn, try proofKey(&buf, group, table, @intCast(i), .canceled))) orelse return error.InvalidCatalogRecord, head, owner, .canceled);
                requireCancellationReleaseReceipt(group, std.fmt.bytesToHex(parsed.value.table_guard.incarnation, .lower), head, owner, cleanup, signed, retained.terminal) catch return error.InvalidCatalogRecord;
            }
            if (action == .released) {
                requireReleaseReceipt(group, std.fmt.bytesToHex(parsed.value.table_guard.incarnation, .lower), head, owner, installed_proof orelse return error.InvalidCatalogRecord, signed, retained.terminal) catch return error.InvalidCatalogRecord;
            }
            if (retained.validation) |witness| {
                const frozen = @import("delivery_journal.zig").frozenTargetForRecovery(a, txn, group, head, owner, signed.proof.identity.metadata_incarnation) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidCatalogRecord,
                };
                if (!std.mem.eql(u8, &try frozen.expected.digest(), &try witness.outcome.expected.digest()) or
                    frozen.source_members != witness.outcome.audit.source_members.? or
                    !witness.outcome.audit.canonical_position.?.strictlyAfter(frozen.source_position)) return error.InvalidCatalogRecord;
            }
            if (!std.mem.eql(u8, &signed.proof.identity.metadata_incarnation, &std.fmt.bytesToHex(parsed.value.table_guard.incarnation, .lower))) return error.InvalidCatalogRecord;
            // Usually all stages share one grant. Cache only a fixed-size
            // immutable identity in this pinned view, never a borrowed value.
            if (cached_enrollment == null or !cached_enrollment.?.matchesClaim(signed.proof.identity)) {
                cached_enrollment = try hybrid_proof.retainedEnrollment(a, txn, group, signed.proof.identity);
            }
            const verifier = try hybrid_proof.ReleasedRecord.indexOwnerVerifier(txn, group, cached_enrollment.?, &signed);
            signed.requireVerifier(verifier) catch return error.InvalidCatalogRecord;
            if (try owner.latestReceiptAction() == action and !std.meta.eql(signed.receipt.position, owner.position.?)) return error.InvalidCatalogRecord;
            receipt_count += 1;
        }
        for (&counts, 0..) |*count, flag| if (owner.flags & (@as(u8, 1) << @as(u3, @intCast(flag))) != 0) {
            count.* += 1;
        };
    }
    if (!std.meta.eql(counts, head.counts)) return error.InvalidCatalogRecord;
    if (delivery_rows[0] != delivery_rows[1]) return error.InvalidCatalogRecord;
    if (completed_sources != head.completed_sources) return error.InvalidCatalogRecord;
    const pending = switch (head.phase) {
        .installing, .releasing, .published, .canceled => false,
        else => true,
    };
    const active = try optionalGet(txn, try activeKey(&buf, group, table));
    if (pending) {
        if (active == null or !std.mem.eql(u8, active.?, &head.plan_id)) return error.InvalidCatalogRecord;
    } else if (active != null) return error.InvalidCatalogRecord;
    const lock = try lifecycle.read(txn, group, table);
    if (head.phase != .published and head.phase != .canceled) {
        if (lock == null or lock.?.kind != .index_build or !std.mem.eql(u8, &lock.?.id, &head.plan_id)) return error.InvalidCatalogRecord;
    } else if (lock) |held| {
        // A terminal attempt may coexist with a newer, unrelated lifecycle job.
        if (held.kind == .index_build) return error.InvalidCatalogRecord;
    }
    return .{ .plan = parsed, .prepared = prepared, .head = head, .receipt_count = receipt_count, .delivery_counts = delivery_counts };
}

test "relational index publication durable keys are canonical group scoped and exclude owner progress from namespace sources" {
    var buf: [160]u8 = undefined;
    const Kind = enum { plan, active, head, owner, group, inputs, dispatch, proof };
    inline for (std.meta.tags(Kind)) |kind| {
        const key = switch (kind) {
            .plan => try planKey(&buf, 13, 101),
            .active => try activeKey(&buf, 13, 101),
            .head => try headKey(&buf, 13, 101),
            .owner => try ownerKey(&buf, 13, 101, 0),
            .group => try ownerGroupKey(&buf, 13, 101, 301),
            .inputs => try inputsKey(&buf, 13, 101),
            .dispatch => try dispatchKey(&buf, 13, 101, 0),
            .proof => try proofKey(&buf, 13, 101, 0, .validated),
        };
        try std.testing.expectEqual(@as(?u64, 13), try groupFromKey(key));
        try std.testing.expectEqual(null, try sourceKey(key, 14));
        try std.testing.expectEqual(kind == .plan or kind == .active, try sourceKey(key, 13) != null);
    }
    for ([_][]const u8{
        "plan:013:0000000000000065",        "plan:13:00000000000000Af",          "plan:13:0000000000000000",
        "head:0:0000000000000065",          "owner:13:0000000000000065:1000",    "owner:13:0000000000000065:000A",
        "active:13:0000000000000065:extra", "unknown:13:0000000000000065",       "group:13:0000000000000065:0000000000000000",
        "group:13:0000000000000065:000A",   "dispatch:13:0000000000000065:1000", "inputs:13:0000000000000065:extra",
    }) |suffix| {
        const key = try std.fmt.bufPrint(&buf, "{s}{s}", .{ prefix, suffix });
        try std.testing.expectError(error.InvalidCatalogRecord, groupFromKey(key));
    }
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, ownerKey(&buf, 13, 101, progress.max_owners));
}

test "relational index publication frame preflight bounds escaping before allocation" {
    const a = std.testing.allocator;
    const huge = try a.alloc(u8, max_bytes / 6 + 1);
    defer a.free(huge);
    @memset(huge, 0);
    try std.testing.expectError(error.IndexPublicationTooLarge, encodeBounded(std.testing.failing_allocator, .{ .text = huge }));
    const small = try encodeBounded(a, .{ .value = "quoted \" value" });
    defer a.free(small);
    try std.testing.expectEqualStrings("{\"value\":\"quoted \\\" value\"}", small);
}

fn testPlan(a: Allocator) !Plan {
    const before_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"id","op":"gt","value":0}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"email":{"type":"string"}},"additionalProperties":false}}}}
    ;
    const after_json =
        \\{"version":2,"storage_mode":"relational","default_type":"row","checks":[{"name":"positive","column":"id","op":"gt","value":0}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"},"email":{"type":"string"}},"additionalProperties":false}}},"relational_indexes":[{"name":"email_idx","keys":[{"column":"email"}]}],"unique_constraints":[{"name":"email_idx","origin":"index","columns":["email"]}]}
    ;
    const before: records.TableRecord = .{ .table_id = 101, .name = "physical:101", .schema_json = before_json };
    const after = try @import("../../api/tables.zig").prepareForeignKeyPublicationRecord(a, &before, after_json);
    var schema = try local.schema_mod.parseValidatedTableSchema(a, before_json);
    defer schema.deinit(a);
    var compiled = try @import("../fk_generation_publication.zig").compileCatalog(a, schema, 101, null);
    defer compiled.deinit();
    const b64 = try a.alloc(u8, std.base64.standard.Encoder.calcSize(compiled.value.len));
    _ = std.base64.standard.Encoder.encode(b64, compiled.value);
    const owners = try a.alloc(Owner, 1);
    owners[0] = .{
        .range = .{ .table_id = 101, .group_id = 301, .range_id = 301, .doc_identity_shard_id = 301, .doc_identity_range_id = 301, .start_key = "" },
        .namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 301 },
        .admission_epoch = 7,
        .receipt_authority = .raft,
        .catalog_digest = digest(compiled.value),
    };
    return .{
        .id = @splat(1),
        .namespace_id = domain.default_namespace_id,
        .index_name = "email_idx",
        .table_guard = .{ .target = .{ .name = "items" }, .logical_table = "items", .owner = .{ .table_id = 101, .schema_version = 1, .schema_digest = digest(before_json), .kind = .table }, .incarnation = @splat(1) },
        .before = before,
        .after = after,
        .catalog_before_b64 = b64,
        .owners = owners,
    };
}

pub const testing = if (@import("builtin").is_test) struct {
    pub const plan = testPlan;

    pub fn commandFence() CommandFence {
        return .{
            .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 },
            .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) },
            .principal = @splat(5),
            .database = 1,
            .standalone = false,
        };
    }

    /// Historical signature fixture only; live ownership admission is tested
    /// through the real metadata transaction/enrollment adapters separately.
    pub fn signedHistoricalReceipt(receipt: progress.Receipt, incarnation: [16]u8) !SignedReceipt {
        const seed: [32]u8 = @splat(9);
        const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
        const root: local.storage_db_root_signing_identity.State = .{ .seed = seed, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
        return .{ .receipt = receipt, .proof = try (RootProof{
            .identity = .{ .metadata_incarnation = std.fmt.bytesToHex(incarnation, .lower), .node_id = 2, .store_id = 3, .root_incarnation = 7, .public_key = root.public_key },
            .reporter_incarnation = 4,
            .authority = if (receipt.owner.authority == .native) .{ .native = @splat(7) } else .{ .raft = 5 },
            .root_generation = 6,
            .signature = undefined,
        }).sign(root, try receipt.digest()) };
    }

    pub fn completeAckStatus(request: Ack) !AckStatus {
        const pending = pendingAckStatus(request);
        const update = try progress.acknowledge(pending.head, pending.owner, request.expected_revision, request.signed.receipt);
        var owner = update.owner;
        owner.attestations[@backingInt(request.signed.receipt.action)] = try request.signed.commitment();
        return .{ .head = update.head, .owner = owner };
    }

    pub fn fencedAck() !Ack {
        const seed: [32]u8 = @splat(9);
        const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
        const root: local.storage_db_root_signing_identity.State = .{ .seed = seed, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
        const namespace: local.storage_db_doc_identity.Namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 401 };
        const receipt: progress.Receipt = .{
            .owner = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .ordinal = 0, .group_id = 301, .namespace = namespace, .authority = .native, .fence_digest = @splat(3) },
            .action = .fenced,
            .position = .{ .native = .{ .namespace = namespace, .sequence = 5 } },
            .candidate_digest = @splat(4),
            .reservation_digest = @splat(5),
            .evidence_digest = @splat(6),
        };
        return .{ .table_id = 101, .expected_revision = 1, .signed = .{ .receipt = receipt, .proof = try (RootProof{
            .identity = .{ .metadata_incarnation = @splat('1'), .node_id = 2, .store_id = 3, .root_incarnation = 7, .public_key = root.public_key },
            .reporter_incarnation = 4,
            .authority = .{ .native = @splat(7) },
            .root_generation = 6,
            .signature = undefined,
        }).sign(root, try receipt.digest()) } };
    }

    pub fn pendingAckStatus(request: Ack) AckStatus {
        const receipt = request.signed.receipt;
        return .{
            .head = .{ .plan_id = receipt.owner.plan_id, .plan_digest = receipt.owner.plan_digest, .candidate_digest = receipt.candidate_digest, .reservation_digest = receipt.reservation_digest, .table_id = request.table_id, .owner_count = 1 },
            .owner = .{ .owner = receipt.owner },
        };
    }
} else struct {};

test "relational index publication retained native image binds every stage to a countersigned pin" {
    const a = std.testing.allocator;
    var ack = try testing.fencedAck();
    const owner = ack.signed.receipt.owner;
    const identity = ack.signed.proof.identity;
    const root: signing_keys.State = .{ .seed = @splat(9), .root_incarnation = identity.root_incarnation, .public_key = identity.public_key };
    const pq_seed: [32]u8 = @splat(91);
    const public = (try signing_keys.MLDSA87.KeyPair.generateDeterministic(pq_seed)).public_key.toBytes();
    const pq: signing_keys.PqIdentity = .{ .seed = pq_seed, .root_incarnation = root.root_incarnation, .key_id = signing_keys.pqKeyId(&public) };
    const pin: records.RelationPersistence.PhysicalPin = .{ .physical_root_incarnation = 12, .table_id = 101, .shard_id = 301, .range_id = 401, .data_generation = 9 };
    const policy: RetainedNativeImage = .{ .descriptor = .{ .kind = .unlogged, .owner_node_id = identity.node_id, .owner_store_id = identity.store_id, .generation_instance = @splat(8), .data_generation = pin.data_generation } };
    var image = policy;
    var ordinary: RetainedNativeImage = .{};
    try ordinary.require(owner, ack.signed.proof, false);
    try std.testing.expectError(error.InvalidCatalogRecord, image.require(owner, ack.signed.proof, true));
    ack.signed.proof.native_pin = pin;
    ack.signed.proof.authority.native = try @import("../sql/relation_lifecycle/attestation.zig").nativeAuthorityDigest(identity, pin);
    ack.signed.proof = try ack.signed.proof.sign(root, try ack.signed.receipt.digest());
    try ack.validate();
    try std.testing.expectError(error.InvalidCatalogRecord, image.require(owner, ack.signed.proof, false));
    try ack.countersign(a, &pq);
    defer ack.freeCountersignature(a);
    try ack.verifyEnrolled(&public);
    const stored = try ack.storedProof();
    try std.testing.expect(StoredProof.hasNativePin(stored.slice()));
    const retained = (try StoredProof.decode(a, stored.slice())).signed;
    try retained.requireVerifier(&public);
    try std.testing.expectError(error.InvalidCatalogRecord, ordinary.require(owner, retained.proof, true));
    try image.require(owner, retained.proof, retained.mldsa87 != null);
    var next = retained.proof;
    next.reporter_incarnation += 1;
    // This check only compares previously verified image identities.
    // The release verifier separately proves the adoption and signature.
    try image.require(owner, next, true);
    next.native_pin.?.physical_root_incarnation += 1;
    try std.testing.expectError(error.InvalidCatalogRecord, image.require(owner, next, true));
    image = policy;
    image.descriptor.?.owner_node_id += 1;
    try std.testing.expectError(error.InvalidCatalogRecord, image.require(owner, retained.proof, true));
    image = policy;
    image.descriptor.?.data_generation += 1;
    try std.testing.expectError(error.InvalidCatalogRecord, image.require(owner, retained.proof, true));
}

test "relational index publication signs and retains a QuePaxa prefix without changing the logical receipt" {
    const seed: [32]u8 = @splat(9);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: local.storage_db_root_signing_identity.State = .{ .seed = seed, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
    var receipt = (try testing.fencedAck()).signed.receipt;
    receipt.owner.authority = .raft;
    receipt.position = .{ .raft = .{ .term = 2, .index = 10 } };
    const legacy = try testing.signedHistoricalReceipt(receipt, @splat(1));
    var bound = legacy;
    bound.quepaxa = .{ .incarnation = legacy.proof.identity.metadata_incarnation, .configuration = 2, .index = 11, .hash = @splat(8) };
    try std.testing.expectError(error.InvalidIndexOwnerReceipt, bound.verifySignature());
    var actual: RaftLocalScope = .{
        .group_id = receipt.owner.group_id,
        .namespace = receipt.owner.namespace,
        .reporter = .{ .node_id = legacy.proof.identity.node_id, .store_id = legacy.proof.identity.store_id },
        .reporter_incarnation = legacy.proof.reporter_incarnation,
        .replica_id = legacy.proof.authority.raft,
        .replica_catalog_revision = 1,
        .root_generation = legacy.proof.root_generation,
        .leader_term = 2,
        .completed_index = 11,
        .quepaxa_prefix = bound.completedPrefix(),
    };
    actual.quepaxa_prefix.?.quepaxa.?.incarnation[0] ^= 1;
    try std.testing.expectError(error.InvalidIndexOwnerReceipt, SignedReceipt.signOrdered(receipt, legacy.proof.identity, actual, root));
    actual.quepaxa_prefix.?.quepaxa.?.incarnation = legacy.proof.identity.metadata_incarnation;
    actual.completed_index -= 1;
    try std.testing.expectError(error.InvalidIndexOwnerReceipt, SignedReceipt.signOrdered(receipt, legacy.proof.identity, actual, root));
    actual.completed_index += 1;
    var view: RaftSigningView = .{ .identity = legacy.proof.identity, .reporter_incarnation = actual.reporter_incarnation, .group_id = actual.group_id, .namespace = actual.namespace, .replica_id = actual.replica_id, .root_generation = actual.root_generation, .reported_term = 0, .reported_applied_index = 0, .quepaxa_configuration = 2 };
    try view.validate(legacy.proof.identity.metadata_incarnation, receipt.owner);
    try view.requireLocal(actual);
    view.quepaxa_configuration = 3;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, view.requireLocal(actual));
    view.quepaxa_configuration = null;
    view.reported_term = 1;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, view.requireLocal(actual));
    const legacy_view = try std.json.Stringify.valueAlloc(std.testing.allocator, view, .{});
    defer std.testing.allocator.free(legacy_view);
    try std.testing.expect(std.mem.indexOf(u8, legacy_view, "quepaxa_configuration") == null);
    bound = try SignedReceipt.signOrdered(receipt, legacy.proof.identity, actual, root);
    try bound.verifySignature();
    try std.testing.expectEqualDeep(legacy.receipt, bound.receipt);
    try std.testing.expect(!std.meta.eql(try legacy.commitment(), try bound.commitment()));
    try std.testing.expectEqual(@as(u64, 11), bound.completedPrefix().?.applied_index);

    const classical: Ack = .{ .table_id = receipt.owner.namespace.table_id, .expected_revision = 1, .signed = bound };
    try classical.validate();
    try std.testing.expectError(error.InvalidIndexOwnerReceipt, classical.storedProof());
    const stored = try StoredProof.encode(bound, null, null, null, null);
    try std.testing.expect(StoredProof.hasQuePaxaPrefix(stored.slice()));
    const decoded = try StoredProof.decode(std.testing.allocator, stored.slice());
    try std.testing.expectEqualDeep(bound, decoded.signed);
    const json = try std.json.Stringify.valueAlloc(std.testing.allocator, bound, .{});
    defer std.testing.allocator.free(json);
    const parsed = try std.json.parseFromSlice(SignedReceipt, std.testing.allocator, json, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(bound, parsed.value);

    var changed = bound;
    changed.quepaxa.?.hash[0] ^= 1;
    try std.testing.expectError(error.InvalidIndexOwnerReceipt, changed.verifySignature());
    changed = bound;
    changed.quepaxa.?.incarnation[0] ^= 1;
    try std.testing.expectError(error.InvalidIndexOwnerReceipt, changed.evidenceDigest());
    changed = bound;
    changed.quepaxa.?.index = 9;
    try std.testing.expectError(error.InvalidIndexOwnerReceipt, changed.evidenceDigest());
    changed = bound;
    changed.quepaxa = null;
    try std.testing.expectError(error.InvalidIndexOwnerReceipt, changed.verifySignature());
}

test "relational index publication ACK status binds exact committed digest not revisions or phases" {
    const request = try testing.fencedAck();
    const pending = testing.pendingAckStatus(request);
    try std.testing.expect(!try pending.isAcknowledged(request));
    const complete = try testing.completeAckStatus(request);
    try std.testing.expect(try complete.isAcknowledged(request));
    const root: local.storage_db_root_signing_identity.State = .{ .seed = @splat(9), .root_incarnation = request.signed.proof.identity.root_incarnation, .public_key = request.signed.proof.identity.public_key };
    var other_root = request;
    other_root.signed.proof.root_generation += 1;
    other_root.signed.proof = try other_root.signed.proof.sign(root, try other_root.signed.receipt.digest());
    try other_root.validate();
    try std.testing.expect(!try complete.isAcknowledged(other_root));
    var missing_root = complete;
    missing_root.owner.attestations[0] = @splat(0);
    try std.testing.expectError(error.InvalidCatalogRecord, missing_root.isAcknowledged(request));
    var bad = complete;
    bad.owner.receipts[0][0] ^= 1;
    try std.testing.expectError(error.GenerationPublicationChanged, bad.isAcknowledged(request));
    bad = complete;
    bad.head.plan_id[0] ^= 1;
    try std.testing.expectError(error.GenerationPublicationChanged, bad.isAcknowledged(request));
    var future = request;
    future.expected_revision = complete.head.revision + 1;
    try std.testing.expectError(error.GenerationPublicationChanged, complete.isAcknowledged(future));
    future.expected_revision = 0;
    try std.testing.expectError(error.InvalidGenerationPublication, future.validate());
    try std.testing.expectEqual(error.IndexOwnerReceiptChanged, ownerAckHttpFailure(409, "IndexOwnerReceiptChanged").?);
    try std.testing.expect(ownerAckHttpFailure(503, "IndexOwnerReceiptChanged") == null);
    try std.testing.expect(ownerAckHttpFailure(409, "unrecognized") == null);
}

test "relational index publication unsupported owner has definite transport identity" {
    try std.testing.expectEqual(@as(u16, 501), domain.httpStatus(error.UnsupportedNativeIndexOwner));
    try std.testing.expectEqual(error.UnsupportedNativeIndexOwner, ownerAckHttpFailure(501, "UnsupportedNativeIndexOwner").?);
    try std.testing.expect(ownerAckHttpFailure(500, "UnsupportedNativeIndexOwner") == null);
    try std.testing.expect(ownerAckHttpFailure(503, "UnsupportedNativeIndexOwner") == null);
    try std.testing.expect(ownerAckHttpFailure(501, "UnsupportedNativeIndexOwner suffix") == null);
}

test "relational index publication signatures bind owner authority position and root generation" {
    const seed: [32]u8 = @splat(9);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: local.storage_db_root_signing_identity.State = .{ .seed = seed, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
    inline for (.{ progress.Authority.raft, progress.Authority.native }) |authority| {
        const namespace: local.storage_db_doc_identity.Namespace = .{ .table_id = 101, .shard_id = 301, .range_id = 401 };
        const receipt: progress.Receipt = .{
            .owner = .{ .plan_id = @splat(1), .plan_digest = @splat(2), .ordinal = 0, .group_id = 301, .namespace = namespace, .authority = authority, .fence_digest = @splat(3) },
            .action = .fenced,
            .position = if (authority == .native) .{ .native = .{ .namespace = namespace, .sequence = 5 } } else .{ .raft = .{ .term = 2, .index = 5 } },
            .candidate_digest = @splat(4),
            .reservation_digest = @splat(5),
            .evidence_digest = @splat(6),
        };
        const signed: SignedReceipt = .{ .receipt = receipt, .proof = try (RootProof{
            .identity = .{ .metadata_incarnation = @splat('1'), .node_id = 2, .store_id = 3, .root_incarnation = 7, .public_key = root.public_key },
            .reporter_incarnation = 4,
            .authority = if (authority == .native) .{ .native = @splat(7) } else .{ .raft = 5 },
            .root_generation = 6,
            .signature = undefined,
        }).sign(root, try receipt.digest()) };
        try signed.verifySignature();
        const encoded = try signed.encode();
        try std.testing.expectEqual(@as(usize, 512), encoded.len);
        try std.testing.expectEqualDeep(signed, try SignedReceipt.decode(&encoded));
        {
            const pq_seed: [32]u8 = @splat(91);
            const public = (try signing_keys.MLDSA87.KeyPair.generateDeterministic(pq_seed)).public_key.toBytes();
            const pq: signing_keys.PqIdentity = .{ .seed = pq_seed, .root_incarnation = root.root_incarnation, .key_id = signing_keys.pqKeyId(&public) };
            var ack: Ack = .{ .table_id = namespace.table_id, .expected_revision = 3, .signed = signed };
            const historical = try StoredProof.encode(signed, null, null, null, null);
            try std.testing.expectEqualSlices(u8, &encoded, historical.slice());
            try std.testing.expectError(error.InvalidIndexOwnerReceipt, ack.verifyEnrolled(&public));
            try std.testing.expectError(error.InvalidIndexOwnerReceipt, ack.storedProof());
            try ack.countersign(std.testing.allocator, &pq);
            defer ack.freeCountersignature(std.testing.allocator);
            var incomplete = ack;
            incomplete.owner_mldsa87 = null;
            try std.testing.expectError(error.InvalidIndexOwnerReceipt, incomplete.validate());
            incomplete = ack;
            incomplete.signed.mldsa87 = null;
            try std.testing.expectError(error.InvalidIndexOwnerReceipt, incomplete.validate());
            try ack.verifyEnrolled(&public);
            try std.testing.expectError(error.InvalidIndexOwnerReceipt, ack.verifyEnrolled(null));
            var wrong = public;
            wrong[0] ^= 1;
            try std.testing.expectError(error.InvalidIndexOwnerReceipt, ack.verifyEnrolled(&wrong));
            const a = std.testing.allocator;
            const wire = try std.json.Stringify.valueAlloc(a, ack, .{});
            defer a.free(wire);
            try std.testing.expect(wire.len <= max_ack_bytes);
            var parsed = try std.json.parseFromSlice(Ack, a, wire, .{});
            defer parsed.deinit();
            try parsed.value.verifyEnrolled(&public);
            var stored = try ack.storedProof();
            const retained = try StoredProof.decode(a, stored.slice());
            try retained.signed.requireVerifier(&public);
            try std.testing.expectEqual(try ack.signed.commitment(), try retained.signed.commitment());
            try std.testing.expect(!std.mem.eql(u8, &try signed.commitment(), &try retained.signed.commitment()));
            stored.bytes[StoredProof.hybrid_magic.len + 4000] ^= 1;
            try std.testing.expectError(error.InvalidCatalogRecord, StoredProof.decode(a, stored.slice()));
            try std.testing.expectEqualDeep(signed, (try StoredProof.decode(a, historical.slice())).signed);
        }
        if (authority == .native) {
            const pin: local.common_topology_records.RelationPersistence.PhysicalPin = .{ .physical_root_incarnation = std.math.maxInt(u128) - 1, .table_id = namespace.table_id, .shard_id = namespace.shard_id, .range_id = namespace.range_id, .data_generation = 9 };
            var pinned = signed;
            pinned.proof.native_pin = pin;
            pinned.proof.authority = .{ .native = try @import("../sql/relation_lifecycle/attestation.zig").nativeAuthorityDigest(pinned.proof.identity, pin) };
            pinned.proof = try pinned.proof.sign(root, try receipt.digest());
            try pinned.verifySignature();
            const durable = try pinned.encodeDurable();
            try std.testing.expectEqual(@as(usize, SignedReceipt.pinned_encoded_len), durable.len);
            try std.testing.expectEqualDeep(pinned, try SignedReceipt.decode(durable.slice()));
            const stored = try StoredProof.encode(pinned, null, null, null, null);
            try std.testing.expect(StoredProof.hasNativePin(stored.slice()));
            try std.testing.expect(!StoredProof.hasQuePaxaPrefix(stored.slice()));
            const ack: Ack = .{ .table_id = receipt.owner.namespace.table_id, .expected_revision = 1, .signed = pinned };
            try std.testing.expectEqual(@import("../topology_protocol.zig").index_command_fence_version, ack.decoderVersion());
            try std.testing.expectEqualDeep(pinned, (try StoredProof.decode(std.testing.allocator, stored.slice())).signed);
            var stripped = pinned;
            stripped.proof.native_pin = null;
            try std.testing.expectError(error.InvalidIndexOwnerReceipt, stripped.verifySignature());
            var replaced = durable;
            replaced.bytes[480] ^= 1;
            @memcpy(replaced.bytes[528..560], &digest(replaced.bytes[0..528]));
            try std.testing.expectError(error.InvalidCatalogRecord, SignedReceipt.decode(replaced.slice()));
            try std.testing.expectError(error.InvalidIndexOwnerReceipt, pinned.encode());
            const legacy_wire = try std.json.Stringify.valueAlloc(std.testing.allocator, signed.proof, .{});
            defer std.testing.allocator.free(legacy_wire);
            try std.testing.expect(std.mem.indexOf(u8, legacy_wire, "native_pin") == null);
            const wire = try std.json.Stringify.valueAlloc(std.testing.allocator, pinned.proof, .{});
            defer std.testing.allocator.free(wire);
            var parsed = try std.json.parseFromSlice(RootProof, std.testing.allocator, wire, .{});
            defer parsed.deinit();
            try parsed.value.verify(try receipt.digest());
            try std.testing.expectEqualDeep(pinned.proof, parsed.value);
        }

        for (0..encoded.len) |offset| {
            var damaged = encoded;
            damaged[offset] ^= 1;
            try std.testing.expectError(error.InvalidCatalogRecord, SignedReceipt.decode(&damaged));
        }
        for ([_]usize{ 7, 58, 161, 369, 416 }) |offset| {
            var damaged = encoded;
            damaged[offset] ^= 1;
            @memcpy(damaged[480..512], &digest(damaged[0..480]));
            try std.testing.expectError(error.InvalidCatalogRecord, SignedReceipt.decode(&damaged));
        }
        if (authority == .raft) {
            var damaged = encoded;
            damaged[384] = 1;
            @memcpy(damaged[480..512], &digest(damaged[0..480]));
            try std.testing.expectError(error.InvalidCatalogRecord, SignedReceipt.decode(&damaged));
        }
        var altered = signed;
        altered.receipt.owner.namespace.shard_id += 1;
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
        altered = signed;
        if (authority == .native) altered.receipt.position.native.sequence += 1 else altered.receipt.position.raft.index += 1;
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
        altered = signed;
        altered.receipt.candidate_digest[0] ^= 1;
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
        altered = signed;
        altered.receipt.action = .reserved;
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
        altered = signed;
        altered.proof.root_generation += 1;
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
        altered = signed;
        altered.proof.reporter_incarnation += 1;
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
        altered = signed;
        altered.proof.authority = if (authority == .native) .{ .raft = 5 } else .{ .native = @splat(7) };
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
        // A valid root cannot certify one logical authority using the other's
        // physical ownership contract, even with a freshly valid signature.
        altered.proof = try altered.proof.sign(root, try receipt.digest());
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
        altered = signed;
        altered.proof.authority = if (authority == .native) .{ .native = @splat(0) } else .{ .raft = 0 };
        try std.testing.expectError(error.InvalidGenerationPublication, altered.proof.sign(root, try receipt.digest()));
        const foreign = try (@import("../initial_child_root_attestation.zig").Attestation{
            .identity = signed.proof.identity,
            .reporter_incarnation = signed.proof.reporter_incarnation,
            .replica_id = 5,
            .root_generation = signed.proof.root_generation,
            .signature = undefined,
        }).sign(root, try receipt.digest());
        altered = signed;
        altered.proof.signature = foreign.signature;
        try std.testing.expectError(error.InvalidIndexOwnerReceipt, altered.verifySignature());
    }
}

test "relational index publication Raft decisions bind immutable admission and explicit authority" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try testPlan(arena.allocator());
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    var dispatch = try std.json.parseFromSlice(Dispatch, a, prepared.dispatch[0], .{});
    defer dispatch.deinit();
    var inputs = try std.json.parseFromSlice(Inputs, a, prepared.inputs, .{});
    defer inputs.deinit();
    var decision: OwnerDecision = .{
        .metadata_group_id = 13,
        .metadata_incarnation = std.fmt.bytesToHex(plan.table_guard.incarnation, .lower),
        .head = prepared.head,
        .owner = prepared.owners[0],
        .disposition = .execute,
        .dispatch = dispatch.value,
        .inputs = inputs.value,
    };
    try std.testing.expectEqual(.raft, decision.owner.owner.authority);
    const admission = try decision.raftAdmission();
    try admission.validate();
    var foreign_cluster = decision;
    foreign_cluster.metadata_incarnation = @splat('f');
    try std.testing.expectError(error.GenerationPublicationChanged, foreign_cluster.raftAdmission());
    var manifest = try inputs.value.prepareManifest(a, prepared.head);
    defer manifest.deinit();
    const decoded = try local.storage_db_relational_index_inputs.decode(manifest.bytes);
    try std.testing.expectEqualStrings(plan.before.schema_json, decoded.before_json);
    try std.testing.expectEqualStrings(plan.after.schema_json, decoded.after_json);
    try std.testing.expectError(error.InvalidGenerationPublication, decision.nativeAdmission());
    decision.inputs = null;
    try std.testing.expectError(error.InvalidGenerationPublication, decision.raftAdmission());
    const request: OwnerRequest = .{ .table_id = plan.before.table_id, .group_id = plan.owners[0].range.group_id, .id = plan.id, .operation = .fence };
    const identity = try decision.raftExecutionIdentity(request);
    try std.testing.expectEqual(admission.id, identity.id);
    try std.testing.expectEqual(admission.owner_digest, identity.owner_digest);
    try std.testing.expectError(error.InvalidGenerationPublication, decision.nativeExecutionIdentity(request));
    // Projection conversion only. This binding and the supplied logical cuts
    // are not storage evidence, a root signature or distributed qualification.
    const binding: local.storage_db_relational_index_owner_job.Binding = .{
        .id = admission.id,
        .plan_digest = admission.plan_digest,
        .owner_digest = admission.owner_digest,
        .ordinal = admission.ordinal,
        .authority = .raft,
        .fence = admission.fence,
        .integrity_before = admission.fence.catalog_digest,
        .integrity_reserved = admission.reservation_digest,
        .integrity_candidate = admission.candidate_digest,
        .schema_before = dispatch.value.native_schema_digest,
        .physical_before = null,
        .physical_reserved = .{ .revision = 2, .schema_version = 1, .blob_digest = @splat(4) },
        .physical_candidate = .{ .revision = 2, .schema_version = 2, .blob_digest = @splat(5) },
        .index = .{ .generation = 2, .slot = 0 },
        .inputs_digest = dispatch.value.native_inputs_digest,
    };
    const fence = try decision.raftControl(request, binding);
    foreign_cluster = decision;
    foreign_cluster.metadata_incarnation = @splat('f');
    try std.testing.expectError(error.GenerationPublicationChanged, foreign_cluster.raftControl(request, binding));
    try std.testing.expectEqual(.fenced, fence.effect);
    try std.testing.expectEqualDeep(binding, fence.binding);
    try std.testing.expect(fence.inputs_b64 == null);
    // Synthetic metadata/local observations qualify signing scope checks, not
    // commit authenticity. Real retained cuts and metadata enrollment are
    // independently exercised by the physical-owner and metadata-store gates.
    const seed: [32]u8 = @splat(9);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: local.storage_db_root_signing_identity.State = .{ .seed = seed, .root_incarnation = 7, .public_key = pair.public_key.toBytes() };
    var sign_request = request;
    sign_request.raft_reporter = .{ .node_id = 2, .store_id = 3 };
    var signing = decision;
    signing.raft_signing = .{ .identity = .{ .metadata_incarnation = decision.metadata_incarnation, .node_id = 2, .store_id = 3, .root_incarnation = root.root_incarnation, .public_key = root.public_key }, .reporter_incarnation = 4, .group_id = request.group_id, .namespace = identity.namespace, .replica_id = 5, .root_generation = 6, .reported_term = 7, .reported_applied_index = 2 };
    const actual: RaftLocalScope = .{ .group_id = request.group_id, .namespace = identity.namespace, .reporter = sign_request.raft_reporter.?, .reporter_incarnation = 4, .replica_id = 5, .replica_catalog_revision = 1, .root_generation = 6, .leader_term = 7, .completed_index = 2 };
    const cut: local.storage_db_receipt_position.Position = .{ .raft = .{ .term = 7, .index = 2 } };
    const observation: raft_control.Observation = .{ .format_version = 1, .binding = binding, .applied = cut, .fenced = .{ .owner = decision.owner.owner, .action = .fenced, .position = cut, .candidate_digest = decision.head.candidate_digest, .reservation_digest = decision.head.reservation_digest, .evidence_digest = try raft_control.effectEvidence(binding, .fenced, cut) } };
    const signed = try signing.signRaftControl(sign_request, observation, actual, root);
    try signed.signed.verifySignature();
    {
        const accepted_state = try progress.acknowledge(decision.head, decision.owner, decision.head.revision, signed.signed.receipt);
        var accepted_owner = accepted_state.owner;
        accepted_owner.attestations[@backingInt(progress.Action.fenced)] = try signed.signed.commitment();
        var new_view = signing.raft_signing.?;
        new_view.root_generation += 1;
        const grant = try RaftRecoveryGrant.init(decision.metadata_incarnation, accepted_state.head, accepted_owner, dispatch.value, signed.signed, new_view);
        var recover_request = sign_request;
        recover_request.operation = .reserve;
        const readonly: OwnerDecision = .{ .metadata_group_id = decision.metadata_group_id, .metadata_incarnation = decision.metadata_incarnation, .head = accepted_state.head, .owner = accepted_owner, .disposition = .execute, .raft_recovery = grant };
        try readonly.requireRequest(recover_request);
        try std.testing.expectError(error.PrivateIndexRootRecoveryRequired, readonly.raftExecutionIdentity(recover_request));
        var mixed = readonly;
        mixed.dispatch = dispatch.value;
        try std.testing.expectError(error.InvalidCatalogRecord, mixed.requireRequest(recover_request));
        var recovered_scope = actual;
        recovered_scope.root_generation = new_view.root_generation;
        const inspected: local.storage_db_relational_index_owner_job.RaftCancellationState = .{ .source = .{ .kind = .raft, .namespace = local.storage_db_online_source_contract.namespaceBytes(identity.namespace) }, .applied = cut, .binding = binding, .admitted = .{ .raft = .{ .term = 7, .index = 1 } }, .fenced = cut };
        const refreshed = try grant.sign(accepted_state.head.revision, inspected, recovered_scope, root);
        try std.testing.expectEqualDeep(signed.signed.receipt, refreshed.signed.receipt);
        try std.testing.expectEqual(new_view.root_generation, refreshed.signed.proof.root_generation);
        var substituted = inspected;
        substituted.binding.?.physical_reserved.blob_digest[0] ^= 1;
        try std.testing.expectError(error.IndexOwnerReceiptChanged, grant.sign(accepted_state.head.revision, substituted, recovered_scope, root));
        substituted = inspected;
        substituted.fenced = null;
        try std.testing.expectError(error.PrivateIndexRootRecoveryRequired, grant.sign(accepted_state.head.revision, substituted, recovered_scope, root));
        const api_execution = @import("../../api/relational_index/owner_execution.zig");
        const api_request: api_execution.Request = .{ .table_id = request.table_id, .group_id = request.group_id, .id = request.id, .operation = .reserve };
        const api_response: api_execution.ControlResponse = .{ .raft_recovery = .{ .root_generation = new_view.root_generation, .accepted = signed.signed, .state = inspected, .signed_ack = refreshed } };
        try std.testing.expectEqualDeep(refreshed, (try api_response.recoveryAck(api_request)).?);
        // Cancellation may retire a reserved local job even when its latest
        // accepted metadata stage is only the fence. Root adoption must still
        // reproduce that fence's exact physical-context evidence.
        var cleanup_binding = binding;
        cleanup_binding.phase = .reserved;
        const cleanup_head = try accepted_state.head.cancel(accepted_state.head.revision, .requested);
        var cleanup_request = sign_request;
        cleanup_request.operation = .cancel;
        const cleanup_permission: OwnerDecision = .{ .metadata_group_id = decision.metadata_group_id, .metadata_incarnation = decision.metadata_incarnation, .head = cleanup_head, .owner = accepted_owner, .disposition = .execute, .dispatch = dispatch.value, .raft_signing = new_view };
        const cleanup_record: local.storage_db_relational_index_owner_job.Canceled = .{ .binding = cleanup_binding, .intent_position = .{ .raft = .{ .term = 7, .index = 3 } }, .position = .{ .raft = .{ .term = 7, .index = 6 } }, .cleanup = .{ .intent = raft_control.Admission.fromBinding(cleanup_binding), .position = .{ .raft = .{ .term = 7, .index = 5 } }, .claim_allocation = dispatch.value.native_claim_allocation } };
        var cleanup_scope = recovered_scope;
        cleanup_scope.completed_index = 6;
        const cleanup_ack = try cleanup_permission.signRaftCancellation(cleanup_request, cleanup_record, cleanup_scope, root);
        const predecessor: StoredProof.Decoded = .{ .signed = signed.signed, .validation = null };
        try requireCancellationWitness(decision.metadata_group_id, cleanup_head, accepted_owner, dispatch.value, cleanup_ack.cancellation.?, cleanup_ack.signed, predecessor);
        var substituted_job = cleanup_ack;
        substituted_job.cancellation.?.record.binding.physical_reserved.blob_digest[0] ^= 1;
        substituted_job.signed.receipt = try substituted_job.cancellation.?.record.receipt();
        substituted_job.signed.proof = try substituted_job.signed.proof.sign(root, try substituted_job.signed.receipt.digest());
        try std.testing.expectError(error.PrivateIndexOwnerJobChanged, requireCancellationWitness(decision.metadata_group_id, cleanup_head, accepted_owner, dispatch.value, substituted_job.cancellation.?, substituted_job.signed, predecessor));
    }
    try signing.requireRaftProposal(a, dispatch.value.table_name, sign_request, fence);
    try std.testing.expectError(error.GenerationPublicationChanged, signing.requireRaftProposal(a, "another-table", sign_request, fence));
    var wrong_effect = fence;
    wrong_effect.effect = .reserved;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, signing.requireRaftProposal(a, dispatch.value.table_name, sign_request, wrong_effect));
    // A signing projection must not make cold admission reject its own
    // locally selected reporter. Its manifest remains independently bound.
    signing.inputs = inputs.value;
    var admit_request = sign_request;
    admit_request.projection = .admission;
    const encoded_manifest = try a.alloc(u8, std.base64.standard.Encoder.calcSize(manifest.bytes.len));
    defer a.free(encoded_manifest);
    _ = std.base64.standard.Encoder.encode(encoded_manifest, manifest.bytes);
    const admit_command: raft_control.Control = .{ .effect = .admitted, .binding = binding, .inputs_b64 = encoded_manifest };
    try signing.requireRaftProposal(a, dispatch.value.table_name, admit_request, admit_command);
    try std.testing.expectError(error.InvalidGenerationPublication, signing.requireRaftProposal(a, dispatch.value.table_name, sign_request, admit_command));
    const first = encoded_manifest[0];
    encoded_manifest[0] = if (first == 'A') 'B' else 'A';
    try std.testing.expectError(error.InvalidPrivateIndexInputs, signing.requireRaftProposal(a, dispatch.value.table_name, admit_request, admit_command));
    encoded_manifest[0] = first;
    const execution = @import("../../api/relational_index/owner_execution.zig");
    const control_request: execution.Request = .{ .table_id = request.table_id, .group_id = request.group_id, .id = request.id, .operation = .fence };
    const response: execution.ControlResponse = .{ .raft = .{ .root_generation = actual.root_generation, .observation = observation, .signed_ack = signed } };
    try response.validate(control_request);
    const response_json = try std.json.Stringify.valueAlloc(a, response, .{});
    defer a.free(response_json);
    var roundtrip = try std.json.parseFromSlice(execution.ControlResponse, a, response_json, .{ .ignore_unknown_fields = false });
    defer roundtrip.deinit();
    try roundtrip.value.validate(control_request);
    var wrong_response = response;
    wrong_response.raft.root_generation += 1;
    try std.testing.expectError(error.InvalidControlReceiptPosition, wrong_response.validate(control_request));
    wrong_response = response;
    wrong_response.raft.signing_failure = .authority_changed;
    try std.testing.expectError(error.InvalidControlReceiptPosition, wrong_response.validate(control_request));
    try std.testing.expectEqual(decision.head.revision, signed.expected_revision);
    try std.testing.expectEqual(@as(u64, 5), signed.signed.proof.authority.raft);
    try std.testing.expectEqualDeep(cut, signed.signed.receipt.position);
    inline for (.{ "reporter_incarnation", "replica_id", "root_generation" }) |field| {
        var foreign = actual;
        @field(foreign, field) += 1;
        try std.testing.expectError(error.IndexOwnerReceiptChanged, signing.signRaftControl(sign_request, observation, foreign, root));
    }
    var foreign = actual;
    foreign.replica_catalog_revision = 0;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, signing.signRaftControl(sign_request, observation, foreign, root));
    foreign = actual;
    foreign.group_id += 1;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, signing.signRaftControl(sign_request, observation, foreign, root));
    foreign = actual;
    foreign.namespace.range_id += 1;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, signing.signRaftControl(sign_request, observation, foreign, root));
    foreign = actual;
    foreign.reporter.node_id += 1;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, signing.signRaftControl(sign_request, observation, foreign, root));
    foreign = actual;
    foreign.reporter.store_id += 1;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, signing.signRaftControl(sign_request, observation, foreign, root));
    foreign = actual;
    foreign.leader_term -= 1;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, signing.signRaftControl(sign_request, observation, foreign, root));
    foreign = actual;
    foreign.completed_index -= 1;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, signing.signRaftControl(sign_request, observation, foreign, root));
    foreign = actual;
    foreign.leader_term += 1;
    foreign.completed_index += 10;
    const later = try signing.signRaftControl(sign_request, observation, foreign, root);
    try std.testing.expectEqualDeep(cut, later.signed.receipt.position);
    var wrong_root = root;
    wrong_root.root_incarnation += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, signing.signRaftControl(sign_request, observation, actual, wrong_root));
    var incomplete = observation;
    incomplete.fenced = null;
    try std.testing.expectError(error.PrivateIndexRootRecoveryRequired, signing.signRaftControl(sign_request, incomplete, actual, root));
    incomplete = observation;
    incomplete.fenced.?.evidence_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidControlReceiptPosition, signing.signRaftControl(sign_request, incomplete, actual, root));
    try std.testing.expectError(error.InvalidCatalogRecord, signing.raftSigningView(request));
    inline for (.{ "id", "plan_digest", "owner_digest", "integrity_reserved", "integrity_candidate", "schema_before", "inputs_digest" }) |field| {
        var changed = binding;
        @field(changed, field)[0] ^= 1;
        try std.testing.expectError(error.PrivateIndexOwnerJobChanged, decision.raftControl(request, changed));
    }
    var changed = binding;
    changed.authority = .native;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, decision.raftControl(request, changed));
    changed = binding;
    changed.phase = .installed;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, decision.raftControl(request, changed));
    var wrong = request;
    wrong.group_id += 1;
    try std.testing.expectError(error.GenerationPublicationChanged, decision.raftControl(wrong, binding));
    wrong = request;
    wrong.operation = .build;
    try std.testing.expectError(error.InvalidGenerationPublication, decision.raftControl(wrong, binding));
    const acknowledged = try progress.acknowledge(decision.head, decision.owner, decision.head.revision, .{
        .owner = decision.owner.owner,
        .action = .fenced,
        .position = .{ .raft = .{ .term = 7, .index = 2 } },
        .candidate_digest = admission.candidate_digest,
        .reservation_digest = admission.reservation_digest,
        .evidence_digest = @splat(9),
    });
    decision.head = acknowledged.head;
    decision.owner = acknowledged.owner;
    var reserve_request = request;
    reserve_request.operation = .reserve;
    var reserved = binding;
    reserved.phase = .reserved;
    const reserve = try decision.raftControl(reserve_request, reserved);
    try std.testing.expectEqual(.reserved, reserve.effect);
    try std.testing.expectEqual(.fencing, reserve.binding.phase);
    try std.testing.expectEqual(.reserved, reserved.phase);
    try std.testing.expectEqualDeep(binding, reserve.binding);
    const reserved_update = try progress.acknowledge(decision.head, decision.owner, decision.head.revision, .{
        .owner = decision.owner.owner,
        .action = .reserved,
        .position = .{ .raft = .{ .term = 7, .index = 3 } },
        .candidate_digest = admission.candidate_digest,
        .reservation_digest = admission.reservation_digest,
        .evidence_digest = @splat(8),
    });
    var building = decision;
    building.head = reserved_update.head;
    building.owner = reserved_update.owner;
    var build_lookup = request;
    build_lookup.operation = .build;
    const build_request = try building.raftBuild(build_lookup, reserved, .{ .records = 1 });
    try build_request.requireRaftBinding(reserved);
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, build_request.requireBinding(reserved));
    var wrong_build = reserved;
    wrong_build.inputs_digest[0] ^= 1;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, building.raftBuild(build_lookup, wrong_build, .{}));
    const build_control: execution.Request = .{ .table_id = request.table_id, .group_id = request.group_id, .id = request.id, .operation = .build };
    var build_response: execution.ControlResponse = .{ .raft_build = .{ .root_generation = 6, .progress = .{ .binding = reserved } } };
    try build_response.validate(build_control);
    build_response.raft_build.progress.state = .ready;
    try std.testing.expectError(error.InvalidRelationalIndexProgress, build_response.validate(build_control));
    build_response.raft_build.progress.position = .{ .raft = .{ .term = 7, .index = 4 } };
    build_response.raft_build.progress.progress_digest = @splat(9);
    try build_response.validate(build_control);
    build_response.raft_build.progress.position = .{ .native = .{ .namespace = reserved.fence.namespace, .sequence = 4 } };
    try std.testing.expectError(error.InvalidControlReceiptPosition, build_response.validate(build_control));
    // Synthetic owner data qualifies scope/signature/body checks only. The
    // storage/ABI tests independently qualify retained producer provenance.
    const Source = local.storage_db_relational_index_owner_job.private_claims.SourceStream;
    var source_page = try Source.PreparedSource.init(a, reserved, .{ .table_name = dispatch.value.table_name, .generation = @splat(6), .schema_version = reserved.physical_candidate.schema_version, .tuple_fingerprint = @splat(7), .nulls_not_distinct = false }, @splat(8), .ready, &.{});
    defer source_page.deinit();
    std.mem.writeInt(u64, source_page.header[104..112], 1, .little);
    @memcpy(source_page.header[112..145], &try (local.storage_db_receipt_position.Position{ .raft = .{ .term = 7, .index = 4 } }).encode());
    std.crypto.hash.Blake3.hash(source_page.header[0..288], source_page.header[288..320], .{});
    const source_b64 = try a.alloc(u8, std.base64.standard.Encoder.calcSize(source_page.payload.len));
    defer a.free(source_b64);
    _ = std.base64.standard.Encoder.encode(source_b64, source_page.payload);
    const wire: native_control.SourceWire = .{ .binding = reserved, .header = .{ .bytes = source_page.header }, .payload_b64 = source_b64 };
    var source_permission = building;
    source_permission.raft_signing = signing.raft_signing;
    build_lookup.raft_reporter = sign_request.raft_reporter;
    var source_scope = actual;
    source_scope.completed_index = 4;
    const source_proof = try source_permission.signRaftSource(build_lookup, wire, source_scope, root);
    const source_request: execution.Request = .{ .table_id = request.table_id, .group_id = request.group_id, .id = request.id, .operation = .source };
    const source_response: execution.ControlResponse = .{ .raft_source = .{ .root_generation = source_scope.root_generation, .observation = wire, .signed_source = source_proof } };
    try source_response.validate(source_request);
    var source_body = try source_response.raft_source.decodeSignedRaft(a, source_request);
    defer source_body.deinit();
    try std.testing.expectEqual(@as(usize, 0), source_body.batch.?.rows().len);
    try std.testing.expectError(error.InvalidPrivateIndexClaimInventory, source_response.raft_source.decodeSigned(a, source_request));
    source_scope.completed_index = 3;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, source_permission.signRaftSource(build_lookup, wire, source_scope, root));
    const original_byte = source_b64[0];
    source_b64[0] = if (original_byte == 'A') 'B' else 'A';
    try std.testing.expectError(error.InvalidPrivateIndexClaimInventory, source_response.raft_source.decodeSignedRaft(a, source_request));
    source_b64[0] = original_byte;
    const claim_command = try source_permission.raftClaims(build_lookup, reserved, &.{.{ .tuple = "target-tuple", .parent_table = dispatch.value.table_name, .parent_key = "row", .schema_version = 2 }});
    const delivered: native_control.DeliveredClaims = .{ .binding = reserved, .claims_digest = try claim_command.digest(), .position = .{ .raft = .{ .term = 7, .index = 4 } }, .duplicate = true };
    source_scope.completed_index = 4;
    const claim_proof = try source_permission.signRaftClaims(build_lookup, claim_command, delivered, source_scope, root);
    const claim_request: execution.ClaimRequest = .{ .table_id = request.table_id, .group_id = request.group_id, .id = request.id, .claims = claim_command.claims };
    const claim_response: execution.ClaimResponse = .{ .raft_applied = .{ .root_generation = source_scope.root_generation, .outcome = delivered, .signed_delivery = claim_proof } };
    try claim_response.validate(claim_request);
    try (try claim_response.requireSignedDelivery(claim_request)).verifyFor(claim_command);
    {
        const seed_pq: [32]u8 = @splat(19);
        const public = (try signing_keys.MLDSA87.KeyPair.generateDeterministic(seed_pq)).public_key.toBytes();
        const pq: signing_keys.PqIdentity = .{ .seed = seed_pq, .root_incarnation = root.root_incarnation, .key_id = signing_keys.pqKeyId(&public) };
        var signed_response = source_response;
        signed_response.raft_source.source_mldsa87 = try signed_response.raft_source.countersign(a, &pq);
        defer a.free(signed_response.raft_source.source_mldsa87.?);
        try signed_response.validate(source_request);
        const batch: SignedSourceBatch = .{ .binding = reserved, .header = wire.header.?, .proof = source_proof, .source_mldsa87 = signed_response.raft_source.source_mldsa87 };
        try batch.verifyFor(&source_body);
        try batch.requireVerifier(&public);
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, batch.requireVerifier(null));
        var target = try claim_response.requireSignedDelivery(claim_request);
        const classical = try target.commitment();
        try target.countersign(a, &pq);
        defer target.freeCountersignature(a);
        var hybrid = claim_response;
        hybrid.raft_applied.claim_mldsa87 = target.claim_mldsa87;
        const verified = try hybrid.requireSignedDelivery(claim_request);
        try verified.requireVerifier(&public);
        try std.testing.expect(!std.mem.eql(u8, &classical, &try verified.commitment()));
        var other_public = public;
        other_public[0] ^= 1;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, verified.requireVerifier(&other_public));
    }
    var bad_claim = claim_response;
    bad_claim.raft_applied.outcome.position = .{ .native = .{ .namespace = reserved.fence.namespace, .sequence = 4 } };
    try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, bad_claim.validate(claim_request));
    source_scope.completed_index = 3;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, source_permission.signRaftClaims(build_lookup, claim_command, delivered, source_scope, root));
    const source_delivery = @import("source_delivery.zig");
    var empty_routes = try local.storage_db_relational_index_owner_job.private_claims.delivery.Subset.init(a, source_permission.owner.owner, source_permission.head.owner_count, &.{});
    defer empty_routes.deinit();
    const closure: source_delivery.Request = .{ .ordinal = 1, .batch_digest = wire.header.?.digest(), .targets = .{ .items = &.{} } };
    var closed = try source_delivery.prepare(a, &source_body, &empty_routes, closure, .{});
    defer closed.deinit();
    source_scope.completed_index = 4;
    const closure_proof = try source_permission.signRaftClosure(build_lookup, closed.data, source_scope, root);
    const closure_request: execution.ClaimRequest = .{ .table_id = request.table_id, .group_id = request.group_id, .id = request.id, .closure = closure };
    const closure_response: execution.ClaimResponse = .{ .closed = .{ .root_generation = source_scope.root_generation, .data = closed.data, .proof = closure_proof } };
    try closure_response.validate(closure_request);
    try (source_delivery.Signed{ .data = closed.data, .proof = closure_proof }).verify();
    {
        const public = (try signing_keys.MLDSA87.KeyPair.generateDeterministic(@splat(26))).public_key.toBytes();
        const pq: signing_keys.PqIdentity = .{ .seed = @splat(26), .root_incarnation = root.root_incarnation, .key_id = signing_keys.pqKeyId(&public) };
        const old_commitment = try closed.signed(closure_proof).commitment();
        try closed.countersign(closure_proof, &pq);
        const complete = closed.signed(closure_proof);
        try complete.verify();
        try complete.requireVerifier(&public);
        try std.testing.expect(!std.mem.eql(u8, &old_commitment, &try complete.commitment()));
        var hybrid = closure_response;
        hybrid.closed.closure_mldsa87 = closed.closure_mldsa87;
        try hybrid.validate(closure_request);
        @constCast(closed.closure_mldsa87.?)[300] ^= 1;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, hybrid.validate(closure_request));
        closed.clearSignature();
    }
    source_scope.completed_index = 3;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, source_permission.signRaftClosure(build_lookup, closed.data, source_scope, root));
    const journal = @import("delivery_journal.zig");
    var accepted: Source.Accepted = .{ .metadata_incarnation = source_permission.metadata_incarnation, .binding_digest = try journal.bindingDigest(reserved), .scope_digest = wire.header.?.bytes[40..72].*, .ordinal = 1, .rows = 0, .batch_rows = 0, .source_sequence = 4, .batch_digest = wire.header.?.digest(), .logical_digest = try closed.data.logicalDigest(), .previous_decision = @splat(0), .decision_digest = @splat(0), .state = .ready };
    accepted.decision_digest = accepted.computedDigest();
    source_permission.owner.source_delivery = @splat(1);
    const consume_command: native_control.ConsumeCommand = .{ .binding = reserved, .accepted = accepted };
    try source_permission.requireRaftConsumptionProposal(dispatch.value.table_name, build_lookup, consume_command, accepted);
    var different_accepted = accepted;
    different_accepted.logical_digest[0] ^= 1;
    different_accepted.decision_digest = different_accepted.computedDigest();
    try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, source_permission.requireRaftConsumptionProposal(dispatch.value.table_name, build_lookup, consume_command, different_accepted));
    const consumed: Source.Consumption = .{ .accepted = accepted, .header = wire.header.?, .position = .{ .raft = .{ .term = 7, .index = 5 } }, .previous_digest = @splat(0) };
    source_scope.completed_index = 5;
    const consumed_proof = try source_permission.signRaftConsumption(build_lookup, reserved, consumed, source_scope, root);
    const consume_request: execution.ClaimRequest = .{ .table_id = request.table_id, .group_id = request.group_id, .id = request.id, .consume = .{ .ordinal = 1, .batch_digest = accepted.batch_digest } };
    const consume_response: execution.ClaimResponse = .{ .raft_consumed = .{ .root_generation = source_scope.root_generation, .binding = reserved, .record = consumed, .proof = consumed_proof } };
    try consume_response.validate(consume_request);
    try (try consume_response.requireSignedConsumption(consume_request)).verify();
    {
        const public = (try signing_keys.MLDSA87.KeyPair.generateDeterministic(@splat(26))).public_key.toBytes();
        const pq: signing_keys.PqIdentity = .{ .seed = @splat(26), .root_incarnation = root.root_incarnation, .key_id = signing_keys.pqKeyId(&public) };
        var evidence = try consume_response.requireSignedConsumption(consume_request);
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, evidence.requireVerifier(&public));
        try evidence.countersign(std.testing.allocator, &pq);
        defer std.testing.allocator.free(evidence.consumption_mldsa87.?);
        try evidence.requireVerifier(&public);
        var hybrid = consume_response;
        hybrid.raft_consumed.consumption_mldsa87 = evidence.consumption_mldsa87;
        try hybrid.validate(consume_request);
        const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, hybrid, .{});
        defer std.testing.allocator.free(encoded);
        var parsed_consumption = try std.json.parseFromSlice(execution.ClaimResponse, std.testing.allocator, encoded, .{});
        defer parsed_consumption.deinit();
        try (try parsed_consumption.value.requireSignedConsumption(consume_request)).requireVerifier(&public);
        hybrid.raft_consumed.proof = null;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, hybrid.validate(consume_request));
        hybrid.raft_consumed.proof = consumed_proof;
        @constCast(evidence.consumption_mldsa87.?)[3000] ^= 1;
        try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, hybrid.validate(consume_request));
    }
    source_scope.completed_index = 4;
    try std.testing.expectError(error.IndexOwnerReceiptChanged, source_permission.signRaftConsumption(build_lookup, reserved, consumed, source_scope, root));
    // The current configuration can attest retained effects, including
    // an effect originally applied before this configuration took over.
    source_permission.raft_signing.?.quepaxa_configuration = 8;
    source_permission.raft_signing.?.reported_term = 0;
    source_permission.raft_signing.?.reported_applied_index = 0;
    source_scope.leader_term = 8;
    source_scope.completed_index = 6;
    source_scope.quepaxa_prefix = .{ .applied_index = 6, .quepaxa = .{ .incarnation = source_permission.metadata_incarnation, .configuration = 8, .prefix = @splat(42) } };
    const signed_source = try source_permission.signRaftSource(build_lookup, wire, source_scope, root);
    const signed_target = try source_permission.signRaftClaims(build_lookup, claim_command, delivered, source_scope, root);
    const signed_closure = try source_permission.signRaftClosure(build_lookup, closed.data, source_scope, root);
    const signed_consumption = try source_permission.signRaftConsumption(build_lookup, reserved, consumed, source_scope, root);
    const protocol = @import("../topology_protocol.zig");
    const qp_source = SignedSourceBatch{ .binding = wire.binding, .header = wire.header.?, .proof = signed_source };
    try qp_source.verifyFor(&source_body);
    try (SignedClaimDelivery{ .outcome = delivered, .proof = signed_target }).verifyFor(claim_command);
    const qp_closure: source_delivery.Signed = .{ .data = closed.data, .proof = signed_closure };
    try qp_closure.verify();
    const qp_completion: journal.CompletionRequest = .{
        .query = .{ .table_id = request.table_id, .group_id = request.group_id, .id = request.id },
        .consumed = try journal.Consumed.fromRecord(consumed, signed_consumption),
    };
    try qp_completion.validate();
    try std.testing.expectEqual(protocol.quepaxa_index_delivery_version, qp_completion.decoderVersion());
    try std.testing.expectEqual(protocol.quepaxa_index_delivery_version, (journal.Request{ .signed = qp_closure }).decoderVersion());
    const encoded = try std.json.Stringify.valueAlloc(a, qp_completion, .{});
    defer a.free(encoded);
    const decoded_completion = try std.json.parseFromSlice(journal.CompletionRequest, a, encoded, .{});
    defer decoded_completion.deinit();
    try decoded_completion.value.validate();
    try std.testing.expectEqualDeep(qp_completion, decoded_completion.value);
    var tampered = decoded_completion.value;
    tampered.consumed.proof.quepaxa_prefix.?.hash[0] ^= 1;
    try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, tampered.validate());
    tampered = decoded_completion.value;
    tampered.consumed.proof.quepaxa_prefix = null;
    try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, tampered.validate());
    // Even an authentic signature cannot attach an effect to an earlier cut.
    tampered = decoded_completion.value;
    tampered.consumed.proof.quepaxa_prefix.?.index = 4;
    tampered.consumed.proof = try tampered.consumed.proof.sign(root, try consumed.prefix().digest());
    try std.testing.expectError(error.InvalidPrivateIndexClaimReceipt, tampered.validate());
    decision.disposition = .acknowledged;
    try std.testing.expectError(error.InvalidGenerationPublication, decision.raftControl(reserve_request, reserved));
    try dispatch.value.requireBinding(decision.head, decision.owner.owner, reserved, .raft, decision.metadata_incarnation);
    try std.testing.expectError(error.GenerationPublicationChanged, dispatch.value.requireBinding(decision.head, decision.owner.owner, reserved, .raft, @splat('f')));
    var wrong_head = decision.head;
    wrong_head.plan_id[0] ^= 1;
    try std.testing.expectError(error.InvalidCatalogRecord, dispatch.value.requireBinding(wrong_head, decision.owner.owner, reserved, .raft, decision.metadata_incarnation));
}

test "relational index publication native dispatch binds exact admitted fence and packs raw manifest without recompilation" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var plan = try testPlan(arena.allocator());
    var native_owner = [_]Owner{plan.owners[0]};
    native_owner[0].receipt_authority = .native;
    plan.owners = &native_owner;
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    var dispatch = try std.json.parseFromSlice(Dispatch, a, prepared.dispatch[0], .{});
    defer dispatch.deinit();
    var inputs = try std.json.parseFromSlice(Inputs, a, prepared.inputs, .{});
    defer inputs.deinit();
    const decision: OwnerDecision = .{
        .metadata_group_id = 13,
        .metadata_incarnation = std.fmt.bytesToHex(plan.table_guard.incarnation, .lower),
        .head = prepared.head,
        .owner = prepared.owners[0],
        .disposition = .execute,
        .dispatch = dispatch.value,
        .inputs = inputs.value,
    };
    const admission = try decision.nativeAdmission();
    try std.testing.expectError(error.InvalidGenerationPublication, decision.raftAdmission());
    var foreign_cluster = decision;
    foreign_cluster.metadata_incarnation = @splat('f');
    try std.testing.expectError(error.GenerationPublicationChanged, foreign_cluster.nativeAdmission());
    const request: OwnerRequest = .{
        .table_id = plan.before.table_id,
        .group_id = native_owner[0].range.group_id,
        .id = plan.id,
        .operation = .fence,
    };
    // The hot permission projection needs no schema-sized inputs. Admission
    // still requires them, but control/status dispatch must bind the request.
    var permission = decision;
    permission.inputs = null;
    const execution_identity = try permission.nativeExecutionIdentity(request);
    try std.testing.expectEqual(admission.id, execution_identity.id);
    try std.testing.expectEqual(admission.owner_digest, execution_identity.owner_digest);
    // This synthetic binding tests only projection conversion. It is not
    // committed storage evidence and is never signed or sent as an ACK.
    const binding: local.storage_db_relational_index_owner_job.Binding = .{
        .id = admission.id,
        .plan_digest = admission.plan_digest,
        .owner_digest = admission.owner_digest,
        .ordinal = admission.ordinal,
        .authority = .native,
        .fence = admission.fence,
        .integrity_before = admission.fence.catalog_digest,
        .integrity_reserved = admission.reservation_digest,
        .integrity_candidate = admission.candidate_digest,
        .schema_before = permission.dispatch.?.native_schema_digest,
        .physical_before = null,
        .physical_reserved = .{ .revision = 2, .schema_version = 1, .blob_digest = @splat(4) },
        .physical_candidate = .{ .revision = 2, .schema_version = 2, .blob_digest = @splat(5) },
        .index = .{ .generation = 2, .slot = 0 },
        .inputs_digest = permission.dispatch.?.native_inputs_digest,
    };
    const fence_control = try permission.nativeControl(request, binding);
    try std.testing.expectEqual(.fenced, fence_control.effect);
    try std.testing.expectEqualSlices(u8, &try binding.encode(), &try fence_control.binding.encode());
    try std.testing.expect(fence_control.inputs_b64 == null);
    const fenced = try progress.acknowledge(permission.head, permission.owner, permission.head.revision, .{
        .owner = permission.owner.owner,
        .action = .fenced,
        .position = .{ .native = .{ .namespace = binding.fence.namespace, .sequence = 1 } },
        .candidate_digest = permission.head.candidate_digest,
        .reservation_digest = permission.head.reservation_digest,
        .evidence_digest = @splat(9),
    });
    var reserving = permission;
    reserving.head = fenced.head;
    reserving.owner = fenced.owner;
    var reserve_request = request;
    reserve_request.operation = .reserve;
    var already_reserved = binding;
    already_reserved.phase = .reserved;
    const reserve_control = try reserving.nativeControl(reserve_request, already_reserved);
    try std.testing.expectEqual(.reserved, reserve_control.effect);
    try std.testing.expectEqual(.fencing, reserve_control.binding.phase);
    try std.testing.expectEqual(.reserved, already_reserved.phase);
    try std.testing.expectEqualSlices(u8, &try binding.encode(), &try reserve_control.binding.encode());
    const reserved = try progress.acknowledge(reserving.head, reserving.owner, reserving.head.revision, .{
        .owner = reserving.owner.owner,
        .action = .reserved,
        .position = .{ .native = .{ .namespace = binding.fence.namespace, .sequence = 2 } },
        .candidate_digest = reserving.head.candidate_digest,
        .reservation_digest = reserving.head.reservation_digest,
        .evidence_digest = @splat(10),
    });
    var building = permission;
    building.head = reserved.head;
    building.owner = reserved.owner;
    var build_request = request;
    build_request.operation = .build;
    const build = try building.nativeBuild(build_request, already_reserved, .{ .records = 7 });
    try build.requireBinding(already_reserved);
    try std.testing.expectEqual(@as(usize, 7), build.budget.records);
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, building.nativeBuild(build_request, binding, .{}));
    try std.testing.expectError(error.GenerationPublicationChanged, permission.nativeBuild(build_request, already_reserved, .{}));
    try std.testing.expectError(error.InvalidGenerationPublication, building.nativeBuild(reserve_request, already_reserved, .{}));
    var replaced = already_reserved;
    replaced.inputs_digest[0] ^= 1;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, build.requireBinding(replaced));
    try std.testing.expectError(error.InvalidRelationalIndexBudget, building.nativeBuild(build_request, already_reserved, .{ .records = 0 }));
    try std.testing.expectError(error.GenerationPublicationChanged, permission.nativeControl(reserve_request, binding));
    var changed_binding = binding;
    changed_binding.owner_digest[0] ^= 1;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, permission.nativeControl(request, changed_binding));
    changed_binding = binding;
    changed_binding.fence.admission_epoch += 1;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, permission.nativeControl(request, changed_binding));
    changed_binding = binding;
    changed_binding.integrity_candidate[0] ^= 1;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, permission.nativeControl(request, changed_binding));
    changed_binding = binding;
    changed_binding.integrity_reserved[0] ^= 1;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, permission.nativeControl(request, changed_binding));
    changed_binding = binding;
    changed_binding.authority = .raft;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, permission.nativeControl(request, changed_binding));
    changed_binding = binding;
    changed_binding.physical_reserved.schema_version += 1;
    changed_binding.physical_candidate.schema_version += 1;
    try std.testing.expectError(error.PrivateIndexOwnerJobChanged, permission.nativeControl(request, changed_binding));
    var unsupported = request;
    unsupported.operation = .cancel;
    try std.testing.expectError(error.InvalidGenerationPublication, permission.nativeControl(unsupported, binding));
    try std.testing.expectError(error.GenerationPublicationChanged, permission.nativeCancellationIntent());
    var cancel_permission = permission;
    cancel_permission.head = try permission.head.cancel(permission.head.revision, .requested);
    const intent = try cancel_permission.nativeCancellationIntent();
    try std.testing.expect(intent.eql(admission));
    try std.testing.expect(cancel_permission.inputs == null);
    cancel_permission.disposition = .acknowledged;
    try std.testing.expectError(error.InvalidGenerationPublication, cancel_permission.nativeCancellationIntent());
    var wrong_request = request;
    wrong_request.table_id += 1;
    try std.testing.expectError(error.GenerationPublicationChanged, permission.nativeExecutionIdentity(wrong_request));
    wrong_request = request;
    wrong_request.group_id += 1;
    try std.testing.expectError(error.GenerationPublicationChanged, permission.nativeExecutionIdentity(wrong_request));
    wrong_request = request;
    wrong_request.id[0] ^= 1;
    try std.testing.expectError(error.GenerationPublicationChanged, permission.nativeExecutionIdentity(wrong_request));
    wrong_request = request;
    wrong_request.operation = .reserve;
    try std.testing.expectError(error.GenerationPublicationChanged, permission.nativeExecutionIdentity(wrong_request));
    permission.disposition = .acknowledged;
    try std.testing.expectError(error.InvalidGenerationPublication, permission.nativeExecutionIdentity(request));
    permission = decision;
    permission.metadata_group_id = 0;
    try std.testing.expectError(error.InvalidGenerationPublication, permission.nativeExecutionIdentity(request));
    permission = decision;
    permission.metadata_incarnation = @splat(0);
    try std.testing.expectError(error.InvalidGenerationPublication, permission.nativeExecutionIdentity(request));
    try std.testing.expectEqual(plan.id, admission.id);
    try std.testing.expectEqual(prepared.head.plan_digest, admission.plan_digest);
    try std.testing.expectEqual(prepared.owners[0].owner.fence_digest, admission.owner_digest);
    try std.testing.expectEqual(prepared.head.candidate_digest, admission.candidate_digest);
    try std.testing.expectEqual(prepared.head.reservation_digest, admission.reservation_digest);
    try std.testing.expectEqual(@as(u64, 7), admission.fence.admission_epoch);
    try std.testing.expectEqual(std.mem.readInt(u64, plan.id[0..8], .little), admission.fence.transition_id);
    try std.testing.expectEqual(std.mem.readInt(u64, plan.id[8..16], .little), admission.fence.attempt);
    try std.testing.expectEqual(@as(u64, 301), admission.fence.owner_group_id);
    try std.testing.expectEqual(admission.fence.owner_group_id, admission.fence.peer_group_id);
    try std.testing.expectEqual(.index_build, admission.fence.role);
    try std.testing.expectEqual(native_owner[0].namespace, admission.fence.namespace);
    try std.testing.expectEqual(native_owner[0].catalog_digest, admission.fence.catalog_digest);
    var manifest = try inputs.value.prepareNativeManifest(a, prepared.head);
    defer manifest.deinit();
    try std.testing.expectEqualSlices(u8, prepared.candidate.inputs.bytes, manifest.bytes);
    const Check = struct {
        fn run(allocator: Allocator, input: Inputs, head: progress.Head) !void {
            var owned_manifest = try input.prepareNativeManifest(allocator, head);
            defer owned_manifest.deinit();
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{ inputs.value, prepared.head });
    var bad = decision;
    bad.inputs = null;
    try std.testing.expectError(error.InvalidGenerationPublication, bad.nativeAdmission());
    bad = decision;
    bad.disposition = .acknowledged;
    try std.testing.expectError(error.InvalidGenerationPublication, bad.nativeAdmission());
    bad = decision;
    bad.head = try prepared.head.cancel(prepared.head.revision, .requested);
    try std.testing.expectError(error.GenerationPublicationChanged, bad.nativeAdmission());
    bad = decision;
    bad.dispatch.?.owner.admission_epoch += 1;
    try std.testing.expectError(error.InvalidCatalogRecord, bad.nativeAdmission());
    bad = decision;
    bad.dispatch.?.owner.namespace.range_id += 1;
    try std.testing.expectError(error.InvalidCatalogRecord, bad.nativeAdmission());
    bad = decision;
    bad.inputs.?.after.schema_json = "{}";
    try std.testing.expectError(error.InvalidCatalogRecord, bad.nativeAdmission());
    bad = decision;
    bad.inputs.?.before.schema_json = "{}";
    try std.testing.expectError(error.InvalidCatalogRecord, bad.nativeAdmission());
    bad = decision;
    bad.dispatch.?.successor_schema_version += 1;
    try std.testing.expectError(error.InvalidCatalogRecord, bad.nativeAdmission());
    var malformed = inputs.value;
    malformed.catalog_before_b64 = "not base64!";
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, malformed.prepareNativeManifest(a, prepared.head));
    malformed = inputs.value;
    malformed.plan_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidCatalogRecord, malformed.prepareNativeManifest(a, prepared.head));
    // IDs must be representable without replacing either half by a fake
    // transition or attempt. Reject them at metadata admission, not data apply.
    var invalid_plan = plan;
    @memset(invalid_plan.id[0..8], 0);
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, invalid_plan.prepare(a));
    invalid_plan = plan;
    @memset(invalid_plan.id[8..16], 0);
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, invalid_plan.prepare(a));
}

test "relational index publication prepares owned immutable head owner and reserved name postimages" {
    const a = std.testing.allocator;
    var prepared = blk: {
        var scratch = std.heap.ArenaAllocator.init(a);
        defer scratch.deinit();
        const plan = try testPlan(scratch.allocator());
        break :blk try plan.prepare(a);
    };
    defer prepared.deinit();
    try std.testing.expectEqual(progress.Phase.fencing, prepared.head.phase);
    try std.testing.expectEqual(@as(u16, 1), prepared.head.owner_count);
    try std.testing.expectEqualSlices(u8, &digest(prepared.frame), &prepared.head.plan_digest);
    try std.testing.expectEqualStrings("email_idx", prepared.name_key.name);
    const pending = try (names.Entry{}).reserve(prepared.name_reservation);
    try std.testing.expect(pending.active == null);
    try std.testing.expectEqual(names.Phase.reserved, pending.pending.?.phase);
    try std.testing.expectEqual(@as(u32, 1), prepared.candidate.reservation.catalog.schema_version);
    try std.testing.expect(prepared.candidate.reservation.catalog.find(.unique, "email_idx") == null);
    // Decode the immutable frame after preparation; progress is not embedded
    // in the plan, and every typed owner/schema identity survives persistence.
    var decoded = try std.json.parseFromSlice(Plan, a, prepared.frame, .{});
    defer decoded.deinit();
    try std.testing.expectEqualSlices(u8, &try ownerFenceDigest(decoded.value.owners[0]), &prepared.owners[0].owner.fence_digest);
    var replay = try decoded.value.prepare(a);
    defer replay.deinit();
    try std.testing.expectEqualSlices(u8, prepared.frame, replay.frame);
    try std.testing.expectEqualSlices(u8, &prepared.head.plan_digest, &replay.head.plan_digest);
}

test "relational index publication SQL command fence preserves unscoped bytes and exact scoped replay" {
    const wire = @import("../schema_reader_wire.zig");
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var plan = try testPlan(arena.allocator());
    var unscoped = try plan.prepare(a);
    defer unscoped.deinit();
    // Match the old field order and bytes, including the absence of a
    // nullable field. Even a null extension would change the retained digest.
    const original = try std.json.Stringify.valueAlloc(a, .{
        .format_version = @as(u16, 1),
        .id = plan.id,
        .namespace_id = plan.namespace_id,
        .index_name = plan.index_name,
        .table_guard = plan.table_guard,
        .before = plan.before,
        .after = plan.after,
        .catalog_before_b64 = plan.catalog_before_b64,
        .owners = plan.owners,
    }, .{});
    defer a.free(original);
    try std.testing.expectEqualSlices(u8, original, unscoped.frame);
    try std.testing.expect(!wire.requiresIndexCommandFence(unscoped.frame));

    plan.format_version = Plan.scoped_format_version;
    plan.index_command_fence = testing.commandFence();
    var scoped = try plan.prepare(a);
    defer scoped.deinit();
    try std.testing.expect(wire.requiresIndexCommandFence(scoped.frame));
    try std.testing.expect(!std.meta.eql(unscoped.head.plan_digest, scoped.head.plan_digest));
    try std.testing.expectEqual(unscoped.head.candidate_digest, scoped.head.candidate_digest);
    try std.testing.expectEqual(scoped.head.plan_digest, scoped.owners[0].owner.plan_digest);
    try std.testing.expect(!wire.requiresIndexCommandFence(scoped.inputs));
    try std.testing.expect(!wire.requiresIndexCommandFence(scoped.dispatch[0]));
    var projection = try Projection.decode(a, scoped.frame, plan.before.table_id);
    defer projection.deinit();
    try std.testing.expectEqualDeep(plan.index_command_fence, projection.value.index_command_fence);

    const request: BeginRequest = .{ .metadata_incarnation = std.fmt.bytesToHex(plan.table_guard.incarnation, .lower), .begin = .{ .plan = plan } };
    const observation = try request.observation(&scoped);
    const bytes = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(bytes);
    try std.testing.expect(wire.requiresIndexCommandFence(bytes));
    var decoded = try std.json.parseFromSlice(BeginRequest, a, bytes, .{});
    defer decoded.deinit();
    var replay = try decoded.value.begin.plan.prepare(a);
    defer replay.deinit();
    try std.testing.expectEqualSlices(u8, scoped.frame, replay.frame);
    try std.testing.expectEqualSlices(u8, scoped.inputs, replay.inputs);
    try std.testing.expectEqualSlices(u8, scoped.dispatch[0], replay.dispatch[0]);
    try std.testing.expectEqualDeep(observation, try decoded.value.observation(&replay));
    const status: AdmissionStatus = .{ .metadata_incarnation = request.metadata_incarnation, .head = scoped.head };
    try std.testing.expect(try status.isAdmitted(observation));

    // A different command cannot observe the earlier admission as its own,
    // even when the candidate, table and random plan ID all match.
    decoded.value.begin.plan.index_command_fence.?.command.sequence += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, decoded.value.observation(&scoped));
    var changed = try decoded.value.begin.plan.prepare(a);
    defer changed.deinit();
    try std.testing.expectError(error.GenerationPublicationChanged, status.isAdmitted(try decoded.value.observation(&changed)));
    var foreign = request;
    foreign.metadata_incarnation = std.fmt.bytesToHex(@as([16]u8, @splat(7)), .lower);
    try std.testing.expectError(error.InvalidGenerationPublication, foreign.observation(&scoped));
}

test "relational index publication SQL command fence rejects incomplete and downgraded plans" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var plan = try testPlan(arena.allocator());
    plan.index_command_fence = testing.commandFence();
    // A reader projecting just the namespace must reject the same malformed
    // version and fence pairs as the full candidate decoder.
    for ([_]u16{ 1, Plan.scoped_format_version + 1, Plan.scoped_format_version }) |version| {
        plan.format_version = version;
        if (version == Plan.scoped_format_version) plan.index_command_fence = null;
        try std.testing.expectError(error.InvalidIndexPublicationCandidate, plan.prepare(a));
        const frame = try std.json.Stringify.valueAlloc(a, plan, .{});
        defer a.free(frame);
        try std.testing.expectError(error.InvalidCatalogRecord, Projection.decode(a, frame, plan.before.table_id));
    }
    plan.index_command_fence = testing.commandFence();
    plan.index_command_fence.?.command.sequence = 0;
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, plan.prepare(a));
    plan.index_command_fence = testing.commandFence();
    plan.index_command_fence.?.backend.incarnation = @splat(9);
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, plan.prepare(a));
}

test "relational index publication worker projections use three point reads own borrowed bytes and clean every allocation failure" {
    const Reader = struct {
        prepared: *const Prepared,
        scratch: []u8,
        calls: usize = 0,
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            self.calls += 1;
            var buf: [160]u8 = undefined;
            const source = if (std.mem.eql(u8, key, try inputsKey(&buf, 13, self.prepared.head.table_id)))
                self.prepared.inputs
            else if (std.mem.eql(u8, key, try dispatchKey(&buf, 13, self.prepared.head.table_id, 0)))
                self.prepared.dispatch[0]
            else
                return error.UnexpectedRead;
            @memset(self.scratch, 0);
            @memcpy(self.scratch[0..source.len], source);
            return self.scratch[0..source.len];
        }
        fn exercise(a: Allocator, p: *const Prepared) !void {
            const scratch = try a.alloc(u8, @max(p.inputs.len, p.dispatch[0].len));
            defer a.free(scratch);
            var reader: @This() = .{ .prepared = p, .scratch = scratch };
            var inputs = try readInputs(a, &reader, 13, p.head);
            defer inputs.deinit();
            var dispatch = try readDispatch(a, &reader, 13, p.owners[0].owner);
            defer dispatch.deinit();
            var decision = try readDecisionInputs(a, &reader, 13, p.head);
            defer decision.deinit();
            @memset(scratch, 0);
            try std.testing.expectEqual(@as(usize, 3), reader.calls);
            try std.testing.expectEqualDeep(inputs.value.before, decision.value.before);
            try std.testing.expectEqualDeep(inputs.value.after, decision.value.after);
            try std.testing.expectEqualSlices(u8, &dispatch.value.table_guard.owner.schema_digest, &digest(inputs.value.before.schema_json));
            var candidate = try inputs.value.prepareCandidate(a, p.head);
            defer candidate.deinit();
            try std.testing.expectEqualSlices(u8, p.candidate.next.value, candidate.next.value);
            try std.testing.expectEqualStrings(inputs.value.before.name, dispatch.value.table_name);
            try std.testing.expectEqualSlices(u8, &digest(inputs.value.after.schema_json), &dispatch.value.successor_schema_digest);
        }
    };
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try testPlan(arena.allocator());
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    try Reader.exercise(a, &prepared);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, Reader.exercise, .{&prepared});
}

test "relational index publication decision projection skips large predecessor payloads within bounded memory" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try testPlan(arena.allocator());
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    var parsed = try std.json.parseFromSlice(Inputs, a, prepared.inputs, .{});
    defer parsed.deinit();
    // Synthetic opaque input tests decoder memory only, not an admitted or
    // independently compiled catalog. Decisions do not reinterpret this field.
    const omitted_payload = try arena.allocator().alloc(u8, 1024 * 1024);
    @memset(omitted_payload, 'a');
    parsed.value.catalog_before_b64 = omitted_payload;
    const bytes = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(bytes);
    const Reader = struct {
        bytes: []const u8,
        pub fn get(self: @This(), _: []const u8) ![]const u8 {
            return self.bytes;
        }
    };
    var reader: Reader = .{ .bytes = bytes };
    var memory: [64 * 1024]u8 = undefined;
    var limited = std.heap.FixedBufferAllocator.init(&memory);
    {
        var projected = try readDecisionInputs(limited.allocator(), &reader, 13, prepared.head);
        defer projected.deinit();
        try std.testing.expectEqualDeep(parsed.value.after, projected.value.after);
    }
    limited.reset();
    try std.testing.expectError(error.OutOfMemory, readInputs(limited.allocator(), &reader, 13, prepared.head));
}

test "relational index publication dispatch omits schema sized inputs and immutable projections replay exactly" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var plan = try testPlan(arena.allocator());
    const description = try arena.allocator().alloc(u8, 64 * 1024);
    @memset(description, 'x');
    plan.before.description = description;
    plan.after.description = description;
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    try std.testing.expect(prepared.inputs.len > 128 * 1024);
    try std.testing.expect(prepared.dispatch[0].len < 4096);
    try std.testing.expect(std.mem.indexOf(u8, prepared.dispatch[0], description[0..32]) == null);
    var decoded = try std.json.parseFromSlice(Plan, a, prepared.frame, .{});
    defer decoded.deinit();
    var replay = try decoded.value.prepare(a);
    defer replay.deinit();
    try std.testing.expectEqualSlices(u8, prepared.inputs, replay.inputs);
    try std.testing.expectEqualSlices(u8, prepared.dispatch[0], replay.dispatch[0]);
}

test "relational index publication reader pair joins active and prospective physical axes" {
    var before: records.TableRecord = .{ .table_id = 7, .name = "rows" };
    var after = before;
    try std.testing.expect(try readerRequirements(before, after) == null);
    before.schema_reader_requirements = .{ .semantic_version = 30, .encoding_version = 17 };
    after.schema_reader_requirements = .{ .semantic_version = 14, .encoding_version = 31 };
    try std.testing.expectEqualDeep(@as(?readers.ReaderRequirements, .{ .semantic_version = 30, .encoding_version = 31 }), try readerRequirements(before, after));
    after.schema_reader_requirements.?.semantic_version = 0;
    try std.testing.expectError(error.InvalidSchemaReaderRequirements, readerRequirements(before, after));
}

test "relational index publication projected candidate rejects changed admitted fingerprints" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try testPlan(arena.allocator());
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    var inputs = try std.json.parseFromSlice(Inputs, a, prepared.inputs, .{});
    defer inputs.deinit();
    var candidate = try inputs.value.prepareCandidate(a, prepared.head);
    defer candidate.deinit();
    var changed = prepared.head;
    changed.candidate_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, inputs.value.prepareCandidate(a, changed));
    changed = prepared.head;
    changed.reservation_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, inputs.value.prepareCandidate(a, changed));
    changed = prepared.head;
    changed.plan_id[0] ^= 1;
    try std.testing.expectError(error.InvalidCatalogRecord, inputs.value.prepareCandidate(a, changed));
    changed = prepared.head;
    changed.reader_requirements = .{ .semantic_version = 30, .encoding_version = 17 };
    try std.testing.expectError(error.InvalidCatalogRecord, inputs.value.prepareCandidate(a, changed));
    try std.testing.expectError(error.InvalidCatalogRecord, inputs.value.prepareNativeManifest(a, changed));
}

test "relational index publication cancellation release decision pins the cohort barrier not later ACK revisions" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try testing.plan(arena.allocator());
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    var head = try prepared.head.cancel(prepared.head.revision, .duplicate_key);
    const incarnation = std.fmt.bytesToHex(plan.table_guard.incarnation, .lower);
    try std.testing.expectError(error.InvalidCatalogRecord, cancellationReleaseDecisionDigest(13, incarnation, head));
    const owners = try a.dupe(progress.OwnerState, prepared.owners);
    defer a.free(owners);
    for (owners) |*owner| {
        const update = try progress.acknowledge(head, owner.*, head.revision, .{ .owner = owner.owner, .action = .canceled, .position = .{ .raft = .{ .term = 1, .index = 9 } }, .candidate_digest = head.candidate_digest, .reservation_digest = head.reservation_digest, .evidence_digest = @splat(7) });
        head = update.head;
        owner.* = update.owner;
    }
    const decision = try cancellationReleaseDecisionDigest(13, incarnation, head);
    const barrier = head.cancellation_revision;
    const encoded = try head.encode();
    try std.testing.expectEqualDeep(head, try progress.Head.decode(&encoded));
    for (owners) |*owner| {
        const update = try progress.acknowledge(head, owner.*, head.revision, .{ .owner = owner.owner, .action = .cancel_released, .position = .{ .raft = .{ .term = 1, .index = 10 } }, .candidate_digest = head.candidate_digest, .reservation_digest = head.reservation_digest, .evidence_digest = @splat(8) });
        head = update.head;
        owner.* = update.owner;
        try std.testing.expectEqual(barrier, head.cancellation_revision);
        try std.testing.expectEqual(decision, try cancellationReleaseDecisionDigest(13, incarnation, head));
    }
    head.revision += 1; // An accepted latest-root attestation can bump the CAS.
    try std.testing.expectEqual(decision, try cancellationReleaseDecisionDigest(13, incarnation, head));
    head.failure = .requested;
    try std.testing.expect(!std.mem.eql(u8, &decision, &try cancellationReleaseDecisionDigest(13, incarnation, head)));
    head.cancellation_revision = 0;
    try std.testing.expectError(error.InvalidGenerationPublication, head.validate());
}

test "relational index publication permission separates phase execution acknowledged retries and cancellation" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const plan = try testPlan(arena.allocator());
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    var head = prepared.head;
    var owner = prepared.owners[0];
    try std.testing.expectEqual(.execute, try ownerPermission(head, owner, .fence));
    try std.testing.expectError(error.GenerationPublicationChanged, ownerPermission(head, owner, .reserve));
    const canceled = try head.cancel(head.revision, .requested);
    try std.testing.expectEqual(.execute, try ownerPermission(canceled, owner, .cancel));
    try std.testing.expectError(error.GenerationPublicationChanged, ownerPermission(canceled, owner, .fence));
    for ([_]progress.Action{ .fenced, .reserved, .validated }, 0..) |action, i| {
        const update = try progress.acknowledge(head, owner, head.revision, .{
            .owner = owner.owner,
            .action = action,
            .position = .{ .raft = .{ .term = 1, .index = i + 1 } },
            .candidate_digest = head.candidate_digest,
            .reservation_digest = head.reservation_digest,
            .evidence_digest = @splat(9),
        });
        head = update.head;
        owner = update.owner;
        try std.testing.expectEqual(.acknowledged, try ownerPermission(head, owner, .fence));
    }
    try std.testing.expectEqual(.acknowledged, try ownerPermission(head, owner, .build));
    try std.testing.expectError(error.GenerationPublicationChanged, ownerPermission(head, owner, .install));
    head = try head.decidePublish(head.revision);
    try std.testing.expectEqual(.execute, try ownerPermission(head, owner, .install));
    const Reader = struct {
        value: ?[]const u8,
        pub fn get(self: *@This(), _: []const u8) anyerror![]const u8 {
            return self.value orelse error.NotFound;
        }
    };
    var reader: Reader = .{ .value = null };
    try requireActivePointer(&reader, 13, head);
    reader.value = &head.plan_id;
    try std.testing.expectError(error.GenerationPublicationChanged, requireActivePointer(&reader, 13, head));
    try requireActivePointer(&reader, 13, prepared.head);
    reader.value = null;
    try std.testing.expectError(error.GenerationPublicationChanged, requireActivePointer(&reader, 13, prepared.head));
}

test "relational index publication rejects stale guards partial cuts and substituted owner identities" {
    const a = std.testing.allocator;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const plan = try testPlan(scratch.allocator());
    var invalid = plan;
    invalid.before.sql_persistence = .{ .kind = .unlogged, .owner_node_id = 1, .owner_store_id = 1, .generation_instance = @splat(8), .data_generation = 1 };
    invalid.after.sql_persistence = invalid.before.sql_persistence;
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, invalid.prepare(a));
    invalid = plan;
    invalid.after.description = "unrelated mutation";
    try std.testing.expectError(error.InvalidGenerationPublication, invalid.prepare(a));
    invalid = plan;
    invalid.table_guard.owner.schema_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, invalid.prepare(a));
    var owner = plan.owners[0];
    owner.catalog_digest[0] ^= 1;
    invalid = plan;
    invalid.owners = &.{owner};
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, invalid.prepare(a));
    owner = plan.owners[0];
    owner.range.end_key = "m";
    invalid.owners = &.{owner};
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, invalid.prepare(a));
    owner = plan.owners[0];
    owner.namespace.range_id += 1;
    invalid.owners = &.{owner};
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, invalid.prepare(a));
    invalid = plan;
    invalid.owners = &.{};
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, invalid.prepare(a));
}

test "relational index publication binds complete disjoint multiowner cuts and rejects duplicate groups" {
    const a = std.testing.allocator;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    var plan = try testPlan(scratch.allocator());
    var owners = [_]Owner{ plan.owners[0], plan.owners[0] };
    owners[0].range.end_key = "m";
    owners[1].range.start_key = "m";
    owners[1].range.group_id = 302;
    owners[1].range.range_id = 302;
    owners[1].range.doc_identity_shard_id = 302;
    owners[1].range.doc_identity_range_id = 302;
    owners[1].namespace = .{ .table_id = 101, .shard_id = 302, .range_id = 302 };
    plan.owners = &owners;
    var prepared = try plan.prepare(a);
    defer prepared.deinit();
    try std.testing.expectEqual(@as(u16, 2), prepared.head.owner_count);
    try std.testing.expectEqual(@as(u16, 1), prepared.owners[1].owner.ordinal);
    owners[1].range.group_id = owners[0].range.group_id;
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, plan.prepare(a));
    owners[1].range.group_id = 302;
    owners[1].range.start_key = "n";
    try std.testing.expectError(error.InvalidIndexPublicationCandidate, plan.prepare(a));
}
