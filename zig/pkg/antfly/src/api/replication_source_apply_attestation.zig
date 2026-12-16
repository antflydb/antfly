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

//! Receiving-root proof for actual Source PREPARE/applied rows. Native Source
//! acceptance independently rejoins current/historical enrollment, real P/member
//! and target/image custody; a presented signature is never its own authority.
const std = @import("std");
const local = @import("antfly_local_sources");
const apply = local.api_replication_source_apply;
const root = @import("../metadata/store_root_attestation.zig");
const signing = local.storage_db_root_signing_identity;
const A = std.mem.Allocator;
const Context = local.api_operation.RequestContext;
pub const route_suffix = "/replication-apply-receipt";
pub const max_request_bytes = 32 * 1024;
pub const Request = union(enum) {
    stage: Stage,
    acknowledged: apply.AckCompletion,
    hybrid_stage: Stage,
    hybrid_acknowledged: apply.AckCompletion,

    const Stage = struct { permit: apply.Permit, stage: apply.ApplyReceipt.Stage };

    pub fn hybrid(self: Request) bool {
        return self == .hybrid_stage or self == .hybrid_acknowledged;
    }

    pub fn classical(self: Request) Request {
        return self.withHybrid(false);
    }

    pub fn withHybrid(self: Request, enabled: bool) Request {
        return switch (self) {
            .stage, .hybrid_stage => |payload| if (enabled) .{ .hybrid_stage = payload } else .{ .stage = payload },
            .acknowledged, .hybrid_acknowledged => |payload| if (enabled) .{ .hybrid_acknowledged = payload } else .{ .acknowledged = payload },
        };
    }

    pub fn permit(self: Request) apply.Permit {
        return switch (self) {
            .stage, .hybrid_stage => |stage| stage.permit,
            .acknowledged, .hybrid_acknowledged => |completion| completion.permit,
        };
    }

    pub fn validate(self: Request) !void {
        switch (self) {
            .stage, .hybrid_stage => |stage| try stage.permit.validate(),
            .acknowledged, .hybrid_acknowledged => |completion| try completion.validate(),
        }
    }
};
pub const Observation = union(enum) {
    stage: Receipt,
    acknowledged: Acknowledged,

    pub fn requireRequest(self: Observation, request: Request) !void {
        const matches = switch (request) {
            .stage, .hybrid_stage => |query| self == .stage and self.stage.value.stage == query.stage and std.meta.eql(self.stage.value.permit, query.permit),
            .acknowledged, .hybrid_acknowledged => |query| self == .acknowledged and std.meta.eql(self.acknowledged.value.completion, query),
        };
        if (!matches) return error.ReplicationCutoverAuthorityLost;
        const encoded = switch (self) {
            inline else => |receipt| receipt.source_receipt_mldsa87,
        };
        if ((encoded != null) != request.hybrid()) return error.ReplicationCutoverAuthorityLost;
        if (encoded) |bytes| _ = try detached.decodeSignature(try signatureBytes(bytes));
    }
};
pub const Driver = struct {
    ptr: *anyopaque,
    observe: *const fn (*anyopaque, A, []const u8, Request, Context) anyerror!?Observation,
};

const detached = @import("../metadata/hybrid_proof.zig").detached;

fn signatureBytes(encoded: []const u8) !*const detached.EncodedSignature {
    if (encoded.len != @sizeOf(detached.EncodedSignature)) return error.Forbidden;
    return encoded[0..@sizeOf(detached.EncodedSignature)];
}

// Bind the existing signed commitment without changing the terminal roster
// digest. A retry after activation can re-attest the same durable grant.
fn commitment(receipt: anytype, a: A) ![32]u8 {
    const logical = if (@TypeOf(receipt) == Receipt) try receipt.value.digest(a) else receipt.value.marker_digest;
    return receipt.proof.commitment(logical);
}

fn countersignReceipt(receipt: anytype, a: A, pq: *const signing.PqIdentity) !void {
    try receipt.validate(a);
    if (pq.root_incarnation != receipt.proof.identity.root_incarnation or receipt.source_receipt_mldsa87 != null) return error.Forbidden;
    const encoded = try @TypeOf(receipt.*).family.sign(pq, &try commitment(receipt.*, a));
    receipt.source_receipt_mldsa87 = try a.dupe(u8, &encoded);
}

pub const Proof = root.ProofFor(.source_apply);
pub const Receipt = struct {
    value: apply.ApplyReceipt,
    proof: Proof,
    source_receipt_mldsa87: ?[]const u8 = null,

    const family: detached.Family = .source_apply;

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "source_receipt_mldsa87") and self.source_receipt_mldsa87 == null;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("../metadata/store_root_enrollment.zig").writeFields(self, writer);
    }

    pub fn countersign(self: *@This(), a: A, pq: *const signing.PqIdentity) !void {
        try countersignReceipt(self, a, pq);
    }

    pub fn verifyPq(self: @This(), a: A, public: *const signing.PqPublicKey) !void {
        const encoded = try signatureBytes(self.source_receipt_mldsa87 orelse return error.Forbidden);
        try family.bind(public, encoded).verify(&try commitment(self, a));
    }

    pub fn validate(self: @This(), a: A) !void {
        try self.value.validate();
        // Durable inbound ownership is permanent; SQL TEMP lifetime pins may
        // never masquerade as ordinary native Source target provenance.
        if (self.proof.native_pin != null or !std.mem.eql(u8, &self.proof.identity.metadata_incarnation, &self.value.permit.semantic.metadata_incarnation) or
            ((self.value.position == .native) != (self.proof.authority == .native))) return error.InvalidReplicationCutoverIntent;
        try self.proof.verify(try self.value.digest(a));
    }
    pub fn require(self: @This(), permit: apply.Permit, stage: @FieldType(apply.ApplyReceipt, "stage"), a: A) !void {
        try self.validate(a);
        try permit.validate();
        if (self.value.stage != stage or !std.meta.eql(self.value.permit, permit)) return error.ReplicationCutoverAuthorityLost;
    }
    pub fn sign(self: @This(), key: signing.State, a: A) !@This() {
        try self.value.validate();
        var result = self;
        result.source_receipt_mldsa87 = null;
        result.proof = try self.proof.sign(key, try self.value.digest(a));
        return result;
    }
    pub fn ownerScope(self: @This()) root.OwnerScope {
        return .{ .group_id = self.value.permit.owner_group_id, .namespace = self.value.permit.namespace, .authority = if (self.proof.authority == .native) .native else .raft };
    }
    pub fn digest(self: @This(), a: A) ![32]u8 {
        try self.validate(a);
        return self.proof.commitment(try self.value.digest(a));
    }
};

/// Derive every ACK completion from the complete ordered roster of verified
/// terminal receipts. The accepting metadata writer supplies enrollment
/// verification against its own catalog transaction.
pub fn terminalCompletions(
    a: A,
    receipts: []const Receipt,
    permits: []const apply.Permit,
    ids: []const []const u8,
    decision: apply.AckCompletion.Decision,
    version: u64,
    verifier: anytype,
) ![]const apply.AckCompletion {
    if (receipts.len == 0 or receipts.len > 64 or receipts.len != permits.len or receipts.len != ids.len or version == 0)
        return error.InvalidReplicationCutoverIntent;
    const roster_digest = try apply.participantIdsDigest(ids);
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/source-terminal-roster/v1\x00");
    const stage: apply.ApplyReceipt.Stage = if (decision == .committed) .applied else .aborted;
    for (receipts, permits, 0..) |receipt, permit, member| {
        if (permit.member != member or !permit.reference.eql(permits[0].reference) or
            !permit.decision_owner.eql(permits[0].decision_owner)) return error.ReplicationCutoverAuthorityLost;
        try receipt.require(permit, stage, a);
        try verifier.requireTerminalRoot(a, receipt);
        hash.update(&try receipt.proof.commitment(try receipt.value.digest(a)));
    }
    var terminal_digest: [32]u8 = undefined;
    hash.final(&terminal_digest);
    const result = try a.alloc(apply.AckCompletion, permits.len);
    for (permits, ids, result) |permit, id, *completion| {
        completion.* = .{
            .permit = permit,
            .participant_count = @intCast(permits.len),
            .participant_ids_digest = roster_digest,
            .participant_id_digest = apply.participantIdDigest(id),
            .decision = decision,
            .decision_version = version,
            .terminal_receipts_digest = terminal_digest,
        };
    }
    return result;
}

pub const AckProof = root.ProofFor(.source_physical_ack);

pub const Acknowledged = struct {
    value: local.storage_db_replication_source_apply_store.AckRecord,
    proof: AckProof,
    source_receipt_mldsa87: ?[]const u8 = null,

    const family: detached.Family = .source_physical_ack;

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "source_receipt_mldsa87") and self.source_receipt_mldsa87 == null;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("../metadata/store_root_enrollment.zig").writeFields(self, writer);
    }

    pub fn countersign(self: *@This(), a: A, pq: *const signing.PqIdentity) !void {
        try countersignReceipt(self, a, pq);
    }

    pub fn verifyPq(self: @This(), a: A, public: *const signing.PqPublicKey) !void {
        const encoded = try signatureBytes(self.source_receipt_mldsa87 orelse return error.Forbidden);
        try family.bind(public, encoded).verify(&try commitment(self, a));
    }

    pub fn sign(self: @This(), key: signing.State, a: A) !@This() {
        try self.value.validate(a);
        var signed = self;
        signed.source_receipt_mldsa87 = null;
        signed.proof = try self.proof.sign(key, self.value.marker_digest);
        try signed.validate(a);
        return signed;
    }

    pub fn validate(self: @This(), a: A) !void {
        try self.value.validate(a);
        if (self.proof.native_pin != null or ((self.value.position == .native) != (self.proof.authority == .native)) or
            !std.mem.eql(u8, &self.proof.identity.metadata_incarnation, &self.value.completion.permit.semantic.metadata_incarnation))
            return error.ReplicationCutoverAuthorityLost;
        try self.proof.verify(self.value.marker_digest);
    }

    pub fn ownerScope(self: @This()) root.OwnerScope {
        const permit = self.value.completion.permit;
        return .{ .group_id = permit.owner_group_id, .namespace = permit.namespace, .authority = if (self.proof.authority == .native) .native else .raft };
    }
};
