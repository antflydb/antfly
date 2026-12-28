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

//! Root-bound signature for an exact, durably unlinked initial-FK replica.
//! This envelope alone is not an ACK: metadata must authenticate the caller,
//! read the current StoreRecord and canceled work in one Raft transaction,
//! compare the registered root/key/reporter, then verify this signature.
const std = @import("std");
const contract = @import("fk_initial_retirement_contract.zig");
const root_signing_identity = @import("antfly_local_sources").storage_db_root_signing_identity;

const domain = "antfly/initial-fk-retirement-ack/v1\x00";
const pq_context = detached.Family.fk_ack.context();
const detached = @import("hybrid_proof.zig").detached;
pub const PqPublicKey = root_signing_identity.PqPublicKey;
const EncodedPqSignature = detached.EncodedSignature;
pub const message_len = domain.len + contract.receipt_encoded_len;

fn message(receipt: contract.Receipt) ![message_len]u8 {
    const encoded = try receipt.encode();
    var bytes: [message_len]u8 = undefined;
    @memcpy(bytes[0..domain.len], domain);
    @memcpy(bytes[domain.len..], &encoded);
    return bytes;
}

pub const SignedReceipt = struct {
    receipt: contract.Receipt,
    signature: [64]u8,
    mldsa87: ?EncodedPqSignature = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "mldsa87") and self.mldsa87 == null;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try @import("store_root_enrollment.zig").writeFields(self, writer);
    }

    pub fn sign(root: root_signing_identity.State, receipt: contract.Receipt) !@This() {
        if (!@import("builtin").is_test) @compileError("Classical retirement receipts are historical fixtures only");
        return signRoot(root, receipt);
    }

    fn signRoot(root: root_signing_identity.State, receipt: contract.Receipt) !@This() {
        try receipt.validate();
        if (root.root_incarnation != receipt.ticket.replica.store_root_incarnation)
            return error.InitialFkRetirementRootChanged;
        const bytes = try message(receipt);
        return .{ .receipt = receipt, .signature = try root.sign(&bytes) };
    }

    fn pqMessage(self: *const @This(), public_key: [32]u8, pq_key_id: [32]u8) ![48]u8 {
        var hash = std.crypto.hash.sha2.Sha384.init(.{});
        hash.update(pq_context ++ "\x00");
        hash.update(&public_key);
        hash.update(&pq_key_id);
        hash.update(&try message(self.receipt));
        hash.update(&self.signature);
        return hash.finalResult();
    }

    pub fn signHybrid(root: root_signing_identity.State, pq: *const root_signing_identity.PqIdentity, receipt: contract.Receipt) !@This() {
        if (pq.root_incarnation != root.root_incarnation) return error.InitialFkRetirementRootChanged;
        var result = try signRoot(root, receipt);
        result.mldsa87 = try detached.Family.fk_ack.sign(pq, &try result.pqMessage(root.public_key, pq.key_id));
        return result;
    }

    fn verifyRoot(self: *const @This(), registered_public_key: [32]u8) !void {
        try self.receipt.validate();
        const bytes = try message(self.receipt);
        root_signing_identity.verify(registered_public_key, &bytes, self.signature) catch
            return error.InvalidInitialFkRetirementSignature;
    }

    /// Only for matching work already acknowledged in both durable indexes.
    pub fn verifyRetainedClassical(self: *const @This(), registered_public_key: [32]u8) !void {
        if (self.mldsa87 != null) return error.InvalidInitialFkRetirementSignature;
        try self.verifyRoot(registered_public_key);
    }

    pub fn verifyEnrolled(self: *const @This(), registered_public_key: [32]u8, public: *const PqPublicKey) !void {
        try self.verifyRoot(registered_public_key);
        const evidence = detached.Family.fk_ack.require(public, &self.mldsa87) catch return error.InvalidInitialFkRetirementSignature;
        evidence.verify(&try self.pqMessage(registered_public_key, evidence.keyId())) catch return error.InvalidInitialFkRetirementSignature;
    }
};

test "initial FK retirement ACK signature binds ticket, reporter, and physical root" {
    const Ed25519 = std.crypto.sign.Ed25519;
    const seed: [32]u8 = @splat(7);
    const key_pair = try Ed25519.KeyPair.generateDeterministic(seed);
    const root: root_signing_identity.State = .{
        .root_incarnation = 19,
        .seed = seed,
        .public_key = key_pair.public_key.toBytes(),
    };
    const ticket: contract.Ticket = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .cancel_revision = 29,
        .replica = .{
            .plan_id = @splat(1),
            .plan_digest = @splat(2),
            .child_table_id = 3,
            .group_id = 5,
            .range_id = 7,
            .node_id = 11,
            .store_id = 13,
            .store_incarnation = 17,
            .store_root_incarnation = 19,
            .replica_id = 23,
            .root_generation = 27,
            .canceled = true,
        },
    };
    const intent: contract.Intent = .{ .ticket = ticket, .phase = .unlinked };
    const receipt = try contract.Receipt.fromUnlinkedIntent(intent, 31);
    var signed = try SignedReceipt.sign(root, receipt);
    try signed.verifyRetainedClassical(root.public_key);
    const enrolled = (try root_signing_identity.MLDSA87.KeyPair.generateDeterministic(@splat(21))).public_key.toBytes();
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, signed.verifyEnrolled(root.public_key, &enrolled));
    var wrong_root = root;
    wrong_root.root_incarnation += 1;
    try std.testing.expectError(error.InitialFkRetirementRootChanged, SignedReceipt.sign(wrong_root, receipt));
    signed.receipt.reporter_incarnation += 1;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, signed.verifyRetainedClassical(root.public_key));
    signed.receipt = receipt;
    signed.signature[0] ^= 1;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, signed.verifyRetainedClassical(root.public_key));
    const other_key = try Ed25519.KeyPair.generateDeterministic(@splat(9));
    const original = try SignedReceipt.sign(root, receipt);
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, original.verifyRetainedClassical(other_key.public_key.toBytes()));
}

test "initial FK retirement ACK signature verifies frozen v0.3.12 receipt only for retained work" {
    const Fixture = struct {
        enrollment: @import("store_root_enrollment.zig").Request,
        ack: SignedReceipt,
    };
    const a = std.testing.allocator;
    const encoded = std.mem.trimEnd(u8, @embedFile("testdata/v0.3.12/fk.json"), "\n");
    const parsed = try std.json.parseFromSlice(Fixture, a, encoded, .{});
    defer parsed.deinit();
    const record = parsed.value;
    try record.enrollment.validate();
    const identity = record.enrollment.identity;
    const ticket = record.ack.receipt.ticket;
    try std.testing.expectEqualDeep(identity.metadata_incarnation, ticket.metadata_incarnation);
    try std.testing.expectEqual(identity.node_id, ticket.replica.node_id);
    try std.testing.expectEqual(identity.store_id, ticket.replica.store_id);
    try std.testing.expectEqual(identity.root_incarnation, ticket.replica.store_root_incarnation);
    try record.ack.verifyRetainedClassical(identity.public_key);
    const serialized = try std.json.Stringify.valueAlloc(a, record, .{});
    defer a.free(serialized);
    try std.testing.expectEqualStrings(encoded, serialized);
    const enrolled = (try root_signing_identity.MLDSA87.KeyPair.generateDeterministic(@splat(21))).public_key.toBytes();
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, record.ack.verifyEnrolled(identity.public_key, &enrolled));
    var changed = record.ack;
    changed.receipt.reporter_incarnation += 1;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, changed.verifyRetainedClassical(identity.public_key));
}
