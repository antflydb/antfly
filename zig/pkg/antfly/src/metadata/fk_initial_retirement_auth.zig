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
pub const message_len = domain.len + contract.receipt_encoded_len;

fn message(receipt: contract.Receipt) ![message_len]u8 {
    const encoded = try receipt.encode();
    var bytes: [message_len]u8 = undefined;
    @memcpy(bytes[0..domain.len], domain);
    @memcpy(bytes[domain.len..], &encoded);
    return bytes;
}

const enrollment = @import("store_root_enrollment.zig");
const MLDSA87 = root_signing_identity.MLDSA87;
pub const PqPublicKey = [MLDSA87.PublicKey.encoded_length]u8;
pub const HexSignature = [MLDSA87.Signature.encoded_length * 2]u8;
const ack_context = "antfly/initial-fk-retirement-ack/v2/ml-dsa-87";

pub fn signPq(root: root_signing_identity.PqIdentity, bytes: []const u8, comptime context: []const u8, out: *HexSignature) ![]const u8 {
    var pair = try MLDSA87.KeyPair.generateDeterministic(root.seed);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
    if (!std.meta.eql(root.key_id, root_signing_identity.pqKeyId(&pair.public_key.toBytes()))) return error.InvalidInitialFkRetirementSignature;
    out.* = std.fmt.bytesToHex((try pair.signWithContext(bytes, null, context)).toBytes(), .lower);
    return out;
}

pub fn verifyPq(encoded: ?[]const u8, pinned: ?*const PqPublicKey, bytes: []const u8, comptime context: []const u8) !void {
    const public = pinned orelse {
        if (encoded != null) return error.InvalidInitialFkRetirementSignature;
        return;
    };
    const raw = enrollment.decodeHex(MLDSA87.Signature.encoded_length, encoded orelse return error.InvalidInitialFkRetirementSignature) catch return error.InvalidInitialFkRetirementSignature;
    const signature = MLDSA87.Signature.fromBytes(raw) catch return error.InvalidInitialFkRetirementSignature;
    const key = MLDSA87.PublicKey.fromBytes(public.*) catch return error.InvalidInitialFkRetirementSignature;
    signature.verifyWithContext(bytes, key, context) catch return error.InvalidInitialFkRetirementSignature;
}

pub const SignedReceipt = struct {
    receipt: contract.Receipt,
    signature: [64]u8,
    mldsa87: ?[]const u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "mldsa87") and self.mldsa87 == null;
    }

    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try enrollment.writeFields(self, writer);
    }

    pub fn addPqSignature(self: *@This(), root: root_signing_identity.PqIdentity, out: *HexSignature) !void {
        if (root.root_incarnation != self.receipt.ticket.replica.store_root_incarnation) return error.InitialFkRetirementRootChanged;
        self.mldsa87 = try signPq(root, &(try message(self.receipt)), ack_context, out);
    }

    pub fn verifyPqSignature(self: @This(), pinned: ?*const PqPublicKey) !void {
        try verifyPq(self.mldsa87, pinned, &(try message(self.receipt)), ack_context);
    }

    pub fn sign(root: root_signing_identity.State, receipt: contract.Receipt) !@This() {
        try receipt.validate();
        if (root.root_incarnation != receipt.ticket.replica.store_root_incarnation)
            return error.InitialFkRetirementRootChanged;
        const bytes = try message(receipt);
        return .{ .receipt = receipt, .signature = try root.sign(&bytes) };
    }

    pub fn verify(self: @This(), registered_public_key: [32]u8) !void {
        try self.receipt.validate();
        const bytes = try message(self.receipt);
        root_signing_identity.verify(registered_public_key, &bytes, self.signature) catch
            return error.InvalidInitialFkRetirementSignature;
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
    try signed.verify(root.public_key);
    const public = (try MLDSA87.KeyPair.generateDeterministic(@splat(13))).public_key.toBytes();
    const pq: root_signing_identity.PqIdentity = .{ .seed = @splat(13), .root_incarnation = root.root_incarnation, .key_id = root_signing_identity.pqKeyId(&public) };
    var hybrid = signed;
    var sig: HexSignature = undefined;
    try hybrid.addPqSignature(pq, &sig);
    try hybrid.verifyPqSignature(&public);
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, signed.verifyPqSignature(&public));
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, hybrid.verifyPqSignature(null));
    const wrong_public = (try MLDSA87.KeyPair.generateDeterministic(@splat(14))).public_key.toBytes();
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, hybrid.verifyPqSignature(&wrong_public));
    hybrid.receipt.reporter_incarnation += 1;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, hybrid.verifyPqSignature(&public));
    var wrong_root = root;
    wrong_root.root_incarnation += 1;
    try std.testing.expectError(error.InitialFkRetirementRootChanged, SignedReceipt.sign(wrong_root, receipt));
    signed.receipt.reporter_incarnation += 1;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, signed.verify(root.public_key));
    signed.receipt = receipt;
    signed.signature[0] ^= 1;
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, signed.verify(root.public_key));
    const other_key = try Ed25519.KeyPair.generateDeterministic(@splat(9));
    const original = try SignedReceipt.sign(root, receipt);
    try std.testing.expectError(error.InvalidInitialFkRetirementSignature, original.verify(other_key.public_key.toBytes()));
}
