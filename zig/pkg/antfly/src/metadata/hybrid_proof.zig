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

//! Domain-separated ML-DSA-87 countersignatures for Ed25519 root proofs.
//! The inner format remains the caller's responsibility. Verify its canonical
//! digest and the enrolled root in the same transaction as the accepting write.
const std = @import("std");
const keys = @import("antfly_local_sources").storage_db_root_signing_identity;
const enrollment = @import("store_root_enrollment.zig");
const Digest = [32]u8;
pub const Binding = struct { key_id: Digest, evidence: Digest };
pub const Family = enum {
    index_owner_ack,
    index_target_claim,
    index_source_closure,
    index_source_consumption,
    index_source_batch,
    index_physical_audit,

    fn context(comptime self: Family) []const u8 {
        return switch (self) {
            .index_owner_ack => "antfly/index-build-owner-ack/mldsa87/v1",
            .index_target_claim => "antfly/index-claim-delivery/mldsa87/v1",
            .index_source_closure => "antfly/index-source-closure/mldsa87/v1",
            .index_source_consumption => "antfly/index-source-consumption/mldsa87/v1",
            .index_source_batch => "antfly/index-source-batch/mldsa87/v1",
            .index_physical_audit => "antfly/index-physical-audit/mldsa87/v1",
        };
    }

    pub fn property(comptime self: Family) []const u8 {
        return switch (self) {
            .index_owner_ack => "owner_mldsa87",
            .index_target_claim => "claim_mldsa87",
            .index_source_closure => "closure_mldsa87",
            .index_source_consumption => "consumption_mldsa87",
            .index_source_batch => "source_mldsa87",
            .index_physical_audit => "audit_mldsa87",
        };
    }

    /// Omit absent extension fields for historical JSON readers and canonical journals.
    pub fn skipAbsent(comptime self: Family, value: anytype, comptime field: []const u8) bool {
        return std.mem.eql(u8, field, self.property()) and @field(value, self.property()) == null;
    }

    pub fn jsonBytes(comptime self: Family) usize {
        return comptime encoded_len + (",\"" ++ self.property() ++ "\":\"\"").len;
    }

    pub fn version(comptime self: Family) u16 {
        return switch (self) {
            .index_owner_ack, .index_target_claim, .index_source_closure, .index_source_consumption, .index_source_batch, .index_physical_audit => @import("topology_protocol.zig").index_ack_pq_version,
        };
    }

    pub fn active(comptime self: Family, version_number: u16) bool {
        return version_number >= self.version();
    }
};

const b64 = std.base64.standard_no_pad;
const Raw = [@sizeOf(keys.PqPublicKey) + @sizeOf(keys.PqSignature) + 32]u8;
pub const encoded_len = @sizeOf(Encoded);
const Encoded = [b64.Encoder.calcSize(@sizeOf(Raw))]u8;
const public_end = @sizeOf(keys.PqPublicKey);
const signature_end = public_end + @sizeOf(keys.PqSignature);

pub fn message(comptime family: Family, legacy: Digest, key_id: Digest, evidence: Digest) [48]u8 {
    var hash = std.crypto.hash.sha2.Sha384.init(.{});
    hash.update(comptime family.context() ++ "\x00");
    hash.update(&legacy);
    hash.update(&key_id);
    hash.update(&evidence);
    return hash.finalResult();
}

fn sign(comptime family: Family, pq: *const keys.PqIdentity, legacy: Digest, evidence: Digest) !Encoded {
    var pair = try keys.MLDSA87.KeyPair.generateDeterministic(pq.seed);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
    var raw: Raw = undefined;
    raw[0..public_end].* = pair.public_key.toBytes();
    if (!std.mem.eql(u8, &keys.pqKeyId(raw[0..public_end]), &pq.key_id)) return error.InvalidHybridProof;
    raw[public_end..signature_end].* = (try pair.signWithContext(&message(family, legacy, pq.key_id, evidence), null, family.context())).toBytes();
    raw[signature_end..].* = evidence;
    var encoded: Encoded = undefined;
    _ = b64.Encoder.encode(&encoded, &raw);
    return encoded;
}

fn decode(encoded: *const Encoded) !Raw {
    var raw: Raw = undefined;
    b64.Decoder.decode(&raw, encoded) catch return error.InvalidHybridProof;
    return raw;
}

pub fn verify(comptime family: Family, encoded: []const u8, legacy: Digest, evidence: Digest) !Binding {
    if (encoded.len != @sizeOf(Encoded)) return error.InvalidHybridProof;
    const raw = try decode(encoded[0..@sizeOf(Encoded)]);
    const public = raw[0..public_end];
    const binding: Binding = .{ .key_id = keys.pqKeyId(public), .evidence = raw[signature_end..].* };
    if (!std.mem.eql(u8, &binding.evidence, &evidence)) return error.InvalidHybridProof;
    const msg = message(family, legacy, binding.key_id, binding.evidence);
    keys.verifyPq(public, &msg, family.context(), raw[public_end..signature_end]) catch return error.InvalidHybridProof;
    return binding;
}

pub fn signAlloc(comptime family: Family, a: std.mem.Allocator, pq: *const keys.PqIdentity, proof: anytype, logical: Digest, evidence: Digest) ![]const u8 {
    if (proof.identity.root_incarnation != pq.root_incarnation) return error.InvalidHybridProof;
    try proof.verify(logical);
    const encoded = try sign(family, pq, try proof.commitment(logical), evidence);
    return a.dupe(u8, &encoded);
}

pub fn verifyDelivery(comptime family: Family, proof: anytype, logical: Digest, encoded: ?[]const u8) !void {
    try proof.verify(logical);
    if (encoded) |bytes| _ = try verify(family, bytes, try proof.commitment(logical), logical);
}

/// Preserve classical commitments exactly. For deliveries the parent signs
/// the entire detached proof, so stripping a target also invalidates its closure.
pub fn deliveryCommitment(comptime family: Family, legacy: Digest, encoded: ?[]const u8) !Digest {
    const bytes = encoded orelse return legacy;
    if (bytes.len != encoded_len) return error.InvalidHybridProof;
    var state = std.crypto.hash.Blake3.init(.{});
    state.update(switch (family) {
        .index_target_claim => "antfly/index-claim-delivery/accepted/v1",
        .index_source_closure => "antfly/index-source-closure/accepted/v1",
        .index_source_batch => "antfly/index-source-batch/accepted/v1",
        .index_physical_audit => "antfly/index-physical-audit/accepted/v1",
        .index_source_consumption, .index_owner_ack => @compileError("this family does not form a detached commitment"),
    });
    state.update(&legacy);
    state.update(bytes);
    var result: Digest = undefined;
    state.final(&result);
    return result;
}

/// Compare a previously verified signature to current enrollment. A null
/// verifier means classical-only, never permission to trust a carried key.
pub fn requireVerifier(encoded: ?[]const u8, trusted: ?*const keys.PqPublicKey) !void {
    if ((encoded == null) != (trusted == null)) return error.InvalidHybridProof;
    const bytes = encoded orelse return;
    if (bytes.len != encoded_len) return error.InvalidHybridProof;
    const raw = try decode(bytes[0..encoded_len]);
    if (!std.mem.eql(u8, trusted.?, raw[0..public_end])) return error.InvalidHybridProof;
}

pub fn requireBinding(binding: ?Binding, trusted: ?*const keys.PqPublicKey) !void {
    if ((binding == null) != (trusted == null)) return error.InvalidHybridProof;
    if (binding) |present| if (!std.mem.eql(u8, &present.key_id, &keys.pqKeyId(trusted.?))) return error.InvalidHybridProof;
}

/// Historical classical records remain readable after enrollment. Once a
/// hybrid signature is present, the exact retained verifier is mandatory.
pub fn retainedVerifier(reader: anytype, group: u64, identity: enrollment.Identity, hybrid: bool) !?*const keys.PqPublicKey {
    if (!hybrid) return null;
    const id = identity.pq_key_id orelse return error.InvalidCatalogRecord;
    var buf: [256]u8 = undefined;
    const raw = reader.get(try enrollment.pqKey(&buf, group, identity.store_id, identity.root_incarnation)) catch |err| switch (err) {
        error.NotFound => return error.InvalidCatalogRecord,
        else => return err,
    };
    if (raw.len != @sizeOf(keys.PqPublicKey)) return error.InvalidCatalogRecord;
    const public = raw[0..@sizeOf(keys.PqPublicKey)];
    if (!std.mem.eql(u8, &id, &keys.pqKeyId(public))) return error.InvalidCatalogRecord;
    return public;
}

test "relational index publication hybrid proof families share framing and reject cross-domain signatures" {
    const public = (try keys.MLDSA87.KeyPair.generateDeterministic(@splat(88))).public_key.toBytes();
    const pq: keys.PqIdentity = .{ .seed = @splat(88), .root_incarnation = 7, .key_id = keys.pqKeyId(&public) };
    const legacy: Digest = @splat(9);
    const evidence: Digest = @splat(4);
    const other: Digest = @splat(6);
    inline for (comptime std.meta.tags(Family).*) |family| {
        const encoded = try sign(family, &pq, legacy, evidence);
        const binding = try verify(family, &encoded, legacy, evidence);
        try requireBinding(binding, &public);
        try requireVerifier(&encoded, &public);
        try std.testing.expectError(error.InvalidHybridProof, requireVerifier(null, &public));
        try std.testing.expectError(error.InvalidHybridProof, requireVerifier(&encoded, null));
        try std.testing.expectError(error.InvalidHybridProof, verify(family, &encoded, other, evidence));
        try std.testing.expectError(error.InvalidHybridProof, verify(family, &encoded, legacy, other));
        try std.testing.expectError(error.InvalidHybridProof, verify(family, encoded[1..], legacy, evidence));
        inline for (comptime std.meta.tags(Family).*) |other_family| {
            if (family != other_family) try std.testing.expectError(error.InvalidHybridProof, verify(other_family, &encoded, legacy, evidence));
        }
    }
}

test "relational index publication hybrid proof policy covers every family on the wire" {
    const wire = @import("schema_reader_wire.zig");
    const publication = @import("relational_index/publication.zig");
    const delivery = @import("relational_index/source_delivery.zig");
    inline for (comptime std.meta.tags(Family).*) |family| {
        const Record = switch (family) {
            .index_owner_ack => publication.Ack,
            .index_target_claim => publication.SignedClaimDelivery,
            .index_source_closure => delivery.Signed,
            .index_source_consumption => @import("relational_index/delivery_journal.zig").Consumed,
            .index_source_batch => publication.SignedSourceBatch,
            .index_physical_audit => publication.SignedAudit,
        };
        const property = comptime family.property();
        try std.testing.expect(@FieldType(Record, property) == ?[]const u8);
        try std.testing.expect(!family.active(family.version() - 1));
        try std.testing.expect(family.active(family.version()));
        const marked = comptime "{\"" ++ property ++ "\":null}";
        const decoder = if (family == .index_owner_ack) wire.indexOwnerAckDecoderVersion else wire.indexDeliveryDecoderVersion;
        try std.testing.expectEqual(family.version(), decoder(marked));
        try std.testing.expect(decoder("{}") < family.version());
    }
}

test "relational index publication adapters delegate cryptography to the shared proof codec" {
    const adapters = [_][]const u8{
        @embedFile("relational_index/publication.zig"),
        @embedFile("relational_index/source_delivery.zig"),
        @embedFile("relational_index/delivery_journal.zig"),
    };
    for (adapters) |adapter| {
        try std.testing.expect(std.mem.indexOf(u8, adapter, "@import(\"../hybrid_proof.zig\")") != null);
        for ([_][]const u8{ ".signWithContext(", ".verifyPq(", ".verifyWithContext(", "antfly/index-claim-delivery/mldsa87/", "antfly/index-build-owner-ack/mldsa87/", "antfly/index-source-closure/mldsa87/", "antfly/index-source-consumption/mldsa87/", "antfly/index-physical-audit/mldsa87/", "antfly/index-source-batch/mldsa87/" }) |primitive| {
            try std.testing.expect(std.mem.indexOf(u8, adapter, primitive) == null);
        }
    }
}
