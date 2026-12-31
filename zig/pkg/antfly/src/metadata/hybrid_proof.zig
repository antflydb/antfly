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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const keys = @import("antfly_local_sources").storage_db_root_signing_identity;
const enrollment = @import("store_root_enrollment.zig");
const Digest = [32]u8;
pub const detached = @import("detached_proof.zig");
pub const Binding = struct { key_id: Digest, evidence: Digest };
/// A policy groups proofs that share a signing grant and therefore must
/// activate together. Enrollment comes from the catalog, never the wire.
pub const Policy = enum {
    native_restore,
    managed_file,
    initial_fk_retirement,
    sql_binding,
    index_publication,
    fk_generation,
    native_initial_child,
    logical_collection,
    schema_validation,
    logical_capture,
    native_reporter,

    pub fn version(comptime self: Policy) u16 {
        const protocol = @import("topology_protocol.zig");
        return switch (self) {
            .native_restore => protocol.native_restore_mldsa87_version,
            .managed_file => protocol.managed_file_installation_pq_version,
            .initial_fk_retirement => protocol.initial_fk_retirement_pq_version,
            .sql_binding => protocol.sql_binding_pq_version,
            .index_publication => protocol.index_ack_pq_version,
            .fk_generation => protocol.fk_generation_pq_version,
            .native_initial_child => protocol.native_initial_child_version,
            .logical_collection => protocol.logical_collection_pq_version,
            .schema_validation => protocol.schema_validation_pq_version,
            .logical_capture => protocol.logical_capture_pq_version,
            .native_reporter => protocol.native_reporter_pq_version,
        };
    }

    /// Root enrollment advances every supported policy at or below the
    /// selected decoder. Derive the probes from the registry so an intermediate
    /// decoder cannot be skipped when the fleet is upgrading.
    pub const enrollment_versions = versions: {
        const policies = std.meta.tags(Policy);
        var versions: [policies.len]u16 = undefined;
        for (policies, 0..) |policy, i| versions[i] = policy.version();
        stable_sort.sort(u16, &versions, {}, std.sort.desc(u16));
        var count: usize = 0;
        for (versions) |version_number| {
            if (count != 0 and versions[count - 1] == version_number) continue;
            versions[count] = version_number;
            count += 1;
        }
        break :versions versions[0..count].*;
    };

    pub fn active(comptime self: Policy, activated: u16) bool {
        return activated >= self.version();
    }

    /// A live issuer has a single admission policy. Neither a pre-activation
    /// decoder nor an unprepared reporter can produce a signing decision.
    pub fn negotiate(comptime self: Policy, activated: u16, reporter_ready: bool) !Live {
        if (!self.active(activated) or !reporter_ready) return error.TableTopologyProtocolUpgradeRequired;
        return .{ .decoder = activated };
    }

    pub const Live = struct {
        decoder: u16,

        pub fn requiredVerifier(_: Live, public: ?*const keys.PqPublicKey) !*const keys.PqPublicKey {
            return public orelse error.StoreRootEnrollmentChanged;
        }
    };
};

/// Only these owner policies support a pre-activation observation.
/// Callers must first establish the committed observation or replay cut.
/// This interface cannot issue a live admission.
pub const ReleasedProof = enum {
    acknowledged_fk_retirement,
    index_publication,

    pub fn verifierForReplay(comptime self: ReleasedProof, activated: u16, public: ?*const keys.PqPublicKey) !?*const keys.PqPublicKey {
        switch (self) {
            .acknowledged_fk_retirement => {
                if (!Policy.initial_fk_retirement.active(activated)) return null;
                return public;
            },
            .index_publication => {
                if (!Policy.index_publication.active(activated)) return null;
                return public orelse error.StoreRootEnrollmentChanged;
            },
        }
    }
};

/// A group floor advances on accepted evidence, independently of store
/// enrollment. Live admission, standby projection and snapshot recovery must
/// agree on the durable key, marker bytes and minimum decoder.
pub const GroupFloor = enum {
    replication_bootstrap,
    replication_receipts,
    initial_child,
    signed_manifest,

    pub fn version(self: GroupFloor) u16 {
        const protocol = @import("topology_protocol.zig");
        return switch (self) {
            .replication_receipts => protocol.replication_receipts_mldsa87_version,
            .replication_bootstrap => protocol.replication_bootstrap_mldsa87_version,
            .initial_child => protocol.initial_child_mldsa87_version,
            .signed_manifest => protocol.native_restore_manifest_required_version,
        };
    }

    const Descriptor = struct {
        key: *const fn ([]u8, u64) anyerror![]const u8,
        marker: []const u8,
        version: u16,
    };

    const prefix = "metadata:";
    const group_end = prefix.len + 16;

    fn suffix(comptime self: GroupFloor) []const u8 {
        return switch (self) {
            .replication_receipts => ":replication-receipts-mldsa87",
            .replication_bootstrap => ":replication-bootstrap-mldsa87",
            .initial_child => ":initial-child-mldsa87",
            .signed_manifest => ":native-restore-manifest-required",
        };
    }

    pub fn descriptor(comptime self: GroupFloor) Descriptor {
        return .{
            .key = struct {
                fn format(buf: []u8, group: u64) ![]const u8 {
                    return std.fmt.bufPrint(buf, prefix ++ "{x:0>16}" ++ self.suffix(), .{group});
                }
            }.format,
            .marker = switch (self) {
                .replication_bootstrap, .replication_receipts, .initial_child => "mldsa87",
                .signed_manifest => "v1",
            },
            .version = self.version(),
        };
    }

    pub const Address = struct { floor: GroupFloor, group: u64 };

    /// Only parse the group for recognized floor keys. Most captured rows
    /// belong to other projections and require no decoding or allocation.
    pub fn address(key: []const u8) ?Address {
        if (key.len <= group_end or !std.mem.startsWith(u8, key, prefix)) return null;
        inline for (comptime std.meta.tags(GroupFloor).*) |floor| {
            if (std.mem.eql(u8, key[group_end..], floor.suffix())) {
                var group: u64 = 0;
                for (key[prefix.len..group_end]) |c| {
                    const digit = switch (c) {
                        '0'...'9' => c - '0',
                        'a'...'f' => c - 'a' + 10,
                        else => return null,
                    };
                    group = (group << 4) | digit;
                }
                return .{ .floor = floor, .group = group };
            }
        }
        return null;
    }

    pub const all = blk: {
        const floors = std.meta.tags(GroupFloor);
        var entries: [floors.len]Descriptor = undefined;
        for (floors, &entries) |floor, *entry| entry.* = floor.descriptor();
        break :blk entries;
    };
};

/// Check the complete immutable key before exposing borrowed catalog bytes.
/// All callers must consume or copy the result before the next reader access.
pub fn enrolledKey(id: Digest, raw: ?[]const u8) !*const keys.PqPublicKey {
    const bytes = raw orelse return error.StoreRootEnrollmentChanged;
    if (bytes.len != @sizeOf(keys.PqPublicKey)) return error.StoreRootEnrollmentChanged;
    const public = bytes[0..@sizeOf(keys.PqPublicKey)];
    if (!std.crypto.timing_safe.eql(Digest, id, keys.pqKeyId(public))) return error.StoreRootEnrollmentChanged;
    return public;
}

pub const Family = enum {
    index_owner_ack,
    index_target_claim,
    index_source_closure,
    index_source_consumption,
    index_source_batch,
    index_physical_audit,

    fn codec(comptime self: Family) detached.Family {
        return @field(detached.Family, @tagName(self));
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
            .index_owner_ack, .index_target_claim, .index_source_closure, .index_source_consumption, .index_source_batch, .index_physical_audit => @import("relational_index/root_attestation.zig").Proof.hybrid_policy.?.version(),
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
    hash.update(comptime family.codec().context() ++ "\x00");
    hash.update(&legacy);
    hash.update(&key_id);
    hash.update(&evidence);
    return hash.finalResult();
}

fn sign(comptime family: Family, pq: *const keys.PqIdentity, legacy: Digest, evidence: Digest) !Encoded {
    var raw: Raw = undefined;
    const digest = message(family, legacy, pq.key_id, evidence);
    raw[public_end..signature_end].* = family.codec().signWithVerifier(pq, &digest, raw[0..public_end]) catch |err| switch (err) {
        error.InvalidRootSigningIdentity => return error.InvalidHybridProof,
        else => return err,
    };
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
    family.codec().verifyRaw(public, &msg, raw[public_end..signature_end]) catch return error.InvalidHybridProof;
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

/// Resolve only the original root, even when the store has a newer reporter.
/// Return a value copy before another lookup can invalidate the borrowed row.
/// Only formats explicitly predating enrollment may handle NotFound as legacy.
/// Identity.decodeRecord owns the same size bound for every proof reader,
/// snapshot installation and standby replay.
pub fn lookupEnrollment(a: std.mem.Allocator, reader: anytype, group: u64, claim: enrollment.Identity) !enrollment.Identity {
    var buf: [256]u8 = undefined;
    const raw = try reader.get(try enrollment.key(&buf, group, claim.store_id, claim.root_incarnation));
    return claim.confirmedIdentity(a, raw);
}

pub fn retainedEnrollment(a: std.mem.Allocator, reader: anytype, group: u64, claim: enrollment.Identity) !enrollment.Identity {
    return lookupEnrollment(a, reader, group, claim) catch |err| switch (err) {
        error.NotFound, error.StoreRootEnrollmentChanged => return error.InvalidCatalogRecord,
        else => return err,
    };
}

/// A retained reader normally needs the exact countersigning key. The
/// original enrollment, never the current reporter, identifies that key.
fn retainedVerifier(reader: anytype, group: u64, identity: enrollment.Identity) !*const keys.PqPublicKey {
    return lookupVerifier(reader, group, identity) catch |err| switch (err) {
        error.NotFound, error.StoreRootEnrollmentChanged => return error.InvalidCatalogRecord,
        else => return err,
    };
}

/// Borrowed until the reader's next operation. New proof families cannot
/// request a classical verifier or infer one from a missing enrollment.
pub fn retainedRootVerifier(a: std.mem.Allocator, reader: anytype, group: u64, claim: enrollment.Identity) !*const keys.PqPublicKey {
    const confirmed = try retainedEnrollment(a, reader, group, claim);
    return retainedVerifier(reader, group, confirmed);
}

/// Released record layouts that predate countersignatures. Each adapter
/// reads presence from the corresponding record after its canonical proof
/// and lineage checks. A missing key for a signed record is always an error.
pub const ReleasedRecord = struct {
    /// The complete owner scan may reuse a value copy of the enrollment
    /// inside its pinned transaction. Never cache a borrowed verifier.
    pub fn indexOwnerVerifier(reader: anytype, group: u64, confirmed: enrollment.Identity, signed: *const @import("relational_index/publication.zig").SignedReceipt) !?*const keys.PqPublicKey {
        if (!confirmed.matchesClaim(signed.proof.identity)) return error.InvalidCatalogRecord;
        if (signed.mldsa87 == null) return null;
        return try retainedVerifier(reader, group, confirmed);
    }

    pub fn indexDeliveryVerifier(a: std.mem.Allocator, reader: anytype, group: u64, claim: enrollment.Identity, encoded: ?[]const u8) !?*const keys.PqPublicKey {
        const confirmed = try retainedEnrollment(a, reader, group, claim);
        if (encoded == null) return null;
        return try retainedVerifier(reader, group, confirmed);
    }

    pub fn schemaVerifier(a: std.mem.Allocator, reader: anytype, group: u64, receipt: anytype) !?*const keys.PqPublicKey {
        const confirmed = try retainedEnrollment(a, reader, group, receipt.proof.identity);
        if (receipt.schema_validation_mldsa87 == null) return null;
        return try retainedVerifier(reader, group, confirmed);
    }

    pub fn managedFileVerifier(a: std.mem.Allocator, reader: anytype, group: u64, entry: *const @import("managed_table_file.zig").Entry) !?*const keys.PqPublicKey {
        const confirmed = try retainedEnrollment(a, reader, group, entry.plan.identity);
        if (!entry.hasHybridInstallation() and !entry.hasHybridRotationProofs()) return null;
        return try retainedVerifier(reader, group, confirmed);
    }
};

/// Require the exact verifier of an already confirmed physical identity.
/// Callers own their activation floor and map missing rows to format errors.
/// The returned bytes are borrowed until the reader's next operation.
pub fn lookupVerifier(reader: anytype, group: u64, identity: enrollment.Identity) !*const keys.PqPublicKey {
    const id = identity.pq_key_id orelse return error.StoreRootEnrollmentChanged;
    var buf: [256]u8 = undefined;
    const raw = try reader.get(try enrollment.pqKey(&buf, group, identity.store_id, identity.root_incarnation));
    return enrolledKey(id, raw);
}

test "relational index publication and other enrolled proof policies preserve durable floors across upgrades" {
    const public: keys.PqPublicKey = @splat(42);
    const id = keys.pqKeyId(&public);
    const key = try enrolledKey(id, &public);
    try std.testing.expectError(error.StoreRootEnrollmentChanged, enrolledKey(id, null));
    try std.testing.expectError(error.StoreRootEnrollmentChanged, enrolledKey(id, public[1..]));
    try std.testing.expectError(error.StoreRootEnrollmentChanged, enrolledKey(@splat(0), &public));
    inline for (comptime std.meta.tags(Policy).*) |policy| {
        const activated = policy.version();
        try std.testing.expect(activated >= @import("topology_protocol.zig").pq_store_root_version);
        try std.testing.expect(activated <= @import("topology_protocol.zig").current_version);
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, policy.negotiate(activated - 1, true));
        try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, policy.negotiate(activated, false));
        const pinned = try policy.negotiate(activated, true);
        try std.testing.expectEqual(activated, pinned.decoder);
        try std.testing.expect(try pinned.requiredVerifier(key) == key);
        try std.testing.expectError(error.StoreRootEnrollmentChanged, pinned.requiredVerifier(null));
    }
    const index = Policy.index_publication.version();
    const retirement = Policy.initial_fk_retirement.version();
    try std.testing.expect(try ReleasedProof.index_publication.verifierForReplay(index - 1, key) == null);
    try std.testing.expectError(error.StoreRootEnrollmentChanged, ReleasedProof.index_publication.verifierForReplay(index, null));
    try std.testing.expect(try ReleasedProof.index_publication.verifierForReplay(index, key) == key);
    try std.testing.expect(try ReleasedProof.acknowledged_fk_retirement.verifierForReplay(retirement - 1, key) == null);
    try std.testing.expect(try ReleasedProof.acknowledged_fk_retirement.verifierForReplay(retirement, null) == null);
    try std.testing.expect(try ReleasedProof.acknowledged_fk_retirement.verifierForReplay(retirement, key) == key);
}

test "relational index publication hybrid proof families share framing and reject cross-domain signatures" {
    const public = (try keys.MLDSA87.KeyPair.generateDeterministic(@splat(88))).public_key.toBytes();
    const pq: keys.PqIdentity = .{ .seed = @splat(88), .root_incarnation = 7, .key_id = keys.pqKeyId(&public) };
    const legacy: Digest = @splat(9);
    const evidence: Digest = @splat(4);
    const other: Digest = @splat(6);
    var wrong = pq;
    wrong.key_id[0] ^= 1;
    try std.testing.expectError(error.InvalidHybridProof, sign(.index_owner_ack, &wrong, legacy, evidence));
    inline for (comptime std.meta.tags(Family).*) |family| {
        // Pin the original transcript and ML-DSA contexts independently
        // of the shared registry. A coordinated writer/reader rename would
        // otherwise pass a round trip while invalidating retained proofs.
        const historical = switch (family) {
            .index_owner_ack => "antfly/index-build-owner-ack/mldsa87/v1",
            .index_target_claim => "antfly/index-claim-delivery/mldsa87/v1",
            .index_source_closure => "antfly/index-source-closure/mldsa87/v1",
            .index_source_consumption => "antfly/index-source-consumption/mldsa87/v1",
            .index_source_batch => "antfly/index-source-batch/mldsa87/v1",
            .index_physical_audit => "antfly/index-physical-audit/mldsa87/v1",
        };
        try std.testing.expectEqualStrings(historical, family.codec().context());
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
        try std.testing.expectEqual(Policy.index_publication.version(), family.version());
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
        for ([_][]const u8{ ".signWithContext(", ".verifyPq(", ".verifyWithContext(", "/mldsa87/" }) |primitive| {
            try std.testing.expect(std.mem.indexOf(u8, adapter, primitive) == null);
        }
    }
}

test "relational index publication hybrid proof recovery uses only the retained incarnation after promotion" {
    const Reader = struct {
        root_key: []const u8,
        verifier_key: []const u8,
        record: ?[]const u8,
        verifier: ?[]const u8,
        verifier_reads: usize = 0,

        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            if (std.mem.eql(u8, key, self.root_key)) return self.record orelse error.NotFound;
            if (!std.mem.eql(u8, key, self.verifier_key)) return error.NotFound;
            self.verifier_reads += 1;
            return self.verifier orelse error.NotFound;
        }
    };
    const a = std.testing.allocator;
    const public = (try keys.MLDSA87.KeyPair.generateDeterministic(@splat(58))).public_key.toBytes();
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(7));
    const identity: enrollment.Identity = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .node_id = 3,
        .store_id = 5,
        .root_incarnation = 7,
        .public_key = pair.public_key.toBytes(),
        .pq_key_id = keys.pqKeyId(&public),
    };
    const record = try std.json.Stringify.valueAlloc(a, identity, .{});
    defer a.free(record);
    var root_buf: [256]u8 = undefined;
    var verifier_buf: [256]u8 = undefined;
    var reader: Reader = .{
        .root_key = try enrollment.key(&root_buf, 1, 5, 7),
        .verifier_key = try enrollment.pqKey(&verifier_buf, 1, 5, 7),
        .record = record,
        .verifier = null,
    };
    const claim = identity.legacy();
    try std.testing.expect(try ReleasedRecord.indexDeliveryVerifier(a, &reader, 1, claim, null) == null);
    try std.testing.expectEqual(0, reader.verifier_reads);
    try std.testing.expectError(error.InvalidCatalogRecord, ReleasedRecord.indexDeliveryVerifier(a, &reader, 1, claim, ""));
    try std.testing.expectError(error.InvalidCatalogRecord, retainedRootVerifier(a, &reader, 1, claim));
    reader.verifier = &public;
    const signer: keys.PqIdentity = .{ .seed = @splat(58), .root_incarnation = 7, .key_id = identity.pq_key_id.? };
    const encoded = try sign(.index_owner_ack, &signer, @splat(3), @splat(4));
    const binding = try verify(.index_owner_ack, &encoded, @splat(3), @splat(4));
    try requireBinding(binding, try retainedRootVerifier(a, &reader, 1, claim));
    try requireVerifier(&encoded, try ReleasedRecord.indexDeliveryVerifier(a, &reader, 1, claim, &encoded));
    const Receipt = @import("relational_index/publication.zig").SignedReceipt;
    var owner: Receipt = undefined;
    owner.proof.identity = claim;
    owner.mldsa87 = null;
    try std.testing.expect(try ReleasedRecord.indexOwnerVerifier(&reader, 1, identity, &owner) == null);
    owner.proof.identity.root_incarnation += 1;
    try std.testing.expectError(error.InvalidCatalogRecord, ReleasedRecord.indexOwnerVerifier(&reader, 1, identity, &owner));
    owner.proof.identity = claim;
    owner.mldsa87 = binding;
    try requireBinding(binding, try ReleasedRecord.indexOwnerVerifier(&reader, 1, identity, &owner));
    const replacement = (try keys.MLDSA87.KeyPair.generateDeterministic(@splat(59))).public_key.toBytes();
    reader.verifier = &replacement;
    try std.testing.expectError(error.InvalidCatalogRecord, retainedRootVerifier(a, &reader, 1, claim));
    try std.testing.expectError(error.InvalidCatalogRecord, ReleasedRecord.indexOwnerVerifier(&reader, 1, identity, &owner));
    try std.testing.expectError(error.InvalidCatalogRecord, ReleasedRecord.indexDeliveryVerifier(a, &reader, 1, claim, &encoded));
    reader.verifier = &public;
    var successor = identity;
    successor.root_incarnation += 1;
    const newer = try std.json.Stringify.valueAlloc(a, successor, .{});
    defer a.free(newer);
    reader.record = newer;
    try std.testing.expectError(error.InvalidCatalogRecord, retainedRootVerifier(a, &reader, 1, claim));
    try std.testing.expectError(error.InvalidCatalogRecord, ReleasedRecord.indexDeliveryVerifier(a, &reader, 1, claim, null));
    reader.record = null;
    try std.testing.expectError(error.InvalidCatalogRecord, ReleasedRecord.indexDeliveryVerifier(a, &reader, 1, claim, null));

    // A snapshot can repeat the same invalid identity in both the claim
    // and its enrollment. Reject it before consulting the PQ key row.
    const reads = reader.verifier_reads;
    var invalid = identity;
    invalid.node_id = 0;
    const malformed = try std.json.Stringify.valueAlloc(a, invalid, .{});
    defer a.free(malformed);
    reader.record = malformed;
    try std.testing.expectError(error.InvalidCatalogRecord, retainedRootVerifier(a, &reader, 1, invalid.legacy()));
    try std.testing.expectError(error.InvalidCatalogRecord, ReleasedRecord.indexDeliveryVerifier(a, &reader, 1, invalid.legacy(), null));
    try std.testing.expectEqual(reads, reader.verifier_reads);
}
