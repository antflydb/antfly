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

//! Domain-separated root possession proofs shared by coordinated owners.
//! A signature alone grants no enrollment, ownership or publication permission.
const std = @import("std");
const enrollment = @import("store_root_enrollment.zig");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;

pub const Authority = union(enum) {
    raft: u64,
    native: [32]u8,
};

pub const RaftReporter = struct {
    node_id: u64,
    store_id: u64,

    pub fn validate(self: @This()) !void {
        if (self.node_id == 0 or self.store_id == 0) return error.InvalidGenerationPublication;
    }
};

/// Actual local Raft/catalog facts shared by index and schema control. This
/// is a snapshot, not a leadership lease or a metadata publication permission.
pub const RaftLocalScope = struct {
    group_id: u64,
    namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace,
    reporter: RaftReporter,
    reporter_incarnation: u64,
    replica_id: u64,
    replica_catalog_revision: u64,
    root_generation: u64,
    leader_term: u64,
    completed_index: u64,
    quepaxa_prefix: ?@import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.FrozenProof = null,
};

/// Evidence expected from a store report, independent of verification of
/// the signed checkpoint. QuePaxa carries the applied position in its
/// certified prefix. Its ordinary store report carries the voter roster.
pub const ReportRequirement = union(enum) {
    const tables = @import("table_manager.zig");

    raft: struct { term: u64, index: u64 },
    quepaxa: tables.VoterSetFingerprint,

    pub fn satisfiedBy(self: ReportRequirement, status: tables.GroupStatusReport) bool {
        return switch (self) {
            .raft => |minimum| minimum.term != 0 and minimum.index != 0 and
                status.raft_applied_index >= minimum.index and status.raft_term >= minimum.term,
            .quepaxa => |expected| status.local_voter and status.voter_set_known and
                std.mem.eql(u8, &status.voter_set_fingerprint, &expected),
        };
    }
};

/// The shared physical ownership facts. Logical job identity and protocol-
/// specific signature verification remain the accepting caller's obligation.
pub const OwnerScope = struct {
    group_id: u64,
    namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace,
    authority: @import("antfly_local_sources").storage_source_authority.Kind,

    pub fn validate(self: @This()) !void {
        if (self.group_id == 0 or self.namespace.table_id == 0 or
            self.namespace.shard_id == 0 or self.namespace.range_id == 0)
            return error.InvalidGenerationPublication;
    }
};

pub const QuePaxaPrefix = struct {
    incarnation: [32]u8,
    configuration: u64,
    index: u64,
    hash: [32]u8,

    pub fn covers(self: QuePaxaPrefix, position: @import("antfly_local_sources").storage_db_receipt_position.Position) bool {
        return position == .raft and position.raft.term <= self.configuration and position.raft.index <= self.index;
    }

    pub fn completed(self: QuePaxaPrefix) @import("antfly_local_sources").storage_read_consistency.ReadSafetyBarrier.FrozenProof {
        return .{
            .applied_index = self.index,
            .quepaxa = .{ .incarnation = self.incarnation, .configuration = self.configuration, .prefix = self.hash },
        };
    }

    pub const wire_size = 80;
    pub fn encode(self: QuePaxaPrefix) [wire_size]u8 {
        var bytes: [wire_size]u8 = undefined;
        @memcpy(bytes[0..32], &self.incarnation);
        std.mem.writeInt(u64, bytes[32..40], self.configuration, .little);
        std.mem.writeInt(u64, bytes[40..48], self.index, .little);
        @memcpy(bytes[48..80], &self.hash);
        return bytes;
    }
    pub fn decode(bytes: *const [wire_size]u8) QuePaxaPrefix {
        return .{
            .incarnation = bytes[0..32].*,
            .configuration = std.mem.readInt(u64, bytes[32..40], .little),
            .index = std.mem.readInt(u64, bytes[40..48], .little),
            .hash = bytes[48..80].*,
        };
    }
};

/// The strings are durable transcript bytes, including any trailing NUL.
/// A family selects both domains together so a caller cannot mix protocols.
pub const Family = enum {
    fk_generation,
    index_owner,
    logical_capture_abort_fence,
    logical_capture_capacity,
    logical_capture_observation,
    logical_capture_outbox,
    logical_capture_owner,
    logical_capture_terminal,
    logical_collection,
    managed_file,
    native_restore,
    schema_bootstrap,
    schema_native,
    schema_preparation,
    schema_raft,
    schema_snapshot_parent,
    source_apply,
    source_physical_ack,

    const Domains = struct {
        signature: []const u8,
        accepted: []const u8,
        group_floor: ?@import("hybrid_proof.zig").GroupFloor = null,
        policy: ?@import("hybrid_proof.zig").Policy,
    };

    fn domains(comptime self: Family) Domains {
        return switch (self) {
            .fk_generation => .{ .signature = "antfly/fk-generation-native-receipt/signature/v1", .accepted = "antfly/fk-generation-native-receipt/accepted/v1", .policy = .fk_generation },
            .index_owner => .{ .signature = "antfly/index-build-owner-receipt/v2", .accepted = "antfly/index-owner-accepted-root/v1", .policy = .index_publication },
            .logical_capture_abort_fence => .{ .signature = "antfly/logical-capture-abort-fence/signature/v1\x00", .accepted = "antfly/logical-capture-abort-fence/accepted/v1\x00", .policy = .logical_capture },
            .logical_capture_capacity => .{ .signature = "antfly/logical-capture-capacity/signature/v1\x00", .accepted = "antfly/logical-capture-capacity/accepted/v1\x00", .policy = .logical_capture },
            .logical_capture_observation => .{ .signature = "antfly/logical-capture-observation/signature/v1\x00", .accepted = "antfly/logical-capture-observation/accepted/v1\x00", .policy = .logical_capture },
            .logical_capture_outbox => .{ .signature = "antfly/logical-capture-outbox/signature/v1\x00", .accepted = "antfly/logical-capture-outbox/accepted/v1\x00", .policy = .logical_capture },
            .logical_capture_owner => .{ .signature = "antfly/logical-capture-owner/signature/v1\x00", .accepted = "antfly/logical-capture-owner/accepted/v1\x00", .policy = .logical_capture },
            .logical_capture_terminal => .{ .signature = "antfly/logical-capture-terminal/signature/v1\x00", .accepted = "antfly/logical-capture-terminal/accepted/v1\x00", .policy = .logical_capture },
            .logical_collection => .{ .signature = "antfly/logical-collection/signature/v1\x00", .accepted = "antfly/logical-collection/accepted/v1\x00", .policy = .logical_collection },
            .managed_file => .{ .signature = "antfly/managed-table/store-install/v1", .accepted = "antfly/managed-table/accepted-install/v1", .policy = .managed_file },
            .native_restore => .{ .signature = "antfly/native-restore-acceptance/signature/v1", .accepted = "antfly/native-restore-acceptance/accepted/v1", .policy = .native_restore },
            .schema_bootstrap => .{ .signature = "antfly/schema-validation-bootstrap-root/v1", .accepted = "antfly/schema-validation-bootstrap-accepted-root/v1", .policy = .schema_validation },
            .schema_native => .{ .signature = "antfly/schema-validation-native-observation/v1", .accepted = "antfly/schema-validation-native-accepted-root/v1", .policy = .schema_validation },
            .schema_preparation => .{ .signature = "antfly/schema-validation-preparation/v1", .accepted = "antfly/schema-validation-preparation-accepted-root/v1", .policy = .schema_validation },
            .schema_raft => .{ .signature = "antfly/schema-validation-raft-observation/v1", .accepted = "antfly/schema-validation-raft-accepted-root/v1", .policy = .schema_validation },
            .schema_snapshot_parent => .{ .signature = "antfly/schema-validation-snapshot-parent/v1", .accepted = "antfly/schema-validation-snapshot-parent-accepted-root/v1", .policy = .schema_validation },
            .source_apply => .{ .signature = "antfly/source-apply/signature/v1\x00", .accepted = "antfly/source-apply/accepted/v1\x00", .policy = null, .group_floor = .replication_receipts },
            .source_physical_ack => .{ .signature = "antfly/source-physical-ack/signature/v1\x00", .accepted = "antfly/source-physical-ack/accepted/v1\x00", .policy = null, .group_floor = .replication_receipts },
        };
    }
};

comptime {
    @setEvalBranchQuota(100000);
    const families = std.meta.tags(Family);
    var seen: [families.len * 2][]const u8 = undefined;
    var count: usize = 0;
    for (families) |family| {
        const pair = family.domains();
        if ((pair.policy == null) == (pair.group_floor == null))
            @compileError("store root proof must declare exactly one hybrid policy");
        for ([_][]const u8{ pair.signature, pair.accepted }) |domain| {
            if (domain.len == 0) @compileError("empty store root domain");
            for (seen[0..count]) |prior| {
                if (std.mem.eql(u8, prior, domain)) @compileError("duplicate store root domain: " ++ domain);
            }
            seen[count] = domain;
            count += 1;
        }
    }
}

pub fn ProofFor(comptime family: Family) type {
    const ordered_prefix = switch (family) {
        .index_owner, .logical_capture_abort_fence, .logical_capture_capacity, .logical_capture_observation, .logical_capture_outbox, .logical_capture_owner, .logical_capture_terminal, .logical_collection, .source_apply, .source_physical_ack => true,
        else => false,
    };
    const domains = comptime family.domains();
    return struct {
        const Proof = @This();
        pub const hybrid_policy = domains.policy;
        pub const group_floor = domains.group_floor;
        pub const supports_quepaxa_prefix = ordered_prefix;
        identity: enrollment.Identity,
        reporter_incarnation: u64,
        authority: Authority,
        native_pin: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.PhysicalPin = null,
        root_generation: u64,
        signature: [64]u8,
        quepaxa_prefix: ?QuePaxaPrefix = null,

        pub fn nativeJsonSkipField(self: Proof, comptime name: []const u8) bool {
            return (std.mem.eql(u8, name, "native_pin") and self.native_pin == null) or
                (std.mem.eql(u8, name, "quepaxa_prefix") and self.quepaxa_prefix == null);
        }
        pub fn jsonStringify(self: Proof, writer: anytype) !void {
            try writer.beginObject();
            inline for (@typeInfo(Proof).@"struct".field_names) |field| {
                if (comptime std.mem.eql(u8, field, "native_pin")) {
                    if (self.native_pin) |pin| {
                        try writer.objectField(field);
                        try writer.write(pin);
                    }
                } else if (comptime std.mem.eql(u8, field, "quepaxa_prefix")) {
                    if (self.quepaxa_prefix) |cut| {
                        try writer.objectField(field);
                        try writer.write(cut);
                    }
                } else {
                    try writer.objectField(field);
                    try writer.write(@field(self, field));
                }
            }
            try writer.endObject();
        }

        fn message(self: Proof, logical_digest: [32]u8) ![32]u8 {
            if (self.reporter_incarnation == 0 or self.root_generation == 0)
                return error.InvalidGenerationPublication;
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update(domains.signature);
            hash.update(&(try self.identity.digest()));
            hash.update(&logical_digest);
            var bytes: [8]u8 = undefined;
            for ([_]u64{ self.reporter_incarnation, self.root_generation }) |value| {
                std.mem.writeInt(u64, &bytes, value, .little);
                hash.update(&bytes);
            }
            switch (self.authority) {
                .raft => |replica_id| {
                    if (replica_id == 0) return error.InvalidGenerationPublication;
                    hash.update("raft");
                    std.mem.writeInt(u64, &bytes, replica_id, .little);
                    hash.update(&bytes);
                },
                .native => |binding_digest| {
                    if (std.mem.allEqual(u8, &binding_digest, 0)) return error.InvalidGenerationPublication;
                    hash.update("native");
                    hash.update(&binding_digest);
                },
            }
            if (self.native_pin) |pin| {
                if (self.authority != .native) return error.InvalidGenerationPublication;
                const actual = try @import("sql/relation_lifecycle/attestation.zig").nativeAuthorityDigest(self.identity, pin);
                if (!std.mem.eql(u8, &actual, &self.authority.native)) return error.InvalidGenerationPublication;
                hash.update("native-physical-pin/v1\x00");
                hash.update(&try pin.encode());
            }
            if (self.quepaxa_prefix) |cut| {
                if (!ordered_prefix or self.authority != .raft or cut.configuration == 0 or cut.index == 0 or
                    !std.mem.eql(u8, &cut.incarnation, &self.identity.metadata_incarnation) or
                    std.mem.allEqual(u8, &cut.hash, 0)) return error.InvalidGenerationPublication;
                hash.update("quepaxa-completed-prefix/v1\x00");
                hash.update(&cut.encode());
            }
            var digest: [32]u8 = undefined;
            hash.final(&digest);
            return digest;
        }

        pub fn sign(self: Proof, root: signing.State, logical_digest: [32]u8) !Proof {
            if (root.root_incarnation != self.identity.root_incarnation or
                !std.mem.eql(u8, &root.public_key, &self.identity.public_key)) return error.InvalidGenerationPublication;
            var result = self;
            result.signature = try root.sign(&(try self.message(logical_digest)));
            return result;
        }

        pub fn verify(self: Proof, logical_digest: [32]u8) !void {
            signing.verify(self.identity.public_key, &(try self.message(logical_digest)), self.signature) catch
                return error.InvalidGenerationPublication;
        }

        /// Commit the physical signer/root as well as the logical receipt. This
        /// deliberately differs for re-attestation by another current reporter.
        pub fn commitment(self: Proof, logical_digest: [32]u8) ![32]u8 {
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update(domains.accepted);
            hash.update(&(try self.message(logical_digest)));
            hash.update(&self.signature);
            var result: [32]u8 = undefined;
            hash.final(&result);
            return result;
        }
    };
}

/// Immutable facts returned by a permission read, not enrollment or a lease.
/// Metadata must independently revalidate the registration at receipt apply.
pub const NativeView = struct {
    identity: enrollment.Identity,
    reporter_incarnation: u64,
    binding_digest: [32]u8,
    native_pin: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.PhysicalPin = null,

    /// Set only for publication ACKs. Other proof families use their own policy.
    ack_pq_key_id: ?[32]u8 = null,

    pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
        return (std.mem.eql(u8, name, "native_pin") and self.native_pin == null) or
            (std.mem.eql(u8, name, "ack_pq_key_id") and self.ack_pq_key_id == null);
    }
    pub fn jsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
        try enrollment.writeFields(self, writer);
    }

    /// The verifier resolves this view independently at apply. The owner,
    /// signed pin and binding must all name the same current physical image.
    pub fn requireCurrentOwner(self: NativeView, owner: OwnerScope, proof: anytype) !void {
        if (owner.authority != .native or proof.authority != .native or
            !std.meta.eql(self.identity, proof.identity) or self.reporter_incarnation != proof.reporter_incarnation or
            !std.mem.eql(u8, &self.binding_digest, &proof.authority.native)) return error.IndexOwnerReceiptChanged;
        if (self.native_pin) |pin| {
            if (pin.table_id != owner.namespace.table_id or pin.shard_id != owner.namespace.shard_id or pin.range_id != owner.namespace.range_id or
                !pin.eql(proof.native_pin orelse return error.IndexOwnerReceiptChanged)) return error.IndexOwnerReceiptChanged;
        } else if (proof.native_pin != null) return error.IndexOwnerReceiptChanged;
    }

    pub fn validate(self: @This(), metadata_incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation) !void {
        self.identity.validate() catch return error.InvalidCatalogRecord;
        if (self.reporter_incarnation == 0 or !std.mem.eql(u8, &metadata_incarnation, &self.identity.metadata_incarnation))
            return error.InvalidCatalogRecord;
        if (self.native_pin) |pin| {
            const actual = try @import("sql/relation_lifecycle/attestation.zig").nativeAuthorityDigest(self.identity, pin);
            if (!std.mem.eql(u8, &actual, &self.binding_digest)) return error.InvalidCatalogRecord;
            return;
        }
        const binding: @import("standalone_native_owner.zig").Binding = .{
            .metadata_incarnation = self.identity.metadata_incarnation,
            .node_id = self.identity.node_id,
            .store_id = self.identity.store_id,
            .root_incarnation = self.identity.root_incarnation,
        };
        if (!std.mem.eql(u8, &try binding.digest(), &self.binding_digest)) return error.InvalidCatalogRecord;
    }
};

test "store root attestation preserves exact index protocol bytes for native and Raft roots" {
    const index = ProofFor(.index_owner);
    const seed: [32]u8 = @splat(7);
    const pair = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: signing.State = .{ .root_incarnation = 9, .seed = seed, .public_key = pair.public_key.toBytes() };
    const identity: enrollment.Identity = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .node_id = 2,
        .store_id = 3,
        .root_incarnation = root.root_incarnation,
        .public_key = root.public_key,
    };
    const logical: [32]u8 = @splat(11);
    for ([_]Authority{ .{ .native = @splat(13) }, .{ .raft = 17 } }) |authority| {
        const template: index = .{ .identity = identity, .reporter_incarnation = 5, .authority = authority, .root_generation = 6, .signature = undefined };
        const signed = try template.sign(root, logical);
        try signed.verify(logical);
        // Independent legacy preimage, including original field order,
        // integer endianness and authority tags. No re-encoded JSON is used.
        var legacy = std.crypto.hash.Blake3.init(.{});
        legacy.update("antfly/index-build-owner-receipt/v2");
        legacy.update(&try identity.digest());
        legacy.update(&logical);
        var numbers: [16]u8 = undefined;
        std.mem.writeInt(u64, numbers[0..8], 5, .little);
        std.mem.writeInt(u64, numbers[8..16], 6, .little);
        legacy.update(&numbers);
        switch (authority) {
            .native => |binding| {
                legacy.update("native");
                legacy.update(&binding);
            },
            .raft => |replica| {
                legacy.update("raft");
                std.mem.writeInt(u64, numbers[0..8], replica, .little);
                legacy.update(numbers[0..8]);
            },
        }
        var message: [32]u8 = undefined;
        legacy.final(&message);
        try std.testing.expectEqualSlices(u8, &try root.sign(&message), &signed.signature);
        var accepted = std.crypto.hash.Blake3.init(.{});
        accepted.update("antfly/index-owner-accepted-root/v1");
        accepted.update(&message);
        accepted.update(&signed.signature);
        var commitment: [32]u8 = undefined;
        accepted.final(&commitment);
        try std.testing.expectEqualSlices(u8, &commitment, &try signed.commitment(logical));
    }
}

test "store root attestation separates every signature and acceptance transcript" {
    const seed: [32]u8 = @splat(7);
    const key = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed);
    const root: signing.State = .{ .root_incarnation = 9, .seed = seed, .public_key = key.public_key.toBytes() };
    const identity: enrollment.Identity = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .node_id = 2,
        .store_id = 3,
        .root_incarnation = root.root_incarnation,
        .public_key = root.public_key,
    };
    const logical: [32]u8 = @splat(11);
    const families = comptime std.meta.tags(Family).*;
    var signatures: [families.len][64]u8 = undefined;
    var commitments: [families.len][32]u8 = undefined;
    inline for (families, 0..) |family, i| {
        const template: ProofFor(family) = .{ .identity = identity, .reporter_incarnation = 5, .authority = .{ .raft = 17 }, .root_generation = 6, .signature = undefined };
        const signed = try template.sign(root, logical);
        try signed.verify(logical);
        signatures[i] = signed.signature;
        commitments[i] = try signed.commitment(logical);
        if (i != 0) {
            var other = signed;
            other.signature = signatures[i - 1];
            try std.testing.expectError(error.InvalidGenerationPublication, other.verify(logical));
        }
        for (commitments[0..i]) |prior| try std.testing.expect(!std.mem.eql(u8, &prior, &commitments[i]));
    }
}

test "publication report checks roster for a certified prefix and applied progress for a Raft proof" {
    const tables = @import("table_manager.zig");
    const fingerprint = tables.voterSetFingerprint(&.{ 1, 2, 3 }, null);
    const raft = ReportRequirement{ .raft = .{ .term = 4, .index = 19 } };
    const quepaxa = ReportRequirement{ .quepaxa = fingerprint };
    var status: tables.GroupStatusReport = .{ .group_id = 3, .local_voter = true, .voter_set_known = true, .voter_set_fingerprint = fingerprint };
    try std.testing.expect(quepaxa.satisfiedBy(status));
    try std.testing.expect(!raft.satisfiedBy(status));
    status.local_voter = false;
    try std.testing.expect(!quepaxa.satisfiedBy(status));
    status.local_voter = true;
    status.voter_set_known = false;
    try std.testing.expect(!quepaxa.satisfiedBy(status));
    status.voter_set_known = true;
    status.voter_set_fingerprint = tables.voterSetFingerprint(&.{ 1, 2, 4 }, null);
    status.raft_term = 4;
    status.raft_applied_index = 18;
    try std.testing.expect(!raft.satisfiedBy(status));
    status.raft_applied_index += 1;
    try std.testing.expect(raft.satisfiedBy(status));
    try std.testing.expect(!quepaxa.satisfiedBy(status));
    status.raft_term = 3;
    try std.testing.expect(!raft.satisfiedBy(status));
}
