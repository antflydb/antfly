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

//! Immutable initial replica selection for a pending managed range.
const std = @import("std");
const local = @import("antfly_local_sources");
const keys = local.common_config.primary_key_policy;
const signing = local.storage_db_root_signing_identity;
const enrollment = @import("store_root_enrollment.zig");
const birth = @import("managed_table_birth.zig");
const protocol = @import("topology_protocol.zig");
const A = std.mem.Allocator;

const proofs = @import("managed_attestation.zig");

pub const max_attestation_bytes = 10 * 1024;

pub const AttestationPort = struct {
    ptr: *anyopaque,
    attest_fn: *const fn (*anyopaque, A, Scope, local.api_operation.RequestContext) anyerror!Replica,
};

pub const max_bytes = 2 * 1024 * 1024;
const max_replicas = 255;
comptime {
    // Preserve the historical envelope and accommodate every voter.
    if (max_bytes < 256 * 1024 + max_replicas * (@sizeOf(proofs.EncodedSignature) + 256) or
        max_bytes + 16 > protocol.max_transition_command_bytes)
        @compileError("managed replica cohort exceeds the transition wire budget");
}

pub const AssemblyRequest = struct {
    range_group: u64,
    policy_id: [16]u8,
};

pub const CandidateQuery = struct {
    request: AssemblyRequest,
    after_store: ?u64 = null,
};

pub const Candidate = struct {
    identity: enrollment.Identity,
    reporter: u64,
    api_url: []const u8,
    verifier: ?signing.PqPublicKey = null,

    pub fn validUrl(url: []const u8) bool {
        if (url.len == 0 or url.len > birth.PointRoute.max_data_url_bytes) return false;
        const uri = std.Uri.parse(url) catch return false;
        return (std.ascii.eqlIgnoreCase(uri.scheme, "http") or std.ascii.eqlIgnoreCase(uri.scheme, "https")) and
            uri.host != null and uri.user == null and uri.password == null and uri.query == null and uri.fragment == null;
    }
};

pub const AssemblyPage = union(enum) {
    admitted: Cohort,
    candidates: struct {
        scope: Scope,
        replicas: u16,
        stores: []const Candidate,
        after_store: ?u64,
    },

    /// Bounds decoded candidates and scan work per metadata read.
    pub const store_page_size = 32;
    pub const max_encoded_bytes = max_bytes + 64 * 1024;
};

pub const Scope = struct {
    range: keys.SnapshotBinding,
    primary_policy: [16]u8,
    field_policy: [16]u8,
    definition_digest: [32]u8,
    transition_generation: u64,
    range_count: ?u32 = null,
    /// Each replica signs a scope containing this flag before it can install
    /// a file with the multi-path document policy decoder.
    multiple_document_fields: bool = false,
    multiple_relational_columns: bool = false,
    independent_field_roles: bool = false,
    /// Only returned to the individual store after its authenticated scope read.
    /// It must be removed before signing the shared scope or persisting it.
    attestation_pq_key_id: ?[32]u8 = null,

    pub fn requiredVersion(self: Scope) u16 {
        if (self.independent_field_roles) return protocol.managed_field_roles_version;
        if (self.multiple_relational_columns) return protocol.managed_relational_columns_version;
        if (self.multiple_document_fields) return protocol.managed_document_paths_version;
        return if (self.range_count == null) protocol.managed_replica_cohort_version else protocol.managed_cohort_row_bounds_version;
    }

    pub fn jsonStringify(self: Scope, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (@typeInfo(Scope).@"struct".field_names) |field| {
            if ((!std.mem.eql(u8, field, "range_count") or self.range_count != null) and
                (!std.mem.eql(u8, field, "multiple_document_fields") or self.multiple_document_fields) and
                (!std.mem.eql(u8, field, "multiple_relational_columns") or self.multiple_relational_columns) and
                (!std.mem.eql(u8, field, "independent_field_roles") or self.independent_field_roles) and
                (!std.mem.eql(u8, field, "attestation_pq_key_id") or self.attestation_pq_key_id != null))
            {
                try stream.objectField(field);
                try stream.write(@field(self, field));
            }
        }
        try stream.endObject();
    }

    pub fn fromAuthority(a: A, authority: birth.RangeAuthority) !Scope {
        return fromDefinitionDigest(authority, try authority.pending.definition.digest(a));
    }

    pub fn fromDefinitionDigest(authority: birth.RangeAuthority, definition_digest: [32]u8) !Scope {
        const pending = authority.pending;
        const placement = pending.placement orelse return error.StoreRootEnrollmentChanged;
        return .{
            .range = authority.binding(),
            .primary_policy = pending.primary_policy,
            .field_policy = pending.definition.policy.id,
            .definition_digest = definition_digest,
            .transition_generation = placement.transition_generation,
            .range_count = if (placement.ranges > 1) placement.ranges else null,
            .multiple_document_fields = pending.definition.policy.fields.len != 0 and pending.definition.relational_schema == null,
            .multiple_relational_columns = pending.definition.policy.fields.len != 0 and pending.definition.relational_schema != null,
            .independent_field_roles = pending.definition.policy.decrypt_roles.len != 0,
        };
    }

    fn digest(self: Scope) ![32]u8 {
        if (self.attestation_pq_key_id != null) return error.StoreRootEnrollmentChanged;
        if (std.mem.allEqual(u8, &self.primary_policy, 0) or std.mem.allEqual(u8, &self.field_policy, 0) or
            std.mem.allEqual(u8, &self.definition_digest, 0)) return error.StoreRootEnrollmentChanged;
        if (self.multiple_document_fields and self.multiple_relational_columns) return error.StoreRootEnrollmentChanged;
        if (self.independent_field_roles and !self.multiple_document_fields and !self.multiple_relational_columns) return error.StoreRootEnrollmentChanged;
        try self.range.validate();
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/managed-range-cohort/v1");
        hash.update(&self.range.metadata_incarnation);
        hash.update(&self.primary_policy);
        hash.update(&self.field_policy);
        hash.update(&self.definition_digest);
        const ns = self.range.namespace;
        const coordinates = [_]u64{ self.range.metadata_group_id, self.range.group_id, ns.table_id, ns.shard_id, ns.range_id, self.transition_generation };
        for (coordinates) |value| {
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, value, .big);
            hash.update(&encoded);
        }
        if (self.range_count) |count| {
            if (count < 2 or count > protocol.max_initial_ranges) return error.StoreRootEnrollmentChanged;
            var encoded: [4]u8 = undefined;
            std.mem.writeInt(u32, &encoded, count, .big);
            hash.update(&encoded);
        }
        if (self.multiple_document_fields) hash.update("antfly/managed-range-cohort/multiple-document-fields/v1");
        if (self.multiple_relational_columns) hash.update("antfly/managed-range-cohort/multiple-relational-columns/v1");
        if (self.independent_field_roles) hash.update("antfly/managed-range-cohort/independent-field-roles/v1");
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }
};

pub const Replica = struct {
    identity: enrollment.Identity,
    reporter_incarnation: u64,
    signature: [64]u8,
    mldsa87: ?proofs.EncodedSignature = null,
    // Persist the authenticated pin so offline activation replay can verify
    // each voter independently of subsequent changes in live registration.
    activation_key_id: ?[32]u8 = null,

    const context = "antfly/managed-table/initial-cohort/mldsa87/v1";

    pub fn nativeJsonSkipField(self: *const Replica, comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "mldsa87") and self.mldsa87 == null) or
            (std.mem.eql(u8, field, "activation_key_id") and self.activation_key_id == null);
    }

    pub fn jsonStringify(self: Replica, writer: anytype) @TypeOf(writer.*).Error!void {
        try enrollment.writeFields(self, writer);
    }

    fn pqMessage(self: *const Replica, scope: Scope, key_id: [32]u8) ![168]u8 {
        const message = try messageFor(try scope.digest(), scope.range.metadata_incarnation, self.identity, self.reporter_incarnation);
        return message ++ self.signature ++ key_id;
    }

    pub fn countersign(self: *Replica, scope: Scope, pq: *const signing.PqIdentity) !void {
        if (pq.root_incarnation != self.identity.root_incarnation) return error.StoreRootEnrollmentChanged;
        try self.verify(try scope.digest(), scope.range.metadata_incarnation);
        self.mldsa87 = proofs.encodeSignature(&try pq.sign(&try self.pqMessage(scope, pq.key_id), context));
        self.activation_key_id = pq.key_id;
    }

    /// Called after the classical proof has been validated. Fresh admission
    /// requires exactly the algorithm pinned by the live registration.
    pub fn verifyPq(self: *const Replica, scope: Scope, public: ?*const signing.PqPublicKey) !void {
        const verifier = public orelse {
            if (self.mldsa87 != null) return error.StoreRootEnrollmentChanged;
            return;
        };
        const encoded = &(self.mldsa87 orelse return error.StoreRootEnrollmentChanged);
        const id = self.activation_key_id orelse return error.StoreRootEnrollmentChanged;
        if (!std.crypto.timing_safe.eql([32]u8, id, signing.pqKeyId(verifier))) return error.StoreRootEnrollmentChanged;
        const message = try self.pqMessage(scope, id);
        proofs.verifySignature(encoded, verifier, &message, context) catch return error.StoreRootEnrollmentChanged;
    }

    /// Opening the local keyring precedes signing. Field-key installation is
    /// attested by the later file receipt with its own authority and file ID.
    pub fn attest(a: A, io: std.Io, registry: keys.Registry, root_path: []const u8, scope: Scope, identity: enrollment.Identity, reporter: u64) !Replica {
        var root = try signing.load(a, io, root_path);
        defer std.crypto.secureZero(u8, &root.seed);
        const path = try registry.keyringPath(a, io, .{ .bytes = scope.primary_policy });
        defer a.free(path);
        return sign(scope, identity, reporter, root);
    }

    pub fn requireCandidate(self: Replica, scope: Scope, candidate: Candidate) !void {
        if (!std.meta.eql(self.identity, candidate.identity) or self.reporter_incarnation != candidate.reporter)
            return error.StoreRootEnrollmentChanged;
        try self.verify(try scope.digest(), scope.range.metadata_incarnation);
        try self.verifyPq(scope, if (candidate.verifier) |*public| public else null);
    }

    fn verify(self: Replica, scoped: [32]u8, cluster: [32]u8) !void {
        if ((self.activation_key_id != null) != (self.mldsa87 != null)) return error.StoreRootEnrollmentChanged;
        const message = try messageFor(scoped, cluster, self.identity, self.reporter_incarnation);
        signing.verify(self.identity.public_key, &message, self.signature) catch return error.StoreRootEnrollmentChanged;
    }

    fn sign(scope: Scope, identity: enrollment.Identity, reporter: u64, root: signing.State) !Replica {
        if (root.root_incarnation != identity.root_incarnation or !std.mem.eql(u8, &root.public_key, &identity.public_key))
            return error.StoreRootEnrollmentChanged;
        const message = try messageFor(try scope.digest(), scope.range.metadata_incarnation, identity, reporter);
        return .{ .identity = identity, .reporter_incarnation = reporter, .signature = try root.sign(&message) };
    }

    fn messageFor(scope_digest: [32]u8, cluster: [32]u8, identity: enrollment.Identity, reporter: u64) ![72]u8 {
        if (reporter == 0 or !std.mem.eql(u8, &identity.metadata_incarnation, &cluster))
            return error.StoreRootEnrollmentChanged;
        var bytes: [72]u8 = undefined;
        bytes[0..32].* = scope_digest;
        bytes[32..64].* = try identity.digest();
        std.mem.writeInt(u64, bytes[64..72], reporter, .big);
        return bytes;
    }
};

pub const Cohort = struct {
    scope: Scope,
    /// Ordered by node ID. The position plus one is the Raft replica ID.
    replicas: []const Replica,

    pub fn hasHybridProofs(self: Cohort) bool {
        for (self.replicas) |*replica| if (replica.mldsa87 != null) return true;
        return false;
    }

    pub fn requiredVersion(self: Cohort) u16 {
        return if (self.hasHybridProofs()) protocol.managed_file_installation_pq_version else self.scope.requiredVersion();
    }

    pub fn validate(self: Cohort, a: A) !void {
        if (self.replicas.len == 0 or self.replicas.len > max_replicas) return error.StoreRootEnrollmentChanged;
        const scoped = try self.scope.digest();
        var stores: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer stores.deinit(a);
        var roots: std.AutoHashMapUnmanaged(u128, void) = .empty;
        defer roots.deinit(a);
        var verifiers: std.AutoHashMapUnmanaged([32]u8, void) = .empty;
        defer verifiers.deinit(a);
        try verifiers.ensureTotalCapacity(a, @intCast(self.replicas.len));
        try stores.ensureTotalCapacity(a, @intCast(self.replicas.len));
        try roots.ensureTotalCapacity(a, @intCast(self.replicas.len));
        var last: u64 = 0;
        for (self.replicas) |replica| {
            const identity = replica.identity;
            if (identity.node_id <= last or stores.getOrPutAssumeCapacity(identity.store_id).found_existing or
                roots.getOrPutAssumeCapacity(identity.root_incarnation).found_existing or
                verifiers.getOrPutAssumeCapacity(identity.public_key).found_existing) return error.StoreRootEnrollmentChanged;
            last = identity.node_id;
            try replica.verify(scoped, self.scope.range.metadata_incarnation);
        }
    }

    pub fn voterIds(self: Cohort, a: A) ![]u64 {
        const voters = try a.alloc(u64, self.replicas.len);
        for (self.replicas, voters) |replica, *voter| voter.* = replica.identity.node_id;
        return voters;
    }

    pub fn requireAuthority(self: Cohort, a: A, authority: birth.RangeAuthority) !void {
        return self.requireScope(try Scope.fromAuthority(a, authority), authority.pending.placement.?.replicas);
    }

    pub fn requireScope(self: Cohort, scope: Scope, replica_count: u16) !void {
        var expected = scope;
        if (self.scope.range_count == null) expected.range_count = null;
        if (self.replicas.len != replica_count or !std.meta.eql(expected, self.scope))
            return error.StoreRootEnrollmentChanged;
    }
};

/// The durable row is canonically encoded at admission. Bind any later
/// file reservation to the full signed membership, including its order.
pub fn durableDigest(bytes: []const u8) [32]u8 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/managed-durable-replica-cohort/v1");
    hash.update(bytes);
    var result: [32]u8 = undefined;
    hash.final(&result);
    return result;
}

pub const all_groups_prefix = "\x00\x00__metadata__:managed_replica_cohort:v1:";

pub fn prefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, all_groups_prefix ++ "{d}:", .{group});
}

pub fn key(buf: []u8, group: u64, data: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, all_groups_prefix ++ "{d}:{x:0>16}", .{ group, data });
}

pub fn checked(a: A, bytes: []const u8) !std.json.Parsed(Cohort) {
    if (bytes.len == 0 or bytes.len > max_bytes) return error.CatalogCommandTooLarge;
    const parsed = try std.json.parseFromSlice(Cohort, a, bytes, .{});
    errdefer parsed.deinit();
    try parsed.value.validate(a);
    return parsed;
}

test "managed table file initial cohort checks enrolled voter keys and preserves older memberships" {
    const a = std.testing.allocator;
    const seed: [32]u8 = @splat(3);
    const public = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
    const root: signing.State = .{ .root_incarnation = 7, .seed = seed, .public_key = public };
    const identity: enrollment.Identity = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .node_id = 3, .store_id = 5, .root_incarnation = 7, .public_key = public };
    const scope: Scope = .{
        .range = .{ .metadata_group_id = 1, .metadata_incarnation = identity.metadata_incarnation, .group_id = 401, .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 11 } },
        .primary_policy = @splat(2),
        .field_policy = @splat(3),
        .definition_digest = @splat(4),
        .transition_generation = 1,
    };
    const legacy = try Replica.sign(scope, identity, 9, root);
    const original = try std.json.Stringify.valueAlloc(a, Cohort{ .scope = scope, .replicas = &.{legacy} }, .{});
    defer a.free(original);
    try std.testing.expect(std.mem.indexOf(u8, original, "mldsa87") == null);
    try std.testing.expect(std.mem.indexOf(u8, original, "attestation_pq_key_id") == null);
    const parsed = try checked(a, original);
    defer parsed.deinit();
    try std.testing.expectEqual(scope.requiredVersion(), parsed.value.requiredVersion());
    const pq_seed: [32]u8 = @splat(38);
    const verifier = (try signing.MLDSA87.KeyPair.generateDeterministic(pq_seed)).public_key.toBytes();
    const pq: signing.PqIdentity = .{ .root_incarnation = 7, .seed = pq_seed, .key_id = signing.pqKeyId(&verifier) };
    var candidate: Candidate = .{ .identity = identity, .reporter = 9, .api_url = "https://store.invalid", .verifier = verifier };
    try std.testing.expectError(error.StoreRootEnrollmentChanged, legacy.requireCandidate(scope, candidate));
    var hybrid = legacy;
    try hybrid.countersign(scope, &pq);
    try hybrid.requireCandidate(scope, candidate);
    const wire = try std.json.Stringify.valueAlloc(a, Cohort{ .scope = scope, .replicas = &.{hybrid} }, .{});
    defer a.free(wire);
    try std.testing.expect(wire.len <= max_attestation_bytes);
    const admitted = try checked(a, wire);
    defer admitted.deinit();
    try std.testing.expectEqual(protocol.managed_file_installation_pq_version, admitted.value.requiredVersion());
    try admitted.value.replicas[0].verifyPq(scope, &verifier);
    candidate.verifier = (try signing.MLDSA87.KeyPair.generateDeterministic(@splat(39))).public_key.toBytes();
    try std.testing.expectError(error.StoreRootEnrollmentChanged, hybrid.requireCandidate(scope, candidate));
    hybrid.mldsa87.?[0] ^= 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, hybrid.verifyPq(scope, &verifier));
    const repeated = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(repeated);
    try std.testing.expectEqualSlices(u8, &durableDigest(original), &durableDigest(repeated));
}
