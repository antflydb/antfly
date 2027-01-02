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
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const keys = local.common_config.primary_key_policy;
const signing = local.storage_db_root_signing_identity;
const enrollment = @import("store_root_enrollment.zig");
const birth = @import("managed_table_birth.zig");
const protocol = @import("topology_protocol.zig");
const A = std.mem.Allocator;

const proofs = @import("hybrid_proof.zig").detached;

/// A report can select a starting endpoint or a checkpoint candidate.
/// It never proves admission, a committed write, or a safe read.
pub const LeaderObservation = struct {
    term: u64 = 0,
    leader: ?u64 = null,
    conflicting_leaders: bool = false,

    pub fn observe(self: *LeaderObservation, term: u64, leader: ?u64) void {
        if (term == 0 or term < self.term) return;
        if (term > self.term) self.* = .{ .term = term };
        const node = leader orelse return;
        if (self.leader) |prior| self.conflicting_leaders = self.conflicting_leaders or node != prior;
        self.leader = node;
    }

    pub fn observeReport(
        self: *LeaderObservation,
        node: u64,
        voters: usize,
        roster: @import("table_manager.zig").VoterSetFingerprint,
        status: @import("table_manager.zig").GroupStatusReport,
    ) void {
        const matches = status.local_leader and status.local_voter and status.voter_set_known and
            status.voter_count == voters and std.meta.eql(roster, status.voter_set_fingerprint) and
            !status.joint_consensus and !status.transition_pending and status.raft_applied_index != 0;
        // Even a follower or an incomplete higher-term report supersedes
        // all lower-term claims to leadership.
        self.observe(status.raft_term, if (matches) node else null);
    }

    pub fn preferredVoter(self: LeaderObservation, voters: []const u64) ?u8 {
        if (self.conflicting_leaders) return null;
        const index = std.mem.indexOfScalar(u64, voters, self.leader orelse return null) orelse return null;
        return std.math.cast(u8, index);
    }

    pub fn requireLeader(self: LeaderObservation) !u64 {
        if (self.conflicting_leaders) return error.CheckpointActivationChanged;
        return self.leader orelse error.ReadUnavailable;
    }
};

pub const max_attestation_bytes = 10 * 1024;

pub const AttestationPort = local.runtime_callback_abi.RequestPort(Scope, local.api_operation.RequestContext, Replica);

pub const max_bytes = 2 * 1024 * 1024;
pub const max_replicas = 255;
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
    verifier: signing.PqPublicKey,

    pub fn conflicts(self: *const Candidate, selected: []const Replica) bool {
        const pin = signing.pqKeyId(&self.verifier);
        for (selected) |*replica| {
            const id = replica.identity;
            if (id.node_id == self.identity.node_id or id.store_id == self.identity.store_id or
                id.root_incarnation == self.identity.root_incarnation or
                std.mem.eql(u8, &id.public_key, &self.identity.public_key) or
                std.mem.eql(u8, &replica.activation_key_id, &pin)) return true;
        }
        return false;
    }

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
        return @max(@import("hybrid_proof.zig").Policy.managed_file.version(), self.layoutVersion());
    }

    fn layoutVersion(self: Scope) u16 {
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
    mldsa87: proofs.EncodedSignature,
    // Offline activation replay uses this voter pin even after a registration change.
    activation_key_id: [32]u8,

    // The root claim can omit its PQ ID. If present it must name the
    // same verifier as the mandatory activation pin in both rosters.
    fn requireActivationPin(identity: enrollment.Identity, pin: [32]u8) !void {
        if (std.mem.allEqual(u8, &pin, 0)) return error.StoreRootEnrollmentChanged;
        if (identity.pq_key_id) |expected| {
            if (!std.meta.eql(expected, pin)) return error.StoreRootEnrollmentChanged;
        }
    }

    fn pqMessage(self: *const Replica, scope: Scope, key_id: [32]u8) ![168]u8 {
        const message = try messageFor(try scope.digest(), scope.range.metadata_incarnation, self.identity, self.reporter_incarnation);
        return message ++ self.signature ++ key_id;
    }

    /// Check the verifier selected by live admission or historical enrollment.
    pub fn verifyPq(self: *const Replica, scope: Scope, public: *const signing.PqPublicKey) !void {
        try requireActivationPin(self.identity, self.activation_key_id);
        const evidence = proofs.Family.cohort.bind(public, &self.mldsa87);
        const id = self.activation_key_id;
        if (!std.crypto.timing_safe.eql([32]u8, id, evidence.keyId())) return error.StoreRootEnrollmentChanged;
        evidence.verify(&try self.pqMessage(scope, id)) catch return error.StoreRootEnrollmentChanged;
    }

    /// Opening the local keyring precedes signing. Field-key installation is
    /// attested by the later file receipt with its own authority and file ID.
    pub fn attest(a: A, io: std.Io, registry: keys.Registry, root_path: []const u8, scope: Scope, identity: enrollment.Identity, reporter: u64, pq: *const signing.PqIdentity) !Replica {
        var root = try signing.load(a, io, root_path);
        defer std.crypto.secureZero(u8, &root.seed);
        const path = try registry.keyringPath(a, io, .{ .bytes = scope.primary_policy });
        defer a.free(path);
        return sign(scope, identity, reporter, root, pq);
    }

    pub fn requireCandidate(self: Replica, scope: Scope, candidate: Candidate) !void {
        if (!std.meta.eql(self.identity, candidate.identity) or self.reporter_incarnation != candidate.reporter)
            return error.StoreRootEnrollmentChanged;
        try self.verify(try scope.digest(), scope.range.metadata_incarnation);
        try self.verifyPq(scope, &candidate.verifier);
    }

    fn verify(self: Replica, scoped: [32]u8, cluster: [32]u8) !void {
        try requireActivationPin(self.identity, self.activation_key_id);
        const message = try messageFor(scoped, cluster, self.identity, self.reporter_incarnation);
        signing.verify(self.identity.public_key, &message, self.signature) catch return error.StoreRootEnrollmentChanged;
    }

    fn sign(scope: Scope, identity: enrollment.Identity, reporter: u64, root: signing.State, pq: *const signing.PqIdentity) !Replica {
        if (pq.root_incarnation != identity.root_incarnation) return error.StoreRootEnrollmentChanged;
        try requireActivationPin(identity, pq.key_id);
        if (root.root_incarnation != identity.root_incarnation or !std.mem.eql(u8, &root.public_key, &identity.public_key))
            return error.StoreRootEnrollmentChanged;
        const message = try messageFor(try scope.digest(), scope.range.metadata_incarnation, identity, reporter);
        var result: Replica = .{
            .identity = identity,
            .reporter_incarnation = reporter,
            .signature = try root.sign(&message),
            .activation_key_id = pq.key_id,
            .mldsa87 = undefined,
        };
        result.mldsa87 = try proofs.Family.cohort.sign(pq, &try result.pqMessage(scope, pq.key_id));
        return result;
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

    pub fn requiredVersion(self: Cohort) u16 {
        return self.scope.requiredVersion();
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
        var pins: std.AutoHashMapUnmanaged([32]u8, void) = .empty;
        defer pins.deinit(a);
        try pins.ensureTotalCapacity(a, @intCast(self.replicas.len));
        try verifiers.ensureTotalCapacity(a, @intCast(self.replicas.len));
        try stores.ensureTotalCapacity(a, @intCast(self.replicas.len));
        try roots.ensureTotalCapacity(a, @intCast(self.replicas.len));
        var last: u64 = 0;
        for (self.replicas) |*replica| {
            if (pins.getOrPutAssumeCapacity(replica.activation_key_id).found_existing) return error.StoreRootEnrollmentChanged;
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
        if (self.replicas.len != replica_count or !std.meta.eql(scope, self.scope))
            return error.StoreRootEnrollmentChanged;
    }
};

/// Stream the canonical row when the caller cannot retain its private bytes.
pub fn durableHasher() std.crypto.hash.Blake3 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly/managed-durable-replica-cohort/v1");
    return hash;
}

/// The durable row is canonically encoded at admission. Bind any later
/// file reservation to the full signed membership, including its order.
pub fn durableDigest(bytes: []const u8) [32]u8 {
    var hash = durableHasher();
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
    const parsed = try record_reader.parseFromSlice(Cohort, a, bytes, .{});
    errdefer parsed.deinit();
    try parsed.value.validate(a);
    return parsed;
}

test "managed table file initial cohort checks enrolled voter keys and requires every activation pin" {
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
    const pq_seed: [32]u8 = @splat(38);
    const verifier = (try signing.MLDSA87.KeyPair.generateDeterministic(pq_seed)).public_key.toBytes();
    const pq: signing.PqIdentity = .{ .root_incarnation = 7, .seed = pq_seed, .key_id = signing.pqKeyId(&verifier) };
    var candidate: Candidate = .{ .identity = identity, .reporter = 9, .api_url = "https://store.invalid", .verifier = verifier };
    var hybrid = try Replica.sign(scope, identity, 9, root, &pq);
    const incomplete = try std.json.Stringify.valueAlloc(a, .{ .identity = identity, .reporter_incarnation = 9, .signature = hybrid.signature }, .{});
    defer a.free(incomplete);
    try std.testing.expectError(error.MissingField, std.json.parseFromSlice(Replica, a, incomplete, .{}));
    var other_identity = identity;
    other_identity.node_id += 1;
    other_identity.store_id += 1;
    other_identity.root_incarnation += 1;
    const other_seed: [32]u8 = @splat(6);
    other_identity.public_key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(other_seed)).public_key.toBytes();
    const other_root: signing.State = .{ .root_incarnation = other_identity.root_incarnation, .seed = other_seed, .public_key = other_identity.public_key };
    try std.testing.expectError(error.StoreRootEnrollmentChanged, Replica.sign(scope, other_identity, 9, other_root, &pq));
    var reused = pq;
    reused.root_incarnation = other_identity.root_incarnation;
    const other = try Replica.sign(scope, other_identity, 9, other_root, &reused);
    var alternate = candidate;
    alternate.identity = other_identity;
    try std.testing.expect(alternate.conflicts(&.{hybrid}));
    alternate.verifier = (try signing.MLDSA87.KeyPair.generateDeterministic(@splat(39))).public_key.toBytes();
    try std.testing.expect(!alternate.conflicts(&.{hybrid}));
    var pinned = identity;
    pinned.pq_key_id = signing.pqKeyId(&alternate.verifier);
    try std.testing.expectError(error.StoreRootEnrollmentChanged, Replica.sign(scope, pinned, 9, root, &pq));
    pinned.pq_key_id = pq.key_id;
    var explicit = try Replica.sign(scope, pinned, 9, root, &pq);
    try explicit.verifyPq(scope, &verifier);
    // The classical identity and its signature still agree. Cold decode
    // must also reject an activation pin contradicting that signed identity.
    explicit.activation_key_id = signing.pqKeyId(&alternate.verifier);
    const conflicting = try std.json.Stringify.valueAlloc(a, Cohort{ .scope = scope, .replicas = &.{explicit} }, .{});
    defer a.free(conflicting);
    try std.testing.expectError(error.StoreRootEnrollmentChanged, checked(a, conflicting));
    const repeated_pin: Cohort = .{ .scope = scope, .replicas = &.{ hybrid, other } };
    try std.testing.expectError(error.StoreRootEnrollmentChanged, repeated_pin.validate(a));
    try hybrid.requireCandidate(scope, candidate);
    const wire = try std.json.Stringify.valueAlloc(a, Cohort{ .scope = scope, .replicas = &.{hybrid} }, .{});
    defer a.free(wire);
    try std.testing.expect(wire.len <= max_attestation_bytes);
    const admitted = try checked(a, wire);
    defer admitted.deinit();
    try std.testing.expectEqual(protocol.managed_file_installation_pq_version, admitted.value.requiredVersion());
    try admitted.value.replicas[0].verifyPq(scope, &verifier);
    var multi = scope;
    multi.range_count = 2;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, admitted.value.requireScope(multi, 1));
    candidate.verifier = alternate.verifier;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, hybrid.requireCandidate(scope, candidate));
    hybrid.mldsa87[0] ^= 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, hybrid.verifyPq(scope, &verifier));
    const repeated = try std.json.Stringify.valueAlloc(a, admitted.value, .{});
    defer a.free(repeated);
    try std.testing.expectEqualSlices(u8, &durableDigest(wire), &durableDigest(repeated));
}

test "managed point routing requires an unambiguous highest-term voter in the installed cohort" {
    const tm = @import("table_manager.zig");
    const voters = [_]u64{ 4, 5, 6 };
    const roster = tm.voterSetFingerprint(&voters, null);
    var report: tm.GroupStatusReport = .{
        .group_id = 8,
        .raft_term = 7,
        .local_leader = true,
        .local_voter = true,
        .voter_set_known = true,
        .voter_count = voters.len,
        .voter_set_fingerprint = roster,
        .raft_applied_index = 1,
    };
    var observed: LeaderObservation = .{};
    observed.observeReport(4, voters.len, roster, report);
    try std.testing.expectEqual(@as(?u8, 0), observed.preferredVoter(&voters));
    report.raft_term += 1;
    report.local_leader = false;
    observed.observeReport(6, voters.len, roster, report);
    try std.testing.expect(observed.preferredVoter(&voters) == null);
    report.local_leader = true;
    report.voter_set_fingerprint[0] ^= 1;
    observed.observeReport(6, voters.len, roster, report);
    try std.testing.expect(observed.preferredVoter(&voters) == null);
    report.voter_set_fingerprint = roster;
    observed.observeReport(5, voters.len, roster, report);
    try std.testing.expectEqual(@as(?u8, 1), observed.preferredVoter(&voters));
    observed.observeReport(6, voters.len, roster, report);
    try std.testing.expect(observed.preferredVoter(&voters) == null);
    report.raft_term += 1;
    observed.observeReport(4, voters.len, roster, report);
    try std.testing.expectEqual(@as(?u8, 0), observed.preferredVoter(&voters));
}
