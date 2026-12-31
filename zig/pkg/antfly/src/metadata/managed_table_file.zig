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

//! The local store signs an installed file only after its open native handle
//! has authenticated both envelopes. Metadata compares the acknowledgment with
//! its committed expectation and current enrolled placement.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const keys = local.common_config.primary_key_policy;
const storage = local.storage_lite_protected_documents;
const roots = @import("store_root_attestation.zig");
const enrollment = @import("store_root_enrollment.zig");
const birth = @import("managed_table_birth.zig");
const replica_cohort = @import("managed_replica_cohort.zig");

const RootProof = roots.ProofFor(.managed_file);

pub const report_source = "managed_lite";

pub const Owner = union(enum) { document: *storage.Table, relational: *storage.ColumnTable };

pub const Placement = struct {
    identity: enrollment.Identity,
    group: keys.SnapshotBinding,
    replica_id: u64,
    reporter_incarnation: u64,
    root_generation: u64,

    fn binding(self: Placement, a: std.mem.Allocator, observed_registration: []const u8, policy_id: [16]u8, policy_digest: [32]u8) ![32]u8 {
        if (self.replica_id == 0 or self.reporter_incarnation == 0 or self.root_generation == 0) return error.StoreRootEnrollmentChanged;
        const replica = try self.identity.managedTableReplica(a, observed_registration, self.group);
        return replica.bindFile(self.group.namespace.table_id, policy_id, policy_digest);
    }
};

const proofs = @import("hybrid_proof.zig").detached;
const EncodedSignature = proofs.EncodedSignature;

pub const Acknowledgment = struct {
    file: keys.ManagedFileProof,
    root: RootProof,
    mldsa87: EncodedSignature,

    // Bind the exact classical signature, physical placement and authenticated
    // file receipt. The verifier comes from metadata, never from the receipt.
    pub fn countersign(self: *Acknowledgment, pq: *const signing.PqIdentity) !void {
        if (pq.root_incarnation != self.root.identity.root_incarnation) return error.StoreRootEnrollmentChanged;
        const digest = self.file.installedDigest();
        try self.root.verify(digest);
        self.mldsa87 = try proofs.Family.install.sign(pq, &try self.root.commitment(digest));
    }

    pub fn verifyEnrollment(self: *const Acknowledgment, public: ?*const signing.PqPublicKey) !void {
        const digest = self.file.installedDigest();
        try self.root.verify(digest);
        const evidence = proofs.Family.install.bind(public orelse return error.Forbidden, &self.mldsa87);
        try evidence.verify(&try self.root.commitment(digest));
    }

    /// Read the selected native file and field wrappers through their mounted
    /// providers before using the enrolled local store's private signer.
    pub fn fromOwner(a: std.mem.Allocator, owner: Owner, operator_secret: []const u8, current: Placement, observed_registration: []const u8, policy_id: [16]u8, policy_digest: [32]u8, expected: keys.ManagedFileExpectation, signing_root: local.storage_db_root_signing_identity.State, pq: *const signing.PqIdentity) !Acknowledgment {
        const binding_value = try current.binding(a, observed_registration, policy_id, policy_digest);
        const receipt = switch (owner) {
            inline else => |table| try table.signedEnrollment(operator_secret),
        };
        const file: keys.ManagedFileProof = .{ .file_id = receipt.file_id, .tag = receipt.tag };
        try file.verify(.installed, operator_secret, binding_value);
        try expected.confirm(binding_value, file);
        const unsigned: RootProof = .{ .identity = current.identity, .reporter_incarnation = current.reporter_incarnation, .authority = .{ .raft = current.replica_id }, .root_generation = current.root_generation, .signature = undefined };
        var ack: Acknowledgment = .{ .file = file, .root = try unsigned.sign(signing_root, file.installedDigest()), .mldsa87 = undefined };
        try ack.countersign(pq);
        return ack;
    }

    /// Identify the signed installation evidence without exposing the
    /// signature representation in the rotation journal.
    pub fn rotationPredecessorDigest(self: Acknowledgment) [32]u8 {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/managed-table/rotation-predecessor/v1\x00");
        hash.update(&self.file.installedDigest());
        hash.update(&self.root.signature);
        hash.update(&self.mldsa87);
        return hash.finalResult();
    }

    pub fn verify(self: Acknowledgment, a: std.mem.Allocator, current: Placement, observed_registration: []const u8, policy_id: [16]u8, policy_digest: [32]u8, expected: keys.ManagedFileExpectation) ![16]u8 {
        if (current.root_generation == 0 or current.reporter_incarnation == 0 or current.replica_id == 0 or
            !std.meta.eql(current.identity, self.root.identity) or self.root.authority != .raft or
            self.root.native_pin != null or self.root.authority.raft != current.replica_id or
            self.root.reporter_incarnation != current.reporter_incarnation or self.root.root_generation != current.root_generation)
            return error.StoreRootEnrollmentChanged;
        _ = try current.identity.confirmManagedTableFile(a, observed_registration, current.group, policy_id, policy_digest, expected, self.file);
        try self.root.verify(self.file.installedDigest());
        return self.file.file_id;
    }
};

/// One immutable reservation per physical replica. The store keeps one receipt
/// per slot, so retrying an acknowledgment does not grow the catalog.
pub const Plan = struct {
    identity: enrollment.Identity,
    group: keys.SnapshotBinding,
    replica_id: u64,
    primary_policy: [16]u8,
    policy_id: [16]u8,
    policy_digest: [32]u8,
    expected: keys.ManagedFileExpectation,
    cohort_digest: ?[32]u8 = null,

    pub fn jsonStringify(self: Plan, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (@typeInfo(Plan).@"struct".field_names) |name| {
            if (!std.mem.eql(u8, name, "cohort_digest") or self.cohort_digest != null) {
                try stream.objectField(name);
                try stream.write(@field(self, name));
            }
        }
        try stream.endObject();
    }

    fn validate(self: Plan) !void {
        try self.identity.validate();
        try self.group.validate();
        if (self.replica_id == 0 or std.mem.allEqual(u8, &self.primary_policy, 0) or
            std.mem.allEqual(u8, &self.expected.file_id, 0) or std.mem.allEqual(u8, &self.expected.installed_digest, 0) or
            !std.mem.eql(u8, &self.identity.metadata_incarnation, &self.group.metadata_incarnation)) return error.InvalidStoreRootEnrollment;
        if (self.cohort_digest) |digest| if (std.mem.allEqual(u8, &digest, 0)) return error.InvalidStoreRootEnrollment;
        const replica: keys.ManagedTableReplica = .{ .group = self.group, .store_enrollment = try self.identity.digest() };
        const binding = try replica.bindFile(self.group.namespace.table_id, self.policy_id, self.policy_digest);
        if (!std.crypto.timing_safe.eql([32]u8, binding, self.expected.owner_binding)) return error.InvalidStoreRootEnrollment;
    }

    fn requirePlacement(self: Plan, current: Placement, a: std.mem.Allocator, observed: []const u8) !void {
        if (!std.meta.eql(self.identity, current.identity) or !std.meta.eql(self.group, current.group) or self.replica_id != current.replica_id)
            return error.StoreRootEnrollmentChanged;
        if (std.mem.allEqual(u8, &self.primary_policy, 0)) return error.Forbidden;
        const replica = try current.identity.managedTableReplica(a, observed, current.group);
        const binding_value = try replica.bindFile(self.group.namespace.table_id, self.policy_id, self.policy_digest);
        if (!std.crypto.timing_safe.eql([32]u8, self.expected.owner_binding, binding_value) or std.mem.allEqual(u8, &self.expected.file_id, 0) or
            std.mem.allEqual(u8, &self.expected.installed_digest, 0)) return error.Forbidden;
    }

    pub fn key(self: Plan, buffer: []u8) ![]const u8 {
        return keyFor(buffer, self.group.metadata_group_id, self.group.namespace.table_id, self.group.group_id, self.identity.store_id);
    }
};

pub const all_groups_prefix = "metadata:";
const record_kind = ":managed-table-file:";

pub fn keyFor(buffer: []u8, group: u64, table: u64, range: u64, store: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, all_groups_prefix ++ "{x:0>16}" ++ record_kind ++ "{x:0>16}:{x:0>16}:{x:0>16}", .{ group, table, range, store });
}

// Budget the legacy JSON envelope, canonical ML-DSA-87 signature and
// the surrounding command fields within the same bounded catalog message.
pub const max_offer_bytes = max_command_bytes;
comptime {
    if (max_offer_bytes < 4096 + @sizeOf(EncodedSignature) + 128)
        @compileError("managed file offer exceeds the catalog wire budget");
}

pub const FileSlot = struct {
    identity: enrollment.Identity,
    replica_id: u64,
};

/// Coordinator and store must agree on the exact committed voter slot before
/// the store derives a reservation proof using its local operator secret.
pub const OfferRequest = struct {
    scope: replica_cohort.Scope,
    cohort_digest: [32]u8,
    slot: FileSlot,
    pq_key_id: ?[32]u8 = null,

    pub fn nativeJsonSkipField(self: *const OfferRequest, comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "pq_key_id") and self.pq_key_id == null;
    }

    pub fn jsonStringify(self: OfferRequest, writer: anytype) @TypeOf(writer.*).Error!void {
        try enrollment.writeFields(self, writer);
    }

    fn expectedId(self: OfferRequest) ![16]u8 {
        const replica: keys.ManagedTableReplica = .{ .group = self.scope.range, .store_enrollment = try self.slot.identity.digest() };
        const owner = try replica.bindFile(self.scope.range.namespace.table_id, self.scope.field_policy, self.scope.definition_digest);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/managed-table/reserved-file-id/v1");
        hash.update(&owner);
        hash.update(&self.cohort_digest);
        var result: [16]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn offer(self: OfferRequest, a: std.mem.Allocator, secret: []const u8, root: signing.State, signer: *const signing.PqIdentity) !ReservationOffer {
        const identity = self.slot.identity;
        const id = self.pq_key_id orelse return error.StoreRootEnrollmentChanged;
        if (signer.root_incarnation != identity.root_incarnation or !std.crypto.timing_safe.eql([32]u8, signer.key_id, id))
            return error.StoreRootEnrollmentChanged;
        if (root.root_incarnation != identity.root_incarnation or !std.mem.eql(u8, &root.public_key, &identity.public_key))
            return error.StoreRootEnrollmentChanged;
        const replica: keys.ManagedTableReplica = .{ .group = self.scope.range, .store_enrollment = try identity.digest() };
        const owner = try replica.bindFile(self.scope.range.namespace.table_id, self.scope.field_policy, self.scope.definition_digest);
        const plan: Plan = .{
            .identity = identity,
            .replica_id = self.slot.replica_id,
            .group = self.scope.range,
            .primary_policy = self.scope.primary_policy,
            .policy_id = self.scope.field_policy,
            .policy_digest = self.scope.definition_digest,
            .expected = try keys.ManagedFileExpectation.init(secret, owner, try self.expectedId()),
            .cohort_digest = self.cohort_digest,
        };
        try plan.validate();
        const digest = try ReservationOffer.digest(a, plan);
        const signature = try root.sign(&digest);
        const message = countersignatureMessage(digest, signature, signer.key_id);
        return .{ .plan = plan, .signature = signature, .mldsa87 = try proofs.Family.offer.sign(signer, &message) };
    }
};

pub const ReservationOffer = struct {
    plan: Plan,
    signature: [64]u8,
    mldsa87: EncodedSignature,

    pub fn command(self: ReservationOffer) Command {
        return .{ .reserve_offer = self };
    }

    pub fn verifyEnrollment(self: *const ReservationOffer, a: std.mem.Allocator, public: ?*const signing.PqPublicKey) !void {
        const hash = try digest(a, self.plan);
        signing.verify(self.plan.identity.public_key, &hash, self.signature) catch return error.Forbidden;
        const evidence = proofs.Family.offer.bind(public orelse return error.Forbidden, &self.mldsa87);
        try evidence.verify(&countersignatureMessage(hash, self.signature, evidence.keyId()));
    }

    /// The checkpoint verifier uses the same complete plan commitment as the
    /// reservation, including the expected file and its installation digest.
    pub fn digest(a: std.mem.Allocator, plan: Plan) ![32]u8 {
        const encoded = try std.json.Stringify.valueAlloc(a, plan, .{});
        defer a.free(encoded);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/managed-table/file-reservation-offer/v1");
        hash.update(encoded);
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn verify(self: ReservationOffer, a: std.mem.Allocator, expected: OfferRequest, public: ?*const signing.PqPublicKey) !void {
        const plan = self.plan;
        const expected_key: ?[32]u8 = signing.pqKeyId(public orelse return error.StoreRootEnrollmentChanged);
        if (!std.meta.eql(expected.pq_key_id, expected_key)) return error.StoreRootEnrollmentChanged;
        try plan.validate();
        if (!std.meta.eql(plan.group, expected.scope.range) or !std.meta.eql(plan.identity, expected.slot.identity) or
            plan.replica_id != expected.slot.replica_id or !std.mem.eql(u8, &plan.primary_policy, &expected.scope.primary_policy) or
            !std.mem.eql(u8, &plan.policy_id, &expected.scope.field_policy) or !std.mem.eql(u8, &plan.policy_digest, &expected.scope.definition_digest) or
            !std.mem.eql(u8, &(plan.cohort_digest orelse return error.StoreRootEnrollmentChanged), &expected.cohort_digest) or
            !std.mem.eql(u8, &plan.expected.file_id, &try expected.expectedId())) return error.StoreRootEnrollmentChanged;
        try self.verifyEnrollment(a, public);
    }
};

pub const ReservationWork = struct {
    scope: replica_cohort.Scope,
    cohort_digest: [32]u8,
    missing: []const Destination,

    // Recovery may need every voter in one response. Keep the identity and
    // scope budget, plus each endpoint and ML-DSA verifier. JSON may encode
    // bytes as decimal arrays or strings with six-byte escapes.
    pub const max_bytes = 512 * 1024 + replica_cohort.max_replicas * 6 *
        (birth.PointRoute.max_data_url_bytes + @sizeOf(signing.PqPublicKey));

    pub const Destination = struct {
        slot: FileSlot,
        api_url: ?[]const u8,
        verifier: ?signing.PqPublicKey = null,
    };
};

pub const ReservationProgress = struct { reserved: usize, pending: usize };

pub const OfferPort = local.runtime_callback_abi.RequestPort(OfferRequest, local.api_operation.RequestContext, ReservationOffer);

// Read proofs are never journaled. Their classical digest already binds
// the endpoint, enrolled identity, reporter and all pagination/rotation fields.

fn countersignatureMessage(digest: [32]u8, signature: [64]u8, key: [32]u8) [128]u8 {
    return digest ++ signature ++ key;
}

fn countersignRead(request: anytype, digest: [32]u8, root: *const signing.PqIdentity) !void {
    if (request.identity.root_incarnation != root.root_incarnation) return error.StoreRootEnrollmentChanged;
    signing.verify(request.identity.public_key, &digest, request.signature) catch return error.Forbidden;
    request.mldsa87 = try proofs.Family.read.sign(root, &countersignatureMessage(digest, request.signature, root.key_id));
}

fn verifyRead(request: anytype, digest: [32]u8, public: *const signing.PqPublicKey) !void {
    const evidence = try proofs.Family.read.require(public, &request.mldsa87);
    try evidence.verify(&countersignatureMessage(digest, request.signature, evidence.keyId()));
}

pub const TicketPurpose = enum { provision, bootstrap, attest_cohort, offer_file };

/// Store possession authorizes a read of the exact enrolled root's ticket.
/// Replays are read-only and still have to match the current reporter.
pub const TicketRequest = struct {
    identity: enrollment.Identity,
    metadata_group: u64,
    range_group: u64,
    reporter: u64,
    signature: [64]u8 = @splat(0),
    rotation_sequence: ?u64 = null,
    rotation_recovery: bool = false,
    mldsa87: ?EncodedSignature = null,

    pub fn nativeJsonSkipField(self: *const TicketRequest, comptime name: []const u8) bool {
        return (std.mem.eql(u8, name, "rotation_sequence") and self.rotation_sequence == null) or
            (std.mem.eql(u8, name, "rotation_recovery") and !self.rotation_recovery) or
            (std.mem.eql(u8, name, "mldsa87") and self.mldsa87 == null);
    }

    pub fn jsonStringify(self: TicketRequest, stream: anytype) @TypeOf(stream.*).Error!void {
        try enrollment.writeFields(self, stream);
    }

    pub fn countersign(self: *TicketRequest, purpose: TicketPurpose, root: *const signing.PqIdentity) !void {
        try countersignRead(self, try self.digest(purpose), root);
    }

    pub fn verifyPq(self: *const TicketRequest, purpose: TicketPurpose, public: *const signing.PqPublicKey) !void {
        try verifyRead(self, try self.digest(purpose), public);
    }

    fn digest(self: TicketRequest, purpose: TicketPurpose) ![32]u8 {
        if (self.metadata_group == 0 or self.reporter == 0 or
            !local.common_group_ids.isDataGroupId(self.range_group)) return error.StoreRootEnrollmentChanged;
        if (self.rotation_sequence) |seq| if (purpose != .provision or seq == 0) return error.StoreRootEnrollmentChanged;
        if (self.rotation_recovery and self.rotation_sequence == null) return error.StoreRootEnrollmentChanged;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update(switch (purpose) {
            .provision => if (self.rotation_recovery)
                "antfly/managed-table/rotation-recovery-ticket/v1"
            else if (self.rotation_sequence != null)
                "antfly/managed-table/rotation-ticket/v1"
            else
                "antfly/managed-table/provision-ticket/v1",
            .attest_cohort => "antfly/managed-table/replica-cohort-attestation/v1",
            .offer_file => "antfly/managed-table/file-reservation-assignment/v1",
            .bootstrap => "antfly/managed-table/raft-bootstrap-ticket/v1",
        });
        hash.update(&try self.identity.digest());
        var ids: [24]u8 = undefined;
        std.mem.writeInt(u64, ids[0..8], self.metadata_group, .big);
        std.mem.writeInt(u64, ids[8..16], self.range_group, .big);
        std.mem.writeInt(u64, ids[16..24], self.reporter, .big);
        hash.update(&ids);
        if (self.rotation_sequence) |seq| {
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, seq, .big);
            hash.update(&encoded);
        }
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn sign(self: TicketRequest, root: local.storage_db_root_signing_identity.State, purpose: TicketPurpose) !TicketRequest {
        if (root.root_incarnation != self.identity.root_incarnation or !std.mem.eql(u8, &root.public_key, &self.identity.public_key))
            return error.StoreRootEnrollmentChanged;
        var request = self;
        request.mldsa87 = null;
        request.signature = try root.sign(&try self.digest(purpose));
        return request;
    }

    pub fn verify(self: TicketRequest, purpose: TicketPurpose) !void {
        local.storage_db_root_signing_identity.verify(self.identity.public_key, &try self.digest(purpose), self.signature) catch return error.Forbidden;
    }
};

pub const max_work_page_items = 64;

pub const WorkRequest = struct {
    identity: enrollment.Identity,
    metadata_group: u64,
    reporter: u64,
    after_group: ?u64 = null,
    limit: u16 = max_work_page_items,
    signature: [64]u8 = @splat(0),
    mldsa87: ?EncodedSignature = null,

    pub fn nativeJsonSkipField(self: *const WorkRequest, comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "mldsa87") and self.mldsa87 == null;
    }

    pub fn jsonStringify(self: WorkRequest, stream: anytype) @TypeOf(stream.*).Error!void {
        try enrollment.writeFields(self, stream);
    }

    pub fn countersign(self: *WorkRequest, root: *const signing.PqIdentity) !void {
        try countersignRead(self, try self.digest(), root);
    }

    pub fn verifyPq(self: *const WorkRequest, public: *const signing.PqPublicKey) !void {
        try verifyRead(self, try self.digest(), public);
    }

    fn digest(self: WorkRequest) ![32]u8 {
        if (self.metadata_group == 0 or self.reporter == 0 or self.limit == 0 or self.limit > max_work_page_items)
            return error.StoreRootEnrollmentChanged;
        if (self.after_group) |after| if (!local.common_group_ids.isDataGroupId(after)) return error.StoreRootEnrollmentChanged;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/managed-table/provision-work/v1");
        hash.update(&try self.identity.digest());
        var numbers: [26]u8 = undefined;
        std.mem.writeInt(u64, numbers[0..8], self.metadata_group, .big);
        std.mem.writeInt(u64, numbers[8..16], self.reporter, .big);
        std.mem.writeInt(u64, numbers[16..24], self.after_group orelse 0, .big);
        std.mem.writeInt(u16, numbers[24..26], self.limit, .big);
        hash.update(&numbers);
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn sign(self: WorkRequest, root: local.storage_db_root_signing_identity.State) !WorkRequest {
        if (root.root_incarnation != self.identity.root_incarnation or !std.mem.eql(u8, &root.public_key, &self.identity.public_key))
            return error.StoreRootEnrollmentChanged;
        var request = self;
        request.mldsa87 = null;
        request.signature = try root.sign(&try self.digest());
        return request;
    }

    pub fn verify(self: WorkRequest) !void {
        local.storage_db_root_signing_identity.verify(self.identity.public_key, &try self.digest(), self.signature) catch return error.Forbidden;
    }
};

pub const WorkItem = struct {
    range_group: u64,
    table_id: u64,
    file_id: [16]u8,
    installed_reporter: ?u64,
    rotation_work: ?u64 = null,
    // Derived only for a live work-page response. The durable installation
    // reporter remains intact for reconciliation and restart.
    replacement_pending: bool = false,

    pub fn jsonStringify(self: WorkItem, stream: anytype) @TypeOf(stream.*).Error!void {
        if (self.replacement_pending) return stream.write(.{
            .range_group = self.range_group,
            .table_id = self.table_id,
            .file_id = self.file_id,
            .installed_reporter = self.installed_reporter,
            .rotation_work = self.rotation_work,
            .replacement_pending = true,
        });
        if (self.rotation_work != null) return stream.write(.{
            .range_group = self.range_group,
            .table_id = self.table_id,
            .file_id = self.file_id,
            .installed_reporter = self.installed_reporter,
            .rotation_work = self.rotation_work,
        });
        return stream.write(.{ .range_group = self.range_group, .table_id = self.table_id, .file_id = self.file_id, .installed_reporter = self.installed_reporter });
    }
};

pub const WorkPage = struct {
    items: []const WorkItem,
    next_after: ?u64,

    pub fn validate(self: WorkPage, request: WorkRequest) !void {
        if (self.items.len > request.limit) return error.InvalidManagedFileWorkPage;
        var after = request.after_group orelse 0;
        for (self.items) |item| {
            if (item.range_group <= after or !local.common_group_ids.isDataGroupId(item.range_group) or
                item.table_id == 0 or std.mem.allEqual(u8, &item.file_id, 0) or (item.installed_reporter == 0 or item.rotation_work == 0))
                return error.InvalidManagedFileWorkPage;
            after = item.range_group;
        }
        if (self.next_after) |next| {
            if (self.items.len == 0 or self.items.len != request.limit or next != after)
                return error.InvalidManagedFileWorkPage;
        }
    }
};

const work_key_prefix = "\x00\x00__metadata_derived__:managed_file_work:v1:";

pub fn isWorkKey(key: []const u8) bool {
    return std.mem.startsWith(u8, key, work_key_prefix);
}

pub fn workGroupPrefix(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, work_key_prefix ++ "{d}:", .{group});
}

pub fn workStorePrefix(buf: []u8, group: u64, store: u64, root: u128) ![]const u8 {
    return std.fmt.bufPrint(buf, work_key_prefix ++ "{d}:{x:0>16}:{x:0>32}:", .{ group, store, root });
}

pub fn workKey(buf: []u8, group: u64, store: u64, root: u128, range: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, work_key_prefix ++ "{d}:{x:0>16}:{x:0>32}:{x:0>16}", .{ group, store, root, range });
}

pub fn indexWork(txn: anytype, entry: Entry) !void {
    const plan = entry.plan;
    if (plan.cohort_digest == null) return;
    var buf: [160]u8 = undefined;
    const key = try workKey(&buf, plan.group.metadata_group_id, plan.identity.store_id, plan.identity.root_incarnation, plan.group.group_id);
    var value: [40]u8 = undefined;
    std.mem.writeInt(u64, value[0..8], plan.group.namespace.table_id, .big);
    value[8..24].* = plan.expected.file_id;
    std.mem.writeInt(u64, value[24..32], if (entry.installed) |ack| ack.root.reporter_incarnation else 0, .big);
    if (entry.liveRotationWork()) |sequence| {
        std.mem.writeInt(u64, value[32..40], sequence, .big);
        return txn.put(key, &value);
    }
    try txn.put(key, value[0..32]);
}

pub fn readWork(prefix_bytes: []const u8, key: []const u8, value: []const u8) !WorkItem {
    if (!std.mem.startsWith(u8, key, prefix_bytes) or !validKeyId(key[prefix_bytes.len..]) or (value.len != 32 and value.len != 40))
        return error.InvalidDerivedCatalogIndex;
    const group = std.fmt.parseInt(u64, key[prefix_bytes.len..], 16) catch return error.InvalidDerivedCatalogIndex;
    const table = std.mem.readInt(u64, value[0..8], .big);
    const reporter = std.mem.readInt(u64, value[24..32], .big);
    const work = if (value.len == 40) std.mem.readInt(u64, value[32..40], .big) else null;
    if (work == 0) return error.InvalidDerivedCatalogIndex;
    if (table == 0 or std.mem.allEqual(u8, value[8..24], 0) or !local.common_group_ids.isDataGroupId(group))
        return error.InvalidDerivedCatalogIndex;
    return .{
        .range_group = group,
        .table_id = table,
        .file_id = value[8..24].*,
        .installed_reporter = if (reporter == 0) null else reporter,
        .rotation_work = work,
    };
}

pub const max_ticket_bytes = 2 * birth.max_command_bytes;

pub const Ticket = struct {
    authority: birth.RangeAuthority,
    entry: Entry,
    reporter: u64,
    rotation_pq_key_id: ?[32]u8 = null,
    installation_pq_key_id: ?[32]u8 = null,

    pub fn nativeJsonSkipField(self: *const Ticket, comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "rotation_pq_key_id") and self.rotation_pq_key_id == null) or
            (std.mem.eql(u8, field, "installation_pq_key_id") and self.installation_pq_key_id == null);
    }

    pub fn jsonStringify(self: Ticket, stream: anytype) @TypeOf(stream.*).Error!void {
        try enrollment.writeFields(self, stream);
    }

    pub fn validate(self: Ticket, a: std.mem.Allocator) !void {
        const plan = self.entry.plan;
        try self.authority.pending.validate(a);
        try plan.validate();
        try self.authority.requireInitialBounds(a);
        if (self.reporter == 0 or plan.cohort_digest == null or !self.authority.pending.reserve_ranges or
            !std.meta.eql(plan.group, self.authority.binding())) return error.StoreRootEnrollmentChanged;
        try self.authority.pending.requireReplicaPolicy(a, plan.group.metadata_group_id, plan.group.metadata_incarnation, plan.group.namespace.table_id, plan.primary_policy, plan.policy_id, plan.policy_digest);
        if (self.entry.installed) |ack| {
            if (!std.meta.eql(ack.root.identity, plan.identity) or ack.root.authority != .raft or
                ack.root.authority.raft != plan.replica_id or ack.root.native_pin != null) return error.StoreRootEnrollmentChanged;
            try plan.expected.confirm(plan.expected.owner_binding, ack.file);
            try ack.root.verify(ack.file.installedDigest());
        }
    }
};

pub const max_bootstrap_ticket_bytes = max_ticket_bytes + 2 * replica_cohort.max_bytes + 4096;

pub const BootstrapTicket = struct {
    file: Ticket,
    /// Preserve the exact committed bytes for verification against the file
    /// reservation's digest, even across JSON readers and catalog upgrades.
    cohort_json: []const u8,
    /// Control and recovery may still verify the predecessor enrollment.
    /// The ordinary serving owner cannot be resumed under this observation.
    replacement_pending: bool = false,
    /// Only a committed replacement carries an archive receipt. A pending
    /// predecessor can only recover its history under the next operation.
    handoff: ?@import("managed_checkpoint_policy.zig").Handoff = null,

    pub fn nativeJsonSkipField(self: *const BootstrapTicket, comptime name: []const u8) bool {
        return (std.mem.eql(u8, name, "replacement_pending") and !self.replacement_pending) or
            (std.mem.eql(u8, name, "handoff") and self.handoff == null);
    }

    pub fn jsonStringify(self: BootstrapTicket, stream: anytype) @TypeOf(stream.*).Error!void {
        try enrollment.writeFields(self, stream);
    }

    pub fn requireOrdinary(self: *const BootstrapTicket) !void {
        if (self.replacement_pending) return error.ReadUnavailable;
    }

    /// Authenticate the ordered cohort against the file commitment and
    /// the original store request.
    /// The file plan records the local slot. Its index in the cohort is
    /// stable across reporter changes on the same enrolled root.
    pub fn verifiedCohort(self: BootstrapTicket, a: std.mem.Allocator, request: TicketRequest) !std.json.Parsed(replica_cohort.Cohort) {
        try request.verify(.bootstrap);
        const plan = self.file.entry.plan;
        if (self.file.reporter != request.reporter or plan.group.metadata_group_id != request.metadata_group or
            plan.group.group_id != request.range_group or !std.meta.eql(plan.identity, request.identity))
            return error.StoreRootEnrollmentChanged;
        try self.file.validate(a);
        try self.file.entry.validateRotation(a);
        if (self.cohort_json.len == 0 or self.cohort_json.len > replica_cohort.max_bytes or
            !std.crypto.timing_safe.eql([32]u8, replica_cohort.durableDigest(self.cohort_json), plan.cohort_digest.?))
            return error.StoreRootEnrollmentChanged;
        if (self.handoff) |receipt| {
            if (self.replacement_pending != (receipt.operation != null)) return error.CheckpointActivationChanged;
            if (receipt.operation) |operation| if (std.mem.allEqual(u8, &operation, 0)) return error.CheckpointActivationChanged;
            _ = try receipt.published.encode();
            if (receipt.published.scope.data_group != request.range_group or
                !std.meta.eql(receipt.published.scope.metadata_incarnation, request.identity.metadata_incarnation) or
                !std.meta.eql(receipt.published.cohort, plan.cohort_digest.?) or std.mem.allEqual(u8, &receipt.checksum, 0))
                return error.CheckpointActivationChanged;
        }
        const parsed = try replica_cohort.checked(a, self.cohort_json);
        errdefer parsed.deinit();
        try parsed.value.requireAuthority(a, self.file.authority);
        const replicas = parsed.value.replicas;
        if (plan.replica_id > replicas.len or !std.meta.eql(replicas[@intCast(plan.replica_id - 1)].identity, request.identity))
            return error.StoreRootEnrollmentChanged;
        return parsed;
    }

    pub fn voterIds(self: BootstrapTicket, a: std.mem.Allocator, request: TicketRequest) ![]u64 {
        const parsed = try self.verifiedCohort(a, request);
        defer parsed.deinit();
        return parsed.value.voterIds(a);
    }
};

pub fn prefix(buffer: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buffer, all_groups_prefix ++ "{x:0>16}" ++ record_kind, .{group});
}

/// Match only canonical file-journal addresses in the metadata command log.
pub fn isRecordKey(key: []const u8) bool {
    const start = all_groups_prefix;
    const kind = record_kind;
    if (!std.mem.startsWith(u8, key, start) or key.len != start.len + 16 + kind.len + 16 * 3 + 2)
        return false;
    const group_end = start.len + 16;
    if (!std.mem.eql(u8, key[group_end..][0..kind.len], kind)) return false;
    if (!validKeyId(key[start.len..group_end])) return false;
    var segments = std.mem.splitScalar(u8, key[group_end + kind.len ..], ':');
    while (segments.next()) |id| if (!validKeyId(id)) return false;
    return true;
}

/// Checkpoint scans include non-SQL groups without a relation writer marker.
pub fn recordGroup(key: []const u8) !?u64 {
    const end = all_groups_prefix.len + 16;
    if (key.len < end or !std.mem.startsWith(u8, key[end..], record_kind) or
        !std.mem.startsWith(u8, key, all_groups_prefix)) return null;
    if (!isRecordKey(key)) return error.InvalidCatalogRecord;
    return try std.fmt.parseInt(u64, key[all_groups_prefix.len..end], 16);
}

fn validKeyId(id: []const u8) bool {
    if (id.len != 16 or std.mem.allEqual(u8, id, '0')) return false;
    for (id) |digit| if (!std.ascii.isDigit(digit) and (digit < 'a' or digit > 'f')) return false;
    return true;
}

pub const RotationWrappingKeyRefs = struct {
    file: [32]u8,
    field: [32]u8,

    pub fn init(file: []const u8, field: []const u8) !RotationWrappingKeyRefs {
        const Keyring = local.common_secret_keyring.Keyring;
        try local.common_secret_contract.validateName(file);
        try local.common_secret_contract.validateName(field);
        return .{ .file = Keyring.idFingerprint(file), .field = Keyring.idFingerprint(field) };
    }

    fn validate(self: RotationWrappingKeyRefs) !void {
        if (std.mem.allEqual(u8, &self.file, 0) or std.mem.allEqual(u8, &self.field, 0))
            return error.StoreRootEnrollmentChanged;
    }
};

/// Authorize one exact retained checkpoint and set of successor wrappers
/// for this installed replica. The reservation does not select a new primary.
pub const Rotation = struct {
    sequence: u64,
    predecessor_sha256: [32]u8,
    cut_term: u64,
    cut_index: u64,
    manifest_sha256: [32]u8,
    wrapping_sha256: [32]u8,
    resume_cutover: bool = false,
    confirm_selection: bool = false,
    previous_selected_sequence: ?u64 = null,
    live: bool = false,
    local_capture: bool = false,
    wrapping_key_refs: ?RotationWrappingKeyRefs = null,

    pub fn nativeJsonSkipField(self: Rotation, comptime field: []const u8) bool {
        return (std.mem.eql(u8, field, "resume_cutover") and !self.resume_cutover) or
            (std.mem.eql(u8, field, "confirm_selection") and !self.confirm_selection) or
            (std.mem.eql(u8, field, "previous_selected_sequence") and self.previous_selected_sequence == null) or
            (std.mem.eql(u8, field, "live") and !self.live) or
            (std.mem.eql(u8, field, "local_capture") and !self.local_capture) or
            (std.mem.eql(u8, field, "wrapping_key_refs") and self.wrapping_key_refs == null);
    }

    pub fn jsonStringify(self: Rotation, stream: anytype) @TypeOf(stream.*).Error!void {
        try enrollment.writeFields(self, stream);
    }

    fn validate(self: Rotation, plan: Plan) !void {
        if (self.local_capture and self.wrapping_key_refs == null) return error.StoreRootEnrollmentChanged;
        if (self.wrapping_key_refs) |wrapping| {
            if (!self.live) return error.StoreRootEnrollmentChanged;
            try wrapping.validate();
        }
        if (self.previous_selected_sequence) |previous| {
            if (!self.confirm_selection or previous == 0 or previous >= self.sequence) return error.StoreRootEnrollmentChanged;
        }
        if ((self.live and !self.confirm_selection) or (self.confirm_selection and !self.resume_cutover) or plan.cohort_digest == null or self.sequence == 0 or self.cut_term == 0 or self.cut_index == 0 or
            std.mem.allEqual(u8, &self.predecessor_sha256, 0) or std.mem.allEqual(u8, &self.manifest_sha256, 0) or
            std.mem.allEqual(u8, &self.wrapping_sha256, 0)) return error.StoreRootEnrollmentChanged;
    }

    pub fn requireLocalCapture(self: Rotation, sequence: u64, term: u64, index: u64, manifest_sha256: [32]u8) !void {
        if (!self.local_capture or !self.live or !self.confirm_selection or !self.resume_cutover or
            sequence == 0 or self.sequence != sequence or self.cut_term != term or self.cut_index != index or
            !std.crypto.timing_safe.eql([32]u8, self.manifest_sha256, manifest_sha256) or
            std.mem.allEqual(u8, &self.predecessor_sha256, 0) or std.mem.allEqual(u8, &self.wrapping_sha256, 0))
            return error.InvalidManagedApplyIdentity;
        const refs = self.wrapping_key_refs orelse return error.InvalidManagedApplyIdentity;
        try refs.validate();
        if (self.previous_selected_sequence) |previous| {
            if (previous == 0 or previous >= sequence) return error.InvalidManagedApplyIdentity;
        }
    }

    pub fn wrappingDigest(file_key_id: []const u8, field_key_id: []const u8) ![32]u8 {
        return local.common_config.primary_key_policy.managedReplicaWrappingDigest(file_key_id, field_key_id);
    }

    pub fn requireWrappingKeys(self: Rotation, file_key_id: []const u8, field_key_id: []const u8) !void {
        const digest = try wrappingDigest(file_key_id, field_key_id);
        if (!std.crypto.timing_safe.eql([32]u8, digest, self.wrapping_sha256)) return error.Forbidden;
        if (self.wrapping_key_refs) |expected| {
            const actual = try RotationWrappingKeyRefs.init(file_key_id, field_key_id);
            if (!std.crypto.timing_safe.eql([32]u8, actual.file, expected.file) or
                !std.crypto.timing_safe.eql([32]u8, actual.field, expected.field))
                return error.Forbidden;
        }
    }
};

pub const LocalRotationRequest = struct {
    store_id: u64,
    sequence: u64,
    file_key_id: []const u8,
    field_key_id: []const u8,
    inspect_only: bool = false,
    expected_binding: ?[32]u8 = null,
    nonce: ?[32]u8 = null,

    pub const max_bytes = 16 * 1024;

    pub fn validate(self: LocalRotationRequest) !void {
        if (self.store_id == 0 or self.sequence == 0) return error.InvalidArgument;
        // The controller must pin the inspected intent before admission. An
        // ordinary local admin request carries none of the challenge fields.
        if (self.nonce) |nonce| {
            if (std.mem.allEqual(u8, &nonce, 0) or (!self.inspect_only and self.expected_binding == null))
                return error.InvalidArgument;
        } else if (self.inspect_only or self.expected_binding != null) return error.InvalidArgument;
        if (self.expected_binding) |binding| {
            if (std.mem.allEqual(u8, &binding, 0)) return error.InvalidArgument;
        }
        try local.common_secret_contract.validateName(self.file_key_id);
        try local.common_secret_contract.validateName(self.field_key_id);
    }
};

pub const LocalRotationCancellation = struct {
    store_id: u64,
    sequence: u64,

    pub fn validate(self: LocalRotationCancellation) !void {
        if (self.store_id == 0 or self.sequence == 0) return error.InvalidArgument;
    }
};

pub const RotationCommand = struct { plan: Plan, rotation: Rotation };
pub const RotationDecision = union(enum) {
    pending: Rotation,
    committed: Rotation,
    cancelled: Rotation,
    superseded,
};
const signing = local.storage_db_root_signing_identity;
pub const RotationCutover = RotationProof("antfly/managed-table/rotation-cutover/v1", .cutover);
pub const RotationSelection = RotationProof("antfly/managed-table/rotation-selection/v1", .selection);
pub const RotationCancellation = RotationProof("antfly/managed-table/rotation-cancellation/v1", .cancellation);

fn RotationProof(comptime domain: []const u8, comptime family: proofs.Family) type {
    const HybridProof = @import("owner_root_attestation.zig").Proof(family);
    return struct {
        const Self = @This();

        reporter: u64,
        hybrid: HybridProof,

        fn digest(a: std.mem.Allocator, intent: RotationCommand, reporter: u64) ![32]u8 {
            const encoded = try std.json.Stringify.valueAlloc(a, .{ .intent = intent, .reporter = reporter }, .{});
            defer a.free(encoded);
            var hash = std.crypto.hash.sha2.Sha256.init(.{});
            hash.update(domain ++ "\x00");
            hash.update(encoded);
            return hash.finalResult();
        }

        pub fn signHybrid(a: std.mem.Allocator, intent: RotationCommand, reporter: u64, generation: u64, root: signing.State, pq: *const signing.PqIdentity) !Self {
            try intent.plan.validate();
            try intent.rotation.validate(intent.plan);
            const logical = try digest(a, intent, reporter);
            const unsigned: HybridProof = .{
                .identity = intent.plan.identity.legacy(),
                .reporter_incarnation = reporter,
                .replica_id = intent.plan.replica_id,
                .root_generation = generation,
                .signature = undefined,
            };
            return .{ .reporter = reporter, .hybrid = try unsigned.signHybrid(root, pq, logical) };
        }

        fn verify(self: Self, a: std.mem.Allocator, intent: RotationCommand, reporter: u64, generation: u64, public: ?*const signing.PqPublicKey) !void {
            if (self.reporter == 0 or self.reporter != reporter) return error.StoreRootEnrollmentChanged;
            const logical = try digest(a, intent, reporter);
            const proof = self.hybrid;
            if (proof.mldsa87 == null or !std.meta.eql(proof.identity, intent.plan.identity.legacy()) or
                proof.reporter_incarnation != reporter or proof.replica_id != intent.plan.replica_id or
                proof.root_generation != generation) return error.Forbidden;
            if (public) |verifier| {
                proof.verifyPq(verifier, logical) catch return error.Forbidden;
            } else proof.verify(logical) catch return error.Forbidden;
        }

        pub fn verifyHybrid(self: Self, a: std.mem.Allocator, intent: RotationCommand, reporter: u64, generation: u64, public: *const signing.PqPublicKey) !void {
            try self.verify(a, intent, reporter, generation, public);
        }
    };
}

pub const RotationState = struct {
    request: Rotation,
    cancelled: bool = false,
    cutover: ?RotationCutover = null,
    cancel_recovery_requested: bool = false,
    // A cancellation receipt and a successor selection are mutually exclusive.
    completion: union(enum) {
        none,
        selected: RotationSelection,
        cancel_recovered: RotationCancellation,
    } = .none,

    // Admission and replay must agree on the minimum rotation decoder.
    // Recovery also needs to decode the retained predecessor. Root enrollment
    // is a separate policy and may impose a newer minimum.
    fn protocolVersion(state: *const RotationState, previous: ?*const RotationState) u16 {
        const protocol = @import("topology_protocol.zig");
        if (state.cancel_recovery_requested) return protocol.managed_file_rotation_cancel_recovery_version;
        if (state.request.local_capture or (previous != null and previous.?.request.local_capture))
            return protocol.managed_file_local_rotation_version;
        if (state.request.wrapping_key_refs != null or (previous != null and previous.?.request.wrapping_key_refs != null))
            return protocol.managed_file_received_rotation_version;
        if (state.request.live or (previous != null and previous.?.request.live))
            return protocol.managed_file_live_rotation_version;
        if (state.request.previous_selected_sequence != null) return protocol.managed_file_successive_rotation_version;
        if (state.request.confirm_selection or state.completion == .selected) return protocol.managed_file_rotation_selection_version;
        if (state.request.resume_cutover) return protocol.managed_file_rotation_resumable_version;
        if (state.cutover != null) return protocol.managed_file_rotation_cutover_pq_version;
        return protocol.managed_file_rotation_version;
    }

    fn requireHybridProofs(self: *const RotationState) !void {
        if (self.cutover) |*proof| try proofs.requireCanonicalSignature(&proof.hybrid.mldsa87);
        switch (self.completion) {
            .none => {},
            .selected => |*proof| try proofs.requireCanonicalSignature(&proof.hybrid.mldsa87),
            .cancel_recovered => |*proof| try proofs.requireCanonicalSignature(&proof.hybrid.mldsa87),
        }
    }

    pub fn selectionDigest(self: RotationState, a: std.mem.Allocator) ![32]u8 {
        if (self.completion != .selected) return error.StoreRootEnrollmentChanged;
        const encoded = try std.json.Stringify.valueAlloc(a, self, .{});
        defer a.free(encoded);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/managed-table/selected-predecessor/v1\x00");
        hash.update(encoded);
        return hash.finalResult();
    }

    const Wire = struct {
        request: Rotation,
        cancelled: bool = false,
        cutover: ?RotationCutover = null,
        selected: ?RotationSelection = null,
        cancel_recovery_requested: bool = false,
        cancel_recovered: ?RotationCancellation = null,

        fn decode(self: Wire) error{UnexpectedToken}!RotationState {
            if (self.selected != null and self.cancel_recovered != null) return error.UnexpectedToken;
            return .{
                .request = self.request,
                .cancelled = self.cancelled,
                .cutover = self.cutover,
                .cancel_recovery_requested = self.cancel_recovery_requested,
                .completion = if (self.selected) |proof| .{ .selected = proof } else if (self.cancel_recovered) |proof| .{ .cancel_recovered = proof } else .none,
            };
        }
    };

    pub fn jsonParse(a: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !RotationState {
        return (try record_reader.innerParse(Wire, a, source, options)).decode();
    }

    pub fn jsonParseFromValue(a: std.mem.Allocator, value: std.json.Value, options: std.json.ParseOptions) !RotationState {
        return (try record_reader.innerParseFromValue(Wire, a, value, options)).decode();
    }

    pub fn jsonStringify(self: RotationState, stream: anytype) @TypeOf(stream.*).Error!void {
        switch (self.completion) {
            .cancel_recovered => |proof| return stream.write(.{ .request = self.request, .cancelled = self.cancelled, .cancel_recovery_requested = self.cancel_recovery_requested, .cancel_recovered = proof }),
            .selected => |proof| return stream.write(.{ .request = self.request, .cancelled = self.cancelled, .cutover = self.cutover, .selected = proof }),
            .none => {},
        }
        if (self.cancel_recovery_requested) return stream.write(.{ .request = self.request, .cancelled = self.cancelled, .cancel_recovery_requested = true });
        if (self.cutover) |cutover| return stream.write(.{ .request = self.request, .cancelled = self.cancelled, .cutover = cutover });
        return stream.write(.{ .request = self.request, .cancelled = self.cancelled });
    }
};

pub const Command = union(enum) {
    reserve: Plan,
    reserve_offer: ReservationOffer,
    acknowledge: struct { plan: Plan, installed: Acknowledgment },
    authorize_rotation: RotationCommand,
    cancel_rotation: RotationCommand,
    request_rotation_cancel_recovery: RotationCommand,
    confirm_rotation_cancel_recovery: struct { intent: RotationCommand, proof: RotationCancellation },
    commit_rotation: struct { intent: RotationCommand, proof: RotationCutover },
    confirm_rotation_selection: struct { intent: RotationCommand, proof: RotationSelection },

    pub fn proofProtocolVersion(self: Command) ?u16 {
        if (self == .reserve_offer or self == .acknowledge)
            return RootProof.hybrid_policy.?.version();
        return self.rotationProtocolVersion();
    }

    pub fn rotationProtocolVersion(self: Command) ?u16 {
        const state = self.rotationState() orelse return null;
        return state.protocolVersion(null);
    }

    pub fn requiresAdmin(self: Command) bool {
        return self != .acknowledge and self != .commit_rotation and self != .confirm_rotation_selection and self != .confirm_rotation_cancel_recovery;
    }

    pub fn requiresLiveInstallation(self: Command) bool {
        return (self == .authorize_rotation and self.authorize_rotation.rotation.previous_selected_sequence == null) or
            (self == .commit_rotation and !self.commit_rotation.intent.rotation.resume_cutover);
    }

    pub fn plan(self: Command) Plan {
        return switch (self) {
            .reserve => |value| value,
            .reserve_offer => |offer| offer.plan,
            .acknowledge => |ack| ack.plan,
            .authorize_rotation, .cancel_rotation, .request_rotation_cancel_recovery => |rotation| rotation.plan,
            .confirm_rotation_cancel_recovery => |ack| ack.intent.plan,
            .commit_rotation => |commit| commit.intent.plan,
            .confirm_rotation_selection => |ack| ack.intent.plan,
        };
    }

    fn rotationState(self: Command) ?RotationState {
        return switch (self) {
            .authorize_rotation => |intent| .{ .request = intent.rotation },
            .cancel_rotation => |intent| .{ .request = intent.rotation, .cancelled = true },
            .request_rotation_cancel_recovery => |intent| .{ .request = intent.rotation, .cancelled = true, .cancel_recovery_requested = true },
            .confirm_rotation_cancel_recovery => |ack| .{ .request = ack.intent.rotation, .cancelled = true, .cancel_recovery_requested = true, .completion = .{ .cancel_recovered = ack.proof } },
            .commit_rotation => |commit| .{ .request = commit.intent.rotation, .cutover = commit.proof },
            .confirm_rotation_selection => |ack| .{ .request = ack.intent.rotation, .completion = .{ .selected = ack.proof } },
            else => null,
        };
    }
};

pub const Control = union(enum) { preflight: Command, observe: Command };
/// Fresh observation from the admitted replica's verified bootstrap ticket.
/// The nonce correlates a response to the caller's challenge. Authentication
/// still depends on the enrolled native proofs and secure transport.
pub const RotationObservation = struct {
    nonce: [32]u8,
    binding: [32]u8,
    cohort: [32]u8,
    reporter: u64,
    cut_term: u64,
    cut_index: u64,
    manifest_sha256: [32]u8,
};

pub const Status = struct {
    file_id: [16]u8,
    phase: enum { reserved, installed, rotation_authorized, rotation_cancelled, rotation_cancel_recovered, rotation_committed, rotation_selected },
    rotation: ?RotationObservation = null,

    pub fn nativeJsonSkipField(self: Status, comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "rotation") and self.rotation == null;
    }

    pub fn jsonStringify(self: Status, stream: anytype) @TypeOf(stream.*).Error!void {
        try enrollment.writeFields(self, stream);
    }
};

pub const max_command_bytes = 16 * 1024;
const max_record_bytes = 56 * 1024;

pub fn validateCommand(a: std.mem.Allocator, bytes: []const u8) !void {
    if (bytes.len == 0 or bytes.len > max_command_bytes) return error.CatalogCommandTooLarge;
    const parsed = try record_reader.parseFromSlice(Command, a, bytes, .{});
    defer parsed.deinit();
    const plan = parsed.value.plan();
    try plan.validate();
    // Reject incomplete proof envelopes before proposal or replay. The
    // transaction still authenticates them against the enrolled verifier.
    switch (parsed.value) {
        .reserve_offer => |*offer| try proofs.validateSignatureEncoding(&offer.mldsa87),
        .acknowledge => |*ack| try proofs.validateSignatureEncoding(&ack.installed.mldsa87),
        else => if (parsed.value.rotationState()) |state| {
            try state.request.validate(plan);
            try state.requireHybridProofs();
        },
    }
}

pub const Entry = struct {
    plan: Plan,
    installed: ?Acknowledgment,
    rotation: ?RotationState = null,
    previous_selection: ?RotationState = null,

    pub fn jsonStringify(self: Entry, stream: anytype) @TypeOf(stream.*).Error!void {
        if (self.previous_selection) |previous|
            return stream.write(.{ .plan = self.plan, .installed = self.installed, .rotation = self.rotation, .previous_selection = previous });
        if (self.rotation) |rotation| return stream.write(.{ .plan = self.plan, .installed = self.installed, .rotation = rotation });
        return stream.write(.{ .plan = self.plan, .installed = self.installed });
    }

    fn validateRotation(self: Entry, a: std.mem.Allocator) !void {
        const rotation = self.rotation orelse {
            if (self.previous_selection != null) return error.StoreRootEnrollmentChanged;
            return;
        };
        const installed = self.installed orelse return error.StoreRootEnrollmentChanged;
        try self.verifyRotationState(a, rotation, null);
        const predecessor = if (self.previous_selection) |previous| digest: {
            try self.verifyRotationState(a, previous, null);
            if (previous.completion != .selected or (previous.request.live and !rotation.request.live) or
                rotation.request.previous_selected_sequence != previous.request.sequence or
                rotation.request.cut_index < previous.request.cut_index or rotation.request.cut_term < previous.request.cut_term or
                (rotation.request.cut_index == previous.request.cut_index and
                    (rotation.request.cut_term != previous.request.cut_term or
                        !std.crypto.timing_safe.eql([32]u8, rotation.request.manifest_sha256, previous.request.manifest_sha256))))
                return error.StoreRootEnrollmentChanged;
            break :digest try previous.selectionDigest(a);
        } else digest: {
            if (rotation.request.previous_selected_sequence != null) return error.StoreRootEnrollmentChanged;
            break :digest installed.rotationPredecessorDigest();
        };
        if ((!rotation.cancelled or self.previous_selection != null) and
            !std.crypto.timing_safe.eql([32]u8, rotation.request.predecessor_sha256, predecessor))
            return error.StoreRootEnrollmentChanged;
    }

    fn verifyRotationState(self: Entry, a: std.mem.Allocator, rotation: RotationState, public: ?*const signing.PqPublicKey) !void {
        try rotation.request.validate(self.plan);
        const installed = self.installed orelse return error.StoreRootEnrollmentChanged;
        // Enrolled verification already decodes each signature. During a
        // structural read, check the same wire format before hashing history.
        if (public == null) try rotation.requireHybridProofs();
        if (rotation.cancel_recovery_requested and (!rotation.cancelled or !rotation.request.live))
            return error.StoreRootEnrollmentChanged;
        if (rotation.completion == .cancel_recovered) {
            const proof = rotation.completion.cancel_recovered;
            if (!rotation.cancel_recovery_requested) return error.StoreRootEnrollmentChanged;
            try proof.verify(a, .{ .plan = self.plan, .rotation = rotation.request }, proof.reporter, installed.root.root_generation, public);
        }
        if (rotation.cutover) |proof| {
            if (rotation.cancelled) return error.StoreRootEnrollmentChanged;
            const reporter = if (rotation.request.resume_cutover) proof.reporter else installed.root.reporter_incarnation;
            try proof.verify(a, .{ .plan = self.plan, .rotation = rotation.request }, reporter, installed.root.root_generation, public);
        }
        if (rotation.completion == .selected) {
            const proof = rotation.completion.selected;
            if (!rotation.request.confirm_selection or rotation.cutover == null) return error.StoreRootEnrollmentChanged;
            try proof.verify(a, .{ .plan = self.plan, .rotation = rotation.request }, proof.reporter, installed.root.root_generation, public);
        }
    }

    pub fn pendingRotation(self: Entry, a: std.mem.Allocator, sequence: u64) !Rotation {
        return switch (try self.rotationDecision(a, sequence)) {
            .pending, .committed => |rotation| rotation,
            .cancelled, .superseded => error.StoreRootEnrollmentChanged,
        };
    }

    pub fn rotationDecision(self: Entry, a: std.mem.Allocator, sequence: u64) !RotationDecision {
        try self.validateRotation(a);
        const state = self.rotation orelse return error.StoreRootEnrollmentChanged;
        if (sequence == 0 or sequence > state.request.sequence) return error.StoreRootEnrollmentChanged;
        if (sequence < state.request.sequence) {
            if (self.previous_selection) |previous| {
                if (sequence == previous.request.sequence) return .{ .committed = previous.request };
                if (sequence < previous.request.sequence) return error.StoreRootEnrollmentChanged;
            }
            return .superseded;
        }
        if (state.cancelled) return .{ .cancelled = state.request };
        if (state.cutover != null) return .{ .committed = state.request };
        return .{ .pending = state.request };
    }

    pub fn committedRotation(self: Entry) ?Rotation {
        return if (self.committedState()) |state| state.request else null;
    }

    fn committedState(self: Entry) ?RotationState {
        if (self.rotation) |state| if (state.cutover != null) return state;
        return self.previous_selection;
    }

    pub fn hasRotationCutover(self: Entry) bool {
        return self.committedRotation() != null;
    }

    pub fn hasRotationSelection(self: Entry) bool {
        const state = self.rotation orelse return false;
        return state.completion == .selected;
    }

    /// Bind a local capture to the next exact reservation and authenticated
    /// predecessor. Cut coordinates and the manifest are filled after capture.
    pub fn localCaptureIntent(self: Entry, a: std.mem.Allocator, request: LocalRotationRequest, reporter: u64) !Rotation {
        try request.validate();
        const installed = self.installed orelse return error.StoreRootEnrollmentChanged;
        if (reporter == 0 or self.plan.identity.store_id != request.store_id) return error.StoreRootEnrollmentChanged;
        const digest = try Rotation.wrappingDigest(request.file_key_id, request.field_key_id);
        const refs = try RotationWrappingKeyRefs.init(request.file_key_id, request.field_key_id);
        var predecessor = self.previous_selection;
        if (self.rotation) |head| {
            if (request.sequence == head.request.sequence and head.request.local_capture and !head.cancelled) {
                try head.request.requireWrappingKeys(request.file_key_id, request.field_key_id);
                return head.request;
            }
            if ((!head.cancelled and head.completion != .selected) or (head.cancel_recovery_requested and head.completion != .cancel_recovered) or head.request.sequence == std.math.maxInt(u64) or
                request.sequence != head.request.sequence + 1) return error.StoreRootEnrollmentChanged;
            if (head.completion == .selected) predecessor = head;
        } else if (request.sequence != 1) return error.StoreRootEnrollmentChanged;
        // A verified bootstrap ticket binds the current reporter to this
        // root before provisioning necessarily refreshes its installation.
        // A first capture would fail requiresLiveInstallation at apply.
        // Wait before pinning a checkpoint. An authorized retry above and
        // a successor anchored to a selection have their own durable proof.
        if (predecessor == null and installed.root.reporter_incarnation != reporter)
            return error.ReadUnavailable;
        return .{
            .sequence = request.sequence,
            .predecessor_sha256 = if (predecessor) |selected| try selected.selectionDigest(a) else installed.rotationPredecessorDigest(),
            .cut_index = 0,
            .cut_term = 0,
            .manifest_sha256 = @splat(0),
            .wrapping_sha256 = digest,
            .resume_cutover = true,
            .confirm_selection = true,
            .previous_selected_sequence = if (predecessor) |selected| selected.request.sequence else null,
            .live = true,
            .local_capture = true,
            .wrapping_key_refs = refs,
        };
    }

    /// Resolve both inspection and conditional publication from one ticket.
    /// Commit the immutable input, including the enrolled placement and the
    /// exact predecessor. A later capture fills the cut without changing it.
    pub fn localRotationAdmission(self: Entry, a: std.mem.Allocator, request: LocalRotationRequest, reporter: u64) !struct { intent: Rotation, status: Status } {
        const intent = try self.localCaptureIntent(a, request, reporter);
        var status: Status = .{
            .file_id = self.plan.expected.file_id,
            .phase = if (intent.cut_index == 0) .installed else if (self.rotation.?.completion == .selected) .rotation_selected else if (self.rotation.?.cutover != null) .rotation_committed else .rotation_authorized,
        };
        if (request.nonce) |nonce| {
            const cohort = self.plan.cohort_digest orelse return error.StoreRootEnrollmentChanged;
            const encoded = try std.json.Stringify.valueAlloc(a, .{
                .plan = self.plan,
                .sequence = intent.sequence,
                .predecessor_sha256 = intent.predecessor_sha256,
                .wrapping_sha256 = intent.wrapping_sha256,
            }, .{});
            defer a.free(encoded);
            var digest = std.crypto.hash.sha2.Sha256.init(.{});
            digest.update("antfly/managed-replica-rotation/binding/v1\x00");
            digest.update(encoded);
            const binding = digest.finalResult();
            if (request.expected_binding) |expected| {
                if (!std.crypto.timing_safe.eql([32]u8, expected, binding))
                    return error.StoreRootEnrollmentChanged;
            }
            status.rotation = .{
                .nonce = nonce,
                .binding = binding,
                .cohort = cohort,
                .reporter = reporter,
                .cut_term = intent.cut_term,
                .cut_index = intent.cut_index,
                .manifest_sha256 = intent.manifest_sha256,
            };
        }
        return .{ .intent = intent, .status = status };
    }

    pub fn hasLiveRotation(self: Entry) bool {
        return if (self.rotation) |state| state.request.live else false;
    }

    pub fn pendingCancellationRecovery(self: Entry) ?Rotation {
        const state = self.rotation orelse return null;
        return if (state.cancel_recovery_requested and state.completion != .cancel_recovered) state.request else null;
    }

    pub fn liveRotationWork(self: Entry) ?u64 {
        const state = self.rotation orelse return null;
        if (self.pendingCancellationRecovery()) |intent| return intent.sequence;
        return if (state.request.live and !state.cancelled and state.completion != .selected) state.request.sequence else null;
    }

    pub fn rotationProtocolVersion(self: Entry) ?u16 {
        const state = if (self.rotation) |*value| value else return null;
        return state.protocolVersion(if (self.previous_selection) |*prior| prior else null);
    }

    pub fn hasHybridInstallation(self: *const Entry) bool {
        return self.installed != null;
    }

    /// Match the physical owner of an already admitted file. Callers must
    /// separately verify any new signature with the enrolled key.
    pub fn pinnedInstallation(self: *const Entry, plan: *const Plan, generation: u64) !*const Acknowledgment {
        const ack = if (self.installed) |*value| value else return error.StoreRootEnrollmentChanged;
        if (!std.meta.eql(self.plan, plan.*) or !std.meta.eql(ack.root.identity, plan.identity) or
            ack.root.authority != .raft or ack.root.authority.raft != plan.replica_id or
            ack.root.native_pin != null or ack.root.quepaxa_prefix != null or ack.root.root_generation != generation)
            return error.StoreRootEnrollmentChanged;
        try plan.expected.confirm(plan.expected.owner_binding, ack.file);
        return ack;
    }

    /// Registration after a restart may replace the acknowledgment of an
    /// unchanged file. The original acknowledgment still identifies the
    /// voters that approved publication. Authenticate both reporters with
    /// the independently enrolled key, without rewriting the archive.
    pub fn requireRetainedInstallation(self: *const Entry, prior: *const Entry, public: *const signing.PqPublicKey) !void {
        const generation = if (prior.installed) |*ack| ack.root.root_generation else return error.CheckpointActivationChanged;
        const old = prior.pinnedInstallation(&prior.plan, generation) catch return error.CheckpointActivationChanged;
        const current = self.pinnedInstallation(&prior.plan, generation) catch return error.CheckpointActivationChanged;
        if (!std.meta.eql(current.file, old.file)) return error.CheckpointActivationChanged;
        try old.verifyEnrollment(public);
        if (!std.meta.eql(old.*, current.*)) try current.verifyEnrollment(public);
        // A live rotation pins the precise predecessor signature. Normal
        // re-registration may never replace an acknowledgment it commits.
        try self.requireSnapshotRetainsRotation(prior.*);
    }

    pub fn hasHybridRotationProofs(self: Entry) bool {
        if (self.previous_selection != null) return true;
        const state = self.rotation orelse return false;
        return state.cutover != null or state.completion != .none;
    }

    pub fn verifyHybridRotationProofs(self: Entry, a: std.mem.Allocator, public: *const signing.PqPublicKey) !void {
        if (self.previous_selection) |previous| try self.verifyRotationState(a, previous, public);
        if (self.rotation) |state| try self.verifyRotationState(a, state, public);
    }

    /// Snapshots may advance past retained proof history. They must preserve
    /// the exact current commitment or prove an authenticated forward floor.
    pub fn requireSnapshotRetainsRotation(self: Entry, prior: Entry) !void {
        if (prior.hasHybridInstallation() and (!self.hasHybridInstallation() or !std.meta.eql(self.plan, prior.plan)))
            return error.InvalidMetadataSnapshot;
        const old_head = prior.rotation orelse return;
        const old_committed = prior.committedState();
        if (!old_head.request.live and old_committed == null) return;
        const new_head = self.rotation orelse return error.InvalidMetadataSnapshot;
        if (!std.meta.eql(self.plan, prior.plan) or !std.meta.eql(self.installed, prior.installed) or
            new_head.request.sequence < old_head.request.sequence or (old_head.request.live and !new_head.request.live))
            return error.InvalidMetadataSnapshot;
        if (new_head.request.sequence == old_head.request.sequence and
            (!std.meta.eql(new_head.request, old_head.request) or (old_head.cancelled and !new_head.cancelled) or
                (old_head.cancel_recovery_requested and !new_head.cancel_recovery_requested) or
                (old_head.completion == .cancel_recovered and !std.meta.eql(old_head.completion, new_head.completion))))
            return error.InvalidMetadataSnapshot;
        if (old_head.completion == .cancel_recovered and new_head.request.sequence > old_head.request.sequence) {
            if (self.previous_selection) |previous| {
                if (previous.request.sequence == old_head.request.sequence) return error.InvalidMetadataSnapshot;
            }
        }
        const old = old_committed orelse return;
        const next = self.committedState() orelse return error.InvalidMetadataSnapshot;
        if (next.request.sequence < old.request.sequence) return error.InvalidMetadataSnapshot;
        const retained = if (next.request.sequence == old.request.sequence) next else self.previous_selection orelse return error.InvalidMetadataSnapshot;
        if (retained.request.sequence < old.request.sequence) return error.InvalidMetadataSnapshot;
        if (retained.request.sequence == old.request.sequence) {
            if (!std.meta.eql(retained.request, old.request) or !std.meta.eql(retained.cutover, old.cutover) or
                (old.completion == .selected and !std.meta.eql(retained.completion, old.completion)))
                return error.InvalidMetadataSnapshot;
        } else if (retained.request.cut_index < old.request.cut_index or retained.request.cut_term < old.request.cut_term) {
            return error.InvalidMetadataSnapshot;
        }
    }

    /// Only a pending reservation can be cancelled or committed. Only an
    /// unchanged committed cutover can obtain a selection acknowledgment.
    pub fn requireRotationTransition(self: Entry, previous: Entry) !void {
        if (std.meta.eql(self.rotation, previous.rotation)) {
            if (!std.meta.eql(self.previous_selection, previous.previous_selection)) return error.StoreRootEnrollmentChanged;
            return;
        }
        var carried = previous.previous_selection;
        const next = self.rotation orelse return error.StoreRootEnrollmentChanged;
        if (next.completion == .cancel_recovered) {
            var requested = next;
            requested.completion = .none;
            if (!requested.cancel_recovery_requested or !std.meta.eql(previous.rotation, @as(?RotationState, requested)))
                return error.StoreRootEnrollmentChanged;
        } else if (next.cancel_recovery_requested) {
            const prior = previous.rotation orelse return error.StoreRootEnrollmentChanged;
            if (prior.cutover != null or prior.cancel_recovery_requested or !std.meta.eql(prior.request, next.request))
                return error.StoreRootEnrollmentChanged;
        } else if (next.completion == .selected) {
            var committed = next;
            committed.completion = .none;
            if (committed.cutover == null or !std.meta.eql(previous.rotation, @as(?RotationState, committed))) return error.StoreRootEnrollmentChanged;
        } else if (next.cancelled or next.cutover != null) {
            const prior = previous.rotation orelse return error.StoreRootEnrollmentChanged;
            if (prior.cancelled or prior.cutover != null or !std.meta.eql(prior.request, next.request)) return error.StoreRootEnrollmentChanged;
        } else {
            if (previous.rotation) |prior| {
                if ((!prior.cancelled and prior.completion != .selected) or (prior.cancel_recovery_requested and prior.completion != .cancel_recovered) or prior.request.sequence == std.math.maxInt(u64) or
                    next.request.sequence != prior.request.sequence + 1)
                    return error.StoreRootEnrollmentChanged;
                if (prior.request.live and !next.request.live) return error.StoreRootEnrollmentChanged;
                if (prior.completion == .selected) carried = prior;
            } else if (next.request.sequence != 1) return error.StoreRootEnrollmentChanged;
        }
        if (!std.meta.eql(self.previous_selection, carried) or !std.meta.eql(self.installed, previous.installed))
            return error.StoreRootEnrollmentChanged;
    }
};

/// Restore validates the row address, exact reserved owner and any retained
/// installed signature without relying on a live store or its key providers.
pub fn validateStored(a: std.mem.Allocator, group: u64, address: []const u8, bytes: []const u8) !Entry {
    if (bytes.len == 0 or bytes.len > max_record_bytes) return error.InvalidMetadataSnapshot;
    const parsed = try record_reader.parseFromSlice(Entry, a, bytes, .{});
    defer parsed.deinit();
    const entry = parsed.value;
    try entry.plan.validate();
    var buf: [192]u8 = undefined;
    if (entry.plan.group.metadata_group_id != group or !std.mem.eql(u8, address, try entry.plan.key(&buf))) return error.InvalidMetadataSnapshot;
    if (entry.installed) |ack| {
        if (!std.meta.eql(ack.root.identity, entry.plan.identity) or ack.root.authority != .raft or ack.root.native_pin != null or
            ack.root.authority.raft != entry.plan.replica_id) return error.InvalidMetadataSnapshot;
        // The first rotation commits this signature in its predecessor
        // digest, before the historical enrollment is read.
        try proofs.validateSignatureEncoding(&ack.mldsa87);
        try entry.plan.expected.confirm(entry.plan.expected.owner_binding, ack.file);
        try ack.root.verify(ack.file.installedDigest());
    }
    try entry.validateRotation(a);
    return entry;
}

pub fn read(a: std.mem.Allocator, txn: anytype, plan: Plan) !?std.json.Parsed(Entry) {
    var buf: [192]u8 = undefined;
    const bytes = txn.get(try plan.key(&buf)) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    const entry = try record_reader.parseFromSlice(Entry, a, bytes, .{ .allocate = .alloc_always });
    errdefer entry.deinit();
    if (!std.meta.eql(entry.value.plan, plan)) return error.StoreRootEnrollmentChanged;
    return entry;
}

/// Obtain the verified installed proof for an exact reservation and live
/// placement without modifying the journal.
pub fn requireInstalled(a: std.mem.Allocator, txn: anytype, plan: Plan, current: Placement, observed_registration: []const u8) !Acknowledgment {
    try plan.requirePlacement(current, a, observed_registration);
    const entry = (try read(a, txn, plan)) orelse return error.MetadataMutationOutcomeUnknown;
    defer entry.deinit();
    const installed = entry.value.installed orelse return error.MetadataMutationOutcomeUnknown;
    _ = try installed.verify(a, current, observed_registration, plan.policy_id, plan.policy_digest, plan.expected);
    return installed;
}

pub fn observeRotation(a: std.mem.Allocator, txn: anytype, command: Command, current: Placement, observed_registration: []const u8) !void {
    const plan = command.plan();
    const expected = command.rotationState().?;
    if (command.requiresLiveInstallation()) {
        _ = try requireInstalled(a, txn, plan, current, observed_registration);
    } else try plan.requirePlacement(current, a, observed_registration);
    const saved = (try read(a, txn, plan)) orelse return error.MetadataMutationOutcomeUnknown;
    defer saved.deinit();
    if (!matchesRotationCommand(saved.value, command, expected)) return error.MetadataMutationOutcomeUnknown;
}

fn matchesRotationCommand(saved: Entry, command: Command, expected: RotationState) bool {
    var state = saved.rotation orelse return false;
    switch (command) {
        .commit_rotation => if (state.completion == .selected) {
            state.completion = .none;
        },
        .confirm_rotation_selection => state.cutover = null,
        .cancel_rotation => {
            state.cancel_recovery_requested = false;
            if (state.completion == .cancel_recovered) state.completion = .none;
        },
        .request_rotation_cancel_recovery => if (state.completion == .cancel_recovered) {
            state.completion = .none;
        },
        else => {},
    }
    return std.meta.eql(state, expected);
}

/// Called within the metadata write transaction that resolved current placement
/// and enrollment. Acknowledgment may only update an existing exact plan.
pub fn apply(a: std.mem.Allocator, txn: anytype, command: Command, current: Placement, observed_registration: []const u8) !void {
    const plan = command.plan();
    try plan.requirePlacement(current, a, observed_registration);
    var previous = try read(a, txn, plan);
    defer if (previous) |*entry| entry.deinit();
    var next: Entry = if (previous) |entry| entry.value else .{ .plan = plan, .installed = null };
    switch (command) {
        .reserve, .reserve_offer => if (previous != null) return,
        .acknowledge => |ack| {
            if (previous == null) return error.StoreRootEnrollmentChanged;
            _ = try ack.installed.verify(a, current, observed_registration, plan.policy_id, plan.policy_digest, plan.expected);
            if (std.meta.eql(next.installed, @as(?Acknowledgment, ack.installed))) return;
            if (next.previous_selection != null or next.hasLiveRotation()) return error.StoreRootEnrollmentChanged;
            if (next.rotation) |pending| if (!pending.cancelled) return error.StoreRootEnrollmentChanged;
            next.installed = ack.installed;
        },
        .authorize_rotation, .cancel_rotation, .request_rotation_cancel_recovery, .confirm_rotation_cancel_recovery, .commit_rotation, .confirm_rotation_selection => {
            const installed = next.installed orelse return error.StoreRootEnrollmentChanged;
            if (command.requiresLiveInstallation())
                _ = try installed.verify(a, current, observed_registration, plan.policy_id, plan.policy_digest, plan.expected);
            var state = command.rotationState().?;
            if (matchesRotationCommand(next, command, state)) return;
            if (state.completion == .selected) {
                const proof = state.completion.selected;
                if (proof.reporter != current.reporter_incarnation) return error.StoreRootEnrollmentChanged;
                const committed = next.rotation orelse return error.StoreRootEnrollmentChanged;
                state.cutover = committed.cutover;
            }
            if (state.cutover) |proof| {
                if (proof.reporter != current.reporter_incarnation) return error.StoreRootEnrollmentChanged;
            }
            if (state.completion == .cancel_recovered) {
                const proof = state.completion.cancel_recovered;
                if (proof.reporter != current.reporter_incarnation) return error.StoreRootEnrollmentChanged;
            }
            if (command == .authorize_rotation) {
                if (next.rotation) |prior| if (prior.completion == .selected) {
                    next.previous_selection = prior;
                };
            }
            next.rotation = state;
            try next.validateRotation(a);
            try next.requireRotationTransition(previous.?.value);
        },
    }
    const bytes = try std.json.Stringify.valueAlloc(a, next, .{});
    defer a.free(bytes);
    if (bytes.len > max_record_bytes) return error.CatalogCommandTooLarge;
    var buf: [192]u8 = undefined;
    try txn.put(try plan.key(&buf), bytes);
}

test "managed table file initial cohort checks enrolled voter keys against the reservation byte budget" {
    const a = std.testing.allocator;
    const missing = try a.alloc(ReservationWork.Destination, replica_cohort.max_replicas);
    defer a.free(missing);
    const cluster = "0123456789abcdef0123456789abcdef".*;
    const work: ReservationWork = .{
        .scope = .{
            .range = .{ .metadata_incarnation = cluster, .metadata_group_id = 1, .group_id = 11, .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 11 } },
            .primary_policy = @splat(11),
            .field_policy = @splat(12),
            .definition_digest = @splat(13),
            .transition_generation = 1,
        },
        .cohort_digest = @splat(14),
        .missing = missing,
    };
    // Exercise both the binary and escaped-string encodings without
    // allocating a second copy of a maximum-size response.
    const url_prefix = "https://store/";
    var url: [birth.PointRoute.max_data_url_bytes]u8 = @splat('a');
    @memcpy(url[0..url_prefix.len], url_prefix);
    for ([_]u8{ 0xff, 0 }) |byte| {
        for (missing, 1..) |*destination, id| {
            destination.* = .{
                .slot = .{
                    .identity = .{ .metadata_incarnation = cluster, .node_id = id, .store_id = id, .root_incarnation = id, .public_key = @splat(byte), .pq_key_id = @as([32]u8, @splat(byte)) },
                    .replica_id = id,
                },
                .api_url = &url,
                .verifier = @as(signing.PqPublicKey, @splat(byte)),
            };
        }
        var buffer: [4096]u8 = undefined;
        var count = std.Io.Writer.Discarding.init(&buffer);
        try std.json.Stringify.value(work, .{}, &count.writer);
        try std.testing.expect(count.fullCount() > 512 * 1024);
        try std.testing.expect(count.fullCount() <= ReservationWork.max_bytes);
    }
}

test "managed table file acknowledgment authenticates the physical owner and current registered replica" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    try tmp.dir.writeFile(io, .{ .sub_path = "disk.json", .data =
        \\{"active":"disk","keys":[{"id":"disk","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "fields.json", .data =
        \\{"active":"field","keys":[{"id":"field","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var disk: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "disk.json", scratch) };
    var fields: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = try tmp.dir.realPathFileAlloc(io, "fields.json", scratch) };
    const seed: [32]u8 = @splat(7);
    const pubkey = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
    const identity: enrollment.Identity = .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .node_id = 3, .store_id = 5, .root_incarnation = 7, .public_key = pubkey };
    const placement: Placement = .{ .identity = identity, .group = .{ .metadata_incarnation = identity.metadata_incarnation, .metadata_group_id = 1, .group_id = 11, .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 11 } }, .replica_id = 23, .reporter_incarnation = 1, .root_generation = 2 };
    const owner_root: local.storage_db_root_signing_identity.State = .{ .root_incarnation = identity.root_incarnation, .seed = seed, .public_key = pubkey };
    const observed = try std.json.Stringify.valueAlloc(scratch, identity, .{});
    const replica = try identity.managedTableReplica(a, observed, placement.group);
    const policy: storage.Policy = .{ .id = @splat(11), .database = "test", .table = "patients", .table_id = 7, .field = "notes", .generation = 1, .catalog_epoch = 4, .read_role = "reader", .write_role = "writer", .decrypt_role = "clinician", .proof_binding = .{ .namespace = "medical", .physical_name = "table:7" } };
    const issuer = "test-issuer";
    const secret = "11111111111111111111111111111111";
    const digest = keys.managedTablePolicyDigest(try std.json.Stringify.valueAlloc(scratch, policy, .{}), issuer, null);
    const reserved = try storage.EnrollmentReservation.createForOwner(a, io, policy, issuer, null, secret, replica);
    const expected: keys.ManagedFileExpectation = .{ .owner_binding = try replica.bindFile(policy.table_id, policy.id, digest), .file_id = reserved.file_id, .installed_digest = reserved.installed_digest };
    var auth: std.atomic.Value(u64) = .init(8);
    const cfg: storage.Config = .{ .policy = policy, .issuer = issuer, .signing_secret = secret, .auth_revision = &auth, .file_keys = disk.provider(), .field_keys = fields.provider(), .replica = replica, .enrollment = .{ .reserved = reserved } };
    const path = try std.fs.path.join(scratch, &.{ std.fs.path.dirname(disk.path).?, "replica.aflite" });
    const table = try storage.Table.provision(a, io, path, cfg);
    defer table.close();
    const pq_seed: [32]u8 = @splat(19);
    const public = (try signing.MLDSA87.KeyPair.generateDeterministic(pq_seed)).public_key.toBytes();
    const pq: signing.PqIdentity = .{ .root_incarnation = identity.root_incarnation, .seed = pq_seed, .key_id = signing.pqKeyId(&public) };
    const ack = try Acknowledgment.fromOwner(a, .{ .document = table }, secret, placement, observed, policy.id, digest, expected, owner_root, &pq);
    try std.testing.expectEqual(reserved.file_id, try ack.verify(a, placement, observed, policy.id, digest, expected));
    var obsolete = placement;
    obsolete.replica_id += 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, ack.verify(a, obsolete, observed, policy.id, digest, expected));
    obsolete = placement;
    obsolete.root_generation += 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, ack.verify(a, obsolete, observed, policy.id, digest, expected));
    var forged = ack;
    forged.root.signature[0] ^= 1;
    try std.testing.expectError(error.InvalidGenerationPublication, forged.verify(a, placement, observed, policy.id, digest, expected));
    var changed = owner_root;
    changed.root_incarnation += 1;
    try std.testing.expectError(error.InvalidGenerationPublication, Acknowledgment.fromOwner(a, .{ .document = table }, secret, placement, observed, policy.id, digest, expected, changed, &pq));
    const plan: Plan = .{ .identity = identity, .group = placement.group, .replica_id = placement.replica_id, .primary_policy = @splat(17), .policy_id = policy.id, .policy_digest = digest, .expected = expected };
    {
        try std.testing.expectError(error.Forbidden, ack.verifyEnrollment(null));
        const incomplete = try std.json.Stringify.valueAlloc(scratch, .{ .root = ack.root, .file = ack.file }, .{});
        try std.testing.expectError(error.MissingField, std.json.parseFromSliceLeaky(Acknowledgment, scratch, incomplete, .{}));
        var hybrid = ack;
        try hybrid.verifyEnrollment(&public);
        try std.testing.expectError(error.Forbidden, hybrid.verifyEnrollment(null));
        const other = (try signing.MLDSA87.KeyPair.generateDeterministic(@splat(20))).public_key.toBytes();
        try std.testing.expectError(error.Forbidden, hybrid.verifyEnrollment(&other));

        const original: Entry = .{ .plan = plan, .installed = hybrid };
        var later = original;
        try later.requireRetainedInstallation(&original, &public);
        try std.testing.expectError(error.Forbidden, later.requireRetainedInstallation(&original, &other));
        later.installed.?.mldsa87[0] ^= 1;
        try std.testing.expectError(error.Forbidden, later.requireRetainedInstallation(&original, &public));
        later = original;
        later.installed.?.root.root_generation += 1;
        try std.testing.expectError(error.CheckpointActivationChanged, later.requireRetainedInstallation(&original, &public));
        later = original;
        later.installed.?.file.tag[0] ^= 1;
        try std.testing.expectError(error.CheckpointActivationChanged, later.requireRetainedInstallation(&original, &public));
        later = original;
        later.plan.replica_id += 1;
        try std.testing.expectError(error.CheckpointActivationChanged, later.requireRetainedInstallation(&original, &public));

        const assignment: OfferRequest = .{
            .scope = .{
                .range = plan.group,
                .primary_policy = plan.primary_policy,
                .field_policy = plan.policy_id,
                .definition_digest = plan.policy_digest,
                .transition_generation = 1,
            },
            .cohort_digest = @splat(8),
            .slot = .{ .identity = identity, .replica_id = plan.replica_id },
            .pq_key_id = pq.key_id,
        };
        const response = try assignment.offer(a, secret, owner_root, &pq);
        const wire = try std.json.Stringify.valueAlloc(scratch, response, .{});
        try std.testing.expect(wire.len <= max_offer_bytes);
        const decoded = try std.json.parseFromSliceLeaky(ReservationOffer, scratch, wire, .{});
        try decoded.verify(a, assignment, &public);
        try validateCommand(a, try std.json.Stringify.valueAlloc(scratch, decoded.command(), .{}));
        try std.testing.expectError(error.StoreRootEnrollmentChanged, decoded.verify(a, assignment, &other));
        var changed_registration = assignment;
        changed_registration.slot.identity.root_incarnation += 1;
        try std.testing.expectError(error.StoreRootEnrollmentChanged, decoded.verify(a, changed_registration, &public));
        const missing_signature = try std.json.Stringify.valueAlloc(scratch, .{ .plan = decoded.plan, .signature = decoded.signature }, .{});
        try std.testing.expectError(error.MissingField, std.json.parseFromSliceLeaky(ReservationOffer, scratch, missing_signature, .{}));
        try std.testing.expectError(error.Forbidden, decoded.verifyEnrollment(a, null));
        var damaged = decoded;
        damaged.mldsa87[0] ^= 1;
        try std.testing.expectError(error.Forbidden, damaged.verify(a, assignment, &public));
        changed_registration = assignment;
        changed_registration.pq_key_id = null;
        try std.testing.expect(decoded.command() == .reserve_offer);
        try std.testing.expectError(error.StoreRootEnrollmentChanged, decoded.verify(a, changed_registration, null));
        try std.testing.expectError(error.StoreRootEnrollmentChanged, changed_registration.offer(a, secret, owner_root, &pq));

        const command: Command = .{ .acknowledge = .{ .plan = plan, .installed = hybrid } };
        try std.testing.expectEqual(@import("topology_protocol.zig").managed_file_installation_pq_version, command.proofProtocolVersion().?);
        try validateCommand(a, try std.json.Stringify.valueAlloc(scratch, command, .{}));
        const retained: Entry = .{ .plan = plan, .installed = hybrid };
        var key_buf: [192]u8 = undefined;
        const parsed = try validateStored(a, plan.group.metadata_group_id, try plan.key(&key_buf), try std.json.Stringify.valueAlloc(scratch, retained, .{}));
        try parsed.installed.?.verifyEnrollment(&public);
        var malformed_installation = retained;
        malformed_installation.installed.?.mldsa87[0] = '!';
        try std.testing.expectError(error.Forbidden, validateStored(a, plan.group.metadata_group_id, try plan.key(&key_buf), try std.json.Stringify.valueAlloc(scratch, malformed_installation, .{})));
        var malformed_command = command;
        malformed_command.acknowledge.installed.mldsa87[0] = '!';
        try std.testing.expectError(error.Forbidden, validateCommand(a, try std.json.Stringify.valueAlloc(scratch, malformed_command, .{})));
        var malformed_offer = decoded.command();
        malformed_offer.reserve_offer.mldsa87[0] = '!';
        try std.testing.expectError(error.Forbidden, validateCommand(a, try std.json.Stringify.valueAlloc(scratch, malformed_offer, .{})));
        const downgraded: Entry = .{ .plan = plan, .installed = null };
        try std.testing.expectError(error.InvalidMetadataSnapshot, downgraded.requireSnapshotRetainsRotation(parsed));

        // Reconstruct the first rotation from cold storage with no prior snapshot.
        var cohort_plan = plan;
        cohort_plan.cohort_digest = assignment.cohort_digest;
        const address = try cohort_plan.key(&key_buf);
        const group = cohort_plan.group.metadata_group_id;
        const reporter = hybrid.root.reporter_incarnation;
        const generation = hybrid.root.root_generation;
        {
            var fresh: Entry = .{ .plan = cohort_plan, .installed = hybrid };
            const local_request: LocalRotationRequest = .{
                .store_id = cohort_plan.identity.store_id,
                .sequence = 1,
                .file_key_id = "disk-next",
                .field_key_id = "fields-next",
            };
            const reopened = if (reporter == 1) @as(u64, 2) else 1;
            try std.testing.expectError(error.ReadUnavailable, fresh.localCaptureIntent(a, local_request, reopened));
            var wrong_store = local_request;
            wrong_store.store_id = if (local_request.store_id == 1) 2 else 1;
            try std.testing.expectError(error.StoreRootEnrollmentChanged, fresh.localCaptureIntent(a, wrong_store, reopened));
            var inspect = local_request;
            inspect.inspect_only = true;
            try std.testing.expectError(error.InvalidArgument, inspect.validate());
            inspect.nonce = @splat(0);
            try std.testing.expectError(error.InvalidArgument, inspect.validate());
            inspect.nonce = @splat(8);
            const preview = try fresh.localRotationAdmission(a, inspect, reporter);
            try std.testing.expectEqual(.installed, preview.status.phase);
            const observed_cut = preview.status.rotation.?;
            try std.testing.expectEqual(0, observed_cut.cut_index);
            try std.testing.expectEqualDeep(cohort_plan.cohort_digest.?, observed_cut.cohort);
            try std.testing.expectEqualDeep(inspect.nonce.?, observed_cut.nonce);
            try std.testing.expect(fresh.rotation == null);
            var publish = inspect;
            publish.inspect_only = false;
            try std.testing.expectError(error.InvalidArgument, publish.validate());
            publish.expected_binding = @splat(9);
            try std.testing.expectError(error.StoreRootEnrollmentChanged, fresh.localRotationAdmission(a, publish, reporter));
            publish.expected_binding = observed_cut.binding;
            var different_wrap = publish;
            different_wrap.file_key_id = "disk-changed";
            try std.testing.expectError(error.StoreRootEnrollmentChanged, fresh.localRotationAdmission(a, different_wrap, reporter));
            var different_cohort = fresh;
            different_cohort.plan.cohort_digest.?[0] ^= 1;
            try std.testing.expectError(error.StoreRootEnrollmentChanged, different_cohort.localRotationAdmission(a, publish, reporter));
            var captured = (try fresh.localRotationAdmission(a, publish, reporter)).intent;
            try std.testing.expectEqualDeep(preview.intent, captured);
            try std.testing.expectEqual(0, captured.cut_index);
            captured.cut_index = 3;
            captured.cut_term = 2;
            captured.manifest_sha256 = @splat(4);
            fresh.rotation = .{ .request = captured };
            try std.testing.expectEqualDeep(captured, try fresh.localCaptureIntent(a, local_request, reopened));
            inspect.nonce = @splat(6);
            inspect.expected_binding = observed_cut.binding;
            const retry = try fresh.localRotationAdmission(a, inspect, reopened);
            try std.testing.expectEqual(.rotation_authorized, retry.status.phase);
            const recovered_cut = retry.status.rotation.?;
            try std.testing.expectEqualDeep(inspect.nonce.?, recovered_cut.nonce);
            try std.testing.expectEqualDeep(observed_cut.binding, recovered_cut.binding);
            try std.testing.expectEqual(reopened, recovered_cut.reporter);
            try std.testing.expectEqual(captured.cut_index, recovered_cut.cut_index);
            try std.testing.expectEqual(captured.cut_term, recovered_cut.cut_term);
            try std.testing.expectEqualDeep(captured.manifest_sha256, recovered_cut.manifest_sha256);
        }
        {
            const installation = hybrid;
            const intent: RotationCommand = .{ .plan = cohort_plan, .rotation = .{
                .sequence = 1,
                .predecessor_sha256 = installation.rotationPredecessorDigest(),
                .cut_term = 2,
                .cut_index = 3,
                .manifest_sha256 = @splat(4),
                .wrapping_sha256 = @splat(5),
                .resume_cutover = true,
                .confirm_selection = true,
                .live = true,
            } };
            var entry: Entry = .{ .plan = cohort_plan, .installed = installation, .rotation = .{
                .request = intent.rotation,
                .cutover = try RotationCutover.signHybrid(a, intent, reporter, generation, owner_root, &pq),
            } };
            const protocol = @import("topology_protocol.zig");
            var first = intent;
            first.rotation.live = false;
            first.rotation.confirm_selection = false;
            first.rotation.resume_cutover = false;
            {
                const proof = try RotationCutover.signHybrid(a, first, reporter, generation, owner_root, &pq);
                const commit: Command = .{ .commit_rotation = .{ .intent = first, .proof = proof } };
                try validateCommand(a, try std.json.Stringify.valueAlloc(scratch, commit, .{}));
                var incomplete_commit = commit;
                incomplete_commit.commit_rotation.proof.hybrid.mldsa87 = null;
                try std.testing.expectError(error.Forbidden, validateCommand(a, try std.json.Stringify.valueAlloc(scratch, incomplete_commit, .{})));
                var replay: Entry = .{ .plan = cohort_plan, .installed = installation, .rotation = commit.rotationState() };
                const minimum = protocol.managed_file_rotation_cutover_pq_version;
                try std.testing.expectEqual(minimum, commit.rotationProtocolVersion().?);
                try std.testing.expectEqual(minimum, replay.rotationProtocolVersion().?);
                replay.previous_selection = .{ .request = intent.rotation };
                try std.testing.expectEqual(protocol.managed_file_live_rotation_version, replay.rotationProtocolVersion().?);
            }
            var incomplete_entry = entry;
            incomplete_entry.rotation.?.cutover.?.hybrid.mldsa87 = null;
            try std.testing.expectError(error.Forbidden, validateStored(a, group, address, try std.json.Stringify.valueAlloc(scratch, incomplete_entry, .{})));
            incomplete_entry = entry;
            incomplete_entry.rotation.?.cutover.?.hybrid.mldsa87.?[0] = '!';
            try std.testing.expectError(error.Forbidden, validateStored(a, group, address, try std.json.Stringify.valueAlloc(scratch, incomplete_entry, .{})));
            entry.rotation.?.completion = .{ .selected = try RotationSelection.signHybrid(a, intent, reporter, generation, owner_root, &pq) };
            const selected = try validateStored(a, group, address, try std.json.Stringify.valueAlloc(scratch, entry, .{}));
            try selected.verifyHybridRotationProofs(a, &public);
            try std.testing.expectError(error.Forbidden, selected.verifyHybridRotationProofs(a, &other));

            {
                var middle = intent;
                middle.rotation.previous_selected_sequence = intent.rotation.sequence;
                middle.rotation.sequence += 1;
                middle.rotation.predecessor_sha256 = try selected.rotation.?.selectionDigest(a);
                const pending: Entry = .{ .plan = cohort_plan, .installed = installation, .previous_selection = selected.rotation, .rotation = .{ .request = middle.rotation } };
                try pending.validateRotation(a);
                try pending.requireSnapshotRetainsRotation(selected);
                var malformed_history = pending;
                malformed_history.previous_selection.?.completion.selected.hybrid.mldsa87.?[0] = '!';
                malformed_history.rotation.?.request.predecessor_sha256 = try malformed_history.previous_selection.?.selectionDigest(a);
                try std.testing.expectError(error.Forbidden, malformed_history.validateRotation(a));
                for ([_]bool{ false, true }) |countersigned| {
                    var retained_state: RotationState = .{
                        .request = middle.rotation,
                        .cutover = try RotationCutover.signHybrid(a, middle, reporter, generation, owner_root, &pq),
                        .completion = .{ .selected = try RotationSelection.signHybrid(a, middle, reporter, generation, owner_root, &pq) },
                    };
                    if (!countersigned) retained_state.cutover.?.hybrid.mldsa87 = null;
                    var latest = middle;
                    latest.rotation.previous_selected_sequence = middle.rotation.sequence;
                    latest.rotation.sequence += 1;
                    latest.rotation.predecessor_sha256 = try retained_state.selectionDigest(a);
                    const incoming: Entry = .{ .plan = cohort_plan, .installed = installation, .previous_selection = retained_state, .rotation = .{
                        .request = latest.rotation,
                        .cutover = try RotationCutover.signHybrid(a, latest, reporter, generation, owner_root, &pq),
                    } };
                    const incoming_bytes = try std.json.Stringify.valueAlloc(scratch, incoming, .{});
                    if (countersigned) {
                        const parsed_next = try validateStored(a, group, address, incoming_bytes);
                        try parsed_next.verifyHybridRotationProofs(a, &public);
                        try parsed_next.requireSnapshotRetainsRotation(selected);
                    } else {
                        try std.testing.expectError(error.Forbidden, validateStored(a, group, address, incoming_bytes));
                    }
                }
            }

            entry.rotation = .{
                .request = intent.rotation,
                .cancelled = true,
                .cancel_recovery_requested = true,
                .completion = .{ .cancel_recovered = try RotationCancellation.signHybrid(a, intent, reporter, generation, owner_root, &pq) },
            };
            incomplete_entry = entry;
            incomplete_entry.rotation.?.completion.cancel_recovered.hybrid.mldsa87 = null;
            const cancelled = try std.json.Stringify.valueAlloc(scratch, incomplete_entry, .{});
            try std.testing.expectError(error.Forbidden, validateStored(a, group, address, cancelled));
            incomplete_entry = entry;
            incomplete_entry.rotation.?.completion.cancel_recovered.hybrid.mldsa87.?[0] = '!';
            try std.testing.expectError(error.Forbidden, validateStored(a, group, address, try std.json.Stringify.valueAlloc(scratch, incomplete_entry, .{})));
            const recovered = try validateStored(a, group, address, try std.json.Stringify.valueAlloc(scratch, entry, .{}));
            try recovered.verifyHybridRotationProofs(a, &public);
        }
        hybrid.mldsa87[0] ^= 1;
        try std.testing.expectError(error.Forbidden, hybrid.verifyEnrollment(&public));
    }
    const journal_path = try std.fs.path.joinZ(scratch, &.{ std.fs.path.dirname(disk.path).?, "metadata" });
    {
        var journal = try local.storage_docstore.DocStore.open(a, journal_path, .{});
        defer journal.close();
        var txn = try journal.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectError(error.StoreRootEnrollmentChanged, apply(a, &txn, .{ .acknowledge = .{ .plan = plan, .installed = ack } }, placement, observed));
        try apply(a, &txn, .{ .reserve = plan }, placement, observed);
        try apply(a, &txn, .{ .reserve = plan }, placement, observed);
        try txn.commit();
    }
    {
        var journal = try local.storage_docstore.DocStore.open(a, journal_path, .{});
        defer journal.close();
        var txn = try journal.beginWriteTxn();
        errdefer txn.abort();
        var other_plan = plan;
        other_plan.expected.file_id[0] ^= 1;
        try std.testing.expectError(error.StoreRootEnrollmentChanged, apply(a, &txn, .{ .reserve = other_plan }, placement, observed));
        const pending = (try read(a, &txn, plan)).?;
        defer pending.deinit();
        try std.testing.expect(pending.value.installed == null);
        try std.testing.expectError(error.MetadataMutationOutcomeUnknown, requireInstalled(a, &txn, plan, placement, observed));
        try std.testing.expectError(error.InvalidGenerationPublication, apply(a, &txn, .{ .acknowledge = .{ .plan = plan, .installed = forged } }, placement, observed));
        try apply(a, &txn, .{ .acknowledge = .{ .plan = plan, .installed = ack } }, placement, observed);
        try apply(a, &txn, .{ .acknowledge = .{ .plan = plan, .installed = ack } }, placement, observed);
        try txn.commit();
    }
    {
        var journal = try local.storage_docstore.DocStore.open(a, journal_path, .{});
        defer journal.close();
        var txn = try journal.beginReadTxn();
        defer txn.abort();
        const restored = (try read(a, &txn, plan)).?;
        defer restored.deinit();
        try std.testing.expect(std.meta.eql(ack, restored.value.installed.?));
        try std.testing.expect(std.meta.eql(ack, try requireInstalled(a, &txn, plan, placement, observed)));
        var stale = placement;
        stale.reporter_incarnation += 1;
        try std.testing.expectError(error.StoreRootEnrollmentChanged, requireInstalled(a, &txn, plan, stale, observed));
    }
    try tmp.dir.deleteFile(io, "fields.json");
    try std.testing.expectError(error.Unavailable, Acknowledgment.fromOwner(a, .{ .document = table }, secret, placement, observed, policy.id, digest, expected, owner_root, &pq));
}
