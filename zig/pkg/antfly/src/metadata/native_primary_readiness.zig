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

//! Attest the result of pre-serving native replica preparation. Metadata
//! reconstructs the group plan and resolves each verifier from enrollment.
const std = @import("std");
const local = @import("antfly_local_sources");
const metadata = @import("api.zig");
const placement = @import("managed_primary_placement.zig");
const enrollment = @import("store_root_enrollment.zig");
const signing = local.storage_db_root_signing_identity;
const Sha384 = std.crypto.hash.sha2.Sha384;
const Base64 = std.base64.standard_no_pad;
const proof_context = "antfly/native-primary-readiness/receipt/v1";
const mount_context = "antfly/native-primary-readiness/mount/v1";
const retirement_support_context = "antfly/native-primary-retirement/support/v1";
const retirement_applied_context = "antfly/native-primary-retirement/applied/v1";
const restore_completion_context = "antfly/native-primary-restore/completion/v1";

const Purpose = union(enum) {
    prepare,
    mount: MountBinding,
    retirement_support: RetirementSupportBinding,
    retirement_applied: RetirementAppliedBinding,
    restore_completion: RestoreCompletionBinding,

    fn signatureContext(self: Purpose) []const u8 {
        return switch (self) {
            .prepare => proof_context,
            .mount => mount_context,
            .retirement_support => retirement_support_context,
            .retirement_applied => retirement_applied_context,
            .restore_completion => restore_completion_context,
        };
    }
};
pub const Digest = [Sha384.digest_length]u8;

const Member = struct {
    node_id: u64,
    store_id: u64,
    replica_id: u64,
    placement_version: u64,
    root_incarnation: u128,
    public_key: [32]u8,

    fn claim(self: Member, authority: placement.Authority, key_id: ?[32]u8) enrollment.Identity {
        return .{
            .metadata_incarnation = authority.metadata_incarnation,
            .node_id = self.node_id,
            .store_id = self.store_id,
            .root_incarnation = self.root_incarnation,
            .public_key = self.public_key,
            .pq_key_id = key_id,
        };
    }

    fn lessThan(_: void, lhs: Member, rhs: Member) bool {
        return lhs.node_id < rhs.node_id;
    }
};

const ConfirmedVerifier = struct {
    id: [32]u8,
    public: *const signing.PqPublicKey,
};

// Mount digests and voter signatures must describe the same enrolled root.
// Only the key ID survives another read from this transaction.
fn confirmedVerifier(a: std.mem.Allocator, reader: anytype, group: u64, identity: enrollment.Identity) !ConfirmedVerifier {
    var buf: [256]u8 = undefined;
    const raw = reader.get(try enrollment.key(&buf, group, identity.store_id, identity.root_incarnation)) catch |err| switch (err) {
        error.NotFound => return error.StoreRootEnrollmentChanged,
        else => return err,
    };
    const confirmed = try identity.confirmedIdentity(a, raw);
    const verifier = @import("hybrid_proof.zig").lookupVerifier(reader, group, confirmed) catch |err| switch (err) {
        error.NotFound => return error.StoreRootEnrollmentChanged,
        error.StoreRootEnrollmentChanged => return error.InvalidNativePrimaryReadiness,
        else => return err,
    };
    return .{ .id = confirmed.pq_key_id.?, .public = verifier };
}

pub const Plan = struct {
    authority: placement.Authority,
    members: []Member,
    digest: Digest,

    pub fn fromCatalog(a: std.mem.Allocator, authority: placement.Authority, catalog: *const metadata.AdminSnapshot, group: u64) !Plan {
        const first = for (catalog.placement_intents) |intent| {
            if (intent.record.group_id == group) break intent;
        } else return error.InvalidPrimaryKeyPolicyBinding;
        const native = try placement.NativePlacement.fromCatalog(authority, catalog, group, first.record.local_node_id, first.store_id);
        const selected = native.storage;
        const members = try a.alloc(Member, first.peer_node_ids.len);
        errdefer a.free(members);
        var count: usize = 0;
        for (catalog.placement_intents) |intent| {
            if (intent.record.group_id != group) continue;
            const store = for (catalog.stores) |store| {
                if (store.store_id == intent.store_id) break store;
            } else unreachable;
            if (intent.record.metadata_version == 0 or std.mem.allEqual(u8, &store.replica_root_public_key, 0))
                return error.InvalidNativePrimaryReadiness;
            members[count] = .{
                .node_id = intent.record.local_node_id,
                .store_id = intent.store_id,
                .replica_id = intent.record.replica_id,
                .placement_version = intent.record.metadata_version,
                .root_incarnation = store.replica_root_incarnation,
                .public_key = store.replica_root_public_key,
            };
            count += 1;
        }
        std.mem.sort(Member, members, {}, Member.lessThan);

        var hash = Sha384.init(.{});
        hash.update("antfly/native-primary-readiness/plan/v1\x00");
        hash.update(&authority.metadata_incarnation);
        for ([_]u64{
            authority.metadata_group_id,
            group,
            selected.namespace.table_id,
            selected.namespace.shard_id,
            selected.namespace.range_id,
            native.catalog_range_id,
            @intCast(members.len),
        }) |value| hashInt(&hash, u64, value);
        hash.update(&selected.policy_id.bytes);
        for ([_][]const u8{ native.range.start, native.range.end, native.schema_json }) |bytes| {
            hashInt(&hash, u64, @intCast(bytes.len));
            hash.update(bytes);
        }
        for (members) |member| {
            for ([_]u64{ member.node_id, member.store_id, member.replica_id, member.placement_version }) |value|
                hashInt(&hash, u64, value);
            hashInt(&hash, u128, member.root_incarnation);
            hash.update(&member.public_key);
        }
        return .{ .authority = authority, .members = members, .digest = hash.finalResult() };
    }

    pub fn deinit(self: *Plan, a: std.mem.Allocator) void {
        a.free(self.members);
        self.* = undefined;
    }

    /// Receipts are minted only after the three owners have become durable.
    pub fn signPrepared(self: *const Plan, node_id: u64, store_id: u64, root: signing.State, pq: *const signing.PqIdentity) !Receipt {
        return self.signProof(node_id, store_id, root, pq, .prepare);
    }

    pub fn signMounted(self: *const Plan, node_id: u64, store_id: u64, root: signing.State, pq: *const signing.PqIdentity, binding: MountBinding) !Receipt {
        try self.validateMount(binding);
        return self.signProof(node_id, store_id, root, pq, .{ .mount = binding });
    }

    pub fn signRetirementSupport(self: *const Plan, node_id: u64, store_id: u64, root: signing.State, pq: *const signing.PqIdentity, binding: RetirementSupportBinding) !Receipt {
        if (std.mem.allEqual(u8, &binding.intent, 0)) return error.InvalidNativePrimaryReadiness;
        try self.validateMount(binding.mount);
        return self.signProof(node_id, store_id, root, pq, .{ .retirement_support = binding });
    }

    pub fn signRetirementApplied(self: *const Plan, node_id: u64, store_id: u64, root: signing.State, pq: *const signing.PqIdentity, binding: RetirementAppliedBinding) !Receipt {
        try binding.validate();
        return self.signProof(node_id, store_id, root, pq, .{ .retirement_applied = binding });
    }

    pub fn signRestoreCompletion(self: *const Plan, node_id: u64, store_id: u64, root: signing.State, pq: *const signing.PqIdentity, binding: RestoreCompletionBinding) !Receipt {
        try binding.validate();
        return self.signProof(node_id, store_id, root, pq, .{ .restore_completion = binding });
    }

    fn signProof(self: *const Plan, node_id: u64, store_id: u64, root: signing.State, pq: *const signing.PqIdentity, purpose: Purpose) !Receipt {
        const member = self.memberForNode(node_id) orelse return error.InvalidNativePrimaryReadiness;
        if (store_id != member.store_id or root.root_incarnation != member.root_incarnation or pq.root_incarnation != member.root_incarnation or
            !std.crypto.timing_safe.eql([32]u8, root.public_key, member.public_key)) return error.InvalidNativePrimaryReadiness;
        const msg = self.message(node_id, pq.key_id, purpose);
        return Receipt.sign(node_id, root, pq, msg, purpose.signatureContext());
    }

    /// Use an authoritative metadata transaction that reads both the current
    /// plan and its enrollments. The caller can retain the returned plan digest
    /// with its activation decision. Receipt order is immaterial.
    pub fn verifyAll(self: *const Plan, a: std.mem.Allocator, reader: anytype, receipts: []const Receipt) !Digest {
        return self.verifyRoster(a, reader, receipts, .prepare);
    }

    pub fn verifyMounted(self: *const Plan, a: std.mem.Allocator, reader: anytype, proof: MountedRange) !MountPosition {
        if (!std.crypto.timing_safe.eql(Digest, self.digest, proof.plan)) return error.InvalidNativePrimaryReadiness;
        try self.validateMount(proof.binding);
        _ = try self.verifyRoster(a, reader, proof.receipts, .{ .mount = proof.binding });
        return proof.binding.position;
    }

    pub fn verifyRetirementSupport(self: *const Plan, a: std.mem.Allocator, reader: anytype, proof: RetirementSupport) !void {
        try proof.validate();
        if (!std.crypto.timing_safe.eql(Digest, self.digest, proof.plan)) return error.InvalidNativePrimaryReadiness;
        try self.validateMount(proof.binding.mount);
        _ = try self.verifyRoster(a, reader, proof.receipts, .{ .retirement_support = proof.binding });
    }

    pub fn verifyRetirementApplied(self: *const Plan, a: std.mem.Allocator, reader: anytype, proof: RetirementApplied) !void {
        try proof.validate();
        if (!std.crypto.timing_safe.eql(Digest, self.digest, proof.plan)) return error.InvalidNativePrimaryReadiness;
        _ = try self.verifyRoster(a, reader, proof.receipts, .{ .retirement_applied = proof.binding });
    }

    pub fn verifyRestoreCompletion(self: *const Plan, a: std.mem.Allocator, reader: anytype, binding: RestoreCompletionBinding, receipts: []const Receipt) !void {
        try binding.validate();
        _ = try self.verifyRoster(a, reader, receipts, .{ .restore_completion = binding });
    }

    /// The plan binds every classical root. This digest additionally binds
    /// the post-quantum verifier currently enrolled for each root.
    pub fn mountEnrollment(self: *const Plan, reader: anytype) !Digest {
        var hash = Sha384.init(.{});
        hash.update("antfly/native-primary-readiness/mount-enrollment/v1\x00");
        hash.update(&self.digest);
        for (self.members) |member| {
            var scratch: [8192]u8 = undefined;
            var fixed = std.heap.FixedBufferAllocator.init(&scratch);
            const verifier = try confirmedVerifier(fixed.allocator(), reader, self.authority.metadata_group_id, member.claim(self.authority, null));
            hash.update(&verifier.id);
        }
        return hash.finalResult();
    }

    fn validateMount(self: *const Plan, binding: MountBinding) !void {
        if (std.mem.allEqual(u8, &binding.nonce, 0) or binding.position.term == 0 or binding.position.index == 0 or
            self.memberForNode(binding.position.leader_id) == null)
            return error.InvalidNativePrimaryReadiness;
    }

    fn verifyRoster(self: *const Plan, a: std.mem.Allocator, reader: anytype, receipts: []const Receipt, purpose: Purpose) !Digest {
        if (receipts.len != self.members.len) return error.InvalidNativePrimaryReadiness;
        for (receipts, 0..) |*receipt, index| {
            for (receipts[0..index]) |*previous| {
                if (previous.node_id == receipt.node_id) return error.InvalidNativePrimaryReadiness;
            }
            const member = self.memberForNode(receipt.node_id) orelse return error.InvalidNativePrimaryReadiness;
            try self.verifyMember(a, reader, member, receipt, purpose);
        }
        return self.digest;
    }

    fn memberForNode(self: *const Plan, node_id: u64) ?*const Member {
        for (self.members) |*member| {
            if (member.node_id == node_id) return member;
        }
        return null;
    }

    fn verifyMember(self: *const Plan, a: std.mem.Allocator, reader: anytype, member: *const Member, receipt: *const Receipt, purpose: Purpose) !void {
        const msg = self.message(receipt.node_id, receipt.pq_key_id, purpose);
        const identity = member.claim(self.authority, receipt.pq_key_id);
        try receipt.verifyEnrolled(a, reader, self.authority.metadata_group_id, identity, msg, purpose.signatureContext());
    }

    fn message(self: *const Plan, node_id: u64, pq_key_id: [32]u8, purpose: Purpose) Digest {
        var hash = Sha384.init(.{});
        hash.update(purpose.signatureContext());
        hash.update("\x00");
        hash.update(&self.digest);
        hashInt(&hash, u64, node_id);
        hash.update(&pq_key_id);
        const mount: ?MountBinding = switch (purpose) {
            .prepare => null,
            .mount => |binding| binding,
            .retirement_support => |binding| blk: {
                hash.update(&binding.intent);
                break :blk binding.mount;
            },
            .retirement_applied => |binding| blk: {
                hash.update(&binding.fence.intent);
                hash.update(&binding.nonce);
                hashInt(&hash, u64, binding.fence.term);
                hashInt(&hash, u64, binding.fence.index);
                break :blk null;
            },
            .restore_completion => |binding| blk: {
                hash.update(&binding.reservation);
                hash.update(&binding.manifest_sha256);
                hash.update(&binding.shard_sha256);
                hash.update(&binding.scope);
                hash.update(&binding.logical_digest);
                for ([_]u64{ binding.rows, binding.version_floor, binding.term, binding.index }) |value|
                    hashInt(&hash, u64, value);
                break :blk null;
            },
        };
        if (mount) |binding| {
            hash.update(&binding.nonce);
            hashInt(&hash, u64, binding.position.leader_id);
            hashInt(&hash, u64, binding.position.term);
            hashInt(&hash, u64, binding.position.index);
        }
        return hash.finalResult();
    }
};

/// The plan in the signed message identifies the exact destination range
/// and enrolled voter. This binding identifies its completed archive and
/// the durable Raft entry that marked the imported scope.
pub const RestoreCompletionBinding = struct {
    reservation: Digest,
    manifest_sha256: [32]u8,
    shard_sha256: [32]u8,
    scope: [32]u8,
    logical_digest: [32]u8,
    rows: u64,
    version_floor: u64,
    term: u64,
    index: u64,

    pub fn validate(self: RestoreCompletionBinding) !void {
        if (self.term == 0 or self.index == 0 or
            std.mem.allEqual(u8, &self.reservation, 0) or std.mem.allEqual(u8, &self.manifest_sha256, 0) or
            std.mem.allEqual(u8, &self.shard_sha256, 0) or std.mem.allEqual(u8, &self.scope, 0) or
            ((self.rows == 0) != std.mem.allEqual(u8, &self.logical_digest, 0)))
            return error.InvalidNativePrimaryReadiness;
    }
};

pub const RestoreCompletionReceipt = struct {
    binding: RestoreCompletionBinding,
    proof: Receipt,
};

pub const max_prepare_request_bytes = 1024;
pub const max_receipt_bytes = 8 * 1024;
pub const prepare_timeout_ms = 5_000;

pub const PrepareRequest = struct {
    data_group: u64,
    node_id: u64,
    store_id: u64,
    plan: Digest,

    pub fn validate(self: PrepareRequest) !void {
        if (!local.common_group_ids.isDataGroupId(self.data_group) or self.node_id == 0 or self.store_id == 0 or
            std.mem.allEqual(u8, &self.plan, 0)) return error.InvalidNativePrimaryReadiness;
    }
};

pub const PreparePort = struct {
    ptr: *anyopaque,
    prepare: *const fn (*anyopaque, std.mem.Allocator, PrepareRequest, local.api_operation.RequestContext) anyerror!Receipt,
};

pub const MountPosition = struct {
    leader_id: u64,
    term: u64,
    index: u64,
};

pub const MountBinding = struct {
    nonce: [32]u8,
    position: MountPosition,
};

pub const MountRequest = struct {
    placement: PrepareRequest,
    nonce: [32]u8,

    pub fn validate(self: MountRequest) !void {
        try self.placement.validate();
        if (std.mem.allEqual(u8, &self.nonce, 0)) return error.InvalidNativePrimaryReadiness;
    }
};

pub const MountReceipt = struct {
    position: MountPosition,
    proof: Receipt,
};

pub const MountPort = struct {
    ptr: *anyopaque,
    attest_fn: *const fn (*anyopaque, std.mem.Allocator, MountRequest, local.api_operation.RequestContext) anyerror!MountReceipt,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct { attest: @FieldType(MountPort, "attest_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    pub fn attest(self: MountPort, alloc: std.mem.Allocator, request: MountRequest, context: local.api_operation.RequestContext) !MountReceipt {
        return Boundary.call("attest", self.boundary_dispatch, self.attest_fn, .{ self.ptr, alloc, request, context });
    }
};

pub const MountedRange = struct {
    data_group: u64,
    plan: Digest,
    binding: MountBinding,
    receipts: []const Receipt,

    pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(MountedRange) {
        if (bytes.len == 0 or bytes.len > max_mount_command_bytes) return error.InvalidNativePrimaryReadiness;
        const parsed = std.json.parseFromSlice(MountedRange, a, bytes, .{}) catch |err|
            return if (err == error.OutOfMemory) err else error.InvalidNativePrimaryReadiness;
        errdefer parsed.deinit();
        const proof = parsed.value;
        if (!local.common_group_ids.isDataGroupId(proof.data_group) or std.mem.allEqual(u8, &proof.plan, 0) or
            proof.receipts.len == 0 or proof.receipts.len > max_receipts or std.mem.allEqual(u8, &proof.binding.nonce, 0))
            return error.InvalidNativePrimaryReadiness;
        return parsed;
    }
};

pub const RetirementSupportRequest = struct {
    placement: PrepareRequest,
    intent: [32]u8,
    nonce: [32]u8,

    pub const max_encoded_bytes = 1536;

    pub fn validate(self: RetirementSupportRequest) !void {
        try self.placement.validate();
        if (std.mem.allEqual(u8, &self.intent, 0) or std.mem.allEqual(u8, &self.nonce, 0))
            return error.InvalidNativePrimaryReadiness;
    }
};

pub const RetirementSupportBinding = struct {
    intent: [32]u8,
    mount: MountBinding,
};

pub const RetirementSupport = struct {
    data_group: u64,
    plan: Digest,
    binding: RetirementSupportBinding,
    receipts: []const Receipt,

    pub fn validate(self: RetirementSupport) !void {
        if (!local.common_group_ids.isDataGroupId(self.data_group) or
            std.mem.allEqual(u8, &self.plan, 0) or std.mem.allEqual(u8, &self.binding.intent, 0) or
            std.mem.allEqual(u8, &self.binding.mount.nonce, 0) or self.receipts.len == 0 or self.receipts.len > max_receipts)
            return error.InvalidNativePrimaryReadiness;
    }
};

pub const RetirementFenceReceipt = struct {
    term: u64,
    index: u64,
    intent: [32]u8,

    pub fn validate(self: RetirementFenceReceipt) !void {
        if (self.term == 0 or self.index == 0 or std.mem.allEqual(u8, &self.intent, 0))
            return error.InvalidNativePrimaryReadiness;
    }
};

pub const RetirementAppliedBinding = struct {
    fence: RetirementFenceReceipt,
    nonce: [32]u8,

    fn validate(self: RetirementAppliedBinding) !void {
        try self.fence.validate();
        if (std.mem.allEqual(u8, &self.nonce, 0)) return error.InvalidNativePrimaryReadiness;
    }
};

pub const RetirementAppliedRequest = struct {
    placement: PrepareRequest,
    binding: RetirementAppliedBinding,

    pub const max_encoded_bytes = 1536;

    pub fn validate(self: RetirementAppliedRequest) !void {
        try self.placement.validate();
        try self.binding.validate();
    }
};

pub const RetirementApplied = struct {
    data_group: u64,
    plan: Digest,
    binding: RetirementAppliedBinding,
    receipts: []const Receipt,

    pub fn validate(self: RetirementApplied) !void {
        try self.binding.validate();
        if (!local.common_group_ids.isDataGroupId(self.data_group) or std.mem.allEqual(u8, &self.plan, 0) or
            self.receipts.len == 0 or self.receipts.len > max_receipts)
            return error.InvalidNativePrimaryReadiness;
    }

    pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(RetirementApplied) {
        if (bytes.len == 0 or bytes.len > max_mount_command_bytes) return error.CatalogCommandTooLarge;
        const parsed = std.json.parseFromSlice(RetirementApplied, a, bytes, .{}) catch |err|
            return if (err == error.OutOfMemory) err else error.InvalidNativePrimaryReadiness;
        errdefer parsed.deinit();
        try parsed.value.validate();
        return parsed;
    }
};

pub const RetirementAppliedPort = struct {
    ptr: *anyopaque,
    attest: *const fn (*anyopaque, std.mem.Allocator, RetirementAppliedRequest, local.api_operation.RequestContext) anyerror!Receipt,
};

pub const RetirementFencePort = struct {
    ptr: *anyopaque,
    submit: *const fn (*anyopaque, std.mem.Allocator, RetirementSupport, local.api_operation.RequestContext) anyerror!?RetirementFenceReceipt,
};

pub const RetirementSupportPort = struct {
    ptr: *anyopaque,
    attest: *const fn (*anyopaque, std.mem.Allocator, RetirementSupportRequest, local.api_operation.RequestContext) anyerror!MountReceipt,
};

pub const MountRecord = struct {
    plan: Digest,
    enrollment: Digest,
    position: MountPosition,

    const encoded_size = 120;

    pub fn encode(self: MountRecord) [encoded_size]u8 {
        var output: [encoded_size]u8 = undefined;
        output[0..48].* = self.plan;
        output[48..96].* = self.enrollment;
        std.mem.writeInt(u64, output[96..104], self.position.leader_id, .big);
        std.mem.writeInt(u64, output[104..112], self.position.term, .big);
        std.mem.writeInt(u64, output[112..120], self.position.index, .big);
        return output;
    }

    pub fn decode(bytes: []const u8) !MountRecord {
        if (bytes.len != encoded_size) return error.InvalidCatalogRecord;
        const position: MountPosition = .{
            .leader_id = std.mem.readInt(u64, bytes[96..104], .big),
            .term = std.mem.readInt(u64, bytes[104..112], .big),
            .index = std.mem.readInt(u64, bytes[112..120], .big),
        };
        if (position.leader_id == 0 or position.term == 0 or position.index == 0) return error.InvalidCatalogRecord;
        return .{ .plan = try decodeDigest(bytes[0..48]), .enrollment = try decodeDigest(bytes[48..96]), .position = position };
    }

    pub fn digest(self: MountRecord) Digest {
        var hash = Sha384.init(.{});
        hash.update("antfly/native-primary-readiness/mounted-range/v1\x00");
        hash.update(&self.encode());
        return hash.finalResult();
    }
};

pub fn mountPrefix(buf: []u8, metadata_group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_mount:{d}:", .{metadata_group});
}

pub fn mountKey(buf: []u8, metadata_group: u64, data_group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_mount:{d}:{d}", .{ metadata_group, data_group });
}

pub const max_mount_request_bytes = 2 * max_prepare_request_bytes;

pub const Receipt = struct {
    node_id: u64,
    pq_key_id: [32]u8,
    ed25519: [64]u8,
    mldsa87: [Base64.Encoder.calcSize(@sizeOf(signing.PqSignature))]u8,

    pub fn sign(node_id: u64, root: signing.State, pq: *const signing.PqIdentity, msg: Digest, context: []const u8) !Receipt {
        if (node_id == 0 or root.root_incarnation != pq.root_incarnation) return error.InvalidNativePrimaryReadiness;
        const raw = try pq.sign(&msg, context);
        var receipt: Receipt = .{ .node_id = node_id, .pq_key_id = pq.key_id, .ed25519 = try root.sign(&msg), .mldsa87 = undefined };
        _ = Base64.Encoder.encode(&receipt.mldsa87, &raw);
        return receipt;
    }

    pub fn verifyEnrolled(self: *const Receipt, a: std.mem.Allocator, reader: anytype, group: u64, identity: enrollment.Identity, msg: Digest, context: []const u8) !void {
        if (self.node_id != identity.node_id or !std.meta.eql(identity.pq_key_id, @as(?[32]u8, self.pq_key_id)))
            return error.InvalidNativePrimaryReadiness;
        const verifier = (try confirmedVerifier(a, reader, group, identity)).public;
        var signature: signing.PqSignature = undefined;
        Base64.Decoder.decode(&signature, &self.mldsa87) catch return error.InvalidNativePrimaryReadiness;
        signing.verify(identity.public_key, &msg, self.ed25519) catch return error.InvalidNativePrimaryReadiness;
        signing.verifyPq(verifier, &msg, context, &signature) catch return error.InvalidNativePrimaryReadiness;
    }
};

// Match the managed replica cohort's roster bound. The wire budget includes
// the fixed Base64 signatures and worst-case JSON encoding of the short fields.
pub const max_receipts = 255;
pub const max_command_bytes = max_receipts * 7 * 1024 + 1024;
pub const max_mount_command_bytes = max_command_bytes + 1024;

pub const Admission = struct {
    data_group: u64,
    plan: Digest,
    receipts: []const Receipt,

    pub fn parse(a: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Admission) {
        if (bytes.len == 0 or bytes.len > max_command_bytes) return error.InvalidNativePrimaryReadiness;
        const parsed = std.json.parseFromSlice(Admission, a, bytes, .{}) catch |err|
            return if (err == error.OutOfMemory) err else error.InvalidNativePrimaryReadiness;
        errdefer parsed.deinit();
        if (!local.common_group_ids.isDataGroupId(parsed.value.data_group) or
            std.mem.allEqual(u8, &parsed.value.plan, 0) or
            parsed.value.receipts.len == 0 or parsed.value.receipts.len > max_receipts)
            return error.InvalidNativePrimaryReadiness;
        return parsed;
    }
};

pub fn prefix(buf: []u8, metadata_group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:native_primary_readiness:{d}:", .{metadata_group});
}

pub fn key(buf: []u8, metadata_group: u64, data_group: u64) ![]const u8 {
    const head = try prefix(buf, metadata_group);
    const suffix = try std.fmt.bufPrint(buf[head.len..], "{d}", .{data_group});
    return buf[0 .. head.len + suffix.len];
}

pub fn decodeDigest(raw: []const u8) !Digest {
    if (raw.len != @sizeOf(Digest) or std.mem.allEqual(u8, raw, 0)) return error.InvalidCatalogRecord;
    return raw[0..@sizeOf(Digest)].*;
}

pub const TableStatus = struct {
    table_id: u64,
    transition_generation: u64,
    range_count: u32,
    pending_groups: []const u64,
    /// Publication must recheck this digest inside its write transaction.
    plan: ?Digest,

    pub fn deinit(self: *TableStatus, a: std.mem.Allocator) void {
        a.free(self.pending_groups);
        self.* = undefined;
    }
};

pub const TablePlan = struct {
    hash: Sha384,

    pub fn init(authority: placement.Authority, table_id: u64, transition_generation: u64, range_count: u64) TablePlan {
        var hash = Sha384.init(.{});
        hash.update("antfly/native-primary-readiness/table/v1\x00");
        hash.update(&authority.metadata_incarnation);
        for ([_]u64{ authority.metadata_group_id, table_id, transition_generation, range_count }) |value|
            hashInt(&hash, u64, value);
        return .{ .hash = hash };
    }

    /// Add range groups in numeric order.
    pub fn add(self: *TablePlan, group: u64, verified: Digest) void {
        hashInt(&self.hash, u64, group);
        self.hash.update(&verified);
    }

    pub fn finish(self: *TablePlan) Digest {
        return self.hash.finalResult();
    }
};

fn hashInt(hash: *Sha384, comptime T: type, value: T) void {
    var encoded: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &encoded, value, .big);
    hash.update(&encoded);
}
