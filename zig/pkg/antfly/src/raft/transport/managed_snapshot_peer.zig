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

//! Per-transfer possession of the enrolled store keys and the group transfer key.
//! The generation commits the whole v2 manifest, including its payload digest.
const std = @import("std");
const local = @import("antfly_local_sources");
const http = @import("http_common.zig");
const enrollment = @import("../../metadata/store_root_enrollment.zig");
const generation = @import("snapshot_transfer.zig");
const protocol = @import("../../common/data_raft_protocol.zig");
const record = local.common_secret_record;
const signing = local.storage_db_root_signing_identity;
const A = std.mem.Allocator;
const SnapshotMetadata = @import("raft_engine").core.types.SnapshotMetadata;
pub const path = "/raft/v2/snapshot-managed-capability";
pub const grant_header = "x-antfly-raft-managed-snapshot-grant";
pub const read_grant_header = "x-antfly-raft-managed-snapshot-reader";
const artifact_prefix = "managed-79-";
const cohort_artifact_prefix = "cohort-v1-";

pub const ArtifactId = [artifact_prefix.len + generation.generation_hex_len]u8;

pub fn artifactId(id: generation.Generation) ArtifactId {
    return artifact_prefix.* ++ generation.encodeGeneration(id);
}

pub fn cohortArtifactId(id: generation.Generation) [cohort_artifact_prefix.len + generation.generation_hex_len]u8 {
    return cohort_artifact_prefix.* ++ generation.encodeGeneration(id);
}

pub fn isCohortArtifact(id: []const u8) bool {
    return std.mem.startsWith(u8, id, cohort_artifact_prefix);
}

pub fn reservesArtifactId(id: []const u8) bool {
    return isCohortArtifact(id) or std.mem.startsWith(u8, id, artifact_prefix);
}

pub fn isArtifactId(id: []const u8) bool {
    if (id.len != @sizeOf(ArtifactId) or !std.mem.startsWith(u8, id, artifact_prefix)) return false;
    for (id[artifact_prefix.len..]) |digit| switch (digit) {
        '0'...'9', 'a'...'f' => {},
        else => return false,
    };
    return true;
}

/// The prefix is reserved even for malformed operator input. A broken pin
/// cannot fall through to the legacy reader or initialize a plaintext WAL.
pub fn requireBootstrapStorage(rec: @import("../storage/catalog.zig").ReplicaRecord, encrypted_wal: bool) !void {
    const locator = rec.snapshot_bootstrap orelse return;
    if (isCohortArtifact(locator.snapshot_id)) return error.ManagedSnapshotPeerRejected;
    if (!std.mem.startsWith(u8, locator.snapshot_id, artifact_prefix)) return;
    const id = try artifactGeneration(locator.snapshot_id);
    if (std.mem.allEqual(u8, &id, 0) or rec.bootstrap_mode != .fetch_snapshot or rec.backup_restore_bootstrap != null or
        rec.initial_fk_root_generation != 0 or !local.common_group_ids.isDataGroupId(rec.group_id) or
        rec.local_node_id == 0 or rec.replica_id == 0 or locator.term == 0 or locator.from_node_id == 0 or locator.from_node_id == rec.local_node_id or
        locator.effectiveFormat() != .chunked_manifest_v2) return error.ManagedSnapshotPeerRejected;
    const uri = std.Uri.parse(locator.uri) catch return error.ManagedSnapshotPeerRejected;
    if ((!std.mem.eql(u8, uri.scheme, "http") and !std.mem.eql(u8, uri.scheme, "https")) or uri.host == null or
        uri.user != null or uri.password != null or uri.query != null or uri.fragment != null) return error.ManagedSnapshotPeerRejected;
    const fetch_path = switch (uri.path) {
        .raw => |bytes| bytes,
        .percent_encoded => |bytes| bytes,
    };
    const expected = "/raft/v2/snapshot/fetch/".* ++ artifactId(id);
    if (!std.mem.eql(u8, fetch_path, &expected)) return error.ManagedSnapshotPeerRejected;
    if (!encrypted_wal) return error.ManagedPrimaryKeyPolicyUnavailable;
}

pub fn artifactGeneration(id: []const u8) !generation.Generation {
    if (!isArtifactId(id)) return error.ManagedSnapshotPeerRejected;
    return generation.decodeGeneration(id[artifact_prefix.len..]) catch error.ManagedSnapshotPeerRejected;
}

pub fn cohortArtifactGeneration(id: []const u8) !generation.Generation {
    if (!isCohortArtifact(id)) return error.ManagedSnapshotPeerRejected;
    const decoded = generation.decodeGeneration(id[cohort_artifact_prefix.len..]) catch return error.ManagedSnapshotPeerRejected;
    if (!std.mem.eql(u8, id, &cohortArtifactId(decoded))) return error.ManagedSnapshotPeerRejected;
    return decoded;
}

pub const PublishedManifest = struct {
    /// Snapshot membership arrays borrow the open checkpoint's metadata.
    manifest: generation.Manifest,
    id: generation.Generation,
};

/// Derive the metadata locator generation from the authenticated WAL inode.
/// The portable payload is already encrypted with the group transfer key.
pub fn describeCheckpoint(a: A, checkpoint: *const @import("../storage/snapshot_payload_store.zig").PublishedCheckpoint, group: u64, donor: u64, max_bytes: u64, scratch: []u8, context: local.api_operation.RequestContext) !PublishedManifest {
    if (!local.common_group_ids.isDataGroupId(group) or donor == 0) return error.ManagedSnapshotPeerRejected;
    const size = checkpoint.receipt.payload_len;
    if (size == 0 or size > max_bytes) return error.SnapshotTooLarge;
    if (scratch.len < local.storage_encrypted_backup.magic.len) return error.InvalidSnapshotChunkSize;
    try context.ensureActive();
    const reader = try checkpoint.reader(a, context);
    defer reader.deinit();
    var payload_hash = std.crypto.hash.sha2.Sha256.init(.{});
    var pos: u64 = 0;
    while (pos < size) {
        const part = scratch[0..@min(size - pos, scratch.len)];
        reader.interface.readSliceAll(part) catch |err| return reader.failure orelse err;
        if (pos == 0 and !protected(part)) return error.ManagedSnapshotPeerRejected;
        payload_hash.update(part);
        pos += part.len;
    }
    try reader.finish();
    return checkpointManifest(a, group, donor, checkpoint.metadata, size, payload_hash.finalResult());
}

pub fn checkpointManifest(a: A, group: u64, donor: u64, metadata: SnapshotMetadata, size: u64, payload_digest: [32]u8) !PublishedManifest {
    const manifest: generation.Manifest = .{ .group_id = group, .from = 0, .to = donor, .request_term = 0, .metadata = metadata, .data_len = size, .digest = payload_digest };
    const encoded = try generation.encode(a, manifest);
    defer a.free(encoded);
    return .{ .manifest = manifest, .id = try generation.generationFromEncodedManifest(encoded) };
}

pub const limit = 4096;
const Signature = [64]u8;

pub const Role = enum { source, recipient };
pub const CheckpointCut = struct { metadata: SnapshotMetadata, leader_term: u64 };

pub const Transfer = struct {
    group: u64,
    from: u64,
    to: u64,
    generation: generation.Generation,
    bootstrap_read: bool = false,
    bootstrap_term: u64 = 0,
    cohort: ?[32]u8 = null,

    /// Earlier enrolled upload peers use a strict JSON decoder.
    pub fn jsonStringify(self: Transfer, stream: anytype) !void {
        try stream.beginObject();
        inline for (.{ "group", "from", "to", "generation" }) |field| {
            try stream.objectField(field);
            try stream.write(@field(self, field));
        }
        if (self.bootstrap_read) {
            try stream.objectField("bootstrap_read");
            try stream.write(true);
        }
        if (self.bootstrap_read or self.cohort != null) {
            try stream.objectField("bootstrap_term");
            try stream.write(self.bootstrap_term);
        }
        if (self.cohort) |commitment| {
            try stream.objectField("cohort");
            try stream.write(commitment);
        }
        try stream.endObject();
    }

    fn initiator(self: Transfer) Role {
        return if (self.bootstrap_read) .recipient else .source;
    }
    fn responder(self: Transfer) Role {
        return if (self.bootstrap_read) .source else .recipient;
    }

    fn isCohortProbe(self: Transfer) bool {
        return self.cohort != null and !self.bootstrap_read;
    }

    fn validate(self: Transfer) !void {
        if ((self.bootstrap_read or self.cohort != null) != (self.bootstrap_term != 0) or !local.common_group_ids.isDataGroupId(self.group) or self.from == 0 or self.to == 0 or self.from == self.to or
            std.mem.allEqual(u8, &self.generation, 0)) return error.InvalidSnapshotRetention;
        if (self.cohort) |commitment| if (std.mem.allEqual(u8, &commitment, 0)) return error.InvalidSnapshotRetention;
    }
};

/// Resolved independently at both nodes using their current metadata authority.
/// The caller owns the keyring path and clears its copy of the signing seed.
pub const Access = struct {
    source: enrollment.Identity,
    recipient: enrollment.Identity,
    membership: [32]u8,
    keyring: local.common_config.primary_key_policy.SnapshotRegistry.ResolvedSnapshot,
    root: signing.State,
    io: std.Io,

    pub fn deinit(self: *Access, a: A) void {
        std.crypto.secureZero(u8, &self.root.seed);
        self.keyring.deinit(a);
    }
    fn requireCheckpoint(self: *const Access, cut: CheckpointCut) !void {
        const metadata = cut.metadata;
        const conf = metadata.conf_state;
        if (metadata.index == 0 or metadata.term == 0 or metadata.term > cut.leader_term or
            conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners.len != 0 or conf.learners_next.len != 0 or
            !std.mem.eql(u8, &self.membership, &try membershipDigest(conf.voters, cut.leader_term))) return error.ManagedSnapshotPeerRejected;
    }

    fn identity(self: *const Access, t: Transfer, role: Role) ![32]u8 {
        try t.validate();
        const signer = if (role == .source) self.source else self.recipient;
        if (!std.mem.eql(u8, &self.source.metadata_incarnation, &self.recipient.metadata_incarnation) or
            self.source.node_id != t.from or self.recipient.node_id != t.to or self.source.store_id == self.recipient.store_id or
            signer.root_incarnation != self.root.root_incarnation or !std.mem.eql(u8, &signer.public_key, &self.root.public_key) or
            std.mem.allEqual(u8, &self.keyring.scope, 0)) return error.InvalidPrimaryKeyPolicyBinding;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/raft/managed-snapshot-peer/nrsp4/v1");
        var fields: [10]u8 = undefined;
        std.mem.writeInt(u64, fields[0..8], t.group, .big);
        std.mem.writeInt(u16, fields[8..10], protocol.native_managed_snapshot_protocol_version, .big);
        hash.update(&fields);
        if (t.bootstrap_read or t.isCohortProbe()) {
            hash.update(if (t.bootstrap_read) "bootstrap-read" else "fixed-cohort-capability");
            var term: [8]u8 = undefined;
            std.mem.writeInt(u64, &term, t.bootstrap_term, .big);
            hash.update(&term);
        }
        if (t.cohort) |commitment| {
            hash.update("fixed-cohort-checkpoint");
            hash.update(&commitment);
        }
        hash.update(&try self.source.digest());
        hash.update(&try self.recipient.digest());
        hash.update(&self.membership);
        hash.update(&self.keyring.scope);
        hash.update(&t.generation);
        return hash.finalResult();
    }
};

/// Every resolve checks current membership, administrative enrollment and the
/// group decoder floor. Never cache a result across a network round trip.
pub const Authority = struct {
    local_node_id: u64 = 0,
    open_checkpoint: ?*const fn (*anyopaque, A, Transfer) anyerror!@import("../storage/snapshot_payload_store.zig").PublishedCheckpoint = null,
    ptr: *anyopaque,
    requires_protection: *const fn (*anyopaque, u64) anyerror!bool,
    // Registered data nodes can enforce table policy before credentials exist.
    resolve: ?*const fn (*anyopaque, A, Transfer, Role) anyerror!Access = null,
    resolve_cohort: ?*const fn (*anyopaque, A, Transfer, Role) anyerror!Access = null,

    pub fn withCredentials(candidate: ?Authority) ?Authority {
        const authority = candidate orelse return null;
        return if (authority.resolve != null or authority.resolve_cohort != null) authority else null;
    }

    fn resolveAccess(self: Authority, a: A, transfer: Transfer, role: Role) !Access {
        const get = (if (transfer.cohort == null) self.resolve else self.resolve_cohort) orelse return error.SnapshotTransferProtocolUpgradeRequired;
        return get(self.ptr, a, transfer, role);
    }

    pub const Answer = struct { body: []u8, read: ?Transfer = null };
    pub fn requireDonorCheckpoint(self: Authority, a: A, t: Transfer, metadata: SnapshotMetadata) !void {
        var access = try self.resolveAccess(a, t, .source);
        defer access.deinit(a);
        _ = try access.identity(t, .source);
        try access.requireCheckpoint(.{ .metadata = metadata, .leader_term = t.bootstrap_term });
    }

    pub fn respond(self: Authority, a: A, bytes: []const u8) !Answer {
        if (bytes.len > limit) return error.RequestTooLarge;
        var offer = try std.json.parseFromSlice(Offer, a, bytes, .{ .ignore_unknown_fields = false, .max_value_len = limit });
        defer offer.deinit();
        const t = offer.value.transfer;
        try t.validate();
        if (offer.value.version != protocol.native_managed_snapshot_protocol_version or offer.value.capsule.len > 768) return error.SnapshotTransferProtocolUpgradeRequired;
        var access = try self.resolveAccess(a, t, t.responder());
        defer access.deinit(a);
        const scope = try access.identity(t, t.responder());
        try verify(if (t.bootstrap_read) access.recipient.public_key else access.source.public_key, "offer", scope, offer.value.capsule, offer.value.signature);
        var ring = local.common_secret_keyring.Keyring{ .alloc = a, .io = access.io, .path = access.keyring.keyring_path };
        const name = std.fmt.bytesToHex(scope, .lower);
        var challenge = try record.open(a, ring.provider(), capsuleIdentity(&name), offer.value.capsule);
        defer challenge.deinit(a);
        if (challenge.bytes.len != 32) return error.InvalidSnapshotRetention;
        const accepted = try access.root.sign(&digest("accept", scope, challenge.bytes));
        if (t.bootstrap_read) {
            // Only an enrolled reader that supplied a valid transfer-key capsule
            // can obtain the donor's countersignature for this generation.
            return .{ .body = try a.dupe(u8, &(accepted ++ try access.root.sign(&digest("serve", scope, "")))), .read = t };
        }
        return .{ .body = try a.dupe(u8, &accepted) };
    }

    pub fn negotiate(self: Authority, a: A, executor: http.RequestExecutor, uri: []const u8, t: Transfer, cut: CheckpointCut, timeout_ms: u32, cancellation: *const http.RequestCancellation) !Signature {
        if (t.bootstrap_read or t.isCohortProbe()) return error.ManagedSnapshotPeerRejected;
        return (try self.negotiateProof(a, executor, uri, t, cut, timeout_ms, cancellation)).signature;
    }

    /// Prove that this exact voter can decode the cohort snapshot protocol and
    /// open a capsule with the current transfer key. No artifact needs to be
    /// present and the probe can never authorize reading or writing one.
    pub fn probeCohort(self: Authority, a: A, executor: http.RequestExecutor, uri: []const u8, t: Transfer, cut: CheckpointCut, timeout_ms: u32, cancellation: *const http.RequestCancellation) !void {
        if (!t.isCohortProbe() or t.bootstrap_term != cut.leader_term) return error.ManagedSnapshotPeerRejected;
        _ = try self.negotiateProof(a, executor, uri, t, cut, timeout_ms, cancellation);
    }

    const Proof = struct { signature: Signature, receipt: ?Signature };
    pub fn negotiateRead(self: Authority, a: A, executor: http.RequestExecutor, uri: []const u8, t: Transfer, timeout_ms: u32, cancellation: *const http.RequestCancellation) !ReadGrant {
        if (!t.bootstrap_read) return error.ManagedSnapshotPeerRejected;
        const proof = try self.negotiateProof(a, executor, uri, t, null, timeout_ms, cancellation);
        return ReadGrant.init(t, proof.signature, proof.receipt.?);
    }
    fn negotiateProof(self: Authority, a: A, executor: http.RequestExecutor, uri: []const u8, t: Transfer, cut: ?CheckpointCut, timeout_ms: u32, cancellation: *const http.RequestCancellation) !Proof {
        try t.validate();
        var access = try self.resolveAccess(a, t, t.initiator());
        defer access.deinit(a);
        const scope = try access.identity(t, t.initiator());
        if (cut) |checkpoint| try access.requireCheckpoint(checkpoint);
        var challenge: [32]u8 = undefined;
        defer std.crypto.secureZero(u8, &challenge);
        try access.io.randomSecure(&challenge);
        var ring = local.common_secret_keyring.Keyring{ .alloc = a, .io = access.io, .path = access.keyring.keyring_path };
        const name = std.fmt.bytesToHex(scope, .lower);
        const capsule = try record.seal(a, access.io, ring.provider(), capsuleIdentity(&name), &challenge);
        defer a.free(capsule);
        const offer: Offer = .{ .transfer = t, .version = protocol.native_managed_snapshot_protocol_version, .capsule = capsule, .signature = try access.root.sign(&digest("offer", scope, capsule)) };
        const body = try std.json.Stringify.valueAlloc(a, offer, .{});
        defer a.free(body);
        if (body.len > limit) return error.RequestTooLarge;
        var response = try executor.execute(a, .{ .method = .POST, .uri = uri, .source_node_id = if (t.bootstrap_read) t.to else t.from, .content_type = "application/json", .body = body, .timeout_ms = timeout_ms, .max_response_bytes = limit, .cancellation = cancellation });
        defer response.deinit(a);
        if (response.status == 404 or response.status == 405 or response.status == 501) return error.SnapshotTransferProtocolUpgradeRequired;
        if (response.status == 503 or response.status == 429) return error.SnapshotAdmissionBackpressure;
        const expected: usize = if (t.bootstrap_read) 128 else 64;
        if (response.status != 200 or response.body.len != expected) return error.ManagedSnapshotPeerRejected;
        try verify(if (t.bootstrap_read) access.source.public_key else access.recipient.public_key, "accept", scope, &challenge, response.body[0..64].*);
        var current = try self.resolveAccess(a, t, t.initiator());
        defer current.deinit(a);
        if (!std.mem.eql(u8, &scope, &try current.identity(t, t.initiator()))) return error.StoreRootEnrollmentChanged;
        const receipt: ?Signature = if (t.bootstrap_read) response.body[64..128].* else null;
        if (receipt) |sig| try verify(current.source.public_key, "serve", scope, "", sig);
        return .{ .signature = try current.root.sign(&digest("publish", scope, "")), .receipt = receipt };
    }

    pub fn admit(self: Authority, a: A, t: Transfer, encoded: []const u8) !void {
        return self.verifyGrant(a, t, encoded, t.responder());
    }

    /// Verify on the reader again immediately before delivering the recovered cut.
    pub fn verifyGrant(self: Authority, a: A, t: Transfer, encoded: []const u8, local_role: Role) !void {
        return self.verifyGrantAndCheckpoint(a, t, encoded, local_role, null);
    }

    pub fn verifyGrantAndCheckpoint(self: Authority, a: A, t: Transfer, encoded: []const u8, local_role: Role, cut: ?CheckpointCut) !void {
        if (t.isCohortProbe()) return error.ManagedSnapshotPeerRejected;
        const expected: usize = if (t.bootstrap_read) 256 else 128;
        if (encoded.len != expected) return error.ManagedSnapshotPeerRejected;
        var sig: Signature = undefined;
        _ = std.fmt.hexToBytes(&sig, encoded[0..128]) catch return error.ManagedSnapshotPeerRejected;
        var access = try self.resolveAccess(a, t, local_role);
        defer access.deinit(a);
        const scope = try access.identity(t, local_role);
        if (cut) |checkpoint| try access.requireCheckpoint(checkpoint);
        try verify(if (t.bootstrap_read) access.recipient.public_key else access.source.public_key, "publish", scope, "", sig);
        if (t.bootstrap_read) {
            _ = std.fmt.hexToBytes(&sig, encoded[128..]) catch return error.ManagedSnapshotPeerRejected;
            try verify(access.source.public_key, "serve", scope, "", sig);
        }
    }
};

pub const ReadGrant = struct {
    transfer: Transfer,
    value: [368]u8,
    const legacy_prefix_len = 48;
    const cohort_prefix_len = legacy_prefix_len + 64;
    pub const proof_len = 256;

    pub fn header(self: *const ReadGrant) []const u8 {
        return self.value[0 .. proofOffset(self.transfer) + proof_len];
    }

    pub fn proof(self: *const ReadGrant) []const u8 {
        return self.header()[proofOffset(self.transfer)..];
    }

    pub fn proofOffset(t: Transfer) usize {
        return if (t.cohort == null) legacy_prefix_len else cohort_prefix_len;
    }

    pub fn init(t: Transfer, signature: Signature, receipt: Signature) ReadGrant {
        var binding: [24]u8 = undefined;
        std.mem.writeInt(u64, binding[0..8], t.group, .big);
        std.mem.writeInt(u64, binding[8..16], t.to, .big);
        std.mem.writeInt(u64, binding[16..24], t.bootstrap_term, .big);
        var result: ReadGrant = .{ .transfer = t, .value = undefined };
        result.value[0..legacy_prefix_len].* = std.fmt.bytesToHex(binding, .lower);
        if (t.cohort) |commitment| result.value[legacy_prefix_len..cohort_prefix_len].* = std.fmt.bytesToHex(commitment, .lower);
        result.value[proofOffset(t)..][0..proof_len].* = std.fmt.bytesToHex(signature, .lower) ++ std.fmt.bytesToHex(receipt, .lower);
        return result;
    }

    pub fn transferFromHeader(bytes: []const u8, donor: u64, id: generation.Generation) !Transfer {
        if (bytes.len != legacy_prefix_len + proof_len and bytes.len != cohort_prefix_len + proof_len) return error.ManagedSnapshotPeerRejected;
        var binding: [24]u8 = undefined;
        _ = std.fmt.hexToBytes(&binding, bytes[0..legacy_prefix_len]) catch return error.ManagedSnapshotPeerRejected;
        var commitment: [32]u8 = undefined;
        if (bytes.len == cohort_prefix_len + proof_len)
            _ = std.fmt.hexToBytes(&commitment, bytes[legacy_prefix_len..cohort_prefix_len]) catch return error.ManagedSnapshotPeerRejected;
        const transfer: Transfer = .{ .group = std.mem.readInt(u64, binding[0..8], .big), .from = donor, .to = std.mem.readInt(u64, binding[8..16], .big), .generation = id, .bootstrap_read = true, .bootstrap_term = std.mem.readInt(u64, binding[16..24], .big), .cohort = if (bytes.len == cohort_prefix_len + proof_len) commitment else null };
        transfer.validate() catch return error.ManagedSnapshotPeerRejected;
        return transfer;
    }
};

/// Bind every voter and the observed leader term. Raft exposes the same
/// membership set in potentially different orders on separate processes.
pub fn membershipDigest(voters: []const u64, leader_term: u64) ![32]u8 {
    var sorted: [@import("../storage/snapshot_metadata.zig").max_members_per_set]u64 = undefined;
    if (leader_term == 0 or voters.len < 2 or voters.len > sorted.len) return error.ManagedSnapshotPeerRejected;
    @memcpy(sorted[0..voters.len], voters);
    std.mem.sort(u64, sorted[0..voters.len], {}, std.sort.asc(u64));
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update("antfly/raft/managed-peer-voters/v1");
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, leader_term, .big);
    h.update(&bytes);
    var previous: u64 = 0;
    for (sorted[0..voters.len]) |voter| {
        if (voter == previous) return error.ManagedSnapshotPeerRejected;
        std.mem.writeInt(u64, &bytes, voter, .big);
        h.update(&bytes);
        previous = voter;
    }
    return h.finalResult();
}

/// Borrow the stable assignment for this enrolled root from a single metadata
/// cut. For a bootstrap recipient, the desired record must pin this donor and
/// this exact encrypted checkpoint before either root can sign a grant.
pub fn catalogVoters(intents: []const @import("../reconciler.zig").PlacementIntent, t: Transfer, identity: enrollment.Identity) ![]const u64 {
    var assigned: ?[]const u64 = null;
    if (identity.node_id != t.from and identity.node_id != t.to) return error.InvalidPrimaryKeyPolicyBinding;
    for (intents) |intent| {
        const rec = intent.record;
        if (rec.group_id != t.group or rec.local_node_id != identity.node_id) continue;
        if (assigned != null or intent.store_id != identity.store_id or rec.replica_id == 0 or rec.initial_fk_root_generation != 0 or rec.backup_restore_bootstrap != null or
            intent.learner_node_ids.len != 0 or intent.relocation_generation != 0 or intent.relocation_source_node_id != 0 or intent.relocation_source_store_id != 0 or
            intent.relocation_applied_sequence != 0 or intent.relocation_target_sequence != 0 or intent.relocation_doc_count_watermark != 0 or intent.relocation_disk_bytes_watermark != 0 or
            intent.serving_state == .retiring or intent.serving_state == .draining) return error.InvalidPrimaryKeyPolicyBinding;
        if (t.bootstrap_read and identity.node_id == t.to) {
            const locator = rec.snapshot_bootstrap orelse return error.InvalidPrimaryKeyPolicyBinding;
            if (locator.from_node_id != t.from or locator.term != t.bootstrap_term or
                !std.mem.eql(u8, locator.snapshot_id, &artifactId(t.generation))) return error.InvalidPrimaryKeyPolicyBinding;
            try requireBootstrapStorage(rec, true);
        } else if (rec.bootstrap_mode == .fetch_snapshot or rec.snapshot_bootstrap != null) return error.InvalidPrimaryKeyPolicyBinding;
        assigned = intent.peer_node_ids;
    }
    return assigned orelse error.InvalidPrimaryKeyPolicyBinding;
}

/// A new voter has no replicated decoder floor. Its catalog-pinned bootstrap
/// term is useful only when the current leader signs the same membership and
/// generation under a durable managed floor. Existing replicas use local state.
pub fn localMembership(t: Transfer, role: Role, placements: [2][]const u64, status: @import("raft_engine").core.Status, durable_version: u16, empty_replica: bool) ![32]u8 {
    try t.validate();
    const id = if (role == .source) t.from else t.to;
    const conf = status.conf_state;
    if (status.id != id or status.group_id != t.group or conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners.len != 0 or conf.learners_next.len != 0)
        return error.ManagedSnapshotPeerRejected;
    const fresh = t.bootstrap_read and role == .recipient and empty_replica and durable_version == 0;
    const term = if (fresh) t.bootstrap_term else status.hard.current_term;
    if (fresh) {
        if (status.soft.role != .follower or (status.soft.leader_id != null and status.soft.leader_id != t.from) or
            status.hard.current_term > term or status.hard.commit_index != 0 or status.applied_index != 0 or status.last_index != 0)
            return error.ManagedSnapshotPeerRejected;
    } else {
        if (durable_version < protocol.native_managed_snapshot_protocol_version) return error.SnapshotTransferProtocolUpgradeRequired;
        if (status.soft.leader_id != t.from or (role == .source and status.soft.role != .leader) or
            (t.bootstrap_read and term != t.bootstrap_term)) return error.ManagedSnapshotPeerRejected;
    }
    const desired = placements[0];
    if (std.mem.indexOfScalar(u64, desired, t.from) == null or std.mem.indexOfScalar(u64, desired, t.to) == null)
        return error.ManagedSnapshotPeerRejected;
    const expected = try membershipDigest(desired, term);
    if (!std.mem.eql(u8, &expected, &try membershipDigest(placements[1], term))) return error.ManagedSnapshotPeerRejected;
    if (!fresh or conf.voters.len > 0) {
        if (!std.mem.eql(u8, &expected, &try membershipDigest(conf.voters, term))) return error.ManagedSnapshotPeerRejected;
    }
    return expected;
}

/// A mounted cohort already has an admitted decoder and a fixed voter set.
/// Both participants must independently observe the same elected donor.
pub fn cohortMembership(t: Transfer, role: Role, voters: []const u64, status: @import("raft_engine").core.Status) ![32]u8 {
    try t.validate();
    const conf = status.conf_state;
    if (t.cohort == null or status.group_id != t.group or status.hard.current_term != t.bootstrap_term or status.soft.leader_id != t.from or
        (if (role == .source) status.id != t.from or status.soft.role != .leader else status.id != t.to or status.soft.role != .follower) or
        conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners.len != 0 or conf.learners_next.len != 0 or
        std.mem.indexOfScalar(u64, voters, t.from) == null or std.mem.indexOfScalar(u64, voters, t.to) == null)
        return error.ManagedSnapshotPeerRejected;
    const expected = try membershipDigest(voters, t.bootstrap_term);
    if (!std.mem.eql(u8, &expected, &try membershipDigest(conf.voters, t.bootstrap_term))) return error.ManagedSnapshotPeerRejected;
    return expected;
}

const Offer = struct { transfer: Transfer, version: u16, capsule: []const u8, signature: Signature };

fn capsuleIdentity(name: []const u8) record.Identity {
    return .{ .scope = "antfly/raft/managed-peer-challenge/v1", .key = name, .revision = 1 };
}

fn digest(domain: []const u8, scope: [32]u8, bytes: []const u8) [32]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update("antfly/raft/managed-peer-proof/v1/");
    h.update(domain);
    h.update(&scope);
    h.update(bytes);
    return h.finalResult();
}

fn verify(key: [32]u8, domain: []const u8, scope: [32]u8, bytes: []const u8, sig: Signature) !void {
    const ed = std.crypto.sign.Ed25519;
    const public = try ed.PublicKey.fromBytes(key);
    ed.Signature.fromBytes(sig).verify(&digest(domain, scope, bytes), public) catch return error.ManagedSnapshotPeerRejected;
}

pub fn protected(bytes: []const u8) bool {
    return std.mem.startsWith(u8, bytes, local.storage_encrypted_backup.magic);
}
