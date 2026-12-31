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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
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
    if (scratch.len < local.storage_encrypted_backup.cipher_prefix_bytes) return error.InvalidSnapshotChunkSize;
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

const pq = @import("managed_checkpoint_proof.zig");
const checkpoint_grant = @import("managed_checkpoint_grant.zig");
const capability = @import("managed_checkpoint_read_capability.zig");
const checkpoint_signer = @import("managed_checkpoint_signer.zig");
pub const limit = 16 * 1024;
const capability_lifetime_ns = 10 * std.time.ns_per_min;

fn capabilityNow() !u64 {
    return std.math.cast(u64, @import("antfly_platform").time.monotonicNs()) orelse error.InvalidCheckpointCapability;
}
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
pub const CheckpointCredentials = struct {
    scope: capability.Scope,
    donor_public: pq.PublicKey,
    recipient_public: pq.PublicKey,
    root_path: []const u8,

    /// Decode the single linearizable response for the two selected roots.
    pub fn enrolledPins(a: A, bytes: []const u8) ![2]enrollment.PqPin {
        if (bytes.len == 0 or bytes.len > 16 * 1024) return error.InvalidCheckpointVerifier;
        const wire = try record_reader.parseFromSlice([2]?enrollment.PqPinWire, a, bytes, .{});
        defer wire.deinit();
        var result: [2]enrollment.PqPin = undefined;
        for (wire.value, &result) |item, *pin|
            pin.* = try (item orelse return error.InvalidCheckpointVerifier).toDomain();
        return result;
    }

    /// Check the live signing pair both before compaction and at grant time.
    /// A replacement must have its own physical root and both verifier keys.
    pub fn requireDistinctSigners(peers: [2]enrollment.Identity, pins: *const [2]enrollment.PqPin) !void {
        if (peers[0].node_id == peers[1].node_id or peers[0].store_id == peers[1].store_id or
            peers[0].root_incarnation == peers[1].root_incarnation or
            std.mem.eql(u8, &peers[0].public_key, &peers[1].public_key) or
            std.mem.eql(u8, &pins[0].key_id, &pins[1].key_id))
            return error.InvalidCheckpointVerifier;
        for (peers, pins) |peer, *pin| {
            if (peer.pq_key_id) |id| if (!std.crypto.timing_safe.eql([32]u8, id, pin.key_id)) return error.InvalidCheckpointVerifier;
        }
    }

    /// The peer order is always donor then recipient, on both sides.
    pub fn fromPins(transfer: Transfer, peers: [2]enrollment.Identity, revision: u64, pins: [2]enrollment.PqPin, key_scope: [16]u8, root_path: []const u8) !CheckpointCredentials {
        try transfer.validate();
        if ((transfer.cohort != null) != (revision != 0) or transfer.from != peers[0].node_id or transfer.to != peers[1].node_id or
            !std.meta.eql(peers[0].metadata_incarnation, peers[1].metadata_incarnation)) return error.InvalidCheckpointVerifier;
        try requireDistinctSigners(peers, &pins);
        for (&pins) |*pin| {
            if (!std.crypto.timing_safe.eql([32]u8, pin.key_id, signing.pqKeyId(&pin.public_key))) return error.InvalidCheckpointVerifier;
        }
        return .{
            .scope = .{
                .metadata_incarnation = peers[0].metadata_incarnation,
                .data_group = transfer.group,
                .policy_revision = revision,
                .leader_term = transfer.bootstrap_term,
                .cohort = transfer.cohort orelse @splat(0),
                .donor = .{ .node = peers[0].node_id, .store = peers[0].store_id, .physical_root = peers[0].root_incarnation, .key_id = pins[0].key_id },
                .recipient = .{ .node = peers[1].node_id, .store = peers[1].store_id, .physical_root = peers[1].root_incarnation, .key_id = pins[1].key_id },
                .generation = transfer.generation,
                .key_scope = key_scope,
            },
            .donor_public = pins[0].public_key,
            .recipient_public = pins[1].public_key,
            .root_path = root_path,
        };
    }

    fn context(self: *const CheckpointCredentials) checkpoint_grant.Context {
        return .{ .scope = self.scope, .donor_public = &self.donor_public, .recipient_public = &self.recipient_public };
    }
};

pub const Access = struct {
    source: enrollment.Identity,
    recipient: enrollment.Identity,
    membership: [32]u8,
    keyring: local.common_config.primary_key_policy.SnapshotRegistry.ResolvedSnapshot,
    root: signing.State,
    io: std.Io,
    checkpoint: CheckpointCredentials,
    // Directory grants share a configured transfer key across groups. Bind
    // each proof to the exact table namespace and a separate protocol domain.
    directory_namespace: ?[24]u8 = null,
    replacement: ?Replacement = null,

    fn protocolVersion(self: *const Access) u16 {
        return if (self.directory_namespace != null) protocol.raft_portable_native_snapshot_protocol_version else protocol.native_managed_snapshot_protocol_version;
    }

    pub fn deinit(self: *Access, a: A) void {
        std.crypto.secureZero(u8, &self.root.seed);
        self.keyring.deinit(a);
    }
    fn signCheckpoint(self: *const Access, a: A, transcript: pq.Transcript, output: *[pq.hybrid_size]u8) !void {
        const credentials = &self.checkpoint;
        const owner: checkpoint_signer.Owner = .{ .incarnation = self.root.root_incarnation, .classical_public_key = self.root.public_key };
        const signature = try owner.sign(a, self.io, credentials.root_path, transcript.sender_key_id, &transcript.digest(), transcript.purpose.family());
        pq.encodeHybrid(&signature, output);
    }

    fn requireCheckpoint(self: *const Access, cut: CheckpointCut) !void {
        const metadata = cut.metadata;
        const conf = metadata.conf_state;
        if (metadata.index == 0 or metadata.term == 0 or metadata.term > cut.leader_term or
            conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners_next.len != 0) return error.ManagedSnapshotPeerRejected;
        if (self.replacement) |change| {
            errdefer std.log.debug("replacement checkpoint rejected index={} term={} voters={} learners={}", .{ metadata.index, cut.leader_term, conf.voters.len, conf.learners.len });
            if (self.directory_namespace == null or !change.matches(conf.voters, conf.learners) or
                !std.mem.eql(u8, &self.membership, &try change.digest(cut.leader_term))) return error.ManagedSnapshotPeerRejected;
        } else if (conf.learners.len != 0 or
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
        if (self.directory_namespace) |namespace| {
            if (t.bootstrap_read or t.cohort != null) return error.ManagedSnapshotPeerRejected;
            // A v1 directory peer persisted only the body. Require explicit
            // agreement on carrying its sealed materialization witness too.
            hash.update("antfly/raft/directory-snapshot-peer/v2");
            hash.update(&namespace);
        } else hash.update("antfly/raft/managed-snapshot-peer/nrsp4/v1");
        var fields: [10]u8 = undefined;
        std.mem.writeInt(u64, fields[0..8], t.group, .big);
        std.mem.writeInt(u16, fields[8..10], self.protocolVersion(), .big);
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
    issuer: ?*const capability.Issuer = null,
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
        // Resolution is a fresh authority read for every negotiation and
        // chunk. An unavailable catalog cannot pronounce a credential invalid.
        var access = get(self.ptr, a, transfer, role) catch |err| switch (err) {
            error.Timeout, error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout, error.StorageReadTemporarilyUnavailable => return error.ReadUnavailable,
            else => return err,
        };
        errdefer access.deinit(a);
        const scope = &access.checkpoint.scope;
        if (transfer.cohort) |cohort| {
            if (scope.policy_revision == 0 or scope.ordinary_route != null or !std.meta.eql(cohort, scope.cohort))
                return error.CheckpointProofDowngrade;
        } else {
            if (scope.policy_revision != 0 or !std.mem.allEqual(u8, &scope.cohort, 0)) return error.ManagedSnapshotPeerRejected;
            scope.ordinary_route = try access.identity(transfer, role);
        }
        return access;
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
        var offer = try record_reader.parseFromSlice(Offer, a, bytes, .{ .ignore_unknown_fields = false, .max_value_len = limit });
        defer offer.deinit();
        const t = offer.value.transfer;
        try t.validate();
        if ((offer.value.version != protocol.native_managed_snapshot_protocol_version and offer.value.version != protocol.raft_portable_native_snapshot_protocol_version) or offer.value.capsule.len > 768) return error.SnapshotTransferProtocolUpgradeRequired;
        var access = try self.resolveAccess(a, t, t.responder());
        defer access.deinit(a);
        if (offer.value.version != access.protocolVersion()) return error.SnapshotTransferProtocolUpgradeRequired;
        const scope = try access.identity(t, t.responder());
        try verify(if (t.bootstrap_read) access.recipient.public_key else access.source.public_key, "offer", scope, offer.value.capsule, offer.value.signature);
        {
            const credentials = &access.checkpoint;
            const extension = try enrollment.decodeHex(pq.hybrid_size, offer.value.pq_offer);
            const context = credentials.context();
            if (t.bootstrap_read) {
                try context.verifyRequest(offer.value.capsule, offer.value.signature, &extension);
            } else {
                try context.verifyProbe(context.probeRequest(offer.value.capsule, offer.value.signature), &extension);
            }
        }
        var ring = local.common_secret_keyring.Keyring{ .alloc = a, .io = access.io, .path = access.keyring.keyring_path };
        const name = std.fmt.bytesToHex(scope, .lower);
        var challenge = try record.open(a, ring.provider(), capsuleIdentity(&name), offer.value.capsule);
        defer challenge.deinit(a);
        if (challenge.bytes.len != 32) return error.InvalidSnapshotRetention;
        const accepted = try access.root.sign(&digest("accept", scope, challenge.bytes));
        {
            const credentials = &access.checkpoint;
            const context = credentials.context();
            var accept_pq: [pq.hybrid_size]u8 = undefined;
            const nonce = challenge.bytes[0..32];
            if (t.bootstrap_read) {
                const issuer = self.issuer orelse return error.InvalidCheckpointCapability;
                const token = try issuer.issue(credentials.scope, try capabilityNow(), capability_lifetime_ns);
                try access.signCheckpoint(a, context.grant(nonce, &token, accepted), &accept_pq);
                const served = try access.root.sign(&digest("serve", scope, ""));
                var serve_pq: [pq.hybrid_size]u8 = undefined;
                try access.signCheckpoint(a, context.receipt(served), &serve_pq);
                return .{ .body = try std.mem.concat(a, u8, &.{ &accepted, &served, &token, &accept_pq, &serve_pq }), .read = t };
            }
            try access.signCheckpoint(a, context.probeResponse(nonce, accepted), &accept_pq);
            return .{ .body = try std.mem.concat(a, u8, &.{ &accepted, &accept_pq }) };
        }
    }

    pub fn negotiate(self: Authority, a: A, executor: http.RequestExecutor, uri: []const u8, t: Transfer, cut: CheckpointCut, timeout_ms: u32, cancellation: *const http.RequestCancellation) !UploadGrant {
        if (t.bootstrap_read or t.isCohortProbe()) return error.ManagedSnapshotPeerRejected;
        const proof = try self.negotiateProof(a, executor, uri, t, cut, timeout_ms, cancellation);
        return switch (proof) {
            .upload => |grant| grant,
            else => error.ManagedSnapshotPeerRejected,
        };
    }

    /// Prove that this exact voter can decode the cohort snapshot protocol and
    /// open a capsule with the current transfer key. No artifact needs to be
    /// present and the probe can never authorize reading or writing one.
    pub fn probeCohort(self: Authority, a: A, executor: http.RequestExecutor, uri: []const u8, t: Transfer, cut: CheckpointCut, timeout_ms: u32, cancellation: *const http.RequestCancellation) !void {
        if (!t.isCohortProbe() or t.bootstrap_term != cut.leader_term) return error.ManagedSnapshotPeerRejected;
        if (try self.negotiateProof(a, executor, uri, t, cut, timeout_ms, cancellation) != .probe) return error.ManagedSnapshotPeerRejected;
    }

    const Proof = union(enum) {
        read: ReadGrant,
        upload: UploadGrant,
        probe,
    };

    pub fn negotiateRead(self: Authority, a: A, executor: http.RequestExecutor, uri: []const u8, t: Transfer, timeout_ms: u32, cancellation: *const http.RequestCancellation) !ReadGrant {
        if (!t.bootstrap_read) return error.ManagedSnapshotPeerRejected;
        const proof = try self.negotiateProof(a, executor, uri, t, null, timeout_ms, cancellation);
        return switch (proof) {
            .read => |grant| grant,
            else => error.ManagedSnapshotPeerRejected,
        };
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
        const signed_offer = try access.root.sign(&digest("offer", scope, capsule));
        const offer_context = access.checkpoint.context();
        const transcript = if (t.bootstrap_read) offer_context.request(capsule, signed_offer) else offer_context.probeRequest(capsule, signed_offer);
        var extension: [pq.hybrid_size]u8 = undefined;
        try access.signCheckpoint(a, transcript, &extension);
        const encoded = std.fmt.bytesToHex(extension, .lower);
        const offer: Offer = .{
            .transfer = t,
            .version = access.protocolVersion(),
            .capsule = capsule,
            .signature = signed_offer,
            .pq_offer = &encoded,
        };
        const body = try std.json.Stringify.valueAlloc(a, offer, .{ .emit_null_optional_fields = false });
        defer a.free(body);
        if (body.len > limit) return error.RequestTooLarge;
        var response = try executor.execute(a, .{ .method = .POST, .uri = uri, .source_node_id = if (t.bootstrap_read) t.to else t.from, .content_type = "application/json", .body = body, .timeout_ms = timeout_ms, .max_response_bytes = limit, .cancellation = cancellation });
        defer response.deinit(a);
        if (response.status == 404 or response.status == 405 or response.status == 501) return error.SnapshotTransferProtocolUpgradeRequired;
        if (response.status == 503 or response.status == 429) return error.SnapshotAdmissionBackpressure;
        const expected: usize = if (t.bootstrap_read) 128 + @sizeOf(capability.Header) + 2 * pq.hybrid_size else 64 + pq.hybrid_size;
        if (response.status != 200 or response.body.len != expected) return error.ManagedSnapshotPeerRejected;
        try verify(if (t.bootstrap_read) access.source.public_key else access.recipient.public_key, "accept", scope, &challenge, response.body[0..64].*);
        var current = try self.resolveAccess(a, t, t.initiator());
        defer current.deinit(a);
        if (!std.mem.eql(u8, &scope, &try current.identity(t, t.initiator()))) return error.StoreRootEnrollmentChanged;
        if (!std.meta.eql(current.checkpoint.scope, access.checkpoint.scope)) return error.StoreRootEnrollmentChanged;
        const context = current.checkpoint.context();
        var publication: [pq.hybrid_size]u8 = undefined;
        if (t.bootstrap_read) {
            const receipt = response.body[64..128].*;
            try verify(current.source.public_key, "serve", scope, "", receipt);
            const token_start = 128;
            const grant_start = token_start + @sizeOf(capability.Header);
            const receipt_start = grant_start + pq.hybrid_size;
            const token = response.body[token_start..][0..@sizeOf(capability.Header)];
            try context.verifyGrant(&challenge, token, response.body[0..64].*, response.body[grant_start..receipt_start]);
            const donor_extension = response.body[receipt_start..][0..pq.hybrid_size];
            try context.verifyReceipt(receipt, donor_extension);
            const signature = try current.root.sign(&digest("publish", scope, ""));
            try current.signCheckpoint(a, context.publication(signature, &receipt, donor_extension), &publication);
            return .{ .read = ReadGrant.init(t, signature, receipt, token, donor_extension, &publication) };
        }
        try context.verifyProbe(context.probeResponse(&challenge, response.body[0..64].*), response.body[64..]);
        if (t.isCohortProbe()) return .probe;
        const signature = try current.root.sign(&digest("publish", scope, ""));
        try current.signCheckpoint(a, context.upload(signature), &publication);
        var grant: UploadGrant = undefined;
        _ = upload_codec.Encoder.encode(&grant, &(signature ++ publication));
        return .{ .upload = grant };
    }

    pub fn admit(self: Authority, a: A, t: Transfer, encoded: []const u8) !void {
        if (!t.bootstrap_read) return error.ManagedSnapshotPeerRejected;
        if (encoded.len == ReadGrant.classical_len) return error.CheckpointProofDowngrade;
        if (encoded.len != @sizeOf(capability.Header)) return error.ManagedSnapshotPeerRejected;
        var access = try self.resolveAccess(a, t, t.responder());
        defer access.deinit(a);
        _ = try access.identity(t, t.responder());
        const issuer = self.issuer orelse return error.InvalidCheckpointCapability;
        return issuer.verify(encoded, access.checkpoint.scope, try capabilityNow());
    }

    /// Verify on the reader again immediately before delivering the recovered cut.
    pub fn verifyGrant(self: Authority, a: A, t: Transfer, encoded: []const u8, local_role: Role) !void {
        return self.verifyGrantAndCheckpoint(a, t, encoded, local_role, null);
    }

    pub fn verifyGrantAndCheckpoint(self: Authority, a: A, t: Transfer, encoded: []const u8, local_role: Role, cut: ?CheckpointCut) !void {
        if (t.isCohortProbe()) return error.ManagedSnapshotPeerRejected;
        if (encoded.len == (if (t.bootstrap_read) @as(usize, ReadGrant.classical_len) else 128)) return error.CheckpointProofDowngrade;
        if (encoded.len != (if (t.bootstrap_read) @as(usize, ReadGrant.max_proof_len) else @sizeOf(UploadGrant))) return error.ManagedSnapshotPeerRejected;
        var access = try self.resolveAccess(a, t, local_role);
        defer access.deinit(a);
        const scope = try access.identity(t, local_role);
        if (cut) |checkpoint| try access.requireCheckpoint(checkpoint);
        const context = access.checkpoint.context();
        if (!t.bootstrap_read) {
            var raw: [upload_bytes]u8 = undefined;
            upload_codec.Decoder.decode(&raw, encoded) catch return error.ManagedSnapshotPeerRejected;
            try verify(access.source.public_key, "publish", scope, "", raw[0..64].*);
            return context.verifyUpload(raw[0..64].*, raw[64..]);
        }
        var sig: Signature = undefined;
        _ = std.fmt.hexToBytes(&sig, encoded[0..128]) catch return error.ManagedSnapshotPeerRejected;
        try verify(access.recipient.public_key, "publish", scope, "", sig);
        var receipt: Signature = undefined;
        _ = std.fmt.hexToBytes(&receipt, encoded[128..ReadGrant.classical_len]) catch return error.ManagedSnapshotPeerRejected;
        try verify(access.source.public_key, "serve", scope, "", receipt);
        const donor_extension = encoded[ReadGrant.classical_len..][0..pq.hybrid_size];
        try context.verifyReceipt(receipt, donor_extension);
        try context.verifyPublication(sig, &receipt, donor_extension, encoded[ReadGrant.classical_len + pq.hybrid_size ..]);
    }
};

const upload_codec = std.base64.url_safe_no_pad;
const upload_bytes = @sizeOf(Signature) + pq.hybrid_size;
pub const UploadGrant = [upload_codec.Encoder.calcSize(upload_bytes)]u8;

pub const ReadGrant = struct {
    transfer: Transfer,
    value: [cohort_prefix_len + max_proof_len]u8,
    pq_read: [cohort_prefix_len + @sizeOf(capability.Header)]u8 = undefined,
    const prefix_len = 48;
    const cohort_prefix_len = prefix_len + 64;
    pub const classical_len = 256;
    // The two countersignatures are carried through local staging and
    // cutover only. Chunk reads still send the bounded capability token.
    pub const max_proof_len = classical_len + 2 * pq.hybrid_size;

    pub const Evidence = struct {
        bytes: [max_proof_len]u8,
        len: usize,

        pub fn copy(source: []const u8) !Evidence {
            if (source.len != max_proof_len) return error.ManagedSnapshotPeerRejected;
            var evidence: Evidence = .{ .bytes = undefined, .len = source.len };
            @memcpy(evidence.bytes[0..source.len], source);
            return evidence;
        }

        pub fn slice(self: *const Evidence) []const u8 {
            return self.bytes[0..self.len];
        }
    };

    pub fn header(self: *const ReadGrant) []const u8 {
        return self.pq_read[0 .. proofOffset(self.transfer) + @sizeOf(capability.Header)];
    }

    pub fn authorization(self: *const ReadGrant) []const u8 {
        return self.value[0 .. proofOffset(self.transfer) + max_proof_len];
    }

    pub fn proof(self: *const ReadGrant) []const u8 {
        return self.authorization()[proofOffset(self.transfer)..];
    }

    pub fn proofOffset(t: Transfer) usize {
        return if (t.cohort == null) prefix_len else cohort_prefix_len;
    }

    fn init(t: Transfer, signature: Signature, receipt: Signature, token: *const capability.Header, donor: *const [pq.hybrid_size]u8, publication: *const [pq.hybrid_size]u8) ReadGrant {
        var binding: [24]u8 = undefined;
        std.mem.writeInt(u64, binding[0..8], t.group, .big);
        std.mem.writeInt(u64, binding[8..16], t.to, .big);
        std.mem.writeInt(u64, binding[16..24], t.bootstrap_term, .big);
        var result: ReadGrant = .{ .transfer = t, .value = undefined };
        result.value[0..prefix_len].* = std.fmt.bytesToHex(binding, .lower);
        if (t.cohort) |commitment| result.value[prefix_len..cohort_prefix_len].* = std.fmt.bytesToHex(commitment, .lower);
        const start = proofOffset(t);
        @memcpy(result.pq_read[0..start], result.value[0..start]);
        result.pq_read[start..][0..@sizeOf(capability.Header)].* = token.*;
        result.value[start..][0..classical_len].* = std.fmt.bytesToHex(signature, .lower) ++ std.fmt.bytesToHex(receipt, .lower);
        const extensions = result.value[start + classical_len ..];
        extensions[0..pq.hybrid_size].* = donor.*;
        extensions[pq.hybrid_size..][0..pq.hybrid_size].* = publication.*;
        return result;
    }

    pub fn transferFromHeader(bytes: []const u8, donor: u64, id: generation.Generation) !Transfer {
        const cohort_read = switch (bytes.len) {
            prefix_len + @sizeOf(capability.Header), prefix_len + max_proof_len => false,
            cohort_prefix_len + @sizeOf(capability.Header), cohort_prefix_len + max_proof_len => true,
            else => return error.ManagedSnapshotPeerRejected,
        };
        var binding: [24]u8 = undefined;
        _ = std.fmt.hexToBytes(&binding, bytes[0..prefix_len]) catch return error.ManagedSnapshotPeerRejected;
        var commitment: [32]u8 = undefined;
        if (cohort_read)
            _ = std.fmt.hexToBytes(&commitment, bytes[prefix_len..cohort_prefix_len]) catch return error.ManagedSnapshotPeerRejected;
        const transfer: Transfer = .{ .group = std.mem.readInt(u64, binding[0..8], .big), .from = donor, .to = std.mem.readInt(u64, binding[8..16], .big), .generation = id, .bootstrap_read = true, .bootstrap_term = std.mem.readInt(u64, binding[16..24], .big), .cohort = if (cohort_read) commitment else null };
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
    stable_sort.sort(u64, sorted[0..voters.len], {}, std.sort.asc(u64));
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
    return checkedVoters(intents, t, identity, false);
}

/// A completed relocation retains its generation and source in metadata.
/// Accept that history only after every placement advertises the same
/// contracted, serving voter set. Validate local IDs as a set as well so a
/// duplicate intent cannot stand in for a missing voter.
pub fn directoryRoster(intents: []const @import("../reconciler.zig").PlacementIntent, group: u64) ![]const u64 {
    var nodes: [@import("../storage/snapshot_metadata.zig").max_members_per_set]u64 = undefined;
    var stores: [nodes.len]u64 = undefined;
    var count: usize = 0;
    var voters: []const u64 = &.{};
    for (intents) |intent| {
        const rec = intent.record;
        if (rec.group_id != group) continue;
        if (count == nodes.len or intent.serving_state != .serving or intent.learner_node_ids.len != 0 or
            rec.replica_id == 0 or rec.initial_fk_root_generation != 0 or rec.backup_restore_bootstrap != null or
            rec.bootstrap_mode == .fetch_snapshot or rec.snapshot_bootstrap != null or intent.store_id == 0 or
            std.mem.indexOfScalar(u64, stores[0..count], intent.store_id) != null)
            return error.InvalidPrimaryKeyPolicyBinding;
        if (intent.relocation_generation != 0) {
            if (intent.relocation_source_node_id == 0 or intent.relocation_source_store_id == 0 or
                intent.relocation_source_node_id == rec.local_node_id or intent.relocation_source_store_id == intent.store_id)
                return error.InvalidPrimaryKeyPolicyBinding;
        } else if (intent.relocation_source_node_id != 0 or intent.relocation_source_store_id != 0 or intent.relocation_applied_sequence != 0)
            return error.InvalidPrimaryKeyPolicyBinding;
        if (count == 0) voters = intent.peer_node_ids;
        nodes[count] = rec.local_node_id;
        stores[count] = intent.store_id;
        count += 1;
    }
    // A constant term compares sets only. The actual grant binds the live term.
    const expected = try membershipDigest(nodes[0..count], 1);
    for (intents) |intent| {
        if (intent.record.group_id != group) continue;
        if (!std.mem.eql(u8, &expected, &try membershipDigest(intent.peer_node_ids, 1))) return error.InvalidPrimaryKeyPolicyBinding;
    }
    return voters;
}

/// During a drain the placement peers include one non-voting replacement.
/// Keep the original voters in the checkpoint, and bind the learner and
/// relocation separately so the grant cannot be reused after promotion.
pub const Replacement = struct {
    incoming: u64,
    incoming_store: u64,
    outgoing: u64,
    outgoing_store: u64,
    generation: u64,
    voters_digest: [32]u8,
    barrier: [32]u8 = @splat(0),

    pub fn matches(self: Replacement, voters: []const u64, learners: []const u64) bool {
        if (learners.len != 1 or learners[0] != self.incoming) return false;
        const actual = membershipDigest(voters, 1) catch return false;
        return std.mem.eql(u8, &self.voters_digest, &actual);
    }

    fn digest(self: Replacement, term: u64) ![32]u8 {
        if (term == 0) return error.ManagedSnapshotPeerRejected;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly/raft/directory-replacement/v1");
        hash.update(&self.voters_digest);
        hash.update(&self.barrier);
        for ([_]u64{ term, self.incoming, self.incoming_store, self.outgoing, self.outgoing_store, self.generation }) |value| {
            var buf: [8]u8 = undefined;
            std.mem.writeInt(u64, &buf, value, .big);
            hash.update(&buf);
        }
        return hash.finalResult();
    }

    pub fn membership(self: Replacement, t: Transfer, role: Role, status: @import("raft_engine").core.Status, durable_version: u16) ![32]u8 {
        try t.validate();
        const conf = status.conf_state;
        errdefer std.log.debug("replacement membership rejected group={} local={} leader={?} term={} voters={} learners={} applied={}", .{ t.group, status.id, status.soft.leader_id, status.hard.current_term, conf.voters.len, conf.learners.len, status.applied_index });
        if (t.bootstrap_read or t.cohort != null or status.group_id != t.group or
            status.id != (if (role == .source) t.from else t.to) or status.soft.leader_id != t.from or
            t.to != self.incoming or t.from == self.outgoing or
            conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners_next.len != 0 or
            !self.matches(conf.voters, conf.learners) or std.mem.indexOfScalar(u64, conf.voters, t.from) == null)
            return error.ManagedSnapshotPeerRejected;
        if (role == .source) {
            if (status.soft.role != .leader) return error.ManagedSnapshotPeerRejected;
            if (!protocol.isRaftDirectoryMarker(durable_version))
                return error.SnapshotTransferProtocolUpgradeRequired;
        } else if (status.soft.role != .follower) return error.ManagedSnapshotPeerRejected;
        return self.digest(status.hard.current_term);
    }

    /// The network probes release the Raft mutex. Never sign a previously
    /// selected transfer across an election, joint config or promotion.
    pub fn recheckDonor(self: Replacement, t: Transfer, status: @import("raft_engine").core.Status, durable_version: u16, prior: [32]u8) !void {
        const current = try self.membership(t, .source, status, durable_version);
        if (!std.mem.eql(u8, &current, &prior)) return error.ManagedSnapshotPeerRejected;
    }
};

const Placement = @import("../reconciler.zig").PlacementIntent;

/// Accept only a complete, single-slot handoff. The catalog stores all
/// peers in each row and derives the learner from the replaying state.
pub fn directoryReplacement(intents: []const Placement, group: u64) !?Replacement {
    return directoryReplacementAt(intents, group, .replay);
}

pub const ReplacementStage = enum { replay, promotion };

/// A draining voter may finish ordinary membership work, but it
/// cannot grant an encrypted directory snapshot or admit its learner.
/// Transfer only while the placement still names the incumbent voters.
pub fn needsDirectoryLeaderTransfer(intents: []const Placement, status: @import("raft_engine").core.Status, store: u64) bool {
    if (status.soft.role != .leader or status.soft.leader_id != status.id) return false;
    const stage: ReplacementStage = for (intents) |item| {
        if (item.record.group_id != status.group_id) continue;
        switch (item.serving_state) {
            .replaying => break .replay,
            .cutover_ready => break .promotion,
            else => {},
        }
    } else return false;
    const change = (directoryReplacementAt(intents, status.group_id, stage) catch return false) orelse return false;
    if (change.outgoing != status.id or change.outgoing_store != store) return false;
    const conf = status.conf_state;
    if (conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners_next.len != 0) return false;
    if (conf.learners.len != 0) return change.matches(conf.voters, conf.learners);
    if (stage != .replay) return false;
    const incumbent = membershipDigest(conf.voters, 1) catch return false;
    return std.meta.eql(incumbent, change.voters_digest);
}

/// Only append admission may check promotion. A directory transfer still
/// requires the original replaying learner, never a cutover-ready recipient.
pub fn directoryReplacementAt(intents: []const Placement, group: u64, stage: ReplacementStage) !?Replacement {
    var source: ?Placement = null;
    var target: ?Placement = null;
    for (intents) |item| {
        if (item.record.group_id != group) continue;
        switch (item.serving_state) {
            .serving => {},
            .draining => if (source != null) return error.InvalidPrimaryKeyPolicyBinding else {
                source = item;
            },
            .replaying, .cutover_ready => {
                if (target != null or (item.serving_state == .cutover_ready) != (stage == .promotion)) return error.InvalidPrimaryKeyPolicyBinding;
                target = item;
            },
            else => return error.InvalidPrimaryKeyPolicyBinding,
        }
    }
    if (source == null and target == null) return null;
    const old = source orelse return error.InvalidPrimaryKeyPolicyBinding;
    const new = target orelse return error.InvalidPrimaryKeyPolicyBinding;
    if (new.relocation_generation == 0 or old.relocation_generation == 0 or
        new.relocation_source_node_id != old.record.local_node_id or new.relocation_source_store_id != old.store_id or
        new.record.replica_id != old.record.replica_id) return error.InvalidPrimaryKeyPolicyBinding;
    const max = @import("../storage/snapshot_metadata.zig").max_members_per_set;
    var nodes: [max]u64 = undefined;
    var stores: [max]u64 = undefined;
    var count: usize = 0;
    const peers = try membershipDigest(new.peer_node_ids, 1);
    for (intents) |item| {
        const rec = item.record;
        if (rec.group_id != group) continue;
        if (count == max or rec.replica_id == 0 or rec.initial_fk_root_generation != 0 or
            rec.backup_restore_bootstrap != null or rec.bootstrap_mode == .fetch_snapshot or rec.snapshot_bootstrap != null or
            item.learner_node_ids.len != 0 or item.store_id == 0 or
            std.mem.indexOfScalar(u64, stores[0..count], item.store_id) != null or
            !std.mem.eql(u8, &peers, &try membershipDigest(item.peer_node_ids, 1))) return error.InvalidPrimaryKeyPolicyBinding;
        if (item.serving_state == .serving and (rec.replica_id == old.record.replica_id or
            (item.relocation_generation == 0 and (item.relocation_source_node_id != 0 or item.relocation_source_store_id != 0 or item.relocation_applied_sequence != 0)) or
            (item.relocation_generation != 0 and (item.relocation_source_node_id == 0 or item.relocation_source_store_id == 0 or
                item.relocation_source_node_id == rec.local_node_id or item.relocation_source_store_id == item.store_id))))
            return error.InvalidPrimaryKeyPolicyBinding;
        stores[count] = item.store_id;
        nodes[count] = rec.local_node_id;
        count += 1;
    }
    if (!std.mem.eql(u8, &peers, &try membershipDigest(nodes[0..count], 1))) return error.InvalidPrimaryKeyPolicyBinding;
    const index = std.mem.indexOfScalar(u64, nodes[0..count], new.record.local_node_id) orelse return error.InvalidPrimaryKeyPolicyBinding;
    nodes[index] = nodes[count - 1];
    return .{
        .incoming = new.record.local_node_id,
        .incoming_store = new.store_id,
        .outgoing = old.record.local_node_id,
        .outgoing_store = old.store_id,
        .generation = new.relocation_generation,
        .voters_digest = try membershipDigest(nodes[0 .. count - 1], 1),
    };
}

pub fn directoryVoters(intents: []const @import("../reconciler.zig").PlacementIntent, t: Transfer, identity: enrollment.Identity) ![]const u64 {
    if (t.bootstrap_read or t.cohort != null) return error.ManagedSnapshotPeerRejected;
    _ = try directoryRoster(intents, t.group);
    return checkedVoters(intents, t, identity, true);
}

fn checkedVoters(intents: []const @import("../reconciler.zig").PlacementIntent, t: Transfer, identity: enrollment.Identity, live_directory: bool) ![]const u64 {
    var assigned: ?[]const u64 = null;
    if (identity.node_id != t.from and identity.node_id != t.to) return error.InvalidPrimaryKeyPolicyBinding;
    for (intents) |intent| {
        const rec = intent.record;
        if (rec.group_id != t.group or rec.local_node_id != identity.node_id) continue;
        // applyRelocationWatermark records the size and target index even
        // for ordinary serving voters as soon as documents become visible.
        if (live_directory) {
            if (intent.serving_state != .serving) return error.InvalidPrimaryKeyPolicyBinding;
        } else if (intent.relocation_target_sequence != 0 or intent.relocation_doc_count_watermark != 0 or intent.relocation_disk_bytes_watermark != 0)
            return error.InvalidPrimaryKeyPolicyBinding;
        if (assigned != null or intent.store_id != identity.store_id or rec.replica_id == 0 or rec.initial_fk_root_generation != 0 or rec.backup_restore_bootstrap != null or
            intent.learner_node_ids.len != 0 or (!live_directory and (intent.relocation_generation != 0 or intent.relocation_source_node_id != 0 or intent.relocation_source_store_id != 0 or
            intent.relocation_applied_sequence != 0)) or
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
    return checkedMembership(t, role, placements, status, durable_version, empty_replica, .catalog);
}

/// A voter catching up by ordinary Raft push can have missed the barrier
/// itself. The elected donor must have committed it. The recipient validates
/// the version again inside the authenticated snapshot before installation.
pub fn directoryMembership(t: Transfer, role: Role, placements: [2][]const u64, status: @import("raft_engine").core.Status, durable_version: u16) ![32]u8 {
    if (t.bootstrap_read or t.cohort != null) return error.ManagedSnapshotPeerRejected;
    return checkedMembership(t, role, placements, status, durable_version, false, .directory);
}

fn checkedMembership(t: Transfer, role: Role, placements: [2][]const u64, status: @import("raft_engine").core.Status, durable_version: u16, empty_replica: bool, mode: enum { catalog, directory }) ![32]u8 {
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
        const eligible = switch (mode) {
            .catalog => durable_version >= protocol.native_managed_snapshot_protocol_version,
            .directory => role != .source or protocol.isRaftDirectoryMarker(durable_version),
        };
        if (!eligible) return error.SnapshotTransferProtocolUpgradeRequired;
        if (status.soft.leader_id != t.from or (if (role == .source) status.soft.role != .leader else status.soft.role != .follower) or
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

const Offer = struct { transfer: Transfer, version: u16, capsule: []const u8, signature: Signature, pq_offer: []const u8 };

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
    signing.verify(key, &digest(domain, scope, bytes), sig) catch return error.ManagedSnapshotPeerRejected;
}

pub const Image = @import("../../replication/native_snapshot_delegate.zig").Image;

pub fn protected(bytes: []const u8) bool {
    return Image.matchesProtection(bytes, true);
}

pub fn requiresGrant(bytes: []const u8) !bool {
    const image = Image.classify(bytes) catch return error.ManagedSnapshotPeerRejected;
    return image == .protected_native;
}

test "managed checkpoint snapshot routes negotiate a hybrid read without placing the receipt in chunk headers" {
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    const Fixture = struct {
        roots: [2]signing.State,
        public: [2]pq.PublicKey,
        pins: [2]pq.KeyId,
        paths: [2][]const u8,
        keyring_path: []const u8,
        issuer: capability.Issuer,
        strict: bool = true,
        directory: bool = false,
        recipient_error: ?anyerror = null,

        fn resolve(raw: *anyopaque, allocator: A, tx: Transfer, role: Role) !Access {
            const fixture: *@This() = @ptrCast(@alignCast(raw));
            if (role == .recipient) if (fixture.recipient_error) |err| return err;
            const local_index: usize = if (role == .source) 0 else 1;
            const cluster = "0123456789abcdef0123456789abcdef".*;
            const owner: [2]enrollment.Identity = .{
                .{ .metadata_incarnation = cluster, .node_id = 1, .store_id = 11, .root_incarnation = fixture.roots[0].root_incarnation, .public_key = fixture.roots[0].public_key },
                .{ .metadata_incarnation = cluster, .node_id = 2, .store_id = 22, .root_incarnation = fixture.roots[1].root_incarnation, .public_key = fixture.roots[1].public_key },
            };
            const key_scope: [16]u8 = @splat(19);
            if (!fixture.strict) return error.CheckpointProofDowngrade;
            const credentials = try CheckpointCredentials.fromPins(tx, owner, if (tx.cohort != null) 73 else 0, .{
                .{ .key_id = fixture.pins[0], .public_key = fixture.public[0] },
                .{ .key_id = fixture.pins[1], .public_key = fixture.public[1] },
            }, key_scope, fixture.paths[local_index]);
            return .{
                .source = owner[0],
                .recipient = owner[1],
                .directory_namespace = if (fixture.directory) @splat(9) else null,
                .membership = try membershipDigest(&.{ 1, 2 }, if (tx.bootstrap_read or tx.cohort != null) tx.bootstrap_term else 3),
                .keyring = .{ .scope = key_scope, .keyring_path = try allocator.dupe(u8, fixture.keyring_path) },
                .root = fixture.roots[local_index],
                .io = t.io,
                .checkpoint = credentials,
            };
        }

        fn protectedGroup(_: *anyopaque, _: u64) !bool {
            return true;
        }

        fn rejectBatch(_: *anyopaque, _: @import("raft_engine").runtime.transport_iface.PeerBatch) !void {
            return error.UnexpectedBatch;
        }

        fn authority(fixture: *@This()) Authority {
            return .{ .ptr = fixture, .requires_protection = protectedGroup, .resolve = resolve, .resolve_cohort = resolve, .issuer = &fixture.issuer };
        }

        fn execute(raw: *anyopaque, allocator: A, req: http.HttpRequest) !http.HttpResponse {
            const fixture: *@This() = @ptrCast(@alignCast(raw));
            const reply = try fixture.authority().respond(allocator, req.body);
            return .{ .status = 200, .body = reply.body };
        }
    };
    var donor = t.tmpDir(.{});
    defer donor.cleanup();
    var recipient = t.tmpDir(.{});
    defer recipient.cleanup();
    const donor_dir = try donor.dir.realPathFileAlloc(io, ".", a);
    defer a.free(donor_dir);
    const recipient_dir = try recipient.dir.realPathFileAlloc(io, ".", a);
    defer a.free(recipient_dir);
    try donor.dir.writeFile(io, .{
        .sub_path = "keyring",
        .data = "{\"active\":\"key\",\"keys\":[{\"id\":\"key\",\"key\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}]}",
    });
    const keyring = try std.fs.path.join(a, &.{ donor_dir, "keyring" });
    defer a.free(keyring);
    var fixture: Fixture = .{
        .roots = undefined,
        .public = undefined,
        .pins = undefined,
        .paths = .{ donor_dir, recipient_dir },
        .keyring_path = keyring,
        .issuer = try capability.Issuer.init(io),
    };
    defer fixture.issuer.deinit();
    for (fixture.paths, &fixture.roots, &fixture.public, &fixture.pins) |root_path, *classic, *public, *pin| {
        classic.* = try signing.loadOrCreate(a, io, root_path);
        var prepared = try signing.preparePqIdentity(a, io, root_path);
        defer std.crypto.secureZero(u8, &prepared.seed);
        public.* = (try pq.MLDSA87.KeyPair.generateDeterministic(prepared.seed)).public_key.toBytes();
        pin.* = prepared.key_id;
    }
    const authority = fixture.authority();
    const executor: http.RequestExecutor = .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } };
    const transfer: Transfer = .{ .group = 18, .from = 1, .to = 2, .generation = @splat(7), .bootstrap_read = true, .bootstrap_term = 3, .cohort = @splat(11) };
    // An incomplete offer must fail decoding before resolving any peer
    // credentials. The sender cannot construct this shape using Offer.
    const incomplete = try std.json.Stringify.valueAlloc(a, .{
        .transfer = transfer,
        .version = protocol.native_managed_snapshot_protocol_version,
        .capsule = "incomplete",
        .signature = @as(Signature, @splat(0)),
    }, .{});
    defer a.free(incomplete);
    try t.expectError(error.MissingField, authority.respond(a, incomplete));

    var cancellation: http.RequestCancellation = .{};
    const grant = try authority.negotiateRead(a, executor, "https://checkpoint.invalid", transfer, 1000, &cancellation);
    const offset = ReadGrant.proofOffset(transfer);
    try t.expectEqual(@sizeOf(capability.Header), grant.header()[offset..].len);
    try t.expectEqual(ReadGrant.max_proof_len, grant.proof().len);
    try t.expectEqualDeep(transfer, try ReadGrant.transferFromHeader(grant.header(), transfer.from, transfer.generation));
    try t.expectEqualDeep(transfer, try ReadGrant.transferFromHeader(grant.authorization(), transfer.from, transfer.generation));
    try authority.admit(a, transfer, grant.header()[offset..]);
    var evidence = try ReadGrant.Evidence.copy(grant.proof());
    try authority.verifyGrant(a, transfer, evidence.slice(), .recipient);
    const publish_start = ReadGrant.classical_len + pq.hybrid_size;
    try t.expectError(error.ManagedSnapshotPeerRejected, authority.verifyGrant(a, transfer, evidence.slice()[0..publish_start], .recipient));
    // A valid donor receipt cannot authorize publication. Reusing a
    // well-formed signature exercises transcript verification independently
    // of how the library reports malformed encodings.
    @memcpy(evidence.bytes[publish_start..][0..pq.hybrid_size], grant.proof()[ReadGrant.classical_len..][0..pq.hybrid_size]);
    try t.expectError(error.SignatureVerificationFailed, authority.verifyGrant(a, transfer, evidence.slice(), .recipient));
    const recipient_public = fixture.public[1];
    fixture.public[1] = fixture.public[0];
    try t.expectError(error.InvalidCheckpointVerifier, authority.verifyGrant(a, transfer, grant.proof(), .recipient));
    const recipient_pin = fixture.pins[1];
    fixture.pins[1] = fixture.pins[0];
    try t.expectError(error.InvalidCheckpointVerifier, authority.verifyGrant(a, transfer, grant.proof(), .recipient));
    fixture.pins[1] = recipient_pin;
    fixture.public[1] = recipient_public;
    const recipient_incarnation = fixture.roots[1].root_incarnation;
    fixture.roots[1].root_incarnation = fixture.roots[0].root_incarnation;
    try t.expectError(error.InvalidCheckpointVerifier, authority.verifyGrant(a, transfer, grant.proof(), .recipient));
    fixture.roots[1].root_incarnation = recipient_incarnation;
    const recipient_key = fixture.roots[1].public_key;
    fixture.roots[1].public_key = fixture.roots[0].public_key;
    try t.expectError(error.InvalidCheckpointVerifier, authority.verifyGrant(a, transfer, grant.proof(), .recipient));
    fixture.roots[1].public_key = recipient_key;
    try authority.verifyGrant(a, transfer, grant.proof(), .recipient);
    try t.expectError(error.ManagedSnapshotPeerRejected, authority.admit(a, transfer, grant.proof()));
    try t.expectError(error.ManagedSnapshotPeerRejected, authority.verifyGrant(a, transfer, grant.header()[offset..], .recipient));
    try t.expectError(error.CheckpointProofDowngrade, authority.admit(a, transfer, grant.proof()[0..ReadGrant.classical_len]));
    var probe = transfer;
    probe.bootstrap_read = false;
    var voters = [_]u64{ 1, 2 };
    const cut: CheckpointCut = .{
        .leader_term = transfer.bootstrap_term,
        .metadata = .{ .index = 2, .term = 2, .conf_state = .{ .voters = &voters } },
    };
    try authority.probeCohort(a, executor, "https://checkpoint.invalid", probe, cut, 1000, &cancellation);
    // Drive the actual HTTP handler. A transient resolver failure must
    // produce a retryable 503, while a stale enrollment still fails closed.
    var server = @import("http_server.zig").HttpServer.init(a, .{ .managed_peer_authority = authority }, @import("raft_engine").runtime.BinaryCodec.codec(), .{
        .ptr = &fixture,
        .vtable = &.{ .handle_peer_batch = Fixture.rejectBatch },
    }, null, null);
    for ([_]anyerror{ error.DeadlineExceeded, error.CatalogRoutingSnapshotTimeout, error.ReadUnavailable }) |failure| {
        fixture.recipient_error = failure;
        try t.expectError(error.SnapshotAdmissionBackpressure, authority.probeCohort(a, server.executor(), path, probe, cut, 1000, &cancellation));
    }
    fixture.recipient_error = error.StoreRootEnrollmentChanged;
    try t.expectError(error.ManagedSnapshotPeerRejected, authority.probeCohort(a, server.executor(), path, probe, cut, 1000, &cancellation));
    fixture.recipient_error = null;
    try authority.probeCohort(a, server.executor(), path, probe, cut, 1000, &cancellation);
    try authority.verifyGrantAndCheckpoint(a, transfer, grant.proof(), .recipient, cut);
    var ordinary = transfer;
    ordinary.cohort = null;
    const ordinary_read = try authority.negotiateRead(a, executor, "https://checkpoint.invalid", ordinary, 1000, &cancellation);
    const token = ordinary_read.header()[ReadGrant.proofOffset(ordinary)..];
    try t.expectEqual(@sizeOf(capability.Header), token.len);
    try authority.admit(a, ordinary, token);
    try t.expectError(error.InvalidCheckpointCapability, authority.admit(a, transfer, token));
    try authority.verifyGrantAndCheckpoint(a, ordinary, ordinary_read.proof(), .recipient, cut);
    try t.expectError(error.CheckpointProofDowngrade, authority.verifyGrant(a, ordinary, ordinary_read.proof()[0..ReadGrant.classical_len], .recipient));
    var upload = ordinary;
    upload.bootstrap_read = false;
    upload.bootstrap_term = 0;
    const grant_bytes = try authority.negotiate(a, executor, "https://checkpoint.invalid", upload, cut, 1000, &cancellation);
    try authority.verifyGrantAndCheckpoint(a, upload, &grant_bytes, .recipient, cut);
    try t.expectError(error.CheckpointProofDowngrade, authority.verifyGrant(a, upload, grant_bytes[0..128], .recipient));
    var substituted: [upload_bytes]u8 = undefined;
    try upload_codec.Decoder.decode(&substituted, &grant_bytes);
    @memcpy(substituted[64..], ordinary_read.proof()[ReadGrant.classical_len..][0..pq.hybrid_size]);
    var wrong_use: UploadGrant = undefined;
    _ = upload_codec.Encoder.encode(&wrong_use, &substituted);
    try t.expectError(error.SignatureVerificationFailed, authority.verifyGrant(a, upload, &wrong_use, .recipient));
    fixture.directory = true;
    try t.expectError(error.ManagedSnapshotPeerRejected, authority.verifyGrant(a, upload, &grant_bytes, .recipient));
    const directory_grant = try authority.negotiate(a, executor, "https://checkpoint.invalid", upload, cut, 1000, &cancellation);
    try authority.verifyGrantAndCheckpoint(a, upload, &directory_grant, .recipient, cut);
    fixture.directory = false;
    fixture.strict = false;
    try t.expectError(error.CheckpointProofDowngrade, authority.admit(a, transfer, grant.header()[offset..]));
    try t.expectError(error.CheckpointProofDowngrade, authority.verifyGrant(a, transfer, grant.proof(), .recipient));
    try t.expectError(error.CheckpointProofDowngrade, authority.negotiateRead(a, executor, "https://checkpoint.invalid", transfer, 1000, &cancellation));
    fixture.strict = true;
    try t.expectError(error.CheckpointProofDowngrade, authority.verifyGrant(a, transfer, grant.proof()[0..ReadGrant.classical_len], .recipient));
}

test "Raft directory grant admits a lagging voter only under a current donor" {
    const t = std.testing;
    const transfer: Transfer = .{ .group = 31, .from = 1, .to = 2, .generation = @splat(7) };
    var voters = [_]u64{ 1, 2, 3 };
    const placements = [2][]const u64{ &voters, &voters };
    const donor: @import("raft_engine").core.Status = .{
        .id = 1,
        .group_id = 31,
        .soft = .{ .role = .leader, .leader_id = 1 },
        .hard = .{ .current_term = 4, .commit_index = 17 },
        .conf_state = .{ .voters = &voters },
    };
    var follower = donor;
    follower.id = 2;
    follower.soft.role = .follower;
    follower.hard.commit_index = 1;
    const required = protocol.raft_portable_native_snapshot_protocol_version;
    const current = try directoryMembership(transfer, .source, placements, donor, required);
    try t.expectEqual(current, try directoryMembership(transfer, .recipient, placements, follower, 0));
    try t.expectError(error.SnapshotTransferProtocolUpgradeRequired, directoryMembership(transfer, .source, placements, donor, required - 1));
    try t.expectError(error.SnapshotTransferProtocolUpgradeRequired, localMembership(transfer, .recipient, placements, follower, 0, false));
    follower.soft.leader_id = 3;
    try t.expectError(error.ManagedSnapshotPeerRejected, directoryMembership(transfer, .recipient, placements, follower, 0));
    follower.soft.leader_id = 1;
    follower.soft.role = .pre_candidate;
    try t.expectError(error.ManagedSnapshotPeerRejected, directoryMembership(transfer, .recipient, placements, follower, 0));
    follower.soft.role = .candidate;
    try t.expectError(error.ManagedSnapshotPeerRejected, directoryMembership(transfer, .recipient, placements, follower, 0));
    follower.soft.role = .follower;
    follower.conf_state.voters = voters[0..2];
    try t.expectError(error.ManagedSnapshotPeerRejected, directoryMembership(transfer, .recipient, placements, follower, 0));
}

test "directory transfer distinguishes serving watermarks from relocation" {
    const t = std.testing;
    const transfer: Transfer = .{ .group = 31, .from = 4, .to = 5, .generation = @splat(7) };
    const identity: enrollment.Identity = .{
        .metadata_incarnation = @splat(1),
        .node_id = 4,
        .store_id = 4,
        .root_incarnation = 23,
        .public_key = @splat(2),
    };
    const voters = [_]u64{ 6, 5, 4 };
    const placement: @import("../reconciler.zig").PlacementIntent = .{
        .record = .{ .group_id = 31, .replica_id = 3, .local_node_id = 4 },
        .store_id = 4,
        .peer_node_ids = &voters,
        .relocation_doc_count_watermark = 43,
        .relocation_disk_bytes_watermark = 119868,
        .relocation_target_sequence = 4,
    };
    var roster: [3]@TypeOf(placement) = @splat(placement);
    for (&roster, 4..) |*item, id| {
        item.store_id = id;
        item.record.local_node_id = id;
        item.record.replica_id = id;
    }
    try t.expectEqualSlices(u64, &voters, try directoryVoters(&roster, transfer, identity));
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, catalogVoters(&roster, transfer, identity));
    roster[0].relocation_generation = 1;
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryVoters(&roster, transfer, identity));
    roster[0].relocation_source_node_id = 7;
    roster[0].relocation_source_store_id = 7;
    try t.expectEqualSlices(u64, &voters, try directoryVoters(&roster, transfer, identity));
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, catalogVoters(&roster, transfer, identity));
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryVoters(roster[0..2], transfer, identity));
    roster[2].peer_node_ids = &.{ 4, 5, 7 };
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryVoters(&roster, transfer, identity));
    roster[2].peer_node_ids = &voters;
    roster[2].store_id = roster[1].store_id;
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryVoters(&roster, transfer, identity));
    roster[2].store_id = 6;
    roster[2].learner_node_ids = &.{7};
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryVoters(&roster, transfer, identity));
    roster[2].learner_node_ids = &.{};
    roster[2].serving_state = .draining;
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryVoters(&roster, transfer, identity));
}

test "directory replacement grants bind one replaying learner to the incumbent voter set" {
    const t = std.testing;
    const peers = [_]u64{ 1, 2, 3, 4 };
    var rows: [4]Placement = undefined;
    for (&rows, peers) |*row, id| row.* = .{
        .record = .{ .group_id = 31, .replica_id = @intCast(@min(id, 3)), .local_node_id = id },
        .store_id = 10 + id,
        .peer_node_ids = &peers,
    };
    rows[2].serving_state = .draining;
    rows[2].relocation_generation = 6;
    rows[3].serving_state = .replaying;
    rows[3].relocation_generation = 17;
    rows[3].relocation_source_node_id = 3;
    rows[3].relocation_source_store_id = 13;
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryReplacementAt(&rows, 31, .promotion));
    rows[3].serving_state = .cutover_ready;
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryReplacement(&rows, 31));
    const promoted_slot = (try directoryReplacementAt(&rows, 31, .promotion)).?;
    rows[3].serving_state = .replaying;
    const change = (try directoryReplacement(&rows, 31)).?;
    try t.expectEqualDeep(change, promoted_slot);
    const transfer: Transfer = .{ .group = 31, .from = 1, .to = 4, .generation = @splat(7) };
    var voters = [_]u64{ 3, 1, 2 };
    var learner = [_]u64{4};
    var outgoing: @import("raft_engine").core.Status = .{
        .id = 3,
        .group_id = 31,
        .soft = .{ .role = .leader, .leader_id = 3 },
        .hard = .{ .current_term = 4, .commit_index = 17 },
        .conf_state = .{ .voters = &voters },
    };
    try t.expect(needsDirectoryLeaderTransfer(&rows, outgoing, 13));
    try t.expect(!needsDirectoryLeaderTransfer(&rows, outgoing, 11));
    outgoing.conf_state.learners = &learner;
    try t.expect(needsDirectoryLeaderTransfer(&rows, outgoing, 13));
    rows[3].serving_state = .cutover_ready;
    try t.expect(needsDirectoryLeaderTransfer(&rows, outgoing, 13));
    rows[3].serving_state = .replaying;
    outgoing.conf_state.voters_outgoing = &voters;
    try t.expect(!needsDirectoryLeaderTransfer(&rows, outgoing, 13));
    outgoing.conf_state.voters_outgoing = &.{};
    outgoing.conf_state.voters = voters[0..2];
    try t.expect(!needsDirectoryLeaderTransfer(&rows, outgoing, 13));

    var donor: @import("raft_engine").core.Status = .{
        .id = 1,
        .group_id = 31,
        .soft = .{ .role = .leader, .leader_id = 1 },
        .hard = .{ .current_term = 4, .commit_index = 17 },
        .conf_state = .{ .voters = &voters, .learners = &learner },
    };
    try t.expect(!needsDirectoryLeaderTransfer(&rows, donor, 11));
    var receiver = donor;
    receiver.id = 4;
    receiver.soft.role = .follower;
    const required = protocol.raft_portable_native_snapshot_protocol_version;
    const grant = try change.membership(transfer, .source, donor, required);
    try t.expectEqual(grant, try change.membership(transfer, .recipient, receiver, 0));
    try t.expectError(error.SnapshotTransferProtocolUpgradeRequired, change.membership(transfer, .source, donor, required - 1));
    try change.recheckDonor(transfer, donor, required, grant);
    var rechecked = donor;
    rechecked.hard.current_term += 1;
    try t.expectError(error.ManagedSnapshotPeerRejected, change.recheckDonor(transfer, rechecked, required, grant));
    rechecked = donor;
    rechecked.soft.role = .follower;
    try t.expectError(error.ManagedSnapshotPeerRejected, change.recheckDonor(transfer, rechecked, required, grant));

    // A joint transition defers transfer. After contraction the successor
    // can receive a new ordinary grant, never the old learner's grant.
    var successor = [_]u64{ 1, 2, 4 };
    rechecked = donor;
    rechecked.conf_state = .{ .voters = &successor, .voters_outgoing = &voters };
    const promoted = [2][]const u64{ &successor, &successor };
    try t.expectError(error.ManagedSnapshotPeerRejected, change.recheckDonor(transfer, rechecked, required, grant));
    try t.expectError(error.ManagedSnapshotPeerRejected, directoryMembership(transfer, .source, promoted, rechecked, required));
    rechecked.conf_state.voters_outgoing = &.{};
    try t.expectError(error.ManagedSnapshotPeerRejected, change.recheckDonor(transfer, rechecked, required, grant));
    const stable = try directoryMembership(transfer, .source, promoted, rechecked, required);
    try t.expect(!std.mem.eql(u8, &stable, &grant));
    var promoted_receiver = receiver;
    promoted_receiver.conf_state = rechecked.conf_state;
    try t.expectEqual(stable, try directoryMembership(transfer, .recipient, promoted, promoted_receiver, 0));
    try t.expectError(error.ManagedSnapshotPeerRejected, change.membership(transfer, .recipient, promoted_receiver, 0));
    donor.conf_state.learners = &.{};
    try t.expectError(error.ManagedSnapshotPeerRejected, change.membership(transfer, .source, donor, required));
    learner[0] = 5;
    try t.expectError(error.ManagedSnapshotPeerRejected, change.membership(transfer, .recipient, receiver, 0));
    rows[3].relocation_generation += 1;
    const replaced = (try directoryReplacement(&rows, 31)).?;
    try t.expect(!std.mem.eql(u8, &grant, &try replaced.digest(4)));
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryReplacement(rows[0..3], 31));
    rows[3].relocation_source_store_id = 11;
    try t.expectError(error.InvalidPrimaryKeyPolicyBinding, directoryReplacement(&rows, 31));
}
