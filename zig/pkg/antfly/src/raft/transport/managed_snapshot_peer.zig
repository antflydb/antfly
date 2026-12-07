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
pub const path = "/raft/v2/snapshot-managed-capability";
pub const grant_header = "x-antfly-raft-managed-snapshot-grant";
pub const limit = 4096;
const Signature = [64]u8;

pub const Role = enum { source, recipient };

pub const Transfer = struct {
    group: u64,
    from: u64,
    to: u64,
    generation: generation.Generation,

    fn validate(self: Transfer) !void {
        if (!local.common_group_ids.isDataGroupId(self.group) or self.from == 0 or self.to == 0 or self.from == self.to or
            std.mem.allEqual(u8, &self.generation, 0)) return error.InvalidSnapshotRetention;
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
    ptr: *anyopaque,
    requires_protection: *const fn (*anyopaque, u64) anyerror!bool,
    resolve: *const fn (*anyopaque, A, Transfer, Role) anyerror!Access,

    pub fn respond(self: Authority, a: A, bytes: []const u8) ![]u8 {
        if (bytes.len > limit) return error.RequestTooLarge;
        var offer = try std.json.parseFromSlice(Offer, a, bytes, .{ .ignore_unknown_fields = false, .max_value_len = limit });
        defer offer.deinit();
        const t = offer.value.transfer;
        try t.validate();
        if (offer.value.version != protocol.native_managed_snapshot_protocol_version or offer.value.capsule.len > 768) return error.SnapshotTransferProtocolUpgradeRequired;
        var access = try self.resolve(self.ptr, a, t, .recipient);
        defer access.deinit(a);
        const scope = try access.identity(t, .recipient);
        try verify(access.source.public_key, "offer", scope, offer.value.capsule, offer.value.signature);
        var ring = local.common_secret_keyring.Keyring{ .alloc = a, .io = access.io, .path = access.keyring.keyring_path };
        const name = std.fmt.bytesToHex(scope, .lower);
        var challenge = try record.open(a, ring.provider(), capsuleIdentity(&name), offer.value.capsule);
        defer challenge.deinit(a);
        if (challenge.bytes.len != 32) return error.InvalidSnapshotRetention;
        return a.dupe(u8, &try access.root.sign(&digest("accept", scope, challenge.bytes)));
    }

    pub fn negotiate(self: Authority, a: A, executor: http.RequestExecutor, uri: []const u8, t: Transfer, timeout_ms: u32, cancellation: *const http.RequestCancellation) !Signature {
        try t.validate();
        var access = try self.resolve(self.ptr, a, t, .source);
        defer access.deinit(a);
        const scope = try access.identity(t, .source);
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
        var response = try executor.execute(a, .{ .method = .POST, .uri = uri, .source_node_id = t.from, .content_type = "application/json", .body = body, .timeout_ms = timeout_ms, .max_response_bytes = limit, .cancellation = cancellation });
        defer response.deinit(a);
        if (response.status == 404 or response.status == 405 or response.status == 501) return error.SnapshotTransferProtocolUpgradeRequired;
        if (response.status != 200 or response.body.len != 64) return error.ManagedSnapshotPeerRejected;
        try verify(access.recipient.public_key, "accept", scope, &challenge, response.body[0..64].*);
        var current = try self.resolve(self.ptr, a, t, .source);
        defer current.deinit(a);
        if (!std.mem.eql(u8, &scope, &try current.identity(t, .source))) return error.StoreRootEnrollmentChanged;
        return current.root.sign(&digest("publish", scope, ""));
    }

    pub fn admit(self: Authority, a: A, t: Transfer, encoded: []const u8) !void {
        if (encoded.len != 128) return error.ManagedSnapshotPeerRejected;
        var sig: Signature = undefined;
        _ = std.fmt.hexToBytes(&sig, encoded) catch return error.ManagedSnapshotPeerRejected;
        var access = try self.resolve(self.ptr, a, t, .recipient);
        defer access.deinit(a);
        try verify(access.source.public_key, "publish", try access.identity(t, .recipient), "", sig);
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
