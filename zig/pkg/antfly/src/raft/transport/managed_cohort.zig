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

//! Raft batch authentication for an enrolled, fixed replica cohort.
const std = @import("std");
const raft = @import("raft_engine");
const local = @import("antfly_local_sources");
const http = @import("http_common.zig");
const sender_driver = @import("http_driver.zig");
const snapshot_transfer = @import("snapshot_transfer.zig");
const checkpoint_proof = @import("managed_checkpoint_proof.zig");
const activation_proof = @import("managed_checkpoint_activation.zig");
const snapshots = raft.runtime.snapshot_transport_iface;
const Identity = @import("../../metadata/store_root_enrollment.zig").Identity;
const native_birth = @import("../../metadata/native_primary_birth.zig");
const peer_address = @import("../../metadata/managed_replica_cohort.zig").Candidate;
const wire = @import("../../metadata/managed_table_file.zig");
const signing = local.storage_db_root_signing_identity;
const successor = @import("../../metadata/managed_checkpoint_successor.zig");
const MembershipRequest = @import("../../data/managed_membership_round.zig").Request;
const RowActivation = @import("../../data/managed_row_log.zig").Activation;

pub const open_path = "/raft/v2/managed-cohort/open";
pub const batch_path = "/raft/v2/managed-cohort/batch";
pub const checkpoint_path = "/raft/v2/managed-cohort/checkpoint";
pub const checkpoint_activation_path = "/raft/v2/managed-cohort/checkpoint-activation";
pub const membership_barrier_path = "/raft/v2/managed-cohort/membership-barrier";
pub const rotation_readiness_path = "/raft/v2/managed-cohort/rotation-readiness";
pub const row_activation_path = "/raft/v2/managed-cohort/conditional-row-activation";
pub const row_operation_path = "/raft/v2/managed-cohort/conditional-row-operation-receipts";
pub const row_no_match_path = "/raft/v2/managed-cohort/conditional-row-zero-result";
const row_activation_request_domain = "antfly/raft/cohort/conditional-request/v2";
const row_operation_request_domain = "antfly/raft/cohort/conditional-request/v4";
const row_no_match_request_domain = "antfly/raft/cohort/conditional-request/v5";
const media_type = "application/octet-stream";
const checkpoint_media_type = "application/vnd.antfly.raft-cohort-checkpoint";
const batch_domain = "antfly/raft/cohort/batch/v1";
const checkpoint_domain = "antfly/raft/cohort/checkpoint/v1";
const checkpoint_activation_domain = "antfly/raft/cohort/checkpoint-activation/v1";
const membership_request_domain = "antfly/raft/cohort/membership-barrier/request/v1";
const membership_response_domain = "antfly/raft/cohort/membership-barrier/response/v1";
const rotation_request_domain = "antfly/raft/cohort/rotation-readiness/request/v1";
const rotation_response_domain = "antfly/raft/cohort/rotation-readiness/response/v1";
const Token = [32]u8;
const Signature = [64]u8;
const open_prefix_size = 24 + @sizeOf(Token);
const open_classical_size = open_prefix_size + @sizeOf(Signature);
const handshake_extension_size = @sizeOf(checkpoint_proof.PublicKey) + checkpoint_proof.hybrid_size;
const max_accept_size = 96 + handshake_extension_size;
const batch_prefix_size = open_prefix_size + 8;
const envelope_size = batch_prefix_size + @sizeOf(Signature);
const activation_request_size = open_prefix_size + 8 + @sizeOf(Signature);
const checkpoint_activation_classical_end = open_prefix_size + activation_proof.Cut.encoded_size + @sizeOf(Signature);
const checkpoint_activation_request_size = checkpoint_activation_classical_end + checkpoint_proof.hybrid_size;
const rotation_request_classical_end = open_prefix_size + RotationReadiness.encoded_size + @sizeOf(Signature);
const rotation_response_max_size = @sizeOf(Signature) + checkpoint_proof.hybrid_size;

// Neither a received voter list nor a caller-supplied verification key can
// establish membership. These pins come from the mounted operation. Reporter
// revisions can advance, so the owner still has to reconstruct the exact cut.
const BarrierRoute = struct {
    operation: [32]u8,
    next: [32]u8,
    catalog_floor: u64,
    term_floor: u64,
    outgoing: u64,
    incoming: u64,
};

const BarrierFrame = struct {
    const payload_size = 32 + 1 + 8 + activation_proof.Cut.encoded_size;
    const challenge_size = open_prefix_size + payload_size;
    const request_end = challenge_size + @sizeOf(Signature);
    const request_size = request_end + handshake_extension_size;
    const reply_end = activation_proof.Approval.encoded_size + @sizeOf(Signature);
    const reply_size = reply_end + handshake_extension_size;

    fn encode(request: MembershipRequest) ![payload_size]u8 {
        var out: [payload_size]u8 = undefined;
        out[0..32].* = request.operation;
        out[32] = @backingInt(request.phase);
        std.mem.writeInt(u64, out[33..41], request.node, .big);
        out[41..].* = try request.barrier.encode();
        return out;
    }

    fn decode(bytes: *const [payload_size]u8) !MembershipRequest {
        const Phase = @FieldType(MembershipRequest, "phase");
        return .{
            .operation = bytes[0..32].*,
            .phase = switch (bytes[32]) {
                @backingInt(Phase.joint) => .joint,
                @backingInt(Phase.exit) => .exit,
                else => return error.Forbidden,
            },
            .node = std.mem.readInt(u64, bytes[33..41], .big),
            .barrier = try activation_proof.Cut.decode(bytes[41..]),
        };
    }
};

/// Link initialization copies each endpoint address.
pub const Endpoint = struct { node_id: u64, base_uri: []const u8 };

/// A small, authenticated handoff for an immutable V2 snapshot transfer.
/// Artifact bytes travel separately through the chunked transport.
pub const CheckpointOffer = struct {
    leader_term: u64,
    term: u64,
    index: u64,
    bytes: u64,
    generation: [32]u8,
    manifest_sha256: [32]u8,

    const encoded_size = 96;

    /// Admission and cutover both require the Raft owner's current status.
    /// A channel authenticates a voter but does not establish its leadership.
    pub fn requireCurrentLeader(self: CheckpointOffer, sender: u64, status: raft.core.Status) !void {
        if (sender == 0 or sender == status.id or status.soft.role != .follower or status.soft.leader_id != sender or
            status.hard.current_term != self.leader_term) return error.NotLeader;
        if (self.index < status.hard.commit_index or self.index <= status.applied_index)
            return error.InvalidSnapshotRetention;
    }

    /// Check the immutable outer transfer before reserving disk or fetching
    /// its chunks. The inner manifest is checked independently while staging.
    pub fn requireArtifact(self: CheckpointOffer, manifest: snapshot_transfer.Manifest, generation: snapshot_transfer.Generation, group: u64, sender: u64, voters: []const u64) !void {
        const conf = manifest.metadata.conf_state;
        if (manifest.group_id != group or manifest.from != 0 or manifest.to != sender or manifest.request_term != 0 or
            manifest.metadata.index != self.index or manifest.metadata.term != self.term or manifest.data_len != self.bytes or
            !std.mem.eql(u8, &generation, &self.generation) or !std.mem.eql(u64, conf.voters, voters) or
            conf.voters_outgoing.len != 0 or conf.learners.len != 0 or conf.learners_next.len != 0 or conf.auto_leave)
            return error.SnapshotTransferIdentityMismatch;
    }

    fn validate(self: CheckpointOffer) !void {
        if (self.term == 0 or self.term > self.leader_term or self.index == 0 or self.bytes == 0 or
            self.bytes > @import("../storage/snapshot_payload_store.zig").max_payload_bytes or
            std.mem.allEqual(u8, &self.generation, 0) or std.mem.allEqual(u8, &self.manifest_sha256, 0)) return error.InvalidSnapshotRetention;
    }

    fn encode(self: CheckpointOffer) ![encoded_size]u8 {
        try self.validate();
        var output: [encoded_size]u8 = undefined;
        std.mem.writeInt(u64, output[0..8], self.leader_term, .big);
        std.mem.writeInt(u64, output[8..16], self.term, .big);
        std.mem.writeInt(u64, output[16..24], self.index, .big);
        std.mem.writeInt(u64, output[24..32], self.bytes, .big);
        output[32..64].* = self.generation;
        output[64..96].* = self.manifest_sha256;
        return output;
    }

    fn decode(input: []const u8) !CheckpointOffer {
        if (input.len != encoded_size) return error.InvalidSnapshotRetention;
        const offer: CheckpointOffer = .{
            .leader_term = std.mem.readInt(u64, input[0..8], .big),
            .term = std.mem.readInt(u64, input[8..16], .big),
            .index = std.mem.readInt(u64, input[16..24], .big),
            .bytes = std.mem.readInt(u64, input[24..32], .big),
            .generation = input[32..64].*,
            .manifest_sha256 = input[64..96].*,
        };
        try offer.validate();
        return offer;
    }
};

/// The enclosing channel binds the fixed cohort and both physical roots.
pub const RotationReadiness = struct {
    leader: u64,
    leader_term: u64,
    cut_term: u64,
    cut_index: u64,
    rotation_sequence: u64,
    manifest_sha256: [32]u8,

    const encoded_size = 72;

    fn encode(self: RotationReadiness) ![encoded_size]u8 {
        if (self.leader == 0 or self.cut_term == 0 or self.cut_term > self.leader_term or self.cut_index == 0 or
            self.rotation_sequence == 0 or std.mem.allEqual(u8, &self.manifest_sha256, 0))
            return error.InvalidManagedApplyIdentity;
        var bytes: [encoded_size]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.leader, .big);
        std.mem.writeInt(u64, bytes[8..16], self.leader_term, .big);
        std.mem.writeInt(u64, bytes[16..24], self.cut_term, .big);
        std.mem.writeInt(u64, bytes[24..32], self.cut_index, .big);
        std.mem.writeInt(u64, bytes[32..40], self.rotation_sequence, .big);
        bytes[40..].* = self.manifest_sha256;
        return bytes;
    }

    fn decode(bytes: *const [encoded_size]u8) !RotationReadiness {
        const value: RotationReadiness = .{
            .leader = std.mem.readInt(u64, bytes[0..8], .big),
            .leader_term = std.mem.readInt(u64, bytes[8..16], .big),
            .cut_term = std.mem.readInt(u64, bytes[16..24], .big),
            .cut_index = std.mem.readInt(u64, bytes[24..32], .big),
            .rotation_sequence = std.mem.readInt(u64, bytes[32..40], .big),
            .manifest_sha256 = bytes[40..].*,
        };
        _ = try value.encode();
        return value;
    }
};

/// Current metadata authority for a checkpoint exchange. Resolve uses both
/// exact root identities from the admitted cohort. Signing stays with the
/// physical owner and the transport never loads a seed.
pub const CheckpointAuthority = struct {
    pub const Keys = struct {
        sender_id: checkpoint_proof.KeyId,
        sender_public: checkpoint_proof.PublicKey,
        recipient_id: checkpoint_proof.KeyId,
    };
    pub const Resolved = struct {
        policy_revision: ?u64,
        keys: Keys,
    };

    ptr: *anyopaque,
    resolve: *const fn (*anyopaque, u64, [32]u8, Identity, Identity) anyerror!Resolved,
    sign: *const fn (*anyopaque, Identity, checkpoint_proof.Transcript) anyerror!checkpoint_proof.Signature,
};

pub const Receiver = struct {
    ptr: *anyopaque,
    accept: *const fn (*anyopaque, Identity, raft.runtime.transport_iface.PeerBatch) anyerror!void,
    /// Queue only. The link holds its channel lock until admission returns.
    checkpoint: ?*const fn (*anyopaque, Identity, CheckpointOffer) anyerror!void = null,
    approve_checkpoint_activation: ?*const fn (*anyopaque, Identity, activation_proof.Cut) anyerror!activation_proof.Approval = null,
    /// Runs without a link lock. The owner must revalidate its live approval
    /// and call acknowledgeMounted while holding the replica progress lock.
    approve_membership_barrier: ?*const fn (*anyopaque, Identity, MembershipRequest) anyerror!activation_proof.Approval = null,
    rotation_readiness: ?*const fn (*anyopaque, Identity, RotationReadiness) anyerror!void = null,
};

/// Dispatches private cohort operations on a shared node listener.
/// The group ID in the frame selects a candidate only. The link verifies the
/// destination, group, cohort and signature before accepting that frame.
pub const Router = struct {
    pub const Registration = struct { group: u64, serial: u64 };

    const Entry = struct {
        link: *Link,
        serial: u64,
        in_flight: usize = 0,
        retiring: bool = false,
    };

    alloc: std.mem.Allocator,
    io: std.Io,
    local_node: u64,
    mutex: std.Io.Mutex = .init,
    drained: std.Io.Condition = .init,
    routes: std.AutoHashMapUnmanaged(u64, Entry) = .empty,
    latest_serial: u64 = 0,

    pub fn init(a: std.mem.Allocator, io: std.Io, local_node: u64) Router {
        return .{ .alloc = a, .io = io, .local_node = local_node };
    }

    pub fn deinit(self: *Router) void {
        std.debug.assert(self.routes.count() == 0);
        self.routes.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn register(self: *Router, link: *Link) !Registration {
        if (link.local_node != self.local_node) return error.Forbidden;
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        if (self.routes.contains(link.group)) return error.ManagedCohortAlreadyRegistered;
        const serial = try std.math.add(u64, self.latest_serial, 1);
        try self.routes.put(self.alloc, link.group, .{ .link = link, .serial = serial });
        self.latest_serial = serial;
        return .{ .group = link.group, .serial = serial };
    }

    /// Stop admission and drain borrowers before the caller closes its link.
    /// A retired registration cannot remove a replacement for the same group.
    pub fn unregister(self: *Router, registration: Registration) bool {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.routes.getPtr(registration.group) orelse return false;
        if (entry.serial != registration.serial or entry.retiring) return false;
        entry.retiring = true;
        while (self.routes.get(registration.group).?.in_flight != 0)
            self.drained.waitUncancelable(self.io, &self.mutex);
        return self.routes.remove(registration.group);
    }

    fn acquire(self: *Router, group: u64) !?*Link {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.routes.getPtr(group) orelse return null;
        if (entry.retiring) return null;
        entry.in_flight += 1;
        return entry.link;
    }

    fn release(self: *Router, group: u64) void {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const entry = self.routes.getPtr(group).?;
        entry.in_flight -= 1;
        if (entry.retiring and entry.in_flight == 0) self.drained.broadcast(self.io);
    }

    pub fn handle(self: *Router, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
        if (req.method != .POST) return response(a, 405, "");
        const min_size: usize = if (std.mem.eql(u8, req.uri, open_path))
            open_prefix_size + @sizeOf(Signature)
        else if (std.mem.eql(u8, req.uri, batch_path))
            envelope_size + 1
        else if (std.mem.eql(u8, req.uri, checkpoint_path))
            envelope_size + CheckpointOffer.encoded_size
        else if (std.mem.eql(u8, req.uri, checkpoint_activation_path))
            checkpoint_activation_request_size
        else if (std.mem.eql(u8, req.uri, membership_barrier_path))
            BarrierFrame.request_size
        else if (std.mem.eql(u8, req.uri, rotation_readiness_path))
            rotation_request_classical_end
        else if (rowActivationProtocol(req.uri) != null)
            activation_request_size
        else
            return response(a, 404, "");
        if (req.body.len < min_size) return response(a, 403, "");
        const group = std.mem.readInt(u64, req.body[0..8], .big);
        const link = (try self.acquire(group)) orelse return response(a, 403, "");
        defer self.release(group);
        return link.handle(a, req);
    }
};

pub fn rowActivationProtocol(path: []const u8) ?RowActivation.Protocol {
    if (std.mem.eql(u8, path, row_activation_path)) return .protected_wal;
    if (std.mem.eql(u8, path, row_operation_path)) return .operation_wal;
    if (std.mem.eql(u8, path, row_no_match_path)) return .no_match_wal;
    return null;
}

fn rowActivationDomain(protocol: RowActivation.Protocol) !*const [row_activation_request_domain.len]u8 {
    return switch (protocol) {
        .protected_wal => row_activation_request_domain,
        .operation_wal => row_operation_request_domain,
        .no_match_wal => row_no_match_request_domain,
    };
}

fn response(a: std.mem.Allocator, status: u16, body: []const u8) !http.HttpResponse {
    const content_type = try a.dupe(u8, media_type);
    errdefer a.free(content_type);
    return .{ .status = status, .content_type = content_type, .body = try a.dupe(u8, body) };
}

pub const Link = struct {
    const CheckpointAttempt = struct {
        key: snapshots.SnapshotAttemptKey,
        phase: enum { queued, preparing, delivering, delivered, failed } = .queued,
    };

    const Peer = struct {
        identity: Identity,
        activation_key_id: [32]u8,
        endpoint: ?[]const u8,
        // Published once under recv_mutex. Retained until the router drains this link.
        inbound_public: ?*const checkpoint_proof.PublicKey = null,
        inbound: struct {
            pending: ?struct { attempt: Token, channel: Token } = null,
            active: ?struct { channel: Token, sequence: u64 } = null,
        } = .{},
        outbound: struct {
            channel: ?Token = null,
            sequence: u64 = 0,
        } = .{},
        membership_delivery: std.Io.Mutex = .init,
        checkpoint: ?CheckpointAttempt = null,
    };

    alloc: std.mem.Allocator,
    io: std.Io,
    signer: signing.State,
    activation_signer: RowActivation.Signer,
    group: u64,
    local_node: u64,
    commitment: [32]u8,
    peers: []Peer,
    voter_ids: []u64,
    executor: http.RequestExecutor,
    receiver: Receiver,
    max_bytes: usize,
    checkpoint_authority: ?CheckpointAuthority = null,
    membership_only: bool = false,
    barrier_route: ?BarrierRoute = null,
    recv_mutex: std.Io.Mutex = .init,
    checkpoint_mutex: std.Io.Mutex = .init,
    driver: ?*sender_driver.HttpFrameDriver = null,

    pub fn init(a: std.mem.Allocator, io: std.Io, root: []const u8, ticket: wire.BootstrapTicket, request: wire.TicketRequest, destinations: []const Endpoint, executor: http.RequestExecutor, receiver: Receiver, max_bytes: usize) !Link {
        const parsed = try ticket.verifiedCohort(a, request);
        defer parsed.deinit();
        const peers = try a.alloc(Peer, parsed.value.replicas.len);
        for (parsed.value.replicas, peers) |*replica, *peer| peer.* = .{ .identity = replica.identity, .activation_key_id = replica.activation_key_id, .endpoint = null };
        errdefer freePeers(a, peers);
        return initBound(a, io, root, request.range_group, request.identity.node_id, ticket.file.entry.plan.cohort_digest.?, peers, destinations, executor, receiver, max_bytes);
    }

    /// A transition's union of routes never becomes a voting roster. Bind
    /// the temporary channel to the authorization and generation so neither
    /// predecessor nor successor traffic can authenticate on it.
    pub fn membershipCommitment(prepared: *const successor.Prepared) [32]u8 {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/raft/managed-membership/channel/v1");
        hash.update(&prepared.operation);
        var field: [8]u8 = undefined;
        for ([_]u64{ prepared.cut.group, prepared.authorized_revision, prepared.generation }) |number| {
            std.mem.writeInt(u64, &field, number, .big);
            hash.update(&field);
        }
        var result: [32]u8 = undefined;
        hash.final(&result);
        return result;
    }

    pub fn initMembership(
        a: std.mem.Allocator,
        io: std.Io,
        root: []const u8,
        replacement: successor.Replacement,
        owner: @import("../storage/wal_replica_state.zig").WalReplicaState.PlacementOwner,
        destinations: []const Endpoint,
        executor: http.RequestExecutor,
        receiver: Receiver,
        max_bytes: usize,
    ) !Link {
        const prepared = try replacement.prepare(a);
        if (owner.group_id != prepared.cut.group or owner.generation != prepared.generation or
            owner.replica == 0 or owner.replica > prepared.count or
            receiver.checkpoint != null or receiver.approve_checkpoint_activation != null or receiver.rotation_readiness != null)
            return error.CheckpointActivationChanged;
        const index: usize = @intCast(owner.replica - 1);
        if (owner.node != prepared.before[index] and owner.node != prepared.after[index])
            return error.PlacementIdentityMismatch;
        const peers = try a.alloc(Peer, prepared.count + 1);
        var n: usize = 0;
        var route: BarrierRoute = .{
            .operation = prepared.operation,
            .next = prepared.successor,
            .catalog_floor = prepared.catalog_revision,
            .term_floor = prepared.cut.term,
            .outgoing = 0,
            .incoming = 0,
        };
        for (replacement.previous.replicas, replacement.successor.replicas) |*old, *new| {
            // Survivors retain their original identity and enrolled key.
            // The changed slot is already ordered relative to its neighbors.
            if (old.identity.node_id != new.identity.node_id) {
                route.outgoing = old.identity.node_id;
                route.incoming = new.identity.node_id;
                const first = if (old.identity.node_id < new.identity.node_id) old else new;
                const last = if (first == old) new else old;
                peers[n] = .{ .identity = first.identity, .activation_key_id = first.activation_key_id, .endpoint = null };
                n += 1;
                peers[n] = .{ .identity = last.identity, .activation_key_id = last.activation_key_id, .endpoint = null };
            } else {
                peers[n] = .{ .identity = old.identity, .activation_key_id = old.activation_key_id, .endpoint = null };
            }
            n += 1;
        }
        std.debug.assert(n == peers.len);
        errdefer freePeers(a, peers);
        var result = try initBound(a, io, root, owner.group_id, owner.node, membershipCommitment(&prepared), peers, destinations, executor, receiver, max_bytes);
        result.membership_only = true;
        result.barrier_route = route;
        return result;
    }

    /// The plan is independently read from the metadata leader. Deriving a
    /// separate commitment keeps native writes outside every managed-file
    /// cohort's signed channel transcript, even when the voters coincide.
    pub fn initNative(a: std.mem.Allocator, io: std.Io, root: []const u8, authority: @import("../../metadata/managed_primary_placement.zig").Authority, cut: *native_birth.PreparationCut, node: u64, store_id: u64, executor: http.RequestExecutor, receiver: Receiver, max_bytes: usize) !Link {
        const group = cut.range.group_id;
        var plan = try cut.admittedPlan(a, authority, group);
        defer plan.deinit(a);
        if (cut.writer_pins.len != plan.members.len) return error.StoreRootEnrollmentChanged;
        for (cut.writer_pins) |pin| if (std.mem.allEqual(u8, &pin, 0)) return error.StoreRootEnrollmentChanged;
        const peers = try a.alloc(Peer, plan.members.len);
        for (plan.members, cut.writer_pins, peers) |member, pin, *peer| peer.* = .{ .activation_key_id = pin, .identity = .{
            .metadata_incarnation = authority.metadata_incarnation,
            .node_id = member.node_id,
            .store_id = member.store_id,
            .root_incarnation = member.root_incarnation,
            .public_key = member.public_key,
        }, .endpoint = null };
        errdefer freePeers(a, peers);
        const endpoints = try a.alloc(Endpoint, peers.len - 1);
        defer a.free(endpoints);
        var local_found = false;
        var next: usize = 0;
        for (plan.members) |member| {
            if (member.node_id == node) {
                if (member.store_id != store_id) return error.Forbidden;
                local_found = true;
                continue;
            }
            const store = for (cut.stores) |store| {
                if (store.store_id == member.store_id) break store;
            } else return error.InvalidNativePrimaryReadiness;
            if (next == endpoints.len) return error.Forbidden;
            if (!peer_address.validUrl(store.raft_url)) return error.MissingPeerEndpoint;
            endpoints[next] = .{ .node_id = member.node_id, .base_uri = store.raft_url };
            next += 1;
        }
        if (!local_found) return error.Forbidden;
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly/raft/native-primary/cohort/v1\x00");
        hash.update(&plan.digest);
        for (cut.writer_pins) |pin| hash.update(&pin);
        var commitment: [32]u8 = undefined;
        hash.final(&commitment);
        return initBound(a, io, root, group, node, commitment, peers, endpoints, executor, receiver, max_bytes);
    }

    fn initBound(a: std.mem.Allocator, io: std.Io, root: []const u8, group: u64, node: u64, commitment: [32]u8, peers: []Peer, destinations: []const Endpoint, executor: http.RequestExecutor, receiver: Receiver, max_bytes: usize) !Link {
        if (max_bytes < open_classical_size + handshake_extension_size) return error.InvalidArgument;
        var signer = try signing.load(a, io, root);
        defer std.crypto.secureZero(u8, &signer.seed);
        const voter_ids = try a.alloc(u64, peers.len);
        errdefer a.free(voter_ids);
        for (peers, voter_ids) |peer, *voter| {
            voter.* = peer.identity.node_id;
        }
        const local_peer = peers[findPeer(voter_ids, node) orelse return error.Forbidden];
        const own = local_peer.identity;
        if (own.root_incarnation != signer.root_incarnation or !std.mem.eql(u8, &own.public_key, &signer.public_key)) return error.Forbidden;
        for (destinations) |destination| {
            const index = findPeer(voter_ids, destination.node_id) orelse return error.Forbidden;
            if (destination.node_id == own.node_id or peers[index].endpoint != null or destination.base_uri.len == 0) return error.InvalidArgument;
            peers[index].endpoint = try a.dupe(u8, destination.base_uri);
        }
        for (peers) |peer| if (peer.identity.node_id != own.node_id and peer.endpoint == null) return error.MissingPeerEndpoint;
        return .{
            .alloc = a,
            .io = io,
            .signer = signer,
            .activation_signer = signer_block: {
                var pq = (try signing.loadPqIdentity(a, io, root, own.root_incarnation)) orelse return error.StoreRootEnrollmentChanged;
                defer std.crypto.secureZero(u8, &pq.seed);
                break :signer_block try RowActivation.Signer.init(&pq, local_peer.activation_key_id);
            },
            .group = group,
            .local_node = node,
            .commitment = commitment,
            .peers = peers,
            .voter_ids = voter_ids,
            .executor = executor,
            .receiver = receiver,
            .max_bytes = max_bytes,
        };
    }

    /// Start bounded delivery after installing the link at its stable address.
    /// The Raft owner stops submitting work before deinitializing the link.
    pub fn startAsyncDelivery(self: *Link, config: sender_driver.HttpDriverConfig) !void {
        if (self.driver != null) return error.AsyncSenderAlreadyStarted;
        if (config.async_send_worker_count == 0) return error.InvalidArgument;
        if (config.async_send_worker_count > 1 and !config.isolated_worker_executors and
            !self.executor.supportsConcurrentRequests()) return error.ConcurrentExecutorRequired;
        var cfg = config;
        cfg.max_batch_bytes = @min(cfg.max_batch_bytes, self.max_bytes -| batch_overhead);
        cfg.batch_delivery = .{ .ptr = self, .send = deliver, .discard_failed_frames = true };
        const driver = try self.alloc.create(sender_driver.HttpFrameDriver);
        errdefer self.alloc.destroy(driver);
        try driver.initAsyncInPlace(self.alloc, cfg, self.executor, self.io);
        self.driver = driver;
    }

    pub fn beginDeliveryShutdown(self: *Link) void {
        if (self.driver) |driver| driver.beginShutdown();
    }

    pub fn deinit(self: *Link) void {
        if (self.driver) |driver| {
            driver.deinit();
            self.alloc.destroy(driver);
        }
        freePeers(self.alloc, self.peers);
        self.alloc.free(self.voter_ids);
        std.crypto.secureZero(u8, &self.signer.seed);
        std.crypto.secureZero(u8, &self.activation_signer.root.seed);
        self.* = undefined;
    }

    fn freePeers(a: std.mem.Allocator, peers: []Peer) void {
        for (peers) |peer| {
            if (peer.endpoint) |endpoint| a.free(endpoint);
            if (peer.inbound_public) |public| a.destroy(public);
        }
        a.free(peers);
    }

    fn findPeer(voter_ids: []const u64, node: u64) ?usize {
        return std.sort.binarySearch(u64, voter_ids, node, struct {
            fn compare(target: u64, candidate: u64) std.math.Order {
                return std.math.order(target, candidate);
            }
        }.compare);
    }

    fn transcript(self: *const Link, domain: []const u8, header: []const u8, body: []const u8) [32]u8 {
        var digest = std.crypto.hash.Blake3.init(.{});
        digest.update(domain);
        digest.update(&self.commitment);
        digest.update(header);
        digest.update(body);
        var result: [32]u8 = undefined;
        digest.final(&result);
        return result;
    }

    fn prefix(self: *const Link, to: u64, token: Token) [open_prefix_size]u8 {
        var bytes: [open_prefix_size]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.group, .big);
        std.mem.writeInt(u64, bytes[8..16], self.local_node, .big);
        std.mem.writeInt(u64, bytes[16..24], to, .big);
        bytes[24..].* = token;
        return bytes;
    }

    fn sender(self: *Link, bytes: *const [open_prefix_size]u8) !*Peer {
        const from = std.mem.readInt(u64, bytes[8..16], .big);
        if (std.mem.readInt(u64, bytes[0..8], .big) != self.group or
            std.mem.readInt(u64, bytes[16..24], .big) != self.local_node or from == self.local_node) return error.Forbidden;
        return &self.peers[findPeer(self.voter_ids, from) orelse return error.Forbidden];
    }

    const batch_overhead = envelope_size + checkpoint_proof.hybrid_size;

    fn ownPeer(self: *const Link) !*const Peer {
        return &self.peers[findPeer(self.voter_ids, self.local_node) orelse return error.Forbidden];
    }

    // Both identities are pinned by the current membership.
    fn peerTranscript(self: *const Link, source: *const Peer, recipient: *const Peer, purpose: checkpoint_proof.Purpose, header: []const u8, payload: []const u8, classical: Signature) !checkpoint_proof.Transcript {
        return .{
            .purpose = purpose,
            .sender_key_id = source.activation_key_id,
            .recipient_key_id = recipient.activation_key_id,
            .route_digest = checkpoint_proof.routeDigest(purpose, &.{ &self.commitment, header, payload }),
            .classical_signature = classical,
        };
    }

    fn signPeerProof(self: *const Link, peer: *const Peer, purpose: checkpoint_proof.Purpose, header: []const u8, payload: []const u8, classical: Signature, output: []u8) !usize {
        const own = try self.ownPeer();
        const pin = own.activation_key_id;
        const signer = &self.activation_signer;
        if (!std.mem.eql(u8, &pin, &signer.root.key_id) or signer.root.root_incarnation != self.signer.root_incarnation) return error.Forbidden;
        const proof = try self.peerTranscript(own, peer, purpose, header, payload, classical);
        const signature = try purpose.family().signRaw(&signer.root, &proof.digest());
        const offset = if (purpose == .cohort_batch) @as(usize, 0) else signer.public.len;
        @memcpy(output[0..offset], signer.public[0..offset]);
        checkpoint_proof.encodeHybrid(&signature, output[offset..][0..checkpoint_proof.hybrid_size]);
        return offset + checkpoint_proof.hybrid_size;
    }

    fn verifyPeerProof(self: *Link, peer: *const Peer, purpose: checkpoint_proof.Purpose, header: []const u8, payload: []const u8, classical: Signature, extension: []const u8) !*const checkpoint_proof.PublicKey {
        const batch = purpose == .cohort_batch;
        if (extension.len != (if (batch) @as(usize, checkpoint_proof.hybrid_size) else handshake_extension_size)) return error.Forbidden;
        const public: *const checkpoint_proof.PublicKey = if (batch) cached: {
            try self.recv_mutex.lock(self.io);
            defer self.recv_mutex.unlock(self.io);
            break :cached peer.inbound_public orelse return error.StaleCohortChannel;
        } else extension[0..@sizeOf(checkpoint_proof.PublicKey)];
        const proof = try self.peerTranscript(peer, try self.ownPeer(), purpose, header, payload, classical);
        checkpoint_proof.verifyExtension(extension[extension.len - checkpoint_proof.hybrid_size ..], .{
            .transcript = proof,
            .public = public,
        }) catch return error.Forbidden;
        return public;
    }

    fn acceptOpen(self: *Link, bytes: []const u8, result: *[max_accept_size]u8) !usize {
        if (bytes.len != open_classical_size + handshake_extension_size) return error.Forbidden;
        const header = bytes[0..open_prefix_size];
        const peer = try self.sender(header);
        const classical = bytes[open_prefix_size..open_classical_size].*;
        signing.verify(peer.identity.public_key, &self.transcript("antfly/raft/cohort/open/v1", header, ""), classical) catch return error.Forbidden;
        const public = try self.verifyPeerProof(peer, .cohort_open, header, "", classical, bytes[open_classical_size..]);
        const channel = try self.pendingChannel(peer, header[24..].*, public);
        const signature = try self.signer.sign(&self.transcript("antfly/raft/cohort/accept/v1", header, &channel));
        result[0..96].* = channel ++ signature;
        return 96 + try self.signPeerProof(peer, .cohort_accept, header, &channel, signature, result[96..]);
    }

    fn pendingChannel(self: *Link, peer: *Peer, attempt: Token, public: *const checkpoint_proof.PublicKey) !Token {
        try self.recv_mutex.lock(self.io);
        defer self.recv_mutex.unlock(self.io);
        if (peer.inbound.pending == null or !std.mem.eql(u8, &peer.inbound.pending.?.attempt, &attempt)) {
            var channel: Token = undefined;
            try self.io.randomSecure(&channel);
            peer.inbound.pending = .{ .attempt = attempt, .channel = channel };
        }
        if (peer.inbound_public == null) {
            const retained = try self.alloc.create(checkpoint_proof.PublicKey);
            retained.* = public.*;
            peer.inbound_public = retained;
        }
        return peer.inbound.pending.?.channel;
    }

    // A live offer or rotation vote must not cross an activation boundary,
    // even if both physical roots and their verifier keys stay unchanged.
    // Rotation can precede activation. Bind that state to revision zero.
    fn policyTranscript(self: *const Link, purpose: checkpoint_proof.Purpose, header: []const u8, payload: []const u8, classical: Signature, resolved: *const CheckpointAuthority.Resolved) !checkpoint_proof.Transcript {
        const keys = &resolved.keys;
        if (resolved.policy_revision == 0) return error.InvalidCheckpointProofPolicy;
        if (purpose == .checkpoint_offer and resolved.policy_revision == null) return error.CheckpointProofDowngrade;
        var encoded: [8]u8 = undefined;
        std.mem.writeInt(u64, &encoded, resolved.policy_revision orelse 0, .big);
        const route = checkpoint_proof.routeDigest(purpose, &.{ &self.commitment, header, payload, &encoded });
        return .{
            .purpose = purpose,
            .sender_key_id = keys.sender_id,
            .recipient_key_id = keys.recipient_id,
            .route_digest = route,
            .classical_signature = classical,
        };
    }

    fn activationTranscript(self: *const Link, header: []const u8, payload: []const u8, classical: Signature, keys: *const CheckpointAuthority.Keys) checkpoint_proof.Transcript {
        return .{
            .purpose = .checkpoint_activation_request,
            .sender_key_id = keys.sender_id,
            .recipient_key_id = keys.recipient_id,
            .route_digest = checkpoint_proof.routeDigest(.checkpoint_activation_request, &.{ &self.commitment, header, payload }),
            .classical_signature = classical,
        };
    }

    fn requireMembershipBarrier(self: *const Link, request: MembershipRequest, leader: Identity, recipient: Identity) !void {
        if (!self.membership_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        const route = self.barrier_route orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        const cut = request.barrier;
        if (request.phase == .learner or leader.node_id == recipient.node_id or
            leader.node_id == route.outgoing or recipient.node_id == route.outgoing or
            (request.phase == .joint and leader.node_id == route.incoming) or
            request.node != recipient.node_id or cut.leader != leader.node_id or
            cut.data_group != self.group or cut.catalog_revision < route.catalog_floor or cut.leader_term < route.term_floor or
            !std.meta.eql(cut.metadata_incarnation, leader.metadata_incarnation) or
            !std.meta.eql(cut.metadata_incarnation, recipient.metadata_incarnation) or
            !std.meta.eql(cut.cohort, route.next) or !std.meta.eql(request.operation, route.operation))
            return error.Forbidden;
    }

    fn acceptMembershipBarrier(self: *Link, body: []const u8, result: *[BarrierFrame.reply_size]u8) !void {
        const receive = self.receiver.approve_membership_barrier orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        if (body.len != BarrierFrame.request_size) return error.Forbidden;
        const header = body[0..open_prefix_size];
        const peer = try self.sender(header);
        const payload = body[open_prefix_size..BarrierFrame.challenge_size];
        const request = try BarrierFrame.decode(payload);
        try self.requireMembershipBarrier(request, peer.identity, try self.localIdentity());
        const classical = body[BarrierFrame.challenge_size..BarrierFrame.request_end].*;
        signing.verify(peer.identity.public_key, &self.transcript(membership_request_domain, header, payload), classical) catch return error.Forbidden;
        _ = try self.verifyPeerProof(peer, .membership_barrier_request, header, payload, classical, body[BarrierFrame.request_end..]);

        // The authenticated sender and operation select a candidate only.
        // Approval must come from the owner's durable prefix and current term.
        const proof = try receive(self.receiver.ptr, peer.identity, request);
        const challenge = body[0..BarrierFrame.challenge_size];
        const approval = result[0..activation_proof.Approval.encoded_size];
        approval.* = proof.encode();
        const signed = try self.signer.sign(&self.transcript(membership_response_domain, challenge, approval));
        result[approval.len..BarrierFrame.reply_end].* = signed;
        const size = try self.signPeerProof(peer, .membership_barrier_response, challenge, approval, signed, result[BarrierFrame.reply_end..]);
        if (size != handshake_extension_size) return error.InvalidCheckpointProof;
    }

    /// Remote voters only. Do not hold the Raft owner lock over the network.
    /// Never count the routed reply directly. Round.accept verifies the
    /// embedded approval against the independently refreshed reporter pins.
    pub fn requestMembershipBarrier(self: *Link, executor: http.RequestExecutor, request: MembershipRequest, timeout_ms: u32) !activation_proof.Approval {
        if (!self.membership_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        const peer = &self.peers[findPeer(self.voter_ids, request.node) orelse return error.Forbidden];
        try self.requireMembershipBarrier(request, try self.localIdentity(), peer.identity);
        const endpoint = peer.endpoint orelse return error.MissingPeerEndpoint;
        if (self.max_bytes < BarrierFrame.request_size) return error.RequestTooLarge;
        var attempt: Token = undefined;
        try self.io.randomSecure(&attempt);
        const header = self.prefix(request.node, attempt);
        const payload = try BarrierFrame.encode(request);
        const classical = try self.signer.sign(&self.transcript(membership_request_domain, &header, &payload));
        var frame: [BarrierFrame.request_size]u8 = undefined;
        frame[0..BarrierFrame.request_end].* = header ++ payload ++ classical;
        const size = try self.signPeerProof(peer, .membership_barrier_request, &header, &payload, classical, frame[BarrierFrame.request_end..]);
        if (size != handshake_extension_size) return error.InvalidCheckpointProof;
        const deadline_ns = std.Io.Clock.awake.now(self.io).nanoseconds + @as(i96, timeout_ms) * std.time.ns_per_ms;
        var reply = self.sendRequest(executor, timeout_ms, endpoint, membership_barrier_path, &frame, BarrierFrame.reply_size) catch |err| retry: {
            // This route only observes the voter's durable cut and signs an
            // approval. Repeat the exact challenge once if its reply was lost.
            // The caller still refreshes the cut before accepting the approval.
            if (err != error.UpstreamResponseTruncated) return err;
            const remaining_ns = deadline_ns - std.Io.Clock.awake.now(self.io).nanoseconds;
            if (remaining_ns < std.time.ns_per_ms) return err;
            const remaining_ms: u32 = @intCast(@divFloor(remaining_ns, std.time.ns_per_ms));
            break :retry try self.sendRequest(executor, remaining_ms, endpoint, membership_barrier_path, &frame, BarrierFrame.reply_size);
        };
        defer reply.deinit(self.alloc);
        if (reply.status == 503) return error.ReadUnavailable;
        if (reply.status != 200) return error.CohortChannelRejected;
        if (reply.body.len != BarrierFrame.reply_size) return error.Forbidden;
        const challenge = frame[0..BarrierFrame.challenge_size];
        const approval = reply.body[0..activation_proof.Approval.encoded_size];
        const signed = reply.body[approval.len..BarrierFrame.reply_end].*;
        signing.verify(peer.identity.public_key, &self.transcript(membership_response_domain, challenge, approval), signed) catch return error.Forbidden;
        _ = try self.verifyPeerProof(peer, .membership_barrier_response, challenge, approval, signed, reply.body[BarrierFrame.reply_end..]);
        return activation_proof.Approval.decode(approval);
    }

    fn acceptCheckpointActivation(self: *Link, body: []const u8) !activation_proof.Approval {
        const receive = self.receiver.approve_checkpoint_activation orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        const authority = self.checkpoint_authority orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        if (body.len != checkpoint_activation_request_size) return error.Forbidden;
        const header = body[0..open_prefix_size];
        const peer = try self.sender(header);
        const payload = body[open_prefix_size..][0..activation_proof.Cut.encoded_size];
        const cut = try activation_proof.Cut.decode(payload);
        const local_identity = try self.localIdentity();
        if (cut.leader != peer.identity.node_id or cut.data_group != self.group or !std.mem.eql(u8, &cut.cohort, &self.commitment) or
            !std.mem.eql(u8, &cut.metadata_incarnation, &local_identity.metadata_incarnation) or !std.mem.eql(u8, header[24..], &cut.nonce))
            return error.Forbidden;
        const classical = body[checkpoint_activation_classical_end - @sizeOf(Signature) ..][0..@sizeOf(Signature)].*;
        try signing.verify(peer.identity.public_key, &self.transcript(checkpoint_activation_domain, header, payload), classical);
        const binding = try authority.resolve(authority.ptr, self.group, self.commitment, peer.identity, local_identity);
        const keys = &binding.keys;
        const activation_proof_transcript = self.activationTranscript(header, payload, classical, keys);
        try checkpoint_proof.verifyExtension(body[checkpoint_activation_classical_end..], .{ .transcript = activation_proof_transcript, .public = &keys.sender_public });
        return receive(self.receiver.ptr, peer.identity, cut);
    }

    /// The metadata apply path verifies the returned vote against the current
    /// roster and pin before retaining it.
    pub fn requestCheckpointActivation(self: *Link, executor: http.RequestExecutor, cut: activation_proof.Cut, node: u64, timeout_ms: u32) !activation_proof.Approval {
        if (self.membership_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        const authority = self.checkpoint_authority orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        if (cut.leader != self.local_node or cut.data_group != self.group or node == self.local_node or
            !std.mem.eql(u8, &cut.cohort, &self.commitment)) return error.Forbidden;
        const source = try self.localIdentity();
        const peer = &self.peers[findPeer(self.voter_ids, node) orelse return error.Forbidden];
        const base = peer.endpoint orelse return error.MissingPeerEndpoint;
        const binding = try authority.resolve(authority.ptr, self.group, self.commitment, source, peer.identity);
        const keys = &binding.keys;
        const header = self.prefix(node, cut.nonce);
        const payload = try cut.encode();
        const classical = try self.signer.sign(&self.transcript(checkpoint_activation_domain, &header, &payload));
        const activation_proof_transcript = self.activationTranscript(&header, &payload, classical, keys);
        const signature = try authority.sign(authority.ptr, source, activation_proof_transcript);
        var extension: [checkpoint_proof.hybrid_size]u8 = undefined;
        checkpoint_proof.encodeHybrid(&signature, &extension);
        const body = header ++ payload ++ classical ++ extension;
        var response_value = try self.sendRequest(executor, timeout_ms, base, checkpoint_activation_path, &body, activation_proof.Approval.encoded_size);
        defer response_value.deinit(self.alloc);
        if (response_value.status != 200) return error.CohortChannelRejected;
        return activation_proof.Approval.decode(response_value.body);
    }

    fn verifyRotationReadiness(self: *const Link, authority: CheckpointAuthority, source: Identity, destination: Identity, purpose: checkpoint_proof.Purpose, header: []const u8, payload: []const u8, classical: Signature, extension: []const u8) !void {
        const resolved = try authority.resolve(authority.ptr, self.group, self.commitment, source, destination);
        try checkpoint_proof.verifyExtension(extension, .{
            .transcript = try self.policyTranscript(purpose, header, payload, classical, &resolved),
            .public = &resolved.keys.sender_public,
        });
    }

    fn signRotationReadiness(self: *const Link, authority: CheckpointAuthority, source: Identity, destination: Identity, purpose: checkpoint_proof.Purpose, header: []const u8, payload: []const u8, classical: Signature, extension: *[checkpoint_proof.hybrid_size]u8) !usize {
        const resolved = try authority.resolve(authority.ptr, self.group, self.commitment, source, destination);
        const signature = try authority.sign(authority.ptr, source, try self.policyTranscript(purpose, header, payload, classical, &resolved));
        checkpoint_proof.encodeHybrid(&signature, extension);
        return extension.len;
    }

    fn acceptRotationReadiness(self: *Link, body: []const u8, result: *[rotation_response_max_size]u8) !usize {
        const check = self.receiver.rotation_readiness orelse return error.ReadUnavailable;
        const authority = self.checkpoint_authority orelse return error.ReadUnavailable;
        if (body.len != rotation_request_classical_end and body.len != rotation_request_classical_end + checkpoint_proof.hybrid_size)
            return error.Forbidden;
        const header = body[0..open_prefix_size];
        const peer = try self.sender(header);
        const payload = body[open_prefix_size..][0..RotationReadiness.encoded_size];
        const claim = try RotationReadiness.decode(payload);
        const identity = try self.localIdentity();
        const classical = body[open_prefix_size + RotationReadiness.encoded_size ..][0..@sizeOf(Signature)].*;
        try signing.verify(peer.identity.public_key, &self.transcript(rotation_request_domain, header, payload), classical);
        try self.verifyRotationReadiness(authority, peer.identity, identity, .rotation_readiness_request, header, payload, classical, body[rotation_request_classical_end..]);

        // Sign the exact nonce and request, so an earlier success cannot be
        // replayed after the peer has left the group.
        try check(self.receiver.ptr, peer.identity, claim);
        const signed = try self.signer.sign(&self.transcript(rotation_response_domain, header, payload));
        result[0..@sizeOf(Signature)].* = signed;
        const len = try self.signRotationReadiness(authority, identity, peer.identity, .rotation_readiness_response, header, payload, signed, result[@sizeOf(Signature)..]);
        try check(self.receiver.ptr, peer.identity, claim);
        return @sizeOf(Signature) + len;
    }

    pub fn requestRotationReadiness(self: *Link, executor: http.RequestExecutor, claim: RotationReadiness, voter: u64, timeout_ms: u32) !void {
        if (self.membership_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        const authority = self.checkpoint_authority orelse return error.ReadUnavailable;
        if (voter == self.local_node or claim.leader == self.local_node) return error.Forbidden;
        const identity = try self.localIdentity();
        const peer = &self.peers[findPeer(self.voter_ids, voter) orelse return error.Forbidden];
        const endpoint = peer.endpoint orelse return error.MissingPeerEndpoint;
        var nonce: Token = undefined;
        try self.io.randomSecure(&nonce);
        const header = self.prefix(voter, nonce);
        const payload = try claim.encode();
        const classical = try self.signer.sign(&self.transcript(rotation_request_domain, &header, &payload));
        var extension: [checkpoint_proof.hybrid_size]u8 = undefined;
        const len = try self.signRotationReadiness(authority, identity, peer.identity, .rotation_readiness_request, &header, &payload, classical, &extension);
        var body: [rotation_request_classical_end + checkpoint_proof.hybrid_size]u8 = undefined;
        body[0..rotation_request_classical_end].* = header ++ payload ++ classical;
        @memcpy(body[rotation_request_classical_end..][0..len], extension[0..len]);
        var reply = try self.sendRequest(executor, timeout_ms, endpoint, rotation_readiness_path, body[0 .. rotation_request_classical_end + len], rotation_response_max_size);
        defer reply.deinit(self.alloc);
        if (reply.status != 200) return error.CohortChannelRejected;
        if (reply.body.len < @sizeOf(Signature)) return error.Forbidden;
        const signature = reply.body[0..@sizeOf(Signature)].*;
        try signing.verify(peer.identity.public_key, &self.transcript(rotation_response_domain, &header, &payload), signature);
        try self.verifyRotationReadiness(authority, peer.identity, identity, .rotation_readiness_response, &header, &payload, signature, reply.body[@sizeOf(Signature)..]);
    }

    /// Count an original-cohort majority excluding the target. Require the
    /// current leader first, then stop as soon as enough other peers respond.
    pub fn requireRotationQuorum(link: *Link, executor: http.RequestExecutor, voters: []const u64, claim: RotationReadiness, context: local.api_operation.RequestContext) !void {
        if (voters.len < 3 or claim.leader == link.local_node or
            !std.mem.eql(u64, voters, link.voter_ids) or
            std.mem.indexOfScalar(u64, voters, claim.leader) == null)
            return error.ReadUnavailable;
        try context.ensureActive();
        const leader_timeout = @min(try context.remainingTimeoutMs() orelse 1000, 1000);
        try link.requestRotationReadiness(executor, claim, claim.leader, leader_timeout);
        const needed = voters.len / 2 + 1;
        var confirmed: usize = 1;
        for (voters) |voter| {
            if (voter == link.local_node or voter == claim.leader) continue;
            try context.ensureActive();
            const timeout_ms = @min(try context.remainingTimeoutMs() orelse 1000, 1000);
            link.requestRotationReadiness(executor, claim, voter, timeout_ms) catch |err| switch (err) {
                error.OutOfMemory, error.Canceled, error.Cancelled => return err,
                else => continue,
            };
            confirmed += 1;
            if (confirmed == needed) return context.ensureActive();
        }
        return error.ReadUnavailable;
    }

    fn localIdentity(self: *const Link) !Identity {
        return self.memberIdentity(self.local_node);
    }

    /// Copy an identity from the immutable cohort verified at mount time.
    /// Current checkpoint policy and root pins still come from the catalog.
    pub fn memberIdentity(self: *const Link, node: u64) !Identity {
        const index = findPeer(self.voter_ids, node) orelse return error.Forbidden;
        return self.peers[index].identity;
    }

    fn verifyCheckpointOffer(self: *const Link, source: Identity, header: []const u8, payload: []const u8, classical: Signature, extension: []const u8) !void {
        const authority = self.checkpoint_authority orelse return error.InvalidCheckpointVerifier;
        const resolved = try authority.resolve(authority.ptr, self.group, self.commitment, source, try self.localIdentity());
        try checkpoint_proof.verifyExtension(extension, .{
            .transcript = try self.policyTranscript(.checkpoint_offer, header, payload, classical, &resolved),
            .public = &resolved.keys.sender_public,
        });
    }

    fn signCheckpointOffer(self: *const Link, recipient: Identity, header: []const u8, payload: []const u8, classical: Signature, output: *[checkpoint_proof.hybrid_size]u8) !usize {
        const authority = self.checkpoint_authority orelse return error.InvalidCheckpointVerifier;
        const source = try self.localIdentity();
        const resolved = try authority.resolve(authority.ptr, self.group, self.commitment, source, recipient);
        const signature = try authority.sign(authority.ptr, source, try self.policyTranscript(.checkpoint_offer, header, payload, classical, &resolved));
        checkpoint_proof.encodeHybrid(&signature, output);
        return output.len;
    }

    fn acceptEnvelope(self: *Link, body: []const u8, checkpoint: bool) !void {
        if (body.len <= envelope_size) return error.Forbidden;
        const prefix_bytes = body[0..batch_prefix_size];
        const peer = try self.sender(prefix_bytes[0..open_prefix_size]);
        const end = if (checkpoint) envelope_size + CheckpointOffer.encoded_size else body.len -| checkpoint_proof.hybrid_size;
        if (end <= envelope_size) return error.Forbidden;
        if (checkpoint and body.len != end and body.len != end + checkpoint_proof.hybrid_size) return error.Forbidden;
        const payload = body[envelope_size..end];
        const classical = body[batch_prefix_size..envelope_size].*;
        const domain = if (checkpoint) checkpoint_domain else batch_domain;
        signing.verify(peer.identity.public_key, &self.transcript(domain, prefix_bytes, payload), classical) catch return error.Forbidden;
        if (checkpoint) {
            try self.verifyCheckpointOffer(peer.identity, prefix_bytes, payload, classical, body[end..]);
        } else {
            _ = try self.verifyPeerProof(peer, .cohort_batch, prefix_bytes, payload, classical, body[end..]);
        }
        const sequence = std.mem.readInt(u64, prefix_bytes[open_prefix_size..][0..8], .big);
        const channel = prefix_bytes[24..open_prefix_size].*;

        try self.recv_mutex.lock(self.io);
        defer self.recv_mutex.unlock(self.io);
        const active = peer.inbound.active;
        const pending = peer.inbound.pending;
        const matches_active = if (active) |existing| std.mem.eql(u8, &existing.channel, &channel) else false;
        const matches_pending = if (pending) |existing| std.mem.eql(u8, &existing.channel, &channel) else false;
        if (!matches_active and !matches_pending) return error.StaleCohortChannel;
        if (sequence == 0 or (matches_active and sequence <= active.?.sequence)) return error.ReplayedCohortBatch;

        if (checkpoint) {
            const receive = self.receiver.checkpoint orelse return error.ManagedPrimaryKeyPolicyUnavailable;
            try receive(self.receiver.ptr, peer.identity, try CheckpointOffer.decode(payload));
        } else {
            const codec = raft.runtime.BinaryCodec.codec();
            const decoded = try codec.decodeFrame(self.alloc, .{ .bytes = @constCast(payload), .media_type = media_type });
            defer codec.freeDecoded(self.alloc, decoded);
            if (decoded != .raft_peer_batch) return error.Forbidden;
            const batch = decoded.raft_peer_batch;
            if (batch.peer_id != self.local_node or batch.groups.len != 1 or batch.groups[0].group_id != self.group or
                batch.groups[0].messages.len == 0) return error.Forbidden;
            try self.receiver.accept(self.receiver.ptr, peer.identity, batch);
        }
        peer.inbound.active = .{ .channel = channel, .sequence = sequence };
        if (matches_pending) peer.inbound.pending = null;
    }

    const contribution_size = @sizeOf(RowActivation.Contribution);

    fn acceptRowActivation(self: *Link, body: []const u8, protocol: RowActivation.Protocol, output: *[@sizeOf(Signature) + contribution_size]u8) !usize {
        if (body.len != activation_request_size + contribution_size) return error.Forbidden;
        const header = body[0..open_prefix_size];
        const peer = try self.sender(header);
        const term_bytes = body[open_prefix_size..][0..8];
        const request_digest = self.transcript(try rowActivationDomain(protocol), header, term_bytes);
        const classical = body[open_prefix_size + 8 ..][0..64].*;
        signing.verify(peer.identity.public_key, &request_digest, classical) catch return error.Forbidden;
        const tail = body[activation_request_size..];
        try RowActivation.verifyContribution(tail[0..contribution_size], peer.activation_key_id, .request, &request_digest, classical);
        const challenge: RowActivation.Challenge = .{
            .cohort_digest = self.commitment,
            .term = std.mem.readInt(u64, term_bytes, .big),
            .nonce = header[24..].*,
            .protocol = protocol,
        };
        const approval = try challenge.transcript();
        const signature = try self.signer.sign(&approval);
        output[0..64].* = signature;
        output[64..].* = try self.activation_signer.countersign(.approval, &approval, signature);
        return output.len;
    }

    pub fn handle(self: *Link, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
        if (req.method != .POST) return response(a, 405, "");
        if (req.body.len > self.max_bytes) return response(a, 413, "");
        if (std.mem.eql(u8, req.uri, membership_barrier_path)) {
            if (!self.membership_only or self.receiver.approve_membership_barrier == null) return response(a, 404, "");
            var result: [BarrierFrame.reply_size]u8 = undefined;
            self.acceptMembershipBarrier(req.body, &result) catch |err| switch (err) {
                error.OutOfMemory, error.Canceled, error.Cancelled => return err,
                error.ReadUnavailable, error.MetadataUnavailable, error.PlacementNotReady, error.MembershipEntryUnavailable => return response(a, 503, ""),
                else => return response(a, 403, ""),
            };
            return response(a, 200, &result);
        }
        if (self.membership_only and !std.mem.eql(u8, req.uri, open_path) and !std.mem.eql(u8, req.uri, batch_path))
            return response(a, 404, "");
        if (std.mem.eql(u8, req.uri, open_path)) {
            var result: [max_accept_size]u8 = undefined;
            const size = self.acceptOpen(req.body, &result) catch |err| switch (err) {
                error.Forbidden => return response(a, 403, ""),
                else => return err,
            };
            return response(a, 200, result[0..size]);
        }
        if (rowActivationProtocol(req.uri)) |protocol| {
            var result: [@sizeOf(Signature) + contribution_size]u8 = undefined;
            const size = self.acceptRowActivation(req.body, protocol, &result) catch return response(a, 403, "");
            return response(a, 200, result[0..size]);
        }
        if (std.mem.eql(u8, req.uri, checkpoint_activation_path)) {
            if (self.receiver.approve_checkpoint_activation == null) return response(a, 404, "");
            const approval = self.acceptCheckpointActivation(req.body) catch |err| switch (err) {
                error.OutOfMemory, error.Canceled, error.Cancelled => return err,
                error.ReadUnavailable, error.MetadataUnavailable => return response(a, 503, ""),
                else => return response(a, 403, ""),
            };
            return response(a, 200, &approval.encode());
        }
        if (std.mem.eql(u8, req.uri, rotation_readiness_path)) {
            var result: [rotation_response_max_size]u8 = undefined;
            const len = self.acceptRotationReadiness(req.body, &result) catch |err| switch (err) {
                error.OutOfMemory, error.Canceled, error.Cancelled => return err,
                error.ReadUnavailable, error.MetadataUnavailable => return response(a, 503, ""),
                else => return response(a, 403, ""),
            };
            return response(a, 200, result[0..len]);
        }
        const checkpoint = std.mem.eql(u8, req.uri, checkpoint_path);
        if (!checkpoint and !std.mem.eql(u8, req.uri, batch_path)) return response(a, 404, "");
        if (checkpoint and self.receiver.checkpoint == null) return response(a, 404, "");
        self.acceptEnvelope(req.body, checkpoint) catch |err| switch (err) {
            error.StaleCohortChannel => return response(a, 409, "stale channel"),
            error.ReplayedCohortBatch => return response(a, 403, "replayed batch"),
            error.OutOfMemory, error.Canceled, error.Cancelled => return err,
            error.ReadUnavailable => return response(a, if (checkpoint) 503 else 403, ""),
            else => return response(a, 403, ""),
        };
        return response(a, 202, "");
    }

    fn sendRequest(self: *Link, executor: http.RequestExecutor, timeout_ms: u32, base: []const u8, path: []const u8, body: []const u8, max_response: usize) !http.HttpResponse {
        const uri = try std.fmt.allocPrint(self.alloc, "{s}{s}", .{ std.mem.trimEnd(u8, base, "/"), path });
        defer self.alloc.free(uri);
        return executor.execute(self.alloc, .{
            .method = .POST,
            .uri = uri,
            .content_type = media_type,
            .body = body,
            .timeout_ms = timeout_ms,
            .max_response_bytes = max_response,
        });
    }

    fn establish(self: *Link, peer: *Peer, executor: http.RequestExecutor, timeout_ms: u32) !void {
        var attempt: Token = undefined;
        try self.io.randomSecure(&attempt);
        const header = self.prefix(peer.identity.node_id, attempt);
        const signature = try self.signer.sign(&self.transcript("antfly/raft/cohort/open/v1", &header, ""));
        var proof: [open_classical_size + handshake_extension_size]u8 = undefined;
        proof[0..open_classical_size].* = header ++ signature;
        const size = open_classical_size + try self.signPeerProof(peer, .cohort_open, &header, "", signature, proof[open_classical_size..]);
        const expected = max_accept_size;
        var received = try self.sendRequest(executor, timeout_ms, peer.endpoint.?, open_path, proof[0..size], expected);
        defer received.deinit(self.alloc);
        if (received.status != 200 or received.body.len != expected) return error.CohortChannelUnavailable;
        const channel = received.body[0..32];
        signing.verify(peer.identity.public_key, &self.transcript("antfly/raft/cohort/accept/v1", &header, channel), received.body[32..96].*) catch return error.Forbidden;
        _ = try self.verifyPeerProof(peer, .cohort_accept, &header, channel, received.body[32..96].*, received.body[96..]);
        peer.outbound = .{ .channel = channel.*, .sequence = 0 };
    }

    /// Run the version preflight off the Raft progress lane. Each request is
    /// authenticated to the exact enrolled root and shares one read deadline.
    pub fn collectRowActivation(self: *Link, a: std.mem.Allocator, term: u64, deadline_ns: i96, protocol: RowActivation.Protocol) ![]u8 {
        if (self.membership_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        const domain = try rowActivationDomain(protocol);
        const path = switch (protocol) {
            .protected_wal => row_activation_path,
            .operation_wal => row_operation_path,
            .no_match_wal => row_no_match_path,
        };
        var nonce: Token = undefined;
        try self.io.randomSecure(&nonce);
        const challenge: RowActivation.Challenge = .{ .cohort_digest = self.commitment, .term = term, .nonce = nonce, .protocol = protocol };
        const signed_challenge = try challenge.transcript();
        var signatures: [RowActivation.max_voters]Signature = undefined;
        if (self.peers.len > signatures.len) return error.InvalidManagedApplyIdentity;
        const contributions = try a.alloc(RowActivation.Contribution, self.peers.len);
        defer a.free(contributions);
        for (self.peers, signatures[0..self.peers.len], contributions) |peer, *signature, *contribution| {
            const remaining_ns = deadline_ns - std.Io.Clock.awake.now(self.io).nanoseconds;
            if (remaining_ns <= 0) return error.DeadlineExceeded;
            if (peer.identity.node_id == self.local_node) {
                signature.* = try self.signer.sign(&signed_challenge);
                const signer = &self.activation_signer;
                if (!std.crypto.timing_safe.eql([32]u8, signer.root.key_id, peer.activation_key_id)) return error.StoreRootEnrollmentChanged;
                contribution.* = try signer.countersign(.approval, &signed_challenge, signature.*);
                continue;
            }
            const endpoint = peer.endpoint orelse return error.MissingPeerEndpoint;
            const header = self.prefix(peer.identity.node_id, nonce);
            var term_bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &term_bytes, term, .big);
            const request_digest = self.transcript(domain, &header, &term_bytes);
            const proof = try self.signer.sign(&request_digest);
            var body: [activation_request_size + contribution_size]u8 = undefined;
            body[0..activation_request_size].* = header ++ term_bytes ++ proof;
            body[activation_request_size..].* = try self.activation_signer.countersign(.request, &request_digest, proof);
            const timeout_ms: u32 = @intCast(@min(std.math.maxInt(u32), @divFloor(remaining_ns - 1, std.time.ns_per_ms) + 1));
            const expected = @sizeOf(Signature) + contribution_size;
            var received = try self.sendRequest(self.executor, timeout_ms, endpoint, path, &body, expected);
            defer received.deinit(self.alloc);
            if (received.status != 200 or received.body.len != expected) return error.TableTopologyProtocolUpgradeRequired;
            signature.* = received.body[0..64].*;
            signing.verify(peer.identity.public_key, &signed_challenge, signature.*) catch return error.Forbidden;
            contribution.* = received.body[64..][0..contribution_size].*;
            try RowActivation.verifyContribution(contribution, peer.activation_key_id, .approval, &signed_challenge, signature.*);
        }
        return (RowActivation{ .challenge = challenge, .signatures = signatures[0..self.peers.len], .contributions = contributions }).encode(a);
    }

    pub const LearnerDelivery = struct {
        mutex: *std.Io.Mutex,
        io: std.Io,

        pub fn release(self: LearnerDelivery) void {
            self.mutex.unlock(self.io);
        }
    };

    /// The private receiver has one pending channel per source voter. Drain
    /// a live delivery and keep its next heartbeat from replacing the
    /// bootstrap sender's channel between open and prefix acceptance.
    pub fn reserveLearnerDelivery(self: *Link, node: u64) !LearnerDelivery {
        if (!self.membership_only or node == self.local_node) return error.Forbidden;
        const peer = &self.peers[findPeer(self.voter_ids, node) orelse return error.Forbidden];
        try peer.membership_delivery.lock(self.io);
        return .{ .mutex = &peer.membership_delivery, .io = self.io };
    }

    /// The bootstrap sender must observe the receiver's explicit HTTP
    /// acceptance. Ordinary Raft delivery may instead defer a failed batch.
    pub fn sendLearnerPrefix(self: *Link, message: raft.core.Message) !void {
        if (!self.membership_only or self.driver != null or message.msg_type != .append_entries or
            message.entries.len == 0 or message.from != self.local_node or message.to == self.local_node or
            message.commit_index != message.entries[message.entries.len - 1].index) return error.Forbidden;
        try self.sendBatch(.{ .peer_id = message.to, .groups = &.{.{ .group_id = self.group, .messages = &.{message} }} });
    }

    fn sendBatch(self: *Link, batch: raft.runtime.transport_iface.PeerBatch) !void {
        const peer = &self.peers[findPeer(self.voter_ids, batch.peer_id) orelse return error.Forbidden];
        const base = peer.endpoint orelse return error.MissingPeerEndpoint;
        if (batch.groups.len != 1 or batch.groups[0].group_id != self.group or batch.groups[0].messages.len == 0) return error.InvalidArgument;
        for (batch.groups[0].messages) |msg| if (msg.msg_type == .snapshot or msg.snapshot != null) {
            return error.InvalidSnapshotRetention;
        };
        const codec = raft.runtime.BinaryCodec.codec();
        const frame = try codec.encodePeerBatch(self.alloc, batch);
        defer codec.freeFrame(self.alloc, frame);
        if (frame.bytes.len > self.max_bytes -| batch_overhead) return error.RequestTooLarge;
        if (self.driver) |driver| {
            const heartbeat = for (batch.groups[0].messages) |msg| {
                if (msg.msg_type != .heartbeat or msg.context.len != 0) break false;
            } else true;
            return driver.frameDriver().sendFrame(.{
                .source_id = self.local_node,
                .peer_id = batch.peer_id,
                .endpoint = .{ .protocol = .http1, .address = base },
                .frame = frame,
                .group_ids = &.{self.group},
                .replaceable_heartbeat = heartbeat,
            });
        }
        return deliver(self, .{
            .source_id = self.local_node,
            .peer_id = batch.peer_id,
            .base_uri = base,
            .body = frame.bytes,
            .content_type = frame.media_type,
        }, self.executor, 1_000);
    }

    /// init authenticated these identities against the exact cohort bytes.
    /// The returned voter IDs are borrowed until the mount is released.
    pub fn checkpointVoters(self: *const Link, group: u64, commitment: [32]u8, local_identity: Identity, remote_identity: Identity) ![]const u64 {
        if (self.membership_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        if (self.group != group or self.local_node != local_identity.node_id or remote_identity.node_id == self.local_node or
            !std.crypto.timing_safe.eql([32]u8, self.commitment, commitment)) return error.StoreRootEnrollmentChanged;
        for ([_]Identity{ local_identity, remote_identity }) |identity| {
            const index = findPeer(self.voter_ids, identity.node_id) orelse return error.StoreRootEnrollmentChanged;
            if (!std.meta.eql(self.peers[index].identity, identity)) return error.StoreRootEnrollmentChanged;
        }
        return self.voter_ids;
    }

    pub fn checkpointDonorBase(self: *const Link, node: u64) ![]const u8 {
        const index = findPeer(self.voter_ids, node) orelse return error.Forbidden;
        return self.peers[index].endpoint orelse error.MissingPeerEndpoint;
    }

    pub fn acknowledgeCheckpoint(self: *Link, donor: u64, term: u64, index: u64) !void {
        try self.sendBatch(.{ .peer_id = donor, .groups = &.{.{ .group_id = self.group, .messages = &.{.{
            .msg_type = .append_entries_response,
            .from = self.local_node,
            .to = donor,
            .term = term,
            .log_index = index,
        }} }} });
    }

    pub fn resetCheckpointAttempts(self: *Link) void {
        self.checkpoint_mutex.lockUncancelable(self.io);
        defer self.checkpoint_mutex.unlock(self.io);
        for (self.peers) |*peer| peer.checkpoint = null;
    }

    /// Enqueue the signed offer on the same per-peer sender as Raft batches
    /// so it shares sequence order without racing the worker's channel state.
    pub fn announceCheckpoint(self: *Link, key: snapshots.SnapshotAttemptKey, offer: CheckpointOffer) !void {
        if (self.membership_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        const peer = &self.peers[findPeer(self.voter_ids, key.to) orelse return error.Forbidden];
        const base = peer.endpoint orelse return error.MissingPeerEndpoint;
        const driver = self.driver orelse return error.CohortChannelUnavailable;
        if (offer.leader_term != key.term or offer.index < key.snapshot_index or CheckpointOffer.encoded_size > self.max_bytes - envelope_size)
            return error.InvalidSnapshotRetention;
        var attempt: [8]u8 = undefined;
        std.mem.writeInt(u64, &attempt, key.attempt_generation, .big);
        var bytes = attempt ++ try offer.encode();
        {
            self.checkpoint_mutex.lockUncancelable(self.io);
            defer self.checkpoint_mutex.unlock(self.io);
            const queued = if (peer.checkpoint) |*current| current else return error.ReadUnavailable;
            if (!std.meta.eql(queued.key, key) or queued.phase != .preparing) return error.ReadUnavailable;
            queued.phase = .delivering;
        }
        errdefer self.completeCheckpointDelivery(peer, key.attempt_generation, false);
        try driver.frameDriver().sendFrame(.{
            .source_id = self.local_node,
            .peer_id = key.to,
            .endpoint = .{ .protocol = .http1, .address = base },
            .frame = .{ .bytes = &bytes, .media_type = checkpoint_media_type },
            .group_ids = &.{self.group},
        });
    }

    fn submitCheckpoint(ptr: *anyopaque, req: snapshots.SnapshotSendRequest) !snapshots.AsyncSnapshotSubmitResult {
        const self: *Link = @ptrCast(@alignCast(ptr));
        if (self.membership_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        if (req.group_id != self.group or req.from != self.local_node or req.to == self.local_node or
            req.term == 0 or req.snapshot.metadata.index == 0 or req.snapshot.metadata.term == 0 or req.attempt_generation == 0)
            return error.InvalidSnapshotRetention;
        const peer = &self.peers[findPeer(self.voter_ids, req.to) orelse return error.Forbidden];
        const key = snapshots.SnapshotAttemptKey.fromRequest(req);
        self.checkpoint_mutex.lockUncancelable(self.io);
        defer self.checkpoint_mutex.unlock(self.io);
        if (peer.checkpoint) |current| {
            if (std.meta.eql(current.key, key)) return .duplicate;
            return .{ .retry_later = .{ .retry_after_ms = 25 } };
        }
        peer.checkpoint = .{ .key = key };
        return .accepted;
    }

    pub fn takeCheckpoint(self: *Link) ?snapshots.SnapshotAttemptKey {
        self.checkpoint_mutex.lockUncancelable(self.io);
        defer self.checkpoint_mutex.unlock(self.io);
        for (self.peers) |*peer| if (peer.checkpoint) |*attempt| {
            if (attempt.phase != .queued) continue;
            attempt.phase = .preparing;
            return attempt.key;
        };
        return null;
    }

    pub fn failCheckpoint(self: *Link, key: snapshots.SnapshotAttemptKey) void {
        const peer = &self.peers[findPeer(self.voter_ids, key.to) orelse return];
        self.checkpoint_mutex.lockUncancelable(self.io);
        defer self.checkpoint_mutex.unlock(self.io);
        if (peer.checkpoint) |*attempt| {
            if (std.meta.eql(attempt.key, key) and attempt.phase == .preparing) attempt.phase = .failed;
        }
    }

    fn completeCheckpointDelivery(self: *Link, peer: *Peer, generation: u64, delivered: bool) void {
        self.checkpoint_mutex.lockUncancelable(self.io);
        defer self.checkpoint_mutex.unlock(self.io);
        if (peer.checkpoint) |*attempt| {
            if (attempt.key.attempt_generation == generation and attempt.phase == .delivering)
                attempt.phase = if (delivered) .delivered else .failed;
        }
    }

    fn canDeliverCheckpoint(self: *Link, peer: *Peer, generation: u64) bool {
        self.checkpoint_mutex.lockUncancelable(self.io);
        defer self.checkpoint_mutex.unlock(self.io);
        const attempt = peer.checkpoint orelse return false;
        return attempt.key.attempt_generation == generation and attempt.phase == .delivering;
    }

    fn drainCheckpointCompletions(ptr: *anyopaque, out: []snapshots.SnapshotCompletion) usize {
        const self: *Link = @ptrCast(@alignCast(ptr));
        self.checkpoint_mutex.lockUncancelable(self.io);
        defer self.checkpoint_mutex.unlock(self.io);
        var count: usize = 0;
        for (self.peers) |*peer| {
            if (count == out.len) break;
            const attempt = peer.checkpoint orelse continue;
            if (attempt.phase != .delivered and attempt.phase != .failed) continue;
            const key = attempt.key;
            out[count] = .{
                .group_id = key.group_id,
                .incarnation = key.incarnation,
                .from = key.from,
                .to = key.to,
                .term = key.term,
                .attempt_generation = key.attempt_generation,
                .snapshot_index = key.snapshot_index,
                .snapshot_term = key.snapshot_term,
                .status = if (attempt.phase == .delivered) .delivered else .failed,
            };
            peer.checkpoint = null;
            count += 1;
        }
        return count;
    }

    fn cancelCheckpoint(ptr: *anyopaque, key: snapshots.SnapshotAttemptKey) void {
        const self: *Link = @ptrCast(@alignCast(ptr));
        const peer = &self.peers[findPeer(self.voter_ids, key.to) orelse return];
        self.checkpoint_mutex.lockUncancelable(self.io);
        defer self.checkpoint_mutex.unlock(self.io);
        if (peer.checkpoint) |attempt| if (std.meta.eql(attempt.key, key)) {
            peer.checkpoint = null;
        };
    }

    /// Raft retains its original attempt identity. Only the fixed-size
    /// checkpoint offer is sent on the cohort channel.
    pub fn snapshotTransport(self: *Link) snapshots.SnapshotTransport {
        return .{
            .ptr = self,
            .sender = .{ .asynchronous = .{
                .submit_snapshot = submitCheckpoint,
                .drain_completions = drainCheckpointCompletions,
                .cancel_submission = cancelCheckpoint,
            } },
            .vtable = &.{},
        };
    }

    fn deliver(ptr: *anyopaque, batch: sender_driver.SendBatch, executor: http.RequestExecutor, timeout_ms: u32) anyerror!void {
        const self: *Link = @ptrCast(@alignCast(ptr));
        const peer = &self.peers[findPeer(self.voter_ids, batch.peer_id) orelse return error.Forbidden];
        const base = peer.endpoint orelse return error.MissingPeerEndpoint;
        if (!std.mem.eql(u8, base, batch.base_uri) or batch.source_id != self.local_node) return error.Forbidden;
        // A busy learner lane only defers this peer's regenerable Raft
        // traffic. Never hold up the other voters on the same sender worker.
        if (self.membership_only and !peer.membership_delivery.tryLock()) return error.CohortChannelUnavailable;
        defer if (self.membership_only) peer.membership_delivery.unlock(self.io);
        const checkpoint = std.mem.eql(u8, batch.content_type, checkpoint_media_type);
        const attempt = if (checkpoint) std.mem.readInt(u64, batch.body[0..8], .big) else 0;
        const payload = if (checkpoint) batch.body[8..] else batch.body;
        var delivered = false;
        defer if (checkpoint) self.completeCheckpointDelivery(peer, attempt, delivered);
        const domain = if (checkpoint) checkpoint_domain else batch_domain;
        const base_size = envelope_size + payload.len;
        const extension_capacity: usize = if (!checkpoint) batch_overhead - envelope_size else if (self.checkpoint_authority != null) checkpoint_proof.hybrid_size else 0;
        if (base_size > self.max_bytes or (!checkpoint and extension_capacity > self.max_bytes - base_size)) return error.RequestTooLarge;
        const body = try self.alloc.alloc(u8, base_size + extension_capacity);
        defer self.alloc.free(body);
        @memcpy(body[envelope_size..base_size], payload);
        for (0..2) |_| {
            if (checkpoint and !self.canDeliverCheckpoint(peer, attempt)) return error.CohortChannelUnavailable;
            if (peer.outbound.channel == null or peer.outbound.sequence == std.math.maxInt(u64)) try self.establish(peer, executor, timeout_ms);
            peer.outbound.sequence += 1;
            body[0..open_prefix_size].* = self.prefix(peer.identity.node_id, peer.outbound.channel.?);
            std.mem.writeInt(u64, body[open_prefix_size..][0..8], peer.outbound.sequence, .big);
            const header = body[0..batch_prefix_size];
            const classical = try self.signer.sign(&self.transcript(domain, header, payload));
            body[batch_prefix_size..envelope_size].* = classical;
            const extension_size = if (!checkpoint)
                try self.signPeerProof(peer, .cohort_batch, header, payload, classical, body[base_size..])
            else if (extension_capacity != 0)
                try self.signCheckpointOffer(peer.identity, header, payload, classical, body[base_size..][0..checkpoint_proof.hybrid_size])
            else
                0;
            const message = body[0 .. base_size + extension_size];
            if (message.len > self.max_bytes) return error.RequestTooLarge;
            var received = try self.sendRequest(executor, timeout_ms, base, if (checkpoint) checkpoint_path else batch_path, message, 128);
            defer received.deinit(self.alloc);
            if (received.status == 202) {
                delivered = true;
                return;
            }
            if (received.status != 409 or !std.mem.eql(u8, received.body, "stale channel")) return error.CohortChannelRejected;
            peer.outbound.channel = null;
        }
        return error.CohortChannelUnavailable;
    }

    fn sendAttempt(self: *Link, batch: raft.runtime.transport_iface.PeerBatch) !void {
        self.sendBatch(batch) catch |err| switch (err) {
            error.OutOfMemory, error.InvalidArgument, error.RequestTooLarge => return err,
            // An unavailable member must not keep the remainder of the
            // cohort from making progress. Raft retransmits unacknowledged entries.
            else => std.log.debug("managed cohort peer delivery deferred group={d} peer={d} err={s}", .{ self.group, batch.peer_id, @errorName(err) }),
        };
    }

    fn sendPeerBatches(ptr: *anyopaque, batches: []const raft.runtime.transport_iface.PeerBatch) anyerror!void {
        const self: *Link = @ptrCast(@alignCast(ptr));
        for (batches) |batch| try self.sendAttempt(batch);
    }

    fn sendMessages(ptr: *anyopaque, group: u64, messages: []const raft.core.Message) anyerror!void {
        const self: *Link = @ptrCast(@alignCast(ptr));
        for (messages) |msg| {
            try self.sendAttempt(.{ .peer_id = msg.to, .groups = &.{.{ .group_id = group, .messages = &.{msg} }} });
        }
    }

    /// The Raft owner serializes submissions. The delivery driver serializes
    /// each peer's channel and may send to independent peers concurrently.
    pub fn transport(self: *Link) raft.runtime.transport_iface.Transport {
        return .{ .ptr = self, .vtable = &.{ .send_messages = sendMessages, .send_peer_batches = sendPeerBatches } };
    }
};

test "native Raft link authenticates the committed range plan and exact store roots" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.createDir(io, "left", .default_dir);
    try tmp.dir.createDir(io, "right", .default_dir);
    const left_path = try tmp.dir.realPathFileAlloc(io, "left", a);
    defer a.free(left_path);
    const right_path = try tmp.dir.realPathFileAlloc(io, "right", a);
    defer a.free(right_path);
    var left = try signing.loadOrCreate(a, io, left_path);
    defer std.crypto.secureZero(u8, &left.seed);
    var right = try signing.loadOrCreate(a, io, right_path);
    defer std.crypto.secureZero(u8, &right.seed);
    var left_pq = try signing.preparePqIdentity(a, io, left_path);
    defer std.crypto.secureZero(u8, &left_pq.seed);
    var right_pq = try signing.preparePqIdentity(a, io, right_path);
    defer std.crypto.secureZero(u8, &right_pq.seed);

    const group = 31;
    const authority: @import("../../metadata/managed_primary_placement.zig").Authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') };
    const table = @import("../../metadata/table_manager.zig");
    const Placement = @import("../reconciler.zig").PlacementIntent;
    var stores = [_]table.StoreRecord{
        .{ .node_id = 3, .store_id = 9, .replica_root_incarnation = left.root_incarnation, .replica_root_public_key = left.public_key, .raft_url = "https://left.test" },
        .{ .node_id = 5, .store_id = 11, .replica_root_incarnation = right.root_incarnation, .replica_root_public_key = right.public_key, .raft_url = "https://right.test" },
    };
    var placements = [_]Placement{
        .{ .record = .{ .group_id = group, .local_node_id = 3, .replica_id = 1, .metadata_version = 1, .bootstrap_mode = .empty }, .store_id = 9, .peer_node_ids = &.{ 3, 5 }, .serving_state = .planned },
        .{ .record = .{ .group_id = group, .local_node_id = 5, .replica_id = 2, .metadata_version = 1, .bootstrap_mode = .empty }, .store_id = 11, .peer_node_ids = &.{ 3, 5 }, .serving_state = .planned },
    };
    var cut: native_birth.PreparationCut = .{
        .authority = authority,
        .epoch = 1,
        .table = .{ .name = "accounts", .table_id = 7, .storage = .{ .primary_key_policy_id = .{ .bytes = @splat(9) } }, .desired_replica_count = 2 },
        .range = .{ .group_id = group, .range_id = 9, .table_id = 7, .start_key = "", .end_key = null, .doc_identity_shard_id = group, .doc_identity_range_id = 9 },
        .stores = &stores,
        .placements = &placements,
    };
    const Test = struct {
        fn reject(_: *anyopaque, _: Identity, _: raft.runtime.transport_iface.PeerBatch) !void {
            return error.Forbidden;
        }
    };
    const receiver: Receiver = .{ .ptr = &cut, .accept = Test.reject };
    try std.testing.expectError(error.StorageOwnerAdmissionPending, Link.initNative(a, io, left_path, authority, &cut, 3, 9, undefined, receiver, 8192));
    const readiness = @import("../../metadata/native_primary_readiness.zig");
    const catalog = cut.snapshot();
    var plan = try readiness.Plan.fromCatalog(a, authority, &catalog, group);
    defer plan.deinit(a);
    cut.admitted_plan = plan.digest;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, Link.initNative(a, io, left_path, authority, &cut, 3, 9, undefined, receiver, 8192));
    cut.writer_pins = &.{ right_pq.key_id, left_pq.key_id };
    try std.testing.expectError(error.StoreRootEnrollmentChanged, Link.initNative(a, io, left_path, authority, &cut, 3, 9, undefined, receiver, 8192));
    cut.writer_pins = &.{ left_pq.key_id, right_pq.key_id };
    try std.testing.expectError(error.Forbidden, Link.initNative(a, io, right_path, authority, &cut, 3, 9, undefined, receiver, 8192));
    try std.testing.expectError(error.Forbidden, Link.initNative(a, io, left_path, authority, &cut, 3, 11, undefined, receiver, 8192));
    var sender = try Link.initNative(a, io, left_path, authority, &cut, 3, 9, undefined, receiver, 8192);
    defer sender.deinit();
    var recipient = try Link.initNative(a, io, right_path, authority, &cut, 5, 11, undefined, receiver, 8192);
    defer recipient.deinit();
    try std.testing.expectEqualSlices(u64, &.{ 3, 5 }, sender.voter_ids);
    try std.testing.expectEqualStrings("https://right.test", sender.peers[1].endpoint.?);
    try std.testing.expectEqualStrings("https://left.test", recipient.peers[0].endpoint.?);

    const header = sender.prefix(5, @splat(1));
    const signature = try sender.signer.sign(&sender.transcript("antfly/raft/cohort/open/v1", &header, ""));
    var request: [open_classical_size + handshake_extension_size]u8 = undefined;
    request[0..open_classical_size].* = header ++ signature;
    _ = try sender.signPeerProof(&sender.peers[1], .cohort_open, &header, "", signature, request[open_classical_size..]);
    var router = Router.init(a, io, 5);
    defer router.deinit();
    const registration = try router.register(&recipient);
    defer std.debug.assert(router.unregister(registration));
    var stripped = try router.handle(a, .{ .method = .POST, .uri = open_path, .body = request[0..open_classical_size] });
    defer stripped.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), stripped.status);
    var opened = try router.handle(a, .{ .method = .POST, .uri = open_path, .body = &request });
    defer opened.deinit(a);
    try std.testing.expectEqual(@as(u16, 200), opened.status);
    try std.testing.expectEqual(max_accept_size, opened.body.len);
    _ = try sender.verifyPeerProof(&sender.peers[1], .cohort_accept, &header, opened.body[0..32], opened.body[32..96].*, opened.body[96..]);
    try signing.verify(right.public_key, &sender.transcript("antfly/raft/cohort/accept/v1", &header, opened.body[0..32]), opened.body[32..96].*);

    cut.range.end_key = "m";
    try std.testing.expectError(error.InvalidNativePrimaryReadiness, Link.initNative(a, io, right_path, authority, &cut, 5, 11, undefined, receiver, 8192));
    const replacement_catalog = cut.snapshot();
    var replacement = try readiness.Plan.fromCatalog(a, authority, &replacement_catalog, group);
    defer replacement.deinit(a);
    cut.admitted_plan = replacement.digest;
    var other_range = try Link.initNative(a, io, right_path, authority, &cut, 5, 11, undefined, receiver, 8192);
    defer other_range.deinit();
    var result: [max_accept_size]u8 = undefined;
    try std.testing.expectError(error.Forbidden, other_range.acceptOpen(&request, &result));
}

test "managed cohort router drains one registration while another stays available" {
    const io = std.testing.io;
    var router = Router.init(std.testing.allocator, io, 5);
    defer router.deinit();
    var first: Link = undefined;
    first.group = 101;
    first.local_node = 5;
    var second: Link = undefined;
    second.group = 102;
    second.local_node = 5;
    const first_registration = try router.register(&first);
    defer _ = router.unregister(first_registration);
    const second_registration = try router.register(&second);
    defer _ = router.unregister(second_registration);
    try std.testing.expectError(error.ManagedCohortAlreadyRegistered, router.register(&first));

    var borrowed = false;
    const Retire = struct {
        fn run(routes: *Router, registration: Router.Registration, finished: *std.atomic.Value(bool)) bool {
            const removed = routes.unregister(registration);
            finished.store(true, .release);
            return removed;
        }
    };
    var finished: std.atomic.Value(bool) = .init(false);
    var retirement: ?std.Io.Future(bool) = null;
    defer {
        if (borrowed) router.release(first.group);
        if (retirement) |*pending| _ = pending.await(io);
    }

    const first_link = (try router.acquire(first.group)) orelse return error.TestUnexpectedResult;
    borrowed = true;
    try std.testing.expectEqual(&first, first_link);
    retirement = try io.concurrent(Retire.run, .{ &router, first_registration, &finished });
    for (0..1000) |_| {
        if ((try router.acquire(first.group)) == null) break;
        router.release(first.group);
        try io.sleep(.fromMilliseconds(1), .awake);
    } else return error.TestUnexpectedResult;
    try std.testing.expect(!finished.load(.acquire));
    const second_link = (try router.acquire(second.group)) orelse return error.TestUnexpectedResult;
    router.release(second.group);
    try std.testing.expectEqual(&second, second_link);
    router.release(first.group);
    borrowed = false;
    const removed = retirement.?.await(io);
    retirement = null;
    try std.testing.expect(removed);

    const replacement = try router.register(&first);
    defer _ = router.unregister(replacement);
    try std.testing.expect(!router.unregister(first_registration));
    try std.testing.expect(router.unregister(replacement));
}

fn testChannelSigner(node: u64, byte: u8) !RowActivation.Signer {
    const seed: [32]u8 = @splat(byte);
    var pair = try signing.MLDSA87.KeyPair.generateDeterministic(seed);
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pair.secret_key));
    const id = signing.pqKeyId(&pair.public_key.toBytes());
    return RowActivation.Signer.init(&.{ .root_incarnation = node, .seed = seed, .key_id = id }, id);
}

test "managed cohort checkpoint offers bind the enrolled sender channel and message type" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Capture = struct {
        received: ?CheckpointOffer = null,
        approved: bool = false,

        fn acceptBatch(_: *anyopaque, _: Identity, _: raft.runtime.transport_iface.PeerBatch) !void {
            return error.UnexpectedRaftBatch;
        }

        fn acceptCheckpoint(ptr: *anyopaque, source: Identity, offer: CheckpointOffer) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 3), source.node_id);
            try std.testing.expect(self.received == null);
            self.received = offer;
        }
        fn approve(ptr: *anyopaque, source: Identity, cut: activation_proof.Cut) !activation_proof.Approval {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 3), source.node_id);
            try std.testing.expectEqual(@as(u64, 8), cut.leader_term);
            self.approved = true;
            const ed = try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(@splat(1));
            const pq_key = try checkpoint_proof.MLDSA87.KeyPair.generateDeterministic(@splat(14));
            const voter: activation_proof.Voter = .{
                .node = 5,
                .store = 11,
                .physical_root = 5,
                .reporter = 19,
                .classical_key = ed.public_key.toBytes(),
                .pq_key_id = checkpoint_proof.keyId(&pq_key.public_key.toBytes()),
            };
            const message = try voter.message(cut);
            return .{ .classical = (try ed.sign(&message, null)).toBytes(), .pq = (try pq_key.signWithContext(&message, null, activation_proof.context)).toBytes() };
        }
    };
    const PqAuthority = struct {
        sender: checkpoint_proof.MLDSA87.KeyPair,
        recipient: checkpoint_proof.KeyId,
        revision: ?u64 = 17,

        fn resolve(ptr: *anyopaque, group: u64, commitment: [32]u8, sender: Identity, recipient: Identity) !CheckpointAuthority.Resolved {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 42), group);
            try std.testing.expectEqual(@as([32]u8, @splat(22)), commitment);
            try std.testing.expectEqual(@as(u128, 3), sender.root_incarnation);
            try std.testing.expectEqual(@as(u128, 5), recipient.root_incarnation);
            const public = self.sender.public_key.toBytes();
            return .{ .policy_revision = self.revision, .keys = .{
                .sender_id = checkpoint_proof.keyId(&public),
                .sender_public = public,
                .recipient_id = self.recipient,
            } };
        }

        fn sign(ptr: *anyopaque, sender: Identity, transcript: checkpoint_proof.Transcript) !checkpoint_proof.Signature {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u128, 3), sender.root_incarnation);
            return (try self.sender.signWithContext(&transcript.digest(), null, transcript.purpose.context())).toBytes();
        }
    };
    const seed: [32]u8 = @splat(1);
    const key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
    var voters = [_]u64{ 3, 5 };
    const sender_pq = try testChannelSigner(3, 13);
    const receiver_pq = try testChannelSigner(5, 14);
    var peers = [_]Link.Peer{ .{
        .activation_key_id = sender_pq.root.key_id,
        .identity = .{
            .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
            .node_id = 3,
            .store_id = 9,
            .root_incarnation = 3,
            .public_key = key,
        },
        .endpoint = null,
    }, .{
        .activation_key_id = receiver_pq.root.key_id,
        .identity = .{
            .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
            .node_id = 5,
            .store_id = 11,
            .root_incarnation = 5,
            .public_key = key,
        },
        .endpoint = null,
    } };
    var capture: Capture = .{};
    var leader: Link = .{
        .alloc = a,
        .io = io,
        .activation_signer = sender_pq,
        .signer = .{ .root_incarnation = 3, .public_key = key, .seed = seed },
        .group = 42,
        .local_node = 3,
        .commitment = @splat(22),
        .peers = &peers,
        .voter_ids = &voters,
        .executor = undefined,
        .receiver = .{ .ptr = &capture, .accept = Capture.acceptBatch, .checkpoint = Capture.acceptCheckpoint },
        .max_bytes = 8192,
    };
    var follower = leader;
    follower.local_node = 5;
    follower.signer.root_incarnation = 5;
    follower.activation_signer = receiver_pq;
    try std.testing.expectEqualDeep(peers[0].identity, try follower.memberIdentity(3));
    try std.testing.expectEqualDeep(peers[1].identity, try leader.memberIdentity(5));
    try std.testing.expectError(error.Forbidden, follower.memberIdentity(4));
    try std.testing.expectEqualSlices(u64, &voters, try leader.checkpointVoters(42, leader.commitment, peers[0].identity, peers[1].identity));
    try std.testing.expectEqualSlices(u64, &voters, try follower.checkpointVoters(42, leader.commitment, peers[1].identity, peers[0].identity));
    var replaced = peers[0].identity;
    replaced.root_incarnation += 1;
    try std.testing.expectError(error.StoreRootEnrollmentChanged, follower.checkpointVoters(42, follower.commitment, peers[1].identity, replaced));
    try std.testing.expectError(error.StoreRootEnrollmentChanged, leader.checkpointVoters(42, @splat(23), peers[0].identity, peers[1].identity));
    try std.testing.expectError(error.StoreRootEnrollmentChanged, leader.checkpointVoters(42, leader.commitment, peers[0].identity, peers[0].identity));
    defer if (peers[0].inbound_public) |key_bytes| a.destroy(key_bytes);
    var router = Router.init(a, io, follower.local_node);
    defer router.deinit();
    const registration = try router.register(&follower);
    defer _ = router.unregister(registration);

    const open_header = leader.prefix(follower.local_node, @splat(5));
    const open_signature = try leader.signer.sign(&leader.transcript("antfly/raft/cohort/open/v1", &open_header, ""));
    var opened: [max_accept_size]u8 = undefined;
    var open_request: [open_classical_size + handshake_extension_size]u8 = undefined;
    open_request[0..open_classical_size].* = open_header ++ open_signature;
    _ = try leader.signPeerProof(&peers[1], .cohort_open, &open_header, "", open_signature, open_request[open_classical_size..]);
    _ = try follower.acceptOpen(&open_request, &opened);
    const offer: CheckpointOffer = .{
        .leader_term = 8,
        .term = 7,
        .index = 43,
        .bytes = 4096,
        .generation = @splat(0x21),
        .manifest_sha256 = @splat(0x42),
    };
    var status: raft.core.Status = .{
        .id = follower.local_node,
        .group_id = follower.group,
        .soft = .{ .role = .follower, .leader_id = leader.local_node },
        .hard = .{ .current_term = offer.leader_term, .commit_index = offer.index - 1 },
        .conf_state = .{ .voters = &voters },
    };
    try offer.requireCurrentLeader(leader.local_node, status);
    status.hard.current_term += 1;
    try std.testing.expectError(error.NotLeader, offer.requireCurrentLeader(leader.local_node, status));
    status.hard.current_term -= 1;
    status.hard.commit_index = offer.index + 1;
    try std.testing.expectError(error.InvalidSnapshotRetention, offer.requireCurrentLeader(leader.local_node, status));

    var artifact: snapshot_transfer.Manifest = .{
        .group_id = follower.group,
        .from = 0,
        .to = leader.local_node,
        .request_term = 0,
        .metadata = .{ .index = offer.index, .term = offer.term, .conf_state = .{ .voters = &voters } },
        .data_len = offer.bytes,
        .digest = @splat(7),
    };
    try offer.requireArtifact(artifact, offer.generation, follower.group, leader.local_node, &voters);
    var learners = [_]u64{9};
    artifact.metadata.conf_state.learners = &learners;
    try std.testing.expectError(error.SnapshotTransferIdentityMismatch, offer.requireArtifact(artifact, offer.generation, follower.group, leader.local_node, &voters));
    var frame: [envelope_size + CheckpointOffer.encoded_size]u8 = undefined;
    frame[0..open_prefix_size].* = leader.prefix(follower.local_node, opened[0..32].*);
    std.mem.writeInt(u64, frame[open_prefix_size..batch_prefix_size], 1, .big);
    frame[envelope_size..].* = try offer.encode();
    frame[batch_prefix_size..envelope_size].* = try leader.signer.sign(&leader.transcript(checkpoint_domain, frame[0..batch_prefix_size], frame[envelope_size..]));

    var wrong_type = try router.handle(a, .{ .method = .POST, .uri = batch_path, .body = &frame });
    defer wrong_type.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), wrong_type.status);

    var tampered = frame;
    tampered[tampered.len - 1] ^= 1;
    var invalid = try router.handle(a, .{ .method = .POST, .uri = checkpoint_path, .body = &tampered });
    defer invalid.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), invalid.status);
    try std.testing.expect(capture.received == null);

    try std.testing.expectError(error.InvalidCheckpointVerifier, follower.acceptEnvelope(&frame, true));
    try std.testing.expect(capture.received == null);

    const pq_sender = try checkpoint_proof.MLDSA87.KeyPair.generateDeterministic(@splat(13));
    const pq_recipient = try checkpoint_proof.MLDSA87.KeyPair.generateDeterministic(@splat(14));
    var pq: PqAuthority = .{ .sender = pq_sender, .recipient = checkpoint_proof.keyId(&pq_recipient.public_key.toBytes()) };
    const authority: CheckpointAuthority = .{ .ptr = &pq, .resolve = PqAuthority.resolve, .sign = PqAuthority.sign };
    leader.checkpoint_authority = authority;
    follower.checkpoint_authority = authority;
    capture.received = null;

    std.mem.writeInt(u64, frame[open_prefix_size..batch_prefix_size], 2, .big);
    const header = frame[0..batch_prefix_size];
    const payload = frame[envelope_size..];
    const classical = try leader.signer.sign(&leader.transcript(checkpoint_domain, header, payload));
    frame[batch_prefix_size..envelope_size].* = classical;
    var extension: [checkpoint_proof.hybrid_size]u8 = undefined;
    const extension_size = try leader.signCheckpointOffer(peers[1].identity, header, payload, classical, &extension);
    try std.testing.expectEqual(extension.len, extension_size);
    try std.testing.expectError(error.CheckpointProofDowngrade, follower.acceptEnvelope(&frame, true));
    try std.testing.expect(capture.received == null);

    const hybrid = frame ++ extension;
    pq.revision = 18;
    try std.testing.expectError(error.SignatureVerificationFailed, follower.acceptEnvelope(&hybrid, true));
    pq.revision = null;
    try std.testing.expectError(error.CheckpointProofDowngrade, leader.signCheckpointOffer(peers[1].identity, header, payload, classical, &extension));
    try std.testing.expectError(error.CheckpointProofDowngrade, follower.verifyCheckpointOffer(peers[0].identity, header, payload, classical, ""));
    try std.testing.expectError(error.CheckpointProofDowngrade, follower.acceptEnvelope(&hybrid, true));
    try std.testing.expect(capture.received == null);
    pq.revision = 17;
    const expected_recipient = pq.recipient;
    pq.recipient[0] ^= 1;
    try std.testing.expectError(error.SignatureVerificationFailed, follower.acceptEnvelope(&hybrid, true));
    pq.recipient = expected_recipient;
    var accepted = try router.handle(a, .{ .method = .POST, .uri = checkpoint_path, .body = &hybrid });
    defer accepted.deinit(a);
    try std.testing.expectEqual(@as(u16, 202), accepted.status);
    try std.testing.expectEqual(offer, capture.received.?);
    var replay = try router.handle(a, .{ .method = .POST, .uri = checkpoint_path, .body = &hybrid });
    defer replay.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), replay.status);
    try std.testing.expectEqualStrings("replayed batch", replay.body);
    try std.testing.expectError(error.ReplayedCohortBatch, follower.acceptEnvelope(&hybrid, true));

    follower.receiver.approve_checkpoint_activation = Capture.approve;
    const cut: activation_proof.Cut = .{
        .metadata_incarnation = peers[0].identity.metadata_incarnation,
        .data_group = leader.group,
        .catalog_revision = 17,
        .leader_term = 8,
        .leader = leader.local_node,
        .cohort = leader.commitment,
        .nonce = @splat(11),
    };
    const cut_header = leader.prefix(follower.local_node, cut.nonce);
    const cut_bytes = try cut.encode();
    const request_ed = try leader.signer.sign(&leader.transcript(checkpoint_activation_domain, &cut_header, &cut_bytes));
    const binding = try authority.resolve(authority.ptr, leader.group, leader.commitment, peers[0].identity, peers[1].identity);
    const request_proof = leader.activationTranscript(&cut_header, &cut_bytes, request_ed, &binding.keys);
    const request_pq = try authority.sign(authority.ptr, peers[0].identity, request_proof);
    checkpoint_proof.encodeHybrid(&request_pq, &extension);
    const approval_frame = cut_header ++ cut_bytes ++ request_ed ++ extension;
    var dropped_proof = try router.handle(a, .{ .method = .POST, .uri = checkpoint_activation_path, .body = approval_frame[0..checkpoint_activation_classical_end] });
    defer dropped_proof.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), dropped_proof.status);
    try std.testing.expect(!capture.approved);
    var approved = try router.handle(a, .{ .method = .POST, .uri = checkpoint_activation_path, .body = &approval_frame });
    defer approved.deinit(a);
    try std.testing.expectEqual(@as(u16, 200), approved.status);
    try std.testing.expect(capture.approved);
    const approval = try activation_proof.Approval.decode(approved.body);
    const recipient_voter: activation_proof.Voter = .{
        .node = 5,
        .store = 11,
        .physical_root = 5,
        .reporter = 19,
        .classical_key = peers[1].identity.public_key,
        .pq_key_id = pq.recipient,
    };
    _ = try activation_proof.verify(cut, recipient_voter, &pq_recipient.public_key.toBytes(), &approval);

    const snapshot_transport = follower.snapshotTransport();
    var request: snapshots.SnapshotSendRequest = .{
        .group_id = follower.group,
        .incarnation = 2,
        .from = follower.local_node,
        .to = leader.local_node,
        .term = 8,
        .attempt_generation = 1,
        .snapshot = .{ .metadata = artifact.metadata },
    };
    try std.testing.expect((try snapshot_transport.submitSnapshot(request)) == .accepted);
    try std.testing.expect((try snapshot_transport.submitSnapshot(request)) == .duplicate);
    const initial_attempt = follower.takeCheckpoint().?;
    try std.testing.expectEqual(snapshots.SnapshotAttemptKey.fromRequest(request), initial_attempt);
    try std.testing.expect(follower.takeCheckpoint() == null);
    request.attempt_generation += 1;
    try std.testing.expect((try snapshot_transport.submitSnapshot(request)) == .retry_later);
    snapshot_transport.cancelSubmission(initial_attempt);
    try std.testing.expect((try snapshot_transport.submitSnapshot(request)) == .accepted);
    const replacement = follower.takeCheckpoint().?;
    follower.failCheckpoint(initial_attempt);
    var completions: [1]snapshots.SnapshotCompletion = undefined;
    try std.testing.expectEqual(@as(usize, 0), snapshot_transport.drainCompletions(&completions));
    follower.failCheckpoint(replacement);
    try std.testing.expectEqual(@as(usize, 1), snapshot_transport.drainCompletions(&completions));
    try std.testing.expectEqual(replacement, completions[0].key());
    try std.testing.expectEqual(.failed, completions[0].status);
}

test "managed cohort membership barriers bind the exact owner cut and both enrolled peers on a fresh private route" {
    const t = std.testing;
    const Fixture = struct {
        router: *Router,
        expected: MembershipRequest,
        proof: activation_proof.Approval,
        callbacks: usize = 0,
        attempts: usize = 0,
        prior: [BarrierFrame.reply_size]u8 = undefined,
        fault: enum { none, strip, extend, phase, key, operation, redirect, unavailable, replay, short_reply, approval, envelope, truncate_once, truncate_always } = .none,
        first_frame: [BarrierFrame.request_size]u8 = undefined,
        elapsed_ns: i96 = 0,

        fn now(ptr: ?*anyopaque, _: std.Io.Clock) std.Io.Timestamp {
            const self: *const @This() = @ptrCast(@alignCast(ptr.?));
            return .{ .nanoseconds = self.elapsed_ns };
        }

        fn randomSecure(_: ?*anyopaque, bytes: []u8) std.Io.RandomSecureError!void {
            return t.io.randomSecure(bytes);
        }

        fn reject(_: *anyopaque, _: Identity, _: raft.runtime.transport_iface.PeerBatch) !void {
            return error.Forbidden;
        }

        fn approve(ptr: *anyopaque, source: Identity, request: MembershipRequest) !activation_proof.Approval {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.callbacks += 1;
            if (self.fault == .unavailable) return error.PlacementNotReady;
            if (source.node_id != self.expected.barrier.leader or !std.meta.eql(request, self.expected))
                return error.CheckpointActivationChanged;
            return self.proof;
        }

        fn execute(ptr: *anyopaque, a: std.mem.Allocator, req: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try t.expectEqualStrings("https://voter.invalid" ++ membership_barrier_path, req.uri);
            try t.expectEqual(BarrierFrame.request_size, req.body.len);
            try t.expectEqual(BarrierFrame.reply_size, req.max_response_bytes.?);
            self.attempts += 1;
            if (self.fault == .truncate_once or self.fault == .truncate_always) {
                if (self.attempts == 1) {
                    self.first_frame = req.body[0..BarrierFrame.request_size].*;
                } else {
                    try t.expectEqual(2, self.attempts);
                    try t.expectEqualSlices(u8, &self.first_frame, req.body);
                    try t.expectEqual(62, req.timeout_ms.?);
                }
            }
            if (self.fault == .replay) return response(a, 200, &self.prior);
            if (self.fault == .short_reply) return response(a, 200, self.prior[0 .. BarrierFrame.reply_size - 1]);
            var frame: [BarrierFrame.request_size + 1]u8 = undefined;
            frame[0..BarrierFrame.request_size].* = req.body[0..BarrierFrame.request_size].*;
            frame[BarrierFrame.request_size] = 0;
            var incoming = req;
            incoming.uri = membership_barrier_path;
            incoming.body = frame[0..BarrierFrame.request_size];
            switch (self.fault) {
                .strip => incoming.body = frame[0..BarrierFrame.request_end],
                .extend => incoming.body = &frame,
                .phase => frame[open_prefix_size + 32] = 3,
                .key => frame[BarrierFrame.request_end] ^= 1,
                .operation => frame[open_prefix_size] ^= 1,
                .redirect => incoming.uri = checkpoint_activation_path,
                else => {},
            }
            var reply = try self.router.handle(a, incoming);
            errdefer reply.deinit(a);
            if (reply.status == 200) {
                try t.expectEqual(BarrierFrame.reply_size, reply.body.len);
                self.prior = reply.body[0..BarrierFrame.reply_size].*;
                if (self.fault == .approval) reply.body[0] ^= 1;
                if (self.fault == .envelope) reply.body[reply.body.len - 1] ^= 1;
                if (self.fault == .truncate_always or (self.fault == .truncate_once and self.attempts == 1)) {
                    // Lose the response after the voter signed it. Advance only
                    // the leader's clock so scheduler delays cannot affect the test.
                    self.elapsed_ns += 37 * std.time.ns_per_ms + std.time.ns_per_ms / 2;
                    return error.UpstreamResponseTruncated;
                }
            }
            return reply;
        }
    };

    var ids = [_]u64{ 3, 4, 5 };
    var peers: [ids.len]Link.Peer = undefined;
    var signers: [ids.len]signing.State = undefined;
    var pq: [ids.len]RowActivation.Signer = undefined;
    for (ids, &peers, &signers, &pq) |node, *peer, *root, *post_quantum| {
        const seed: [32]u8 = @splat(@intCast(node));
        const key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
        root.* = .{ .root_incarnation = node, .public_key = key, .seed = seed };
        post_quantum.* = try testChannelSigner(node, @intCast(64 + node));
        peer.* = .{
            .identity = .{
                .metadata_incarnation = @splat('a'),
                .node_id = node,
                .store_id = node + 10,
                .root_incarnation = node,
                .public_key = key,
                .pq_key_id = post_quantum.root.key_id,
            },
            .activation_key_id = post_quantum.root.key_id,
            .endpoint = "https://voter.invalid",
        };
    }
    const request: MembershipRequest = .{
        .operation = @splat(9),
        .phase = .joint,
        .node = 5,
        .barrier = .{
            .metadata_incarnation = @splat('a'),
            .data_group = 42,
            .catalog_revision = 55,
            .leader_term = 12,
            .leader = 3,
            .cohort = @splat(7),
            .nonce = @splat(11),
        },
    };
    const voter: activation_proof.Voter = .{
        .node = 5,
        .store = 15,
        .physical_root = 5,
        .reporter = 25,
        .classical_key = signers[2].public_key,
        .pq_key_id = pq[2].root.key_id,
    };
    const message = try voter.message(request.barrier);
    var router = Router.init(t.allocator, t.io, 5);
    defer router.deinit();
    var fixture: Fixture = .{
        .router = &router,
        .expected = request,
        .proof = .{
            .classical = try signers[2].sign(&message),
            .pq = try checkpoint_proof.Family.raft_checkpoint_policy_activation.signRaw(&pq[2].root, &message),
        },
    };
    const executor: http.RequestExecutor = .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } };
    var leader: Link = .{
        .alloc = t.allocator,
        .io = t.io,
        .signer = signers[0],
        .activation_signer = pq[0],
        .group = 42,
        .local_node = 3,
        .commitment = @splat(22),
        .peers = &peers,
        .voter_ids = &ids,
        .executor = executor,
        .receiver = .{ .ptr = &fixture, .accept = Fixture.reject, .approve_membership_barrier = Fixture.approve },
        .max_bytes = 16384,
        .membership_only = true,
        .barrier_route = .{ .operation = request.operation, .next = request.barrier.cohort, .catalog_floor = 55, .term_floor = 8, .outgoing = 4, .incoming = 5 },
    };
    var follower = leader;
    follower.local_node = 5;
    follower.signer = signers[2];
    follower.activation_signer = pq[2];
    const registration = try router.register(&follower);
    defer std.debug.assert(router.unregister(registration));

    var bad = request;
    bad.phase = .learner;
    try t.expectError(error.Forbidden, leader.requestMembershipBarrier(executor, bad, 100));
    bad = request;
    bad.node = 4;
    try t.expectError(error.Forbidden, leader.requestMembershipBarrier(executor, bad, 100));
    bad.node = 3;
    try t.expectError(error.Forbidden, leader.requestMembershipBarrier(executor, bad, 100));
    bad = request;
    bad.barrier.leader = 5;
    try t.expectError(error.Forbidden, leader.requestMembershipBarrier(executor, bad, 100));
    bad = request;
    bad.barrier.catalog_revision -= 1;
    try t.expectError(error.Forbidden, leader.requestMembershipBarrier(executor, bad, 100));
    leader.membership_only = false;
    try t.expectError(error.ManagedPrimaryKeyPolicyUnavailable, leader.requestMembershipBarrier(executor, request, 100));
    leader.membership_only = true;
    try t.expectEqual(0, fixture.attempts);

    follower.membership_only = false;
    try t.expectError(error.CohortChannelRejected, leader.requestMembershipBarrier(executor, request, 100));
    follower.membership_only = true;
    follower.barrier_route.?.catalog_floor += 1;
    try t.expectError(error.CohortChannelRejected, leader.requestMembershipBarrier(executor, request, 100));
    follower.barrier_route.?.catalog_floor -= 1;
    follower.commitment[0] ^= 1;
    try t.expectError(error.CohortChannelRejected, leader.requestMembershipBarrier(executor, request, 100));
    follower.commitment[0] ^= 1;
    for ([_]@TypeOf(fixture.fault){ .strip, .extend, .phase, .key, .operation, .redirect }) |fault| {
        fixture.fault = fault;
        const before = fixture.attempts;
        try t.expectError(error.CohortChannelRejected, leader.requestMembershipBarrier(executor, request, 100));
        try t.expectEqual(before + 1, fixture.attempts);
    }
    try t.expectEqual(0, fixture.callbacks);
    fixture.fault = .none;
    const approved = try leader.requestMembershipBarrier(executor, request, 100);
    _ = try activation_proof.verify(request.barrier, voter, &pq[2].public, &approved);
    try t.expectEqual(1, fixture.callbacks);
    for ([_]@TypeOf(fixture.fault){ .replay, .short_reply, .approval, .envelope }) |fault| {
        fixture.fault = fault;
        const before = fixture.attempts;
        try t.expectError(error.Forbidden, leader.requestMembershipBarrier(executor, request, 100));
        try t.expectEqual(before + 1, fixture.attempts);
    }
    fixture.fault = .unavailable;
    const before_unavailable = fixture.attempts;
    try t.expectError(error.ReadUnavailable, leader.requestMembershipBarrier(executor, request, 100));
    try t.expectEqual(before_unavailable + 1, fixture.attempts);

    var clock = t.io.vtable.*;
    clock.now = Fixture.now;
    clock.randomSecure = Fixture.randomSecure;
    leader.io = .{ .userdata = &fixture, .vtable = &clock };
    fixture.fault = .truncate_once;
    fixture.attempts = 0;
    const recovered = try leader.requestMembershipBarrier(executor, request, 100);
    _ = try activation_proof.verify(request.barrier, voter, &pq[2].public, &recovered);
    try t.expectEqual(2, fixture.attempts);

    fixture.fault = .truncate_always;
    fixture.attempts = 0;
    try t.expectError(error.UpstreamResponseTruncated, leader.requestMembershipBarrier(executor, request, 100));
    try t.expectEqual(2, fixture.attempts);
    // Half a millisecond remains. The transport requires whole milliseconds.
    fixture.attempts = 0;
    try t.expectError(error.UpstreamResponseTruncated, leader.requestMembershipBarrier(executor, request, 38));
    try t.expectEqual(1, fixture.attempts);
    leader.io = t.io;
    fixture.fault = .none;
    bad = request;
    bad.phase = .exit;
    bad.barrier.nonce[0] ^= 1;
    try t.expectError(error.CohortChannelRejected, leader.requestMembershipBarrier(executor, bad, 100));
    fixture.expected = bad;
    const next = try voter.message(bad.barrier);
    fixture.proof = .{
        .classical = try signers[2].sign(&next),
        .pq = try checkpoint_proof.Family.raft_checkpoint_policy_activation.signRaw(&pq[2].root, &next),
    };
    const pinned = try leader.requestMembershipBarrier(executor, bad, 100);
    _ = try activation_proof.verify(bad.barrier, voter, &pq[2].public, &pinned);
}

test "managed cohort peer envelopes enforce sender pins across open, accept, batch and restart" {
    const t = std.testing;
    const Fixture = struct {
        follower: *Link,
        accepted: usize = 0,
        opens: usize = 0,
        fault: enum { none, strip_open, wrong_key, corrupt_accept, strip_batch, corrupt_batch, replay } = .none,
        live: ?*Link = null,
        heartbeat: ?raft.runtime.transport_iface.PeerBatch = null,
        competing: bool = false,
        blocked: usize = 0,

        fn accept(ptr: *anyopaque, _: Identity, batch: raft.runtime.transport_iface.PeerBatch) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // A temporary learner accepts the pinned log prefix but cannot
            // participate in ordinary Raft traffic until import.
            if (self.competing) return error.Forbidden;
            try t.expectEqual(.heartbeat, batch.groups[0].messages[0].msg_type);
            self.accepted += 1;
        }

        fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const open = std.mem.eql(u8, request.uri, "https://voter.invalid" ++ open_path);
            if (open) self.opens += 1 else try t.expectEqualStrings("https://voter.invalid" ++ batch_path, request.uri);
            var incoming = request;
            incoming.uri = if (open) open_path else batch_path;
            const bytes = try a.dupe(u8, request.body);
            defer a.free(bytes);
            incoming.body = bytes;
            if (open and self.fault == .strip_open) incoming.body = bytes[0..open_classical_size];
            if (open and self.fault == .wrong_key) bytes[open_classical_size] ^= 1;
            if (!open and self.fault == .strip_batch) incoming.body = bytes[0 .. bytes.len - checkpoint_proof.hybrid_size];
            if (!open and self.fault == .corrupt_batch) bytes[bytes.len - 1] ^= 1;
            var reply = try self.follower.handle(a, incoming);
            errdefer reply.deinit(a);
            if (open and !self.competing) if (self.live) |live| {
                // Schedule a second, authenticated sender from the same
                // voter between opening the channel and its first batch.
                self.competing = true;
                defer self.competing = false;
                live.sendBatch(self.heartbeat.?) catch |err| switch (err) {
                    error.CohortChannelUnavailable => self.blocked += 1,
                    error.CohortChannelRejected => {},
                    else => return err,
                };
            };
            if (open and self.fault == .corrupt_accept) reply.body[reply.body.len - 1] ^= 1;
            if (!open and self.fault == .replay) try t.expectError(error.ReplayedCohortBatch, self.follower.acceptEnvelope(bytes, false));
            return reply;
        }
    };
    var voter_ids = [_]u64{ 3, 5 };
    var peers: [2]Link.Peer = undefined;
    var signers: [2]signing.State = undefined;
    var pq: [2]RowActivation.Signer = undefined;
    for (&peers, &signers, &pq, voter_ids) |*peer, *signer, *post_quantum, node| {
        const seed: [32]u8 = @splat(@intCast(node));
        const key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
        signer.* = .{ .root_incarnation = node, .public_key = key, .seed = seed };
        peer.* = .{ .activation_key_id = undefined, .identity = std.mem.zeroes(Identity), .endpoint = "https://voter.invalid" };
        peer.identity.node_id = node;
        peer.identity.public_key = key;
        peer.identity.root_incarnation = node;
        post_quantum.* = try testChannelSigner(node, @intCast(44 + node));
        peer.activation_key_id = post_quantum.root.key_id;
    }
    defer if (peers[0].inbound_public) |key| t.allocator.destroy(key);
    var leader: Link = .{
        .alloc = t.allocator,
        .io = t.io,
        .signer = signers[0],
        .activation_signer = pq[0],
        .group = 42,
        .local_node = 3,
        .commitment = @splat(22),
        .peers = &peers,
        .voter_ids = &voter_ids,
        .executor = undefined,
        .receiver = undefined,
        .max_bytes = 16384,
    };
    var follower = leader;
    follower.local_node = 5;
    follower.signer = signers[1];
    follower.activation_signer = pq[1];
    var fixture: Fixture = .{ .follower = &follower };
    follower.receiver = .{ .ptr = &fixture, .accept = Fixture.accept };
    leader.executor = .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } };
    const batch: raft.runtime.transport_iface.PeerBatch = .{ .peer_id = 5, .groups = &.{.{ .group_id = 42, .messages = &.{.{
        .msg_type = .heartbeat,
        .from = 3,
        .to = 5,
        .term = 1,
    }} }} };
    fixture.fault = .corrupt_accept;
    try t.expectError(error.Forbidden, leader.sendBatch(batch));
    try t.expect(peers[1].outbound.channel == null);
    if (peers[0].inbound_public) |public| {
        t.allocator.destroy(public);
        peers[0].inbound_public = null;
    }
    fixture.fault = .strip_open;
    try t.expectError(error.CohortChannelUnavailable, leader.sendBatch(batch));
    fixture.fault = .wrong_key;
    try t.expectError(error.CohortChannelUnavailable, leader.sendBatch(batch));
    try t.expect(peers[0].inbound_public == null);
    fixture.fault = .replay;
    try leader.sendBatch(batch);
    fixture.fault = .strip_batch;
    try t.expectError(error.CohortChannelRejected, leader.sendBatch(batch));
    fixture.fault = .corrupt_batch;
    try t.expectError(error.CohortChannelRejected, leader.sendBatch(batch));
    try t.expectEqual(1, fixture.accepted);

    // Lost volatile channel state forces a fresh authenticated handshake.
    const opens = fixture.opens;
    peers[0].inbound = .{};
    t.allocator.destroy(peers[0].inbound_public.?);
    peers[0].inbound_public = null;
    fixture.fault = .none;
    try leader.sendBatch(batch);
    try t.expectEqual(opens + 1, fixture.opens);
    try t.expectEqual(2, fixture.accepted);
    try t.expectError(error.Forbidden, leader.reserveLearnerDelivery(5));
    leader.membership_only = true;
    follower.membership_only = true;
    try t.expectError(error.Forbidden, leader.reserveLearnerDelivery(3));
    try t.expectError(error.Forbidden, leader.reserveLearnerDelivery(7));
    var transfer = leader;
    var transfer_peers = peers;
    transfer_peers[1].outbound = .{};
    transfer.peers = &transfer_peers;
    peers[1].outbound = .{};
    fixture.live = &leader;
    fixture.heartbeat = batch;
    {
        const delivery = try leader.reserveLearnerDelivery(batch.peer_id);
        defer delivery.release();
        try transfer.sendBatch(batch);
    }
    try t.expectEqual(1, fixture.blocked);
    try t.expectEqual(3, fixture.accepted);
    fixture.live = null;
    try leader.sendBatch(batch);
    try t.expectEqual(4, fixture.accepted);
    leader.max_bytes = Link.batch_overhead;
    try t.expectError(error.RequestTooLarge, leader.sendBatch(batch));
}

test "managed cohort activation requires a valid response from every voter" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Fixture = struct {
        router: *Router,
        supports_activation: bool = true,
        supports_operation_receipts: bool = false,
        supports_no_match_receipts: bool = false,
        corrupt_signature: bool = false,

        fn execute(raw: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (!self.supports_activation) return response(alloc, 404, "");
            var incoming = request;
            if (std.mem.eql(u8, request.uri, "https://voter.invalid" ++ row_no_match_path)) {
                if (!self.supports_no_match_receipts) return response(alloc, 404, "");
                incoming.uri = row_no_match_path;
            } else if (std.mem.eql(u8, request.uri, "https://voter.invalid" ++ row_operation_path)) {
                if (!self.supports_operation_receipts) return response(alloc, 404, "");
                incoming.uri = row_operation_path;
            } else {
                try std.testing.expectEqualStrings("https://voter.invalid" ++ row_activation_path, request.uri);
                incoming.uri = row_activation_path;
            }
            const reply = try self.router.handle(alloc, incoming);
            if (self.corrupt_signature and reply.status == 200) reply.body[0] ^= 1;
            return reply;
        }
    };
    const Ed25519 = std.crypto.sign.Ed25519;
    const pq = [_]RowActivation.Signer{ try testChannelSigner(3, 44), try testChannelSigner(5, 45) };
    const pins = [_][32]u8{ pq[0].root.key_id, pq[1].root.key_id };
    var peers: [2]Link.Peer = undefined;
    var signers: [2]signing.State = undefined;
    var voter_ids = [_]u64{ 3, 5 };
    for (&peers, &signers, voter_ids, 1..) |*peer, *signer, node, n| {
        const seed: [32]u8 = @splat(@intCast(n));
        const key = (try Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
        signer.* = .{ .root_incarnation = node, .public_key = key, .seed = seed };
        peer.* = .{ .activation_key_id = if (node == 3) pq[0].root.key_id else pq[1].root.key_id, .identity = undefined, .endpoint = "https://voter.invalid" };
        peer.identity.node_id = node;
        peer.identity.public_key = key;
    }
    var router = Router.init(a, io, 5);
    defer router.deinit();
    var leader: Link = .{
        .alloc = a,
        .io = io,
        .signer = signers[0],
        .activation_signer = pq[0],
        .group = 42,
        .local_node = 3,
        .commitment = @splat(22),
        .peers = &peers,
        .voter_ids = &voter_ids,
        .executor = undefined,
        .receiver = undefined,
        .max_bytes = 16384,
    };
    var follower = leader;
    follower.local_node = 5;
    follower.signer = signers[1];
    follower.activation_signer = pq[1];
    const registration = try router.register(&follower);
    defer _ = router.unregister(registration);
    var fixture: Fixture = .{ .router = &router };
    leader.executor = .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } };
    const deadline = std.Io.Clock.awake.now(io).nanoseconds + 30 * std.time.ns_per_s;
    const proof = try leader.collectRowActivation(a, 7, deadline, .protected_wal);
    defer a.free(proof);
    try (try RowActivation.decode(proof)).verifyPinned(leader.commitment, 7, &.{ signers[0].public_key, signers[1].public_key }, &pins);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, leader.collectRowActivation(a, 8, deadline, .operation_wal));
    fixture.supports_operation_receipts = true;
    const enabled = try leader.collectRowActivation(a, 8, deadline, .operation_wal);
    defer a.free(enabled);
    const operation_proof = try RowActivation.decode(enabled);
    try std.testing.expectEqual(RowActivation.Protocol.operation_wal, operation_proof.challenge.protocol);
    try operation_proof.verifyPinned(leader.commitment, 8, &.{ signers[0].public_key, signers[1].public_key }, &pins);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, leader.collectRowActivation(a, 9, deadline, .no_match_wal));
    fixture.supports_no_match_receipts = true;
    const zero = try leader.collectRowActivation(a, 9, deadline, .no_match_wal);
    defer a.free(zero);
    const zero_proof = try RowActivation.decode(zero);
    try std.testing.expectEqual(RowActivation.Protocol.no_match_wal, zero_proof.challenge.protocol);
    try zero_proof.verifyPinned(leader.commitment, 9, &.{ signers[0].public_key, signers[1].public_key }, &pins);
    fixture.supports_activation = false;
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, leader.collectRowActivation(a, 8, deadline, .protected_wal));
    fixture.supports_activation = true;
    fixture.corrupt_signature = true;
    try std.testing.expectError(error.Forbidden, leader.collectRowActivation(a, 8, deadline, .protected_wal));
    fixture.corrupt_signature = false;

    const keys = [_][32]u8{ signers[0].public_key, signers[1].public_key };
    {
        const bytes = try leader.collectRowActivation(a, 10, deadline, .protected_wal);
        defer a.free(bytes);
        const activation = try RowActivation.decode(bytes);
        try activation.verifyPinned(leader.commitment, 10, &keys, &pins);
        try std.testing.expectError(error.InvalidManagedApplyIdentity, activation.verifyPinned(leader.commitment, 10, &keys, &.{}));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, activation.verifyPinned(leader.commitment, 11, &keys, &pins));
        try std.testing.expectError(error.InvalidManagedApplyIdentity, RowActivation.decode(bytes[0 .. bytes.len - 1]));
        var stripped = activation;
        stripped.contributions = &.{};
        try std.testing.expectError(error.InvalidManagedApplyIdentity, stripped.verifyPinned(leader.commitment, 10, &keys, &pins));
        bytes[bytes.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidManagedApplyIdentity, activation.verifyPinned(leader.commitment, 10, &keys, &pins));
    }
    for ([_]RowActivation.Protocol{ .operation_wal, .no_match_wal }) |protocol| {
        const bytes = try leader.collectRowActivation(a, 11, deadline, protocol);
        defer a.free(bytes);
        const activation = try RowActivation.decode(bytes);
        try activation.verifyPinned(leader.commitment, 11, &keys, &pins);
        try std.testing.expectError(error.InvalidManagedApplyIdentity, activation.verifyPinned(leader.commitment, 11, &keys, &.{ pins[1], pins[0] }));
    }
    follower.activation_signer = pq[0];
    try std.testing.expectError(error.Forbidden, leader.collectRowActivation(a, 12, deadline, .protected_wal));
}

test "managed rotation readiness requires a fresh authenticated quorum without the target" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const claim: RotationReadiness = .{
        .leader = 2,
        .leader_term = 7,
        .cut_term = 6,
        .cut_index = 15,
        .rotation_sequence = 2,
        .manifest_sha256 = @splat(19),
    };
    const Fixture = struct {
        routers: *[2]Router,
        available: [2]bool = @splat(true),
        downgrade: bool = false,
        damage: bool = false,
        replay: bool = false,
        previous: ?[rotation_response_max_size]u8 = null,
        revision: ?u64 = null,
        activate_on_response: bool = false,
        approvals: usize = 0,

        fn accept(_: *anyopaque, _: Identity, _: raft.runtime.transport_iface.PeerBatch) !void {
            return error.UnexpectedRaftBatch;
        }

        fn attest(ptr: *anyopaque, sender: Identity, actual: RotationReadiness) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 1), sender.node_id);
            try std.testing.expectEqualDeep(claim, actual);
            self.approvals += 1;
        }

        fn key(node: u64) !checkpoint_proof.MLDSA87.KeyPair {
            return checkpoint_proof.MLDSA87.KeyPair.generateDeterministic(@splat(@intCast(node)));
        }

        fn resolve(ptr: *anyopaque, group: u64, commitment: [32]u8, from: Identity, to: Identity) !CheckpointAuthority.Resolved {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqual(@as(u64, 42), group);
            try std.testing.expectEqual(@as([32]u8, @splat(22)), commitment);
            const sender = (try key(from.node_id)).public_key.toBytes();
            const recipient = (try key(to.node_id)).public_key.toBytes();
            return .{ .policy_revision = self.revision, .keys = .{
                .sender_id = checkpoint_proof.keyId(&sender),
                .sender_public = sender,
                .recipient_id = checkpoint_proof.keyId(&recipient),
            } };
        }

        fn sign(_: *anyopaque, sender: Identity, transcript: checkpoint_proof.Transcript) !checkpoint_proof.Signature {
            return (try (try key(sender.node_id)).signWithContext(&transcript.digest(), null, transcript.purpose.context())).toBytes();
        }

        fn execute(ptr: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peer: usize = if (std.mem.eql(u8, request.uri, "https://leader.invalid" ++ rotation_readiness_path)) 0 else 1;
            if (peer == 1) try std.testing.expectEqualStrings("https://follower.invalid" ++ rotation_readiness_path, request.uri);
            if (!self.available[peer]) return response(alloc, 404, "");
            if (peer == 1 and self.replay) return response(alloc, 200, &self.previous.?);
            var incoming = request;
            incoming.uri = rotation_readiness_path;
            if (peer == 0 and self.downgrade) incoming.body = request.body[0..rotation_request_classical_end];
            const reply = try self.routers[peer].handle(alloc, incoming);
            if (self.activate_on_response) self.revision = 17;
            if (peer == 1 and reply.status == 200) {
                self.previous = reply.body[0..rotation_response_max_size].*;
                if (self.damage) reply.body[reply.body.len - 1] ^= 1;
            }
            return reply;
        }
    };
    var voters = [_]u64{ 1, 2, 3 };
    var peers: [3]Link.Peer = undefined;
    var signers: [3]signing.State = undefined;
    const endpoints = [_]?[]const u8{ null, "https://leader.invalid", "https://follower.invalid" };
    for (&peers, &signers, voters, endpoints) |*peer, *signer, node, endpoint| {
        const seed: [32]u8 = @splat(@intCast(node));
        const key = (try std.crypto.sign.Ed25519.KeyPair.generateDeterministic(seed)).public_key.toBytes();
        signer.* = .{ .root_incarnation = node, .public_key = key, .seed = seed };
        peer.* = .{
            .activation_key_id = (try testChannelSigner(node, @intCast(node))).root.key_id,
            .identity = .{
                .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
                .node_id = node,
                .store_id = node,
                .root_incarnation = node,
                .public_key = key,
            },
            .endpoint = endpoint,
        };
    }
    var routers = [2]Router{ Router.init(a, io, 2), Router.init(a, io, 3) };
    defer for (&routers) |*router| router.deinit();
    var fixture: Fixture = .{ .routers = &routers };
    const executor: http.RequestExecutor = .{ .ptr = &fixture, .vtable = &.{ .execute = Fixture.execute } };
    var links: [3]Link = undefined;
    for (&links, signers, voters) |*link, signer, node| link.* = .{
        .alloc = a,
        .io = io,
        .signer = signer,
        .activation_signer = try testChannelSigner(node, @intCast(node)),
        .group = 42,
        .local_node = node,
        .commitment = @splat(22),
        .peers = &peers,
        .voter_ids = &voters,
        .executor = executor,
        .receiver = .{ .ptr = &fixture, .accept = Fixture.accept, .rotation_readiness = Fixture.attest },
        .checkpoint_authority = .{ .ptr = &fixture, .resolve = Fixture.resolve, .sign = Fixture.sign },
        .max_bytes = 8192,
    };
    const leader = try routers[0].register(&links[1]);
    defer _ = routers[0].unregister(leader);
    const follower = try routers[1].register(&links[2]);
    defer _ = routers[1].unregister(follower);
    const target = &links[0];

    try target.requireRotationQuorum(executor, &voters, claim, .{});
    try std.testing.expectEqual(@as(usize, 4), fixture.approvals);
    fixture.activate_on_response = true;
    try std.testing.expectError(error.SignatureVerificationFailed, target.requireRotationQuorum(executor, &voters, claim, .{}));
    fixture.activate_on_response = false;
    try target.requireRotationQuorum(executor, &voters, claim, .{});
    fixture.replay = true;
    try std.testing.expectError(error.ReadUnavailable, target.requireRotationQuorum(executor, &voters, claim, .{}));
    fixture.replay = false;
    fixture.damage = true;
    try std.testing.expectError(error.ReadUnavailable, target.requireRotationQuorum(executor, &voters, claim, .{}));
    fixture.damage = false;
    fixture.available[1] = false;
    try std.testing.expectError(error.ReadUnavailable, target.requireRotationQuorum(executor, &voters, claim, .{}));
    fixture.available = .{ false, true };
    try std.testing.expectError(error.CohortChannelRejected, target.requireRotationQuorum(executor, &voters, claim, .{}));
    fixture.available[0] = true;
    fixture.downgrade = true;
    const before = fixture.approvals;
    try std.testing.expectError(error.CohortChannelRejected, target.requireRotationQuorum(executor, &voters, claim, .{}));
    try std.testing.expectEqual(before, fixture.approvals);
    try std.testing.expectError(error.ReadUnavailable, target.requireRotationQuorum(executor, voters[0..2], claim, .{}));
}
