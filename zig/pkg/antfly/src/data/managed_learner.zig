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

//! Provision an incoming, non-voting managed Raft replica. The metadata owner
//! supplies the authorized replacement and independently observed leader cut.
//! Only the temporary authenticated channel can supply the missing log suffix.
const std = @import("std");
const test_data_runtime = if (@import("builtin").is_test) @import("runtime.zig") else struct {};
const record_reader = @import("antfly-json").records;
const engine = @import("raft_engine");
const raft = engine.core;
const wire = @import("../raft/transport/managed_cohort.zig");
const http = @import("../raft/transport/http_common.zig");
const Wal = @import("../raft/storage/wal_replica_state.zig").WalReplicaState;
const successor = @import("../metadata/managed_checkpoint_successor.zig");
const reservation_mod = @import("managed_successor_reservation.zig");
const prefix = @import("../metadata/managed_membership_prefix.zig");
const Identity = @import("../metadata/store_root_enrollment.zig").Identity;
const Placement = @import("../metadata/managed_primary_placement.zig").StoragePlacement;
const Admission = @import("managed_membership_admission.zig").Admission;
const checkpoint = @import("storage/managed_apply_snapshot.zig");
const policy = @import("antfly_local_sources").common_config.primary_key_policy;
const A = std.mem.Allocator;

pub const Leader = struct { node: u64, term: u64, applied_index: u64 };

/// One linearizable activation observation from the metadata owner. The
/// high-water mark belongs to the group and survives changes of the mounted
/// host. On process restart the owner must refresh the observation before
/// attempting any local open.
pub const Floor = struct {
    const Activation = @import("../metadata/managed_checkpoint_policy.zig").Activation;

    observed: ?Activation,
    retained: *@import("../raft/transport/managed_checkpoint_signer.zig").RetainedFloor,

    pub fn require(self: Floor, replacement: successor.Replacement) !void {
        const active = self.observed orelse return error.CheckpointProofDowngrade;
        _ = try active.encode();
        if (!std.meta.eql(active.scope, replacement.predecessor.scope)) return error.CheckpointActivationChanged;
        // Remember an advancement even if it invalidates this admission.
        try self.retained.observe(active.revision);
        if (!std.meta.eql(active, replacement.predecessor) or active.revision > replacement.authorized_revision)
            return error.CheckpointActivationChanged;
    }
};

/// The owner can release the Raft lock before sending. The copied records
/// are the actual post-seal WAL entries, including any intervening elections.
pub const Transfer = struct {
    group_id: u64,
    channel: [32]u8,
    leader: Leader,
    message: raft.Message,

    pub fn deinit(self: *Transfer, a: A) void {
        self.message.deinit(a);
        self.* = undefined;
    }

    pub fn send(self: *const Transfer, link: *wire.Link) !void {
        if (!link.membership_only or link.group != self.group_id or link.local_node != self.leader.node or
            !std.meta.eql(link.commitment, self.channel)) return error.CheckpointActivationChanged;
        try link.sendLearnerPrefix(self.message);
    }
};

/// Capture under the controlled leader's owner lock after learner admission
/// and before joint entry. Both applied and committed cuts must be durable.
pub fn captureLearner(a: A, prepared: *const successor.Prepared, wal: *Wal, leader: *const raft.raft.Raft, owner: Wal.PlacementOwner) !Transfer {
    const status = leader.status();
    if (status.soft.role != .leader or status.soft.leader_id != owner.node or status.id != owner.node or
        status.last_term != status.hard.current_term or leader.lead_transferee != null or leader.pending_snapshot != null or
        leader.snapshot_in_progress or leader.pending_conf_index > status.applied_index or
        status.conf_state.learners.len != 1 or status.conf_state.voters_outgoing.len != 0 or
        owner.replica == 0 or owner.replica > prepared.count or prepared.count > prepared.before.len)
        return error.PlacementNotReady;
    const local: usize = @intCast(owner.replica - 1);
    if (prepared.before[local] != owner.node or prepared.after[local] != owner.node or
        try prepared.observe(a, wal, status, owner) != .joint) return error.CheckpointActivationChanged;
    const cut = prepared.cut;
    const entries = try wal.managedMembershipSuffix(status, owner, cut.index, cut.term);
    const incoming = for (prepared.before[0..prepared.count], prepared.after[0..prepared.count]) |old, new| {
        if (old != new) break new;
    } else return error.InvalidCheckpointActivation;
    return .{
        .group_id = cut.group,
        .channel = wire.Link.membershipCommitment(prepared),
        .leader = .{ .node = owner.node, .term = status.hard.current_term, .applied_index = status.applied_index },
        .message = .{
            .msg_type = .append_entries,
            .from = owner.node,
            .to = incoming,
            .term = status.hard.current_term,
            .log_index = cut.index,
            .log_term = cut.term,
            .commit_index = status.hard.commit_index,
            .entries = try raft.types.cloneEntries(a, entries),
        },
    };
}

pub const Files = struct {
    authority: checkpoint.Authority,
    sealed_manifest: []const u8,
    projection_path: []const u8,
    primary_path: []const u8,
};

/// One operation, one recipient and one immutable leader cut. Construct at
/// a stable address before registering a link. Unregister and drain the link
/// before destroying the plan or moving the range to its ordinary host.
pub const Plan = struct {
    alloc: A,
    io: std.Io,
    slot: *Admission,
    channel: [32]u8,
    manifest_sha256: [32]u8,
    binding: policy.SnapshotBinding,
    primary_policy: [16]u8,
    source: Identity,
    leader: Leader,
    mutex: std.Io.Mutex = .init,
    accepted: ?[]raft.Entry = null,

    /// Read replacement, placement and leader from the approved operation.
    /// Never populate any of them from an inbound message or donor file.
    pub fn preflight(a: A, io: std.Io, replacement: successor.Replacement, placement: Placement, owner: Wal.PlacementOwner, leader: Leader) !*Plan {
        const prepared = try replacement.prepare(a);
        const scope = replacement.previous.scope;
        if (owner.replica == 0 or owner.replica > prepared.count or owner.generation != prepared.generation or
            placement.record.metadata_version != scope.transition_generation or
            placement.authority.metadata_group_id != scope.range.metadata_group_id or
            !std.meta.eql(placement.namespace, scope.range.namespace) or !std.meta.eql(placement.policy_id.bytes, scope.primary_policy) or
            leader.term < prepared.cut.term or leader.applied_index <= prepared.cut.index or leader.applied_index == std.math.maxInt(u64))
            return error.CheckpointActivationChanged;
        const i: usize = @intCast(owner.replica - 1);
        const incoming = replacement.successor.replicas[i].identity;
        if (owner.node != incoming.node_id or prepared.before[i] == incoming.node_id) return error.PlacementIdentityMismatch;
        const source_slot = std.mem.indexOfScalar(u64, prepared.before[0..prepared.count], leader.node) orelse return error.PlacementIdentityMismatch;
        if (prepared.after[source_slot] != leader.node) return error.PlacementIdentityMismatch;
        const slot = try Admission.create(a, .{
            .prepared = &prepared,
            .owner = owner,
            .authorized_revision = replacement.authorized_revision,
            .incoming = incoming,
        }, placement, prepared.before[0..prepared.count], replacement.predecessor.cohort);
        errdefer slot.destroy();
        const self = try a.create(Plan);
        self.* = .{
            .alloc = a,
            .io = io,
            .slot = slot,
            .channel = wire.Link.membershipCommitment(&prepared),
            .manifest_sha256 = replacement.sealed.manifest_sha256,
            .binding = scope.range,
            .primary_policy = scope.primary_policy,
            .source = replacement.previous.replicas[source_slot].identity,
            .leader = leader,
        };
        return self;
    }

    pub fn destroy(self: *Plan) void {
        if (self.accepted) |entries| raft.types.freeEntries(self.alloc, entries);
        self.slot.destroy();
        self.alloc.destroy(self);
    }

    /// Keep the receiver private. The link authenticates the peer identity,
    /// operation and entire batch before it calls receive.
    pub fn openLink(self: *Plan, root: []const u8, replacement: successor.Replacement, endpoints: []const wire.Endpoint, executor: http.RequestExecutor, max_bytes: usize) !wire.Link {
        var result = try wire.Link.initMembership(self.alloc, self.io, root, replacement, self.slot.owner, endpoints, executor, .{
            .ptr = self,
            .accept = receive,
        }, max_bytes);
        errdefer result.deinit();
        if (!std.meta.eql(result.commitment, self.channel)) return error.CheckpointActivationChanged;
        return result;
    }

    fn validate(self: *const Plan, entries: []const raft.Entry) !prefix.Prefix {
        const slot = self.slot;
        const cut = slot.cut;
        if (entries.len != self.leader.applied_index - cut.index) return error.MembershipEntryUnavailable;
        var log = try prefix.validate(self.alloc, .{
            .group_id = slot.owner.group_id,
            .generation = slot.owner.generation,
            .operation = slot.operation,
            .previous = slot.before[0..slot.count],
            .successor = slot.after[0..slot.count],
        }, .{ .index = cut.index, .term = cut.term }, entries);
        errdefer log.deinit();
        if (log.count != 1 or log.last.index != self.leader.applied_index or log.last.term != self.leader.term)
            return error.CheckpointActivationChanged;
        return log;
    }

    fn receive(ptr: *anyopaque, peer: Identity, batch: engine.runtime.transport_iface.PeerBatch) !void {
        const self: *Plan = @ptrCast(@alignCast(ptr));
        const slot = self.slot;
        if (!std.meta.eql(peer, self.source) or batch.peer_id != slot.owner.node or batch.groups.len != 1 or
            batch.groups[0].group_id != slot.owner.group_id or batch.groups[0].messages.len != 1)
            return error.Forbidden;
        const msg = batch.groups[0].messages[0];
        if (msg.msg_type != .append_entries or msg.from != self.leader.node or msg.to != slot.owner.node or
            msg.term != self.leader.term or msg.commit_index != self.leader.applied_index or
            msg.log_index != slot.cut.index or msg.log_term != slot.cut.term or msg.snapshot != null or
            msg.context.len != 0 or msg.responses.len != 0 or msg.reject or msg.reject_hint != 0 or msg.vote != null)
            return error.Forbidden;
        var log = try self.validate(msg.entries);
        defer log.deinit();
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        if (self.accepted) |retained| {
            for (retained, msg.entries) |previous, actual| {
                if (previous.index != actual.index or previous.term != actual.term or previous.entry_type != actual.entry_type or
                    !std.mem.eql(u8, previous.data, actual.data)) return error.CheckpointActivationChanged;
            }
            return;
        }
        self.accepted = try raft.types.cloneEntries(self.alloc, msg.entries);
    }

    fn acceptedEntries(self: *Plan) ![]const raft.Entry {
        try self.mutex.lock(self.io);
        defer self.mutex.unlock(self.io);
        return self.accepted orelse error.MembershipEntryUnavailable;
    }

    pub fn requirePlacement(self: *const Plan, placement: Placement) !void {
        const slot = self.slot;
        const record = placement.record;
        try placement.requireStorageOnly();
        if (record.group_id != slot.owner.group_id or record.replica_id != slot.owner.replica or
            record.local_node_id != slot.owner.node or record.metadata_version != slot.transition_generation or
            placement.store_id != slot.incoming.store_id or placement.root_incarnation != slot.incoming.root_incarnation or
            !std.meta.eql(placement.authority.metadata_incarnation, slot.incoming.metadata_incarnation) or
            placement.authority.metadata_group_id != self.binding.metadata_group_id or
            !std.meta.eql(placement.namespace, self.binding.namespace) or !std.meta.eql(placement.policy_id.bytes, self.primary_policy))
            return error.PlacementIdentityMismatch;
    }

    /// Reject absent delivery or a different generation before provisioning
    /// any local WAL files.
    pub fn requireReady(self: *Plan, sealed_manifest: []const u8) !void {
        _ = try self.acceptedEntries();
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(sealed_manifest, &digest, .{});
        if (!std.meta.eql(digest, self.manifest_sha256)) return error.CheckpointActivationChanged;
    }

    /// Stage only inside an unpublished generation, after the primary and
    /// projection have been imported at this same cut. Discard the private
    /// generation on error. The normal host must replay from the seal before
    /// the incoming peer can acknowledge application of its learner entry.
    pub fn prepareWal(self: *Plan, wal: *Wal, placement: Placement, files: Files) !void {
        const slot = self.slot;
        const cut = slot.cut;
        try self.requirePlacement(placement);
        if (!std.meta.eql(files.authority.scope, try self.binding.scope(placement.policy_id))) return error.PlacementIdentityMismatch;
        const conf = wal.store.conf_state;
        if (!wal.cfg.managed_row_log or wal.cfg.wal.no_sync or !wal.emptyForManagedBootstrap() or
            wal.placement_owner != null or !wal.store.hard_state.eql(.{}) or !conf.eql(.{}) or
            wal.store.compactedIndex() != 0 or wal.store.snapshot_state.metadata.index != 0)
            return error.InvalidReplicaState;

        try self.requireReady(files.sealed_manifest);
        const entries = try self.acceptedEntries();
        var log = try self.validate(entries);
        defer log.deinit();
        var verified = try files.authority.openCohortFiles(self.alloc, self.io, cut, files.sealed_manifest, files.projection_path, files.primary_path);
        defer verified.deinit(self.io);
        const payload: checkpoint.CohortPayload = .{ .io = self.io, .files = verified, .sealed_manifest = files.sealed_manifest };
        try wal.seedCohortCheckpoint(.{
            .index = cut.index,
            .term = cut.term,
            .conf_state = .{ .voters = slot.before[0..slot.count] },
        }, .{}, payload);

        // Run the authenticated append through Raft itself. Derive the
        // learner set from its committed change, never from route membership.
        var follower = try raft.raft.Raft.init(self.alloc, .{
            .group_id = slot.owner.group_id,
            .id = slot.owner.node,
            .peers = slot.peerIds(),
            .applied = cut.index,
            .conf_state_covers_applied = true,
            .disable_proposal_forwarding = true,
        }, wal.storage());
        defer follower.deinit();
        try follower.step(.{
            .msg_type = .append_entries,
            .from = self.leader.node,
            .to = slot.owner.node,
            .term = self.leader.term,
            .log_index = cut.index,
            .log_term = cut.term,
            .commit_index = self.leader.applied_index,
            .entries = @constCast(entries),
        });
        const live = follower.log.entriesFrom(cut.index + 1);
        if (follower.log.committed != log.last.index or follower.log.lastIndex() != log.last.index or live.len != entries.len or
            follower.hard_state.voted_for != null or follower.hard_state.current_term != self.leader.term or
            follower.hard_state.commit_index != log.last.index) return error.MembershipEntryUnavailable;
        const applied_conf = try follower.applyConfChangeV2(log.changes[0]);
        if (try log.next(slot.owner, applied_conf) != .joint) return error.CheckpointActivationChanged;
        try wal.groupStorage().persistReady(slot.owner.group_id, .{
            .hard_state = follower.hard_state,
            .entries = live,
            .conf_state = applied_conf,
        });
        try wal.flushForShutdown();
        try self.verifyPreparedWal(wal);
    }

    /// Recheck after closing and reopening the encrypted WAL and before
    /// publishing the generation. No additional authorization is granted.
    pub fn verifyPreparedWal(self: *Plan, wal: *Wal) !void {
        try self.verifyDeliveredWal(wal, self.slot.cut.index);
    }

    /// Once projection replay has finished, the identical delivered suffix
    /// must be durable, committed, applied and still in the learner phase.
    pub fn verifyAppliedWal(self: *Plan, wal: *Wal) !void {
        try self.verifyDeliveredWal(wal, self.leader.applied_index);
        var log = try self.validate(wal.store.entries_state.items);
        defer log.deinit();
        if (try log.next(self.slot.owner, wal.store.conf_state) != .joint) return error.CheckpointActivationChanged;
    }

    fn verifyDeliveredWal(self: *Plan, wal: *Wal, completed: u64) !void {
        const slot = self.slot;
        const cut = slot.cut;
        try slot.requireStartup(wal);
        const receipt = try wal.publishedSnapshotReceipt(.{ .index = cut.index, .term = cut.term });
        if (wal.durableCompletedAppliedIndex() != completed or wal.store.compactedIndex() != cut.index or
            wal.store.hard_state.commit_index != self.leader.applied_index or wal.durable_last_index != self.leader.applied_index or
            wal.durable_hard_state.current_term != self.leader.term or wal.store.hard_state.voted_for != null or
            !std.meta.eql(receipt.manifest_digest, self.manifest_sha256)) return error.MembershipEntryUnavailable;
        const retained = wal.store.entries_state.items;
        const expected = try self.acceptedEntries();
        if (retained.len != expected.len) return error.MembershipEntryUnavailable;
        for (retained, expected) |actual, entry| {
            if (actual.index != entry.index or actual.term != entry.term or actual.entry_type != entry.entry_type or
                !std.mem.eql(u8, actual.data, entry.data)) return error.CheckpointActivationChanged;
        }
    }
};

// The donor capture and private primary replay cross the storage-owner ABI.
// This runs in the linked recovery suite alongside the membership controls.
test "managed replacement control incoming learner authenticates the prefix and reopens its private generation before replay" {
    try exerciseReplacement(.canonical);
}

test "managed replacement control selected predecessor retains the original selector through interrupted successor cutover" {
    try exerciseReplacement(.selected);
}

test "managed replacement control live learner admission delivers the prefix before joint consensus" {
    try exerciseReplacement(.live);
}

fn exerciseReplacement(mode: enum { canonical, selected, live }) !void {
    const use_selected = mode == .selected;
    const fresh = mode == .live;
    @setEvalBranchQuota(4000);
    const local = @import("antfly_local_sources");
    const signing = local.storage_db_root_signing_identity;
    const cohort = @import("../metadata/managed_replica_cohort.zig");
    const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
    const managed = @import("managed_replica.zig");
    const t = std.testing;
    const a = t.allocator;
    const io = t.io;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const directory = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(directory);
    const cluster = "0123456789abcdef0123456789abcdef".*;
    const birth = @import("../metadata/managed_table_birth.zig");
    const files = @import("../metadata/managed_table_file.zig");
    const machine = @import("../raft/state_machine/mod.zig");
    const secret = "11111111111111111111111111111111";
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var pending = try birth.Pending.prepare(arena.allocator(), .{
        .namespace_id = 7,
        .logical_name = "reports",
        .issuer = "operator",
        .policy_id = @splat(3),
        .primary_policy = @splat(2),
        .schema_json =
        \\{"storage_mode":"protected_document","managed_encryption":{"field":"notes","read_role":"reader","write_role":"author","decrypt_role":"clinical"}}
        ,
    }, 1, cluster, "app", "public", 41, 8);
    pending.placement = .{ .transition_generation = if (mode == .canonical) 0 else 1 };
    pending.reserve_ranges = true;
    if (mode == .canonical) pending.definition.policy.initial_wrapping_keys = .{ .file = "k", .field = "field" };
    const range: birth.RangeAuthority = .{
        .pending = pending,
        .ordinal = 0,
        .range = try @import("../api/tables.zig").deriveInitialRangeForShard(arena.allocator(), try pending.placementTable(), pending.placement.?.transition_generation, 0),
    };
    const scope = try cohort.Scope.fromAuthority(a, range);
    try tmp.dir.writeFile(io, .{ .sub_path = "fields.json", .data =
        \\{"active":"field","keys":[{"id":"field","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},{"id":"field2","key":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"}]}
    });
    const fields_path = try tmp.dir.realPathFileAlloc(io, "fields.json", a);
    defer a.free(fields_path);
    const filename = try std.fmt.allocPrint(a, "{s}.json", .{std.fmt.bytesToHex(scope.primary_policy, .lower)});
    defer a.free(filename);
    try tmp.dir.writeFile(io, .{ .sub_path = filename, .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},{"id":"k2","key":"dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, filename, a);
    defer a.free(key_path);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const authority: checkpoint.Authority = .{ .scope = try scope.range.scope(.{ .bytes = scope.primary_policy }), .provider = ring.provider() };

    const members = try a.alloc(cohort.Replica, 4);
    defer a.free(members);
    var roots: [4]signing.State = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&roots));
    var pq: [4]signing.PqIdentity = undefined;
    defer std.crypto.secureZero(u8, std.mem.asBytes(&pq));
    for (members, &roots, &pq, 1..) |*member, *root, *identity, node| {
        const name = [_]u8{'0' + @as(u8, @intCast(node))};
        try tmp.dir.createDir(io, &name, .default_dir);
        const path = try tmp.dir.realPathFileAlloc(io, &name, a);
        defer a.free(path);
        root.* = try signing.loadOrCreate(a, io, path);
        identity.* = try signing.preparePqIdentity(a, io, path);
        member.* = try cohort.Replica.attest(a, io, .{ .directory = directory }, path, scope, .{
            .metadata_incarnation = cluster,
            .node_id = node,
            .store_id = node + 10,
            .root_incarnation = root.root_incarnation,
            .public_key = root.public_key,
        }, node + 20, identity);
    }
    const previous: cohort.Cohort = .{ .scope = scope, .replicas = members[0..3] };
    const encoded = try std.json.Stringify.valueAlloc(a, previous, .{});
    defer a.free(encoded);
    const old: @import("../metadata/managed_checkpoint_policy.zig").Activation = .{
        .scope = .{ .metadata_incarnation = cluster, .data_group = scope.range.group_id },
        .revision = 51,
        .cohort = cohort.durableDigest(encoded),
    };
    const cut: checkpoint.CohortCut = .{ .group = scope.range.group_id, .term = 8, .index = 1, .donor = 1, .cohort = old.cohort };
    const donor_path = try tmp.dir.realPathFileAlloc(io, "1", a);
    defer a.free(donor_path);
    const donor_node: managed.Node = .{
        .node_id = 1,
        .store_id = 11,
        .replica_root_dir = donor_path,
        .registry = .{ .directory = directory },
        .snapshot_registry = .{ .directory = directory },
    };
    const donor_offer = try (files.OfferRequest{
        .scope = scope,
        .cohort_digest = old.cohort,
        .slot = .{ .identity = members[0].identity, .replica_id = 1 },
        .pq_key_id = members[0].activation_key_id,
    }).offer(a, secret, roots[0], &pq[0]);
    const donor_ticket: files.Ticket = .{
        .authority = range,
        .entry = .{ .plan = donor_offer.plan, .installed = null },
        .reporter = members[0].reporter_incarnation,
        .installation_pq_key_id = members[0].activation_key_id,
    };
    var bootstrap_request = try (files.TicketRequest{
        .identity = donor_offer.plan.identity,
        .metadata_group = scope.range.metadata_group_id,
        .range_group = cut.group,
        .reporter = donor_ticket.reporter,
    }).sign(roots[0], .bootstrap);
    try bootstrap_request.countersign(.bootstrap, &pq[0]);
    const donor_primary = try managed.ManagedFileOwnerRef.open(a, io, donor_node, donor_ticket, secret, fields_path, null);
    var canonical_open = true;
    defer if (canonical_open) donor_primary.deinit();
    var installed = donor_ticket;
    installed.entry.installed = try donor_primary.selectedAcknowledgment(a, donor_node, donor_ticket, secret);
    var source = try managed.Replica.openBootstrapTicket(a, io, donor_node, .{ .file = donor_ticket, .cohort_json = encoded }, bootstrap_request);
    var source_open = true;
    defer if (source_open) source.deinit();
    source.row_owner = donor_primary;
    const row = try @import("managed_row_log.zig").encode(a, old.cohort, 77, .document, &.{.{
        .key = "row",
        .json =
        \\{"notes":"learner-private-row","public":"visible"}
        ,
    }});
    defer a.free(row);
    const first = [_]raft.Entry{.{ .term = cut.term, .index = cut.index, .data = row }};
    try source.wal.groupStorage().persistReady(cut.group, .{
        .hard_state = .{ .current_term = cut.term, .commit_index = cut.index },
        .entries = &first,
    });
    const initial = try machine.encodeCommittedEntries(a, &first);
    defer a.free(initial);
    try source.projectionBuilder().applyBatch(.{ .group_id = cut.group, .commit_index = cut.index, .entries_bytes = initial });
    try source.wal.setAppliedIndex(cut.index);
    try source.wal.flushForShutdown();
    const primary_path = try std.fs.path.join(a, &.{ directory, "primary" });
    defer a.free(primary_path);
    var materialized = capture: {
        var pin = try source.pinCohortCheckpoint(.{ .term = cut.term, .index = cut.index });
        defer pin.deinit();
        break :capture try pin.materialize(a, io, secret, primary_path, .{ .scope = authority.scope, .keyring_path = key_path });
    };
    defer materialized.deinit(a, io);
    const encrypted = materialized.sealed_manifest;
    const projection_path = materialized.projection.path;
    const sealed = try successor.Seal.open(a, authority, cut, encrypted);
    if (use_selected) {
        // Preserve the canonical WAL at the seal. Only the selected
        // generation will observe the subsequent configuration changes.
        const transfer_keys: policy.SnapshotKeyring = .{ .scope = authority.scope, .keyring_path = key_path };
        const selected = try source.publishReceivedCohortGeneration(a, io, donor_node, installed.entry.plan, secret, .{
            .cut = cut,
            .projection_path = projection_path,
            .primary_path = primary_path,
            .sealed_manifest = encrypted,
            .hard_state = source.wal.store.hard_state,
            .transfer = transfer_keys,
        }, sealed.manifest_sha256);
        try source.selectCohortGeneration(a, io, donor_node, installed, secret, selected, transfer_keys);
        source.deinit();
        source_open = false;
        donor_primary.deinit();
        canonical_open = false;
        source = try managed.Replica.openSelectedBootstrap(a, io, donor_node, .{ .file = installed, .cohort_json = encoded }, bootstrap_request, secret, fields_path, null, selected);
        source_open = true;
        try t.expectEqual(cut, source.cohort_base.?.cut);
        try t.expectEqual(cut.index, source.wal.store.compactedIndex());
    }
    const slots = [_]usize{ 0, 1, 3 };
    const next = try a.alloc(cohort.Replica, slots.len);
    defer a.free(next);
    var voters: [slots.len]activation.Voter = undefined;
    var keys: [slots.len]signing.PqPublicKey = undefined;
    for (slots, next, &voters, &keys) |i, *member, *voter, *key| {
        member.* = members[i];
        voter.* = .{
            .node = member.identity.node_id,
            .store = member.identity.store_id,
            .physical_root = member.identity.root_incarnation,
            .reporter = member.reporter_incarnation,
            .classical_key = member.identity.public_key,
            .pq_key_id = member.activation_key_id,
        };
        key.* = try pq[i].verifier();
    }
    const replacement: successor.Replacement = .{
        .predecessor = old,
        .authorized_revision = 53,
        .sealed = sealed,
        .generation = 9,
        .previous = previous,
        .successor = .{ .scope = scope, .replicas = next },
        .voters = &voters,
        .keys = &keys,
        .catalog_revision = 55,
    };
    const prepared = try replacement.prepare(a);
    const donor: Wal.PlacementOwner = .{ .group_id = cut.group, .node = 1, .replica = 1, .generation = 9 };
    const recipient_path = try tmp.dir.realPathFileAlloc(io, "4", a);
    defer a.free(recipient_path);
    const endpoints = [_]wire.Endpoint{
        .{ .node_id = 1, .base_uri = "https://donor.invalid" },
        .{ .node_id = 2, .base_uri = "https://second.invalid" },
        .{ .node_id = 3, .base_uri = "https://retiring.invalid" },
        .{ .node_id = 4, .base_uri = "https://incoming.invalid" },
    };
    const limit = 64 * 1024;
    const node: managed.Node = .{
        .node_id = 4,
        .store_id = 14,
        .replica_root_dir = recipient_path,
        .registry = .{ .directory = directory },
        .snapshot_registry = .{ .directory = directory },
    };
    var retained: @import("../raft/transport/managed_checkpoint_signer.zig").RetainedFloor = .{};
    const authority_floor: Floor = .{ .observed = old, .retained = &retained };
    const birth_pin = if (mode == .canonical) try policy.managedReplicaWrappingDigest("k", "field") else null;
    const local_cfg: reservation_mod.Local = .{
        .node = node,
        .reporter = voters[2].reporter,
        .operator_secret = secret,
        .field_keyring_path = fields_path,
        .wrapping = &.{ birth_pin, birth_pin, birth_pin },
        .wrapping_refs = &.{ null, null, null },
    };
    const pending_owner = try reservation_mod.reserve(a, io, local_cfg, authority_floor, replacement, range);
    const incoming = pending_owner.owner;
    const placement = pending_owner.placement;
    const ticket = pending_owner.ticket;
    const authorization = pending_owner.authorization;
    var mount = try pending_owner.mount();
    mount.applied_floor = .{ .term = 9, .index = if (fresh) 3 else 4 };
    try t.expectEqual(Wal.PlacementOwner{ .group_id = cut.group, .node = 4, .replica = 3, .generation = 9 }, incoming);
    try t.expectEqual(prepared.operation, pending_owner.operation);
    try t.expectEqual(try policy.managedReplicaWrappingDigest("k", "field"), authorization.wrapping_sha256);
    try t.expect(ticket.entry.installed == null and ticket.entry.rotation == null);
    if (mode == .canonical) {
        var changed = local_cfg;
        changed.reporter += 1;
        try t.expectError(error.StoreRootEnrollmentChanged, reservation_mod.reserve(a, io, changed, authority_floor, replacement, range));
        changed = local_cfg;
        changed.node.replica_root_dir = donor_path;
        try t.expectError(error.StoreRootEnrollmentChanged, reservation_mod.reserve(a, io, changed, authority_floor, replacement, range));
        changed = local_cfg;
        changed.node.node_id = 3;
        try t.expectError(error.PlacementIdentityMismatch, reservation_mod.reserve(a, io, changed, authority_floor, replacement, range));
        changed = local_cfg;
        changed.wrapping = &.{ null, null };
        try t.expectError(error.CheckpointActivationChanged, reservation_mod.reserve(a, io, changed, authority_floor, replacement, range));
        changed = local_cfg;
        changed.wrapping = &.{ null, null, try policy.managedReplicaWrappingDigest("k2", "field2") };
        try t.expectError(error.CheckpointActivationChanged, reservation_mod.reserve(a, io, changed, authority_floor, replacement, range));
        var wrong_range = range;
        wrong_range.pending.primary_policy[0] ^= 1;
        try t.expectError(error.StoreRootEnrollmentChanged, reservation_mod.reserve(a, io, local_cfg, authority_floor, replacement, wrong_range));
    }
    if (!fresh) {
        var transfer = captured: {
            const wal = &source.wal;
            try source.attachMembership(.{ .owner = donor, .prepared = &prepared, .authorized_revision = replacement.authorized_revision, .incoming = members[3].identity });
            var old_ids = [_]u64{ 1, 2, 3 };
            const intent: @import("../metadata/managed_membership_intent.zig").Intent = .{
                .group_id = cut.group,
                .generation = donor.generation,
                .operation = prepared.operation,
                .previous = &old_ids,
                .successor = &.{ 1, 2, 4 },
            };
            var learner = try intent.change(a, .learner);
            defer learner.deinit(a);
            const data = try learner.encode(a);
            defer a.free(data);
            const suffix = [_]raft.Entry{
                .{ .index = 2, .term = 8 },
                .{ .index = 3, .term = 8, .entry_type = .conf_change_v2, .data = data },
                .{ .index = 4, .term = 9 },
            };
            try wal.groupStorage().persistReady(cut.group, .{
                .hard_state = .{ .current_term = 9, .commit_index = 4 },
                .entries = &suffix,
                .conf_state = .{ .voters = &old_ids, .learners = @constCast(&[_]u64{4}) },
            });
            const authorized_entries = try machine.encodeCommittedEntries(a, &suffix);
            defer a.free(authorized_entries);
            try source.projectionBuilder().applyBatch(.{ .group_id = cut.group, .commit_index = 4, .entries_bytes = authorized_entries });
            try wal.setAppliedIndex(4);
            try wal.flushForShutdown();
            var leader = try raft.raft.Raft.init(a, .{
                .group_id = cut.group,
                .id = 1,
                .peers = &.{ 1, 2, 3, 4 },
                .applied = 4,
                .conf_state_covers_applied = true,
            }, wal.storage());
            defer leader.deinit();
            try t.expectError(error.PlacementNotReady, captureLearner(a, &prepared, wal, &leader, donor));
            leader.soft_state = .{ .leader_id = 1, .role = .leader };
            break :captured try captureLearner(a, &prepared, wal, &leader, donor);
        };
        defer transfer.deinit(a);
        try t.expectEqual(@as(usize, 3), transfer.message.entries.len);
        var retired = transfer.leader;
        retired.node = 3;
        try t.expectError(error.PlacementIdentityMismatch, Plan.preflight(a, io, replacement, placement, incoming, retired));
        const plan = try Plan.preflight(a, io, replacement, placement, incoming, transfer.leader);
        defer plan.destroy();
        try t.expectError(error.MembershipEntryUnavailable, plan.requireReady(encrypted));

        const Network = struct {
            recipient: *wire.Link,
            damage: bool = false,

            fn execute(ptr: *anyopaque, alloc: A, request: http.HttpRequest) !http.HttpResponse {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                const base = "https://incoming.invalid";
                if (!std.mem.startsWith(u8, request.uri, base)) return error.Forbidden;
                var req = request;
                req.uri = request.uri[base.len..];
                const bytes = try alloc.dupe(u8, request.body);
                defer alloc.free(bytes);
                if (self.damage and std.mem.eql(u8, req.uri, wire.batch_path)) bytes[bytes.len - 1] ^= 1;
                req.body = bytes;
                return self.recipient.handle(alloc, req);
            }

            fn reject(_: *anyopaque, _: Identity, _: engine.runtime.transport_iface.PeerBatch) !void {
                return error.Forbidden;
            }
        };
        var other = replacement;
        other.generation += 1;
        try t.expectError(error.CheckpointActivationChanged, plan.openLink(recipient_path, other, endpoints[0..3], undefined, limit));
        try t.expectError(error.Forbidden, plan.openLink(donor_path, replacement, endpoints[0..3], undefined, limit));
        {
            var receiver = try plan.openLink(recipient_path, replacement, endpoints[0..3], undefined, limit);
            defer receiver.deinit();
            try t.expectEqualSlices(u64, &.{ 1, 2, 3, 4 }, receiver.voter_ids);
            try t.expectError(error.ManagedPrimaryKeyPolicyUnavailable, receiver.checkpointVoters(cut.group, receiver.commitment, members[3].identity, members[0].identity));
            var denied = try receiver.handle(a, .{ .method = .POST, .uri = wire.row_activation_path, .body = "" });
            defer denied.deinit(a);
            try t.expectEqual(@as(u16, 404), denied.status);
            var network = Network{ .recipient = &receiver, .damage = true };
            var sender = try wire.Link.initMembership(a, io, donor_path, replacement, donor, endpoints[1..], .{
                .ptr = &network,
                .vtable = &.{ .execute = Network.execute },
            }, .{ .ptr = &network, .accept = Network.reject }, limit);
            defer sender.deinit();
            try t.expectError(error.CohortChannelRejected, transfer.send(&sender));
            try t.expectError(error.MembershipEntryUnavailable, plan.acceptedEntries());
            network.damage = false;
            var invalid = transfer;
            var invalid_entries = transfer.message.entries[0..3].*;
            invalid_entries[0].data = @constCast("put:bad=value");
            invalid.message.entries = &invalid_entries;
            try t.expectError(error.CohortChannelRejected, invalid.send(&sender));
            try t.expectError(error.MembershipEntryUnavailable, plan.acceptedEntries());
            try transfer.send(&sender);
            try transfer.send(&sender);
            try t.expectEqual(@as(usize, 3), (try plan.acceptedEntries()).len);
        }

        try tmp.dir.createDir(io, "staged", .default_dir);
        const stage = try tmp.dir.realPathFileAlloc(io, "staged", a);
        defer a.free(stage);
        try t.expectError(error.CheckpointActivationChanged, managed.Replica.prepareIncomingWal(a, io, node, placement, plan, stage, "wrong generation", projection_path, primary_path));
        var wrong = placement;
        wrong.record.replica_id = 2;
        try t.expectError(error.PlacementIdentityMismatch, managed.Replica.prepareIncomingWal(a, io, node, wrong, plan, stage, encrypted, projection_path, primary_path));
        try managed.Replica.prepareIncomingWal(a, io, node, placement, plan, stage, encrypted, projection_path, primary_path);
        try t.expectError(error.InvalidReplicaState, managed.Replica.prepareIncomingWal(a, io, node, placement, plan, stage, encrypted, projection_path, primary_path));

        // Round-trip the internal linked-kernel authorization and retain no
        // dependency on the original offer or replacement's backing storage.
        const serialized = try std.json.Stringify.valueAlloc(a, authorization, .{});
        defer a.free(serialized);
        try t.expect(serialized.len < managed.IncomingAuthorization.max_bytes);
        const decoded = try record_reader.parseFromSlice(managed.IncomingAuthorization, a, serialized, .{});
        defer decoded.deinit();
        const input: managed.Replica.IncomingInput = .{
            .authorization = &decoded.value,
            .ticket = ticket,
            .operator_secret = secret,
            .field_keyring_path = fields_path,
            .sealed_manifest = encrypted,
            .projection_path = projection_path,
            .primary_path = primary_path,
        };
        var bad_input = input;
        bad_input.ticket.reporter += 1;
        try t.expectError(error.StoreRootEnrollmentChanged, managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, bad_input));
        bad_input = input;
        bad_input.ticket.entry.plan.cohort_digest = old.cohort;
        try t.expectError(error.StoreRootEnrollmentChanged, managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, bad_input));
        var tampered = authorization;
        tampered.offer.mldsa87[0] ^= 1;
        bad_input = input;
        bad_input.authorization = &tampered;
        try t.expectError(error.Forbidden, managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, bad_input));
        tampered = authorization;
        tampered.wrapping_sha256[0] ^= 1;
        try t.expectError(error.Forbidden, managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, bad_input));
        bad_input = input;
        bad_input.projection_path = primary_path;
        try t.expectError(error.InvalidSnapshot, managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, bad_input));
        bad_input = input;
        bad_input.primary_path = projection_path;
        try t.expectError(error.InvalidSnapshot, managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, bad_input));
        var kernel_authorization = authorization;
        if (mode == .canonical) {
            // An authenticated committed rotation selects non-active local
            // entries. No provider names travel on the learner channel.
            var rotated = local_cfg;
            rotated.wrapping = &.{ null, null, try policy.managedReplicaWrappingDigest("k2", "field2") };
            rotated.wrapping_refs = &.{ null, null, try files.RotationWrappingKeyRefs.init("k", "field2") };
            try t.expectError(error.Forbidden, reservation_mod.reserve(a, io, rotated, authority_floor, replacement, range));
            rotated.wrapping_refs = &.{ null, null, try files.RotationWrappingKeyRefs.init("k2", "field2") };
            const alternate = try reservation_mod.reserve(a, io, rotated, authority_floor, replacement, range);
            try t.expectEqual(ticket.entry.plan, alternate.ticket.entry.plan);
            try t.expectEqual(rotated.wrapping[2].?, alternate.authorization.wrapping_sha256);
            kernel_authorization = alternate.authorization;
            var private_input = input;
            private_input.authorization = &alternate.authorization;
            private_input.ticket = alternate.ticket;
            var generation = try managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, private_input);
            defer generation.deinit();
            try t.expectEqual(cut.index, (try generation.primary.appliedReceipt()).?.index);
        }
        const stage_name = checked: {
            var generation = try managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, input);
            defer generation.deinit();
            const mounted = &generation.replica;
            try t.expectEqualSlices(u64, &.{ 1, 2, 3 }, mounted.voterIds().?);
            try t.expectEqualSlices(u64, &.{4}, mounted.wal.store.conf_state.learners);
            try t.expectEqual(incoming, mounted.wal.placement_owner.?);
            try t.expectEqual(old.cohort, mounted.cohort_base.?.cut.cohort);
            try t.expectEqual(prepared.successor, mounted.membership_slot.?.successor);
            try t.expectEqual(cut.index, mounted.wal.durableCompletedAppliedIndex());
            try t.expectEqual(cut.index, (try generation.primary.appliedReceipt()).?.index);
            try t.expectEqual(cut.index, (try mounted.projection.latestBatch(cut.group)).?.commit_index);
            const path = try std.fs.path.join(a, &.{ generation.stage.path(), "primary.aflite" });
            defer a.free(path);
            const ciphertext = try std.Io.Dir.cwd().readFileAlloc(io, path, a, .limited(32 * 1024 * 1024));
            defer a.free(ciphertext);
            try t.expect(std.mem.indexOf(u8, ciphertext, "learner-private-row") == null);
            try t.expectError(error.PlacementNotReady, mounted.pinCohortCheckpoint(.{ .index = cut.index, .term = cut.term }));
            try t.expectError(error.PlacementNotReady, generation.primary.selectedAcknowledgment(a, node, ticket, secret));
            try t.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, generation.stage.livePath(), .{}));
            // Replay through the ordinary committed projection admission. A
            // substitute normal entry at the learner position cannot advance it.
            var fake = transfer.message.entries[0..3].*;
            fake[1] = .{ .index = 3, .term = 8 };
            const changed = try machine.encodeCommittedEntries(a, &fake);
            defer a.free(changed);
            try t.expectError(error.CheckpointActivationChanged, mounted.projectionBuilder().applyBatch(.{ .group_id = cut.group, .commit_index = 4, .entries_bytes = changed }));
            const replay = try machine.encodeCommittedEntries(a, transfer.message.entries);
            defer a.free(replay);
            try mounted.projectionBuilder().applyBatch(.{ .group_id = cut.group, .commit_index = 4, .entries_bytes = replay });
            try mounted.wal.setAppliedIndex(4);
            try mounted.wal.flushForShutdown();
            try mounted.restoreRowState();
            try managed.Replica.validateMembershipStartup(mounted, &mounted.wal, mounted.voterIds().?, plan.slot.peerIds());
            try t.expectEqual(@as(u64, 4), (try mounted.projection.latestBatch(cut.group)).?.commit_index);
            try t.expectEqual(cut.index, (try generation.primary.appliedReceipt()).?.index);
            break :checked try a.dupe(u8, generation.stage.path());
        };
        defer a.free(stage_name);
        try t.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, stage_name, .{}));
        // Exercise the split owner boundary with a separate disposable stage.
        // The storage kernel revalidates the offer and seal, and denies reuse
        // of an already populated stage even for an identical authorization.
        {
            const server = @import("antfly_source_root").antfly_sources.storage_test_provider;
            const abi = server.kernel_owner_abi;
            var context: ?*anyopaque = null;
            var owner_io = io;
            const borrow = @import("antfly_runtime_abi").io_abi.Borrow.init(&owner_io);
            try t.expectEqual(.ok, server.storageOwnerContextCreateWithRuntime(&.{
                .memory_limit_bytes = 256 * 1024 * 1024,
                .io = &borrow,
            }, &context));
            defer std.debug.assert(server.storageOwnerContextDestroy(context) == .ok);
            const target = try std.fmt.allocPrint(a, "{s}/managed-incoming/group-{d}", .{ recipient_path, cut.group });
            defer a.free(target);
            var transition = try local.storage_db_generation_lifecycle.beginProcessExclusiveWithIo(target, io);
            defer transition.deinit();
            var private_stage = try transition.beginStaging();
            defer private_stage.deinit();
            const bytes = try std.json.Stringify.valueAlloc(a, ticket, .{});
            defer a.free(bytes);
            const prepare: abi.ManagedFilePrepareRequest = .{
                .context = context,
                .node_id = node.node_id,
                .store_id = node.store_id,
                .replica_root = .fromSlice(node.replica_root_dir),
                .primary_keyring_registry = .fromSlice(directory),
                .field_keyring = .fromSlice(fields_path),
                .operator_secret = .fromSlice(secret),
                .ticket = .fromSlice(bytes),
            };
            const kernel_bytes = try std.json.Stringify.valueAlloc(a, kernel_authorization, .{});
            defer a.free(kernel_bytes);
            var spec: abi.ManagedFileIncomingRequest = .{
                .authorization = .fromSlice(kernel_bytes),
                .snapshot_registry = .fromSlice(directory),
                .root = .fromSlice(private_stage.path()),
                .primary_path = .fromSlice(primary_path),
                .sealed_manifest = .fromSlice("wrong seal"),
            };
            try t.expect(server.managedFileImportLearner(&prepare, &spec) != .ok);
            spec.sealed_manifest = .fromSlice(encrypted);
            try t.expectEqual(.ok, server.managedFileImportLearner(&prepare, &spec));
            try t.expect(server.managedFileImportLearner(&prepare, &spec) != .ok);
            if (mode == .canonical) {
                const path = try std.fs.path.join(a, &.{ private_stage.path(), "primary.aflite" });
                defer a.free(path);
                var handle: ?*anyopaque = null;
                defer server.managedFileClose(handle);
                // The ordinary ticket is still pinned at birth. Neither a
                // grant nor a different private path can override the fence.
                try t.expectEqual(.invalid_protected_field_policy, server.managedFileOpenCheckpoint(&prepare, .fromSlice(path), .{}, &handle));
                try t.expect(handle == null);
                var request = prepare;
                const wrong_pin = try authorization.encodeReopen(a, ticket);
                defer a.free(wrong_pin);
                request.ticket = .fromSlice(wrong_pin);
                try t.expectEqual(.invalid_protected_field_policy, server.managedFileOpenCheckpoint(&request, .fromSlice(path), .{}, &handle));
                try t.expect(handle == null);
                const pinned = try kernel_authorization.encodeReopen(a, ticket);
                defer a.free(pinned);
                request.ticket = .fromSlice(pinned[0 .. bytes.len + 1]);
                try t.expectEqual(.invalid_argument, server.managedFileOpenCheckpoint(&request, .fromSlice(path), .{}, &handle));
                request.ticket = .fromSlice(pinned);
                try t.expectEqual(.invalid_argument, server.managedFileOpen(&request, &handle));
                try t.expectEqual(.invalid_argument, server.managedFileOpenCheckpoint(&request, .fromSlice(path), .fromSlice(secret), &handle));
                try t.expectEqual(.invalid_replica_state, server.managedFileOpenCheckpoint(&request, .fromSlice(primary_path), .{}, &handle));
                try t.expect(handle == null);
                try t.expectEqual(.ok, server.managedFileOpenCheckpoint(&request, .fromSlice(path), .{}, &handle));
                try t.expectEqual(.ok, server.managedFileRequireWrappingDigest(handle, &.{
                    .operator_secret = .fromSlice(secret),
                    .digest = try policy.managedReplicaWrappingDigest("k2", "field2"),
                }));
            }
        }
        // Rebuild a private generation after discard. An unprojected or
        // stale candidate must never get a durable name.
        {
            var generation = try managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, input);
            defer generation.deinit();
            try t.expectError(error.StorageOwnerAdmissionPending, managed.ManagedFileOwnerRef.open(a, io, node, ticket, secret, fields_path, null));
            try t.expectError(error.MembershipEntryUnavailable, generation.publish(a, plan, &mount));
            try generation.replay(a, plan);
            try generation.replay(a, plan);
            var missing = mount;
            missing.authority.observed = null;
            try t.expectError(error.CheckpointProofDowngrade, generation.publish(a, plan, &missing));
            try t.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, generation.stage.livePath(), .{}));
            try generation.publish(a, plan, &mount);
            try t.expectError(error.InvalidReplicaState, generation.publish(a, plan, &mount));
        }
        // A fresh plan cannot reprovision this owner and ordinary bootstrap
        // cannot manufacture an unprotected alternate history.
        try t.expectError(error.InvalidReplicaState, managed.Replica.prepareIncomingGeneration(a, io, node, placement, plan, input));
        var empty = placement;
        empty.record.bootstrap_mode = .empty;
        try t.expectError(error.StorageOwnerAdmissionPending, managed.Replica.openPlacement(a, io, node, empty));
        try t.expectError(error.StorageOwnerAdmissionPending, managed.ManagedFileOwnerRef.open(a, io, node, ticket, secret, fields_path, null));
    }
    // Recovery no longer has the donor files or an inbound link. Authenticate
    // the immutable operation against the encrypted learner log itself.
    const detached_primary = try std.fmt.allocPrint(a, "{s}.offline", .{primary_path});
    defer a.free(detached_primary);
    // A stopped owner may clean only classified partials in its spool.
    // Hold the transfer outside that spool until successor conversion.
    const detached_projection = try std.fs.path.join(a, &.{ directory, "projection.offline" });
    defer a.free(detached_projection);
    const cwd = std.Io.Dir.cwd();
    try cwd.renamePreserve(primary_path, cwd, detached_primary, io);
    defer cwd.deleteFile(io, detached_primary) catch {};
    try cwd.renamePreserve(projection_path, cwd, detached_projection, io);
    defer cwd.deleteFile(io, detached_projection) catch {};
    if (!fresh) {
        var stale = mount;
        stale.owner.generation += 1;
        try t.expectError(error.PlacementIdentityMismatch, managed.Replica.openIncomingGeneration(a, io, node, placement, &stale));
        stale = mount;
        stale.applied_floor.?.term += 1;
        try t.expectError(error.MembershipEntryUnavailable, managed.Replica.openIncomingGeneration(a, io, node, placement, &stale));
        var tampered = authorization;
        tampered.replacement.authorized_revision += 1;
        stale = mount;
        stale.authorization = &tampered;
        try t.expectError(error.CheckpointActivationChanged, managed.Replica.openIncomingGeneration(a, io, node, placement, &stale));

        const election = [_]raft.Entry{.{ .term = 10, .index = 5 }};
        const election_batch = try machine.encodeCommittedEntries(a, &election);
        defer a.free(election_batch);
        {
            var resumed = try managed.Replica.openIncomingGeneration(a, io, node, placement, &mount);
            defer resumed.deinit();
            try t.expectError(error.StorageOwnerAdmissionPending, managed.Replica.openIncomingGeneration(a, io, node, placement, &mount));
            try t.expectEqual(incoming, resumed.wal.placement_owner.?);
            try t.expectEqualSlices(u64, &.{ 1, 2, 3 }, resumed.voterIds().?);
            try t.expectEqualSlices(u64, &.{4}, resumed.wal.store.conf_state.learners);
            try t.expectEqual(cut.index, (try resumed.row_owner.?.appliedReceipt()).?.index);
            try t.expectError(error.PlacementNotReady, resumed.row_owner.?.selectedAcknowledgment(a, node, ticket, secret));
            try t.expectEqual(@as(u64, 4), resumed.wal.durableCompletedAppliedIndex());
            try resumed.wal.groupStorage().persistReady(cut.group, .{
                .hard_state = .{ .current_term = 10, .commit_index = 5 },
                .entries = &election,
            });
            try resumed.projectionBuilder().applyBatch(.{ .group_id = cut.group, .commit_index = 5, .entries_bytes = election_batch });
            try resumed.wal.flushForShutdown();
            // Crash boundary after projection commit and before the applied marker.
        }
        {
            var resumed = try managed.Replica.openIncomingGeneration(a, io, node, placement, &mount);
            defer resumed.deinit();
            try t.expectEqual(@as(u64, 4), resumed.wal.durableCompletedAppliedIndex());
            try t.expectEqual(@as(u64, 5), (try resumed.projection.latestBatch(cut.group)).?.commit_index);
            try resumed.projectionBuilder().applyBatch(.{ .group_id = cut.group, .commit_index = 5, .entries_bytes = election_batch });
            try resumed.wal.setAppliedIndex(5);
            try resumed.wal.flushForShutdown();
            try managed.Replica.validateMembershipStartup(&resumed, &resumed.wal, resumed.voterIds().?, resumed.membership_slot.?.peerIds());
        }
    }
    const runtime = test_data_runtime;
    // Resume a surviving original voter after the durable learner change.
    // Its persisted roster must remain inadmissible to ordinary serving.
    source.deinit();
    source_open = false;
    if (canonical_open) {
        donor_primary.deinit();
        canonical_open = false;
    }
    const original_request: runtime.IncomingLearnerMount.Original = .{
        .authority = mount.authority,
        .owner = donor,
        .replacement = replacement,
        .ticket = .{ .file = installed, .cohort_json = encoded },
        .request = bootstrap_request,
        .applied_floor = if (fresh) .{ .term = cut.term, .index = cut.index } else .{ .term = 9, .index = 4 },
    };
    const input_checkpoint: successor_fixture.conversion.Source = .{
        .sealed_manifest = encrypted,
        .primary_path = detached_primary,
        .projection_path = detached_projection,
    };
    const durable = arena.allocator();
    const original_set = try durable.alloc(runtime.IncomingLearnerMount.Original, 3);
    original_set[0] = original_request;
    var owners: [3]managed.Node = @splat(donor_node);
    for (original_set[1..], owners[1..], 1..) |*old_voter, *owner, i| {
        const name = [_]u8{'1' + @as(u8, @intCast(i))};
        const member = &members[i];
        owner.node_id = member.identity.node_id;
        owner.store_id = member.identity.store_id;
        owner.replica_root_dir = try tmp.dir.realPathFileAlloc(io, &name, durable);
        const reservation = try (files.OfferRequest{
            .scope = scope,
            .cohort_digest = old.cohort,
            .slot = .{ .identity = member.identity, .replica_id = i + 1 },
            .pq_key_id = member.activation_key_id,
        }).offer(a, secret, roots[i], &pq[i]);
        old_voter.* = original_request;
        old_voter.owner = .{ .group_id = cut.group, .node = owner.node_id, .replica = i + 1, .generation = donor.generation };
        old_voter.applied_floor = .{ .term = cut.term, .index = cut.index };
        old_voter.ticket.file = .{
            .authority = range,
            .entry = .{ .plan = reservation.plan, .installed = null },
            .reporter = member.reporter_incarnation,
            .installation_pq_key_id = member.activation_key_id,
        };
        old_voter.request = try (files.TicketRequest{
            .identity = reservation.plan.identity,
            .metadata_group = scope.range.metadata_group_id,
            .range_group = cut.group,
            .reporter = old_voter.ticket.file.reporter,
        }).sign(roots[i], .bootstrap);
        try old_voter.request.countersign(.bootstrap, &pq[i]);
    }
    // Transfer ownership to the real controlled host and authenticated
    // route. Advancing the shared floor also invalidates the live host.
    const evidence = live: {
        const cfg: runtime.DataServerConfig = .{
            .replica_root_dir = recipient_path,
            .store_registration = .{ .node_id = node.node_id, .store_id = node.store_id },
            .primary_key_registry = node.registry,
            .snapshot_key_registry = node.snapshot_registry,
            .managed_range_keys = .{ .operator_secret = secret, .field_keyring_path = fields_path },
        };
        var network: successor_fixture.Network = .{ .endpoints = &endpoints, .routers = undefined };
        for (&network.routers, 1..) |*router, id| router.* = wire.Router.init(a, io, id);
        defer for (&network.routers) |*router| router.deinit();
        const executor: http.RequestExecutor = .{ .ptr = &network, .vtable = &.{ .execute = successor_fixture.Network.execute } };
        var round_floor: @import("../raft/transport/managed_checkpoint_signer.zig").RetainedFloor = .{};
        var round = mount;
        round.authority.retained = &round_floor;
        var original = original_request;
        original.authority = round.authority;
        if (mode == .canonical) try t.expectError(error.InvalidPrimaryKeyPolicyBinding, managed.Replica.openBootstrapTicket(a, io, donor_node, original.ticket, original.request));
        var donor_cfg = cfg;
        donor_cfg.replica_root_dir = donor_path;
        donor_cfg.store_registration = .{ .node_id = donor_node.node_id, .store_id = donor_node.store_id };
        const donor_router = &network.routers[0];
        original.request.mldsa87 = null;
        try t.expectError(error.Forbidden, runtime.IncomingLearnerMount.openOriginal(a, io, donor_cfg, &original, donor_router, endpoints[1..], executor, limit, .{ .async_send_worker_count = 1 }));
        original.request = bootstrap_request;
        original.applied_floor.?.term += 1;
        try t.expectError(error.MembershipEntryUnavailable, runtime.IncomingLearnerMount.openOriginal(a, io, donor_cfg, &original, donor_router, endpoints[1..], executor, limit, .{ .async_send_worker_count = 1 }));
        original.applied_floor.?.term -= 1;
        const resumed = try runtime.IncomingLearnerMount.openOriginal(a, io, donor_cfg, &original, donor_router, endpoints[1..], executor, limit, .{ .async_send_worker_count = 1 });
        defer resumed.deinit();
        try resumed.progress(false);
        try t.expect(resumed.link.membership_only);
        try t.expectEqual(use_selected, resumed.canonical == null);
        if (use_selected) {
            try t.expectEqual(cut, resumed.host.replica.cohort_base.?.cut);
            try t.expectEqual(cut.index, resumed.host.replica.wal.store.compactedIndex());
        }
        try t.expectEqual(donor, resumed.host.replica.wal.placement_owner.?);
        try t.expectEqualSlices(u64, if (fresh) &.{} else &.{4}, resumed.host.replica.wal.store.conf_state.learners);
        try t.expectEqual(cut.index, (try resumed.host.replica.row_owner.?.appliedReceipt()).?.index);

        // Both the second survivor and the outgoing voter start at the
        // sealed cut. They must learn the donor's retained suffix via Raft.
        var peers: [2]*runtime.IncomingLearnerMount = undefined;
        var opened: usize = 0;
        defer for (peers[0..opened]) |peer| peer.deinit();
        for (owners[1..], original_set[1..], &peers, 1..) |owner, *prior, *peer, i| {
            var config = cfg;
            config.replica_root_dir = owner.replica_root_dir;
            config.store_registration = .{ .node_id = owner.node_id, .store_id = owner.store_id };
            prior.authority = round.authority;
            const router = &network.routers[i];
            const routes = [_]wire.Endpoint{ endpoints[0], endpoints[3 - i], endpoints[3] };
            try t.expectError(error.CatalogPublicationProofPending, runtime.IncomingLearnerMount.openOriginal(a, io, config, prior, router, &routes, executor, limit, .{ .async_send_worker_count = 1 }));
            {
                const primary = try managed.ManagedFileOwnerRef.open(a, io, owner, prior.ticket.file, secret, fields_path, null);
                defer primary.deinit();
                var voter = try managed.Replica.openBootstrapTicket(a, io, owner, prior.ticket, prior.request);
                defer voter.deinit();
                voter.row_owner = primary;
                prior.ticket.file.entry.installed = try primary.selectedAcknowledgment(a, owner, prior.ticket.file, secret);
                try voter.wal.groupStorage().persistReady(cut.group, .{
                    .hard_state = .{ .current_term = cut.term, .commit_index = cut.index },
                    .entries = &first,
                });
                try voter.projectionBuilder().applyBatch(.{ .group_id = cut.group, .commit_index = cut.index, .entries_bytes = initial });
                try voter.wal.setAppliedIndex(cut.index);
                try voter.wal.flushForShutdown();
            }
            peer.* = try runtime.IncomingLearnerMount.openOriginal(a, io, config, prior, router, &routes, executor, limit, .{ .async_send_worker_count = 1 });
            opened += 1;
            try peer.*.progress(false);
            try t.expectEqual(cut.index, peer.*.host.replica.wal.durableCompletedAppliedIndex());
            try t.expect(peer.*.link.membership_only);
        }
        const second = peers[0];
        const outgoing = peers[1];
        const rounds = if (@import("builtin").is_test) @import("managed_membership_round.zig") else struct {};
        const Live = struct {
            const catalog = @import("../metadata/managed_checkpoint_change.zig");
            ref: catalog.Reference,
            observed: catalog.Observation,
            restart_after_read: bool = false,
            cancel_after_read: ?*std.atomic.Value(bool) = null,
            deadline: ?u64 = null,
            bounded_reads: usize = 0,
            fn read(ptr: *anyopaque, _: A, expected: catalog.Reference, request: ?rounds.Observer.Context) !catalog.Observation {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (request) |caller| {
                    self.deadline = caller.deadline_ns;
                    self.bounded_reads += 1;
                }
                if (!std.meta.eql(self.ref, expected)) return error.CheckpointActivationChanged;
                const current = self.observed;
                if (self.cancel_after_read) |canceled| canceled.store(true, .release);
                if (self.restart_after_read) {
                    self.restart_after_read = false;
                    self.observed.reporters[2] += 1;
                }
                return current;
            }
        };
        var reports = Live{
            .ref = .{ .data_group = cut.group, .operation = prepared.operation },
            .observed = .{ .count = @intCast(prepared.count), .catalog_revision = prepared.catalog_revision },
        };
        for (prepared.voters, 0..) |voter, i| reports.observed.reporters[i] = voter.reporter;
        const observer: rounds.Observer = .{ .ptr = &reports, .read = Live.read };
        try t.expectError(error.ReadUnavailable, resumed.advanceMembership(100));
        try resumed.driver.bind(resumed, observer);
        try second.driver.bind(second, observer);
        try t.expectError(error.DeadlineExceeded, resumed.advanceMembership(0));
        try t.expectError(error.NotLeader, resumed.advanceMembership(100));
        reports.observed.reporters[0] += 1;
        try t.expectError(error.StoreRootEnrollmentChanged, resumed.advanceMembership(100));
        reports.observed.reporters[0] -= 1;
        reports.observed.catalog_revision -= 1;
        try t.expectError(error.CheckpointActivationChanged, resumed.advanceMembership(100));
        reports.observed.catalog_revision += 1;
        var collecting: rounds.Round = .{};
        // A mounted, recovered voter cannot act as the coordinator until
        // the owner has observed a current election on this exact roster.
        try t.expectError(error.NotLeader, collecting.advance(a, resumed, replacement));
        var wrong_generation = replacement;
        wrong_generation.generation += 1;
        try t.expectError(error.CheckpointActivationChanged, collecting.advance(a, resumed, wrong_generation));
        if (fresh) {
            // The previous voters decide to admit a learner. Prepare a
            // fourth private owner only from the elected donor's signed
            // prefix and the independently authenticated sealed files.
            const old_hosts = [_]*runtime.IncomingLearnerMount{ resumed, second, outgoing };
            try resumed.host.raft.host.campaignGroup(cut.group);
            try successor_fixture.waitApplied(io, &old_hosts, 1, 2);
            const proposed = resumed.advanceMembership(3000) catch |err| return successor_fixture.failed("nominate learner", err);
            try t.expect(proposed == .proposed);
            try t.expectEqual(@as(u64, 3), proposed.proposed.index);
            try successor_fixture.waitApplied(io, &old_hosts, 1, 3);
            const bridge = if (@import("builtin").is_test) @import("managed_learner_transfer.zig") else struct {};
            const target: bridge.Target = .{ .placement = placement, .request = &round };
            // The donor must be able to outlive the parsed assignment and
            // refresh reporters without changing its authenticated roster.
            const owned = &resumed.driver.replacement;
            try t.expect(owned.previous.replicas.ptr != previous.replicas.ptr);
            try t.expect(owned.successor.replicas.ptr != next.ptr);
            try t.expect(owned.voters.ptr != replacement.voters.ptr and owned.voters.ptr != resumed.driver.voters.ptr);
            try t.expect(owned.keys.ptr != replacement.keys.ptr and owned.keys.ptr == resumed.driver.prepared.keys.ptr);

            var bad_mount = round;
            bad_mount.owner.generation += 1;
            try t.expectError(error.PlacementIdentityMismatch, bridge.recipient(.{ .placement = placement, .request = &bad_mount }, a));
            const transfer_bytes = try std.json.Stringify.valueAlloc(a, try bridge.recipient(target, a), .{});
            defer a.free(transfer_bytes);
            try t.expect(transfer_bytes.len <= bridge.Recipient.max_bytes);
            for ([_][]const u8{ secret, fields_path, recipient_path, "replacement", "base_uri", "operator_secret" }) |sensitive|
                try t.expect(std.mem.indexOf(u8, transfer_bytes, sensitive) == null);
            const unpacked = try record_reader.parseFromSlice(bridge.Recipient, a, transfer_bytes, .{});
            defer unpacked.deinit();
            const destination = &unpacked.value;
            var wrong_recipient = destination.*;
            wrong_recipient.ref.operation[0] ^= 1;
            try t.expectError(error.CheckpointActivationChanged, bridge.captureFor(resumed, &wrong_recipient));
            wrong_recipient = destination.*;
            wrong_recipient.catalog_revision += 1;
            try t.expectError(error.CheckpointActivationChanged, bridge.captureFor(resumed, &wrong_recipient));
            wrong_recipient = destination.*;
            wrong_recipient.offer.mldsa87[0] ^= 1;
            try t.expectError(error.Forbidden, bridge.captureFor(resumed, &wrong_recipient));
            // Valid signatures from the correct physical owner still cannot
            // authorize a file bound to an earlier cohort.
            wrong_recipient.offer = try (files.OfferRequest{
                .scope = scope,
                .cohort_digest = old.cohort,
                .slot = .{ .identity = members[3].identity, .replica_id = 3 },
                .pq_key_id = members[3].activation_key_id,
            }).offer(a, secret, roots[3], &pq[3]);
            try t.expectError(error.StoreRootEnrollmentChanged, bridge.captureFor(resumed, &wrong_recipient));

            const call: rounds.Observer.Context = .{ .setting_admin = true, .deadline_ns = std.math.maxInt(u64) };
            try t.expectError(error.DeadlineExceeded, bridge.captureControlled(resumed, destination, .{ .deadline_ns = 0 }));
            try t.expectEqual(0, reports.bounded_reads);
            var canceled = std.atomic.Value(bool).init(false);
            reports.cancel_after_read = &canceled;
            try t.expectError(error.Canceled, bridge.captureControlled(resumed, destination, .{ .cancellation = .fromAtomic(&canceled) }));
            reports.cancel_after_read = null;
            try t.expectEqual(1, reports.bounded_reads);
            const position = bridge.captureControlled(resumed, destination, call) catch |err| return successor_fixture.failed("capture learner prefix", err);
            try t.expectEqual(call.deadline_ns, reports.deadline);
            try t.expectEqual(2, reports.bounded_reads);
            try t.expectEqual(position, try bridge.capture(resumed, target));
            try t.expectEqual(round.applied_floor.?.index, position.leader.applied_index);
            try t.expectEqual(round.applied_floor.?.term, position.leader.term);
            const Boundary = struct {
                binding: bridge.Owner.Binding,
                ref: Live.catalog.Reference,
                fn read(ptr: *anyopaque, ref: Live.catalog.Reference) !bridge.Owner.Binding {
                    const self: *@This() = @ptrCast(@alignCast(ptr));
                    if (!std.meta.eql(ref, self.ref)) return error.CheckpointActivationChanged;
                    return self.binding;
                }
                fn release(_: *wire.Router, _: u64) void {}
            };
            var boundary: Boundary = .{
                .ref = position.ref,
                .binding = .{ .node = node, .authority = placement.authority, .keys = cfg.managed_range_keys.?, .reporter = ticket.reporter, .live = reports.observed },
            };
            const owner: bridge.Owner = .{ .ptr = &boundary, .router = &network.routers[3], .read = Boundary.read, .release = Boundary.release };
            const bundle: bridge.Files = .{ .sealed_manifest = encrypted, .primary_path = detached_primary, .projection_path = detached_projection };
            var wrong_cut = position;
            wrong_cut.wrapping_sha256[0] ^= 1;
            try t.expectError(error.CheckpointActivationChanged, bridge.Receiver.open(owner, a, io, target, &wrong_cut, endpoints[0..3], executor, limit));
            wrong_cut = position;
            wrong_cut.plan = wrong_recipient.offer.plan;
            try t.expectError(error.CheckpointActivationChanged, bridge.Receiver.open(owner, a, io, target, &wrong_cut, endpoints[0..3], executor, limit));
            const receiver = try bridge.Receiver.open(owner, a, io, target, &position, endpoints[0..3], executor, limit);
            defer receiver.deinit();
            try t.expectError(error.MembershipEntryUnavailable, receiver.publish(target, bundle));
            reports.observed.reporters[2] += 1;
            try t.expectError(error.StoreRootEnrollmentChanged, bridge.send(resumed, target, &position));
            reports.observed.reporters[2] -= 1;
            reports.observed.reporters[1] += 1;
            try t.expectError(error.StoreRootEnrollmentChanged, bridge.sendTo(resumed, destination, &position));
            reports.observed.reporters[1] -= 1;
            wrong_cut = position;
            wrong_cut.leader.term += 1;
            try t.expectError(error.CheckpointActivationChanged, bridge.sendTo(resumed, destination, &wrong_cut));
            wrong_recipient = destination.*;
            wrong_recipient.offer.signature[0] ^= 1;
            try t.expectError(error.Forbidden, bridge.sendTo(resumed, &wrong_recipient, &position));
            // The learner restarted between prefix capture and signing-link
            // open. Rechecking after local I/O must prevent delivery.
            reports.restart_after_read = true;
            try t.expectError(error.StoreRootEnrollmentChanged, bridge.sendTo(resumed, destination, &position));
            reports.observed.reporters[2] -= 1;
            try t.expectError(error.MembershipEntryUnavailable, receiver.publish(target, bundle));
            try t.expectError(error.DeadlineExceeded, bridge.sendControlled(resumed, destination, &position, .{ .deadline_ns = 0 }));
            bridge.sendControlled(resumed, destination, &position, call) catch |err| return successor_fixture.failed("send learner prefix", err);
            try t.expectEqual(4, reports.bounded_reads);
            receiver.publish(target, bundle) catch |err| return successor_fixture.failed("publish learner prefix", err);
            try t.expectError(error.InvalidReplicaState, receiver.publish(target, bundle));
        }
        const mounted = try runtime.IncomingLearnerMount.open(a, io, cfg, placement, &round, &network.routers[3], endpoints[0..3], executor, limit, .{ .async_send_worker_count = 1 });
        defer mounted.deinit();
        try mounted.progress(false);
        try t.expect(mounted.host.raft.host.hasReplica(cut.group));
        try t.expectEqual(@as(u64, if (fresh) 3 else 5), mounted.host.replica.wal.durableCompletedAppliedIndex());
        try t.expectEqualSlices(u64, &.{4}, mounted.host.replica.wal.store.conf_state.learners);
        try t.expectEqualSlices(u64, &.{ 1, 2, 3, 4 }, mounted.link.voter_ids);
        try t.expect(mounted.link.membership_only);
        try t.expectError(error.ManagedPrimaryKeyPolicyUnavailable, mounted.link.checkpointVoters(cut.group, mounted.link.commitment, members[3].identity, members[0].identity));
        try t.expectEqual(mounted.link.commitment, resumed.link.commitment);
        try t.expectEqual(mounted.link.commitment, outgoing.link.commitment);
        try mounted.driver.bind(mounted, observer);
        try t.expectError(error.CheckpointActivationChanged, mounted.driver.bind(mounted, observer));
        try t.expectError(error.NotLeader, mounted.advanceMembership(100));
        try t.expectError(error.NotLeader, collecting.advance(a, mounted, replacement));
        const result = try successor_fixture.drive(a, durable, io, node, &round, owners, authority, input_checkpoint, original_set, .{ resumed, second, outgoing, mounted });
        try round_floor.observe(56);
        try t.expectError(error.CheckpointProofDowngrade, second.driver.recoverExit(second, replacement));
        try t.expectError(error.CheckpointProofDowngrade, resumed.advanceMembership(100));
        try t.expectError(error.CheckpointProofDowngrade, collecting.advance(a, resumed, replacement));
        try t.expectError(error.CheckpointProofDowngrade, rounds.acknowledgeMounted(a, mounted, replacement, recipient_path, donor.node, .{
            .node = incoming.node,
            .phase = .joint,
            .operation = prepared.operation,
            .barrier = .{
                .metadata_incarnation = prepared.cluster,
                .data_group = prepared.cut.group,
                .catalog_revision = replacement.catalog_revision,
                .leader_term = 10,
                .leader = donor.node,
                .cohort = prepared.successor,
                .nonce = @splat(1),
            },
        }));
        try t.expectError(error.CheckpointProofDowngrade, resumed.progress(true));
        try t.expectError(error.CheckpointProofDowngrade, outgoing.progress(true));
        try t.expectError(error.CheckpointProofDowngrade, mounted.progress(true));
        try t.expectError(error.CheckpointProofDowngrade, second.progress(true));
        break :live result;
    };
    try @import("../raft/storage/retained_physical_generation.zig").qualification.checkStoppedHandoff(node, ticket.entry.plan, fields_path, sealed, evidence.current.target.?.converted);
    const committed = try successor_fixture.exercise(a, io, node, &mount, owners, original_set, input_checkpoint, &roots, &pq, evidence, authority.provider);
    // Once the catalog rotates the floor, neither this operation nor a
    // delayed predecessor response may mount the learner again.
    var stale = mount;
    stale.authority.observed = committed;
    try t.expectError(error.CheckpointActivationChanged, managed.Replica.openIncomingGeneration(a, io, node, placement, &stale));
    try t.expectError(error.CheckpointProofDowngrade, managed.Replica.openIncomingGeneration(a, io, node, placement, &mount));
    try t.expectError(error.CheckpointProofDowngrade, pending_owner.mount());
    const canonical = try std.fmt.allocPrint(a, "{s}/managed-tables/group-{d}", .{ recipient_path, cut.group });
    defer a.free(canonical);
    try t.expectError(error.FileNotFound, std.Io.Dir.cwd().statFile(io, canonical, .{}));
}

/// Extend the real encrypted donor and incoming owner through a witnessed
/// joint change, exit, a refreshed election and an interrupted cutover.
const successor_fixture = if (@import("builtin").is_test) struct {
    const managed = @import("managed_replica.zig");
    const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
    const conversion = @import("storage/managed_checkpoint_conversion.zig");
    const Mount = test_data_runtime.IncomingLearnerMount;
    const files = @import("../metadata/managed_table_file.zig");
    const destinations = @import("../metadata/managed_successor_files.zig");
    const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
    const local = @import("antfly_local_sources");
    const DocStore = local.storage_docstore.DocStore;
    const Context = local.api_operation.RequestContext;
    const control = @import("../metadata/managed_checkpoint_change.zig");
    const client = @import("../metadata/managed_checkpoint_client.zig");
    const operator = @import("../metadata/managed_checkpoint_plan.zig");
    const Journal = @import("../metadata/managed_checkpoint_journal.zig").Store;
    const archive = @import("../metadata/managed_successor_archive.zig");
    const activation_policy = @import("../metadata/managed_checkpoint_policy.zig");
    const cohort = @import("../metadata/managed_replica_cohort.zig");
    const t = std.testing;

    const Network = struct {
        routers: [4]wire.Router,
        endpoints: []const wire.Endpoint,

        // Replace only socket I/O. Both Raft batches and approvals go through
        // the route decoder, sender proof and receiver's pinned verifier.
        fn execute(ptr: *anyopaque, a: A, request: http.HttpRequest) !http.HttpResponse {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            for (self.endpoints, &self.routers) |endpoint, *router| {
                if (!std.mem.startsWith(u8, request.uri, endpoint.base_uri)) continue;
                var req = request;
                req.uri = request.uri[endpoint.base_uri.len..];
                return router.handle(a, req);
            }
            return error.Forbidden;
        }
    };

    const Evidence = struct {
        current: successor.Current,
        installations: []destinations.Installation,
        approvals: []activation.Approval,
        recipients: []successor.Recipient,
        decision: successor.Decision,
        converted_manifest: []const u8,
    };

    fn status(host: *Mount) raft.Status {
        return host.host.raft.host.raftStatus(host.driver.ref.data_group).?;
    }

    fn failed(phase: []const u8, err: anyerror) anyerror {
        std.debug.print("managed replacement {s} failed with {s}\n", .{ phase, @errorName(err) });
        return err;
    }

    fn waitApplied(io: std.Io, hosts: []const *Mount, leader: u64, index: u64) !void {
        const primary = for (hosts) |host| {
            if (host.link.local_node == leader) break host;
        } else return error.UnknownGroup;
        const group = primary.host.raft.host.runtime_host.group(primary.driver.ref.data_group) orelse return error.UnknownGroup;
        const core = &group.raw_node.raft;
        for (0..3000) |turn| {
            var complete = true;
            for (hosts) |host| {
                const id = host.link.local_node;
                const conf = status(primary).conf_state;
                if (id == 3 and hosts.len == 4 and conf.voters_outgoing.len == 0 and std.mem.indexOfScalar(u64, conf.voters, 3) == null) continue;
                try host.progress(id == leader and turn % 20 == 19);

                const state = status(host);
                if (state.applied_index > index) return error.UnexpectedMembershipPosition;
                // Local durable apply can precede the final append response.
                // Wait for the same peer progress as a real proposal would.
                if (state.soft.leader_id != leader or state.applied_index != index or
                    !successor.Prepared.caughtUp(core.status(), core.peers, core.progress, id) or
                    host.host.replica.wal.durableCompletedAppliedIndex() != index) complete = false;
            }
            if (complete) return;
            try io.sleep(.fromMilliseconds(2), .awake);
        }
        for (hosts) |host| {
            const state = status(host);
            const wal = &host.host.replica.wal;
            std.debug.print("voter {d} leader {?d} term {d} last {d} committed {d} applied {d} completed {d} durable {d} waiting for {d}\n", .{ state.id, state.soft.leader_id, state.hard.current_term, state.last_index, state.hard.commit_index, state.applied_index, wal.completedAppliedIndex(), wal.durableCompletedAppliedIndex(), index });
        }
        for (core.peers, core.progress) |peer, p| {
            std.debug.print("leader {d} peer {d} match {d} active {}\n", .{ leader, peer, p.match_index, p.recent_active });
        }
        return error.MembershipProgressTimeout;
    }

    fn pauseLeader(io: std.Io, primary: *Mount, survivors: []const *Mount) !void {
        // The former leader is no longer ticked. Complete even in-flight
        // HTTP requests before draining the receiver queues. An old heartbeat
        // delivered after forgetLeader would reinstate its quorum lease.
        const sender = primary.link.driver orelse return error.ReadUnavailable;
        for (0..3000) |_| {
            if (sender.metricsSnapshot().retained_frames == 0) {
                var drained = true;
                for (survivors) |host| {
                    try host.progress(false);
                    if (host.host.raft.host.metricsSnapshot().pending_inbound_messages != 0) drained = false;
                }
                if (drained) break;
            }
            try io.sleep(.fromMilliseconds(2), .awake);
        } else return error.MembershipDrainTimeout;
        for (survivors) |host| {
            try host.host.raft.host.forgetLeader(primary.driver.ref.data_group);
            try t.expect(status(host).soft.leader_id == null);
        }
    }

    fn change(io: std.Io, hosts: [4]*Mount, phase: @import("../metadata/managed_membership_intent.zig").Phase, index: u64) !void {
        const leader = hosts[0];
        for ([_]u64{ 1, 2, 4 }) |voter| {
            const receipt = try leader.advanceMembership(3000);
            try t.expect(receipt == .acknowledged);
            try t.expectEqual(phase, receipt.acknowledged.phase);
            try t.expectEqual(voter, receipt.acknowledged.node);
        }
        const next = try leader.advanceMembership(3000);
        try t.expect(next == .proposed);
        try t.expectEqual(index, next.proposed.index);
        try t.expectEqual(status(leader).hard.current_term, next.proposed.term);
        try waitApplied(io, &hosts, 1, index);
    }

    /// The fixture supplies the catalog cut and voters from the four mounted
    /// hosts. Reserve, confirm and publish through the real change planner in
    /// encrypted metadata transactions. Observe each write in a fresh read.
    const Catalog = struct {
        db: *DocStore,
        group: u64,
        applied: u64,
        live: ?*const successor.Current = null,

        fn seed(self: *Catalog, a: A, originals: []const Mount.Original, roots: []const signing.State, pq: []const signing.PqIdentity) !void {
            const enrollment = @import("../metadata/store_root_enrollment.zig");
            const current = self.live.?;
            const floor = current.predecessor;
            const data = floor.scope.data_group;
            var txn = try self.db.beginWriteTxn();
            errdefer txn.abort();
            var buf: [256]u8 = undefined;
            try txn.put(try activation_policy.key(&buf, self.group, data), &try floor.encode());
            try txn.put(try cohort.key(&buf, self.group, data), originals[0].ticket.cohort_json);
            for (originals) |*original| {
                const entry = &original.ticket.file.entry;
                try txn.put(try entry.plan.key(&buf), try std.json.Stringify.valueAlloc(a, entry.*, .{}));
            }
            // Enroll the departed root too. Its historical verifier must
            // survive replacement even after its live file row is gone.
            for (roots, pq, 0..) |root, *signer, i| {
                const member = if (i < originals.len) &current.previous.replicas[i] else &current.successor.replicas[2];
                var proof: enrollment.HybridProof = undefined;
                const request = try proof.sign(member.identity, root, signer);
                try request.validate();
                const id = request.identity;
                try txn.put(try enrollment.key(&buf, self.group, id.store_id, id.root_incarnation), try std.json.Stringify.valueAlloc(a, id, .{}));
                try txn.put(try enrollment.pqKey(&buf, self.group, id.store_id, id.root_incarnation), &try signer.verifier());
            }
            try destinations.requirePending(a, &txn, current.*, &.{});
            try txn.commit();
        }

        fn terminal(self: *Catalog, a: A, txn: *DocStore.Txn, data: u64) !archive.Terminal {
            var buf: [256]u8 = undefined;
            return .{
                .metadata_group = self.group,
                .published = try activation_policy.Activation.decode(try txn.get(try activation_policy.key(&buf, self.group, data))),
                .roster = try a.dupe(u8, try txn.get(try cohort.key(&buf, self.group, data))),
                .snapshot_index = self.applied,
            };
        }

        fn dispatch(self: *Catalog, a: A, command: *const control.Command) !control.Progress {
            const data = command.dataGroup();
            for (0..2) |attempt| {
                const writable = self.live != null and attempt == 0 and command.* != .inspect;
                var txn = if (writable) try self.db.beginWriteTxn() else try self.db.beginReadTxn();
                var committed = false;
                defer if (!committed) txn.abort();
                const head = try self.terminal(a, &txn, data);
                if (command.* == .publish and !std.meta.eql(command.publish.decision.predecessor, head.published))
                    return control.publishedProgress(a, &txn, head, command);
                const current = self.live orelse return error.CheckpointActivationChanged;
                if (!std.meta.eql(head.published, current.predecessor) or
                    !std.meta.eql(cohort.durableDigest(head.roster), head.published.cohort)) return error.CheckpointActivationChanged;
                const previous = try cohort.checked(a, head.roster);
                defer previous.deinit();
                const pending = try control.readStart(a, &txn, self.group, data);
                var plan = try control.prepare(a, &txn, self.group, .{
                    .current = head.published,
                    .previous = previous.value,
                    .catalog_revision = if (pending == null) current.authorized_revision else current.catalog_revision,
                    .commit_index = self.applied + 1,
                    .voters = current.voters,
                    .keys = current.keys,
                }, pending, command);
                if (plan.changes.items.len == 0) {
                    plan.progress.observed = true;
                    return plan.progress;
                }
                if (!writable) return error.MetadataMutationOutcomeUnknown;
                if (plan.publication) |selection| {
                    const sealed = try archive.append(a, &txn, selection);
                    defer sealed.deinit(a);
                    for (sealed.plan.slots) |slot| {
                        if (!std.mem.eql(u8, slot.previous.key, slot.next.key)) try txn.delete(slot.previous.key);
                        try txn.put(slot.next.key, slot.next.value);
                    }
                    var buf: [256]u8 = undefined;
                    try txn.put(try cohort.key(&buf, self.group, data), sealed.roster);
                    try txn.put(try activation_policy.key(&buf, self.group, data), &try selection.published.encode());
                }
                try plan.applyRows(&txn);
                try txn.commit();
                committed = true;
                self.applied += 1;
            }
            return error.MetadataMutationOutcomeUnknown;
        }

        pub fn systemCatalog(self: *Catalog, a: A, context: Context, call: @import("../system_catalog/server_call.zig").Call) anyerror![]u8 {
            if (!context.setting_admin or call != .change_managed_checkpoint) return error.Forbidden;
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const bytes = call.change_managed_checkpoint;
            const input = try control.decode(arena.allocator(), bytes);
            const result = try self.dispatch(arena.allocator(), &input);
            return std.json.Stringify.valueAlloc(a, result.bindObserved(bytes), .{});
        }
    };

    const Published = struct {
        verified: archive.Verified,
        roster: []const u8,

        fn entry(self: *const Published, a: A, index: usize) !files.Entry {
            const next = self.verified.plan.slots[index].next;
            const group = self.verified.archive.anchors.next.scope.range.metadata_group_id;
            return files.validateStored(a, group, next.key, next.value);
        }
    };

    fn publish(
        a: A,
        scratch: A,
        io: std.Io,
        provider: local.common_secret_record.KeyProvider,
        originals: []const Mount.Original,
        roots: []const signing.State,
        pq: []const signing.PqIdentity,
        source: []const u8,
        evidence: *const Evidence,
    ) !Published {
        const decision = evidence.decision;
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        const dir = try tmp.dir.realPathFileAlloc(io, ".", scratch);
        const path = try std.fmt.allocPrintSentinel(scratch, "{s}/metadata", .{dir}, 0);
        const journal_path = try std.fs.path.join(scratch, &.{ dir, "operator" });
        const Managed = local.common_directory_key.Managed;
        const keys: Managed = .{ .io = io, .owner = "metadata/managed-replacement", .provider = provider, .required_wal_cipher = .aes256_gcm };
        const journal_keys: Managed = .{ .io = io, .owner = "operator/managed-replacement", .provider = provider };
        const context: Context = .{ .setting_admin = true };
        const current = &evidence.current;
        const group = current.previous.scope.range.metadata_group_id;
        const controller = try operator.Controller.init(a, current.*);
        const binding = controller.binding();
        const ref = binding.ref;
        const published = applied: {
            var db = try DocStore.open(a, path.ptr, .{ .directory_key = keys });
            defer db.close();
            var catalog: Catalog = .{ .db = &db, .group = group, .applied = current.catalog_revision, .live = current };
            try catalog.seed(scratch, originals, roots, pq);
            const journal = try Journal.open(a, context, journal_path, journal_keys, &controller, .create);
            defer journal.close();
            const reserved = try controller.advance(&catalog, a, context, journal.journal(), .{ .start = source });
            try t.expectEqual(operator.Phase.install, reserved.next.phase);

            // Data owners send their own receipts. The operator can only
            // confirm the bytes it observes on the authenticated read path.
            for ([_]operator.Phase{ .install, .approve }) |phase| {
                if (phase == .approve) {
                    const collected = try controller.advance(&catalog, a, context, journal.journal(), .{ .collect = .{
                        .decision = decision,
                        .converted_manifest = evidence.converted_manifest,
                    } });
                    try t.expectEqual(operator.Phase.approve, collected.next.phase);
                }
                for (current.voters, evidence.recipients, 0..) |voter, recipient, i| {
                    if (phase == .approve and i + 1 == current.voters.len) {
                        const before = catalog.applied;
                        try t.expectError(error.IncompleteCheckpointActivation, client.submit(&catalog, a, context, &.{
                            .publish = .{ .ref = ref, .decision = decision },
                        }));
                        try t.expectEqual(before, catalog.applied);
                    }
                    const input: control.Command = if (phase == .approve)
                        .{ .approve = .{ .ref = ref, .cut = decision.cut, .node = voter.node, .proof = evidence.approvals[i] } }
                    else
                        .{ .install = .{ .ref = ref, .candidate = evidence.installations[i] } };
                    const sent = try client.submit(&catalog, a, context, &input);
                    var turn = try journal.begin(&catalog, a, context, &controller);
                    defer turn.deinit();
                    const checked = try turn.advance(&catalog, .confirm_slot);
                    const slot_ack = checked.confirmed.?.receipt.?;
                    try t.expectEqual(recipient, slot_ack.recipient);
                    try t.expectEqual(sent.command_sha256.?, slot_ack.evidence_sha256);
                }
            }
            const result = try controller.advance(&catalog, a, context, journal.journal(), .publish);
            try t.expectEqual(operator.Phase.verify, result.next.phase);
            try t.expectEqual(catalog.applied, result.confirmed.?.published.?.revision);
            break :applied result;
        };

        // Neither live voters nor their secrets are available to the cold
        // verifier. Pin the independent publication and journal receipts.
        const receipt = published.confirmed.?;
        // Keep protected WAL replay enabled even on this read-only mount.
        var backend = try local.storage_lsm_backend.BackendHandle.open(a, path, .{
            .directory_key = keys,
            .backend = .{ .read_only = true, .create_if_missing = false },
            .wal_enabled = true,
        });
        defer backend.close();
        var reopened = opened: {
            var runtime_store = try backend.backend.runtimeStore(a, .{});
            errdefer runtime_store.deinit();
            break :opened try DocStore.openRuntime(a, runtime_store);
        };
        defer reopened.close();
        var cold: Catalog = .{ .db = &reopened, .group = group, .applied = receipt.published.?.revision };
        const recovered = try Journal.recoverPublication(&cold, a, context, journal_path, journal_keys, binding, published.next.generation);
        try t.expectEqual(receipt.published, recovered.confirmed.?.published);
        try t.expectEqual(receipt.checksum, recovered.confirmed.?.checksum);
        try t.expectEqual(published.next, recovered.next);

        var txn = try reopened.beginReadTxn();
        defer txn.abort();
        try t.expect(try control.readStart(scratch, &txn, group, ref.data_group) == null);
        var head = try cold.terminal(scratch, &txn, ref.data_group);
        try t.expectEqual(receipt.published.?, head.published);
        head.checksum = receipt.checksum.?;
        var wrong = head;
        wrong.checksum.?[0] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, archive.read(a, &txn, wrong));
        var verified = try archive.read(a, &txn, head);
        errdefer verified.deinit(a);
        try verified.requireCurrentFiles(a, &txn);
        try decision.requireRetry(verified.decision);
        try t.expectEqualSlices(u8, originals[0].ticket.cohort_json, verified.previous_roster);
        try t.expectEqualSlices(u8, source, verified.archive.source_manifest);
        try t.expectEqualSlices(u8, evidence.converted_manifest, verified.archive.converted_manifest);
        for (verified.plan.slots, verified.plan.recipients, originals, evidence.installations) |slot, recipient, *original, *installed| {
            const prior = try std.json.Stringify.valueAlloc(scratch, original.ticket.file.entry, .{});
            try t.expectEqualSlices(u8, prior, slot.previous.value);
            try t.expectEqual(installed.recipient(), recipient);
        }
        return .{ .verified = verified, .roster = head.roster };
    }

    fn drive(
        a: A,
        scratch: A,
        io: std.Io,
        node: managed.Node,
        mount: *const managed.Replica.IncomingMount,
        owners: [3]managed.Node,
        authority: checkpoint.Authority,
        input: conversion.Source,
        originals: []const Mount.Original,
        hosts: [4]*Mount,
    ) !Evidence {
        @setEvalBranchQuota(4000);
        const replacement = mount.authorization.replacement;
        const prepared = try replacement.prepare(a);
        const voters = replacement.voters;
        const donor_node = owners[0];
        const donor = &hosts[0].host.replica;
        const incoming = &hosts[3].host.replica;
        const fresh = status(hosts[0]).soft.role == .leader;
        if (!fresh) try hosts[0].host.raft.host.campaignGroup(prepared.cut.group);
        const initial: u64 = if (fresh) 3 else 5;
        try waitApplied(io, &hosts, 1, initial);
        const term = status(hosts[0]).hard.current_term;
        try t.expectError(error.MembershipEntryUnavailable, hosts[0].driver.recoverExit(hosts[0], replacement));
        change(io, hosts, .joint, initial + 1) catch |err| return failed("enter joint configuration", err);
        change(io, hosts, .exit, initial + 2) catch |err| return failed("leave joint configuration", err);
        try t.expect(try hosts[0].advanceMembership(3000) == .exited);
        const completed = try hosts[0].driver.recoverExit(hosts[0], replacement);
        var current = completed.current;
        try t.expectEqual(initial + 1, current.membership.joint_index);
        try t.expectEqual(initial + 2, current.membership.exit_index);
        try t.expectEqual(term, current.membership.exit_term);
        const installations = try scratch.alloc(destinations.Installation, 3);
        const approvals = try scratch.alloc(activation.Approval, 3);
        const recipients = try scratch.alloc(successor.Recipient, 3);
        {
            const path = try std.fs.path.join(scratch, &.{ donor_node.replica_root_dir, "converted.afe" });
            var capture = try conversion.capture(a, donor, current, status(hosts[0]), donor.membership_slot.?.owner);
            defer capture.deinit();
            var converted = try capture.convert(a, io, authority, input, path, .{});
            defer converted.deinit(a, io);
            const converted_seal = try successor.Seal.open(a, authority, converted.selection.cut, converted.sealed_manifest);
            const requests = try scratch.alloc(managed.Replica.SuccessorInstall, 3);
            const targets = [_]*Mount{ hosts[0], hosts[1], hosts[3] };
            const nodes = [_]managed.Node{ owners[0], owners[1], node };
            const birth_pin = if (mount.ticket.authority.pending.definition.policy.initial_wrapping_keys) |pins|
                try policy.managedReplicaWrappingDigest(pins.file, pins.field)
            else
                null;
            for (nodes, requests, 0..) |owner, *request, i| {
                var prior = originals[i].ticket;
                prior.replacement_pending = true;
                const owner_cfg: reservation_mod.Local = .{
                    .node = owner,
                    .reporter = voters[i].reporter,
                    .operator_secret = mount.operator_secret,
                    .field_keyring_path = mount.field_keyring_path,
                    .predecessor = if (i == 2) null else &prior,
                    .wrapping = &.{ birth_pin, birth_pin, birth_pin },
                    .wrapping_refs = &.{ null, null, null },
                };
                const reserved = try reservation_mod.reserve(a, io, owner_cfg, mount.authority, replacement, mount.ticket.authority);
                try t.expectEqual(targets[i].host.replica.membership_slot.?.owner, reserved.owner);
                if (i == 2) {
                    try t.expectEqual(mount.ticket.entry.plan, reserved.ticket.entry.plan);
                    var borrowed = owner_cfg;
                    borrowed.predecessor = &prior;
                    try t.expectError(error.PlacementIdentityMismatch, reservation_mod.reserve(a, io, borrowed, mount.authority, replacement, mount.ticket.authority));
                } else {
                    try t.expectError(error.PlacementIdentityMismatch, reserved.mount());
                    try t.expect(!std.meta.eql(prior.file.entry.plan.expected.file_id, reserved.ticket.entry.plan.expected.file_id));
                    if (i == 0 and birth_pin != null) {
                        var changed = owner_cfg;
                        changed.wrapping = &.{ try policy.managedReplicaWrappingDigest("k2", "field2"), birth_pin, birth_pin };
                        changed.wrapping_refs = &.{ try files.RotationWrappingKeyRefs.init("k2", "field2"), null, null };
                        try t.expectError(error.CheckpointActivationChanged, reservation_mod.reserve(a, io, changed, mount.authority, replacement, mount.ticket.authority));
                    }
                    prior.replacement_pending = false;
                    try t.expectError(error.CheckpointActivationChanged, reservation_mod.reserve(a, io, owner_cfg, mount.authority, replacement, mount.ticket.authority));
                }
                request.* = try reserved.install(a, current, input.sealed_manifest, converted_seal);
                if (i == 0) {
                    var other = current;
                    other.authorized_revision += 1;
                    try t.expectError(error.CheckpointActivationChanged, reserved.install(a, other, input.sealed_manifest, converted_seal));
                    try t.expectError(error.CheckpointActivationChanged, reserved.install(a, current, "unrelated manifest", converted_seal));
                }
            }
            try t.expectError(error.PlacementIdentityMismatch, incoming.installSuccessor(a, io, node, status(hosts[3]), &requests[0], &converted));
            try t.expectError(error.MembershipEntryUnavailable, incoming.installSuccessor(a, io, node, status(hosts[3]), &requests[2], null));
            for (targets, nodes, requests, installations, recipients) |host, owner, *install, *installed, *recipient| {
                installed.* = try host.host.replica.installSuccessor(a, io, owner, status(host), install, &converted);
                recipient.* = installed.recipient();
            }
            current.target = try successor.Target.init(converted_seal, voters, recipients);
            for (requests) |*install| install.current = current;
            const prior = try completed.ballot(a, current.target.?);
            // Suspend the old leader after installation. Both remaining
            // voters observe leadership loss, then elect and commit without
            // it. Resume the old leader before asking any voter to sign.
            try pauseLeader(io, targets[0], targets[1..]);
            try hosts[1].host.raft.host.campaignGroup(prepared.cut.group);
            try waitApplied(io, targets[1..], 2, current.membership.exit_index + 1);
            try waitApplied(io, &hosts, 2, current.membership.exit_index + 1);
            try t.expectError(error.CheckpointActivationChanged, incoming.approveSuccessor(a, io, node, status(hosts[3]), &requests[2], prior, recipients));
            try t.expectError(error.NotLeader, hosts[0].driver.recoverExit(hosts[0], replacement));
            const resumed = try hosts[1].driver.recoverExit(hosts[1], replacement);
            try t.expectEqualDeep(completed.current.membership, resumed.current.membership);
            try t.expectEqual(term + 1, resumed.term);
            const ballot = try resumed.ballot(a, current.target.?);
            recipients[0].wrapping_sha256[0] ^= 1;
            try t.expectError(error.CheckpointActivationChanged, incoming.approveSuccessor(a, io, node, status(hosts[3]), &requests[2], ballot, recipients));
            recipients[0].wrapping_sha256[0] ^= 1;
            for (targets, nodes, requests, approvals) |host, owner, *install, *approval| {
                approval.* = host.host.replica.approveSuccessor(a, io, owner, status(host), install, ballot, recipients) catch |err| return failed("approve installed successor", err);
            }
            try t.expect(try node.readCohortSelection(a, io, mount.ticket.entry.plan) == null);
            return .{
                .current = current,
                .installations = installations,
                .approvals = approvals,
                .recipients = recipients,
                .decision = ballot,
                .converted_manifest = try scratch.dupe(u8, converted.sealed_manifest),
            };
        }
    }

    /// Reuse the committed successor row and real metadata transition rules.
    /// The catalog drops one cutover response after the durable write.
    const RotationCatalog = struct {
        const Call = @import("../system_catalog/server_call.zig").Call;
        db: *DocStore,
        io: std.Io,
        root: []const u8,
        ticket: files.Ticket,
        placement: files.Placement,
        public: *const signing.PqPublicKey,
        lost: bool = false,

        fn update(self: *RotationCatalog, a: A, command: files.Command) !void {
            const enrollment = try std.json.Stringify.valueAlloc(a, self.placement.identity, .{});
            defer a.free(enrollment);
            var txn = try self.db.beginWriteTxn();
            errdefer txn.abort();
            try files.apply(a, &txn, command, self.placement, enrollment);
            const next = (try files.read(a, &txn, self.ticket.entry.plan)) orelse return error.StoreRootEnrollmentChanged;
            defer next.deinit();
            try next.value.verifyHybridRotationProofs(a, self.public);
            try txn.commit();
            self.ticket.entry = next.value;
        }

        fn call(ptr: *anyopaque, a: A, context: Context, input: Call) anyerror![]u8 {
            const self: *RotationCatalog = @ptrCast(@alignCast(ptr));
            return managed.authenticatedManagedRead(a, self.io, self.root, self, context, input);
        }

        pub fn systemCatalog(self: *RotationCatalog, a: A, context: Context, input: Call) ![]u8 {
            try context.ensureActive();
            switch (input) {
                .managed_file_provision_ticket => |request| {
                    try request.verify(.provision);
                    try request.verifyPq(.provision, self.public);
                    if (!self.placement.identity.matchesClaim(request.identity) or
                        request.range_group != self.placement.group.group_id or
                        request.metadata_group != self.placement.group.metadata_group_id or
                        request.reporter != self.placement.reporter_incarnation or
                        request.rotation_sequence != 1) return error.StoreRootEnrollmentChanged;
                    return std.json.Stringify.valueAlloc(a, self.ticket, .{});
                },
                .managed_table_file => |command| {
                    if (command != .commit_rotation and command != .confirm_rotation_selection)
                        return error.Forbidden;
                    try self.update(a, command);
                    if (command == .commit_rotation and !self.lost) {
                        self.lost = true;
                        return error.MetadataMutationOutcomeUnknown;
                    }
                    return a.dupe(u8, "{}");
                },
                else => return error.Forbidden,
            }
        }
    };

    fn rotatePublished(
        a: A,
        scratch: A,
        io: std.Io,
        node: managed.Node,
        original: *const managed.Replica.SuccessorPublication,
        placement: files.Placement,
        provider: local.common_secret_record.KeyProvider,
    ) !void {
        @setEvalBranchQuota(4000);
        var tmp = t.tmpDir(.{});
        defer tmp.cleanup();
        const dir = try tmp.dir.realPathFileAlloc(io, ".", scratch);
        const path = try std.fmt.allocPrintSentinel(scratch, "{s}/metadata", .{dir}, 0);
        const keys: local.common_directory_key.Managed = .{ .io = io, .owner = "metadata/rotated-successor", .provider = provider };
        var db = try DocStore.open(a, path.ptr, .{ .directory_key = keys });
        defer db.close();
        const plan = original.ticket.file.entry.plan;
        const i: usize = @intCast(plan.replica_id - 1);
        const slot = original.files.slots[i].next;
        {
            var txn = try db.beginWriteTxn();
            errdefer txn.abort();
            try txn.put(slot.key, slot.value);
            try txn.commit();
        }
        var history = [_]@import("storage/managed_decoder_lineage.zig").Archive{original.history[0]};
        const archived = &history[0];
        archived.files = null;
        var published = original.*;
        published.history = &history;
        var server: RotationCatalog = .{
            .db = &db,
            .io = io,
            .root = node.replica_root_dir,
            .ticket = original.ticket.file,
            .placement = placement,
            .public = &archived.anchors.next_keys[i],
        };
        server.ticket.rotation_pq_key_id = archived.anchors.next.replicas[i].activation_key_id;
        const catalog: managed.ManagedFileCatalog = .{ .ptr = &server, .call = RotationCatalog.call };
        const request = original.request;
        const secret = original.operator_secret;
        const fields = original.field_keyring_path;
        const grant = original.grant_secret;
        const prior = (try node.readCohortSelection(a, io, plan)).?;
        try t.expectError(error.IncompleteCheckpointActivation, managed.Replica.openBootstrapTicket(a, io, node, published.ticket, request));
        try t.expectError(error.IncompleteCheckpointActivation, managed.Replica.openSelectedBootstrap(a, io, node, published.ticket, request, secret, fields, grant, prior));
        try t.expectError(error.IncompleteCheckpointActivation, managed.Replica.resumeFencedRotation(a, io, node, published.ticket, request, secret, fields, grant, catalog, .{}));
        const selected = fenced: {
            var active = try managed.Replica.openPublishedSuccessor(a, io, node, original);
            defer active.deinit();
            const hard = active.wal.store.hard_state;
            try t.expect(hard.commit_index > prior.cut.index);
            // The sweep re-attests the selected file after the first heartbeat.
            // The mounted lineage still holds the publication's older receipt.
            const first = &original.ticket.file.entry.installed.?;
            const renewed = try active.row_owner.?.selectedAcknowledgment(a, node, server.ticket, secret);
            try t.expectEqual(first.file, renewed.file);
            try t.expect(first.root.reporter_incarnation != renewed.root.reporter_incarnation);
            try renewed.verifyEnrollment(server.public);
            const capture_request: files.LocalRotationRequest = .{
                .store_id = node.store_id,
                .sequence = 1,
                .file_key_id = "k2",
                .field_key_id = "field2",
            };
            // The restarted voter must re-attest the installation before its
            // new reporter can authorize the first local checkpoint capture.
            try t.expectError(error.ReadUnavailable, server.ticket.entry.localCaptureIntent(a, capture_request, server.ticket.reporter));
            try server.update(a, .{ .acknowledge = .{ .plan = plan, .installed = renewed } });
            try t.expectError(error.ReadUnavailable, server.ticket.entry.localCaptureIntent(a, capture_request, first.root.reporter_incarnation));
            const intent = try server.ticket.entry.localCaptureIntent(a, capture_request, renewed.root.reporter_incarnation);
            try t.expectEqual(renewed.rotationPredecessorDigest(), intent.predecessor_sha256);
            const rotation = capture: {
                var resolved = try node.snapshot_registry.resolve(a, io, .{ .bytes = plan.primary_policy }, plan.group);
                defer resolved.deinit(a);
                var pinned = try active.pinCohortCheckpoint(.{
                    .index = hard.commit_index,
                    .term = try active.wal.store.storage().term(hard.commit_index),
                });
                defer pinned.deinit();
                break :capture try managed.Replica.captureLocalRotation(a, io, node, plan, intent, &pinned, .{
                    .scope = resolved.scope,
                    .keyring_path = resolved.keyring_path,
                }, secret);
            };
            var stale = rotation;
            stale.predecessor_sha256 = first.rotationPredecessorDigest();
            try t.expectError(error.StoreRootEnrollmentChanged, server.update(a, .{ .authorize_rotation = .{ .plan = plan, .rotation = stale } }));
            try server.update(a, .{ .authorize_rotation = .{ .plan = plan, .rotation = rotation } });
            published.ticket.file = server.ticket;
            const candidate = (try active.publishCapturedRotation(a, io, node, secret, fields, &published.ticket, request, hard, catalog, .{})) orelse
                return error.InvalidManagedApplyIdentity;
            var altered = published.ticket;
            altered.file.entry.installed.?.mldsa87 = first.mldsa87;
            try t.expectError(error.Forbidden, managed.Replica.verifyPublishedRotationWithLineage(a, io, node, altered, request, active.voterIds().?, secret, fields, grant, hard, &active.decoder_history.?));
            altered.file.entry.installed = renewed;
            altered.file.entry.installed.?.root.root_generation += 1;
            try t.expectError(error.StoreRootEnrollmentChanged, managed.Replica.verifyPublishedRotationWithLineage(a, io, node, altered, request, active.voterIds().?, secret, fields, grant, hard, &active.decoder_history.?));
            const verified = try managed.Replica.verifyPublishedRotationWithLineage(a, io, node, published.ticket, request, active.voterIds().?, secret, fields, grant, hard, &active.decoder_history.?);
            try t.expectEqualDeep(candidate, verified.?);
            try t.expectEqual(rotation.wrapping_sha256, candidate.rotation.?.wrapping_sha256);
            try t.expectError(error.InvalidManagedApplyIdentity, managed.Replica.openCheckpointBootstrapWithLineage(a, io, node, published.ticket, request, secret, fields, grant, candidate, hard, &active.decoder_history.?));
            try node.fenceCohortRotation(a, io, plan, candidate, hard);
            break :fenced candidate;
        };
        // A missing terminal installation cannot authorize even an otherwise
        // exact candidate. After a lost reply only the committed one may win.
        try t.expectError(error.IncompleteCheckpointActivation, managed.Replica.resumeFencedRotationWithHistory(a, io, node, published.ticket, request, secret, fields, grant, catalog, .{}, published.history));
        archived.files = original.files.*;
        try t.expectError(error.MetadataMutationOutcomeUnknown, managed.Replica.resumeFencedRotationWithHistory(a, io, node, published.ticket, request, secret, fields, grant, catalog, .{}, published.history));
        try t.expect(server.lost and server.ticket.entry.hasRotationCutover() and !server.ticket.entry.hasRotationSelection());
        try t.expectError(error.ReadUnavailable, node.readCohortSelection(a, io, plan));
        published.ticket.file = server.ticket;
        try managed.Replica.resumeFencedRotationWithHistory(a, io, node, published.ticket, request, secret, fields, grant, catalog, .{}, published.history);
        try t.expect(server.ticket.entry.hasRotationSelection());
        published.ticket.file = server.ticket;
        try t.expectEqualDeep(selected, (try node.readCohortSelection(a, io, plan)).?);
        try t.expectError(error.InvalidManagedApplyIdentity, managed.Replica.openPublishedSuccessor(a, io, node, original));
        published.ticket.file.entry.rotation.?.request.wrapping_sha256[0] ^= 1;
        try t.expectError(error.Forbidden, managed.Replica.openPublishedSuccessor(a, io, node, &published));
        published.ticket.file = server.ticket;
        {
            // Losing the selector after cutover must not promote the original
            // converted generation or reconstruct one from the old WAL.
            var layout = try @import("../raft/storage/mod.zig").ReplicaPathLayout.initForLocalNode(a, node.replica_root_dir, plan.group.group_id, node.node_id);
            defer layout.deinit(a);
            const root = try std.Io.Dir.cwd().openDir(io, layout.root_dir, .{ .follow_symlinks = false });
            defer root.close(io);
            try root.rename("cohort-selection.afse", root, "saved-selector", io);
            try t.expectError(error.InvalidManagedApplyIdentity, managed.Replica.openPublishedSuccessor(a, io, node, &published));
            try t.expect(try node.readCohortSelection(a, io, plan) == null);
            try root.rename("saved-selector", root, "cohort-selection.afse", io);
        }
        const lineage = cold: {
            var active = try managed.Replica.openPublishedSuccessor(a, io, node, &published);
            defer active.deinit();
            try t.expectEqual(selected.cut.index, active.wal.store.compactedIndex());
            try t.expectEqual(prior.cut, active.decoder_history.?.converted.cut);
            try t.expectEqual(original.floor.observed.?, active.decoder_history.?.published);
            break :cold active.decoder_history.?;
        };
        try t.expectError(error.IncompleteCheckpointActivation, managed.Replica.openCheckpointBootstrap(a, io, node, published.ticket, request, secret, fields, grant, selected, null));
        published.ticket.handoff.?.checksum[0] ^= 1;
        try t.expectError(error.CheckpointActivationChanged, managed.Replica.openCheckpointBootstrapWithLineage(a, io, node, published.ticket, request, secret, fields, grant, selected, null, &lineage));
        published.ticket.handoff.?.checksum[0] ^= 1;
        {
            var active = try managed.Replica.openCheckpointBootstrapWithLineage(a, io, node, published.ticket, request, secret, fields, grant, selected, null, &lineage);
            defer active.deinit();
            try t.expectEqual(lineage.installation.?.receipt, active.decoder_history.?.installation.?.receipt);
        }
        // A pending replacement suspends ordinary serving. A handoff
        // without the matching operation cannot authorize that transition.
        published.ticket.replacement_pending = true;
        try t.expectError(error.ReadUnavailable, managed.Replica.openPublishedSuccessor(a, io, node, &published));
        try t.expectError(error.CheckpointActivationChanged, managed.Replica.openSelectedBootstrapWithHistory(a, io, node, published.ticket, request, secret, fields, grant, selected, published.history));
        published.ticket.replacement_pending = false;
        var predecessor = try managed.Replica.openSelectedBootstrapWithHistory(a, io, node, published.ticket, request, secret, fields, grant, selected, published.history);
        defer predecessor.deinit();
        try t.expectEqual(lineage.published, predecessor.decoder_history.?.published);
    }

    fn exercise(
        a: A,
        io: std.Io,
        node: managed.Node,
        mount: *const managed.Replica.IncomingMount,
        owners: [3]managed.Node,
        originals: []const Mount.Original,
        input: conversion.Source,
        roots: []const signing.State,
        pq: []const signing.PqIdentity,
        evidence: Evidence,
        provider: local.common_secret_record.KeyProvider,
    ) !activation_policy.Activation {
        @setEvalBranchQuota(4000);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const scratch = arena.allocator();
        const current = evidence.current;
        const prepared = try current.replacement().prepare(a);
        const scope = current.successor.scope;
        const members = current.successor.replicas;
        const voters = current.voters;
        const slots = [_]usize{ 0, 1, 3 };
        const original = &originals[0];
        const donor_node = owners[0];
        const donor_selection = try donor_node.readCohortSelection(a, io, original.ticket.file.entry.plan);
        const decision = evidence.decision;
        var result = publish(a, scratch, io, provider, originals, roots, pq, input.sealed_manifest, &evidence) catch |err|
            return failed("publish and recover authenticated checkpoint archive", err);
        defer result.verified.deinit(a);
        const committed = result.verified.archive.anchors.published;
        var ticket = mount.ticket;
        ticket.entry = try result.entry(a, 2);
        var signed = try (files.TicketRequest{
            .identity = ticket.entry.plan.identity,
            .metadata_group = scope.range.metadata_group_id,
            .range_group = scope.range.group_id,
            .reporter = ticket.reporter,
        }).sign(roots[slots[2]], .bootstrap);
        try signed.countersign(.bootstrap, &pq[slots[2]]);
        var publication: managed.Replica.SuccessorPublication = .{
            .floor = mount.authority,
            .history = &.{result.verified.archive},
            .files = &result.verified.plan,
            .ticket = .{ .file = ticket, .cohort_json = result.roster, .handoff = .{ .published = committed, .checksum = result.verified.checksum } },
            .request = signed,
            .operator_secret = mount.operator_secret,
            .field_keyring_path = mount.field_keyring_path,
            .grant_secret = "22222222222222222222222222222222",
        };
        try t.expectError(error.CheckpointActivationChanged, managed.Replica.openPublishedSuccessor(a, io, node, &publication));
        publication.floor.observed = committed;
        var tampered = result.verified.plan;
        const recipients = try scratch.dupe(successor.Recipient, tampered.recipients);
        recipients[0].file_id[0] ^= 1;
        tampered.recipients = recipients;
        var altered = publication;
        altered.files = &tampered;
        try t.expectError(error.CheckpointActivationChanged, managed.Replica.openPublishedSuccessor(a, io, node, &altered));
        // Simulate an interruption after moving the generation but before
        // selector publication. Reopen without either donor transfer file.
        publication.operator_secret = "33333333333333333333333333333333";
        try t.expectError(error.Forbidden, managed.Replica.openPublishedSuccessor(a, io, node, &publication));
        try t.expect(try node.readCohortSelection(a, io, ticket.entry.plan) == null);
        publication.operator_secret = mount.operator_secret;
        for (0..2) |_| {
            var active = try managed.Replica.openPublishedSuccessor(a, io, node, &publication);
            defer active.deinit();
            try t.expect(active.membership_slot == null);
            try t.expectEqualSlices(u64, &.{ 1, 2, 4 }, active.voterIds().?);
            try t.expectEqualSlices(u64, &.{ 1, 2, 4 }, active.wal.store.conf_state.voters);
            try t.expectEqual(current.membership.exit_index, active.wal.store.compactedIndex());
            try t.expectEqual(current.membership.exit_index + 1, active.wal.durableCompletedAppliedIndex());
            try t.expectEqual(current.membership.exit_term + 1, active.wal.store.hard_state.current_term);
            try t.expectEqual(prepared.cut.index, (try active.row_owner.?.appliedReceipt()).?.index);
            try t.expectEqual(committed, active.decoder_history.?.published);
            try t.expectEqual(decision.target.converted.cut, (try node.readCohortSelection(a, io, ticket.entry.plan)).?.cut);
        }

        if (donor_selection != null) {
            // Restart under a new process identity before renewing the receipt.
            var restarted = publication;
            var placement = evidence.installations[2].placement;
            placement.reporter_incarnation += 1;
            restarted.ticket.file.reporter = placement.reporter_incarnation;
            restarted.request.reporter = placement.reporter_incarnation;
            restarted.request = try restarted.request.sign(roots[slots[2]], .bootstrap);
            try restarted.request.countersign(.bootstrap, &pq[slots[2]]);
            try rotatePublished(a, scratch, io, node, &restarted, placement, provider);
        }

        // The second survivor led the final ballot. It must be able to
        // activate its own distinct pair after losing the in-memory term.
        publication.ticket.file.entry = try result.entry(a, 1);
        publication.ticket.file.installation_pq_key_id = members[1].activation_key_id;
        publication.ticket.file.reporter = voters[1].reporter;
        publication.request = try (files.TicketRequest{
            .identity = members[1].identity,
            .metadata_group = scope.range.metadata_group_id,
            .range_group = scope.range.group_id,
            .reporter = voters[1].reporter,
        }).sign(roots[1], .bootstrap);
        try publication.request.countersign(.bootstrap, &pq[1]);
        for (0..2) |_| {
            var active = try managed.Replica.openPublishedSuccessor(a, io, owners[1], &publication);
            defer active.deinit();
            try t.expectEqual(committed, active.decoder_history.?.published);
            try t.expectEqual(current.membership.exit_index + 1, active.wal.durableCompletedAppliedIndex());
            try t.expectEqualSlices(u64, &.{ 1, 2, 4 }, active.wal.store.conf_state.voters);
        }

        // The surviving voter must prove its own exit from the original
        // WAL, including when that WAL belongs to a selected checkpoint.
        publication.ticket.file.entry = try result.entry(a, 0);
        publication.ticket.file.installation_pq_key_id = members[0].activation_key_id;
        publication.ticket.file.reporter = voters[0].reporter;
        publication.request = try (files.TicketRequest{
            .identity = members[0].identity,
            .metadata_group = scope.range.metadata_group_id,
            .range_group = scope.range.group_id,
            .reporter = voters[0].reporter,
        }).sign(roots[0], .bootstrap);
        try publication.request.countersign(.bootstrap, &pq[0]);
        var layout = try @import("../raft/storage/mod.zig").ReplicaPathLayout.initForLocalNode(a, donor_node.replica_root_dir, scope.range.group_id, donor_node.node_id);
        defer layout.deinit(a);
        const dir = try std.Io.Dir.cwd().openDir(io, layout.root_dir, .{ .follow_symlinks = false });
        defer dir.close(io);
        const max_selector = @import("cohort_selection.zig").max_bytes;
        const previous_path = try std.fmt.allocPrint(scratch, "cohort-previous-{x}.afse", .{&current.predecessor.cohort});
        const previous_bytes = if (donor_selection) |selected| retained: {
            try t.expectEqual(prepared.cut, selected.cut);
            const bytes = try dir.readFileAlloc(io, "cohort-selection.afse", scratch, .limited(max_selector));
            // Fail after promotion. The old selector must still authorize
            // exactly the old generation until the retry verifies the new one.
            publication.operator_secret = "33333333333333333333333333333333";
            try t.expectError(error.Forbidden, managed.Replica.openPublishedSuccessor(a, io, donor_node, &publication));
            publication.operator_secret = mount.operator_secret;
            try t.expectEqual(selected, (try donor_node.readCohortSelection(a, io, original.ticket.file.entry.plan)).?);
            try t.expectEqualSlices(u8, bytes, try dir.readFileAlloc(io, "cohort-selection.afse", scratch, .limited(max_selector)));
            try t.expectError(error.FileNotFound, dir.statFile(io, previous_path, .{}));
            break :retained bytes;
        } else null;
        for (0..2) |_| {
            var surviving = try managed.Replica.openPublishedSuccessor(a, io, donor_node, &publication);
            defer surviving.deinit();
            try t.expectEqual(committed, surviving.decoder_history.?.published);
            try t.expectEqual(current.membership.exit_index + 1, surviving.wal.durableCompletedAppliedIndex());
            try t.expectEqual(decision.target.converted.cut, (try donor_node.readCohortSelection(a, io, publication.ticket.file.entry.plan)).?.cut);
            if (previous_bytes) |bytes| {
                try t.expectEqualSlices(u8, bytes, try dir.readFileAlloc(io, previous_path, scratch, .limited(max_selector)));
                try t.expectError(error.CorruptInput, donor_node.readCohortSelection(a, io, original.ticket.file.entry.plan));
            } else try t.expectError(error.FileNotFound, dir.statFile(io, previous_path, .{}));
        }
        return committed;
    }
} else struct {};
