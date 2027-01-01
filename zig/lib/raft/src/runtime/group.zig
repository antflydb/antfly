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

const std = @import("std");
const core = @import("../core/mod.zig");

pub const GroupConfig = struct {
    group_id: core.types.GroupId,
    local_node_id: core.types.NodeId,
    raft_config: core.Config,
    storage: core.Storage,
};

/// Stable identity of one locally hosted replica. Desired membership is
/// deliberately absent: voter, learner, and transport topology evolve while
/// this identity remains installed.
pub const ReplicaIdentity = struct {
    group_id: core.types.GroupId,
    local_node_id: core.types.NodeId,
};

/// Restart-scoped Raft behavior captured when a live group is admitted.
/// Bootstrap position, membership, and diagnostic hooks are intentionally not
/// part of this value: they are either durable observed state or independently
/// mutable control-plane state.
pub const ReplicaRuntimePolicy = struct {
    election_tick: u32,
    heartbeat_tick: u32,
    random_seed: ?u64,
    max_size_per_msg: usize,
    max_committed_size_per_ready: usize,
    max_inflight_msgs: u32,
    max_inflight_bytes: usize,
    max_uncommitted_entries_size: usize,
    async_storage_writes: bool,
    check_quorum: bool,
    pre_vote: bool,
    step_down_on_removal: bool,
    disable_proposal_forwarding: bool,
    disable_conf_change_validation: bool,
    read_only_option: core.types.ReadOnlyOption,

    pub fn fromConfig(cfg: core.Config) ReplicaRuntimePolicy {
        const normalized = cfg.withNormalizedDefaults();
        return .{
            .election_tick = normalized.election_tick,
            .heartbeat_tick = normalized.heartbeat_tick,
            .random_seed = normalized.random_seed,
            .max_size_per_msg = normalized.max_size_per_msg,
            .max_committed_size_per_ready = normalized.max_committed_size_per_ready,
            .max_inflight_msgs = normalized.max_inflight_msgs,
            .max_inflight_bytes = normalized.max_inflight_bytes,
            .max_uncommitted_entries_size = normalized.max_uncommitted_entries_size,
            .async_storage_writes = normalized.async_storage_writes,
            .check_quorum = normalized.check_quorum,
            .pre_vote = normalized.pre_vote,
            .step_down_on_removal = normalized.step_down_on_removal,
            .disable_proposal_forwarding = normalized.disable_proposal_forwarding,
            .disable_conf_change_validation = normalized.disable_conf_change_validation,
            .read_only_option = normalized.read_only_option,
        };
    }

    pub fn firstConflict(
        self: ReplicaRuntimePolicy,
        desired: ReplicaRuntimePolicy,
    ) ?ReplicaRuntimePolicyField {
        inline for (comptime std.meta.fieldNames(ReplicaRuntimePolicy)) |reflected_name| {
            if (!std.meta.eql(@field(self, reflected_name), @field(desired, reflected_name)))
                return @field(ReplicaRuntimePolicyField, reflected_name);
        }
        return null;
    }

    pub fn fingerprint(self: ReplicaRuntimePolicy) u64 {
        var hasher = std.hash.Wyhash.init(0x726166745f706f6c);
        inline for (comptime std.meta.fieldNames(ReplicaRuntimePolicy)) |reflected_name| {
            std.hash.autoHash(&hasher, @field(self, reflected_name));
        }
        return hasher.final();
    }
};

pub const ReplicaRuntimePolicyField = std.meta.FieldEnum(ReplicaRuntimePolicy);

pub const ReplicaAdmissionConflict = union(enum) {
    local_node_id: struct {
        installed: core.types.NodeId,
        desired: core.types.NodeId,
    },
    runtime_policy: struct {
        field: ReplicaRuntimePolicyField,
        installed_fingerprint: u64,
        desired_fingerprint: u64,
    },

    pub fn fieldName(self: ReplicaAdmissionConflict) []const u8 {
        return switch (self) {
            .local_node_id => "local_node_id",
            .runtime_policy => |conflict| @tagName(conflict.field),
        };
    }
};

pub const Group = struct {
    const max_tracked_proposal_receipts: usize = 4096;

    const ProposalReceiptKey = struct {
        term: core.types.Term,
        index: core.types.Index,
    };

    const ProposalReceiptProof = struct {
        observed_term: ?core.types.Term = null,
        waiters: usize = 0,
    };

    alloc: std.mem.Allocator,
    cfg: GroupConfig,
    raw_node: core.RawNode,
    // An embedding with a transport capability handshake can admit one
    // leader and one exact configuration beyond the single-node default.
    snapshot_grant: ?struct {
        term: core.types.Term,
        conf: core.types.ConfState,
        retain_after: ?core.types.Index,
    } = null,
    // Submitted asynchronous publication cannot be revoked by a new grant.
    pending_compact_index: core.types.Index = 0,

    tracked_proposal_receipts: std.AutoHashMapUnmanaged(ProposalReceiptKey, ProposalReceiptProof) = .empty,

    pub fn snapshotTransferAdmitted(self: *const Group) bool {
        const grant = self.snapshot_grant orelse return false;
        const current = self.status();
        return current.soft.role == .leader and current.soft.leader_id == current.id and
            current.hard.current_term == grant.term and grant.conf.eql(current.conf_state);
    }

    fn peerProgress(self: *const Group, node: core.types.NodeId) ?core.types.Progress {
        const raft = &self.raw_node.raft;
        if (raft.peers.len != raft.progress.len) return null;
        const index = std.mem.indexOfScalar(core.types.NodeId, raft.peers, node) orelse return null;
        return raft.progress[index];
    }

    /// Prefer the most up-to-date live voter, with a stable tie break.
    /// Preserve an in-flight transfer and let Raft drive its catch-up or
    /// timeout. Repeated reconciliation must not reset the election timer.
    pub fn preferredTransferTarget(self: *const Group) ?core.types.NodeId {
        const state = self.status();
        const conf = state.conf_state;
        if (state.soft.role != .leader or state.soft.leader_id != state.id or self.raw_node.raft.lead_transferee != null or
            conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners_next.len != 0) return null;
        var best: ?core.types.NodeId = null;
        var matched: core.types.Index = 0;
        for (conf.voters) |voter| {
            if (voter == state.id) continue;
            const peer = self.peerProgress(voter) orelse continue;
            if (!peer.recent_active or peer.pending_snapshot_attempt != null) continue;
            if (best == null or peer.match_index > matched or (peer.match_index == matched and voter < best.?)) {
                best = voter;
                matched = peer.match_index;
            }
        }
        return best;
    }

    /// A checkpoint built for the replaying learner cannot be reissued
    /// under the promotion roster. Preserve the suffix from its last Raft
    /// acknowledgment even if a newer local checkpoint is ready. Neither
    /// delivery confirmation nor an optimistic next_index proves application.
    pub fn learnerCompactionLimit(self: *const Group) ?core.types.Index {
        const raft = &self.raw_node.raft;
        const learners = raft.conf_state.learners;
        if (learners.len != 1 or !self.snapshotTransferAdmitted()) return null;
        const floor = raft.log.firstIndex() - 1;
        const peer = self.peerProgress(learners[0]) orelse return floor;
        const acknowledged = @max(floor, peer.match_index);
        const retained = self.snapshot_grant.?.retain_after orelse return acknowledged;
        return @min(acknowledged, retained);
    }

    /// Check under the same owner lock as the promotion append. The
    /// catalog's replay watermark can predate the latest applied prefix.
    pub fn learnerReadyForPromotion(self: *const Group, node: core.types.NodeId, through: core.types.Index) bool {
        const state = self.status();
        if (through == 0 or state.applied_index != through or state.soft.role != .leader or state.soft.leader_id != state.id or
            state.conf_state.learners.len != 1 or state.conf_state.learners[0] != node) return false;
        const peer = self.peerProgress(node) orelse return false;
        return peer.recent_active and peer.pending_snapshot_attempt == null and peer.match_index >= through;
    }

    pub fn admitSnapshotTransfer(self: *Group, term: u64, conf: core.types.ConfState) !void {
        try self.grantSnapshotTransfer(term, conf, null);
    }

    /// Keep every entry after a verified voter cut until this learner is
    /// promoted or removed. The transfer image may cover a later applied
    /// index. A replacement leader or reopened group must revalidate the cut.
    pub fn admitLearnerSnapshotTransfer(self: *Group, term: core.types.Term, conf: core.types.ConfState, retain_after: core.types.Index) !void {
        try self.grantSnapshotTransfer(term, conf, retain_after);
    }

    fn grantSnapshotTransfer(self: *Group, term: core.types.Term, conf: core.types.ConfState, retain_after: ?core.types.Index) !void {
        const current = self.status();
        if (current.soft.role != .leader or current.soft.leader_id != current.id or
            current.hard.current_term != term or !conf.eql(current.conf_state)) return error.NotLeader;
        if (retain_after) |cut| {
            if (conf.learners.len != 1 or conf.auto_leave or conf.voters_outgoing.len != 0 or conf.learners_next.len != 0 or
                cut == 0 or cut > current.applied_index or cut < self.raw_node.raft.log.firstIndex() - 1 or
                cut < self.pending_compact_index) return error.InvalidSnapshotRetention;
        }
        if (self.snapshotTransferAdmitted()) {
            const previous = self.snapshot_grant.?.retain_after;
            if (previous == retain_after) return;
            if (previous) |cut| {
                if (retain_after == null or retain_after.? > cut) return error.SnapshotRetentionConflict;
            }
        }
        const owned = try conf.clone(self.alloc);
        self.clearSnapshotGrant();
        self.snapshot_grant = .{ .term = term, .conf = owned, .retain_after = retain_after };
    }

    fn clearSnapshotGrant(self: *Group) void {
        if (self.snapshot_grant) |*grant| grant.conf.deinit(self.alloc);
        self.snapshot_grant = null;
    }

    pub fn validateConfig(cfg: GroupConfig) !void {
        if (cfg.group_id == 0) return error.InvalidGroupId;
        if (cfg.local_node_id == 0) return error.InvalidLocalNodeId;
        if (cfg.raft_config.group_id != cfg.group_id) return error.GroupIdMismatch;
        if (cfg.raft_config.id != cfg.local_node_id) return error.LocalNodeIdMismatch;
        try cfg.raft_config.validate();
    }

    pub fn init(alloc: std.mem.Allocator, cfg: GroupConfig) !Group {
        try validateConfig(cfg);

        var owned_cfg = cfg;
        owned_cfg.raft_config = cfg.raft_config.withNormalizedDefaults();
        const owned_peers = try alloc.dupe(core.types.NodeId, owned_cfg.raft_config.peers);
        errdefer alloc.free(owned_peers);
        owned_cfg.raft_config.peers = owned_peers;

        var raw_node = try core.RawNode.init(alloc, owned_cfg.raft_config, cfg.storage);
        raw_node.raft.batch_read_index_heartbeats = true;
        return .{
            .alloc = alloc,
            .cfg = owned_cfg,
            .raw_node = raw_node,
        };
    }

    pub fn deinit(self: *Group) void {
        self.clearSnapshotGrant();
        self.tracked_proposal_receipts.deinit(self.alloc);
        self.raw_node.deinit();
        if (self.cfg.raft_config.peers.len > 0) self.alloc.free(self.cfg.raft_config.peers);
        self.* = undefined;
    }

    pub fn id(self: *const Group) core.types.GroupId {
        return self.cfg.group_id;
    }

    pub fn localNodeId(self: *const Group) core.types.NodeId {
        return self.cfg.local_node_id;
    }

    pub fn identity(self: *const Group) ReplicaIdentity {
        return .{ .group_id = self.cfg.group_id, .local_node_id = self.cfg.local_node_id };
    }

    pub fn runtimePolicy(self: *const Group) ReplicaRuntimePolicy {
        return .fromConfig(self.cfg.raft_config);
    }

    /// Admission idempotence covers stable identity and restart-scoped policy
    /// only. `raft_config.peers` is a bootstrap/transport reachability input;
    /// live membership is authoritative in ConfState and changes exclusively
    /// through committed ConfChange entries.
    pub fn admissionConflict(self: *const Group, cfg: GroupConfig) ?ReplicaAdmissionConflict {
        if (self.cfg.local_node_id != cfg.local_node_id) return .{ .local_node_id = .{
            .installed = self.cfg.local_node_id,
            .desired = cfg.local_node_id,
        } };
        const installed_policy = self.runtimePolicy();
        const desired_policy = ReplicaRuntimePolicy.fromConfig(cfg.raft_config);
        if (installed_policy.firstConflict(desired_policy)) |field|
            return .{ .runtime_policy = .{
                .field = field,
                .installed_fingerprint = installed_policy.fingerprint(),
                .desired_fingerprint = desired_policy.fingerprint(),
            } };
        return null;
    }

    pub fn admissionConfigEql(self: *const Group, cfg: GroupConfig) bool {
        return self.admissionConflict(cfg) == null;
    }

    pub fn asyncStorageWrites(self: *const Group) bool {
        return self.cfg.raft_config.async_storage_writes;
    }

    pub fn tick(self: *Group) void {
        self.raw_node.tick();
    }

    pub fn step(self: *Group, msg: core.Message) !void {
        return try self.raw_node.step(msg);
    }

    pub fn reportSnapshotFailure(
        self: *Group,
        to: core.types.NodeId,
        leader_term: core.types.Term,
        snapshot_index: core.types.Index,
        snapshot_term: core.types.Term,
        attempt_generation: u64,
    ) bool {
        return self.raw_node.reportSnapshotFailure(to, leader_term, snapshot_index, snapshot_term, attempt_generation);
    }

    pub fn reportSnapshotDelivered(
        self: *Group,
        to: core.types.NodeId,
        leader_term: core.types.Term,
        snapshot_index: core.types.Index,
        snapshot_term: core.types.Term,
        attempt_generation: u64,
    ) bool {
        return self.raw_node.reportSnapshotDelivered(to, leader_term, snapshot_index, snapshot_term, attempt_generation);
    }

    pub fn campaign(self: *Group) !void {
        return try self.raw_node.campaign();
    }

    pub fn transferLeader(self: *Group, transferee: core.types.NodeId) !void {
        return try self.raw_node.transferLeader(transferee);
    }

    pub fn forgetLeader(self: *Group) !void {
        return try self.raw_node.forgetLeader();
    }

    pub fn propose(self: *Group, data: []const u8) !void {
        var accepted_index: ?core.types.Index = null;
        return try self.proposeWithReceipt(data, &accepted_index);
    }

    pub fn proposeWithReceipt(self: *Group, data: []const u8, accepted_index: *?core.types.Index) !void {
        return try self.raw_node.proposeWithReceipt(data, accepted_index);
    }

    pub fn proposeBatchWithReceipt(
        self: *Group,
        payloads: []const []const u8,
        accepted_first_index: *?core.types.Index,
        accepted_last_index: *?core.types.Index,
    ) !void {
        return try self.raw_node.proposeBatchWithReceipt(
            payloads,
            accepted_first_index,
            accepted_last_index,
        );
    }

    /// Reserves the bounded bookkeeping needed before Raft accepts a proposal.
    /// Callers must do this before proposing so an allocation failure can never
    /// strand an accepted receipt without its compaction proof.
    pub fn prepareProposalReceiptTracking(self: *Group) !void {
        if (self.tracked_proposal_receipts.count() >= max_tracked_proposal_receipts) {
            return error.ProposalReceiptCapacityExhausted;
        }
        try self.tracked_proposal_receipts.ensureUnusedCapacity(self.alloc, 1);
    }

    /// Records an accepted receipt using capacity reserved before proposal.
    pub fn trackProposalReceipt(self: *Group, term: core.types.Term, index: core.types.Index) void {
        std.debug.assert(term != 0 and index != 0);
        self.tracked_proposal_receipts.putAssumeCapacity(.{ .term = term, .index = index }, .{});
    }

    pub fn acquireProposalReceipt(self: *Group, term: core.types.Term, index: core.types.Index) bool {
        const proof = self.tracked_proposal_receipts.getPtr(.{ .term = term, .index = index }) orelse return false;
        proof.waiters +|= 1;
        return true;
    }

    pub fn releaseProposalReceipt(self: *Group, term: core.types.Term, index: core.types.Index) void {
        const key: ProposalReceiptKey = .{ .term = term, .index = index };
        const proof = self.tracked_proposal_receipts.getPtr(key) orelse return;
        std.debug.assert(proof.waiters > 0);
        proof.waiters -= 1;
        if (proof.waiters == 0) _ = self.tracked_proposal_receipts.remove(key);
    }

    /// The caller must first establish that `index` is applied. While the log
    /// entry is live this captures its actual term; after local compaction it
    /// returns the proof captured by compactAppliedLogTo.
    pub fn termAtTrackedProposalReceipt(self: *Group, term: core.types.Term, index: core.types.Index) !core.types.Term {
        const key: ProposalReceiptKey = .{ .term = term, .index = index };
        if (self.tracked_proposal_receipts.getPtr(key)) |proof| {
            if (proof.observed_term) |observed| return observed;
            const observed = try self.termAt(index);
            proof.observed_term = observed;
            return observed;
        }
        return try self.termAt(index);
    }

    pub fn readIndex(self: *Group, request_ctx: []const u8) !void {
        return try self.raw_node.readIndex(request_ctx);
    }

    pub fn proposeConfChange(self: *Group, conf_change: core.ConfChange) !void {
        return try self.raw_node.proposeConfChange(conf_change);
    }

    pub fn proposeConfChangeV2(self: *Group, conf_change: core.ConfChangeV2) !void {
        return try self.raw_node.proposeConfChangeV2(conf_change);
    }

    pub fn applyCommittedConfChanges(self: *Group, entries: []const core.Entry) !bool {
        var changed = false;
        for (entries) |entry| {
            switch (entry.entry_type) {
                .conf_change => {
                    const conf_change = try core.ConfChange.decode(entry.data);
                    _ = try self.raw_node.applyConfChange(conf_change);
                    changed = true;
                },
                .conf_change_v2 => {
                    var conf_change = try core.ConfChangeV2.decode(entry.data, self.alloc);
                    defer conf_change.deinit(self.alloc);
                    _ = try self.raw_node.applyConfChangeV2(conf_change);
                    changed = true;
                },
                .normal => continue,
            }
            // A rollback and re-add can recreate the same roster in one
            // term. The old leader grant cannot authorize that new learner.
            if (self.snapshot_grant) |grant| {
                if (!grant.conf.eql(self.raw_node.raft.conf_state)) self.clearSnapshotGrant();
            }
        }
        return changed;
    }

    pub fn hasReady(self: *const Group) bool {
        return self.raw_node.hasReady();
    }

    pub fn ready(self: *Group) core.Ready {
        return self.raw_node.ready();
    }

    pub fn advance(self: *Group, rd: core.Ready) void {
        self.raw_node.advance(rd);
    }

    pub fn status(self: *const Group) core.Status {
        return self.raw_node.status();
    }

    pub fn compactAppliedLogTo(self: *Group, index: core.types.Index) !void {
        var receipts = self.tracked_proposal_receipts.iterator();
        while (receipts.next()) |receipt| {
            if (receipt.key_ptr.index > index or receipt.value_ptr.observed_term != null) continue;
            // A replacement at the same position is just as important to
            // retain as a match: waiters must return superseded, never success.
            receipt.value_ptr.observed_term = self.raw_node.termAt(receipt.key_ptr.index) catch null;
        }
        try self.raw_node.compactAppliedLogTo(index);
    }

    pub fn termAt(self: *Group, index: core.types.Index) !core.types.Term {
        return try self.raw_node.termAt(index);
    }
};

test "leader transfer selects an active retained voter and keeps the in-flight target" {
    const t = std.testing;
    var storage = core.MemoryStorage.init(t.allocator);
    defer storage.deinit();
    var voters = [_]u64{ 1, 2, 3 };
    var learners = [_]u64{4};
    try storage.applySnapshot(.{
        .metadata = .{ .index = 5, .term = 2, .conf_state = .{ .voters = &voters, .learners = &learners } },
        .data = &.{},
    });
    storage.setHardState(.{ .current_term = 2, .commit_index = 5 });
    var peers = [_]u64{ 1, 2, 3, 4 };
    var group = try Group.init(t.allocator, .{
        .group_id = 7,
        .local_node_id = 1,
        .raft_config = .{ .id = 1, .group_id = 7, .peers = &peers, .applied = 5, .pre_vote = false },
        .storage = storage.storage(),
    });
    defer group.deinit();
    try t.expect(group.preferredTransferTarget() == null);
    try group.campaign();
    try group.step(.{ .msg_type = .request_vote_response, .from = 2, .to = 1, .term = group.status().hard.current_term });
    const raft = &group.raw_node.raft;
    for (raft.peers, raft.progress) |node, *peer| {
        peer.recent_active = node == 4;
        if (node != 1) peer.match_index = if (node == 4) 6 else 5;
    }
    try t.expect(group.preferredTransferTarget() == null);
    const second = &raft.progress[std.mem.indexOfScalar(u64, raft.peers, 2).?];
    const third = &raft.progress[std.mem.indexOfScalar(u64, raft.peers, 3).?];
    second.recent_active = true;
    third.recent_active = true;
    try t.expectEqual(@as(?u64, 2), group.preferredTransferTarget());
    third.match_index = 6;
    try t.expectEqual(@as(?u64, 3), group.preferredTransferTarget());
    try group.transferLeader(3);
    try t.expect(group.preferredTransferTarget() == null);
}

test "group wraps a real raw node" {
    var storage = core.MemoryStorage.init(std.testing.allocator);
    defer storage.deinit();

    var peers = [_]core.types.NodeId{1};
    var group = try Group.init(std.testing.allocator, .{
        .group_id = 7,
        .local_node_id = 1,
        .raft_config = .{
            .id = 1,
            .group_id = 7,
            .peers = peers[0..],
            .election_tick = 5,
            .heartbeat_tick = 1,
            .pre_vote = false,
        },
        .storage = storage.storage(),
    });
    defer group.deinit();

    try group.campaign();
    try std.testing.expect(group.hasReady());
    const status = group.status();
    const term = status.hard.current_term;
    try std.testing.expect(!group.snapshotTransferAdmitted());
    try std.testing.expectError(error.NotLeader, group.admitSnapshotTransfer(term + 1, status.conf_state));
    var changed = status.conf_state;
    changed.auto_leave = !changed.auto_leave;
    try std.testing.expectError(error.NotLeader, group.admitSnapshotTransfer(term, changed));
    try group.admitSnapshotTransfer(term, status.conf_state);
    try std.testing.expect(group.snapshotTransferAdmitted());
    group.snapshot_grant.?.term -= 1;
    try std.testing.expect(!group.snapshotTransferAdmitted());
    try group.admitSnapshotTransfer(term, status.conf_state);
    group.snapshot_grant.?.conf.auto_leave = changed.auto_leave;
    try std.testing.expect(!group.snapshotTransferAdmitted());
    const ready = group.ready();
    try std.testing.expect(!ready.isEmpty());
}
