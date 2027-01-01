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

//! Admission for a single authenticated managed Raft voter replacement.
//! A registered replica owns its slot until the host and transport stop.
//! No Raft configuration or placement is inferred from the proposed roster.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const raft = @import("raft_engine").core;
const Wal = @import("../raft/storage/wal_replica_state.zig").WalReplicaState;
const activation = @import("../raft/transport/managed_checkpoint_activation.zig");
const state_machine = @import("../raft/state_machine/mod.zig");
const Prepared = @import("../metadata/managed_checkpoint_successor.zig").Prepared;
const cohort = @import("../metadata/managed_replica_cohort.zig");
const membership = @import("../metadata/managed_membership_intent.zig");
const prefix = @import("../metadata/managed_membership_prefix.zig");
const Identity = @import("../metadata/store_root_enrollment.zig").Identity;
const Placement = @import("../metadata/managed_primary_placement.zig").StoragePlacement;
const A = std.mem.Allocator;
const Owner = Wal.PlacementOwner;

/// Supplied by the metadata owner under its lock. The immutable approval
/// revision is distinct from the reporter revision for a later voting round.
pub const Approval = struct {
    prepared: *const Prepared,
    owner: Owner,
    authorized_revision: u64,
    incoming: Identity,
};

pub const Admission = struct {
    alloc: A,
    owner: Owner,
    authorized_revision: u64,
    transition_generation: u64,
    operation: [32]u8,
    cut: @import("storage/managed_apply_snapshot.zig").CohortCut,
    successor: [32]u8,
    incoming: Identity,
    count: usize,
    before: [cohort.max_replicas]u64 = undefined,
    after: [cohort.max_replicas]u64 = undefined,
    routes: [cohort.max_replicas + 1]u64 = undefined,
    // Only accessed on the serialized Raft owner lane. Transport callbacks
    // may inspect the immutable peer identity and framing, never this permit.
    permit: ?Permit = null,

    const Permit = struct {
        applied: u64,
        len: usize,
        bytes: [membership.max_encoded_bytes]u8 = undefined,
    };

    /// Copy every value needed after this call. The prepared approval's
    /// public keys, reporters and rosters may be released immediately.
    pub fn create(a: A, approval: Approval, placement: Placement, previous: []const u64, digest: [32]u8) !*Admission {
        const p = approval.prepared;
        const owner = approval.owner;
        const record = placement.record;
        try placement.requireStorageOnly();
        if (p.count < 2 or p.count > cohort.max_replicas or p.voters.len != p.count or p.keys.len != p.count or
            p.cut.group != owner.group_id or owner.group_id != record.group_id or owner.node != record.local_node_id or
            owner.replica == 0 or owner.replica != record.replica_id or owner.replica > p.count or
            owner.generation != p.generation or p.generation <= record.metadata_version or
            record.metadata_version != p.transition_generation or
            approval.authorized_revision == 0 or p.authorized_revision != approval.authorized_revision or
            p.catalog_revision < p.authorized_revision or !std.meta.eql(p.cluster, placement.authority.metadata_incarnation) or
            !std.meta.eql(digest, p.cut.cohort) or !std.mem.eql(u64, previous, p.before[0..p.count]))
            return error.CheckpointActivationChanged;

        const self = try a.create(Admission);
        errdefer a.destroy(self);
        self.* = .{
            .alloc = a,
            .owner = owner,
            .authorized_revision = approval.authorized_revision,
            .transition_generation = record.metadata_version,
            .operation = p.operation,
            .cut = p.cut,
            .successor = p.successor,
            .incoming = approval.incoming,
            .count = p.count,
        };
        @memcpy(self.before[0..p.count], previous);
        @memcpy(self.after[0..p.count], p.after[0..p.count]);
        try self.intent().validate();
        try self.requirePrepared(p);
        const slot: usize = @intCast(owner.replica - 1);
        if (owner.node != self.before[slot] and owner.node != self.after[slot]) return error.PlacementIdentityMismatch;
        const incoming = self.incoming;
        if (owner.node == incoming.node_id and
            (placement.store_id != incoming.store_id or placement.root_incarnation != incoming.root_incarnation))
            return error.PlacementIdentityMismatch;
        @memcpy(self.routes[0..p.count], previous);
        self.routes[p.count] = incoming.node_id;
        stable_sort.sort(u64, self.routes[0 .. p.count + 1], {}, std.sort.asc(u64));
        return self;
    }

    pub fn destroy(self: *Admission) void {
        self.alloc.destroy(self);
    }

    pub fn peerIds(self: *const Admission) []const u64 {
        return self.routes[0 .. self.count + 1];
    }

    fn intent(self: *const Admission) membership.Intent {
        return .{
            .group_id = self.owner.group_id,
            .generation = self.owner.generation,
            .operation = self.operation,
            .previous = self.before[0..self.count],
            .successor = self.after[0..self.count],
        };
    }

    fn seal(self: *const Admission) prefix.Seal {
        return .{ .index = self.cut.index, .term = self.cut.term };
    }

    pub fn requirePrepared(self: *const Admission, p: *const Prepared) !void {
        if (p.generation != self.owner.generation or p.transition_generation != self.transition_generation or
            p.count != self.count or p.voters.len != self.count or p.keys.len != self.count or
            self.authorized_revision != p.authorized_revision or p.catalog_revision < self.authorized_revision or
            !std.meta.eql(self.operation, p.operation) or !std.meta.eql(self.cut, p.cut) or !std.meta.eql(self.successor, p.successor) or
            !std.meta.eql(self.incoming.metadata_incarnation, p.cluster) or
            !std.mem.eql(u64, self.before[0..self.count], p.before[0..p.count]) or
            !std.mem.eql(u64, self.after[0..self.count], p.after[0..p.count]))
            return error.CheckpointActivationChanged;
        for (p.voters, 0..) |voter, i| {
            if (voter.node != self.after[i]) return error.CheckpointActivationChanged;
            if (self.before[i] == self.after[i]) continue;
            const peer = self.incoming;
            if (peer.node_id != voter.node or peer.store_id != voter.store or peer.root_incarnation != voter.physical_root or
                !std.meta.eql(peer.public_key, voter.classical_key)) return error.CheckpointActivationChanged;
            if (peer.pq_key_id) |pin| if (!std.meta.eql(pin, voter.pq_key_id)) return error.CheckpointActivationChanged;
        }
    }

    pub fn requireMounted(self: *const Admission, wal: *const Wal, placement: Placement) !void {
        const record = placement.record;
        if (record.group_id != self.owner.group_id or record.local_node_id != self.owner.node or
            record.replica_id != self.owner.replica or self.transition_generation != record.metadata_version or
            !std.meta.eql(placement.authority.metadata_incarnation, self.incoming.metadata_incarnation) or
            !std.meta.eql(wal.placement_owner orelse return error.PlacementIdentityMismatch, self.owner))
            return error.PlacementIdentityMismatch;
    }

    fn retained(self: *const Admission, wal: *Wal) ![]const raft.Entry {
        if (!wal.managed_wal or !wal.cfg.managed_row_log or self.cut.index == std.math.maxInt(u64) or wal.store.compactedIndex() > self.cut.index or
            !try wal.confirmsCommit(self.cut.index, self.cut.term)) return error.MembershipEntryUnavailable;
        return prefix.afterSeal(self.seal(), wal.store.compactedIndex() + 1, wal.store.entries_state.items);
    }

    /// A successor cannot accept a stable exit without the earlier locally
    /// persisted joint observation. The outgoing member need not sign one.
    fn requireWitness(self: *const Admission, wal: *const Wal, log: *const prefix.Prefix) !void {
        if (log.count < 3 or std.mem.indexOfScalar(u64, self.after[0..self.count], self.owner.node) == null) return;
        const pin = wal.managed_joint orelse return error.MembershipEntryUnavailable;
        if (!std.meta.eql(pin.owner, self.owner) or pin.index != log.positions[1].index or pin.term != log.positions[1].term or
            pin.observation.applied < pin.index or pin.observation.applied >= log.positions[2].index or
            pin.observation.applied > wal.durableCompletedAppliedIndex() or
            try log.nextThrough(self.owner, pin.observation.conf, pin.observation.applied) != .exit)
            return error.MembershipEntryUnavailable;
    }

    /// Called on an exclusively opened WAL before registering the host.
    /// Ready can persist a configuration before the projection advances its
    /// durable cursor. Only one authorized phase may straddle that boundary.
    pub fn requireStartup(self: *const Admission, wal: *Wal) !void {
        const entries = try self.retained(wal);
        var log = try prefix.validate(self.alloc, self.intent(), self.seal(), entries);
        defer log.deinit();
        const hard = wal.store.hard_state;
        const completed = wal.durableCompletedAppliedIndex();
        if (wal.placement_owner) |bound| if (!std.meta.eql(bound, self.owner)) return error.PlacementIdentityMismatch;
        if (completed < self.cut.index or completed > hard.commit_index or wal.completedAppliedIndex() != completed or
            hard.commit_index > log.last.index or log.last.index != wal.durable_last_index or log.last.term > hard.current_term)
            return error.MembershipEntryUnavailable;
        const snapshot = wal.store.snapshot_state.metadata;
        if (snapshot.index != 0) {
            const original: raft.ConfState = .{ .voters = @constCast(self.before[0..self.count]) };
            if (snapshot.index > self.cut.index or !snapshot.conf_state.eql(original)) return error.CheckpointActivationChanged;
        }
        var outstanding: ?u64 = null;
        for (log.positions[0..log.count]) |point| {
            if (point.index <= completed or point.index > hard.commit_index) continue;
            if (outstanding != null) return error.MembershipEntryUnavailable;
            outstanding = point.index;
        }
        _ = log.nextThrough(self.owner, wal.store.conf_state, completed) catch |err| blk: {
            const persisted = outstanding orelse return err;
            break :blk try log.nextThrough(self.owner, wal.store.conf_state, persisted);
        };
        try self.requireWitness(wal, &log);
    }

    /// Validate actual committed bytes before the projection advances. A
    /// projection may be ahead of the durable WAL cursor after a crash.
    pub fn requireApplied(self: *const Admission, wal: *Wal, projected: u64, commit: u64, entries: []const state_machine.DecodedCommittedEntry) !void {
        if (entries.len == 0 or entries[0].index <= self.cut.index or entries[0].index - 1 > projected or
            entries[entries.len - 1].index != commit or commit > wal.store.hard_state.commit_index or
            commit > wal.durable_last_index or commit <= self.cut.index) return error.MembershipEntryUnavailable;
        const suffix = try self.retained(wal);
        if (commit - self.cut.index > suffix.len) return error.MembershipEntryUnavailable;
        const through = suffix[0..@intCast(commit - self.cut.index)];
        var log = try prefix.validate(self.alloc, self.intent(), self.seal(), through);
        defer log.deinit();
        try self.requireWitness(wal, &log);
        if (entries.len > through.len) return error.MembershipEntryUnavailable;
        for (through[through.len - entries.len ..], entries) |stored, actual| {
            const matches = switch (actual.entry_type) {
                .normal => stored.entry_type == .normal,
                .conf_change_v2 => stored.entry_type == .conf_change_v2,
                .conf_change => false,
            };
            if (!matches or stored.index != actual.index or stored.term != actual.term or !std.mem.eql(u8, stored.data, actual.data))
                return error.CheckpointActivationChanged;
        }
    }

    /// Enqueue may run on a transport thread. Check only immutable framing
    /// here. A queued append has no authority until the owner checks its log.
    pub fn requireEnvelope(self: *const Admission, msg: raft.Message) !void {
        if (msg.log_index < self.cut.index or msg.log_term < self.cut.term or msg.term < msg.log_term)
            return error.CheckpointActivationChanged;
        for (msg.entries) |entry| switch (entry.entry_type) {
            .normal => if (entry.data.len != 0) return error.CheckpointActivationChanged,
            .conf_change => return error.CheckpointActivationChanged,
            .conf_change_v2 => if (entry.data.len == 0 or entry.data.len > membership.max_encoded_bytes)
                return error.CheckpointActivationChanged,
        };
    }

    /// Check the live, possibly unstable log immediately before Raft.step.
    /// Mismatched probes still reach Raft for the normal negative response.
    pub fn requireInbound(self: *const Admission, wal: *const Wal, engine: *const raft.raft.Raft, msg: raft.Message) !void {
        if (engine.cfg.group_id != self.owner.group_id or engine.cfg.id != self.owner.node or msg.to != self.owner.node or
            msg.from == msg.to or msg.snapshot != null or msg.responses.len != 0) return error.Forbidden;
        const conf = engine.conf_state;
        const voter = std.mem.indexOfScalar(u64, conf.voters, msg.from) != null or
            std.mem.indexOfScalar(u64, conf.voters_outgoing, msg.from) != null;
        const learner = std.mem.indexOfScalar(u64, conf.learners, msg.from) != null;
        switch (msg.msg_type) {
            .append_entries => if (!voter) return error.Forbidden,
            .pre_vote, .request_vote, .heartbeat => return if (voter and msg.entries.len == 0) {} else error.Forbidden,
            .pre_vote_response, .request_vote_response, .append_entries_response, .heartbeat_response => return if ((voter or learner) and msg.entries.len == 0) {} else error.Forbidden,
            else => return error.Forbidden,
        }
        try self.requireEnvelope(msg);
        const log = &engine.log;
        if (log.committed < self.cut.index or log.snapshot_index > self.cut.index or
            (log.snapshot_index == self.cut.index and log.snapshot_term != self.cut.term)) return error.MembershipEntryUnavailable;
        const entries = try prefix.afterSeal(self.seal(), log.firstIndex(), log.entries.items);
        if (msg.term < engine.hard_state.current_term or !log.matchTerm(msg.log_index, msg.log_term)) return;
        var result = try prefix.validateAppend(self.alloc, self.intent(), self.seal(), entries, log.committed, msg);
        defer result.deinit();
        try self.requireWitness(wal, &result);
    }

    /// The owner lock must span verification, the synchronous Raft proposal
    /// and endProposal. There is no API to arm an arbitrary change.
    pub fn beginProposal(self: *Admission, a: A, prepared: *const Prepared, wal: *Wal, engine: *const raft.raft.Raft, verified: []const activation.Verified) !?raft.ConfChangeV2 {
        if (self.permit != null) return error.StorageBusy;
        try self.requirePrepared(prepared);
        var change = try prepared.nextChange(a, wal, engine, self.owner, verified) orelse return null;
        errdefer change.deinit(a);
        const bytes = try change.encode(a);
        defer a.free(bytes);
        if (bytes.len > membership.max_encoded_bytes) return error.CheckpointActivationChanged;
        var permit: Permit = .{ .applied = engine.log.applied, .len = bytes.len };
        @memcpy(permit.bytes[0..bytes.len], bytes);
        self.permit = permit;
        return change;
    }

    pub fn endProposal(self: *Admission) void {
        self.permit = null;
    }

    pub fn requireProposal(self: *Admission, ctx: raft.ProposalAdmission.Context) !void {
        const permit = self.permit;
        self.endProposal();
        if (ctx.proposed_entries.len != 1) return error.Forbidden;
        const entry = ctx.proposed_entries[0];
        if (entry.entry_type == .conf_change_v2) {
            const expected = permit orelse return error.Forbidden;
            if (ctx.applied_index != expected.applied or !std.mem.eql(u8, entry.data, expected.bytes[0..expected.len])) return error.Forbidden;
        } else if (entry.entry_type != .normal or entry.data.len != 0 or permit != null) return error.Forbidden;
        try prefix.requireProposal(self.alloc, self.intent(), self.seal(), self.owner, ctx);
    }
};

const Fixture = struct {
    const cluster: [32]u8 = @splat('a');
    const old = [_]u64{ 1, 2, 3 };
    const replacement = [_]u64{ 1, 2, 4 };
    const next: Identity = .{
        .metadata_incarnation = cluster,
        .node_id = 4,
        .store_id = 14,
        .root_incarnation = 24,
        .public_key = @splat(4),
        .pq_key_id = @as([32]u8, @splat(5)),
    };
    const owner: Owner = .{ .group_id = 37, .generation = 9, .node = 2, .replica = 2 };
    const placement: Placement = .{
        .authority = .{ .metadata_group_id = 1, .metadata_incarnation = cluster },
        .metadata_epoch = 0,
        .store_id = 12,
        .root_incarnation = 22,
        .record = .{ .group_id = 37, .replica_id = 2, .local_node_id = 2, .bootstrap_mode = .persisted, .metadata_version = 6 },
        .serving_state = .bootstrapping,
        .namespace = .{ .table_id = 7, .shard_id = 37, .range_id = 9 },
        .policy_id = .{ .bytes = @splat(8) },
    };
    const voters = blk: {
        var result: [3]activation.Voter = undefined;
        for (&result, replacement) |*voter, node| {
            voter.* = .{
                .node = node,
                .store = node + 10,
                .physical_root = node + 20,
                .reporter = node + 30,
                .classical_key = @splat(@intCast(node)),
                .pq_key_id = @splat(5),
            };
        }
        break :blk result;
    };
    const keys: [3]@import("antfly_local_sources").storage_db_root_signing_identity.PqPublicKey = @splat(@splat(1));

    // These tests start after metadata authentication. The successor tests
    // separately exercise proposal approvals with enrolled signing keys.
    fn prepared() Prepared {
        var result: Prepared = .{
            .cut = .{ .group = 37, .term = 8, .index = 1, .donor = 1, .cohort = @splat(5) },
            .generation = 9,
            .transition_generation = placement.record.metadata_version,
            .successor = @splat(6),
            .authorized_revision = 52,
            .catalog_revision = 55,
            .cluster = cluster,
            .count = 3,
            .voters = &voters,
            .keys = &keys,
            .operation = @splat(7),
        };
        @memcpy(result.before[0..3], &old);
        @memcpy(result.after[0..3], &replacement);
        return result;
    }

    fn approval(p: *const Prepared) Approval {
        return .{ .prepared = p, .owner = owner, .authorized_revision = 52, .incoming = next };
    }

    fn slotFor(p: *const Prepared) !*Admission {
        return Admission.create(std.testing.allocator, approval(p), placement, &old, p.cut.cohort);
    }

    fn keyPath(dir: std.Io.Dir) ![:0]u8 {
        const t = std.testing;
        try dir.writeFile(t.io, .{ .sub_path = "wrap.json", .data =
            \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
        });
        return dir.realPathFileAlloc(t.io, "wrap.json", t.allocator);
    }

    fn openWal(key: []const u8, create: bool) !Wal {
        const a = std.testing.allocator;
        var layout = try @import("../raft/storage/mod.zig").ReplicaPathLayout.initForReplica(a, std.fs.path.dirname(key).?, owner.group_id, owner.replica);
        defer layout.deinit(a);
        var wal = try Wal.init(a, layout, .{
            .wal = .{ .directory_keyring = .{ .owner = "managed-group37-replica2", .keyring_path = key } },
            .managed_row_log = true,
            .applied_watermark_persist_interval = 0,
        });
        errdefer wal.deinit();
        if (create) {
            try wal.groupStorage().persistReady(owner.group_id, .{
                .hard_state = .{ .current_term = 8, .commit_index = 1 },
                .entries = &.{.{ .index = 1, .term = 8 }},
                .conf_state = .{ .voters = @constCast(&old) },
            });
            try wal.setAppliedIndex(1);
            try std.testing.expect(try wal.ensureDurablyAppliedThrough(8, 1));
        }
        wal.bindPlacement(owner);
        return wal;
    }

    fn checkProposal(ptr: *anyopaque, context: raft.ProposalAdmission.Context) !void {
        const slot: *Admission = @ptrCast(@alignCast(ptr));
        return slot.requireProposal(context);
    }

    fn start(wal: *Wal, slot: *Admission) !raft.raft.Raft {
        try slot.requireMounted(wal, placement);
        try slot.requireStartup(wal);
        return raft.raft.Raft.init(std.testing.allocator, .{
            .group_id = owner.group_id,
            .id = owner.node,
            .peers = slot.peerIds(),
            .applied = wal.completedAppliedIndex(),
            .conf_state_covers_applied = true,
            .disable_proposal_forwarding = true,
            .proposal_admission = .{ .ptr = slot, .check = checkProposal },
        }, wal.storage());
    }
};

test "managed checkpoint activation slot admits the first placement and binds later generations" {
    const t = std.testing;
    const a = t.allocator;
    var p = Fixture.prepared();
    var placement = Fixture.placement;
    placement.record.metadata_version = 0;
    try t.expectError(error.CheckpointActivationChanged, Admission.create(a, Fixture.approval(&p), placement, &Fixture.old, p.cut.cohort));
    p.transition_generation = 0;
    p.generation = 1;
    var approval = Fixture.approval(&p);
    approval.owner.generation = p.generation;
    const slot = try Admission.create(a, approval, placement, &Fixture.old, p.cut.cohort);
    defer slot.destroy();
    try slot.requirePrepared(&p);
    p.transition_generation = 1;
    try t.expectError(error.CheckpointActivationChanged, slot.requirePrepared(&p));
    placement.record.metadata_version = 1;
    try t.expectError(error.CheckpointActivationChanged, Admission.create(a, approval, placement, &Fixture.old, p.cut.cohort));
}

test "managed checkpoint activation slot owns its intent and pins the approved revision" {
    const t = std.testing;
    const a = t.allocator;
    var p = Fixture.prepared();
    var approval = Fixture.approval(&p);
    approval.authorized_revision += 1;
    try t.expectError(error.CheckpointActivationChanged, Admission.create(a, approval, Fixture.placement, &Fixture.old, p.cut.cohort));
    approval = Fixture.approval(&p);
    approval.incoming.root_incarnation += 1;
    try t.expectError(error.CheckpointActivationChanged, Admission.create(a, approval, Fixture.placement, &Fixture.old, p.cut.cohort));
    approval = Fixture.approval(&p);
    approval.owner.generation += 1;
    try t.expectError(error.CheckpointActivationChanged, Admission.create(a, approval, Fixture.placement, &Fixture.old, p.cut.cohort));
    approval = Fixture.approval(&p);
    approval.owner.replica += 1;
    try t.expectError(error.CheckpointActivationChanged, Admission.create(a, approval, Fixture.placement, &Fixture.old, p.cut.cohort));
    const slot = try Fixture.slotFor(&p);
    defer slot.destroy();
    try t.expectEqualSlices(u64, &.{ 1, 2, 3, 4 }, slot.peerIds());
    p.catalog_revision += 1;
    try slot.requirePrepared(&p);
    p.authorized_revision += 1;
    try t.expectError(error.CheckpointActivationChanged, slot.requirePrepared(&p));
    p.before[0] = 9;
    p.after[2] = 10;
    try t.expectEqualSlices(u64, &Fixture.old, slot.intent().previous);
    try t.expectEqualSlices(u64, &Fixture.replacement, slot.intent().successor);
}

test "managed checkpoint activation local leader cannot bypass or reuse the one shot proposal" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const key = try Fixture.keyPath(tmp.dir);
    defer a.free(key);
    var wal = try Fixture.openWal(key, true);
    defer wal.deinit();
    const p = Fixture.prepared();
    const slot = try Fixture.slotFor(&p);
    defer slot.destroy();
    var engine = try Fixture.start(&wal, slot);
    defer engine.deinit();
    engine.soft_state = .{ .leader_id = Fixture.owner.node, .role = .leader };
    for (engine.progress) |*progress| progress.* = .{ .match_index = 1, .next_index = 2, .recent_active = true };
    var learner = try slot.intent().change(a, .learner);
    defer learner.deinit(a);
    try t.expectError(error.Forbidden, engine.proposeConfChangeV2(learner));
    try t.expectError(error.Forbidden, engine.propose("put:k=v"));
    try t.expectEqual(@as(u64, 1), engine.log.lastIndex());
    var other = p;
    other.authorized_revision += 1;
    try t.expectError(error.CheckpointActivationChanged, slot.beginProposal(a, &other, &wal, &engine, &.{}));
    var change = (try slot.beginProposal(a, &p, &wal, &engine, &.{})).?;
    defer change.deinit(a);
    defer slot.endProposal();
    try t.expectError(error.StorageBusy, slot.beginProposal(a, &p, &wal, &engine, &.{}));
    learner.context[0] ^= 1;
    try t.expectError(error.Forbidden, engine.proposeConfChangeV2(learner));
    try t.expectError(error.Forbidden, engine.proposeConfChangeV2(change));
    var approved = (try slot.beginProposal(a, &p, &wal, &engine, &.{})).?;
    defer approved.deinit(a);
    try engine.proposeConfChangeV2(approved);
    try t.expect(slot.permit == null);
    try t.expectEqual(@as(u64, 2), engine.log.lastIndex());
    // Proposal admission alone never changes the committed roster.
    try t.expectEqualSlices(u64, &Fixture.old, engine.conf_state.voters);
    try t.expectEqual(@as(usize, 0), engine.conf_state.learners.len);
}

test "managed checkpoint activation follower checks the live suffix before stepping Raft" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const key = try Fixture.keyPath(tmp.dir);
    defer a.free(key);
    var wal = try Fixture.openWal(key, true);
    defer wal.deinit();
    const p = Fixture.prepared();
    const slot = try Fixture.slotFor(&p);
    defer slot.destroy();
    var engine = try Fixture.start(&wal, slot);
    defer engine.deinit();
    var changes: [3]raft.Entry = @splat(.{});
    defer for (&changes) |*entry| entry.deinit(a);
    for ([_]membership.Phase{ .learner, .joint, .exit }, &changes, 0..) |phase, *entry, i| {
        var change = try slot.intent().change(a, phase);
        defer change.deinit(a);
        entry.* = .{ .index = 2 + i, .term = 8, .entry_type = .conf_change_v2, .data = try change.encode(a) };
    }
    var msg: raft.Message = .{
        .msg_type = .append_entries,
        .from = 1,
        .to = 2,
        .term = 8,
        .log_index = 1,
        .log_term = 8,
        .entries = changes[0..1],
        .commit_index = 2,
    };
    msg.from = 4;
    try t.expectError(error.Forbidden, slot.requireInbound(&wal, &engine, msg));
    msg.from = 1;
    msg.entries = changes[1..2];
    try t.expectError(error.CheckpointActivationChanged, slot.requireInbound(&wal, &engine, msg));
    msg.entries = changes[0..1];
    try slot.requireInbound(&wal, &engine, msg);
    try engine.step(msg);
    try t.expectEqual(@as(u64, 2), engine.log.committed);
    try t.expectEqual(@as(u64, 1), wal.durable_last_index);
    try slot.requireInbound(&wal, &engine, msg);
    var conflict = [_]raft.Entry{.{ .index = 2, .term = 9 }};
    msg.term = 9;
    msg.entries = &conflict;
    try t.expectError(error.CheckpointActivationChanged, slot.requireInbound(&wal, &engine, msg));
    conflict[0].data = @constCast("put:unauthorized=1");
    try t.expectError(error.CheckpointActivationChanged, slot.requireEnvelope(msg));
    msg.term = 8;
    msg.log_index = 2;
    msg.entries = changes[1..2];
    try slot.requireInbound(&wal, &engine, msg);
    msg.entries = changes[1..];
    try t.expectError(error.MembershipEntryUnavailable, slot.requireInbound(&wal, &engine, msg));
    try t.expectEqual(@as(u64, 2), engine.log.lastIndex());
}

test "managed checkpoint activation restarts after persisted Ready ahead of durable application" {
    const t = std.testing;
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    const key = try Fixture.keyPath(tmp.dir);
    defer a.free(key);
    const p = Fixture.prepared();
    const slot = try Fixture.slotFor(&p);
    defer slot.destroy();
    var change = try slot.intent().change(a, .learner);
    defer change.deinit(a);
    const wire = try change.encode(a);
    defer a.free(wire);
    {
        var wal = try Fixture.openWal(key, true);
        defer wal.deinit();
        try wal.groupStorage().persistReady(Fixture.owner.group_id, .{
            .hard_state = .{ .current_term = 8, .commit_index = 2 },
            .entries = &.{.{ .index = 2, .term = 8, .entry_type = .conf_change_v2, .data = wire }},
            .conf_state = .{ .voters = @constCast(&Fixture.old), .learners = @constCast(&[_]u64{4}) },
        });
    }
    {
        var wal = try Fixture.openWal(key, false);
        defer wal.deinit();
        try t.expectEqual(@as(u64, 1), wal.durableCompletedAppliedIndex());
        var engine = try Fixture.start(&wal, slot);
        defer engine.deinit();
        try t.expectEqualSlices(u64, &.{4}, engine.conf_state.learners);
        try t.expectEqual(@as(u64, 1), engine.log.applied);
        var decoded = [_]state_machine.DecodedCommittedEntry{.{ .index = 2, .term = 8, .entry_type = .conf_change_v2, .data = wire }};
        try slot.requireApplied(&wal, 1, 2, &decoded);
        try slot.requireApplied(&wal, 2, 2, &decoded);
        decoded[0].term = 9;
        try t.expectError(error.CheckpointActivationChanged, slot.requireApplied(&wal, 1, 2, &decoded));
        decoded[0].term = 8;
        decoded[0].data = "other";
        try t.expectError(error.CheckpointActivationChanged, slot.requireApplied(&wal, 1, 2, &decoded));
        try wal.setAppliedIndex(2);
        try t.expect(try wal.ensureDurablyAppliedThrough(8, 2));
    }
    var wal = try Fixture.openWal(key, false);
    defer wal.deinit();
    try slot.requireStartup(&wal);
    var stale = p;
    stale.operation[0] ^= 1;
    const replaced = try Fixture.slotFor(&stale);
    defer replaced.destroy();
    try t.expectError(error.CheckpointActivationChanged, replaced.requireStartup(&wal));
    try wal.store.setConfState(.{ .voters = @constCast(&Fixture.replacement) });
    try t.expectError(error.CheckpointActivationChanged, slot.requireStartup(&wal));
}
