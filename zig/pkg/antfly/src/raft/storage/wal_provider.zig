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
const raft_engine = @import("raft_engine");
const protection = @import("../../storage/replica_protection.zig");
const catalog = @import("catalog.zig");
const host = @import("../host.zig");
const state_machine = @import("../state_machine/mod.zig");
const storage_mod = @import("mod.zig");
const wal_replica_state = @import("wal_replica_state.zig");
const returned = @import("../return_admission.zig");

/// The enclosing host owns this already authenticated WAL for the entire
/// provider lifetime. Placement ordinals are checked for this admission;
/// they do not participate in the cryptographic owner of the stable node.
pub const ControlledWal = struct {
    record: catalog.ReplicaRecord,
    state: *wal_replica_state.WalReplicaState,
    cohort_voters: ?[]const u64 = null,
    recovered_checkpoint: ?@import("snapshot_payload_store.zig").PayloadReceipt = null,
    validator_context: *anyopaque,
    validate_recovered_entry: *const fn (*anyopaque, raft_engine.core.Entry) anyerror!void,

    fn admits(self: ControlledWal, r: catalog.ReplicaRecord) bool {
        return r.group_id == self.record.group_id and r.local_node_id == self.record.local_node_id and r.replica_id == self.record.replica_id and
            r.metadata_version == self.record.metadata_version and r.bootstrap_mode == self.record.bootstrap_mode and
            r.bootstrap_mode != .fetch_snapshot and r.snapshot_bootstrap == null and r.backup_restore_bootstrap == null and r.initial_fk_root_generation == 0;
    }
};

pub const NodeWalProtection = struct {
    root_incarnation: u128,
    keyring_path: []const u8,
};

pub const WalReplicaProviderConfig = struct {
    node_wal: ?NodeWalProtection = null,
    controlled: ?ControlledWal = null,
    root_dir: []const u8,
    state: wal_replica_state.WalReplicaStateConfig = .{},
    flush_on_deinit: bool = true,
    /// Explicit authorization and application evidence outlive the provider.
    raft_returns: []const returned.Binding = &.{},
    native_raft_returns: []const returned.NativeAuthorization = &.{},
    native_return_application: ?returned.Application = null,
    data_proposal_admission: ?raft_engine.core.ProposalAdmission = null,
};

pub const WalReplicaProvider = struct {
    pub const Diagnostics = struct {
        groups: usize = 0,
        entries: usize = 0,
        entry_capacity: usize = 0,
        entry_payload_bytes: usize = 0,
        estimated_bytes: usize = 0,
        max_entries_per_group: usize = 0,
        min_first_index: raft_engine.core.types.Index = 0,
        max_last_index: raft_engine.core.types.Index = 0,
        max_snapshot_index: raft_engine.core.types.Index = 0,
        storage_compactions: u64 = 0,
    };

    alloc: std.mem.Allocator,
    cfg: WalReplicaProviderConfig,
    root_dir: []u8,
    base_factory: host.ReplicaDescriptorFactory,
    controlled_retired: bool = false,
    native_return_arena: ?std.heap.ArenaAllocator = null,
    states: std.AutoHashMapUnmanaged(u64, *wal_replica_state.WalReplicaState) = .empty,

    pub fn init(
        alloc: std.mem.Allocator,
        cfg: WalReplicaProviderConfig,
        base_factory: host.ReplicaDescriptorFactory,
    ) !WalReplicaProvider {
        if (cfg.node_wal != null and (cfg.controlled != null or cfg.state.wal.directory_keyring != null or
            cfg.native_raft_returns.len != 0 or cfg.raft_returns.len != 0)) return error.InvalidConfiguration;
        var effective = cfg;
        var owned: ?std.heap.ArenaAllocator = null;
        errdefer if (owned) |*arena| arena.deinit();
        if (cfg.native_raft_returns.len != 0) {
            const application = cfg.native_return_application orelse return error.MissingRaftReturnApplication;
            if (application.format != .native) return error.WrongHandoffApplication;
            owned = std.heap.ArenaAllocator.init(alloc);
            const scratch = owned.?.allocator();
            const bindings = try scratch.alloc(returned.Binding, cfg.raft_returns.len + cfg.native_raft_returns.len);
            @memcpy(bindings[0..cfg.raft_returns.len], cfg.raft_returns);
            for (cfg.native_raft_returns, bindings[cfg.raft_returns.len..]) |entry, *binding| {
                var plan = entry.plan;
                plan.source_voters = try scratch.dupe(u64, plan.source_voters);
                plan.target_voters = try scratch.dupe(u64, plan.target_voters);
                binding.* = .{ .plan = plan, .authorized = entry.authorized, .application = application };
            }
            effective.raft_returns = bindings;
            effective.native_raft_returns = &.{};
        }
        try returned.validateBindings(effective.raft_returns);
        return .{
            .alloc = alloc,
            .cfg = effective,
            .root_dir = try alloc.dupe(u8, cfg.root_dir),
            .base_factory = base_factory,
            .native_return_arena = owned,
        };
    }

    pub fn deinit(self: *WalReplicaProvider) void {
        var it = self.states.valueIterator();
        while (it.next()) |state| {
            if (self.cfg.flush_on_deinit) state.*.flushForShutdown() catch {};
            if (self.cfg.controlled == null) {
                state.*.deinit();
                self.alloc.destroy(state.*);
            }
        }
        self.states.deinit(self.alloc);
        if (self.native_return_arena) |*arena| arena.deinit();
        self.alloc.free(self.root_dir);
        self.* = undefined;
    }

    pub fn flushForShutdown(self: *WalReplicaProvider) !void {
        var it = self.states.valueIterator();
        while (it.next()) |state| try state.*.flushForShutdown();
    }

    /// The provider configuration and controlled owner outlive snapshot transport.
    /// Read this before a group opens or while reconciliation holds the Raft lock.
    /// A null group asks whether the descriptor factory uses encrypted storage.
    pub fn hasManagedWal(self: *const WalReplicaProvider, group: ?u64) bool {
        return self.cfg.node_wal != null or self.hasPolicyBoundWal(group);
    }

    /// Only policy-bound groups must reject the node transfer scope. An
    /// ordinary encrypted voter uses its own local WAL key and the shared
    /// node transfer scope for peer checkpoints.
    pub fn hasPolicyBoundWal(self: *const WalReplicaProvider, group: ?u64) bool {
        if (self.cfg.controlled) |controlled| {
            if (group) |id| if (id != controlled.record.group_id) return false;
            return controlled.state.managed_wal;
        }
        return self.cfg.state.wal.directory_keyring != null;
    }

    pub fn descriptorFactory(self: *WalReplicaProvider) host.ReplicaDescriptorFactory {
        return .{
            .encrypted_wal = self.hasManagedWal(null),
            .ptr = self,
            .vtable = &.{
                .build_descriptor = buildDescriptor,
                .free_descriptor = freeDescriptor,
                .accepts_record = acceptsRecord,
                .accepts_native_return = acceptsRecord,
            },
        };
    }

    pub fn runtimeHooks(self: *WalReplicaProvider) host.RuntimeHooks {
        return .{
            .group_storage = .{
                .ptr = self,
                .vtable = &.{
                    .persist_ready = persistReady,
                    .persist_ready_diagnostics = persistReadyWithDiagnostics,
                    .begin_ready = beginReady,
                    .begin_maintenance = beginMaintenance,
                    .begin_compact_snapshot = beginCompactSnapshot,
                    .compact_snapshot = compactSnapshot,
                    .compact_snapshot_artifact = compactSnapshotArtifact,
                    .retire_group = retireGroup,
                },
            },
        };
    }

    pub fn appliedIndexSink(self: *WalReplicaProvider) state_machine.AppliedIndexSink {
        return .{
            .ptr = self,
            .vtable = &.{
                .set_applied_index = setAppliedIndex,
            },
        };
    }

    pub fn stateForGroup(self: *WalReplicaProvider, group_id: u64) ?*wal_replica_state.WalReplicaState {
        return self.states.get(group_id);
    }

    const PlacementIntent = @import("../reconciler.zig").PlacementIntent;
    fn placementOwner(intent: PlacementIntent) wal_replica_state.WalReplicaState.PlacementOwner {
        return .{ .node = intent.record.local_node_id, .replica = intent.record.replica_id, .generation = intent.relocation_generation };
    }

    pub fn bindPlacements(self: *WalReplicaProvider, previous: []const PlacementIntent, current: []const PlacementIntent) void {
        // Preserve observations across unrelated metadata updates. Invalidate
        // removed owners without allocating a second index of active groups.
        for (previous) |intent| {
            if (self.stateForGroup(intent.record.group_id)) |state| state.placement_removed = true;
        }
        for (current) |intent| {
            if (self.stateForGroup(intent.record.group_id)) |state| {
                state.placement_removed = false;
                state.bindPlacement(placementOwner(intent));
            }
        }
        for (previous) |intent| {
            if (self.stateForGroup(intent.record.group_id)) |state| {
                if (state.placement_removed) state.bindPlacement(null);
            }
        }
    }

    pub const CommittedPlacement = struct {
        group_id: u64,
        node_id: u64,
        relocation_generation: u64,
        voters: []const u64,
        outgoing: []const u64,
        membership_index: u64,
        applied_index: u64,
    };

    /// Capture under the Raft owner lock. Both voter slices borrow the
    /// current configuration until the owner next advances. Placement
    /// supplies only identity and generation, never the voting sets.
    pub fn committedPlacement(
        self: *WalReplicaProvider,
        status: raft_engine.core.Status,
        placement: @import("../reconciler.zig").PlacementIntent,
    ) !CommittedPlacement {
        return self.placementAt(status, placement, 0);
    }

    pub fn placementAt(self: *WalReplicaProvider, status: raft_engine.core.Status, placement: PlacementIntent, prior_to_exit: u64) !CommittedPlacement {
        if (status.id == 0 or status.group_id == 0 or status.id != placement.record.local_node_id or
            status.group_id != placement.record.group_id) return error.PlacementIdentityMismatch;
        const state = self.stateForGroup(status.group_id) orelse return error.UnknownGroup;
        const conf = status.conf_state;
        if (!state.managed_wal or state.append_in_progress or state.asynchronous_failure != null or
            !state.store.conf_state.eql(conf) or status.applied_index > status.hard.commit_index or
            state.store.hard_state.commit_index != status.hard.commit_index or
            state.store.hard_state.current_term != status.hard.current_term)
            return error.PlacementNotReady;
        const owner = state.placement_owner orelse return error.MembershipEntryUnavailable;
        if (!std.meta.eql(owner, placementOwner(placement))) return error.PlacementIdentityMismatch;
        const observed = if (prior_to_exit != 0) blk: {
            const joint = state.observed_joint orelse return error.MembershipEntryUnavailable;
            if (conf.voters_outgoing.len != 0 or joint.applied >= prior_to_exit or
                !std.mem.eql(u64, joint.conf.voters, conf.voters)) return error.MembershipEntryUnavailable;
            break :blk joint.conf;
        } else conf;
        if (std.mem.indexOfScalar(u64, observed.voters, status.id) == null and
            std.mem.indexOfScalar(u64, observed.voters_outgoing, status.id) == null)
            return error.PlacementNotVoter;

        // A commit-only Ready can leave the persisted HardState behind.
        // Use the completed durable watermark, never the last log index.
        const applied = @min(status.applied_index, state.durableCompletedAppliedIndex());
        const entries = state.store.entries_state.items;
        var cursor = entries.len;
        var need_exit = prior_to_exit != 0;
        while (cursor > 0) {
            cursor -= 1;
            const entry = entries[cursor];
            if (entry.index > status.hard.commit_index) continue;
            if (entry.index <= state.store.snapshot_state.metadata.index) break;
            if (entry.entry_type != .conf_change and entry.entry_type != .conf_change_v2) continue;
            if (entry.index > applied or entry.index > state.durable_last_index) return error.PlacementNotReady;
            if (prior_to_exit != 0) {
                if (entry.entry_type != .conf_change_v2) return error.MembershipEntryUnavailable;
                var change = try raft_engine.core.ConfChangeV2.decode(entry.data, self.alloc);
                defer change.deinit(self.alloc);
                if (need_exit) {
                    if (entry.index != prior_to_exit or change.changes.len != 0) return error.MembershipEntryUnavailable;
                    need_exit = false;
                    continue;
                }
                // The automatic single-change form never enters joint
                // consensus. Only a joint entry can precede the named exit.
                if (change.changes.len == 0 or (change.transition == .auto and change.changes.len == 1) or
                    entry.index > state.observed_joint.?.applied)
                    return error.MembershipEntryUnavailable;
            }
            return .{
                .group_id = status.group_id,
                .node_id = status.id,
                .relocation_generation = placement.relocation_generation,
                .voters = observed.voters,
                .outgoing = observed.voters_outgoing,
                .membership_index = entry.index,
                .applied_index = if (prior_to_exit == 0) applied else state.observed_joint.?.applied,
            };
        }
        // Snapshot metadata records the cut, not the configuration entry.
        return error.MembershipEntryUnavailable;
    }

    pub fn diagnostics(self: *const WalReplicaProvider) Diagnostics {
        var out = Diagnostics{ .groups = self.states.count() };
        var it = self.states.valueIterator();
        while (it.next()) |state_ptr| {
            const state = state_ptr.*;
            const storage = state.store.diagnostics();
            out.entries += storage.entries;
            out.entry_capacity += storage.entry_capacity;
            out.entry_payload_bytes += storage.entry_payload_bytes;
            out.estimated_bytes += storage.estimated_bytes;
            out.max_entries_per_group = @max(out.max_entries_per_group, storage.entries);
            out.max_last_index = @max(out.max_last_index, storage.last_index);
            out.max_snapshot_index = @max(out.max_snapshot_index, storage.snapshot_index);
            if (out.min_first_index == 0 or storage.first_index < out.min_first_index) out.min_first_index = storage.first_index;
            out.storage_compactions += state.statsSnapshot().storage_compactions;
        }
        return out;
    }

    fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const peer = @import("../transport/managed_snapshot_peer.zig");
        try peer.requireBootstrapStorage(record, self.cfg.state.wal.directory_keyring != null);
        const state = try self.ensureState(record);
        // A fetched snapshot becomes the local restart authority after its WAL
        // state is durable. Do not re-consume an intentionally short-lived
        // bootstrap artifact on every process restart.
        var effective_record = record;
        const managed = if (record.snapshot_bootstrap) |pin| peer.isArtifactId(pin.snapshot_id) else false;
        const restart = if (managed) validated: {
            const pin = record.snapshot_bootstrap.?;
            break :validated try state.resumeManagedBootstrap(.{ .group = record.group_id, .from = pin.from_node_id, .term = pin.term, .generation = try peer.artifactGeneration(pin.snapshot_id) });
        } else try state.storage().lastIndex() > 0;
        if (restart) {
            effective_record.bootstrap_mode = .persisted;
            effective_record.snapshot_bootstrap = null;
            effective_record.native_return_plan = null;
        }
        var desc = try self.base_factory.buildDescriptor(effective_record);
        errdefer self.base_factory.freeDescriptor(self.alloc, &desc);
        if (self.cfg.controlled) |controlled| {
            const voters = desc.initial_voters orelse desc.group.raft_config.peers;
            const peers = desc.group.raft_config.peers;
            const expected = controlled.cohort_voters orelse &[_]u64{controlled.record.local_node_id};
            if (desc.group.group_id != controlled.record.group_id or desc.group.local_node_id != controlled.record.local_node_id or
                !std.mem.eql(u64, voters, expected) or !std.mem.eql(u64, peers, expected)) return error.InvalidPrimaryKeyPolicyBinding;
            const conf = state.store.conf_state;
            if (((controlled.cohort_voters != null or conf.voters.len != 0) and !std.mem.eql(u64, conf.voters, expected)) or
                conf.learners.len > 0 or conf.voters_outgoing.len > 0 or conf.learners_next.len > 0 or conf.auto_leave)
                return error.InvalidPrimaryKeyPolicyBinding;
            const snapshot = state.store.snapshot_state.metadata;
            if (controlled.recovered_checkpoint) |receipt| {
                if (controlled.cohort_voters == null or !state.managed_wal or receipt.manifest_len == 0 or
                    snapshot.index != receipt.identity.index or snapshot.term != receipt.identity.term or
                    state.store.compactedIndex() != snapshot.index or state.durableCompletedAppliedIndex() < snapshot.index or
                    !snapshot.conf_state.eql(conf) or !std.meta.eql(receipt, try state.publishedSnapshotReceipt(receipt.identity)))
                    return error.InvalidPrimaryKeyPolicyBinding;
            } else if (snapshot.index != 0 or state.store.compactedIndex() != 0) {
                return error.InvalidPrimaryKeyPolicyBinding;
            }
            // The recovered suffix may contain commands this storage-only
            // placement has no authority to apply.
            const applied = state.completedAppliedIndex();
            var tail = state.store.entries_state.items.len;
            while (tail > 0) {
                tail -= 1;
                const entry = state.store.entries_state.items[tail];
                if (entry.index <= applied) break;
                try controlled.validate_recovered_entry(controlled.validator_context, entry);
            }
        }
        // A replacement may need a checkpoint before it can replay the
        // learner admission entry. Seed only the local non-voting role when
        // it is the sole extra peer of an empty, protected replica.
        const initial = desc.initial_voters orelse desc.group.raft_config.peers;
        const local_id = desc.group.local_node_id;
        const routes = desc.group.raft_config.peers;
        const learner = desc.initial_voters != null and routes.len == initial.len + 1 and
            std.mem.indexOfScalar(u64, initial, local_id) == null and
            std.mem.indexOfScalar(u64, routes, local_id) != null and state.emptyForManagedBootstrap();
        if (learner) {
            for (initial) |id| if (std.mem.indexOfScalar(u64, routes, id) == null) return error.InvalidPrimaryKeyPolicyBinding;
        }
        try state.seedMembershipIfEmpty(initial, if (learner) &.{local_id} else &.{});
        desc.group.storage = state.storage();
        desc.group.raft_config.applied = state.completedAppliedIndex();
        desc.group.raft_config.conf_state_covers_applied = true;
        desc.recover_persisted_snapshot = state.completedAppliedIndex() < state.store.snapshot_state.metadata.index;
        if (self.returnBinding(record.group_id)) |binding| {
            const downstream = self.cfg.data_proposal_admission orelse desc.group.raft_config.proposal_admission;
            if (state.return_admission) |guard| {
                if (!std.meta.eql(guard.downstream, downstream) or guard.identified_rows != binding.plan.identified_rows)
                    return error.ReturnAdmissionChanged;
            } else {
                state.return_admission = .{ .alloc = self.alloc, .group = record.group_id, .plan = binding.authorized, .application = binding.application, .downstream = downstream, .identified_rows = binding.plan.identified_rows };
            }
            desc.group.raft_config.proposal_admission = state.return_admission.?.admission();
            desc.group.raft_config.disable_proposal_forwarding = true;
        }
        return desc;
    }

    fn acceptsRecord(ptr: *anyopaque, record: catalog.ReplicaRecord) bool {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        if (self.cfg.controlled) |controlled| if (self.controlled_retired or !controlled.admits(record)) return false;
        record.validateNativeReturn() catch return false;
        const binding = self.returnBinding(record.group_id);
        var downstream = record;
        if (record.bootstrap_mode == .native_raft_return) {
            const approved = binding orelse return false;
            if (approved.application.format != .native or
                !std.mem.eql(u8, &record.native_return_plan.?, &approved.authorized) or
                std.mem.indexOfScalar(u64, approved.plan.target_voters, record.local_node_id) == null)
                return false;
            downstream.bootstrap_mode = .persisted;
            downstream.native_return_plan = null;
        }
        if (binding != null and
            (downstream.bootstrap_mode != .persisted or downstream.snapshot_bootstrap != null or downstream.backup_restore_bootstrap != null))
            return false;
        return self.base_factory.acceptsRecord(downstream);
    }

    pub fn hasNativeReturn(self: *const WalReplicaProvider, group: u64) bool {
        const entry = self.returnBinding(group) orelse return false;
        return entry.application.format == .native;
    }

    pub fn supportsNativeReturnIdentifiedRows(self: *const WalReplicaProvider, group: u64) bool {
        const binding = self.returnBinding(group) orelse return false;
        return binding.application.format == .native and binding.plan.identified_rows;
    }

    fn returnBinding(self: *const WalReplicaProvider, group: u64) ?returned.Binding {
        for (self.cfg.raft_returns) |binding| {
            if (binding.plan.target_group == group) return binding;
        }
        return null;
    }

    fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        self.base_factory.freeDescriptor(alloc, desc);
    }

    fn persistReady(ptr: *anyopaque, group_id: u64, ready: raft_engine.core.Ready) !void {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse return error.UnknownGroup;
        try state.groupStorage().persistReady(group_id, ready);
    }

    fn beginReady(ptr: *anyopaque, group_id: u64, ready: raft_engine.core.Ready, wake: ?raft_engine.runtime.storage_iface.PersistenceWake) !?raft_engine.runtime.storage_iface.PendingReadyPersistence {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse return error.UnknownGroup;
        return try state.groupStorage().vtable.begin_ready.?(state, group_id, ready, wake);
    }

    fn beginMaintenance(ptr: *anyopaque, group_id: u64, admission: *raft_engine.runtime.storage_iface.PersistenceAdmission, wake: ?raft_engine.runtime.storage_iface.PersistenceWake) !?raft_engine.runtime.storage_iface.PendingReadyPersistence {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse return error.UnknownGroup;
        return try state.groupStorage().vtable.begin_maintenance.?(state, group_id, admission, wake);
    }

    fn beginCompactSnapshot(ptr: *anyopaque, group_id: u64, metadata: raft_engine.core.types.SnapshotMetadata, payload: raft_engine.runtime.storage_iface.SnapshotMaterialization, compact_index: u64, admission: *raft_engine.runtime.storage_iface.PersistenceAdmission, wake: ?raft_engine.runtime.storage_iface.PersistenceWake) !?raft_engine.runtime.storage_iface.PendingReadyPersistence {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse return error.UnknownGroup;
        return try state.groupStorage().vtable.begin_compact_snapshot.?(state, group_id, metadata, payload, compact_index, admission, wake);
    }

    fn persistReadyWithDiagnostics(
        ptr: *anyopaque,
        group_id: u64,
        ready: raft_engine.core.Ready,
        diag: *raft_engine.runtime.storage_iface.ReadyPersistenceDiagnostics,
    ) !void {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse return error.UnknownGroup;
        try state.groupStorage().persistReadyWithDiagnostics(group_id, ready, diag);
    }

    fn compactSnapshot(ptr: *anyopaque, group_id: u64, snapshot: raft_engine.core.types.Snapshot, compact_index: u64) !void {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse return error.UnknownGroup;
        try state.groupStorage().compactSnapshot(group_id, snapshot, compact_index);
    }

    fn compactSnapshotArtifact(
        ptr: *anyopaque,
        group_id: u64,
        metadata: raft_engine.core.types.SnapshotMetadata,
        artifact: raft_engine.runtime.storage_iface.SnapshotArtifact,
        compact_index: u64,
    ) !void {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse return error.UnknownGroup;
        try state.groupStorage().compactSnapshotArtifact(self.alloc, group_id, metadata, artifact, compact_index);
    }

    fn setAppliedIndex(
        ptr: *anyopaque,
        group_id: raft_engine.core.types.GroupId,
        index: raft_engine.core.types.Index,
    ) !void {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse return error.UnknownGroup;
        try state.setAppliedIndex(index);
    }

    fn retireGroup(ptr: *anyopaque, group_id: u64) void {
        const self: *WalReplicaProvider = @ptrCast(@alignCast(ptr));
        const state = self.states.get(group_id) orelse {
            return;
        };
        if (self.cfg.flush_on_deinit) state.flushForShutdown() catch |err| {
            std.log.err("raft WAL replica retirement flush failed group_id={d} error={s}", .{ group_id, @errorName(err) });
        };
        const removed = self.states.fetchRemove(group_id) orelse unreachable;
        if (self.cfg.controlled != null) {
            self.controlled_retired = true;
        } else {
            removed.value.deinit();
            self.alloc.destroy(removed.value);
        }
    }

    fn ensureState(self: *WalReplicaProvider, record: catalog.ReplicaRecord) !*wal_replica_state.WalReplicaState {
        if ((record.bootstrap_mode == .native_raft_return or self.returnBinding(record.group_id) != null) and
            !acceptsRecord(self, record)) return error.ReplicaAdmissionRejected;
        if (self.cfg.controlled) |controlled| {
            if (self.controlled_retired or !controlled.admits(record)) return error.InvalidPrimaryKeyPolicyBinding;
            if (!self.states.contains(record.group_id)) try self.states.put(self.alloc, record.group_id, controlled.state);
            return controlled.state;
        }
        if (self.states.get(record.group_id)) |state| return state;

        const state = try self.alloc.create(wal_replica_state.WalReplicaState);
        errdefer self.alloc.destroy(state);
        state.* = if (self.returnBinding(record.group_id)) |binding| blk: {
            break :blk switch (binding.application.format) {
                .raw => try wal_replica_state.WalReplicaState.initReturning(self.alloc, self.root_dir, record.local_node_id, self.cfg.state, binding.plan, binding.authorized, binding.application),
                .native => try wal_replica_state.WalReplicaState.initReturningImage(self.alloc, self.root_dir, record.local_node_id, self.cfg.state, binding.plan, binding.authorized, binding.application),
            };
        } else blk: {
            var layout = try storage_mod.ReplicaPathLayout.initForLocalNode(self.alloc, self.root_dir, record.group_id, record.local_node_id);
            defer layout.deinit(self.alloc);
            const peer = @import("../transport/managed_snapshot_peer.zig");
            const bootstrap: ?wal_replica_state.WalReplicaState.BootstrapPin = if (record.snapshot_bootstrap) |pin|
                if (peer.isArtifactId(pin.snapshot_id)) .{ .group = record.group_id, .generation = try peer.artifactGeneration(pin.snapshot_id), .from = pin.from_node_id, .term = pin.term } else null
            else
                null;
            var config = self.cfg.state;
            var owner: protection.OwnerBuffer = undefined;
            if (self.cfg.node_wal) |keys| {
                // The snapshot inherits the same stable node identity at open.
                const journal: protection.Journal = .{ .raft = .{
                    .root_incarnation = keys.root_incarnation,
                    .group = record.group_id,
                    .node = record.local_node_id,
                } };
                try journal.bind(&config.wal, &owner, keys.keyring_path, .provision);
            }
            break :blk try wal_replica_state.WalReplicaState.initWithBootstrap(self.alloc, layout, config, bootstrap);
        };
        errdefer state.deinit();

        try self.states.put(self.alloc, record.group_id, state);
        return state;
    }
};

test "wal replica provider wires host through WAL-backed local state" {
    const BaseFactory = struct {
        alloc: std.mem.Allocator,
        dummy_store: *raft_engine.core.MemoryStorage,
        transport_peers: []const u64 = &.{},
        initial_voters: ?[]const u64 = null,

        fn iface(self: *@This()) host.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peer_source = if (self.transport_peers.len > 0) self.transport_peers else &.{record.local_node_id};
            const peers = try self.alloc.dupe(u64, peer_source);
            errdefer self.alloc.free(peers);
            const initial_voters = if (self.initial_voters) |voters| try self.alloc.dupe(u64, voters) else null;
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers,
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.dummy_store.storage(),
                },
                .initial_voters = initial_voters,
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            if (desc.initial_voters) |voters| self.alloc.free(voters);
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-provider", .{tmp.sub_path});
    defer std.testing.allocator.free(root);

    var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer dummy_store.deinit();
    var base_factory = BaseFactory{ .alloc = std.testing.allocator, .dummy_store = &dummy_store };
    {
        var provider = try WalReplicaProvider.init(std.testing.allocator, .{
            .root_dir = root,
            .node_wal = .{ .root_incarnation = 1, .keyring_path = "unopened" },
        }, base_factory.iface());
        defer provider.deinit();
        try std.testing.expect(provider.descriptorFactory().encrypted_wal);
        try std.testing.expect(provider.hasManagedWal(501));
        try std.testing.expect(!provider.hasPolicyBoundWal(501));
    }
    {
        var provider = try WalReplicaProvider.init(std.testing.allocator, .{ .root_dir = root }, base_factory.iface());
        defer provider.deinit();
        const runtime_hooks = provider.runtimeHooks();
        try std.testing.expect(runtime_hooks.group_storage.?.vtable.persist_ready_diagnostics != null);

        var local_host = host.Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{
            .descriptor_factory = provider.descriptorFactory(),
            .runtime_hooks = runtime_hooks,
        });
        defer local_host.deinit();

        _ = try local_host.ensureReplica(.{
            .group_id = 501,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        });
        try local_host.campaignGroup(501);
        _ = try local_host.runRound(1, 1);
        try local_host.propose(501, "wal-backed");
        const persisted_round = try local_host.runRound(1, 1);
        try std.testing.expect(persisted_round.slowest_ready_group.persist_ready_detail.encoded_bytes > 0);
        try std.testing.expect(persisted_round.slowest_ready_group.persist_ready_detail.wal_append_elapsed_ns > 0);
        try std.testing.expect(persisted_round.slowest_ready_group.persist_ready_detail.wal_commit_elapsed_ns > 0);
        try std.testing.expect(persisted_round.slowest_ready_group.persist_ready_detail.wal_physical_commits > 0);
        try std.testing.expect(persisted_round.slowest_ready_group.persist_ready_detail.wal_inner_segment_syncs > 0);
        // The WAL index is synced only when its segment metadata changes.
        // Campaign/bootstrap may initialize it in an earlier Ready; a
        // steady-state proposal correctly persists with only a segment sync.
        try std.testing.expectEqual(@as(u64, 0), persisted_round.slowest_ready_group.persist_ready_detail.wal_post_commit_segment_syncs);
        try std.testing.expectEqual(@as(u64, 0), persisted_round.slowest_ready_group.persist_ready_detail.wal_post_commit_index_syncs);

        const state = provider.stateForGroup(501) orelse return error.MissingState;
        try std.testing.expect((try state.storage().lastIndex()) >= 1);
        var initial_state = try state.storage().initialState(std.testing.allocator);
        defer initial_state.deinit(std.testing.allocator);
        try std.testing.expectEqualSlices(u64, &.{1}, initial_state.conf_state.voters);

        _ = try local_host.ensureReplica(.{
            .group_id = 501,
            .replica_id = 2,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        });
        try local_host.removeReplica(501);
        try std.testing.expect(provider.stateForGroup(501) == null);
        _ = try local_host.ensureReplica(.{
            .group_id = 501,
            .replica_id = 2,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        });
        const replacement = provider.stateForGroup(501) orelse return error.MissingState;
        try std.testing.expect((try replacement.storage().lastIndex()) >= 1);
    }

    {
        var provider = try WalReplicaProvider.init(std.testing.allocator, .{ .root_dir = root }, base_factory.iface());
        defer provider.deinit();

        var local_host = host.Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{
            .descriptor_factory = provider.descriptorFactory(),
            .runtime_hooks = provider.runtimeHooks(),
        });
        defer local_host.deinit();

        _ = try local_host.ensureReplica(.{
            .group_id = 501,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        });

        const state = provider.stateForGroup(501) orelse return error.MissingState;
        try std.testing.expect((try state.storage().lastIndex()) >= 1);
    }

    {
        var relocation_factory = BaseFactory{
            .alloc = std.testing.allocator,
            .dummy_store = &dummy_store,
            .transport_peers = &.{ 1, 2 },
            .initial_voters = &.{1},
        };
        var provider = try WalReplicaProvider.init(std.testing.allocator, .{ .root_dir = root }, relocation_factory.iface());
        defer provider.deinit();
        var local_host = host.Host.init(std.testing.allocator, .{ .local_node_id = 2 }, .{
            .descriptor_factory = provider.descriptorFactory(),
            .runtime_hooks = provider.runtimeHooks(),
        });
        defer local_host.deinit();

        _ = try local_host.ensureReplica(.{
            .group_id = 502,
            .replica_id = 2,
            .local_node_id = 2,
            .bootstrap_mode = .persisted,
        });
        const state = provider.stateForGroup(502) orelse return error.MissingState;
        var initial_state = try state.storage().initialState(std.testing.allocator);
        defer initial_state.deinit(std.testing.allocator);
        try std.testing.expectEqualSlices(u64, &.{1}, initial_state.conf_state.voters);
    }
}
