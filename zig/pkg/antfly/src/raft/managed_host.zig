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
const storage_source_options = @import("storage_source_options");
const control_only_storage_sources = storage_source_options.control_only;
const backups_api = @import("../api/backups.zig");
const common_config = @import("antfly_local_sources").common_config;
const catalog = @import("storage/catalog.zig");
const data_storage = @import("../data/storage/mod.zig");
const data_apply_client = @import("../storage/data_raft_apply_client.zig");
const kernel_owner_abi = @import("kernel_owner_abi");
const kernel_owner_client = @import("../storage/kernel_owner_client.zig");
const host_mod = @import("host.zig");
const leader_runtime = @import("leader_runtime.zig");
const metadata_table_provisioner = if (control_only_storage_sources)
    struct {}
else
    @import("../metadata/table_provisioner.zig");
const metadata_reallocation_request = @import("../metadata/reallocation_request.zig");
const metadata_storage = @import("../metadata/storage/mod.zig");
const metadata_view = @import("metadata_view.zig");
const reconciler = @import("reconciler.zig");
const state_machine = @import("state_machine/mod.zig");
const return_admission = @import("return_admission.zig");
const storage = @import("storage/mod.zig");
const backup_restore = @import("storage/backup_restore.zig");
const background_runtime = @import("antfly_local_sources").storage_background_runtime;
const resource_manager = @import("antfly_local_sources").storage_resource_manager;
const linked_storage = control_only_storage_sources;
pub const DataApplyStore = if (linked_storage) data_apply_client.RaftApplyStore else data_storage.RaftApplyStore;
pub const DataApplyStoreConfig = if (linked_storage) data_apply_client.RaftApplyStoreConfig else data_storage.RaftApplyStoreConfig;

pub const ManagedHostConfig = struct {
    host: host_mod.HostConfig,
    wal_replica_state: storage.WalReplicaStateConfig = .{},
    wal_flush_on_deinit: bool = true,
    restore_open_options: backups_api.OpenOptions = .{},
};

pub const ManagedHostDeps = struct {
    native_snapshot_delegate: ?@import("../replication/native_snapshot_delegate.zig").Delegate = null,
    host: host_mod.HostDeps = .{},
    metadata_snapshot_builder: ?state_machine.SnapshotBuilder = null,
    data_snapshot_builder: ?state_machine.SnapshotBuilder = null,
    leader_observer: ?leader_runtime.LeaderObserver = null,
    read_state_observer: ?state_machine.ReadStateObserver = null,
    data_apply_storage_context: ?*anyopaque = null,
    raft_returns: []const return_admission.Binding = &.{},
    native_raft_returns: []const return_admission.NativeAuthorization = &.{},
};

pub const ManagedHttpHostConfig = struct {
    http: host_mod.HttpHostConfig,
    wal_replica_state: storage.WalReplicaStateConfig = .{},
    wal_flush_on_deinit: bool = true,
    replica_apply_store_no_sync: bool = false,
    restore_open_options: backups_api.OpenOptions = .{},
};

pub const ManagedHttpHostDeps = struct {
    native_snapshot_delegate: ?@import("../replication/native_snapshot_delegate.zig").Delegate = null,
    http: host_mod.HttpHostDeps = .{},
    metadata_snapshot_builder: ?state_machine.SnapshotBuilder = null,
    data_snapshot_builder: ?state_machine.SnapshotBuilder = null,
    leader_observer: ?leader_runtime.LeaderObserver = null,
    read_state_observer: ?state_machine.ReadStateObserver = null,
    data_apply_storage_context: ?*anyopaque = null,
    data_apply_protection: ?DataApplyProtection = null,
    raft_returns: []const return_admission.Binding = &.{},
    native_raft_returns: []const return_admission.NativeAuthorization = &.{},
};

pub const DataApplyProtection = struct {
    raft_directory: bool,
    node_wal: ?storage.wal_provider.NodeWalProtection = null,
    keyring_path: ?[]const u8,
    transfer: @import("antfly_local_sources").common_config.primary_key_policy.SnapshotKeyring,
};

pub const ManagedSyncResult = struct {
    reconcile: reconciler.ReconcileResult,
    runtime: raft_engine.runtime.multi_raft.HostRound,
};

fn controlledMembershipChangeAllowed(_: *anyopaque, _: u64, _: []const u64, _: []const u64) bool {
    // Dedicated storage-only placements cannot authorize a Raft reconfiguration.
    return false;
}

fn metadataMembershipChangePermit(store: *metadata_storage.RaftApplyStore) reconciler.MembershipChangePermit {
    return .{
        .ptr = store,
        .vtable = &.{ .allows = metadataMembershipChangeAllowed },
    };
}

fn metadataMembershipChangeAllowed(
    ptr: *anyopaque,
    group_id: u64,
    voter_node_ids: []const u64,
    learner_node_ids: []const u64,
) bool {
    _ = voter_node_ids;
    _ = learner_node_ids;
    const store: *metadata_storage.RaftApplyStore = @ptrCast(@alignCast(ptr));
    const request = store.getReallocationRequest(group_id) catch return false;
    return reallocationRequestAllowsMembershipChange(request);
}

fn reallocationRequestAllowsMembershipChange(
    request: ?metadata_reallocation_request.ReallocationRequestRecord,
) bool {
    // A member can restart into an older binary after admission, so even an
    // otherwise idempotent membership proposal is unsafe while the replicated
    // request is active. Clearing that request is the only release signal.
    return request == null;
}

test "metadata membership changes remain fenced for the lifetime of a reallocation request" {
    const protected = [_]u64{ 1, 2, 3 };
    const request: metadata_reallocation_request.ReallocationRequestRecord = .{
        .request_id = 7,
        .requested_at_ms = 11,
        .barrier_protocol_version = metadata_reallocation_request.barrier_protocol_version,
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .protected_metadata_member_count = protected.len,
        .protected_metadata_membership_fingerprint = metadata_reallocation_request.membershipFingerprint(&protected),
    };
    try std.testing.expect(!reallocationRequestAllowsMembershipChange(request));
    try std.testing.expect(!reallocationRequestAllowsMembershipChange(.{
        .request_id = 7,
        .requested_at_ms = 11,
    }));
    try std.testing.expect(reallocationRequestAllowsMembershipChange(null));
}

pub const ManagedHost = struct {
    alloc: std.mem.Allocator,
    view: *metadata_view.MetadataView,
    host: *host_mod.Host,
    owned_backup_restore_bootstrapper: ?*ReplicaBackupRestoreBootstrapper = null,
    owned_replica_catalog: ?*storage.FileReplicaCatalog = null,
    owned_file_replica_provider: ?*storage.PersistentReplicaProvider = null,
    owned_wal_replica_provider: ?*storage.WalReplicaProvider = null,
    owned_metadata_store: ?*metadata_storage.RaftApplyStore = null,
    owned_data_store: ?*DataApplyStore = null,
    owned_metadata_state_machine: ?*state_machine.MetadataStateMachine = null,
    owned_data_state_machine: ?*state_machine.DataStateMachine = null,
    owned_routed_state_machine: ?*state_machine.RoutedStateMachine = null,
    owned_leadership_tracker: ?*leader_runtime.LeadershipTracker = null,
    reconciler_loop: reconciler.Reconciler,

    pub fn init(alloc: std.mem.Allocator, cfg: ManagedHostConfig, deps: ManagedHostDeps) !ManagedHost {
        return initStorage(false, alloc, cfg, deps, null);
    }

    pub fn initControlled(alloc: std.mem.Allocator, io: std.Io, runtime: raft_engine.runtime.RuntimeConfig, root: []const u8, factory: host_mod.ReplicaDescriptorFactory, replica: *@import("../data/managed_replica.zig").Replica) !ManagedHost {
        return initControlledWithTransport(alloc, io, runtime, root, factory, replica, null, null, null);
    }

    pub fn initControlledWithTransport(alloc: std.mem.Allocator, io: std.Io, runtime: raft_engine.runtime.RuntimeConfig, root: []const u8, factory: host_mod.ReplicaDescriptorFactory, replica: *@import("../data/managed_replica.zig").Replica, transport: ?raft_engine.runtime.transport_iface.Transport, snapshot_transport: ?raft_engine.runtime.SnapshotTransport, observer: ?state_machine.ReadStateObserver) !ManagedHost {
        try replica.placement.requireStorageOnly();
        const needs_transport = if (replica.voterIds()) |voters| replica.native_writer == null or voters.len > 1 else false;
        if (needs_transport != (transport != null)) return error.InvalidPrimaryKeyPolicyBinding;
        var controlled_runtime = runtime;
        // Keep every entry after the authenticated seal until publication
        // hands the group to its successor owner.
        if (replica.membership_slot != null) controlled_runtime.applied_log_retained_entries = 0;
        return initStorage(true, alloc, .{ .host = .{
            .metadata_group_id = replica.placement.authority.metadata_group_id,
            .local_node_id = replica.placement.record.local_node_id,
            .runtime = controlled_runtime,
            .replica_root_dir = root,
            .replica_state_backend = .wal,
        } }, .{ .host = .{
            .io = io,
            .descriptor_factory = factory,
            .data_proposal_admission = replica.proposalAdmission(),
            .runtime_hooks = .{ .transport = transport, .snapshot_transport = snapshot_transport },
        }, .read_state_observer = observer }, replica);
    }

    fn initStorage(comptime storage_only: bool, alloc: std.mem.Allocator, cfg: ManagedHostConfig, deps: ManagedHostDeps, controlled: ?*@import("../data/managed_replica.zig").Replica) !ManagedHost {
        const view = try alloc.create(metadata_view.MetadataView);
        errdefer alloc.destroy(view);
        view.* = metadata_view.MetadataView.init(alloc);
        errdefer view.deinit();

        var prepared_deps = try prepareHostDeps(
            storage_only,
            alloc,
            cfg.host,
            cfg.wal_replica_state,
            cfg.wal_flush_on_deinit,
            false,
            null,
            cfg.restore_open_options,
            deps.host,
            deps.metadata_snapshot_builder,
            deps.data_snapshot_builder,
            deps.read_state_observer,
            deps.data_apply_storage_context,
            null,
            deps.native_snapshot_delegate,
            controlled,
            deps.raft_returns,
            deps.native_raft_returns,
        );
        errdefer prepared_deps.deinit(alloc);

        const host = try alloc.create(host_mod.Host);
        errdefer alloc.destroy(host);
        var host_deps = prepared_deps.host;
        host_deps.peer_resolver = view.peerResolver();
        host.* = host_mod.Host.init(alloc, cfg.host, host_deps);
        host.storage_only = storage_only;
        if (controlled) |replica| {
            if (replica.voterIds() != null) host.controlled_cohort = replica;
        }
        errdefer host.deinit();
        if (host_deps.replica_catalog != null) _ = try host.restoreReplicasFromCatalog(alloc);

        const owned_leadership_tracker = if (deps.leader_observer) |observer| blk: {
            const tracker = try alloc.create(leader_runtime.LeadershipTracker);
            tracker.* = leader_runtime.LeadershipTracker.init(alloc, cfg.host.local_node_id, observer);
            break :blk tracker;
        } else null;

        return .{
            .alloc = alloc,
            .view = view,
            .host = host,
            .owned_backup_restore_bootstrapper = prepared_deps.owned_backup_restore_bootstrapper,
            .owned_replica_catalog = prepared_deps.owned_replica_catalog,
            .owned_file_replica_provider = prepared_deps.owned_file_replica_provider,
            .owned_wal_replica_provider = prepared_deps.owned_wal_replica_provider,
            .owned_metadata_store = prepared_deps.owned_metadata_store,
            .owned_data_store = prepared_deps.owned_data_store,
            .owned_metadata_state_machine = prepared_deps.owned_metadata_state_machine,
            .owned_data_state_machine = prepared_deps.owned_data_state_machine,
            .owned_routed_state_machine = prepared_deps.owned_routed_state_machine,
            .owned_leadership_tracker = owned_leadership_tracker,
            .reconciler_loop = .{
                .alloc = alloc,
                .host = host,
                .provider = view.placementProvider(),
                .membership_change_permit = if (storage_only)
                    .{ .ptr = controlled.?, .vtable = &.{ .allows = controlledMembershipChangeAllowed } }
                else if (prepared_deps.owned_metadata_store) |store|
                    metadataMembershipChangePermit(store)
                else
                    null,
            },
        };
    }

    pub fn deinit(self: *ManagedHost) void {
        if (self.owned_leadership_tracker) |tracker| {
            _ = tracker.releaseAll() catch 0;
        }
        self.reconciler_loop.deinit();
        self.host.deinit();
        self.alloc.destroy(self.host);
        if (self.owned_backup_restore_bootstrapper) |bootstrapper| {
            bootstrapper.deinit(self.alloc);
            self.alloc.destroy(bootstrapper);
        }
        if (self.owned_file_replica_provider) |provider| {
            provider.deinit();
            self.alloc.destroy(provider);
        }
        if (self.owned_wal_replica_provider) |provider| {
            provider.deinit();
            self.alloc.destroy(provider);
        }
        if (self.owned_data_store) |store| {
            store.deinit();
            self.alloc.destroy(store);
        }
        if (self.owned_metadata_store) |store| {
            store.deinit();
            self.alloc.destroy(store);
        }
        if (self.owned_routed_state_machine) |sm| self.alloc.destroy(sm);
        if (self.owned_data_state_machine) |sm| self.alloc.destroy(sm);
        if (self.owned_metadata_state_machine) |sm| self.alloc.destroy(sm);
        if (self.owned_leadership_tracker) |tracker| {
            tracker.deinit();
            self.alloc.destroy(tracker);
        }
        if (self.owned_replica_catalog) |replica_catalog| {
            replica_catalog.deinit();
            self.alloc.destroy(replica_catalog);
        }
        self.view.deinit();
        self.alloc.destroy(self.view);
        self.* = undefined;
    }

    pub fn apply(self: *ManagedHost, update: metadata_view.MetadataUpdate) !void {
        if (self.host.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        try self.view.apply(update);
        try self.applyRuntimeUpdate(update);
    }

    pub fn reconcileOnce(self: *ManagedHost) !reconciler.ReconcileResult {
        return try self.reconciler_loop.reconcileOnce();
    }

    pub fn prepareReconcile(self: *ManagedHost) !reconciler.PreparedReconcile {
        return try self.reconciler_loop.prepare();
    }

    pub fn prepareLiveConvergence(
        self: *ManagedHost,
        intents: []const reconciler.PlacementIntent,
    ) !reconciler.PreparedLiveConvergence {
        return try self.reconciler_loop.prepareLiveConvergence(intents);
    }

    pub fn reconcileMembershipOnly(
        self: *ManagedHost,
        intents: []const reconciler.PlacementIntent,
    ) !reconciler.ReconcileResult {
        return try self.reconciler_loop.reconcileMembershipOnly(intents);
    }

    pub fn reconcileMembershipInto(
        self: *ManagedHost,
        intents: []const reconciler.PlacementIntent,
        result: *reconciler.ReconcileResult,
    ) !void {
        try self.reconciler_loop.reconcileMembershipInto(intents, result);
    }

    pub fn finishLiveConvergence(
        self: *ManagedHost,
        result: reconciler.ReconcileResult,
    ) void {
        self.reconciler_loop.finishLiveConvergence(result);
    }

    pub fn membershipStatus(self: *const ManagedHost, group_id: u64) ?reconciler.MembershipConvergence {
        return self.reconciler_loop.membershipStatus(group_id);
    }

    pub fn routeStatus(self: *const ManagedHost, group_id: u64) ?reconciler.RouteConvergence {
        return self.reconciler_loop.routeStatus(group_id);
    }

    pub fn routeDiagnostics(
        self: *const ManagedHost,
        group_id: u64,
    ) ?reconciler.RouteConvergenceDiagnostics {
        return self.reconciler_loop.routeDiagnostics(group_id);
    }

    pub fn failureDiagnostics(self: *const ManagedHost, group_id: u64) ?reconciler.ReconcileFailure {
        return self.reconciler_loop.failureDiagnostics(group_id);
    }

    pub fn replicaAdmissionConflict(
        self: *ManagedHost,
        group_id: u64,
    ) ?raft_engine.runtime.group.ReplicaAdmissionConflict {
        return self.host.replicaAdmissionConflict(group_id);
    }

    pub fn replacePlacementIntents(self: *ManagedHost, intents: []const reconciler.PlacementIntent) !void {
        if (self.host.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        try self.view.replaceReplicaIntents(intents);
    }

    pub fn applyBatch(self: *ManagedHost, updates: []const metadata_view.MetadataUpdate) !void {
        for (updates) |update| try self.apply(update);
    }

    pub fn applyAndReconcile(self: *ManagedHost, updates: []const metadata_view.MetadataUpdate) !reconciler.ReconcileResult {
        try self.applyBatch(updates);
        return try self.reconcileOnce();
    }

    pub fn runRound(self: *ManagedHost, max_tick_groups: usize, max_ready_steps: usize) !raft_engine.runtime.multi_raft.HostRound {
        const round = try self.host.runRound(max_tick_groups, max_ready_steps);
        _ = try self.pollLeadership();
        return round;
    }

    pub fn runRoundBounded(
        self: *ManagedHost,
        max_inbound_messages: usize,
        max_tick_groups: usize,
        max_ready_steps: usize,
    ) !raft_engine.runtime.multi_raft.HostRound {
        const round = try self.host.runRoundBounded(max_inbound_messages, max_tick_groups, max_ready_steps);
        _ = try self.pollLeadership();
        return round;
    }

    pub fn runProgressRoundBounded(
        self: *ManagedHost,
        max_inbound_messages: usize,
        max_ready_steps: usize,
    ) !raft_engine.runtime.multi_raft.HostRound {
        const round = try self.host.runProgressRoundBounded(max_inbound_messages, max_ready_steps);
        _ = try self.pollLeadership();
        return round;
    }

    pub fn status(self: *ManagedHost, group_id: u64) host_mod.HostedReplicaStatus {
        return self.host.status(group_id);
    }

    pub fn quarantineStatus(self: *const ManagedHost, group_id: u64) ?raft_engine.runtime.GroupQuarantine {
        return self.host.quarantineStatus(group_id);
    }

    pub fn listQuarantines(
        self: *const ManagedHost,
        alloc: std.mem.Allocator,
    ) ![]raft_engine.runtime.multi_raft.GroupQuarantineStatus {
        return try self.host.listQuarantines(alloc);
    }

    pub fn resumeQuarantinedGroup(
        self: *ManagedHost,
        group_id: u64,
        options: raft_engine.runtime.multi_raft.ResumeQuarantineOptions,
    ) !void {
        try self.host.resumeQuarantinedGroup(group_id, options);
    }

    pub fn bootstrapStatus(self: *const ManagedHost, group_id: u64) ?host_mod.BootstrapStatus {
        return self.host.bootstrapStatus(group_id);
    }

    pub fn listBootstrapStatuses(self: *const ManagedHost, alloc: std.mem.Allocator) ![]host_mod.BootstrapStatus {
        return try self.host.listBootstrapStatuses(alloc);
    }

    pub fn syncOnce(
        self: *ManagedHost,
        updates: []const metadata_view.MetadataUpdate,
        max_tick_groups: usize,
        max_ready_steps: usize,
    ) !ManagedSyncResult {
        const reconcile_result = try self.applyAndReconcile(updates);
        const runtime_round = try self.runRound(max_tick_groups, max_ready_steps);
        return .{
            .reconcile = reconcile_result,
            .runtime = runtime_round,
        };
    }

    pub fn syncOnceBounded(
        self: *ManagedHost,
        updates: []const metadata_view.MetadataUpdate,
        max_inbound_messages: usize,
        max_tick_groups: usize,
        max_ready_steps: usize,
    ) !ManagedSyncResult {
        const reconcile_result = try self.applyAndReconcile(updates);
        const runtime_round = try self.runRoundBounded(max_inbound_messages, max_tick_groups, max_ready_steps);
        return .{
            .reconcile = reconcile_result,
            .runtime = runtime_round,
        };
    }

    pub fn syncOnceProgressBounded(
        self: *ManagedHost,
        updates: []const metadata_view.MetadataUpdate,
        max_inbound_messages: usize,
        max_ready_steps: usize,
    ) !ManagedSyncResult {
        const reconcile_result = try self.applyAndReconcile(updates);
        const runtime_round = try self.runProgressRoundBounded(max_inbound_messages, max_ready_steps);
        return .{
            .reconcile = reconcile_result,
            .runtime = runtime_round,
        };
    }

    pub fn pollLeadership(self: *ManagedHost) !usize {
        if (self.owned_leadership_tracker) |tracker| {
            return try tracker.pollHost(self.host);
        }
        return 0;
    }

    fn applyRuntimeUpdate(self: *ManagedHost, update: metadata_view.MetadataUpdate) !void {
        switch (update) {
            .replica_intent => {},
            .peer_route => |route| switch (route) {
                .upsert => |record| {
                    _ = try self.host.upsertResolvedPeerEndpoints(record.group_id, record.node_id, record.endpoints);
                },
                .remove => |record| {
                    _ = try self.host.removePeerRoute(record.group_id, record.node_id);
                },
            },
            .transition => {},
        }
    }
};

pub const ManagedHttpHost = struct {
    alloc: std.mem.Allocator,
    view: *metadata_view.MetadataView,
    http_host: *host_mod.HttpHost,
    owned_backup_restore_bootstrapper: ?*ReplicaBackupRestoreBootstrapper = null,
    owned_replica_catalog: ?*storage.FileReplicaCatalog = null,
    owned_file_replica_provider: ?*storage.PersistentReplicaProvider = null,
    owned_wal_replica_provider: ?*storage.WalReplicaProvider = null,
    owned_metadata_store: ?*metadata_storage.RaftApplyStore = null,
    owned_data_store: ?*DataApplyStore = null,
    owned_metadata_state_machine: ?*state_machine.MetadataStateMachine = null,
    owned_data_state_machine: ?*state_machine.DataStateMachine = null,
    owned_routed_state_machine: ?*state_machine.RoutedStateMachine = null,
    owned_leadership_tracker: ?*leader_runtime.LeadershipTracker = null,
    reconciler_loop: reconciler.Reconciler,

    pub fn init(alloc: std.mem.Allocator, cfg: ManagedHttpHostConfig, deps: ManagedHttpHostDeps) !ManagedHttpHost {
        const view = try alloc.create(metadata_view.MetadataView);
        errdefer alloc.destroy(view);
        view.* = metadata_view.MetadataView.init(alloc);
        errdefer view.deinit();

        var journal = cfg.wal_replica_state;
        journal.max_directory_transfer_bytes = @min(
            journal.max_directory_transfer_bytes,
            cfg.http.max_snapshot_bytes,
            cfg.http.transport.snapshot.max_snapshot_bytes,
            cfg.http.host.runtime.max_pending_snapshot_bytes,
            cfg.http.host.max_pending_inbound_snapshot_bytes,
        );
        var prepared_deps = try prepareHostDeps(
            false,
            alloc,
            cfg.http.host,
            journal,
            cfg.wal_flush_on_deinit,
            cfg.replica_apply_store_no_sync,
            deps.http.backend_runtime,
            cfg.restore_open_options,
            deps.http.host,
            deps.metadata_snapshot_builder,
            deps.data_snapshot_builder,
            deps.read_state_observer,
            deps.data_apply_storage_context,
            deps.data_apply_protection,
            deps.native_snapshot_delegate,
            null,
            deps.raft_returns,
            deps.native_raft_returns,
        );
        errdefer prepared_deps.deinit(alloc);

        const http_host = try alloc.create(host_mod.HttpHost);
        errdefer alloc.destroy(http_host);
        var http_deps = deps.http;
        http_deps.host = prepared_deps.host;
        http_deps.host.peer_resolver = view.peerResolver();
        http_host.* = try host_mod.HttpHost.init(alloc, cfg.http, http_deps);
        errdefer http_host.deinit();
        if (http_deps.host.replica_catalog != null) _ = try http_host.host.restoreReplicasFromCatalog(alloc);

        const owned_leadership_tracker = if (deps.leader_observer) |observer| blk: {
            const tracker = try alloc.create(leader_runtime.LeadershipTracker);
            tracker.* = leader_runtime.LeadershipTracker.init(alloc, cfg.http.host.local_node_id, observer);
            break :blk tracker;
        } else null;

        return .{
            .alloc = alloc,
            .view = view,
            .http_host = http_host,
            .owned_backup_restore_bootstrapper = prepared_deps.owned_backup_restore_bootstrapper,
            .owned_replica_catalog = prepared_deps.owned_replica_catalog,
            .owned_file_replica_provider = prepared_deps.owned_file_replica_provider,
            .owned_wal_replica_provider = prepared_deps.owned_wal_replica_provider,
            .owned_metadata_store = prepared_deps.owned_metadata_store,
            .owned_data_store = prepared_deps.owned_data_store,
            .owned_metadata_state_machine = prepared_deps.owned_metadata_state_machine,
            .owned_data_state_machine = prepared_deps.owned_data_state_machine,
            .owned_routed_state_machine = prepared_deps.owned_routed_state_machine,
            .owned_leadership_tracker = owned_leadership_tracker,
            .reconciler_loop = .{
                .alloc = alloc,
                .host = http_host.host,
                .provider = view.placementProvider(),
                .membership_change_permit = if (prepared_deps.owned_metadata_store) |store|
                    metadataMembershipChangePermit(store)
                else
                    null,
            },
        };
    }

    pub fn deinit(self: *ManagedHttpHost) void {
        if (self.owned_leadership_tracker) |tracker| {
            _ = tracker.releaseAll() catch 0;
        }
        self.reconciler_loop.deinit();
        self.http_host.deinit();
        self.alloc.destroy(self.http_host);
        if (self.owned_backup_restore_bootstrapper) |bootstrapper| {
            bootstrapper.deinit(self.alloc);
            self.alloc.destroy(bootstrapper);
        }
        if (self.owned_file_replica_provider) |provider| {
            provider.deinit();
            self.alloc.destroy(provider);
        }
        if (self.owned_wal_replica_provider) |provider| {
            provider.deinit();
            self.alloc.destroy(provider);
        }
        if (self.owned_data_store) |store| {
            store.deinit();
            self.alloc.destroy(store);
        }
        if (self.owned_metadata_store) |store| {
            store.deinit();
            self.alloc.destroy(store);
        }
        if (self.owned_routed_state_machine) |sm| self.alloc.destroy(sm);
        if (self.owned_data_state_machine) |sm| self.alloc.destroy(sm);
        if (self.owned_metadata_state_machine) |sm| self.alloc.destroy(sm);
        if (self.owned_leadership_tracker) |tracker| {
            tracker.deinit();
            self.alloc.destroy(tracker);
        }
        if (self.owned_replica_catalog) |replica_catalog| {
            replica_catalog.deinit();
            self.alloc.destroy(replica_catalog);
        }
        self.view.deinit();
        self.alloc.destroy(self.view);
        self.* = undefined;
    }

    pub fn start(self: *ManagedHttpHost) !void {
        try self.http_host.start();
    }

    pub fn stop(self: *ManagedHttpHost) void {
        self.http_host.stop();
    }

    pub fn beginTransportShutdown(self: *ManagedHttpHost) void {
        self.http_host.beginTransportShutdown();
    }

    pub fn baseUri(self: *ManagedHttpHost, alloc: std.mem.Allocator) ![]u8 {
        return try self.http_host.baseUri(alloc);
    }

    pub fn apply(self: *ManagedHttpHost, update: metadata_view.MetadataUpdate) !void {
        try self.view.apply(update);
        try self.applyRuntimeUpdate(update);
    }

    pub fn reconcileOnce(self: *ManagedHttpHost) !reconciler.ReconcileResult {
        return try self.reconciler_loop.reconcileOnce();
    }

    pub fn prepareReconcile(self: *ManagedHttpHost) !reconciler.PreparedReconcile {
        return try self.reconciler_loop.prepare();
    }

    pub fn prepareLiveConvergence(
        self: *ManagedHttpHost,
        intents: []const reconciler.PlacementIntent,
    ) !reconciler.PreparedLiveConvergence {
        return try self.reconciler_loop.prepareLiveConvergence(intents);
    }

    pub fn reconcileMembershipOnly(
        self: *ManagedHttpHost,
        intents: []const reconciler.PlacementIntent,
    ) !reconciler.ReconcileResult {
        return try self.reconciler_loop.reconcileMembershipOnly(intents);
    }

    pub fn reconcileMembershipInto(
        self: *ManagedHttpHost,
        intents: []const reconciler.PlacementIntent,
        result: *reconciler.ReconcileResult,
    ) !void {
        try self.reconciler_loop.reconcileMembershipInto(intents, result);
    }

    pub fn finishLiveConvergence(
        self: *ManagedHttpHost,
        result: reconciler.ReconcileResult,
    ) void {
        self.reconciler_loop.finishLiveConvergence(result);
    }

    pub fn membershipStatus(self: *const ManagedHttpHost, group_id: u64) ?reconciler.MembershipConvergence {
        return self.reconciler_loop.membershipStatus(group_id);
    }

    pub fn routeStatus(self: *const ManagedHttpHost, group_id: u64) ?reconciler.RouteConvergence {
        return self.reconciler_loop.routeStatus(group_id);
    }

    pub fn routeDiagnostics(
        self: *const ManagedHttpHost,
        group_id: u64,
    ) ?reconciler.RouteConvergenceDiagnostics {
        return self.reconciler_loop.routeDiagnostics(group_id);
    }

    pub fn failureDiagnostics(self: *const ManagedHttpHost, group_id: u64) ?reconciler.ReconcileFailure {
        return self.reconciler_loop.failureDiagnostics(group_id);
    }

    pub fn replicaAdmissionConflict(
        self: *ManagedHttpHost,
        group_id: u64,
    ) ?raft_engine.runtime.group.ReplicaAdmissionConflict {
        return self.http_host.host.replicaAdmissionConflict(group_id);
    }

    pub fn replacePlacementIntents(self: *ManagedHttpHost, intents: []const reconciler.PlacementIntent) !void {
        try self.view.replaceReplicaIntents(intents);
    }

    pub fn attachDataApplyStoreResourceManager(self: *ManagedHttpHost, manager: *resource_manager.ResourceManager) !void {
        if (comptime linked_storage) return;
        const store = self.owned_data_store orelse return;
        try store.attachResourceManager(manager);
    }

    pub fn retainDataApplyGroups(self: *ManagedHttpHost, group_ids: []const u64) !void {
        const store = self.owned_data_store orelse return;
        try store.retainActiveGroups(group_ids);
    }

    pub fn beginDataApplyGroupTransition(
        self: *ManagedHttpHost,
        group_ids: []const u64,
    ) !?DataApplyStore.ActiveGroupTransition {
        const store = self.owned_data_store orelse return null;
        return try store.beginActiveGroupTransition(group_ids);
    }

    pub fn applyBatch(self: *ManagedHttpHost, updates: []const metadata_view.MetadataUpdate) !void {
        for (updates) |update| try self.apply(update);
    }

    pub fn applyAndReconcile(self: *ManagedHttpHost, updates: []const metadata_view.MetadataUpdate) !reconciler.ReconcileResult {
        try self.applyBatch(updates);
        return try self.reconcileOnce();
    }

    pub fn runRound(self: *ManagedHttpHost, max_tick_groups: usize, max_ready_steps: usize) !raft_engine.runtime.multi_raft.HostRound {
        const round = try self.http_host.runRound(max_tick_groups, max_ready_steps);
        _ = try self.pollLeadership();
        return round;
    }

    pub fn runRoundBounded(
        self: *ManagedHttpHost,
        max_inbound_messages: usize,
        max_tick_groups: usize,
        max_ready_steps: usize,
    ) !raft_engine.runtime.multi_raft.HostRound {
        const round = try self.http_host.runRoundBounded(max_inbound_messages, max_tick_groups, max_ready_steps);
        _ = try self.pollLeadership();
        return round;
    }

    pub fn runProgressRoundBounded(
        self: *ManagedHttpHost,
        max_inbound_messages: usize,
        max_ready_steps: usize,
    ) !raft_engine.runtime.multi_raft.HostRound {
        const round = try self.http_host.runProgressRoundBounded(max_inbound_messages, max_ready_steps);
        _ = try self.pollLeadership();
        return round;
    }

    pub fn status(self: *ManagedHttpHost, group_id: u64) host_mod.HostedReplicaStatus {
        return self.http_host.status(group_id);
    }

    pub fn quarantineStatus(self: *const ManagedHttpHost, group_id: u64) ?raft_engine.runtime.GroupQuarantine {
        return self.http_host.quarantineStatus(group_id);
    }

    pub fn listQuarantines(
        self: *const ManagedHttpHost,
        alloc: std.mem.Allocator,
    ) ![]raft_engine.runtime.multi_raft.GroupQuarantineStatus {
        return try self.http_host.listQuarantines(alloc);
    }

    pub fn resumeQuarantinedGroup(
        self: *ManagedHttpHost,
        group_id: u64,
        options: raft_engine.runtime.multi_raft.ResumeQuarantineOptions,
    ) !void {
        try self.http_host.resumeQuarantinedGroup(group_id, options);
    }

    pub fn bootstrapStatus(self: *const ManagedHttpHost, group_id: u64) ?host_mod.BootstrapStatus {
        return self.http_host.bootstrapStatus(group_id);
    }

    pub fn listBootstrapStatuses(self: *const ManagedHttpHost, alloc: std.mem.Allocator) ![]host_mod.BootstrapStatus {
        return try self.http_host.listBootstrapStatuses(alloc);
    }

    pub fn syncOnce(
        self: *ManagedHttpHost,
        updates: []const metadata_view.MetadataUpdate,
        max_tick_groups: usize,
        max_ready_steps: usize,
    ) !ManagedSyncResult {
        const reconcile_result = try self.applyAndReconcile(updates);
        const runtime_round = try self.runRound(max_tick_groups, max_ready_steps);
        return .{
            .reconcile = reconcile_result,
            .runtime = runtime_round,
        };
    }

    pub fn syncOnceBounded(
        self: *ManagedHttpHost,
        updates: []const metadata_view.MetadataUpdate,
        max_inbound_messages: usize,
        max_tick_groups: usize,
        max_ready_steps: usize,
    ) !ManagedSyncResult {
        const reconcile_result = try self.applyAndReconcile(updates);
        const runtime_round = try self.runRoundBounded(max_inbound_messages, max_tick_groups, max_ready_steps);
        return .{
            .reconcile = reconcile_result,
            .runtime = runtime_round,
        };
    }

    pub fn syncOnceProgressBounded(
        self: *ManagedHttpHost,
        updates: []const metadata_view.MetadataUpdate,
        max_inbound_messages: usize,
        max_ready_steps: usize,
    ) !ManagedSyncResult {
        const reconcile_result = try self.applyAndReconcile(updates);
        const runtime_round = try self.runProgressRoundBounded(max_inbound_messages, max_ready_steps);
        return .{
            .reconcile = reconcile_result,
            .runtime = runtime_round,
        };
    }

    pub fn pollLeadership(self: *ManagedHttpHost) !usize {
        if (self.owned_leadership_tracker) |tracker| {
            return try tracker.pollHttpHost(self.http_host);
        }
        return 0;
    }

    fn applyRuntimeUpdate(self: *ManagedHttpHost, update: metadata_view.MetadataUpdate) !void {
        switch (update) {
            .replica_intent => {},
            .peer_route => |route| switch (route) {
                .upsert => |record| {
                    _ = try self.http_host.upsertResolvedPeerEndpoints(record.group_id, record.node_id, record.endpoints);
                },
                .remove => |record| {
                    _ = try self.http_host.removePeerRoute(record.group_id, record.node_id);
                },
            },
            .transition => {},
        }
    }
};

pub fn dataApplySnapshotBuilder(store: *DataApplyStore) state_machine.SnapshotBuilder {
    return dataApplySnapshotBuilderWithHistory(store, .prune);
}

pub fn dataApplySnapshotBuilderWithHistory(store: *DataApplyStore, comptime history: data_apply_client.RaftApplyStore.SnapshotSourceHistory) state_machine.SnapshotBuilder {
    return if (comptime linked_storage)
        (DataApplySnapshotBuilder(history){ .store = store }).builder()
    else
        store.snapshotBuilderWithHistory(if (history == .prune) .prune else .retain);
}

fn DataApplySnapshotBuilder(comptime history: data_apply_client.RaftApplyStore.SnapshotSourceHistory) type {
    return struct {
        store: *data_apply_client.RaftApplyStore,

        fn builder(self: @This()) state_machine.SnapshotBuilder {
            return .{
                .ptr = self.store,
                .vtable = &.{
                    .build_snapshot = buildSnapshot,
                    .prepare_snapshot = prepareSnapshot,
                    .snapshot_compacted = if (history == .prune) data_apply_client.RaftApplyStore.snapshotCompacted else null,
                    .install_snapshot = installSnapshot,
                    .apply_batch = applyBatch,
                    .requires_apply_delegate = requiresApplyDelegate,
                },
            };
        }

        fn requiresApplyDelegate(ptr: *anyopaque) bool {
            const store: *data_apply_client.RaftApplyStore = @ptrCast(@alignCast(ptr));
            return store.native_source_delegate;
        }

        fn buildSnapshot(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
            const store: *data_apply_client.RaftApplyStore = @ptrCast(@alignCast(ptr));
            return try store.buildSnapshot(alloc, group_id);
        }

        fn prepareSnapshot(
            ptr: *anyopaque,
            group_id: u64,
            applied_index: u64,
        ) !?raft_engine.runtime.storage_iface.SnapshotSource {
            const store: *data_apply_client.RaftApplyStore = @ptrCast(@alignCast(ptr));
            var prepared = (try store.prepareSnapshotWithHistory(group_id, applied_index, history)) orelse return null;
            errdefer prepared.deinit();
            if (prepared.requiresNative()) {
                const delegate = store.native_snapshot_delegate orelse return error.NativeSnapshotRequired;
                const capture = try delegate.capture(delegate.ptr, group_id, applied_index);
                errdefer kernel_owner_abi.antfly_storage_snapshot_capture_destroy(capture);
                try prepared.attachNative(capture);
            }
            const source = try std.heap.page_allocator.create(DataApplyPreparedSnapshotSource);
            source.* = .{ .prepared = prepared };
            return source.source();
        }

        fn installSnapshot(
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            group_id: u64,
            commit_index: u64,
            snapshot: []const u8,
        ) !void {
            const store: *data_apply_client.RaftApplyStore = @ptrCast(@alignCast(ptr));
            const image = try @import("../replication/native_snapshot_delegate.zig").Image.classify(snapshot);
            if (image != .projection) {
                const delegate = store.native_snapshot_delegate orelse return error.NativeSnapshotRequired;
                const install = if (history != .prune) delegate.install_quepaxa orelse delegate.install else delegate.install;
                return install(delegate.ptr, alloc, store.handle.?, group_id, commit_index, snapshot);
            }
            try store.installSnapshot(group_id, commit_index, snapshot);
        }

        fn applyBatch(ptr: *anyopaque, batch: state_machine.ApplyBatch) !void {
            const store: *data_apply_client.RaftApplyStore = @ptrCast(@alignCast(ptr));
            try store.applyBatch(batch.group_id, batch.commit_index, batch.entries_bytes);
        }
    };
}

const DataApplyPreparedSnapshotSource = struct {
    prepared: data_apply_client.RaftApplyStore.PreparedSnapshot,

    fn source(self: *@This()) raft_engine.runtime.storage_iface.SnapshotSource {
        return .{
            .ptr = self,
            .vtable = &.{
                .materialize = materialize,
                .cancel = cancel,
                .deinit = deinit,
            },
        };
    }

    fn materialize(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
    ) !raft_engine.runtime.storage_iface.SnapshotMaterialization {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var file = try self.prepared.materializeFile(alloc);
        errdefer file.deinit(alloc);
        const artifact = try storage.file_snapshot_artifact.FileSnapshotArtifact.createWithApplicationManifest(
            alloc,
            std.Options.debug_io,
            file.path,
            file.size,
            file.application_manifest,
        );
        // The artifact duplicated the path and now owns deletion of the file.
        alloc.free(file.path);
        alloc.free(file.application_manifest);
        file = undefined;
        return .{ .artifact = artifact };
    }

    fn cancel(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.prepared.cancel();
    }

    pub fn deinit(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.prepared.deinit();
        std.heap.page_allocator.destroy(self);
    }
};

const PreparedHostDeps = struct {
    host: host_mod.HostDeps,
    owned_backup_restore_bootstrapper: ?*ReplicaBackupRestoreBootstrapper = null,
    owned_replica_catalog: ?*storage.FileReplicaCatalog = null,
    owned_file_replica_provider: ?*storage.PersistentReplicaProvider = null,
    owned_wal_replica_provider: ?*storage.WalReplicaProvider = null,
    owned_metadata_store: ?*metadata_storage.RaftApplyStore = null,
    owned_data_store: ?*DataApplyStore = null,
    owned_metadata_state_machine: ?*state_machine.MetadataStateMachine = null,
    owned_data_state_machine: ?*state_machine.DataStateMachine = null,
    owned_routed_state_machine: ?*state_machine.RoutedStateMachine = null,

    pub fn deinit(self: *PreparedHostDeps, alloc: std.mem.Allocator) void {
        if (self.owned_backup_restore_bootstrapper) |bootstrapper| {
            bootstrapper.deinit(alloc);
            alloc.destroy(bootstrapper);
        }
        if (self.owned_file_replica_provider) |provider| {
            provider.deinit();
            alloc.destroy(provider);
        }
        if (self.owned_wal_replica_provider) |provider| {
            provider.deinit();
            alloc.destroy(provider);
        }
        if (self.owned_data_store) |store| {
            store.deinit();
            alloc.destroy(store);
        }
        if (self.owned_metadata_store) |store| {
            store.deinit();
            alloc.destroy(store);
        }
        if (self.owned_routed_state_machine) |sm| alloc.destroy(sm);
        if (self.owned_data_state_machine) |sm| alloc.destroy(sm);
        if (self.owned_metadata_state_machine) |sm| alloc.destroy(sm);
        if (self.owned_replica_catalog) |replica_catalog| {
            replica_catalog.deinit();
            alloc.destroy(replica_catalog);
        }
        self.* = undefined;
    }
};

const ReplicaBackupRestoreBootstrapper = struct {
    storage_context: ?*anyopaque = null,
    replica_root_dir: []u8,
    open_options: backups_api.OpenOptions,

    fn init(
        alloc: std.mem.Allocator,
        replica_root_dir: []const u8,
        open_options: backups_api.OpenOptions,
    ) !ReplicaBackupRestoreBootstrapper {
        return .{
            .replica_root_dir = try alloc.dupe(u8, replica_root_dir),
            .open_options = open_options,
        };
    }

    pub fn deinit(self: *ReplicaBackupRestoreBootstrapper, alloc: std.mem.Allocator) void {
        alloc.free(self.replica_root_dir);
        self.* = undefined;
    }

    fn iface(self: *@This()) host_mod.BackupRestoreBootstrapper {
        return .{
            .ptr = self,
            .vtable = &.{
                .prepare_backup_restore = prepareBackupRestore,
            },
        };
    }

    fn prepareBackupRestore(ptr: *anyopaque, record: catalog.ReplicaRecord) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const restore = record.backup_restore_bootstrap orelse return;
        if (comptime control_only_storage_sources) {
            try kernel_owner_client.Snapshot.applyRestoreBootstrap(.{
                .context = self.storage_context,
                .replica_root_dir = kernel_owner_abi.BorrowedBytes.fromSlice(self.replica_root_dir),
                .group_id = record.group_id,
                .destination_table_name = .fromSlice(restore.destination_table_name),
                .destination_table_id = restore.destination_table_id,
                .destination_shard_id = restore.destination_shard_id,
                .destination_range_id = restore.destination_range_id,
                .backup_id = kernel_owner_abi.BorrowedBytes.fromSlice(restore.backup_id),
                .artifact_backup_id = kernel_owner_abi.BorrowedBytes.fromSlice(restore.artifact_backup_id),
                .location = kernel_owner_abi.BorrowedBytes.fromSlice(restore.location),
                .snapshot_path = kernel_owner_abi.BorrowedBytes.fromSlice(restore.snapshot_path),
                .connection = kernel_owner_abi.BorrowedBytes.fromSlice(restore.connection),
                .artifact_size_bytes = restore.artifact_size_bytes,
                .artifact_sha256 = kernel_owner_abi.BorrowedBytes.fromSlice(restore.artifact_sha256),
                .native_manifest_size_bytes = restore.native_manifest_size_bytes,
                .native_manifest_sha256 = kernel_owner_abi.BorrowedBytes.fromSlice(restore.native_manifest_sha256),
                .required_capability = kernel_owner_abi.BorrowedBytes.fromSlice(self.open_options.required_capability),
                .secret_store = self.open_options.secret_store,
                .node_config = self.open_options.node_config,
            });
            return;
        }
        try metadata_table_provisioner.applyBackupRestoreBootstrapWithOptions(
            std.heap.page_allocator,
            self.replica_root_dir,
            record.group_id,
            restore,
            self.open_options,
        );
    }
};

fn prepareHostDeps(
    comptime storage_only: bool,
    alloc: std.mem.Allocator,
    cfg: host_mod.HostConfig,
    wal_replica_state_cfg: storage.WalReplicaStateConfig,
    wal_flush_on_deinit: bool,
    replica_apply_store_no_sync: bool,
    backend_runtime: ?*background_runtime.BackendRuntime,
    restore_open_options: backups_api.OpenOptions,
    base: host_mod.HostDeps,
    metadata_snapshot_builder: ?state_machine.SnapshotBuilder,
    data_snapshot_builder: ?state_machine.SnapshotBuilder,
    read_state_observer: ?state_machine.ReadStateObserver,
    data_apply_storage_context: ?*anyopaque,
    data_apply_protection: ?DataApplyProtection,
    native_snapshot_delegate: ?@import("../replication/native_snapshot_delegate.zig").Delegate,
    controlled: ?*@import("../data/managed_replica.zig").Replica,
    raft_returns: []const return_admission.Binding,
    native_raft_returns: []const return_admission.NativeAuthorization,
) !PreparedHostDeps {
    // The projection can enroll before the first WAL opens. Reject a
    // foreign catalog identity before touching either root.
    if (wal_replica_state_cfg.wal.directory_keyring) |keys| {
        if (try @import("../storage/replica_protection.zig").RaftCatalog.parseJournal(keys.owner)) |catalog_owner| {
            if (storage_only or cfg.replica_state_backend != .wal or cfg.replica_root_dir == null or
                cfg.metadata_group_id != catalog_owner.group or cfg.local_node_id != catalog_owner.node)
                return error.InvalidReplicaEnrollment;
        }
    }
    const protected_directory = if (data_apply_protection) |keys| keys.raft_directory else false;
    if (protected_directory and (!linked_storage or storage_only or cfg.replica_state_backend != .wal or
        cfg.replica_root_dir == null or wal_replica_state_cfg.managed_row_log or
        wal_replica_state_cfg.wal.no_sync or replica_apply_store_no_sync or
        data_apply_storage_context == null or data_apply_protection.?.keyring_path == null or
        base.runtime_hooks.apply_queue != null or base.runtime_hooks.state_machine == null or
        native_snapshot_delegate == null or data_snapshot_builder != null or raft_returns.len != 0))
        return error.InvalidConfiguration;
    if (native_raft_returns.len != 0) {
        if (!linked_storage or cfg.replica_state_backend != .wal or cfg.replica_root_dir == null or
            wal_replica_state_cfg.wal.no_sync or replica_apply_store_no_sync or base.runtime_hooks.apply_queue != null or
            base.runtime_hooks.state_machine == null or native_snapshot_delegate == null or
            data_snapshot_builder != null or raft_returns.len != 0) return error.UnsupportedRaftReturnHost;
        for (native_raft_returns) |entry| {
            try entry.validate();
            if (cfg.metadata_group_id == entry.plan.target_group or
                std.mem.indexOfScalar(u64, entry.plan.target_voters, cfg.local_node_id) == null)
                return error.ConflictingHandoff;
        }
    }
    if (raft_returns.len != 0) {
        try return_admission.validateBindings(raft_returns);
        if (cfg.replica_state_backend != .wal or cfg.replica_root_dir == null or replica_apply_store_no_sync or
            base.runtime_hooks.apply_queue != null)
            return error.UnsupportedRaftReturnHost;
        const builder = data_snapshot_builder orelse return error.MissingRaftReturnApplication;
        for (raft_returns) |binding| {
            if (builder.ptr != binding.application.ptr or cfg.metadata_group_id == binding.plan.target_group)
                return error.WrongHandoffApplication;
            switch (binding.application.format) {
                .raw => if (builder.requiresApplyDelegate() or base.runtime_hooks.state_machine != null)
                    return error.UnsupportedRaftReturnHost,
                .native => if (!linked_storage or !builder.requiresApplyDelegate() or
                    base.runtime_hooks.state_machine == null or native_snapshot_delegate == null)
                    return error.UnsupportedRaftReturnHost,
            }
        }
    }
    var prepared = PreparedHostDeps{ .host = base };
    errdefer prepared.deinit(alloc);
    var effective_metadata_builder = metadata_snapshot_builder;
    var effective_data_builder = data_snapshot_builder;
    var applied_sink: ?state_machine.AppliedIndexSink = null;

    if (cfg.replica_catalog_path) |replica_catalog_path| {
        if (prepared.host.replica_catalog == null) {
            const owned_catalog = try alloc.create(storage.FileReplicaCatalog);
            errdefer alloc.destroy(owned_catalog);
            owned_catalog.* = try storage.FileReplicaCatalog.init(alloc, replica_catalog_path);
            prepared.owned_replica_catalog = owned_catalog;
            prepared.host.replica_catalog = owned_catalog.catalog();
        }
    }

    if (cfg.replica_root_dir) |replica_root_dir| {
        if (!storage_only and prepared.host.backup_restore_bootstrapper == null) {
            const bootstrapper = try alloc.create(ReplicaBackupRestoreBootstrapper);
            errdefer alloc.destroy(bootstrapper);
            bootstrapper.* = try ReplicaBackupRestoreBootstrapper.init(
                alloc,
                replica_root_dir,
                restore_open_options,
            );
            bootstrapper.storage_context = data_apply_storage_context;
            prepared.owned_backup_restore_bootstrapper = bootstrapper;
            prepared.host.backup_restore_bootstrapper = bootstrapper.iface();
        }
        if (!storage_only and effective_metadata_builder == null) {
            const owned_store = try alloc.create(metadata_storage.RaftApplyStore);
            errdefer alloc.destroy(owned_store);
            var options: metadata_storage.RaftApplyStoreConfig = .{
                .root_dir = replica_root_dir,
                .no_sync = replica_apply_store_no_sync,
            };
            if (comptime linked_storage) options.context = data_apply_storage_context;
            owned_store.* = try @import("../metadata/raft_protection.zig").openProjection(alloc, options, wal_replica_state_cfg);
            prepared.owned_metadata_store = owned_store;
            effective_metadata_builder = owned_store.snapshotBuilder();
        }
        if (storage_only) {
            effective_data_builder = controlled.?.projectionBuilder();
        } else if (effective_data_builder == null) {
            const owned_store = try alloc.create(DataApplyStore);
            errdefer alloc.destroy(owned_store);
            owned_store.* = if (comptime linked_storage) blk: {
                const options: data_apply_client.RaftApplyStoreConfig = .{
                    .root_dir = replica_root_dir,
                    .no_sync = replica_apply_store_no_sync,
                    .context = data_apply_storage_context,
                    .native_source_delegate = prepared.host.runtime_hooks.state_machine != null,
                };
                if (data_apply_protection) |keys|
                    break :blk try DataApplyStore.initNodeWithSnapshot(alloc, options, keys.keyring_path, keys.transfer);
                break :blk try DataApplyStore.init(alloc, options);
            } else blk: {
                const options: data_storage.RaftApplyStoreConfig = .{
                    .root_dir = replica_root_dir,
                    .no_sync = replica_apply_store_no_sync,
                    .io = if (backend_runtime) |runtime| runtime.apiIo() else null,
                    .backend_runtime = backend_runtime,
                    .native_source_delegate = prepared.host.runtime_hooks.state_machine != null,
                };
                if (data_apply_protection) |keys|
                    break :blk try DataApplyStore.initNodeWithSnapshot(alloc, options, keys.keyring_path, keys.transfer);
                break :blk try DataApplyStore.init(alloc, options);
            };
            prepared.owned_data_store = owned_store;
            if (comptime linked_storage) owned_store.native_snapshot_delegate = native_snapshot_delegate;
            effective_data_builder = dataApplySnapshotBuilder(owned_store);
        }

        const base_factory = prepared.host.descriptor_factory orelse return error.MissingReplicaDescriptorFactory;
        switch (cfg.replica_state_backend) {
            .file_image => {
                const owned_provider = try alloc.create(storage.PersistentReplicaProvider);
                errdefer alloc.destroy(owned_provider);
                owned_provider.* = try storage.PersistentReplicaProvider.init(alloc, .{
                    .root_dir = replica_root_dir,
                }, base_factory);
                prepared.owned_file_replica_provider = owned_provider;
                prepared.host.descriptor_factory = owned_provider.descriptorFactory();
                prepared.host.runtime_hooks = host_mod.mergeRuntimeHooks(prepared.host.runtime_hooks, owned_provider.runtimeHooks());
                applied_sink = owned_provider.appliedIndexSink();
            },
            .wal => {
                const owned_provider = try alloc.create(storage.WalReplicaProvider);
                errdefer alloc.destroy(owned_provider);
                owned_provider.* = try storage.WalReplicaProvider.init(alloc, .{
                    .root_dir = replica_root_dir,
                    .controlled = if (controlled) |replica| .{
                        .record = replica.placement.record,
                        .state = &replica.wal,
                        .cohort_voters = replica.voterIds(),
                        .recovered_checkpoint = try replica.recoveredCheckpointReceipt(),
                        .validator_context = replica,
                        .validate_recovered_entry = @import("../data/managed_replica.zig").Replica.validateRecoveredEntry,
                        .validate_membership = if (replica.membership_slot == null) null else @import("../data/managed_replica.zig").Replica.validateMembershipStartup,
                    } else null,
                    .node_wal = if (data_apply_protection) |keys| keys.node_wal else null,
                    .directory = if (comptime linked_storage) (if (protected_directory)
                        @import("../replication/native_snapshot_delegate.zig").DirectoryVerifier.init(prepared.owned_data_store.?, cfg.metadata_group_id)
                    else
                        null) else null,
                    .state = wal_replica_state_cfg,
                    .flush_on_deinit = wal_flush_on_deinit,
                    .raft_returns = raft_returns,
                    .native_raft_returns = native_raft_returns,
                    .native_return_application = if (comptime linked_storage) (if (native_raft_returns.len != 0)
                        @import("../data/raft_return_writer.zig").nativeApplication(prepared.owned_data_store.?)
                    else
                        null) else null,
                    .data_proposal_admission = base.data_proposal_admission,
                }, base_factory);
                prepared.owned_wal_replica_provider = owned_provider;
                prepared.host.descriptor_factory = owned_provider.descriptorFactory();
                prepared.host.runtime_hooks = host_mod.mergeRuntimeHooks(prepared.host.runtime_hooks, owned_provider.runtimeHooks());
                applied_sink = owned_provider.appliedIndexSink();
            },
        }
    }

    // A supplied queue bypasses the builders. Never bind a checkpoint
    // from an idle store to the live proposal path.
    if (prepared.host.runtime_hooks.apply_queue == null) {
        if (cfg.metadata_group_id) |group| if (effective_metadata_builder) |builder| {
            if (try builder.proposalAdmission(group)) |guard| {
                if (prepared.host.metadata_proposal_admission != null) return error.ConflictingMetadataAdmission;
                prepared.host.metadata_proposal_admission = guard;
            }
        };
    }
    if (cfg.metadata_group_id != null and prepared.host.metadata_proposal_admission == null)
        prepared.host.metadata_proposal_admission = metadata_storage.raft_apply_store.withoutFrontierPublisher();
    if (prepared.host.runtime_hooks.apply_queue == null and
        (applied_sink != null or
            read_state_observer != null or
            effective_metadata_builder != null or
            effective_data_builder != null))
    {
        try installApplyStateMachines(
            alloc,
            cfg,
            &prepared,
            applied_sink orelse state_machine.noopAppliedIndexSink(),
            effective_metadata_builder,
            effective_data_builder,
            read_state_observer,
        );
    }

    return prepared;
}

fn installApplyStateMachines(
    alloc: std.mem.Allocator,
    cfg: host_mod.HostConfig,
    prepared: *PreparedHostDeps,
    applied_sink: state_machine.AppliedIndexSink,
    metadata_snapshot_builder: ?state_machine.SnapshotBuilder,
    data_snapshot_builder: ?state_machine.SnapshotBuilder,
    read_state_observer: ?state_machine.ReadStateObserver,
) !void {
    if (prepared.host.runtime_hooks.apply_queue != null) return;

    const delegate = prepared.host.runtime_hooks.state_machine;

    const metadata_sm = try alloc.create(state_machine.MetadataStateMachine);
    errdefer alloc.destroy(metadata_sm);
    metadata_sm.* = .{
        .alloc = alloc,
        .applied_sink = applied_sink,
        .snapshot_builder = metadata_snapshot_builder,
        .delegate = delegate,
    };

    const data_sm = try alloc.create(state_machine.DataStateMachine);
    errdefer alloc.destroy(data_sm);
    data_sm.* = .{
        .alloc = alloc,
        .applied_sink = applied_sink,
        .snapshot_builder = data_snapshot_builder,
        // The WAL provider resolves linked and externally supplied bindings
        // into the one registry that owns both persistence and apply.
        .returns = if (prepared.owned_wal_replica_provider) |provider| provider.cfg.raft_returns else &.{},
        .protected_directory = if (prepared.owned_wal_replica_provider) |provider| provider.cfg.directory != null else false,
        .delegate = delegate,
    };

    const routed_sm = try alloc.create(state_machine.RoutedStateMachine);
    errdefer alloc.destroy(routed_sm);
    routed_sm.* = .{
        .metadata_group_id = cfg.metadata_group_id,
        .metadata_state_machine = metadata_sm.stateMachine(),
        .data_state_machine = data_sm.stateMachine(),
        .read_state_observer = read_state_observer,
    };

    prepared.owned_metadata_state_machine = metadata_sm;
    prepared.owned_data_state_machine = data_sm;
    prepared.owned_routed_state_machine = routed_sm;
    prepared.host.runtime_hooks.state_machine = routed_sm.stateMachine();
}

test "managed host applies metadata updates and reconciles replicas" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{ record.local_node_id, 2 });
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var managed = try ManagedHost.init(std.testing.allocator, .{
        .host = .{ .local_node_id = 1 },
    }, .{
        .host = .{ .descriptor_factory = factory.iface() },
    });
    defer managed.deinit();

    try managed.apply(.{
        .replica_intent = .{
            .upsert = .{
                .record = .{
                    .group_id = 700,
                    .replica_id = 1,
                    .local_node_id = 1,
                },
                .peer_node_ids = &.{2},
            },
        },
    });
    try managed.apply(.{
        .peer_route = .{
            .upsert = .{
                .group_id = 700,
                .node_id = 2,
                .endpoints = &.{
                    .{
                        .protocol = .http,
                        .address = "http://n2:9000",
                        .metadata = "",
                    },
                },
            },
        },
    });

    const result = try managed.reconcileOnce();
    try std.testing.expectEqual(@as(usize, 1), result.ensured);
    try std.testing.expectEqual(@as(usize, 1), result.refreshed_peers);
    try std.testing.expectEqual(host_mod.HostedReplicaStatus.active, managed.host.status(700));
}

test "managed host restores replicas from file-backed catalog and persisted state" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);

    var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer dummy_store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &dummy_store };

    {
        var managed = try ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
            },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        });
        defer managed.deinit();

        _ = try managed.host.ensureReplica(.{
            .group_id = 901,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        });
        try managed.host.campaignGroup(901);
        _ = try managed.host.runRound(1, 1);
        try managed.host.propose(901, "restore-me");
        _ = try managed.host.runRound(1, 1);
    }

    {
        var managed = try ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
            },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        });
        defer managed.deinit();

        try std.testing.expectEqual(host_mod.HostedReplicaStatus.active, managed.host.status(901));
        const group_ids = try managed.host.listGroupIds(std.testing.allocator);
        defer std.testing.allocator.free(group_ids);
        try std.testing.expectEqual(@as(usize, 1), group_ids.len);
        try std.testing.expectEqual(@as(u64, 901), group_ids[0]);
    }
}

fn testRestoreNodeConfig(alloc: std.mem.Allocator) !common_config.Config {
    return common_config.Config.parseFromSlice(alloc,
        \\{
        \\  "connections": {
        \\    "test-backups": {
        \\      "kind": "external_io",
        \\      "capabilities": ["restore.read"],
        \\      "external_io": { "protocol": "filesystem", "root": "/" }
        \\    }
        \\  }
        \\}
    );
}

test "managed host restores backup bootstrap replicas from file-backed catalog on restart" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-backup", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-backup-catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);
    const backup_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-backups", .{tmp.sub_path});
    defer std.testing.allocator.free(backup_root);
    const source_db_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-backup/source", .{tmp.sub_path});
    defer std.testing.allocator.free(source_db_path);

    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), replica_root) catch {};
    std.Io.Dir.cwd().deleteTree(io_impl.io(), backup_root) catch {};
    std.Io.Dir.cwd().deleteTree(io_impl.io(), source_db_path) catch {};
    std.Io.Dir.cwd().deleteFile(io_impl.io(), replica_catalog_path) catch {};

    var source_db = try db_mod.DB.open(std.testing.allocator, source_db_path, .{});
    defer {
        source_db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), source_db_path) catch {};
        std.Io.Dir.cwd().deleteTree(io_impl.io(), replica_root) catch {};
        std.Io.Dir.cwd().deleteTree(io_impl.io(), backup_root) catch {};
        std.Io.Dir.cwd().deleteFile(io_impl.io(), replica_catalog_path) catch {};
    }
    try source_db.batch(.{
        .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\"}" }},
        .timestamp_ns = 1,
        .sync_level = .full_index,
    });
    _ = try source_db.snapshot("snap1-g903");

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, "{s}.snapshots/snap1-g903", .{source_db_path});
    defer std.testing.allocator.free(snapshot_root);
    const dest_root = try backups_api.shardSnapshotPath(std.testing.allocator, backup_root, "snap1", 903);
    defer std.testing.allocator.free(dest_root);
    try backups_api.copyDirectoryRecursive(std.testing.allocator, snapshot_root, dest_root);
    const cwd = try std.process.currentPathAlloc(std.testing.io, std.testing.allocator);
    defer std.testing.allocator.free(cwd);
    const backup_root_abs = try std.fs.path.resolve(std.testing.allocator, &.{ cwd, backup_root });
    defer std.testing.allocator.free(backup_root_abs);
    const restore_location = try std.fmt.allocPrint(std.testing.allocator, "file://{s}", .{backup_root_abs});
    defer std.testing.allocator.free(restore_location);
    var artifact_integrity = try backups_api.artifactIntegrityAlloc(
        std.testing.allocator,
        std.testing.io,
        .native,
        dest_root,
    );
    defer artifact_integrity.deinit(std.testing.allocator);
    var node_config = try testRestoreNodeConfig(std.testing.allocator);
    defer node_config.deinit();

    const manifest = try backups_api.createManifest(
        std.testing.allocator,
        "snap1",
        .native,
        &.{
            .table_id = 7,
            .name = "docs",
            .description = "docs table",
            .indexes_json = "{\"full_text_index_v0\":{\"type\":\"full_text\"}}",
            .placement_role = "data",
        },
        &.{.{
            .group_id = 903,
            .start_key = "",
            .end_key = null,
            .snapshot_path = "snap1/groups/903",
            .artifact_size_bytes = artifact_integrity.size_bytes,
            .artifact_sha256 = artifact_integrity.sha256,
        }},
    );
    defer {
        var owned = manifest;
        owned.deinit(std.testing.allocator);
    }
    try backups_api.writeManifest(std.testing.allocator, backup_root, &manifest);

    var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer dummy_store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &dummy_store };

    {
        var managed = try ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
            },
            .restore_open_options = .{
                .node_config = &node_config,
                .filesystem_io = io_impl.io(),
            },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        });
        defer managed.deinit();

        _ = try managed.host.ensureReplica(.{
            .group_id = 903,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .fetch_snapshot,
            .backup_restore_bootstrap = .{
                .backup_id = "snap1",
                .artifact_backup_id = "snap1",
                .location = restore_location,
                .snapshot_path = "snap1/groups/903",
                .connection = "test-backups",
                .artifact_size_bytes = artifact_integrity.size_bytes,
                .artifact_sha256 = artifact_integrity.sha256,
            },
        });
    }

    std.Io.Dir.cwd().deleteTree(io_impl.io(), replica_root) catch {};

    {
        var managed = try ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
            },
            .restore_open_options = .{
                .node_config = &node_config,
                .filesystem_io = io_impl.io(),
            },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        });
        defer managed.deinit();

        try std.testing.expectEqual(host_mod.HostedReplicaStatus.active, managed.host.status(903));
        const bootstrap_status = managed.bootstrapStatus(903) orelse return error.TestExpectedEqual;
        try std.testing.expectEqual(.backup_db_snapshot_restore, bootstrap_status.kind);
        try std.testing.expectEqual(.succeeded, bootstrap_status.phase);
        try std.testing.expectEqual(@as(u64, 1), bootstrap_status.attempts);
        try std.testing.expect(bootstrap_status.last_updated_at_millis > 0);
        try std.testing.expect(bootstrap_status.last_error == null);
        try std.testing.expectEqualStrings("snap1", bootstrap_status.backup_id orelse return error.TestExpectedEqual);
        try std.testing.expectEqualStrings("snap1/groups/903", bootstrap_status.snapshot_path orelse return error.TestExpectedEqual);
        const listed = try managed.listBootstrapStatuses(std.testing.allocator);
        defer managed.host.freeBootstrapStatuses(std.testing.allocator, listed);
        try std.testing.expectEqual(@as(usize, 1), listed.len);
        try std.testing.expectEqual(@as(u64, 903), listed[0].group_id);
        try std.testing.expectEqual(.succeeded, listed[0].phase);
        try std.testing.expectEqualStrings("snap1", listed[0].backup_id orelse return error.TestExpectedEqual);
        try std.testing.expectEqualStrings("snap1/groups/903", listed[0].snapshot_path orelse return error.TestExpectedEqual);
    }

    const db_path = try backup_restore.groupDbPathFromReplicaRoot(std.testing.allocator, replica_root, 903);
    defer std.testing.allocator.free(db_path);
    var restored_db = try db_mod.DB.open(std.testing.allocator, db_path, .{});
    defer restored_db.close();
    const doc = (try restored_db.get(std.testing.allocator, "doc:a")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(doc);
    try std.testing.expect(std.mem.indexOf(u8, doc, "\"alpha\"") != null);
}

test "managed host restores replicas from file-backed catalog with WAL replica state" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-wal", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-wal/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);

    var dummy_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer dummy_store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &dummy_store };

    {
        var managed = try ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
                .replica_state_backend = .wal,
            },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        });
        defer managed.deinit();

        _ = try managed.host.ensureReplica(.{
            .group_id = 902,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        });
        try managed.host.campaignGroup(902);
        _ = try managed.host.runRound(1, 1);
        try managed.host.propose(902, "restore-me-wal");
        _ = try managed.host.runRound(1, 1);

        const provider = managed.owned_wal_replica_provider orelse return error.TestExpectedEqual;
        const state = provider.stateForGroup(902) orelse return error.TestExpectedEqual;
        const stats = state.statsSnapshot();
        try std.testing.expect(stats.replay_debt_records > 0);
        try std.testing.expect(stats.replay_debt_bytes > 0);
    }

    {
        var managed = try ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
                .replica_state_backend = .wal,
            },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        });
        defer managed.deinit();

        try std.testing.expectEqual(host_mod.HostedReplicaStatus.active, managed.host.status(902));
        const group_ids = try managed.host.listGroupIds(std.testing.allocator);
        defer std.testing.allocator.free(group_ids);
        try std.testing.expectEqual(@as(usize, 1), group_ids.len);
        try std.testing.expectEqual(@as(u64, 902), group_ids[0]);

        const provider = managed.owned_wal_replica_provider orelse return error.TestExpectedEqual;
        const state = provider.stateForGroup(902) orelse return error.TestExpectedEqual;
        const stats = state.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 0), stats.replayed_delta_records);
        try std.testing.expectEqual(@as(u64, 0), stats.replayed_delta_bytes);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_records);
        try std.testing.expectEqual(@as(u64, 0), stats.replay_debt_bytes);
    }
}

test "managed host removes live peer routes on metadata removal" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{ record.local_node_id, 2 });
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var transport = raft_engine.runtime.InMemoryTransportHost.init(std.testing.allocator);
    defer transport.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var managed = try ManagedHost.init(std.testing.allocator, .{
        .host = .{ .local_node_id = 1 },
    }, .{
        .host = .{
            .descriptor_factory = factory.iface(),
            .runtime_hooks = .{ .transport = transport.transport() },
        },
    });
    defer managed.deinit();

    _ = try managed.applyAndReconcile(&.{
        .{
            .replica_intent = .{
                .upsert = .{
                    .record = .{
                        .group_id = 701,
                        .replica_id = 1,
                        .local_node_id = 1,
                    },
                    .peer_node_ids = &.{2},
                },
            },
        },
        .{
            .peer_route = .{
                .upsert = .{
                    .group_id = 701,
                    .node_id = 2,
                    .endpoints = &.{
                        .{
                            .protocol = .http,
                            .address = "http://n2:9000",
                            .metadata = "",
                        },
                    },
                },
            },
        },
    });

    try std.testing.expectEqual(@as(usize, 1), transport.peerCount(701));

    try managed.apply(.{
        .peer_route = .{
            .remove = .{
                .group_id = 701,
                .node_id = 2,
            },
        },
    });

    try std.testing.expectEqual(@as(usize, 0), transport.peerCount(701));
    try std.testing.expectEqual(@as(usize, 1), managed.host.metricsSnapshot().endpoint_removals);
}

test "managed host syncOnce applies metadata and advances runtime" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var managed = try ManagedHost.init(std.testing.allocator, .{
        .host = .{ .local_node_id = 1 },
    }, .{
        .host = .{ .descriptor_factory = factory.iface() },
    });
    defer managed.deinit();

    const result = try managed.syncOnce(&.{
        .{
            .replica_intent = .{
                .upsert = .{
                    .record = .{
                        .group_id = 702,
                        .replica_id = 1,
                        .local_node_id = 1,
                    },
                    .peer_node_ids = &.{},
                },
            },
        },
    }, 1, 1);

    try std.testing.expectEqual(@as(usize, 1), result.reconcile.ensured);
    try std.testing.expectEqual(host_mod.HostedReplicaStatus.active, managed.host.status(702));
}

test "managed host routes metadata and data groups through distinct apply builders" {
    const BuilderRecorder = struct {
        apply_count: usize = 0,
        last_group_id: u64 = 0,
        last_commit_index: u64 = 0,
        last_payload_len: usize = 0,

        fn builder(self: *@This()) state_machine.SnapshotBuilder {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_snapshot = buildSnapshot,
                    .apply_batch = applyBatch,
                },
            };
        }

        fn buildSnapshot(_: *anyopaque, alloc: std.mem.Allocator, group_id: u64) ![]u8 {
            return try std.fmt.allocPrint(alloc, "builder-{d}", .{group_id});
        }

        fn applyBatch(ptr: *anyopaque, batch: state_machine.ApplyBatch) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.apply_count += 1;
            self.last_group_id = batch.group_id;
            self.last_commit_index = batch.commit_index;
            self.last_payload_len = batch.entries_bytes.len;
        }
    };

    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-builders", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var metadata_builder = BuilderRecorder{};
    var data_builder = BuilderRecorder{};

    var managed = try ManagedHost.init(std.testing.allocator, .{
        .host = .{
            .local_node_id = 1,
            .metadata_group_id = 1000,
            .replica_root_dir = replica_root,
        },
    }, .{
        .host = .{ .descriptor_factory = factory.iface() },
        .metadata_snapshot_builder = metadata_builder.builder(),
        .data_snapshot_builder = data_builder.builder(),
    });
    defer managed.deinit();
    const legacy = managed.host.deps.metadata_proposal_admission orelse return error.MissingMetadataAdmission;
    try std.testing.expect(legacy.check == metadata_storage.raft_apply_store.withoutFrontierPublisher().check);

    _ = try managed.host.ensureReplica(.{
        .group_id = 1000,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .persisted,
    });
    _ = try managed.host.ensureReplica(.{
        .group_id = 1001,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .persisted,
    });

    try managed.host.campaignGroup(1000);
    try managed.host.campaignGroup(1001);
    _ = try managed.host.runRound(2, 2);

    try managed.host.propose(1000, "metadata-entry");
    try managed.host.propose(1001, "data-entry");
    _ = try managed.host.runRound(2, 2);

    try std.testing.expect(metadata_builder.apply_count > 0);
    try std.testing.expectEqual(@as(u64, 1000), metadata_builder.last_group_id);
    try std.testing.expect(metadata_builder.last_commit_index > 0);
    try std.testing.expect(metadata_builder.last_payload_len > 0);

    try std.testing.expect(data_builder.apply_count > 0);
    try std.testing.expectEqual(@as(u64, 1001), data_builder.last_group_id);
    try std.testing.expect(data_builder.last_commit_index > 0);
    try std.testing.expect(data_builder.last_payload_len > 0);

    const provider = managed.owned_file_replica_provider orelse return error.MissingPersistentReplicaProvider;
    const metadata_state = provider.stateForGroup(1000) orelse return error.MissingMetadataState;
    const data_state = provider.stateForGroup(1001) orelse return error.MissingDataState;
    try std.testing.expect(metadata_state.appliedIndex() > 0);
    try std.testing.expect(data_state.appliedIndex() > 0);
}

test "managed host default compiled projection preserves its delegate requirement" {
    // No foreign owner is opened: an unmounted compiled projection must reject
    // before dereferencing its handle or invoking the ABI at all.
    var store: data_apply_client.RaftApplyStore = .{ .handle = null, .native_source_delegate = true };
    const builder = store.snapshotBuilderWithHistory(.prune);
    try std.testing.expect(builder.requiresApplyDelegate());
    var machine: state_machine.DataStateMachine = .{
        .alloc = std.testing.allocator,
        .applied_sink = @import("../replication/applied_sink.zig").noopAppliedIndexSink(),
        .snapshot_builder = builder,
    };
    try std.testing.expectError(error.StorageKernelOwnerUnavailable, machine.stateMachine().applyReady(11, null, &.{.{ .term = 1, .index = 1, .entry_type = .normal, .data = &.{} }}, &.{}));
    store.native_source_delegate = false;
    try std.testing.expect(!builder.requiresApplyDelegate());
}

test "managed host defaults metadata and data apply stores when durable state is enabled" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-default-builders", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };

    // Each owner is canonical but belongs to a different group or
    // voter. The host must reject it before consulting the keyring.
    for ([_][]const u8{ "antfly/metadata-raft/wal/v1/1101/1", "antfly/metadata-raft/wal/v1/1100/2" }) |owner| {
        try std.testing.expectError(error.InvalidReplicaEnrollment, ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .metadata_group_id = 1100,
                .replica_root_dir = replica_root,
                .replica_state_backend = .wal,
            },
            .wal_replica_state = .{ .wal = .{ .directory_keyring = .{ .owner = owner, .keyring_path = "missing" } } },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        }));
    }

    var managed = try ManagedHost.init(std.testing.allocator, .{
        .host = .{
            .local_node_id = 1,
            .metadata_group_id = 1100,
            .replica_root_dir = replica_root,
        },
    }, .{
        .host = .{ .descriptor_factory = factory.iface() },
    });
    defer managed.deinit();

    try std.testing.expect(managed.owned_metadata_store != null);
    const admission = managed.host.deps.metadata_proposal_admission orelse return error.MissingMetadataAdmission;
    try std.testing.expect(admission.ptr == @as(*anyopaque, @ptrCast(&managed.owned_metadata_store.?.frontier_admission)));
    try std.testing.expect(managed.owned_data_store != null);

    _ = try managed.host.ensureReplica(.{
        .group_id = 1100,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .persisted,
    });
    _ = try managed.host.ensureReplica(.{
        .group_id = 1101,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .persisted,
    });

    try managed.host.campaignGroup(1100);
    try managed.host.campaignGroup(1101);
    _ = try managed.host.runRound(2, 2);
    try managed.host.propose(1100, "meta-default");
    try managed.host.propose(1101, "data-default");
    _ = try managed.host.runRound(2, 2);

    const metadata_store = managed.owned_metadata_store orelse return error.MissingMetadataStore;
    const data_store = managed.owned_data_store orelse return error.MissingDataStore;
    const metadata_batch = (try metadata_store.latestCheckpoint(1100)) orelse return error.MissingMetadataBatch;
    const data_batch = (try data_store.latestBatch(1101)) orelse return error.MissingDataBatch;
    try std.testing.expect(metadata_batch.commit_index > 0);
    try std.testing.expect(metadata_batch.input_bytes > 0);
    try std.testing.expect(data_batch.commit_index > 0);
    try std.testing.expect(data_batch.entry_count > 0);
}

test "managed host default metadata and data apply stores survive restart" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-default-builders-restart", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-raft-default-builders-restart/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };

    {
        var managed = try ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .metadata_group_id = 1200,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
            },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        });
        defer managed.deinit();

        _ = try managed.host.ensureReplica(.{
            .group_id = 1200,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        });
        _ = try managed.host.ensureReplica(.{
            .group_id = 1201,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .persisted,
        });

        try managed.host.campaignGroup(1200);
        try managed.host.campaignGroup(1201);
        _ = try managed.host.runRound(2, 2);
        try managed.host.propose(1200, "meta-restart");
        try managed.host.propose(1201, "data-restart");
        _ = try managed.host.runRound(2, 2);
    }

    {
        var managed = try ManagedHost.init(std.testing.allocator, .{
            .host = .{
                .local_node_id = 1,
                .metadata_group_id = 1200,
                .replica_root_dir = replica_root,
                .replica_catalog_path = replica_catalog_path,
            },
        }, .{
            .host = .{ .descriptor_factory = factory.iface() },
        });
        defer managed.deinit();

        try std.testing.expectEqual(host_mod.HostedReplicaStatus.active, managed.host.status(1200));
        try std.testing.expectEqual(host_mod.HostedReplicaStatus.active, managed.host.status(1201));

        const metadata_store = managed.owned_metadata_store orelse return error.MissingMetadataStore;
        const data_store = managed.owned_data_store orelse return error.MissingDataStore;
        const metadata_batch = (try metadata_store.latestCheckpoint(1200)) orelse return error.MissingMetadataBatch;
        const data_batch = (try data_store.latestBatch(1201)) orelse return error.MissingDataBatch;
        try std.testing.expect(metadata_batch.commit_index > 0);
        try std.testing.expect(metadata_batch.input_bytes > 0);
        try std.testing.expect(data_batch.commit_index > 0);
        try std.testing.expect(data_batch.entry_count > 0);
    }
}

test "managed host installs backup restore bootstrapper when replica root is configured" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                        .check_quorum = true,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/managed-backup-bootstrapper", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };

    var managed = try ManagedHost.init(std.testing.allocator, .{
        .host = .{
            .local_node_id = 1,
            .metadata_group_id = 99,
            .replica_root_dir = replica_root,
        },
    }, .{
        .host = .{
            .descriptor_factory = factory.iface(),
        },
    });
    defer managed.deinit();

    try std.testing.expect(managed.owned_backup_restore_bootstrapper != null);
    try std.testing.expect(managed.host.deps.backup_restore_bootstrapper != null);
}

test "managed http host exposes backup bootstrap status from underlying host" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) host_mod.ReplicaDescriptorFactory {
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
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            return .{
                .group = .{
                    .group_id = record.group_id,
                    .local_node_id = record.local_node_id,
                    .raft_config = .{
                        .id = record.local_node_id,
                        .group_id = record.group_id,
                        .peers = peers[0..],
                        .election_tick = 5,
                        .heartbeat_tick = 1,
                        .pre_vote = false,
                    },
                    .storage = self.store.storage(),
                },
                .bootstrap = .persisted,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    const Bootstrapper = struct {
        fn iface(self: *@This()) host_mod.BackupRestoreBootstrapper {
            return .{
                .ptr = self,
                .vtable = &.{
                    .prepare_backup_restore = prepareBackupRestore,
                },
            };
        }

        fn prepareBackupRestore(_: *anyopaque, _: catalog.ReplicaRecord) !void {}
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var bootstrapper = Bootstrapper{};

    var managed = try ManagedHttpHost.init(std.testing.allocator, .{
        .http = .{
            .host = .{
                .local_node_id = 1,
            },
            .transport = .{
                .snapshot = .{ .root_dir = ".zig-cache/tmp/managed-http-bootstrap-status-snapshots" },
            },
        },
    }, .{
        .http = .{
            .host = .{
                .descriptor_factory = factory.iface(),
                .backup_restore_bootstrapper = bootstrapper.iface(),
            },
        },
    });
    defer managed.deinit();

    _ = try managed.http_host.ensureReplica(.{
        .group_id = 1205,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .fetch_snapshot,
        .backup_restore_bootstrap = .{
            .backup_id = "snap-1205",
            .artifact_backup_id = "snap-1205",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap-1205/groups/1205",
            .connection = "backup-store",
            .artifact_size_bytes = 4096,
            .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
    });

    try std.testing.expectEqual(.active, managed.status(1205));
    const bootstrap_status = managed.bootstrapStatus(1205) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(.backup_db_snapshot_restore, bootstrap_status.kind);
    try std.testing.expectEqual(.succeeded, bootstrap_status.phase);
    try std.testing.expectEqualStrings("snap-1205", bootstrap_status.backup_id orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-1205/groups/1205", bootstrap_status.snapshot_path orelse return error.TestExpectedEqual);
    const listed = try managed.listBootstrapStatuses(std.testing.allocator);
    defer managed.http_host.host.freeBootstrapStatuses(std.testing.allocator, listed);
    try std.testing.expectEqual(@as(usize, 1), listed.len);
    try std.testing.expectEqual(@as(u64, 1205), listed[0].group_id);
}

test "managed host module compiles" {
    _ = ManagedSyncResult;
    _ = ManagedHostConfig;
    _ = ManagedHostDeps;
    _ = ManagedHttpHostConfig;
    _ = ManagedHttpHostDeps;
    _ = ManagedHost;
    _ = ManagedHttpHost;
}
