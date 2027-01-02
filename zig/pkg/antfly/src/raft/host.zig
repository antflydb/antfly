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
const test_vopr = if (@import("builtin").is_test) @import("vopr_harness.zig") else struct {};
const build_options = @import("build_options");
const raft_engine = @import("raft_engine");
const tracing = @import("../tracing/mod.zig");
pub const catalog = @import("storage/catalog.zig");
const backup_restore = @import("storage/backup_restore.zig");
const backend_runtime_mod = @import("antfly_local_sources").storage_background_runtime;
const peer_resolver = @import("../replication/peer_resolver.zig");
const transport = @import("transport/mod.zig");
const snapshot_transfer = @import("transport/snapshot_transfer.zig");
const returned = @import("return_admission.zig");
const writes = @import("../common/replicated_write.zig");

pub const default_max_inbound_messages_per_round: usize = 1024;
pub const default_http_listener_max_connection_threads: u32 = 32;

pub fn httpListenerConfig(bind_host: []const u8, bind_port: u16) transport.StdHttpListenerConfig {
    return .{
        .bind_host = bind_host,
        .bind_port = bind_port,
        .serve_in_connection_threads = true,
        .max_connection_threads = default_http_listener_max_connection_threads,
    };
}

test "raft http listener config uses bounded per-connection serving" {
    const cfg = httpListenerConfig("127.0.0.1", 8081);
    try std.testing.expectEqualStrings("127.0.0.1", cfg.bind_host);
    try std.testing.expectEqual(@as(u16, 8081), cfg.bind_port);
    try std.testing.expect(cfg.serve_in_connection_threads);
    try std.testing.expectEqual(default_http_listener_max_connection_threads, cfg.max_connection_threads);
}

pub const ReplicaStateBackend = @import("storage/mod.zig").ReplicaStateBackend;

pub const HostConfig = struct {
    local_node_id: u64,
    metadata_group_id: ?u64 = null,
    runtime: raft_engine.runtime.RuntimeConfig = .{},
    replica_root_dir: ?[]const u8 = null,
    replica_catalog_path: ?[]const u8 = null,
    replica_state_backend: ReplicaStateBackend = .file_image,
    trace_logger: ?raft_engine.core.TraceLogger = null,
    /// Aggregate ownership retained by HTTP snapshot materialization and the
    /// inbound Raft queue. This is a byte-weighted admission limit, not a
    /// per-request ceiling.
    max_pending_inbound_snapshot_bytes: usize = 1 << 30,
};

pub const RuntimeHooks = raft_engine.runtime.multi_raft.RuntimeHooks;
pub const GroupQuarantineStatus = raft_engine.runtime.multi_raft.GroupQuarantineStatus;
pub const ResumeQuarantineOptions = raft_engine.runtime.multi_raft.ResumeQuarantineOptions;
pub const QuarantineReason = raft_engine.runtime.QuarantineReason;

pub const ReplicaDescriptorFactory = struct {
    encrypted_wal: bool = false,
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        build_descriptor: *const fn (ptr: *anyopaque, record: catalog.ReplicaRecord) anyerror!raft_engine.runtime.ReplicaDescriptor,
        free_descriptor: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void = null,
        accepts_record: ?*const fn (ptr: *anyopaque, record: catalog.ReplicaRecord) bool = null,
        accepts_native_return: ?*const fn (ptr: *anyopaque, record: catalog.ReplicaRecord) bool = null,
    };

    pub fn acceptsRecord(self: ReplicaDescriptorFactory, record: catalog.ReplicaRecord) bool {
        if (record.bootstrap_mode == .quepaxa_genesis) return false;
        record.validateNativeReturn() catch return false;
        if (record.bootstrap_mode == .native_raft_return) {
            const accepts_return = self.vtable.accepts_native_return orelse return false;
            return accepts_return(self.ptr, record);
        }
        const accepts_record = self.vtable.accepts_record orelse return true;
        return accepts_record(self.ptr, record);
    }

    pub fn buildDescriptor(self: ReplicaDescriptorFactory, record: catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
        if (record.bootstrap_mode == .quepaxa_genesis) return error.WrongReplicaConsensus;
        try record.validateNativeReturn();
        if (record.bootstrap_mode == .native_raft_return and !self.acceptsRecord(record))
            return error.ReplicaAdmissionRejected;
        return try self.vtable.build_descriptor(self.ptr, record);
    }

    pub fn freeDescriptor(
        self: ReplicaDescriptorFactory,
        alloc: std.mem.Allocator,
        desc: *raft_engine.runtime.ReplicaDescriptor,
    ) void {
        if (self.vtable.free_descriptor) |free_descriptor| {
            free_descriptor(self.ptr, alloc, desc);
        }
    }
};

pub const BackupRestoreBootstrapper = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        prepare_backup_restore: *const fn (ptr: *anyopaque, record: catalog.ReplicaRecord) anyerror!void,
    };

    pub fn prepareBackupRestore(self: BackupRestoreBootstrapper, record: catalog.ReplicaRecord) !void {
        try self.vtable.prepare_backup_restore(self.ptr, record);
    }
};

pub fn stableRandomSeed(group_id: u64, local_node_id: u64) u64 {
    var x = group_id +% 0x9e3779b97f4a7c15;
    x ^= local_node_id +% 0xbf58476d1ce4e5b9;
    x = (x ^ (x >> 30)) *% 0xbf58476d1ce4e5b9;
    x = (x ^ (x >> 27)) *% 0x94d049bb133111eb;
    x = x ^ (x >> 31);
    return if (x == 0) 0x9e3779b97f4a7c15 else x;
}

pub const HostDeps = struct {
    managed_bootstrap_authority: ?@import("transport/managed_snapshot_peer.zig").Authority = null,
    /// Each role uses its own admission policy, including on catalog restore.
    /// Runs under the same owner serialization as all Raft append paths.
    metadata_proposal_admission: ?raft_engine.core.ProposalAdmission = null,
    data_proposal_admission: ?raft_engine.core.ProposalAdmission = null,
    /// Borrowed synchronization and monotonic clock authority; must outlive the host. The default
    /// supports blocking mutex waits without allocating a worker pool.
    io: std.Io = std.Io.Threaded.global_single_threaded.io(),
    replica_catalog: ?catalog.ReplicaCatalog = null,
    peer_resolver: ?peer_resolver.PeerResolver = null,
    runtime_hooks: RuntimeHooks = .{},
    descriptor_factory: ?ReplicaDescriptorFactory = null,
    backup_restore_bootstrapper: ?BackupRestoreBootstrapper = null,
};

pub const HostedReplicaStatus = enum {
    absent,
    starting,
    active,
    quiesced,
    quarantined,
    snapshotting,
    failed,
};

pub const PreparedReplica = struct {
    factory: ReplicaDescriptorFactory,
    descriptor: raft_engine.runtime.ReplicaDescriptor,
    bootstrap_prepared: bool,
    managed_fetch: ?raft_engine.runtime.MultiRaft.PreparedBootstrap = null,
    managed_fetch_verified: bool = false,

    pub fn deinit(self: *PreparedReplica, alloc: std.mem.Allocator) void {
        if (self.managed_fetch) |*fetch| fetch.deinit();
        self.factory.freeDescriptor(alloc, &self.descriptor);
        self.* = undefined;
    }
};

/// Resolver-owned endpoint snapshot prepared without the Raft owner lock and
/// published only after the caller re-enters the serialized runtime phase.
pub const PreparedPeerEndpoints = struct {
    group_id: u64,
    node_id: u64,
    resolver_generation: ?u64,
    endpoints: []peer_resolver.PeerEndpoint,

    pub fn deinit(self: *PreparedPeerEndpoints, alloc: std.mem.Allocator) void {
        for (self.endpoints) |endpoint| {
            alloc.free(endpoint.address);
            alloc.free(endpoint.metadata);
        }
        alloc.free(self.endpoints);
        self.* = undefined;
    }
};

/// A lightweight admission observation prepared outside the Raft owner lock.
/// Descriptor ownership remains with the factory until commit/deinit.
pub const PreparedAdmissionValidation = struct {
    record: catalog.ReplicaRecord,
    factory: ReplicaDescriptorFactory,
    descriptor: raft_engine.runtime.ReplicaDescriptor,

    pub fn deinit(self: *PreparedAdmissionValidation, alloc: std.mem.Allocator) void {
        self.factory.freeDescriptor(alloc, &self.descriptor);
        self.* = undefined;
    }
};

pub const BootstrapStatusKind = enum {
    backup_db_snapshot_restore,
};

pub const BootstrapStatusPhase = enum {
    preparing,
    durability_pending,
    succeeded,
    failed,
};

pub const BootstrapStatus = struct {
    group_id: u64,
    kind: BootstrapStatusKind,
    phase: BootstrapStatusPhase,
    attempts: u64 = 0,
    last_updated_at_millis: u64 = 0,
    last_error: ?[]const u8 = null,
    backup_id: ?[]const u8 = null,
    snapshot_path: ?[]const u8 = null,
};

pub const HostMetrics = struct {
    hosted_groups: usize = 0,
    quarantined_groups: usize = 0,
    reconcile_rounds: usize = 0,
    ensure_replica_calls: usize = 0,
    remove_replica_calls: usize = 0,
    endpoint_refreshes: usize = 0,
    endpoint_removals: usize = 0,
    replica_admission_conflicts: usize = 0,
    replica_admission_conflicts_active: usize = 0,
    membership_converged: usize = 0,
    membership_waiting_for_replica: usize = 0,
    membership_waiting_for_leader: usize = 0,
    membership_waiting_for_local_voter: usize = 0,
    membership_waiting_for_pending_change: usize = 0,
    membership_waiting_for_policy: usize = 0,
    route_retrying_groups: usize = 0,
    reconcile_failed_groups: usize = 0,
    inbound_message_enqueues: usize = 0,
    inbound_message_drains: usize = 0,
    quarantined_inbound_message_drops: usize = 0,
    returned_inbound_proposal_drops: usize = 0,
    returned_inbound_membership_drops: usize = 0,
    managed_membership_drops: usize = 0,
    pending_inbound_messages: usize = 0,
    pending_inbound_snapshot_bytes: usize = 0,
    inbound_snapshot_admission_denials: usize = 0,
    runtime_rounds: usize = 0,
    runtime_ticked_groups: usize = 0,
    runtime_processed_groups: usize = 0,
    runtime_transport_message_sends: usize = 0,
    runtime_snapshot_submission_deferrals: usize = 0,
    runtime_snapshot_backoff_skips: usize = 0,
    runtime_snapshot_completions: usize = 0,
    runtime_snapshot_completion_failures: usize = 0,
    runtime_snapshot_stale_completions: usize = 0,
    runtime_pending_outbound_messages: usize = 0,
    runtime_pending_outbound_bytes: usize = 0,
    runtime_pending_control_messages: usize = 0,
    runtime_pending_snapshot_submissions: usize = 0,
    runtime_pending_apply_tasks: usize = 0,
    runtime_pending_apply_bytes: usize = 0,
    runtime_pending_persistence_tasks: usize = 0,
    runtime_pending_persistence_bytes: usize = 0,
    runtime_pending_persistence_age_ms: u64 = 0,
    runtime_transport_queue_denials: usize = 0,
    runtime_apply_queue_denials: usize = 0,
    runtime_oversized_outbound_ready_rejections: usize = 0,
    runtime_oversized_apply_ready_rejections: usize = 0,
    runtime_quarantine_resume_attempts: usize = 0,
    runtime_quarantine_resume_successes: usize = 0,
    runtime_quarantine_resume_conflicts: usize = 0,
    runtime_snapshot_compaction_completions: usize = 0,
    runtime_snapshot_compaction_failures: usize = 0,
    runtime_snapshot_compaction_candidates: usize = 0,
    backup_bootstrap_attempts: usize = 0,
    backup_bootstrap_failures: usize = 0,
    backup_bootstrap_successes: usize = 0,
    backup_bootstrap_durability_pending: usize = 0,
    async_send_enqueued: u64 = 0,
    async_send_failed: u64 = 0,
    async_send_retried: u64 = 0,
    async_send_dropped: u64 = 0,
    async_send_queue_full: u64 = 0,
    async_send_peer_queue_full: u64 = 0,
    async_send_pending: usize = 0,
    async_send_retained_bytes: usize = 0,
    async_send_retained_frames: usize = 0,
    async_snapshot_send_enqueued: u64 = 0,
    async_snapshot_send_failed: u64 = 0,
    async_snapshot_send_retried: u64 = 0,
    async_snapshot_send_dropped: u64 = 0,
    async_snapshot_send_deduplicated: u64 = 0,
    async_snapshot_send_queue_full: u64 = 0,
    async_snapshot_send_peer_queue_full: u64 = 0,
    async_snapshot_send_admission_deferred: u64 = 0,
    async_snapshot_send_reservation_rollbacks: u64 = 0,
    async_snapshot_send_completions_delivered: u64 = 0,
    async_snapshot_send_completions_failed: u64 = 0,
    async_snapshot_send_pending: usize = 0,
    async_snapshot_send_pending_bytes: usize = 0,
    async_snapshot_send_reserved: usize = 0,
    async_snapshot_send_reserved_bytes: usize = 0,
    async_snapshot_send_pending_completions: usize = 0,
};

pub const HttpHostConfig = struct {
    host: HostConfig,
    executor: transport.StdHttpExecutorConfig = .{},
    transport: transport.HttpTransportStackConfig,
    listener: transport.StdHttpListenerConfig = .{},
    max_snapshot_bytes: usize = 1 << 30,
    snapshot_artifact_policy: transport.SnapshotArtifactPolicy = .{},
};

pub const peerHttpExecutorConfig = @import("../replication/transport/mod.zig").peerHttpExecutorConfig;
const configurePeerTls = @import("../replication/transport/peer_config.zig").configurePeerTls;

pub const HttpHostDeps = struct {
    host: HostDeps = .{},
    snapshot_store: ?transport.http_server.SnapshotStore = null,
    snapshot_resolver: ?transport.http_snapshot.SnapshotTargetResolver = null,
    request_executor: ?transport.RequestExecutor = null,
    /// Borrowed inbound dispatcher. Its owner must outlive the host listener.
    quepaxa_peer: ?transport.RequestExecutor = null,
    backend_runtime: ?*backend_runtime_mod.BackendRuntime = null,
    /// Cluster simulations may publish the transport server through a
    /// caller-owned `std.Io` listener. In that case constructing the native
    /// listener would create an unused Threaded runtime and violate the
    /// simulation's single-I/O-owner contract.
    listener_disabled: bool = false,
};

const PeerSnapshotTargetResolver = struct {
    peer_resolver: peer_resolver.PeerResolver,

    fn resolver(self: *PeerSnapshotTargetResolver) transport.http_snapshot.SnapshotTargetResolver {
        return .{
            .ptr = self,
            .vtable = &.{
                .resolve_upload_uri = resolveUploadUri,
                .resolve_base_uri = resolveBaseUri,
            },
        };
    }

    fn resolveUploadUri(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        node_id: u64,
        snapshot_id: []const u8,
    ) ![]u8 {
        const self: *PeerSnapshotTargetResolver = @ptrCast(@alignCast(ptr));
        const endpoints = try self.peer_resolver.resolveGroupPeer(alloc, group_id, node_id);
        defer {
            for (endpoints) |endpoint| {
                alloc.free(endpoint.address);
                alloc.free(endpoint.metadata);
            }
            alloc.free(endpoints);
        }
        for (endpoints) |endpoint| {
            switch (endpoint.protocol) {
                .http, .https, .http2, .http3 => {
                    const upload_path = try transport.Routes.snapshotUploadPath(alloc, snapshot_id);
                    defer alloc.free(upload_path);
                    return try transport.Routes.join(alloc, endpoint.address, upload_path);
                },
                .quic => {},
            }
        }
        return error.NoHttpSnapshotEndpoint;
    }

    fn resolveBaseUri(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        group_id: u64,
        node_id: u64,
    ) ![]u8 {
        const self: *PeerSnapshotTargetResolver = @ptrCast(@alignCast(ptr));
        const endpoints = try self.peer_resolver.resolveGroupPeer(alloc, group_id, node_id);
        defer {
            for (endpoints) |endpoint| {
                alloc.free(endpoint.address);
                alloc.free(endpoint.metadata);
            }
            alloc.free(endpoints);
        }
        for (endpoints) |endpoint| switch (endpoint.protocol) {
            .http, .https, .http2, .http3 => return try alloc.dupe(u8, endpoint.address),
            .quic => {},
        };
        return error.NoHttpSnapshotEndpoint;
    }
};

pub const Host = struct {
    const PendingInboundMessage = struct {
        group_id: u64,
        message: raft_engine.core.Message,

        pub fn deinit(self: *PendingInboundMessage, alloc: std.mem.Allocator) void {
            self.message.deinit(alloc);
            self.* = undefined;
        }
    };

    const OwnedBootstrapStatus = struct {
        kind: BootstrapStatusKind,
        phase: BootstrapStatusPhase,
        attempts: u64 = 0,
        last_updated_at_millis: u64 = 0,
        last_error: ?[]u8 = null,
        backup_id: ?[]u8 = null,
        snapshot_path: ?[]u8 = null,

        pub fn deinit(self: *OwnedBootstrapStatus, alloc: std.mem.Allocator) void {
            if (self.last_error) |msg| alloc.free(msg);
            if (self.backup_id) |value| alloc.free(value);
            if (self.snapshot_path) |value| alloc.free(value);
            self.* = undefined;
        }
    };

    alloc: std.mem.Allocator,
    cfg: HostConfig,
    deps: HostDeps,
    metrics: HostMetrics = .{},
    runtime_host: raft_engine.runtime.MultiRaft,
    /// The dedicated managed-storage host has no peer or membership authority.
    storage_only: bool = false,
    controlled_cohort: ?*const @import("../data/managed_replica.zig").Replica = null,
    bootstrap_statuses: std.AutoHashMapUnmanaged(u64, OwnedBootstrapStatus) = .empty,
    startup_managed_reconcile_pending: bool = false,
    admission_conflicts: std.AutoHashMapUnmanaged(u64, raft_engine.runtime.group.ReplicaAdmissionConflict) = .empty,
    inbound_mutex: std.Io.Mutex = .init,
    pending_inbound: std.ArrayListUnmanaged(PendingInboundMessage) = .empty,
    /// Borrowed notification only; the callback must not reenter the host.
    /// The inbound mutex protects registration, invocation, and removal so
    /// a producer cannot notify a retired progress driver.
    progress_wake: ?ProgressWake = null,
    progress_wake_registered: std.atomic.Value(bool) = .init(false),

    pub const ProgressWake = struct {
        ptr: *anyopaque,
        notify_fn: *const fn (*anyopaque) void,
    };

    pub fn registerProgressWake(self: *Host, wake: ProgressWake) !void {
        self.lockInbound();
        defer self.inbound_mutex.unlock(self.deps.io);
        if (self.progress_wake != null) return error.RaftProgressAlreadyOwned;
        self.progress_wake = wake;
        self.progress_wake_registered.store(true, .release);
        // A durable WAL completion is progress debt just like new inbound
        // traffic. Notify the existing driver immediately rather than adding
        // a tick interval to every append. The proxy fences driver lifetime
        // with the same inbound mutex used by registration/removal.
        self.runtime_host.persistence_wake = .{ .ptr = self, .notify = persistenceCompleted };
        // Messages accepted before registration are already progress debt.
        if (self.pending_inbound.items.len != 0) wake.notify_fn(wake.ptr);
    }

    pub fn releaseProgressWake(self: *Host) void {
        self.lockInbound();
        defer self.inbound_mutex.unlock(self.deps.io);
        self.progress_wake = null;
        self.progress_wake_registered.store(false, .release);
    }

    fn notifyProgressLocked(self: *Host) void {
        if (self.progress_wake) |wake| wake.notify_fn(wake.ptr);
    }

    fn notifyProgress(self: *Host) void {
        // Manual/deterministic hosts retain their existing proposal path.
        // The mutex is needed only to fence a registered callback's lifetime.
        if (!self.progress_wake_registered.load(.acquire)) return;
        self.lockInbound();
        defer self.inbound_mutex.unlock(self.deps.io);
        self.notifyProgressLocked();
    }

    fn persistenceCompleted(ptr: *anyopaque) void {
        const self: *Host = @ptrCast(@alignCast(ptr));
        self.notifyProgress();
    }

    test "persistence completion wake follows the registered progress driver lifetime" {
        const Probe = struct {
            calls: usize = 0,
            fn notify(ptr: *anyopaque) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.calls += 1;
            }
        };
        var host = Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{ .io = std.testing.io });
        defer host.deinit();
        var probe = Probe{};
        try host.registerProgressWake(.{ .ptr = &probe, .notify_fn = Probe.notify });
        const wake = host.runtime_host.persistence_wake.?;
        wake.notify(wake.ptr);
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        host.releaseProgressWake();
        wake.notify(wake.ptr);
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        try host.registerProgressWake(.{ .ptr = &probe, .notify_fn = Probe.notify });
        defer host.releaseProgressWake();
        wake.notify(wake.ptr);
        try std.testing.expectEqual(@as(usize, 2), probe.calls);
    }

    pub fn init(alloc: std.mem.Allocator, cfg: HostConfig, deps: HostDeps) Host {
        var runtime_cfg = cfg.runtime;
        runtime_cfg.max_pending_snapshot_bytes = @min(
            runtime_cfg.max_pending_snapshot_bytes,
            cfg.max_pending_inbound_snapshot_bytes,
        );
        return .{
            .alloc = alloc,
            .cfg = cfg,
            .deps = deps,
            .runtime_host = raft_engine.runtime.MultiRaft.init(alloc, runtime_cfg, deps.runtime_hooks),
        };
    }

    pub fn deinit(self: *Host) void {
        self.lockInbound();
        var pending = self.pending_inbound;
        self.pending_inbound = .empty;
        self.metrics.pending_inbound_messages = 0;
        self.inbound_mutex.unlock(self.deps.io);
        for (pending.items) |*item| item.deinit(self.alloc);
        pending.deinit(self.alloc);
        var bootstrap_it = self.bootstrap_statuses.valueIterator();
        while (bootstrap_it.next()) |bootstrap_status| bootstrap_status.deinit(self.alloc);
        self.bootstrap_statuses.deinit(self.alloc);
        self.admission_conflicts.deinit(self.alloc);
        self.runtime_host.deinit();
        self.* = undefined;
    }

    pub fn ensureReplica(self: *Host, record: catalog.ReplicaRecord) !raft_engine.runtime.EnsureReplicaResult {
        if (!self.acceptsReplicaRecord(record)) return error.ReplicaAdmissionRejected;
        const prepare_bootstrap = !self.hasReplica(record.group_id) and record.backup_restore_bootstrap != null;
        if (prepare_bootstrap) self.noteReplicaBootstrapPreparing(record);
        var prepared = self.prepareReplica(record, prepare_bootstrap) catch |err| {
            if (prepare_bootstrap) self.noteReplicaBootstrapPreparationFailure(record, err);
            return err;
        };
        defer prepared.deinit(self.alloc);
        try self.verifyPreparedBootstrap(&prepared);
        return try self.installPreparedReplica(record, &prepared);
    }

    pub fn hasReplica(self: *Host, group_id: u64) bool {
        return self.runtime_host.group(group_id) != null;
    }

    /// Performs filesystem, descriptor, and catalog durability work without
    /// mutating the live Raft runtime. Callers must serialize reconcile plans,
    /// but Raft progress may continue concurrently while this method runs.
    pub fn prepareReplica(
        self: *Host,
        record: catalog.ReplicaRecord,
        prepare_bootstrap: bool,
    ) !PreparedReplica {
        return try self.prepareReplicaWithCatalog(record, prepare_bootstrap, true);
    }

    /// Builds a descriptor and any replacement filesystem generation without
    /// publishing catalog admission. Reconciliation commits all catalog
    /// mutations together after its desired-state epoch is revalidated.
    pub fn prepareReplicaUnpublished(
        self: *Host,
        record: catalog.ReplicaRecord,
        prepare_bootstrap: bool,
    ) !PreparedReplica {
        return try self.prepareReplicaWithCatalog(record, prepare_bootstrap, false);
    }

    fn prepareReplicaWithCatalog(
        self: *Host,
        record: catalog.ReplicaRecord,
        prepare_bootstrap: bool,
        persist_catalog: bool,
    ) !PreparedReplica {
        if (!self.acceptsReplicaRecord(record)) return error.ReplicaAdmissionRejected;
        const factory = self.deps.descriptor_factory orelse return error.MissingReplicaDescriptorFactory;
        try @import("transport/managed_snapshot_peer.zig").requireBootstrapStorage(record, factory.encrypted_wal);
        const should_prepare_bootstrap = prepare_bootstrap and record.backup_restore_bootstrap != null;
        if (should_prepare_bootstrap) {
            try record.backup_restore_bootstrap.?.validate();
            if (self.deps.backup_restore_bootstrapper) |bootstrapper| {
                try bootstrapper.prepareBackupRestore(record);
            } else {
                return error.MissingBackupRestoreBootstrapHandler;
            }
        }

        var descriptor = try factory.buildDescriptor(record);
        errdefer factory.freeDescriptor(self.alloc, &descriptor);
        try self.configureProposalAdmission(record.group_id, &descriptor.group.raft_config);
        // A descriptor factory may attach a scenario-local trace sink (for
        // example, VOPR's in-memory TLA export). Host configuration overrides
        // that sink explicitly; the build-wide stderr logger is only the
        // fallback when neither owner supplied one.
        if (self.cfg.trace_logger) |trace_logger| {
            descriptor.group.raft_config.trace_logger = trace_logger;
        } else if (descriptor.group.raft_config.trace_logger == null and comptime build_options.with_tla) {
            descriptor.group.raft_config.trace_logger = tracing.stderrRaftTraceLogger();
        }
        descriptor.validateForAdmission() catch |err| return err;
        // Unpublished descriptors are prepared outside the single-owner Raft
        // lock. They must remain completely independent from live runtime
        // state; the reconciler classifies them after re-entering the owner.
        if (persist_catalog)
            try self.requirePreparedReplicaAdmission(record, descriptor);

        // Persist admission before publication. A crash between these steps
        // leaves a recoverable catalog entry instead of an untracked live group.
        if (persist_catalog) if (self.deps.replica_catalog) |replica_catalog| {
            try replica_catalog.upsertReplica(record);
        };
        const managed_peer = @import("transport/managed_snapshot_peer.zig");
        var fetched: ?raft_engine.runtime.MultiRaft.PreparedBootstrap = null;
        if (record.snapshot_bootstrap) |pin| if (managed_peer.isArtifactId(pin.snapshot_id)) switch (descriptor.bootstrap) {
            .empty => return error.ManagedSnapshotPeerRejected,
            // The encrypted WAL provider changes to persisted only after
            // recovering a previously installed snapshot.
            .persisted => {},
            .fetch_snapshot => |b| {
                if (!b.fetch_immediately or b.from != pin.from_node_id or b.term != pin.term or b.locator.format != pin.effectiveFormat() or
                    !std.mem.eql(u8, b.locator.snapshot_id, pin.snapshot_id) or !std.mem.eql(u8, b.locator.uri, pin.uri)) return error.ManagedSnapshotPeerRejected;
                if (self.deps.managed_bootstrap_authority == null) return error.ManagedSnapshotAuthorityUnavailable;
                fetched = try self.runtime_host.prepareBootstrapSnapshot(descriptor);
            },
        };
        return .{
            .factory = factory,
            .descriptor = descriptor,
            .bootstrap_prepared = should_prepare_bootstrap,
            .managed_fetch = fetched,
        };
    }

    /// Reread the current enrollment and desired checkpoint after catalog I/O,
    /// before this prepared descriptor enters the serialized Raft publication.
    pub fn verifyPreparedBootstrap(self: *Host, prepared: *PreparedReplica) !void {
        const fetch = if (prepared.managed_fetch) |*value| value else return;
        prepared.managed_fetch_verified = false;
        const peer = @import("transport/managed_snapshot_peer.zig");
        const authority = self.deps.managed_bootstrap_authority orelse return error.ManagedSnapshotPeerRejected;
        const req = fetch.request;
        const t = try peer.ReadGrant.transferFromHeader(fetch.authorization, req.from, try peer.artifactGeneration(req.locator.snapshot_id));
        if (t.cohort != null or t.group != req.group_id or t.to != self.cfg.local_node_id or t.bootstrap_term != req.term) return error.ManagedSnapshotPeerRejected;
        try authority.verifyGrantAndCheckpoint(self.alloc, t, fetch.authorization[peer.ReadGrant.proofOffset(t)..], .recipient, .{ .metadata = fetch.snapshot.?.metadata, .leader_term = req.term });
        prepared.managed_fetch_verified = true;
    }

    fn requirePreparedReplicaAdmission(
        self: *Host,
        record: catalog.ReplicaRecord,
        descriptor: raft_engine.runtime.ReplicaDescriptor,
    ) !void {
        if (try self.observeReplicaAdmissionConflict(record, descriptor)) |conflict| {
            return switch (conflict) {
                .local_node_id => error.LocalNodeIdMismatch,
                .runtime_policy => error.ReplicaRuntimePolicyMismatch,
            };
        }
    }

    /// Classifies an immutable prepared descriptor against the current live
    /// owner. Callers must hold the same serialization lock used for Raft
    /// progress and topology mutation.
    pub fn classifyPreparedReplicaAdmission(
        self: *Host,
        record: catalog.ReplicaRecord,
        prepared: *const PreparedReplica,
    ) !?raft_engine.runtime.group.ReplicaAdmissionConflict {
        return try self.observeReplicaAdmissionConflict(record, prepared.descriptor);
    }

    pub fn replicaAdmissionConflict(
        self: *Host,
        group_id: u64,
    ) ?raft_engine.runtime.group.ReplicaAdmissionConflict {
        return self.admission_conflicts.get(group_id);
    }

    fn configureProposalAdmission(self: *Host, group_id: u64, cfg: *raft_engine.core.Config) !void {
        if (self.cfg.metadata_group_id == group_id) {
            if (self.deps.metadata_proposal_admission) |guard| {
                if (cfg.proposal_admission != null) return error.ConflictingMetadataAdmission;
                cfg.proposal_admission = guard;
            }
            return;
        }
        const admission = self.deps.data_proposal_admission orelse return;
        if (returned.Guard.fromAdmission(cfg.proposal_admission)) |guard| {
            if (!std.meta.eql(guard.downstream, @as(?raft_engine.core.ProposalAdmission, admission)))
                return error.ConflictingRaftReturnAdmission;
        } else {
            cfg.proposal_admission = admission;
        }
    }

    pub fn prepareReplicaAdmissionValidation(
        self: *Host,
        record: catalog.ReplicaRecord,
    ) !PreparedAdmissionValidation {
        const factory = self.deps.descriptor_factory orelse return error.MissingReplicaDescriptorFactory;
        try @import("transport/managed_snapshot_peer.zig").requireBootstrapStorage(record, factory.encrypted_wal);
        var descriptor = try factory.buildDescriptor(record);
        errdefer factory.freeDescriptor(self.alloc, &descriptor);
        try self.configureProposalAdmission(record.group_id, &descriptor.group.raft_config);
        if (self.cfg.trace_logger) |trace_logger| {
            descriptor.group.raft_config.trace_logger = trace_logger;
        } else if (descriptor.group.raft_config.trace_logger == null and comptime build_options.with_tla) {
            descriptor.group.raft_config.trace_logger = tracing.stderrRaftTraceLogger();
        }
        try descriptor.validateForAdmission();
        return .{
            .record = record,
            .factory = factory,
            .descriptor = descriptor,
        };
    }

    /// Commits only the in-memory observation. Callers must serialize this
    /// with other runtime-owner mutations and may discard a stale preparation.
    pub fn commitReplicaAdmissionValidation(
        self: *Host,
        prepared: *PreparedAdmissionValidation,
    ) !?raft_engine.runtime.group.ReplicaAdmissionConflict {
        return try self.observeReplicaAdmissionConflict(prepared.record, prepared.descriptor);
    }

    /// Rechecks a previously blocked restart-scoped policy without touching
    /// the durable catalog or live runtime. Stable control rounds use this to
    /// observe configuration rollback and clear stale restart requirements.
    pub fn revalidateReplicaAdmissionConflict(
        self: *Host,
        record: catalog.ReplicaRecord,
    ) !?raft_engine.runtime.group.ReplicaAdmissionConflict {
        var prepared = try self.prepareReplicaAdmissionValidation(record);
        defer prepared.deinit(self.alloc);
        return try self.commitReplicaAdmissionValidation(&prepared);
    }

    fn observeReplicaAdmissionConflict(
        self: *Host,
        record: catalog.ReplicaRecord,
        descriptor: raft_engine.runtime.ReplicaDescriptor,
    ) !?raft_engine.runtime.group.ReplicaAdmissionConflict {
        if (self.runtime_host.replicaAdmissionConflict(descriptor)) |conflict| {
            const previous = self.admission_conflicts.get(record.group_id);
            if (previous == null or !std.meta.eql(previous.?, conflict)) {
                try self.admission_conflicts.put(self.alloc, record.group_id, conflict);
                self.metrics.replica_admission_conflicts +|= 1;
                switch (conflict) {
                    .local_node_id => std.log.warn(
                        "replica admission blocked group_id={d} local_node_id={d} field={s}",
                        .{ record.group_id, record.local_node_id, conflict.fieldName() },
                    ),
                    .runtime_policy => |policy_conflict| std.log.warn(
                        "replica admission requires restart group_id={d} local_node_id={d} field={s} installed_policy={x} desired_policy={x}",
                        .{
                            record.group_id,
                            record.local_node_id,
                            conflict.fieldName(),
                            policy_conflict.installed_fingerprint,
                            policy_conflict.desired_fingerprint,
                        },
                    ),
                }
            }
            return conflict;
        }
        if (self.admission_conflicts.remove(record.group_id)) {
            std.log.info(
                "replica admission conflict cleared group_id={d} local_node_id={d}",
                .{ record.group_id, record.local_node_id },
            );
        }
        return null;
    }

    /// Publishes a fully prepared descriptor into the single-owner runtime.
    /// This method must execute under the runtime owner's serialization lock.
    pub fn installPreparedReplica(
        self: *Host,
        record: catalog.ReplicaRecord,
        prepared: *PreparedReplica,
    ) !raft_engine.runtime.EnsureReplicaResult {
        if (prepared.managed_fetch != null and !prepared.managed_fetch_verified) return error.ManagedSnapshotPeerRejected;
        prepared.managed_fetch_verified = false;
        const install = if (prepared.managed_fetch) |*fetch| self.runtime_host.installPreparedBootstrap(prepared.descriptor, fetch) else self.runtime_host.installDurableReplica(prepared.descriptor);
        const result = install catch |err| {
            if (prepared.bootstrap_prepared) {
                self.noteBootstrapFailure(record.group_id, .backup_db_snapshot_restore, err, record.backup_restore_bootstrap);
            }
            return err;
        };
        self.metrics.ensure_replica_calls += 1;
        if (prepared.bootstrap_prepared) {
            self.noteBootstrapSuccess(record.group_id, .backup_db_snapshot_restore, record.backup_restore_bootstrap);
        }
        return result;
    }

    pub fn noteReplicaBootstrapPreparing(self: *Host, record: catalog.ReplicaRecord) void {
        if (record.backup_restore_bootstrap == null) return;
        self.noteBootstrapPreparing(record.group_id, .backup_db_snapshot_restore, record.backup_restore_bootstrap);
    }

    pub fn noteReplicaBootstrapPreparationFailure(
        self: *Host,
        record: catalog.ReplicaRecord,
        err: anyerror,
    ) void {
        if (record.backup_restore_bootstrap == null) return;
        self.noteBootstrapFailure(record.group_id, .backup_db_snapshot_restore, err, record.backup_restore_bootstrap);
    }

    pub fn cancelReplicaBootstrapPreparation(self: *Host, record: catalog.ReplicaRecord) void {
        if (record.backup_restore_bootstrap == null or self.hasReplica(record.group_id)) return;
        self.clearBootstrapStatus(record.group_id);
    }

    pub fn snapshotReplicaCatalog(
        self: *Host,
        alloc: std.mem.Allocator,
    ) !?catalog.ReplicaCatalogSnapshot {
        const replica_catalog = self.deps.replica_catalog orelse return null;
        return try replica_catalog.snapshotReplicas(alloc);
    }

    /// Reads one durable ownership record and its revision without cloning the
    /// entire catalog. A null outer optional means this host has no catalog;
    /// a null point record means the catalog has no entry for the group.
    pub fn readReplicaCatalogRecord(
        self: *Host,
        alloc: std.mem.Allocator,
        group_id: u64,
    ) !?catalog.ReplicaCatalogPoint {
        const replica_catalog = self.deps.replica_catalog orelse return null;
        return try replica_catalog.readReplica(alloc, group_id);
    }

    /// Returns the durable admission decision, independently of whether the
    /// live runtime has finished installing or removing the replica.
    pub fn replicaCatalogContains(self: *Host, group_id: u64) ?bool {
        const replica_catalog = self.deps.replica_catalog orelse return null;
        return replica_catalog.containsReplica(group_id);
    }

    pub fn commitReplicaCatalog(
        self: *Host,
        expected_token: ?catalog.ReplicaCatalogToken,
        upserts: []const catalog.ReplicaRecord,
        removals: []const u64,
    ) !?catalog.ReplicaCatalogToken {
        const replica_catalog = self.deps.replica_catalog orelse return null;
        return try replica_catalog.applyBatch(
            expected_token orelse return error.MissingReplicaCatalogRevision,
            upserts,
            removals,
        );
    }

    pub fn prepareReplicaCatalog(
        self: *Host,
        expected_token: ?catalog.ReplicaCatalogToken,
        upserts: []const catalog.ReplicaRecord,
        removals: []const u64,
    ) !?catalog.PreparedReplicaCatalogBatch {
        const replica_catalog = self.deps.replica_catalog orelse return null;
        return try replica_catalog.prepareBatch(
            expected_token orelse return error.MissingReplicaCatalogRevision,
            upserts,
            removals,
        );
    }

    pub fn removePreparedReplica(self: *Host, group_id: u64) !void {
        if (self.runtime_host.group(group_id) == null) return error.UnknownGroup;
        try self.runtime_host.removeReplica(group_id);
        self.metrics.remove_replica_calls += 1;
        self.clearBootstrapStatus(group_id);
        _ = self.admission_conflicts.remove(group_id);
    }

    pub fn retireReplicaPreservingCatalog(self: *Host, group_id: u64) !void {
        try self.runtime_host.retireReplicaPreservingCatalog(group_id);
        self.clearBootstrapStatus(group_id);
        _ = self.admission_conflicts.remove(group_id);
    }

    pub fn restoreReplicasFromCatalog(self: *Host, alloc: std.mem.Allocator) !usize {
        const replica_catalog = self.deps.replica_catalog orelse return error.MissingReplicaCatalog;
        _ = self.deps.descriptor_factory orelse return error.MissingReplicaDescriptorFactory;

        const records = try replica_catalog.listReplicas(alloc);
        defer catalog.freeReplicaRecords(alloc, records);

        var restored: usize = 0;
        for (records) |record| {
            if (self.runtime_host.group(record.group_id) != null) continue;
            if (!self.acceptsReplicaRecord(record)) {
                std.log.warn(
                    "raft host skipped catalog replica rejected by descriptor factory group_id={} replica_id={} local_node_id={}",
                    .{ record.group_id, record.replica_id, record.local_node_id },
                );
                continue;
            }
            const prepare_bootstrap = record.backup_restore_bootstrap != null;
            if (prepare_bootstrap) self.noteReplicaBootstrapPreparing(record);
            var prepared = self.prepareReplicaWithCatalog(record, prepare_bootstrap, false) catch |err| {
                if (err == error.ManagedSnapshotAuthorityUnavailable) {
                    // The data server attaches enrollment only after its catalog
                    // and network services are wired. Leave this desired record
                    // durable and the replica unpublished until reconciliation.
                    self.startup_managed_reconcile_pending = true;
                    std.log.info("managed Raft bootstrap awaiting metadata enrollment group_id={d}", .{record.group_id});
                    continue;
                }
                if (prepare_bootstrap) self.noteReplicaBootstrapPreparationFailure(record, err);
                return err;
            };
            defer prepared.deinit(self.alloc);
            try self.requirePreparedReplicaAdmission(record, prepared.descriptor);
            try self.verifyPreparedBootstrap(&prepared);
            const result = try self.installPreparedReplica(record, &prepared);
            if (result.created or result.resumed or result.fetched_snapshot) restored += 1;
        }
        return restored;
    }

    fn acceptsReplicaRecord(self: *const Host, record: catalog.ReplicaRecord) bool {
        if (record.bootstrap_mode == .quepaxa_genesis) return false;
        const factory = self.deps.descriptor_factory orelse return true;
        return factory.acceptsRecord(record);
    }

    pub fn removeReplica(self: *Host, group_id: u64) !void {
        if (self.runtime_host.applyBusy(group_id)) return error.ApplyInFlight;
        if (self.runtime_host.group(group_id) == null) return error.UnknownGroup;
        // Persist removal intent before tearing down the live owner. A catalog
        // failure therefore remains retryable through normal reconciliation.
        if (self.deps.replica_catalog) |replica_catalog| {
            _ = try replica_catalog.removeReplica(group_id);
        }
        try self.runtime_host.removeReplica(group_id);
        self.metrics.remove_replica_calls += 1;
        self.clearBootstrapStatus(group_id);
        _ = self.admission_conflicts.remove(group_id);
    }

    pub fn refreshPeerEndpoints(self: *Host, group_id: u64, node_id: u64) !usize {
        var prepared = self.preparePeerEndpoints(group_id, node_id) catch |err| switch (err) {
            error.MissingPeerResolver => return 0,
            else => return err,
        };
        defer prepared.deinit(self.alloc);
        return try self.commitPreparedPeerEndpoints(&prepared);
    }

    pub fn preparePeerEndpoints(
        self: *Host,
        group_id: u64,
        node_id: u64,
    ) !PreparedPeerEndpoints {
        const resolver = self.deps.peer_resolver orelse return error.MissingPeerResolver;
        const generation_before = resolver.routeGeneration(group_id, node_id);
        var prepared = PreparedPeerEndpoints{
            .group_id = group_id,
            .node_id = node_id,
            .resolver_generation = null,
            .endpoints = try resolver.resolveGroupPeer(self.alloc, group_id, node_id),
        };
        errdefer prepared.deinit(self.alloc);
        const generation_after = resolver.routeGeneration(group_id, node_id);
        if (generation_before != generation_after) return error.PeerRouteChanged;
        prepared.resolver_generation = generation_after;
        return prepared;
    }

    pub fn commitPreparedPeerEndpoints(
        self: *Host,
        prepared: *const PreparedPeerEndpoints,
    ) !usize {
        if (prepared.resolver_generation) |generation| {
            const resolver = self.deps.peer_resolver orelse return error.PeerRouteChanged;
            if (resolver.routeGeneration(prepared.group_id, prepared.node_id) != generation)
                return error.PeerRouteChanged;
        }
        return try self.upsertResolvedPeerEndpoints(
            prepared.group_id,
            prepared.node_id,
            prepared.endpoints,
        );
    }

    pub fn upsertResolvedPeerEndpoints(self: *Host, group_id: u64, node_id: u64, endpoints: []const peer_resolver.PeerEndpoint) !usize {
        if (self.runtime_host.group(group_id) == null) return 0;

        const runtime_endpoints = try self.alloc.alloc(raft_engine.runtime.transport_iface.PeerEndpoint, endpoints.len);
        defer self.alloc.free(runtime_endpoints);
        for (endpoints, 0..) |endpoint, i| {
            runtime_endpoints[i] = .{
                .protocol = switch (endpoint.protocol) {
                    .http, .https => .http1,
                    .http2 => .http2,
                    .http3 => .http3,
                    .quic => .quic,
                },
                .address = endpoint.address,
                .metadata = endpoint.metadata,
            };
        }
        try self.runtime_host.upsertPeer(group_id, .{
            .node_id = node_id,
            .endpoints = runtime_endpoints,
        });
        self.metrics.endpoint_refreshes += 1;
        return endpoints.len;
    }

    pub fn removePeerRoute(self: *Host, group_id: u64, node_id: u64) !bool {
        if (self.runtime_host.group(group_id) == null) return false;
        try self.runtime_host.removePeer(group_id, node_id);
        self.metrics.endpoint_removals += 1;
        return true;
    }

    pub fn status(self: *Host, group_id: u64) HostedReplicaStatus {
        if (self.bootstrap_statuses.get(group_id)) |bootstrap_status| {
            return switch (bootstrap_status.phase) {
                .preparing, .durability_pending => .starting,
                .failed => .failed,
                .succeeded => self.runtimeReplicaStatus(group_id),
            };
        }
        return self.runtimeReplicaStatus(group_id);
    }

    pub fn persistenceIsStalled(self: *const Host, timeout_ns: u64) bool {
        return self.runtime_host.persistenceIsStalled(timeout_ns);
    }

    fn runtimeReplicaStatus(self: *Host, group_id: u64) HostedReplicaStatus {
        if (self.runtime_host.group(group_id) == null) return .absent;
        if (self.runtime_host.groupQuarantine(group_id) != null) return .quarantined;
        if (self.runtime_host.isGroupQuiesced(group_id)) return .quiesced;
        return .active;
    }

    pub fn quarantineStatus(self: *const Host, group_id: u64) ?raft_engine.runtime.GroupQuarantine {
        return self.runtime_host.groupQuarantine(group_id);
    }

    pub fn listQuarantines(
        self: *const Host,
        alloc: std.mem.Allocator,
    ) ![]raft_engine.runtime.multi_raft.GroupQuarantineStatus {
        return try self.runtime_host.listQuarantines(alloc);
    }

    pub fn resumeQuarantinedGroup(
        self: *Host,
        group_id: u64,
        options: raft_engine.runtime.multi_raft.ResumeQuarantineOptions,
    ) !void {
        try self.runtime_host.resumeQuarantinedGroup(group_id, options);
    }

    pub fn bootstrapStatus(self: *const Host, group_id: u64) ?BootstrapStatus {
        const bootstrap_status = self.bootstrap_statuses.get(group_id) orelse return null;
        return .{
            .group_id = group_id,
            .kind = bootstrap_status.kind,
            .phase = bootstrap_status.phase,
            .attempts = bootstrap_status.attempts,
            .last_updated_at_millis = bootstrap_status.last_updated_at_millis,
            .last_error = bootstrap_status.last_error,
            .backup_id = bootstrap_status.backup_id,
            .snapshot_path = bootstrap_status.snapshot_path,
        };
    }

    pub fn listBootstrapStatuses(self: *const Host, alloc: std.mem.Allocator) ![]BootstrapStatus {
        const count = self.bootstrap_statuses.count();
        const statuses = try alloc.alloc(BootstrapStatus, count);
        errdefer self.freeBootstrapStatuses(alloc, statuses);

        var index: usize = 0;
        var it = self.bootstrap_statuses.iterator();
        while (it.next()) |entry| : (index += 1) {
            statuses[index] = .{
                .group_id = entry.key_ptr.*,
                .kind = entry.value_ptr.kind,
                .phase = entry.value_ptr.phase,
                .attempts = entry.value_ptr.attempts,
                .last_updated_at_millis = entry.value_ptr.last_updated_at_millis,
                .last_error = if (entry.value_ptr.last_error) |msg| try alloc.dupe(u8, msg) else null,
                .backup_id = if (entry.value_ptr.backup_id) |value| try alloc.dupe(u8, value) else null,
                .snapshot_path = if (entry.value_ptr.snapshot_path) |value| try alloc.dupe(u8, value) else null,
            };
        }
        return statuses;
    }

    pub fn freeBootstrapStatuses(self: *const Host, alloc: std.mem.Allocator, statuses: []BootstrapStatus) void {
        _ = self;
        for (statuses) |bootstrap_status| {
            if (bootstrap_status.last_error) |msg| alloc.free(msg);
            if (bootstrap_status.backup_id) |value| alloc.free(value);
            if (bootstrap_status.snapshot_path) |value| alloc.free(value);
        }
        alloc.free(statuses);
    }

    pub fn metricsSnapshot(self: *const Host) HostMetrics {
        const runtime_metrics = self.runtime_host.metricsSnapshot();
        var snapshot = self.metrics;
        snapshot.replica_admission_conflicts_active = self.admission_conflicts.count();
        snapshot.hosted_groups = runtime_metrics.group_count;
        snapshot.quarantined_groups = runtime_metrics.quarantined_group_count;
        snapshot.quarantined_inbound_message_drops = runtime_metrics.quarantined_inbound_messages;
        snapshot.runtime_rounds = runtime_metrics.rounds;
        snapshot.runtime_ticked_groups = runtime_metrics.ticked_groups;
        snapshot.runtime_processed_groups = runtime_metrics.processed_groups;
        snapshot.runtime_transport_message_sends = runtime_metrics.transport_message_sends;
        snapshot.runtime_snapshot_submission_deferrals = runtime_metrics.transport_snapshot_submission_deferrals;
        snapshot.runtime_snapshot_backoff_skips = runtime_metrics.transport_snapshot_backoff_skips;
        snapshot.runtime_snapshot_completions = runtime_metrics.transport_snapshot_completions;
        snapshot.runtime_snapshot_completion_failures = runtime_metrics.transport_snapshot_completion_failures;
        snapshot.runtime_snapshot_stale_completions = runtime_metrics.transport_snapshot_stale_completions;
        snapshot.runtime_pending_outbound_messages = runtime_metrics.pending_outbound_messages;
        snapshot.runtime_pending_outbound_bytes = runtime_metrics.pending_outbound_bytes;
        snapshot.runtime_pending_control_messages = runtime_metrics.pending_control_messages;
        snapshot.runtime_pending_snapshot_submissions = runtime_metrics.pending_snapshot_submissions;
        snapshot.runtime_pending_apply_tasks = runtime_metrics.pending_apply_tasks;
        snapshot.runtime_pending_apply_bytes = runtime_metrics.pending_apply_bytes;
        snapshot.runtime_pending_persistence_tasks = runtime_metrics.pending_persistence_tasks;
        snapshot.runtime_pending_persistence_bytes = runtime_metrics.pending_persistence_bytes;
        snapshot.runtime_pending_persistence_age_ms = runtime_metrics.pending_persistence_age_ms;
        snapshot.pending_inbound_snapshot_bytes = runtime_metrics.pending_snapshot_bytes;
        snapshot.inbound_snapshot_admission_denials = runtime_metrics.snapshot_admission_denials;
        snapshot.runtime_transport_queue_denials = runtime_metrics.transport_queue_denials;
        snapshot.runtime_apply_queue_denials = runtime_metrics.apply_queue_denials;
        snapshot.runtime_oversized_outbound_ready_rejections = runtime_metrics.oversized_outbound_ready_rejections;
        snapshot.runtime_oversized_apply_ready_rejections = runtime_metrics.oversized_apply_ready_rejections;
        snapshot.runtime_quarantine_resume_attempts = runtime_metrics.quarantine_resume_attempts;
        snapshot.runtime_quarantine_resume_successes = runtime_metrics.quarantine_resume_successes;
        snapshot.runtime_quarantine_resume_conflicts = runtime_metrics.quarantine_resume_conflicts;
        snapshot.runtime_snapshot_compaction_completions = runtime_metrics.snapshot_compaction_completions;
        snapshot.runtime_snapshot_compaction_failures = runtime_metrics.snapshot_compaction_failures;
        snapshot.runtime_snapshot_compaction_candidates = runtime_metrics.snapshot_compaction_candidates;
        return snapshot;
    }

    pub fn monotonicNs(self: *const Host) u64 {
        return @intCast(@max(0, std.Io.Clock.now(.awake, self.deps.io).nanoseconds));
    }

    pub fn listGroupIds(self: *Host, alloc: std.mem.Allocator) ![]u64 {
        return try self.runtime_host.listGroupIds(alloc);
    }

    pub fn runRound(self: *Host, max_tick_groups: usize, max_ready_steps: usize) !raft_engine.runtime.multi_raft.HostRound {
        return try self.runRoundBounded(default_max_inbound_messages_per_round, max_tick_groups, max_ready_steps);
    }

    pub fn runRoundBounded(
        self: *Host,
        max_inbound_messages: usize,
        max_tick_groups: usize,
        max_ready_steps: usize,
    ) !raft_engine.runtime.multi_raft.HostRound {
        const inbound_start_ns = self.monotonicNs();
        _ = try self.drainInboundMessages(max_inbound_messages);
        const inbound_elapsed_ns = self.monotonicNs() -| inbound_start_ns;
        var round = try self.runtime_host.runRound(max_tick_groups, max_ready_steps);
        round.inbound_drain_elapsed_ns = inbound_elapsed_ns;
        round.elapsed_ns += round.inbound_drain_elapsed_ns;
        return round;
    }

    pub fn runProgressRoundBounded(
        self: *Host,
        max_inbound_messages: usize,
        max_ready_steps: usize,
    ) !raft_engine.runtime.multi_raft.HostRound {
        const inbound_start_ns = self.monotonicNs();
        _ = try self.drainInboundMessages(max_inbound_messages);
        const inbound_elapsed_ns = self.monotonicNs() -| inbound_start_ns;
        var round = try self.runtime_host.runProgressRound(max_ready_steps);
        round.inbound_drain_elapsed_ns = inbound_elapsed_ns;
        round.elapsed_ns += inbound_elapsed_ns;
        return round;
    }

    /// Discard a fenced message before Raft can change term or publish a
    /// snapshot. An invalid peer message must not abort the rest of the batch.
    fn dropReturnedMessage(self: *Host, group_id: u64, msg: raft_engine.core.Message) bool {
        switch (msg.msg_type) {
            .propose, .append_entries, .snapshot => {},
            else => return false,
        }
        const group = self.runtime_host.group(group_id) orelse return false;
        const guard = returned.Guard.fromAdmission(group.cfg.raft_config.proposal_admission) orelse return false;
        if (msg.msg_type == .propose) {
            // Forwarded proposals have no replay identity on this wire.
            self.metrics.returned_inbound_proposal_drops +|= 1;
            return true;
        }
        if (guard.roster.admitsInbound(&group.raw_node.raft, msg)) return false;
        self.metrics.returned_inbound_membership_drops +|= 1;
        return true;
    }

    pub fn step(self: *Host, group_id: u64, msg: raft_engine.core.Message) !void {
        if (self.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        if (self.dropReturnedMessage(group_id, msg)) return;
        try self.runtime_host.step(group_id, msg);
    }

    pub fn enqueueInboundBatch(self: *Host, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
        if (self.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        return self.queueInboundBatch(batch);
    }

    pub fn enqueueCohortBatch(self: *Host, authenticated_peer: @import("../metadata/store_root_enrollment.zig").Identity, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
        const replica = self.controlled_cohort orelse return error.ManagedPrimaryKeyPolicyUnavailable;
        if (batch.peer_id != replica.placement.record.local_node_id or batch.groups.len != 1) return error.Forbidden;
        for (batch.groups[0].messages) |msg| try replica.requireCohortMessage(batch.groups[0].group_id, authenticated_peer, msg);
        return self.queueInboundBatch(batch);
    }

    fn queueInboundBatch(self: *Host, batch: raft_engine.runtime.transport_iface.PeerBatch) !void {
        var pending = std.ArrayListUnmanaged(PendingInboundMessage).empty;
        defer pending.deinit(self.alloc);
        errdefer {
            for (pending.items) |*item| item.deinit(self.alloc);
        }

        for (batch.groups) |group_batch| {
            if (self.runtime_host.group(group_batch.group_id) == null) {
                continue;
            }
            for (group_batch.messages) |msg| {
                try pending.append(self.alloc, .{
                    .group_id = group_batch.group_id,
                    .message = try msg.clone(self.alloc),
                });
            }
        }

        if (pending.items.len > 0) {
            self.lockInbound();
            defer self.inbound_mutex.unlock(self.deps.io);

            try self.pending_inbound.ensureUnusedCapacity(self.alloc, pending.items.len);
            for (pending.items) |item| self.pending_inbound.appendAssumeCapacity(item);
            self.metrics.inbound_message_enqueues += pending.items.len;
            self.metrics.pending_inbound_messages = self.pending_inbound.items.len;
            pending.clearRetainingCapacity();
            self.notifyProgressLocked();
        }
    }

    fn drainInboundMessages(self: *Host, max_messages: usize) !usize {
        if (max_messages == 0) return 0;
        var pending = std.ArrayListUnmanaged(PendingInboundMessage).empty;
        defer {
            for (pending.items) |*item| item.deinit(self.alloc);
            pending.deinit(self.alloc);
        }

        self.lockInbound();
        const drain_count = @min(max_messages, self.pending_inbound.items.len);
        if (drain_count > 0) {
            pending.ensureTotalCapacity(self.alloc, drain_count) catch |err| {
                self.inbound_mutex.unlock(self.deps.io);
                return err;
            };
            pending.appendSliceAssumeCapacity(self.pending_inbound.items[0..drain_count]);
            if (drain_count < self.pending_inbound.items.len) {
                const remaining = self.pending_inbound.items.len - drain_count;
                std.mem.copyForwards(
                    PendingInboundMessage,
                    self.pending_inbound.items[0..remaining],
                    self.pending_inbound.items[drain_count..],
                );
                self.pending_inbound.items.len = remaining;
            } else {
                self.pending_inbound.clearRetainingCapacity();
            }
        }
        self.metrics.pending_inbound_messages = self.pending_inbound.items.len;
        // Bounded drains retain their scheduling limit, but must not leave
        // the remaining queue asleep until the next election tick.
        if (self.pending_inbound.items.len != 0) self.notifyProgressLocked();
        self.inbound_mutex.unlock(self.deps.io);

        var drained: usize = 0;
        for (pending.items) |item| {
            drained += 1;
            if (self.dropReturnedMessage(item.group_id, item.message)) continue;
            if (self.controlled_cohort) |replica| {
                if (replica.membership_slot != null) {
                    // The log may have changed while this authenticated
                    // message waited behind earlier appends.
                    const group = self.runtime_host.group(item.group_id) orelse continue;
                    replica.requireMembershipInbound(&group.raw_node.raft, item.message) catch |err| switch (err) {
                        error.OutOfMemory => return err,
                        else => {
                            self.metrics.managed_membership_drops +|= 1;
                            continue;
                        },
                    };
                }
            }
            const disposition = self.runtime_host.stepWithDisposition(item.group_id, item.message) catch |err| switch (err) {
                error.UnknownGroup => null,
                else => return err,
            };
            if (disposition == .quarantined)
                self.metrics.quarantined_inbound_message_drops +|= 1;
        }
        self.metrics.inbound_message_drains += drained;
        return drained;
    }

    fn lockInbound(self: *Host) void {
        self.inbound_mutex.lockUncancelable(self.deps.io);
    }

    fn mapGroupActivityError(err: anyerror) anyerror {
        return if (err == error.GroupHardQuarantined)
            error.GroupLeaderUnavailable
        else
            err;
    }

    pub fn campaignGroup(self: *Host, group_id: u64) !void {
        self.runtime_host.campaignGroup(group_id) catch |err| return mapGroupActivityError(err);
        self.notifyProgress();
    }

    pub fn propose(self: *Host, group_id: u64, data: []const u8) !void {
        self.runtime_host.propose(group_id, data) catch |err| return mapGroupActivityError(err);
        self.notifyProgress();
    }

    pub fn proposeWithReceipt(self: *Host, group_id: u64, data: []const u8, accepted_index: *?u64) !void {
        self.runtime_host.proposeWithReceipt(group_id, data, accepted_index) catch |err| return mapGroupActivityError(err);
        self.notifyProgress();
    }

    /// Call under the same group owner lock used by Raft progress. A later
    /// send failure leaves the accepted entry available to normal Ready work.
    pub fn proposeAccepted(self: *Host, group_id: u64, data: []const u8) !writes.AcceptedProposal {
        if (!self.isLocalLeader(group_id)) return error.NotLeader;
        return self.acceptLocalProposal(group_id, data, null);
    }

    pub const IdentifiedProposal = union(enum) { accepted: writes.AcceptedProposal, replayed: writes.CommandResult };

    /// Call under the Raft owner lock. Compare an imported command before
    /// proposing, and carry its ID into the low-level append admission hook.
    pub fn proposeIdentified(self: *Host, group_id: u64, command: writes.Command) !IdentifiedProposal {
        if (!self.isLocalLeader(group_id)) return error.NotLeader;
        const group = self.runtime_host.group(group_id) orelse return error.UnknownGroup;
        if (returned.Guard.fromAdmission(group.cfg.raft_config.proposal_admission)) |guard| {
            if (try guard.outcome(command)) |original| return .{ .replayed = original };
        }
        return .{ .accepted = try self.acceptLocalProposal(group_id, command.bytes, command.request_id) };
    }

    pub const ReturnedRequest = returned.ReturnedRequest;

    /// Borrowed while the mounted replica and the proposal route are
    /// fenced. The sealed prefix already includes application results.
    pub const ReturnedHistory = struct {
        host: *Host,
        group: u64,
        id: u128,

        pub fn lookup(self: @This()) !?ReturnedRequest {
            if (!self.host.isLocalLeader(self.group)) return error.NotLeader;
            const group = self.host.runtime_host.group(self.group) orelse return error.UnknownGroup;
            // An unavailable history is never evidence of request absence.
            const guard = returned.Guard.fromAdmission(group.cfg.raft_config.proposal_admission) orelse return error.IncompleteHandoff;
            return guard.lookup(self.id, .history);
        }
        pub fn position(_: @This(), row: ReturnedRequest) u64 {
            return row.outcome.applied_index;
        }
        pub fn authorizedResult(_: @This(), row: ReturnedRequest) !writes.CommandResult {
            return row.outcome;
        }
    };

    fn acceptLocalProposal(self: *Host, group_id: u64, data: []const u8, request_id: ?u128) !writes.AcceptedProposal {
        var index: ?u64 = null;
        const proposal = if (request_id) |id|
            self.runtime_host.proposeIdentifiedWithReceipt(group_id, id, data, &index)
        else
            self.runtime_host.proposeWithReceipt(group_id, data, &index);
        proposal catch |err| {
            const accepted = index orelse return mapGroupActivityError(err);
            self.notifyProgress();
            std.log.warn("Raft proposal accepted before dispatch failure group={} index={} err={s}", .{ group_id, accepted, @errorName(err) });
            return .{ .accepted_index = accepted };
        };
        self.notifyProgress();
        return .{ .accepted_index = index orelse return error.ProposalNotAccepted };
    }

    pub fn proposeBatchWithReceipt(
        self: *Host,
        group_id: u64,
        payloads: []const []const u8,
        accepted_first_index: *?u64,
        accepted_last_index: *?u64,
    ) !void {
        self.runtime_host.proposeBatchWithReceipt(
            group_id,
            payloads,
            accepted_first_index,
            accepted_last_index,
        ) catch |err| return mapGroupActivityError(err);
        self.notifyProgress();
    }

    pub fn prepareProposalReceiptTracking(self: *Host, group_id: u64) !void {
        try self.runtime_host.prepareProposalReceiptTracking(group_id);
    }

    pub fn trackProposalReceipt(self: *Host, group_id: u64, term: u64, index: u64) !void {
        try self.runtime_host.trackProposalReceipt(group_id, term, index);
    }

    pub fn acquireProposalReceipt(self: *Host, group_id: u64, term: u64, index: u64) bool {
        return self.runtime_host.acquireProposalReceipt(group_id, term, index);
    }

    pub fn releaseProposalReceipt(self: *Host, group_id: u64, term: u64, index: u64) void {
        self.runtime_host.releaseProposalReceipt(group_id, term, index);
    }

    pub fn transferLeader(self: *Host, group_id: u64, transferee: u64) !void {
        if (self.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        self.runtime_host.transferLeader(group_id, transferee) catch |err| return mapGroupActivityError(err);
    }

    pub fn handleSnapshotUpload(self: *Host, upload: transport.http_server.SnapshotUpload) !void {
        var owned = upload;
        errdefer owned.snapshot.deinit(self.alloc);
        if (self.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        const snapshot_bytes = owned.snapshot.data.len;
        var admission_reserved = owned.admission_reserved;
        if (!admission_reserved) {
            try self.admitSnapshotUpload(.{
                .group_id = upload.group_id,
                .to = upload.to,
                .data_len = snapshot_bytes,
            });
            admission_reserved = true;
        }
        errdefer if (admission_reserved) self.cancelSnapshotUpload(.{
            .group_id = upload.group_id,
            .to = upload.to,
            .data_len = snapshot_bytes,
        });
        const grp = self.runtime_host.group(upload.group_id) orelse return error.UnknownGroup;
        if (upload.to != grp.localNodeId()) return error.SnapshotUploadTargetMismatch;
        try self.runtime_host.attachSnapshotAdmission(&owned.snapshot);
        // The shared payload now owns the reservation and returns it only after
        // Raft persistence and state-machine apply release their final clone.
        admission_reserved = false;
        var msg: raft_engine.core.Message = .{
            .msg_type = .snapshot,
            .from = upload.from,
            .to = upload.to,
            .term = upload.term,
            .snapshot = owned.snapshot,
        };
        owned.snapshot = .{};
        errdefer msg.deinit(self.alloc);

        self.lockInbound();
        defer self.inbound_mutex.unlock(self.deps.io);
        try self.pending_inbound.append(self.alloc, .{
            .group_id = upload.group_id,
            .message = msg,
        });
        self.metrics.inbound_message_enqueues += 1;
        self.metrics.pending_inbound_messages = self.pending_inbound.items.len;
        self.notifyProgressLocked();
    }

    pub fn admitSnapshotUpload(self: *Host, admission: transport.http_server.SnapshotUploadAdmission) !void {
        if (self.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        const data_len = std.math.cast(usize, admission.data_len) orelse return error.SnapshotTooLarge;
        try self.runtime_host.admitInboundSnapshot(admission.group_id, admission.to, data_len);
    }

    pub fn cancelSnapshotUpload(self: *Host, admission: transport.http_server.SnapshotUploadAdmission) void {
        const data_len = std.math.cast(usize, admission.data_len) orelse return;
        self.runtime_host.cancelSnapshotAdmission(data_len);
    }

    pub fn forgetLeader(self: *Host, group_id: u64) !void {
        self.runtime_host.forgetLeader(group_id) catch |err| return mapGroupActivityError(err);
    }

    pub fn readIndex(self: *Host, group_id: u64, request_ctx: []const u8) !void {
        self.runtime_host.readIndex(group_id, request_ctx) catch |err| return mapGroupActivityError(err);
        self.notifyProgress();
    }

    pub fn proposeConfChange(self: *Host, group_id: u64, conf_change: raft_engine.core.ConfChange) !void {
        if (self.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        self.runtime_host.proposeConfChange(group_id, conf_change) catch |err| return mapGroupActivityError(err);
        self.notifyProgress();
    }

    pub fn proposeConfChangeV2(self: *Host, group_id: u64, conf_change: raft_engine.core.ConfChangeV2) !void {
        if (self.storage_only) return error.ManagedPrimaryKeyPolicyUnavailable;
        self.runtime_host.proposeConfChangeV2(group_id, conf_change) catch |err| return mapGroupActivityError(err);
        self.notifyProgress();
    }

    pub const MembershipProposal = struct { term: u64, index: u64 };

    /// Called on the serialized group owner lane. Only the attached slot can
    /// derive and admit the next change, and an uncertain append is resolved
    /// by observing the retained prefix before attempting another proposal.
    pub fn proposeManagedMembership(
        self: *Host,
        replica: *@import("../data/managed_replica.zig").Replica,
        prepared: *const @import("../metadata/managed_checkpoint_successor.zig").Prepared,
        verified: []const @import("transport/managed_checkpoint_activation.zig").Verified,
    ) !?MembershipProposal {
        if (!self.storage_only or self.controlled_cohort != replica) return error.ManagedPrimaryKeyPolicyUnavailable;
        const slot = replica.membership_slot orelse return error.PlacementNotReady;
        try slot.requireMounted(&replica.wal, replica.placement);
        const group_id = slot.owner.group_id;
        const group = self.runtime_host.group(group_id) orelse return error.UnknownGroup;
        const engine = &group.raw_node.raft;
        var change = try slot.beginProposal(self.alloc, prepared, &replica.wal, engine, verified) orelse return null;
        defer change.deinit(self.alloc);
        defer slot.endProposal();
        const start = engine.log.lastIndex();
        const index = std.math.add(u64, start, 1) catch return error.InvalidCheckpointActivation;
        const term = engine.status().hard.current_term;
        defer self.notifyProgress();
        self.runtime_host.proposeConfChangeV2(group_id, change) catch |err| {
            if (engine.log.lastIndex() != start) return error.MetadataMutationOutcomeUnknown;
            return mapGroupActivityError(err);
        };
        if (engine.log.lastIndex() != index or engine.pending_conf_index != index or slot.permit != null)
            return error.MetadataMutationOutcomeUnknown;
        return .{ .term = term, .index = index };
    }

    pub fn raftStatus(self: *Host, group_id: u64) ?raft_engine.core.Status {
        const grp = self.runtime_host.group(group_id) orelse return null;
        return grp.status();
    }

    /// Returns the Raft term stored at an exact log position. Callers use this
    /// together with the applied watermark to distinguish their accepted entry
    /// from a higher-term replacement at the same index.
    pub fn raftTermAt(self: *Host, group_id: u64, index: u64) !u64 {
        const grp = self.runtime_host.group(group_id) orelse return error.UnknownGroup;
        return try grp.termAt(index);
    }

    pub fn raftTermAtTrackedProposalReceipt(self: *Host, group_id: u64, term: u64, index: u64) !u64 {
        return try self.runtime_host.termAtTrackedProposalReceipt(group_id, term, index);
    }

    pub fn leaderId(self: *Host, group_id: u64) ?u64 {
        const raft_status = self.raftStatus(group_id) orelse return null;
        return raft_status.soft.leader_id;
    }

    pub fn isLocalLeader(self: *Host, group_id: u64) bool {
        const raft_status = self.raftStatus(group_id) orelse return false;
        return raft_status.soft.role == .leader and raft_status.soft.leader_id != null and raft_status.soft.leader_id == raft_status.id;
    }

    fn noteBootstrapPreparing(
        self: *Host,
        group_id: u64,
        kind: BootstrapStatusKind,
        restore: ?catalog.BackupRestoreBootstrapRecord,
    ) void {
        self.metrics.backup_bootstrap_attempts += 1;
        self.updateBootstrapStatus(group_id, kind, .preparing, null, restore, true);
    }

    fn noteBootstrapSuccess(
        self: *Host,
        group_id: u64,
        kind: BootstrapStatusKind,
        restore: ?catalog.BackupRestoreBootstrapRecord,
    ) void {
        self.metrics.backup_bootstrap_successes += 1;
        self.updateBootstrapStatus(group_id, kind, .succeeded, null, restore, false);
    }

    fn noteBootstrapFailure(
        self: *Host,
        group_id: u64,
        kind: BootstrapStatusKind,
        err: anyerror,
        restore: ?catalog.BackupRestoreBootstrapRecord,
    ) void {
        if (err == error.GenerationDurabilityUncertain) {
            self.metrics.backup_bootstrap_durability_pending += 1;
            self.updateBootstrapStatus(group_id, kind, .durability_pending, @errorName(err), restore, false);
            return;
        }
        self.metrics.backup_bootstrap_failures += 1;
        self.updateBootstrapStatus(group_id, kind, .failed, @errorName(err), restore, false);
    }

    fn updateBootstrapStatus(
        self: *Host,
        group_id: u64,
        kind: BootstrapStatusKind,
        phase: BootstrapStatusPhase,
        last_error: ?[]const u8,
        restore: ?catalog.BackupRestoreBootstrapRecord,
        bump_attempt: bool,
    ) void {
        const now_ms: u64 = @intCast(@divTrunc(self.monotonicNs(), std.time.ns_per_ms));
        if (self.bootstrap_statuses.getPtr(group_id)) |existing| {
            if (existing.last_error) |msg| self.alloc.free(msg);
            if (existing.backup_id) |value| self.alloc.free(value);
            if (existing.snapshot_path) |value| self.alloc.free(value);
            existing.last_error = null;
            existing.backup_id = null;
            existing.snapshot_path = null;
            if (last_error) |msg| {
                existing.last_error = self.alloc.dupe(u8, msg) catch null;
            }
            if (restore) |record| {
                existing.backup_id = self.alloc.dupe(u8, record.backup_id) catch null;
                existing.snapshot_path = self.alloc.dupe(u8, record.snapshot_path) catch null;
            }
            existing.kind = kind;
            existing.phase = phase;
            existing.last_updated_at_millis = now_ms;
            if (bump_attempt) existing.attempts += 1;
            return;
        }

        var owned = OwnedBootstrapStatus{
            .kind = kind,
            .phase = phase,
            .attempts = if (bump_attempt) 1 else 0,
            .last_updated_at_millis = now_ms,
            .last_error = null,
            .backup_id = null,
            .snapshot_path = null,
        };
        if (last_error) |msg| owned.last_error = self.alloc.dupe(u8, msg) catch null;
        if (restore) |record| {
            owned.backup_id = self.alloc.dupe(u8, record.backup_id) catch null;
            owned.snapshot_path = self.alloc.dupe(u8, record.snapshot_path) catch null;
        }
        self.bootstrap_statuses.put(self.alloc, group_id, owned) catch {
            if (owned.last_error) |msg| self.alloc.free(msg);
            if (owned.backup_id) |value| self.alloc.free(value);
            if (owned.snapshot_path) |value| self.alloc.free(value);
        };
    }

    fn clearBootstrapStatus(self: *Host, group_id: u64) void {
        if (self.bootstrap_statuses.fetchRemove(group_id)) |entry| {
            var bootstrap_status = entry.value;
            bootstrap_status.deinit(self.alloc);
        }
    }
};

pub const HttpHost = struct {
    worker_leases: [5]?backend_runtime_mod.BackendRuntime.WorkerLease = @splat(null),
    alloc: std.mem.Allocator,
    cfg: HttpHostConfig,
    deps: HttpHostDeps,
    executor: ?*transport.StdHttpExecutor,
    request_executor: transport.RequestExecutor,
    transport_stack: *transport.HttpTransportStack,
    owned_snapshot_resolver: ?*PeerSnapshotTargetResolver,
    owned_snapshot_store: ?*transport.FileSnapshotStore,
    host: *Host,
    batch_handler: *transport.HostBatchHandler,
    server: *transport.HttpServer,
    listener: ?*transport.StdHttpListener,

    pub fn init(alloc: std.mem.Allocator, configured: HttpHostConfig, deps: HttpHostDeps) !HttpHost {
        var cfg = configured;
        cfg.executor = try peerHttpExecutorConfig(cfg.executor);
        if (deps.request_executor != null and (cfg.executor.tls_key_exchange.requiresTls() or
            cfg.executor.https_profile != .inherit or cfg.executor.tls_ca_file != null))
            return error.RaftTlsPolicyRequiresNativeExecutor;
        var worker_leases: [5]?backend_runtime_mod.BackendRuntime.WorkerLease = @splat(null);
        errdefer for (&worker_leases) |*slot| {
            if (slot.*) |*lease| lease.release();
        };
        var listener_config = cfg.listener;

        var executor: ?*transport.StdHttpExecutor = null;
        const request_executor = if (deps.request_executor) |override| override else blk: {
            const owned = try alloc.create(transport.StdHttpExecutor);
            errdefer alloc.destroy(owned);
            if (deps.backend_runtime) |backend_runtime| {
                if (backend_runtime.raftOutboundIoImpl()) |io_impl| {
                    try owned.initSharedInPlaceFallible(alloc, cfg.executor, io_impl);
                } else {
                    try owned.initInPlaceFallible(alloc, cfg.executor);
                }
            } else {
                try owned.initInPlaceFallible(alloc, cfg.executor);
            }
            errdefer owned.deinit();
            executor = owned;
            break :blk owned.executor();
        };

        errdefer if (executor) |owned| {
            owned.deinit();
            alloc.destroy(owned);
        };

        const transport_stack = try alloc.create(transport.HttpTransportStack);
        errdefer alloc.destroy(transport_stack);
        const owned_snapshot_resolver = if (deps.snapshot_resolver == null) blk: {
            const peer = deps.host.peer_resolver orelse break :blk null;
            const resolver = try alloc.create(PeerSnapshotTargetResolver);
            resolver.* = .{ .peer_resolver = peer };
            break :blk resolver;
        } else null;
        errdefer if (owned_snapshot_resolver) |resolver| alloc.destroy(resolver);
        const snapshot_resolver = if (deps.snapshot_resolver) |resolver|
            resolver
        else if (owned_snapshot_resolver) |resolver|
            resolver.resolver()
        else
            null;
        const transport_io = if (deps.backend_runtime) |runtime| runtime.raftOutboundIo() else null;
        var transport_config = cfg.transport;
        if (deps.backend_runtime) |runtime| {
            if (transport_config.driver.async_send_worker_count > 0) {
                worker_leases[0] = try runtime.acquireWorkers(.{ .capacity = transport_config.driver.async_send_worker_count });
                transport_config.driver.sender_io = worker_leases[0].?.io();
            }
            if (transport_config.snapshot.async_send_worker_count > 0) {
                worker_leases[1] = try runtime.acquireWorkers(.{ .capacity = transport_config.snapshot.async_send_worker_count });
                transport_config.snapshot.sender_io = worker_leases[1].?.io();
            }
            // StdHttpListener owns native sockets. Hybrid fixtures retain its
            // native scheduling fallback; a virtual lane must never block in accept.
            if (!deps.listener_disabled and !runtime.usesBorrowedIo()) {
                worker_leases[2] = try runtime.acquireWorkers(.{ .stack_size = cfg.listener.thread_stack_size });
                worker_leases[3] = try runtime.acquireWorkers(.{ .stack_size = @import("antfly_local_sources").runtime_thread_config.minimum_partitioned_stack_size });
                listener_config.accept_io = worker_leases[2].?.io();
                listener_config.observer_io = worker_leases[3].?.io();
            }
            if (deps.snapshot_store == null) worker_leases[4] = try runtime.acquireWorkers(.{});
        }
        // V1 snapshots are one HTTP body in both directions. Bound publication
        // by the stricter listener/executor ceiling so a default-compatible
        // host cannot accept an artifact that another host cannot fetch.
        transport_config.snapshot.legacy_fallback_max_request_bytes = @min(
            transport_config.snapshot.legacy_fallback_max_request_bytes,
            @min(cfg.listener.max_request_bytes, cfg.executor.max_response_bytes),
        );
        if (transport_config.snapshot.legacy_fallback_max_request_bytes == 0)
            return error.InvalidSnapshotTransferLimits;
        // V2 chunks cross the same request/response boundary. Preserve the
        // operator's requested size when valid and otherwise reduce it to the
        // largest end-to-end safe chunk instead of failing only during fetch.
        transport_config.snapshot.chunk_size = @min(
            transport_config.snapshot.chunk_size,
            @min(
                snapshot_transfer.max_chunk_bytes,
                @min(cfg.listener.max_request_bytes, cfg.executor.max_response_bytes),
            ),
        );
        if (transport_config.snapshot.chunk_size < snapshot_transfer.min_chunk_bytes)
            return error.InvalidSnapshotTransferLimits;
        // The std Threaded timeout path uses process signals for cancellation.
        // Keep each asynchronous peer lane on an independent I/O pool so one
        // canceled request cannot interrupt another lane's connect syscall.
        transport_config.driver.isolated_worker_executors = executor != null;
        transport_config.driver.isolated_worker_executor_config = cfg.executor;
        if (transport_config.driver.isolated_worker_executors and cfg.executor.tls_key_exchange.requiresTls()) {
            // Each sender owns its own client. Retain its authenticated peer
            // connections so each batch does not start a fresh handshake.
            transport_config.driver.isolated_worker_executor_config.keep_alive = true;
            transport_config.driver.isolated_worker_executor_config.reuse_resolved_connections = true;
        }
        transport_stack.* = try transport.HttpTransportStack.init(
            alloc,
            transport_config,
            request_executor,
            transport_io,
            snapshot_resolver,
        );
        errdefer transport_stack.deinit();

        const owned_snapshot_store = if (deps.snapshot_store == null) blk: {
            const snapshot_store = try alloc.create(transport.FileSnapshotStore);
            errdefer alloc.destroy(snapshot_store);
            snapshot_store.* = try transport.FileSnapshotStore.init(alloc, .{
                .root_dir = cfg.transport.snapshot.root_dir,
                .max_snapshot_bytes = @min(cfg.max_snapshot_bytes, transport_config.snapshot.max_snapshot_bytes),
                // Inbound acceptance is a protocol/listener property, not the
                // local client's outbound chunk preference. Peers negotiate
                // this independently through the capability endpoint.
                .max_chunk_bytes = @min(snapshot_transfer.max_chunk_bytes, cfg.listener.max_request_bytes),
                .artifact_policy = cfg.snapshot_artifact_policy,
                .maintenance_io = if (worker_leases[4]) |*lease| lease.io() else null,
            });
            break :blk snapshot_store;
        } else null;
        errdefer if (owned_snapshot_store) |snapshot_store| {
            snapshot_store.deinit();
            alloc.destroy(snapshot_store);
        };

        const host = try alloc.create(Host);
        errdefer alloc.destroy(host);
        var host_deps = deps.host;
        // Host synchronization and reconciliation use the owner runtime. The
        // outbound transport lane may have its own capacity and Io identity.
        if (deps.backend_runtime) |runtime| if (runtime.io()) |io| {
            host_deps.io = io;
        };
        host_deps.runtime_hooks = mergeRuntimeHooks(host_deps.runtime_hooks, transport_stack.runtimeHooks());
        if (transport_config.snapshot.managed_peer_authority) |authority| host_deps.managed_bootstrap_authority = authority;
        host.* = Host.init(alloc, cfg.host, host_deps);
        errdefer host.deinit();

        const batch_handler = try alloc.create(transport.HostBatchHandler);
        errdefer alloc.destroy(batch_handler);
        batch_handler.* = .{ .host = host };

        const server = try alloc.create(transport.HttpServer);
        errdefer alloc.destroy(server);
        server.* = transport_stack.makeServer(
            batch_handler.handler(),
            if (deps.snapshot_store) |snapshot_store| snapshot_store else if (owned_snapshot_store) |snapshot_store| snapshot_store.store() else null,
            batch_handler.snapshotHandler(),
        );
        server.quepaxa_peer = deps.quepaxa_peer;

        const listener = if (deps.listener_disabled) null else blk: {
            const owned = try alloc.create(transport.StdHttpListener);
            errdefer alloc.destroy(owned);
            owned.* = if (deps.backend_runtime) |backend_runtime|
                if (backend_runtime.raftInboundIoImpl()) |io_impl|
                    transport.StdHttpListener.initShared(alloc, listener_config, server.executor(), io_impl)
                else
                    transport.StdHttpListener.init(alloc, listener_config, server.executor())
            else
                transport.StdHttpListener.init(alloc, listener_config, server.executor());
            break :blk owned;
        };

        return .{
            .alloc = alloc,
            .cfg = cfg,
            .deps = deps,
            .executor = executor,
            .request_executor = request_executor,
            .worker_leases = worker_leases,
            .transport_stack = transport_stack,
            .owned_snapshot_resolver = owned_snapshot_resolver,
            .owned_snapshot_store = owned_snapshot_store,
            .host = host,
            .batch_handler = batch_handler,
            .server = server,
            .listener = listener,
        };
    }

    pub fn deinit(self: *HttpHost) void {
        if (self.listener) |listener| {
            listener.deinit();
            self.alloc.destroy(listener);
        }
        self.alloc.destroy(self.server);
        self.alloc.destroy(self.batch_handler);
        self.host.deinit();
        self.alloc.destroy(self.host);
        self.transport_stack.deinit();
        self.alloc.destroy(self.transport_stack);
        if (self.owned_snapshot_resolver) |resolver| self.alloc.destroy(resolver);
        if (self.owned_snapshot_store) |snapshot_store| {
            snapshot_store.deinit();
            self.alloc.destroy(snapshot_store);
        }
        if (self.executor) |executor| {
            executor.deinit();
            self.alloc.destroy(executor);
        }
        for (&self.worker_leases) |*slot| {
            if (slot.*) |*lease| lease.release();
        }
        self.* = undefined;
    }

    pub fn start(self: *HttpHost) !void {
        const listener = self.listener orelse return error.HttpListenerDisabled;
        try listener.start();
    }

    pub fn stop(self: *HttpHost) void {
        if (self.listener) |listener| listener.stop();
    }

    pub fn beginTransportShutdown(self: *HttpHost) void {
        self.transport_stack.beginShutdown();
        if (self.owned_snapshot_store) |store| store.beginShutdown();
    }

    pub fn baseUri(self: *const HttpHost, alloc: std.mem.Allocator) ![]u8 {
        const listener = self.listener orelse return error.HttpListenerDisabled;
        return try listener.baseUri(alloc);
    }

    /// Shared bounded outbound I/O used for small control-plane fan-outs.
    /// Callers must still provide request-level deadlines.
    pub fn outboundIo(self: *const HttpHost) std.Io {
        return self.transport_stack.driver.io;
    }

    pub fn metricsSnapshot(self: *const HttpHost) HostMetrics {
        var snapshot = self.host.metricsSnapshot();
        const async_send = self.transport_stack.asyncSendMetricsSnapshot();
        snapshot.async_send_enqueued = async_send.enqueued;
        snapshot.async_send_failed = async_send.failed;
        snapshot.async_send_retried = async_send.retried;
        snapshot.async_send_dropped = async_send.dropped;
        snapshot.async_send_queue_full = async_send.queue_full;
        snapshot.async_send_peer_queue_full = async_send.peer_queue_full;
        snapshot.async_send_pending = async_send.pending;
        snapshot.async_send_retained_bytes = async_send.retained_bytes;
        snapshot.async_send_retained_frames = async_send.retained_frames;
        const async_snapshot_send = self.transport_stack.asyncSnapshotSendMetricsSnapshot();
        snapshot.async_snapshot_send_enqueued = async_snapshot_send.enqueued;
        snapshot.async_snapshot_send_failed = async_snapshot_send.failed;
        snapshot.async_snapshot_send_retried = async_snapshot_send.retried;
        snapshot.async_snapshot_send_dropped = async_snapshot_send.dropped;
        snapshot.async_snapshot_send_deduplicated = async_snapshot_send.deduplicated;
        snapshot.async_snapshot_send_queue_full = async_snapshot_send.queue_full;
        snapshot.async_snapshot_send_peer_queue_full = async_snapshot_send.peer_queue_full;
        snapshot.async_snapshot_send_admission_deferred = async_snapshot_send.admission_deferred;
        snapshot.async_snapshot_send_reservation_rollbacks = async_snapshot_send.reservation_rollbacks;
        snapshot.async_snapshot_send_completions_delivered = async_snapshot_send.completions_delivered;
        snapshot.async_snapshot_send_completions_failed = async_snapshot_send.completions_failed;
        snapshot.async_snapshot_send_pending = async_snapshot_send.pending;
        snapshot.async_snapshot_send_pending_bytes = async_snapshot_send.pending_bytes;
        snapshot.async_snapshot_send_reserved = async_snapshot_send.reserved;
        snapshot.async_snapshot_send_reserved_bytes = async_snapshot_send.reserved_bytes;
        snapshot.async_snapshot_send_pending_completions = async_snapshot_send.pending_completions;
        return snapshot;
    }

    pub fn status(self: *HttpHost, group_id: u64) HostedReplicaStatus {
        return self.host.status(group_id);
    }

    pub fn quarantineStatus(self: *const HttpHost, group_id: u64) ?raft_engine.runtime.GroupQuarantine {
        return self.host.quarantineStatus(group_id);
    }

    pub fn listQuarantines(
        self: *const HttpHost,
        alloc: std.mem.Allocator,
    ) ![]raft_engine.runtime.multi_raft.GroupQuarantineStatus {
        return try self.host.listQuarantines(alloc);
    }

    pub fn resumeQuarantinedGroup(
        self: *HttpHost,
        group_id: u64,
        options: raft_engine.runtime.multi_raft.ResumeQuarantineOptions,
    ) !void {
        try self.host.resumeQuarantinedGroup(group_id, options);
    }

    pub fn bootstrapStatus(self: *const HttpHost, group_id: u64) ?BootstrapStatus {
        return self.host.bootstrapStatus(group_id);
    }

    pub fn listBootstrapStatuses(self: *const HttpHost, alloc: std.mem.Allocator) ![]BootstrapStatus {
        return try self.host.listBootstrapStatuses(alloc);
    }

    pub fn ensureReplica(self: *HttpHost, record: catalog.ReplicaRecord) !raft_engine.runtime.EnsureReplicaResult {
        return try self.host.ensureReplica(record);
    }

    pub fn removeReplica(self: *HttpHost, group_id: u64) !void {
        try self.host.removeReplica(group_id);
    }

    pub fn refreshPeerEndpoints(self: *HttpHost, group_id: u64, node_id: u64) !usize {
        return try self.host.refreshPeerEndpoints(group_id, node_id);
    }

    pub fn upsertResolvedPeerEndpoints(self: *HttpHost, group_id: u64, node_id: u64, endpoints: []const peer_resolver.PeerEndpoint) !usize {
        return try self.host.upsertResolvedPeerEndpoints(group_id, node_id, endpoints);
    }

    pub fn removePeerRoute(self: *HttpHost, group_id: u64, node_id: u64) !bool {
        return try self.host.removePeerRoute(group_id, node_id);
    }

    pub fn runRound(self: *HttpHost, max_tick_groups: usize, max_ready_steps: usize) !raft_engine.runtime.multi_raft.HostRound {
        return try self.host.runRound(max_tick_groups, max_ready_steps);
    }

    pub fn runRoundBounded(
        self: *HttpHost,
        max_inbound_messages: usize,
        max_tick_groups: usize,
        max_ready_steps: usize,
    ) !raft_engine.runtime.multi_raft.HostRound {
        return try self.host.runRoundBounded(max_inbound_messages, max_tick_groups, max_ready_steps);
    }

    pub fn runProgressRoundBounded(
        self: *HttpHost,
        max_inbound_messages: usize,
        max_ready_steps: usize,
    ) !raft_engine.runtime.multi_raft.HostRound {
        return try self.host.runProgressRoundBounded(max_inbound_messages, max_ready_steps);
    }

    pub fn campaignGroup(self: *HttpHost, group_id: u64) !void {
        try self.host.campaignGroup(group_id);
    }

    pub fn propose(self: *HttpHost, group_id: u64, data: []const u8) !void {
        try self.host.propose(group_id, data);
    }

    pub fn proposeWithReceipt(self: *HttpHost, group_id: u64, data: []const u8, accepted_index: *?u64) !void {
        try self.host.proposeWithReceipt(group_id, data, accepted_index);
    }

    pub fn proposeBatchWithReceipt(
        self: *HttpHost,
        group_id: u64,
        payloads: []const []const u8,
        accepted_first_index: *?u64,
        accepted_last_index: *?u64,
    ) !void {
        try self.host.proposeBatchWithReceipt(
            group_id,
            payloads,
            accepted_first_index,
            accepted_last_index,
        );
    }

    pub fn transferLeader(self: *HttpHost, group_id: u64, transferee: u64) !void {
        try self.host.transferLeader(group_id, transferee);
    }

    pub fn forgetLeader(self: *HttpHost, group_id: u64) !void {
        try self.host.forgetLeader(group_id);
    }

    pub fn readIndex(self: *HttpHost, group_id: u64, request_ctx: []const u8) !void {
        try self.host.readIndex(group_id, request_ctx);
    }

    pub fn proposeConfChange(self: *HttpHost, group_id: u64, conf_change: raft_engine.core.ConfChange) !void {
        try self.host.proposeConfChange(group_id, conf_change);
    }

    pub fn proposeConfChangeV2(self: *HttpHost, group_id: u64, conf_change: raft_engine.core.ConfChangeV2) !void {
        try self.host.proposeConfChangeV2(group_id, conf_change);
    }

    pub fn raftStatus(self: *HttpHost, group_id: u64) ?raft_engine.core.Status {
        return self.host.raftStatus(group_id);
    }

    pub fn raftTermAt(self: *HttpHost, group_id: u64, index: u64) !u64 {
        return try self.host.raftTermAt(group_id, index);
    }

    pub fn leaderId(self: *HttpHost, group_id: u64) ?u64 {
        return self.host.leaderId(group_id);
    }

    pub fn isLocalLeader(self: *HttpHost, group_id: u64) bool {
        return self.host.isLocalLeader(group_id);
    }
};

pub fn mergeRuntimeHooks(base: RuntimeHooks, overlay: RuntimeHooks) RuntimeHooks {
    var merged = base;
    if (overlay.transport != null) merged.transport = overlay.transport;
    if (overlay.snapshot_transport != null) merged.snapshot_transport = overlay.snapshot_transport;
    if (overlay.group_storage != null) merged.group_storage = overlay.group_storage;
    if (overlay.disk_batcher != null) merged.disk_batcher = overlay.disk_batcher;
    if (overlay.state_machine != null) merged.state_machine = overlay.state_machine;
    if (overlay.apply_queue != null) merged.apply_queue = overlay.apply_queue;
    if (overlay.snapshot_throttle != null) merged.snapshot_throttle = overlay.snapshot_throttle;
    if (overlay.backpressure != null) merged.backpressure = overlay.backpressure;
    if (overlay.replica_catalog != null) merged.replica_catalog = overlay.replica_catalog;
    if (overlay.replica_factory != null) merged.replica_factory = overlay.replica_factory;
    return merged;
}

test "host rejects stale prepared peer endpoints" {
    var resolver = peer_resolver.MemoryPeerResolver.init(std.testing.allocator);
    defer resolver.deinit();
    try resolver.upsert(9, 2, &.{.{
        .protocol = .http,
        .address = "http://old",
    }});
    var host = Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{
        .peer_resolver = resolver.resolver(),
    });
    defer host.deinit();

    var prepared = try host.preparePeerEndpoints(9, 2);
    defer prepared.deinit(std.testing.allocator);
    try resolver.upsert(9, 2, &.{.{
        .protocol = .http,
        .address = "http://new",
    }});
    try std.testing.expectError(error.PeerRouteChanged, host.commitPreparedPeerEndpoints(&prepared));
}

test "host can ensure and remove a replica" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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
                .bootstrap = switch (record.bootstrap_mode) {
                    .quepaxa_genesis => unreachable,
                    .empty => .empty,
                    .persisted => .persisted,
                    .native_raft_return => return error.ReplicaAdmissionRejected,
                    .fetch_snapshot => .persisted,
                },
            };
        }

        fn freeDescriptor(ptr: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = alloc;
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    const RemovalCatalog = struct {
        fail_remove: bool = true,
        remove_calls: usize = 0,
        prepared_active: bool = false,

        fn iface(self: *@This()) catalog.ReplicaCatalog {
            return .{
                .ptr = self,
                .vtable = &.{
                    .upsert_replica = upsertReplica,
                    .remove_replica = removeReplica,
                    .contains_replica = containsReplica,
                    .list_replicas = listReplicas,
                    .snapshot_replicas = snapshotReplicas,
                    .read_replica = readReplica,
                    .revision = revision,
                    .apply_batch = applyBatch,
                    .prepare_batch = prepareBatch,
                },
            };
        }

        fn upsertReplica(_: *anyopaque, _: catalog.ReplicaRecord) !void {}

        fn removeReplica(ptr: *anyopaque, _: u64) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.remove_calls += 1;
            if (self.fail_remove) return error.InjectedCatalogRemovalFailure;
            return true;
        }

        fn containsReplica(_: *anyopaque, _: u64) bool {
            return true;
        }

        fn listReplicas(_: *anyopaque, alloc: std.mem.Allocator) ![]catalog.ReplicaRecord {
            return try alloc.alloc(catalog.ReplicaRecord, 0);
        }

        fn snapshotReplicas(ptr: *anyopaque, alloc: std.mem.Allocator) !catalog.ReplicaCatalogSnapshot {
            return .{
                .token = revision(ptr),
                .records = try listReplicas(ptr, alloc),
            };
        }

        fn readReplica(ptr: *anyopaque, alloc: std.mem.Allocator, group_id: u64) !catalog.ReplicaCatalogPoint {
            _ = ptr;
            _ = alloc;
            _ = group_id;
            return .{ .token = .{ .revision = 1 }, .record = null };
        }

        fn revision(_: *anyopaque) catalog.ReplicaCatalogToken {
            return .{ .revision = 1 };
        }

        fn applyBatch(
            _: *anyopaque,
            _: catalog.ReplicaCatalogToken,
            _: []const catalog.ReplicaRecord,
            _: []const u64,
        ) !catalog.ReplicaCatalogToken {
            return .{ .revision = 1 };
        }

        fn prepareBatch(
            ptr: *anyopaque,
            _: catalog.ReplicaCatalogToken,
            _: []const catalog.ReplicaRecord,
            _: []const u64,
        ) !catalog.PreparedReplicaCatalogBatch {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.prepared_active) return error.PreparedCatalogBatchInUse;
            self.prepared_active = true;
            return .{
                .ptr = self,
                .vtable = &.{
                    .commit = commitPrepared,
                    .deinit = deinitPrepared,
                },
            };
        }

        fn commitPrepared(ptr: *anyopaque) !catalog.ReplicaCatalogToken {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.prepared_active) return error.InvalidPreparedCatalogBatch;
            self.prepared_active = false;
            return .{ .revision = 1 };
        }

        fn deinitPrepared(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.prepared_active = false;
        }
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var replica_catalog = RemovalCatalog{};
    var host = Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{
        .descriptor_factory = factory.iface(),
        .replica_catalog = replica_catalog.iface(),
    });
    defer host.deinit();

    _ = try host.ensureReplica(.{
        .group_id = 41,
        .replica_id = 1,
        .local_node_id = 1,
    });
    try std.testing.expectEqual(.active, host.status(41));
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().hosted_groups);

    try std.testing.expectError(error.InjectedCatalogRemovalFailure, host.removeReplica(41));
    try std.testing.expectEqual(.active, host.status(41));

    replica_catalog.fail_remove = false;
    try host.removeReplica(41);
    try std.testing.expectEqual(.absent, host.status(41));
    try std.testing.expectEqual(@as(usize, 2), replica_catalog.remove_calls);
}

test "host rejects live snapshot uploads addressed to another node" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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
                .bootstrap = .empty,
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
    var host = Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{
        .descriptor_factory = factory.iface(),
    });
    defer host.deinit();

    _ = try host.ensureReplica(.{
        .group_id = 41,
        .replica_id = 1,
        .local_node_id = 1,
    });

    const voters = try std.testing.allocator.dupe(u64, &[_]u64{1});
    const data = try std.testing.allocator.dupe(u8, "wrong-target");
    try std.testing.expectError(error.SnapshotUploadTargetMismatch, host.handleSnapshotUpload(.{
        .group_id = 41,
        .from = 2,
        .to = 3,
        .term = 7,
        .snapshot = .{
            .metadata = .{
                .index = 1,
                .term = 1,
                .conf_state = .{ .voters = voters },
            },
            .data = data,
        },
    }));
}

test "host queues live snapshot uploads for runtime round" {
    const WakeProbe = struct {
        calls: usize = 0,
        fn notify(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
        }
    };
    var wake_probe: WakeProbe = .{};
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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
                .bootstrap = .empty,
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
    var host = Host.init(std.testing.allocator, .{
        .local_node_id = 1,
        .max_pending_inbound_snapshot_bytes = "queued-snapshot".len,
    }, .{
        .descriptor_factory = factory.iface(),
    });
    defer host.deinit();

    _ = try host.ensureReplica(.{
        .group_id = 41,
        .replica_id = 1,
        .local_node_id = 1,
    });

    const voters = try std.testing.allocator.dupe(u64, &[_]u64{1});
    const data = try std.testing.allocator.dupe(u8, "queued-snapshot");
    try host.registerProgressWake(.{ .ptr = &wake_probe, .notify_fn = WakeProbe.notify });
    defer host.releaseProgressWake();
    try std.testing.expectEqual(@as(usize, 0), wake_probe.calls);
    try host.handleSnapshotUpload(.{
        .group_id = 41,
        .from = 2,
        .to = 1,
        .term = 7,
        .snapshot = .{
            .metadata = .{
                .index = 1,
                .term = 1,
                .conf_state = .{ .voters = voters },
            },
            .data = data,
        },
    });

    try std.testing.expectEqual(@as(usize, 1), host.metrics.inbound_message_enqueues);
    try std.testing.expectEqual(@as(usize, 1), host.metrics.pending_inbound_messages);
    try std.testing.expectEqual(@as(usize, "queued-snapshot".len), host.metricsSnapshot().pending_inbound_snapshot_bytes);
    try std.testing.expectEqual(@as(usize, 1), wake_probe.calls);
    try std.testing.expectEqual(@as(usize, 0), host.metrics.inbound_message_drains);
    try std.testing.expectError(error.SnapshotAdmissionBackpressure, host.admitSnapshotUpload(.{
        .group_id = 41,
        .to = 1,
        .data_len = 1,
    }));
    try std.testing.expectEqual(@as(usize, 1), host.metricsSnapshot().inbound_snapshot_admission_denials);

    _ = try host.runRoundBounded(1, 1, 1);
    try std.testing.expectEqual(@as(usize, 1), host.metrics.inbound_message_drains);
    try std.testing.expectEqual(@as(usize, 0), host.metrics.pending_inbound_messages);
    try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_inbound_snapshot_bytes);
}

test "host drops stale inbound peer batch groups without leaking pending storage" {
    const WakeProbe = struct {
        calls: usize = 0,
        fn notify(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
        }
    };
    var wake_probe: WakeProbe = .{};
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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
                .bootstrap = .empty,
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
    var host = Host.init(std.testing.allocator, .{
        .local_node_id = 1,
        .runtime = .{ .max_single_apply_ready_bytes = 1 },
    }, .{
        .descriptor_factory = factory.iface(),
    });
    defer host.deinit();

    _ = try host.ensureReplica(.{
        .group_id = 41,
        .replica_id = 1,
        .local_node_id = 1,
    });

    const known_msg_a = raft_engine.core.Message{
        .msg_type = .heartbeat,
        .from = 2,
        .to = 1,
        .term = 1,
    };
    const known_msg_b = raft_engine.core.Message{
        .msg_type = .heartbeat,
        .from = 2,
        .to = 1,
        .term = 1,
    };
    const stale_msg = raft_engine.core.Message{
        .msg_type = .heartbeat,
        .from = 2,
        .to = 1,
        .term = 1,
    };
    try host.enqueueInboundBatch(.{
        .peer_id = 1,
        .groups = (&[_]raft_engine.runtime.transport_iface.GroupMessageBatch{
            .{
                .group_id = 41,
                .messages = (&[_]raft_engine.core.Message{ known_msg_a, known_msg_b })[0..],
            },
            .{
                .group_id = 99,
                .messages = (&[_]raft_engine.core.Message{stale_msg})[0..],
            },
        })[0..],
    });

    try std.testing.expectEqual(@as(usize, 2), host.metrics.inbound_message_enqueues);
    try std.testing.expectEqual(@as(usize, 2), host.metrics.pending_inbound_messages);

    try host.registerProgressWake(.{ .ptr = &wake_probe, .notify_fn = WakeProbe.notify });
    defer host.releaseProgressWake();
    try std.testing.expectEqual(@as(usize, 1), wake_probe.calls);
    try std.testing.expectError(error.RaftProgressAlreadyOwned, host.registerProgressWake(.{ .ptr = &wake_probe, .notify_fn = WakeProbe.notify }));

    _ = try host.runRoundBounded(1, 1, 1);
    try std.testing.expectEqual(@as(usize, 1), host.metrics.inbound_message_drains);
    try std.testing.expectEqual(@as(usize, 1), host.metrics.pending_inbound_messages);
    try std.testing.expectEqual(@as(usize, 2), wake_probe.calls);

    _ = try host.runRoundBounded(1, 1, 1);
    try std.testing.expectEqual(@as(usize, 2), host.metrics.inbound_message_drains);
    try std.testing.expectEqual(@as(usize, 0), host.metrics.pending_inbound_messages);
    try std.testing.expectEqual(@as(usize, 2), wake_probe.calls);

    // A single poisoned group must not terminate the shared progress driver.
    try host.campaignGroup(41);
    _ = try host.runRoundBounded(0, 1, 1);
    try std.testing.expectEqual(.quarantined, host.status(41));
    try std.testing.expectError(error.GroupLeaderUnavailable, host.campaignGroup(41));

    try host.enqueueInboundBatch(.{
        .peer_id = 1,
        .groups = (&[_]raft_engine.runtime.transport_iface.GroupMessageBatch{.{
            .group_id = 41,
            .messages = (&[_]raft_engine.core.Message{known_msg_a})[0..],
        }})[0..],
    });
    _ = try host.runRoundBounded(1, 1, 1);
    try std.testing.expectEqual(@as(usize, 1), host.metrics.quarantined_inbound_message_drops);
    try std.testing.expectEqual(@as(usize, 0), host.metrics.pending_inbound_messages);
}

test "host invokes backup restore bootstrapper exactly once before creating a replica" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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
        count: usize = 0,
        last_group_id: u64 = 0,
        last_snapshot_path: []const u8 = "",

        fn iface(self: *@This()) BackupRestoreBootstrapper {
            return .{
                .ptr = self,
                .vtable = &.{
                    .prepare_backup_restore = prepareBackupRestore,
                },
            };
        }

        fn prepareBackupRestore(ptr: *anyopaque, record: catalog.ReplicaRecord) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const restore = record.backup_restore_bootstrap orelse return error.MissingBootstrapRecord;
            self.count += 1;
            self.last_group_id = record.group_id;
            self.last_snapshot_path = restore.snapshot_path;
        }
    };

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var bootstrapper = Bootstrapper{};
    var host = Host.init(std.testing.allocator, .{
        .local_node_id = 1,
        // The injected bootstrapper owns preparation. This deliberately invalid
        // fallback root proves ensureReplica does not force a second path restore
        // after the raft group becomes active.
        .replica_root_dir = "/tmp/antfly-bootstrap-must-not-run-path-restore",
    }, .{
        .descriptor_factory = factory.iface(),
        .backup_restore_bootstrapper = bootstrapper.iface(),
    });
    defer host.deinit();

    _ = try host.ensureReplica(.{
        .group_id = 91,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .fetch_snapshot,
        .backup_restore_bootstrap = .{
            .backup_id = "snap-91",
            .artifact_backup_id = "snap-91",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap-91/groups/91",
            .connection = "backup-store",
            .artifact_size_bytes = 4096,
            .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
    });

    try std.testing.expectEqual(@as(usize, 1), bootstrapper.count);
    try std.testing.expectEqual(@as(u64, 91), bootstrapper.last_group_id);
    try std.testing.expectEqualStrings("snap-91/groups/91", bootstrapper.last_snapshot_path);
    try std.testing.expectEqual(.active, host.status(91));
    const bootstrap_status = host.bootstrapStatus(91) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(.backup_db_snapshot_restore, bootstrap_status.kind);
    try std.testing.expectEqual(.succeeded, bootstrap_status.phase);
    try std.testing.expectEqual(@as(u64, 1), bootstrap_status.attempts);
    try std.testing.expect(bootstrap_status.last_updated_at_millis > 0);
    try std.testing.expect(bootstrap_status.last_error == null);
    try std.testing.expectEqualStrings("snap-91", bootstrap_status.backup_id orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-91/groups/91", bootstrap_status.snapshot_path orelse return error.TestExpectedEqual);
    const host_metrics = host.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), host_metrics.backup_bootstrap_attempts);
    try std.testing.expectEqual(@as(usize, 1), host_metrics.backup_bootstrap_successes);
    try std.testing.expectEqual(@as(usize, 0), host_metrics.backup_bootstrap_failures);
    const listed = try host.listBootstrapStatuses(std.testing.allocator);
    defer host.freeBootstrapStatuses(std.testing.allocator, listed);
    try std.testing.expectEqual(@as(usize, 1), listed.len);
    try std.testing.expectEqual(@as(u64, 91), listed[0].group_id);
    try std.testing.expectEqual(.succeeded, listed[0].phase);
    try std.testing.expectEqualStrings("snap-91", listed[0].backup_id orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-91/groups/91", listed[0].snapshot_path orelse return error.TestExpectedEqual);

    _ = try host.ensureReplica(.{
        .group_id = 91,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .fetch_snapshot,
        .backup_restore_bootstrap = .{
            .backup_id = "snap-91",
            .artifact_backup_id = "snap-91",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap-91/groups/91",
            .connection = "backup-store",
            .artifact_size_bytes = 4096,
            .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
    });
    try std.testing.expectEqual(@as(usize, 1), bootstrapper.count);
}

test "host records backup restore bootstrap failure when no handler is available" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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
    var host = Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{
        .descriptor_factory = factory.iface(),
    });
    defer host.deinit();

    try std.testing.expectError(error.MissingBackupRestoreBootstrapHandler, host.ensureReplica(.{
        .group_id = 92,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .fetch_snapshot,
        .backup_restore_bootstrap = .{
            .backup_id = "snap-92",
            .artifact_backup_id = "snap-92",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap-92/groups/92",
            .connection = "backup-store",
            .artifact_size_bytes = 4096,
            .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
    }));

    try std.testing.expectEqual(.failed, host.status(92));
    const bootstrap_status = host.bootstrapStatus(92) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(.backup_db_snapshot_restore, bootstrap_status.kind);
    try std.testing.expectEqual(.failed, bootstrap_status.phase);
    try std.testing.expectEqual(@as(u64, 1), bootstrap_status.attempts);
    try std.testing.expect(bootstrap_status.last_updated_at_millis > 0);
    try std.testing.expectEqualStrings("MissingBackupRestoreBootstrapHandler", bootstrap_status.last_error orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-92", bootstrap_status.backup_id orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-92/groups/92", bootstrap_status.snapshot_path orelse return error.TestExpectedEqual);
    const listed = try host.listBootstrapStatuses(std.testing.allocator);
    defer host.freeBootstrapStatuses(std.testing.allocator, listed);
    try std.testing.expectEqual(@as(usize, 1), listed.len);
    try std.testing.expectEqual(.failed, listed[0].phase);
    try std.testing.expectEqualStrings("MissingBackupRestoreBootstrapHandler", listed[0].last_error orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-92", listed[0].backup_id orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-92/groups/92", listed[0].snapshot_path orelse return error.TestExpectedEqual);
    const host_metrics = host.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), host_metrics.backup_bootstrap_attempts);
    try std.testing.expectEqual(@as(usize, 0), host_metrics.backup_bootstrap_successes);
    try std.testing.expectEqual(@as(usize, 1), host_metrics.backup_bootstrap_failures);
}

test "host records committed bootstrap durability as pending instead of failed" {
    var host = Host.init(std.testing.allocator, .{ .local_node_id = 1 }, .{});
    defer host.deinit();
    const restore: catalog.BackupRestoreBootstrapRecord = .{
        .backup_id = "snap-pending",
        .artifact_backup_id = "snap-pending",
        .location = "file:///tmp/backups",
        .snapshot_path = "snap-pending/groups/94",
        .connection = "backup-store",
        .artifact_size_bytes = 4096,
        .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    };

    host.noteBootstrapPreparing(94, .backup_db_snapshot_restore, restore);
    host.noteBootstrapFailure(94, .backup_db_snapshot_restore, error.GenerationDurabilityUncertain, restore);

    try std.testing.expectEqual(.starting, host.status(94));
    const status_value = host.bootstrapStatus(94) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(.durability_pending, status_value.phase);
    try std.testing.expectEqualStrings("GenerationDurabilityUncertain", status_value.last_error orelse return error.TestExpectedEqual);
    const metrics = host.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), metrics.backup_bootstrap_attempts);
    try std.testing.expectEqual(@as(usize, 1), metrics.backup_bootstrap_durability_pending);
    try std.testing.expectEqual(@as(usize, 0), metrics.backup_bootstrap_failures);
    try std.testing.expectEqual(@as(usize, 0), metrics.backup_bootstrap_successes);
}

test "host does not perform path restore without a bootstrap authority owner" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/host-backup-failure-root", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var host = Host.init(std.testing.allocator, .{
        .local_node_id = 1,
        .replica_root_dir = replica_root,
    }, .{
        .descriptor_factory = factory.iface(),
    });
    defer host.deinit();

    try std.testing.expectError(error.MissingBackupRestoreBootstrapHandler, host.ensureReplica(.{
        .group_id = 93,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .fetch_snapshot,
        .backup_restore_bootstrap = .{
            .backup_id = "snap-93",
            .artifact_backup_id = "snap-93",
            .location = "file:///tmp/backups",
            .snapshot_path = "snap-93/groups/93",
            .connection = "backup-store",
            .artifact_size_bytes = 4096,
            .artifact_sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        },
    }));

    try std.testing.expectEqual(.failed, host.status(93));
    const bootstrap_status = host.bootstrapStatus(93) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(.backup_db_snapshot_restore, bootstrap_status.kind);
    try std.testing.expectEqual(.failed, bootstrap_status.phase);
    try std.testing.expectEqual(@as(u64, 1), bootstrap_status.attempts);
    try std.testing.expect(bootstrap_status.last_updated_at_millis > 0);
    try std.testing.expectEqualStrings("MissingBackupRestoreBootstrapHandler", bootstrap_status.last_error orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-93", bootstrap_status.backup_id orelse return error.TestExpectedEqual);
    try std.testing.expectEqualStrings("snap-93/groups/93", bootstrap_status.snapshot_path orelse return error.TestExpectedEqual);
    const host_metrics = host.metricsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), host_metrics.backup_bootstrap_attempts);
    try std.testing.expectEqual(@as(usize, 0), host_metrics.backup_bootstrap_successes);
    try std.testing.expectEqual(@as(usize, 1), host_metrics.backup_bootstrap_failures);
}

const TestBackupRestoreBootstrapper = struct {
    alloc: std.mem.Allocator,
    replica_root_dir: []const u8,
    open_options: @import("../api/backups.zig").OpenOptions,

    fn iface(self: *@This()) BackupRestoreBootstrapper {
        return .{
            .ptr = self,
            .vtable = &.{ .prepare_backup_restore = prepareBackupRestore },
        };
    }

    fn prepareBackupRestore(ptr: *anyopaque, record: catalog.ReplicaRecord) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try backup_restore.applyBackupRestoreFromRecordWithOptions(
            self.alloc,
            self.replica_root_dir,
            record.group_id,
            record.backup_restore_bootstrap orelse return error.MissingBootstrapRecord,
            self.open_options,
        );
    }
};

fn testBackupRestoreNodeConfig(alloc: std.mem.Allocator) !@import("antfly_local_sources").common_config.Config {
    return @import("antfly_local_sources").common_config.Config.parseFromSlice(alloc,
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

test "host restores through an explicitly authorized bootstrap owner" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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

    const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
    const backups_api = @import("../api/backups.zig");

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/host-backup-bootstrapper-root", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const backup_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/host-backup-bootstrapper-backup", .{tmp.sub_path});
    defer std.testing.allocator.free(backup_root);
    const source_db_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/host-backup-bootstrapper-source", .{tmp.sub_path});
    defer std.testing.allocator.free(source_db_path);

    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), replica_root) catch {};
    std.Io.Dir.cwd().deleteTree(io_impl.io(), backup_root) catch {};
    std.Io.Dir.cwd().deleteTree(io_impl.io(), source_db_path) catch {};

    var source_db = try db_mod.DB.open(std.testing.allocator, source_db_path, .{});
    defer {
        source_db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), source_db_path) catch {};
        std.Io.Dir.cwd().deleteTree(io_impl.io(), replica_root) catch {};
        std.Io.Dir.cwd().deleteTree(io_impl.io(), backup_root) catch {};
    }
    try source_db.batch(.{
        .writes = &.{.{ .key = "doc:a", .value = "{\"title\":\"alpha\"}" }},
        .timestamp_ns = 1,
        .sync_level = .full_index,
    });
    _ = try source_db.snapshot("snap1-g91");

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, "{s}.snapshots/snap1-g91", .{source_db_path});
    defer std.testing.allocator.free(snapshot_root);
    const dest_root = try backups_api.shardSnapshotPath(std.testing.allocator, backup_root, "snap1", 91);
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
    var node_config = try testBackupRestoreNodeConfig(std.testing.allocator);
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
            .group_id = 91,
            .start_key = "",
            .end_key = null,
            .snapshot_path = "snap1/groups/91",
            .artifact_size_bytes = artifact_integrity.size_bytes,
            .artifact_sha256 = artifact_integrity.sha256,
        }},
    );
    defer {
        var owned = manifest;
        owned.deinit(std.testing.allocator);
    }
    try backups_api.writeManifest(std.testing.allocator, backup_root, &manifest);

    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
    var bootstrapper = TestBackupRestoreBootstrapper{
        .alloc = std.testing.allocator,
        .replica_root_dir = replica_root,
        .open_options = .{
            .node_config = &node_config,
            .filesystem_io = io_impl.io(),
        },
    };
    var host = Host.init(std.testing.allocator, .{
        .local_node_id = 1,
        .replica_root_dir = replica_root,
    }, .{
        .descriptor_factory = factory.iface(),
        .backup_restore_bootstrapper = bootstrapper.iface(),
    });
    defer host.deinit();

    _ = try host.ensureReplica(.{
        .group_id = 91,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .fetch_snapshot,
        .backup_restore_bootstrap = .{
            .backup_id = "snap1",
            .artifact_backup_id = "snap1",
            .location = restore_location,
            .snapshot_path = "snap1/groups/91",
            .connection = "test-backups",
            .artifact_size_bytes = artifact_integrity.size_bytes,
            .artifact_sha256 = artifact_integrity.sha256,
        },
    });

    const db_path = try backup_restore.groupDbPathFromReplicaRoot(std.testing.allocator, replica_root, 91);
    defer std.testing.allocator.free(db_path);
    var restored_db = try db_mod.DB.open(std.testing.allocator, db_path, .{});
    defer restored_db.close();
    const doc = (try restored_db.get(std.testing.allocator, "doc:a")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(doc);
    try std.testing.expect(std.mem.indexOf(u8, doc, "\"alpha\"") != null);
}

test "host restores backup bootstrap replicas from file-backed catalog on restart" {
    const Factory = struct {
        alloc: std.mem.Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) ReplicaDescriptorFactory {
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

    const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
    const backups_api = @import("../api/backups.zig");
    const storage_mod = @import("storage/catalog.zig");

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/host-backup-restart-root", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const backup_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/host-backup-restart-backup", .{tmp.sub_path});
    defer std.testing.allocator.free(backup_root);
    const source_db_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/host-backup-restart-source", .{tmp.sub_path});
    defer std.testing.allocator.free(source_db_path);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/host-backup-restart-catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);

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
    _ = try source_db.snapshot("snap1-g92");

    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, "{s}.snapshots/snap1-g92", .{source_db_path});
    defer std.testing.allocator.free(snapshot_root);
    const dest_root = try backups_api.shardSnapshotPath(std.testing.allocator, backup_root, "snap1", 92);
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
    var node_config = try testBackupRestoreNodeConfig(std.testing.allocator);
    defer node_config.deinit();
    var bootstrapper = TestBackupRestoreBootstrapper{
        .alloc = std.testing.allocator,
        .replica_root_dir = replica_root,
        .open_options = .{
            .node_config = &node_config,
            .filesystem_io = io_impl.io(),
        },
    };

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
            .group_id = 92,
            .start_key = "",
            .end_key = null,
            .snapshot_path = "snap1/groups/92",
            .artifact_size_bytes = artifact_integrity.size_bytes,
            .artifact_sha256 = artifact_integrity.sha256,
        }},
    );
    defer {
        var owned = manifest;
        owned.deinit(std.testing.allocator);
    }
    try backups_api.writeManifest(std.testing.allocator, backup_root, &manifest);

    {
        var file_catalog = try storage_mod.FileReplicaCatalog.init(std.testing.allocator, replica_catalog_path);
        defer file_catalog.deinit();
        var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer store.deinit();
        var factory = Factory{ .alloc = std.testing.allocator, .store = &store };
        var host = Host.init(std.testing.allocator, .{
            .local_node_id = 1,
            .replica_root_dir = replica_root,
        }, .{
            .descriptor_factory = factory.iface(),
            .replica_catalog = file_catalog.catalog(),
            .backup_restore_bootstrapper = bootstrapper.iface(),
        });
        defer host.deinit();

        _ = try host.ensureReplica(.{
            .group_id = 92,
            .replica_id = 1,
            .local_node_id = 1,
            .bootstrap_mode = .fetch_snapshot,
            .backup_restore_bootstrap = .{
                .backup_id = "snap1",
                .artifact_backup_id = "snap1",
                .location = restore_location,
                .snapshot_path = "snap1/groups/92",
                .connection = "test-backups",
                .artifact_size_bytes = artifact_integrity.size_bytes,
                .artifact_sha256 = artifact_integrity.sha256,
            },
        });
    }

    std.Io.Dir.cwd().deleteTree(io_impl.io(), replica_root) catch {};

    {
        var reopened_catalog = try storage_mod.FileReplicaCatalog.init(std.testing.allocator, replica_catalog_path);
        defer reopened_catalog.deinit();
        var restarted_store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
        defer restarted_store.deinit();
        var restarted_factory = Factory{ .alloc = std.testing.allocator, .store = &restarted_store };
        var restarted_host = Host.init(std.testing.allocator, .{
            .local_node_id = 1,
            .replica_root_dir = replica_root,
        }, .{
            .descriptor_factory = restarted_factory.iface(),
            .replica_catalog = reopened_catalog.catalog(),
            .backup_restore_bootstrapper = bootstrapper.iface(),
        });
        defer restarted_host.deinit();

        try std.testing.expectEqual(@as(usize, 1), try restarted_host.restoreReplicasFromCatalog(std.testing.allocator));
    }

    const db_path = try backup_restore.groupDbPathFromReplicaRoot(std.testing.allocator, replica_root, 92);
    defer std.testing.allocator.free(db_path);
    var restored_db = try db_mod.DB.open(std.testing.allocator, db_path, .{});
    defer restored_db.close();
    const doc = (try restored_db.get(std.testing.allocator, "doc:a")) orelse return error.TestExpectedEqual;
    defer std.testing.allocator.free(doc);
    try std.testing.expect(std.mem.indexOf(u8, doc, "\"alpha\"") != null);
}

test "http host shares its borrowed clock with raft reconciliation" {
    const alloc = std.testing.allocator;
    var clock = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 7 * std.time.ns_per_s });
    defer clock.deinit();
    var transport_clock = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = 11 * std.time.ns_per_s });
    defer transport_clock.deinit();
    var runtime = try backend_runtime_mod.BackendRuntimeHandle.init(alloc, .{
        .backend = .manual,
        .borrowed_io = .{ .general = clock.io(), .raft_outbound = transport_clock.io() },
    });
    defer runtime.deinit();
    const Unused = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: transport.http_common.HttpRequest) !transport.http_common.HttpResponse {
            return error.UnexpectedRequest;
        }
        fn put(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8) !void {
            return error.UnexpectedSnapshot;
        }
        fn get(_: *anyopaque, _: std.mem.Allocator, _: []const u8) ![]u8 {
            return error.UnexpectedSnapshot;
        }
    };
    var http_host = try HttpHost.init(alloc, .{
        .host = .{ .local_node_id = 1 },
        .transport = .{ .driver = .{ .async_send_worker_count = 0 }, .snapshot = .{ .root_dir = "/host-clock" } },
    }, .{
        .backend_runtime = runtime.ptr(),
        .listener_disabled = true,
        .request_executor = .{ .ptr = undefined, .vtable = &.{ .execute = Unused.execute } },
        .snapshot_store = .{ .ptr = undefined, .vtable = &.{ .put_snapshot = Unused.put, .get_snapshot = Unused.get } },
    });
    defer http_host.deinit();
    defer {
        http_host.beginTransportShutdown();
        _ = clock.cancelAndDrainTasksForTeardown(alloc, 64) catch @panic("host clock test cleanup failed");
        _ = transport_clock.cancelAndDrainTasksForTeardown(alloc, 64) catch @panic("transport clock test cleanup failed");
    }
    try std.testing.expectEqual(clock.io().userdata, http_host.host.deps.io.userdata);
    try std.testing.expectEqual(transport_clock.io().userdata, http_host.transport_stack.driver.io.userdata);
    try std.testing.expectEqual(@as(u64, 7 * std.time.ns_per_s), http_host.host.monotonicNs());
    try clock.advance(std.time.ns_per_ms);
    try std.testing.expectEqual(@as(u64, 7001 * std.time.ns_per_ms), http_host.host.monotonicNs());
}

test "http host starts listener and serves health route" {
    var http_host = try HttpHost.init(std.testing.allocator, .{
        .host = .{ .local_node_id = 1 },
        .transport = .{
            .snapshot = .{ .root_dir = "/tmp" },
        },
    }, .{});
    defer http_host.deinit();
    try http_host.start();

    const base_uri = try http_host.baseUri(std.testing.allocator);
    defer std.testing.allocator.free(base_uri);
    const health_uri = try std.fmt.allocPrint(std.testing.allocator, "{s}/raft/v1/health", .{base_uri});
    defer std.testing.allocator.free(health_uri);

    var resp = try http_host.request_executor.execute(std.testing.allocator, .{
        .method = .GET,
        .uri = health_uri,
    });
    defer resp.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(u16, 200), resp.status);
    try std.testing.expectEqualStrings("ok", resp.body);
}

test "raft peer TLS policy protects the owned transport and isolated workers" {
    const alloc = std.testing.allocator;
    const ca_file = if (@import("builtin").os.tag == .windows) "C:\\antfly\\raft-ca.pem" else "/antfly/raft-ca.pem";
    try std.testing.expectEqual(.hybrid_on_tls, (try configurePeerTls(.{}, null, null)).tls_key_exchange);
    const mixed = try configurePeerTls(.{}, "mlkem1024_mldsa87_on_tls", null);
    try std.testing.expect(!mixed.tls_key_exchange.requiresTls());
    try std.testing.expectEqual(.mlkem1024_mldsa87, mixed.https_profile);
    const lane = @import("../replication/transport/mod.zig").forwardingConfig(mixed);
    try std.testing.expectEqual(mixed.https_profile, lane.https_profile);
    const configured = try configurePeerTls(.{}, "require_mlkem1024", ca_file);
    const strict_mixed = try configurePeerTls(configured, "mlkem1024_mldsa87_on_tls", null);
    try std.testing.expect(strict_mixed.tls_key_exchange.requiresTls());
    try std.testing.expectEqual(.mlkem1024_mldsa87, strict_mixed.https_profile);
    try std.testing.expectEqualStrings(ca_file, strict_mixed.tls_ca_file.?);
    try std.testing.expectEqual(strict_mixed.https_profile, (try configurePeerTls(strict_mixed, "compatible", null)).https_profile);
    try std.testing.expectError(error.InvalidRaftTlsKeyExchange, configurePeerTls(.{}, "invalid", null));
    try std.testing.expectError(error.InvalidCaFilePath, configurePeerTls(.{}, null, "relative.pem"));
    const floor = try configurePeerTls(configured, "compatible", null);
    try std.testing.expectEqual(.require_mlkem1024, floor.tls_key_exchange);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", alloc);
    defer alloc.free(root);
    const cfg: HttpHostConfig = .{
        .host = .{ .local_node_id = 1 },
        .executor = floor,
        .transport = .{ .snapshot = .{ .root_dir = root } },
    };
    const Injected = struct {
        fn execute(_: *anyopaque, _: std.mem.Allocator, _: transport.http_common.HttpRequest) !transport.http_common.HttpResponse {
            return error.UnexpectedRequest;
        }
    };
    var mixed_cfg = cfg;
    mixed_cfg.executor = mixed;
    try std.testing.expectError(error.RaftTlsPolicyRequiresNativeExecutor, HttpHost.init(alloc, mixed_cfg, .{
        .request_executor = .{ .ptr = undefined, .vtable = &.{ .execute = Injected.execute } },
    }));
    try std.testing.expectError(error.RaftTlsPolicyRequiresNativeExecutor, HttpHost.init(alloc, cfg, .{
        .request_executor = .{ .ptr = undefined, .vtable = &.{ .execute = Injected.execute } },
    }));
    var host = try HttpHost.init(alloc, cfg, .{ .listener_disabled = true });
    defer host.deinit();
    try std.testing.expect(host.transport_stack.driver.cfg.isolated_worker_executors);
    try std.testing.expect(host.transport_stack.driver.cfg.isolated_worker_executor_config.keep_alive);
    try std.testing.expect(host.transport_stack.driver.cfg.isolated_worker_executor_config.reuse_resolved_connections);
    try std.testing.expect(!host.cfg.executor.reuse_resolved_connections);
    try std.testing.expectEqual(.require_mlkem1024, host.transport_stack.driver.cfg.isolated_worker_executor_config.tls_key_exchange);
    try std.testing.expectEqualStrings(ca_file, host.transport_stack.driver.cfg.isolated_worker_executor_config.tls_ca_file.?);
    try std.testing.expectError(error.TlsKeyExchangePolicyMismatch, host.request_executor.execute(alloc, .{
        .method = .POST,
        .uri = "http://127.0.0.1:1/raft/v1/message",
    }));
}

test "http host negotiates managed snapshots with enrolled peer roots before live upload" {
    const peer = @import("transport/managed_snapshot_peer.zig");
    const apply = @import("../data/storage/apply_store.zig");
    const consensus = @import("storage/snapshot_payload_store.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Proxy = struct { listener_port: u16, url: []const u8 };
    const SnapshotProxies = struct { receiver: Proxy, donor: Proxy };
    var proxies = if (std.c.getenv("ANTFLY_TEST_MANAGED_SNAPSHOT_TLS_PROXIES")) |encoded|
        try std.json.parseFromSlice(SnapshotProxies, a, std.mem.span(encoded), .{})
    else
        null;
    defer if (proxies) |*parsed| parsed.deinit();
    if (proxies) |parsed| {
        for ([_]Proxy{ parsed.value.receiver, parsed.value.donor }) |route| {
            try std.testing.expect(route.listener_port != 0);
            try std.testing.expect(std.mem.startsWith(u8, route.url, "https://"));
        }
    }
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    const keys = try std.fs.path.join(a, &.{ path, "transfer.json" });
    defer a.free(keys);
    const other = try std.fs.path.join(a, &.{ path, "other.json" });
    defer a.free(other);
    try tmp.dir.writeFile(io, .{ .sub_path = "transfer.json", .data =
        \\{"active":"key","keys":[{"id":"key","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    try tmp.dir.writeFile(io, .{ .sub_path = "other.json", .data =
        \\{"active":"key","keys":[{"id":"key","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    {
        const tm = @import("../metadata/table_manager.zig");
        const placement = @import("../metadata/managed_primary_placement.zig");
        var tables = [_]tm.TableRecord{.{ .table_id = 7, .name = "payments" }};
        var ranges = [_]tm.RangeRecord{.{ .group_id = 31, .table_id = 7, .range_id = 1, .start_key = "" }};
        var cut: @import("../metadata/api.zig").AdminSnapshot = .{
            .status = .{ .metadata_group_id = 1, .metadata_epoch = 1, .metrics = .{} },
            .tables = &tables,
            .ranges = &ranges,
            .stores = &.{},
            .placement_intents = &.{},
            .split_transitions = &.{},
            .merge_transitions = &.{},
        };
        try std.testing.expect(!try placement.requiresManagedSnapshot(&cut, 31));
        tables[0].storage.primary_key_policy_id = .{ .bytes = @splat(11) };
        try std.testing.expect(try placement.requiresManagedSnapshot(&cut, 31));
        try std.testing.expectError(error.UnknownGroup, placement.requiresManagedSnapshot(&cut, 32));
        cut.peer_view = true;
        try std.testing.expectError(error.ReadUnavailable, placement.requiresManagedSnapshot(&cut, 31));
        cut.peer_view = false;
        var ambiguous = [_]tm.RangeRecord{ ranges[0], ranges[0] };
        cut.ranges = &ambiguous;
        try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, placement.requiresManagedSnapshot(&cut, 31));
    }
    const signing = @import("antfly_local_sources").storage_db_root_signing_identity;
    const MetadataOwner = @import("../storage/metadata_raft_apply_client.zig").RaftApplyStore;
    const enrollment = @import("../metadata/store_root_enrollment.zig");
    const metadata_group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const TestAuthority = struct {
        metadata: *MetadataOwner,
        paths: [2][]const u8,
        roots: [2]signing.State,
        keys: []const u8,
        wrong_keys: []const u8,
        destination: apply.RaftApplyStoreConfig = undefined,
        published_dir: []const u8 = "",
        published_metadata: raft_engine.core.types.SnapshotMetadata = .{},
        published_receipt: consensus.PayloadReceipt = undefined,
        opens: std.atomic.Value(u32) = .init(0),
        mode: std.atomic.Value(enum(u8) { normal, wrong_key, replaced, revoke_commit, dirty_receiver, old_donor, new_leader_term, expanded_configuration }) = .init(.normal),
        recipient_reads: std.atomic.Value(u32) = .init(0),
        installs: std.atomic.Value(u32) = .init(0),

        fn voterIdentity(self: *@This(), index: usize) enrollment.Identity {
            const root = self.roots[index];
            return .{ .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .node_id = index + 1, .store_id = 10 * (index + 1), .root_incarnation = root.root_incarnation, .public_key = root.public_key };
        }
        fn enroll(self: *@This(), index: usize) !void {
            const allocator = std.testing.allocator;
            const identity = self.voterIdentity(index);
            const signed = try enrollment.Request.sign(identity, self.roots[index].seed);
            // Replay the historical enrollment to exercise promotion.
            try std.testing.expectError(error.StoreRootEnrollmentChanged, self.metadata.storeRootControlJson(allocator, metadata_group, .{ .preflight_enrollment = signed }));
            const encoded = try std.json.Stringify.valueAlloc(allocator, signed, .{});
            defer allocator.free(encoded);
            try self.metadata.applyStandaloneCommand(metadata_group, .{ .apply_store_root_enrollment = encoded });
        }

        fn reopenMetadata(self: *@This(), root_dir: []const u8, open: *bool) !void {
            self.metadata.deinit();
            open.* = false;
            self.metadata.* = try MetadataOwner.init(std.testing.allocator, .{ .root_dir = root_dir });
            open.* = true;
        }

        fn place(self: *@This(), index: usize, voters: []const u64, pin: ?catalog.SnapshotBootstrapRecord) !void {
            const allocator = std.testing.allocator;
            const identity = self.voterIdentity(index);
            const current = try self.metadata.listLocalPlacementIntents(allocator, metadata_group, identity.node_id);
            defer self.metadata.freePlacementIntents(allocator, current);
            const revision: ?u64 = if (current.len == 0) null else current[0].record.metadata_version;
            try self.metadata.applyStandaloneCommand(metadata_group, .{ .upsert_replica_intent = .{
                .expected_metadata_version = revision,
                .expected_version_fence = revision orelse 0,
                .expected_target_drain_requested = false,
                .replacement = .{ .record = .{
                    .group_id = 31,
                    .local_node_id = identity.node_id,
                    .replica_id = identity.node_id,
                    .metadata_version = revision orelse 0,
                    .bootstrap_mode = if (pin == null) .persisted else .fetch_snapshot,
                    .snapshot_bootstrap = pin,
                }, .store_id = identity.store_id, .peer_node_ids = voters },
            } });
            const saved = try self.metadata.listLocalPlacementIntents(allocator, metadata_group, identity.node_id);
            defer self.metadata.freePlacementIntents(allocator, saved);
            try std.testing.expectEqual(@as(usize, 1), saved.len);
            try std.testing.expectEqual((revision orelse 0) + 1, saved[0].record.metadata_version);
            var persisted_pin = saved[0].record.snapshot_bootstrap;
            if (persisted_pin) |*locator| locator.format = locator.effectiveFormat();
            try std.testing.expectEqualDeep(pin, persisted_pin);
        }

        fn managed(_: *anyopaque, group: u64) !bool {
            return group == 31;
        }
        fn resolve(raw: *anyopaque, alloc: std.mem.Allocator, t: peer.Transfer, role: peer.Role) !peer.Access {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (t.group != 31 or t.from != 1 or t.to != 2 or (t.bootstrap_read and t.bootstrap_term != 3)) return error.ManagedSnapshotPeerRejected;
            const mode = self.mode.load(.acquire);
            var recipient = self.roots[1];
            if (role == .recipient) {
                const reads = self.recipient_reads.fetchAdd(1, .acq_rel);
                if (mode == .revoke_commit and reads >= 2) return error.StoreRootEnrollmentChanged;
                if (mode == .replaced) recipient.root_incarnation += 1;
            }
            const fresh = t.bootstrap_read and t.cohort == null and role == .recipient;
            const source_identity = self.voterIdentity(0);
            var target_identity = self.voterIdentity(1);
            target_identity.root_incarnation = recipient.root_incarnation;
            for ([_]enrollment.Identity{ source_identity, target_identity }) |identity| {
                const confirmed = try self.metadata.storeRootControlJson(alloc, metadata_group, .{ .enrollment_status = identity });
                defer alloc.free(confirmed);
                try identity.requireEnrolled(alloc, confirmed);
            }
            const intents = try self.metadata.listPlacementIntents(alloc, metadata_group);
            defer self.metadata.freePlacementIntents(alloc, intents);
            var voters = [_]u64{ 1, 2, 3 };
            const current_voters: []u64 = if (mode == .expanded_configuration) voters[0..] else voters[0..2];
            var status: raft_engine.core.Status = .{
                .id = if (role == .source) 1 else 2,
                .group_id = 31,
                .soft = if (fresh) .{} else .{ .leader_id = 1, .role = if (role == .source) .leader else .follower },
                .hard = if (fresh) .{} else .{ .current_term = 3, .commit_index = 2 },
                .conf_state = if (fresh) .{} else .{ .voters = current_voters },
            };
            if (role == .source and mode == .new_leader_term) status.hard.current_term += 1;
            if (fresh and mode == .dirty_receiver) status.last_index = 1;
            const bytes = try self.metadata.storeRootControlJson(alloc, metadata_group, .{ .pq_pins = .{ source_identity, target_identity } });
            defer alloc.free(bytes);
            const pins = try peer.CheckpointCredentials.enrolledPins(alloc, bytes);
            return .{
                .checkpoint = try peer.CheckpointCredentials.fromPins(t, .{ source_identity, target_identity }, if (t.cohort != null) 1 else 0, pins, @splat(19), self.paths[if (role == .source) @as(usize, 0) else 1]),
                .source = source_identity,
                .recipient = target_identity,
                // A cohort checkpoint is fetched by a live follower. Only
                // native bootstrap uses a placement-pinned snapshot locator.
                .membership = if (t.cohort) |digest| cohort: {
                    if (!std.mem.eql(u8, &digest, &@as([32]u8, @splat(11)))) return error.ManagedSnapshotPeerRejected;
                    break :cohort try peer.cohortMembership(t, role, &.{ 1, 2 }, status);
                } else try peer.localMembership(t, role, .{
                    try peer.catalogVoters(intents, t, source_identity),
                    try peer.catalogVoters(intents, t, target_identity),
                }, status, if (fresh) 0 else if (mode == .old_donor and role == .source) 78 else 79, fresh),
                .root = if (role == .source) self.roots[0] else recipient,
                .keyring = .{ .scope = @splat(19), .keyring_path = try alloc.dupe(u8, if (mode == .wrong_key and role == .recipient) self.wrong_keys else self.keys) },
                .io = std.testing.io,
            };
        }
        fn checkpointGeneration(self: *@This()) !snapshot_transfer.Generation {
            const allocator = std.testing.allocator;
            var pinned = try consensus.PublishedCheckpoint.pin(allocator, std.testing.io, self.published_dir, .{ .owner = "donor-wal", .keyring_path = self.keys }, self.published_metadata, self.published_receipt);
            defer pinned.deinit(allocator);
            var scratch: [16 * 1024]u8 = undefined;
            return (try peer.describeCheckpoint(allocator, &pinned, 31, 1, @import("transport/http_snapshot.zig").default_max_snapshot_bytes, &scratch, .{})).id;
        }

        fn openCheckpoint(raw: *anyopaque, alloc: std.mem.Allocator, t: peer.Transfer) !consensus.PublishedCheckpoint {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (t.group != 31 or t.from != 1 or t.to != 2 or !t.bootstrap_read) return error.InvalidSnapshot;
            _ = self.opens.fetchAdd(1, .release);
            return consensus.PublishedCheckpoint.pin(alloc, std.testing.io, self.published_dir, .{ .owner = "donor-wal", .keyring_path = self.keys }, self.published_metadata, self.published_receipt);
        }
        fn receive(raw: *anyopaque, req: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest, checkpoint: raft_engine.core.types.Snapshot) !void {
            return install(raw, .{ .group_id = req.group_id, .from = req.from, .to = 2, .term = req.term, .snapshot = checkpoint });
        }
        fn install(raw: *anyopaque, input: transport.http_server.SnapshotUpload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            var owned = input.snapshot;
            defer owned.deinit(std.testing.allocator);
            if (!peer.protected(owned.data) or owned.metadata.index != 7 or input.group_id != 31) return error.InvalidSnapshotRetention;
            var destination = try apply.RaftApplyStore.init(std.testing.allocator, self.destination);
            defer destination.deinit();
            try destination.installSnapshot(std.testing.allocator, input.group_id, owned.metadata.index, owned.data);
            _ = self.installs.fetchAdd(1, .release);
        }
    };
    const dir1 = try std.fs.path.join(a, &.{ path, "source" });
    defer a.free(dir1);
    const dir2 = try std.fs.path.join(a, &.{ path, "recipient" });
    defer a.free(dir2);
    try tmp.dir.createDir(io, "source", .default_dir);
    try tmp.dir.createDir(io, "recipient", .default_dir);
    const metadata_root = try std.fs.path.join(a, &.{ path, "metadata" });
    defer a.free(metadata_root);
    var metadata_owner = try MetadataOwner.init(a, .{ .root_dir = metadata_root });
    var metadata_open = true;
    defer if (metadata_open) metadata_owner.deinit();
    var authority = TestAuthority{ .metadata = &metadata_owner, .paths = .{ dir1, dir2 }, .roots = .{ try signing.loadOrCreate(a, io, dir1), try signing.loadOrCreate(a, io, dir2) }, .keys = keys, .wrong_keys = other };
    defer for (&authority.roots) |*root| std.crypto.secureZero(u8, &root.seed);
    try metadata_owner.applyStandaloneCommand(metadata_group, .{ .initialize_metadata_incarnation = authority.voterIdentity(0).metadata_incarnation });
    for (0..2) |n| {
        const identity = authority.voterIdentity(n);
        try metadata_owner.applyStandaloneCommand(metadata_group, .{ .register_node = .{ .node_id = identity.node_id, .role = "data", .lifecycle = @import("../metadata/table_manager.zig").node_lifecycle_active } });
        try metadata_owner.applyStandaloneCommand(metadata_group, .{ .register_store = .{ .store_id = identity.store_id, .node_id = identity.node_id, .role = "data", .live = true, .reporter_incarnation = 1, .replica_root_incarnation = identity.root_incarnation, .replica_root_public_key = identity.public_key } });
    }
    try authority.place(0, &.{ 1, 2 }, null);
    try authority.place(1, &.{ 2, 1 }, null);
    try authority.enroll(0);
    const configured: peer.Authority = .{ .ptr = &authority, .requires_protection = TestAuthority.managed, .resolve = TestAuthority.resolve };
    const local = @import("antfly_local_sources");
    var keyring = local.common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = keys };
    const transfer = @import("../data/storage/managed_apply_snapshot.zig").Authority{ .scope = @splat(19), .provider = keyring.provider() };
    const source_path = try std.fs.path.join(a, &.{ dir1, "projection" });
    defer a.free(source_path);
    const destination_path = try std.fs.path.join(a, &.{ dir2, "projection" });
    defer a.free(destination_path);
    var destination_ring = local.common_secret_keyring.Keyring{ .alloc = a, .io = io, .path = other };
    var source = try apply.RaftApplyStore.init(a, .{ .root_dir = source_path, .snapshot_authority = transfer, .managed_keys = .{ .node_scope = @splat(1), .provider = keyring.provider(), .io = io } });
    defer source.deinit();
    authority.destination = .{ .root_dir = destination_path, .snapshot_authority = transfer, .managed_keys = .{ .node_scope = @splat(2), .provider = destination_ring.provider(), .io = io } };
    const marker = "private-state-through-enrolled-raft-voters";
    const entry = try @import("state_machine/mod.zig").encodeCommittedEntries(a, &.{.{ .term = 2, .index = 7, .entry_type = .normal, .data = @constCast("put:doc=" ++ marker) }});
    defer a.free(entry);
    try source.snapshotBuilder().applyBatch(.{ .group_id = 31, .commit_index = 7, .entries_bytes = entry });
    const ciphertext = try source.snapshotBuilder().buildSnapshot(a, 31);
    defer a.free(ciphertext);
    try std.testing.expect(peer.protected(ciphertext));
    try std.testing.expect(std.mem.indexOf(u8, ciphertext, marker) == null);
    for ([_]bool{ false, true }) |upgraded| {
        var host = try HttpHost.init(a, .{
            .host = .{ .local_node_id = 2 },
            .listener = if (proxies) |p| httpListenerConfig("127.0.0.1", p.value.receiver.listener_port) else .{},
            .transport = .{ .driver = .{ .async_send_worker_count = 0 }, .snapshot = .{ .root_dir = path, .managed_peer_authority = configured, .async_send_worker_count = 1 } },
        }, .{});
        defer host.deinit();
        host.server.snapshot_upload_handler = .{ .ptr = &authority, .vtable = &.{ .handle_snapshot_upload = TestAuthority.install } };
        const policy_only: peer.Authority = .{ .ptr = &authority, .requires_protection = TestAuthority.managed };
        host.server.cfg.managed_peer_authority = if (upgraded) configured else policy_only;
        try host.start();
        const base = if (proxies) |p| p.value.receiver.url else try host.baseUri(a);
        defer if (proxies == null) a.free(base);
        const uri = try transport.routes.Routes.join(a, base, "/raft/v2/snapshot/upload/managed-probe-test");
        defer a.free(uri);
        const request: raft_engine.runtime.snapshot_transport_iface.SnapshotSendRequest = .{ .group_id = 31, .from = 1, .to = 2, .term = 3, .snapshot = .{ .metadata = .{ .index = 7, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{ 1, 2 }) } }, .data = ciphertext }, .locator = .{ .snapshot_id = "managed-probe-test", .uri = uri, .format = .chunked_manifest_v2 } };
        const sender = host.transport_stack.snapshot_transport;
        if (!upgraded) {
            // Registration alone grants no snapshot access. Commit the operator's
            // signed enrollment, then re-open the durable metadata owner.
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, sender.publishSnapshotAndWait(request));
            try std.testing.expectEqual(@as(u32, 0), authority.installs.load(.acquire));
            try authority.enroll(1);
            try std.testing.expectError(error.InvalidCheckpointVerifier, sender.publishSnapshotAndWait(request));
            const topology = @import("../metadata/topology_protocol.zig");
            const floor = try std.json.Stringify.valueAlloc(a, topology.Activation{ .version = topology.pq_store_root_version, .incarnation = authority.voterIdentity(0).metadata_incarnation, .member_count = 1, .membership_fingerprint = @splat(7) }, .{});
            defer a.free(floor);
            try metadata_owner.applyStandaloneCommand(metadata_group, .{ .activate_topology_protocol = floor });
            for (authority.paths, 0..) |root_path, index| {
                var pq_identity = try signing.preparePqIdentity(a, io, root_path);
                defer std.crypto.secureZero(u8, &pq_identity.seed);
                const enrollment_http = @import("../api/store_root_enrollment_http.zig");
                const wire = try enrollment_http.encodePqEnrollmentAlloc(a, authority.voterIdentity(index), authority.roots[index], pq_identity);
                defer a.free(wire);
                const parsed = try std.json.parseFromSlice(enrollment_http.Request, a, wire, .{});
                defer parsed.deinit();
                const encoded = try std.json.Stringify.valueAlloc(a, try parsed.value.toDomain(), .{});
                defer a.free(encoded);
                try metadata_owner.applyStandaloneCommand(metadata_group, .{ .apply_store_root_enrollment = encoded });
                if (index == 0) try std.testing.expectError(error.InvalidCheckpointVerifier, sender.publishSnapshotAndWait(request));
            }
            try authority.reopenMetadata(metadata_root, &metadata_open);
            try std.testing.expectError(error.SnapshotTransferProtocolUpgradeRequired, sender.publishSnapshotAndWait(request));
            // Dropping the key registry keeps the catalog's format requirement.
            sender.cfg.managed_peer_authority = policy_only;
            try std.testing.expectError(error.SnapshotTransferProtocolUpgradeRequired, sender.publishSnapshotAndWait(request));
            var ordinary_image = request;
            ordinary_image.snapshot.data = @constCast("ordinary-voter-image");
            try std.testing.expectError(error.ManagedSnapshotPeerRejected, sender.publishSnapshotAndWait(ordinary_image));
            try std.testing.expectEqual(@as(u32, 0), authority.installs.load(.acquire));
            continue;
        }
        const manifest = try snapshot_transfer.encode(a, .{ .group_id = request.group_id, .from = request.from, .to = request.to, .request_term = request.term, .metadata = request.snapshot.metadata, .data_len = request.snapshot.data.len, .digest = snapshot_transfer.digest(request.snapshot.data) });
        defer a.free(manifest);
        const generation = snapshot_transfer.encodeGeneration(try snapshot_transfer.generationFromEncodedManifest(manifest));
        const forged: [128]u8 = @splat('0');
        const headers = [_]transport.RequestHeader{
            .{ .name = "x-antfly-raft-group-id", .value = "31" },
            .{ .name = "x-antfly-raft-from-node-id", .value = "1" },
            .{ .name = "x-antfly-raft-to-node-id", .value = "2" },
            .{ .name = "x-antfly-raft-term", .value = "3" },
            .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" },
            .{ .name = "x-antfly-raft-snapshot-operation", .value = "begin" },
            .{ .name = "x-antfly-raft-snapshot-generation", .value = &generation },
            .{ .name = peer.grant_header, .value = &forged },
        };
        for ([_]usize{ 7, 8 }) |count| {
            var denied = try host.request_executor.execute(a, .{ .method = .POST, .uri = uri, .headers = headers[0..count], .body = manifest });
            defer denied.deinit(a);
            try std.testing.expectEqual(@as(u16, 403), denied.status);
        }
        if (std.c.getenv("ANTFLY_TEST_LEGACY_RAFT_BASE_URI")) |old_peer| {
            const old_uri = try transport.routes.Routes.join(a, std.mem.span(old_peer), "/raft/v2/snapshot/upload/managed-probe-test");
            defer a.free(old_uri);
            var old_request = request;
            old_request.locator.?.uri = old_uri;
            try std.testing.expectError(error.SnapshotTransferProtocolUpgradeRequired, sender.publishSnapshotAndWait(old_request));
        }
        const legacy_uri = try transport.routes.Routes.join(a, base, "/raft/v1/snapshot/upload/managed-probe-test");
        defer a.free(legacy_uri);
        const legacy_body = try transport.HttpSnapshotTransport.encodeSnapshotEnvelope(a, request.snapshot);
        defer a.free(legacy_body);
        var denied_legacy = try host.request_executor.execute(a, .{ .method = .POST, .uri = legacy_uri, .headers = headers[0..4], .body = legacy_body });
        defer denied_legacy.deinit(a);
        try std.testing.expectEqual(@as(u16, 403), denied_legacy.status);
        try std.testing.expectEqual(@as(u32, 0), authority.installs.load(.acquire));
        inline for (.{ .wrong_key, .replaced, .revoke_commit }) |mode| {
            authority.mode.store(mode, .release);
            authority.recipient_reads.store(0, .release);
            try std.testing.expectError(error.ManagedSnapshotPeerRejected, sender.publishSnapshotAndWait(request));
            try std.testing.expectEqual(@as(u32, 0), authority.installs.load(.acquire));
        }
        authority.mode.store(.normal, .release);
        var clear = request;
        clear.snapshot.data = @constCast("clear managed group image");
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, sender.publishSnapshotAndWait(clear));
        var legacy = request;
        legacy.locator.?.format = .legacy_envelope_v1;
        try std.testing.expectError(error.SnapshotTransferProtocolUpgradeRequired, sender.publishSnapshotAndWait(legacy));
        var old_config = request;
        old_config.snapshot.metadata.conf_state.voters = @constCast(&[_]u64{ 1, 3 });
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, sender.publishSnapshotAndWait(old_config));
        var old_term = request;
        old_term.term = 2;
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, sender.publishSnapshotAndWait(old_term));
        try sender.publishSnapshotAndWait(request);
        try std.testing.expectEqual(@as(u32, 1), authority.installs.load(.acquire));
    }
    var reopened = try apply.RaftApplyStore.init(a, authority.destination);
    defer reopened.deinit();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const restored = try reopened.groupState(arena.allocator(), 31);
    try std.testing.expectEqual(@as(usize, 1), restored.len);
    try std.testing.expectEqualStrings("doc", restored[0].key);
    try std.testing.expectEqualStrings(marker, restored[0].value);

    const pull_path = try std.fs.path.join(a, &.{ dir2, "bootstrap-projection" });
    defer a.free(pull_path);
    authority.destination.root_dir = pull_path;
    var issuer = try @import("transport/managed_checkpoint_read_capability.zig").Issuer.init(io);
    defer issuer.deinit();
    var donor_auth = configured;
    donor_auth.local_node_id = 1;
    donor_auth.resolve_cohort = TestAuthority.resolve;
    donor_auth.issuer = &issuer;
    donor_auth.open_checkpoint = TestAuthority.openCheckpoint;
    var recipient_auth = configured;
    recipient_auth.local_node_id = 2;
    recipient_auth.resolve_cohort = TestAuthority.resolve;
    var donor = try HttpHost.init(a, .{
        .host = .{ .local_node_id = 1 },
        .listener = if (proxies) |p| httpListenerConfig("127.0.0.1", p.value.donor.listener_port) else .{},
        .transport = .{ .driver = .{ .async_send_worker_count = 0 }, .snapshot = .{ .root_dir = dir1 } },
    }, .{});
    defer donor.deinit();
    donor.server.cfg.managed_peer_authority = donor_auth;
    var recipient = try HttpHost.init(a, .{ .host = .{ .local_node_id = 2 }, .transport = .{ .driver = .{ .async_send_worker_count = 0 }, .snapshot = .{ .root_dir = dir2, .managed_peer_authority = recipient_auth } } }, .{});
    defer recipient.deinit();
    try donor.start();
    try recipient.start();
    const meta: raft_engine.core.types.SnapshotMetadata = .{ .index = 7, .term = 2, .conf_state = .{ .voters = @constCast(&[_]u64{ 1, 2 }) } };
    authority.published_dir = try std.fs.path.join(arena.allocator(), &.{ dir1, "consensus" });
    authority.published_metadata = meta;
    authority.published_receipt = try consensus.writeBytes(a, io, authority.published_dir, meta.index, meta.term, ciphertext, .{ .owner = "donor-wal", .keyring_path = keys });
    const id = peer.artifactId(try authority.checkpointGeneration());
    const base = if (proxies) |p| p.value.donor.url else try donor.baseUri(a);
    defer if (proxies == null) a.free(base);
    const fetch_path = try transport.routes.Routes.snapshotFetchPathV2(a, &id);
    defer a.free(fetch_path);
    const uri = try transport.routes.Routes.join(a, base, fetch_path);
    defer a.free(uri);
    const fetch: raft_engine.runtime.snapshot_transport_iface.SnapshotFetchRequest = .{ .group_id = 31, .from = 1, .term = 3, .locator = .{ .snapshot_id = &id, .uri = uri, .format = .chunked_manifest_v2 } };
    const destination_pin: catalog.SnapshotBootstrapRecord = .{ .from_node_id = fetch.from, .term = fetch.term, .snapshot_id = &id, .uri = uri, .format = .chunked_manifest_v2 };
    const target: raft_engine.runtime.snapshot_transport_iface.SnapshotReceiver = .{ .ptr = &authority, .vtable = &.{ .receive_snapshot = TestAuthority.receive } };
    var anonymous = try recipient.request_executor.execute(a, .{ .method = .GET, .uri = uri, .headers = &.{ .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" }, .{ .name = "x-antfly-raft-snapshot-operation", .value = "manifest" } } });
    defer anonymous.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), anonymous.status);
    try std.testing.expectEqual(@as(u32, 0), authority.opens.load(.acquire));
    const downloader = recipient.transport_stack.snapshot_transport.transport();
    var legacy_fetch = fetch;
    legacy_fetch.locator.format = .legacy_envelope_v1;
    try std.testing.expectError(error.SnapshotTransferProtocolUpgradeRequired, downloader.fetchSnapshot(legacy_fetch, target));
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, downloader.fetchSnapshot(fetch, target));
    try authority.place(1, &.{ 2, 3 }, destination_pin);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, downloader.fetchSnapshot(fetch, target));
    try authority.place(1, &.{ 2, 1 }, destination_pin);
    try authority.reopenMetadata(metadata_root, &metadata_open);
    inline for (.{ .dirty_receiver, .new_leader_term, .old_donor }) |mode| {
        authority.mode.store(mode, .release);
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, downloader.fetchSnapshot(fetch, target));
        try std.testing.expectEqual(@as(u32, 0), authority.opens.load(.acquire));
    }
    authority.mode.store(.normal, .release);
    // Even a real, correctly pinned image can have an obsolete voter set.
    // The donor must refuse it before issuing a serve grant.
    var stale_meta = meta;
    stale_meta.conf_state = .{ .voters = @constCast(&[_]u64{ 1, 3 }) };
    authority.published_metadata = stale_meta;
    const stale_id = peer.artifactId(try authority.checkpointGeneration());
    const stale_fetch_path = try transport.routes.Routes.snapshotFetchPathV2(a, &stale_id);
    defer a.free(stale_fetch_path);
    const stale_uri = try transport.routes.Routes.join(a, base, stale_fetch_path);
    defer a.free(stale_uri);
    var stale_fetch = fetch;
    stale_fetch.locator = .{ .snapshot_id = &stale_id, .uri = stale_uri, .format = .chunked_manifest_v2 };
    var stale_pin = destination_pin;
    stale_pin.snapshot_id = &stale_id;
    stale_pin.uri = stale_uri;
    try authority.place(1, &.{ 1, 2 }, stale_pin);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, downloader.fetchSnapshot(stale_fetch, target));
    try std.testing.expectEqual(@as(u32, 1), authority.opens.load(.acquire));
    authority.published_metadata = meta;
    try authority.place(1, &.{ 1, 2 }, destination_pin);
    if (std.c.getenv("ANTFLY_TEST_LEGACY_RAFT_BASE_URI")) |old_peer| {
        const old_uri = try transport.routes.Routes.join(a, std.mem.span(old_peer), fetch_path);
        defer a.free(old_uri);
        var old_pin = destination_pin;
        old_pin.uri = old_uri;
        try authority.place(1, &.{ 1, 2 }, old_pin);
        var old_fetch = fetch;
        old_fetch.locator.uri = old_uri;
        try std.testing.expectError(error.SnapshotTransferProtocolUpgradeRequired, downloader.fetchSnapshot(old_fetch, target));
        try authority.place(1, &.{ 1, 2 }, destination_pin);
    }
    var wrong_term = fetch;
    wrong_term.term = 4;
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, downloader.fetchSnapshot(wrong_term, target));
    authority.mode.store(.wrong_key, .release);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, downloader.fetchSnapshot(fetch, target));
    authority.mode.store(.revoke_commit, .release);
    authority.recipient_reads.store(0, .release);
    try std.testing.expectError(error.StoreRootEnrollmentChanged, downloader.fetchSnapshot(fetch, target));
    try std.testing.expectEqual(@as(u32, 2), authority.opens.load(.acquire));
    var denied_manifest = try recipient.request_executor.execute(a, .{ .method = .GET, .uri = uri, .headers = &.{ .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" }, .{ .name = "x-antfly-raft-snapshot-operation", .value = "manifest" } } });
    defer denied_manifest.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), denied_manifest.status);
    const encoded_id = snapshot_transfer.encodeGeneration(try peer.artifactGeneration(&id));
    var denied_release = try recipient.request_executor.execute(a, .{ .method = .DELETE, .uri = uri, .headers = &.{ .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" }, .{ .name = "x-antfly-raft-snapshot-operation", .value = "release" }, .{ .name = "x-antfly-raft-snapshot-generation", .value = &encoded_id } } });
    defer denied_release.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), denied_release.status);
    authority.mode.store(.normal, .release);
    try std.testing.expectEqual(@as(u32, 1), authority.installs.load(.acquire));
    try downloader.fetchSnapshot(fetch, target);
    try std.testing.expectEqual(@as(u32, 2), authority.installs.load(.acquire));
    try std.testing.expectEqual(@as(u32, 2), authority.opens.load(.acquire));
    // The durable store enforces the frame family at the first write.
    // Test that boundary before exercising the independent HTTP grants.
    const artifact_store = donor.server.snapshot_store.?;
    const mislabelled = try peer.checkpointManifest(a, fetch.group_id, fetch.from, meta, ciphertext.len, snapshot_transfer.digest(ciphertext));
    try std.testing.expectEqual(try peer.artifactGeneration(&id), mislabelled.id);
    const wrong_id = peer.cohortArtifactId(mislabelled.id);
    try artifact_store.vtable.begin_chunked_snapshot.?(artifact_store.ptr, mislabelled.manifest, &wrong_id, .signed_cohort);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, artifact_store.vtable.put_snapshot_chunk.?(artifact_store.ptr, &wrong_id, mislabelled.id, 0, ciphertext));
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, artifact_store.vtable.commit_chunked_snapshot.?(artifact_store.ptr, a, &wrong_id, mislabelled.id, false));
    const cohort_body = try std.mem.concat(a, u8, &.{ @import("../data/storage/managed_apply_snapshot.zig").transfer_magic, ciphertext });
    defer a.free(cohort_body);
    const framed = try peer.checkpointManifest(a, fetch.group_id, fetch.from, meta, cohort_body.len, snapshot_transfer.digest(cohort_body));
    const cohort_offer: @import("transport/managed_cohort.zig").CheckpointOffer = .{
        .leader_term = fetch.term,
        .term = meta.term,
        .index = meta.index,
        .bytes = cohort_body.len,
        .generation = framed.id,
        .manifest_sha256 = @splat(1),
    };
    const cohort_fetcher = recipient.transport_stack.snapshot_transport;
    const commitment: [32]u8 = @splat(11);
    const cohort_id = peer.cohortArtifactId(cohort_offer.generation);
    const cohort_path = try transport.routes.Routes.snapshotFetchPathV2(a, &cohort_id);
    defer a.free(cohort_path);
    const cohort_uri = try transport.routes.Routes.join(a, base, cohort_path);
    defer a.free(cohort_uri);
    var wrong_route = fetch;
    wrong_route.locator = .{ .snapshot_id = &cohort_id, .uri = cohort_uri, .format = .chunked_manifest_v2 };
    try std.testing.expectError(error.SnapshotTransferProtocolUpgradeRequired, downloader.fetchSnapshot(wrong_route, target));
    try artifact_store.vtable.begin_chunked_snapshot.?(artifact_store.ptr, framed.manifest, &cohort_id, .signed_cohort);
    try artifact_store.vtable.put_snapshot_chunk.?(artifact_store.ptr, &cohort_id, framed.id, 0, cohort_body);
    try std.testing.expect((try artifact_store.vtable.commit_chunked_snapshot.?(artifact_store.ptr, a, &cohort_id, framed.id, false)) == null);
    const probe = try transport.routes.Routes.join(a, base, peer.path);
    defer a.free(probe);
    var cancellation: transport.http_common.RequestCancellation = .{};
    // An ordinary grant is valid only for the native generation pinned
    // in the recipient's placement. Even with a substituted cohort, it
    // cannot authorize a read from the cohort route.
    const ordinary_grant = try recipient_auth.negotiateRead(a, recipient.request_executor, probe, .{
        .group = fetch.group_id,
        .from = fetch.from,
        .to = 2,
        .generation = try peer.artifactGeneration(&id),
        .bootstrap_read = true,
        .bootstrap_term = fetch.term,
    }, 1000, &cancellation);
    const ordinary_prefix = peer.ReadGrant.proofOffset(ordinary_grant.transfer);
    const commitment_hex = std.fmt.bytesToHex(commitment, .lower);
    const substituted = try std.mem.concat(a, u8, &.{ ordinary_grant.header()[0..ordinary_prefix], &commitment_hex, ordinary_grant.header()[ordinary_prefix..] });
    defer a.free(substituted);
    var wrong_grant = try recipient.request_executor.execute(a, .{ .method = .GET, .uri = cohort_uri, .headers = &.{
        .{ .name = "x-antfly-raft-snapshot-protocol", .value = "2" },
        .{ .name = "x-antfly-raft-snapshot-operation", .value = "manifest" },
        .{ .name = peer.read_grant_header, .value = substituted },
    } });
    defer wrong_grant.deinit(a);
    try std.testing.expectEqual(@as(u16, 403), wrong_grant.status);
    var mismatched_offer = cohort_offer;
    mismatched_offer.bytes += 1;
    try std.testing.expectError(error.SnapshotTransferIdentityMismatch, cohort_fetcher.fetchCohortCheckpoint(base, fetch.group_id, fetch.from, commitment, meta.conf_state.voters, mismatched_offer, target, null));
    var stale_leader = cohort_offer;
    stale_leader.leader_term += 1;
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, cohort_fetcher.fetchCohortCheckpoint(base, fetch.group_id, fetch.from, commitment, meta.conf_state.voters, stale_leader, target, null));
    try std.testing.expectEqual(@as(u32, 2), authority.installs.load(.acquire));
    try std.testing.expectEqual(@as(u32, 2), authority.opens.load(.acquire));
    try authority.place(0, &.{ 1, 2, 3 }, null);
    try authority.place(1, &.{ 1, 2, 3 }, destination_pin);
    authority.mode.store(.expanded_configuration, .release);
    try std.testing.expectError(error.ManagedSnapshotPeerRejected, downloader.fetchSnapshot(fetch, target));
    try std.testing.expectEqual(@as(u32, 2), authority.opens.load(.acquire));
    try std.testing.expectEqual(@as(u32, 2), authority.installs.load(.acquire));
    try authority.place(1, &.{ 1, 2, 3 }, null);
    try authority.reopenMetadata(metadata_root, &metadata_open);
    try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, downloader.fetchSnapshot(fetch, target));
    try std.testing.expectEqual(@as(u32, 2), authority.opens.load(.acquire));
    try std.testing.expectEqual(@as(u32, 2), authority.installs.load(.acquire));
    var recovered = try apply.RaftApplyStore.init(a, authority.destination);
    defer recovered.deinit();
    const pulled = try recovered.groupState(arena.allocator(), 31);
    try std.testing.expectEqual(@as(usize, 1), pulled.len);
    try std.testing.expectEqualStrings(marker, pulled[0].value);

    authority.mode.store(.normal, .release);
    try authority.place(0, &.{ 1, 2 }, null);
    try authority.place(1, &.{ 1, 2 }, destination_pin);
    const host_root = try std.fs.path.join(arena.allocator(), &.{ dir2, "reconciled" });
    var staged_cfg = authority.destination;
    staged_cfg.root_dir = try std.fs.path.join(arena.allocator(), &.{ host_root, "projection" });
    const record: catalog.ReplicaRecord = .{ .group_id = 31, .local_node_id = 2, .replica_id = 2, .metadata_version = 2, .bootstrap_mode = .fetch_snapshot, .snapshot_bootstrap = destination_pin };
    {
        var projection = try apply.RaftApplyStore.init(a, staged_cfg);
        defer projection.deinit();
        var base_store = raft_engine.core.MemoryStorage.init(a);
        defer base_store.deinit();
        var factory = test_vopr.SimulationDescriptorFactory{ .alloc = a, .store = &base_store, .peers = &.{ 1, 2 } };
        const catalog_path = try std.fs.path.join(arena.allocator(), &.{ host_root, "replicas.json" });
        {
            var before_crash = try catalog.FileReplicaCatalog.init(a, catalog_path);
            defer before_crash.deinit();
            var prior = record;
            prior.metadata_version = 1;
            try before_crash.catalog().upsertReplica(prior);
        }
        var live = try @import("managed_host.zig").ManagedHttpHost.init(a, .{
            .http = .{ .host = .{ .local_node_id = 2, .replica_root_dir = host_root, .replica_catalog_path = catalog_path, .replica_state_backend = .wal }, .transport = .{ .driver = .{ .async_send_worker_count = 0 }, .snapshot = .{ .root_dir = try std.fs.path.join(arena.allocator(), &.{ host_root, "artifacts" }) } } },
            .wal_replica_state = .{ .wal = .{ .backend = .lsm, .directory_keyring = .{ .owner = "reconciled-voter", .keyring_path = other } }, .applied_watermark_persist_interval = 1 },
        }, .{ .http = .{ .host = .{ .descriptor_factory = factory.iface() } }, .data_snapshot_builder = projection.snapshotBuilder() });
        defer live.deinit();
        const host = live.http_host.host;
        try std.testing.expect(host.startup_managed_reconcile_pending and !host.hasReplica(31));
        host.deps.managed_bootstrap_authority = recipient_auth;
        live.http_host.transport_stack.snapshot_transport.cfg.managed_peer_authority = recipient_auth;
        {
            var revoked = try host.prepareReplicaUnpublished(record, false);
            defer revoked.deinit(a);
            try std.testing.expect(revoked.managed_fetch != null);
            try std.testing.expect(host.deps.replica_catalog.?.containsReplica(31));
            try std.testing.expect(!host.hasReplica(31));
            try std.testing.expectEqual(@as(usize, ciphertext.len), host.metricsSnapshot().pending_inbound_snapshot_bytes);
            try authority.place(1, &.{ 1, 2 }, null);
            try std.testing.expectError(error.InvalidPrimaryKeyPolicyBinding, host.verifyPreparedBootstrap(&revoked));
            try std.testing.expectError(error.ManagedSnapshotPeerRejected, host.installPreparedReplica(record, &revoked));
        }
        try std.testing.expect(!host.hasReplica(31));
        try std.testing.expectEqual(@as(usize, 0), host.metricsSnapshot().pending_inbound_snapshot_bytes);
        try authority.place(1, &.{ 1, 2 }, destination_pin);
        try live.apply(.{ .replica_intent = .{ .upsert = .{ .record = record, .store_id = 20, .peer_node_ids = &.{ 1, 2 } } } });
        var plan = try live.prepareReconcile();
        defer plan.deinit();
        try plan.prepareDurable();
        try std.testing.expect(!host.hasReplica(31));
        // The bytes are present before either catalog publication or Raft
        // mutation. Publication must succeed while the donor is offline.
        donor.stop();
        const published = try plan.commit();
        try std.testing.expectEqual(@as(usize, 1), published.ensured);
        try std.testing.expect(host.deps.replica_catalog.?.containsReplica(31));
        try std.testing.expect(try host.runtime_host.processReady(31));
        try std.testing.expectEqual(@as(u64, 7), host.raftStatus(31).?.applied_index);
        const local_factory = live.owned_wal_replica_provider.?.descriptorFactory();
        var repeat = try local_factory.buildDescriptor(record);
        defer local_factory.freeDescriptor(a, &repeat);
        try std.testing.expect(repeat.bootstrap == .persisted);
    }
    {
        var cold = try apply.RaftApplyStore.init(a, staged_cfg);
        defer cold.deinit();
        const rows = try cold.groupState(arena.allocator(), 31);
        try std.testing.expectEqual(@as(usize, 1), rows.len);
        try std.testing.expectEqualStrings(marker, rows[0].value);
        const storage = @import("storage/mod.zig");
        var layout = try storage.ReplicaPathLayout.initForLocalNode(a, host_root, 31, 2);
        defer layout.deinit(a);
        var wal = try storage.WalReplicaState.init(a, layout, .{ .wal = .{ .backend = .lsm, .directory_keyring = .{ .owner = "reconciled-voter", .keyring_path = other, .create_if_missing = false } } });
        defer wal.deinit();
        try std.testing.expectEqual(@as(u64, 7), wal.durable_snapshot.index);
        try std.testing.expectEqual(@as(u64, 7), wal.completedAppliedIndex());
    }
    {
        const storage = @import("storage/mod.zig");
        const wal_cfg: storage.WalReplicaStateConfig = .{ .wal = .{ .backend = .lsm, .directory_keyring = .{ .owner = "reconciled-voter", .keyring_path = other } } };
        var base_store = raft_engine.core.MemoryStorage.init(a);
        defer base_store.deinit();
        var base_factory = test_vopr.SimulationDescriptorFactory{ .alloc = a, .store = &base_store, .peers = &.{ 1, 2 } };
        var provider = try storage.WalReplicaProvider.init(a, .{ .root_dir = host_root, .state = wal_cfg }, base_factory.iface());
        defer provider.deinit();
        const factory = provider.descriptorFactory();
        var changed = record;
        changed.snapshot_bootstrap = stale_pin;
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, factory.buildDescriptor(changed));
        var valid = try factory.buildDescriptor(record);
        defer factory.freeDescriptor(a, &valid);
        try std.testing.expect(valid.bootstrap == .persisted);
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, factory.buildDescriptor(changed));

        const dirty_root = try std.fs.path.join(arena.allocator(), &.{ dir2, "only-log" });
        {
            var layout = try storage.ReplicaPathLayout.initForLocalNode(a, dirty_root, 31, 2);
            defer layout.deinit(a);
            var suffix = try storage.WalReplicaState.init(a, layout, wal_cfg);
            defer suffix.deinit();
            try suffix.groupStorage().persistReady(31, .{
                .hard_state = .{ .current_term = 3, .commit_index = 1 },
                .entries = &.{.{ .term = 3, .index = 1, .data = @constCast("earlier history") }},
            });
        }
        var dirty = try storage.WalReplicaProvider.init(a, .{ .root_dir = dirty_root, .state = wal_cfg }, base_factory.iface());
        defer dirty.deinit();
        try std.testing.expectError(error.ManagedSnapshotPeerRejected, dirty.descriptorFactory().buildDescriptor(record));
        try std.testing.expect(dirty.stateForGroup(31) == null);
    }
}

test "http host reserves service workers through its runtime and rolls back overcommit" {
    for (0..5) |capacity| {
        var runtime = try backend_runtime_mod.BackendRuntimeHandle.init(std.testing.allocator, .{ .lane_limits = .{ .worker_capacity = @intCast(capacity) } });
        defer runtime.deinit();
        try std.testing.expectError(error.WorkerCapacityExceeded, HttpHost.init(std.testing.allocator, .{
            .host = .{ .local_node_id = 1 },
            .transport = .{ .driver = .{ .async_send_worker_count = 1 }, .snapshot = .{ .root_dir = "/tmp", .async_send_worker_count = 1 } },
        }, .{ .backend_runtime = runtime.ptr() }));
        try std.testing.expectEqual(@as(usize, 0), runtime.ptr().laneStats().reserved_workers);
        try std.testing.expectEqual(@as(usize, 0), runtime.ptr().laneStats().worker_active_leases);
    }
    var runtime = try backend_runtime_mod.BackendRuntimeHandle.init(std.testing.allocator, .{ .lane_limits = .{ .worker_capacity = 5 } });
    defer runtime.deinit();
    var host = try HttpHost.init(std.testing.allocator, .{
        .host = .{ .local_node_id = 1 },
        .transport = .{ .driver = .{ .async_send_worker_count = 1 }, .snapshot = .{ .root_dir = "/tmp", .async_send_worker_count = 1 } },
    }, .{ .backend_runtime = runtime.ptr() });
    var live = true;
    defer if (live) host.deinit();
    try host.start();
    try std.testing.expectEqual(@as(usize, 5), runtime.ptr().laneStats().reserved_workers);
    const runtime_io = runtime.ptr().io() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(runtime_io.userdata, host.host.deps.io.userdata);
    try std.testing.expectEqual(runtime_io.vtable, host.host.deps.io.vtable);
    try std.testing.expect(host.transport_stack.driver.sender_io == null);
    try std.testing.expect(host.transport_stack.snapshot_transport.sender_io == null);
    try std.testing.expect(host.listener.?.accept_io == null);
    try std.testing.expect(host.listener.?.peer_observer.?.control_io == null);
    host.beginTransportShutdown();
    try std.testing.expect(host.owned_snapshot_store.?.artifact_maintenance_stop.load(.acquire));
    host.deinit();
    live = false;
    try std.testing.expectEqual(@as(usize, 0), runtime.ptr().laneStats().reserved_workers);
}
