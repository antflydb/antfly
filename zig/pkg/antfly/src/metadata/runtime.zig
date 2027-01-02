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
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const antfly = @import("runtime_root.zig");
const storage_source_options = @import("storage_source_options");
const kernel_owner_client = @import("../storage/kernel_owner_client.zig");
const metadata_replica_root_client = @import("../storage/metadata_replica_root_client.zig");
const internal_service_auth = @import("../api/internal_service_auth.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const group_ids = @import("antfly_local_sources").common_group_ids;
const build_options = @import("build_options");
const raft_engine = @import("raft_engine");
const platform = @import("antfly_platform");
const tracing = @import("../tracing/mod.zig");
const backend_runtime_mod = @import("antfly_local_sources").storage_background_runtime;
const metadata_http_client = @import("http_client.zig");
const platform_time = @import("antfly_platform").time;
const thread_config = @import("antfly_local_sources").runtime_thread_config;

const linked_storage = storage_source_options.control_only;
const StorageKernelContext = if (linked_storage)
    kernel_owner_client.Context
else
    struct {
        pub fn deinit(self: *@This()) void {
            self.* = .{};
        }
    };

fn storageKernelContextHandle(context: ?StorageKernelContext) ?*anyopaque {
    if (comptime linked_storage) {
        return if (context) |value| value.handle else null;
    }
    return null;
}

const LegacyAuthBackend = if (linked_storage) struct {} else antfly.lsm_backend.BackendHandle;
const KernelReplicaRootReconciler = if (linked_storage) struct {
    alloc: std.mem.Allocator,
    context: ?*anyopaque,
    replica_root_dir: []const u8,

    fn hook(self: *@This()) antfly.metadata_service.LocalReplicaRootReconcileHook {
        return .{ .ptr = self, .vtable = &.{ .run = reconcile } };
    }

    fn reconcile(
        ptr: *anyopaque,
        request: antfly.metadata_service.LocalReplicaRootReconcileHook.Request,
    ) !metadata_replica_root_client.ProvisionSummary {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return try metadata_replica_root_client.reconcile(
            self.alloc,
            self.context,
            self.replica_root_dir,
            request.metadata_group_id,
            request.group_ids,
            request.tables,
            request.ranges,
        );
    }
} else struct {};

const setup_io_thread_stack_size = 1 * 1024 * 1024;
const catalog_io_thread_stack_size = @max(16 * 1024 * 1024, @import("http_server.zig").catalog_handler_stack_size);
const metadata_raft_retained_entries = 1024;
const metadata_raft_compaction_min_interval_entries = 512;
const metadata_raft_election_max_ticks = 60;
const metadata_bootstrap_campaign_retry_min_interval_ns: u64 = 500 * std.time.ns_per_ms;
const trusted_principal_secret_key = "antfly.trusted_principal.secret";
const trusted_principal_issuer_key = "antfly.trusted_principal.issuer";
const setting_authority_secret_key = "antfly.setting_authority.secret";
const setting_authority_issuer_key = "antfly.setting_authority.issuer";
const internal_service_secret_key = "antfly.internal_service.secret";
const internal_service_verification_secret_key = "antfly.internal_service.verification_secret";
const internal_service_issuer_key = "antfly.internal_service.issuer";
const internal_service_rollout_mode_key = "antfly.internal_service.rollout_mode";

pub fn isExpectedControlRoundError(err: anyerror) bool {
    // Control-round reconciliation is idempotent and is re-driven from the
    // authoritative store on the next tick. A post-admission authority loss
    // is deliberately *not* a generally retryable client mutation, but it is
    // a safe control-loop deferral: the admitted command may already have
    // committed and the next round will observe or supersede it.
    // A decoder floor may advance after off-lock readiness capture. The
    // append guard correctly rejects that old proof; the next control round
    // must reacquire it without terminating the metadata process.
    return antfly.metadata.authority.isRetryableError(err) or
        err == error.MetadataMutationOutcomeUnknown or
        err == error.TableTopologyProtocolUpgradeRequired;
}

const metadata_raft_max_snapshot_transfer_bytes: usize = 1 << 30;
const metadata_raft_max_regular_ready_bytes: usize = 64 * 1024 * 1024;
// Bound each follower's append pipeline so ordinary replication cannot build
// an aggregate Ready large enough to trip the runtime's last-resort ceiling.
const metadata_raft_max_inflight_bytes_per_peer: usize = metadata_raft_max_regular_ready_bytes;
const metadata_raft_max_single_ready_bytes: usize =
    metadata_raft_max_snapshot_transfer_bytes + metadata_raft_max_regular_ready_bytes;

fn metadataRaftRuntimeConfig() raft_engine.runtime.RuntimeConfig {
    return .{
        .max_tick_batch = 32,
        .max_pending_outbound_messages = 4096,
        .max_pending_outbound_bytes = 16 * 1024 * 1024,
        // One Ready may exceed the queue budget for liveness, but never the
        // configured snapshot ceiling plus one bounded regular batch.
        .max_single_outbound_ready_bytes = metadata_raft_max_single_ready_bytes,
        .max_transport_messages_per_round = 64,
        .max_transport_bytes_per_round = 512 * 1024,
        .max_snapshot_submissions_per_round = 2,
        .max_snapshot_submission_scans_per_round = 32,
        .max_pending_apply_tasks = 1024,
        .max_pending_apply_bytes = 16 * 1024 * 1024,
        // Async Ready retains the unstable batch plus its storage message and
        // responses. Preserve the same logical 64 MiB admission ceiling while
        // explicitly accounting for these bounded ownership copies.
        .max_pending_persistence_tasks = 1,
        .max_pending_persistence_bytes = 16 * 1024 * 1024,
        .max_single_persistence_bytes = 7 * metadata_raft_max_regular_ready_bytes + 1024 * 1024,
        .max_single_apply_ready_bytes = metadata_raft_max_single_ready_bytes,
        .max_pending_snapshot_bytes = metadata_raft_max_snapshot_transfer_bytes,
        .max_apply_tasks_per_round = 16,
        .applied_log_retained_entries = metadata_raft_retained_entries,
        .applied_log_compaction_min_interval_entries = metadata_raft_compaction_min_interval_entries,
        .applied_log_compaction_single_node_only = false,
    };
}

const catalog_protection = @import("raft_protection.zig");

const agent_voter = @import("agent_voter_host.zig");
const AgentHost = agent_voter.Host(3);
const catalog_runtime = @import("quepaxa_catalog_runtime.zig");
const catalog_voter = @import("quepaxa_catalog_host.zig");

const AgentRecoveryAction = union(enum) {
    stage: []const u8,
    admit: []const u8,
};

const CliConfig = struct {
    agent_profile_path: ?[]const u8 = null,
    write_agent_backup_path: ?[]const u8 = null,
    agent_recovery: ?AgentRecoveryAction = null,
    agent_recovery_signature: ?[]const u8 = null,
    catalog_profile_path: ?[]const u8 = null,
    rebuild_profile_path: ?[]const u8 = null,
    config_path: ?[]const u8 = null,
    online_merge_enabled: bool = true,
    experimental: bool = false,
    raft_host: ?[]const u8 = null,
    raft_port: ?u16 = null,
    api_host: ?[]const u8 = null,
    api_port: ?u16 = null,
    cluster_json: ?[]const u8 = null,
    health_enabled: ?bool = null,
    health_port: ?u16 = null,
    raft_tick_ms: u64 = antfly.raft.RuntimeCadence.default_raft_tick_ms,
    control_tick_ms: u64 = antfly.raft.RuntimeCadence.default_control_tick_ms,
    local_node_id: ?u64 = null,
    data_dir: ?[]const u8 = null,
    replica_root_dir: ?[]const u8 = null,
    replica_catalog_path: ?[]const u8 = null,
    snapshot_root_dir: ?[]const u8 = null,
    native_backup_keyring_file: ?[]const u8 = null,
    native_restore_keyring_file: ?[]const u8 = null,
    extension_package_store_dir: ?[]const u8 = null,
    secret_store_paths: std.ArrayListUnmanaged([]const u8) = .empty,
    auth_enabled: ?bool = null,
    help: bool = false,
    check_tenant_upgrade: bool = false,

    pub fn deinit(self: *CliConfig, alloc: std.mem.Allocator) void {
        self.secret_store_paths.deinit(alloc);
        self.* = undefined;
    }
};

const Factory = struct {
    catalog_owner: catalog_protection.Owner = undefined,
    alloc: std.mem.Allocator,
    store: *raft_engine.core.MemoryStorage,
    metadata_group_id: u64,
    metadata_peer_node_ids: []u64 = &.{},

    pub fn deinit(self: *@This()) void {
        if (self.metadata_peer_node_ids.len > 0) self.alloc.free(self.metadata_peer_node_ids);
        self.* = undefined;
    }

    fn iface(self: *@This()) antfly.raft.ReplicaDescriptorFactory {
        return .{
            .ptr = self,
            .vtable = &.{
                .build_descriptor = buildDescriptor,
                .free_descriptor = freeDescriptor,
                .accepts_record = acceptsRecord,
            },
        };
    }

    fn acceptsRecord(ptr: *anyopaque, record: antfly.raft.catalog.ReplicaRecord) bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return record.group_id == self.metadata_group_id;
    }

    fn buildDescriptor(ptr: *anyopaque, record: antfly.raft.catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const peer_source = if (record.group_id == self.metadata_group_id and self.metadata_peer_node_ids.len > 0)
            self.metadata_peer_node_ids
        else
            &[_]u64{record.local_node_id};
        const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, peer_source);
        errdefer self.alloc.free(peers);
        var bootstrap = try antfly.raft.catalog.runtimeBootstrapFromRecord(self.alloc, record);
        errdefer antfly.raft.catalog.freeRuntimeBootstrap(self.alloc, &bootstrap);
        return .{
            .group = .{
                .group_id = record.group_id,
                .local_node_id = record.local_node_id,
                .raft_config = .{
                    .id = record.local_node_id,
                    .group_id = record.group_id,
                    .peers = peers,
                    .election_tick = 30,
                    .heartbeat_tick = 1,
                    .async_storage_writes = true,
                    .max_uncommitted_entries_size = metadata_raft_max_regular_ready_bytes,
                    .pre_vote = true,
                    .check_quorum = true,
                    .step_down_on_removal = true,
                    .max_size_per_msg = metadata_raft_max_regular_ready_bytes,
                    .max_inflight_bytes = metadata_raft_max_inflight_bytes_per_peer,
                    .max_committed_size_per_ready = metadata_raft_max_regular_ready_bytes,
                    .random_seed = antfly.raft.stableRandomSeed(record.group_id, record.local_node_id),
                },
                .storage = self.store.storage(),
            },
            .bootstrap = bootstrap,
        };
    }

    fn freeDescriptor(_: *anyopaque, alloc: std.mem.Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
        antfly.raft.catalog.freeRuntimeBootstrap(alloc, &desc.bootstrap);
        alloc.free(desc.group.raft_config.peers);
    }
};

const ResolvedPaths = struct {
    replica_root_dir: []u8,
    replica_catalog_path: []u8,
    snapshot_root_dir: []u8,
    auth_store_root_dir: []u8,
    extension_package_store_dir: []u8,

    pub fn deinit(self: ResolvedPaths, alloc: std.mem.Allocator) void {
        alloc.free(self.replica_root_dir);
        alloc.free(self.replica_catalog_path);
        alloc.free(self.snapshot_root_dir);
        alloc.free(self.auth_store_root_dir);
        alloc.free(self.extension_package_store_dir);
    }
};

/// Backs the metadata server's health/metrics endpoints. Exposes local raft
/// host metrics and managed-service metrics as Prometheus text, and reports
/// readiness from a cached, constant-time probe flag. Shared by the standalone
/// metadata runtime and the standalone runtime so both expose the same metric set.
pub const HealthSource = struct {
    server: *Server,
    raft_progress: ?*const antfly.raft.ManagedProgressDriver = null,
    supervisor: ?*const antfly.common.runtime_lifecycle.RuntimeSupervisor = null,

    pub fn readiness(self: *HealthSource) antfly.common.health_server.ReadinessChecker {
        return .{
            .ptr = self,
            .vtable = &.{ .check = checkReady },
        };
    }

    pub fn metricsWriter(self: *HealthSource) antfly.common.health_server.MetricsWriter {
        return .{
            .ptr = self,
            .vtable = &.{ .write_metrics = writeMetrics },
        };
    }

    fn checkReady(ptr: *anyopaque) bool {
        const self: *HealthSource = @ptrCast(@alignCast(ptr));
        const persistence_timeout_ns = if (self.raft_progress) |progress| progress.stall_timeout_ns else 5 * std.time.ns_per_s;
        return (self.supervisor == null or self.supervisor.?.currentState() == .ready) and
            self.server.metadataHttpService().probeReady() and
            self.server.server.adminListenerHealthy() and
            (self.raft_progress == null or self.raft_progress.?.isHealthy()) and
            !self.server.metadataHttpService().raft.host.http_host.host.persistenceIsStalled(persistence_timeout_ns);
    }

    fn writeMetrics(ptr: *anyopaque, writer: *std.Io.Writer) anyerror!void {
        const self: *HealthSource = @ptrCast(@alignCast(ptr));
        const svc = self.server.metadataHttpService();
        const host_metrics = svc.raft.host.http_host.metricsSnapshot();
        const svc_metrics = svc.metrics();
        const memory = svc.memoryDiagnostics();
        const raft_storage = self.server.metadataRaftStorageDiagnostics();
        const backend_runtime = self.server.server.svc.ensureBackendRuntime() catch null;

        try @import("antfly_local_sources").api_query_contract.operation_trace.writePrometheus(writer);
        const append = antfly.common.health_server.appendPromMetric;

        if (self.supervisor) |supervisor| {
            try append(writer, "antfly_runtime_supervisor_state", "gauge", "Runtime supervisor phase (0 starting, 1 ready, 2 quiescing, 3 failed, 4 stopped)", @backingInt(supervisor.currentState()));
            try append(writer, "antfly_runtime_supervisor_cancelled", "gauge", "Whether process-level runtime cancellation has been requested", @intFromBool(supervisor.token().isCancelled()));
        }

        if (backend_runtime) |runtime| {
            const lanes = runtime.laneStats();
            try append(writer, "antfly_executor_api_active_leases", "gauge", "Active API executor lifetime leases", lanes.api_active_leases);
            try append(writer, "antfly_executor_api_peak_leases", "gauge", "Peak API executor lifetime leases", lanes.api_peak_leases);
            try append(writer, "antfly_executor_api_acquisitions_total", "counter", "Successful API executor lease acquisitions", lanes.api_acquisitions_total);
            try append(writer, "antfly_executor_api_rejections_total", "counter", "API executor lease acquisitions rejected during shutdown", lanes.api_rejections_total);
            try append(writer, "antfly_executor_inference_active_leases", "gauge", "Active inference executor lifetime leases", lanes.inference_active_leases);
            try append(writer, "antfly_executor_inference_peak_leases", "gauge", "Peak inference executor lifetime leases", lanes.inference_peak_leases);
            try append(writer, "antfly_executor_inference_acquisitions_total", "counter", "Successful inference executor lease acquisitions", lanes.inference_acquisitions_total);
            try append(writer, "antfly_executor_inference_rejections_total", "counter", "Inference executor lease acquisitions rejected during shutdown", lanes.inference_rejections_total);
            try append(writer, "antfly_executor_worker_capacity", "gauge", "Maximum dedicated service worker reservations", lanes.worker_capacity);
            try append(writer, "antfly_executor_reserved_workers", "gauge", "Dedicated service workers reserved by runtime owners", lanes.reserved_workers);
            try append(writer, "antfly_executor_peak_reserved_workers", "gauge", "Peak dedicated service worker reservations", lanes.peak_reserved_workers);
            try append(writer, "antfly_executor_worker_active_leases", "gauge", "Active dedicated service worker owners", lanes.worker_active_leases);
            try append(writer, "antfly_executor_control_active_leases", "gauge", "Active control executor lifetime leases", lanes.control_active_leases);
            try append(writer, "antfly_executor_control_peak_leases", "gauge", "Peak control executor lifetime leases", lanes.control_peak_leases);
            try append(writer, "antfly_executor_control_acquisitions_total", "counter", "Successful control executor lease acquisitions", lanes.control_acquisitions_total);
            try append(writer, "antfly_executor_control_rejections_total", "counter", "Control executor lease acquisitions rejected during shutdown", lanes.control_rejections_total);
        }

        if (self.server.server.owned_public_http_server) |public_api| {
            if (public_api.pgwireStats()) |pool| try pool.writePrometheus(writer);
            const query = public_api.queryAdmissionStats();
            const write = public_api.writeAdmissionStats();
            const inference = public_api.inferenceAdmissionStats();
            try antfly.common.request_admission.appendPrometheusMetrics(writer, .query, query);
            try antfly.common.request_admission.appendPrometheusMetrics(writer, .write, write);
            try antfly.common.request_admission.appendPrometheusMetrics(writer, .inference, inference);
        }

        try append(writer, "antfly_raft_hosted_groups", "gauge", "Number of raft groups hosted on this node", @intCast(host_metrics.hosted_groups));
        try append(writer, "antfly_raft_quarantined_groups", "gauge", "Number of raft groups stopped by a hard Ready safety invariant and awaiting explicit recovery", @intCast(host_metrics.quarantined_groups));
        try append(writer, "antfly_raft_replica_admission_conflicts_active", "gauge", "Replicas whose desired restart-scoped policy differs from the live runtime", host_metrics.replica_admission_conflicts_active);
        try append(writer, "antfly_raft_replica_admission_conflicts_total", "counter", "Distinct replica admission conflicts observed", host_metrics.replica_admission_conflicts);
        try append(writer, "antfly_raft_membership_converged_groups", "gauge", "Local replica intents whose observed Raft membership is converged", host_metrics.membership_converged);
        try append(writer, "antfly_raft_membership_waiting_for_replica_groups", "gauge", "Local replica intents awaiting runtime admission", host_metrics.membership_waiting_for_replica);
        try append(writer, "antfly_raft_membership_waiting_for_leader_groups", "gauge", "Local replica intents awaiting a Raft leader for membership convergence", host_metrics.membership_waiting_for_leader);
        try append(writer, "antfly_raft_membership_waiting_for_local_voter_groups", "gauge", "Local replica intents whose local node cannot yet propose membership", host_metrics.membership_waiting_for_local_voter);
        try append(writer, "antfly_raft_membership_waiting_for_pending_change_groups", "gauge", "Local replica intents awaiting an in-flight configuration change", host_metrics.membership_waiting_for_pending_change);
        try append(writer, "antfly_raft_membership_waiting_for_policy_groups", "gauge", "Local replica intents fenced by membership policy", host_metrics.membership_waiting_for_policy);
        try append(writer, "antfly_raft_route_retrying_groups", "gauge", "Local Raft groups retrying peer endpoint convergence", host_metrics.route_retrying_groups);
        try append(writer, "antfly_raft_reconcile_failed_groups", "gauge", "Local Raft groups with a failed reconciliation phase", host_metrics.reconcile_failed_groups);
        try append(writer, "antfly_raft_quarantined_inbound_messages_dropped_total", "counter", "Inbound Raft messages isolated to quarantined groups", host_metrics.quarantined_inbound_message_drops);
        try append(writer, "antfly_raft_quarantine_resume_attempts_total", "counter", "Fenced operator attempts to resume quarantined Raft groups", host_metrics.runtime_quarantine_resume_attempts);
        try append(writer, "antfly_raft_quarantine_resume_successes_total", "counter", "Successful fenced resumes of quarantined Raft groups", host_metrics.runtime_quarantine_resume_successes);
        try append(writer, "antfly_raft_quarantine_resume_conflicts_total", "counter", "Rejected stale quarantine incident acknowledgements", host_metrics.runtime_quarantine_resume_conflicts);
        try append(writer, "antfly_raft_reconcile_rounds_total", "counter", "Total number of reconcile rounds", @intCast(host_metrics.reconcile_rounds));
        try append(writer, "antfly_raft_ensure_replica_calls_total", "counter", "Total ensure_replica calls", @intCast(host_metrics.ensure_replica_calls));
        try append(writer, "antfly_raft_remove_replica_calls_total", "counter", "Total remove_replica calls", @intCast(host_metrics.remove_replica_calls));
        try append(writer, "antfly_raft_runtime_rounds_total", "counter", "Total raft runtime rounds", @intCast(host_metrics.runtime_rounds));
        try append(writer, "antfly_raft_runtime_ticked_groups_total", "counter", "Total raft groups ticked by the runtime", @intCast(host_metrics.runtime_ticked_groups));
        try append(writer, "antfly_raft_runtime_processed_groups_total", "counter", "Total raft ready groups processed by the runtime", @intCast(host_metrics.runtime_processed_groups));
        try append(writer, "antfly_raft_runtime_transport_message_sends_total", "counter", "Total raft transport messages flushed by the runtime", @intCast(host_metrics.runtime_transport_message_sends));
        try append(writer, "antfly_raft_runtime_pending_outbound_messages", "gauge", "Pending outbound raft messages inside the runtime", @intCast(host_metrics.runtime_pending_outbound_messages));
        try append(writer, "antfly_raft_runtime_pending_outbound_bytes", "gauge", "Approximate pending outbound raft bytes inside the runtime", @intCast(host_metrics.runtime_pending_outbound_bytes));
        try append(writer, "antfly_raft_runtime_pending_apply_tasks", "gauge", "Pending raft apply tasks inside the runtime", @intCast(host_metrics.runtime_pending_apply_tasks));
        try append(writer, "antfly_raft_runtime_pending_apply_bytes", "gauge", "Approximate pending raft apply bytes inside the runtime", @intCast(host_metrics.runtime_pending_apply_bytes));
        try append(writer, "antfly_raft_runtime_pending_persistence_tasks", "gauge", "Pending asynchronous raft durability barriers", @intCast(host_metrics.runtime_pending_persistence_tasks));
        try append(writer, "antfly_raft_runtime_pending_persistence_bytes", "gauge", "Accounted bytes owned by asynchronous raft durability barriers", @intCast(host_metrics.runtime_pending_persistence_bytes));
        try append(writer, "antfly_raft_runtime_pending_persistence_age_ms", "gauge", "Age of the oldest pending asynchronous raft durability barrier in milliseconds", host_metrics.runtime_pending_persistence_age_ms);
        try append(writer, "antfly_raft_runtime_transport_queue_denials_total", "counter", "Total raft ready denials from outbound transport queue pressure", @intCast(host_metrics.runtime_transport_queue_denials));
        try append(writer, "antfly_raft_runtime_apply_queue_denials_total", "counter", "Total raft ready denials from apply queue pressure", @intCast(host_metrics.runtime_apply_queue_denials));
        try append(writer, "antfly_raft_runtime_oversized_outbound_ready_rejections_total", "counter", "Raft Ready batches rejected because outbound bytes exceeded the hard safety ceiling", @intCast(host_metrics.runtime_oversized_outbound_ready_rejections));
        try append(writer, "antfly_raft_runtime_oversized_apply_ready_rejections_total", "counter", "Raft Ready batches rejected because apply bytes exceeded the hard safety ceiling", @intCast(host_metrics.runtime_oversized_apply_ready_rejections));
        try append(writer, "antfly_raft_snapshot_compaction_completions_total", "counter", "Raft snapshot compactions published", @intCast(host_metrics.runtime_snapshot_compaction_completions));
        try append(writer, "antfly_raft_snapshot_compaction_failures_total", "counter", "Raft snapshot compaction build or publication failures", @intCast(host_metrics.runtime_snapshot_compaction_failures));
        try append(writer, "antfly_raft_snapshot_compaction_candidates", "gauge", "Raft groups currently queued for snapshot compaction", @intCast(host_metrics.runtime_snapshot_compaction_candidates));
        try append(writer, "antfly_raft_backup_bootstrap_attempts_total", "counter", "Total backup bootstrap attempts", @intCast(host_metrics.backup_bootstrap_attempts));
        try append(writer, "antfly_raft_backup_bootstrap_failures_total", "counter", "Total backup bootstrap failures", @intCast(host_metrics.backup_bootstrap_failures));
        try append(writer, "antfly_raft_backup_bootstrap_successes_total", "counter", "Total backup bootstrap successes", @intCast(host_metrics.backup_bootstrap_successes));
        try append(writer, "antfly_raft_backup_bootstrap_durability_pending_total", "counter", "Total backup bootstraps awaiting generation durability confirmation", @intCast(host_metrics.backup_bootstrap_durability_pending));
        try append(writer, "antfly_raft_async_send_enqueued_total", "counter", "Total raft frames enqueued for async HTTP send", host_metrics.async_send_enqueued);
        try append(writer, "antfly_raft_async_send_failed_total", "counter", "Total async raft HTTP send failures before retry or drop", host_metrics.async_send_failed);
        try append(writer, "antfly_raft_async_send_retried_total", "counter", "Total async raft HTTP frames requeued for retry", host_metrics.async_send_retried);
        try append(writer, "antfly_raft_async_send_dropped_total", "counter", "Total async raft HTTP frames dropped after retry or queue limits", host_metrics.async_send_dropped);
        try append(writer, "antfly_raft_async_send_queue_full_total", "counter", "Total async raft HTTP global queue-full events", host_metrics.async_send_queue_full);
        try append(writer, "antfly_raft_async_send_peer_queue_full_total", "counter", "Total async raft HTTP per-peer queue-full events", host_metrics.async_send_peer_queue_full);
        try append(writer, "antfly_raft_async_send_pending", "gauge", "Pending async raft HTTP frames", @intCast(host_metrics.async_send_pending));
        try append(writer, "antfly_raft_async_send_retained_bytes", "gauge", "Retained async raft HTTP bytes including in-flight and failed frames", @intCast(host_metrics.async_send_retained_bytes));
        try append(writer, "antfly_raft_async_send_retained_frames", "gauge", "Retained async raft HTTP frames including in-flight and failed frames", @intCast(host_metrics.async_send_retained_frames));
        try append(writer, "antfly_raft_async_snapshot_send_enqueued_total", "counter", "Total raft snapshots admitted to the bounded async HTTP send lane", host_metrics.async_snapshot_send_enqueued);
        try append(writer, "antfly_raft_async_snapshot_send_failed_total", "counter", "Total async raft snapshot HTTP send failures", host_metrics.async_snapshot_send_failed);
        try append(writer, "antfly_raft_async_snapshot_send_retried_total", "counter", "Total async raft snapshot sends requeued for retry", host_metrics.async_snapshot_send_retried);
        try append(writer, "antfly_raft_async_snapshot_send_dropped_total", "counter", "Total async raft snapshot sends dropped after permanent failure or retry exhaustion", host_metrics.async_snapshot_send_dropped);
        try append(writer, "antfly_raft_async_snapshot_send_deduplicated_total", "counter", "Total duplicate raft snapshot sends coalesced into an existing job", host_metrics.async_snapshot_send_deduplicated);
        try append(writer, "antfly_raft_async_snapshot_send_queue_full_total", "counter", "Total async raft snapshot global queue or byte-budget denials", host_metrics.async_snapshot_send_queue_full);
        try append(writer, "antfly_raft_async_snapshot_send_peer_queue_full_total", "counter", "Total async raft snapshot per-peer queue denials", host_metrics.async_snapshot_send_peer_queue_full);
        try append(writer, "antfly_raft_async_snapshot_send_pending", "gauge", "Queued and active async raft snapshot sends", @intCast(host_metrics.async_snapshot_send_pending));
        try append(writer, "antfly_raft_async_snapshot_send_pending_bytes", "gauge", "Logical snapshot payload bytes retained by the async send lane", @intCast(host_metrics.async_snapshot_send_pending_bytes));

        try append(writer, "antfly_service_queued_updates", "gauge", "Pending metadata updates waiting to apply", @intCast(svc_metrics.queued_updates));
        try append(writer, "antfly_service_applied_updates_total", "counter", "Total applied metadata updates", @intCast(svc_metrics.applied_updates));
        try append(writer, "antfly_service_sync_rounds_total", "counter", "Total metadata sync rounds", @intCast(svc_metrics.sync_rounds));
        try append(writer, "antfly_service_read_index_requests_total", "counter", "Total Raft ReadIndex requests", @intCast(svc_metrics.read_index_requests));
        const reads = svc.readAdmissionCounts();
        try append(writer, "antfly_metadata_read_registrations_total", "counter", "Logical metadata read registrations", reads.registrations);
        try append(writer, "antfly_metadata_read_joins_total", "counter", "Reads joined before quorum submission", reads.joins);
        try append(writer, "antfly_metadata_read_submissions_total", "counter", "Metadata quorum submission attempts including retries", reads.submissions);
        try append(writer, "antfly_metadata_read_retries_total", "counter", "Retransmissions of closed metadata read batches", reads.retries);
        try append(writer, "antfly_metadata_read_runtime_waits_total", "counter", "Contended metadata read runtime turns", reads.runtime_waits);
        try append(writer, "antfly_metadata_read_runtime_wait_ns_total", "counter", "Time waiting for metadata read runtime turns in nanoseconds", reads.runtime_wait_ns);
        try append(writer, "antfly_metadata_read_coalesced_waits_total", "counter", "Waiters that observed another member submit before acquiring the runtime", reads.coalesced_waits);
        try append(writer, "antfly_metadata_read_completed_total", "counter", "Metadata quorum read cohorts crossing their local applied boundary", reads.completed);
        try append(writer, "antfly_metadata_read_submit_to_ready_ns_total", "counter", "Time from first ReadIndex submission through readiness including retries in nanoseconds", reads.submit_to_ready_ns);
        try append(writer, "antfly_metadata_read_observed_total", "counter", "Completed metadata read cohorts seen by at least one caller", reads.observed);
        try append(writer, "antfly_metadata_read_ready_to_observe_ns_total", "counter", "Time from local readiness to first caller observation in nanoseconds", reads.ready_to_observe_ns);
        try append(writer, "antfly_service_split_transitions_queued", "gauge", "Queued split transitions", @intCast(svc_metrics.queued_split_transitions));
        try append(writer, "antfly_service_split_transitions_completed_total", "counter", "Completed split transitions", @intCast(svc_metrics.completed_split_transitions));
        try append(writer, "antfly_service_merge_transitions_queued", "gauge", "Queued merge transitions", @intCast(svc_metrics.queued_merge_transitions));
        try append(writer, "antfly_service_merge_transitions_completed_total", "counter", "Completed merge transitions", @intCast(svc_metrics.completed_merge_transitions));

        try append(writer, "antfly_process_memory_available", "gauge", "Whether process memory metrics are available on this platform", if (memory.process.available) 1 else 0);
        if (memory.process.available) {
            try append(writer, "antfly_process_resident_bytes", "gauge", "Process resident bytes reported by the operating system", memory.process.resident_bytes);
            try append(writer, "antfly_process_anonymous_bytes", "gauge", "Process anonymous resident bytes reported by the operating system", memory.process.anonymous_bytes);
            try append(writer, "antfly_process_private_dirty_bytes", "gauge", "Process private dirty bytes reported by the operating system", memory.process.private_dirty_bytes);
            try append(writer, "antfly_process_footprint_bytes", "gauge", "Process physical footprint bytes reported by the operating system", memory.process.footprint_bytes);
            try append(writer, "antfly_process_peak_footprint_bytes", "gauge", "Peak process physical footprint bytes reported by the operating system", memory.process.peak_footprint_bytes);
            try append(writer, "antfly_process_wired_bytes", "gauge", "Process wired bytes reported by the operating system", memory.process.wired_bytes);
            try append(writer, "antfly_process_pageins_total", "counter", "Process page-ins reported by the operating system", memory.process.pageins);
            try append(writer, "antfly_process_malloc_available", "gauge", "Whether process malloc metrics are available on this platform", if (memory.process.malloc_available) 1 else 0);
            if (memory.process.malloc_available) {
                try append(writer, "antfly_process_malloc_allocated_bytes", "gauge", "Bytes reported in use by the process allocator", memory.process.malloc_allocated_bytes);
                try append(writer, "antfly_process_malloc_zone_bytes", "gauge", "Bytes reserved by the process allocator, including free space", memory.process.malloc_zone_bytes);
            }
        }

        try append(writer, "antfly_metadata_projected_core_snapshot_cached", "gauge", "Whether the metadata projected-core snapshot cache currently has a snapshot", if (memory.projected_core_snapshot.cached) 1 else 0);
        try append(writer, "antfly_metadata_projected_core_snapshot_estimated_bytes", "gauge", "Approximate retained bytes in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.estimated_bytes));
        try append(writer, "antfly_metadata_projected_core_snapshot_tables", "gauge", "Tables retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.tables));
        try append(writer, "antfly_metadata_projected_core_snapshot_ranges", "gauge", "Ranges retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.ranges));
        try append(writer, "antfly_metadata_projected_core_snapshot_stores", "gauge", "Stores retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.stores));
        try append(writer, "antfly_metadata_projected_core_snapshot_store_group_statuses", "gauge", "Store group-status records retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.store_group_statuses));
        try append(writer, "antfly_metadata_projected_core_snapshot_store_runtime_statuses", "gauge", "Store runtime-status records retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.store_runtime_statuses));
        try append(writer, "antfly_metadata_projected_core_snapshot_placement_intents", "gauge", "Placement intents retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.placement_intents));
        try append(writer, "antfly_metadata_projected_core_snapshot_schema_progresses", "gauge", "Schema-progress records retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.schema_progresses));
        try append(writer, "antfly_metadata_projected_core_snapshot_restore_progresses", "gauge", "Restore-progress records retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.restore_progresses));
        try append(writer, "antfly_metadata_projected_core_snapshot_replication_source_statuses", "gauge", "Replication source statuses retained in the metadata projected-core snapshot cache", @intCast(memory.projected_core_snapshot.replication_source_statuses));

        try append(writer, "antfly_metadata_raft_memory_storage_groups", "gauge", "Raft groups counted in metadata raft MemoryStorage diagnostics", @intCast(raft_storage.groups));
        try append(writer, "antfly_metadata_raft_memory_storage_entries", "gauge", "Raft log entries retained by metadata raft MemoryStorage", @intCast(raft_storage.entries));
        try append(writer, "antfly_metadata_raft_memory_storage_entry_capacity", "gauge", "Raft log entry capacity retained by metadata raft MemoryStorage", @intCast(raft_storage.entry_capacity));
        try append(writer, "antfly_metadata_raft_memory_storage_entry_payload_bytes", "gauge", "Raft log entry payload bytes retained by metadata raft MemoryStorage", @intCast(raft_storage.entry_payload_bytes));
        try append(writer, "antfly_metadata_raft_memory_storage_estimated_bytes", "gauge", "Approximate bytes retained by metadata raft MemoryStorage", @intCast(raft_storage.estimated_bytes));
        try append(writer, "antfly_metadata_raft_memory_storage_max_entries_per_group", "gauge", "Maximum raft log entries retained by any metadata raft group MemoryStorage", @intCast(raft_storage.max_entries_per_group));
        try append(writer, "antfly_metadata_raft_memory_storage_min_first_index", "gauge", "Minimum first raft log index retained by metadata raft MemoryStorage", raft_storage.min_first_index);
        try append(writer, "antfly_metadata_raft_memory_storage_max_last_index", "gauge", "Maximum last raft log index retained by metadata raft MemoryStorage", raft_storage.max_last_index);
        try append(writer, "antfly_metadata_raft_memory_storage_max_snapshot_index", "gauge", "Maximum snapshot index retained by metadata raft MemoryStorage", raft_storage.max_snapshot_index);
        try append(writer, "antfly_metadata_raft_memory_storage_compactions_total", "counter", "Total metadata raft MemoryStorage compactions reported by the replica state provider", raft_storage.storage_compactions);

        try append(writer, "antfly_metadata_json_response_calls_total", "counter", "Metadata JSON responses allocated by the metadata HTTP server", memory.json_response.calls);
        try append(writer, "antfly_metadata_json_response_bytes_total", "counter", "Total JSON response body bytes allocated by the metadata HTTP server", memory.json_response.bytes_total);
        try append(writer, "antfly_metadata_json_response_peak_bytes", "gauge", "Largest JSON response body allocated by the metadata HTTP server", memory.json_response.peak_bytes);

        try append(writer, "antfly_metadata_projected_store_lsm_mutable_bytes", "gauge", "Mutable in-memory LSM bytes retained by the metadata projected store", memory.projected_store_lsm.mutable_bytes);
        try append(writer, "antfly_metadata_projected_store_lsm_immutable_bytes", "gauge", "Immutable in-memory LSM bytes retained by the metadata projected store", memory.projected_store_lsm.immutable_bytes);
        try append(writer, "antfly_metadata_projected_store_lsm_run_bytes", "gauge", "Table-run bytes retained by the metadata projected store LSM", memory.projected_store_lsm.total_run_bytes);
        try append(writer, "antfly_metadata_projected_store_lsm_wal_retained_bytes", "gauge", "WAL bytes retained by the metadata projected store LSM", memory.projected_store_lsm.wal_retained_bytes);
        try append(writer, "antfly_metadata_projected_store_lsm_wal_retained_segments", "gauge", "WAL segments retained by the metadata projected store LSM", memory.projected_store_lsm.wal_retained_segments);
        try append(writer, "antfly_metadata_projected_store_lsm_active_readers", "gauge", "Active readers pinning metadata projected store LSM state", memory.projected_store_lsm.active_readers);
        try append(writer, "antfly_metadata_projected_store_lsm_obsolete_paths", "gauge", "Obsolete LSM paths retained by the metadata projected store", memory.projected_store_lsm.obsolete_paths);
        try append(writer, "antfly_metadata_projected_store_lsm_bulk_clone_active_bytes", "gauge", "Bulk-ingest current-scan clone bytes retained by the metadata projected store LSM", memory.projected_store_lsm.bulk_ingest_current_scan_clone_active_bytes);

        try append(writer, "antfly_metadata_hosted_write_cache_present", "gauge", "Whether a hosted metadata write DB cache exists for this replica root", if (memory.hosted_write_cache.present) 1 else 0);
        try append(writer, "antfly_metadata_hosted_write_cache_roots", "gauge", "Hosted metadata write DB cache roots registered in this process", memory.hosted_write_cache.cached_roots);
        try append(writer, "antfly_metadata_hosted_write_cache_entries", "gauge", "Live hosted metadata write DB cache entries", memory.hosted_write_cache.cached_entries);
        try append(writer, "antfly_metadata_hosted_write_cache_retired_entries", "gauge", "Retired hosted metadata write DB cache entries waiting for leases to release", memory.hosted_write_cache.retired_entries);
        try append(writer, "antfly_metadata_hosted_write_cache_table_metadata_entries", "gauge", "Table metadata entries retained by the hosted metadata write DB cache", memory.hosted_write_cache.table_metadata_entries);
        try append(writer, "antfly_metadata_hosted_write_cache_active_leases", "gauge", "Active leases held on live hosted metadata write DB cache entries", memory.hosted_write_cache.active_leases);
        try append(writer, "antfly_metadata_hosted_write_cache_retired_active_leases", "gauge", "Active leases keeping retired hosted metadata write DB cache entries alive", memory.hosted_write_cache.retired_active_leases);
        try append(writer, "antfly_metadata_hosted_write_cache_active_bulk_sessions", "gauge", "Explicit bulk-ingest sessions retained by the hosted metadata write DB cache", memory.hosted_write_cache.active_bulk_sessions);
        try append(writer, "antfly_metadata_hosted_write_cache_bulk_ingest_open_entries", "gauge", "Hosted metadata write DB cache entries with open bulk-ingest sessions", memory.hosted_write_cache.bulk_ingest_open_entries);
        try append(writer, "antfly_metadata_hosted_write_cache_auto_bulk_open_entries", "gauge", "Hosted metadata write DB cache entries with open auto bulk-ingest sessions", memory.hosted_write_cache.auto_bulk_ingest_open_entries);
        try append(writer, "antfly_metadata_hosted_write_cache_auto_bulk_finish_requested_entries", "gauge", "Hosted metadata write DB cache auto bulk-ingest entries that requested finish", memory.hosted_write_cache.auto_bulk_ingest_finish_requested_entries);
        try append(writer, "antfly_metadata_hosted_write_cache_lsm_mutable_bytes", "gauge", "Mutable in-memory LSM bytes retained by hosted metadata write DB cache entries", memory.hosted_write_cache.lsm_mutable_bytes);
        try append(writer, "antfly_metadata_hosted_write_cache_lsm_immutable_bytes", "gauge", "Immutable in-memory LSM bytes retained by hosted metadata write DB cache entries", memory.hosted_write_cache.lsm_immutable_bytes);
        try append(writer, "antfly_metadata_hosted_write_cache_lsm_run_bytes", "gauge", "Table-run bytes retained by hosted metadata write DB cache entries", memory.hosted_write_cache.lsm_total_run_bytes);
        try append(writer, "antfly_metadata_hosted_write_cache_lsm_wal_retained_bytes", "gauge", "WAL bytes retained by hosted metadata write DB cache entries", memory.hosted_write_cache.lsm_wal_retained_bytes);
        try append(writer, "antfly_metadata_hosted_write_cache_lsm_wal_retained_segments", "gauge", "WAL segments retained by hosted metadata write DB cache entries", memory.hosted_write_cache.lsm_wal_retained_segments);
        try append(writer, "antfly_metadata_hosted_write_cache_lsm_active_readers", "gauge", "Active readers pinning hosted metadata write DB cache LSM state", memory.hosted_write_cache.lsm_active_readers);
        try append(writer, "antfly_metadata_hosted_write_cache_lsm_obsolete_paths", "gauge", "Obsolete LSM paths retained by hosted metadata write DB cache entries", memory.hosted_write_cache.lsm_obsolete_paths);
        try append(writer, "antfly_metadata_hosted_write_cache_lsm_bulk_clone_active_bytes", "gauge", "Bulk-ingest current-scan clone bytes retained by hosted metadata write DB cache entries", memory.hosted_write_cache.lsm_bulk_ingest_current_scan_clone_active_bytes);
    }
};

pub const ListenerConfig = struct {
    bind_host: []const u8,
    bind_port: u16,
};

pub const MetadataClusterPeer = struct {
    node_id: u64,
    raft_url: []const u8,
    orchestration_url: ?[]const u8 = null,
};

pub const ServerConfig = struct {
    /// Prefer online copying where the authenticated native protocol bundle
    /// and each new candidate are eligible. False disables new admission while
    /// still recovering already-admitted online transitions.
    online_merge_enabled: bool = true,
    local_node_id: u64 = 1,
    metadata_group_id: u64 = group_ids.main_metadata_group_id,
    metadata_cluster_peers: []const MetadataClusterPeer = &.{},
    replica_root_dir: []const u8,
    replica_catalog_path: []const u8,
    snapshot_root_dir: []const u8,
    observe_local_replica_root: bool = true,
    replica_state_backend: antfly.raft.ReplicaStateBackend = .wal,
    bind_host: []const u8 = "127.0.0.1",
    bind_port: u16 = 0,
    admin_bind_host: []const u8 = "127.0.0.1",
    admin_bind_port: u16 = 0,
    reconciler_config: antfly.metadata.reconciler.Reconciler.Config = .{},
    backend_runtime: ?*backend_runtime_mod.BackendRuntime = null,
    secret_store: ?*antfly.common.secrets.FileStore = null,
    api_server_cfg: antfly.public_api.http_server.ApiHttpServerConfig = .{},
    /// Open a local voter on this server's peer listener. The I/O owner
    /// remains live through shutdown. The peer secret is supplied at startup.
    agent_voter: ?struct { io: std.Io, profile: @import("agent_voter_host.zig").Profile, key: [32]u8 } = null,
    /// Borrowed, already provisioned group for this host's agent namespace.
    agent_job_group: ?@import("agent_placement.zig").Mount = null,
    storage_context: ?*anyopaque = null,
};

test "metadata server online merge default preserves unsupported startup and explicit disable" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/online-install", .{tmp.sub_path});
    defer alloc.free(root);
    const catalog = try std.fmt.allocPrint(alloc, "{s}/catalog", .{root});
    defer alloc.free(catalog);
    const snapshots = try std.fmt.allocPrint(alloc, "{s}/snapshots", .{root});
    defer alloc.free(snapshots);
    var cfg: ServerConfig = .{ .replica_root_dir = root, .replica_catalog_path = catalog, .snapshot_root_dir = snapshots };
    try std.testing.expect(cfg.online_merge_enabled);
    // Missing authentication disables only the online driver, not deployment
    // startup. The ordinary merge path remains available.
    {
        var server = try Server.init(alloc, cfg);
        defer server.deinit();
        try std.testing.expect(server.server.svc.online_merge_runtime == null);
    }
    cfg.online_merge_enabled = false;
    cfg.api_server_cfg.internal_service_secret = "online-config-test-secret";
    {
        var server = try Server.init(alloc, cfg);
        defer server.deinit();
        try std.testing.expectEqual(linked_storage, server.server.svc.online_merge_runtime != null);
        if (server.server.svc.online_merge_runtime) |runtime| try std.testing.expect(runtime.driver.admit == null);
    }
    cfg.online_merge_enabled = true;
    {
        var server = try Server.init(alloc, cfg);
        defer server.deinit();
        try std.testing.expectEqual(linked_storage, server.server.svc.online_merge_runtime != null);
        if (server.server.svc.online_merge_runtime) |runtime| try std.testing.expect(runtime.driver.admit != null);
    }
}

const MetadataRaftStorageDiagnostics = struct {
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

const MetadataRaftStorageDiagnosticsCache = struct {
    groups: std.atomic.Value(usize) = .init(0),
    entries: std.atomic.Value(usize) = .init(0),
    entry_capacity: std.atomic.Value(usize) = .init(0),
    entry_payload_bytes: std.atomic.Value(usize) = .init(0),
    estimated_bytes: std.atomic.Value(usize) = .init(0),
    max_entries_per_group: std.atomic.Value(usize) = .init(0),
    min_first_index: std.atomic.Value(raft_engine.core.types.Index) = .init(0),
    max_last_index: std.atomic.Value(raft_engine.core.types.Index) = .init(0),
    max_snapshot_index: std.atomic.Value(raft_engine.core.types.Index) = .init(0),
    storage_compactions: std.atomic.Value(u64) = .init(0),

    fn store(self: *MetadataRaftStorageDiagnosticsCache, value: MetadataRaftStorageDiagnostics) void {
        self.groups.store(value.groups, .monotonic);
        self.entries.store(value.entries, .monotonic);
        self.entry_capacity.store(value.entry_capacity, .monotonic);
        self.entry_payload_bytes.store(value.entry_payload_bytes, .monotonic);
        self.estimated_bytes.store(value.estimated_bytes, .monotonic);
        self.max_entries_per_group.store(value.max_entries_per_group, .monotonic);
        self.min_first_index.store(value.min_first_index, .monotonic);
        self.max_last_index.store(value.max_last_index, .monotonic);
        self.max_snapshot_index.store(value.max_snapshot_index, .monotonic);
        self.storage_compactions.store(value.storage_compactions, .monotonic);
    }

    fn load(self: *const MetadataRaftStorageDiagnosticsCache) MetadataRaftStorageDiagnostics {
        return .{
            .groups = self.groups.load(.monotonic),
            .entries = self.entries.load(.monotonic),
            .entry_capacity = self.entry_capacity.load(.monotonic),
            .entry_payload_bytes = self.entry_payload_bytes.load(.monotonic),
            .estimated_bytes = self.estimated_bytes.load(.monotonic),
            .max_entries_per_group = self.max_entries_per_group.load(.monotonic),
            .min_first_index = self.min_first_index.load(.monotonic),
            .max_last_index = self.max_last_index.load(.monotonic),
            .max_snapshot_index = self.max_snapshot_index.load(.monotonic),
            .storage_compactions = self.storage_compactions.load(.monotonic),
        };
    }
};

pub const Server = struct {
    alloc: std.mem.Allocator,
    store: *raft_engine.core.MemoryStorage,
    factory: *Factory,
    server: antfly.metadata_server.MetadataServer,
    replica_root_dir: []u8,
    replica_catalog_path: []u8,
    snapshot_root_dir: []u8,
    bind_host: []u8,
    admin_bind_host: []u8,
    kernel_replica_root_reconciler: ?*KernelReplicaRootReconciler = null,
    reallocation_protocol_peers: []antfly.metadata_service.ReallocationProtocolPeer,
    raft_storage_diagnostics: MetadataRaftStorageDiagnosticsCache = .{},

    agent_host: ?*AgentHost,

    pub fn init(alloc: std.mem.Allocator, cfg: ServerConfig) !Server {
        var result: Server = undefined;
        result.alloc = alloc;
        result.raft_storage_diagnostics = .{};
        result.store = try alloc.create(raft_engine.core.MemoryStorage);
        errdefer alloc.destroy(result.store);
        result.store.* = raft_engine.core.MemoryStorage.init(alloc);
        errdefer result.store.deinit();
        result.factory = try alloc.create(Factory);
        errdefer alloc.destroy(result.factory);
        result.factory.* = .{
            .alloc = alloc,
            .store = result.store,
            .metadata_group_id = cfg.metadata_group_id,
            .metadata_peer_node_ids = try allocMetadataPeerNodeIds(alloc, cfg.local_node_id, cfg.metadata_cluster_peers),
        };
        errdefer result.factory.deinit();
        result.replica_root_dir = try alloc.dupe(u8, cfg.replica_root_dir);
        errdefer alloc.free(result.replica_root_dir);
        result.replica_catalog_path = try alloc.dupe(u8, cfg.replica_catalog_path);
        errdefer alloc.free(result.replica_catalog_path);
        result.snapshot_root_dir = try alloc.dupe(u8, cfg.snapshot_root_dir);
        errdefer alloc.free(result.snapshot_root_dir);
        result.bind_host = try alloc.dupe(u8, cfg.bind_host);
        errdefer alloc.free(result.bind_host);
        result.admin_bind_host = try alloc.dupe(u8, cfg.admin_bind_host);
        errdefer alloc.free(result.admin_bind_host);
        result.kernel_replica_root_reconciler = null;
        if (comptime linked_storage) {
            const reconciler = try alloc.create(KernelReplicaRootReconciler);
            reconciler.* = .{
                .alloc = alloc,
                .context = cfg.storage_context,
                .replica_root_dir = result.replica_root_dir,
            };
            result.kernel_replica_root_reconciler = reconciler;
        }
        errdefer if (comptime linked_storage) if (result.kernel_replica_root_reconciler) |reconciler|
            alloc.destroy(reconciler);
        result.reallocation_protocol_peers = try reallocationProtocolPeersFromClusterPeers(alloc, cfg.metadata_cluster_peers);
        errdefer freeReallocationProtocolPeers(alloc, result.reallocation_protocol_peers);
        const service_cfg = antfly.metadata_service.MetadataServiceConfig{
            .observe_local_replica_root = cfg.observe_local_replica_root,
            .local_data_owner = false,
            .backend_runtime = cfg.backend_runtime,
            .secret_store = cfg.secret_store,
            .reallocation_protocol_peers = result.reallocation_protocol_peers,
        };
        result.agent_host = if (cfg.agent_voter) |v| blk: {
            if (cfg.agent_job_group != null or cfg.api_server_cfg.deployment_mode != .distributed) return error.InvalidAgentPlacement;
            const path = try std.fmt.allocPrint(alloc, "{s}.quepaxa-agents", .{result.replica_root_dir});
            defer alloc.free(path);
            if (v.profile.recover_paired_projections_from_backup != null) {
                if (v.profile.mode != .recover or cfg.replica_state_backend != .wal) return error.InvalidAgentBackupRecovery;
                break :blk try AgentHost.openRestoring(alloc, v.io, v.profile, cfg.local_node_id, cfg.metadata_cluster_peers, path, v.key, cfg.storage_context, .{
                    .root = result.replica_root_dir,
                    .group = cfg.metadata_group_id,
                    .node = cfg.local_node_id,
                    .storage_context = cfg.storage_context,
                });
            }
            break :blk try AgentHost.open(alloc, v.io, v.profile, cfg.local_node_id, cfg.metadata_cluster_peers, path, v.key, cfg.storage_context);
        } else null;
        errdefer if (result.agent_host) |v| v.deinit();
        const catalog_wal = try catalog_protection.journal(&result.factory.catalog_owner, cfg.metadata_group_id, cfg.local_node_id, true);
        if (catalog_wal.wal.directory_keyring != null and cfg.replica_state_backend != .wal) return error.InvalidConfiguration;
        result.server = try antfly.metadata_server.MetadataServer.init(alloc, .{
            .online_merge_enabled = cfg.online_merge_enabled,
            .http = .{
                .http = .{
                    .host = .{
                        .local_node_id = cfg.local_node_id,
                        .metadata_group_id = cfg.metadata_group_id,
                        .runtime = metadataRaftRuntimeConfig(),
                        .replica_root_dir = result.replica_root_dir,
                        .replica_catalog_path = result.replica_catalog_path,
                        .replica_state_backend = cfg.replica_state_backend,
                        .trace_logger = if (build_options.with_tla) tracing.stderrRaftTraceLogger() else null,
                    },
                    .listener = antfly.raft.httpListenerConfig(result.bind_host, cfg.bind_port),
                    .max_snapshot_bytes = metadata_raft_max_snapshot_transfer_bytes,
                    .transport = .{
                        .snapshot = .{
                            .root_dir = result.snapshot_root_dir,
                        },
                    },
                },
                .wal_replica_state = catalog_wal,
            },
            .admin_listener = .{
                .bind_host = result.admin_bind_host,
                .bind_port = cfg.admin_bind_port,
                .serve_in_connection_threads = true,
                .max_connection_threads = 32,
            },
            .service = service_cfg,
            .api_server_cfg = cfg.api_server_cfg,
            .reconciler_config = cfg.reconciler_config,
        }, .{
            .agent_job_group = if (result.agent_host) |v| v.voter.metadataHostMount(v.profile.mode) else cfg.agent_job_group,
            .http = .{
                .http = .{
                    .data_apply_storage_context = cfg.storage_context,
                    .http = .{
                        .quepaxa_peer = if (result.agent_host) |v| v.router.executor() else null,
                        .host = .{
                            .descriptor_factory = result.factory.iface(),
                        },
                    },
                },
            },
        });
        errdefer result.server.deinit();
        if (comptime linked_storage) {
            result.server.setLocalReplicaRootReconcileHook(result.kernel_replica_root_reconciler.?.hook());
        }
        return result;
    }

    pub fn deinit(self: *Server) void {
        self.deinitWithDeadline(antfly.common.runtime_lifecycle.ShutdownDeadline.afterMilliseconds(30_000));
    }

    pub fn deinitWithDeadline(
        self: *Server,
        deadline: antfly.common.runtime_lifecycle.ShutdownDeadline,
    ) void {
        self.server.deinitWithDeadline(deadline);
        if (self.agent_host) |v| v.deinit();
        freeReallocationProtocolPeers(self.alloc, self.reallocation_protocol_peers);
        if (comptime linked_storage) if (self.kernel_replica_root_reconciler) |reconciler|
            self.alloc.destroy(reconciler);
        self.alloc.free(self.admin_bind_host);
        self.alloc.free(self.bind_host);
        self.alloc.free(self.snapshot_root_dir);
        self.alloc.free(self.replica_catalog_path);
        self.alloc.free(self.replica_root_dir);
        self.factory.deinit();
        self.store.deinit();
        self.alloc.destroy(self.factory);
        self.alloc.destroy(self.store);
        self.* = undefined;
    }

    pub fn start(self: *Server) !void {
        try self.server.start();
    }

    pub fn writeAgentBackup(self: *Server, dir: std.Io.Dir, name: []const u8, limit: u64, request: @import("antfly_local_sources").api_operation.RequestContext) !@import("agent_backup.zig").Registration {
        const host = self.agent_host orelse return error.MissingAgentPlacement;
        const peer = &host.voter.peer;
        for (0..3) |_| {
            try request.ensureActive();
            const cut = @import("agent_backup.zig").capture(self.server.svc, &host.voter.jobs, request) catch |err| switch (err) {
                error.AgentBackupCatalogChanged => continue,
                else => return err,
            };
            defer cut.deinit();
            const published = try cut.write(self.alloc, peer.io, dir, name, peer.config.key, limit, request);
            const grant = cut.catalog.grant;
            std.log.info("paired agent backup cut index={d} metadata_group={d} metadata_incarnation={s} agent_group={d} agent_incarnation={s}", .{ cut.catalog.index, grant.metadata_group, &grant.metadata_incarnation, grant.agent_group, &grant.agent_incarnation });
            return published;
        }
        return error.AgentBackupCatalogChanged;
    }

    pub fn adminListenerFailure(self: *const Server) ?anyerror {
        return self.server.adminListenerFailure();
    }

    pub fn bootstrapCluster(
        self: *Server,
        metadata_group_id: u64,
        local_node_id: u64,
        cluster_peers: []const MetadataClusterPeer,
    ) !void {
        if (cluster_peers.len == 0) return try self.bootstrapLocal(metadata_group_id, local_node_id);

        const local_index = indexOfClusterPeer(cluster_peers, local_node_id) orelse return error.MissingLocalMetadataPeer;
        var peer_node_ids = try self.alloc.alloc(u64, cluster_peers.len - 1);
        defer self.alloc.free(peer_node_ids);
        var peer_index: usize = 0;
        for (cluster_peers) |peer| {
            if (peer.node_id == local_node_id) continue;
            peer_node_ids[peer_index] = peer.node_id;
            peer_index += 1;
        }

        const local_record: antfly.raft.catalog.ReplicaRecord = .{
            .group_id = metadata_group_id,
            .replica_id = @as(u64, @intCast(local_index + 1)),
            .local_node_id = local_node_id,
            .bootstrap_mode = .empty,
        };
        var route_endpoints = try self.alloc.alloc([1]antfly.raft.PeerEndpoint, cluster_peers.len);
        defer self.alloc.free(route_endpoints);
        for (cluster_peers, 0..) |peer, index| {
            route_endpoints[index][0] = .{
                .protocol = .http,
                .address = peer.raft_url,
                .metadata = "",
            };
        }
        var updates = std.ArrayListUnmanaged(antfly.raft.MetadataUpdate).empty;
        defer updates.deinit(self.alloc);
        try updates.append(self.alloc, .{
            .replica_intent = .{
                .upsert = .{
                    .record = local_record,
                    .peer_node_ids = peer_node_ids,
                },
            },
        });
        for (cluster_peers, 0..) |peer, index| {
            try updates.append(self.alloc, .{
                .peer_route = .{
                    .upsert = .{
                        .group_id = metadata_group_id,
                        .node_id = peer.node_id,
                        .endpoints = route_endpoints[index][0..],
                    },
                },
            });
        }

        try self.server.svc.bootstrapMetadataGroup(local_record, updates.items);
    }

    pub fn bootstrapLocal(self: *Server, metadata_group_id: u64, local_node_id: u64) !void {
        try self.server.svc.ensureInitialMetadataReplica(.{
            .group_id = metadata_group_id,
            .replica_id = 1,
            .local_node_id = local_node_id,
            .bootstrap_mode = .empty,
        });
        try self.server.campaignMetadataGroup();
        try self.server.svc.runBootstrapRound();
        self.refreshMetadataRaftStorageDiagnostics();
        _ = try self.server.svc.ensureMetadataReplica(.{
            .group_id = metadata_group_id,
            .replica_id = 1,
            .local_node_id = local_node_id,
            .bootstrap_mode = .persisted,
        });
    }

    pub fn runRound(self: *Server) !void {
        try self.server.runRound();
        self.refreshMetadataRaftStorageDiagnostics();
    }

    pub fn runRaftRoundOnly(self: *Server) !void {
        try self.server.runRaftRoundOnly();
        self.refreshMetadataRaftStorageDiagnostics();
    }

    pub fn raftProgressSource(self: *Server) antfly.raft.ProgressSource {
        return .{
            .ptr = self,
            .run_once = runRaftProgressOnce,
            .run_progress_once = runRaftReadyProgressOnce,
            .acquire_owner = acquireRaftProgressOwner,
            .release_owner = releaseRaftProgressOwner,
        };
    }

    fn acquireRaftProgressOwner(ptr: *anyopaque, wake: antfly.raft.ProgressWake) !void {
        const self: *Server = @ptrCast(@alignCast(ptr));
        try self.server.svc.registerManagedProgressOwner(wake);
    }

    fn releaseRaftProgressOwner(ptr: *anyopaque) void {
        const self: *Server = @ptrCast(@alignCast(ptr));
        self.server.svc.releaseManagedProgressOwner();
    }

    fn runRaftReadyProgressOnce(ptr: *anyopaque) !void {
        const self: *Server = @ptrCast(@alignCast(ptr));
        try self.server.svc.runManagedRaftProgressOnly();
        self.refreshMetadataRaftStorageDiagnostics();
    }

    fn runRaftProgressOnce(ptr: *anyopaque) !void {
        const self: *Server = @ptrCast(@alignCast(ptr));
        return try self.runRaftRoundOnly();
    }

    pub fn runControlRoundOnly(self: *Server) !void {
        try self.server.runControlRoundOnly();
    }

    pub fn runCdcRound(self: *Server) !void {
        try self.server.runCdcRound();
    }

    pub fn campaignMetadataGroupIfBootstrapLeaderless(self: *Server, metadata_group_id: u64, local_node_id: u64) !bool {
        const raft_status = self.server.svc.raft.host.http_host.host.raftStatus(metadata_group_id);
        if (!metadataRaftStatusShouldBootstrapCampaign(raft_status, local_node_id)) return false;
        try self.server.campaignMetadataGroup();
        return true;
    }

    pub fn status(self: *Server) !antfly.metadata_api.MetadataStatus {
        return try self.server.status();
    }

    pub fn setLocalReplicaRootReconcileHook(self: *Server, hook: ?antfly.metadata_service.LocalReplicaRootReconcileHook) void {
        self.server.setLocalReplicaRootReconcileHook(hook);
    }

    pub fn setLocalReplicaRootReconcilePermitHook(self: *Server, hook: ?antfly.metadata_service.LocalReplicaRootReconcilePermitHook) void {
        self.server.setLocalReplicaRootReconcilePermitHook(hook);
    }

    pub fn setCdcWriteSource(self: *Server, source: antfly.public_api.TableWriteSource) void {
        self.server.setCdcWriteSource(source);
    }

    pub fn metadataHttpService(self: *Server) *antfly.metadata_service.MetadataHttpService {
        return self.server.svc;
    }

    pub fn metadataRaftStorageDiagnostics(self: *Server) MetadataRaftStorageDiagnostics {
        return self.raft_storage_diagnostics.load();
    }

    fn refreshMetadataRaftStorageDiagnostics(self: *Server) void {
        self.raft_storage_diagnostics.store(self.collectMetadataRaftStorageDiagnostics());
    }

    fn collectMetadataRaftStorageDiagnostics(self: *Server) MetadataRaftStorageDiagnostics {
        if (self.server.svc.raft.host.owned_wal_replica_provider) |provider| {
            const stats = provider.diagnostics();
            return .{
                .groups = stats.groups,
                .entries = stats.entries,
                .entry_capacity = stats.entry_capacity,
                .entry_payload_bytes = stats.entry_payload_bytes,
                .estimated_bytes = stats.estimated_bytes,
                .max_entries_per_group = stats.max_entries_per_group,
                .min_first_index = stats.min_first_index,
                .max_last_index = stats.max_last_index,
                .max_snapshot_index = stats.max_snapshot_index,
                .storage_compactions = stats.storage_compactions,
            };
        }
        const storage = self.store.diagnostics();
        return .{
            .groups = if (storage.entries > 0 or storage.snapshot_index > 0) 1 else 0,
            .entries = storage.entries,
            .entry_capacity = storage.entry_capacity,
            .entry_payload_bytes = storage.entry_payload_bytes,
            .estimated_bytes = storage.estimated_bytes,
            .max_entries_per_group = storage.entries,
            .min_first_index = storage.first_index,
            .max_last_index = storage.last_index,
            .max_snapshot_index = storage.snapshot_index,
        };
    }

    pub fn baseUri(self: *Server, alloc: std.mem.Allocator) ![]u8 {
        return try self.server.baseUri(alloc);
    }

    pub fn adminBaseUri(self: *Server, alloc: std.mem.Allocator) ![]u8 {
        return try self.server.adminBaseUri(alloc);
    }
};

fn indexOfClusterPeer(cluster_peers: []const MetadataClusterPeer, node_id: u64) ?usize {
    for (cluster_peers, 0..) |peer, index| {
        if (peer.node_id == node_id) return index;
    }
    return null;
}

fn metadataClusterPreferredCampaigner(cluster_peers: []const MetadataClusterPeer, local_node_id: u64) bool {
    if (cluster_peers.len == 0) return true;
    var min_node_id = cluster_peers[0].node_id;
    for (cluster_peers[1..]) |peer| {
        if (peer.node_id < min_node_id) min_node_id = peer.node_id;
    }
    return local_node_id == min_node_id;
}

fn metadataRaftStatusIsVoter(status: raft_engine.core.Status, local_node_id: u64) bool {
    for (status.conf_state.voters) |node_id| {
        if (node_id == local_node_id) return true;
    }
    return false;
}

fn metadataRaftStatusShouldBootstrapCampaign(status: ?raft_engine.core.Status, local_node_id: u64) bool {
    const raft_status = status orelse return false;
    if (raft_status.soft.leader_id != null) return false;
    // campaign() restarts pre-vote and clears collected votes. Let an
    // in-flight election consume its randomized timeout before retrying.
    switch (raft_status.soft.role) {
        .follower => {},
        .pre_candidate, .candidate => if (raft_status.election_elapsed < raft_status.randomized_election_timeout) return false,
        .leader => return false,
    }
    return metadataRaftStatusIsVoter(raft_status, local_node_id);
}

fn metadataBootstrapCampaignRetryIntervalNs(tick_ms: u64) u64 {
    return @max(
        metadata_bootstrap_campaign_retry_min_interval_ns,
        tick_ms * std.time.ns_per_ms * metadata_raft_election_max_ticks * 2,
    );
}

fn allocMetadataPeerNodeIds(
    alloc: std.mem.Allocator,
    local_node_id: u64,
    cluster_peers: []const MetadataClusterPeer,
) ![]u64 {
    if (cluster_peers.len == 0) return &.{};
    if (indexOfClusterPeer(cluster_peers, local_node_id) == null) return error.MissingLocalMetadataPeer;
    var out = try alloc.alloc(u64, cluster_peers.len);
    errdefer alloc.free(out);
    for (cluster_peers, 0..) |peer, index| out[index] = peer.node_id;
    stable_sort.sort(u64, out, {}, comptime std.sort.asc(u64));
    return out;
}

pub fn run(init: std.process.Init) !void {
    const alloc = init.gpa;

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, alloc);
    defer args.deinit();

    const argv0 = args.next() orelse "antfly_metadata";
    return try runFromIterator(init, argv0, &args);
}

pub fn runFromIterator(
    init: std.process.Init,
    argv0: []const u8,
    args: *std.process.Args.Iterator,
) !void {
    var termination_signals = antfly.common.runtime_lifecycle.ProcessSignalScope.install();
    defer termination_signals.deinit();
    const alloc = init.gpa;
    var cli = try parseCli(alloc, args);
    defer cli.deinit(alloc);
    if (cli.help) {
        printUsage(argv0);
        return;
    }
    if (cli.check_tenant_upgrade) return;
    if (cli.rebuild_profile_path != null and cli.catalog_profile_path == null) return error.InvalidArguments;
    if (cli.agent_profile_path != null and cli.catalog_profile_path != null) return error.InvalidArguments;
    if (cli.write_agent_backup_path != null and cli.agent_profile_path == null) return error.InvalidArguments;
    var supervisor = antfly.common.runtime_lifecycle.RuntimeSupervisor.init(30_000);
    defer supervisor.markStopped();
    // Co-located agent activation and replay run on this pool. They can apply
    // retained commands just like the catalog and need the same stack budget.
    const stack_size = if (cli.agent_profile_path != null)
        @import("antfly_local_sources").common_http_std_http_listener.default_request_stack_size
    else
        setup_io_thread_stack_size;
    var setup_io = std.Io.Threaded.init(alloc, .{ .stack_size = stack_size });
    defer setup_io.deinit();
    const runtime_cadence = antfly.raft.RuntimeCadence.fromMillis(
        cli.raft_tick_ms,
        cli.control_tick_ms,
    ) catch return error.InvalidArguments;

    var secret_store: antfly.common.secrets.FileStore = undefined;
    var secret_store_initialized = false;
    defer if (secret_store_initialized) secret_store.deinit();

    if (try antfly.common.secrets.initFromConfigPathWithIo(alloc, setup_io.io(), cli.config_path, cli.secret_store_paths.items)) |configured_store| {
        secret_store = configured_store;
        secret_store_initialized = true;
    }

    if (cli.agent_recovery) |action| {
        if (cli.agent_profile_path != null or cli.catalog_profile_path != null) return error.InvalidArguments;
        return runAgentRecovery(alloc, setup_io.io(), if (secret_store_initialized) &secret_store else null, action, cli.agent_recovery_signature);
    }
    if (cli.agent_recovery_signature != null) return error.InvalidArguments;

    var loaded_config: ?antfly.common.config.Config = if (cli.config_path) |config_path|
        try antfly.common.config.loadFromPathWithSecretsWithIo(
            alloc,
            setup_io.io(),
            config_path,
            if (secret_store_initialized) &secret_store else null,
        )
    else
        null;
    defer if (loaded_config) |*cfg| cfg.deinit();
    const managed_grant_secret = if (loaded_config) |*cfg| try cfg.storage.loadManagedGrantSecret(alloc, setup_io.io()) else null;
    defer if (managed_grant_secret) |bytes| {
        std.crypto.secureZero(u8, bytes);
        alloc.free(bytes);
    };
    antfly.common.config.Config.validateServerTlsConfig(if (loaded_config) |*cfg| cfg.server_tls_configured else false) catch |err| {
        std.log.err("metadata startup rejected configured tls: built-in server TLS is unsupported; terminate TLS at a trusted reverse proxy", .{});
        return err;
    };

    var remote_content_runtime: antfly.common.remote_content_runtime.Runtime = undefined;
    var remote_content_runtime_initialized = false;
    defer if (remote_content_runtime_initialized) remote_content_runtime.deinit();
    var remote_content_facade = antfly.common.config.Config.RemoteContentConfig{};
    const remote_content = if (cli.config_path) |config_path| blk: {
        remote_content_runtime = try antfly.common.remote_content_runtime.Runtime.initWithIo(
            alloc,
            setup_io.io(),
            config_path,
            if (secret_store_initialized) &secret_store else null,
            null,
        );
        remote_content_runtime_initialized = true;
        remote_content_runtime.attach(&remote_content_facade);
        break :blk &remote_content_facade;
    } else if (loaded_config) |*cfg|
        if (cfg.remote_content) |*configured| configured else null
    else
        null;

    const data_dir = try resolveLocalBaseDir(alloc, cli, if (loaded_config) |*cfg| cfg else null);
    defer alloc.free(data_dir);
    try antfly.common.data_format.ensureCompatible(alloc, setup_io.io(), data_dir);

    const resolved = try resolvePaths(alloc, cli, if (loaded_config) |*cfg| cfg else null);
    defer resolved.deinit(alloc);
    const metadata_root_lock = try catalog_runtime.lockMetadataRoot(alloc, setup_io.io(), resolved.replica_root_dir, if (cli.catalog_profile_path == null) .raft else .quepaxa);
    defer metadata_root_lock.close(setup_io.io());
    const auth_enabled = resolveAuthEnabled(cli, if (loaded_config) |*cfg| cfg else null);
    const trusted_principal_secret = try resolveTrustedPrincipalSecret(
        alloc,
        if (secret_store_initialized) &secret_store else null,
    );
    defer if (trusted_principal_secret) |value| alloc.free(value);
    const setting_authority_secret = try resolveMetadataRuntimeSecretValue(alloc, if (secret_store_initialized) &secret_store else null, setting_authority_secret_key);
    defer if (setting_authority_secret) |value| alloc.free(value);
    const setting_authority_issuer = try resolveMetadataRuntimeSecretValue(alloc, if (secret_store_initialized) &secret_store else null, setting_authority_issuer_key);
    defer if (setting_authority_issuer) |value| alloc.free(value);
    const internal_service_secret = try resolveMetadataRuntimeSecretValue(
        alloc,
        if (secret_store_initialized) &secret_store else null,
        internal_service_secret_key,
    );
    defer if (internal_service_secret) |value| alloc.free(value);
    const internal_service_verification_secret = try resolveMetadataRuntimeSecretValue(
        alloc,
        if (secret_store_initialized) &secret_store else null,
        internal_service_verification_secret_key,
    );
    defer if (internal_service_verification_secret) |value| alloc.free(value);
    const internal_service_issuer = try resolveMetadataRuntimeSecretValue(
        alloc,
        if (secret_store_initialized) &secret_store else null,
        internal_service_issuer_key,
    );
    defer if (internal_service_issuer) |value| alloc.free(value);
    const internal_service_rollout_mode_raw = try resolveMetadataRuntimeSecretValue(
        alloc,
        if (secret_store_initialized) &secret_store else null,
        internal_service_rollout_mode_key,
    );
    defer if (internal_service_rollout_mode_raw) |value| alloc.free(value);
    const internal_service_rollout_mode = internal_service_auth.parseRolloutMode(
        internal_service_rollout_mode_raw,
    ) catch |err| {
        std.log.err("invalid {s}; expected enforce or migration", .{internal_service_rollout_mode_key});
        return err;
    };
    internal_service_auth.validateRuntimeConfig(
        internal_service_secret,
        internal_service_verification_secret,
        internal_service_issuer,
    ) catch |err| {
        std.log.err(
            "metadata startup requires a dedicated internal service credential: configure {s} with at least {d} bytes and a printable {s}; err={s}",
            .{ internal_service_secret_key, internal_service_auth.minimum_secret_bytes, internal_service_issuer_key, @errorName(err) },
        );
        return err;
    };
    internal_service_auth.validateCredentialIsolation(
        internal_service_secret,
        trusted_principal_secret,
    ) catch |err| {
        std.log.err(
            "metadata startup rejected reused signing material: {s} must differ from {s}",
            .{ internal_service_secret_key, trusted_principal_secret_key },
        );
        return err;
    };
    try internal_service_auth.validateCredentialIsolation(internal_service_secret, setting_authority_secret);
    try internal_service_auth.validateCredentialIsolation(internal_service_verification_secret, setting_authority_secret);
    internal_service_auth.validateCredentialIsolation(
        internal_service_verification_secret,
        trusted_principal_secret,
    ) catch |err| {
        std.log.err("metadata startup rejected reused verification signing material; err={s}", .{@errorName(err)});
        return err;
    };
    if (internal_service_rollout_mode == .migration) {
        if (cli.catalog_profile_path != null) {
            std.log.err("the QuePaxa metadata catalog requires {s}=enforce", .{internal_service_rollout_mode_key});
            return error.InvalidConfiguration;
        }
        std.log.warn(
            "SECURITY: internal RPC legacy migration mode is active; unsigned old-peer requests are temporarily accepted. Upgrade every peer, verify X-Antfly-Internal-Auth=legacy-migration disappears, then set {s}=enforce",
            .{internal_service_rollout_mode_key},
        );
    }
    const effective_auth_enabled = auth_enabled or trusted_principal_secret != null;

    var agent_profile: ?std.json.Parsed(agent_voter.Profile) = null;
    defer if (agent_profile) |profile| profile.deinit();
    const agent_cfg: @FieldType(ServerConfig, "agent_voter") = if (cli.agent_profile_path) |path| blk: {
        const raw = try std.Io.Dir.cwd().readFileAlloc(setup_io.io(), path, alloc, .limited(16 * 1024));
        defer alloc.free(raw);
        agent_profile = try record_reader.parseFromSlice(agent_voter.Profile, alloc, raw, .{ .allocate = .alloc_always });
        const key = try loadQuePaxaPeerKey(alloc, if (secret_store_initialized) &secret_store else null);
        break :blk .{ .io = setup_io.io(), .profile = agent_profile.?.value, .key = key };
    } else null;
    // A new external namespace needs to publish its sealed source root
    // before a catalog or snapshot directory creates that root implicitly.
    if (agent_cfg == null and cli.catalog_profile_path == null) {
        try ensureDirPath(setup_io.io(), resolved.replica_root_dir);
        try ensureParent(setup_io.io(), resolved.replica_catalog_path);
        try ensureDirPath(setup_io.io(), resolved.snapshot_root_dir);
    }
    try fs_paths.createDirPathPortable(setup_io.io(), resolved.auth_store_root_dir);

    var active_audio_runtime = try antfly.common.audio_runtime.ActiveRuntime.initWithOptions(
        alloc,
        setup_io.io(),
        if (loaded_config) |*cfg| cfg else null,
        .{ .secret_store = if (secret_store_initialized) &secret_store else null },
    );
    defer active_audio_runtime.deinit();

    var storage_kernel_context: ?StorageKernelContext = null;
    defer if (storage_kernel_context) |*context| context.deinit();
    if (comptime linked_storage) {
        var context = kernel_owner_client.Context{};
        try context.ensureWith(.{
            .auth_storage_path = .fromSlice(if (auth_enabled) resolved.auth_store_root_dir else ""),
        });
        storage_kernel_context = context;
        try storage_kernel_context.?.configureRemoteContent(remote_content);
        try storage_kernel_context.?.configureSecrets(if (secret_store_initialized) &secret_store else null);
        if (loaded_config) |*cfg| {
            try storage_kernel_context.?.configureInferenceDefaults(cfg.inference.api_url, cfg.inference.api_key);
            try storage_kernel_context.?.configureInferenceConnections(&cfg.connections);
        }
    }

    const AuthProtection = @import("../storage/auth_directory.zig").Protection;
    var auth_protection: AuthProtection = .{};
    defer auth_protection.deinit();
    var auth_backend: ?LegacyAuthBackend = null;
    defer if (comptime !linked_storage) if (auth_backend) |*backend| backend.close();
    var auth_runtime: ?antfly.storage_backend_erased.NamespaceStore = null;
    defer if (auth_runtime) |*runtime| runtime.deinit();
    var kernel_auth_users_store: ?antfly.storage_backend_erased.Store = null;
    defer if (kernel_auth_users_store) |*store| store.deinit();
    var kernel_auth_casbin_store: ?antfly.storage_backend_erased.Store = null;
    defer if (kernel_auth_casbin_store) |*store| store.deinit();
    var kernel_auth_users_runtime: ?antfly.storage_backend_erased.NamespaceStore = null;
    defer if (kernel_auth_users_runtime) |*runtime| runtime.deinit();
    var kernel_auth_casbin_runtime: ?antfly.storage_backend_erased.NamespaceStore = null;
    defer if (kernel_auth_casbin_runtime) |*runtime| runtime.deinit();
    var auth_user_store: ?antfly.usermgr.StorageUserStore = null;
    var auth_casbin_store: ?antfly.usermgr.StorageCasbinAdapter = null;
    var user_manager: ?antfly.usermgr.UserManager = null;
    defer if (user_manager) |*manager| manager.deinit();
    if (auth_enabled) {
        if (comptime linked_storage) {
            kernel_auth_users_store = try storage_kernel_context.?.systemStore(alloc, "system/auth-users");
            kernel_auth_casbin_store = try storage_kernel_context.?.systemStore(alloc, "system/auth-casbin");
            kernel_auth_users_runtime = try kernel_owner_client.singleNamespaceStore(alloc, &kernel_auth_users_store.?, "usermgr_users");
            kernel_auth_casbin_runtime = try kernel_owner_client.singleNamespaceStore(alloc, &kernel_auth_casbin_store.?, "usermgr_casbin");
            auth_user_store = antfly.usermgr.StorageUserStore.initWithPolicyStore(alloc, kernel_auth_users_runtime.?, kernel_auth_casbin_runtime.?);
            auth_casbin_store = antfly.usermgr.StorageCasbinAdapter.init(alloc, kernel_auth_casbin_runtime.?);
        } else {
            auth_protection = try AuthProtection.init(alloc, setup_io.io(), resolved.auth_store_root_dir, null);
            auth_backend = try antfly.lsm_backend.BackendHandle.open(alloc, resolved.auth_store_root_dir, .{ .directory_key = auth_protection.key() });
            auth_runtime = try auth_backend.?.backend.runtimeNamespaceStore(alloc);
            auth_user_store = antfly.usermgr.StorageUserStore.init(alloc, auth_runtime.?);
            auth_casbin_store = antfly.usermgr.StorageCasbinAdapter.init(alloc, auth_runtime.?);
        }
        user_manager = try antfly.usermgr.UserManager.initWithIo(
            alloc,
            setup_io.io(),
            auth_user_store.?.iface(),
            try antfly.usermgr.initDefaultEnforcer(alloc, auth_casbin_store.?.iface()),
        );
        auth_user_store.?.ensureClusterAdmin(&user_manager.?, init.environ_map.get("ANTFLY_BOOTSTRAP_ADMIN_PASSWORD"), init.environ_map.get("ANTFLY_BOOTSTRAP_ADMIN_INSTANCE")) catch |err| {
            if (err == error.InvalidUserIdentity or err == error.BootstrapAdminInstanceMismatch or err == error.BootstrapAdminAlreadyProvisioned) {
                std.log.err("bootstrap admin instance must be a nonzero 32-digit hex ID for a fresh auth store or match its existing admin", .{});
                return err;
            }
            std.log.err("auth bootstrap failed: set ANTFLY_BOOTSTRAP_ADMIN_PASSWORD to a unique password of 12 to 72 bytes for a new admin or to replace legacy admin:admin credentials", .{});
            return err;
        };
    }

    const trusted_principal_issuer = try resolveTrustedPrincipalIssuer(
        alloc,
        if (secret_store_initialized) &secret_store else null,
    );
    defer if (trusted_principal_issuer) |value| alloc.free(value);
    if (loaded_config) |cfg| {
        if (cfg.tenant_isolation != null and (!auth_enabled or trusted_principal_secret == null or trusted_principal_secret.?.len < 32 or
            trusted_principal_issuer == null or trusted_principal_issuer.?.len == 0 or internal_service_rollout_mode == .migration)) return error.InvalidConfig;
    }
    var sql_preparation_authority = try antfly.common.sql_preparation_authority_config.loadRuntime(alloc, setup_io.io(), if (secret_store_initialized) &secret_store else null, false);
    defer if (sql_preparation_authority) |*authority| authority.deinit(alloc);

    const local_node_id = cli.local_node_id orelse 1;
    const metadata_group_id = group_ids.main_metadata_group_id;
    const cluster_peers = try resolveMetadataClusterPeers(alloc, cli.cluster_json, if (loaded_config) |*cfg| cfg else null);
    defer freeMetadataClusterPeers(alloc, cluster_peers);
    const listener = resolveRaftListener(cli, if (loaded_config) |*cfg| cfg else null);
    const admin_listener = resolveAdminListener(cli, if (loaded_config) |*cfg| cfg else null, local_node_id, listener.bind_host);
    // Internal-service credentials protect RPC routes, not the public API
    // exposed by the same admin listener.
    antfly.common.listener_security.warnIfUnauthenticated("metadata admin", admin_listener.bind_host, admin_listener.bind_port, effective_auth_enabled);

    var native_keys: @import("antfly_local_sources").common_secret_keyring.Keyring = undefined;
    var native_secrets: ?@import("secret_store.zig").Store = null;
    defer if (native_secrets) |*store| store.deinit();
    if (secret_store_initialized) {
        if (secret_store.native_config) |native| {
            if (native.value.backend != .distributed or native.value.reader != null) return error.InvalidConfig;
            native_keys = .{ .alloc = alloc, .io = setup_io.io(), .path = native.value.keyring_path.? };
            try native_keys.validate();
        }
    }

    var sql_configuration = std.heap.ArenaAllocator.init(alloc);
    defer sql_configuration.deinit();
    const sql_config = try @import("../serverless/sql/deployment.zig").Config.fromEnv(sql_configuration.allocator(), init.environ_map, if (secret_store_initialized) &secret_store else null);
    for ([_]?[]const u8{ cli.native_backup_keyring_file, cli.native_restore_keyring_file }) |keyring_path| {
        if (keyring_path) |path| {
            var keyring: @import("antfly_local_sources").common_secret_keyring.Keyring = .{ .alloc = alloc, .io = setup_io.io(), .path = path };
            try keyring.validate();
        }
    }
    const backup_signing = @import("../storage/native_backup_signers.zig");
    var native_backup_signers = try backup_signing.Configuration.loadFromEnvironment(alloc, setup_io.io(), init.environ_map);
    defer if (native_backup_signers) |*signers| signers.deinit();
    var native_restore_verifier = try @import("../storage/backup_manifest_attestation.zig").RecoveryPolicy.fromEnvironment(alloc, setup_io.io(), init.environ_map);
    defer if (native_restore_verifier) |*verifier| verifier.deinit();
    // Both metadata consensus backends own replicated transaction sessions.
    // Without a TTL the issuer only sweeps tagged SQL terminal decisions.
    const sessions = if (loaded_config) |*cfg| cfg.transaction_sessions else antfly.common.config.Config.TransactionSessionConfig{};
    const oauth = @import("../api/oauth.zig");
    var oauth_arena = std.heap.ArenaAllocator.init(alloc);
    defer oauth_arena.deinit();
    const oauth_alloc = oauth_arena.allocator();
    const oauth_verifier: ?oauth.Verifier = if (try resolveMetadataRuntimeSecretValue(oauth_alloc, if (secret_store_initialized) &secret_store else null, "antfly.oauth.config")) |raw| blk: {
        if (!auth_enabled) return error.InvalidConfig;
        if (loaded_config) |*cfg| if (cfg.tenant_isolation != null) return error.InvalidConfig;
        break :blk try oauth.Verifier.parse(oauth_alloc, setup_io.io(), raw, antfly.public_api.http_server.fetchOAuthKeys);
    } else null;
    const identity_config = if (try resolveMetadataRuntimeSecretValue(oauth_alloc, if (secret_store_initialized) &secret_store else null, "antfly.identity.config")) |raw| blk: {
        if (!auth_enabled) return error.InvalidConfig;
        if (loaded_config) |*cfg| if (cfg.tenant_isolation != null) return error.InvalidConfig;
        break :blk try @import("../api/identity_store.zig").Config.parse(oauth_alloc, raw);
    } else null;
    if (oauth_verifier) |verifier| try @import("../api/identity_store.zig").validate(verifier, identity_config);
    const api_cfg: antfly.public_api.http_server.ApiHttpServerConfig = .{
        .oauth_verifier = oauth_verifier,
        .identity_config = identity_config,
        .session_ttl_ns = sessions.ttl_seconds * std.time.ns_per_s,
        .session_cleanup_interval_ns = sessions.cleanup_interval_seconds * std.time.ns_per_s,
        .session_max_count = sessions.max_count,
        .session_max_record_bytes = sessions.max_record_bytes,
        .session_savepoint_limit = sessions.max_savepoints,
        .sql_deployment = sql_config,
        .backup_staging_root = resolved.snapshot_root_dir,
        .native_backup_catalog_keyring_file = cli.native_backup_keyring_file,
        .native_backup_manifest_signer_endpoints = if (native_backup_signers) |*signers| signers else null,
        .required_native_backup_publication_policy = try backup_signing.requiredPolicyFromEnvironment(alloc, setup_io.io(), init.environ_map),
        .native_restore_keyring_file = cli.native_restore_keyring_file,
        .native_restore_manifest_verifier = if (native_restore_verifier) |*verifier| verifier.verification() else null,
        .sql_spill_root = try antfly.public_api.http_server.ApiHttpServerConfig.sqlSpillRootFromEnv(init.environ_map),
        .auth_enabled = effective_auth_enabled,
        .experimental = cli.experimental,
        .sql_preparation_secret = if (sql_preparation_authority) |authority| authority.secret else null,
        .sql_preparation_issuer = if (sql_preparation_authority) |authority| authority.issuer else null,
        .managed_grant_secret = managed_grant_secret,
        .trusted_principal_secret = trusted_principal_secret,
        .trusted_principal_issuer = trusted_principal_issuer,
        .setting_authority_secret = setting_authority_secret,
        .setting_authority_issuer = setting_authority_issuer,
        .internal_service_secret = internal_service_secret,
        .internal_service_verification_secret = internal_service_verification_secret,
        .internal_service_issuer = internal_service_issuer,
        .internal_service_auth_capability = internal_service_auth.capability(
            internal_service_rollout_mode,
            internal_service_verification_secret != null,
        ),
        .internal_service_accept_legacy_unauthenticated = internal_service_rollout_mode == .migration,
        .user_manager = if (user_manager) |*manager| manager else null,
        .secret_store = if (secret_store_initialized) &secret_store else null,
        .remote_content = remote_content,
        .inference_api_key = if (loaded_config) |*cfg| if (cfg.inference.api_key) |value| value else null else null,
        .extension_package_store_dir = resolved.extension_package_store_dir,
        .mcp_max_tool_result_bytes = if (loaded_config) |*cfg| cfg.mcp.max_tool_result_bytes else antfly.common.config.default_mcp_max_tool_result_bytes,
        .pgwire = if (loaded_config) |*cfg| cfg.pgwire else null,
        .query_max_concurrent_requests = if (loaded_config) |*cfg| cfg.resources.query.admission.max_concurrent_requests else antfly.common.config.default_query_max_concurrent_requests,
        .graph_execution_limits = if (loaded_config) |*cfg| cfg.resources.query.request_limits.graph else .{},
        .write_max_concurrent_requests = if (loaded_config) |*cfg| cfg.resources.write.admission.max_concurrent_requests else antfly.common.config.default_write_max_concurrent_requests,
        .inference_max_concurrent_requests = if (loaded_config) |*cfg| cfg.resources.inference.admission.max_concurrent_requests else antfly.common.config.default_inference_max_concurrent_requests,
        .backup_operation_timeout_ms = if (loaded_config) |*cfg| cfg.backup.operation_timeout_ms else antfly.common.config.default_backup_operation_timeout_ms,
        .node_config = if (loaded_config) |*cfg| cfg else null,
    };
    if (cli.catalog_profile_path) |path| {
        const raw = try std.Io.Dir.cwd().readFileAlloc(setup_io.io(), path, alloc, .limited(16 * 1024));
        defer alloc.free(raw);
        const profile = try record_reader.parseFromSlice(catalog_voter.Profile, alloc, raw, .{});
        defer profile.deinit();
        if (profile.value.group != group_ids.main_metadata_group_id or
            (profile.value.five_voter_shards and
                (!profile.value.initial_placement or profile.value.initial_placement_backend != .quepaxa)))
            return error.InvalidConfiguration;
        const key = try loadQuePaxaPeerKey(alloc, if (secret_store_initialized) &secret_store else null);
        const cfg = if (loaded_config) |*loaded| loaded else null;
        const node = cli.local_node_id orelse 1;
        const peers = try resolveMetadataClusterPeers(alloc, cli.cluster_json, cfg);
        defer freeMetadataClusterPeers(alloc, peers);
        const peer = resolveRaftListener(cli, cfg);
        const admin = resolveAdminListener(cli, cfg, node, peer.bind_host);
        // Catalog requests and reconciliation both apply retained commands
        // inline. Index publication can verify an installation witness while
        // the worker still holds the coordinator and proposal frames.
        var catalog_io = std.Io.Threaded.init(alloc, .{
            .stack_size = catalog_io_thread_stack_size,
        });
        defer catalog_io.deinit();
        const recovery = @import("quepaxa_rebuild.zig");
        if (cli.rebuild_profile_path) |plan| return recovery.rebuild(alloc, catalog_io.io(), plan, profile.value, node, peers, resolved.replica_root_dir, &metadata_root_lock, key, storageKernelContextHandle(storage_kernel_context));
        const scoped = try recovery.peerKey(alloc, catalog_io.io(), resolved.replica_root_dir, profile.value, key);
        const catalog_options: CatalogOptions = .{
            .profile = profile.value,
            .secret_keys = if (secret_store_initialized and secret_store.native_config != null) native_keys.provider() else null,
            .node = node,
            .peers = peers,
            .root = resolved.replica_root_dir,
            .key = scoped,
            .tenant_profile = if (cfg) |loaded| loaded.tenant_isolation else null,
            .storage_context = storageKernelContextHandle(storage_kernel_context),
            .peer = peer,
            .admin = admin,
            .api = api_cfg,
            .credentials = .{
                .primary = .{ .secret = internal_service_secret.?, .issuer = internal_service_issuer.? },
                .verification_secret = internal_service_verification_secret,
                .setting_authority_secret = setting_authority_secret,
                .setting_authority_issuer = setting_authority_issuer,
            },
            .allow_online_merge = cli.online_merge_enabled and profile.value.initial_placement_backend == .quepaxa,
            .allocation = shardAllocationReconcilerConfig(cfg),
        };
        return switch (peers.len) {
            3 => mountCatalog(3, alloc, catalog_io.io(), &supervisor, &termination_signals, catalog_options),
            5 => mountCatalog(5, alloc, catalog_io.io(), &supervisor, &termination_signals, catalog_options),
            else => error.InvalidConfiguration,
        };
    }

    var server = try Server.init(alloc, .{
        .online_merge_enabled = cli.online_merge_enabled,
        .local_node_id = local_node_id,
        .metadata_group_id = metadata_group_id,
        .metadata_cluster_peers = cluster_peers,
        .agent_voter = agent_cfg,
        .replica_root_dir = resolved.replica_root_dir,
        .replica_catalog_path = resolved.replica_catalog_path,
        .snapshot_root_dir = resolved.snapshot_root_dir,
        .bind_host = listener.bind_host,
        .bind_port = listener.bind_port,
        .admin_bind_host = admin_listener.bind_host,
        .admin_bind_port = admin_listener.bind_port,
        .reconciler_config = shardAllocationReconcilerConfig(if (loaded_config) |*cfg| cfg else null),
        .secret_store = if (secret_store_initialized) &secret_store else null,
        .api_server_cfg = api_cfg,
        .storage_context = storageKernelContextHandle(storage_kernel_context),
    });
    defer server.deinitWithDeadline(supervisor.deadline());
    if (secret_store_initialized) {
        if (secret_store.native_config) |native| {
            native_secrets = try @import("secret_store.zig").Store.init(alloc, setup_io.io(), native.value.scope, native_keys.provider(), .{ .service = server.server.svc, .forwarding = .{ .io = setup_io.io(), .keys = native_keys.provider(), .scope = native.value.scope } });
            if (server.server.owned_admin_http_server) |admin| admin.secret_publication = &native_secrets.?.backend;
            const handle = native_secrets.?.nativeStore();
            secret_store.attachNative(handle.source, handle.writer);
        }
    }
    try server.start();
    try server.bootstrapCluster(metadata_group_id, local_node_id, cluster_peers);
    const base_uri = try server.baseUri(alloc);
    defer alloc.free(base_uri);
    std.debug.print("metadata raft api listening on {s}\n", .{base_uri});

    const admin_uri = try server.adminBaseUri(alloc);
    defer alloc.free(admin_uri);
    std.debug.print("metadata admin api listening on {s}\n", .{admin_uri});

    var raft_progress_lease = try (try server.server.svc.ensureBackendRuntime()).acquireWorkers(.{});
    defer raft_progress_lease.release();
    var raft_progress = antfly.raft.ManagedProgressDriver.init(
        setup_io.io(),
        server.raftProgressSource(),
        runtime_cadence.raft_tick_ns,
    );
    raft_progress.scheduling_io = raft_progress_lease.io();
    defer raft_progress.deinit();
    try raft_progress.start();

    var activation: AgentActivation = .{ .server = &server, .backup_path = cli.write_agent_backup_path };
    var activation_tasks: std.Io.Group = .init;
    defer {
        // WAL replay polls a nonblocking token between records. Task
        // cancellation alone only reaches the next cancellable I/O call.
        activation.stopping.store(true, .release);
        activation_tasks.cancel(setup_io.io());
        if (activation.publication) |*registration| registration.deinit();
    }
    if (server.agent_host) |v| try activation_tasks.concurrent(setup_io.io(), AgentActivation.run, .{ &activation, v });

    var metadata_health = HealthSource{
        .server = &server,
        .raft_progress = &raft_progress,
        .supervisor = &supervisor,
    };
    const health_enabled = cli.health_enabled orelse if (loaded_config) |*cfg| cfg.health_enabled else true;
    const health_port = if (health_enabled)
        cli.health_port orelse if (loaded_config) |*cfg| cfg.health_port else antfly.common.config.default_health_port
    else
        null;
    const metadata_backend_runtime = try server.server.svc.ensureBackendRuntime();
    var control_lane_lease = try metadata_backend_runtime.acquireControlLane();
    defer control_lane_lease.release();
    const health_server = try antfly.common.health_server.HealthServer.startIfConfiguredOnHostWithRuntime(
        alloc,
        control_lane_lease.io(),
        "metadata",
        null,
        health_port,
        metadata_health.readiness(),
        metadata_health.metricsWriter(),
        server.server.httpRuntime(),
    );
    defer if (health_server) |hs| hs.deinitWithDeadline(supervisor.deadline());

    const preferred_bootstrap_campaigner = metadataClusterPreferredCampaigner(cluster_peers, local_node_id);
    const bootstrap_campaign_retry_interval_ns = metadataBootstrapCampaignRetryIntervalNs(cli.raft_tick_ms);
    var last_bootstrap_campaign_retry_ns = platform_time.monotonicNs();
    var package_store_term: ?u64 = null;
    var package_store_retry_at_ns: u64 = 0;
    try supervisor.publishReady();
    while (!supervisor.shouldStop(termination_signals.cancellationRequested())) {
        const agent_failure = activation.failure.load(.acquire);
        if (agent_failure != 0) return supervisor.fail("metadata", "agent-voter", @errorFromInt(agent_failure));
        if (server.adminListenerFailure()) |err| return supervisor.fail("metadata", "admin-http", err);
        if (health_server) |hs| if (hs.runtimeFailure()) |err| return supervisor.fail("health", "http", err);
        raft_progress.checkFailure() catch |err| return supervisor.fail("metadata", "raft-progress", err);
        if (preferred_bootstrap_campaigner) {
            const now_ns = platform_time.monotonicNs();
            if (last_bootstrap_campaign_retry_ns == 0 or
                now_ns -| last_bootstrap_campaign_retry_ns >= bootstrap_campaign_retry_interval_ns)
            {
                if (server.campaignMetadataGroupIfBootstrapLeaderless(metadata_group_id, local_node_id) catch |err| return supervisor.fail("metadata", "bootstrap-campaign", err)) {
                    std.log.warn("metadata bootstrap campaign retry node_id={}", .{local_node_id});
                    last_bootstrap_campaign_retry_ns = now_ns;
                }
            }
        }
        const now_ns = platform_time.monotonicNs();
        if (now_ns >= package_store_retry_at_ns) {
            if (server.server.svc.localMetadataLeadershipTerm()) |term| {
                if (package_store_term != term) {
                    // Package publication requires a live majority and a running
                    // progress driver, including on first bootstrap.
                    if (server.server.svc.syncExtensionPackageStore(setup_io.io(), resolved.extension_package_store_dir)) |count| {
                        package_store_term = term;
                        if (count != 0) std.log.info("metadata synced extension package store path={s} packages={d}", .{ resolved.extension_package_store_dir, count });
                    } else |err| {
                        if (!isExpectedControlRoundError(err)) return supervisor.fail("metadata", "extension-package-store", err);
                        package_store_retry_at_ns = now_ns +| std.time.ns_per_s;
                        std.log.warn("metadata extension package store deferred err={s}", .{@errorName(err)});
                    }
                }
            }
        }
        const run_round_start_ns = platform_time.monotonicNs();
        server.runControlRoundOnly() catch |err| {
            // Leadership can change after a control round observes the local
            // reconcile lease but before one of its proposals is admitted.
            // Retry authority churn on the next tick instead of terminating a
            // healthy follower; storage and process failures remain fatal.
            if (!isExpectedControlRoundError(err))
                return supervisor.fail("metadata", "control-round", err);
        };
        const run_round_elapsed_ns = platform_time.monotonicNs() -| run_round_start_ns;
        if (run_round_elapsed_ns > antfly.metadata_service.metadata_run_round_slow_threshold_ns) {
            std.log.warn("metadata runRound slow elapsed_ms={d}", .{@divTrunc(run_round_elapsed_ns, std.time.ns_per_ms)});
        }
        const cdc_round_start_ns = platform_time.monotonicNs();
        server.runCdcRound() catch |err| {
            // Backfill also acquires the decoder-fenced reconcile lease.
            // Its next round reobserves the durable state after a deferral.
            if (!isExpectedControlRoundError(err))
                return supervisor.fail("metadata", "cdc-round", err);
        };
        const cdc_round_elapsed_ns = platform_time.monotonicNs() -| cdc_round_start_ns;
        if (cdc_round_elapsed_ns > std.time.ns_per_s) {
            std.log.warn("metadata runCdcRound slow elapsed_ms={d}", .{@divTrunc(cdc_round_elapsed_ns, std.time.ns_per_ms)});
        }
        raft_progress.waitForFailureOrTimeout(runtime_cadence.control_tick_ns) catch |err| {
            return supervisor.fail("metadata", "raft-progress", err);
        };
    }
    activation.stopping.store(true, .release);
    // Keep the Raft driver alive until already-admitted SQL can publish its
    // terminal outcome. The deferred teardown joins the driver afterwards.
    server.server.drainSqlConnections(supervisor.deadline());
}

fn loadQuePaxaPeerKey(alloc: std.mem.Allocator, secret_store: ?*antfly.common.secrets.FileStore) ![32]u8 {
    const encoded = try resolveMetadataRuntimeSecretValue(alloc, secret_store, "antfly.quepaxa.peer_key") orelse return error.MissingQuePaxaPeerKey;
    defer {
        @memset(encoded, 0);
        alloc.free(encoded);
    }
    if (encoded.len != 64) return error.InvalidQuePaxaPeerKey;
    var key: [32]u8 = undefined;
    _ = std.fmt.hexToBytes(&key, encoded) catch return error.InvalidQuePaxaPeerKey;
    return key;
}

fn runAgentRecovery(
    alloc: std.mem.Allocator,
    io: std.Io,
    secret_store: ?*antfly.common.secrets.FileStore,
    action: AgentRecoveryAction,
    signature_path: ?[]const u8,
) !void {
    const backup = @import("agent_backup.zig");
    const Plan = struct {
        backup: []const u8,
        root: []const u8,
        node: u64,
        grant: @import("agent_placement_record.zig").Grant,
    };
    const path = switch (action) {
        .stage => |path| path,
        .admit => |path| path,
    };
    if ((action == .admit) != (signature_path != null)) return error.InvalidArguments;
    const cwd = std.Io.Dir.cwd();
    const raw = try cwd.readFileAlloc(io, path, alloc, .limited(16 * 1024));
    defer alloc.free(raw);
    const parsed = try record_reader.parseFromSlice(Plan, alloc, raw, .{});
    defer parsed.deinit();
    const plan = parsed.value;
    const key = try loadQuePaxaPeerKey(alloc, secret_store);
    var image = try backup.Package.openFile(alloc, io, plan.backup, plan.grant, key, backup.max_package_bytes);
    defer image.deinit();
    const configured = try resolveMetadataRuntimeSecretValue(alloc, secret_store, "antfly.agent_recovery.authority_key") orelse
        return error.MissingAgentRecoveryAuthorityKey;
    defer alloc.free(configured);
    var authority: backup.AdmissionAuthority = undefined;
    const key_hex = std.mem.trim(u8, configured, " \t\r\n");
    if (key_hex.len != authority.len * 2) return error.InvalidAgentRecoveryAuthorityKey;
    _ = std.fmt.hexToBytes(&authority, key_hex) catch return error.InvalidAgentRecoveryAuthorityKey;
    switch (action) {
        .stage => {
            try backup.stageFreshVoter(alloc, io, &image, plan.root, plan.node, @import("antfly_local_sources").storage_db_root_signing_identity.pqKeyId(&authority));
            const challenge = try backup.admissionChallenge(io, plan.root);
            const hex = std.fmt.bytesToHex(challenge, .lower);
            try std.Io.File.stdout().writeStreamingAll(io, &(hex ++ "\n".*));
        },
        .admit => {
            const signature_text = try cwd.readFileAlloc(io, signature_path.?, alloc, .limited(2 * @sizeOf(backup.AdmissionSignature) + 2));
            defer alloc.free(signature_text);
            const signature_hex = std.mem.trim(u8, signature_text, " \t\r\n");
            var signature: backup.AdmissionSignature = undefined;
            if (signature_hex.len != signature.len * 2) return error.InvalidAgentRecoverySignature;
            _ = std.fmt.hexToBytes(&signature, signature_hex) catch return error.InvalidAgentRecoverySignature;
            try backup.admitFreshVoter(alloc, io, &image, plan.root, plan.node, authority, signature);
        },
    }
}

const CatalogOptions = struct {
    tenant_profile: ?@import("antfly_local_sources").common_config.TenantProfile = null,
    secret_keys: ?@import("antfly_local_sources").common_secret_record.KeyProvider = null,
    profile: catalog_voter.Profile,
    node: u64,
    peers: []const MetadataClusterPeer,
    root: []const u8,
    key: [32]u8,
    storage_context: ?*anyopaque,
    peer: ListenerConfig,
    admin: ListenerConfig,
    api: antfly.public_api.http_server.ApiHttpServerConfig,
    credentials: catalog_runtime.ServiceAuth,
    allow_online_merge: bool,
    allocation: antfly.metadata.reconciler.Reconciler.Config,
};

fn mountCatalog(comptime voters: usize, alloc: std.mem.Allocator, io: std.Io, supervisor: *antfly.common.runtime_lifecycle.RuntimeSupervisor, signals: *const antfly.common.runtime_lifecycle.ProcessSignalScope, options: CatalogOptions) !void {
    const Runtime = catalog_runtime.Server(voters);
    const host = try Runtime.Host.open(alloc, io, options.profile, options.node, options.peers, options.root, options.key, options.storage_context);
    defer host.deinit();
    // Backup and restore create private scratch directories beneath this
    // existing root. Open the replica first so a nested staging path cannot
    // accidentally create a fresh replica before enrollment or recovery.
    if (options.api.backup_staging_root) |root| try ensureDirPath(io, root);
    const Secrets = @import("secret_store.zig").QuePaxaStore(@TypeOf(host.voter.catalog));
    var native: ?Secrets = null;
    defer if (native) |*store| store.deinit();
    if (options.secret_keys) |keys| {
        const store = options.api.secret_store orelse return error.InvalidConfig;
        const config = store.native_config orelse return error.InvalidConfig;
        native = try Secrets.init(alloc, io, config.value.scope, keys, .{ .group = &host.voter.catalog });
        const handle = native.?.nativeStore();
        store.attachNative(handle.source, handle.writer);
    }
    host.voter.catalog.tenant_profile = options.tenant_profile;
    host.voter.catalog.allow_online_merge_admissions = options.allow_online_merge;
    host.voter.catalog.allow_five_voter_shards = options.profile.five_voter_shards;
    host.voter.catalog.initial_placement_backend = if (options.profile.initial_placement)
        options.profile.initial_placement_backend
    else
        null;
    host.voter.catalog.allow_reallocation = options.profile.repair_placements;
    var cdc_payload = try @import("cdc_payload_store.zig").Binding.open(alloc, options.api, null);
    defer cdc_payload.deinit(alloc);
    const Application = @import("quepaxa_hosted_catalog.zig").Runtime(@TypeOf(host.voter.catalog));
    const application = try Application.open(alloc, &host.voter.catalog, options.root, options.api, options.peers, &cdc_payload);
    defer application.close();
    const lake_resolver = if (options.api.node_config) |node| resolver: {
        const artifacts = node.storage.artifacts;
        if (artifacts.connection == null or artifacts.bucket == null) break :resolver null;
        break :resolver application.lakeResolver();
    } else null;
    host.voter.catalog.managed_iceberg_sources = lake_resolver != null;
    if (cdc_payload.store != null or lake_resolver != null)
        host.voter.catalog.source_reseed_authorizer = options.api.destinationAuthorizer();
    const server = try Runtime.start(alloc, io, host, .{ .host = options.peer.bind_host, .port = options.peer.bind_port }, .{ .host = options.admin.bind_host, .port = options.admin.bind_port }, options.credentials, .{ .hosted = application.port() });
    defer server.deinit(supervisor.deadline());
    const admin_uri = try server.baseUri(alloc);
    defer alloc.free(admin_uri);
    std.debug.print("metadata QuePaxa peer listening on {s}\nmetadata admin api listening on {s}\n", .{ server.peer_listener.base_uri, admin_uri });
    return runCatalog(server, io, supervisor, signals, options, application.backend_runtime.ptr(), cdc_payload.store, lake_resolver);
}

fn runCatalog(server: anytype, io: std.Io, supervisor: *antfly.common.runtime_lifecycle.RuntimeSupervisor, signals: *const antfly.common.runtime_lifecycle.ProcessSignalScope, options: CatalogOptions, backend: *backend_runtime_mod.BackendRuntime, cdc_payload: ?@import("../api/source_payload_retention.zig").Store, lake_resolver: ?@import("quepaxa_replication_source_worker.zig").LakeResolver) !void {
    const Runtime = @TypeOf(server.*);
    var active = false;
    var workers: std.Io.Group = .init;
    defer {
        server.stopWorkers();
        workers.cancel(io);
    }
    try workers.concurrent(io, Runtime.runCatalogCheckpointMaintenance, .{ server, io, options.root, options.key });
    while (!supervisor.shouldStop(signals.cancellationRequested())) {
        if (server.runtimeFailure()) |err| return supervisor.fail("metadata", "quepaxa-catalog-http", err);
        if (!active) {
            server.activateWithExtensionPackages(io, options.api.extension_package_store_dir orelse unreachable) catch |err| switch (err) {
                error.QuorumUnavailable, error.PrefixChanged, error.ReadSlotUnavailable, error.PayloadUnavailable, error.ProposalBudgetExhausted, error.ReadApplyBudgetExhausted, error.CatalogPublicationProofPending, error.MetadataSnapshotUnavailable, error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown, error.DeadlineExceeded, error.NotLeader => {
                    try std.Io.sleep(io, .fromSeconds(1), .awake);
                    continue;
                },
                else => return supervisor.fail("metadata", "quepaxa-catalog-activation", err),
            };
            try workers.concurrent(io, Runtime.runWorkOwnership, .{ server, io });
            const maintenance_owner = try backend.allocOwnerId();
            workers.concurrent(io, Runtime.runCatalogMaintenance, .{ server, io, backend.durable_jobs, maintenance_owner }) catch |err| {
                backend.durable_jobs.closeOwner(maintenance_owner);
                return err;
            };
            try workers.concurrent(io, Runtime.runCatalogPublication, .{ server, io, options.api.resource_manager });
            if (cdc_payload != null or lake_resolver != null)
                try workers.concurrent(io, Runtime.runReplicationSources, .{ server, io, options.root, options.api, cdc_payload, lake_resolver });
            try startCatalogRangeWorkers(&workers, io, server, options.allocation);
            try supervisor.publishReady();
            active = true;
        }
        try std.Io.sleep(io, .fromMilliseconds(100), .awake);
    }
}

fn startCatalogRangeWorkers(workers: anytype, io: std.Io, server: anytype, allocation: antfly.metadata.reconciler.Reconciler.Config) !void {
    const Runtime = @TypeOf(server.*);
    if (server.host.profile.runsSuccessorWorker())
        try workers.concurrent(io, Runtime.runSuccessorReconciliation, .{ server, io, allocation });
    // Initial placement policy controls new work. Existing transitions and
    // terminal records still need their owners after a policy change.
    try workers.concurrent(io, Runtime.runStatementReconciliation, .{ server, io });
    try workers.concurrent(io, Runtime.runSplitReconciliation, .{ server, io, allocation });
    try workers.concurrent(io, Runtime.runOnlineMergeReconciliation, .{ server, io });
}

test "QuePaxa merge recovery starts after changing initial placement to Raft" {
    const Fixture = struct {
        host: struct { profile: catalog_voter.Profile },
        starts: usize = 0,

        fn concurrent(_: *@This(), _: std.Io, comptime callback: anytype, args: anytype) !void {
            @call(.auto, callback, args);
        }
        fn runSuccessorReconciliation(_: *@This(), _: std.Io, _: antfly.metadata.reconciler.Reconciler.Config) void {}
        fn runStatementReconciliation(_: *@This(), _: std.Io) void {}
        fn runSplitReconciliation(_: *@This(), _: std.Io, _: antfly.metadata.reconciler.Reconciler.Config) void {}
        fn runOnlineMergeReconciliation(self: *@This(), _: std.Io) void {
            self.starts += 1;
        }
    };
    for ([_]@import("initial_placement.zig").Backend{ .raft, .quepaxa }) |backend| {
        var fixture: Fixture = .{ .host = .{ .profile = .{ .group = 21, .incarnation = @splat(1), .initial_placement = true, .initial_placement_backend = backend } } };
        try startCatalogRangeWorkers(&fixture, std.testing.io, &fixture, .{});
        try std.testing.expectEqual(@as(usize, 1), fixture.starts);
    }
}

const AgentActivation = struct {
    server: *Server,
    backup_path: ?[]const u8,
    publication: ?@import("agent_backup.zig").Registration = null,
    stopping: std.atomic.Value(bool) = .init(false),
    failure: std.atomic.Value(u16) = .init(0),

    fn run(self: *@This(), host: *AgentHost) void {
        var last: ?anyerror = null;
        while (!self.stopping.load(.acquire)) {
            host.activate(self.server.server.svc) catch |err| {
                if (err == error.Canceled) return;
                if (err == error.AgentPlacementRejected) {
                    std.log.err("metadata declined external agent placement group={d}. Inspect the source job namespace before retrying provisioning", .{host.profile.group});
                    if (self.backup_path != null) self.failure.store(@intFromError(err), .release);
                    return;
                }
                if (err == error.JobOwnerChanged) {
                    std.log.info("agent voter retained the newer committed worker assignment group={d}", .{host.profile.group});
                    break;
                }
                if (!isExpectedControlRoundError(err)) switch (err) {
                    // Both decisions and the worker's expected generation are
                    // retry-safe, including after a lost source apply receipt.
                    error.MissingAgentPlacement,
                    error.MissingMetadataStore,
                    error.MissingMetadataIncarnation,
                    error.MetadataProposalApplyTimeout,
                    error.QuorumUnavailable,
                    error.ProposalBudgetExhausted,
                    error.ReadSlotUnavailable,
                    error.PayloadUnavailable,
                    error.ApplyBudgetExhausted,
                    error.ReadApplyBudgetExhausted,
                    => {},
                    else => {
                        self.failure.store(@intFromError(err), .release);
                        return;
                    },
                };
                if (last == null or last.? != err) std.log.info("agent placement pending group={d} err={s}", .{ host.profile.group, @errorName(err) });
                last = err;
                std.Io.sleep(host.genesis.io, .fromSeconds(1), .awake) catch return;
                continue;
            };
            std.log.info("agent placement verified group={d} local_node={d}", .{ host.profile.group, host.log.config.node });
            break;
        }
        if (self.stopping.load(.acquire)) return;
        const path = self.backup_path orelse return;
        self.writeBackup(host.genesis.io, path) catch |err| {
            if (err == error.Canceled) return;
            std.log.err("paired agent backup failed path={s} err={s}", .{ path, @errorName(err) });
            self.failure.store(@intFromError(err), .release);
        };
    }

    fn writeBackup(self: *@This(), io: std.Io, path: []const u8) !void {
        const parent = try std.Io.Dir.cwd().openDir(io, std.fs.path.dirname(path) orelse ".", .{});
        defer parent.close(io);
        const limit = @import("agent_backup.zig").max_package_bytes;
        const request: @import("antfly_local_sources").api_operation.RequestContext = .{
            .cancellation = .fromAtomic(&self.stopping),
        };
        while (true) {
            self.publication = self.server.writeAgentBackup(parent, std.fs.path.basename(path), limit, request) catch |err| switch (err) {
                error.AgentBackupCatalogChanged,
                error.MetadataLinearizableReadTimeout,
                error.QuorumUnavailable,
                error.ReadSlotUnavailable,
                error.PayloadUnavailable,
                error.ProposalBudgetExhausted,
                error.ReadApplyBudgetExhausted,
                => {
                    try std.Io.sleep(io, .fromSeconds(1), .awake);
                    continue;
                },
                else => return err,
            };
            std.log.info("paired agent backup written path={s}", .{path});
            return;
        }
    }
};

fn parseCli(alloc: std.mem.Allocator, args: *std.process.Args.Iterator) !CliConfig {
    var cfg = CliConfig{};
    errdefer cfg.deinit(alloc);
    while (args.next()) |arg| {
        if (std.mem.eql(u8, arg, "--help") or std.mem.eql(u8, arg, "-h")) {
            cfg.help = true;
            continue;
        }
        if (std.mem.eql(u8, arg, "--quepaxa-agents")) {
            if (cfg.agent_profile_path != null) return error.InvalidArguments;
            cfg.agent_profile_path = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--write-agent-backup")) {
            if (cfg.write_agent_backup_path != null) return error.InvalidArguments;
            cfg.write_agent_backup_path = args.next() orelse return error.InvalidArguments;
            continue;
        }
        const stage_agent_recovery = std.mem.eql(u8, arg, "--stage-agent-recovery");
        if (stage_agent_recovery or std.mem.eql(u8, arg, "--admit-agent-recovery")) {
            if (cfg.agent_recovery != null) return error.InvalidArguments;
            const path = args.next() orelse return error.InvalidArguments;
            cfg.agent_recovery = if (stage_agent_recovery) .{ .stage = path } else .{ .admit = path };
            continue;
        }
        if (std.mem.eql(u8, arg, "--agent-recovery-signature")) {
            if (cfg.agent_recovery_signature != null) return error.InvalidArguments;
            cfg.agent_recovery_signature = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--check-tenant-upgrade")) {
            // A disposable candidate pod can prove it knows the tenant
            // contracts before mounting a volume or loading credentials.
            const protocol = args.next() orelse return error.InvalidArguments;
            if (!std.mem.eql(u8, protocol, "tenant-v1") and !std.mem.eql(u8, protocol, "quepaxa-recovery-v1") and !std.mem.eql(u8, protocol, "quepaxa-ranked-sql-v1")) return error.UnsupportedTenantProtocol;
            if (args.next() != null) return error.InvalidArguments;
            cfg.check_tenant_upgrade = true;
            return cfg;
        }
        if (std.mem.eql(u8, arg, "--quepaxa-rebuild")) {
            if (cfg.rebuild_profile_path != null) return error.InvalidArguments;
            cfg.rebuild_profile_path = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--quepaxa-catalog")) {
            if (cfg.catalog_profile_path != null) return error.InvalidArguments;
            cfg.catalog_profile_path = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--experimental")) {
            cfg.experimental = true;
            continue;
        }
        if (std.mem.eql(u8, arg, "--config")) {
            cfg.config_path = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--id")) {
            cfg.local_node_id = try std.fmt.parseInt(u64, args.next() orelse return error.InvalidArguments, 10);
            continue;
        }
        if (std.mem.eql(u8, arg, "--raft-host")) {
            cfg.raft_host = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--raft-port")) {
            cfg.raft_port = try std.fmt.parseInt(u16, args.next() orelse return error.InvalidArguments, 10);
            continue;
        }
        if (std.mem.eql(u8, arg, "--api-host")) {
            cfg.api_host = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--api-port")) {
            cfg.api_port = try std.fmt.parseInt(u16, args.next() orelse return error.InvalidArguments, 10);
            continue;
        }
        if (std.mem.eql(u8, arg, "--cluster")) {
            cfg.cluster_json = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--health-port")) {
            cfg.health_port = try std.fmt.parseInt(u16, args.next() orelse return error.InvalidArguments, 10);
            continue;
        }
        if (std.mem.eql(u8, arg, "--health")) {
            const value = args.next() orelse return error.InvalidArguments;
            cfg.health_enabled = parseBoolFlag(value) orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.startsWith(u8, arg, "--health=")) {
            cfg.health_enabled = parseBoolFlag(arg["--health=".len..]) orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--raft-tick-ms")) {
            cfg.raft_tick_ms = try std.fmt.parseInt(u64, args.next() orelse return error.InvalidArguments, 10);
            continue;
        }
        if (std.mem.eql(u8, arg, "--control-tick-ms")) {
            cfg.control_tick_ms = try std.fmt.parseInt(u64, args.next() orelse return error.InvalidArguments, 10);
            continue;
        }
        if (std.mem.eql(u8, arg, "--online-merge-enabled")) {
            cfg.online_merge_enabled = parseBoolFlag(args.next() orelse return error.InvalidArguments) orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.startsWith(u8, arg, "--online-merge-enabled=")) {
            cfg.online_merge_enabled = parseBoolFlag(arg["--online-merge-enabled=".len..]) orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--data-dir")) {
            cfg.data_dir = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--replica-root-dir")) {
            cfg.replica_root_dir = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--replica-catalog-path")) {
            cfg.replica_catalog_path = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--snapshot-root-dir")) {
            cfg.snapshot_root_dir = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--native-backup-keyring")) {
            const keyring = args.next() orelse return error.InvalidArguments;
            if (!std.fs.path.isAbsolute(keyring)) return error.InvalidArguments;
            cfg.native_backup_keyring_file = keyring;
            continue;
        }
        if (std.mem.eql(u8, arg, "--native-restore-keyring")) {
            const keyring = args.next() orelse return error.InvalidArguments;
            if (!std.fs.path.isAbsolute(keyring)) return error.InvalidArguments;
            cfg.native_restore_keyring_file = keyring;
            continue;
        }
        if (std.mem.eql(u8, arg, "--extension-package-store")) {
            cfg.extension_package_store_dir = args.next() orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.eql(u8, arg, "--secret-store-path")) {
            try cfg.secret_store_paths.append(alloc, args.next() orelse return error.InvalidArguments);
            continue;
        }
        if (std.mem.eql(u8, arg, "--auth")) {
            cfg.auth_enabled = parseBoolFlag(args.next() orelse return error.InvalidArguments) orelse return error.InvalidArguments;
            continue;
        }
        if (std.mem.startsWith(u8, arg, "--auth=")) {
            cfg.auth_enabled = parseBoolFlag(arg["--auth=".len..]) orelse return error.InvalidArguments;
            continue;
        }
        return error.InvalidArguments;
    }
    return cfg;
}

test "metadata runtime secret store follows projected symlink rotation" {
    try @import("../common/secret_projection_test_support.zig").expectRuntimeRotation(initLayeredSecretStore);
}

fn initLayeredSecretStore(
    alloc: std.mem.Allocator,
    io: std.Io,
    raw_paths: []const []const u8,
) !antfly.common.secrets.FileStore {
    // FileStore owns these paths and must follow their current symlink targets
    // on reload, including Kubernetes projected-volume generation switches.
    return try antfly.common.secrets.FileStore.initLayeredWithIo(alloc, io, raw_paths);
}

fn resolveLocalBaseDir(
    alloc: std.mem.Allocator,
    cli: CliConfig,
    cfg: ?*const antfly.common.config.Config,
) ![]u8 {
    if (cli.data_dir) |path| return try normalizeResolvedPathAlloc(alloc, path);
    return try antfly.common.config.resolveLocalBaseDir(alloc, cfg);
}

fn resolvePaths(alloc: std.mem.Allocator, cli: CliConfig, cfg: ?*const antfly.common.config.Config) !ResolvedPaths {
    const local_base = try resolveLocalBaseDir(alloc, cli, cfg);
    defer alloc.free(local_base);
    const metadata_base = try std.fmt.allocPrint(alloc, "{s}/metadata", .{local_base});
    defer alloc.free(metadata_base);

    const replica_root_dir = if (cli.replica_root_dir) |path|
        try normalizeResolvedPathAlloc(alloc, path)
    else blk: {
        const raw = try std.fmt.allocPrint(alloc, "{s}/replicas", .{metadata_base});
        defer alloc.free(raw);
        break :blk try normalizeResolvedPathAlloc(alloc, raw);
    };
    errdefer alloc.free(replica_root_dir);
    const replica_catalog_path = if (cli.replica_catalog_path) |path|
        try normalizeResolvedPathAlloc(alloc, path)
    else blk: {
        const raw = try std.fmt.allocPrint(alloc, "{s}/catalog.txt", .{metadata_base});
        defer alloc.free(raw);
        break :blk try normalizeResolvedPathAlloc(alloc, raw);
    };
    errdefer alloc.free(replica_catalog_path);
    const snapshot_root_dir = if (cli.snapshot_root_dir) |path|
        try normalizeResolvedPathAlloc(alloc, path)
    else blk: {
        const raw = try std.fmt.allocPrint(alloc, "{s}/snapshots", .{metadata_base});
        defer alloc.free(raw);
        break :blk try normalizeResolvedPathAlloc(alloc, raw);
    };
    errdefer alloc.free(snapshot_root_dir);
    const auth_store_root_dir = blk: {
        const raw = try std.fmt.allocPrint(alloc, "{s}/auth", .{metadata_base});
        defer alloc.free(raw);
        break :blk try normalizeResolvedPathAlloc(alloc, raw);
    };
    errdefer alloc.free(auth_store_root_dir);
    const extension_package_store_dir = try resolveExtensionPackageStoreDir(alloc, cli.extension_package_store_dir, local_base);
    errdefer alloc.free(extension_package_store_dir);

    return .{
        .replica_root_dir = replica_root_dir,
        .replica_catalog_path = replica_catalog_path,
        .snapshot_root_dir = snapshot_root_dir,
        .auth_store_root_dir = auth_store_root_dir,
        .extension_package_store_dir = extension_package_store_dir,
    };
}

fn resolveExtensionPackageStoreDir(
    alloc: std.mem.Allocator,
    cli_path: ?[]const u8,
    local_base: []const u8,
) ![]u8 {
    const env_var_z = try alloc.dupeSentinel(u8, antfly.extensions.wasmtime_runtime.package_store_env, 0);
    defer alloc.free(env_var_z);
    return try resolveExtensionPackageStoreDirWithEnv(
        alloc,
        cli_path,
        local_base,
        platform.env.getenvSlice(env_var_z),
    );
}

fn resolveExtensionPackageStoreDirWithEnv(
    alloc: std.mem.Allocator,
    cli_path: ?[]const u8,
    local_base: []const u8,
    env_path: ?[]const u8,
) ![]u8 {
    if (cli_path) |path| return try normalizeResolvedPathAlloc(alloc, path);
    if (env_path) |path| {
        if (std.mem.trim(u8, path, " \t\r\n").len > 0) {
            return try normalizeResolvedPathAlloc(alloc, path);
        }
    }

    const raw = try std.fmt.allocPrint(alloc, "{s}/extensions", .{local_base});
    defer alloc.free(raw);
    return try normalizeResolvedPathAlloc(alloc, raw);
}

fn normalizeResolvedPathAlloc(alloc: std.mem.Allocator, path: []const u8) ![]u8 {
    if (!std.fs.path.isAbsolute(path)) return try alloc.dupe(u8, path);

    const resolved_z = std.Io.Dir.realPathFileAbsoluteAlloc(std.Options.debug_io, path, alloc) catch |err| switch (err) {
        error.FileNotFound, error.NotDir => null,
        else => return err,
    };
    if (resolved_z) |resolved| return resolved[0..resolved.len];

    return try alloc.dupe(u8, path);
}

pub fn resolveListener(bind_host: ?[]const u8, bind_port: ?u16, cfg: ?*const antfly.common.config.Config) ListenerConfig {
    _ = cfg;
    if (bind_host != null or bind_port != null) {
        return .{
            .bind_host = bind_host orelse "127.0.0.1",
            .bind_port = bind_port orelse 0,
        };
    }
    return .{ .bind_host = "127.0.0.1", .bind_port = 0 };
}

fn resolveRaftListener(cli: CliConfig, cfg: ?*const antfly.common.config.Config) ListenerConfig {
    if (cli.raft_host != null or cli.raft_port != null) {
        return .{
            .bind_host = cli.raft_host orelse "127.0.0.1",
            .bind_port = cli.raft_port orelse 0,
        };
    }
    if (cfg) |loaded| {
        if (cli.local_node_id) |node_id| {
            if (metadataClusterPeerUrl(loaded, node_id)) |url| {
                return parseHostPort(url) catch .{ .bind_host = "127.0.0.1", .bind_port = 0 };
            }
        }
    }
    return resolveListener(null, null, cfg);
}

fn resolveAdminListener(
    cli: CliConfig,
    cfg: ?*const antfly.common.config.Config,
    local_node_id: u64,
    fallback_host: []const u8,
) ListenerConfig {
    if (cli.api_host != null or cli.api_port != null) {
        return .{
            .bind_host = cli.api_host orelse fallback_host,
            .bind_port = cli.api_port orelse 0,
        };
    }
    if (cfg) |loaded| {
        if (metadataOrchestrationPeerUrl(loaded, local_node_id)) |url| {
            return parseHostPort(url) catch .{ .bind_host = fallback_host, .bind_port = 0 };
        }
    }
    return .{ .bind_host = fallback_host, .bind_port = 0 };
}

fn shardAllocationReconcilerConfig(cfg: ?*const antfly.common.config.Config) antfly.metadata.reconciler.Reconciler.Config {
    if (cfg) |loaded| {
        return .{
            .tenant_isolation = loaded.tenant_isolation,
            .max_shard_size_bytes = loaded.shard_allocation.max_shard_size_bytes,
            .min_shard_size_bytes = loaded.shard_allocation.min_shard_size_bytes,
            .min_shards_per_table = loaded.shard_allocation.min_shards_per_table,
            .max_shards_per_table = loaded.shard_allocation.max_shards_per_table,
            .disable_shard_alloc = loaded.shard_allocation.disable_shard_alloc,
            .auto_range_transition_per_table_limit = loaded.shard_allocation.auto_range_transition_per_table_limit,
            .auto_range_transition_cluster_limit = loaded.shard_allocation.auto_range_transition_cluster_limit,
            .shard_cooldown_millis = loaded.shard_allocation.shard_cooldown_millis,
            .min_shard_merge_age_millis = loaded.shard_allocation.min_shard_merge_age_millis,
        };
    }
    return .{};
}

pub fn parseHostPort(base_uri: []const u8) !ListenerConfig {
    const scheme_pos = std.mem.indexOf(u8, base_uri, "://") orelse return error.InvalidArguments;
    const host_port = base_uri[scheme_pos + 3 ..];
    const path_pos = std.mem.indexOfScalar(u8, host_port, '/');
    const authority = if (path_pos) |pos| host_port[0..pos] else host_port;
    const colon_pos = std.mem.lastIndexOfScalar(u8, authority, ':') orelse return error.InvalidArguments;
    const host = authority[0..colon_pos];
    const port = try std.fmt.parseInt(u16, authority[colon_pos + 1 ..], 10);
    if (host.len == 0) return error.InvalidArguments;
    return .{ .bind_host = host, .bind_port = port };
}

fn resolveMetadataClusterPeers(
    alloc: std.mem.Allocator,
    cluster_json: ?[]const u8,
    cfg: ?*const antfly.common.config.Config,
) ![]MetadataClusterPeer {
    if (cluster_json) |raw| {
        const peers = try parseMetadataClusterJson(alloc, raw);
        errdefer freeMetadataClusterPeers(alloc, peers);
        if (cfg) |loaded| {
            for (peers) |*peer| {
                if (peer.orchestration_url != null) continue;
                const orchestration_url = metadataOrchestrationPeerUrl(loaded, peer.node_id) orelse continue;
                peer.orchestration_url = try alloc.dupe(u8, orchestration_url);
            }
        }
        return peers;
    }
    if (cfg) |loaded| return try metadataClusterPeersFromConfig(alloc, loaded);
    return &.{};
}

fn reallocationProtocolPeersFromClusterPeers(
    alloc: std.mem.Allocator,
    cluster_peers: []const MetadataClusterPeer,
) ![]antfly.metadata_service.ReallocationProtocolPeer {
    if (cluster_peers.len == 0) return &.{};
    const peers = try alloc.alloc(antfly.metadata_service.ReallocationProtocolPeer, cluster_peers.len);
    var initialized: usize = 0;
    errdefer {
        for (peers[0..initialized]) |peer| {
            if (peer.orchestration_url) |url| alloc.free(url);
        }
        alloc.free(peers);
    }
    for (cluster_peers, 0..) |peer, index| {
        peers[index] = .{
            .node_id = peer.node_id,
            .orchestration_url = if (peer.orchestration_url) |url| try alloc.dupe(u8, url) else null,
        };
        initialized += 1;
    }
    return peers;
}

fn freeReallocationProtocolPeers(
    alloc: std.mem.Allocator,
    peers: []antfly.metadata_service.ReallocationProtocolPeer,
) void {
    for (peers) |peer| {
        if (peer.orchestration_url) |url| alloc.free(url);
    }
    if (peers.len > 0) alloc.free(peers);
}

pub fn metadataClusterPeersFromConfig(
    alloc: std.mem.Allocator,
    cfg: *const antfly.common.config.Config,
) ![]MetadataClusterPeer {
    if (cfg.metadata.raft_urls.len == 0) return &.{};
    var out = try alloc.alloc(MetadataClusterPeer, cfg.metadata.raft_urls.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |peer| {
            alloc.free(peer.raft_url);
            if (peer.orchestration_url) |url| alloc.free(url);
        }
        alloc.free(out);
    }
    for (cfg.metadata.raft_urls, 0..) |entry, index| {
        const orchestration_url = metadataOrchestrationPeerUrl(cfg, entry.node_id);
        out[index] = owned: {
            const raft_url = try alloc.dupe(u8, entry.url);
            errdefer alloc.free(raft_url);
            const owned_orchestration_url = if (orchestration_url) |url| try alloc.dupe(u8, url) else null;
            errdefer if (owned_orchestration_url) |url| alloc.free(url);
            break :owned .{
                .node_id = entry.node_id,
                .raft_url = raft_url,
                .orchestration_url = owned_orchestration_url,
            };
        };
        initialized += 1;
    }
    return out;
}

pub fn metadataClusterPeerUrl(
    cfg: *const antfly.common.config.Config,
    node_id: u64,
) ?[]const u8 {
    for (cfg.metadata.raft_urls) |entry| {
        if (entry.node_id == node_id) return entry.url;
    }
    return null;
}

pub fn metadataOrchestrationPeerUrl(
    cfg: *const antfly.common.config.Config,
    node_id: u64,
) ?[]const u8 {
    for (cfg.metadata.orchestration_urls) |entry| {
        if (entry.node_id == node_id) return entry.url;
    }
    return null;
}

pub fn parseMetadataClusterJson(alloc: std.mem.Allocator, raw: []const u8) ![]MetadataClusterPeer {
    const ParsedPeerUrls = struct {
        raft: []const u8,
        orchestration: ?[]const u8,
    };
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, raw, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidArguments,
    };
    if (object.count() == 0) return &.{};

    var out = try alloc.alloc(MetadataClusterPeer, object.count());
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |peer| {
            alloc.free(peer.raft_url);
            if (peer.orchestration_url) |url| alloc.free(url);
        }
        alloc.free(out);
    }

    var it = object.iterator();
    while (it.next()) |entry| {
        const urls: ParsedPeerUrls = switch (entry.value_ptr.*) {
            .string => |value| .{ .raft = value, .orchestration = @as(?[]const u8, null) },
            .object => |value| blk: {
                const raft_value = value.get("raft_url") orelse return error.InvalidArguments;
                const raft_url = switch (raft_value) {
                    .string => |url| url,
                    else => return error.InvalidArguments,
                };
                const orchestration_url = if (value.get("orchestration_url")) |orchestration_value| switch (orchestration_value) {
                    .string => |url| url,
                    else => return error.InvalidArguments,
                } else null;
                break :blk .{ .raft = raft_url, .orchestration = orchestration_url };
            },
            else => return error.InvalidArguments,
        };
        out[initialized] = owned: {
            const raft_url = try alloc.dupe(u8, urls.raft);
            errdefer alloc.free(raft_url);
            const orchestration_url = if (urls.orchestration) |url| try alloc.dupe(u8, url) else null;
            errdefer if (orchestration_url) |url| alloc.free(url);
            break :owned .{
                .node_id = try parseMetadataNodeId(entry.key_ptr.*),
                .raft_url = raft_url,
                .orchestration_url = orchestration_url,
            };
        };
        initialized += 1;
    }
    return out;
}

fn parseMetadataNodeId(raw: []const u8) !u64 {
    return std.fmt.parseInt(u64, raw, 10) catch
        std.fmt.parseInt(u64, raw, 16) catch
        error.InvalidArguments;
}

pub fn freeMetadataClusterPeers(alloc: std.mem.Allocator, peers: []MetadataClusterPeer) void {
    for (peers) |peer| {
        alloc.free(peer.raft_url);
        if (peer.orchestration_url) |url| alloc.free(url);
    }
    if (peers.len > 0) alloc.free(peers);
}

fn ensureDirPath(io: std.Io, dir_path: []const u8) !void {
    try fs_paths.createDirPathPortable(io, dir_path);
}

fn ensureParent(io: std.Io, file_path: []const u8) !void {
    if (std.fs.path.dirname(file_path)) |parent| {
        var dir = std.Io.Dir.cwd().openDir(io, parent, .{}) catch |err| switch (err) {
            error.FileNotFound => {
                try fs_paths.createDirPathPortable(io, parent);
                return;
            },
            else => return err,
        };
        dir.close(io);
    }
}

fn printUsage(argv0: []const u8) void {
    std.debug.print(
        \\Usage: {s} [options]
        \\
        \\Options:
        \\  --config <path>                Common Antfly config file
        \\  --id <node-id>                 Metadata node id (default: 1)
        \\  --raft-host <host>             Metadata raft bind host (default: 127.0.0.1)
        \\  --raft-port <port>             Metadata raft bind port (default: 0)
        \\  --api-host <host>              Metadata admin API bind host (default: raft host)
        \\  --api-port <port>              Metadata admin API bind port (default: 0)
        \\  --cluster <json>               Metadata peer endpoints, e.g. {{"1":{{"raft_url":"http://127.0.0.1:9017","orchestration_url":"http://127.0.0.1:12377"}}}}
        \\  --health <true|false>          Enable health/metrics server (default: true)
        \\  --health-port <port>           Dedicated health/metrics bind port (default: 4200)
        \\  --experimental                 Enable experimental A2A protocol surfaces
        \\  --raft-tick-ms <ms>            Consensus progress interval, 1-1000 (default: 100)
        \\  --control-tick-ms <ms>         Control scheduling interval, 1-60000 (default: 100)
        \\  --online-merge-enabled <bool>  Prefer online copying for eligible new merges (default: true; requires authenticated native storage)
        \\                                 False stops new admission, but completes in-flight online merges
        \\  --quepaxa-agents <file>        Co-locate a three-voter agent group using a placement profile
        \\  --write-agent-backup <file>    Write a paired catalog and agent backup after quorum startup
        \\  --stage-agent-recovery <file>  Rebuild one paired-backup voter from a recovery plan
        \\  --admit-agent-recovery <file>  Admit the staged voter using a signed fence receipt
        \\  --agent-recovery-signature <file>  Hex ML-DSA-87 signature for staged admission
        \\  --check-tenant-upgrade <name>  Check tenant-v1, quepaxa-recovery-v1 or quepaxa-ranked-sql-v1 offline
        \\  --quepaxa-rebuild <file>       Rebuild one offline catalog voter from both locked survivors and exit
        \\  --quepaxa-catalog <file>       Run a three-voter QuePaxa metadata catalog using a replica profile
        \\  --data-dir <path>              Local storage root for metadata data
        \\  --native-backup-keyring <path> Absolute path to the encrypted backup catalog keyring
        \\  --native-restore-keyring <path> Absolute path to the encrypted backup recovery keyring
        \\  --replica-root-dir <path>      Replica root directory
        \\  --replica-catalog-path <path>  Replica catalog file path
        \\  --snapshot-root-dir <path>     Snapshot root directory
        \\  --extension-package-store <path>
        \\                                 Extension package store directory
        \\  --secret-store-path <path>     Antfly secrets.json file path; repeat for fallback layers
        \\  --auth <true|false>            Enable public API auth on metadata (default: config)
        \\  -h, --help                     Show this help
        \\
    , .{argv0});
}

fn parseBoolFlag(raw: []const u8) ?bool {
    if (std.mem.eql(u8, raw, "true")) return true;
    if (std.mem.eql(u8, raw, "false")) return false;
    return null;
}

fn resolveAuthEnabled(cli: CliConfig, cfg: ?*const antfly.common.config.Config) bool {
    if (cli.auth_enabled) |value| return value;
    if (cfg) |loaded| return loaded.auth_enabled;
    return false;
}

fn resolveTrustedPrincipalSecret(
    alloc: std.mem.Allocator,
    secret_store: ?*antfly.common.secrets.FileStore,
) !?[]u8 {
    return try resolveMetadataRuntimeSecretValue(alloc, secret_store, trusted_principal_secret_key);
}

fn resolveTrustedPrincipalIssuer(
    alloc: std.mem.Allocator,
    secret_store: ?*antfly.common.secrets.FileStore,
) !?[]u8 {
    return try resolveMetadataRuntimeSecretValue(alloc, secret_store, trusted_principal_issuer_key);
}

fn resolveMetadataRuntimeSecretValue(
    alloc: std.mem.Allocator,
    secret_store: ?*antfly.common.secrets.FileStore,
    key: []const u8,
) !?[]u8 {
    if (secret_store) |store| {
        if (try store.getOwned(alloc, key)) |value| {
            if (std.mem.trim(u8, value, " \t\r\n").len > 0) return value;
            alloc.free(value);
            return null;
        }
        return null;
    }

    const env_var = try antfly.common.secrets.envVarForKey(alloc, key);
    defer alloc.free(env_var);
    const env_var_z = try alloc.dupeSentinel(u8, env_var, 0);
    defer alloc.free(env_var_z);
    if (platform.env.getenvSlice(env_var_z)) |value| {
        const raw = try alloc.dupe(u8, value);
        if (std.mem.trim(u8, raw, " \t\r\n").len > 0) return raw;
        alloc.free(raw);
    }
    return null;
}

fn canonicalizeMetadataRuntimeValue(alloc: std.mem.Allocator, value: []u8) !?[]u8 {
    const trimmed = std.mem.trim(u8, value, " \t\r\n");
    if (trimmed.len == 0) {
        alloc.free(value);
        return null;
    }
    if (trimmed.len == value.len) return value;
    errdefer alloc.free(value);
    const canonical = try alloc.dupe(u8, trimmed);
    alloc.free(value);
    return canonical;
}

test "metadata runtime module compiles" {
    _ = run;
    _ = runFromIterator;
}

test "metadata runtime cli accepts secret and extension package store paths" {
    var argv = [_][*:0]const u8{
        "--secret-store-path",
        "/run/antfly/secrets/secrets.json",
        "--extension-package-store",
        "/opt/antfly/extensions",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    var cfg = try parseCli(std.testing.allocator, &iter);
    defer cfg.deinit(std.testing.allocator);
    try std.testing.expectEqualStrings("/run/antfly/secrets/secrets.json", cfg.secret_store_paths.items[0]);
    try std.testing.expectEqualStrings("/opt/antfly/extensions", cfg.extension_package_store_dir.?);
}

test "metadata runtime cli online merge defaults on and accepts explicit disable" {
    try std.testing.expect((CliConfig{}).online_merge_enabled);
    var argv = [_][*:0]const u8{ "--online-merge-enabled", "true" };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    var cfg = try parseCli(std.testing.allocator, &iter);
    defer cfg.deinit(std.testing.allocator);
    try std.testing.expect(cfg.online_merge_enabled);
    var off = [_][*:0]const u8{"--online-merge-enabled=false"};
    var off_iter = std.process.Args.Iterator.init(.{ .vector = off[0..] });
    var off_cfg = try parseCli(std.testing.allocator, &off_iter);
    defer off_cfg.deinit(std.testing.allocator);
    try std.testing.expect(!off_cfg.online_merge_enabled);
    var invalid = [_][*:0]const u8{"--online-merge-enabled=maybe"};
    var invalid_iter = std.process.Args.Iterator.init(.{ .vector = invalid[0..] });
    try std.testing.expectError(error.InvalidArguments, parseCli(std.testing.allocator, &invalid_iter));
}

test "metadata runtime cli accepts layered secret store paths" {
    var argv = [_][*:0]const u8{
        "--secret-store-path",
        "/run/antfly/user-secrets/secrets.json",
        "--secret-store-path",
        "/run/antfly/system-secrets/secrets.json",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    var cfg = try parseCli(std.testing.allocator, &iter);
    defer cfg.deinit(std.testing.allocator);
    try std.testing.expectEqual(@as(usize, 2), cfg.secret_store_paths.items.len);
    try std.testing.expectEqualStrings("/run/antfly/user-secrets/secrets.json", cfg.secret_store_paths.items[0]);
    try std.testing.expectEqualStrings("/run/antfly/system-secrets/secrets.json", cfg.secret_store_paths.items[1]);
}

test "metadata runtime cli accepts auth flag" {
    var argv = [_][*:0]const u8{
        "--auth=true",
    };
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    var cfg = try parseCli(std.testing.allocator, &iter);
    defer cfg.deinit(std.testing.allocator);
    try std.testing.expectEqual(true, cfg.auth_enabled.?);
}

test "metadata runtime cli accepts experimental flag" {
    var argv = [_][*:0]const u8{"--experimental"};
    var iter = std.process.Args.Iterator.init(.{ .vector = argv[0..] });
    var cfg = try parseCli(std.testing.allocator, &iter);
    defer cfg.deinit(std.testing.allocator);
    try std.testing.expect(cfg.experimental);
}

test "metadata runtime cluster json carries raft and orchestration endpoints" {
    const alloc = std.testing.allocator;
    const peers = try parseMetadataClusterJson(alloc,
        \\{
        \\  "1": {
        \\    "raft_url": "http://127.0.0.1:9017",
        \\    "orchestration_url": "http://127.0.0.1:12377"
        \\  },
        \\  "2": "http://127.0.0.1:9018"
        \\}
    );
    defer freeMetadataClusterPeers(alloc, peers);

    try std.testing.expectEqual(@as(usize, 2), peers.len);
    var structured: ?MetadataClusterPeer = null;
    var legacy: ?MetadataClusterPeer = null;
    for (peers) |peer| {
        if (peer.node_id == 1) structured = peer;
        if (peer.node_id == 2) legacy = peer;
    }
    try std.testing.expectEqualStrings("http://127.0.0.1:9017", structured.?.raft_url);
    try std.testing.expectEqualStrings("http://127.0.0.1:12377", structured.?.orchestration_url.?);
    try std.testing.expectEqualStrings("http://127.0.0.1:9018", legacy.?.raft_url);
    try std.testing.expect(legacy.?.orchestration_url == null);

    const protocol_peers = try reallocationProtocolPeersFromClusterPeers(alloc, peers);
    defer freeReallocationProtocolPeers(alloc, protocol_peers);
    try std.testing.expectEqual(@as(usize, 2), protocol_peers.len);
    try std.testing.expectEqual(@as(u64, 1), protocol_peers[0].node_id);
    try std.testing.expectEqualStrings("http://127.0.0.1:12377", protocol_peers[0].orchestration_url.?);
    try std.testing.expectEqual(@as(u64, 2), protocol_peers[1].node_id);
    try std.testing.expect(protocol_peers[1].orchestration_url == null);

    var cfg = try antfly.common.config.Config.parseFromSlice(alloc,
        \\{
        \\  "metadata": {
        \\    "orchestration_urls": {
        \\      "1": "http://127.0.0.1:12377",
        \\      "2": "http://127.0.0.1:12378"
        \\    }
        \\  }
        \\}
    );
    defer cfg.deinit();
    const legacy_cluster_json = "{\"1\":\"http://127.0.0.1:9017\",\"2\":\"http://127.0.0.1:9018\"}";
    const merged_peers = try resolveMetadataClusterPeers(alloc, legacy_cluster_json, &cfg);
    defer freeMetadataClusterPeers(alloc, merged_peers);
    for (merged_peers) |peer| {
        try std.testing.expectEqualStrings(
            if (peer.node_id == 1) "http://127.0.0.1:12377" else "http://127.0.0.1:12378",
            peer.orchestration_url.?,
        );
    }
}

test "metadata runtime preserves trusted principal auth material bytes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const store_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-trusted-principal-secrets.json", .{tmp.sub_path});
    defer alloc.free(store_path);

    var secret_store = try antfly.common.secrets.FileStore.init(alloc, store_path);
    defer secret_store.deinit();

    var stored_secret = try secret_store.put(alloc, trusted_principal_secret_key, " shared-secret \n");
    defer stored_secret.deinit(alloc);
    var stored_issuer = try secret_store.put(alloc, trusted_principal_issuer_key, "\ttrusted-upstream ");
    defer stored_issuer.deinit(alloc);
    const secret = try resolveTrustedPrincipalSecret(alloc, &secret_store);
    defer if (secret) |value| alloc.free(value);
    const issuer = try resolveTrustedPrincipalIssuer(alloc, &secret_store);
    defer if (issuer) |value| alloc.free(value);

    try std.testing.expectEqualStrings(" shared-secret \n", secret.?);
    try std.testing.expectEqualStrings("\ttrusted-upstream ", issuer.?);
}

fn expectMetricPresent(output: []const u8, name: []const u8) !void {
    const help = try std.fmt.allocPrint(std.testing.allocator, "# HELP {s}", .{name});
    defer std.testing.allocator.free(help);
    try std.testing.expect(std.mem.indexOf(u8, output, help) != null);
}

fn metadataMemorySoakEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_METADATA_MEMORY_SOAK", false);
}

fn metadataMemorySoakEnvUsize(comptime name: [*:0]const u8, default: usize) usize {
    return platform.env.getenvUsize(name) orelse default;
}

fn printMetadataMemorySoakSample(label: []const u8, round: usize, memory: anytype, raft_storage: anytype) void {
    std.debug.print(
        "metadata-memory-soak {s} round={} process_available={} rss={} anon={} private_dirty={} footprint={} malloc_available={} malloc_allocated={} malloc_zone={} projected_cached={} projected_bytes={} projected_tables={} projected_ranges={} projected_stores={} projected_runtime_statuses={} projected_replication_statuses={} raft_groups={} raft_entries={} raft_capacity={} raft_payload_bytes={} raft_estimated_bytes={} raft_max_entries_per_group={} raft_min_first_index={} raft_max_last_index={} raft_max_snapshot_index={} raft_compactions={} ",
        .{
            label,
            round,
            memory.process.available,
            memory.process.resident_bytes,
            memory.process.anonymous_bytes,
            memory.process.private_dirty_bytes,
            memory.process.footprint_bytes,
            memory.process.malloc_available,
            memory.process.malloc_allocated_bytes,
            memory.process.malloc_zone_bytes,
            memory.projected_core_snapshot.cached,
            memory.projected_core_snapshot.estimated_bytes,
            memory.projected_core_snapshot.tables,
            memory.projected_core_snapshot.ranges,
            memory.projected_core_snapshot.stores,
            memory.projected_core_snapshot.store_runtime_statuses,
            memory.projected_core_snapshot.replication_source_statuses,
            raft_storage.groups,
            raft_storage.entries,
            raft_storage.entry_capacity,
            raft_storage.entry_payload_bytes,
            raft_storage.estimated_bytes,
            raft_storage.max_entries_per_group,
            raft_storage.min_first_index,
            raft_storage.max_last_index,
            raft_storage.max_snapshot_index,
            raft_storage.storage_compactions,
        },
    );
    std.debug.print(
        "projected_lsm_mutable={} projected_lsm_immutable={} projected_lsm_runs={} projected_lsm_wal={} json_calls={} json_peak={} json_total={} hosted_cache_present={} hosted_cache_entries={} hosted_retired={} hosted_lsm_wal={}\n",
        .{
            memory.projected_store_lsm.mutable_bytes,
            memory.projected_store_lsm.immutable_bytes,
            memory.projected_store_lsm.total_run_bytes,
            memory.projected_store_lsm.wal_retained_bytes,
            memory.json_response.calls,
            memory.json_response.peak_bytes,
            memory.json_response.bytes_total,
            memory.hosted_write_cache.present,
            memory.hosted_write_cache.cached_entries,
            memory.hosted_write_cache.retired_entries,
            memory.hosted_write_cache.lsm_wal_retained_bytes,
        },
    );
}

test "metadata runtime server uses wal replica state backend by default" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-default-wal/replicas", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-default-wal/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-default-wal/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var server = try Server.init(std.testing.allocator, .{
        .replica_root_dir = replica_root,
        .replica_catalog_path = replica_catalog_path,
        .snapshot_root_dir = snapshot_root,
    });
    defer server.deinit();

    try std.testing.expect(server.server.svc.raft.host.owned_wal_replica_provider != null);
    try std.testing.expect(server.server.svc.raft.host.owned_file_replica_provider == null);
}

test "metadata runtime legacy multi-node cluster config does not require orchestration endpoints at startup" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-legacy-cluster/replicas", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-legacy-cluster/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-legacy-cluster/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);
    const peers = [_]MetadataClusterPeer{
        .{ .node_id = 1, .raft_url = "http://127.0.0.1:19017" },
        .{ .node_id = 2, .raft_url = "http://127.0.0.1:19018" },
    };

    var server = try Server.init(std.testing.allocator, .{
        .local_node_id = 1,
        .metadata_cluster_peers = &peers,
        .replica_root_dir = replica_root,
        .replica_catalog_path = replica_catalog_path,
        .snapshot_root_dir = snapshot_root,
    });
    defer server.deinit();

    try std.testing.expectEqual(@as(usize, 2), server.reallocation_protocol_peers.len);
    try std.testing.expect(server.reallocation_protocol_peers[0].orchestration_url == null);
    try std.testing.expect(server.reallocation_protocol_peers[1].orchestration_url == null);
}

test "metadata runtime enables bounded raft storage compaction for multi-node groups" {
    const runtime_cfg = metadataRaftRuntimeConfig();
    try std.testing.expectEqual(metadata_raft_max_single_ready_bytes, runtime_cfg.max_single_outbound_ready_bytes);
    try std.testing.expectEqual(metadata_raft_max_single_ready_bytes, runtime_cfg.max_single_apply_ready_bytes);
    try std.testing.expect(runtime_cfg.max_single_outbound_ready_bytes != std.math.maxInt(usize));
    try std.testing.expect(runtime_cfg.max_single_apply_ready_bytes != std.math.maxInt(usize));
    try std.testing.expectEqual(@as(u64, metadata_raft_retained_entries), runtime_cfg.applied_log_retained_entries);
    try std.testing.expectEqual(@as(u64, metadata_raft_compaction_min_interval_entries), runtime_cfg.applied_log_compaction_min_interval_entries);
    try std.testing.expect(!runtime_cfg.applied_log_compaction_single_node_only);
}

test "metadata descriptor bounds each peer replication pipeline" {
    var store = raft_engine.core.MemoryStorage.init(std.testing.allocator);
    defer store.deinit();
    var factory = Factory{
        .alloc = std.testing.allocator,
        .store = &store,
        .metadata_group_id = group_ids.main_metadata_group_id,
        .metadata_peer_node_ids = try std.testing.allocator.dupe(u64, &.{ 1, 2, 3 }),
    };
    defer factory.deinit();

    var desc = try factory.iface().buildDescriptor(.{
        .group_id = group_ids.main_metadata_group_id,
        .replica_id = 1,
        .local_node_id = 1,
    });
    defer factory.iface().freeDescriptor(std.testing.allocator, &desc);

    try std.testing.expectEqual(
        metadata_raft_max_inflight_bytes_per_peer,
        desc.group.raft_config.max_inflight_bytes,
    );
    try std.testing.expect(desc.group.raft_config.max_inflight_bytes != std.math.maxInt(usize));
}

test "metadata runtime chooses one preferred bootstrap campaigner" {
    const peers = [_]MetadataClusterPeer{
        .{ .node_id = 3, .raft_url = "http://127.0.0.1:3003" },
        .{ .node_id = 1, .raft_url = "http://127.0.0.1:3001" },
        .{ .node_id = 2, .raft_url = "http://127.0.0.1:3002" },
    };

    try std.testing.expect(metadataClusterPreferredCampaigner(&.{}, 7));
    try std.testing.expect(metadataClusterPreferredCampaigner(&peers, 1));
    try std.testing.expect(!metadataClusterPreferredCampaigner(&peers, 2));
    try std.testing.expect(!metadataClusterPreferredCampaigner(&peers, 3));
}

test "metadata runtime retries bootstrap campaign only for leaderless voters" {
    var voters = [_]u64{ 1, 2, 3 };
    var status = raft_engine.core.Status{
        .id = 1,
        .group_id = group_ids.main_metadata_group_id,
        .soft = .{ .leader_id = null, .role = .follower },
        .hard = .{},
        .conf_state = .{ .voters = voters[0..] },
    };

    try std.testing.expect(metadataRaftStatusShouldBootstrapCampaign(status, 1));

    status.soft.role = .pre_candidate;
    status.election_elapsed = 4;
    status.randomized_election_timeout = 5;
    try std.testing.expect(!metadataRaftStatusShouldBootstrapCampaign(status, 1));
    status.election_elapsed = 5;
    try std.testing.expect(metadataRaftStatusShouldBootstrapCampaign(status, 1));

    status.soft.role = .candidate;
    status.election_elapsed = 4;
    status.randomized_election_timeout = 5;
    try std.testing.expect(!metadataRaftStatusShouldBootstrapCampaign(status, 1));
    status.election_elapsed = 5;
    try std.testing.expect(metadataRaftStatusShouldBootstrapCampaign(status, 1));

    status.soft.role = .leader;
    status.soft.leader_id = 1;
    try std.testing.expect(!metadataRaftStatusShouldBootstrapCampaign(status, 1));

    status.soft.role = .follower;
    status.soft.leader_id = 2;
    try std.testing.expect(!metadataRaftStatusShouldBootstrapCampaign(status, 1));

    status.soft.leader_id = null;
    try std.testing.expect(!metadataRaftStatusShouldBootstrapCampaign(status, 4));
}

test "metadata runtime retries authority loss from control rounds" {
    const expected_errors = [_]anyerror{
        error.NotLeader,
        error.ProposalDropped,
        error.LeaderTransferInProgress,
        error.MetadataLinearizableReadTimeout,
        error.MetadataSnapshotHeadMismatch,
        error.ReconcileLeaseNotHeld,
        error.MetadataMutationOutcomeUnknown,
        error.TableTopologyProtocolUpgradeRequired,
    };
    for (expected_errors) |err| {
        try std.testing.expect(isExpectedControlRoundError(err));
    }
    // Preserve the intentional distinction between an idempotent background
    // re-drive and a client mutation whose admission outcome is unknown.
    try std.testing.expect(!antfly.metadata.authority.isRetryableError(
        error.MetadataMutationOutcomeUnknown,
    ));
    try std.testing.expect(!antfly.metadata.authority.isRetryableError(error.TableTopologyProtocolUpgradeRequired));
    try std.testing.expect(!antfly.metadata.authority.isMutationNotAdmittedError(error.TableTopologyProtocolUpgradeRequired));
    try std.testing.expect(!isExpectedControlRoundError(error.OutOfMemory));
    try std.testing.expect(!isExpectedControlRoundError(error.Corrupted));
}

test "metadata runtime scales bootstrap campaign retry interval with tick" {
    try std.testing.expectEqual(
        @as(u64, 600 * std.time.ns_per_ms),
        metadataBootstrapCampaignRetryIntervalNs(5),
    );
    try std.testing.expectEqual(
        @as(u64, 12 * std.time.ns_per_s),
        metadataBootstrapCampaignRetryIntervalNs(100),
    );
}

test "metadata runtime serves raft and admin listener requests on threaded io connections" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-admin-threaded-listener/replicas", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-admin-threaded-listener/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-admin-threaded-listener/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var server = try Server.init(std.testing.allocator, .{
        .replica_root_dir = replica_root,
        .replica_catalog_path = replica_catalog_path,
        .snapshot_root_dir = snapshot_root,
    });
    defer server.deinit();

    const admin_listener = server.server.owned_admin_listener orelse return error.MissingMetadataAdminListener;
    const raft_listener = server.server.svc.raft.host.http_host.listener orelse
        return error.MissingRaftListener;
    try std.testing.expect(raft_listener.cfg.serve_in_connection_threads);
    try std.testing.expectEqual(antfly.raft.default_http_listener_max_connection_threads, raft_listener.cfg.max_connection_threads);
    try std.testing.expect(admin_listener.cfg.serve_in_connection_threads);
    try std.testing.expectEqual(@as(u32, 32), admin_listener.cfg.max_connection_threads);
    try std.testing.expect(server.metadataHttpService().apiIoImpl() != null);
}

test "metadata runtime metrics expose memory ownership buckets" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-metrics/replicas", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-metrics/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-metrics/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    var server = try Server.init(std.testing.allocator, .{
        .replica_root_dir = replica_root,
        .replica_catalog_path = replica_catalog_path,
        .snapshot_root_dir = snapshot_root,
    });
    defer server.deinit();
    try server.start();
    try server.bootstrapLocal(group_ids.main_metadata_group_id, 1);

    const admin_base_uri = try server.server.adminBaseUri(std.testing.allocator);
    defer std.testing.allocator.free(admin_base_uri);
    var admin_executor = antfly.raft.transport.StdHttpExecutor.init(std.testing.allocator, .{});
    defer admin_executor.deinit();
    var admin_client = metadata_http_client.MetadataHttpClient.init(std.testing.allocator, admin_executor.executor());
    _ = try admin_client.fetchStatus(admin_base_uri);

    var health = HealthSource{ .server = &server };
    var buf: [128 * 1024]u8 = undefined;
    var writer = std.Io.Writer.fixed(&buf);
    try health.metricsWriter().writeMetrics(&writer);
    const output = writer.buffered();

    try expectMetricPresent(output, "antfly_operation_duration_seconds");
    try expectMetricPresent(output, "antfly_process_memory_available");
    try expectMetricPresent(output, "antfly_metadata_projected_core_snapshot_estimated_bytes");
    try expectMetricPresent(output, "antfly_metadata_projected_store_lsm_wal_retained_bytes");
    try expectMetricPresent(output, "antfly_metadata_json_response_calls_total");
    try expectMetricPresent(output, "antfly_metadata_raft_memory_storage_estimated_bytes");
    try expectMetricPresent(output, "antfly_metadata_hosted_write_cache_entries");
    try expectMetricPresent(output, "antfly_metadata_hosted_write_cache_lsm_wal_retained_bytes");
    try expectMetricPresent(output, "antfly_admission_query_capacity_requests");
    try expectMetricPresent(output, "antfly_admission_query_in_flight_requests");
    try expectMetricPresent(output, "antfly_admission_query_rejected_requests_total");
    try expectMetricPresent(output, "antfly_admission_write_capacity_requests");
    try expectMetricPresent(output, "antfly_admission_write_in_flight_requests");
    try expectMetricPresent(output, "antfly_admission_write_rejected_requests_total");
    try expectMetricPresent(output, "antfly_admission_inference_capacity_requests");
    try expectMetricPresent(output, "antfly_admission_inference_in_flight_requests");
    try expectMetricPresent(output, "antfly_admission_inference_peak_in_flight_requests");
    try expectMetricPresent(output, "antfly_admission_inference_rejected_requests_total");
}

test "metadata runtime memory soak diagnostic" {
    if (!metadataMemorySoakEnabled()) return error.SkipZigTest;

    const soak_alloc = std.heap.page_allocator;
    const rounds = metadataMemorySoakEnvUsize("ANTFLY_METADATA_MEMORY_SOAK_ROUNDS", 2000);
    const sample_every = @max(@as(usize, 1), metadataMemorySoakEnvUsize("ANTFLY_METADATA_MEMORY_SOAK_SAMPLE_EVERY", 100));
    const table_count = @max(@as(usize, 1), metadataMemorySoakEnvUsize("ANTFLY_METADATA_MEMORY_SOAK_TABLES", 4));
    const ranges_per_table = @max(@as(usize, 1), metadataMemorySoakEnvUsize("ANTFLY_METADATA_MEMORY_SOAK_RANGES_PER_TABLE", 8));

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(soak_alloc, ".zig-cache/tmp/{s}/metadata-memory-soak/replicas", .{tmp.sub_path});
    defer soak_alloc.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(soak_alloc, ".zig-cache/tmp/{s}/metadata-memory-soak/catalog.txt", .{tmp.sub_path});
    defer soak_alloc.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(soak_alloc, ".zig-cache/tmp/{s}/metadata-memory-soak/snapshots", .{tmp.sub_path});
    defer soak_alloc.free(snapshot_root);

    var server = try Server.init(soak_alloc, .{
        .local_node_id = 1,
        .metadata_group_id = group_ids.main_metadata_group_id,
        .replica_root_dir = replica_root,
        .replica_catalog_path = replica_catalog_path,
        .snapshot_root_dir = snapshot_root,
        .observe_local_replica_root = false,
    });
    defer server.deinit();
    try server.start();
    try server.bootstrapLocal(group_ids.main_metadata_group_id, 1);

    const svc = server.metadataHttpService();
    try svc.registerNode(.{ .node_id = 1, .role = "metadata" });
    try svc.registerNode(.{ .node_id = 2, .role = "data" });
    try svc.registerNode(.{ .node_id = 3, .role = "data" });
    try svc.upsertStore(.{ .store_id = 31, .node_id = 1, .role = "data", .live = true, .capacity_bytes = 1024 * 1024 * 1024, .available_bytes = 900 * 1024 * 1024 });
    try svc.upsertStore(.{ .store_id = 32, .node_id = 2, .role = "data", .live = true, .capacity_bytes = 1024 * 1024 * 1024, .available_bytes = 850 * 1024 * 1024 });
    try svc.upsertStore(.{ .store_id = 33, .node_id = 3, .role = "data", .live = true, .capacity_bytes = 1024 * 1024 * 1024, .available_bytes = 800 * 1024 * 1024 });

    var table_idx: usize = 0;
    while (table_idx < table_count) : (table_idx += 1) {
        const table_id = 1000 + @as(u64, @intCast(table_idx));
        const table_name = try std.fmt.allocPrint(soak_alloc, "docs_{}", .{table_idx});
        defer soak_alloc.free(table_name);
        try svc.upsertTable(.{
            .table_id = table_id,
            .requires_statement_timeline = true,
            .name = table_name,
            .desired_replica_count = 3,
            .min_ranges = @intCast(ranges_per_table),
        });
        var range_idx: usize = 0;
        while (range_idx < ranges_per_table) : (range_idx += 1) {
            const start_key = try std.fmt.allocPrint(soak_alloc, "doc:{d:0>4}:a", .{range_idx});
            defer soak_alloc.free(start_key);
            const end_key = try std.fmt.allocPrint(soak_alloc, "doc:{d:0>4}:z", .{range_idx});
            defer soak_alloc.free(end_key);
            try svc.upsertRange(.{
                .group_id = table_id * 1000 + @as(u64, @intCast(range_idx + 1)),
                .range_id = @intCast(range_idx + 1),
                .table_id = table_id,
                .start_key = start_key,
                .end_key = end_key,
            });
        }
        try svc.upsertReplicationSourceStatus(.{
            .table_id = table_id,
            .source_ordinal = 0,
            .source_kind = "postgres",
            .external_table = table_name,
            .cutover_mode = "exported_snapshot",
            .slot_name = "antfly_metadata_memory_soak_slot",
            .publication_name = "antfly_metadata_memory_soak_publication",
            .phase = "streaming",
            .checkpoint = "lsn:0/16B6B10",
            .stream_checkpoint = "lsn:0/16B6B10",
            .lag_records = @intCast(table_idx),
            .updated_at_ms = 1000 + @as(u64, @intCast(table_idx)),
        });
    }
    try server.runRound();

    const admin = server.server.owned_admin_http_server orelse return error.MissingMetadataAdminServer;
    _ = admin;
    const admin_base_uri = try server.server.adminBaseUri(server.alloc);
    defer server.alloc.free(admin_base_uri);
    var admin_executor = antfly.raft.transport.StdHttpExecutor.init(server.alloc, .{});
    defer admin_executor.deinit();
    var admin_client = metadata_http_client.MetadataHttpClient.init(server.alloc, admin_executor.executor());
    printMetadataMemorySoakSample("baseline", 0, svc.memoryDiagnostics(), server.metadataRaftStorageDiagnostics());

    var round: usize = 0;
    while (round < rounds) : (round += 1) {
        const round_u64: u64 = @intCast(round);
        const available = (700 * 1024 * 1024) + ((round_u64 % 200) * 1024);
        try svc.reportStoreStatus(.{
            .store_id = 31,
            .live = true,
            .health_class = "healthy",
            .capacity_bytes = 1024 * 1024 * 1024,
            .available_bytes = available,
            .lease_pressure = @intCast(round % 100),
            .read_load = @intCast((round * 3) % 1000),
            .write_load = @intCast((round * 7) % 1000),
        });
        try svc.upsertReplicationSourceStatus(.{
            .table_id = 1000,
            .source_ordinal = 0,
            .source_kind = "postgres",
            .external_table = "docs_0",
            .cutover_mode = "exported_snapshot",
            .slot_name = "antfly_metadata_memory_soak_slot",
            .publication_name = "antfly_metadata_memory_soak_publication",
            .phase = if (round % 17 == 0) "streaming_failed" else "streaming",
            .checkpoint = "lsn:0/16B6B10",
            .stream_checkpoint = "lsn:0/16B6B10",
            .last_error = if (round % 17 == 0) "synthetic intermittent timeout" else "",
            .failure_class = if (round % 17 == 0) "retryable" else "",
            .lag_records = round_u64 % 1024,
            .lag_millis = round_u64 % 4096,
            .consecutive_failures = if (round % 17 == 0) 1 else 0,
            .last_source_commit_at_ms = 2000 + round_u64,
            .last_success_at_ms = 3000 + round_u64,
            .last_change_applied_at_ms = 4000 + round_u64,
            .updated_at_ms = 5000 + round_u64,
        });
        try server.runRound();

        _ = try admin_client.fetchStatus(admin_base_uri);
        var snapshot = try admin_client.fetchSnapshot(admin_base_uri);
        snapshot.deinit();

        if ((round + 1) % sample_every == 0) {
            printMetadataMemorySoakSample("sample", round + 1, svc.memoryDiagnostics(), server.metadataRaftStorageDiagnostics());
        }
    }
    printMetadataMemorySoakSample("final", rounds, svc.memoryDiagnostics(), server.metadataRaftStorageDiagnostics());
}

test "metadata runtime prefers common config raft url for local id when cli bind is absent" {
    const alloc = std.testing.allocator;
    const raft_urls = try alloc.alloc(antfly.common.config.Config.MetadataConfig.NodeUrl, 1);
    raft_urls[0] = .{ .node_id = 7, .url = try alloc.dupe(u8, "http://127.0.0.1:7011") };
    var cfg = antfly.common.config.Config{
        .registry = antfly.common.provider_registry.Registry.init(alloc),
        .transcribers = antfly.transcribing.Registry.init(alloc),
        .readers = antfly.readers.Registry.init(alloc),
        .text_to_speech = antfly.synthesizing.Registry.init(alloc),
        .metadata = .{
            .raft_urls = raft_urls,
        },
        .storage = .{
            .local_base_dir = try alloc.dupe(u8, "antflydb"),
        },
    };
    defer cfg.deinit();

    const resolved = resolveRaftListener(.{ .local_node_id = 7 }, &cfg);
    try std.testing.expectEqualStrings("127.0.0.1", resolved.bind_host);
    try std.testing.expectEqual(@as(u16, 7011), resolved.bind_port);
}

test "metadata runtime resolves paths from common storage base dir" {
    const alloc = std.testing.allocator;
    var cfg = antfly.common.config.Config{
        .registry = antfly.common.provider_registry.Registry.init(alloc),
        .transcribers = antfly.transcribing.Registry.init(alloc),
        .readers = antfly.readers.Registry.init(alloc),
        .text_to_speech = antfly.synthesizing.Registry.init(alloc),
        .storage = .{
            .local_base_dir = try alloc.dupe(u8, "/tmp/antflydb"),
        },
    };
    defer cfg.deinit();

    const resolved = try resolvePaths(alloc, .{}, &cfg);
    defer resolved.deinit(alloc);
    try std.testing.expectEqualStrings("/tmp/antflydb/metadata/replicas", resolved.replica_root_dir);
    try std.testing.expectEqualStrings("/tmp/antflydb/metadata/catalog.txt", resolved.replica_catalog_path);
    try std.testing.expectEqualStrings("/tmp/antflydb/metadata/snapshots", resolved.snapshot_root_dir);
    try std.testing.expectEqualStrings("/tmp/antflydb/metadata/auth", resolved.auth_store_root_dir);
    try std.testing.expectEqualStrings("/tmp/antflydb/extensions", resolved.extension_package_store_dir);
}

test "metadata runtime resolves explicit extension package store path" {
    const alloc = std.testing.allocator;
    const resolved = try resolvePaths(alloc, .{
        .data_dir = "/tmp/antflydb",
        .extension_package_store_dir = "/opt/antfly/extension-store",
    }, null);
    defer resolved.deinit(alloc);
    try std.testing.expectEqualStrings("/opt/antfly/extension-store", resolved.extension_package_store_dir);
}

test "metadata runtime resolves extension package store env before local default" {
    const alloc = std.testing.allocator;

    const env_resolved = try resolveExtensionPackageStoreDirWithEnv(alloc, null, "/tmp/antflydb", "/antfly-extension-env");
    defer alloc.free(env_resolved);
    try std.testing.expectEqualStrings("/antfly-extension-env", env_resolved);

    const cli_resolved = try resolveExtensionPackageStoreDirWithEnv(alloc, "/antfly-cli-extensions", "/tmp/antflydb", "/antfly-extension-env");
    defer alloc.free(cli_resolved);
    try std.testing.expectEqualStrings("/antfly-cli-extensions", cli_resolved);
}

test "metadata runtime derives reconciler config from common shard allocation settings" {
    var cfg = antfly.common.config.Config{
        .registry = antfly.common.provider_registry.Registry.init(std.testing.allocator),
        .transcribers = antfly.transcribing.Registry.init(std.testing.allocator),
        .readers = antfly.readers.Registry.init(std.testing.allocator),
        .text_to_speech = antfly.synthesizing.Registry.init(std.testing.allocator),
        .shard_allocation = .{
            .max_shard_size_bytes = 2048,
            .min_shard_size_bytes = 512,
            .min_shards_per_table = 2,
            .max_shards_per_table = 9,
            .disable_shard_alloc = true,
            .auto_range_transition_per_table_limit = 3,
            .auto_range_transition_cluster_limit = 5,
            .shard_cooldown_millis = 90000,
            .min_shard_merge_age_millis = 180000,
        },
    };
    defer cfg.deinit();

    const derived = shardAllocationReconcilerConfig(&cfg);
    try std.testing.expectEqual(@as(u64, 2048), derived.max_shard_size_bytes);
    try std.testing.expectEqual(@as(u64, 512), derived.min_shard_size_bytes);
    try std.testing.expectEqual(@as(u32, 2), derived.min_shards_per_table);
    try std.testing.expectEqual(@as(u32, 9), derived.max_shards_per_table);
    try std.testing.expect(derived.disable_shard_alloc);
    try std.testing.expectEqual(@as(u32, 3), derived.auto_range_transition_per_table_limit);
    try std.testing.expectEqual(@as(u32, 5), derived.auto_range_transition_cluster_limit);
    try std.testing.expectEqual(@as(u64, 90000), derived.shard_cooldown_millis);
    try std.testing.expectEqual(@as(u64, 180000), derived.min_shard_merge_age_millis);
}

// Async persistence completes independently of control-round count. Tests that
// inspect projected state wait for the exact accepted prefix through the same
// receipt/application gate as production mutations.
fn awaitMetadataTestPrefix(server: *Server) !void {
    const svc = server.metadataHttpService();
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        try svc.runRaftRoundOnly();
        svc.runtime_mutex.lockUncancelable(std.Options.debug_io);
        const pending = svc.raft.pending_updates.items.len;
        const status_value = svc.raft.host.http_host.host.raftStatus(svc.metadata_group_id);
        svc.runtime_mutex.unlock(std.Options.debug_io);
        if (pending == 0) if (status_value) |value| {
            if (value.last_index != 0) {
                try svc.waitForTransitionApplied(.{ .term = value.last_term, .index = value.last_index });
                return;
            }
        };
        if (platform_time.monotonicNs() >= deadline) return error.MetadataTestPrefixTimeout;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
}

fn awaitMetadataTestControlProjection(server: *Server) !void {
    const svc = server.metadataHttpService();
    const deadline = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (true) {
        try server.runRound();
        try awaitMetadataTestPrefix(server);
        // Applying a lease/placement entry is distinct from the control
        // owner's observing it. Assert readiness only after both milestones.
        if (svc.reconcileLeaseStats().held_by_local and
            svc.local_placement_epoch != null and
            svc.local_placement_epoch.? == svc.placement_epoch.load(.monotonic)) return;
        if (platform_time.monotonicNs() >= deadline) return error.MetadataTestControlProjectionTimeout;
        try std.testing.io.sleep(.fromMilliseconds(1), .awake);
    }
}

test "metadata runtime preserves projected tables across restart" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-restart/replicas", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-restart/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-restart/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    {
        var server = try Server.init(std.testing.allocator, .{
            .local_node_id = 1,
            .metadata_group_id = group_ids.main_metadata_group_id,
            .replica_root_dir = replica_root,
            .replica_catalog_path = replica_catalog_path,
            .snapshot_root_dir = snapshot_root,
        });
        defer server.deinit();
        try server.start();
        try server.bootstrapLocal(group_ids.main_metadata_group_id, 1);

        try server.metadataHttpService().upsertTable(.{
            .table_id = 77,
            .requires_statement_timeline = true,
            .name = "docs",
        });

        var rounds: usize = 0;
        while (rounds < 8) : (rounds += 1) try server.runRound();
        try awaitMetadataTestPrefix(&server);

        var snapshot = try server.metadataHttpService().adminSnapshot();
        defer server.metadataHttpService().freeAdminSnapshot(&snapshot);
        try std.testing.expectEqual(@as(usize, 1), snapshot.tables.len);
        try std.testing.expectEqualStrings("docs", snapshot.tables[0].name);
    }

    {
        var server = try Server.init(std.testing.allocator, .{
            .local_node_id = 1,
            .metadata_group_id = group_ids.main_metadata_group_id,
            .replica_root_dir = replica_root,
            .replica_catalog_path = replica_catalog_path,
            .snapshot_root_dir = snapshot_root,
        });
        defer server.deinit();
        try server.start();
        try server.bootstrapLocal(group_ids.main_metadata_group_id, 1);

        var rounds: usize = 0;
        while (rounds < 8) : (rounds += 1) try server.runRound();
        try awaitMetadataTestPrefix(&server);

        var snapshot = try server.metadataHttpService().adminSnapshot();
        defer server.metadataHttpService().freeAdminSnapshot(&snapshot);
        try std.testing.expectEqual(@as(usize, 1), snapshot.tables.len);
        try std.testing.expectEqualStrings("docs", snapshot.tables[0].name);
    }
}

test "metadata runtime bootstrapLocal skips local replica-root reconcile on the bootstrap round" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const replica_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-bootstrap-skip/replicas", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-bootstrap-skip/catalog.txt", .{tmp.sub_path});
    defer std.testing.allocator.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/metadata-runtime-bootstrap-skip/snapshots", .{tmp.sub_path});
    defer std.testing.allocator.free(snapshot_root);

    const HookCtx = struct {
        runs: usize = 0,

        fn run(
            ptr: *anyopaque,
            request: antfly.metadata_service.LocalReplicaRootReconcileHook.Request,
        ) anyerror!antfly.metadata.table_provisioner.ProvisionSummary {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.runs += 1;
            _ = request;
            return .{};
        }
    };

    var server = try Server.init(std.testing.allocator, .{
        .local_node_id = 1,
        .metadata_group_id = group_ids.main_metadata_group_id,
        .replica_root_dir = replica_root,
        .replica_catalog_path = replica_catalog_path,
        .snapshot_root_dir = snapshot_root,
        .observe_local_replica_root = true,
    });
    defer server.deinit();
    try server.start();

    var hook_ctx = HookCtx{};
    server.setLocalReplicaRootReconcileHook(.{
        .ptr = &hook_ctx,
        .vtable = &.{ .run = HookCtx.run },
    });

    try server.bootstrapLocal(group_ids.main_metadata_group_id, 1);
    try std.testing.expectEqual(@as(usize, 0), hook_ctx.runs);

    for (0..8) |_| try server.runRound();
    try awaitMetadataTestPrefix(&server);
    try std.testing.expectEqual(@as(usize, 0), hook_ctx.runs);
}

test "metadata ownership cluster bootstrap stays coherent with concurrent progress" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const paths = try MetadataOwnershipTestPaths.init(alloc, &tmp.sub_path);
    defer paths.deinit(alloc);
    const cfg = paths.config();
    var server = try Server.init(alloc, cfg);
    defer server.deinit();
    try server.start();
    const Progress = struct {
        svc: *antfly.metadata_service.MetadataHttpService,
        started: std.Io.Event = .unset,
        stopped: std.atomic.Value(bool) = .init(false),
        rounds: usize = 0,
        failure: ?anyerror = null,
        thread: ?std.Thread = null,
        fn run(self: *@This()) void {
            defer self.started.set(std.testing.io);
            while (!self.stopped.load(.acquire)) {
                self.svc.runRaftRoundOnly() catch |err| {
                    self.failure = err;
                    return;
                };
                self.rounds += 1;
                self.started.set(std.testing.io);
            }
        }
        fn stop(self: *@This()) void {
            self.stopped.store(true, .release);
            if (self.thread) |thread| thread.join();
            self.thread = null;
        }
    };
    var progress: Progress = .{ .svc = server.metadataHttpService() };
    progress.thread = try std.Thread.spawn(.{}, Progress.run, .{&progress});
    defer progress.stop();
    try progress.started.wait(std.testing.io);
    const uri = try server.baseUri(alloc);
    defer alloc.free(uri);
    const peers = [_]MetadataClusterPeer{.{ .node_id = cfg.local_node_id, .raft_url = uri }};
    // The listener's restore supervisor and this progress owner can drain the
    // queue throughout bootstrap. Every clone, route and initial owner must
    // remain protected by the same service authority.
    try server.bootstrapCluster(cfg.metadata_group_id, cfg.local_node_id, &.{});
    for (0..32) |_| try server.bootstrapCluster(cfg.metadata_group_id, cfg.local_node_id, &peers);
    progress.stop();
    if (progress.failure) |err| return err;
    try std.testing.expect(progress.rounds > 0);
    const status = try server.metadataHttpService().status();
    try std.testing.expectEqual(cfg.local_node_id, status.metadata_raft_local_node_id);
    try std.testing.expect(!std.mem.eql(u8, status.metadata_raft_role, "absent"));
    try std.testing.expectEqual(@as(usize, 1), server.metadataHttpService().raft.host.http_host.transport_stack.transport_host.served_groups.count());
}

test "metadata ownership rejects direct data replica admission" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const paths = try MetadataOwnershipTestPaths.init(alloc, &tmp.sub_path);
    defer paths.deinit(alloc);
    var server = try Server.init(alloc, paths.config());
    defer server.deinit();
    try server.start();
    try server.bootstrapLocal(group_ids.main_metadata_group_id, 3);
    const host = server.metadataHttpService().raft.host.http_host.host;
    const foreign: antfly.raft.catalog.ReplicaRecord = .{
        .group_id = 1951,
        .replica_id = 1,
        .local_node_id = 3,
        .bootstrap_mode = .empty,
    };
    try std.testing.expectError(error.InvalidMetadataGroupId, server.metadataHttpService().bootstrapMetadataGroup(foreign, &.{}));
    std.debug.print("OWNERSHIP_RED direct_admission expects ReplicaAdmissionRejected\n", .{});
    try std.testing.expectError(error.ReplicaAdmissionRejected, host.ensureReplica(foreign));
    try std.testing.expectEqual(.absent, host.status(foreign.group_id));
    try std.testing.expect(!host.replicaCatalogContains(foreign.group_id).?);
}

test "metadata ownership ignores retained foreign catalog before serving" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const paths = try MetadataOwnershipTestPaths.init(alloc, &tmp.sub_path);
    defer paths.deinit(alloc);
    const cfg = paths.config();
    {
        var server = try Server.init(alloc, cfg);
        defer server.deinit();
        try server.start();
        try server.bootstrapLocal(cfg.metadata_group_id, cfg.local_node_id);
    }
    const foreign: antfly.raft.catalog.ReplicaRecord = .{
        .group_id = 1951,
        .replica_id = 1,
        .local_node_id = cfg.local_node_id,
        .bootstrap_mode = .empty,
    };
    {
        var catalog = try antfly.raft.storage.FileReplicaCatalog.init(alloc, paths.catalog);
        defer catalog.deinit();
        try catalog.catalog().upsertReplica(foreign);
    }
    var restarted = try Server.init(alloc, cfg);
    defer restarted.deinit();
    const svc = restarted.metadataHttpService();
    std.debug.print("OWNERSHIP_RED retained_catalog expects absent foreign group\n", .{});
    try std.testing.expectEqual(.absent, svc.raft.host.status(foreign.group_id));
    try std.testing.expectEqual(.active, svc.raft.host.status(cfg.metadata_group_id));
    try std.testing.expectEqual(@as(usize, 1), svc.raft.host.http_host.transport_stack.transport_host.served_groups.count());
    try std.testing.expect(svc.raft.host.http_host.host.replicaCatalogContains(foreign.group_id).?);
    try restarted.start();
    try restarted.bootstrapLocal(cfg.metadata_group_id, cfg.local_node_id);
    for (0..8) |_| try restarted.runRound();
    try awaitMetadataTestPrefix(&restarted);
    try std.testing.expectEqual(.absent, svc.raft.host.status(foreign.group_id));
}

test "metadata ownership excludes colliding data placements across control rounds and restart" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const paths = try MetadataOwnershipTestPaths.init(alloc, &tmp.sub_path);
    defer paths.deinit(alloc);
    for (0..2) |boot| {
        var server = try Server.init(alloc, paths.config());
        defer server.deinit();
        try server.start();
        // start() runs the restore supervisor. Drive Raft through the service
        // owner so Ready processing shares its lock with supervisor ReadIndex.
        const svc = server.metadataHttpService();
        try server.bootstrapLocal(svc.metadata_group_id, 3);
        if (boot == 0) {
            try svc.upsertNode(.{ .node_id = 3 });
            try svc.runRaftRoundOnly();
            try svc.upsertStore(.{
                .store_id = 3,
                .node_id = 3,
                .api_url = "http://data-3.invalid:8080",
                .capacity_bytes = 1024,
                .available_bytes = 900,
            });
            try svc.upsertTable(.{ .table_id = 77, .requires_statement_timeline = true, .name = "seeded", .desired_replica_count = 1 });
            try svc.upsertRange(.{ .group_id = 1951, .table_id = 77, .start_key = "" });
            try svc.upsertReplicaIntent(.{
                .record = .{ .group_id = 1951, .replica_id = 1, .local_node_id = 3, .bootstrap_mode = .empty },
                .store_id = 3,
                .peer_node_ids = &.{},
            }, null, 0, false);
            for (0..8) |_| try svc.runRaftRoundOnly();
            try awaitMetadataTestControlProjection(&server);
        }
        for (0..8) |_| try server.runRound();
        try awaitMetadataTestPrefix(&server);
        std.debug.print("OWNERSHIP_RED placements boot={d} expects absent foreign group\n", .{boot});
        std.debug.print("OWNERSHIP_ASSERT placements boot={d} foreign_status\n", .{boot});
        try std.testing.expectEqual(.absent, svc.raft.host.status(1951));
        std.debug.print("OWNERSHIP_ASSERT placements boot={d} served_group_count\n", .{boot});
        try std.testing.expectEqual(@as(usize, 1), svc.raft.host.http_host.transport_stack.transport_host.served_groups.count());
        const intents = try svc.listProjectedPlacementIntents(alloc);
        defer svc.freeProjectedPlacementIntents(alloc, intents);
        std.debug.print("OWNERSHIP_ASSERT placements boot={d} intent_count\n", .{boot});
        try std.testing.expectEqual(@as(usize, 1), intents.len);
        std.debug.print("OWNERSHIP_ASSERT placements boot={d} intent_group_id\n", .{boot});
        try std.testing.expectEqual(@as(u64, 1951), intents[0].record.group_id);
        std.debug.print("OWNERSHIP_ASSERT placements boot={d} lease_held\n", .{boot});
        try std.testing.expect(svc.reconcileLeaseStats().held_by_local);
        std.debug.print("OWNERSHIP_ASSERT placements boot={d} placement_epoch\n", .{boot});
        try std.testing.expectEqual(svc.placement_epoch.load(.monotonic), svc.local_placement_epoch.?);
        try svc.upsertTable(.{ .table_id = 77, .requires_statement_timeline = true, .name = if (boot == 0) "first" else "restarted" });
        for (0..8) |_| try server.runRound();
        try awaitMetadataTestPrefix(&server);
        const tables = try svc.listProjectedTables(alloc);
        defer svc.freeProjectedTables(alloc, tables);
        std.debug.print("OWNERSHIP_ASSERT placements boot={d} table_count\n", .{boot});
        try std.testing.expectEqual(@as(usize, 1), tables.len);
        std.debug.print("OWNERSHIP_ASSERT placements boot={d} table_name\n", .{boot});
        try std.testing.expectEqualStrings(if (boot == 0) "first" else "restarted", tables[0].name);
    }
}

test "metadata ownership never provisions data roots on repeated control rounds" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const paths = try MetadataOwnershipTestPaths.init(alloc, &tmp.sub_path);
    defer paths.deinit(alloc);
    const Hook = struct {
        calls: usize = 0,
        fn run(ptr: *anyopaque, _: antfly.metadata_service.LocalReplicaRootReconcileHook.Request) !antfly.metadata.table_provisioner.ProvisionSummary {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            return .{};
        }
    };
    var server = try Server.init(alloc, paths.config());
    defer server.deinit();
    try server.start();
    var hook = Hook{};
    server.setLocalReplicaRootReconcileHook(.{ .ptr = &hook, .vtable = &.{ .run = Hook.run } });
    try server.bootstrapLocal(group_ids.main_metadata_group_id, 3);
    try std.testing.expectEqual(@as(usize, 0), hook.calls);
    for (0..8) |_| try server.runRound();
    try awaitMetadataTestControlProjection(&server);
    std.debug.print("OWNERSHIP_RED provisioning expects zero calls; actual={d}\n", .{hook.calls});
    try std.testing.expectEqual(@as(usize, 0), hook.calls);
    const svc = server.metadataHttpService();
    try std.testing.expect(svc.observe_local_replica_root);
    try std.testing.expect(svc.reconcileLeaseStats().held_by_local);
    try std.testing.expectEqual(svc.placement_epoch.load(.monotonic), svc.local_placement_epoch.?);
}

test "metadata ownership preserves same-id remote progress across rounds and restart" {
    try exerciseMetadataOwnershipProjection(.progress);
}

test "metadata ownership scalar routing keeps same-id data node remote" {
    try exerciseMetadataOwnershipProjection(.scalar_route);
}

test "metadata ownership batch routing keeps same-id data node remote" {
    try exerciseMetadataOwnershipProjection(.batch_route);
}

test "metadata ownership preserves same-id remote backfill observations" {
    try exerciseMetadataOwnershipProjection(.backfill);
}

const MetadataOwnershipTestPaths = struct {
    replicas: []u8,
    catalog: []u8,
    snapshots: []u8,

    fn init(alloc: std.mem.Allocator, sub_path: []const u8) !@This() {
        const replicas = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-ownership/replicas", .{sub_path});
        errdefer alloc.free(replicas);
        const catalog = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-ownership/catalog.txt", .{sub_path});
        errdefer alloc.free(catalog);
        return .{
            .replicas = replicas,
            .catalog = catalog,
            .snapshots = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-ownership/snapshots", .{sub_path}),
        };
    }

    fn config(self: @This()) ServerConfig {
        return .{ .local_node_id = 3, .replica_root_dir = self.replicas, .replica_catalog_path = self.catalog, .snapshot_root_dir = self.snapshots };
    }

    pub fn deinit(self: @This(), alloc: std.mem.Allocator) void {
        alloc.free(self.replicas);
        alloc.free(self.catalog);
        alloc.free(self.snapshots);
    }
};

const MetadataOwnershipProjectionCase = enum { progress, scalar_route, batch_route, backfill };

fn exerciseMetadataOwnershipProjection(case: MetadataOwnershipProjectionCase) !void {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const paths = try MetadataOwnershipTestPaths.init(alloc, &tmp.sub_path);
    defer paths.deinit(alloc);
    const data_group_id = 1951;
    const api_url = "http://data-3.invalid:8080";
    for (0..2) |boot| {
        var cfg = paths.config();
        cfg.observe_local_replica_root = false;
        var server = try Server.init(alloc, cfg);
        defer server.deinit();
        try server.start();
        // start() runs the restore supervisor. Drive Raft through the service
        // owner so Ready processing shares its lock with supervisor ReadIndex.
        const svc = server.metadataHttpService();
        try server.bootstrapLocal(svc.metadata_group_id, 3);
        if (boot == 0) {
            try svc.upsertNode(.{ .node_id = 3 });
            try svc.runRaftRoundOnly();
            var groups = [_]antfly.metadata.table_manager.GroupStatusReport{.{
                .group_id = data_group_id,
                .doc_count = 1,
                .empty = false,
                .local_leader = true,
                .local_voter = true,
                .voter_count = 1,
            }};
            try svc.upsertStore(.{
                .store_id = 3,
                .node_id = 3,
                .api_url = api_url,
                .group_statuses = &groups,
                .active_backfills = 7,
                .backfill_progress_millis = 250,
            });
            try svc.upsertTable(.{ .table_id = 77, .requires_statement_timeline = true, .name = "docs", .desired_replica_count = 1 });
            try svc.upsertRange(.{
                .group_id = data_group_id,
                .table_id = 77,
                .start_key = "",
                .restore_backup_id = if (case == .progress) "remote-backup" else "",
                .restore_location = if (case == .progress) "file:///remote-backups" else "",
            });
            if (case == .scalar_route or case == .batch_route) {
                try svc.upsertReplicaIntent(.{
                    .record = .{ .group_id = data_group_id, .replica_id = 1, .local_node_id = 3, .bootstrap_mode = .empty },
                    .store_id = 3,
                    .peer_node_ids = &.{},
                }, null, 0, false);
            }
            if (case == .progress) {
                try svc.upsertSchemaProgress(.{ .table_id = 77, .node_id = 3, .schema_version = 0 });
                try svc.upsertRestoreProgress(.{
                    .table_id = 77,
                    .node_id = 3,
                    .group_id = data_group_id,
                    .backup_id = "remote-backup",
                    .location = "file:///remote-backups",
                    .primary_restored = true,
                });
            }
        }
        for (0..8) |_| try svc.runRaftRoundOnly();
        try awaitMetadataTestPrefix(&server);
        switch (case) {
            .progress => {
                try expectMetadataOwnershipRemoteProgress(svc, boot, "before_control");
                svc.setLifecycleReconcileHook(null);
                svc.observe_local_replica_root = true;
                for (0..8) |_| try server.runRound();
                try awaitMetadataTestPrefix(&server);
                std.debug.print("OWNERSHIP_RED progress expects retained schema and restore reports\n", .{});
                try expectMetadataOwnershipRemoteProgress(svc, boot, "after_control");
            },
            .scalar_route, .batch_route => {
                const source = server.server.owned_public_read_source.?;
                for ([_]antfly.public_api.table_router.RoutePolicy{ .any_active, .prefer_leader }) |policy| {
                    if (case == .scalar_route) {
                        std.debug.print("OWNERSHIP_RED scalar_route expects remote node 3\n", .{});
                        var route = (try antfly.public_api.table_router.resolveGroupRoute(alloc, source.catalog, source.router, data_group_id, policy)) orelse return error.MissingRemoteDataRoute;
                        defer route.deinit(alloc);
                        try std.testing.expect(route == .remote);
                        try std.testing.expectEqual(@as(u64, 3), route.remote.node_id);
                        try std.testing.expectEqualStrings(api_url, route.remote.base_uri);
                    } else {
                        std.debug.print("OWNERSHIP_RED batch_route expects remote node 3\n", .{});
                        const routes = (try antfly.public_api.table_router.resolveGroupRoutes(alloc, source.catalog, source.router, &.{data_group_id}, policy)) orelse return error.MissingRemoteDataRoutes;
                        defer antfly.public_api.table_router.freeGroupRoutes(alloc, routes);
                        try std.testing.expectEqual(@as(usize, 1), routes.len);
                        try std.testing.expect(routes[0] == .remote);
                        try std.testing.expectEqual(@as(u64, 3), routes[0].remote.node_id);
                        try std.testing.expectEqualStrings(api_url, routes[0].remote.base_uri);
                    }
                }
            },
            .backfill => {
                svc.observe_local_replica_root = true;
                svc.store_status_ticks = 39;
                for (0..8) |_| try server.runRound();
                try awaitMetadataTestPrefix(&server);
                const stores = try svc.listProjectedStores(alloc);
                defer svc.freeProjectedStores(alloc, stores);
                std.debug.print("OWNERSHIP_RED backfill expects retained 7 and 250\n", .{});
                try std.testing.expectEqual(@as(usize, 1), stores.len);
                try std.testing.expectEqual(@as(u32, 7), stores[0].active_backfills);
                try std.testing.expectEqual(@as(u16, 250), stores[0].backfill_progress_millis);
            },
        }
    }
}

fn expectMetadataOwnershipRemoteProgress(svc: *antfly.metadata_service.MetadataHttpService, boot: usize, phase: []const u8) !void {
    const alloc = std.testing.allocator;
    const schema = try svc.listProjectedSchemaProgress(alloc);
    defer svc.freeProjectedSchemaProgress(alloc, schema);
    const restore = try svc.listProjectedRestoreProgress(alloc);
    defer svc.freeProjectedRestoreProgress(alloc, restore);
    std.debug.print("OWNERSHIP_ASSERT progress boot={d} phase={s} schema_count\n", .{ boot, phase });
    try std.testing.expectEqual(@as(usize, 1), schema.len);
    std.debug.print("OWNERSHIP_ASSERT progress boot={d} phase={s} schema_node_id\n", .{ boot, phase });
    try std.testing.expectEqual(@as(u64, 3), schema[0].node_id);
    std.debug.print("OWNERSHIP_ASSERT progress boot={d} phase={s} restore_count\n", .{ boot, phase });
    try std.testing.expectEqual(@as(usize, 1), restore.len);
    std.debug.print("OWNERSHIP_ASSERT progress boot={d} phase={s} restore_node_id\n", .{ boot, phase });
    try std.testing.expectEqual(@as(u64, 3), restore[0].node_id);
    std.debug.print("OWNERSHIP_ASSERT progress boot={d} phase={s} restore_backup_id\n", .{ boot, phase });
    try std.testing.expectEqualStrings("remote-backup", restore[0].backup_id);
}
