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

//! Configuration, callbacks and values shared by the API owner and
//! distributed bootstrap. No HTTP handler or lifecycle implementation.
const httpx = @import("httpx");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const std = @import("std");
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const scraping = @import("antfly_scraping");
const common_secrets = @import("antfly_local_sources").common_secrets;
const api_operation = @import("antfly_local_sources").api_operation;
const restore_jobs = @import("restore_jobs.zig");
const stored_destination_authorization = @import("antfly_local_sources").api_stored_destination_authorization;
const metadata_mod = @import("../metadata/domain.zig");
const http_common = @import("../raft/transport/http_common.zig");
const raft_host = @import("../raft/host.zig");
const raft_mod = @import("../raft/mod.zig");
const backend_erased = @import("antfly_local_sources").storage_backend_erased;
const table_router = @import("table_router.zig");
const hot_standby_http_operation = @import("../storage/hot_standby/http_operation.zig");
const distributed_graph = @import("distributed_graph.zig");
const distributed_join = @import("distributed_join.zig");
const artifact_reprocess_jobs = @import("artifact_reprocess_jobs.zig");
const internal_group_operations = @import("internal_group_operations.zig");
const transactions_api = @import("transactions.zig");
const foreign_mod = @import("../foreign/mod.zig");
const query_embedding_cache = @import("antfly_inference_query_embedding_cache");
const cache_budget = @import("antfly_cache_budget");
const resource_manager_mod = @import("antfly_local_sources").storage_resource_manager;
const connections_api = @import("connections.zig");
const common_config = @import("antfly_local_sources").common_config;
const usermgr = @import("../usermgr/mod.zig");

pub const StatusSource = @import("status_source.zig").StatusSource;

pub const RestoreExecutionGuard = restore_jobs.ExecutionGuard;

/// Process-local admission shared by every protocol adapter that invokes the
/// public application operations below.
pub const RequestAdmission = @import("antfly_local_sources").common_request_admission.RequestAdmission;

pub const HotStandbyMutationPolicySnapshot = struct {
    failover_safe_mutations_only: bool = false,
    remote_apply_mutations_enabled: bool = false,
    catalog_create_enabled: bool = false,
};

/// Live HA ingress policy owned by the process runtime. Promotion changes the
/// authority role without rebuilding the HTTP router, so policy cannot be a
/// startup-only boolean.
pub const HotStandbyMutationPolicySource = struct {
    ptr: *const anyopaque,
    snapshot_fn: *const fn (ptr: *const anyopaque) HotStandbyMutationPolicySnapshot,

    pub fn snapshot(self: HotStandbyMutationPolicySource) HotStandbyMutationPolicySnapshot {
        return self.snapshot_fn(self.ptr);
    }
};

/// Production-owned suspension and observation seam for deterministic request
/// lifecycle testing. The interface deliberately carries semantic phases and
/// operation IDs rather than VOPR types, so production code remains unaware of
/// the explorer. Hooks may block/yield and may fail the request before product
/// state changes; callers use this to expose safe scheduler boundaries on any
/// `std.Io` backend.
pub const RequestLifecyclePhase = enum {
    ingress,
    admission_acquired,
    response_ready,
};

pub const RequestLifecycleEvent = struct {
    phase: RequestLifecyclePhase,
    operation_id: ?[]const u8 = null,
};

pub const RequestLifecycleHook = struct {
    ptr: *anyopaque,
    reach_fn: *const fn (ptr: *anyopaque, event: RequestLifecycleEvent) anyerror!void,

    pub fn reach(self: RequestLifecycleHook, event: RequestLifecycleEvent) !void {
        try self.reach_fn(self.ptr, event);
    }
};

/// Public query response assembly boundary. This is separate from the generic
/// ingress lifecycle because DataServer uses it to expose completed query
/// work only after storage/read leases have been released. Implementations may
/// suspend, so callers must reach it only while owning the response bytes.
/// String fields are borrowed for the hook invocation. Observers retaining an
/// event beyond that invocation must copy them into their own storage.
pub const QueryResultLifecycleEvent = struct {
    operation_id: []const u8,
    table_name: []const u8,
    response_bytes: usize,
};

pub const QueryResultLifecycleHook = struct {
    ptr: *anyopaque,
    reach_fn: *const fn (ptr: *anyopaque, event: QueryResultLifecycleEvent) anyerror!void,

    pub fn reach(self: QueryResultLifecycleHook, event: QueryResultLifecycleEvent) !void {
        try self.reach_fn(self.ptr, event);
    }
};
/// Optional request-count admission owner for an embedded inference runtime.
/// API-only processes omit this and use their local fallback admission gate.
pub const InferenceRequestAdmissionSource = struct {
    ptr: *anyopaque,
    try_acquire_fn: *const fn (ptr: *anyopaque) bool,
    release_fn: *const fn (ptr: *anyopaque) void,
    stats_fn: *const fn (ptr: *anyopaque) RequestAdmission.Stats,

    pub fn tryAcquire(self: InferenceRequestAdmissionSource) bool {
        return self.try_acquire_fn(self.ptr);
    }

    pub fn release(self: InferenceRequestAdmissionSource) void {
        self.release_fn(self.ptr);
    }

    pub fn stats(self: InferenceRequestAdmissionSource) RequestAdmission.Stats {
        return self.stats_fn(self.ptr);
    }
};

pub const RuntimeIoViews = struct {
    api: ?std.Io = null,
    api_network: ?std.Io = null,
    api_filesystem: ?std.Io = null,
    durable: ?std.Io = null,
    request_forward: ?@import("kernel_abi.zig").RequestForwardLaneSource = null,
};

pub const WindowedBatchKeyIssuer = struct {
    ptr: *anyopaque,
    issue_fn: @FieldType(VTable, "issue"),
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct {
        issue: *const fn (*anyopaque, u64, []const u8, api_operation.RequestContext) anyerror!api_operation.ShardWriteIdentity,
    };
    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);

    pub fn issue(self: WindowedBatchKeyIssuer, group: u64, table: []const u8, request: api_operation.RequestContext) !api_operation.ShardWriteIdentity {
        return Boundary.call("issue", self.boundary_dispatch, self.issue_fn, .{ self.ptr, group, table, request });
    }
};

pub const ApiHttpServerConfig = struct {
    pub fn workflowStorage(self: *const ApiHttpServerConfig) @import("workflow_storage.zig").Context {
        return .{ .session = self.session_directory_key };
    }

    statement_install: ?@import("distributed_txn.zig").StatementInstaller = null,
    statement_participant: ?@import("distributed_txn.zig").StatementParticipantReader = null,
    identity_config: ?@import("identity_store.zig").Config = null,
    /// Optional query-role distributed SQL service; scoped by authenticated capabilities.
    distributed_sql: ?@import("../serverless/sql/runtime.zig").Factory = null,
    sql_deployment: ?@import("../serverless/sql/deployment.zig").Config = null,
    /// Process-owned directory for native SQL spill files.
    sql_spill_root: ?[]const u8 = null,
    distributed_sql_scope_seed: ?[64]u8 = null,
    distributed_sql_join: ?@import("antfly_local_sources").sql_catalog.DistributedJoin = null,
    /// Node-local personal connection owner; never populated by distributed configuration.
    chatgpt: ?*@import("antfly_local_sources").chatgpt_manager.Manager = null,
    pgwire: ?common_config.Config.PgwireConfig = null,
    /// Process-owned policy and signer, installed only by trusted bootstrap.
    pgwire_selinux_endpoint: ?@import("../pgwire/server.zig").SelinuxEndpoint = null,
    pgwire_spool_store: ?@import("../serverless/artifacts/store.zig").ArtifactStore = null,
    restore_validation: ?@import("restore_catalog.zig").ValidationPort = null,
    /// Catalogs without legacy table restore intents use staged generation
    /// admission for independent table snapshots as well as cluster cohorts.
    stage_independent_table_restores: bool = false,
    auth_enabled: bool = false,
    experimental: bool = false,
    /// Maximum serialized MCP tools/call result size. Zero disables the guard.
    /// The conservative default leaves headroom beneath 100 KiB connector
    /// limits after the JSON-RPC response envelope is added.
    mcp_max_tool_result_bytes: usize = common_config.default_mcp_max_tool_result_bytes,
    /// Node-local public database-query admission capacity. Zero is unlimited.
    query_max_concurrent_requests: u32 = common_config.default_query_max_concurrent_requests,
    /// SQL decoding/compilation admission shared by HTTP and pgwire.
    sql_max_concurrent_preparations: u32 = 16,
    /// Node-local foreground data-mutation admission capacity. Zero is unlimited.
    write_max_concurrent_requests: u32 = common_config.default_write_max_concurrent_requests,
    /// Node-local inference request admission capacity. Zero is unlimited.
    inference_max_concurrent_requests: u32 = common_config.default_inference_max_concurrent_requests,
    /// End-to-end ceiling for one table or cluster backup. This is distinct
    /// from the longer durable writer fence used for safe cleanup.
    backup_operation_timeout_ms: u64 = common_config.default_backup_operation_timeout_ms,
    /// Per-request graph execution ceilings owned by the operator. These are
    /// never populated from the public graph-query DSL.
    graph_execution_limits: @import("antfly_local_sources").graph_work_budget.Limits = .{},
    /// Shared owner used when inference runs in this process. When present it
    /// supersedes the local fallback so every inference endpoint shares one cap.
    inference_request_admission_source: ?InferenceRequestAdmissionSource = null,
    /// Optional deterministic suspension/observation seam. The owner must
    /// outlive the API server and every in-flight request.
    request_lifecycle_hook: ?RequestLifecycleHook = null,
    /// Optional query assembly seam. The owner must outlive the API server and
    /// every in-flight query.
    query_result_lifecycle_hook: ?QueryResultLifecycleHook = null,
    /// Explicit in-process transport for the reserved local-inference virtual
    /// connection. The destination route owns admission and no public listener
    /// connection is consumed. Configured connections are always remote.
    local_inference_connection_target: ?connections_api.LocalInferenceConnectionTarget = null,
    ard_base_url: ?[]const u8 = null,
    ard_publisher_domain: []const u8 = "antfly.local",
    ard_display_name: []const u8 = "Antfly",
    ard_public_catalog_enabled: bool = false,
    /// Private grant authority; never enables public principal authentication.
    sql_preparation_secret: ?[]const u8 = null,
    sql_preparation_issuer: ?[]const u8 = null,
    /// Dedicated credential for coordinator-to-owner managed row grants.
    managed_grant_secret: ?[]const u8 = null,
    managed_coordinator: ?@import("managed_point_operations.zig").Coordinator = null,
    trusted_principal_secret: ?[]const u8 = null,
    trusted_principal_issuer: ?[]const u8 = null,
    oauth_verifier: ?@import("oauth.zig").Verifier = null,
    setting_authority_secret: ?[]const u8 = null,
    setting_authority_issuer: ?[]const u8 = null,
    /// Local/standalone sources may authorize publication without an HTTP
    /// grant. Distributed runtimes explicitly clear this when their distinct
    /// trusted authority is unconfigured; internal RPC identity is not a substitute.
    catalog_publication_authority_available: bool = true,
    /// Only the metadata leader and standalone local authority advance scans.
    privacy_scan_coordinator: bool = false,
    /// Dedicated node-to-node signing identity. Distributed runtimes validate
    /// both values before opening a listener; they must never share the public
    /// trusted-principal signing domain.
    internal_service_secret: ?[]const u8 = null,
    /// Optional overlap key while rotating the node-to-node signing
    /// credential. Inbound service requests and windowed batch tokens accept
    /// either key. New signatures use internal_service_secret.
    internal_service_verification_secret: ?[]const u8 = null,
    internal_service_issuer: ?[]const u8 = null,
    internal_service_auth_capability: ?[]const u8 = null,
    /// Explicit first-phase rolling-upgrade mode. Upgraded clients always sign;
    /// servers may temporarily accept old unsigned peers until enforcement is
    /// enabled cluster-wide. Defaults to fail closed.
    internal_service_accept_legacy_unauthenticated: bool = false,
    deployment_mode: common_config.DeploymentMode = .distributed,
    backend_runtime: ?*@import("antfly_local_sources").storage_background_runtime.BackendRuntime = null,
    imported_runtime_io: ?RuntimeIoViews = null,
    storage_maintenance: ?*@import("antfly_local_sources").storage_maintenance.Coordinator = null,
    /// Node-local Raft quarantine diagnostics and fenced recovery. The source
    /// owns runtime serialization; handlers never access a Raft host directly.
    raft_quarantine_admin: ?RaftQuarantineAdminSource = null,
    managed_rotation_admin: ?ManagedRotationAdminSource = null,
    managed_checkpoint_owner: ?ManagedCheckpointOwnerSource = null,
    /// Dedicated bearer token for /admin/v1 operations when public API
    /// authentication is disabled. Admin routes fail closed when neither this
    /// token nor normal authenticated admin identity is available.
    admin_bearer_token: ?[]const u8 = null,
    foreign_registry: ?*const foreign_mod.Registry = null,
    shard_ops: ?raft_mod.ShardOperationAdapter = null,
    shard_db_adapter: ?metadata_mod.ShardDbAdapter = null,
    routed_raft_batch_writer: ?internal_group_operations.RoutedRaftBatchWriter = null,
    graph_upload_journal_readiness: ?internal_group_operations.GraphUploadJournalReadiness = null,
    native_return_source: ?@import("../replication/return_source_control.zig").Port = null,
    quepaxa_successor: ?@import("../replication/quepaxa_successor_control.zig").Port = null,
    native_source_plan_control: ?@import("source_plan_operations.zig").ControlPort = null,
    native_source_plan_observe: ?@import("source_plan_operations.zig").ObservePort = null,
    native_source_scope_control: ?@import("source_scope_control_operations.zig").Port = null,
    native_source_retirement_control: ?@import("source_retirement_operations.zig").Port = null,
    native_source_scope_observe: ?@import("source_scope_operations.zig").Port = null,
    native_source_producer_closure_observe: ?@import("source_producer_closure_operations.zig").Port = null,
    pgwire_replication: ?@import("sql/transport/pgwire.zig").ReplicationFactory = null,
    native_legacy_inventory: ?@import("source_legacy_inventory_operations.zig").Port = null,
    native_legacy_terminal: ?@import("source_legacy_terminal_operations.zig").Port = null,
    native_source_producer_control: ?@import("source_producer_control_operations.zig").Port = null,
    native_source_checkpoint_observe: ?@import("source_checkpoint_operations.zig").Port = null,
    native_source_plan_chunk: ?@import("source_plan_operations.zig").ChunkPort = null,
    native_history_control: ?@import("history_control_operations.zig").Port = null,
    native_history_bootstrap_page: ?@import("history_page_operations.zig").Bootstrap.Port = null,
    native_history_page: ?@import("history_page_operations.zig").Port = null,
    raft_placement: ?@import("../internal/raft_placement.zig").Reader = null,
    native_primary_prepare: ?@import("../metadata/native_primary_readiness.zig").PreparePort = null,
    native_primary_mount: ?@import("../metadata/native_primary_readiness.zig").MountPort = null,
    native_primary_retirement_drain: ?@import("../metadata/native_primary_birth.zig").Retirement.DrainPort = null,
    native_primary_canceled_restore_drain: ?@import("../metadata/native_primary_birth.zig").CanceledRestoreRange.DrainPort = null,
    native_primary_retirement_applied: ?@import("../metadata/native_primary_readiness.zig").RetirementAppliedPort = null,
    native_primary_retirement_fence: ?@import("../metadata/native_primary_readiness.zig").RetirementFencePort = null,
    native_primary_retirement_support: ?@import("../metadata/native_primary_readiness.zig").RetirementSupportPort = null,
    managed_file_offer: ?@import("../metadata/managed_table_file.zig").OfferPort = null,
    managed_cohort_attest: ?@import("../metadata/managed_replica_cohort.zig").AttestationPort = null,
    managed_point_read: ?@import("managed_point_operations.zig").Port = null,
    managed_range_read: ?@import("managed_range_operations.zig").Port = null,
    native_point_read: ?@import("native_point_operations.zig").Port = null,
    native_point_write: ?@import("native_point_operations.zig").WritePort = null,
    native_restore_replay: ?@import("native_restore_replay.zig").Port = null,
    native_restore_completion: ?@import("native_restore_replay.zig").CompletionPort = null,
    native_restore_progress: ?@import("native_restore_replay.zig").ProgressPort = null,
    native_backup: ?@import("native_backup_transfer.zig").Port = null,
    managed_point_write: ?@import("managed_point_operations.zig").WritePort = null,
    native_history_grant: ?@import("history_grant_operations.zig").Port = null,
    native_history_resolution: ?@import("history_resolution_operations.zig").Port = null,
    native_history_decision: ?@import("history_decision_operations.zig").Port = null,
    native_history_owner: ?@import("history_owner_operations.zig").Port = null,
    /// Admission, participant delivery and recovery must route through the
    /// same replication backend, including groups without a Raft leader.
    routed_history_owner: ?@import("history_owner_operations.zig").Port = null,
    routed_completion_recovery: ?@import("completion_recovery.zig").Recovery = null,
    native_split_cut: ?@import("topology_history_operations.zig").Split.Port = null,
    native_merge_cut: ?@import("topology_history_operations.zig").Merge.Port = null,
    native_artifact_history: ?@import("artifact_history_operations.zig").Port = null,
    native_history_publication: ?@import("history_publication_operations.zig").Port = null,
    /// Internal owner discovery and routed history transport; not public feed capability.
    native_history_roots: ?@import("history_roots.zig").Source = null,
    /// Borrowed metadata receipt/topology notification generation. It affects
    /// only scheduling; every resumed owner operation revalidates its fences.
    restore_owner_progress_generation: ?*const std.atomic.Value(u64) = null,
    shard_work_routing: ?@import("../replication/shard_work_routing.zig").Port = null,
    split_cutover_receipt: ?@import("../metadata/quepaxa_split_cutover.zig").Port = null,
    split_import: ?@import("../replication/split_import.zig").Port = null,
    restore_owner: ?@import("restore_owner.zig").Port = null,
    restore_parent_activation: ?@import("restore_parent_activation.zig").Port = null,
    fk_generation_parent: ?@import("relational_fk_generation_publication.zig").Port = null,
    fk_generation_source: ?@import("relational_fk_generation_publication.zig").SourcePort = null,
    fk_initial_child: ?@import("relational_fk_generation_publication.zig").InitialChildPort = null,
    relational_index_claims: ?@import("relational_index/owner_execution.zig").ClaimPort = null,
    relational_index_control: ?@import("relational_index/owner_execution.zig").ControlPort = null,
    schema_validation_preparation: ?@import("schema_validation/preparation.zig").Port = null,
    native_relation_maintenance: ?@import("native_relation_maintenance.zig").Port = null,
    table_retirement_preparation: ?@import("table_retirement_preparation.zig").Port = null,
    row_policy_install: ?@import("row_policy_install.zig").Port = null,
    online_merge_io: ?@import("online_merge_io.zig").Port = null,
    owned_online_merge_io: ?@import("online_merge_io.zig").OwnedPort = null,
    online_merge_write: ?@import("../replication/online_merge_write.zig").Port = null,
    windowed_batch_key_issuer: ?WindowedBatchKeyIssuer = null,
    local_windowed_batch_key_issuer: ?WindowedBatchKeyIssuer = null,
    secret_store: ?*common_secrets.FileStore = null,
    remote_content: ?*const scraping.RemoteContentConfig = null,
    inference_api_key: ?[]const u8 = null,
    extension_package_store_dir: ?[]const u8 = null,
    /// Loaded node config, used by /connections to enumerate configured
    /// providers and object stores. Must outlive the server.
    node_config: ?*const common_config.Config = null,
    /// Lite storage cannot publish the directory snapshot behind a retained
    /// native cut, so its ordered first pages read live state instead.
    native_retained_cuts: bool = true,
    /// Borrowed engine-owned local durability root for standalone/embedded
    /// native lake artifacts. Distributed serving requires storage.artifacts.
    native_lake_artifact_base_dir: ?[]const u8 = null,
    /// Collection uses native metadata leases and the table incarnation's
    /// upload namespace. Legacy unleased generations remain protected.
    lake_artifact_gc_enabled: bool = true,
    lake_artifact_gc_options: ?@import("lake_index_gc.zig").Options = null,
    /// Optional persistent lake cache root. By default use the node's local
    /// storage directory; null without local storage keeps memory-only reads.
    lake_cache_root: ?[]const u8 = null,
    lake_cache_enabled: ?bool = null,
    lake_cache_policy: ?@import("antfly_local_sources").serverless_query_lake_parquet_rowgroup.PersistentObjectRangeCachePolicy = null,
    user_manager: ?*usermgr.UserManager = null,
    session_router: ?table_router.HostedGroupRouter = null,
    /// A scheduling hint only; durable activation/retirement still fences
    /// every transaction. Null preserves standalone maintenance ownership.
    relational_maintenance_leadership: ?@import("group_work_ownership.zig").Source = null,
    /// Global external decisions belong to the metadata leader, independently
    /// of which node leads a particular table's data group.
    prepared_transaction_leadership: ?@import("group_work_ownership.zig").Source = null,
    /// A hosted catalog schedules cluster recovery independently of lease
    /// renewal. Resolve storage workers on its data router, never the SQL
    /// issuer router whose addresses and local node identity can differ.
    catalog_worker_router: ?table_router.HostedGroupRouter = null,
    /// QuePaxa data workers can drive SQL recovery concurrently. Metadata
    /// transitions and native participant receipts fence each recovery step.
    sql_transaction_maintenance_concurrent: bool = false,
    dag_preparation: ?@import("distributed_txn.zig").ExternalDagPreparation = null,
    dag_source_resolver: ?@import("distributed_txn.zig").DagSourceResolver = null,
    prepared_transaction_group_id: u64 = @import("antfly_local_sources").common_group_ids.main_metadata_group_id,
    session_executor: ?http_common.RequestExecutor = null,
    /// Optional externally admitted SQL transport. Its owner is responsible
    /// for bounding the full network task graph independently of the request.
    admitted_sql_peer_executor: ?http_common.RequestExecutor = null,
    sql_peer_transport_config: ?@import("../common/http/io_http_executor.zig").IoHttpExecutorConfig = null,
    session_store: ?*transactions_api.DurableSessionStore = null,
    session_store_path: ?[]const u8 = null,
    session_directory_key: ?@import("antfly_local_sources").common_directory_key.Managed = null,
    /// Keep session persistence independent of workflow stores. Metadata nodes
    /// attach replicated restore persistence after constructing the API owner.
    session_store_path_only: bool = false,
    session_store_scope: transactions_api.SessionStoreScope = .node_local,
    /// The session journal is in the same native metadata writer as catalog
    /// reservations, so the writer can verify the sealed execution plan.
    sql_catalog_session_authority: bool = false,
    session_maintenance_local_only: bool = false,
    /// A catalog issuer without general SQL command authority may only
    /// renew leases and expire sessions while its assignment is ready.
    session_cleanup_generation: ?*const std.atomic.Value(u64) = null,
    publication_capture_driver: ?@import("logical_replication_capture_worker.zig").Driver = null,
    replication_receipt_driver: ?@import("replication_source_apply_attestation.zig").Driver = null,
    replication_snapshot_signer: ?@import("replication_subscription_admission.zig").SnapshotSigningDriver = null,
    hot_standby_admin_executor: ?hot_standby_http_operation.Executor = null,
    /// Dedicated HA administration credential. This is intentionally separate
    /// from native user authentication and other internal admin surfaces.
    hot_standby_admin_bearer_token: ?[]const u8 = null,
    hot_standby_internal_executor: ?hot_standby_http_operation.Executor = null,
    /// When continuous standalone HA is active, only mutations classified as
    /// synchronously replicated may reach their handler. Non-replicated
    /// security, catalog, restore, and workflow state fails closed before any
    /// local side effect.
    hot_standby_failover_safe_mutations_only: bool = false,
    /// True only when the owning runtime has configured fail-closed
    /// synchronous RemoteApply. The route classifier alone cannot establish
    /// the active durability policy.
    hot_standby_remote_apply_mutations_enabled: bool = false,
    hot_standby_catalog_create_enabled: bool = false,
    /// Optional live source supplied by HA-aware runtimes. Static fields above
    /// remain the policy for kernels and tests without a mutable role.
    hot_standby_mutation_policy_source: ?HotStandbyMutationPolicySource = null,
    /// Optional production-neutral durable-join microstep observer. The hook
    /// can coordinate process lifecycle or deterministic faults, but does not
    /// replace the planner, worker protocol, or persistence implementation.
    distributed_join_lifecycle_hook: ?distributed_join.LifecycleHook = null,
    /// Caller-owned runtime store for durable join state. Prefer this in
    /// borrowed-I/O runtimes so job durability stays inside their registered
    /// storage domain instead of opening a native path-backed backend.
    join_job_store: ?*backend_erased.Store = null,
    join_job_store_path: ?[]const u8 = null,
    join_job_lease_ttl_ms: ?u64 = null,
    join_job_retention_ms: ?u64 = null,
    artifact_reprocess_job_store_path: ?[]const u8 = null,
    artifact_reprocess_job_directory: ?artifact_reprocess_jobs.NodeDirectory = null,
    artifact_reprocess_job_retention_ms: ?u64 = null,
    /// Durable research-agent jobs: an engine-owned store (standalone), else
    /// a docstore at this path, else `<session_store_path>.research_jobs`.
    research_job_store: ?*backend_erased.Store = null,
    research_job_store_path: ?[]const u8 = null,
    /// Document metadata uses its own namespace in the existing durable store.
    document_job_store: ?*backend_erased.Store = null,
    document_job_store_path: ?[]const u8 = null,
    document_artifact_store: ?@import("../serverless/artifacts/store.zig").ArtifactStore = null,
    document_artifact_path: ?[]const u8 = null,

    research_job_retention_ms: ?u64 = null,
    repair_job_store_path: ?[]const u8 = null,
    repair_job_store: ?*backend_erased.Store = null,
    repair_job_retention_ms: ?u64 = null,
    /// Engine-owned durable storage for restore jobs. The caller retains
    /// ownership and must keep the store alive until server deinit completes.
    restore_job_store: ?*backend_erased.Store = null,
    /// Engine-owned durable L2 for exact incoming-graph route observations.
    /// The caller retains ownership and must keep the store alive until all
    /// API/read-source caches using it have been deinitialized.
    incoming_graph_route_store: ?*backend_erased.Store = null,
    restore_job_store_path: ?[]const u8 = null,
    restore_execution_guard: ?RestoreExecutionGuard = null,
    /// Portable relational FK restore remains behind distributed-fault
    /// verification. This escape hatch is unavailable in production builds.
    allow_unverified_portable_fk_restore_for_tests: bool = false,
    /// Local scratch root for remote backup upload staging. When omitted, the
    /// configured local storage root (or Lite file directory) is used.
    backup_staging_root: ?[]const u8 = null,
    native_backup_catalog_keyring_file: ?[]const u8 = null,
    /// Trusted signer connections owned by this server's configuration.
    native_backup_manifest_signing: ?@import("native_backup_repository.zig").ManifestSigning = null,
    native_backup_manifest_signer_endpoints: ?*@import("native_backup_repository.zig").HostedSignerConfiguration = null,
    required_native_backup_publication_policy: ?@import("../storage/backup_manifest_attestation.zig").PublicationPolicy = null,
    /// Trusted recovery configuration. Its owner outlives the API server.
    native_restore_manifest_verifier: ?@import("../storage/backup_manifest_attestation.zig").RecoveryPolicy.Verification = null,
    native_restore_keyring_file: ?[]const u8 = null,
    session_ttl_ns: ?u64 = null,
    session_cleanup_interval_ns: ?u64 = null,
    session_owner_lease_ttl_ns: ?u64 = null,
    session_owner_lease_renew_interval_ns: ?u64 = null,
    session_savepoint_limit: ?usize = null,
    session_max_count: ?usize = null,
    session_max_record_bytes: ?usize = null,
    /// Optional node-wide resource owner. The owner must outlive ApiHttpServer.
    /// Cache budgets and concurrency are intentionally not HTTP/API config.
    resource_manager: ?*resource_manager_mod.ResourceManager = null,

    pub const SettingAuthority = struct { secret: []const u8, issuer: []const u8 };

    pub fn sqlSpillRootFromEnv(env: *const std.process.Environ.Map) !?[]const u8 {
        const path = env.get("ANTFLY_SQL_SPILL_DIR") orelse return null;
        if (!std.fs.path.isAbsolute(path)) return error.InvalidSqlSpillDirectory;
        return path;
    }

    pub fn sqlLimits(self: *const ApiHttpServerConfig, limits: @import("antfly_local_sources").sql_runtime.Limits) @import("antfly_local_sources").sql_runtime.Limits {
        var configured = limits;
        if (self.sql_spill_root) |path| configured.spill_root = path;
        return configured;
    }

    pub fn destinationAuthorizer(self: *const ApiHttpServerConfig) stored_destination_authorization.Authorizer {
        var result: stored_destination_authorization.Authorizer = .{ .manager = self.user_manager, .auth_enabled = self.auth_enabled };
        const secret = self.trusted_principal_secret orelse return result;
        const issuer = self.trusted_principal_issuer orelse return result;
        const store = self.secret_store orelse return result;
        if (secret.len >= 32 and issuer.len > 0) result.external = .{ .store = store, .issuer = issuer, .secret = secret };
        return result;
    }

    pub fn effectiveSettingAuthority(self: *const ApiHttpServerConfig) ?SettingAuthority {
        if (self.setting_authority_secret != null or self.setting_authority_issuer != null) {
            const secret = self.setting_authority_secret orelse return null;
            const issuer = self.setting_authority_issuer orelse return null;
            if (secret.len == 0 or issuer.len == 0) return null;
            return .{ .secret = secret, .issuer = issuer };
        }
        const secret = self.trusted_principal_secret orelse return null;
        const issuer = self.trusted_principal_issuer orelse return null;
        if (secret.len == 0 or issuer.len == 0) return null;
        return .{ .secret = secret, .issuer = issuer };
    }

    /// Session RPCs and admitted SQL requests use separate network lanes.
    /// Install the pair together on data and metadata gateways. A supplied
    /// executor or per-lane override stays under the caller's ownership.
    pub fn installSessionTransport(
        self: *ApiHttpServerConfig,
        executor: http_common.RequestExecutor,
        transport: ?@import("../common/http/std_http_executor.zig").StdHttpExecutorConfig,
    ) void {
        if (self.session_executor != null) return;
        self.session_executor = executor;
        if (self.admitted_sql_peer_executor != null or self.sql_peer_transport_config != null) return;
        const peer = transport orelse return;
        var config = @import("../replication/transport/mod.zig").forwardingConfig(peer);
        config.max_response_bytes = if (peer.resolve_before_connect) peer.max_response_bytes else max_sql_response_bytes;
        self.sql_peer_transport_config = config;
    }

    pub fn configureRemoteCatalogPublicationAuthority(self: *ApiHttpServerConfig) void {
        self.catalog_publication_authority_available = self.effectiveSettingAuthority() != null;
    }
};

pub const ManagedRotationAdminSource = struct {
    const wire = @import("../metadata/managed_table_file.zig");

    ptr: *anyopaque,
    begin_fn: Callback(wire.LocalRotationRequest),
    cancel_fn: ?Callback(wire.LocalRotationCancellation) = null,

    // The distributed runtime and HTTP kernel are compiled separately.
    // Zig error ordinals are local to a compilation. Resolve both the
    // response code and the static error name in the callback's owner.
    pub const Result = union(enum) {
        success: wire.Status,
        failure: struct { status: u16, name: []const u8 },
    };

    fn Callback(comptime Input: type) type {
        return *const fn (*anyopaque, std.mem.Allocator, u64, Input, api_operation.RequestContext) Result;
    }

    fn adapt(comptime Input: type, comptime callback: anytype) Callback(Input) {
        return struct {
            fn invoke(ptr: *anyopaque, a: std.mem.Allocator, group: u64, input: Input, context: api_operation.RequestContext) Result {
                const result = callback(ptr, a, group, input, context) catch |err| {
                    const status: u16 = switch (@as(anyerror, err)) {
                        error.StoreRootEnrollmentChanged, error.AppliedSnapshotIndexMismatch => 409,
                        error.UnsupportedOperation, error.ReadUnavailable, error.GenerationDurabilityUncertain, error.TopologyChanged, error.MetadataUnavailable => 503,
                        else => system_catalog.httpStatus(err),
                    };
                    return .{ .failure = .{ .status = status, .name = @errorName(err) } };
                };
                return .{ .success = result };
            }
        }.invoke;
    }

    pub fn bind(ptr: *anyopaque, comptime begin: anytype, comptime cancel: anytype) ManagedRotationAdminSource {
        return .{
            .ptr = ptr,
            .begin_fn = adapt(wire.LocalRotationRequest, begin),
            .cancel_fn = adapt(wire.LocalRotationCancellation, cancel),
        };
    }
};

/// Only a local owner action is exposed. Resolve errors in the callback's
/// compilation unit and pass static public diagnostics across the ABI.
pub const ManagedCheckpointOwnerSource = struct {
    ptr: *anyopaque,
    call_fn: *const fn (*anyopaque, std.mem.Allocator, []const u8, api_operation.RequestContext) Result,

    pub const Result = union(enum) {
        success: []u8,
        failure: struct { status: u16, name: []const u8 },
    };

    fn failure(status: u16) Result {
        return .{ .failure = .{ .status = status, .name = switch (status) {
            400 => "invalid checkpoint owner request",
            403 => "forbidden",
            409 => "checkpoint owner state changed",
            413 => "checkpoint owner request too large",
            else => "checkpoint owner action unavailable",
        } } };
    }

    pub fn bind(ptr: *anyopaque, comptime callback: anytype) ManagedCheckpointOwnerSource {
        return .{ .ptr = ptr, .call_fn = struct {
            fn invoke(raw: *anyopaque, a: std.mem.Allocator, body: []const u8, context: api_operation.RequestContext) Result {
                if (!context.setting_admin) return failure(403);
                const bytes = callback(raw, a, body, context) catch |err| return failure(switch (@as(anyerror, err)) {
                    error.Forbidden => 403,
                    error.InvalidArgument, error.InvalidArguments, error.InvalidCheckpointActivation => 400,
                    error.CheckpointActivationChanged, error.StoreRootEnrollmentChanged, error.TopologyChanged => 409,
                    error.RequestTooLarge => 413,
                    error.UnsupportedOperation, error.ReadUnavailable, error.GenerationDurabilityUncertain, error.MetadataUnavailable => 503,
                    else => system_catalog.httpStatus(err),
                });
                return .{ .success = bytes };
            }
        }.invoke };
    }
};

pub const RaftQuarantineAdminSource = struct {
    ptr: *anyopaque,
    list_fn: *const fn (
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
    ) anyerror![]raft_host.GroupQuarantineStatus,
    resume_fn: *const fn (
        ptr: *anyopaque,
        group_id: u64,
        options: raft_host.ResumeQuarantineOptions,
    ) anyerror!void,

    pub fn list(
        self: RaftQuarantineAdminSource,
        alloc: std.mem.Allocator,
    ) ![]raft_host.GroupQuarantineStatus {
        return try self.list_fn(self.ptr, alloc);
    }

    pub fn resumeGroup(
        self: RaftQuarantineAdminSource,
        group_id: u64,
        options: raft_host.ResumeQuarantineOptions,
    ) !void {
        try self.resume_fn(self.ptr, group_id, options);
    }
};

pub const AuthenticatedRequest = struct {
    authorization: ?[]const u8 = null,
    trusted_principal: ?[]const u8 = null,
};

pub const RequestStats = struct {
    request_count: u64 = 0,
    first_request_started_at_ns: u64 = 0,
    first_request_elapsed_ms: u64 = 0,
    query_embedding_cache: query_embedding_cache.Stats = .{},
    lake_range_cache: @import("antfly_local_sources").serverless_query_lake_serving_cache.Cache.Stats = .{},
    lake_disk_cache: ?@import("antfly_local_sources").serverless_query_lake_parquet_rowgroup.PersistentObjectRangeCacheStats = null,
    lake_query: @import("lake_query_metrics.zig").Stats = .{},
    lake_navigation_warming: @import("lake_index_navigation_warming.zig").Stats = .{},
    incoming_graph_routes: distributed_graph.IncomingSourceGroupCache.Stats = .{},
    inference_cache_budget: cache_budget.CacheBudget.Stats = .{
        .max_bytes = 0,
        .used_bytes = 0,
        .rejected_reservations = 0,
    },
};

pub const PgwireStats = @import("../pgwire/server.zig").Server.Stats;

pub const max_sql_response_bytes = 16 << 20;

pub const AuthenticatedIdentity = struct {
    pub const OAuthPolicy = struct {
        binding: ?@import("identity_store.zig").Binding = null,
        watch: *usermgr.UserManager.MappedWatch,
        manager: *usermgr.UserManager,
        revision: u64,
        expires: i64,
    };

    pub fn oauthCurrent(self: *const AuthenticatedIdentity) bool {
        return oauthPolicyCurrent(self.oauth_policy);
    }

    pub fn localPassword(self: *const AuthenticatedIdentity) bool {
        return self.live_user_manager != null and self.oauth_policy == null and self.gateway_policy == null and
            !self.is_internal_service and std.mem.startsWith(u8, self.credential_principal, "basic:");
    }

    /// Only the request that authenticated this local password may borrow
    /// the admission. Password rotation, role changes and account recreation
    /// all invalidate it under the manager's mutation lock.
    pub fn basicAdmissionCurrent(self: *const AuthenticatedIdentity, server: *const @import("antfly_source_root").antfly_sources.http_server.ApiHttpServer) !bool {
        const manager = self.live_user_manager orelse return false;
        if (manager != server.cfg.user_manager or !server.cfg.auth_enabled or !self.localPassword()) return false;
        const revision = self.admitted_authorization_revision orelse return false;
        const instance = self.user_instance_id orelse return false;
        manager.confirmReadRevision(revision, self.username, instance, self.credential_principal) catch |err| switch (err) {
            error.Forbidden => return false,
            else => return err,
        };
        return true;
    }

    pub fn oauthPolicyCurrent(policy: ?OAuthPolicy) bool {
        const o = policy orelse return true;
        // A managed read may wait for Raft. Check the local policy and
        // expiration again after the wait, without holding the manager lock.
        const clock = @import("antfly_platform").time;
        if (clock.realtimeNs() / std.time.ns_per_s >= o.expires or !o.watch.current()) return false;
        const binding = o.binding orelse return true;
        return binding.current() and o.watch.current() and clock.realtimeNs() / std.time.ns_per_s < o.expires;
    }
    const Destination = struct {
        provider: stored_destination_authorization.External,
        principal: []u8,
        tables: [][]u8,

        pub fn deinit(self: Destination, alloc: std.mem.Allocator) void {
            alloc.free(self.principal);
            freeOwnedStrings(alloc, self.tables);
        }
    };
    pub const CatalogAlias = struct { logical: []u8, physical: []u8 };
    /// Present only for a locally authenticated database user.
    user_instance_id: ?[16]u8 = null,
    username: []u8,
    /// Borrowed from the serving ApiHttpServer. Target-table operations
    /// intersect the request's admitted permission snapshot with this live
    /// policy source so revocation can take effect within a long request.
    live_user_manager: ?*usermgr.UserManager = null,
    /// Capture before local authentication. An ACL or credential change
    /// during a restricted statement invalidates its entire response.
    admitted_authorization_revision: ?u64 = null,
    bound_policy_roles: ?[32]u8 = null,
    catalog_aliases: []CatalogAlias = &.{},
    /// Stable identity of the credential that authenticated this request.
    /// Multiple API keys owned by one user must not become interchangeable
    /// transaction-session capabilities.
    credential_principal: []u8 = &.{},
    // Kept separate from the session credential and unrelated job authority.
    destination: ?Destination = null,

    /// Stable binding for a user token verified against the configured
    /// upstream issuer and signing authority.
    trusted_changefeed_owner: ?[32]u8 = null,
    // Mapped locally after verifying an OAuth token. Never populated from
    // trusted gateway claims, or treated as a native password login.
    oauth_policy: ?OAuthPolicy = null,

    /// Issued only for a tenant audience after verification with the
    /// configured external issuer. Internal credentials never set this.
    gateway_policy: ?struct {
        revision: u64,
        expires: i64,
        write_table: ?u64 = null,
        // Set only on the request's credential after checking the live grant.
        admitted_table: ?u64 = null,
    } = null,
    tenant_session: []u8 = &.{},

    /// True only for an audience-bound node/service credential. A generic
    /// trusted upstream user is deliberately not an internal service.
    is_internal_service: bool = false,
    /// Signed MCP discovery hint, never mutation authority. Every create/restore
    /// invocation still requires an ordinary grant on its concrete target.
    mcp_creation_discovery: bool = false,
    permissions: []usermgr.Permission = &.{},
    row_filter: []usermgr.RowFilterEntry = &.{},
    metadata_json: []u8 = &.{},
    roles: [][]u8 = &.{},

    /// Stored A2A artifacts include hits and model output. Unlike durable
    /// jobs, these tasks live in one process, so also pin the local admission
    /// revision to prevent an old task resurfacing after revoke and regrant.
    pub fn a2aTaskAuthority(self: AuthenticatedIdentity, arena: std.mem.Allocator) ![]const u8 {
        const scope = try agentJobReadScope(arena, self);
        var hash = std.Io.Writer.Hashing(std.crypto.hash.sha2.Sha256).initHasher(std.crypto.hash.sha2.Sha256.init(.{}), &.{});
        try std.json.Stringify.value(.{
            .domain = "antfly:a2a-task:v1",
            .scope = scope,
            .session = self.tenant_session,
            .revision = self.admitted_authorization_revision,
            .oauth_revision = if (self.oauth_policy) |policy| policy.revision else @as(?u64, null),
        }, .{}, &hash.writer);
        return arena.dupe(u8, &std.fmt.bytesToHex(hash.hasher.finalResult(), .lower));
    }

    pub fn bindTenantSession(self: *AuthenticatedIdentity, alloc: std.mem.Allocator) !void {
        const module = usermgr.row_policy_authority.tenant_scope;
        const tenant = module.selected(alloc, self.metadata_json) catch |err| switch (err) {
            error.InvalidTenantClaim => return error.Unauthorized,
            else => return err,
        };
        defer if (tenant) |id| alloc.free(id);
        if (tenant == null and !std.mem.startsWith(u8, self.username, module.prefix)) return;
        const session = module.session(self.credential_principal, self.user_instance_id, tenant orelse "", if (self.gateway_policy) |gateway| gateway.revision else 0);
        self.tenant_session = try alloc.dupe(u8, &session);
    }

    /// Resolve one storage binding before matching logical policy scopes. Keep
    /// this single-hop: a logical table name may itself resemble a storage ID.
    pub fn logicalTableName(self: AuthenticatedIdentity, name: []const u8) []const u8 {
        for (self.catalog_aliases) |alias| {
            if (std.mem.eql(u8, alias.physical, name)) return alias.logical;
        }
        return name;
    }

    pub fn deinit(self: *AuthenticatedIdentity, alloc: std.mem.Allocator) void {
        if (self.oauth_policy) |mapped| mapped.watch.release();
        for (self.catalog_aliases) |alias| {
            alloc.free(alias.logical);
            alloc.free(alias.physical);
        }
        alloc.free(self.catalog_aliases);
        if (self.tenant_session.len > 0) alloc.free(self.tenant_session);
        alloc.free(self.username);
        if (self.credential_principal.len > 0) alloc.free(self.credential_principal);
        if (self.destination) |d| d.deinit(alloc);
        for (self.permissions) |*permission| permission.deinit(alloc);
        if (self.permissions.len > 0) alloc.free(self.permissions);
        for (self.row_filter) |*entry| entry.deinit(alloc);
        if (self.row_filter.len > 0) alloc.free(self.row_filter);
        if (self.metadata_json.len > 0) alloc.free(self.metadata_json);
        for (self.roles) |role| alloc.free(role);
        if (self.roles.len > 0) alloc.free(self.roles);
        self.* = undefined;
    }
};

pub fn agentJobReadScope(a: std.mem.Allocator, identity: AuthenticatedIdentity) ![32]u8 {
    const Order = struct {
        fn permission(_: void, x: usermgr.Permission, y: usermgr.Permission) bool {
            if (x.resource_type != y.resource_type) return @backingInt(x.resource_type) < @backingInt(y.resource_type);
            if (x.type != y.type) return @backingInt(x.type) < @backingInt(y.type);
            if (x.deny_mutation != y.deny_mutation) return x.deny_mutation;
            return std.mem.lessThan(u8, x.resource, y.resource);
        }
        fn filter(_: void, x: usermgr.RowFilterEntry, y: usermgr.RowFilterEntry) bool {
            if (!std.mem.eql(u8, x.table, y.table)) return std.mem.lessThan(u8, x.table, y.table);
            return std.mem.lessThan(u8, x.filter, y.filter);
        }
    };
    const permissions = try a.dupe(usermgr.Permission, identity.permissions);
    defer a.free(permissions);
    const filters = try a.dupe(usermgr.RowFilterEntry, identity.row_filter);
    defer a.free(filters);
    stable_sort.sort(usermgr.Permission, permissions, {}, Order.permission);
    stable_sort.sort(usermgr.RowFilterEntry, filters, {}, Order.filter);
    var output = std.Io.Writer.Hashing(std.crypto.hash.sha2.Sha256).initHasher(std.crypto.hash.sha2.Sha256.init(.{}), &.{});
    try std.json.Stringify.value(.{
        .domain = "antfly:agent-job-read-scope:v1",
        .principal = identity.username,
        .username = identity.username,
        .credential = identity.credential_principal,
        .instance = identity.user_instance_id,
        .trusted_owner = identity.trusted_changefeed_owner,
        .gateway_revision = if (identity.gateway_policy) |policy| policy.revision else @as(?u64, null),
        .internal = identity.is_internal_service,
        .permissions = permissions,
        .filters = filters,
        .roles = try usermgr.UserManager.roleDigest(a, identity.roles),
        .metadata = identity.metadata_json,
    }, .{}, &output.writer);
    return output.hasher.finalResult();
}

pub fn freeOwnedStrings(alloc: std.mem.Allocator, values: []const []const u8) void {
    for (values) |value| alloc.free(@constCast(value));
    if (values.len > 0) alloc.free(@constCast(values));
}

pub fn fetchOAuthKeys(a: std.mem.Allocator, io: std.Io, url: []const u8, ca: ?[]const u8, tls: @import("oauth.zig").JwksTls) ![]const u8 {
    var client = httpx.Client.initWithConfig(a, io, .{
        .tls_key_exchange = switch (tls) {
            .require_hybrid => .require_hybrid,
            .require_mlkem1024 => .require_mlkem1024,
            .require_mlkem1024_mldsa87 => .require_mlkem1024_mldsa87,
        },
        .timeouts = .{ .connect_ms = 3000, .read_ms = 3000, .write_ms = 3000 },
        .retry_policy = .{ .max_retries = 0 },
        .redirect_policy = .{ .follow_redirects = false },
        .max_response_size = 128 * 1024,
        .verify_ssl = true,
        .tls_ca_file = ca,
        .keep_alive = false,
    });
    defer client.deinit();
    var response = try client.request(.GET, url, .{ .timeout_ms = 3000, .follow_redirects = false });
    defer response.deinit();
    if (response.status.code != 200) return error.KeyRefreshUnavailable;
    const body = response.body orelse return error.KeyRefreshUnavailable;
    if (body.len > 128 * 1024) return error.KeyRefreshUnavailable;
    return a.dupe(u8, body);
}

pub const CatalogWait = @import("../metadata/catalog_convergence.zig").Request;
pub const public_api_max_request_body_bytes = @import("antfly_public_limits").max_request_body_bytes;
/// After durable registration, SQL session enrollment can still run catalog
/// work on the HTTP/1 connection or HTTP/2 request worker.
pub const public_api_handler_stack_size = @import("antfly_local_sources").runtime_thread_config.catalog_stack_size;
pub const trusted_principal_header = "X-Antfly-Trusted-Principal";
