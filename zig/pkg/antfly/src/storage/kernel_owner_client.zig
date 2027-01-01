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

//! Typed consumer for the compiled storage owner. It intentionally imports
//! only the ABI contract, never DB, LSM, indexes, or storage implementation.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const abi = @import("kernel_owner_abi");
const admission_policy = @import("antfly_local_sources").storage_db_types.mutation_admission;
const error_identity = @import("kernel_error_identity");
const maintenance = @import("antfly_local_sources").storage_maintenance;
const system_store_client = @import("kernel_system_store_client.zig");
const kernel_runtime_services = @import("kernel_runtime_services.zig");
const scraping = @import("antfly_scraping");
const common_config = @import("antfly_local_sources").common_config;

pub const LocalTransitionAction = abi.LocalTransitionAction;
pub const LocalTransitionPhase = abi.LocalTransitionPhase;
pub const LocalTransitionResultKind = abi.LocalTransitionResultKind;
pub const LocalTransitionRequest = abi.LocalTransitionRequest;
pub const LocalTransitionResult = abi.LocalTransitionResult;
pub const ContextResourceBudgetStats = abi.ContextResourceBudgetStats;
pub const ContextMetricsResult = abi.ContextMetricsResult;
pub const AggregationHit = abi.AggregationHit;
pub const AggregationRequest = abi.AggregationRequest;
pub const singleNamespaceStore = system_store_client.singleNamespaceStore;

pub const Context = struct {
    handle: ?*anyopaque = null,

    pub fn reclaimBackupPinJson(self: *Context, request: abi.BackupPinReclaimRequest) !Response {
        try self.ensure();
        var response: Response = .{};
        try statusToError(abi.antfly_storage_backup_pin_reclaim_json(self.handle, &request, &response.buffer));
        return response;
    }

    pub fn ensure(self: *Context) !void {
        return try self.ensureWith(.{});
    }

    pub fn ensureWith(self: *Context, request: abi.ContextRequest) !void {
        if (self.handle != null) return;
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_storage_context_create(&request, &handle));
        self.handle = handle orelse return error.StorageKernelFailure;
    }

    pub fn ensureWithRuntime(self: *Context, request: @import("kernel_runtime_services.zig").Request) !void {
        if (self.handle != null) return;
        var handle: ?*anyopaque = null;
        try statusToError(@import("kernel_runtime_services.zig").antfly_storage_context_create_with_runtime(&request, &handle));
        self.handle = handle orelse return error.StorageKernelFailure;
    }

    pub fn attachCheckpointRelay(self: Context, target: *anyopaque, wake: *const fn (*anyopaque) callconv(.c) void) !void {
        try statusToError(abi.antfly_storage_context_checkpoint_relay(self.handle, target, wake));
    }

    pub fn detachCheckpointRelay(self: Context, target: *anyopaque) void {
        if (abi.antfly_storage_context_checkpoint_relay(self.handle, target, null) != .ok)
            @panic("storage checkpoint relay lifetime mismatch");
    }

    pub fn trimDuringQueries(self: Context) u64 {
        return abi.antfly_storage_context_trim_during_queries(self.handle);
    }

    pub fn stopPhysicalMaintenance(self: Context) void {
        abi.antfly_storage_context_stop_physical_maintenance(self.handle);
    }

    pub fn deinit(self: *Context) void {
        const status = abi.antfly_storage_context_destroy(self.handle);
        std.debug.assert(status == .ok);
        self.* = .{};
    }

    pub fn attachInferenceProvider(self: *Context, inference_handle: *anyopaque) !void {
        try self.ensure();
        try statusToError(abi.antfly_storage_context_attach_inference_provider(
            self.handle,
            inference_handle,
        ));
    }

    pub fn configureSecrets(self: *Context, store: ?*anyopaque) !void {
        try self.ensure();
        try statusToError(abi.antfly_storage_context_configure_secrets(self.handle, store));
    }

    pub fn configureTableDirectoryKeys(handle: ?*anyopaque, root: []const u8, keyring: []const u8) !void {
        try statusToError(abi.antfly_storage_context_configure_table_directory_keys(handle, .fromSlice(root), .fromSlice(keyring)));
    }
    pub fn configureRaftTableDirectoryKeys(handle: ?*anyopaque, root: []const u8, keyring: []const u8) !void {
        try statusToError(abi.antfly_storage_context_configure_raft_table_directory_keys(handle, .fromSlice(root), .fromSlice(keyring)));
    }
    /// Node-level default inference endpoint and unresolved credential
    /// reference for storage-owned enrichment.
    pub fn configureInferenceDefaults(self: *Context, api_url: ?[]const u8, api_key: ?[]const u8) !void {
        try self.ensure();
        try statusToError(abi.antfly_storage_context_configure_inference_defaults(
            self.handle,
            .fromSlice(api_url orelse ""),
            .fromSlice(api_key orelse ""),
        ));
    }

    /// Borrow the immutable node registry until this storage context and
    /// all of its owners close.
    pub fn configureInferenceConnections(self: *Context, connections: ?*const common_config.Config.ConnectionsConfig) !void {
        try self.ensure();
        try statusToError(abi.antfly_storage_context_configure_inference_connections(self.handle, connections));
    }

    pub fn configureNativeQueries(self: *Context, setup: []const u8) !void {
        try self.ensure();
        try statusToError(abi.antfly_storage_context_configure_native_queries(self.handle, .fromSlice(setup)));
    }

    /// Keep the remote-content publisher live across the compiled owner boundary.
    /// Immutable publishers supply Snapshot.revision for allocation-free warm
    /// acquisitions. Mutable configs without an identity must serialize/hash on
    /// every acquisition to detect edits; never invent a fixed revision for them.
    pub fn configureRemoteContent(self: *Context, config: ?*const scraping.RemoteContentConfig) !void {
        const remote = config orelse return self.configureRemoteContentSecurity("");
        const Adapter = struct {
            fn acquire(raw: *anyopaque, out: *abi.OwnedBytes) callconv(.c) abi.Status {
                const facade: *const scraping.RemoteContentConfig = @ptrCast(@alignCast(raw));
                const bytes = common_config.remoteContentSnapshotJsonAlloc(std.heap.smp_allocator, facade) catch |err| return switch (err) {
                    error.OutOfMemory => .out_of_memory,
                    error.Timeout => .timeout,
                    error.Canceled => .cancelled,
                    else => .resource_temporarily_unavailable,
                };
                out.* = .{ .ptr = bytes.ptr, .len = bytes.len };
                return .ok;
            }
            fn release(_: *anyopaque, bytes: abi.OwnedBytes) callconv(.c) void {
                std.heap.smp_allocator.free(bytes.slice());
            }
            fn probe(raw: *anyopaque, out: *kernel_runtime_services.CachedRemoteContentSource.Revision) callconv(.c) abi.Status {
                const facade: *const scraping.RemoteContentConfig = @ptrCast(@alignCast(raw));
                var snapshot = facade.acquire() catch |err| return switch (err) {
                    error.OutOfMemory => .out_of_memory,
                    error.Timeout => .timeout,
                    error.Canceled => .cancelled,
                    else => .resource_temporarily_unavailable,
                };
                defer snapshot.deinit();
                out.* = .{};
                if (snapshot.revision) |revision| out.* = .{ .value = revision, .known = 1 };
                return .ok;
            }
            fn acquireIfChanged(raw: *anyopaque, previous: ?*const [32]u8, out: *kernel_runtime_services.CachedRemoteContentSource.Update) callconv(.c) abi.Status {
                const facade: *const scraping.RemoteContentConfig = @ptrCast(@alignCast(raw));
                const update = common_config.remoteContentSnapshotUpdateAlloc(std.heap.smp_allocator, facade, previous) catch |err| return switch (err) {
                    error.OutOfMemory => .out_of_memory,
                    error.Timeout => .timeout,
                    error.Canceled => .cancelled,
                    else => .resource_temporarily_unavailable,
                };
                out.* = .{ .revision = update.revision };
                if (update.json) |bytes| out.bytes = .{ .ptr = bytes.ptr, .len = bytes.len };
                return .ok;
            }
        };
        const source = kernel_runtime_services.CachedRemoteContentSource{
            .source = .{ .version = 3, .context = @ptrCast(@constCast(remote)), .acquire = Adapter.acquire, .release = Adapter.release },
            .probe = Adapter.probe,
            .acquire_if_changed = Adapter.acquireIfChanged,
        };
        try self.ensure();
        try statusToError(kernel_runtime_services.antfly_storage_context_configure_remote_content_source(self.handle, &source.source));
    }

    pub fn configureRemoteContentSecurity(self: *Context, security_json: []const u8) !void {
        try self.ensure();
        try statusToError(abi.antfly_storage_context_configure_remote_content_security(
            self.handle,
            .fromSlice(security_json),
        ));
    }

    pub fn metrics(self: *Context) !abi.ContextMetricsResult {
        try self.ensure();
        var result: abi.ContextMetricsResult = .{};
        try statusToError(abi.antfly_storage_context_metrics(self.handle, &result));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        return result;
    }

    pub fn relationLifetime(self: *Context, action: abi.RelationLifetimeContextAction, execution_instance: [16]u8) !abi.RelationLifetimeContextResult {
        try self.ensure();
        var result: abi.RelationLifetimeContextResult = .{};
        try statusToError(abi.antfly_storage_context_relation_lifetime(self.handle, &.{ .action = action, .execution_instance = execution_instance }, &result));
        if (result.version != abi.abi_version or !std.mem.eql(u8, &execution_instance, &result.execution_instance)) return error.InvalidAbiVersion;
        return result;
    }

    pub fn pipelineMetricsJson(self: *Context) !Response {
        try self.ensure();
        var response: Response = .{};
        try statusToError(abi.antfly_storage_context_pipeline_metrics_json(self.handle, 1, &response.buffer));
        return response;
    }

    pub fn invalidateCaches(self: *Context) !void {
        try self.ensure();
        try statusToError(abi.antfly_storage_context_invalidate_caches(self.handle));
    }

    pub fn systemStore(
        self: *Context,
        allocator: std.mem.Allocator,
        namespace: []const u8,
    ) !@import("antfly_local_sources").storage_backend_erased.Store {
        try self.ensure();
        return try system_store_client.open(allocator, self.handle, namespace);
    }

    pub fn liteAdoptionProbe(self: *Context) !abi.LiteAdoptionProbeResult {
        var result: abi.LiteAdoptionProbeResult = .{};
        try statusToError(abi.antfly_storage_context_lite_adoption_probe(self.handle, &result));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        return result;
    }

    pub fn liteAdoptAndVerify(self: *Context, request: abi.LiteAdoptionRequest) !void {
        try statusToError(abi.antfly_storage_context_lite_adopt_and_verify(self.handle, &request));
    }

    pub fn liteMarkStandalone(self: *Context) !void {
        try statusToError(abi.antfly_storage_context_lite_mark_standalone(self.handle));
    }

    pub fn maintenanceSource(self: *Context) maintenance.Source {
        return .{ .ptr = self, .vtable = &.{
            .status = contextMaintenanceStatus,
            .run = contextMaintenanceRun,
        } };
    }

    fn contextMaintenanceStatus(ptr: *anyopaque) maintenance.Status {
        const self: *Context = @ptrCast(@alignCast(ptr));
        var result: abi.ContextMaintenanceStatus = .{};
        statusToError(abi.antfly_storage_context_maintenance_status(self.handle, &result)) catch
            return .{ .engine = "kernel", .maintenance = .{} };
        return .{
            .engine = result.engine.slice(),
            .format = if (result.format.len == 0) null else result.format.slice(),
            .fsync = if (result.has_fsync != 0) result.fsync != 0 else null,
            .maintenance = .{
                .check = result.check != 0,
                .compact = result.compact != 0,
                .vacuum = result.vacuum != 0,
                .online = result.online != 0,
                .asynchronous = result.asynchronous != 0,
            },
        };
    }

    fn contextMaintenanceRun(
        ptr: *anyopaque,
        operation: maintenance.Operation,
        cancel: *const maintenance.CancelToken,
    ) !maintenance.Result {
        const self: *Context = @ptrCast(@alignCast(ptr));
        var result: abi.ContextMaintenanceResult = .{};
        try statusToError(abi.antfly_storage_context_maintenance_run(self.handle, &.{
            .operation = switch (operation) {
                .check => .check,
                .compact => .compact,
                .vacuum => .vacuum,
            },
            .cancel_token = cancel,
        }, &result));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        return .{
            .valid = if (result.has_valid != 0) result.valid != 0 else null,
            .issue = if (result.issue.len == 0) null else result.issue.slice(),
            .file_size = if (result.present_mask & (1 << 0) != 0) result.file_size else null,
            .valid_prefix_size = if (result.present_mask & (1 << 1) != 0) result.valid_prefix_size else null,
            .reclaimable_bytes = if (result.present_mask & (1 << 2) != 0) result.reclaimable_bytes else null,
            .before_size = if (result.present_mask & (1 << 3) != 0) result.before_size else null,
            .after_size = if (result.present_mask & (1 << 4) != 0) result.after_size else null,
            .reclaimed_bytes = if (result.present_mask & (1 << 5) != 0) result.reclaimed_bytes else null,
            .live_file_count = if (result.present_mask & (1 << 6) != 0) result.live_file_count else null,
            .live_bytes = if (result.present_mask & (1 << 7) != 0) result.live_bytes else null,
        };
    }
};

pub const Response = struct {
    buffer: abi.OwnedBytes = .{},

    pub fn bytes(self: Response) []const u8 {
        return self.buffer.slice();
    }

    pub fn deinit(self: *Response) void {
        abi.antfly_storage_owner_buffer_destroy(&self.buffer);
        self.* = undefined;
    }
};

pub const QueryResponse = @import("local_query_client").OwnedQueryResponse;

pub const VersionedResponse = struct {
    response: abi.VersionedOwnedBytes = .{},

    pub fn bytes(self: VersionedResponse) []const u8 {
        return self.response.buffer.slice();
    }

    pub fn version(self: VersionedResponse) u64 {
        return self.response.version;
    }

    pub fn expectedContentDigest(self: VersionedResponse) ?[32]u8 {
        return if (self.response.has_expected_content_digest != 0) self.response.expected_content_digest else null;
    }

    pub fn deinit(self: *VersionedResponse) void {
        abi.antfly_storage_owner_buffer_destroy(&self.response.buffer);
        self.* = undefined;
    }
};

fn hotStandbySeedRequest(operation: abi.HASeedOperation, request_json: []const u8) abi.HASeedJsonRequest {
    return .{
        .operation = operation,
        .request_json = .fromSlice(request_json),
    };
}

pub fn hotStandbySeedActivate(request_json: []const u8) !Response {
    var response: Response = .{};
    var failure: abi.FailureIdentity = .{};
    const status = abi.antfly_storage_hot_standby_seed_activate_json(
        &hotStandbySeedRequest(.activate, request_json),
        &response.buffer,
        &failure,
    );
    try acceptStorageOwnerFailure(status, failure, "HA seed activation");
    return response;
}

pub fn hotStandbySeedValidateActivatedGeneration(request_json: []const u8) !u64 {
    var result: abi.HASeedValidationResult = .{};
    var failure: abi.FailureIdentity = .{};
    const status = abi.antfly_storage_hot_standby_seed_validate_json(
        &hotStandbySeedRequest(.validate_activated_generation, request_json),
        &result,
        &failure,
    );
    try acceptStorageOwnerFailure(status, failure, "HA seed startup validation");
    if (result.version != abi.abi_version or result._reserved0 != 0)
        return error.InvalidAbiVersion;
    return result.checkpoint_lsn;
}

pub fn hotStandbySeedPruneActivatedGenerations(request_json: []const u8) !Response {
    var response: Response = .{};
    var failure: abi.FailureIdentity = .{};
    const status = abi.antfly_storage_hot_standby_seed_prune_json(
        &hotStandbySeedRequest(.prune_activated_generations, request_json),
        &response.buffer,
        &failure,
    );
    try acceptStorageOwnerFailure(status, failure, "HA seed generation prune");
    return response;
}

pub fn aggregate(request: AggregationRequest) !Response {
    var response: Response = .{};
    var failure: abi.FailureIdentity = .{};
    const status = abi.antfly_storage_aggregate_json(&request, &response.buffer, &failure);
    try acceptStorageOwnerFailure(status, failure, "storage-owner aggregation");
    return response;
}

/// Owned by a control worker and destroyed there before the borrowed Owner is
/// closed. The provider pins the exact physical owner; apply never destroys
/// retained buffers, reparses the command or rebinds its committed entry.
pub const RaftSchemaPreparation = struct {
    handle: ?*anyopaque,
    owner: ?*anyopaque,
    term: u64,
    index: u64,
    root_generation: u64,
    physical_root_incarnation: u128,

    pub fn apply(self: *RaftSchemaPreparation, options: Owner.QueryOptions) !void {
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_apply_prepared_raft_schema_control(self.owner, &.{
            .prepared = self.handle,
            .term = self.term,
            .index = self.index,
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftSchemaOwnerPreparedApplyRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "prepared Raft schema owner control");
    }

    pub fn deinit(self: *RaftSchemaPreparation) void {
        abi.antfly_storage_owner_destroy_raft_schema_preparation(self.handle);
        self.handle = null;
    }
};

pub const Owner = struct {
    handle: ?*anyopaque,

    /// Caller owns the Raft completion fence until capture returns. Ownership
    /// transfers only when PreparedSnapshot.attachNative succeeds.
    pub fn captureNativeRaftSnapshot(self: *Owner, group_id: u64, through_index: u64) !NativeSnapshotCapture {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_storage_owner_snapshot_capture(self.handle, group_id, through_index, &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    pub fn restoreControlJson(self: *Owner, request: abi.RestoreOwnerControlRequest) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_restore_control_json(self.handle, &request, &response.buffer));
        return response;
    }

    pub fn open(request: abi.OpenRequest) !Owner {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_storage_owner_open(&request, &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    pub fn openNativePrimary(request: abi.NativePrimaryOpenRequest) !Owner {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_native_primary_open(&request, &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    /// Runs one complete local split/merge phase while both opaque owners are
    /// borrowed by the caller. `apply_store` is optional; a null handle asks
    /// the provider to open the phase-local projection store itself.
    pub fn localTransition(
        self: *Owner,
        secondary: *Owner,
        apply_store: ?*anyopaque,
        request: abi.LocalTransitionRequest,
    ) !abi.LocalTransitionResult {
        var result: abi.LocalTransitionResult = .{};
        try statusToError(abi.antfly_storage_owner_local_transition(
            self.handle,
            secondary.handle,
            apply_store,
            &request,
            &result,
        ));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        return result;
    }

    pub fn deinit(self: *Owner) void {
        abi.antfly_storage_owner_close(self.handle);
        self.* = undefined;
    }

    pub fn deinitFallible(self: *Owner) !void {
        const status = abi.antfly_storage_owner_close_fallible(self.handle);
        try statusToError(status);
        self.* = undefined;
    }

    pub fn configure(
        self: *Owner,
        table_name: []const u8,
        schema_json: []const u8,
        indexes_json: []const u8,
    ) !void {
        try statusToError(abi.antfly_storage_owner_configure(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .schema_json = .fromSlice(schema_json),
            .indexes_json = .fromSlice(indexes_json),
        }));
    }

    pub fn reconcile(
        self: *Owner,
        table_name: []const u8,
        schema_json: []const u8,
        indexes_json: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
    ) !abi.ReconcileResult {
        return self.reconcileControlled(table_name, schema_json, indexes_json, target_index_name, advance_index_repair, .{});
    }

    pub fn reconcileWithPublication(
        self: *Owner,
        table_name: []const u8,
        schema_json: []const u8,
        indexes_json: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
        publication: abi.RepairControls,
    ) !abi.ReconcileResult {
        return self.reconcileWithControls(table_name, schema_json, indexes_json, target_index_name, advance_index_repair, publication, true);
    }

    pub fn reconcileControlled(
        self: *Owner,
        table_name: []const u8,
        schema_json: []const u8,
        indexes_json: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
        controls: abi.RepairControls,
    ) !abi.ReconcileResult {
        return self.reconcileWithControls(table_name, schema_json, indexes_json, target_index_name, advance_index_repair, controls, false);
    }

    fn reconcileWithControls(
        self: *Owner,
        table_name: []const u8,
        schema_json: []const u8,
        indexes_json: []const u8,
        target_index_name: ?[]const u8,
        advance_index_repair: bool,
        controls: abi.RepairControls,
        staged_publication: bool,
    ) !abi.ReconcileResult {
        var result: abi.ReconcileResult = .{};
        try statusToError(abi.antfly_storage_owner_reconcile(self.handle, &.{
            .version = if (staged_publication) abi.staged_reconcile_version else abi.abi_version,
            .advance_index_repair = @intFromBool(advance_index_repair),
            .table_name = .fromSlice(table_name),
            .schema_json = .fromSlice(schema_json),
            .indexes_json = .fromSlice(indexes_json),
            .target_index_name = .fromSlice(target_index_name orelse ""),
            .repair_controls = controls,
        }, &result));
        if (result.version != abi.abi_version) return error.InvalidAbi;
        return result;
    }

    pub fn prepareEnrichments(self: *Owner, table_name: []const u8, request_json: []const u8, deadline: ?u64, cancellation: @import("antfly_cancellation").CancellationToken) !Response {
        var token = cancellation;
        var response = Response{};
        try statusToError(abi.antfly_storage_owner_prepare_enrichments(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(request_json), .execution_deadline_ns = deadline orelse 0, .has_execution_deadline = @intFromBool(deadline != null), .cancellation_ctx = &token, .cancellation_fn = checkCancellation }, &response.buffer));
        return response;
    }

    pub fn preflightWriteAdmission(self: *Owner, table_name: []const u8) !void {
        _ = try self.preflightWriteAdmissionJson(table_name, "");
    }

    pub fn preflightWriteAdmissionJson(self: *Owner, table_name: []const u8, request_json: []const u8) !bool {
        return (try self.writeAdmissionFlags(table_name, request_json, false)) & abi.write_admission_has_groups != 0;
    }

    pub fn preflightPlanAdmission(self: *Owner, table_name: []const u8, authority: @import("antfly_local_sources").storage_db_artifact_publication.Authority) !void {
        var buffer: [512]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);
        try std.json.Stringify.value(authority, .{}, &writer);
        var flags: u8 = 0;
        try statusToError(abi.antfly_storage_owner_preflight_write_admission(self.handle, &.{
            .version = abi.plan_admission_version,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(writer.buffered()),
        }, &flags));
    }

    /// Whether the table's enrichments map document fields to seeds, so a
    /// write may carry seeds without `_artifacts`/`_chunks` (#1791).
    pub fn hasSeedMappings(self: *Owner, table_name: []const u8) !bool {
        return (try self.writeAdmissionFlags(table_name, "", false)) & abi.write_admission_has_seed_mappings != 0;
    }

    /// Run on the proposing owner before the row is ordered or prepared.
    pub fn preflightDocumentAdmission(self: *Owner, table_name: []const u8) !bool {
        return (try self.writeAdmissionFlags(table_name, "", true)) & abi.write_admission_has_groups != 0;
    }

    fn writeAdmissionFlags(self: *Owner, table_name: []const u8, request_json: []const u8, document_input: bool) !u8 {
        var flags: u8 = 0;
        try statusToError(abi.antfly_storage_owner_preflight_write_admission(self.handle, &.{
            .document_input = @intFromBool(document_input),
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(request_json),
        }, &flags));
        return flags;
    }

    /// Reconstruction uses a shared generation lease. Configuration is a
    /// separate exclusive operation and cannot change under this invocation.
    pub fn inspectConfigured(self: *Owner, table_name: []const u8, schema_json: []const u8) !?abi.ReconcileResult {
        var result: abi.ReconcileResult = .{};
        const status = abi.antfly_storage_owner_reconcile(self.handle, &.{
            .version = abi.inspect_reconcile_version,
            .repair_only = 1,
            .table_name = .fromSlice(table_name),
            .schema_json = .fromSlice(schema_json),
        }, &result);
        // A kernel without shared inspection needs a structural turn. A
        // transient busy result would retry this unsupported call forever.
        if (status == .invalid_abi) return null;
        try statusToError(status);
        if (result.version != abi.abi_version) return error.InvalidAbi;
        return result;
    }

    pub fn repairIndex(self: *Owner, table_name: []const u8, target_index_name: ?[]const u8, controls: abi.RepairControls) !abi.ReconcileResult {
        return self.repairIndexVersion(table_name, target_index_name, controls, abi.abi_version);
    }

    pub fn repairBackupProjection(self: *Owner, table_name: []const u8, target_index_name: ?[]const u8, controls: abi.RepairControls) !abi.ReconcileResult {
        var local = controls;
        local.replica_local_only = 1;
        return self.repairIndexVersion(table_name, target_index_name, local, abi.backup_repair_version);
    }

    fn repairIndexVersion(self: *Owner, table_name: []const u8, target_index_name: ?[]const u8, controls: abi.RepairControls, version: u32) !abi.ReconcileResult {
        var result: abi.ReconcileResult = .{};
        try statusToError(abi.antfly_storage_owner_reconcile(self.handle, &.{
            .version = version,
            .advance_index_repair = 1,
            .repair_only = 1,
            .table_name = .fromSlice(table_name),
            .target_index_name = .fromSlice(target_index_name orelse ""),
            .repair_controls = controls,
        }, &result));
        if (result.version != abi.abi_version) return error.InvalidAbi;
        return result;
    }

    pub fn findMedianKey(self: *Owner, table_name: []const u8) !?Response {
        var response: Response = .{};
        const status = abi.antfly_storage_owner_find_median_key(self.handle, &.{
            .table_name = .fromSlice(table_name),
        }, &response.buffer);
        if (status == .not_found) return null;
        try statusToError(status);
        return response;
    }

    pub fn beginBulkIngest(self: *Owner, table_name: []const u8) !void {
        try statusToError(abi.antfly_storage_owner_bulk_begin(self.handle, &.{
            .table_name = .fromSlice(table_name),
        }));
    }

    pub fn finishBulkIngest(self: *Owner, request: *const abi.BulkFinishRequest) !void {
        try statusToError(self.finishBulkIngestStatus(request));
    }

    /// Raw status is exposed only for a synchronous consumer adapter that owns
    /// callback error state. It must inspect that state before translating the
    /// provider status so the unwind sentinel cannot replace the exact
    /// callback-originated error.
    pub fn finishBulkIngestStatus(self: *Owner, request: *const abi.BulkFinishRequest) abi.Status {
        return abi.antfly_storage_owner_bulk_finish(self.handle, request);
    }

    pub fn abortBulkIngest(self: *Owner, table_name: []const u8) !void {
        try statusToError(abi.antfly_storage_owner_bulk_abort(self.handle, &.{
            .table_name = .fromSlice(table_name),
        }));
    }

    /// Private fixed observation on an authenticated retained native scope.
    /// Public lookup JSON intentionally cannot carry the internal read grant.
    pub fn nativeRetirementStatusJson(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").storage_db_relational_transition_contract.NativeRetirementStatusRequest) !Response {
        try request.validate();
        const contract = @import("antfly_local_sources").storage_db_relational_transition_contract;
        const body = try std.json.Stringify.valueAlloc(alloc, contract.Request{ .native_retirement_status = request }, .{});
        defer alloc.free(body);
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_relational_transition_read(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(body) }, &response.buffer));
        return response;
    }

    pub fn nativeRelationBinding(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8) !@import("antfly_local_sources").common_topology_records.RelationPersistence.NativeBinding {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_relational_transition_read(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice("{\"sql_relation_binding\":{}}") }, &response.buffer));
        defer response.deinit();
        var parsed = try record_reader.parseFromSlice(@import("antfly_local_sources").common_topology_records.RelationPersistence.NativeBinding, alloc, response.bytes(), .{});
        defer parsed.deinit();
        try parsed.value.validate();
        return parsed.value;
    }

    pub fn batchJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        return try self.batchJsonWithDocumentChildRangeDispatcher(
            table_name,
            request_json,
            null,
            null,
        );
    }

    /// Experimental ordinary-document path. All input buffers are borrowed
    /// until this synchronous call returns; no generic DB types cross the ABI.
    pub fn batchBorrowedDocuments(self: *Owner, request: abi.BorrowedDocumentBatchRequest) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_batch_borrowed_documents(self.handle, &request, &response.buffer, &failure);
        errdefer response.deinit();
        try error_identity.validateFailureEnvelope(status, &failure, abi.abi_version);
        try statusToError(status);
        return response;
    }

    pub fn batchJsonWithDocumentChildRangeDispatcher(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
        dispatch_ctx: ?*anyopaque,
        dispatch_fn: ?abi.DocumentChildRangeDispatchFn,
    ) !Response {
        return self.applyDocumentBatch(table_name, request_json, dispatch_ctx, dispatch_fn, null, false, .none);
    }

    fn checkCancellation(ptr: ?*anyopaque) callconv(.c) u8 {
        const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
        return @intFromBool(token.isCancelled());
    }

    pub fn applyDocumentBatch(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
        dispatch_ctx: ?*anyopaque,
        dispatch_fn: ?abi.DocumentChildRangeDispatchFn,
        receipt: ?*const abi.StatementAtRaftEntryRequest.ClientReceipt,
        receipt_only: bool,
        cancellation: @import("antfly_cancellation").CancellationToken,
    ) !Response {
        var token = cancellation;
        var response: Response = .{};
        if ((dispatch_ctx == null) != (dispatch_fn == null)) return error.InvalidArgument;
        try statusToError(abi.antfly_storage_owner_batch_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
                .document_child_range_dispatch_ctx = dispatch_ctx,
                .document_child_range_dispatch_fn = dispatch_fn,
                .client = receipt,
                .receipt_only = @intFromBool(receipt_only),
                .cancellation_ctx = if (token.ptr == null) null else &token,
                .cancellation_fn = if (token.ptr == null) null else checkCancellation,
            },
            &response.buffer,
        ));
        return response;
    }

    pub fn replicatedBatchJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_replicated_batch_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
            },
            &response.buffer,
        ));
        return response;
    }

    pub fn timestampedBatchAtRaftEntry(self: *Owner, table: []const u8, batch_json: []const u8, term: u64, index: u64, committed_at_ns: i64) !void {
        try statusToError(abi.antfly_storage_owner_timestamped_batch_at_raft_entry(self.handle, &.{
            .entry = .{ .table_name = .fromSlice(table), .request_json = .fromSlice(batch_json), .raft_term = term, .raft_index = index },
            .committed_at_ns = committed_at_ns,
        }));
    }

    /// Borrow only while holding the descriptor lease. Never substitute a
    /// freshly probed physical domain for the one in the installation plan.
    pub const Timeline = struct {
        const visibility = @import("antfly_local_sources").storage_db_apply_receipts.visibility;
        const Instant = @FieldType(visibility.Progress, "closed");
        owner: *Owner,
        table: []const u8,
        group: u64,
        binding: visibility.Binding,

        fn decodeBinding(result: abi.StatementProgressResult) visibility.Binding {
            return .{ .root = std.mem.readInt(u128, &result.root, .big), .namespace = .{ .table_id = result.table_id, .shard_id = result.shard_id, .range_id = result.range_id } };
        }

        fn read(self: Timeline, req: abi.StatementProgressRequest) !visibility.TimelineProbe {
            var result: abi.StatementProgressResult = .{};
            try statusToError(abi.antfly_storage_owner_statement_progress(self.owner.handle, &req, &result));
            return self.decodeProgress(req, result);
        }

        pub fn drainedParent(self: Timeline, lineage: [16]u8, bounds: [32]u8) !visibility.Progress {
            const req: abi.StatementProgressRequest = .{ .operation = .probe, .bounds = bounds, .lineage = lineage, .domain = self.binding.domain() orelse return error.InvalidTimelineOwner, .table_name = .fromSlice(self.table), .group_id = self.group };
            return self.parentProgress(req);
        }

        /// Only ordered history controls may request the sealed head. The
        /// proposal and state machine both verify the specific command.
        pub fn probeHistory(self: Timeline, lineage: [16]u8) !visibility.TimelineProbe {
            const req: abi.StatementProgressRequest = .{
                .operation = .history_probe,
                .table_name = .fromSlice(self.table),
                .group_id = self.group,
                .lineage = lineage,
                .domain = self.binding.domain() orelse return error.InvalidTimelineOwner,
            };
            return .{ .binding = self.binding, .progress = try self.parentProgress(req) };
        }

        fn parentProgress(self: Timeline, req: abi.StatementProgressRequest) !visibility.Progress {
            var result: abi.StatementParentResult = .{};
            try statusToError(abi.antfly_storage_owner_statement_parent(self.owner.handle, &req, &result));
            var point = (try self.decodeProgress(req, result.progress)).progress;
            const draining = !std.mem.allEqual(u8, &result.drain, 0);
            if (draining or !std.mem.allEqual(u8, &result.plan, 0) or !std.mem.allEqual(u8, &result.bounds, 0) or !std.mem.allEqual(u8, &result.copy, 0)) {
                const seal = visibility.SourceSeal{
                    .plan = result.plan,
                    .bounds = result.bounds,
                    .copy = result.copy,
                    .drain = if (draining) .decode(&result.drain) else null,
                };
                try seal.validate();
                if (req.operation != .history_probe and !std.meta.eql(seal.bounds, req.bounds)) return error.InvalidTimelineOwner;
                point.seal = seal;
            }
            return point;
        }

        fn decodeProgress(self: Timeline, req: abi.StatementProgressRequest, result: abi.StatementProgressResult) !visibility.TimelineProbe {
            if (!std.meta.eql(self.binding, decodeBinding(result)) or result.index == 0 or result.term == 0) return error.InvalidTimelineOwner;
            const history = try admission_policy.History.decode(result.client_history);
            if ((req.client_key == null) != (history == .pending)) return error.InvalidTimelineRecord;
            return .{ .binding = self.binding, .client_history = history, .progress = .{
                .position = .{ .term = result.term, .index = result.index },
                .owner = .{ .lineage = req.lineage, .incarnation = req.domain },
                .last = @fromBackingInt(std.mem.readInt(u128, &result.last, .big)),
                .closed = @fromBackingInt(std.mem.readInt(u128, &result.closed, .big)),
            } };
        }

        pub fn participant(self: Timeline, lineage: [16]u8, id: [16]u8) !abi.StatementParticipantResult {
            return self.participantWithReplay(lineage, id, null);
        }

        pub fn externalVote(self: Timeline, lineage: [16]u8, id: [16]u8, authority: *const [88]u8) ![16]u8 {
            var result: abi.StatementParticipantResult = .{};
            try statusToError(abi.antfly_storage_owner_statement_participant(self.owner.handle, &.{
                .table_name = .fromSlice(self.table),
                .group_id = self.group,
                .lineage = lineage,
                .domain = self.binding.domain() orelse return error.InvalidTimelineOwner,
                .id = id,
                .external_authority = authority,
            }, &result));
            const vote = result.logical;
            result.logical = @splat(0);
            if (!std.meta.eql(result, abi.StatementParticipantResult{}) or
                std.mem.allEqual(u8, &vote, 0) or std.mem.allEqual(u8, &vote, 255)) return error.InvalidTimelineVote;
            return vote;
        }

        pub fn participantWithReplay(self: Timeline, lineage: [16]u8, id: [16]u8, local_replay_sequence: ?*u64) !abi.StatementParticipantResult {
            return self.readParticipant(lineage, id, local_replay_sequence, false);
        }

        pub fn ordinaryBegin(self: Timeline, lineage: [16]u8, id: [16]u8) !abi.StatementParticipantResult {
            return self.readParticipant(lineage, id, null, true);
        }

        fn readParticipant(self: Timeline, lineage: [16]u8, id: [16]u8, local_replay_sequence: ?*u64, verify_begin: bool) !abi.StatementParticipantResult {
            var ordinary_begin: u8 = 0;
            var result: abi.StatementParticipantResult = .{};
            try statusToError(abi.antfly_storage_owner_statement_participant(self.owner.handle, &.{
                .table_name = .fromSlice(self.table),
                .group_id = self.group,
                .lineage = lineage,
                .domain = self.binding.domain() orelse return error.InvalidTimelineOwner,
                .id = id,
                .local_replay_sequence = local_replay_sequence,
                .ordinary_begin = if (verify_begin) &ordinary_begin else null,
            }, &result));
            try result.validate(self.group);
            if (verify_begin and ordinary_begin != 1) return error.DecisionConflict;
            return result;
        }

        pub fn predecessor(self: Timeline) !u64 {
            var result: abi.StatementProgressResult = .{};
            try statusToError(abi.antfly_storage_owner_statement_progress(self.owner.handle, &.{
                .operation = .predecessor,
                .table_name = .fromSlice(self.table),
                .group_id = self.group,
                .domain = self.binding.domain() orelse return error.InvalidTimelineOwner,
            }, &result));
            if (!std.meta.eql(self.binding, decodeBinding(result))) return error.InvalidTimelineOwner;
            if ((result.term == 0) != (result.index == 0)) return error.InvalidTimelinePosition;
            return result.index;
        }

        pub fn replayHead(self: Timeline, lineage: [16]u8, bounds: [32]u8) !?visibility.Progress {
            return self.parentProgress(.{ .operation = .replay_probe, .bounds = bounds, .table_name = .fromSlice(self.table), .group_id = self.group, .lineage = lineage, .domain = self.binding.domain() orelse return error.InvalidTimelineOwner }) catch |err| switch (err) {
                error.MissingTimelineBaseline => return null,
                else => return err,
            };
        }

        pub fn committedRowTime(self: Timeline, lineage: [16]u8) !u128 {
            var result: abi.StatementProgressResult = .{};
            try statusToError(abi.antfly_storage_owner_statement_progress(self.owner.handle, &.{
                .operation = .row_clock,
                .table_name = .fromSlice(self.table),
                .group_id = self.group,
                .lineage = lineage,
                .domain = self.binding.domain() orelse return error.InvalidTimelineOwner,
            }, &result));
            if (!std.meta.eql(self.binding, decodeBinding(result)) or result.index != 0 or result.term != 0 or
                !std.mem.allEqual(u8, &result.closed, 0)) return error.InvalidTimelineOwner;
            const at = std.mem.readInt(u128, &result.last, .big);
            if (at == 0 or at == std.math.maxInt(u128)) return error.InvalidTimelineRecord;
            return at;
        }

        pub fn probeTimeline(self: Timeline, lineage: [16]u8) !?visibility.TimelineProbe {
            return self.probeAdmission(lineage, null);
        }

        pub fn probeAdmission(self: Timeline, lineage: [16]u8, key: ?*const [32]u8) !?visibility.TimelineProbe {
            return self.read(.{ .operation = .probe, .client_key = key, .table_name = .fromSlice(self.table), .group_id = self.group, .lineage = lineage, .domain = self.binding.domain() orelse return error.InvalidTimelineOwner }) catch |err| switch (err) {
                error.StorageBusy => null,
                else => return err,
            };
        }

        pub fn applyOrderedTimelineBaseline(self: Timeline, entry: visibility.Entry, instant: Instant, bounds: [32]u8) !visibility.InstalledBaseline {
            return self.baseline(entry, instant, bounds, false);
        }

        pub fn verifyOrderedTimelineBaseline(self: Timeline, entry: visibility.Entry, instant: Instant, bounds: [32]u8) !visibility.InstalledBaseline {
            return self.baseline(entry, instant, bounds, true);
        }

        pub fn applyOrderedTimelineSuccessor(self: Timeline, entry: visibility.Entry, bounds: [32]u8, parents: []const visibility.Progress, receiver: visibility.Receiver) !visibility.InstalledBaseline {
            return (try self.successor(entry, bounds, parents, receiver, .install)).?;
        }

        pub fn verifyOrderedTimelineSuccessor(self: Timeline, entry: visibility.Entry, bounds: [32]u8, parents: []const visibility.Progress, receiver: visibility.Receiver) !visibility.InstalledBaseline {
            return (try self.successor(entry, bounds, parents, receiver, .verify_install)).?;
        }

        pub fn checkOrderedTimelineSuccessor(self: Timeline, entry: visibility.Entry, bounds: [32]u8, parents: []const visibility.Progress, receiver: visibility.Receiver) !void {
            _ = try self.successor(entry, bounds, parents, receiver, .check_successor);
        }

        fn successor(self: Timeline, entry: visibility.Entry, bounds: [32]u8, parents: []const visibility.Progress, receiver: visibility.Receiver, operation: @FieldType(abi.StatementProgressRequest, "operation")) !?visibility.InstalledBaseline {
            if (!std.meta.eql(entry.owner.incarnation, self.binding.domain() orelse return error.InvalidTimelineOwner)) return error.InvalidTimelineOwner;
            const floor = try visibility.successorFloor(entry.owner, parents);
            _ = try visibility.successorRecord(entry, bounds, parents, receiver);
            var input: abi.StatementSuccessorRequest = .{ .header = .{
                .operation = operation,
                .table_name = .fromSlice(self.table),
                .group_id = self.group,
                .lineage = entry.owner.lineage,
                .domain = entry.owner.incarnation,
                .term = entry.term,
                .index = entry.index,
                .predecessor = entry.predecessor,
                .bounds = bounds,
            }, .count = @intCast(parents.len) };
            switch (receiver) {
                .retained => |slot| input.retained = @intCast(slot + 1),
                .merge_producer => |scope| {
                    try scope.requireProducer(self.group, self.binding.namespace);
                    input.retained = 1;
                    input.producer = .{
                        .transition = scope.transition,
                        .donor_group = scope.donor_group,
                        .receiver_group = scope.receiver_group,
                        .table = scope.donor.table_id,
                        .donor_shard = scope.donor.shard_id,
                        .donor_range = scope.donor.range_id,
                        .receiver_shard = scope.receiver.shard_id,
                        .receiver_range = scope.receiver.range_id,
                    };
                },
                .split_source, .split_destination => {
                    const cut = switch (receiver) {
                        .split_source => |source| blk: {
                            if (source.cut.marker.source_group_id != self.group or source.key.len == 0 or
                                source.key.len +| source.end.len > 4 * 1024 * 1024 or
                                (source.end.len != 0 and !std.mem.lessThan(u8, source.key, source.end))) return error.InvalidTimelineOwner;
                            input.split_key = .fromSlice(source.key);
                            input.original_end = .fromSlice(source.end);
                            break :blk source.cut;
                        },
                        .split_destination => |destination| blk: {
                            if (destination.marker.destination_group_id != self.group) return error.InvalidTimelineOwner;
                            break :blk destination;
                        },
                        .retained, .merge_producer => unreachable,
                    };
                    const marker = cut.marker;
                    if (parents.len != 1 or !marker.bootstrap_complete or marker.transition_id == 0 or marker.attempt_epoch == 0 or
                        marker.source_group_id == 0 or marker.destination_group_id == 0 or marker.source_group_id == marker.destination_group_id)
                        return error.InvalidTimelineOwner;
                    input.copy = .{
                        .transition = marker.transition_id,
                        .attempt = marker.attempt_epoch,
                        .source = marker.source_group_id,
                        .destination = marker.destination_group_id,
                        .sequence = cut.sequence,
                    };
                },
            }
            for (parents, 0..) |parent, i| {
                const seal = parent.seal.?;
                if (seal.drain != null) return error.InvalidTimelineOwner;
                const row = &input.parents[i];
                row.* = .{ .domain = parent.owner.incarnation, .term = parent.position.term, .index = parent.position.index, .bounds = seal.bounds, .plan = seal.plan, .copy = seal.copy };
                std.mem.writeInt(u128, &row.last, @backingInt(parent.last), .big);
                std.mem.writeInt(u128, &row.closed, @backingInt(parent.closed), .big);
            }
            var result: abi.StatementProgressResult = .{};
            try statusToError(abi.antfly_storage_owner_statement_successor(self.owner.handle, &input, &result));
            if (operation == .check_successor) return null;
            return try checkedInstall(try self.decodeProgress(input.header, result), entry, floor);
        }

        fn baseline(self: Timeline, entry: visibility.Entry, instant: Instant, bounds: [32]u8, verify_only: bool) !visibility.InstalledBaseline {
            if (!std.meta.eql(entry.owner.incarnation, self.binding.domain() orelse return error.InvalidTimelineOwner)) return error.InvalidTimelineOwner;
            var req: abi.StatementProgressRequest = .{
                .operation = if (verify_only) .verify_install else .install,
                .bounds = bounds,
                .table_name = .fromSlice(self.table),
                .group_id = self.group,
                .lineage = entry.owner.lineage,
                .domain = entry.owner.incarnation,
                .term = entry.term,
                .index = entry.index,
                .predecessor = entry.predecessor,
            };
            std.mem.writeInt(u128, &req.baseline, @backingInt(instant), .big);
            return checkedInstall(try self.read(req), entry, instant);
        }

        fn checkedInstall(installed: visibility.TimelineProbe, entry: visibility.Entry, instant: Instant) !visibility.InstalledBaseline {
            const pos = installed.progress.position;
            if (pos.term != entry.term or pos.index != entry.index or installed.progress.last != instant or installed.progress.closed != instant) return error.InvalidTimelineBaseline;
            return .{ .binding = installed.binding, .progress = installed.progress };
        }
    };

    pub fn timelineOwner(self: *Owner, table: []const u8, group: u64) !Timeline {
        var result: abi.StatementProgressResult = .{};
        try statusToError(abi.antfly_storage_owner_statement_progress(self.handle, &.{ .group_id = group, .table_name = .fromSlice(table) }, &result));
        return .{ .owner = self, .table = table, .group = group, .binding = Timeline.decodeBinding(result) };
    }

    pub fn statementAtRaftEntry(self: *Owner, table: []const u8, fence_json: []const u8, stamp: [128]u8, rows_json: []const u8, term: u64, index: u64) !void {
        _ = try self.statementAtRaftEntryWithAdmission(table, fence_json, stamp, rows_json, term, index, .{});
    }

    pub fn statementAtRaftEntryWithAdmission(self: *Owner, table: []const u8, fence_json: []const u8, stamp: [128]u8, rows_json: []const u8, term: u64, index: u64, order: admission_policy.Ordered) !?[16]u8 {
        const identity: ?abi.StatementAtRaftEntryRequest.ClientReceipt = if (order.client) |c| .{ .key = c.key, .digest = c.digest } else null;
        var committed: [16]u8 = @splat(0);
        try statusToError(abi.antfly_storage_owner_statement_at_raft_entry(self.handle, &.{
            .entry = .{ ._reserved0 = if (order.worker) abi.StatementAtRaftEntryRequest.worker_flag else 0, .table_name = .fromSlice(table), .request_json = .fromSlice(rows_json), .raft_term = term, .raft_index = index },
            .fence_json = .fromSlice(fence_json),
            .stamp = stamp,
            .local_row_commit = &committed,
            .client = if (identity) |*c| c else null,
        }));
        return if (std.mem.allEqual(u8, &committed, 0)) null else committed;
    }

    pub fn replicatedBatchAtRaftEntryJson(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
        raft_term: u64,
        raft_index: u64,
    ) !Response {
        if (raft_term == 0 or raft_index == 0) return error.InvalidArgument;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_replicated_batch_at_raft_entry_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
                .raft_term = raft_term,
                .raft_index = raft_index,
            },
            &response.buffer,
        ));
        return response;
    }

    pub fn nativeIndexOwnerAdmissionJson(self: *Owner, table_name: []const u8, header_json: []const u8, manifest: []const u8) !Response {
        return self.nativeIndexOwnerAdmissionImpl(table_name, header_json, manifest, .admit);
    }

    pub fn nativeIndexOwnerCancellationAdmissionJson(self: *Owner, table_name: []const u8, header_json: []const u8, manifest: []const u8) !Response {
        return self.nativeIndexOwnerAdmissionImpl(table_name, header_json, manifest, .cancel_admit);
    }

    fn nativeIndexOwnerAdmissionImpl(self: *Owner, table_name: []const u8, header_json: []const u8, manifest: []const u8, operation: abi.NativeIndexOwnerOperation) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = operation,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(header_json),
            .manifest = .fromSlice(manifest),
        }, &response.buffer));
        return response;
    }

    /// Private kernel delivery only; metadata permission and the actual leased
    /// hash-owner placement must be established by the server receiver.
    pub fn nativeIndexOwnerClaimsJson(self: *Owner, table_name: []const u8, command_json: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .claims,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(command_json),
        }, &response.buffer));
        return response;
    }

    pub fn nativeIndexOwnerBuildJson(self: *Owner, table_name: []const u8, request_json: []const u8, options: QueryOptions) !Response {
        return self.nativeIndexOwnerBuildScopedJson(table_name, request_json, "", options);
    }
    pub fn nativeIndexOwnerBuildScopedJson(self: *Owner, table_name: []const u8, request_json: []const u8, root_scope_json: []const u8, options: QueryOptions) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .build,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(request_json),
            .manifest = .fromSlice(root_scope_json),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer));
        return response;
    }

    /// Trusted server installation after independent metadata authorization.
    /// The host selects the signing scope; remote callers never supply it.
    pub fn nativeIndexOwnerInstallationScopedJson(self: *Owner, table_name: []const u8, request_json: []const u8, root_scope_json: []const u8, options: QueryOptions) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .install,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(request_json),
            .manifest = .fromSlice(root_scope_json),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer));
        return response;
    }

    /// Private terminal effect after metadata accepts the installed cohort.
    pub fn nativeIndexOwnerReleaseScopedJson(self: *Owner, table_name: []const u8, intent_json: []const u8, root_scope_json: []const u8, options: QueryOptions) !Response {
        return self.nativeIndexOwnerTerminalScopedJson(table_name, .release, intent_json, root_scope_json, options);
    }

    pub fn nativeIndexOwnerCancellationReleaseScopedJson(self: *Owner, table_name: []const u8, intent_json: []const u8, root_scope_json: []const u8, options: QueryOptions) !Response {
        return self.nativeIndexOwnerTerminalScopedJson(table_name, .cancel_release, intent_json, root_scope_json, options);
    }

    fn nativeIndexOwnerTerminalScopedJson(self: *Owner, table_name: []const u8, operation: abi.NativeIndexOwnerOperation, intent_json: []const u8, root_scope_json: []const u8, options: QueryOptions) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = operation,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(intent_json),
            .manifest = .fromSlice(root_scope_json),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer));
        return response;
    }

    /// Host-scoped cleanup completion. The body contains immutable identity,
    /// not the physical binding or a caller-claimed cleanup cut.
    pub fn nativeIndexOwnerCancellationCompletionScopedJson(self: *Owner, table_name: []const u8, identity_json: []const u8, root_scope_json: []const u8, options: QueryOptions) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .cancel_complete,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(identity_json),
            .manifest = .fromSlice(root_scope_json),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer));
        return response;
    }

    /// Trusted server command after independent durable metadata acceptance.
    pub fn nativeIndexSourceConsumptionJson(self: *Owner, table_name: []const u8, command_json: []const u8, options: QueryOptions) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .consume,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(command_json),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer));
        return response;
    }

    pub fn raftIndexOwnerObservation(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, identity: @import("antfly_local_sources").storage_db_relational_index_raft_contract.Identity, options: QueryOptions) !@import("antfly_local_sources").storage_db_relational_index_raft_contract.Observation {
        const contract = @import("antfly_local_sources").storage_db_relational_index_raft_contract;
        try identity.validate();
        const encoded = try std.json.Stringify.valueAlloc(alloc, identity, .{});
        defer alloc.free(encoded);
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_raft_index_observation_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .identity_json = .fromSlice(encoded),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftIndexOwnerObservationRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft index owner observation");
        if (response.bytes().len == 0 or response.bytes().len > contract.Observation.max_json_bytes) return error.InvalidPrivateIndexOwnerJob;
        var parsed = try record_reader.parseFromSlice(contract.Observation, alloc, response.bytes(), .{ .ignore_unknown_fields = false });
        defer parsed.deinit();
        try parsed.value.validate(identity);
        return parsed.value;
    }

    /// Advisory physical binding, not a reservation, receipt or permission.
    pub fn raftIndexClaims(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, command: @import("antfly_local_sources").storage_db_relational_index_owner_control.ClaimCommand, options: QueryOptions) !std.json.Parsed(?@import("antfly_local_sources").storage_db_relational_index_owner_control.DeliveredClaims) {
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        try command.validate();
        if (command.binding.authority != .raft) return error.InvalidControlReceiptPosition;
        const encoded = try std.json.Stringify.valueAlloc(alloc, command, .{});
        defer alloc.free(encoded);
        if (encoded.len > native.max_claim_wire_bytes) return error.TransactionTooLarge;
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_raft_index_claims_json(self.handle, &.{ .table_name = .fromSlice(table_name), .command_json = .fromSlice(encoded), .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn) }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftIndexOwnerClaimsRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft index claims observation");
        if (response.bytes().len == 0 or response.bytes().len > native.max_response_bytes) return error.InvalidPrivateIndexClaimReceipt;
        var parsed = try record_reader.parseFromSlice(?native.DeliveredClaims, alloc, response.bytes(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
        errdefer parsed.deinit();
        if (parsed.value) |outcome| try outcome.validateFor(command);
        return parsed;
    }

    pub fn raftIndexClaimSource(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, identity: @import("antfly_local_sources").storage_db_relational_index_owner_control.Identity, options: QueryOptions) !std.json.Parsed(@import("antfly_local_sources").storage_db_relational_index_owner_control.SourceWire) {
        return self.raftIndexSourceProjected(alloc, table_name, identity, false, options);
    }

    pub fn raftIndexSourceProjected(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, identity: @import("antfly_local_sources").storage_db_relational_index_owner_control.Identity, consumed_only: bool, options: QueryOptions) !std.json.Parsed(@import("antfly_local_sources").storage_db_relational_index_owner_control.SourceWire) {
        const native = @import("antfly_local_sources").storage_db_relational_index_owner_control;
        try identity.validate();
        const encoded = try std.json.Stringify.valueAlloc(alloc, identity, .{});
        defer alloc.free(encoded);
        if (encoded.len > native.Identity.max_json_bytes) return error.InvalidPrivateIndexOwnerJob;
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_raft_index_source_json(self.handle, &.{ .consumed_only = @intFromBool(consumed_only), .table_name = .fromSlice(table_name), .identity_json = .fromSlice(encoded), .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn) }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftIndexOwnerSourceRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft index claim source");
        if (response.bytes().len == 0 or response.bytes().len > (if (consumed_only) @as(usize, 32 * 1024) else native.SourceWire.max_wire_bytes)) return error.InvalidPrivateIndexClaimInventory;
        var parsed = try record_reader.parseFromSlice(native.SourceWire, alloc, response.bytes(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
        errdefer parsed.deinit();
        try parsed.value.requireRaftIdentity(identity);
        if (consumed_only and (parsed.value.header != null or parsed.value.payload_b64 != null)) return error.InvalidPrivateIndexClaimInventory;
        return parsed;
    }

    pub fn raftIndexOwnerLifecycle(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").storage_db_relational_index_raft_contract.LifecycleRequest, prepare: bool, audit_root: ?@import("antfly_local_sources").storage_db_relational_index_owner_control.AuditRoot, options: QueryOptions) !std.json.Parsed(@import("antfly_local_sources").storage_db_relational_index_raft_contract.LifecyclePreparation) {
        const contract = @import("antfly_local_sources").storage_db_relational_index_raft_contract;
        try request.validate();
        if ((prepare and request == .install) != (audit_root != null)) return error.InvalidArgument;
        const root_json = if (audit_root) |root| try std.json.Stringify.valueAlloc(alloc, root, .{}) else null;
        defer if (root_json) |bytes| alloc.free(bytes);
        const encoded = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(encoded);
        if (encoded.len > contract.LifecyclePreparation.max_request_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_raft_index_lifecycle_json(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(encoded), .prepare = @intFromBool(prepare), .audit_root_json = .fromSlice(root_json orelse ""), .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn) }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftIndexOwnerLifecycleRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft index owner lifecycle preparation");
        if (response.bytes().len == 0 or response.bytes().len > contract.LifecyclePreparation.max_response_bytes) return error.InvalidRelationalIndexProgress;
        var parsed = try record_reader.parseFromSlice(contract.LifecyclePreparation, alloc, response.bytes(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
        errdefer parsed.deinit();
        try parsed.value.validateFor(request);
        if (!prepare and (parsed.value.gc != null or (parsed.value.progress == .install and (parsed.value.progress.install.command != null or parsed.value.progress.install.physical != null)))) return error.InvalidRelationalIndexProgress;
        return parsed;
    }

    pub fn raftIndexOwnerCancellation(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").storage_db_relational_index_raft_contract.CancellationRequest, prepare: bool, options: QueryOptions) !std.json.Parsed(@import("antfly_local_sources").storage_db_relational_index_raft_contract.CancellationPreparation) {
        const contract = @import("antfly_local_sources").storage_db_relational_index_raft_contract;
        try request.validate();
        const encoded = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(encoded);
        if (encoded.len > contract.CancellationPreparation.max_request_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_raft_index_cancellation_json(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(encoded), .prepare = @intFromBool(prepare), .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn) }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftIndexOwnerCancellationRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft index owner cancellation preparation");
        if (response.bytes().len == 0 or response.bytes().len > contract.CancellationPreparation.max_response_bytes) return error.InvalidPrivateIndexCancellation;
        var parsed = try record_reader.parseFromSlice(contract.CancellationPreparation, alloc, response.bytes(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
        errdefer parsed.deinit();
        try parsed.value.validateFor(request);
        if (!prepare and parsed.value.command != null) return error.InvalidPrivateIndexCancellation;
        return parsed;
    }

    pub fn raftIndexOwnerBuild(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").storage_db_relational_index_raft_contract.BuildRequest, prepare: bool, options: QueryOptions) !std.json.Parsed(@import("antfly_local_sources").storage_db_relational_index_raft_contract.BuildPreparation) {
        return self.raftIndexOwnerStep(alloc, table_name, request, @intFromBool(prepare), null, options);
    }

    pub fn raftIndexOwnerStep(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").storage_db_relational_index_raft_contract.BuildRequest, mode: u32, audit_root: ?@import("antfly_local_sources").storage_db_relational_index_owner_control.AuditRoot, options: QueryOptions) !std.json.Parsed(@import("antfly_local_sources").storage_db_relational_index_raft_contract.BuildPreparation) {
        const contract = @import("antfly_local_sources").storage_db_relational_index_raft_contract;
        if (mode > 2 or (mode == 2) != (audit_root != null)) return error.InvalidArgument;
        const root_json = if (audit_root) |root| try std.json.Stringify.valueAlloc(alloc, root, .{}) else null;
        defer if (root_json) |bytes| alloc.free(bytes);
        try request.validate();
        const encoded = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(encoded);
        if (encoded.len > contract.BuildPreparation.max_request_bytes) return error.InvalidPrivateIndexOwnerJob;
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_raft_index_build_json(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(encoded), .prepare = mode, .audit_root_json = .fromSlice(root_json orelse ""), .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn) }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftIndexOwnerBuildRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft index owner build preparation");
        if (response.bytes().len == 0 or response.bytes().len > contract.BuildPreparation.max_response_bytes) return error.InvalidRelationalIndexProgress;
        var parsed = try record_reader.parseFromSlice(contract.BuildPreparation, alloc, response.bytes(), .{ .allocate = .alloc_always, .ignore_unknown_fields = false });
        errdefer parsed.deinit();
        try parsed.value.validateFor(request);
        const observed_tag: std.meta.Tag(contract.BuildPreparation) = if (request.target_expectation == null) .progress else .validation;
        if (mode == 0 and std.meta.activeTag(parsed.value) != observed_tag) return error.InvalidRelationalIndexProgress;
        if (mode == 2 and parsed.value != .audit) return error.InvalidRelationalIndexProgress;
        return parsed;
    }

    pub fn raftIndexOwnerAdmissionPreparation(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, admission: @import("antfly_local_sources").storage_db_relational_index_raft_contract.Admission, manifest: []const u8, options: QueryOptions) !@import("antfly_local_sources").storage_db_relational_index_raft_contract.AdmissionPreparation {
        const contract = @import("antfly_local_sources").storage_db_relational_index_raft_contract;
        const limits = contract.AdmissionPreparation;
        try admission.validate();
        if (manifest.len == 0 or manifest.len > limits.max_manifest_bytes) return error.InvalidPrivateIndexInputs;
        const encoded = try std.json.Stringify.valueAlloc(alloc, admission, .{});
        defer alloc.free(encoded);
        if (encoded.len > limits.max_header_json_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_raft_index_preparation_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .admission_json = .fromSlice(encoded),
            .manifest = .fromSlice(manifest),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftIndexOwnerPreparationRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft index owner preparation");
        if (response.bytes().len == 0 or response.bytes().len > limits.max_json_bytes) return error.InvalidPrivateIndexOwnerJob;
        var parsed = try record_reader.parseFromSlice(contract.AdmissionPreparation, alloc, response.bytes(), .{ .ignore_unknown_fields = false });
        defer parsed.deinit();
        try parsed.value.validate(admission, @import("antfly_local_sources").storage_db_relational_index_inputs.digest(manifest));
        return parsed.value;
    }

    /// Read-only candidate compilation and actual source-cut observation.
    /// Result owns all fixed-size fields; no response arena survives return.
    pub fn schemaOwnerPreparation(self: *Owner, table_name: []const u8, descriptor: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.PreparationDescriptor, inputs: []const u8, options: QueryOptions) !@import("antfly_local_sources").storage_db_relational_schema_owner_contract.Preparation {
        const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
        try descriptor.validate();
        _ = try contract.inputParts(inputs);
        var buffer: [contract.max_header]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);
        try std.json.Stringify.value(descriptor, .{}, &writer);
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_schema_preparation_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .descriptor_json = .fromSlice(writer.buffered()),
            .inputs = .fromSlice(inputs),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.SchemaOwnerPreparationRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "schema owner preparation");
        if (response.bytes().len == 0 or response.bytes().len > contract.Preparation.max_wire_bytes) return error.SchemaValidationJobChanged;
        var scratch: [128 * 1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        const result = try record_reader.parseFromSliceLeaky(contract.Preparation, fixed.allocator(), response.bytes(), .{ .ignore_unknown_fields = false });
        try result.validate();
        if (!std.mem.eql(u8, &result.binding.id, &descriptor.id) or
            !std.mem.eql(u8, &result.binding.plan_digest, &descriptor.provisional_plan) or
            !result.binding.fence.eql(descriptor.fence) or result.binding.authority != descriptor.authority or
            !std.mem.eql(u8, &result.binding.inputs, &contract.hash(inputs))) return error.SchemaValidationJobChanged;
        return result;
    }

    pub const SchemaAuditRoot = struct {
        const PqPublicKey = @import("antfly_local_sources").storage_db_relational_schema_root_contract.PqPublicKey;

        dir: []const u8,
        incarnation: u128,
        public_key: [32]u8,
        // Supplied by the caller outside the archive. Do not access a
        // signer while the owner is still scanning or requesting inputs.
        verifier: union(enum) {
            pinned: *const PqPublicKey,
            prepared: struct {
                alloc: std.mem.Allocator,
                io: std.Io,
                load: *const fn (std.mem.Allocator, std.Io, []const u8, u128) anyerror!PqPublicKey,
            },
        },

        fn pqPublic(self: @This()) !PqPublicKey {
            return switch (self.verifier) {
                .pinned => |key| key.*,
                .prepared => |provider| provider.load(provider.alloc, provider.io, self.dir, self.incarnation),
            };
        }
    };

    /// The kernel retains the actual MVCC audit and continuation. Only fixed
    /// progress/signed facts cross back; neither raw rows nor DB pointers do.
    pub fn stepSchemaOwnerAudit(self: *Owner, table_name: []const u8, binding: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Binding, inputs: []const u8, root: SchemaAuditRoot, budget: @import("antfly_local_sources").storage_db_relational_schema_root_contract.AuditBudget, options: QueryOptions) !@import("antfly_local_sources").storage_db_relational_schema_root_contract.AuditResult {
        const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
        const wire = @import("antfly_local_sources").storage_db_relational_schema_root_contract;
        try binding.validate();
        try budget.validate();
        if (inputs.len != 0) {
            _ = try contract.inputParts(inputs);
            if (!std.mem.eql(u8, &contract.hash(inputs), &binding.inputs)) return error.SchemaValidationJobChanged;
        }
        if (root.incarnation == 0 or root.dir.len == 0 or root.dir.len > 4096) return error.InvalidArgument;
        var buffer: [contract.max_header]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);
        try std.json.Stringify.value(binding, .{}, &writer);
        var root_bytes: [16]u8 = undefined;
        std.mem.writeInt(u128, &root_bytes, root.incarnation, .little);
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_schema_audit_json(self.handle, &.{ .records = budget.records, .time_ns = budget.time_ns, .table_name = .fromSlice(table_name), .binding_json = .fromSlice(writer.buffered()), .inputs = .fromSlice(inputs), .signing_root_dir = .fromSlice(root.dir), .signing_root_incarnation_le = root_bytes, .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn) }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.SchemaOwnerAuditRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "schema owner full image audit");
        if (response.bytes().len == 0 or response.bytes().len > wire.AuditResult.max_wire_bytes) return error.SchemaValidationJobChanged;
        var scratch: [wire.AuditResult.max_wire_bytes * 8]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        const result = try record_reader.parseFromSliceLeaky(wire.AuditResult, fixed.allocator(), response.bytes(), .{ .ignore_unknown_fields = false });
        const pq_public = if (result == .complete) try root.pqPublic() else null;
        try result.requireFor(binding, root.incarnation, root.public_key, if (pq_public) |*key| key else null);
        return result;
    }

    pub fn nativeSchemaOwnerObservation(self: *Owner, table_name: []const u8, binding: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Binding, options: QueryOptions) !@import("antfly_local_sources").storage_db_relational_schema_owner_contract.NativeObservation {
        try binding.validate();
        var buffer: [8192]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);
        try std.json.Stringify.value(binding, .{}, &writer);
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_native_schema_observation_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .binding_json = .fromSlice(writer.buffered()),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer));
        const Observation = @import("antfly_local_sources").storage_db_relational_schema_owner_contract.NativeObservation;
        if (response.bytes().len == 0 or response.bytes().len > Observation.max_wire_bytes) return error.SchemaValidationJobChanged;
        var scratch: [128 * 1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        const result = try record_reader.parseFromSliceLeaky(Observation, fixed.allocator(), response.bytes(), .{ .ignore_unknown_fields = false });
        try result.validateFor(binding);
        return result;
    }

    pub fn raftSchemaOwnerObservation(self: *Owner, table_name: []const u8, binding: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Binding, options: QueryOptions) !@import("antfly_local_sources").storage_db_relational_schema_owner_contract.RaftObservation {
        try binding.validate();
        var buffer: [8192]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);
        try std.json.Stringify.value(binding, .{}, &writer);
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_raft_schema_observation_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .binding_json = .fromSlice(writer.buffered()),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftSchemaOwnerObservationRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft schema owner observation");
        const Observation = @import("antfly_local_sources").storage_db_relational_schema_owner_contract.RaftObservation;
        if (response.bytes().len == 0 or response.bytes().len > Observation.max_wire_bytes) return error.SchemaValidationJobChanged;
        var scratch: [128 * 1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        const result = try record_reader.parseFromSliceLeaky(Observation, fixed.allocator(), response.bytes(), .{ .ignore_unknown_fields = false });
        try result.validateFor(binding);
        return result;
    }

    /// Native control-lane producer; metadata/root/cohort permission must be
    /// checked by its receiving service. A page without payload is prepared
    /// from the actual retained owner checkpoint, never a caller scan result.
    pub const NativeSchemaOwnerOutcome = struct {
        header: ?@import("antfly_local_sources").storage_db_relational_schema_owner_contract.Header,
        position: @import("antfly_local_sources").storage_db_receipt_position.Native,
        duplicate: bool,
        replication_pending: bool,
        failure_name: [256]u8 = undefined,
        failure_name_len: u16 = 0,
        failure_name_truncated: bool = false,

        pub fn errorName(self: *const @This()) ?[]const u8 {
            return if (self.failure_name_len == 0) null else self.failure_name[0..self.failure_name_len];
        }
        pub fn copyDiagnostic(self: *@This(), name: []const u8) void {
            var length = @min(name.len, self.failure_name.len);
            while (length != 0 and !std.unicode.utf8ValidateSlice(name[0..length])) length -= 1;
            @memcpy(self.failure_name[0..length], name[0..length]);
            self.failure_name_len = @intCast(length);
            self.failure_name_truncated = length != name.len;
        }
    };

    pub const SchemaProposal = struct {
        command: Response,
        root_generation: u64,
        physical_root_incarnation: u128,
        pub fn deinit(self: *@This()) void {
            self.command.deinit();
            self.* = undefined;
        }
    };

    pub fn prepareSchemaProposal(self: *Owner, table_name: []const u8, binding: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Binding, action: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Action, records: u32, time_ns: u64, options: QueryOptions) !SchemaProposal {
        const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
        var buffer: [contract.max_header]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);
        try std.json.Stringify.value(contract.CommandDescriptor{ .binding = binding, .action = action }, .{}, &writer);
        var result: abi.SchemaOwnerProposalResult = .{};
        var response: Response = .{};
        errdefer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_prepare_schema_proposal(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .descriptor_json = .fromSlice(writer.buffered()),
            .records = records,
            .time_ns = time_ns,
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &result, &failure);
        response.buffer = result.command;
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.SchemaOwnerProposalRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "schema proposal preparation");
        const physical_root = std.mem.readInt(u128, &result.physical_root_incarnation_le, .little);
        if (result.version != abi.abi_version or result._reserved != 0 or physical_root == 0 or
            (response.buffer.len != 0 and response.buffer.ptr == null) or response.buffer.len > contract.Command.max_raft_wire_bytes) return error.InvalidBoundaryFailureIdentity;
        if (response.bytes().len != 0) {
            const command = try contract.Command.decodeRaft(response.bytes());
            if (!std.meta.eql(command.binding, binding) or command.action != action) return error.SchemaValidationJobChanged;
        } else if (action != .reconcile_transactions) return error.SchemaValidationJobChanged;
        return .{ .command = response, .root_generation = result.root_generation, .physical_root_incarnation = physical_root };
    }

    pub fn nativeSchemaOwnerControl(self: *Owner, table_name: []const u8, command: @import("antfly_local_sources").storage_db_relational_schema_owner_contract.Command, records: u32, time_ns: u64, options: QueryOptions) !NativeSchemaOwnerOutcome {
        const contract = @import("antfly_local_sources").storage_db_relational_schema_owner_contract;
        var buffer: [contract.max_header]u8 = undefined;
        var writer = std.Io.Writer.fixed(&buffer);
        try std.json.Stringify.value(contract.CommandDescriptor{ .binding = command.binding, .action = command.action }, .{}, &writer);
        var response: Response = .{};
        defer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_native_schema_control_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .descriptor_json = .fromSlice(writer.buffered()),
            .payload = .fromSlice(command.payload),
            .records = records,
            .time_ns = time_ns,
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.NativeSchemaOwnerControlRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "native schema owner control");
        if (response.bytes().len == 0 or response.bytes().len > contract.NativeObservation.max_wire_bytes) return error.SchemaValidationJobChanged;
        var scratch: [128 * 1024]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        const result = try record_reader.parseFromSliceLeaky(contract.NativeOutcome, fixed.allocator(), response.bytes(), .{ .ignore_unknown_fields = false });
        try result.validateFor(command.binding);
        var owned: NativeSchemaOwnerOutcome = .{ .header = result.header, .position = result.position, .duplicate = result.duplicate, .replication_pending = result.replication_pending };
        if (result.error_name) |name| {
            // Auxiliary diagnostics must not turn a valid committed/pending
            // acknowledgement into an error after its durable effect.
            owned.copyDiagnostic(name);
        }
        return owned;
    }

    /// Trusted committed-entry ingress. The command is already encoded ASVR;
    /// it cannot carry or override the actual state machine's term/index.
    pub fn applyRaftSchemaOwnerControl(self: *Owner, table_name: []const u8, command: []const u8, term: u64, index: u64, options: QueryOptions) !void {
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_apply_raft_schema_control(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .command = .fromSlice(command),
            .term = term,
            .index = index,
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftSchemaOwnerApplyRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft schema owner control");
    }

    /// Control lane only. Command bytes and callbacks need survive only this
    /// call. Drain/destroy the returned ticket before closing this owner.
    pub fn prepareRaftSchemaOwnerControl(self: *Owner, table_name: []const u8, command: []const u8, term: u64, index: u64, options: QueryOptions) !RaftSchemaPreparation {
        var prepared: abi.RaftSchemaOwnerPreparationResult = .{};
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_prepare_raft_schema_control(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .command = .fromSlice(command),
            .term = term,
            .index = index,
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &prepared, &failure);
        errdefer abi.antfly_storage_owner_destroy_raft_schema_preparation(prepared.prepared);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.RaftSchemaOwnerApplyRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "Raft schema owner preparation");
        const physical_root = std.mem.readInt(u128, &prepared.physical_root_incarnation_le, .little);
        if (prepared.version != abi.abi_version or prepared._reserved != 0 or physical_root == 0) return error.InvalidAbiVersion;
        return .{ .handle = prepared.prepared orelse return error.StorageKernelFailure, .owner = self.handle, .term = term, .index = index, .root_generation = prepared.root_generation, .physical_root_incarnation = physical_root };
    }

    pub fn nativeIndexOwnerStateJson(self: *Owner, table_name: []const u8, identity_json: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .inspect,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(identity_json),
        }, &response.buffer));
        return response;
    }

    pub fn nativeIndexClaimSourceJson(self: *Owner, table_name: []const u8, identity_json: []const u8, options: QueryOptions) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .source,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(identity_json),
            .control = controlledRequest("", "", options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn),
        }, &response.buffer));
        return response;
    }

    pub fn nativeIndexOwnerCancellationStateJson(self: *Owner, table_name: []const u8, identity_json: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .cancel_inspect,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(identity_json),
        }, &response.buffer));
        return response;
    }

    pub fn nativeIndexOwnerReceiptJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .receipt,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(request_json),
        }, &response.buffer));
        return response;
    }

    pub fn nativeIndexOwnerCleanupJson(self: *Owner, table_name: []const u8, identity_json: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .cancel_cleanup,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(identity_json),
        }, &response.buffer));
        return response;
    }

    pub fn nativeIndexOwnerGcJson(self: *Owner, table_name: []const u8, identity_json: []const u8) !Response {
        return self.nativeIndexOwnerDerivedGcJson(table_name, identity_json, .cancel_gc_page);
    }

    pub fn nativeIndexOwnerClaimGcJson(self: *Owner, table_name: []const u8, identity_json: []const u8) !Response {
        return self.nativeIndexOwnerDerivedGcJson(table_name, identity_json, .cancel_claim_gc_page);
    }

    fn nativeIndexOwnerDerivedGcJson(self: *Owner, table_name: []const u8, identity_json: []const u8, comptime operation: abi.NativeIndexOwnerOperation) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = operation,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(identity_json),
        }, &response.buffer));
        return response;
    }

    pub fn nativeIndexOwnerCancellationJson(self: *Owner, table_name: []const u8, intent_json: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = .cancel_intent,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(intent_json),
        }, &response.buffer));
        return response;
    }

    pub fn nativeIndexOwnerControlJson(self: *Owner, table_name: []const u8, operation: abi.NativeIndexOwnerOperation, command_json: []const u8) !Response {
        if (operation != .fence and operation != .reserve and operation != .cancel_fence and operation != .cancel_reserve) return error.InvalidArgument;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_index_control_json(self.handle, &.{
            .operation = operation,
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(command_json),
        }, &response.buffer));
        return response;
    }

    pub fn orderedSourcePlanControlJson(self: *Owner, table_name: []const u8, command_json: []const u8, raft_term: u64, raft_index: u64) !Response {
        if (raft_term == 0 or raft_index == 0 or command_json.len > @import("antfly_local_sources").storage_source_plan_wire.max_bytes) return error.InvalidArgument;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_ordered_source_plan_control(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(command_json), .raft_term = raft_term, .raft_index = raft_index }, &response.buffer));
        return response;
    }
    pub fn sourcePlanJson(self: *Owner, comptime operation: enum { native_control, observation, chunk, outcome }, table_name: []const u8, request_json: []const u8) !Response {
        if (request_json.len > @import("antfly_local_sources").storage_source_plan_wire.max_bytes) return error.InvalidArgument;
        const function = comptime switch (operation) {
            .native_control => abi.antfly_storage_owner_native_source_plan_control,
            .observation => abi.antfly_storage_owner_source_plan_observation,
            .chunk => abi.antfly_storage_owner_source_plan_chunk,
            .outcome => abi.antfly_storage_owner_ordered_source_plan_outcome,
        };
        var response: Response = .{};
        try statusToError(function(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(request_json) }, &response.buffer));
        return response;
    }

    pub fn sourcePlanOutcome(self: *Owner, a: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").storage_source_plan_wire.Recovery) !@import("antfly_local_sources").storage_source_plan_control.Outcome {
        const json = try std.json.Stringify.valueAlloc(a, request, .{});
        defer a.free(json);
        var response = try self.sourcePlanJson(.outcome, table_name, json);
        defer response.deinit();
        if (response.bytes().len > 4096) return error.InvalidSourcePlanWire;
        var parsed = try record_reader.parseFromSlice(@import("antfly_local_sources").storage_source_plan_control.Outcome, a, response.bytes(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" });
        defer parsed.deinit();
        return parsed.value;
    }

    pub fn orderedSourceScopeControl(self: *Owner, a: std.mem.Allocator, table: []const u8, command: @import("antfly_local_sources").storage_source_scope_control.Command, term: u64, index: u64) !@import("antfly_local_sources").storage_source_scope_ordered.Outcome {
        const ordered = @import("antfly_local_sources").storage_source_scope_ordered;
        if (term == 0 or index == 0) return error.InvalidSourceAdmission;
        const bytes = try ordered.control.encodeCommand(a, command);
        defer a.free(bytes);
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_ordered_source_scope_control(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(bytes), .raft_term = term, .raft_index = index }, &response.buffer));
        defer response.deinit();
        return ordered.decodeOutcome(a, response.bytes(), command, .{ .term = term, .index = index });
    }
    pub fn sourceScopeOutcome(self: *Owner, a: std.mem.Allocator, table: []const u8, recovery: @import("antfly_local_sources").storage_source_scope_ordered.Recovery) !@import("antfly_local_sources").storage_source_scope_ordered.Outcome {
        const ordered = @import("antfly_local_sources").storage_source_scope_ordered;
        try recovery.validate();
        const bytes = try std.json.Stringify.valueAlloc(a, recovery, .{});
        defer a.free(bytes);
        if (bytes.len > ordered.max_recovery_bytes) return error.InvalidSourceAdmission;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_ordered_source_scope_outcome(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(bytes) }, &response.buffer));
        defer response.deinit();
        return ordered.decodeOutcome(a, response.bytes(), recovery.command, recovery.entry);
    }

    pub fn orderedLegacyTerminalResolution(self: *Owner, a: std.mem.Allocator, table: []const u8, command: @import("antfly_local_sources").storage_source_producer_policy.LegacyTerminalCommand, term: u64, index: u64) !@import("antfly_local_sources").storage_source_legacy_terminal_ordered.Outcome {
        const policy = @import("antfly_local_sources").storage_source_producer_policy;
        if (term == 0 or index == 0) return error.InvalidSourceAdmission;
        const bytes = try policy.encodeLegacyTerminalCommand(a, command);
        defer a.free(bytes);
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_ordered_legacy_terminal_resolution(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(bytes), .raft_term = term, .raft_index = index }, &response.buffer));
        return @import("antfly_local_sources").storage_source_legacy_terminal_ordered.decodeOutcome(a, response.bytes());
    }

    pub fn orderedSourceProducerClosure(self: *Owner, a: std.mem.Allocator, table: []const u8, owner: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire.completion.RoutedOwner, term: u64, index: u64) !@import("antfly_local_sources").storage_source_producer_policy.Closure {
        const policy = @import("antfly_local_sources").storage_source_producer_policy;
        const scope = @import("antfly_local_sources").storage_source_scope;
        try owner.validate();
        if (term == 0 or index == 0) return error.InvalidSourceAdmission;
        const bytes = try std.json.Stringify.valueAlloc(a, owner, .{});
        defer a.free(bytes);
        if (bytes.len > 8192) return error.InvalidSourceAdmission;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_ordered_source_producer_closure(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(bytes), .raft_term = term, .raft_index = index }, &response.buffer));
        defer response.deinit();
        if (response.bytes().len == 0 or response.bytes().len > policy.max_bytes) return error.SourceOutcomeUnresolved;
        var parsed = record_reader.parseFromSlice(policy.Closure, a, response.bytes(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" }) catch |err| return if (err == error.OutOfMemory) err else error.SourceOutcomeUnresolved;
        defer parsed.deinit();
        const result = parsed.value;
        try result.validate();
        if (!std.meta.eql(result.root, try scope.Basis.fromOwner(owner)) or result.first_closed_at.index > index or result.first_closed_at.term > term or (result.first_closed_at.index == index and result.first_closed_at.term != term)) return error.SourceOutcomeUnresolved;
        return result;
    }

    pub fn orderedSourceRetirement(self: *Owner, a: std.mem.Allocator, table: []const u8, command: @import("antfly_local_sources").storage_source_scope_retirement.Command, term: u64, index: u64) !@import("antfly_local_sources").storage_source_scope_retirement_ordered.Recovery {
        const retirement = @import("antfly_local_sources").storage_source_scope_retirement;
        const ordered = @import("antfly_local_sources").storage_source_scope_retirement_ordered;
        if (term == 0 or index == 0) return error.InvalidSourceAdmission;
        const bytes = try retirement.encodeCommand(a, command);
        defer a.free(bytes);
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_ordered_source_retirement(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(bytes), .raft_term = term, .raft_index = index }, &response.buffer));
        defer response.deinit();
        return ordered.decodeOutcome(a, response.bytes(), command, .{ .term = term, .index = index });
    }
    pub fn sourceRetirementOutcome(self: *Owner, a: std.mem.Allocator, table: []const u8, query: @import("antfly_local_sources").storage_source_scope_retirement_ordered.Query) !@import("antfly_local_sources").storage_source_scope_retirement_ordered.Recovery {
        const ordered = @import("antfly_local_sources").storage_source_scope_retirement_ordered;
        const bytes = try ordered.encodeQuery(a, query);
        defer a.free(bytes);
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_source_retirement_outcome(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(bytes) }, &response.buffer));
        defer response.deinit();
        return ordered.decodeOutcome(a, response.bytes(), query.command, query.entry);
    }

    pub fn legacyRecoveryInventory(self: *Owner, a: std.mem.Allocator, table: []const u8, query: @import("antfly_local_sources").storage_source_legacy_inventory.Query) !@import("antfly_local_sources").storage_source_legacy_inventory.Observation {
        const inventory = @import("antfly_local_sources").storage_source_legacy_inventory;
        const bytes = try inventory.encodeQuery(a, query);
        defer a.free(bytes);
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_legacy_recovery_inventory(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(bytes) }, &response.buffer));
        return inventory.decodeObservation(a, response.bytes(), query);
    }

    pub fn legacyTerminalOutcome(self: *Owner, a: std.mem.Allocator, table: []const u8, query: @import("antfly_local_sources").storage_source_legacy_terminal_ordered.Query) !@import("antfly_local_sources").storage_source_legacy_terminal_ordered.Observation {
        const ordered = @import("antfly_local_sources").storage_source_legacy_terminal_ordered;
        const bytes = try ordered.encodeQuery(a, query);
        defer a.free(bytes);
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_legacy_terminal_outcome(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(bytes) }, &response.buffer));
        return ordered.decodeObservation(a, response.bytes(), query);
    }

    pub fn sourceProducerClosureObservation(self: *Owner, a: std.mem.Allocator, table: []const u8, query: @import("antfly_local_sources").storage_source_producer_policy.Query) !@import("antfly_local_sources").storage_source_producer_policy.Observation {
        const wire = @import("antfly_local_sources").storage_source_producer_policy;
        try query.validate();
        const json = try std.json.Stringify.valueAlloc(a, query, .{});
        defer a.free(json);
        if (json.len > wire.max_query_bytes) return error.InvalidSourceAdmission;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_source_producer_closure_observation(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(json) }, &response.buffer));
        defer response.deinit();
        return wire.decodeObservation(a, response.bytes(), query);
    }
    pub fn sourceScopeObservation(self: *Owner, a: std.mem.Allocator, table: []const u8, input: @import("antfly_local_sources").storage_source_scope_control.Query) !@import("antfly_local_sources").storage_source_scope_control.Observation {
        const wire = @import("antfly_local_sources").storage_source_scope_control;
        try input.validate();
        const json = try std.json.Stringify.valueAlloc(a, input, .{});
        defer a.free(json);
        if (json.len > wire.max_bytes) return error.InvalidSourceAdmission;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_source_scope_observation(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(json) }, &response.buffer));
        defer response.deinit();
        return wire.decodeObservation(a, response.bytes(), input);
    }
    pub fn sourceCheckpointObservation(self: *Owner, a: std.mem.Allocator, table: []const u8, input: @import("antfly_local_sources").storage_source_checkpoint_read.Request) !@import("antfly_local_sources").storage_source_checkpoint_read.Reply {
        const wire = @import("antfly_local_sources").storage_source_checkpoint_read;
        try input.validate();
        const json = try std.json.Stringify.valueAlloc(a, input, .{});
        defer a.free(json);
        if (json.len > wire.max_request_bytes) return error.InvalidSourceAdmission;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_source_checkpoint_observation(self.handle, &.{ .table_name = .fromSlice(table), .request_json = .fromSlice(json) }, &response.buffer));
        defer response.deinit();
        return wire.decodeReply(a, input, response.bytes());
    }
    pub fn sourcePlanObservation(self: *Owner, a: std.mem.Allocator, table_name: []const u8, query: @import("antfly_local_sources").storage_source_plan_control.Query) !@import("antfly_local_sources").storage_source_plan_control.Observation {
        const wire = @import("antfly_local_sources").storage_source_plan_wire;
        try query.validate();
        const json = try std.json.Stringify.valueAlloc(a, query, .{});
        defer a.free(json);
        var response = try self.sourcePlanJson(.observation, table_name, json);
        defer response.deinit();
        return wire.decodeObservation(a, query, response.bytes());
    }
    pub fn sourcePlanChunk(self: *Owner, a: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").storage_source_plan_control.ReadRequest) !@import("antfly_local_sources").storage_source_plan_control.Read {
        const wire = @import("antfly_local_sources").storage_source_plan_wire;
        try request.validate();
        const json = try std.json.Stringify.valueAlloc(a, request, .{});
        defer a.free(json);
        var response = try self.sourcePlanJson(.chunk, table_name, json);
        defer response.deinit();
        return wire.decodeChunkReply(a, request, response.bytes());
    }

    pub fn splitHistoryPolicy(self: *Owner) !?@import("antfly_local_sources").storage_committed_history.Policy {
        var result: abi.OwnedBytes = .{};
        try statusToError(abi.antfly_storage_owner_split_history_policy(self.handle, &result));
        defer abi.antfly_storage_owner_buffer_destroy(&result);
        if (result.len == 0) return null;
        return try @import("antfly_local_sources").storage_committed_history.Policy.decode(result.slice());
    }

    pub fn orderedHistoryControlJson(self: *Owner, table_name: []const u8, command_json: []const u8, raft_term: u64, raft_index: u64) !Response {
        if (raft_term == 0 or raft_index == 0 or command_json.len > 4096) return error.InvalidArgument;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_ordered_history_control_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(command_json),
            .raft_term = raft_term,
            .raft_index = raft_index,
        }, &response.buffer));
        return response;
    }

    pub fn nativePublicationCaptureControl(self: *Owner, table: []const u8, body: []const u8, options: QueryOptions) !Response {
        var response: Response = .{};
        errdefer response.deinit();
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_native_publication_capture_control(self.handle, &.{ .control = controlledRequest(table, body, options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn) }, &response.buffer, &failure);
        if (status != .ok and (failure.boundary != .storage_owner or failure.operation != abi.NativePublicationCaptureControlRequest.operation)) return error.InvalidBoundaryFailureIdentity;
        try acceptStorageOwnerFailure(status, failure, "native publication capture control");
        return response;
    }

    pub fn nativeHistoryGrant(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, identity: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantIdentity) !@import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantObservation {
        return self.historyGrant(alloc, table_name, .{ .version = 1, .authority = .native, .identity = identity });
    }
    pub fn orderedHistoryGrant(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, identity: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantIdentity, minimum_applied_index: u64) !@import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantObservation {
        return self.historyGrant(alloc, table_name, .{ .version = 1, .authority = .raft, .identity = identity, .minimum_applied_index = minimum_applied_index });
    }
    fn historyGrant(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_grant_wire.Request) !@import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantObservation {
        const wire = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_grant_wire;
        try request.validate();
        const json = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(json);
        if (json.len > wire.max_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_history_grant(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        return (try wire.decodeReply(alloc, response.bytes(), request)).observation;
    }

    pub fn historyDecision(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, query: @import("antfly_local_sources").storage_history_decision_wire.Query) !@import("antfly_local_sources").storage_history_decision_wire.OwnedReply {
        const wire = @import("antfly_local_sources").storage_history_decision_wire;
        try query.validate();
        const json = try std.json.Stringify.valueAlloc(alloc, query, .{});
        defer alloc.free(json);
        if (json.len > wire.max_request_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_history_decision(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        return wire.decodeReply(alloc, response.bytes(), query);
    }

    pub fn historyAdmission(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, query: @import("antfly_local_sources").storage_history_admission_wire.Query) !@import("antfly_local_sources").storage_history_admission_wire.Reply {
        const wire = @import("antfly_local_sources").storage_history_admission_wire;
        try query.validate();
        const json = try std.json.Stringify.valueAlloc(alloc, query, .{});
        defer alloc.free(json);
        if (json.len > wire.max_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_history_admission(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        return wire.decodeReply(alloc, response.bytes(), query);
    }

    pub fn historyPublication(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, query: @import("antfly_local_sources").storage_history_publication_wire.CompletionPublicationQuery) !@import("antfly_local_sources").storage_history_publication_wire.CompletionPublicationObservation {
        const history = @import("antfly_local_sources").storage_history_publication_wire;
        try query.validate();
        const json = try std.json.Stringify.valueAlloc(alloc, query, .{});
        defer alloc.free(json);
        if (json.len > history.publication_read_max_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_history_publication(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        return history.decodeCompletionPublicationObservation(alloc, response.bytes(), query);
    }

    pub fn historyResolution(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire.Request) !@import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire.Reply {
        const wire = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_resolution_wire;
        try request.validate();
        const json = try std.json.Stringify.valueAlloc(alloc, request, .{});
        defer alloc.free(json);
        if (json.len > wire.max_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_history_resolution(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        return wire.decodeReply(alloc, response.bytes(), request);
    }

    pub fn orderedHistoryOutcome(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, lookup: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_ordered.Lookup) !@import("antfly_local_sources").api_local_table_writes.table_write_source.history_ordered.Outcome {
        const ordered = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_ordered;
        const json = try std.json.Stringify.valueAlloc(alloc, lookup, .{});
        defer alloc.free(json);
        if (json.len > 4096) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_ordered_history_outcome(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        if (response.bytes().len > 4096) return error.HistoryCorrupt;
        var parsed = try record_reader.parseFromSlice(ordered.Outcome, alloc, response.bytes(), .{ .ignore_unknown_fields = false, .duplicate_field_behavior = .@"error" });
        defer parsed.deinit();
        return parsed.value;
    }

    const artifact_history = @import("antfly_local_sources").storage_db_artifact_publication;
    pub fn artifactPublicationHistory(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: artifact_history.HistoryRead, minimum_applied_index: u64) !artifact_history.HistoryObservation {
        if (minimum_applied_index == 0) return error.InvalidHistoryAdmission;
        const json = try std.json.Stringify.valueAlloc(alloc, artifact_history.OrderedHistoryRead{ .request = request, .minimum_applied_index = minimum_applied_index }, .{});
        defer alloc.free(json);
        if (json.len > artifact_history.max_history_read_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_artifact_publication_history(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        if (response.bytes().len > artifact_history.max_history_read_bytes) return error.HistoryCorrupt;
        var parsed = try record_reader.parseFromSlice(artifact_history.HistoryObservation, alloc, response.bytes(), .{});
        defer parsed.deinit();
        try request.validateObservation(parsed.value, minimum_applied_index);
        return parsed.value;
    }

    const split_cut = @import("antfly_local_sources").storage_committed_history.SplitCut;
    pub fn splitHistoryCut(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: split_cut.Request, minimum_applied_index: u64) !?split_cut {
        if (minimum_applied_index == 0) return error.InvalidHistoryAdmission;
        const json = try std.json.Stringify.valueAlloc(alloc, split_cut.OrderedRead{ .request = request, .minimum_applied_index = minimum_applied_index }, .{});
        defer alloc.free(json);
        if (json.len > split_cut.max_read_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_split_history_cut(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        if (response.bytes().len > split_cut.max_read_bytes) return error.HistoryCorrupt;
        var parsed = try record_reader.parseFromSlice(?split_cut, alloc, response.bytes(), .{});
        defer parsed.deinit();
        if (parsed.value) |cut| if (!request.matches(cut)) return error.HistoryCorrupt;
        return parsed.value;
    }

    const merge_cut = @import("antfly_local_sources").storage_committed_history.MergeCut;
    pub fn mergeHistoryCut(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: merge_cut.Request, minimum_applied_index: u64) !?merge_cut {
        if (minimum_applied_index == 0) return error.InvalidHistoryAdmission;
        const json = try std.json.Stringify.valueAlloc(alloc, merge_cut.OrderedRead{ .request = request, .minimum_applied_index = minimum_applied_index }, .{});
        defer alloc.free(json);
        if (json.len > merge_cut.max_read_bytes) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_merge_history_cut(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        if (response.bytes().len > merge_cut.max_read_bytes) return error.HistoryCorrupt;
        var parsed = try record_reader.parseFromSlice(?merge_cut, alloc, response.bytes(), .{});
        defer parsed.deinit();
        if (parsed.value) |cut| if (!request.matches(cut)) return error.HistoryCorrupt;
        return parsed.value;
    }

    /// Decode into caller-owned page storage before releasing the ABI buffer.
    pub fn orderedHistoryPage(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_page.Request, minimum_applied_index: u64) !@import("antfly_local_sources").api_local_table_writes.table_write_source.history_page.Page {
        if (minimum_applied_index == 0) return error.InvalidHistoryAdmission;
        const wire = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_page_wire;
        const json = try std.json.Stringify.valueAlloc(alloc, wire.OrderedRead{ .request = request, .minimum_applied_index = minimum_applied_index }, .{});
        defer alloc.free(json);
        if (json.len > 4096) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_ordered_history_page(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        if (response.bytes().len > wire.max_bytes) return error.HistoryCorrupt;
        return wire.decode(alloc, response.bytes(), request);
    }

    pub fn orderedHistoryBootstrapPage(self: *Owner, alloc: std.mem.Allocator, table_name: []const u8, request: @import("antfly_local_sources").api_local_table_writes.table_write_source.history_page.BootstrapRequest, minimum_applied_index: u64) !@import("antfly_local_sources").api_local_table_writes.table_write_source.history_page.BootstrapPage {
        if (minimum_applied_index == 0) return error.InvalidHistoryAdmission;
        const wire = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_bootstrap_wire;
        const json = try std.json.Stringify.valueAlloc(alloc, wire.OrderedRead{ .request = request, .minimum_applied_index = minimum_applied_index }, .{});
        defer alloc.free(json);
        if (json.len > 4096) return error.InvalidArgument;
        var response: Response = .{};
        defer response.deinit();
        try statusToError(abi.antfly_storage_owner_ordered_history_bootstrap_page(self.handle, &.{ .table_name = .fromSlice(table_name), .request_json = .fromSlice(json) }, &response.buffer));
        if (response.bytes().len > wire.max_bytes) return error.HistoryCorrupt;
        return wire.decode(alloc, response.bytes(), request);
    }

    pub fn nativeFkGenerationControlJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_fk_generation_control_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(request_json),
        }, &response.buffer));
        return response;
    }

    pub fn nativeInitialChildControlJson(self: *Owner, table_name: []const u8, request_json: []const u8, operation_index: u64) !Response {
        if (operation_index < 1 or operation_index > 3) return error.InvalidArgument;
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_native_initial_child_control_json(self.handle, &.{
            .table_name = .fromSlice(table_name),
            .request_json = .fromSlice(request_json),
            .operation_term = 1,
            .operation_index = operation_index,
        }, &response.buffer));
        return response;
    }

    pub fn transactionStatus(
        self: *Owner,
        table_name: []const u8,
        txn_id: [16]u8,
    ) !abi.TxnStatus {
        var result: abi.TransactionStatusResult = .{};
        try statusToError(abi.antfly_storage_owner_transaction_status(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .txn_id = .{ .bytes = txn_id },
            },
            &result,
        ));
        if (result.version != abi.abi_version) return error.InvalidAbi;
        return result.status;
    }

    pub fn externalTransactionStatus(self: *Owner, table_name: []const u8, txn_id: [16]u8, owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner) !abi.TxnStatus {
        const encoded = try owner.encode();
        var result: abi.TransactionStatusResult = .{};
        try statusToError(abi.antfly_storage_owner_transaction_status(self.handle, &.{ .table_name = .fromSlice(table_name), .txn_id = .{ .bytes = txn_id }, .external_owner = .fromSlice(&encoded) }, &result));
        if (result.version != abi.abi_version) return error.InvalidAbi;
        return result.status;
    }

    pub const ExternalRetention = struct {
        status: abi.TxnStatus,
        coordinator: bool,
        prepared: bool,
        intents_resolved: bool,
        participants: std.json.Parsed([]const []const u8),
        pub fn deinit(self: *ExternalRetention) void {
            self.participants.deinit();
            self.* = undefined;
        }
    };

    pub fn externalTransactionRetention(self: *Owner, a: std.mem.Allocator, table: []const u8, group: u64, id: [16]u8, owner: @import("antfly_local_sources").storage_transactions.ExternalDecisionOwner, pin: @import("antfly_local_sources").storage_transactions.NativePhysicalPin) !ExternalRetention {
        const encoded_owner = try owner.encode();
        const encoded_pin = try pin.encode();
        var result: abi.TransactionStatusResult = .{};
        defer abi.antfly_storage_owner_buffer_destroy(&result.participants_json);
        try statusToError(abi.antfly_storage_owner_transaction_status(self.handle, &.{ .table_name = .fromSlice(table), .txn_id = .{ .bytes = id }, .external_owner = .fromSlice(&encoded_owner), .include_retention = 1, .retention_group_id = group, .retention_native_pin = .fromSlice(&encoded_pin) }, &result));
        return decodeExternalRetention(a, &result);
    }

    fn decodeExternalRetention(a: std.mem.Allocator, result: *const abi.TransactionStatusResult) !ExternalRetention {
        if (result.version != abi.abi_version or result.retention_included != 1 or result.coordinator > 1 or result.prepared > 1 or result.intents_resolved > 1 or result.participant_count > 64 or result.participants_json.len > abi.max_retention_participants_bytes) return error.InvalidResponse;
        var parsed = try record_reader.parseFromSlice([]const []const u8, a, result.participants_json.slice(), .{ .allocate = .alloc_always });
        errdefer parsed.deinit();
        if (parsed.value.len != result.participant_count) return error.InvalidResponse;
        for (parsed.value, 0..) |member, index| {
            if (member.len == 0) return error.InvalidResponse;
            for (parsed.value[0..index]) |previous| if (std.mem.eql(u8, member, previous)) return error.InvalidResponse;
        }
        return .{ .status = result.status, .coordinator = result.coordinator == 1, .prepared = result.prepared == 1, .intents_resolved = result.intents_resolved == 1, .participants = parsed };
    }

    pub fn waitForSync(self: *Owner, table_name: []const u8, sync_level: abi.SyncLevel) !void {
        return try self.waitForSyncWithCancellation(table_name, sync_level, .none);
    }

    pub fn waitForSyncWithCancellation(self: *Owner, table_name: []const u8, sync_level: abi.SyncLevel, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        return self.waitForSyncTargetWithCancellation(table_name, sync_level, null, cancellation);
    }

    pub fn waitForSyncTargetWithCancellation(self: *Owner, table_name: []const u8, sync_level: abi.SyncLevel, target: ?*abi.SyncTarget, cancellation: @import("antfly_cancellation").CancellationToken) !void {
        const Callback = struct {
            fn cancelled(ptr: ?*anyopaque) callconv(.c) u8 {
                const token: *const @import("antfly_cancellation").CancellationToken = @ptrCast(@alignCast(ptr.?));
                return @intFromBool(token.isCancelled());
            }
        };
        try statusToError(abi.antfly_storage_owner_wait_for_sync(
            self.handle,
            &.{
                .target = target,
                .sync_level = @backingInt(sync_level),
                .table_name = .fromSlice(table_name),
                .cancellation_ctx = @ptrCast(@constCast(&cancellation)),
                .cancellation_fn = Callback.cancelled,
            },
        ));
    }

    pub fn applyHotStandbyReplicationRecord(
        self: *Owner,
        table_name: []const u8,
        record: HotStandbyReplicationRecord,
    ) !void {
        try statusToError(abi.antfly_storage_owner_apply_hot_standby_replication_record(
            self.handle,
            &.{
                .flags = record.flags,
                .table_name = .fromSlice(table_name),
                .record_kind = record.record_kind,
                .payload_codec = record.payload_codec,
                .cluster_id = record.cluster_id,
                .shard_id = record.shard_id,
                .table_id = record.table_id,
                .timeline_id = record.timeline_id,
                .epoch = record.epoch,
                .lsn = record.lsn,
                .previous_lsn = record.previous_lsn,
                .commit_timestamp_ns = record.commit_timestamp_ns,
                .payload = .fromSlice(record.payload),
            },
        ));
    }

    pub fn backupJson(
        self: *Owner,
        table_name: []const u8,
        backup_root: []const u8,
        backup_id: []const u8,
        format: abi.BackupFormat,
    ) !Response {
        return self.backupWithControl(.{ .format = @backingInt(format), .table_name = .fromSlice(table_name), .backup_root = .fromSlice(backup_root), .backup_id = .fromSlice(backup_id) });
    }

    pub fn backupWithControl(self: *Owner, request: abi.BackupRequest) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_backup_json(
            self.handle,
            &request,
            &response.buffer,
        ));
        return response;
    }

    pub fn backupPinControlJson(self: *Owner, request: abi.ControlledJsonOperationRequest) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_backup_pin_control_json(self.handle, &request, &response.buffer));
        return response;
    }

    pub fn prepareSourcePinPublicationJson(self: *Owner, request: abi.ControlledJsonOperationRequest) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_source_pin_publication_json(self.handle, &request, &response.buffer));
        return response;
    }

    pub fn sourceArtifactJson(self: *Owner, request: abi.ControlledJsonOperationRequest) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_source_artifact_json(self.handle, &request, &response.buffer));
        return response;
    }

    pub fn onlineMergeIoJson(self: *Owner, request: abi.ControlledJsonOperationRequest) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_online_merge_io_json(self.handle, &request, &response.buffer));
        return response;
    }

    pub fn repairRestore(self: *Owner, request: *const abi.RestorePrepareRequest) !void {
        try statusToError(abi.antfly_storage_owner_restore_repair(self.handle, request));
    }

    pub const QueryOptions = struct {
        execution_deadline_ns: ?u64 = null,
        cancellation_ctx: ?*anyopaque = null,
        cancellation_fn: ?abi.CancellationCheckFn = null,
        execution: abi.LocalQueryExecutionOptions = .{},
    };

    pub fn queryJson(self: *Owner, table_name: []const u8, request_json: []const u8) !QueryResponse {
        return self.queryJsonWithOptions(table_name, request_json, .{});
    }

    pub fn queryJsonWithOptions(self: *Owner, table_name: []const u8, request_json: []const u8, options: QueryOptions) !QueryResponse {
        var control = controlledRequest(table_name, request_json, options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn);
        control.version = abi.query_request_version;
        return @import("local_query_client").executeOwner(self.handle, .{
            .control = control,
            .execution_options = options.execution,
        });
    }

    pub fn lookupJson(self: *Owner, table_name: []const u8, request_json: []const u8) !VersionedResponse {
        var response: VersionedResponse = .{};
        try statusToError(abi.antfly_storage_owner_lookup_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
            },
            &response.response,
        ));
        return response;
    }

    pub fn scanStream(self: *Owner, table_name: []const u8, request_json: []const u8, sink: @import("antfly_local_sources").runtime_scan_sink.ScanStreamSink) !void {
        return self.scanStreamWithOptions(table_name, request_json, sink, .{});
    }

    pub fn scanStreamWithOptions(self: *Owner, table_name: []const u8, request_json: []const u8, sink: @import("antfly_local_sources").runtime_scan_sink.ScanStreamSink, options: QueryOptions) !void {
        const Bridge = struct {
            sink: @import("antfly_local_sources").runtime_scan_sink.ScanStreamSink,
            failure: ?anyerror = null,
            fn start(ptr: ?*anyopaque) callconv(.c) u8 {
                const bridge: *@This() = @ptrCast(@alignCast(ptr.?));
                bridge.sink.start() catch |err| {
                    bridge.failure = err;
                    return 0;
                };
                return 1;
            }
            fn write(ptr: ?*anyopaque, bytes: abi.BorrowedBytes) callconv(.c) u8 {
                const bridge: *@This() = @ptrCast(@alignCast(ptr.?));
                bridge.sink.write(bytes.slice()) catch |err| {
                    bridge.failure = err;
                    return 0;
                };
                return 1;
            }
        };
        var bridge = Bridge{ .sink = sink };
        var failure: abi.FailureIdentity = .{};
        const request = controlledRequest(table_name, request_json, options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn);
        const status = abi.antfly_storage_owner_scan_stream(self.handle, &request, &.{ .context = &bridge, .start = Bridge.start, .write = Bridge.write }, &failure);
        if (bridge.failure) |err| return err;
        try acceptStorageOwnerFailure(status, failure, "storage-owner scan");
    }

    pub fn scanNdjson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        return self.scanNdjsonWithOptions(table_name, request_json, .{});
    }

    pub fn scanNdjsonWithOptions(self: *Owner, table_name: []const u8, request_json: []const u8, options: QueryOptions) !Response {
        var response: Response = .{};
        const request = controlledRequest(table_name, request_json, options.execution_deadline_ns, options.cancellation_ctx, options.cancellation_fn);
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_scan_ndjson(
            self.handle,
            &request,
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner scan");
        return response;
    }

    pub fn sqlMaintenanceJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_sql_maintenance_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
            },
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner SQL maintenance");
        return response;
    }

    pub fn graphMetricMaintenanceJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_graph_metric_maintenance_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
            },
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner graph metric maintenance");
        return response;
    }

    pub fn resolverOperationJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_resolver_operation_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
            },
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner resolver operation");
        return response;
    }

    pub fn preflightJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_preflight_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
            },
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner preflight");
        return response;
    }

    pub fn textStatsJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_text_stats_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
            },
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner text stats");
        return response;
    }

    pub fn algebraicPartialsJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const status = abi.antfly_storage_owner_algebraic_partials_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
            },
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner algebraic partials");
        return response;
    }

    pub fn graphExpandJson(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
        execution_deadline_ns: ?u64,
        cancellation_ctx: ?*anyopaque,
        cancellation_fn: ?abi.CancellationCheckFn,
    ) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const request = controlledRequest(table_name, request_json, execution_deadline_ns, cancellation_ctx, cancellation_fn);
        const status = abi.antfly_storage_owner_graph_expand_json(
            self.handle,
            &request,
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner graph expand");
        return response;
    }

    pub fn graphHydrateJson(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
        execution_deadline_ns: ?u64,
        cancellation_ctx: ?*anyopaque,
        cancellation_fn: ?abi.CancellationCheckFn,
    ) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const request = controlledRequest(table_name, request_json, execution_deadline_ns, cancellation_ctx, cancellation_fn);
        const status = abi.antfly_storage_owner_graph_hydrate_json(
            self.handle,
            &request,
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner graph hydrate");
        return response;
    }

    pub fn graphEdgesJson(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
        execution_deadline_ns: ?u64,
        cancellation_ctx: ?*anyopaque,
        cancellation_fn: ?abi.CancellationCheckFn,
    ) !Response {
        var response: Response = .{};
        var failure: abi.FailureIdentity = .{};
        const request = controlledRequest(table_name, request_json, execution_deadline_ns, cancellation_ctx, cancellation_fn);
        const status = abi.antfly_storage_owner_graph_edges_json(
            self.handle,
            &request,
            &response.buffer,
            &failure,
        );
        try acceptStorageOwnerFailure(status, failure, "storage-owner graph edges");
        return response;
    }

    pub fn documentArtifactManifestJson(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
    ) !Response {
        var response: Response = .{};
        const request = operationRequest(table_name, request_json);
        try statusToError(abi.antfly_storage_owner_document_artifact_manifest_json(
            self.handle,
            &request,
            &response.buffer,
        ));
        return response;
    }

    pub fn documentArtifactManifestsJson(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
    ) !Response {
        var response: Response = .{};
        const request = operationRequest(table_name, request_json);
        try statusToError(abi.antfly_storage_owner_document_artifact_manifests_json(
            self.handle,
            &request,
            &response.buffer,
        ));
        return response;
    }

    pub fn vectorMigrationJson(self: *Owner, table_name: []const u8, request_json: []const u8) !Response {
        var response: Response = .{};
        const request = operationRequest(table_name, request_json);
        try statusToError(abi.antfly_storage_owner_vector_migration_json(self.handle, &request, &response.buffer));
        return response;
    }

    pub fn artifactOperationJson(
        self: *Owner,
        table_name: []const u8,
        operation: abi.ArtifactOperation,
        request_json: []const u8,
        cancellation_ctx: ?*anyopaque,
        cancellation_fn: ?abi.CancellationCheckFn,
        defer_durable_index_repair_execution: bool,
    ) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_artifact_operation_json(
            self.handle,
            &.{
                .operation = @backingInt(operation),
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
                .cancellation_ctx = cancellation_ctx,
                .cancellation_fn = cancellation_fn,
                .defer_durable_index_repair_execution = @intFromBool(defer_durable_index_repair_execution),
            },
            &response.buffer,
        ));
        return response;
    }

    pub fn runtimeStatusJson(self: *Owner, table_name: []const u8) !Response {
        var response: Response = .{};
        const request = operationRequest(table_name, "");
        try statusToError(abi.antfly_storage_owner_runtime_status_json(
            self.handle,
            &request,
            &response.buffer,
        ));
        return response;
    }

    pub fn observedDynamicFieldCapabilitySetsJson(
        self: *Owner,
        table_name: []const u8,
        request_json: []const u8,
        execution_deadline_ns: ?u64,
        cancellation_ctx: ?*anyopaque,
        cancellation_fn: ?abi.CancellationCheckFn,
    ) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_observed_dynamic_field_capability_sets_json(
            self.handle,
            &.{
                .table_name = .fromSlice(table_name),
                .request_json = .fromSlice(request_json),
                .execution_deadline_ns = execution_deadline_ns orelse 0,
                .has_execution_deadline = @intFromBool(execution_deadline_ns != null),
                .cancellation_ctx = cancellation_ctx,
                .cancellation_fn = cancellation_fn,
            },
            &response.buffer,
        ));
        return response;
    }

    pub fn restoreStateJson(self: *Owner, table_name: []const u8) !?Response {
        var response: Response = .{};
        const request = operationRequest(table_name, "");
        const status = abi.antfly_storage_owner_restore_state_json(
            self.handle,
            &request,
            &response.buffer,
        );
        if (status == .not_found) return null;
        try statusToError(status);
        return response;
    }

    pub fn textMemoryJson(self: *Owner, table_name: []const u8) !Response {
        var response: Response = .{};
        try statusToError(abi.antfly_storage_owner_text_memory_json(
            self.handle,
            &.{ .table_name = .fromSlice(table_name) },
            &response.buffer,
        ));
        return response;
    }

    pub fn maintenance(
        self: *Owner,
        table_name: []const u8,
        action: abi.MaintenanceAction,
    ) !abi.MaintenanceResult {
        var result: abi.MaintenanceResult = .{};
        try statusToError(abi.antfly_storage_owner_maintenance(
            self.handle,
            &.{
                .action = @backingInt(action),
                .table_name = .fromSlice(table_name),
            },
            &result,
        ));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        return result;
    }

    pub fn captureHotStandbySeedSnapshot(self: *Owner, table_name: []const u8, token: []const u8, destination: []const u8) !void {
        var result: abi.MaintenanceResult = .{};
        try statusToError(abi.antfly_storage_owner_maintenance(self.handle, &.{
            .action = @backingInt(abi.MaintenanceAction.capture_ha_seed_snapshot),
            .table_name = .fromSlice(table_name),
            .snapshot_token = .fromSlice(token),
            .destination_root = .fromSlice(destination),
        }, &result));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
    }

    pub fn prepareHotStandbySeedSnapshot(
        self: *Owner,
        table_name: []const u8,
        deadline_ns: u64,
    ) !void {
        var result: abi.MaintenanceResult = .{};
        try statusToError(abi.antfly_storage_owner_maintenance(
            self.handle,
            &.{
                .action = @backingInt(abi.MaintenanceAction.prepare_ha_seed_snapshot),
                .table_name = .fromSlice(table_name),
                .deadline_ns = deadline_ns,
            },
            &result,
        ));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
    }
};

pub const HotStandbyReplicationRecord = struct {
    record_kind: u16,
    payload_codec: u16,
    flags: u32 = 0,
    cluster_id: u64,
    shard_id: u64 = 0,
    table_id: u64 = 0,
    timeline_id: u64,
    epoch: u64,
    lsn: u64,
    previous_lsn: u64,
    commit_timestamp_ns: i64 = 0,
    payload: []const u8 = &.{},
};

pub const NativeSnapshotCapture = struct {
    handle: ?*anyopaque,
    pub fn bindLease(self: *NativeSnapshotCapture, ctx: ?*anyopaque, release: *const fn (?*anyopaque) callconv(.c) void) !void {
        try statusToError(abi.antfly_storage_snapshot_capture_bind_lease(self.handle, ctx, release));
    }
    pub fn deinit(self: *NativeSnapshotCapture) void {
        abi.antfly_storage_snapshot_capture_destroy(self.handle);
        self.handle = null;
    }
};

pub const Snapshot = struct {
    handle: ?*anyopaque,

    pub fn prepare(request: abi.SnapshotPrepareRequest) !Snapshot {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_storage_snapshot_prepare(&request, &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    pub fn prepareImport(request: abi.SnapshotPrepareRequest, origin: [32]u8) !Snapshot {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_storage_snapshot_prepare_import(&request, &origin, &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    pub fn prepareQuePaxaEnrollment(request: abi.QuePaxaEnrollmentPrepareRequest) !Snapshot {
        var handle: ?*anyopaque = null;
        try statusToError(abi.antfly_storage_snapshot_prepare_quepaxa_enrollment(&request, &handle));
        return .{ .handle = handle orelse return error.StorageKernelFailure };
    }

    pub fn prepareRestore(request: abi.RestorePrepareRequest) !RestorePreparation {
        var result: abi.RestorePrepareResult = .{};
        try statusToError(abi.antfly_storage_restore_prepare(&request, &result));
        if (result.version != abi.abi_version) return error.InvalidAbiVersion;
        return switch (result.state) {
            .prepared => .{ .prepared = .{
                .handle = result.snapshot orelse return error.StorageKernelFailure,
            } },
            .already_imported => blk: {
                if (result.snapshot != null) return error.StorageKernelFailure;
                break :blk .already_imported;
            },
        };
    }

    pub fn reconcileRestore(request: abi.RestorePrepareRequest) !void {
        try statusToError(abi.antfly_storage_restore_reconcile(&request));
    }

    pub fn applyRestoreBootstrap(request: abi.RestoreBootstrapRequest) !void {
        try statusToError(abi.antfly_storage_restore_apply_bootstrap(&request));
    }

    pub fn promote(self: *Snapshot) !void {
        try statusToError(abi.antfly_storage_snapshot_promote(self.handle));
    }

    pub fn publishPrepared(self: *Snapshot) !bool {
        var result: abi.SnapshotPublishResult = .{};
        try statusToError(abi.antfly_storage_snapshot_publish_prepared(self.handle, &result));
        return result.durability_uncertain != 0;
    }

    pub fn commit(self: *Snapshot) !void {
        try statusToError(abi.antfly_storage_snapshot_commit(self.handle));
    }

    pub fn rollback(self: *Snapshot) !void {
        try statusToError(abi.antfly_storage_snapshot_rollback(self.handle));
    }

    pub fn deinit(self: *Snapshot) void {
        abi.antfly_storage_snapshot_destroy(self.handle);
        self.* = undefined;
    }
};

pub const RestorePreparation = union(enum) {
    prepared: Snapshot,
    already_imported,
};

fn operationRequest(
    table_name: []const u8,
    request_json: []const u8,
) abi.JsonOperationRequest {
    return .{
        .table_name = .fromSlice(table_name),
        .request_json = .fromSlice(request_json),
    };
}

fn controlledRequest(
    table_name: []const u8,
    request_json: []const u8,
    execution_deadline_ns: ?u64,
    cancellation_ctx: ?*anyopaque,
    cancellation_fn: ?abi.CancellationCheckFn,
) abi.ControlledJsonOperationRequest {
    return .{
        .table_name = .fromSlice(table_name),
        .request_json = .fromSlice(request_json),
        .execution_deadline_ns = execution_deadline_ns orelse 0,
        .has_execution_deadline = @intFromBool(execution_deadline_ns != null),
        .cancellation_ctx = cancellation_ctx,
        .cancellation_fn = cancellation_fn,
    };
}

fn acceptStorageOwnerFailure(
    status: abi.Status,
    failure: abi.FailureIdentity,
    label: []const u8,
) !void {
    const version = if (failure.boundary == .local_query) abi.query_abi_version else abi.abi_version;
    error_identity.validateFailureEnvelope(status, &failure, version) catch |err| {
        std.log.err(
            "{s} returned inconsistent failure identity status={s} identity_status={s} boundary={s} version={d} operation={d} error={s} hash={x}",
            .{
                label,
                @tagName(status),
                @tagName(failure.status),
                @tagName(failure.boundary),
                failure.boundary_version,
                failure.operation,
                failure.boundedErrorName(),
                failure.error_name_hash,
            },
        );
        return err;
    };
    if (status != .ok and failure.boundary != .storage_owner and failure.boundary != .local_query) {
        std.log.err("{s} returned failure from unexpected boundary={s}", .{ label, @tagName(failure.boundary) });
        return error.InvalidBoundaryFailureIdentity;
    }
    statusToError(status) catch |err| {
        if (status == .internal and failure.error_name_len != 0) {
            std.log.err("{s} failed boundary={s} operation={d} provider_error={s} hash={x}", .{
                label,
                @tagName(failure.boundary),
                failure.operation,
                failure.errorName(),
                failure.error_name_hash,
            });
        }
        return err;
    };
}

pub fn statusToError(status: abi.Status) !void {
    return error_identity.statusToError(status);
}

test "storage kernel aggregation statuses preserve error identity" {
    try std.testing.expectError(error.InvalidAggregation, statusToError(.invalid_aggregation));
    try std.testing.expectError(error.UnsupportedAggregation, statusToError(.unsupported_aggregation));
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, statusToError(.query_candidate_budget_exceeded));
    try std.testing.expectError(error.InvalidIndexConfig, statusToError(.invalid_index_config));
    try std.testing.expectError(error.AlgebraicPlannerScanTooLarge, statusToError(.algebraic_planner_scan_too_large));
    try std.testing.expectError(error.AlgebraicResultBucketLimit, statusToError(.algebraic_result_bucket_limit));
    try std.testing.expectError(error.InvalidAlgebraicTensorExpr, statusToError(.invalid_algebraic_tensor_expr));
    try std.testing.expectError(error.InvalidAlgebraicTensorRow, statusToError(.invalid_algebraic_tensor_row));
}

test "SQL relation lifetime native retained status requires explicit complete role and exact bounded roster" {
    const a = std.testing.allocator;
    var result: abi.TransactionStatusResult = .{};
    try std.testing.expectError(error.InvalidResponse, Owner.decodeExternalRetention(a, &result));
    result.retention_included = 1;
    result.status = .aborted;
    result.intents_resolved = 1;
    const body = try a.dupe(u8, "[\"rows:72\"]");
    defer a.free(body);
    result.participant_count = 1;
    result.participants_json = .{ .ptr = body.ptr, .len = body.len };
    var valid = try Owner.decodeExternalRetention(a, &result);
    defer valid.deinit();
    try std.testing.expect(!valid.coordinator and valid.status == .aborted and valid.intents_resolved);
    try std.testing.expectEqualStrings("rows:72", valid.participants.value[0]);
    result.coordinator = 2;
    try std.testing.expectError(error.InvalidResponse, Owner.decodeExternalRetention(a, &result));
    result.coordinator = 0;
    result.participant_count = 2;
    try std.testing.expectError(error.InvalidResponse, Owner.decodeExternalRetention(a, &result));
    const duplicate = try a.dupe(u8, "[\"rows:72\",\"rows:72\"]");
    defer a.free(duplicate);
    result.participants_json = .{ .ptr = duplicate.ptr, .len = duplicate.len };
    try std.testing.expectError(error.InvalidResponse, Owner.decodeExternalRetention(a, &result));
    result.retention_included = 0;
    try std.testing.expectError(error.InvalidResponse, Owner.decodeExternalRetention(a, &result));
}
