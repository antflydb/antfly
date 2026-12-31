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

//! Metadata port used by the API kernel, hosted catalog servers and data
//! gateways. The vtable describes the application surface. Session bindings
//! supply local operations, and a remote host can narrow negotiated features.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const convergence = @import("../metadata/catalog_convergence.zig");
const CatalogWait = convergence.Request;
const table_callbacks = @import("../metadata/catalog_tables.zig");
const table_mutations = @import("../metadata/table_definition_mutations.zig");
const join_planning = @import("join_planning.zig");
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const api_operation = @import("antfly_local_sources").api_operation;
const backups_api = @import("backups.zig");
const restore_staging = @import("../metadata/restore_staging.zig");
const cluster = @import("cluster.zig");
const metadata_api = @import("../metadata/api.zig");
const metadata_authority = @import("../metadata/authority.zig");
const extension_domain = @import("../extensions/mod.zig");
const metadata_table_manager = @import("../metadata/table_manager.zig");
const table_catalog = @import("table_catalog.zig");
const tables_api = @import("tables.zig");
const table_router = @import("table_router.zig");
const metadata_service = @import("../metadata/service.zig");
const metadata_table_topology_mutations = @import("../metadata/table_topology_mutations.zig");
const metadata_server = @import("../metadata/server.zig");
const runtime_callback_abi = @import("antfly_local_sources").runtime_callback_abi;
const extension_lifecycle = @import("../extensions/lifecycle.zig");

pub const StatusSource = struct {
    /// Restrict the capabilities of this host after the session store is
    /// attached. Never add a capability absent from the service or its peers.
    pub fn forHostedSessions(self: StatusSource, catalog_authority: bool) StatusSource {
        var source = self;
        source.enabled_catalog_features &= metadata_api.catalog_capabilities.hosted(catalog_authority);
        return source;
    }

    /// Remote hosts publish a negotiated subset without mutating shared
    /// callback tables or probing the network in the middle of admission.
    pub inline fn supports(self: StatusSource, comptime feature: metadata_api.catalog_capabilities.Feature) bool {
        if (self.enabled_catalog_features & metadata_api.catalog_capabilities.bit(feature) == 0) return false;
        if (!@field(self.vtable, metadata_api.catalog_capabilities.fieldName(feature))) return false;
        const current = self.negotiated_catalog_features orelse return true;
        return (current(self.ptr) & metadata_api.catalog_capabilities.bit(feature)) != 0;
    }

    ptr: *anyopaque,
    enabled_catalog_features: u32 = metadata_api.catalog_capabilities.all,

    negotiated_catalog_features: ?*const fn (*anyopaque) u32 = null,
    /// Optional operator observation. SQL admission always takes its own cut.
    ranked_sql_ready: ?*const fn (*anyopaque, std.mem.Allocator) anyerror!bool = null,
    vtable: *const VTable,
    standalone_hot_standby: ?@import("standalone_hot_standby.zig").Port = null,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,
    /// Routing is carried as one complete capability. Admin-only sources leave
    /// it null; production constructors never assemble it from independent
    /// optional callbacks.
    routing: ?table_catalog.CatalogRoutingSource = null,
    changefeeds: ?@import("changefeed_metadata.zig").Port = null,
    pg_publications: ?@import("../metadata/pg_publication.zig").Port = null,

    pub const VTable = struct {
        supports_query_definitions: bool = false,
        supports_index_annotations: bool = false,
        /// Tagged stored-view resolution, not a claim that a physical engine
        /// or older metadata peer can publish/serve view records.
        supports_sql_views: bool = false,
        /// Requires complete native admission AND portable allocator-state
        /// transport. Kept false by production constructors until qualified.
        supports_sql_sequences: bool = false,
        supports_sql_routines: bool = false,
        supports_sql_casts: bool = false,
        supports_sql_types: bool = false,
        supports_sql_authorization: bool = false,
        /// Native connection command enrollment, fencing and durable cleanup.
        /// Discovery still verifies the metadata decoder/capability barrier.
        supports_sql_command_ownership: bool = false,
        supports_graph_authority_probe: bool = false,
        /// Hosting requires native existence, definition CAS and policy authority.
        supports_object_tables: bool = false,
        supports_resolver_catalog_read: bool = false,
        supports_resolver_authority: bool = false,
        acquire_join_planning: ?*const fn (*anyopaque, table_router.RouteBudget) anyerror!?*join_planning.Generation = null,
        tracks_sql_submission: bool = false,
        supports_published_native_inventory: bool = false,
        supports_changefeed_pressure: bool = false,
        system_catalog: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, context: api_operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) anyerror![]u8 = null,

        privacy_mutation: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, []const u8, ?[]const u8, bool, api_operation.RequestContext) anyerror!@import("privacy.zig").Response = null,
        privacy_authority: ?*const fn (*anyopaque) anyerror!?metadata_table_manager.PrivacyAuthority = null,
        replace_privacy_definition: ?*const fn (*anyopaque, metadata_table_manager.PrivacyAuthority, metadata_table_manager.TableRecord, metadata_table_manager.TableRecord) anyerror!void = null,
        privacy_work: ?*const fn (*anyopaque, std.mem.Allocator, i64) anyerror!?metadata_table_manager.PrivacyWork = null,
        table_record: ?*const fn (*anyopaque, std.mem.Allocator, []const u8) anyerror!?metadata_table_manager.TableRecord = null,
        acknowledge_catalog_replay: ?*const fn (*anyopaque, api_operation.RequestContext) anyerror!void = null,
        status: *const fn (ptr: *anyopaque) anyerror!metadata_api.MetadataStatus,
        admin_snapshot: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot = null,
        /// Exact native control destination, owned by caller; never a row or Raft route capability.
        native_owner_data_uri: ?*const fn (*anyopaque, std.mem.Allocator, u64, u64, api_operation.RequestContext) anyerror!?[]u8 = null,
        /// Complete catalog and store capabilities without detailed inventories.
        control_snapshot: ?*const fn (ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot = null,
        cached_admin_snapshot: ?*const fn (ptr: *anyopaque) anyerror!?metadata_api.AdminSnapshot = null,
        linearizable_snapshot: ?*const fn (ptr: *anyopaque, request: api_operation.RequestContext) anyerror!?metadata_api.AdminSnapshot = null,
        free_admin_snapshot: ?*const fn (ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void = null,
        routing_snapshot: ?*const fn (ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        linearizable_routing_snapshot: ?*const fn (ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot = null,
        free_routing_snapshot: ?*const fn (ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void = null,
        create_table: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) anyerror!void = null,
        create_table_with_receipt: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) anyerror!?@import("../metadata/topology_protocol.zig").CreateReceipt = null,
        replace_table_definition: ?*const fn (ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) anyerror!void = null,
        /// Whether this backend can ever replicate a non-empty
        /// `replication_sources` definition right now (an HA hot-standby
        /// primary cannot). `null` means the backend has no such
        /// restriction — cluster mode and every existing fixture.
        replication_sources_supported: ?*const fn (ptr: *anyopaque) anyerror!bool = null,
        publish_vector_migration_table: ?*const fn (ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) anyerror!void = null,
        begin_vector_migration_command: ?*const fn (ptr: *anyopaque, table_name: []const u8) anyerror!void = null,
        end_vector_migration_command: ?*const fn (ptr: *anyopaque, table_name: []const u8) void = null,
        replace_table_definition_stamped: ?*const fn (ptr: *anyopaque, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) anyerror!?metadata_api.CatalogMutationStamp = null,
        get_lake_index_lifecycle: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_id: u64, request: api_operation.RequestContext) anyerror![]u8 = null,
        mutate_lake_index_lifecycle: ?*const fn (ptr: *anyopaque, table_id: u64, revision: u64, mutation: @import("../metadata/lake_index_lifecycle.zig").Mutation, request: api_operation.RequestContext) anyerror!void = null,
        get_backup_cohort: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, job_id: u64, request: api_operation.RequestContext) anyerror!?[]u8 = null,
        list_backup_cohorts: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, after: ?[]const u8, limit: usize, request: api_operation.RequestContext) anyerror![]@import("antfly_local_sources").storage_docstore.OwnedKVPair = null,
        compare_and_set_backup_cohort: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, write: @import("../metadata/storage/apply_store.zig").BackupCohortWrite, request: api_operation.RequestContext) anyerror!void = null,
        get_restore_staging: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, id: [16]u8, request: api_operation.RequestContext) anyerror!?[]u8 = null,
        get_restore_staging_authority: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, input: @import("../metadata/restore_staging.zig").AuthorityRequest, request: api_operation.RequestContext) anyerror!@import("../metadata/restore_staging.zig").AuthorityResponse = null,
        get_restore_staging_progress: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, id: [16]u8, request: api_operation.RequestContext) anyerror!?@import("../metadata/restore_staging.zig").Progress = null,
        get_restore_staging_receipt: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, id: [16]u8, state: @import("../metadata/restore_staging.zig").State, owner_group: u64, request: api_operation.RequestContext) anyerror!?[]u8 = null,
        apply_restore_staging: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, command_json: []const u8, request: api_operation.RequestContext) anyerror![]u8 = null,
        restore_table: ?*const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            request: api_operation.RequestContext,
            table_name: []const u8,
            location_uri: []const u8,
            connection: []const u8,
            artifact_backup_id: []const u8,
            manifest: *const backups_api.TableBackupManifest,
        ) anyerror!void = null,
        drop_table: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8) anyerror!void = null,
        drop_table_exact: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, target: @import("../metadata/topology_protocol.zig").DropTarget) anyerror!metadata_table_topology_mutations.DropResult = null,
        update_schema: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) anyerror!void = null,
        update_schema_versioned: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) anyerror!u32 = null,
        update_schema_versioned_expected: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8, expected_version: ?u32) anyerror!u32 = null,
        mutate_schema: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, mode: tables_api.SchemaMutationMode, body: []const u8, expected_version: ?u32) anyerror!tables_api.SchemaMutationResult = null,
        create_index: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) anyerror!void = null,
        drop_index: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) anyerror!void = null,
        drop_index_stamped: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) anyerror!?metadata_api.CatalogMutationStamp = null,
        put_artifact_enrichment: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, artifact_name: []const u8, enrichment_json: []const u8) anyerror!void = null,
        delete_artifact_enrichment: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, table_name: []const u8, artifact_name: []const u8) anyerror!void = null,
        wait_catalog: ?*const fn (ptr: *anyopaque, request: CatalogWait) anyerror!void = null,
        run_round: ?*const fn (ptr: *anyopaque) anyerror!void = null,
        get_join_shuffle_lease: ?*const fn (ptr: *anyopaque, job_id: u64) anyerror!?metadata_table_manager.ShuffleJoinLeaseRecord = null,
        upsert_join_shuffle_lease: ?*const fn (ptr: *anyopaque, record: metadata_table_manager.ShuffleJoinLeaseRecord) anyerror!void = null,
        remove_join_shuffle_lease: ?*const fn (ptr: *anyopaque, job_id: u64) anyerror!void = null,
        install_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.InstallExtensionRequest) anyerror!extension_domain.InstalledExtension = null,
        update_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.UpdateExtensionRequest) anyerror!extension_domain.InstalledExtension = null,
        drop_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.DropExtensionRequest) anyerror!void = null,
        enable_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) anyerror!extension_domain.InstalledExtension = null,
        disable_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) anyerror!extension_domain.InstalledExtension = null,
        configure_extension: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.ConfigureExtensionRequest) anyerror!extension_domain.InstalledExtension = null,
        restore_extensions: ?*const fn (ptr: *anyopaque, alloc: std.mem.Allocator, installed: []const extension_domain.InstalledExtension, members: []const extension_domain.ExtensionMember, dependencies: []const extension_domain.ExtensionDependency) anyerror!void = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn acquireJoinPlanning(self: StatusSource, budget: table_router.RouteBudget) !?*join_planning.Generation {
        try budget.check();
        const capture = self.vtable.acquire_join_planning orelse return null;
        return try BoundaryAbi.call("acquire_join_planning", self.boundary_dispatch, capture, .{ self.ptr, budget });
    }

    /// The shared public data-admission boundary. Ownership is captured with
    /// catalog identity, so every HTTP/MCP/SQL resolver gets the same decision.
    pub fn forwardPrivacyMutation(self: StatusSource, a: std.mem.Allocator, table: []const u8, body: []const u8, if_match: ?[]const u8, scan: bool, request: api_operation.RequestContext) !?@import("privacy.zig").Response {
        const call = self.vtable.privacy_mutation orelse return null;
        return try BoundaryAbi.call("privacy_mutation", self.boundary_dispatch, call, .{ self.ptr, a, table, body, if_match, scan, request });
    }

    pub fn replacePrivacyDefinition(self: StatusSource, authority: metadata_table_manager.PrivacyAuthority, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
        const call = self.vtable.replace_privacy_definition orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("replace_privacy_definition", self.boundary_dispatch, call, .{ self.ptr, authority, expected, replacement });
    }
    pub fn privacyAuthority(self: StatusSource) !?metadata_table_manager.PrivacyAuthority {
        const call = self.vtable.privacy_authority orelse return null;
        return BoundaryAbi.call("privacy_authority", self.boundary_dispatch, call, .{self.ptr});
    }
    pub fn nextPrivacyWork(self: StatusSource, a: std.mem.Allocator, now: i64) !?metadata_table_manager.PrivacyWork {
        const call = self.vtable.privacy_work orelse return null;
        return BoundaryAbi.call("privacy_work", self.boundary_dispatch, call, .{ self.ptr, a, now });
    }
    pub fn acknowledgeCatalogReplay(self: StatusSource, context: api_operation.RequestContext) !void {
        try context.ensureActive();
        if (self.vtable.acknowledge_catalog_replay) |call|
            try BoundaryAbi.call("acknowledge_catalog_replay", self.boundary_dispatch, call, .{ self.ptr, context });
    }

    pub fn tableRecord(self: StatusSource, a: std.mem.Allocator, name: []const u8) !?metadata_table_manager.TableRecord {
        if (self.vtable.table_record) |call| return BoundaryAbi.call("table_record", self.boundary_dispatch, call, .{ self.ptr, a, name });
        var snapshot = (try self.adminSnapshot()) orelse return null;
        defer self.freeAdminSnapshot(&snapshot);
        const table = tables_api.findTableByName(&snapshot, name) orelse return null;
        return try metadata_table_manager.cloneTable(a, table.*);
    }

    const checkpoint_control = @import("../metadata/managed_checkpoint_client.zig");

    /// Internal administrative mutation. Preserve the caller's credentials,
    /// cancellation and deadline through the normal authenticated catalog.
    pub fn changeManagedCheckpoint(self: StatusSource, alloc: std.mem.Allocator, context: api_operation.RequestContext, command: *const checkpoint_control.Command) !checkpoint_control.Progress {
        return checkpoint_control.submit(self, alloc, context, command);
    }

    pub fn systemCatalog(self: StatusSource, alloc: std.mem.Allocator, context: api_operation.RequestContext, unbound: @import("../system_catalog/server_call.zig").Call) ![]u8 {
        const input = try unbound.requireCommandFence(context.sql_command_fence);
        try input.authorizeDelegation(context);
        const completion_owner = if (context.sql_completion != null) try @import("sql/session/completion.zig").metadataOwnerForCall(alloc, input) else null;
        if (completion_owner) |target| {
            try @import("sql/session/completion.zig").prepareMetadataWithContext(context, target);
            context.ensureActive() catch |err| {
                try @import("sql/session/completion.zig").rejectMetadataBeforeSubmission(context, target);
                return err;
            };
        }
        var submitted = false;
        var observed_context = context;
        if (completion_owner != null and observed_context.sql_completion_submission == null)
            observed_context.sql_completion_submission = &submitted;
        if (input.isMutation() and !(self.supports(.tracks_sql_submission) and input.tracksSQLSubmission()))
            observed_context.markSQLSubmission();
        const bytes = self.rawSystemCatalog(alloc, observed_context, input) catch |err| {
            if (completion_owner) |target| {
                if (observed_context.sql_completion_submission != null and !observed_context.sql_completion_submission.?.*)
                    try @import("sql/session/completion.zig").rejectMetadataBeforeSubmission(context, target)
                else
                    try @import("sql/session/completion.zig").rejectMetadataWithContext(context, target, err);
            }
            return err;
        };
        errdefer alloc.free(bytes);
        switch (input) {
            .write_validation => {
                var parsed = try record_reader.parseFromSlice(@import("../system_catalog/projection.zig").WriteValidation, alloc, bytes, .{});
                defer parsed.deinit();
                try parsed.value.requireOwner(context.sql_relation_owner);
            },
            .query_definition => {
                var parsed = try record_reader.parseFromSlice(?system_catalog.QueryDefinition, alloc, bytes, .{ .ignore_unknown_fields = true });
                defer parsed.deinit();
                if (parsed.value) |definition| try definition.requireRequestAccess(context.native_service, context.sql_relation_owner);
            },
            .resolve => {
                var parsed = try record_reader.parseFromSlice(?system_catalog.ResolvedTable, alloc, bytes, .{ .ignore_unknown_fields = true });
                defer parsed.deinit();
                if (parsed.value) |table| try table.requireRequestAccess(context.native_service, context.sql_relation_owner);
            },
            .resolve_many => {
                const access = api_operation.CatalogTiming.begin(context.catalog_timing, "access_ns");
                defer access.stop();
                var parsed = try record_reader.parseFromSlice(system_catalog.ResolvedMany, alloc, bytes, .{ .ignore_unknown_fields = true });
                defer parsed.deinit();
                // A peer that omitted the requested policy cut cannot attest
                // unrestricted reads. Never pass unsolicited policy data on
                // to a caller that only requested ordinary identities.
                if (input.resolve_many.include_storage_policy_status or parsed.value.storage_policy_status.len != 0)
                    try parsed.value.validateAuthority(alloc, input.resolve_many);
                for (parsed.value.tables) |table| if (table) |value| try value.requireRequestAccess(context.native_service, context.sql_relation_owner);
                for (parsed.value.storage_tables) |table| if (table) |value| try value.requireRequestAccess(context.native_service, context.sql_relation_owner);
                for (parsed.value.relations) |relation| if (relation) |value| try value.table.requireRequestAccess(context.native_service, context.sql_relation_owner);
            },
            else => {},
        }
        return bytes;
    }
    fn rawSystemCatalog(self: StatusSource, alloc: std.mem.Allocator, context: api_operation.RequestContext, input: @import("../system_catalog/server_call.zig").Call) ![]u8 {
        const callback = self.vtable.system_catalog orelse return error.UnsupportedOperation;
        // A newly visible table may precede its FK directory. Retry only
        // the observation, preserving its identity, revision and deadline.
        // The enclosing transaction or graph preparation can have effects.
        const delays_ms = [_]u64{ 10, 25, 50 };
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            return BoundaryAbi.call("system_catalog", self.boundary_dispatch, callback, .{ self.ptr, alloc, context, input }) catch |err| switch (err) {
                error.CatalogOccupancyNotReady => {
                    const policy = input.policy();
                    if (policy.access != .read) return err;
                    switch (policy.read_strategy) {
                        .write_preparation, .write_validation => {},
                        else => return err,
                    }
                    try context.ensureActive();
                    if (attempt >= delays_ms.len) return err;
                    const clock: table_catalog.RoutingBudget = .{ .deadline_ns = context.deadline_ns, .io = context.deadline_io };
                    const delay = delays_ms[attempt] * std.time.ns_per_ms;
                    if (clock.deadline_ns) |limit| if (limit -| clock.nowNs() <= delay) return err;
                    try clock.sleepNs(delay);
                    try context.ensureActive();
                    continue;
                },
                error.MetadataIncarnationUnavailable, error.InvalidMetadataIncarnation => error.CatalogRoutingUnavailable,
                error.MetadataIncarnationMismatch => if (input == .relational_index_status or input == .relational_index_admission_status or input.isSchemaValidationCall()) err else error.CatalogRoutingUnavailable,
                else => err,
            };
        }
    }

    pub fn status(self: StatusSource) !metadata_api.MetadataStatus {
        return try BoundaryAbi.call("status", self.boundary_dispatch, self.vtable.status, .{self.ptr});
    }

    pub fn nativeOwnerDataUri(self: StatusSource, alloc: std.mem.Allocator, node_id: u64, store_id: u64, input: api_operation.RequestContext) !?[]u8 {
        const context = try input.platformDeadline();
        try context.ensureActive();
        if (node_id == 0 or store_id == 0) return error.InvalidCatalogRecord;
        const callback = self.vtable.native_owner_data_uri orelse return error.SqlRelationOwnerUnavailable;
        const uri = try BoundaryAbi.call("native_owner_data_uri", self.boundary_dispatch, callback, .{ self.ptr, alloc, node_id, store_id, context });
        errdefer if (uri) |value| alloc.free(value);
        try context.ensureActive();
        if (uri) |value| if (value.len == 0) return error.InvalidResponse;
        return uri;
    }

    pub fn adminSnapshot(self: StatusSource) !?metadata_api.AdminSnapshot {
        const fn_ptr = self.vtable.admin_snapshot orelse return null;
        return try BoundaryAbi.call("admin_snapshot", self.boundary_dispatch, fn_ptr, .{self.ptr});
    }

    pub fn controlSnapshot(self: StatusSource) !?metadata_api.AdminSnapshot {
        const fn_ptr = self.vtable.control_snapshot orelse return null;
        return try BoundaryAbi.call("control_snapshot", self.boundary_dispatch, fn_ptr, .{self.ptr});
    }

    pub fn cachedAdminSnapshot(self: StatusSource) !?metadata_api.AdminSnapshot {
        const fn_ptr = self.vtable.cached_admin_snapshot orelse return null;
        return try BoundaryAbi.call("cached_admin_snapshot", self.boundary_dispatch, fn_ptr, .{self.ptr});
    }

    /// Returns the exact owned snapshot covered by the authority barrier.
    /// `null` is reserved for sources that do not support the capability.
    pub fn linearizableSnapshot(self: StatusSource, request: api_operation.RequestContext) !?metadata_api.AdminSnapshot {
        const fn_ptr = self.vtable.linearizable_snapshot orelse return null;
        return try BoundaryAbi.call("linearizable_snapshot", self.boundary_dispatch, fn_ptr, .{ self.ptr, request });
    }

    pub fn freeAdminSnapshot(self: StatusSource, snapshot: *metadata_api.AdminSnapshot) void {
        const fn_ptr = self.vtable.free_admin_snapshot orelse return;
        fn_ptr(self.ptr, snapshot);
    }

    pub fn routingSnapshot(self: StatusSource, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const fn_ptr = self.vtable.routing_snapshot orelse return error.CatalogRoutingUnavailable;
        return try BoundaryAbi.call("routing_snapshot", self.boundary_dispatch, fn_ptr, .{ self.ptr, deadline_ns });
    }

    pub fn linearizableRoutingSnapshot(self: StatusSource, deadline_ns: ?u64) !metadata_api.CatalogRoutingSnapshot {
        const fn_ptr = self.vtable.linearizable_routing_snapshot orelse return error.CatalogRoutingUnavailable;
        return try BoundaryAbi.call("linearizable_routing_snapshot", self.boundary_dispatch, fn_ptr, .{ self.ptr, deadline_ns });
    }

    pub fn freeRoutingSnapshot(self: StatusSource, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
        const fn_ptr = self.vtable.free_routing_snapshot orelse unreachable;
        fn_ptr(self.ptr, snapshot);
    }

    /// Return routing only when capture, authoritative confirmation, and
    /// release are all present. The legacy vtable assembly remains for test
    /// fixtures during migration, but partial capabilities fail closed.
    pub fn routingSource(self: StatusSource) ?table_catalog.CatalogRoutingSource {
        if (self.routing) |routing| return routing;
        const eventual = self.vtable.routing_snapshot orelse return null;
        const linearizable = self.vtable.linearizable_routing_snapshot orelse return null;
        const release = self.vtable.free_routing_snapshot orelse return null;
        return .{
            .projection = .{
                .ptr = self.ptr,
                .snapshot = eventual,
                .free_snapshot = release,
            },
            .authority = .{
                .ptr = self.ptr,
                .linearizable_snapshot = linearizable,
            },
        };
    }

    pub fn createTable(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) !void {
        try tables_api.validateTableMutationName(table_name);
        const fn_ptr = self.vtable.create_table orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("create_table", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, req });
    }

    /// A successful create without a receipt cannot authorize a compensating
    /// drop. The caller may still wait for the table to become visible.
    pub fn createTableWithReceipt(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, req: tables_api.CreateTableRequest) !?@import("../metadata/topology_protocol.zig").CreateReceipt {
        try tables_api.validateTableMutationName(table_name);
        if (self.vtable.create_table_with_receipt) |create| {
            const receipt = (try BoundaryAbi.call("create_table_with_receipt", self.boundary_dispatch, create, .{ self.ptr, alloc, table_name, req })) orelse return null;
            if (receipt.table_id == 0 or receipt.fence != .transition or receipt.fence.transition == 0)
                return error.MetadataMutationOutcomeUnknown;
            return receipt;
        }
        try self.createTable(alloc, table_name, req);
        return null;
    }

    pub fn replaceTableDefinition(self: StatusSource, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
        const fn_ptr = self.vtable.replace_table_definition orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("replace_table_definition", self.boundary_dispatch, fn_ptr, .{ self.ptr, expected, replacement });
    }

    /// Defaults to true: only a backend with a real restriction (standalone
    /// bound to an HA hot-standby primary) sets the vtable capability.
    pub fn replicationSourcesSupported(self: StatusSource) !bool {
        const fn_ptr = self.vtable.replication_sources_supported orelse return true;
        return try BoundaryAbi.call("replication_sources_supported", self.boundary_dispatch, fn_ptr, .{self.ptr});
    }

    pub fn lakeIndexLifecycleAuthority(self: *const StatusSource, request: api_operation.RequestContext) ?@import("lake_index_reader_lease.zig").Authority {
        if (self.vtable.get_lake_index_lifecycle == null or self.vtable.mutate_lake_index_lifecycle == null) return null;
        const Bridge = struct {
            fn read(raw: *anyopaque, a: std.mem.Allocator, table: u64, context: api_operation.RequestContext) ![]u8 {
                const source: *const StatusSource = @ptrCast(@alignCast(raw));
                return BoundaryAbi.call("get_lake_index_lifecycle", source.boundary_dispatch, source.vtable.get_lake_index_lifecycle.?, .{ source.ptr, a, table, context });
            }
            fn mutate(raw: *anyopaque, table: u64, revision: u64, change: @import("../metadata/lake_index_lifecycle.zig").Mutation, context: api_operation.RequestContext) !void {
                const source: *const StatusSource = @ptrCast(@alignCast(raw));
                return BoundaryAbi.call("mutate_lake_index_lifecycle", source.boundary_dispatch, source.vtable.mutate_lake_index_lifecycle.?, .{ source.ptr, table, revision, change, context });
            }
        };
        return .{ .ptr = @constCast(self), .context = request, .read = Bridge.read, .mutate = Bridge.mutate };
    }

    pub fn getBackupCohort(self: StatusSource, alloc: std.mem.Allocator, job_id: u64, request: api_operation.RequestContext) !?[]u8 {
        const callback = self.vtable.get_backup_cohort orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("get_backup_cohort", self.boundary_dispatch, callback, .{ self.ptr, alloc, job_id, request });
    }

    pub fn listBackupCohorts(self: StatusSource, alloc: std.mem.Allocator, after: ?[]const u8, limit: usize, request: api_operation.RequestContext) ![]@import("antfly_local_sources").storage_docstore.OwnedKVPair {
        const callback = self.vtable.list_backup_cohorts orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("list_backup_cohorts", self.boundary_dispatch, callback, .{ self.ptr, alloc, after, limit, request });
    }

    pub fn compareAndSetBackupCohort(self: StatusSource, alloc: std.mem.Allocator, write: @import("../metadata/storage/apply_store.zig").BackupCohortWrite, request: api_operation.RequestContext) !void {
        const callback = self.vtable.compare_and_set_backup_cohort orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("compare_and_set_backup_cohort", self.boundary_dispatch, callback, .{ self.ptr, alloc, write, request });
    }

    pub fn getRestoreStaging(self: StatusSource, alloc: std.mem.Allocator, id: [16]u8, request: api_operation.RequestContext) !?[]u8 {
        const callback = self.vtable.get_restore_staging orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("get_restore_staging", self.boundary_dispatch, callback, .{ self.ptr, alloc, id, request });
    }

    /// One leader read-index capture binds the immutable plan and its current
    /// activation revision. Separate job/progress calls are not an authority.
    pub fn getRestoreStagingAuthority(self: StatusSource, alloc: std.mem.Allocator, input: @import("../metadata/restore_staging.zig").AuthorityRequest, request: api_operation.RequestContext) !@import("../metadata/restore_staging.zig").AuthorityResponse {
        const callback = self.vtable.get_restore_staging_authority orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("get_restore_staging_authority", self.boundary_dispatch, callback, .{ self.ptr, alloc, input, request });
    }

    pub fn getRestoreStagingProgress(self: StatusSource, alloc: std.mem.Allocator, id: [16]u8, request: api_operation.RequestContext) !?@import("../metadata/restore_staging.zig").Progress {
        const callback = self.vtable.get_restore_staging_progress orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("get_restore_staging_progress", self.boundary_dispatch, callback, .{ self.ptr, alloc, id, request });
    }

    pub fn getRestoreStagingReceipt(self: StatusSource, alloc: std.mem.Allocator, id: [16]u8, state: @import("../metadata/restore_staging.zig").State, owner_group: u64, request: api_operation.RequestContext) !?[]u8 {
        const callback = self.vtable.get_restore_staging_receipt orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("get_restore_staging_receipt", self.boundary_dispatch, callback, .{ self.ptr, alloc, id, state, owner_group, request });
    }

    /// Returns the authoritative resulting job; callers must verify their
    /// exact state/owner receipt instead of treating Raft admission as success.
    pub fn applyRestoreStaging(self: StatusSource, alloc: std.mem.Allocator, command_json: []const u8, request: api_operation.RequestContext) ![]u8 {
        if (request.restore_work) |owner| {
            const staging = @import("../metadata/restore_staging.zig");
            const assigned = try @import("../metadata/catalog_session.zig").assignedContext(request, owner);
            return self.systemCatalog(alloc, assigned, .{ .restore_worker_apply = .{
                .owner = owner,
                .command_json = command_json,
                .progress_only = try staging.isProgressCommand(alloc, command_json),
            } });
        }
        const callback = self.vtable.apply_restore_staging orelse return error.UnsupportedOperation;
        return BoundaryAbi.call("apply_restore_staging", self.boundary_dispatch, callback, .{ self.ptr, alloc, command_json, request });
    }

    pub fn publishVectorMigrationTable(self: StatusSource, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
        const callback = self.vtable.publish_vector_migration_table orelse return error.VectorStoreRequiresLocalSingleShardTable;
        return try BoundaryAbi.call("publish_vector_migration_table", self.boundary_dispatch, callback, .{ self.ptr, expected, replacement });
    }

    pub fn beginVectorMigrationCommand(self: StatusSource, table_name: []const u8) !void {
        const callback = self.vtable.begin_vector_migration_command orelse return error.VectorStoreRequiresLocalSingleShardTable;
        if (self.vtable.end_vector_migration_command == null) return error.VectorStoreRequiresLocalSingleShardTable;
        try BoundaryAbi.call("begin_vector_migration_command", self.boundary_dispatch, callback, .{ self.ptr, table_name });
    }

    pub fn endVectorMigrationCommand(self: StatusSource, table_name: []const u8) void {
        BoundaryAbi.call("end_vector_migration_command", self.boundary_dispatch, self.vtable.end_vector_migration_command.?, .{ self.ptr, table_name }) catch
            @panic("failed to release migration command admission");
    }

    pub fn replaceTableDefinitionStamped(self: StatusSource, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !?metadata_api.CatalogMutationStamp {
        if (self.vtable.replace_table_definition_stamped) |fn_ptr| {
            if (try BoundaryAbi.call("replace_table_definition_stamped", self.boundary_dispatch, fn_ptr, .{ self.ptr, expected, replacement })) |stamp|
                return stamp;
        }
        // A null optional is a pre-admission capability miss, never a missing
        // receipt after commit. Preserve the mutation through the v0.2 path;
        // downstream activation then deliberately uses generic convergence.
        try self.replaceTableDefinition(expected, replacement);
        return null;
    }

    pub fn restoreTable(
        self: StatusSource,
        alloc: std.mem.Allocator,
        request: api_operation.RequestContext,
        table_name: []const u8,
        location_uri: []const u8,
        connection: []const u8,
        artifact_backup_id: []const u8,
        manifest: *const backups_api.TableBackupManifest,
    ) !bool {
        try request.ensureActive();
        const fn_ptr = self.vtable.restore_table orelse return false;
        try BoundaryAbi.call("restore_table", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, request, table_name, location_uri, connection, artifact_backup_id, manifest });
        return true;
    }

    pub fn dropTable(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8) !void {
        try tables_api.validateInternalTableMutationName(table_name);
        const fn_ptr = self.vtable.drop_table orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("drop_table", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name });
    }

    /// Drops metadata and returns the exact group set fenced by the committed
    /// mutation when the backend supports it. The empty legacy result is safe:
    /// callers must never reconstruct destructive cleanup targets from a stale
    /// snapshot after this point. A failing legacy callback has no admission
    /// receipt, so authority errors are conservatively reported as ambiguous.
    pub fn dropTableExact(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8) !metadata_table_topology_mutations.DropResult {
        return self.dropTableBound(alloc, .{ .name = table_name });
    }

    pub fn dropTableBound(self: StatusSource, alloc: std.mem.Allocator, target: @import("../metadata/topology_protocol.zig").DropTarget) !metadata_table_topology_mutations.DropResult {
        try tables_api.validateInternalTableMutationName(target.name);
        if (target.creation_fence != null and target.expected_table_id == null) return error.InvalidTableId;
        if (self.vtable.drop_table_exact) |fn_ptr| {
            var receipt = try BoundaryAbi.call("drop_table_exact", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, target });
            errdefer receipt.deinit(alloc);
            target.check(receipt.table_id) catch return error.MetadataMutationOutcomeUnknown;
            return receipt;
        }
        if (target.expected_table_id != null) return error.TableTopologyProtocolUpgradeRequired;
        self.dropTable(alloc, target.name) catch |err|
            return metadata_authority.afterPossibleAdmission(err);
        return .{ .table_id = 0, .expected_transition_generation = 0, .group_ids = try alloc.alloc(u64, 0) };
    }

    /// Returns the generation committed by an authoritative backend when the
    /// source supports versioned results. Legacy/direct sources return null.
    pub fn updateSchema(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8) !?u32 {
        if (self.vtable.update_schema_versioned) |fn_ptr| {
            return try BoundaryAbi.call("update_schema_versioned", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, schema_json });
        }
        const fn_ptr = self.vtable.update_schema orelse return error.UnsupportedOperation;
        try BoundaryAbi.call("update_schema", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, schema_json });
        return null;
    }

    /// Atomically updates a schema when the authoritative current schema has
    /// the expected version. Sources without the conditional capability may
    /// only service unconditional updates.
    pub fn updateSchemaExpected(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, schema_json: []const u8, expected_version: ?u32) !?u32 {
        if (self.vtable.update_schema_versioned_expected) |fn_ptr| {
            return try BoundaryAbi.call("update_schema_versioned_expected", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, schema_json, expected_version });
        }
        if (expected_version != null) return error.UnsupportedConditionalSchemaUpdate;
        return try self.updateSchema(alloc, table_name, schema_json);
    }

    /// Runs replace or merge-patch at the metadata authority and returns the
    /// exact committed schema. Production sources implement this capability;
    /// the replace fallback exists only for embedded legacy adapters.
    pub fn mutateSchema(
        self: StatusSource,
        alloc: std.mem.Allocator,
        table_name: []const u8,
        mode: tables_api.SchemaMutationMode,
        body: []const u8,
        expected_version: ?u32,
    ) !tables_api.SchemaMutationResult {
        if (self.vtable.mutate_schema) |fn_ptr| {
            return try BoundaryAbi.call("mutate_schema", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, mode, body, expected_version });
        }
        if (mode != .replace) return error.UnsupportedOperation;
        const version = (try self.updateSchemaExpected(alloc, table_name, body, expected_version)) orelse
            return error.UnsupportedOperation;
        return .{
            .version = version,
            .schema_json = try tables_api.normalizeSchemaVersion(alloc, body, version),
        };
    }

    pub fn createIndex(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
        const fn_ptr = self.vtable.create_index orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("create_index", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, index_name, index_json });
    }

    pub fn dropIndex(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !void {
        const fn_ptr = self.vtable.drop_index orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("drop_index", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, index_name });
    }

    pub fn dropIndexStamped(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !?metadata_api.CatalogMutationStamp {
        if (self.vtable.drop_index_stamped) |fn_ptr|
            return try BoundaryAbi.call("drop_index_stamped", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, index_name });
        try self.dropIndex(alloc, table_name, index_name);
        return null;
    }

    pub fn putArtifactEnrichment(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, artifact_name: []const u8, enrichment_json: []const u8) !void {
        const fn_ptr = self.vtable.put_artifact_enrichment orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("put_artifact_enrichment", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, artifact_name, enrichment_json });
    }

    pub fn deleteArtifactEnrichment(self: StatusSource, alloc: std.mem.Allocator, table_name: []const u8, artifact_name: []const u8) !void {
        const fn_ptr = self.vtable.delete_artifact_enrichment orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("delete_artifact_enrichment", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, table_name, artifact_name });
    }

    /// Absence of a provider permits local observation. Once a provider
    /// starts, it owns the entire wait, including failures and timeouts.
    pub fn waitCatalog(self: StatusSource, request: CatalogWait) !bool {
        const fn_ptr = self.vtable.wait_catalog orelse return false;
        try request.context.ensureActive();
        try BoundaryAbi.call("wait_catalog", self.boundary_dispatch, fn_ptr, .{ self.ptr, request });
        return true;
    }

    pub fn runRound(self: StatusSource) !bool {
        const fn_ptr = self.vtable.run_round orelse return false;
        try BoundaryAbi.call("run_round", self.boundary_dispatch, fn_ptr, .{self.ptr});
        return true;
    }

    pub fn getJoinShuffleLease(self: StatusSource, job_id: u64) !?metadata_table_manager.ShuffleJoinLeaseRecord {
        const fn_ptr = self.vtable.get_join_shuffle_lease orelse return null;
        return try BoundaryAbi.call("get_join_shuffle_lease", self.boundary_dispatch, fn_ptr, .{ self.ptr, job_id });
    }

    pub fn upsertJoinShuffleLease(self: StatusSource, record: metadata_table_manager.ShuffleJoinLeaseRecord) !bool {
        const fn_ptr = self.vtable.upsert_join_shuffle_lease orelse return false;
        try BoundaryAbi.call("upsert_join_shuffle_lease", self.boundary_dispatch, fn_ptr, .{ self.ptr, record });
        return true;
    }

    pub fn removeJoinShuffleLease(self: StatusSource, job_id: u64) !bool {
        const fn_ptr = self.vtable.remove_join_shuffle_lease orelse return false;
        try BoundaryAbi.call("remove_join_shuffle_lease", self.boundary_dispatch, fn_ptr, .{ self.ptr, job_id });
        return true;
    }

    pub fn installExtension(self: StatusSource, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.InstallExtensionRequest) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.install_extension orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("install_extension", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, name, req });
    }

    pub fn updateExtension(self: StatusSource, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.UpdateExtensionRequest) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.update_extension orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("update_extension", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, name, req });
    }

    pub fn dropExtension(self: StatusSource, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.DropExtensionRequest) !void {
        const fn_ptr = self.vtable.drop_extension orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("drop_extension", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, name, req });
    }

    pub fn enableExtension(self: StatusSource, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.enable_extension orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("enable_extension", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, name });
    }

    pub fn disableExtension(self: StatusSource, alloc: std.mem.Allocator, name: []const u8) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.disable_extension orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("disable_extension", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, name });
    }

    pub fn configureExtension(self: StatusSource, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.ConfigureExtensionRequest) !extension_domain.InstalledExtension {
        const fn_ptr = self.vtable.configure_extension orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("configure_extension", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, name, req });
    }

    pub fn restoreExtensions(
        self: StatusSource,
        alloc: std.mem.Allocator,
        installed: []const extension_domain.InstalledExtension,
        members: []const extension_domain.ExtensionMember,
        dependencies: []const extension_domain.ExtensionDependency,
    ) !void {
        const fn_ptr = self.vtable.restore_extensions orelse return error.UnsupportedOperation;
        return try BoundaryAbi.call("restore_extensions", self.boundary_dispatch, fn_ptr, .{ self.ptr, alloc, installed, members, dependencies });
    }

    fn makeServiceVTable(comptime T: type) VTable {
        const Call = @import("../metadata/catalog_session.zig").PublicCall(T);
        const Tables = table_callbacks.Callbacks(T, .assist);
        const Gen = struct {
            fn cast(ptr: *anyopaque) *T {
                if (@hasDecl(T, "openPublicSession")) @compileError("scoped catalog service must be opened per request");
                return @ptrCast(@alignCast(ptr));
            }

            fn status(ptr: *anyopaque) anyerror!metadata_api.MetadataStatus {
                return try cast(ptr).status();
            }

            fn nativeOwnerDataUri(ptr: *anyopaque, alloc: std.mem.Allocator, node_id: u64, store_id: u64, context: api_operation.RequestContext) anyerror!?[]u8 {
                return cast(ptr).nativeOwnerDataUri(alloc, node_id, store_id, context);
            }

            fn adminSnapshot(ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot {
                return try cast(ptr).adminSnapshot();
            }

            fn controlSnapshot(ptr: *anyopaque) anyerror!metadata_api.AdminSnapshot {
                return try cast(ptr).controlSnapshot();
            }

            fn acquireJoinPlanning(ptr: *anyopaque, budget: table_router.RouteBudget) anyerror!?*join_planning.Generation {
                try budget.check();
                return try cast(ptr).acquireCatalogJoinPlanning(budget);
            }

            fn cachedAdminSnapshot(ptr: *anyopaque) anyerror!?metadata_api.AdminSnapshot {
                var call = Call.init(ptr, .{});
                return try call.servicePtr().adminSnapshot();
            }

            fn linearizableSnapshot(ptr: *anyopaque, request: api_operation.RequestContext) anyerror!?metadata_api.AdminSnapshot {
                return try metadata_service.coherentLinearizableAdminSnapshot(T, cast(ptr), request);
            }

            fn freeAdminSnapshot(ptr: *anyopaque, snapshot: *metadata_api.AdminSnapshot) void {
                cast(ptr).freeAdminSnapshot(snapshot);
            }

            fn routingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot {
                return try cast(ptr).catalogRoutingSnapshot(deadline_ns);
            }

            fn linearizableRoutingSnapshot(ptr: *anyopaque, deadline_ns: ?u64) anyerror!metadata_api.CatalogRoutingSnapshot {
                return try metadata_service.linearizableCatalogRoutingSnapshot(T, cast(ptr), .{
                    .deadline_ns = deadline_ns,
                });
            }

            fn freeRoutingSnapshot(ptr: *anyopaque, snapshot: *metadata_api.CatalogRoutingSnapshot) void {
                cast(ptr).freeCatalogRoutingSnapshot(snapshot);
            }

            fn getLakeIndexLifecycle(ptr: *anyopaque, alloc: std.mem.Allocator, table_id: u64, request: api_operation.RequestContext) ![]u8 {
                return Call.invoke(ptr, request, @import("../metadata/lake_index_lifecycle.zig").readOnService, .{ alloc, table_id, request });
            }
            fn mutateLakeIndexLifecycle(ptr: *anyopaque, table_id: u64, revision: u64, mutation: @import("../metadata/lake_index_lifecycle.zig").Mutation, request: api_operation.RequestContext) !void {
                var arena = std.heap.ArenaAllocator.init(std.heap.page_allocator);
                defer arena.deinit();
                try Call.invoke(ptr, request, @import("../metadata/lake_index_lifecycle.zig").mutateOnService, .{ arena.allocator(), @import("../metadata/lake_index_lifecycle.zig").Write{ .table_id = table_id, .expected_revision = revision, .mutation = mutation }, request });
            }

            fn getRestoreStaging(ptr: *anyopaque, alloc: std.mem.Allocator, id: [16]u8, request: api_operation.RequestContext) !?[]u8 {
                var call = Call.init(ptr, request);
                const svc = call.servicePtr();
                try svc.ensureLinearizableReadWithContext(request);
                const store = svc.projectedStore() orelse return error.MissingMetadataStore;
                return @import("../metadata/restore_coordinator_control.zig").read(store, alloc, svc.metadata_group_id, id);
            }

            fn getRestoreStagingAuthority(ptr: *anyopaque, alloc: std.mem.Allocator, input: @import("../metadata/restore_staging.zig").AuthorityRequest, request: api_operation.RequestContext) !@import("../metadata/restore_staging.zig").AuthorityResponse {
                return @import("../metadata/http_server.zig").AdminSource.captureRestoreStagingAuthority(T, cast(ptr), alloc, request, input);
            }

            fn getRestoreStagingProgress(ptr: *anyopaque, alloc: std.mem.Allocator, id: [16]u8, request: api_operation.RequestContext) !?@import("../metadata/restore_staging.zig").Progress {
                var call = Call.init(ptr, request);
                const svc = call.servicePtr();
                try svc.ensureLinearizableReadWithContext(request);
                const store = svc.projectedStore() orelse return error.MissingMetadataStore;
                return store.loadRestoreStagingProgress(alloc, svc.metadata_group_id, id);
            }

            fn getRestoreStagingReceipt(ptr: *anyopaque, alloc: std.mem.Allocator, id: [16]u8, state: @import("../metadata/restore_staging.zig").State, owner_group: u64, request: api_operation.RequestContext) !?[]u8 {
                var call = Call.init(ptr, request);
                const svc = call.servicePtr();
                try svc.ensureLinearizableReadWithContext(request);
                const store = svc.projectedStore() orelse return error.MissingMetadataStore;
                return store.loadRestoreStagingReceipt(alloc, svc.metadata_group_id, id, state, owner_group);
            }

            fn applyRestoreStaging(ptr: *anyopaque, alloc: std.mem.Allocator, command_json: []const u8, request: api_operation.RequestContext) ![]u8 {
                return Call.invoke(ptr, request, @import("../metadata/restore_coordinator_control.zig").apply, .{ alloc, command_json, request, false });
            }

            fn waitCatalog(ptr: *anyopaque, input: CatalogWait) anyerror!void {
                var call = Call.init(ptr, input.context);
                return call.servicePtr().waitForCatalog(input);
            }

            fn replacePrivacyDefinition(ptr: *anyopaque, authority: metadata_table_manager.PrivacyAuthority, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !void {
                const svc = cast(ptr);
                const current = (try svc.privacyAuthority()) orelse return error.NotLeader;
                if (authority != .replicated or !std.meta.eql(current, authority)) return error.NotLeader;
                const progress_only = try table_mutations.validateReplacement(svc, expected, replacement);
                _ = try metadata_service.replaceTableDefinitionGuardedWithContextReceipt(svc, expected, replacement, null, .{ .metadata_work = authority.replicated });
                if (!progress_only) convergence.afterCommit(svc, "replace_privacy_definition");
            }

            fn privacyAuthority(ptr: *anyopaque) anyerror!?metadata_table_manager.PrivacyAuthority {
                return cast(ptr).privacyAuthority();
            }
            fn nextPrivacyWork(ptr: *anyopaque, a: std.mem.Allocator, now: i64) anyerror!?metadata_table_manager.PrivacyWork {
                return cast(ptr).nextPrivacyWork(a, now);
            }
            fn acknowledgeCatalogReplay(ptr: *anyopaque, context: api_operation.RequestContext) anyerror!void {
                return cast(ptr).acknowledgeCatalogReplay(context);
            }
            fn tableRecord(ptr: *anyopaque, a: std.mem.Allocator, name: []const u8) anyerror!?metadata_table_manager.TableRecord {
                return Call.invoke(ptr, .{}, T.tableRecord, .{ a, name });
            }

            fn runRound(ptr: *anyopaque) anyerror!void {
                return try Call.invoke(ptr, .{}, T.runRound, .{});
            }

            fn installExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.InstallExtensionRequest) anyerror!extension_domain.InstalledExtension {
                return try Call.invoke(ptr, .{}, extension_lifecycle.installOnService, .{ alloc, name, req });
            }

            fn updateExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.UpdateExtensionRequest) anyerror!extension_domain.InstalledExtension {
                return try Call.invoke(ptr, .{}, extension_lifecycle.updateOnService, .{ alloc, name, req });
            }

            fn dropExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.DropExtensionRequest) anyerror!void {
                return try Call.invoke(ptr, .{}, extension_lifecycle.dropOnService, .{ alloc, name, req });
            }

            fn enableExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) anyerror!extension_domain.InstalledExtension {
                return try Call.invoke(ptr, .{}, extension_lifecycle.enableOnService, .{ alloc, name });
            }

            fn disableExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8) anyerror!extension_domain.InstalledExtension {
                return try Call.invoke(ptr, .{}, extension_lifecycle.disableOnService, .{ alloc, name });
            }

            fn configureExtension(ptr: *anyopaque, alloc: std.mem.Allocator, name: []const u8, req: extension_domain.ConfigureExtensionRequest) anyerror!extension_domain.InstalledExtension {
                return try Call.invoke(ptr, .{}, extension_lifecycle.configureOnService, .{ alloc, name, req });
            }

            fn restoreExtensions(
                ptr: *anyopaque,
                alloc: std.mem.Allocator,
                installed: []const extension_domain.InstalledExtension,
                members: []const extension_domain.ExtensionMember,
                dependencies: []const extension_domain.ExtensionDependency,
            ) anyerror!void {
                return try Call.invoke(ptr, .{}, restoreExtensionsOnService, .{ alloc, installed, members, dependencies });
            }
        };

        // Protocol-specific primitives capture and release a projection,
        // prove ownership and submit system-catalog commands. Every hosted
        // service installs the operations below from the same definition.
        const Projection = if (@hasDecl(T, "PublicProjection")) T.PublicProjection else Gen;
        const Cohorts = @import("backup_cohort_catalog.zig").Callbacks(Call.systemCatalog);
        return .{
            .system_catalog = Call.systemCatalog,
            .status = Projection.status,
            .admin_snapshot = Projection.adminSnapshot,
            .native_owner_data_uri = Projection.nativeOwnerDataUri,
            .control_snapshot = if (@hasDecl(T, "controlSnapshot") or @hasDecl(T, "PublicProjection")) Projection.controlSnapshot else null,
            .acquire_join_planning = Projection.acquireJoinPlanning,
            .cached_admin_snapshot = Gen.cachedAdminSnapshot,
            .linearizable_snapshot = Projection.linearizableSnapshot,
            .free_admin_snapshot = Projection.freeAdminSnapshot,
            .routing_snapshot = Projection.routingSnapshot,
            .linearizable_routing_snapshot = Projection.linearizableRoutingSnapshot,
            .free_routing_snapshot = Projection.freeRoutingSnapshot,
            .create_table = Tables.create,
            .create_table_with_receipt = Tables.createWithReceipt,
            .replace_table_definition = Tables.replace,
            .replace_table_definition_stamped = Tables.replaceReceipt,
            .get_lake_index_lifecycle = Gen.getLakeIndexLifecycle,
            .mutate_lake_index_lifecycle = Gen.mutateLakeIndexLifecycle,
            .get_backup_cohort = Cohorts.get,
            .list_backup_cohorts = Cohorts.list,
            .compare_and_set_backup_cohort = Cohorts.compareAndSet,
            .get_restore_staging = Gen.getRestoreStaging,
            .get_restore_staging_authority = Projection.getRestoreStagingAuthority,
            .get_restore_staging_progress = Gen.getRestoreStagingProgress,
            .get_restore_staging_receipt = Gen.getRestoreStagingReceipt,
            .apply_restore_staging = Gen.applyRestoreStaging,
            .restore_table = Tables.restoreTableWithContext,
            .drop_table = Tables.drop,
            .drop_table_exact = Tables.dropTableExact,
            .update_schema = Tables.updateSchema,
            .mutate_schema = Tables.schema,
            .create_index = Tables.createIndex,
            .drop_index = Tables.dropIndex,
            .drop_index_stamped = Tables.dropIndexReceipt,
            .put_artifact_enrichment = Tables.putEnrichment,
            .delete_artifact_enrichment = Tables.deleteEnrichment,
            .wait_catalog = Gen.waitCatalog,
            .replace_privacy_definition = Projection.replacePrivacyDefinition,
            .privacy_authority = Projection.privacyAuthority,
            .privacy_work = Projection.nextPrivacyWork,
            .table_record = Gen.tableRecord,
            .acknowledge_catalog_replay = if (@hasDecl(T, "acknowledgeCatalogReplay")) Projection.acknowledgeCatalogReplay else null,
            .run_round = Gen.runRound,
            .install_extension = Gen.installExtension,
            .update_extension = Gen.updateExtension,
            .drop_extension = Gen.dropExtension,
            .enable_extension = Gen.enableExtension,
            .disable_extension = Gen.disableExtension,
            .configure_extension = Gen.configureExtension,
            .restore_extensions = Gen.restoreExtensions,
        };
    }

    // Routing to a leader is a transport concern. Keep the complete local
    // dispatch and override only the calls with a remote forwarding path.
    fn catalogDispatch(comptime T: type) VTable {
        var methods = makeServiceVTable(T);
        if (@hasDecl(T, "CatalogForwarding")) T.CatalogForwarding.bind(&methods);
        const contract = metadata_api.catalog_capabilities;
        const local = T == metadata_service.MetadataService;
        return contract.bind(VTable, if (local) .service else .hosted, contract.forPeerMaintenance(contract.all, !local), methods);
    }

    pub fn fromCatalogSession(
        comptime T: type,
        host: *(if (@hasDecl(T, "openPublicSession")) T.Host else T),
        catalog: table_catalog.CatalogSource,
        changefeeds: @import("changefeed_metadata.zig").Port,
        publications: @import("../metadata/pg_publication.zig").Port,
    ) StatusSource {
        return .{
            .ptr = host,
            .vtable = &comptime catalogDispatch(T),
            .routing = catalog.routingSource() catch unreachable,
            .changefeeds = changefeeds,
            .pg_publications = publications,
        };
    }

    pub fn fromMetadataHttpService(svc: *metadata_service.MetadataHttpService) StatusSource {
        return fromCatalogSession(
            metadata_service.MetadataHttpService,
            svc,
            table_catalog.CatalogSource.fromMetadataHttpService(svc),
            @import("changefeed_metadata.zig").Port.fromService(svc),
            @import("../metadata/pg_publication.zig").Port.fromService(svc),
        );
    }

    pub fn fromMetadataService(svc: *metadata_service.MetadataService) StatusSource {
        return fromCatalogSession(
            metadata_service.MetadataService,
            svc,
            table_catalog.CatalogSource.fromMetadataService(svc),
            @import("changefeed_metadata.zig").Port.fromService(svc),
            @import("../metadata/pg_publication.zig").Port.fromService(svc),
        );
    }

    pub fn fromMetadataServer(srv: *metadata_server.MetadataServer) StatusSource {
        return fromMetadataHttpService(srv.svc);
    }
};

test "catalog preparation waits for a published directory without changing the request" {
    const Call = @import("../system_catalog/server_call.zig").Call;
    const Fixture = struct {
        attempts: usize = 0,
        failure: anyerror = error.CatalogOccupancyNotReady,
        expected_deadline: ?u64 = null,
        cancel_after_read: ?*std.atomic.Value(bool) = null,

        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.UnexpectedCall;
        }

        fn catalog(raw: *anyopaque, a: std.mem.Allocator, context: api_operation.RequestContext, input: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(self.expected_deadline, context.deadline_ns);
            self.attempts += 1;
            if (self.cancel_after_read) |signal| signal.store(true, .release);
            if (self.attempts == 1) return self.failure;
            try std.testing.expectEqualStrings("docs", input.write_validation);
            return std.json.Stringify.valueAlloc(a, .{ .schema_json = "" }, .{});
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{};
    const source: StatusSource = .{ .ptr = &fixture, .vtable = &.{ .status = Fixture.status, .system_catalog = Fixture.catalog } };
    const request: Call = .{ .write_validation = "docs" };
    const clock_budget = table_catalog.RoutingBudget.init(null);
    fixture.expected_deadline = clock_budget.nowNs() + std.time.ns_per_s;
    const result = try source.systemCatalog(a, .{ .deadline_ns = fixture.expected_deadline }, request);
    defer a.free(result);
    try std.testing.expectEqual(@as(usize, 2), fixture.attempts);

    fixture = .{ .failure = error.CatalogGenerationChanged };
    try std.testing.expectError(error.CatalogGenerationChanged, source.systemCatalog(a, .{}, request));
    try std.testing.expectEqual(@as(usize, 1), fixture.attempts);

    var canceled = std.atomic.Value(bool).init(false);
    fixture = .{ .cancel_after_read = &canceled };
    try std.testing.expectError(error.Canceled, source.systemCatalog(a, .{ .cancellation = .fromAtomic(&canceled) }, request));
    try std.testing.expectEqual(@as(usize, 1), fixture.attempts);

    // An unrelated read must return the same signal to its coordinator.
    fixture = .{};
    try std.testing.expectError(error.CatalogOccupancyNotReady, source.systemCatalog(a, .{}, .{ .write_validation_revision = {} }));
    try std.testing.expectEqual(@as(usize, 1), fixture.attempts);

    var clock = try @import("vopr").vopr_io.VoprIo.init(.{ .monotonic_ns = std.time.ns_per_s });
    defer clock.deinit();
    const budget = table_catalog.RoutingBudget.initIo(std.time.ns_per_s + 1, clock.io());
    fixture = .{ .expected_deadline = budget.deadline_ns };
    try std.testing.expectError(error.CatalogOccupancyNotReady, source.systemCatalog(a, .{ .deadline_ns = budget.deadline_ns, .deadline_io = budget.io }, request));
    try std.testing.expectEqual(@as(usize, 1), fixture.attempts);
}

test "system catalog storage policy reads reject missing and unsolicited decisions" {
    const Call = @import("../system_catalog/server_call.zig").Call;
    const Fixture = struct {
        calls: usize = 0,
        fn status(_: *anyopaque) !metadata_api.MetadataStatus {
            return error.UnexpectedCall;
        }
        fn catalog(raw: *anyopaque, a: std.mem.Allocator, context: api_operation.RequestContext, input: Call) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(input.resolve_many.include_storage_policy_status, context.row_policy_install_authority);
            // Simulate an old peer omitting the projection, then a peer
            // returning the projection to an ordinary reverse lookup.
            return std.json.Stringify.valueAlloc(a, system_catalog.ResolvedMany{
                .revision = 3,
                .tables = &.{},
                .storage_tables = &.{null},
                .logical_names = &.{null},
                .storage_policy_status = if (input.resolve_many.include_storage_policy_status) &.{} else &.{null},
            }, .{});
        }
    };
    const a = std.testing.allocator;
    var fixture: Fixture = .{};
    const source: StatusSource = .{ .ptr = &fixture, .vtable = &.{ .status = Fixture.status, .system_catalog = Fixture.catalog } };
    var lookup: Call = .{ .resolve_many = .{ .storage_names = &.{"rows"}, .include_storage_bindings = true, .include_source_epoch = true, .include_storage_policy_status = true } };
    try std.testing.expectError(error.Forbidden, source.systemCatalog(a, .{ .setting_admin = true }, lookup));
    try std.testing.expectEqual(@as(usize, 0), fixture.calls);
    try std.testing.expectError(error.InvalidSqlBackendResponse, source.systemCatalog(a, .{ .row_policy_install_authority = true }, lookup));
    lookup.resolve_many.include_storage_policy_status = false;
    try std.testing.expectError(error.InvalidSqlBackendResponse, source.systemCatalog(a, .{}, lookup));
    try std.testing.expectEqual(@as(usize, 2), fixture.calls);
}

fn restoreExtensionsOnService(
    service: anytype,
    _: std.mem.Allocator,
    installed: []const extension_domain.InstalledExtension,
    members: []const extension_domain.ExtensionMember,
    dependencies: []const extension_domain.ExtensionDependency,
) !void {
    if (installed.len == 0 and members.len == 0 and dependencies.len == 0) return;
    try extension_lifecycle.restoreOnService(service, installed, members, dependencies);
}
