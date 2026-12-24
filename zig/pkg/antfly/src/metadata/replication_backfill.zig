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
const stored_destination_authorization = @import("antfly_local_sources").api_stored_destination_authorization;
const table_catalog_api = @import("../api/table_catalog.zig");
const table_router_api = @import("../api/table_router.zig");
const platform_clock = @import("antfly_platform").clock;
const platform_time = @import("antfly_platform").time;
const foreign_mod = @import("../foreign/mod.zig");
const table_writes_api = @import("antfly_source_root").antfly_sources.table_writes;
const metadata_api = @import("api.zig");
const metadata_mod = @import("domain.zig");
const metadata_server = @import("server.zig");
const metadata_table_workflow = @import("table_workflow.zig");
const metadata_reconciler = @import("reconciler.zig");
const metadata_table_manager = @import("table_manager.zig");
const metadata_transition_state = @import("transition_state.zig");
const raft_reconciler = @import("../raft/reconciler.zig");
const tables_api = @import("../api/tables.zig");
const db_mod = @import("antfly_local_sources").storage_db_selected_root.db;
const transaction_contract = @import("antfly_local_sources").api_local_table_writes.distributed_txn;
const source_effects = @import("antfly_local_sources").api_local_table_writes.source_effects;
const backend_types = @import("antfly_local_sources").storage_backend_types;
const secrets = @import("antfly_local_sources").common_secrets;
const pattern_filter = @import("antfly_local_sources").search_pattern_filter;
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const db_embedder = @import("antfly_local_sources").storage_db_enrichment_embedder;

const Allocator = std.mem.Allocator;
// Provider resume progress follows durable destination completion. Derived
// indexes publish their own frontiers and may be unavailable independently;
// waiting for them here would retain provider WAL after the rows are committed.
// requireReplicationCommitComplete still rejects unresolved destination votes
// and propagation. This level alone does not supply durable retry identity.
const cdc_apply_sync_level = db_mod.types.SyncLevel.write;
// Snapshot batches applied *inside* a table's bulk-ingest window
// (`beginBackfillBulkIngestWindow`..`finishBackfillBulkIngestWindow`) must
// not request `.full_index`/`.enrichments`. Those levels wait on the
// enrichment/dense-index replay runtime, but that runtime's replay session
// is admission-gated against the very same open bulk-ingest session
// (`dense_publication_admission.zig`) and fails with
// `error.ReplayDocumentNotVisible` for as long as the window stays open.
// Since the window only closes once every batch has been applied, waiting
// for enrichment inside it deadlocks: `.write` only waits for the primary
// write to be durable and visible through the ordinary (non-derived) read
// path, which the window never blocks. Enrichment for snapshot-backfilled
// rows then catches up asynchronously once the window closes, the same way
// it does for any other `.write`-level write.
const cdc_snapshot_window_sync_level = db_mod.types.SyncLevel.write;
const default_prepared_snapshot_timeout_ns: u64 = 30 * std.time.ns_per_s;
pub const default_runtime_quantum_ns: u64 = 5 * std.time.ns_per_s;
const snapshot_keyset_checkpoint_prefix = "snapshot_keyset:";
const max_snapshot_keyset_json_len: usize = 16 * 1024;
const cutover_mode_exported_snapshot = "exported_snapshot";
const cutover_mode_exported_snapshot_pending = "exported_snapshot_pending";
const cutover_config_fingerprint_len = std.crypto.hash.sha2.Sha256.digest_length;
const postgres_identifier_max_len = 63;
const exact_cutover_resource_suffix_len = "_af_".len + 16 + 1 + 16;
const empty_cutover_config_fingerprint =
    @as([cutover_config_fingerprint_len]u8, @splat(0));
const empty_cutover_provider_identity: foreign_mod.ExactCutoverIntent.ProviderIdentity =
    @as([cutover_config_fingerprint_len]u8, @splat(0));

/// A runtime-owned CDC job must continuously prove that it still owns the
/// replicated reconciliation lease. Provider calls receive a bounded deadline,
/// while every provider, apply, and status boundary revalidates ownership.
pub const WorkKind = enum {
    snapshot_step,
    stream_step,
};

const WorkContext = @import("antfly_local_sources").api_operation.RequestContext;

fn workContext(permit: ?WorkPermit, deadline: ?u64) WorkContext {
    return .{ .deadline_ns = deadline, .metadata_work = if (permit) |work| work.catalog_work else null };
}

pub const WorkPermit = struct {
    /// Raft catalog workers retain their scheduling assignment across all
    /// callbacks. Other engines can bind the assignment in the sink itself.
    catalog_work: ?@import("antfly_local_sources").api_operation.GroupWorkToken = null,
    ptr: *anyopaque,
    checkpoint_fn: *const fn (ptr: *anyopaque, kind: WorkKind) anyerror!void,
    deadline_fn: *const fn (ptr: *anyopaque) anyerror!u64,

    pub fn checkpoint(self: @This(), kind: WorkKind) !void {
        try self.checkpoint_fn(self.ptr, kind);
    }

    pub fn deadlineNs(self: @This()) !u64 {
        return try self.deadline_fn(self.ptr);
    }
};

/// Production-neutral boundaries in the replication lifecycle. VOPR and
/// other schedulers may suspend at these points, but the replication kernel
/// does not import a test runtime or expose internal ownership.
pub const ReplicationLifecyclePhase = enum {
    provider_prepared,
    snapshot_batch_applied,
    snapshot_checkpoint_persisted,
    cutover_prepared,
    stream_polled,
    stream_change_applied,
    stream_checkpoint_persisted,
    failure_persisted,
};

pub const ReplicationLifecycleEvent = struct {
    phase: ReplicationLifecyclePhase,
    table_id: u64,
    source_ordinal: u32,
    snapshot_offset: u64 = 0,
    authority_id: u64 = 0,
    checkpoint: []const u8 = "",
};

pub const ReplicationLifecycleHook = struct {
    ptr: *anyopaque,
    reach_fn: *const fn (ptr: *anyopaque, event: ReplicationLifecycleEvent) anyerror!void,

    pub fn reach(self: @This(), event: ReplicationLifecycleEvent) !void {
        try self.reach_fn(self.ptr, event);
    }
};

fn ioNowMillis(io: std.Io) u64 {
    return @intCast(@max(
        @divTrunc(std.Io.Timestamp.now(io, .real).toNanoseconds(), std.time.ns_per_ms),
        0,
    ));
}

/// Errors that end a whole round: this process lost the authority to run CDC,
/// is shutting down, or cannot allocate. Any other error belongs to the one
/// source being run, whose runner already recorded it on the source status,
/// so the round continues with the remaining sources instead of starving them.
pub fn replicationErrorEndsRound(err: anyerror) bool {
    return switch (err) {
        error.CdcWorkLeaseLost,
        error.CdcWorkShuttingDown,
        error.CdcWorkLeaseRenewalTimeout,
        error.NotLeader,
        error.MissingMetadataStore,
        error.OutOfMemory,
        => true,
        else => false,
    };
}

pub fn classifyReplicationError(err: anyerror) []const u8 {
    return switch (err) {
        error.ReplicationProjectionIncomplete,
        error.ReplicationExactCutoverRequired,
        error.ForeignAuthFailed,
        error.ForeignTableNotFound,
        error.ForeignReplicationSlotMissing,
        error.ForeignProviderIdentityMismatch,
        error.ExactCutoverProviderIdentityMismatch,
        error.InvalidReplicationCutoverIntent,
        error.InvalidReplicationSnapshotCursor,
        error.UnknownColumn,
        error.InvalidQueryRequest,
        error.UnsupportedReplicationStreaming,
        error.UnsupportedReplicationTruncate,
        error.ReplicationPublicationBindingChanged,
        error.ReplicationCaptureLimitExceeded,
        error.UnsupportedReplicationMessage,
        error.InvalidReplicationTransaction,
        error.InvalidReplicationCheckpoint,
        error.StoredDestinationAuthorizationMissing,
        error.StoredDestinationAuthorizationInvalid,
        error.StoredDestinationAuthorizationRevoked,
        => "terminal",
        else => "retryable",
    };
}

pub const BackfillSummary = struct {
    rows_applied: usize = 0,
    batches_applied: usize = 0,
    final_offset: usize = 0,
    snapshot_complete: bool = false,
};

const iceberg_snapshot_publish_pending = "iceberg_snapshot_publish_pending";

pub const SnapshotBackfillRunner = struct {
    alloc: Allocator,
    io: std.Io = std.Options.debug_io,
    registry: *foreign_mod.Registry,
    write_source: table_writes_api.TableWriteSource,
    external_destination: ?ExternalStreamDestination = null,
    protected_native_bootstrap: bool = false,
    native_bootstrap_admission: NativeBootstrapAdmission = .explicit_cutover,
    secret_store: ?*secrets.FileStore = null,
    batch_size: usize = 256,
    prepared_snapshot_timeout_ns: u64 = default_prepared_snapshot_timeout_ns,
    quantum_deadline_ns: ?u64 = null,
    work_permit: ?WorkPermit = null,
    lifecycle_hook: ?ReplicationLifecycleHook = null,
    destination_authorizer: ?stored_destination_authorization.Authorizer = null,

    fn publishNativeSnapshotStatus(self: *SnapshotBackfillRunner, sink: anytype, table: metadata_table_manager.TableRecord, record: metadata_table_manager.ReplicationSourceStatusRecord, completed_page: ?[32]u8, captured_rows: []const u8) !void {
        if (!self.protected_native_bootstrap) return callUpsertStatus(self.work_permit, sink, record);
        const Sink = switch (@typeInfo(@TypeOf(sink))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(sink),
        };
        if (comptime @hasDecl(Sink, "publishNativeReplicationBootstrapDurable")) {
            return sink.publishNativeReplicationBootstrapDurable(table, record, completed_page, captured_rows, try self.snapshotContext());
        }
        return error.UnsupportedDurableReplicationStatusSink;
    }

    fn snapshotContext(self: *SnapshotBackfillRunner) !WorkContext {
        return workContext(self.work_permit, try self.workDeadlineNs());
    }

    fn checkpointWork(self: *SnapshotBackfillRunner) !void {
        if (self.work_permit) |permit| try permit.checkpoint(.snapshot_step);
    }

    fn workDeadlineNs(self: *SnapshotBackfillRunner) !?u64 {
        return if (self.work_permit) |permit| try permit.deadlineNs() else null;
    }

    fn reachLifecycle(
        self: *SnapshotBackfillRunner,
        phase: ReplicationLifecyclePhase,
        table_id: u64,
        source_ordinal: u32,
        snapshot_offset: u64,
        authority_id: u64,
        checkpoint: []const u8,
    ) !void {
        if (self.lifecycle_hook) |hook| try hook.reach(.{
            .phase = phase,
            .table_id = table_id,
            .source_ordinal = source_ordinal,
            .snapshot_offset = snapshot_offset,
            .authority_id = authority_id,
            .checkpoint = checkpoint,
        });
    }

    pub fn runTableSource(
        self: *SnapshotBackfillRunner,
        status_sink: anytype,
        table: metadata_table_manager.TableRecord,
        source_ordinal: u32,
    ) !BackfillSummary {
        return try self.runTableSourceFromOffset(status_sink, table, source_ordinal, 0);
    }

    pub fn runTableSourceFromOffset(
        self: *SnapshotBackfillRunner,
        status_sink: anytype,
        table: metadata_table_manager.TableRecord,
        source_ordinal: u32,
        start_offset: usize,
    ) !BackfillSummary {
        return try self.runTableSourceFromStatus(status_sink, table, source_ordinal, start_offset, null);
    }

    pub fn runTableSourceFromStatus(
        self: *SnapshotBackfillRunner,
        status_sink: anytype,
        table: metadata_table_manager.TableRecord,
        source_ordinal: u32,
        start_offset: usize,
        existing_status_input: ?metadata_table_manager.ReplicationSourceStatusRecord,
    ) !BackfillSummary {
        // A sink may replace/free its prior row on the first status update.
        // Retain every original resume field until the entire run returns.
        const existing_status: ?metadata_table_manager.ReplicationSourceStatusRecord = if (existing_status_input) |status| try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, status) else null;
        defer if (existing_status) |status| metadata_table_manager.freeReplicationSourceStatus(self.alloc, status);
        var lake_publish_pending = if (existing_status) |status| std.mem.eql(u8, status.phase, iceberg_snapshot_publish_pending) else false;
        var progress_offset = start_offset;
        var progress_snapshot_checkpoint = std.ArrayListUnmanaged(u8).empty;
        defer progress_snapshot_checkpoint.deinit(self.alloc);
        var progress_cutover_mode = std.ArrayListUnmanaged(u8).empty;
        defer progress_cutover_mode.deinit(self.alloc);
        var progress_prepared_checkpoint = std.ArrayListUnmanaged(u8).empty;
        defer progress_prepared_checkpoint.deinit(self.alloc);
        var progress_slot_name = std.ArrayListUnmanaged(u8).empty;
        defer progress_slot_name.deinit(self.alloc);
        var progress_publication_name = std.ArrayListUnmanaged(u8).empty;
        defer progress_publication_name.deinit(self.alloc);
        var progress_retired_slot_name = std.ArrayListUnmanaged(u8).empty;
        defer progress_retired_slot_name.deinit(self.alloc);
        var progress_retired_publication_name = std.ArrayListUnmanaged(u8).empty;
        defer progress_retired_publication_name.deinit(self.alloc);
        var progress_cutover_intent_id: u64 = 0;
        var progress_cutover_authority_id: u64 = 0;
        var progress_retired_cutover_authority_id: u64 = 0;
        var progress_cutover_config_fingerprint = empty_cutover_config_fingerprint;
        var progress_cutover_provider_identity = empty_cutover_provider_identity;
        if (existing_status) |status| {
            try progress_snapshot_checkpoint.appendSlice(self.alloc, status.checkpoint);
            try progress_cutover_mode.appendSlice(self.alloc, status.cutover_mode);
            try progress_prepared_checkpoint.appendSlice(self.alloc, status.prepared_checkpoint);
            try progress_slot_name.appendSlice(self.alloc, status.slot_name);
            try progress_publication_name.appendSlice(self.alloc, status.publication_name);
            try progress_retired_slot_name.appendSlice(self.alloc, status.retired_slot_name);
            try progress_retired_publication_name.appendSlice(
                self.alloc,
                status.retired_publication_name,
            );
            progress_cutover_intent_id = status.cutover_intent_id;
            progress_cutover_authority_id = status.cutover_authority_id;
            progress_retired_cutover_authority_id =
                status.retired_cutover_authority_id;
            progress_cutover_config_fingerprint = status.cutover_config_fingerprint;
            progress_cutover_provider_identity = status.cutover_provider_identity;
        }

        return self.runTableSourceInner(
            status_sink,
            table,
            source_ordinal,
            start_offset,
            existing_status,
            &lake_publish_pending,
            &progress_offset,
            &progress_snapshot_checkpoint,
            &progress_cutover_mode,
            &progress_prepared_checkpoint,
            &progress_slot_name,
            &progress_publication_name,
            &progress_retired_slot_name,
            &progress_retired_publication_name,
            &progress_cutover_intent_id,
            &progress_cutover_authority_id,
            &progress_retired_cutover_authority_id,
            &progress_cutover_config_fingerprint,
            &progress_cutover_provider_identity,
        ) catch |err| {
            self.checkpointWork() catch return err;
            if (self.protected_native_bootstrap) return err;
            try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
            var parsed = parseReplicationSourceConfig(self.alloc, table.name, table.replication_sources_json, source_ordinal, self.destination_authorizer) catch return err;
            defer parsed.deinit(self.alloc);

            callUpsertStatus(self.work_permit, status_sink, .{
                .table_id = table.table_id,
                .source_ordinal = source_ordinal,
                .source_kind = parsed.type_name,
                .external_table = parsed.postgres_table,
                .cutover_mode = progress_cutover_mode.items,
                .slot_name = if (progress_slot_name.items.len > 0)
                    progress_slot_name.items
                else
                    parsed.slot_name,
                .publication_name = if (progress_publication_name.items.len > 0)
                    progress_publication_name.items
                else
                    parsed.publication_name,
                .phase = if (lake_publish_pending) iceberg_snapshot_publish_pending else "failed",
                .checkpoint = if (progress_snapshot_checkpoint.items.len > 0)
                    progress_snapshot_checkpoint.items
                else
                    checkpointSlice(progress_offset),
                .snapshot_offset = @intCast(progress_offset),
                .prepared_checkpoint = progress_prepared_checkpoint.items,
                .stream_checkpoint = "",
                .last_error = @errorName(err),
                .failure_class = classifyReplicationError(err),
                .lag_records = 0,
                .lag_millis = 0,
                .cutover_intent_id = progress_cutover_intent_id,
                .cutover_authority_id = progress_cutover_authority_id,
                .cutover_config_fingerprint = progress_cutover_config_fingerprint,
                .cutover_provider_identity = progress_cutover_provider_identity,
                .retired_cutover_authority_id = progress_retired_cutover_authority_id,
                .retired_slot_name = progress_retired_slot_name.items,
                .retired_publication_name = progress_retired_publication_name.items,
                .updated_at_ms = ioNowMillis(self.io),
            }) catch {};
            self.reachLifecycle(
                .failure_persisted,
                table.table_id,
                source_ordinal,
                @intCast(progress_offset),
                progress_cutover_authority_id,
                progress_snapshot_checkpoint.items,
            ) catch {};
            return err;
        };
    }

    fn runTableSourceInner(
        self: *SnapshotBackfillRunner,
        status_sink: anytype,
        table: metadata_table_manager.TableRecord,
        source_ordinal: u32,
        start_offset: usize,
        existing_status: ?metadata_table_manager.ReplicationSourceStatusRecord,
        lake_publish_pending: *bool,
        progress_offset: *usize,
        progress_snapshot_checkpoint: *std.ArrayListUnmanaged(u8),
        progress_cutover_mode: *std.ArrayListUnmanaged(u8),
        progress_prepared_checkpoint: *std.ArrayListUnmanaged(u8),
        progress_slot_name: *std.ArrayListUnmanaged(u8),
        progress_publication_name: *std.ArrayListUnmanaged(u8),
        progress_retired_slot_name: *std.ArrayListUnmanaged(u8),
        progress_retired_publication_name: *std.ArrayListUnmanaged(u8),
        progress_cutover_intent_id: *u64,
        progress_cutover_authority_id: *u64,
        progress_retired_cutover_authority_id: *u64,
        progress_cutover_config_fingerprint: *[cutover_config_fingerprint_len]u8,
        progress_cutover_provider_identity: *foreign_mod.ExactCutoverIntent.ProviderIdentity,
    ) !BackfillSummary {
        try self.checkpointWork();
        const control = @import("source_control.zig");
        if (self.protected_native_bootstrap) {
            if (existing_status) |prior| {
                if (!control.nativeBootstrapCanReplaceStatus(prior)) return error.SourcePendingWork;
                try callCheckCutoverAuthority(status_sink, table.replication_sources_json, prior);
            } else try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
        } else try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
        var parsed = try parseReplicationSourceConfig(self.alloc, table.name, table.replication_sources_json, source_ordinal, self.destination_authorizer);
        defer parsed.deinit(self.alloc);
        var external = try @import("antfly_local_sources").serverless_external_source_schema_binding.externalBindingFromSchemaJsonAlloc(self.alloc, table.schema_json);
        defer if (external) |*binding| binding.deinit(self.alloc);
        if (self.protected_native_bootstrap) {
            if (external != null or start_offset != 0 or self.batch_size == 0) return error.UnsupportedReplicationRoute;
            parsed.require_exact_cutover = true;
        }
        const lake_owner = if (external) |binding| blk: {
            if (binding.binding.format != .iceberg or binding.binding.write_policy != .iceberg_writer or
                binding.binding.row_identity == null) return error.UnsupportedReplicationRoute;
            try parsed.validateLakeDestination();
            const owner = self.external_destination orelse return error.UnsupportedReplicationRoute;
            const observed = owner.bootstrap_committed orelse return error.UnsupportedReplicationRoute;
            parsed.require_exact_cutover = true;
            if (!lake_publish_pending.*) break :blk owner;
            var status = existing_status orelse return error.UnsupportedReplicationRoute;
            if (status.table_id != table.table_id or status.source_ordinal != source_ordinal or
                !exactCutoverIntentOwnsConfig(status, parsed, exactCutoverConfigFingerprint(table.table_id, source_ordinal, parsed)) or
                !std.mem.eql(u8, status.cutover_mode, cutover_mode_exported_snapshot) or status.prepared_checkpoint.len == 0)
                return error.UnsupportedReplicationRoute;
            try callCheckCutoverAuthority(status_sink, table.replication_sources_json, status);
            if (!try observed(owner.ptr, self.alloc, .{
                .table = table,
                .cutover = status,
                .previous_checkpoint = null,
                .checkpoint = status.prepared_checkpoint,
                .changes = &.{},
                .deadline_ns = try self.workDeadlineNs(),
            })) return error.SourceOutcomeUnresolved;
            try self.checkpointWork();
            try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
            try callCheckCutoverAuthority(status_sink, table.replication_sources_json, status);
            status.phase = "cutover_prepared";
            status.last_error = "";
            status.failure_class = "";
            status.consecutive_failures = 0;
            status.last_success_at_ms = ioNowMillis(self.io);
            status.updated_at_ms = status.last_success_at_ms;
            try callUpsertStatus(self.work_permit, status_sink, status);
            return .{ .final_offset = @intCast(status.snapshot_offset), .snapshot_complete = true };
        } else null;

        var resolved_dsn = try secrets.resolveReferenceWithGenerationOwned(self.alloc, self.secret_store, parsed.dsn);
        defer resolved_dsn.deinit(self.alloc);
        std.log.info(
            "metadata cdc snapshot dsn resolved table={s} source={d} secret_generation={d} secret_source={s}",
            .{ table.name, source_ordinal, resolved_dsn.cacheGeneration(), @tagName(resolved_dsn.source) },
        );

        var phase_snapshot: []const u8 = if (self.protected_native_bootstrap) control.native_bootstrap_snapshot_phase else "snapshot";
        const phase_complete = if (self.protected_native_bootstrap) control.native_bootstrap_prepared_phase else "cutover_prepared";
        const config = foreign_mod.Config{
            .kind = .postgres,
            .dsn = try self.alloc.dupe(u8, resolved_dsn.value),
        };
        var source = try self.registry.create(self.alloc, config);
        defer source.deinit(self.alloc);

        const cutover_config_fingerprint = exactCutoverConfigFingerprint(
            table.table_id,
            source_ordinal,
            parsed,
        );
        const existing_owns_config = if (existing_status) |status|
            exactCutoverIntentOwnsConfig(
                status,
                parsed,
                cutover_config_fingerprint,
            )
        else
            false;
        const exact_config_replaced = if (existing_status) |status|
            exactCutoverConfigWasReplaced(status, existing_owns_config)
        else
            false;
        if (self.protected_native_bootstrap) {
            if (existing_status) |status| {
                if (!existing_owns_config and !std.mem.eql(u8, status.phase, control.native_bootstrap_reseed_phase))
                    return error.ReplicationCutoverAuthorityLost;
            }
        }
        const stored_prepared_checkpoint = if (existing_status) |status|
            if (status.prepared_checkpoint.len > 0) status.prepared_checkpoint else null
        else
            null;
        const stored_cutover_mode = if (existing_status) |status|
            if (status.cutover_mode.len > 0) status.cutover_mode else null
        else
            null;
        const restart_exact_snapshot = exact_config_replaced or
            exactSnapshotRequiresFreshExport(
                parsed.require_exact_cutover,
                existing_status,
            );
        const snapshot_order_fields =
            try deriveSnapshotOrderFieldsAlloc(self.alloc, parsed.key_template);
        defer freeSnapshotOrderFieldsOwned(self.alloc, snapshot_order_fields);
        var snapshot_cursor_json = std.ArrayListUnmanaged(u8).empty;
        defer snapshot_cursor_json.deinit(self.alloc);
        if (!restart_exact_snapshot) {
            if (existing_status) |status| {
                if (snapshotKeysetJsonForCheckpoint(status.checkpoint)) |cursor_json| {
                    if (cursor_json.len > max_snapshot_keyset_json_len)
                        return error.InvalidReplicationSnapshotCursor;
                    try snapshot_cursor_json.appendSlice(self.alloc, cursor_json);
                }
            }
        }
        const effective_start_offset = if (restart_exact_snapshot)
            0
        else
            start_offset;
        progress_offset.* = effective_start_offset;
        if (restart_exact_snapshot) {
            progress_snapshot_checkpoint.clearRetainingCapacity();
        } else if (existing_status != null and
            effective_start_offset > 0 and
            snapshot_order_fields.len > 0 and
            snapshot_cursor_json.items.len == 0)
        {
            return error.InvalidReplicationSnapshotCursor;
        }
        const persisted_prepared_checkpoint = if (restart_exact_snapshot)
            null
        else
            stored_prepared_checkpoint;
        const persisted_cutover_mode = if (restart_exact_snapshot)
            null
        else
            stored_cutover_mode;
        if (parsed.require_exact_cutover) {
            if (stored_cutover_mode) |mode| {
                if (!std.mem.eql(u8, mode, cutover_mode_exported_snapshot) and
                    !std.mem.eql(u8, mode, cutover_mode_exported_snapshot_pending))
                    return error.ReplicationExactCutoverRequired;
                // The pending phase is persisted by the authority claim before
                // PostgreSQL creates the slot. A checkpoint can only be
                // published after preparation completes, at which point the
                // mode is exported_snapshot. Reject impossible combinations
                // instead of guessing whether provider resources are usable.
                if (!restart_exact_snapshot and
                    persisted_prepared_checkpoint != null and
                    std.mem.eql(u8, mode, cutover_mode_exported_snapshot_pending))
                    return error.InvalidReplicationCutoverIntent;
            }
        }

        const resume_pending_authority = existing_owns_config and
            stored_cutover_mode != null and
            std.mem.eql(
                u8,
                stored_cutover_mode.?,
                cutover_mode_exported_snapshot_pending,
            ) and
            existing_status.?.retired_cutover_authority_id != 0 and
            persisted_prepared_checkpoint == null;
        const prior_authority_id = if (existing_status) |status|
            status.cutover_authority_id
        else
            0;
        const cutover_intent_id = if (existing_owns_config)
            existing_status.?.cutover_intent_id
        else
            try newCutoverIntentId(self.io);
        const cutover_authority_id = if (resume_pending_authority)
            existing_status.?.cutover_authority_id
        else
            try newCutoverAuthorityId(self.io, prior_authority_id);
        var exact_slot_name_buffer: [postgres_identifier_max_len]u8 = undefined;
        const exact_slot_name = exactCutoverPhysicalResourceName(
            &exact_slot_name_buffer,
            parsed.slot_name,
            cutover_intent_id,
            cutover_authority_id,
        );
        var exact_publication_name_buffer: [postgres_identifier_max_len]u8 =
            undefined;
        const exact_publication_name = exactCutoverPhysicalResourceName(
            &exact_publication_name_buffer,
            parsed.publication_name,
            cutover_intent_id,
            cutover_authority_id,
        );
        const retired_cutover_authority_id = if (resume_pending_authority)
            existing_status.?.retired_cutover_authority_id
        else
            prior_authority_id;
        const retired_slot_name = if (resume_pending_authority)
            existing_status.?.retired_slot_name
        else if (prior_authority_id != 0)
            existing_status.?.slot_name
        else
            "";
        const retired_publication_name = if (resume_pending_authority)
            existing_status.?.retired_publication_name
        else if (prior_authority_id != 0)
            existing_status.?.publication_name
        else
            "";
        if (retired_cutover_authority_id != 0 and
            (retired_slot_name.len == 0 or retired_publication_name.len == 0))
            return error.InvalidReplicationCutoverIntent;

        var prepare_params = foreign_mod.ReplicationPollParams{
            .table = try self.alloc.dupe(u8, parsed.postgres_table),
            .slot_name = try self.alloc.dupe(u8, exact_slot_name),
            .publication_name = try self.alloc.dupe(u8, exact_publication_name),
            .cutover_lock_name = try self.alloc.dupe(u8, parsed.slot_name),
            .retired_slot_name = if (retired_slot_name.len > 0)
                try self.alloc.dupe(u8, retired_slot_name)
            else
                null,
            .retired_publication_name = if (retired_publication_name.len > 0)
                try self.alloc.dupe(u8, retired_publication_name)
            else
                null,
            .filter_query_json = if (parsed.publication_filter_json) |value| try self.alloc.dupe(u8, value) else null,
            .reclaim_exact_cutover_slot = resume_pending_authority,
        };
        defer prepare_params.deinit(self.alloc);
        const ExactCutoverIntentContext = struct {
            alloc: Allocator,
            runner: *SnapshotBackfillRunner,
            lake_owner: ?ExternalStreamDestination,
            status_sink: @TypeOf(status_sink),
            table: metadata_table_manager.TableRecord,
            expected_replication_sources_json: []const u8,
            expected_authority_id: u64,
            record: metadata_table_manager.ReplicationSourceStatusRecord,
            progress_cutover_mode: *std.ArrayListUnmanaged(u8),
            progress_prepared_checkpoint: *std.ArrayListUnmanaged(u8),
            progress_slot_name: *std.ArrayListUnmanaged(u8),
            progress_publication_name: *std.ArrayListUnmanaged(u8),
            progress_retired_slot_name: *std.ArrayListUnmanaged(u8),
            progress_retired_publication_name: *std.ArrayListUnmanaged(u8),
            progress_cutover_intent_id: *u64,
            progress_cutover_authority_id: *u64,
            progress_retired_cutover_authority_id: *u64,
            progress_cutover_config_fingerprint: *[cutover_config_fingerprint_len]u8,
            progress_cutover_provider_identity: *foreign_mod.ExactCutoverIntent.ProviderIdentity,
            reclaim_provider_identity: ?foreign_mod.ExactCutoverIntent.ProviderIdentity,

            fn persist(
                ptr: *anyopaque,
                provider_identity: foreign_mod.ExactCutoverIntent.ProviderIdentity,
            ) !void {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                if (ctx.reclaim_provider_identity) |expected| {
                    if (!std.mem.eql(u8, &expected, &provider_identity))
                        return error.ExactCutoverProviderIdentityMismatch;
                }
                try ctx.progress_cutover_mode.ensureTotalCapacity(
                    ctx.alloc,
                    cutover_mode_exported_snapshot_pending.len,
                );
                try ctx.progress_slot_name.ensureTotalCapacity(
                    ctx.alloc,
                    ctx.record.slot_name.len,
                );
                try ctx.progress_publication_name.ensureTotalCapacity(
                    ctx.alloc,
                    ctx.record.publication_name.len,
                );
                try ctx.progress_retired_slot_name.ensureTotalCapacity(
                    ctx.alloc,
                    ctx.record.retired_slot_name.len,
                );
                try ctx.progress_retired_publication_name.ensureTotalCapacity(
                    ctx.alloc,
                    ctx.record.retired_publication_name.len,
                );
                // Do not expose the new ownership/authority through ordinary
                // failure status until the synchronous Raft barrier succeeds.
                // A timeout may be ambiguous, but provider mutation has not
                // started and an async status write must not manufacture proof.
                var record = ctx.record;
                record.cutover_provider_identity = provider_identity;
                if (ctx.runner.protected_native_bootstrap) {
                    try ctx.runner.publishNativeSnapshotStatus(ctx.status_sink, ctx.table, record, null, "");
                } else {
                    try requireLegacyOwnership(ctx.status_sink, ctx.alloc, ctx.table, ctx.record.source_ordinal);
                    try callClaimCutoverStatusDurable(
                        ctx.runner.work_permit,
                        ctx.status_sink,
                        ctx.expected_replication_sources_json,
                        ctx.expected_authority_id,
                        record,
                    );
                }
                ctx.record.cutover_provider_identity = provider_identity;
                ctx.progress_cutover_mode.clearRetainingCapacity();
                ctx.progress_cutover_mode.appendSliceAssumeCapacity(
                    cutover_mode_exported_snapshot_pending,
                );
                ctx.progress_prepared_checkpoint.clearRetainingCapacity();
                ctx.progress_slot_name.clearRetainingCapacity();
                ctx.progress_slot_name.appendSliceAssumeCapacity(ctx.record.slot_name);
                ctx.progress_publication_name.clearRetainingCapacity();
                ctx.progress_publication_name.appendSliceAssumeCapacity(
                    ctx.record.publication_name,
                );
                ctx.progress_retired_slot_name.clearRetainingCapacity();
                ctx.progress_retired_slot_name.appendSliceAssumeCapacity(
                    ctx.record.retired_slot_name,
                );
                ctx.progress_retired_publication_name.clearRetainingCapacity();
                ctx.progress_retired_publication_name.appendSliceAssumeCapacity(
                    ctx.record.retired_publication_name,
                );
                ctx.progress_cutover_intent_id.* = ctx.record.cutover_intent_id;
                ctx.progress_cutover_authority_id.* = ctx.record.cutover_authority_id;
                ctx.progress_retired_cutover_authority_id.* =
                    ctx.record.retired_cutover_authority_id;
                ctx.progress_cutover_config_fingerprint.* = ctx.record.cutover_config_fingerprint;
                ctx.progress_cutover_provider_identity.* = provider_identity;
            }

            fn check(ptr: *anyopaque) !void {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                try ctx.runner.checkpointWork();
                if (!ctx.runner.protected_native_bootstrap) try requireLegacyOwnership(ctx.status_sink, ctx.alloc, ctx.table, ctx.record.source_ordinal);
                try callCheckCutoverAuthority(
                    ctx.status_sink,
                    ctx.expected_replication_sources_json,
                    ctx.record,
                );
            }

            fn retirementComplete(ptr: *anyopaque) !void {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                try check(ptr);
                if (ctx.lake_owner) |owner| {
                    if (owner.retire_bootstrap) |retire| try retire(owner.ptr, ctx.alloc, .{
                        .table = ctx.table,
                        .cutover = ctx.record,
                        .previous_checkpoint = null,
                        .checkpoint = "",
                        .changes = &.{},
                        .deadline_ns = try ctx.runner.workDeadlineNs(),
                    });
                }
                var expected = ctx.record;
                expected.updated_at_ms = ioNowMillis(ctx.runner.io);
                var record = expected;
                record.retired_cutover_authority_id = 0;
                record.retired_slot_name = "";
                record.retired_publication_name = "";
                try callCompleteCutoverRetirementDurable(
                    ctx.runner.work_permit,
                    ctx.status_sink,
                    expected,
                );
                ctx.record = record;
                ctx.progress_retired_cutover_authority_id.* = 0;
                ctx.progress_retired_slot_name.clearRetainingCapacity();
                ctx.progress_retired_publication_name.clearRetainingCapacity();
            }
        };
        var exact_cutover_intent_context = ExactCutoverIntentContext{
            .alloc = self.alloc,
            .runner = self,
            .lake_owner = lake_owner,
            .status_sink = status_sink,
            .table = table,
            .expected_replication_sources_json = table.replication_sources_json,
            .expected_authority_id = if (resume_pending_authority)
                cutover_authority_id
            else
                prior_authority_id,
            .record = .{
                .table_id = table.table_id,
                .source_ordinal = source_ordinal,
                .source_kind = parsed.type_name,
                .external_table = parsed.postgres_table,
                .cutover_mode = cutover_mode_exported_snapshot_pending,
                .slot_name = exact_slot_name,
                .publication_name = exact_publication_name,
                .phase = if (self.protected_native_bootstrap) control.native_bootstrap_preparing_phase else "cutover_preparing",
                .checkpoint = "snapshot_offset:0",
                .snapshot_offset = 0,
                .cutover_intent_id = cutover_intent_id,
                .cutover_authority_id = cutover_authority_id,
                .cutover_config_fingerprint = cutover_config_fingerprint,
                .cutover_provider_identity = empty_cutover_provider_identity,
                .retired_cutover_authority_id = retired_cutover_authority_id,
                .retired_slot_name = retired_slot_name,
                .retired_publication_name = retired_publication_name,
                .updated_at_ms = ioNowMillis(self.io),
            },
            .progress_cutover_mode = progress_cutover_mode,
            .progress_prepared_checkpoint = progress_prepared_checkpoint,
            .progress_slot_name = progress_slot_name,
            .progress_publication_name = progress_publication_name,
            .progress_retired_slot_name = progress_retired_slot_name,
            .progress_retired_publication_name = progress_retired_publication_name,
            .progress_cutover_intent_id = progress_cutover_intent_id,
            .progress_cutover_authority_id = progress_cutover_authority_id,
            .progress_retired_cutover_authority_id = progress_retired_cutover_authority_id,
            .progress_cutover_config_fingerprint = progress_cutover_config_fingerprint,
            .progress_cutover_provider_identity = progress_cutover_provider_identity,
            .reclaim_provider_identity = if (prior_authority_id != 0)
                existing_status.?.cutover_provider_identity
            else
                null,
        };
        prepare_params.exact_cutover_intent = .{
            .ptr = &exact_cutover_intent_context,
            .persist_fn = ExactCutoverIntentContext.persist,
            .check_fn = ExactCutoverIntentContext.check,
            .retirement_complete_fn = ExactCutoverIntentContext.retirementComplete,
        };
        try self.checkpointWork();
        const configured_prepared_deadline_ns =
            platform_time.monotonicNs() +| self.prepared_snapshot_timeout_ns;
        const prepared_snapshot_deadline_ns = if (try self.workDeadlineNs()) |deadline_ns|
            @min(configured_prepared_deadline_ns, deadline_ns)
        else
            configured_prepared_deadline_ns;
        var prepared_snapshot = if (effective_start_offset == 0 and
            persisted_prepared_checkpoint == null)
            source.beginPreparedReplicationSnapshot(
                self.alloc,
                prepare_params,
                prepared_snapshot_deadline_ns,
            ) catch |err| switch (err) {
                error.UnsupportedExactCutover => blk: {
                    progress_cutover_mode.clearRetainingCapacity();
                    progress_prepared_checkpoint.clearRetainingCapacity();
                    if (parsed.require_exact_cutover) return error.ReplicationExactCutoverRequired;
                    self.alloc.free(prepare_params.slot_name.?);
                    prepare_params.slot_name = try self.alloc.dupe(u8, parsed.slot_name);
                    self.alloc.free(prepare_params.publication_name.?);
                    prepare_params.publication_name =
                        try self.alloc.dupe(u8, parsed.publication_name);
                    prepare_params.reclaim_exact_cutover_slot = false;
                    prepare_params.exact_cutover_intent = null;
                    try replaceProgressSlice(self.alloc, progress_slot_name, parsed.slot_name);
                    try replaceProgressSlice(
                        self.alloc,
                        progress_publication_name,
                        parsed.publication_name,
                    );
                    progress_retired_slot_name.clearRetainingCapacity();
                    progress_retired_publication_name.clearRetainingCapacity();
                    progress_cutover_intent_id.* = 0;
                    progress_cutover_authority_id.* = 0;
                    progress_retired_cutover_authority_id.* = 0;
                    progress_cutover_config_fingerprint.* = empty_cutover_config_fingerprint;
                    progress_cutover_provider_identity.* = empty_cutover_provider_identity;
                    break :blk null;
                },
                else => return err,
            }
        else
            null;
        try self.checkpointWork();
        defer if (prepared_snapshot) |*prepared| prepared.deinit(self.alloc);
        if (self.protected_native_bootstrap and prepared_snapshot == null) return error.ReplicationExactCutoverRequired;

        var prepare_result: ?foreign_mod.ReplicationPrepareResult = null;
        if (prepared_snapshot == null and persisted_prepared_checkpoint == null) {
            prepare_params.execution_deadline_ns = try self.workDeadlineNs();
            prepare_result = try source.prepareReplication(self.alloc, prepare_params);
            try self.checkpointWork();
            if (parsed.require_exact_cutover and prepare_result.?.slot_existed) {
                return error.ReplicationExactCutoverRequired;
            }
        }
        defer if (prepare_result) |*result| result.deinit(self.alloc);
        var snapshot_reader = if (prepared_snapshot == null)
            source.beginSnapshotQuery(self.alloc) catch |err| switch (err) {
                error.UnsupportedConsistentSnapshot => null,
                else => return err,
            }
        else
            null;
        defer if (snapshot_reader) |*reader| reader.deinit(self.alloc);
        const prepared_checkpoint = if (persisted_prepared_checkpoint) |checkpoint|
            checkpoint
        else if (prepared_snapshot) |prepared|
            prepared.checkpoint
        else
            prepare_result.?.checkpoint;
        const effective_slot_name = if (persisted_prepared_checkpoint != null and
            existing_status != null and existing_status.?.slot_name.len > 0)
            existing_status.?.slot_name
        else
            prepare_params.slot_name.?;
        const effective_publication_name = if (persisted_prepared_checkpoint != null and
            existing_status != null and
            existing_status.?.publication_name.len > 0)
            existing_status.?.publication_name
        else
            prepare_params.publication_name.?;
        try replaceProgressSlice(self.alloc, progress_slot_name, effective_slot_name);
        try replaceProgressSlice(
            self.alloc,
            progress_publication_name,
            effective_publication_name,
        );
        try checkProgressCutoverAuthority(
            if (self.protected_native_bootstrap) control.native_bootstrap_preparing_phase else null,
            self.alloc,
            status_sink,
            table,
            source_ordinal,
            parsed,
            effective_slot_name,
            effective_publication_name,
            progress_cutover_intent_id.*,
            progress_cutover_authority_id.*,
            progress_cutover_config_fingerprint.*,
            progress_cutover_provider_identity.*,
        );
        const cutover_mode = if (prepared_snapshot != null)
            cutover_mode_exported_snapshot
        else if (persisted_cutover_mode) |mode|
            mode
        else if (prepare_result.?.slot_existed)
            "slot_resumed"
        else
            "slot_first";
        try replaceProgressSlice(self.alloc, progress_cutover_mode, cutover_mode);
        try replaceProgressSlice(
            self.alloc,
            progress_prepared_checkpoint,
            prepared_checkpoint,
        );

        const prepared_status: metadata_table_manager.ReplicationSourceStatusRecord = .{
            .table_id = table.table_id,
            .source_ordinal = source_ordinal,
            .source_kind = parsed.type_name,
            .external_table = parsed.postgres_table,
            .cutover_mode = cutover_mode,
            .slot_name = effective_slot_name,
            .publication_name = effective_publication_name,
            .phase = phase_snapshot,
            .checkpoint = if (progress_snapshot_checkpoint.items.len > 0)
                progress_snapshot_checkpoint.items
            else
                checkpointSlice(effective_start_offset),
            .snapshot_offset = @intCast(effective_start_offset),
            .prepared_checkpoint = prepared_checkpoint,
            .stream_checkpoint = "",
            .last_error = "",
            .failure_class = "",
            .lag_records = 0,
            .lag_millis = 0,
            .consecutive_failures = 0,
            .last_source_commit_at_ms = 0,
            .last_success_at_ms = 0,
            .last_change_applied_at_ms = 0,
            .cutover_intent_id = progress_cutover_intent_id.*,
            .cutover_authority_id = progress_cutover_authority_id.*,
            .cutover_config_fingerprint = progress_cutover_config_fingerprint.*,
            .cutover_provider_identity = progress_cutover_provider_identity.*,
            .updated_at_ms = ioNowMillis(self.io),
        };
        try self.publishNativeSnapshotStatus(status_sink, table, prepared_status, null, "");
        try self.reachLifecycle(
            .provider_prepared,
            table.table_id,
            source_ordinal,
            @intCast(effective_start_offset),
            progress_cutover_authority_id.*,
            prepared_checkpoint,
        );

        var summary: BackfillSummary = .{
            .final_offset = effective_start_offset,
        };
        progress_offset.* = effective_start_offset;

        var bulk_ingest_tables: std.ArrayListUnmanaged([]const u8) = .empty;
        defer bulk_ingest_tables.deinit(self.alloc);
        if (lake_owner == null and !self.protected_native_bootstrap) try beginBackfillBulkIngestWindow(self.alloc, self.write_source, table.name, parsed, &bulk_ingest_tables);
        if (lake_owner != null and (prepared_snapshot == null or effective_start_offset != 0 or snapshot_order_fields.len == 0)) return error.ReplicationExactCutoverRequired;
        var lake_pages: std.ArrayList([32]u8) = .empty;
        defer lake_pages.deinit(self.alloc);
        var lake_bytes: usize = 0;
        const lake_catalog = @import("antfly_local_sources").serverless_external_source_mod.lake_catalog;
        errdefer abortBackfillBulkIngestWindow(self.write_source, bulk_ingest_tables.items);

        const PageSink = struct {
            sink: @TypeOf(status_sink),
            table: metadata_table_manager.TableRecord,
            record: metadata_table_manager.ReplicationSourceStatusRecord,
            context: WorkContext,

            fn commit(raw: *anyopaque, a: Allocator, id: db_mod.types.TxnId, begin_ns: u64, requests: []const transaction_contract.TableCommitRequest, sync: db_mod.types.SyncLevel) !void {
                const page: *@This() = @ptrCast(@alignCast(raw));
                try page.sink.commitNativeReplicationSnapshotPage(a, page.table, page.record, id, begin_ns, requests, sync, page.context);
            }
        };
        var hosted_page: PageSink = undefined;
        const Sink = switch (@typeInfo(@TypeOf(status_sink))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(status_sink),
        };
        var quantum_exhausted = false;
        while (true) {
            try self.checkpointWork();
            try checkProgressCutoverAuthority(
                if (self.protected_native_bootstrap) phase_snapshot else null,
                self.alloc,
                status_sink,
                table,
                source_ordinal,
                parsed,
                effective_slot_name,
                effective_publication_name,
                progress_cutover_intent_id.*,
                progress_cutover_authority_id.*,
                progress_cutover_config_fingerprint.*,
                progress_cutover_provider_identity.*,
            );
            var params = foreign_mod.QueryParams{
                .table = try self.alloc.dupe(u8, parsed.postgres_table),
                .filter_query_json = if (snapshot_cursor_json.items.len > 0)
                    try snapshotFilterWithCursorAlloc(
                        self.alloc,
                        parsed.publication_filter_json,
                        snapshot_order_fields,
                        snapshot_cursor_json.items,
                    )
                else if (parsed.publication_filter_json) |value|
                    try self.alloc.dupe(u8, value)
                else
                    null,
                .limit = if (self.protected_native_bootstrap) try std.math.add(usize, self.batch_size, 1) else self.batch_size,
                .offset = if (snapshot_order_fields.len > 0)
                    0
                else
                    summary.final_offset,
                .execution_deadline_ns = try self.workDeadlineNs(),
                .order_by = try cloneSnapshotOrderFieldsAlloc(
                    self.alloc,
                    snapshot_order_fields,
                ),
            };
            defer params.deinit(self.alloc);
            var result = if (prepared_snapshot) |prepared|
                try prepared.reader.query(self.alloc, params)
            else if (snapshot_reader) |reader|
                try reader.query(self.alloc, params)
            else
                try source.query(self.alloc, params);
            defer result.deinit(self.alloc);
            try self.checkpointWork();
            try checkProgressCutoverAuthority(
                if (self.protected_native_bootstrap) phase_snapshot else null,
                self.alloc,
                status_sink,
                table,
                source_ordinal,
                parsed,
                effective_slot_name,
                effective_publication_name,
                progress_cutover_intent_id.*,
                progress_cutover_authority_id.*,
                progress_cutover_config_fingerprint.*,
                progress_cutover_provider_identity.*,
            );

            const candidates = result.rows[0..@min(result.rows.len, self.batch_size)];
            if (candidates.len == 0) break;
            const encoded_page = if (self.protected_native_bootstrap)
                try encodeNativeSnapshotPage(self.alloc, candidates, @import("topology_protocol.zig").max_native_snapshot_page_bytes)
            else
                null;
            defer if (encoded_page) |page| self.alloc.free(page.bytes);
            const rows = if (encoded_page) |page| candidates[0..page.row_count] else candidates;
            const final_page = self.protected_native_bootstrap and result.rows.len == rows.len;
            const next_snapshot_checkpoint = if (snapshot_order_fields.len > 0)
                try snapshotKeysetCheckpointForRowAlloc(
                    self.alloc,
                    rows[rows.len - 1],
                    snapshot_order_fields,
                )
            else
                null;
            defer if (next_snapshot_checkpoint) |checkpoint|
                self.alloc.free(checkpoint);
            if (next_snapshot_checkpoint) |checkpoint| {
                _ = try advancingSnapshotCursorJson(
                    snapshot_cursor_json.items,
                    checkpoint,
                );
            }

            var completed_page: ?[32]u8 = null;
            const page_transaction = if (self.protected_native_bootstrap) blk: {
                // Persist the exact page boundary before dispatch. Recovery
                // can correlate the retained decision without the export.
                const end_offset = try std.math.add(usize, summary.final_offset, rows.len);
                var applying = prepared_status;
                applying.phase = control.native_bootstrap_applying_phase;
                applying.snapshot_offset = @intCast(summary.final_offset);
                applying.checkpoint = if (progress_snapshot_checkpoint.items.len > 0)
                    progress_snapshot_checkpoint.items
                else
                    prepared_status.checkpoint;
                applying.updated_at_ms = ioNowMillis(self.io);
                const encoded_rows = encoded_page.?.bytes;
                const cursor = next_snapshot_checkpoint orelse checkpointSlice(end_offset);
                applying.pending_snapshot_page = .{
                    .end_offset = @intCast(end_offset),
                    .payload_digest = try control.nativeSnapshotPageDigest(
                        prepared_status,
                        @intCast(summary.final_offset),
                        @intCast(end_offset),
                        final_page,
                        cursor,
                        encoded_rows,
                    ),
                    .final = final_page,
                    .managed_dispatch = @hasDecl(Sink, "captureNativeReplicationSnapshotPage") or @hasDecl(Sink, "commitNativeReplicationSnapshotPage"),
                    .checkpoint = cursor,
                };
                if (comptime @hasDecl(Sink, "captureNativeReplicationSnapshotPage")) {
                    try status_sink.captureNativeReplicationSnapshotPage(table, applying, encoded_rows, try self.snapshotContext());
                    summary.final_offset = end_offset;
                    if (final_page) return summary;
                    if (next_snapshot_checkpoint) |checkpoint| {
                        const cursor_json = try advancingSnapshotCursorJson(snapshot_cursor_json.items, checkpoint);
                        try replaceProgressSlice(self.alloc, &snapshot_cursor_json, cursor_json);
                    }
                    continue;
                }
                completed_page = applying.pending_snapshot_page.?.payload_digest;
                try self.publishNativeSnapshotStatus(status_sink, table, applying, null, if (applying.pending_snapshot_page.?.managed_dispatch) encoded_rows else "");
                phase_snapshot = applying.phase;
                try self.checkpointWork();
                var transaction = try SnapshotPageTransaction.init(prepared_status, summary.final_offset, applying.updated_at_ms);
                if (comptime @hasDecl(Sink, "commitNativeReplicationSnapshotPage")) {
                    hosted_page = .{
                        .sink = status_sink,
                        .table = table,
                        .record = applying,
                        .context = try self.snapshotContext(),
                    };
                    transaction.hosted = .{ .ptr = &hosted_page, .commit = PageSink.commit };
                }
                break :blk transaction;
            } else null;

            if (lake_owner) |owner| {
                if (rows.len > lake_catalog.row_commit.max_bootstrap_rows - summary.final_offset) return error.LakeWriteTooLarge;
                const stage_page = owner.stage_snapshot_page orelse return error.UnsupportedReplicationRoute;
                for (rows) |row| {
                    const encoded = try std.json.Stringify.valueAlloc(self.alloc, row, .{});
                    defer self.alloc.free(encoded);
                    if (encoded.len > lake_catalog.types.max_commit_bytes - lake_bytes) return error.LakeWriteTooLarge;
                    lake_bytes += encoded.len;
                }
                const page = try stage_page(owner.ptr, self.alloc, .{
                    .table = table,
                    .cutover = prepared_status,
                    .previous_checkpoint = null,
                    .checkpoint = prepared_checkpoint,
                    .changes = &.{},
                    .snapshot_rows = rows,
                    .deadline_ns = try self.workDeadlineNs(),
                });
                try lake_pages.append(self.alloc, page);
            } else if (self.protected_native_bootstrap and (parsed.has_update_transforms or parsed.has_routes)) {
                // Retain one native transaction per page across all routed
                // effects. A participant crash cannot apply a page prefix.
                const changes = try self.alloc.alloc(foreign_mod.ReplicationChange, rows.len);
                defer self.alloc.free(changes);
                for (rows, changes) |row, *change| {
                    change.* = .{ .op = .insert, .checkpoint = "", .row = row };
                }
                _ = try applyReplicationTransaction(self.alloc, self.write_source, table.name, changes, parsed, cdc_snapshot_window_sync_level, page_transaction);
            } else if (parsed.has_update_transforms or parsed.has_routes) {
                for (rows) |row| {
                    try self.checkpointWork();
                    try checkProgressCutoverAuthority(
                        if (self.protected_native_bootstrap) phase_snapshot else null,
                        self.alloc,
                        status_sink,
                        table,
                        source_ordinal,
                        parsed,
                        effective_slot_name,
                        effective_publication_name,
                        progress_cutover_intent_id.*,
                        progress_cutover_authority_id.*,
                        progress_cutover_config_fingerprint.*,
                        progress_cutover_provider_identity.*,
                    );
                    const empty_checkpoint = try self.alloc.dupe(u8, "");
                    defer self.alloc.free(empty_checkpoint);
                    _ = try applyReplicationChange(self.alloc, self.write_source, table.name, .{
                        .op = .insert,
                        .checkpoint = empty_checkpoint,
                        .row = row,
                    }, parsed, cdc_snapshot_window_sync_level);
                    try self.checkpointWork();
                }
            } else {
                const writes = try rowsToBatchWritesAlloc(self.alloc, rows, parsed.key_template);
                defer freeBatchWritesOwned(self.alloc, writes);

                if (page_transaction) |transaction| {
                    try transaction.commit(self.alloc, self.write_source, &.{.{
                        .table_name = table.name,
                        .source_producer = .legacy_cdc,
                        .writes = writes,
                    }}, cdc_snapshot_window_sync_level);
                } else try applyReplicationSnapshotRowsRequired(self.alloc, self.write_source, table.name, writes, cdc_snapshot_window_sync_level);
                try self.checkpointWork();
            }

            try self.reachLifecycle(
                .snapshot_batch_applied,
                table.table_id,
                source_ordinal,
                @intCast(summary.final_offset + rows.len),
                progress_cutover_authority_id.*,
                if (next_snapshot_checkpoint) |checkpoint| checkpoint else "",
            );

            // Applying the target batch and publishing its durable source
            // checkpoint are separate ownership-sensitive steps. Revalidate
            // the work lease in that gap so a stale owner can never advance
            // progress after losing authority. The target operation is
            // idempotent, so a replacement may safely replay it from the last
            // durable checkpoint.
            try self.checkpointWork();

            try checkProgressCutoverAuthority(
                if (self.protected_native_bootstrap) phase_snapshot else null,
                self.alloc,
                status_sink,
                table,
                source_ordinal,
                parsed,
                effective_slot_name,
                effective_publication_name,
                progress_cutover_intent_id.*,
                progress_cutover_authority_id.*,
                progress_cutover_config_fingerprint.*,
                progress_cutover_provider_identity.*,
            );
            summary.rows_applied += rows.len;
            summary.batches_applied += 1;
            summary.final_offset += rows.len;
            if (lake_owner == null) progress_offset.* = summary.final_offset;
            if (next_snapshot_checkpoint) |checkpoint| {
                try replaceProgressSlice(
                    self.alloc,
                    progress_snapshot_checkpoint,
                    checkpoint,
                );
                const cursor_json = try advancingSnapshotCursorJson(
                    snapshot_cursor_json.items,
                    checkpoint,
                );
                try replaceProgressSlice(
                    self.alloc,
                    &snapshot_cursor_json,
                    cursor_json,
                );
            } else {
                try replaceProgressSlice(
                    self.alloc,
                    progress_snapshot_checkpoint,
                    checkpointSlice(summary.final_offset),
                );
            }

            if (lake_owner == null) {
                const updated_at_ms = ioNowMillis(self.io);
                try self.publishNativeSnapshotStatus(status_sink, table, .{
                    .table_id = table.table_id,
                    .source_ordinal = source_ordinal,
                    .source_kind = parsed.type_name,
                    .external_table = parsed.postgres_table,
                    .cutover_mode = cutover_mode,
                    .slot_name = effective_slot_name,
                    .publication_name = effective_publication_name,
                    .phase = if (final_page) phase_complete else phase_snapshot,
                    .checkpoint = progress_snapshot_checkpoint.items,
                    .snapshot_offset = @intCast(summary.final_offset),
                    .prepared_checkpoint = prepared_checkpoint,
                    .stream_checkpoint = "",
                    .last_error = "",
                    .failure_class = "",
                    .lag_records = 0,
                    .lag_millis = 0,
                    .consecutive_failures = 0,
                    .last_source_commit_at_ms = 0,
                    .last_success_at_ms = ioNowMillis(self.io),
                    .last_change_applied_at_ms = ioNowMillis(self.io),
                    .cutover_intent_id = progress_cutover_intent_id.*,
                    .cutover_authority_id = progress_cutover_authority_id.*,
                    .cutover_config_fingerprint = progress_cutover_config_fingerprint.*,
                    .cutover_provider_identity = progress_cutover_provider_identity.*,
                    .updated_at_ms = updated_at_ms,
                }, completed_page, "");
                try self.reachLifecycle(
                    .snapshot_checkpoint_persisted,
                    table.table_id,
                    source_ordinal,
                    @intCast(summary.final_offset),
                    progress_cutover_authority_id.*,
                    progress_snapshot_checkpoint.items,
                );
            }
            try self.checkpointWork();

            if (final_page) {
                try self.reachLifecycle(.cutover_prepared, table.table_id, source_ordinal, @intCast(summary.final_offset), progress_cutover_authority_id.*, prepared_checkpoint);
                summary.snapshot_complete = true;
                return summary;
            }
            if (!self.protected_native_bootstrap and rows.len < self.batch_size) break;
            if (snapshot_order_fields.len > 0 and
                prepared_snapshot == null and
                self.quantum_deadline_ns != null and
                platform_time.monotonicNs() >= self.quantum_deadline_ns.?)
            {
                quantum_exhausted = true;
                break;
            }
        }

        try self.checkpointWork();
        try checkProgressCutoverAuthority(
            if (self.protected_native_bootstrap) phase_snapshot else null,
            self.alloc,
            status_sink,
            table,
            source_ordinal,
            parsed,
            effective_slot_name,
            effective_publication_name,
            progress_cutover_intent_id.*,
            progress_cutover_authority_id.*,
            progress_cutover_config_fingerprint.*,
            progress_cutover_provider_identity.*,
        );
        try finishBackfillBulkIngestWindow(self.alloc, self.write_source, bulk_ingest_tables.items);
        try self.checkpointWork();
        try checkProgressCutoverAuthority(
            if (self.protected_native_bootstrap) phase_snapshot else null,
            self.alloc,
            status_sink,
            table,
            source_ordinal,
            parsed,
            effective_slot_name,
            effective_publication_name,
            progress_cutover_intent_id.*,
            progress_cutover_authority_id.*,
            progress_cutover_config_fingerprint.*,
            progress_cutover_provider_identity.*,
        );
        bulk_ingest_tables.clearRetainingCapacity();
        if (quantum_exhausted) return summary;

        if (lake_owner) |owner| {
            const pending: metadata_table_manager.ReplicationSourceStatusRecord = .{
                .table_id = table.table_id,
                .source_ordinal = source_ordinal,
                .source_kind = parsed.type_name,
                .external_table = parsed.postgres_table,
                .cutover_mode = cutover_mode,
                .slot_name = effective_slot_name,
                .publication_name = effective_publication_name,
                .phase = iceberg_snapshot_publish_pending,
                .checkpoint = progress_snapshot_checkpoint.items,
                .snapshot_offset = @intCast(summary.final_offset),
                .prepared_checkpoint = prepared_checkpoint,
                .cutover_intent_id = progress_cutover_intent_id.*,
                .cutover_authority_id = progress_cutover_authority_id.*,
                .cutover_config_fingerprint = progress_cutover_config_fingerprint.*,
                .cutover_provider_identity = progress_cutover_provider_identity.*,
                .updated_at_ms = ioNowMillis(self.io),
            };
            const stage = owner.stage_bootstrap orelse return error.UnsupportedReplicationRoute;
            var request: ExternalStreamDestination.Request = .{
                .table = table,
                .cutover = pending,
                .previous_checkpoint = null,
                .checkpoint = prepared_checkpoint,
                .changes = &.{},
                .snapshot_chunks = lake_pages.items,
                .deadline_ns = try self.workDeadlineNs(),
            };
            try stage(owner.ptr, self.alloc, request);
            try self.checkpointWork();
            try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
            try callCheckCutoverAuthority(status_sink, table.replication_sources_json, pending);
            try callUpsertStatus(self.work_permit, status_sink, pending);
            progress_offset.* = summary.final_offset;
            lake_publish_pending.* = true;
            request.snapshot_chunks = null;
            const recover = owner.bootstrap_committed orelse return error.UnsupportedReplicationRoute;
            if (!try recover(owner.ptr, self.alloc, request)) return error.SourceOutcomeUnresolved;
            try self.checkpointWork();
            try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
            try callCheckCutoverAuthority(status_sink, table.replication_sources_json, pending);
        }

        try self.publishNativeSnapshotStatus(status_sink, table, .{
            .table_id = table.table_id,
            .source_ordinal = source_ordinal,
            .source_kind = parsed.type_name,
            .external_table = parsed.postgres_table,
            .cutover_mode = cutover_mode,
            .slot_name = effective_slot_name,
            .publication_name = effective_publication_name,
            .phase = phase_complete,
            .checkpoint = if (progress_snapshot_checkpoint.items.len > 0)
                progress_snapshot_checkpoint.items
            else
                checkpointSlice(summary.final_offset),
            .snapshot_offset = @intCast(summary.final_offset),
            .prepared_checkpoint = prepared_checkpoint,
            .stream_checkpoint = "",
            .last_error = "",
            .failure_class = "",
            .lag_records = 0,
            .lag_millis = 0,
            .consecutive_failures = 0,
            .last_source_commit_at_ms = 0,
            .last_success_at_ms = if (summary.rows_applied > 0) ioNowMillis(self.io) else 0,
            .last_change_applied_at_ms = if (summary.rows_applied > 0) ioNowMillis(self.io) else 0,
            .cutover_intent_id = progress_cutover_intent_id.*,
            .cutover_authority_id = progress_cutover_authority_id.*,
            .cutover_config_fingerprint = progress_cutover_config_fingerprint.*,
            .cutover_provider_identity = progress_cutover_provider_identity.*,
            .updated_at_ms = ioNowMillis(self.io),
        }, null, "");
        try self.reachLifecycle(
            .cutover_prepared,
            table.table_id,
            source_ordinal,
            @intCast(summary.final_offset),
            progress_cutover_authority_id.*,
            prepared_checkpoint,
        );

        summary.snapshot_complete = true;
        return summary;
    }
};

const EncodedNativeSnapshotPage = struct {
    bytes: []u8,
    row_count: usize,
};

fn encodeNativeSnapshotPage(a: Allocator, rows: []const std.json.Value, max_bytes: usize) !EncodedNativeSnapshotPage {
    if (rows.len == 0 or max_bytes < 2) return error.ReplicationSnapshotRowTooLarge;
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    defer bytes.deinit(a);
    try bytes.append(a, '[');
    var count: usize = 0;
    for (rows) |row| {
        const encoded = try std.json.Stringify.valueAlloc(a, row, .{});
        defer a.free(encoded);
        const separator: usize = if (count == 0) 0 else 1;
        if (encoded.len > max_bytes - bytes.items.len - 1 -| separator) break;
        if (separator != 0) try bytes.append(a, ',');
        try bytes.appendSlice(a, encoded);
        count += 1;
    }
    if (count == 0) return error.ReplicationSnapshotRowTooLarge;
    try bytes.append(a, ']');
    return .{ .bytes = try bytes.toOwnedSlice(a), .row_count = count };
}

fn beginBackfillBulkIngestWindow(
    alloc: Allocator,
    write_source: table_writes_api.TableWriteSource,
    table_name: []const u8,
    parsed: ParsedReplicationSourceConfig,
    opened_tables: *std.ArrayListUnmanaged([]const u8),
) !void {
    errdefer {
        abortBackfillBulkIngestWindow(write_source, opened_tables.items);
        opened_tables.clearRetainingCapacity();
    }

    if (parsed.routes.len == 0) {
        try beginBackfillBulkIngestTable(alloc, write_source, table_name, opened_tables);
        return;
    }

    for (parsed.routes) |route| {
        if (backfillBulkIngestTableOpened(opened_tables.items, route.target_table)) continue;
        try beginBackfillBulkIngestTable(alloc, write_source, route.target_table, opened_tables);
    }
}

fn beginBackfillBulkIngestTable(
    alloc: Allocator,
    write_source: table_writes_api.TableWriteSource,
    table_name: []const u8,
    opened_tables: *std.ArrayListUnmanaged([]const u8),
) !void {
    if ((try write_source.beginBulkIngest(alloc, table_name)) == null) return;
    try opened_tables.append(alloc, table_name);
}

fn finishBackfillBulkIngestWindow(
    alloc: Allocator,
    write_source: table_writes_api.TableWriteSource,
    opened_tables: []const []const u8,
) !void {
    for (opened_tables) |table_name| {
        _ = try write_source.finishBulkIngest(alloc, table_name, .{
            .compact = false,
            .max_deferred_l0_runs = 64,
        });
    }
}

fn abortBackfillBulkIngestWindow(
    write_source: table_writes_api.TableWriteSource,
    opened_tables: []const []const u8,
) void {
    for (opened_tables) |table_name| write_source.abortBulkIngest(table_name);
}

fn backfillBulkIngestTableOpened(opened_tables: []const []const u8, table_name: []const u8) bool {
    for (opened_tables) |opened| {
        if (std.mem.eql(u8, opened, table_name)) return true;
    }
    return false;
}

pub const BackfillRoundSummary = struct {
    tables_considered: usize = 0,
    sources_considered: usize = 0,
    sources_skipped_destination_actor: usize = 0,
    sources_started: usize = 0,
    sources_resumed: usize = 0,
    sources_skipped_complete: usize = 0,
    sources_completed: usize = 0,
    sources_yielded: usize = 0,
    /// Sources whose error was recorded on their status; the round moved on.
    sources_failed: usize = 0,
};

pub const StreamSummary = struct {
    changes_applied: usize = 0,
    writes_applied: usize = 0,
    deletes_applied: usize = 0,
    last_checkpoint_len: usize = 0,
};

const ReplicationApplySummary = struct {
    writes_applied: usize = 0,
    deletes_applied: usize = 0,
};

pub const StreamingRoundSummary = struct {
    tables_considered: usize = 0,
    sources_considered: usize = 0,
    sources_skipped_destination_actor: usize = 0,
    sources_started: usize = 0,
    sources_resumed: usize = 0,
    sources_skipped_pending_snapshot: usize = 0,
    sources_polled: usize = 0,
    changes_applied: usize = 0,
    /// Sources whose error was recorded on their status; the round moved on.
    sources_failed: usize = 0,
};

/// Resume point for the per-round (table, source) work loop. A round's five
/// second quantum is shared across every source; without this, a source that
/// repeatedly blocks until its own call times out leaves nothing for sources
/// later in the list, because the next round always restarted from the
/// first table. The caller owns one of these across rounds (a fresh
/// coordinator, like a fresh round, starts at the default and resumes at
/// the top, same as before this existed).
pub const SourceRoundCursor = struct {
    valid: bool = false,
    table_id: u64 = 0,
    source_ordinal: u32 = 0,

    /// Index of `table_id` within `tables` in the order the caller supplied
    /// them, or 0 when the cursor is unset or that table is gone (dropped,
    /// or renamed out from under a stale cursor) — natural order resumes.
    fn startTableIndex(self: SourceRoundCursor, tables: []const metadata_table_manager.TableRecord) usize {
        if (!self.valid) return 0;
        for (tables, 0..) |table, index| if (table.table_id == self.table_id) return index;
        return 0;
    }

    fn startOrdinal(self: SourceRoundCursor, table: metadata_table_manager.TableRecord, source_count: usize) usize {
        if (!self.valid or table.table_id != self.table_id or source_count == 0) return 0;
        return @as(usize, self.source_ordinal) % source_count;
    }
};

/// One table's share of a round's `[0, tables.len]` walk (see
/// `roundOrdinalRange`): `visited_tables` in `[0, tables.len)` visits each
/// table once in its natural, cursor-rotated order; `visited_tables ==
/// tables.len` revisits the *starting* table (the one `visited_tables == 0`
/// named) one more time to close the loop. Every other table index only
/// appears once, so this extra pass is always the same table the round
/// began on.
fn roundTableIsWrapVisit(visited_tables: usize, tables_len: usize) bool {
    return visited_tables == tables_len;
}

const RoundOrdinalRange = struct { begin: usize, end: usize };

/// The slice of a table's sources to attempt during one visit, given where
/// the cursor says this round should resume. On the non-wrap visit this is
/// the forward run from the resume point (or all of it, for a table other
/// than the one the cursor named) to the end of its source list. On the
/// wrap visit -- the extra pass described by `roundTableIsWrapVisit` -- it
/// is the complementary prefix, `[0, resume point)`, so a round that makes
/// it all the way around attempts every source in the table exactly once
/// without ever re-visiting the one it already ran past, and -- critically
/// -- without requiring that the starting table finish before any later
/// table gets a turn: the prefix is only attempted after every other table
/// has had its full, uninterrupted pass this round.
fn roundOrdinalRange(
    cursor: SourceRoundCursor,
    table: metadata_table_manager.TableRecord,
    source_count: usize,
    is_wrap: bool,
) RoundOrdinalRange {
    const resume_at = cursor.startOrdinal(table, source_count);
    return if (is_wrap)
        .{ .begin = 0, .end = resume_at }
    else
        .{ .begin = resume_at, .end = source_count };
}

/// Where a round's cursor should resume after a (table, source) pair's turn
/// ends *without finishing* for a reason other than quantum expiry -- e.g. a
/// snapshot that exhausted its own batch quantum mid-snapshot and yielded.
/// Unlike the quantum-expiry paths, which point back at the very pair that
/// never got to run this round, this points at the *next* pair in the
/// round's walk order (see `roundTableIsWrapVisit`/`roundOrdinalRange`): the
/// pair that just yielded already got its turn and resumes its own progress
/// from its durable checkpoint whenever it's next reached, so skipping past
/// it here loses no work while giving every later pair in the sequence a
/// turn instead of letting one perpetually-yielding source monopolize every
/// round.
fn nextCursorAfterYield(
    tables: []const metadata_table_manager.TableRecord,
    start_table_index: usize,
    visited_tables: usize,
    is_wrap: bool,
    table: metadata_table_manager.TableRecord,
    source_count: usize,
    ordinal: usize,
) SourceRoundCursor {
    const next_ordinal = ordinal + 1;
    // On the wrap visit, `next_ordinal` reaching the end of its range just
    // closes the loop back to the round's original resume point -- the same
    // table/ordinal pair the cursor already names -- so no table lookup is
    // needed either way.
    if (is_wrap or next_ordinal < source_count) {
        return .{ .valid = true, .table_id = table.table_id, .source_ordinal = @intCast(next_ordinal) };
    }
    // The yielding pair was the last source in its table's slice: the next
    // pair in the walk order is the first source of the next table.
    const next_table = tables[(start_table_index + visited_tables + 1) % tables.len];
    return .{ .valid = true, .table_id = next_table.table_id, .source_ordinal = 0 };
}

const LegacyIntake = enum { allowed, destination_actor, unproven };
fn requireLegacyOwnership(service: anytype, a: Allocator, table: metadata_table_manager.TableRecord, ordinal: u32) !void {
    switch (try legacyIntake(service, a, table, ordinal)) {
        .allowed => {},
        .destination_actor => return error.SourcePendingWork,
        .unproven => return error.SourceOutcomeUnresolved,
    }
}
fn legacyIntake(service: anytype, a: Allocator, table: metadata_table_manager.TableRecord, ordinal: u32) !LegacyIntake {
    const Service = switch (@typeInfo(@TypeOf(service))) {
        .pointer => |pointer| pointer.child,
        else => @TypeOf(service),
    };
    // Legacy-only test sinks retain the old interface; production owners
    // expose the qualified actor-state gate.
    if (comptime !@hasDecl(Service, "legacyReplicationSourceIntakeAllowed")) return .allowed;
    const definition = @import("source_control.zig").definitionDigest(a, table.replication_sources_json, ordinal) catch |err| return switch (err) {
        error.InvalidSourceControl => .unproven,
        else => err,
    };
    const permitted = service.legacyReplicationSourceIntakeAllowed(table.table_id, ordinal, definition) catch |err| return switch (err) {
        error.SourceAdmissionBackpressure, error.SourceControlCorrupt, error.InvalidSourceControl => .unproven,
        else => err,
    };
    return if (permitted) .allowed else .destination_actor;
}

fn runSelectedSnapshot(
    runner: *SnapshotBackfillRunner,
    service: anytype,
    table: metadata_table_manager.TableRecord,
    ordinal: u32,
    start_offset: usize,
    existing: ?metadata_table_manager.ReplicationSourceStatusRecord,
) !BackfillSummary {
    const Service = switch (@typeInfo(@TypeOf(service))) {
        .pointer => |pointer| pointer.child,
        else => @TypeOf(service),
    };
    if (comptime @hasDecl(Service, "admitFreshNativeReplicationBootstrap")) {
        if (existing == null and !runner.protected_native_bootstrap) {
            if (try supportsProtectedNativeBootstrap(runner.alloc, table, ordinal, runner.destination_authorizer, runner.native_bootstrap_admission)) {
                try service.admitFreshNativeReplicationBootstrap(try runner.workDeadlineNs());
                runner.protected_native_bootstrap = true;
            }
        }
    }
    return runner.runTableSourceFromStatus(service, table, ordinal, start_offset, existing);
}

pub const NativeBootstrapAdmission = enum { explicit_cutover, default_cutover, all_native_sources };

pub fn supportsProtectedNativeBootstrap(
    a: Allocator,
    table: metadata_table_manager.TableRecord,
    ordinal: u32,
    authorizer: ?stored_destination_authorization.Authorizer,
    admission: NativeBootstrapAdmission,
) !bool {
    var parsed = try parseReplicationSourceConfig(a, table.name, table.replication_sources_json, ordinal, authorizer);
    defer parsed.deinit(a);
    const selected = switch (admission) {
        .explicit_cutover => parsed.require_exact_cutover,
        .default_cutover => parsed.require_exact_cutover or !parsed.exact_cutover_configured,
        .all_native_sources => true,
    };
    if (!selected) return false;
    var external = try @import("antfly_local_sources").serverless_external_source_schema_binding.externalBindingFromSchemaJsonAlloc(a, table.schema_json);
    defer if (external) |*binding| binding.deinit(a);
    return external == null;
}

pub const SnapshotBackfillCoordinator = struct {
    alloc: Allocator,
    runner: SnapshotBackfillRunner,
    runtime_quantum_ns: u64 = default_runtime_quantum_ns,
    cursor: SourceRoundCursor = .{},

    pub fn runRound(self: *SnapshotBackfillCoordinator, service: anytype) !BackfillRoundSummary {
        const Service = switch (@typeInfo(@TypeOf(service))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(service),
        };

        try self.runner.checkpointWork();
        const quantum_deadline_ns =
            platform_time.monotonicNs() +| self.runtime_quantum_ns;
        self.runner.quantum_deadline_ns = quantum_deadline_ns;
        defer self.runner.quantum_deadline_ns = null;
        var readiness_snapshot = if (comptime @hasDecl(Service, "captureReplicationSnapshot"))
            try service.captureReplicationSnapshot()
        else
            try metadata_api.captureSnapshot(self.alloc, service);
        defer if (comptime @hasDecl(Service, "captureReplicationSnapshot")) {
            service.freeReplicationSnapshot(&readiness_snapshot);
        } else {
            metadata_api.freeSnapshot(self.alloc, service, &readiness_snapshot);
        };
        var placements = try replicationPlacementEvidence(self.alloc, &readiness_snapshot);
        defer if (placements) |*evidence| evidence.deinit();
        const placement_evidence = if (placements) |*evidence| evidence else null;

        const tables = try service.listProjectedTables(self.alloc);
        defer service.freeProjectedTables(self.alloc, tables);
        const statuses = if (@hasDecl(Service, "listProjectedReplicationSourceStatuses"))
            try service.listProjectedReplicationSourceStatuses(self.alloc)
        else
            &[_]metadata_table_manager.ReplicationSourceStatusRecord{};
        defer if (@hasDecl(Service, "freeProjectedReplicationSourceStatuses") and statuses.len > 0) {
            service.freeProjectedReplicationSourceStatuses(self.alloc, statuses);
        };

        var summary: BackfillRoundSummary = .{};
        if (tables.len == 0) return summary;
        // Resume after whatever pair (table, source) this coordinator's
        // cursor last pointed at, rather than always restarting at
        // tables[0]: a source stuck until its own timeout must not starve
        // every pair that would otherwise come after it this round. The
        // round walks the complete table/source sequence exactly once:
        // forward from the resume point through the rest of the starting
        // table, then every later table in full, then -- only once every
        // other table has had its turn -- the starting table's own prefix
        // (see `roundTableIsWrapVisit`/`roundOrdinalRange`). A naive
        // per-table wraparound would instead replay that prefix before ever
        // reaching a second table, so a table with enough slow sources to
        // blow the quantum on its own could starve every table after it
        // forever; this walk always makes it to the end of the table list
        // before coming back around.
        const start_table_index = self.cursor.startTableIndex(tables);
        var visited_tables: usize = 0;
        while (visited_tables <= tables.len) : (visited_tables += 1) {
            const is_wrap = roundTableIsWrapVisit(visited_tables, tables.len);
            const table = tables[(start_table_index + visited_tables) % tables.len];
            try self.runner.checkpointWork();
            const source_count = try countReplicationSourcesJson(self.alloc, table.replication_sources_json);
            if (source_count == 0) continue;
            const range = roundOrdinalRange(self.cursor, table, source_count, is_wrap);
            if (range.begin == range.end) continue;
            if (platform_time.monotonicNs() >= quantum_deadline_ns) {
                self.cursor = .{ .valid = true, .table_id = table.table_id, .source_ordinal = @intCast(range.begin) };
                return summary;
            }
            const table_ready = (table.storage.engine == .object and self.runner.external_destination != null) or
                tableReadyForReplication(&readiness_snapshot, placement_evidence, table.table_id);
            const has_existing_status = tableHasReplicationSourceStatus(statuses, table.table_id);
            if (!table_ready and !has_existing_status) {
                if (!is_wrap) std.log.info("metadata cdc snapshot skip table not ready table={s}", .{table.name});
                continue;
            }
            if (!is_wrap) summary.tables_considered += 1;

            var ordinal = range.begin;
            while (ordinal < range.end) : (ordinal += 1) {
                if (platform_time.monotonicNs() >= quantum_deadline_ns) {
                    self.cursor = .{ .valid = true, .table_id = table.table_id, .source_ordinal = @intCast(ordinal) };
                    return summary;
                }
                try self.runner.checkpointWork();
                summary.sources_considered += 1;
                const existing = findReplicationSourceStatus(statuses, table.table_id, @intCast(ordinal));
                if (comptime @hasDecl(Service, "supportsSnapshotSource")) {
                    if (!try service.supportsSnapshotSource(table, @intCast(ordinal), existing)) continue;
                }
                const control = @import("source_control.zig");
                if (comptime @hasDecl(Service, "releaseNativeReplicationSnapshotPage")) {
                    if (existing) |record| {
                        if (record.snapshot_cleanup_job.len != 0) {
                            service.releaseNativeReplicationSnapshotPage(self.alloc, table, record, try self.runner.snapshotContext()) catch |err| {
                                if (replicationErrorEndsRound(err)) return err;
                                summary.sources_failed += 1;
                                std.log.warn("metadata cdc snapshot cleanup pending table={s} source={d} err={s}", .{ table.name, ordinal, @errorName(err) });
                            };
                            continue;
                        }
                    }
                }
                if (comptime @hasDecl(Service, "replayNativeReplicationSnapshotCapture")) {
                    if (existing) |record| {
                        if (std.mem.eql(u8, record.phase, control.native_bootstrap_snapshot_phase) or
                            std.mem.eql(u8, record.phase, control.native_bootstrap_applying_phase) or
                            std.mem.eql(u8, record.phase, control.native_bootstrap_retry_phase))
                        {
                            const replayed = service.replayNativeReplicationSnapshotCapture(self.alloc, table, record, try self.runner.snapshotContext()) catch |err| {
                                if (replicationErrorEndsRound(err)) return err;
                                summary.sources_failed += 1;
                                std.log.warn("metadata cdc snapshot capture replay pending table={s} source={d} err={s}", .{ table.name, ordinal, @errorName(err) });
                                continue;
                            };
                            if (replayed) continue;
                        }
                    }
                }
                if (comptime @hasDecl(Service, "recoverNativeReplicationSnapshotPage")) {
                    if (existing) |record| {
                        if (std.mem.eql(u8, record.phase, control.native_bootstrap_applying_phase) and record.pending_snapshot_page != null and !control.nativeBootstrapCanReplaceStatus(record)) {
                            service.recoverNativeReplicationSnapshotPage(self.alloc, table, record, try self.runner.snapshotContext()) catch |err| {
                                if (replicationErrorEndsRound(err)) return err;
                                summary.sources_failed += 1;
                                std.log.warn("metadata cdc snapshot page recovery pending table={s} source={d} err={s}", .{ table.name, ordinal, @errorName(err) });
                            };
                            continue;
                        }
                    }
                }
                if (comptime @hasDecl(Service, "installNativeReplicationSnapshotActor")) {
                    if (existing) |record| {
                        if (std.mem.eql(u8, record.phase, control.native_bootstrap_prepared_phase)) {
                            service.installNativeReplicationSnapshotActor(self.alloc, table, record, try self.runner.snapshotContext()) catch |err| {
                                if (replicationErrorEndsRound(err)) return err;
                                summary.sources_failed += 1;
                                std.log.warn("metadata cdc snapshot actor installation pending table={s} source={d} err={s}", .{ table.name, ordinal, @errorName(err) });
                            };
                            continue;
                        }
                    }
                }
                const resume_protected = if (existing) |record|
                    @hasDecl(Service, "publishNativeReplicationBootstrapDurable") and
                        control.nativeBootstrapCanReplaceStatus(record)
                else
                    false;
                if (!resume_protected) switch (try legacyIntake(service, self.alloc, table, @intCast(ordinal))) {
                    .allowed => {},
                    .destination_actor => {
                        summary.sources_skipped_destination_actor += 1;
                        continue;
                    },
                    .unproven => {
                        summary.sources_failed += 1;
                        continue;
                    },
                };

                const exact_config_replaced = if (existing) |record| blk: {
                    if (record.cutover_authority_id == 0) break :blk false;
                    var parsed = try parseReplicationSourceConfig(
                        self.alloc,
                        table.name,
                        table.replication_sources_json,
                        @intCast(ordinal),
                        self.runner.destination_authorizer,
                    );
                    defer parsed.deinit(self.alloc);
                    break :blk exactCutoverConfigWasReplaced(
                        record,
                        exactCutoverIntentOwnsConfig(
                            record,
                            parsed,
                            exactCutoverConfigFingerprint(
                                table.table_id,
                                @intCast(ordinal),
                                parsed,
                            ),
                        ),
                    );
                } else false;
                if (existing) |record| {
                    if (!exact_config_replaced and
                        (std.mem.eql(u8, record.phase, "snapshot_complete") or
                            phaseAllowsStreaming(record.phase)))
                    {
                        summary.sources_skipped_complete += 1;
                        continue;
                    }
                    if (!exact_config_replaced and
                        std.mem.eql(u8, record.phase, "failed") and
                        std.mem.eql(u8, record.failure_class, "terminal"))
                    {
                        summary.sources_skipped_complete += 1;
                        continue;
                    }
                }

                const start_offset = if (exact_config_replaced)
                    0
                else if (existing) |record|
                    snapshotOffsetForStatus(record)
                else
                    0;
                if (start_offset > 0) {
                    summary.sources_resumed += 1;
                } else {
                    summary.sources_started += 1;
                }

                var runner = self.runner;
                runner.protected_native_bootstrap = runner.protected_native_bootstrap or resume_protected;
                const source_summary = runSelectedSnapshot(&runner, service, table, @intCast(ordinal), start_offset, existing) catch |err| {
                    if (std.mem.eql(u8, classifyReplicationError(err), "terminal")) {
                        std.log.warn(
                            "metadata cdc snapshot source terminal error table={s} source={d} err={s}",
                            .{ table.name, ordinal, @errorName(err) },
                        );
                        continue;
                    }
                    if (replicationErrorEndsRound(err)) return err;
                    std.log.warn(
                        "metadata cdc snapshot source retryable error table={s} source={d} err={s}",
                        .{ table.name, ordinal, @errorName(err) },
                    );
                    summary.sources_failed += 1;
                    continue;
                };
                if (source_summary.snapshot_complete) {
                    summary.sources_completed += 1;
                } else {
                    summary.sources_yielded += 1;
                    // This pair already had its turn this round; resume at
                    // the next one so a large snapshot that always has more
                    // batches can't monopolize every round and starve the
                    // sources after it (see `nextCursorAfterYield`). Its own
                    // durable checkpoint means it loses no progress by being
                    // skipped past here.
                    self.cursor = nextCursorAfterYield(tables, start_table_index, visited_tables, is_wrap, table, source_count, ordinal);
                    return summary;
                }
            }
        }

        return summary;
    }
};

/// Storage-owner port for complete external destination transactions. A
/// durable admission receipt can survive retry while catalog commitment is
/// pending. Only commitment authorizes advancing the provider checkpoint.
pub const ExternalStreamDestination = struct {
    ptr: *anyopaque,
    apply: *const fn (*anyopaque, Allocator, Request) anyerror!Outcome,
    /// Positive catalog evidence for the exact prepared cut. Absence does
    /// not authorize retiring a slot or replacing a pending admission.
    bootstrap_committed: ?*const fn (*anyopaque, Allocator, Request) anyerror!bool = null,
    stage_bootstrap: ?*const fn (*anyopaque, Allocator, Request) anyerror!void = null,
    stage_snapshot_page: ?*const fn (*anyopaque, Allocator, Request) anyerror![32]u8 = null,
    retire_bootstrap: ?*const fn (*anyopaque, Allocator, Request) anyerror!void = null,

    pub const Outcome = enum { accepted, committed };
    pub const Request = struct {
        table: metadata_table_manager.TableRecord,
        cutover: metadata_table_manager.ReplicationSourceStatusRecord,
        previous_checkpoint: ?[]const u8,
        checkpoint: []const u8,
        changes: []const foreign_mod.ReplicationChange,
        /// The entire qualified snapshot at the prepared provider cut.
        /// An empty slice commits a cut with zero visible rows.
        snapshot_rows: ?[]const std.json.Value = null,
        /// Ordered page digests supplied only when sealing a completed capture.
        snapshot_chunks: ?[]const [32]u8 = null,
        deadline_ns: ?u64,
    };
};

pub const StreamingReplicationRunner = struct {
    alloc: Allocator,
    io: std.Io = std.Options.debug_io,
    registry: *foreign_mod.Registry,
    write_source: table_writes_api.TableWriteSource,
    external_destination: ?ExternalStreamDestination = null,
    secret_store: ?*secrets.FileStore = null,
    batch_size: usize = 256,
    work_permit: ?WorkPermit = null,
    lifecycle_hook: ?ReplicationLifecycleHook = null,
    destination_authorizer: ?stored_destination_authorization.Authorizer = null,

    fn checkpointWork(self: *StreamingReplicationRunner) !void {
        if (self.work_permit) |permit| try permit.checkpoint(.stream_step);
    }

    fn workDeadlineNs(self: *StreamingReplicationRunner) !?u64 {
        return if (self.work_permit) |permit| try permit.deadlineNs() else null;
    }

    fn reachLifecycle(
        self: *StreamingReplicationRunner,
        phase: ReplicationLifecyclePhase,
        table_id: u64,
        source_ordinal: u32,
        snapshot_offset: u64,
        authority_id: u64,
        checkpoint: []const u8,
    ) !void {
        if (self.lifecycle_hook) |hook| try hook.reach(.{
            .phase = phase,
            .table_id = table_id,
            .source_ordinal = source_ordinal,
            .snapshot_offset = snapshot_offset,
            .authority_id = authority_id,
            .checkpoint = checkpoint,
        });
    }

    pub fn runTableSourceFromCheckpoint(
        self: *StreamingReplicationRunner,
        status_sink: anytype,
        table: metadata_table_manager.TableRecord,
        source_ordinal: u32,
        snapshot_offset: usize,
        cutover_mode: []const u8,
        resume_checkpoint: ?[]const u8,
        existing_status: ?metadata_table_manager.ReplicationSourceStatusRecord,
    ) !StreamSummary {
        var progress_checkpoint = std.ArrayListUnmanaged(u8).empty;
        defer progress_checkpoint.deinit(self.alloc);
        if (resume_checkpoint) |checkpoint| try progress_checkpoint.appendSlice(self.alloc, checkpoint);
        var accepted_checkpoint: std.ArrayListUnmanaged(u8) = .empty;
        defer accepted_checkpoint.deinit(self.alloc);
        if (existing_status) |status| {
            if (status.accepted_stream_checkpoint) |checkpoint|
                try accepted_checkpoint.appendSlice(self.alloc, checkpoint);
        }

        return self.runTableSourceInner(status_sink, table, source_ordinal, snapshot_offset, cutover_mode, resume_checkpoint, existing_status, &progress_checkpoint, &accepted_checkpoint) catch |err| {
            self.checkpointWork() catch return err;
            try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
            var parsed = parseReplicationSourceConfig(self.alloc, table.name, table.replication_sources_json, source_ordinal, self.destination_authorizer) catch return err;
            defer parsed.deinit(self.alloc);
            const prior_failures = if (existing_status) |status|
                if (std.mem.eql(u8, status.phase, "streaming_failed")) status.consecutive_failures else 0
            else
                0;
            const last_success_at_ms = if (existing_status) |status| status.last_success_at_ms else 0;
            const last_change_applied_at_ms = if (existing_status) |status| status.last_change_applied_at_ms else 0;
            const last_source_commit_at_ms = if (existing_status) |status| status.last_source_commit_at_ms else 0;
            const lag_millis = if (existing_status) |status| status.lag_millis else 0;
            const prepared_checkpoint = if (existing_status) |status| status.prepared_checkpoint else "";
            const effective_slot_name = if (existing_status) |status|
                if (status.slot_name.len > 0) status.slot_name else parsed.slot_name
            else
                parsed.slot_name;
            const effective_publication_name = if (existing_status) |status|
                if (status.publication_name.len > 0)
                    status.publication_name
                else
                    parsed.publication_name
            else
                parsed.publication_name;

            callUpsertStatus(self.work_permit, status_sink, .{
                .table_id = table.table_id,
                .source_ordinal = source_ordinal,
                .source_kind = parsed.type_name,
                .external_table = parsed.postgres_table,
                .cutover_mode = cutover_mode,
                .slot_name = effective_slot_name,
                .publication_name = effective_publication_name,
                .phase = "streaming_failed",
                .checkpoint = progress_checkpoint.items,
                .snapshot_offset = @intCast(snapshot_offset),
                .prepared_checkpoint = prepared_checkpoint,
                .stream_checkpoint = progress_checkpoint.items,
                .accepted_stream_checkpoint = if (accepted_checkpoint.items.len > 0) accepted_checkpoint.items else null,
                .last_error = @errorName(err),
                .failure_class = classifyReplicationError(err),
                .lag_records = 0,
                .lag_millis = lag_millis,
                .consecutive_failures = prior_failures + 1,
                .last_source_commit_at_ms = last_source_commit_at_ms,
                .last_success_at_ms = last_success_at_ms,
                .last_change_applied_at_ms = last_change_applied_at_ms,
                .cutover_intent_id = if (existing_status) |status| status.cutover_intent_id else 0,
                .cutover_authority_id = if (existing_status) |status| status.cutover_authority_id else 0,
                .cutover_config_fingerprint = if (existing_status) |status|
                    status.cutover_config_fingerprint
                else
                    empty_cutover_config_fingerprint,
                .cutover_provider_identity = if (existing_status) |status|
                    status.cutover_provider_identity
                else
                    empty_cutover_provider_identity,
                .retired_cutover_authority_id = if (existing_status) |status|
                    status.retired_cutover_authority_id
                else
                    0,
                .retired_slot_name = if (existing_status) |status|
                    status.retired_slot_name
                else
                    "",
                .retired_publication_name = if (existing_status) |status|
                    status.retired_publication_name
                else
                    "",
                .updated_at_ms = ioNowMillis(self.io),
            }) catch {};
            self.reachLifecycle(
                .failure_persisted,
                table.table_id,
                source_ordinal,
                @intCast(snapshot_offset),
                if (existing_status) |status| status.cutover_authority_id else 0,
                progress_checkpoint.items,
            ) catch {};
            return err;
        };
    }

    /// Poll one complete transaction against the scoped actor's durable
    /// frontier. The provider may acknowledge the previous committed cut.
    pub fn stageScopedStream(
        self: *StreamingReplicationRunner,
        service: anytype,
        admission: @import("../api/source_destination_admission.zig").Admission,
        table: metadata_table_manager.TableRecord,
        status: metadata_table_manager.ReplicationSourceStatusRecord,
        state: @import("source_control.zig").State,
        snapshot: ?@import("source_scope_capture.zig").Snapshot,
        context: @import("antfly_local_sources").api_operation.RequestContext,
    ) !void {
        const control = @import("source_control.zig");
        const scope = state.scope orelse return error.SourceBindingConflict;
        const bootstrap_phase = std.mem.eql(u8, status.phase, control.native_bootstrap_prepared_phase);
        const handover_phase = std.mem.eql(u8, status.phase, control.legacy_handover_phase);
        if (state.closing or state.retired or (!bootstrap_phase and !handover_phase and !phaseAllowsStreaming(status.phase))) return;
        if (!std.meta.eql(scope.provider, try nativeSourceProviderBinding(status)))
            return error.ReplicationCutoverAuthorityLost;
        if (state.pending_no_admission_receipt != null and state.artifact_control.?.current == null) {
            var arena = std.heap.ArenaAllocator.init(self.alloc);
            defer arena.deinit();
            const a = arena.allocator();
            var config = try parseReplicationSourceConfig(a, table.name, table.replication_sources_json, scope.source_ordinal, self.destination_authorizer);
            defer config.deinit(a);
            try self.checkpointWork();
            try callCheckCutoverAuthority(service, table.replication_sources_json, status);
            return @import("../api/source_destination_completion.zig").replanRetained(service, admission, a, state, control.digest(table.replication_sources_json), snapshot, context);
        }
        if (state.accepted.sequence == 0 or control.isNativeSnapshotScopedCheckpoint(state.accepted.checkpoint)) {
            const checkpoint = state.native_bootstrap_checkpoint orelse return error.ReplicationCutoverAuthorityLost;
            const baseline = if (handover_phase) control.legacyHandoverCheckpoint(status) orelse return error.ReplicationCutoverAuthorityLost else status.prepared_checkpoint;
            if ((!bootstrap_phase and !handover_phase) or !std.mem.eql(u8, checkpoint, baseline))
                return error.ReplicationCutoverAuthorityLost;
            try self.checkpointWork();
            try callCheckCutoverAuthority(service, table.replication_sources_json, status);
            return @import("../api/source_destination_completion.zig").stage(service, admission, self.alloc, scope, control.digest(table.replication_sources_json), .{
                .batch_id = checkpoint,
                .checkpoint = checkpoint,
                .expected_checkpoint = if (state.accepted.sequence == 0) null else state.accepted.checkpoint,
                .payload_digest = control.digest("antfly:native-postgres-bootstrap:v1"),
                .accepted_at_ns = platform_time.realtimeNs(),
            }, &.{}, snapshot, context);
        }
        const resume_cut = state.accepted.checkpoint;
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var parsed = try parseReplicationSourceConfig(a, table.name, table.replication_sources_json, scope.source_ordinal, self.destination_authorizer);
        defer parsed.deinit(a);
        var dsn = try secrets.resolveReferenceWithGenerationOwned(a, self.secret_store, parsed.dsn);
        defer dsn.deinit(a);
        var provider = try self.registry.create(a, .{ .kind = .postgres, .dsn = try a.dupe(u8, dsn.value) });
        defer provider.deinit(a);
        try self.checkpointWork();
        try callCheckCutoverAuthority(service, table.replication_sources_json, status);
        var polled = try provider.pollChanges(a, .{
            .table = try a.dupe(u8, parsed.postgres_table),
            .slot_name = try a.dupe(u8, status.slot_name),
            .publication_name = try a.dupe(u8, status.publication_name),
            .filter_query_json = if (parsed.publication_filter_json) |value| try a.dupe(u8, value) else null,
            .checkpoint = try a.dupe(u8, resume_cut),
            // PostgreSQL's message-count hint stops at the first complete
            // transaction. This actor can reserve only that transaction.
            .limit = 1,
            .execution_deadline_ns = context.deadline_ns,
            .expected_provider_identity = status.cutover_provider_identity,
        });
        defer polled.deinit(a);
        try self.checkpointWork();
        try callCheckCutoverAuthority(service, table.replication_sources_json, status);
        var transactions: foreign_mod.ReplicationTransactions = .{ .changes = polled.changes };
        const transaction = (try transactions.next()) orelse &.{};
        const checkpoint = if (transaction.len != 0) transaction[transaction.len - 1].checkpoint else polled.checkpoint;
        if (checkpoint.len == 0 or std.mem.eql(u8, checkpoint, resume_cut)) return;

        var plan = source_effects.Plan.init(a, .{});
        defer plan.deinit();
        for (transaction) |change| _ = try compileReplicationChange(a, &plan, table.name, change, parsed);
        const effects = try plan.finish();
        const requests = try a.alloc(transaction_contract.TableCommitRequest, effects.len);
        for (effects, requests) |effect, *request| request.* = .{
            .table_name = effect.table_name,
            .transforms = effect.transforms,
            .deletes = effect.deletes,
        };
        const payload = try std.json.Stringify.valueAlloc(a, effects, .{});
        try @import("../api/source_destination_completion.zig").stage(service, admission, a, scope, control.digest(table.replication_sources_json), .{
            .batch_id = checkpoint,
            .checkpoint = checkpoint,
            .expected_checkpoint = resume_cut,
            .payload_digest = control.digest(payload),
            .accepted_at_ns = platform_time.realtimeNs(),
        }, requests, snapshot, context);
    }

    fn applyExternal(self: *StreamingReplicationRunner, owner: ExternalStreamDestination, table: metadata_table_manager.TableRecord, source_ordinal: u32, status: ?metadata_table_manager.ReplicationSourceStatusRecord, previous: []const u8, checkpoint: []const u8, changes: []const foreign_mod.ReplicationChange, accepted_checkpoint: *std.ArrayListUnmanaged(u8)) !void {
        const cutover = status orelse return error.UnsupportedReplicationRoute;
        if (cutover.cutover_authority_id == 0 or cutover.table_id != table.table_id or cutover.source_ordinal != source_ordinal) return error.UnsupportedReplicationRoute;
        const outcome = try owner.apply(owner.ptr, self.alloc, .{
            .table = table,
            .cutover = cutover,
            .previous_checkpoint = if (previous.len != 0) previous else null,
            .checkpoint = checkpoint,
            .changes = changes,
            .deadline_ns = try self.workDeadlineNs(),
        });
        try replaceProgressSlice(self.alloc, accepted_checkpoint, checkpoint);
        if (outcome != .committed) return error.SourceOutcomeUnresolved;
    }

    fn runTableSourceInner(
        self: *StreamingReplicationRunner,
        status_sink: anytype,
        table: metadata_table_manager.TableRecord,
        source_ordinal: u32,
        snapshot_offset: usize,
        cutover_mode: []const u8,
        resume_checkpoint: ?[]const u8,
        existing_status: ?metadata_table_manager.ReplicationSourceStatusRecord,
        progress_checkpoint: *std.ArrayListUnmanaged(u8),
        accepted_checkpoint: *std.ArrayListUnmanaged(u8),
    ) !StreamSummary {
        try self.checkpointWork();
        try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
        var parsed = try parseReplicationSourceConfig(self.alloc, table.name, table.replication_sources_json, source_ordinal, self.destination_authorizer);
        defer parsed.deinit(self.alloc);
        var binding = try @import("antfly_local_sources").serverless_external_source_schema_binding.externalBindingFromSchemaJsonAlloc(self.alloc, table.schema_json);
        defer if (binding) |*external| external.deinit(self.alloc);
        const destination = if (binding) |external| blk: {
            if (external.binding.format != .iceberg or external.binding.write_policy != .iceberg_writer) return error.UnsupportedReplicationRoute;
            try external.binding.validateSupported();
            if (external.binding.row_identity == null) return error.UnsupportedReplicationRoute;
            try parsed.validateLakeDestination();
            break :blk self.external_destination orelse return error.UnsupportedReplicationRoute;
        } else null;

        var resolved_dsn = try secrets.resolveReferenceWithGenerationOwned(self.alloc, self.secret_store, parsed.dsn);
        defer resolved_dsn.deinit(self.alloc);
        std.log.info(
            "metadata cdc stream dsn resolved table={s} source={d} secret_generation={d} secret_source={s}",
            .{ table.name, source_ordinal, resolved_dsn.cacheGeneration(), @tagName(resolved_dsn.source) },
        );

        const config = foreign_mod.Config{
            .kind = .postgres,
            .dsn = try self.alloc.dupe(u8, resolved_dsn.value),
        };
        var source = try self.registry.create(self.alloc, config);
        defer source.deinit(self.alloc);
        const effective_slot_name = if (existing_status) |status|
            if (status.slot_name.len > 0) status.slot_name else parsed.slot_name
        else
            parsed.slot_name;
        const effective_publication_name = if (existing_status) |status|
            if (status.publication_name.len > 0)
                status.publication_name
            else
                parsed.publication_name
        else
            parsed.publication_name;

        var params = foreign_mod.ReplicationPollParams{
            .table = try self.alloc.dupe(u8, parsed.postgres_table),
            .slot_name = try self.alloc.dupe(u8, effective_slot_name),
            .publication_name = try self.alloc.dupe(
                u8,
                effective_publication_name,
            ),
            .filter_query_json = if (parsed.publication_filter_json) |value| try self.alloc.dupe(u8, value) else null,
            .checkpoint = if (resume_checkpoint) |value| try self.alloc.dupe(u8, value) else null,
            .limit = self.batch_size,
            .execution_deadline_ns = try self.workDeadlineNs(),
        };
        defer params.deinit(self.alloc);

        const prior_last_change_applied_at_ms = if (existing_status) |status| status.last_change_applied_at_ms else 0;
        const prior_last_source_commit_at_ms = if (existing_status) |status| status.last_source_commit_at_ms else 0;
        const prior_lag_millis = if (existing_status) |status| status.lag_millis else 0;
        const prepared_checkpoint = if (existing_status) |status|
            if (status.prepared_checkpoint.len > 0) status.prepared_checkpoint else if (resume_checkpoint) |value| value else ""
        else if (resume_checkpoint) |value|
            value
        else
            "";

        std.log.info(
            "metadata cdc stream poll begin table={s} source={d} snapshot_offset={d} resume_checkpoint_len={d}",
            .{ table.name, source_ordinal, snapshot_offset, if (resume_checkpoint) |value| value.len else 0 },
        );
        try self.checkpointWork();
        try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
        if (existing_status) |status| {
            try callCheckCutoverAuthority(
                status_sink,
                table.replication_sources_json,
                status,
            );
        }
        var result = try source.pollChanges(self.alloc, params);
        defer result.deinit(self.alloc);
        try self.checkpointWork();
        try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
        if (existing_status) |status| {
            try callCheckCutoverAuthority(
                status_sink,
                table.replication_sources_json,
                status,
            );
        }
        try self.reachLifecycle(
            .stream_polled,
            table.table_id,
            source_ordinal,
            @intCast(snapshot_offset),
            if (existing_status) |status| status.cutover_authority_id else 0,
            result.checkpoint,
        );
        std.log.info(
            "metadata cdc stream poll end table={s} source={d} changes={d} lag={d}",
            .{ table.name, source_ordinal, result.changes.len, result.lag_records },
        );

        var summary: StreamSummary = .{};

        if (result.changes.len == 0) {
            try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
            if (result.checkpoint.len > 0 and !std.mem.eql(u8, result.checkpoint, progress_checkpoint.items)) {
                if (destination) |owner| try self.applyExternal(owner, table, source_ordinal, existing_status, progress_checkpoint.items, result.checkpoint, &.{}, accepted_checkpoint);
                progress_checkpoint.clearRetainingCapacity();
                try progress_checkpoint.appendSlice(self.alloc, result.checkpoint);
            }
            try callUpsertStatus(self.work_permit, status_sink, .{
                .table_id = table.table_id,
                .source_ordinal = source_ordinal,
                .source_kind = parsed.type_name,
                .external_table = parsed.postgres_table,
                .cutover_mode = cutover_mode,
                .slot_name = effective_slot_name,
                .publication_name = effective_publication_name,
                .phase = "streaming",
                .checkpoint = progress_checkpoint.items,
                .snapshot_offset = @intCast(snapshot_offset),
                .prepared_checkpoint = prepared_checkpoint,
                .stream_checkpoint = progress_checkpoint.items,
                .accepted_stream_checkpoint = if (accepted_checkpoint.items.len > 0) accepted_checkpoint.items else null,
                .last_error = "",
                .failure_class = "",
                .lag_records = result.lag_records,
                .lag_millis = if (result.lag_millis > 0) result.lag_millis else prior_lag_millis,
                .consecutive_failures = 0,
                .last_source_commit_at_ms = prior_last_source_commit_at_ms,
                .last_success_at_ms = ioNowMillis(self.io),
                .last_change_applied_at_ms = prior_last_change_applied_at_ms,
                .cutover_intent_id = if (existing_status) |status| status.cutover_intent_id else 0,
                .cutover_authority_id = if (existing_status) |status| status.cutover_authority_id else 0,
                .cutover_config_fingerprint = if (existing_status) |status|
                    status.cutover_config_fingerprint
                else
                    empty_cutover_config_fingerprint,
                .cutover_provider_identity = if (existing_status) |status|
                    status.cutover_provider_identity
                else
                    empty_cutover_provider_identity,
                .retired_cutover_authority_id = if (existing_status) |status|
                    status.retired_cutover_authority_id
                else
                    0,
                .retired_slot_name = if (existing_status) |status|
                    status.retired_slot_name
                else
                    "",
                .retired_publication_name = if (existing_status) |status|
                    status.retired_publication_name
                else
                    "",
                .updated_at_ms = ioNowMillis(self.io),
            });
            try self.reachLifecycle(
                .stream_checkpoint_persisted,
                table.table_id,
                source_ordinal,
                @intCast(snapshot_offset),
                if (existing_status) |status| status.cutover_authority_id else 0,
                progress_checkpoint.items,
            );
            return summary;
        }

        var transactions: foreign_mod.ReplicationTransactions = .{ .changes = result.changes };
        while (try transactions.next()) |transaction| {
            const change = transaction[transaction.len - 1];
            try self.checkpointWork();
            try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
            if (existing_status) |status| {
                try callCheckCutoverAuthority(
                    status_sink,
                    table.replication_sources_json,
                    status,
                );
            }
            // Advance the provider frontier after complete durable effects;
            // index visibility is an independent publication obligation.
            const apply_summary = if (destination) |owner| blk: {
                try self.applyExternal(owner, table, source_ordinal, existing_status, progress_checkpoint.items, change.checkpoint, transaction, accepted_checkpoint);
                var applied: ReplicationApplySummary = .{};
                for (transaction) |member| switch (member.op) {
                    .insert, .update => applied.writes_applied += 1,
                    .delete => applied.deletes_applied += 1,
                };
                break :blk applied;
            } else try applyReplicationTransaction(self.alloc, self.write_source, table.name, transaction, parsed, cdc_apply_sync_level, null);
            for (transaction) |member| {
                try self.reachLifecycle(
                    .stream_change_applied,
                    table.table_id,
                    source_ordinal,
                    @intCast(snapshot_offset),
                    if (existing_status) |status| status.cutover_authority_id else 0,
                    member.checkpoint,
                );
            }
            try self.checkpointWork();
            try requireLegacyOwnership(status_sink, self.alloc, table, source_ordinal);
            if (existing_status) |status| {
                try callCheckCutoverAuthority(
                    status_sink,
                    table.replication_sources_json,
                    status,
                );
            }
            progress_checkpoint.clearRetainingCapacity();
            try progress_checkpoint.appendSlice(self.alloc, change.checkpoint);
            const applied_at_ms = ioNowMillis(self.io);
            const applied_lag_ms: u64 = if (change.commit_timestamp_ms > 0)
                @intCast(@max(@as(i64, 0), @as(i64, @intCast(applied_at_ms)) - @as(i64, @intCast(change.commit_timestamp_ms))))
            else if (result.lag_millis > 0) result.lag_millis else 0;

            // Only the complete source transaction grants a resume frontier.
            // A rejected atomic group leaves the previous durable checkpoint.
            // Receipt-based lost-response recovery is a separate admission fence.
            summary.changes_applied += transaction.len;
            summary.last_checkpoint_len = change.checkpoint.len;
            summary.writes_applied += apply_summary.writes_applied;
            summary.deletes_applied += apply_summary.deletes_applied;

            try callUpsertStatus(self.work_permit, status_sink, .{
                .table_id = table.table_id,
                .source_ordinal = source_ordinal,
                .source_kind = parsed.type_name,
                .external_table = parsed.postgres_table,
                .cutover_mode = cutover_mode,
                .slot_name = effective_slot_name,
                .publication_name = effective_publication_name,
                .phase = "streaming",
                .checkpoint = progress_checkpoint.items,
                .snapshot_offset = @intCast(snapshot_offset),
                .prepared_checkpoint = prepared_checkpoint,
                .stream_checkpoint = progress_checkpoint.items,
                .accepted_stream_checkpoint = if (accepted_checkpoint.items.len > 0) accepted_checkpoint.items else null,
                .last_error = "",
                .failure_class = "",
                .lag_records = if (change.lag_records > 0) change.lag_records else result.lag_records,
                .lag_millis = applied_lag_ms,
                .consecutive_failures = 0,
                .last_source_commit_at_ms = change.commit_timestamp_ms,
                .last_success_at_ms = ioNowMillis(self.io),
                .last_change_applied_at_ms = applied_at_ms,
                .cutover_intent_id = if (existing_status) |status| status.cutover_intent_id else 0,
                .cutover_authority_id = if (existing_status) |status| status.cutover_authority_id else 0,
                .cutover_config_fingerprint = if (existing_status) |status|
                    status.cutover_config_fingerprint
                else
                    empty_cutover_config_fingerprint,
                .cutover_provider_identity = if (existing_status) |status|
                    status.cutover_provider_identity
                else
                    empty_cutover_provider_identity,
                .retired_cutover_authority_id = if (existing_status) |status|
                    status.retired_cutover_authority_id
                else
                    0,
                .retired_slot_name = if (existing_status) |status|
                    status.retired_slot_name
                else
                    "",
                .retired_publication_name = if (existing_status) |status|
                    status.retired_publication_name
                else
                    "",
                .updated_at_ms = ioNowMillis(self.io),
            });
            try self.reachLifecycle(
                .stream_checkpoint_persisted,
                table.table_id,
                source_ordinal,
                @intCast(snapshot_offset),
                if (existing_status) |status| status.cutover_authority_id else 0,
                progress_checkpoint.items,
            );
            try self.checkpointWork();
        }

        return summary;
    }
};

pub const StreamingReplicationCoordinator = struct {
    alloc: Allocator,
    runner: StreamingReplicationRunner,
    runtime_quantum_ns: u64 = default_runtime_quantum_ns,
    cursor: SourceRoundCursor = .{},

    pub fn runRound(self: *StreamingReplicationCoordinator, service: anytype) !StreamingRoundSummary {
        const Service = switch (@typeInfo(@TypeOf(service))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(service),
        };

        try self.runner.checkpointWork();
        const quantum_deadline_ns =
            platform_time.monotonicNs() +| self.runtime_quantum_ns;
        var readiness_snapshot = if (comptime @hasDecl(Service, "captureReplicationSnapshot"))
            try service.captureReplicationSnapshot()
        else
            try metadata_api.captureSnapshot(self.alloc, service);
        defer if (comptime @hasDecl(Service, "captureReplicationSnapshot")) {
            service.freeReplicationSnapshot(&readiness_snapshot);
        } else {
            metadata_api.freeSnapshot(self.alloc, service, &readiness_snapshot);
        };
        var placements = try replicationPlacementEvidence(self.alloc, &readiness_snapshot);
        defer if (placements) |*evidence| evidence.deinit();
        const placement_evidence = if (placements) |*evidence| evidence else null;

        const tables = try service.listProjectedTables(self.alloc);
        defer service.freeProjectedTables(self.alloc, tables);
        const statuses = if (@hasDecl(Service, "listProjectedReplicationSourceStatuses"))
            try service.listProjectedReplicationSourceStatuses(self.alloc)
        else
            &[_]metadata_table_manager.ReplicationSourceStatusRecord{};
        defer if (@hasDecl(Service, "freeProjectedReplicationSourceStatuses") and statuses.len > 0) {
            service.freeProjectedReplicationSourceStatuses(self.alloc, statuses);
        };

        var producer_arena = std.heap.ArenaAllocator.init(self.alloc);
        defer producer_arena.deinit();
        var producer_counts: ?@import("source_control.zig").ProducerCounts = null;
        var summary: StreamingRoundSummary = .{};
        if (tables.len == 0) return summary;
        // See SnapshotBackfillCoordinator.runRound: resume after the last
        // pair this coordinator reached, walking the complete table/source
        // sequence exactly once -- forward through every later table before
        // coming back around for the starting table's own prefix -- so one
        // source stuck until its own timeout can't starve tables later in
        // the list every round.
        const start_table_index = self.cursor.startTableIndex(tables);
        var visited_tables: usize = 0;
        while (visited_tables <= tables.len) : (visited_tables += 1) {
            const is_wrap = roundTableIsWrapVisit(visited_tables, tables.len);
            const table = tables[(start_table_index + visited_tables) % tables.len];
            try self.runner.checkpointWork();
            const source_count = try countReplicationSourcesJson(self.alloc, table.replication_sources_json);
            if (source_count == 0) continue;
            const range = roundOrdinalRange(self.cursor, table, source_count, is_wrap);
            if (range.begin == range.end) continue;
            if (platform_time.monotonicNs() >= quantum_deadline_ns) {
                self.cursor = .{ .valid = true, .table_id = table.table_id, .source_ordinal = @intCast(range.begin) };
                return summary;
            }
            const table_ready = (table.storage.engine == .object and self.runner.external_destination != null) or
                tableReadyForReplication(&readiness_snapshot, placement_evidence, table.table_id);
            const status_allows_streaming = tableHasStreamingEligibleStatus(statuses, table.table_id);
            if (!table_ready and !status_allows_streaming) {
                if (!is_wrap) std.log.info("metadata cdc stream skip table not ready table={s}", .{table.name});
                continue;
            }
            if (!is_wrap) summary.tables_considered += 1;

            var ordinal = range.begin;
            while (ordinal < range.end) : (ordinal += 1) {
                if (platform_time.monotonicNs() >= quantum_deadline_ns) {
                    self.cursor = .{ .valid = true, .table_id = table.table_id, .source_ordinal = @intCast(ordinal) };
                    return summary;
                }
                try self.runner.checkpointWork();
                summary.sources_considered += 1;
                if (comptime @hasDecl(Service, "supportsStreamingSource")) {
                    const status = findReplicationSourceStatus(statuses, table.table_id, @intCast(ordinal));
                    if (!service.supportsStreamingSource(table, status)) continue;
                }
                switch (try legacyIntake(service, self.alloc, table, @intCast(ordinal))) {
                    .allowed => {},
                    .destination_actor => {
                        summary.sources_skipped_destination_actor += 1;
                        if (comptime @hasDecl(Service, "recoverNativeReplicationSource")) {
                            const permit_deadline = (try self.runner.workDeadlineNs()) orelse quantum_deadline_ns;
                            service.recoverNativeReplicationSource(self.alloc, &self.runner, table, @intCast(ordinal), @min(permit_deadline, quantum_deadline_ns)) catch |err| {
                                if (replicationErrorEndsRound(err)) return err;
                                summary.sources_failed += 1;
                                std.log.warn("metadata native source recovery deferred table={s} source={d} err={s}", .{ table.name, ordinal, @errorName(err) });
                            };
                        }
                        continue;
                    },
                    .unproven => {
                        summary.sources_failed += 1;
                        continue;
                    },
                }

                const existing = findReplicationSourceStatus(statuses, table.table_id, @intCast(ordinal)) orelse {
                    std.log.info(
                        "metadata cdc stream skip pending snapshot table={s} source={d} reason=no_status",
                        .{ table.name, ordinal },
                    );
                    summary.sources_skipped_pending_snapshot += 1;
                    continue;
                };
                if (!phaseAllowsStreaming(existing.phase)) {
                    std.log.info(
                        "metadata cdc stream skip pending snapshot table={s} source={d} phase={s}",
                        .{ table.name, ordinal, existing.phase },
                    );
                    summary.sources_skipped_pending_snapshot += 1;
                    continue;
                }

                if (comptime @hasDecl(Service, "beginLegacyReplicationHandover")) {
                    const deadline = (try self.runner.workDeadlineNs()) orelse quantum_deadline_ns;
                    if (service.beginLegacyReplicationHandover(self.alloc, tables, producer_arena.allocator(), &producer_counts, table, existing, workContext(self.runner.work_permit, @min(deadline, quantum_deadline_ns))) catch |err| switch (err) {
                        error.TableTopologyProtocolUpgradeRequired => false,
                        else => blk: {
                            if (replicationErrorEndsRound(err)) return err;
                            const ownership = try legacyIntake(service, self.alloc, table, @intCast(ordinal));
                            if (ownership == .unproven) summary.sources_failed += 1;
                            std.log.warn("metadata native source handover deferred table={s} source={d} err={s}", .{ table.name, ordinal, @errorName(err) });
                            break :blk ownership != .allowed;
                        },
                    }) continue;
                }

                const snapshot_offset = snapshotOffsetForStatus(existing);
                const resume_checkpoint = checkpointForStreaming(existing);
                std.log.info(
                    "metadata cdc stream consider table={s} source={d} phase={s} snapshot_offset={d} checkpoint_len={d}",
                    .{ table.name, ordinal, existing.phase, snapshot_offset, if (resume_checkpoint) |value| value.len else 0 },
                );
                if (resume_checkpoint) |_| summary.sources_resumed += 1 else summary.sources_started += 1;

                const stream_summary = self.runner.runTableSourceFromCheckpoint(
                    service,
                    table,
                    @intCast(ordinal),
                    snapshot_offset,
                    existing.cutover_mode,
                    resume_checkpoint,
                    existing,
                ) catch |err| {
                    if (std.mem.eql(u8, classifyReplicationError(err), "terminal")) {
                        std.log.warn(
                            "metadata cdc stream source terminal error table={s} source={d} err={s}",
                            .{ table.name, ordinal, @errorName(err) },
                        );
                    }
                    if (replicationErrorEndsRound(err)) return err;
                    std.log.warn(
                        "metadata cdc stream source error table={s} source={d} err={s}",
                        .{ table.name, ordinal, @errorName(err) },
                    );
                    summary.sources_failed += 1;
                    continue;
                };
                summary.sources_polled += 1;
                summary.changes_applied += stream_summary.changes_applied;
            }
        }

        return summary;
    }
};

/// Runs one snapshot round, resuming from `cursor` and writing the round's
/// new resume point back to it before returning (on both the success and
/// the expected-error path through `runRound`; see `SourceRoundCursor`).
/// Every CDC owner (standalone's scheduler, cluster metadata's leader) must
/// hold one `SourceRoundCursor` per coordinator kind on its own long-lived
/// state and pass the *same* pointer to this function every round. Passing
/// a fresh, default cursor each round instead -- the bug this type and
/// function exist to prevent -- restarts every round at the top of the
/// table/source list, so a source stuck past its round's quantum starves
/// every source after it in the list, indefinitely.
pub fn runSnapshotRound(
    alloc: Allocator,
    service: anytype,
    runner: SnapshotBackfillRunner,
    runtime_quantum_ns: u64,
    cursor: *SourceRoundCursor,
) !BackfillRoundSummary {
    var snapshot = SnapshotBackfillCoordinator{
        .alloc = alloc,
        .runner = runner,
        .runtime_quantum_ns = runtime_quantum_ns,
        .cursor = cursor.*,
    };
    defer cursor.* = snapshot.cursor;
    return try snapshot.runRound(service);
}

/// The streaming counterpart of `runSnapshotRound`; see its doc comment.
pub fn runStreamingRound(
    alloc: Allocator,
    service: anytype,
    runner: StreamingReplicationRunner,
    runtime_quantum_ns: u64,
    cursor: *SourceRoundCursor,
) !StreamingRoundSummary {
    var streaming = StreamingReplicationCoordinator{
        .alloc = alloc,
        .runner = runner,
        .runtime_quantum_ns = runtime_quantum_ns,
        .cursor = cursor.*,
    };
    defer cursor.* = streaming.cursor;
    return try streaming.runRound(service);
}

const ParsedReplicationSourceConfig = struct {
    type_name: []u8,
    dsn: []u8,
    postgres_table: []u8,
    key_template: []u8,
    slot_name: []u8,
    publication_name: []u8,
    require_exact_cutover: bool = false,
    exact_cutover_configured: bool = false,
    on_update_json: ?[]u8 = null,
    on_delete_json: ?[]u8 = null,
    publication_filter_json: ?[]u8 = null,
    routes: []ParsedReplicationRouteConfig = &.{},
    has_update_transforms: bool = false,
    has_delete_transforms: bool = false,
    delete_document_on_delete: bool = false,
    has_routes: bool = false,

    fn validateLakeDestination(self: ParsedReplicationSourceConfig) !void {
        if (self.routes.len != 0 or self.on_update_json != null or self.on_delete_json != null)
            return error.UnsupportedReplicationRoute;
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.type_name);
        alloc.free(self.dsn);
        alloc.free(self.postgres_table);
        alloc.free(self.key_template);
        alloc.free(self.slot_name);
        alloc.free(self.publication_name);
        if (self.on_update_json) |value| alloc.free(value);
        if (self.on_delete_json) |value| alloc.free(value);
        if (self.publication_filter_json) |value| alloc.free(value);
        for (self.routes) |*route| route.deinit(alloc);
        if (self.routes.len > 0) alloc.free(self.routes);
        self.* = undefined;
    }
};

const ParsedReplicationRouteConfig = struct {
    target_table: []u8,
    where_json: ?[]u8 = null,
    key_template: ?[]u8 = null,
    on_update_json: ?[]u8 = null,
    on_delete_json: ?[]u8 = null,
    delete_document_on_delete: bool = false,

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        alloc.free(self.target_table);
        if (self.where_json) |value| alloc.free(value);
        if (self.key_template) |value| alloc.free(value);
        if (self.on_update_json) |value| alloc.free(value);
        if (self.on_delete_json) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub fn requireLakeDestinationAuthority(a: Allocator, store: anytype, group: u64, request: ExternalStreamDestination.Request) !void {
    const control = @import("source_control.zig");
    const table = (try store.getTable(a, group, request.table.table_id)) orelse return error.CatalogGenerationChanged;
    defer metadata_table_manager.freeTable(a, table);
    if (table.object_storage_generation != request.table.object_storage_generation or
        !std.mem.eql(u8, table.schema_json, request.table.schema_json) or
        !std.mem.eql(u8, table.replication_sources_json, request.table.replication_sources_json)) return error.CatalogGenerationChanged;
    const current = (try store.getReplicationSourceStatus(a, group, table.table_id, request.cutover.source_ordinal)) orelse return error.ReplicationCutoverAuthorityLost;
    defer metadata_table_manager.freeReplicationSourceStatus(a, current);
    if (!control.cutoverAuthorityMatches(current, request.cutover) or
        (request.cutover.retired_cutover_authority_id != 0 and !control.cutoverRetirementMatches(current, request.cutover)))
        return error.ReplicationCutoverAuthorityLost;
    const definition = try control.definitionDigest(a, table.replication_sources_json, request.cutover.source_ordinal);
    if (!try store.legacyReplicationSourceIntakeAllowed(a, group, table.table_id, request.cutover.source_ordinal, definition))
        return error.SourcePendingWork;
}

/// Writable Iceberg owns one PostgreSQL cut and checkpoint per table.
pub fn validateLakeSourceDefinition(a: Allocator, table_name: []const u8, encoded: []const u8, count: usize, authorizer: stored_destination_authorization.Authorizer) !void {
    if (count > 1) return error.UnsupportedReplicationRoute;
    if (count == 0) return;
    var parsed = try parseReplicationSourceConfig(a, table_name, encoded, 0, authorizer);
    defer parsed.deinit(a);
    try parsed.validateLakeDestination();
}

fn parseReplicationSourceConfig(
    alloc: Allocator,
    table_name: []const u8,
    replication_sources_json: []const u8,
    source_ordinal: u32,
    destination_authorizer: ?stored_destination_authorization.Authorizer,
) !ParsedReplicationSourceConfig {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, replication_sources_json, .{});
    defer parsed.deinit();

    if (parsed.value != .array) return error.InvalidReplicationSourceConfig;
    if (source_ordinal >= parsed.value.array.items.len) return error.UnknownReplicationSource;

    const source = parsed.value.array.items[source_ordinal];
    if (source != .object) return error.InvalidReplicationSourceConfig;
    try stored_destination_authorization.authorizeReplicationSourceValue(
        alloc,
        source,
        table_name,
        destination_authorizer,
    );

    const type_name = try parseRequiredStringFieldAlloc(alloc, source, "type");
    errdefer alloc.free(type_name);
    if (!std.mem.eql(u8, type_name, "postgres")) return error.UnsupportedReplicationSource;

    const dsn = try parseRequiredStringFieldAlloc(alloc, source, "dsn");
    errdefer alloc.free(dsn);
    const postgres_table = try parseRequiredStringFieldAlloc(alloc, source, "postgres_table");
    errdefer alloc.free(postgres_table);

    const key_template = if (source.object.get("key_template")) |value| blk: {
        if (value == .null) break :blk try alloc.dupe(u8, "");
        break :blk try parseStringValueAlloc(alloc, value);
    } else try alloc.dupe(u8, "");
    errdefer alloc.free(key_template);
    const slot_name = if (source.object.get("slot_name")) |value| blk: {
        if (value == .null) break :blk try deriveSlotNameAlloc(alloc, table_name, postgres_table);
        break :blk try parseStringValueAlloc(alloc, value);
    } else try deriveSlotNameAlloc(alloc, table_name, postgres_table);
    errdefer alloc.free(slot_name);
    const publication_name = if (source.object.get("publication_name")) |value| blk: {
        if (value == .null) break :blk try derivePublicationNameAlloc(alloc, table_name, postgres_table);
        break :blk try parseStringValueAlloc(alloc, value);
    } else try derivePublicationNameAlloc(alloc, table_name, postgres_table);
    errdefer alloc.free(publication_name);
    const exact_cutover = source.object.get("require_exact_cutover");
    const require_exact_cutover = if (exact_cutover) |value| blk: {
        switch (value) {
            .null => break :blk false,
            .bool => |enabled| break :blk enabled,
            else => return error.InvalidReplicationSourceConfig,
        }
    } else false;
    const routes: []ParsedReplicationRouteConfig = if (source.object.get("routes")) |value| blk: {
        if (value == .null) break :blk &.{};
        break :blk try parseReplicationRoutesAlloc(alloc, value);
    } else &.{};

    var out: ParsedReplicationSourceConfig = .{
        .type_name = type_name,
        .dsn = dsn,
        .postgres_table = postgres_table,
        .key_template = key_template,
        .slot_name = slot_name,
        .publication_name = publication_name,
        .require_exact_cutover = require_exact_cutover,
        .exact_cutover_configured = if (exact_cutover) |value| value != .null else false,
        .on_update_json = if (source.object.get("on_update")) |value|
            if (value == .null) null else try std.json.Stringify.valueAlloc(alloc, value, .{})
        else
            null,
        .on_delete_json = if (source.object.get("on_delete")) |value|
            if (value == .null) null else try std.json.Stringify.valueAlloc(alloc, value, .{})
        else
            null,
        .publication_filter_json = if (source.object.get("publication_filter")) |value|
            if (value == .null) null else try std.json.Stringify.valueAlloc(alloc, value, .{})
        else
            null,
        .routes = routes,
        .has_update_transforms = hasNonEmptyArrayField(source, "on_update"),
        .has_delete_transforms = hasNonEmptyArrayField(source, "on_delete"),
        .delete_document_on_delete = deletesDocumentByDefault(source, "on_delete", "on_update"),
        .has_routes = routes.len > 0,
    };
    errdefer out.deinit(alloc);
    return out;
}

fn parseReplicationRoutesAlloc(alloc: Allocator, value: std.json.Value) ![]ParsedReplicationRouteConfig {
    if (value != .array) return error.InvalidReplicationSourceConfig;
    if (value.array.items.len == 0) return &.{};

    const routes = try alloc.alloc(ParsedReplicationRouteConfig, value.array.items.len);
    var initialized: usize = 0;
    errdefer {
        for (routes[0..initialized]) |*route| route.deinit(alloc);
        alloc.free(routes);
    }

    for (value.array.items, 0..) |item, i| {
        if (item != .object) return error.InvalidReplicationSourceConfig;
        routes[i] = .{
            .target_table = try alloc.dupe(u8, try stored_destination_authorization.routeStorageTable(item)),
            .where_json = if (item.object.get("where")) |where_value|
                if (where_value == .null) null else try std.json.Stringify.valueAlloc(alloc, where_value, .{})
            else
                null,
            .key_template = if (item.object.get("key_template")) |key_value|
                if (key_value == .null) null else try parseStringValueAlloc(alloc, key_value)
            else
                null,
            .on_update_json = if (item.object.get("on_update")) |update_value|
                if (update_value == .null) null else try std.json.Stringify.valueAlloc(alloc, update_value, .{})
            else
                null,
            .on_delete_json = if (item.object.get("on_delete")) |delete_value|
                if (delete_value == .null) null else try std.json.Stringify.valueAlloc(alloc, delete_value, .{})
            else
                null,
            .delete_document_on_delete = deletesDocumentByDefault(item, "on_delete", "on_update"),
        };
        initialized += 1;
    }

    return routes;
}

fn hasNonEmptyArrayField(value: std.json.Value, field: []const u8) bool {
    const child = value.object.get(field) orelse return false;
    return child == .array and child.array.items.len > 0;
}

fn arrayContainsDeleteDocumentOp(value: std.json.Value, field: []const u8) bool {
    const child = value.object.get(field) orelse return false;
    if (child != .array) return false;
    for (child.array.items) |item| {
        if (item != .object) continue;
        const op_value = item.object.get("op") orelse continue;
        if (op_value != .string) continue;
        if (std.mem.eql(u8, op_value.string, "$delete_document")) return true;
    }
    return false;
}

/// CDC mirrors a source table, and a deleted source row should default to a
/// deleted document rather than the field-stripped stub
/// `autoUnsetTransformOpsAlloc` leaves behind. So an unconfigured `on_delete`
/// (the field absent, or explicitly `null`) deletes the document by default
/// -- but only when the source is a full mirror, i.e. `on_update` is also
/// unconfigured. A source (or route) that configures `on_update` is, by
/// construction, contributing only some of the document's fields -- several
/// sources commonly feed one table this way -- and a delete from that
/// source must stay scoped to the fields it owns
/// (`deriveUnsetTransformOpsFromUpdateAlloc`), never delete the whole
/// document out from under the other contributors. Once the caller
/// configures `on_delete` to anything -- including `$delete_document`
/// itself, or an explicit `[]` meaning "leave the document untouched" --
/// that configuration is authoritative and neither default applies.
fn deletesDocumentByDefault(value: std.json.Value, delete_field: []const u8, update_field: []const u8) bool {
    const delete_child = value.object.get(delete_field) orelse return !fieldConfigured(value, update_field);
    if (delete_child == .null) return !fieldConfigured(value, update_field);
    return arrayContainsDeleteDocumentOp(value, delete_field);
}

fn fieldConfigured(value: std.json.Value, field: []const u8) bool {
    const child = value.object.get(field) orelse return false;
    return child != .null;
}

fn parseRequiredStringFieldAlloc(alloc: Allocator, value: std.json.Value, field: []const u8) ![]u8 {
    const child = value.object.get(field) orelse return error.InvalidReplicationSourceConfig;
    return try parseStringValueAlloc(alloc, child);
}

fn parseStringValueAlloc(alloc: Allocator, value: std.json.Value) ![]u8 {
    return switch (value) {
        .string => |text| try alloc.dupe(u8, text),
        else => error.InvalidReplicationSourceConfig,
    };
}

fn rowsToBatchWritesAlloc(
    alloc: Allocator,
    rows: []const std.json.Value,
    key_template: []const u8,
) ![]db_mod.types.BatchWrite {
    const writes = try alloc.alloc(db_mod.types.BatchWrite, rows.len);
    var initialized: usize = 0;
    errdefer {
        for (writes[0..initialized]) |write| {
            alloc.free(@constCast(write.key));
            alloc.free(@constCast(write.value));
        }
        alloc.free(writes);
    }

    for (rows, 0..) |row, i| {
        writes[i] = .{
            .key = try renderDocumentKeyAlloc(alloc, row, key_template),
            .value = try std.json.Stringify.valueAlloc(alloc, row, .{}),
        };
        initialized += 1;
    }

    return writes;
}

/// Compile a captured page into the same row effects used by streaming.
pub fn compileNativeSnapshotRequests(
    arena: *std.heap.ArenaAllocator,
    table: metadata_table_manager.TableRecord,
    record: metadata_table_manager.ReplicationSourceStatusRecord,
    encoded_rows: []const u8,
    authorizer: ?stored_destination_authorization.Authorizer,
) ![]transaction_contract.TableCommitRequest {
    const a = arena.allocator();
    const control = @import("source_control.zig");
    const page = record.pending_snapshot_page orelse return error.SourcePendingWork;
    if (!page.managed_dispatch or
        !std.meta.eql(page.payload_digest, try control.nativeSnapshotPageDigest(record, record.snapshot_offset, page.end_offset, page.final, page.checkpoint, encoded_rows)))
        return error.SourcePayloadConflict;
    const decoded = try std.json.parseFromSlice([]std.json.Value, a, encoded_rows, .{ .duplicate_field_behavior = .@"error" });
    if (decoded.value.len != page.end_offset - record.snapshot_offset) return error.SourcePayloadConflict;
    const parsed = try parseReplicationSourceConfig(a, table.name, table.replication_sources_json, record.source_ordinal, authorizer);
    if (parsed.has_update_transforms or parsed.has_routes) {
        var plan = source_effects.Plan.init(a, .{});
        for (decoded.value) |row| _ = try compileReplicationChange(a, &plan, table.name, .{ .op = .insert, .checkpoint = "", .row = row }, parsed);
        const effects = try plan.finish();
        const requests = try a.alloc(transaction_contract.TableCommitRequest, effects.len);
        for (effects, requests) |effect, *request| request.* = .{
            .table_name = effect.table_name,
            .transforms = effect.transforms,
            .deletes = effect.deletes,
        };
        return requests;
    }

    const requests = try a.alloc(transaction_contract.TableCommitRequest, 1);
    requests[0] = .{
        .table_name = table.name,
        .writes = try rowsToBatchWritesAlloc(a, decoded.value, parsed.key_template),
    };
    return requests;
}

pub fn replayNativeSnapshotRows(
    service: anytype,
    a: Allocator,
    table: metadata_table_manager.TableRecord,
    record: metadata_table_manager.ReplicationSourceStatusRecord,
    encoded_rows: []const u8,
    authorizer: ?stored_destination_authorization.Authorizer,
    context: WorkContext,
) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const requests = try compileNativeSnapshotRequests(&arena, table, record, encoded_rows, authorizer);
    if (requests.len == 0) return;
    const transaction = try SnapshotPageTransaction.init(record, @intCast(record.snapshot_offset), record.updated_at_ms);
    for (requests) |*request| request.source_producer = .legacy_cdc;
    return service.commitNativeReplicationSnapshotPage(a, table, record, transaction.id, transaction.begin_ns, requests, cdc_snapshot_window_sync_level, context);
}

const SnapshotPageTransaction = struct {
    id: db_mod.types.TxnId,
    begin_ns: u64,

    hosted: ?struct {
        ptr: *anyopaque,
        commit: *const fn (*anyopaque, Allocator, db_mod.types.TxnId, u64, []const transaction_contract.TableCommitRequest, db_mod.types.SyncLevel) anyerror!void,
    } = null,

    fn init(cutover: metadata_table_manager.ReplicationSourceStatusRecord, row_offset: usize, begin_ms: u64) !SnapshotPageTransaction {
        const begin_ns = try std.math.mul(u64, begin_ms, std.time.ns_per_ms);
        if (begin_ns == 0) return error.InvalidTxnRecord;
        return .{ .id = try @import("source_control.zig").nativeSnapshotTransactionId(cutover, row_offset), .begin_ns = begin_ns };
    }

    fn commit(self: SnapshotPageTransaction, a: Allocator, writer: table_writes_api.TableWriteSource, requests: []const transaction_contract.TableCommitRequest, sync_level: db_mod.types.SyncLevel) !void {
        if (self.hosted) |owner| return owner.commit(owner.ptr, a, self.id, self.begin_ns, requests, sync_level);
        try requireReplicationCommitComplete(try writer.commitTransactionWithId(a, self.id, self.begin_ns, requests, sync_level));
    }
};

/// Snapshot rows use the same atomic destination contract as stream effects.
/// Hosted writers therefore qualify/provision every root and finish retained
/// completion before the snapshot cursor can be persisted. Raw batch fallback
/// would omit that contract, including for a snapshot spanning multiple roots.
fn applyReplicationSnapshotRowsRequired(
    alloc: Allocator,
    write_source: table_writes_api.TableWriteSource,
    table_name: []const u8,
    writes: []const db_mod.types.BatchWrite,
    sync_level: db_mod.types.SyncLevel,
) !void {
    try requireReplicationCommitComplete(try write_source.commitBatch(alloc, &.{.{ .table_name = table_name, .source_producer = .legacy_cdc, .writes = writes }}, sync_level));
}

fn requireReplicationCommitComplete(outcome: ?transaction_contract.CommitOutcome) !void {
    const committed = outcome orelse return error.UnsupportedReplicationRoute;
    if (committed == .conflict) return error.IntentConflict;
    const result = committed.committed;
    if (result.propagation_pending or result.visibility_pending or result.visibility_retry_pending or result.visibility_repair_required) return error.SourceOutcomeUnresolved;
}

fn applyReplicationChange(
    alloc: Allocator,
    write_source: table_writes_api.TableWriteSource,
    table_name: []const u8,
    change: foreign_mod.ReplicationChange,
    parsed: ParsedReplicationSourceConfig,
    sync_level: db_mod.types.SyncLevel,
) !ReplicationApplySummary {
    return applyReplicationTransaction(alloc, write_source, table_name, &.{change}, parsed, sync_level, null);
}

/// Compile all final destination effects before the first destination mutation.
/// A multi-table projection requires the existing atomic commit contract; never
/// fall back to sequential per-table writes when that capability is absent.
fn applyReplicationTransaction(
    alloc: Allocator,
    write_source: table_writes_api.TableWriteSource,
    table_name: []const u8,
    changes: []const foreign_mod.ReplicationChange,
    parsed: ParsedReplicationSourceConfig,
    sync_level: db_mod.types.SyncLevel,
    page: ?SnapshotPageTransaction,
) !ReplicationApplySummary {
    var plan = source_effects.Plan.init(alloc, .{});
    defer plan.deinit();
    var summary: ReplicationApplySummary = .{};
    for (changes) |change| {
        const applied = try compileReplicationChange(alloc, &plan, table_name, change, parsed);
        summary.writes_applied += applied.writes_applied;
        summary.deletes_applied += applied.deletes_applied;
    }
    const effects = try plan.finish();
    if (effects.len == 0) return summary;
    const requests = try alloc.alloc(transaction_contract.TableCommitRequest, effects.len);
    defer alloc.free(requests);
    for (effects, requests) |effect, *request| request.* = .{
        .table_name = effect.table_name,
        .source_producer = .legacy_cdc,
        .transforms = effect.transforms,
        .deletes = effect.deletes,
    };
    if (page) |transaction| try transaction.commit(alloc, write_source, requests, sync_level) else try requireReplicationCommitComplete(try write_source.commitBatch(alloc, requests, sync_level));
    return summary;
}

fn compileReplicationChange(
    alloc: Allocator,
    plan: *source_effects.Plan,
    table_name: []const u8,
    change: foreign_mod.ReplicationChange,
    parsed: ParsedReplicationSourceConfig,
) !ReplicationApplySummary {
    var summary: ReplicationApplySummary = .{};
    if (parsed.routes.len == 0) {
        return compileReplicationProjection(alloc, plan, change, parsed.key_template, .{
            .target_table = @constCast(table_name),
            .on_update_json = parsed.on_update_json,
            .on_delete_json = parsed.on_delete_json,
            .delete_document_on_delete = parsed.delete_document_on_delete,
        });
    }
    for (parsed.routes) |route| {
        const applied = try compileReplicationProjection(alloc, plan, change, parsed.key_template, route);
        summary.writes_applied += applied.writes_applied;
        summary.deletes_applied += applied.deletes_applied;
    }
    return summary;
}

fn compileReplicationProjection(
    alloc: Allocator,
    plan: *source_effects.Plan,
    change: foreign_mod.ReplicationChange,
    default_key_template: []const u8,
    route: ParsedReplicationRouteConfig,
) !ReplicationApplySummary {
    const key_template = route.key_template orelse default_key_template;
    var materialized: ?std.json.Value = null;
    defer if (materialized) |*value| foreign_mod.deinitJsonValue(alloc, value);
    var row = change.row orelse {
        if (change.op != .delete or change.key == null) return error.InvalidReplicationSourceRow;
        if (route.where_json != null) return error.ReplicationProjectionIncomplete;
        try plan.delete(route.target_table, change.key.?);
        return .{ .deletes_applied = 1 };
    };
    // FULL old images can fill unchanged-TOAST holes without looking up a
    // later provider row or reverse-mapping an already transformed destination.
    if (change.op == .update and !change.row_complete and change.before_complete) {
        const before = change.beforeImage() orelse return error.ReplicationProjectionIncomplete;
        if (row != .object or before != .object) return error.InvalidReplicationSourceRow;
        materialized = try cloneJsonValueAllocLocal(alloc, before);
        var fields = row.object.iterator();
        while (fields.next()) |field| {
            if (materialized.?.object.getPtr(field.key_ptr.*)) |existing| {
                var replacement = try cloneJsonValueAllocLocal(alloc, field.value_ptr.*);
                errdefer foreign_mod.deinitJsonValue(alloc, &replacement);
                foreign_mod.deinitJsonValue(alloc, existing);
                existing.* = replacement;
            } else {
                const name = try alloc.dupe(u8, field.key_ptr.*);
                errdefer alloc.free(name);
                var value = try cloneJsonValueAllocLocal(alloc, field.value_ptr.*);
                errdefer foreign_mod.deinitJsonValue(alloc, &value);
                try materialized.?.object.put(alloc, name, value);
            }
        }
        row = materialized.?;
    }
    const key = if (route.key_template == null and change.key != null)
        try alloc.dupe(u8, change.key.?)
    else
        try renderDocumentKeyAlloc(alloc, row, key_template);
    defer alloc.free(key);
    if (route.where_json != null and !change.row_complete and materialized == null) return error.ReplicationProjectionIncomplete;
    if (change.op == .delete) {
        if (route.where_json != null and !change.before_complete) return error.ReplicationProjectionIncomplete;
        if (!try routeMatchesRow(alloc, route, key, row)) return .{};
        try compileReplicationDelete(alloc, plan, route, key_template, key, row, change.before_complete);
        return .{ .deletes_applied = 1 };
    }
    var summary: ReplicationApplySummary = .{};
    const matches = try routeMatchesRow(alloc, route, key, row);
    if (change.op == .update) {
        if (route.where_json != null and !change.before_complete) return error.ReplicationProjectionIncomplete;
        if (change.beforeImage()) |before| {
            if (change.before_kind == .key and key_template.len == 0 and
                row.object.contains("_id") and !before.object.contains("_id"))
                return error.ReplicationProjectionIncomplete;
            const old_key = try renderDocumentKeyAlloc(alloc, before, key_template);
            defer alloc.free(old_key);
            const moved = !std.mem.eql(u8, old_key, key);
            if (moved and !change.row_complete and materialized == null) return error.ReplicationProjectionIncomplete;
            if ((moved or !matches) and try routeMatchesRow(alloc, route, old_key, before)) {
                try compileReplicationDelete(alloc, plan, route, key_template, old_key, before, change.before_complete);
                summary.deletes_applied += 1;
            }
        }
    }
    if (matches) {
        const ops = if (route.on_update_json) |configured|
            try resolveConfiguredTransformOpsAlloc(alloc, configured, row)
        else
            try autoSetTransformOpsAlloc(alloc, row);
        defer freeTransformOpsOwned(alloc, ops);
        try plan.transform(route.target_table, .{ .key = key, .operations = ops, .upsert = true });
        summary.writes_applied += 1;
    }
    return summary;
}

fn compileReplicationDelete(
    alloc: Allocator,
    plan: *source_effects.Plan,
    route: ParsedReplicationRouteConfig,
    key_template: []const u8,
    key: []const u8,
    row: std.json.Value,
    complete: bool,
) !void {
    if (route.delete_document_on_delete) return plan.delete(route.target_table, key);
    const ops = if (route.on_delete_json) |configured|
        try resolveConfiguredTransformOpsAlloc(alloc, configured, row)
    else if (route.on_update_json) |configured|
        try deriveUnsetTransformOpsFromUpdateAlloc(alloc, configured, key_template)
    else blk: {
        if (!complete) return error.ReplicationProjectionIncomplete;
        break :blk try autoUnsetTransformOpsAlloc(alloc, row, key_template);
    };
    defer freeTransformOpsOwned(alloc, ops);
    try plan.transform(route.target_table, .{ .key = key, .operations = ops, .upsert = false });
}

fn routeMatchesRow(
    alloc: Allocator,
    route: ParsedReplicationRouteConfig,
    key: []const u8,
    row: std.json.Value,
) !bool {
    if (route.where_json) |where_json| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, where_json, .{});
        defer parsed.deinit();
        var normalized = try normalizeRouteFilterQueryAlloc(alloc, parsed.value);
        defer foreign_mod.deinitJsonValue(alloc, &normalized);
        return try pattern_filter.jsonDocMatchesPatternFilter(alloc, key, row, normalized);
    }
    return true;
}

fn normalizeRouteFilterQueryAlloc(alloc: Allocator, value: std.json.Value) !std.json.Value {
    if (value != .object) return try cloneJsonValueAllocLocal(alloc, value);

    if (value.object.get("conjuncts")) |conjuncts| {
        if (conjuncts != .array) return error.InvalidReplicationSourceConfig;
        var items = std.json.Array.init(alloc);
        errdefer {
            for (items.items) |*item| foreign_mod.deinitJsonValue(alloc, item);
            items.deinit();
        }
        for (conjuncts.array.items) |item| try items.append(try normalizeRouteFilterQueryAlloc(alloc, item));
        var obj = std.json.ObjectMap.empty;
        errdefer {
            var it = obj.iterator();
            while (it.next()) |entry| {
                alloc.free(@constCast(entry.key_ptr.*));
                foreign_mod.deinitJsonValue(alloc, entry.value_ptr);
            }
            obj.deinit(alloc);
        }
        try obj.put(alloc, try alloc.dupe(u8, "conjuncts"), .{ .array = items });
        return .{ .object = obj };
    }

    if (value.object.get("disjuncts")) |disjuncts| {
        if (disjuncts != .array) return error.InvalidReplicationSourceConfig;
        var items = std.json.Array.init(alloc);
        errdefer {
            for (items.items) |*item| foreign_mod.deinitJsonValue(alloc, item);
            items.deinit();
        }
        for (disjuncts.array.items) |item| try items.append(try normalizeRouteFilterQueryAlloc(alloc, item));
        var obj = std.json.ObjectMap.empty;
        errdefer {
            var it = obj.iterator();
            while (it.next()) |entry| {
                alloc.free(@constCast(entry.key_ptr.*));
                foreign_mod.deinitJsonValue(alloc, entry.value_ptr);
            }
            obj.deinit(alloc);
        }
        try obj.put(alloc, try alloc.dupe(u8, "disjuncts"), .{ .array = items });
        return .{ .object = obj };
    }

    if (value.object.get("bool")) |bool_query| {
        if (bool_query != .object) return error.InvalidReplicationSourceConfig;
        var inner = std.json.ObjectMap.empty;
        errdefer {
            var it = inner.iterator();
            while (it.next()) |entry| {
                alloc.free(@constCast(entry.key_ptr.*));
                foreign_mod.deinitJsonValue(alloc, entry.value_ptr);
            }
            inner.deinit(alloc);
        }
        inline for (.{ "must", "filter", "should", "must_not" }) |field_name| {
            if (bool_query.object.get(field_name)) |items_value| {
                if (items_value != .array) return error.InvalidReplicationSourceConfig;
                var items = std.json.Array.init(alloc);
                errdefer {
                    for (items.items) |*item| foreign_mod.deinitJsonValue(alloc, item);
                    items.deinit();
                }
                for (items_value.array.items) |item| try items.append(try normalizeRouteFilterQueryAlloc(alloc, item));
                try inner.put(alloc, try alloc.dupe(u8, field_name), .{ .array = items });
            }
        }
        return .{ .object = blk: {
            var obj = std.json.ObjectMap.empty;
            try obj.put(alloc, try alloc.dupe(u8, "bool"), .{ .object = inner });
            break :blk obj;
        } };
    }

    if (value.object.get("field")) |field_value| {
        if (field_value != .string) return error.InvalidReplicationSourceConfig;
        inline for (.{ "term", "match", "prefix", "wildcard", "regexp" }) |operator_name| {
            if (value.object.get(operator_name)) |operator_value| {
                var outer = std.json.ObjectMap.empty;
                errdefer {
                    var it = outer.iterator();
                    while (it.next()) |entry| {
                        alloc.free(@constCast(entry.key_ptr.*));
                        foreign_mod.deinitJsonValue(alloc, entry.value_ptr);
                    }
                    outer.deinit(alloc);
                }
                var inner = std.json.ObjectMap.empty;
                errdefer {
                    var it = inner.iterator();
                    while (it.next()) |entry| {
                        alloc.free(@constCast(entry.key_ptr.*));
                        foreign_mod.deinitJsonValue(alloc, entry.value_ptr);
                    }
                    inner.deinit(alloc);
                }
                try inner.put(alloc, try alloc.dupe(u8, field_value.string), try cloneJsonValueAllocLocal(alloc, operator_value));
                try outer.put(alloc, try alloc.dupe(u8, operator_name), .{ .object = inner });
                return .{ .object = outer };
            }
        }
    }

    return try cloneJsonValueAllocLocal(alloc, value);
}

test "metadata replication route bool filter clauses are required with must clauses" {
    const alloc = std.testing.allocator;

    var active = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"tenant":"acme","status":"active"}
    , .{});
    defer active.deinit();
    var inactive = try std.json.parseFromSlice(std.json.Value, alloc,
        \\{"tenant":"acme","status":"inactive"}
    , .{});
    defer inactive.deinit();

    const route = ParsedReplicationRouteConfig{
        .target_table = @constCast("target"[0..]),
        .where_json = @constCast(
            \\{"bool":{"must":[{"term":{"tenant":"acme"}}],"filter":[{"term":{"status":"active"}}]}}
        [0..]),
    };

    try std.testing.expect(try routeMatchesRow(alloc, route, "doc:active", active.value));
    try std.testing.expect(!(try routeMatchesRow(alloc, route, "doc:inactive", inactive.value)));
}

fn resolveConfiguredTransformOpsAlloc(
    alloc: Allocator,
    transforms_json: []const u8,
    row: std.json.Value,
) ![]db_mod.types.TransformOp {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, transforms_json, .{});
    defer parsed.deinit();
    if (parsed.value != .array) return error.InvalidReplicationSourceConfig;

    var out = std.ArrayListUnmanaged(db_mod.types.TransformOp).empty;
    errdefer freeTransformOpsOwned(alloc, out.items);

    for (parsed.value.array.items) |item| {
        if (item != .object) return error.InvalidReplicationSourceConfig;
        const op_value = item.object.get("op") orelse return error.InvalidReplicationSourceConfig;
        if (op_value != .string) return error.InvalidReplicationSourceConfig;
        const op_name = op_value.string;

        if (std.mem.eql(u8, op_name, "$delete_document")) continue;
        if (std.mem.eql(u8, op_name, "$merge")) {
            const merge_value = item.object.get("value") orelse return error.InvalidReplicationSourceConfig;
            var resolved = try resolveTransformValueAlloc(alloc, merge_value, row);
            defer foreign_mod.deinitJsonValue(alloc, &resolved);
            if (resolved != .object) return error.InvalidReplicationSourceConfig;

            var it = resolved.object.iterator();
            while (it.next()) |entry| {
                try out.append(alloc, .{
                    .op = .set,
                    .path = try alloc.dupe(u8, entry.key_ptr.*),
                    .value_json = try std.json.Stringify.valueAlloc(alloc, entry.value_ptr.*, .{}),
                });
            }
            continue;
        }

        const path_value = item.object.get("path") orelse return error.InvalidReplicationSourceConfig;
        if (path_value != .string) return error.InvalidReplicationSourceConfig;
        const transform_op = try mapTransformOpType(op_name);

        if (transform_op == .unset) {
            try out.append(alloc, .{
                .op = transform_op,
                .path = try alloc.dupe(u8, path_value.string),
                .value_json = null,
            });
            continue;
        }

        const value = item.object.get("value") orelse return error.InvalidReplicationSourceConfig;
        const value_json = try resolveTransformValueJsonAlloc(alloc, value, row);
        errdefer alloc.free(value_json);
        try out.append(alloc, .{
            .op = transform_op,
            .path = try alloc.dupe(u8, path_value.string),
            .value_json = value_json,
        });
    }

    return try out.toOwnedSlice(alloc);
}

fn deriveUnsetTransformOpsFromUpdateAlloc(
    alloc: Allocator,
    on_update_json: []const u8,
    key_template: []const u8,
) ![]db_mod.types.TransformOp {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, on_update_json, .{});
    defer parsed.deinit();
    if (parsed.value != .array) return error.InvalidReplicationSourceConfig;

    var out = std.ArrayListUnmanaged(db_mod.types.TransformOp).empty;
    errdefer freeTransformOpsOwned(alloc, out.items);
    for (parsed.value.array.items) |item| {
        if (item != .object) return error.InvalidReplicationSourceConfig;
        const op_value = item.object.get("op") orelse return error.InvalidReplicationSourceConfig;
        if (op_value != .string) return error.InvalidReplicationSourceConfig;
        if (!std.mem.eql(u8, op_value.string, "$set")) continue;
        const path_value = item.object.get("path") orelse return error.InvalidReplicationSourceConfig;
        if (path_value != .string) return error.InvalidReplicationSourceConfig;
        if (keyTemplateContainsField(key_template, path_value.string)) continue;
        try out.append(alloc, .{
            .op = .unset,
            .path = try alloc.dupe(u8, path_value.string),
            .value_json = null,
        });
    }
    return try out.toOwnedSlice(alloc);
}

fn mapTransformOpType(op_name: []const u8) !db_mod.types.TransformOpType {
    if (std.mem.eql(u8, op_name, "$set")) return .set;
    if (std.mem.eql(u8, op_name, "$setOnInsert")) return .set_on_insert;
    if (std.mem.eql(u8, op_name, "$unset")) return .unset;
    if (std.mem.eql(u8, op_name, "$inc")) return .inc;
    if (std.mem.eql(u8, op_name, "$push")) return .push;
    if (std.mem.eql(u8, op_name, "$pull")) return .pull;
    if (std.mem.eql(u8, op_name, "$addToSet")) return .add_to_set;
    if (std.mem.eql(u8, op_name, "$min")) return .min;
    if (std.mem.eql(u8, op_name, "$max")) return .max;
    return error.UnsupportedReplicationTransform;
}

fn resolveTransformValueJsonAlloc(
    alloc: Allocator,
    value: std.json.Value,
    row: std.json.Value,
) ![]u8 {
    var resolved = try resolveTransformValueAlloc(alloc, value, row);
    defer foreign_mod.deinitJsonValue(alloc, &resolved);
    return try std.json.Stringify.valueAlloc(alloc, resolved, .{});
}

fn resolveTransformValueAlloc(
    alloc: Allocator,
    value: std.json.Value,
    row: std.json.Value,
) !std.json.Value {
    return switch (value) {
        .string => |text| try resolveTransformStringValueAlloc(alloc, text, row),
        else => try cloneJsonValueAllocLocal(alloc, value),
    };
}

fn resolveTransformStringValueAlloc(
    alloc: Allocator,
    text: []const u8,
    row: std.json.Value,
) !std.json.Value {
    const first_start = std.mem.indexOf(u8, text, "{{") orelse return .{ .string = try alloc.dupe(u8, text) };
    const first_end = std.mem.indexOfPos(u8, text, first_start + 2, "}}") orelse return .{ .string = try alloc.dupe(u8, text) };
    const field = std.mem.trim(u8, text[first_start + 2 .. first_end], &std.ascii.whitespace);

    if (first_start == 0 and first_end + 2 == text.len and std.mem.indexOfPos(u8, text, first_end + 2, "{{") == null) {
        return try cloneJsonValueAllocLocal(alloc, try lookupRowField(row, field));
    }

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    var cursor: usize = 0;
    while (cursor < text.len) {
        const start_opt = std.mem.indexOfPos(u8, text, cursor, "{{");
        if (start_opt == null) {
            try out.appendSlice(alloc, text[cursor..]);
            break;
        }
        const start = start_opt.?;
        try out.appendSlice(alloc, text[cursor..start]);
        const end = std.mem.indexOfPos(u8, text, start + 2, "}}") orelse return error.InvalidReplicationSourceConfig;
        const ref = std.mem.trim(u8, text[start + 2 .. end], &std.ascii.whitespace);
        try appendJsonValueText(alloc, &out, try lookupRowField(row, ref));
        cursor = end + 2;
    }
    return .{ .string = try out.toOwnedSlice(alloc) };
}

fn cloneJsonValueAllocLocal(alloc: Allocator, value: std.json.Value) !std.json.Value {
    return switch (value) {
        .null => .null,
        .bool => |v| .{ .bool = v },
        .integer => |v| .{ .integer = v },
        .float => |v| .{ .float = v },
        .number_string => |v| .{ .number_string = try alloc.dupe(u8, v) },
        .string => |v| .{ .string = try alloc.dupe(u8, v) },
        .array => |arr| blk: {
            var out = std.json.Array.init(alloc);
            errdefer {
                for (out.items) |*item| foreign_mod.deinitJsonValue(alloc, item);
                out.deinit();
            }
            for (arr.items) |item| try out.append(try cloneJsonValueAllocLocal(alloc, item));
            break :blk .{ .array = out };
        },
        .object => |obj| blk: {
            var out = std.json.ObjectMap.empty;
            errdefer {
                var it = out.iterator();
                while (it.next()) |entry| {
                    alloc.free(@constCast(entry.key_ptr.*));
                    foreign_mod.deinitJsonValue(alloc, entry.value_ptr);
                }
                out.deinit(alloc);
            }
            var it = obj.iterator();
            while (it.next()) |entry| {
                try out.put(alloc, try alloc.dupe(u8, entry.key_ptr.*), try cloneJsonValueAllocLocal(alloc, entry.value_ptr.*));
            }
            break :blk .{ .object = out };
        },
    };
}

fn autoSetTransformOpsAlloc(alloc: Allocator, row: std.json.Value) ![]db_mod.types.TransformOp {
    if (row != .object) return error.InvalidReplicationSourceRow;
    const count = row.object.count();
    const ops = try alloc.alloc(db_mod.types.TransformOp, count);
    var initialized: usize = 0;
    errdefer freeTransformOpsOwned(alloc, ops[0..initialized]);

    var it = row.object.iterator();
    while (it.next()) |entry| {
        ops[initialized] = .{
            .op = .set,
            .path = try alloc.dupe(u8, entry.key_ptr.*),
            .value_json = try std.json.Stringify.valueAlloc(alloc, entry.value_ptr.*, .{}),
        };
        initialized += 1;
    }
    return ops[0..initialized];
}

fn autoUnsetTransformOpsAlloc(
    alloc: Allocator,
    row: std.json.Value,
    key_template: []const u8,
) ![]db_mod.types.TransformOp {
    if (row != .object) return error.InvalidReplicationSourceRow;
    var ops = std.ArrayListUnmanaged(db_mod.types.TransformOp).empty;
    errdefer freeTransformOpsOwned(alloc, ops.items);

    var it = row.object.iterator();
    while (it.next()) |entry| {
        if (keyTemplateContainsField(key_template, entry.key_ptr.*)) continue;
        try ops.append(alloc, .{
            .op = .unset,
            .path = try alloc.dupe(u8, entry.key_ptr.*),
            .value_json = null,
        });
    }
    return try ops.toOwnedSlice(alloc);
}

fn tableHasReplicationSourceStatus(
    records: []const metadata_table_manager.ReplicationSourceStatusRecord,
    table_id: u64,
) bool {
    for (records) |record| {
        if (record.table_id == table_id) return true;
    }
    return false;
}

fn keyTemplateContainsField(key_template: []const u8, field: []const u8) bool {
    if (key_template.len == 0) {
        return std.mem.eql(u8, field, "_id") or std.mem.eql(u8, field, "id");
    }
    if (std.mem.indexOf(u8, key_template, "{{") == null) {
        return std.mem.eql(u8, key_template, field);
    }

    var cursor: usize = 0;
    while (cursor < key_template.len) {
        const start = std.mem.indexOfPos(u8, key_template, cursor, "{{") orelse break;
        const end = std.mem.indexOfPos(u8, key_template, start + 2, "}}") orelse break;
        const template_field = std.mem.trim(u8, key_template[start + 2 .. end], &std.ascii.whitespace);
        if (std.mem.eql(u8, template_field, field)) return true;
        cursor = end + 2;
    }
    return false;
}

fn replicationPlacementEvidence(a: Allocator, snapshot: *const metadata_api.AdminSnapshot) !?metadata_reconciler.StoreEvidenceIndex {
    for (snapshot.placement_intents) |intent| {
        if (intent.record.bootstrap_mode == .quepaxa_genesis) return try metadata_reconciler.StoreEvidenceIndex.init(a, .{
            .placement_intents = snapshot.placement_intents,
            .stores = snapshot.stores,
            .merged_group_statuses = snapshot.merged_group_statuses,
        });
    }
    return null;
}

fn tableReadyForReplication(snapshot: *const metadata_api.AdminSnapshot, placements: ?*const metadata_reconciler.StoreEvidenceIndex, table_id: u64) bool {
    if (snapshot.ranges.len == 0 and snapshot.merged_group_statuses.len == 0) return true;
    var range_count: usize = 0;
    for (snapshot.ranges) |range| {
        if (range.table_id != table_id) continue;
        range_count += 1;
        if (!groupReadyForReplication(snapshot, placements, range.group_id)) return false;
    }
    return range_count > 0;
}

fn groupReadyForReplication(snapshot: *const metadata_api.AdminSnapshot, placements: ?*const metadata_reconciler.StoreEvidenceIndex, group_id: u64) bool {
    const quepaxa = if (placements) |index| index.isQuePaxaPlacement(group_id) else false;
    const status = findMergedGroupStatus(snapshot, group_id) orelse
        return !quepaxa and groupReadyForReplicationWithoutHealthStatus(snapshot, group_id);
    if (status.updated_at_millis == 0) return false;
    if (status.joint_consensus) return false;
    if (status.transition_pending) return false;
    if (status.replay_required and !status.replay_caught_up) return false;
    if (status.restore_pending) return false;
    if (quepaxa) return placements.?.hasFreshQuePaxaPlacement(group_id, .{}, platform_time.realtimeNs() / std.time.ns_per_ms);
    return status.leader_known and groupHasExpectedHealthyPlacement(snapshot, group_id, status);
}

fn findMergedGroupStatus(
    snapshot: *const metadata_api.AdminSnapshot,
    group_id: u64,
) ?metadata_reconciler.MergedGroupStatus {
    for (snapshot.merged_group_statuses) |status| {
        if (status.group_id == group_id) return status;
    }
    return null;
}

fn groupReadyForReplicationWithoutHealthStatus(
    snapshot: *const metadata_api.AdminSnapshot,
    group_id: u64,
) bool {
    const expected = countPlacementIntentsForGroup(snapshot.placement_intents, group_id);
    if (expected == 0) return false;
    const readiness = metadata_transition_state.readinessForGroup(
        group_id,
        snapshot.split_transitions,
        snapshot.merge_transitions,
    );
    if (readiness.transition_pending) return false;
    if (readiness.replay_required and !readiness.replay_caught_up) return false;
    for (snapshot.restore_progresses) |progress| {
        if (progress.group_id == group_id) return false;
    }
    return true;
}

fn groupHasExpectedHealthyPlacement(
    snapshot: *const metadata_api.AdminSnapshot,
    group_id: u64,
    status: metadata_reconciler.MergedGroupStatus,
) bool {
    const expected = countPlacementIntentsForGroup(snapshot.placement_intents, group_id);
    if (status.voter_count_known) {
        if (expected > 0 and status.voter_count != expected) return false;
        return status.healthy_voter_reports >= status.voter_count;
    }
    if (expected == 0) return true;
    return countHealthyStoresReportingGroup(snapshot.stores, group_id) >= expected;
}

fn countPlacementIntentsForGroup(intents: anytype, group_id: u64) u16 {
    var count: u16 = 0;
    for (intents) |intent| {
        if (intent.record.group_id == group_id) count +|= 1;
    }
    return count;
}

fn countHealthyStoresReportingGroup(stores: []const metadata_table_manager.StoreRecord, group_id: u64) usize {
    var count: usize = 0;
    for (stores) |store| {
        if (!store.live) continue;
        if (!std.mem.eql(u8, store.health_class, "healthy")) continue;
        for (store.group_statuses) |group_status| {
            if (group_status.group_id != group_id) continue;
            count += 1;
            break;
        }
    }
    return count;
}

fn freeTransformOpsOwned(alloc: Allocator, ops: []const db_mod.types.TransformOp) void {
    for (ops) |op| {
        alloc.free(@constCast(op.path));
        if (op.value_json) |value_json| alloc.free(value_json);
    }
    if (ops.len > 0) alloc.free(ops);
}

fn renderReplicationChangeKeyAlloc(
    alloc: Allocator,
    change: foreign_mod.ReplicationChange,
    key_template: []const u8,
) ![]u8 {
    if (change.key) |key| return try alloc.dupe(u8, key);
    const row = change.row orelse return error.InvalidReplicationSourceRow;
    return try renderDocumentKeyAlloc(alloc, row, key_template);
}

fn renderDocumentKeyAlloc(alloc: Allocator, row: std.json.Value, key_template: []const u8) ![]u8 {
    if (row != .object) return error.InvalidReplicationSourceRow;

    if (key_template.len == 0) {
        return try renderFieldKeyAlloc(alloc, row, "_id", true);
    }

    if (std.mem.indexOf(u8, key_template, "{{") == null) {
        return try renderFieldKeyAlloc(alloc, row, key_template, false);
    }

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);

    var cursor: usize = 0;
    while (cursor < key_template.len) {
        const start_opt = std.mem.indexOfPos(u8, key_template, cursor, "{{");
        if (start_opt == null) {
            try out.appendSlice(alloc, key_template[cursor..]);
            break;
        }
        const start = start_opt.?;
        try out.appendSlice(alloc, key_template[cursor..start]);
        const end = std.mem.indexOfPos(u8, key_template, start + 2, "}}") orelse return error.InvalidReplicationSourceConfig;
        const field = std.mem.trim(u8, key_template[start + 2 .. end], &std.ascii.whitespace);
        try appendJsonValueText(alloc, &out, try lookupRowField(row, field));
        cursor = end + 2;
    }

    return try out.toOwnedSlice(alloc);
}

fn renderFieldKeyAlloc(alloc: Allocator, row: std.json.Value, field: []const u8, allow_id_fallback: bool) ![]u8 {
    if (lookupRowField(row, field)) |value| {
        var out = std.ArrayListUnmanaged(u8).empty;
        defer out.deinit(alloc);
        try appendJsonValueText(alloc, &out, value);
        return try out.toOwnedSlice(alloc);
    } else |_| {
        if (allow_id_fallback and !std.mem.eql(u8, field, "id")) {
            return try renderFieldKeyAlloc(alloc, row, "id", false);
        }
        return error.InvalidReplicationSourceRow;
    }
}

fn lookupRowField(row: std.json.Value, field_path: []const u8) !std.json.Value {
    var current = row;
    var start: usize = 0;
    while (true) {
        const end = std.mem.indexOfPos(u8, field_path, start, ".") orelse field_path.len;
        if (current != .object) return error.InvalidReplicationSourceRow;
        current = current.object.get(field_path[start..end]) orelse return error.InvalidReplicationSourceRow;
        if (end == field_path.len) return current;
        start = end + 1;
    }
}

fn appendJsonValueText(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: std.json.Value) !void {
    switch (value) {
        .string => |text| try out.appendSlice(alloc, text),
        .integer => |number| {
            const text = try std.fmt.allocPrint(alloc, "{d}", .{number});
            defer alloc.free(text);
            try out.appendSlice(alloc, text);
        },
        .float => |number| {
            const text = try std.fmt.allocPrint(alloc, "{d}", .{number});
            defer alloc.free(text);
            try out.appendSlice(alloc, text);
        },
        .bool => |flag| try out.appendSlice(alloc, if (flag) "true" else "false"),
        .number_string => |text| try out.appendSlice(alloc, text),
        else => return error.InvalidReplicationSourceRow,
    }
}

fn deriveSlotNameAlloc(alloc: Allocator, table_name: []const u8, postgres_table: []const u8) ![]u8 {
    const sanitized_table = try sanitizePostgresIdentifierAlloc(alloc, try alloc.dupe(u8, postgres_table), 63);
    defer alloc.free(sanitized_table);
    const raw = if (std.mem.indexOfScalar(u8, sanitized_table, '_') != null)
        try std.fmt.allocPrint(alloc, "antfly_postgres_{s}", .{sanitized_table})
    else
        try std.fmt.allocPrint(alloc, "antfly_postgres_{s}_{s}", .{ postgres_table, table_name });
    return try sanitizePostgresIdentifierAlloc(alloc, raw, 63);
}

fn derivePublicationNameAlloc(alloc: Allocator, table_name: []const u8, postgres_table: []const u8) ![]u8 {
    const sanitized_table = try sanitizePostgresIdentifierAlloc(alloc, try alloc.dupe(u8, postgres_table), 63);
    defer alloc.free(sanitized_table);
    const raw = if (std.mem.indexOfScalar(u8, sanitized_table, '_') != null)
        try std.fmt.allocPrint(alloc, "antfly_pub_postgres_{s}", .{sanitized_table})
    else
        try std.fmt.allocPrint(alloc, "antfly_pub_postgres_{s}_{s}", .{ postgres_table, table_name });
    return try sanitizePostgresIdentifierAlloc(alloc, raw, 63);
}

fn sanitizePostgresIdentifierAlloc(alloc: Allocator, raw_owned: []u8, max_len: usize) ![]u8 {
    defer alloc.free(raw_owned);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    for (raw_owned) |byte| {
        if (out.items.len >= max_len) break;
        if (std.ascii.isAlphanumeric(byte) or byte == '_') {
            try out.append(alloc, std.ascii.toLower(byte));
        } else {
            try out.append(alloc, '_');
        }
    }
    return try out.toOwnedSlice(alloc);
}

fn freeBatchWritesOwned(alloc: Allocator, writes: []const db_mod.types.BatchWrite) void {
    for (writes) |write| {
        alloc.free(@constCast(write.key));
        alloc.free(@constCast(write.value));
    }
    if (writes.len > 0) alloc.free(writes);
}

fn callUpsertStatus(permit: ?WorkPermit, status_sink: anytype, record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
    if (permit) |work| if (work.catalog_work) |owner| {
        const Sink = switch (@typeInfo(@TypeOf(status_sink))) {
            .pointer => |pointer| pointer.child,
            else => @TypeOf(status_sink),
        };
        if (comptime @hasDecl(Sink, "upsertReplicationSourceStatusOwned"))
            return status_sink.upsertReplicationSourceStatusOwned(owner, record);
        return error.UnsupportedDurableReplicationStatusSink;
    };
    try status_sink.upsertReplicationSourceStatus(record);
}

fn callClaimCutoverStatusDurable(
    permit: ?WorkPermit,
    status_sink: anytype,
    expected_replication_sources_json: []const u8,
    expected_authority_id: u64,
    record: metadata_table_manager.ReplicationSourceStatusRecord,
) !void {
    const Sink = switch (@typeInfo(@TypeOf(status_sink))) {
        .pointer => |pointer| pointer.child,
        else => @TypeOf(status_sink),
    };
    if (permit) |work| if (work.catalog_work) |owner| {
        if (comptime @hasDecl(Sink, "claimReplicationSourceCutoverDurableOwned"))
            return status_sink.claimReplicationSourceCutoverDurableOwned(owner, expected_replication_sources_json, expected_authority_id, record);
        return error.UnsupportedDurableReplicationStatusSink;
    };
    if (comptime @hasDecl(Sink, "claimReplicationSourceCutoverDurable")) {
        try status_sink.claimReplicationSourceCutoverDurable(
            expected_replication_sources_json,
            expected_authority_id,
            record,
        );
    } else {
        return error.UnsupportedDurableReplicationStatusSink;
    }
}

fn callCheckCutoverAuthority(
    status_sink: anytype,
    expected_replication_sources_json: []const u8,
    record: metadata_table_manager.ReplicationSourceStatusRecord,
) !void {
    if (record.cutover_authority_id == 0) return;
    const Sink = switch (@typeInfo(@TypeOf(status_sink))) {
        .pointer => |pointer| pointer.child,
        else => @TypeOf(status_sink),
    };
    if (comptime @hasDecl(Sink, "replicationSourceAuthorityCurrent")) {
        try status_sink.replicationSourceAuthorityCurrent(
            expected_replication_sources_json,
            record,
        );
    } else {
        return error.UnsupportedDurableReplicationStatusSink;
    }
}

fn callCompleteCutoverRetirementDurable(
    permit: ?WorkPermit,
    status_sink: anytype,
    record: metadata_table_manager.ReplicationSourceStatusRecord,
) !void {
    const Sink = switch (@typeInfo(@TypeOf(status_sink))) {
        .pointer => |pointer| pointer.child,
        else => @TypeOf(status_sink),
    };
    if (permit) |work| if (work.catalog_work) |owner| {
        if (comptime @hasDecl(Sink, "completeReplicationSourceCutoverRetirementDurableOwned"))
            return status_sink.completeReplicationSourceCutoverRetirementDurableOwned(owner, record);
        return error.UnsupportedDurableReplicationStatusSink;
    };
    if (comptime @hasDecl(
        Sink,
        "completeReplicationSourceCutoverRetirementDurable",
    )) {
        try status_sink.completeReplicationSourceCutoverRetirementDurable(
            record,
        );
    } else {
        return error.UnsupportedDurableReplicationStatusSink;
    }
}

fn checkProgressCutoverAuthority(
    protected_phase: ?[]const u8,
    alloc: Allocator,
    status_sink: anytype,
    table: metadata_table_manager.TableRecord,
    source_ordinal: u32,
    parsed: ParsedReplicationSourceConfig,
    slot_name: []const u8,
    publication_name: []const u8,
    cutover_intent_id: u64,
    cutover_authority_id: u64,
    cutover_config_fingerprint: [cutover_config_fingerprint_len]u8,
    cutover_provider_identity: foreign_mod.ExactCutoverIntent.ProviderIdentity,
) !void {
    if (protected_phase == null) try requireLegacyOwnership(status_sink, alloc, table, source_ordinal);
    if (cutover_authority_id == 0) return;
    try callCheckCutoverAuthority(
        status_sink,
        table.replication_sources_json,
        .{
            .table_id = table.table_id,
            .source_ordinal = source_ordinal,
            .phase = protected_phase orelse "configured",
            .source_kind = parsed.type_name,
            .external_table = parsed.postgres_table,
            .slot_name = slot_name,
            .publication_name = publication_name,
            .cutover_intent_id = cutover_intent_id,
            .cutover_authority_id = cutover_authority_id,
            .cutover_config_fingerprint = cutover_config_fingerprint,
            .cutover_provider_identity = cutover_provider_identity,
        },
    );
}

fn newCutoverIntentId(io: std.Io) !u64 {
    var candidate: u64 = undefined;
    try io.randomSecure(std.mem.asBytes(&candidate));
    return if (candidate == 0) 1 else candidate;
}

fn newCutoverAuthorityId(io: std.Io, prior_authority_id: u64) !u64 {
    while (true) {
        const candidate = try newCutoverIntentId(io);
        if (candidate != prior_authority_id) return candidate;
    }
}

fn exactCutoverPhysicalResourceName(
    buffer: *[postgres_identifier_max_len]u8,
    configured_name: []const u8,
    cutover_intent_id: u64,
    cutover_authority_id: u64,
) []const u8 {
    const prefix_len = @min(
        configured_name.len,
        postgres_identifier_max_len - exact_cutover_resource_suffix_len,
    );
    return std.fmt.bufPrint(
        buffer,
        "{s}_af_{x:0>16}_{x:0>16}",
        .{
            configured_name[0..prefix_len],
            cutover_intent_id,
            cutover_authority_id,
        },
    ) catch unreachable;
}

fn exactCutoverConfigFingerprint(
    table_id: u64,
    source_ordinal: u32,
    parsed: ParsedReplicationSourceConfig,
) [cutover_config_fingerprint_len]u8 {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("antfly/postgres-exact-cutover-config/v2");
    var table_id_bytes: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &table_id_bytes, table_id, .big);
    hasher.update(&table_id_bytes);
    var source_ordinal_bytes: [@sizeOf(u32)]u8 = undefined;
    std.mem.writeInt(u32, &source_ordinal_bytes, source_ordinal, .big);
    hasher.update(&source_ordinal_bytes);
    hashCutoverConfigBytes(&hasher, parsed.type_name);
    hashCutoverConfigBytes(&hasher, parsed.postgres_table);
    hashCutoverConfigBytes(&hasher, parsed.slot_name);
    hashCutoverConfigBytes(&hasher, parsed.publication_name);
    if (parsed.publication_filter_json) |filter| {
        hasher.update(&.{1});
        hashCutoverConfigBytes(&hasher, filter);
    } else {
        hasher.update(&.{0});
    }
    var fingerprint: [cutover_config_fingerprint_len]u8 = undefined;
    hasher.final(&fingerprint);
    return fingerprint;
}

fn exactSnapshotRequiresFreshExport(
    require_exact_cutover: bool,
    existing_status: ?metadata_table_manager.ReplicationSourceStatusRecord,
) bool {
    if (!require_exact_cutover) return false;
    const status = existing_status orelse return false;
    return status.prepared_checkpoint.len > 0 and
        std.mem.eql(
            u8,
            status.cutover_mode,
            cutover_mode_exported_snapshot,
        ) and
        !phaseAllowsStreaming(status.phase);
}

fn exactCutoverConfigWasReplaced(
    status: metadata_table_manager.ReplicationSourceStatusRecord,
    owns_current_config: bool,
) bool {
    // Legacy/non-exact statuses have no authority-scoped provider resources.
    // Exact statuses must be rebound whenever the catalog source definition no
    // longer hashes to the authority that created their physical resources.
    return status.cutover_authority_id != 0 and !owns_current_config;
}

fn hashCutoverConfigBytes(hasher: *std.crypto.hash.sha2.Sha256, value: []const u8) void {
    var encoded_len: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &encoded_len, @intCast(value.len), .big);
    hasher.update(&encoded_len);
    hasher.update(value);
}

pub const nativeSourceProviderBinding = @import("source_control.zig").nativeSourceProviderBinding;

pub fn legacyHandoverEligible(a: Allocator, table: metadata_table_manager.TableRecord, status: metadata_table_manager.ReplicationSourceStatusRecord, authorizer: ?stored_destination_authorization.Authorizer) !bool {
    const control = @import("source_control.zig");
    if (table.storage.engine != .local or control.legacyHandoverCheckpoint(status) == null) return false;
    var external = try @import("antfly_local_sources").serverless_external_source_schema_binding.externalBindingFromSchemaJsonAlloc(a, table.schema_json);
    defer if (external) |*value| value.deinit(a);
    if (external != null) return false;
    var sources = try std.json.parseFromSlice(std.json.Value, a, table.replication_sources_json, .{ .duplicate_field_behavior = .@"error" });
    defer sources.deinit();
    if (sources.value != .array or status.source_ordinal >= sources.value.array.items.len or
        !control.supportsLegacyHandover(sources.value.array.items[status.source_ordinal])) return false;
    var parsed = try parseReplicationSourceConfig(a, table.name, table.replication_sources_json, status.source_ordinal, authorizer);
    defer parsed.deinit(a);
    return exactCutoverIntentOwnsConfig(status, parsed, exactCutoverConfigFingerprint(table.table_id, status.source_ordinal, parsed));
}

fn exactCutoverIntentOwnsConfig(
    status: metadata_table_manager.ReplicationSourceStatusRecord,
    parsed: ParsedReplicationSourceConfig,
    config_fingerprint: [cutover_config_fingerprint_len]u8,
) bool {
    if (status.cutover_intent_id == 0 or
        status.cutover_authority_id == 0 or
        std.mem.eql(
            u8,
            &status.cutover_provider_identity,
            &empty_cutover_provider_identity,
        ))
        return false;
    var expected_slot_buffer: [postgres_identifier_max_len]u8 = undefined;
    const expected_slot_name = exactCutoverPhysicalResourceName(
        &expected_slot_buffer,
        parsed.slot_name,
        status.cutover_intent_id,
        status.cutover_authority_id,
    );
    var expected_publication_buffer: [postgres_identifier_max_len]u8 =
        undefined;
    const expected_publication_name = exactCutoverPhysicalResourceName(
        &expected_publication_buffer,
        parsed.publication_name,
        status.cutover_intent_id,
        status.cutover_authority_id,
    );
    return std.mem.eql(u8, &status.cutover_config_fingerprint, &config_fingerprint) and
        (std.mem.eql(
            u8,
            status.cutover_mode,
            cutover_mode_exported_snapshot_pending,
        ) or
            std.mem.eql(
                u8,
                status.cutover_mode,
                cutover_mode_exported_snapshot,
            )) and
        std.mem.eql(u8, status.source_kind, parsed.type_name) and
        std.mem.eql(u8, status.external_table, parsed.postgres_table) and
        std.mem.eql(u8, status.slot_name, expected_slot_name) and
        std.mem.eql(
            u8,
            status.publication_name,
            expected_publication_name,
        );
}

test "metadata exact cutover physical resource identity is authority scoped and bounded" {
    var first_buffer: [postgres_identifier_max_len]u8 = undefined;
    var retry_buffer: [postgres_identifier_max_len]u8 = undefined;
    var other_authority_buffer: [postgres_identifier_max_len]u8 = undefined;
    var other_intent_buffer: [postgres_identifier_max_len]u8 = undefined;
    const configured_name = "configured_slot_name_that_already_uses_the_full_postgresql_identifier_limit";
    const first = exactCutoverPhysicalResourceName(
        &first_buffer,
        configured_name,
        0x1020304050607080,
        0x1122334455667788,
    );
    const retry = exactCutoverPhysicalResourceName(
        &retry_buffer,
        configured_name,
        0x1020304050607080,
        0x1122334455667788,
    );
    const other_authority = exactCutoverPhysicalResourceName(
        &other_authority_buffer,
        configured_name,
        0x1020304050607080,
        0x1122334455667789,
    );
    const other_intent = exactCutoverPhysicalResourceName(
        &other_intent_buffer,
        configured_name,
        0x1020304050607081,
        0x1122334455667788,
    );

    try std.testing.expectEqual(@as(usize, postgres_identifier_max_len), first.len);
    try std.testing.expectEqualStrings(first, retry);
    try std.testing.expect(!std.mem.eql(u8, first, other_authority));
    try std.testing.expect(!std.mem.eql(u8, first, other_intent));
    try std.testing.expect(std.mem.endsWith(
        u8,
        first,
        "_af_1020304050607080_1122334455667788",
    ));
}

test "metadata exact cutover restarts a lost exported snapshot instead of resuming by offset" {
    const snapshot_status = metadata_table_manager.ReplicationSourceStatusRecord{
        .table_id = 1,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .cutover_mode = cutover_mode_exported_snapshot,
        .phase = "snapshot",
        .prepared_checkpoint = "lsn:1",
        .snapshot_offset = 512,
    };
    try std.testing.expect(exactSnapshotRequiresFreshExport(
        true,
        snapshot_status,
    ));
    try std.testing.expect(!exactSnapshotRequiresFreshExport(
        false,
        snapshot_status,
    ));

    var streaming_status = snapshot_status;
    streaming_status.phase = "streaming";
    try std.testing.expect(!exactSnapshotRequiresFreshExport(
        true,
        streaming_status,
    ));

    var pending_status = snapshot_status;
    pending_status.cutover_mode = cutover_mode_exported_snapshot_pending;
    try std.testing.expect(!exactSnapshotRequiresFreshExport(
        true,
        pending_status,
    ));
}

test "metadata exact cutover durability contract fails closed" {
    const AsyncOnlySink = struct {
        fn upsertReplicationSourceStatus(_: *@This(), _: metadata_table_manager.ReplicationSourceStatusRecord) !void {}
    };
    var sink = AsyncOnlySink{};
    try std.testing.expectError(
        error.UnsupportedDurableReplicationStatusSink,
        callClaimCutoverStatusDurable(
            null,
            &sink,
            "[]",
            0,
            .{
                .table_id = 1,
                .source_ordinal = 0,
                .source_kind = "postgres",
                .cutover_intent_id = 1,
                .cutover_authority_id = 2,
            },
        ),
    );
}

test "metadata snapshot backfill stops before apply when its work permit is revoked" {
    const alloc = std.testing.allocator;

    const State = struct {
        permit_valid: bool = true,
        query_calls: usize = 0,
        write_calls: usize = 0,
        deadline_calls: usize = 0,

        fn checkpoint(ptr: *anyopaque, _: WorkKind) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (!self.permit_valid) return error.CdcWorkLeaseLost;
        }

        fn deadline(ptr: *anyopaque) !u64 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.deadline_calls += 1;
            return std.math.maxInt(u64);
        }

        fn query(
            ptr: *anyopaque,
            inner_alloc: Allocator,
            _: []const u8,
            prepared: foreign_mod.PreparedQuery,
            _: ?u64,
            _: ?CancellationToken,
        ) !foreign_mod.QueryResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            self.query_calls += 1;
            self.permit_valid = false;
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            rows[0] = try std.json.parseFromSliceLeaky(
                std.json.Value,
                inner_alloc,
                "{\"id\":\"doc:1\",\"name\":\"alpha\"}",
                .{},
            );
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(
            _: *anyopaque,
            _: Allocator,
            _: []const u8,
            _: []const u8,
        ) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 32 };
        }

        fn discoverColumns(
            _: *anyopaque,
            inner_alloc: Allocator,
            _: []const u8,
            _: []const u8,
            _: ?u64,
        ) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 2);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            columns[1] = .{
                .name = try inner_alloc.dupe(u8, "name"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = true,
            };
            return columns;
        }

        fn prepareReplication(
            _: *anyopaque,
            inner_alloc: Allocator,
            _: []const u8,
            _: foreign_mod.ReplicationPollParams,
        ) !foreign_mod.ReplicationPrepareResult {
            return .{
                .checkpoint = try inner_alloc.dupe(u8, "lsn:0"),
                .slot_existed = false,
            };
        }

        fn batch(
            ptr: *anyopaque,
            _: Allocator,
            _: []const u8,
            _: db_mod.types.BatchRequest,
        ) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.write_calls += 1;
            return {};
        }
    };

    var state = State{};
    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = &state,
        .vtable = &.{
            .query = State.query,
            .statistics = State.statistics,
            .discover_columns = State.discoverColumns,
            .prepare_replication = State.prepareReplication,
        },
    });

    const StatusSink = struct {
        status_calls: usize = 0,

        fn upsertReplicationSourceStatus(
            self: *@This(),
            _: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            self.status_calls += 1;
        }
    };
    var status_sink = StatusSink{};
    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = .{
            .ptr = &state,
            .supports_transaction_producers = true,
            .vtable = &.{ .batch = State.batch, .commit_batch = comptime testSingleTableCommit(State.batch) },
        },
        .work_permit = .{
            .ptr = &state,
            .checkpoint_fn = State.checkpoint,
            .deadline_fn = State.deadline,
        },
    };

    try std.testing.expectError(
        error.CdcWorkLeaseLost,
        runner.runTableSource(
            &status_sink,
            .{
                .table_id = 1,
                .name = "docs",
                .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
            },
            0,
        ),
    );
    try std.testing.expectEqual(@as(usize, 1), state.query_calls);
    try std.testing.expectEqual(@as(usize, 0), state.write_calls);
    // Preparation status is allowed before the provider query. No status may
    // be published after the query revokes ownership.
    try std.testing.expectEqual(@as(usize, 1), status_sink.status_calls);
    try std.testing.expect(state.deadline_calls > 0);
}

fn replaceProgressSlice(
    alloc: Allocator,
    progress: *std.ArrayListUnmanaged(u8),
    value: []const u8,
) !void {
    try progress.ensureTotalCapacity(alloc, value.len);
    progress.clearRetainingCapacity();
    progress.appendSliceAssumeCapacity(value);
}

fn findReplicationSourceStatus(
    records: []const metadata_table_manager.ReplicationSourceStatusRecord,
    table_id: u64,
    source_ordinal: u32,
) ?metadata_table_manager.ReplicationSourceStatusRecord {
    for (records) |record| {
        if (record.table_id == table_id and record.source_ordinal == source_ordinal) return record;
    }
    return null;
}

fn testSinkHasCurrentAuthority(
    records: []const metadata_table_manager.ReplicationSourceStatusRecord,
    expected: metadata_table_manager.ReplicationSourceStatusRecord,
) bool {
    var index = records.len;
    while (index > 0) {
        index -= 1;
        const record = records[index];
        if (record.table_id != expected.table_id or
            record.source_ordinal != expected.source_ordinal)
            continue;
        return record.cutover_intent_id == expected.cutover_intent_id and
            record.cutover_authority_id == expected.cutover_authority_id and
            std.mem.eql(
                u8,
                &record.cutover_config_fingerprint,
                &expected.cutover_config_fingerprint,
            ) and
            std.mem.eql(
                u8,
                &record.cutover_provider_identity,
                &expected.cutover_provider_identity,
            ) and
            std.mem.eql(u8, record.slot_name, expected.slot_name) and
            std.mem.eql(
                u8,
                record.publication_name,
                expected.publication_name,
            );
    }
    return false;
}

fn tableHasStreamingEligibleStatus(
    records: []const metadata_table_manager.ReplicationSourceStatusRecord,
    table_id: u64,
) bool {
    for (records) |record| {
        if (record.table_id != table_id) continue;
        if (phaseAllowsStreaming(record.phase)) return true;
    }
    return false;
}

fn checkpointSlice(offset: usize) []const u8 {
    return std.fmt.bufPrint(&checkpoint_buf, "snapshot_offset:{d}", .{offset}) catch "snapshot_offset:0";
}

pub fn phaseAllowsStreaming(phase: []const u8) bool {
    return std.mem.eql(u8, phase, "snapshot_complete") or
        std.mem.eql(u8, phase, "cutover_prepared") or
        std.mem.eql(u8, phase, "streaming") or
        std.mem.eql(u8, phase, "streaming_failed");
}

fn checkpointForStreaming(record: metadata_table_manager.ReplicationSourceStatusRecord) ?[]const u8 {
    if (record.stream_checkpoint.len > 0) return record.stream_checkpoint;
    if (record.prepared_checkpoint.len > 0) return record.prepared_checkpoint;
    if (std.mem.eql(u8, record.phase, "snapshot_complete") or std.mem.eql(u8, record.phase, "cutover_prepared")) return null;
    if (record.checkpoint.len == 0) return null;
    return record.checkpoint;
}

fn parseSnapshotOffset(checkpoint: []const u8) usize {
    const prefix = "snapshot_offset:";
    if (!std.mem.startsWith(u8, checkpoint, prefix)) return 0;
    return std.fmt.parseInt(usize, checkpoint[prefix.len..], 10) catch 0;
}

fn snapshotOffsetForStatus(record: metadata_table_manager.ReplicationSourceStatusRecord) usize {
    if (record.snapshot_offset > 0) return @intCast(record.snapshot_offset);
    return parseSnapshotOffset(record.checkpoint);
}

fn deriveSnapshotOrderFieldsAlloc(
    alloc: Allocator,
    key_template: []const u8,
) ![][]u8 {
    if (key_template.len == 0) return &.{};

    if (std.mem.indexOf(u8, key_template, "{{") == null) {
        if (!isSimpleSnapshotOrderField(key_template)) return &.{};
        const fields = try alloc.alloc([]u8, 1);
        errdefer alloc.free(fields);
        fields[0] = try alloc.dupe(u8, key_template);
        return fields;
    }

    var fields = std.ArrayListUnmanaged([]u8).empty;
    errdefer {
        for (fields.items) |field| alloc.free(field);
        fields.deinit(alloc);
    }
    var cursor: usize = 0;
    while (std.mem.indexOfPos(u8, key_template, cursor, "{{")) |start| {
        const end = std.mem.indexOfPos(u8, key_template, start + 2, "}}") orelse
            return &.{};
        const field = std.mem.trim(
            u8,
            key_template[start + 2 .. end],
            &std.ascii.whitespace,
        );
        if (!isSimpleSnapshotOrderField(field)) {
            for (fields.items) |owned| alloc.free(owned);
            fields.deinit(alloc);
            return &.{};
        }
        var duplicate = false;
        for (fields.items) |existing| {
            if (std.mem.eql(u8, existing, field)) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) {
            const owned = try alloc.dupe(u8, field);
            errdefer alloc.free(owned);
            try fields.append(alloc, owned);
        }
        cursor = end + 2;
    }
    if (fields.items.len == 0 or
        std.mem.indexOfPos(u8, key_template, cursor, "}}") != null)
    {
        for (fields.items) |field| alloc.free(field);
        fields.deinit(alloc);
        return &.{};
    }
    return try fields.toOwnedSlice(alloc);
}

fn freeSnapshotOrderFieldsOwned(alloc: Allocator, fields: [][]u8) void {
    for (fields) |field| alloc.free(field);
    if (fields.len > 0) alloc.free(fields);
}

fn cloneSnapshotOrderFieldsAlloc(
    alloc: Allocator,
    fields: []const []const u8,
) ![]foreign_mod.SortField {
    if (fields.len == 0) return &.{};
    const out = try alloc.alloc(foreign_mod.SortField, fields.len);
    errdefer alloc.free(out);
    var initialized: usize = 0;
    errdefer for (out[0..initialized]) |*field| field.deinit(alloc);
    for (fields, 0..) |field, index| {
        out[index] = .{
            .field = try alloc.dupe(u8, field),
            .desc = false,
        };
        initialized += 1;
    }
    return out;
}

fn snapshotKeysetJsonForCheckpoint(checkpoint: []const u8) ?[]const u8 {
    if (!std.mem.startsWith(u8, checkpoint, snapshot_keyset_checkpoint_prefix))
        return null;
    const json = checkpoint[snapshot_keyset_checkpoint_prefix.len..];
    return if (json.len > 0) json else null;
}

fn advancingSnapshotCursorJson(
    current_cursor_json: []const u8,
    next_checkpoint: []const u8,
) ![]const u8 {
    const next_cursor_json = snapshotKeysetJsonForCheckpoint(next_checkpoint) orelse
        return error.InvalidReplicationSnapshotCursor;
    if (current_cursor_json.len > 0 and
        std.mem.eql(u8, current_cursor_json, next_cursor_json))
        return error.InvalidReplicationSnapshotCursor;
    return next_cursor_json;
}

fn snapshotKeysetCheckpointForRowAlloc(
    alloc: Allocator,
    row: std.json.Value,
    fields: []const []const u8,
) ![]u8 {
    if (fields.len == 0) return error.InvalidReplicationSnapshotCursor;
    const values = try alloc.alloc(std.json.Value, fields.len);
    defer alloc.free(values);
    for (fields, 0..) |field, index| {
        const value = try lookupRowField(row, field);
        switch (value) {
            .bool, .integer, .float, .number_string, .string => {},
            else => return error.InvalidReplicationSnapshotCursor,
        }
        values[index] = value;
    }
    const cursor_json = try std.json.Stringify.valueAlloc(alloc, values, .{});
    defer alloc.free(cursor_json);
    if (cursor_json.len == 0 or cursor_json.len > max_snapshot_keyset_json_len)
        return error.InvalidReplicationSnapshotCursor;
    return try std.fmt.allocPrint(
        alloc,
        "{s}{s}",
        .{ snapshot_keyset_checkpoint_prefix, cursor_json },
    );
}

fn snapshotFilterWithCursorAlloc(
    alloc: Allocator,
    base_filter_json: ?[]const u8,
    fields: []const []const u8,
    cursor_json: []const u8,
) ![]u8 {
    if (fields.len == 0 or cursor_json.len == 0 or
        cursor_json.len > max_snapshot_keyset_json_len)
        return error.InvalidReplicationSnapshotCursor;

    var parsed_cursor = std.json.parseFromSlice(
        []std.json.Value,
        alloc,
        cursor_json,
        .{},
    ) catch return error.InvalidReplicationSnapshotCursor;
    defer parsed_cursor.deinit();
    if (parsed_cursor.value.len != fields.len)
        return error.InvalidReplicationSnapshotCursor;
    for (parsed_cursor.value) |value| {
        switch (value) {
            .bool, .integer, .float, .number_string, .string => {},
            else => return error.InvalidReplicationSnapshotCursor,
        }
    }

    var parsed_base: ?std.json.Parsed(std.json.Value) = null;
    defer if (parsed_base) |*value| value.deinit();
    if (base_filter_json) |base| {
        parsed_base = std.json.parseFromSlice(std.json.Value, alloc, base, .{}) catch
            return error.InvalidReplicationSourceConfig;
        if (parsed_base.?.value != .object)
            return error.InvalidReplicationSourceConfig;
    }

    var writer: std.Io.Writer.Allocating = .init(alloc);
    errdefer writer.deinit();
    if (parsed_base) |base| {
        try writer.writer.writeAll("{\"conjuncts\":[");
        try std.json.Stringify.value(base.value, .{}, &writer.writer);
        try writer.writer.writeByte(',');
    }
    try writeSnapshotCursorPredicate(
        &writer.writer,
        fields,
        parsed_cursor.value,
    );
    if (parsed_base != null) try writer.writer.writeAll("]}");
    return try writer.toOwnedSlice();
}

fn writeSnapshotCursorPredicate(
    writer: *std.Io.Writer,
    fields: []const []const u8,
    values: []const std.json.Value,
) !void {
    if (fields.len == 1)
        return try writeSnapshotCursorRange(writer, fields[0], values[0]);

    try writer.writeAll("{\"disjuncts\":[");
    for (fields, 0..) |field, index| {
        if (index != 0) try writer.writeByte(',');
        if (index != 0) try writer.writeAll("{\"conjuncts\":[");
        for (fields[0..index], values[0..index], 0..) |equal_field, value, equal_index| {
            if (equal_index != 0) try writer.writeByte(',');
            try writer.writeAll("{\"term\":");
            try std.json.Stringify.value(value, .{}, writer);
            try writer.writeAll(",\"field\":");
            try std.json.Stringify.value(equal_field, .{}, writer);
            try writer.writeByte('}');
        }
        if (index != 0) try writer.writeByte(',');
        try writeSnapshotCursorRange(writer, field, values[index]);
        if (index != 0) try writer.writeAll("]}");
    }
    try writer.writeAll("]}");
}

fn writeSnapshotCursorRange(
    writer: *std.Io.Writer,
    field: []const u8,
    value: std.json.Value,
) !void {
    try writer.writeAll("{\"field\":");
    try std.json.Stringify.value(field, .{}, writer);
    try writer.writeAll(",\"min\":");
    try std.json.Stringify.value(value, .{}, writer);
    try writer.writeAll(",\"inclusive_min\":false}");
}

fn isSimpleSnapshotOrderField(field: []const u8) bool {
    if (field.len == 0) return false;
    if (!(std.ascii.isAlphabetic(field[0]) or field[0] == '_')) return false;
    for (field[1..]) |ch| {
        if (!(std.ascii.isAlphanumeric(ch) or ch == '_')) return false;
    }
    return true;
}

fn countReplicationSourcesJson(alloc: Allocator, replication_sources_json: []const u8) !usize {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, replication_sources_json, .{});
    defer parsed.deinit();
    if (parsed.value != .array) return error.InvalidReplicationSourceConfig;
    return parsed.value.array.items.len;
}

threadlocal var checkpoint_buf: [64]u8 = undefined;

fn hostNowMillis() u64 {
    var ts: std.posix.timespec = undefined;
    switch (std.posix.errno(std.posix.system.clock_gettime(.REALTIME, &ts))) {
        .SUCCESS => {},
        else => return 0,
    }
    const sec: u64 = @intCast(@max(ts.sec, 0));
    const nsec: u64 = @intCast(@max(ts.nsec, 0));
    return sec * std.time.ms_per_s + @divTrunc(nsec, std.time.ns_per_ms);
}

test "metadata replication derives stable snapshot order fields from key template" {
    const alloc = std.testing.allocator;

    const plain = try deriveSnapshotOrderFieldsAlloc(alloc, "id");
    defer freeSnapshotOrderFieldsOwned(alloc, plain);
    try std.testing.expectEqual(@as(usize, 1), plain.len);
    try std.testing.expectEqualStrings("id", plain[0]);

    const wrapped = try deriveSnapshotOrderFieldsAlloc(alloc, "{{ user_id }}");
    defer freeSnapshotOrderFieldsOwned(alloc, wrapped);
    try std.testing.expectEqual(@as(usize, 1), wrapped.len);
    try std.testing.expectEqualStrings("user_id", wrapped[0]);

    const composite = try deriveSnapshotOrderFieldsAlloc(alloc, "{{tenant_id}}:{{user_id}}");
    defer freeSnapshotOrderFieldsOwned(alloc, composite);
    try std.testing.expectEqual(@as(usize, 2), composite.len);
    try std.testing.expectEqualStrings("tenant_id", composite[0]);
    try std.testing.expectEqualStrings("user_id", composite[1]);

    const nested = try deriveSnapshotOrderFieldsAlloc(alloc, "{{profile.id}}");
    defer freeSnapshotOrderFieldsOwned(alloc, nested);
    try std.testing.expectEqual(@as(usize, 0), nested.len);
}

test "metadata replication keyset filter composes lexicographic cursor with source filter" {
    const alloc = std.testing.allocator;
    const fields = [_][]const u8{ "tenant_id", "user_id" };
    const filter_json = try snapshotFilterWithCursorAlloc(
        alloc,
        "{\"term\":\"active\",\"field\":\"status\"}",
        &fields,
        "[\"tenant-a\",42]",
    );
    defer alloc.free(filter_json);

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, filter_json, .{});
    defer parsed.deinit();
    try std.testing.expect(parsed.value == .object);
    try std.testing.expect(parsed.value.object.get("conjuncts") != null);
    try std.testing.expect(std.mem.indexOf(u8, filter_json, "\"inclusive_min\":false") != null);
    try std.testing.expect(std.mem.indexOf(u8, filter_json, "\"tenant_id\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, filter_json, "\"user_id\"") != null);
}

test "metadata replication keyset cursor must advance before applying a page" {
    try std.testing.expectEqualStrings(
        "[\"doc:2\"]",
        try advancingSnapshotCursorJson(
            "[\"doc:1\"]",
            "snapshot_keyset:[\"doc:2\"]",
        ),
    );
    try std.testing.expectError(
        error.InvalidReplicationSnapshotCursor,
        advancingSnapshotCursorJson(
            "[\"doc:2\"]",
            "snapshot_keyset:[\"doc:2\"]",
        ),
    );
}

test "metadata replication backfill applies postgres snapshot rows through bound write source" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-backfill";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        const Parent = @This();

        var prepare_calls: usize = 0;
        var last_prepare_slot_name: ?[]u8 = null;
        var last_prepare_publication_name: ?[]u8 = null;
        var saw_order_by_id: bool = false;
        var snapshot_begin_calls: usize = 0;
        var snapshot_query_calls: usize = 0;

        const SnapshotSession = struct {
            fn destroy(ptr: *anyopaque, inner_alloc: Allocator) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                inner_alloc.destroy(self);
            }

            fn query(_: *anyopaque, inner_alloc: Allocator, prepared: foreign_mod.PreparedQuery, _: ?u64) !foreign_mod.QueryResult {
                var owned = prepared;
                defer owned.deinit(inner_alloc);
                Parent.snapshot_query_calls += 1;
                Parent.saw_order_by_id = std.mem.indexOf(u8, owned.sql_text, "ORDER BY \"id\" ASC") != null;

                const limit = parseSqlSuffixUsize(owned.sql_text, " LIMIT ") orelse 0;
                const offset = testSnapshotDocOffset(owned);

                const all_rows = [_][]const u8{
                    "{\"id\":\"doc:1\",\"name\":\"alpha\"}",
                    "{\"id\":\"doc:2\",\"name\":\"beta\"}",
                };
                if (offset >= all_rows.len) return .{ .rows = &.{}, .total = all_rows.len };

                const count = @min(limit, all_rows.len - offset);
                const rows = try inner_alloc.alloc(std.json.Value, count);
                for (0..count) |i| {
                    rows[i] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, all_rows[offset + i], .{});
                }
                return .{ .rows = rows, .total = all_rows.len };
            }
        };

        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            saw_order_by_id = std.mem.indexOf(u8, owned.sql_text, "ORDER BY \"id\" ASC") != null;

            const limit = parseSqlSuffixUsize(owned.sql_text, " LIMIT ") orelse 0;
            const offset = parseSqlSuffixUsize(owned.sql_text, " OFFSET ") orelse 0;

            const all_rows = [_][]const u8{
                "{\"id\":\"doc:1\",\"name\":\"alpha\"}",
                "{\"id\":\"doc:2\",\"name\":\"beta\"}",
            };
            if (offset >= all_rows.len) return .{ .rows = &.{}, .total = all_rows.len };

            const count = @min(limit, all_rows.len - offset);
            const rows = try inner_alloc.alloc(std.json.Value, count);
            for (0..count) |i| {
                rows[i] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, all_rows[offset + i], .{});
            }
            return .{ .rows = rows, .total = all_rows.len };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 64 };
        }

        fn beginSnapshotQuery(_: *anyopaque, inner_alloc: Allocator, _: []const u8) !foreign_mod.PostgresQueryExecutor.SnapshotQuery {
            Parent.snapshot_begin_calls += 1;
            const session = try inner_alloc.create(SnapshotSession);
            session.* = .{};
            return .{
                .ptr = session,
                .vtable = &.{
                    .deinit = SnapshotSession.destroy,
                    .query = SnapshotSession.query,
                },
            };
        }

        fn prepareReplication(_: *anyopaque, inner_alloc: Allocator, _: []const u8, params: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPrepareResult {
            prepare_calls += 1;
            if (last_prepare_slot_name) |slot_name| inner_alloc.free(slot_name);
            if (last_prepare_publication_name) |publication_name| inner_alloc.free(publication_name);
            last_prepare_slot_name = if (params.slot_name) |slot_name| try inner_alloc.dupe(u8, slot_name) else null;
            last_prepare_publication_name = if (params.publication_name) |publication_name| try inner_alloc.dupe(u8, publication_name) else null;
            return .{ .checkpoint = try inner_alloc.dupe(u8, "lsn:prepared") };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 2);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            columns[1] = .{
                .name = try inner_alloc.dupe(u8, "name"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };
    FakeExecutor.prepare_calls = 0;
    FakeExecutor.last_prepare_slot_name = null;
    FakeExecutor.last_prepare_publication_name = null;
    FakeExecutor.saw_order_by_id = false;
    FakeExecutor.snapshot_begin_calls = 0;
    FakeExecutor.snapshot_query_calls = 0;
    defer {
        if (FakeExecutor.last_prepare_slot_name) |slot_name| alloc.free(slot_name);
        if (FakeExecutor.last_prepare_publication_name) |publication_name| alloc.free(publication_name);
    }

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
            .begin_snapshot_query = FakeExecutor.beginSnapshotQuery,
            .prepare_replication = FakeExecutor.prepareReplication,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const StatusSink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }

        pub fn replicationSourceAuthorityCurrent(
            self: *@This(),
            _: []const u8,
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            if (!testSinkHasCurrentAuthority(self.records.items, expected))
                return error.ReplicationCutoverAuthorityLost;
        }
    };

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();

    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
        .batch_size = 1,
        .quantum_deadline_ns = 0,
    };

    const table = metadata_table_manager.TableRecord{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
    };
    const first_quantum = try runner.runTableSource(&status_sink, table, 0);
    try std.testing.expectEqual(@as(usize, 1), first_quantum.rows_applied);
    try std.testing.expectEqual(@as(usize, 1), first_quantum.final_offset);
    try std.testing.expect(!first_quantum.snapshot_complete);
    try std.testing.expectEqualStrings(
        "snapshot",
        status_sink.records.items[status_sink.records.items.len - 1].phase,
    );

    runner.quantum_deadline_ns = null;
    const resume_status =
        status_sink.records.items[status_sink.records.items.len - 1];
    const summary = try runner.runTableSourceFromStatus(
        &status_sink,
        table,
        0,
        1,
        resume_status,
    );

    try std.testing.expectEqual(@as(usize, 1), summary.rows_applied);
    try std.testing.expectEqual(@as(usize, 1), summary.batches_applied);
    try std.testing.expectEqual(@as(usize, 2), summary.final_offset);
    try std.testing.expect(summary.snapshot_complete);
    try std.testing.expect(status_sink.records.items.len >= 3);
    try std.testing.expectEqualStrings("cutover_prepared", status_sink.records.items[status_sink.records.items.len - 1].phase);
    try std.testing.expectEqualStrings("snapshot_keyset:[\"doc:2\"]", status_sink.records.items[status_sink.records.items.len - 1].checkpoint);
    try std.testing.expectEqual(@as(u64, 2), status_sink.records.items[status_sink.records.items.len - 1].snapshot_offset);
    try std.testing.expectEqualStrings("lsn:prepared", status_sink.records.items[status_sink.records.items.len - 1].prepared_checkpoint);
    try std.testing.expectEqualStrings("slot_first", status_sink.records.items[status_sink.records.items.len - 1].cutover_mode);
    try std.testing.expectEqualStrings("antfly_postgres_users_docs", status_sink.records.items[status_sink.records.items.len - 1].slot_name);
    try std.testing.expectEqualStrings("antfly_pub_postgres_users_docs", status_sink.records.items[status_sink.records.items.len - 1].publication_name);
    try std.testing.expect(status_sink.records.items[status_sink.records.items.len - 1].updated_at_ms > 0);
    try std.testing.expectEqual(@as(usize, 1), FakeExecutor.prepare_calls);
    try std.testing.expectEqual(@as(usize, 2), FakeExecutor.snapshot_begin_calls);
    try std.testing.expectEqual(@as(usize, 3), FakeExecutor.snapshot_query_calls);
    try std.testing.expect(FakeExecutor.saw_order_by_id);
    try std.testing.expectEqualStrings("antfly_postgres_users_docs", FakeExecutor.last_prepare_slot_name.?);
    try std.testing.expectEqualStrings("antfly_pub_postgres_users_docs", FakeExecutor.last_prepare_publication_name.?);

    var result_one = (try db.lookup(alloc, "doc:1", .{})).?;
    defer result_one.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, result_one.json, "\"alpha\"") != null);

    var result_two = (try db.lookup(alloc, "doc:2", .{})).?;
    defer result_two.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, result_two.json, "\"beta\"") != null);
}

test "metadata replication backfill prefers prepared exact cutover snapshot when supported" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-prepared-snapshot";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{
        .identity_namespace = .{ .table_id = 11, .shard_id = 1, .range_id = 1 },
        .online_source_authority = .native,
    });
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        const Parent = @This();

        var prepare_calls: usize = 0;
        var exact_cutover_calls: usize = 0;
        var snapshot_query_calls: usize = 0;

        const SnapshotSession = struct {
            fn destroy(ptr: *anyopaque, inner_alloc: Allocator) void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                inner_alloc.destroy(self);
            }

            fn query(_: *anyopaque, inner_alloc: Allocator, prepared: foreign_mod.PreparedQuery, _: ?u64) !foreign_mod.QueryResult {
                var owned = prepared;
                defer owned.deinit(inner_alloc);
                Parent.snapshot_query_calls += 1;

                const limit = parseSqlSuffixUsize(owned.sql_text, " LIMIT ") orelse 0;
                const offset = testSnapshotDocOffset(owned);
                const all_rows = [_][]const u8{
                    "{\"id\":\"doc:1\",\"name\":\"alpha\"}",
                    "{\"id\":\"doc:2\",\"name\":\"beta\"}",
                };
                if (offset >= all_rows.len) return .{ .rows = &.{}, .total = all_rows.len };
                const count = @min(limit, all_rows.len - offset);
                const rows = try inner_alloc.alloc(std.json.Value, count);
                for (0..count) |i| {
                    rows[i] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, all_rows[offset + i], .{});
                }
                return .{ .rows = rows, .total = all_rows.len };
            }
        };

        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            return .{ .rows = &.{}, .total = 0 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 64 };
        }

        fn beginPreparedReplicationSnapshot(
            _: *anyopaque,
            inner_alloc: Allocator,
            _: []const u8,
            params: foreign_mod.ReplicationPollParams,
            execution_deadline_ns: u64,
        ) !foreign_mod.PostgresQueryExecutor.PreparedReplicationSnapshot {
            if (platform_time.monotonicNs() >= execution_deadline_ns) return error.Timeout;
            Parent.exact_cutover_calls += 1;
            if (params.exact_cutover_intent) |intent| {
                try intent.persist(@as([cutover_config_fingerprint_len]u8, @splat(0x7a)));
                if (params.retired_slot_name != null) try intent.retirementComplete();
            }
            const session = try inner_alloc.create(SnapshotSession);
            session.* = .{};
            return .{
                .checkpoint = try inner_alloc.dupe(u8, "lsn:exact"),
                .snapshot_query = .{
                    .ptr = session,
                    .vtable = &.{
                        .deinit = SnapshotSession.destroy,
                        .query = SnapshotSession.query,
                    },
                },
            };
        }

        fn prepareReplication(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPrepareResult {
            Parent.prepare_calls += 1;
            return .{ .checkpoint = try inner_alloc.dupe(u8, "lsn:fallback") };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };
    FakeExecutor.prepare_calls = 0;
    FakeExecutor.exact_cutover_calls = 0;
    FakeExecutor.snapshot_query_calls = 0;

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
            .begin_prepared_replication_snapshot = FakeExecutor.beginPreparedReplicationSnapshot,
            .prepare_replication = FakeExecutor.prepareReplication,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const StatusSink = struct {
        alloc: Allocator,
        fail_retirement: bool = false,
        retirement_attempts: usize = 0,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }

        pub fn publishNativeReplicationBootstrapDurable(
            self: *@This(),
            _: metadata_table_manager.TableRecord,
            record: metadata_table_manager.ReplicationSourceStatusRecord,
            _: ?[32]u8,
            _: []const u8,
            _: WorkContext,
        ) !void {
            try std.testing.expect(@import("source_control.zig").isNativeBootstrapPhase(record.phase));
            if (std.mem.eql(u8, record.phase, @import("source_control.zig").native_bootstrap_preparing_phase)) {
                try std.testing.expectEqualStrings("", record.prepared_checkpoint);
            } else try std.testing.expectEqualStrings("lsn:exact", record.prepared_checkpoint);
            try self.upsertReplicationSourceStatus(record);
        }

        pub fn claimReplicationSourceCutoverDurable(
            self: *@This(),
            _: []const u8,
            _: u64,
            record: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            try self.upsertReplicationSourceStatus(record);
        }

        pub fn replicationSourceAuthorityCurrent(
            self: *@This(),
            _: []const u8,
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            if (!testSinkHasCurrentAuthority(self.records.items, expected))
                return error.ReplicationCutoverAuthorityLost;
        }

        pub fn completeReplicationSourceCutoverRetirementDurable(
            self: *@This(),
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            var completed = expected;
            completed.retired_cutover_authority_id = 0;
            completed.retired_slot_name = "";
            completed.retired_publication_name = "";
            try self.upsertReplicationSourceStatus(completed);
        }
    };

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();

    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
        .batch_size = 2,
        .protected_native_bootstrap = true,
    };

    const native_table: metadata_table_manager.TableRecord = .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\",\"on_update\":[{\"op\":\"$set\",\"path\":\"source\",\"value\":\"snapshot\"}]}]",
    };

    const Interrupt = struct {
        fn reach(_: *anyopaque, event: ReplicationLifecycleEvent) !void {
            if (event.phase == .provider_prepared) return error.TestSnapshotExportLost;
        }
    };
    runner.lifecycle_hook = .{ .ptr = &status_sink, .reach_fn = Interrupt.reach };
    try std.testing.expectError(error.TestSnapshotExportLost, runner.runTableSource(&status_sink, native_table, 0));
    runner.lifecycle_hook = null;
    const interrupted_native = status_sink.records.items[status_sink.records.items.len - 1];
    const resumed_index = status_sink.records.items.len;
    try std.testing.expectEqual(@as(usize, 0), FakeExecutor.snapshot_query_calls);
    _ = try runner.runTableSourceFromStatus(&status_sink, native_table, 0, 0, interrupted_native);
    try std.testing.expectEqual(@as(usize, 2), FakeExecutor.exact_cutover_calls);
    try std.testing.expectEqual(@as(usize, 0), FakeExecutor.prepare_calls);
    try std.testing.expectEqual(@as(usize, 1), FakeExecutor.snapshot_query_calls);
    try std.testing.expectEqualStrings("lsn:exact", status_sink.records.items[status_sink.records.items.len - 1].prepared_checkpoint);
    try std.testing.expectEqualStrings("exported_snapshot", status_sink.records.items[status_sink.records.items.len - 1].cutover_mode);
    const final_status = status_sink.records.items[status_sink.records.items.len - 1];
    const control = @import("source_control.zig");
    try std.testing.expectEqualStrings(control.native_bootstrap_prepared_phase, final_status.phase);
    try std.testing.expectEqualStrings(control.native_bootstrap_snapshot_phase, status_sink.records.items[resumed_index + 2].phase);
    try std.testing.expectEqual(@as(u64, 0), status_sink.records.items[resumed_index + 2].snapshot_offset);
    try std.testing.expectEqualStrings(control.native_bootstrap_applying_phase, status_sink.records.items[resumed_index + 3].phase);
    try std.testing.expectEqual(@as(u64, 0), status_sink.records.items[resumed_index + 3].snapshot_offset);
    try std.testing.expect(status_sink.records.items[resumed_index + 3].pending_snapshot_page.?.final);
    try std.testing.expectEqual(@as(u64, 2), final_status.snapshot_offset);
    var first = (try db.lookup(alloc, "doc:1", .{})) orelse return error.TestUnexpectedResult;
    defer first.deinit(alloc);
    var second = (try db.lookup(alloc, "doc:2", .{})) orelse return error.TestUnexpectedResult;
    defer second.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, first.json, "\"source\":\"snapshot\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, second.json, "\"source\":\"snapshot\"") != null);
    runner.protected_native_bootstrap = false;
    runner.batch_size = 1;
    try std.testing.expect(final_status.cutover_intent_id != 0);
    try std.testing.expect(final_status.cutover_authority_id != interrupted_native.cutover_authority_id);
    try std.testing.expect(!std.mem.eql(
        u8,
        &final_status.cutover_provider_identity,
        &empty_cutover_provider_identity,
    ));
    try std.testing.expect(!std.mem.eql(
        u8,
        final_status.slot_name,
        "antfly_postgres_users_docs",
    ));
    try std.testing.expect(final_status.slot_name.len <= postgres_identifier_max_len);
    try std.testing.expect(std.mem.indexOf(u8, final_status.slot_name, "_af_") != null);

    const Lake = struct {
        fn retire(raw: *anyopaque, _: Allocator, request: ExternalStreamDestination.Request) !void {
            const sink: *StatusSink = @ptrCast(@alignCast(raw));
            const current = sink.records.items[sink.records.items.len - 1];
            try std.testing.expectEqual(current.retired_cutover_authority_id, request.cutover.retired_cutover_authority_id);
            try std.testing.expect(request.cutover.retired_cutover_authority_id != 0);
            sink.retirement_attempts += 1;
            if (sink.fail_retirement) return error.TestRetirementUnavailable;
        }

        fn page(_: *anyopaque, _: Allocator, request: ExternalStreamDestination.Request) ![32]u8 {
            const rows = request.snapshot_rows.?;
            try std.testing.expectEqual(@as(usize, 1), rows.len);
            return @splat(if (std.mem.eql(u8, rows[0].object.get("id").?.string, "doc:1")) 1 else 2);
        }
        fn stage(raw: *anyopaque, _: Allocator, request: ExternalStreamDestination.Request) !void {
            const sink: *StatusSink = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("snapshot", sink.records.items[sink.records.items.len - 1].phase);
            try std.testing.expectEqualSlices([32]u8, &.{ @splat(1), @splat(2) }, request.snapshot_chunks.?);
        }
        fn apply(_: *anyopaque, _: Allocator, _: ExternalStreamDestination.Request) !ExternalStreamDestination.Outcome {
            return error.UnexpectedBootstrapReplay;
        }
        fn observe(raw: *anyopaque, _: Allocator, request: ExternalStreamDestination.Request) !bool {
            const sink: *StatusSink = @ptrCast(@alignCast(raw));
            const pending = sink.records.items[sink.records.items.len - 1];
            try std.testing.expectEqualStrings(iceberg_snapshot_publish_pending, pending.phase);
            try std.testing.expectEqualStrings("lsn:exact", request.checkpoint);
            try std.testing.expect(request.snapshot_rows == null);
            return true;
        }
    };
    runner.external_destination = .{ .ptr = &status_sink, .apply = Lake.apply, .bootstrap_committed = Lake.observe, .stage_bootstrap = Lake.stage, .stage_snapshot_page = Lake.page, .retire_bootstrap = Lake.retire };
    const lake_table: metadata_table_manager.TableRecord = .{
        .table_id = 12,
        .name = "lake",
        .schema_json =
        \\{"base_source":{"kind":"external","table_id":"lake","uri":"file:///lake","format":"iceberg","write_policy":"iceberg_writer","catalog":{"type":"managed"},"row_identity":{"key_columns":["id"]}}}
        ,
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
    };
    const captured = try runner.runTableSource(&status_sink, lake_table, 0);
    try std.testing.expect(captured.snapshot_complete);
    try std.testing.expectEqual(@as(usize, 2), captured.rows_applied);
    try std.testing.expectEqualStrings("cutover_prepared", status_sink.records.items[status_sink.records.items.len - 1].phase);
    var interrupted = status_sink.records.items[status_sink.records.items.len - 1];
    interrupted.phase = "failed";
    interrupted.checkpoint = "snapshot_offset:0";
    interrupted.prepared_checkpoint = "";
    interrupted.snapshot_offset = 0;
    const predecessor = interrupted.cutover_authority_id;
    status_sink.fail_retirement = true;
    try std.testing.expectError(error.TestRetirementUnavailable, runner.runTableSourceFromStatus(&status_sink, lake_table, 0, 0, interrupted));
    const pending = status_sink.records.items[status_sink.records.items.len - 1];
    try std.testing.expectEqual(predecessor, pending.retired_cutover_authority_id);
    status_sink.fail_retirement = false;
    const resumed = try runner.runTableSourceFromStatus(&status_sink, lake_table, 0, 0, pending);
    try std.testing.expect(resumed.snapshot_complete);
    try std.testing.expectEqual(@as(usize, 2), status_sink.retirement_attempts);
    try std.testing.expectEqual(@as(u64, 0), status_sink.records.items[status_sink.records.items.len - 1].retired_cutover_authority_id);
}

test "metadata replication backfill applies configured update transforms" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-backfill-transforms";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            errdefer inner_alloc.free(rows);
            var parsed = try std.json.parseFromSlice(std.json.Value, inner_alloc, "{\"id\":\"doc:7\",\"user_name\":\"Alice\",\"score\":10,\"profile\":{\"city\":\"sf\"}}", .{});
            defer parsed.deinit();
            rows[0] = try cloneJsonValueAllocLocal(inner_alloc, parsed.value);
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 64 };
        }

        fn prepareReplication(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPrepareResult {
            return .{ .checkpoint = try inner_alloc.dupe(u8, "lsn:prepared") };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .prepare_replication = FakeExecutor.prepareReplication,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);
    const StatusSink = struct {
        fn upsertReplicationSourceStatus(_: *@This(), _: metadata_table_manager.ReplicationSourceStatusRecord) !void {}
    };
    var status_sink = StatusSink{};

    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
        .batch_size = 8,
    };

    const summary = try runner.runTableSource(&status_sink, .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\",\"on_update\":[{\"op\":\"$set\",\"path\":\"name\",\"value\":\"{{user_name}}\"},{\"op\":\"$min\",\"path\":\"score\",\"value\":4},{\"op\":\"$merge\",\"value\":\"{{profile}}\"}]}]",
    }, 0);

    try std.testing.expectEqual(@as(usize, 1), summary.rows_applied);
    var result = (try db.lookup(alloc, "doc:7", .{})).?;
    defer result.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"name\":\"Alice\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"city\":\"sf\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"score\":4") != null);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"user_name\"") == null);
}

// Regression test for the snapshot/embedding deadlock: a table with both
// Postgres CDC and an embeddings index used to hang forever on its first
// snapshot. The snapshot backfill opens a bulk-ingest window around the
// whole batch loop and applied each batch at `.full_index`, which waits for
// the dense embedding worker; but the dense replay session that worker
// needs is admission-gated against that very same open bulk-ingest window
// (see `dense_publication_admission.zig`), so it could never become ready
// while the window stayed open, and the window never closed because the
// snapshot loop was still blocked waiting on it. `runTableSource` applying
// at `cdc_snapshot_window_sync_level` (`.write`) instead means this test
// returns promptly instead of hanging (or, before this fix, timing out
// after `default_visibility_wait_timeout_ms`); embeddings then materialize
// once `runUntilIdle` drains the now-unblocked worker after the window has
// closed.
test "metadata replication snapshot backfill completes for a table with an embeddings index" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-backfill-embeddings";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var deterministic = db_embedder.DeterministicDenseEmbedder{};
    var db = try db_mod.DB.open(alloc, path, .{
        .enrichment = .{ .dense_embedder = deterministic.interface() },
    });
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    try db.addIndex(.{
        .name = "semantic",
        .kind = .dense_vector,
        .config_json =
        \\{"field":"embedding","dims":3,"generator":{"kind":"dense_embedding","source_field":"body","embedding_name":"semantic"}}
        ,
    });

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            errdefer inner_alloc.free(rows);
            var parsed = try std.json.parseFromSlice(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"body\":\"hello world\"}", .{});
            defer parsed.deinit();
            rows[0] = try cloneJsonValueAllocLocal(inner_alloc, parsed.value);
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 64 };
        }

        fn prepareReplication(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPrepareResult {
            return .{ .checkpoint = try inner_alloc.dupe(u8, "lsn:prepared") };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .prepare_replication = FakeExecutor.prepareReplication,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);
    const StatusSink = struct {
        fn upsertReplicationSourceStatus(_: *@This(), _: metadata_table_manager.ReplicationSourceStatusRecord) !void {}
    };
    var status_sink = StatusSink{};

    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
        .batch_size = 8,
    };

    // Before the fix this call hangs (or times out after
    // `default_visibility_wait_timeout_ms`, five minutes) instead of
    // returning.
    const summary = try runner.runTableSource(&status_sink, .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
    }, 0);

    try std.testing.expectEqual(@as(usize, 1), summary.rows_applied);
    try std.testing.expect(summary.snapshot_complete);

    // The document is written and visible immediately; the dense embedder
    // catches up asynchronously once the bulk-ingest window has closed.
    // `waitForCurrentSyncLevel(.full_index)` exercises exactly the wait that
    // used to deadlock inside the window (admission-gated against it, see
    // `dense_publication_admission.zig`); it now succeeds because the
    // window is already closed by the time `runTableSource` returns above.
    try db.runUntilIdle();
    try db.waitForCurrentSyncLevel(.full_index);
    var result = (try db.lookup(alloc, "doc:1", .{})).?;
    defer result.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, result.json, "\"body\":\"hello world\"") != null);
}

test "metadata replication backfill routes matching snapshot rows to target tables" {
    const alloc = std.testing.allocator;

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            const rows = try inner_alloc.alloc(std.json.Value, 2);
            rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"r-1\",\"name\":\"Alice\",\"tier\":\"premium\"}", .{});
            rows[1] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"r-2\",\"name\":\"Bob\",\"tier\":\"free\"}", .{});
            return .{ .rows = rows, .total = 2 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 64 };
        }

        fn prepareReplication(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPrepareResult {
            return .{ .checkpoint = try inner_alloc.dupe(u8, "lsn:prepared") };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    const CaptureWriteSource = struct {
        const CapturedCall = struct {
            table_name: []u8,
            key: []u8,
            op_paths: [][]u8 = &.{},
        };

        alloc: Allocator,
        calls: std.ArrayListUnmanaged(CapturedCall) = .empty,
        begun_tables: std.ArrayListUnmanaged([]u8) = .empty,
        finished_tables: std.ArrayListUnmanaged([]u8) = .empty,
        aborted_tables: std.ArrayListUnmanaged([]u8) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.calls.items) |call| {
                self.alloc.free(call.table_name);
                self.alloc.free(call.key);
                for (call.op_paths) |path| self.alloc.free(path);
                if (call.op_paths.len > 0) self.alloc.free(call.op_paths);
            }
            self.calls.deinit(self.alloc);
            for (self.begun_tables.items) |table_name| self.alloc.free(table_name);
            self.begun_tables.deinit(self.alloc);
            for (self.finished_tables.items) |table_name| self.alloc.free(table_name);
            self.finished_tables.deinit(self.alloc);
            for (self.aborted_tables.items) |table_name| self.alloc.free(table_name);
            self.aborted_tables.deinit(self.alloc);
        }

        fn source(self: *@This()) table_writes_api.TableWriteSource {
            return .{
                .ptr = self,
                .supports_transaction_producers = true,
                .vtable = &.{
                    .batch = batch,
                    .commit_batch = comptime testSingleTableCommit(batch),
                    .begin_bulk_ingest = beginBulkIngest,
                    .finish_bulk_ingest = finishBulkIngest,
                    .abort_bulk_ingest = abortBulkIngest,
                },
            };
        }

        fn batch(ptr: *anyopaque, _: Allocator, table_name: []const u8, req: db_mod.types.BatchRequest) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            for (req.transforms) |doc_transform| {
                const op_paths = try self.alloc.alloc([]u8, doc_transform.operations.len);
                var initialized: usize = 0;
                errdefer {
                    for (op_paths[0..initialized]) |path| self.alloc.free(path);
                    self.alloc.free(op_paths);
                }
                for (doc_transform.operations) |op| {
                    op_paths[initialized] = try self.alloc.dupe(u8, op.path);
                    initialized += 1;
                }
                try self.calls.append(self.alloc, .{
                    .table_name = try self.alloc.dupe(u8, table_name),
                    .key = try self.alloc.dupe(u8, doc_transform.key),
                    .op_paths = op_paths,
                });
            }
            return {};
        }

        fn beginBulkIngest(ptr: *anyopaque, _: Allocator, table_name: []const u8) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.begun_tables.append(self.alloc, try self.alloc.dupe(u8, table_name));
            return {};
        }

        fn finishBulkIngest(
            ptr: *anyopaque,
            _: Allocator,
            table_name: []const u8,
            options: backend_types.BulkIngestFinishOptions,
        ) !?void {
            try std.testing.expect(!options.compact);
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try self.finished_tables.append(self.alloc, try self.alloc.dupe(u8, table_name));
            return {};
        }

        fn abortBulkIngest(ptr: *anyopaque, table_name: []const u8) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.aborted_tables.append(self.alloc, self.alloc.dupe(u8, table_name) catch return) catch return;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .prepare_replication = FakeExecutor.prepareReplication,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    var capture = CaptureWriteSource{ .alloc = alloc };
    defer capture.deinit();

    const StatusSink = struct {
        fn upsertReplicationSourceStatus(_: *@This(), _: metadata_table_manager.ReplicationSourceStatusRecord) !void {}
    };
    var status_sink = StatusSink{};

    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = capture.source(),
        .batch_size = 8,
    };

    const summary = try runner.runTableSource(&status_sink, .{
        .table_id = 11,
        .name = "cdc_routes_router",
        .replication_sources_json =
        \\[{
        \\  "type":"postgres",
        \\  "dsn":"postgres://db",
        \\  "postgres_table":"users",
        \\  "key_template":"id",
        \\  "_antfly_destination_authorization_v1":{"principal":"service:auth-disabled","signature":"auth-disabled","destinations":["premium_users","free_users"]},
        \\  "routes":[
        \\    {
        \\      "target_table":"premium_users",
        \\      "where":{"term":"premium","field":"tier"},
        \\      "on_update":[{"op":"$set","path":"name","value":"{{name}}"}]
        \\    },
        \\    {
        \\      "target_table":"free_users",
        \\      "where":{"term":"free","field":"tier"}
        \\    }
        \\  ]
        \\}]
        ,
    }, 0);

    try std.testing.expectEqual(@as(usize, 2), summary.rows_applied);
    try std.testing.expectEqual(@as(usize, 2), capture.calls.items.len);
    try std.testing.expectEqualStrings("premium_users", capture.calls.items[0].table_name);
    try std.testing.expectEqualStrings("r-1", capture.calls.items[0].key);
    try std.testing.expectEqual(@as(usize, 1), capture.calls.items[0].op_paths.len);
    try std.testing.expectEqualStrings("name", capture.calls.items[0].op_paths[0]);
    try std.testing.expectEqualStrings("free_users", capture.calls.items[1].table_name);
    try std.testing.expectEqualStrings("r-2", capture.calls.items[1].key);
    try std.testing.expectEqual(@as(usize, 2), capture.begun_tables.items.len);
    try std.testing.expectEqualStrings("premium_users", capture.begun_tables.items[0]);
    try std.testing.expectEqualStrings("free_users", capture.begun_tables.items[1]);
    try std.testing.expectEqual(@as(usize, 2), capture.finished_tables.items.len);
    try std.testing.expectEqualStrings("premium_users", capture.finished_tables.items[0]);
    try std.testing.expectEqualStrings("free_users", capture.finished_tables.items[1]);
    try std.testing.expectEqual(@as(usize, 0), capture.aborted_tables.items.len);
}

test "metadata replication source parser derives slot and publication names like Go" {
    const alloc = std.testing.allocator;

    var parsed = try parseReplicationSourceConfig(
        alloc,
        "docs",
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"Users-Prod\",\"key_template\":\"id\"}]",
        0,
        null,
    );
    defer parsed.deinit(alloc);

    try std.testing.expectEqualStrings("antfly_postgres_users_prod", parsed.slot_name);
    try std.testing.expectEqualStrings("antfly_pub_postgres_users_prod", parsed.publication_name);
    try std.testing.expect(!parsed.has_delete_transforms);
    // No `on_delete` configured: CDC mirrors the source table, so a deleted
    // source row deletes the document by default.
    try std.testing.expect(parsed.delete_document_on_delete);
}

test "metadata replication source parser preserves explicit slot and publication names" {
    const alloc = std.testing.allocator;

    var parsed = try parseReplicationSourceConfig(
        alloc,
        "docs",
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"slot_name\":\"custom_slot\",\"publication_name\":\"custom_pub\",\"on_delete\":[{\"op\":\"$unset\",\"path\":\"name\"}]}]",
        0,
        null,
    );
    defer parsed.deinit(alloc);

    try std.testing.expectEqualStrings("custom_slot", parsed.slot_name);
    try std.testing.expectEqualStrings("custom_pub", parsed.publication_name);
    try std.testing.expect(parsed.has_delete_transforms);
    try std.testing.expect(!parsed.delete_document_on_delete);
}

test "metadata replication source parser keeps the scoped unset default when on_update is configured without on_delete" {
    const alloc = std.testing.allocator;

    // Several PostgreSQL tables commonly feed one Antfly table, each scoped
    // to its own fields with `on_update`. Defaulting an unconfigured
    // `on_delete` to `$delete_document` here would delete the whole
    // document -- including fields owned by the other sources -- whenever
    // just one contributing source's row is deleted. The default must stay
    // scoped to this source's own fields (deriving `$unset` from
    // `on_update`) exactly as before this source also configures
    // `on_delete`.
    var parsed = try parseReplicationSourceConfig(
        alloc,
        "docs",
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"scores\",\"key_template\":\"user_id\",\"on_update\":[{\"op\":\"$set\",\"path\":\"score\",\"value\":\"{{score}}\"}]}]",
        0,
        null,
    );
    defer parsed.deinit(alloc);

    try std.testing.expect(parsed.has_update_transforms);
    try std.testing.expect(!parsed.has_delete_transforms);
    try std.testing.expect(!parsed.delete_document_on_delete);
}

test "metadata exact cutover config ownership survives credential rotation" {
    const alloc = std.testing.allocator;
    var before = try parseReplicationSourceConfig(
        alloc,
        "docs",
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://alice:old-secret@db/app\",\"postgres_table\":\"users\",\"slot_name\":\"custom_slot\",\"publication_name\":\"custom_pub\"}]",
        0,
        null,
    );
    defer before.deinit(alloc);
    var after = try parseReplicationSourceConfig(
        alloc,
        "docs",
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://alice:new-secret@db/app\",\"postgres_table\":\"users\",\"slot_name\":\"custom_slot\",\"publication_name\":\"custom_pub\"}]",
        0,
        null,
    );
    defer after.deinit(alloc);

    try std.testing.expect(!std.mem.eql(u8, before.dsn, after.dsn));
    const before_fingerprint = exactCutoverConfigFingerprint(41, 2, before);
    const after_fingerprint = exactCutoverConfigFingerprint(41, 2, after);
    try std.testing.expectEqualSlices(u8, &before_fingerprint, &after_fingerprint);
}

test "metadata replication source parser accepts null optional fields" {
    const alloc = std.testing.allocator;
    var parsed = try parseReplicationSourceConfig(
        alloc,
        "docs",
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":null,\"slot_name\":null,\"publication_name\":null,\"on_update\":null,\"on_delete\":null,\"publication_filter\":null,\"routes\":null}]",
        0,
        null,
    );
    defer parsed.deinit(alloc);

    try std.testing.expectEqualStrings("", parsed.key_template);
    try std.testing.expectEqualStrings("antfly_postgres_users_docs", parsed.slot_name);
    try std.testing.expectEqualStrings("antfly_pub_postgres_users_docs", parsed.publication_name);
    try std.testing.expect(parsed.on_update_json == null);
    try std.testing.expect(parsed.on_delete_json == null);
    try std.testing.expect(parsed.publication_filter_json == null);
    try std.testing.expectEqual(@as(usize, 0), parsed.routes.len);
    try std.testing.expect(!parsed.has_update_transforms);
    try std.testing.expect(!parsed.has_delete_transforms);
    // `on_delete` explicitly `null` is still unconfigured: default to
    // deleting the document, same as when the field is absent.
    try std.testing.expect(parsed.delete_document_on_delete);
}

test "metadata replication source parser detects delete document op" {
    const alloc = std.testing.allocator;

    var parsed = try parseReplicationSourceConfig(
        alloc,
        "docs",
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"on_delete\":[{\"op\":\"$delete_document\"}]}]",
        0,
        null,
    );
    defer parsed.deinit(alloc);

    try std.testing.expect(parsed.delete_document_on_delete);
}

test "metadata replication source parser respects explicit empty on_delete as opting out of the default delete" {
    const alloc = std.testing.allocator;

    // An explicit `"on_delete":[]` is a configured (if empty) transform
    // list, not an unconfigured field, so it overrides the default of
    // deleting the document and leaves the field-stripped stub in place.
    var parsed = try parseReplicationSourceConfig(
        alloc,
        "docs",
        "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"on_delete\":[]}]",
        0,
        null,
    );
    defer parsed.deinit(alloc);

    try std.testing.expect(!parsed.has_delete_transforms);
    try std.testing.expect(!parsed.delete_document_on_delete);
}

test "metadata replication source parser defaults routes to deleting the document" {
    const alloc = std.testing.allocator;

    var parsed = try parseReplicationSourceConfig(
        alloc,
        "docs",
        \\[{
        \\  "type":"postgres",
        \\  "dsn":"postgres://db",
        \\  "postgres_table":"users",
        \\  "_antfly_destination_authorization_v1":{"principal":"service:auth-disabled","signature":"auth-disabled","destinations":["premium_users","free_users"]},
        \\  "routes":[
        \\    {"target_table":"premium_users","where":{"term":"premium","field":"tier"}},
        \\    {"target_table":"free_users","where":{"term":"free","field":"tier"},"on_delete":[{"op":"$unset","path":"name"}]}
        \\  ]
        \\}]
    ,
        0,
        null,
    );
    defer parsed.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), parsed.routes.len);
    // No `on_delete` configured on this route: defaults to deleting the
    // document, same as the top-level source default.
    try std.testing.expect(parsed.routes[0].delete_document_on_delete);
    // This route explicitly configures `on_delete`, so its configuration
    // wins and the default does not apply.
    try std.testing.expect(!parsed.routes[1].delete_document_on_delete);
}

test "metadata replication backfill coordinator resumes and then skips completed sources" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-backfill-coordinator";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);

            const limit = parseSqlSuffixUsize(owned.sql_text, " LIMIT ") orelse 0;
            const offset = testSnapshotDocOffset(owned);

            const all_rows = [_][]const u8{
                "{\"id\":\"doc:1\",\"name\":\"alpha\"}",
                "{\"id\":\"doc:2\",\"name\":\"beta\"}",
            };
            if (offset >= all_rows.len) return .{ .rows = &.{}, .total = all_rows.len };

            const count = @min(limit, all_rows.len - offset);
            const rows = try inner_alloc.alloc(std.json.Value, count);
            for (0..count) |i| {
                rows[i] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, all_rows[offset + i], .{});
            }
            return .{ .rows = rows, .total = all_rows.len };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 64 };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const FakeService = struct {
        alloc: Allocator,
        table: metadata_table_manager.TableRecord,
        statuses: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,
        legacy_allowed: bool = true,
        legacy_checks: usize = 0,
        intake_error: ?anyerror = null,
        pub fn legacyReplicationSourceIntakeAllowed(self: *@This(), table_id: u64, ordinal: u32, definition: @import("source_control.zig").Digest) !bool {
            try std.testing.expectEqual(self.table.table_id, table_id);
            try std.testing.expectEqual(@as(u32, 0), ordinal);
            try std.testing.expectEqualDeep(try @import("source_control.zig").definitionDigest(self.alloc, self.table.replication_sources_json, ordinal), definition);
            self.legacy_checks += 1;
            if (self.intake_error) |err| return err;
            return self.legacy_allowed;
        }

        pub fn deinit(self: *@This()) void {
            for (self.statuses.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.statuses.deinit(self.alloc);
        }

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = self.table.table_id,
                .name = try inner_alloc.dupe(u8, self.table.name),
                .replication_sources_json = try inner_alloc.dupe(u8, self.table.replication_sources_json),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.RangeRecord, 1);
            out[0] = .{
                .group_id = 7001,
                .table_id = 22,
                .start_key = "",
                .end_key = null,
            };
            return out;
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.items.len);
            for (self.statuses.items, 0..) |record, i| {
                out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            }
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.statuses.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.statuses.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    var service: FakeService = .{
        .alloc = alloc,
        .table = .{
            .table_id = 22,
            .name = "docs",
            .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
        },
    };
    defer service.deinit();

    try service.upsertReplicationSourceStatus(.{
        .table_id = 22,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "users",
        .phase = "snapshot",
        .checkpoint = "snapshot_keyset:[\"doc:1\"]",
        .snapshot_offset = 1,
        .cutover_mode = "exported_snapshot",
        .prepared_checkpoint = "lsn:resume",
        .last_error = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });

    var coordinator = SnapshotBackfillCoordinator{
        .alloc = alloc,
        .runner = .{
            .alloc = alloc,
            .registry = &registry,
            .write_source = write_source.source(),
            .batch_size = 1,
        },
    };

    service.legacy_allowed = false;
    const blocked = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), blocked.sources_skipped_destination_actor);
    try std.testing.expectEqual(@as(usize, 0), blocked.sources_completed);
    try std.testing.expectEqualStrings("snapshot_keyset:[\"doc:1\"]", service.statuses.items[0].checkpoint);
    var stream = StreamingReplicationCoordinator{ .alloc = alloc, .runner = .{ .alloc = alloc, .registry = &registry, .write_source = write_source.source() } };
    const stream_blocked = blk: {
        const prior_phase = service.statuses.items[0].phase;
        const streaming_phase = try alloc.dupe(u8, "streaming");
        service.statuses.items[0].phase = streaming_phase;
        defer {
            service.statuses.items[0].phase = prior_phase;
            alloc.free(streaming_phase);
        }
        break :blk try stream.runRound(&service);
    };
    try std.testing.expectEqual(@as(usize, 1), stream_blocked.sources_skipped_destination_actor);
    try std.testing.expectEqual(@as(usize, 0), stream_blocked.sources_started);
    try std.testing.expectEqual(@as(usize, 2), service.legacy_checks);
    service.intake_error = error.SourceAdmissionBackpressure;
    const deferred = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), deferred.sources_failed);
    try std.testing.expectEqual(@as(usize, 0), deferred.sources_completed);
    try std.testing.expectEqualStrings("snapshot_keyset:[\"doc:1\"]", service.statuses.items[0].checkpoint);
    service.intake_error = null;
    service.legacy_allowed = true;
    const first = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), first.tables_considered);
    try std.testing.expectEqual(@as(usize, 1), first.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), first.sources_resumed);
    try std.testing.expectEqual(@as(usize, 1), first.sources_completed);
    try std.testing.expectEqualStrings("cutover_prepared", service.statuses.items[0].phase);
    try std.testing.expectEqualStrings("snapshot_keyset:[\"doc:2\"]", service.statuses.items[0].checkpoint);
    try std.testing.expectEqualStrings("lsn:resume", service.statuses.items[0].prepared_checkpoint);
    try std.testing.expectEqualStrings("exported_snapshot", service.statuses.items[0].cutover_mode);

    const second = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), second.tables_considered);
    try std.testing.expectEqual(@as(usize, 1), second.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), second.sources_skipped_complete);
    try std.testing.expectEqual(@as(usize, 0), second.sources_completed);
    const Handover = struct {
        fn reach(ptr: *anyopaque, event: ReplicationLifecycleEvent) !void {
            const sink: *FakeService = @ptrCast(@alignCast(ptr));
            if (event.phase == .snapshot_batch_applied) sink.legacy_allowed = false;
        }
    };
    try service.upsertReplicationSourceStatus(.{
        .table_id = 22,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "users",
        .phase = "snapshot",
        .checkpoint = "snapshot_keyset:[\"doc:1\"]",
        .snapshot_offset = 1,
        .cutover_mode = "exported_snapshot",
        .prepared_checkpoint = "lsn:resume",
        .last_error = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });
    service.legacy_allowed = true;
    coordinator.runner.lifecycle_hook = .{ .ptr = &service, .reach_fn = Handover.reach };
    try std.testing.expectError(error.SourcePendingWork, coordinator.runner.runTableSourceFromStatus(&service, service.table, 0, 1, service.statuses.items[0]));
    try std.testing.expect(!service.legacy_allowed);
    try std.testing.expectEqualStrings("snapshot", service.statuses.items[0].phase);
    try std.testing.expectEqualStrings("snapshot_keyset:[\"doc:1\"]", service.statuses.items[0].checkpoint);
    try std.testing.expectEqual(@as(u64, 1), service.statuses.items[0].snapshot_offset);
}

test "metadata replication backfill coordinator continues past one source's retryable failure" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-backfill-coordinator-isolation";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            if (std.mem.indexOf(u8, owned.sql_text, "unreachable_users") != null) return error.ForeignConnectionFailed;

            const limit = parseSqlSuffixUsize(owned.sql_text, " LIMIT ") orelse 0;
            const offset = testSnapshotDocOffset(owned);

            const all_rows = [_][]const u8{
                "{\"id\":\"doc:1\",\"name\":\"alpha\"}",
                "{\"id\":\"doc:2\",\"name\":\"beta\"}",
            };
            if (offset >= all_rows.len) return .{ .rows = &.{}, .total = all_rows.len };

            const count = @min(limit, all_rows.len - offset);
            const rows = try inner_alloc.alloc(std.json.Value, count);
            for (0..count) |i| {
                rows[i] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, all_rows[offset + i], .{});
            }
            return .{ .rows = rows, .total = all_rows.len };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 2, .size_bytes = 64 };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const FakeService = struct {
        alloc: Allocator,
        table: metadata_table_manager.TableRecord,
        statuses: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.statuses.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.statuses.deinit(self.alloc);
        }

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = self.table.table_id,
                .name = try inner_alloc.dupe(u8, self.table.name),
                .replication_sources_json = try inner_alloc.dupe(u8, self.table.replication_sources_json),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.RangeRecord, 1);
            out[0] = .{
                .group_id = 7001,
                .table_id = 22,
                .start_key = "",
                .end_key = null,
            };
            return out;
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.items.len);
            for (self.statuses.items, 0..) |record, i| {
                out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            }
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.statuses.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.statuses.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    var service: FakeService = .{
        .alloc = alloc,
        .table = .{
            .table_id = 22,
            .name = "docs",
            .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"unreachable_users\",\"key_template\":\"id\"},{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
        },
    };
    defer service.deinit();

    try service.upsertReplicationSourceStatus(.{
        .table_id = 22,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "unreachable_users",
        .phase = "snapshot",
        .checkpoint = "snapshot_keyset:[\"doc:1\"]",
        .snapshot_offset = 1,
        .cutover_mode = "exported_snapshot",
        .prepared_checkpoint = "lsn:resume",
        .last_error = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });

    try service.upsertReplicationSourceStatus(.{
        .table_id = 22,
        .source_ordinal = 1,
        .source_kind = "postgres",
        .external_table = "users",
        .phase = "snapshot",
        .checkpoint = "snapshot_keyset:[\"doc:1\"]",
        .snapshot_offset = 1,
        .cutover_mode = "exported_snapshot",
        .prepared_checkpoint = "lsn:resume",
        .last_error = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });

    var coordinator = SnapshotBackfillCoordinator{
        .alloc = alloc,
        .runner = .{
            .alloc = alloc,
            .registry = &registry,
            .write_source = write_source.source(),
            .batch_size = 1,
        },
    };

    // The unreachable source is recorded and skipped; the healthy source
    // after it still completes in the same round instead of being starved.
    const summary = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 2), summary.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), summary.sources_failed);
    try std.testing.expectEqual(@as(usize, 1), summary.sources_completed);
    var saw_failure = false;
    var saw_completion = false;
    for (service.statuses.items) |record| {
        if (record.source_ordinal == 0) {
            saw_failure = true;
            try std.testing.expectEqualStrings("ForeignConnectionFailed", record.last_error);
        } else if (record.source_ordinal == 1) {
            saw_completion = true;
            try std.testing.expectEqualStrings("cutover_prepared", record.phase);
        }
    }
    try std.testing.expect(saw_failure and saw_completion);
}

test "metadata replication backfill production round entry point persists the cursor so a source stuck until its own timeout cannot starve later sources" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-backfill-fairness";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            // Models a source whose own call blocks until it times out: the
            // scenario that starved every later source indefinitely before
            // the round loop kept a rotating cursor across rounds.
            if (std.mem.indexOf(u8, owned.sql_text, "slow_source") != null) {
                platform_time.sleepNs(2000 * std.time.ns_per_ms);
                return error.ForeignConnectionFailed;
            }
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"name\":\"ok\"}", .{});
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 32 };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const FakeService = struct {
        alloc: Allocator,
        table: metadata_table_manager.TableRecord,
        statuses: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.statuses.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.statuses.deinit(self.alloc);
        }

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = self.table.table_id,
                .name = try inner_alloc.dupe(u8, self.table.name),
                .replication_sources_json = try inner_alloc.dupe(u8, self.table.replication_sources_json),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        // No ranges declared: tableReadyForReplication treats a rangeless
        // table as ready without needing placement/health fixtures.
        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            return try inner_alloc.alloc(metadata_table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.items.len);
            for (self.statuses.items, 0..) |record, i| out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.statuses.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.statuses.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    var service: FakeService = .{
        .alloc = alloc,
        .table = .{
            .table_id = 22,
            .name = "docs",
            .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"slow_source\",\"key_template\":\"id\"}," ++
                "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast_b\",\"key_template\":\"id\"}," ++
                "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast_c\",\"key_template\":\"id\"}]",
        },
    };
    defer service.deinit();

    // A fresh source with no status tries beginPreparedReplicationSnapshot
    // and then source.prepareReplication first, neither of which this fake
    // executor implements. Seed an in-progress "snapshot" status (like the
    // retryable-failure test above) so each source resumes straight through
    // query() instead.
    for ([_]u32{ 0, 1, 2 }) |ordinal| {
        try service.upsertReplicationSourceStatus(.{
            .table_id = 22,
            .source_ordinal = ordinal,
            .source_kind = "postgres",
            .external_table = "docs",
            .phase = "snapshot",
            .cutover_mode = "exported_snapshot",
            .prepared_checkpoint = "lsn:resume",
            .last_error = "",
            .lag_records = 0,
            .updated_at_ms = 1,
        });
    }

    // Exercise the production entry point, `runSnapshotRound`, rather than
    // hand-wiring a second coordinator's cursor from the first: standalone's
    // CDC scheduler and cluster metadata's leader both call this exact
    // function once per round, each holding one `SourceRoundCursor` on their
    // own long-lived state and passing the same pointer in every round. A
    // single local `cursor` here plays that role; no test code copies it
    // between rounds, `runSnapshotRound` does, the same way it does in
    // production.
    var cursor: SourceRoundCursor = .{};
    const runner_config = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
    };
    // Tiny relative to the slow source's call (2s, always overruns it) so
    // without a persisted cursor every round restarts at ordinal 0 and the
    // other two sources never run.
    const quantum_ns: u64 = 500 * std.time.ns_per_ms;

    const round1 = try runSnapshotRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 1), round1.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), round1.sources_failed);
    try std.testing.expect(cursor.valid);
    try std.testing.expectEqual(@as(u64, 22), cursor.table_id);
    try std.testing.expectEqual(@as(u32, 1), cursor.source_ordinal);

    // The second round reads whatever `runSnapshotRound` wrote into
    // `cursor` above -- exactly what a real owner's next round does -- and
    // resumes at source 1, not source 0 again.
    const round2 = try runSnapshotRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expect(round2.sources_considered >= 2);
    try std.testing.expectEqual(@as(usize, 2), round2.sources_completed);

    var saw_b = false;
    var saw_c = false;
    for (service.statuses.items) |record| {
        if (record.source_ordinal == 1) saw_b = true;
        if (record.source_ordinal == 2) saw_c = true;
    }
    try std.testing.expect(saw_b and saw_c);
}

test "metadata replication SourceRoundCursor falls back safely when its table or source has been removed" {
    const tables = [_]metadata_table_manager.TableRecord{
        .{ .table_id = 10, .name = "a", .replication_sources_json = "[]" },
        .{ .table_id = 11, .name = "b", .replication_sources_json = "[]" },
    };

    // The cursor's table was dropped (or renamed out) since the round that
    // saved it: natural order resumes at the first table instead of
    // indexing out of bounds or getting stuck looking for a table that no
    // longer exists.
    const stale_table_cursor: SourceRoundCursor = .{ .valid = true, .table_id = 999, .source_ordinal = 3 };
    try std.testing.expectEqual(@as(usize, 0), stale_table_cursor.startTableIndex(&tables));

    // The cursor's table still exists, but it now has fewer sources than it
    // did when the cursor was saved (a source was removed or reordered):
    // the ordinal clamps into range by modulo instead of indexing past the
    // end of the shorter source list.
    const stale_ordinal_cursor: SourceRoundCursor = .{ .valid = true, .table_id = 10, .source_ordinal = 7 };
    try std.testing.expectEqual(@as(usize, 1), stale_ordinal_cursor.startOrdinal(tables[0], 3));

    // Every source was removed from the table: a source count of zero must
    // never divide by zero; there is simply nothing to resume.
    try std.testing.expectEqual(@as(usize, 0), stale_ordinal_cursor.startOrdinal(tables[0], 0));

    // An invalid cursor (a fresh coordinator that has never saved one)
    // always starts at the top, regardless of what is in its other fields.
    const invalid_cursor: SourceRoundCursor = .{ .valid = false, .table_id = 10, .source_ordinal = 2 };
    try std.testing.expectEqual(@as(usize, 0), invalid_cursor.startTableIndex(&tables));
    try std.testing.expectEqual(@as(usize, 0), invalid_cursor.startOrdinal(tables[0], 3));
}

test "metadata replication backfill round resumes safely when its cursor names a table that no longer exists" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-backfill-stale-cursor";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"name\":\"ok\"}", .{});
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 32 };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const FakeService = struct {
        alloc: Allocator,
        table: metadata_table_manager.TableRecord,
        statuses: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.statuses.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.statuses.deinit(self.alloc);
        }

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = self.table.table_id,
                .name = try inner_alloc.dupe(u8, self.table.name),
                .replication_sources_json = try inner_alloc.dupe(u8, self.table.replication_sources_json),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            return try inner_alloc.alloc(metadata_table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.items.len);
            for (self.statuses.items, 0..) |record, i| out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.statuses.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.statuses.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    var service: FakeService = .{
        .alloc = alloc,
        .table = .{
            .table_id = 22,
            .name = "docs",
            .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast_a\",\"key_template\":\"id\"}," ++
                "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast_b\",\"key_template\":\"id\"}]",
        },
    };
    defer service.deinit();

    for ([_]u32{ 0, 1 }) |ordinal| {
        try service.upsertReplicationSourceStatus(.{
            .table_id = 22,
            .source_ordinal = ordinal,
            .source_kind = "postgres",
            .external_table = "docs",
            .phase = "snapshot",
            .cutover_mode = "exported_snapshot",
            .prepared_checkpoint = "lsn:resume",
            .last_error = "",
            .lag_records = 0,
            .updated_at_ms = 1,
        });
    }

    var coordinator = SnapshotBackfillCoordinator{
        .alloc = alloc,
        .runner = .{
            .alloc = alloc,
            .registry = &registry,
            .write_source = write_source.source(),
        },
        // Simulates resuming after the table this cursor was saved against
        // was dropped (table_id 9999 no longer appears in listProjectedTables)
        // and, independently, after this table's source list shrank out
        // from under an ordinal that no longer exists. Neither should index
        // out of bounds, divide by zero, or stall the round.
        .cursor = .{ .valid = true, .table_id = 9999, .source_ordinal = 50 },
    };

    const round = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), round.tables_considered);
    try std.testing.expectEqual(@as(usize, 2), round.sources_considered);
    try std.testing.expectEqual(@as(usize, 2), round.sources_completed);
}

test "metadata replication backfill production round entry point rotates across the full table and source sequence so slow sources in one table cannot starve a second table" {
    const alloc = std.testing.allocator;

    // This test is about round rotation across two distinct tables, not
    // write routing, so it accepts a batch for any table name instead of
    // binding to one real table in a real db (`BoundTableWriteSource` only
    // routes to the single table name it was constructed with).
    const AcceptAllWriteSource = struct {
        var sentinel: u8 = 0;

        fn batch(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return {};
        }
    };

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            // Two sources in the first table each block past the round's
            // quantum. A cursor that only wraps within the table it last
            // visited would alternate between ordinals 0 and 1 forever and
            // never reach the second table's source.
            if (std.mem.indexOf(u8, owned.sql_text, "slow_a") != null or
                std.mem.indexOf(u8, owned.sql_text, "slow_b") != null)
            {
                platform_time.sleepNs(2000 * std.time.ns_per_ms);
                return error.ForeignConnectionFailed;
            }
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"name\":\"ok\"}", .{});
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 32 };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    const write_source = table_writes_api.TableWriteSource{
        .ptr = &AcceptAllWriteSource.sentinel,
        .supports_transaction_producers = true,
        .vtable = &.{
            .batch = AcceptAllWriteSource.batch,
            .commit_batch = comptime testSingleTableCommit(AcceptAllWriteSource.batch),
        },
    };

    const FakeService = struct {
        alloc: Allocator,
        tables: [2]metadata_table_manager.TableRecord,
        statuses: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.statuses.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.statuses.deinit(self.alloc);
        }

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, self.tables.len);
            for (self.tables, 0..) |table, i| {
                out[i] = .{
                    .table_id = table.table_id,
                    .name = try inner_alloc.dupe(u8, table.name),
                    .replication_sources_json = try inner_alloc.dupe(u8, table.replication_sources_json),
                };
            }
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        // No ranges declared: tableReadyForReplication treats a rangeless
        // table as ready without needing placement/health fixtures.
        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            return try inner_alloc.alloc(metadata_table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.items.len);
            for (self.statuses.items, 0..) |record, i| out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.statuses.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.statuses.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    var service: FakeService = .{
        .alloc = alloc,
        .tables = .{
            .{
                .table_id = 22,
                .name = "docs",
                .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"slow_a\",\"key_template\":\"id\"}," ++
                    "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast\",\"key_template\":\"id\"}," ++
                    "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"slow_b\",\"key_template\":\"id\"}]",
            },
            .{
                .table_id = 23,
                .name = "orders",
                .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast_2\",\"key_template\":\"id\"}]",
            },
        },
    };
    defer service.deinit();

    for ([_]u32{ 0, 1, 2 }) |ordinal| {
        try service.upsertReplicationSourceStatus(.{
            .table_id = 22,
            .source_ordinal = ordinal,
            .source_kind = "postgres",
            .external_table = "docs",
            .phase = "snapshot",
            .cutover_mode = "exported_snapshot",
            .prepared_checkpoint = "lsn:resume",
            .last_error = "",
            .lag_records = 0,
            .updated_at_ms = 1,
        });
    }
    try service.upsertReplicationSourceStatus(.{
        .table_id = 23,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "orders",
        .phase = "snapshot",
        .cutover_mode = "exported_snapshot",
        .prepared_checkpoint = "lsn:resume",
        .last_error = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });

    // Exercise the production entry point for the same reason the
    // single-table fairness test above does: standalone's scheduler and
    // cluster metadata's leader both call this exact function once per
    // round, holding one `SourceRoundCursor` across rounds.
    var cursor: SourceRoundCursor = .{};
    const runner_config = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source,
    };
    const quantum_ns: u64 = 500 * std.time.ns_per_ms;

    // Round 1: the first table's first source (slow_a) alone blocks past
    // the quantum, before the round even gets to the rest of its own
    // table, let alone the second table.
    const round1 = try runSnapshotRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 1), round1.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), round1.sources_failed);
    try std.testing.expect(cursor.valid);
    try std.testing.expectEqual(@as(u64, 22), cursor.table_id);
    try std.testing.expectEqual(@as(u32, 1), cursor.source_ordinal);

    // Round 2: resumes at the first table's second source (fast, completes),
    // then its third (slow_b, blocks past the quantum again). A cursor that
    // only wrapped within the first table would land back on slow_a here
    // and never reach the second table; instead the round moves on to the
    // second table and is cut off there by the same expired quantum,
    // leaving the cursor pointing at the second table for the next round.
    const round2 = try runSnapshotRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 2), round2.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), round2.sources_completed);
    try std.testing.expectEqual(@as(usize, 1), round2.sources_failed);
    try std.testing.expect(cursor.valid);
    try std.testing.expectEqual(@as(u64, 23), cursor.table_id);
    try std.testing.expectEqual(@as(u32, 0), cursor.source_ordinal);

    // Round 3: the second table's only source finally runs and completes --
    // within three rounds, every source, including the second table's, has
    // been attempted, and the fast ones have completed. Only after the
    // second table gets its turn does the round wrap back around to the
    // first table's still-unvisited prefix (slow_a).
    const round3 = try runSnapshotRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 2), round3.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), round3.sources_completed);
    try std.testing.expectEqual(@as(usize, 1), round3.sources_failed);

    var saw_fast_table1_complete = false;
    var saw_fast_table2_complete = false;
    for (service.statuses.items) |record| {
        const completed = std.mem.eql(u8, record.phase, "cutover_prepared") or
            std.mem.eql(u8, record.phase, "snapshot_complete");
        if (record.table_id == 22 and record.source_ordinal == 1 and completed) saw_fast_table1_complete = true;
        if (record.table_id == 23 and record.source_ordinal == 0 and completed) saw_fast_table2_complete = true;
    }
    try std.testing.expect(saw_fast_table1_complete and saw_fast_table2_complete);
}

test "metadata replication backfill round persists the cursor past a source that yields mid-snapshot so later sources are not starved" {
    const alloc = std.testing.allocator;

    // This test is about round rotation when a *single* source's own
    // snapshot never finishes in one quantum (every batch is full, so the
    // inner batch loop in `runTableSourceInner` always has "more"), not
    // write routing, so it accepts a batch for any table name.
    const AcceptAllWriteSource = struct {
        var sentinel: u8 = 0;

        fn batch(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return {};
        }
    };

    const FakeExecutor = struct {
        // Each call advances past the last: the keyset cursor must strictly
        // advance between pages (see "metadata replication keyset cursor
        // must advance before applying a page"), so a source that never
        // finishes has to keep handing back new, larger ids, exactly like a
        // real continuously growing table would.
        var large_source_next_id: usize = 0;

        // `large_source` simulates a continuously growing source: every
        // query sleeps past the round's quantum and always returns a full
        // page, so `runTableSourceInner`'s batch loop never breaks out on
        // `result.rows.len < self.batch_size` and instead yields via
        // `quantum_exhausted` -- the path `nextCursorAfterYield` exists for.
        // `fast_b`/`fast_c` return a single row each, well under the batch
        // size, so they always complete in one batch without ever touching
        // the quantum check.
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            if (std.mem.indexOf(u8, owned.sql_text, "large_source") != null) {
                platform_time.sleepNs(600 * std.time.ns_per_ms);
                const first_id = large_source_next_id;
                large_source_next_id += 2;
                const rows = try inner_alloc.alloc(std.json.Value, 2);
                const json_a = try std.fmt.allocPrint(inner_alloc, "{{\"id\":\"large:{:0>6}\"}}", .{first_id});
                defer inner_alloc.free(json_a);
                const json_b = try std.fmt.allocPrint(inner_alloc, "{{\"id\":\"large:{:0>6}\"}}", .{first_id + 1});
                defer inner_alloc.free(json_b);
                rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, json_a, .{});
                rows[1] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, json_b, .{});
                return .{ .rows = rows, .total = 2 };
            }
            if (std.mem.indexOf(u8, owned.sql_text, "fast_b") != null) {
                const rows = try inner_alloc.alloc(std.json.Value, 1);
                rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"fastb:1\"}", .{});
                return .{ .rows = rows, .total = 1 };
            }
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"fastc:1\"}", .{});
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 32 };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
        },
    });

    const write_source = table_writes_api.TableWriteSource{
        .ptr = &AcceptAllWriteSource.sentinel,
        .supports_transaction_producers = true,
        .vtable = &.{
            .batch = AcceptAllWriteSource.batch,
            .commit_batch = comptime testSingleTableCommit(AcceptAllWriteSource.batch),
        },
    };

    const FakeService = struct {
        alloc: Allocator,
        table: metadata_table_manager.TableRecord,
        statuses: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.statuses.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.statuses.deinit(self.alloc);
        }

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = self.table.table_id,
                .name = try inner_alloc.dupe(u8, self.table.name),
                .replication_sources_json = try inner_alloc.dupe(u8, self.table.replication_sources_json),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        // No ranges declared: tableReadyForReplication treats a rangeless
        // table as ready without needing placement/health fixtures.
        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            return try inner_alloc.alloc(metadata_table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.items.len);
            for (self.statuses.items, 0..) |record, i| out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.statuses.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.statuses.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    var service: FakeService = .{
        .alloc = alloc,
        .table = .{
            .table_id = 44,
            .name = "docs",
            .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"large_source\",\"key_template\":\"id\"}," ++
                "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast_b\",\"key_template\":\"id\"}," ++
                "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast_c\",\"key_template\":\"id\"}]",
        },
    };
    defer service.deinit();

    // Seed an in-progress "snapshot" status with a prepared checkpoint for
    // each source, like the rotation test above, so every source resumes
    // straight through `query()` instead of first negotiating a slot.
    for ([_]u32{ 0, 1, 2 }) |ordinal| {
        try service.upsertReplicationSourceStatus(.{
            .table_id = 44,
            .source_ordinal = ordinal,
            .source_kind = "postgres",
            .external_table = "docs",
            .phase = "snapshot",
            .cutover_mode = "exported_snapshot",
            .prepared_checkpoint = "lsn:resume",
            .last_error = "",
            .lag_records = 0,
            .updated_at_ms = 1,
        });
    }

    var cursor: SourceRoundCursor = .{};
    const runner_config = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source,
        .batch_size = 2,
    };
    // Generous relative to `large_source`'s 600ms call so the deadline is
    // never exceeded before a batch is actually applied, but tight enough
    // that `large_source` always yields after exactly one batch.
    const quantum_ns: u64 = 200 * std.time.ns_per_ms;

    // Round 1: `large_source` alone fills the whole quantum with a single
    // full batch and yields -- without a persisted cursor past the pair
    // that yielded, every later round would restart at this same source and
    // `fast_b`/`fast_c` would never run.
    const round1 = try runSnapshotRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 1), round1.sources_considered);
    try std.testing.expectEqual(@as(usize, 0), round1.sources_completed);
    try std.testing.expect(cursor.valid);
    try std.testing.expectEqual(@as(u64, 44), cursor.table_id);
    try std.testing.expectEqual(@as(u32, 1), cursor.source_ordinal);
    const offset_after_round1 = service.statuses.items[0].snapshot_offset;
    try std.testing.expectEqual(@as(u64, 2), offset_after_round1);

    // Round 2: resumes at `fast_b`, not `large_source` again -- both
    // `fast_b` and `fast_c` get their turn and complete within this single
    // round, satisfying "later sources get their turn within N rounds."
    // The round then wraps back to `large_source`'s still-unvisited prefix,
    // which yields again, making further progress rather than restarting.
    const round2 = try runSnapshotRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 3), round2.sources_considered);
    try std.testing.expectEqual(@as(usize, 2), round2.sources_completed);

    var saw_fast_b_complete = false;
    var saw_fast_c_complete = false;
    var large_source_offset: u64 = 0;
    for (service.statuses.items) |record| {
        const completed = std.mem.eql(u8, record.phase, "cutover_prepared") or
            std.mem.eql(u8, record.phase, "snapshot_complete");
        if (record.source_ordinal == 1 and completed) saw_fast_b_complete = true;
        if (record.source_ordinal == 2 and completed) saw_fast_c_complete = true;
        if (record.source_ordinal == 0) large_source_offset = record.snapshot_offset;
    }
    try std.testing.expect(saw_fast_b_complete and saw_fast_c_complete);
    // `large_source` resumed from its durable checkpoint and made further
    // progress -- it did not restart from offset 0.
    try std.testing.expect(large_source_offset > offset_after_round1);

    // Round 3: with both fast sources already complete, `large_source`
    // keeps making progress every round instead of being starved out or
    // looping in place. `fast_b` and `fast_c` are still visited (and
    // quickly skipped as already complete) on the way back around to
    // `large_source`'s prefix.
    const round3 = try runSnapshotRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 3), round3.sources_considered);
    try std.testing.expectEqual(@as(usize, 2), round3.sources_skipped_complete);
    var large_source_offset_round3: u64 = 0;
    for (service.statuses.items) |record| {
        if (record.source_ordinal == 0) large_source_offset_round3 = record.snapshot_offset;
    }
    try std.testing.expect(large_source_offset_round3 > large_source_offset);
}

test "metadata replication backfill marks existing-slot fallback as slot_resumed" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-slot-resumed";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            const rows = try inner_alloc.alloc(std.json.Value, 1);
            rows[0] = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"name\":\"alpha\"}", .{});
            return .{ .rows = rows, .total = 1 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 32 };
        }

        fn prepareReplication(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPrepareResult {
            return .{
                .checkpoint = try inner_alloc.dupe(u8, "lsn:resumed"),
                .slot_existed = true,
            };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
            .prepare_replication = FakeExecutor.prepareReplication,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const StatusSink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }

        pub fn replicationSourceAuthorityCurrent(
            self: *@This(),
            _: []const u8,
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            if (!testSinkHasCurrentAuthority(self.records.items, expected))
                return error.ReplicationCutoverAuthorityLost;
        }
    };

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();

    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
        .batch_size = 8,
    };

    _ = try runner.runTableSource(&status_sink, .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
    }, 0);

    try std.testing.expectEqualStrings("slot_resumed", status_sink.records.items[status_sink.records.items.len - 1].cutover_mode);
    try std.testing.expectEqualStrings("lsn:resumed", status_sink.records.items[status_sink.records.items.len - 1].prepared_checkpoint);
}

test "metadata replication backfill rejects existing-slot fallback when exact cutover is required" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-exact-cutover-required";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const FakeExecutor = struct {
        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            return .{ .rows = &.{}, .total = 0 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 1, .size_bytes = 32 };
        }

        fn prepareReplication(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPrepareResult {
            return .{
                .checkpoint = try inner_alloc.dupe(u8, "lsn:existing"),
                .slot_existed = true,
            };
        }

        fn discoverColumns(_: *anyopaque, inner_alloc: Allocator, _: []const u8, _: []const u8, _: ?u64) ![]foreign_mod.Column {
            const columns = try inner_alloc.alloc(foreign_mod.Column, 1);
            columns[0] = .{
                .name = try inner_alloc.dupe(u8, "id"),
                .data_type = try inner_alloc.dupe(u8, "text"),
                .nullable = false,
            };
            return columns;
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .discover_columns = FakeExecutor.discoverColumns,
            .prepare_replication = FakeExecutor.prepareReplication,
        },
    });

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const StatusSink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn latest(self: *@This()) metadata_table_manager.ReplicationSourceStatusRecord {
            return self.records.items[self.records.items.len - 1];
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();

    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
        .batch_size = 8,
    };

    try std.testing.expectError(error.ReplicationExactCutoverRequired, runner.runTableSource(&status_sink, .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\",\"require_exact_cutover\":true}]",
    }, 0));

    try std.testing.expectEqualStrings("failed", status_sink.latest().phase);
    try std.testing.expectEqualStrings("terminal", status_sink.latest().failure_class);
    try std.testing.expectEqualStrings("ReplicationExactCutoverRequired", status_sink.latest().last_error);
    try std.testing.expectEqualStrings("", status_sink.latest().cutover_mode);
}

test "metadata replication backfill durably retries interrupted exact cutover ownership" {
    const alloc = std.testing.allocator;

    const FakeExecutor = struct {
        var calls: usize = 0;
        var reclaimed_on_retry: bool = false;
        var reclaimed_on_provider_mismatch: bool = false;

        fn query(_: *anyopaque, inner_alloc: Allocator, _: []const u8, prepared: foreign_mod.PreparedQuery, _: ?u64, _: ?CancellationToken) !foreign_mod.QueryResult {
            var owned = prepared;
            defer owned.deinit(inner_alloc);
            return .{ .rows = &.{}, .total = 0 };
        }

        fn statistics(_: *anyopaque, _: Allocator, _: []const u8, _: []const u8) !foreign_mod.TableStatistics {
            return .{};
        }

        fn beginPreparedReplicationSnapshot(
            _: *anyopaque,
            _: Allocator,
            _: []const u8,
            params: foreign_mod.ReplicationPollParams,
            _: u64,
        ) !foreign_mod.PostgresQueryExecutor.PreparedReplicationSnapshot {
            calls += 1;
            if (calls == 2) {
                reclaimed_on_retry = params.reclaim_exact_cutover_slot;
                if (params.exact_cutover_intent) |intent| try intent.persist(
                    @as([cutover_config_fingerprint_len]u8, @splat(0x7a)),
                );
                return error.ExactCutoverCleanupPending;
            }
            if (calls == 3) reclaimed_on_provider_mismatch = params.reclaim_exact_cutover_slot;
            if (params.exact_cutover_intent) |intent| try intent.persist(
                @as([cutover_config_fingerprint_len]u8, @splat(if (calls == 3) 0x7b else 0x7a)),
            );
            return error.ForeignConnectionFailed;
        }
    };
    FakeExecutor.calls = 0;
    FakeExecutor.reclaimed_on_retry = false;
    FakeExecutor.reclaimed_on_provider_mismatch = false;

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerPostgresExecutor(alloc, &registry, .{
        .ptr = undefined,
        .vtable = &.{
            .query = FakeExecutor.query,
            .statistics = FakeExecutor.statistics,
            .begin_prepared_replication_snapshot = FakeExecutor.beginPreparedReplicationSnapshot,
        },
    });

    const NullWriteSource = struct {
        var sentinel: u8 = 0;

        fn batch(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return {};
        }
    };

    const StatusSink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,
        durable_calls: usize = 0,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn latest(self: *@This()) metadata_table_manager.ReplicationSourceStatusRecord {
            return self.records.items[self.records.items.len - 1];
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }

        pub fn claimReplicationSourceCutoverDurable(
            self: *@This(),
            _: []const u8,
            _: u64,
            record: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            self.durable_calls += 1;
            try self.upsertReplicationSourceStatus(record);
        }

        pub fn replicationSourceAuthorityCurrent(
            self: *@This(),
            _: []const u8,
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            if (!testSinkHasCurrentAuthority(self.records.items, expected))
                return error.ReplicationCutoverAuthorityLost;
        }

        pub fn completeReplicationSourceCutoverRetirementDurable(
            self: *@This(),
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            self.durable_calls += 1;
            var completed = expected;
            completed.retired_cutover_authority_id = 0;
            completed.retired_slot_name = "";
            completed.retired_publication_name = "";
            try self.upsertReplicationSourceStatus(completed);
        }
    };

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();
    var runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = .{
            .ptr = &NullWriteSource.sentinel,
            .supports_transaction_producers = true,
            .vtable = &.{ .batch = NullWriteSource.batch, .commit_batch = comptime testSingleTableCommit(NullWriteSource.batch) },
        },
    };
    const table = metadata_table_manager.TableRecord{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\",\"require_exact_cutover\":true}]",
    };

    try std.testing.expectError(
        error.ForeignConnectionFailed,
        runner.runTableSource(&status_sink, table, 0),
    );
    try std.testing.expectEqualStrings("failed", status_sink.latest().phase);
    try std.testing.expectEqualStrings("retryable", status_sink.latest().failure_class);
    try std.testing.expectEqualStrings(
        cutover_mode_exported_snapshot_pending,
        status_sink.latest().cutover_mode,
    );
    try std.testing.expect(status_sink.latest().cutover_intent_id != 0);
    try std.testing.expect(!std.mem.eql(
        u8,
        &status_sink.latest().cutover_config_fingerprint,
        &empty_cutover_config_fingerprint,
    ));
    try std.testing.expect(!std.mem.eql(
        u8,
        &status_sink.latest().cutover_provider_identity,
        &empty_cutover_provider_identity,
    ));

    const interrupted = status_sink.latest();
    const first_intent_id = interrupted.cutover_intent_id;
    const first_authority_id = interrupted.cutover_authority_id;
    const first_physical_slot = try alloc.dupe(u8, interrupted.slot_name);
    defer alloc.free(first_physical_slot);
    try std.testing.expectError(
        error.ExactCutoverCleanupPending,
        runner.runTableSourceFromStatus(&status_sink, table, 0, 0, interrupted),
    );
    try std.testing.expectEqual(@as(usize, 2), FakeExecutor.calls);
    // A replacement authority receives distinct physical resources. It
    // retires the prior authority instead of reclaiming its slot by name.
    try std.testing.expect(!FakeExecutor.reclaimed_on_retry);
    try std.testing.expectEqualStrings(
        "ExactCutoverCleanupPending",
        status_sink.latest().last_error,
    );
    try std.testing.expectEqualStrings("retryable", status_sink.latest().failure_class);
    try std.testing.expectEqualStrings(
        cutover_mode_exported_snapshot_pending,
        status_sink.latest().cutover_mode,
    );
    try std.testing.expectEqual(first_intent_id, status_sink.latest().cutover_intent_id);
    try std.testing.expect(status_sink.latest().cutover_authority_id != first_authority_id);
    try std.testing.expect(!std.mem.eql(
        u8,
        first_physical_slot,
        status_sink.latest().slot_name,
    ));
    try std.testing.expectEqual(
        first_authority_id,
        status_sink.latest().retired_cutover_authority_id,
    );
    try std.testing.expectEqualStrings(
        first_physical_slot,
        status_sink.latest().retired_slot_name,
    );
    try std.testing.expectEqual(@as(usize, 2), status_sink.durable_calls);

    const rotated_target_table = metadata_table_manager.TableRecord{
        .table_id = table.table_id,
        .name = table.name,
        // DSN/credential text is not provider identity. IDENTIFY_SYSTEM must
        // authenticate the actual cluster and database before reclamation.
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://other-db\",\"postgres_table\":\"users\",\"slot_name\":\"antfly_postgres_users_docs\",\"publication_name\":\"antfly_pub_postgres_users_docs\",\"key_template\":\"id\",\"require_exact_cutover\":true}]",
    };
    const second_interrupted = status_sink.latest();
    const second_physical_slot = try alloc.dupe(
        u8,
        second_interrupted.slot_name,
    );
    defer alloc.free(second_physical_slot);
    try std.testing.expectError(
        error.ExactCutoverProviderIdentityMismatch,
        runner.runTableSourceFromStatus(&status_sink, rotated_target_table, 0, 0, second_interrupted),
    );
    try std.testing.expectEqual(@as(usize, 3), FakeExecutor.calls);
    try std.testing.expect(FakeExecutor.reclaimed_on_provider_mismatch);
    try std.testing.expectEqual(first_intent_id, status_sink.latest().cutover_intent_id);
    try std.testing.expectEqualStrings(
        second_physical_slot,
        status_sink.latest().slot_name,
    );
    // The provider mismatch is rejected before another durable authority
    // record or any provider mutation.
    try std.testing.expectEqual(@as(usize, 2), status_sink.durable_calls);
}

/// Adapter for test-only single-table batch spies. Reject multi-table effects
/// before invoking any spy; actual fan-out fixtures supply commit_batch.
fn testSingleTableCommit(comptime batch_callback: anytype) @FieldType(table_writes_api.TableWriteSource.VTable, "commit_batch") {
    return struct {
        fn commit(ptr: *anyopaque, a: Allocator, tables: []const transaction_contract.TableCommitRequest, sync_level: db_mod.types.SyncLevel) !?transaction_contract.CommitOutcome {
            if (tables.len != 1) return error.UnsupportedReplicationRoute;
            const table = tables[0];
            try std.testing.expectEqual(.legacy_cdc, table.source_producer);
            _ = (try batch_callback(ptr, a, table.table_name, .{
                .source_producer = table.source_producer,
                .writes = table.writes,
                .deletes = table.deletes,
                .transforms = table.transforms,
                .sync_level = sync_level,
            })) orelse return error.UnsupportedReplicationRoute;
            return .{ .committed = .{ .participant_count = 1 } };
        }
    }.commit;
}

test "metadata replication stream compiles route leave enter and key changes as one destination transaction" {
    const a = std.testing.allocator;
    var before = try std.json.parseFromSlice(std.json.Value, a, "{\"id\":\"old\",\"tier\":\"premium\",\"name\":\"large retained value\"}", .{});
    defer before.deinit();
    var after = try std.json.parseFromSlice(std.json.Value, a, "{\"id\":\"new\",\"tier\":\"free\"}", .{});
    defer after.deinit();
    var change: foreign_mod.ReplicationChange = .{
        .op = .update,
        .checkpoint = @constCast("commit"),
        .before = before.value,
        .before_kind = .full,
        .before_complete = true,
        .row = after.value,
        .row_complete = false,
    };
    var routes = [_]ParsedReplicationRouteConfig{
        .{ .target_table = @constCast("premium"), .where_json = @constCast("{\"term\":\"premium\",\"field\":\"tier\"}"), .delete_document_on_delete = true },
        .{ .target_table = @constCast("free"), .where_json = @constCast("{\"term\":\"free\",\"field\":\"tier\"}"), .delete_document_on_delete = true },
    };
    const config: ParsedReplicationSourceConfig = .{
        .type_name = @constCast("postgres"),
        .dsn = @constCast("postgres://db"),
        .postgres_table = @constCast("users"),
        .key_template = @constCast("id"),
        .slot_name = @constCast("slot"),
        .publication_name = @constCast("publication"),
        .routes = &routes,
    };
    const Destination = struct {
        calls: usize = 0,
        fn batch(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return error.TestUnexpectedResult;
        }
        fn commit(ptr: *anyopaque, _: Allocator, tables: []const transaction_contract.TableCommitRequest, _: db_mod.types.SyncLevel) !?transaction_contract.CommitOutcome {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(@as(usize, 2), tables.len);
            for (tables) |table| try std.testing.expectEqual(.legacy_cdc, table.source_producer);
            try std.testing.expectEqualStrings("premium", tables[0].table_name);
            try std.testing.expectEqualStrings("old", tables[0].deletes[0]);
            try std.testing.expectEqualStrings("free", tables[1].table_name);
            try std.testing.expectEqualStrings("new", tables[1].transforms[0].key);
            var retained = false;
            for (tables[1].transforms[0].operations) |op| {
                if (std.mem.eql(u8, op.path, "name")) {
                    try std.testing.expectEqualStrings("\"large retained value\"", op.value_json.?);
                    retained = true;
                }
            }
            try std.testing.expect(retained);
            return .{ .committed = .{ .participant_count = 2 } };
        }
    };
    var destination: Destination = .{};
    const writer: table_writes_api.TableWriteSource = .{ .ptr = &destination, .supports_transaction_producers = true, .vtable = &.{ .batch = Destination.batch, .commit_batch = Destination.commit } };
    const summary = try applyReplicationTransaction(a, writer, "source", &.{change}, config, .write, null);
    try std.testing.expectEqual(@as(usize, 1), summary.writes_applied);
    try std.testing.expectEqual(@as(usize, 1), summary.deletes_applied);
    try std.testing.expectEqual(@as(usize, 1), destination.calls);
    const unsupported: table_writes_api.TableWriteSource = .{ .ptr = &destination, .vtable = &.{ .batch = Destination.batch } };
    try std.testing.expectError(error.ChangefeedCapabilityUnsupported, applyReplicationTransaction(a, unsupported, "source", &.{change}, config, .write, null));
    change.before_complete = false;
    try std.testing.expectError(error.ReplicationProjectionIncomplete, applyReplicationTransaction(a, writer, "source", &.{change}, config, .write, null));
    try std.testing.expectEqual(@as(usize, 1), destination.calls);
}

test "metadata replication stream rejects a later invalid member without applying a transaction prefix" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/replication-transaction-atomic", .{tmp.sub_path});
    defer a.free(path);
    var db = try db_mod.DB.open(a, path, .{});
    defer db.close();
    try db.batch(.{ .writes = &.{
        .{ .key = "a", .value = "{\"count\":0}" },
        .{ .key = "b", .value = "{\"count\":0}" },
    } });
    var source = table_writes_api.BoundTableWriteSource.init("docs", &db);
    var config = try parseReplicationSourceConfig(a, "docs",
        \\[{"type":"postgres","dsn":"postgres://db","postgres_table":"users","key_template":"id","on_update":[{"op":"$inc","path":"count","value":"{{amount}}"}]}]
    , 0, null);
    defer config.deinit(a);
    var first = try std.json.parseFromSlice(std.json.Value, a, "{\"id\":\"a\",\"amount\":1}", .{});
    defer first.deinit();
    var invalid = try std.json.parseFromSlice(std.json.Value, a, "{\"id\":\"b\",\"amount\":\"invalid numeric operand\"}", .{});
    defer invalid.deinit();
    const changes = [_]foreign_mod.ReplicationChange{
        .{ .op = .insert, .checkpoint = @constCast("commit"), .row = first.value },
        .{ .op = .insert, .checkpoint = @constCast("commit"), .row = invalid.value },
    };
    try std.testing.expectError(error.InvalidArgument, applyReplicationTransaction(a, source.source(), "docs", &changes, config, .write, null));
    var result = (try db.lookup(a, "a", .{})).?;
    defer result.deinit(a);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, result.json, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(i64, 0), parsed.value.object.get("count").?.integer);
}

test "metadata replication stream resumes complete durable transactions while derived indexes are unavailable" {
    const alloc = std.testing.allocator;
    const State = struct {
        const Self = @This();
        calls: usize = 0,
        failed: bool = false,
        polls: usize = 0,
        resumed: bool = false,
        external_calls: usize = 0,
        bootstrap_proven: bool = false,

        fn observeBootstrap(raw: *anyopaque, _: Allocator, request: ExternalStreamDestination.Request) !bool {
            const self: *Self = @ptrCast(@alignCast(raw));
            try std.testing.expectEqualStrings("initial", request.checkpoint);
            try std.testing.expectEqual(@as(u64, 9), request.cutover.cutover_authority_id);
            return self.bootstrap_proven;
        }

        fn external(raw: *anyopaque, _: Allocator, request: ExternalStreamDestination.Request) !ExternalStreamDestination.Outcome {
            const self: *Self = @ptrCast(@alignCast(raw));
            self.external_calls += 1;
            try std.testing.expectEqual(@as(u64, 9), request.cutover.cutover_authority_id);
            if (self.external_calls == 1) {
                try std.testing.expectEqualStrings("initial", request.previous_checkpoint.?);
                try std.testing.expectEqualStrings("first-commit", request.checkpoint);
                try std.testing.expectEqual(@as(usize, 1), request.changes.len);
                return .committed;
            }
            try std.testing.expectEqualStrings("first-commit", request.previous_checkpoint.?);
            try std.testing.expectEqualStrings("second-commit", request.checkpoint);
            try std.testing.expectEqual(@as(usize, 2), request.changes.len);
            return if (self.external_calls == 2) .accepted else .committed;
        }

        fn batch(ptr: *anyopaque, _: Allocator, _: []const u8, request: db_mod.types.BatchRequest) !?void {
            // Model a permanently unavailable derived index. The real stream
            // runner must still commit rows and persist its provider frontier.
            if (request.sync_level != .write) return error.EnrichmentWorkerFailed;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            if (!self.failed and self.calls == 2) {
                self.failed = true;
                return error.InjectedDestinationFailure;
            }
            return {};
        }

        const Provider = struct {
            state: *Self,
            fn destroy(ptr: *anyopaque, a: Allocator) void {
                a.destroy(@as(*@This(), @ptrCast(@alignCast(ptr))));
            }
            fn query(_: *anyopaque, _: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
                return .{ .rows = &.{}, .total = 0 };
            }
            fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
                return .{};
            }
            fn poll(ptr: *anyopaque, a: Allocator, params: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                self.state.polls += 1;
                const resumed = params.checkpoint != null and std.mem.eql(u8, params.checkpoint.?, "first-commit");
                self.state.resumed = resumed;
                var arena = std.heap.ArenaAllocator.init(a);
                defer arena.deinit();
                const changes = try a.alloc(foreign_mod.ReplicationChange, if (resumed) 2 else 3);
                var initialized: usize = 0;
                errdefer {
                    for (changes[0..initialized]) |*change| change.deinit(a);
                    a.free(changes);
                }
                for (changes, 0..) |*change, i| {
                    const id = i + @as(usize, if (resumed) 1 else 0);
                    const body = try std.fmt.allocPrint(arena.allocator(), "{{\"id\":\"row-{d}\"}}", .{id});
                    change.* = .{
                        .op = .insert,
                        .checkpoint = try a.dupe(u8, if (id == 0) "first-commit" else "second-commit"),
                    };
                    initialized += 1;
                    change.row = try std.json.parseFromSliceLeaky(std.json.Value, a, body, .{});
                }
                return .{ .changes = changes };
            }
        };
        fn factory(ptr: *anyopaque, a: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned = config;
            defer owned.deinit(a);
            const provider = try a.create(Provider);
            provider.* = .{ .state = @ptrCast(@alignCast(ptr)) };
            return .{ .ptr = provider, .vtable = &.{ .deinit = Provider.destroy, .query = Provider.query, .statistics = Provider.statistics, .poll_changes = Provider.poll } };
        }
    };
    const Sink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,
        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            const owned = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
            errdefer metadata_table_manager.freeReplicationSourceStatus(self.alloc, owned);
            try self.records.append(self.alloc, owned);
        }
        pub fn replicationSourceAuthorityCurrent(_: *@This(), _: []const u8, record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try std.testing.expectEqual(@as(u64, 9), record.cutover_authority_id);
        }

        fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }
    };
    var state: State = .{};
    var registry: foreign_mod.Registry = .{};
    defer registry.deinit(alloc);
    try registry.registerWithContext(alloc, .postgres, &state, State.factory, null);
    var sink: Sink = .{ .alloc = alloc };
    defer sink.deinit();
    var runner: StreamingReplicationRunner = .{
        .alloc = alloc,
        .registry = &registry,
        .write_source = .{ .ptr = &state, .supports_transaction_producers = true, .vtable = &.{ .batch = State.batch, .commit_batch = comptime testSingleTableCommit(State.batch) } },
    };
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
    };
    try std.testing.expectError(error.InjectedDestinationFailure, runner.runTableSourceFromCheckpoint(&sink, table, 0, 0, "", "initial", null));
    const failed = sink.records.items[sink.records.items.len - 1];
    try std.testing.expectEqualStrings("streaming_failed", failed.phase);
    try std.testing.expectEqualStrings("first-commit", failed.checkpoint);
    for (sink.records.items) |record| try std.testing.expect(!std.mem.eql(u8, record.checkpoint, "second-commit"));
    const resumed = try runner.runTableSourceFromCheckpoint(&sink, table, 0, 0, "", failed.checkpoint, null);
    try std.testing.expect(state.resumed);
    try std.testing.expectEqual(@as(usize, 2), resumed.changes_applied);
    try std.testing.expectEqual(@as(usize, 3), state.calls);
    try std.testing.expectEqualStrings("second-commit", sink.records.items[sink.records.items.len - 1].checkpoint);
    var external_table = table;
    external_table.schema_json =
        \\{"base_source":{"kind":"external","table_id":"lake","uri":"file:///lake","format":"iceberg","write_policy":"iceberg_writer","catalog":{"type":"managed"},"row_identity":{"key_columns":["id"]}}}
    ;
    runner.external_destination = .{ .ptr = &state, .apply = State.external };
    var status = failed;
    status.cutover_authority_id = 9;
    try std.testing.expectError(error.SourceOutcomeUnresolved, runner.runTableSourceFromCheckpoint(&sink, external_table, 0, 0, "", "initial", status));
    const pending = sink.records.items[sink.records.items.len - 1];
    try std.testing.expectEqualStrings("first-commit", pending.checkpoint);
    try std.testing.expectEqualStrings("first-commit", pending.stream_checkpoint);
    try std.testing.expectEqualStrings("second-commit", pending.accepted_stream_checkpoint.?);
    _ = try runner.runTableSourceFromCheckpoint(&sink, external_table, 0, 0, "", pending.checkpoint, pending);
    const committed = sink.records.items[sink.records.items.len - 1];
    try std.testing.expectEqualStrings("second-commit", committed.stream_checkpoint);
    try std.testing.expectEqualStrings("second-commit", committed.accepted_stream_checkpoint.?);
    try std.testing.expectEqual(@as(usize, 3), state.external_calls);
    try std.testing.expectEqual(@as(usize, 3), state.calls);
    var bootstrap_runner: SnapshotBackfillRunner = .{
        .alloc = alloc,
        .registry = &registry,
        .write_source = runner.write_source,
        .external_destination = .{ .ptr = &state, .apply = State.external, .bootstrap_committed = State.observeBootstrap },
    };
    var config = try parseReplicationSourceConfig(alloc, external_table.name, external_table.replication_sources_json, 0, null);
    defer config.deinit(alloc);
    var slot: [postgres_identifier_max_len]u8 = undefined;
    var publication: [postgres_identifier_max_len]u8 = undefined;
    status.cutover_intent_id = 8;
    status.cutover_mode = cutover_mode_exported_snapshot;
    status.phase = iceberg_snapshot_publish_pending;
    status.external_table = config.postgres_table;
    status.slot_name = exactCutoverPhysicalResourceName(&slot, config.slot_name, 8, 9);
    status.publication_name = exactCutoverPhysicalResourceName(&publication, config.publication_name, 8, 9);
    status.prepared_checkpoint = "initial";
    status.stream_checkpoint = "";
    status.cutover_config_fingerprint = exactCutoverConfigFingerprint(table.table_id, 0, config);
    status.cutover_provider_identity = @splat(7);
    try std.testing.expectError(error.SourceOutcomeUnresolved, bootstrap_runner.runTableSourceFromStatus(&sink, external_table, 0, 0, status));
    state.bootstrap_proven = true;
    const recovered = try bootstrap_runner.runTableSourceFromStatus(&sink, external_table, 0, 0, status);
    try std.testing.expect(recovered.snapshot_complete);
    const durable = sink.records.items[sink.records.items.len - 1];
    try std.testing.expectEqualStrings("cutover_prepared", durable.phase);
    try std.testing.expectEqualStrings("initial", durable.prepared_checkpoint);
}

test "metadata replication stream applies insert update and delete through bound write source" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-stream";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    _ = try db.batch(.{
        .writes = &[_]db_mod.types.BatchWrite{
            .{ .key = "doc:2", .value = "{\"id\":\"doc:2\",\"name\":\"stale\"}" },
        },
    });

    const StreamCtx = struct {
        served: bool = false,
        observed_slot: [postgres_identifier_max_len]u8 = undefined,
        observed_slot_len: usize = 0,
    };

    const StreamSource = struct {
        ctx: *StreamCtx,
        alloc: Allocator,

        fn destroy(ptr: *anyopaque, _: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = try inner_alloc.alloc(std.json.Value, 0), .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 0, .size_bytes = 0 };
        }

        fn pollChanges(ptr: *anyopaque, inner_alloc: Allocator, params: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const slot_name = params.slot_name orelse return error.InvalidQueryRequest;
            if (slot_name.len > self.ctx.observed_slot.len) return error.InvalidQueryRequest;
            @memcpy(self.ctx.observed_slot[0..slot_name.len], slot_name);
            self.ctx.observed_slot_len = slot_name.len;
            if (self.ctx.served) return .{ .changes = &.{}, .lag_records = 0 };
            self.ctx.served = true;

            const changes = try inner_alloc.alloc(foreign_mod.ReplicationChange, 3);
            changes[0] = .{
                .op = .insert,
                .checkpoint = try inner_alloc.dupe(u8, "lsn:1"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"name\":\"alpha\"}", .{}),
                .commit_timestamp_ms = 1000,
            };
            changes[1] = .{
                .op = .update,
                .checkpoint = try inner_alloc.dupe(u8, "lsn:2"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"name\":\"beta\"}", .{}),
                .commit_timestamp_ms = 1001,
            };
            changes[2] = .{
                .op = .delete,
                .checkpoint = try inner_alloc.dupe(u8, "lsn:3"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:2\",\"name\":\"stale\"}", .{}),
                .commit_timestamp_ms = 1002,
            };
            return .{ .changes = changes, .lag_records = 4, .lag_millis = 40 };
        }

        fn factory(ctx_ptr: *anyopaque, inner_alloc: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned_config = config;
            defer owned_config.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            self.* = .{
                .ctx = @ptrCast(@alignCast(ctx_ptr)),
                .alloc = inner_alloc,
            };
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                    .poll_changes = pollChanges,
                },
            };
        }
    };

    var stream_ctx = StreamCtx{};
    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try registry.registerWithContext(alloc, .postgres, &stream_ctx, StreamSource.factory, null);

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const StatusSink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }

        pub fn replicationSourceAuthorityCurrent(
            self: *@This(),
            _: []const u8,
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            if (!testSinkHasCurrentAuthority(self.records.items, expected))
                return error.ReplicationCutoverAuthorityLost;
        }
    };

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();

    var runner = StreamingReplicationRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
    };

    const physical_slot_name = "antfly_postgres_users_docs_af_0000000000000042";
    const ownership_fingerprint = @as([cutover_config_fingerprint_len]u8, @splat(0x5c));
    const existing_status = metadata_table_manager.ReplicationSourceStatusRecord{
        .table_id = 11,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "users",
        .cutover_mode = cutover_mode_exported_snapshot,
        .slot_name = physical_slot_name,
        .publication_name = "antfly_pub_postgres_users_docs",
        .phase = "cutover_prepared",
        .prepared_checkpoint = "lsn:prepared",
        .cutover_intent_id = 0x42,
        .cutover_authority_id = 0x43,
        .cutover_config_fingerprint = ownership_fingerprint,
        .cutover_provider_identity = @as([cutover_config_fingerprint_len]u8, @splat(0x7a)),
    };
    try status_sink.upsertReplicationSourceStatus(existing_status);
    const summary = try runner.runTableSourceFromCheckpoint(&status_sink, .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
    }, 0, 2, cutover_mode_exported_snapshot, null, existing_status);

    try std.testing.expectEqual(@as(usize, 3), summary.changes_applied);
    try std.testing.expectEqual(@as(usize, 2), summary.writes_applied);
    try std.testing.expectEqual(@as(usize, 1), summary.deletes_applied);
    try std.testing.expect(status_sink.records.items.len >= 3);
    try std.testing.expectEqualStrings("streaming", status_sink.records.items[status_sink.records.items.len - 1].phase);
    try std.testing.expectEqualStrings("lsn:3", status_sink.records.items[status_sink.records.items.len - 1].checkpoint);
    try std.testing.expectEqualStrings("lsn:3", status_sink.records.items[status_sink.records.items.len - 1].stream_checkpoint);
    try std.testing.expectEqual(@as(u64, 2), status_sink.records.items[status_sink.records.items.len - 1].snapshot_offset);
    try std.testing.expectEqualStrings(
        physical_slot_name,
        stream_ctx.observed_slot[0..stream_ctx.observed_slot_len],
    );
    try std.testing.expectEqualStrings(physical_slot_name, status_sink.records.items[status_sink.records.items.len - 1].slot_name);
    try std.testing.expectEqualStrings("antfly_pub_postgres_users_docs", status_sink.records.items[status_sink.records.items.len - 1].publication_name);
    try std.testing.expectEqual(@as(u64, 0x42), status_sink.records.items[status_sink.records.items.len - 1].cutover_intent_id);
    try std.testing.expectEqual(@as(u64, 0x43), status_sink.records.items[status_sink.records.items.len - 1].cutover_authority_id);
    try std.testing.expectEqualSlices(
        u8,
        &(@as([cutover_config_fingerprint_len]u8, @splat(0x7a))),
        &status_sink.records.items[status_sink.records.items.len - 1].cutover_provider_identity,
    );
    try std.testing.expectEqualSlices(
        u8,
        &ownership_fingerprint,
        &status_sink.records.items[status_sink.records.items.len - 1].cutover_config_fingerprint,
    );
    try std.testing.expectEqual(@as(u64, 4), status_sink.records.items[status_sink.records.items.len - 1].lag_records);
    try std.testing.expect(status_sink.records.items[status_sink.records.items.len - 1].lag_millis > 0);
    try std.testing.expectEqual(@as(u64, 1002), status_sink.records.items[status_sink.records.items.len - 1].last_source_commit_at_ms);

    var result_one = (try db.lookup(alloc, "doc:1", .{})).?;
    defer result_one.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, result_one.json, "\"beta\"") != null);
    // No `on_update`/`on_delete` configured: this source is a full mirror,
    // so the delete removes doc:2 entirely rather than leaving the
    // field-stripped `{"id": ...}` stub an older release left behind.
    try std.testing.expect((try db.lookup(alloc, "doc:2", .{})) == null);
}

test "metadata replication stream delete document op removes the full document" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-stream-delete-document";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    _ = try db.batch(.{
        .writes = &[_]db_mod.types.BatchWrite{
            .{ .key = "doc:2", .value = "{\"id\":\"doc:2\",\"name\":\"stale\"}" },
        },
    });

    const StreamSource = struct {
        alloc: Allocator,

        fn destroy(ptr: *anyopaque, _: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = try inner_alloc.alloc(std.json.Value, 0), .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 0, .size_bytes = 0 };
        }

        fn pollChanges(_: *anyopaque, inner_alloc: Allocator, params: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
            _ = params;
            const changes = try inner_alloc.alloc(foreign_mod.ReplicationChange, 1);
            changes[0] = .{
                .op = .delete,
                .checkpoint = try inner_alloc.dupe(u8, "lsn:7"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:2\",\"name\":\"stale\"}", .{}),
            };
            return .{ .changes = changes, .lag_records = 0 };
        }

        fn factory(_: *anyopaque, inner_alloc: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned_config = config;
            defer owned_config.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            self.* = .{ .alloc = inner_alloc };
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                    .poll_changes = pollChanges,
                },
            };
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    var sentinel: u8 = 0;
    try registry.registerWithContext(alloc, .postgres, &sentinel, StreamSource.factory, null);

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const StatusSink = struct {
        fn upsertReplicationSourceStatus(_: *@This(), _: metadata_table_manager.ReplicationSourceStatusRecord) !void {}
    };
    var status_sink = StatusSink{};

    var runner = StreamingReplicationRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
    };

    _ = try runner.runTableSourceFromCheckpoint(&status_sink, .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\",\"on_delete\":[{\"op\":\"$delete_document\"}]}]",
    }, 0, 2, "slot_first", null, null);

    try std.testing.expect((try db.lookup(alloc, "doc:2", .{})) == null);
}

test "metadata replication stream routes matching rows to target tables" {
    const alloc = std.testing.allocator;

    const StreamCtx = struct {
        served: bool = false,
    };

    const StreamSource = struct {
        ctx: *StreamCtx,
        alloc: Allocator,

        fn destroy(ptr: *anyopaque, _: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = try inner_alloc.alloc(std.json.Value, 0), .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 0, .size_bytes = 0 };
        }

        fn pollChanges(ptr: *anyopaque, inner_alloc: Allocator, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.ctx.served) return .{ .changes = &.{}, .lag_records = 0 };
            self.ctx.served = true;

            const changes = try inner_alloc.alloc(foreign_mod.ReplicationChange, 4);
            changes[0] = .{
                .op = .insert,
                .checkpoint = try inner_alloc.dupe(u8, "lsn:20"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"r-1\",\"name\":\"Alice\",\"tier\":\"premium\"}", .{}),
            };
            changes[1] = .{
                .op = .update,
                .before_kind = .full,
                .before_complete = true,
                .before = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"r-2\",\"name\":\"Bob\",\"tier\":\"free\"}", .{}),
                .checkpoint = try inner_alloc.dupe(u8, "lsn:21"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"r-2\",\"name\":\"Bob\",\"tier\":\"free\"}", .{}),
            };
            changes[2] = .{
                .op = .update,
                .before_kind = .full,
                .before_complete = true,
                .before = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"r-3\",\"name\":\"Eve\",\"tier\":\"enterprise\"}", .{}),
                .checkpoint = try inner_alloc.dupe(u8, "lsn:22"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"r-3\",\"name\":\"Eve\",\"tier\":\"enterprise\"}", .{}),
            };
            changes[3] = .{
                .op = .delete,
                .before_complete = true,
                .checkpoint = try inner_alloc.dupe(u8, "lsn:23"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"r-1\",\"name\":\"Alice\",\"tier\":\"premium\"}", .{}),
            };
            return .{ .changes = changes, .lag_records = 0 };
        }

        fn factory(ctx_ptr: *anyopaque, inner_alloc: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned_config = config;
            defer owned_config.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            self.* = .{
                .ctx = @ptrCast(@alignCast(ctx_ptr)),
                .alloc = inner_alloc,
            };
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                    .poll_changes = pollChanges,
                },
            };
        }
    };

    const CaptureWriteSource = struct {
        const CapturedCall = struct {
            table_name: []u8,
            key: []u8,
            upsert: bool,
            delete_document: bool,
            op_paths: [][]u8 = &.{},
        };

        alloc: Allocator,
        calls: std.ArrayListUnmanaged(CapturedCall) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.calls.items) |call| {
                self.alloc.free(call.table_name);
                self.alloc.free(call.key);
                for (call.op_paths) |path| self.alloc.free(path);
                if (call.op_paths.len > 0) self.alloc.free(call.op_paths);
            }
            self.calls.deinit(self.alloc);
        }

        fn source(self: *@This()) table_writes_api.TableWriteSource {
            return .{
                .ptr = self,
                .supports_transaction_producers = true,
                .vtable = &.{
                    .batch = batch,
                    .commit_batch = comptime testSingleTableCommit(batch),
                },
            };
        }

        fn batch(ptr: *anyopaque, _: Allocator, table_name: []const u8, req: db_mod.types.BatchRequest) !?void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (req.transforms.len > 0) {
                for (req.transforms) |doc_transform| {
                    const op_paths = try self.alloc.alloc([]u8, doc_transform.operations.len);
                    errdefer {
                        for (op_paths[0..doc_transform.operations.len]) |path| self.alloc.free(path);
                        self.alloc.free(op_paths);
                    }
                    for (doc_transform.operations, 0..) |op, i| {
                        op_paths[i] = try self.alloc.dupe(u8, op.path);
                    }
                    try self.calls.append(self.alloc, .{
                        .table_name = try self.alloc.dupe(u8, table_name),
                        .key = try self.alloc.dupe(u8, doc_transform.key),
                        .upsert = doc_transform.upsert,
                        .delete_document = false,
                        .op_paths = op_paths,
                    });
                }
            }
            if (req.deletes.len > 0) {
                for (req.deletes) |key| {
                    try self.calls.append(self.alloc, .{
                        .table_name = try self.alloc.dupe(u8, table_name),
                        .key = try self.alloc.dupe(u8, key),
                        .upsert = false,
                        .delete_document = true,
                    });
                }
            }
            return {};
        }
    };

    var stream_ctx = StreamCtx{};
    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try registry.registerWithContext(alloc, .postgres, &stream_ctx, StreamSource.factory, null);

    var capture = CaptureWriteSource{ .alloc = alloc };
    defer capture.deinit();

    const StatusSink = struct {
        fn upsertReplicationSourceStatus(_: *@This(), _: metadata_table_manager.ReplicationSourceStatusRecord) !void {}
    };
    var status_sink = StatusSink{};

    var runner = StreamingReplicationRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = capture.source(),
    };

    const summary = try runner.runTableSourceFromCheckpoint(&status_sink, .{
        .table_id = 11,
        .name = "cdc_routes_router",
        .replication_sources_json =
        \\[{
        \\  "type":"postgres",
        \\  "dsn":"postgres://db",
        \\  "postgres_table":"users",
        \\  "key_template":"id",
        \\  "on_update":[{"op":"$set","path":"ignored","value":"true"}],
        \\  "_antfly_destination_authorization_v1":{"principal":"service:auth-disabled","signature":"auth-disabled","destinations":["premium_users","free_users"]},
        \\  "routes":[
        \\    {
        \\      "target_table":"premium_users",
        \\      "where":{"term":"premium","field":"tier"},
        \\      "on_update":[{"op":"$set","path":"name","value":"{{name}}"}],
        \\      "on_delete":[{"op":"$delete_document"}]
        \\    },
        \\    {
        \\      "target_table":"free_users",
        \\      "where":{"term":"free","field":"tier"}
        \\    }
        \\  ]
        \\}]
        ,
    }, 0, 2, "slot_first", null, null);

    try std.testing.expectEqual(@as(usize, 4), summary.changes_applied);
    try std.testing.expectEqual(@as(usize, 2), summary.writes_applied);
    try std.testing.expectEqual(@as(usize, 1), summary.deletes_applied);
    try std.testing.expectEqual(@as(usize, 3), capture.calls.items.len);

    try std.testing.expectEqualStrings("premium_users", capture.calls.items[0].table_name);
    try std.testing.expectEqualStrings("r-1", capture.calls.items[0].key);
    try std.testing.expect(capture.calls.items[0].upsert);
    try std.testing.expectEqual(@as(usize, 1), capture.calls.items[0].op_paths.len);
    try std.testing.expectEqualStrings("name", capture.calls.items[0].op_paths[0]);

    try std.testing.expectEqualStrings("free_users", capture.calls.items[1].table_name);
    try std.testing.expectEqualStrings("r-2", capture.calls.items[1].key);
    try std.testing.expect(capture.calls.items[1].upsert);
    try std.testing.expectEqual(@as(usize, 3), capture.calls.items[1].op_paths.len);

    try std.testing.expectEqualStrings("premium_users", capture.calls.items[2].table_name);
    try std.testing.expectEqualStrings("r-1", capture.calls.items[2].key);
    try std.testing.expect(capture.calls.items[2].delete_document);
}

test "metadata replication stream applies configured update and derived delete transforms" {
    const alloc = std.testing.allocator;
    const path = "/tmp/antfly-metadata-replication-stream-transforms";

    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    _ = try db.batch(.{
        .writes = &[_]db_mod.types.BatchWrite{
            .{ .key = "doc:9", .value = "{\"id\":\"doc:9\",\"name\":\"before\",\"age\":7,\"stale\":true}" },
        },
    });

    const StreamCtx = struct {
        calls: usize = 0,
    };

    const StreamSource = struct {
        ctx: *StreamCtx,
        alloc: Allocator,

        fn destroy(ptr: *anyopaque, _: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = try inner_alloc.alloc(std.json.Value, 0), .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 0, .size_bytes = 0 };
        }

        fn pollChanges(ptr: *anyopaque, inner_alloc: Allocator, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.ctx.calls += 1;
            if (self.ctx.calls == 1) {
                const changes = try inner_alloc.alloc(foreign_mod.ReplicationChange, 1);
                changes[0] = .{
                    .op = .update,
                    .checkpoint = try inner_alloc.dupe(u8, "lsn:10"),
                    .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:9\",\"name\":\"after\",\"profile\":{\"city\":\"sf\"}}", .{}),
                };
                return .{ .changes = changes, .lag_records = 0 };
            }
            const changes = try inner_alloc.alloc(foreign_mod.ReplicationChange, 1);
            changes[0] = .{
                .op = .delete,
                .checkpoint = try inner_alloc.dupe(u8, "lsn:11"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:9\",\"name\":\"after\",\"profile\":{\"city\":\"sf\"}}", .{}),
            };
            return .{ .changes = changes, .lag_records = 0 };
        }

        fn factory(ctx_ptr: *anyopaque, inner_alloc: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned_config = config;
            defer owned_config.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            self.* = .{
                .ctx = @ptrCast(@alignCast(ctx_ptr)),
                .alloc = inner_alloc,
            };
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                    .poll_changes = pollChanges,
                },
            };
        }
    };

    var ctx = StreamCtx{};
    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try registry.registerWithContext(alloc, .postgres, &ctx, StreamSource.factory, null);

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);
    const StatusSink = struct {
        fn upsertReplicationSourceStatus(_: *@This(), _: metadata_table_manager.ReplicationSourceStatusRecord) !void {}
    };
    var status_sink = StatusSink{};

    var runner = StreamingReplicationRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
    };

    _ = try runner.runTableSourceFromCheckpoint(&status_sink, .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\",\"on_update\":[{\"op\":\"$set\",\"path\":\"name\",\"value\":\"{{name}}\"},{\"op\":\"$min\",\"path\":\"age\",\"value\":5},{\"op\":\"$merge\",\"value\":\"{{profile}}\"}],\"on_delete\":[{\"op\":\"$unset\",\"path\":\"name\"},{\"op\":\"$unset\",\"path\":\"city\"}]}]",
    }, 0, 2, "slot_first", null, null);

    var after_update = (try db.lookup(alloc, "doc:9", .{})).?;
    defer after_update.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, after_update.json, "\"after\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, after_update.json, "\"city\":\"sf\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, after_update.json, "\"stale\":true") != null);
    try std.testing.expect(std.mem.indexOf(u8, after_update.json, "\"age\":5") != null);

    _ = try runner.runTableSourceFromCheckpoint(&status_sink, .{
        .table_id = 11,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\",\"on_update\":[{\"op\":\"$set\",\"path\":\"name\",\"value\":\"{{name}}\"},{\"op\":\"$min\",\"path\":\"age\",\"value\":5},{\"op\":\"$merge\",\"value\":\"{{profile}}\"}],\"on_delete\":[{\"op\":\"$unset\",\"path\":\"name\"},{\"op\":\"$unset\",\"path\":\"city\"}]}]",
    }, 0, 2, "slot_first", "lsn:10", null);

    var after_delete = (try db.lookup(alloc, "doc:9", .{})).?;
    defer after_delete.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, after_delete.json, "\"name\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, after_delete.json, "\"city\"") == null);
    try std.testing.expect(std.mem.indexOf(u8, after_delete.json, "\"stale\":true") != null);
}

test "metadata replication stream scopes bind the exact managed cutover" {
    const record: metadata_table_manager.ReplicationSourceStatusRecord = .{
        .table_id = 1,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .slot_name = "slot_a",
        .publication_name = "publication_a",
        .cutover_intent_id = 1,
        .cutover_authority_id = 2,
        .cutover_config_fingerprint = @splat(3),
        .cutover_provider_identity = @splat(4),
    };
    const page = try SnapshotPageTransaction.init(record, 0, 50);
    try std.testing.expectEqualDeep(page, try SnapshotPageTransaction.init(record, 0, 50));
    try std.testing.expectEqual(@as(u64, 50 * std.time.ns_per_ms), page.begin_ns);
    try std.testing.expect(!std.meta.eql(page.id, (try SnapshotPageTransaction.init(record, 1, 50)).id));
    var snapshot = record;
    snapshot.prepared_checkpoint = "lsn:0/10";
    const source = @import("source_control.zig");
    const payload = try source.nativeSnapshotPageDigest(snapshot, 0, 1, true, "cursor", "[{}]");
    try std.testing.expectEqual(payload, try source.nativeSnapshotPageDigest(snapshot, 0, 1, true, "cursor", "[{}]"));
    try std.testing.expect(!std.meta.eql(payload, try source.nativeSnapshotPageDigest(snapshot, 0, 1, false, "cursor", "[{}]")));
    try std.testing.expect(!std.meta.eql(payload, try source.nativeSnapshotPageDigest(snapshot, 0, 1, true, "other", "[{}]")));
    snapshot.prepared_checkpoint = "lsn:0/11";
    try std.testing.expect(!std.meta.eql(payload, try source.nativeSnapshotPageDigest(snapshot, 0, 1, true, "cursor", "[{}]")));
    var retried = record;
    retried.snapshot_page_attempt = 1;
    try std.testing.expectEqual(try source.nativeSnapshotPageId(record, 0), try source.nativeSnapshotPageId(retried, 0));
    try std.testing.expect(!std.meta.eql(page.id, try source.nativeSnapshotTransactionId(retried, 0)));
    const binding = try nativeSourceProviderBinding(record);
    var changed = record;
    changed.cutover_authority_id += 1;
    try std.testing.expect(!std.meta.eql(binding, try nativeSourceProviderBinding(changed)));
    changed = record;
    changed.slot_name = "slot_b";
    try std.testing.expect(!std.meta.eql(binding, try nativeSourceProviderBinding(changed)));
    changed.slot_name = "";
    try std.testing.expectError(error.ReplicationCutoverAuthorityLost, nativeSourceProviderBinding(changed));
}

test "metadata replication stream coordinator waits for snapshot completion and resumes checkpoints" {
    const alloc = std.testing.allocator;

    const StreamCtx = struct {
        poll_calls: usize = 0,
        next_checkpoint: []const u8 = "lsn:5",
        checkpoints: std.ArrayListUnmanaged([]u8) = .empty,

        pub fn deinit(self: *@This(), inner_alloc: Allocator) void {
            for (self.checkpoints.items) |checkpoint| inner_alloc.free(checkpoint);
            self.checkpoints.deinit(inner_alloc);
        }
    };

    const StreamSource = struct {
        ctx: *StreamCtx,
        alloc: Allocator,

        fn destroy(ptr: *anyopaque, _: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = try inner_alloc.alloc(std.json.Value, 0), .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 0, .size_bytes = 0 };
        }

        fn pollChanges(ptr: *anyopaque, inner_alloc: Allocator, params: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.ctx.poll_calls += 1;
            try self.ctx.checkpoints.append(inner_alloc, if (params.checkpoint) |checkpoint| try inner_alloc.dupe(u8, checkpoint) else try inner_alloc.dupe(u8, ""));

            if (self.ctx.poll_calls == 1) {
                const changes = try inner_alloc.alloc(foreign_mod.ReplicationChange, 1);
                changes[0] = .{
                    .op = .insert,
                    .checkpoint = try inner_alloc.dupe(u8, self.ctx.next_checkpoint),
                    .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"name\":\"alpha\"}", .{}),
                };
                return .{ .changes = changes, .lag_records = 0 };
            }
            return .{ .changes = &.{}, .lag_records = 0 };
        }

        fn factory(ctx_ptr: *anyopaque, inner_alloc: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned_config = config;
            defer owned_config.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            self.* = .{
                .ctx = @ptrCast(@alignCast(ctx_ptr)),
                .alloc = inner_alloc,
            };
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                    .poll_changes = pollChanges,
                },
            };
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    var stream_ctx = StreamCtx{};
    defer stream_ctx.deinit(alloc);
    try registry.registerWithContext(alloc, .postgres, &stream_ctx, StreamSource.factory, null);

    const NullSource = struct {
        var sentinel: u8 = 0;
        var commits: usize = 0;

        fn batch(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            commits += 1;
            return {};
        }
    };

    const FakeService = struct {
        alloc: Allocator,
        table: metadata_table_manager.TableRecord,
        statuses: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,
        legacy_allowed: bool = true,
        close_at: ReplicationLifecyclePhase = .stream_polled,
        upserts: usize = 0,
        recoveries: usize = 0,
        handover_attempts: usize = 0,
        pub fn beginLegacyReplicationHandover(self: *@This(), _: Allocator, _: []const metadata_table_manager.TableRecord, _: Allocator, _: *?@import("source_control.zig").ProducerCounts, _: metadata_table_manager.TableRecord, _: metadata_table_manager.ReplicationSourceStatusRecord, _: WorkContext) anyerror!bool {
            self.handover_attempts += 1;
            return error.ReadUnavailable;
        }
        pub fn legacyReplicationSourceIntakeAllowed(self: *@This(), _: u64, _: u32, _: [32]u8) !bool {
            return self.legacy_allowed;
        }
        pub fn recoverNativeReplicationSource(self: *@This(), _: Allocator, _: *StreamingReplicationRunner, table: metadata_table_manager.TableRecord, ordinal: u32, deadline_ns: ?u64) !void {
            try std.testing.expect(!self.legacy_allowed);
            try std.testing.expectEqual(self.table.table_id, table.table_id);
            try std.testing.expectEqual(@as(u32, 0), ordinal);
            try std.testing.expect(deadline_ns != null);
            self.recoveries += 1;
        }
        fn handover(ptr: *anyopaque, event: ReplicationLifecycleEvent) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (event.phase == self.close_at) self.legacy_allowed = false;
        }

        pub fn deinit(self: *@This()) void {
            for (self.statuses.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.statuses.deinit(self.alloc);
        }

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = self.table.table_id,
                .name = try inner_alloc.dupe(u8, self.table.name),
                .replication_sources_json = try inner_alloc.dupe(u8, self.table.replication_sources_json),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            return try inner_alloc.alloc(metadata_table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.items.len);
            for (self.statuses.items, 0..) |record, i| {
                out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            }
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            self.upserts += 1;
            for (self.statuses.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.statuses.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    NullSource.commits = 0;
    var service: FakeService = .{
        .alloc = alloc,
        .table = .{
            .table_id = 22,
            .name = "docs",
            .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
        },
    };
    defer service.deinit();

    try service.upsertReplicationSourceStatus(.{
        .table_id = 22,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "users",
        .slot_name = "antfly_postgres_users_docs",
        .publication_name = "antfly_pub_postgres_users_docs",
        .phase = "cutover_prepared",
        .checkpoint = "snapshot_offset:2",
        .snapshot_offset = 2,
        .prepared_checkpoint = "lsn:prepared",
        .last_error = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });

    var coordinator = StreamingReplicationCoordinator{
        .alloc = alloc,
        .runner = .{
            .alloc = alloc,
            .registry = &registry,
            .write_source = .{
                .ptr = &NullSource.sentinel,
                .supports_transaction_producers = true,
                .vtable = &.{
                    .batch = NullSource.batch,
                    .commit_batch = comptime testSingleTableCommit(NullSource.batch),
                },
            },
        },
    };

    const first = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), first.tables_considered);
    try std.testing.expectEqual(@as(usize, 1), first.sources_considered);
    try std.testing.expectEqual(@as(usize, 0), first.sources_started);
    try std.testing.expectEqual(@as(usize, 1), first.sources_resumed);
    try std.testing.expectEqual(@as(usize, 1), first.sources_polled);
    try std.testing.expectEqual(@as(usize, 1), first.changes_applied);
    try std.testing.expectEqual(@as(usize, 1), stream_ctx.poll_calls);
    try std.testing.expectEqualStrings("lsn:prepared", stream_ctx.checkpoints.items[0]);
    try std.testing.expectEqualStrings("streaming", service.statuses.items[0].phase);
    try std.testing.expectEqualStrings("lsn:5", service.statuses.items[0].checkpoint);
    try std.testing.expectEqualStrings("lsn:prepared", service.statuses.items[0].prepared_checkpoint);
    try std.testing.expectEqualStrings("lsn:5", service.statuses.items[0].stream_checkpoint);
    try std.testing.expectEqual(@as(u64, 2), service.statuses.items[0].snapshot_offset);

    const second = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), second.sources_resumed);
    try std.testing.expectEqual(@as(usize, 1), second.sources_polled);
    try std.testing.expectEqual(@as(usize, 2), stream_ctx.poll_calls);
    try std.testing.expectEqual(@as(usize, 2), service.handover_attempts);
    try std.testing.expectEqualStrings("lsn:5", stream_ctx.checkpoints.items[1]);
    try std.testing.expectEqualStrings("lsn:prepared", service.statuses.items[0].prepared_checkpoint);
    try std.testing.expectEqualStrings("lsn:5", service.statuses.items[0].stream_checkpoint);
    coordinator.runner.lifecycle_hook = .{ .ptr = &service, .reach_fn = FakeService.handover };
    stream_ctx.next_checkpoint = "lsn:6";
    for ([_]ReplicationLifecyclePhase{ .stream_polled, .stream_change_applied }) |phase| {
        service.legacy_allowed = true;
        service.close_at = phase;
        stream_ctx.poll_calls = 0;
        const commits_before = NullSource.commits;
        const upserts_before = service.upserts;
        try std.testing.expectError(error.SourcePendingWork, coordinator.runner.runTableSourceFromCheckpoint(&service, service.table, 0, 2, "exported_snapshot", "lsn:5", service.statuses.items[0]));
        try std.testing.expect(!service.legacy_allowed);
        if (phase == .stream_polled) try std.testing.expectEqual(commits_before, NullSource.commits) else try std.testing.expect(NullSource.commits > commits_before);
        try std.testing.expectEqual(upserts_before, service.upserts);
        try std.testing.expectEqualStrings("streaming", service.statuses.items[0].phase);
        try std.testing.expectEqualStrings("lsn:5", service.statuses.items[0].stream_checkpoint);
    }
    service.legacy_allowed = true;
    service.close_at = .stream_polled;
    stream_ctx.poll_calls = 1; // The provider's next poll returns no changes.
    const idle_upserts_before = service.upserts;
    const idle_commits_before = NullSource.commits;
    try std.testing.expectError(error.SourcePendingWork, coordinator.runner.runTableSourceFromCheckpoint(&service, service.table, 0, 2, "exported_snapshot", "lsn:5", service.statuses.items[0]));
    try std.testing.expectEqual(idle_upserts_before, service.upserts);
    try std.testing.expectEqual(idle_commits_before, NullSource.commits);

    const polls_before_recovery = stream_ctx.poll_calls;
    const recovery_round = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), recovery_round.sources_skipped_destination_actor);
    try std.testing.expectEqual(@as(usize, 1), service.recoveries);
    try std.testing.expectEqual(polls_before_recovery, stream_ctx.poll_calls);
    try std.testing.expectEqual(idle_upserts_before, service.upserts);
    try std.testing.expectEqual(idle_commits_before, NullSource.commits);
}

test "metadata replication stream coordinator recovers after transient polling failure" {
    const alloc = std.testing.allocator;

    const StreamCtx = struct {
        poll_calls: usize = 0,
    };

    const StreamSource = struct {
        ctx: *StreamCtx,
        alloc: Allocator,

        fn destroy(ptr: *anyopaque, _: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = try inner_alloc.alloc(std.json.Value, 0), .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 0, .size_bytes = 0 };
        }

        fn pollChanges(ptr: *anyopaque, inner_alloc: Allocator, params: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            _ = params;
            self.ctx.poll_calls += 1;
            if (self.ctx.poll_calls == 1) return error.ForeignQueryFailed;

            const changes = try inner_alloc.alloc(foreign_mod.ReplicationChange, 1);
            changes[0] = .{
                .op = .insert,
                .checkpoint = try inner_alloc.dupe(u8, "lsn:9"),
                .row = try std.json.parseFromSliceLeaky(std.json.Value, inner_alloc, "{\"id\":\"doc:1\",\"name\":\"recovered\"}", .{}),
                .lag_records = 2,
                .commit_timestamp_ms = 1005,
            };
            return .{ .changes = changes, .lag_records = 2, .lag_millis = 25 };
        }

        fn factory(ctx_ptr: *anyopaque, inner_alloc: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned_config = config;
            defer owned_config.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            self.* = .{
                .ctx = @ptrCast(@alignCast(ctx_ptr)),
                .alloc = inner_alloc,
            };
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                    .poll_changes = pollChanges,
                },
            };
        }
    };

    const NullSource = struct {
        var sentinel: u8 = 0;

        fn batch(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return {};
        }
    };

    const StatusSink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn latest(self: *@This()) metadata_table_manager.ReplicationSourceStatusRecord {
            return self.records.items[self.records.items.len - 1];
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.records.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    const FakeService = struct {
        alloc: Allocator,
        statuses: *StatusSink,

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = 22,
                .name = try inner_alloc.dupe(u8, "docs"),
                .replication_sources_json = try inner_alloc.dupe(u8, "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]"),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            return try inner_alloc.alloc(metadata_table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.records.items.len);
            for (self.statuses.records.items, 0..) |record, i| {
                out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            }
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try self.statuses.upsertReplicationSourceStatus(record);
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    var stream_ctx = StreamCtx{};
    try registry.registerWithContext(alloc, .postgres, &stream_ctx, StreamSource.factory, null);

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();
    try status_sink.upsertReplicationSourceStatus(.{
        .table_id = 22,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "users",
        .slot_name = "antfly_postgres_users_docs",
        .publication_name = "antfly_pub_postgres_users_docs",
        .phase = "cutover_prepared",
        .checkpoint = "snapshot_offset:1",
        .snapshot_offset = 1,
        .prepared_checkpoint = "lsn:prepared",
        .cutover_mode = "exported_snapshot",
        .last_error = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });

    var service = FakeService{ .alloc = alloc, .statuses = &status_sink };
    var coordinator = StreamingReplicationCoordinator{
        .alloc = alloc,
        .runner = .{
            .alloc = alloc,
            .registry = &registry,
            .write_source = .{
                .ptr = &NullSource.sentinel,
                .supports_transaction_producers = true,
                .vtable = &.{
                    .batch = NullSource.batch,
                    .commit_batch = comptime testSingleTableCommit(NullSource.batch),
                },
            },
        },
    };

    // A source's failure is recorded on its status and ends only that
    // source's turn; the round itself completes.
    const failed_round = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), failed_round.sources_failed);
    try std.testing.expectEqual(@as(usize, 0), failed_round.sources_polled);
    try std.testing.expectEqualStrings("streaming_failed", status_sink.latest().phase);
    try std.testing.expect(status_sink.latest().last_error.len > 0);
    try std.testing.expectEqualStrings("retryable", status_sink.latest().failure_class);
    try std.testing.expectEqualStrings("lsn:prepared", status_sink.latest().prepared_checkpoint);

    const recovery = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), recovery.sources_resumed);
    try std.testing.expectEqual(@as(usize, 1), recovery.sources_polled);
    try std.testing.expectEqual(@as(usize, 1), recovery.changes_applied);
    try std.testing.expectEqualStrings("streaming", status_sink.latest().phase);
    try std.testing.expectEqualStrings("lsn:9", status_sink.latest().stream_checkpoint);
    try std.testing.expectEqualStrings("", status_sink.latest().last_error);
    try std.testing.expectEqualStrings("", status_sink.latest().failure_class);
    try std.testing.expectEqual(@as(u64, 2), status_sink.latest().lag_records);
    try std.testing.expect(status_sink.latest().lag_millis > 0);
    try std.testing.expectEqual(@as(u64, 1005), status_sink.latest().last_source_commit_at_ms);
}

test "metadata replication stream production round entry point rotates across the full table and source sequence so slow sources in one table cannot starve a second table" {
    const alloc = std.testing.allocator;

    const StreamCtx = struct {};
    var stream_ctx = StreamCtx{};

    const StreamSource = struct {
        ctx: *StreamCtx,
        alloc: Allocator,

        fn destroy(ptr: *anyopaque, _: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = try inner_alloc.alloc(std.json.Value, 0), .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 0, .size_bytes = 0 };
        }

        fn pollChanges(ptr: *anyopaque, _: Allocator, params: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
            _ = ptr;
            // Two sources in the first table each block past the round's
            // quantum -- the streaming counterpart of the snapshot fairness
            // test above. A cursor that only wraps within the table it last
            // visited would alternate between them forever and never reach
            // the second table's source.
            if (std.mem.indexOf(u8, params.table, "slow_a") != null or
                std.mem.indexOf(u8, params.table, "slow_b") != null)
            {
                platform_time.sleepNs(2000 * std.time.ns_per_ms);
                return error.ForeignQueryFailed;
            }
            return .{ .changes = &.{}, .lag_records = 0 };
        }

        fn factory(ctx_ptr: *anyopaque, inner_alloc: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned_config = config;
            defer owned_config.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            self.* = .{
                .ctx = @ptrCast(@alignCast(ctx_ptr)),
                .alloc = inner_alloc,
            };
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                    .poll_changes = pollChanges,
                },
            };
        }
    };

    const NullSource = struct {
        var sentinel: u8 = 0;

        fn batch(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return {};
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try registry.registerWithContext(alloc, .postgres, &stream_ctx, StreamSource.factory, null);

    const FakeService = struct {
        alloc: Allocator,
        tables: [2]metadata_table_manager.TableRecord,
        statuses: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.statuses.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.statuses.deinit(self.alloc);
        }

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, self.tables.len);
            for (self.tables, 0..) |table, i| {
                out[i] = .{
                    .table_id = table.table_id,
                    .name = try inner_alloc.dupe(u8, table.name),
                    .replication_sources_json = try inner_alloc.dupe(u8, table.replication_sources_json),
                };
            }
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            return try inner_alloc.alloc(metadata_table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.items.len);
            for (self.statuses.items, 0..) |record, i| out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.statuses.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.statuses.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    var service: FakeService = .{
        .alloc = alloc,
        .tables = .{
            .{
                .table_id = 22,
                .name = "docs",
                .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"slow_a\",\"key_template\":\"id\"}," ++
                    "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast\",\"key_template\":\"id\"}," ++
                    "{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"slow_b\",\"key_template\":\"id\"}]",
            },
            .{
                .table_id = 23,
                .name = "orders",
                .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"fast_2\",\"key_template\":\"id\"}]",
            },
        },
    };
    defer service.deinit();

    for ([_]u32{ 0, 1, 2 }) |ordinal| {
        try service.upsertReplicationSourceStatus(.{
            .table_id = 22,
            .source_ordinal = ordinal,
            .source_kind = "postgres",
            .external_table = "docs",
            .phase = "cutover_prepared",
            .cutover_mode = "exported_snapshot",
            .checkpoint = "snapshot_offset:1",
            .snapshot_offset = 1,
            .prepared_checkpoint = "lsn:prepared",
            .last_error = "",
            .lag_records = 0,
            .updated_at_ms = 1,
        });
    }
    try service.upsertReplicationSourceStatus(.{
        .table_id = 23,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "orders",
        .phase = "cutover_prepared",
        .cutover_mode = "exported_snapshot",
        .checkpoint = "snapshot_offset:1",
        .snapshot_offset = 1,
        .prepared_checkpoint = "lsn:prepared",
        .last_error = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });

    // Exercise the production entry point for the same reason the snapshot
    // fairness test does: standalone's scheduler and cluster metadata's
    // leader both call this exact function once per round, holding one
    // `SourceRoundCursor` across rounds.
    var cursor: SourceRoundCursor = .{};
    const runner_config = StreamingReplicationRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = .{
            .ptr = &NullSource.sentinel,
            .supports_transaction_producers = true,
            .vtable = &.{
                .batch = NullSource.batch,
                .commit_batch = comptime testSingleTableCommit(NullSource.batch),
            },
        },
    };
    const quantum_ns: u64 = 500 * std.time.ns_per_ms;

    // Round 1: the first table's first source (slow_a) alone blocks past
    // the quantum.
    const round1 = try runStreamingRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 1), round1.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), round1.sources_failed);
    try std.testing.expect(cursor.valid);
    try std.testing.expectEqual(@as(u64, 22), cursor.table_id);
    try std.testing.expectEqual(@as(u32, 1), cursor.source_ordinal);

    // Round 2: resumes at the first table's second source (fast, polls
    // cleanly), then its third (slow_b, blocks past the quantum again). A
    // cursor that only wrapped within the first table would land back on
    // slow_a and never reach the second table; instead the round moves on
    // to the second table and is cut off there by the same expired
    // quantum, leaving the cursor pointing at the second table.
    const round2 = try runStreamingRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 2), round2.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), round2.sources_polled);
    try std.testing.expectEqual(@as(usize, 1), round2.sources_failed);
    try std.testing.expect(cursor.valid);
    try std.testing.expectEqual(@as(u64, 23), cursor.table_id);
    try std.testing.expectEqual(@as(u32, 0), cursor.source_ordinal);

    // Round 3: the second table's only source finally polls and succeeds --
    // within three rounds, every source, including the second table's, has
    // been attempted, and the fast ones have completed.
    const round3 = try runStreamingRound(alloc, &service, runner_config, quantum_ns, &cursor);
    try std.testing.expectEqual(@as(usize, 2), round3.sources_considered);
    try std.testing.expectEqual(@as(usize, 1), round3.sources_polled);
    try std.testing.expectEqual(@as(usize, 1), round3.sources_failed);

    var saw_fast_table1_polled = false;
    var saw_fast_table2_polled = false;
    for (service.statuses.items) |record| {
        if (record.table_id == 22 and record.source_ordinal == 1 and std.mem.eql(u8, record.phase, "streaming")) saw_fast_table1_polled = true;
        if (record.table_id == 23 and record.source_ordinal == 0 and std.mem.eql(u8, record.phase, "streaming")) saw_fast_table2_polled = true;
    }
    try std.testing.expect(saw_fast_table1_polled and saw_fast_table2_polled);
}

test "metadata replication stream coordinator marks missing slot as terminal failure" {
    const alloc = std.testing.allocator;

    const StreamSource = struct {
        alloc: Allocator,

        fn destroy(ptr: *anyopaque, _: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.alloc.destroy(self);
        }

        fn query(_: *anyopaque, inner_alloc: Allocator, _: foreign_mod.QueryParams) !foreign_mod.QueryResult {
            return .{ .rows = try inner_alloc.alloc(std.json.Value, 0), .total = 0 };
        }

        fn statistics(_: *anyopaque, _: []const u8) !foreign_mod.TableStatistics {
            return .{ .row_count = 0, .size_bytes = 0 };
        }

        fn pollChanges(_: *anyopaque, _: Allocator, _: foreign_mod.ReplicationPollParams) !foreign_mod.ReplicationPollResult {
            return error.ForeignReplicationSlotMissing;
        }

        fn factory(_: *anyopaque, inner_alloc: Allocator, config: foreign_mod.Config) !foreign_mod.Source {
            var owned_config = config;
            defer owned_config.deinit(inner_alloc);
            const self = try inner_alloc.create(@This());
            self.* = .{ .alloc = inner_alloc };
            return .{
                .ptr = self,
                .vtable = &.{
                    .deinit = destroy,
                    .query = query,
                    .statistics = statistics,
                    .poll_changes = pollChanges,
                },
            };
        }
    };

    const NullSource = struct {
        var sentinel: u8 = 0;

        fn batch(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return {};
        }
    };

    const StatusSink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn latest(self: *@This()) metadata_table_manager.ReplicationSourceStatusRecord {
            return self.records.items[self.records.items.len - 1];
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.records.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }
    };

    const FakeService = struct {
        statuses: *StatusSink,

        pub fn metadataStatus(_: *@This()) !metadata_api.MetadataStatus {
            return .{ .metadata_group_id = 1, .metrics = .{} };
        }

        pub fn listProjectedTables(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.TableRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.TableRecord, 1);
            out[0] = .{
                .table_id = 22,
                .name = try inner_alloc.dupe(u8, "docs"),
                .replication_sources_json = try inner_alloc.dupe(u8, "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]"),
            };
            return out;
        }

        pub fn freeProjectedTables(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.TableRecord) void {
            for (records) |record| {
                inner_alloc.free(record.name);
                inner_alloc.free(record.replication_sources_json);
            }
            inner_alloc.free(records);
        }

        pub fn listProjectedRanges(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.RangeRecord {
            return try inner_alloc.alloc(metadata_table_manager.RangeRecord, 0);
        }

        pub fn freeProjectedRanges(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.RangeRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedStores(_: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.StoreRecord {
            return try inner_alloc.alloc(metadata_table_manager.StoreRecord, 0);
        }

        pub fn freeProjectedStores(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.StoreRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator) ![]raft_reconciler.PlacementIntent {
            return try inner_alloc.alloc(raft_reconciler.PlacementIntent, 0);
        }

        pub fn freeProjectedPlacementIntents(_: *@This(), inner_alloc: Allocator, records: []raft_reconciler.PlacementIntent) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.SplitTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.SplitTransitionRecord, 0);
        }

        pub fn freeProjectedSplitTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.SplitTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator) ![]metadata_transition_state.MergeTransitionRecord {
            return try inner_alloc.alloc(metadata_transition_state.MergeTransitionRecord, 0);
        }

        pub fn freeProjectedMergeTransitions(_: *@This(), inner_alloc: Allocator, records: []metadata_transition_state.MergeTransitionRecord) void {
            inner_alloc.free(records);
        }

        pub fn listProjectedReplicationSourceStatuses(self: *@This(), inner_alloc: Allocator) ![]metadata_table_manager.ReplicationSourceStatusRecord {
            const out = try inner_alloc.alloc(metadata_table_manager.ReplicationSourceStatusRecord, self.statuses.records.items.len);
            for (self.statuses.records.items, 0..) |record, i| {
                out[i] = try metadata_table_manager.cloneReplicationSourceStatus(inner_alloc, record);
            }
            return out;
        }

        pub fn freeProjectedReplicationSourceStatuses(_: *@This(), inner_alloc: Allocator, records: []metadata_table_manager.ReplicationSourceStatusRecord) void {
            for (records) |record| metadata_table_manager.freeReplicationSourceStatus(inner_alloc, record);
            if (records.len > 0) inner_alloc.free(records);
        }

        pub fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            try self.statuses.upsertReplicationSourceStatus(record);
        }
    };

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try registry.registerWithContext(alloc, .postgres, undefined, StreamSource.factory, null);

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();
    try status_sink.upsertReplicationSourceStatus(.{
        .table_id = 22,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .external_table = "users",
        .slot_name = "antfly_postgres_users_docs",
        .publication_name = "antfly_pub_postgres_users_docs",
        .phase = "streaming",
        .checkpoint = "lsn:10",
        .snapshot_offset = 1,
        .prepared_checkpoint = "lsn:prepared",
        .stream_checkpoint = "lsn:10",
        .cutover_mode = "exported_snapshot",
        .last_error = "",
        .failure_class = "",
        .lag_records = 0,
        .updated_at_ms = 1,
    });

    var service = FakeService{ .statuses = &status_sink };
    var coordinator = StreamingReplicationCoordinator{
        .alloc = alloc,
        .runner = .{
            .alloc = alloc,
            .registry = &registry,
            .write_source = .{
                .ptr = &NullSource.sentinel,
                .supports_transaction_producers = true,
                .vtable = &.{
                    .batch = NullSource.batch,
                    .commit_batch = comptime testSingleTableCommit(NullSource.batch),
                },
            },
        },
    };

    // A source's failure is recorded on its status and ends only that
    // source's turn; the round itself completes.
    const failed_round = try coordinator.runRound(&service);
    try std.testing.expectEqual(@as(usize, 1), failed_round.sources_failed);
    try std.testing.expectEqual(@as(usize, 0), failed_round.sources_polled);
    try std.testing.expectEqualStrings("streaming_failed", status_sink.latest().phase);
    try std.testing.expectEqualStrings("terminal", status_sink.latest().failure_class);
    try std.testing.expectEqualStrings("ForeignReplicationSlotMissing", status_sink.latest().last_error);
    try std.testing.expectEqual(@as(u64, 1), status_sink.latest().consecutive_failures);
    try std.testing.expectEqualStrings("lsn:prepared", status_sink.latest().prepared_checkpoint);
    try std.testing.expectEqualStrings("lsn:10", status_sink.latest().stream_checkpoint);
}

fn parseSqlSuffixUsize(sql_text: []const u8, marker: []const u8) ?usize {
    const start = std.mem.indexOf(u8, sql_text, marker) orelse return null;
    const value_start = start + marker.len;
    var value_end = value_start;
    while (value_end < sql_text.len and std.ascii.isDigit(sql_text[value_end])) : (value_end += 1) {}
    if (value_end == value_start) return null;
    return std.fmt.parseInt(usize, sql_text[value_start..value_end], 10) catch null;
}

fn testSnapshotDocOffset(prepared: foreign_mod.PreparedQuery) usize {
    if (prepared.args.len > 0) {
        switch (prepared.args[prepared.args.len - 1]) {
            .string => |cursor| {
                if (std.mem.eql(u8, cursor, "doc:1")) return 1;
                if (std.mem.eql(u8, cursor, "doc:2")) return 2;
            },
            else => {},
        }
    }
    return parseSqlSuffixUsize(prepared.sql_text, " OFFSET ") orelse 0;
}

test "metadata replication live snapshot and later streaming insert through runner" {
    const alloc = std.testing.allocator;
    const dsn = try testPgDsnAlloc(alloc);
    defer alloc.free(dsn);

    const wal_level = execPsqlScalarAlloc(alloc, dsn, "show wal_level") catch return error.SkipZigTest;
    defer alloc.free(wal_level);
    if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, wal_level, &std.ascii.whitespace), "logical")) return error.SkipZigTest;

    const path = "/tmp/antfly-metadata-replication-live-runner";
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};

    var db = try db_mod.DB.open(alloc, path, .{});
    defer {
        db.close();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), path) catch {};
    }

    const suffix = blk: {
        var prng = std.Random.DefaultPrng.init(hostNowMillis());
        break :blk prng.random().int(u64);
    };
    const source_table = try std.fmt.allocPrint(alloc, "antfly_zig_metadata_cdc_live_{d}", .{suffix});
    defer alloc.free(source_table);
    // Keep the unique portion inside the 26-byte prefix retained by
    // exactCutoverPhysicalResourceName. Putting the suffix after a long static
    // prefix made every run share the same cleanup prefix once PostgreSQL's
    // 63-byte identifier limit truncated the configured name.
    const slot_name = try std.fmt.allocPrint(alloc, "afls_{x:0>16}", .{suffix});
    defer alloc.free(slot_name);
    const publication_name = try std.fmt.allocPrint(alloc, "aflp_{x:0>16}", .{suffix});
    defer alloc.free(publication_name);

    try cleanupTestExactCutoverResources(alloc, dsn, slot_name, publication_name);
    defer cleanupTestExactCutoverResources(alloc, dsn, slot_name, publication_name) catch {};
    const drop_table_sql = try std.fmt.allocPrint(alloc, "drop table if exists {s}", .{source_table});
    defer alloc.free(drop_table_sql);
    defer execPsqlCommand(alloc, dsn, drop_table_sql) catch {};

    const create_table_sql = try std.fmt.allocPrint(
        alloc,
        "create table {s} (id text primary key, name text not null, tier text not null)",
        .{source_table},
    );
    defer alloc.free(create_table_sql);
    const seed_sql = try std.fmt.allocPrint(
        alloc,
        "insert into {s} (id, name, tier) values ('user-1', 'Alice', 'gold')",
        .{source_table},
    );
    defer alloc.free(seed_sql);
    const insert_sql = try std.fmt.allocPrint(
        alloc,
        "insert into {s} (id, name, tier) values ('user-2', 'Bob', 'silver')",
        .{source_table},
    );
    defer alloc.free(insert_sql);

    try execPsqlCommand(alloc, dsn, create_table_sql);
    try execPsqlCommand(alloc, dsn, seed_sql);

    var registry = foreign_mod.Registry{};
    defer registry.deinit(alloc);
    try foreign_mod.registerDefaultPostgresExecutor(alloc, &registry);

    var write_source = table_writes_api.BoundTableWriteSource.init("docs", &db);

    const StatusSink = struct {
        alloc: Allocator,
        records: std.ArrayListUnmanaged(metadata_table_manager.ReplicationSourceStatusRecord) = .empty,

        pub fn deinit(self: *@This()) void {
            for (self.records.items) |record| metadata_table_manager.freeReplicationSourceStatus(self.alloc, record);
            self.records.deinit(self.alloc);
        }

        fn upsertReplicationSourceStatus(self: *@This(), record: metadata_table_manager.ReplicationSourceStatusRecord) !void {
            for (self.records.items) |*existing| {
                if (existing.table_id == record.table_id and existing.source_ordinal == record.source_ordinal) {
                    metadata_table_manager.freeReplicationSourceStatus(self.alloc, existing.*);
                    existing.* = try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record);
                    return;
                }
            }
            try self.records.append(self.alloc, try metadata_table_manager.cloneReplicationSourceStatus(self.alloc, record));
        }

        pub fn claimReplicationSourceCutoverDurable(
            self: *@This(),
            _: []const u8,
            _: u64,
            record: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            try self.upsertReplicationSourceStatus(record);
        }

        pub fn replicationSourceAuthorityCurrent(
            self: *@This(),
            _: []const u8,
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            if (!testSinkHasCurrentAuthority(self.records.items, expected))
                return error.ReplicationCutoverAuthorityLost;
        }

        pub fn completeReplicationSourceCutoverRetirementDurable(
            self: *@This(),
            expected: metadata_table_manager.ReplicationSourceStatusRecord,
        ) !void {
            var completed = expected;
            completed.retired_cutover_authority_id = 0;
            completed.retired_slot_name = "";
            completed.retired_publication_name = "";
            try self.upsertReplicationSourceStatus(completed);
        }

        fn latest(self: *@This()) metadata_table_manager.ReplicationSourceStatusRecord {
            return self.records.items[self.records.items.len - 1];
        }
    };

    var status_sink: StatusSink = .{ .alloc = alloc };
    defer status_sink.deinit();

    const table = metadata_table_manager.TableRecord{
        .table_id = 41,
        .name = "docs",
        .replication_sources_json = try std.fmt.allocPrint(
            alloc,
            "[{{\"type\":\"postgres\",\"dsn\":\"{s}\",\"postgres_table\":\"{s}\",\"key_template\":\"id\",\"slot_name\":\"{s}\",\"publication_name\":\"{s}\",\"on_delete\":[{{\"op\":\"$delete_document\"}}]}}]",
            .{ dsn, source_table, slot_name, publication_name },
        ),
    };
    defer alloc.free(table.replication_sources_json);

    var snapshot_runner = SnapshotBackfillRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
    };
    const snapshot_summary = try snapshot_runner.runTableSource(&status_sink, table, 0);
    try std.testing.expectEqual(@as(usize, 1), snapshot_summary.rows_applied);
    try std.testing.expectEqualStrings("cutover_prepared", status_sink.latest().phase);
    try std.testing.expectEqual(@as(u64, 1), status_sink.latest().snapshot_offset);
    try std.testing.expect(status_sink.latest().prepared_checkpoint.len > 0);
    const snapshot_status = try metadata_table_manager.cloneReplicationSourceStatus(
        alloc,
        status_sink.latest(),
    );
    defer metadata_table_manager.freeReplicationSourceStatus(alloc, snapshot_status);
    var user_one = (try db.lookup(alloc, "user-1", .{})).?;
    defer user_one.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, user_one.json, "\"Alice\"") != null);

    var stream_runner = StreamingReplicationRunner{
        .alloc = alloc,
        .registry = &registry,
        .write_source = write_source.source(),
    };
    const first_stream = try stream_runner.runTableSourceFromCheckpoint(
        &status_sink,
        table,
        0,
        1,
        snapshot_status.cutover_mode,
        null,
        snapshot_status,
    );
    try std.testing.expectEqual(@as(usize, 0), first_stream.changes_applied);
    try std.testing.expectEqualStrings("streaming", status_sink.latest().phase);

    try execPsqlCommand(alloc, dsn, insert_sql);

    const streaming_status = try metadata_table_manager.cloneReplicationSourceStatus(
        alloc,
        status_sink.latest(),
    );
    defer metadata_table_manager.freeReplicationSourceStatus(alloc, streaming_status);
    const resume_checkpoint = if (streaming_status.stream_checkpoint.len > 0)
        streaming_status.stream_checkpoint
    else
        null;
    const second_stream = try stream_runner.runTableSourceFromCheckpoint(
        &status_sink,
        table,
        0,
        1,
        streaming_status.cutover_mode,
        resume_checkpoint,
        streaming_status,
    );
    try std.testing.expectEqual(@as(usize, 1), second_stream.changes_applied);
    try std.testing.expectEqualStrings("streaming", status_sink.latest().phase);

    var user_two = (try db.lookup(alloc, "user-2", .{})).?;
    defer user_two.deinit(alloc);
    try std.testing.expect(std.mem.indexOf(u8, user_two.json, "\"Bob\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, user_two.json, "\"silver\"") != null);
}

test "metadata http service live snapshot and later streaming insert through injected hosted data owner" {
    const raft_engine = @import("raft_engine");
    const raft_host_mod = @import("../raft/host.zig");
    const alloc = std.testing.allocator;
    const dsn = try testPgDsnAlloc(alloc);
    defer alloc.free(dsn);

    const wal_level = execPsqlScalarAlloc(alloc, dsn, "show wal_level") catch return error.SkipZigTest;
    defer alloc.free(wal_level);
    if (!std.ascii.eqlIgnoreCase(std.mem.trim(u8, wal_level, &std.ascii.whitespace), "logical")) return error.SkipZigTest;

    const Factory = struct {
        alloc: Allocator,
        store: *raft_engine.core.MemoryStorage,

        fn iface(self: *@This()) raft_host_mod.ReplicaDescriptorFactory {
            return .{
                .ptr = self,
                .vtable = &.{
                    .build_descriptor = buildDescriptor,
                    .free_descriptor = freeDescriptor,
                },
            };
        }

        fn buildDescriptor(ptr: *anyopaque, record: raft_host_mod.catalog.ReplicaRecord) !raft_engine.runtime.ReplicaDescriptor {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const peers = try self.alloc.dupe(raft_engine.core.types.NodeId, &[_]raft_engine.core.types.NodeId{record.local_node_id});
            errdefer self.alloc.free(peers);
            var bootstrap = try raft_host_mod.catalog.runtimeBootstrapFromRecord(self.alloc, record);
            errdefer raft_host_mod.catalog.freeRuntimeBootstrap(self.alloc, &bootstrap);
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
                    .storage = self.store.storage(),
                },
                .bootstrap = bootstrap,
            };
        }

        fn freeDescriptor(ptr: *anyopaque, inner_alloc: Allocator, desc: *raft_engine.runtime.ReplicaDescriptor) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            raft_host_mod.catalog.freeRuntimeBootstrap(inner_alloc, &desc.bootstrap);
            self.alloc.free(desc.group.raft_config.peers);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const replica_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-cdc-hosted-root", .{tmp.sub_path});
    defer alloc.free(replica_root);
    const replica_catalog_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-cdc-hosted-catalog.txt", .{tmp.sub_path});
    defer alloc.free(replica_catalog_path);
    const snapshot_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/metadata-cdc-hosted-snapshots", .{tmp.sub_path});
    defer alloc.free(snapshot_root);

    var store = raft_engine.core.MemoryStorage.init(alloc);
    defer store.deinit();
    var factory = Factory{ .alloc = alloc, .store = &store };

    var server = try metadata_server.MetadataServer.init(alloc, .{
        .http = .{
            .http = .{
                .host = .{
                    .local_node_id = 1,
                    .metadata_group_id = 2012,
                    .replica_root_dir = replica_root,
                    .replica_catalog_path = replica_catalog_path,
                },
                .transport = .{
                    .snapshot = .{ .root_dir = snapshot_root },
                },
            },
        },
        .admin_listener = .{},
    }, .{
        .http = .{
            .http = .{
                .http = .{
                    .host = .{
                        .descriptor_factory = factory.iface(),
                    },
                },
            },
        },
    });
    defer server.deinit();
    try server.start();

    // This unit owns metadata and a data root in one process. Inject an exact
    // local data-plane owner so the test exercises asynchronous CDC scheduling
    // without reviving the unsafe durable-path fallback. Multi-process routed
    // forwarding is covered by the Python lifecycle E2E suite.
    const LocalDataRouter = struct {
        fn iface(self: *@This()) table_router_api.HostedGroupRouter {
            return .{ .ptr = self, .vtable = &.{
                .local_node_id = localNodeId,
                .local_status = localStatus,
                .node_base_uri = nodeBaseUri,
            } };
        }

        fn localNodeId(_: *anyopaque) u64 {
            return 1;
        }

        fn localStatus(_: *anyopaque, _: u64) raft_host_mod.HostedReplicaStatus {
            return .active;
        }

        fn nodeBaseUri(_: *anyopaque, _: Allocator, _: u64) !?[]u8 {
            return null;
        }
    };
    var local_data_router = LocalDataRouter{};
    var local_data_owner = table_writes_api.HostedProvisionedTableWriteSource.init(
        replica_root,
        table_catalog_api.CatalogSource.fromMetadataHttpService(server.svc),
        local_data_router.iface(),
        server.svc.raft.host.http_host.request_executor,
    );
    // This injected owner applies locally without a Raft entry. Labelled
    // CDC transactions require the same durable binding as a native owner.
    _ = try local_data_owner.withSourceAuthority(.native);
    server.setCdcWriteSource(local_data_owner.source());

    _ = try server.svc.ensureMetadataReplica(.{
        .group_id = 2012,
        .replica_id = 1,
        .local_node_id = 1,
        .bootstrap_mode = .empty,
    });
    try server.svc.campaignMetadataGroup();
    try server.runRound();
    try server.svc.upsertNode(.{ .node_id = 1, .role = "data" });
    try server.svc.upsertStore(.{
        .store_id = 1,
        .node_id = 1,
        .role = "data",
        .live = true,
        .capacity_bytes = 1024,
        .available_bytes = 1024,
    });
    try server.runRound();

    const suffix = blk: {
        var prng = std.Random.DefaultPrng.init(hostNowMillis());
        break :blk prng.random().int(u64);
    };
    const source_table = try std.fmt.allocPrint(alloc, "antfly_zig_metadata_cdc_hosted_{d}", .{suffix});
    defer alloc.free(source_table);
    const slot_name = try std.fmt.allocPrint(alloc, "afhs_{x:0>16}", .{suffix});
    defer alloc.free(slot_name);
    const publication_name = try std.fmt.allocPrint(alloc, "afhp_{x:0>16}", .{suffix});
    defer alloc.free(publication_name);

    try cleanupTestExactCutoverResources(alloc, dsn, slot_name, publication_name);
    defer cleanupTestExactCutoverResources(alloc, dsn, slot_name, publication_name) catch {};
    const drop_table_sql = try std.fmt.allocPrint(alloc, "drop table if exists {s}", .{source_table});
    defer alloc.free(drop_table_sql);
    defer execPsqlCommand(alloc, dsn, drop_table_sql) catch {};
    // A failed assertion can leave the snapshot worker reading the source.
    // Join it before dropping the table, publication, or replication slot.
    defer server.svc.drainCdcJobs();

    const create_table_sql = try std.fmt.allocPrint(
        alloc,
        "create table {s} (id text primary key, name text not null, tier text not null)",
        .{source_table},
    );
    defer alloc.free(create_table_sql);
    const seed_sql = try std.fmt.allocPrint(
        alloc,
        "insert into {s} (id, name, tier) values ('user-1', 'Alice', 'gold')",
        .{source_table},
    );
    defer alloc.free(seed_sql);
    const insert_sql = try std.fmt.allocPrint(
        alloc,
        "insert into {s} (id, name, tier) values ('user-2', 'Bob', 'silver')",
        .{source_table},
    );
    defer alloc.free(insert_sql);

    try execPsqlCommand(alloc, dsn, create_table_sql);
    try execPsqlCommand(alloc, dsn, seed_sql);

    const create_body = try std.fmt.allocPrint(
        alloc,
        \\{{"replication_sources":[{{"type":"postgres","dsn":"{s}","postgres_table":"{s}","key_template":"id","slot_name":"{s}","publication_name":"{s}","on_delete":[{{"op":"$delete_document"}}]}}]}}
    ,
        .{ dsn, source_table, slot_name, publication_name },
    );
    defer alloc.free(create_body);
    var create_req = try tables_api.parseCreateTableRequest(alloc, create_body);
    defer create_req.deinit(alloc);

    const table = tables_api.deriveTableRecord("docs", create_req);
    const ranges = try tables_api.deriveInitialRanges(alloc, table);
    defer {
        for (ranges) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(ranges);
    }

    // Finish single-node decoder activation before the CDC worker and
    // the control loop start proposing updates concurrently.
    _ = try server.svc.ensureTableTopologyProtocolReadyWithContext(.{}, @import("topology_protocol.zig").current_version);
    var workflow = metadata_table_workflow.TableWorkflow.init(alloc);
    defer workflow.deinit();
    _ = try workflow.createTableWithRanges(server.svc, table, ranges);

    const group_id = ranges[0].group_id;
    const db_path = try metadata_mod.groupDbPathFromReplicaRoot(alloc, replica_root, group_id);
    defer alloc.free(db_path);

    const initial_snapshot_deadline_ns = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    var initial_snapshot_observed = false;
    while (platform_time.monotonicNs() < initial_snapshot_deadline_ns) {
        server.svc.cdc_next_round_at_ms = 0;
        try server.runRound();
        if (try testLookupCdcRow(alloc, db_path, "user-1")) |found| {
            var user_one = found;
            defer user_one.deinit(alloc);
            try std.testing.expect(std.mem.indexOf(u8, user_one.json, "\"Alice\"") != null);
            initial_snapshot_observed = true;
            break;
        }
        // Hosted reconciliation owns asynchronous structural work. Give that
        // owner a scheduling opportunity instead of treating a tight number
        // of metadata rounds as a readiness deadline.
        platform_clock.Clock.real().sleepMs(5);
    }
    try std.testing.expect(initial_snapshot_observed);

    const cutover_deadline_ns = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    var cutover_ready = false;
    while (platform_time.monotonicNs() < cutover_deadline_ns) {
        server.svc.cdc_next_round_at_ms = 0;
        try server.runRound();

        const statuses = try server.svc.listProjectedReplicationSourceStatuses(alloc);
        defer server.svc.freeProjectedReplicationSourceStatuses(alloc, statuses);
        if (statuses.len == 0) {
            platform_clock.Clock.real().sleepMs(5);
            continue;
        }
        // A hosted round may durably prepare cutover and immediately consume
        // that authority to enter streaming. Both observations prove the
        // stream boundary is installed; requiring the transient intermediate
        // phase makes this coverage scheduler-timing dependent.
        if (std.mem.eql(u8, statuses[0].phase, "cutover_prepared") or
            std.mem.eql(u8, statuses[0].phase, "streaming"))
        {
            cutover_ready = true;
            break;
        }
        platform_clock.Clock.real().sleepMs(5);
    }
    try std.testing.expect(cutover_ready);

    try execPsqlCommand(alloc, dsn, insert_sql);

    const streaming_deadline_ns = platform_time.monotonicNs() + 5 * std.time.ns_per_s;
    while (platform_time.monotonicNs() < streaming_deadline_ns) {
        server.svc.cdc_next_round_at_ms = 0;
        try server.runRound();

        if (try testLookupCdcRow(alloc, db_path, "user-2")) |found| {
            var user_two = found;
            defer user_two.deinit(alloc);
            try std.testing.expect(std.mem.indexOf(u8, user_two.json, "\"Bob\"") != null);
            try std.testing.expect(std.mem.indexOf(u8, user_two.json, "\"silver\"") != null);
            return;
        }
        platform_clock.Clock.real().sleepMs(5);
    }
    return error.TestExpectedEqual;
}

fn testLookupCdcRow(alloc: Allocator, path: []const u8, key: []const u8) !?db_mod.types.LookupResult {
    // The data owner may still be publishing this generation. Let the
    // bounded polling loop retry, releasing any read lease before sleeping.
    var db = db_mod.DB.open(alloc, path, .{ .open_mode = .query_readonly }) catch |err| switch (err) {
        error.GenerationTransitionActive => return null,
        else => return err,
    };
    defer db.close();
    return try db.lookup(alloc, key, .{});
}

fn testPsqlBin() ?[]const u8 {
    if (std.c.getenv("ANTFLY_TEST_PSQL_BIN")) |value_z| return std.mem.span(value_z);
    return "/opt/homebrew/opt/postgresql@18/bin/psql";
}

fn testPgDsnAlloc(alloc: Allocator) ![]u8 {
    if (std.c.getenv("ANTFLY_TEST_PG_DSN")) |value_z| {
        return try alloc.dupe(u8, std.mem.span(value_z));
    }
    if (std.c.getenv("PG_DSN")) |value_z| {
        return try alloc.dupe(u8, std.mem.span(value_z));
    }
    return try alloc.dupe(u8, "postgres://localhost:5432/postgres?sslmode=disable");
}

fn cleanupTestExactCutoverResources(
    alloc: Allocator,
    dsn: []const u8,
    configured_slot_name: []const u8,
    configured_publication_name: []const u8,
) !void {
    // These names are interpolated only after validating the restricted test
    // identifier alphabet. Production paths quote provider identifiers in the
    // PostgreSQL adapter; this helper intentionally remains test-only.
    if (configured_slot_name.len == 0 or configured_publication_name.len == 0) {
        return error.InvalidTestPostgresIdentifier;
    }
    for (configured_slot_name) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '_') return error.InvalidTestPostgresIdentifier;
    }
    for (configured_publication_name) |c| {
        if (!std.ascii.isAlphanumeric(c) and c != '_') return error.InvalidTestPostgresIdentifier;
    }

    const resource_prefix_len = postgres_identifier_max_len - exact_cutover_resource_suffix_len;
    const slot_prefix = configured_slot_name[0..@min(configured_slot_name.len, resource_prefix_len)];
    const publication_prefix = configured_publication_name[0..@min(configured_publication_name.len, resource_prefix_len)];
    const drop_slots_sql = try std.fmt.allocPrint(
        alloc,
        "select pg_drop_replication_slot(slot_name) from pg_replication_slots " ++
            "where not active and (slot_name = '{s}' or starts_with(slot_name, '{s}_af_'))",
        .{ configured_slot_name, slot_prefix },
    );
    defer alloc.free(drop_slots_sql);
    try execPsqlCommand(alloc, dsn, drop_slots_sql);

    const drop_publications_sql = try std.fmt.allocPrint(
        alloc,
        "do $antfly$ declare resource_name text; begin " ++
            "for resource_name in select pubname from pg_publication " ++
            "where pubname = '{s}' or starts_with(pubname, '{s}_af_') loop " ++
            "execute format('drop publication if exists %I', resource_name); " ++
            "end loop; end $antfly$",
        .{ configured_publication_name, publication_prefix },
    );
    defer alloc.free(drop_publications_sql);
    try execPsqlCommand(alloc, dsn, drop_publications_sql);
}

fn execPsqlCommand(alloc: Allocator, dsn: []const u8, sql_text: []const u8) !void {
    const psql_bin = testPsqlBin() orelse return error.FileNotFound;
    const result = try std.process.run(alloc, std.testing.io, .{
        .argv = &.{ psql_bin, dsn, "-v", "ON_ERROR_STOP=1", "-c", sql_text },
    });
    defer alloc.free(result.stdout);
    defer alloc.free(result.stderr);
    switch (result.term) {
        .exited => |code| if (code != 0) return error.ChildProcessFailure,
        else => return error.ChildProcessFailure,
    }
}

fn execPsqlScalarAlloc(alloc: Allocator, dsn: []const u8, sql_text: []const u8) ![]u8 {
    const psql_bin = testPsqlBin() orelse return error.FileNotFound;
    const result = try std.process.run(alloc, std.testing.io, .{
        .argv = &.{ psql_bin, dsn, "-tAc", sql_text },
    });
    defer alloc.free(result.stderr);
    switch (result.term) {
        .exited => |code| {
            if (code != 0) {
                alloc.free(result.stdout);
                return error.ChildProcessFailure;
            }
        },
        else => {
            alloc.free(result.stdout);
            return error.ChildProcessFailure;
        },
    }
    return result.stdout;
}

test "metadata replication stream snapshot rows require complete atomic destination admission" {
    const Fake = struct {
        calls: usize = 0,
        pending: @FieldType(transaction_contract.CommitOutcome, "committed") = .{ .participant_count = 2 },
        fn raw(_: *anyopaque, _: Allocator, _: []const u8, _: db_mod.types.BatchRequest) !?void {
            return error.UnexpectedRawSnapshotFallback;
        }
        fn commit(ptr: *anyopaque, _: Allocator, tables: []const transaction_contract.TableCommitRequest, sync_level: db_mod.types.SyncLevel) !?transaction_contract.CommitOutcome {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            try std.testing.expectEqual(.write, sync_level);
            try std.testing.expectEqual(@as(usize, 1), tables.len);
            try std.testing.expectEqualStrings("docs", tables[0].table_name);
            try std.testing.expectEqual(.legacy_cdc, tables[0].source_producer);
            try std.testing.expectEqual(@as(usize, 2), tables[0].writes.len);
            try std.testing.expectEqualStrings("one", tables[0].writes[0].key);
            try std.testing.expectEqualStrings("{\"v\":2}", tables[0].writes[1].value);
            return .{ .committed = self.pending };
        }
    };
    const a = std.testing.allocator;
    var fake: Fake = .{};
    const source: table_writes_api.TableWriteSource = .{ .ptr = &fake, .supports_transaction_producers = true, .vtable = &.{ .batch = Fake.raw, .commit_batch = Fake.commit } };
    const writes = [_]db_mod.types.BatchWrite{ .{ .key = "one", .value = "{\"v\":1}" }, .{ .key = "two", .value = "{\"v\":2}" } };
    try applyReplicationSnapshotRowsRequired(a, source, "docs", &writes, .write);
    inline for (.{ "propagation_pending", "visibility_pending", "visibility_retry_pending", "visibility_repair_required" }) |field| {
        fake.pending = .{ .participant_count = 2 };
        @field(fake.pending, field) = true;
        try std.testing.expectError(error.SourceOutcomeUnresolved, applyReplicationSnapshotRowsRequired(a, source, "docs", &writes, .write));
    }
    const unsupported: table_writes_api.TableWriteSource = .{ .ptr = &fake, .vtable = &.{ .batch = Fake.raw } };
    try std.testing.expectError(error.ChangefeedCapabilityUnsupported, applyReplicationSnapshotRowsRequired(a, unsupported, "docs", &writes, .write));
    try std.testing.expectEqual(@as(usize, 5), fake.calls);
}

test "metadata replication stream bounds captured snapshot rows by encoded bytes" {
    const a = std.testing.allocator;
    const rows = [_]std.json.Value{ .{ .string = "ab" }, .{ .string = "c" }, .{ .integer = 1 } };

    const first = try encodeNativeSnapshotPage(a, &rows, 10);
    defer a.free(first.bytes);
    try std.testing.expectEqual(@as(usize, 2), first.row_count);
    try std.testing.expectEqualStrings("[\"ab\",\"c\"]", first.bytes);

    const last = try encodeNativeSnapshotPage(a, rows[first.row_count..], 3);
    defer a.free(last.bytes);
    try std.testing.expectEqual(@as(usize, 1), last.row_count);
    try std.testing.expectEqualStrings("[1]", last.bytes);

    try std.testing.expectError(error.ReplicationSnapshotRowTooLarge, encodeNativeSnapshotPage(a, &rows, 5));
}

test "metadata replication stream replays captured snapshot rows with the original transaction identity" {
    const a = std.testing.allocator;
    const control = @import("source_control.zig");
    const table: metadata_table_manager.TableRecord = .{
        .table_id = 5,
        .name = "docs",
        .replication_sources_json = "[{\"type\":\"postgres\",\"dsn\":\"postgres://db\",\"postgres_table\":\"users\",\"key_template\":\"id\"}]",
    };
    var record: metadata_table_manager.ReplicationSourceStatusRecord = .{
        .table_id = table.table_id,
        .source_ordinal = 0,
        .source_kind = "postgres",
        .slot_name = "slot",
        .publication_name = "publication",
        .cutover_intent_id = 1,
        .cutover_authority_id = 2,
        .cutover_provider_identity = @splat(3),
        .prepared_checkpoint = "lsn:0/10",
        .updated_at_ms = 15,
    };
    const rows = "[{\"id\":\"first\"}]";
    record.pending_snapshot_page = .{
        .end_offset = 1,
        .checkpoint = "cursor",
        .payload_digest = try control.nativeSnapshotPageDigest(record, 0, 1, true, "cursor", rows),
        .final = true,
        .managed_dispatch = true,
        .recovery_job = "original",
    };
    const Sink = struct {
        calls: usize = 0,

        pub fn commitNativeReplicationSnapshotPage(self: *@This(), _: Allocator, _: metadata_table_manager.TableRecord, saved: metadata_table_manager.ReplicationSourceStatusRecord, id: db_mod.types.TxnId, begin: u64, requests: []const transaction_contract.TableCommitRequest, _: db_mod.types.SyncLevel, _: WorkContext) !void {
            try std.testing.expectEqual(try control.nativeSnapshotPageId(saved, 0), id);
            try std.testing.expectEqual(@as(u64, 15 * std.time.ns_per_ms), begin);
            try std.testing.expectEqual(@as(usize, 1), requests.len);
            try std.testing.expectEqualStrings("first", requests[0].writes[0].key);
            self.calls += 1;
        }
    };
    var sink: Sink = .{};
    try std.testing.expectError(error.SourcePayloadConflict, replayNativeSnapshotRows(&sink, a, table, record, "[{}]", null, .{}));
    try replayNativeSnapshotRows(&sink, a, table, record, rows, null, .{});
    try std.testing.expectEqual(@as(usize, 1), sink.calls);
}

test "metadata replication stream identifies routed native producers" {
    const a = std.testing.allocator;
    const control = @import("source_control.zig");
    var routed = try std.json.parseFromSlice(std.json.Value, a, "{\"routes\":[{\"target_table\":\"destination\"}]}", .{});
    defer routed.deinit();
    try std.testing.expect(try control.sourceMayWriteNativeDestination(routed.value, "source", "destination"));
    try std.testing.expect(!try control.sourceMayWriteNativeDestination(routed.value, "source", "source"));
    var defaulted = try std.json.parseFromSlice(std.json.Value, a, "{}", .{});
    defer defaulted.deinit();
    try std.testing.expect(try control.sourceMayWriteNativeDestination(defaulted.value, "source", "source"));
}
