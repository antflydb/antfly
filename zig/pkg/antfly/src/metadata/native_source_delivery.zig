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

//! Single-root native destination adapter. Distributed destinations require
//! their own coordinator/participant authority and cannot use this capability.
//! Allocating methods borrow an attempt arena, except release which owns its
//! temporary arena. Receipts contain bounded recovery authority, never row WAL.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources").api_local_table_writes;
const control = @import("source_control.zig");
const delivery = @import("source_delivery.zig");
const admission = local.source_admission;
const A = std.mem.Allocator;
const Digest = control.Digest;
const Table = local.distributed_txn.TableCommitRequest;
const metadata = @import("table_manager.zig");

const Manifest = struct {
    version: u32 = 1,
    namespace: [24]u8,
    original_table_name: []const u8,
    effects: Digest,
    attempt: u64 = 0,
};
const Receipt = struct {
    version: u32 = 1,
    binding: Digest,
    namespace: [24]u8,
    original_table_name: []const u8,
    reservation: Digest,
    effects: Digest,
    transaction_id: [16]u8,
    batch: []const u8,
    checkpoint: []const u8,
    previous: ?[]const u8,
    payload: Digest,
    sequence: u64,
    accepted_at_ns: u64,
    attempt: u64 = 0,
};
fn encode64(a: A, bytes: []const u8) ![]const u8 {
    return std.base64.standard.Encoder.encode(try a.alloc(u8, std.base64.standard.Encoder.calcSize(bytes.len)), bytes);
}
fn decode64(a: A, bytes: []const u8, max: usize) ![]const u8 {
    const size = std.base64.standard.Decoder.calcSizeForSlice(bytes) catch return error.SourceAdmissionCorrupt;
    if (size == 0 or size > max) return error.SourceAdmissionCorrupt;
    const out = try a.alloc(u8, size);
    std.base64.standard.Decoder.decode(out, bytes) catch return error.SourceAdmissionCorrupt;
    return out;
}
fn validName(name: []const u8) bool {
    return name.len > 0 and name.len <= 255 and std.unicode.utf8ValidateSlice(name);
}
pub fn binding(namespace: [24]u8) Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:native-source-destination:v1:");
    hash.update(&namespace);
    return hash.finalResult();
}

pub fn prepareActorWrite(
    service: anytype,
    a: A,
    table: metadata.TableRecord,
    status: metadata.ReplicationSourceStatusRecord,
    handover_checkpoint: ?[]const u8,
    hosted: *@import("../api/hosted_completion.zig").Hosted,
    request: @import("antfly_local_sources").api_operation.RequestContext,
) !?control.Write {
    const definition = try control.definitionDigest(a, table.replication_sources_json, status.source_ordinal);
    const id = control.nativeBootstrapSourceId(table.table_id, status.source_ordinal, definition);
    const raw = try control.readOnService(service, a, table.table_id, id, request);
    defer a.free(raw);
    var state = try control.parse(a, raw);
    defer state.deinit();
    if (state.value.retired or state.value.closing or state.value.scope_fencing) return null;

    const key = std.fmt.bytesToHex(id, .lower);
    const catalog = @import("../api/table_catalog.zig");
    const routed = try catalog.routedGroupSnapshotUntil(a, hosted.catalog, table.name, &key, request.deadline_ns);
    const fence = routed.fence() orelse return error.TopologyChanged;
    if (fence.table_id != table.table_id) return error.ReplicationSourceConfigChanged;
    const observed = try hosted.coordinator().owners.read(a, fence, table.name, .{
        .version = 1,
        .expected_table_binding = @import("changefeed_control.zig").tableBinding(table),
    }, request);
    return try actorWrite(table, definition, status, observed.owner, state.value, handover_checkpoint);
}

/// Bind a managed provider and the exact destination root into the next
/// durable source control. The caller rechecks the current worker and record
/// before publishing this revision-conditioned mutation.
fn actorWrite(
    table: metadata.TableRecord,
    definition: Digest,
    status: metadata.ReplicationSourceStatusRecord,
    owner: control.checkpoint_authority.Owner,
    state: control.State,
    handover_checkpoint: ?[]const u8,
) !control.Write {
    const scope: control.Scope = .{
        .table_id = table.table_id,
        .source_id = control.nativeBootstrapSourceId(table.table_id, status.source_ordinal, definition),
        .source_ordinal = status.source_ordinal,
        .generation = 1,
        .definition = definition,
        .provider = try control.nativeSourceProviderBinding(status),
        .destination = .native,
        .destination_binding = binding(owner.namespace),
    };
    if (state.scope) |configured| {
        if (!std.meta.eql(configured, scope)) return error.SourceBindingConflict;
    }
    const authority: control.checkpoint_authority.Spec = .{
        .binding = scope.identity(),
        .table_name = table.name,
        .owner = owner,
    };
    const mutation: control.Mutation = if (handover_checkpoint) |checkpoint|
        .{ .begin_legacy_handover = .{ .scope = scope, .authority = authority, .checkpoint = checkpoint } }
    else if (state.scope == null)
        .{ .configure = scope }
    else if (state.checkpoint_authority == null)
        .{ .bind_checkpoint = authority }
    else fence: {
        if (!state.checkpoint_authority.?.sameAuthority(authority)) return error.SourceBindingConflict;
        break :fence .{ .enable_scope_fencing = {} };
    };
    return .{
        .table_id = table.table_id,
        .source_id = scope.source_id,
        .expected_revision = state.revision,
        .expected_binding = scope.identity(),
        .expected_catalog_digest = control.digest(table.replication_sources_json),
        .mutation = mutation,
    };
}

/// Check the provider's persisted claim before an external slot operation.
pub fn requireProviderAuthority(a: A, store: anytype, group: u64, source_config: []const u8, expected: metadata.ReplicationSourceStatusRecord) !void {
    const table = (try store.getTable(a, group, expected.table_id)) orelse return error.ReplicationSourceConfigChanged;
    defer metadata.freeTable(a, table);
    if (!std.mem.eql(u8, table.replication_sources_json, source_config)) return error.ReplicationSourceConfigChanged;
    const status = (try store.getReplicationSourceStatus(a, group, expected.table_id, expected.source_ordinal)) orelse return error.ReplicationCutoverAuthorityLost;
    defer metadata.freeReplicationSourceStatus(a, status);
    if (!control.cutoverAuthorityMatches(status, expected) or
        (control.isNativeBootstrapPhase(expected.phase) and !std.mem.eql(u8, status.phase, expected.phase)))
        return error.ReplicationCutoverAuthorityLost;
}

/// Verify the prepared snapshot and its source configuration in the
/// caller's qualified catalog projection.
pub fn requireBootstrapStatus(a: A, store: anytype, group: u64, table: metadata.TableRecord, expected: metadata.ReplicationSourceStatusRecord) !void {
    const current_table = (try store.getTable(a, group, table.table_id)) orelse return error.ReplicationSourceConfigChanged;
    defer metadata.freeTable(a, current_table);
    const digest = control.nativeBootstrapCatalogDigest(current_table);
    if (!std.meta.eql(digest, control.nativeBootstrapCatalogDigest(table))) return error.ReplicationSourceConfigChanged;

    const current = (try store.getReplicationSourceStatus(a, group, expected.table_id, expected.source_ordinal)) orelse return error.ReplicationCutoverAuthorityLost;
    defer metadata.freeReplicationSourceStatus(a, current);
    if (!control.cutoverAuthorityMatches(current, expected) or
        !std.meta.eql(current.native_bootstrap_catalog_digest, digest) or
        !std.mem.eql(u8, current.phase, expected.phase) or current.snapshot_offset != expected.snapshot_offset or
        !std.mem.eql(u8, current.checkpoint, expected.checkpoint) or
        !std.mem.eql(u8, current.prepared_checkpoint, expected.prepared_checkpoint) or
        current.updated_at_ms != expected.updated_at_ms or current.snapshot_page_attempt != expected.snapshot_page_attempt or
        !metadata.ReplicationSourceStatusRecord.SnapshotPage.eql(current.pending_snapshot_page, expected.pending_snapshot_page) or
        !std.mem.eql(u8, current.snapshot_cleanup_job, expected.snapshot_cleanup_job))
        return error.ReplicationCutoverAuthorityLost;
}

pub fn bootstrapCertification(
    table: metadata.TableRecord,
    status: metadata.ReplicationSourceStatusRecord,
    state: control.State,
) !?control.Write {
    if (!state.scope_fencing or state.closing or state.retired or state.native_bootstrap_checkpoint != null or
        !std.mem.eql(u8, status.phase, control.native_bootstrap_prepared_phase)) return null;
    const scope = state.scope orelse return error.SourceBindingConflict;
    if (!std.meta.eql(scope.provider, try control.nativeSourceProviderBinding(status))) return error.ReplicationCutoverAuthorityLost;
    return .{
        .table_id = scope.table_id,
        .source_id = scope.source_id,
        .expected_revision = state.revision,
        .expected_binding = scope.identity(),
        .expected_catalog_digest = control.digest(table.replication_sources_json),
        .mutation = .{ .certify_native_bootstrap = status.prepared_checkpoint },
    };
}

/// Capture first and qualify the stored page before the provider advances.
pub fn captureSnapshotPage(
    service: anytype,
    a: A,
    table: metadata.TableRecord,
    record: metadata.ReplicationSourceStatusRecord,
    rows: []const u8,
    context: @import("antfly_local_sources").api_operation.RequestContext,
) !void {
    try service.commitNativeBootstrapTransition(.{ .publish_native_replication_bootstrap = .{
        .catalog_digest = control.nativeBootstrapCatalogDigest(table),
        .record = record,
        .captured_rows = rows,
        .capture_only = true,
    } }, context);
    const store = service.projectedStore() orelse return error.MissingMetadataStore;
    const captured = (try store.observeNativeSnapshotCapture(a, service.metadata_group_id, record, record.snapshot_offset, false)) orelse
        return error.SourceAdmissionBackpressure;
    defer captured.deinit(a);
    if (!metadata.ReplicationSourceStatusRecord.SnapshotPage.eql(captured.page, record.pending_snapshot_page) or
        !std.mem.eql(u8, captured.rows, rows)) return error.SourcePayloadConflict;
}

/// Return the observed publication, including any durable cleanup obligation.
pub fn publishBootstrap(
    service: anytype,
    a: A,
    table: metadata.TableRecord,
    record: metadata.ReplicationSourceStatusRecord,
    completed_page: ?Digest,
    captured_rows: []const u8,
    context: @import("antfly_local_sources").api_operation.RequestContext,
) !metadata.ReplicationSourceStatusRecord {
    try service.commitNativeBootstrapTransition(.{ .publish_native_replication_bootstrap = .{
        .catalog_digest = control.nativeBootstrapCatalogDigest(table),
        .record = record,
        .completed_page = completed_page,
        .captured_rows = captured_rows,
    } }, context);
    const store = service.projectedStore() orelse return error.MissingMetadataStore;
    const observed = (try store.getReplicationSourceStatus(a, service.metadata_group_id, record.table_id, record.source_ordinal)) orelse
        return error.ReplicationCutoverAuthorityLost;
    errdefer metadata.freeReplicationSourceStatus(a, observed);
    if (!control.cutoverAuthorityMatches(observed, record) or
        !std.mem.eql(u8, observed.phase, record.phase) or observed.snapshot_offset != record.snapshot_offset or observed.snapshot_page_attempt != record.snapshot_page_attempt or
        !std.mem.eql(u8, observed.prepared_checkpoint, record.prepared_checkpoint) or
        (std.mem.eql(u8, record.phase, control.native_bootstrap_applying_phase) and observed.updated_at_ms != record.updated_at_ms) or
        !metadata.ReplicationSourceStatusRecord.SnapshotPage.eql(observed.pending_snapshot_page, record.pending_snapshot_page) or
        !std.mem.eql(u8, observed.checkpoint, record.checkpoint) or
        observed.retired_cutover_authority_id != record.retired_cutover_authority_id or
        !std.mem.eql(u8, observed.retired_slot_name, record.retired_slot_name) or
        !std.mem.eql(u8, observed.retired_publication_name, record.retired_publication_name))
        return error.ReplicationCutoverAuthorityLost;
    return observed;
}

/// Resume a sealed provider page. The caller qualifies the source record under
/// its work authority. Progress is published only after durable delivery.
pub fn replayCapturedSnapshotPage(
    service: anytype,
    a: A,
    table: metadata.TableRecord,
    record: metadata.ReplicationSourceStatusRecord,
    context: @import("antfly_local_sources").api_operation.RequestContext,
    comptime allow_legacy_replay: bool,
) !bool {
    const store = service.projectedStore() orelse return error.MissingMetadataStore;
    const captured = (try store.observeNativeSnapshotCapture(a, service.metadata_group_id, record, record.snapshot_offset, true)) orelse return false;
    defer captured.deinit(a);
    if (!captured.sealed or !captured.page.managed_dispatch or captured.page.recovery_job.len != 0) return error.SourceControlCorrupt;
    const definition = try control.definitionDigest(a, table.replication_sources_json, record.source_ordinal);
    const id = control.nativeBootstrapSourceId(table.table_id, record.source_ordinal, definition);
    const raw = try control.readOnService(service, a, table.table_id, id, context);
    defer a.free(raw);
    var actor = try control.parse(a, raw);
    defer actor.deinit();
    const scoped = actor.value.native_bootstrap_first_page != null;
    if (!scoped and record.snapshot_offset == 0 and record.pending_snapshot_page == null) {
        _ = try service.ensureTableTopologyProtocolReadyWithContext(context, control.scoped_snapshot_protocol_version);
        if (!actor.value.scope_fencing) {
            try service.advanceNativeReplicationSnapshotActor(a, table, record, context);
        } else {
            const scope = actor.value.scope orelse return error.SourceBindingConflict;
            try control.mutateOnService(service, a, .{
                .table_id = scope.table_id,
                .source_id = scope.source_id,
                .expected_revision = actor.value.revision,
                .expected_binding = scope.identity(),
                .expected_catalog_digest = control.digest(table.replication_sources_json),
                .mutation = .{ .certify_native_snapshot_pages = .{
                    .provider_checkpoint = record.prepared_checkpoint,
                    .first_page = captured.page.payload_digest,
                } },
            }, context);
        }
        return true;
    }
    if (comptime !allow_legacy_replay) if (!scoped) return error.SourceBindingConflict;
    var applying = record;
    applying.phase = control.native_bootstrap_applying_phase;
    if (record.pending_snapshot_page) |pending| {
        if (!metadata.ReplicationSourceStatusRecord.SnapshotPage.eql(pending, captured.page))
            return error.SourcePayloadConflict;
    } else {
        applying.updated_at_ms = @max(record.updated_at_ms, @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
        applying.pending_snapshot_page = captured.page;
        try service.publishNativeReplicationBootstrapDurable(table, applying, null, captured.rows, context);
    }
    if (scoped) {
        if (!try service.deliverNativeScopedSnapshotPage(a, table, applying, captured.rows, actor.value, context)) return true;
    } else if (comptime allow_legacy_replay) {
        try @import("replication_backfill.zig").replayNativeSnapshotRows(service, a, table, applying, captured.rows, service.destination_authorizer, context);
    } else return error.SourceBindingConflict;
    var progressed = applying;
    if (captured.page.final) progressed.phase = control.native_bootstrap_prepared_phase;
    progressed.snapshot_offset = captured.page.end_offset;
    progressed.checkpoint = captured.page.checkpoint;
    progressed.pending_snapshot_page = null;
    progressed.snapshot_page_attempt = 0;
    try service.publishNativeReplicationBootstrapDurable(table, progressed, captured.page.payload_digest, "", context);
    return true;
}

pub fn deliverScopedSnapshotPage(
    service: anytype,
    a: A,
    table: metadata.TableRecord,
    record: metadata.ReplicationSourceStatusRecord,
    encoded_rows: []const u8,
    state: control.State,
    admission_port: @import("../api/source_destination_admission.zig").Admission,
    authorizer: ?@import("antfly_local_sources").api_stored_destination_authorization.Authorizer,
    context: @import("antfly_local_sources").api_operation.RequestContext,
) !bool {
    const scope = state.scope orelse return error.SourceBindingConflict;
    const authority = state.checkpoint_authority orelse return error.SourceBindingConflict;
    const page = record.pending_snapshot_page orelse return error.SourcePendingWork;
    if (state.closing or state.retired or !std.meta.eql(scope.provider, try control.nativeSourceProviderBinding(record)))
        return error.SourceBindingConflict;
    const checkpoint = control.nativeSnapshotScopedCheckpoint(page.payload_digest);
    if (std.mem.eql(u8, state.committed.checkpoint, &checkpoint)) return true;
    const catalog_digest = control.digest(table.replication_sources_json);
    const completion = @import("../api/source_destination_completion.zig");
    if (state.payload_prewrite != null) {
        try completion.recoverPayloadPrewrite(service, admission_port.retained_payload_store, a, state, catalog_digest, context);
        return false;
    }
    if (state.artifact_control.?.current) |artifact| {
        try completion.recover(service, admission_port, a, state, catalog_digest, context);
        if (artifact.phase != .reserved) return false;
    }
    var snapshot = try @import("source_scope_capture.zig").readOnService(service, a, .{
        .metadata_group_id = authority.owner.metadata_group_id,
        .metadata_incarnation = authority.owner.metadata_incarnation,
        .actor_table_id = scope.table_id,
        .source_id = scope.source_id,
        .minimum_applied_index = 1,
    }, context);
    defer snapshot.deinit(a);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const requests = try @import("replication_backfill.zig").compileNativeSnapshotRequests(&arena, table, record, encoded_rows, authorizer);
    try completion.stage(service, admission_port, a, scope, catalog_digest, .{
        .batch_id = &checkpoint,
        .checkpoint = &checkpoint,
        .expected_checkpoint = if (state.accepted.sequence == 0) null else state.accepted.checkpoint,
        .payload_digest = page.payload_digest,
        .accepted_at_ns = @import("antfly_platform").time.realtimeNs(),
    }, requests, snapshot, context);
    return false;
}

fn planDigest(scope: control.Scope, bytes: []const u8) Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update("antfly:native-source-plan:v1:");
    hash.update(&scope.identity());
    hash.update(bytes);
    return hash.finalResult();
}

pub const Adapter = struct {
    source: local.TableWriteSource,
    namespace: [24]u8,
    table_name: []const u8,

    pub fn init(source: local.TableWriteSource, table_name: []const u8) !Adapter {
        if (!validName(table_name)) return error.InvalidSourceAdmission;
        return .{ .source = source, .namespace = try source.nativeSourceAdmissionNamespace(), .table_name = table_name };
    }
    pub fn validateScope(self: *Adapter, scope: control.Scope) !void {
        try scope.validate();
        const actual = try self.source.nativeSourceAdmissionNamespace();
        if (scope.destination != .native or scope.table_id != std.mem.readInt(u64, self.namespace[0..8], .big) or
            !std.mem.eql(u8, &actual, &self.namespace) or !std.mem.eql(u8, &scope.destination_binding, &binding(actual))) return error.SourceBindingConflict;
        if (self.source.vtable.resolve_source_admission == null or self.source.vtable.release_source_admission == null or
            self.source.vtable.admit_source_transaction == null or self.source.vtable.retire_source_attempt == null) return error.UnsupportedOperation;
    }
    fn manifest(self: *Adapter, a: A, scope: control.Scope, pending: control.Reservation) !Manifest {
        try self.validateScope(scope);
        try pending.validate();
        if (pending.destination != .native or !std.mem.eql(u8, &pending.plan_digest, &planDigest(scope, pending.delivery_manifest))) return error.SourcePayloadConflict;
        const value = record_reader.parseFromSliceLeaky(Manifest, a, pending.delivery_manifest, .{ .allocate = .alloc_always }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.SourceAdmissionCorrupt,
        };
        if (value.version != 1 or !std.mem.eql(u8, &value.namespace, &self.namespace) or !validName(value.original_table_name)) return error.SourceBindingConflict;
        return value;
    }
    fn command(a: A, scope: control.Scope, batch: []const u8, checkpoint: []const u8, previous: ?[]const u8, payload: Digest, effects: Digest, sequence: u64, timestamp: u64) !admission.Command {
        const result: admission.Command = .{
            .table_id = scope.table_id,
            .generation = scope.generation,
            .source = try a.dupe(u8, &std.fmt.bytesToHex(scope.source_id, .lower)),
            .epoch = try a.dupe(u8, &std.fmt.bytesToHex(scope.identity(), .lower)),
            .definition_digest = scope.definition,
            .batch_id = batch,
            .source_sequence = sequence,
            .checkpoint = checkpoint,
            .expected_checkpoint = previous,
            .payload_digest = payload,
            .participant_digest = effects,
            .accepted_at_ns = timestamp,
        };
        try result.validate();
        return result;
    }
    fn pendingCommand(a: A, scope: control.Scope, pending: control.Reservation, original: Manifest) !admission.Command {
        var result = try command(a, scope, pending.batch_id, pending.checkpoint, pending.expected_checkpoint, pending.payload_digest, original.effects, pending.sequence, pending.accepted_at_ns);
        result.attempt = original.attempt;
        if (!std.mem.eql(u8, &result.transactionId(), &pending.transaction_id)) return error.SourceTransactionIdentityConflict;
        return result;
    }
    pub fn plan(self: *Adapter, a: A, scope: control.Scope, input: delivery.Input, table: Table) !delivery.Plan {
        try self.validateScope(scope);
        if (table.source_admission != null or table.range_guards.len != 0 or !std.mem.eql(u8, table.table_name, self.table_name)) return error.UnsupportedReplicationRoute;
        const original: Manifest = .{ .namespace = self.namespace, .original_table_name = self.table_name, .effects = admission.operationsDigest(table) };
        const bytes = try std.json.Stringify.valueAlloc(a, original, .{});
        const cmd = try command(a, scope, input.batch_id, input.checkpoint, input.expected_checkpoint, input.payload_digest, original.effects, 1, input.accepted_at_ns);
        return .{ .digest = planDigest(scope, bytes), .transaction_id = cmd.transactionId(), .manifest = bytes };
    }
    fn accepted(a: A, scope: control.Scope, pending: control.Reservation, original: Manifest, cmd: admission.Command) !delivery.Acceptance {
        const record: Receipt = .{
            .binding = scope.identity(),
            .namespace = original.namespace,
            .original_table_name = original.original_table_name,
            .reservation = pending.identity(scope),
            .effects = original.effects,
            .transaction_id = cmd.transactionId(),
            .batch = try encode64(a, cmd.batch_id),
            .checkpoint = try encode64(a, cmd.checkpoint),
            .previous = if (cmd.expected_checkpoint) |previous| try encode64(a, previous) else null,
            .payload = cmd.payload_digest,
            .sequence = cmd.source_sequence,
            .accepted_at_ns = cmd.accepted_at_ns,
            .attempt = cmd.attempt,
        };
        const bytes = try std.json.Stringify.valueAlloc(a, record, .{});
        // Base64 provider strings bound expansion even for control characters.
        if (bytes.len > 8192) return error.InvalidSourceAdmission;
        return .{ .reservation_digest = record.reservation, .receipt = bytes, .commit_reference = try std.fmt.allocPrint(a, "native:{s}", .{std.fmt.bytesToHex(cmd.fingerprint(), .lower)}) };
    }
    pub fn resolve(self: *Adapter, a: A, scope: control.Scope, pending: control.Reservation, request: anytype) !?delivery.Acceptance {
        try request.ensureActive();
        const original = try self.manifest(a, scope, pending);
        const cmd = try pendingCommand(a, scope, pending, original);
        const outcome = (try self.source.resolveSourceAdmission(a, original.original_table_name, cmd, .write, request.cancellation)) orelse return null;
        if (outcome != .committed) return error.SourceOutcomeUnresolved;
        return try accepted(a, scope, pending, original, cmd);
    }
    pub fn admit(self: *Adapter, a: A, scope: control.Scope, pending: control.Reservation, table: Table, request: anytype) !delivery.Acceptance {
        try request.ensureActive();
        const original = try self.manifest(a, scope, pending);
        if (table.source_admission != null or table.range_guards.len != 0 or !std.mem.eql(u8, &admission.operationsDigest(table), &original.effects)) return error.SourcePayloadConflict;
        const cmd = try pendingCommand(a, scope, pending, original);
        var actual = table;
        // Names are locators. The persisted original locator identifies the
        // coordinator, while the immutable namespace authenticates the root.
        actual.table_name = original.original_table_name;
        actual.source_admission = cmd;
        const outcome = try self.source.admitSourceTransaction(a, actual, request.cancellation);
        if (outcome != .committed) return error.SourceOutcomeUnresolved;
        return accepted(a, scope, pending, original, cmd);
    }
    pub fn replan(self: *Adapter, a: A, scope: control.Scope, pending: control.Reservation, table: Table, request: anytype) !delivery.Replan {
        try request.ensureActive();
        const original = try self.manifest(a, scope, pending);
        if (table.source_admission != null or table.range_guards.len != 0 or !std.mem.eql(u8, table.table_name, self.table_name)) return error.UnsupportedReplicationRoute;
        const old_command = try pendingCommand(a, scope, pending, original);
        if (old_command.attempt == std.math.maxInt(u64)) return error.SourceReceiptExpired;
        const proof = try self.source.retireSourceAttempt(old_command);
        const fence = try admission.AttemptFence.decode(&proof);
        if (fence.table_id != scope.table_id or fence.sequence != pending.sequence or fence.closed_through < original.attempt or
            !std.mem.eql(u8, &fence.binding, &old_command.binding()) or !std.mem.eql(u8, &fence.logical_identity, &old_command.logicalIdentity()) or
            !std.mem.eql(u8, &fence.input_digest, &old_command.inputFingerprint())) return error.SourcePayloadConflict;
        const next_attempt = std.math.add(u64, fence.closed_through, 1) catch return error.SourceReceiptExpired;
        const next: Manifest = .{ .namespace = self.namespace, .original_table_name = self.table_name, .effects = admission.operationsDigest(table), .attempt = next_attempt };
        const bytes = try std.json.Stringify.valueAlloc(a, next, .{});
        var cmd = try command(a, scope, pending.batch_id, pending.checkpoint, pending.expected_checkpoint, pending.payload_digest, next.effects, pending.sequence, pending.accepted_at_ns);
        cmd.attempt = next_attempt;
        return .{
            .plan = .{ .digest = planDigest(scope, bytes), .transaction_id = cmd.transactionId(), .manifest = bytes },
            .not_admitted_receipt = try std.json.Stringify.valueAlloc(a, .{ .version = @as(u32, 1), .namespace = self.namespace, .reservation = pending.identity(scope), .command = old_command.fingerprint(), .fence = proof }, .{}),
        };
    }

    fn receipt(self: *Adapter, a: A, scope: control.Scope, bytes: []const u8) !Receipt {
        try self.validateScope(scope);
        if (bytes.len == 0 or bytes.len > 8192) return error.SourceAdmissionCorrupt;
        const value = record_reader.parseFromSliceLeaky(Receipt, a, bytes, .{ .allocate = .alloc_always }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.SourceAdmissionCorrupt,
        };
        if (value.version != 1 or !std.mem.eql(u8, &value.binding, &scope.identity()) or !std.mem.eql(u8, &value.namespace, &self.namespace) or
            !validName(value.original_table_name) or std.mem.allEqual(u8, &value.reservation, 0)) return error.SourceBindingConflict;
        return value;
    }
    fn receiptCommand(a: A, scope: control.Scope, value: Receipt) !admission.Command {
        var cmd = try command(a, scope, try decode64(a, value.batch, 256), try decode64(a, value.checkpoint, 1024), if (value.previous) |previous| try decode64(a, previous, 1024) else null, value.payload, value.effects, value.sequence, value.accepted_at_ns);
        cmd.attempt = value.attempt;
        if (!std.mem.eql(u8, &cmd.transactionId(), &value.transaction_id)) return error.SourceTransactionIdentityConflict;
        return cmd;
    }
    pub fn inspect(self: *Adapter, a: A, scope: control.Scope, bytes: []const u8) !delivery.ReceiptIdentity {
        const value = try self.receipt(a, scope, bytes);
        const cmd = try receiptCommand(a, scope, value);
        return .{ .batch_id = cmd.batch_id, .checkpoint = cmd.checkpoint, .expected_checkpoint = cmd.expected_checkpoint, .payload_digest = cmd.payload_digest };
    }
    pub fn release(self: *Adapter, a: A, scope: control.Scope, bytes: []const u8, request: anytype) !void {
        try request.ensureActive();
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const value = try self.receipt(arena.allocator(), scope, bytes);
        const cmd = try receiptCommand(arena.allocator(), scope, value);
        // Verifies the persisted engine receipt before acknowledging anything.
        try self.source.releaseSourceAdmission(arena.allocator(), value.original_table_name, cmd);
    }
};

test "bound source admission receipt bounds escaped checkpoints and original coordinator names" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const namespace: [24]u8 = @splat(255);
    const name: [255]u8 = @splat(0);
    const batch: [256]u8 = @splat(0);
    const cp: [1024]u8 = @splat(0);
    const previous: [1024]u8 = @splat(1);
    const scope: control.Scope = .{ .table_id = std.math.maxInt(u64), .source_id = @splat(255), .source_ordinal = 0, .generation = std.math.maxInt(u64), .definition = @splat(255), .provider = @splat(255), .destination = .native, .destination_binding = binding(namespace) };
    const original: Manifest = .{ .namespace = namespace, .original_table_name = &name, .effects = @splat(255) };
    const manifest_bytes = try std.json.Stringify.valueAlloc(scratch, original, .{});
    const cmd = try Adapter.command(scratch, scope, &batch, &cp, &previous, @splat(255), original.effects, std.math.maxInt(u64), std.math.maxInt(u64) - 1);
    const pending: control.Reservation = .{
        .sequence = cmd.source_sequence,
        .batch_id = &batch,
        .checkpoint = &cp,
        .expected_checkpoint = &previous,
        .accepted_at_ns = cmd.accepted_at_ns,
        .payload_digest = cmd.payload_digest,
        .plan_digest = planDigest(scope, manifest_bytes),
        .transaction_id = cmd.transactionId(),
        .destination = .native,
        .delivery_manifest = manifest_bytes,
    };
    try pending.validate();
    const result = try Adapter.accepted(scratch, scope, pending, original, cmd);
    try std.testing.expect(result.receipt.len <= 8192);
    const value = try std.json.parseFromSliceLeaky(Receipt, scratch, result.receipt, .{ .allocate = .alloc_always });
    const decoded = try Adapter.receiptCommand(scratch, scope, value);
    try std.testing.expectEqualStrings(&batch, decoded.batch_id);
    try std.testing.expectEqualStrings(&cp, decoded.checkpoint);
    try std.testing.expectEqualStrings(&previous, decoded.expected_checkpoint.?);
    try std.testing.expectEqual(cmd.fingerprint(), decoded.fingerprint());
}
