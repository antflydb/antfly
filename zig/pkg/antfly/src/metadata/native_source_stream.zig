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

//! Durable scoped CDC polling, destination recovery, and checkpoint handoff.
const std = @import("std");
const api_operation = @import("antfly_local_sources").api_operation;
const platform_time = @import("antfly_platform").time;
const metadata_api = @import("api.zig");
const metadata_table_manager = @import("table_manager.zig");
const metadata_replication_backfill = @import("replication_backfill.zig");
const metadata_topology_protocol = @import("topology_protocol.zig");
const api_table_catalog = @import("../api/table_catalog.zig");

/// Close and drain the existing destination actor before replacing its provider.
pub fn awaitReseedRetirement(
    svc: anytype,
    a: std.mem.Allocator,
    table: metadata_table_manager.TableRecord,
    ordinal: u32,
    context: api_operation.RequestContext,
) !void {
    const control = @import("source_control.zig");
    try svc.ensureLinearizableReadWithContext(context);
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    const source_status = (try store.getReplicationSourceStatus(a, svc.metadata_group_id, table.table_id, ordinal)) orelse return;
    defer metadata_table_manager.freeReplicationSourceStatus(a, source_status);
    const handover = std.mem.eql(u8, source_status.phase, control.legacy_handover_phase);
    if (handover)
        _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, control.scoped_stream_lifecycle_protocol_version);
    if (!handover and !control.isNativeBootstrapPhase(source_status.phase)) return;
    if ((!handover and !std.mem.eql(u8, source_status.phase, control.native_bootstrap_prepared_phase)) or
        !std.meta.eql(source_status.native_bootstrap_catalog_digest, control.nativeBootstrapCatalogDigest(table)))
        return error.TableTransitionActive;

    const definition = try control.definitionDigest(a, table.replication_sources_json, ordinal);
    const id = control.nativeBootstrapSourceId(table.table_id, ordinal, definition);
    const catalog_digest = control.digest(table.replication_sources_json);
    const provider = try control.nativeSourceProviderBinding(source_status);
    while (platform_time.monotonicNs() < context.deadline_ns.?) {
        const raw = try control.readOnService(svc, a, table.table_id, id, context);
        defer a.free(raw);
        var parsed = try control.parse(a, raw);
        defer parsed.deinit();
        const state = parsed.value;
        const scope = state.scope orelse return error.TableTransitionActive;
        if (!std.meta.eql(scope.definition, definition) or !std.meta.eql(scope.provider, provider) or
            state.native_bootstrap_checkpoint == null) return error.TableTransitionActive;
        if (state.retired and !control.hasWork(state)) return;
        if (!state.closing and state.pending == null and state.outstanding.len == 0 and state.artifact_control.?.current == null) {
            control.mutateOnService(svc, a, .{
                .table_id = scope.table_id,
                .source_id = scope.source_id,
                .expected_revision = state.revision,
                .expected_binding = scope.identity(),
                .expected_catalog_digest = catalog_digest,
                .mutation = .{ .close = {} },
            }, context) catch |err| switch (err) {
                error.SourceControlConflict, error.MetadataMutationNotApplied, error.MetadataMutationOutcomeUnknown => {},
                else => return err,
            };
        }
        platform_time.sleepNs(100 * std.time.ns_per_ms);
    }
    return error.TableTransitionActive;
}

fn retireNativeReplicationSourceRoots(
    svc: anytype,
    a: std.mem.Allocator,
    catalog: api_table_catalog.CatalogSource,
    admission: @import("../api/source_destination_admission.zig").Admission,
    table: metadata_table_manager.TableRecord,
    state: @import("source_control.zig").State,
    context: api_operation.RequestContext,
) !void {
    const local = @import("antfly_local_sources");
    const authority = state.checkpoint_authority orelse return error.SourceBindingConflict;
    const scope = state.scope orelse return error.SourceBindingConflict;
    if (!state.closing or state.native_bootstrap_checkpoint == null)
        return error.SourceBindingConflict;
    var snapshot = try @import("source_scope_capture.zig").readOnService(svc, a, .{
        .metadata_group_id = authority.owner.metadata_group_id,
        .metadata_incarnation = authority.owner.metadata_incarnation,
        .actor_table_id = scope.table_id,
        .source_id = scope.source_id,
        .minimum_applied_index = 1,
    }, context);
    defer snapshot.deinit(a);
    if (snapshot.actor_revision != state.revision) return error.SourceBindingConflict;
    if (state.retired) try snapshot.requireDrop() else try snapshot.requireClose();

    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const definitions = try std.json.parseFromSlice(std.json.Value, scratch, table.replication_sources_json, .{ .duplicate_field_behavior = .@"error" });
    if (definitions.value != .array or scope.source_ordinal >= definitions.value.array.items.len)
        return error.SourceBindingConflict;
    const definition = definitions.value.array.items[scope.source_ordinal];
    const direct = try @import("source_control.zig").sourceMayWriteNativeDestination(definition, table.name, table.name);
    var names: std.StringArrayHashMapUnmanaged(void) = .empty;
    try names.put(scratch, authority.table_name, {});
    if (direct) try names.put(scratch, table.name, {});
    if (definition.object.get("routes")) |routes| {
        if (routes == .array) for (routes.array.items) |route| {
            try names.put(scratch, try @import("source_control.zig").routeStorageTable(route), {});
        };
    }

    const Root = struct {
        name: []const u8,
        fence: metadata_api.CatalogRouteFence,
        owner: local.storage_transaction_completion.RoutedOwner,
    };
    var roots: std.ArrayListUnmanaged(Root) = .empty;
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    var revision: ?u64 = null;
    var found_checkpoint = false;
    for (names.keys()) |name| {
        try context.ensureActive();
        var routing = (try api_table_catalog.captureTableRouting(scratch, catalog, name, catalog.requestBudget(context), true)) orelse return error.TopologyChanged;
        defer routing.deinit(scratch);
        if (!routing.coversKeyspace() or routing.snapshot.value.metadata_group_id != authority.owner.metadata_group_id or
            !std.meta.eql(routing.snapshot.value.metadata_incarnation, @as(?[32]u8, authority.owner.metadata_incarnation)))
            return error.TopologyChanged;
        if (revision) |prior| {
            if (routing.snapshot.value.catalog_revision != prior) return error.TopologyChanged;
        } else revision = routing.snapshot.value.catalog_revision;
        const target = for (routing.snapshot.value.tables) |entry| {
            if (entry.table_id == routing.table_id) break entry;
        } else return error.TopologyChanged;
        const binding = @import("changefeed_control.zig").tableBinding(target);
        // A hosted bind requires a prior durable cohort seal. After
        // the actor's closing cut, an unsealed root has no admitted bind
        // to fence. Keep its legacy producer policy intact.
        const sealed = try store.nativeRootProducerCohortSealed(svc.metadata_group_id, name, binding);
        if (!sealed and !std.mem.eql(u8, name, authority.table_name)) continue;
        for (routing.ranges) |range| {
            const route = routing.resolveRouteForKey(range.start_key) orelse return error.TopologyChanged;
            const fence = routing.fenceForRoute(route);
            const captured = try admission.coordinator.owners.read(a, fence, name, .{
                .version = 1,
                .expected_table_binding = binding,
            }, context);
            if (std.mem.eql(u8, name, authority.table_name)) {
                if (authority.requireOwner(captured.owner)) |_| {
                    found_checkpoint = true;
                } else |err| switch (err) {
                    error.SourceBindingConflict => {},
                    else => return err,
                }
            }
            if (sealed) try roots.append(scratch, .{ .name = name, .fence = fence, .owner = captured.owner });
        }
    }
    if (!found_checkpoint) return error.TopologyChanged;
    var proof = std.crypto.hash.sha2.Sha256.init(.{});
    proof.update("antfly:native-postgres-source-retirement:v1");
    proof.update(&scope.identity());
    for (roots.items) |root| {
        try context.ensureActive();
        const intent: local.storage_source_scope_control.Intent = .{
            .version = 1,
            .owner = root.owner,
            .spec = snapshot.spec,
            .minimum_metadata_index = snapshot.cut.index,
            .action = .close,
        };
        if (state.retired) {
            try admission.dropClosedScope(a, root.fence, root.name, intent, context);
        } else {
            try admission.requireScope(a, root.fence, root.name, intent, context);
        }
        proof.update(&root.owner.digest());
    }
    const digest = proof.finalResult();
    const receipt = std.fmt.bytesToHex(digest, .lower);
    const control = @import("source_control.zig");
    try control.mutateOnService(svc, a, .{
        .table_id = scope.table_id,
        .source_id = scope.source_id,
        .expected_revision = state.revision,
        .expected_binding = scope.identity(),
        .expected_catalog_digest = control.digest(table.replication_sources_json),
        .mutation = if (state.retired)
            .{ .fence_checkpoint = .{ .authority_digest = authority.digest(), .proof = digest } }
        else
            .{ .retire = .{ .receipt = &receipt } },
    }, context);
}

fn readCheckpointOwner(
    hosted: *@import("../api/hosted_completion.zig").Hosted,
    a: std.mem.Allocator,
    fence: @import("api.zig").CatalogRouteFence,
    table: []const u8,
    binding: [32]u8,
    context: api_operation.RequestContext,
) !@import("../api/history_owner_operations.zig").Reply {
    var observation = hosted.*;
    observation.provision_policy = false;
    const query: @import("../api/history_owner_operations.zig").Request = .{
        .version = 1,
        .expected_table_binding = binding,
    };
    // Use the current qualified policy on an established root. A merge can
    // block new history control writes while the source actor is draining.
    return observation.coordinator().owners.read(a, fence, table, query, context) catch |err| switch (err) {
        error.ChangefeedCapabilityUnsupported => hosted.coordinator().owners.read(a, fence, table, query, context),
        else => return err,
    };
}

fn readMergeCheckpointReceiver(
    catalog: api_table_catalog.CatalogSource,
    hosted: *@import("../api/hosted_completion.zig").Hosted,
    a: std.mem.Allocator,
    receiver_group: u64,
    table: []const u8,
    binding: [32]u8,
    context: api_operation.RequestContext,
) !@import("source_control.zig").checkpoint_authority.Owner {
    var routing = (try api_table_catalog.captureTableRouting(a, catalog, table, catalog.requestBudget(context), true)) orelse return error.TopologyChanged;
    defer routing.deinit(a);
    const receiver = for (routing.ranges) |range| {
        if (range.group_id == receiver_group) break range;
    } else return error.TopologyChanged;
    const route = routing.resolveRouteForKey(receiver.start_key) orelse return error.TopologyChanged;
    if (route.group_id != receiver_group) return error.TopologyChanged;
    const qualified = try readCheckpointOwner(hosted, a, routing.fenceForRoute(route), table, binding, context);
    return qualified.owner;
}

pub const MergeCheckpointAction = enum { provision_receiver, transfer };

pub fn prepareOnlineMergeSourceCheckpoints(svc: anytype, a: std.mem.Allocator, merge: @import("transition_state.zig").MergeTransitionRecord, catalog: api_table_catalog.CatalogSource, hosted: *@import("../api/hosted_completion.zig").Hosted, action: MergeCheckpointAction, context: api_operation.RequestContext) !bool {
    const control = @import("source_control.zig");
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    if (action == .provision_receiver) {
        const table = (try store.getTable(a, svc.metadata_group_id, merge.table_contract.table_id)) orelse return error.TopologyChanged;
        defer metadata_table_manager.freeTable(a, table);
        if (table.storage.engine != .local or table.replication_sources_json.len == 0) return true;
        const sources = try std.json.parseFromSlice(std.json.Value, a, table.replication_sources_json, .{ .duplicate_field_behavior = .@"error" });
        defer sources.deinit();
        if (sources.value != .array) return error.InvalidReplicationSourceConfig;
        if (sources.value.array.items.len == 0) return true;
        var external = try @import("antfly_local_sources").serverless_external_source_schema_binding.externalBindingFromSchemaJsonAlloc(a, table.schema_json);
        defer if (external) |*binding| binding.deinit(a);
        if (external != null) return true;
        // A source can establish its checkpoint during merge admission or
        // snapshot copy. Prepare the receiver from the configured sources.
        _ = try readMergeCheckpointReceiver(catalog, hosted, a, merge.receiver_group_id, table.name, @import("changefeed_control.zig").tableBinding(table), context);
        return true;
    }
    var after: ?@import("source_legacy_intake.zig").CheckpointActor = null;
    while (true) {
        try context.ensureActive();
        const page = try store.sourceCheckpointActorsFiltered(svc.metadata_group_id, merge.donor_group_id, after, true);
        for (page.items()) |actor| {
            var scratch = std.heap.ArenaAllocator.init(a);
            defer scratch.deinit();
            const temporary = scratch.allocator();
            const raw = try store.getSourceControl(temporary, svc.metadata_group_id, actor.table_id, actor.source_id);
            const state = (try control.parse(temporary, raw)).value;
            const authority = state.checkpoint_authority orelse return error.SourceBindingConflict;
            if (authority.owner.group_id != merge.donor_group_id) return false;
            if (state.checkpoint_transfer_target) |target| {
                if (target.owner.group_id != merge.receiver_group_id or state.checkpoint_transfer_merge_id != merge.transition_id) return error.SourceBindingConflict;
                if (state.checkpoint_preparation == null) return false;
                continue;
            }
            _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, metadata_topology_protocol.source_successor_retirement_guard_version);
            const binding = state.scope orelse return error.SourceBindingConflict;
            const table = (try store.getTable(temporary, svc.metadata_group_id, actor.table_id)) orelse return error.SourceBindingConflict;
            const current = try readMergeCheckpointReceiver(catalog, hosted, temporary, merge.receiver_group_id, authority.table_name, authority.owner.table_binding, context);
            var target = authority;
            target.owner = current;
            try control.mutateOnService(svc, temporary, .{
                .table_id = actor.table_id,
                .source_id = actor.source_id,
                .expected_revision = state.revision,
                .expected_binding = binding.identity(),
                .expected_catalog_digest = control.digest(table.replication_sources_json),
                .mutation = .{ .begin_checkpoint_transfer = .{ .target = target, .online_merge_id = merge.transition_id } },
            }, context);
            return false;
        }
        if (page.len < page.actors.len) return true;
        after = page.items()[page.len - 1];
    }
}

fn advanceCheckpointOwnership(svc: anytype, a: std.mem.Allocator, state: @import("source_control.zig").State, catalog_digest: [32]u8, catalog: api_table_catalog.CatalogSource, hosted: *@import("../api/hosted_completion.zig").Hosted, admission: @import("../api/source_destination_admission.zig").Admission, context: api_operation.RequestContext) !void {
    const control = @import("source_control.zig");
    const native = @import("antfly_local_sources").storage_source_scope_control;
    const scope = state.scope orelse return error.SourceBindingConflict;
    const donor = state.checkpoint_authority orelse return error.SourceBindingConflict;
    const target = state.checkpoint_transfer_target orelse return error.SourceBindingConflict;
    if (!state.checkpointTransferDrained()) return error.SourcePendingWork;
    _ = try svc.ensureTableTopologyProtocolReadyWithContext(context, metadata_topology_protocol.source_successor_retirement_guard_version);
    var snapshot = try @import("source_scope_capture.zig").readOnService(svc, a, .{
        .metadata_group_id = donor.owner.metadata_group_id,
        .metadata_incarnation = donor.owner.metadata_incarnation,
        .actor_table_id = scope.table_id,
        .source_id = scope.source_id,
        .minimum_applied_index = 1,
    }, context);
    defer snapshot.deinit(a);
    if (snapshot.actor_revision != state.revision) return error.SourcePendingWork;

    const authority = if (state.checkpoint_preparation == null) donor else target;
    var routing = (try api_table_catalog.captureTableRouting(a, catalog, authority.table_name, catalog.requestBudget(context), true)) orelse return error.TopologyChanged;
    defer routing.deinit(a);
    if (state.checkpoint_preparation != null) {
        // A merge-scoped install needs the catalog's cutover or rollback
        // proof, even if our routing view already excludes the donor.
        if (snapshot.prepared_install == null) return;
        if (state.checkpoint_transfer_merge_id == null) {
            for (routing.ranges) |range| {
                if (range.group_id == donor.owner.group_id) return;
            }
        }
    }
    const owner_range = for (routing.ranges) |range| {
        if (range.group_id == authority.owner.group_id) break range;
    } else return error.TopologyChanged;
    const route = routing.resolveRouteForKey(owner_range.start_key) orelse return error.TopologyChanged;
    const fence = routing.fenceForRoute(route);
    const owner = (readCheckpointOwner(hosted, a, fence, authority.table_name, authority.owner.table_binding, context) catch |err| {
        std.log.debug("source checkpoint owner observation failed table={s} group={d} installing={} err={s}", .{ authority.table_name, authority.owner.group_id, state.checkpoint_preparation != null, @errorName(err) });
        return err;
    }).owner;
    try authority.requireOwner(owner);
    var intent: native.Intent = .{
        .version = 1,
        .owner = owner,
        .spec = snapshot.spec,
        .minimum_metadata_index = snapshot.cut.index,
        .action = .close_checkpoint,
    };
    const mutation: control.Mutation = if (state.checkpoint_preparation) |prepared| adopt: {
        var successor = target;
        successor.owner = owner;
        if (!target.samePhysicalAuthority(successor)) return error.TopologyChanged;
        intent.spec.checkpoint_owner = try native.scope.Basis.fromOwner(owner);
        intent.action = .{ .install_checkpoint = prepared.transfer };
        const receipt = admission.installCheckpoint(a, fence, target.table_name, intent, context) catch |err| {
            std.log.debug("source checkpoint install failed table={s} group={d} err={s}", .{ target.table_name, owner.group_id, @errorName(err) });
            return err;
        };
        const adoption: control.checkpoint_authority.Adoption = .{
            .previous = donor.digest(),
            .successor = successor,
            .transfer = prepared.transfer,
            .installed = receipt,
        };
        try adoption.requireTransfer(a, donor);
        break :adopt .{ .adopt_checkpoint_successor = adoption };
    } else prepare: {
        try admission.requireScope(a, fence, donor.table_name, intent, context);
        const reads = admission.scope_reads orelse return error.ChangefeedCapabilityUnsupported;
        const query: native.Query = .{
            .version = 1,
            .owner = owner,
            .domain = intent.spec.domain(),
            .minimum_applied_index = 1,
            .checkpoint_evidence = .donor,
        };
        const observed = try reads.read(a, fence, donor.table_name, query, context);
        try observed.validate(query);
        break :prepare .{ .prepare_checkpoint_successor = .{ .successor = target, .transfer = observed.checkpoint_donor.? } };
    };
    try control.mutateOnService(svc, a, .{
        .table_id = scope.table_id,
        .source_id = scope.source_id,
        .expected_revision = state.revision,
        .expected_binding = scope.identity(),
        .expected_catalog_digest = catalog_digest,
        .mutation = mutation,
    }, context);
}

pub fn advanceScopedReplicationSource(svc: anytype, a: std.mem.Allocator, runner: *metadata_replication_backfill.StreamingReplicationRunner, table: metadata_table_manager.TableRecord, ordinal: u32, state: @import("source_control.zig").State, catalog: api_table_catalog.CatalogSource, hosted: *@import("../api/hosted_completion.zig").Hosted, retained: ?@import("../api/source_payload_retention.zig").Store, context: api_operation.RequestContext) !void {
    const control = @import("source_control.zig");
    const scope = state.scope orelse return error.SourceBindingConflict;
    const store = svc.projectedStore() orelse return error.MissingMetadataStore;
    var admission = hosted.sourceAdmission();
    admission.retained_payload_store = retained;
    if (state.payload_prewrite != null) {
        try svc.ensureNativeSourceWork(context);
        return @import("../api/source_destination_completion.zig").recoverPayloadPrewrite(
            svc,
            retained,
            a,
            state,
            control.digest(table.replication_sources_json),
            context,
        );
    }
    if (state.artifact_control.?.current) |record| {
        try svc.ensureNativeSourceWork(context);
        @import("../api/source_destination_completion.zig").recover(svc, admission, a, state, control.digest(table.replication_sources_json), context) catch |err| {
            std.log.debug("source retained delivery recovery deferred phase={s} transferring={} err={s}", .{ @tagName(record.phase), state.checkpoint_transfer_target != null, @errorName(err) });
            return err;
        };
        if (record.phase != .reserved or state.closing or state.checkpoint_transfer_target != null) return;
        const after = try control.readOnService(svc, a, scope.table_id, scope.source_id, context);
        defer a.free(after);
        var latest = try control.parse(a, after);
        defer latest.deinit();
        if (latest.value.revision != state.revision) return;
    } else if (state.pending != null and state.closing and state.pending_no_admission_receipt != null) {
        return @import("../api/source_destination_completion.zig").recover(svc, admission, a, state, control.digest(table.replication_sources_json), context);
    } else if ((state.pending != null and state.pending_no_admission_receipt == null) or
        state.outstanding.len != 0) return;
    if (state.closing) {
        try retireNativeReplicationSourceRoots(svc, a, catalog, admission, table, state, context);
        return;
    }
    if (state.checkpoint_transfer_target != null) {
        try svc.ensureNativeSourceWork(context);
        return advanceCheckpointOwnership(svc, a, state, control.digest(table.replication_sources_json), catalog, hosted, admission, context);
    }
    const source_status = (try store.getReplicationSourceStatus(a, svc.metadata_group_id, scope.table_id, ordinal)) orelse return;
    defer metadata_table_manager.freeReplicationSourceStatus(a, source_status);
    try svc.ensureNativeSourceWork(context);
    if (state.native_bootstrap_checkpoint != null and state.accepted.sequence == 0) {
        try svc.ensureLinearizableReadWithContext(context);
        if (!try store.nativeRootProducerCohortReady(a, svc.metadata_group_id, state.checkpoint_authority.?.table_name))
            return error.SourcePendingWork;
    }
    if (try @import("native_source_delivery.zig").bootstrapCertification(table, source_status, state)) |write|
        return control.mutateOnService(svc, a, write, context);
    var snapshot = if (state.native_bootstrap_checkpoint != null) blk: {
        const authority = state.checkpoint_authority.?;
        break :blk try @import("source_scope_capture.zig").readOnService(svc, a, .{
            .metadata_group_id = authority.owner.metadata_group_id,
            .metadata_incarnation = authority.owner.metadata_incarnation,
            .actor_table_id = scope.table_id,
            .source_id = scope.source_id,
            .minimum_applied_index = 1,
        }, context);
    } else null;
    defer if (snapshot) |*captured| captured.deinit(a);
    if (state.stream_failure) |failure| if (failure.terminal) return;
    runner.stageScopedStream(svc, admission, table, source_status, state, snapshot, context) catch |err| {
        std.log.debug("source stream stage failed table={s} replacement={} err={s}", .{ table.name, state.pending_no_admission_receipt != null, @errorName(err) });
        return err;
    };
    if (state.stream_failure != null) {
        const latest_raw = try control.readOnService(svc, a, scope.table_id, scope.source_id, context);
        defer a.free(latest_raw);
        var latest = try control.parse(a, latest_raw);
        defer latest.deinit();
        try observeScopedStreamFailure(svc, a, table, latest.value, null, context);
    }
}

pub fn scopedWorkContext(context: api_operation.RequestContext) !api_operation.RequestContext {
    var work = try context.platformDeadline();
    if (work.deadline_ns) |deadline| {
        const remaining = deadline -| platform_time.monotonicNs();
        // Leave bounded time for a health observation in this round.
        work.deadline_ns = deadline - @min(250 * std.time.ns_per_ms, remaining / 8);
    }
    return work;
}

pub fn recordScopedStreamError(svc: anytype, a: std.mem.Allocator, table: metadata_table_manager.TableRecord, state: @import("source_control.zig").State, err: anyerror, context: api_operation.RequestContext) !void {
    if (state.closing or state.retired or metadata_replication_backfill.replicationErrorEndsRound(err)) return;
    if (state.stream_failure) |previous| {
        if (previous.terminal or std.mem.eql(u8, previous.code, @errorName(err))) return;
    }
    const control = @import("source_control.zig");
    const scope = state.scope orelse return;
    var reporting = context;
    // Reporting shares the caller's round deadline and cancellation.
    reporting = try reporting.platformDeadline();
    const report_limit = platform_time.monotonicNs() +| std.time.ns_per_s;
    reporting.deadline_ns = @min(reporting.deadline_ns orelse report_limit, report_limit);
    try svc.ensureNativeSourceWork(reporting);
    const raw = try control.readOnService(svc, a, scope.table_id, scope.source_id, reporting);
    defer a.free(raw);
    var parsed = try control.parse(a, raw);
    defer parsed.deinit();
    const current = parsed.value;
    // A revision change can represent successful or superseding work.
    // Only attribute this failure to the exact observed attempt.
    if (current.revision != state.revision or !std.meta.eql(current.scope, state.scope) or current.closing or current.retired) return;
    const terminal = std.mem.eql(u8, metadata_replication_backfill.classifyReplicationError(err), "terminal");
    if (current.stream_failure) |previous| {
        if (previous.terminal or std.mem.eql(u8, previous.code, @errorName(err))) return;
    }
    try observeScopedStreamFailure(svc, a, table, current, .{
        .code = @errorName(err),
        .terminal = terminal,
        .observed_at_ms = @max(1, platform_time.realtimeNs() / std.time.ns_per_ms),
    }, reporting);
}

fn observeScopedStreamFailure(svc: anytype, a: std.mem.Allocator, table: metadata_table_manager.TableRecord, state: @import("source_control.zig").State, failure: ?@import("source_control.zig").StreamFailure, context: api_operation.RequestContext) !void {
    const control = @import("source_control.zig");
    const scope = state.scope orelse return error.SourceBindingConflict;
    try svc.ensureNativeSourceWork(context);
    var write: control.Write = .{
        .table_id = scope.table_id,
        .source_id = scope.source_id,
        .expected_revision = state.revision,
        .expected_binding = scope.identity(),
        .expected_catalog_digest = control.digest(table.replication_sources_json),
        .mutation = .{ .observe_qualified_stream_failure = failure },
    };
    control.mutateOnService(svc, a, write, context) catch |err| switch (err) {
        error.TableTopologyProtocolUpgradeRequired => {
            write.mutation = .{ .observe_stream_failure = failure };
            control.mutateOnService(svc, a, write, context) catch |legacy_err| switch (legacy_err) {
                error.TableTopologyProtocolUpgradeRequired => {},
                else => return legacy_err,
            };
        },
        else => return err,
    };
}
