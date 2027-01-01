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

//! Ordered catalog commands and reads for a dedicated metadata group.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const ProofPolicy = @import("hybrid_proof.zig").Policy;
const GroupFloor = @import("hybrid_proof.zig").GroupFloor;
const storage = @import("storage/mod.zig");
const incarnation = @import("antfly_local_sources").metadata_incarnation;
const replicated = @import("../common/replicated_write.zig");
const application = @import("../replication/application.zig");
const adapter = @import("../quepaxa/apply.zig");
const metadata_snapshot = @import("quepaxa_snapshot.zig");
const jobs = @import("job_state.zig");
const RequestContext = @import("antfly_local_sources").api_operation.RequestContext;
const ranked = @import("quepaxa_ranked_sql.zig");
pub const RankedGate = ranked.Gate;
const Owner = @import("quepaxa_owner.zig").Owner;
const topology_protocol = @import("topology_protocol.zig");
const placement = @import("initial_placement.zig");
const successor = @import("quepaxa_successor_plan.zig");

pub const application_id = std.mem.readInt(u64, "AFMCATL1", .big);
/// Scoped to this catalog application. Casts can resolve to routines.
pub const sql_cast_and_routine_reads: u64 = 1 << 0;
/// The catalog application's baseline includes table lifecycle decoding and
/// lake index catalog cleanup, which every table drop must understand.
pub const table_topology_version = topology_protocol.lake_index_catalog_version;
/// Install the source guard when the restore worker starts. Cohort audience
/// bindings raise the floor only when a restore needs them.
pub const restore_topology_version = topology_protocol.source_restore_guard_version;
pub const graph_topology_version = topology_protocol.graph_external_commit_version;
pub const graph_receipt_topology_version = topology_protocol.graph_request_receipt_version;

/// Called behind the admin read barrier. Probe every metadata voter, then
/// check the competing repair at this exact predecessor epoch. Drafts can
/// be refreshed while the same migration owns the reservation. Seals also
/// need an explicit match against the durable protected return intent.
pub fn nativeReturnPreflight(a: std.mem.Allocator, peer: anytype, store: anytype, group: u64, epoch: u64, reservation: ?[32]u8) !successor.NativeReturnPreflight {
    const required = topology_protocol.native_return_cutover_version;
    try peer.requireDecoderVersion(required);
    const cfg = peer.log.config;
    if (try store.getQuePaxaSuccessorPlan(a, cfg.group, group, epoch)) |reserved| {
        defer reserved.deinit();
        return error.ConflictingSuccessorPlan;
    }
    const observed = if (reservation) |expected| blk: {
        const actual = (try store.nativeReturnReservationDigest(cfg.group, group, epoch)) orelse return error.SuccessorPlanNotApplied;
        if (!std.meta.eql(actual, expected)) return error.ConflictingSuccessorPlan;
        break :blk actual;
    } else null;
    return .{
        .group = group,
        .predecessor_epoch = epoch,
        .metadata_group = cfg.group,
        .metadata_incarnation = cfg.incarnation orelse return error.MetadataSnapshotUnavailable,
        .native_return_decoder = required,
        .unreserved = true,
        .native_return_reservation = observed,
    };
}

pub fn isRelationalIndexDelivery(command: storage.TransitionCommand) bool {
    return switch (command) {
        .accept_relational_index_delivery, .complete_relational_index_source => true,
        else => false,
    };
}

/// Only a scoped admission, proof or retirement may use the higher decoder.
/// Inspect the schema manifest separately from the raw owner input bytes.
pub fn indexCommandFenceDecoder(command: storage.TransitionCommand) ?u16 {
    const wire = @import("schema_reader_wire.zig");
    const scoped = switch (command) {
        .begin_relational_index_publication => |bytes| wire.requiresScopedIndexAdmission(bytes),
        .apply_schema_validation => |bytes| if (@import("schema_validation/ledger.zig").decoderJson(bytes)) |manifest| wire.requiresNativeOwnerPin(manifest) else false,
        .ack_relational_index_publication => |bytes| wire.indexOwnerAckDecoderVersion(bytes) == topology_protocol.index_command_fence_version,
        .accept_relational_index_delivery, .complete_relational_index_source => |bytes| wire.indexDeliveryDecoderVersion(bytes) == topology_protocol.index_command_fence_version,
        .apply_system_catalog => |bytes| wire.requiresIndexRetirement(bytes),
        else => false,
    };
    return if (scoped) topology_protocol.index_command_fence_version else null;
}

pub fn lostNativeSettlement(command: storage.TransitionCommand) bool {
    if (command != .apply_sql_relation_boot) return false;
    return @import("schema_reader_wire.zig").sqlRelationBootDecoderVersion(command.apply_sql_relation_boot) == topology_protocol.lost_native_settlement_version;
}

pub fn isGuardedDocumentViewTable(table: @import("table_manager.zig").TableRecord) bool {
    const requirements = table.schema_reader_requirements orelse return false;
    return requirements.semantic_version >= @import("antfly_local_sources").common_schema_readers.sql_view_index_semantic_version;
}

/// The shared classifier conservatively raises the decoder floor even for
/// unknown command revisions. Only a real table CREATE with an occupancy
/// proof may use this exception to the ordinary QuePaxa catalog ceiling.
fn namedTableCreate(bytes: []const u8) bool {
    const Shape = struct {
        version: u16,
        mutation: struct { kind: enum { table }, action: enum { create } },
        topology: struct { create: struct { table: struct {} } },
        sql_catalog_admission: struct {},
        constraint_name_admission: struct { namespace_id: u64 },
    };
    var buffer: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    const shape = std.json.parseFromSliceLeaky(Shape, fixed.allocator(), bytes, .{ .ignore_unknown_fields = true }) catch return false;
    return shape.constraint_name_admission.namespace_id != 0 and switch (shape.version) {
        2, 3, storage.raft_apply_store.SystemCatalogCommand.creation_sources_version => true,
        else => false,
    };
}

/// Both FK children and partition parents reserve generated constraint
/// names. The shared preflight checks the schema, transitions and support
/// reservations. Classify their bound replicated plans here, leaving native
/// owners, command fences and partition births to their own admission paths.
fn namedInitialCreate(bytes: []const u8) bool {
    const publication = @import("fk_generation_publication.zig");
    if (bytes.len > publication.max_bytes) return false;
    const Shape = struct {
        action: enum { begin, seal_support },
        expected_revision: u64,
        plan_id: publication.Id,
        child_table_id: u64,
        catalog_coverage: enum { checks_v1 },
        plan: struct {
            id: publication.Id,
            catalog_coverage: enum { checks_v1 },
            retirement_scope: enum { hosted_store },
            expected_incarnation: [32]u8,
            namespace_id: u64,
            child: struct { table_id: u64, sql_persistence: ?struct {} = null },
            parents: []const struct {},
            self_transitions: []const struct {} = &.{},
            partition_parent: bool = false,
            partition_birth: ?struct {} = null,
            command_fence: ?struct {} = null,
            support_pending: bool = false,
            track_native_lifetime: bool = false,
            constraint_name_admission: struct { namespace_id: u64, names: []const struct {} },
        },
    };
    var buffer: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    const header = std.json.parseFromSliceLeaky(Shape, fixed.allocator(), bytes, .{ .ignore_unknown_fields = true }) catch return false;
    const plan = header.plan;
    if (!plan.partition_parent and plan.parents.len == 0 and plan.self_transitions.len == 0) return false;
    if (plan.partition_birth != null or plan.command_fence != null or
        plan.child.sql_persistence != null or plan.track_native_lifetime or !incarnation.isValid(plan.expected_incarnation)) return false;
    if (header.child_table_id == 0 or header.child_table_id != plan.child.table_id or
        std.mem.allEqual(u8, &header.plan_id, 0) or !std.meta.eql(header.plan_id, plan.id)) return false;
    if (plan.namespace_id == 0 or plan.constraint_name_admission.namespace_id != plan.namespace_id or
        plan.constraint_name_admission.names.len == 0) return false;
    return switch (header.action) {
        .begin => header.expected_revision == 0,
        .seal_support => header.expected_revision != 0 and !plan.support_pending,
    };
}

/// Catalog commands that require a dedicated, membership-scoped activation
/// above the ordinary QuePaxa topology profile.
pub fn preparedCatalogDecoder(a: std.mem.Allocator, command: storage.TransitionCommand) !?u16 {
    const lifecycle = @import("catalog_lifecycle.zig");
    if (try lifecycle.nativeRestoreJobDecoder(a, command)) |version| return version;
    if (try lifecycle.decoder(a, command)) |version| return version;
    const document_views = topology_protocol.sql_document_view_indexes_version;
    return switch (command) {
        .apply_transaction_sessions => topology_protocol.transaction_sessions_version,
        .reserve_sql_catalog_restore => topology_protocol.sql_catalog_reservation_version,
        .accept_sql_catalog_progress => topology_protocol.sql_catalog_progress_version,
        .update_sql_selinux_authority => topology_protocol.sql_selinux_approval_version,
        .apply_fk_initial_create => |bytes| if (namedInitialCreate(bytes)) topology_protocol.constraint_occupancy_decoder_version else null,
        .apply_system_catalog => |bytes| blk: {
            const wire = @import("schema_reader_wire.zig");
            if (wire.requiresSqlViewIndexProofs(bytes) or wire.requiresSqlDocumentViewReaders(bytes)) break :blk document_views;
            if (wire.requiresSqlCollationDdl(bytes)) break :blk topology_protocol.sql_collation_catalog_version;
            const markers = wire.catalogMarkers(bytes) orelse break :blk null;
            if (markers.contains(.sql_security_label) and markers.contains(.selinux_approval))
                break :blk topology_protocol.sql_selinux_approval_version;
            if (markers.contains(.sql_security_label) or markers.contains(.sql_security_labels))
                break :blk topology_protocol.sql_security_labels_version;
            if (markers.contains(.sql_catalog_admission) and namedTableCreate(bytes))
                break :blk topology_protocol.constraint_occupancy_decoder_version;
            const service = @import("service.zig");
            const base = service.sqlReplicationCatalogDecoder(markers) orelse break :blk null;
            break :blk @max(base, @import("catalog_proof_decoder.zig").publicationVersion(command));
        },
        .apply_sql_prepared_transaction => |bytes| blk: {
            const wire = @import("schema_reader_wire.zig");
            if (wire.statementTransactionDecoder(bytes)) |version| break :blk version;
            if (wire.requiresReplicatedSubscriptionDecoder(bytes)) break :blk topology_protocol.replicated_subscription_version;
            if (wire.requiresGraphHistoryCompletion(bytes)) break :blk topology_protocol.graph_history_completion_version;
            const publication = wire.sqlPreparedPublicationDecoder(bytes) orelse break :blk null;
            break :blk @max(publication, @import("catalog_proof_decoder.zig").publicationVersion(command));
        },
        .apply_table_topology => |topology| switch (topology) {
            .create => |create| if (isGuardedDocumentViewTable(create.table)) document_views else null,
            else => null,
        },
        .upsert_table => |table| blk: {
            const version = @import("schema_reader_wire.zig").retirementDecoderVersion(table);
            break :blk if (version == 0) null else version;
        },
        .compare_and_replace_table => |change| blk: {
            const wire = @import("schema_reader_wire.zig");
            var version = @max(wire.retirementDecoderVersion(change.expected), wire.retirementDecoderVersion(change.replacement));
            if (change.relation_guard) |guard| {
                if (guard.constraint_name_admission != null)
                    version = @max(version, topology_protocol.constraint_occupancy_decoder_version);
            }
            if (isGuardedDocumentViewTable(change.expected) or isGuardedDocumentViewTable(change.replacement)) version = @max(version, document_views);
            break :blk if (version == 0) null else version;
        },
        else => null,
    };
}

/// The first QuePaxa release requires live document confirmation and
/// cut-bound SQL grants for all new managed publications.
pub const lifecycle_activation: @import("catalog_lifecycle.zig").ActivationPolicy = .{
    .managed_publication = topology_protocol.managed_document_confirmation_version,
};

/// Native relation operations activate their own decoder before reserving a
/// layout or recording a prepared participant. HTTP admission and voting must
/// recognize exactly the same floors, including terminal layout retirement.
pub fn isNativeRelationDecoder(version: u16) bool {
    return switch (version) {
        topology_protocol.native_schema_migration_version,
        topology_protocol.native_fk_loss_version,
        topology_protocol.native_initial_fk_receipt_version,
        topology_protocol.native_initial_fk_cancel_version,
        topology_protocol.native_initial_fk_adoption_version,
        topology_protocol.native_initial_fk_provision_recovery_version,
        topology_protocol.native_initial_fk_forward_recovery_version,
        topology_protocol.native_initial_fk_image_replacement_version,
        topology_protocol.native_fk_lifetime_version,
        topology_protocol.native_fk_finalization_version,
        topology_protocol.relational_activation_commit_version,
        => true,
        else => false,
    };
}

pub fn topologyActivationDecoder(version: u16) ?u16 {
    if (version == topology_protocol.constraint_occupancy_decoder_version) return version;
    if (isStatementDecoder(version) or version == topology_protocol.stream_progress_version) return version;
    if (@import("catalog_lifecycle.zig").supportsDecoder(version) or isNativeRelationDecoder(version)) return version;
    return if (version <= table_topology_version)
        0
    else if (version == topology_protocol.transaction_sessions_version)
        version
    else if (version <= restore_topology_version)
        restore_activation_decoder_version
    else switch (version) {
        topology_protocol.sql_selinux_approval_version => version,
        topology_protocol.split_vector_bootstrap_version, topology_protocol.index_command_fence_version, topology_protocol.lost_native_settlement_version => version,
        topology_protocol.graph_publication_journal_version, topology_protocol.relational_retirement_retry_version => version,
        graph_topology_version => topology_protocol.quepaxa_graph_registry_version,
        graph_receipt_topology_version, topology_protocol.graph_unadmitted_abort_version, topology_protocol.fenced_initial_create_version, topology_protocol.quepaxa_schema_prefix_version, topology_protocol.quepaxa_schema_replay_version, topology_protocol.quepaxa_index_receipt_version, topology_protocol.quepaxa_index_delivery_version, topology_protocol.fenced_fk_generation_version, topology_protocol.store_root_replacement_version, topology_protocol.quepaxa_logical_publication_version, topology_protocol.replicated_subscription_version, topology_protocol.subscription_credential_issuer_version, topology_protocol.graph_history_completion_version => version,
        else => null,
    };
}
pub const restore_activation_decoder_version: u16 = topology_protocol.quepaxa_successor_plan_version + 1;
pub const restore_placement_decoder_version: u16 = restore_activation_decoder_version + 1;
pub const restore_cancel_placement_decoder_version: u16 = restore_placement_decoder_version + 1;

pub fn restoreTopologyDecoderVersion(version: u16) ?u16 {
    return switch (version) {
        0...restore_topology_version => restore_activation_decoder_version,
        graph_topology_version => topology_protocol.quepaxa_graph_registry_version,
        topology_protocol.restore_audience_bindings_version,
        topology_protocol.restore_single_audience_binding_version,
        => topology_protocol.restore_single_audience_binding_version,
        else => null,
    };
}

/// Registration inherits the durable proof floor even when its own
/// command needs an older decoder. These versions do not expand DDL or
/// restore admission.
pub fn isProofDecoder(version: u16) bool {
    return switch (version) {
        ProofPolicy.sql_binding.version(),
        ProofPolicy.index_publication.version(),
        ProofPolicy.schema_validation.version(),
        topology_protocol.fenced_schema_validation_version,
        ProofPolicy.logical_capture.version(),
        ProofPolicy.logical_collection.version(),
        ProofPolicy.fk_generation.version(),
        GroupFloor.replication_receipts.version(),
        GroupFloor.replication_bootstrap.version(),
        GroupFloor.initial_child.version(),
        ProofPolicy.native_initial_child.version(),
        topology_protocol.lost_initial_child_version,
        topology_protocol.remote_parent_loss_version,
        topology_protocol.parent_boot_loss_version,
        topology_protocol.consensus_proof_version,
        => true,
        else => false,
    };
}

pub fn splitVectorRegistration(command: storage.TransitionCommand) bool {
    return switch (command) {
        .register_store, .upsert_store, .upsert_store_heartbeat => |record| record.artifact_sources_protocol_version == @import("table_manager.zig").split_vector_protocol_version,
        else => false,
    };
}

test "QuePaxa proof decoder advertisement gates native return preflight on every voter and the exact reservation" {
    const a = std.testing.allocator;
    const metadata_group = @import("antfly_local_sources").common_group_ids.main_metadata_group_id;
    const Fixture = struct {
        const Reservation = struct {
            fn deinit(_: @This()) void {}
        };
        log: struct { config: struct { group: u64, incarnation: ?[32]u8 } },
        decoders: [3]u16,
        reserved: bool = false,
        admitted: ?[32]u8 = null,

        fn requireDecoderVersion(self: *@This(), required: u16) !void {
            for (self.decoders) |version| if (version < required) return error.ApplicationDecoderUnavailable;
        }

        fn getQuePaxaSuccessorPlan(self: *@This(), _: std.mem.Allocator, catalog: u64, group: u64, epoch: u64) !?Reservation {
            try std.testing.expect(catalog == metadata_group and group == 13 and epoch == 2);
            return if (self.reserved) .{} else null;
        }

        fn nativeReturnReservationDigest(self: *@This(), catalog: u64, group: u64, epoch: u64) !?[32]u8 {
            try std.testing.expect(catalog == metadata_group and group == 13 and epoch == 2);
            return self.admitted;
        }
    };
    const floor = topology_protocol.native_return_cutover_version;
    try std.testing.expectEqual(@as(u16, 400), floor);
    try std.testing.expectEqual(floor, try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(a, .{ .apply_native_return_cutover = "" }));
    var f: Fixture = .{
        .log = .{ .config = .{ .group = metadata_group, .incarnation = @splat(7) } },
        .decoders = .{ floor, floor, floor - 1 },
    };
    try std.testing.expectError(error.ApplicationDecoderUnavailable, nativeReturnPreflight(a, &f, &f, 13, 2, null));
    f.decoders[2] = floor;
    f.reserved = true;
    try std.testing.expectError(error.ConflictingSuccessorPlan, nativeReturnPreflight(a, &f, &f, 13, 2, null));
    f.reserved = false;
    const evidence = try nativeReturnPreflight(a, &f, &f, 13, 2, null);
    const bytes = try std.json.Stringify.valueAlloc(a, evidence, .{});
    defer a.free(bytes);
    const check = successor.NativeReturnPreflight.require;
    try check(a, bytes, 13, 2, metadata_group, @splat(7));
    try std.testing.expectError(error.WrongReplicaPlacement, check(a, bytes, 14, 2, metadata_group, @splat(7)));
    try std.testing.expectError(error.WrongReplicaPlacement, check(a, bytes, 13, 1, metadata_group, @splat(7)));
    try std.testing.expectError(error.WrongReplicaPlacement, check(a, bytes, 13, 2, metadata_group + 1, @splat(7)));
    try std.testing.expectError(error.WrongReplicaPlacement, check(a, bytes, 13, 2, metadata_group, @splat(8)));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, check(a, "null", 13, 2, metadata_group, @splat(7)));
    var old = evidence;
    old.native_return_decoder = floor - 1;
    const stale = try std.json.Stringify.valueAlloc(a, old, .{});
    defer a.free(stale);
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, check(a, stale, 13, 2, metadata_group, @splat(7)));
    const required: [32]u8 = @splat(8);
    const check_seal = successor.NativeReturnPreflight.requireReservation;
    try std.testing.expectError(error.SuccessorPlanNotApplied, check_seal(a, bytes, 13, 2, metadata_group, @splat(7), required));
    try std.testing.expectError(error.SuccessorPlanNotApplied, nativeReturnPreflight(a, &f, &f, 13, 2, required));
    f.admitted = @splat(9);
    try std.testing.expectError(error.ConflictingSuccessorPlan, nativeReturnPreflight(a, &f, &f, 13, 2, required));
    f.admitted = required;
    const sealed = try nativeReturnPreflight(a, &f, &f, 13, 2, required);
    const scoped = try std.json.Stringify.valueAlloc(a, sealed, .{});
    defer a.free(scoped);
    try check_seal(a, scoped, 13, 2, metadata_group, @splat(7), required);
    try std.testing.expectError(error.ConflictingSuccessorPlan, check_seal(a, scoped, 13, 2, metadata_group, @splat(7), @splat(1)));
}

test "QuePaxa scoped index admission keeps lost native work above the signed boot floor" {
    const version = topology_protocol.lost_native_settlement_version;
    try std.testing.expectEqual(@as(?u16, version), catalogDecoderVersion(version));
    try std.testing.expectEqual(@as(?u16, null), restoreTopologyDecoderVersion(version));
    try std.testing.expect(!isProofDecoder(version));
    const settlement = "{\"command\":{\"settle_lost_native\":{}},\"boot_mldsa87\":{}}";
    try std.testing.expect(lostNativeSettlement(.{ .apply_sql_relation_boot = settlement }));
    try std.testing.expect(!lostNativeSettlement(.{ .apply_system_catalog = settlement }));
    try std.testing.expect(!lostNativeSettlement(.{ .apply_sql_relation_boot = "{\"boot_mldsa87\":{}}" }));
}

test "QuePaxa scoped index admission binds the native lost-drop reset to its own reservation" {
    const lifecycle = @import("catalog_lifecycle.zig");
    const service = @import("service.zig");
    const wire = @import("schema_reader_wire.zig");
    const a = std.testing.allocator;
    var region = std.heap.ArenaAllocator.init(a);
    defer region.deinit();
    const owned = region.allocator();
    const version = topology_protocol.lost_native_settlement_version;
    const target = .{
        .native_drop_settlement = @as([32]u8, @splat(1)),
        .native_reset = .{ .source_group_id = @as(u64, 7) },
        .empty_generation = true,
    };
    const plan = .{ .targets = [_]@TypeOf(target){target} };
    const encoded = try std.json.Stringify.valueAlloc(owned, plan, .{});
    const job: storage.TransitionCommand = .{ .create_restore_job_with_staging = .{ .key = "job", .value = "{}", .plan_json = encoded } };
    try std.testing.expectEqual(@as(?u16, version), try lifecycle.nativeRestoreJobDecoder(a, job));
    try std.testing.expectEqual(@as(?u16, version), try preparedCatalogDecoder(a, job));
    try std.testing.expectEqual(version, try service.transitionRequiredCoordinatedDecoderVersion(a, job));
    for ([_][]const u8{ "reserve", "publish", "cancel_reservation" }, 0..) |action, i| {
        const command: storage.TransitionCommand = .{ .apply_restore_staging = try std.json.Stringify.valueAlloc(owned, .{
            .action = action,
            .plan = plan,
            .record_reservation_outcome = true,
        }, .{}) };
        try std.testing.expectEqual(i == 0, try lifecycle.hasNativeDropReservation(a, command));
        try std.testing.expectEqual(version, try service.transitionRequiredCoordinatedDecoderVersion(a, command));
    }
    for ([_][]const u8{
        "{\"plan\":{\"targets\":[{\"native_drop_\\u0073ettlement\":null}]}}",
        "{\"native_drop_settlement\":true}",
        "{",
    }) |malformed| {
        const command: storage.TransitionCommand = .{ .apply_restore_staging = malformed };
        try std.testing.expect(wire.requiresNativeDropSettlement(malformed));
        try std.testing.expect(!try lifecycle.hasNativeDropReservation(a, command));
        try std.testing.expect((try service.transitionRequiredCoordinatedDecoderVersion(a, command)) >= version);
    }
    try std.testing.expect(!wire.requiresNativeDropSettlement("{\"schema_json\":\"native_drop_settlement\"}"));
    try std.testing.expect(!try lifecycle.hasNativeDropReservation(a, .{ .apply_sql_relation_boot = encoded }));
}

test "QuePaxa scoped index admission joins the native retirement floor on either side of a compare" {
    const a = std.testing.allocator;
    const version = topology_protocol.index_command_fence_version;
    var table: @import("table_manager.zig").TableRecord = .{
        .table_id = 17,
        .name = "parents",
        .sql_persistence = .{
            .kind = .unlogged,
            .owner_node_id = 1,
            .owner_store_id = 1,
            .generation_instance = @splat(1),
            .data_generation = 1,
        },
    };
    const initial = table;
    try std.testing.expectEqual(@as(?u16, null), try preparedCatalogDecoder(a, .{ .upsert_table = initial }));
    for ([_][]const u8{ "{}", "{\"retry_generation\":1}" }) |bytes| {
        table.relational_retirement_json = bytes;
        for ([_]storage.TransitionCommand{
            .{ .upsert_table = table },
            .{ .compare_and_replace_table = .{ .expected = table, .replacement = initial } },
            .{ .compare_and_replace_table = .{ .expected = initial, .replacement = table } },
        }) |command| {
            try std.testing.expectEqual(@as(?u16, version), try preparedCatalogDecoder(a, command));
            try std.testing.expectEqual(version, try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(a, command));
        }
    }
    table.sql_persistence = null;
    try std.testing.expectEqual(@as(?u16, topology_protocol.relational_retirement_retry_version), try preparedCatalogDecoder(a, .{ .upsert_table = table }));
}

test "QuePaxa scoped index admission has a dedicated catalog decoder" {
    const version = topology_protocol.index_command_fence_version;
    try std.testing.expectEqual(@as(?u16, version), catalogDecoderVersion(version));
    try std.testing.expectEqual(@as(?u16, null), restoreTopologyDecoderVersion(version));
    try std.testing.expect(!isProofDecoder(version));
    try std.testing.expect(version > table_topology_version);
    const scoped = "{\"plan\":{\"format_version\":2,\"index_command_fence\":{}}}";
    try std.testing.expectEqual(@as(?u16, version), indexCommandFenceDecoder(.{ .begin_relational_index_publication = scoped }));
    const pinned = "{\"proof\":{\"native_pin\":{}},\"closure_mldsa87\":\"signed\"}";
    for ([_]storage.TransitionCommand{
        .{ .begin_relational_index_publication = "{\"plan\":{\"format_version\":1,\"before\":{\"sql_persistence\":{\"kind\":\"unlogged\"}}}}" },
        .{ .ack_relational_index_publication = pinned },
        .{ .apply_schema_validation = pinned },
        .{ .accept_relational_index_delivery = pinned },
        .{ .complete_relational_index_source = pinned },
    }) |command| try std.testing.expectEqual(@as(?u16, version), indexCommandFenceDecoder(command));
    try std.testing.expectEqual(@as(?u16, null), indexCommandFenceDecoder(.{ .ack_relational_index_publication = "{\"proof\":{\"native_pin\":null}}" }));
    try std.testing.expectEqual(@as(?u16, null), indexCommandFenceDecoder(.{ .apply_schema_validation = "{\"proof\":{\"native_pin\":null},\"annotation\":\"native_pin\"}" }));
    try std.testing.expectEqual(@as(?u16, null), indexCommandFenceDecoder(.{ .begin_relational_index_publication = "{\"plan\":{\"format_version\":1}}" }));
    try std.testing.expectEqual(@as(?u16, null), indexCommandFenceDecoder(.{ .apply_system_catalog = scoped }));
    try std.testing.expectEqual(@as(?u16, version), indexCommandFenceDecoder(.{ .apply_system_catalog = "{\"sql_relation\":{\"change\":{\"sql_index_retirement\":{}}}}" }));
    try std.testing.expectEqual(@as(?u16, null), indexCommandFenceDecoder(.{ .apply_system_catalog = "{\"name\":\"sql_index_retirement\"}" }));
}

test "QuePaxa scoped index admission needs every decoder and the current voter set" {
    const Peer = struct {
        const Support = enum { supported, incompatible, unavailable };
        const Log = struct {
            config: struct {
                members: [3]u64 = .{ 11, 12, 13 },
                incarnation: ?[32]u8 = @splat('1'),
            } = .{},
        };
        log: *Log,
        support: Support = .incompatible,

        fn decoderSupport(self: *@This(), required: u16) !Support {
            try std.testing.expectEqual(topology_protocol.index_command_fence_version, required);
            return self.support;
        }
    };
    var log: Peer.Log = .{};
    var peer: Peer = .{ .log = &log };
    var group = Group(Peer){ .peer = &peer, .store = undefined };
    const required = indexCommandFenceDecoder(.{ .begin_relational_index_publication = "{\"plan\":{\"format_version\":2,\"index_command_fence\":{}}}" }).?;
    try std.testing.expectError(error.ApplicationDecoderUnavailable, group.requireNewDecoder(required));
    peer.support = .unavailable;
    try std.testing.expectError(error.QuorumUnavailable, group.requireNewDecoder(required));
    peer.support = .supported;
    try group.requireNewDecoder(required);
    const active = group.topologyActivation(required);
    try std.testing.expect(!group.topologyActivation(required - 1).satisfies(active));
    log.config.members = .{ 13, 11, 12 };
    try std.testing.expect(active.satisfies(group.topologyActivation(required)));
    log.config.members[0] = 14;
    try std.testing.expect(!active.satisfies(group.topologyActivation(required)));
    log.config.members = .{ 11, 12, 13 };
    log.config.incarnation = @splat('2');
    try std.testing.expect(!active.satisfies(group.topologyActivation(required)));
}

test "QuePaxa proof decoder advertisement preserves FK generation across a cold voter change" {
    const a = std.testing.allocator;
    const Peer = struct {
        const Log = struct {
            config: struct {
                members: [3]u64 = .{ 11, 12, 13 },
                incarnation: ?[32]u8 = @splat('1'),
            } = .{},
        };
        log: *Log,
    };
    var log: Peer.Log = .{};
    var peer: Peer = .{ .log = &log };
    const group = Group(Peer){ .peer = &peer, .store = undefined };
    const sql = ProofPolicy.sql_binding.version();
    const fk = ProofPolicy.fk_generation.version();
    const child = ProofPolicy.native_initial_child.version();
    const split = topology_protocol.split_vector_bootstrap_version;
    const lifetime = topology_protocol.native_fk_lifetime_version;
    for ([_][2]u16{
        .{ sql - 1, 0 },
        .{ sql, sql },
        .{ fk - 1, sql },
        .{ fk, fk },
        .{ child - 1, fk },
        .{ child, child },
        .{ split, split },
        .{ lifetime, lifetime },
    }) |pair| try std.testing.expectEqual(pair[1], group.storeRegistrationVersion(group.topologyActivation(pair[0])));

    const encoded = try std.json.Stringify.valueAlloc(a, group.topologyActivation(fk), .{});
    defer a.free(encoded);
    const recovered = try topology_protocol.decodeActivation(a, encoded);
    log.config.members = .{ 13, 11, 12 };
    try std.testing.expectEqual(fk, group.storeRegistrationVersion(recovered));
    log.config.members[0] = 14;
    try std.testing.expectEqual(0, group.storeRegistrationVersion(recovered));
    const replacement = group.topologyActivation(fk);
    const renewed = try std.json.Stringify.valueAlloc(a, replacement, .{});
    defer a.free(renewed);
    try topology_protocol.requireRetainedProofActivation(a, encoded, renewed);
    try std.testing.expectEqual(fk, group.storeRegistrationVersion(try topology_protocol.decodeActivation(a, renewed)));
    log.config.incarnation = @splat('2');
    try std.testing.expectEqual(0, group.storeRegistrationVersion(replacement));
}

test "QuePaxa split vector registration has a dedicated catalog decoder" {
    const version = topology_protocol.split_vector_bootstrap_version;
    try std.testing.expectEqual(@as(?u16, version), catalogDecoderVersion(version));
    try std.testing.expectEqual(@as(?u16, null), restoreTopologyDecoderVersion(version));
    try std.testing.expect(!isProofDecoder(version));
    try std.testing.expect(version > table_topology_version);
    var record: @import("table_manager.zig").StoreRecord = .{ .node_id = 2, .store_id = 2, .reporter_incarnation = 1, .artifact_sources_protocol_version = 4 };
    try std.testing.expect(!splitVectorRegistration(.{ .register_store = record }));
    record.artifact_sources_protocol_version = @import("table_manager.zig").split_vector_protocol_version;
    try std.testing.expect(splitVectorRegistration(.{ .register_store = record }));
    try std.testing.expect(splitVectorRegistration(.{ .upsert_store = record }));
    try std.testing.expect(splitVectorRegistration(.{ .upsert_store_heartbeat = record }));
    record.artifact_sources_protocol_version += 1;
    try std.testing.expect(!splitVectorRegistration(.{ .register_store = record }));
}

pub fn catalogDecoderVersion(version: u16) ?u16 {
    if (isProofDecoder(version)) return version;
    if (topologyActivationDecoder(version)) |decoder| return decoder;
    return restoreTopologyDecoderVersion(version);
}

test "QuePaxa native relation decoder activation matches named CREATE admission" {
    const a = std.testing.allocator;
    const floor = topology_protocol.constraint_occupancy_decoder_version;
    const prefix =
        \\{"version":2,"mutation":{"kind":"table","action":"create"},"sql_catalog_admission":{},
        \\"topology":{"create":{"table":{"sql_persistence":{"kind":"unlogged","owner_node_id":4,"owner_store_id":4,"data_generation":1,
        \\"generation_instance":[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]}}}},
    ;
    const command: storage.TransitionCommand = .{ .apply_system_catalog = prefix ++ "\"constraint_name_admission\":{\"namespace_id\":2}}" };
    try std.testing.expect(floor > table_topology_version);
    try std.testing.expectEqual(floor, try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(a, command));
    try std.testing.expectEqual(@as(?u16, floor), try preparedCatalogDecoder(a, command));
    try std.testing.expect(catalogDecoderVersion(floor) != null);
    for ([_][]const u8{
        prefix ++ "\"constraint_name_admission\":null}",
        prefix ++ "\"constraint_name_admission\":{\"namespace_id\":0}}",
        prefix ++ "\"annotation\":{\"constraint_name_admission\":{\"namespace_id\":2}}}",
        "{\"version\":2,\"sql_catalog_admission\":{},\"constraint_name_admission\":{\"namespace_id\":2}}",
    }) |bytes| try std.testing.expectEqual(@as(?u16, null), try preparedCatalogDecoder(a, .{ .apply_system_catalog = bytes }));
}

test "QuePaxa native relation decoder activation checks naming evidence on guarded replacements" {
    const a = std.testing.allocator;
    const floor = topology_protocol.constraint_occupancy_decoder_version;
    const table: @import("table_manager.zig").TableRecord = .{ .table_id = 7, .name = "items" };
    var command: storage.TransitionCommand = .{ .compare_and_replace_table = .{
        .expected = table,
        .replacement = table,
        .relation_guard = .{
            .target = .{ .name = table.name },
            .logical_table = table.name,
            .owner = .{ .table_id = table.table_id, .schema_version = 1, .schema_digest = @splat(1), .kind = .table },
            .incarnation = @splat(1),
        },
    } };
    try std.testing.expectEqual(@as(?u16, null), try preparedCatalogDecoder(a, command));
    const guard = &command.compare_and_replace_table.relation_guard.?;
    guard.constraint_name_admission = .{ .namespace_id = 2, .names = &.{.{ .name = "items_id_check", .kind = .check }} };
    try guard.validate();
    try std.testing.expectEqual(floor, try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(a, command));
    try std.testing.expectEqual(@as(?u16, floor), try preparedCatalogDecoder(a, command));
    try std.testing.expectEqual(@as(?u16, floor), catalogDecoderVersion(floor));
}

test "QuePaxa native relation decoder activation binds generated names to replicated partition and FK plans" {
    const publication = @import("fk_generation_publication.zig");
    const Probe = struct {
        fn expect(command: *const publication.InitialCommand, expected: ?u16) !void {
            const a = std.testing.allocator;
            const bytes = try std.json.Stringify.valueAlloc(a, command.*, .{});
            defer a.free(bytes);
            const transition: storage.TransitionCommand = .{ .apply_fk_initial_create = bytes };
            try std.testing.expectEqual(expected, try preparedCatalogDecoder(a, transition));
            if (expected) |version|
                try std.testing.expectEqual(version, try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(a, transition));
        }
    };
    const floor = topology_protocol.constraint_occupancy_decoder_version;
    try std.testing.expect(floor > topology_protocol.sql_partition_membership_version);
    const begin: publication.InitialCommand = .{
        .action = .begin,
        .plan_id = @splat(1),
        .child_table_id = 103,
        .expected_revision = 0,
        .catalog_coverage = .checks_v1,
        .plan = .{
            .id = @splat(1),
            .expected_incarnation = @splat('1'),
            .catalog_coverage = .checks_v1,
            .retirement_scope = .hosted_store,
            .catalog_id = 3,
            .expected_catalog_revision = 0,
            .logical_name = "events",
            .namespace_id = 2,
            .child = .{ .table_id = 103, .name = "table:3" },
            .child_ranges = &.{.{ .table_id = 103, .group_id = 13, .range_id = 13, .start_key = "" }},
            .parents = &.{},
            .partition_parent = true,
            .constraint_name_admission = .{ .namespace_id = 2, .names = &.{.{ .name = "events_pkey", .kind = .primary }} },
        },
    };
    try begin.validateShape();
    try Probe.expect(&begin, floor);
    var changed = begin;
    changed.action = .seal_support;
    try Probe.expect(&changed, null);
    changed.expected_revision = 1;
    try changed.validateShape();
    try Probe.expect(&changed, floor);
    changed = begin;
    changed.plan.?.partition_parent = false;
    try Probe.expect(&changed, null);
    const link = publication.Transition{
        .child_table_id = 103,
        .child_table_name = "table:3",
        .constraint_name = "events_parent_fkey",
        .expected_generation = null,
        .next_generation = @splat(2),
    };
    changed.plan.?.constraint_name_admission.?.names = &.{.{ .name = link.constraint_name, .kind = .foreign_key }};
    changed.plan.?.self_transitions = &.{link};
    try Probe.expect(&changed, floor);
    changed.plan.?.self_transitions = &.{};
    changed.plan.?.parents = &.{.{
        .table = .{ .table_id = 102, .name = "table:2" },
        .ranges = &.{.{ .table_id = 102, .group_id = 12, .range_id = 12, .start_key = "" }},
        .fences = &.{},
        .transitions = &.{link},
    }};
    try Probe.expect(&changed, floor);
    changed.plan.?.support_pending = true;
    try Probe.expect(&changed, floor);
    changed.action = .seal_support;
    changed.expected_revision = 1;
    try Probe.expect(&changed, null);
    changed.plan.?.support_pending = false;
    try Probe.expect(&changed, floor);
    changed.plan.?.expected_incarnation = null;
    try Probe.expect(&changed, null);
    changed = begin;
    changed.plan.?.constraint_name_admission.?.namespace_id = 3;
    try Probe.expect(&changed, null);
    changed = begin;
    changed.plan.?.constraint_name_admission = null;
    try Probe.expect(&changed, null);
    changed = begin;
    changed.plan.?.expected_incarnation = null;
    try Probe.expect(&changed, null);
    changed = begin;
    changed.plan.?.retirement_scope = .local_owner;
    try Probe.expect(&changed, null);
    changed = begin;
    changed.plan.?.child.sql_persistence = .{ .kind = .unlogged, .owner_node_id = 7, .owner_store_id = 7, .generation_instance = @splat(6), .data_generation = 1 };
    try Probe.expect(&changed, null);
    changed = begin;
    changed.plan.?.command_fence = .{ .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 }, .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) }, .database = 1, .principal = @splat(5), .standalone = false };
    try Probe.expect(&changed, null);
}

test "QuePaxa native relation decoder activation covers finalization and prepared commits" {
    for ([_]u16{ topology_protocol.native_fk_finalization_version, topology_protocol.relational_activation_commit_version, topology_protocol.native_fk_lifetime_version }) |version| {
        try std.testing.expect(isNativeRelationDecoder(version));
        try std.testing.expectEqual(@as(?u16, version), catalogDecoderVersion(version));
        try std.testing.expectEqual(@as(?u16, null), restoreTopologyDecoderVersion(version));
    }
    try std.testing.expect(!isNativeRelationDecoder(topology_protocol.initial_fk_retirement_pq_version));
    try std.testing.expect(!isNativeRelationDecoder(topology_protocol.native_reporter_pq_version));
}

test "QuePaxa restore topology admits audience bindings with an explicit voter decoder" {
    try std.testing.expectEqual(@as(?u16, restore_activation_decoder_version), restoreTopologyDecoderVersion(restore_topology_version));
    try std.testing.expectEqual(@as(?u16, topology_protocol.restore_single_audience_binding_version), restoreTopologyDecoderVersion(topology_protocol.restore_audience_bindings_version));
    try std.testing.expectEqual(@as(?u16, topology_protocol.restore_single_audience_binding_version), restoreTopologyDecoderVersion(topology_protocol.restore_single_audience_binding_version));
    try std.testing.expectEqual(@as(?u16, null), restoreTopologyDecoderVersion(topology_protocol.managed_table_file_cipher_version));
    try std.testing.expectEqual(@as(?u16, null), restoreTopologyDecoderVersion(topology_protocol.native_restore_mldsa87_version));
    try std.testing.expectEqual(@as(?u16, topology_protocol.sql_binding_pq_version), catalogDecoderVersion(topology_protocol.sql_binding_pq_version));
    try std.testing.expectEqual(@as(?u16, null), restoreTopologyDecoderVersion(topology_protocol.sql_binding_pq_version));
    try std.testing.expectEqual(@as(?u16, null), catalogDecoderVersion(topology_protocol.initial_fk_retirement_pq_version));
    for ([_]u16{ topology_protocol.native_initial_child_version, topology_protocol.lost_initial_child_version, topology_protocol.remote_parent_loss_version, topology_protocol.parent_boot_loss_version, topology_protocol.consensus_proof_version }) |version| {
        try std.testing.expect(isProofDecoder(version));
        try std.testing.expectEqual(@as(?u16, version), catalogDecoderVersion(version));
        try std.testing.expectEqual(@as(?u16, null), restoreTopologyDecoderVersion(version));
    }
}

/// Application decoder capability. SQL admission still uses the catalog's
/// independent table topology ceiling.
pub const hidden_placement_decoder_version: u16 = 268;
const activation_request = 0;
const owner_key = @import("quepaxa_owner.zig").catalog_key;
const restore_placement_key = "quepaxa/catalog-restore-placement-v1";
const restore_cancel_placement_key = "quepaxa/catalog-restore-cancel-placement-v1";
const raft_restore_placement_key = "quepaxa/catalog-raft-restore-placement-v1";
const hidden_fk_placement_key = "quepaxa/catalog-hidden-fk-placement-v1";
const split_cutover_decoder_key = "quepaxa/catalog-split-cutover-decoder-v1";
const split_successor_cutover_decoder_key = "quepaxa/catalog-split-cutover-decoder-v2";
const unpublished_fk_cancel_decoder_key = "quepaxa/catalog-unpublished-fk-cancel-v1";
const online_merge_work_decoder_key = "quepaxa/catalog-online-merge-work-decoder-v1";
const statement_decoder_key = "quepaxa/catalog-statement-decoder-v1";
const job_state_decoder_key = "quepaxa/catalog-job-state-decoder-v1";

const split_five_voter_decoder_key = "quepaxa/catalog-split-cutover-five-voters-v1";

fn splitDecoderKey(source_epoch: ?u64, voters: usize) []const u8 {
    if (voters == 5) return split_five_voter_decoder_key;
    return if (source_epoch == null) split_cutover_decoder_key else split_successor_cutover_decoder_key;
}

pub fn isStatementDecoder(version: u16) bool {
    return version == topology_protocol.statement_version or version == topology_protocol.mixed_statement_version;
}

// An enrolled roster can reuse its proof. The conditional proposal still
// checks live decoder support for the exact voters at the chosen cut.
pub fn prepareStatementActivation(group: anytype, request: RequestContext, required: u16) !void {
    try request.ensureActive();
    if (!isStatementDecoder(required)) return error.ApplicationDecoderUnavailable;
    if (try group.mountedSuccessorReadyFor(required)) return;
    try group.ensureMountedSuccessorActivationFor(request, required);
}

test "QuePaxa split planning reuses only a matching mounted activation and enrollment" {
    const Fixture = struct {
        ready: bool = true,
        checks: usize = 0,
        attempts: usize = 0,

        requested: u16 = 0,

        fn mountedSuccessorReadyFor(self: *@This(), required: u16) !bool {
            self.checks += 1;
            return self.ready and required <= topology_protocol.statement_version;
        }

        fn ensureMountedSuccessorActivationFor(self: *@This(), _: RequestContext, required: u16) !void {
            self.requested = required;
            self.attempts += 1;
            return error.ApplicationDecoderUnavailable;
        }
    };
    var group = Fixture{};
    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, prepareStatementActivation(&group, .{ .cancellation = .fromAtomic(&canceled) }, topology_protocol.statement_version));
    try std.testing.expectEqual(0, group.checks);
    try prepareStatementActivation(&group, .{}, topology_protocol.statement_version);
    try std.testing.expectEqual(0, group.attempts);
    group.ready = false;
    try std.testing.expectError(error.ApplicationDecoderUnavailable, prepareStatementActivation(&group, .{}, topology_protocol.statement_version));
    try std.testing.expectEqual(1, group.attempts);
    group.ready = true;
    // Enrollment at the original floor cannot admit a new durable kind.
    try std.testing.expectError(error.ApplicationDecoderUnavailable, prepareStatementActivation(&group, .{}, topology_protocol.mixed_statement_version));
    try std.testing.expectEqual(2, group.attempts);
    try std.testing.expectEqual(topology_protocol.mixed_statement_version, group.requested);
}

test "QuePaxa split planning and a fresh transaction require the same statement decoder" {
    const a = std.testing.allocator;
    const wire = @import("schema_reader_wire.zig");
    const service = @import("service.zig");
    const version = topology_protocol.statement_version;
    for ([_][]const u8{
        \\{"operation":{"admit":{"identity":{"kind":"session_commit","session":{"mixed_statement":true}},"participants":[{"route":{"statement_timeline":{}}}]}}}
        ,
        \\{"operation":{"admit":{"identity":{"kind":"mixed_statement"},"participants":[{"route":{"statement_timeline":{}}}]}}}
        ,
        \\{"operation":{"cancel_admission":{"original":{"identity":{"kind":"mixed_statement"},"participants":[{"route":{"statement_timeline":{}}}]}}}}
        ,
    }) |bytes| {
        const command: storage.TransitionCommand = .{ .apply_sql_prepared_transaction = bytes };
        const mixed = topology_protocol.mixed_statement_version;
        try std.testing.expectEqual(@as(?u16, mixed), try preparedCatalogDecoder(a, command));
        try std.testing.expectEqual(mixed, try service.transitionRequiredCoordinatedDecoderVersion(a, command));
        try std.testing.expectEqual(@as(?u16, mixed), catalogDecoderVersion(mixed));
    }
    // Exercise all three catalog operations that can introduce a marked
    // roster or commit its assigned time before the table's first split.
    for ([_][]const u8{
        \\{"operation":{"admit":{"participants":[{"route":{"statement_timeline":null}},{"route":{"statement_timeline":{"lineage":[1]}}}]}}}
        ,
        \\{"operation":{"cancel_admission":{"original":{"participants":[{"route":{"statement_timeline":{}}}]}}}}
        ,
        \\{"operation":{"advance":{"action":{"prepare_statement":{"mask":3}}}}}
        ,
    }) |bytes| {
        const command: storage.TransitionCommand = .{ .apply_sql_prepared_transaction = bytes };
        try std.testing.expect(wire.requiresStatementTransaction(bytes));
        try std.testing.expectEqual(@as(?u16, version), try preparedCatalogDecoder(a, command));
        try std.testing.expectEqual(version, try service.transitionRequiredCoordinatedDecoderVersion(a, command));
    }
    for ([_][]const u8{
        \\{"operation":{"admit":{"participants":[{"route":{"statement_timeline":null}}]}}}
        ,
        \\{"operation":{"replication_admit":{"participants":[{"route":{"statement_timeline":{}}}]}}}
        ,
        \\{"operation":{"advance":{"action":{"prepare":{}}}},"value":"prepare_statement"}
        ,
    }) |bytes| try std.testing.expect(!wire.requiresStatementTransaction(bytes));
}

test "QuePaxa split planning rejects fresh unmarked documents without blocking recovery or relational owners" {
    const Table = @import("table_manager.zig").TableRecord;
    const Catalog = struct {
        alloc: std.mem.Allocator = std.testing.allocator,
        metadata_group_id: u64 = 21,
        table: Table = .{ .table_id = 7, .name = "docs" },

        pub fn projectedStore(self: *@This()) ?*@This() {
            return self;
        }

        pub fn getTable(self: *@This(), _: std.mem.Allocator, group: u64, id: u64) !?Table {
            try std.testing.expectEqual(self.metadata_group_id, group);
            try std.testing.expectEqual(self.table.table_id, id);
            return self.table;
        }

        pub fn statementSplitBasis(_: *@This(), _: u64, _: u64, _: anytype) !?@import("storage/raft_apply_contract.zig").SplitBasis {
            return .{ .mounted = true, .activation = @splat(1), .generation = 2, .active = false, .ranges = 1 };
        }
    };
    const plan = @import("service.zig").MetadataHttpService.statementSplitCommand;
    var owner = Catalog{};
    const row: @import("transition_state.zig").SplitTransitionRecord = .{
        .transition_id = 3,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 102,
        .split_key = "m",
        .table_contract = .{ .table_id = owner.table.table_id, .table_name = owner.table.name },
    };
    for ([_]bool{ false, true }) |marked| {
        owner.table.requires_statement_timeline = marked;
        try std.testing.expectError(error.InvalidTableTransitionFence, plan(&owner, row, null, .prepare, .{}));
        try std.testing.expect(try plan(&owner, row, .prepare, .bootstrap_peer, .{}) == null);
    }
    owner.table.statement_timeline = .{ .lineage = @splat(1), .activation_epoch = 3 };
    const command = try plan(&owner, row, null, .prepare, .{}) orelse return error.ExpectedStatementSplit;
    try std.testing.expect(command == .advance_statement_split and command.advance_statement_split.mounted_reservation);

    // The same compact contract carries no information about storage mode.
    owner.table.statement_timeline = null;
    owner.table.requires_statement_timeline = false;
    owner.table.schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    try std.testing.expect(try plan(&owner, row, null, .prepare, .{}) == null);
}

fn reservedJobAuthorityKey(key: []const u8) bool {
    return std.mem.eql(u8, key, ranked.key) or std.mem.eql(u8, key, owner_key) or std.mem.eql(u8, key, restore_placement_key) or
        std.mem.eql(u8, key, restore_cancel_placement_key) or std.mem.eql(u8, key, raft_restore_placement_key) or
        std.mem.eql(u8, key, split_cutover_decoder_key) or
        std.mem.eql(u8, key, split_successor_cutover_decoder_key) or
        std.mem.eql(u8, key, statement_decoder_key) or
        std.mem.eql(u8, key, split_five_voter_decoder_key) or
        std.mem.eql(u8, key, online_merge_work_decoder_key) or std.mem.eql(u8, key, job_state_decoder_key) or
        std.mem.eql(u8, key, unpublished_fk_cancel_decoder_key) or std.mem.eql(u8, key, hidden_fk_placement_key);
}

/// A competing publication can advance between the quorum barrier and
/// projection capture. Retry only this observation, including for reads
/// inside mutating requests such as restore cancellation. Never replay
/// the enclosing handler, proposal or compare-and-set.
pub fn observeOwnership(group: anytype, coordinator: ?*WorkCoordinator) @TypeOf(group.readOwnership()) {
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        return group.readOwnership() catch |err| {
            if (coordinator) |worker| worker.suspected = null;
            if (attempt < 2 and (err == error.PrefixChanged or err == error.CatalogPublicationProofPending)) continue;
            return err;
        };
    }
}

/// Selects a worker from the existing catalog membership. An unreachable
/// owner can be replaced after a grace period, even if the old process is
/// still running. Only the committed generation can publish.
pub const WorkCoordinator = struct {
    pub const takeover_delay_ns = 3 * std.time.ns_per_s;
    suspected: ?struct { generation: u64, since_ns: u64 } = null,

    pub fn step(self: *WorkCoordinator, group: anytype, now_ns: u64) !?jobs.WorkToken {
        const observed = try observeOwnership(group, self);
        const cfg = group.peer.log.config;
        const generation = if (observed.current()) |owner| generation: {
            if (owner.node == cfg.node) {
                self.suspected = null;
                return group.workToken(owner);
            }
            if (try reachable(group, owner.node)) {
                self.suspected = null;
                return null;
            }
            if (self.suspected == null or self.suspected.?.generation != owner.generation) {
                self.suspected = .{ .generation = owner.generation, .since_ns = now_ns };
                return null;
            }
            if (now_ns -| self.suspected.?.since_ns < takeover_delay_ns) return null;
            break :generation owner.generation;
        } else 0;

        // Prefer the lowest reachable voter. Different network views can
        // still produce competing candidates, so claimWork checks the exact
        // quorum prefix and conditionally installs one assignment.
        for (cfg.members) |node| {
            if (node < cfg.node and try reachable(group, node)) return null;
        }
        const token = try group.claimWork(generation);
        self.suspected = null;
        return token;
    }

    fn reachable(group: anytype, node: u64) !bool {
        _ = group.peer.probeVoter(node) catch |err| switch (err) {
            error.Canceled, error.OutOfMemory => return err,
            else => return false,
        };
        return true;
    }
};

pub const ReadCut = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,
    index: u64,
    prefix: [32]u8,
};

pub const CommittedReceipt = struct {
    group: u64,
    incarnation: incarnation.MetadataClusterIncarnation,
    index: u64,
    request_id: ?u128,
    value: u256,
    prefix: [32]u8,
};

/// Called with the peer's mutex held, as is applyVerifiedBatch below.
pub fn verifiedAppliedIndex(log: anytype, store: *storage.ApplyStore, group: u64) !u64 {
    if (group != log.config.group) return error.WrongApplicationCheckpoint;
    const checkpoint = (try store.latestCheckpoint(group)) orelse return error.MissingMetadataCheckpoint;
    const prefix = checkpoint.quepaxa_prefix orelse return error.WrongApplicationHistory;
    if (!std.mem.eql(u8, &prefix, &(try log.prefixHash(checkpoint.commit_index)))) return error.WrongApplicationHistory;
    return checkpoint.commit_index;
}

pub fn applyVerifiedBatch(log: anytype, store: *storage.ApplyStore, batch: application.ApplyBatch) !void {
    const prior = try log.prefixHash(batch.commit_index - 1);
    const next = try log.prefixHash(batch.commit_index);
    try store.applyQuePaxaEntry(batch.group_id, batch.commit_index, batch.entries_bytes, prior, next);
}

/// Local diagnostics for journaled HTTP proposals. These are independent
/// counters, never a consistent cut or a source of retry authority.
pub const JournalCounters = struct {
    pub const Snapshot = struct {
        superseded: u64,
        admission_error: u64,
        prefix_changed: u64,
        proposal_error: u64,
        committed: u64,
    };
    pub const Event = std.meta.FieldEnum(Snapshot);
    const Counter = std.atomic.Value(u64);
    counts: [@typeInfo(Snapshot).@"struct".field_names.len]Counter = @splat(.init(0)),

    pub fn record(self: *JournalCounters, event: Event) void {
        _ = self.counts[@backingInt(event)].fetchAdd(1, .monotonic);
    }

    pub fn snapshot(self: *const JournalCounters) Snapshot {
        var out: Snapshot = undefined;
        inline for (@typeInfo(Snapshot).@"struct".field_names, 0..) |field, i|
            @field(out, field) = self.counts[i].load(.monotonic);
        return out;
    }
};

pub fn Group(comptime Peer: type) type {
    const Log = @typeInfo(@FieldType(Peer, "log")).pointer.child;
    return struct {
        const Self = @This();
        peer: *Peer,
        store: *storage.ApplyStore,
        split_rounds: @import("service.zig").MetadataHttpService.SplitRounds = .{},
        max_entries: usize = 128,
        max_rounds: usize = 128,
        replica_transport: ?@import("managed_cohort_coordinator.zig").ReplicaTransport = null,
        routing_watch: ?*@import("catalog_watch.zig").RoutingWatch = null,
        table_mutation_lanes: [32]std.Io.Mutex = @splat(.init),
        allow_online_merge_admissions: bool = false,
        managed_iceberg_sources: bool = false,
        source_reseed_authorizer: ?@import("antfly_local_sources").api_stored_destination_authorization.Authorizer = null,
        allow_five_voter_shards: bool = false,
        initial_placement_backend: ?placement.Backend = null,
        allow_reallocation: bool = false,
        query_population_jobs: ?@import("query_population_job.zig").Port = null,
        ranked_sql: ?*ranked.Gate = null,
        tenant_profile: ?@import("antfly_local_sources").common_config.TenantProfile = null,
        catalog_mutation_mutex: std.Io.RwLock = .init,
        system_catalog_proposals: JournalCounters = .{},
        sequence_counter_proposals: JournalCounters = .{},
        other_journaled_proposals: JournalCounters = .{},
        store_report_lanes: [64]std.Io.Mutex = @splat(.init),
        report_fragment_mutex: std.atomic.Mutex = .unlocked,
        embedding_activity_cache: @import("service.zig").EmbeddingActivityCache = .{},

        /// Enrollment claims an empty projection. Recovery verifies the
        /// checkpoint already on disk against the local committed history.
        pub fn open(peer: *Peer, store: *storage.ApplyStore, mode: enum { enroll, recover }) !Self {
            try peer.mutex.lock(peer.io);
            defer peer.mutex.unlock(peer.io);
            const cfg = peer.log.config;
            if (cfg.application != application_id) return error.WrongCatalogApplication;
            const identity = cfg.incarnation orelse return error.MissingMetadataIncarnation;
            if (!incarnation.isValid(identity)) return error.InvalidConfiguration;
            if (mode == .enroll) try store.enrollQuePaxaGroup(cfg.group);
            var self: Self = .{ .peer = peer, .store = store };
            if (try self.appliedIndex(cfg.group) > 0) try store.requireMetadataIncarnation(cfg.group, identity);
            return self;
        }

        pub fn activate(self: *Self) !void {
            const cfg = self.peer.log.config;
            const command = try storage.encodeTransitionCommand(self.peer.alloc, .{ .initialize_metadata_incarnation = cfg.incarnation.? });
            defer self.peer.alloc.free(command);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            // A fresh quorum first learns any prior activation, including
            // a choice whose original proposer failed before reporting it.
            const cut = try self.peer.readBarrier(self, entropy.interface(), self.max_entries, self.max_rounds);
            if (cut == 0) {
                const index = try self.peer.submitAfter(0, activation_request, command, entropy.interface(), self.max_rounds);
                if (index != 1) return error.WrongApplicationHistory;
                try self.peer.applyThrough(index, self, self.max_entries);
            }
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            // Reopening a timeline requires its decoder even if this peer
            // can replay the underlying rows.
            const floor = try self.store.statementProtocol(cfg.group, .{});
            if (floor.format == .native and self.peer.config.decoder_version < topology_protocol.statement_version)
                return error.ApplicationDecoderUnavailable;
        }

        pub fn readBarrier(self: *Self) !u64 {
            return self.readBarrierWithCapabilities(0);
        }

        pub fn readBarrierWithCapabilities(self: *Self, required: u64) !u64 {
            const cfg = self.peer.log.config;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const index = try self.peer.readBarrierWithCapabilities(self, entropy.interface(), self.max_entries, self.max_rounds, required);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            return index;
        }

        /// Configured before mounting the peer listener and immutable until shutdown.
        pub fn enableRankedProtocol(self: *Self, gate: *ranked.Gate) void {
            self.ranked_sql = gate;
            self.peer.config.read_capabilities |= ranked.capability;
        }

        fn rankedState(self: *Self) !ranked.State {
            const bytes = try self.store.getJobState(self.peer.alloc, self.peer.log.config.group, ranked.key);
            defer if (bytes) |b| self.peer.alloc.free(b);
            return ranked.decode(bytes, self.decoderCapability(1), self.ranked_sql.?.generation);
        }

        pub fn rankedControl(self: *Self, action: ranked.Action, expected_epoch: ?u64) !ranked.State {
            const gate = self.ranked_sql orelse return error.ReadCapabilityUnavailable;
            const io = self.peer.io;
            // Status observes the same linearizable cut without stopping readers.
            if (action != .status) try gate.readers.lock(io);
            defer if (action != .status) gate.readers.unlock(io);
            const cfg = self.peer.log.config;
            const cut = try self.readBarrierWithCapabilities(if (action == .activate) ranked.capability else 0);
            const previous = try self.store.getJobState(self.peer.alloc, cfg.group, ranked.key);
            defer if (previous) |bytes| self.peer.alloc.free(bytes);
            const binding = self.decoderCapability(1);
            const current = try ranked.decode(previous, binding, gate.generation);
            if (action == .status) return current;
            if (expected_epoch == null or expected_epoch.? != current.epoch) return error.PrefixChanged;
            if (action == .drain) {
                if (current.active) return error.PrefixChanged;
                return current;
            }
            // Advance even on an already disabled group to fence any delayed
            // activation carrying the previous epoch. The physical cut also
            // excludes a concurrent mutation between observation and proposal.
            const next: ranked.State = .{ .epoch = try std.math.add(u64, current.epoch, 1), .active = action == .activate };
            const value = ranked.encode(binding, gate.generation, next);
            const digest = if (previous) |bytes| jobs.digest(bytes) else undefined;
            const entropy: std.Random.IoSource = .{ .io = io };
            const receipt = try self.proposeAt(cut, entropy.interface().int(u128) | 1, .{ .compare_and_set_job_state = .{
                .key = ranked.key,
                .expected_hash = if (previous != null) &digest else "",
                .value = &value,
            } });
            _ = try self.waitForApplied(receipt);
            if (!std.meta.eql(next, try self.rankedState())) return error.PrefixChanged;
            return next;
        }

        pub fn activatedRankedBarrier(self: *Self, verified: u64) !u64 {
            const cfg = self.peer.log.config;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const index = try self.peer.readActivated(self, entropy.interface(), self.max_entries, self.max_rounds, ranked.capability);
            if (index == 0) return error.ReadCapabilityUnavailable;
            if (index != verified) {
                try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
                if (!(try self.rankedState()).active) return error.ReadCapabilityUnavailable;
            }
            return index;
        }

        pub fn readCut(self: *Self) !ReadCut {
            // Applying a relation publication on a follower can require
            // several local proof slices. Only repeat the empty observation,
            // never a caller's capture or the enclosing mutation.
            for (0..2) |_| {
                return self.captureReadCut(null) catch |err| switch (err) {
                    error.CatalogPublicationProofPending => continue,
                    else => return err,
                };
            }
            return self.captureReadCut(null);
        }

        /// Establish an applied quorum barrier, then attest a common prefix
        /// even if another proposer advanced the catalog between voter probes.
        pub fn recoveryCut(self: *Self, requested: ?u64) !ReadCut {
            const applied = try self.readBarrier();
            const index = requested orelse applied;
            if (index == 0 or index > applied) return error.CatalogCutUnavailable;
            return self.cutAt(index);
        }

        pub fn readWorkCut(self: *Self, token: jobs.WorkToken) !ReadCut {
            const observed = try observeOwnership(self, null);
            if (!std.meta.eql(token, try self.requireWork(observed))) return error.NotLeader;
            return observed.cut();
        }

        fn cutAt(self: *Self, index: u64) !ReadCut {
            const cfg = self.peer.log.config;
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            return .{
                .group = cfg.group,
                .incarnation = cfg.incarnation.?,
                .index = index,
                .prefix = try self.peer.log.prefixHash(index),
            };
        }

        pub fn captureReadCut(self: *Self, capture: anytype) !ReadCut {
            const cfg = self.peer.log.config;
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const applied = try self.peer.readAppliedPrefix(self, entropy.interface(), self.max_entries, self.max_rounds, capture);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            return .{
                .group = cfg.group,
                .incarnation = cfg.incarnation.?,
                .index = applied.index,
                .prefix = applied.hash,
            };
        }

        /// Match the session CAS in the same applied cut that authorizes its
        /// successor slot. A competing writer invalidates that cut before
        /// this command can be chosen.
        pub fn captureSessionCompare(self: *Self, a: std.mem.Allocator, record: @import("transaction_session_record.zig").Record, matched: *bool) !ReadCut {
            const sessions = @import("transaction_session_record.zig");
            const Capture = struct {
                store: *storage.ApplyStore,
                alloc: std.mem.Allocator,
                group: u64,
                command: sessions.Record,
                result: *bool,

                pub fn open(capture: *@This(), _: u64) !void {
                    var txn = try capture.store.openSessionRead(capture.alloc, capture.group);
                    defer txn.abort();
                    capture.result.* = try sessions.matches(&txn, capture.alloc, capture.group, capture.command);
                }
            };
            var capture: Capture = .{ .store = self.store, .alloc = a, .group = self.peer.log.config.group, .command = record, .result = matched };
            return self.captureReadCut(&capture);
        }

        /// Retire one previous read layout after every current host reports
        /// the target schema. The publication is conditional on the same cut
        /// that observed placement, progress and the table transition fence.
        pub fn finalizeOneSchemaMigration(self: *Self, owner: jobs.WorkToken) !void {
            return self.finalizeOneSchemaMigrationWithContext(owner, .{});
        }

        pub fn finalizeOneSchemaMigrationWithContext(self: *Self, owner: jobs.WorkToken, request: RequestContext) !void {
            try request.ensureActive();
            if (request.metadata_work) |scheduled| if (!std.meta.eql(scheduled, owner)) return error.NotLeader;
            const Capture = struct {
                store: *storage.ApplyStore,
                a: std.mem.Allocator,
                group: u64,
                pending: ?storage.TransitionCommand = null,

                pub fn open(capture: *@This(), _: u64) !void {
                    capture.pending = try @import("catalog_reconciliation.zig").schemaMigrationCommand(
                        capture.a,
                        capture.store,
                        capture.group,
                        .certified_prefix,
                    );
                }
            };
            var arena = std.heap.ArenaAllocator.init(self.peer.alloc);
            defer arena.deinit();
            var capture: Capture = .{ .a = arena.allocator(), .store = self.store, .group = self.peer.log.config.group };
            const cut = try self.captureReadCut(&capture);
            const command = capture.pending orelse return;
            try request.ensureActive();
            try self.requireWorkAfter(owner, cut);
            try self.applyObservedAfterInContext(cut, command, request);
        }

        /// Observe the assignment and the work in the same applied read.
        /// A handoff, including a handback to this voter, changes the prefix.
        /// Every effect below is conditional on that exact prefix.
        fn captureAssignedCut(self: *Self, request: RequestContext, capture: anytype) !ReadCut {
            try request.ensureActive();
            const scheduled = request.metadata_work orelse return error.NotLeader;
            const cut = try self.captureWorkCut(scheduled, capture);
            try request.ensureActive();
            return cut;
        }

        /// Check ownership before opening the projection, under the same
        /// applied-prefix lock. An unrelated catalog write between two
        /// independent reads would otherwise invalidate a healthy worker.
        pub fn captureWorkCut(self: *Self, scheduled: jobs.WorkToken, capture: anytype) !ReadCut {
            const Capture = struct {
                ownership: Ownership,
                expected: jobs.WorkToken,
                work: @TypeOf(capture),

                pub fn open(observation: *@This(), index: u64) !void {
                    try observation.ownership.open(index);
                    const actual = try observation.ownership.group.requireWork(observation.ownership);
                    if (!std.meta.eql(observation.expected, actual)) return error.NotLeader;
                    try observation.work.open(index);
                }
            };
            var combined = Capture{ .ownership = .{ .group = self }, .expected = scheduled, .work = capture };
            return self.captureReadCut(&combined);
        }

        pub fn reconcileInitialPlacements(self: *Self, previous: ?u64, backend: ?placement.Backend, request: RequestContext) !?u64 {
            return (try self.reconcileInitialPlacementStep(previous, backend, request)).cursor();
        }

        pub fn reconcileInitialPlacementStep(self: *Self, previous: ?u64, backend: ?placement.Backend, request: RequestContext) !@import("quepaxa_initial_placement.zig").Progress {
            const Driver = struct {
                group: *Self,
                peer: *Peer,
                store: *storage.ApplyStore,
                allow_five_voter_shards: bool,
                context: RequestContext,

                pub fn captureReadCut(driver: *@This(), capture: anytype) !ReadCut {
                    return driver.group.captureAssignedCut(driver.context, capture);
                }

                pub fn enrollRaftRestorePlacementAt(driver: *@This(), cut: ReadCut) !bool {
                    try driver.context.ensureActive();
                    return driver.group.enrollRaftRestorePlacementAt(cut);
                }

                fn publish(driver: *@This(), cut: ReadCut, command: storage.TransitionCommand) !void {
                    return driver.group.applyObservedAfterInContext(cut, command, driver.context);
                }
            };
            var driver = Driver{
                .group = self,
                .peer = self.peer,
                .store = self.store,
                .allow_five_voter_shards = self.allow_five_voter_shards,
                .context = request,
            };
            return @import("quepaxa_initial_placement.zig").run(&driver, previous, backend, self.tenant_profile, Driver.publish);
        }

        // Check only newly admitted roots. A repair may retain a healthy
        // voter outside the destination pool to preserve a running majority.
        // This is local admission at a pinned cut, never a replica apply rule.
        fn requireSuccessorPlacement(self: *Self, plan: successor.Plan) !void {
            const profile = self.tenant_profile orelse return;
            for (profile.placement.overrides) |rule| {
                if (rule.node_ids.len != 0) break;
            } else return;
            const a = self.peer.alloc;
            const range = (try self.store.getRange(a, plan.metadata_group, plan.group)) orelse return error.InvalidSuccessorPlan;
            defer @import("table_manager.zig").freeRange(a, range);
            if (range.table_id != plan.table_id) return error.InvalidSuccessorPlan;
            var tenant_plan = try @TypeOf(profile).PlacementIndex.init(a, profile);
            defer tenant_plan.deinit(a);
            const pool = tenant_plan.pool(range.table_id, range.start_key, range.end_key orelse "");
            for (plan.successor) |member| {
                if (tenant_plan.plan.allows(pool, member.node_id)) continue;
                for (plan.predecessor) |prior| {
                    if (std.meta.eql(member, prior)) break;
                } else return error.InvalidSuccessorPlan;
            }
        }

        /// Reserve one plan per predecessor epoch. The receipt of a catalog
        /// proposal alone is insufficient because a plan can apply as a no-op.
        pub fn reserveSuccessor(self: *Self, plan: successor.Plan) ![32]u8 {
            const digest = try plan.digest();
            for (0..4) |_| {
                const cut = try self.readCut();
                if (plan.metadata_group != cut.group or !std.meta.eql(plan.metadata_incarnation, cut.incarnation))
                    return error.WrongCatalogCut;
                if (try self.reservedSuccessorDigest(plan.group, plan.predecessor_epoch)) |existing| {
                    if (!std.meta.eql(digest, existing)) return error.ConflictingSuccessorPlan;
                    return digest;
                }
                self.commitSuccessorAt(cut, plan, digest) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                return digest;
            }
            return error.PrefixChanged;
        }

        /// The planner's caller supplies its ownership-checked catalog cut.
        /// A changed drain, registration, or worker invalidates that cut.
        pub fn reserveRepairAt(self: *Self, cut: ReadCut, plan: successor.Plan) !void {
            self.commitSuccessorAt(cut, plan, try plan.digest()) catch |err| switch (err) {
                // The projection can reject a stale candidate, or retain
                // a concurrent explicit reservation. Restart the repair
                // scan from a new work cut and pick up the durable plan.
                error.SuccessorPlanNotApplied, error.ConflictingSuccessorPlan => return error.PrefixChanged,
                else => return err,
            };
        }

        pub fn requestReallocation(self: *Self, requested_at_ms: u64) !void {
            if (!self.allow_reallocation) return error.UnsupportedOperation;
            const contract = @import("reallocation_request.zig");
            const request_id = try contract.generateRequestId(self.peer.io);
            const topology = self.topologyActivation(contract.barrier_protocol_version);
            for (0..8) |_| {
                const cut = try self.readCut();
                const receipt = self.proposeAfter(cut, request_id, .{ .upsert_reallocation_request = .{
                    .request_id = request_id,
                    .requested_at_ms = requested_at_ms,
                    .barrier_protocol_version = contract.barrier_protocol_version,
                    .metadata_incarnation = topology.incarnation,
                    .protected_metadata_member_count = topology.member_count,
                    .protected_metadata_membership_fingerprint = topology.membership_fingerprint,
                } }) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                _ = try self.waitForApplied(receipt);
                return;
            }
            return error.PrefixChanged;
        }

        pub fn activeReallocation(self: *Self, cut: ReadCut) !?@import("reallocation_request.zig").ReallocationRequestRecord {
            const request = (try self.store.getReallocationRequest(cut.group)) orelse return null;
            const contract = @import("reallocation_request.zig");
            const topology = self.topologyActivation(contract.barrier_protocol_version);
            if (request.barrier_protocol_version != contract.barrier_protocol_version or
                !std.meta.eql(request.metadata_incarnation, @as(?incarnation.MetadataClusterIncarnation, cut.incarnation)) or
                request.protected_metadata_member_count != topology.member_count or
                !std.meta.eql(request.protected_metadata_membership_fingerprint, topology.membership_fingerprint))
                return error.ReallocationProtocolUpgradeRequired;
            return request;
        }

        pub fn completeReallocationAt(self: *Self, work: jobs.WorkToken, cut: ReadCut, request_id: u128) !void {
            try self.applyObservedWork(work, cut, .{ .remove_reallocation_request = .{ .expected_request_id = request_id } });
        }

        fn commitSuccessorAt(self: *Self, cut: ReadCut, plan: successor.Plan, digest: [32]u8) !void {
            if (plan.metadata_group != cut.group or !std.meta.eql(plan.metadata_incarnation, cut.incarnation))
                return error.WrongCatalogCut;
            const a = self.peer.alloc;
            const bytes = try std.json.Stringify.valueAlloc(a, plan, .{});
            defer a.free(bytes);
            try self.applyObservedAfter(cut, .{ .reserve_quepaxa_successor = bytes });
            const installed = (try self.reservedSuccessorDigest(plan.group, plan.predecessor_epoch)) orelse
                return error.SuccessorPlanNotApplied;
            if (!std.meta.eql(digest, installed)) return error.ConflictingSuccessorPlan;
        }

        pub fn readSuccessorPlan(self: *Self, a: std.mem.Allocator, group: u64, epoch: u64) !?std.json.Parsed(@import("quepaxa_successor_plan.zig").Plan) {
            const cut = try self.readCut();
            return self.store.getQuePaxaSuccessorPlan(a, cut.group, group, epoch);
        }

        pub fn recordSuccessorReadiness(self: *Self, evidence: successor.Readiness) !successor.ReadyCut {
            return self.recordSuccessorReadinessWithWork(evidence, null);
        }

        pub fn recordSuccessorReadinessWithWork(self: *Self, evidence: successor.Readiness, work: ?jobs.WorkToken) !successor.ReadyCut {
            const a = self.peer.alloc;
            const ready = evidence.ready;
            for (0..4) |_| {
                const cut = if (work) |token| try self.readWorkCut(token) else try self.readCut();
                const plan = (try self.store.getQuePaxaSuccessorPlan(a, cut.group, ready.group, ready.predecessor_epoch)) orelse
                    return error.SuccessorPlanNotApplied;
                defer plan.deinit();
                if (plan.value.metadata_group != cut.group or !std.mem.eql(u8, &plan.value.metadata_incarnation, &cut.incarnation))
                    return error.WrongCatalogCut;
                try evidence.verify(plan.value);
                if (try self.store.quepaxaSuccessorReadyCut(cut.group, ready.group, ready.predecessor_epoch)) |current| {
                    if (!std.meta.eql(ready, current)) return error.ConflictingSuccessorReadiness;
                    return current;
                }
                const bytes = try std.json.Stringify.valueAlloc(a, evidence, .{});
                defer a.free(bytes);
                const index = self.commitObservedAfter(cut, .{ .record_quepaxa_successor_readiness = bytes }) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                try self.applyCommitted(index);
                const installed = (try self.store.quepaxaSuccessorReadyCut(cut.group, ready.group, ready.predecessor_epoch)) orelse
                    return error.SuccessorReadinessNotApplied;
                if (!std.meta.eql(ready, installed)) return error.ConflictingSuccessorReadiness;
                return installed;
            }
            return error.PrefixChanged;
        }

        pub fn readSuccessorReadyCut(self: *Self, group: u64, epoch: u64) !?successor.ReadyCut {
            const cut = try self.readCut();
            return self.store.quepaxaSuccessorReadyCut(cut.group, group, epoch);
        }

        pub fn activateSuccessor(self: *Self, ready: successor.ReadyCut) !successor.ReadyCut {
            return self.activateSuccessorWithWork(ready, null);
        }

        pub fn activateSuccessorWithWork(self: *Self, ready: successor.ReadyCut, work: ?jobs.WorkToken) !successor.ReadyCut {
            const a = self.peer.alloc;
            for (0..4) |_| {
                const cut = if (work) |token| try self.readWorkCut(token) else try self.readCut();
                if (try self.store.quepaxaSuccessorActiveCut(cut.group, ready.group, ready.predecessor_epoch)) |current| {
                    if (!std.meta.eql(ready, current)) return error.ConflictingSuccessorReadiness;
                    return current;
                }
                const recorded = (try self.store.quepaxaSuccessorReadyCut(cut.group, ready.group, ready.predecessor_epoch)) orelse
                    return error.SuccessorReadinessNotApplied;
                if (!std.meta.eql(ready, recorded)) return error.ConflictingSuccessorReadiness;
                const bytes = try std.json.Stringify.valueAlloc(a, ready, .{});
                defer a.free(bytes);
                const index = self.commitObservedAfter(cut, .{ .activate_quepaxa_successor = bytes }) catch |err| switch (err) {
                    error.PrefixChanged => continue,
                    else => return err,
                };
                try self.applyCommitted(index);
                const installed = (try self.store.quepaxaSuccessorActiveCut(cut.group, ready.group, ready.predecessor_epoch)) orelse
                    return error.SuccessorPlacementChanged;
                if (!std.meta.eql(ready, installed)) return error.ConflictingSuccessorReadiness;
                return installed;
            }
            return error.PrefixChanged;
        }

        fn reservedSuccessorDigest(self: *Self, group: u64, epoch: u64) !?[32]u8 {
            const metadata_group = self.peer.log.config.group;
            var stored = (try self.store.getQuePaxaSuccessorPlan(self.peer.alloc, metadata_group, group, epoch)) orelse return null;
            defer stored.deinit();
            return try stored.value.digest();
        }

        pub fn topologyActivation(self: *const Self, version: u16) topology_protocol.Activation {
            const cfg = self.peer.log.config;
            var members = cfg.members;
            stable_sort.sort(u64, &members, {}, comptime std.sort.asc(u64));
            return .{
                .version = version,
                .incarnation = cfg.incarnation.?,
                .member_count = members.len,
                .membership_fingerprint = @import("reallocation_request.zig").membershipFingerprint(&members),
            };
        }

        /// Registration negotiates native owner evidence independently of
        /// ordinary DDL. A mixed voter set may support signed FK generations
        /// before it can recover a newly provisioned native child.
        pub fn storeRegistrationVersion(self: *const Self, active: topology_protocol.Activation) u16 {
            const minimum = ProofPolicy.sql_binding.version();
            if (!active.satisfies(self.topologyActivation(minimum))) return 0;
            for ([_]u16{
                topology_protocol.native_fk_lifetime_version,
                topology_protocol.split_vector_bootstrap_version,
                ProofPolicy.native_initial_child.version(),
                ProofPolicy.fk_generation.version(),
            }) |version| if (active.version >= version) return version;
            return minimum;
        }

        /// Bootstrap the consumer index and propagate namespace changes one
        /// durable page at a time. The committed cursor is the retry receipt.
        pub fn reconcileResolverNamespaces(self: *Self, owner: jobs.WorkToken) !bool {
            return self.reconcileResolverNamespacesWithContext(owner, .{});
        }

        pub fn reconcileResolverNamespacesWithContext(self: *Self, owner: jobs.WorkToken, request: RequestContext) !bool {
            try request.ensureActive();
            if (request.metadata_work) |scheduled| if (!std.meta.eql(scheduled, owner)) return error.NotLeader;
            const cut = try self.readWorkCut(owner);
            var arena = std.heap.ArenaAllocator.init(self.peer.alloc);
            defer arena.deinit();
            const command = (try @import("catalog_reconciliation.zig").resolverNamespaceCommand(self.store, arena.allocator(), cut.group)) orelse return false;
            try self.applyObservedWorkInContext(owner, cut, command, request);
            return true;
        }

        /// Advance one durable cursor. The scheduler retains the original
        /// token across the burst, even when another voter takes over.
        pub fn reconcileRelations(self: *Self, prefer_gc: *bool, now_ns: u64, request: RequestContext) !@import("relation_reconciliation_worker.zig").Progress {
            const worker = @import("relation_reconciliation_worker.zig");
            const Capture = struct {
                store: *storage.ApplyStore,
                group: u64,
                activation: ?topology_protocol.Activation = null,
                work: @import("antfly_local_sources").system_catalog_relation_reconciliation.Work = undefined,

                pub fn open(capture: *@This(), _: u64) !void {
                    capture.activation = try capture.store.topologyActivation(capture.group);
                    capture.work = try capture.store.relationReconciliationWork(capture.group);
                }
            };
            const group = self.peer.log.config.group;
            var capture: Capture = .{ .store = self.store, .group = group };
            const cut = try self.captureAssignedCut(request, &capture);
            const current = capture.activation;
            if (current) |activation| if (catalogDecoderVersion(activation.version) == null)
                return error.TableTopologyProtocolUpgradeRequired;
            const required = self.topologyActivation(@max(topology_protocol.constraint_occupancy_version, if (current) |value| value.version else 0));
            const a = self.peer.alloc;
            if (current == null or !current.?.satisfies(required)) {
                const bytes = try std.json.Stringify.valueAlloc(a, required, .{});
                defer a.free(bytes);
                try self.applyObservedAfterInContext(cut, .{ .activate_topology_protocol = bytes }, request);
                return .advanced;
            }
            const command = switch (try worker.plan(self.store, capture.work, group, required, prefer_gc.*, now_ns)) {
                .idle => return .idle,
                .scanning => return .scanning,
                .command => |command| command,
            };
            const bytes = try command.encodeAlloc(a);
            defer a.free(bytes);
            try self.applyObservedAfterInContext(cut, .{ .apply_relation_reconciliation = bytes }, request);
            prefer_gc.* = command != .garbage;
            return .advanced;
        }

        /// Commit the exact command after the catalog service's admission
        /// checks. The receipt also covers commands that apply as no-ops.
        pub fn propose(self: *Self, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            return self.proposeUserAt(null, request_id, command, false, null);
        }

        /// Bind admission to the observed catalog cut. If another command
        /// advances the log, callers must observe and authorize work again.
        pub fn proposeAfter(self: *Self, cut: ReadCut, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            return self.proposeAfterObserved(null, cut, request_id, command, null);
        }

        pub fn proposeAfterObserved(self: *Self, owner: ?jobs.WorkToken, cut: ReadCut, request_id: u128, command: storage.TransitionCommand, submitted: ?*bool) !CommittedReceipt {
            try self.admitAfter(owner, cut, command);
            return self.proposeObserved(cut.index, request_id, command, submitted, .{});
        }

        /// The HTTP session minted the ID for this attempt. No other
        /// proposer can have submitted it while we help an earlier writer.
        pub fn proposeFreshAfterObserved(self: *Self, owner: ?jobs.WorkToken, cut: ReadCut, request_id: u128, command: storage.TransitionCommand, submitted: *bool, deadline_awake_ns: ?u64) !CommittedReceipt {
            try self.admitAfter(owner, cut, command);
            if (request_id == activation_request) return error.ReservedCatalogActivation;
            const encoded = try self.encodeProposalAt(cut.index, command);
            defer self.peer.alloc.free(encoded);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const index = try self.peer.submitFreshAfter(cut.index, .{ .identified = request_id }, encoded, entropy.interface(), self.max_rounds, submitted, deadline_awake_ns);
            return self.captureReceipt(index, request_id, Log.digest(request_id, encoded));
        }

        fn admitAfter(self: *Self, owner: ?jobs.WorkToken, cut: ReadCut, command: storage.TransitionCommand) !void {
            if (owner) |token| {
                try self.requireWorkAfter(token, cut);
            } else try self.requireReadCut(cut, .historical);
            if (command == .apply_transaction_sessions and owner == null) {
                // Remote compares must match the exact observed projection.
                // Plain proposals and maintenance work cannot use this path.
                const sessions = @import("transaction_session_record.zig");
                const change = try sessions.decode(self.peer.alloc, command.apply_transaction_sessions);
                defer self.peer.alloc.free(change.changes);
                var txn = try self.store.openSessionRead(self.peer.alloc, cut.group);
                const matches = check: {
                    defer txn.abort();
                    break :check try sessions.matches(&txn, self.peer.alloc, cut.group, change);
                };
                if (!matches) return error.PrefixChanged;
                return;
            }
            try self.admitUserProposal(cut.index, command, owner != null);
            if (command == .apply_transaction_sessions) return error.NotLeader;
        }

        /// A state-machine compare is allowed to follow unrelated decisions.
        /// Verify the original certified prefix and incarnation. A worker's
        /// ownership proof still authorizes only its immediate successor.
        pub fn proposeComparedAtApply(self: *Self, owner: ?jobs.WorkToken, cut: ReadCut, request_id: u128, comparison: @import("catalog_session.zig").ApplyCompare, submitted: ?*bool) !CommittedReceipt {
            const command = comparison.command();
            if (owner != null) return self.proposeAfterObserved(owner, cut, request_id, command, submitted);
            try self.requireReadCut(cut, .historical);
            try comparison.validateKind(self.peer.alloc);
            // Admission and decoder activation still require the certified
            // read position. Only the choice of proposal slot is relaxed.
            if (request_id == activation_request) return error.ReservedCatalogActivation;
            try self.admitUserProposal(cut.index, command, false);
            const encoded = try self.encodeProposalAt(cut.index, command);
            defer self.peer.alloc.free(encoded);
            return self.submitEncoded(null, request_id, encoded, submitted, .{});
        }

        fn requireReadCut(self: *Self, cut: ReadCut, mode: enum { historical, current }) !void {
            const cfg = self.peer.log.config;
            if (cut.group != cfg.group or cut.index == 0 or
                !std.mem.eql(u8, &cut.incarnation, &cfg.incarnation.?)) return error.WrongCatalogCut;
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            // Fresh slot-bound proposals cannot win after a successor
            // commits. Reject before reconstructing a historical prefix or
            // encoding a command. Identified retries and apply waits still
            // need the original cut even after the head advances.
            if (cut.index > self.peer.log.committed or
                (mode == .current and cut.index != self.peer.log.committed)) return error.PrefixChanged;
            if (!std.mem.eql(u8, &cut.prefix, &(try self.peer.log.prefixHash(cut.index)))) return error.WrongCatalogCut;
        }

        const Ownership = struct {
            group: *Self,
            index: u64 = 0,
            holder: ?Owner = null,
            prefix: [32]u8 = undefined,

            fn cut(self: Ownership) ReadCut {
                const cfg = self.group.peer.log.config;
                return .{ .group = cfg.group, .incarnation = cfg.incarnation.?, .index = self.index, .prefix = self.prefix };
            }

            pub fn open(capture: *Ownership, index: u64) !void {
                const self = capture.group;
                const cfg = self.peer.log.config;
                try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
                capture.index = index;
                capture.prefix = try self.peer.log.prefixHash(index);
                if (try self.store.getJobState(self.peer.alloc, cfg.group, owner_key)) |bytes| {
                    defer self.peer.alloc.free(bytes);
                    capture.holder = try Owner.decode(bytes, index, cfg);
                }
            }

            fn current(self: Ownership) ?Owner {
                const holder = self.holder orelse return null;
                return if (holder.isCurrent(self.group.peer.log.config)) holder else null;
            }
        };

        fn readOwnership(self: *Self) !Ownership {
            var capture: Ownership = .{ .group = self };
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            _ = try self.peer.readSnapshot(self, entropy.interface(), self.max_entries, self.max_rounds, &capture);
            return capture;
        }

        fn workToken(self: *Self, holder: Owner) jobs.WorkToken {
            const cfg = self.peer.log.config;
            return .{ .engine = .quepaxa, .group = cfg.group, .incarnation = cfg.incarnation.?, .node = holder.node, .generation = holder.generation };
        }

        /// The control plane chooses when this member may take over. A retry
        /// with the same predecessor can recover the original assignment.
        pub fn claimWork(self: *Self, expected_generation: u64) !jobs.WorkToken {
            const observed = try observeOwnership(self, null);
            const local = self.peer.log.config.node;
            const current = observed.current();
            if (current) |holder| if (holder.node == local and holder.previous == expected_generation) return self.workToken(holder);
            if (expected_generation != (if (current) |holder| holder.generation else 0)) return error.CatalogOwnerChanged;
            const next: Owner = .{ .node = local, .generation = try std.math.add(u64, observed.index, 1), .previous = expected_generation };
            const bytes = next.encode();
            const prior_hash = if (observed.holder) |holder| jobs.digest(&holder.encode()) else undefined;
            const index = try self.commitObservedAt(observed.index, .{ .compare_and_set_job_state = .{
                .key = owner_key,
                .expected_hash = if (observed.holder != null) &prior_hash else "",
                .value = &bytes,
            } });
            try self.applyCommitted(index);
            const installed = (try self.store.getJobState(self.peer.alloc, self.peer.log.config.group, owner_key)) orelse return error.CatalogOwnerChanged;
            defer self.peer.alloc.free(installed);
            if (!std.mem.eql(u8, installed, &bytes)) return error.CatalogOwnerChanged;
            return self.workToken(next);
        }

        fn requireWork(self: *Self, observed: Ownership) !jobs.WorkToken {
            const holder = observed.current() orelse return error.NotLeader;
            if (holder.node != self.peer.log.config.node) return error.NotLeader;
            return self.workToken(holder);
        }

        pub fn rewriteDonorAuthority(self: *Self, a: std.mem.Allocator, input: @import("restore_staging.zig").AuthorityRequest) !@import("restore_staging.zig").AuthorityResponse {
            const staging = @import("restore_staging.zig");
            try input.validate();
            const donor = input.rewrite_donor orelse return error.InvalidArgument;
            const Capture = struct {
                ownership: Ownership,
                a: std.mem.Allocator,
                input: staging.AuthorityRequest,
                donor: staging.RewriteDonorAuthority,
                progress: staging.Progress = undefined,
                metadata_epoch: u64 = undefined,

                pub fn open(capture: *@This(), index: u64) !void {
                    try capture.ownership.open(index);
                    const self_group = capture.ownership.group;
                    const holder = capture.ownership.current() orelse return error.RestoreStagingScopeChanged;
                    const token = self_group.workToken(holder);
                    if (!std.meta.eql(token, capture.donor.worker)) return error.RestoreStagingScopeChanged;
                    var job = (try self_group.store.loadRestoreStaging(capture.a, token.group, capture.input.plan_id)) orelse return error.RestoreStagingScopeChanged;
                    defer job.deinit();
                    try capture.donor.requireJob(capture.a, job.value, capture.input.plan_id);
                    if (job.value.state == .importing) {
                        const key = try @import("../api/restore_jobs.zig").storageKeyAlloc(capture.a, (try capture.donor.fence()).transition_id);
                        defer capture.a.free(key);
                        const checkpoint = (try self_group.store.getRestoreJobRecord(capture.a, token.group, key)) orelse return error.RestoreStagingScopeChanged;
                        defer capture.a.free(checkpoint);
                        try capture.donor.requireImportCheckpoint(capture.a, checkpoint, capture.input.plan_id);
                    }

                    const fence = try capture.donor.fence();
                    const range = (try self_group.store.getRange(capture.a, token.group, fence.owner_group_id)) orelse return error.RestoreStagingScopeChanged;
                    const tables = @import("table_manager.zig");
                    defer tables.freeRange(capture.a, range);
                    if (!fence.namespace.eql(.{
                        .table_id = range.table_id,
                        .shard_id = tables.rangeDocIdentityShardId(range),
                        .range_id = tables.rangeDocIdentityRangeId(range),
                    })) return error.RestoreStagingScopeChanged;
                    const placements = try self_group.store.listLocalPlacementIntents(capture.a, token.group, capture.input.node_id);
                    defer self_group.store.freePlacementIntents(capture.a, placements);
                    for (placements) |intent| {
                        if (intent.record.group_id == range.group_id and intent.record.bootstrap_mode == .quepaxa_genesis and
                            intent.serving_state == .serving and intent.record.metadata_version == capture.donor.placement_version) break;
                    } else return error.RestoreStagingScopeChanged;
                    capture.metadata_epoch = (try self_group.store.captureCatalogCursor(token.group)).revision;
                    capture.progress = .{ .state = job.value.state, .revision = job.value.revision, .completed_owners = job.value.completed_owners, .published_owners = job.value.published_owners };
                }
            };
            var capture: Capture = .{ .ownership = .{ .group = self }, .a = a, .input = input, .donor = donor };
            const cut = try self.captureReadCut(&capture);
            const result: staging.AuthorityResponse = .{
                .node_id = input.node_id,
                .plan_id = input.plan_id,
                .metadata_group_id = cut.group,
                .metadata_incarnation = cut.incarnation,
                .metadata_epoch = capture.metadata_epoch,
                .progress = capture.progress,
            };
            try result.validate(input);
            return result;
        }

        pub fn acquireWork(self: *Self) !jobs.WorkToken {
            return self.requireWork(try observeOwnership(self, null));
        }

        /// An applied ownership check for local wakeups and cancellation.
        /// Starting work and publishing effects still require quorum checks.
        pub fn locallyHoldsWork(self: *Self, generation: u64) bool {
            return if (self.localWork()) |token| token.generation == generation else false;
        }

        /// Scheduling hint derived from local apply. Use a quorum cut before
        /// reading durable work and again when publishing its effects.
        pub fn localWork(self: *Self) ?jobs.WorkToken {
            self.peer.mutex.lock(self.peer.io) catch return null;
            defer self.peer.mutex.unlock(self.peer.io);
            if (self.peer.log.sealed != null or self.peer.log.raftReturnCut() != null) return null;
            const index = self.appliedIndex(self.peer.log.config.group) catch return null;
            var observed: Ownership = .{ .group = self };
            observed.open(index) catch return null;
            return self.requireWork(observed) catch null;
        }

        /// Recheck the original token at the destination. A newer assignment
        /// can only win by advancing the exact prefix used for this check.
        pub fn publishWork(self: *Self, token: jobs.WorkToken, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            const observed = try observeOwnership(self, null);
            if (!std.meta.eql(token, try self.requireWork(observed))) return error.NotLeader;
            return self.proposeUserAt(observed.index, request_id, command, true, null);
        }

        pub fn publishWorkAfter(self: *Self, token: jobs.WorkToken, cut: ReadCut, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            return self.proposeAfterObserved(token, cut, request_id, command, null);
        }

        /// This worker recovers by reading its durable state and taking a new
        /// cut. A slot-bound proposal preserves that fence and requires no
        /// permanent consensus receipt for an internal attempt identifier.
        pub fn applyObservedWork(self: *Self, token: jobs.WorkToken, expected: ?ReadCut, command: storage.TransitionCommand) !void {
            return self.applyObservedWorkInContext(token, expected, command, .{});
        }

        fn applyObservedWorkInContext(self: *Self, token: jobs.WorkToken, expected: ?ReadCut, command: storage.TransitionCommand, request: RequestContext) !void {
            try request.ensureActive();
            const cut = try self.readWorkCut(token);
            if (expected) |observed| if (!std.meta.eql(cut, observed)) return error.PrefixChanged;
            try self.admitUserProposal(cut.index, command, true);
            try self.applyObservedAfterInContext(cut, command, request);
        }

        /// A conditional write can only decide the immediate successor of
        /// its observed prefix. Check the durable owner at that exact prefix
        /// under the apply mutex. An intervening assignment (including a
        /// return to the same node) wins the slot or advances the prefix, so
        /// submitAfter cannot publish this write. This grants no read lease.
        fn appliedWorkPredecessor(self: *Self, index: u64) !?Ownership {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const log = self.peer.log;
            if (log.sealed != null or log.raftReturnCut() != null) return error.ConfigurationSealed;
            // Use the quorum repair path for an unsettled slot, an advanced
            // cut or an incomplete apply. Never mix the owner and prefix.
            if (index == 0 or index != log.committed or try log.readUpperBound() != index) return null;
            if (try self.appliedIndex(log.config.group) != index) return null;
            var observed: Ownership = .{ .group = self };
            try observed.open(index);
            return observed;
        }

        fn requireWorkAfter(self: *Self, token: jobs.WorkToken, cut: ReadCut) !void {
            const observed = (try self.appliedWorkPredecessor(cut.index)) orelse try observeOwnership(self, null);
            if (!std.meta.eql(token, try self.requireWork(observed))) return error.NotLeader;
            if (cut.index != observed.index) return error.PrefixChanged;
            if (!std.meta.eql(cut, observed.cut())) return error.WrongCatalogCut;
        }

        /// Sessions serialize through the work owner. Bind the proposal to
        /// the exact prefix proving that assignment, including on a retry.
        pub fn publishSession(self: *Self, expected: jobs.WorkToken, request_id: u128, bytes: []const u8, submitted: *bool, context: RequestContext) !CommittedReceipt {
            try context.ensureActive();
            const observed = try self.readOwnership();
            const token = try self.requireWork(observed);
            if (expected.generation == 0 or !std.meta.eql(token, expected)) return error.NotLeader;
            const command: storage.TransitionCommand = .{ .apply_transaction_sessions = bytes };
            // The compact comparison and splice frames have lower individual
            // decoder versions. They still mutate the same session keyspace.
            const required = @max(topology_protocol.transaction_sessions_version, try @import("service.zig").transitionRequiredCoordinatedDecoderVersion(self.peer.alloc, command));
            const active = (try self.store.topologyActivation(token.group)) orelse return error.TableTopologyProtocolUpgradeRequired;
            if (catalogDecoderVersion(active.version) == null or restoreTopologyDecoderVersion(required) == null or
                !active.satisfies(self.topologyActivation(required))) return error.TableTopologyProtocolUpgradeRequired;
            try context.ensureActive();
            return self.proposeObserved(observed.index, request_id, command, submitted, context);
        }

        fn proposeUserAt(self: *Self, prefix: ?u64, request_id: u128, command: storage.TransitionCommand, owns_work: bool, submitted: ?*bool) !CommittedReceipt {
            try self.admitUserProposal(prefix, command, owns_work);
            return self.proposeAtObserved(prefix, request_id, command, submitted);
        }

        fn admitUserProposal(self: *Self, prefix: ?u64, command: storage.TransitionCommand, owns_work: bool) !void {
            if (command == .remove_job_state_if_matches or
                (command == .compare_and_set_job_state and jobs.isAgentStateKey(command.compare_and_set_job_state.key)))
            {
                if (!owns_work or prefix == null) return error.NotLeader;
                if (!try self.decoderCapabilityReady(job_state_decoder_key, topology_protocol.job_state_delete_version))
                    return error.ApplicationDecoderUnavailable;
            }
            switch (command) {
                .compare_and_set_job_state => |mutation| if (reservedJobAuthorityKey(mutation.key)) return error.ReservedCatalogOwner,
                .remove_job_state_if_matches => |mutation| if (reservedJobAuthorityKey(mutation.key)) return error.ReservedCatalogOwner,
                .apply_schema_validation => |bytes| if (!owns_work and
                    try @import("schema_validation/ledger.zig").requiresCoordinatorAuthority(self.peer.alloc, bytes)) return error.NotLeader,
                .apply_initial_placements,
                .apply_relation_reconciliation,
                .create_restore_job,
                .upsert_restore_job,
                .create_restore_job_with_staging,
                .remove_restore_job,
                .remove_restore_jobs,
                .remove_restore_job_if_matches,
                .publish_native_replication_bootstrap,
                .upsert_replication_source_status,
                .claim_replication_source_cutover,
                .seal_native_root_producer_cohort,
                .complete_replication_source_retirement,
                => if (!owns_work or prefix == null) return error.NotLeader,
                else => {},
            }
            // Both journaled and ordinary mutations can reserve a timeline.
            // Enrollment consumes a slot without submitting the user's CREATE.
            // Require its caller to rederive authorization at the new cut.
            if (try command.reservesStatementTimeline(self.peer.alloc)) {
                const index = prefix orelse return error.ApplicationDecoderUnavailable;
                const version = topology_protocol.statement_version;
                // Encoding still checks the current capability and a live quorum.
                // Only an absent or stale membership needs an enrollment cut.
                if (try self.decoderCapabilityReady(statement_decoder_key, version)) return;
                const cut = try self.cutAt(index);
                if (try self.enrollDecoderCapabilityAt(cut, statement_decoder_key, version))
                    return error.PrefixChanged;
            }
        }

        /// A successful enrollment advances the prefix. The worker must
        /// revalidate its original authority before observing the job row.
        pub fn ensureJobStateReadyAt(self: *Self, cut: ReadCut) !bool {
            const version = topology_protocol.job_state_delete_version;
            if (try self.decoderCapabilityReady(job_state_decoder_key, version)) return false;
            return self.enrollDecoderCapabilityAt(cut, job_state_decoder_key, version);
        }

        fn decoderCapability(self: *const Self, version: u16) [74]u8 {
            const cfg = self.peer.log.config;
            const activation = self.topologyActivation(version);
            var bytes: [74]u8 = undefined;
            std.mem.writeInt(u64, bytes[0..8], cfg.epoch, .big);
            std.mem.writeInt(u16, bytes[8..10], activation.version, .big);
            bytes[10..42].* = activation.incarnation;
            bytes[42..74].* = activation.membership_fingerprint;
            return bytes;
        }

        fn decoderCapabilityReady(self: *Self, key: []const u8, version: u16) !bool {
            const bytes = (try self.store.getJobState(self.peer.alloc, self.peer.log.config.group, key)) orelse
                return false;
            defer self.peer.alloc.free(bytes);
            return std.mem.eql(u8, bytes, &self.decoderCapability(version));
        }

        /// Enroll the complete voter set before admitting public restore work.
        /// Its committed proof survives a voter loss within this configuration.
        pub fn ensureRestorePlacementReady(self: *Self) !void {
            const cut = try self.readCut();
            const enrolled = try self.enrollDecoderCapabilityAt(cut, restore_placement_key, restore_placement_decoder_version);
            // Cancellation has a separate decoder and is checked again on
            // each canceling placement. Missing version evidence must not
            // revoke the committed placement proof. After submission every
            // error, including an unknown commit outcome, still propagates.
            _ = try self.enrollDecoderAt(
                if (enrolled) try self.readCut() else cut,
                restore_cancel_placement_key,
                restore_cancel_placement_decoder_version,
                .opportunistic,
            );
        }

        // Enroll before taking the first irreversible table fence. A new
        // work owner can recover with a quorum in the same configuration.
        fn mountedSuccessorActivation(self: *const Self, floor: u16) topology_protocol.Activation {
            var value = self.topologyActivation(@max(floor, topology_protocol.statement_version));
            value.statement_decoder_v1 = true;
            return value;
        }

        /// Install decoder readiness before proposing a reservation. The
        /// caller still compares its original catalog prefix at admission.
        /// A capability append invalidates that prefix like any other write.
        pub fn ensureMountedSuccessorActivation(self: *Self, request: RequestContext) !void {
            return self.ensureMountedSuccessorActivationFor(request, topology_protocol.statement_version);
        }

        fn ensureMountedSuccessorActivationFor(self: *Self, request: RequestContext, required: u16) !void {
            try request.ensureActive();
            const cut = try self.readCut();
            const enrolled = try self.enrollDecoderCapabilityAt(cut, statement_decoder_key, topology_protocol.statement_version);
            const prior = try self.store.topologyActivation(cut.group);
            // Re-enrollment may follow a newer numeric decoder activation.
            // Carry that floor forward without treating it as statement proof.
            const activation = self.mountedSuccessorActivation(@max(required, if (prior) |value| value.version else 0));
            if (prior) |value| if (value.satisfies(activation)) return;
            const observed = if (enrolled) try self.readCut() else cut;
            const bytes = try std.json.Stringify.valueAlloc(self.peer.alloc, activation, .{});
            defer self.peer.alloc.free(bytes);
            try self.applyObservedAfterInContext(observed, .{ .activate_topology_protocol = bytes }, request);
            try request.ensureActive();
            if (!try self.mountedSuccessorReadyFor(required)) return error.ApplicationDecoderUnavailable;
        }

        pub fn mountedSuccessorReady(self: *Self) !bool {
            return self.mountedSuccessorReadyFor(topology_protocol.statement_version);
        }

        pub fn mountedSuccessorReadyFor(self: *Self, required: u16) !bool {
            const activation = self.mountedSuccessorActivation(required);
            const applied = try self.store.topologyActivation(self.peer.log.config.group) orelse return false;
            // The named voter proof has its own version. New transaction
            // decoders raise the numeric floor on the same enrolled roster.
            return applied.satisfies(activation) and try self.decoderCapabilityReady(statement_decoder_key, topology_protocol.statement_version);
        }

        pub fn planSplitReservation(self: *Self, arena: std.mem.Allocator, record: @import("transition_state.zig").SplitTransitionRecord, expected: u64, request: RequestContext) !storage.TransitionCommand {
            const service = @import("service.zig");
            const Planner = struct {
                group: *Self,
                alloc: std.mem.Allocator,
                metadata_group_id: u64,

                pub fn projectedStore(planner: *@This()) ?*storage.ApplyStore {
                    return planner.group.store;
                }

                pub fn ensureMountedSuccessorActivation(planner: *@This(), ctx: RequestContext) !void {
                    try prepareStatementActivation(planner.group, ctx, topology_protocol.statement_version);
                }
            };
            if (record.attempt_epoch == 0 or record.attempt_epoch - 1 != expected) return error.InvalidSplitAdmission;
            var planner = Planner{ .group = self, .alloc = self.peer.alloc, .metadata_group_id = self.peer.log.config.group };
            const command = try service.MetadataHttpService.statementSplitCommand(&planner, record, null, .prepare, request) orelse
                return .{ .admit_split_transition = .{ .record = record, .expected_source_epoch = expected } };
            // The mounted source adapter cannot drive a coordinated
            // referential-integrity cut. Never reserve an unserviceable job.
            if (!command.advance_statement_split.mounted_reservation or record.table_contract.integrity_protocol != .none)
                return error.InvalidSplitAdmission;
            return service.bindSplitParents(&planner, arena, command, request);
        }

        pub fn ensureStatementReady(self: *Self, token: jobs.WorkToken) !void {
            const cut = try self.readWorkCut(token);
            // encodeProposalAt checks the live quorum when publishing.
            // Only a missing or stale enrollment needs another probe here.
            if (try self.decoderCapabilityReady(statement_decoder_key, topology_protocol.statement_version)) return;
            _ = try self.enrollDecoderCapabilityAt(cut, statement_decoder_key, topology_protocol.statement_version);
        }

        pub fn enrollRaftRestorePlacementAt(self: *Self, cut: ReadCut) !bool {
            return self.enrollDecoderCapabilityAt(cut, raft_restore_placement_key, topology_protocol.quepaxa_raft_restore_placement_version);
        }

        /// The hidden owner must be placeable after the admitting voter
        /// stops. Persist the decoder cohort before reserving the child.
        pub fn ensureHiddenFkPlacementReady(self: *Self) !void {
            const backend = self.initial_placement_backend orelse return;
            const version = hiddenFkPlacementVersion(backend);
            if (try self.decoderCapabilityReady(hidden_fk_placement_key, version)) return;
            _ = try self.enrollDecoderCapabilityAt(try self.readCut(), hidden_fk_placement_key, version);
        }

        fn hiddenFkPlacementVersion(backend: placement.Backend) u16 {
            return switch (backend) {
                .raft => topology_protocol.quepaxa_raft_fk_placement_version,
                .quepaxa => hidden_placement_decoder_version,
            };
        }

        /// Enroll the voter set before starting irreversible source finalization.
        /// Publication can then proceed on the surviving decoder quorum.
        pub fn ensureSplitCutoverReady(self: *Self, source_epoch: ?u64, voters: usize) !void {
            const version = topology_protocol.consensus_proof_version;
            _ = try self.enrollDecoderCapabilityAt(try self.readCut(), splitDecoderKey(source_epoch, voters), version);
        }

        /// Enroll every voter before a merge can publish with worker authority.
        /// The resulting capability lets an in-flight merge proceed on a quorum.
        pub fn ensureOnlineMergeReady(self: *Self) !void {
            _ = try self.enrollDecoderCapabilityAt(try self.readCut(), online_merge_work_decoder_key, topology_protocol.quepaxa_online_merge_work_version);
        }

        pub fn ensureUnpublishedFkCancelReady(self: *Self) !void {
            const version = topology_protocol.quepaxa_unpublished_fk_cancel_version;
            if (try self.decoderCapabilityReady(unpublished_fk_cancel_decoder_key, version)) return;
            _ = try self.enrollDecoderCapabilityAt(try self.readCut(), unpublished_fk_cancel_decoder_key, version);
        }

        /// Only decoder observations precede this error. The user's command
        /// hasn't been submitted and a missing reply is not a version mismatch.
        fn requireProofDecoders(self: *Self, version: u16, comptime threshold: enum { every, quorum }) !void {
            const result = switch (threshold) {
                .every => self.peer.requireProofDecoderVersion(version),
                .quorum => self.peer.requireProofDecoderQuorum(version),
            };
            result catch |err| switch (err) {
                error.DecoderProbeUnavailable => return error.MetadataMutationNotApplied,
                else => return err,
            };
        }

        // An unreachable voter cannot prove the cluster needs an upgrade.
        // Both forms of initial enrollment require all voters to answer.
        fn requireNewDecoder(self: *Self, version: u16) !void {
            switch (try self.peer.decoderSupport(version)) {
                .supported => {},
                .incompatible => return error.ApplicationDecoderUnavailable,
                .unavailable => return error.QuorumUnavailable,
            }
        }

        fn enrollDecoderCapabilityAt(self: *Self, cut: ReadCut, key: []const u8, version: u16) !bool {
            return self.enrollDecoderAt(cut, key, version, .required);
        }

        fn enrollDecoderAt(self: *Self, cut: ReadCut, key: []const u8, version: u16, need: enum { required, opportunistic }) !bool {
            const cfg = self.peer.log.config;
            const a = self.peer.alloc;
            const expected = self.decoderCapability(version);
            const previous = try self.store.getJobState(a, cfg.group, key);
            defer if (previous) |bytes| a.free(bytes);
            const statement = std.mem.eql(u8, key, statement_decoder_key);
            if (previous) |bytes| {
                if (std.mem.eql(u8, bytes, &expected)) {
                    if (need == .required) {
                        if (statement) try self.requireProofDecoders(version, .quorum) else try self.peer.requireDecoderQuorum(version);
                    }
                    return false;
                }
            }
            switch (need) {
                .required => {
                    if (statement) try self.requireProofDecoders(version, .every) else try self.requireNewDecoder(version);
                },
                .opportunistic => if (try self.peer.decoderSupport(version) != .supported) return false,
            }
            const previous_digest = if (previous) |bytes| jobs.digest(bytes) else undefined;
            const index = try self.commitObservedAfter(cut, .{ .compare_and_set_job_state = .{
                .key = key,
                .expected_hash = if (previous != null) &previous_digest else "",
                .value = &expected,
            } });
            try self.applyCommitted(index);
            if (!try self.decoderCapabilityReady(key, version)) return error.ApplicationDecoderUnavailable;
            return true;
        }

        /// The first release includes successor handoff on every metadata
        /// voter. The first replacement can proceed on a decoding quorum.
        pub fn requireSuccessorDecoder(self: *Self) !void {
            try self.peer.requireDecoderQuorum(topology_protocol.consensus_proof_version);
        }

        fn encodeProposalAt(self: *Self, prefix: ?u64, command: storage.TransitionCommand) ![]u8 {
            if (command == .initialize_metadata_incarnation) return error.ReservedCatalogActivation;
            const needs_statement_activation = switch (command) {
                .advance_statement_split, .advance_statement_merge, .decide_statement_split, .publish_statement_split => true,
                .stage_statement_page => |bytes| (try @import("storage/statement_evidence.zig").Page.read(bytes)).vector.kind != .activation,
                .apply_sql_prepared_transaction => |bytes| @import("schema_reader_wire.zig").requiresStatementTransaction(bytes),
                else => false,
            };
            if (needs_statement_activation or command == .stage_statement_page or command == .prepare_statement_timeline or command == .activate_statement_timeline or
                try command.reservesStatementTimeline(self.peer.alloc))
            {
                const version = topology_protocol.statement_version;
                if (prefix == null) return error.ApplicationDecoderUnavailable;
                const ready = if (needs_statement_activation) try self.mountedSuccessorReady() else try self.decoderCapabilityReady(statement_decoder_key, version);
                if (!ready) return error.ApplicationDecoderUnavailable;
                // A new split binds every parent. One successful full-roster
                // probe also proves quorum. Recovery uses its durable activation.
                if (command == .advance_statement_split and command.advance_statement_split.previous == null) {
                    if (command.advance_statement_split.parents.len == 0) return error.InvalidSplitAdmission;
                    try self.requireProofDecoders(version, .every);
                } else try self.requireProofDecoders(version, .quorum);
            }
            const cfg = self.peer.log.config;
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
            try storage.validateTransitionCommandDataGroupIds(command);
            try storage.raft_apply_store.validateRetirementProposal(self.peer.alloc, command);
            const merge_work: ?jobs.WorkToken = switch (command) {
                .admit_online_merge => |admission| admission.work orelse return error.NotLeader,
                .compare_and_set_online_merge => |update| update.work orelse return error.NotLeader,
                else => null,
            };
            if (merge_work) |work| {
                if (prefix == null) return error.WrongCatalogCut;
                const observed = try observeOwnership(self, null);
                if (!std.meta.eql(work, try self.requireWork(observed))) return error.NotLeader;
                if (prefix.? != observed.index) return error.PrefixChanged;
                const work_version = topology_protocol.quepaxa_online_merge_work_version;
                if (!try self.decoderCapabilityReady(online_merge_work_decoder_key, work_version)) return error.ApplicationDecoderUnavailable;
                const dag_decoder = switch (command) {
                    .admit_online_merge => |admission| admission.next.dagDecoderVersion(),
                    .compare_and_set_online_merge => |update| update.next.dagDecoderVersion(),
                    else => unreachable,
                };
                const version = dag_decoder orelse work_version;
                if (command == .admit_online_merge and dag_decoder != null)
                    try self.peer.requireDecoderVersion(version)
                else
                    try self.peer.requireDecoderQuorum(version);
            }
            if (command == .activate_topology_protocol) {
                var parsed = try record_reader.parseFromSlice(topology_protocol.Activation, self.peer.alloc, command.activate_topology_protocol, .{});
                defer parsed.deinit();
                const activation = parsed.value;
                // Only mountedSuccessorActivation can certify statement support
                // on this backend. Numeric activation cannot confer it.
                if (activation.statement_decoder_v1 and
                    !std.meta.eql(activation, self.mountedSuccessorActivation(activation.version))) return error.WrongCatalogCut;
                if (activation.version > table_topology_version) {
                    const decoder = catalogDecoderVersion(activation.version) orelse return error.ApplicationDecoderUnavailable;
                    if (prefix == null) return error.WrongCatalogCut;
                    if (activation.statement_decoder_v1) {
                        if (!try self.decoderCapabilityReady(statement_decoder_key, topology_protocol.statement_version)) return error.ApplicationDecoderUnavailable;
                    } else if (!std.meta.eql(activation, self.topologyActivation(activation.version))) return error.WrongCatalogCut;
                    if (std.mem.indexOfScalar(u16, &ProofPolicy.enrollment_versions, activation.version) != null) {
                        // No proposal has been encoded or dispatched. A failed
                        // probe must reacquire a cut, never lower the proof floor.
                        try self.requireProofDecoders(decoder, .every);
                    } else try self.requireNewDecoder(decoder);
                }
            }
            if (lostNativeSettlement(command) or (command == .apply_restore_staging and try @import("catalog_lifecycle.zig").hasNativeDropReservation(self.peer.alloc, command))) {
                if (prefix == null) return error.WrongCatalogCut;
                const active = (try self.store.topologyActivation(cfg.group)) orelse return error.ApplicationDecoderUnavailable;
                if (!active.satisfies(self.topologyActivation(topology_protocol.lost_native_settlement_version))) return error.ApplicationDecoderUnavailable;
            }
            if (splitVectorRegistration(command)) {
                if (prefix == null) return error.WrongCatalogCut;
                const active = (try self.store.topologyActivation(cfg.group)) orelse return error.ApplicationDecoderUnavailable;
                if (!active.satisfies(self.topologyActivation(topology_protocol.split_vector_bootstrap_version))) return error.ApplicationDecoderUnavailable;
            }
            if (try preparedCatalogDecoder(self.peer.alloc, command)) |decoder| {
                if (prefix == null) return error.WrongCatalogCut;
                const active = (try self.store.topologyActivation(cfg.group)) orelse return error.ApplicationDecoderUnavailable;
                if (!active.satisfies(self.topologyActivation(lifecycle_activation.required(std.meta.activeTag(command), decoder)))) return error.ApplicationDecoderUnavailable;
            }
            const index_wire = @import("schema_reader_wire.zig");
            const index_decoder: u16 = switch (command) {
                .begin_relational_index_publication, .apply_schema_validation, .apply_system_catalog => indexCommandFenceDecoder(command) orelse 0,
                .complete_relational_index_source, .accept_relational_index_delivery => |bytes| index_wire.indexDeliveryDecoderVersion(bytes),
                .ack_relational_index_publication => |bytes| if (index_wire.indexOwnerAckDecoderVersion(bytes) > table_topology_version) index_wire.indexOwnerAckDecoderVersion(bytes) else 0,
                else => 0,
            };
            if (index_decoder != 0) {
                if (prefix == null) return error.WrongCatalogCut;
                const active = (try self.store.topologyActivation(cfg.group)) orelse return error.ApplicationDecoderUnavailable;
                if (!active.satisfies(self.topologyActivation(index_decoder))) return error.ApplicationDecoderUnavailable;
            }
            if (command == .apply_sql_prepared_transaction) {
                const wire = @import("schema_reader_wire.zig");
                const version: u16 = if (wire.requiresGraphUnadmittedAbort(command.apply_sql_prepared_transaction))
                    topology_protocol.graph_unadmitted_abort_version
                else if (wire.requiresGraphRequestReceipt(command.apply_sql_prepared_transaction))
                    graph_receipt_topology_version
                else
                    0;
                if (version != 0) {
                    if (prefix == null) return error.WrongCatalogCut;
                    const active = (try self.store.topologyActivation(cfg.group)) orelse return error.ApplicationDecoderUnavailable;
                    if (!active.satisfies(self.topologyActivation(version))) return error.ApplicationDecoderUnavailable;
                }
            }
            if (command == .apply_fk_initial_create) {
                const header = try record_reader.parseFromSlice(struct { action: []const u8 }, self.peer.alloc, command.apply_fk_initial_create, .{ .ignore_unknown_fields = true });
                defer header.deinit();
                if (std.mem.eql(u8, header.value.action, "cancel_unpublished")) {
                    if (prefix == null) return error.WrongCatalogCut;
                    const version = topology_protocol.quepaxa_unpublished_fk_cancel_version;
                    if (!try self.decoderCapabilityReady(unpublished_fk_cancel_decoder_key, version)) return error.ApplicationDecoderUnavailable;
                    try self.peer.requireDecoderQuorum(version);
                }
            }
            if (command == .apply_initial_placements) {
                var decoded = try placement.decode(self.peer.alloc, command.apply_initial_placements);
                defer decoded.deinit();
                if (decoded.value.split_reservation != null) {
                    if (prefix == null) return error.WrongCatalogCut;
                    if (decoded.value.placements.len == 5) {
                        const version = topology_protocol.consensus_proof_version;
                        if (!try self.decoderCapabilityReady(split_five_voter_decoder_key, version)) return error.ApplicationDecoderUnavailable;
                        try self.peer.requireDecoderQuorum(version);
                    } else if (try self.mountedSuccessorReady()) {
                        // The mounted enrollment already covers every voter
                        // of this incarnation. Continue accepted placements
                        // after failover with a live decoder quorum.
                        try self.peer.requireDecoderQuorum(topology_protocol.statement_version);
                    } else {
                        try self.peer.requireDecoderVersion(topology_protocol.quepaxa_split_placement_version);
                    }
                }
                if (decoded.value.fk_reservation != null) {
                    if (prefix == null) return error.WrongCatalogCut;
                    const backend: placement.Backend = if (decoded.value.placements[0].record.bootstrap_mode == .empty) .raft else .quepaxa;
                    const version = hiddenFkPlacementVersion(backend);
                    if (try self.decoderCapabilityReady(hidden_fk_placement_key, version)) {
                        try self.peer.requireDecoderQuorum(version);
                    } else {
                        try self.peer.requireDecoderVersion(version);
                    }
                }
                if (decoded.value.restore_reservation != null) {
                    if (prefix == null) return error.WrongCatalogCut;
                    if (decoded.value.placements[0].record.bootstrap_mode == .empty) {
                        const version = topology_protocol.quepaxa_raft_restore_placement_version;
                        if (!try self.decoderCapabilityReady(raft_restore_placement_key, version)) return error.ApplicationDecoderUnavailable;
                        try self.peer.requireDecoderQuorum(version);
                    } else {
                        const key = if (decoded.value.canceling_restore) restore_cancel_placement_key else restore_placement_key;
                        const version = if (decoded.value.canceling_restore) restore_cancel_placement_decoder_version else restore_placement_decoder_version;
                        if (decoded.value.placements.len == 5) {
                            try self.peer.requireDecoderVersion(topology_protocol.quepaxa_five_voter_restore_version);
                        } else if (try self.decoderCapabilityReady(key, version)) {
                            try self.peer.requireDecoderQuorum(version);
                        } else {
                            try self.peer.requireDecoderVersion(version);
                        }
                    }
                }
            }
            if (command == .publish_quepaxa_split) {
                if (prefix == null) return error.WrongCatalogCut;
                const split = @import("quepaxa_split_cutover.zig");
                const decoded = try split.Command.decode(self.peer.alloc, command.publish_quepaxa_split);
                defer decoded.deinit();
                const voters = decoded.value.voterCount();
                const version = decoded.value.scope.decoderVersion(voters);
                if (try self.decoderCapabilityReady(splitDecoderKey(decoded.value.scope.source_epoch, voters), version))
                    try self.peer.requireDecoderQuorum(version)
                else
                    try self.peer.requireDecoderVersion(version);
            }
            if (command == .apply_sql_policies) {
                const policies = @import("antfly_local_sources").system_catalog_policies;
                const Header = struct { version: u16 = 1 };
                var header = try record_reader.parseFromSlice(Header, self.peer.alloc, command.apply_sql_policies, .{ .ignore_unknown_fields = true });
                defer header.deinit();
                if (header.value.version >= policies.writer_barrier_version) {
                    if (header.value.version != policies.writer_barrier_version or prefix == null) return error.ApplicationDecoderUnavailable;
                    try self.peer.requireDecoderVersion(topology_protocol.tenant_writer_version);
                }
            }
            if (command == .apply_native_return_cutover) {
                if (prefix == null) return error.WrongCatalogCut;
                try self.peer.requireDecoderVersion(topology_protocol.native_return_cutover_version);
            }
            if (command == .reserve_sql_catalog_restore) {
                // Commit to the generation-aware publication semantics before
                // any participant can fence the predecessor.
                if (prefix == null) return error.WrongCatalogCut;
                try self.peer.requireDecoderVersion(topology_protocol.quepaxa_generation_successor_version);
            }
            if (command == .reserve_quepaxa_successor) {
                if (prefix == null) return error.WrongCatalogCut;
                const parsed = try successor.Plan.decode(self.peer.alloc, command.reserve_quepaxa_successor);
                defer parsed.deinit();
                if (parsed.value.predecessor.len != parsed.value.successor.len) return error.InvalidSuccessorPlan;
                try self.requireSuccessorPlacement(parsed.value);
                // Before sealing, every catalog replica must understand the
                // additional durable identity. Plain routed plans retain
                // the existing quorum-only admission and wire encoding.
                if (parsed.value.fk_reservation != null or parsed.value.restore_origin != null or parsed.value.split_reservation != null)
                    try self.peer.requireDecoderVersion(topology_protocol.quepaxa_generation_successor_version)
                else
                    try self.requireSuccessorDecoder();
            }
            if (command == .record_quepaxa_successor_readiness) {
                if (prefix == null) return error.WrongCatalogCut;
                const parsed = try successor.Readiness.decode(self.peer.alloc, command.record_quepaxa_successor_readiness);
                defer parsed.deinit();
                try self.requireSuccessorDecoder();
            }
            if (command == .activate_quepaxa_successor) {
                if (prefix == null) return error.WrongCatalogCut;
                _ = try successor.ReadyCut.decode(self.peer.alloc, command.activate_quepaxa_successor);
                try self.requireSuccessorDecoder();
            }
            const encoded = try storage.encodeTransitionCommand(self.peer.alloc, command);
            errdefer self.peer.alloc.free(encoded);
            if (command == .apply_table_topology and encoded.len > topology_protocol.max_transition_command_bytes) return error.MetadataTopologyCommandTooLarge;
            return encoded;
        }

        /// Report retries recover their cursor or baseline progress from
        /// the projection. Use the committed cut only to wait for local apply.
        pub fn commitStoreReportAfter(self: *Self, cut: ReadCut, command: storage.TransitionCommand) !ReadCut {
            switch (command) {
                .apply_store_report_baseline, .apply_store_report_update, .upsert_store, .upsert_store_heartbeat => {},
                else => return error.InvalidStoreReportCommand,
            }
            // A stream of local reports can otherwise invalidate every
            // catalog cut while a checkpoint verifies its signed roster.
            // Reports can commit concurrently with one another. Wait only
            // for exclusive admission, then compare the original cut, since
            // a remote proposer can still advance the log during the wait.
            try self.catalog_mutation_mutex.lockShared(self.peer.io);
            defer self.catalog_mutation_mutex.unlockShared(self.peer.io);
            return self.cutAt(try self.commitObservedAfter(cut, command));
        }

        pub fn applyStoreReportThrough(self: *Self, cut: ReadCut) !void {
            try self.requireReadCut(cut, .historical);
            try self.applyCommitted(cut.index);
        }

        pub fn publishSecretAfter(self: *Self, cut: ReadCut, encoded: []const u8) !void {
            const index = try self.commitObservedAfter(cut, .{ .publish_secret_collection = encoded });
            self.applyCommitted(index) catch return error.OutcomeUnknown;
        }

        fn applyObservedAfter(self: *Self, cut: ReadCut, command: storage.TransitionCommand) !void {
            return self.applyObservedAfterInContext(cut, command, .{});
        }

        fn applyObservedAfterInContext(self: *Self, cut: ReadCut, command: storage.TransitionCommand, request: RequestContext) !void {
            // After submission the local projection must catch up even if
            // the worker is canceled. A subsequent pass reads durable state.
            try self.applyCommitted(try self.commitObservedAfterInContext(cut, command, request));
        }

        /// Only for internal transitions whose caller recovers by inspecting
        /// durable catalog state and taking a fresh cut. No request receipt
        /// is issued for a slot-bound command.
        fn commitObservedAfter(self: *Self, cut: ReadCut, command: storage.TransitionCommand) !u64 {
            return self.commitObservedAfterInContext(cut, command, .{});
        }

        fn commitObservedAfterInContext(self: *Self, cut: ReadCut, command: storage.TransitionCommand, request: RequestContext) !u64 {
            try request.ensureActive();
            try self.requireReadCut(cut, .current);
            return self.commitObservedAtInContext(cut.index, command, request);
        }

        fn commitObservedAt(self: *Self, prefix: u64, command: storage.TransitionCommand) !u64 {
            return self.commitObservedAtInContext(prefix, command, .{});
        }

        fn commitObservedAtInContext(self: *Self, prefix: u64, command: storage.TransitionCommand, request: RequestContext) !u64 {
            try request.ensureActive();
            const encoded = try self.encodeProposalAt(prefix, command);
            defer self.peer.alloc.free(encoded);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            try request.ensureActive();
            return self.peer.submitSlotBoundAfter(prefix, random.int(u64), encoded, random, self.max_rounds);
        }

        /// A journaled proposal generates a new nonce on every invocation.
        /// A locally committed successor therefore rules out this attempt.
        /// A busy voter or a negative answer proves nothing. Submission must
        /// still check the prefix under the mutation lock. Identified retries
        /// must instead consult the original consensus receipt.
        pub fn journaledCutSuperseded(self: *Self, cut: ReadCut) bool {
            if (!self.peer.mutex.tryLock()) return false;
            defer self.peer.mutex.unlock(self.peer.io);
            const log = self.peer.log;
            return cut.index != 0 and cut.index < log.committed and cut.group == log.config.group and
                std.meta.eql(log.config.incarnation, @as(?[32]u8, cut.incarnation));
        }

        /// The state machine journals the public operation's identity and
        /// outcome. The consensus receipt only identifies its executing slot.
        pub fn proposeJournaledAfter(self: *Self, cut: ReadCut, command: storage.TransitionCommand) !CommittedReceipt {
            return self.proposeJournaledAfterObserved(cut, command, null);
        }

        pub fn proposeJournaledAfterObserved(self: *Self, cut: ReadCut, command: storage.TransitionCommand, submitted: ?*bool) !CommittedReceipt {
            return self.proposeJournaledAfterUntil(cut, command, submitted, null);
        }

        pub fn proposeJournaledAfterUntil(self: *Self, cut: ReadCut, command: storage.TransitionCommand, submitted: ?*bool, deadline_awake_ns: ?u64) !CommittedReceipt {
            try self.requireReadCut(cut, .current);
            if (command == .apply_transaction_sessions) return error.NotLeader;
            // Journaled proposals have a request identity but no worker
            // assignment. Enforce the same admission rules before sending.
            try self.admitUserProposal(cut.index, command, false);
            const encoded = try self.encodeProposalAt(cut.index, command);
            defer self.peer.alloc.free(encoded);
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            const nonce = random.int(u64);
            const index = try self.peer.submitFreshAfter(cut.index, .{ .slot_bound = nonce }, encoded, random, self.max_rounds, submitted, deadline_awake_ns);
            const value = Log.slotBoundDigest(Log.slotBoundRequest(index, nonce), encoded);
            return self.captureReceipt(index, null, value);
        }

        fn proposeAt(self: *Self, prefix: ?u64, request_id: u128, command: storage.TransitionCommand) !CommittedReceipt {
            return self.proposeAtObserved(prefix, request_id, command, null);
        }

        fn proposeAtObserved(self: *Self, prefix: ?u64, request_id: u128, command: storage.TransitionCommand, submitted: ?*bool) !CommittedReceipt {
            if (command == .apply_transaction_sessions) return error.NotLeader;
            return self.proposeObserved(prefix, request_id, command, submitted, .{});
        }

        fn proposeObserved(self: *Self, prefix: ?u64, request_id: u128, command: storage.TransitionCommand, submitted: ?*bool, context: RequestContext) !CommittedReceipt {
            if (request_id == activation_request) return error.ReservedCatalogActivation;
            const encoded = try self.encodeProposalAt(prefix, command);
            defer self.peer.alloc.free(encoded);
            return self.submitEncoded(prefix, request_id, encoded, submitted, context);
        }

        fn submitEncoded(self: *Self, prefix: ?u64, request_id: u128, encoded: []const u8, submitted: ?*bool, context: RequestContext) !CommittedReceipt {
            const entropy: std.Random.IoSource = .{ .io = self.peer.io };
            const random = entropy.interface();
            try context.ensureActive();
            const index = if (prefix) |cut|
                try self.submitAfterObserved(cut, request_id, encoded, random, submitted)
            else blk: {
                if (submitted) |sent| sent.* = true;
                break :blk try self.peer.submit(request_id, encoded, random, self.max_rounds);
            };
            return self.captureReceipt(index, request_id, Log.digest(request_id, encoded));
        }

        fn submitAfterObserved(self: *Self, cut: u64, request_id: u128, encoded: []const u8, random: std.Random, submitted: ?*bool) !u64 {
            const prior = if (submitted) |sent| sent.* else false;
            if (submitted) |sent| sent.* = true;
            return self.peer.submitAfter(cut, request_id, encoded, random, self.max_rounds) catch |err| {
                // A different value won this slot. Preserve uncertainty from
                // any earlier attempt even if the cut moved after preflight.
                if (err == error.PrefixChanged) if (submitted) |sent| {
                    sent.* = prior;
                };
                return err;
            };
        }

        fn captureReceipt(self: *Self, index: u64, request_id: ?u128, value: u256) !CommittedReceipt {
            const cfg = self.peer.log.config;
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            return .{
                .group = cfg.group,
                .incarnation = cfg.incarnation.?,
                .index = index,
                .request_id = request_id,
                .value = value,
                .prefix = try self.peer.log.prefixHash(index),
            };
        }

        /// A peer with a lagging WAL can learn the committed receipt from a
        /// quorum. An already retained receipt needs only local durable apply.
        pub fn waitForApplied(self: *Self, receipt: CommittedReceipt) !replicated.AppliedCommand {
            const cfg = self.peer.log.config;
            if (receipt.group != cfg.group or receipt.index == 0 or receipt.request_id == activation_request or
                !std.mem.eql(u8, &receipt.incarnation, &cfg.incarnation.?)) return error.WrongCatalogReceipt;
            if (!try self.hasReceipt(receipt)) {
                _ = try self.readBarrier();
                if (!try self.hasReceipt(receipt)) return error.CatalogReceiptUnavailable;
            }
            try self.applyCommitted(receipt.index);
            return .{ .applied_index = receipt.index };
        }

        fn applyCommitted(self: *Self, index: u64) !void {
            const cfg = self.peer.log.config;
            try self.peer.applyThrough(index, self, self.max_entries);
            try self.store.requireMetadataIncarnation(cfg.group, cfg.incarnation);
        }

        fn hasReceipt(self: *Self, receipt: CommittedReceipt) !bool {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const log = self.peer.log;
            if (receipt.index > log.committed) return false;
            if (receipt.request_id) |request_id| {
                const index = log.receipt(request_id, receipt.value) catch |err| switch (err) {
                    error.RequestConflict => return error.WrongCatalogReceipt,
                    else => return err,
                };
                if (index != receipt.index) return error.WrongCatalogReceipt;
            } else if (!try log.matchesCommittedSlotBound(receipt.index, receipt.value)) return error.WrongCatalogReceipt;
            if (!std.mem.eql(u8, &receipt.prefix, &(try log.prefixHash(receipt.index)))) return error.WrongCatalogReceipt;
            return true;
        }

        pub fn exportSnapshot(self: *Self, a: std.mem.Allocator) ![]u8 {
            return metadata_snapshot.exportSnapshot(self, a);
        }

        pub const CompactedWal = struct {
            cut: @FieldType(Log.Compaction, "snapshot"),
            compaction: Log.Compaction,
            source_lsn: u64,
        };

        /// Build a private WAL generation with receipts intact. The caller
        /// must keep the source voter open during staging. Before publishing
        /// the checkpoint and candidate together, stop voting and verify
        /// that the source WAL still ends at the captured LSN.
        pub fn stageCompactedWal(self: *Self, destination: anytype, encoded_snapshot: []const u8) !CompactedWal {
            const cfg = self.peer.log.config;
            const key = cfg.peerKey(self.peer.config.key);
            const snapshot = try metadata_snapshot.Snapshot.open(encoded_snapshot, cfg.group, key);
            const compaction: Log.Compaction = .{
                .snapshot = .{ .index = snapshot.index, .hash = snapshot.prefix },
                .key = key,
            };
            const pinned = pinned: {
                try self.peer.mutex.lock(self.peer.io);
                defer self.peer.mutex.unlock(self.peer.io);
                if (try self.appliedIndex(cfg.group) < snapshot.index or
                    !std.meta.eql(snapshot.prefix, try self.peer.log.prefixHash(snapshot.index))) return error.WrongApplicationHistory;
                const prior: ?Log.Compaction = if (self.peer.log.compacted_snapshot) |anchor|
                    .{ .snapshot = anchor, .key = key }
                else
                    null;
                break :pinned try self.peer.log.pinVoterRewrite(prior);
            };
            var rewrite = try pinned.prepare(self.peer.alloc, destination, compaction);
            defer rewrite.deinit();
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            try rewrite.finish(self.peer.log);
            try destination.sync(true);
            return .{ .cut = pinned.cut, .compaction = compaction, .source_lsn = self.peer.log.store.last_lsn };
        }

        pub fn installSnapshot(self: *Self, bytes: []const u8) !void {
            try metadata_snapshot.installSnapshot(self, bytes);
        }

        pub fn appliedIndex(self: *Self, group: u64) !u64 {
            return verifiedAppliedIndex(self.peer.log, self.store, group);
        }

        pub fn applyEntry(self: *Self, entry: anytype) !void {
            const command = adapter.commandBytes(entry);
            if (entry.slot.index == 1) {
                if (entry.content.request != activation_request) return error.InvalidCatalogActivation;
                const activation = try storage.encodeTransitionCommand(self.peer.alloc, .{ .initialize_metadata_incarnation = self.peer.log.config.incarnation.? });
                defer self.peer.alloc.free(activation);
                if (!std.mem.eql(u8, command, activation)) return error.InvalidCatalogActivation;
            }
            const bytes = try application.encodeSingleCommand(self.peer.alloc, entry.slot.configuration, entry.slot.index, command);
            defer self.peer.alloc.free(bytes);
            try applyVerifiedBatch(self.peer.log, self.store, .{ .group_id = entry.slot.group, .commit_index = entry.slot.index, .entries_bytes = bytes });
        }
    };
}

/// Managed voter for a catalog replica. The host holds the directory lock
/// until it has drained the router registration and closed both stores.
pub fn Voter(comptime Peer: type) type {
    return struct {
        const Self = @This();
        const Log = @typeInfo(@FieldType(Peer, "log")).pointer.child;
        pub const Genesis = @import("../quepaxa/genesis.zig").Genesis(Log);

        peer: Peer,
        catalog: Group(Peer),

        pub fn openDirectory(io: std.Io, parent: std.Io.Dir, name: []const u8, cfg: Log.Config, mode: Genesis.Mode) !Genesis {
            const identity = cfg.incarnation orelse return error.MissingMetadataIncarnation;
            if (cfg.application != application_id or !incarnation.isValid(identity)) return error.WrongCatalogApplication;
            return Genesis.open(io, parent, name, cfg, mode);
        }

        /// Initialize at its final address before registering this peer.
        pub fn init(self: *Self, a: std.mem.Allocator, genesis: *const Genesis, log: *Log, store: *storage.ApplyStore, executor: @FieldType(Peer, "transport"), config: Peer.Config) !void {
            if (!std.meta.eql(log.config, genesis.config)) return error.InvalidReplicaEnrollment;
            if (genesis.pending and log.store.last_lsn != 1) return error.ReplicaAlreadyParticipated;
            self.peer = .{ .io = genesis.io, .alloc = a, .log = log, .transport = executor, .config = config };
            self.peer.config.batch_read_probes = true;
            self.peer.config.read_capabilities = sql_cast_and_routine_reads;
            self.catalog = try Group(Peer).open(&self.peer, store, if (genesis.pending) .enroll else .recover);
            try store.ensureDerivedCatalogIndexes(log.config.group);
        }

        pub fn deinit(self: *Self) void {
            self.catalog.embedding_activity_cache.deinit(self.peer.alloc);
        }

        pub fn mount(self: *Self, genesis: *Genesis, router: anytype) !@TypeOf(router.*).Registration {
            try self.peer.mutex.lock(self.peer.io);
            defer self.peer.mutex.unlock(self.peer.io);
            const index = try self.catalog.appliedIndex(genesis.config.group);
            try genesis.finishAt(self.peer.log, application_id, index);
            return router.mount(&self.peer);
        }
    };
}
