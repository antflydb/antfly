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

//! Transport-independent system catalog admission, capability fencing, and
//! exact receipt completion. Logical and physical table identities are separate.
//! Catalog projections used by routing, document admission, and store reports.
const std = @import("std");
const Call = @import("server_call.zig").Call;
const operation = @import("antfly_local_sources").api_operation;
const metadata_api = @import("../metadata/api.zig");
const table_manager = @import("../metadata/table_manager.zig");

pub fn authorize(context: operation.RequestContext, input: Call) !void {
    switch (input) {
        .store_report_basis => |id| {
            if (!context.setting_admin) return error.Forbidden;
            if (id == 0) return error.InvalidStoreReporterFence;
        },
        .native_primary_point_route,
        .native_primary_drop_target,
        .native_primary_retirement_route,
        .native_primary_canceled_restore_range,
        .native_primary_canceled_restore_mount,
        .native_primary_preparation_cut,
        .native_primary_writer_cut,
        .native_primary_writer_resume_cut,
        => try context.ensureActive(),
        .native_primary_reclaim_cut,
        .native_primary_canceled_restore_reclaim_cut,
        => |request| {
            try context.ensureActive();
            try request.validate();
        },
        .native_primary_drain_scope => |request| {
            try context.ensureActive();
            try request.validate();
        },
        .verify_native_primary_retirement_support => |proof| {
            try context.ensureActive();
            try proof.validate();
        },
        .native_primary_backup_route => |request| {
            try context.ensureActive();
            try request.validate();
        },
        .native_primary_backup_plan => |name| {
            try context.ensureActive();
            try @import("../api/tables.zig").validateInternalTableMutationName(name);
        },
        .native_primary_restore_route => |request| {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
        },
        // These requests carry purpose-specific store signatures. The
        // projection checks the signatures and enrollment in the live cut.
        .managed_file_offer_assignment,
        .managed_cohort_attestation_scope,
        .managed_file_provision_ticket,
        .managed_file_work_page,
        .managed_raft_bootstrap_ticket,
        => try context.ensureActive(),
        .managed_checkpoint_authority,
        .observe_native_restore_publication,
        .managed_table_point_route,
        .managed_table_range_plan,
        .managed_table_enrollment_status,
        .managed_table_readiness,
        => {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
        },
        .sql_catalog_outcome, .sql_population_lineage => {
            if (!context.setting_admin) return error.Forbidden;
        },
        // A cast can resolve to a catalog routine, even on a read-only
        // statement. Authorize and validate before the quorum read.
        inline .sql_cast_snapshot, .sql_routine_snapshot, .sql_trigger_snapshot => |request| {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
        },
        .sql_index_annotations => |request| {
            if (!context.setting_admin) return error.Forbidden;
            try context.ensureActive();
            try request.validate();
        },
        .policy_publication_status => |table_id| {
            try context.ensureActive();
            if (!context.row_policy_install_authority or table_id == 0) return error.Forbidden;
        },
        .fk_generation_publication_status,
        .fk_generation_publication_work,
        .fk_generation_publication_decision,
        .fk_generation_publication_source_decision,
        .fk_generation_table_locked,
        .fk_initial_create_prepare,
        .fk_initial_child_decision,
        .fk_initial_create_status,
        .fk_initial_create_work,
        .fk_initial_parent_decision,
        => if (!context.fk_generation_publication_authority) return error.Forbidden,
        .quepaxa_replica_admission => |query| try query.validate(),
        .resolve_many => |request| {
            if (request.sql_principal != null and !context.setting_admin) return error.Forbidden;
            if (request.cursor_bindings.len != 0 and !context.row_policy_install_authority) return error.Forbidden;
        },
        .write_validation_revision, .write_validation, .query_definition, .table_record_read, .resolve, .table_status, .list_tables, .export_snapshot, .graph_authority, .read => {},
        else => return error.UnsupportedOperation,
    }
}

/// The backend obtains a linearizable read before calling this function.
pub fn project(
    store: anytype,
    a: std.mem.Allocator,
    group: u64,
    incarnation: ?metadata_api.MetadataClusterIncarnation,
    context: operation.RequestContext,
    input: Call,
) ![]u8 {
    try context.ensureActive();
    const bytes = try switch (input) {
        .native_primary_reclaim_cut => |request| std.json.Stringify.valueAlloc(a, try store.nativePrimaryReclaimCut(a, group, request), .{}),
        .native_primary_canceled_restore_reclaim_cut => |request| store.nativeCanceledRestoreReclaimCutJson(a, group, request),
        .native_primary_drain_scope => |request| store.nativePrimaryDrainScopeJson(a, group, request),
        .verify_native_primary_retirement_support => |proof| blk: {
            try store.verifyNativePrimaryRetirementSupport(a, group, proof);
            break :blk a.dupe(u8, "true");
        },
        .native_primary_retirement_route => |data_group| store.nativePrimaryRetirementRouteJson(a, group, data_group),
        .native_primary_canceled_restore_range => |data_group| store.nativeCanceledRestoreRangeJson(a, group, data_group),
        .native_primary_canceled_restore_mount => |data_group| store.nativeCanceledRestoreMountCutJson(a, group, data_group),
        .native_primary_preparation_cut => |data_group| store.nativePrimaryPreparationCutJson(a, group, data_group),
        .native_primary_writer_cut => |data_group| store.nativePrimaryWriterCutJson(a, group, data_group),
        .native_primary_writer_resume_cut => |data_group| store.nativePrimaryWriterResumeCutJson(a, group, data_group),
        .native_primary_point_route => |request| store.nativePrimaryPointRouteJson(a, group, request),
        .native_primary_backup_route => |request| store.nativePrimaryBackupRouteJson(a, group, request),
        .native_primary_backup_plan => |name| store.nativePrimaryBackupPlanJson(a, group, name),
        .native_primary_restore_route => |request| store.nativePrimaryRestoreRouteJson(a, group, request),
        .native_primary_drop_target => |name| std.json.Stringify.valueAlloc(a, try store.nativePrimaryDropTarget(a, group, name), .{}),
        .observe_native_restore_publication => |request| std.json.Stringify.valueAlloc(a, try store.observeNativeRestorePublication(group, request), .{}),
        .managed_file_offer_assignment => |request| std.json.Stringify.valueAlloc(a, try store.managedFileOfferAssignment(group, request), .{}),
        .managed_cohort_attestation_scope => |request| std.json.Stringify.valueAlloc(a, try store.managedCohortAttestationScope(group, request), .{}),
        .managed_file_provision_ticket => |request| store.managedFileProvisionTicketJson(a, group, request),
        .managed_file_work_page => |request| store.managedFileWorkPageJson(a, group, request),
        .managed_checkpoint_authority => |query| store.storeRootControlJson(a, group, .{ .managed_checkpoint_authority = query }),
        .managed_raft_bootstrap_ticket => |request| store.managedRaftBootstrapTicketJson(a, group, request),
        .managed_table_point_route => |request| (try store.managedTablePointRouteJson(a, group, request)) orelse a.dupe(u8, "null"),
        .managed_table_range_plan => |request| (try store.managedTableRangePlanJson(a, group, request)) orelse a.dupe(u8, "null"),
        .managed_table_enrollment_status => |request| std.json.Stringify.valueAlloc(a, try store.managedTableEnrollmentStatus(group, request), .{}),
        .managed_table_readiness => |request| std.json.Stringify.valueAlloc(a, try store.managedTableReadiness(group, request), .{}),
        .store_report_basis => |id| std.json.Stringify.valueAlloc(a, try store.storeReportBasis(a, group, id), .{}),
        .write_validation_revision => std.json.Stringify.valueAlloc(a, metadata_api.MetadataHead{
            .metadata_group_id = group,
            .metadata_incarnation = incarnation,
            .metadata_epoch = try store.writeValidationRevision(group),
        }, .{}),
        .write_validation => |name| store.tableWriteValidation(a, group, name),
        .sql_cast_snapshot => |request| store.sqlCastSnapshot(a, group, request, context),
        .sql_routine_snapshot => |request| store.sqlRoutineSnapshot(a, group, request, context),
        .sql_trigger_snapshot => |request| store.sqlTriggerSnapshot(a, group, request, context),
        .sql_index_annotations => |request| store.getSqlIndexAnnotations(a, group, request),
        .sql_catalog_outcome => |request| store.sqlCatalogOutcome(a, group, request),
        .sql_population_lineage => |request| store.sqlPopulationLineage(a, group, request),
        .export_snapshot => store.exportSystemCatalog(a, group),
        .graph_authority => |request| std.json.Stringify.valueAlloc(a, try store.graphAuthority(a, group, request), .{}),
        .policy_publication_status => |table_id| store.sqlPolicyPublicationStatusJson(a, group, table_id),
        .fk_generation_publication_status => |id| store.fkGenerationPublicationStatusJson(a, group, id),
        .fk_generation_publication_work => |after| store.fkGenerationPublicationWorkJson(a, group, after),
        .fk_generation_publication_decision => |request| store.fkGenerationPublicationDecisionJson(a, group, request),
        .fk_generation_publication_source_decision => |request| store.fkGenerationPublicationSourceDecisionJson(a, group, request),
        .fk_generation_table_locked => |id| store.fkGenerationTableLockedJson(a, group, id),
        .fk_initial_create_prepare => |request| store.fkInitialCreatePrepareJsonWithContext(a, group, request, context),
        .fk_initial_child_decision => |request| store.fkInitialChildDecisionJson(a, group, request),
        .fk_initial_create_status => |id| store.fkInitialCreateStatusJson(a, group, id),
        .fk_initial_create_work => |after| store.fkInitialCreateWorkJson(a, group, after),
        .fk_initial_parent_decision => |request| store.fkInitialParentDecisionJson(a, group, request),
        .quepaxa_replica_admission => |query| store.quepaxaReplicaAdmissionJson(a, group, query),
        .table_status => |target| store.listSystemCatalogTables(a, group, target.listing()),
        .list_tables => |query| store.listSystemCatalogTables(a, group, query),
        .read => |request| store.systemCatalogRead(a, group, request),
        .query_definition => |name| blk: {
            const definition = try store.queryTableDefinition(a, group, name);
            defer if (definition) |value| value.deinit(a);
            break :blk std.json.Stringify.valueAlloc(a, definition, .{});
        },
        .table_record_read => |name| blk: {
            const table = try store.tableByName(a, group, name);
            defer if (table) |value| table_manager.freeTable(a, value);
            break :blk std.json.Stringify.valueAlloc(a, table, .{});
        },
        .resolve => |target| blk: {
            const table = try store.resolveSystemCatalogIdentity(a, group, target);
            defer if (table) |value| value.deinit(a);
            break :blk std.json.Stringify.valueAlloc(a, table, .{});
        },
        .resolve_many => |request| blk: {
            const result = try store.resolveSystemCatalogIdentitiesWithContext(a, group, request, context);
            defer result.deinit(a);
            break :blk std.json.Stringify.valueAlloc(a, result, .{});
        },
        else => return error.UnsupportedOperation,
    };
    errdefer a.free(bytes);
    try context.ensureActive();
    return bytes;
}
