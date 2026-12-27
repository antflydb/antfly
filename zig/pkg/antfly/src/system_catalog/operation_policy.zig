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

//! Server catalog command envelope and admission policy.
//! One execution contract for the wire client, signed server and in-process
//! catalog. Every Call tag must declare a policy. Conditional retries require
//! proof of non-application. Multi-step workflows own their individual retries.
const std = @import("std");
const Call = @import("server_call.zig").Call;
const Tag = std.meta.Tag(Call);

pub const ProtocolRequirement = enum {
    application,
    voter_reconfiguration,
    assigned_restore_worker,
    replicated_session_journal,
};

pub const Decoder = enum {
    // The command handler checks readiness for the exact transition.
    transition,
    catalog_definition,
    sql_catalog,
    view,
    relational_index,
    table_retirement,
    scope_retirement,
    schema_validation,
    sql_lock,
    publication_completion,
    relation_persistence,
    store_root,
    foreign_key,
    row_policy,
    restore_control,
    native_return,
};

pub const Policy = struct {
    // A read observes the certified projection. A mutation additionally
    // validates its preconditions at admission. Preparations may advance
    // decoder readiness even when the user request is read-only.
    access: enum { read, mutation, native_drop, population_job },
    grant: enum { service, admin, file, principal, owner, mutation, admission },
    setting_read: bool = false,
    snapshot_capability: bool = false,
    submission: enum { transport, handler, file } = .transport,
    retry: enum { never, conditional, contended, coordinator } = .never,
    decoder: Decoder = .transition,
    protocol: ProtocolRequirement = .application,
    projection: enum { invalidate, independent, publication, relation_boot } = .invalidate,
    assigned_publication: bool = false,
};

pub fn definition(tag: Tag) Policy {
    return switch (tag) {
        .sql_population_lineage => .{ .access = .read, .grant = .admin, .setting_read = true },
        .sql_snapshot_cohort => .{ .access = .read, .grant = .owner },
        .resolver_authority_mutate => .{ .access = .mutation, .grant = .service, .submission = .handler, .retry = .conditional },
        .lake_index_lifecycle_read => .{ .access = .read, .grant = .service, .setting_read = true },
        .lake_index_lifecycle_work => .{ .access = .read, .grant = .service, .setting_read = true },
        .lake_index_lifecycle_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .projection = .independent },
        .setting_snapshot => .{ .access = .read, .grant = .service, .setting_read = true },
        .policy_snapshot => .{ .access = .read, .grant = .service, .setting_read = true },
        .policy_install_snapshot => .{ .access = .read, .grant = .service, .setting_read = true },
        .policy_publication_status => .{ .access = .read, .grant = .service },
        .quepaxa_replica_admission => .{ .access = .read, .grant = .service },
        .policy_publication_work => .{ .access = .read, .grant = .service, .setting_read = true },
        .policy_publication_begin => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .row_policy },
        .policy_definition_read => .{ .access = .read, .grant = .admin },
        .policy_definition_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .row_policy },
        .policy_publication_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .row_policy },
        .scope_retirement_prepare => .{ .access = .read, .grant = .admin, .setting_read = true },
        .scope_retirement_work => .{ .access = .read, .grant = .admin, .setting_read = true },
        .restore_coordinator_read => .{ .access = .read, .grant = .admin },
        .restore_coordinator_progress => .{ .access = .read, .grant = .admin },
        .restore_coordinator_receipt => .{ .access = .read, .grant = .admin },
        .restore_coordinator_apply => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .restore_control },
        .restore_coordinator_ack => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .restore_control, .projection = .independent },
        .restore_worker_apply => .{ .access = .mutation, .grant = .admin, .submission = .handler, .protocol = .assigned_restore_worker },
        .backup_cohort_read => .{ .access = .read, .grant = .admin },
        .backup_cohort_first => .{ .access = .read, .grant = .admin },
        .backup_cohort_write => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .restore_control, .projection = .independent },
        .store_report_basis => .{ .access = .read, .grant = .admin, .setting_read = true },
        .sql_relation_boot_read => .{ .access = .read, .grant = .admin, .setting_read = true, .retry = .conditional, .decoder = .relation_persistence },
        .sql_relation_lifetime_page => .{ .access = .read, .grant = .admin, .setting_read = true, .retry = .conditional, .decoder = .relation_persistence },
        .sql_relation_boot_submit => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .relation_persistence, .projection = .relation_boot },
        .scope_retirement_manifest => .{ .access = .read, .grant = .admin, .setting_read = true },
        .scope_retirement_submit => .{ .access = .mutation, .grant = .admin, .setting_read = true, .submission = .handler, .retry = .conditional, .decoder = .scope_retirement },
        .scope_retirement_observation => .{ .access = .read, .grant = .admin, .setting_read = true },
        .table_retirement_prepare => .{ .access = .read, .grant = .admin, .setting_read = true },
        .table_retirement_submit => .{ .access = .mutation, .grant = .admin, .setting_read = true, .submission = .handler, .retry = .conditional, .decoder = .table_retirement },
        .table_retirement_receipt => .{ .access = .read, .grant = .admin, .setting_read = true },
        .table_retirement_queue => .{ .access = .read, .grant = .admin, .setting_read = true },
        .table_retirement_effects => .{ .access = .read, .grant = .admin, .setting_read = true },
        .table_retirement_owner_work => .{ .access = .read, .grant = .admin, .setting_read = true },
        .fk_generation_publication_begin => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .fk_generation_publication_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_completion_ready => .{ .access = .read, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .publication_completion },
        .sql_completion_reference => .{ .access = .read, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .publication_completion },
        .sql_completion_reference_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .publication_completion },
        .fk_publication_completion => .{ .access = .read, .grant = .service, .setting_read = true, .decoder = .publication_completion },
        .fk_generation_publication_status => .{ .access = .read, .grant = .service, .setting_read = true },
        .fk_generation_publication_work => .{ .access = .read, .grant = .service, .setting_read = true },
        .fk_generation_publication_decision => .{ .access = .read, .grant = .service, .setting_read = true },
        .fk_generation_publication_source_decision => .{ .access = .read, .grant = .service, .setting_read = true },
        .relational_index_status => .{ .access = .read, .grant = .admin },
        .relational_index_prepare => .{ .access = .read, .grant = .admin, .retry = .conditional, .decoder = .relational_index },
        .relational_index_begin => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .relational_index },
        .relational_index_admission_status => .{ .access = .read, .grant = .service, .setting_read = true },
        .relational_index_owner_decision => .{ .access = .read, .grant = .service, .setting_read = true },
        .relational_index_owner_ack => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index },
        .relational_index_owner_ack_status => .{ .access = .read, .grant = .service, .setting_read = true },
        .relational_index_publish_decide => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index },
        .relational_index_publish_status => .{ .access = .read, .grant = .service, .setting_read = true },
        .relational_index_cancel => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index },
        .relational_index_cancel_status => .{ .access = .read, .grant = .service, .setting_read = true },
        .relational_index_source_accept => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index, .projection = .independent },
        .relational_index_source_accept_status => .{ .access = .read, .grant = .service, .setting_read = true },
        .relational_index_source_complete => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index, .projection = .independent },
        .query_population_job => .{ .access = .population_job, .grant = .admin, .setting_read = true, .submission = .handler, .retry = .coordinator },
        .query_population_prepare => .{ .access = .read, .grant = .admin, .setting_read = true, .retry = .coordinator },
        .fk_initial_create_prepare => .{ .access = .read, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .foreign_key },
        .constraint_name_prepare => .{ .access = .read, .grant = .admin },
        .constraint_name_check => .{ .access = .read, .grant = .admin },
        .fk_initial_child_decision => .{ .access = .read, .grant = .service, .setting_read = true },
        .fk_initial_create_begin => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .fk_initial_create_mutate => .{ .access = .mutation, .grant = .admin, .retry = .coordinator },
        .fk_initial_create_status => .{ .access = .read, .grant = .service, .setting_read = true },
        .fk_generation_table_locked => .{ .access = .read, .grant = .service, .setting_read = true },
        .fk_initial_create_work => .{ .access = .read, .grant = .service, .setting_read = true },
        .fk_initial_parent_decision => .{ .access = .read, .grant = .service, .setting_read = true },
        .fk_initial_retirement_page => .{ .access = .read, .grant = .service },
        .store_root_enroll => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .store_root },
        .managed_table_file => .{ .access = .mutation, .grant = .file, .submission = .file, .retry = .conditional, .projection = .independent },
        .advance_managed_table => .{ .access = .mutation, .grant = .admin, .retry = .coordinator },
        .reserve_managed_cohort_files => .{ .access = .mutation, .grant = .admin, .retry = .coordinator },
        .managed_file_offer_assignment => .{ .access = .read, .grant = .service },
        .assemble_managed_replica_cohort => .{ .access = .mutation, .grant = .admin, .retry = .coordinator },
        .managed_cohort_attestation_scope => .{ .access = .read, .grant = .service },
        .native_primary_preparation_cut => .{ .access = .read, .grant = .service },
        .native_primary_writer_cut => .{ .access = .read, .grant = .service },
        .native_primary_writer_resume_cut => .{ .access = .read, .grant = .service },
        .native_primary_reclaim_cut => .{ .access = .read, .grant = .service },
        .native_primary_canceled_restore_reclaim_cut => .{ .access = .read, .grant = .service },
        .prepare_native_primary_mounts => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .publish_native_primary_routes => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .advance_native_canceled_restore_range => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .confirm_native_canceled_restore_drained_voter => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .confirm_native_restore_range => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .publish_native_restore_table => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .observe_native_restore_publication => .{ .access = .read, .grant = .admin },
        .native_primary_point_route => .{ .access = .read, .grant = .service },
        .native_primary_backup_route => .{ .access = .read, .grant = .service },
        .native_primary_backup_plan => .{ .access = .read, .grant = .service },
        .native_primary_restore_route => .{ .access = .read, .grant = .admin },
        .native_primary_drop_target => .{ .access = .read, .grant = .service },
        .begin_native_primary_retirement => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .native_primary_retirement_route => .{ .access = .read, .grant = .service },
        .native_primary_canceled_restore_range => .{ .access = .read, .grant = .service },
        .native_primary_canceled_restore_mount => .{ .access = .read, .grant = .service },
        .native_primary_drain_scope => .{ .access = .read, .grant = .service },
        .verify_native_primary_retirement_support => .{ .access = .read, .grant = .service },
        .fence_native_primary_range => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .advance_native_primary_retirement => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .drain_native_primary_table => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .release_native_primary_name => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .drop_native_primary_table => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .prepare_native_primary_create => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .managed_file_provision_ticket => .{ .access = .read, .grant = .service },
        .managed_file_work_page => .{ .access = .read, .grant = .service },
        .managed_table_readiness => .{ .access = .read, .grant = .admin },
        .managed_table_enrollment_status => .{ .access = .read, .grant = .admin },
        .managed_table_point_route => .{ .access = .read, .grant = .admin },
        .managed_table_range_plan => .{ .access = .read, .grant = .admin },
        .seal_managed_table => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .publish_managed_table => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .advance_managed_table_grants => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .reserve_managed_table => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .admit_managed_replica_cohort => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .store_root_enrollment_status => .{ .access = .read, .grant = .admin },
        .store_root_pq_pins => .{ .access = .read, .grant = .admin },
        .managed_checkpoint_authority => .{ .access = .read, .grant = .admin },
        .start_managed_checkpoint_policy => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .activate_managed_checkpoint_policy => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .native_raft_return_cutover => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .native_return },
        .reserve_quepaxa_successor => .{ .access = .mutation, .grant = .admin, .protocol = .voter_reconfiguration },
        .quepaxa_replacement_candidate => .{ .access = .read, .grant = .admin, .protocol = .voter_reconfiguration },
        .quepaxa_successor_plan => .{ .access = .read, .grant = .admin, .protocol = .voter_reconfiguration },
        .record_quepaxa_successor_readiness => .{ .access = .mutation, .grant = .admin, .protocol = .voter_reconfiguration },
        .quepaxa_successor_ready_cut => .{ .access = .read, .grant = .admin, .protocol = .voter_reconfiguration },
        .activate_quepaxa_successor => .{ .access = .mutation, .grant = .admin, .protocol = .voter_reconfiguration },
        .fk_initial_retirement_signed_page => .{ .access = .read, .grant = .service },
        .fk_initial_retirement_ack => .{ .access = .mutation, .grant = .service, .retry = .conditional },
        .setting_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .list_tables => .{ .access = .read, .grant = .service },
        .published_table_listing => .{ .access = .read, .grant = .service },
        .export_snapshot => .{ .access = .read, .grant = .service },
        .read => .{ .access = .read, .grant = .service },
        .graph_authority => .{ .access = .read, .grant = .service },
        .snapshot => .{ .access = .read, .grant = .service },
        .resolve => .{ .access = .read, .grant = .service },
        .resolve_many => .{ .access = .read, .grant = .principal },
        .sql_view_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .view },
        .sql_prepared_read => .{ .access = .read, .grant = .admin },
        .transaction_session_read => .{ .access = .read, .grant = .admin, .protocol = .replicated_session_journal },
        .transaction_session_compare => .{ .access = .mutation, .grant = .admin, .submission = .handler, .protocol = .replicated_session_journal, .projection = .independent },
        .sql_lock_read => .{ .access = .read, .grant = .admin, .retry = .contended, .decoder = .sql_lock },
        .sql_lock_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .contended, .decoder = .sql_lock, .projection = .independent },
        .sql_lock_outcome => .{ .access = .read, .grant = .admin },
        .sql_prepared_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .projection = .independent },
        .sql_restore_progress => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .sql_restore_reserve => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .sql_prepared_outcome => .{ .access = .read, .grant = .admin },
        .sql_authorization_read => .{ .access = .read, .grant = .admin },
        .sql_authorization_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_authorization_outcome => .{ .access = .read, .grant = .admin },
        .sql_index_annotations => .{ .access = .read, .grant = .admin },
        .sql_collation_snapshot => .{ .access = .read, .grant = .admin },
        .sql_type_snapshot => .{ .access = .read, .grant = .admin },
        .sql_type_bindings => .{ .access = .read, .grant = .admin },
        .sql_type_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .sql_type_outcome => .{ .access = .read, .grant = .admin },
        .sql_cast_snapshot => .{ .access = .read, .grant = .admin, .snapshot_capability = true },
        .sql_cast_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_cast_outcome => .{ .access = .read, .grant = .admin },
        .sql_routine_snapshot => .{ .access = .read, .grant = .admin, .snapshot_capability = true },
        .sql_publication_capture_work => .{ .access = .read, .grant = .admin, .setting_read = true },
        .sql_publication_advance => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .projection = .publication, .assigned_publication = true },
        .sql_publication_slot_control => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .projection = .independent },
        .sql_publication_collection_ack => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .projection = .independent, .assigned_publication = true },
        .sql_catalog_prepare => .{ .access = .read, .grant = .admin, .retry = .conditional },
        .sql_catalog_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .sql_catalog },
        .sql_catalog_outcome => .{ .access = .read, .grant = .admin },
        .sql_native_index_prepare => .{ .access = .read, .grant = .admin },
        .sql_native_index_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_native_index_outcome => .{ .access = .read, .grant = .admin },
        .sql_extension_snapshot => .{ .access = .read, .grant = .admin, .retry = .conditional },
        .sql_extension_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_extension_outcome => .{ .access = .read, .grant = .admin },
        .sql_routine_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_routine_outcome => .{ .access = .read, .grant = .admin },
        .sql_sequence_admission_head => .{ .access = .read, .grant = .admin },
        .sql_column_sequence_handoffs => .{ .access = .read, .grant = .admin },
        .sql_sequence_prepare => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_sequence_snapshot => .{ .access = .read, .grant = .admin },
        .sql_sequence_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_sequence_outcome => .{ .access = .read, .grant = .admin },
        .sql_sequence_counter_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .projection = .independent },
        .sql_sequence_counter_outcome => .{ .access = .read, .grant = .admin },
        .relation_replace => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .relation_schema_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .relation_description_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .query_definition => .{ .access = .read, .grant = .service },
        .table_record_read => .{ .access = .read, .grant = .service },
        .native_memory_create => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .mutate => .{ .access = .mutation, .grant = .mutation, .submission = .handler, .retry = .conditional, .decoder = .catalog_definition },
        .table_status => .{ .access = .read, .grant = .service },
        .write_validation => .{ .access = .read, .grant = .service },
        .write_validation_revision => .{ .access = .read, .grant = .service },
        .resolver_catalog_read => .{ .access = .read, .grant = .service },
        .lake_source_owner_read => .{ .access = .read, .grant = .service, .setting_read = true },
        .schema_validation_owner_read => .{ .access = .read, .grant = .service, .setting_read = true },
        .schema_validation_discover => .{ .access = .read, .grant = .service, .setting_read = true },
        .schema_validation_work => .{ .access = .read, .grant = .service, .setting_read = true },
        .schema_validation_prepare => .{ .access = .read, .grant = .admin },
        .schema_validation_receipt_read => .{ .access = .read, .grant = .service, .setting_read = true },
        .schema_validation_status => .{ .access = .read, .grant = .admin },
        .schema_validation_submit => .{ .access = .mutation, .grant = .admission, .setting_read = true, .submission = .handler, .retry = .conditional, .decoder = .schema_validation },
        .sql_graph_preparation_read => .{ .access = .read, .grant = .admin, .setting_read = true },
        .sql_graph_preparation_admit => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .projection = .independent },
        .sql_graph_preparation_outcome => .{ .access = .read, .grant = .admin, .setting_read = true },
        .sql_trigger_snapshot => .{ .access = .read, .grant = .admin },
        .managed_raft_bootstrap_ticket => .{ .access = .read, .grant = .service },
        .native_memory_drop => .{ .access = .native_drop, .grant = .admin, .submission = .handler, .retry = .conditional },
    };
}

pub fn administrativeGrant(call: Call) bool {
    return switch (definition(std.meta.activeTag(call)).grant) {
        .admin => true,
        .service => false,
        .file => call.managed_table_file.requiresAdmin(),
        .principal => call.resolve_many.sql_principal != null,
        .owner => call.sql_snapshot_cohort.owner != null,
        .mutation => call.mutate.mutation.action == .comment or call.mutate.mutation.sql_owner != null or call.mutate.mutation.sql_temporary_owner != null,
        .admission => @import("../metadata/schema_validation/ledger.zig").requiresAdmissionAuthority(call.schema_validation_submit),
    };
}

pub fn settingReadGrant(call: Call) bool {
    const policy = definition(std.meta.activeTag(call));
    // The principal-independent policy stamp only needs service auth.
    return policy.setting_read or (policy.grant == .owner and call.sql_snapshot_cohort.owner != null);
}

pub fn mutation(call: Call) bool {
    return switch (definition(std.meta.activeTag(call)).access) {
        .read => false,
        .mutation => true,
        .native_drop => !call.native_memory_drop.prepare,
        .population_job => call.query_population_job.isMutation(),
    };
}

pub fn handlerTracksSubmission(call: Call) bool {
    return switch (definition(std.meta.activeTag(call)).submission) {
        .handler => true,
        .transport => false,
        .file => !call.managed_table_file.requiresAdmin(),
    };
}

/// Invalidate eagerly even after a lost reply. Only journals that cannot
/// change visible definitions are allowed to retain a cached projection.
pub fn invalidatesProjection(a: std.mem.Allocator, call: Call) bool {
    return switch (definition(std.meta.activeTag(call)).projection) {
        .invalidate => true,
        .independent => false,
        .publication => call.sql_publication_advance.action == .publish or call.sql_publication_advance.action == .cancel,
        .relation_boot => report: {
            var parsed = @import("../metadata/sql/relation_lifecycle/boot_wire.zig").Request.parse(a, call.sql_relation_boot_submit) catch break :report true;
            defer parsed.deinit();
            break :report parsed.value.command != .group_report;
        },
    };
}

test "every catalog operation declares its authority, execution and retry boundary" {
    @setEvalBranchQuota(80_000);
    inline for (@typeInfo(Call).@"union".field_names) |name| {
        const tag = @field(Tag, name);
        const contract = definition(tag);
        if (contract.protocol != .application) {
            try std.testing.expectEqual(.admin, contract.grant);
            try std.testing.expectEqual(.never, contract.retry);
        }
        if (contract.assigned_publication) {
            try std.testing.expectEqual(.admin, contract.grant);
            try std.testing.expectEqual(.mutation, contract.access);
        }
        if (contract.access == .mutation and contract.protocol == .application)
            try std.testing.expect(contract.retry != .never);
    }
}
