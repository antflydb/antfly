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
const Context = @import("antfly_local_sources").api_operation.RequestContext;

pub const ProtocolRequirement = enum {
    application,
    voter_reconfiguration,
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

/// Some internal calls must always carry a verified service token, including
/// when legacy requests without service credentials are otherwise allowed.
pub const ServiceToken = enum {
    inherited,
    preparation,
    primary,
    file_enrollment,
    admission,
    policy_status,

    pub fn rejection(self: ServiceToken) ?[]const u8 {
        return switch (self) {
            .inherited => null,
            .preparation => "native primary preparation requires an authenticated service",
            .primary => "native primary metadata requires an authenticated service",
            .file_enrollment => "managed table file enrollment requires an authenticated service",
            .admission => "replica admission requires an authenticated service",
            .policy_status => "policy publication status requires an authenticated service",
        };
    }
};

pub const Authority = enum {
    none,
    row_policy,
    foreign_key,
    relational_index,
    schema_validation,
    memory,
    publication,
};

pub const Wire = enum { catalog, schema_validation, table_retirement, scope_retirement, population_job, store_bound };

pub const Retry = enum {
    never,
    conditional,
    contended,
    coordinator,

    /// Only the holder of the original precondition can retry a rejected
    /// command. A workflow coordinator must first recover its durable step.
    /// This says nothing about ambiguous submissions or unread replies.
    pub fn permitsConditionalReplay(self: Retry) bool {
        return switch (self) {
            .conditional, .contended => true,
            .never, .coordinator => false,
        };
    }
};

pub const Policy = struct {
    wire: Wire = .catalog,
    route: enum { forwardable, assigned_worker } = .forwardable,
    pre_admission: enum { propagate, not_applied } = .propagate,
    read_strategy: enum { ordinary, short_probe, relation_boot, lock, writer_resume, successor_ready, successor_plan, write_preparation, write_validation } = .ordinary,

    // An exact receipt can be served at any linearizable cut. Ordinary
    // operations additionally require a host able to accept proposals.
    consistency: enum { authoritative, linearizable_receipt } = .authoritative,
    // Resolver mutations must return the same identity headers as reads.
    mutation_identity: bool = false,
    token: ServiceToken = .inherited,
    authority: enum {
        none,
        row_policy,
        foreign_key,
        relational_index,
        schema_validation,
        memory,
        publication,
        resolution_policy,
        enable_policy,
        lock_discovery,
        sequence_retirement,
    } = .none,

    // A read observes the certified projection. A mutation additionally
    // validates its preconditions at admission. Preparations may advance
    // decoder readiness even when the user request is read-only.
    access: enum { read, mutation, native_drop, population_job },
    grant: enum { service, admin, file, principal, owner, mutation, admission },
    setting_read: bool = false,
    snapshot_capability: bool = false,
    submission: enum { transport, handler, file } = .transport,
    retry: Retry = .never,
    decoder: Decoder = .transition,
    protocol: ProtocolRequirement = .application,
    projection: enum { invalidate, independent, publication, relation_boot } = .invalidate,
    // Internal worker sources are intentionally narrower than a service
    // principal. Keep their permission with the operation it authorizes.
    worker: enum { none, maintenance, index, publication } = .none,
    // Restore RPCs carry an explicit assignment. Other workers take it
    // from the internal request context and cannot create an assignment.
    assignment: enum { none, publication, restore } = .none,

    /// The remote catalog carries an authenticated command, but never
    /// delegates the local maintenance pass that captured metadata_work.
    pub fn requiresLocalAssignment(self: Policy) bool {
        return switch (self.assignment) {
            .none, .restore => false,
            .publication => true,
        };
    }
};

pub fn definition(tag: Tag) Policy {
    return switch (tag) {
        .sql_population_lineage => .{ .access = .read, .grant = .admin, .setting_read = true },
        .sql_snapshot_cohort => .{ .access = .read, .grant = .owner },
        .resolver_authority_mutate => .{ .access = .mutation, .grant = .service, .submission = .handler, .retry = .conditional, .mutation_identity = true },
        .shuffle_join_lease_read => .{ .access = .read, .grant = .service },
        // A shuffle lease is a finalizer preference, not a publication fence.
        // An uncertain update may not be replayed over a later assignment.
        .shuffle_join_lease_upsert, .shuffle_join_lease_remove => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .projection = .independent },
        .lake_index_lifecycle_read => .{ .access = .read, .grant = .service, .setting_read = true },
        .lake_index_lifecycle_work => .{ .access = .read, .grant = .service, .setting_read = true },
        .lake_index_lifecycle_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .projection = .independent },
        .setting_snapshot => .{ .access = .read, .grant = .service, .setting_read = true },
        .policy_snapshot => .{ .access = .read, .grant = .service, .setting_read = true },
        .policy_install_snapshot => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .row_policy },
        .policy_publication_status => .{ .access = .read, .grant = .service, .token = .policy_status, .authority = .row_policy },
        .quepaxa_replica_admission => .{ .access = .read, .grant = .service, .token = .admission },
        .policy_publication_work => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .row_policy },
        .policy_publication_begin => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .row_policy, .authority = .row_policy },
        .policy_definition_read => .{ .access = .read, .grant = .admin },
        .policy_definition_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .row_policy, .authority = .enable_policy },
        .policy_publication_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .row_policy, .authority = .row_policy },
        .scope_retirement_prepare => .{ .access = .read, .grant = .admin, .setting_read = true, .worker = .maintenance, .authority = .schema_validation },
        .scope_retirement_work => .{ .access = .read, .grant = .admin, .setting_read = true, .worker = .maintenance, .authority = .schema_validation },
        .restore_coordinator_read => .{ .access = .read, .grant = .admin },
        .restore_coordinator_progress => .{ .access = .read, .grant = .admin },
        .restore_coordinator_receipt => .{ .access = .read, .grant = .admin },
        .restore_coordinator_apply => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .restore_control },
        .restore_coordinator_ack => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .restore_control, .projection = .independent },
        .restore_worker_apply => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .restore_control, .assignment = .restore },
        .backup_cohort_read => .{ .read_strategy = .short_probe, .access = .read, .grant = .admin },
        .backup_cohort_first => .{ .access = .read, .grant = .admin },
        .backup_cohort_write => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .restore_control, .projection = .independent },
        .store_report_basis => .{ .access = .read, .grant = .admin, .setting_read = true },
        .sql_relation_boot_read => .{ .read_strategy = .relation_boot, .access = .read, .grant = .admin, .setting_read = true, .retry = .conditional, .decoder = .relation_persistence, .worker = .maintenance },
        .sql_relation_lifetime_page => .{ .access = .read, .grant = .admin, .setting_read = true, .retry = .conditional, .decoder = .relation_persistence },
        .sql_relation_boot_submit => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .decoder = .relation_persistence, .projection = .relation_boot },
        .scope_retirement_manifest => .{ .access = .read, .grant = .admin, .setting_read = true, .worker = .maintenance, .authority = .schema_validation },
        .scope_retirement_submit => .{ .wire = .scope_retirement, .access = .mutation, .grant = .admin, .setting_read = true, .submission = .handler, .retry = .conditional, .decoder = .scope_retirement, .worker = .maintenance, .authority = .schema_validation },
        .scope_retirement_observation => .{ .access = .read, .grant = .admin, .setting_read = true, .worker = .maintenance, .authority = .schema_validation },
        .table_retirement_prepare => .{ .access = .read, .grant = .admin, .setting_read = true },
        .table_retirement_submit => .{ .wire = .table_retirement, .access = .mutation, .grant = .admin, .setting_read = true, .submission = .handler, .retry = .conditional, .decoder = .table_retirement, .worker = .maintenance, .authority = .schema_validation },
        .table_retirement_receipt => .{ .read_strategy = .short_probe, .access = .read, .grant = .admin, .setting_read = true, .worker = .maintenance, .authority = .schema_validation },
        .table_retirement_queue => .{ .access = .read, .grant = .admin, .setting_read = true, .authority = .schema_validation },
        .table_retirement_effects => .{ .read_strategy = .short_probe, .access = .read, .grant = .admin, .setting_read = true, .authority = .schema_validation },
        .table_retirement_owner_work => .{ .read_strategy = .short_probe, .access = .read, .grant = .admin, .setting_read = true, .worker = .maintenance, .authority = .schema_validation },
        .fk_generation_publication_begin => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .authority = .foreign_key },
        .fk_generation_publication_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .authority = .foreign_key },
        .sql_completion_ready => .{ .access = .read, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .publication_completion, .authority = .foreign_key },
        .sql_completion_reference => .{ .access = .read, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .publication_completion, .authority = .foreign_key },
        .sql_completion_reference_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .publication_completion, .authority = .foreign_key },
        .fk_publication_completion => .{ .access = .read, .grant = .service, .setting_read = true, .decoder = .publication_completion, .authority = .foreign_key },
        .fk_generation_publication_status => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .fk_generation_publication_work => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .fk_generation_publication_decision => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .fk_generation_publication_source_decision => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .relational_index_status => .{ .access = .read, .grant = .admin, .authority = .relational_index },
        .relational_index_prepare => .{ .access = .read, .grant = .admin, .retry = .conditional, .decoder = .relational_index, .authority = .relational_index },
        .relational_index_begin => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .relational_index, .authority = .relational_index },
        .relational_index_admission_status => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .relational_index },
        .relational_index_owner_decision => .{ .access = .read, .grant = .service, .setting_read = true, .worker = .index, .authority = .relational_index },
        .relational_index_owner_ack => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index, .worker = .index, .authority = .relational_index },
        .relational_index_owner_ack_status => .{ .access = .read, .grant = .service, .setting_read = true, .worker = .index, .authority = .relational_index },
        .relational_index_publish_decide => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index, .worker = .index, .authority = .relational_index },
        .relational_index_publish_status => .{ .access = .read, .grant = .service, .setting_read = true, .worker = .index, .authority = .relational_index },
        .relational_index_cancel => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index, .worker = .index, .authority = .relational_index },
        .relational_index_cancel_status => .{ .access = .read, .grant = .service, .setting_read = true, .worker = .index, .authority = .relational_index },
        .relational_index_source_accept => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index, .projection = .independent, .worker = .index, .authority = .relational_index },
        .relational_index_source_accept_status => .{ .access = .read, .grant = .service, .setting_read = true, .worker = .index, .authority = .relational_index },
        .relational_index_source_complete => .{ .access = .mutation, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .relational_index, .projection = .independent, .worker = .index, .authority = .relational_index },
        .query_population_job => .{ .wire = .population_job, .route = .assigned_worker, .access = .population_job, .grant = .admin, .setting_read = true, .submission = .handler, .retry = .coordinator },
        .query_population_prepare => .{ .access = .read, .grant = .admin, .setting_read = true, .retry = .coordinator },
        .fk_initial_create_prepare => .{ .access = .read, .grant = .service, .setting_read = true, .retry = .conditional, .decoder = .foreign_key, .authority = .foreign_key },
        .constraint_name_prepare => .{ .access = .read, .grant = .admin },
        .constraint_name_check => .{ .access = .read, .grant = .admin },
        .fk_initial_child_decision => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .fk_initial_create_begin => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator, .authority = .foreign_key },
        .fk_initial_create_mutate => .{ .access = .mutation, .grant = .admin, .retry = .coordinator, .authority = .foreign_key },
        .fk_initial_create_status => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .fk_generation_table_locked => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .fk_initial_create_work => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .fk_initial_parent_decision => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .foreign_key },
        .fk_initial_retirement_page => .{ .wire = .store_bound, .access = .read, .grant = .service },
        // Decoder activation is independent of this enrollment. Advertise
        // non-admission only until the root transition itself can be submitted.
        .store_root_enroll => .{ .access = .mutation, .grant = .admin, .submission = .handler, .pre_admission = .not_applied, .retry = .conditional, .decoder = .store_root },
        .managed_table_file => .{ .access = .mutation, .grant = .file, .submission = .file, .retry = .conditional, .projection = .independent, .token = .file_enrollment },
        .advance_managed_table => .{ .access = .mutation, .grant = .admin, .retry = .coordinator },
        .reserve_managed_cohort_files => .{ .access = .mutation, .grant = .admin, .retry = .coordinator },
        .managed_file_offer_assignment => .{ .access = .read, .grant = .service, .token = .file_enrollment },
        .assemble_managed_replica_cohort => .{ .access = .mutation, .grant = .admin, .retry = .coordinator },
        .managed_cohort_attestation_scope => .{ .access = .read, .grant = .service, .token = .file_enrollment },
        .native_primary_preparation_cut => .{ .access = .read, .grant = .service, .token = .preparation },
        .native_primary_writer_cut => .{ .access = .read, .grant = .service, .token = .preparation },
        .native_primary_writer_resume_cut => .{ .read_strategy = .writer_resume, .access = .read, .grant = .service, .token = .preparation },
        .native_primary_reclaim_cut => .{ .access = .read, .grant = .service, .token = .primary },
        .native_primary_canceled_restore_reclaim_cut => .{ .access = .read, .grant = .service, .token = .primary },
        .prepare_native_primary_mounts => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .publish_native_primary_routes => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .advance_native_canceled_restore_range => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator, .token = .primary },
        .confirm_native_canceled_restore_drained_voter => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .token = .primary },
        .confirm_native_restore_range => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .publish_native_restore_table => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .observe_native_restore_publication => .{ .access = .read, .grant = .admin },
        .native_primary_point_route => .{ .access = .read, .grant = .service, .token = .primary },
        .native_primary_backup_route => .{ .access = .read, .grant = .service, .token = .primary },
        .native_primary_backup_plan => .{ .access = .read, .grant = .service, .token = .primary },
        .native_primary_restore_route => .{ .access = .read, .grant = .admin },
        .native_primary_drop_target => .{ .access = .read, .grant = .service },
        .begin_native_primary_retirement => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .native_primary_retirement_route => .{ .access = .read, .grant = .service, .token = .primary },
        .native_primary_canceled_restore_range => .{ .access = .read, .grant = .service, .token = .primary },
        .native_primary_canceled_restore_mount => .{ .access = .read, .grant = .service, .token = .preparation },
        .native_primary_drain_scope => .{ .access = .read, .grant = .service, .token = .primary },
        .verify_native_primary_retirement_support => .{ .access = .read, .grant = .service, .token = .primary },
        .fence_native_primary_range => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .advance_native_primary_retirement => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .drain_native_primary_table => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .release_native_primary_name => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .drop_native_primary_table => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .prepare_native_primary_create => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .managed_file_provision_ticket => .{ .access = .read, .grant = .service, .token = .file_enrollment },
        .managed_file_work_page => .{ .access = .read, .grant = .service, .token = .file_enrollment },
        .managed_table_readiness => .{ .access = .read, .grant = .admin },
        .managed_table_enrollment_status => .{ .access = .read, .grant = .admin },
        .managed_table_point_route => .{ .access = .read, .grant = .admin },
        .managed_table_range_plan => .{ .access = .read, .grant = .admin },
        .seal_managed_table => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .publish_managed_table => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .advance_managed_table_grants => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .reserve_managed_table => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .admit_managed_replica_cohort => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .store_root_enrollment_status => .{ .access = .read, .grant = .admin, .consistency = .linearizable_receipt },
        .store_root_pq_pins => .{ .access = .read, .grant = .admin },
        .managed_checkpoint_authority => .{ .access = .read, .grant = .admin },
        .start_managed_checkpoint_policy => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .coordinator },
        .change_managed_checkpoint => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .activate_managed_checkpoint_policy => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .native_raft_return_cutover => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .native_return },
        .reserve_quepaxa_successor => .{ .access = .mutation, .grant = .admin, .protocol = .voter_reconfiguration },
        .quepaxa_replacement_candidate => .{ .access = .read, .grant = .admin, .protocol = .voter_reconfiguration },
        .quepaxa_successor_plan => .{ .read_strategy = .successor_plan, .access = .read, .grant = .admin, .protocol = .voter_reconfiguration },
        .record_quepaxa_successor_readiness => .{ .access = .mutation, .grant = .admin, .protocol = .voter_reconfiguration },
        .quepaxa_successor_ready_cut => .{ .read_strategy = .successor_ready, .access = .read, .grant = .admin, .protocol = .voter_reconfiguration },
        .activate_quepaxa_successor => .{ .access = .mutation, .grant = .admin, .protocol = .voter_reconfiguration },
        .fk_initial_retirement_signed_page => .{ .access = .read, .grant = .service },
        .fk_initial_retirement_ack => .{ .access = .mutation, .grant = .service, .retry = .conditional },
        .setting_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .list_tables => .{ .access = .read, .grant = .service },
        .published_table_listing => .{ .access = .read, .grant = .service, .token = .primary },
        .export_snapshot => .{ .access = .read, .grant = .service },
        .read => .{ .access = .read, .grant = .service },
        .graph_authority => .{ .access = .read, .grant = .service },
        .snapshot => .{ .access = .read, .grant = .service },
        .resolve => .{ .read_strategy = .short_probe, .access = .read, .grant = .service },
        .resolve_many => .{ .read_strategy = .write_preparation, .access = .read, .grant = .principal, .authority = .resolution_policy },
        .sql_view_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .decoder = .view },
        .sql_prepared_read => .{ .access = .read, .grant = .admin },
        .transaction_session_read => .{ .access = .read, .grant = .admin, .protocol = .replicated_session_journal },
        .transaction_session_compare => .{ .access = .mutation, .grant = .admin, .submission = .handler, .protocol = .replicated_session_journal, .projection = .independent },
        .sql_lock_read => .{ .read_strategy = .lock, .access = .read, .grant = .admin, .retry = .contended, .decoder = .sql_lock, .worker = .maintenance, .authority = .lock_discovery },
        .sql_lock_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .contended, .decoder = .sql_lock, .projection = .independent, .worker = .maintenance },
        .sql_lock_outcome => .{ .access = .read, .grant = .admin },
        .sql_prepared_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .projection = .independent },
        .sql_restore_progress => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .sql_restore_reserve => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .sql_prepared_outcome => .{ .access = .read, .grant = .admin },
        .sql_authorization_read => .{ .access = .read, .grant = .admin },
        .sql_authorization_outcome => .{ .access = .read, .grant = .admin },
        .sql_index_annotations => .{ .access = .read, .grant = .admin },
        .sql_collation_snapshot => .{ .access = .read, .grant = .admin },
        .sql_type_snapshot => .{ .access = .read, .grant = .admin },
        .sql_type_bindings => .{ .access = .read, .grant = .admin },
        // These journaled DDL handlers observe submission at the proposal.
        // A failed decoder check or authority lookup can precede that point.
        .sql_catalog_mutate,
        .sql_type_mutate,
        .sql_authorization_mutate,
        .sql_cast_mutate,
        .sql_routine_mutate,
        .sql_native_index_mutate,
        .sql_extension_mutate,
        .sql_sequence_mutate,
        => .{
            .access = .mutation,
            .grant = .admin,
            .submission = .handler,
            .pre_admission = .not_applied,
            .decoder = if (tag == .sql_catalog_mutate) .sql_catalog else .transition,
            .retry = .conditional,
        },
        .sql_type_outcome => .{ .access = .read, .grant = .admin },
        .sql_cast_snapshot => .{ .access = .read, .grant = .admin, .snapshot_capability = true },
        .sql_cast_outcome => .{ .access = .read, .grant = .admin },
        .sql_routine_snapshot => .{ .access = .read, .grant = .admin, .snapshot_capability = true },
        .sql_publication_capture_work => .{ .access = .read, .grant = .admin, .setting_read = true, .worker = .publication, .authority = .publication },
        .sql_publication_advance => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .projection = .publication, .assignment = .publication, .worker = .publication, .authority = .publication },
        .sql_publication_slot_control => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .projection = .independent, .authority = .publication },
        .sql_publication_collection_ack => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .projection = .independent, .assignment = .publication, .worker = .publication, .authority = .publication },
        .sql_catalog_prepare => .{ .access = .read, .grant = .admin, .retry = .conditional },
        .sql_catalog_outcome => .{ .access = .read, .grant = .admin, .consistency = .linearizable_receipt },
        .sql_native_index_prepare => .{ .access = .read, .grant = .admin },
        .sql_native_index_outcome => .{ .access = .read, .grant = .admin },
        .sql_extension_snapshot => .{ .access = .read, .grant = .admin, .retry = .conditional },
        .sql_extension_outcome => .{ .access = .read, .grant = .admin },
        .sql_routine_outcome => .{ .access = .read, .grant = .admin },
        .sql_sequence_admission_head => .{ .access = .read, .grant = .admin },
        .sql_column_sequence_handoffs => .{ .access = .read, .grant = .admin },
        .sql_sequence_prepare => .{ .access = .mutation, .grant = .admin, .retry = .conditional },
        .sql_sequence_snapshot => .{ .access = .read, .grant = .admin, .authority = .sequence_retirement },
        .sql_sequence_outcome => .{ .access = .read, .grant = .admin },
        .sql_sequence_counter_mutate => .{ .access = .mutation, .grant = .admin, .retry = .conditional, .projection = .independent },
        .sql_sequence_counter_outcome => .{ .access = .read, .grant = .admin },
        .relation_replace => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .relation_schema_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .relation_description_mutate => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional },
        .query_definition => .{ .access = .read, .grant = .service },
        .table_record_read => .{ .access = .read, .grant = .service },
        .native_memory_create => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .authority = .memory },
        .mutate => .{ .access = .mutation, .grant = .mutation, .submission = .handler, .retry = .conditional, .decoder = .catalog_definition },
        .table_status => .{ .access = .read, .grant = .service },
        .write_validation => .{ .read_strategy = .write_validation, .access = .read, .grant = .service },
        .write_validation_revision => .{ .access = .read, .grant = .service },
        .resolver_catalog_read => .{ .access = .read, .grant = .service },
        .lake_source_owner_read => .{ .access = .read, .grant = .service, .setting_read = true },
        .schema_validation_owner_read => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .schema_validation },
        .schema_validation_discover => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .schema_validation },
        .schema_validation_work => .{ .access = .read, .grant = .service, .setting_read = true, .worker = .maintenance, .authority = .schema_validation },
        .schema_validation_prepare => .{ .access = .read, .grant = .admin, .authority = .schema_validation },
        .schema_validation_receipt_read => .{ .access = .read, .grant = .service, .setting_read = true, .authority = .schema_validation, .consistency = .linearizable_receipt },
        .schema_validation_status => .{ .access = .read, .grant = .admin, .authority = .schema_validation, .consistency = .linearizable_receipt },
        .schema_validation_submit => .{ .wire = .schema_validation, .access = .mutation, .grant = .admission, .setting_read = true, .submission = .handler, .retry = .conditional, .pre_admission = .not_applied, .decoder = .schema_validation, .worker = .maintenance, .authority = .schema_validation },
        .sql_graph_preparation_read => .{ .read_strategy = .write_preparation, .access = .read, .grant = .admin, .setting_read = true },
        .sql_graph_preparation_admit => .{ .access = .mutation, .grant = .admin, .submission = .handler, .retry = .conditional, .projection = .independent },
        .sql_graph_preparation_outcome => .{ .access = .read, .grant = .admin, .setting_read = true },
        .sql_trigger_snapshot => .{ .read_strategy = .write_preparation, .access = .read, .grant = .admin },
        .managed_raft_bootstrap_ticket => .{ .access = .read, .grant = .service, .token = .file_enrollment },
        .native_memory_drop => .{ .access = .native_drop, .grant = .admin, .submission = .handler, .retry = .conditional, .authority = .memory },
    };
}

/// Read-only population observations retain the ordinary JSON envelope.
/// Only mutations travel on the dedicated endpoint with its own byte limit.
pub fn wireFor(call: Call) Wire {
    const wire = call.policy().wire;
    if (wire == .population_job and !call.isMutation()) return .catalog;
    return wire;
}

/// Give a coordinator that shares one deadline across several reads a
/// chance to reach another voter before a stalled peer spends that budget.
pub fn shortReadProbe(call: Call) bool {
    return switch (call.policy().read_strategy) {
        .short_probe => true,
        // Reverse bindings for dependency authorization share the read
        // budget with their caller. Keep the occupancy retry policy for
        // resolve_many and the ordinary probe for SQL preparation.
        .write_preparation => call == .resolve_many and call.resolve_many.storage_names.len != 0,
        .relation_boot => blk: {
            const query = call.sql_relation_boot_read;
            break :blk query.temporary_retirement != null or query.binding_table != null or query.temporary_namespaces != null;
        },
        .lock => call.sql_lock_read.abandoned_private != null,
        else => false,
    };
}

pub const ReadDisposition = enum { ordinary, unsupported_peer, propagate, snapshot_unavailable };

/// A missing optional selector is distinct from losing a peer. A caller
/// with a snapshot floor can never fall back to a weaker observation.
pub fn readFailure(call: Call, err: anyerror, require_snapshot: bool) ReadDisposition {
    // A successful barrier can find no receipt yet. Return this observation
    // to the coordinator. Trying other voters cannot establish rejection.
    if (call.policy().consistency == .linearizable_receipt and err == error.MetadataMutationOutcomeUnknown)
        return .propagate;
    const incompatible = err == error.UnsupportedOperation or err == error.TableTopologyProtocolUpgradeRequired;
    if (require_snapshot and call.requiresSqlSnapshotCapability() and incompatible) return .snapshot_unavailable;
    switch (call.policy().read_strategy) {
        .lock => if (incompatible and call.sql_lock_read.retired_connection != null) return .propagate,
        .successor_ready => if (err == error.TableTopologyProtocolUpgradeRequired and call.quepaxa_successor_ready_cut.check_activation_decoder) return .propagate,
        .successor_plan => if (call.quepaxa_successor_plan.check_native_return_decoder and
            (err == error.TableTopologyProtocolUpgradeRequired or err == error.ConflictingSuccessorPlan or err == error.SuccessorPlanNotApplied)) return .propagate,
        .writer_resume => switch (err) {
            error.UnsupportedOperation => return .unsupported_peer,
            error.Forbidden => return .propagate,
            else => {},
        },
        else => {},
    }
    return .ordinary;
}

/// Only the transport's per-call witness distinguishes a discovery deadline
/// or a proved rejection from an interruption after possible submission.
pub fn routedMutationError(call: Call, err: anyerror, possible_submission: bool) anyerror {
    if (call.policy().pre_admission == .not_applied) switch (err) {
        error.ConcurrencyUnavailable, error.NotLeader, error.DeadlineExceeded, error.Timeout => return if (possible_submission) error.MetadataMutationOutcomeUnknown else error.MetadataMutationNotApplied,
        else => {},
    };
    return err;
}

pub fn authorityFor(call: Call) Authority {
    return switch (definition(std.meta.activeTag(call)).authority) {
        .none => .none,
        .row_policy => .row_policy,
        .foreign_key => .foreign_key,
        .relational_index => .relational_index,
        .schema_validation => .schema_validation,
        .memory => .memory,
        .publication => .publication,
        // Even an untagged definition selection is private. Reject an
        // unauthorized caller before interpreting the rest of its shape.
        .resolution_policy => if (call.resolve_many.cursor_bindings.len != 0 or
            call.resolve_many.include_storage_policy_status or
            call.resolve_many.storage_definition_ids.len != 0) .row_policy else .none,
        .enable_policy => if (call.policy_definition_mutate.enable_on_put) .row_policy else .none,
        .lock_discovery => if (call.sql_lock_read.database_work != null or call.sql_lock_read.abandoned_private != null) .schema_validation else .none,
        .sequence_retirement => if (call.sql_sequence_snapshot.prepare_retirement) .schema_validation else .none,
    };
}

pub fn serviceToken(call: Call) ServiceToken {
    const contract = definition(std.meta.activeTag(call));
    if (contract.authority == .resolution_policy and authorityFor(call) == .row_policy) return .policy_status;
    return contract.token;
}

pub fn authorizePrincipal(context: Context, requested: []const u8, role: ?[]const u8) !void {
    const principal = context.principal orelse return;
    const admitted = context.setting_read_principal orelse return error.Forbidden;
    if (!std.mem.eql(u8, admitted, requested)) return error.Forbidden;
    if (role) |user| if (principal.kind != .user or !std.mem.eql(u8, user, principal.subject)) return error.Forbidden;
}

/// A service signing a request on behalf of an in-process caller must
/// validate the narrower delegation before sending the privileged call.
pub fn authorizeDelegation(call: Call, context: Context) !void {
    if (call.requiresAdministrativeGrant() and !context.setting_admin) return error.Forbidden;
    // A forwarded request authenticates the service. Bind principal and
    // role here while the original caller's identity is still available.
    switch (call) {
        .setting_snapshot => |scope| try authorizePrincipal(context, scope.principal, scope.role_principal),
        .policy_snapshot => |scope| try authorizePrincipal(context, scope.principal, null),
        .native_memory_create, .native_memory_drop => {
            if (!context.setting_admin) return error.Forbidden;
            try call.validateNativeMemoryMutation(context.native_service);
        },
        .mutate => |request| {
            if (request.mutation.native_service != null) return error.Forbidden;
            if (request.mutation.action == .comment and !context.setting_admin) return error.Forbidden;
        },
        else => {},
    }
    switch (authorityFor(call)) {
        .none => {},
        .schema_validation => if (!context.schema_validation_authority) return error.Forbidden,
        .foreign_key => if (!context.fk_generation_publication_authority) return error.Forbidden,
        .relational_index => if (!context.index_publication_authority) return error.Forbidden,
        .row_policy => {
            // A signed administrator may enable installation when
            // creating the definition, without a separate worker grant.
            if (call == .policy_definition_mutate) {
                if (!context.setting_admin) return error.Forbidden;
            } else if (!context.row_policy_install_authority) return error.Forbidden;
        },
        .memory, .publication => if (!context.setting_admin) return error.Forbidden,
    }
    // Run this before service forwarding or a consensus read. In particular,
    // unrelated resolver fields must never become a different wire request.
    if (call == .resolve_many) try call.resolve_many.validateStoragePolicyRequest();
}

/// Bind only after authenticating the service and verifying any body-bound
/// grant. Never deserialize request authority from the command itself.
pub fn bindVerifiedAuthority(call: Call, context: *Context) void {
    switch (authorityFor(call)) {
        .none, .publication => {},
        .schema_validation => context.schema_validation_authority = true,
        .foreign_key => context.fk_generation_publication_authority = true,
        .relational_index => context.index_publication_authority = true,
        .row_policy => context.row_policy_install_authority = call != .policy_definition_mutate or context.setting_admin,
        .memory => context.native_service = .memory,
    }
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
        if (contract.consistency == .linearizable_receipt) {
            try std.testing.expectEqual(.read, contract.access);
            try std.testing.expectEqual(.never, contract.retry);
            try std.testing.expectEqual(.application, contract.protocol);
        }
        if (contract.mutation_identity) try std.testing.expectEqual(.mutation, contract.access);
        if (contract.read_strategy != .ordinary) try std.testing.expectEqual(.read, contract.access);
        if (contract.pre_admission == .not_applied) try std.testing.expectEqual(.mutation, contract.access);
        if (contract.route == .assigned_worker) try std.testing.expectEqual(.coordinator, contract.retry);
        switch (contract.wire) {
            .catalog => {},
            .population_job => try std.testing.expectEqual(Tag.query_population_job, tag),
            .schema_validation => try std.testing.expectEqual(Tag.schema_validation_submit, tag),
            .table_retirement => try std.testing.expectEqual(Tag.table_retirement_submit, tag),
            .scope_retirement => try std.testing.expectEqual(Tag.scope_retirement_submit, tag),
            .store_bound => try std.testing.expectEqual(Tag.fk_initial_retirement_page, tag),
        }
        if (contract.worker != .none) try std.testing.expectEqual(.application, contract.protocol);
        if (contract.assignment != .none) {
            try std.testing.expectEqual(.application, contract.protocol);
            switch (contract.assignment) {
                .restore => try std.testing.expectEqual(Tag.restore_worker_apply, tag),
                .publication => try std.testing.expectEqual(.publication, contract.worker),
                .none => unreachable,
            }
            try std.testing.expectEqual(.admin, contract.grant);
            try std.testing.expectEqual(.mutation, contract.access);
        }
        if (contract.access == .mutation and contract.protocol == .application)
            try std.testing.expect(contract.retry != .never);
    }
}

test "catalog delegation binds only the authority of the verified command" {
    try std.testing.expect(definition(.sql_publication_advance).requiresLocalAssignment());
    try std.testing.expect(definition(.sql_publication_collection_ack).requiresLocalAssignment());
    try std.testing.expect(!definition(.sql_publication_capture_work).requiresLocalAssignment());
    try std.testing.expect(!definition(.sql_publication_slot_control).requiresLocalAssignment());
    try std.testing.expect(!definition(.restore_worker_apply).requiresLocalAssignment());

    const grant: Context = .{ .setting_admin = true };
    const fk: Call = .{ .fk_generation_table_locked = undefined };
    const index: Call = .{ .relational_index_owner_ack = undefined };
    const schema: Call = .{ .schema_validation_status = undefined };
    const publication: Call = .{ .policy_publication_status = 5 };
    const internal = [_]Call{ fk, index, schema, publication };
    for (internal, 0..) |command, position| {
        try std.testing.expectError(error.Forbidden, command.authorizeDelegation(grant));
        var verified = grant;
        command.bindVerifiedAuthority(&verified);
        try command.authorizeDelegation(verified);
        for (internal, 0..) |other, i| {
            if (i != position) try std.testing.expectError(error.Forbidden, other.authorizeDelegation(verified));
        }
    }
    const ordinary: Call = .{ .resolve_many = .{ .targets = &.{} } };
    try ordinary.authorizeDelegation(.{});
    try std.testing.expectEqual(ServiceToken.inherited, ordinary.serviceToken());
    try std.testing.expectEqual(ServiceToken.policy_status, publication.serviceToken());
    const install: Call = .{ .policy_install_snapshot = .{
        .table_id = 5,
        .expected_generation = 1,
        .expected_catalog_epoch = 7,
        .expected_phase = .pending_install,
        .owner_group_id = 8,
        .expected_descriptor_digest = @splat(9),
    } };
    try std.testing.expectError(error.Forbidden, install.authorizeDelegation(.{}));
    try std.testing.expectError(error.Forbidden, install.authorizeDelegation(grant));
    const owner: Context = .{ .row_policy_install_authority = true };
    try install.authorizeDelegation(owner);
    try std.testing.expectError(error.Forbidden, fk.authorizeDelegation(owner));
    try std.testing.expectError(error.Forbidden, index.authorizeDelegation(owner));
    const mount: Call = .{ .native_primary_preparation_cut = undefined };
    try std.testing.expectEqual(ServiceToken.preparation, mount.serviceToken());
    const receipt: Call = .{ .sql_catalog_outcome = undefined };
    try std.testing.expectEqual(.linearizable_receipt, receipt.policy().consistency);
}

test "catalog delegation gates storage policy status before a replicated read" {
    const reads = @import("replicated_reads.zig");
    const bindings: Call = .{ .resolve_many = .{
        .storage_names = &.{"rows"},
        .include_storage_bindings = true,
        .include_source_epoch = true,
    } };
    try reads.authorize(.{}, bindings);
    try std.testing.expectEqual(ServiceToken.inherited, bindings.serviceToken());
    var unprivileged: Context = .{};
    bindings.bindVerifiedAuthority(&unprivileged);
    try std.testing.expect(!unprivileged.row_policy_install_authority);

    var scoped = bindings;
    scoped.resolve_many.include_storage_policy_status = true;
    scoped.resolve_many.expected_revision = 42;
    for ([_][]const u64{ &.{}, &.{7} }) |ids| {
        scoped.resolve_many.storage_definition_ids = ids;
        try std.testing.expectEqual(ServiceToken.policy_status, scoped.serviceToken());
        try std.testing.expect(!scoped.requiresAdministrativeGrant());
        try std.testing.expectError(error.Forbidden, scoped.authorizeDelegation(.{}));
        try std.testing.expectError(error.Forbidden, reads.authorize(.{ .setting_admin = true, .index_publication_authority = true }, scoped));
        var verified: Context = .{};
        scoped.bindVerifiedAuthority(&verified);
        try std.testing.expect(verified.row_policy_install_authority and !verified.setting_admin);
        try reads.authorize(verified, scoped);
    }

    const grant: Context = .{ .row_policy_install_authority = true };
    var untagged = bindings;
    untagged.resolve_many.storage_definition_ids = &.{7};
    try std.testing.expectEqual(ServiceToken.policy_status, untagged.serviceToken());
    try std.testing.expectError(error.Forbidden, reads.authorize(.{}, untagged));
    try std.testing.expectError(error.InvalidCatalogMutation, reads.authorize(grant, untagged));
    scoped.resolve_many.name_allocation = true;
    try std.testing.expectError(error.InvalidCatalogMutation, scoped.authorizeDelegation(grant));
    try std.testing.expectError(error.InvalidCatalogMutation, reads.authorize(grant, scoped));
}

test "catalog routing preserves admission certainty and capability floors" {
    const enroll: Call = .{ .store_root_enroll = undefined };
    try std.testing.expect(enroll.tracksSQLSubmission());
    try std.testing.expectEqual(error.MetadataMutationNotApplied, enroll.routedMutationError(error.NotLeader, false));
    try std.testing.expectEqual(error.MetadataMutationOutcomeUnknown, enroll.routedMutationError(error.MetadataMutationOutcomeUnknown, true));
    const status: Call = .{ .store_root_enrollment_status = undefined };
    try std.testing.expectEqual(.propagate, status.readFailure(error.MetadataMutationOutcomeUnknown, false));
    try std.testing.expectEqual(.ordinary, status.readFailure(error.NotLeader, false));
    const ordinary: Call = .{ .shuffle_join_lease_remove = 5 };
    try std.testing.expectEqual(error.NotLeader, ordinary.routedMutationError(error.NotLeader, false));
    const raw: Call = .{ .schema_validation_submit = "" };
    try std.testing.expectEqual(.schema_validation, raw.wire());
    const journaled = [_]Call{
        .{ .sql_catalog_mutate = undefined },
        .{ .sql_sequence_mutate = undefined },
        .{ .sql_native_index_mutate = undefined },
        .{ .sql_extension_mutate = undefined },
        .{ .sql_type_mutate = undefined },
        .{ .sql_authorization_mutate = undefined },
        .{ .sql_cast_mutate = undefined },
        .{ .sql_routine_mutate = undefined },
    };
    for (journaled) |mutation_call| try std.testing.expect(mutation_call.tracksSQLSubmission());
    for ([_]Call{ raw, enroll } ++ journaled) |operation| {
        for ([_]anyerror{ error.NotLeader, error.ConcurrencyUnavailable, error.DeadlineExceeded, error.Timeout }) |err| {
            try std.testing.expectEqual(error.MetadataMutationNotApplied, operation.routedMutationError(err, false));
            try std.testing.expectEqual(error.MetadataMutationOutcomeUnknown, operation.routedMutationError(err, true));
        }
        for ([_]bool{ false, true }) |possible| {
            try std.testing.expectEqual(error.MetadataMutationOutcomeUnknown, operation.routedMutationError(error.MetadataMutationOutcomeUnknown, possible));
            try std.testing.expectEqual(error.Timeout, ordinary.routedMutationError(error.Timeout, possible));
        }
    }
    for ([_]Call{ .{ .schema_validation_receipt_read = undefined }, .{ .schema_validation_status = undefined } }) |read| {
        try std.testing.expectEqual(.linearizable_receipt, read.policy().consistency);
    }
    const resume_call: Call = .{ .native_primary_writer_resume_cut = undefined };
    try std.testing.expectEqual(.unsupported_peer, resume_call.readFailure(error.UnsupportedOperation, false));
    try std.testing.expectEqual(.propagate, resume_call.readFailure(error.Forbidden, false));
    const snapshot: Call = .{ .sql_cast_snapshot = undefined };
    try std.testing.expectEqual(.snapshot_unavailable, snapshot.readFailure(error.UnsupportedOperation, true));
    try std.testing.expectEqual(.ordinary, snapshot.readFailure(error.UnsupportedOperation, false));
    const receipt: Call = .{ .table_retirement_receipt = undefined };
    try std.testing.expect(receipt.shortReadProbe());
    const cohort_receipt: Call = .{ .backup_cohort_read = 1 };
    try std.testing.expect(cohort_receipt.shortReadProbe());
    const binding: Call = .{ .resolve = .{ .table = "people" } };
    const reverse: Call = .{ .resolve_many = .{ .storage_names = &.{"table:7"}, .expected_revision = 9 } };
    const prepare: Call = .{ .resolve_many = .{ .targets = &.{.{ .table = "people" }} } };
    try std.testing.expect(binding.shortReadProbe());
    try std.testing.expect(reverse.shortReadProbe());
    try std.testing.expectEqual(.write_preparation, reverse.policy().read_strategy);
    try std.testing.expect(!prepare.shortReadProbe());
    try std.testing.expect(!snapshot.shortReadProbe());
}
