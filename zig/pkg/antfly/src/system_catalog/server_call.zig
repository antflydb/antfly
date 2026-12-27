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
const std = @import("std");
const domain = @import("antfly_local_sources").system_catalog_domain;
const Read = domain.Read;
const Request = domain.Request;
const ResolveMany = domain.ResolveMany;
const TableList = domain.TableList;
const TableStatusTarget = domain.TableStatusTarget;
const Target = domain.Target;

/// Internal, body-bound admission; never deserialize this from public SQL.
pub const RelationReplacement = struct {
    guard: domain.RelationMutationGuard,
    expected: @import("../metadata/table_manager.zig").TableRecord,
    replacement: @import("../metadata/table_manager.zig").TableRecord,

    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        if (self.expected.table_id != self.guard.owner.table_id or self.replacement.table_id != self.expected.table_id or
            !std.mem.eql(u8, self.expected.name, self.replacement.name)) return error.InvalidCatalogMutation;
    }
};

pub const RelationReplacementResult = struct {
    schema_version: u32,
    stamp: ?@import("../metadata/api.zig").CatalogMutationStamp = null,
};

/// Metadata owns the full predecessor record; ingress supplies logical intent
/// and the owner it authorized, never a synthesized partial table record.
pub const RelationSchemaMutation = struct {
    guard: domain.RelationMutationGuard,
    schema_json: []const u8,

    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        if (self.schema_json.len > domain.max_command_bytes) return error.CatalogCommandTooLarge;
    }
};

/// Declarative private trigger operation. Metadata derives attachment IDs and
/// generations from its own predecessor; ingress cannot submit those counters.
pub const RelationTriggerMutation = struct {
    guard: domain.RelationMutationGuard,
    operation: union(enum) {
        create: struct {
            name: []const u8,
            timing: @FieldType(@import("antfly_local_sources").sql_catalog.triggers.Entry, "timing"),
            events: @FieldType(@import("antfly_local_sources").sql_catalog.triggers.Entry, "events"),
            level: @FieldType(@import("antfly_local_sources").sql_catalog.triggers.Entry, "level"),
            function: @import("antfly_local_sources").sql_catalog.routines.records.RoutineReference,
            arguments: []const []const u8 = &.{},
            update_columns: []const []const u8 = &.{},
            predicate: ?[]const u8 = null,
            replace: bool = false,
        },
        drop: struct { name: []const u8, if_exists: bool = false },
    },
    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        const triggers = @import("antfly_local_sources").sql_catalog.triggers;
        switch (self.operation) {
            .create => |value| {
                try (triggers.Declaration{ .name = value.name, .timing = value.timing, .events = value.events, .level = value.level, .function = value.function, .arguments = value.arguments, .predicate = value.predicate }).bind(1, 1).validate();
                if (value.update_columns.len > 256 or (value.update_columns.len != 0 and !value.events.update)) return error.InvalidSqlTriggerDefinition;
                for (value.update_columns, 0..) |name, i| {
                    if (name.len == 0 or name.len > 256 or !std.unicode.utf8ValidateSlice(name) or std.mem.indexOfScalar(u8, name, 0) != null) return error.InvalidSqlTriggerDefinition;
                    for (value.update_columns[0..i]) |prior| if (std.mem.eql(u8, prior, name)) return error.DuplicateSqlColumn;
                }
            },
            .drop => |value| if (value.name.len == 0 or value.name.len > 256 or !std.unicode.utf8ValidateSlice(value.name) or std.mem.indexOfScalar(u8, value.name, 0) != null) return error.InvalidSqlTriggerDefinition,
        }
    }
};

/// Presentation-only intent. Metadata reads and preserves the complete current
/// record; ingress can neither fabricate a table nor replace unrelated fields.
pub const RelationDescriptionMutation = struct {
    guard: domain.RelationMutationGuard,
    description: []const u8,
    column: ?[]const u8 = null,
    object: ?domain.object_annotations.Key = null,

    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        if (self.object) |key| {
            if (self.column != null) return error.InvalidCatalogMutation;
            try (domain.ObjectAnnotationRead{ .guard = self.guard, .key = key }).validate();
            try domain.object_annotations.validateDescription(self.description);
            return;
        }
        if (self.guard.object_renames.len != 0) return error.InvalidCatalogMutation;
        if (self.column) |name| try (@import("antfly_local_sources").system_catalog_column_identities.Description{ .name = name, .value = self.description }).validate();
        if (self.guard.owner.kind != .table or self.guard.constraint_name_admission != null) return error.InvalidCatalogMutation;
        if (self.description.len > 1024 * 1024) return error.CatalogCommandTooLarge;
        if (!std.unicode.utf8ValidateSlice(self.description) or std.mem.indexOfScalar(u8, self.description, 0) != null) return error.InvalidCatalogMutation;
    }
};

/// Private bounded discovery for a native transaction visibility cut. Rows,
/// index payloads and policy definitions never cross this metadata boundary.
pub const SqlSnapshotCohortRequest = struct {
    database: []const u8,
    owner: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Owner = null,

    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        if (self.owner) |owner| return writer.write(.{ .database = self.database, .owner = owner });
        return writer.write(.{ .database = self.database });
    }
};

pub const SqlSnapshotCohort = struct {
    pub const max_tables: usize = 256;
    pub const max_encoded_bytes: usize = 2 * 1024 * 1024;
    revision: u64,
    tables: []const struct {
        id: u64,
        table: []const u8,
        schema_version: u32,
        external: bool,
        sql_persistence: ?@import("antfly_local_sources").common_topology_records.RelationPersistence.Descriptor = null,
        pub fn nativeJsonSkipField(self: @This(), comptime field: []const u8) bool {
            return std.mem.eql(u8, field, "sql_persistence") and self.sql_persistence == null;
        }
        pub fn jsonStringify(self: @This(), writer: anytype) !void {
            if (self.sql_persistence) |value| return writer.write(.{ .id = self.id, .table = self.table, .schema_version = self.schema_version, .external = self.external, .sql_persistence = value });
            return writer.write(.{ .id = self.id, .table = self.table, .schema_version = self.schema_version, .external = self.external });
        }
    },
};

/// An authoritative binding check for a graph already admitted by ingress.
/// Each call observes a fresh catalog cut, including projection replacement.
pub const GraphAuthority = struct { name: []const u8, graph_id: u64 };
pub const GraphAuthorityResult = struct { present: bool };
pub const SqlPopulationLineageRequest = struct {
    table_id: u64,
    owner_group_id: u64,
};

pub const RestoreWorkerMutation = struct {
    owner: @import("../metadata/job_state.zig").WorkToken,
    command_json: []const u8,
    progress_only: bool = false,
};

pub const NativeMemoryDrop = struct {
    request: Request,
    prepare: bool = false,
};

pub const Call = union(enum) {
    sql_population_lineage: SqlPopulationLineageRequest,
    sql_snapshot_cohort: SqlSnapshotCohortRequest,
    resolver_authority_mutate: @import("../metadata/resolver_authority.zig").Write,
    lake_index_lifecycle_read: u64,
    lake_index_lifecycle_work: ?u64,
    lake_index_lifecycle_mutate: @import("../metadata/lake_index_lifecycle.zig").Write,
    setting_snapshot: @import("antfly_local_sources").system_catalog_settings.Scope,
    policy_snapshot: @import("antfly_local_sources").system_catalog_policies.SnapshotRequest,
    policy_install_snapshot: @import("antfly_local_sources").system_catalog_policies.InstallRequest,
    /// Returns a PublicationStamp, or JSON null when no policy was provisioned.
    /// Unsupported capabilities and inconsistent publications remain errors.
    policy_publication_status: u64,
    quepaxa_replica_admission: @import("../metadata/initial_placement.zig").AdmissionRequest,
    /// Narrow, linearizable supervisor work queue; excludes policy definitions.
    policy_publication_work: u64,
    /// Trusted metadata ingress derives the owner cut; callers supply no
    /// owner descriptors or policy bundle bytes.
    policy_publication_begin: @import("antfly_local_sources").system_catalog_policies.BeginRequest,
    /// Administrator-authored draft definition. Never activates enforcement.
    policy_definition_read: domain.PolicyRead,
    policy_definition_mutate: @import("antfly_local_sources").system_catalog_policies.Command,
    /// Private coordinator-only transition. Never accepted from public SQL.
    policy_publication_mutate: @import("antfly_local_sources").system_catalog_policies.PublicationCommand,
    scope_retirement_prepare: domain.scope_retirement.Prepare,
    scope_retirement_work: u64,
    restore_coordinator_read: [16]u8,
    restore_coordinator_progress: [16]u8,
    restore_coordinator_receipt: struct { id: [16]u8, state: @import("../metadata/restore_staging.zig").State, owner_group: u64 },
    restore_coordinator_apply: []const u8,
    restore_coordinator_ack: []const u8,
    restore_worker_apply: RestoreWorkerMutation,
    backup_cohort_read: u64,
    backup_cohort_first: struct { after: ?[]const u8 = null },
    backup_cohort_write: @import("../metadata/storage/apply_store.zig").BackupCohortWrite,
    /// Private linearizable report publication cut.
    store_report_basis: u64,
    sql_relation_boot_read: @import("../metadata/sql/relation_lifecycle/boots.zig").Query,
    sql_relation_lifetime_page: @import("../metadata/sql/relation_lifecycle/lifetimes.zig").PageRequest,
    sql_relation_boot_submit: []const u8,
    scope_retirement_manifest: @import("../metadata/retirement/scope/ledger.zig").Lookup,
    scope_retirement_submit: @import("../metadata/retirement/scope/wire.zig").Request,
    scope_retirement_observation: @import("../metadata/retirement/scope/wire.zig").Query,
    table_retirement_prepare: @import("antfly_local_sources").system_catalog_domain.RelationMutationGuard,
    table_retirement_submit: []const u8,
    table_retirement_receipt: @import("../metadata/retirement/table/receipt.zig").Request,
    table_retirement_queue: u64,
    table_retirement_effects: @import("../metadata/retirement/table/ledger.zig").Lookup,
    table_retirement_owner_work: @import("../metadata/retirement/table/ledger.zig").Lookup,
    fk_generation_publication_begin: @import("../metadata/fk_generation_publication.zig").Plan,
    fk_generation_publication_mutate: @import("../metadata/fk_generation_publication.zig").Command,
    sql_completion_ready: void,
    sql_completion_reference: [16]u8,
    sql_completion_reference_mutate: @import("../metadata/sql/completion_references.zig").Command,
    fk_publication_completion: @import("../metadata/fk_generation_publication.zig").CompletionRequest,
    fk_generation_publication_status: u64,
    fk_generation_publication_work: u64,
    fk_generation_publication_decision: @import("../metadata/fk_generation_publication.zig").DecisionRequest,
    fk_generation_publication_source_decision: @import("../metadata/fk_generation_publication.zig").SourceDecisionRequest,
    relational_index_status: @import("../metadata/relational_index/publication.zig").StatusRequest,
    relational_index_prepare: @import("../metadata/relational_index/publication.zig").PrepareRequest,
    relational_index_begin: @import("../metadata/relational_index/publication.zig").BeginRequest,
    relational_index_admission_status: @import("../metadata/relational_index/publication.zig").AdmissionRequest,
    relational_index_owner_decision: @import("../metadata/relational_index/publication.zig").OwnerRequest,
    relational_index_owner_ack: @import("../metadata/relational_index/publication.zig").Ack,
    relational_index_owner_ack_status: @import("../metadata/relational_index/publication.zig").Ack,
    relational_index_publish_decide: @import("../metadata/relational_index/publication.zig").DecidePublish,
    relational_index_publish_status: @import("../metadata/relational_index/publication.zig").DecidePublish,
    relational_index_cancel: @import("../metadata/relational_index/publication.zig").CancelDecision,
    relational_index_cancel_status: @import("../metadata/relational_index/publication.zig").CancelDecision,
    relational_index_source_accept: @import("../metadata/relational_index/delivery_journal.zig").Request,
    relational_index_source_accept_status: @import("../metadata/relational_index/delivery_journal.zig").Query,
    relational_index_source_complete: @import("../metadata/relational_index/delivery_journal.zig").CompletionRequest,
    query_population_job: @import("../metadata/query_population_job.zig").Request,
    query_population_prepare: @import("../metadata/relation_create.zig").Request,
    fk_initial_create_prepare: @import("../metadata/fk_generation_publication.zig").InitialCreatePrepareRequest,
    constraint_name_prepare: domain.ConstraintNamePrepareRequest,
    constraint_name_check: domain.ConstraintNameCheck,
    fk_initial_child_decision: @import("../metadata/fk_generation_publication.zig").InitialChildDecisionRequest,
    fk_initial_create_begin: @import("../metadata/fk_generation_publication.zig").InitialCreatePlan,
    // Both proof slots can hold a full ML-DSA signature. Borrow the
    // immutable command for synchronous dispatch so unrelated requests
    // never copy those buffers through every catalog stack frame.
    fk_initial_create_mutate: *const @import("../metadata/fk_generation_publication.zig").InitialCommand,
    fk_initial_create_status: u64,
    fk_generation_table_locked: u64,
    fk_initial_create_work: u64,
    fk_initial_parent_decision: @import("../metadata/fk_generation_publication.zig").DecisionRequest,
    /// Internal, read-only discovery. A ticket is not authority to unlink.
    fk_initial_retirement_page: @import("../metadata/fk_initial_retirement_wire.zig").PageRequest,
    store_root_enroll: @import("../metadata/store_root_enrollment.zig").Request,
    managed_table_file: @import("../metadata/managed_table_file.zig").Command,
    advance_managed_table: @import("../metadata/managed_table_birth.zig").AdvanceRequest,
    reserve_managed_cohort_files: @import("../metadata/managed_replica_cohort.zig").AssemblyRequest,
    managed_file_offer_assignment: @import("../metadata/managed_table_file.zig").TicketRequest,
    assemble_managed_replica_cohort: @import("../metadata/managed_replica_cohort.zig").AssemblyRequest,
    managed_cohort_attestation_scope: @import("../metadata/managed_table_file.zig").TicketRequest,
    native_primary_preparation_cut: u64,
    native_primary_writer_cut: u64,
    native_primary_writer_resume_cut: u64,
    native_primary_reclaim_cut: @import("../metadata/native_primary_birth.zig").Retirement.ReclaimRequest,
    native_primary_canceled_restore_reclaim_cut: @import("../metadata/native_primary_birth.zig").Retirement.ReclaimRequest,
    prepare_native_primary_mounts: u64,
    publish_native_primary_routes: u64,
    advance_native_canceled_restore_range: u64,
    confirm_native_canceled_restore_drained_voter: @import("../metadata/native_primary_birth.zig").CanceledRestoreRange.DrainProof,
    confirm_native_restore_range: @import("../metadata/native_primary_birth.zig").RestoreRangeCompletion,
    publish_native_restore_table: @import("../metadata/native_primary_birth.zig").RestorePublicationRequest,
    observe_native_restore_publication: @import("../metadata/native_primary_birth.zig").RestorePublicationLookup,
    native_primary_point_route: @import("../metadata/native_primary_birth.zig").PointRouteRequest,
    native_primary_backup_route: @import("../metadata/native_primary_birth.zig").BackupRouteRequest,
    native_primary_backup_plan: []const u8,
    native_primary_restore_route: @import("../metadata/native_primary_birth.zig").RestoreRouteRequest,
    native_primary_drop_target: []const u8,
    begin_native_primary_retirement: @import("../metadata/native_primary_birth.zig").Publication,
    native_primary_retirement_route: u64,
    native_primary_canceled_restore_range: u64,
    native_primary_canceled_restore_mount: u64,
    native_primary_drain_scope: @import("../metadata/native_primary_birth.zig").Retirement.DrainRequest,
    verify_native_primary_retirement_support: @import("../metadata/native_primary_readiness.zig").RetirementSupport,
    fence_native_primary_range: u64,
    advance_native_primary_retirement: @import("../metadata/native_primary_birth.zig").Publication,
    drain_native_primary_table: @import("../metadata/native_primary_birth.zig").Publication,
    release_native_primary_name: @import("../metadata/native_primary_birth.zig").Publication,
    drop_native_primary_table: @import("../metadata/native_primary_birth.zig").Publication,
    prepare_native_primary_create: @import("../metadata/native_primary_birth.zig").CreateRequest,
    managed_file_provision_ticket: @import("../metadata/managed_table_file.zig").TicketRequest,
    managed_file_work_page: @import("../metadata/managed_table_file.zig").WorkRequest,
    managed_table_readiness: @import("../metadata/managed_table_birth.zig").ReadyRequest,
    managed_table_enrollment_status: @import("../metadata/managed_table_birth.zig").EnrollmentStatusRequest,
    managed_table_point_route: @import("../metadata/managed_table_birth.zig").PointRouteRequest,
    managed_table_range_plan: @import("../metadata/managed_table_birth.zig").RangePlanRequest,
    seal_managed_table: @import("../metadata/managed_table_birth.zig").Ready,
    publish_managed_table: @import("../metadata/managed_table_birth.zig").Publish,
    advance_managed_table_grants: @import("../metadata/managed_table_birth.zig").GrantRevisionUpdate,
    reserve_managed_table: @import("../metadata/managed_table_birth.zig").Request,
    admit_managed_replica_cohort: @import("../metadata/managed_replica_cohort.zig").Cohort,
    /// Exact, linearizable read used to resolve an ambiguous enrollment response.
    store_root_enrollment_status: @import("../metadata/store_root_enrollment.zig").Identity,
    store_root_pq_pins: [2]@import("../metadata/store_root_enrollment.zig").Identity,
    managed_checkpoint_authority: @import("../metadata/managed_checkpoint_policy.zig").Query,
    start_managed_checkpoint_policy: @import("../metadata/managed_checkpoint_rollout.zig").Start,
    change_managed_checkpoint: []const u8,
    activate_managed_checkpoint_policy: @import("../metadata/managed_checkpoint_rollout.zig").Command,
    native_raft_return_cutover: @import("../metadata/native_return_cutover.zig").Command,
    reserve_quepaxa_successor: @import("../metadata/quepaxa_successor_plan.zig").Plan,
    quepaxa_replacement_candidate: u64,
    quepaxa_successor_plan: struct { group: u64, predecessor_epoch: u64 },
    record_quepaxa_successor_readiness: @import("../metadata/quepaxa_successor_plan.zig").Readiness,
    quepaxa_successor_ready_cut: struct { group: u64, predecessor_epoch: u64, active: bool = false, check_activation_decoder: bool = false },
    activate_quepaxa_successor: @import("../metadata/quepaxa_successor_plan.zig").ReadyCut,
    fk_initial_retirement_signed_page: @import("../metadata/fk_initial_retirement_wire.zig").SignedPageRequest,
    fk_initial_retirement_ack: @import("../metadata/fk_initial_retirement_wire.zig").AckRequest,
    setting_mutate: @import("antfly_local_sources").system_catalog_settings.Request,
    list_tables: TableList,
    published_table_listing: TableList,
    export_snapshot: void,
    read: Read,
    graph_authority: GraphAuthority,
    snapshot: void,
    resolve: Target,
    resolve_many: ResolveMany,
    sql_view_mutate: @import("views.zig").Request,
    sql_prepared_read: @import("prepared_transactions.zig").Read,
    transaction_session_read: @import("../metadata/transaction_session_wire.zig").Read,
    transaction_session_compare: @import("../metadata/transaction_session_wire.zig").Compare,
    sql_lock_read: @import("lock_authority.zig").Query,
    sql_lock_mutate: @import("lock_authority.zig").Request,
    sql_lock_outcome: @import("lock_authority.zig").Request,
    sql_prepared_mutate: @import("prepared_transactions.zig").Mutation,
    sql_restore_progress: @import("../metadata/restore_staging.zig").Command,
    sql_restore_reserve: struct {
        plan: @import("../metadata/restore_staging.zig").Plan,
        participant: @import("prepared_transactions.zig").CatalogParticipant,
    },
    sql_prepared_outcome: @import("prepared_transactions.zig").Mutation,
    sql_authorization_read: @import("authorization.zig").Read,
    sql_authorization_mutate: @import("authorization.zig").Mutation,
    sql_authorization_outcome: @import("authorization.zig").Observation,
    sql_index_annotations: domain.object_annotations.IndexDescriptionsRead,
    sql_collation_snapshot: @import("antfly_local_sources").sql_catalog.collations.SnapshotRequest,
    sql_type_snapshot: @import("named_types.zig").SnapshotRequest,
    sql_type_bindings: @import("named_types.zig").BindingsRequest,
    sql_type_mutate: @import("named_types.zig").Mutation,
    sql_type_outcome: @import("named_types.zig").OutcomeRequest,
    sql_cast_snapshot: @import("casts.zig").SnapshotRequest,
    sql_cast_mutate: @import("casts.zig").Mutation,
    sql_cast_outcome: @import("casts.zig").OutcomeRequest,
    sql_routine_snapshot: @import("routines.zig").SnapshotRequest,
    sql_publication_capture_work: @import("replication/installation.zig").WorkRequest,
    sql_publication_advance: @import("replication/installation.zig").Command,
    sql_publication_slot_control: @import("replication/decision_journal.zig").ControlRequest,
    sql_publication_collection_ack: @import("../api/logical_replication_publisher_attestation.zig").CollectionReceipt,
    sql_catalog_prepare: @import("catalog_mutations.zig").Preparation,
    sql_catalog_mutate: @import("../metadata/storage/raft_apply_contract.zig").SystemCatalogCommand,
    sql_catalog_outcome: @import("catalog_mutations.zig").Observation,
    sql_native_index_prepare: @import("native_indexes.zig").Preparation,
    sql_native_index_mutate: @import("native_indexes.zig").Mutation,
    sql_native_index_outcome: @import("native_indexes.zig").OutcomeRequest,
    sql_extension_snapshot: @import("sql_extensions.zig").SnapshotRequest,
    sql_extension_mutate: @import("sql_extensions.zig").Mutation,
    sql_extension_outcome: @import("sql_extensions.zig").OutcomeRequest,
    sql_routine_mutate: @import("routines.zig").Mutation,
    sql_routine_outcome: @import("routines.zig").OutcomeRequest,
    /// Private body-bound operations, never public SQL-supplied admissions.
    sql_sequence_admission_head: void,
    sql_column_sequence_handoffs: @import("../metadata/column_sequence_handoff.zig").Request,
    sql_sequence_prepare: void,
    sql_sequence_snapshot: @import("sequence_catalog.zig").SnapshotRequest,
    sql_sequence_mutate: @import("sequence_catalog.zig").Mutation,
    sql_sequence_outcome: @import("sequence_catalog.zig").Mutation,
    sql_sequence_counter_mutate: @import("sequence_catalog.zig").CounterRequest,
    sql_sequence_counter_outcome: @import("sequence_catalog.zig").CounterRequest,
    relation_replace: RelationReplacement,
    relation_schema_mutate: RelationSchemaMutation,
    relation_description_mutate: RelationDescriptionMutation,
    query_definition: []const u8,
    /// Current physical definition, including runtime progress. This private
    /// point read is deliberately independent of semantic catalog caches.
    table_record_read: []const u8,
    /// Private body-bound native service provisioning. Old metadata peers
    /// reject this tag before any table or private source is published.
    native_memory_create: Request,
    mutate: Request,
    // A distinct operation makes older peers reject unsupported point reads.
    table_status: TableStatusTarget,
    write_validation: []const u8,
    write_validation_revision: void,
    resolver_catalog_read: @import("../metadata/resolver_catalog_read.zig").Request,
    lake_source_owner_read: u64,

    schema_validation_owner_read: @import("../metadata/schema_validation/read.zig").OwnerReadRequest,
    schema_validation_discover: @import("../metadata/schema_validation/read.zig").DiscoveryRequest,
    schema_validation_work: @import("../metadata/schema_validation/work.zig").Query,
    schema_validation_prepare: @import("../metadata/schema_validation/admission.zig").Request,
    schema_validation_receipt_read: @import("../metadata/schema_validation/receipt.zig").Request,
    schema_validation_status: @import("../metadata/schema_validation/admission.zig").StatusRequest,
    /// Private binary transport only. The JSON catalog route rejects this tag.
    schema_validation_submit: []const u8,

    sql_graph_preparation_read: @import("graph_preparation.zig").Source,
    sql_graph_preparation_admit: @import("graph_preparation.zig").Mutation,
    sql_graph_preparation_outcome: @import("graph_preparation.zig").Observation,
    sql_trigger_snapshot: @import("trigger_snapshot.zig").Request,
    managed_raft_bootstrap_ticket: @import("../metadata/managed_table_file.zig").TicketRequest,

    /// An independent wire operation keeps provisioning compatible with older
    /// peers and makes them reject native deletion before running a mutation.
    native_memory_drop: NativeMemoryDrop,

    pub fn validateNativeMemoryMutation(self: @This(), owner: ?domain.ServiceOwner) !void {
        if (owner != .memory) return error.Forbidden;
        switch (self) {
            .native_memory_create => |request| if (request.mutation.kind != .table or request.mutation.action != .create) return error.Forbidden,
            .native_memory_drop => |drop| if (drop.request.mutation.kind != .table or drop.request.mutation.action != .drop or drop.request.mutation.expected_resource_id == null) return error.Forbidden,
            else => unreachable,
        }
    }

    /// Bind before serialization, so the existing service signature and exact
    /// native request digest cover the command owner. Unjournaled mutations
    /// remain closed to scoped execution until they provide the same contract.
    pub fn withCommandFence(self: @This(), fence: ?*const @import("command_fence.zig").Fence) !@This() {
        return self.commandFence(fence, true);
    }
    /// Producers must bind before computing compact recovery digests. Never
    /// silently change an already prepared identity at the dispatch boundary.
    pub fn requireCommandFence(self: @This(), fence: ?*const @import("command_fence.zig").Fence) !@This() {
        return self.commandFence(fence, false);
    }
    // Dispatch compares the immutable begin plan against the SQL executor.
    // Skip owner proofs, large schemas and binary inputs. Metadata still
    // validates the entire frame and checks the live owner at admission.
    fn schemaValidationFence(bytes: []const u8) !@import("command_fence.zig").Fence {
        const ledger = @import("../metadata/schema_validation/ledger.zig");
        if (bytes.len > ledger.max_command_bytes or !ledger.requiresAdmissionAuthority(bytes)) return error.InvalidCatalogMutation;
        const manifest = ledger.decoderJson(bytes) orelse return error.InvalidCatalogMutation;
        const Projection = struct {
            begin: struct {
                plan: struct { schema_command_fence: @import("command_fence.zig").Fence },
            },
        };
        var scratch: [4096]u8 = undefined;
        var fixed = std.heap.FixedBufferAllocator.init(&scratch);
        const projected = std.json.parseFromSliceLeaky(Projection, fixed.allocator(), manifest, .{ .ignore_unknown_fields = true }) catch return error.InvalidCatalogMutation;
        return projected.begin.plan.schema_command_fence;
    }

    fn commandFence(self: @This(), fence: ?*const @import("command_fence.zig").Fence, comptime bind: bool) !@This() {
        // Observations retain the original statement identity. A later SQL
        // command may observe an earlier result; rebinding would corrupt its
        // digest or incorrectly require the earlier executor to remain alive.
        if (!self.isMutation()) return self;
        const value = (fence orelse return self).*;
        try value.validate();
        var result = self;
        switch (result) {
            // These operations have their own independently joined native
            // scope/decision identity. Membership activation and durable completion
            // reference acknowledgements are service work, not new SQL effects.
            .query_population_job, .sql_sequence_prepare, .sql_completion_reference_mutate, .sql_lock_read, .sql_lock_mutate, .sql_lock_outcome => return result,
            // Reader-floor admission is independent control work. It must not
            // acquire the caller's statement effect identity at serialization.
            .sql_graph_preparation_admit => return error.Forbidden,
            .reserve_managed_table => |*request| {
                if (request.command_fence) |old| {
                    if (!std.meta.eql(old, value)) return error.InvalidCatalogMutation;
                } else {
                    if (!bind) return error.InvalidCatalogMutation;
                    request.command_fence = value;
                }
                return result;
            },
            .sql_catalog_mutate => |*request| {
                try @import("catalog_mutations.zig").validate(request.*);
                // Prepared commands already have an exact digest. Binding at
                // dispatch would silently change their recovery identity.
                const old = request.sql_catalog_admission.?.request.command_fence orelse return error.InvalidCatalogMutation;
                if (!std.meta.eql(old, value)) return error.InvalidCatalogMutation;
                return result;
            },
            .schema_validation_submit => |bytes| {
                if (!std.meta.eql(try schemaValidationFence(bytes), value)) return error.InvalidCatalogMutation;
                return result;
            },
            .fk_generation_publication_begin => |*plan| {
                if (plan.command_fence) |old| {
                    if (!std.meta.eql(old, value)) return error.InvalidCatalogMutation;
                } else if (!bind) return error.InvalidCatalogMutation;
                plan.command_fence = value;
                return result;
            },
            .fk_initial_create_begin => |*plan| {
                const prepared = plan.command_fence orelse return error.InvalidCatalogMutation;
                if (!std.meta.eql(prepared, value)) return error.InvalidCatalogMutation;
                return result;
            },
            .setting_mutate => |*request| {
                switch (request.*) {
                    inline .role_default, .database_default => |*change| {
                        if (change.command_fence) |old| {
                            if (!std.meta.eql(old, value)) return error.InvalidCatalogMutation;
                        } else if (!bind) return error.InvalidCatalogMutation;
                        change.command_fence = value;
                        return result;
                    },
                    .put, .drop => return error.TableTopologyProtocolUpgradeRequired,
                }
            },
            .sql_sequence_counter_mutate, .sql_sequence_counter_outcome => |*request| {
                if (request.request.command_fence) |old| {
                    if (!std.meta.eql(old, value)) return error.InvalidCatalogMutation;
                } else if (!bind) return error.InvalidCatalogMutation;
                request.request.command_fence = value;
                return result;
            },
            inline else => |*request| {
                const T = @TypeOf(request.*);
                if (comptime @typeInfo(T) == .@"struct") {
                    if (comptime @hasField(T, "admission")) {
                        if (comptime @TypeOf(request.admission) == @import("sequence_outcomes.zig").Admission) {
                            if (request.admission.command_fence) |old| {
                                if (!std.meta.eql(old, value)) return error.InvalidCatalogMutation;
                            } else if (!bind) return error.InvalidCatalogMutation;
                            request.admission.command_fence = value;
                            return result;
                        }
                    }
                }
            },
        }
        if (self.isMutation()) return error.TableTopologyProtocolUpgradeRequired;
        return result;
    }

    pub fn requiresAdministrativeGrant(self: @This()) bool {
        return switch (self) {
            .managed_table_file => |command| command.requiresAdmin(),
            .prepare_native_primary_create, .prepare_native_primary_mounts, .publish_native_primary_routes, .advance_native_canceled_restore_range, .confirm_native_canceled_restore_drained_voter, .confirm_native_restore_range, .publish_native_restore_table, .begin_native_primary_retirement, .fence_native_primary_range, .advance_native_primary_retirement, .drain_native_primary_table, .release_native_primary_name, .drop_native_primary_table => true,
            .reserve_managed_table, .admit_managed_replica_cohort, .assemble_managed_replica_cohort, .reserve_managed_cohort_files, .advance_managed_table, .managed_table_readiness, .managed_table_enrollment_status, .seal_managed_table, .managed_table_point_route, .managed_table_range_plan, .advance_managed_table_grants, .publish_managed_table => true,
            .restore_coordinator_read, .restore_coordinator_progress, .restore_coordinator_receipt, .restore_coordinator_apply, .restore_coordinator_ack, .native_primary_restore_route, .observe_native_restore_publication, .restore_worker_apply => true,
            .transaction_session_read, .transaction_session_compare => true,
            .reserve_quepaxa_successor, .quepaxa_replacement_candidate, .quepaxa_successor_plan, .record_quepaxa_successor_readiness, .quepaxa_successor_ready_cut, .activate_quepaxa_successor => true,
            .backup_cohort_read, .backup_cohort_first, .backup_cohort_write => true,
            .sql_publication_advance, .sql_publication_collection_ack, .sql_publication_slot_control, .sql_publication_capture_work, .sql_graph_preparation_read, .sql_graph_preparation_admit, .sql_graph_preparation_outcome => true,
            .store_report_basis, .sql_relation_boot_read, .sql_relation_lifetime_page, .sql_relation_boot_submit => true,
            .resolve_many => |request| request.sql_principal != null,
            .sql_population_lineage => true,
            .sql_snapshot_cohort => |request| request.owner != null,
            .mutate => |request| request.mutation.action == .comment or request.mutation.sql_owner != null or request.mutation.sql_temporary_owner != null,
            .query_population_job, .query_population_prepare, .schema_validation_prepare, .schema_validation_status, .scope_retirement_prepare, .scope_retirement_submit, .scope_retirement_observation, .scope_retirement_work, .scope_retirement_manifest, .table_retirement_prepare, .table_retirement_submit, .table_retirement_receipt, .table_retirement_queue, .table_retirement_effects, .table_retirement_owner_work => true,
            .schema_validation_submit => |bytes| @import("../metadata/schema_validation/ledger.zig").requiresAdmissionAuthority(bytes),
            .sql_extension_snapshot, .sql_extension_mutate, .sql_extension_outcome, .sql_index_annotations, .sql_lock_read, .sql_lock_mutate, .sql_lock_outcome, .sql_prepared_read, .sql_prepared_mutate, .sql_prepared_outcome, .sql_restore_progress, .sql_restore_reserve, .sql_authorization_read, .sql_authorization_mutate, .sql_authorization_outcome, .sql_collation_snapshot, .sql_type_snapshot, .sql_type_bindings, .sql_type_mutate, .sql_type_outcome, .sql_cast_snapshot, .sql_cast_mutate, .sql_cast_outcome, .sql_catalog_prepare, .sql_catalog_mutate, .sql_catalog_outcome, .sql_native_index_prepare, .sql_native_index_mutate, .sql_native_index_outcome, .sql_trigger_snapshot, .sql_routine_snapshot, .sql_routine_mutate, .sql_routine_outcome, .sql_column_sequence_handoffs, .sql_sequence_prepare, .sql_sequence_counter_mutate, .sql_sequence_counter_outcome, .sql_view_mutate, .sql_sequence_snapshot, .sql_sequence_admission_head, .sql_sequence_mutate, .sql_sequence_outcome, .relation_replace, .relation_schema_mutate, .relation_description_mutate, .constraint_name_prepare, .constraint_name_check, .relational_index_status, .relational_index_prepare, .relational_index_begin, .native_memory_create, .native_memory_drop, .policy_definition_read => true,
            .sql_completion_reference_mutate, .lake_index_lifecycle_mutate, .setting_mutate, .policy_definition_mutate, .policy_publication_mutate, .policy_publication_begin, .fk_generation_publication_begin, .fk_generation_publication_mutate, .fk_initial_create_begin, .fk_initial_create_mutate, .store_root_enroll, .store_root_enrollment_status, .store_root_pq_pins, .managed_checkpoint_authority, .start_managed_checkpoint_policy, .activate_managed_checkpoint_policy, .change_managed_checkpoint, .native_raft_return_cutover => true,
            else => false,
        };
    }

    /// Additional body-bound read grant for principal or owner-sensitive
    /// catalog reads. The principal-independent policy publication stamp is
    /// deliberately excluded: its transport still requires an authenticated
    /// internal service, but ordinary table reads need no setting authority.
    pub fn requiresSettingAuthorityReadGrant(self: @This()) bool {
        return switch (self) {
            .sql_publication_capture_work, .sql_graph_preparation_read, .sql_graph_preparation_outcome => true,
            .sql_population_lineage => true,
            .sql_snapshot_cohort => |request| request.owner != null,
            .store_report_basis, .sql_relation_boot_read, .sql_relation_lifetime_page => true,
            .lake_index_lifecycle_read,
            .lake_source_owner_read,
            .lake_index_lifecycle_work,
            .setting_snapshot,
            .policy_snapshot,
            .policy_install_snapshot,
            .policy_publication_work,
            .scope_retirement_prepare,
            .scope_retirement_work,
            .scope_retirement_manifest,
            .scope_retirement_observation,
            .scope_retirement_submit,
            .table_retirement_prepare,
            .table_retirement_submit,
            .table_retirement_receipt,
            .table_retirement_queue,
            .table_retirement_effects,
            .table_retirement_owner_work,
            .sql_completion_ready,
            .sql_completion_reference,
            .fk_publication_completion,
            .fk_generation_publication_status,
            .fk_generation_publication_work,
            .fk_generation_publication_decision,
            .fk_generation_publication_source_decision,
            .relational_index_admission_status,
            .relational_index_owner_decision,
            .schema_validation_owner_read,
            .schema_validation_discover,
            .schema_validation_work,
            .schema_validation_receipt_read,
            .schema_validation_submit,
            .relational_index_owner_ack,
            .relational_index_owner_ack_status,
            .relational_index_publish_decide,
            .relational_index_publish_status,
            .relational_index_cancel,
            .relational_index_cancel_status,
            .relational_index_source_accept,
            .relational_index_source_complete,
            .relational_index_source_accept_status,
            .fk_initial_create_prepare,
            .query_population_job,
            .query_population_prepare,
            .fk_initial_child_decision,
            .fk_initial_create_status,
            .fk_generation_table_locked,
            .fk_initial_create_work,
            .fk_initial_parent_decision,
            => true,
            else => false,
        };
    }

    /// Calls whose native owners report the first possible durable effect.
    pub fn tracksSQLSubmission(self: @This()) bool {
        return switch (self) {
            // A boot claim can request a countersignature before proposal.
            // boot_service marks submission at the actual catalog proposal.
            .sql_relation_boot_submit => true,
            .transaction_session_compare, .sql_lock_mutate, .sql_prepared_mutate => true,
            .restore_coordinator_apply, .restore_coordinator_ack, .restore_worker_apply, .backup_cohort_write, .sql_graph_preparation_admit => true,
            .start_managed_checkpoint_policy, .activate_managed_checkpoint_policy, .change_managed_checkpoint, .prepare_native_primary_create, .prepare_native_primary_mounts, .publish_native_primary_routes, .advance_native_canceled_restore_range, .confirm_native_canceled_restore_drained_voter, .confirm_native_restore_range, .publish_native_restore_table, .begin_native_primary_retirement, .fence_native_primary_range, .advance_native_primary_retirement, .drain_native_primary_table, .release_native_primary_name, .drop_native_primary_table => true,
            .managed_table_file => |command| !command.requiresAdmin(),
            .query_population_job => true,
            .policy_definition_mutate, .policy_publication_begin, .policy_publication_mutate => true,
            .lake_index_lifecycle_mutate, .native_memory_drop, .setting_mutate, .sql_restore_progress, .sql_restore_reserve => true,
            .mutate, .native_memory_create, .resolver_authority_mutate, .sql_catalog_mutate, .sql_type_mutate, .relation_replace, .relation_schema_mutate, .relation_description_mutate, .fk_initial_create_begin, .fk_generation_publication_begin, .schema_validation_submit, .table_retirement_submit, .scope_retirement_submit => true,
            else => false,
        };
    }

    pub fn requiresSqlSnapshotCapability(self: @This()) bool {
        return self == .sql_cast_snapshot or self == .sql_routine_snapshot;
    }

    pub fn isMutation(self: @This()) bool {
        if (self == .transaction_session_read) return false;
        if (self == .transaction_session_compare) return true;
        if (self == .native_memory_drop) return !self.native_memory_drop.prepare;
        if (self == .resolver_authority_mutate) return true;
        if (self == .quepaxa_replica_admission or self == .quepaxa_replacement_candidate or self == .quepaxa_successor_plan or self == .quepaxa_successor_ready_cut) return false;
        if (self == .store_root_pq_pins or self == .managed_checkpoint_authority) return false;
        if (self == .backup_cohort_read or self == .backup_cohort_first) return false;
        if (self == .backup_cohort_write or self == .restore_coordinator_apply or self == .restore_coordinator_ack or self == .restore_worker_apply or self == .advance_native_canceled_restore_range or self == .confirm_native_canceled_restore_drained_voter or self == .confirm_native_restore_range or self == .publish_native_restore_table) return true;
        if (self == .restore_coordinator_read or self == .restore_coordinator_progress or self == .restore_coordinator_receipt or self == .native_primary_restore_route or self == .observe_native_restore_publication) return false;
        if (self == .sql_publication_capture_work or self == .sql_graph_preparation_read or self == .sql_graph_preparation_outcome or self == .sql_extension_snapshot or self == .sql_extension_outcome) return false;
        if (self == .sql_publication_advance or self == .sql_publication_collection_ack or self == .sql_publication_slot_control or self == .sql_graph_preparation_admit) return true;
        // The owner narrows visibility and requires a body-bound read grant;
        // capturing a cohort never mutates the catalog or its topology.
        if (self == .sql_snapshot_cohort or self == .sql_population_lineage) return false;
        if (self == .native_primary_drop_target or self == .native_primary_reclaim_cut or self == .native_primary_canceled_restore_reclaim_cut or self == .native_primary_canceled_restore_range or self == .native_primary_canceled_restore_mount) return false;
        if (self == .store_report_basis or self == .sql_relation_boot_read or self == .sql_relation_lifetime_page or self == .managed_table_readiness or self == .managed_table_enrollment_status or self == .managed_table_point_route or self == .managed_table_range_plan or self == .managed_cohort_attestation_scope or self == .managed_file_offer_assignment or self == .native_primary_preparation_cut or self == .native_primary_writer_cut or self == .native_primary_writer_resume_cut or self == .native_primary_point_route or self == .native_primary_backup_route or self == .native_primary_backup_plan or self == .native_primary_retirement_route or self == .native_primary_drain_scope or self == .verify_native_primary_retirement_support) return false;
        if (self == .query_population_job) return self.query_population_job.isMutation();
        if (self == .query_population_prepare) return false;
        return self == .managed_table_file or self == .reserve_managed_table or self == .admit_managed_replica_cohort or self == .schema_validation_submit or self == .mutate or self == .fk_initial_retirement_ack or self == .relational_index_owner_ack or self == .relational_index_publish_decide or self == .relational_index_cancel or self == .relational_index_source_accept or self == .relational_index_source_complete or
            (self != .managed_file_provision_ticket and self != .managed_raft_bootstrap_ticket and self != .managed_file_work_page and self != .sql_catalog_prepare and self != .sql_catalog_outcome and self != .sql_native_index_prepare and self != .sql_native_index_outcome and self != .resolve_many and self != .sql_index_annotations and self != .sql_lock_read and self != .sql_lock_outcome and self != .sql_prepared_read and self != .sql_prepared_outcome and self != .sql_authorization_read and self != .sql_authorization_outcome and self != .sql_collation_snapshot and self != .sql_type_snapshot and self != .sql_type_bindings and self != .sql_type_outcome and self != .sql_cast_snapshot and self != .sql_cast_outcome and self != .sql_trigger_snapshot and self != .sql_routine_snapshot and self != .sql_routine_outcome and self != .sql_column_sequence_handoffs and self != .schema_validation_prepare and self != .scope_retirement_prepare and self != .scope_retirement_observation and self != .scope_retirement_work and self != .scope_retirement_manifest and self != .table_retirement_prepare and self != .table_retirement_receipt and self != .table_retirement_queue and self != .table_retirement_effects and self != .table_retirement_owner_work and self != .schema_validation_status and self != .sql_sequence_counter_outcome and self != .sql_sequence_snapshot and self != .sql_sequence_admission_head and self != .sql_sequence_outcome and self != .policy_definition_read and self != .store_root_enrollment_status and self != .constraint_name_prepare and self != .constraint_name_check and self != .relational_index_status and self != .relational_index_prepare and self.requiresAdministrativeGrant());
    }

    pub fn isRelationalIndexOwnerCall(self: @This()) bool {
        return self == .relational_index_status or self == .relational_index_prepare or self == .relational_index_begin or self == .relational_index_admission_status or self == .relational_index_owner_decision or self == .relational_index_owner_ack or self == .relational_index_owner_ack_status or self == .relational_index_publish_decide or self == .relational_index_publish_status or self == .relational_index_cancel or self == .relational_index_cancel_status or self == .relational_index_source_accept or self == .relational_index_source_accept_status or self == .relational_index_source_complete;
    }

    pub fn responseContentType(self: @This()) []const u8 {
        return if (self == .schema_validation_owner_read) self.schema_validation_owner_read.contentType() else "application/json";
    }

    pub fn schemaValidationLookup(self: @This()) ?@import("../metadata/schema_validation/read.zig").Lookup {
        return switch (self) {
            .schema_validation_owner_read => |request| request.lookup,
            .schema_validation_receipt_read => |request| request.lookup,
            .schema_validation_status => |request| request.lookup,
            else => null,
        };
    }

    pub fn isSchemaValidationCall(self: @This()) bool {
        // Database retirement discovery crosses the same authenticated owner
        // boundary as the retirement journal; ordinary lock reads do not.
        if (self == .sql_lock_read and (self.sql_lock_read.database_work != null or self.sql_lock_read.abandoned_private != null)) return true;
        if (self == .scope_retirement_prepare or self == .scope_retirement_submit or self == .scope_retirement_observation or self == .scope_retirement_work or self == .scope_retirement_manifest) return true;
        return self == .table_retirement_submit or self == .table_retirement_receipt or self == .table_retirement_queue or self == .table_retirement_effects or self == .table_retirement_owner_work or self == .schema_validation_prepare or self == .schema_validation_submit or self == .schema_validation_discover or self == .schema_validation_work or (self == .sql_sequence_snapshot and self.sql_sequence_snapshot.prepare_retirement) or self.schemaValidationLookup() != null;
    }
};

test "system catalog schema validation administrative observations use the read transport without weakening authority" {
    // Only the tag is examined: request validation/authorization remains in
    // the actual transport and service. Preparing a cut may activate readers,
    // but neither this call nor a status read submits a schema mutation.
    const prepare: Call = .{ .schema_validation_prepare = undefined };
    const status: Call = .{ .schema_validation_status = undefined };
    for ([_]Call{ prepare, status }) |call| {
        try std.testing.expect(call.requiresAdministrativeGrant());
        try std.testing.expect(call.isSchemaValidationCall());
        try std.testing.expect(!call.isMutation());
    }
    const ordinary: Call = .{ .sql_sequence_snapshot = .{ .targets = &.{.{ .table = "counter" }} } };
    var retirement = ordinary;
    retirement.sql_sequence_snapshot.prepare_retirement = true;
    try std.testing.expect(!ordinary.isSchemaValidationCall());
    try std.testing.expect(retirement.isSchemaValidationCall());
    try std.testing.expect(retirement.requiresAdministrativeGrant());
    try std.testing.expect(!retirement.isMutation());
    // Both staged lifecycle writers report their native first-effect witness;
    // read-only framing/preflight failures must remain definite nonadmission.
    for ([_]Call{ .{ .schema_validation_submit = "" }, .{ .table_retirement_submit = "" } }) |submit| {
        try std.testing.expect(submit.isMutation());
        try std.testing.expect(submit.tracksSQLSubmission());
    }
}

test "sequence catalog calls bind administrative bodies and keep status reads nonmutating" {
    const a = std.testing.allocator;
    const sequence = @import("sequence_catalog.zig");
    const request: sequence.Mutation = .{ .admission = .{ .nonce = @splat(1), .head = 0 }, .target = .{ .table = "counter" }, .namespace_id = 2, .incarnation = @splat(7), .operation = .{ .create = .{ .options = .{} } } };
    const counter: sequence.CounterRequest = .{ .target = request.target, .namespace_id = 2, .sequence_id = 41, .incarnation = request.incarnation, .request = .{ .expected = .{ .generation = 1, .revision = 1, .last_value = 1, .is_called = false }, .request_id = @splat(1), .operation = .reserve } };
    for ([_]Call{ .sql_sequence_prepare, .{ .sql_sequence_snapshot = .{ .targets = &.{request.target} } }, .{ .sql_sequence_admission_head = {} }, .{ .sql_sequence_mutate = request }, .{ .sql_sequence_outcome = request }, .{ .sql_sequence_counter_mutate = counter }, .{ .sql_sequence_counter_outcome = counter } }) |call| {
        try std.testing.expect(call.requiresAdministrativeGrant());
        try std.testing.expectEqual(call == .sql_sequence_mutate or call == .sql_sequence_prepare or call == .sql_sequence_counter_mutate, call.isMutation());
        const bytes = try std.json.Stringify.valueAlloc(a, call, .{});
        defer a.free(bytes);
        var decoded = try std.json.parseFromSlice(Call, a, bytes, .{});
        defer decoded.deinit();
        try std.testing.expectEqual(std.meta.activeTag(call), std.meta.activeTag(decoded.value));
        if (decoded.value == .sql_sequence_mutate) try decoded.value.sql_sequence_mutate.validate();
        if (decoded.value == .sql_sequence_outcome) try decoded.value.sql_sequence_outcome.validate();
        if (decoded.value == .sql_sequence_snapshot) try decoded.value.sql_sequence_snapshot.validate();
        if (decoded.value == .sql_sequence_counter_mutate) try decoded.value.sql_sequence_counter_mutate.validate();
        if (decoded.value == .sql_sequence_counter_outcome) try decoded.value.sql_sequence_counter_outcome.validate();
    }
}

test "SQL COMMENT table descriptions are bounded administrative identity guarded mutations" {
    const a = std.testing.allocator;
    const request: RelationDescriptionMutation = .{
        .guard = .{ .target = .{ .name = "items" }, .logical_table = "items", .owner = .{ .table_id = 17, .schema_version = 1, .schema_digest = @splat(1), .kind = .table }, .incarnation = @splat(2) },
        .description = "a 'quoted' Ω",
    };
    const command: Call = .{ .relation_description_mutate = request };
    try std.testing.expect(command.requiresAdministrativeGrant());
    try std.testing.expect(command.isMutation());
    const encoded = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(encoded);
    var decoded = try std.json.parseFromSlice(Call, a, encoded, .{});
    defer decoded.deinit();
    try decoded.value.relation_description_mutate.validate();
    try std.testing.expectEqualStrings(request.description, decoded.value.relation_description_mutate.description);
    var invalid = request;
    invalid.description = "bad\x00text";
    try std.testing.expectError(error.InvalidCatalogMutation, invalid.validate());
    invalid.description = "\xff";
    try std.testing.expectError(error.InvalidCatalogMutation, invalid.validate());
    invalid = request;
    invalid.guard.owner.kind = .index;
    try std.testing.expectError(error.InvalidCatalogMutation, invalid.validate());
    const oversized = try a.alloc(u8, 1024 * 1024 + 1);
    defer a.free(oversized);
    invalid = request;
    invalid.description = oversized;
    try std.testing.expectError(error.CatalogCommandTooLarge, invalid.validate());
}

test "relational index publication ACK calls require body bound authority and distinguish mutations from status" {
    const abi = @import("antfly_runtime_abi");
    const VTable = struct { submit: *const fn (*const anyerror) anyerror!u64 };
    const Boundary = @import("antfly_local_sources").runtime_callback_abi.Boundary(VTable);
    const Callbacks = struct {
        fn submit(err: *const anyerror) anyerror!u64 {
            return err.*;
        }
        fn foreign(contract: *const abi.native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) abi.error_abi.Status {
            return Boundary.local_dispatch(contract, callback, args, output);
        }
    };
    for ([_]anyerror{ error.IndexOwnerReceiptChanged, error.InvalidIndexOwnerReceipt, error.MetadataMutationOutcomeUnknown }) |err| {
        try std.testing.expectError(err, Boundary.call("submit", &Callbacks.foreign, &Callbacks.submit, .{&err}));
    }
    const admission: Call = .{ .relational_index_admission_status = undefined };
    const beginning: Call = .{ .relational_index_begin = undefined };
    const preparation: Call = .{ .relational_index_prepare = undefined };
    const scoped_status: Call = .{ .relational_index_status = undefined };
    try std.testing.expect(!scoped_status.isMutation());
    try std.testing.expect(scoped_status.requiresAdministrativeGrant());
    try std.testing.expect(scoped_status.isRelationalIndexOwnerCall());
    try std.testing.expect(!preparation.isMutation());
    try std.testing.expect(preparation.requiresAdministrativeGrant());
    try std.testing.expect(preparation.isRelationalIndexOwnerCall());
    try std.testing.expect(beginning.isMutation());
    try std.testing.expect(beginning.requiresAdministrativeGrant());
    try std.testing.expect(beginning.isRelationalIndexOwnerCall());
    try std.testing.expect(!admission.isMutation());
    try std.testing.expect(admission.requiresSettingAuthorityReadGrant());
    try std.testing.expect(admission.isRelationalIndexOwnerCall());
    const ack: Call = .{ .relational_index_owner_ack = undefined };
    const status: Call = .{ .relational_index_owner_ack_status = undefined };
    const accept: Call = .{ .relational_index_source_accept = undefined };
    const accepted: Call = .{ .relational_index_source_accept_status = undefined };
    const completed: Call = .{ .relational_index_source_complete = undefined };
    const decide: Call = .{ .relational_index_publish_decide = undefined };
    const decided: Call = .{ .relational_index_publish_status = undefined };
    const cancel: Call = .{ .relational_index_cancel = undefined };
    const canceled: Call = .{ .relational_index_cancel_status = undefined };
    try std.testing.expect(cancel.isMutation());
    try std.testing.expect(!canceled.isMutation());
    for ([_]Call{ ack, status, accept, accepted, completed, decide, decided, cancel, canceled }) |call| {
        try std.testing.expect(call.requiresSettingAuthorityReadGrant());
        try std.testing.expect(!call.requiresAdministrativeGrant());
        try std.testing.expect(call.isRelationalIndexOwnerCall());
    }
    try std.testing.expect(ack.isMutation());
    try std.testing.expect(!status.isMutation());
    try std.testing.expect(accept.isMutation());
    try std.testing.expect(completed.isMutation());
    try std.testing.expect(!accepted.isMutation());
    try std.testing.expect(decide.isMutation());
    try std.testing.expect(!decided.isMutation());
}

test "system catalog policy publication status is a service-only read, not a setting grant" {
    const status: Call = .{ .policy_publication_status = 7 };
    try std.testing.expect(!status.isMutation());
    try std.testing.expect(!status.requiresAdministrativeGrant());
    try std.testing.expect(!status.requiresSettingAuthorityReadGrant());
    try std.testing.expect((Call{ .policy_publication_work = 0 }).requiresSettingAuthorityReadGrant());
    try std.testing.expect((Call{ .policy_install_snapshot = undefined }).requiresSettingAuthorityReadGrant());
    try std.testing.expect((Call{ .setting_snapshot = undefined }).requiresSettingAuthorityReadGrant());
    try std.testing.expect((Call{ .fk_generation_publication_status = undefined }).requiresSettingAuthorityReadGrant());
    try std.testing.expect((Call{ .policy_publication_begin = undefined }).requiresAdministrativeGrant());
}

test "system catalog schema validation reads bind projection and never serialize authority" {
    const a = std.testing.allocator;
    for ([_][]const u8{ "SVBI\x01\x00\x00\x00", "owner-command" }, [_]bool{ true, false }) |command, admin| {
        const submission: Call = .{ .schema_validation_submit = command };
        try std.testing.expect(submission.isMutation());
        try std.testing.expect(submission.isSchemaValidationCall());
        try std.testing.expectEqual(admin, submission.requiresAdministrativeGrant());
        try std.testing.expect(submission.requiresSettingAuthorityReadGrant());
        try std.testing.expect(!submission.isRelationalIndexOwnerCall());
    }
    var call: Call = .{ .schema_validation_owner_read = .{ .lookup = .{ .group = 21, .table = 7, .id = @splat(1), .metadata_incarnation = @splat('1'), .plan_digest = @splat(2) }, .ordinal = 0 } };
    try call.schema_validation_owner_read.validate();
    try std.testing.expect(call.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!call.requiresAdministrativeGrant());
    try std.testing.expect(!call.isMutation());
    try std.testing.expect(!call.isRelationalIndexOwnerCall());
    try std.testing.expectEqualStrings("application/json", call.responseContentType());
    call.schema_validation_owner_read.projection = .inputs;
    try std.testing.expectEqualStrings("application/octet-stream", call.responseContentType());
    const receipt: Call = .{ .schema_validation_receipt_read = .{ .lookup = call.schema_validation_owner_read.lookup, .expected = .admission } };
    try std.testing.expect(receipt.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!receipt.requiresAdministrativeGrant());
    try std.testing.expect(!receipt.isMutation());
    try std.testing.expect(!receipt.isRelationalIndexOwnerCall());
    try std.testing.expectEqualStrings("application/json", receipt.responseContentType());
    try std.testing.expectEqualDeep(call.schemaValidationLookup(), receipt.schemaValidationLookup());
    const bytes = try std.json.Stringify.valueAlloc(a, call, .{});
    defer a.free(bytes);
    var raw = try std.json.parseFromSlice(std.json.Value, a, bytes, .{});
    defer raw.deinit();
    try raw.value.object.getPtr("schema_validation_owner_read").?.object.put(raw.arena.allocator(), "schema_validation_authority", .{ .bool = true });
    const injected = try std.json.Stringify.valueAlloc(a, raw.value, .{});
    defer a.free(injected);
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(Call, a, injected, .{}));
    const receipt_bytes = try std.json.Stringify.valueAlloc(a, receipt, .{});
    defer a.free(receipt_bytes);
    var receipt_raw = try std.json.parseFromSlice(std.json.Value, a, receipt_bytes, .{});
    defer receipt_raw.deinit();
    try receipt_raw.value.object.getPtr("schema_validation_receipt_read").?.object.put(receipt_raw.arena.allocator(), "schema_validation_authority", .{ .bool = true });
    const injected_receipt = try std.json.Stringify.valueAlloc(a, receipt_raw.value, .{});
    defer a.free(injected_receipt);
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(Call, a, injected_receipt, .{}));
    call.schema_validation_owner_read.action = .install;
    try std.testing.expectError(error.InvalidGenerationPublication, call.schema_validation_owner_read.validate());
    call.schema_validation_owner_read.action = .begin;
    call.schema_validation_owner_read.ordinal = 4096;
    try std.testing.expectError(error.InvalidGenerationPublication, call.schema_validation_owner_read.validate());
}

test "system catalog relational index owner decision requires a body bound read grant and cannot mutate" {
    const call: Call = .{ .relational_index_owner_decision = .{ .table_id = 1, .group_id = 2, .id = @splat(3), .operation = .fence } };
    try std.testing.expect(call.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!call.requiresAdministrativeGrant());
    try std.testing.expect(!call.isMutation());
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(Call, std.testing.allocator,
        \\{"relational_index_owner_decision":{"table_id":1,"group_id":2,"id":[3,3,3,3,3,3,3,3,3,3,3,3,3,3,3,3],"operation":"fence","index_publication_authority":true}}
    , .{}));
}

test "store-root enrollment status is an admin-bound read, not a mutation" {
    const query: Call = .{ .store_root_enrollment_status = .{
        .metadata_incarnation = "0123456789abcdef0123456789abcdef".*,
        .node_id = 3,
        .store_id = 5,
        .root_incarnation = 7,
        .public_key = @splat(1),
    } };
    try std.testing.expect(query.requiresAdministrativeGrant());
    try std.testing.expect(!query.isMutation());
}

test "native lake lifecycle calls bind private read and mutation grants" {
    const read: Call = .{ .lake_index_lifecycle_read = 4 };
    const write: Call = .{ .lake_index_lifecycle_mutate = .{ .table_id = 4, .expected_revision = 7, .mutation = .{ .release = @splat(9) } } };
    try std.testing.expect(read.requiresSettingAuthorityReadGrant());
    const owner: Call = .{ .lake_source_owner_read = 4 };
    try std.testing.expect(owner.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!owner.requiresAdministrativeGrant());
    try std.testing.expect(!owner.isMutation());
    try std.testing.expect(!read.requiresAdministrativeGrant());
    try std.testing.expect(!read.isMutation());
    try std.testing.expect(write.requiresAdministrativeGrant());
    try std.testing.expect(write.isMutation());
    try std.testing.expect(!write.requiresSettingAuthorityReadGrant());
}

test "system catalog relation replacement requires a body-bound administrative mutation grant" {
    for ([_]Call{ .{ .constraint_name_prepare = undefined }, .{ .constraint_name_check = undefined } }) |prepare| {
        try std.testing.expect(prepare.requiresAdministrativeGrant());
        try std.testing.expect(!prepare.requiresSettingAuthorityReadGrant());
        try std.testing.expect(!prepare.isMutation());
    }
    const call: Call = .{ .relation_replace = undefined };
    try std.testing.expect(call.requiresAdministrativeGrant());
    try std.testing.expect(call.isMutation());
    try std.testing.expect(!call.requiresSettingAuthorityReadGrant());
    const schema: Call = .{ .relation_schema_mutate = undefined };
    try std.testing.expect(schema.requiresAdministrativeGrant());
    try std.testing.expect(schema.isMutation());
    try std.testing.expect(!schema.requiresSettingAuthorityReadGrant());
}

test "system catalog native memory ownership preserves the create wire tag and fences drop" {
    const a = std.testing.allocator;
    const LegacyCall = union(enum) { native_memory_create: Request };
    const create: Call = .{ .native_memory_create = .{ .mutation = .{ .action = .create, .kind = .table, .name = "memory_team" } } };
    const create_json = try std.json.Stringify.valueAlloc(a, create, .{});
    defer a.free(create_json);
    const decoded = try std.json.parseFromSlice(LegacyCall, a, create_json, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(.create, decoded.value.native_memory_create.mutation.action);

    var drop: Call = .{ .native_memory_drop = .{ .request = create.native_memory_create } };
    drop.native_memory_drop.request.mutation.action = .drop;
    try std.testing.expectError(error.Forbidden, drop.validateNativeMemoryMutation(.memory));
    drop.native_memory_drop.request.mutation.expected_resource_id = 42;
    try drop.validateNativeMemoryMutation(.memory);
    try std.testing.expectError(error.Forbidden, drop.validateNativeMemoryMutation(null));
    const drop_json = try std.json.Stringify.valueAlloc(a, drop, .{});
    defer a.free(drop_json);
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(LegacyCall, a, drop_json, .{}));
}

test "system catalog relation replacement wire retains exact owner and rejects identity changes" {
    const a = std.testing.allocator;
    const table: @import("../metadata/table_manager.zig").TableRecord = .{ .table_id = 7, .name = "physical" };
    var request: RelationReplacement = .{
        .guard = .{ .target = .{ .name = "idx" }, .logical_table = "logical", .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .index }, .incarnation = @splat(1) },
        .expected = table,
        .replacement = table,
    };
    try request.validate();
    const bytes = try std.json.Stringify.valueAlloc(a, Call{ .relation_replace = request }, .{});
    defer a.free(bytes);
    var parsed = try std.json.parseFromSlice(Call, a, bytes, .{});
    defer parsed.deinit();
    try parsed.value.relation_replace.validate();
    try std.testing.expect(parsed.value.relation_replace.guard.owner.eql(request.guard.owner));
    try std.testing.expectEqualStrings("logical", parsed.value.relation_replace.guard.logical_table);
    // Old peers cannot silently discard the guard and execute an ordinary CAS.
    const LegacyCall = union(enum) { resolve_many: ResolveMany, mutate: Request };
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(LegacyCall, a, bytes, .{}));
    request.replacement.table_id = 8;
    try std.testing.expectError(error.InvalidCatalogMutation, request.validate());
    request.replacement = table;
    request.replacement.name = "renamed";
    try std.testing.expectError(error.InvalidCatalogMutation, request.validate());
    request.replacement = table;
    request.guard.incarnation = @splat(0);
    try std.testing.expectError(error.InvalidCatalogMutation, request.validate());
}

test "system catalog resource comments require body bound admin forwarding for NULL removal" {
    const remove: Call = .{ .mutate = .{ .mutation = .{ .action = .comment, .kind = .namespace, .name = "public", .description = null } } };
    try std.testing.expect(remove.requiresAdministrativeGrant());
    const ordinary: Call = .{ .mutate = .{ .mutation = .{ .action = .create, .kind = .database, .name = "appdb" } } };
    try std.testing.expect(!ordinary.requiresAdministrativeGrant());
}

test "SQL authorization catalog transport binds principal reads and mutations to administrative grants" {
    const testing = std.testing;
    const calls = [_]Call{
        .{ .sql_authorization_read = .{} },
        .{ .sql_authorization_mutate = undefined },
        .{ .sql_authorization_outcome = undefined },
    };
    for (calls, [_]bool{ false, true, false }) |call, mutates| {
        try testing.expect(call.requiresAdministrativeGrant());
        try testing.expectEqual(mutates, call.isMutation());
    }
    const owned_table: Call = .{ .mutate = .{ .mutation = .{ .kind = .table, .action = .create, .name = "rows", .sql_owner = .bootstrap } } };
    try testing.expect(owned_table.requiresAdministrativeGrant());
    try testing.expect(owned_table.isMutation());
}

test "distributed txn prepared registry calls bind administrative authority and classify observations" {
    const calls = [_]Call{
        .{ .sql_prepared_read = .{ .gid = "" } },
        .{ .sql_prepared_read = .{ .receipt = @splat(1) } },
        .{ .sql_prepared_mutate = undefined },
        .{ .sql_prepared_outcome = undefined },
    };
    for (calls, [_]bool{ false, false, true, false }) |call, mutates| {
        try std.testing.expect(call.requiresAdministrativeGrant());
        try std.testing.expectEqual(mutates, call.isMutation());
    }
}

test "catalog object index annotation reads require body bound administrative transport without mutation authority" {
    const a = std.testing.allocator;
    const read: Call = .{ .sql_index_annotations = .{ .table_id = 7, .name = "status_idx" } };
    try std.testing.expect(read.requiresAdministrativeGrant());
    try std.testing.expect(!read.isMutation());
    try read.sql_index_annotations.validate();
    const bytes = try std.json.Stringify.valueAlloc(a, read, .{});
    defer a.free(bytes);
    var parsed = try std.json.parseFromSlice(Call, a, bytes, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("status_idx", parsed.value.sql_index_annotations.name.?);
    try std.testing.expectError(error.InvalidCatalogMutation, (domain.object_annotations.IndexDescriptionsRead{ .table_id = 0 }).validate());
}

test "table retirement manifest preparation is a body-bound administrative read without mutation authority" {
    const call: Call = .{ .table_retirement_prepare = undefined };
    try std.testing.expect(call.requiresAdministrativeGrant());
    try std.testing.expect(call.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!call.isMutation());
    try std.testing.expect(!call.isRelationalIndexOwnerCall());
}

test "schema validation command fence checks the begin plan without rebinding or copying owner inputs" {
    const a = std.testing.allocator;
    const Fence = @import("command_fence.zig").Fence;
    const fence: Fence = .{ .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 }, .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) }, .principal = @splat(5), .database = 1, .standalone = false };
    var other = fence;
    other.command.executor = @splat(9);
    const large = try a.alloc(u8, 64 * 1024);
    defer a.free(large);
    @memset(large, '"');
    // A projection fixture alone cannot be applied. The dispatch check must
    // only read begin.plan.schema_command_fence, never a nested lookalike.
    for ([_]?Fence{ fence, null, other }) |bound| {
        const manifest = try std.json.Stringify.valueAlloc(a, .{ .begin = .{
            .plan = .{ .before = .{ .schema_json = large, .command_fence = fence }, .schema_command_fence = bound },
            .preparations = .{.{ .schema_command_fence = fence }},
        } }, .{});
        defer a.free(manifest);
        const bytes = try a.alloc(u8, manifest.len + 48);
        defer a.free(bytes);
        @memset(bytes, 0);
        @memcpy(bytes[0..8], "SVBI\x01\x00\x00\x00");
        std.mem.writeInt(u32, bytes[8..12], @intCast(manifest.len), .little);
        @memcpy(bytes[16..][0..manifest.len], manifest);
        const input: Call = .{ .schema_validation_submit = bytes };
        if (std.meta.eql(bound, @as(?Fence, fence))) {
            const checked = try input.requireCommandFence(&fence);
            try std.testing.expect(checked.schema_validation_submit.ptr == bytes.ptr);
            try std.testing.expectError(error.InvalidCatalogMutation, input.withCommandFence(&other));
        } else {
            try std.testing.expectError(error.InvalidCatalogMutation, input.requireCommandFence(&fence));
            try std.testing.expectError(error.InvalidCatalogMutation, input.withCommandFence(&fence));
        }
    }
    for ([_][]const u8{ "SVBI\x01\x00\x00\x00", "{\"ack\":{}}" }) |unbound| {
        const input: Call = .{ .schema_validation_submit = unbound };
        try std.testing.expectError(error.InvalidCatalogMutation, input.requireCommandFence(&fence));
        _ = try input.requireCommandFence(null);
    }
}

test "SQL command fence binds forwarded identities and rejects substitution and unjournaled mutations" {
    const a = std.testing.allocator;
    try std.testing.expect(!(Call{ .sql_lock_read = undefined }).isMutation());
    try std.testing.expect(!(Call{ .sql_lock_outcome = undefined }).isMutation());
    try std.testing.expect((Call{ .sql_lock_mutate = undefined }).isMutation());
    const fence: @import("command_fence.zig").Fence = .{ .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 }, .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) }, .principal = @splat(5), .database = 1, .standalone = false };
    const call: Call = .{ .sql_sequence_mutate = .{ .admission = .{ .nonce = @splat(6), .head = 0 }, .incarnation = @splat(1), .target = .{ .table = "s" }, .namespace_id = 2, .operation = .{ .create = .{ .options = .{} } } } };
    try std.testing.expectError(error.InvalidCatalogMutation, call.requireCommandFence(&fence));
    const bound = try call.withCommandFence(&fence);
    try std.testing.expectEqualDeep(bound, try bound.requireCommandFence(&fence));
    const bytes = try std.json.Stringify.valueAlloc(a, bound, .{});
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(Call, a, bytes, .{});
    defer decoded.deinit();
    try std.testing.expectEqualDeep(fence, decoded.value.sql_sequence_mutate.admission.command_fence.?);
    try std.testing.expectEqualDeep(bound, try decoded.value.withCommandFence(&fence));
    var foreign = fence;
    foreign.command.executor = @splat(9);
    const observation: Call = .{ .sql_sequence_outcome = bound.sql_sequence_mutate };
    try std.testing.expectEqualDeep(observation, try observation.requireCommandFence(&foreign));
    try std.testing.expectEqualDeep(observation, try observation.withCommandFence(&foreign));
    try std.testing.expectError(error.InvalidCatalogMutation, bound.withCommandFence(&foreign));
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, (Call{ .relation_schema_mutate = .{ .guard = undefined, .schema_json = "{}" } }).withCommandFence(&fence));
    inline for (.{
        Call{ .setting_mutate = .{ .database_default = .{ .name = "timezone", .database = "app", .value = .{ .string = "UTC" } } } },
        Call{ .setting_mutate = .{ .role_default = .{ .name = "app.mode", .principal = "alice", .database = "", .value = .{ .string = "ready" } } } },
    }) |scoped| {
        try std.testing.expectError(error.InvalidCatalogMutation, scoped.requireCommandFence(&fence));
        const owned = try scoped.withCommandFence(&fence);
        try std.testing.expectEqualDeep(owned, try owned.requireCommandFence(&fence));
        try std.testing.expectError(error.InvalidCatalogMutation, owned.withCommandFence(&foreign));
        const scoped_json = try std.json.Stringify.valueAlloc(a, owned, .{});
        defer a.free(scoped_json);
        var scoped_decoded = try std.json.parseFromSlice(Call, a, scoped_json, .{});
        defer scoped_decoded.deinit();
        try std.testing.expectEqualDeep(owned, try scoped_decoded.value.requireCommandFence(&fence));
    }
    try std.testing.expectError(error.TableTopologyProtocolUpgradeRequired, (Call{ .setting_mutate = .{ .drop = "app.mode" } }).withCommandFence(&fence));
    try std.testing.expectEqualDeep(call, try call.withCommandFence(null));
    const old = call.sql_sequence_mutate.admission;
    const encoded = try std.json.Stringify.valueAlloc(a, old, .{});
    defer a.free(encoded);
    const legacy = try std.json.Stringify.valueAlloc(a, .{ .nonce = old.nonce, .head = old.head }, .{});
    defer a.free(legacy);
    try std.testing.expectEqualStrings(legacy, encoded);
}

test "SQL pgwire native completion mutations require administrative grant and mutation forwarding" {
    const write: Call = .{ .sql_completion_reference_mutate = undefined };
    try std.testing.expect(write.requiresAdministrativeGrant());
    try std.testing.expect(write.isMutation());
    try std.testing.expect(!write.requiresSettingAuthorityReadGrant());
    const read: Call = .{ .sql_completion_reference = @splat(1) };
    try std.testing.expect(read.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!read.isMutation());
}

test "SQL command fence catalog preparation cannot silently rebind a prepared native command" {
    const C = @import("catalog_mutations.zig");
    const fence: @import("command_fence.zig").Fence = .{ .backend = .{ .incarnation = @splat(1), .id = @splat(2), .fence = 1 }, .command = .{ .sequence = 1, .nonce = @splat(3), .executor = @splat(4) }, .database = 1, .principal = @splat(5), .standalone = false };
    var generation: @import("../metadata/fk_generation_publication.zig").Plan = undefined;
    generation.command_fence = null;
    const generation_call: Call = .{ .fk_generation_publication_begin = generation };
    try std.testing.expectError(error.InvalidCatalogMutation, generation_call.requireCommandFence(&fence));
    const bound_generation = try generation_call.withCommandFence(&fence);
    try std.testing.expectEqual(fence, bound_generation.fk_generation_publication_begin.command_fence.?);
    _ = try bound_generation.requireCommandFence(&fence);

    var initial: @import("../metadata/fk_generation_publication.zig").InitialCreatePlan = undefined;
    initial.command_fence = null;
    try std.testing.expectError(error.InvalidCatalogMutation, (Call{ .fk_initial_create_begin = initial }).requireCommandFence(&fence));
    initial.command_fence = fence;
    _ = try (Call{ .fk_initial_create_begin = initial }).requireCommandFence(&fence);
    var other = fence;
    other.command.sequence += 1;
    try std.testing.expectError(error.InvalidCatalogMutation, (Call{ .fk_initial_create_begin = initial }).requireCommandFence(&other));
    try std.testing.expectError(error.InvalidCatalogMutation, bound_generation.requireCommandFence(&other));
    var command: @import("../metadata/storage/raft_apply_contract.zig").SystemCatalogCommand = .{ .expected_revision = 1, .mutation = .{ .kind = .namespace, .action = .create, .name = "scoped" }, .sql_catalog_admission = .{ .request = .{ .nonce = @splat(6), .head = 0 }, .incarnation = @splat(1) } };
    try std.testing.expectError(error.InvalidCatalogMutation, (Call{ .sql_catalog_mutate = command }).withCommandFence(&fence));
    command.sql_catalog_admission.?.request.command_fence = fence;
    const call: Call = .{ .sql_catalog_mutate = command };
    try std.testing.expect(call.isMutation());
    try std.testing.expect(call.tracksSQLSubmission());
    try std.testing.expect(call.requiresAdministrativeGrant());
    try std.testing.expectEqualDeep(call, try call.requireCommandFence(&fence));
    var replacement = fence;
    replacement.command.executor = @splat(7);
    try std.testing.expectError(error.InvalidCatalogMutation, call.withCommandFence(&replacement));
    const reads = [_]Call{ .{ .sql_catalog_prepare = .{ .request = .{ .mutation = command.mutation }, .nonce = @splat(6), .command_fence = fence } }, .{ .sql_catalog_outcome = try C.observation(std.testing.allocator, command) } };
    for (reads) |read| {
        try std.testing.expect(read.requiresAdministrativeGrant());
        try std.testing.expect(!read.isMutation());
        try std.testing.expectEqualDeep(read, try read.requireCommandFence(&replacement));
    }
}

test "SQL scope retirement capture requires owner sensitive authority and cannot mutate" {
    const call: Call = .{ .scope_retirement_prepare = undefined };
    try std.testing.expect(call.requiresAdministrativeGrant());
    try std.testing.expect(call.requiresSettingAuthorityReadGrant());
    try std.testing.expect(call.isSchemaValidationCall());
    try std.testing.expect(!call.isMutation());
    try std.testing.expect(!call.tracksSQLSubmission());
}

test "SQL scope retirement database source reads preserve transport authority" {
    var ordinary: Call = .{ .sql_lock_read = .{
        .incarnation = @splat(1),
        .standalone = false,
        .actor = .{ .session_user = .bootstrap, .credential = "" },
        .database = 0,
        .discovery = "tenant_ops",
    } };
    try ordinary.sql_lock_read.validate();
    try std.testing.expect(!ordinary.isSchemaValidationCall());
    try std.testing.expect(ordinary.requiresAdministrativeGrant());
    try std.testing.expect(!ordinary.isMutation());

    ordinary.sql_lock_read.discovery = null;
    ordinary.sql_lock_read.database = 7;
    ordinary.sql_lock_read.database_work = .{ .wrap = true };
    try ordinary.sql_lock_read.validate();
    try std.testing.expect(ordinary.isSchemaValidationCall());
    try std.testing.expect(ordinary.requiresAdministrativeGrant());
    try std.testing.expect(!ordinary.isMutation());
    try std.testing.expect(!ordinary.tracksSQLSubmission());

    // Body classification cannot authorize a caller to impersonate the worker.
    ordinary.sql_lock_read.actor.current_role = .{ .kind = .role, .instance = @splat(2) };
    try std.testing.expectError(error.Forbidden, ordinary.sql_lock_read.validate());
}

test "SQL snapshot cohort owner requires body bound authority and keeps ordinary wire unchanged for SQL relation lifetime" {
    const a = std.testing.allocator;
    const ordinary: Call = .{ .sql_snapshot_cohort = .{ .database = "default" } };
    try std.testing.expect(!ordinary.requiresAdministrativeGrant());
    try std.testing.expect(!ordinary.isMutation());
    try std.testing.expect(!ordinary.tracksSQLSubmission());
    try std.testing.expect(!ordinary.requiresSettingAuthorityReadGrant());
    const bytes = try std.json.Stringify.valueAlloc(a, ordinary.sql_snapshot_cohort, .{});
    defer a.free(bytes);
    const Legacy = struct { database: []const u8 };
    var legacy = try std.json.parseFromSlice(Legacy, a, bytes, .{});
    defer legacy.deinit();
    try std.testing.expectEqualStrings("default", legacy.value.database);
    const scoped: Call = .{ .sql_snapshot_cohort = .{ .database = "default", .owner = .{ .issuer_node_id = 1, .connection_id = @splat(1), .wire_epoch = @splat(2), .execution_instance = @splat(3), .connection_generation = 1, .principal_digest = @splat(4) } } };
    try std.testing.expect(scoped.requiresAdministrativeGrant());
    try std.testing.expect(scoped.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!scoped.isMutation());
    try std.testing.expect(!scoped.tracksSQLSubmission());
}

test "graph preparation calls separate readonly vote authority from independent admission submission" {
    const graph = @import("graph_preparation.zig");
    const source: graph.Source = .{ .table_id = 7, .epoch = .{ .incarnation = @splat(1), .revision = 2 }, .schema_digest = @splat(2), .indexes = &.{.{ .name = "g", .digest = @splat(3) }} };
    const mutation: graph.Mutation = .{ .source = source, .admission = .{ .nonce = @splat(4), .head = 0 } };
    const calls = [_]Call{ .{ .sql_graph_preparation_read = source }, .{ .sql_graph_preparation_admit = mutation }, .{ .sql_graph_preparation_outcome = try graph.observation(std.testing.allocator, mutation) } };
    for (calls, 0..) |call, ordinal| {
        const writes = ordinal == 1;
        try std.testing.expect(call.requiresAdministrativeGrant());
        try std.testing.expectEqual(writes, call.isMutation());
        try std.testing.expectEqual(writes, call.tracksSQLSubmission());
        try std.testing.expectEqual(!writes, call.requiresSettingAuthorityReadGrant());
    }
}

test "privacy table record transport is a service read without mutation authority" {
    const read: Call = .{ .table_record_read = "private" };
    try std.testing.expect(!read.isMutation());
    try std.testing.expect(!read.requiresAdministrativeGrant());
}

test "SQL extension preparation and exact outcome observation do not bind a later mutation fence" {
    const snapshot: Call = .{ .sql_extension_snapshot = .{ .database = "default", .name = "sample", .namespace = "public" } };
    const outcome: Call = .{ .sql_extension_outcome = .{ .admission = .{ .nonce = @splat(1), .head = 0 }, .incarnation = @splat(2), .database = "default", .database_id = 1, .name = "sample", .digest = @splat(3), .operation = .create } };
    try std.testing.expect(!snapshot.isMutation());
    try std.testing.expect(!outcome.isMutation());
    try std.testing.expect(snapshot.requiresAdministrativeGrant());
    try std.testing.expect(outcome.requiresAdministrativeGrant());
    try std.testing.expectEqualDeep(snapshot, try snapshot.withCommandFence(null));
    try std.testing.expectEqualDeep(outcome, try outcome.requireCommandFence(null));
}

test "store report basis observation requires body bound administrative read authority without SQL submission" {
    const observation: Call = .{ .store_report_basis = 17 };
    try std.testing.expect(observation.requiresAdministrativeGrant());
    try std.testing.expect(observation.requiresSettingAuthorityReadGrant());
    try std.testing.expect(!observation.isMutation());
    try std.testing.expect(!observation.tracksSQLSubmission());
    const a = std.testing.allocator;
    const bytes = try std.json.Stringify.valueAlloc(a, observation, .{});
    defer a.free(bytes);
    var decoded = try std.json.parseFromSlice(Call, a, bytes, .{});
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u64, 17), decoded.value.store_report_basis);
}

test "SQL relation lifetime initial child proof buffers stay out of ordinary catalog calls" {
    const a = std.testing.allocator;
    const Initial = @import("../metadata/fk_generation_publication.zig").InitialCommand;
    const command: Initial = .{
        .plan_id = @splat(1),
        .child_table_id = 7,
        .action = .cancel,
        .expected_revision = 2,
    };
    try std.testing.expectEqual(@sizeOf(*const Initial), @sizeOf(@FieldType(Call, "fk_initial_create_mutate")));
    const old = try std.json.Stringify.valueAlloc(a, .{ .fk_initial_create_mutate = command }, .{});
    defer a.free(old);
    var parsed = try std.json.parseFromSlice(Call, a, old, .{});
    defer parsed.deinit();
    try parsed.value.fk_initial_create_mutate.validateShape();
    const current = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    defer a.free(current);
    try std.testing.expectEqualStrings(old, current);
}
