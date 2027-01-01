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

//! Storage-free metadata apply-store contract shared by the concrete kernel
//! owner and its opaque client. Keep backend types and implementation tests out
//! of this module so consumers do not regain the physical storage graph.

const std = @import("std");
const metadata = @import("../domain.zig");
const metadata_incarnation = @import("antfly_local_sources").metadata_incarnation;
const metadata_table_manager = @import("../table_manager.zig");
const topology_protocol = @import("../topology_protocol.zig");

/// Result of an aborting owner-side initial-FK admission transaction. Keep
/// expected CAS conflicts out of generic storage error statuses so the
/// storage-free control process can return a definite non-admission result.
pub const InitialFkPreflight = union(enum) {
    ready: [32]u8,
    generation_changed,
    catalog_exists,
    table_transition_active,
};

pub const AppliedMetadataCheckpoint = struct {
    commit_index: u64,
    input_kind: enum(u8) { committed_entries = 0, snapshot = 1 },
    input_bytes: u64,
    quepaxa_prefix: ?[32]u8 = null,

    pub fn fromInput(commit_index: u64, kind: @FieldType(@This(), "input_kind"), bytes: []const u8) @This() {
        return .{ .commit_index = commit_index, .input_kind = kind, .input_bytes = bytes.len };
    }
};

/// Scalar observation only. Native scan ownership and final publication
/// admission stay in the storage owner; receiving this is not apply authority.
pub const RelationPublicationEvidence = struct {
    state: @import("antfly_local_sources").system_catalog_relation_reconciliation.State,
    applied_index: u64,
    root: ?@import("antfly_local_sources").system_catalog_relation_reconciliation.Generation,
};

pub const TableTransitionFence = struct {
    generation: u64 = 0,
    active_count: u32 = 0,
    range_membership: topology_protocol.RangeMembershipAccumulator = .{},

    pub fn active(self: @This()) bool {
        return self.active_count != 0;
    }

    pub fn membership(self: @This(), table_id: u64) topology_protocol.RangeMembership {
        return self.range_membership.finish(table_id);
    }
};

/// The control loop must never fold a terminal marker into an older
/// partition. Keep this projection private to reconciliation so ordinary
/// provisioning consumers never see transition payloads.
pub const ReconciliationCatalog = struct {
    provisioning: @import("../restore_staging.zig").ProvisioningProjection,
    splits: []metadata.SplitTransitionRecord,
    merges: []metadata.MergeTransitionRecord,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.provisioning.deinit(alloc);
        for (self.splits) |record| metadata_table_manager.freeSplitTransitionRecord(alloc, record);
        alloc.free(self.splits);
        for (self.merges) |record| metadata_table_manager.freeMergeTransitionRecord(alloc, record);
        alloc.free(self.merges);
        self.* = undefined;
    }
};

pub const TableRestoreAdmission = struct {
    expected_transition_generation: u64,
    incarnation_generation: u64,
    already_applied: bool,
};

pub const TableDropProjection = struct {
    table: metadata.TableRecord,
    fence: TableTransitionFence,
    extension_owned: bool,
    range_group_ids: []u64,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.range_group_ids);
        metadata_table_manager.freeTable(alloc, self.table);
        self.* = undefined;
    }
};

pub const CatalogProjectionSnapshot = struct {
    metadata_incarnation: ?metadata_incarnation.MetadataClusterIncarnation,
    catalog_revision: u64,
    tables: []metadata.TableRecord,
    ranges: []metadata.RangeRecord,
};

pub const CatalogCursor = struct {
    metadata_incarnation: ?metadata_incarnation.MetadataClusterIncarnation,
    revision: u64,
};

/// One local metadata transaction: physical topology, logical names, extension
/// metadata, and the standby outbox share the same revision and durability fence.
/// Replacement/import is reserved for bootstrap; normal DDL sends touched rows.
pub const StandaloneCatalogUpdate = struct {
    pub const TableReplacement = struct {
        /// A compact exact-CAS proof avoids duplicating large legacy indexes.
        expected_indexes_digest: ?[32]u8 = null,
        expected: metadata.TableRecord,
        replacement: metadata.TableRecord,
    };

    replace: bool = false,
    tables: []const metadata.TableRecord = &.{},
    /// Explicit lifecycle CAS commands, not ordinary definition upserts.
    table_replacements: []const TableReplacement = &.{},
    ranges: []const metadata.RangeRecord = &.{},
    remove_tables: []const u64 = &.{},
    remove_ranges: []const u64 = &.{},
    auxiliary_json: ?[]const u8 = null,
    /// An exact physical-root proof for native schema finalization, or a
    /// binding-only first registration before any FK publication begins.
    native_owner: ?@import("../standalone_native_owner.zig").Binding = null,
    /// Local physical owner only. Pin the root before the first reporter
    /// CAS, independently of any signed reporter message.
    native_root_enrollment: ?[]const u8 = null,
    /// Signed startup-only reporter CAS for the already admitted native root.
    /// Possession cannot enroll a key or authorize a publication ACK.
    native_registration: ?@import("../standalone_native_owner.zig").Registration = null,
    native_restart: ?@import("../standalone_native_owner.zig").Restart = null,
    import_catalog: ?@import("antfly_local_sources").system_catalog_domain.State = null,
    /// Applied in the same local transaction as the standalone revision and
    /// mirrored outbox. Mutually exclusive with an ordinary logical delta.
    setting_command: ?@import("antfly_local_sources").system_catalog_settings.Command = null,
    policy_command: ?@import("antfly_local_sources").system_catalog_policies.Command = null,
    logical: ?struct {
        previous_revision: u64,
        delta: @import("antfly_local_sources").system_catalog_domain.Delta,
    } = null,
};

pub const ProjectionSignalKind = enum {
    metadata_incarnation,
    table,
    range,
    store,
    placement_intent,
    reconcile_lease,
    shuffle_join_lease,
    split_transition,
    merge_transition,
    schema_progress,
    restore_progress,
    restore_job,
    replication_source_status,
};

pub const ProjectionSignal = struct {
    kind: ProjectionSignalKind,
    metadata_group_id: u64,
    table_name: ?[]const u8 = null,
    table_id: u64 = 0,
    group_id: u64 = 0,
    store_id: u64 = 0,
    node_id: u64 = 0,
    /// False only when existing report payloads and observation clocks are unchanged.
    store_reports_changed: bool = true,
    /// Runtime references change group facts/clocks but retain runtime pages.
    store_runtime_changed: bool = true,
    /// Borrowed until the synchronous listener returns; null invalidates all groups.
    store_group_ids: ?[]const u64 = null,

    pub fn wakesRestoreWorker(self: ProjectionSignal) bool {
        return switch (self.kind) {
            .store => self.store_reports_changed,
            .restore_job, .schema_progress, .restore_progress => true,
            else => false,
        };
    }
};

pub const ProjectionListener = struct {
    ptr: *anyopaque,
    vtable: *const VTable,
    /// When set, the apply store brackets the durable commit and synchronous
    /// notification for matching projection changes with this listener's
    /// barrier callbacks. Correctness-sensitive consumers use this to
    /// serialize a short external publication step with the authoritative
    /// projection commit; ordinary listeners remain notification-only.
    commit_barrier_kind: ?ProjectionSignalKind = null,

    pub const VTable = struct {
        on_projection_signal: *const fn (ptr: *anyopaque, signal: ProjectionSignal) void,
        before_projection_commit: ?*const fn (ptr: *anyopaque) void = null,
        after_projection_commit: ?*const fn (ptr: *anyopaque) void = null,
    };

    pub fn onProjectionSignal(self: ProjectionListener, signal: ProjectionSignal) void {
        self.vtable.on_projection_signal(self.ptr, signal);
    }

    pub fn beginCommitBarrier(self: ProjectionListener) void {
        if (self.vtable.before_projection_commit) |begin| begin(self.ptr);
    }

    pub fn endCommitBarrier(self: ProjectionListener) void {
        if (self.vtable.after_projection_commit) |end| end(self.ptr);
    }

    pub fn validate(self: ProjectionListener) !void {
        const configured = self.commit_barrier_kind != null;
        if ((self.vtable.before_projection_commit != null) != configured or
            (self.vtable.after_projection_commit != null) != configured)
            return error.InvalidProjectionCommitBarrier;
    }
};

pub const CommittedKeySignal = struct {
    metadata_group_id: u64,
    key: []const u8,
};

pub const CommittedKeyListener = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        matches_key: *const fn (ptr: *anyopaque, signal: CommittedKeySignal) bool,
        on_committed_key: *const fn (ptr: *anyopaque, signal: CommittedKeySignal) void,
    };

    pub fn onCommittedKey(self: CommittedKeyListener, signal: CommittedKeySignal) void {
        if (!self.vtable.matches_key(self.ptr, signal)) return;
        self.vtable.on_committed_key(self.ptr, signal);
    }
};

/// Process-local token used to detach and drain one registered callback pair.
pub const LifecycleListenerRegistration = struct { id: u64 };

const system_catalog = @import("antfly_local_sources").system_catalog_domain;

pub const TableTopologyMutation = union(enum) {
    create: struct {
        expected_transition_generation: u64,
        table: metadata.TableRecord,
        ranges: []const metadata.RangeRecord,
    },
    drop: struct {
        table_id: u64,
        expected_name: []const u8,
        expected_transition_generation: u64,
        range_contract: struct {
            membership: topology_protocol.RangeMembership,
        },
    },
};

pub const ObjectDescriptionCommand = struct {
    request: @import("antfly_local_sources").system_catalog_domain.ObjectAnnotationRead,
    expected: @import("antfly_local_sources").system_catalog_domain.object_annotation_store.Expected,
    description: ?[]const u8,

    pub fn validate(self: @This()) !void {
        try self.request.validate();
        try @import("antfly_local_sources").system_catalog_domain.object_annotations.validateDescription(self.description);
        if (self.expected.object_id == 0 or self.expected.epoch.revision == 0 or std.mem.allEqual(u8, &self.expected.epoch.definition_digest, 0)) return error.InvalidCatalogMutation;
    }
    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.request.guard.deinitOwned(alloc);
        alloc.free(self.request.key.name);
        if (self.description) |description| alloc.free(description);
        self.* = undefined;
    }
};

pub const ColumnDescriptionCommand = struct {
    guard: @import("antfly_local_sources").system_catalog_domain.RelationMutationGuard,
    column: @import("antfly_local_sources").system_catalog_column_identities.Description,
    column_id: u64,
    epoch: @import("antfly_local_sources").system_catalog_column_identities.Epoch,

    pub fn validate(self: @This()) !void {
        try self.guard.validate();
        try self.column.validate();
        if (self.guard.owner.kind != .table or self.guard.hasDefinitionIntent() or self.column_id == 0 or std.mem.allEqual(u8, &self.epoch.digest, 0)) return error.InvalidCatalogMutation;
    }
    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        self.guard.deinitOwned(alloc);
        alloc.free(self.column.name);
        if (self.column.value) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const SystemCatalogCommand = struct {
    pub const creation_sources_version: u16 = 8;
    pub const last_ordinary_version: u16 = 9;

    /// Security labels have a distinct envelope. Its higher revision does
    /// not admit the gaps in between, or authorize a different payload.
    pub fn supportsEnvelopeVersion(revision: u16, security_label: bool) bool {
        if (security_label) return revision == @import("../../system_catalog/security_labels.zig").command_version;
        return revision >= 1 and revision <= last_ordinary_version;
    }

    version: u16 = 1,
    expected_revision: u64,
    mutation: system_catalog.Mutation,
    topology: ?TableTopologyMutation = null,
    placement_update: ?struct { expected: metadata.TableRecord, replacement: metadata.TableRecord } = null,
    constraint_name_admission: ?@import("antfly_local_sources").system_catalog_relation_names.constraint_naming.Admission = null,
    sql_view: ?@import("../../system_catalog/views.zig").Mutation = null,
    sql_relation: ?@import("../../system_catalog/relations.zig").Prepared = null,
    sql_security_label: ?@import("../../system_catalog/security_labels.zig").Prepared = null,
    sql_collation_ddl: ?struct {} = null,
    sql_catalog_admission: ?@import("../../system_catalog/catalog_mutations.zig").Admission = null,
    sql_subscription_ddl: ?struct {
        subscription_apply: ?bool = null,
        subscription_credential_issuer: ?bool = null,

        pub fn jsonStringify(self: @This(), writer: anytype) !void {
            try writer.beginObject();
            inline for (@typeInfo(@This()).@"struct".field_names) |field| {
                if (@field(self, field)) |value| {
                    try writer.objectField(field);
                    try writer.write(value);
                }
            }
            try writer.endObject();
        }
    } = null,
    sql_publication_ddl: ?@import("../../system_catalog/replication/logical_replication.zig").Request = null,
    sql_publication_advance: ?@import("../../system_catalog/replication/installation.zig").Command = null,
    sql_publication_collection_ack: ?@import("../../api/logical_replication_publisher_attestation.zig").CollectionReceipt = null,
    sql_publication_slot_control: ?@import("../../system_catalog/replication/decision_journal.zig").ControlRequest = null,
    sql_native_index: ?@import("../../system_catalog/native_indexes.zig").Mutation = null,
    sql_extension: ?@import("../../system_catalog/sql_extensions.zig").Mutation = null,
    sql_routine: ?@import("../../system_catalog/routines.zig").Mutation = null,
    sql_type: ?@import("../../system_catalog/named_types.zig").Mutation = null,
    sql_authorization: ?@import("../../system_catalog/authorization.zig").Mutation = null,
    sql_cast: ?@import("../../system_catalog/casts.zig").Mutation = null,
    sql_sequence: ?@import("../../system_catalog/sequence_catalog.zig").Mutation = null,
    column_sequences: []const @import("antfly_local_sources").system_catalog_column_sequences.Creation = &.{},
    creation_sources: []const system_catalog.RelationMutationGuard = &.{},
    /// Copy native column annotations at the same linearization point as CREATE.
    creation_comment_sources: []const u64 = &.{},
    creation_object_comments: []const system_catalog.object_annotations.Copy = &.{},

    pub fn validateCreationSources(self: SystemCatalogCommand) !void {
        try system_catalog.validateCreationSources(self.creation_sources);
        try system_catalog.validateCreationCommentSources(self.creation_sources, self.creation_comment_sources);
        try system_catalog.validateCreationObjectComments(self.creation_sources, self.creation_object_comments);
        if (self.creation_sources.len == 0) {
            if (self.version == creation_sources_version) return error.InvalidCatalogMutation;
            return;
        }
        if (self.version != creation_sources_version or self.mutation.kind != .table or self.mutation.action != .create or self.topology == null or self.topology.? != .create or self.placement_update != null or self.sql_view != null or self.sql_sequence != null or self.sql_extension != null or self.sql_routine != null or self.sql_type != null or self.sql_cast != null or self.sql_authorization != null or self.sql_native_index != null) return error.InvalidCatalogMutation;
    }

    pub fn jsonStringify(self: SystemCatalogCommand, writer: anytype) !void {
        if (self.sql_collation_ddl != null) {
            @import("../../system_catalog/catalog_mutations.zig").validate(self) catch return error.WriteFailed;
            return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_collation_ddl = self.sql_collation_ddl, .sql_catalog_admission = self.sql_catalog_admission });
        }
        if (self.sql_security_label != null) {
            @import("../../system_catalog/security_labels.zig").validateCommand(self) catch return error.WriteFailed;
            return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_security_label = self.sql_security_label, .sql_catalog_admission = self.sql_catalog_admission });
        }
        if (self.sql_subscription_ddl != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_subscription_ddl = self.sql_subscription_ddl, .sql_catalog_admission = self.sql_catalog_admission });
        if (self.sql_publication_ddl != null) {
            @import("../../system_catalog/catalog_mutations.zig").validate(self) catch return error.WriteFailed;
            return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_publication_ddl = self.sql_publication_ddl, .sql_catalog_admission = self.sql_catalog_admission });
        }
        if (self.sql_publication_slot_control != null) {
            @import("../../system_catalog/catalog_mutations.zig").validate(self) catch return error.WriteFailed;
            return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_publication_slot_control = self.sql_publication_slot_control });
        }
        if (self.sql_publication_collection_ack != null) {
            @import("../../system_catalog/catalog_mutations.zig").validate(self) catch return error.WriteFailed;
            return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_publication_collection_ack = self.sql_publication_collection_ack });
        }
        if (self.sql_publication_advance != null) {
            @import("../../system_catalog/catalog_mutations.zig").validate(self) catch return error.WriteFailed;
            return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_publication_advance = self.sql_publication_advance });
        }
        if (self.sql_catalog_admission != null and self.sql_relation != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_relation = self.sql_relation, .sql_catalog_admission = self.sql_catalog_admission });
        if (self.sql_catalog_admission != null and self.sql_view != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_view = self.sql_view, .sql_catalog_admission = self.sql_catalog_admission });
        if (self.sql_catalog_admission != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .topology = self.topology, .placement_update = self.placement_update, .constraint_name_admission = self.constraint_name_admission, .column_sequences = self.column_sequences, .creation_sources = self.creation_sources, .creation_comment_sources = self.creation_comment_sources, .creation_object_comments = self.creation_object_comments, .sql_catalog_admission = self.sql_catalog_admission });
        if (self.sql_native_index != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_native_index = self.sql_native_index });
        if (self.creation_object_comments.len != 0) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .topology = self.topology, .placement_update = self.placement_update, .constraint_name_admission = self.constraint_name_admission, .column_sequences = self.column_sequences, .creation_sources = self.creation_sources, .creation_comment_sources = self.creation_comment_sources, .creation_object_comments = self.creation_object_comments });
        if (self.creation_sources.len != 0) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .topology = self.topology, .placement_update = self.placement_update, .constraint_name_admission = self.constraint_name_admission, .column_sequences = self.column_sequences, .creation_sources = self.creation_sources, .creation_comment_sources = self.creation_comment_sources });
        if (self.sql_authorization != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_authorization = self.sql_authorization });
        if (self.sql_type != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_type = self.sql_type });
        if (self.sql_cast != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_cast = self.sql_cast });
        if (self.sql_extension != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_extension = self.sql_extension });
        if (self.sql_routine != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .sql_routine = self.sql_routine });
        if (self.column_sequences.len != 0) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .topology = self.topology, .placement_update = self.placement_update, .constraint_name_admission = self.constraint_name_admission, .sql_view = self.sql_view, .sql_sequence = self.sql_sequence, .column_sequences = self.column_sequences });
        if (self.sql_sequence != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .topology = self.topology, .placement_update = self.placement_update, .constraint_name_admission = self.constraint_name_admission, .sql_view = self.sql_view, .sql_sequence = self.sql_sequence });
        if (self.sql_view != null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .topology = self.topology, .placement_update = self.placement_update, .constraint_name_admission = self.constraint_name_admission, .sql_view = self.sql_view });
        // Keep legacy frames byte-for-byte shaped as before while capability
        // 34 is not activated. Old decoders must not see even a null new field.
        if (self.constraint_name_admission == null) return writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .topology = self.topology, .placement_update = self.placement_update });
        try writer.write(.{ .version = self.version, .expected_revision = self.expected_revision, .mutation = self.mutation, .topology = self.topology, .placement_update = self.placement_update, .constraint_name_admission = self.constraint_name_admission });
    }
};

pub const CatalogAdmission = struct { incarnation: [16]u8 = @splat(0), meta: system_catalog.Meta, placement_policy: system_catalog.PlacementPolicy = .{}, namespace_id: u64 = 0 };

pub fn transitionMutatesRelationSource(command: anytype) bool {
    return switch (command) {
        .apply_sql_prepared_transaction => |bytes| @import("../schema_reader_wire.zig").requiresSqlPreparedCatalogAtomicAdmission(bytes),
        .apply_system_catalog,
        .apply_schema_validation,
        .apply_table_retirement,
        .apply_scope_retirement,
        .apply_restore_staging,
        .reserve_sql_catalog_restore,
        .accept_sql_catalog_progress,
        .create_restore_job_with_staging,
        .apply_sql_completion_reference,
        .apply_fk_generation_publication,
        .begin_relational_index_publication,
        .decide_relational_index_publication,
        .ack_relational_index_publication,
        .apply_fk_initial_create,
        .reserve_managed_table,
        .publish_managed_table,
        .apply_managed_checkpoint_successor,
        .upsert_table,
        .compare_and_replace_table,
        .remove_table,
        .apply_table_topology,
        .apply_extension_lifecycle,
        .apply_extension_lifecycle_v2,
        => true,
        else => false,
    };
}

const store_report_update = @import("../store_report_update.zig");
pub const StandaloneRevisionState = struct {
    revision: u64,
    /// Last commit that might change the visible catalog projection.
    projection_revision: u64,
};

pub const TriggerPolicySchemaPreparation = struct {
    after: metadata.TableRecord,
    policy_pair: ?@import("antfly_local_sources").system_catalog_policies.SchemaPair = null,
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        if (self.policy_pair) |pair| return writer.write(.{ .after = self.after, .policy_pair = pair });
        try writer.write(.{ .after = self.after });
    }
};
const feed = @import("../changefeed_control.zig");
/// Expected alias-validation rejections retain their identity across the
/// independently compiled owner boundary without transporting Zig errors.
pub const TableIndexMutationValidation = @import("index_mutation_validation.zig").Result;

/// One native metadata transaction. Missing identity alone proves nothing
/// about whether a prospective learner has prior application history.
pub const StatementOwnerStatus = enum { verified, invalid, enrollment_required };

/// Durable metadata incarnation extension. Both consensus engines require
/// the complete native contract once any timeline has been reserved.
/// Tags 5..13 belonged to unreleased partial formats.
pub const StatementFormat = enum(u16) {
    none = 0,
    native = 14,
};

pub const StatementProtocolObservation = struct {
    state: enum { empty, unidentified, initialized },
    checkpoint: ?u64,
    incarnation: ?[32]u8,
    // The decoder requirement survives retirement of the last table.
    format: StatementFormat,
};

pub const PendingStatementPage = struct { after: u64, table: ?u64 };

/// Read-only discovery for a pending activated split. Placement comes
/// from the current voters. Neither this hint nor a route cache grants
/// permission to mutate an owner.
/// Only unresolved transitions from the transaction admission index. Ties
/// are possible because split and merge identifiers have separate key spaces.
pub const RangeWork = struct {
    split: ?metadata.SplitTransitionRecord = null,
    merge: ?metadata.MergeTransitionRecord = null,

    pub fn deinit(self: @This(), a: std.mem.Allocator) void {
        if (self.split) |row| metadata_table_manager.freeSplitTransitionRecord(a, row);
        if (self.merge) |row| metadata_table_manager.freeMergeTransitionRecord(a, row);
    }
};

pub const StatementSplitBase = struct {
    receipt: [124]u8,
    fence_generation: u64,
    ranges: []const @import("statement_activation.zig").Base.Range,
};

pub const SplitBasis = struct {
    /// Observed at initial planning only. Apply independently checks all
    /// current parents against the reservation's decoder tag and roster.
    mounted: bool = false,
    activation: [32]u8,
    generation: u64,
    active: bool,
    ranges: u64,
};

pub const StatementSplitStepCheck = struct {
    merge: bool = false,
    require_unfrozen: bool = false,
    freeze: ?[32]u8 = null,
    table: u64,
    transition: u64,
    activation: [32]u8,
    generation: u64,
    active: bool,
    record: [32]u8,
};

/// Process-local request only. Never place the keyring locator in the seed
/// topology, the exported logical catalog or any replication message.
pub const ProtectedCheckpointTarget = struct {
    path: []const u8,
    generation: []const u8,
    keyring_path: []const u8,

    pub fn valid(self: @This()) bool {
        return validPath(self.path) and validPath(self.keyring_path) and
            @import("../../storage/hot_standby/validation.zig").isIdentifier(self.generation);
    }

    fn validPath(path: []const u8) bool {
        return path.len > 0 and path.len <= 4096 and std.mem.indexOfScalar(u8, path, 0) == null;
    }
};

/// The first owner read may not know the incarnation yet. The name and
/// accepted digest still have to belong to the very same catalog snapshot.
pub const StatementPreparationSelection = struct {
    table: u64,
    name: []const u8,
    digest: [32]u8,
};

pub const StatementPreparationCheck = struct {
    table: u64,
    name: []const u8,
    incarnation: [32]u8,
    digest: [32]u8,
};

pub const CatalogProjectionRequest = union(enum) {
    statement_protocol: void,
    // Closed extension-family projections use the existing owned JSON CABI.
    // Preflight is read-only; the accepted mutation retains its decoder floor.
    sql_extension_registration_preflight: @import("../../extensions/mod.zig").PackageManifest,
    sql_extension_default_preflight: @import("../../extensions/mod.zig").sql_package.Promotion,
    sql_extension_control: []const u8,
    sql_extension_controls: void,
    sql_extension_snapshot: @import("../../system_catalog/sql_extensions.zig").SnapshotRequest,
    sql_extension_outcome: @import("../../system_catalog/sql_extensions.zig").OutcomeRequest,
    job_state_get: []const u8,
    job_state_scan: ?[]const u8,
    job_owner_count: []const u8,
    read_store: struct { store_id: u64, reports: bool },
    read_store_group_facts: u64,
    read_store_report_targets: struct { store_id: u64, group_ids: []const u64, full: bool, include_runtime: bool },
    catalog_graph_authority: @import("../../system_catalog/server_call.zig").GraphAuthority,
    catalog_read: system_catalog.Read,
    catalog_policy_definition: system_catalog.PolicyRead,
    catalog_export: void,
    catalog_checkpoint: []const u8,
    protected_catalog_checkpoint: ProtectedCheckpointTarget,
    export_protected_ha_checkpoint: ProtectedCheckpointTarget,
    catalog_checkpoint_projection: @import("../../system_catalog/projection.zig").Export.NativeCheckpoint,
    catalog_export_standalone_portable: void,
    sql_population_lineage: @import("../../system_catalog/server_call.zig").SqlPopulationLineageRequest,
    sql_snapshot_cohort: @import("../../system_catalog/server_call.zig").SqlSnapshotCohortRequest,
    catalog_list_tables: system_catalog.TableList,
    catalog_list_published_tables: system_catalog.TableList,
    privacy_due_table: i64,
    table_by_name: []const u8,
    catalog_meta: void,
    catalog_admission: system_catalog.Mutation,
    catalog_admission_bound: struct { mutation: system_catalog.Mutation, binding_guard: system_catalog.RelationMutationGuard },
    catalog_security_label_prepare: @import("../../system_catalog/catalog_mutations.zig").Preparation,
    catalog_selinux_authority: void,
    sql_collation_snapshot: @import("antfly_local_sources").sql_catalog.collations.SnapshotRequest,
    catalog_prepare: SystemCatalogCommand,
    catalog_bind_column_sequences: SystemCatalogCommand,
    catalog_column_sequence_handoffs: @import("../column_sequence_handoff.zig").Request,
    sql_sequence_admission_head: void,
    sql_column_identities: @import("antfly_local_sources").system_catalog_domain.RelationMutationGuard,
    sql_object_annotation: @import("antfly_local_sources").system_catalog_domain.ObjectAnnotationRead,
    relation_replacement_check: struct { guard: system_catalog.RelationMutationGuard, expected: metadata.TableRecord, replacement: metadata.TableRecord },
    trigger_policy_schema: struct { before: metadata.TableRecord, after: metadata.TableRecord },
    sql_index_annotations: @import("antfly_local_sources").system_catalog_domain.object_annotations.IndexDescriptionsRead,
    sql_sequence_snapshot: @import("../../system_catalog/sequence_catalog.zig").SnapshotRequest,
    /// Trusted host selected this private projection only after checking both
    /// retirement grants. The ordinary snapshot never acquires this authority.
    sql_sequence_retirement_snapshot: @import("../../system_catalog/sequence_catalog.zig").SnapshotRequest,
    sql_prepared_read: @import("../../system_catalog/prepared_transactions.zig").Read,
    sql_lock_read: @import("../../system_catalog/lock_authority.zig").Query,
    sql_lock_outcome: @import("../../system_catalog/lock_authority.zig").Request,
    sql_prepared_prepare: @import("../../system_catalog/prepared_transactions.zig").Mutation,
    sql_prepared_outcome: @import("../../system_catalog/prepared_transactions.zig").Mutation,
    sql_authorization_read: @import("../../system_catalog/authorization.zig").Read,
    sql_authorization_outcome: @import("../../system_catalog/authorization.zig").Observation,
    sql_type_snapshot: @import("../../system_catalog/named_types.zig").SnapshotRequest,
    sql_type_bindings: @import("../../system_catalog/named_types.zig").BindingsRequest,
    sql_type_outcome: @import("../../system_catalog/named_types.zig").OutcomeRequest,
    sql_cast_snapshot: @import("../../system_catalog/casts.zig").SnapshotRequest,
    sql_cast_outcome: @import("../../system_catalog/casts.zig").OutcomeRequest,
    sql_native_index_prepare: @import("../../system_catalog/native_indexes.zig").Preparation,
    sql_catalog_outcome: @import("../../system_catalog/catalog_mutations.zig").Observation,
    sql_native_index_outcome: @import("../../system_catalog/native_indexes.zig").OutcomeRequest,
    sql_routine_snapshot: @import("../../system_catalog/routines.zig").SnapshotRequest,
    sql_routine_outcome: @import("../../system_catalog/routines.zig").OutcomeRequest,
    sql_sequence_preflight: @import("../../system_catalog/sequence_catalog.zig").Mutation,
    sql_sequence_outcome: @import("../../system_catalog/sequence_catalog.zig").Mutation,
    sql_sequence_counter_preflight: @import("../../system_catalog/sequence_catalog.zig").CounterRequest,
    sql_sequence_counter_outcome: @import("../../system_catalog/sequence_catalog.zig").CounterRequest,
    catalog_resolve_table: system_catalog.Target,
    catalog_resolve_identity: system_catalog.Target,
    catalog_resolve_many: system_catalog.ResolveMany,
    /// Private host projection. An older kernel must reject the new tag
    /// before it can return identities without the requested policy status.
    catalog_storage_policy_status: system_catalog.ResolveMany,
    catalog_query_definition: []const u8,
    catalog_write_validation: []const u8,
    catalog_write_validation_revision: void,
    relation_source_tracking: void,
    relation_reconciliation_work: void,
    topology_activation: void,
    report_cursor: u64,
    planning_tables: void,
    read_control_stores: []const u64,
    owner_readiness: @import("../api.zig").OwnerReadinessRequest,
    decision_admission: @import("../api.zig").DecisionAdmissionRequest,
    owner_readiness_transitions: @import("../api.zig").OwnerReadinessRequest,
    report_baseline_progress: @import("../store_report_baseline.zig").ProgressQuery,
    report_baseline_fragment_admission: @import("../store_report_baseline.zig").Request,
    catalog_snapshot: void,
    sql_setting_mutation_cut: ?[]const u8,
    sql_setting_snapshot: @import("antfly_local_sources").system_catalog_settings.Scope,
    sql_policy_snapshot: struct { table_id: u64, principal: []const u8, database: []const u8, roles: []const []const u8 },
    sql_policy_install_snapshot: @import("antfly_local_sources").system_catalog_policies.InstallRequest,
    sql_policy_publication_status: u64,
    sql_policy_publication_work: u64,
    sql_policy_begin_command: @import("antfly_local_sources").system_catalog_policies.BeginRequest,
    sql_policy_definition_command: @import("antfly_local_sources").system_catalog_policies.Command,
    has_index_aliases: void,
    validate_table_index_mutation: struct { before: metadata.TableRecord, after: metadata.TableRecord },
    require_policy_index_mutation_allowed: u64,
    require_policy_topology_mutation_allowed: u64,
    sql_completion_reference: [16]u8,
    sql_completion_reference_preflight: []const u8,
    fk_publication_completion: @import("../fk_generation_publication.zig").CompletionRequest,
    fk_generation_publication_status: u64,
    fk_generation_publication_work: u64,
    fk_generation_publication_decision: @import("../fk_generation_publication.zig").DecisionRequest,
    fk_generation_publication_source_decision: @import("../fk_generation_publication.zig").SourceDecisionRequest,
    relational_index_owner_decision: @import("../relational_index/publication.zig").OwnerRequest,
    fk_initial_create_prepare: @import("../fk_generation_publication.zig").InitialCreatePrepareRequest,
    fk_generation_name_admission: @import("../fk_generation_publication.zig").Plan,
    table_retirement_work: @import("../retirement/table/ledger.zig").Lookup,
    table_retirement_queue: u64,
    table_retirement_effects: @import("../retirement/table/ledger.zig").Lookup,
    table_retirement_preflight: []const u8,
    table_retirement_publication_projection: @import("../retirement/table/ledger.zig").Lookup,
    table_retirement_receipt: @import("../retirement/table/receipt.zig").Request,
    scope_retirement_work: u64,
    store_report_basis: u64,
    native_schema_migration_ready: u64,
    quepaxa_replica_admission: @import("../initial_placement.zig").AdmissionRequest,
    native_return_cutover_digest: u64,
    native_return_reservation_digest: struct { group: u64, epoch: u64 },
    quepaxa_replacement_candidate: u64,
    quepaxa_pool_candidate: struct { group: u64, query: @import("../quepaxa_successor_plan.zig").RepairQuery },
    quepaxa_pending_successor: ?[]const u8,
    quepaxa_placement_reserved: u64,
    quepaxa_table_has_pending_successor: u64,
    quepaxa_has_pending_successor: u64,
    quepaxa_repair_candidate_page: @import("../quepaxa_successor_plan.zig").RepairQuery,
    quepaxa_store_probe_page: ?[]const u8,
    quepaxa_successor_plan: struct { group: u64, predecessor_epoch: u64 },
    quepaxa_successor_ready_cut: struct { group: u64, predecessor_epoch: u64, active: bool = false },
    sql_relation_boot: @import("../sql/relation_lifecycle/boots.zig").Query,
    sql_relation_boot_preflight: []const u8,
    sql_relation_lifetimes: @import("../sql/relation_lifecycle/lifetimes.zig").PageRequest,
    scope_retirement_manifest: @import("../retirement/scope/ledger.zig").Lookup,
    scope_retirement_preflight: []const u8,
    scope_retirement_observation: @import("../retirement/scope/wire.zig").Query,
    scope_retirement_prepare: struct { request: system_catalog.scope_retirement.Prepare, deadline_ns: ?u64 = null },
    table_retirement_prepare: struct { guard: system_catalog.RelationMutationGuard, deadline_ns: ?u64 = null },
    relation_create_prepare: struct { request: @import("../relation_create.zig").Request, purpose: @import("../relation_create.zig").Purpose, deadline_ns: ?u64 = null },
    fk_initial_create_prepare_with_deadline: struct { request: @import("../fk_generation_publication.zig").InitialCreatePrepareRequest, deadline_ns: ?u64 = null },
    constraint_name_prepare: struct { request: system_catalog.ConstraintNamePreparation, deadline_ns: ?u64 = null },
    constraint_name_check: struct { request: system_catalog.ConstraintNameCheck, deadline_ns: ?u64 = null },
    fk_initial_child_decision: @import("../fk_generation_publication.zig").InitialChildDecisionRequest,
    fk_initial_create_status: u64,
    fk_generation_table_locked: u64,
    fk_initial_create_work: u64,
    changefeed_control: feed.Id,
    changefeed_authority: void,
    changefeed_maintenance: struct { now: u64, after: ?feed.Id },
    changefeed_pressure: struct { now: u64, after: ?feed.Id },
    source_control: struct { table_id: u64, source_id: [32]u8 },
    source_checkpoint_actors: struct { owner_group: u64, after: ?@import("../source_legacy_intake.zig").CheckpointActor, unprepared: bool = false },
    legacy_source_intake: struct { table_id: u64, ordinal: u32, definition: [32]u8 },
    native_source_recovery_scope: struct { table_id: u64, ordinal: u32, definition: [32]u8 },
    capture_source_scope: @import("../source_scope_capture.zig").Query,
    pg_publication: struct { database: feed.Digest, name: []const u8 },
    fk_initial_retirement_page: @import("../fk_initial_retirement_wire.zig").PageRequest,
    store_root_control: @import("../fk_initial_retirement_wire.zig").Control,
    managed_table_file: @import("../managed_table_file.zig").Control,
    prepare_managed_table_reservation: @import("../managed_table_birth.zig").Request,
    managed_table_reservation_control: struct { bytes: []const u8, observe: bool },
    managed_range_authority: u64,
    managed_table_readiness: @import("../managed_table_birth.zig").ReadyRequest,
    next_managed_enrollment_work: ?u64,
    managed_table_setup_page: @import("../managed_table_birth.zig").AdvanceRequest,
    managed_table_enrollment_status: @import("../managed_table_birth.zig").EnrollmentStatusRequest,
    managed_table_point_route: @import("../managed_table_birth.zig").PointRouteRequest,
    managed_table_range_plan: @import("../managed_table_birth.zig").RangePlanRequest,
    managed_table_publish_control: struct { publish: @import("../managed_table_birth.zig").Publish, observe: bool },
    managed_table_grant_control: struct { update: @import("../managed_table_birth.zig").GrantRevisionUpdate, observe: bool },
    managed_table_seal_control: struct { ready: @import("../managed_table_birth.zig").Ready, observe: bool },
    managed_file_offer_assignment: @import("../managed_table_file.zig").TicketRequest,
    managed_cohort_file_work: @import("../managed_replica_cohort.zig").AssemblyRequest,
    managed_cohort_assembly_page: @import("../managed_replica_cohort.zig").CandidateQuery,
    managed_cohort_attestation_scope: @import("../managed_table_file.zig").TicketRequest,
    managed_file_provision_ticket: @import("../managed_table_file.zig").TicketRequest,
    managed_file_work_page: @import("../managed_table_file.zig").WorkRequest,
    managed_replica_cohort_control: struct { bytes: []const u8, observe: bool },
    native_primary_readiness_control: struct { bytes: []const u8, observe: bool },
    native_primary_mount_control: struct { bytes: []const u8, observe: bool },
    native_primary_mount_readiness: u64,
    native_primary_publication_plan: u64,
    native_primary_publication_control: struct { publication: @import("../native_primary_birth.zig").Publication, observe: bool },
    native_restore_range_control: struct { bytes: []const u8, observe: bool },
    native_restore_publication_plan: @import("../native_primary_birth.zig").RestorePublicationRequest,
    native_restore_publication_control: struct { publication: @import("../native_primary_birth.zig").Publication, observe: bool },
    observe_native_restore_publication: @import("../native_primary_birth.zig").RestorePublicationLookup,
    native_primary_point_route: @import("../native_primary_birth.zig").PointRouteRequest,
    native_primary_backup_route: @import("../native_primary_birth.zig").BackupRouteRequest,
    native_primary_backup_plan: []const u8,
    native_primary_restore_route: @import("../native_primary_birth.zig").RestoreRouteRequest,
    native_primary_drop_target: []const u8,
    native_primary_retirement_control: struct { publication: @import("../native_primary_birth.zig").Publication, observe: bool },
    native_primary_retirement_route: u64,
    native_primary_canceled_restore_work: ?@import("../native_primary_birth.zig").CanceledRestoreRange.WorkCursor,
    native_primary_canceled_restore_range: u64,
    native_primary_canceled_restore_mount: u64,
    native_primary_fenced_range: u64,
    native_primary_drain_endpoints: @import("../native_primary_birth.zig").Publication,
    native_primary_drained_store_control: struct { bytes: []const u8, observe: bool },
    native_canceled_restore_drained_control: struct { bytes: []const u8, observe: bool },
    native_primary_release_control: struct { publication: @import("../native_primary_birth.zig").Publication, observe: bool },
    native_primary_drain_scope: @import("../native_primary_birth.zig").Retirement.DrainRequest,
    native_primary_retirement_progress: @import("../native_primary_birth.zig").Publication,
    native_primary_fenced_range_control: struct { bytes: []const u8, observe: bool },
    native_primary_verify_retirement_support: @import("../native_primary_readiness.zig").RetirementSupport,
    native_primary_birth_control: struct { bytes: []const u8, observe: bool },
    native_primary_preparation_cut: u64,
    native_primary_writer_cut: u64,
    native_primary_writer_resume_cut: u64,
    native_primary_reclaim_cut: @import("../native_primary_birth.zig").Retirement.ReclaimRequest,
    native_primary_canceled_restore_reclaim_cut: @import("../native_primary_birth.zig").Retirement.ReclaimRequest,
    native_primary_create_plan: @import("../table_manager.zig").TableRecord,
    native_primary_restore_plan: @import("../native_primary_birth.zig").RestorePlanRequest,
    native_primary_table_readiness: u64,
    fk_initial_parent_decision: @import("../fk_generation_publication.zig").DecisionRequest,
    // Additive owned JSON projections; no storage handles cross this boundary.
    schema_reader_floor: void,
    standalone_revision_state: void,
    standalone_native_reporter_observation: @import("../standalone_native_owner.zig").Registration,
    standalone_native_reporter_progress: u64,
    consensus_member_pin: struct { incarnation: [32]u8, member: @import("../initial_placement.zig").Genesis.Member },
    consensus_quorum_enrolled: struct { incarnation: [32]u8, members: []const @import("../initial_placement.zig").Genesis.Member },
    standalone_native_reporter_pq_key_id: @import("../store_root_enrollment.zig").Identity,
    standalone_native_owner_binding: void,
    relational_index_status: @import("../relational_index/publication.zig").StatusRequest,
    relational_index_prepare: @import("../relational_index/publication.zig").PrepareRequest,
    relational_index_placement_decoder: u64,
    relational_index_admission_status: @import("../relational_index/publication.zig").AdmissionRequest,
    relational_index_begin_preflight: @import("../relational_index/publication.zig").BeginRequest,
    relational_index_publish_preflight: @import("../relational_index/publication.zig").DecidePublish,
    relational_index_publish_status: @import("../relational_index/publication.zig").DecidePublish,
    relational_index_cancel_preflight: @import("../relational_index/publication.zig").CancelDecision,
    relational_index_cancel_status: @import("../relational_index/publication.zig").CancelDecision,
    relational_index_owner_ack_status: @import("../relational_index/publication.zig").Ack,
    relational_index_owner_ack_preflight: []const u8,
    relational_index_source_accept_status: @import("../relational_index/delivery_journal.zig").Query,
    relational_index_source_accept_preflight: []const u8,
    relational_index_source_complete_preflight: []const u8,
    relational_index_work: @import("../relational_index/work.zig").Query,
    validate_store_root_enrollment_protocol: void,
    /// This private projection returns owned raw bytes rather than a JSON
    /// envelope, preserving ASVI frames across the isolated-owner boundary.
    schema_validation_owner_read: @import("../schema_validation/read.zig").OwnerReadRequest,
    schema_validation_discover: @import("../schema_validation/read.zig").DiscoveryRequest,
    schema_validation_work: @import("../schema_validation/work.zig").Query,
    schema_validation_publication_projection: @import("../schema_validation/read.zig").Lookup,
    schema_validation_prepare: @import("../schema_validation/admission.zig").Request,
    schema_validation_status: @import("../schema_validation/admission.zig").StatusRequest,
    schema_validation_receipt_read: @import("../schema_validation/receipt.zig").Request,
    sql_publication_capture_work: @import("../../system_catalog/replication/installation.zig").WorkRequest,

    sql_graph_preparation_read: @import("../../system_catalog/graph_preparation.zig").Source,
    sql_graph_preparation_outcome: @import("../../system_catalog/graph_preparation.zig").Observation,
    sql_trigger_snapshot: @import("../../system_catalog/trigger_snapshot.zig").Request,
    has_index_alias_lifecycle_state: void,
    statement_base: struct { incarnation: [32]u8, table: u64, ids: []const u64 },
    statement_fresh_page: u64,
    statement_split_page: u64,
    // The raw decision is empty if absent. Delivery prefixes the
    // count and both enrolled key pins for each selected parent.
    // Partition keys need not be UTF-8.
    statement_split_basis: u64,
    statement_split_parents: struct { table: u64, generation: u64, activation: [32]u8, ids: []const u64 },
    statement_split_base: struct { table: u64, ids: []const u64 },
    statement_split_freeze: u64,
    statement_split_decision: u64,
    statement_split_delivery: struct { table: u64, receiver: u64, expected: [32]u8 },
    statement_split_matches: StatementSplitStepCheck,
    statement_split_published: struct { table: u64, decision: [32]u8 },
    statement_activation_matches: struct { table: u64, receipt: [124]u8 },
    statement_page_matches: @import("statement_evidence.zig").PageProbe,
    statement_signer_pin: @import("statement_activation.zig").SignerClaim,
    statement_owner_proof: struct {
        table: u64,
        shard: u64,
        challenge: [32]u8,
        proof: *const @import("statement_activation.zig").OwnerProof,

        // Borrow the large proof so every unrelated projection stays
        // small. Serialize its value with the canonical statement codec.
        pub fn nativeJsonStringify(self: @This(), writer: anytype) @TypeOf(writer.*).Error!void {
            try writer.write(.{ .table = self.table, .shard = self.shard, .challenge = self.challenge, .proof = self.proof.* });
        }
    },
    statement_preparation: u64,
    statement_preparation_for_install: StatementPreparationSelection,
    statement_preparation_matches: StatementPreparationCheck,
    policy_create_has_capacity: void,
    native_restore_manifest_required: void,
    managed_raft_bootstrap_ticket: @import("../managed_table_file.zig").TicketRequest,

    pub fn jsonStringify(self: *const @This(), writer: anytype) !void {
        return @import("../../system_catalog/tagged_request.zig").write(self, writer);
    }

    pub fn jsonParse(allocator: std.mem.Allocator, source: anytype, options: std.json.ParseOptions) !@This() {
        return @import("../../system_catalog/tagged_request.zig").parse(@This(), allocator, source, options);
    }
};

test "metadata raft apply store statement frontier carries owner evidence through the native projection encoder" {
    const a = std.testing.allocator;
    const activation = @import("statement_activation.zig");
    const proof: activation.OwnerProof = .{
        .term = 9,
        .primary_root = 11,
        .placement = .{ .node = 1, .store = 3, .replica = 4, .version = 5, .root = 7 },
        .signature = activation.Seal.fixture(17),
    };
    const Input = @FieldType(CatalogProjectionRequest, "statement_owner_proof");
    const request: Input = .{ .table = 12, .shard = 16, .challenge = @splat(19), .proof = &proof };
    const direct = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(direct);
    var out = std.Io.Writer.Allocating.init(a);
    defer out.deinit();
    var stream: std.json.Stringify = .{ .writer = &out.writer, .options = .{} };
    try @import("antfly_local_sources").storage_db_relational_integrity_json.write(request, &stream);
    try std.testing.expectEqualSlices(u8, direct, out.written());
    var decoded = try std.json.parseFromSlice(Input, a, out.written(), .{});
    defer decoded.deinit();
    try std.testing.expectEqualDeep(proof, decoded.value.proof.*);
}

test "system catalog creation sources have a distinct strict command version" {
    const guard: system_catalog.RelationMutationGuard = .{ .target = .{ .name = "source" }, .logical_table = "source", .owner = .{ .table_id = 7, .schema_version = 1, .schema_digest = @splat(1), .kind = .table }, .incarnation = @splat(1) };
    var command: SystemCatalogCommand = .{ .version = SystemCatalogCommand.creation_sources_version, .expected_revision = 0, .mutation = .{ .kind = .table, .action = .create, .name = "destination" }, .topology = .{ .create = .{ .expected_transition_generation = 0, .table = .{ .name = "table:42", .table_id = 42 }, .ranges = &.{} } }, .creation_sources = &.{guard} };
    try command.validateCreationSources();
    command.version = 3;
    try std.testing.expectError(error.InvalidCatalogMutation, command.validateCreationSources());
    command.creation_sources = &.{};
    command.version = SystemCatalogCommand.creation_sources_version;
    try std.testing.expectError(error.InvalidCatalogMutation, command.validateCreationSources());
    // The preceding callable/type/authorization command versions remain
    // independent; a definition read set cannot reinterpret their envelopes.
    for ([_]u16{ 1, 2, 3, 4, 5, 6, 7 }) |version| {
        command.version = version;
        try command.validateCreationSources();
    }
}

test "graph preparation private projection selectors fail closed against strict older owner readers" {
    const graph = @import("../../system_catalog/graph_preparation.zig");
    const OlderProjectionRequest = union(enum) {
        sql_trigger_snapshot: @import("../../system_catalog/trigger_snapshot.zig").Request,
    };
    const source: graph.Source = .{ .table_id = 7, .epoch = .{ .incarnation = @splat(1), .revision = 2 }, .schema_digest = @splat(2), .indexes = &.{.{ .name = "g", .digest = @splat(3) }} };
    const mutation: graph.Mutation = .{ .source = source, .admission = .{ .nonce = @splat(4), .head = 0 } };
    const a = std.testing.allocator;
    for ([_]CatalogProjectionRequest{ .{ .sql_graph_preparation_read = source }, .{ .sql_graph_preparation_outcome = try graph.observation(a, mutation) } }) |request| {
        const bytes = try std.json.Stringify.valueAlloc(a, request, .{});
        defer a.free(bytes);
        // This is the exact strict tagged-union parser used by the existing
        // generic C ABI projection receiver, not permissive feature probing.
        try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(OlderProjectionRequest, a, bytes, .{}));
    }
}

test "row-policy coupled schema private preparation uses strict JSON control projection" {
    const a = std.testing.allocator;
    const Older = union(enum) { catalog_meta: void };
    const request: CatalogProjectionRequest = .{ .trigger_policy_schema = .{ .before = .{ .table_id = 7, .name = "table:pair", .schema_json = "{}" }, .after = .{ .table_id = 7, .name = "table:pair", .schema_json = "{}" } } };
    const bytes = try std.json.Stringify.valueAlloc(a, request, .{});
    defer a.free(bytes);
    try std.testing.expectError(error.UnknownField, std.json.parseFromSlice(Older, a, bytes, .{}));
}
