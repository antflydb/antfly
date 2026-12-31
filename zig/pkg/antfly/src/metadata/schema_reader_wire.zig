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

//! Fixed-memory decoder admission for table requirements nested in catalog,
//! FK and restore envelopes. Schema/row strings are validated but never copied.
const std = @import("std");
const record_reader = @import("antfly-json").records;

/// A malformed control envelope cannot safely advertise its feature subset.
/// Scan once with bounded memory before choosing a historical decoder floor.
/// Opaque strings are checked as JSON tokens, never decoded into another DOM.
pub fn requiresStrongestDecoder(bytes: []const u8) bool {
    if (bytes.len > 64 * 1024 * 1024) return true;
    var buffer: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    var scanner = std.json.Scanner.initCompleteInput(fixed.allocator(), bytes);
    defer scanner.deinit();
    if ((scanner.peekNextTokenType() catch return true) != .object_begin) return true;
    var depth: usize = 0;
    while (true) switch (scanner.next() catch return true) {
        .object_begin, .array_begin => {
            depth += 1;
            if (depth >= 128) return true;
        },
        .object_end, .array_end => {
            if (depth == 0) return true;
            depth -= 1;
        },
        .end_of_document => return depth != 0,
        else => {},
    };
}

/// Canonical SQL job purpose and captured source attachments select the
/// TRUNCATE proof decoder before admission, even if a malformed producer
/// omitted the preparation bytes.
/// This is a bounded sender projection, not metadata execution authority.
pub fn requiresSqlTruncatePreparation(job_json: []const u8, plan_json: []const u8) bool {
    if (job_json.len > 64 * 1024 or plan_json.len > 32 * 1024 * 1024) return true;
    var region: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer region.deinit();
    const a = region.allocator();
    const Header = struct { source_kind: []const u8 = "", idempotency_namespace: []const u8 = "" };
    const header = record_reader.parseFromSliceLeaky(Header, a, job_json, .{ .ignore_unknown_fields = true }) catch return true;
    if (!std.mem.eql(u8, header.source_kind, "empty_generation") or !std.mem.startsWith(u8, header.idempotency_namespace, "sql-truncate:")) return false;
    const TruncatePlanProjection = struct {
        targets: []const struct { replace: ?struct { table: struct { schema_json: []const u8 = "" } } = null },
    };
    const plan = record_reader.parseFromSliceLeaky(TruncatePlanProjection, a, plan_json, .{ .ignore_unknown_fields = true, .max_value_len = 32 * 1024 * 1024 }) catch return true;
    for (plan.targets) |target| if (target.replace) |old| {
        if (@import("restore_staging.zig").hasTruncateAttachments(a, old.table.schema_json) catch return true) return true;
    };
    return false;
}

pub fn requiresTruncatePreparation(bytes: []const u8) bool {
    return requiresMarker(bytes, "truncate_preparation");
}

pub fn requiresRestoreAudienceBindings(bytes: []const u8) bool {
    return requiresMarker(bytes, "audience_bindings");
}

pub fn requiresRestoreSingleAudienceBinding(bytes: []const u8) bool {
    return requiresMarkerProjection(bytes, "audience_bindings", .single_item_array);
}

pub fn sqlRelationBootDecoderVersion(bytes: []const u8) u16 {
    const protocol = @import("topology_protocol.zig");
    // A signed settlement still needs its own higher apply and replay
    // floor. A malformed or oversized envelope never selects a lower one.
    if (requiresMarker(bytes, "settle_lost_native")) return protocol.lost_native_settlement_version;
    return if (requiresMarker(bytes, "sql_binding_mldsa87") or requiresMarker(bytes, "boot_mldsa87")) @import("hybrid_proof.zig").Policy.sql_binding.version() else protocol.sql_relation_persistence_version;
}

pub fn requiresHybridIndexDelivery(bytes: []const u8) bool {
    return requiresMarker(bytes, "@index-delivery");
}

/// Index and schema receipts share the initialized physical image proof.
/// A standalone owner or a null pin does not require that decoder.
pub fn requiresNativeOwnerPin(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_pin");
}

pub fn indexDeliveryDecoderVersion(bytes: []const u8) u16 {
    const protocol = @import("topology_protocol.zig");
    if (requiresNativeOwnerPin(bytes)) return protocol.index_command_fence_version;
    return if (requiresHybridIndexDelivery(bytes)) @import("hybrid_proof.zig").Policy.index_publication.version() else if (requiresQuePaxaIndexDelivery(bytes)) protocol.quepaxa_index_delivery_version else protocol.index_delivery_version;
}

pub fn indexOwnerAckDecoderVersion(bytes: []const u8) u16 {
    const protocol = @import("topology_protocol.zig");
    if (requiresNativeOwnerPin(bytes)) return protocol.index_command_fence_version;
    return if (requiresMarker(bytes, "@index-owner-ack")) @import("hybrid_proof.zig").Policy.index_publication.version() else if (requiresQuePaxaPrefix(bytes)) protocol.quepaxa_index_receipt_version else protocol.index_publication_head_version;
}

pub fn requiresNativeRestoreMldsa87(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_restore_mldsa87");
}

pub fn requiresNativeDropSettlement(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_drop_settlement");
}

test "restore staging metadata selector finds singleton audience bindings" {
    for ([_][]const u8{
        "{}",
        "{\"audience_bindings\":null}",
        "{\"audience_bindings\":[]}",
        "{\"audience_bindings\":[{},{}]}",
        "{\"schema_json\":\"audience_bindings\",\"other\":[{}]}",
    }) |legacy| try std.testing.expect(!requiresRestoreSingleAudienceBinding(legacy));
    for ([_][]const u8{
        "{\"plan\":{\"audience_bindings\":[{\"source_table\":7,\"target_table\":17}]}}",
        "{\"audience_\\u0062indings\":[{}]}",
        "{\"audience_bindings\":[}",
    }) |current| try std.testing.expect(requiresRestoreSingleAudienceBinding(current));
}

pub fn requiresCoupledSchemaPolicy(bytes: []const u8) bool {
    return requiresMarker(bytes, "schema_pair") or requiresMarker(bytes, "policy_pair");
}

pub fn requiresSqlAuthorization(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_authorization") or requiresMarker(bytes, "sql_owner");
}

/// A comment is a tagged type operation. Inspect structural keys only: user
/// annotation text and opaque source strings cannot raise or hide this floor.
pub fn requiresTypeRetirement(bytes: []const u8) bool {
    return requiresMarker(bytes, "type_retirement");
}

pub fn requiresRetirementCohort(bytes: []const u8) bool {
    return requiresMarker(bytes, "retirement_root");
}

pub fn requiresSequenceRetirement(bytes: []const u8) bool {
    return requiresMarker(bytes, "sequence_change") or requiresMarker(bytes, "sequence_retirement") or requiresMarker(bytes, "sequence_active");
}

pub fn requiresPartitionMembership(bytes: []const u8) bool {
    return requiresMarker(bytes, "partition_membership") or requiresMarker(bytes, "partition_guards") or requiresMarker(bytes, "partition_parent") or requiresMarker(bytes, "partition_birth") or requiresMarker(bytes, "sql_partition");
}

pub fn requiresQuePaxaSchemaReplay(bytes: []const u8) bool {
    return requiresMarker(bytes, "quepaxa_replay");
}

pub fn requiresQuePaxaIndexDelivery(bytes: []const u8) bool {
    return requiresMarker(bytes, "quepaxa_prefix");
}

pub fn requiresQuePaxaPrefix(bytes: []const u8) bool {
    return requiresMarker(bytes, "quepaxa");
}

pub fn requiresTypeCohort(bytes: []const u8) bool {
    return requiresMarker(bytes, "type_change");
}

pub fn requiresSqlDomainEpoch(bytes: []const u8) bool {
    return requiresMarker(bytes, "set_domain_not_null");
}

pub fn requiresSqlDomain(bytes: []const u8) bool {
    return requiresSqlType(bytes) and requiresMarker(bytes, "create_domain");
}

pub fn requiresSqlTypeComments(bytes: []const u8) bool {
    return requiresSqlType(bytes) and requiresMarker(bytes, "comment");
}

pub fn requiresSqlType(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_type");
}
pub fn requiresSqlCast(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_cast");
}

pub fn requiresScopeRetirementAuthority(bytes: []const u8) bool {
    return requiresMarker(bytes, "scope_retirement") or requiresMarker(bytes, "scope_begin") or requiresMarker(bytes, "scope_child") or
        requiresMarker(bytes, "document_source") or requiresMarker(bytes, "document_schema_digest");
}

// Decoder admission is on the conditional write path. Scan even a large
// restore plan once for this whole family, including escaped field names.
const PersistenceField = enum {
    native_retired,
    native_retirements,
    native_participant,
    schema_only,
    sql_persistence,
    sql_temporary_owner,
    native_pin,
    native_reset,
    native_empty_source,
    native_empty_install,
    native_loss_generations,
    lost_generation,
    temporary_owner,
    native_loss_requested,
    native_losses,
    native_loss,
    reserve_lost_temporary,
    source_lost,
    temporary_abandonment,
    reserve_abandoned_temporary,
    native_empty_origin,
    schema_only_snapshot,
    native_empty_acceptance,
    install_native_empty,
    image_attempt,
    reserve_empty,
    initialized_empty,
    retire_unpublished,
    unpublished_retirement,
    recovery_capture,
};

pub fn requiresSqlRelationPersistence(bytes: []const u8) bool {
    const found = nonNullFields(PersistenceField, bytes) orelse return true;
    return found.count() != 0;
}

test "SQL relation persistence projection checks every field and fails closed" {
    inline for (comptime std.meta.tags(PersistenceField).*) |field| {
        const prefix = "{\"plan\":[{\"" ++ @tagName(field) ++ "\":";
        try std.testing.expect(requiresSqlRelationPersistence(prefix ++ "false}]}"));
        try std.testing.expect(!requiresSqlRelationPersistence(prefix ++ "null}]}"));
    }
    try std.testing.expect(requiresSqlRelationPersistence("{\"sql_\\u0070ersistence\":{}}"));
    try std.testing.expect(requiresSqlRelationPersistence("{\"sql_persistence\":null}{}"));
    try std.testing.expect(!requiresSqlRelationPersistence("{\"note\":\"sql_persistence\",\"native_pin\":null}"));
}

pub fn requiresSqlNotifications(bytes: []const u8) bool {
    return requiresMarker(bytes, "@sql-notifications");
}

pub fn requiresSqlSubscriptionDdl(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_subscription_ddl");
}

pub fn requiresParentBootLoss(bytes: []const u8) bool {
    return requiresMarker(bytes, "parent_boot_loss");
}

pub fn requiresRemoteParentLoss(bytes: []const u8) bool {
    return requiresMarker(bytes, "remote_parent_loss");
}

pub fn requiresLostInitialChild(bytes: []const u8) bool {
    return requiresMarker(bytes, "lost_native_boot");
}

pub fn requiresNativeInitialChild(bytes: []const u8) bool {
    // A parent and a child receipt are mutually exclusive in InitialCommand.
    // A null child field is emitted by older parent commands.
    return requiresMarker(bytes, "native_child_adoption_mldsa87") or
        (requiresMarker(bytes, "child_receipt") and (requiresMarker(bytes, "native_position") or requiresMarker(bytes, "sql_binding_mldsa87")));
}

pub fn requiresFkGenerationMldsa87(bytes: []const u8) bool {
    return requiresMarker(bytes, "fk_generation_mldsa87");
}

pub fn requiresReplicationReceiptsMldsa87(bytes: []const u8) bool {
    return requiresMarker(bytes, "source_receipt_mldsa87");
}

pub fn requiresSqlPreparedPublicationAbortFence(bytes: []const u8) bool {
    return requiresMarker(bytes, "publication_abort_fence") or requiresMarker(bytes, "publication_abort_fences");
}

pub fn requiresSqlPreparedPublicationDecisionJournal(bytes: []const u8) bool {
    return requiresMarker(bytes, "commit_time_unix_us");
}

pub fn requiresSqlPreparedCatalogAtomicAdmission(bytes: []const u8) bool {
    return requiresMarker(bytes, "admit") and requiresMarker(bytes, "catalog_participant");
}

pub fn requiresGraphUnadmittedAbort(bytes: []const u8) bool {
    return requiresMarker(bytes, "reject_unadmitted_graph");
}

pub fn requiresGraphRequestReceipt(bytes: []const u8) bool {
    return requiresMarker(bytes, "graph_request");
}

pub fn requiresGraphHistoryCompletion(bytes: []const u8) bool {
    return requiresMarker(bytes, "@graph-commit-kind") and requiresMarker(bytes, "history_completion");
}

test "graph history requires a graph transaction and retained history" {
    try std.testing.expect(requiresGraphHistoryCompletion(
        \\{"admit":{"identity":{"kind":"graph_commit","history_completion":{}}}}
    ));
    try std.testing.expect(!requiresGraphHistoryCompletion(
        \\{"admit":{"identity":{"kind":"session_commit","history_completion":{}}},"table_name":"graph_commit"}
    ));
    try std.testing.expect(!requiresGraphHistoryCompletion(
        \\{"admit":{"identity":{"kind":"graph_commit","history_completion":null}}}
    ));
}

pub fn requiresSqlPreparedCatalogCompletion(bytes: []const u8) bool {
    return requiresMarker(bytes, "catalog_complete") or requiresMarker(bytes, "catalog_participant");
}

pub fn requiresSqlPreparedPublicationTerminal(bytes: []const u8) bool {
    return requiresMarker(bytes, "publication_terminal") or requiresMarker(bytes, "publication_terminals");
}

pub fn requiresSqlPreparedPublicationCapture(bytes: []const u8) bool {
    return requiresMarker(bytes, "publication_capture") or requiresMarker(bytes, "publication_capacity") or requiresMarker(bytes, "publication_vote");
}

/// The catalog must be able to replay both a marked participant roster
/// and the later operation assigning its common decision time. Match
/// non-null wire fields, never text embedded in an application value.
pub fn requiresStatementTransaction(bytes: []const u8) bool {
    if (requiresMarker(bytes, "prepare_statement")) return true;
    return requiresMarker(bytes, "statement_timeline") and
        (requiresMarker(bytes, "admit") or requiresMarker(bytes, "cancel_admission"));
}

pub fn statementTransactionDecoder(bytes: []const u8) ?u16 {
    const protocol = @import("topology_protocol.zig");
    if (!requiresStatementTransaction(bytes)) return null;
    if (requiresMarker(bytes, "@mixed-statement-kind") or requiresMarker(bytes, "mixed_statement")) return protocol.mixed_statement_version;
    return protocol.statement_version;
}

pub fn sqlPreparedPublicationDecoder(bytes: []const u8) ?u16 {
    const protocol = @import("topology_protocol.zig");
    const required = if (requiresSqlPreparedPublicationAbortFence(bytes))
        protocol.sql_publication_abort_fence_version
    else if (requiresSqlPreparedPublicationDecisionJournal(bytes))
        protocol.sql_publication_slot_version
    else if (requiresSqlPreparedPublicationTerminal(bytes))
        protocol.sql_publication_terminal_version
    else if (requiresSqlPreparedPublicationCapture(bytes))
        protocol.sql_publication_capture_version
    else
        return null;
    return if (requiresMarker(bytes, "quepaxa_prefix")) protocol.quepaxa_logical_publication_version else required;
}

pub fn requiresReplicatedSubscriptionDecoder(bytes: []const u8) bool {
    if (requiresMarker(bytes, "ordered_image") and requiresMarker(bytes, "replication_admit")) return true;
    return (requiresMarker(bytes, "ordered_image") or requiresMarker(bytes, "quepaxa_prefix")) and
        (requiresMarker(bytes, "replication_advance") or requiresMarker(bytes, "replication_ack_publish") or requiresMarker(bytes, "replication_checkpoint"));
}

pub fn requiresSubscriptionCredentialIssuerState(alloc: std.mem.Allocator, bytes: []const u8) !bool {
    const SubscriptionRecord = struct { source_json: []const u8 = "null" };
    const record = try record_reader.parseFromSlice(SubscriptionRecord, alloc, bytes, .{ .ignore_unknown_fields = true });
    defer record.deinit();
    if (std.mem.eql(u8, record.value.source_json, "null")) return false;
    return requiresMarker(record.value.source_json, "credential_issuer_node");
}

test "SQL logical replication native catalog checkpoint gates retained credential issuer" {
    const a = std.testing.allocator;
    try std.testing.expect(!try requiresSubscriptionCredentialIssuerState(a,
        \\{"kind":"subscription","source_json":"{\"actor\":{\"credential\":\"session\"}}"}
    ));
    try std.testing.expect(try requiresSubscriptionCredentialIssuerState(a,
        \\{"kind":"subscription","source_json":"{\"actor\":{\"credential\":\"session\",\"credential_issuer_node\":4}}"}
    ));
}

pub fn requiresSqlSubscriptionApplyState(bytes: []const u8) bool {
    return requiresMarker(bytes, "replication_source") or requiresMarker(bytes, "provider_export") or requiresMarker(bytes, "provider_preflight_identity");
}

pub fn requiresSqlPublicationCollectedState(bytes: []const u8) bool {
    return requiresMarker(bytes, "purged");
}

pub fn requiresSqlPublicationSlotControl(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_publication_slot_control");
}

pub fn requiresSqlSubscriptionLifecycleCompletion(bytes: []const u8) bool {
    return requiresSqlPublicationSlotControl(bytes) and (requiresMarker(bytes, "finish_subscription_disable") or requiresMarker(bytes, "finish_subscription_drop") or requiresMarker(bytes, "bind_subscription_export") or requiresMarker(bytes, "transition_subscription_export") or requiresMarker(bytes, "provider_preflight_identity"));
}

pub fn requiresSqlSubscriptionApplyDdl(bytes: []const u8) bool {
    return requiresSqlSubscriptionDdl(bytes) and requiresMarker(bytes, "subscription_apply");
}

pub fn requiresSchemaCommandFence(bytes: []const u8) bool {
    return requiresMarker(bytes, "schema_command_fence");
}

/// Both the Begin envelope and its retained plan are JSON. A user schema
/// stored as an opaque string must not change the decoder requirement.
pub fn requiresIndexCommandFence(bytes: []const u8) bool {
    return requiresMarker(bytes, "index_command_fence");
}

/// Unscoped UNLOGGED plans also need voters that accept the table's
/// initialized image as owner. Existing v1 reservations remain readable.
pub fn requiresScopedIndexAdmission(bytes: []const u8) bool {
    return requiresIndexCommandFence(bytes) or requiresMarker(bytes, "sql_persistence");
}

pub fn requiresIndexRetirement(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_index_retirement");
}

pub fn requiresSchemaValidationMldsa87(bytes: []const u8) bool {
    return requiresMarker(bytes, "schema_validation_mldsa87");
}

pub fn requiresLogicalCaptureMldsa87(bytes: []const u8) bool {
    return requiresMarker(bytes, "logical_capture_mldsa87");
}

pub fn requiresLogicalCollectionMldsa87(bytes: []const u8) bool {
    return requiresMarker(bytes, "logical_collection_mldsa87");
}

pub fn requiresSqlPublicationCollection(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_publication_collection_ack");
}

pub fn requiresSqlPublicationDdl(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_publication_ddl") or requiresMarker(bytes, "sql_publication_advance");
}

pub fn requiresSqlCollationDdl(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_collation_ddl");
}

pub const CatalogMarker = enum {
    quepaxa_prefix,
    sql_subscription_ddl,
    subscription_apply,
    subscription_credential_issuer,
    sql_publication_slot_control,
    finish_subscription_disable,
    finish_subscription_drop,
    bind_subscription_export,
    transition_subscription_export,
    provider_preflight_identity,
    sql_publication_collection_ack,
    sql_publication_ddl,
    sql_publication_advance,
    sql_collation_ddl,
    sql_security_label,
    sql_security_labels,
    selinux_approval,
    sql_catalog_admission,
};
pub const CatalogMarkers = std.EnumSet(CatalogMarker);

pub fn catalogMarkers(bytes: []const u8) ?CatalogMarkers {
    return nonNullFields(CatalogMarker, bytes);
}

fn nonNullFields(comptime Field: type, bytes: []const u8) ?std.EnumSet(Field) {
    if (bytes.len > 64 * 1024 * 1024) return null;
    var buffer: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    const alloc = fixed.allocator();
    var scanner = std.json.Scanner.initCompleteInput(alloc, bytes);
    defer scanner.deinit();
    if ((scanner.peekNextTokenType() catch return null) != .object_begin) return null;
    var result: std.EnumSet(Field) = .empty;
    walkFields(Field, &scanner, alloc, 0, &result) catch return null;
    if ((scanner.next() catch return null) != .end_of_document) return null;
    return result;
}

fn walkFields(comptime Field: type, scanner: *std.json.Scanner, alloc: std.mem.Allocator, depth: usize, result: *std.EnumSet(Field)) !void {
    if (depth >= 128) return error.InvalidMetadataTransitionEncoding;
    switch (try scanner.peekNextTokenType()) {
        .object_begin => {
            _ = try scanner.next();
            while (try scanner.peekNextTokenType() != .object_end) {
                const key = try scanner.nextAllocMax(alloc, .alloc_if_needed, 1024);
                const marker = switch (key) {
                    .string => |value| std.meta.stringToEnum(Field, value),
                    .allocated_string => |value| blk: {
                        defer alloc.free(value);
                        break :blk std.meta.stringToEnum(Field, value);
                    },
                    else => return error.InvalidMetadataTransitionEncoding,
                };
                if (marker) |name| if (try scanner.peekNextTokenType() != .null) {
                    result.insert(name);
                };
                try walkFields(Field, scanner, alloc, depth + 1, result);
            }
            _ = try scanner.next();
        },
        .array_begin => {
            _ = try scanner.next();
            while (try scanner.peekNextTokenType() != .array_end) {
                try walkFields(Field, scanner, alloc, depth + 1, result);
            }
            _ = try scanner.next();
        },
        .string, .number, .true, .false, .null => try scanner.skipValue(),
        else => return error.InvalidMetadataTransitionEncoding,
    }
}

pub fn requiresSqlSelinuxApproval(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_security_label") and requiresMarker(bytes, "selinux_approval");
}

pub fn requiresSqlSecurityLabels(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_security_label") or requiresMarker(bytes, "sql_security_labels");
}

pub fn requiresSqlCatalogJournal(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_catalog_admission");
}

pub fn requiresSqlCommandFence(bytes: []const u8) bool {
    return requiresMarker(bytes, "command_fence");
}

pub fn hasNativeInitialFkAdoption(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_child_adoption");
}

pub fn hasStoreRootReplacement(bytes: []const u8) bool {
    return requiresMarker(bytes, "replaces_root");
}

pub fn hasNativeInitialFkStoreReplacement(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_child_store_replaced");
}

pub fn hasNativeInitialFkReplacement(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_child_replaced");
}

pub fn hasNativeInitialFkResumed(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_child_resumed");
}

pub fn hasNativeInitialFkCancellation(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_unpublished_cancellation");
}

pub fn hasNativeInitialFkBinding(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_child_binding");
}

pub fn requiresSqlNativeIndex(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_native_index") or requiresMarker(bytes, "sql_native_indexes_json");
}

pub fn requiresRestoreReservationOutcome(bytes: []const u8) bool {
    return requiresMarker(bytes, "record_reservation_outcome") or requiresMarker(bytes, "record_receipt_identity");
}

pub fn requiresLogicalRelations(bytes: []const u8) bool {
    return relationFeatures(bytes).logical;
}

pub fn requiresSqlTableTriggers(bytes: []const u8) bool {
    return relationFeatures(bytes).triggers;
}

pub const RelationFeatures = struct {
    logical: bool,
    triggers: bool,
    type_retirement: bool,
    refresh: bool,
    materialized: bool,
    population: bool,
};

pub fn relationFeatures(bytes: []const u8) RelationFeatures {
    const Field = enum {
        sql_relation_id,
        logical_relation_id,
        sql_triggers,
        trigger_handoff,
        trigger_source_columns_digest,
        routine_mappings,
        routine_actor,
        type_retirement,
        refresh_identity,
        materialized_view,
        sql_materialized_view_id,
        materialized,
        population,
    };
    const fields = nonNullFields(Field, bytes) orelse std.EnumSet(Field).full;
    const logical = fields.contains(.sql_relation_id) or fields.contains(.logical_relation_id);
    return .{
        .logical = logical,
        .triggers = logical or fields.contains(.sql_triggers) or fields.contains(.trigger_handoff) or
            fields.contains(.trigger_source_columns_digest) or fields.contains(.routine_mappings) or fields.contains(.routine_actor),
        .type_retirement = fields.contains(.type_retirement),
        .refresh = fields.contains(.refresh_identity),
        .materialized = fields.contains(.materialized_view) or fields.contains(.sql_materialized_view_id) or fields.contains(.materialized),
        .population = fields.contains(.population),
    };
}

pub fn requiresSqlTriggerFunction(bytes: []const u8) bool {
    return requiresSqlRoutine(bytes) and requiresMarker(bytes, "returns_trigger");
}

test "SQL logical relation projection preserves coexisting restore requirements" {
    const features = relationFeatures(
        \\{"targets":[{"table":{"sql_relation_id":12,"type_retirement":{}}},{"popul\u0061tion":{},"sql_materialized_view_id":1}],"refresh_identity":null}
    );
    try std.testing.expect(features.logical and features.triggers and features.type_retirement);
    try std.testing.expect(features.materialized and features.population and !features.refresh);
    const routine = relationFeatures(
        \\{"routine_actor":{},"note":"sql_relation_id","population":null}
    );
    try std.testing.expect(routine.triggers and !routine.logical and !routine.population);
    const invalid = relationFeatures("{");
    try std.testing.expect(invalid.triggers and invalid.logical and invalid.type_retirement and invalid.refresh and invalid.materialized and invalid.population);
}

pub fn requiresSqlExtension(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_extension");
}

pub fn requiresSqlRoutine(bytes: []const u8) bool {
    return requiresMarker(bytes, "sql_routine");
}

pub fn requiresMaterializedRefresh(bytes: []const u8) bool {
    return requiresMarker(bytes, "refresh_identity");
}

pub fn requiresMaterializedView(bytes: []const u8) bool {
    return requiresMarker(bytes, "materialized_view") or requiresMarker(bytes, "sql_materialized_view_id") or requiresMarker(bytes, "materialized");
}

pub fn requiresSqlViewIndexProofs(bytes: []const u8) bool {
    return requiresMarker(bytes, "required_indexes");
}

pub fn requiresPopulation(bytes: []const u8) bool {
    return requiresMarker(bytes, "population");
}

test "relational integrity restore staging population decoder marker ignores opaque source strings" {
    for ([_][]const u8{ "{}", "{\"population\":null}", "{\"schema_json\":\"population capture_id\"}" }) |legacy|
        try std.testing.expect(!requiresPopulation(legacy));
    for ([_][]const u8{ "{\"plan\":{\"targets\":[{\"population\":{}}]}}", "{\"popul\\u0061tion\":{}}", "{" }) |current|
        try std.testing.expect(requiresPopulation(current));
}

pub fn requiresPublication(bytes: []const u8) bool {
    return requiresMarker(bytes, "schema_reader_requirements");
}

pub fn requiresColumnTransforms(bytes: []const u8) bool {
    return requiresMarker(bytes, "column_transforms");
}

pub fn requiresTextGenerationBinding(bytes: []const u8) bool {
    return requiresMarker(bytes, "full_text_read_index");
}

/// One bounded token walk handles both command envelopes and stored records.
/// Quoted payload strings are never mistaken for authoritative field names.
pub fn requiresHistoricalReferences(bytes: []const u8) bool {
    return requiresMarker(bytes, "historical_reference_coverage") or requiresMarker(bytes, "reference_coverage_ready");
}

pub fn requiresNativeService(bytes: []const u8) bool {
    return requiresMarker(bytes, "native_service");
}

pub fn requiresResourceComments(bytes: []const u8) bool {
    return requiresMarker(bytes, "@catalog-resource-comments");
}

test "system catalog resource comments decoder projects actions without copying annotation text" {
    for ([_][]const u8{ "{}", "{\"mutation\":{\"action\":\"rename\",\"description\":null}}", "{\"description\":\"action comment\"}" }) |bytes| try std.testing.expect(!requiresResourceComments(bytes));
    for ([_][]const u8{ "{\"mutation\":{\"action\":\"comment\",\"description\":null}}", "{\"mutation\":{\"act\\u0069on\":\"comm\\u0065nt\"}}", "{" }) |bytes| try std.testing.expect(requiresResourceComments(bytes));
}

pub fn requiresDatabaseDefaults(bytes: []const u8) bool {
    return requiresMarker(bytes, "database_defaults_only") or requiresMarker(bytes, "reset_database_defaults") or requiresMarker(bytes, "command_fence");
}

pub fn requiresRoleDefaults(bytes: []const u8) bool {
    return requiresMarker(bytes, "@sql-role-defaults");
}

test "SQL role defaults decoder projects escaped fields and ignores JSON payloads" {
    for ([_][]const u8{
        "{}",
        "{\"role_defaults\":[]}",
        "{\"role_defaults\":[{\"principal\":\"alice\",\"database\":\"main\"}]}",
        "{\"value\":{\"string\":\"database principal_instance role_defaults_only\"}}",
    }) |legacy| try std.testing.expect(!requiresRoleDefaults(legacy));
    for ([_][]const u8{
        "{\"change\":{\"put\":{\"role_defaults\":[{\"database\":\"\"}]}}}",
        "{\"role_defaults\":[{\"database\":\"main\",\"principal_instance\":[1]}]}",
        "{\"role_defaults\":[{\"principal_\\u0069nstance\":null}]}",
        "{\"role_defaults_only\":false}",
        "{\"role_defaults_only\":true}",
        "{",
    }) |current| try std.testing.expect(requiresRoleDefaults(current));
}

/// Explicit identity handoffs must survive every accepting decoder. Project
/// envelope fields, never strings embedded in user schema/expression payloads.
pub fn requiresObjectRenames(bytes: []const u8) bool {
    return requiresMarker(bytes, "object_renames") or requiresMarker(bytes, "object_rename_guard") or requiresMarker(bytes, "creation_object_comments") or requiresMarker(bytes, "object_rename");
}

test "system catalog object rename decoder projection handles escaped fields and opaque payloads" {
    for ([_][]const u8{ "{}", "{\"schema_json\":\"object_renames\"}", "{\"object_renames\":null}" }) |bytes|
        try std.testing.expect(!requiresObjectRenames(bytes));
    for ([_][]const u8{ "{", "{\"object_renames\":[]}", "{\"plan\":{\"object_rename_guard\":{}}}", "{\"object_\\u0072enames\":[]}" }) |bytes|
        try std.testing.expect(requiresObjectRenames(bytes));
}

pub fn requiresInitialCounterEffects(bytes: []const u8) bool {
    return requiresMarker(bytes, "counter_effects");
}

pub fn requiresRetirementRetry(bytes: []const u8) bool {
    return bytes.len != 0 and requiresMarker(bytes, "retry_generation");
}

pub fn retirementDecoderVersion(table: anytype) u16 {
    const protocol = @import("topology_protocol.zig");
    if (table.relational_retirement_json.len == 0) return 0;
    if (table.sql_persistence != null) return protocol.index_command_fence_version;
    return if (requiresRetirementRetry(table.relational_retirement_json)) protocol.relational_retirement_retry_version else 0;
}

fn requiresMarker(bytes: []const u8, comptime marker: []const u8) bool {
    return requiresMarkerProjection(bytes, marker, .marker);
}

fn requiresMarkerProjection(bytes: []const u8, comptime marker: []const u8, comptime projection: Projection) bool {
    if (bytes.len > 64 * 1024 * 1024) return true;
    var buffer: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    var scanner = std.json.Scanner.initCompleteInput(fixed.allocator(), bytes);
    defer scanner.deinit();
    if ((scanner.peekNextTokenType() catch return true) != .object_begin) return true;
    if (walk(void, projection, marker, &scanner, fixed.allocator(), 0) catch return true) return true;
    return (scanner.next() catch return true) != .end_of_document;
}

/// Project requirements at preparation, not from jsonStringify (whose error
/// set only admits writer failures). Leave envelope syntax/shape errors to its
/// existing domain decoder; never replace legacy error identities. A recognized
/// non-null requirement is always checked against the supplied shared contract.
pub fn validatePublication(comptime Requirements: type, bytes: []const u8) !void {
    if (bytes.len > 64 * 1024 * 1024) return error.InvalidSchemaReaderRequirements;
    var buffer: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    var scanner = std.json.Scanner.initCompleteInput(fixed.allocator(), bytes);
    defer scanner.deinit();
    if ((scanner.peekNextTokenType() catch return) != .object_begin) return;
    _ = walk(Requirements, .validate, "schema_reader_requirements", &scanner, fixed.allocator(), 0) catch |err| switch (err) {
        error.InvalidSchemaReaderRequirements => return err,
        else => return,
    };
}

const Projection = enum { marker, single_item_array, validate, newer_readers, document_view_readers };

/// Project only authoritative requirement objects; encoded schemas and row
/// strings are skipped without allocation. Invalid envelopes stay conservative.
pub fn requiresClockReaders(bytes: []const u8) bool {
    return requiresReaders(bytes, .newer_readers);
}

pub fn requiresSqlDocumentViewReaders(bytes: []const u8) bool {
    return requiresReaders(bytes, .document_view_readers);
}

fn requiresReaders(bytes: []const u8, comptime projection: Projection) bool {
    const Requirements = struct { semantic_version: u32 = 0, encoding_version: u32 = 0 };
    if (bytes.len > 64 * 1024 * 1024) return true;
    var buffer: [4096]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    var scanner = std.json.Scanner.initCompleteInput(fixed.allocator(), bytes);
    defer scanner.deinit();
    if ((scanner.peekNextTokenType() catch return true) != .object_begin) return true;
    if (walk(Requirements, projection, "schema_reader_requirements", &scanner, fixed.allocator(), 0) catch return true) return true;
    return (scanner.next() catch return true) != .end_of_document;
}

test "system catalog schema reader publication projects clock versions without reading opaque payloads" {
    for ([_][]const u8{
        "{}",                                                                                 "{\"schema_reader_requirements\":null}",
        "{\"schema_reader_requirements\":{\"semantic_version\":33,\"encoding_version\":33}}", "{\"schema_json\":\"schema_reader_requirements semantic_version 34\"}",
    }) |legacy| try std.testing.expect(!requiresClockReaders(legacy));
    for ([_][]const u8{
        "{\"schema_reader_requirements\":{\"semantic_version\":34,\"encoding_version\":33}}",
        "{\"plan\":{\"targets\":[{\"table\":{\"schema_reader_requirements\":{\"semantic_version\":13,\"encoding_version\":34}}}]}}",
        "{\"schema_reader_\\u0072equirements\":{\"semantic_version\":34,\"encoding_version\":34}}",
        "{",
    }) |current| try std.testing.expect(requiresClockReaders(current));
}

fn walk(comptime Requirements: type, comptime mode: Projection, comptime marker_name: []const u8, scanner: *std.json.Scanner, alloc: std.mem.Allocator, depth: usize) !bool {
    if (depth >= 128) return error.InvalidMetadataTransitionEncoding;
    var found = false;
    switch (try scanner.peekNextTokenType()) {
        .object_begin => {
            _ = try scanner.next();
            while (try scanner.peekNextTokenType() != .object_end) {
                const key = try scanner.nextAllocMax(alloc, .alloc_if_needed, 1024);
                const Marker = enum { none, present, non_null, empty_database, literal };
                const Match = struct {
                    fn keyKind(name: []const u8) Marker {
                        if (comptime std.mem.eql(u8, marker_name, "@sql-notifications")) {
                            inline for (.{ "notification_plan", "notification_control", "notification_generation", "notification_bind", "notification_offer", "notification_ack", "notification_gc" }) |notification| if (std.mem.eql(u8, name, notification)) return .non_null;
                            return .none;
                        }
                        if (comptime std.mem.eql(u8, marker_name, "@catalog-resource-comments")) return if (std.mem.eql(u8, name, "action")) .literal else .none;
                        if (comptime std.mem.eql(u8, marker_name, "@graph-commit-kind") or std.mem.eql(u8, marker_name, "@mixed-statement-kind")) return if (std.mem.eql(u8, name, "kind")) .literal else .none;
                        if (comptime std.mem.eql(u8, marker_name, "@sql-role-defaults")) {
                            if (std.mem.eql(u8, name, "principal_instance") or std.mem.eql(u8, name, "role_defaults_only") or std.mem.eql(u8, name, "database_id")) return .present;
                            if (std.mem.eql(u8, name, "database")) return .empty_database;
                            return .none;
                        }
                        // Presence, even explicit null, requires a decoder that recognizes the key.
                        if (comptime std.mem.eql(u8, marker_name, "@index-delivery")) {
                            const family = @import("hybrid_proof.zig").Family;
                            inline for (comptime std.meta.tags(family).*) |kind| {
                                if (kind != .index_owner_ack and std.mem.eql(u8, name, kind.property())) return .present;
                            }
                            return .none;
                        }
                        if (comptime std.mem.eql(u8, marker_name, "@index-owner-ack")) {
                            inline for (.{ "mldsa87", @import("hybrid_proof.zig").Family.index_owner_ack.property(), "predecessor_pq" }) |key_name| {
                                if (std.mem.eql(u8, name, key_name)) return .present;
                            }
                            return .none;
                        }
                        if (!std.mem.eql(u8, name, marker_name)) return .none;
                        // Earlier messages omit these fields. Even an explicit
                        // null requires a reader that recognizes the new key.
                        inline for (.{
                            "sql_binding_mldsa87",
                            "boot_mldsa87",
                            "logical_collection_mldsa87",
                            "logical_capture_mldsa87",
                            "schema_validation_mldsa87",
                            "index_command_fence",
                            "sql_index_retirement",
                            "settle_lost_native",
                            "native_drop_settlement",
                        }) |field| if (comptime std.mem.eql(u8, marker_name, field)) return .present;
                        return .non_null;
                    }
                };
                const marker = switch (key) {
                    .string => |value| Match.keyKind(value),
                    .allocated_string => |value| blk: {
                        const equal = Match.keyKind(value);
                        alloc.free(value);
                        break :blk equal;
                    },
                    else => return error.InvalidMetadataTransitionEncoding,
                };
                if (marker == .present) return true;
                if (marker == .literal and try scanner.peekNextTokenType() == .string) {
                    const expected = comptime if (std.mem.eql(u8, marker_name, "@graph-commit-kind"))
                        "graph_commit"
                    else if (std.mem.eql(u8, marker_name, "@mixed-statement-kind"))
                        "mixed_statement"
                    else
                        "comment";
                    const value = try scanner.nextAllocMax(alloc, .alloc_if_needed, 1024);
                    const matches = switch (value) {
                        .string => |text| std.mem.eql(u8, text, expected),
                        .allocated_string => |text| blk: {
                            defer alloc.free(text);
                            break :blk std.mem.eql(u8, text, expected);
                        },
                        else => return error.InvalidMetadataTransitionEncoding,
                    };
                    if (matches) return true;
                    continue;
                }
                if (marker == .empty_database and try scanner.peekNextTokenType() == .string) {
                    const value = try scanner.nextAllocMax(alloc, .alloc_if_needed, 1024);
                    const empty = switch (value) {
                        .string => |bytes| bytes.len == 0,
                        .allocated_string => |bytes| blk: {
                            const is_empty = bytes.len == 0;
                            alloc.free(bytes);
                            break :blk is_empty;
                        },
                        else => return error.InvalidMetadataTransitionEncoding,
                    };
                    if (empty) return true;
                    continue;
                }
                if (marker == .non_null and try scanner.peekNextTokenType() != .null) {
                    if (comptime mode == .marker) return true;
                    if (comptime mode == .single_item_array) {
                        if ((try scanner.next()) != .array_begin) return error.InvalidMetadataTransitionEncoding;
                        if (try scanner.peekNextTokenType() == .array_end) {
                            _ = try scanner.next();
                            continue;
                        }
                        try scanner.skipValue();
                        if (try scanner.peekNextTokenType() == .array_end) return true;
                        while (try scanner.peekNextTokenType() != .array_end) try scanner.skipValue();
                        _ = try scanner.next();
                        continue;
                    }
                    const requirement = record_reader.innerParse(Requirements, alloc, scanner, .{ .allocate = .alloc_if_needed, .max_value_len = 1024 }) catch
                        return error.InvalidSchemaReaderRequirements;
                    if (comptime mode == .newer_readers) {
                        if (requirement.semantic_version >= 34 or requirement.encoding_version >= 34) return true;
                    } else if (comptime mode == .document_view_readers) {
                        if (requirement.semantic_version >= @import("antfly_local_sources").common_schema_readers.sql_view_index_semantic_version) return true;
                    } else {
                        if (!requirement.valid()) return error.InvalidSchemaReaderRequirements;
                        found = true;
                    }
                } else if (try walk(Requirements, mode, marker_name, scanner, alloc, depth + 1)) {
                    if (comptime mode != .validate) return true;
                    found = true;
                }
            }
            _ = try scanner.next();
        },
        .array_begin => {
            _ = try scanner.next();
            while (try scanner.peekNextTokenType() != .array_end) {
                if (try walk(Requirements, mode, marker_name, scanner, alloc, depth + 1)) {
                    if (comptime mode != .validate) return true;
                    found = true;
                }
            }
            _ = try scanner.next();
        },
        .string, .number, .true, .false, .null => try scanner.skipValue(),
        else => return error.InvalidMetadataTransitionEncoding,
    }
    return found;
}

test "system catalog schema reader publication projection skips payloads and finds escaped nested markers" {
    try std.testing.expect(!requiresPublication("{\"schema_reader_requirements\":null}"));
    try std.testing.expect(!requiresPublication("{\"payload\":\"schema_reader_requirements\"}"));
    try std.testing.expect(requiresPublication("{\"plan\":{\"targets\":[{\"table\":{\"schema_reader_requirements\":{\"semantic_version\":30,\"encoding_version\":31}}}]}}"));
    try std.testing.expect(requiresPublication("{\"table\":{\"schema_reader_\\u0072equirements\":{}}}"));
    for ([_][]const u8{ "", "{", "[]", "{\"schema_reader_requirements\":false}", "{}{}", "{\"a\":null,}", "{\"a\":null,\"b\":[}" }) |invalid|
        try std.testing.expect(requiresPublication(invalid));
    const large = try std.testing.allocator.alloc(u8, 128 * 1024);
    defer std.testing.allocator.free(large);
    @memset(large, '"');
    const bytes = try std.json.Stringify.valueAlloc(std.testing.allocator, .{ .plan = .{ .child = .{ .schema_json = large }, .table = .{ .schema_reader_requirements = @as(?u32, null) } } }, .{});
    defer std.testing.allocator.free(bytes);
    try std.testing.expect(!requiresPublication(bytes));
}

test "system catalog USING rewrite decoder projection skips expression payloads and recognizes escaped markers" {
    try std.testing.expect(!requiresColumnTransforms("{\"expression_json\":\"column_transforms\"}"));
    try std.testing.expect(!requiresColumnTransforms("{\"column_transforms\":null}"));
    try std.testing.expect(requiresColumnTransforms("{\"plan\":{\"targets\":[{\"rewrite\":{\"column_\\u0074ransforms\":[{}]}}]}}"));
    try std.testing.expect(requiresColumnTransforms("{"));
    const a = std.testing.allocator;
    const large = try a.alloc(u8, 128 * 1024);
    defer a.free(large);
    @memset(large, '"');
    const bytes = try std.json.Stringify.valueAlloc(a, .{ .source_schema = large, .targets = &.{.{ .rewrite = .{ .column_transforms = &.{.{ .column = "n", .expression_json = large }} } }} }, .{});
    defer a.free(bytes);
    try std.testing.expect(requiresColumnTransforms(bytes));
}

test "system catalog schema reader publication validation checks every pair and preserves envelope decoding" {
    // The wire layer delegates semantics to its supplied contract. The native
    // codec suite additionally exercises this with the actual shared type.
    const FixtureRequirements = struct {
        semantic_version: u32,
        encoding_version: u32,
        pub fn valid(self: @This()) bool {
            return self.semantic_version == 30 and self.encoding_version == 31;
        }
    };
    try validatePublication(FixtureRequirements, "{\"plan\":{\"table\":{\"schema_reader_requirements\":{\"semantic_version\":30,\"encoding_version\":31}}}}");
    try validatePublication(FixtureRequirements, "{\"schema_reader_requirements\":null}");
    try validatePublication(FixtureRequirements, "{"); // The domain decoder still owns envelope syntax.
    for ([_][]const u8{
        "{\"schema_reader_requirements\":{}}",
        "{\"schema_reader_requirements\":false}",
        "{\"schema_reader_requirements\":{\"semantic_version\":30,\"encoding_version\":0}}",
        "{\"schema_reader_requirements\":{\"semantic_version\":32,\"encoding_version\":31}}",
        "{\"schema_reader_requirements\":{\"semantic_version\":30,\"encoding_version\":31,\"future\":true}}",
        "{\"tables\":[{\"schema_reader_requirements\":{\"semantic_version\":30,\"encoding_version\":31}},{\"schema_reader_requirements\":{}}]}",
    }) |invalid| try std.testing.expectError(error.InvalidSchemaReaderRequirements, validatePublication(FixtureRequirements, invalid));
}

test "FK historical reference decoder marker is explicit escaped and bounded" {
    try std.testing.expect(!requiresHistoricalReferences("{}"));
    try std.testing.expect(!requiresHistoricalReferences("{\"schema_json\":\"historical_reference_coverage\"}"));
    try std.testing.expect(requiresHistoricalReferences("{\"plan\":{\"historical_reference_coverage\":true}}"));
    try std.testing.expect(requiresHistoricalReferences("{\"plan\":{\"historical_reference_\\u0063overage\":true}}"));
    try std.testing.expect(requiresHistoricalReferences("{"));
}

test "relational integrity restore staging refresh decoder marker ignores source text and ordinary materializations" {
    for ([_][]const u8{ "{}", "{\"materialized_view\":{\"refresh_identity\":null}}", "{\"source_json\":\"refresh_identity\"}" }) |bytes|
        try std.testing.expect(!requiresMaterializedRefresh(bytes));
    for ([_][]const u8{ "{\"materialized_view\":{\"refresh_identity\":{}}}", "{\"refresh_ident\\u0069ty\":{}}", "{" }) |bytes|
        try std.testing.expect(requiresMaterializedRefresh(bytes));
}

test "SQL routine catalog decoder marker ignores quoted bodies and requires explicit callable publication" {
    for ([_][]const u8{ "{}", "{\"source_json\":\"sql_routine\"}", "{\"sql_routine\":null}" }) |bytes| try std.testing.expect(!requiresSqlRoutine(bytes));
    for ([_][]const u8{ "{\"sql_routine\":{}}", "{\"sql_rout\\u0069ne\":{}}", "{" }) |bytes| try std.testing.expect(requiresSqlRoutine(bytes));
}

test "SQL routine catalog database cast decoder marker cannot hide publication in source text" {
    for ([_][]const u8{ "{}", "{\"source_json\":\"sql_cast\"}", "{\"sql_cast\":null}" }) |bytes| try std.testing.expect(!requiresSqlCast(bytes));
    for ([_][]const u8{ "{\"sql_cast\":{}}", "{\"sql_ca\\u0073t\":{}}", "{" }) |bytes| try std.testing.expect(requiresSqlCast(bytes));
}

test "SQL routine catalog named type decoder marker ignores strings and recognizes escaped fields" {
    for ([_][]const u8{ "{}", "{\"source_json\":\"sql_type\"}", "{\"sql_type\":null}" }) |bytes| try std.testing.expect(!requiresSqlType(bytes));
    for ([_][]const u8{ "{\"sql_type\":{}}", "{\"sql_t\\u0079pe\":{}}", "{" }) |bytes| try std.testing.expect(requiresSqlType(bytes));
}

test "SQL routine catalog type comments require their own decoder floor even for removal" {
    for ([_][]const u8{
        "{}",
        "{\"sql_type\":{\"operation\":{\"add_enum\":{\"label\":\"comment\"}}}}",
        "{\"comment\":{\"description\":\"sql_type\"}}",
        "{\"source_json\":\"sql_type comment\"}",
    }) |bytes| try std.testing.expect(!requiresSqlTypeComments(bytes));
    for ([_][]const u8{
        "{\"sql_type\":{\"operation\":{\"comment\":{\"description\":null}}}}",
        "{\"sql_t\\u0079pe\":{\"operation\":{\"comm\\u0065nt\":{}}}}",
        "{",
    }) |bytes| try std.testing.expect(requiresSqlTypeComments(bytes));
}

test "schema validation publication type epoch decoder ignores opaque strings and retains escaped structural markers" {
    for ([_][]const u8{ "{}", "{\"type_change\":null}", "{\"schema_json\":\"type_change\"}" }) |bytes| try std.testing.expect(!requiresTypeCohort(bytes));
    for ([_][]const u8{ "{\"plan\":{\"type_change\":{}}}", "{\"type_cha\\u006ege\":{}}", "{" }) |bytes| try std.testing.expect(requiresTypeCohort(bytes));
}

test "system catalog schema reader publication identifies retirement structurally and rejects escaped downgrade" {
    for ([_][]const u8{
        "{}",
        "{\"annotation\":\"type_retirement\"}",
        "{\"type_retirement\":null}",
        "{\"plan_json\":\"{\\\"type_retirement\\\":{}}\"}",
    }) |bytes| try std.testing.expect(!requiresTypeRetirement(bytes));
    for ([_][]const u8{
        "{\"type_retirement\":{}}",
        "{\"plan\":{\"type_retirement\":{}}}",
        "{\"type_retir\\u0065ment\":{}}",
        "{",
    }) |bytes| try std.testing.expect(requiresTypeRetirement(bytes));
}

test "presentation SQL domain decoder fences structural declarations independently of user strings" {
    for ([_][]const u8{
        "{}",
        \\{"sql_type":{"operation":{"comment":{"description":"create_domain"}}}}
        ,
        \\{"create_domain":{},"source_json":"sql_type"}
        ,
    }) |bytes| try std.testing.expect(!requiresSqlDomain(bytes));
    for ([_][]const u8{
        \\{"sql_type":{"operation":{"create_domain":{}}}}
        ,
        \\{"sql_type":{"operation":{"create_\u0064omain":{}}}}
        ,
    }) |bytes| try std.testing.expect(requiresSqlDomain(bytes));
}

test "presentation control decoder classification checks complete bounded envelope syntax" {
    for ([_][]const u8{
        "{}", " {\"nested\":[1,true,null,{\"text\":\"type_retirement create_domain\"}]} ",
    }) |bytes| try std.testing.expect(!requiresStrongestDecoder(bytes));
    for ([_][]const u8{
        "{",                                                    "[]", "null", "", "{}{}", "{\"type_retirement\":{}} trailing",
        "{\"sql_type\":{\"operation\":{\"create_domain\":{}}}",
    }) |bytes| try std.testing.expect(requiresStrongestDecoder(bytes));
    var nested: [128 * 6 + 2]u8 = undefined;
    var stream = std.Io.Writer.fixed(&nested);
    for (0..128) |_| try stream.writeAll("{\"a\":");
    try stream.writeAll("0");
    for (0..128) |_| try stream.writeAll("}");
    try std.testing.expect(requiresStrongestDecoder(stream.buffered()));
}

pub fn requiresInitialCreationCopy(bytes: []const u8) bool {
    return requiresMarker(bytes, "creation_copy") or requiresMarker(bytes, "copy_effects");
}

test "initial FK copy decoder markers are structural and ignore source note text" {
    try std.testing.expect(requiresInitialCreationCopy("{\"plan\":{\"creation_copy\":{}}}"));
    try std.testing.expect(requiresInitialCreationCopy("{\"plan\":{\"copy_effects\":{}}}"));
    try std.testing.expect(requiresInitialCreationCopy("{\"plan\":{\"creation_\\u0063opy\":{}}}"));
    try std.testing.expect(!requiresInitialCreationCopy("{\"note\":\"creation_copy and copy_effects\"}"));
    try std.testing.expect(!requiresInitialCreationCopy("{\"plan\":{\"counter_effects\":{}}}"));
}

pub fn requiresInitialCounterSources(bytes: []const u8) bool {
    return requiresMarker(bytes, "source_inputs");
}

test "SQL routine catalog trigger decoder ignores source text and recognizes escaped contract fields" {
    for ([_][]const u8{ "{}", "{\"sql_routine\":{\"body\":\"returns_trigger\"}}", "{\"returns_trigger\":true}" }) |bytes| try std.testing.expect(!requiresSqlTriggerFunction(bytes));
    for ([_][]const u8{ "{\"sql_routine\":{\"definition\":{\"returns_trigger\":true}}}", "{\"sql_rout\\u0069ne\":{\"returns_tri\\u0067ger\":true}}", "{" }) |bytes| try std.testing.expect(requiresSqlTriggerFunction(bytes));
}

test "SQL native index capability markers cover mutation and retained table names" {
    for ([_][]const u8{ "{}", "{\"body\":\"sql_native_index\"}" }) |bytes| try std.testing.expect(!requiresSqlNativeIndex(bytes));
    for ([_][]const u8{ "{\"sql_native_index\":{}}", "{\"sql_native_indexes_json\":\"owned\"}", "{\"sql_native_ind\\u0065x\":{}}", "{" }) |bytes| try std.testing.expect(requiresSqlNativeIndex(bytes));
}

test "SQL command fence decoder projection finds escaped fields without parsing source text" {
    for ([_][]const u8{ "{}", "{\"command_fence\":null}", "{\"source_json\":\"command_fence\"}" }) |bytes|
        try std.testing.expect(!requiresSqlCommandFence(bytes));
    for ([_][]const u8{ "{\"admission\":{\"command_fence\":{}}}", "{\"request\":{\"command_\\u0066ence\":{}}}", "{" }) |bytes|
        try std.testing.expect(requiresSqlCommandFence(bytes));
}

test "SQL command fence decoder catalog journal cannot be hidden in escaped fields or source text" {
    for ([_][]const u8{ "{}", "{\"source_json\":\"sql_catalog_admission\"}", "{\"sql_catalog_admission\":null}" }) |bytes| try std.testing.expect(!requiresSqlCatalogJournal(bytes));
    for ([_][]const u8{ "{\"sql_catalog_admission\":{}}", "{\"sql_catalog_admiss\\u0069on\":{}}", "{" }) |bytes| try std.testing.expect(requiresSqlCatalogJournal(bytes));
}

test "SQL notification decoder admission follows frozen intents and exact control markers not payload text" {
    for ([_][]const u8{ "{}", "{\"notification_plan\":null}", "{\"notification_generation\":null}", "{\"payload\":\"notification_control notification_ack\"}" }) |legacy| try std.testing.expect(!requiresSqlNotifications(legacy));
    for ([_][]const u8{ "{\"notification_control\":true}", "{\"notification_generation\":2}", "{\"notification_gen\\u0065ration\":2}", "{\"operation\":{\"notification_gc\":{}}}", "{\"identity\":{\"notification_plan\":{}}}", "{" }) |current| try std.testing.expect(requiresSqlNotifications(current));
}

test "SQL database defaults decoder gates scoped baseline mutations without matching string payloads" {
    for ([_][]const u8{ "{}", "{\"description\":\"database_defaults_only\"}", "{\"role_defaults_only\":true}" }) |bytes| try std.testing.expect(!requiresDatabaseDefaults(bytes));
    for ([_][]const u8{ "{\"database_defaults_only\":true}", "{\"database_defaults_\\u006fnly\":true}", "{" }) |bytes| try std.testing.expect(requiresDatabaseDefaults(bytes));
}

test "SQL scope retirement termination decoder projection ignores payloads and recognizes escaped authority fields" {
    for ([_][]const u8{ "{}", "{\"scope_retirement\":null}", "{\"payload\":\"scope_retirement\"}", "{\"scope_child\":null}", "{\"payload\":\"scope_begin\"}" }) |bytes|
        try std.testing.expect(!requiresScopeRetirementAuthority(bytes));
    for ([_][]const u8{ "{", "{\"scope_retirement\":{}}", "{\"scope_retire\\u006dent\":{}}", "{\"scope_begin\":{}}", "{\"begin\":{\"manifest\":{\"scope_child\":{}}}}" }) |bytes|
        try std.testing.expect(requiresScopeRetirementAuthority(bytes));
}

test "document retirement decoder projection follows source identity markers not user payloads" {
    for ([_][]const u8{ "{}", "{\"document_schema_digest\":null}", "{\"payload\":\"document_source document_schema_digest\"}" }) |bytes| try std.testing.expect(!requiresScopeRetirementAuthority(bytes));
    for ([_][]const u8{ "{\"document_source\":false}", "{\"document_source\":true}", "{\"document_sou\\u0072ce\":true}", "{\"document_schema_digest\":[1]}", "{\"summary\":{\"document_source\":true}}" }) |bytes| try std.testing.expect(requiresScopeRetirementAuthority(bytes));
}

test "SQL relation lifetime compact scope receipts retain the native decoder requirement" {
    try std.testing.expect(requiresSqlRelationPersistence("{\"temporary_owner\":{\"connection_generation\":1}}"));
    try std.testing.expect(!requiresSqlRelationPersistence("{\"payload\":\"temporary_owner\"}"));
}

test "SQL native prepared retirement markers demand the persistence reader without matching user strings" {
    for ([_][]const u8{ "{\"native_retired\":[{\"member\":0}]}", "{\"native_retirements\":[{\"member\":0}]}", "{\"route\":{\"native_participant\":{\"table_id\":4}}}" }) |bytes| try std.testing.expect(requiresSqlRelationPersistence(bytes));
    for ([_][]const u8{ "{}", "{\"native_retired\":null}", "{\"payload\":\"native_retired native_retirements native_participant\"}" }) |bytes| try std.testing.expect(!requiresSqlRelationPersistence(bytes));
}

test "SQL logical relation identity requires structural metadata174 and ignores nil or opaque text" {
    inline for (.{ "{}", "{\"sql_relation_id\":null}", "{\"source_json\":\"sql_relation_id logical_relation_id\"}" }) |bytes| try std.testing.expect(!requiresLogicalRelations(bytes));
    inline for (.{ "{\"sql_relation_id\":7}", "{\"logical_relation_id\":7}", "{\"sql_relat\\u0069on_id\":7}" }) |bytes| {
        try std.testing.expect(requiresLogicalRelations(bytes));
        try std.testing.expect(requiresSqlTableTriggers(bytes));
    }
}

test "SQL TRUNCATE preparation marker distinguishes actual plans from ordinary strings and omission" {
    try std.testing.expect(requiresTruncatePreparation("{\"plan\":{\"truncate_preparation\":{\"format_version\":1}}}"));
    try std.testing.expect(!requiresTruncatePreparation("{\"plan\":{\"truncate_preparation\":null}}"));
    try std.testing.expect(!requiresTruncatePreparation("{\"source_location\":\"truncate_preparation\"}"));
}

test "SQL TRUNCATE preparation sender recognizes required source attachments without upgrading reset or plain plans" {
    var region: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const triggers = @import("antfly_local_sources").sql_catalog.triggers;
    const before: triggers.State = .{ .metadata_incarnation = @splat(9), .table_id = 7, .generation = 1 };
    const function = @import("antfly_local_sources").sql_catalog.routines.records.RoutineReference{ .id = 9, .namespace_id = 2, .database = "antfly", .namespace = "public", .name = "notice" };
    const truncate_state = try triggers.prepare(a, before, .{ .name = "truncate", .timing = .before, .events = .{ .truncate = true }, .level = .statement, .function = function }, false);
    const insert_state = try triggers.prepare(a, before, .{ .name = "insert", .timing = .before, .events = .{ .insert = true }, .level = .statement, .function = function }, false);
    const sql_job = "{\"source_kind\":\"empty_generation\",\"idempotency_namespace\":\"sql-truncate:basic:owner\"}";
    const reset_job = "{\"source_kind\":\"empty_generation\",\"idempotency_namespace\":\"native-unlogged-recovery\"}";
    const schema = try std.fmt.allocPrint(a, "{{\"sql_triggers\":{s}}}", .{try truncate_state.encode(a)});
    const insert_schema = try std.fmt.allocPrint(a, "{{\"sql_triggers\":{s}}}", .{try insert_state.encode(a)});
    const affected = try std.json.Stringify.valueAlloc(a, .{ .targets = &.{.{ .replace = .{ .table = .{ .schema_json = schema } } }} }, .{});
    defer a.free(affected);
    const plain = try std.json.Stringify.valueAlloc(a, .{ .targets = &.{.{ .replace = .{ .table = .{ .schema_json = insert_schema } } }} }, .{});
    defer a.free(plain);
    try std.testing.expect(requiresSqlTruncatePreparation(sql_job, affected));
    try std.testing.expect(!requiresSqlTruncatePreparation(reset_job, affected));
    try std.testing.expect(!requiresSqlTruncatePreparation(sql_job, plain));
    try std.testing.expect(!requiresSqlTruncatePreparation("{\"source_kind\":\"query_population\"}", affected));
}

test "SQL extension decoder marker ignores source text and recognizes escaped keys" {
    for ([_][]const u8{ "{}", "{\"source_json\":\"sql_extension\"}", "{\"sql_extension\":null}" }) |bytes| try std.testing.expect(!requiresSqlExtension(bytes));
    for ([_][]const u8{ "{\"sql_extension\":{}}", "{\"sql_extens\\u0069on\":{}}", "{" }) |bytes| try std.testing.expect(requiresSqlExtension(bytes));
}

test "SQL security label approval requires the independent SELinux decoder" {
    try std.testing.expect(requiresSqlSelinuxApproval(
        \\{"sql_security_label":{"selinux_approval":{"signature":[0]}}}
    ));
    try std.testing.expect(requiresSqlSelinuxApproval(
        \\{"sql_security_label":{"selinux_\u0061pproval":{}}}
    ));
    try std.testing.expect(!requiresSqlSelinuxApproval(
        \\{"sql_security_label":{"selinux_approval":null,"label":"selinux_approval"}}
    ));
    try std.testing.expect(!requiresSqlSelinuxApproval(
        \\{"other":{"selinux_approval":{}}}
    ));
}
