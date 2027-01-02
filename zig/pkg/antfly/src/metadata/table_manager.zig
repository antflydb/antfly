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
const record_reader = @import("antfly-json").records;

// Version 2 additionally enforces managed privacy sources and read fences.
/// v1: artifact sources; v2: privacy serving; v3: opaque index alias catalog state;
/// v4: lifecycle-scoped alias deletion validators.
pub const split_vector_protocol_version: u16 = 5;
pub const artifact_sources_protocol_version: u16 = split_vector_protocol_version;
/// The store understands native HBC authority markers, WAL recovery, and the
/// fail-closed placement contract used during rolling upgrades.
pub const dense_native_storage_protocol_version: u16 = 1;
/// Version 2 is the deployed coordinated-integrity contract. Version 3 also
/// executes captured query output, global row ordinals and sealed completion.
pub const coordinated_integrity_protocol_version: u16 = 2;
pub const query_population_protocol_version: u16 = 3;
pub const materialized_view_protocol_version: u16 = 4;
/// Raw graph reads fail closed under RLS; retained SQL graph cuts reauthorize
/// each traversed node. Publication requires every data owner to attest this.
pub const graph_row_policy_protocol_version: u16 = 5;
/// Native-local TEMP/UNLOGGED owners and authenticated boot recovery.
/// Artifact-backed restoration has an independent, stricter admission floor.
pub const native_relation_protocol_version: u16 = 6;
/// Atomic graph attachments in prepared primary-row intents.
pub const graph_transaction_protocol_version: u16 = 7;
comptime {
    // Store registration and status producers publish this exact constant.
    // A build cannot advertise semantic7 with the historical batch33 decoder.
    const batch = @import("../common/data_raft_protocol.zig");
    if (!batch.graphCapabilityCoupled(relational_topology_protocol_version, batch.batch_protocol_version))
        @compileError("semantic data7 requires serving Raft batch34");
}
/// Artifact-backed native restoration requires independently qualified image
/// repair and replay after owner loss. A decoder ceiling is not readiness.
pub const native_nonempty_restore_protocol_version: u16 = 10;
/// Paired schema/policy install requires the batch35 decoder at every owner.
pub const coupled_schema_policy_protocol_version: u16 = 8;

/// Query populations and proven empty images need only the native owner lane.
/// Artifact-backed images (including rewrites) additionally need durable repair.
pub fn nativeRestoreRequiredProtocolVersion(target: anytype) u16 {
    if (target.table.sql_persistence == null) return 0;
    if (!target.empty_generation and (target.rewrite != null or target.source_artifacts.len != 0))
        return native_nonempty_restore_protocol_version;
    return native_relation_protocol_version;
}
/// Stored requirements can be decoded before a serving binary advertises a
/// new capability. This ceiling grants neither placement nor native opens.
pub const maximum_decodable_relational_topology_floor_version: u16 = native_nonempty_restore_protocol_version;

/// Main's privacy read/write fences compose with the already qualified SQL
/// native/graph/coupled profile. This does not admit future artifact repair.
pub const privacy_protocol_version: u16 = 9;
pub const relational_topology_protocol_version: u16 = privacy_protocol_version;
pub const embedding_activity_protocol_version: u16 = 2;
const group_ids = @import("antfly_local_sources").common_group_ids;
const topology_records = @import("antfly_local_sources").common_topology_records;
const index_repair_status = @import("antfly_local_sources").common_index_repair_status;
const dense_native_storage_phase = @import("antfly_local_sources").common_dense_native_storage_phase;
pub const SchemaReaderCapabilities = @import("antfly_local_sources").common_schema_readers.ReaderCapabilities;
pub const SchemaReaderFloor = @import("antfly_local_sources").common_schema_readers.ReaderFloor;

pub fn requireSchemaReaderAtFloor(floor: SchemaReaderFloor, incoming: StoreRecord) !void {
    if (!floor.valid()) return error.InvalidSchemaReaderRequirements;
    if (!incoming.schema_reader.validForReporter(incoming.reporter_incarnation)) return error.InvalidStoreReporterFence;
    if (storeServesTableData(incoming.role) and !floor.admits(incoming.schema_reader, incoming.reporter_incarnation))
        return error.SchemaReaderUpgradeRequired;
}

test "system catalog schema reader admission covers custom data roles without conflating metadata roles" {
    const floor: SchemaReaderFloor = .{ .semantic_version = 30, .encoding_version = 31 };
    var record: StoreRecord = .{ .store_id = 1, .node_id = 1, .role = "ssd", .reporter_incarnation = 7 };
    try requireSchemaReaderAtFloor(.{}, record);
    try std.testing.expectError(error.SchemaReaderUpgradeRequired, requireSchemaReaderAtFloor(floor, record));
    record.role = "metadata";
    try requireSchemaReaderAtFloor(floor, record);
    record.role = "ssd";
    record.schema_reader = SchemaReaderCapabilities.current;
    try requireSchemaReaderAtFloor(floor, record);
    record.reporter_incarnation = 0;
    try std.testing.expectError(error.InvalidStoreReporterFence, requireSchemaReaderAtFloor(floor, record));
    record.role = "metadata";
    try std.testing.expectError(error.InvalidSchemaReaderRequirements, requireSchemaReaderAtFloor(.{ .semantic_version = 30 }, record));
}
const transition_state = @import("transition_state.zig");

pub const IndexRepairStatus = index_repair_status.IndexRepairStatus;
pub const DenseNativeStoragePhase = dense_native_storage_phase.DenseNativeStoragePhase;

pub const PlacementClass = enum {
    data,
    hot,
    cold,
    serving,
    bulk,
    archive,
};

pub const TableRecord = @import("antfly_local_sources").metadata_local_catalog.TableRecord;

/// Physical eligibility (no migration in progress) is distinct from the
/// visibility protocol. Classify before checking eligibility so an invalid
/// document destination cannot silently opt out of the distributed fence.
const TimelineSchema = @import("antfly_local_sources").schema_mod.ParsedTableSchema;

pub fn usesDocumentTimeline(table: TableRecord, schema: ?*const TimelineSchema) bool {
    if (table.storage.engine != .local or table.sql_persistence != null or table.sql_materialized_view_id != null) return false;
    const parsed = schema orelse return true; // implicit document schema
    return isDocumentSchema(parsed);
}

// Classify the full authored definition before compact routing discards
// its schema. A replacement may carry an old read schema during a rewrite.
pub fn documentTimelineRequired(alloc: std.mem.Allocator, table: TableRecord) !bool {
    return usesDocumentTimeline(table, null) and try documentSchemaRequiresTimeline(alloc, table.schema_json);
}

pub fn documentSchemaRequiresTimeline(alloc: std.mem.Allocator, authored: []const u8) !bool {
    if (authored.len == 0) return true;
    var schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, authored);
    defer schema.deinit(alloc);
    return isDocumentSchema(&schema);
}

fn isDocumentSchema(schema: *const TimelineSchema) bool {
    // Trigger attachments preserve SQL identity across a generation handoff.
    // They do not change the visibility of the physical document rows.
    return schema.storage_mode == .document;
}

pub fn freshDocumentTimeline(alloc: std.mem.Allocator, table: TableRecord) !bool {
    if (!try documentTimelineRequired(alloc, table)) return false;
    if (!table.eligibleForFreshTimeline()) return error.InvalidTableTopologyMutation;
    return true;
}

/// Process-local authority captured before selecting a scan. Standalone HA
/// fences the deployment epoch, while replicated catalogs fence the group.
pub const PrivacyAuthority = union(enum) {
    standalone: u64,
    replicated: @import("antfly_local_sources").api_operation.GroupWorkToken,

    pub fn generation(self: @This()) u64 {
        return switch (self) {
            .standalone => |epoch| epoch,
            .replicated => |owner| owner.generation,
        };
    }
};
pub const PrivacyWork = struct { table: TableRecord, authority: PrivacyAuthority };
pub const TableDefinition = TableRecord;
pub const TableDefinitionApplyOutcome = enum { accepted, rejected, unknown };

/// Runtime progress has no effect on routing, planning, or owner definitions.
/// The ordinary full-definition CAS still supplies concurrency protection.
pub fn privacyProgressOnly(a: std.mem.Allocator, before: TableRecord, after: TableRecord) !bool {
    return try privacyChange(a, before, after) != .definition;
}

pub fn privacyChange(a: std.mem.Allocator, before: TableRecord, after: TableRecord) !@import("antfly_local_sources").privacy_catalog.Change {
    // Unchanged CAS commands also drive resolver namespace maintenance.
    if (tableDefinitionsEqual(before, after)) return .definition;
    var immutable = after;
    immutable.indexes_json = before.indexes_json;
    if (!tableDefinitionsEqual(before, immutable)) return .definition;
    return @import("antfly_local_sources").privacy_catalog.classifyChange(a, before.indexes_json, after.indexes_json);
}

/// Policy installation acknowledges an immutable resource version. Worker
/// progress after the commit must not make that logical result ambiguous.
pub fn privacyPolicyInstallationMatches(a: std.mem.Allocator, before: TableRecord, requested: TableRecord, visible: TableRecord) !bool {
    if (!try privacyProgressOnly(a, requested, visible)) return false;
    const privacy = @import("antfly_local_sources").privacy_catalog;
    const prior = (try privacy.resourceVersion(a, before.indexes_json)) orelse 0;
    const installed = (try privacy.resourceVersion(a, requested.indexes_json)) orelse return false;
    return installed > prior;
}

pub fn tableDefinitionsEqual(lhs: TableDefinition, rhs: TableDefinition) bool {
    return lhs.requires_statement_timeline == rhs.requires_statement_timeline and
        std.meta.eql(lhs.statement_timeline, rhs.statement_timeline) and
        std.meta.eql(lhs.sql_persistence, rhs.sql_persistence) and std.mem.eql(u8, lhs.sql_native_indexes_json, rhs.sql_native_indexes_json) and lhs.sql_materialized_view_id == rhs.sql_materialized_view_id and std.meta.eql(lhs.schema_reader_requirements, rhs.schema_reader_requirements) and
        (if (lhs.full_text_read_index) |name| if (rhs.full_text_read_index) |other| std.mem.eql(u8, name, other) else false else rhs.full_text_read_index == null) and
        @import("antfly_local_sources").common_vector_migration.admissionsEqual(lhs.storage_migration, rhs.storage_migration) and
        std.meta.eql(lhs.storage, rhs.storage) and
        lhs.object_storage_generation == rhs.object_storage_generation and
        std.mem.eql(u8, &lhs.object_storage_identity, &rhs.object_storage_identity) and
        lhs.table_id == rhs.table_id and
        std.mem.eql(u8, lhs.name, rhs.name) and
        std.mem.eql(u8, lhs.description, rhs.description) and
        std.mem.eql(u8, lhs.schema_json, rhs.schema_json) and
        std.mem.eql(u8, lhs.read_schema_json, rhs.read_schema_json) and
        std.mem.eql(u8, lhs.relational_retirement_json, rhs.relational_retirement_json) and
        std.mem.eql(u8, lhs.lake_index_catalog_json, rhs.lake_index_catalog_json) and
        std.mem.eql(u8, lhs.indexes_json, rhs.indexes_json) and
        std.mem.eql(u8, lhs.replication_sources_json, rhs.replication_sources_json) and
        std.mem.eql(u8, lhs.placement_role, rhs.placement_role) and
        std.mem.eql(u8, lhs.restore_backup_id, rhs.restore_backup_id) and
        std.mem.eql(u8, lhs.restore_location, rhs.restore_location) and
        lhs.desired_replica_count == rhs.desired_replica_count and
        lhs.min_ranges == rhs.min_ranges;
}

/// Engine and primary key policy changes require explicit data migration. Object document
/// tables pin their physical store once and retain an immutable data definition.
/// Lake tables keep the existing metadata-fenced sidecar update lifecycle.
pub fn validateObjectTableMutation(a: std.mem.Allocator, before: TableRecord, after: TableRecord) !void {
    if (before.storage.engine != after.storage.engine or !std.meta.eql(before.storage.primary_key_policy_id, after.storage.primary_key_policy_id)) return error.ImmutableTableStorageSettings;
    if (before.storage.engine != .object) return;
    if (before.object_storage_generation != after.object_storage_generation) return error.ImmutableTableStorageSettings;
    if (!std.mem.allEqual(u8, &before.object_storage_identity, 0) and !std.mem.eql(u8, &before.object_storage_identity, &after.object_storage_identity)) return error.ImmutableTableStorageSettings;
    var schema = try std.json.parseFromSlice(std.json.Value, a, before.schema_json, .{});
    defer schema.deinit();
    const external = isExternalObjectSchema(schema.value);
    var replacement_schema = try std.json.parseFromSlice(std.json.Value, a, after.schema_json, .{});
    defer replacement_schema.deinit();
    if (external != isExternalObjectSchema(replacement_schema.value)) return error.ObjectTableDefinitionConflict;
    if (after.min_ranges != 0 or after.desired_replica_count != 0 or after.storage.dense_embeddings != .primary_lsm or after.storage_migration != null) return error.ObjectTablePlacementUnsupported;
    if (!external and (!std.mem.eql(u8, before.schema_json, after.schema_json) or !std.mem.eql(u8, before.read_schema_json, after.read_schema_json) or !try @import("antfly_local_sources").api_index_metadata.aliases.configurationEqual(a, before.indexes_json, after.indexes_json))) return error.ObjectTableDefinitionConflict;
}

fn isExternalObjectSchema(root: std.json.Value) bool {
    if (root != .object) return false;
    const source = root.object.get("base_source") orelse return false;
    if (source != .object) return false;
    const kind = source.object.get("kind") orelse return false;
    return kind == .string and std.mem.eql(u8, kind.string, "external");
}

pub const TableDefinitionFingerprint = [std.crypto.hash.sha2.Sha256.digest_length]u8;

fn hashTableDefinitionPart(hasher: *std.crypto.hash.sha2.Sha256, value: []const u8) void {
    var encoded_len: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &encoded_len, @intCast(value.len), .little);
    hasher.update(&encoded_len);
    hasher.update(value);
}

pub fn tableDefinitionFingerprint(table: TableDefinition) TableDefinitionFingerprint {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    // Preserve every existing definition digest, including previously activated tables.
    if (table.requires_statement_timeline) hasher.update("antfly-table-requires-statement-v1");
    if (table.statement_timeline) |timeline| {
        hasher.update("antfly-table-definition-statement-v1");
        hasher.update(&timeline.lineage);
        var epoch: [8]u8 = undefined;
        std.mem.writeInt(u64, &epoch, timeline.activation_epoch, .little);
        hasher.update(&epoch);
    } else hasher.update("antfly-table-definition-v1");
    if (table.sql_persistence) |descriptor| {
        hashTableDefinitionPart(&hasher, "sql-relation-persistence-v1");
        hasher.update(&descriptor.fingerprintUnchecked());
    }
    if (table.schema_reader_requirements) |requirements| {
        hashTableDefinitionPart(&hasher, "schema-reader-requirements-v1");
        var versions: [8]u8 = undefined;
        std.mem.writeInt(u32, versions[0..4], requirements.semantic_version, .little);
        std.mem.writeInt(u32, versions[4..8], requirements.encoding_version, .little);
        hasher.update(&versions);
    }
    if (table.storage_migration) |migration| {
        hashTableDefinitionPart(&hasher, "vector-migration-v1");
        hashTableDefinitionPart(&hasher, migration.request.job_id);
        hashTableDefinitionPart(&hasher, @tagName(migration.request.mode));
        inline for (comptime std.meta.fieldNames(@TypeOf(migration.request.budget))) |reflected_name| {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, @field(migration.request.budget, reflected_name), .little);
            hasher.update(&bytes);
        }
    }
    if (table.storage.engine != .local) {
        hashTableDefinitionPart(&hasher, "object-table-engine-v1");
        var generation: [8]u8 = undefined;
        std.mem.writeInt(u64, &generation, table.object_storage_generation, .little);
        hasher.update(&generation);
        hasher.update(&table.object_storage_identity);
    }
    if (table.storage.primary_key_policy_id) |policy_id| {
        hashTableDefinitionPart(&hasher, "managed-primary-key-policy-v1");
        hashTableDefinitionPart(&hasher, &policy_id.bytes);
    }
    // Preserve fingerprints of existing default-mode tables.
    if (table.storage.dense_embeddings != .primary_lsm)
        hashTableDefinitionPart(&hasher, @tagName(table.storage.dense_embeddings));
    var encoded: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &encoded, table.table_id, .little);
    hasher.update(&encoded);
    hashTableDefinitionPart(&hasher, table.name);
    hashTableDefinitionPart(&hasher, table.description);
    hashTableDefinitionPart(&hasher, table.schema_json);
    hashTableDefinitionPart(&hasher, table.read_schema_json);
    if (table.relational_retirement_json.len != 0) hashTableDefinitionPart(&hasher, table.relational_retirement_json);
    if (table.lake_index_catalog_json.len != 0) {
        hashTableDefinitionPart(&hasher, "lake-index-catalog-v1");
        hashTableDefinitionPart(&hasher, table.lake_index_catalog_json);
    }
    hashTableDefinitionPart(&hasher, table.indexes_json);
    hashTableDefinitionPart(&hasher, table.replication_sources_json);
    hashTableDefinitionPart(&hasher, table.placement_role);
    hashTableDefinitionPart(&hasher, table.restore_backup_id);
    hashTableDefinitionPart(&hasher, table.restore_location);
    std.mem.writeInt(u32, encoded[0..4], table.desired_replica_count, .little);
    hasher.update(encoded[0..4]);
    std.mem.writeInt(u32, encoded[0..4], table.min_ranges, .little);
    hasher.update(encoded[0..4]);
    var fingerprint: TableDefinitionFingerprint = undefined;
    hasher.final(&fingerprint);
    return fingerprint;
}

pub const TableMigrationState = topology_records.TableMigrationState;
pub const TableIndexCatalog = topology_records.TableIndexCatalog;
pub const RangeRecord = topology_records.RangeRecord;

/// Canonical ordering for every complete table keyspace projection. Keeping
/// this in the metadata domain lets backup admission, restore planning, and
/// Raft apply enforce exactly the same bytewise routing contract.
pub const sortKeyspaceRanges = @import("antfly_local_sources").metadata_local_catalog.sortKeyspaceRanges;

pub const validateCompleteKeyspaceRanges = @import("antfly_local_sources").metadata_local_catalog.validateCompleteKeyspaceRanges;

test "complete keyspace range validation requires both routing sentinels" {
    const complete = [_]RangeRecord{
        .{ .group_id = 7001, .table_id = 1, .start_key = "", .end_key = "m" },
        .{ .group_id = 7002, .table_id = 1, .start_key = "m", .end_key = null },
    };
    try validateCompleteKeyspaceRanges(&complete);

    const missing_leading = [_]RangeRecord{
        .{ .group_id = 7001, .table_id = 1, .start_key = "a", .end_key = null },
    };
    try std.testing.expectError(
        error.InvalidRangeTopology,
        validateCompleteKeyspaceRanges(&missing_leading),
    );

    const missing_trailing = [_]RangeRecord{
        .{ .group_id = 7001, .table_id = 1, .start_key = "", .end_key = "z" },
    };
    try std.testing.expectError(
        error.InvalidRangeTopology,
        validateCompleteKeyspaceRanges(&missing_trailing),
    );
}

pub const RestoreCompletionFingerprint = topology_records.RestoreCompletionFingerprint;
pub const empty_restore_completion_fingerprint =
    topology_records.empty_restore_completion_fingerprint;

fn hashRestoreCompletionPart(
    hasher: *std.crypto.hash.sha2.Sha256,
    value: []const u8,
) void {
    var len_bytes: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &len_bytes, @intCast(value.len), .little);
    hasher.update(&len_bytes);
    hasher.update(value);
}

pub fn restoreCompletionFingerprint(
    backup_id: []const u8,
    artifact_backup_id: []const u8,
    location: []const u8,
) RestoreCompletionFingerprint {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("antfly-restore-completion-v1");
    hashRestoreCompletionPart(&hasher, backup_id);
    hashRestoreCompletionPart(&hasher, artifact_backup_id);
    hashRestoreCompletionPart(&hasher, location);
    var fingerprint: RestoreCompletionFingerprint = undefined;
    hasher.final(&fingerprint);
    return fingerprint;
}

pub fn rangeRestoreCompletionMatches(
    record: RangeRecord,
    backup_id: []const u8,
    artifact_backup_id: []const u8,
    location: []const u8,
) bool {
    const expected = restoreCompletionFingerprint(
        backup_id,
        artifact_backup_id,
        location,
    );
    return std.mem.eql(
        u8,
        &record.completed_restore_fingerprint,
        &expected,
    );
}

/// Exact identity of a range-scoped restore intent. Completion commands carry
/// this value so a delayed proposal cannot clear a superseding restore.
pub const RestoreIntentIdentity = struct {
    group_id: u64,
    table_id: u64,
    backup_id: []const u8,
    artifact_backup_id: []const u8,
    location: []const u8,
    snapshot_path: []const u8,
    connection: []const u8,
    artifact_size_bytes: u64,
    artifact_sha256: []const u8,
    native_manifest_size_bytes: u64 = 0,
    native_manifest_sha256: []const u8 = "",
};

pub fn restoreIntentIdentity(record: RangeRecord) RestoreIntentIdentity {
    return .{
        .group_id = record.group_id,
        .table_id = record.table_id,
        .backup_id = record.restore_backup_id,
        .artifact_backup_id = record.restore_artifact_backup_id,
        .location = record.restore_location,
        .snapshot_path = record.restore_snapshot_path,
        .connection = record.restore_connection,
        .artifact_size_bytes = record.restore_artifact_size_bytes,
        .artifact_sha256 = record.restore_artifact_sha256,
        .native_manifest_size_bytes = record.restore_native_manifest_size_bytes,
        .native_manifest_sha256 = record.restore_native_manifest_sha256,
    };
}

pub fn restoreIntentMatchesRange(expected: RestoreIntentIdentity, record: RangeRecord) bool {
    return expected.group_id == record.group_id and
        expected.table_id == record.table_id and
        std.mem.eql(u8, expected.backup_id, record.restore_backup_id) and
        std.mem.eql(u8, expected.artifact_backup_id, record.restore_artifact_backup_id) and
        std.mem.eql(u8, expected.location, record.restore_location) and
        std.mem.eql(u8, expected.snapshot_path, record.restore_snapshot_path) and
        std.mem.eql(u8, expected.connection, record.restore_connection) and
        expected.artifact_size_bytes == record.restore_artifact_size_bytes and
        std.mem.eql(u8, expected.artifact_sha256, record.restore_artifact_sha256) and
        expected.native_manifest_size_bytes == record.restore_native_manifest_size_bytes and
        std.mem.eql(u8, expected.native_manifest_sha256, record.restore_native_manifest_sha256);
}

pub fn cloneRestoreIntentIdentity(
    alloc: std.mem.Allocator,
    identity: RestoreIntentIdentity,
) !RestoreIntentIdentity {
    const backup_id = try alloc.dupe(u8, identity.backup_id);
    errdefer alloc.free(backup_id);
    const artifact_backup_id = try alloc.dupe(u8, identity.artifact_backup_id);
    errdefer alloc.free(artifact_backup_id);
    const location = try alloc.dupe(u8, identity.location);
    errdefer alloc.free(location);
    const snapshot_path = try alloc.dupe(u8, identity.snapshot_path);
    errdefer alloc.free(snapshot_path);
    const connection = try alloc.dupe(u8, identity.connection);
    errdefer alloc.free(connection);
    const artifact_sha256 = try alloc.dupe(u8, identity.artifact_sha256);
    errdefer alloc.free(artifact_sha256);
    const native_manifest_sha256 = try alloc.dupe(u8, identity.native_manifest_sha256);
    errdefer alloc.free(native_manifest_sha256);
    return .{
        .group_id = identity.group_id,
        .table_id = identity.table_id,
        .backup_id = backup_id,
        .artifact_backup_id = artifact_backup_id,
        .location = location,
        .snapshot_path = snapshot_path,
        .connection = connection,
        .artifact_size_bytes = identity.artifact_size_bytes,
        .artifact_sha256 = artifact_sha256,
        .native_manifest_size_bytes = identity.native_manifest_size_bytes,
        .native_manifest_sha256 = native_manifest_sha256,
    };
}

pub fn freeRestoreIntentIdentity(
    alloc: std.mem.Allocator,
    identity: RestoreIntentIdentity,
) void {
    alloc.free(identity.backup_id);
    alloc.free(identity.artifact_backup_id);
    alloc.free(identity.location);
    alloc.free(identity.snapshot_path);
    alloc.free(identity.connection);
    alloc.free(identity.artifact_sha256);
    alloc.free(identity.native_manifest_sha256);
}

pub fn clearOwnedRangeRestoreIntent(alloc: std.mem.Allocator, record: *RangeRecord) !void {
    const completed_restore_fingerprint = restoreCompletionFingerprint(
        record.restore_backup_id,
        record.restore_artifact_backup_id,
        record.restore_location,
    );
    const backup_id = try alloc.dupe(u8, "");
    errdefer alloc.free(backup_id);
    const artifact_backup_id = try alloc.dupe(u8, "");
    errdefer alloc.free(artifact_backup_id);
    const location = try alloc.dupe(u8, "");
    errdefer alloc.free(location);
    const snapshot_path = try alloc.dupe(u8, "");
    errdefer alloc.free(snapshot_path);
    const connection = try alloc.dupe(u8, "");
    errdefer alloc.free(connection);
    const artifact_sha256 = try alloc.dupe(u8, "");
    errdefer alloc.free(artifact_sha256);
    const native_manifest_sha256 = try alloc.dupe(u8, "");
    errdefer alloc.free(native_manifest_sha256);

    alloc.free(record.restore_backup_id);
    alloc.free(record.restore_artifact_backup_id);
    alloc.free(record.restore_location);
    alloc.free(record.restore_snapshot_path);
    alloc.free(record.restore_connection);
    alloc.free(record.restore_artifact_sha256);
    alloc.free(record.restore_native_manifest_sha256);
    record.restore_backup_id = backup_id;
    record.restore_artifact_backup_id = artifact_backup_id;
    record.restore_location = location;
    record.restore_snapshot_path = snapshot_path;
    record.restore_connection = connection;
    record.restore_artifact_size_bytes = 0;
    record.restore_artifact_sha256 = artifact_sha256;
    record.restore_native_manifest_size_bytes = 0;
    record.restore_native_manifest_sha256 = native_manifest_sha256;
    record.completed_restore_fingerprint = completed_restore_fingerprint;
}

pub fn rangeRecordsEqual(lhs: RangeRecord, rhs: RangeRecord) bool {
    return lhs.group_id == rhs.group_id and
        lhs.range_id == rhs.range_id and
        lhs.table_id == rhs.table_id and
        std.mem.eql(u8, lhs.start_key, rhs.start_key) and
        ((lhs.end_key == null and rhs.end_key == null) or
            (lhs.end_key != null and rhs.end_key != null and std.mem.eql(u8, lhs.end_key.?, rhs.end_key.?))) and
        lhs.doc_identity_shard_id == rhs.doc_identity_shard_id and
        lhs.doc_identity_range_id == rhs.doc_identity_range_id and
        lhs.split_attempt_epoch == rhs.split_attempt_epoch and
        std.mem.eql(u8, lhs.restore_backup_id, rhs.restore_backup_id) and
        std.mem.eql(u8, lhs.restore_artifact_backup_id, rhs.restore_artifact_backup_id) and
        std.mem.eql(u8, lhs.restore_location, rhs.restore_location) and
        std.mem.eql(u8, lhs.restore_snapshot_path, rhs.restore_snapshot_path) and
        std.mem.eql(u8, lhs.restore_connection, rhs.restore_connection) and
        lhs.restore_artifact_size_bytes == rhs.restore_artifact_size_bytes and
        std.mem.eql(u8, lhs.restore_artifact_sha256, rhs.restore_artifact_sha256) and
        lhs.restore_native_manifest_size_bytes == rhs.restore_native_manifest_size_bytes and
        std.mem.eql(u8, lhs.restore_native_manifest_sha256, rhs.restore_native_manifest_sha256) and
        std.mem.eql(u8, &lhs.restore_admission_fingerprint, &rhs.restore_admission_fingerprint) and
        std.mem.eql(
            u8,
            &lhs.completed_restore_fingerprint,
            &rhs.completed_restore_fingerprint,
        );
}

/// Restore publication is monotonic: immediately after the catalog publishes
/// an active restore intent, a data node may complete it and clear the
/// transient restore fields. Admission retries and post-commit verification
/// must therefore accept either the exact published record or that one valid
/// successor state. All topology and document-identity fields remain exact,
/// and the completion fingerprint proves which restore cleared the intent.
pub fn rangeMatchesRestorePublication(
    projected: RangeRecord,
    expected: RangeRecord,
) bool {
    if (rangeRecordsEqual(projected, expected)) return true;

    if (expected.restore_backup_id.len == 0 or
        expected.restore_artifact_backup_id.len == 0 or
        expected.restore_location.len == 0)
    {
        return false;
    }
    if (projected.restore_backup_id.len != 0 or
        projected.restore_artifact_backup_id.len != 0 or
        projected.restore_location.len != 0 or
        projected.restore_snapshot_path.len != 0 or
        projected.restore_connection.len != 0 or
        projected.restore_artifact_size_bytes != 0 or
        projected.restore_artifact_sha256.len != 0 or
        projected.restore_native_manifest_size_bytes != 0 or
        projected.restore_native_manifest_sha256.len != 0)
    {
        return false;
    }

    return projected.group_id == expected.group_id and
        projected.range_id == expected.range_id and
        projected.table_id == expected.table_id and
        std.mem.eql(u8, projected.start_key, expected.start_key) and
        ((projected.end_key == null and expected.end_key == null) or
            (projected.end_key != null and expected.end_key != null and
                std.mem.eql(u8, projected.end_key.?, expected.end_key.?))) and
        projected.doc_identity_shard_id == expected.doc_identity_shard_id and
        projected.doc_identity_range_id == expected.doc_identity_range_id and
        projected.split_attempt_epoch == expected.split_attempt_epoch and
        std.mem.eql(u8, &projected.restore_admission_fingerprint, &expected.restore_admission_fingerprint) and
        rangeRestoreCompletionMatches(
            projected,
            expected.restore_backup_id,
            expected.restore_artifact_backup_id,
            expected.restore_location,
        );
}

pub const node_lifecycle_active = "active";
pub const node_lifecycle_draining = "draining";
pub const node_lifecycle_finalizing = "finalizing";

/// Data-store protocol required to stage, validate, and atomically publish a
/// native backup generation without discarding validated generated indexes.
/// Persisting this per store lets metadata fence restore placement during a
/// rolling data-plane upgrade instead of relying on the metadata codec level.
/// Version 2 decodes restore admission witnesses. Version 3 additionally owns
/// validated-scope finalization and rejects live transaction debt.
pub const native_generation_restore_finalization_version: u16 = 3;
/// Version 4 emits ML-DSA-87 native acceptance under the metadata proof floor.
pub const native_generation_restore_mldsa87_version: u16 = 4;
/// Owners can countersign SQL image initialization and adoption.
pub const native_sql_binding_pq_version: u16 = 5;
/// Native owners countersign FK generation and source retirement receipts.
pub const native_fk_generation_pq_version: u16 = 6;
/// Hidden unlogged FK children use boot-pinned initialization and recovery.
pub const native_initial_child_protocol_version: u16 = 7;
pub const native_fk_lifetime_protocol_version: u16 = 8;
pub const native_generation_restore_protocol_version = native_fk_lifetime_protocol_version;
/// Published HBC image restoration still requires only its original decoder.
pub const native_generation_restore_base_protocol_version: u16 = 1;

pub fn nodeLifecycleActive(lifecycle: []const u8) bool {
    return std.mem.eql(u8, lifecycle, node_lifecycle_active);
}

pub fn nodeLifecycleFinalizing(lifecycle: []const u8) bool {
    return std.mem.eql(u8, lifecycle, node_lifecycle_finalizing);
}

pub const NodeRecord = struct {
    node_id: u64,
    role: []const u8 = "data",
    lifecycle: []const u8 = node_lifecycle_active,
};

pub const StoreRecord = struct {
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try stringifyReaderReport(self, writer, false);
    }

    pub fn writeTableListing(self: @This(), writer: anytype) !void {
        try stringifyReaderReport(self, writer, true);
    }

    store_id: u64,
    node_id: u64,
    /// Random non-zero process incarnation established by store registration.
    /// Status generations are comparable only within this incarnation.
    reporter_incarnation: u64 = 0,
    /// Durable physical identity of the store's replica-root directory.
    /// Unlike reporter_incarnation this survives same-disk process restart;
    /// replacing that root must create a different value before registration.
    replica_root_incarnation: u128 = 0,
    /// Ed25519 verifier for retirement receipts from this exact physical root.
    /// Once registered, the same root must never silently replace this key.
    replica_root_public_key: [32]u8 = @splat(0),
    /// Highest status snapshot generation accepted for `reporter_incarnation`.
    status_generation: u64 = 0,
    /// Non-zero only after this store can parse, materialize, and report the
    /// generalized artifact-source index contract. Missing means an older or
    /// not-yet-observed reporter and therefore fails cluster admission closed.
    artifact_sources_protocol_version: u16 = 0,
    native_generation_restore_version: u16 = 0,
    dense_native_storage_protocol_version: u16 = 0,
    relational_topology_protocol_version: u16 = 0,
    /// Schema interpretation/ASCH decoding, independent of data-Raft support.
    /// Missing capabilities remain unknown during a rolling upgrade.
    schema_reader: SchemaReaderCapabilities = .{},
    api_url: []const u8 = "",
    raft_url: []const u8 = "",
    role: []const u8 = "data",
    health_class: []const u8 = "healthy",
    failure_domain: []const u8 = "",
    live: bool = true,
    drain_requested: bool = false,
    capacity_bytes: u64 = 0,
    available_bytes: u64 = 0,
    lease_pressure: u32 = 0,
    read_load: u32 = 0,
    write_load: u32 = 0,
    active_backfills: u32 = 0,
    backfill_progress_millis: u16 = 1000,
    group_statuses: []GroupStatusReport = &.{},
    runtime_statuses: []RuntimeGroupStatusReport = &.{},
};

pub const GroupStatusReport = struct {
    group_id: u64,
    /// Placement incarnation observed by the reporting store. A relocation
    /// target may only be promoted from status produced for the same
    /// incarnation as its placement intent.
    relocation_generation: u64 = 0,
    /// Highest data-Raft log index applied to this store's local state
    /// machine for the group.
    raft_applied_index: u64 = 0,
    /// Raft term observed with the membership and leadership fields below.
    /// Unlike report timestamps, terms are comparable across replicas.
    raft_term: u64 = 0,
    /// Applied Raft index at which this replica observed `voter_set_fingerprint`.
    /// Conflicting membership from a lower index is stale evidence, while a
    /// leader may resolve a conflict only after observing at least this index.
    raft_membership_index: u64 = 0,
    doc_count: u64 = 0,
    disk_bytes: u64 = 0,
    disk_bytes_known: bool = false,
    empty: bool = true,
    created_at_millis: u64 = 0,
    updated_at_millis: u64 = 0,
    /// Durable reallocation request observed before this status was collected.
    /// This is a causal barrier; timestamps remain only a rolling-upgrade
    /// fallback for reporters that predate this field.
    observed_reallocation_request_id: u128 = 0,
    local_leader: bool = false,
    local_voter: bool = false,
    voter_count: u16 = 0,
    voter_set_known: bool = false,
    voter_set_fingerprint: VoterSetFingerprint = @as([voter_set_fingerprint_len]u8, @splat(0)),
    joint_consensus: bool = false,
    transition_pending: bool = false,
    replay_required: bool = false,
    replay_caught_up: bool = false,
    cutover_ready: bool = false,
    reads_ready_after_cutover: bool = false,
};

pub const voter_set_fingerprint_len = std.crypto.hash.sha2.Sha256.digest_length;
pub const VoterSetFingerprint = [voter_set_fingerprint_len]u8;

pub const ResolvedVoterSetEvidence = struct {
    voter_count_known: bool,
    voter_count: u16,
    from_leader: bool,
    voter_set_known: bool = false,
    voter_set_fingerprint: VoterSetFingerprint = @as([voter_set_fingerprint_len]u8, @splat(0)),
    membership_index: u64 = 0,
};

/// A replica without a persisted creation time reports its first observation.
/// Every current member can establish that the group already existed by
/// then. The most complete size report need not carry any age evidence.
pub const GroupCreationEvidence = struct {
    first_seen_millis: u64 = 0,

    pub fn observe(self: *GroupCreationEvidence, report: GroupStatusReport) void {
        const created = report.created_at_millis;
        if (created != 0 and (self.first_seen_millis == 0 or created < self.first_seen_millis))
            self.first_seen_millis = created;
    }
};

pub const GroupLeaderCandidate = struct {
    store_id: u64,
    report: GroupStatusReport,
};

/// Selects a leader report using Raft evidence that is comparable across
/// replicas. Reporter timestamps are deliberately excluded: they are useful
/// for freshness, but cannot establish authority across hosts. Callers must
/// first fence each report against its own placement's relocation generation;
/// those generations are member-local and cannot order reports across stores.
pub const GroupLeaderEvidence = struct {
    max_raft_term: u64 = 0,
    max_membership_index: u64 = 0,
    candidate: ?GroupLeaderCandidate = null,
    ambiguous: bool = false,

    pub fn observe(
        self: *@This(),
        store_id: u64,
        report: GroupStatusReport,
    ) void {
        self.max_membership_index = @max(
            self.max_membership_index,
            report.raft_membership_index,
        );
        if (report.raft_term > self.max_raft_term) {
            self.max_raft_term = report.raft_term;
            self.candidate = null;
            self.ambiguous = false;
        } else if (report.raft_term < self.max_raft_term) {
            return;
        }
        if (!report.local_leader) return;

        if (self.candidate) |current| {
            if (current.report.raft_term < report.raft_term) {
                self.candidate = .{ .store_id = store_id, .report = report };
                self.ambiguous = false;
                return;
            }
            if (current.store_id != store_id) {
                // Two stores claiming leadership in the same Raft term is
                // contradictory evidence. Fail closed until a higher term
                // resolves it.
                self.ambiguous = true;
                return;
            }
            if (report.raft_membership_index > current.report.raft_membership_index or
                (report.raft_membership_index == current.report.raft_membership_index and
                    report.raft_applied_index > current.report.raft_applied_index) or
                (report.raft_membership_index == current.report.raft_membership_index and
                    report.raft_applied_index == current.report.raft_applied_index and
                    report.updated_at_millis > current.report.updated_at_millis))
            {
                self.candidate = .{ .store_id = store_id, .report = report };
            }
            return;
        }
        self.candidate = .{ .store_id = store_id, .report = report };
    }

    pub fn resolve(self: @This()) ?GroupLeaderCandidate {
        if (self.ambiguous) return null;
        const candidate = self.candidate orelse return null;
        if (candidate.report.raft_term != self.max_raft_term or
            candidate.report.raft_membership_index < self.max_membership_index)
        {
            return null;
        }
        return candidate;
    }
};

/// Merges membership observations without allowing a reporter that explicitly
/// lacks Raft voter-set knowledge to poison authoritative evidence. A count
/// from such a reporter remains useful as a conservative fallback; once any
/// fingerprint-qualified evidence exists, only qualified reports can conflict
/// with it. As with leader evidence, callers own per-member relocation fences.
pub const VoterSetEvidence = struct {
    fallback_voter_count: ?u16 = null,
    fallback_membership_index: u64 = 0,
    ambiguous_fallback_voter_count: bool = false,
    known_voter_count: ?u16 = null,
    known_voter_set_fingerprint: VoterSetFingerprint = @as([voter_set_fingerprint_len]u8, @splat(0)),
    known_membership_index: u64 = 0,
    has_known_voter_set: bool = false,
    ambiguous_known_voter_set: bool = false,

    pub fn observe(self: *@This(), report: GroupStatusReport) void {
        if (report.voter_count == 0) return;
        if (self.fallback_voter_count == null or
            report.raft_membership_index > self.fallback_membership_index)
        {
            self.fallback_voter_count = report.voter_count;
            self.fallback_membership_index = report.raft_membership_index;
            self.ambiguous_fallback_voter_count = false;
        } else if (report.raft_membership_index == self.fallback_membership_index) {
            if (self.fallback_voter_count.? != report.voter_count)
                self.ambiguous_fallback_voter_count = true;
        }
        if (!report.voter_set_known) return;

        if (!self.has_known_voter_set or
            report.raft_membership_index > self.known_membership_index)
        {
            self.known_voter_count = report.voter_count;
            self.known_voter_set_fingerprint = report.voter_set_fingerprint;
            self.known_membership_index = report.raft_membership_index;
            self.has_known_voter_set = true;
            self.ambiguous_known_voter_set = false;
            return;
        }
        if (report.raft_membership_index < self.known_membership_index) return;
        if (self.known_voter_count.? != report.voter_count or
            !std.mem.eql(
                u8,
                &self.known_voter_set_fingerprint,
                &report.voter_set_fingerprint,
            ))
        {
            self.ambiguous_known_voter_set = true;
        }
    }

    pub fn resolve(
        self: @This(),
        authoritative_leader: ?GroupStatusReport,
    ) ResolvedVoterSetEvidence {
        if (authoritative_leader) |leader| {
            if (leader.voter_set_known and
                leader.voter_count > 0 and
                (!self.has_known_voter_set or
                    leader.raft_membership_index >= self.known_membership_index))
            {
                return .{
                    .voter_count_known = true,
                    .voter_count = leader.voter_count,
                    .from_leader = true,
                    .voter_set_known = true,
                    .voter_set_fingerprint = leader.voter_set_fingerprint,
                    .membership_index = leader.raft_membership_index,
                };
            }
        }
        if (self.has_known_voter_set and
            self.known_membership_index >= self.fallback_membership_index)
        {
            return .{
                .voter_count_known = !self.ambiguous_known_voter_set,
                .voter_count = self.known_voter_count.?,
                .from_leader = false,
                .voter_set_known = !self.ambiguous_known_voter_set,
                .voter_set_fingerprint = self.known_voter_set_fingerprint,
                .membership_index = self.known_membership_index,
            };
        }
        return .{
            .voter_count_known = self.fallback_voter_count != null and
                !self.ambiguous_fallback_voter_count,
            .voter_count = self.fallback_voter_count orelse 0,
            .from_leader = false,
        };
    }
};

test "table manager leader evidence does not compare member-local relocation generations" {
    var evidence: GroupLeaderEvidence = .{};
    evidence.observe(102, .{
        .group_id = 77,
        .relocation_generation = 4,
        .local_leader = true,
        .local_voter = true,
        .raft_term = 9,
        .raft_membership_index = 80,
    });
    evidence.observe(105, .{
        .group_id = 77,
        .relocation_generation = 5,
        .local_voter = true,
        .raft_term = 9,
        .raft_membership_index = 80,
    });

    const leader = evidence.resolve() orelse return error.MissingLeader;
    try std.testing.expectEqual(@as(u64, 102), leader.store_id);
}

test "table manager voter set evidence is order independent when newer reports lack fingerprints" {
    const older_known: GroupStatusReport = .{
        .group_id = 1,
        .voter_count = 3,
        .voter_set_known = true,
        .voter_set_fingerprint = @as([voter_set_fingerprint_len]u8, @splat(0x11)),
        .raft_membership_index = 10,
    };
    const newer_unqualified: GroupStatusReport = .{
        .group_id = 1,
        .voter_count = 5,
        .raft_membership_index = 20,
    };

    var forward: VoterSetEvidence = .{};
    forward.observe(older_known);
    forward.observe(newer_unqualified);
    const forward_result = forward.resolve(null);

    var reverse: VoterSetEvidence = .{};
    reverse.observe(newer_unqualified);
    reverse.observe(older_known);
    const reverse_result = reverse.resolve(null);

    try std.testing.expectEqual(forward_result, reverse_result);
    try std.testing.expect(forward_result.voter_count_known);
    try std.testing.expectEqual(@as(u16, 5), forward_result.voter_count);
    try std.testing.expect(!forward_result.from_leader);
}

pub fn normalizedVoterCount(node_ids: []const u64, required_node_id: ?u64) usize {
    var count: usize = 0;
    for (node_ids, 0..) |node_id, index| {
        var first = true;
        for (node_ids[0..index]) |previous| {
            if (previous == node_id) {
                first = false;
                break;
            }
        }
        if (first) count += 1;
    }
    if (required_node_id) |required| {
        for (node_ids) |node_id| {
            if (node_id == required) return count;
        }
        count += 1;
    }
    return count;
}

/// Produces a canonical membership fingerprint without allocating. Raft voter
/// sets are unique and small, so an O(n^2) ordered scan is preferable to
/// allocating and sorting on every status report.
pub fn voterSetFingerprint(node_ids: []const u64, required_node_id: ?u64) VoterSetFingerprint {
    var hasher = std.crypto.hash.sha2.Sha256.init(.{});
    hasher.update("antfly-raft-voter-set-v1\x00");

    const count = normalizedVoterCount(node_ids, required_node_id);
    var count_bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &count_bytes, @intCast(count), .big);
    hasher.update(&count_bytes);

    var previous: ?u64 = null;
    for (0..count) |_| {
        var next: ?u64 = null;
        for (node_ids) |node_id| {
            if (previous != null and node_id <= previous.?) continue;
            if (next == null or node_id < next.?) next = node_id;
        }
        if (required_node_id) |node_id| {
            if ((previous == null or node_id > previous.?) and (next == null or node_id < next.?)) {
                next = node_id;
            }
        }
        const node_id = next orelse unreachable;
        var node_bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &node_bytes, node_id, .big);
        hasher.update(&node_bytes);
        previous = node_id;
    }

    var digest: VoterSetFingerprint = undefined;
    hasher.final(&digest);
    return digest;
}

pub const store_runtime_reference_header = "X-Antfly-Store-Runtime-Reference";

pub const StoreStatusReport = struct {
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try stringifyReaderReport(self, writer, false);
    }

    relational_topology_protocol_version: u16 = 0,
    schema_reader: SchemaReaderCapabilities = .{},
    store_id: u64,
    /// Internal heartbeat endpoint only: retain committed runtime observations
    /// for this exact reporter incarnation and status generation.
    runtime_reference: bool = false,
    /// Version of the volatile owner-activity projection carried by this
    /// heartbeat. Zero means absent/legacy; version 2 is the current schema.
    /// This is intentionally not copied into StoreRecord or Raft state.
    embedding_activity_protocol_version: u16 = 0,
    /// Monotonic volatile report order within `reporter_incarnation`. This is
    /// independent from `status_generation` and never reaches StoreRecord.
    embedding_activity_sequence: u64 = 0,
    /// Must match the incarnation established by store registration. Zero is
    /// reserved for rolling-upgrade compatibility with legacy reporters.
    reporter_incarnation: u64 = 0,
    /// Monotonic snapshot generation within `reporter_incarnation`.
    status_generation: u64 = 0,
    artifact_sources_protocol_version: u16 = 0,
    dense_native_storage_protocol_version: u16 = 0,
    live: bool = true,
    health_class: []const u8 = "healthy",
    capacity_bytes: u64 = 0,
    available_bytes: u64 = 0,
    lease_pressure: u32 = 0,
    read_load: u32 = 0,
    write_load: u32 = 0,
    active_backfills: u32 = 0,
    backfill_progress_millis: u16 = 1000,
    group_statuses: []GroupStatusReport = &.{},
    runtime_statuses: []RuntimeGroupStatusReport = &.{},
};

fn stringifyReaderReport(record: anytype, writer: anytype, comptime table_listing: bool) !void {
    try writer.beginObject();
    inline for (@typeInfo(@TypeOf(record)).@"struct".field_names) |name| {
        // Keep legacy JSON envelopes byte-for-byte unchanged when unknown.
        if (comptime std.mem.eql(u8, name, "schema_reader")) {
            if (!table_listing and record.schema_reader.known()) {
                try writer.objectField(name);
                try writer.write(@field(record, name));
            }
        } else if (comptime table_listing and std.mem.eql(u8, name, "runtime_statuses")) {
            try writer.objectField(name);
            try writer.beginArray();
            for (record.runtime_statuses) |status| {
                try writer.beginObject();
                // Freeze this presentation projection at the released v0.3
                // fields. Runtime report extensions belong on control routes.
                inline for (.{
                    "table_id",            "table_name",          "group_id",          "store_id",                    "node_id",                     "updated_at_ns",        "source",                      "freshness",
                    "topology_generation", "lsm_root_generation", "status_generation", "target_observation_revision", "target_observation_complete", "schema_epoch",         "doc_count",                   "disk_bytes",
                    "disk_bytes_known",    "created_at_millis",   "index_count",       "enrichment",                  "async_indexing_active",       "async_startup_active", "async_dense_catch_up_active", "async_bulk_coalescing_active",
                    "doc_identity",        "doc_set_planning",    "indexes",
                }) |field| {
                    try writer.objectField(field);
                    try writer.write(@field(status, field));
                }
                try writer.endObject();
            }
            try writer.endArray();
        } else {
            try writer.objectField(name);
            try writer.write(@field(record, name));
        }
    }
    try writer.endObject();
}

/// Generation zero is valid before the first snapshot, but a generation can
/// never exist without the process incarnation that gives it meaning.
pub fn reporterFenceValid(reporter_incarnation: u64, status_generation: u64) bool {
    return reporter_incarnation != 0 or status_generation == 0;
}

pub fn embeddingActivityProtocolValid(reporter_incarnation: u64, protocol_version: u16) bool {
    return (protocol_version == 0 or protocol_version == embedding_activity_protocol_version) and
        (protocol_version == 0 or reporter_incarnation != 0);
}

/// Sequenced activity is all-or-nothing: legacy reports omit both fields,
/// while the current protocol requires a process incarnation and report order.
pub fn embeddingActivityReportValid(
    reporter_incarnation: u64,
    protocol_version: u16,
    activity_sequence: u64,
) bool {
    if (!embeddingActivityProtocolValid(reporter_incarnation, protocol_version)) return false;
    return if (protocol_version == 0)
        activity_sequence == 0
    else
        activity_sequence != 0;
}

/// Activity observation validity is explicit per index. Legacy reports cannot
/// smuggle volatile samples into the current cache, and current observations
/// must carry both incarnation and sample ordering fences.
pub fn embeddingActivitySamplesValid(
    protocol_version: u16,
    runtime_statuses: []const RuntimeGroupStatusReport,
) bool {
    for (runtime_statuses) |runtime_status| {
        for (runtime_status.indexes) |index_status| {
            if (!index_status.embedding_activity_observed) continue;
            if (protocol_version != embedding_activity_protocol_version or
                index_status.embedding_activity.epoch == 0 or
                index_status.embedding_activity.sample_sequence == 0) return false;
        }
    }
    return true;
}

pub fn artifactSourcesProtocolValid(reporter_incarnation: u64, protocol_version: u16) bool {
    return protocol_version <= artifact_sources_protocol_version and
        (protocol_version == 0 or reporter_incarnation != 0);
}

/// Capability admission is intentionally stricter than wire validation.
/// Version zero is a valid rolling-upgrade record, but it is never proof that
/// the store can materialize the generalized artifact-source index contract.
pub fn artifactSourcesProtocolSupported(reporter_incarnation: u64, protocol_version: u16) bool {
    return reporter_incarnation != 0 and
        protocol_version >= 1 and
        artifactSourcesProtocolValid(reporter_incarnation, protocol_version);
}

pub fn privacyProtocolSupported(reporter_incarnation: u64, protocol_version: u16) bool {
    return reporter_incarnation != 0 and protocol_version >= 2 and artifactSourcesProtocolValid(reporter_incarnation, protocol_version);
}

pub fn indexAliasesProtocolSupported(reporter_incarnation: u64, protocol_version: u16) bool {
    return reporter_incarnation != 0 and protocol_version >= 3 and artifactSourcesProtocolValid(reporter_incarnation, protocol_version);
}

pub fn indexAliasLifecycleProtocolSupported(reporter_incarnation: u64, protocol_version: u16) bool {
    return reporter_incarnation != 0 and protocol_version >= 4 and artifactSourcesProtocolValid(reporter_incarnation, protocol_version);
}

pub fn denseNativeStorageProtocolValid(reporter_incarnation: u64, protocol_version: u16) bool {
    return protocol_version <= dense_native_storage_protocol_version and
        (protocol_version == 0 or reporter_incarnation != 0);
}

pub fn denseNativeStorageProtocolSupported(reporter_incarnation: u64, protocol_version: u16) bool {
    return reporter_incarnation != 0 and
        protocol_version >= dense_native_storage_protocol_version and
        denseNativeStorageProtocolValid(reporter_incarnation, protocol_version);
}

/// Store roles are placement classes, not process kinds. Data runtimes may use
/// custom roles such as `hot` or `cold`; only the metadata-only role is known
/// not to host table shards.
pub fn storeServesTableData(role: []const u8) bool {
    return !std.mem.eql(u8, role, "metadata");
}

test "artifact source protocol support fails closed and includes custom placement roles" {
    try std.testing.expect(!artifactSourcesProtocolSupported(0, artifact_sources_protocol_version));
    try std.testing.expect(!artifactSourcesProtocolSupported(7, 0));
    try std.testing.expect(artifactSourcesProtocolSupported(7, artifact_sources_protocol_version));
    try std.testing.expect(storeServesTableData("data"));
    try std.testing.expect(storeServesTableData("hot"));
    try std.testing.expect(storeServesTableData("cold"));
    try std.testing.expect(!storeServesTableData("metadata"));
}

test "embedding activity protocol requires an incarnation fence" {
    try std.testing.expect(embeddingActivityProtocolValid(0, 0));
    try std.testing.expect(!embeddingActivityProtocolValid(0, embedding_activity_protocol_version));
    try std.testing.expect(embeddingActivityProtocolValid(7, embedding_activity_protocol_version));
    try std.testing.expect(!embeddingActivityProtocolValid(7, embedding_activity_protocol_version - 1));
    try std.testing.expect(!embeddingActivityProtocolValid(7, embedding_activity_protocol_version + 1));
    try std.testing.expect(embeddingActivityReportValid(0, 0, 0));
    try std.testing.expect(!embeddingActivityReportValid(7, 0, 1));
    try std.testing.expect(!embeddingActivityReportValid(7, embedding_activity_protocol_version, 0));
    try std.testing.expect(embeddingActivityReportValid(7, embedding_activity_protocol_version, 1));

    var indexes = [_]RuntimeIndexStatusReport{.{
        .embedding_activity_observed = true,
        .embedding_activity = .{ .epoch = 3, .sample_sequence = 4 },
    }};
    const groups = [_]RuntimeGroupStatusReport{.{ .indexes = indexes[0..] }};
    try std.testing.expect(embeddingActivitySamplesValid(embedding_activity_protocol_version, &groups));
    try std.testing.expect(!embeddingActivitySamplesValid(0, &groups));
    indexes[0].embedding_activity.sample_sequence = 0;
    try std.testing.expect(!embeddingActivitySamplesValid(embedding_activity_protocol_version, &groups));
}

pub const RuntimeEnrichmentStatusReport = struct {
    output_counts: @import("inference_chunker").outputs.CoverageCounts = .{},
    output_counts_available: bool = false,
    enabled: bool = false,
    lease_owned: bool = true,
    has_lease: bool = false,
    acquisition_count: u64 = 0,
    lease_acquire_failures: u64 = 0,
    lost_leases: u64 = 0,
    last_acquired_ms: u64 = 0,
    target_sequence: u64 = 0,
    applied_sequence: u64 = 0,
    projection_checkpoint_status: []const u8 = "clean",
    projection_checkpoint_applied_sequence: u64 = 0,
    projection_checkpoint_generation: u64 = 0,
    projection_checkpoint_config_hash: u64 = 0,
    projection_checkpoint_identity_consistent: bool = true,
    checkpoint_replay_tail_sequence_count: u64 = 0,
    processed_requests: u64 = 0,
    error_count: u64 = 0,
    retryable_error_count: u64 = 0,
    fatal_error_count: u64 = 0,
    consecutive_retry_count: u32 = 0,
    next_retry_at_ms: u64 = 0,
    retrying: bool = false,
    worker_failed: bool = false,
    worker_started: bool = false,
    stalled: bool = false,
    stall_reason: []const u8 = "",
    active_phase: []const u8 = "",
    active_model: []const u8 = "",
    active_backend: []const u8 = "",
    active_deadline_ms: u64 = 0,
    last_progress_ms: u64 = 0,
    active_progress_completed: u64 = 0,
    active_progress_total: u64 = 0,
    inference_timeout_count: u64 = 0,
    inference_cancel_count: u64 = 0,
    skip_by_hash_count: u64 = 0,
    skipped_source_count: u64 = 0,
    codec_decode_failures: u64 = 0,
    embed_batches_started: u64 = 0,
    embed_batches_completed: u64 = 0,
    embed_items_started: u64 = 0,
    embed_items_completed: u64 = 0,
    active_embed_batch_items: u64 = 0,
    active_embed_batch_bytes: u64 = 0,
    active_embed_batch_max_bytes: u64 = 0,
    active_embed_batch_started_ms: u64 = 0,
    last_embed_batch_items: u64 = 0,
    last_embed_batch_bytes: u64 = 0,
    last_embed_batch_max_bytes: u64 = 0,
    last_embed_batch_completed_ms: u64 = 0,
    last_embed_batch_ns: u64 = 0,
    total_embed_ns: u64 = 0,
    dense_artifact_bytes_written: u64 = 0,
    sparse_artifact_bytes_written: u64 = 0,
    chunk_artifact_bytes_written: u64 = 0,
    artifact_bytes_written: u64 = 0,
};

pub const RuntimeGroupStatusReport = struct {
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            if (comptime std.mem.eql(u8, name, "source_authority")) {
                // A released metadata decoder rejects the key even when null.
                if (self.source_authority) |authority| {
                    try writer.objectField(name);
                    try writer.write(authority);
                }
            } else {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }

    table_id: u64 = 0,
    table_name: []const u8 = "",
    group_id: u64 = 0,
    store_id: u64 = 0,
    node_id: u64 = 0,
    /// Unix/realtime observation time. This report crosses process boundaries;
    /// monotonic clocks from different hosts are not comparable.
    updated_at_ns: u64 = 0,
    source: []const u8 = "unknown",
    freshness: []const u8 = "unknown",
    topology_generation: u64 = 0,
    lsm_root_generation: u64 = 0,
    status_generation: u64 = 0,
    /// Opaque monotonic watermark captured before the owner sampled this
    /// group. It is ordered only within one reporter incarnation.
    target_observation_revision: u64 = 0,
    /// True only when this immutable owner observation includes the latest
    /// accepted replay target for the group. Heartbeat/activity freshness is
    /// intentionally independent from this convergence proof.
    target_observation_complete: bool = true,
    /// Applied immutable relational schema version sampled from the same
    /// storage-owner observation as index and identity facts. Zero is unknown
    /// for older runtime-status wire profiles, not proof of an empty schema.
    schema_epoch: u32 = 0,
    /// Same-root durable owner observation; null is an unknown legacy fact.
    source_authority: ?@import("antfly_local_sources").storage_source_authority.State = null,
    doc_count: u64 = 0,
    disk_bytes: u64 = 0,
    disk_bytes_known: bool = false,
    created_at_millis: u64 = 0,
    index_count: u32 = 0,
    enrichment: RuntimeEnrichmentStatusReport = .{},
    async_indexing_active: bool = false,
    async_startup_active: bool = false,
    async_dense_catch_up_active: bool = false,
    async_bulk_coalescing_active: bool = false,
    doc_identity: RuntimeDocIdentityStatusReport = .{},
    doc_set_planning: RuntimeDocSetPlanningStatusReport = .{},
    indexes: []RuntimeIndexStatusReport = &.{},
};

/// Runtime observations can be retained or overlaid across store refreshes.
/// Only an observation whose explicit identity belongs to the containing
/// store is termination debt; zero is the unknown wildcard used by reports
/// that inherit their identity from the StoreRecord envelope.
pub fn runtimeStatusBelongsToStore(
    status: RuntimeGroupStatusReport,
    node_id: u64,
    store_id: u64,
) bool {
    if (status.node_id != 0 and status.node_id != node_id) return false;
    if (status.store_id != 0 and status.store_id != store_id) return false;
    return true;
}

/// Shared by shutdown status, mutation preflight, and Raft apply so the
/// operator-visible `safe_to_terminate` contract is exactly the deletion
/// fence enforced by the state machine.
pub fn storeHasTerminationDebt(store: StoreRecord) bool {
    if (store.group_statuses.len != 0) return true;
    for (store.runtime_statuses) |status| {
        if (runtimeStatusBelongsToStore(status, store.node_id, store.store_id)) return true;
    }
    return false;
}

pub const RuntimeDocIdentityStatusReport = struct {
    namespace_table_id: u64 = 0,
    namespace_shard_id: u64 = 0,
    namespace_range_id: u64 = 0,
    next_ordinal: u32 = 1,
    allocated_ordinals: u64 = 0,
    ordinal_capacity_remaining: u64 = 0,
    ordinal_capacity_exhausted: bool = false,
    rebuild_required: bool = false,
    state_rows: u64 = 0,
    live_ordinals: u64 = 0,
    tombstone_ordinals: u64 = 0,
    min_created_generation: u64 = 0,
    max_created_generation: u64 = 0,
    min_deleted_generation: u64 = 0,
    max_deleted_generation: u64 = 0,
    scanned_primary_docs: u64 = 0,
    primary_docs_missing_ordinals: u64 = 0,
    primary_docs_missing_identity_state: u64 = 0,
    primary_docs_with_tombstone_ordinals: u64 = 0,
    complete: bool = false,
};

pub const RuntimeDocSetPlanningStatusReport = struct {
    resolved_set_count: u64 = 0,
    all_set_count: u64 = 0,
    none_set_count: u64 = 0,
    doc_key_list_count: u64 = 0,
    ordinal_list_count: u64 = 0,
    ordinal_bitmap_count: u64 = 0,
    doc_key_list_docs: u64 = 0,
    ordinal_list_docs: u64 = 0,
    ordinal_bitmap_docs: u64 = 0,
    missing_ordinal_coverage_count: u64 = 0,
    bitmap_promotion_count: u64 = 0,
    unsupported_filter_shape_count: u64 = 0,
    stale_identity_generation_rejection_count: u64 = 0,
};

pub const RuntimeEmbeddingActivityStatusReport = struct {
    pub const Phase = enum {
        idle,
        preparing,
        embedding,
        publishing,
        waiting_retry,
    };

    epoch: u64 = 0,
    /// Monotonic sample order within `epoch`. Activity-only heartbeats reuse the
    /// durable store generation and are ordered exclusively by this sequence.
    sample_sequence: u64 = 0,
    phase: Phase = .idle,
    chunks_created: u64 = 0,
    embedding_batches_completed: u64 = 0,
    embeddings_computed: u64 = 0,
    active_batch_size: u64 = 0,
    last_progress_at_ms: u64 = 0,
};

/// Exact scheduler meaning for an incarnation-scoped lifecycle record. This
/// travels with V15 repair state so readers never infer corruption from the
/// implementation lane used to build a new index.
pub const IndexLifecycleWorkClass = enum(u8) {
    none = 0,
    initial_build = 1,
    repair = 2,
};

pub const RuntimeIndexStatusReport = struct {
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            // Released sparse-report JSON readers reject even false or null
            // extension fields. Keep actual pressure visible to current peers.
            const include = if (comptime std.mem.eql(u8, name, "graph_relation_drops"))
                self.graph_relation_drops.any()
            else if (comptime std.mem.eql(u8, name, "capacity_blocked"))
                self.capacity_blocked
            else if (comptime std.mem.eql(u8, name, "floor_shortfall_bytes"))
                self.floor_shortfall_bytes != null
            else
                true;
            if (include) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }

    name: []const u8 = "",
    kind: []const u8 = "",
    /// Stable error name for an index artifact that cannot be trusted or
    /// loaded. This is index-scoped so one failed derived projection does not
    /// make the other indexes in the same group appear unhealthy.
    load_error: ?[]const u8 = null,
    doc_count: u64 = 0,
    term_count: u64 = 0,
    edge_count: u64 = 0,
    graph_counts_pending: bool = false,
    graph_relation_drops: index_repair_status.GraphRelationDrops = .{},
    node_count: u64 = 0,
    root_node: u64 = 0,
    /// Exact physical artifact cardinality for the reported incarnation.
    /// Missing proof is deliberately false so current readers fail closed.
    publication_target_count: u64 = 0,
    publication_target_ready: bool = false,
    /// Exact owner-side proof that the current incarnation has an installed
    /// snapshot which passes the same resident admission gate as search. This
    /// is independent of cardinality: a published empty snapshot is ready.
    /// Missing proof fails closed on mixed-version readers.
    serving_snapshot_ready: bool = false,
    coverage_produced_count: u64 = 0,
    coverage_skipped_count: u64 = 0,
    coverage_terminal_failed_count: u64 = 0,
    coverage_generation: u64 = 0,
    coverage_config_hash: u64 = 0,
    coverage_identity_ready: bool = false,
    coverage_summary_ready: bool = true,
    backfill_active: bool = false,
    backfill_progress_millis: u16 = 0,
    replay_applied_sequence: u64 = 0,
    replay_target_sequence: u64 = 0,
    capacity_blocked: bool = false,
    floor_shortfall_bytes: ?u64 = null,
    replay_catch_up_required: bool = false,
    dense_vector_projection_pending: bool = false,
    dense_native_storage_phase: DenseNativeStoragePhase = .legacy,
    /// True when the owner observed `embedding_activity` at a stable lifecycle
    /// boundary. False means unavailable for this heartbeat, not idle.
    embedding_activity_observed: bool = false,
    embedding_activity: RuntimeEmbeddingActivityStatusReport = .{},
    source_replay: []RuntimeIndexSourceReplayStatusReport = &.{},
    lifecycle_work_class: IndexLifecycleWorkClass = .none,
    repair_status: ?IndexRepairStatus = null,
    /// This proof is meaningful only while repair_status is non-null. It means
    /// the active generation is safe to query, not necessarily complete.
    /// Missing proof is deliberately false so mixed-version reports fail closed.
    repair_active_generation_serviceable: bool = false,
};

test "table manager omits absent index capacity extensions for released readers" {
    const a = std.testing.allocator;
    const ordinary = try std.json.Stringify.valueAlloc(a, RuntimeIndexStatusReport{ .name = "text" }, .{});
    defer a.free(ordinary);
    for ([_][]const u8{ "capacity_blocked", "floor_shortfall_bytes", "graph_relation_drops" }) |field| {
        try std.testing.expect(std.mem.indexOf(u8, ordinary, field) == null);
    }
    for ([_]?u64{ null, 0, 4096 }) |shortfall| {
        const blocked: RuntimeIndexStatusReport = .{ .capacity_blocked = true, .floor_shortfall_bytes = shortfall };
        const bytes = try std.json.Stringify.valueAlloc(a, blocked, .{});
        defer a.free(bytes);
        const parsed = try std.json.parseFromSlice(RuntimeIndexStatusReport, a, bytes, .{});
        defer parsed.deinit();
        try std.testing.expect(parsed.value.capacity_blocked);
        try std.testing.expectEqual(shortfall, parsed.value.floor_shortfall_bytes);
    }
}

test "metadata runtime index status projects capacity observations for released peers" {
    const protocol = @import("runtime_status_protocol.zig");
    const a = std.testing.allocator;
    const idle = try std.json.Stringify.valueAlloc(a, RuntimeIndexStatusReport{}, .{});
    defer a.free(idle);
    try std.testing.expect(std.mem.indexOf(u8, idle, "capacity_blocked") == null);
    try std.testing.expect(std.mem.indexOf(u8, idle, "floor_shortfall_bytes") == null);

    for ([_]u64{ 0, 4096 }) |shortfall| {
        var indexes = [_]RuntimeIndexStatusReport{.{ .capacity_blocked = true, .floor_shortfall_bytes = shortfall }};
        var statuses = [_]RuntimeGroupStatusReport{.{ .group_id = 7, .indexes = &indexes }};
        try std.testing.expect(protocol.requiresFramedIndexStatus(&statuses));
        protocol.projectIndexCapacity(&statuses, true, protocol.framed_index_status_record_version);
        const wire = try std.json.Stringify.valueAlloc(a, indexes[0], .{});
        defer a.free(wire);
        const received = try std.json.parseFromSlice(RuntimeIndexStatusReport, a, wire, .{});
        defer received.deinit();
        try std.testing.expect(received.value.capacity_blocked);
        try std.testing.expectEqual(shortfall, received.value.floor_shortfall_bytes.?);
        for ([_]bool{ false, true }) |supported| {
            indexes[0] = received.value;
            protocol.projectIndexCapacity(&statuses, supported, if (supported) protocol.positional_record_version else protocol.current_record_version);
            try std.testing.expect(!protocol.requiresFramedIndexStatus(&statuses));
            try std.testing.expectEqual(@as(?u64, null), indexes[0].floor_shortfall_bytes);
        }
    }
}

/// V15 is one atomic runtime-status profile. Keep profile selection next to the
/// domain record so transport negotiation and durable encoding cannot evolve
/// separate lists of current-only facts.
pub fn runtimeIndexRequiresCurrentProfile(record: RuntimeIndexStatusReport) bool {
    return record.publication_target_ready or
        record.serving_snapshot_ready or
        record.lifecycle_work_class != .none or
        record.repair_status != null or
        record.source_replay.len != 0;
}

pub fn storeRequiresCurrentRuntimeStatusProfile(record: StoreRecord) bool {
    if (record.native_generation_restore_version != 0 or
        record.artifact_sources_protocol_version != 0 or
        record.reporter_incarnation != 0 or
        record.status_generation != 0)
    {
        return true;
    }
    for (record.runtime_statuses) |runtime_status| {
        if (!runtime_status.target_observation_complete) return true;
        for (runtime_status.indexes) |index_status| {
            if (runtimeIndexRequiresCurrentProfile(index_status)) return true;
        }
    }
    return false;
}

pub fn runtimeEnrichmentHasInferenceDiagnostics(enrichment: RuntimeEnrichmentStatusReport) bool {
    return !enrichment.projection_checkpoint_identity_consistent or
        enrichment.stall_reason.len > 0 or enrichment.active_phase.len > 0 or
        enrichment.active_model.len > 0 or enrichment.active_backend.len > 0 or
        enrichment.active_deadline_ms != 0 or enrichment.last_progress_ms != 0 or
        enrichment.active_progress_completed != 0 or enrichment.active_progress_total != 0 or
        enrichment.inference_timeout_count != 0 or enrichment.inference_cancel_count != 0;
}

pub const RuntimeIndexSourceReplayStatusReport = struct {
    artifact_name: []const u8 = "",
    published_sequence: u64 = 0,
    target_sequence: u64 = 0,
    failed: bool = false,
    producer_complete: bool = false,
};

pub const max_schema_progress_batch = 64;
pub fn validateSchemaProgressBatch(records: []const SchemaProgressRecord) !void {
    if (records.len == 0 or records.len > max_schema_progress_batch) return error.InvalidSchemaProgressRequest;
    for (records, 0..) |record, i| {
        if (record.table_id == 0 or record.node_id == 0 or record.node_id != records[0].node_id) return error.InvalidSchemaProgressRequest;
        for (records[0..i]) |prior| if (prior.table_id == record.table_id) return error.InvalidSchemaProgressRequest;
    }
}

pub const SchemaProgressRecord = struct {
    table_id: u64,
    node_id: u64,
    schema_version: u32 = 0,
};

pub const RestoreProgressRecord = struct {
    table_id: u64,
    node_id: u64,
    group_id: u64,
    backup_id: []const u8,
    /// Immutable artifact namespace selected by the admitted backup manifest.
    /// This distinguishes repeated cluster-backup attempts that share a
    /// logical table backup ID and source location.
    artifact_backup_id: []const u8 = "",
    location: []const u8 = "",
    snapshot_path: []const u8 = "",
    artifact_sha256: []const u8 = "",
    native_manifest_size_bytes: u64 = 0,
    native_manifest_sha256: []const u8 = "",
    primary_restored: bool = false,
    runtime_repair_complete: bool = false,
    phase: []const u8 = "",
    last_error: []const u8 = "",
    updated_at_ms: u64 = 0,

    pub fn identity(self: *const RestoreProgressRecord) RestoreProgressIdentity {
        return .{ .table_id = self.table_id, .node_id = self.node_id, .group_id = self.group_id };
    }

    /// Bind progress to the exact artifact attempt. A logical backup ID
    /// can recur at the same location with a different immutable namespace.
    pub fn matchesRange(self: *const RestoreProgressRecord, range: *const RangeRecord) bool {
        return self.table_id == range.table_id and self.group_id == range.group_id and
            range.restore_backup_id.len != 0 and range.restore_location.len != 0 and
            std.mem.eql(u8, self.backup_id, range.restore_backup_id) and
            std.mem.eql(u8, self.artifact_backup_id, range.restore_artifact_backup_id) and
            std.mem.eql(u8, self.location, range.restore_location) and
            std.mem.eql(u8, self.snapshot_path, range.restore_snapshot_path) and
            std.mem.eql(u8, self.artifact_sha256, range.restore_artifact_sha256) and
            self.native_manifest_size_bytes == range.restore_native_manifest_size_bytes and
            std.mem.eql(u8, self.native_manifest_sha256, range.restore_native_manifest_sha256);
    }
};

/// Stable key for one node's durable restore-repair observation. Keeping the
/// delete contract separate from the full record prevents stale callers from
/// accidentally re-publishing artifact state while cleaning up completed
/// restore intents.
pub const RestoreProgressIdentity = struct {
    table_id: u64,
    node_id: u64,
    group_id: u64,
};

/// Keep one reconciliation page comfortably below both the metadata request
/// and Raft proposal byte ceilings while amortizing network and consensus
/// overhead across a useful amount of work. The byte limit remains the final
/// authority because diagnostic strings and storage paths are variable-sized.
pub const max_restore_progress_sync_records: usize = 128;
pub const max_restore_progress_sync_body_bytes: usize = 1024 * 1024;

pub const RestoreProgressSync = struct {
    upserts: []const RestoreProgressRecord = &.{},
    removals: []const RestoreProgressIdentity = &.{},
};

/// Owns the delta slices. Strings in the upserts borrow the local snapshot.
pub const OwnedRestoreProgressSync = struct {
    upserts: []RestoreProgressRecord,
    removals: []RestoreProgressIdentity,

    pub fn deinit(self: *@This(), alloc: std.mem.Allocator) void {
        alloc.free(self.upserts);
        alloc.free(self.removals);
        self.* = undefined;
    }
};

/// Compute the exact local delta before submitting any proposals, preserving
/// input order for both local updates and projected removals.
pub fn deriveRestoreProgressSync(
    alloc: std.mem.Allocator,
    local_node_id: u64,
    local: []const RestoreProgressRecord,
    projected: []const RestoreProgressRecord,
) !OwnedRestoreProgressSync {
    // Each projected index is consumed exactly once. A null index marks
    // a local record, including replacements of stale projected content.
    var by_identity = std.AutoHashMapUnmanaged(RestoreProgressIdentity, ?usize).empty;
    defer by_identity.deinit(alloc);
    var projected_count: usize = 0;
    for (projected) |*record| {
        if (record.node_id == local_node_id) projected_count += 1;
    }
    try by_identity.ensureTotalCapacity(alloc, @intCast(@max(projected_count, local.len)));
    for (projected, 0..) |*record, i| {
        if (record.node_id != local_node_id) continue;
        const entry = by_identity.getOrPutAssumeCapacity(record.identity());
        if (entry.found_existing) return error.InvalidRestoreProgressProjection;
        entry.value_ptr.* = i;
    }
    var upserts = std.ArrayListUnmanaged(RestoreProgressRecord).empty;
    errdefer upserts.deinit(alloc);
    for (local) |*record| {
        if (record.node_id != local_node_id) return error.InvalidRestoreProgressProjection;
        const entry = try by_identity.getOrPut(alloc, record.identity());
        var changed = true;
        if (entry.found_existing) {
            const i = entry.value_ptr.* orelse return error.InvalidRestoreProgressProjection;
            changed = !restoreProgressEquivalent(projected[i], record.*);
        }
        entry.value_ptr.* = null;
        if (changed) try upserts.append(alloc, record.*);
    }
    var removals = std.ArrayListUnmanaged(RestoreProgressIdentity).empty;
    errdefer removals.deinit(alloc);
    for (projected) |*record| {
        if (record.node_id != local_node_id) continue;
        if (by_identity.get(record.identity()).? != null) try removals.append(alloc, record.identity());
    }
    const owned_upserts = try upserts.toOwnedSlice(alloc);
    errdefer alloc.free(owned_upserts);
    const owned_removals = try removals.toOwnedSlice(alloc);
    return .{ .upserts = owned_upserts, .removals = owned_removals };
}

fn restoreProgressEquivalent(
    left: RestoreProgressRecord,
    right: RestoreProgressRecord,
) bool {
    return std.mem.eql(u8, left.backup_id, right.backup_id) and
        std.mem.eql(u8, left.artifact_backup_id, right.artifact_backup_id) and
        std.mem.eql(u8, left.location, right.location) and
        std.mem.eql(u8, left.snapshot_path, right.snapshot_path) and
        std.mem.eql(u8, left.artifact_sha256, right.artifact_sha256) and
        left.native_manifest_size_bytes == right.native_manifest_size_bytes and
        std.mem.eql(u8, left.native_manifest_sha256, right.native_manifest_sha256) and
        left.primary_restored == right.primary_restored and
        left.runtime_repair_complete == right.runtime_repair_complete and
        std.mem.eql(u8, left.phase, right.phase) and
        std.mem.eql(u8, left.last_error, right.last_error);
}

test "metadata reconciler restore delta preserves attempt changes and rejects duplicate local reports" {
    const Case = struct {
        const old: RestoreProgressRecord = .{ .table_id = 3, .node_id = 2, .group_id = 9, .backup_id = "daily", .artifact_backup_id = "one" };
        fn run(a: std.mem.Allocator) !void {
            var current = old;
            current.artifact_backup_id = "two";
            var retired = old;
            retired.group_id = 8;
            var other = old;
            other.node_id = 1;
            var delta = try deriveRestoreProgressSync(a, 2, &.{current}, &.{ other, old, retired });
            defer delta.deinit(a);
            try std.testing.expectEqual(1, delta.upserts.len);
            try std.testing.expectEqualStrings("two", delta.upserts[0].artifact_backup_id);
            try std.testing.expectEqualSlices(RestoreProgressIdentity, &.{retired.identity()}, delta.removals);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
    try std.testing.expectError(error.InvalidRestoreProgressProjection, deriveRestoreProgressSync(std.testing.allocator, 2, &.{ Case.old, Case.old }, &.{}));
    try std.testing.expectError(error.InvalidRestoreProgressProjection, deriveRestoreProgressSync(std.testing.allocator, 1, &.{Case.old}, &.{}));
}

pub const ReplicationSourceStatusRecord = struct {
    table_id: u64,
    source_ordinal: u32,
    source_kind: []const u8,
    external_table: []const u8 = "",
    cutover_mode: []const u8 = "",
    slot_name: []const u8 = "",
    publication_name: []const u8 = "",
    phase: []const u8 = "configured",
    checkpoint: []const u8 = "",
    snapshot_offset: u64 = 0,
    prepared_checkpoint: []const u8 = "",
    stream_checkpoint: []const u8 = "",
    /// Durable destination acceptance, projected from the scoped actor or recorded after Iceberg WAL admission.
    accepted_stream_checkpoint: ?[]const u8 = null,
    last_error: []const u8 = "",
    failure_class: []const u8 = "",
    lag_records: u64 = 0,
    lag_millis: u64 = 0,
    consecutive_failures: u64 = 0,
    last_source_commit_at_ms: u64 = 0,
    last_success_at_ms: u64 = 0,
    last_change_applied_at_ms: u64 = 0,
    /// Non-zero only after an exact-cutover ownership intent is replicated.
    /// Retries must present this identity and the matching configuration
    /// fingerprint before reclaiming the provider slot.
    cutover_intent_id: u64 = 0,
    /// Fresh for every provider mutation attempt. Unlike cutover_intent_id,
    /// this token is never reused after an authority handoff; the durable
    /// acknowledgement must match it before provider state may be changed.
    cutover_authority_id: u64 = 0,
    cutover_config_fingerprint: [std.crypto.hash.sha2.Sha256.digest_length]u8 =
        @as([std.crypto.hash.sha2.Sha256.digest_length]u8, @splat(0)),
    /// Authenticated PostgreSQL cluster, database, and database-incarnation
    /// identity. This deliberately excludes connection credentials.
    cutover_provider_identity: [std.crypto.hash.sha2.Sha256.digest_length]u8 =
        @as([std.crypto.hash.sha2.Sha256.digest_length]u8, @splat(0)),
    /// Provider resources from the authority superseded by the current claim.
    /// They remain durable until inactive cleanup succeeds; a newer claim is
    /// not admitted while this retirement is pending.
    retired_cutover_authority_id: u64 = 0,
    retired_slot_name: []const u8 = "",
    retired_publication_name: []const u8 = "",
    updated_at_ms: u64 = 0,
    /// Published before the page can reach the destination transaction path.
    pending_snapshot_page: ?SnapshotPage = null,
    snapshot_cleanup_job: []const u8 = "",
    snapshot_page_attempt: u32 = 0,
    native_bootstrap_catalog_digest: [32]u8 = @splat(0),
    pub const SnapshotPage = struct {
        end_offset: u64,
        checkpoint: []const u8,
        payload_digest: [32]u8,
        final: bool = false,
        managed_dispatch: bool = false,
        recovery_job: []const u8 = "",

        pub fn eql(left: ?SnapshotPage, right: ?SnapshotPage) bool {
            const a = left orelse return right == null;
            const b = right orelse return false;
            return a.end_offset == b.end_offset and a.final == b.final and a.managed_dispatch == b.managed_dispatch and std.mem.eql(u8, a.checkpoint, b.checkpoint) and
                std.mem.eql(u8, &a.payload_digest, &b.payload_digest) and
                std.mem.eql(u8, a.recovery_job, b.recovery_job);
        }
    };
};

pub const CapturedNativeSnapshotPage = struct {
    page: ReplicationSourceStatusRecord.SnapshotPage,
    rows: []const u8,
    sealed: bool = false,

    pub fn deinit(self: CapturedNativeSnapshotPage, a: std.mem.Allocator) void {
        a.free(self.page.checkpoint);
        a.free(self.page.recovery_job);
        a.free(self.rows);
    }
};

pub const ShuffleJoinLeaseRecord = struct {
    job_id: u64,
    owner_group_id: u64,
    expires_at_ms: u64,
};

pub const SplitIntent = struct {
    transition_id: u64,
    attempt_epoch: u64 = 0,
    table_id: u64,
    source_group_id: u64,
    destination_group_id: u64,
    split_key: []const u8,
    projected_source_range_end: ?[]const u8 = null,
    rollback_reason: ?[]const u8 = null,
    automatic: bool = false,
    projected: bool = false,
    projected_contract: ?transition_state.TransitionTableContract = null,
};

pub const MergeIntent = struct {
    projected_online: ?@import("online_merge.zig").State = null,
    transition_id: u64,
    table_id: u64,
    donor_group_id: u64,
    receiver_group_id: u64,
    rollback_reason: ?[]const u8 = null,
    automatic: bool = false,
    allow_doc_identity_reassignment: bool = false,
    projected: bool = false,
    projected_contract: ?transition_state.TransitionTableContract = null,
};

pub const TableManager = struct {
    alloc: std.mem.Allocator,
    tables: std.AutoHashMapUnmanaged(u64, TableRecord) = .empty,
    table_names: std.StringHashMapUnmanaged(u64) = .empty,
    privacy_work: @import("antfly_local_sources").privacy_catalog.WorkIndex = .{},
    // Provisioning holds published and unpublished generations with the same
    // name. It is an ID-only topology, never a public name-resolution source.
    index_table_names: bool = true,
    ranges: std.AutoHashMapUnmanaged(u64, RangeRecord) = .empty,
    split_intents: std.AutoHashMapUnmanaged(u64, SplitIntent) = .empty,
    merge_intents: std.AutoHashMapUnmanaged(u64, MergeIntent) = .empty,

    pub fn init(alloc: std.mem.Allocator) TableManager {
        return .{ .alloc = alloc };
    }

    pub fn initProvisioning(alloc: std.mem.Allocator) TableManager {
        return .{ .alloc = alloc, .index_table_names = false };
    }

    pub fn deinit(self: *TableManager) void {
        self.privacy_work.deinit(self.alloc);
        self.table_names.deinit(self.alloc);
        var table_it = self.tables.valueIterator();
        while (table_it.next()) |table| freeTable(self.alloc, table.*);
        self.tables.deinit(self.alloc);

        var range_it = self.ranges.valueIterator();
        while (range_it.next()) |range| freeRange(self.alloc, range.*);
        self.ranges.deinit(self.alloc);

        var split_it = self.split_intents.valueIterator();
        while (split_it.next()) |intent| freeSplitIntent(self.alloc, intent.*);
        self.split_intents.deinit(self.alloc);

        var merge_it = self.merge_intents.valueIterator();
        while (merge_it.next()) |intent| freeMergeIntent(self.alloc, intent.*);
        self.merge_intents.deinit(self.alloc);

        self.* = undefined;
    }

    pub fn findTableByName(self: *const TableManager, name: []const u8) ?*const TableRecord {
        const id = self.table_names.get(name) orelse return null;
        return self.tables.getPtr(id);
    }

    pub fn upsertTable(self: *TableManager, record: TableRecord) !void {
        // A fresh manager can hydrate an activated record. Changing the
        // timeline of a live table requires the fenced migration protocol.
        if (record.statement_timeline) |timeline| try timeline.validate();
        if (try @import("antfly_local_sources").api_index_metadata.aliases.uses(self.alloc, record.indexes_json)) {
            var parsed = try std.json.parseFromSlice(std.json.Value, self.alloc, record.indexes_json, .{});
            defer parsed.deinit();
            try @import("antfly_local_sources").api_index_metadata.aliases.validateReferences(parsed.value);
            if (record.schema_json.len != 0) {
                var schema = try record_reader.parseFromSlice(struct { relational_indexes: []const struct { name: []const u8 } = &.{} }, self.alloc, record.schema_json, .{ .ignore_unknown_fields = true });
                defer schema.deinit();
                if (parsed.value.object.get(@import("antfly_local_sources").api_index_metadata.aliases.key)) |aliases| {
                    for (schema.value.relational_indexes) |index| if (aliases.object.contains(index.name)) return error.IndexAliasNameConflict;
                }
            }
        }
        if (self.tables.get(record.table_id)) |existing| {
            if (existing.requires_statement_timeline != record.requires_statement_timeline or
                !std.meta.eql(existing.statement_timeline, record.statement_timeline))
                return error.StatementTimelineChanged;
            try validateObjectTableMutation(self.alloc, existing, record);
            try @import("antfly_local_sources").api_index_metadata.aliases.validateDependencyMutation(self.alloc, existing.indexes_json, record.indexes_json);
            if (existing.storage_migration != null and !tableDefinitionsEqual(existing, record))
                return error.VectorMigrationActive;
        }
        return self.upsertTableUnchecked(record);
    }

    pub fn publishVectorMigrationTable(self: *TableManager, expected: TableRecord, record: TableRecord) !void {
        const current = self.tables.get(expected.table_id) orelse return error.UnknownTable;
        if (!tableDefinitionsEqual(current, expected)) return error.TableGenerationChanged;
        var contract = record;
        contract.storage = expected.storage;
        contract.storage_migration = expected.storage_migration;
        if (!tableDefinitionsEqual(contract, expected)) return error.VectorMigrationConfigurationChanged;
        if (record.storage_migration) |admission| try admission.request.validate();
        if (expected.storage.dense_embeddings == .vector_store and record.storage.dense_embeddings != .vector_store)
            return error.UnsupportedVectorMigrationDirection;
        if (expected.storage_migration) |active| {
            if (record.storage_migration) |next| if (!active.eql(next)) return error.VectorMigrationIdempotencyConflict;
        } else if (!tableDefinitionsEqual(expected, record)) {
            if (expected.storage.dense_embeddings != .primary_lsm or record.storage.dense_embeddings != .primary_lsm or
                record.storage_migration == null) return error.InvalidVectorMigrationState;
        }
        return self.upsertTableUnchecked(record);
    }

    fn upsertTableUnchecked(self: *TableManager, record: TableRecord) !void {
        if (self.table_names.get(record.name)) |id| if (id != record.table_id) return error.TableAlreadyExists;
        const owned = try @import("antfly_local_sources").metadata_local_catalog.cloneTableForPublication(self.alloc, record);
        errdefer freeTable(self.alloc, owned);
        // Complete every allocation before changing either index or freeing a
        // borrowed name. Replacement/rollback cannot publish half an index.
        try self.tables.ensureUnusedCapacity(self.alloc, 1);
        if (self.index_table_names) try self.table_names.ensureUnusedCapacity(self.alloc, 1);
        try self.privacy_work.update(self.alloc, record.table_id, try @import("antfly_local_sources").privacy_catalog.workDue(self.alloc, record.indexes_json));
        if (self.tables.getPtr(record.table_id)) |existing| {
            _ = self.table_names.remove(existing.name);
            freeTable(self.alloc, existing.*);
            existing.* = owned;
        } else self.tables.putAssumeCapacity(record.table_id, owned);
        if (self.index_table_names) self.table_names.putAssumeCapacity(owned.name, owned.table_id);
    }

    pub fn upsertRange(self: *TableManager, record: RangeRecord) !void {
        try group_ids.requireDataGroupId(record.group_id);
        const table = self.tables.get(record.table_id) orelse return error.UnknownTable;
        var normalized = record;
        if (normalized.range_id == 0) normalized.range_id = normalized.group_id;
        if (table.storage_migration != null) {
            const existing = self.ranges.get(record.group_id) orelse return error.VectorMigrationActive;
            if (!rangeRecordsEqual(existing, normalized)) return error.VectorMigrationActive;
        }

        try self.installProjectedRange(normalized);
    }

    // Loading a complete durable projection reconstructs an already-admitted
    // topology. It must not apply the live topology-change fence to its first
    // range, while ordinary upserts still reject changes during migration.
    fn installProjectedRange(self: *TableManager, record: RangeRecord) !void {
        try group_ids.requireDataGroupId(record.group_id);
        if (!self.tables.contains(record.table_id)) return error.UnknownTable;
        var normalized = record;
        if (normalized.range_id == 0) normalized.range_id = normalized.group_id;

        const owned = try cloneRange(self.alloc, normalized);
        errdefer freeRange(self.alloc, owned);
        if (self.ranges.getPtr(record.group_id)) |existing| {
            freeRange(self.alloc, existing.*);
            existing.* = owned;
            return;
        }
        try self.ranges.put(self.alloc, record.group_id, owned);
    }

    pub fn clearTopology(self: *TableManager) void {
        self.privacy_work.deinit(self.alloc);
        self.table_names.clearRetainingCapacity();
        var table_it = self.tables.valueIterator();
        while (table_it.next()) |table| freeTable(self.alloc, table.*);
        self.tables.clearRetainingCapacity();

        var range_it = self.ranges.valueIterator();
        while (range_it.next()) |range| freeRange(self.alloc, range.*);
        self.ranges.clearRetainingCapacity();
    }

    pub fn replaceTopology(self: *TableManager, tables: []const TableRecord, ranges: []const RangeRecord) !void {
        self.clearTopology();
        for (tables) |record| try self.upsertTable(record);
        for (ranges) |record| try self.installProjectedRange(record);
    }

    pub const ProjectedTopologyLoadResult = struct {
        skipped_orphan_ranges: usize = 0,
    };

    pub fn replaceProjectedTopology(self: *TableManager, tables: []const TableRecord, ranges: []const RangeRecord) !ProjectedTopologyLoadResult {
        self.clearTopology();
        for (tables) |record| try self.upsertTable(record);

        var result: ProjectedTopologyLoadResult = .{};
        for (ranges) |record| {
            if (!self.tables.contains(record.table_id)) {
                result.skipped_orphan_ranges += 1;
                continue;
            }
            try self.installProjectedRange(record);
        }
        return result;
    }

    pub fn removeTable(self: *TableManager, table_id: u64) bool {
        const removed = self.tables.fetchRemove(table_id);
        if (removed) |entry| {
            self.privacy_work.update(self.alloc, table_id, null) catch unreachable;
            _ = self.table_names.remove(entry.value.name);
            freeTable(self.alloc, entry.value);
            return true;
        }
        return false;
    }

    pub fn removeTableTopology(self: *TableManager, table_id: u64) usize {
        var removed_ranges: usize = 0;
        var to_remove = std.ArrayListUnmanaged(u64).empty;
        defer to_remove.deinit(self.alloc);

        var it = self.ranges.iterator();
        while (it.next()) |entry| {
            if (entry.value_ptr.table_id != table_id) continue;
            to_remove.append(self.alloc, entry.key_ptr.*) catch continue;
        }
        for (to_remove.items) |group_id| {
            if (self.removeRange(group_id)) removed_ranges += 1;
        }
        _ = self.removeTable(table_id);
        return removed_ranges;
    }

    pub fn removeRange(self: *TableManager, group_id: u64) bool {
        const removed = self.ranges.fetchRemove(group_id);
        if (removed) |entry| {
            freeRange(self.alloc, entry.value);
            return true;
        }
        return false;
    }

    pub fn listTables(self: *TableManager, alloc: std.mem.Allocator) ![]TableRecord {
        var out = std.ArrayListUnmanaged(TableRecord).empty;
        errdefer {
            for (out.items) |record| freeTable(alloc, record);
            out.deinit(alloc);
        }
        var it = self.tables.valueIterator();
        while (it.next()) |record| {
            const owned = try cloneTable(alloc, record.*);
            errdefer freeTable(alloc, owned);
            try out.append(alloc, owned);
        }
        return try out.toOwnedSlice(alloc);
    }

    pub fn freeTables(_: *TableManager, alloc: std.mem.Allocator, records: []TableRecord) void {
        for (records) |record| freeTable(alloc, record);
        alloc.free(records);
    }

    pub fn listRanges(self: *TableManager, alloc: std.mem.Allocator) ![]RangeRecord {
        var out = std.ArrayListUnmanaged(RangeRecord).empty;
        errdefer {
            for (out.items) |record| freeRange(alloc, record);
            out.deinit(alloc);
        }
        var it = self.ranges.valueIterator();
        while (it.next()) |record| {
            const owned = try cloneRange(alloc, record.*);
            errdefer freeRange(alloc, owned);
            try out.append(alloc, owned);
        }
        return try out.toOwnedSlice(alloc);
    }

    pub fn freeRanges(_: *TableManager, alloc: std.mem.Allocator, records: []RangeRecord) void {
        for (records) |record| freeRange(alloc, record);
        alloc.free(records);
    }

    pub fn requestSplit(self: *TableManager, intent: SplitIntent) !void {
        if (self.tables.get(intent.table_id)) |table| if (table.storage_migration != null) return error.VectorMigrationActive;
        try group_ids.requireDataGroupId(intent.source_group_id);
        try group_ids.requireDataGroupId(intent.destination_group_id);
        const source = self.ranges.getPtr(intent.source_group_id) orelse return error.UnknownSourceRange;
        if (source.table_id != intent.table_id) return error.TableRangeMismatch;
        if (!keyStrictlyInsideRange(intent.split_key, source.start_key, source.end_key)) return error.InvalidSplitKey;
        if (self.ranges.contains(intent.destination_group_id)) return error.DestinationRangeAlreadyExists;

        if (self.split_intents.get(intent.transition_id)) |existing| {
            if (existing.table_id != intent.table_id or
                existing.source_group_id != intent.source_group_id or
                existing.destination_group_id != intent.destination_group_id or
                (intent.attempt_epoch != 0 and intent.attempt_epoch != existing.attempt_epoch) or
                !std.mem.eql(u8, existing.split_key, intent.split_key))
            {
                return error.ConflictingSplitTransition;
            }
            return;
        }

        var allocated = intent;
        if (allocated.attempt_epoch == 0) {
            if (source.split_attempt_epoch == std.math.maxInt(u64)) return error.SplitAttemptEpochExhausted;
            allocated.attempt_epoch = source.split_attempt_epoch + 1;
        } else {
            if (allocated.attempt_epoch <= source.split_attempt_epoch) return error.StaleSplitAttempt;
        }

        const owned = try cloneSplitIntent(self.alloc, allocated);
        errdefer freeSplitIntent(self.alloc, owned);
        try self.split_intents.put(self.alloc, intent.transition_id, owned);
        // Publish the epoch only after every fallible allocation succeeds. This
        // keeps an OOM from consuming a durable fencing epoch without an intent.
        source.split_attempt_epoch = allocated.attempt_epoch;
    }

    pub fn requestMerge(self: *TableManager, intent: MergeIntent) !void {
        try group_ids.requireDataGroupId(intent.donor_group_id);
        try group_ids.requireDataGroupId(intent.receiver_group_id);
        const donor = self.ranges.get(intent.donor_group_id) orelse return error.UnknownDonorRange;
        const receiver = self.ranges.get(intent.receiver_group_id) orelse return error.UnknownReceiverRange;
        if (donor.table_id != intent.table_id or receiver.table_id != intent.table_id) return error.TableRangeMismatch;
        if (!rangesAdjacent(donor, receiver)) return error.RangesNotAdjacent;

        const owned = try cloneMergeIntent(self.alloc, intent);
        errdefer freeMergeIntent(self.alloc, owned);
        if (self.merge_intents.getPtr(intent.transition_id)) |existing| {
            freeMergeIntent(self.alloc, existing.*);
            existing.* = owned;
            return;
        }
        try self.merge_intents.put(self.alloc, intent.transition_id, owned);
    }

    pub fn mergeRequiresDocIdentityReassignment(
        self: *const TableManager,
        donor_group_id: u64,
        receiver_group_id: u64,
    ) !bool {
        const donor = self.ranges.get(donor_group_id) orelse return error.UnknownDonorRange;
        const receiver = self.ranges.get(receiver_group_id) orelse return error.UnknownReceiverRange;
        return rangeDocIdentityShardId(donor) != rangeDocIdentityShardId(receiver) or
            rangeDocIdentityRangeId(donor) != rangeDocIdentityRangeId(receiver);
    }

    /// Rehydrate active split intents from replicated metadata after a
    /// reconciliation-authority handoff. Projected records are authoritative:
    /// they replace a local copy with the same transition ID without allocating
    /// a new fencing epoch. Local intents still awaiting admission are retained.
    pub fn syncProjectedSplitTransitions(self: *TableManager, records: []const transition_state.SplitTransitionRecord) !void {
        var hydrated = std.ArrayListUnmanaged(SplitIntent).empty;
        defer hydrated.deinit(self.alloc);
        errdefer for (hydrated.items) |intent| freeSplitIntent(self.alloc, intent);
        var active_ids = std.AutoHashMapUnmanaged(u64, void).empty;
        defer active_ids.deinit(self.alloc);

        for (records) |record| {
            if (transitionTerminal(record.phase)) continue;
            try record.table_contract.validateForSplit();
            const active = try active_ids.getOrPut(self.alloc, record.transition_id);
            if (active.found_existing) return error.DuplicateProjectedSplitTransition;

            try group_ids.requireDataGroupId(record.source_group_id);
            try group_ids.requireDataGroupId(record.destination_group_id);
            const split_key = record.split_key orelse return error.MissingSplitKey;
            if (record.transition_id == 0 or
                record.attempt_epoch == 0 or
                split_key.len == 0)
            {
                return error.InvalidProjectedSplitTransition;
            }

            const owned = try cloneSplitIntent(self.alloc, .{
                .transition_id = record.transition_id,
                .attempt_epoch = record.attempt_epoch,
                .table_id = record.table_contract.table_id,
                .source_group_id = record.source_group_id,
                .destination_group_id = record.destination_group_id,
                .split_key = split_key,
                .projected_source_range_end = record.source_range_end,
                .rollback_reason = record.rollback_reason,
                .projected = true,
                .projected_contract = record.table_contract,
            });
            errdefer freeSplitIntent(self.alloc, owned);
            try hydrated.append(self.alloc, owned);
        }

        var stale_ids = std.ArrayListUnmanaged(u64).empty;
        defer stale_ids.deinit(self.alloc);
        try stale_ids.ensureTotalCapacity(self.alloc, self.split_intents.count());
        var existing_it = self.split_intents.iterator();
        while (existing_it.next()) |entry| {
            if (entry.value_ptr.projected and !active_ids.contains(entry.key_ptr.*)) {
                stale_ids.appendAssumeCapacity(entry.key_ptr.*);
            }
        }
        try self.split_intents.ensureUnusedCapacity(self.alloc, @intCast(hydrated.items.len));

        for (stale_ids.items) |transition_id| _ = self.removeSplitIntent(transition_id);
        for (hydrated.items) |intent| {
            if (self.split_intents.getPtr(intent.transition_id)) |existing| {
                freeSplitIntent(self.alloc, existing.*);
                existing.* = intent;
            } else {
                self.split_intents.putAssumeCapacity(intent.transition_id, intent);
            }
        }
        hydrated.items.len = 0;
    }

    /// Merge counterpart to syncProjectedSplitTransitions.
    pub fn syncProjectedMergeTransitions(self: *TableManager, records: []const transition_state.MergeTransitionRecord) !void {
        var hydrated = std.ArrayListUnmanaged(MergeIntent).empty;
        defer hydrated.deinit(self.alloc);
        errdefer for (hydrated.items) |intent| freeMergeIntent(self.alloc, intent);
        var active_ids = std.AutoHashMapUnmanaged(u64, void).empty;
        defer active_ids.deinit(self.alloc);

        for (records) |record| {
            if (transitionTerminal(record.phase)) continue;
            try record.table_contract.validateForMerge(
                record.allow_doc_identity_reassignment,
            );
            const active = try active_ids.getOrPut(self.alloc, record.transition_id);
            if (active.found_existing) return error.DuplicateProjectedMergeTransition;

            try group_ids.requireDataGroupId(record.donor_group_id);
            try group_ids.requireDataGroupId(record.receiver_group_id);
            if (record.transition_id == 0)
                return error.InvalidProjectedMergeTransition;

            const owned = try cloneMergeIntent(self.alloc, .{
                .projected_online = record.online,
                .transition_id = record.transition_id,
                .table_id = record.table_contract.table_id,
                .donor_group_id = record.donor_group_id,
                .receiver_group_id = record.receiver_group_id,
                .rollback_reason = record.rollback_reason,
                .allow_doc_identity_reassignment = record.allow_doc_identity_reassignment,
                .projected = true,
                .projected_contract = record.table_contract,
            });
            errdefer freeMergeIntent(self.alloc, owned);
            try hydrated.append(self.alloc, owned);
        }

        var stale_ids = std.ArrayListUnmanaged(u64).empty;
        defer stale_ids.deinit(self.alloc);
        try stale_ids.ensureTotalCapacity(self.alloc, self.merge_intents.count());
        var existing_it = self.merge_intents.iterator();
        while (existing_it.next()) |entry| {
            if (entry.value_ptr.projected and !active_ids.contains(entry.key_ptr.*)) {
                stale_ids.appendAssumeCapacity(entry.key_ptr.*);
            }
        }
        try self.merge_intents.ensureUnusedCapacity(self.alloc, @intCast(hydrated.items.len));

        for (stale_ids.items) |transition_id| _ = self.removeMergeIntent(transition_id);
        for (hydrated.items) |intent| {
            if (self.merge_intents.getPtr(intent.transition_id)) |existing| {
                freeMergeIntent(self.alloc, existing.*);
                existing.* = intent;
            } else {
                self.merge_intents.putAssumeCapacity(intent.transition_id, intent);
            }
        }
        hydrated.items.len = 0;
    }

    /// Ordinary terminal markers can precede range writes. A signed
    /// successor instead publishes the full routing partition in one entry.
    /// Its terminal row is only awaiting cleanup. A later schema edit,
    /// split, merge or DROP can already have superseded both endpoints.
    pub fn applyProjectedTerminalTransitions(
        self: *TableManager,
        split_records: []const transition_state.SplitTransitionRecord,
        merge_records: []const transition_state.MergeTransitionRecord,
    ) !void {
        var checked: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer checked.deinit(self.alloc);
        for (split_records) |record| {
            if (!transitionTerminal(record.phase)) continue;
            if (record.phase == .finalized and !try self.publishedTerminal(&checked, record.table_contract.table_id, record.source_group_id, record.destination_group_id, .split)) {
                try self.materializeFinalizedSplit(record);
            } else {
                try record.table_contract.validateForSplit();
                if (record.phase == .finalized and (record.split_key orelse return error.MissingSplitKey).len == 0) return error.InvalidSplitKey;
            }
            _ = self.removeSplitIntent(record.transition_id);
        }
        for (merge_records) |record| {
            if (!transitionTerminal(record.phase)) continue;
            if (record.phase == .finalized and !try self.publishedTerminal(&checked, record.table_contract.table_id, record.donor_group_id, record.receiver_group_id, .merge)) {
                try self.materializeFinalizedMerge(record);
            } else {
                try record.table_contract.validateForMerge(record.allow_doc_identity_reassignment);
            }
            _ = self.removeMergeIntent(record.transition_id);
        }
    }

    fn publishedTerminal(
        self: *const TableManager,
        checked: *std.AutoHashMapUnmanaged(u64, void),
        table_id: u64,
        source: u64,
        destination: u64,
        kind: enum { split, merge },
    ) !bool {
        const table = self.tables.getPtr(table_id) orelse {
            if (self.ranges.contains(source) or self.ranges.contains(destination))
                return error.TransitionTableContractViolated;
            return true;
        };
        if (table.statement_timeline == null) return false;
        if (kind == .merge and self.ranges.contains(source)) return error.TransitionTopologyConflict;
        for ([_]u64{ source, destination }) |endpoint| {
            if (self.ranges.getPtr(endpoint)) |live| if (live.table_id != table_id) return error.TransitionTopologyConflict;
        }
        if ((try checked.getOrPut(self.alloc, table_id)).found_existing) return true;

        // Validate today's partition once per affected table. Never
        // reconstruct yesterday's ranges from a partial history of markers.
        const Ref = *const RangeRecord;
        var cover: std.ArrayList(Ref) = .empty;
        defer cover.deinit(self.alloc);
        var it = self.ranges.valueIterator();
        while (it.next()) |range| {
            if (range.table_id == table_id) try cover.append(self.alloc, range);
        }
        sortKeyspaceRanges(Ref, cover.items);
        validateCompleteKeyspaceRanges(cover.items) catch return error.TransitionTopologyConflict;
        return true;
    }

    pub fn removeSplitIntent(self: *TableManager, transition_id: u64) bool {
        if (self.split_intents.fetchRemove(transition_id)) |entry| {
            freeSplitIntent(self.alloc, entry.value);
            return true;
        }
        return false;
    }

    pub fn removeMergeIntent(self: *TableManager, transition_id: u64) bool {
        if (self.merge_intents.fetchRemove(transition_id)) |entry| {
            freeMergeIntent(self.alloc, entry.value);
            return true;
        }
        return false;
    }

    pub fn applyFinalizedSplit(self: *TableManager, record: transition_state.SplitTransitionRecord) !void {
        if (!self.split_intents.contains(record.transition_id)) return;
        try self.materializeFinalizedSplit(record);
        _ = self.removeSplitIntent(record.transition_id);
    }

    fn materializeFinalizedSplit(self: *TableManager, record: transition_state.SplitTransitionRecord) !void {
        try record.table_contract.validateForSplit();
        try self.validateTransitionTable(record.table_contract);
        const split_key = record.split_key orelse return error.MissingSplitKey;
        const source = self.ranges.get(record.source_group_id) orelse return error.UnknownSourceRange;
        if (source.table_id != record.table_contract.table_id)
            return error.TransitionTopologyConflict;
        if (source.split_attempt_epoch != record.attempt_epoch)
            return error.StaleSplitAttempt;
        if (!rangeMatchesTransitionIdentity(source, record.table_contract.source_identity))
            return error.DocIdentityNamespaceMismatch;
        if (std.mem.order(u8, split_key, source.start_key) != .gt)
            return error.InvalidSplitKey;
        if (record.source_range_end) |source_range_end| {
            if (std.mem.order(u8, split_key, source_range_end) != .lt)
                return error.InvalidSplitKey;
        }
        // Terminal records can outlive activation. Revalidate an applied
        // split below, but never reconstruct either side on an active cut.
        if (self.tables.get(source.table_id).?.statement_timeline != null and
            (!optionalBytesEqual(source.end_key, split_key) or !self.ranges.contains(record.destination_group_id)))
            return error.TransitionTopologyConflict;
        const source_already_narrowed = source.end_key != null and
            std.mem.eql(u8, source.end_key.?, split_key);
        if (!source_already_narrowed and
            !optionalBytesEqual(source.end_key, record.source_range_end))
        {
            return error.TransitionTopologyConflict;
        }
        const identity_shard_id = rangeDocIdentityShardId(source);
        const identity_range_id = rangeDocIdentityRangeId(source);
        const table_id = source.table_id;
        const completion_fingerprint = source.completed_restore_fingerprint;
        const admission_fingerprint = source.restore_admission_fingerprint;

        if (!source_already_narrowed) {
            try self.upsertRange(.{
                .group_id = source.group_id,
                .range_id = source.range_id,
                .table_id = table_id,
                .start_key = source.start_key,
                .end_key = split_key,
                .doc_identity_shard_id = source.doc_identity_shard_id,
                .doc_identity_range_id = source.doc_identity_range_id,
                .split_attempt_epoch = source.split_attempt_epoch,
                .completed_restore_fingerprint = completion_fingerprint,
                .restore_admission_fingerprint = admission_fingerprint,
            });
        }

        if (self.ranges.get(record.destination_group_id)) |destination| {
            if (destination.range_id != record.destination_group_id or
                destination.table_id != table_id or
                !std.mem.eql(u8, destination.start_key, split_key) or
                !optionalBytesEqual(destination.end_key, record.source_range_end) or
                destination.split_attempt_epoch != 0 or
                !std.mem.eql(u8, &destination.restore_admission_fingerprint, &admission_fingerprint) or
                !rangeMatchesTransitionIdentity(
                    destination,
                    record.table_contract.target_identity,
                ) or
                !std.mem.eql(
                    u8,
                    &destination.completed_restore_fingerprint,
                    &completion_fingerprint,
                ))
            {
                return error.TransitionTopologyConflict;
            }
        } else {
            try self.upsertRange(.{
                .group_id = record.destination_group_id,
                .range_id = record.destination_group_id,
                .table_id = table_id,
                .start_key = split_key,
                .end_key = record.source_range_end,
                .doc_identity_shard_id = identity_shard_id,
                .doc_identity_range_id = identity_range_id,
                .split_attempt_epoch = 0,
                .completed_restore_fingerprint = completion_fingerprint,
                .restore_admission_fingerprint = admission_fingerprint,
            });
        }
    }

    pub fn applyRolledBackSplit(self: *TableManager, transition_id: u64) void {
        _ = self.removeSplitIntent(transition_id);
    }

    pub fn applyFinalizedMerge(self: *TableManager, record: transition_state.MergeTransitionRecord) !void {
        if (!self.merge_intents.contains(record.transition_id)) return;
        try self.materializeFinalizedMerge(record);
        _ = self.removeMergeIntent(record.transition_id);
    }

    fn materializeFinalizedMerge(self: *TableManager, record: transition_state.MergeTransitionRecord) !void {
        try record.table_contract.validateForMerge(
            record.allow_doc_identity_reassignment,
        );
        // A timeline decision has already installed the full successor.
        // A later schema change or another merge can precede row cleanup.
        if (self.tables.get(record.table_contract.table_id)) |table| {
            if (table.statement_timeline != null) {
                if (self.ranges.contains(record.donor_group_id)) return error.TransitionTopologyConflict;
                return;
            }
        }
        try self.validateTransitionTable(record.table_contract);
        const receiver = self.ranges.get(record.receiver_group_id) orelse return error.UnknownReceiverRange;
        if (receiver.table_id != record.table_contract.table_id)
            return error.TransitionTopologyConflict;
        if (!rangeMatchesTransitionIdentity(receiver, record.table_contract.target_identity))
            return error.DocIdentityNamespaceMismatch;

        const donor = self.ranges.get(record.donor_group_id) orelse return;
        if (donor.table_id != record.table_contract.table_id)
            return error.TransitionTopologyConflict;
        if (!rangeMatchesTransitionIdentity(donor, record.table_contract.source_identity))
            return error.DocIdentityNamespaceMismatch;
        const merged_start = if (std.mem.order(u8, donor.start_key, receiver.start_key) == .lt) donor.start_key else receiver.start_key;
        const merged_end = switch (optionalBytesOrder(donor.end_key, receiver.end_key)) {
            .lt => receiver.end_key,
            .eq => receiver.end_key,
            .gt => donor.end_key,
        };
        const completed_restore_fingerprint = if (std.mem.eql(
            u8,
            &donor.completed_restore_fingerprint,
            &receiver.completed_restore_fingerprint,
        ))
            receiver.completed_restore_fingerprint
        else
            empty_restore_completion_fingerprint;
        const restore_admission_fingerprint = if (std.mem.eql(u8, &donor.restore_admission_fingerprint, &receiver.restore_admission_fingerprint))
            receiver.restore_admission_fingerprint
        else
            empty_restore_completion_fingerprint;
        const receiver_already_merged =
            std.mem.eql(u8, receiver.start_key, merged_start) and
            optionalBytesEqual(receiver.end_key, merged_end);
        if (!receiver_already_merged and !rangesAdjacent(donor, receiver))
            return error.TransitionTopologyConflict;

        if (receiver_already_merged) {
            if (!std.mem.eql(u8, &receiver.restore_admission_fingerprint, &restore_admission_fingerprint)) return error.TransitionTopologyConflict;
            if (!std.mem.eql(
                u8,
                &receiver.completed_restore_fingerprint,
                &completed_restore_fingerprint,
            )) {
                return error.TransitionTopologyConflict;
            }
        } else {
            try self.upsertRange(.{
                .group_id = receiver.group_id,
                .range_id = receiver.range_id,
                .table_id = receiver.table_id,
                .start_key = merged_start,
                .end_key = merged_end,
                .doc_identity_shard_id = receiver.doc_identity_shard_id,
                .doc_identity_range_id = receiver.doc_identity_range_id,
                .completed_restore_fingerprint = completed_restore_fingerprint,
                .restore_admission_fingerprint = restore_admission_fingerprint,
            });
        }
        _ = self.removeRange(donor.group_id);
    }

    fn validateTransitionTable(
        self: *const TableManager,
        contract: transition_state.TransitionTableContract,
    ) !void {
        const table = self.tables.get(contract.table_id) orelse
            return error.TransitionTableContractViolated;
        if (!std.mem.eql(u8, table.name, contract.table_name) or
            !std.mem.eql(u8, table.schema_json, contract.schema_json) or
            !std.mem.eql(u8, table.read_schema_json, contract.read_schema_json) or
            !std.mem.eql(u8, table.indexes_json, contract.indexes_json))
        {
            return error.TransitionTableContractViolated;
        }
    }

    pub fn applyRolledBackMerge(self: *TableManager, transition_id: u64) void {
        _ = self.removeMergeIntent(transition_id);
    }

    pub fn listDesiredSplitTransitions(self: *TableManager, alloc: std.mem.Allocator) ![]transition_state.SplitTransitionRecord {
        var out = std.ArrayListUnmanaged(transition_state.SplitTransitionRecord).empty;
        errdefer {
            for (out.items) |record| freeSplitTransitionRecord(alloc, record);
            out.deinit(alloc);
        }

        var it = self.split_intents.valueIterator();
        while (it.next()) |intent| {
            const owned = try self.buildSplitTransition(alloc, intent.*);
            errdefer freeSplitTransitionRecord(alloc, owned);
            try out.append(alloc, owned);
        }
        return try out.toOwnedSlice(alloc);
    }

    pub fn listDesiredMergeTransitions(self: *TableManager, alloc: std.mem.Allocator) ![]transition_state.MergeTransitionRecord {
        var out = std.ArrayListUnmanaged(transition_state.MergeTransitionRecord).empty;
        errdefer {
            for (out.items) |record| freeMergeTransitionRecord(alloc, record);
            out.deinit(alloc);
        }

        var it = self.merge_intents.valueIterator();
        while (it.next()) |intent| {
            const table_contract = if (intent.projected) blk: {
                break :blk intent.projected_contract orelse
                    return error.ProjectedTransitionContractMissing;
            } else blk: {
                const donor = self.ranges.get(intent.donor_group_id) orelse
                    return error.UnknownDonorRange;
                const receiver = self.ranges.get(intent.receiver_group_id) orelse
                    return error.UnknownReceiverRange;
                if (donor.table_id != receiver.table_id)
                    return error.MergeTableMismatch;
                const table = self.tables.get(receiver.table_id) orelse
                    return error.UnknownTable;
                break :blk transitionTableContract(table, donor, receiver);
            };
            const owned = try cloneMergeTransitionRecord(alloc, .{
                .online = intent.projected_online,
                .transition_id = intent.transition_id,
                .donor_group_id = intent.donor_group_id,
                .receiver_group_id = intent.receiver_group_id,
                .phase = .prepare,
                .rollback_reason = intent.rollback_reason,
                .allow_doc_identity_reassignment = intent.allow_doc_identity_reassignment,
                .table_contract = table_contract,
            });
            errdefer freeMergeTransitionRecord(alloc, owned);
            try out.append(alloc, owned);
        }
        return try out.toOwnedSlice(alloc);
    }

    pub fn freeSplitTransitions(_: *TableManager, alloc: std.mem.Allocator, records: []transition_state.SplitTransitionRecord) void {
        for (records) |record| freeSplitTransitionRecord(alloc, record);
        alloc.free(records);
    }

    pub fn freeMergeTransitions(_: *TableManager, alloc: std.mem.Allocator, records: []transition_state.MergeTransitionRecord) void {
        for (records) |record| freeMergeTransitionRecord(alloc, record);
        alloc.free(records);
    }

    fn buildSplitTransition(
        self: *TableManager,
        alloc: std.mem.Allocator,
        intent: SplitIntent,
    ) !transition_state.SplitTransitionRecord {
        if (intent.projected) {
            const table_contract = intent.projected_contract orelse
                return error.ProjectedTransitionContractMissing;
            return try cloneSplitTransitionRecord(alloc, .{
                .transition_id = intent.transition_id,
                .attempt_epoch = intent.attempt_epoch,
                .source_group_id = intent.source_group_id,
                .destination_group_id = intent.destination_group_id,
                .phase = .prepare,
                .split_key = intent.split_key,
                .source_range_end = intent.projected_source_range_end,
                .rollback_reason = intent.rollback_reason,
                .table_contract = table_contract,
            });
        }
        const source = self.ranges.get(intent.source_group_id) orelse return error.UnknownSourceRange;
        const table = self.tables.get(source.table_id) orelse return error.UnknownTable;
        return try cloneSplitTransitionRecord(alloc, .{
            .transition_id = intent.transition_id,
            .attempt_epoch = intent.attempt_epoch,
            .source_group_id = intent.source_group_id,
            .destination_group_id = intent.destination_group_id,
            .phase = .prepare,
            .split_key = intent.split_key,
            .source_range_end = source.end_key,
            .rollback_reason = intent.rollback_reason,
            .table_contract = transitionTableContract(table, source, source),
        });
    }
};

fn transitionTableContract(
    table: TableRecord,
    source: RangeRecord,
    target: RangeRecord,
) transition_state.TransitionTableContract {
    return .{
        .table_id = table.table_id,
        .table_name = table.name,
        .schema_json = table.schema_json,
        .read_schema_json = table.read_schema_json,
        .indexes_json = table.indexes_json,
        .source_identity = .{
            .shard_id = rangeDocIdentityShardId(source),
            .range_id = rangeDocIdentityRangeId(source),
        },
        .target_identity = .{
            .shard_id = rangeDocIdentityShardId(target),
            .range_id = rangeDocIdentityRangeId(target),
        },
    };
}

pub fn parsePlacementClass(role: []const u8) ?PlacementClass {
    const info = @typeInfo(PlacementClass).@"enum";
    inline for (info.field_names, info.field_values) |reflected_name, field_value| {
        if (std.mem.eql(u8, role, reflected_name)) return @fromBackingInt(@intCast(field_value));
    }
    return null;
}

pub fn placementRoleCompatible(table_role: []const u8, store_role: []const u8) bool {
    if (table_role.len == 0) return true;
    const table_class = parsePlacementClass(table_role) orelse return std.mem.eql(u8, table_role, store_role);
    const store_class = parsePlacementClass(store_role) orelse return std.mem.eql(u8, table_role, store_role);
    return table_class == store_class;
}

fn keyStrictlyInsideRange(key: []const u8, start_key: []const u8, end_key: ?[]const u8) bool {
    if (std.mem.order(u8, key, start_key) != .gt) return false;
    if (end_key) |end| {
        if (std.mem.order(u8, key, end) != .lt) return false;
    }
    return true;
}

fn rangesAdjacent(a: RangeRecord, b: RangeRecord) bool {
    if (a.end_key) |a_end| {
        if (std.mem.eql(u8, a_end, b.start_key)) return true;
    }
    if (b.end_key) |b_end| {
        if (std.mem.eql(u8, b_end, a.start_key)) return true;
    }
    return false;
}

fn optionalBytesOrder(a: ?[]const u8, b: ?[]const u8) std.math.Order {
    const a_bytes = a orelse return if (b == null) .eq else .gt;
    const b_bytes = b orelse return .lt;
    return std.mem.order(u8, a_bytes, b_bytes);
}

fn optionalBytesEqual(a: ?[]const u8, b: ?[]const u8) bool {
    if (a == null or b == null) return a == null and b == null;
    return std.mem.eql(u8, a.?, b.?);
}

fn transitionTerminal(phase: transition_state.TransitionPhase) bool {
    return phase == .finalized or phase == .rolled_back;
}

fn cloneOwnedOptional(alloc: std.mem.Allocator, value: ?[]const u8) !?[]const u8 {
    return if (value) |bytes| try alloc.dupe(u8, bytes) else null;
}

fn freeOwnedOptional(alloc: std.mem.Allocator, value: ?[]const u8) void {
    if (value) |bytes| alloc.free(bytes);
}

/// Planning needs SQL persistence to distinguish native relations. The
/// schema, index payloads and storage policy stay at the catalog.
pub fn clonePlanningTable(a: std.mem.Allocator, table: TableRecord) !TableRecord {
    return cloneTable(a, .{ .table_id = table.table_id, .name = table.name, .sql_persistence = table.sql_persistence });
}

pub const cloneTable = @import("antfly_local_sources").metadata_local_catalog.cloneTable;

pub fn indexSetDeclaresDag(alloc: std.mem.Allocator, indexes_json: []const u8) !bool {
    // Normalized catalog JSON stores these literals unescaped. Also inspect
    // escaped input so older catalog records can carry equivalent spellings.
    if (std.mem.indexOf(u8, indexes_json, "\"dag\"") == null and
        std.mem.indexOfScalar(u8, indexes_json, '\\') == null) return false;
    const parsed = std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{ .parse_numbers = false }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    defer parsed.deinit();
    if (parsed.value != .object) return false;
    for (parsed.value.object.values()) |index| {
        if (@import("antfly_local_sources").api_index_metadata.declaresDag(index)) return true;
    }
    return false;
}

pub fn tableRoutingHasDag(alloc: std.mem.Allocator, record: TableRecord) !bool {
    return record.routing_has_dag or try indexSetDeclaresDag(alloc, if (record.query_indexes_json.len != 0) record.query_indexes_json else record.indexes_json);
}

pub fn cloneRoutingTable(alloc: std.mem.Allocator, record: TableRecord) !TableRecord {
    const name = try alloc.dupe(u8, record.name);
    errdefer alloc.free(name);
    const description = try alloc.dupe(u8, "");
    errdefer alloc.free(description);
    const schema_json = try alloc.dupe(u8, "");
    errdefer alloc.free(schema_json);
    const read_schema_json = try alloc.dupe(u8, "");
    errdefer alloc.free(read_schema_json);
    const indexes_json = try alloc.dupe(u8, "");
    errdefer alloc.free(indexes_json);
    const replication_sources_json = try alloc.dupe(u8, "");
    errdefer alloc.free(replication_sources_json);
    const placement_role = try alloc.dupe(u8, "");
    errdefer alloc.free(placement_role);
    const restore_backup_id = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_backup_id);
    const restore_location = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_location);
    return .{
        .requires_statement_timeline = record.requires_statement_timeline,
        .statement_timeline = record.statement_timeline,
        .sql_persistence = record.sql_persistence,
        .storage = record.storage,
        .object_storage_generation = record.object_storage_generation,
        .object_storage_identity = record.object_storage_identity,
        .routing_has_dag = try tableRoutingHasDag(alloc, record),
        .routing_storage_binding = @import("antfly_local_sources").common_topology_records.tableStorageBinding(record),
        .table_id = record.table_id,
        .name = name,
        .description = description,
        .schema_json = schema_json,
        .read_schema_json = read_schema_json,
        .indexes_json = indexes_json,
        .replication_sources_json = replication_sources_json,
        .placement_role = placement_role,
        .restore_backup_id = restore_backup_id,
        .restore_location = restore_location,
        .desired_replica_count = 0,
        .min_ranges = 0,
    };
}

/// Re-cloning a compact wire snapshot must not manufacture a complete binding
/// from fields omitted by an older producer. Preserve an absent proof as absent.
pub fn cloneCompactRoutingTable(alloc: std.mem.Allocator, record: TableRecord) !TableRecord {
    var result = try cloneRoutingTable(alloc, record);
    result.routing_storage_binding = record.routing_storage_binding;
    return result;
}

pub const freeTable = @import("antfly_local_sources").metadata_local_catalog.freeTable;

pub fn cloneRange(alloc: std.mem.Allocator, record: RangeRecord) !RangeRecord {
    const start_key = try alloc.dupe(u8, record.start_key);
    errdefer alloc.free(start_key);
    const end_key = try cloneOwnedOptional(alloc, record.end_key);
    errdefer freeOwnedOptional(alloc, end_key);
    const restore_backup_id = try alloc.dupe(u8, record.restore_backup_id);
    errdefer alloc.free(restore_backup_id);
    const restore_artifact_backup_id = try alloc.dupe(u8, record.restore_artifact_backup_id);
    errdefer alloc.free(restore_artifact_backup_id);
    const restore_location = try alloc.dupe(u8, record.restore_location);
    errdefer alloc.free(restore_location);
    const restore_snapshot_path = try alloc.dupe(u8, record.restore_snapshot_path);
    errdefer alloc.free(restore_snapshot_path);
    const restore_connection = try alloc.dupe(u8, record.restore_connection);
    errdefer alloc.free(restore_connection);
    const restore_artifact_sha256 = try alloc.dupe(u8, record.restore_artifact_sha256);
    errdefer alloc.free(restore_artifact_sha256);
    const restore_native_manifest_sha256 = try alloc.dupe(u8, record.restore_native_manifest_sha256);
    errdefer alloc.free(restore_native_manifest_sha256);
    return .{
        .group_id = record.group_id,
        .range_id = if (record.range_id == 0) record.group_id else record.range_id,
        .table_id = record.table_id,
        .start_key = start_key,
        .end_key = end_key,
        .doc_identity_shard_id = record.doc_identity_shard_id,
        .doc_identity_range_id = record.doc_identity_range_id,
        .split_attempt_epoch = record.split_attempt_epoch,
        .restore_backup_id = restore_backup_id,
        .restore_artifact_backup_id = restore_artifact_backup_id,
        .restore_location = restore_location,
        .restore_snapshot_path = restore_snapshot_path,
        .restore_connection = restore_connection,
        .restore_artifact_size_bytes = record.restore_artifact_size_bytes,
        .restore_artifact_sha256 = restore_artifact_sha256,
        .restore_native_manifest_size_bytes = record.restore_native_manifest_size_bytes,
        .restore_native_manifest_sha256 = restore_native_manifest_sha256,
        .completed_restore_fingerprint = record.completed_restore_fingerprint,
        .restore_admission_fingerprint = record.restore_admission_fingerprint,
    };
}

pub fn cloneRoutingRange(alloc: std.mem.Allocator, record: RangeRecord) !RangeRecord {
    const start_key = try alloc.dupe(u8, record.start_key);
    errdefer alloc.free(start_key);
    const end_key = try cloneOwnedOptional(alloc, record.end_key);
    errdefer freeOwnedOptional(alloc, end_key);
    const restore_backup_id = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_backup_id);
    const restore_artifact_backup_id = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_artifact_backup_id);
    const restore_location = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_location);
    const restore_snapshot_path = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_snapshot_path);
    const restore_connection = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_connection);
    const restore_artifact_sha256 = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_artifact_sha256);
    const restore_native_manifest_sha256 = try alloc.dupe(u8, "");
    errdefer alloc.free(restore_native_manifest_sha256);
    return .{
        .group_id = record.group_id,
        .range_id = if (record.range_id == 0) record.group_id else record.range_id,
        .table_id = record.table_id,
        .start_key = start_key,
        .end_key = end_key,
        .doc_identity_shard_id = record.doc_identity_shard_id,
        .doc_identity_range_id = record.doc_identity_range_id,
        .restore_backup_id = restore_backup_id,
        .restore_artifact_backup_id = restore_artifact_backup_id,
        .restore_location = restore_location,
        .restore_snapshot_path = restore_snapshot_path,
        .restore_connection = restore_connection,
        .restore_artifact_sha256 = restore_artifact_sha256,
        .restore_native_manifest_sha256 = restore_native_manifest_sha256,
    };
}

/// Routing and Raft cutover must hash exactly the same ordered physical
/// ranges, including document namespaces retained through a split.
pub const TopologyEpoch = struct {
    hasher: std.hash.Wyhash,
    pub fn init(table: TableRecord, count: usize) !@This() {
        var hasher = std.hash.Wyhash.init(0);
        if (table.requires_statement_timeline) hasher.update("antfly/requires-statement/v1");
        if (table.statement_timeline) |timeline| {
            try timeline.validate();
            hasher.update("antfly/statement-timeline/v1");
            var epoch: [8]u8 = undefined;
            std.mem.writeInt(u64, &epoch, timeline.activation_epoch, .big);
            hasher.update(&epoch);
            hasher.update(&timeline.lineage);
        }
        hasher.update(table.name);
        hasher.update(std.mem.asBytes(&table.table_id));
        hasher.update(std.mem.asBytes(&@as(u64, @intCast(count))));
        return .{ .hasher = hasher };
    }

    pub fn add(self: *@This(), range: *const RangeRecord) void {
        self.addParts(range.group_id, range.range_id, rangeDocIdentityShardId(range.*), rangeDocIdentityRangeId(range.*), range.start_key, range.end_key);
    }

    pub fn addParts(self: *@This(), group_id: u64, range_id: u64, identity_shard_id: u64, identity_range_id: u64, start_key: []const u8, end_key: ?[]const u8) void {
        self.hasher.update(std.mem.asBytes(&group_id));
        self.hasher.update(std.mem.asBytes(&range_id));
        self.hasher.update(std.mem.asBytes(&identity_shard_id));
        self.hasher.update(std.mem.asBytes(&identity_range_id));
        self.hasher.update(start_key);
        if (end_key) |upper| {
            self.hasher.update(&[_]u8{1});
            self.hasher.update(upper);
        } else {
            self.hasher.update(&[_]u8{0});
        }
    }

    pub fn finish(self: *@This()) u64 {
        return self.hasher.final();
    }
};

pub fn rangeDocIdentityShardId(record: RangeRecord) u64 {
    return if (record.doc_identity_shard_id == 0) record.group_id else record.doc_identity_shard_id;
}

pub fn rangeDocIdentityRangeId(record: RangeRecord) u64 {
    if (record.doc_identity_range_id != 0) return record.doc_identity_range_id;
    return if (record.range_id == 0) record.group_id else record.range_id;
}

fn rangeMatchesTransitionIdentity(
    record: RangeRecord,
    identity: transition_state.TransitionIdentity,
) bool {
    return rangeDocIdentityShardId(record) == identity.shard_id and
        rangeDocIdentityRangeId(record) == identity.range_id;
}

pub fn freeRange(alloc: std.mem.Allocator, record: RangeRecord) void {
    @import("restore_provisioning_contract.zig").freeRange(alloc, record);
}

test "compact routing retains only the DAG declaration hint" {
    const a = std.testing.allocator;
    const table = try cloneRoutingTable(a, .{
        .table_id = 7,
        .name = "docs",
        .indexes_json = "{\"taxonomy\":{\"type\":\"graph\",\"edge_types\":[{\"name\":\"broader\",\"topology\":\"dag\"}]}}",
    });
    defer freeTable(a, table);
    try std.testing.expect(table.routing_has_dag);
    try std.testing.expectEqualStrings("", table.indexes_json);
    const compact = try cloneCompactRoutingTable(a, table);
    defer freeTable(a, compact);
    try std.testing.expect(compact.routing_has_dag);

    try std.testing.expect(!try indexSetDeclaresDag(a, "{\"g\":{\"type\":\"graph\",\"edge_types\":[{\"name\":\"dag\",\"topology\":\"tree\"}]}}"));
}

test "table manager preserves the statement timeline through projection and schema edits" {
    const a = std.testing.allocator;
    const legacy = TableRecord{ .table_id = 7, .name = "docs" };
    const original = TableDefinitionFingerprint{ 0x91, 0x28, 0x37, 0xff, 0x84, 0x83, 0x2b, 0x0c, 0xe6, 0x0f, 0x9a, 0x26, 0x49, 0x91, 0xcd, 0xd9, 0xc3, 0xa0, 0x31, 0xb6, 0x1e, 0x31, 0x3d, 0x9e, 0x1c, 0x45, 0xc4, 0xee, 0xd0, 0x4a, 0x61, 0x37 };
    try std.testing.expectEqual(original, tableDefinitionFingerprint(legacy));
    var active = legacy;
    active.requires_statement_timeline = true;
    try std.testing.expect(!std.meta.eql(original, tableDefinitionFingerprint(active)));
    try std.testing.expect(!tableDefinitionsEqual(active, legacy));
    active.statement_timeline = .{ .lineage = @splat(0x17), .activation_epoch = 5 };
    var manager = TableManager.init(a);
    defer manager.deinit();
    try manager.upsertTable(active);
    var edit = (manager.findTableByName("docs") orelse return error.UnknownTable).*;
    try std.testing.expectEqual(active.statement_timeline, edit.statement_timeline);
    edit.schema_json = "{}";
    try manager.upsertTable(edit);
    const stored = manager.findTableByName("docs") orelse return error.UnknownTable;
    const copy = try cloneTable(a, stored.*);
    defer freeTable(a, copy);
    const route = try cloneRoutingTable(a, copy);
    defer freeTable(a, route);
    try std.testing.expectEqual(active.statement_timeline, route.statement_timeline);
    try std.testing.expect(route.requires_statement_timeline);
    var downgrade = copy;
    downgrade.requires_statement_timeline = false;
    try std.testing.expectError(error.StatementTimelineChanged, manager.upsertTable(downgrade));
    const compact = try cloneCompactRoutingTable(a, route);
    defer freeTable(a, compact);
    try std.testing.expectEqual(active.statement_timeline, compact.statement_timeline);

    var next = active;
    next.statement_timeline.?.activation_epoch += 1;
    var wrong = active;
    wrong.statement_timeline.?.lineage[0] ^= 1;
    for ([_]TableRecord{ legacy, next, wrong }) |changed| {
        try std.testing.expect(!tableDefinitionsEqual(active, changed));
        try std.testing.expect(!std.meta.eql(tableDefinitionFingerprint(active), tableDefinitionFingerprint(changed)));
        try std.testing.expectError(error.StatementTimelineChanged, manager.upsertTable(changed));
    }
    try std.testing.expectEqual(active.statement_timeline, manager.findTableByName("docs").?.statement_timeline);
    var old = TableManager.init(a);
    defer old.deinit();
    try old.upsertTable(legacy);
    try std.testing.expectError(error.StatementTimelineChanged, old.upsertTable(active));
}

test "routing clones exclude operational and schema payloads" {
    const table = try cloneRoutingTable(std.testing.allocator, .{
        .table_id = 7,
        .name = "docs",
        .storage = .{ .engine = .object },
        .object_storage_generation = 5,
        .object_storage_identity = @splat(6),
        .schema_json = "large schema",
        .indexes_json = "large indexes",
        .restore_location = "s3://private/restore",
    });
    defer freeTable(std.testing.allocator, table);
    try std.testing.expectEqualStrings("docs", table.name);
    try std.testing.expectEqual(.object, table.storage.engine);
    try std.testing.expectEqual(@as(u64, 5), table.object_storage_generation);
    try std.testing.expectEqual(@as([32]u8, @splat(6)), table.object_storage_identity);
    try std.testing.expect(table.routing_storage_binding != null);
    const compact = try cloneCompactRoutingTable(std.testing.allocator, table);
    defer freeTable(std.testing.allocator, compact);
    try std.testing.expectEqual(table.routing_storage_binding, compact.routing_storage_binding);
    var legacy = table;
    legacy.routing_storage_binding = null;
    const legacy_compact = try cloneCompactRoutingTable(std.testing.allocator, legacy);
    defer freeTable(std.testing.allocator, legacy_compact);
    try std.testing.expect(legacy_compact.routing_storage_binding == null);
    const encoded = try std.json.Stringify.valueAlloc(std.testing.allocator, table, .{});
    defer std.testing.allocator.free(encoded);
    try std.testing.expect(std.mem.indexOf(u8, encoded, "s3://private/restore") == null);
    const ordinary = try std.json.Stringify.valueAlloc(std.testing.allocator, TableRecord{ .table_id = 7, .name = "docs" }, .{});
    defer std.testing.allocator.free(ordinary);
    try std.testing.expect(std.mem.indexOf(u8, ordinary, "routing_storage_binding") == null);
    try std.testing.expectEqual(@as(usize, 0), table.schema_json.len);
    try std.testing.expectEqual(@as(usize, 0), table.indexes_json.len);
    try std.testing.expectEqual(@as(usize, 0), table.restore_location.len);

    const range = try cloneRoutingRange(std.testing.allocator, .{
        .group_id = 7001,
        .range_id = 71,
        .table_id = 7,
        .start_key = "a",
        .end_key = "z",
        .doc_identity_shard_id = 17,
        .doc_identity_range_id = 71,
        .restore_snapshot_path = "/secret/snapshot",
    });
    defer freeRange(std.testing.allocator, range);
    try std.testing.expectEqual(@as(u64, 17), range.doc_identity_shard_id);
    try std.testing.expectEqualStrings("a", range.start_key);
    try std.testing.expectEqual(@as(usize, 0), range.restore_snapshot_path.len);
}

pub fn cloneRestoreProgress(alloc: std.mem.Allocator, record: RestoreProgressRecord) !RestoreProgressRecord {
    const backup_id = try alloc.dupe(u8, record.backup_id);
    errdefer alloc.free(backup_id);
    const artifact_backup_id = try alloc.dupe(u8, record.artifact_backup_id);
    errdefer alloc.free(artifact_backup_id);
    const location = try alloc.dupe(u8, record.location);
    errdefer alloc.free(location);
    const snapshot_path = try alloc.dupe(u8, record.snapshot_path);
    errdefer alloc.free(snapshot_path);
    const artifact_sha256 = try alloc.dupe(u8, record.artifact_sha256);
    errdefer alloc.free(artifact_sha256);
    const native_manifest_sha256 = try alloc.dupe(u8, record.native_manifest_sha256);
    errdefer alloc.free(native_manifest_sha256);
    const phase = try alloc.dupe(u8, record.phase);
    errdefer alloc.free(phase);
    const last_error = try alloc.dupe(u8, record.last_error);
    errdefer alloc.free(last_error);
    return .{
        .table_id = record.table_id,
        .node_id = record.node_id,
        .group_id = record.group_id,
        .backup_id = backup_id,
        .artifact_backup_id = artifact_backup_id,
        .location = location,
        .snapshot_path = snapshot_path,
        .artifact_sha256 = artifact_sha256,
        .native_manifest_size_bytes = record.native_manifest_size_bytes,
        .native_manifest_sha256 = native_manifest_sha256,
        .primary_restored = record.primary_restored,
        .runtime_repair_complete = record.runtime_repair_complete,
        .phase = phase,
        .last_error = last_error,
        .updated_at_ms = record.updated_at_ms,
    };
}

pub fn freeRestoreProgress(alloc: std.mem.Allocator, record: RestoreProgressRecord) void {
    alloc.free(record.backup_id);
    alloc.free(record.artifact_backup_id);
    alloc.free(record.location);
    alloc.free(record.snapshot_path);
    alloc.free(record.artifact_sha256);
    alloc.free(record.native_manifest_sha256);
    alloc.free(record.phase);
    alloc.free(record.last_error);
}

pub fn cloneReplicationSourceStatus(alloc: std.mem.Allocator, record: ReplicationSourceStatusRecord) !ReplicationSourceStatusRecord {
    const source_kind = try alloc.dupe(u8, record.source_kind);
    errdefer alloc.free(source_kind);
    const external_table = try alloc.dupe(u8, record.external_table);
    errdefer alloc.free(external_table);
    const cutover_mode = try alloc.dupe(u8, record.cutover_mode);
    errdefer alloc.free(cutover_mode);
    const slot_name = try alloc.dupe(u8, record.slot_name);
    errdefer alloc.free(slot_name);
    const publication_name = try alloc.dupe(u8, record.publication_name);
    errdefer alloc.free(publication_name);
    const phase = try alloc.dupe(u8, record.phase);
    errdefer alloc.free(phase);
    const checkpoint = try alloc.dupe(u8, record.checkpoint);
    errdefer alloc.free(checkpoint);
    const prepared_checkpoint = try alloc.dupe(u8, record.prepared_checkpoint);
    errdefer alloc.free(prepared_checkpoint);
    const stream_checkpoint = try alloc.dupe(u8, record.stream_checkpoint);
    errdefer alloc.free(stream_checkpoint);
    const accepted_stream_checkpoint = if (record.accepted_stream_checkpoint) |checkpoint_value| try alloc.dupe(u8, checkpoint_value) else null;
    errdefer if (accepted_stream_checkpoint) |checkpoint_value| alloc.free(checkpoint_value);
    const last_error = try alloc.dupe(u8, record.last_error);
    errdefer alloc.free(last_error);
    const failure_class = try alloc.dupe(u8, record.failure_class);
    errdefer alloc.free(failure_class);
    const retired_slot_name = try alloc.dupe(u8, record.retired_slot_name);
    errdefer alloc.free(retired_slot_name);
    const retired_publication_name = try alloc.dupe(u8, record.retired_publication_name);
    errdefer alloc.free(retired_publication_name);
    const cleanup = try alloc.dupe(u8, record.snapshot_cleanup_job);
    errdefer alloc.free(cleanup);
    const pending = if (record.pending_snapshot_page) |page| blk: {
        const checkpoint_copy = try alloc.dupe(u8, page.checkpoint);
        errdefer alloc.free(checkpoint_copy);
        break :blk ReplicationSourceStatusRecord.SnapshotPage{
            .end_offset = page.end_offset,
            .payload_digest = page.payload_digest,
            .final = page.final,
            .managed_dispatch = page.managed_dispatch,
            .checkpoint = checkpoint_copy,
            .recovery_job = try alloc.dupe(u8, page.recovery_job),
        };
    } else null;
    return .{
        .table_id = record.table_id,
        .source_ordinal = record.source_ordinal,
        .source_kind = source_kind,
        .external_table = external_table,
        .cutover_mode = cutover_mode,
        .slot_name = slot_name,
        .publication_name = publication_name,
        .phase = phase,
        .checkpoint = checkpoint,
        .snapshot_offset = record.snapshot_offset,
        .prepared_checkpoint = prepared_checkpoint,
        .stream_checkpoint = stream_checkpoint,
        .accepted_stream_checkpoint = accepted_stream_checkpoint,
        .last_error = last_error,
        .failure_class = failure_class,
        .lag_records = record.lag_records,
        .lag_millis = record.lag_millis,
        .consecutive_failures = record.consecutive_failures,
        .last_source_commit_at_ms = record.last_source_commit_at_ms,
        .last_success_at_ms = record.last_success_at_ms,
        .last_change_applied_at_ms = record.last_change_applied_at_ms,
        .cutover_intent_id = record.cutover_intent_id,
        .cutover_authority_id = record.cutover_authority_id,
        .cutover_config_fingerprint = record.cutover_config_fingerprint,
        .cutover_provider_identity = record.cutover_provider_identity,
        .retired_cutover_authority_id = record.retired_cutover_authority_id,
        .retired_slot_name = retired_slot_name,
        .retired_publication_name = retired_publication_name,
        .native_bootstrap_catalog_digest = record.native_bootstrap_catalog_digest,
        .snapshot_page_attempt = record.snapshot_page_attempt,
        .snapshot_cleanup_job = cleanup,
        .pending_snapshot_page = pending,
        .updated_at_ms = record.updated_at_ms,
    };
}

pub fn freeReplicationSourceStatus(alloc: std.mem.Allocator, record: ReplicationSourceStatusRecord) void {
    if (record.pending_snapshot_page) |page| {
        alloc.free(page.checkpoint);
        alloc.free(page.recovery_job);
    }
    alloc.free(record.snapshot_cleanup_job);
    alloc.free(record.source_kind);
    alloc.free(record.external_table);
    alloc.free(record.cutover_mode);
    alloc.free(record.slot_name);
    alloc.free(record.publication_name);
    alloc.free(record.phase);
    alloc.free(record.checkpoint);
    alloc.free(record.prepared_checkpoint);
    alloc.free(record.stream_checkpoint);
    if (record.accepted_stream_checkpoint) |checkpoint| alloc.free(checkpoint);
    alloc.free(record.last_error);
    alloc.free(record.failure_class);
    alloc.free(record.retired_slot_name);
    alloc.free(record.retired_publication_name);
}

pub fn cloneShuffleJoinLease(_: std.mem.Allocator, record: ShuffleJoinLeaseRecord) !ShuffleJoinLeaseRecord {
    return record;
}

pub fn freeShuffleJoinLease(_: std.mem.Allocator, _: ShuffleJoinLeaseRecord) void {}

pub fn cloneNode(alloc: std.mem.Allocator, record: NodeRecord) !NodeRecord {
    const role = try alloc.dupe(u8, record.role);
    errdefer alloc.free(role);
    return .{
        .node_id = record.node_id,
        .role = role,
        .lifecycle = try alloc.dupe(u8, record.lifecycle),
    };
}

pub fn freeNode(alloc: std.mem.Allocator, record: NodeRecord) void {
    alloc.free(record.role);
    alloc.free(record.lifecycle);
}

pub fn cloneStore(alloc: std.mem.Allocator, record: StoreRecord) !StoreRecord {
    const api_url = try alloc.dupe(u8, record.api_url);
    errdefer alloc.free(api_url);
    const raft_url = try alloc.dupe(u8, record.raft_url);
    errdefer alloc.free(raft_url);
    const role = try alloc.dupe(u8, record.role);
    errdefer alloc.free(role);
    const health_class = try alloc.dupe(u8, record.health_class);
    errdefer alloc.free(health_class);
    const failure_domain = try alloc.dupe(u8, record.failure_domain);
    errdefer alloc.free(failure_domain);
    const group_statuses = try cloneGroupStatuses(alloc, record.group_statuses);
    errdefer freeGroupStatuses(alloc, group_statuses);
    const runtime_statuses = try cloneRuntimeGroupStatusReports(alloc, record.runtime_statuses);
    errdefer freeRuntimeGroupStatusReports(alloc, runtime_statuses);
    return .{
        .store_id = record.store_id,
        .node_id = record.node_id,
        .reporter_incarnation = record.reporter_incarnation,
        .replica_root_incarnation = record.replica_root_incarnation,
        .replica_root_public_key = record.replica_root_public_key,
        .status_generation = record.status_generation,
        .artifact_sources_protocol_version = record.artifact_sources_protocol_version,
        .native_generation_restore_version = record.native_generation_restore_version,
        .dense_native_storage_protocol_version = record.dense_native_storage_protocol_version,
        .relational_topology_protocol_version = record.relational_topology_protocol_version,
        .schema_reader = record.schema_reader,
        .api_url = api_url,
        .raft_url = raft_url,
        .role = role,
        .health_class = health_class,
        .failure_domain = failure_domain,
        .live = record.live,
        .drain_requested = record.drain_requested,
        .capacity_bytes = record.capacity_bytes,
        .available_bytes = record.available_bytes,
        .lease_pressure = record.lease_pressure,
        .read_load = record.read_load,
        .write_load = record.write_load,
        .active_backfills = record.active_backfills,
        .backfill_progress_millis = record.backfill_progress_millis,
        .group_statuses = group_statuses,
        .runtime_statuses = runtime_statuses,
    };
}

pub fn freeStore(alloc: std.mem.Allocator, record: StoreRecord) void {
    alloc.free(record.api_url);
    alloc.free(record.raft_url);
    alloc.free(record.role);
    alloc.free(record.health_class);
    alloc.free(record.failure_domain);
    freeGroupStatuses(alloc, record.group_statuses);
    freeRuntimeGroupStatusReports(alloc, record.runtime_statuses);
}

pub fn cloneGroupStatus(alloc: std.mem.Allocator, record: GroupStatusReport) !GroupStatusReport {
    _ = alloc;
    return .{
        .group_id = record.group_id,
        .relocation_generation = record.relocation_generation,
        .raft_applied_index = record.raft_applied_index,
        .raft_term = record.raft_term,
        .raft_membership_index = record.raft_membership_index,
        .doc_count = record.doc_count,
        .disk_bytes = record.disk_bytes,
        .disk_bytes_known = record.disk_bytes_known,
        .empty = record.empty,
        .created_at_millis = record.created_at_millis,
        .updated_at_millis = record.updated_at_millis,
        .observed_reallocation_request_id = record.observed_reallocation_request_id,
        .local_leader = record.local_leader,
        .local_voter = record.local_voter,
        .voter_count = record.voter_count,
        .voter_set_known = record.voter_set_known,
        .voter_set_fingerprint = record.voter_set_fingerprint,
        .joint_consensus = record.joint_consensus,
        .transition_pending = record.transition_pending,
        .replay_required = record.replay_required,
        .replay_caught_up = record.replay_caught_up,
        .cutover_ready = record.cutover_ready,
        .reads_ready_after_cutover = record.reads_ready_after_cutover,
    };
}

pub fn freeGroupStatus(alloc: std.mem.Allocator, record: GroupStatusReport) void {
    _ = alloc;
    _ = record;
}

pub fn cloneGroupStatuses(alloc: std.mem.Allocator, records: []const GroupStatusReport) ![]GroupStatusReport {
    const out = try alloc.alloc(GroupStatusReport, records.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |record| freeGroupStatus(alloc, record);
        if (out.len > 0) alloc.free(out);
    }
    for (records, 0..) |record, i| {
        out[i] = try cloneGroupStatus(alloc, record);
        initialized += 1;
    }
    return out;
}

pub fn freeGroupStatuses(alloc: std.mem.Allocator, records: []const GroupStatusReport) void {
    for (records) |record| freeGroupStatus(alloc, record);
    if (records.len > 0) alloc.free(records);
}

test "raft voter set fingerprint is canonical and includes required local voter" {
    const canonical = voterSetFingerprint(&.{ 101, 102, 104 }, null);
    const reordered = voterSetFingerprint(&.{ 104, 101, 102 }, null);
    const local_added = voterSetFingerprint(&.{ 101, 102 }, 104);
    const duplicate = voterSetFingerprint(&.{ 101, 102, 104, 102 }, null);
    const different = voterSetFingerprint(&.{ 101, 103, 104 }, null);
    try std.testing.expectEqualSlices(u8, &canonical, &reordered);
    try std.testing.expectEqualSlices(u8, &canonical, &local_added);
    try std.testing.expectEqualSlices(u8, &canonical, &duplicate);
    try std.testing.expect(!std.mem.eql(u8, &canonical, &different));
    try std.testing.expectEqual(@as(usize, 3), normalizedVoterCount(&.{ 101, 102 }, 104));
}

pub fn cloneRuntimeEnrichmentStatusReport(alloc: std.mem.Allocator, record: RuntimeEnrichmentStatusReport) !RuntimeEnrichmentStatusReport {
    var result = record;
    result.projection_checkpoint_status = try alloc.dupe(u8, record.projection_checkpoint_status);
    errdefer alloc.free(result.projection_checkpoint_status);
    result.stall_reason = try alloc.dupe(u8, record.stall_reason);
    errdefer alloc.free(result.stall_reason);
    result.active_phase = try alloc.dupe(u8, record.active_phase);
    errdefer alloc.free(result.active_phase);
    result.active_model = try alloc.dupe(u8, record.active_model);
    errdefer alloc.free(result.active_model);
    result.active_backend = try alloc.dupe(u8, record.active_backend);
    return result;
}

pub fn freeRuntimeEnrichmentStatusReport(alloc: std.mem.Allocator, record: RuntimeEnrichmentStatusReport) void {
    alloc.free(record.projection_checkpoint_status);
    if (record.stall_reason.len > 0) alloc.free(record.stall_reason);
    if (record.active_phase.len > 0) alloc.free(record.active_phase);
    if (record.active_model.len > 0) alloc.free(record.active_model);
    if (record.active_backend.len > 0) alloc.free(record.active_backend);
}

pub fn cloneRuntimeGroupStatusReport(alloc: std.mem.Allocator, record: RuntimeGroupStatusReport) !RuntimeGroupStatusReport {
    const table_name = try alloc.dupe(u8, record.table_name);
    errdefer alloc.free(table_name);
    const source = try alloc.dupe(u8, record.source);
    errdefer alloc.free(source);
    const freshness = try alloc.dupe(u8, record.freshness);
    errdefer alloc.free(freshness);
    const enrichment = try cloneRuntimeEnrichmentStatusReport(alloc, record.enrichment);
    errdefer freeRuntimeEnrichmentStatusReport(alloc, enrichment);
    const indexes = try cloneRuntimeIndexStatusReports(alloc, record.indexes);
    errdefer freeRuntimeIndexStatusReports(alloc, indexes);
    const result: RuntimeGroupStatusReport = .{
        .table_id = record.table_id,
        .table_name = table_name,
        .group_id = record.group_id,
        .store_id = record.store_id,
        .node_id = record.node_id,
        .updated_at_ns = record.updated_at_ns,
        .source = source,
        .freshness = freshness,
        .topology_generation = record.topology_generation,
        .lsm_root_generation = record.lsm_root_generation,
        .status_generation = record.status_generation,
        .target_observation_revision = record.target_observation_revision,
        .target_observation_complete = record.target_observation_complete,
        .schema_epoch = record.schema_epoch,
        .source_authority = record.source_authority,
        .doc_count = record.doc_count,
        .disk_bytes = record.disk_bytes,
        .disk_bytes_known = record.disk_bytes_known,
        .created_at_millis = record.created_at_millis,
        .index_count = record.index_count,
        .enrichment = enrichment,
        .async_indexing_active = record.async_indexing_active,
        .async_startup_active = record.async_startup_active,
        .async_dense_catch_up_active = record.async_dense_catch_up_active,
        .async_bulk_coalescing_active = record.async_bulk_coalescing_active,
        .doc_identity = record.doc_identity,
        .doc_set_planning = record.doc_set_planning,
        .indexes = indexes,
    };
    return result;
}

pub fn freeRuntimeGroupStatusReport(alloc: std.mem.Allocator, record: RuntimeGroupStatusReport) void {
    alloc.free(record.table_name);
    alloc.free(record.source);
    alloc.free(record.freshness);
    freeRuntimeEnrichmentStatusReport(alloc, record.enrichment);
    freeRuntimeIndexStatusReports(alloc, record.indexes);
}

pub fn cloneRuntimeGroupStatusReports(alloc: std.mem.Allocator, records: []const RuntimeGroupStatusReport) ![]RuntimeGroupStatusReport {
    const out = try alloc.alloc(RuntimeGroupStatusReport, records.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |record| freeRuntimeGroupStatusReport(alloc, record);
        if (out.len > 0) alloc.free(out);
    }
    for (records, 0..) |record, i| {
        out[i] = try cloneRuntimeGroupStatusReport(alloc, record);
        initialized += 1;
    }
    return out;
}

pub fn freeRuntimeGroupStatusReports(alloc: std.mem.Allocator, records: []const RuntimeGroupStatusReport) void {
    for (records) |record| freeRuntimeGroupStatusReport(alloc, record);
    if (records.len > 0) alloc.free(records);
}

pub fn cloneRuntimeIndexStatusReport(alloc: std.mem.Allocator, record: RuntimeIndexStatusReport) !RuntimeIndexStatusReport {
    const name = try alloc.dupe(u8, record.name);
    errdefer alloc.free(name);
    const kind = try alloc.dupe(u8, record.kind);
    errdefer alloc.free(kind);
    const load_error = if (record.load_error) |value| try alloc.dupe(u8, value) else null;
    errdefer if (load_error) |value| alloc.free(value);
    const source_replay = try alloc.alloc(RuntimeIndexSourceReplayStatusReport, record.source_replay.len);
    var source_count: usize = 0;
    errdefer {
        for (source_replay[0..source_count]) |source| alloc.free(source.artifact_name);
        if (source_replay.len > 0) alloc.free(source_replay);
    }
    for (record.source_replay, 0..) |source, i| {
        source_replay[i] = .{
            .artifact_name = try alloc.dupe(u8, source.artifact_name),
            .published_sequence = source.published_sequence,
            .target_sequence = source.target_sequence,
            .failed = source.failed,
            .producer_complete = source.producer_complete,
        };
        source_count += 1;
    }
    return .{
        .name = name,
        .kind = kind,
        .load_error = load_error,
        .doc_count = record.doc_count,
        .term_count = record.term_count,
        .edge_count = record.edge_count,
        .graph_counts_pending = record.graph_counts_pending,
        .graph_relation_drops = record.graph_relation_drops,
        .node_count = record.node_count,
        .root_node = record.root_node,
        .publication_target_count = record.publication_target_count,
        .publication_target_ready = record.publication_target_ready,
        .serving_snapshot_ready = record.serving_snapshot_ready,
        .coverage_produced_count = record.coverage_produced_count,
        .coverage_skipped_count = record.coverage_skipped_count,
        .coverage_terminal_failed_count = record.coverage_terminal_failed_count,
        .coverage_generation = record.coverage_generation,
        .coverage_config_hash = record.coverage_config_hash,
        .coverage_identity_ready = record.coverage_identity_ready,
        .coverage_summary_ready = record.coverage_summary_ready,
        .backfill_active = record.backfill_active,
        .backfill_progress_millis = record.backfill_progress_millis,
        .replay_applied_sequence = record.replay_applied_sequence,
        .replay_target_sequence = record.replay_target_sequence,
        .capacity_blocked = record.capacity_blocked,
        .floor_shortfall_bytes = record.floor_shortfall_bytes,
        .replay_catch_up_required = record.replay_catch_up_required,
        .dense_vector_projection_pending = record.dense_vector_projection_pending,
        .dense_native_storage_phase = record.dense_native_storage_phase,
        .embedding_activity_observed = record.embedding_activity_observed,
        .embedding_activity = record.embedding_activity,
        .source_replay = source_replay,
        .lifecycle_work_class = record.lifecycle_work_class,
        .repair_status = record.repair_status,
        .repair_active_generation_serviceable = record.repair_active_generation_serviceable,
    };
}

pub fn freeRuntimeIndexStatusReport(alloc: std.mem.Allocator, record: RuntimeIndexStatusReport) void {
    alloc.free(record.name);
    alloc.free(record.kind);
    if (record.load_error) |value| alloc.free(value);
    for (record.source_replay) |source| alloc.free(source.artifact_name);
    if (record.source_replay.len > 0) alloc.free(record.source_replay);
}

pub fn cloneRuntimeIndexStatusReports(alloc: std.mem.Allocator, records: []const RuntimeIndexStatusReport) ![]RuntimeIndexStatusReport {
    const out = try alloc.alloc(RuntimeIndexStatusReport, records.len);
    var initialized: usize = 0;
    errdefer {
        for (out[0..initialized]) |record| freeRuntimeIndexStatusReport(alloc, record);
        if (out.len > 0) alloc.free(out);
    }
    for (records, 0..) |record, i| {
        out[i] = try cloneRuntimeIndexStatusReport(alloc, record);
        initialized += 1;
    }
    return out;
}

pub fn freeRuntimeIndexStatusReports(alloc: std.mem.Allocator, records: []const RuntimeIndexStatusReport) void {
    for (records) |record| freeRuntimeIndexStatusReport(alloc, record);
    if (records.len > 0) alloc.free(records);
}

fn cloneSplitIntent(alloc: std.mem.Allocator, intent: SplitIntent) !SplitIntent {
    const split_key = try alloc.dupe(u8, intent.split_key);
    errdefer alloc.free(split_key);
    const source_range_end = try cloneOwnedOptional(
        alloc,
        intent.projected_source_range_end,
    );
    errdefer freeOwnedOptional(alloc, source_range_end);
    const rollback_reason = try cloneOwnedOptional(alloc, intent.rollback_reason);
    errdefer freeOwnedOptional(alloc, rollback_reason);
    const projected_contract = if (intent.projected_contract) |contract|
        try contract.clone(alloc)
    else
        null;
    return .{
        .transition_id = intent.transition_id,
        .attempt_epoch = intent.attempt_epoch,
        .table_id = intent.table_id,
        .source_group_id = intent.source_group_id,
        .destination_group_id = intent.destination_group_id,
        .split_key = split_key,
        .projected_source_range_end = source_range_end,
        .rollback_reason = rollback_reason,
        .automatic = intent.automatic,
        .projected = intent.projected,
        .projected_contract = projected_contract,
    };
}

fn freeSplitIntent(alloc: std.mem.Allocator, intent: SplitIntent) void {
    alloc.free(intent.split_key);
    freeOwnedOptional(alloc, intent.projected_source_range_end);
    freeOwnedOptional(alloc, intent.rollback_reason);
    if (intent.projected_contract) |contract_value| {
        var contract = contract_value;
        contract.deinitOwned(alloc);
    }
}

fn cloneMergeIntent(alloc: std.mem.Allocator, intent: MergeIntent) !MergeIntent {
    const rollback_reason = try cloneOwnedOptional(alloc, intent.rollback_reason);
    errdefer freeOwnedOptional(alloc, rollback_reason);
    const projected_contract = if (intent.projected_contract) |contract|
        try contract.clone(alloc)
    else
        null;
    return .{
        .projected_online = intent.projected_online,
        .transition_id = intent.transition_id,
        .table_id = intent.table_id,
        .donor_group_id = intent.donor_group_id,
        .receiver_group_id = intent.receiver_group_id,
        .rollback_reason = rollback_reason,
        .automatic = intent.automatic,
        .allow_doc_identity_reassignment = intent.allow_doc_identity_reassignment,
        .projected = intent.projected,
        .projected_contract = projected_contract,
    };
}

fn freeMergeIntent(alloc: std.mem.Allocator, intent: MergeIntent) void {
    freeOwnedOptional(alloc, intent.rollback_reason);
    if (intent.projected_contract) |contract_value| {
        var contract = contract_value;
        contract.deinitOwned(alloc);
    }
}

pub fn cloneSplitTransitionRecord(alloc: std.mem.Allocator, record: transition_state.SplitTransitionRecord) !transition_state.SplitTransitionRecord {
    const split_key = try cloneOwnedOptional(alloc, record.split_key);
    errdefer freeOwnedOptional(alloc, split_key);
    const source_range_end = try cloneOwnedOptional(alloc, record.source_range_end);
    errdefer freeOwnedOptional(alloc, source_range_end);
    const rollback_reason = try cloneOwnedOptional(alloc, record.rollback_reason);
    errdefer freeOwnedOptional(alloc, rollback_reason);
    const table_contract = try record.table_contract.clone(alloc);
    errdefer {
        var owned_contract = table_contract;
        owned_contract.deinitOwned(alloc);
    }
    return .{
        .transition_id = record.transition_id,
        .attempt_epoch = record.attempt_epoch,
        .source_group_id = record.source_group_id,
        .destination_group_id = record.destination_group_id,
        .phase = record.phase,
        .split_key = split_key,
        .source_range_end = source_range_end,
        .rollback_reason = rollback_reason,
        .table_contract = table_contract,
    };
}

pub fn freeSplitTransitionRecord(alloc: std.mem.Allocator, record: transition_state.SplitTransitionRecord) void {
    freeOwnedOptional(alloc, record.split_key);
    freeOwnedOptional(alloc, record.source_range_end);
    freeOwnedOptional(alloc, record.rollback_reason);
    var table_contract = record.table_contract;
    table_contract.deinitOwned(alloc);
}

pub fn cloneMergeTransitionRecord(alloc: std.mem.Allocator, record: transition_state.MergeTransitionRecord) !transition_state.MergeTransitionRecord {
    const rollback_reason = try cloneOwnedOptional(alloc, record.rollback_reason);
    errdefer freeOwnedOptional(alloc, rollback_reason);
    const table_contract = try record.table_contract.clone(alloc);
    errdefer {
        var owned_contract = table_contract;
        owned_contract.deinitOwned(alloc);
    }
    return .{
        .online = record.online,
        .transition_id = record.transition_id,
        .donor_group_id = record.donor_group_id,
        .receiver_group_id = record.receiver_group_id,
        .phase = record.phase,
        .rollback_reason = rollback_reason,
        .allow_doc_identity_reassignment = record.allow_doc_identity_reassignment,
        .table_contract = table_contract,
    };
}

pub fn freeMergeTransitionRecord(alloc: std.mem.Allocator, record: transition_state.MergeTransitionRecord) void {
    freeOwnedOptional(alloc, record.rollback_reason);
    var table_contract = record.table_contract;
    table_contract.deinitOwned(alloc);
}

test "table manager validates split and merge intents" {
    var manager = TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{
        .table_id = 10,
        .name = "docs",
    });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try manager.upsertRange(.{
        .group_id = 102,
        .table_id = 10,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    try manager.requestSplit(.{
        .transition_id = 5001,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
    });

    const splits = try manager.listDesiredSplitTransitions(std.testing.allocator);
    defer manager.freeSplitTransitions(std.testing.allocator, splits);
    try std.testing.expectEqual(@as(usize, 1), splits.len);
    try std.testing.expectEqual(@as(u64, 1), splits[0].attempt_epoch);
    try std.testing.expectEqualStrings("doc:h", splits[0].split_key.?);
    try std.testing.expectEqualStrings("doc:m", splits[0].source_range_end.?);
    try splits[0].table_contract.validateForSplit();
    try std.testing.expectEqual(@as(u64, 10), splits[0].table_contract.table_id);
    try std.testing.expectEqualStrings("docs", splits[0].table_contract.table_name);
    try std.testing.expectEqualStrings("{}", splits[0].table_contract.indexes_json);
    try std.testing.expectEqual(@as(u64, 101), splits[0].table_contract.source_identity.shard_id);
    try std.testing.expectEqual(@as(u64, 101), splits[0].table_contract.source_identity.range_id);
    try std.testing.expect(splits[0].table_contract.source_identity.eql(
        splits[0].table_contract.target_identity,
    ));
    try std.testing.expectError(error.ConflictingSplitTransition, manager.requestSplit(.{
        .transition_id = 5001,
        .attempt_epoch = 2,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
    }));

    manager.applyRolledBackSplit(5001);
    try manager.requestSplit(.{
        .transition_id = 5001,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
    });
    const retried_splits = try manager.listDesiredSplitTransitions(std.testing.allocator);
    defer manager.freeSplitTransitions(std.testing.allocator, retried_splits);
    try std.testing.expectEqual(@as(usize, 1), retried_splits.len);
    try std.testing.expectEqual(@as(u64, 2), retried_splits[0].attempt_epoch);

    try manager.requestMerge(.{
        .transition_id = 6001,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .allow_doc_identity_reassignment = true,
    });

    const merges = try manager.listDesiredMergeTransitions(std.testing.allocator);
    defer manager.freeMergeTransitions(std.testing.allocator, merges);
    try std.testing.expectEqual(@as(usize, 1), merges.len);
    try std.testing.expectEqual(@as(u64, 102), merges[0].donor_group_id);
    try std.testing.expectEqual(@as(u64, 101), merges[0].receiver_group_id);
    try std.testing.expect(merges[0].allow_doc_identity_reassignment);
    try merges[0].table_contract.validateForMerge(
        merges[0].allow_doc_identity_reassignment,
    );
    try std.testing.expectEqual(@as(u64, 10), merges[0].table_contract.table_id);
    try std.testing.expectEqualStrings("docs", merges[0].table_contract.table_name);
    try std.testing.expectEqual(@as(u64, 102), merges[0].table_contract.source_identity.shard_id);
    try std.testing.expectEqual(@as(u64, 102), merges[0].table_contract.source_identity.range_id);
    try std.testing.expectEqual(@as(u64, 101), merges[0].table_contract.target_identity.shard_id);
    try std.testing.expectEqual(@as(u64, 101), merges[0].table_contract.target_identity.range_id);
}

test "table manager rehydrates projected transitions without consuming split epochs" {
    var manager = TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 10, .name = "docs" });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .split_attempt_epoch = 2,
    });
    try manager.upsertRange(.{
        .group_id = 102,
        .table_id = 10,
        .start_key = "doc:m",
        .end_key = "doc:z",
    });

    const split_contract: transition_state.TransitionTableContract = .{
        .table_id = 10,
        .table_name = "docs",
        .indexes_json = "{}",
        .source_identity = .{ .shard_id = 101, .range_id = 101 },
        .target_identity = .{ .shard_id = 101, .range_id = 101 },
    };
    const merge_contract: transition_state.TransitionTableContract = .{
        .table_id = 10,
        .table_name = "docs",
        .indexes_json = "{}",
        .source_identity = .{ .shard_id = 102, .range_id = 102 },
        .target_identity = .{ .shard_id = 101, .range_id = 101 },
    };
    const projected_splits = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 5001,
        .attempt_epoch = 2,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
        .source_range_end = "doc:m",
        .table_contract = split_contract,
    }};
    const projected_merges = [_]transition_state.MergeTransitionRecord{.{
        .transition_id = 6001,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .allow_doc_identity_reassignment = true,
        .table_contract = merge_contract,
    }};
    try manager.syncProjectedSplitTransitions(&projected_splits);
    try manager.syncProjectedMergeTransitions(&projected_merges);

    try manager.upsertTable(.{
        .table_id = 10,
        .name = "docs",
        .schema_json = "{\"version\":2}",
    });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:n",
        .split_attempt_epoch = 2,
    });
    try manager.upsertRange(.{
        .group_id = 102,
        .table_id = 10,
        .start_key = "doc:n",
        .end_key = "doc:z",
    });
    try std.testing.expectEqual(
        @as(usize, 2),
        manager.removeTableTopology(10),
    );

    const splits = try manager.listDesiredSplitTransitions(std.testing.allocator);
    defer manager.freeSplitTransitions(std.testing.allocator, splits);
    try std.testing.expectEqual(@as(usize, 1), splits.len);
    try std.testing.expectEqual(@as(u64, 2), splits[0].attempt_epoch);
    try std.testing.expectEqualStrings("doc:h", splits[0].split_key.?);
    try std.testing.expectEqualStrings("doc:m", splits[0].source_range_end.?);
    try std.testing.expect(splits[0].table_contract.eql(split_contract));

    const merges = try manager.listDesiredMergeTransitions(std.testing.allocator);
    defer manager.freeMergeTransitions(std.testing.allocator, merges);
    try std.testing.expectEqual(@as(usize, 1), merges.len);
    try std.testing.expect(merges[0].allow_doc_identity_reassignment);
    try std.testing.expect(merges[0].table_contract.eql(merge_contract));

    const rolled_back_splits = [_]transition_state.SplitTransitionRecord{.{
        .transition_id = 5001,
        .attempt_epoch = 2,
        .source_group_id = 101,
        .destination_group_id = 103,
        .phase = .rolled_back,
        .split_key = "doc:h",
        .source_range_end = "doc:m",
    }};
    const finalized_merges = [_]transition_state.MergeTransitionRecord{.{
        .transition_id = 6001,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .phase = .finalized,
    }};
    try manager.syncProjectedSplitTransitions(&rolled_back_splits);
    try manager.syncProjectedMergeTransitions(&finalized_merges);
    try std.testing.expectEqual(@as(usize, 0), manager.split_intents.count());
    try std.testing.expectEqual(@as(usize, 0), manager.merge_intents.count());

    try manager.upsertTable(.{
        .table_id = 10,
        .name = "docs",
        .schema_json = "{\"version\":2}",
    });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:n",
        .split_attempt_epoch = 2,
    });
    try manager.upsertRange(.{
        .group_id = 102,
        .table_id = 10,
        .start_key = "doc:n",
        .end_key = "doc:z",
    });
    try manager.requestSplit(.{
        .transition_id = 5002,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 103,
        .split_key = "doc:h",
    });
    try manager.syncProjectedSplitTransitions(&.{});
    try std.testing.expectEqual(@as(usize, 1), manager.split_intents.count());
    const local_splits = try manager.listDesiredSplitTransitions(std.testing.allocator);
    defer manager.freeSplitTransitions(std.testing.allocator, local_splits);
    try std.testing.expectEqual(@as(u64, 3), local_splits[0].attempt_epoch);
}

test "table manager applies finalized split to desired topology" {
    var manager = TableManager.init(std.testing.allocator);
    defer manager.deinit();
    const completion_fingerprint = restoreCompletionFingerprint(
        "nightly",
        "nightly-artifacts",
        "s3://backups",
    );

    try manager.upsertTable(.{
        .table_id = 10,
        .name = "docs",
    });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:z",
        .completed_restore_fingerprint = completion_fingerprint,
    });
    try manager.requestSplit(.{
        .transition_id = 5003,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 102,
        .split_key = "doc:m",
    });

    try manager.applyFinalizedSplit(.{
        .transition_id = 5003,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 102,
        .phase = .finalized,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .table_contract = .{
            .table_id = 10,
            .table_name = "docs",
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 101, .range_id = 101 },
            .target_identity = .{ .shard_id = 101, .range_id = 101 },
        },
    });
    try manager.applyFinalizedSplit(.{
        .transition_id = 5003,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 102,
        .phase = .finalized,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .table_contract = .{
            .table_id = 10,
            .table_name = "docs",
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 101, .range_id = 101 },
            .target_identity = .{ .shard_id = 101, .range_id = 101 },
        },
    });

    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
    for (ranges) |range| {
        try std.testing.expectEqualSlices(
            u8,
            &completion_fingerprint,
            &range.completed_restore_fingerprint,
        );
        if (range.group_id == 101) try std.testing.expectEqual(@as(u64, 101), range.range_id);
        if (range.group_id == 102) {
            try std.testing.expectEqual(@as(u64, 102), range.range_id);
            try std.testing.expectEqual(@as(u64, 101), range.doc_identity_shard_id);
            try std.testing.expectEqual(@as(u64, 101), range.doc_identity_range_id);
        }
    }
    try std.testing.expect(manager.split_intents.count() == 0);
}

test "table manager applies finalized merge preserving receiver range id" {
    var manager = TableManager.init(std.testing.allocator);
    defer manager.deinit();
    const completion_fingerprint = restoreCompletionFingerprint(
        "nightly",
        "nightly-artifacts",
        "s3://backups",
    );

    try manager.upsertTable(.{
        .table_id = 10,
        .name = "docs",
    });
    try manager.upsertRange(.{
        .group_id = 101,
        .range_id = 1001,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .completed_restore_fingerprint = completion_fingerprint,
    });
    try manager.upsertRange(.{
        .group_id = 102,
        .range_id = 1002,
        .table_id = 10,
        .start_key = "doc:m",
        .end_key = "doc:z",
        .completed_restore_fingerprint = completion_fingerprint,
    });
    try manager.requestMerge(.{
        .transition_id = 6003,
        .table_id = 10,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .allow_doc_identity_reassignment = true,
    });

    try manager.applyFinalizedMerge(.{
        .transition_id = 6003,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .phase = .finalized,
        .allow_doc_identity_reassignment = true,
        .table_contract = .{
            .table_id = 10,
            .table_name = "docs",
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 102, .range_id = 1002 },
            .target_identity = .{ .shard_id = 101, .range_id = 1001 },
        },
    });
    try manager.applyFinalizedMerge(.{
        .transition_id = 6003,
        .donor_group_id = 102,
        .receiver_group_id = 101,
        .phase = .finalized,
        .allow_doc_identity_reassignment = true,
        .table_contract = .{
            .table_id = 10,
            .table_name = "docs",
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 102, .range_id = 1002 },
            .target_identity = .{ .shard_id = 101, .range_id = 1001 },
        },
    });

    const ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, ranges);
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
    try std.testing.expectEqual(@as(u64, 101), ranges[0].group_id);
    try std.testing.expectEqual(@as(u64, 1001), ranges[0].range_id);
    try std.testing.expectEqual(@as(u64, 0), ranges[0].doc_identity_shard_id);
    try std.testing.expectEqual(@as(u64, 0), ranges[0].doc_identity_range_id);
    try std.testing.expectEqualStrings("doc:a", ranges[0].start_key);
    try std.testing.expectEqualStrings("doc:z", ranges[0].end_key.?);
    try std.testing.expectEqualSlices(
        u8,
        &completion_fingerprint,
        &ranges[0].completed_restore_fingerprint,
    );
    try std.testing.expect(manager.merge_intents.count() == 0);
}

test "table manager replays terminal split and merge topology idempotently" {
    var split_manager = TableManager.init(std.testing.allocator);
    defer split_manager.deinit();
    try split_manager.upsertTable(.{ .table_id = 10, .name = "docs" });
    // Model a crash after publishing the narrowed source but before publishing
    // the destination range.
    try split_manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
        .split_attempt_epoch = 1,
    });
    const terminal_split: transition_state.SplitTransitionRecord = .{
        .transition_id = 7001,
        .attempt_epoch = 1,
        .source_group_id = 101,
        .destination_group_id = 102,
        .phase = .finalized,
        .split_key = "doc:m",
        .source_range_end = "doc:z",
        .table_contract = .{
            .table_id = 10,
            .table_name = "docs",
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 101, .range_id = 101 },
            .target_identity = .{ .shard_id = 101, .range_id = 101 },
        },
    };
    try split_manager.applyProjectedTerminalTransitions(&.{terminal_split}, &.{});
    try split_manager.applyProjectedTerminalTransitions(&.{terminal_split}, &.{});
    const split_ranges = try split_manager.listRanges(std.testing.allocator);
    defer split_manager.freeRanges(std.testing.allocator, split_ranges);
    try std.testing.expectEqual(@as(usize, 2), split_ranges.len);

    var merge_manager = TableManager.init(std.testing.allocator);
    defer merge_manager.deinit();
    try merge_manager.upsertTable(.{ .table_id = 20, .name = "events" });
    try merge_manager.upsertRange(.{
        .group_id = 201,
        .table_id = 20,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });
    try merge_manager.upsertRange(.{
        .group_id = 202,
        .table_id = 20,
        .start_key = "doc:m",
        .end_key = "doc:z",
        .doc_identity_shard_id = 201,
        .doc_identity_range_id = 201,
    });
    const terminal_merge: transition_state.MergeTransitionRecord = .{
        .transition_id = 7002,
        .donor_group_id = 202,
        .receiver_group_id = 201,
        .phase = .finalized,
        .table_contract = .{
            .table_id = 20,
            .table_name = "events",
            .indexes_json = "{}",
            .source_identity = .{ .shard_id = 201, .range_id = 201 },
            .target_identity = .{ .shard_id = 201, .range_id = 201 },
        },
    };
    var published = TableManager.init(std.testing.allocator);
    defer published.deinit();
    try published.upsertTable(.{
        .table_id = 20,
        .name = "events",
        .requires_statement_timeline = true,
        .statement_timeline = .{ .activation_epoch = 3, .lineage = @splat(4) },
    });
    try published.upsertRange(.{ .group_id = 202, .table_id = 20, .start_key = "" });
    try std.testing.expectError(error.TransitionTopologyConflict, published.applyProjectedTerminalTransitions(&.{}, &.{terminal_merge}));
    try std.testing.expect(published.removeRange(202));
    // Even the old receiver can be retired by a later decision.
    try published.upsertRange(.{ .group_id = 203, .table_id = 20, .start_key = "" });
    try published.applyProjectedTerminalTransitions(&.{}, &.{terminal_merge});
    try std.testing.expectEqual(1, published.ranges.count());
    try std.testing.expect(published.ranges.contains(203));

    try merge_manager.applyProjectedTerminalTransitions(&.{}, &.{terminal_merge});
    try merge_manager.applyProjectedTerminalTransitions(&.{}, &.{terminal_merge});
    const merge_ranges = try merge_manager.listRanges(std.testing.allocator);
    defer merge_manager.freeRanges(std.testing.allocator, merge_ranges);
    try std.testing.expectEqual(@as(usize, 1), merge_ranges.len);
    try std.testing.expectEqualStrings("doc:a", merge_ranges[0].start_key);
    try std.testing.expectEqualStrings("doc:z", merge_ranges[0].end_key.?);
}

test "table manager rejects invalid split key" {
    var manager = TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{
        .table_id = 10,
        .name = "docs",
    });
    try manager.upsertRange(.{
        .group_id = 101,
        .table_id = 10,
        .start_key = "doc:a",
        .end_key = "doc:m",
    });

    try std.testing.expectError(error.InvalidSplitKey, manager.requestSplit(.{
        .transition_id = 5002,
        .table_id = 10,
        .source_group_id = 101,
        .destination_group_id = 102,
        .split_key = "doc:m",
    }));
}

test "table manager can replace topology from projected state" {
    var manager = TableManager.init(std.testing.allocator);
    defer manager.deinit();

    try manager.upsertTable(.{ .table_id = 1, .name = "old" });
    try manager.upsertRange(.{
        .group_id = 11,
        .table_id = 1,
        .start_key = "a",
        .end_key = "m",
    });

    const tables = [_]TableRecord{
        .{ .table_id = 2, .name = "new" },
    };
    const ranges = [_]RangeRecord{
        .{ .group_id = 21, .table_id = 2, .start_key = "doc:a", .end_key = "doc:z" },
    };
    try manager.replaceTopology(&tables, &ranges);

    const listed_tables = try manager.listTables(std.testing.allocator);
    defer manager.freeTables(std.testing.allocator, listed_tables);
    const listed_ranges = try manager.listRanges(std.testing.allocator);
    defer manager.freeRanges(std.testing.allocator, listed_ranges);

    try std.testing.expectEqual(@as(usize, 1), listed_tables.len);
    try std.testing.expectEqual(@as(u64, 2), listed_tables[0].table_id);
    try std.testing.expectEqualStrings("new", listed_tables[0].name);
    try std.testing.expectEqual(@as(usize, 1), listed_ranges.len);
    try std.testing.expectEqual(@as(u64, 21), listed_ranges[0].group_id);
}

test "table manager parses placement classes and checks compatibility" {
    try std.testing.expectEqual(PlacementClass.serving, parsePlacementClass("serving").?);
    try std.testing.expectEqual(PlacementClass.bulk, parsePlacementClass("bulk").?);
    try std.testing.expect(parsePlacementClass("custom") == null);

    try std.testing.expect(placementRoleCompatible("serving", "serving"));
    try std.testing.expect(!placementRoleCompatible("serving", "bulk"));
    try std.testing.expect(placementRoleCompatible("custom", "custom"));
    try std.testing.expect(!placementRoleCompatible("custom", "archive"));
}

test "system catalog table name index follows replacement removal and topology reset" {
    const alloc = std.testing.allocator;
    var manager = TableManager.init(alloc);
    defer manager.deinit();
    try manager.upsertTable(.{ .table_id = 1, .name = "before" });
    try manager.upsertTable(.{ .table_id = 1, .name = "after" });
    try std.testing.expect(manager.findTableByName("before") == null);
    try std.testing.expectEqual(@as(u64, 1), manager.findTableByName("after").?.table_id);
    try std.testing.expectError(error.TableAlreadyExists, manager.upsertTable(.{ .table_id = 2, .name = "after" }));
    try std.testing.expect(manager.tables.get(2) == null);
    try std.testing.expect(manager.removeTable(1));
    try std.testing.expect(manager.findTableByName("after") == null);
    try manager.upsertTable(.{ .table_id = 2, .name = "after" });
    manager.clearTopology();
    try std.testing.expect(manager.findTableByName("after") == null);
}

test "system catalog table name index replacement is atomic on allocation failure" {
    const Case = struct {
        fn run(alloc: std.mem.Allocator) !void {
            var manager = TableManager.init(alloc);
            defer manager.deinit();
            try manager.upsertTable(.{ .table_id = 1, .name = "before" });
            manager.upsertTable(.{ .table_id = 1, .name = "after" }) catch |err| {
                try std.testing.expectEqual(@as(u64, 1), manager.findTableByName("before").?.table_id);
                try std.testing.expect(manager.findTableByName("after") == null);
                return err;
            };
            try std.testing.expect(manager.findTableByName("before") == null);
            try std.testing.expectEqual(@as(u64, 1), manager.findTableByName("after").?.table_id);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "source vector migration catalog fences configurations topology and stale publication" {
    const catalog = @This();
    var manager = catalog.TableManager.init(std.testing.allocator);
    defer manager.deinit();
    const before: catalog.TableRecord = .{ .table_id = 10, .name = "migrate" };
    const range: catalog.RangeRecord = .{ .group_id = 101, .table_id = 10, .start_key = "", .end_key = null };
    try manager.upsertTable(before);
    try manager.upsertRange(range);
    var admitted = before;
    admitted.storage_migration = .{ .request = .{ .job_id = "online", .mode = .online } };
    try manager.publishVectorMigrationTable(before, admitted);
    try std.testing.expect(!std.mem.eql(u8, &catalog.tableDefinitionFingerprint(before), &catalog.tableDefinitionFingerprint(admitted)));
    try manager.upsertTable(admitted);
    try manager.upsertRange(range); // Normalized range ID is still idempotent.
    // Restart/projected-catalog installation restores existing admission,
    // while incremental topology changes remain fenced after reload.
    try manager.replaceTopology(&.{admitted}, &.{range});
    _ = try manager.replaceProjectedTopology(&.{admitted}, &.{range});
    try manager.upsertRange(range);
    var moved = range;
    moved.start_key = "m";
    try std.testing.expectError(error.VectorMigrationActive, manager.upsertRange(moved));
    try std.testing.expectError(error.VectorMigrationActive, manager.upsertTable(before));
    var edited = admitted;
    edited.schema_json = "{\"version\":2}";
    try std.testing.expectError(error.VectorMigrationActive, manager.upsertTable(edited));
    try std.testing.expectError(error.VectorMigrationConfigurationChanged, manager.publishVectorMigrationTable(admitted, edited));
    try std.testing.expectError(error.VectorMigrationActive, manager.requestSplit(.{ .transition_id = 1, .table_id = 10, .source_group_id = 101, .destination_group_id = 102, .split_key = "m" }));
    var published = admitted;
    published.storage.dense_embeddings = .vector_store;
    try manager.publishVectorMigrationTable(admitted, published);
    try std.testing.expectError(error.TableGenerationChanged, manager.publishVectorMigrationTable(admitted, before));
    var complete = published;
    complete.storage_migration = null;
    try manager.publishVectorMigrationTable(published, complete);
    try std.testing.expectError(error.UnsupportedVectorMigrationDirection, manager.publishVectorMigrationTable(complete, before));
}

test "native restore capability distinguishes artifact replay from populations and empty images" {
    const Target = struct {
        table: struct { sql_persistence: ?u8 = null } = .{},
        empty_generation: bool = false,
        rewrite: ?u8 = null,
        source_artifacts: []const u8 = &.{},
    };
    var target: Target = .{};
    try std.testing.expectEqual(@as(u16, 0), nativeRestoreRequiredProtocolVersion(target));
    target.table.sql_persistence = 1;
    try std.testing.expectEqual(native_relation_protocol_version, nativeRestoreRequiredProtocolVersion(target));
    target.source_artifacts = &.{1};
    try std.testing.expectEqual(native_nonempty_restore_protocol_version, nativeRestoreRequiredProtocolVersion(target));
    target.empty_generation = true;
    try std.testing.expectEqual(native_relation_protocol_version, nativeRestoreRequiredProtocolVersion(target));
    target.empty_generation = false;
    target.source_artifacts = &.{};
    target.rewrite = 1;
    try std.testing.expectEqual(native_nonempty_restore_protocol_version, nativeRestoreRequiredProtocolVersion(target));
    try std.testing.expect(relational_topology_protocol_version < native_nonempty_restore_protocol_version);
}

test "privacy policy installation acknowledgement survives progress but never acknowledges a different version" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const privacy = @import("antfly_local_sources").privacy_catalog;
    const before = TableRecord{ .table_id = 1, .name = "private" };
    var resource = try privacy.next(a, null, .{ .mode = .monitor, .fields = &.{"body"} }, null);
    var requested = before;
    requested.indexes_json = try privacy.install(a, "{}", resource);
    resource.coverage.retry_after_millis = 100;
    var visible = requested;
    visible.indexes_json = try privacy.replaceResource(a, requested.indexes_json, resource);
    try std.testing.expect(try privacyPolicyInstallationMatches(a, before, requested, visible));
    try std.testing.expect(!try privacyPolicyInstallationMatches(a, requested, requested, visible));
    resource.resource_version += 1;
    visible.indexes_json = try privacy.replaceResource(a, requested.indexes_json, resource);
    try std.testing.expect(!try privacyPolicyInstallationMatches(a, before, requested, visible));
}

test "index alias object table mutation permits prospective policy while retaining storage and recipe fences" {
    const a = std.testing.allocator;
    const before: TableRecord = .{
        .table_id = 1,
        .name = "docs",
        .schema_json = "{}",
        .storage = .{ .engine = .object },
        .min_ranges = 0,
        .desired_replica_count = 0,
        .indexes_json =
        \\{"text":{"type":"full_text","sources":[{"artifact":"units"}]},"enrichments":[{"name":"units","kind":"asset","field":"url","execution":{"max_output_tokens_per_item":4096}}]}
        ,
    };
    var after = before;
    const tuned = try std.mem.replaceOwned(u8, a, before.indexes_json, "4096", "8192");
    defer a.free(tuned);
    after.indexes_json = tuned;
    try validateObjectTableMutation(a, before, after);
    after.object_storage_generation += 1;
    try std.testing.expectError(error.ImmutableTableStorageSettings, validateObjectTableMutation(a, before, after));
    after.object_storage_generation = before.object_storage_generation;
    const changed = try std.mem.replaceOwned(u8, a, tuned, "url", "other_url");
    defer a.free(changed);
    after.indexes_json = changed;
    try std.testing.expectError(error.ObjectTableDefinitionConflict, validateObjectTableMutation(a, before, after));
}

pub fn storeRegistrationVisible(
    stores: []const StoreRecord,
    record: StoreRecord,
) bool {
    for (stores) |store| {
        if (store.store_id != record.store_id) continue;
        if (store.node_id != record.node_id) continue;
        if (!std.mem.eql(u8, store.role, record.role)) continue;
        if (!std.mem.eql(u8, store.api_url, record.api_url)) continue;
        if (!std.mem.eql(u8, store.raft_url, record.raft_url)) continue;
        // A zero committed incarnation is a legacy rolling-upgrade record.
        // Once the v15 safety profile is active, registration visibility requires the exact
        // process incarnation and stale processes lose report authority.
        if (store.reporter_incarnation != 0 and
            store.reporter_incarnation != record.reporter_incarnation) continue;
        if (store.replica_root_incarnation != record.replica_root_incarnation) continue;
        if (!std.mem.eql(u8, &store.replica_root_public_key, &record.replica_root_public_key)) continue;
        if (store.artifact_sources_protocol_version != record.artifact_sources_protocol_version) continue;
        if (store.native_generation_restore_version != record.native_generation_restore_version) continue;
        if (store.dense_native_storage_protocol_version != record.dense_native_storage_protocol_version) continue;
        if (store.relational_topology_protocol_version != record.relational_topology_protocol_version) continue;
        if (!std.meta.eql(store.schema_reader, record.schema_reader)) continue;
        return true;
    }
    return false;
}
