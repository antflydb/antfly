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

//! Runtime-independent topology record wire types shared by metadata and
//! portable storage artifacts. Keep this module below both layers so decoding
//! a seed never imports the metadata control loop into storage-only binaries.

const std = @import("std");

pub const RelationPersistence = @import("relation_persistence.zig");
pub const RelationPersistenceCodec = @import("relation_persistence_codec.zig");

pub const TableRecord = struct {
    /// Bound by distributed CREATE before replication. Remains true after
    /// installation so the table cannot be silently downgraded by a rewrite.
    requires_statement_timeline: bool = false,
    /// Internal activation decision. Ordinary table mutations preserve it.
    statement_timeline: ?StatementTimeline = null,
    /// Server-bound local row lifetime; never accepted as public table input.
    sql_persistence: ?RelationPersistence.Descriptor = null,
    /// Physical backing rows belong to this logical materialized-view identity.
    /// Public mutations must address the view lifecycle, never this storage name.
    sql_materialized_view_id: ?u64 = null,
    /// Explicit SQL namespace names over otherwise table-local native indexes.
    sql_native_indexes_json: []const u8 = "",
    /// Server-derived requirements of the published definition and retained
    /// layouts. This internal fact is not a client capability or owner ACK.
    schema_reader_requirements: ?@import("schema_readers.zig").ReaderRequirements = null,
    /// Physical primary text generation, independent of logical schema epochs.
    /// Set only by an index-preserving publication, never public schema input.
    full_text_read_index: ?[]const u8 = null,
    /// Opaque identity on compact internal routing projections. Full durable
    /// records omit this field; raw restore locations remain outside routing.
    routing_storage_binding: ?[32]u8 = null,
    /// Compact routing hint derived from declared graph edge types.
    routing_has_dag: bool = false,
    /// Internal metadata lifecycle intent; never accepted as public schema.
    relational_retirement_json: []const u8 = "",
    /// Native, CAS-published generations over authorized external lake sources.
    /// Internal control-plane state; never a user-supplied index configuration.
    lake_index_catalog_json: []const u8 = "",
    storage: @import("table_storage.zig").Settings = .{},
    /// Durable incarnation fence for native object-backed WAL and artifacts.
    object_storage_generation: u64 = 0,
    object_storage_identity: [32]u8 = @splat(0),
    storage_migration: ?@import("vector_migration.zig").Admission = null,
    table_id: u64,
    name: []const u8,
    description: []const u8 = "",
    schema_json: []const u8 = "",
    read_schema_json: []const u8 = "",
    indexes_json: []const u8 = "{}",
    /// Derived, owned query projection; never part of authoritative JSON/CAS.
    query_indexes_json: []const u8 = "",
    replication_sources_json: []const u8 = "[]",
    placement_role: []const u8 = "data",
    restore_backup_id: []const u8 = "",
    restore_location: []const u8 = "",
    desired_replica_count: u16 = 3,
    min_ranges: u32 = 1,

    pub fn validateSchemaReaderRequirements(self: TableRecord) !void {
        if (self.schema_reader_requirements) |requirements|
            if (!requirements.valid()) return error.InvalidSchemaReaderRequirements;
    }

    pub const StatementTimeline = struct {
        lineage: [16]u8,
        activation_epoch: u64,

        // Only activation changes history. Elections, range boundaries
        // and clock samples never enter this identity.
        pub fn derive(incarnation: [32]u8, table_id: u64, epoch: u64) !@This() {
            if (table_id == 0 or epoch == 0 or !@import("../metadata/incarnation.zig").isValid(incarnation))
                return error.InvalidStatementTimeline;
            var hash = std.crypto.hash.Blake3.init(.{});
            hash.update("antfly/statement-lineage/ATL1");
            hash.update(&incarnation);
            var key: [16]u8 = undefined;
            std.mem.writeInt(u64, key[0..8], table_id, .big);
            std.mem.writeInt(u64, key[8..16], epoch, .big);
            hash.update(&key);
            var lineage: [16]u8 = undefined;
            hash.final(&lineage);
            const result = @This(){ .activation_epoch = epoch, .lineage = lineage };
            try result.validate();
            return result;
        }

        pub fn requireAuthority(self: @This(), incarnation: ?[32]u8, table_id: u64) !void {
            const expected = try derive(incarnation orelse return error.InvalidStatementTimeline, table_id, self.activation_epoch);
            if (!std.meta.eql(expected, self)) return error.InvalidStatementTimeline;
        }

        pub fn validate(self: @This()) !void {
            if (self.activation_epoch == 0 or std.mem.allEqual(u8, &self.lineage, 0))
                return error.InvalidStatementTimeline;
        }
    };

    /// Catalog existence precedes activation. Only the completed timeline
    /// permits a marked table to serve or acknowledge CREATE as ready.
    pub fn awaitingStatementTimeline(self: *const TableRecord) bool {
        return self.requires_statement_timeline and self.statement_timeline == null;
    }

    pub fn eligibleForFreshTimeline(self: TableRecord) bool {
        return self.storage.engine == .local and self.storage_migration == null and
            self.sql_persistence == null and self.sql_materialized_view_id == null and
            self.read_schema_json.len == 0 and self.relational_retirement_json.len == 0 and
            self.restore_backup_id.len == 0 and self.restore_location.len == 0;
    }

    /// The native integrity writer reflects members recursively. A default
    /// added since the v0.3.12 restore plan must not change its digest. All
    /// fields that existed then (including the empty derived projection)
    /// remain in that encoding, even when ordinary catalog JSON omits them.
    pub fn nativeJsonSkipField(self: TableRecord, comptime name: []const u8) bool {
        if (comptime std.mem.eql(u8, name, "sql_persistence")) return self.sql_persistence == null;
        if (comptime std.mem.eql(u8, name, "sql_materialized_view_id")) return self.sql_materialized_view_id == null;
        if (comptime std.mem.eql(u8, name, "sql_native_indexes_json")) return self.sql_native_indexes_json.len == 0;
        if (comptime std.mem.eql(u8, name, "schema_reader_requirements")) return self.schema_reader_requirements == null;
        if (comptime std.mem.eql(u8, name, "full_text_read_index")) return self.full_text_read_index == null;
        if (comptime std.mem.eql(u8, name, "routing_storage_binding")) return self.routing_storage_binding == null;
        if (comptime std.mem.eql(u8, name, "routing_has_dag")) return !self.routing_has_dag;
        if (comptime std.mem.eql(u8, name, "requires_statement_timeline")) return !self.requires_statement_timeline;
        return std.mem.eql(u8, name, "statement_timeline") and self.statement_timeline == null;
    }

    pub fn jsonStringify(self: TableRecord, jw: anytype) !void {
        try jw.beginObject();
        inline for (@typeInfo(TableRecord).@"struct".field_names) |name| {
            if (comptime std.mem.eql(u8, name, "query_indexes_json")) continue;
            const object_only = comptime std.mem.eql(u8, name, "object_storage_generation") or std.mem.eql(u8, name, "object_storage_identity");
            const lake = comptime std.mem.eql(u8, name, "lake_index_catalog_json");
            if (!self.nativeJsonSkipField(name) and (!object_only or self.storage.engine == .object) and (!lake or self.lake_index_catalog_json.len != 0)) {
                try jw.objectField(name);
                try jw.write(@field(self, name));
            }
        }
        try jw.endObject();
    }

    /// Default legacy tables retain their exact durable record bytes. Storage
    /// ownership or an admitted migration requires the versioned extension.
    pub fn requiresStorageMetadataExtension(self: TableRecord) bool {
        return self.storage.primary_key_policy_id != null or self.sql_persistence != null or self.sql_materialized_view_id != null or self.full_text_read_index != null or self.schema_reader_requirements != null or self.storage.engine != .local or self.storage.dense_embeddings != .primary_lsm or self.storage_migration != null;
    }

    pub fn migrationState(self: *const TableRecord) TableMigrationState {
        return .{
            .schema_json = self.schema_json,
            .read_schema_json = self.read_schema_json,
        };
    }

    pub fn indexCatalog(self: *const TableRecord) TableIndexCatalog {
        return .{ .indexes_json = self.indexes_json };
    }
};

pub const TableMigrationState = struct {
    schema_json: []const u8,
    read_schema_json: []const u8,

    pub fn migrating(self: TableMigrationState) bool {
        return self.read_schema_json.len > 0;
    }
};

pub const TableIndexCatalog = struct {
    indexes_json: []const u8,
};

pub const RangeRecord = struct {
    /// The empty witness is the historical representation. Canonical staged
    /// plans must keep their original digest across reader upgrades.
    pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "restore_admission_fingerprint") and
            std.mem.allEqual(u8, &self.restore_admission_fingerprint, 0);
    }

    pub fn jsonStringify(self: @This(), stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        inline for (@typeInfo(@This()).@"struct".field_names) |name| {
            if (!self.nativeJsonSkipField(name)) {
                try stream.objectField(name);
                try stream.write(@field(self, name));
            }
        }
        try stream.endObject();
    }

    group_id: u64,
    range_id: u64 = 0,
    table_id: u64,
    start_key: []const u8,
    end_key: ?[]const u8 = null,
    doc_identity_shard_id: u64 = 0,
    doc_identity_range_id: u64 = 0,
    /// Monotonic source-local split attempt allocator. Durable metadata
    /// advances this only in the CAS command that admits the corresponding
    /// transition, so an epoch cannot be consumed without recovery state.
    split_attempt_epoch: u64 = 0,
    restore_backup_id: []const u8 = "",
    restore_artifact_backup_id: []const u8 = "",
    restore_location: []const u8 = "",
    restore_snapshot_path: []const u8 = "",
    /// Cluster-local authority used to resolve `restore_location`. This is an
    /// identifier only; credentials remain in each node's secret/config store.
    restore_connection: []const u8 = "",
    /// Content identity captured from the immutable backup manifest at
    /// admission. New restores require a SHA-256 binding.
    restore_artifact_size_bytes: u64 = 0,
    restore_artifact_sha256: []const u8 = "",
    /// Separately pinned identity for the native generation inventory. A
    /// distributed restore may classify projection-local damage only when this
    /// exact manifest remains authenticated across admission and execution.
    restore_native_manifest_size_bytes: u64 = 0,
    restore_native_manifest_sha256: []const u8 = "",
    /// Durable, bounded idempotency provenance for the most recently
    /// completed restore. Active replica progress can be garbage-collected
    /// without making an exact job retry ambiguous.
    /// Admission ownership retained through publication, cleanup and splits.
    restore_admission_fingerprint: RestoreCompletionFingerprint = empty_restore_completion_fingerprint,
    completed_restore_fingerprint: RestoreCompletionFingerprint =
        empty_restore_completion_fingerprint,
};

pub const RestoreCompletionFingerprint =
    [std.crypto.hash.sha2.Sha256.digest_length]u8;
pub const empty_restore_completion_fingerprint: RestoreCompletionFingerprint =
    @as([std.crypto.hash.sha2.Sha256.digest_length]u8, @splat(0));

/// Preserve the established changefeed table-binding digest for full records.
/// A compact projection carries that exact digest without private path strings.
pub fn tableStorageBinding(table: anytype) [32]u8 {
    if (@hasField(@TypeOf(table), "routing_storage_binding")) if (table.routing_storage_binding) |binding| return binding;
    var buffer: [512]u8 = undefined;
    var sink = std.Io.Writer.Discarding.init(&.{});
    var output = std.Io.Writer.Hashed(std.crypto.hash.sha2.Sha256).initHasher(&sink.writer, .init(.{}), &buffer);
    std.json.Stringify.value(.{ .domain = "antfly:changefeed-table-binding:v1", .table_id = table.table_id, .engine = table.storage.engine, .object_generation = table.object_storage_generation, .object_identity = table.object_storage_identity, .restore_backup_id = table.restore_backup_id, .restore_location = table.restore_location }, .{}, &output.writer) catch unreachable;
    output.writer.flush() catch unreachable;
    if (table.storage.primary_key_policy_id) |id| {
        output.hasher.update("\x00managed-primary-key-policy-v1");
        output.hasher.update(&id.bytes);
    }
    return output.hasher.finalResult();
}

test "changefeed storage binding preserves the v1 digest across buffer boundaries" {
    var table = TableRecord{
        .table_id = 7,
        .name = "docs",
        .storage = .{ .engine = .object },
        .object_storage_generation = 2,
        .restore_backup_id = "backup",
    };
    try std.testing.expectEqualStrings("85b7f6adaf61ea5a2254a91e60658e01c596c39c612609cb7f39f9f588f303d3", &std.fmt.bytesToHex(tableStorageBinding(table), .lower));
    const location: [1024]u8 = @splat('x');
    table.restore_location = &location;
    try std.testing.expectEqualStrings("69250d41b88426a973eeca9e1aff402378f50681ce672bd90df83c3c4f9ffd9d", &std.fmt.bytesToHex(tableStorageBinding(table), .lower));
}
