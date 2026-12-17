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

pub const TableRecord = struct {
    /// Internal activation decision. Ordinary table mutations preserve it.
    statement_timeline: ?StatementTimeline = null,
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

    pub fn nativeJsonSkipField(self: TableRecord, comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "statement_timeline") and self.statement_timeline == null;
    }

    pub fn jsonStringify(self: TableRecord, jw: anytype) !void {
        try jw.beginObject();
        inline for (@typeInfo(TableRecord).@"struct".field_names) |field_name| {
            if (comptime std.mem.eql(u8, field_name, "query_indexes_json")) continue;
            const object_field = comptime std.mem.eql(u8, field_name, "object_storage_generation") or std.mem.eql(u8, field_name, "object_storage_identity");
            if (!self.nativeJsonSkipField(field_name) and (!object_field or self.storage.engine == .object) and (!std.mem.eql(u8, field_name, "lake_index_catalog_json") or self.lake_index_catalog_json.len != 0)) {
                try jw.objectField(field_name);
                try jw.write(@field(self, field_name));
            }
        }
        try jw.endObject();
    }

    /// Default legacy tables retain their exact durable record bytes. Storage
    /// ownership or an admitted migration requires the versioned extension.
    pub fn requiresStorageMetadataExtension(self: TableRecord) bool {
        return self.storage.engine != .local or self.storage.dense_embeddings != .primary_lsm or self.storage_migration != null;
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
