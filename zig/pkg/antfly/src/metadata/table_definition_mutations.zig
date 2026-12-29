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

//! Table definition changes shared by the public API and catalog RPCs.
//! A single request owns its projection and compare-and-replace precondition.
//! The caller can request an immediate reconciliation after the commit.
const std = @import("std");
const metadata_service = @import("service.zig");
const metadata_api = @import("api.zig");
const metadata_table_manager = @import("table_manager.zig");
const table_topology_mutations = @import("table_topology_mutations.zig");
const extension_table_ownership = @import("../extensions/table_ownership.zig");
const operation = @import("antfly_local_sources").api_operation;
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const backups_api = @import("../api/backups.zig");
const indexes_api = @import("../api/indexes.zig");
const managed_embedder = @import("antfly_local_sources").inference_managed_embedder;
const tables_api = @import("../api/tables.zig");

// These checks consume only the named definition and extension ownership.
// A conditional prefix must not pay to assemble unrelated placement reports.
fn definitionSnapshot(svc: anytype, name: []const u8) !metadata_api.AdminSnapshot {
    if (comptime @hasDecl(@TypeOf(svc.*), "tableDefinitionSnapshot"))
        return svc.tableDefinitionSnapshot(name);
    return svc.adminSnapshot();
}

pub fn validateReplacement(
    svc: anytype,
    expected: metadata_table_manager.TableRecord,
    replacement: metadata_table_manager.TableRecord,
) !bool {
    // Validate the requested CAS before advancing any durable protocol
    // floor. The guarded writer activates the retirement decoder, then
    // checks the normalized transition against the current membership.
    if (try metadata_service.admitPrivacyProgressOnService(svc, expected, replacement)) return true;
    var snapshot = try definitionSnapshot(svc, replacement.name);
    defer svc.freeAdminSnapshot(&snapshot);
    try metadata_service.validateCurrentTableDefinitionOnService(svc, &snapshot, expected, replacement);
    try metadata_table_manager.validateObjectTableMutation(std.heap.page_allocator, expected, replacement);
    try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(std.heap.page_allocator, replacement.indexes_json);
    try managed_embedder.validateEmbeddingProducerOwnershipJson(std.heap.page_allocator, replacement.indexes_json);
    if (try extension_table_ownership.definitionMutationTouchesOwnedState(
        std.heap.page_allocator,
        &snapshot,
        expected,
        replacement,
    )) return error.ExtensionOwnedObject;
    return false;
}

pub fn replaceStamped(svc: anytype, expected: metadata_table_manager.TableRecord, replacement: metadata_table_manager.TableRecord) !metadata_api.CatalogMutationStamp {
    _ = try validateReplacement(svc, expected, replacement);
    return svc.replaceTableDefinitionStamped(expected, replacement);
}

pub fn mutateSchema(
    svc: anytype,
    alloc: std.mem.Allocator,
    table_name: []const u8,
    mode: tables_api.SchemaMutationMode,
    body: []const u8,
    expected_version: ?u32,
) !tables_api.SchemaMutationResult {
    // Unconditional mutations retry a generation race against the newest
    // authoritative document. Conditional mutations must surface the race
    // to the caller instead of silently changing their precondition.
    const max_attempts = 8;
    var original_id: ?u64 = null;
    for (0..max_attempts) |attempt| {
        var snapshot = try svc.adminSnapshot();
        defer svc.freeAdminSnapshot(&snapshot);
        const table = tables_api.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
        if (original_id) |id| {
            // A retry may observe a replacement with the same name and version.
            if (id != table.table_id) return error.TableGenerationChanged;
        } else original_id = table.table_id;
        if (extension_table_ownership.ownsTableShape(&snapshot, table_name)) return error.ExtensionOwnedObject;
        if (expected_version) |expected| {
            if (try tables_api.schemaVersion(table.schema_json) != expected)
                return error.SchemaVersionChanged;
        }

        const updated = try tables_api.applySchemaMutationRecord(alloc, table, mode, body);
        defer metadata_table_manager.freeTable(alloc, updated);
        // Prepare the reply before admission. Never turn a committed change
        // into an allocation error that appears safe to replay.
        const version = try tables_api.schemaVersion(updated.schema_json);
        const reply = try alloc.dupe(u8, updated.schema_json);
        svc.replaceTableDefinition(table.*, updated) catch |err| {
            alloc.free(reply);
            switch (err) {
                error.MetadataMutationNotApplied => if (attempt + 1 < max_attempts) continue else return err,
                error.TableGenerationChanged => {
                    if (expected_version != null) return error.SchemaVersionChanged;
                    continue;
                },
                else => return err,
            }
        };
        return .{ .version = version, .schema_json = reply };
    }
    return error.TableGenerationChanged;
}
pub fn createIndex(svc: anytype, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8, index_json: []const u8) !void {
    var snapshot = try definitionSnapshot(svc, table_name);
    defer svc.freeAdminSnapshot(&snapshot);
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    if (extension_table_ownership.ownsIndex(&snapshot, table_name, index_name)) return error.ExtensionOwnedObject;
    const relational = @import("../api/relational_index/mutation.zig");
    if (try relational.isRelational(alloc, index_json)) {
        const replacement = try relational.create(alloc, table.*, index_name, index_json);
        defer metadata_table_manager.freeTable(alloc, replacement);
        try svc.replaceTableDefinition(table.*, replacement);
        return;
    }
    if (try relational.contains(alloc, table.schema_json, index_name)) return error.TableGenerationChanged;
    const expanded_index_json = try tables_api.expandSchemaDerivedAlgebraicIndexAlloc(alloc, table_name, index_json, table.schema_json);
    defer alloc.free(expanded_index_json);

    var updated_record = table.*;
    updated_record.indexes_json = try indexes_api.addIndexToTableIndexesJson(alloc, table.indexes_json, index_name, expanded_index_json);
    defer alloc.free(updated_record.indexes_json);
    try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(alloc, updated_record.indexes_json);
    try managed_embedder.validateEmbeddingProducerOwnershipJson(alloc, updated_record.indexes_json);
    try svc.replaceTableDefinition(table.*, updated_record);
}
pub fn dropIndexStamped(svc: anytype, alloc: std.mem.Allocator, table_name: []const u8, index_name: []const u8) !metadata_api.CatalogMutationStamp {
    var snapshot = try definitionSnapshot(svc, table_name);
    defer svc.freeAdminSnapshot(&snapshot);
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    if (extension_table_ownership.ownsIndex(&snapshot, table_name, index_name)) return error.ExtensionOwnedObject;
    if (try @import("../api/relational_index/mutation.zig").drop(alloc, table.*, index_name)) |replacement| {
        defer metadata_table_manager.freeTable(alloc, replacement);
        const stamp = try svc.replaceTableDefinitionStamped(table.*, replacement);
        return stamp;
    }

    const indexes_json = (try indexes_api.removeIndexFromTableIndexesJson(alloc, table.indexes_json, index_name)) orelse return error.IndexNotFound;
    defer alloc.free(indexes_json);
    try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(alloc, indexes_json);
    try managed_embedder.validateEmbeddingProducerOwnershipJson(alloc, indexes_json);
    var updated_record = table.*;
    updated_record.indexes_json = indexes_json;
    const stamp = try svc.replaceTableDefinitionStamped(table.*, updated_record);
    return stamp;
}

pub fn mutateIndex(svc: anytype, alloc: std.mem.Allocator, table: []const u8, index: []const u8, definition: ?[]const u8) !void {
    if (definition) |json| return createIndex(svc, alloc, table, index, json);
    _ = try dropIndexStamped(svc, alloc, table, index);
}
pub fn mutateArtifactEnrichment(svc: anytype, alloc: std.mem.Allocator, table_name: []const u8, enrichment_name: []const u8, enrichment_json: ?[]const u8) !void {
    var snapshot = try definitionSnapshot(svc, table_name);
    defer svc.freeAdminSnapshot(&snapshot);
    const table = tables_api.findTableByName(&snapshot, table_name) orelse return error.TableNotFound;
    if (extension_table_ownership.ownsEnrichment(&snapshot, table_name, enrichment_name)) return error.ExtensionOwnedObject;
    const indexes = if (enrichment_json) |definition|
        try indexes_api.addEnrichmentToTableIndexesJson(alloc, table.indexes_json, enrichment_name, definition)
    else
        (try indexes_api.removeEnrichmentFromTableIndexesJson(alloc, table.indexes_json, enrichment_name)) orelse return error.EnrichmentNotFound;
    defer alloc.free(indexes);
    try indexes_api.validateArtifactEnrichmentsForTableIndexesJson(alloc, indexes);
    try managed_embedder.validateEmbeddingProducerOwnershipJson(alloc, indexes);
    var updated = table.*;
    updated.indexes_json = indexes;
    try svc.replaceTableDefinition(table.*, updated);
}
pub const RestoreMetadataSpec = struct {
    table: metadata_table_manager.TableRecord,
    ranges: []metadata_table_manager.RangeRecord,

    pub fn deinit(self: *RestoreMetadataSpec, alloc: std.mem.Allocator) void {
        metadata_table_manager.freeTable(alloc, self.table);
        for (self.ranges) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(self.ranges);
        self.* = undefined;
    }
};

pub fn deriveRestoreMetadataSpec(
    alloc: std.mem.Allocator,
    table_name: []const u8,
    location_uri: []const u8,
    connection: []const u8,
    artifact_backup_id: []const u8,
    manifest: *const backups_api.TableBackupManifest,
) !RestoreMetadataSpec {
    try backups_api.validateRestoreManifest(alloc, manifest, manifest.backup_id);
    if (manifest.artifact_integrity_mode != .declared)
        return error.BackupIntegrityMissing;
    if (!std.mem.eql(u8, manifest.table_name, table_name) and
        !(system_catalog.isRestoreTarget(table_name) catch false)) return error.InvalidBackupRequest;
    const table = backups_api.deriveRestoreTableRecord(alloc, table_name, location_uri, manifest) catch |err| switch (err) {
        error.UnsupportedBackupMigrationState => return error.UnsupportedBackupMigrationState,
        else => return err,
    };
    errdefer metadata_table_manager.freeTable(alloc, table);
    const ranges = try backups_api.deriveRestoreRanges(alloc, table.table_id, location_uri, connection, artifact_backup_id, manifest);
    errdefer {
        for (ranges) |record| metadata_table_manager.freeRange(alloc, record);
        alloc.free(ranges);
    }
    return .{
        .table = table,
        .ranges = ranges,
    };
}

pub fn persistRestoreTableIntent(
    service_impl: anytype,
    alloc: std.mem.Allocator,
    request: operation.RequestContext,
    table_name: []const u8,
    location_uri: []const u8,
    connection: []const u8,
    artifact_backup_id: []const u8,
    manifest: *const backups_api.TableBackupManifest,
) !void {
    var spec = try deriveRestoreMetadataSpec(
        alloc,
        table_name,
        location_uri,
        connection,
        artifact_backup_id,
        manifest,
    );
    defer spec.deinit(alloc);

    try table_topology_mutations.restore(service_impl, alloc, request, spec.table, spec.ranges);
}
