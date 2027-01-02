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

//! Shared staging plan construction for the existing durable restore job.
//! Source artifacts are already authenticated by backups.zig. Callers retain
//! this allocation arena until the metadata reservation has copied the plan.
const std = @import("std");
const metadata = @import("../metadata/table_manager.zig");
const staging = @import("../metadata/restore_staging.zig");
const backup = @import("antfly_local_sources").api_backup_contract;
const group_ids = @import("antfly_local_sources").common_group_ids;

pub const SourceTable = struct {
    source_table_id: u64,
    /// Fresh destination allocation from the authenticated target catalog cut,
    /// never copied from a portable manifest or source Resource.
    destination_relation_oid: ?u64 = null,
    manifest: *const backup.TableBackupManifest,
    trigger_destination_incarnation: ?[16]u8 = null,
    trigger_routines: []const @import("antfly_local_sources").sql_catalog.trigger_restore.RoutineMove = &.{},
    catalog_binding: ?@import("antfly_local_sources").system_catalog_domain.Resource = null,
    existing_name: ?[]const u8 = null,
    destination_name: ?[]const u8 = null,
    /// In-memory admission from the durable cluster request, never a
    /// property of the backup or its destination spelling.
    schema_only_overwrite: bool = false,
    /// Exact primary identities from the authenticated cohort, in manifest
    /// shard order. They are not inferred from potentially historical group IDs.
    repository_schema_digest: ?[32]u8 = null,
    native_descriptor: ?@import("antfly_local_sources").system_catalog_domain.RelationPersistence.Descriptor = null,
    namespaces: []const @import("antfly_local_sources").storage_db_doc_identity.Namespace = &.{},
    seals: []const @import("antfly_local_sources").storage_db_native_backup_seal.Handle = &.{},
};
pub const Selection = struct { plan: ?staging.Plan, skipped: []const []const u8 };

const local_sources = @import("antfly_local_sources");
const context_sources = local_sources.storage_db_enrichment_context_sources;
const lineage = local_sources.storage_db_enrichment_context_dependency_store;
const AudienceBinding = local_sources.storage_db_restore_staging_contract.AudienceBinding;

/// A single selected table can recover its own producer lineage from a
/// sealed portable archive. Leave producer-free and native restores on the
/// existing metadata command so they can still roll through older voters.
pub fn hasSingleTableCohortLineage(alloc: std.mem.Allocator, plan: staging.Plan) !bool {
    var single: ?staging.Target = null;
    for (plan.targets) |target| {
        if (target.empty_generation) continue;
        if (single != null) return false;
        single = target;
    }
    const target = single orelse return false;
    if (target.source_artifacts.len == 0 or target.source_artifacts[0].format != .portable) return false;

    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = scratch.allocator();
    const configs = try @import("indexes.zig").collectArtifactEnrichmentsFromTableIndexesJson(a, target.table.indexes_json);
    for (configs) |cfg| {
        if (cfg.kind != .asset or cfg.context_sources_json.len == 0 or cfg.source_artifact_name.len != 0 or
            cfg.source != null or cfg.neighbor_context != null or cfg.prior_context != null) continue;
        var declaration = try context_sources.parseStoredJson(a, cfg.context_sources_json);
        defer declaration.deinit();
        if (declaration.sources.len == 0) continue;
        for (declaration.sources) |source| {
            if (source.kind != .document and !lineage.supportsExactFilterQuery(source)) break;
            if (source.table_id.len == 0) {
                if (source.table.len != 0) break;
            } else if (lineage.parseServerTableIdentity(source.table_id) != target.source_table_id) break;
        } else return true;
    }
    return false;
}

/// The caller has verified the aggregate proof and bound the selected tables.
/// Rebind by immutable identity so a same-named live table cannot become an
/// input to a restored producer. Source names remain the admitted labels.
pub fn rebindCohortContextSources(arena: std.mem.Allocator, plan: *staging.Plan) !void {
    if (plan.audience_bindings.len == 0) return;
    for (@constCast(plan.targets)) |*target| {
        if (target.empty_generation or target.table.indexes_json.len == 0) continue;
        var scratch = std.heap.ArenaAllocator.init(arena);
        defer scratch.deinit();
        const a = scratch.allocator();
        var indexes = try std.json.parseFromSliceLeaky(std.json.Value, a, target.table.indexes_json, .{});
        if (try rebindContextSourcesInIndexes(a, &indexes, plan.audience_bindings)) {
            target.table.indexes_json = try std.json.Stringify.valueAlloc(arena, indexes, .{});
        }
    }
}

fn rebindContextSourcesInIndexes(a: std.mem.Allocator, value: *std.json.Value, bindings: []const AudienceBinding) anyerror!bool {
    var changed = false;
    switch (value.*) {
        .object => |*object| {
            if (object.getPtr("enrichments")) |items| {
                if (items.* == .array) for (items.array.items) |*item| {
                    if (item.* != .object) continue;
                    const stored = item.object.getPtr("context_sources_json") orelse continue;
                    if (stored.* != .string or stored.string.len == 0) continue;
                    if (try rebindContextDeclaration(a, stored.string, bindings)) |declaration| {
                        stored.* = .{ .string = declaration };
                        changed = true;
                    }
                };
            }
            var it = object.iterator();
            while (it.next()) |entry| {
                if (std.mem.eql(u8, entry.key_ptr.*, "enrichments") or
                    local_sources.api_index_metadata.isOpaqueEntry(entry.key_ptr.*)) continue;
                if (try rebindContextSourcesInIndexes(a, entry.value_ptr, bindings)) changed = true;
            }
        },
        .array => |array| for (array.items) |*entry| {
            if (try rebindContextSourcesInIndexes(a, entry, bindings)) changed = true;
        },
        else => {},
    }
    return changed;
}

fn rebindContextDeclaration(a: std.mem.Allocator, raw: []const u8, bindings: []const AudienceBinding) !?[]const u8 {
    var config = try context_sources.parseStoredJson(a, raw);
    defer config.deinit();
    var changed = false;
    for (@constCast(config.sources)) |*source| {
        // The owner independently verifies any archived query witness.
        if (source.kind != .document and !lineage.supportsExactFilterQuery(source.*)) return null;
        if (source.table_id.len == 0) {
            if (source.table.len != 0) return null;
            continue;
        }
        const id = lineage.parseServerTableIdentity(source.table_id) orelse return null;
        const target = AudienceBinding.lookup(bindings, id) orelse return null;
        var target_id_buffer: [lineage.max_server_table_identity_len]u8 = undefined;
        source.table_id = try config.arena.allocator().dupe(u8, lineage.formatServerTableIdentity(&target_id_buffer, target));
        changed = true;
    }
    return if (changed) try config.canonicalJsonAlloc(a) else null;
}

/// Explicit selections are closed over outgoing dependencies in both schema
/// generations. Never silently enlarge authorization scope, and never satisfy
/// a missing parent with an unrelated live table or another backup cut.
pub fn validateSelection(arena: std.mem.Allocator, sources: []const SourceTable) !void {
    var names: std.StringHashMapUnmanaged(void) = .empty;
    defer names.deinit(arena);
    for (sources) |source| {
        const slot = try names.getOrPut(arena, source.manifest.table_name);
        if (slot.found_existing) return error.DuplicateTableName;
    }
    for (sources) |source| for ([_][]const u8{ source.manifest.schema_json, source.manifest.read_schema_json }) |json| {
        if (json.len == 0) continue;
        var schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(arena, json);
        defer schema.deinit(arena);
        // Table archives do not carry metadata-owned sequence counters and
        // incarnation proofs. Native metadata checkpoints do. A new table
        // identity cannot safely adopt a copied default descriptor.
        if (schema.column_defaults) |defaults| if (defaults.value == .array) for (defaults.value.array.items) |entry| {
            if (entry == .object and entry.object.contains("sequence")) return error.RestoreDependencyMissing;
        };
        if (schema.foreign_keys) |fks| for (fks.value) |fk| {
            if (!names.contains(fk.parent_table)) return error.RestoreDependencyMissing;
        };
    };
}

/// Verify the aggregate's common-cut proof against one already authenticated
/// table manifest. A native file checksum alone does not prove a shared cut.
pub fn cohortSource(arena: std.mem.Allocator, proof: @import("antfly_local_sources").metadata_backup_cohort.Job, manifest: *const backup.TableBackupManifest) !SourceTable {
    try proof.validate();
    if (!std.mem.eql(u8, @tagName(proof.artifact_format), @tagName(manifest.format))) return error.BackupIntegrityFailure;
    if (proof.state.phase != .publishing or proof.state.cursor != 0 or proof.seals.len != proof.state.owners.len or manifest.table_id == 0) return error.BackupIntegrityFailure;
    var owners: std.AutoHashMapUnmanaged(u64, usize) = .empty;
    var seals: std.AutoHashMapUnmanaged(u64, @import("antfly_local_sources").storage_db_native_backup_seal.Handle) = .empty;
    for (proof.state.owners, 0..) |owner, index| {
        const slot = try owners.getOrPut(arena, owner.fence.owner_group_id);
        if (slot.found_existing) return error.BackupIntegrityFailure;
        slot.value_ptr.* = index;
    }
    for (proof.seals) |receipt| {
        const index = owners.get(receipt.handle.fence.owner_group_id) orelse return error.BackupIntegrityFailure;
        const owner = proof.state.owners[index];
        if (!owner.fence.eql(receipt.handle.fence) or receipt.source_node_id != owner.capture_node_id or receipt.source_node_id == 0) return error.BackupIntegrityFailure;
        const slot = try seals.getOrPut(arena, owner.fence.owner_group_id);
        if (slot.found_existing) return error.BackupIntegrityFailure;
        slot.value_ptr.* = receipt.handle;
    }
    const selected = for (proof.tables) |table| {
        if (std.mem.eql(u8, table.name, manifest.table_name)) break table;
    } else return error.BackupIntegrityFailure;
    if (selected.table_id != manifest.table_id) return error.BackupIntegrityFailure;
    if (selected.schema_only != (manifest.content_policy == .schema_only)) return error.BackupIntegrityFailure;
    const declaration = selected.manifest_definition orelse return error.BackupIntegrityFailure;
    if (!std.mem.eql(u8, &declaration, &@import("antfly_local_sources").metadata_backup_cohort.manifestDefinition(manifest.table_name, manifest.description, manifest.schema_json, manifest.read_schema_json, manifest.indexes_json, manifest.replication_sources_json))) return error.BackupIntegrityFailure;
    if (selected.trigger_source_columns_digest) |expected| {
        if (manifest.sql_column_identities_json.len == 0) return error.RestoreSourceProofMissing;
        var columns = try @import("antfly_local_sources").system_catalog_column_identities.State.decode(arena, manifest.sql_column_identities_json);
        defer columns.deinit();
        const actual = try @import("antfly_local_sources").sql_catalog.trigger_restore.sourceColumnsDigest(arena, columns.value);
        if (!std.mem.eql(u8, &actual, &expected)) return error.BackupIntegrityFailure;
    } else if (manifest.sql_column_identities_json.len != 0) return error.BackupIntegrityFailure;
    if (selected.schema_only) return .{ .source_table_id = manifest.table_id, .manifest = manifest };
    const namespaces = try arena.alloc(@import("antfly_local_sources").storage_db_doc_identity.Namespace, manifest.shards.len);
    const handles = try arena.alloc(@import("antfly_local_sources").storage_db_native_backup_seal.Handle, manifest.shards.len);
    var matched: usize = 0;
    for (proof.state.owners) |owner| if (std.mem.eql(u8, owner.table_name, manifest.table_name)) {
        matched += 1;
    };
    if (matched != manifest.shards.len) return error.BackupIntegrityFailure;
    var seen: std.AutoHashMapUnmanaged(u64, void) = .empty;
    for (manifest.shards, 0..) |shard, index| {
        const owner = proof.state.owners[owners.get(shard.group_id) orelse return error.BackupIntegrityFailure];
        if (!std.mem.eql(u8, owner.table_name, manifest.table_name) or !std.mem.eql(u8, owner.range_start, shard.start_key) or !std.mem.eql(u8, owner.range_end, shard.end_key orelse "") or owner.fence.namespace.table_id != manifest.table_id or
            owner.fence.namespace.shard_id != (if (shard.doc_identity_shard_id == 0) shard.group_id else shard.doc_identity_shard_id) or owner.fence.namespace.range_id != (if (shard.doc_identity_range_id == 0) (if (shard.range_id == 0) shard.group_id else shard.range_id) else shard.doc_identity_range_id)) return error.BackupIntegrityFailure;
        const slot = try seen.getOrPut(arena, shard.group_id);
        if (slot.found_existing) return error.BackupIntegrityFailure;
        namespaces[index] = owner.fence.namespace;
        handles[index] = seals.get(shard.group_id) orelse return error.BackupIntegrityFailure;
    }
    return .{ .source_table_id = manifest.table_id, .manifest = manifest, .namespaces = namespaces, .seals = handles };
}

/// An independent repository archive has no cohort seal or distributed cut.
/// Its source declaration is authenticated by the existing artifact checksum;
/// the decoder additionally proves actual namespace/schema before publication.
pub fn repositorySource(arena: std.mem.Allocator, manifest: *const backup.TableBackupManifest) !SourceTable {
    try @import("backups.zig").validatePublishedTableManifest(arena, manifest, manifest.backup_id);
    if (manifest.table_id == 0 or manifest.schema_json.len == 0 or manifest.shards.len == 0) return error.RestoreSourceProofMissing;
    if (manifest.content_policy == .schema_only) return .{ .source_table_id = manifest.table_id, .manifest = manifest };
    const namespaces = try arena.alloc(@import("antfly_local_sources").storage_db_doc_identity.Namespace, manifest.shards.len);
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(manifest.schema_json, &digest, .{});
    for (manifest.shards, namespaces) |shard, *namespace| {
        if (shard.artifact_size_bytes == 0 or shard.artifact_sha256.len != 64) return error.RestoreSourceProofMissing;
        // An independent portable snapshot cannot transfer admission
        // authority without the source cohort.
        if (manifest.format == .portable and shard.accepted_generation_summary.len != 0) return error.RestoreSourceProofMissing;
        namespace.* = @import("antfly_local_sources").api_local_backups.shardAdmissionNamespace(manifest.table_id, shard);
        if (namespace.table_id == 0 or namespace.shard_id == 0 or namespace.range_id == 0) return error.RestoreSourceProofMissing;
    }
    return .{ .source_table_id = manifest.table_id, .manifest = manifest, .namespaces = namespaces, .repository_schema_digest = digest };
}

/// Upgrade an older repository declaration in a new plan using the native
/// checkpoint manifest authenticated by the existing full-tree checksum.
pub fn pinLegacyNativeCheckpoints(arena: std.mem.Allocator, scratch: std.mem.Allocator, io: ?std.Io, location: *@import("backups.zig").BackupLocation, manifest: *backup.TableBackupManifest, require_namespace: bool, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    if (manifest.format != .native or manifest.content_policy == .schema_only) return;
    try @import("backups.zig").validatePublishedTableManifest(scratch, manifest, manifest.backup_id);
    var updated: ?[]backup.ShardSnapshot = null;
    for (manifest.shards, 0..) |*shard, index| {
        if (shard.native_manifest_size_bytes != 0) continue;
        var pin = (try @import("antfly_local_sources").api_local_backups.verifiedLegacyNativeCheckpointIdentity(scratch, io, location, shard, require_namespace, cancellation)) orelse continue;
        defer pin.deinit(scratch);
        if (updated == null) updated = try arena.dupe(backup.ShardSnapshot, manifest.shards);
        updated.?[index].native_manifest_size_bytes = pin.size_bytes;
        updated.?[index].native_manifest_sha256 = try arena.dupe(u8, pin.sha256);
    }
    if (updated) |shards| manifest.shards = shards;
}

fn identity(id: staging.Id, source_id: u64, ordinal: u64, domain: []const u8) u64 {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly restore staging identity v1");
    hash.update(domain);
    hash.update(&id);
    var bytes: [16]u8 = undefined;
    std.mem.writeInt(u64, bytes[0..8], source_id, .little);
    std.mem.writeInt(u64, bytes[8..16], ordinal, .little);
    hash.update(&bytes);
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return group_ids.dataGroupIdFromHash(std.mem.readInt(u64, digest[0..8], .little));
}

/// All modes use isolated fresh generations. Overwrite includes the exact old
/// generation as a CAS expectation; it does not destructively drop a live table.
/// Skipping a dependency cannot silently bind a restored FK to unrelated data.
pub fn buildPlan(arena: std.mem.Allocator, id: staging.Id, cohort_digest: staging.Digest, sources: []const SourceTable, current_tables: []const metadata.TableRecord, current_ranges: []const metadata.RangeRecord, mode: []const u8, deployment: local_sources.common_config.DeploymentMode) !Selection {
    if (!std.mem.eql(u8, mode, "fail_if_exists") and !std.mem.eql(u8, mode, "skip_if_exists") and !std.mem.eql(u8, mode, "overwrite")) return error.InvalidRestoreMode;
    if (sources.len == 0 or sources.len > 128) return error.InvalidRestoreStaging;
    try validateSelection(arena, sources);
    var targets = std.ArrayListUnmanaged(staging.Target).empty;
    var skipped = std.ArrayListUnmanaged([]const u8).empty;
    for (sources) |source| {
        const manifest = source.manifest;
        if (source.source_table_id == 0 or manifest.shards.len == 0 or manifest.shards.len > 4096) return error.InvalidRestoreStaging;
        try @import("antfly_local_sources").schema_restore_migration.validate(arena, manifest.schema_json, manifest.read_schema_json);
        const existing: ?metadata.TableRecord = for (current_tables) |table| {
            if (std.mem.eql(u8, table.name, source.existing_name orelse manifest.table_name)) break table;
        } else null;
        if (existing != null) {
            if (std.mem.eql(u8, mode, "fail_if_exists")) return error.TableAlreadyExists;
            if (std.mem.eql(u8, mode, "skip_if_exists")) {
                try skipped.append(arena, manifest.table_name);
                continue;
            }
        }
        const table_id = identity(id, source.source_table_id, 0, "table");
        const ranges = try arena.alloc(metadata.RangeRecord, manifest.shards.len);
        if (source.namespaces.len != 0 and source.namespaces.len != manifest.shards.len) return error.InvalidRestoreStaging;
        if (source.seals.len != 0 and source.seals.len != manifest.shards.len) return error.InvalidRestoreStaging;
        const artifacts: []staging.SourceArtifact = if (source.namespaces.len != 0) try arena.alloc(staging.SourceArtifact, manifest.shards.len) else &.{};
        for (manifest.shards, ranges, 0..) |shard, *range, ordinal| {
            const group_id = identity(id, source.source_table_id, @intCast(ordinal), "group");
            range.* = .{ .table_id = table_id, .group_id = group_id, .range_id = group_id, .doc_identity_shard_id = group_id, .doc_identity_range_id = group_id, .start_key = shard.start_key, .end_key = shard.end_key };
            if (artifacts.len != 0) {
                var artifact_digest: [32]u8 = undefined;
                if (shard.artifact_sha256.len != 64) return error.BackupIntegrityFailure;
                _ = std.fmt.hexToBytes(&artifact_digest, shard.artifact_sha256) catch return error.BackupIntegrityFailure;
                artifacts[ordinal] = .{ .target_group_id = group_id, .source_namespace = source.namespaces[ordinal], .cohort_seal = if (source.seals.len == 0) null else source.seals[ordinal], .repository_schema_digest = source.repository_schema_digest, .format = switch (manifest.format) {
                    .native => .native,
                    .portable => .portable,
                }, .snapshot_path = shard.snapshot_path, .artifact_size_bytes = shard.artifact_size_bytes, .artifact_sha256 = artifact_digest, .native_manifest_size_bytes = shard.native_manifest_size_bytes, .native_manifest_sha256 = shard.native_manifest_sha256 };
            }
        }
        metadata.sortKeyspaceRanges(metadata.RangeRecord, ranges);
        if (manifest.format == .portable) {
            var source_schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(arena, manifest.schema_json);
            defer source_schema.deinit(arena);
            if ((source.seals.len != 0 or source_schema.storage_mode == .relational) and
                (manifest.shards.len == 0 or manifest.shards[0].accepted_generation_summary_digest == null))
                return error.RestoreSourceProofMissing;
        }
        const admissions: []staging.SourceRangeGenerationAdmissions = if (manifest.format == .portable and manifest.shards.len != 0 and manifest.shards[0].accepted_generation_summary_digest != null) blk: {
            if (source.namespaces.len != manifest.shards.len) return error.RestoreSourceProofMissing;
            const proofs = try arena.alloc(staging.SourceRangeGenerationAdmissions, manifest.shards.len);
            for (manifest.shards, proofs, 0..) |shard, *proof, ordinal| {
                proof.* = .{
                    .target_group_id = identity(id, source.source_table_id, @intCast(ordinal), "group"),
                    .source_namespace = source.namespaces[ordinal],
                    .entries = shard.accepted_generation_summary,
                    .digest = shard.accepted_generation_summary_digest orelse return error.RestoreSourceProofMissing,
                };
            }
            break :blk proofs;
        } else &.{};
        const prepared_indexes = try @import("antfly_local_sources").privacy_catalog.prepareRestore(arena, manifest.indexes_json);
        // The durable plan ID is stable across retries and unique to this
        // restore, including when it replaces the same table twice.
        const restored_indexes = try @import("antfly_local_sources").api_index_metadata.aliases.renewRestoreEpoch(arena, prepared_indexes, &std.fmt.bytesToHex(id, .lower));
        var target: staging.Target = .{
            .source_table_id = source.source_table_id,
            .source_table_name = if (admissions.len != 0) manifest.table_name else "",
            .table = .{ .table_id = table_id, .name = source.destination_name orelse manifest.table_name, .description = manifest.description, .schema_json = manifest.schema_json, .read_schema_json = manifest.read_schema_json, .indexes_json = restored_indexes, .sql_native_indexes_json = manifest.sql_native_indexes_json, .replication_sources_json = if (manifest.replication_sources_json.len == 0) "[]" else manifest.replication_sources_json, .placement_role = if (existing) |table| table.placement_role else "data", .desired_replica_count = if (existing) |table| table.desired_replica_count else if (deployment.isStandalone()) 1 else 3, .min_ranges = @intCast(ranges.len) },
            .ranges = ranges,
            .source_artifacts = artifacts,
            .source_generation_admissions = admissions,
        };
        if (source.catalog_binding) |binding| {
            target.catalog_binding = binding;
            if (source.destination_relation_oid) |oid| try @import("antfly_local_sources").system_catalog_domain.requireRelationOid(oid);
            target.catalog_binding.?.sql_relation_id = source.destination_relation_oid;
            target.catalog_binding.?.id = table_id;
            target.catalog_binding.?.storage_name = target.table.name;
        }
        var schema = try local_sources.schema_mod.parseValidatedTableSchema(arena, target.table.schema_json);
        defer schema.deinit(arena);
        if (schema.sql_triggers != null) {
            if (manifest.sql_column_identities_json.len == 0) return error.RestoreSourceProofMissing;
            var columns = try @import("antfly_local_sources").system_catalog_column_identities.State.decode(arena, manifest.sql_column_identities_json);
            defer columns.deinit();
            try staging.prepareTargetTriggersAlloc(arena, &target, .{
                .source_schema_json = manifest.schema_json,
                .source_columns = columns.value,
                .destination_incarnation = source.trigger_destination_incarnation orelse return error.RestoreSourceProofMissing,
                .routines = source.trigger_routines,
            });
        } else if (source.trigger_routines.len != 0) return error.InvalidRequest;
        if (manifest.persistence_kind != null) {
            const descriptor = source.native_descriptor orelse return error.SqlRelationOwnerUnavailable;
            try descriptor.validate();
            if (descriptor.kind != .unlogged or manifest.persistence_kind != .unlogged) return error.InvalidSqlRelationPersistence;
            target.table.sql_persistence = descriptor;
            target.table.desired_replica_count = 1;
            target.table.min_ranges = 1;
        } else if (source.native_descriptor != null) return error.InvalidRestoreStaging;
        if (manifest.content_policy == .schema_only) {
            if (manifest.format_version != 3 or manifest.persistence_kind != .unlogged or manifest.shards.len != 1 or source.namespaces.len != 0 or source.seals.len != 0 or source.repository_schema_digest != null) return error.InvalidRestoreStaging;
            if (existing) |before| {
                if (!source.schema_only_overwrite or !std.mem.eql(u8, mode, "overwrite")) return error.TableAlreadyExists;
                const binding = source.catalog_binding orelse return error.InvalidRestoreStaging;
                const oid = source.destination_relation_oid orelse return error.InvalidRestoreStaging;
                if (binding.kind != .table or binding.id != before.table_id or !std.mem.eql(u8, binding.storage_name, before.name) or
                    oid == binding.effectiveLogicalRelationId()) return error.InvalidRestoreStaging;
            }
            // Keep the selected ready boot. Only the destination's actual
            // predecessor advances the data generation, never an archived ID.
            const descriptor = target.table.sql_persistence orelse return error.InvalidRestoreStaging;
            if (descriptor.data_generation != 1) return error.InvalidRestoreStaging;
            target.table.sql_persistence.?.data_generation = try staging.schemaOnlyDestinationGeneration(existing);
            target.empty_generation = true;
            const canonical = try std.json.Stringify.valueAlloc(arena, manifest.*, .{});
            var manifest_digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(canonical, &manifest_digest, .{});
            target.schema_only_snapshot = .{ .manifest_digest = manifest_digest, .schema_digest = sourceSchemaDigest(manifest.schema_json), .source_table_id = manifest.table_id };
        }
        if (existing) |old| {
            var old_ranges = std.ArrayListUnmanaged(metadata.RangeRecord).empty;
            for (current_ranges) |range| if (range.table_id == old.table_id) try old_ranges.append(arena, range);
            metadata.sortKeyspaceRanges(metadata.RangeRecord, old_ranges.items);
            target.replace = .{ .table = old, .ranges = old_ranges.items };
        }
        if (target.schema_only_snapshot != null) if (target.replace) |old| {
            target.graph_retirement_digest = try staging.graphRetirementDigest(arena, old.table.table_id, target.table.table_id, old.table.indexes_json);
        };
        // Catalogs also assign relation OIDs to document tables. A restored
        // document needs its own timeline even when replacing such a binding.
        target.table.requires_statement_timeline = !deployment.isStandalone() and try target.documentTimeline(&schema);
        if (comptime @hasDecl(@import("root"), "statement_terminal_trace") and @import("root").statement_terminal_trace)
            std.log.info("statement destination staged policy={} oid={} native={} persistence={} eligible={} required={}", .{ !deployment.isStandalone(), source.destination_relation_oid != null, source.native_descriptor != null, manifest.persistence_kind != null, target.table.eligibleForFreshTimeline(), target.table.requires_statement_timeline });
        try targets.append(arena, target);
    }
    if (targets.items.len == 0) return .{ .plan = null, .skipped = skipped.items };
    try staging.prepareTargetProjectionsAlloc(arena, targets.items);
    const plan: staging.Plan = .{ .id = id, .cohort_digest = cohort_digest, .targets = targets.items, .skipped_tables = skipped.items };
    try plan.validate(arena);
    return .{ .plan = plan, .skipped = skipped.items };
}

test "restore staging driver shares stable identities and existing destination modes preserves legacy canonical plan digests" {
    const a = std.testing.allocator;
    const legacy = std.mem.trim(u8, @embedFile("testdata/legacy_restore_range.json"), "\n");
    const decoded = try std.json.parseFromSlice(metadata.RangeRecord, a, legacy, .{});
    defer decoded.deinit();
    var output = try std.Io.Writer.Allocating.initCapacity(a, 4096);
    defer output.deinit();
    var json: std.json.Stringify = .{ .writer = &output.writer, .options = .{} };
    try @import("antfly_local_sources").storage_db_relational_integrity_json.write(decoded.value, &json);
    try std.testing.expectEqualStrings(legacy, output.written());
    var range = decoded.value;
    const plan: staging.Plan = .{ .id = @splat(1), .cohort_digest = @splat(2), .targets = &.{.{ .source_table_id = 9, .table = .{ .table_id = 19, .name = "docs", .schema_json = "{}" }, .ranges = &.{range} }} };
    const old_bytes = try std.json.Stringify.valueAlloc(a, plan, .{});
    defer a.free(old_bytes);
    try std.testing.expect(std.mem.indexOf(u8, old_bytes, legacy) != null);
    const restored = try std.json.parseFromSlice(staging.Plan, a, old_bytes, .{});
    defer restored.deinit();
    try std.testing.expectEqual(try plan.digest(a), try restored.value.digest(a));
    range.restore_admission_fingerprint = @splat(7);
    output.clearRetainingCapacity();
    json = .{ .writer = &output.writer, .options = .{} };
    try @import("antfly_local_sources").storage_db_relational_integrity_json.write(range, &json);
    try std.testing.expect(std.mem.indexOf(u8, output.written(), "restore_admission_fingerprint") != null);
    var updated = plan;
    var target = plan.targets[0];
    target.ranges = &.{range};
    updated.targets = &.{target};
    const job_json = try std.json.Stringify.valueAlloc(a, staging.Job{ .plan = updated, .plan_digest = try updated.digest(a), .state = .importing }, .{});
    defer a.free(job_json);
    const groups = try staging.admissionReaderGroups(a, .{ .tables = &.{}, .ranges = &.{}, .jobs_json = &.{job_json} });
    defer a.free(groups);
    try std.testing.expectEqualSlices(u64, &.{701}, groups);
    const legacy_job = try std.json.Stringify.valueAlloc(a, staging.Job{ .plan = plan, .plan_digest = try plan.digest(a), .state = .importing }, .{});
    defer a.free(legacy_job);
    const legacy_groups = try staging.admissionReaderGroups(a, .{ .tables = &.{}, .ranges = &.{}, .jobs_json = &.{legacy_job} });
    defer a.free(legacy_groups);
    try std.testing.expectEqual(@as(usize, 0), legacy_groups.len);
}

test "restore staging driver shares stable identities and existing destination modes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const manifest: backup.TableBackupManifest = .{ .format = .native, .backup_id = "daily", .table_name = "docs", .description = "", .schema_json = "{}", .read_schema_json = "", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &.{.{ .group_id = 301, .start_key = "", .snapshot_path = "daily/301" }} };
    const sources = [_]SourceTable{.{ .source_table_id = 9, .manifest = &manifest }};
    const id = try staging.idForAttempt(7, 1);
    const first = try buildPlan(a, id, @splat(3), &sources, &.{}, &.{}, "fail_if_exists", .distributed);
    const retry = try buildPlan(a, id, @splat(3), &sources, &.{}, &.{}, "fail_if_exists", .distributed);
    try std.testing.expectEqual(first.plan.?.targets[0].table.table_id, retry.plan.?.targets[0].table.table_id);
    try std.testing.expect(first.plan.?.targets[0].table.table_id != 9);
    try std.testing.expect(first.plan.?.targets[0].table.awaitingStatementTimeline());
    const lite = try buildPlan(a, id, @splat(3), &sources, &.{}, &.{}, "fail_if_exists", .standalone);
    try std.testing.expectEqual(3, first.plan.?.targets[0].table.desired_replica_count);
    try std.testing.expectEqual(1, lite.plan.?.targets[0].table.desired_replica_count);
    try std.testing.expect(!lite.plan.?.targets[0].table.requires_statement_timeline);
    try first.plan.?.requireDistributedTimelines(std.testing.allocator);
    try std.testing.expectError(error.InvalidRestoreStaging, lite.plan.?.requireDistributedTimelines(std.testing.allocator));
    try std.testing.expect(!std.meta.eql(try first.plan.?.digest(a), try lite.plan.?.digest(a)));
    const copied = try buildPlan(a, id, @splat(3), &.{.{
        .source_table_id = 9,
        .manifest = &manifest,
        .existing_name = "copy",
        .destination_name = "copy",
        .catalog_binding = .{ .kind = .table, .id = 9, .sql_relation_id = 3, .parent_id = 2, .name = "copy", .storage_name = "copy" },
    }}, &.{.{ .table_id = 9, .name = "docs", .schema_json = "{}" }}, &.{}, "fail_if_exists", .distributed);
    try std.testing.expectEqualStrings("copy", copied.plan.?.targets[0].table.name);
    try std.testing.expectEqualStrings("docs", manifest.table_name);
    try std.testing.expect(copied.plan.?.targets[0].replace == null);
    try std.testing.expect(copied.plan.?.targets[0].catalog_binding.?.sql_relation_id == null);
    try std.testing.expectEqual(copied.plan.?.targets[0].table.table_id, copied.plan.?.targets[0].catalog_binding.?.effectiveLogicalRelationId());
    const assigned = try buildPlan(a, id, @splat(3), &.{.{
        .source_table_id = 9,
        .manifest = &manifest,
        .destination_name = "copy",
        .destination_relation_oid = 17,
        .catalog_binding = .{ .kind = .table, .id = 9, .sql_relation_id = 3, .parent_id = 2, .name = "copy", .storage_name = "copy" },
    }}, &.{}, &.{}, "fail_if_exists", .distributed);
    try std.testing.expectEqual(@as(u64, 17), assigned.plan.?.targets[0].catalog_binding.?.effectiveLogicalRelationId());
    try std.testing.expect(assigned.plan.?.targets[0].table.table_id != 9);
    try std.testing.expect(assigned.plan.?.targets[0].table.awaitingStatementTimeline());
    var relational = manifest;
    relational.schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"x":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const sql = try buildPlan(a, id, @splat(3), &.{.{ .source_table_id = 9, .manifest = &relational }}, &.{}, &.{}, "fail_if_exists", .distributed);
    try std.testing.expect(!sql.plan.?.targets[0].table.requires_statement_timeline);
    try sql.plan.?.requireDistributedTimelines(std.testing.allocator);
    const catalog = @import("antfly_local_sources").system_catalog_domain;
    const qualified = try catalog.restoreStorageNameAlloc(a, "table:" ++ z17RepeatString("a", 32), .{
        .database = z17RepeatString("d", 128),
        .namespace = z17RepeatString("n", 128),
        .table = z17RepeatString("t", 255),
    });
    const long_copy = try buildPlan(a, id, @splat(3), &.{.{
        .source_table_id = 9,
        .manifest = &manifest,
        .existing_name = qualified,
        .destination_name = qualified,
        .catalog_binding = .{ .kind = .table, .id = 0, .parent_id = 2, .name = z17RepeatString("t", 255), .storage_name = qualified },
    }}, &.{}, &.{}, "fail_if_exists", .distributed);
    const long_plan = long_copy.plan.?;
    const long_target = long_plan.targets[0];
    const bootstrap: @import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap = .{
        .scope = .{
            .plan_id = id,
            .plan_digest = try long_plan.digest(a),
            .source_artifact_digest = @splat(3),
            .source_namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 },
            .target_namespace = .{ .table_id = long_target.table.table_id, .shard_id = long_target.ranges[0].group_id, .range_id = long_target.ranges[0].group_id },
            .target_schema_digest = @splat(4),
        },
        .table_name = long_target.table.name,
        .schema_json = "{}",
        .read_schema_json = "",
        .indexes_json = "{}",
        .byte_range = .{ .start = "", .end = "" },
    };
    try bootstrap.validate();
    var name_key: [2048]u8 = undefined;
    _ = try staging.nameKey(&name_key, 1, qualified);
    const old: metadata.TableRecord = .{
        .table_id = 99,
        .name = "docs",
        .schema_json = "{}",
        .requires_statement_timeline = true,
        .statement_timeline = try metadata.TableRecord.StatementTimeline.derive(@splat('7'), 99, 1),
    };
    const old_ranges = [_]metadata.RangeRecord{.{ .table_id = 99, .group_id = 401, .start_key = "" }};
    try std.testing.expectError(error.TableAlreadyExists, buildPlan(a, id, @splat(3), &sources, &.{old}, &old_ranges, "fail_if_exists", .distributed));
    const skipped = try buildPlan(a, id, @splat(3), &sources, &.{old}, &old_ranges, "skip_if_exists", .distributed);
    try std.testing.expect(skipped.plan == null and skipped.skipped.len == 1);
    var overwrite = sources[0];
    overwrite.catalog_binding = .{ .kind = .table, .id = 99, .sql_relation_id = 16, .parent_id = 2, .name = "docs", .storage_name = "docs" };
    overwrite.destination_relation_oid = 17;
    const replaced = try buildPlan(a, id, @splat(3), &.{overwrite}, &.{old}, &old_ranges, "overwrite", .distributed);
    const replacement = replaced.plan.?.targets[0];
    try std.testing.expect(replacement.table.awaitingStatementTimeline());
    try std.testing.expectEqualDeep(old.statement_timeline, replacement.replace.?.table.statement_timeline);
    try std.testing.expectEqual(@as(u64, 17), replacement.catalog_binding.?.effectiveLogicalRelationId());
    try std.testing.expectEqual(@as(u64, 99), replaced.plan.?.targets[0].replace.?.table.table_id);
    try std.testing.expectEqual(@as(u64, 401), replaced.plan.?.targets[0].replace.?.ranges[0].group_id);
}

test "restore staging repository companion carries context producers to the hidden owner" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const declarations = "[{\"name\":\"summary\",\"kind\":\"asset\",\"source_field\":\"body\",\"context_sources\":{\"organization\":{\"document\":{\"key_from\":\"/org\"},\"fields\":[\"voice\"]}}}]";
    const manifest: backup.TableBackupManifest = .{
        .format = .portable,
        .backup_id = "daily-docs",
        .table_name = "docs",
        .table_id = 9,
        .description = "",
        .schema_json = "{}",
        .read_schema_json = "",
        .indexes_json = "{\"enrichments\":" ++ declarations ++ "}",
        .replication_sources_json = "[]",
        .shards = &.{.{
            .group_id = 301,
            .range_id = 301,
            .start_key = "",
            .snapshot_path = "daily-docs/301.afb",
            .artifact_size_bytes = 19,
            .artifact_sha256 = z17RepeatString("ab", 32),
        }},
    };
    var source = try repositorySource(a, &manifest);
    source.destination_name = "restored-docs";
    const selection = try buildPlan(a, try staging.idForAttempt(7, 1), @splat(3), &.{source}, &.{}, &.{}, "fail_if_exists", .distributed);
    const plan = selection.plan.?;
    const target = plan.targets[0];
    const bootstrap = try staging.ownerBootstrapForRangeIndex(a, plan, try plan.digest(a), target, 0);
    try bootstrap.validate();
    try std.testing.expectEqualStrings("restored-docs", bootstrap.table_name);
    const restored = try std.json.parseFromSliceLeaky(std.json.Value, a, bootstrap.indexes_json, .{});
    const producers = restored.object.get("enrichments") orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualStrings(declarations, try std.json.Stringify.valueAlloc(a, producers, .{}));
}

test "restore staging driver remaps document producers only through adopted cohort identities" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const owned =
        \\{"sources":{"peer":{"document":{"table":"source","table_id":"srv:9","key_from":"/peer"},"fields":["title"]},"own":{"document":{"key_from":"/local"},"fields":["title"]}}}
    ;
    const outside =
        \\{"sources":{"peer":{"document":{"table":"source","table_id":"srv:9","key_from":"/peer"},"fields":["title"]},"outside":{"document":{"table":"other","table_id":"srv:7","key_from":"/other"},"fields":["title"]}}}
    ;
    const query =
        \\{"sources":{"match":{"query":{"table":"source","table_id":"srv:9","filter_query":{"field":"org","term":{"$source":"/org"}}},"fields":["title"]}}}
    ;
    const payload = try std.json.Stringify.valueAlloc(a, .{
        .index = .{ .enrichments = &.{
            .{ .context_sources_json = owned },
            .{ .context_sources_json = outside },
            .{ .context_sources_json = query },
        } },
        ._privacy = .{ .enrichments = &.{.{ .context_sources_json = owned }} },
    }, .{});
    const bindings = [_]AudienceBinding{ .{ .source_table = 9, .target_table = 19 }, .{ .source_table = 11, .target_table = 21 } };
    var targets = [_]staging.Target{
        .{ .source_table_id = 9, .table = .{ .table_id = 19, .name = "restored_source" }, .ranges = &.{} },
        .{ .source_table_id = 11, .table = .{ .table_id = 21, .name = "docs", .indexes_json = payload }, .ranges = &.{} },
    };
    var plan: staging.Plan = .{ .id = @splat(1), .cohort_digest = @splat(2), .targets = &targets };
    try rebindCohortContextSources(a, &plan);
    try std.testing.expectEqualStrings(payload, plan.targets[1].table.indexes_json);
    plan.audience_bindings = &bindings;
    try rebindCohortContextSources(a, &plan);

    const root = try std.json.parseFromSliceLeaky(std.json.Value, a, plan.targets[1].table.indexes_json, .{});
    const producers = root.object.get("index").?.object.get("enrichments").?.array.items;
    const remapped = producers[0].object.get("context_sources_json").?.string;
    var config = try context_sources.parseStoredJson(a, remapped);
    defer config.deinit();
    try std.testing.expectEqualStrings("", config.sources[0].table_id);
    try std.testing.expectEqualStrings("srv:19", config.sources[1].table_id);
    try std.testing.expectEqualStrings(outside, producers[1].object.get("context_sources_json").?.string);
    var mapped_query = try context_sources.parseStoredJson(a, producers[2].object.get("context_sources_json").?.string);
    defer mapped_query.deinit();
    try std.testing.expect(lineage.supportsExactFilterQuery(mapped_query.sources[0]));
    try std.testing.expectEqualStrings("srv:19", mapped_query.sources[0].table_id);
    const privacy = root.object.get("_privacy").?.object.get("enrichments").?.array.items;
    try std.testing.expectEqualStrings(owned, privacy[0].object.get("context_sources_json").?.string);

    const local =
        \\{"enrichments":[{"name":"brief","kind":"asset","source_field":"body","producer":{"type":"generator","config":{"provider":"antfly","model":"test-generator"}},"context_sources":{"own":{"document":{"key_from":"/parent"},"fields":["title"]}}}]}
    ;
    var shards = [_]staging.SourceArtifact{.{
        .target_group_id = 21,
        .source_namespace = .{ .table_id = 11, .shard_id = 10, .range_id = 10 },
        .format = .portable,
        .snapshot_path = "table.afb",
        .artifact_size_bytes = 12,
        .artifact_sha256 = @splat(4),
    }};
    targets[1].source_artifacts = &shards;
    targets[1].table.indexes_json = local;
    try std.testing.expect(!try hasSingleTableCohortLineage(a, plan));
    plan.targets = targets[1..];
    try std.testing.expect(try hasSingleTableCohortLineage(a, plan));
    targets[1].table.indexes_json = "{}";
    try std.testing.expect(!try hasSingleTableCohortLineage(a, plan));
    targets[1].table.indexes_json = local;
    shards[0].format = .native;
    try std.testing.expect(!try hasSingleTableCohortLineage(a, plan));
}

test "restore staging driver retains migration pair without source coverage" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var manifest: backup.TableBackupManifest = .{ .format = .native, .backup_id = "daily", .table_name = "docs", .description = "", .schema_json = "{\"version\":2}", .read_schema_json = "{\"version\":0}", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &.{.{ .group_id = 301, .start_key = "", .snapshot_path = "daily/301" }} };
    const id = try staging.idForAttempt(7, 1);
    const selected = try buildPlan(a, id, @splat(3), &.{.{ .source_table_id = 9, .manifest = &manifest }}, &.{}, &.{}, "fail_if_exists", .standalone);
    try std.testing.expectEqualStrings(manifest.read_schema_json, selected.plan.?.targets[0].table.read_schema_json);
    try std.testing.expectError(error.InvalidRestoreMigrationState, buildPlan(a, id, @splat(3), &.{.{ .source_table_id = 9, .manifest = &manifest }}, &.{}, &.{}, "fail_if_exists", .distributed));
    const before = try selected.plan.?.digest(a);
    manifest.read_schema_json = "{\"version\":1}";
    const changed = try buildPlan(a, id, @splat(3), &.{.{ .source_table_id = 9, .manifest = &manifest }}, &.{}, &.{}, "fail_if_exists", .standalone);
    try std.testing.expect(!std.mem.eql(u8, &before, &try changed.plan.?.digest(a)));
    manifest.read_schema_json = manifest.schema_json;
    try std.testing.expectError(error.InvalidRestoreMigrationState, buildPlan(a, id, @splat(3), &.{.{ .source_table_id = 9, .manifest = &manifest }}, &.{}, &.{}, "fail_if_exists", .standalone));
}

test "restore staging cohort proof binds every source identity and durable seal" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const cohort = @import("antfly_local_sources").metadata_backup_cohort;
    const fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence = .{ .transition_id = 7, .attempt = 1, .owner_group_id = 301, .peer_group_id = 301, .role = .backup_snapshot, .namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(1) };
    const owner: cohort.Owner = .{ .table_name = "docs", .range_start = "", .range_end = "", .fence = fence, .artifact_id = "artifact", .capture_node_id = 44 };
    const receipt: cohort.SealReceipt = .{ .source_node_id = 44, .handle = .{ .fence = fence, .digest = @splat(2) } };
    var proof: cohort.Job = .{ .id = 7, .revision = 9, .attempt_id = "attempt", .backup_id = "daily", .location = "s3://archive/daily", .connection = "archive", .tables = &.{.{ .table_id = 9, .name = "docs", .definition = @splat(1), .manifest_definition = cohort.manifestDefinition("docs", "", "{}", "", "{}", "[]") }}, .state = .{ .phase = .publishing, .metadata_digest = @splat(3), .owners = &.{owner} }, .seals = &.{receipt} };
    var manifest: backup.TableBackupManifest = .{ .format = .native, .backup_id = "daily-docs", .table_name = "docs", .table_id = 9, .description = "", .schema_json = "{}", .read_schema_json = "", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &.{.{ .group_id = 301, .start_key = "", .snapshot_path = "artifact/301", .artifact_size_bytes = 19, .artifact_sha256 = z17RepeatString("ab", 32) }} };
    const source = try cohortSource(a, proof, &manifest);
    try std.testing.expect(source.namespaces[0].eql(fence.namespace));
    const selected = try buildPlan(a, try staging.idForAttempt(11, 1), @splat(9), &.{source}, &.{}, &.{}, "fail_if_exists", .distributed);
    try std.testing.expectEqual(receipt.handle.digest, selected.plan.?.targets[0].source_artifacts[0].cohort_seal.?.digest);
    manifest.format = .portable;
    try std.testing.expectError(error.BackupIntegrityFailure, cohortSource(a, proof, &manifest));
    proof.artifact_format = .portable;
    const missing_admissions = try cohortSource(a, proof, &manifest);
    try std.testing.expectError(error.RestoreSourceProofMissing, buildPlan(a, try staging.idForAttempt(11, 1), @splat(9), &.{missing_admissions}, &.{}, &.{}, "fail_if_exists", .distributed));
    const portable_shards = try a.dupe(@typeInfo(@TypeOf(manifest.shards)).pointer.child, manifest.shards);
    portable_shards[0].accepted_generation_summary_digest = try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(fence.namespace, &.{});
    manifest.shards = portable_shards;
    const portable_source = try cohortSource(a, proof, &manifest);
    const portable_selected = try buildPlan(a, try staging.idForAttempt(11, 1), @splat(9), &.{portable_source}, &.{}, &.{}, "fail_if_exists", .distributed);
    try std.testing.expectEqual(.portable, portable_selected.plan.?.targets[0].source_artifacts[0].format);
    proof.seals = &.{};
    try std.testing.expectError(error.BackupIntegrityFailure, cohortSource(a, proof, &manifest));
    proof.seals = &.{receipt};
    manifest.table_id = 10;
    try std.testing.expectError(error.BackupIntegrityFailure, cohortSource(a, proof, &manifest));
    manifest.table_id = 9;
    manifest.schema_json = "{\"version\":2}";
    try std.testing.expectError(error.BackupIntegrityFailure, cohortSource(a, proof, &manifest));
    manifest.schema_json = "{}";
    var wrong = receipt;
    wrong.handle.fence.admission_epoch += 1;
    proof.seals = &.{wrong};
    try std.testing.expectError(error.BackupIntegrityFailure, cohortSource(a, proof, &manifest));
}

test "restore staging partial selection is dependency closed across both schema generations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var parent: backup.TableBackupManifest = .{ .format = .portable, .backup_id = "daily-parent", .table_name = "parent", .description = "", .schema_json = "{}", .read_schema_json = "", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &.{} };
    var child = parent;
    child.table_name = "child";
    child.schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parent","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const parents = SourceTable{ .source_table_id = 1, .manifest = &parent };
    const children = SourceTable{ .source_table_id = 2, .manifest = &child };
    // The full cluster may contain unrelated tables: only outgoing closure
    // matters when publishing fresh identities in the selected subset.
    try validateSelection(a, &.{parents});
    try validateSelection(a, &.{ parents, children });
    try std.testing.expectError(error.RestoreDependencyMissing, validateSelection(a, &.{children}));
    child.read_schema_json = child.schema_json;
    child.schema_json = "{}";
    try std.testing.expectError(error.RestoreDependencyMissing, validateSelection(a, &.{children}));
    try validateSelection(a, &.{ parents, children });
    try std.testing.expectError(error.DuplicateTableName, validateSelection(a, &.{ parents, parents }));
}

fn z17RepeatString(comptime bytes: []const u8, comptime repetitions: usize) *const [bytes.len * repetitions:0]u8 {
    const result = comptime blk: {
        @setEvalBranchQuota(@intCast(@min(std.math.maxInt(u32), 100000 +| (repetitions *| 16))));
        var repeated: [bytes.len * repetitions:0]u8 = undefined;
        for (0..repetitions) |i| @memcpy(repeated[i * bytes.len ..][0..bytes.len], bytes);
        repeated[bytes.len * repetitions] = 0;
        break :blk repeated;
    };
    return &result;
}

fn sourceSchemaDigest(json: []const u8) [32]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(json, &digest, .{});
    return digest;
}

test "restore staging driver shares stable identities and existing destination modes for UNLOGGED schema only restore" {
    var arena: std.heap.ArenaAllocator = .init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const manifest: backup.TableBackupManifest = .{ .format_version = 3, .format = .native, .content_policy = .schema_only, .persistence_kind = .unlogged, .backup_id = "daily", .table_name = "scratch", .table_id = 9, .description = "", .schema_json = "{}", .read_schema_json = "", .indexes_json = "{}", .replication_sources_json = "[]", .shards = &.{.{ .group_id = 301, .start_key = "", .snapshot_path = "" }} };
    var source = try repositorySource(a, &manifest);
    const descriptor: @import("antfly_local_sources").system_catalog_domain.RelationPersistence.Descriptor = .{ .kind = .unlogged, .owner_node_id = 1, .owner_store_id = 2, .generation_instance = @splat(3), .data_generation = 1 };
    source.native_descriptor = descriptor;
    source.catalog_binding = .{ .id = 0, .kind = .table, .parent_id = 2, .name = "scratch", .storage_name = "scratch" };
    const selected = try buildPlan(a, @splat(1), @splat(2), &.{source}, &.{}, &.{}, "fail_if_exists", .distributed);
    const target = selected.plan.?.targets[0];
    try std.testing.expect(target.empty_generation);
    try std.testing.expect(!target.table.requires_statement_timeline);
    try std.testing.expect(descriptor.eql(target.table.sql_persistence.?));
    try std.testing.expectEqual(@as(usize, 0), target.source_artifacts.len);
    try std.testing.expect(target.native_reset == null);
    try std.testing.expectEqual(@as(u64, 9), target.schema_only_snapshot.?.source_table_id);
    const scope = try staging.ownerScope(a, selected.plan.?, try selected.plan.?.digest(a), target, target.ranges[0]);
    try std.testing.expectEqual(@as(u64, 0), scope.source_namespace.table_id);
    try std.testing.expect(scope.native_empty_origin.? == .schema_only_snapshot);
    const old: metadata.TableRecord = .{ .table_id = 19, .name = "scratch", .schema_json = "{}", .indexes_json = "{\"links\":{\"type\":\"graph\",\"_index_incarnation\":17,\"edge_types\":[{\"name\":\"knows\"}]}}" };
    const old_ranges = [_]metadata.RangeRecord{.{ .table_id = 19, .group_id = 401, .range_id = 401, .start_key = "", .end_key = null }};
    var before: metadata.TableRecord = .{ .table_id = old.table_id, .name = old.name, .schema_json = "{}", .desired_replica_count = 1, .sql_persistence = descriptor };
    before.sql_persistence.?.data_generation = 6;
    before.sql_persistence.?.generation_instance = @splat(7);
    source.catalog_binding.?.id = before.table_id;
    source.catalog_binding.?.sql_relation_id = 21;
    source.catalog_binding.?.sql_owner = .bootstrap;
    source.destination_relation_oid = 22;
    // The single-table adapter's internal mode is not a cluster grant.
    try std.testing.expectError(error.TableAlreadyExists, buildPlan(a, @splat(1), @splat(2), &.{source}, &.{before}, &old_ranges, "overwrite", .distributed));
    source.schema_only_overwrite = true;
    try std.testing.expectError(error.TableAlreadyExists, buildPlan(a, @splat(1), @splat(2), &.{source}, &.{before}, &old_ranges, "fail_if_exists", .distributed));
    const skipped = try buildPlan(a, @splat(1), @splat(2), &.{source}, &.{before}, &old_ranges, "skip_if_exists", .distributed);
    try std.testing.expect(skipped.plan == null and skipped.skipped.len == 1);
    try std.testing.expectError(error.InvalidRestoreStaging, buildPlan(a, @splat(1), @splat(2), &.{source}, &.{old}, &old_ranges, "overwrite", .distributed));
    var temporary = before;
    temporary.sql_persistence.?.kind = .temporary;
    temporary.sql_persistence.?.owner = .{ .connection_id = @splat(8), .wire_epoch = @splat(1), .execution_instance = @splat(9), .connection_generation = 1, .principal_digest = @splat(2) };
    try temporary.sql_persistence.?.validate();
    try std.testing.expectError(error.InvalidRestoreStaging, buildPlan(a, @splat(1), @splat(2), &.{source}, &.{temporary}, &old_ranges, "overwrite", .distributed));
    var exhausted = before;
    exhausted.sql_persistence.?.data_generation = std.math.maxInt(u64);
    try std.testing.expectError(error.InvalidRestoreStaging, buildPlan(a, @splat(1), @splat(2), &.{source}, &.{exhausted}, &old_ranges, "overwrite", .distributed));
    var stale = source;
    stale.catalog_binding.?.id += 1;
    try std.testing.expectError(error.InvalidRestoreStaging, buildPlan(a, @splat(1), @splat(2), &.{stale}, &.{before}, &old_ranges, "overwrite", .distributed));
    stale = source;
    stale.destination_relation_oid = source.catalog_binding.?.sql_relation_id;
    try std.testing.expectError(error.InvalidRestoreStaging, buildPlan(a, @splat(1), @splat(2), &.{stale}, &.{before}, &old_ranges, "overwrite", .distributed));
    var replacement = (try buildPlan(a, @splat(1), @splat(2), &.{source}, &.{before}, &old_ranges, "overwrite", .distributed)).plan.?;
    var targets = try a.dupe(staging.Target, replacement.targets);
    const fence: @import("antfly_local_sources").storage_db_relational_integrity_topology.Fence = .{ .transition_id = std.mem.readInt(u64, (@as([16]u8, @splat(1)))[0..8], .little), .attempt = std.mem.readInt(u64, (@as([16]u8, @splat(1)))[8..16], .little), .admission_epoch = 1, .owner_group_id = 401, .peer_group_id = 401, .role = .rewrite_source, .namespace = .{ .table_id = 19, .shard_id = 401, .range_id = 401 }, .catalog_digest = @splat(4) };
    targets[0].replace.?.fences = &.{fence};
    replacement.targets = targets;
    try replacement.validate(a);
    try std.testing.expectEqual(@as(u64, 9), targets[0].source_table_id);
    try std.testing.expectEqual(@as(u64, 19), targets[0].replace.?.table.table_id);
    var expected = descriptor;
    expected.data_generation = 7;
    try std.testing.expect(expected.eql(targets[0].table.sql_persistence.?));
    try std.testing.expectEqual(@as(u64, 22), targets[0].catalog_binding.?.effectiveLogicalRelationId());
    try std.testing.expectEqualDeep(source.catalog_binding.?.sql_owner, targets[0].catalog_binding.?.sql_owner);
    try std.testing.expect(!staging.preservesLogicalRelationId(replacement, targets[0]));
    const command: staging.Command = .{ .id = replacement.id, .action = .reserve, .plan = replacement };
    var submitted = try staging.parseSubmission(a, try std.json.Stringify.valueAlloc(a, command, .{}));
    defer submitted.deinit();
    targets[0].table.sql_persistence.?.data_generation = 1;
    try std.testing.expectError(error.InvalidRestoreStaging, staging.parseSubmission(a, try std.json.Stringify.valueAlloc(a, command, .{})));

    // Ordered decoding can still recover a pre-existing graph retirement
    // fence, even though a new cross-kind overwrite is inadmissible.
    targets[0].replace.?.table = old;
    targets[0].graph_retirement_digest = try staging.graphRetirementDigest(a, old.table_id, targets[0].table.table_id, old.indexes_json);
    const prior = try std.json.Stringify.valueAlloc(a, command, .{});
    var decoded = try staging.parseCommand(a, prior);
    defer decoded.deinit();
    try std.testing.expectError(error.InvalidRestoreStaging, staging.parseSubmission(a, prior));
    try std.testing.expect((try staging.graphSealScopeForOldRange(a, replacement, try replacement.digest(a), targets[0], old_ranges[0])) != null);
    const replacement_scope = try staging.ownerScope(a, replacement, try replacement.digest(a), targets[0], targets[0].ranges[0]);
    try std.testing.expectEqual(@as(u64, 0), replacement_scope.source_namespace.table_id);
    try std.testing.expect(replacement_scope.graph_retirement_digest == null);
}
