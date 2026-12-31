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

//! Shared document/relational restore reservations. Staging descriptors never inhabit ordinary
//! table/range namespaces. A fixed-size owner receipt proves completion under
//! the immutable target plan; publication is one metadata-store transaction.
const std = @import("std");
const stable_sort = @import("antfly_local_sources").common_stable_sort;
const record_reader = @import("antfly-json").records;
const records = @import("antfly_local_sources").common_topology_records;
const tables = @import("table_manager.zig");
pub const Id = [16]u8;
/// The existing restore job/attempt owns this private metadata reservation.
/// There is no independent scheduler or user-visible restore job here.
pub fn idForAttempt(job_id: u64, attempt_id: u64) !Id {
    if (job_id == 0 or attempt_id == 0) return error.InvalidRestoreStaging;
    var id: Id = undefined;
    std.mem.writeInt(u64, id[0..8], job_id, .little);
    std.mem.writeInt(u64, id[8..16], attempt_id, .little);
    return id;
}
pub const Digest = [32]u8;
pub const max_encoded_bytes = 32 * 1024 * 1024;
pub const max_active_attempts = 8;

/// Graph declarations must be recognized at the durable-plan boundary, not
/// inferred from the first index or from the old owner's mutable runtime.
pub fn hasGraphIndex(alloc: std.mem.Allocator, indexes_json: []const u8) !bool {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidRestoreStaging;
    for (parsed.value.object.values()) |declaration| {
        if (declaration != .object) return error.InvalidRestoreStaging;
        const kind = declaration.object.get("type") orelse return error.InvalidRestoreStaging;
        if (kind != .string) return error.InvalidRestoreStaging;
        if (std.mem.eql(u8, kind.string, "graph")) return true;
    }
    return false;
}

/// Owner-comparable semantic graph declaration digest. Graph plans are new in
/// this feature and have no legacy raw-JSON digest compatibility mode.
pub fn graphRetirementDigest(alloc: std.mem.Allocator, source_table_id: u64, target_table_id: u64, indexes_json: []const u8) !?Digest {
    const config_digest = (try @import("antfly_local_sources").storage_db_graph_retirement_config.fromMetadata(alloc, indexes_json)) orelse return null;
    return @import("antfly_local_sources").storage_db_graph_retirement_config.retirementDigest(source_table_id, target_table_id, config_digest);
}

test "graph retirement digest matches production index config extraction for explicit and legacy incarnations" {
    const alloc = std.testing.allocator;
    const graph_config = @import("antfly_local_sources").storage_db_graph_retirement_config;
    const table_index_config = @import("antfly_local_sources").api_table_index_config;
    for ([_][]const u8{
        "{\"links\":{\"type\":\"graph\",\"_index_incarnation\":17,\"edge_types\":[{\"name\":\"knows\"}],\"settings\":{\"b\":2,\"a\":1}}}",
        "{\"links\":{\"type\":\"graph\",\"edge_types\":[{\"name\":\"knows\"}],\"settings\":{\"b\":2,\"a\":1}}}",
    }) |indexes_json| {
        var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
        defer parsed.deinit();
        const raw = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(parsed.value.object.get("links").?, .{})});
        defer alloc.free(raw);
        var loaded = try table_index_config.parseIndexConfig(alloc, "links", raw);
        defer loaded.deinit(alloc);
        try std.testing.expectEqualDeep((try graph_config.fromMetadata(alloc, indexes_json)).?, (try graph_config.fromLoaded(alloc, &.{loaded})).?);
        try std.testing.expectEqualDeep((try graphRetirementDigest(alloc, 100, 200, indexes_json)).?, graph_config.retirementDigest(100, 200, (try graph_config.fromLoaded(alloc, &.{loaded})).?));
    }
}
pub const ProvisioningProjection = @import("restore_provisioning_contract.zig").ProvisioningProjection;

/// Only plans carrying the new range witness need the v2 data reader. Empty
/// witnesses preserve both the historical plan digest and v1 placement.
pub fn admissionReaderGroups(alloc: std.mem.Allocator, projection: ProvisioningProjection) ![]u64 {
    var groups: std.ArrayList(u64) = .empty;
    errdefer groups.deinit(alloc);
    for (projection.jobs_json) |bytes| {
        const job = try record_reader.parseFromSlice(Job, alloc, bytes, .{});
        defer job.deinit();
        var required = false;
        for (job.value.plan.targets) |target| {
            for (target.ranges) |range| required = required or !std.mem.allEqual(u8, &range.restore_admission_fingerprint, 0);
            if (target.replace) |old| for (old.ranges) |range| {
                required = required or !std.mem.allEqual(u8, &range.restore_admission_fingerprint, 0);
            };
        }
        for (job.value.plan.external_fk_parents) |parent| for (parent.ranges) |range| {
            required = required or !std.mem.allEqual(u8, &range.restore_admission_fingerprint, 0);
        };
        if (required) for (job.value.plan.targets) |target| for (target.ranges) |range| try groups.append(alloc, range.group_id);
    }
    return groups.toOwnedSlice(alloc);
}

pub const ProvisioningRequest = struct { node_id: u64 };

pub fn scopeProvisioningForNode(alloc: std.mem.Allocator, projection: ProvisioningProjection, node_id: u64, placements: []const @import("../raft/reconciler.zig").PlacementIntent) !ProvisioningProjection {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var assigned: std.AutoHashMapUnmanaged(u64, void) = .empty;
    for (placements) |placement| if (placement.record.local_node_id == node_id) try assigned.put(a, placement.record.group_id, {});
    var hidden_groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
    var owned_tables: std.AutoHashMapUnmanaged(u64, void) = .empty;
    var jobs = std.ArrayListUnmanaged([]const u8).empty;
    var initial_fk_owners = std.ArrayListUnmanaged(ProvisioningProjection.InitialFkOwner).empty;
    var selected_tables = std.ArrayListUnmanaged(records.TableRecord).empty;
    var selected_ranges = std.ArrayListUnmanaged(records.RangeRecord).empty;
    errdefer {
        for (jobs.items) |job| alloc.free(job);
        jobs.deinit(alloc);
        initial_fk_owners.deinit(alloc);
        for (selected_tables.items) |table| tables.freeTable(alloc, table);
        selected_tables.deinit(alloc);
        for (selected_ranges.items) |range| tables.freeRange(alloc, range);
        selected_ranges.deinit(alloc);
    }
    if (projection.jobs_json.len > max_active_attempts) return error.InvalidRestoreStaging;
    for (projection.jobs_json) |bytes| {
        const parsed = try record_reader.parseFromSlice(Job, a, bytes, .{});
        var owned = false;
        for (parsed.value.plan.targets) |target| {
            for (target.ranges) |range| {
                try hidden_groups.put(a, range.group_id, {});
                if (assigned.contains(range.group_id)) {
                    owned = true;
                    try owned_tables.put(a, target.table.table_id, {});
                }
            }
        }
        if (owned) {
            try jobs.ensureUnusedCapacity(alloc, 1);
            jobs.appendAssumeCapacity(try alloc.dupe(u8, bytes));
        }
    }
    for (projection.initial_fk_owners) |owner| {
        if (owner.child_group_id == 0 or owner.child_table_id == 0 or
            owner.namespace.table_id != owner.child_table_id) return error.InvalidGenerationPublication;
        try hidden_groups.put(a, owner.child_group_id, {});
        if (assigned.contains(owner.child_group_id)) {
            try owned_tables.put(a, owner.child_table_id, {});
            try initial_fk_owners.append(alloc, owner);
        }
    }
    for (projection.tables) |table| if (owned_tables.contains(table.table_id)) {
        try selected_tables.ensureUnusedCapacity(alloc, 1);
        selected_tables.appendAssumeCapacity(try tables.cloneTable(alloc, table));
    };
    for (projection.ranges) |range| if (hidden_groups.contains(range.group_id) and assigned.contains(range.group_id)) {
        try selected_ranges.ensureUnusedCapacity(alloc, 1);
        selected_ranges.appendAssumeCapacity(try tables.cloneRange(alloc, range));
    };
    const owned_table_slice = try selected_tables.toOwnedSlice(alloc);
    errdefer {
        for (owned_table_slice) |table| tables.freeTable(alloc, table);
        alloc.free(owned_table_slice);
    }
    const owned_range_slice = try selected_ranges.toOwnedSlice(alloc);
    errdefer {
        for (owned_range_slice) |range| tables.freeRange(alloc, range);
        alloc.free(owned_range_slice);
    }
    return .{ .tables = owned_table_slice, .ranges = owned_range_slice, .jobs_json = try jobs.toOwnedSlice(alloc), .initial_fk_owners = try initial_fk_owners.toOwnedSlice(alloc) };
}
pub const ProvisioningSnapshot = struct {
    node_id: u64,
    metadata_group_id: u64,
    metadata_incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,
    metadata_epoch: u64,
    catalog: ProvisioningProjection,
    pub fn jsonStringify(self: ProvisioningSnapshot, stream: anytype) @TypeOf(stream.*).Error!void {
        try stream.beginObject();
        try stream.objectField("node_id");
        try stream.write(self.node_id);
        try stream.objectField("metadata_group_id");
        try stream.write(self.metadata_group_id);
        try stream.objectField("metadata_incarnation");
        try stream.write(self.metadata_incarnation);
        try stream.objectField("metadata_epoch");
        try stream.write(self.metadata_epoch);
        try stream.objectField("catalog");
        try stream.write(self.catalog);
        try stream.endObject();
    }
};
/// `activating` is a durable, irreversible publication decision. The old
/// child owners are fenced and the new child owners remain hidden while each
/// external parent activates its generation tombstone. Cancellation after
/// this point would revive old children without their inverse references.
pub const State = enum {
    importing,
    validating,
    cutover,
    activating,
    published,
    canceling,
    canceled,
    preparing_sources,

    /// Cancellation requires a durable owner receipt for every planned shard.
    /// A shard without placement still needs a private owner to write it.
    pub fn allowsInitialRestorePlacement(self: State) bool {
        return self == .importing or self == .canceling;
    }
};
pub const SourceArtifact = @import("restore_provisioning_contract.zig").SourceArtifact;
pub const SourceRangeGenerationAdmissions = struct {
    target_group_id: u64,
    source_namespace: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace,
    entries: []const @import("antfly_local_sources").storage_portable_backup.SourceGenerationAdmissionSummaryEntry,
    digest: Digest,
    /// Derived once from the complete selected cohort and authenticated by
    /// the immutable Plan digest. Worker ticks borrow these canonical values.
    mappings: []const @import("antfly_local_sources").storage_db_restore_staging_contract.GenerationAdmissionMapping = &.{},
};
/// Exact old-owner state observed before an empty-generation rewrite is
/// admitted. The source owner later fences and seals this same state; only
/// active, dependency-closed scopes are remapped into the fresh parent.
/// Null scopes and historical retirement tombstones stay on the fenced old
/// physical owner, but their digests remain part of the publication proof.
pub const GenerationHandoffRange = struct {
    source_group_id: u64,
    target_group_id: u64,
    source_namespace: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace,
    admissions: []const @import("antfly_local_sources").storage_portable_backup.SourceGenerationAdmissionSummaryEntry,
    admissions_digest: Digest,
    retired_digest: Digest,
    retired_count: u64,
    mappings: []const @import("antfly_local_sources").storage_db_restore_staging_contract.GenerationAdmissionMapping = &.{},
};
pub const MaterializedView = struct {
    id: u64,
    definition: @import("antfly_local_sources").sql_view_definition.Definition,
    populated: bool,
    refresh_identity: ?@import("../system_catalog/views.zig").Identity = null,
    pub fn nativeJsonSkipField(self: MaterializedView, comptime field: []const u8) bool {
        return std.mem.eql(u8, field, "refresh_identity") and self.refresh_identity == null;
    }
    pub fn jsonStringify(self: MaterializedView, writer: anytype) !void {
        try writer.beginObject();
        inline for (@typeInfo(MaterializedView).@"struct".field_names) |field| {
            if (!std.mem.eql(u8, field, "refresh_identity") or self.refresh_identity != null) {
                try writer.objectField(field);
                try writer.write(@field(self, field));
            }
        }
        try writer.endObject();
    }
};

/// Authenticated definition/attribute provenance for a fresh physical generation.
/// This contains identities only; import, recovery and replay never execute VM
/// code or adopt a routine by its display name.
pub const TriggerHandoff = struct {
    source_schema_json: []const u8,
    source_columns: @import("antfly_local_sources").system_catalog_column_identities.State,
    destination_incarnation: [16]u8,
    routines: []const @import("antfly_local_sources").sql_catalog.trigger_restore.RoutineMove = &.{},
};

pub const Target = struct {
    /// Document CREATE and restore share the same visibility boundary.
    /// System catalog relation IDs exist for both document and SQL tables.
    pub fn documentTimeline(self: *const Target, schema: *const @import("antfly_local_sources").schema_mod.ParsedTableSchema) !bool {
        if (!tables.usesDocumentTimeline(self.table, schema)) return false;
        if (!self.table.eligibleForFreshTimeline()) return error.InvalidRestoreMigrationState;
        return true;
    }

    // Standalone targets (for example sequence preparation) historically
    // used the default JSON encoding. Preserve it when no new field is set.
    pub fn jsonStringify(self: Target, writer: anytype) @TypeOf(writer.*).Error!void {
        try writer.beginObject();
        inline for (@typeInfo(Target).@"struct".field_names) |name| {
            if (!std.mem.eql(u8, name, "native_drop_settlement") or self.native_drop_settlement != null) {
                try writer.objectField(name);
                try writer.write(@field(self, name));
            }
        }
        try writer.endObject();
    }

    pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
        return (std.mem.eql(u8, name, "trigger_handoff") and self.trigger_handoff == null) or
            (std.mem.eql(u8, name, "attribute_renames") and self.attribute_renames.len == 0) or
            (std.mem.eql(u8, name, "sequence_handoffs") and self.sequence_handoffs.len == 0) or
            (std.mem.eql(u8, name, "empty_generation") and !self.empty_generation) or
            (std.mem.eql(u8, name, "native_reset") and self.native_reset == null) or
            (std.mem.eql(u8, name, "native_drop_settlement") and self.native_drop_settlement == null) or
            (std.mem.eql(u8, name, "schema_only_snapshot") and self.schema_only_snapshot == null) or
            (std.mem.eql(u8, name, "native_loss_generations") and self.native_loss_generations.len == 0) or
            (std.mem.eql(u8, name, "frozen_population") and self.frozen_population == null) or
            (std.mem.eql(u8, name, "population") and self.population == null) or
            (std.mem.eql(u8, name, "materialized_view") and self.materialized_view == null) or
            (std.mem.eql(u8, name, "creation_guard") and self.creation_guard == null) or
            (std.mem.eql(u8, name, "graph_retirement_digest") and self.graph_retirement_digest == null) or
            (std.mem.eql(u8, name, "source_table_name") and self.source_table_name.len == 0) or
            (std.mem.eql(u8, name, "target_schema_digest") and self.target_schema_digest == null) or
            (std.mem.eql(u8, name, "generation_handoffs") and self.generation_handoffs.len == 0) or
            (std.mem.eql(u8, name, "source_generation_admissions") and self.source_generation_admissions.len == 0);
    }
    trigger_handoff: ?TriggerHandoff = null,
    creation_guard: ?@import("relation_create.zig").Guard = null,
    source_table_id: u64,
    source_table_name: []const u8 = "",
    target_schema_digest: ?Digest = null,
    empty_generation: bool = false,
    native_reset: ?@import("sql/relation_lifecycle/recovery.zig").Guard = null,
    /// Signed loss of a whole-table retirement in progress. Only an empty
    /// UNLOGGED successor can start a fresh fencing job under this authority.
    native_drop_settlement: ?Digest = null,
    schema_only_snapshot: ?@FieldType(@import("antfly_local_sources").storage_db_native_empty_origin.Origin, "schema_only_snapshot") = null,
    native_loss_generations: []const NativeLossGeneration = &.{},
    population: ?@import("antfly_local_sources").storage_db_relational_population_contract.Capture = null,
    frozen_population: ?struct {
        schema_json: []const u8,
        capture: @import("antfly_local_sources").storage_db_relational_population_contract.Capture,
    } = null,
    /// The definition and backing rows publish in one catalog transaction.
    materialized_view: ?MaterializedView = null,
    sequence_handoffs: []const @import("column_sequence_handoff.zig").Move = &.{},
    attribute_renames: []const @import("antfly_local_sources").system_catalog_column_identities.Rename = &.{},
    /// Binds graph artifact retirement to the exact old/new physical table
    /// incarnations and unchanged index declarations. Old edge/metric stores
    /// remain with the fenced old groups; fresh groups must prove pristine
    /// graph stores before acknowledging the hidden owner reservation.
    graph_retirement_digest: ?Digest = null,
    table: records.TableRecord,
    /// Logical publication is part of the same transaction as the new owner
    /// generation. The namespace ID is pinned, not reinterpreted by name.
    catalog_binding: ?@import("antfly_local_sources").system_catalog_domain.Resource = null,
    ranges: []const records.RangeRecord,
    /// Native owner reservations bind these authenticated source identities
    /// before accepting an import RPC. No full-plan transfer per row page.
    source_artifacts: []const SourceArtifact = &.{},
    /// Source-parent proof only. Never copy an archived accepted scope into a
    /// target owner: child IDs and FK generations change with incarnation.
    source_generation_admissions: []const SourceRangeGenerationAdmissions = &.{},
    /// Every old physical range of a live or empty-generation rewrite has an exact
    /// namespace-bound accepted-scope and retirement summary, even if both
    /// sets are empty. Targets install only freshly derived surviving scopes.
    generation_handoffs: []const GenerationHandoffRange = &.{},
    /// Explicitly distinct from restoration of the authenticated source
    /// definition. It must be serviced by the snapshot+retained-tail rewrite
    /// driver, never by the preservation-only backup restore worker.
    rewrite: ?@import("antfly_local_sources").storage_db_relational_rewrite_contract.Intent = null,
    /// Allocated before any source pin is admitted. Source artifact receipts
    /// may fill cuts/checksums later, but never choose a different owner scope.
    rewrite_sources: []const @import("antfly_local_sources").storage_db_online_source_contract.Scope = &.{},
    /// Explicit overwrite pins the exact old generation, which remains live
    /// until all new targets validate and the old-owner cutover fence drains.
    replace: ?struct {
        table: records.TableRecord,
        ranges: []const records.RangeRecord,
        /// Planned before reservation, so a cancellation can tombstone even
        /// a cutover fence whose begin acknowledgement was lost.
        fences: []const @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence = &.{},
    } = null,
};
/// An untouched FK parent participates in an empty-generation cutover only to
/// retire inverse references to the selected old child generations. Its rows
/// and logical table identity remain unchanged.
pub const ExternalFkParent = struct {
    table: records.TableRecord,
    ranges: []const records.RangeRecord,
    fences: []const @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence,
    foreign_keys: []const struct {
        child_table_id: u64,
        child_table_name: []const u8,
        constraint_name: []const u8,
        generation: @import("antfly_local_sources").storage_db_relational_integrity_contract.Generation,
        /// Exact fresh child generation installed by the replacement table
        /// incarnation. Parent owners accept it before child publication.
        next_generation: @import("antfly_local_sources").storage_db_relational_integrity_contract.Generation,
    },
};

pub fn plannedForeignGeneration(alloc: std.mem.Allocator, child: Target, name: []const u8) !@import("antfly_local_sources").storage_db_relational_integrity_contract.Generation {
    return foreignGenerationForTableId(alloc, child, child.table.table_id, name);
}

fn retainsForeignKey(alloc: std.mem.Allocator, child: Target, name: []const u8, parent: []const u8) !bool {
    var parsed = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, child.table.schema_json);
    defer parsed.deinit(alloc);
    if (parsed.foreign_keys) |fks| for (fks.value) |fk| {
        if (std.mem.eql(u8, fk.name, name) and std.mem.eql(u8, fk.parent_table, parent)) return true;
    };
    return false;
}

fn foreignGenerationForTableId(alloc: std.mem.Allocator, child: Target, table_id: u64, name: []const u8) !@import("antfly_local_sources").storage_db_relational_integrity_contract.Generation {
    const schema_api = @import("antfly_local_sources").schema_mod;
    const native = @import("antfly_local_sources").storage_schema;
    const declarations = @import("antfly_local_sources").schema_relational_declarations;
    const catalog = @import("antfly_local_sources").storage_db_relational_integrity_catalog;
    const source_schema = if (child.rewrite != null and table_id == child.source_table_id) (child.replace orelse return error.InvalidRestoreStaging).table.schema_json else child.table.schema_json;
    var parsed = try schema_api.parseValidatedTableSchema(alloc, source_schema);
    defer parsed.deinit(alloc);
    const runtime = try schema_api.deriveRuntimeTableSchema(alloc, parsed);
    defer native.freeSchema(alloc, runtime);
    const serialized = try native.serializeSchema(alloc, runtime);
    defer alloc.free(serialized);
    var schema_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(serialized, &schema_digest, .{});
    const definitions = try declarations.definitionFingerprints(alloc, parsed, runtime);
    defer declarations.freeDefinitions(alloc, definitions);
    var update = try catalog.prepare(alloc, null, try catalog.incarnationFromTableId(table_id), runtime.version, schema_digest, definitions);
    defer update.deinit();
    return (update.catalog.find(.foreign_key, name) orelse return error.InvalidRestoreStaging).generation;
}

pub fn runtimeSchemaDigestForTable(alloc: std.mem.Allocator, schema_json: []const u8) !Digest {
    const local = @import("antfly_local_sources");
    var prepared = try local.schema_mod.PreparedSchemaDefinition.init(alloc, schema_json);
    defer prepared.deinit(alloc);
    const encoded = try local.storage_schema.serializeSchema(alloc, prepared.runtime_schema);
    defer alloc.free(encoded);
    return @import("antfly_local_sources").storage_db_restore_staging_contract.digest(encoded);
}

/// A build-time projection: expensive schema/catalog derivation occurs once,
/// before the immutable Plan is hashed. Each worker tick then only hashes its
/// compact owner scope and already validated per-range mapping.
/// Absent execution metadata needs no attribute-directory handoff, including
/// ordinary document crash recovery. An empty retained trigger State still
/// needs a handoff because its immutable owner/high-water identity survives.
pub fn needsTriggerHandoff(a: std.mem.Allocator, schema_json: []const u8) !bool {
    if (schema_json.len == 0) return false;
    var root = try std.json.parseFromSlice(std.json.Value, a, schema_json, .{});
    defer root.deinit();
    if (root.value != .object) return error.InvalidRestoreStaging;
    const raw = root.value.object.get("sql_triggers") orelse return false;
    var checked = try @import("antfly_local_sources").schema_mod.table_triggers.parseValue(a, raw);
    defer checked.deinit();
    return true;
}

/// Shared by backup restore, public generation replacement and private crash
/// reset. The caller supplies the actual captured source directory; rebuilding
/// it from old schema ordinals could silently retarget UPDATE OF after churn.
pub fn prepareTargetTriggersAlloc(a: std.mem.Allocator, target: *Target, handoff: TriggerHandoff) !void {
    target.trigger_handoff = handoff;
    target.table.schema_json = try triggerHandoffSchemaAlloc(a, target.table.schema_json, target.*);
}
fn triggerHandoffSchemaAlloc(a: std.mem.Allocator, schema_json: []const u8, target: Target) ![]const u8 {
    if (target.trigger_handoff == null) return schema_json;
    const state = try deriveTargetTriggers(a, target);
    var root = try std.json.parseFromSliceLeaky(std.json.Value, a, schema_json, .{});
    try @import("antfly_local_sources").schema_mod.table_triggers.canonicalize(a, &root, state);
    return std.json.Stringify.valueAlloc(a, root, .{});
}
fn deriveTargetTriggers(a: std.mem.Allocator, target: Target) !@import("antfly_local_sources").sql_catalog.triggers.State {
    const handoff = target.trigger_handoff orelse return error.InvalidRestoreStaging;
    const local = @import("antfly_local_sources");
    if (handoff.source_schema_json.len == 0 or handoff.source_schema_json.len > 4 * local.system_catalog_column_identities.max_encoded_bytes) return error.InvalidRestoreStaging;
    const source_root = try std.json.parseFromSliceLeaky(std.json.Value, a, handoff.source_schema_json, .{});
    if (source_root != .object) return error.InvalidRestoreStaging;
    var original = try local.schema_mod.table_triggers.parseValue(a, source_root.object.get("sql_triggers") orelse return error.InvalidRestoreStaging);
    defer original.deinit();
    if (original.value.table_id != target.source_table_id or handoff.source_columns.table_id != target.source_table_id) return error.InvalidRestoreStaging;
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(handoff.source_schema_json, &digest, .{});
    const header = try record_reader.parseFromSliceLeaky(struct { version: u32 = 0 }, a, handoff.source_schema_json, .{ .ignore_unknown_fields = true });
    if (header.version != handoff.source_columns.epoch.version or !std.mem.eql(u8, &digest, &handoff.source_columns.epoch.digest)) return error.InvalidRestoreStaging;
    var destination = try @import("column_identity_definition.zig").initial(a, target.table);
    defer destination.deinit();
    const moves = try a.alloc(local.sql_catalog.trigger_restore.ColumnMove, target.attribute_renames.len);
    for (target.attribute_renames, moves) |rename, *move| {
        const before = for (handoff.source_columns.columns) |column| {
            if (std.mem.eql(u8, column.name, rename.from)) break column;
        } else return error.InvalidRestoreStaging;
        const after = for (destination.value.columns) |column| {
            if (std.mem.eql(u8, column.name, rename.to)) break column;
        } else return error.InvalidRestoreStaging;
        move.* = .{ .source_id = before.id, .destination_id = after.id };
    }
    return local.sql_catalog.trigger_restore.prepare(a, original.value, handoff.source_columns, .{
        .table_id = target.table.table_id,
        .logical_relation_id = if (target.catalog_binding) |binding| binding.sql_relation_id else if (target.replace != null and target.rewrite != null) canonical: {
            const id = original.value.effectiveLogicalRelationId();
            break :canonical if (id == target.table.table_id) null else id;
        } else null,
        .metadata_incarnation = handoff.destination_incarnation,
        .columns = destination.value,
        .columns_mapping = moves,
        .routines_mapping = handoff.routines,
    });
}
/// Plan validation recomputes the handoff rather than trusting copied private
/// schema bytes. Native table publication separately validates destination
/// incarnation and live routine ABI and atomically maintains reverse edges.
fn validateTargetTriggers(a: std.mem.Allocator, target: Target) !void {
    var actual = try @import("trigger_catalog.zig").schemaState(a, target.table);
    defer if (actual) |*value| value.deinit();
    if (actual == null) {
        if (target.trigger_handoff != null) return error.InvalidRestoreStaging;
        return;
    }
    const expected = try deriveTargetTriggers(a, target);
    const expected_bytes = try expected.encode(a);
    defer a.free(expected_bytes);
    const actual_bytes = try actual.?.value.encode(a);
    defer a.free(actual_bytes);
    if (!std.mem.eql(u8, expected_bytes, actual_bytes)) return error.InvalidRestoreStaging;
}

pub fn prepareTargetProjectionsAlloc(alloc: std.mem.Allocator, targets: []Target) !void {
    const contract = @import("antfly_local_sources").storage_db_restore_staging_contract;
    for (targets) |*target| target.target_schema_digest = try runtimeSchemaDigestForTable(alloc, target.table.schema_json);
    for (targets) |*parent| {
        if (parent.source_generation_admissions.len == 0) continue;
        const proofs = try alloc.alloc(SourceRangeGenerationAdmissions, parent.source_generation_admissions.len);
        for (parent.source_generation_admissions, proofs) |source, *proof| {
            proof.* = source;
            const mappings = try alloc.alloc(contract.GenerationAdmissionMapping, source.entries.len);
            for (source.entries, mappings) |entry, *mapping| {
                const child: Target = for (targets) |candidate| {
                    if (candidate.source_table_id == entry.child_table_id and
                        std.mem.eql(u8, candidate.source_table_name, entry.child_table_name)) break candidate;
                } else return error.RestoreDependencyMissing;
                mapping.* = .{
                    .source_child_table_id = entry.child_table_id,
                    .source_child_table_name = entry.child_table_name,
                    .target_child_table_id = child.table.table_id,
                    .target_child_table_name = child.table.name,
                    .constraint_name = entry.constraint_name,
                    .source_generation = entry.active_generation,
                    .target_generation = if (entry.active_generation != null) try plannedForeignGeneration(alloc, child, entry.constraint_name) else null,
                    .source_scope_digest = entry.source_scope_digest,
                };
            }
            proof.mappings = mappings;
        }
        parent.source_generation_admissions = proofs;
    }
}

/// Build immutable, active-only destination admissions from the complete
/// selected TRUNCATE cohort. The old-owner summary includes null tombstones,
/// but a fresh namespace cannot inherit their old physical identity.
pub fn prepareEmptyGenerationHandoffMappingsAlloc(alloc: std.mem.Allocator, targets: []Target) !void {
    const Mapping = @import("antfly_local_sources").storage_db_restore_staging_contract.GenerationAdmissionMapping;
    for (targets) |*parent| {
        if (parent.generation_handoffs.len == 0) continue;
        const handoffs = try alloc.dupe(GenerationHandoffRange, parent.generation_handoffs);
        for (handoffs) |*handoff| {
            const mappings = try alloc.alloc(Mapping, handoff.admissions.len);
            var index: usize = 0;
            for (handoff.admissions) |entry| {
                const generation = entry.active_generation orelse continue;
                const child: Target = for (targets) |candidate| {
                    if ((candidate.empty_generation or candidate.rewrite != null) and candidate.source_table_id == entry.child_table_id and
                        candidate.replace != null and std.mem.eql(u8, candidate.replace.?.table.name, entry.child_table_name)) break candidate;
                } else return error.RestoreDependencyMissing;
                // The complete old scope remains in the sealed proof. A
                // removed/retargeted FK grants no authority on this fresh
                // parent namespace; surviving declarations get fresh IDs.
                if (!try retainsForeignKey(alloc, child, entry.constraint_name, parent.table.name)) continue;
                mappings[index] = .{
                    .source_child_table_id = entry.child_table_id,
                    .source_child_table_name = entry.child_table_name,
                    .target_child_table_id = child.table.table_id,
                    .target_child_table_name = child.table.name,
                    .constraint_name = entry.constraint_name,
                    .source_generation = generation,
                    .target_generation = try plannedForeignGeneration(alloc, child, entry.constraint_name),
                    .source_scope_digest = entry.source_scope_digest,
                };
                index += 1;
            }
            handoff.mappings = mappings[0..index];
        }
        parent.generation_handoffs = handoffs;
    }
}

/// Only target identities are stored in the immutable plan. Scope/decision
/// digests are derived after Plan.digest, avoiding a plan↔receipt hash cycle.
pub const NativeLossGeneration = struct {
    child_table_id: u64,
    child_table_name: []const u8,
    constraint_name: []const u8,
    generation: @import("antfly_local_sources").storage_db_relational_integrity_contract.Generation,
};

pub fn prepareNativeLossGenerationsAlloc(a: std.mem.Allocator, targets: []Target) !void {
    for (targets) |*parent| {
        if (parent.native_reset == null and parent.schema_only_snapshot == null) continue;
        var generations: std.ArrayList(NativeLossGeneration) = .empty;
        for (targets) |child| {
            var schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(a, child.table.schema_json);
            defer schema.deinit(a);
            if (schema.foreign_keys) |foreign_keys| for (foreign_keys.value) |foreign| {
                if (!std.mem.eql(u8, foreign.parent_table, parent.table.name)) continue;
                if (generations.items.len == 1024) return error.SqlProgramLimitExceeded;
                try generations.append(a, .{
                    .child_table_id = child.table.table_id,
                    .child_table_name = try a.dupe(u8, child.table.name),
                    .constraint_name = try a.dupe(u8, foreign.name),
                    .generation = try plannedForeignGeneration(a, child, foreign.name),
                });
            };
        }
        stable_sort.sort(NativeLossGeneration, generations.items, {}, struct {
            fn less(_: void, left: NativeLossGeneration, right: NativeLossGeneration) bool {
                const order = std.mem.order(u8, left.child_table_name, right.child_table_name);
                return order == .lt or (order == .eq and std.mem.order(u8, left.constraint_name, right.constraint_name) == .lt);
            }
        }.less);
        parent.native_loss_generations = try generations.toOwnedSlice(a);
    }
}

/// Match the generation required by native publication before any hidden
/// allocation. A replicated or temporary table has no UNLOGGED predecessor.
pub fn schemaOnlyDestinationGeneration(existing: ?records.TableRecord) !u64 {
    const table = existing orelse return 1;
    const previous = table.sql_persistence orelse return error.InvalidRestoreStaging;
    previous.validate() catch return error.InvalidRestoreStaging;
    if (previous.kind != .unlogged) return error.InvalidRestoreStaging;
    return std.math.add(u64, previous.data_generation, 1) catch error.InvalidRestoreStaging;
}

/// A schema-only backup authenticates an empty destination independently of
/// any predecessor. Never infer this from empty_generation alone.
pub fn schemaOnlyOriginForTarget(target: Target) !@import("antfly_local_sources").storage_db_native_empty_origin.Origin {
    const snapshot = target.schema_only_snapshot orelse return error.InvalidRestoreStaging;
    const descriptor = target.table.sql_persistence orelse return error.InvalidRestoreStaging;
    if (descriptor.kind != .unlogged or !target.empty_generation or target.native_reset != null or
        target.population != null or target.rewrite != null or target.source_artifacts.len != 0 or
        target.generation_handoffs.len != 0 or target.source_generation_admissions.len != 0 or
        target.ranges.len != 1 or target.source_table_id != snapshot.source_table_id) return error.InvalidRestoreStaging;
    const origin: @import("antfly_local_sources").storage_db_native_empty_origin.Origin = .{ .schema_only_snapshot = snapshot };
    try origin.validate();
    return origin;
}

pub fn nativeEmptyOriginForTarget(plan: Plan, plan_digest: Digest, target: Target) !?@import("antfly_local_sources").storage_db_native_empty_origin.Origin {
    if (target.schema_only_snapshot != null) return try schemaOnlyOriginForTarget(target);
    if (target.native_reset) |guard| {
        var fence: @import("sql/relation_lifecycle/recovery.zig").LossFence = .{ .metadata_group_id = guard.before.metadata_group_id, .metadata_incarnation = guard.before.identity.metadata_incarnation, .plan_id = plan.id, .plan_digest = plan_digest, .source = guard, .revision = 1, .checkpoint_digest = @splat(0) };
        fence.checkpoint_digest = try fence.checkpointDigest();
        return .{ .lost_source = .{ .checkpoint_digest = fence.checkpoint_digest, .source = try @import("antfly_local_sources").common_topology_records.RelationPersistence.PhysicalPin.fromBinding(guard.before.binding) } };
    }
    return null;
}

pub fn nativeEmptyInstallForRangeAlloc(a: std.mem.Allocator, plan: Plan, plan_digest: Digest, target: Target, range: records.RangeRecord) !@import("antfly_local_sources").storage_db_native_empty_generation.Install {
    const origin = (try nativeEmptyOriginForTarget(plan, plan_digest, target)) orelse return error.InvalidRestoreStaging;
    const scope = try ownerScope(a, plan, plan_digest, target, range);
    const transitions = try a.alloc(@import("antfly_local_sources").storage_db_relational_integrity_generation_admission.Transition, target.native_loss_generations.len);
    for (target.native_loss_generations, transitions) |generation, *transition| transition.* = .{
        .child_table_id = generation.child_table_id,
        .child_table_name = generation.child_table_name,
        .constraint_name = generation.constraint_name,
        .expected_generation = null,
        .next_generation = generation.generation,
        .plan_id = plan.id,
        .decision_digest = scope.digest(),
    };
    const command: @import("antfly_local_sources").storage_db_native_empty_generation.Install = .{ .scope = scope.digest(), .origin = origin, .transitions = transitions };
    try command.validate();
    return command;
}

pub fn nativeEmptyInstallForGroupAlloc(a: std.mem.Allocator, plan: Plan, plan_digest: Digest, group: u64) !?@import("antfly_local_sources").storage_db_native_empty_generation.Install {
    for (plan.targets) |target| {
        if (target.native_reset == null and target.schema_only_snapshot == null) continue;
        for (target.ranges) |range| if (range.group_id == group) return try nativeEmptyInstallForRangeAlloc(a, plan, plan_digest, target, range);
    }
    return null;
}

/// Pure event selection shared by frontend capture, sender compatibility and
/// the actual writer. Disabled/nonfiring attachments still require a witness;
/// deciding runtime firing is exclusively the captured VM's job.
pub fn truncateStateRequired(state: @import("antfly_local_sources").sql_catalog.triggers.State) bool {
    for (state.entries) |entry| if (entry.events.truncate) return true;
    return false;
}
pub fn hasTruncateAttachments(a: std.mem.Allocator, schema_json: []const u8) !bool {
    if (schema_json.len == 0) return false;
    if (schema_json.len > max_encoded_bytes) return error.InvalidRestoreStaging;
    const Header = struct { sql_triggers: ?std.json.Value = null };
    var parsed = try record_reader.parseFromSlice(Header, a, schema_json, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    const value = parsed.value.sql_triggers orelse return false;
    var state = try @import("antfly_local_sources").schema_mod.table_triggers.parseValue(a, value);
    defer state.deinit();
    return truncateStateRequired(state.value);
}

/// Canonical internal notices retain severity, unlike the public SQL JSON
/// projection. Execution occurred before admission; workers only replay data.
pub const TruncateNotice = struct {
    code: []const u8 = "00000",
    message: []const u8,
    severity: @import("antfly_local_sources").sql_catalog.notices.Severity = .notice,
};
pub const TruncatePreparation = struct {
    format_version: u16,
    vm_contract_version: u16,
    plan_id: Id,
    before_notice_count: usize,
    receipts: []const @import("antfly_local_sources").sql_catalog.trigger_handoff.Receipt,
    notices: []const TruncateNotice = &.{},

    /// Compact, replaceable result projection. The immutable admitted Plan,
    /// not this public observation, remains the receipt/notices authority.
    pub fn projectResultAlloc(self: @This(), a: std.mem.Allocator, base_result_json: ?[]const u8, plan_digest: Digest, release_after: bool) ![]u8 {
        return self.projectAlloc(a, base_result_json, plan_digest, true, release_after);
    }
    /// Persistent JobState stays compact; the complete notices are fetched
    /// from the immutable exact-digest Plan by the existing observer.
    pub fn projectReferenceAlloc(self: @This(), a: std.mem.Allocator, base_result_json: ?[]const u8, plan_digest: Digest) ![]u8 {
        return self.projectAlloc(a, base_result_json, plan_digest, false, false);
    }
    fn projectAlloc(self: @This(), a: std.mem.Allocator, base_result_json: ?[]const u8, plan_digest: Digest, complete: bool, release_after: bool) ![]u8 {
        const limit: usize = if (complete) 512 * 1024 else 8 * 1024;
        if (std.mem.allEqual(u8, &plan_digest, 0) or self.before_notice_count > self.notices.len) return error.InvalidRestoreStaging;
        if (base_result_json) |bytes| if (bytes.len > limit) return error.InvalidRestoreStaging;
        var region: std.heap.ArenaAllocator = .init(a);
        defer region.deinit();
        const scratch = region.allocator();
        var root = try std.json.parseFromSliceLeaky(std.json.Value, scratch, base_result_json orelse "{}", .{});
        if (root != .object) return error.InvalidRestoreStaging;
        const projected = if (complete)
            try std.json.Stringify.valueAlloc(a, .{ .format_version = self.format_version, .vm_contract_version = self.vm_contract_version, .plan_id = self.plan_id, .plan_digest = plan_digest, .notices = if (release_after) self.notices else self.notices[0..self.before_notice_count] }, .{})
        else
            try std.json.Stringify.valueAlloc(a, .{ .format_version = self.format_version, .vm_contract_version = self.vm_contract_version, .plan_id = self.plan_id, .plan_digest = plan_digest }, .{});
        defer a.free(projected);
        const value = try std.json.parseFromSliceLeaky(std.json.Value, scratch, projected, .{});
        try root.object.put(scratch, "truncate_preparation", value);
        var count = std.Io.Writer.Discarding.init(&.{});
        try std.json.Stringify.value(root, .{}, &count.writer);
        if (count.fullCount() > limit) return error.InvalidRestoreStaging;
        return std.json.Stringify.valueAlloc(a, root, .{});
    }

    pub fn validate(self: @This(), a: std.mem.Allocator, plan: Plan) !void {
        const handoff = @import("antfly_local_sources").sql_catalog.trigger_handoff;
        if (self.format_version != 1 or self.vm_contract_version != @import("antfly_local_sources").sql_catalog.trigger_runtime.predecision_contract_version or
            self.before_notice_count > self.notices.len or !std.mem.eql(u8, &self.plan_id, &plan.id) or self.receipts.len == 0 or self.receipts.len > plan.targets.len or
            plan.preparing_sources or plan.type_retirement != null or plan.constraint_name_guard != null) return error.InvalidRestoreStaging;
        var notice_buffer: @import("antfly_local_sources").sql_catalog.notices.Buffer = .{};
        for (self.notices) |notice| try notice_buffer.append(.{ .code = notice.code, .message = notice.message, .severity = notice.severity });
        for (plan.targets) |target| if (!target.empty_generation or target.replace == null or target.native_reset != null or
            target.schema_only_snapshot != null or target.population != null or target.rewrite != null or target.materialized_view != null or target.source_artifacts.len != 0) return error.InvalidRestoreStaging;
        for (self.receipts, 0..) |receipt, i| {
            try receipt.validate(a);
            const header = receipt.processed.header;
            if (receipt.processed.rows.len != 0 or !header.events.truncate or header.events.insert or header.events.update or header.events.delete or
                header.sequence != 0 or !std.mem.eql(u8, &header.statement_id, &self.receipts[0].processed.header.statement_id)) return error.InvalidRestoreStaging;
            for (self.receipts[0..i]) |prior| if (prior.program.table.id == receipt.program.table.id) return error.InvalidRestoreStaging;
            const selected = for (plan.targets) |target| {
                if (target.source_table_id == receipt.program.table.id and target.replace.?.table.table_id == receipt.program.table.id) break true;
            } else false;
            if (!selected) return error.InvalidRestoreStaging;
        }
        const encoded = try handoff.encodeReceipts(a, self.receipts);
        defer a.free(encoded);
    }
};

/// Read the admission guard without materializing the staged owner manifests.
pub const PlanGuard = struct {
    expected_incarnation: ?[32]u8 = null,

    pub fn read(alloc: std.mem.Allocator, bytes: []const u8) !PlanGuard {
        var header = try record_reader.parseFromSlice(PlanGuard, alloc, bytes, .{ .ignore_unknown_fields = true });
        defer header.deinit();
        return header.value;
    }
};

pub const Plan = struct {
    /// Apply at distributed reservation, before accepting the signed plan.
    /// Standalone restore uses the same wire format with local ownership.
    pub fn requireDistributedTimelines(self: *const Plan, alloc: std.mem.Allocator) !void {
        for (self.targets) |*target| {
            // Classify every destination by its physical definition. A SQL
            // rewrite can preserve documents, and a query population must
            // never reserve a document timeline for a relational table.
            const required = tables.freshDocumentTimeline(alloc, target.table) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidRestoreStaging,
            };
            if (target.table.statement_timeline != null or required != target.table.requires_statement_timeline)
                return error.InvalidRestoreStaging;
        }
    }

    fn hasReleasedPublicationSource(self: *const Plan) bool {
        return self.expected_incarnation == null and self.source_location.len != 0 and
            self.source_connection.len != 0;
    }

    // The historical cohort has no mutable source or replacement and no
    // destination timeline. Admission still belongs to the ordered catalog.
    fn releasedCohort(original: *const Plan) !bool {
        if (!original.hasReleasedPublicationSource() or original.catalog_binding != null or
            original.preparing_sources or original.audience_bindings.len != 0 or
            original.external_fk_parents.len != 0 or original.constraint_name_guard != null or
            original.type_retirement != null or original.truncate_preparation != null) return false;
        for (original.targets) |target| {
            if (target.table.statement_timeline != null or target.table.requires_statement_timeline or
                target.replace != null or target.rewrite != null or target.empty_generation or
                target.native_reset != null or target.population != null or target.materialized_view != null or
                target.source_artifacts.len == 0 or target.source_artifacts.len != target.ranges.len) return false;
            for (target.source_artifacts) |artifact| {
                const seal = artifact.cohort_seal orelse return false;
                if (std.mem.allEqual(u8, &seal.digest, 0) or seal.fence.owner_group_id != seal.fence.peer_group_id)
                    return error.InvalidRestoreStaging;
                _ = seal.fence.encode() catch return error.InvalidRestoreStaging;
            }
        }
        return true;
    }

    // Called only after validation at command decode or retained job read.
    fn releasedPublicationTargets(original: *const Plan, arena: std.mem.Allocator) !?[]Target {
        // Check the backup snapshot role, source namespace and single cohort
        // across every selected shard. Bindings are validation scratch only.
        var cohort = original.*;
        try cohort.bindCohortAudiences(arena, true);
        const targets = try arena.dupe(Target, original.targets);
        var any_document = false;
        for (targets) |*target| {
            target.table.requires_statement_timeline = try tables.freshDocumentTimeline(arena, target.table);
            any_document = any_document or target.table.requires_statement_timeline;
        }
        if (!any_document) return null;
        return targets;
    }

    /// Each phase reuses the same durable owner counter. The writer, owner
    /// projections, and logical OID verification must agree on its meaning.
    pub const OwnerCounts = struct {
        targets: usize = 0,
        predecessors: usize = 0,
        parents: usize = 0,
        admissions: usize = 0,

        const Publication = struct { state: State, owners: usize };

        fn publicationPhase(self: OwnerCounts) ?Publication {
            if (self.targets == 0) return null;
            if (self.parents + self.admissions != 0) return .{ .state = .activating, .owners = self.parents + self.admissions };
            if (self.predecessors != 0) return .{ .state = .cutover, .owners = self.predecessors };
            return .{ .state = .validating, .owners = self.targets };
        }

        /// Called only after visiting every owner in this phase. Apply
        /// independently requires the exact durable receipt count.
        pub fn nextPublicationAction(self: OwnerCounts, phase: State) !Command.Action {
            const publication = self.publicationPhase() orelse return error.InvalidRestoreStaging;
            if (publication.state == phase) return .publish;
            if (phase == .validating and (self.predecessors != 0 or self.parents != 0)) return .begin_cutover;
            if ((phase == .validating or phase == .cutover) and publication.state == .activating) return .begin_activation;
            return error.InvalidRestoreStaging;
        }

        pub fn publicationReady(self: OwnerCounts, progress: Progress) bool {
            const phase = self.publicationPhase() orelse return false;
            return progress.state == phase.state and progress.completed_owners == phase.owners;
        }
    };

    pub fn ownerCounts(self: Plan, schema_only: enum { require_activation, before_activation }) OwnerCounts {
        var counts: OwnerCounts = .{};
        for (self.targets) |target| {
            counts.targets += target.ranges.len;
            // A lost source has no live predecessor to fence. A schema-only
            // overwrite needs both the old fence and the new empty receipt.
            if (target.native_reset == null) {
                if (target.replace) |before| counts.predecessors += before.ranges.len;
            }
            if (target.native_reset != null or (schema_only == .require_activation and target.schema_only_snapshot != null))
                counts.admissions += target.ranges.len;
            for (target.source_generation_admissions) |proof| if (proof.entries.len != 0) {
                counts.admissions += 1;
            };
            counts.admissions += target.generation_handoffs.len;
        }
        for (self.external_fk_parents) |parent| counts.parents += parent.ranges.len;
        return counts;
    }

    pub fn catalogPublicationReady(self: Plan, progress: Progress) bool {
        return self.ownerCounts(.require_activation).publicationReady(progress);
    }

    pub fn catalogPublicationPhase(self: Plan) ?OwnerCounts.Publication {
        return self.ownerCounts(.require_activation).publicationPhase();
    }

    /// Catalog cancellation emits the new-owner prefix in plan order. This
    /// makes the durable completed count a restart cursor across target owners.
    pub fn catalogCancelTarget(self: Plan, completed: u32) ?struct { target: Target, range_index: usize } {
        if (self.preparing_sources) return null;
        var ordinal: usize = completed;
        for (self.targets) |target| {
            if (ordinal < target.ranges.len) return .{ .target = target, .range_index = ordinal };
            ordinal -= target.ranges.len;
        }
        return null;
    }

    pub const CatalogPredecessor = struct {
        target: Target,
        table: records.TableRecord,
        range: records.RangeRecord,
        fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence,
    };

    /// Delivery to a live UNLOGGED predecessor is distinct from both a
    /// truncate handoff and an irreversible lost-image reset. The admitted
    /// old range has no Raft placement. Only its exact fence can be driven.
    pub fn nativeSnapshotPredecessor(self: Plan, group: u64) !?CatalogPredecessor {
        if (self.catalog_binding != null or self.preparing_sources or self.expected_incarnation == null or
            self.source_location.len == 0 or self.source_connection.len == 0) return null;
        var found: ?CatalogPredecessor = null;
        for (self.targets) |target| {
            const old = target.replace orelse continue;
            if (old.ranges.len != 1 or old.ranges[0].group_id != group) continue;
            if (found != null or target.schema_only_snapshot == null or target.graph_retirement_digest != null or
                target.catalog_binding == null or old.fences.len != 1) return null;
            _ = try schemaOnlyOriginForTarget(target);
            const descriptor = old.table.sql_persistence orelse return null;
            const fence = old.fences[0];
            if (descriptor.kind != .unlogged or target.table.sql_persistence.?.data_generation != try schemaOnlyDestinationGeneration(old.table) or
                fence.role != .backup_snapshot or fence.owner_group_id != group or fence.peer_group_id != group or
                fence.attempt != std.mem.readInt(u64, self.id[8..16], .little) or fence.namespace.table_id != old.table.table_id or
                fence.namespace.shard_id != tables.rangeDocIdentityShardId(old.ranges[0]) or
                fence.namespace.range_id != tables.rangeDocIdentityRangeId(old.ranges[0])) return null;
            found = .{ .target = target, .table = old.table, .range = old.ranges[0], .fence = fence };
        }
        return found;
    }

    /// A normal TRUNCATE pins the catalog directly. A recovery cohort
    /// instead binds it through each lost image, including when the range
    /// being fenced belongs to a different, still-live owner.
    pub fn nativeGenerationIncarnation(self: Plan, metadata_group: u64) ?[32]u8 {
        var pinned = self.expected_incarnation;
        for (self.targets) |target| if (target.native_reset) |guard| {
            if (guard.before.metadata_group_id != metadata_group) return null;
            const incarnation = guard.before.identity.metadata_incarnation;
            if (pinned) |prior| if (!std.meta.eql(prior, incarnation)) return null;
            pinned = incarnation;
        };
        return pinned;
    }

    /// Both ends must belong to the same native store. A lost predecessor
    /// has no live image to fence and must keep using its loss proof.
    pub fn nativeGenerationPredecessor(self: Plan, group: u64) ?CatalogPredecessor {
        if (self.catalog_binding != null or self.preparing_sources or self.source_location.len != 0 or self.source_connection.len != 0) return null;
        var found: ?CatalogPredecessor = null;
        for (self.targets) |target| {
            const old = target.replace orelse continue;
            if (old.ranges.len != 1 or old.ranges[0].group_id != group) continue;
            if (found != null or !target.empty_generation or target.native_reset != null or target.schema_only_snapshot != null or
                target.catalog_binding == null or target.ranges.len != 1 or old.fences.len != 1 or target.generation_handoffs.len != 1) return null;
            const prior = old.table.sql_persistence orelse return null;
            const next = target.table.sql_persistence orelse return null;
            var expected = prior;
            expected.data_generation = std.math.add(u64, prior.data_generation, 1) catch return null;
            expected.generation_instance = next.generation_instance;
            const fence = old.fences[0];
            if (!next.eql(expected) or !std.mem.eql(u8, old.table.name, target.table.name) or
                fence.role != .rewrite_source or fence.owner_group_id != group or fence.peer_group_id != target.ranges[0].group_id or
                fence.namespace.table_id != old.table.table_id or fence.namespace.shard_id != tables.rangeDocIdentityShardId(old.ranges[0]) or
                fence.namespace.range_id != tables.rangeDocIdentityRangeId(old.ranges[0])) return null;
            found = .{ .target = target, .table = old.table, .range = old.ranges[0], .fence = fence };
        }
        return found;
    }

    pub fn catalogCancelPredecessor(self: Plan, completed: u32) !?CatalogPredecessor {
        var ordinal: usize = completed;
        if (!self.preparing_sources) for (self.targets) |target| {
            if (ordinal < target.ranges.len) return null;
            ordinal -= target.ranges.len;
        };
        return self.catalogPredecessorAt(ordinal);
    }

    pub fn catalogPredecessorAt(self: Plan, index: usize) !?CatalogPredecessor {
        var ordinal = index;
        for (self.targets) |target| {
            if (target.native_reset != null) continue;
            const old = target.replace orelse continue;
            if (ordinal >= old.ranges.len) {
                ordinal -= old.ranges.len;
                continue;
            }
            const range = old.ranges[ordinal];
            const fence = for (old.fences) |candidate| {
                if (candidate.owner_group_id == range.group_id) break candidate;
            } else return error.RestoreSourceProofMissing;
            return .{ .target = target, .table = old.table, .range = range, .fence = fence };
        }
        return null;
    }

    pub fn catalogActivationOwnerAt(self: Plan, index: usize) ?struct { target: Target, range: records.RangeRecord, handoff: GenerationHandoffRange } {
        var ordinal = index;
        for (self.targets) |target| {
            if (ordinal < target.generation_handoffs.len) return .{
                .target = target,
                .range = target.ranges[ordinal],
                .handoff = target.generation_handoffs[ordinal],
            };
            ordinal -= target.generation_handoffs.len;
        }
        return null;
    }

    pub fn cancellationOwnerCount(self: Plan) usize {
        var owners: usize = 0;
        for (self.targets) |target| {
            if (!self.preparing_sources) owners += target.ranges.len;
            if (target.native_reset == null) if (target.replace) |old| {
                owners += old.ranges.len;
            };
        }
        if (!self.preparing_sources) for (self.external_fk_parents) |parent| {
            owners += parent.ranges.len;
        };
        return owners;
    }

    pub fn readerPublicationRequired(self: Plan) bool {
        for (self.targets) |target| {
            if (target.table.schema_reader_requirements != null) return true;
            if (target.replace) |old| if (old.table.schema_reader_requirements != null) return true;
        }
        for (self.external_fk_parents) |parent| if (parent.table.schema_reader_requirements != null) return true;
        return false;
    }

    pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
        // Preserve the canonical digest of in-flight plans created before
        // external parents became an optional part of the envelope.
        if (std.mem.eql(u8, name, "expected_incarnation")) return self.expected_incarnation == null;
        return (std.mem.eql(u8, name, "catalog_binding") and self.catalog_binding == null) or
            (std.mem.eql(u8, name, "audience_bindings") and self.audience_bindings.len == 0) or
            (std.mem.eql(u8, name, "external_fk_parents") and self.external_fk_parents.len == 0) or
            (std.mem.eql(u8, name, "constraint_name_guard") and self.constraint_name_guard == null) or
            (std.mem.eql(u8, name, "type_retirement") and self.type_retirement == null) or
            (std.mem.eql(u8, name, "truncate_preparation") and self.truncate_preparation == null);
    }

    catalog_binding: ?@import("../system_catalog/prepared_transactions.zig").CatalogBinding = null,
    id: Id,
    expected_incarnation: ?[32]u8 = null,
    /// Authenticated server-issued aggregate manifest identity, not an
    /// independent set of user-selected table snapshot timestamps.
    cohort_digest: Digest,
    audience_bindings: []const OwnerContract.AudienceBinding = &.{},
    source_location: []const u8 = "",
    source_connection: []const u8 = "",
    skipped_tables: []const []const u8 = &.{},
    targets: []const Target,
    external_fk_parents: []const ExternalFkParent = &.{},
    preparing_sources: bool = false,
    /// Optional SQL-generated primary-key identity. The shared plan/intent
    /// digests retain it through source freezing, cutover and cancellation.
    constraint_name_guard: ?@import("antfly_local_sources").system_catalog_domain.RelationMutationGuard = null,
    type_retirement: ?@import("../system_catalog/named_types.zig").Retirement = null,
    truncate_preparation: ?TruncatePreparation = null,

    pub fn jsonStringify(self: Plan, jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, jw);
    }

    /// Called after verifying every selected table against the same aggregate
    /// backup proof. Skipped and schema-only tables carry no restored rows.
    pub fn bindCohortAudiences(self: *Plan, alloc: std.mem.Allocator, include_single: bool) !void {
        var count: usize = 0;
        for (self.targets) |target| if (!target.empty_generation) {
            count += 1;
        };
        if (count == 0 or (count == 1 and !include_single)) return;
        const bindings = try alloc.alloc(OwnerContract.AudienceBinding, count);
        errdefer alloc.free(bindings);
        var index: usize = 0;
        for (self.targets) |target| {
            if (target.empty_generation) continue;
            bindings[index] = .{ .source_table = target.source_table_id, .target_table = target.table.table_id };
            index += 1;
        }
        stable_sort.sort(OwnerContract.AudienceBinding, bindings, {}, OwnerContract.AudienceBinding.lessThan);
        try self.validateCohortAudienceBindings(bindings);
        self.audience_bindings = bindings;
    }

    fn validateCohortAudienceBindings(self: Plan, bindings: []const OwnerContract.AudienceBinding) !void {
        if (bindings.len == 0) return;
        if (self.preparing_sources) return error.InvalidRestoreStaging;
        try OwnerContract.AudienceBinding.validateList(bindings);
        var first: ?@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence = null;
        var expected_count: usize = 0;
        for (self.targets) |target| {
            if (target.empty_generation) continue;
            if (target.rewrite != null or target.population != null or target.source_artifacts.len == 0 or
                OwnerContract.AudienceBinding.lookup(bindings, target.source_table_id) != target.table.table_id) return error.InvalidRestoreStaging;
            expected_count += 1;
            for (target.source_artifacts) |artifact| {
                const seal = artifact.cohort_seal orelse return error.InvalidRestoreStaging;
                const fence = seal.fence;
                if (fence.role != .backup_snapshot or !fence.namespace.eql(artifact.source_namespace)) return error.InvalidRestoreStaging;
                if (first) |prior| {
                    if (prior.transition_id != fence.transition_id or prior.attempt != fence.attempt) return error.InvalidRestoreStaging;
                } else first = fence;
            }
        }
        if (bindings.len != expected_count) return error.InvalidRestoreStaging;
    }

    pub fn constraintNameTarget(self: Plan) !?Target {
        const guard = self.constraint_name_guard orelse return null;
        guard.validate() catch return error.InvalidRestoreStaging;
        const admission = guard.constraint_name_admission orelse return error.InvalidRestoreStaging;
        if (admission.names[0].kind != .primary) return error.InvalidRestoreStaging;
        var selected: ?Target = null;
        for (self.targets) |target| if (target.source_table_id == guard.owner.table_id) {
            if (selected != null or target.empty_generation or target.rewrite == null or target.replace == null or
                target.replace.?.table.table_id != guard.owner.table_id) return error.InvalidRestoreStaging;
            selected = target;
        };
        return selected orelse error.InvalidRestoreStaging;
    }

    pub fn validate(self: Plan, alloc: std.mem.Allocator) !void {
        // The public restore writer cannot confer a SQL decision on a cohort.
        if (self.catalog_binding != null) return error.InvalidRestoreStaging;
        try self.validateShape(alloc, false);
    }

    /// The reservation writer must first authenticate the native command and
    /// recover these declarations from its bound SQL session.
    pub fn validateCatalog(self: Plan, alloc: std.mem.Allocator, group: u64, pending: *const @import("sql/relation_lifecycle/generation_intents.zig").Pending) !void {
        const binding = self.catalog_binding orelse return error.InvalidRestoreStaging;
        try binding.validate(group);
        if (!std.mem.eql(u8, &binding.intent_digest, &pending.digest())) return error.InvalidRestoreStaging;
        try self.validateRetainedCatalogShape(alloc);
        try pending.requireTargets(alloc, self.targets);
    }

    /// On the receiving side of a trusted metadata projection, validate the
    /// immutable shape. Only the accepting writer can check a live session.
    fn validateRetainedCatalogShape(self: Plan, alloc: std.mem.Allocator) !void {
        const binding = self.catalog_binding orelse return error.InvalidRestoreStaging;
        try binding.validate(binding.fence.group);
        const incarnation = self.expected_incarnation orelse return error.InvalidRestoreStaging;
        if (!std.mem.eql(u8, &incarnation, &std.fmt.bytesToHex(binding.fence.backend.incarnation, .lower)) or
            self.source_location.len != 0 or self.source_connection.len != 0 or self.skipped_tables.len != 0 or
            self.preparing_sources or self.constraint_name_guard != null or self.type_retirement != null or
            self.truncate_preparation != null) return error.InvalidRestoreStaging;
        try self.validateShape(alloc, true);
        if (!std.mem.eql(u8, &self.cohort_digest, &try @import("relation_create.zig").fingerprint(alloc, self.targets)))
            return error.InvalidRestoreStaging;
    }

    fn validateShape(self: Plan, alloc: std.mem.Allocator, catalog: bool) !void {
        if (self.truncate_preparation) |preparation| try preparation.validate(alloc, self);
        if (self.targets.len == 0 or self.targets.len > 128 or self.external_fk_parents.len > 128) return error.InvalidRestoreStaging;
        for (self.targets) |target| if (target.catalog_binding) |binding| try binding.validateLogicalRelationId();
        for (self.targets) |target| if (target.schema_only_snapshot != null) {
            _ = try schemaOnlyOriginForTarget(target);
            if (target.replace) |old| {
                const expected_graph = try graphRetirementDigest(alloc, old.table.table_id, target.table.table_id, old.table.indexes_json);
                if (!std.meta.eql(expected_graph, target.graph_retirement_digest)) return error.InvalidRestoreStaging;
            } else if (target.graph_retirement_digest != null) return error.InvalidRestoreStaging;
        };
        for (self.targets) |target| if (target.native_drop_settlement != null) {
            @import("sql/relation_lifecycle/lost_native_settlement.zig").validateDrop(alloc, target) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidRestoreStaging,
            };
        };
        for (self.targets) |target| if (target.native_reset) |guard| {
            try guard.validate();
            const old = target.replace orelse return error.InvalidRestoreStaging;
            const before = old.table.sql_persistence orelse return error.InvalidRestoreStaging;
            const after = target.table.sql_persistence orelse return error.InvalidRestoreStaging;
            if (!target.empty_generation or target.population != null or target.rewrite != null or target.materialized_view != null or
                self.type_retirement != null or self.constraint_name_guard != null or self.preparing_sources or
                old.ranges.len != 1 or target.ranges.len != 1 or target.source_table_id != old.table.table_id or
                old.table.table_id != guard.before.binding.table_id or !before.eql(guard.before.binding.descriptor) or
                old.ranges[0].group_id != guard.source_group_id or
                tables.rangeDocIdentityShardId(old.ranges[0]) != guard.before.binding.shard_id or
                tables.rangeDocIdentityRangeId(old.ranges[0]) != guard.before.binding.range_id or
                after.kind != .unlogged or after.data_generation != (std.math.add(u64, before.data_generation, 1) catch return error.CatalogGenerationExhausted)) return error.InvalidRestoreStaging;
        };
        {
            var region = std.heap.ArenaAllocator.init(alloc);
            defer region.deinit();
            const a = region.allocator();
            for (self.targets) |target| try validateTargetTriggers(a, target);
            const expected = try a.dupe(Target, self.targets);
            try prepareNativeLossGenerationsAlloc(a, expected);
            for (self.targets, expected) |target, derived| {
                if (target.native_reset == null and target.schema_only_snapshot == null and target.native_loss_generations.len != 0) return error.InvalidRestoreStaging;
                if (target.native_loss_generations.len != derived.native_loss_generations.len) return error.InvalidRestoreStaging;
                for (target.native_loss_generations, derived.native_loss_generations) |actual, canonical| {
                    if (actual.child_table_id != canonical.child_table_id or !std.mem.eql(u8, actual.child_table_name, canonical.child_table_name) or
                        !std.mem.eql(u8, actual.constraint_name, canonical.constraint_name) or !std.mem.eql(u8, &actual.generation, &canonical.generation)) return error.InvalidRestoreStaging;
                }
            }
        }
        if (self.type_retirement) |retirement| {
            try retirement.validate(alloc);
            if (self.constraint_name_guard != null or self.external_fk_parents.len != 0) return error.InvalidRestoreStaging;
            for (self.targets) |target| if (target.rewrite == null or target.replace == null or target.population != null or target.materialized_view != null or target.empty_generation) return error.InvalidRestoreStaging;
        }
        if (std.mem.allEqual(u8, &self.id, 0) or std.mem.allEqual(u8, &self.cohort_digest, 0) or
            self.targets.len == 0 or self.targets.len > 128 or self.external_fk_parents.len > 128) return error.InvalidRestoreStaging;
        try self.validateCohortAudienceBindings(self.audience_bindings);
        if (try self.constraintNameTarget()) |target| {
            const guard = self.constraint_name_guard.?;
            const before = target.replace.?.table;
            var digest_before: Digest = undefined;
            std.crypto.hash.Blake3.hash(before.schema_json, &digest_before, .{});
            if (!std.mem.eql(u8, &digest_before, &guard.owner.schema_digest)) return error.InvalidRestoreStaging;
            // Project only the epoch; never build another schema DOM here.
            var header = try record_reader.parseFromSlice(struct { version: u32 = 0 }, alloc, before.schema_json, .{ .ignore_unknown_fields = true });
            defer header.deinit();
            if (header.value.version != guard.owner.schema_version) return error.InvalidRestoreStaging;
            guard.constraint_name_admission.?.validateSchema(alloc, target.table.schema_json) catch |err| {
                if (err == error.OutOfMemory) return err;
                return error.InvalidRestoreStaging;
            };
        }
        if (self.skipped_tables.len > 128 or self.skipped_tables.len + self.targets.len > 128) return error.InvalidRestoreStaging;
        for (self.skipped_tables, 0..) |name, index| {
            if (name.len == 0 or name.len > 4096) return error.InvalidRestoreStaging;
            for (self.skipped_tables[0..index]) |previous| if (std.mem.eql(u8, previous, name)) return error.InvalidRestoreStaging;
            for (self.targets) |target| if (std.mem.eql(u8, target.table.name, name)) return error.InvalidRestoreStaging;
        }
        for (self.targets) |target| if (target.attribute_renames.len != 0) {
            const rewrite = target.rewrite orelse return error.InvalidRestoreStaging;
            const old = target.replace orelse return error.InvalidRestoreStaging;
            if (target.empty_generation or !rewrite.allow_column_drops or !std.mem.eql(u8, rewrite.expression_schema, old.table.schema_json)) return error.InvalidRestoreStaging;
            const definition = @import("column_identity_definition.zig");
            var before = try definition.initial(alloc, old.table);
            defer before.deinit();
            var after = try definition.initial(alloc, target.table);
            defer after.deinit();
            var region = std.heap.ArenaAllocator.init(alloc);
            defer region.deinit();
            _ = try definition.prepareHandoffLeaky(region.allocator(), before.value, after.value, target.attribute_renames, rewrite.column_transforms);
        };
        var sequence_ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer sequence_ids.deinit(alloc);
        for (self.targets) |target| for (target.sequence_handoffs) |move| {
            if ((!target.empty_generation and target.rewrite == null) or (!target.empty_generation and move.restart) or target.replace == null or move.owner.table_id != target.table.table_id or sequence_ids.count() == @import("column_sequence_handoff.zig").max_moves)
                return error.InvalidRestoreStaging;
            if ((try sequence_ids.getOrPut(alloc, move.before.id)).found_existing) return error.InvalidRestoreStaging;
            const before = try @import("antfly_local_sources").system_catalog_sequences.Descriptor.decode(alloc, move.before.source_json);
            if (((try before.definition()).owned_by orelse return error.InvalidRestoreStaging).table_id != target.replace.?.table.table_id) return error.InvalidRestoreStaging;
            _ = try move.definition(alloc);
        };
        var range_count: usize = 0;
        var schema_bytes: usize = 0;
        var old_range_count: usize = 0;
        var handoff_entry_count: usize = 0;
        var group_ids: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer group_ids.deinit(alloc);
        // Receipt keys use physical owner identity. Old/new overlap or an
        // owner repeated across targets would let one receipt satisfy two.
        for (self.targets) |target| if (target.replace) |old| {
            for (old.ranges) |range| {
                try @import("antfly_local_sources").common_group_ids.requireDataGroupId(range.group_id);
                const existing = try group_ids.getOrPut(alloc, range.group_id);
                if (existing.found_existing) return error.InvalidRestoreStaging;
            }
        };
        for (self.external_fk_parents, 0..) |parent, parent_index| {
            if (self.preparing_sources or parent.table.table_id == 0 or parent.table.name.len == 0 or parent.table.relational_retirement_json.len != 0 or
                parent.table.restore_backup_id.len != 0 or parent.ranges.len == 0 or parent.ranges.len > 4096 or parent.fences.len != parent.ranges.len or
                parent.foreign_keys.len == 0 or parent.foreign_keys.len > 128) return error.InvalidRestoreStaging;
            for (self.external_fk_parents[0..parent_index]) |previous| if (previous.table.table_id == parent.table.table_id or std.mem.eql(u8, previous.table.name, parent.table.name)) return error.InvalidRestoreStaging;
            for (self.targets) |target| {
                if (target.table.table_id == parent.table.table_id or target.source_table_id == parent.table.table_id or
                    std.mem.eql(u8, target.table.name, parent.table.name)) return error.InvalidRestoreStaging;
                if (target.replace) |old| if (old.table.table_id == parent.table.table_id) return error.InvalidRestoreStaging;
            }
            tables.validateCompleteKeyspaceRanges(parent.ranges) catch return error.InvalidRestoreStaging;
            old_range_count = std.math.add(usize, old_range_count, parent.ranges.len) catch return error.InvalidRestoreStaging;
            if (old_range_count > 4096) return error.InvalidRestoreStaging;
            schema_bytes = std.math.add(usize, schema_bytes, parent.table.schema_json.len +| parent.table.read_schema_json.len +| parent.table.indexes_json.len) catch return error.InvalidRestoreStaging;
            if (schema_bytes > 4 * 1024 * 1024) return error.InvalidRestoreStaging;
            var parent_fences: std.AutoHashMapUnmanaged(u64, usize) = .empty;
            defer parent_fences.deinit(alloc);
            try parent_fences.ensureTotalCapacity(alloc, @intCast(parent.fences.len));
            for (parent.fences, 0..) |fence, ordinal| {
                const slot = parent_fences.getOrPutAssumeCapacity(fence.owner_group_id);
                if (slot.found_existing) return error.InvalidRestoreStaging;
                slot.value_ptr.* = ordinal;
            }
            for (parent.ranges) |range| {
                if (range.table_id != parent.table.table_id or range.restore_backup_id.len != 0) return error.InvalidRestoreStaging;
                try @import("antfly_local_sources").common_group_ids.requireDataGroupId(range.group_id);
                if ((try group_ids.getOrPut(alloc, range.group_id)).found_existing) return error.InvalidRestoreStaging;
                const fence = parent.fences[parent_fences.get(range.group_id) orelse return error.InvalidRestoreStaging];
                _ = try fence.encode();
                if (fence.role != .truncate_parent or fence.namespace.table_id != parent.table.table_id or
                    fence.namespace.shard_id != tables.rangeDocIdentityShardId(range) or fence.namespace.range_id != tables.rangeDocIdentityRangeId(range) or
                    fence.peer_group_id != range.group_id or fence.transition_id != std.mem.readInt(u64, self.id[0..8], .little) or
                    fence.attempt != std.mem.readInt(u64, self.id[8..16], .little)) return error.InvalidRestoreStaging;
            }
            for (parent.foreign_keys, 0..) |foreign, index| {
                if (foreign.child_table_id == 0 or foreign.child_table_name.len == 0 or foreign.child_table_name.len > 256 or
                    foreign.constraint_name.len == 0 or foreign.constraint_name.len > 256 or std.mem.allEqual(u8, &foreign.generation, 0) or
                    std.mem.allEqual(u8, &foreign.next_generation, 0) or std.mem.eql(u8, &foreign.generation, &foreign.next_generation)) return error.InvalidRestoreStaging;
                for (parent.foreign_keys[0..index]) |prior| if ((prior.child_table_id == foreign.child_table_id and std.mem.eql(u8, prior.constraint_name, foreign.constraint_name)) or
                    std.mem.eql(u8, &prior.generation, &foreign.generation) or std.mem.eql(u8, &prior.next_generation, &foreign.next_generation)) return error.InvalidRestoreStaging;
                for (self.external_fk_parents[0..parent_index]) |previous_parent| for (previous_parent.foreign_keys) |prior| if (std.mem.eql(u8, &prior.generation, &foreign.generation)) return error.InvalidRestoreStaging;
                const child = for (self.targets) |target| {
                    if (!target.empty_generation or target.source_table_id != foreign.child_table_id) continue;
                    break target.replace.?.table;
                } else return error.InvalidRestoreStaging;
                if (!std.mem.eql(u8, child.name, foreign.child_table_name)) return error.InvalidRestoreStaging;
                const planned_child = for (self.targets) |target| {
                    if (target.source_table_id == foreign.child_table_id) break target;
                } else return error.InvalidRestoreStaging;
                if (!std.mem.eql(u8, &foreign.next_generation, &try plannedForeignGeneration(alloc, planned_child, foreign.constraint_name))) return error.InvalidRestoreStaging;
                var found = false;
                for ([_][]const u8{ child.schema_json, child.read_schema_json }) |definition| {
                    if (definition.len == 0) continue;
                    var schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, definition);
                    defer schema.deinit(alloc);
                    if (schema.foreign_keys) |fks| for (fks.value) |fk| if (std.mem.eql(u8, fk.name, foreign.constraint_name) and std.mem.eql(u8, fk.parent_table, parent.table.name)) {
                        found = true;
                    };
                }
                if (!found) return error.InvalidRestoreStaging;
            }
        }
        for (self.targets, 0..) |target, index| {
            if (!catalog and target.frozen_population != null) return error.InvalidRestoreStaging;
            const replacement = catalog and target.replace != null;
            if (catalog) {
                const capture = target.population orelse return error.InvalidRestoreStaging;
                const rows = capture.transaction_rows orelse return error.InvalidRestoreStaging;
                if (!std.mem.eql(u8, &rows.transaction, &self.catalog_binding.?.transaction) or
                    target.attribute_renames.len != 0 or
                    !std.mem.eql(u8, &capture.capture_id, &rows.generation_nonce) or
                    (replacement != (target.generation_handoffs.len != 0)))
                    return error.InvalidRestoreStaging;
                if (target.frozen_population) |frozen| {
                    const historical = frozen.capture;
                    if (!std.mem.eql(u8, &historical.capture_id, historical.source_definition[0..16]) or
                        !std.mem.eql(u8, historical.principal_name, capture.principal_name) or
                        !std.mem.eql(u8, &historical.principal_instance, &capture.principal_instance) or
                        historical.catalog_revision != capture.catalog_revision or
                        historical.write_version != capture.write_version or historical.expires_at_ms != capture.expires_at_ms)
                        return error.InvalidRestoreStaging;
                }
            }
            const table = target.table;
            if ((target.materialized_view != null) != (table.sql_materialized_view_id != null) or
                (target.materialized_view != null and target.population == null)) return error.InvalidRestoreStaging;
            if (target.population) |capture| {
                if (catalog != (capture.transaction_rows != null)) return error.InvalidRestoreStaging;
                try capture.validate();
                if ((!replacement and (target.source_table_id != 0 or (target.replace != null and target.materialized_view == null) or target.generation_handoffs.len != 0)) or target.catalog_binding == null or self.preparing_sources or
                    target.empty_generation or target.rewrite != null or target.rewrite_sources.len != 0 or target.source_artifacts.len != 0 or
                    target.source_generation_admissions.len != 0 or target.sequence_handoffs.len != 0 or
                    target.graph_retirement_digest != null or self.external_fk_parents.len != 0 or
                    !std.mem.eql(u8, &capture.target_schema, &try runtimeSchemaDigestForTable(alloc, table.schema_json))) return error.InvalidRestoreStaging;
                if (target.materialized_view) |view| {
                    const binding = target.catalog_binding.?;
                    if (view.id == 0 or view.id != binding.id or binding.kind != .view or
                        table.sql_materialized_view_id != view.id or capture.materialized_view_id != view.id or view.definition.security != .owner) return error.InvalidRestoreStaging;
                    if ((view.refresh_identity != null) != (target.replace != null)) return error.InvalidRestoreStaging;
                    if (view.refresh_identity) |expected| {
                        const prior = target.replace.?;
                        if (expected.id != view.id or expected.generation == 0 or prior.table.sql_materialized_view_id != view.id or prior.fences.len != prior.ranges.len) return error.InvalidRestoreStaging;
                    } else switch (view.definition.owner) {
                        .auth_disabled => if (capture.principal_name.len != 0) return error.InvalidRestoreStaging,
                        .user => |principal| if (!std.mem.eql(u8, principal.name, capture.principal_name) or !std.mem.eql(u8, &principal.instance_id, &capture.principal_instance)) return error.InvalidRestoreStaging,
                        .role => return error.InvalidRestoreStaging,
                    }
                    const local = @import("antfly_local_sources");
                    const columns = try alloc.alloc(local.sql_ast.Column, view.definition.columns.len);
                    defer alloc.free(columns);
                    for (columns, view.definition.columns) |*column, output| column.* = .{ .name = output.name, .type = output.type, .element_type = output.element_type, .numeric_modifier = output.numeric_modifier, .nullable = true };
                    const schema = try local.sql_ddl_runtime.createSchemaAlloc(alloc, .{ .table = .{ .table = binding.name }, .columns = columns });
                    defer alloc.free(schema);
                    if (!std.mem.eql(u8, &capture.target_schema, &try runtimeSchemaDigestForTable(alloc, schema))) return error.InvalidRestoreStaging;
                } else if (table.sql_materialized_view_id != null or target.catalog_binding.?.kind != .table) return error.InvalidRestoreStaging;
                // A query produces new user values, not archived constraints,
                // generated expressions or unverified native index artifacts.
                var schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, table.schema_json);
                defer schema.deinit(alloc);
                if (schema.storage_mode != .relational or schema.external_base_source != null or table.read_schema_json.len != 0 or
                    try hasGraphIndex(alloc, table.indexes_json)) return error.InvalidRestoreStaging;
                if (!catalog) {
                    if (schema.foreign_keys) |constraints| if (constraints.value.len != 0) return error.InvalidRestoreStaging;
                    if (schema.unique_constraints) |constraints| if (constraints.value.len != 0) return error.InvalidRestoreStaging;
                    if (schema.checks) |constraints| if (constraints.value.len != 0) return error.InvalidRestoreStaging;
                    if (schema.relational_indexes) |indexes| if (indexes.value.len != 0) return error.InvalidRestoreStaging;
                    inline for (.{ schema.column_defaults, schema.generated_columns }) |expressions| if (expressions) |values| {
                        if (values.value != .array or values.value.array.items.len != 0) return error.InvalidRestoreStaging;
                    };
                }
            }
            if (target.rewrite != null and target.generation_handoffs.len != target.ranges.len)
                return error.RestoreSourceProofMissing;
            if (target.target_schema_digest) |cached| {
                // Both retained jobs and unapplied entries from a released
                // Raft log arrive here. Keep the original receipt and scope.
                const local = @import("antfly_local_sources");
                const schema_mod = local.storage_schema;
                var prepared = try local.schema_mod.PreparedSchemaDefinition.init(alloc, table.schema_json);
                defer prepared.deinit(alloc);
                const archive = !catalog and self.audience_bindings.len == 0 and
                    !target.empty_generation and target.rewrite == null and target.population == null and
                    target.source_artifacts.len != 0 and table.sql_persistence == null and
                    table.schema_reader_requirements == null and table.storage.primary_key_policy_id == null and
                    prepared.readerRequirements().semantic_version <= schema_mod.released_restore_schema_version;
                if (!try schema_mod.matchesRestoreSchemaDigest(alloc, prepared.runtime_schema, cached, if (archive) .released_archive else .current))
                    return error.InvalidRestoreStaging;
            }
            if ((target.empty_generation and target.schema_only_snapshot == null) or target.generation_handoffs.len != 0) {
                const old = target.replace orelse return error.InvalidRestoreStaging;
                if ((target.empty_generation and (self.preparing_sources or target.rewrite != null or target.rewrite_sources.len != 0 or target.source_artifacts.len != 0)) or (!target.empty_generation and target.rewrite == null and !replacement) or old.table.table_id != target.source_table_id or old.fences.len != (if (target.native_reset != null) @as(usize, 0) else old.ranges.len) or old.ranges.len != target.ranges.len) return error.InvalidRestoreStaging;
                if (target.generation_handoffs.len != (if (target.native_reset != null) @as(usize, 0) else old.ranges.len)) return error.InvalidRestoreStaging;
                if (target.empty_generation) {
                    var destination_attributes = try @import("column_identity_definition.zig").initial(alloc, table);
                    defer destination_attributes.deinit();
                    // The trigger handoff was independently recomputed above.
                    // Apply that exact allowed substitution before checking the
                    // sequence-only schema rewrite; all other fields still
                    // have to match the immutable predecessor definition.
                    var trigger_region = std.heap.ArenaAllocator.init(alloc);
                    defer trigger_region.deinit();
                    const sequence_source = try triggerHandoffSchemaAlloc(trigger_region.allocator(), old.table.schema_json, target);
                    try @import("column_sequence_handoff.zig").requireOwnerReferences(alloc, sequence_source, table.schema_json, old.table.table_id, destination_attributes.value, target.sequence_handoffs);
                    if (!std.mem.eql(u8, old.table.read_schema_json, table.read_schema_json) or !std.mem.eql(u8, old.table.indexes_json, table.indexes_json)) return error.InvalidRestoreStaging;
                }
                const graph_index = try hasGraphIndex(alloc, table.indexes_json);
                if (target.empty_generation and graph_index != (target.graph_retirement_digest != null)) return error.InvalidRestoreStaging;
                if (target.graph_retirement_digest) |retirement_digest| {
                    const expected = (try graphRetirementDigest(alloc, old.table.table_id, table.table_id, table.indexes_json)) orelse return error.InvalidRestoreStaging;
                    if (!std.mem.eql(u8, &retirement_digest, &expected)) return error.InvalidRestoreStaging;
                }
                var fences_by_owner: std.AutoHashMapUnmanaged(u64, usize) = .empty;
                defer fences_by_owner.deinit(alloc);
                if (target.native_reset == null) {
                    try fences_by_owner.ensureTotalCapacity(alloc, @intCast(old.fences.len));
                    for (old.fences, 0..) |fence, ordinal| {
                        const slot = fences_by_owner.getOrPutAssumeCapacity(fence.owner_group_id);
                        if (slot.found_existing) return error.InvalidRestoreStaging;
                        slot.value_ptr.* = ordinal;
                    }
                }
                if (target.native_reset == null) for (old.ranges, target.ranges, target.generation_handoffs) |source, destination, handoff| {
                    if (!std.mem.eql(u8, source.start_key, destination.start_key) or !std.mem.eql(u8, source.end_key orelse "", destination.end_key orelse "")) return error.InvalidRestoreStaging;
                    const fence = old.fences[fences_by_owner.get(source.group_id) orelse return error.InvalidRestoreStaging];
                    if (fence.role != .rewrite_source or fence.peer_group_id != destination.group_id or fence.transition_id != std.mem.readInt(u64, self.id[0..8], .little) or fence.attempt != std.mem.readInt(u64, self.id[8..16], .little)) return error.InvalidRestoreStaging;
                    if (handoff.source_group_id != source.group_id or handoff.target_group_id != destination.group_id or
                        !handoff.source_namespace.eql(fence.namespace) or
                        std.mem.allEqual(u8, &handoff.retired_digest, 0) or
                        handoff.mappings.len > handoff.admissions.len or
                        !std.mem.eql(u8, &handoff.admissions_digest, &try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(handoff.source_namespace, handoff.admissions))) return error.InvalidRestoreStaging;
                    handoff_entry_count = std.math.add(usize, handoff_entry_count, handoff.admissions.len) catch return error.InvalidRestoreStaging;
                    if (handoff_entry_count > 4096) return error.InvalidRestoreStaging;
                    var mapped_index: usize = 0;
                    for (handoff.admissions) |entry| {
                        if (std.mem.allEqual(u8, &entry.source_scope_digest, 0)) return error.InvalidRestoreStaging;
                        const generation = entry.active_generation orelse continue;
                        const child: Target = for (self.targets) |candidate| {
                            if ((candidate.empty_generation or candidate.rewrite != null) and candidate.source_table_id == entry.child_table_id and
                                candidate.replace != null and std.mem.eql(u8, candidate.replace.?.table.name, entry.child_table_name)) break candidate;
                        } else return error.RestoreDependencyMissing;
                        const old_generation = try foreignGenerationForTableId(alloc, child, child.source_table_id, entry.constraint_name);
                        if (!std.mem.eql(u8, &generation, &old_generation)) return error.InvalidRestoreStaging;
                        var declared = false;
                        var child_schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, child.replace.?.table.schema_json);
                        defer child_schema.deinit(alloc);
                        if (child_schema.foreign_keys) |fks| for (fks.value) |fk| {
                            if (std.mem.eql(u8, fk.name, entry.constraint_name) and std.mem.eql(u8, fk.parent_table, old.table.name)) declared = true;
                        };
                        if (!declared) return error.InvalidRestoreStaging;
                        if (!try retainsForeignKey(alloc, child, entry.constraint_name, target.table.name)) continue;
                        if (mapped_index >= handoff.mappings.len) return error.InvalidRestoreStaging;
                        const mapping = handoff.mappings[mapped_index];
                        try mapping.validate();
                        const next_generation = try plannedForeignGeneration(alloc, child, entry.constraint_name);
                        if (mapping.source_child_table_id != entry.child_table_id or
                            !std.mem.eql(u8, mapping.source_child_table_name, entry.child_table_name) or
                            mapping.target_child_table_id != child.table.table_id or
                            !std.mem.eql(u8, mapping.target_child_table_name, child.table.name) or
                            !std.mem.eql(u8, mapping.constraint_name, entry.constraint_name) or
                            !std.meta.eql(mapping.source_generation, entry.active_generation) or
                            mapping.target_generation == null or
                            !std.mem.eql(u8, &mapping.target_generation.?, &next_generation) or
                            !std.mem.eql(u8, &mapping.source_scope_digest, &entry.source_scope_digest)) return error.InvalidRestoreStaging;
                        mapped_index += 1;
                    }
                    if (mapped_index != handoff.mappings.len) return error.InvalidRestoreStaging;
                };
            }
            if (!target.empty_generation and (target.graph_retirement_digest != null or (target.generation_handoffs.len != 0 and target.rewrite == null and !replacement))) return error.InvalidRestoreStaging;
            if (target.source_generation_admissions.len != 0) {
                if (target.source_table_name.len == 0 or target.source_table_name.len > 256 or
                    target.target_schema_digest == null or
                    target.source_generation_admissions.len != target.ranges.len or
                    target.source_artifacts.len != target.ranges.len)
                    return error.InvalidRestoreStaging;
                for (target.source_artifacts) |artifact| if (artifact.format != .portable) return error.InvalidRestoreStaging;
                for (target.source_generation_admissions, 0..) |range_proof, proof_index| {
                    const artifact = target.source_artifacts[proof_index];
                    if (range_proof.target_group_id != artifact.target_group_id or
                        !range_proof.source_namespace.eql(artifact.source_namespace) or
                        range_proof.mappings.len != range_proof.entries.len or
                        !std.mem.eql(u8, &range_proof.digest, &try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(range_proof.source_namespace, range_proof.entries)))
                        return error.InvalidRestoreStaging;
                    for (range_proof.entries, range_proof.mappings) |entry, mapping| {
                        try mapping.validate();
                        if (std.mem.allEqual(u8, &entry.source_scope_digest, 0)) return error.InvalidRestoreStaging;
                        const child: Target = for (self.targets) |candidate| {
                            if (candidate.source_table_id == entry.child_table_id) break candidate;
                        } else return error.RestoreDependencyMissing;
                        if (!std.mem.eql(u8, child.source_table_name, entry.child_table_name)) return error.InvalidRestoreStaging;
                        var child_schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, child.table.schema_json);
                        defer child_schema.deinit(alloc);
                        var declared = false;
                        if (child_schema.foreign_keys) |fks| for (fks.value) |fk| {
                            if (std.mem.eql(u8, fk.name, entry.constraint_name) and std.mem.eql(u8, fk.parent_table, target.source_table_name)) declared = true;
                        };
                        if (entry.active_generation) |generation| {
                            if (!declared or !std.mem.eql(u8, &generation, &try foreignGenerationForTableId(alloc, child, child.source_table_id, entry.constraint_name)))
                                return error.InvalidRestoreStaging;
                        } else if (declared) return error.InvalidRestoreStaging;
                        if (mapping.source_child_table_id != entry.child_table_id or
                            !std.mem.eql(u8, mapping.source_child_table_name, entry.child_table_name) or
                            mapping.target_child_table_id != child.table.table_id or
                            !std.mem.eql(u8, mapping.target_child_table_name, child.table.name) or
                            !std.mem.eql(u8, mapping.constraint_name, entry.constraint_name) or
                            !std.meta.eql(mapping.source_generation, entry.active_generation) or
                            !std.mem.eql(u8, &mapping.source_scope_digest, &entry.source_scope_digest) or
                            !std.meta.eql(mapping.target_generation, if (entry.active_generation != null) try plannedForeignGeneration(alloc, child, entry.constraint_name) else null))
                            return error.InvalidRestoreStaging;
                    }
                }
            } else if (target.rewrite == null and target.source_artifacts.len != 0 and target.source_artifacts[0].format == .portable) {
                // Only a relational target needs the generation-admission
                // rewrite path to carry its FK proof; a plain (non-relational)
                // portable restore has no generation semantics to prove.
                var target_schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, table.schema_json);
                defer target_schema.deinit(alloc);
                if (target_schema.storage_mode == .relational) return error.InvalidRestoreStaging;
            }
            if (target.catalog_binding) |binding| {
                if ((if (target.materialized_view) |view| binding.kind != .view or binding.id != view.id else binding.kind != .table or binding.id != table.table_id) or binding.parent_id == 0 or
                    !std.mem.eql(u8, binding.storage_name, table.name)) return error.InvalidRestoreStaging;
                try @import("antfly_local_sources").system_catalog_domain.validateTableName(binding.name);
                for (self.targets[0..index]) |previous| if (previous.catalog_binding) |other| {
                    if (binding.parent_id == other.parent_id and std.mem.eql(u8, binding.name, other.name)) return error.InvalidRestoreStaging;
                };
            }
            if (target.rewrite) |rewrite| {
                try rewrite.validate();
                if (!std.mem.eql(u8, rewrite.target_schema, table.schema_json) or !std.mem.eql(u8, rewrite.target_read_schema, table.read_schema_json) or target.replace == null or
                    (if (self.preparing_sources) target.source_artifacts.len > target.ranges.len else target.source_artifacts.len != target.ranges.len))
                    return error.InvalidRestoreStaging;
                const original = target.replace.?.table;
                if (original.table_id != target.source_table_id) return error.InvalidRestoreStaging;
                if (rewrite.column_transforms.len != 0 and !std.mem.eql(u8, rewrite.expression_schema, original.schema_json)) return error.InvalidRestoreStaging;
                if (rewrite.preserve_document and (!std.mem.eql(u8, @import("../api/tables.zig").effectiveSchemaJson(original.schema_json), @import("../api/tables.zig").effectiveSchemaJson(table.schema_json)) or !std.mem.eql(u8, original.read_schema_json, table.read_schema_json))) return error.InvalidRestoreStaging;
                // The authenticated live source definitions are retained, not
                // replaced by target JSON under the old cohort identity.
                for ([_][]const u8{ original.schema_json, original.read_schema_json }) |required| {
                    if (required.len == 0) continue;
                    for (rewrite.source_schemas) |source| {
                        if (std.mem.eql(u8, source, required)) break;
                    } else return error.InvalidRestoreStaging;
                }
                for (rewrite.source_schemas) |source| {
                    schema_bytes = std.math.add(usize, schema_bytes, source.len) catch return error.InvalidRestoreStaging;
                    if (schema_bytes > 4 * 1024 * 1024) return error.InvalidRestoreStaging;
                    var source_schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, source);
                    defer source_schema.deinit(alloc);
                    const required_mode: @TypeOf(source_schema.storage_mode) = if (rewrite.preserve_document) .document else .relational;
                    if (source_schema.storage_mode != required_mode) return error.InvalidRestoreStaging;
                }
                if (self.preparing_sources or target.rewrite_sources.len != 0) {
                    if (target.rewrite_sources.len != target.ranges.len or target.replace.?.ranges.len != target.ranges.len or target.replace.?.fences.len != target.ranges.len) return error.InvalidRestoreStaging;
                    const old = target.replace.?;
                    var rewrite_fences: std.AutoHashMapUnmanaged(u64, usize) = .empty;
                    defer rewrite_fences.deinit(alloc);
                    try rewrite_fences.ensureTotalCapacity(alloc, @intCast(old.fences.len));
                    for (old.fences, 0..) |fence, ordinal| {
                        const slot = rewrite_fences.getOrPutAssumeCapacity(fence.owner_group_id);
                        if (slot.found_existing) return error.InvalidRestoreStaging;
                        slot.value_ptr.* = ordinal;
                    }
                    for (target.rewrite_sources, target.ranges, old.ranges) |scope, destination, original_range| {
                        try scope.validate();
                        const ordinal = rewrite_fences.get(scope.fence.owner_group_id) orelse return error.InvalidRestoreStaging;
                        if (!old.fences[ordinal].eql(scope.fence)) return error.InvalidRestoreStaging;
                        if (scope.fence.role != .rewrite_source or scope.fence.namespace.table_id != target.source_table_id or
                            scope.fence.owner_group_id != original_range.group_id or scope.fence.namespace.shard_id != tables.rangeDocIdentityShardId(original_range) or
                            scope.fence.namespace.range_id != tables.rangeDocIdentityRangeId(original_range) or scope.fence.peer_group_id != destination.group_id or
                            scope.receiver_namespace.table_id != table.table_id or scope.receiver_namespace.shard_id != destination.group_id or scope.receiver_namespace.range_id != destination.group_id or
                            scope.fence.transition_id != std.mem.readInt(u64, self.id[0..8], .little) or scope.fence.attempt != std.mem.readInt(u64, self.id[8..16], .little) or
                            !std.mem.eql(u8, original_range.start_key, destination.start_key) or !std.mem.eql(u8, original_range.end_key orelse "", destination.end_key orelse "")) return error.InvalidRestoreStaging;
                    }
                }
            } else if (self.preparing_sources or target.rewrite_sources.len != 0) {
                return error.InvalidRestoreStaging;
            }
            if ((target.source_table_id == 0 and target.population == null) or table.table_id == 0 or table.table_id == target.source_table_id or
                table.name.len == 0 or (table.name.len > 255 and !(try @import("antfly_local_sources").system_catalog_domain.isRestoreTarget(table.name))) or (table.relational_retirement_json.len != 0 and target.native_drop_settlement == null) or
                target.ranges.len == 0 or target.ranges.len != table.min_ranges) return error.InvalidRestoreStaging;
            for (table.name) |byte| if (std.ascii.isControl(byte)) return error.InvalidRestoreStaging;
            for (self.targets[0..index]) |previous| {
                if ((target.source_table_id != 0 and previous.source_table_id == target.source_table_id) or previous.table.table_id == table.table_id or
                    std.mem.eql(u8, previous.table.name, table.name)) return error.InvalidRestoreStaging;
            }
            if (target.replace) |old| {
                if (old.table.table_id == 0 or old.table.table_id == table.table_id or (target.catalog_binding == null and !std.mem.eql(u8, old.table.name, table.name)) or
                    old.table.relational_retirement_json.len != 0 or old.table.restore_backup_id.len != 0) return error.InvalidRestoreStaging;
                tables.validateCompleteKeyspaceRanges(old.ranges) catch return error.InvalidRestoreStaging;
                old_range_count += old.ranges.len;
                if (old_range_count > 4096 or old.ranges.len == 0) return error.InvalidRestoreStaging;
                for (old.ranges) |range| if (range.table_id != old.table.table_id or range.restore_backup_id.len != 0) return error.InvalidRestoreStaging;
                if (old.fences.len != 0) {
                    if (old.fences.len != old.ranges.len) return error.InvalidRestoreStaging;
                    var ranges: std.AutoHashMapUnmanaged(u64, usize) = .empty;
                    defer ranges.deinit(alloc);
                    try ranges.ensureTotalCapacity(alloc, @intCast(old.ranges.len));
                    for (old.ranges, 0..) |range, ordinal| ranges.putAssumeCapacityNoClobber(range.group_id, ordinal);
                    for (old.fences) |fence| {
                        _ = try fence.encode();
                        const match = ranges.fetchRemove(fence.owner_group_id) orelse return error.InvalidRestoreStaging;
                        const range = old.ranges[match.value];
                        if (fence.namespace.table_id != old.table.table_id or
                            tables.rangeDocIdentityShardId(range) != fence.namespace.shard_id or
                            tables.rangeDocIdentityRangeId(range) != fence.namespace.range_id) return error.InvalidRestoreStaging;
                    }
                }
                for (self.targets) |candidate| if (candidate.table.table_id == old.table.table_id) return error.InvalidRestoreStaging;
            }
            // New target identities must be disjoint from the whole source
            // cohort, not merely from their corresponding source table.
            for (self.targets) |source| if (source.source_table_id == table.table_id) return error.InvalidRestoreStaging;
            range_count = std.math.add(usize, range_count, target.ranges.len) catch return error.InvalidRestoreStaging;
            schema_bytes = std.math.add(usize, schema_bytes, table.schema_json.len +| table.read_schema_json.len +| table.indexes_json.len) catch return error.InvalidRestoreStaging;
            if (range_count > 4096 or schema_bytes > 4 * 1024 * 1024) return error.InvalidRestoreStaging;
            tables.validateCompleteKeyspaceRanges(target.ranges) catch return error.InvalidRestoreStaging;
            if (target.source_artifacts.len != 0) {
                if (!self.preparing_sources and target.source_artifacts.len != target.ranges.len) return error.InvalidRestoreStaging;
                var target_owners: std.AutoHashMapUnmanaged(u64, void) = .empty;
                defer target_owners.deinit(alloc);
                try target_owners.ensureTotalCapacity(alloc, @intCast(target.ranges.len));
                for (target.ranges) |range| {
                    if (target_owners.getOrPutAssumeCapacity(range.group_id).found_existing) return error.InvalidRestoreStaging;
                }
                var rewrite_pins: std.AutoHashMapUnmanaged(Digest, void) = .empty;
                defer rewrite_pins.deinit(alloc);
                try rewrite_pins.ensureTotalCapacity(alloc, @intCast(target.rewrite_sources.len));
                for (target.rewrite_sources) |source| _ = rewrite_pins.getOrPutAssumeCapacity(source.pin());

                for (target.source_artifacts) |artifact| {
                    if (artifact.repository_schema_digest != null and (artifact.cohort_seal != null or artifact.rewrite != null)) return error.InvalidRestoreStaging;
                    if (target.rewrite) |rewrite| {
                        if (artifact.repository_schema_digest != null or artifact.format != .portable or artifact.cohort_seal != null) return error.InvalidRestoreStaging;
                        const binding = artifact.rewrite orelse return error.InvalidRestoreStaging;
                        try binding.validate();
                        const source_scope = binding.source_scope orelse return error.InvalidRestoreStaging;
                        if (!source_scope.fence.namespace.eql(artifact.source_namespace) or source_scope.receiver_namespace.table_id != table.table_id or source_scope.receiver_namespace.shard_id != artifact.target_group_id or source_scope.receiver_namespace.range_id != artifact.target_group_id)
                            return error.InvalidRestoreStaging;
                        if (source_scope.fence.transition_id != std.mem.readInt(u64, self.id[0..8], .little) or
                            source_scope.fence.attempt != std.mem.readInt(u64, self.id[8..16], .little)) return error.InvalidRestoreStaging;
                        if (!std.mem.eql(u8, &rewrite.program_digest, &binding.program_digest)) return error.InvalidRestoreStaging;
                        if (target.rewrite_sources.len != 0 and !rewrite_pins.contains(source_scope.pin())) return error.InvalidRestoreStaging;
                    } else if (artifact.rewrite != null) return error.InvalidRestoreStaging;
                    if (artifact.source_namespace.table_id != target.source_table_id or artifact.source_namespace.shard_id == 0 or artifact.source_namespace.range_id == 0 or
                        artifact.snapshot_path.len == 0 or artifact.snapshot_path.len > 4096 or std.mem.allEqual(u8, &artifact.artifact_sha256, 0)) return error.InvalidRestoreStaging;
                    if (!target_owners.remove(artifact.target_group_id)) return error.InvalidRestoreStaging;
                }
            }
            for (target.ranges) |range| {
                try @import("antfly_local_sources").common_group_ids.requireDataGroupId(range.group_id);
                // Fresh restore owners use the canonical new-group namespace;
                // aliases imported from a source split must never survive.
                if (range.table_id != table.table_id or range.range_id != range.group_id or
                    range.doc_identity_shard_id != range.group_id or range.doc_identity_range_id != range.group_id) return error.InvalidRestoreStaging;
                const existing = try group_ids.getOrPut(alloc, range.group_id);
                if (existing.found_existing) return error.InvalidRestoreStaging;
            }
            try @import("antfly_local_sources").schema_restore_migration.validate(alloc, table.schema_json, table.read_schema_json);
            for ([_][]const u8{ table.schema_json, table.read_schema_json }) |schema_json| {
                if (schema_json.len == 0) continue;
                var schema = try @import("antfly_local_sources").schema_mod.parseValidatedTableSchema(alloc, schema_json);
                defer schema.deinit(alloc);
                if (target.rewrite) |rewrite| {
                    const required_mode: @TypeOf(schema.storage_mode) = if (rewrite.preserve_document) .document else .relational;
                    if (schema.storage_mode != required_mode) return error.InvalidRestoreStaging;
                }
                if (schema.foreign_keys) |foreign_keys| for (foreign_keys.value) |fk| {
                    const selected_parent: ?Target = for (self.targets) |candidate| {
                        const lookup_name = if (target.source_generation_admissions.len != 0) candidate.source_table_name else candidate.table.name;
                        if (std.mem.eql(u8, lookup_name, fk.parent_table)) break candidate;
                    } else null;
                    if (selected_parent) |planned_parent| if (planned_parent.empty_generation) {
                        if (!target.empty_generation or target.replace == null) return error.RestoreDependencyMissing;
                        // Every physical parent range must attest the old
                        // active generation. A selected child declaration
                        // without a corresponding accepted scope is not a
                        // dependency-closed handoff, even if its schema is
                        // otherwise valid.
                        const source_generation = try foreignGenerationForTableId(alloc, target, target.source_table_id, fk.name);
                        for (planned_parent.generation_handoffs) |handoff| {
                            const present = for (handoff.admissions) |entry| {
                                if (entry.child_table_id == target.source_table_id and
                                    std.mem.eql(u8, entry.child_table_name, target.replace.?.table.name) and
                                    std.mem.eql(u8, entry.constraint_name, fk.name) and
                                    entry.active_generation != null and
                                    std.mem.eql(u8, &entry.active_generation.?, &source_generation)) break true;
                            } else false;
                            if (!present) return error.RestoreDependencyMissing;
                        }
                    };
                    const parent = if (selected_parent) |selected| selected.table else blk: {
                        for (self.external_fk_parents) |external| if (std.mem.eql(u8, external.table.name, fk.parent_table)) {
                            for (external.foreign_keys) |foreign| if (foreign.child_table_id == target.source_table_id and std.mem.eql(u8, foreign.constraint_name, fk.name)) break :blk external.table;
                            return error.RestoreDependencyMissing;
                        };
                        return error.RestoreDependencyMissing;
                    };
                    // Portable artifacts contain the source FK schema. A
                    // destination parent rename needs an explicit schema
                    // rewrite, not merely a remapped admission identity.
                    if (target.source_generation_admissions.len != 0 and
                        !std.mem.eql(u8, parent.name, fk.parent_table)) return error.RestoreDependencyMissing;
                    // The immutable target overlay and unchanged external
                    // parents are rejoined to real metadata at admission.
                    // Class checks belong here too, before any reservation,
                    // so a forged private plan cannot bypass SQL ingress.
                    try records.RelationPersistence.requireForeignKeyClasses(table.sql_persistence, parent.sql_persistence);
                    try @import("antfly_local_sources").schema_relational_foreign_key_target.validate(alloc, schema_json, parent.name, parent.schema_json);
                    // Repository portable backups restore accepted-generation
                    // proofs. Live rewrites instead bind authenticated source
                    // pins/certificates above and rebuild claims behind the
                    // cohort validation and final-cut barriers. Their decoder
                    // artifacts must not import source admission authority.
                    if (target.rewrite == null and target.source_artifacts.len != 0 and target.source_artifacts[0].format == .portable) {
                        const selected = selected_parent orelse return error.RestoreDependencyMissing;
                        if (selected.source_generation_admissions.len == 0) return error.RestoreSourceProofMissing;
                        const source_generation = try foreignGenerationForTableId(alloc, target, target.source_table_id, fk.name);
                        for (selected.source_generation_admissions) |range_proof| {
                            const found = for (range_proof.entries) |entry| {
                                if (entry.child_table_id == target.source_table_id and
                                    std.mem.eql(u8, entry.child_table_name, target.source_table_name) and
                                    std.mem.eql(u8, entry.constraint_name, fk.name) and
                                    entry.active_generation != null and
                                    std.mem.eql(u8, &entry.active_generation.?, &source_generation)) break true;
                            } else false;
                            if (!found) return error.RestoreSourceProofMissing;
                        }
                        _ = try plannedForeignGeneration(alloc, target, fk.name);
                    }
                };
            }
        }
    }

    pub fn digest(self: Plan, alloc: std.mem.Allocator) !Digest {
        const bytes = try std.json.Stringify.valueAlloc(alloc, self, .{});
        defer alloc.free(bytes);
        if (bytes.len > max_encoded_bytes) return error.InvalidRestoreStaging;
        var value: Digest = undefined;
        std.crypto.hash.Blake3.hash(bytes, &value, .{});
        return value;
    }

    /// Identity before source pin acquisition. Only authenticated artifact
    /// receipts and their aggregate digest may change when freezing the plan.
    pub fn rewriteIntentDigest(self: Plan, alloc: std.mem.Allocator) !Digest {
        const targets = try alloc.dupe(Target, self.targets);
        defer alloc.free(targets);
        for (targets) |*target| {
            if (target.rewrite == null or target.rewrite_sources.len != target.ranges.len) return error.InvalidRestoreStaging;
            target.source_artifacts = &.{};
        }
        var draft = self;
        draft.targets = targets;
        draft.preparing_sources = true;
        draft.cohort_digest = @splat(0);
        return draft.digest(alloc);
    }
};

/// Recompute one exact old-owner graph scope from immutable metadata.
pub fn graphSealScopeForOldRange(
    alloc: std.mem.Allocator,
    plan: Plan,
    plan_digest: Digest,
    target: Target,
    old_range: records.RangeRecord,
) !?@import("antfly_local_sources").storage_db_graph_retirement_seal.Scope {
    const declared = target.graph_retirement_digest orelse return null;
    const old = target.replace orelse return error.InvalidRestoreStaging;
    if (!target.empty_generation or old_range.table_id != old.table.table_id or
        (target.schema_only_snapshot == null and target.source_table_id != old.table.table_id)) return error.InvalidRestoreStaging;
    const config_digest = (try @import("antfly_local_sources").storage_db_graph_retirement_config.fromMetadata(alloc, old.table.indexes_json)) orelse return error.InvalidRestoreStaging;
    const v2 = @import("antfly_local_sources").storage_db_graph_retirement_config.retirementDigest(old.table.table_id, target.table.table_id, config_digest);
    if (!std.mem.eql(u8, &declared, &v2)) return error.InvalidRestoreStaging;
    const fence = for (old.fences) |candidate| {
        if (candidate.owner_group_id == old_range.group_id) break candidate;
    } else return error.InvalidRestoreStaging;
    const range_id = if (old_range.range_id == 0) old_range.group_id else old_range.range_id;
    if (fence.namespace.range_id != tables.rangeDocIdentityRangeId(old_range) or
        fence.owner_group_id != old_range.group_id or range_id == 0) return error.InvalidRestoreStaging;
    const scope: @import("antfly_local_sources").storage_db_graph_retirement_seal.Scope = .{
        .fence = fence,
        .plan_id = plan.id,
        .plan_digest = plan_digest,
        .target_table_id = target.table.table_id,
        .graph_config_digest = config_digest,
    };
    try scope.validate();
    return scope;
}

pub fn generationHandoffForOldRange(target: Target, old_range: records.RangeRecord) !?GenerationHandoffRange {
    if (target.generation_handoffs.len == 0) return null;
    const old = target.replace orelse return error.InvalidRestoreStaging;
    if (old.ranges.len != target.generation_handoffs.len) return error.InvalidRestoreStaging;
    for (old.ranges, target.generation_handoffs) |candidate, handoff| {
        if (candidate.group_id != old_range.group_id) continue;
        if (candidate.table_id != old_range.table_id or handoff.source_group_id != candidate.group_id or
            handoff.source_namespace.table_id != old.table.table_id) return error.InvalidRestoreStaging;
        return handoff;
    }
    return error.InvalidRestoreStaging;
}

/// Exact logical metadata identity of a fenced, read-indexed source preview.
/// The durable Raft seal and applied watermark are checked separately before
/// old_fenced. This receipt only allows the reversible validating phase to
/// enter cutover after all source summaries match the immutable Plan.
pub fn generationHandoffPreflightDigest(fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence, plan_digest: Digest, handoff: GenerationHandoffRange) !Digest {
    if (!handoff.source_namespace.eql(fence.namespace) or handoff.source_group_id != fence.owner_group_id) return error.InvalidRestoreStaging;
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly empty generation source preflight v1");
    hash.update(&try fence.encode());
    hash.update(&plan_digest);
    hash.update(&handoff.admissions_digest);
    hash.update(&handoff.retired_digest);
    var number: [8]u8 = undefined;
    std.mem.writeInt(u64, &number, handoff.retired_count, .little);
    hash.update(&number);
    var result: Digest = undefined;
    hash.final(&result);
    return result;
}

pub fn generationHandoffSealDigest(fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence, plan_digest: Digest, handoff: GenerationHandoffRange) !Digest {
    if (!handoff.source_namespace.eql(fence.namespace) or handoff.source_group_id != fence.owner_group_id) return error.InvalidRestoreStaging;
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly empty generation source sealed v1");
    hash.update(&try fence.encode());
    hash.update(&plan_digest);
    hash.update(&handoff.admissions_digest);
    hash.update(&handoff.retired_digest);
    var number: [8]u8 = undefined;
    std.mem.writeInt(u64, &number, handoff.retired_count, .little);
    hash.update(&number);
    var result: Digest = undefined;
    hash.final(&result);
    return result;
}

pub fn predecessorCancelDigest(fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence) !Digest {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("restore old owner canceled v1");
    hash.update(&try fence.encode());
    var digest: Digest = undefined;
    hash.final(&digest);
    return digest;
}

/// One old_fenced receipt must prove both protocols when a graph index and
/// accepted FK generations coexist on the same retired physical owner.
pub fn generationHandoffOldFenceDigest(fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence, handoff_seal_digest: Digest, graph_seal_digest: ?Digest) !Digest {
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly old owner graph and generation handoff v1");
    hash.update(&try fence.encode());
    hash.update(&handoff_seal_digest);
    hash.update(if (graph_seal_digest) |digest| &digest else &(@as([32]u8, @splat(0))));
    var result: Digest = undefined;
    hash.final(&result);
    return result;
}

/// The immutable row populations published by one SQL catalog transaction.
pub const SqlPopulationLineage = struct {
    logical_resource_id: u64,
    predecessor_table_id: ?u64,
    table_id: u64,
    write_version: u64,
    frozen: ?@import("antfly_local_sources").storage_db_relational_frozen_contract.Binding,
};

pub const Job = struct {
    plan: Plan,
    plan_digest: Digest,
    state: State = .importing,
    revision: u64 = 1,
    completed_owners: u32 = 0,
    published_owners: u32 = 0,

    /// Both released coordinators recorded the named connection and location
    /// on a provider reservation. Local staging plans cannot opt into it.
    pub fn hasReleasedPublicationSource(self: *const Job) bool {
        return self.plan.hasReleasedPublicationSource();
    }

    /// Released backup workers reserved a sealed cohort before the catalog
    /// acquired statement timelines. Never rewrite their job, owner scope or
    /// receipt digest. A new publication may propose a fresh destination
    /// roster, recomputed here from that exact immutable plan at both ends.
    pub fn releasedPublicationPlan(self: *const Job, arena: std.mem.Allocator, incarnation: [32]u8) !?Plan {
        const original = &self.plan;
        if (!try original.releasedCohort()) return null;
        if (std.mem.allEqual(u8, &incarnation, 0)) return error.InvalidRestoreStaging;
        try self.validateRetained(arena);
        const targets = (try original.releasedPublicationTargets(arena)) orelse return null;
        var publication = original.*;
        publication.expected_incarnation = incarnation;
        publication.targets = targets;
        return publication;
    }

    /// Validate a retained metadata job, never a reserve command supplied by
    /// a caller. The digest includes catalog custody and both image bindings.
    pub fn validateRetained(self: Job, alloc: std.mem.Allocator) !void {
        if (!std.mem.eql(u8, &self.plan_digest, &try self.plan.digest(alloc))) return error.InvalidRestoreStaging;
        if (self.plan.catalog_binding != null) {
            try self.plan.validateRetainedCatalogShape(alloc);
        } else {
            try self.plan.validate(alloc);
        }
    }

    /// Project one exact owner from the published job selected by its immutable
    /// group reservation. Ordinary restores and rewrites carry no SQL
    /// snapshot visibility exception.
    pub fn publishedSqlPopulation(self: Job, alloc: std.mem.Allocator, table_id: u64, group_id: u64) !?SqlPopulationLineage {
        if (self.state != .published or self.plan.catalog_binding == null) return null;
        const target = for (self.plan.targets) |candidate| {
            if (candidate.table.table_id == table_id) break candidate;
        } else return null;
        const logical = target.catalog_binding orelse return error.InvalidRestoreStaging;
        if (logical.kind != .table) return null;
        const population = target.population orelse return null;
        const range = for (target.ranges) |candidate| {
            if (candidate.group_id == group_id) break candidate;
        } else return null;
        const predecessor = if (target.replace) |before| before.table.table_id else null;
        if (predecessor) |id| {
            if (id == 0 or id == table_id or id != target.source_table_id) return error.InvalidRestoreStaging;
        } else if (target.source_table_id != 0) return error.InvalidRestoreStaging;
        const scope = try ownerScope(alloc, self.plan, self.plan_digest, target, range);
        return .{
            .logical_resource_id = logical.id,
            .predecessor_table_id = predecessor,
            .table_id = scope.target_namespace.table_id,
            .write_version = population.write_version,
            .frozen = scope.frozen_base,
        };
    }

    pub fn nativeJsonSkipField(self: Job, comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "published_owners") and self.published_owners == 0;
    }

    pub fn jsonStringify(self: Job, jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, jw);
    }
};

const OwnerContract = @import("antfly_local_sources").storage_db_restore_staging_contract;
const Population = @import("antfly_local_sources").storage_db_relational_population_contract;

fn populationOwnerScope(plan: Plan, plan_digest: Digest, target: Target, range: records.RangeRecord, capture: Population.Capture, schema_digest: Digest) !OwnerContract.Scope {
    if (range.table_id != target.table.table_id) return error.InvalidRestoreStaging;
    const binding = capture.forPartition(tables.rangeDocIdentityShardId(range));
    const intent = if (binding.transaction_rows) |rows| intent: {
        const catalog = plan.catalog_binding orelse return error.InvalidRestoreStaging;
        if (!std.mem.eql(u8, &catalog.transaction, &rows.transaction)) return error.InvalidRestoreStaging;
        break :intent catalog.intent_digest;
    } else null;
    return .{
        .plan_id = plan.id,
        .plan_digest = plan_digest,
        .source_artifact_digest = try binding.digest(),
        .source_namespace = .{ .table_id = 0, .shard_id = 0, .range_id = 0 },
        .target_namespace = .{ .table_id = target.table.table_id, .shard_id = tables.rangeDocIdentityShardId(range), .range_id = tables.rangeDocIdentityRangeId(range) },
        .target_schema_digest = schema_digest,
        .catalog_intent_digest = intent,
        .population = binding,
    };
}

fn frozenOwnerScope(plan: Plan, plan_digest: Digest, target: Target, range: records.RangeRecord) !OwnerContract.Scope {
    const image = target.frozen_population orelse return error.InvalidRestoreStaging;
    const scope = try populationOwnerScope(plan, plan_digest, target, range, image.capture, image.capture.target_schema);
    const rows = scope.population.?.transaction_rows orelse return error.InvalidRestoreStaging;
    if (rows.image != .frozen) return error.InvalidRestoreStaging;
    try scope.validate();
    return scope;
}

/// One canonical derivation shared by metadata provisioning and the restore
/// coordinator. Hash the encoded runtime schema, not the public JSON spelling.
pub fn ownerScope(alloc: std.mem.Allocator, plan: Plan, plan_digest: Digest, target: Target, range: records.RangeRecord) !@import("antfly_local_sources").storage_db_restore_staging_contract.Scope {
    if (range.table_id != target.table.table_id) return error.InvalidRestoreStaging;
    if (target.population) |capture| {
        var scope = try populationOwnerScope(plan, plan_digest, target, range, capture, target.target_schema_digest orelse capture.target_schema);
        if (target.frozen_population != null) {
            const frozen = @import("antfly_local_sources").storage_db_relational_frozen_contract;
            scope.frozen_base = try frozen.Binding.fromScope(try frozenOwnerScope(plan, plan_digest, target, range));
        }
        return scope;
    }
    const schema_digest = target.target_schema_digest orelse try runtimeSchemaDigestForTable(alloc, target.table.schema_json);

    if (target.schema_only_snapshot != null) {
        const origin = (try nativeEmptyOriginForTarget(plan, plan_digest, target)) orelse return error.InvalidRestoreStaging;
        return .{ .plan_id = plan.id, .plan_digest = plan_digest, .source_artifact_digest = @splat(0), .source_namespace = .{ .table_id = 0, .shard_id = 0, .range_id = 0 }, .target_namespace = .{ .table_id = target.table.table_id, .shard_id = tables.rangeDocIdentityShardId(range), .range_id = tables.rangeDocIdentityRangeId(range) }, .target_schema_digest = schema_digest, .empty_generation = true, .native_empty_origin = origin };
    }
    if (target.empty_generation) {
        const old = target.replace orelse return error.InvalidRestoreStaging;
        const source = for (old.ranges) |item| {
            if (std.mem.eql(u8, item.start_key, range.start_key) and std.mem.eql(u8, item.end_key orelse "", range.end_key orelse "")) break item;
        } else return error.InvalidRestoreStaging;
        return .{
            .plan_id = plan.id,
            .plan_digest = plan_digest,
            .source_artifact_digest = @splat(0),
            .source_namespace = .{ .table_id = old.table.table_id, .shard_id = tables.rangeDocIdentityShardId(source), .range_id = tables.rangeDocIdentityRangeId(source) },
            .target_namespace = .{ .table_id = target.table.table_id, .shard_id = tables.rangeDocIdentityShardId(range), .range_id = tables.rangeDocIdentityRangeId(range) },
            .target_schema_digest = schema_digest,
            .empty_generation = true,
            .native_empty_origin = try nativeEmptyOriginForTarget(plan, plan_digest, target),
            .graph_retirement_digest = target.graph_retirement_digest,
        };
    }
    const artifact = for (target.source_artifacts) |source| {
        if (source.target_group_id == range.group_id) break source;
    } else return error.RestoreSourceProofMissing;
    return .{
        .plan_id = plan.id,
        .plan_digest = plan_digest,
        .source_artifact_digest = artifact.artifact_sha256,
        .source_descriptor_digest = try artifact.digest(alloc),
        .source_namespace = artifact.source_namespace,
        .target_namespace = .{ .table_id = target.table.table_id, .shard_id = tables.rangeDocIdentityShardId(range), .range_id = tables.rangeDocIdentityRangeId(range) },
        .target_schema_digest = schema_digest,
        .preserve_artifacts = artifact.rewrite == null,
        .audience_bindings = plan.audience_bindings,
        .rewrite = artifact.rewrite,
    };
}

pub const MappedGenerationAdmission = struct {
    command: @import("antfly_local_sources").storage_db_restore_staging_contract.InstallGenerationAdmissions,
    expected_receipt_digest: Digest,

    pub fn deinit(self: *@This(), _: std.mem.Allocator) void {
        self.* = undefined;
    }
};

/// One bounded projection for snapshot provisioning and cold RPC recovery.
/// Callers already hold the validated immutable plan and an owner ordinal;
/// never rediscover its proof by scanning the entire cohort.
/// Historical rows use the same owner namespace to identify the logical
/// partition. Their scope selects a separate store with encoded tuple bounds.
pub fn frozenOwnerBootstrap(a: std.mem.Allocator, plan: Plan, plan_digest: Digest, target: Target, index: usize) !OwnerContract.OwnerBootstrap {
    if (index >= target.ranges.len) return error.InvalidRestoreStaging;
    const image = target.frozen_population orelse return error.InvalidRestoreStaging;
    const range = target.ranges[index];
    const bootstrap: OwnerContract.OwnerBootstrap = .{
        .scope = try frozenOwnerScope(plan, plan_digest, target, range),
        .table_name = target.table.name,
        .schema_json = image.schema_json,
        .indexes_json = "{}",
        .byte_range = try Population.frozen_key.physicalRange(a, .{ .start = range.start_key, .end = range.end_key orelse "" }),
    };
    errdefer if (bootstrap.byte_range.start.len != 0) a.free(bootstrap.byte_range.start);
    errdefer if (bootstrap.byte_range.end.len != 0) a.free(bootstrap.byte_range.end);
    try bootstrap.validate();
    return bootstrap;
}

pub fn ownerBootstrapForScope(a: std.mem.Allocator, plan: Plan, plan_digest: Digest, target: Target, index: usize, expected: Digest) !OwnerContract.OwnerBootstrap {
    if (index >= target.ranges.len) return error.InvalidRestoreStaging;
    const range = target.ranges[index];
    if (target.frozen_population != null) {
        const frozen = try frozenOwnerScope(plan, plan_digest, target, range);
        if (std.mem.eql(u8, &frozen.digest(), &expected))
            return frozenOwnerBootstrap(a, plan, plan_digest, target, index);
    }
    const current = try ownerBootstrapForRangeIndex(a, plan, plan_digest, target, index);
    if (!std.mem.eql(u8, &current.scope.digest(), &expected)) return error.RestoreStagingScopeChanged;
    return current;
}

pub fn ownerBootstrapForRangeIndex(alloc: std.mem.Allocator, plan: Plan, plan_digest: Digest, target: Target, index: usize) !@import("antfly_local_sources").storage_db_restore_staging_contract.OwnerBootstrap {
    const contract = @import("antfly_local_sources").storage_db_restore_staging_contract;
    if (index >= target.ranges.len) return error.InvalidRestoreStaging;
    const range = target.ranges[index];
    const scope = try ownerScope(alloc, plan, plan_digest, target, range);
    var bootstrap: contract.OwnerBootstrap = .{
        .scope = scope,
        .table_name = target.table.name,
        .schema_json = target.table.schema_json,
        .read_schema_json = target.table.read_schema_json,
        .indexes_json = target.table.indexes_json,
        .byte_range = .{ .start = range.start_key, .end = range.end_key orelse "" },
    };
    if (try nativeEmptyOriginForTarget(plan, plan_digest, target)) |origin| {
        const command = try nativeEmptyInstallForRangeAlloc(alloc, plan, plan_digest, target, range);
        bootstrap.native_empty_source = .{ .origin = origin, .expected_install_digest = try command.digest() };
    }
    if (target.generation_handoffs.len != 0) {
        if (index >= target.generation_handoffs.len) return error.InvalidRestoreStaging;
        const handoff = target.generation_handoffs[index];
        if (handoff.target_group_id != range.group_id) return error.InvalidRestoreStaging;
        const command: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.GenerationHandoffInstall = .{
            .scope = scope.digest(),
            .source_summary_digest = handoff.admissions_digest,
            .retired_digest = handoff.retired_digest,
            .retired_count = handoff.retired_count,
            .mappings = handoff.mappings,
        };
        bootstrap.empty_generation_handoff = .{ .source_summary_digest = command.source_summary_digest, .retired_digest = command.retired_digest, .retired_count = command.retired_count, .expected_install_receipt_digest = try @import("antfly_local_sources").storage_db_empty_generation_handoff.installReceiptDigest(command) };
    }
    if (target.source_generation_admissions.len != 0) {
        // Repository artifact order need not equal keyspace range order.
        const proof = for (target.source_generation_admissions) |candidate| {
            if (candidate.target_group_id == range.group_id) break candidate;
        } else return error.InvalidRestoreStaging;
        bootstrap.source_generation_proof_digest = proof.digest;
        if (proof.entries.len != 0) {
            const command: contract.InstallGenerationAdmissions = .{ .scope = scope.digest(), .source_summary_digest = proof.digest, .mappings = proof.mappings };
            bootstrap.generation_admission = .{ .source_summary_digest = proof.digest, .expected_receipt_digest = try contract.admissionReceiptDigest(command) };
        }
    }
    try bootstrap.validate();
    return bootstrap;
}

pub const MappedEmptyGenerationHandoff = struct {
    command: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.GenerationHandoffInstall,
    expected_receipt_digest: Digest,

    pub fn requireReceipt(
        self: MappedEmptyGenerationHandoff,
        namespace: @import("antfly_local_sources").storage_db_doc_identity.Namespace,
        installed: @import("antfly_local_sources").storage_db_restore_staging_contract.GenerationAdmissionReceipt,
    ) !Digest {
        try (try installed.position()).requireNamespace(namespace);
        if (!std.meta.eql(installed.scope, self.command.scope) or
            !std.meta.eql(installed.source_summary_digest, self.command.source_summary_digest) or
            !std.meta.eql(installed.logical_digest, self.expected_receipt_digest)) return error.RestoreSourceProofMissing;
        return installed.logical_digest;
    }
};

pub fn mappedEmptyGenerationHandoffForGroup(alloc: std.mem.Allocator, plan: Plan, plan_digest: Digest, group_id: u64) !?MappedEmptyGenerationHandoff {
    for (plan.targets) |target| {
        if (target.generation_handoffs.len == 0) continue;
        if (target.ranges.len != target.generation_handoffs.len) return error.InvalidRestoreStaging;
        for (target.ranges, target.generation_handoffs) |range, handoff| {
            if (range.group_id != group_id) continue;
            if (handoff.target_group_id != group_id) return error.InvalidRestoreStaging;
            const scope = try ownerScope(alloc, plan, plan_digest, target, range);
            const command: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.GenerationHandoffInstall = .{
                .scope = scope.digest(),
                .source_summary_digest = handoff.admissions_digest,
                .retired_digest = handoff.retired_digest,
                .retired_count = handoff.retired_count,
                .mappings = handoff.mappings,
            };
            return .{ .command = command, .expected_receipt_digest = try @import("antfly_local_sources").storage_db_empty_generation_handoff.installReceiptDigest(command) };
        }
    }
    return null;
}

/// A catalog-bound replacement populated from the current transaction rows
/// publishes a new generation of the replaced relation, like an empty
/// generation or a rewrite, so it keeps that relation's SQL identity.
pub fn isCatalogPopulationReplacement(plan: Plan, target: Target) bool {
    const capture = target.population orelse return false;
    const rows = capture.transaction_rows orelse return false;
    return plan.catalog_binding != null and target.replace != null and rows.image == .current;
}

pub fn preservesLogicalRelationId(plan: Plan, target: Target) bool {
    return target.replace != null and target.schema_only_snapshot == null and
        (target.empty_generation or target.rewrite != null or isCatalogPopulationReplacement(plan, target));
}

pub fn emptyGenerationDestinationFence(plan: Plan, target: Target, range: records.RangeRecord, handoff: GenerationHandoffRange, scope: @import("antfly_local_sources").storage_db_restore_staging_contract.Scope) !@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence {
    const catalog_replacement = isCatalogPopulationReplacement(plan, target) and scope.isCatalogCurrentPopulation();
    if (!(target.empty_generation or target.rewrite != null or catalog_replacement) or range.group_id != handoff.target_group_id or
        handoff.source_group_id == 0 or !scope.target_namespace.eql(.{
        .table_id = target.table.table_id,
        .shard_id = tables.rangeDocIdentityShardId(range),
        .range_id = tables.rangeDocIdentityRangeId(range),
    })) return error.InvalidRestoreStaging;
    const fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence = .{
        .transition_id = std.mem.readInt(u64, plan.id[0..8], .little),
        .attempt = std.mem.readInt(u64, plan.id[8..16], .little),
        .peer_group_id = handoff.source_group_id,
        .owner_group_id = range.group_id,
        .role = .rewrite_destination,
        .namespace = scope.target_namespace,
        .catalog_digest = scope.target_schema_digest,
    };
    _ = try fence.encode();
    return fence;
}

/// The same immutable staged plan drives hidden-owner bootstrap, coordinator
/// requests, and metadata receipt validation. Source scopes are proof only;
/// fresh child IDs and FK generations are recomputed from the target plan.
pub fn mappedGenerationAdmissionsForGroupAlloc(alloc: std.mem.Allocator, plan: Plan, plan_digest: Digest, group_id: u64) !?MappedGenerationAdmission {
    const contract = @import("antfly_local_sources").storage_db_restore_staging_contract;
    const parent: Target = parent: {
        for (plan.targets) |target| for (target.ranges) |range| {
            if (range.group_id == group_id) break :parent target;
        };
        return error.InvalidRestoreStaging;
    };
    if (parent.source_generation_admissions.len == 0) return null;
    const range = for (parent.ranges) |candidate| {
        if (candidate.group_id == group_id) break candidate;
    } else return error.InvalidRestoreStaging;
    const range_proof = for (parent.source_generation_admissions) |candidate| {
        if (candidate.target_group_id == group_id) break candidate;
    } else return error.InvalidRestoreStaging;
    if (range_proof.entries.len == 0) return null;
    const scope = try ownerScope(alloc, plan, plan_digest, parent, range);
    if (range_proof.mappings.len != range_proof.entries.len) return error.InvalidRestoreStaging;
    const command: contract.InstallGenerationAdmissions = .{ .scope = scope.digest(), .source_summary_digest = range_proof.digest, .mappings = range_proof.mappings };
    return .{ .command = command, .expected_receipt_digest = try contract.admissionReceiptDigest(command) };
}

pub const ExpectedGenerationAdmission = @import("antfly_local_sources").storage_db_restore_staging_contract.GenerationAdmissionExpectation;

/// The source-proof check is independent of installing a target admission:
/// an empty sealed portable range still has an authenticated summary digest.
pub fn sourceGenerationProofDigestForGroup(plan: Plan, group_id: u64) !?Digest {
    for (plan.targets) |target| {
        for (target.ranges) |range| {
            if (range.group_id != group_id) continue;
            if (target.source_generation_admissions.len == 0) return null;
            for (target.source_generation_admissions) |proof| {
                if (proof.target_group_id == group_id) return proof.digest;
            }
            return error.InvalidRestoreStaging;
        }
    }
    return error.InvalidRestoreStaging;
}

pub fn expectedGenerationAdmissionReceiptForGroup(alloc: std.mem.Allocator, plan: Plan, plan_digest: Digest, group_id: u64) !?ExpectedGenerationAdmission {
    var mapped = (try mappedGenerationAdmissionsForGroupAlloc(alloc, plan, plan_digest, group_id)) orelse return null;
    defer mapped.deinit(alloc);
    return .{ .source_summary_digest = mapped.command.source_summary_digest, .expected_receipt_digest = mapped.expected_receipt_digest };
}

test "relational integrity restore staging sealed portable empty source admission still projects namespace-bound proof" {
    const namespace: @import("antfly_local_sources").storage_db_doc_identity_namespace.Namespace = .{ .table_id = 9, .shard_id = 10, .range_id = 11 };
    const proof_digest = try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(namespace, &.{});
    const ranges = [_]records.RangeRecord{.{ .table_id = 20, .group_id = 30, .range_id = 30, .doc_identity_shard_id = 30, .doc_identity_range_id = 30, .start_key = "" }};
    const proofs = [_]SourceRangeGenerationAdmissions{.{ .target_group_id = 30, .source_namespace = namespace, .entries = &.{}, .digest = proof_digest }};
    const targets = [_]Target{.{ .source_table_id = 9, .source_table_name = "parent", .table = .{ .table_id = 20, .name = "parent", .schema_json = "{}" }, .ranges = &ranges, .source_generation_admissions = &proofs }};
    const plan: Plan = .{ .id = @splat(1), .cohort_digest = @splat(2), .targets = &targets };
    try std.testing.expectEqualDeep(proof_digest, (try sourceGenerationProofDigestForGroup(plan, 30)).?);
    try std.testing.expect((try expectedGenerationAdmissionReceiptForGroup(std.testing.allocator, plan, @splat(3), 30)) == null);
    try std.testing.expectError(error.InvalidRestoreStaging, sourceGenerationProofDigestForGroup(plan, 31));
    const plain_targets = [_]Target{.{ .source_table_id = 9, .table = .{ .table_id = 20, .name = "parent", .schema_json = "{}" }, .ranges = &ranges }};
    try std.testing.expect((try sourceGenerationProofDigestForGroup(.{ .id = @splat(1), .cohort_digest = @splat(2), .targets = &plain_targets }, 30)) == null);
}

/// Progress is separate from the immutable plan so per-owner acknowledgements
/// update only a small record, independent of schema/target count.
pub const TypeRetirementProgress = struct {
    work: @import("../system_catalog/sequence_outcomes.zig").RestoreWork,
    admission_digest: Digest,
    observed_revision: u64,
    catalog_revision: u64 = 0,
    failure: ?@import("../system_catalog/sequence_outcomes.zig").Rejection = null,
};
pub const ReservationRejection = enum { name_conflict, dependent_view };

pub const Progress = struct {
    state: State = .importing,
    revision: u64 = 1,
    completed_owners: u32 = 0,
    published_owners: u32 = 0,
    type_retirement: ?TypeRetirementProgress = null,
    reservation_rejection: ?ReservationRejection = null,
    pub fn jsonStringify(self: @This(), writer: anytype) !void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, writer);
    }
    pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
        return (std.mem.eql(u8, name, "published_owners") and self.published_owners == 0) or
            (std.mem.eql(u8, name, "type_retirement") and self.type_retirement == null) or
            (std.mem.eql(u8, name, "reservation_rejection") and self.reservation_rejection == null);
    }
};

/// Authorization for one effect on an existing schema-rewrite donor.
pub const RewriteDonorAuthority = struct {
    const Fence = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence;

    scope: ?@import("antfly_local_sources").storage_db_online_source_contract.Scope = null,
    replacement_fence: ?Fence = null,
    /// Digest of the exact control reconstructed from the durable plan.
    replacement_command: ?Digest = null,
    worker: @import("antfly_local_sources").api_operation.GroupWorkToken,
    placement_version: u64,
    action: Action,
    handoff_plan_digest: ?Digest = null,
    handoff_seal: ?@import("antfly_local_sources").storage_db_relational_integrity_topology_contract.GenerationHandoffSeal = null,

    pub const Action = enum {
        admit,
        publish_certificate,
        acknowledge,
        reclaim,
        begin_fence,
        begin_generation,
        stage_parent,
        seal_graph,
        final_fence,
        cancel_fence,
        seal_handoff,
        release,

        pub fn allows(self: Action, state: State) bool {
            return switch (self) {
                .admit, .publish_certificate => state == .preparing_sources,
                .acknowledge, .reclaim, .final_fence => state == .importing,
                .begin_fence => state == .importing or state == .cutover,
                .cancel_fence => state == .canceling,
                .begin_generation => state == .validating or state == .cutover,
                .stage_parent, .seal_graph, .seal_handoff => state == .cutover,
                .release => state == .cutover or state == .canceling,
            };
        }
    };

    pub fn requireImportCheckpoint(self: RewriteDonorAuthority, alloc: std.mem.Allocator, bytes: []const u8, plan_id: Id) !void {
        const jobs = @import("../api/restore_jobs.zig");
        const Checkpoint = struct {
            job_id: u64,
            staging_attempt_id: u64,
            source_kind: jobs.SourceKind,
            phase: jobs.Phase,
            cancel_requested: bool = false,
            rewrite_progress: jobs.RewriteProgress = .{},
        };
        var parsed = try record_reader.parseFromSlice(Checkpoint, alloc, bytes, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        const worker = parsed.value;
        const phase = worker.rewrite_progress.phase;
        const allowed = switch (self.action) {
            .acknowledge, .reclaim => phase == .catchup or phase == .tail,
            .begin_fence => phase == .fencing,
            .final_fence => phase == .tail,
            else => false,
        };
        if (!allowed or worker.job_id != std.mem.readInt(u64, plan_id[0..8], .little) or
            worker.staging_attempt_id != std.mem.readInt(u64, plan_id[8..16], .little) or
            worker.source_kind != .schema_rewrite or worker.phase != .running or worker.cancel_requested)
            return error.RestoreStagingScopeChanged;
    }

    pub fn fence(self: RewriteDonorAuthority) !Fence {
        if (self.scope) |scope| {
            if (self.replacement_fence != null) return error.InvalidArgument;
            return scope.fence;
        }
        return self.replacement_fence orelse error.InvalidArgument;
    }

    fn validate(self: RewriteDonorAuthority, plan_id: Id) !void {
        if (self.scope) |scope| {
            try scope.validate();
            if (scope.authority != .raft or self.replacement_command != null or
                self.action == .begin_generation or self.action == .stage_parent or self.action == .seal_graph) return error.InvalidArgument;
        } else if (self.replacement_command != null) {
            if (self.handoff_plan_digest != null or self.handoff_seal != null) return error.InvalidArgument;
            switch (self.action) {
                .begin_generation, .begin_fence, .cancel_fence, .stage_parent, .seal_graph, .seal_handoff => {},
                else => return error.InvalidArgument,
            }
        } else if ((self.action != .begin_fence and self.action != .cancel_fence) or self.handoff_plan_digest != null) return error.InvalidArgument;
        if ((self.handoff_plan_digest != null and self.action != .begin_fence) or
            (self.handoff_seal != null) != (self.action == .seal_handoff and self.scope != null)) return error.InvalidArgument;
        const expected = try self.fence();
        _ = try expected.encode();
        if ((expected.role != .rewrite_source and !(expected.role == .truncate_parent and self.replacement_command != null)) or
            expected.transition_id != std.mem.readInt(u64, plan_id[0..8], .little) or
            expected.attempt != std.mem.readInt(u64, plan_id[8..16], .little) or
            self.worker.engine != .quepaxa or self.worker.group == 0 or
            self.worker.node == 0 or self.worker.generation == 0 or self.placement_version == 0)
            return error.InvalidArgument;
    }

    const topology = @import("antfly_local_sources").storage_db_relational_integrity_topology_contract;

    pub fn controlDigest(a: std.mem.Allocator, command: topology.Command) !Digest {
        const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
        defer a.free(bytes);
        var digest: Digest = undefined;
        std.crypto.hash.Blake3.hash(bytes, &digest, .{});
        return digest;
    }

    fn requireReplacement(self: RewriteDonorAuthority, a: std.mem.Allocator, job: Job, expected: Fence, digest: Digest) !void {
        const mismatch = error.RestoreStagingScopeChanged;
        var command: topology.Command = .{ .fence = expected, .action = .begin };
        var entries: [128]topology.ParentRetirementEntry = undefined;
        if (expected.role == .truncate_parent) {
            const parent = for (job.plan.external_fk_parents) |parent| {
                for (parent.fences) |admitted| {
                    if (admitted.eql(expected)) break;
                } else continue;
                if (parent.table.table_id == expected.namespace.table_id) break parent;
            } else return mismatch;
            switch (self.action) {
                .begin_fence => if (job.state != .cutover) return mismatch,
                .cancel_fence => command.action = .cancel,
                .stage_parent => {
                    if (parent.foreign_keys.len == 0 or parent.foreign_keys.len > entries.len) return mismatch;
                    for (parent.foreign_keys, 0..) |fk, i| entries[i] = .{
                        .child_table_id = fk.child_table_id,
                        .child_table_name = fk.child_table_name,
                        .constraint_name = fk.constraint_name,
                        .generation = fk.generation,
                        .next_generation = fk.next_generation,
                    };
                    command.action = .stage_parent_retirement;
                    command.parent_retirement = .{ .plan_digest = job.plan_digest, .entries = entries[0..parent.foreign_keys.len] };
                },
                else => return mismatch,
            }
        } else {
            command = try generationCommand(a, job, expected, self.action);
        }
        if (!std.mem.eql(u8, &digest, &try controlDigest(a, command))) return mismatch;
    }

    /// Reconstruct one donor control from the retained job. Replicated
    /// donors verify its digest and native donors apply this exact command.
    pub fn generationCommand(a: std.mem.Allocator, job: Job, expected: Fence, action: Action) !topology.Command {
        const mismatch = error.RestoreStagingScopeChanged;
        if (!action.allows(job.state) or expected.role != .rewrite_source) return mismatch;
        var command: topology.Command = .{ .fence = expected, .action = .begin };
        const target = for (job.plan.targets) |target| {
            if (!target.empty_generation or target.native_reset != null) continue;
            const old = target.replace orelse continue;
            if (old.table.table_id != expected.namespace.table_id) continue;
            for (old.fences) |admitted| {
                if (admitted.eql(expected)) break;
            } else continue;
            break target;
        } else return mismatch;
        const range = for (target.replace.?.ranges) |range| {
            if (range.group_id == expected.owner_group_id) break range;
        } else return mismatch;
        const handoff = try generationHandoffForOldRange(target, range);
        switch (action) {
            .cancel_fence => command.action = .cancel,
            .begin_generation => {
                if (handoff == null and job.state != .cutover) return mismatch;
                if (handoff != null) command.generation_handoff = .{ .plan_id = job.plan.id, .plan_digest = job.plan_digest };
                command.graph_retirement = try graphSealScopeForOldRange(a, job.plan, job.plan_digest, target, range);
            },
            .seal_graph => {
                command.action = .seal_graph_retirement;
                command.graph_retirement = try graphSealScopeForOldRange(a, job.plan, job.plan_digest, target, range) orelse return mismatch;
            },
            .seal_handoff => {
                const cut = handoff orelse return mismatch;
                command.action = .seal_generation_handoff;
                command.generation_handoff_seal = .{ .plan_digest = job.plan_digest, .admissions_digest = cut.admissions_digest, .retired_digest = cut.retired_digest, .retired_count = cut.retired_count };
            },
            else => return mismatch,
        }
        return command;
    }

    pub fn requireJob(self: RewriteDonorAuthority, a: std.mem.Allocator, job: Job, plan_id: Id) !void {
        if (!self.action.allows(job.state) or job.revision == 0 or !std.mem.eql(u8, &job.plan.id, &plan_id))
            return error.RestoreStagingScopeChanged;
        if (self.replacement_fence) |expected| {
            if (self.replacement_command) |digest| return self.requireReplacement(a, job, expected, digest);
            if ((self.action == .begin_fence and job.state != .cutover) or
                (self.action == .cancel_fence and job.state != .canceling))
                return error.RestoreStagingScopeChanged;
            for (job.plan.targets) |target| {
                const materialized = target.materialized_view orelse continue;
                const refresh = materialized.refresh_identity orelse continue;
                const old = target.replace orelse continue;
                if (target.population == null or old.table.sql_materialized_view_id != refresh.id) continue;
                for (old.fences) |admitted| if (admitted.eql(expected)) return;
            }
            return error.RestoreStagingScopeChanged;
        }
        const expected_scope = self.scope orelse return error.RestoreStagingScopeChanged;
        for (job.plan.targets) |target| {
            if (target.rewrite == null or target.source_table_id != expected_scope.fence.namespace.table_id) continue;
            for (target.rewrite_sources) |scope| {
                if (!std.meta.eql(scope, expected_scope)) continue;
                if (self.action == .begin_fence) {
                    const expected: ?Digest = if (target.generation_handoffs.len != 0) job.plan_digest else null;
                    if (!std.meta.eql(expected, self.handoff_plan_digest)) return error.RestoreStagingScopeChanged;
                }
                if (self.handoff_seal) |seal| {
                    const handoff = for (target.generation_handoffs) |entry| {
                        if (entry.source_namespace.eql(scope.fence.namespace)) break entry;
                    } else return error.RestoreStagingScopeChanged;
                    if (!std.meta.eql(seal, @TypeOf(seal){
                        .plan_digest = job.plan_digest,
                        .admissions_digest = handoff.admissions_digest,
                        .retired_digest = handoff.retired_digest,
                        .retired_count = handoff.retired_count,
                    })) return error.RestoreStagingScopeChanged;
                }
                return;
            }
        }
        return error.RestoreStagingScopeChanged;
    }
};

/// Private node-scoped authority reads are separate from the active-only
/// provisioning projection: terminal publication/cancellation still needs an
/// authoritative answer after its hidden placement has disappeared.
pub const AuthorityRequest = struct {
    node_id: u64,
    plan_id: Id,
    include_plan: bool = false,
    /// Required for an unchanged external parent owner: unlike a staged
    /// target it has no hidden-placement authority row.
    owner_group: ?u64 = null,
    receipt: ?struct { state: State, owner_group: u64 } = null,
    rewrite_donor: ?RewriteDonorAuthority = null,

    pub fn jsonStringify(self: AuthorityRequest, stream: anytype) @TypeOf(stream.*).Error!void {
        try writeAuthority(self, stream);
    }

    pub fn validate(self: AuthorityRequest) !void {
        if (self.node_id == 0 or std.mem.allEqual(u8, &self.plan_id, 0)) return error.InvalidArgument;
        if (self.owner_group) |group| if (group == 0 or (self.receipt != null and self.receipt.?.owner_group != group)) return error.InvalidArgument;
        if (self.rewrite_donor) |donor| {
            if (self.include_plan or self.receipt != null or self.owner_group != (try donor.fence()).owner_group_id)
                return error.InvalidArgument;
            try donor.validate(self.plan_id);
        }
        if (self.receipt) |receipt| {
            if (receipt.owner_group == 0) return error.InvalidArgument;
            switch (receipt.state) {
                .importing, .validating, .cutover, .activating, .canceling => {},
                .published, .canceled, .preparing_sources => return error.InvalidArgument,
            }
        }
    }
};

pub const NativeGenerationControl = enum {
    inspect,
    begin,
    cancel,
    seal_graph,
    seal_handoff,
    install,

    pub fn donor(self: NativeGenerationControl) ?RewriteDonorAuthority.Action {
        return switch (self) {
            .inspect, .install => null,
            .begin => .begin_generation,
            .cancel => .cancel_fence,
            .seal_graph => .seal_graph,
            .seal_handoff => .seal_handoff,
        };
    }
};

pub const AuthorityResponse = struct {
    node_id: u64,
    plan_id: Id,
    metadata_group_id: u64,
    metadata_incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,
    metadata_epoch: u64,
    progress: ?Progress,
    job_json: ?[]const u8 = null,
    receipt: ?Digest = null,

    pub fn jsonStringify(self: AuthorityResponse, stream: anytype) @TypeOf(stream.*).Error!void {
        try writeAuthority(self, stream);
    }

    pub fn deinit(self: *AuthorityResponse, alloc: std.mem.Allocator) void {
        if (self.job_json) |json| alloc.free(json);
        self.* = undefined;
    }

    pub fn validate(self: AuthorityResponse, request: AuthorityRequest) !void {
        try request.validate();
        if (self.node_id != request.node_id or !std.mem.eql(u8, &self.plan_id, &request.plan_id) or self.metadata_group_id == 0 or !@import("antfly_local_sources").metadata_incarnation.isValid(self.metadata_incarnation)) return error.InvalidRestoreStaging;
        if (request.rewrite_donor) |donor| {
            if (self.progress == null or !donor.action.allows(self.progress.?.state) or
                self.metadata_group_id != donor.worker.group or
                !std.mem.eql(u8, &self.metadata_incarnation, &donor.worker.incarnation))
                return error.RestoreStagingScopeChanged;
        }
        if (self.progress) |progress| {
            if (progress.revision == 0) return error.InvalidRestoreStaging;
        } else if (self.job_json != null or self.receipt != null) return error.InvalidRestoreStaging;
        if ((!request.include_plan and self.job_json != null) or (request.receipt == null and self.receipt != null)) return error.InvalidRestoreStaging;
        if (self.job_json) |json| if (json.len == 0 or json.len > max_encoded_bytes) return error.InvalidRestoreStaging;
    }

    /// Keep preparation, cancellation, activation and acknowledgement on
    /// the same read-index contract. The returned parent borrows the parsed job.
    pub const ParentControl = struct {
        job: std.json.Parsed(Job),
        parent: ExternalFkParent,
    };

    pub fn parentControl(self: AuthorityResponse, alloc: std.mem.Allocator, request: AuthorityRequest, fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence, expected: State) !ParentControl {
        try self.validate(request);
        switch (expected) {
            .cutover, .canceling, .activating => if (request.receipt != null) return error.RestoreActivationDecisionMissing,
            .published => if (request.receipt == null or request.receipt.?.state != .activating or request.receipt.?.owner_group != fence.owner_group_id) return error.RestoreActivationDecisionMissing,
            else => return error.RestoreActivationDecisionMissing,
        }
        if (!request.include_plan or request.owner_group != fence.owner_group_id or fence.role != .truncate_parent or
            self.progress == null or self.progress.?.state != expected or self.job_json == null) return error.RestoreActivationDecisionMissing;
        var job = try self.controlJob(alloc, expected);
        errdefer job.deinit();
        for (job.value.plan.external_fk_parents) |parent| {
            if (parent.table.table_id != fence.namespace.table_id) continue;
            for (parent.fences) |candidate| {
                if (candidate.eql(fence)) return .{ .job = job, .parent = parent };
            }
        }
        return error.RestoreActivationDecisionMissing;
    }

    fn controlJob(self: AuthorityResponse, alloc: std.mem.Allocator, expected: State) !std.json.Parsed(Job) {
        const progress = self.progress orelse return error.RestoreActivationDecisionMissing;
        var job = try std.json.parseFromSlice(Job, alloc, self.job_json orelse return error.RestoreActivationDecisionMissing, .{});
        errdefer job.deinit();
        if (progress.state != expected or job.value.state != expected or job.value.revision != progress.revision or
            job.value.completed_owners != progress.completed_owners or
            !std.mem.eql(u8, &job.value.plan.id, &self.plan_id) or
            !std.mem.eql(u8, &job.value.plan_digest, &try job.value.plan.digest(alloc))) return error.RestoreActivationDecisionMissing;
        try job.value.plan.validate(alloc);
        return job;
    }

    /// A surviving native relation needs a normal handoff, even when a
    /// different member of its FK cohort lost its image. Join the exact
    /// phase, owner, old fence and private successor before opening either.
    pub fn nativeGenerationControl(
        self: AuthorityResponse,
        alloc: std.mem.Allocator,
        request: AuthorityRequest,
        table: []const u8,
        descriptor: records.RelationPersistence.Descriptor,
        fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence,
        action: NativeGenerationControl,
    ) !std.json.Parsed(Job) {
        const missing = error.RestoreActivationDecisionMissing;
        try self.validate(request);
        if (!request.include_plan or request.receipt != null or request.rewrite_donor != null or
            request.owner_group != fence.owner_group_id or request.node_id != descriptor.owner_node_id) return missing;
        const state = (self.progress orelse return missing).state;
        const donor = action.donor();
        if (donor) |step| {
            if (!step.allows(state) or fence.role != .rewrite_source) return missing;
        } else if (fence.role != .rewrite_destination or
            state != (if (action == .inspect) State.validating else State.activating)) return missing;
        var job = try self.controlJob(alloc, state);
        errdefer job.deinit();
        const plan = job.value.plan;
        const incarnation = plan.nativeGenerationIncarnation(self.metadata_group_id) orelse return missing;
        if (!std.meta.eql(incarnation, self.metadata_incarnation)) return missing;
        const old = plan.nativeGenerationPredecessor(if (donor != null) fence.owner_group_id else fence.peer_group_id) orelse return missing;
        const owner_table = if (donor != null) old.table else old.target.table;
        if (!std.mem.eql(u8, owner_table.name, table) or !descriptor.eql(owner_table.sql_persistence.?)) return missing;
        if (donor != null) {
            if (!old.fence.eql(fence)) return missing;
        } else {
            const range = old.target.ranges[0];
            const scope = try ownerScope(alloc, plan, job.value.plan_digest, old.target, range);
            const admitted = try emptyGenerationDestinationFence(plan, old.target, range, old.target.generation_handoffs[0], scope);
            if (!admitted.eql(fence)) return missing;
        }
        return job;
    }

    /// The receiver obtains this response directly from the metadata owner.
    /// The caller can neither choose a different image nor supply a batch.
    pub fn nativeSnapshotControl(self: AuthorityResponse, alloc: std.mem.Allocator, request: AuthorityRequest, table: []const u8, descriptor: records.RelationPersistence.Descriptor, fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence, expected: State) !Digest {
        try self.validate(request);
        if ((expected != .cutover and expected != .canceling) or !request.include_plan or request.receipt != null or
            request.owner_group != fence.owner_group_id or request.node_id != descriptor.owner_node_id)
            return error.RestoreActivationDecisionMissing;
        var job = try self.controlJob(alloc, expected);
        defer job.deinit();
        const old = (try job.value.plan.nativeSnapshotPredecessor(fence.owner_group_id)) orelse return error.RestoreActivationDecisionMissing;
        if (!std.mem.eql(u8, &self.metadata_incarnation, &job.value.plan.expected_incarnation.?) or
            !std.mem.eql(u8, old.table.name, table) or !descriptor.eql(old.table.sql_persistence.?) or !old.fence.eql(fence))
            return error.RestoreActivationDecisionMissing;
        return job.value.plan_digest;
    }

    /// Validate a parent activation decision from a *direct*, authenticated
    /// leader read-index response. These fields are not a signed bearer token:
    /// passing a coordinator-provided copy to the storage apply path would be
    /// forgeable. The final owner leader must perform this read itself before
    /// proposing its local activation transaction.
    pub fn parentActivationDecision(
        self: AuthorityResponse,
        alloc: std.mem.Allocator,
        request: AuthorityRequest,
        fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence,
        pending: @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.Pending,
    ) !ParentActivationDecision {
        const acknowledging = request.receipt != null;
        var control = try self.parentControl(alloc, request, fence, if (acknowledging) .published else .activating);
        defer control.job.deinit();
        const parent = control.parent;
        if (!pending.fence.eql(fence) or !std.mem.eql(u8, &control.job.value.plan_digest, &pending.plan_digest) or
            parent.foreign_keys.len != pending.entryCount()) return error.RestoreActivationDecisionMissing;
        for (parent.foreign_keys) |fk| {
            if (!pending.containsTransition(fk.child_table_id, fk.generation, fk.next_generation)) return error.RestoreActivationDecisionMissing;
            const reference: @import("antfly_local_sources").storage_db_relational_integrity_contract.Reference = .{
                .child_table = fk.child_table_name,
                .child_key = "not used for generation match",
                .constraint_name = fk.constraint_name,
                .constraint_generation = fk.generation,
            };
            if (!pending.matchesReference(reference)) return error.RestoreActivationDecisionMissing;
        }
        if (acknowledging) {
            const retirement = @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement;
            const expected = try retirement.activationReceipt(fence, pending.plan_digest, retirement.publicationDigest(self.plan_id, pending.plan_digest));
            if (self.receipt == null or !std.mem.eql(u8, &self.receipt.?, &expected)) return error.RestoreActivationDecisionMissing;
        }
        return .{
            .metadata_group_id = self.metadata_group_id,
            .metadata_incarnation = self.metadata_incarnation,
            .metadata_epoch = self.metadata_epoch,
            .revision = self.progress.?.revision,
            .plan_digest = pending.plan_digest,
            .owner_group_id = fence.owner_group_id,
        };
    }
};

pub const ParentActivationDecision = struct {
    metadata_group_id: u64,
    metadata_incarnation: @import("antfly_local_sources").metadata_incarnation.MetadataClusterIncarnation,
    metadata_epoch: u64,
    revision: u64,
    plan_digest: Digest,
    owner_group_id: u64,
};

fn writeAuthority(value: anytype, stream: anytype) @TypeOf(stream.*).Error!void {
    try stream.beginObject();
    inline for (comptime std.meta.fieldNames(@TypeOf(value))) |reflected_name| {
        const omitted = if (comptime std.mem.eql(u8, reflected_name, "rewrite_donor")) @field(value, reflected_name) == null else false;
        if (!omitted) {
            try stream.objectField(reflected_name);
            if (comptime std.mem.eql(u8, reflected_name, "plan_id") or std.mem.eql(u8, reflected_name, "receipt")) {
                try @import("antfly_local_sources").storage_db_relational_integrity_json.write(@field(value, reflected_name), stream);
            } else try stream.write(@field(value, reflected_name));
        }
    }
    try stream.endObject();
}

pub fn progressKey(buf: []u8, metadata_group_id: u64, id: Id) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:progress:{s}", .{ metadata_group_id, std.fmt.bytesToHex(id, .lower) });
}

pub fn populationProgressKey(buf: []u8, metadata_group_id: u64, id: Id, table_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:population:{s}:{d}", .{ metadata_group_id, std.fmt.bytesToHex(id, .lower), table_id });
}
pub const PopulationProgress = struct {
    source_rows: u64,
    rows: u64 = 0,
    owners: u32 = 0,
    frozen: ?struct { source_rows: u64, rows: u64 = 0 } = null,

    pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
        return std.mem.eql(u8, name, "frozen") and self.frozen == null;
    }

    pub fn jsonStringify(self: @This(), jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, jw);
    }

    pub fn accept(self: @This(), receipt: OwnerReceipt, owner_count: usize, frozen_source_rows: ?u64) !@This() {
        const live = receipt.population orelse return error.InvalidRestoreStaging;
        if (!live.sealed or live.source_rows != self.source_rows or
            (receipt.frozen_population != null) != (frozen_source_rows != null))
            return error.InvalidRestoreStaging;
        var next = self;
        next.rows = std.math.add(u64, self.rows, live.rows) catch return error.InvalidRestoreStaging;
        next.owners = std.math.add(u32, self.owners, 1) catch return error.InvalidRestoreStaging;
        if (next.rows > next.source_rows or next.owners > owner_count or
            (next.owners == owner_count and next.rows != next.source_rows)) return error.InvalidRestoreStaging;
        if (receipt.frozen_population) |archive| {
            const total = frozen_source_rows.?;
            if (self.owners == 0 and next.frozen == null) next.frozen = .{ .source_rows = total };
            const frozen = if (next.frozen != null) &next.frozen.? else return error.InvalidRestoreStaging;
            if (frozen.source_rows != total) return error.InvalidRestoreStaging;
            frozen.rows = std.math.add(u64, frozen.rows, archive.rows) catch return error.InvalidRestoreStaging;
            if (frozen.rows > total or (next.owners == owner_count and frozen.rows != total)) return error.InvalidRestoreStaging;
        } else if (next.frozen != null) return error.InvalidRestoreStaging;
        return next;
    }
};

const max_native_receipt_bytes: usize = 16 * 1024;

pub const OwnerReceipt = struct {
    pub fn nativeJsonSkipField(self: @This(), comptime name: []const u8) bool {
        return (std.mem.eql(u8, name, "restored_document_version") and self.restored_document_version == 0) or
            (std.mem.eql(u8, name, "required_row_policy") and self.required_row_policy == null) or
            (std.mem.eql(u8, name, "population") and self.population == null) or
            (std.mem.eql(u8, name, "frozen_population") and self.frozen_population == null) or
            (std.mem.eql(u8, name, "native_empty_acceptance") and self.native_empty_acceptance == null);
    }
    pub fn jsonStringify(self: @This(), jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, jw);
    }
    restored_document_version: u64 = 0,
    required_row_policy: ?Digest = null,
    native_empty_acceptance: ?@import("native_restore_acceptance.zig").Acceptance = null,
    population: ?@import("antfly_local_sources").storage_db_relational_population_contract.Cursor = null,
    frozen_population: ?@import("antfly_local_sources").storage_db_relational_frozen_contract.Binding = null,
    group_id: u64,
    range_id: u64,
    plan_digest: Digest,
    /// Opaque durable owner completion identity. Native import/constraint
    /// validation must commit this identity before metadata reports it.
    completion_digest: Digest,
    /// Verify both images against the sealed owner descriptor. The cursor's
    /// logical content and counts must match the exact partition manifest.
    pub fn requirePopulation(self: @This(), scope: OwnerContract.Scope) !void {
        if (self.group_id != scope.target_namespace.shard_id or self.range_id != scope.target_namespace.range_id or
            !std.mem.eql(u8, &self.plan_digest, &scope.plan_digest)) return error.InvalidRestoreStaging;
        if (!std.meta.eql(self.frozen_population, scope.frozen_base)) return error.InvalidRestoreStaging;
        if (scope.population) |expected| {
            const cursor = self.population orelse return error.InvalidRestoreStaging;
            try cursor.validate();
            if (!cursor.sealed or !std.mem.eql(u8, &cursor.binding, &try expected.digest()) or
                !std.meta.eql(cursor.transaction_rows, expected.transaction_rows)) return error.InvalidRestoreStaging;
        } else if (self.population != null) return error.InvalidRestoreStaging;
    }
    pub fn encodeDurable(self: @This(), a: std.mem.Allocator) ![]u8 {
        if (self.native_empty_acceptance != null) {
            try self.validateNative();
            const bytes = try std.json.Stringify.valueAlloc(a, self, .{});
            errdefer a.free(bytes);
            if (bytes.len > max_native_receipt_bytes) return error.InvalidRestoreStaging;
            return bytes;
        }
        return a.dupe(u8, &self.completion_digest);
    }
    pub fn validateNative(self: @This()) !void {
        const accepted = self.native_empty_acceptance orelse return error.InvalidRestoreStaging;
        if (accepted.native_restore_mldsa87 == null) return error.InvalidRestoreStaging;
        if (self.population != null or self.frozen_population != null or accepted.group_id != self.group_id or accepted.range_id != self.range_id or
            !std.mem.eql(u8, &accepted.plan_digest, &self.plan_digest) or
            !std.mem.eql(u8, &try accepted.completionDigest(), &self.completion_digest)) return error.InvalidRestoreStaging;
        try accepted.verify();
    }
    pub fn decodeNative(a: std.mem.Allocator, bytes: []const u8) !@This() {
        if (bytes.len <= 32 or bytes.len > max_native_receipt_bytes) return error.InvalidRestoreStaging;
        var parsed = try record_reader.parseFromSlice(@This(), a, bytes, .{});
        defer parsed.deinit();
        const value = parsed.value;
        try value.validateNative();
        const canonical = try std.json.Stringify.valueAlloc(a, value, .{});
        defer a.free(canonical);
        if (!std.mem.eql(u8, bytes, canonical)) return error.InvalidRestoreStaging;
        return value;
    }
};

pub const RejectedReserve = struct { restore_reservation_rejection: ReservationRejection };

pub const CompactApply = struct {
    restore_progress: Progress,
    receipt_accepted: bool,
};

pub const Command = struct {
    id: Id,
    expected_revision: u64 = 0,
    action: Action,
    record_reservation_outcome: bool = false,
    record_receipt_identity: bool = false,
    plan: ?Plan = null,
    receipt: ?OwnerReceipt = null,
    source_artifact: ?SourceArtifact = null,
    /// Only a new, version-gated publish can enroll an already reserved
    /// released job. The full plan digest commits to all destination IDs,
    /// schema definitions and source artifacts that determine the roster.
    released_publication: ?struct {
        expected_incarnation: [32]u8,
        plan_digest: Digest,
        requires_statement_timeline: bool,
    } = null,

    pub const Action = enum { reserve, cancel_reservation, imported, validated, source_handoff_checked, begin_cutover, old_fenced, begin_activation, parent_activated, target_admissions_activated, publish, begin_cancel, canceled, finish_cancel, freeze_rewrite, rewrite_source_ready, parent_fenced, catalog_owner_published };

    /// A decoded reserve has already passed plan validation. Replay can
    /// check the same sealed cohort as publication without fabricating a
    /// retained job or serializing the plan twice to compare it to itself.
    pub fn isReleasedReservation(self: *const Command, arena: std.mem.Allocator) !bool {
        if (self.action != .reserve or self.record_reservation_outcome or self.record_receipt_identity) return false;
        const plan = &(self.plan orelse return false);
        if (!try plan.releasedCohort()) return false;
        return try plan.releasedPublicationTargets(arena) != null;
    }

    pub fn receiptPhase(action: Action) ?State {
        return switch (action) {
            .imported => .importing,
            .validated, .source_handoff_checked => .validating,
            .old_fenced, .parent_fenced => .cutover,
            .parent_activated, .target_admissions_activated => .activating,
            .canceled => .canceling,
            .catalog_owner_published => .published,
            else => null,
        };
    }

    pub fn isProgressOnly(action: Action) bool {
        return switch (action) {
            .imported, .validated, .source_handoff_checked, .old_fenced, .parent_fenced, .parent_activated, .target_admissions_activated, .canceled, .catalog_owner_published => true,
            else => false,
        };
    }

    pub fn jsonStringify(self: Command, jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("antfly_local_sources").storage_db_relational_integrity_json.write(self, jw);
    }

    pub fn nativeJsonSkipField(self: Command, comptime name: []const u8) bool {
        return (std.mem.eql(u8, name, "released_publication") and self.released_publication == null) or
            (std.mem.eql(u8, name, "record_reservation_outcome") and !self.record_reservation_outcome) or
            (std.mem.eql(u8, name, "record_receipt_identity") and !self.record_receipt_identity);
    }

    pub fn receiptIdentity(self: Command, alloc: std.mem.Allocator) !Digest {
        const receipt = self.receipt orelse return error.InvalidRestoreStaging;
        const bytes = try std.json.Stringify.valueAlloc(alloc, .{ .action = self.action, .receipt = receipt }, .{});
        defer alloc.free(bytes);
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("antfly.restore.owner-receipt.v1");
        hash.update(bytes);
        var out: Digest = undefined;
        hash.final(&out);
        return out;
    }

    pub fn validate(self: Command, alloc: std.mem.Allocator) !void {
        try self.validateWithCatalog(alloc, null, false);
    }

    pub const CatalogReservation = struct {
        group: u64,
        pending: *const @import("sql/relation_lifecycle/generation_intents.zig").Pending,
        /// Digest of the immutable plan produced from the frozen session,
        /// including both population manifests when frozen births exist.
        plan_digest: Digest,
    };

    fn validateWithCatalog(self: Command, alloc: std.mem.Allocator, reservation: ?CatalogReservation, catalog_import: bool) !void {
        if (self.action == .catalog_owner_published and !catalog_import) return error.InvalidRestoreStaging;
        if (reservation != null and self.action != .reserve) return error.InvalidRestoreStaging;
        if (self.record_reservation_outcome and self.action != .reserve) return error.InvalidRestoreStaging;
        if (self.released_publication) |released| {
            if (self.action != .publish or !released.requires_statement_timeline or self.expected_revision == 0 or
                std.mem.allEqual(u8, &released.plan_digest, 0) or std.mem.allEqual(u8, &released.expected_incarnation, 0))
                return error.InvalidRestoreStaging;
        }
        if (std.mem.allEqual(u8, &self.id, 0)) return error.InvalidRestoreStaging;
        if ((self.action == .rewrite_source_ready) != (self.source_artifact != null)) return error.InvalidRestoreStaging;
        if (self.action == .reserve) {
            const plan = self.plan orelse return error.InvalidRestoreStaging;
            if (self.expected_revision != 0 or self.receipt != null or !std.mem.eql(u8, &plan.id, &self.id)) return error.InvalidRestoreStaging;
            if (reservation) |authority| {
                try plan.validateCatalog(alloc, authority.group, authority.pending);
                if (!std.mem.eql(u8, &authority.plan_digest, &try plan.digest(alloc))) return error.InvalidRestoreStaging;
            } else try plan.validate(alloc);
            for (plan.targets) |target| if (target.rewrite != null and (!plan.preparing_sources or target.source_artifacts.len != 0)) return error.InvalidRestoreStaging;
        } else if (self.action == .freeze_rewrite) {
            const plan = self.plan orelse return error.InvalidRestoreStaging;
            if (self.expected_revision == 0 or self.receipt != null or plan.preparing_sources or !std.mem.eql(u8, &plan.id, &self.id)) return error.InvalidRestoreStaging;
            try plan.validate(alloc);
            _ = try plan.rewriteIntentDigest(alloc);
        } else if (self.action == .cancel_reservation) {
            if (self.plan != null or self.expected_revision != 0) return error.InvalidRestoreStaging;
        } else if (self.plan != null or self.expected_revision == 0) return error.InvalidRestoreStaging;
        if (self.source_artifact) |artifact| {
            const binding = artifact.rewrite orelse return error.InvalidRestoreStaging;
            try binding.validate();
            const scope = binding.source_scope orelse return error.InvalidRestoreStaging;
            if (artifact.format != .portable or artifact.cohort_seal != null or artifact.artifact_size_bytes == 0 or
                !std.mem.eql(u8, &artifact.artifact_sha256, &binding.snapshot_certificate) or artifact.snapshot_path.len == 0 or artifact.snapshot_path.len > 4096 or
                !artifact.source_namespace.eql(scope.fence.namespace) or artifact.target_group_id != scope.fence.peer_group_id or
                scope.fence.transition_id != std.mem.readInt(u64, self.id[0..8], .little) or scope.fence.attempt != std.mem.readInt(u64, self.id[8..16], .little)) return error.InvalidRestoreStaging;
        }
        const needs_receipt = self.action == .catalog_owner_published or self.action == .imported or self.action == .validated or self.action == .source_handoff_checked or self.action == .old_fenced or self.action == .canceled or self.action == .parent_fenced or self.action == .parent_activated or self.action == .target_admissions_activated;
        if (self.record_receipt_identity and !needs_receipt) return error.InvalidRestoreStaging;
        if (needs_receipt != (self.receipt != null)) return error.InvalidRestoreStaging;
        if (self.receipt) |receipt| {
            if (receipt.frozen_population) |archive| {
                if (!catalog_import or self.action != .imported) return error.InvalidRestoreStaging;
                try archive.validate();
            }
            if (receipt.native_empty_acceptance != null) {
                if (self.action != .target_admissions_activated) return error.InvalidRestoreStaging;
                try receipt.validateNative();
            }
            if (receipt.population) |cursor| {
                if ((self.action != .imported and self.action != .catalog_owner_published) or !cursor.sealed or (cursor.transaction_rows != null) != catalog_import) return error.InvalidRestoreStaging;
                try cursor.validate();
            }
            if (receipt.group_id == 0 or receipt.range_id == 0 or std.mem.allEqual(u8, &receipt.plan_digest, 0) or
                std.mem.allEqual(u8, &receipt.completion_digest, 0)) return error.InvalidRestoreStaging;
        }
    }
};

pub fn isProgressCommand(alloc: std.mem.Allocator, bytes: []const u8) !bool {
    const envelope = try record_reader.parseFromSlice(struct { action: Command.Action }, alloc, bytes, .{ .ignore_unknown_fields = true });
    defer envelope.deinit();
    return Command.isProgressOnly(envelope.value.action);
}

/// Submission, ordered replay and durable reads share OwnerReceipt.validateNative.
/// Apply verifies the enrolled key and activation in the metadata transaction.
pub fn parseSubmission(alloc: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Command) {
    var parsed = try parseCommand(alloc, bytes);
    errdefer parsed.deinit();
    // Ordered replay and cleanup can still read prior reservations. New
    // schema-only destinations must already match the publication fence.
    if (parsed.value.action == .reserve) {
        const plan = parsed.value.plan orelse return error.InvalidRestoreStaging;
        for (plan.targets) |target| {
            if (target.schema_only_snapshot == null) continue;
            const descriptor = target.table.sql_persistence orelse return error.InvalidRestoreStaging;
            const expected = try schemaOnlyDestinationGeneration(if (target.replace) |old| old.table else null);
            if (descriptor.data_generation != expected) return error.InvalidRestoreStaging;
        }
    }
    return parsed;
}

pub fn parseCommand(alloc: std.mem.Allocator, bytes: []const u8) !std.json.Parsed(Command) {
    return parseCommandWithCatalog(alloc, bytes, null);
}

/// Only the native SQL writer may supply a reservation authority. The
/// declarations and plan digest are out-of-band, never deserialized here.
pub fn parseCatalogReservation(alloc: std.mem.Allocator, bytes: []const u8, authority: Command.CatalogReservation) !std.json.Parsed(Command) {
    return parseCommandWithCatalog(alloc, bytes, authority);
}

/// Raft apply obtains its authority from the same metadata write transaction
/// that will own the reservation. The wire carries only the command.
pub fn parseCatalogReservationTxn(a: std.mem.Allocator, bytes: []const u8, txn: anytype, group: u64) !Command {
    if (bytes.len == 0 or bytes.len > max_encoded_bytes) return error.InvalidRestoreStaging;
    const command = try record_reader.parseFromSliceLeaky(Command, a, bytes, .{});
    const plan = command.plan orelse return error.InvalidRestoreStaging;
    const registry = @import("../system_catalog/prepared_transactions.zig");
    const authority = try registry.catalogReservationAuthority(a, txn, group, plan);
    try command.validateWithCatalog(a, authority, false);
    return command;
}

/// Private Raft progress acknowledgment. The writer must rejoin the exact
/// immutable job and advance only its matching phase.
pub fn parseCatalogProgress(a: std.mem.Allocator, bytes: []const u8) !Command {
    if (bytes.len == 0 or bytes.len > 8192) return error.InvalidRestoreStaging;
    const command = try record_reader.parseFromSliceLeaky(Command, a, bytes, .{});
    if (command.record_receipt_identity != (command.receipt != null)) return error.InvalidRestoreStaging;
    switch (command.action) {
        .imported, .catalog_owner_published => if (command.receipt == null or command.receipt.?.population == null) return error.InvalidRestoreStaging,
        .validated, .source_handoff_checked, .old_fenced, .parent_fenced, .parent_activated, .target_admissions_activated, .canceled => {
            const receipt = command.receipt orelse return error.InvalidRestoreStaging;
            if (receipt.population != null or receipt.frozen_population != null or receipt.native_empty_acceptance != null)
                return error.InvalidRestoreStaging;
        },
        .begin_cutover, .begin_activation, .begin_cancel => if (command.receipt != null) return error.InvalidRestoreStaging,
        else => return error.InvalidRestoreStaging,
    }
    if (command.receipt) |receipt| if (receipt.native_empty_acceptance != null) return error.InvalidRestoreStaging;
    try command.validateWithCatalog(a, null, true);
    return command;
}

fn parseCommandWithCatalog(alloc: std.mem.Allocator, bytes: []const u8, authority: ?Command.CatalogReservation) !std.json.Parsed(Command) {
    if (bytes.len == 0 or bytes.len > max_encoded_bytes) return error.InvalidRestoreStaging;
    var parsed = try record_reader.parseFromSlice(Command, alloc, bytes, .{ .allocate = .alloc_always });
    errdefer parsed.deinit();
    try parsed.value.validateWithCatalog(alloc, authority, false);
    return parsed;
}

pub fn jobKey(buf: []u8, metadata_group_id: u64, id: Id) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:job:{s}", .{ metadata_group_id, std.fmt.bytesToHex(id, .lower) });
}

pub fn allGroupsPrefix() []const u8 {
    return "\x00\x00__metadata__:restore_staging:";
}

pub fn prefix(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "{s}{d}:", .{ allGroupsPrefix(), metadata_group_id });
}

pub fn jobPrefix(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:job:", .{metadata_group_id});
}

pub fn activePrefix(buf: []u8, metadata_group_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:active:", .{metadata_group_id});
}

pub fn activeKey(buf: []u8, metadata_group_id: u64, id: Id) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:active:{s}", .{ metadata_group_id, std.fmt.bytesToHex(id, .lower) });
}

pub fn nameKey(buf: []u8, metadata_group_id: u64, name: []const u8) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:name:{s}", .{ metadata_group_id, name });
}

pub fn identityKey(buf: []u8, metadata_group_id: u64, kind: enum { table, group, old_table, parent_table, parent_group }, id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:{s}:{d}", .{ metadata_group_id, @tagName(kind), id });
}

pub const receipt_identity_projection_flag: u64 = 1 << 63;

pub const ReceiptRecord = struct {
    const magic = "AFRSTACK1";
    const header = magic.len + @sizeOf(Digest);
    identity: ?Digest = null,
    payload: []const u8,

    pub fn encode(alloc: std.mem.Allocator, identity: Digest, payload: []const u8) ![]u8 {
        return std.mem.concat(alloc, u8, &.{ magic, &identity, payload });
    }

    pub fn decode(bytes: []const u8) !ReceiptRecord {
        if (bytes.len == @sizeOf(Digest)) return .{ .payload = bytes };
        if (bytes.len > @sizeOf(Digest) and bytes[0] == '{' and bytes.len <= max_native_receipt_bytes) return .{ .payload = bytes };
        if (!std.mem.startsWith(u8, bytes, magic) or bytes.len < header + @sizeOf(Digest)) return error.InvalidRestoreStaging;
        const payload = bytes[header..];
        if (payload.len != @sizeOf(Digest) and (payload[0] != '{' or payload.len > max_native_receipt_bytes)) return error.InvalidRestoreStaging;
        return .{ .identity = bytes[magic.len..header][0..@sizeOf(Digest)].*, .payload = payload };
    }
};

test "relational integrity restore staging preserves digest-only retries without accepting missing native proofs" {
    const a = std.testing.allocator;
    const payload: Digest = @splat(8);
    const identity: Digest = @splat(9);
    const bytes = try ReceiptRecord.encode(a, identity, &payload);
    defer a.free(bytes);
    const decoded = try ReceiptRecord.decode(bytes);
    try std.testing.expectEqual(identity, decoded.identity.?);
    try std.testing.expectEqualSlices(u8, &payload, decoded.payload);
    try std.testing.expectError(error.InvalidRestoreStaging, ReceiptRecord.decode(bytes[0 .. bytes.len - 1]));
    // Released owners wrote a bare completion digest. Keep these bytes
    // stable, while preventing a digest from standing in for native proof.
    const released: OwnerReceipt = .{ .group_id = 1, .range_id = 1, .plan_digest = identity, .completion_digest = payload };
    const durable = try released.encodeDurable(a);
    defer a.free(durable);
    try std.testing.expectEqualSlices(u8, &payload, durable);
    try std.testing.expect((try ReceiptRecord.decode(durable)).identity == null);
    try std.testing.expectError(error.InvalidRestoreStaging, OwnerReceipt.decodeNative(a, durable));
}

pub fn receiptKey(buf: []u8, metadata_group_id: u64, id: Id, state: State, owner: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:receipt:{s}:{s}:{d}", .{ metadata_group_id, std.fmt.bytesToHex(id, .lower), @tagName(state), owner });
}

/// Bounded per-source publication receipt. It shares the existing job's
/// snapshot/tombstone lifetime; the immutable draft is never rewritten for
/// each owner, and compact Progress never parses these artifact descriptors.
/// A native target proves its first durable primary before importing rows.
/// This receipt belongs to the existing immutable reservation/job lifetime;
/// it is transferred into the table lifetime directory at atomic publication.
pub fn nativeBindingKey(buf: []u8, metadata_group_id: u64, id: Id, table_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:native_binding:{s}:{d}", .{ metadata_group_id, std.fmt.bytesToHex(id, .lower), table_id });
}

pub fn sourceArtifactKey(buf: []u8, metadata_group_id: u64, id: Id, target_group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:source:{s}:{d}", .{ metadata_group_id, std.fmt.bytesToHex(id, .lower), target_group });
}

/// One point-read index per plan/node; the value is a group whose existing
/// permanent placement-version fence proves this node really owned the plan.
/// This shares the plan's snapshot/tombstone lifetime, not a separate ledger.
pub fn raftPlacementKey(buf: []u8, metadata_group_id: u64, target_group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:raft_placement:{d}", .{ metadata_group_id, target_group });
}

pub fn authorityNodeKey(buf: []u8, metadata_group_id: u64, id: Id, node_id: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__metadata__:restore_staging:{d}:authority:{s}:{d}", .{ metadata_group_id, std.fmt.bytesToHex(id, .lower), node_id });
}

fn exerciseNativeGenerationControl(input: Plan) !void {
    const a = std.testing.allocator;
    var plan = input;
    plan.expected_incarnation = @splat('a');
    const prior: records.RelationPersistence.Descriptor = .{
        .kind = .unlogged,
        .owner_node_id = 12,
        .owner_store_id = 19,
        .generation_instance = @splat(1),
        .data_generation = 2,
    };
    var next = prior;
    next.data_generation += 1;
    var targets = [_]Target{input.targets[0]};
    targets[0].replace.?.table.sql_persistence = prior;
    targets[0].table.sql_persistence = next;
    targets[0].catalog_binding = .{ .kind = .table, .id = 10, .parent_id = 3, .name = "docs", .storage_name = "docs" };
    plan.targets = &targets;
    try plan.validate(a);
    const source = targets[0].replace.?.fences[0];
    const digest = try plan.digest(a);
    const scope = try ownerScope(a, plan, digest, targets[0], targets[0].ranges[0]);
    const dest = try emptyGenerationDestinationFence(plan, targets[0], targets[0].ranges[0], targets[0].generation_handoffs[0], scope);
    const job: Job = .{ .plan = plan, .plan_digest = digest, .state = .validating };
    const request: AuthorityRequest = .{ .node_id = 12, .owner_group = source.owner_group_id, .plan_id = plan.id, .include_plan = true };
    var authority: AuthorityResponse = .{
        .node_id = 12,
        .plan_id = plan.id,
        .metadata_group_id = 1,
        .metadata_incarnation = @splat('a'),
        .metadata_epoch = 1,
        .progress = .{ .state = .validating },
        .job_json = try std.json.Stringify.valueAlloc(a, job, .{}),
    };
    defer authority.deinit(a);
    var donor = try authority.nativeGenerationControl(a, request, "docs", prior, source, .begin);
    defer donor.deinit();
    const begin = try RewriteDonorAuthority.generationCommand(a, donor.value, source, .begin_generation);
    try std.testing.expectEqual(digest, begin.generation_handoff.?.plan_digest);
    try std.testing.expectError(error.RestoreActivationDecisionMissing, authority.nativeGenerationControl(a, request, "docs", prior, source, .cancel));
    try std.testing.expectError(error.RestoreActivationDecisionMissing, authority.nativeGenerationControl(a, request, "docs", prior, source, .seal_handoff));
    var destination = request;
    destination.owner_group = dest.owner_group_id;
    var checked = try authority.nativeGenerationControl(a, destination, "docs", next, dest, .inspect);
    defer checked.deinit();
    try std.testing.expectError(error.RestoreActivationDecisionMissing, authority.nativeGenerationControl(a, destination, "docs", next, dest, .install));
    try std.testing.expectError(error.RestoreActivationDecisionMissing, authority.nativeGenerationControl(a, destination, "docs", prior, dest, .inspect));
    var stale = dest;
    stale.catalog_digest[0] ^= 1;
    try std.testing.expectError(error.RestoreActivationDecisionMissing, authority.nativeGenerationControl(a, destination, "docs", next, stale, .inspect));
    authority.progress.?.revision += 1;
    try std.testing.expectError(error.RestoreActivationDecisionMissing, authority.nativeGenerationControl(a, destination, "docs", next, dest, .inspect));
    authority.progress.?.revision -= 1;
    authority.metadata_incarnation = @splat('b');
    try std.testing.expectError(error.RestoreActivationDecisionMissing, authority.nativeGenerationControl(a, request, "docs", prior, source, .begin));
    try std.testing.expectError(error.RestoreActivationDecisionMissing, authority.nativeGenerationControl(a, destination, "docs", next, dest, .inspect));
    targets[0].table.sql_persistence.?.owner_store_id += 1;
    try std.testing.expect(plan.nativeGenerationPredecessor(source.owner_group_id) == null);
}

test "relational integrity restore staging empty generation binds old fences without source artifacts" {
    const alloc = std.testing.allocator;
    const id = try idForAttempt(7, 1);
    const old: records.TableRecord = .{ .table_id = 9, .name = "docs", .schema_json = "{}" };
    const old_range: records.RangeRecord = .{ .table_id = 9, .group_id = 301, .start_key = "" };
    const fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence = .{ .role = .rewrite_source, .transition_id = 7, .attempt = 1, .owner_group_id = 301, .peer_group_id = 401, .namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(4) };
    const empty_handoff: GenerationHandoffRange = .{ .source_group_id = 301, .target_group_id = 401, .source_namespace = fence.namespace, .admissions = &.{}, .admissions_digest = try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(fence.namespace, &.{}), .retired_digest = @splat(8), .retired_count = 0 };
    var targets = [_]Target{.{ .source_table_id = 9, .empty_generation = true, .table = .{ .table_id = 10, .name = "docs", .schema_json = "{}" }, .ranges = &.{.{ .table_id = 10, .group_id = 401, .range_id = 401, .doc_identity_shard_id = 401, .doc_identity_range_id = 401, .start_key = "" }}, .generation_handoffs = &.{empty_handoff}, .replace = .{ .table = old, .ranges = &.{old_range}, .fences = &.{fence} } }};
    const plan: Plan = .{ .id = id, .cohort_digest = @splat(3), .targets = &targets };
    try plan.validate(alloc);
    try exerciseNativeGenerationControl(plan);
    targets[0].generation_handoffs = &.{};
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
    targets[0].generation_handoffs = &.{empty_handoff};
    var forged_handoff = empty_handoff;
    forged_handoff.admissions_digest[0] ^= 1;
    targets[0].generation_handoffs = &.{forged_handoff};
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
    forged_handoff = empty_handoff;
    forged_handoff.target_group_id = 402;
    targets[0].generation_handoffs = &.{forged_handoff};
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
    targets[0].generation_handoffs = &.{empty_handoff};
    const scope = try ownerScope(alloc, plan, try plan.digest(alloc), targets[0], targets[0].ranges[0]);
    try scope.validate();
    try std.testing.expect(scope.empty_generation);
    try std.testing.expect(!scope.preserve_artifacts);
    try std.testing.expect(std.mem.allEqual(u8, &scope.source_artifact_digest, 0));
    try std.testing.expectEqual(@as(u64, 9), scope.source_namespace.table_id);
    targets[0].replace.?.fences = &.{};
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
    targets[0].replace.?.fences = &.{fence};
    targets[0].table.schema_json = "{\"version\":2}";
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
    targets[0].table.schema_json = "{}";
    targets[0].table.indexes_json = "{\"graph_idx\":{\"type\":\"graph\"}}";
    targets[0].replace.?.table.indexes_json = targets[0].table.indexes_json;
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
    targets[0].graph_retirement_digest = try graphRetirementDigest(alloc, 9, 10, targets[0].table.indexes_json);
    try plan.validate(alloc);
    const graph_scope = try ownerScope(alloc, plan, try plan.digest(alloc), targets[0], targets[0].ranges[0]);
    try std.testing.expectEqualDeep(targets[0].graph_retirement_digest, graph_scope.graph_retirement_digest);
    var wrong_digest = targets[0].graph_retirement_digest.?;
    wrong_digest[0] ^= 1;
    targets[0].graph_retirement_digest = wrong_digest;
    try std.testing.expectError(error.InvalidRestoreStaging, graphSealScopeForOldRange(alloc, plan, try plan.digest(alloc), targets[0], old_range));
    targets[0].graph_retirement_digest = try graphRetirementDigest(alloc, 9, 10, targets[0].table.indexes_json);
    try plan.validate(alloc);
    const seal_scope = (try graphSealScopeForOldRange(alloc, plan, try plan.digest(alloc), targets[0], old_range)).?;
    try std.testing.expect(seal_scope.fence.eql(fence));
    try std.testing.expectEqualDeep(targets[0].graph_retirement_digest.?, seal_scope.retirementDigest());
    try std.testing.expectEqualDeep(try plan.digest(alloc), seal_scope.plan_digest);
    targets[0].graph_retirement_digest = try graphRetirementDigest(alloc, 9, 11, targets[0].table.indexes_json);
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
}

test "relational integrity restore staging empty-generation graph declaration guard is independent of index position" {
    const alloc = std.testing.allocator;
    try std.testing.expect(!try hasGraphIndex(alloc, "{}"));
    try std.testing.expect(!try hasGraphIndex(alloc, "{\"ordered\":{\"type\":\"relational\"}}"));
    try std.testing.expect(try hasGraphIndex(alloc, "{\"ordered\":{\"type\":\"relational\"},\"links\":{\"type\":\"graph\"}}"));
    try std.testing.expectError(error.InvalidRestoreStaging, hasGraphIndex(alloc, "{\"links\":{}}"));
}

test "relational integrity restore staging pins an untouched FK parent and exact child generation" {
    const alloc = std.testing.allocator;
    const id = try idForAttempt(7, 1);
    const child_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"fk","child_columns":["id"],"parent_table":"parents","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const parent_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"pk","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const old: records.TableRecord = .{ .table_id = 9, .name = "children", .schema_json = child_schema };
    const old_range: records.RangeRecord = .{ .table_id = 9, .group_id = 301, .start_key = "" };
    const old_fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence = .{ .role = .rewrite_source, .transition_id = 7, .attempt = 1, .owner_group_id = 301, .peer_group_id = 401, .namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(4) };
    const empty_handoff: GenerationHandoffRange = .{ .source_group_id = 301, .target_group_id = 401, .source_namespace = old_fence.namespace, .admissions = &.{}, .admissions_digest = try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(old_fence.namespace, &.{}), .retired_digest = @splat(8), .retired_count = 0 };
    const target: Target = .{ .source_table_id = 9, .empty_generation = true, .table = .{ .table_id = 10, .name = "children", .schema_json = child_schema }, .ranges = &.{.{ .table_id = 10, .group_id = 401, .range_id = 401, .doc_identity_shard_id = 401, .doc_identity_range_id = 401, .start_key = "" }}, .generation_handoffs = &.{empty_handoff}, .replace = .{ .table = old, .ranges = &.{old_range}, .fences = &.{old_fence} } };
    const parent_range: records.RangeRecord = .{ .table_id = 11, .group_id = 501, .start_key = "" };
    const parent_fence: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence = .{ .role = .truncate_parent, .transition_id = 7, .attempt = 1, .owner_group_id = 501, .peer_group_id = 501, .namespace = .{ .table_id = 11, .shard_id = 501, .range_id = 501 }, .catalog_digest = @splat(6) };
    const next_generation = try plannedForeignGeneration(alloc, target, "fk");
    const parent: ExternalFkParent = .{ .table = .{ .table_id = 11, .name = "parents", .schema_json = parent_schema }, .ranges = &.{parent_range}, .fences = &.{parent_fence}, .foreign_keys = &.{.{ .child_table_id = 9, .child_table_name = "children", .constraint_name = "fk", .generation = @splat(5), .next_generation = next_generation }} };
    const plan: Plan = .{ .id = id, .cohort_digest = @splat(3), .targets = &.{target}, .external_fk_parents = &.{parent} };
    try plan.validate(alloc);
    // min_ranges is a floor, not the current split count. The complete
    // physical range set and exact owner fences are the retirement proof.
    var split_parent = parent;
    const split_ranges = [_]records.RangeRecord{
        .{ .table_id = 11, .group_id = 501, .start_key = "", .end_key = "m" },
        .{ .table_id = 11, .group_id = 502, .start_key = "m" },
    };
    var second_parent_fence = parent_fence;
    second_parent_fence.owner_group_id = 502;
    second_parent_fence.peer_group_id = 502;
    second_parent_fence.namespace.shard_id = 502;
    second_parent_fence.namespace.range_id = 502;
    const split_fences = [_]@TypeOf(parent_fence){ parent_fence, second_parent_fence };
    split_parent.ranges = &split_ranges;
    split_parent.fences = &split_fences;
    var split_plan = plan;
    split_plan.external_fk_parents = &.{split_parent};
    try split_plan.validate(alloc);
    const digest = try plan.digest(alloc);
    // A coordinator may only stage the exact generations committed by this
    // job. A matching fence alone does not authorize another plan or phase.
    const donor_type = RewriteDonorAuthority;
    var job: Job = .{ .plan = plan, .plan_digest = digest, .state = .validating, .revision = 3 };
    var donor: donor_type = .{
        .worker = .{ .group = 1, .node = 7, .engine = .quepaxa, .incarnation = @splat(1), .generation = 2 },
        .placement_version = 2,
        .action = .begin_generation,
        .replacement_fence = old_fence,
        .replacement_command = try donor_type.controlDigest(alloc, .{ .action = .begin, .fence = old_fence, .generation_handoff = .{ .plan_id = id, .plan_digest = digest } }),
    };
    try donor.validate(id);
    try donor.requireJob(alloc, job, id);
    donor.replacement_command = try donor_type.controlDigest(alloc, .{ .action = .begin, .fence = old_fence });
    try std.testing.expectError(error.RestoreStagingScopeChanged, donor.requireJob(alloc, job, id));
    donor.action = .stage_parent;
    donor.replacement_fence = parent_fence;
    var entries = [_]donor_type.topology.ParentRetirementEntry{.{ .child_table_id = 9, .child_table_name = "children", .constraint_name = "fk", .generation = @splat(5), .next_generation = next_generation }};
    const command: donor_type.topology.Command = .{ .action = .stage_parent_retirement, .fence = parent_fence, .parent_retirement = .{ .plan_digest = digest, .entries = &entries } };
    donor.replacement_command = try donor_type.controlDigest(alloc, command);
    try donor.validate(id);
    try std.testing.expectError(error.RestoreStagingScopeChanged, donor.requireJob(alloc, job, id));
    job.state = .cutover;
    try donor.requireJob(alloc, job, id);
    entries[0].next_generation[0] ^= 1;
    donor.replacement_command = try donor_type.controlDigest(alloc, command);
    try std.testing.expectError(error.RestoreStagingScopeChanged, donor.requireJob(alloc, job, id));
    job.state = .canceling;
    donor.action = .cancel_fence;
    donor.replacement_command = try donor_type.controlDigest(alloc, .{ .action = .cancel, .fence = parent_fence });
    try donor.requireJob(alloc, job, id);
    job.state = .activating;
    try std.testing.expectError(error.RestoreStagingScopeChanged, donor.requireJob(alloc, job, id));
    const pending_bytes = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.encodePending(alloc, parent_fence, digest, &.{.{ .child_table_id = 9, .child_table_name = "children", .constraint_name = "fk", .generation = @splat(5), .next_generation = next_generation }});
    defer alloc.free(pending_bytes);
    const pending = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.Pending.decode(pending_bytes);
    const request: AuthorityRequest = .{ .node_id = 7, .plan_id = id, .include_plan = true, .owner_group = 501 };
    var conflicting_request = request;
    conflicting_request.receipt = .{ .state = .cutover, .owner_group = 502 };
    try std.testing.expectError(error.InvalidArgument, conflicting_request.validate());
    const job_json = try std.json.Stringify.valueAlloc(alloc, Job{ .plan = plan, .plan_digest = digest, .state = .activating, .revision = 4 }, .{});
    defer alloc.free(job_json);
    var response: AuthorityResponse = .{ .node_id = 7, .plan_id = id, .metadata_group_id = 1, .metadata_incarnation = "0123456789abcdef0123456789abcdef".*, .metadata_epoch = 9, .progress = .{ .state = .activating, .revision = 4 }, .job_json = job_json };
    for ([_]State{ .cutover, .canceling }) |phase| {
        var preparing = response;
        preparing.progress.?.state = phase;
        try std.testing.expectError(error.RestoreActivationDecisionMissing, preparing.parentControl(alloc, request, parent_fence, phase));
        const encoded = try std.json.Stringify.valueAlloc(alloc, Job{ .plan = plan, .plan_digest = digest, .state = phase, .revision = 4 }, .{});
        defer alloc.free(encoded);
        preparing.job_json = encoded;
        var control = try preparing.parentControl(alloc, request, parent_fence, phase);
        defer control.job.deinit();
        try std.testing.expectEqual(parent.table.table_id, control.parent.table.table_id);
        try std.testing.expectError(error.RestoreActivationDecisionMissing, preparing.parentActivationDecision(alloc, request, parent_fence, pending));
        preparing.progress.?.revision += 1;
        try std.testing.expectError(error.RestoreActivationDecisionMissing, preparing.parentControl(alloc, request, parent_fence, phase));
    }
    const decision = try response.parentActivationDecision(alloc, request, parent_fence, pending);
    try std.testing.expectEqual(@as(u64, 501), decision.owner_group_id);
    var ack_request = request;
    ack_request.receipt = .{ .state = .activating, .owner_group = 501 };
    const receipt = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.activationReceipt(parent_fence, digest, @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.publicationDigest(id, digest));
    response.receipt = receipt;
    try std.testing.expectError(error.RestoreActivationDecisionMissing, response.parentActivationDecision(alloc, ack_request, parent_fence, pending));
    const published_json = try std.json.Stringify.valueAlloc(alloc, Job{ .plan = plan, .plan_digest = digest, .state = .published, .revision = 5 }, .{});
    defer alloc.free(published_json);
    response.job_json = published_json;
    response.progress.?.state = .published;
    response.progress.?.revision = 5;
    _ = try response.parentActivationDecision(alloc, ack_request, parent_fence, pending);
    response.job_json = job_json;
    response.progress.?.state = .activating;
    response.progress.?.revision = 4;
    response.receipt = null;
    response.progress.?.state = .cutover;
    try std.testing.expectError(error.RestoreActivationDecisionMissing, response.parentActivationDecision(alloc, request, parent_fence, pending));
    response.progress.?.state = .activating;
    response.progress.?.revision = 5;
    try std.testing.expectError(error.RestoreActivationDecisionMissing, response.parentActivationDecision(alloc, request, parent_fence, pending));
    response.progress.?.revision = 4;
    var wrong_parent_fence = parent_fence;
    wrong_parent_fence.owner_group_id = 502;
    try std.testing.expectError(error.RestoreActivationDecisionMissing, response.parentActivationDecision(alloc, request, wrong_parent_fence, pending));
    const wrong_pending_bytes = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.encodePending(alloc, parent_fence, @splat(8), &.{.{ .child_table_id = 9, .child_table_name = "children", .constraint_name = "fk", .generation = @splat(5), .next_generation = next_generation }});
    defer alloc.free(wrong_pending_bytes);
    const wrong_pending = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.Pending.decode(wrong_pending_bytes);
    try std.testing.expectError(error.RestoreActivationDecisionMissing, response.parentActivationDecision(alloc, request, parent_fence, wrong_pending));
    const wrong_fk_bytes = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.encodePending(alloc, parent_fence, digest, &.{.{ .child_table_id = 9, .child_table_name = "children", .constraint_name = "other", .generation = @splat(5), .next_generation = next_generation }});
    defer alloc.free(wrong_fk_bytes);
    const wrong_fk = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.Pending.decode(wrong_fk_bytes);
    try std.testing.expectError(error.RestoreActivationDecisionMissing, response.parentActivationDecision(alloc, request, parent_fence, wrong_fk));
    const wrong_next_bytes = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.encodePending(alloc, parent_fence, digest, &.{.{ .child_table_id = 9, .child_table_name = "children", .constraint_name = "fk", .generation = @splat(5), .next_generation = @splat(7) }});
    defer alloc.free(wrong_next_bytes);
    const wrong_next = try @import("antfly_local_sources").storage_db_relational_integrity_generation_retirement.Pending.decode(wrong_next_bytes);
    try std.testing.expectError(error.RestoreActivationDecisionMissing, response.parentActivationDecision(alloc, request, parent_fence, wrong_next));
    var missing = plan;
    missing.external_fk_parents = &.{};
    try std.testing.expectError(error.RestoreDependencyMissing, missing.validate(alloc));
    var wrong = parent;
    wrong.foreign_keys = &.{.{ .child_table_id = 9, .child_table_name = "children", .constraint_name = "fk", .generation = @splat(5), .next_generation = @splat(7) }};
    var bad = plan;
    bad.external_fk_parents = &.{wrong};
    try std.testing.expectError(error.InvalidRestoreStaging, bad.validate(alloc));
    wrong.foreign_keys = &.{.{ .child_table_id = 9, .child_table_name = "children", .constraint_name = "other", .generation = @splat(5), .next_generation = next_generation }};
    bad.external_fk_parents = &.{wrong};
    try std.testing.expectError(error.InvalidRestoreStaging, bad.validate(alloc));
    wrong = parent;
    wrong.foreign_keys = &.{.{ .child_table_id = 9, .child_table_name = "renamed_children", .constraint_name = "fk", .generation = @splat(5), .next_generation = next_generation }};
    bad.external_fk_parents = &.{wrong};
    try std.testing.expectError(error.InvalidRestoreStaging, bad.validate(alloc));
    wrong = parent;
    var wrong_fence = parent_fence;
    wrong_fence.namespace.table_id = 12;
    wrong.fences = &.{wrong_fence};
    bad.external_fk_parents = &.{wrong};
    try std.testing.expectError(error.InvalidRestoreStaging, bad.validate(alloc));
}

test "relational integrity restore staging binds audiences only across a verified common cut" {
    const alloc = std.testing.allocator;
    const ns_a: @FieldType(OwnerContract.Scope, "source_namespace") = .{ .table_id = 7, .shard_id = 101, .range_id = 101 };
    const ns_b: @FieldType(OwnerContract.Scope, "source_namespace") = .{ .table_id = 9, .shard_id = 102, .range_id = 102 };
    const common: @import("antfly_local_sources").storage_db_relational_integrity_topology_contract.Fence = .{
        .role = .backup_snapshot,
        .transition_id = 55,
        .attempt = 3,
        .peer_group_id = 101,
        .owner_group_id = 101,
        .namespace = ns_a,
        .catalog_digest = @splat(1),
    };
    var second = common;
    second.namespace = ns_b;
    second.peer_group_id = 102;
    second.owner_group_id = 102;
    const first: SourceArtifact = .{ .target_group_id = 201, .source_namespace = ns_a, .format = .native, .snapshot_path = "first", .artifact_size_bytes = 1, .artifact_sha256 = @splat(1), .cohort_seal = .{ .fence = common, .digest = @splat(2) } };
    var other = [_]SourceArtifact{.{ .target_group_id = 202, .source_namespace = ns_b, .format = .native, .snapshot_path = "second", .artifact_size_bytes = 1, .artifact_sha256 = @splat(2), .cohort_seal = .{ .fence = second, .digest = @splat(3) } }};
    const targets = [_]Target{
        .{ .source_table_id = 9, .table = .{ .table_id = 19, .name = "b" }, .ranges = &.{}, .source_artifacts = &other },
        .{ .source_table_id = 7, .table = .{ .table_id = 17, .name = "a" }, .ranges = &.{}, .source_artifacts = &.{first} },
        .{ .source_table_id = 11, .table = .{ .table_id = 21, .name = "schema_only" }, .ranges = &.{}, .empty_generation = true },
    };
    var plan: Plan = .{ .id = @splat(1), .cohort_digest = @splat(4), .targets = &targets };
    try plan.bindCohortAudiences(alloc, false);
    defer alloc.free(plan.audience_bindings);
    const expected = [_]OwnerContract.AudienceBinding{ .{ .source_table = 7, .target_table = 17 }, .{ .source_table = 9, .target_table = 19 } };
    try std.testing.expectEqualDeep(@as([]const OwnerContract.AudienceBinding, &expected), plan.audience_bindings);
    var single: Plan = .{ .id = plan.id, .cohort_digest = plan.cohort_digest, .targets = targets[1..] };
    try single.bindCohortAudiences(alloc, false);
    try std.testing.expectEqual(@as(usize, 0), single.audience_bindings.len);
    try single.bindCohortAudiences(alloc, true);
    defer alloc.free(single.audience_bindings);
    try std.testing.expectEqualDeep(@as([]const OwnerContract.AudienceBinding, expected[0..1]), single.audience_bindings);
    try std.testing.expectError(error.InvalidRestoreStaging, single.validateCohortAudienceBindings(expected[1..]));
    var unsealed_artifact = first;
    unsealed_artifact.cohort_seal = null;
    var without_seal = targets[1];
    without_seal.source_artifacts = &.{unsealed_artifact};
    single.targets = &.{without_seal};
    try std.testing.expectError(error.InvalidRestoreStaging, single.validateCohortAudienceBindings(single.audience_bindings));

    const changed = [_]OwnerContract.AudienceBinding{ expected[0], .{ .source_table = 9, .target_table = 21 } };
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validateCohortAudienceBindings(&changed));
    other[0].cohort_seal.?.fence.attempt += 1;
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validateCohortAudienceBindings(plan.audience_bindings));
}

test "relational integrity restore staging retains released catalog binding with independent public JSON" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    const native = local.storage_db_relational_integrity_json;
    const table: local.system_catalog_domain.Resource = .{ .kind = .table, .id = 7, .parent_id = 2, .name = "t", .storage_name = "p" };
    const expected =
        \\{"native_service":null,"kind":"table","id":7,"parent_id":2,"name":[116],"tablespace_id":0,"storage_name":[112],"placement_policy":{"placement_role":null,"desired_replica_count":null,"min_ranges":null},"location_json":[110,117,108,108],"source_json":[110,117,108,108],"graph_tables":[],"graph_indexes":[],"graph_revision":1}
    ;
    var target: Target = .{ .source_table_id = 3, .table = .{ .table_id = 7, .name = "p" }, .ranges = &.{}, .catalog_binding = table };
    var wire: std.Io.Writer.Allocating = .init(a);
    defer wire.deinit();
    var stream: std.json.Stringify = .{ .writer = &wire.writer, .options = .{} };
    try native.write(target, &stream);
    try std.testing.expect(std.mem.indexOf(u8, wire.written(), "\"catalog_binding\":" ++ expected) != null);
    const public = try std.json.Stringify.valueAlloc(a, table, .{});
    defer a.free(public);
    try std.testing.expect(std.mem.indexOf(u8, public, "native_service") == null);
    try std.testing.expect(std.mem.indexOf(u8, public, "graph_") == null);
    target.catalog_binding.?.sql_relation_id = 13;
    var current: std.Io.Writer.Allocating = .init(a);
    defer current.deinit();
    var writer: std.json.Stringify = .{ .writer = &current.writer, .options = .{} };
    try native.write(target, &writer);
    try std.testing.expect(std.mem.indexOf(u8, current.written(), "\"sql_relation_id\":13") != null);
    try std.testing.expect(!std.mem.eql(u8, current.written(), wire.written()));
}

test "relational integrity restore staging retains released native table bytes and binds all extensions" {
    const a = std.testing.allocator;
    const native = @import("antfly_local_sources").storage_db_relational_integrity_json;
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    var stream: std.json.Stringify = .{ .writer = &output.writer, .options = .{} };
    var record: records.TableRecord = .{ .table_id = 7, .name = "t" };
    try native.write(record, &stream);
    // v0.3.12 reflected all 19 fields. In particular the integrity encoding
    // includes query_indexes_json and the two default object storage fields.
    const expected =
        \\{"relational_retirement_json":[],"lake_index_catalog_json":[],"storage":{"engine":"local","dense_embeddings":"primary_lsm"},"object_storage_generation":0,"object_storage_identity":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],"storage_migration":null,"table_id":7,"name":[116],"description":[],"schema_json":[],"read_schema_json":[],"indexes_json":[123,125],"query_indexes_json":[],"replication_sources_json":[91,93],"placement_role":[100,97,116,97],"restore_backup_id":[],"restore_location":[],"desired_replica_count":3,"min_ranges":1}
    ;
    try std.testing.expectEqualStrings(expected, output.written());
    const digest = OwnerContract.digest(expected);
    record.storage.primary_key_policy_id = .{ .bytes = @splat(9) };
    record.routing_has_dag = true;
    record.routing_storage_binding = @splat(2);
    record.sql_materialized_view_id = 12;
    record.sql_native_indexes_json = "[]";
    record.full_text_read_index = "text_3";
    record.schema_reader_requirements = .{ .encoding_version = 25, .semantic_version = 13 };
    var bound: std.Io.Writer.Allocating = .init(a);
    defer bound.deinit();
    var writer: std.json.Stringify = .{ .writer = &bound.writer, .options = .{} };
    try native.write(record, &writer);
    try std.testing.expect(!std.mem.eql(u8, &digest, &OwnerContract.digest(bound.written())));
    var reread = try std.json.parseFromSlice(records.TableRecord, a, bound.written(), .{});
    defer reread.deinit();
    try std.testing.expectEqualDeep(record, reread.value);
}

test "relational integrity restore staging shares one plan across document and typed tables" {
    const parent_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"id_unique","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const child_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","foreign_keys":[{"name":"parent_fk","child_columns":["parent_id"],"parent_table":"restored_parent","parent_columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"parent_id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const targets = [_]Target{
        .{ .source_table_id = 1, .table = .{ .table_id = 11, .name = "restored_documents", .schema_json = "{}" }, .ranges = &.{.{ .table_id = 11, .group_id = 701, .range_id = 701, .doc_identity_shard_id = 701, .doc_identity_range_id = 701, .start_key = "" }} },
        .{ .source_table_id = 2, .table = .{ .table_id = 12, .name = "restored_parent", .schema_json = parent_schema }, .ranges = &.{.{ .table_id = 12, .group_id = 702, .range_id = 702, .doc_identity_shard_id = 702, .doc_identity_range_id = 702, .start_key = "" }} },
        .{ .source_table_id = 3, .table = .{ .table_id = 13, .name = "restored_child", .schema_json = child_schema }, .ranges = &.{.{ .table_id = 13, .group_id = 703, .range_id = 703, .doc_identity_shard_id = 703, .doc_identity_range_id = 703, .start_key = "" }} },
    };
    const plan: Plan = .{ .id = @splat(7), .cohort_digest = @splat(9), .targets = &targets };
    try plan.validate(std.testing.allocator);
    const command: Command = .{ .id = plan.id, .action = .reserve, .plan = plan };
    const bytes = try std.json.Stringify.valueAlloc(std.testing.allocator, command, .{});
    defer std.testing.allocator.free(bytes);
    var decoded = try parseCommand(std.testing.allocator, bytes);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(usize, 3), decoded.value.plan.?.targets.len);
    const missing_parent = [_]Target{ targets[0], targets[2] };
    var incomplete = plan;
    incomplete.targets = &missing_parent;
    try std.testing.expectError(error.RestoreDependencyMissing, incomplete.validate(std.testing.allocator));
}

test "relational integrity restore staging rewrite intent binds original schema source pin and immutable target" {
    const alloc = std.testing.allocator;
    const old_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"x":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    const new_schema =
        \\{"version":2,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"rows_pkey","columns":["x"],"primary":true,"timing":"immediate"}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"x":{"type":"integer","nullable":false}},"required":["x"],"additionalProperties":false}}}}
    ;
    const id = try idForAttempt(7, 1);
    const source: @import("antfly_local_sources").storage_db_online_source_contract.Scope = .{
        .fence = .{ .role = .rewrite_source, .transition_id = 7, .attempt = 1, .owner_group_id = 301, .peer_group_id = 401, .namespace = .{ .table_id = 9, .shard_id = 301, .range_id = 301 }, .catalog_digest = @splat(4) },
        .receiver_namespace = .{ .table_id = 10, .shard_id = 401, .range_id = 401 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
    };
    var artifacts = [_]SourceArtifact{.{ .target_group_id = 401, .source_namespace = source.fence.namespace, .format = .portable, .snapshot_path = "cut/source.afb2", .artifact_size_bytes = 100, .artifact_sha256 = @splat(5), .rewrite = .{ .program_digest = @splat(6), .retained_pin = source.pin(), .snapshot_certificate = @splat(7), .retained_epoch = 1, .retained_start = 8, .source_applied_index = 20, .source_scope = source } }};
    var targets = [_]Target{.{ .source_table_id = 9, .table = .{ .table_id = 10, .name = "rows", .schema_json = new_schema }, .ranges = &.{.{ .table_id = 10, .group_id = 401, .range_id = 401, .doc_identity_shard_id = 401, .doc_identity_range_id = 401, .start_key = "" }}, .source_artifacts = &artifacts, .replace = .{ .table = .{ .table_id = 9, .name = "rows", .schema_json = old_schema }, .ranges = &.{.{ .table_id = 9, .group_id = 301, .start_key = "" }} }, .rewrite = .{ .source_schemas = &.{old_schema}, .target_schema = new_schema, .program_digest = @splat(6) } }};
    targets[0].replace.?.fences = &.{source.fence};
    targets[0].generation_handoffs = &.{.{ .source_group_id = 301, .target_group_id = 401, .source_namespace = source.fence.namespace, .admissions = &.{}, .admissions_digest = try @import("antfly_local_sources").storage_portable_backup.sourceGenerationAdmissionSummaryDigest(source.fence.namespace, &.{}), .retired_digest = @splat(8), .retired_count = 0 }};
    const plan: Plan = .{ .id = id, .cohort_digest = @splat(7), .targets = &targets };
    try plan.validate(alloc);
    const original_digest = try plan.digest(alloc);
    const legacy_json = try std.json.Stringify.valueAlloc(alloc, plan, .{});
    defer alloc.free(legacy_json);
    try std.testing.expect(std.mem.indexOf(u8, legacy_json, "constraint_name_guard") == null);
    var named_targets = targets;
    named_targets[0].rewrite_sources = &.{source};
    var named = plan;
    named.targets = &named_targets;
    var old_digest: Digest = undefined;
    std.crypto.hash.Blake3.hash(old_schema, &old_digest, .{});
    named.constraint_name_guard = .{
        .target = .{ .name = "rows" },
        .logical_table = "rows",
        .owner = .{ .table_id = 9, .schema_version = 1, .schema_digest = old_digest, .kind = .table },
        .incarnation = @splat(1),
        .constraint_name_admission = .{ .namespace_id = 1, .names = &.{.{ .name = "rows_pkey", .kind = .primary }} },
    };
    try named.validate(alloc);
    const named_json = try std.json.Stringify.valueAlloc(alloc, named, .{});
    defer alloc.free(named_json);
    var recovered = try std.json.parseFromSlice(Plan, alloc, named_json, .{ .allocate = .alloc_always });
    defer recovered.deinit();
    try recovered.value.validate(alloc);
    try std.testing.expectEqualDeep(try named.digest(alloc), try recovered.value.digest(alloc));
    const intent = try named.rewriteIntentDigest(alloc);
    var changed = named;
    changed.constraint_name_guard.?.incarnation[0] ^= 1;
    try std.testing.expect(!std.mem.eql(u8, &intent, &try changed.rewriteIntentDigest(alloc)));
    changed = named;
    changed.constraint_name_guard.?.owner.schema_digest[0] ^= 1;
    try std.testing.expectError(error.InvalidRestoreStaging, changed.validate(alloc));
    changed = named;
    changed.constraint_name_guard.?.owner.schema_version += 1;
    try std.testing.expectError(error.InvalidRestoreStaging, changed.validate(alloc));
    changed = named;
    changed.constraint_name_guard.?.constraint_name_admission.?.names = &.{.{ .name = "rows_pkey", .kind = .unique }};
    try std.testing.expectError(error.InvalidRestoreStaging, changed.validate(alloc));
    changed = named;
    changed.constraint_name_guard.?.constraint_name_admission.?.names = &.{.{ .name = "other_pkey", .kind = .primary }};
    try std.testing.expectError(error.InvalidRestoreStaging, changed.validate(alloc));
    const scope = try ownerScope(alloc, plan, original_digest, targets[0], targets[0].ranges[0]);
    try std.testing.expectEqualSlices(u8, &source.pin(), &scope.rewrite.?.retained_pin);
    targets[0].rewrite.?.default_columns = &.{"x"};
    try std.testing.expect(!std.mem.eql(u8, &original_digest, &try plan.digest(alloc)));
    targets[0].rewrite.?.default_columns = &.{};
    targets[0].rewrite.?.source_schemas = &.{new_schema};
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
    targets[0].rewrite.?.source_schemas = &.{old_schema};
    artifacts[0].rewrite.?.source_scope = null;
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
    artifacts[0].rewrite.?.source_scope = source;
    artifacts[0].rewrite.?.program_digest = @splat(9);
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(alloc));
}

test "relational integrity restore staging query population derives owner scopes without inventing archived sources" {
    const a = std.testing.allocator;
    const local = @import("antfly_local_sources");
    var compiled = try local.sql_compiler.compile(a, "CREATE TABLE populated(n BIGINT,j JSONB)", .{});
    defer compiled.deinit();
    const schema = try local.sql_ddl_runtime.createSchemaAlloc(a, compiled.statement.create_table);
    defer a.free(schema);
    const schema_digest = try runtimeSchemaDigestForTable(a, schema);
    const capture: local.storage_db_relational_population_contract.Capture = .{
        .capture_id = @splat(1),
        .expires_at_ms = 9000000000000,
        .definition = @splat(2),
        .source_definition = @splat(3),
        .target_schema = schema_digest,
        .principal_instance = @splat(5),
        .catalog_revision = 6,
        .write_version = 7,
    };
    var targets = [_]Target{.{
        .source_table_id = 0,
        .population = capture,
        .table = .{ .table_id = 11, .name = "population_storage", .schema_json = schema, .min_ranges = 2 },
        .catalog_binding = .{ .kind = .table, .id = 11, .parent_id = 2, .name = "populated", .storage_name = "population_storage" },
        .ranges = &.{
            .{ .table_id = 11, .group_id = 701, .range_id = 701, .doc_identity_shard_id = 701, .doc_identity_range_id = 701, .start_key = "", .end_key = "m" },
            .{ .table_id = 11, .group_id = 702, .range_id = 702, .doc_identity_shard_id = 702, .doc_identity_range_id = 702, .start_key = "m" },
        },
    }};
    const plan: Plan = .{ .id = @splat(7), .cohort_digest = @splat(9), .targets = &targets };
    try plan.validate(a);
    const digest = try plan.digest(a);
    const first = try ownerScope(a, plan, digest, targets[0], targets[0].ranges[0]);
    const second = try ownerScope(a, plan, digest, targets[0], targets[0].ranges[1]);
    try first.validate();
    try second.validate();
    try std.testing.expectEqual(@as(u64, 0), first.source_namespace.table_id);
    try std.testing.expectEqual(@as(u64, 701), first.population.?.partition);
    try std.testing.expectEqual(@as(u64, 702), second.population.?.partition);
    try std.testing.expect(!std.mem.eql(u8, &first.digest(), &second.digest()));
    var bootstrap = try ownerBootstrapForRangeIndex(a, plan, digest, targets[0], 0);
    try bootstrap.validate();
    try std.testing.expect(bootstrap.source_generation_proof_digest == null);
    const command: Command = .{ .id = plan.id, .action = .reserve, .plan = plan };
    const bytes = try std.json.Stringify.valueAlloc(a, command, .{});
    defer a.free(bytes);
    var decoded = try parseCommand(a, bytes);
    defer decoded.deinit();
    try decoded.value.plan.?.validate(a);
    try std.testing.expectEqualDeep(capture, decoded.value.plan.?.targets[0].population.?);
    try plan.requireDistributedTimelines(a);
    targets[0].table.requires_statement_timeline = true;
    try std.testing.expectError(error.InvalidRestoreStaging, plan.requireDistributedTimelines(a));
    targets[0].table.requires_statement_timeline = false;
    targets[0].source_table_id = 9;
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(a));
    targets[0].source_table_id = 0;
    targets[0].population.?.target_schema = @splat(8);
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(a));
    targets[0].population = capture;
    targets[0].catalog_binding = null;
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(a));
    targets[0].catalog_binding = .{ .kind = .table, .id = 11, .parent_id = 2, .name = "populated", .storage_name = "population_storage" };
    const population = local.storage_db_relational_population_contract;
    targets[0].population.?.transaction_rows = .{
        .transaction = @splat(6),
        .generation_nonce = @splat(10),
        .source_rows = 0,
        .partitions = &.{.{ .partition = 701, .rows = 0, .content = population.contentStart() }},
    };
    try targets[0].population.?.validate();
    try std.testing.expectError(error.InvalidRestoreStaging, plan.validate(a));
    var unbound = first;
    unbound.population = targets[0].population.?.forPartition(701);
    unbound.source_artifact_digest = try unbound.population.?.digest();
    try std.testing.expectError(error.InvalidRestoreStagingCommand, unbound.validate());
    const owner_contract = local.storage_db_restore_staging_contract;
    var cursor = try population.Cursor.init(first.population.?);
    cursor.transaction_rows = unbound.population.?.transaction_rows;
    cursor.content = population.contentStart();
    const progress: owner_contract.Progress = .{
        .scope = first,
        .population = cursor,
        .source_generation_proofs_complete = true,
        .artifacts_complete = true,
        .logical_digest = cursor.chain,
    };
    try std.testing.expectError(error.InvalidRestoreStagingCommand, progress.encode(a));
    var forged = first;
    forged.source_namespace = .{ .table_id = 9, .shard_id = 4, .range_id = 4 };
    try std.testing.expectError(error.InvalidRestoreStagingCommand, forged.validate());
}

test "staged trigger handoff validates actual source attributes and recomputes fresh physical state" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const local = @import("antfly_local_sources");
    const state: local.sql_catalog.triggers.State = .{ .metadata_incarnation = @splat(1), .table_id = 7, .generation = 3, .next_id = 2, .entries = &.{.{ .id = 1, .generation = 1, .name = "touch", .timing = .before, .level = .row, .events = .{ .update = true }, .function = .{ .database = "antfly", .namespace = "public", .name = "touch", .namespace_id = 2, .id = 9 } }} };
    const original_json = try std.fmt.allocPrint(a, "{{\"version\":1,\"sql_triggers\":{s}}}", .{try state.encode(a)});
    var target: Target = .{ .source_table_id = 7, .table = .{ .table_id = 8, .name = "fresh", .schema_json = original_json }, .ranges = &.{} };
    var source = try @import("column_identity_definition.zig").initial(a, .{ .table_id = 7, .name = "source", .schema_json = original_json });
    defer source.deinit();
    try prepareTargetTriggersAlloc(a, &target, .{ .source_schema_json = original_json, .source_columns = source.value, .destination_incarnation = @splat(1) });
    try validateTargetTriggers(a, target);
    var actual = (try @import("trigger_catalog.zig").schemaState(a, target.table)).?;
    defer actual.deinit();
    try std.testing.expectEqual(@as(u64, 8), actual.value.table_id);
    try std.testing.expectEqual(@as(u64, 4), actual.value.generation);
    try std.testing.expectEqual(@as(u64, 9), actual.value.entries[0].function.id);
    // Empty-generation validation permits the exact trigger identity handoff
    // in addition to existing sequence-reference changes, never unrelated DDL.
    var destination_columns = try @import("column_identity_definition.zig").initial(a, target.table);
    defer destination_columns.deinit();
    const sequence_source = try triggerHandoffSchemaAlloc(a, original_json, target);
    try @import("column_sequence_handoff.zig").requireOwnerReferences(a, sequence_source, target.table.schema_json, 7, destination_columns.value, &.{});
    const unrelated = try std.mem.replaceOwned(u8, a, target.table.schema_json, "\"version\":1", "\"version\":2");
    try std.testing.expectError(error.InvalidRestoreStaging, @import("column_sequence_handoff.zig").requireOwnerReferences(a, sequence_source, unrelated, 7, destination_columns.value, &.{}));
    var forged = target;
    forged.trigger_handoff.?.source_columns.epoch.digest = @splat(3);
    try std.testing.expectError(error.InvalidRestoreStaging, validateTargetTriggers(a, forged));
    forged = target;
    forged.trigger_handoff = null;
    try std.testing.expectError(error.InvalidRestoreStaging, validateTargetTriggers(a, forged));
    forged = target;
    forged.trigger_handoff.?.destination_incarnation = @splat(5);
    try std.testing.expectError(error.CatalogGenerationChanged, validateTargetTriggers(a, forged));
}

test "staged trigger handoff preserves immutable historical layout and canonical old row bytes" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    const a = region.allocator();
    const local = @import("antfly_local_sources");
    const state: local.sql_catalog.triggers.State = .{ .metadata_incarnation = @splat(1), .table_id = 7, .generation = 3 };
    const tail = "\"storage_mode\":\"relational\",\"default_type\":\"row\",\"document_schemas\":{\"row\":{\"schema\":{\"type\":\"object\",\"properties\":{\"id\":{\"type\":\"integer\"}},\"additionalProperties\":false}}}";
    const old_json = try std.fmt.allocPrint(a, "{{\"version\":1,{s},\"sql_triggers\":{s}}}", .{ tail, try state.encode(a) });
    const active_json = try std.fmt.allocPrint(a, "{{\"version\":2,{s},\"sql_triggers\":{s}}}", .{ tail, try state.encode(a) });
    var parsed = try local.schema_mod.parseValidatedTableSchema(a, old_json);
    defer parsed.deinit(a);
    const historical = try local.schema_mod.deriveRuntimeTableSchema(a, parsed);
    defer local.storage_schema.freeSchema(a, historical);
    const before_layout = try local.storage_schema.serializeSchema(a, historical);
    const codec = local.storage_db_algebraic_relational_row_codec;
    const ordinal = for (historical.relational_columns, 0..) |column, i| {
        if (std.mem.eql(u8, column.path, "id")) break i;
    } else return error.TestUnexpectedResult;
    const cells = [_]codec.Cell{.{ .ordinal = @intCast(ordinal), .path = "id", .value_type = .i64_val, .value = .{ .i64_val = 42 } }};
    const row = try codec.serializeOrdinal(a, historical.version, historical.relational_columns, &cells, @splat(0x5a));
    var target: Target = .{ .source_table_id = 7, .table = .{ .table_id = 8, .name = "fresh", .schema_json = active_json, .read_schema_json = old_json }, .ranges = &.{} };
    var source = try @import("column_identity_definition.zig").initial(a, .{ .table_id = 7, .name = "source", .schema_json = active_json });
    defer source.deinit();
    try prepareTargetTriggersAlloc(a, &target, .{ .source_schema_json = active_json, .source_columns = source.value, .destination_incarnation = @splat(1) });
    try validateTargetTriggers(a, target);
    try std.testing.expectEqualStrings(old_json, target.table.read_schema_json);
    var after = try local.schema_mod.parseValidatedTableSchema(a, target.table.read_schema_json);
    defer after.deinit(a);
    const restored = try local.schema_mod.deriveRuntimeTableSchema(a, after);
    defer local.storage_schema.freeSchema(a, restored);
    const after_layout = try local.storage_schema.serializeSchema(a, restored);
    try std.testing.expectEqualSlices(u8, before_layout, after_layout);
    try codec.validateOrdinal(row, restored);
    try std.testing.expectEqual(@as(u32, 1), try codec.rowSchemaVersion(row));
    const decoded = try codec.reconstructOrdinalValueAlloc(a, row, restored);
    const body = try std.json.parseFromSliceLeaky(std.json.Value, a, decoded, .{});
    try std.testing.expectEqual(@as(i64, 42), body.object.get("id").?.integer);
}

/// User admission may still be canceled before this native decision. Once
/// irreversible owner activation/retirement is committed, only forward-only
/// completion of this exact plan remains; user revocation cannot strand it.
pub fn decisionCommitted(job: Job) bool {
    if (job.state == .activating or job.state == .published) return true;
    if (job.state != .cutover) return false;
    for (job.plan.targets) |target| if (target.graph_retirement_digest != null or target.generation_handoffs.len != 0) return true;
    return false;
}

test "restore trigger user authorization stops at the exact irreversible native decision" {
    var target: Target = .{ .source_table_id = 70, .table = .{ .table_id = 71, .name = "restored" }, .ranges = &.{} };
    var job: Job = .{ .plan = .{ .id = @splat(1), .cohort_digest = @splat(2), .targets = &.{target} }, .plan_digest = @splat(3) };
    try std.testing.expect(!decisionCommitted(job));
    job.state = .validating;
    try std.testing.expect(!decisionCommitted(job));
    job.state = .cutover;
    try std.testing.expect(!decisionCommitted(job));
    target.graph_retirement_digest = @splat(4);
    job.plan.targets = &.{target};
    try std.testing.expect(decisionCommitted(job));
    job.state = .activating;
    try std.testing.expect(decisionCommitted(job));
    job.state = .published;
    try std.testing.expect(decisionCommitted(job));
}
