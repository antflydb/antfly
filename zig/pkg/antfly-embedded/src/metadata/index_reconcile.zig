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

pub const std = @import("std");
const record_reader = @import("antfly-json").records;
pub const stored_destination_authorization = @import("../api/stored_destination_authorization.zig");
const resolver_catalog = @import("../storage/db/catalog/resolver_catalog.zig");
pub const db_mod = @import("../storage/db/selected_root.zig").db;
pub const internal_keys = @import("../storage/internal_keys.zig");
pub const managed_embedder = @import("../inference/managed_embedder.zig");
pub const coverage_policy = @import("../api/coverage_policy.zig");
pub const table_index_config = @import("../api/table_index_config.zig");
pub const indexes_api = @import("../api/indexes.zig");
const index_manager = @import("../storage/db/catalog/index_manager.zig");
pub const enrichment_config_validation = @import("../storage/db/enrichment/config_validation.zig");
/// Results of reconciling indexes and producers in one local DB.
pub const IndexReconcileSummary = struct {
    indexes_added: usize = 0,
    indexes_removed: usize = 0,
    indexes_pending: usize = 0,
    missing_graph_index: bool = false,
    enrichments_added: usize = 0,
    enrichments_updated: usize = 0,
    enrichments_removed: usize = 0,
    resolvers_added: usize = 0,
    resolvers_updated: usize = 0,
    resolvers_removed: usize = 0,

    pub fn indexManagerCatalogChanged(self: @This()) bool {
        return self.indexes_added > 0 or self.indexes_removed > 0 or
            self.resolvers_added > 0 or self.resolvers_updated > 0 or self.resolvers_removed > 0;
    }
};

pub const ReconcileDbIndexOptions = struct {
    /// Hidden restore owners admit physical projections while empty. External
    /// enrichment/resolution producers remain disabled until publication.
    restore_build_only: bool = false,
    drain_resolver_backfill: bool = true,
    embedding_options: managed_embedder.InitOptions = .{},
    source_table: []const u8 = "",
    destination_authorizer: ?stored_destination_authorization.Authorizer = null,

    fn managedEmbeddingOptions(self: ReconcileDbIndexOptions) managed_embedder.InitOptions {
        var options = self.embedding_options;
        if (self.source_table.len != 0 and options.inference_connections != null) {
            options.source_table = self.source_table;
            options.enable_index_attribution = true;
        }
        return options;
    }
};

pub fn dbIndexReconciliationCanMutate(db: *const db_mod.DB) bool {
    return db.open_mode != .query_readonly and db.open_mode != .status_only;
}

pub fn reconcileDbIndexesWithOptions(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    indexes_json: []const u8,
    options: ReconcileDbIndexOptions,
) !IndexReconcileSummary {
    if (options.restore_build_only) {
        if (!dbIndexReconciliationCanMutate(db)) return error.ReadOnly;
        const removed = try removeMissingIndexes(alloc, db, indexes_json);
        const indexes = try ensureIndexes(alloc, db, indexes_json);
        try db.syncIndexes(true);
        return .{ .indexes_added = indexes.added, .indexes_removed = removed + indexes.removed, .indexes_pending = indexes.pending, .missing_graph_index = indexes.missing_graph_index };
    }
    var desired_enrichments = std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig).empty;
    defer {
        for (desired_enrichments.items) |*cfg| cfg.deinit(alloc);
        desired_enrichments.deinit(alloc);
    }
    try collectDesiredEnrichmentsFromJson(alloc, indexes_json, options.managedEmbeddingOptions(), &desired_enrichments);
    try indexes_api.validateArtifactEnrichmentConfigs(alloc, desired_enrichments.items);
    dedupeDesiredEnrichments(alloc, &desired_enrichments);
    try indexes_api.sortArtifactEnrichmentsByDependency(alloc, desired_enrichments.items);

    // Read/query opens attach to already-persisted index state only. Metadata-driven
    // materialization is owned by writable provisioners so stale readers never
    // race the single-writer root contract.
    if (!dbIndexReconciliationCanMutate(db)) return .{};

    var retry_arena = std.heap.ArenaAllocator.init(alloc);
    defer retry_arena.deinit();
    var retired: ProducerRetirements = .{};
    const enrichment_summary = ensureEnrichments(db, desired_enrichments.items) catch |err| switch (err) {
        error.EnrichmentInUse => blk: {
            // The usual resolver pass checks this before any index retirement.
            try stored_destination_authorization.authorizeIndexesJson(alloc, indexes_json, options.source_table, options.destination_authorizer);
            const scratch = retry_arena.allocator();
            const root = try std.json.parseFromSliceLeaky(std.json.Value, scratch, indexes_json, .{});
            if (root != .object) return error.InvalidTableIndexMetadata;
            const current = try db.listIndexes(scratch);
            break :blk try retired.retry(scratch, db, current, root.object, null, desired_enrichments.items);
        },
        else => return err,
    };
    const resolver_summary = try ensureResolversWithOptions(alloc, db, indexes_json, .{
        .drain_backfill = options.drain_resolver_backfill,
        .source_table = options.source_table,
        .destination_authorizer = options.destination_authorizer,
    });
    const removed_before_admission = if (retired.count != 0) retired.count else try removeMissingIndexes(alloc, db, indexes_json);
    const index_summary = try ensureIndexesScoped(alloc, db, indexes_json, false, &retired);
    const enrichments_removed = try removeMissingEnrichments(alloc, db, desired_enrichments.items);
    const indexes_removed = removed_before_admission + index_summary.removed;
    if (index_summary.added > 0 or indexes_removed > 0 or enrichment_summary.changed() or enrichments_removed > 0 or resolver_summary.changed()) {
        const pending = db.pendingWorkStats();
        if (pending.enrichment.error_count == 0) {
            // Reconciliation persists catalog/applied-sequence state through the
            // primary store. Avoid forcing every newly-created empty index WAL
            // during create-table; repair/replay paths force-sync real index
            // mutations after applying data.
            try db.core.index_manager.syncAll(false);
        }
    }
    return .{
        .indexes_added = index_summary.added,
        .indexes_removed = indexes_removed,
        .indexes_pending = index_summary.pending,
        .missing_graph_index = index_summary.missing_graph_index,
        .enrichments_added = enrichment_summary.added,
        .enrichments_updated = enrichment_summary.updated,
        .enrichments_removed = enrichments_removed,
        .resolvers_added = resolver_summary.added,
        .resolvers_updated = resolver_summary.updated,
        .resolvers_removed = resolver_summary.removed,
    };
}

fn collectArtifactReferences(value: std.json.Value, required: *std.StringHashMap(void)) !void {
    switch (value) {
        .object => |object| {
            var it = object.iterator();
            while (it.next()) |entry| {
                const name = entry.key_ptr.*;
                if (entry.value_ptr.* == .string and
                    (std.mem.eql(u8, name, "artifact") or std.mem.eql(u8, name, "artifact_name") or std.mem.eql(u8, name, "embedding_name") or std.mem.eql(u8, name, "source_artifact_name")))
                    try required.put(entry.value_ptr.string, {});
                try collectArtifactReferences(entry.value_ptr.*, required);
            }
        },
        .array => |array| for (array.items) |item| {
            try collectArtifactReferences(item, required);
        },
        else => {},
    }
}

/// Reconcile one catalog index without applying sibling index, resolver, or
/// table-schema changes carried by the same metadata snapshot.
/// This is the storage boundary used by online index DDL after its foreground
/// write-capability barrier has completed (or partially completed).
pub fn reconcileDbIndexTargetWithOptions(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    indexes_json: []const u8,
    index_name: []const u8,
    options: ReconcileDbIndexOptions,
) !IndexReconcileSummary {
    if (!dbIndexReconciliationCanMutate(db)) return .{};
    if (index_name.len == 0 or indexes_api.isReservedIndexMetadataEntry(index_name))
        return error.InvalidTableIndexMetadata;

    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |value| value,
        else => return error.InvalidTableIndexMetadata,
    };

    var desired_enrichments = std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig).empty;
    defer {
        for (desired_enrichments.items) |*cfg| cfg.deinit(alloc);
        desired_enrichments.deinit(alloc);
    }
    try collectDesiredEnrichmentsFromJson(alloc, indexes_json, options.managedEmbeddingOptions(), &desired_enrichments);
    try indexes_api.validateArtifactEnrichmentConfigs(alloc, desired_enrichments.items);
    dedupeDesiredEnrichments(alloc, &desired_enrichments);
    try indexes_api.sortArtifactEnrichmentsByDependency(alloc, desired_enrichments.items);

    var target_enrichments = std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig).empty;
    defer {
        for (target_enrichments.items) |*cfg| cfg.deinit(alloc);
        target_enrichments.deinit(alloc);
    }

    const current = try db.listIndexes(alloc);
    defer db_mod.types.freeIndexConfigs(alloc, current);
    var target_summary: IndexEnsureSummary = .{};
    var target_value: ?std.json.Value = null;
    var target_array_form = false;

    if (object.get("indexes")) |indexes_value| {
        const items = switch (indexes_value) {
            .array => |array| array.items,
            else => return error.InvalidTableIndexMetadata,
        };
        for (items) |item| {
            const name = try indexDefinitionName(item);
            if (!std.mem.eql(u8, name, index_name)) continue;
            if (target_value != null) return error.InvalidTableIndexMetadata;
            target_value = item;
            target_array_form = true;
        }
    } else {
        if (object.get(index_name)) |config_value| {
            target_value = config_value;
        }
    }

    if (target_value) |value| {
        try indexes_api.collectArtifactEnrichmentsFromValueWithOptions(alloc, value, options.managedEmbeddingOptions(), &target_enrichments);
        // Root producers are shared declarations, but activation owns only the
        // transitive dependency closure of its target. The desired list is
        // already in topological order, so append selected nodes in that order.
        var required = std.StringHashMap(void).init(alloc);
        defer required.deinit();
        try collectArtifactReferences(value, &required);
        for (target_enrichments.items) |cfg| {
            try required.put(cfg.name, {});
            if (cfg.source_artifact_name.len != 0) try required.put(cfg.source_artifact_name, {});
        }
        var cursor = desired_enrichments.items.len;
        while (cursor > 0) {
            cursor -= 1;
            const cfg = desired_enrichments.items[cursor];
            if (required.contains(cfg.name) and cfg.source_artifact_name.len != 0)
                try required.put(cfg.source_artifact_name, {});
        }
        for (desired_enrichments.items) |cfg| {
            if (!required.contains(cfg.name)) continue;
            var owned = try db_mod.types.EnrichmentConfig.clone(alloc, cfg);
            errdefer owned.deinit(alloc);
            try target_enrichments.append(alloc, owned);
        }
        dedupeDesiredEnrichments(alloc, &target_enrichments);
        try indexes_api.sortArtifactEnrichmentsByDependency(alloc, target_enrichments.items);
    }
    const target_json = if (target_value) |value| try std.json.Stringify.valueAlloc(alloc, value, .{}) else null;
    defer if (target_json) |json| alloc.free(json);
    if (target_json) |json| try stored_destination_authorization.authorizeIndexesJson(alloc, json, options.source_table, options.destination_authorizer);
    var retry_arena = std.heap.ArenaAllocator.init(alloc);
    defer retry_arena.deinit();
    var retired: ProducerRetirements = .{};
    const enrichment_summary = ensureEnrichments(db, target_enrichments.items) catch |err| switch (err) {
        error.EnrichmentInUse => try retired.retry(retry_arena.allocator(), db, current, object, index_name, target_enrichments.items),
        else => return err,
    };

    if (retired.count != 0) {
        target_summary.removed = retired.count;
        target_summary.pending = 1;
        target_summary.missing_graph_index = retired.missing_graph_index;
    } else if (target_value) |value| {
        try ensureIndexDefinition(
            alloc,
            db,
            current,
            &target_summary,
            index_name,
            try parseIndexKind(value),
            if (target_array_form) indexDefinitionConfigValue(value) else value,
            target_array_form,
        );
    } else {
        if (try db.deleteIndex(index_name)) target_summary.removed += 1;
    }
    // Inline resolvers belong to this index's activation, just like its asset
    // producers. Restrict reconciliation to the target declaration and retain
    // sibling/table resolvers; a target-only retry must not publish their changes.
    const resolver_summary: ResolverReconcileSummary = if (target_json) |json| blk: {
        break :blk try ensureResolversWithOptions(alloc, db, json, .{
            .drain_backfill = options.drain_resolver_backfill,
            .source_table = options.source_table,
            .destination_authorizer = options.destination_authorizer,
            .remove_absent = false,
            .inline_managed = true,
        });
    } else .{};
    // Removing every persisted enrichment absent from the current catalog is
    // target-safe: it never applies a sibling addition or update, while also
    // making deletion retryable after a crash between index and enrichment
    // retirement. Definitions still referenced by another index or by the
    // table-level enrichment catalog remain in desired_enrichments.
    const enrichments_removed = try removeAbsentEnrichments(alloc, db, desired_enrichments.items);
    if (target_summary.added > 0 or target_summary.removed > 0 or enrichment_summary.changed() or enrichments_removed > 0 or resolver_summary.changed()) {
        const pending = db.pendingWorkStats();
        // Targeted DDL cannot wait on checkpoints or maintenance owned by a
        // sibling index. Deletion already retires its durable generation; only
        // an installed target has index state to sync here.
        if (pending.enrichment.error_count == 0 and target_value != null and target_summary.pending == 0)
            try db.core.index_manager.syncIndexByName(index_name, false);
    }
    return .{
        .indexes_added = target_summary.added,
        .indexes_removed = target_summary.removed,
        .indexes_pending = target_summary.pending,
        .missing_graph_index = target_summary.missing_graph_index,
        .enrichments_added = enrichment_summary.added,
        .enrichments_updated = enrichment_summary.updated,
        .enrichments_removed = enrichments_removed,
        .resolvers_added = resolver_summary.added,
        .resolvers_updated = resolver_summary.updated,
        .resolvers_removed = resolver_summary.removed,
    };
}

/// Mount-local physical reconciliation reads an authoritative table
/// definition and installs only indexes derived directly from committed rows.
pub fn reconcileReplicaLocalIndexes(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8) !IndexReconcileSummary {
    if (!dbIndexReconciliationCanMutate(db)) return error.ReadOnly;
    const removed = try removeMissingIndexesScoped(alloc, db, indexes_json, true);
    const indexes = try ensureIndexesScoped(alloc, db, indexes_json, true, null);
    return .{
        .indexes_added = indexes.added,
        .indexes_removed = removed + indexes.removed,
        .indexes_pending = indexes.pending,
    };
}

pub fn removeMissingIndexes(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8) !usize {
    return removeMissingIndexesScoped(alloc, db, indexes_json, false);
}

fn removeMissingIndexesScoped(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8, replica_local_only: bool) !usize {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };

    const current = try db.listIndexes(alloc);
    defer db_mod.types.freeIndexConfigs(alloc, current);

    var removed: usize = 0;
    for (current) |cfg| {
        if (try desiredIndexContains(object, cfg.name)) continue;
        const deleted = if (replica_local_only) try db.deleteReplicaLocalIndex(cfg.name) else try db.deleteIndex(cfg.name);
        if (deleted) removed += 1;
    }
    return removed;
}

pub const IndexEnsureSummary = struct {
    added: usize = 0,
    removed: usize = 0,
    pending: usize = 0,
    missing_graph_index: bool = false,
};

pub fn ensureIndexes(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8) !IndexEnsureSummary {
    return ensureIndexesScoped(alloc, db, indexes_json, false, null);
}

fn ensureIndexesScoped(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8, replica_local_only: bool, retired: ?*const ProducerRetirements) !IndexEnsureSummary {
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };

    const current = try db.listIndexes(alloc);
    defer db_mod.types.freeIndexConfigs(alloc, current);

    var summary: IndexEnsureSummary = .{};
    var indexes = try indexes_api.index_metadata.PhysicalIndexes.init(object);
    while (try indexes.next()) |entry| {
        const kind = try parseIndexKind(entry.definition);
        if (retired) |prior| if (prior.recreated.contains(entry.name)) {
            summary.pending += 1;
            if (kind == .graph) summary.missing_graph_index = true;
            continue;
        };
        try ensureIndexDefinitionScoped(alloc, db, current, &summary, entry.name, kind, entry.config, entry.stored, replica_local_only);
    }
    return summary;
}

/// A committed graph entry may need an index absent from an older physical
/// catalog. Admit missing graph namespaces only; never replace a newer schema,
/// producer configuration, or an unrelated durable index during catch-up.
pub fn ensureGraphReplayIndexes(alloc: std.mem.Allocator, db: *db_mod.DB, indexes_json: []const u8) !void {
    if (indexes_json.len == 0) return;
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();
    const object = switch (parsed.value) {
        .object => |object| object,
        else => return error.InvalidTableIndexMetadata,
    };
    const current = try db.listIndexes(alloc);
    defer db_mod.types.freeIndexConfigs(alloc, current);
    var summary: IndexEnsureSummary = .{};
    if (object.get("indexes")) |value| {
        const items = switch (value) {
            .array => |array| array.items,
            else => return error.InvalidTableIndexMetadata,
        };
        for (items) |item| {
            if (try parseIndexKind(item) != .graph) continue;
            const name = try indexDefinitionName(item);
            if (findIndexConfig(current, name) == null)
                try ensureIndexDefinition(alloc, db, current, &summary, name, .graph, indexDefinitionConfigValue(item), true);
            if (db.core.index_manager.graphIndex(name) == null) return error.StorageBusy;
        }
    } else {
        var it = object.iterator();
        while (it.next()) |entry| {
            if (indexes_api.isReservedIndexMetadataEntry(entry.key_ptr.*)) continue;
            if (try parseIndexKind(entry.value_ptr.*) != .graph) continue;
            if (findIndexConfig(current, entry.key_ptr.*) == null)
                try ensureIndexDefinition(alloc, db, current, &summary, entry.key_ptr.*, .graph, entry.value_ptr.*, false);
            if (db.core.index_manager.graphIndex(entry.key_ptr.*) == null) return error.StorageBusy;
        }
    }
    if (summary.added != 0) try db.syncIndexes(true);
    // Apply needs the write plan, not a queryable rebuilt projection. Waiting
    // for backfill here can deadlock the producer publications behind this entry.

}

pub fn ensureIndexDefinition(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    current: []const db_mod.types.IndexConfig,
    summary: *IndexEnsureSummary,
    name: []const u8,
    kind: db_mod.types.IndexKind,
    config_value: std.json.Value,
    storage_config: bool,
) !void {
    return ensureIndexDefinitionScoped(alloc, db, current, summary, name, kind, config_value, storage_config, false);
}

fn reconcileMetricControls(alloc: std.mem.Allocator, db: *db_mod.DB, desired: db_mod.types.IndexConfig, value: std.json.Value) !void {
    if (desired.kind != .graph or value != .object) return;
    const controls = value.object.get(coverage_policy.metric_controls_field) orelse return;
    if (controls != .object) return error.InvalidIndexConfig;
    var it = controls.object.iterator();
    while (it.next()) |item| {
        const control = try record_reader.parseFromValueLeaky(db_mod.types.GraphMetricControl, alloc, item.value_ptr.*, .{});
        if (control.incarnation != desired.coverage_generation) continue;
        var status = try db.applyGraphMetricControl(alloc, desired.name, item.key_ptr.*, control);
        status.deinit(alloc);
    }
}

fn replacesArtifactGraph(alloc: std.mem.Allocator, current: db_mod.types.IndexConfig, config: std.json.Value) !bool {
    const incarnation = coverage_policy.incarnation(config) orelse return false;
    if (incarnation == current.coverage_generation or !config.object.contains("artifact")) return false;
    const previous = try std.json.parseFromSlice(std.json.Value, alloc, current.config_json, .{});
    defer previous.deinit();
    return previous.value == .object and previous.value.object.contains("artifact");
}

/// A lagging owner can see a committed drop and producer change together.
/// Upsert validates the whole candidate and rolls it back on EnrichmentInUse.
/// Only then consider retiring superseded consumers. Never admit a replacement
/// in the same pass as its cleanup tombstone, even if cleanup runs immediately.
const ProducerRetirements = struct {
    count: usize = 0,
    recreated: std.StringHashMapUnmanaged(void) = .empty,
    missing_graph_index: bool = false,

    fn retry(
        self: *@This(),
        scratch: std.mem.Allocator,
        db: *db_mod.DB,
        current: []const db_mod.types.IndexConfig,
        object: std.json.ObjectMap,
        target: ?[]const u8,
        desired: []const db_mod.types.EnrichmentConfig,
    ) !EnrichmentEnsureSummary {
        const Physical = indexes_api.index_metadata.PhysicalIndexes;
        var declarations: std.StringHashMapUnmanaged(Physical.Entry) = .empty;
        var indexes = try Physical.init(object);
        while (try indexes.next()) |entry| {
            if (target) |name| if (!std.mem.eql(u8, entry.name, name)) continue;
            const slot = try declarations.getOrPut(scratch, entry.name);
            if (slot.found_existing) return error.InvalidTableIndexMetadata;
            slot.value_ptr.* = entry;
        }

        var retiring: std.ArrayList(db_mod.types.IndexConfig) = .empty;
        for (current) |cfg| {
            if (target) |name| if (!std.mem.eql(u8, cfg.name, name)) continue;
            if (declarations.get(cfg.name)) |entry| {
                const incarnation = coverage_policy.incarnation(entry.config) orelse continue;
                if (incarnation == cfg.coverage_generation) continue;
                const kind = try parseIndexKind(entry.definition);
                if (cfg.kind == .graph and kind == .graph and !try replacesArtifactGraph(scratch, cfg, entry.config)) continue;
                if (kind == .algebraic and cfg.kind == .algebraic) continue;
                // Validate public lowering before authorizing any deletion.
                _ = if (entry.stored)
                    try extractStoredIndexConfigJson(scratch, entry.config)
                else
                    try extractIndexConfigJsonForKind(scratch, entry.name, kind, entry.config);
                try self.recreated.put(scratch, cfg.name, {});
                if (kind == .graph) self.missing_graph_index = true;
            } else if (target != null) continue;
            try retiring.append(scratch, cfg);
        }
        if (retiring.items.len == 0) return error.EnrichmentInUse;
        for (retiring.items) |cfg| {
            if (!try db.retireIndexGeneration(cfg.name, cfg.kind, cfg.coverage_generation)) return error.EnrichmentInUse;
            self.count += 1;
        }
        // Another retained consumer still blocks this mutation. Propagate
        // that refusal so the owner cannot publish the new producer layout.
        return ensureEnrichments(db, desired);
    }
};

fn ensureIndexDefinitionScoped(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    current: []const db_mod.types.IndexConfig,
    summary: *IndexEnsureSummary,
    name: []const u8,
    kind: db_mod.types.IndexKind,
    config_value: std.json.Value,
    storage_config: bool,
    replica_local_only: bool,
) !void {
    if (replica_local_only and kind != .full_text and kind != .algebraic) return;
    const config_json = if (storage_config)
        try extractStoredIndexConfigJson(alloc, config_value)
    else
        try extractIndexConfigJsonForKind(alloc, name, kind, config_value);
    defer alloc.free(config_json);
    const incarnation = coverage_policy.incarnation(config_value);
    const configured_coverage_generation = incarnation orelse
        internal_keys.derivedCoverageGeneration(config_json);
    const desired = db_mod.types.IndexConfig{
        .name = name,
        .kind = kind,
        .config_json = config_json,
        // New catalog records carry a random incarnation. v0.2 records may
        // predate that field, so derive the same deterministic fallback used
        // by public readiness and storage-open parsing.
        .coverage_generation = configured_coverage_generation,
    };
    if (replica_local_only and !try index_manager.isReplicaLocalIndex(alloc, desired)) return;
    const existing = findIndexConfig(current, name);
    if (existing) |existing_cfg| {
        if (replica_local_only and !try index_manager.isReplicaLocalIndex(alloc, existing_cfg)) return;
        if (existing_cfg.kind == .graph and kind == .graph) {
            // A drop and recreate may coalesce before either targeted
            // activation or full catalog reconciliation. Only an explicit
            // incarnation change authorizes retirement. Replay only calls
            // this helper for absent indexes.
            if (try replacesArtifactGraph(alloc, existing_cfg, config_value)) {
                if (try db.retireGraphGeneration(name, existing_cfg.coverage_generation)) summary.removed += 1;
                summary.pending += 1;
                summary.missing_graph_index = true;
                return;
            }
            if (existing_cfg.coverage_generation == desired.coverage_generation)
                try reconcileMetricControls(alloc, db, desired, config_value);
            if (existing_cfg.coverage_generation == desired.coverage_generation and
                !std.mem.eql(u8, existing_cfg.config_json, desired.config_json) and
                try @import("../api/index_metadata.zig").isDagPromotion(alloc, existing_cfg.config_json, desired.config_json))
            {
                _ = db.admitManagedIndex(desired) catch |err| switch (err) {
                    error.GraphConstraintNotReady, error.SchemaInUse => {
                        summary.pending += 1;
                        return;
                    },
                    else => return err,
                };
            }
            return;
        }
        // Only public external definitions identify the legacy lowering.
        // Raw storage configs may use the same field as a direct vector input.
        const public_external = !storage_config and config_value == .object and
            if (config_value.object.get("external")) |marker| marker == .bool and marker.bool else false;
        // A drop and recreation can coalesce between two reconciliations.
        // Public full-text config strips the incarnation and implicit sources,
        // so equal JSON alone cannot authorize reuse of the old postings.
        // Preserve semantic matching for catalogs without an explicit marker.
        const replaces_text = kind == .full_text and incarnation != null and
            existing_cfg.coverage_generation != desired.coverage_generation;
        if (!replaces_text and try indexConfigsEqualWithLegacySparse(alloc, existing_cfg, desired, public_external)) {
            if (indexKindConfigReconcileDeferred(kind)) return;
            if (db_mod.DB.indexKindSupportsManagedGenerationRepair(desired.kind)) {
                if (try db.materializeManagedIndexAdmission(alloc, desired.name) != null) {
                    summary.pending += 1;
                }
            }
            return;
        }
        const deleted = if (replica_local_only) try db.deleteReplicaLocalIndex(desired.name) else try db.deleteIndex(desired.name);
        if (deleted) {
            if (kind == .graph) summary.missing_graph_index = true;
            summary.removed += 1;
            summary.pending += 1;
            // Retirement publishes a durable cleanup tombstone. Re-admitting
            // the same artifact namespace in this pass would either race the
            // owner or require an unbounded request-thread corpus scan. The
            // cleanup owner advances the tombstone in bounded pages and the
            // next idempotent reconcile admits the desired generation.
            return;
        }
    }
    const admitted = db_mod.types.IndexConfig{
        .name = desired.name,
        .kind = desired.kind,
        .config_json = desired.config_json,
        .coverage_generation = desired.coverage_generation,
    };
    const repair_id = db.admitManagedIndex(admitted) catch |err| switch (err) {
        // The owner must stay available to its private fenced scanner while
        // the hosted activation worker is certifying a new graph declaration.
        error.GraphConstraintNotReady, error.IndexArtifactCleanupPending, error.SchemaInUse => {
            if (err == error.SchemaInUse and kind != .graph) return err;
            if (kind == .graph) summary.missing_graph_index = true;
            summary.pending += 1;
            return;
        },
        else => return err,
    };
    if (repair_id != null) summary.pending += 1;
    try reconcileMetricControls(alloc, db, desired, config_value);
    summary.added += 1;
}

pub fn desiredIndexContains(object: std.json.ObjectMap, name: []const u8) !bool {
    if (object.get("indexes")) |indexes_value| {
        const items = switch (indexes_value) {
            .array => |array| array.items,
            else => return error.InvalidTableIndexMetadata,
        };
        for (items) |item| {
            if (std.mem.eql(u8, try indexDefinitionName(item), name)) return true;
        }
        return false;
    }
    if (indexes_api.isReservedIndexMetadataEntry(name)) return false;
    return object.contains(name);
}

pub const indexDefinitionName = indexes_api.index_metadata.indexDefinitionName;

pub const indexDefinitionConfigValue = indexes_api.index_metadata.indexDefinitionConfigValue;

pub fn findIndexConfig(configs: []const db_mod.types.IndexConfig, name: []const u8) ?db_mod.types.IndexConfig {
    for (configs) |cfg| {
        if (std.mem.eql(u8, cfg.name, name)) return cfg;
    }
    return null;
}

pub fn indexConfigsEqual(alloc: std.mem.Allocator, a: db_mod.types.IndexConfig, b: db_mod.types.IndexConfig) !bool {
    return indexConfigsEqualWithLegacySparse(alloc, a, b, false);
}

fn indexConfigsEqualWithLegacySparse(alloc: std.mem.Allocator, a: db_mod.types.IndexConfig, b: db_mod.types.IndexConfig, public_external: bool) !bool {
    if (a.kind != b.kind) return false;
    const vector = a.kind == .dense_vector or a.kind == .sparse_vector;
    if (vector and a.coverage_generation != b.coverage_generation) return false;
    if (std.mem.eql(u8, a.config_json, b.config_json)) return true;
    if (a.kind == .full_text) return fullTextIndexConfigsEqual(alloc, a.config_json, b.config_json);
    // Native catalogs and public lowering may serialize the same configuration
    // differently. Formatting must never retire an unchanged vector producer:
    // retirement also removes its authoritative embedding artifacts.
    if (vector) return vectorIndexConfigsEqual(alloc, a.name, a.config_json, b.config_json, public_external and a.kind == .sparse_vector);
    if (a.kind == .algebraic) return algebraicIndexConfigsEqual(alloc, a.config_json, b.config_json);
    return false;
}

fn vectorIndexConfigsEqual(alloc: std.mem.Allocator, index_name: []const u8, a_json: []const u8, b_json: []const u8, legacy_sparse: bool) !bool {
    var a = try std.json.parseFromSlice(std.json.Value, alloc, a_json, .{});
    defer a.deinit();
    var b = try std.json.parseFromSlice(std.json.Value, alloc, b_json, .{});
    defer b.deinit();
    if (legacy_sparse) {
        // Released public sparse lowering omitted this marker for its implicit
        // embedding field. Preserve that producer's artifacts when its public
        // definition is lowered by a current server. Explicit direct fields
        // and explicit external:false keep distinct configuration semantics.
        try normalizeLegacySparseExternalConfig(a.arena.allocator(), &a.value);
    }
    normalizeExternalVectorSelfReference(&a.value, index_name);
    normalizeExternalVectorSelfReference(&b.value, index_name);
    return jsonValuesEqualIgnoringTopLevelEnrichments(a.value, b.value, false);
}

fn normalizeExternalVectorSelfReference(value: *std.json.Value, index_name: []const u8) void {
    if (value.* != .object or value.object.contains("sources")) return;
    const external = value.object.get("external") orelse return;
    if (external != .bool or !external.bool) return;
    const name = value.object.get("embedding_name") orelse return;
    // The native primary-vector backend writes the index's own name explicitly;
    // public external definitions use that same name implicitly.
    if (name == .string and std.mem.eql(u8, name.string, index_name))
        _ = value.object.orderedRemove("embedding_name");
}

fn normalizeLegacySparseExternalConfig(alloc: std.mem.Allocator, value: *std.json.Value) !void {
    if (value.* != .object or value.object.contains("external") or
        value.object.contains("generator") or value.object.contains("embedder") or
        value.object.contains("embedding_name") or value.object.contains("sources")) return;
    const field = value.object.get("field") orelse return;
    if (field == .string and std.mem.eql(u8, field.string, "embedding"))
        try value.object.put(alloc, "external", .{ .bool = true });
}

pub fn indexKindConfigReconcileDeferred(kind: db_mod.types.IndexKind) bool {
    return switch (kind) {
        .dense_vector, .sparse_vector, .graph => true,
        .full_text, .algebraic => false,
    };
}

pub fn fullTextIndexConfigsEqual(alloc: std.mem.Allocator, a_json: []const u8, b_json: []const u8) !bool {
    var a_parsed = try std.json.parseFromSlice(std.json.Value, alloc, a_json, .{});
    defer a_parsed.deinit();
    var b_parsed = try std.json.parseFromSlice(std.json.Value, alloc, b_json, .{});
    defer b_parsed.deinit();
    return jsonValuesEqualIgnoringTopLevelEnrichments(a_parsed.value, b_parsed.value, true);
}

pub fn algebraicIndexConfigsEqual(alloc: std.mem.Allocator, a_json: []const u8, b_json: []const u8) !bool {
    var a_parsed = try std.json.parseFromSlice(std.json.Value, alloc, a_json, .{});
    defer a_parsed.deinit();
    var b_parsed = try std.json.parseFromSlice(std.json.Value, alloc, b_json, .{});
    defer b_parsed.deinit();
    return jsonValuesEqualIgnoringTopLevelEnrichments(a_parsed.value, b_parsed.value, false);
}

pub fn jsonValuesEqualIgnoringTopLevelEnrichments(a: std.json.Value, b: std.json.Value, top_level: bool) bool {
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .null => true,
        .bool => |value| value == b.bool,
        .integer => |value| value == b.integer,
        .float => |value| value == b.float,
        .number_string => |value| std.mem.eql(u8, value, b.number_string),
        .string => |value| std.mem.eql(u8, value, b.string),
        .array => |array| blk: {
            if (array.items.len != b.array.items.len) break :blk false;
            for (array.items, b.array.items) |a_item, b_item| {
                if (!jsonValuesEqualIgnoringTopLevelEnrichments(a_item, b_item, false)) break :blk false;
            }
            break :blk true;
        },
        .object => |object| blk: {
            const b_object = b.object;
            var a_count: usize = 0;
            var a_it = object.iterator();
            while (a_it.next()) |entry| {
                if (top_level and std.mem.eql(u8, entry.key_ptr.*, "enrichments")) continue;
                a_count += 1;
                const b_value = b_object.get(entry.key_ptr.*) orelse break :blk false;
                if (!jsonValuesEqualIgnoringTopLevelEnrichments(entry.value_ptr.*, b_value, false)) break :blk false;
            }
            var b_count: usize = 0;
            var b_it = b_object.iterator();
            while (b_it.next()) |entry| {
                if (top_level and std.mem.eql(u8, entry.key_ptr.*, "enrichments")) continue;
                b_count += 1;
            }
            break :blk a_count == b_count;
        },
    };
}

pub fn collectDesiredEnrichmentsFromJson(
    alloc: std.mem.Allocator,
    indexes_json: []const u8,
    embedding_options: managed_embedder.InitOptions,
    out: *std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig),
) !void {
    {
        const collected = try indexes_api.collectArtifactEnrichmentsFromTableIndexesJsonWithOptions(alloc, indexes_json, embedding_options);
        errdefer db_mod.types.freeEnrichmentConfigs(alloc, collected);
        try out.appendSlice(alloc, collected);
        alloc.free(collected);
    }
}

pub const EnrichmentEnsureSummary = index_manager.IndexManager.EnrichmentEnsureSummary;

pub fn ensureEnrichments(db: *db_mod.DB, desired: []const db_mod.types.EnrichmentConfig) !EnrichmentEnsureSummary {
    return db.upsertEnrichments(desired);
}

pub fn dedupeDesiredEnrichments(
    alloc: std.mem.Allocator,
    desired: *std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig),
) void {
    var i: usize = 0;
    while (i < desired.items.len) {
        const cfg = desired.items[i];
        var duplicate = false;
        for (desired.items[0..i]) |prior| {
            if (std.mem.eql(u8, prior.name, cfg.name)) {
                duplicate = true;
                break;
            }
        }
        if (!duplicate) {
            i += 1;
            continue;
        }
        var removed = desired.orderedRemove(i);
        removed.deinit(alloc);
    }
}

pub fn removeMissingEnrichments(alloc: std.mem.Allocator, db: *db_mod.DB, desired: []const db_mod.types.EnrichmentConfig) !usize {
    const existing = try db.listEnrichments(alloc);
    defer db_mod.types.freeEnrichmentConfigs(alloc, existing);

    var removed: usize = 0;
    var i = existing.len;
    while (i > 0) {
        i -= 1;
        const cfg = existing[i];
        if (findEnrichmentByName(desired, cfg.name)) |desired_cfg| {
            if (try enrichmentConfigsEqual(alloc, cfg, desired_cfg)) continue;
        }
        if (db.deleteEnrichment(cfg.kind, cfg.name)) |deleted| {
            if (deleted) removed += 1;
        } else |err| switch (err) {
            error.EnrichmentInUse => continue,
            else => return err,
        }
    }
    return removed;
}

pub fn removeAbsentEnrichments(alloc: std.mem.Allocator, db: *db_mod.DB, desired: []const db_mod.types.EnrichmentConfig) !usize {
    const existing = try db.listEnrichments(alloc);
    defer db_mod.types.freeEnrichmentConfigs(alloc, existing);

    var removed: usize = 0;
    var i = existing.len;
    while (i > 0) {
        i -= 1;
        const cfg = existing[i];
        // Target reconciliation may observe a newer sibling definition. Its
        // named operation must not delete the old sibling config merely because
        // that config still needs a whole-table update; only catalog absence is
        // globally safe cleanup.
        if (findEnrichmentByName(desired, cfg.name) != null) continue;
        if (db.deleteEnrichment(cfg.kind, cfg.name)) |deleted| {
            if (deleted) removed += 1;
        } else |err| switch (err) {
            error.EnrichmentInUse => continue,
            else => return err,
        }
    }
    return removed;
}

pub fn findEnrichmentByName(
    configs: []const db_mod.types.EnrichmentConfig,
    name: []const u8,
) ?db_mod.types.EnrichmentConfig {
    for (configs) |cfg| {
        if (std.mem.eql(u8, cfg.name, name)) return cfg;
    }
    return null;
}

pub fn enrichmentConfigsEqual(alloc: std.mem.Allocator, a: db_mod.types.EnrichmentConfig, b: db_mod.types.EnrichmentConfig) !bool {
    return a.kind == b.kind and
        std.mem.eql(u8, a.name, b.name) and
        std.mem.eql(u8, a.field, b.field) and
        std.mem.eql(u8, a.template, b.template) and
        std.mem.eql(u8, a.source_artifact_name, b.source_artifact_name) and
        a.expected_dims == b.expected_dims and
        a.chunk_size == b.chunk_size and
        a.chunk_overlap == b.chunk_overlap and
        std.mem.eql(u8, a.chunker_json, b.chunker_json) and
        a.full_text_index == b.full_text_index and
        std.mem.eql(u8, a.content_type, b.content_type) and
        try enrichment_config_validation.producerJsonValuesEqual(alloc, a.producer_json, b.producer_json) and
        // `seed_json` is deliberately absent: an unequal config is deleted
        // with its output, and a mapping is not artifact identity. The upsert
        // that follows replaces it in place.
        std.meta.eql(a.execution, b.execution);
}

pub const ResolverReconcileSummary = struct {
    added: usize = 0,
    updated: usize = 0,
    removed: usize = 0,
    unchanged: usize = 0,

    pub fn changed(self: @This()) bool {
        return self.added > 0 or self.updated > 0 or self.removed > 0;
    }
};

pub const EnsureResolverOptions = struct {
    drain_backfill: bool = true,
    remove_absent: bool = true,
    inline_managed: bool = false,
    source_table: []const u8 = "",
    destination_authorizer: ?stored_destination_authorization.Authorizer = null,
};

pub fn ensureResolversWithOptions(
    alloc: std.mem.Allocator,
    db: *db_mod.DB,
    indexes_json: []const u8,
    options: EnsureResolverOptions,
) !ResolverReconcileSummary {
    try stored_destination_authorization.authorizeIndexesJson(
        alloc,
        indexes_json,
        options.source_table,
        options.destination_authorizer,
    );
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, indexes_json, .{});
    defer parsed.deinit();

    var desired = std.ArrayListUnmanaged(resolver_catalog.ResolverConfig).empty;
    defer {
        for (desired.items) |*cfg| cfg.deinit(alloc);
        desired.deinit(alloc);
    }
    try collectDesiredResolvers(alloc, parsed.value, &desired);

    var curation_arena = std.heap.ArenaAllocator.init(alloc);
    defer curation_arena.deinit();
    const curation = @import("../storage/db/resolver_curation.zig");
    const identity_state = try curation.metadataFromValue(curation_arena.allocator(), parsed.value);
    var validation_profiles: std.StringHashMapUnmanaged(void) = .empty;
    for (identity_state.identities) |identity| if (identity.projection_only) return error.ResolverNamespaceCurationRequired;

    const before = try db.listResolverStaticDescriptors(alloc);
    defer {
        for (before) |*cfg| cfg.deinit(alloc);
        alloc.free(before);
    }
    var generations: std.StringHashMapUnmanaged(u64) = .empty;
    defer generations.deinit(alloc);
    for (before) |cfg| try generations.put(alloc, cfg.name, cfg.namespace_generation);
    for (identity_state.identities) |identity| if (identity.dropped) try db.consumeResolverMetadataDrop(curation_arena.allocator(), identity);
    var summary: ResolverReconcileSummary = .{};
    for (desired.items) |cfg| {
        var next = cfg;
        for (identity_state.identities) |identity| if (!identity.dropped and std.mem.eql(u8, identity.name, cfg.name)) {
            next = try curation.overlayMetadataCached(curation_arena.allocator(), cfg, identity, &validation_profiles);
            break;
        };
        if (options.inline_managed) next.inline_managed = true;
        const result = try db.upsertResolverWithResultOptions(next, .{
            .migrate_namespace = next.namespace_generation > (generations.get(next.name) orelse 0),
            .drain_backfill = options.drain_backfill,
        });
        switch (result) {
            .inserted => summary.added += 1,
            .updated_backfill_required => summary.updated += 1,
            .updated_no_backfill => summary.unchanged += 1,
        }
    }

    if (!options.remove_absent) return summary;
    const existing = try db.listResolverStaticDescriptors(alloc);
    defer {
        for (existing) |*cfg| cfg.deinit(alloc);
        alloc.free(existing);
    }
    for (existing) |cfg| {
        if (cfg.retired) continue;
        if (desiredResolverContains(desired.items, cfg.name)) continue;
        const removed = if (options.drain_backfill)
            try db.removeResolver(cfg.name)
        else
            try db.removeResolverWithoutDrain(cfg.name);
        if (removed) summary.removed += 1;
    }
    // Runtime edits of retired identities remain durable without reactivating
    // their extraction/promotion contracts.
    const identities = try db.listResolverStaticDescriptors(alloc);
    defer {
        for (identities) |*cfg| cfg.deinit(alloc);
        alloc.free(identities);
    }
    for (identity_state.identities) |identity| {
        if (identity.dropped or desiredResolverContains(desired.items, identity.name)) continue;
        for (identities) |cfg| {
            if (!cfg.retired or !std.mem.eql(u8, cfg.name, identity.name)) continue;
            const next = try curation.overlayMetadataCached(curation_arena.allocator(), cfg, identity, &validation_profiles);
            _ = try db.upsertResolverWithResultOptions(next, .{ .drain_backfill = false, .migrate_namespace = next.namespace_generation > cfg.namespace_generation });
            break;
        }
    }
    return summary;
}

pub fn desiredResolverContains(desired: []const resolver_catalog.ResolverConfig, name: []const u8) bool {
    for (desired) |cfg| {
        if (std.mem.eql(u8, cfg.name, name)) return true;
    }
    return false;
}

pub const collectDesiredResolvers = resolver_catalog.collectDesiredResolvers;

pub fn parseIndexKind(value: std.json.Value) !db_mod.types.IndexKind {
    if (value != .object) return .full_text;
    const type_value = value.object.get("type") orelse {
        if (looksLikeStoredAlgebraicIndexConfig(value)) return .algebraic;
        return .full_text;
    };
    if (type_value != .string) return error.InvalidCreateTableRequest;
    if (std.mem.eql(u8, type_value.string, "full_text")) return .full_text;
    if (std.mem.eql(u8, type_value.string, "graph")) return .graph;
    if (std.mem.eql(u8, type_value.string, "algebraic")) return .algebraic;
    if (std.mem.eql(u8, type_value.string, "embeddings")) {
        const sparse = try embeddingIndexSparseFlag(value);
        return if (sparse) .sparse_vector else .dense_vector;
    }
    return error.UnsupportedCreateTableRequest;
}

pub fn embeddingIndexSparseFlag(value: std.json.Value) !bool {
    if (value != .object) return false;
    if (value.object.get("sparse")) |sparse_value| {
        return switch (sparse_value) {
            .bool => sparse_value.bool,
            else => error.InvalidCreateTableRequest,
        };
    }
    const config_value = value.object.get("config") orelse return false;
    const config_object = switch (config_value) {
        .object => |object| object,
        else => return error.InvalidCreateTableRequest,
    };
    const sparse_value = config_object.get("sparse") orelse return false;
    return switch (sparse_value) {
        .bool => sparse_value.bool,
        else => error.InvalidCreateTableRequest,
    };
}

pub const looksLikeStoredAlgebraicIndexConfig = indexes_api.index_metadata.looksLikeStoredAlgebraicIndexConfig;

pub fn extractIndexConfigJsonForKind(
    alloc: std.mem.Allocator,
    index_name: []const u8,
    kind: db_mod.types.IndexKind,
    value: std.json.Value,
) ![]u8 {
    if (value != .object) return try alloc.dupe(u8, "{}");
    switch (kind) {
        .dense_vector, .sparse_vector => return try managed_embedder.translateEmbeddingsIndexConfigJson(alloc, index_name, value),
        else => {},
    }

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.append(alloc, '{');
    var first = true;
    var it = value.object.iterator();
    while (it.next()) |entry| {
        if (skipPublicIndexMetadataField(kind, entry.key_ptr.*)) continue;
        if (!first) try out.append(alloc, ',');
        first = false;
        try appendJsonString(alloc, &out, entry.key_ptr.*);
        try out.append(alloc, ':');
        const encoded = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(entry.value_ptr.*, .{})});
        defer alloc.free(encoded);
        try out.appendSlice(alloc, encoded);
    }
    try out.append(alloc, '}');
    return try out.toOwnedSlice(alloc);
}

pub fn extractStoredIndexConfigJson(alloc: std.mem.Allocator, value: std.json.Value) ![]u8 {
    if (value != .object) return try alloc.dupe(u8, "{}");
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
}

pub fn skipPublicIndexMetadataField(kind: db_mod.types.IndexKind, field: []const u8) bool {
    return table_index_config.isCatalogMetadataField(kind, field);
}

pub fn appendJsonString(alloc: std.mem.Allocator, out: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    const escaped = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(value, .{})});
    defer alloc.free(escaped);
    try out.appendSlice(alloc, escaped);
}
