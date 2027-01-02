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

//! Public embedded DB C ABI.
comptime {
    _ = @import("sql_describe.zig");
    _ = @import("cypher.zig");
    _ = @import("context_dependencies.zig");
}
const handles = @import("handles.zig");
const inference_config = @import("../common/config.zig");
const write_stage_profile = @import("../storage/write_stage_profile.zig");
pub const testMaintenanceCaptureAdmission = @import("lite_connection.zig").testMaintenanceCaptureAdmission;
pub const testPathReplacementAdmission = @import("lite_connection.zig").testPathReplacementAdmission;
pub const std = handles.std;
const record_reader = @import("antfly-json").records;
pub const builtin = handles.builtin;
pub const local_write = handles.local_write;
pub const capi = handles.capi;
pub const kernel_owner_abi = handles.kernel_owner_abi;
pub const local_query_client = handles.local_query_client;
pub const capi_build_options = handles.capi_build_options;
pub const db_mod = handles.db_mod;
pub const read_consistency = handles.read_consistency;
pub const transactions_mod = handles.transactions_mod;
pub const aggregations_mod = handles.aggregations_mod;
pub const search_agg_mod = handles.search_agg_mod;
pub const geo_mod = handles.geo_mod;
pub const lite_backend = handles.lite_backend;
pub const batch_api = handles.batch_api;
pub const query_api = handles.query_api;
pub const tables_api = handles.tables_api;
pub const table_reads_api = handles.table_reads_api;
pub const inference_provider = handles.inference_provider;
pub const managed_embedder = handles.managed_embedder;
pub const Allocator = handles.Allocator;
pub const abi_version = handles.abi_version;
pub const Handle = handles.Handle;
pub const stopLiteEmbeddedInference = handles.stopLiteEmbeddedInference;
pub const closeHandle = handles.closeHandle;
pub const liteOpenModeCanWrite = handles.liteOpenModeCanWrite;
pub const currentIdentityReadGenerationForHandle = handles.currentIdentityReadGenerationForHandle;
pub const stampSearchRequestIdentityGeneration = handles.stampSearchRequestIdentityGeneration;
pub const ReadableLeaseHookFn = handles.ReadableLeaseHookFn;
pub const ReadableLeaseHook = handles.ReadableLeaseHook;
pub const asHandle = handles.asHandle;
pub const HandleRegistryOf = handles.HandleRegistryOf;
pub const HandleRegistry = handles.HandleRegistry;
pub const handle_registry = &handles.handle_registry;
pub const handleRegistry = handles.handleRegistry;
pub const closeHandleId = handles.closeHandleId;
pub const handleLockIo = handles.handleLockIo;
pub const dupBytes = handles.dupBytes;
pub const JsonSearchAggregationRequest = handles.JsonSearchAggregationRequest;
pub const JsonNumericRangeRequest = handles.JsonNumericRangeRequest;
pub const JsonDateRangeRequest = handles.JsonDateRangeRequest;
pub const JsonDistanceRangeRequest = handles.JsonDistanceRangeRequest;
pub const JsonSearchAggregationBucket = handles.JsonSearchAggregationBucket;
pub const JsonSearchAggregationResult = handles.JsonSearchAggregationResult;
pub const freeAggregationRequests = handles.freeAggregationRequests;
pub const freeRawBuffer = handles.freeRawBuffer;
pub const computeSearchAggregations = handles.computeSearchAggregations;
pub const computeSingleAggregation = handles.computeSingleAggregation;
pub const NumericMetricKind = handles.NumericMetricKind;
pub const computeNumericMetricAggregation = handles.computeNumericMetricAggregation;
pub const computeCardinalityAggregation = handles.computeCardinalityAggregation;
pub const computeTermsAggregation = handles.computeTermsAggregation;
pub const computeHistogramAggregation = handles.computeHistogramAggregation;
pub const computeDateHistogramAggregation = handles.computeDateHistogramAggregation;
pub const computeRangeAggregation = handles.computeRangeAggregation;
pub const matchesNumericRangeValue = handles.matchesNumericRangeValue;
pub const matchesDateRangeValue = handles.matchesDateRangeValue;
pub const matchesGeoDistanceValue = handles.matchesGeoDistanceValue;
pub const accumulateNumericJsonValue = handles.accumulateNumericJsonValue;
pub const collectCardinalityValues = handles.collectCardinalityValues;
pub const appendTermAggregationValuesZig = handles.appendTermAggregationValuesZig;
pub const jsonValueToTermKey = handles.jsonValueToTermKey;
pub const stringifyJsonValueCompact = handles.stringifyJsonValueCompact;
pub const distanceToMeters = handles.distanceToMeters;
pub const extractGeoPointFieldFromStoredJson = handles.extractGeoPointFieldFromStoredJson;
pub const jsonValueToF64 = handles.jsonValueToF64;
pub const fillHistogramBucketKeys = handles.fillHistogramBucketKeys;
pub const fillDateHistogramBucketKeys = handles.fillDateHistogramBucketKeys;
pub const nextDateHistogramBucketKey = handles.nextDateHistogramBucketKey;
pub const addCalendarMonths = handles.addCalendarMonths;
pub const addCalendarYears = handles.addCalendarYears;
pub const civilDateToBucketNs = handles.civilDateToBucketNs;
pub const extractNumericFieldFromStoredJson = handles.extractNumericFieldFromStoredJson;
pub const extractTimestampFieldFromStoredJson = handles.extractTimestampFieldFromStoredJson;
pub const parseDateInterval = handles.parseDateInterval;
pub const parseRfc3339ToNs = handles.parseRfc3339ToNs;
pub const daysFromCivil = handles.daysFromCivil;
pub const formatRfc3339Bucket = handles.formatRfc3339Bucket;
pub const civilFromDays = handles.civilFromDays;
pub const extractValueAtPath = handles.extractValueAtPath;
pub const antfly = @import("../capi_embedded_root.zig");
pub const TestDirectory = antfly.testing.TestDirectory;
pub const TestDirectoryType = TestDirectory;
pub const vector_mod = @import("antfly_vector").vector;
pub const ApiTypes = capi;
pub const search_wire = @import("search_wire.zig");
pub const hbc = antfly.hbc;
pub const graph_mod = antfly.graph;
pub const traversal_mod = antfly.traversal;
pub const paths_mod = antfly.paths;
pub const graph_query_mod = antfly.graph_query;
const relationship_filter = graph_query_mod.relationship_filter;
pub const graph_pattern_mod = antfly.graph_pattern;
pub const lite_restore_staging = antfly.lite.restore_staging;
pub const portable_backup = antfly.portable_backup;
pub const indexes_api = antfly.public_api.indexes;
pub fn monotonicNowNs() u64 {
    return antfly.platform_time.monotonicNs();
}

pub fn startLiteEmbeddedInference(
    handle: *Handle,
    alloc: Allocator,
    path: []const u8,
    budget_options: inference_provider.EmbeddedInferenceNodeOptions,
) !void {
    const io_impl = try alloc.create(std.Io.Threaded);
    errdefer alloc.destroy(io_impl);
    io_impl.* = std.Io.Threaded.init(std.heap.page_allocator, .{});
    errdefer io_impl.deinit();
    const data_dir = std.fs.path.dirname(path) orelse ".";
    var owned_options = budget_options;
    const models_dir = if (budget_options.models_dir) |directory| try alloc.dupe(u8, directory) else null;
    errdefer if (models_dir) |directory| alloc.free(directory);
    owned_options.models_dir = models_dir;
    const service = try alloc.create(handles.SharedLiteInference);
    errdefer alloc.destroy(service);
    const created = try inference_provider.createEmbeddedInferenceNode(data_dir, io_impl.io(), owned_options);
    service.* = .{
        .alloc = alloc,
        .io = io_impl,
        .models_dir = models_dir,
        .lifetime = .{ .handle = created.handle, .resource_owner = created.resource_owner },
    };
    handle.lite_inference = service;
    // Report the policy the node actually resolved (host-detected by
    // default, or the caller's explicit override) rather than leaving
    // `lite_inference_status` at the pre-open placeholder values.
    if (handle.lite_inference_status) |*status| {
        status.process_memory_limit_bytes = @intCast(created.process_memory_limit_bytes);
        status.process_memory_limit_source = @tagName(created.process_memory_limit_source);
        status.host_budget_mb = created.host_budget_mb;
        status.backend_budget_mb = created.backend_budget_mb;
        status.combined_budget_mb = created.combined_budget_mb;
        status.kv_budget_mb = created.kv_budget_mb;
        status.scratch_budget_mb = created.scratch_budget_mb;
    }
}

pub fn liteManagedEmbeddingIndexConfigJson(
    alloc: Allocator,
    kind: db_mod.types.IndexKind,
    config_json: []const u8,
) ![]u8 {
    if (kind != .dense_vector and kind != .sparse_vector) return try alloc.dupe(u8, config_json);

    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var parsed = std.json.parseFromSlice(std.json.Value, arena, config_json, .{}) catch
        return try alloc.dupe(u8, config_json);
    if (parsed.value != .object) return try alloc.dupe(u8, config_json);

    if (parsed.value.object.get("type") == null) {
        try parsed.value.object.put(arena, "type", .{ .string = "embeddings" });
    }
    if (kind == .sparse_vector and parsed.value.object.get("sparse") == null) {
        try parsed.value.object.put(arena, "sparse", .{ .bool = true });
    }
    if (parsed.value.object.get("dimension") == null) {
        if (parsed.value.object.get("dims")) |dims_value| {
            try parsed.value.object.put(arena, "dimension", dims_value);
        }
    }
    return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(parsed.value, .{})});
}

/// Server table provisioning accepts the artifact-stream chunk pattern
/// (`go/pkg/docsaf`'s `chunk` enrichment producing a `doc_chunks_v1` artifact,
/// consumed by an embeddings index via `"sources":[{"artifact":...}]`) by
/// nesting an `"enrichments"` array inside whichever index config
/// authoritatively owns each producer, then harvesting every nested
/// declaration across the whole table (`api/indexes.zig`'s
/// `collectArtifactEnrichmentsFromTableIndexesJsonWithOptions`, dependency
/// sorted via `sortArtifactEnrichmentsByDependency`) and registering each one
/// with `db.upsertEnrichment` *before* admitting the physical indexes
/// (`metadata_table_provisioner.reconcileDbIndexesWithOptions` calls
/// `ensureEnrichments` ahead of `ensureIndexes`). A native Lite handle only
/// ever admits one index at a time through `antfly_db_add_index_json`, so
/// there is no single merged table definition to harvest from; this instead
/// harvests the `"enrichments"` nested in *this* index's own raw config
/// before it is translated/admitted, mirroring the same per-index shape
/// docsaf and the dogfood example already send. Two caveats callers must
/// respect that the server's atomic table-create request does not have: (1)
/// a producer index (e.g. the `chunk` enrichment's owning `full_text` index)
/// must be added before any index whose `sources`/`embedding_name` names an
/// artifact that producer's enrichment declares, since enrichment admission
/// validates upstream references immediately; (2) re-adding the same index
/// name replays its enrichment declarations too, which is harmless because
/// `db.upsertEnrichment` is idempotent for an unchanged config. Scoped to the
/// native profile: a hosted Lite handle's owning process reconciles its own
/// enrichments the same way the server does.
pub fn registerLiteIndexEnrichments(handle: *Handle, config_json: []const u8, rollback: *LiteCatalogRollback) !void {
    var arena_impl = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const parsed = std.json.parseFromSliceLeaky(std.json.Value, arena, config_json, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return,
    };
    return registerParsedLiteIndexEnrichments(handle, parsed, rollback);
}

fn registerParsedLiteIndexEnrichments(handle: *Handle, recipe: std.json.Value, rollback: *LiteCatalogRollback) !void {
    if (recipe != .object or recipe.object.get("enrichments") == null) return;

    const alloc = handle.alloc;
    var collected: std.ArrayListUnmanaged(db_mod.types.EnrichmentConfig) = .empty;
    defer {
        for (collected.items) |*cfg| cfg.deinit(alloc);
        collected.deinit(alloc);
    }
    const dependencies = @import("context_dependencies.zig");
    try indexes_api.collectResolvedArtifactEnrichments(
        alloc,
        recipe,
        .{ .antfly_provider = handle.liteAntflyProvider() },
        dependencies.resolver(handle),
        &collected,
    );
    if (collected.items.len == 0) return;
    try indexes_api.sortArtifactEnrichmentsByDependency(alloc, collected.items);
    try dependencies.rejectCrossTableCycles(handle, collected.items);
    var context_changed = false;
    for (collected.items) |cfg| {
        // Record the touch before mutating, so a mid-loop failure still rolls
        // back every enrichment this call may have changed.
        try rollback.willTouchEnrichment(cfg.kind, cfg.name);
        const result = try handle.database().*.upsertEnrichment(cfg);
        if (cfg.context_sources_json.len != 0) {
            context_changed = true;
        } else if (result == .updated and !context_changed) {
            // A replacement may remove the last foreign source.
            for (rollback.prior) |prior| {
                if (prior.context_sources_json.len != 0 and std.mem.eql(u8, prior.name, cfg.name)) {
                    context_changed = true;
                    break;
                }
            }
        }
    }
    if (context_changed) {
        rollback.context_touched = true;
        try dependencies.sync(handle);
    }
}

/// Undo buffer for the catalog mutations an embedded AddIndex performs
/// before index admission (nested enrichments and resolvers).
/// The C ABI admits one index per call with no transaction around the
/// enrichment/resolver catalogs, so a rejected or partially failed AddIndex
/// must restore the pre-call configuration itself: durably upserting an
/// existing enrichment's changed geometry and then failing index admission
/// (for example with IndexAlreadyExists) must not leave the changed
/// enrichment active.
pub const LiteCatalogRollback = struct {
    const TouchedEnrichment = struct {
        kind: db_mod.types.EnrichmentKind,
        name: []u8,
    };

    handle: *Handle,
    /// Full pre-call enrichment catalog (owned).
    prior: []db_mod.types.EnrichmentConfig,
    /// Full pre-call resolver catalog (owned).
    prior_resolvers: []db_mod.ResolverConfig,
    touched: std.ArrayListUnmanaged(TouchedEnrichment) = .empty,
    touched_resolvers: std.ArrayListUnmanaged([]u8) = .empty,
    context_touched: bool = false,

    pub fn init(handle: *Handle) !LiteCatalogRollback {
        const prior = try handle.database().*.listEnrichments(handle.alloc);
        errdefer db_mod.types.freeEnrichmentConfigs(handle.alloc, prior);
        return .{
            .handle = handle,
            .prior = prior,
            .prior_resolvers = try handle.database().core.index_manager.listResolverIdentities(handle.alloc),
        };
    }

    pub fn deinit(self: *LiteCatalogRollback) void {
        const alloc = self.handle.alloc;
        db_mod.types.freeEnrichmentConfigs(alloc, self.prior);
        for (self.prior_resolvers) |*cfg| cfg.deinit(alloc);
        alloc.free(self.prior_resolvers);
        for (self.touched.items) |touch| alloc.free(touch.name);
        self.touched.deinit(alloc);
        for (self.touched_resolvers.items) |name| alloc.free(name);
        self.touched_resolvers.deinit(alloc);
    }

    pub fn willTouchEnrichment(self: *LiteCatalogRollback, kind: db_mod.types.EnrichmentKind, name: []const u8) !void {
        const alloc = self.handle.alloc;
        for (self.touched.items) |touch| {
            if (touch.kind == kind and std.mem.eql(u8, touch.name, name)) return;
        }
        try self.touched.ensureUnusedCapacity(alloc, 1);
        self.touched.appendAssumeCapacity(.{ .kind = kind, .name = try alloc.dupe(u8, name) });
    }

    pub fn willTouchResolver(self: *LiteCatalogRollback, name: []const u8) !void {
        const alloc = self.handle.alloc;
        for (self.touched_resolvers.items) |touched| {
            if (std.mem.eql(u8, touched, name)) return;
        }
        try self.touched_resolvers.ensureUnusedCapacity(alloc, 1);
        self.touched_resolvers.appendAssumeCapacity(try alloc.dupe(u8, name));
    }

    /// Best-effort restore of every touched enrichment to its pre-call
    /// configuration: re-upsert the prior config, or delete an enrichment
    /// this call introduced. Restore failures are logged, never masked over
    /// the admission error the caller is already returning.
    pub fn restore(self: *LiteCatalogRollback) void {
        for (self.touched_resolvers.items) |name| {
            const prior = blk: {
                for (self.prior_resolvers) |cfg| {
                    if (std.mem.eql(u8, cfg.name, name)) break :blk cfg;
                }
                break :blk null;
            };
            self.handle.database().*.restoreResolverIdentityWithoutDrain(name, prior) catch |err| {
                std.log.warn("AddIndex rollback failed to restore resolver identity {s}: {s}", .{ name, @errorName(err) });
            };
        }
        // Undo dependents before their producers. Upsert replaces by name,
        // including when an existing producer changes kind.
        var i = self.touched.items.len;
        while (i > 0) {
            i -= 1;
            const touch = self.touched.items[i];
            const prior = blk: {
                for (self.prior) |cfg| {
                    if (std.mem.eql(u8, cfg.name, touch.name)) break :blk cfg;
                }
                break :blk null;
            };
            if (prior) |cfg| {
                _ = self.handle.database().*.upsertEnrichment(cfg) catch |err| {
                    std.log.warn("lite AddIndex rollback failed to restore enrichment {s}: {s}", .{ touch.name, @errorName(err) });
                };
            } else {
                _ = self.handle.database().*.deleteEnrichment(touch.kind, touch.name) catch |err| {
                    std.log.warn("lite AddIndex rollback failed to remove enrichment {s}: {s}", .{ touch.name, @errorName(err) });
                };
            }
        }
        if (self.context_touched) restoreContextTopology(self.handle);
    }
};

/// Register the entity resolvers nested in this index's own raw config, the
/// way `registerLiteIndexEnrichments` harvests nested `"enrichments"`. The
/// server registers resolvers from the whole table's indexes JSON
/// (`metadata_table_provisioner.ensureResolversWithOptions`) after index
/// provisioning; a native Lite handle admits one index at a time, so this
/// harvests the graph config's `"resolvers"` array before graph construction so
/// retained canonical endpoints are available during index rebuild. Deletion reconciles ownership across all admitted graph indexes;
/// the last owner's removal retires execution but retains durable identity. `upsertResolver`
/// is idempotent for an unchanged config; backfill is deferred to the
/// resolver workers (or the next `antfly_db_run_until_idle`).
/// Validate the whole declaration before starting any resolver worker. A later
/// invalid declaration must not race replay started by an earlier registration,
/// return Busy instead of its config error, or need to undo a partial activation.
/// The caller owns an arena; parsed strings and normalized configs share it.
fn parseLiteIndexResolvers(arena: Allocator, parsed: std.json.Value) ![]db_mod.ResolverConfig {
    if (parsed != .object) return error.InvalidIndexConfig;
    const declarations = parsed.object.get("resolvers") orelse return &.{};
    if (declarations != .array) return error.InvalidResolverConfig;
    const configs = try arena.alloc(db_mod.ResolverConfig, declarations.array.items.len);
    var names: std.StringHashMapUnmanaged(void) = .empty;
    var artifacts: std.StringHashMapUnmanaged(void) = .empty;
    for (declarations.array.items, configs, 0..) |item, *cfg, i| {
        cfg.* = (try db_mod.ResolverConfig.parseValue(arena, item)).value;
        // Curation belongs to the merge API, not an inline config replay.
        cfg.merges = &.{};
        cfg.merge_generation = 0;
        cfg.merge_state_version = 0;
        cfg.resolution_generation = 0;
        cfg.namespace_generation = 0;
        cfg.inline_managed = true;
        cfg.retired = false;
        cfg.replacement_index = "";
        cfg.replacement_resolver = "";
        try cfg.validate();
        if ((try names.getOrPut(arena, cfg.name)).found_existing) return error.ResolverAlreadyExists;
        if ((try artifacts.getOrPut(arena, cfg.resolution_artifact)).found_existing) return error.ResolverArtifactAlreadyExists;
        // Match the catalog's label-routing rule, including overlapping kinds
        // and unrestricted catch-all resolvers. This only scans declarations,
        // never source rows or artifacts.
        for (configs[0..i]) |previous| {
            if (!std.mem.eql(u8, previous.source_artifact, cfg.source_artifact) or
                !previous.source_artifact_kind.overlaps(cfg.source_artifact_kind)) continue;
            for (previous.labels) |label| if (cfg.resolvesLabel(label)) {
                if (cfg.labels.len != 0) return error.ResolverLabelRoutingConflict;
            };
        }
    }
    return configs;
}

pub fn registerLiteIndexResolvers(handle: *Handle, config_json: []const u8, rollback: *LiteCatalogRollback) !void {
    var arena_impl = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    const configs = try parseLiteIndexResolvers(arena, try std.json.parseFromSliceLeaky(std.json.Value, arena, config_json, .{}));
    try registerParsedLiteIndexResolvers(handle, configs, rollback);
}

fn registerParsedLiteIndexResolvers(handle: *Handle, configs: []const db_mod.ResolverConfig, rollback: *LiteCatalogRollback) !void {
    for (configs) |cfg| {
        // Record the touch before mutating, so a mid-loop failure (an
        // invalid later resolver, a label conflict) still restores every
        // earlier insertion or replacement this call made.
        try rollback.willTouchResolver(cfg.name);
        _ = try handle.database().*.upsertResolverWithResultOptions(cfg, .{ .drain_backfill = false, .wait_for_activity = true });
    }
}

pub fn needsDefaultEmbeddingField(object: std.json.ObjectMap) bool {
    if (object.get("field") != null) return false;
    if (object.get("template") != null) return false;
    if (object.get("sources") != null) return false;
    if (object.get("embedding_name") != null) return false;
    if (object.get("source_artifact_name") != null) return false;
    if (object.get("chunker") != null) return false;
    if (object.get("external")) |external| {
        if (external == .bool and external.bool) return false;
    }
    return true;
}

pub fn litePhysicalIndexConfigJson(
    alloc: Allocator,
    kind: db_mod.types.IndexKind,
    name: []const u8,
    config_json: []const u8,
    options: managed_embedder.InitOptions,
) ![]u8 {
    if (kind != .dense_vector and kind != .sparse_vector) return try alloc.dupe(u8, config_json);
    const bridged = try liteManagedEmbeddingIndexConfigJson(alloc, kind, config_json);
    defer alloc.free(bridged);

    var arena_impl = std.heap.ArenaAllocator.init(alloc);
    defer arena_impl.deinit();
    const arena = arena_impl.allocator();
    var parsed = std.json.parseFromSlice(std.json.Value, arena, bridged, .{}) catch
        return try alloc.dupe(u8, config_json);
    // The translator requires `field` (or `template`/an artifact source) on
    // a non-external embeddings config and otherwise bails out before ever
    // resolving dimensions -- before this, a caller relying on the same
    // "embedding" default `field` this function's own post-failure fallback
    // below injects would always take that fallback, which has no way to
    // learn the real vector width and stores an index `db.addIndex` then
    // rejects for a missing `dims`. Inject the default proactively so
    // translation actually runs and probes the configured embedder (local or
    // remote) for its output width instead of falling back before trying.
    if (parsed.value == .object and needsDefaultEmbeddingField(parsed.value.object)) {
        parsed.value.object.put(arena, "field", .{ .string = "embedding" }) catch
            return try alloc.dupe(u8, config_json);
    }
    const managed_model = if (parsed.value == .object) blk: {
        const embedder = parsed.value.object.get("embedder") orelse break :blk false;
        if (embedder != .object) break :blk false;
        const model = embedder.object.get("model") orelse break :blk false;
        break :blk model == .string and std.mem.startsWith(u8, model.string, "connections/");
    } else false;
    // The local provider must be threaded through here too: an embedder with no
    // `api_url` translates to a durable `"antfly:embedded"` semantic
    // producer identity, and the translator rejects that identity outright
    // when no embedded provider is attached to validate it against.
    return managed_embedder.translateEmbeddingsIndexConfigJsonWithOptions(alloc, name, parsed.value, options) catch |err| {
        if (managed_model) return err;
        // A translation failure (for example dimension auto-detection
        // requiring a live round trip this call cannot make) must not turn
        // into a hard AddIndex error. Fall back to the bridged config, but
        // `index_manager.parseDenseConfig` hard-requires `field` on every
        // dense/sparse entry -- callers who omit it entirely (relying on
        // translation to supply the artifact-storage default) would
        // otherwise fail `db.addIndex` outright instead of landing in the
        // same "no managed producer configured" no-op state as any other
        // untranslatable config.
        if (parsed.value == .object and parsed.value.object.get("field") == null) {
            parsed.value.object.put(arena, "field", .{ .string = "embedding" }) catch
                return try alloc.dupe(u8, config_json);
            return try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(parsed.value, .{})});
        }
        return try alloc.dupe(u8, config_json);
    };
}

/// Rebuilds the DB's managed embedding/chunking/extraction runtime from the
/// currently declared indexes and enrichments. Provider "antfly" producers
/// with no `api_url` route through the Lite handle's embedded inference
/// provider when one exists (see `startLiteEmbeddedInference`); producers
/// that carry their own `api_url` call that remote Antfly inference service
/// directly and work fine with a null local provider. Scoped to the native
/// profile: hosted Lite handles are reconciled by their owning process and
/// non-Lite (storage-owner) handles are reconciled through
/// `configureStorageKernelOwnerDb` instead. Includes every declared index
/// kind (not just dense/sparse vector) plus standalone enrichments so a
/// graph index's asset-producer extractor and any chunk enrichments are
/// discovered the same way `indexesJsonNeedsAssetProducer` /
/// `indexesJsonHasGeneratedEnrichment` discover them for the server. A
/// database with neither a local provider nor any producer `api_url`
/// resolves an empty producer set, which is a safe no-op: pending work stays
/// visible and neither open nor AddIndex/AddEnrichment errors.
/// Builds the merged `{"<index_name>":<bridged_config_json>, ...}` blob both
/// `refreshLiteManagedEmbeddingRuntime` (write-time enrichment wiring) and
/// `LiteSemanticResolver` (query-time `semantic_search` embedding) feed to
/// `managed_embedder.zig`. Every index kind is included, not just
/// dense_vector/sparse_vector: `indexesJsonNeedsAssetProducer`/
/// `indexesJsonHasGeneratedEnrichment` recursively scan the whole merged
/// object for a nested `"kind":"asset","producer_json":...}` object (see
/// examples/antfly-docs-knowledge-base's knowledgeGraphIndexJSON, which declares the graph
/// index's extractor exactly that way, under an "artifact" key inside the
/// graph index's own config), so a graph/full_text/algebraic index must not
/// be filtered out here even though `managed_embedder.zig`'s embedder
/// scanner only ever recognizes a dense_vector/sparse_vector entry.
/// `liteManagedEmbeddingIndexConfigJson` passes every other kind through
/// unchanged.
///
/// Also appends every *standalone* catalog enrichment from `db.listEnrichments`
/// -- one registered directly through `antfly_db_add_enrichment_json` with no
/// index nesting the same declaration in its own config (see
/// `registerLiteIndexEnrichments`). Without this, a `kind:"asset"` extractor
/// or a `kind:"chunk"` enrichment added standalone is accepted into the
/// catalog (`db.addEnrichment` validates and stores it) but never gets an
/// asset producer or chunk provider wired up: `indexesJsonNeedsAssetProducer`/
/// `indexesJsonHasGeneratedEnrichment` only ever saw the index catalog, so a
/// document's pending generated-enrichment work for that name stays "accepted"
/// forever with nothing servicing it (a stall, surfaced as
/// `error.RunUntilIdleNoProgress` from `antfly_db_run_until_idle`). Each
/// standalone entry is appended under a `"$enrichment:<kind>:<name>"` key --
/// reserved so it cannot collide with a real index name -- as an object shaped
/// `{"kind":<kind>,"producer_json":<...>}` (only when non-empty), which is
/// exactly the shape the two scanners above already recognize wherever it
/// appears in the merged tree. `managed_embedder.zig`'s own scanners
/// (`parseManagedEmbeddingEntry`, `addArtifactBackedManagedEmbeddingEntries`)
/// only ever look at top-level entries carrying `"type":"embeddings"`, and
/// this shape carries no `"type"` or `"enrichments"` key, so it is inert to
/// them and to `LiteSemanticResolver`'s query-time resolution. Caller owns the
/// returned slice.
pub fn liteMergedIndexesJsonAlloc(handle: *Handle) ![]u8 {
    return liteMergedIndexesForDatabaseJsonAlloc(handle.alloc, handle.database());
}

pub fn liteMergedIndexesForDatabaseJsonAlloc(alloc: Allocator, database: *db_mod.DB) ![]u8 {
    const configs = try database.listIndexes(alloc);
    defer db_mod.types.freeIndexConfigs(alloc, configs);
    const enrichments = try database.listEnrichments(alloc);
    defer db_mod.types.freeEnrichmentConfigs(alloc, enrichments);

    var buf: std.ArrayListUnmanaged(u8) = .empty;
    errdefer buf.deinit(alloc);
    try buf.append(alloc, '{');
    var wrote_any = false;
    for (configs) |cfg| {
        if (wrote_any) try buf.append(alloc, ',');
        wrote_any = true;
        const escaped_name = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(cfg.name, .{})});
        defer alloc.free(escaped_name);
        try buf.appendSlice(alloc, escaped_name);
        try buf.append(alloc, ':');
        const entry_config_json = try liteManagedEmbeddingIndexConfigJson(alloc, cfg.kind, cfg.config_json);
        defer alloc.free(entry_config_json);
        try buf.appendSlice(alloc, entry_config_json);
    }
    for (enrichments) |cfg| {
        if (wrote_any) try buf.append(alloc, ',');
        wrote_any = true;
        const merged_key = try std.fmt.allocPrint(alloc, "$enrichment:{s}:{s}", .{ @tagName(cfg.kind), cfg.name });
        defer alloc.free(merged_key);
        const escaped_key = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(merged_key, .{})});
        defer alloc.free(escaped_key);
        try buf.appendSlice(alloc, escaped_key);
        try buf.append(alloc, ':');
        const entry_json = try liteEnrichmentCatalogEntryJsonAlloc(alloc, cfg);
        defer alloc.free(entry_json);
        try buf.appendSlice(alloc, entry_json);
    }
    try buf.append(alloc, '}');
    return try buf.toOwnedSlice(alloc);
}

/// Builds the `{"kind":<kind>,"producer_json":<...>}`-shaped object
/// `liteMergedIndexesJsonAlloc` nests under each standalone catalog
/// enrichment's reserved `"$enrichment:<kind>:<name>"` key. `producer_json`
/// is included only for an `asset` enrichment that carries one (the field
/// `objectIsModelBackedAssetEnrichment` inspects); `kind:"chunk"` needs no
/// further fields since `jsonValueHasGeneratedEnrichment` treats any
/// `"kind":"chunk"` object as a generated-enrichment marker regardless of
/// its other fields. A standalone `embedding` enrichment (always paired with
/// an owning dense/sparse index's own `"type":"embeddings"` config, already
/// merged in above) carries neither marker and is included only for listing
/// symmetry; it is inert to every scanner.
pub fn liteEnrichmentCatalogEntryJsonAlloc(alloc: Allocator, cfg: db_mod.types.EnrichmentConfig) ![]u8 {
    var buf: std.ArrayListUnmanaged(u8) = .empty;
    errdefer buf.deinit(alloc);
    const kind_json = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(@tagName(cfg.kind), .{})});
    defer alloc.free(kind_json);
    try buf.appendSlice(alloc, "{\"kind\":");
    try buf.appendSlice(alloc, kind_json);
    if (cfg.producer_json.len > 0) {
        const producer_json_json = try std.fmt.allocPrint(alloc, "{f}", .{std.json.fmt(cfg.producer_json, .{})});
        defer alloc.free(producer_json_json);
        try buf.appendSlice(alloc, ",\"producer_json\":");
        try buf.appendSlice(alloc, producer_json_json);
    }
    if (cfg.source) |source| {
        const json = try std.json.Stringify.valueAlloc(alloc, source, .{});
        defer alloc.free(json);
        try buf.appendSlice(alloc, ",\"source\":");
        try buf.appendSlice(alloc, json);
    }
    if (cfg.prior_context) |context| {
        const json = try std.json.Stringify.valueAlloc(alloc, context, .{});
        defer alloc.free(json);
        try buf.appendSlice(alloc, ",\"prior_context\":");
        try buf.appendSlice(alloc, json);
    }
    try buf.append(alloc, '}');
    return try buf.toOwnedSlice(alloc);
}

pub fn inferenceConnections(handle: *Handle) ?*const inference_config.Config.ConnectionsConfig {
    const root = handle.parent_handle orelse handle;
    return if (root.inference_connection_config) |config| &config.connections else null;
}

fn loadInferenceConnections(handle: *Handle, raw: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, handle.alloc, raw, .{});
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidConfig;
    const document = try std.json.Stringify.valueAlloc(handle.alloc, .{ .connections = parsed.value }, .{});
    defer {
        @memset(document, 0);
        handle.alloc.free(document);
    }
    const config = try handle.alloc.create(inference_config.Config);
    errdefer handle.alloc.destroy(config);
    config.* = try inference_config.Config.parseFromSlice(handle.alloc, document);
    errdefer config.deinit();
    var entries = config.connections.iterator();
    while (entries.next()) |entry| {
        if (entry.value_ptr.kind != .inference) return error.InvalidConfig;
    }
    handle.inference_connection_config = config;
}

pub fn refreshLiteManagedEmbeddingRuntime(handle: *Handle) !void {
    return refreshLiteManagedEmbeddingRuntimeForDatabase(handle, handle.database(), handle.selected_table_name orelse "default", &handle.owned_query_embedder);
}

/// Reopened namespaces share the root's inference provider and replay options,
/// but restore their own catalog's enrichment runtime before accepting writes.
pub fn refreshLiteManagedEmbeddingRuntimeForDatabase(
    handle: *Handle,
    database: *db_mod.DB,
    table_name: []const u8,
    query_embedder: *@FieldType(db_mod.DB, "resolution_embedder"),
) !void {
    const root = handle.parent_handle orelse handle;
    const connections = inferenceConnections(root);
    if (handle.lite_profile != .native and !root.embedded_native_providers and connections == null) return;
    if (handle.open_mode == .status_only) return;
    if (!liteOpenModeCanWrite(handle.open_mode) and connections == null) return;
    const provider = handle.liteAntflyProvider();
    const alloc = handle.alloc;
    const merged_json = try liteMergedIndexesForDatabaseJsonAlloc(alloc, database);
    defer alloc.free(merged_json);

    if (!liteOpenModeCanWrite(handle.open_mode)) {
        const replacement = try managed_embedder.ManagedEmbedder.createDenseEmbedderWithOptions(alloc, merged_json, .{
            .antfly_provider = provider,
            .io = database.backend_runtime.io(),
            .source_table = table_name,
            .inference_connections = connections,
            .enable_index_attribution = true,
        });
        database.setResolutionEmbedder(replacement);
        if (query_embedder.*) |previous| previous.deinit(alloc);
        query_embedder.* = replacement;
        return;
    }

    // Not `local_write.reconfigureManagedDbEnrichmentRuntime` directly: that
    // helper derives `enable_without_producers` purely from
    // `indexesJsonHasGeneratedEnrichment`'s scan of the *index* catalog's own
    // config shape (an inline `"kind":"chunk"`/`"asset"` object, or an
    // `"embeddings"` config). A full-text index that references a chunk
    // enrichment by name -- `{"chunk_name":"..."}`, the shape
    // `antfly_db_add_index_json` stores -- carries no such literal marker, so
    // the scan misses it even though a caller that opened this handle with
    // `generated_enrichment_replay` explicitly asked to resume exactly that
    // pending work. This function runs unconditionally after every open,
    // addIndex, and addEnrichment, so without preserving that intent here it
    // silently tears down and never rebuilds the runtime
    // `replayGeneratedEnrichmentsFromStoredDocs` depends on the very first
    // time this handle reconciles anything.
    var enrichments = try local_write.createManagedDbEnrichments(
        alloc,
        merged_json,
        database.backend_runtime,
        provider,
        null,
        null,
        null,
        if (connections != null) table_name else "",
        null,
        null,
        connections,
    );
    defer enrichments.deinit(alloc);
    var cfg = enrichments.takeConfig();
    cfg.enable_without_producers = cfg.enable_without_producers or handle.lite_generated_enrichment_replay;
    try database.reconfigureEnrichmentRuntime(cfg);
    database.setResolutionEmbedder(if (database.enrichment_runtime) |runtime| runtime.config.dense_embedder else null);
}

pub const stamped_generation_optimistic_attempts = 4;

/// Stamps `req` with the current identity generation and runs `query.run`
/// against it. Reads run concurrently with writes, so a batch can commit
/// between the stamp and the executor's re-check, which then rejects the
/// stale stamp with IdentityReadGenerationChanged. When the caller did not pin
/// a generation, restamp and retry, as the server's public query path does.
/// The last attempt holds the handle's write mutex so no write can intervene,
/// which bounds retries under sustained writes. A caller-pinned generation
/// that has gone stale is returned as an error without retrying.
pub fn runAtStampedGeneration(
    handle: *Handle,
    req: *db_mod.types.SearchRequest,
    query: anytype,
) !@TypeOf(query).Result {
    return runAtStampedGenerationWithOptions(handle, req, query, .{});
}

pub const StampedGenerationOptions = struct {
    /// Run the readable-lease hook for the stamped request. Paths whose export
    /// already ran a request-specific hook (dense search) turn this off.
    prepare: bool = true,
};

pub fn runAtStampedGenerationWithOptions(
    handle: *Handle,
    req: *db_mod.types.SearchRequest,
    query: anytype,
    comptime options: StampedGenerationOptions,
) !@TypeOf(query).Result {
    const pinned = req.identity_read_generation;
    var attempt: u32 = 0;
    while (true) : (attempt += 1) {
        const block_writers = pinned == null and attempt == stamped_generation_optimistic_attempts;
        const last = pinned != null or block_writers;
        // Same order as write exports (api_lock shared, then write_mutex), so
        // this cannot deadlock against them.
        if (block_writers) handle.write_mutex.lockUncancelable(handleLockIo());
        defer if (block_writers) handle.write_mutex.unlock(handleLockIo());
        req.identity_read_generation = pinned;
        try stampSearchRequestIdentityGeneration(handle, req);
        if (options.prepare) try handle.prepareSearchRequest(req.*);
        return query.run(handle, req.*) catch |err| {
            if (err == error.IdentityReadGenerationChanged and !last) continue;
            return err;
        };
    }
}

pub const LocalSearchQuery = struct {
    const Result = db_mod.types.SearchResult;
    pub fn run(_: LocalSearchQuery, handle: *Handle, req: db_mod.types.SearchRequest) !Result {
        return executeLocalSearch(handle, req);
    }
};

pub fn executeLocalSearch(handle: *Handle, req: db_mod.types.SearchRequest) !db_mod.types.SearchResult {
    if (comptime capi_build_options.linked_storage) {
        const request_json = try table_reads_api.encodeStorageKernelQueryRequest(handle.alloc, req);
        defer handle.alloc.free(request_json);
        var failure: kernel_owner_abi.FailureIdentity = .{};
        var cancellation = req.cancellation;
        const response = try local_query_client.executeJsonAlloc(
            handle.alloc,
            handle.database(),
            "docs",
            request_json,
            .internal,
            antfly.local_query_controls.executionOptions(req),
            req.execution_deadline_ns,
            if (cancellation != null) @ptrCast(&cancellation.?) else null,
            if (cancellation != null) cancellationTokenRequested else null,
            &failure,
        );
        defer handle.alloc.free(response.json);
        var result = table_reads_api.parseStorageKernelSearchResult(handle.alloc, response.json) catch |err| {
            std.log.err("local query returned an invalid response wire error={s}", .{@errorName(err)});
            return error.InvalidBoundaryQueryResponse;
        };
        result.identity_read_generation = response.identity_read_generation;
        return result;
    }
    return try handle.database().*.search(handle.alloc, req);
}

pub fn cancellationTokenRequested(ctx: ?*anyopaque) callconv(.c) u8 {
    const token: *const db_mod.types.CancellationToken = @ptrCast(@alignCast(ctx orelse return 0));
    return @intFromBool(token.isCancelled());
}

pub fn localInferenceRuntimeAvailable() bool {
    return lite_backend.capabilitiesForProfile(.native).local_inference_runtime;
}

pub fn publishHandle(handle: *Handle) !*anyopaque {
    return handleRegistry().register(handle) catch |err| {
        closeHandle(handle);
        return err;
    };
}

/// How an export may overlap with other calls on the same handle.
pub const HandleAccess = enum {
    /// Pure queries. Any number run in parallel with each other and with a
    /// write; the storage layer serves them from pinned snapshots.
    read,
    /// Document writes, transactions, and storage rewrites (compact, vacuum).
    /// One at a time per handle, concurrent with reads.
    write,
    /// Enrichment drains, replay, and snapshot copies. One at a time per
    /// handle, concurrent with reads and writes, mirroring the background
    /// maintenance workers that already run alongside them.
    maintain,
    /// Schema, index, enrichment, range, and restore changes. Waits for
    /// in-flight calls and blocks new ones until done.
    exclusive,
    /// Catalog definitions require embedded ownership as well as an exclusive lock.
    catalog,
};

/// Persistent storage intent is independent of API locking. SQL reads still
/// need exclusive access to their session/cursor registries.
pub const StorageIntent = enum { read_only, mutation };

/// WS3 test-only instrumentation: called synchronously from
/// `HandleGuard.releaseWriterLaneBeforeWait`, right after it has dropped the
/// connection-level locks and before the caller waits on the write's
/// durability ticket. A test can block here (its callback returns only once
/// told to) to get a deterministic window in which to assert the locks are
/// actually free, instead of racing real fsync timing.
pub const WriterLaneReleaseTestHook = struct { ptr: *anyopaque, notify: *const fn (*anyopaque) void };
pub var test_writer_lane_release_hook: if (builtin.is_test) ?WriterLaneReleaseTestHook else void = if (builtin.is_test) null else {};

/// Held for the duration of one export call; see `enterHandle`.
pub const HandleGuard = struct {
    handle: *Handle,
    slot: *HandleRegistry.Slot,
    parent_slot: ?*HandleRegistry.Slot = null,
    lock_handle: *Handle,
    access: HandleAccess,
    // Cancellation after backoff can return registry pins without API locks.
    access_held: bool = true,
    connection: ?*@import("lite_connection.zig").Connection = null,
    /// The store this mutation counts as a foreground request on, until
    /// leave.
    foreground_store: ?*@import("../storage/lite/docstore.zig").Store = null,
    path_lease: ?lite_backend.native.PathWriterLock = null,
    connection_gate_held: bool = false,
    entry_error: ?capi.ErrorCode = null,
    entry_sequence: u64 = 0,
    pinned_store_readonly: ?bool = null,
    suspended_query_root: ?*Handle = null,
    /// WS3: set by `releaseWriterLaneBeforeWait` while this guard's write is
    /// waiting on its durability ticket outside the capi locks. `leave`
    /// reacquires both before doing its normal connection bookkeeping.
    writer_lane_released: bool = false,
    /// True once this guard's entry was admitted through
    /// `lite_connection.WriterLane.checkout` instead of the ordinary
    /// `connection.acquire()`/`PathGate` dance: `path_lease` stays null
    /// (the lane, not this guard, owns the lease) and both
    /// `releaseWriterLaneBeforeWait` and `leaveWithRegistry` dispatch to
    /// `WriterLane.checkin` instead of the per-call retain/handoff logic.
    /// Set only on a successful mutation-intent entry to a writer-mode
    /// connection; never set on a failed or pinned/read entry.
    lane_managed: bool = false,
    /// lite-writer-authority.md W6: a plain read admitted without the writer
    /// lease (`Connection.admitRead`); holds the gate and the lane's reader
    /// slot instead.
    read_slot: bool = false,
    /// The root `WriterLane.checkout` pinned (`Handle.lane_pins`) for this
    /// guard, set alongside `lane_managed`. Unpinned exactly once in
    /// `leaveWithRegistry`, after this call's own durability wait has
    /// resolved -- not at `releaseWriterLaneBeforeWait`/checkin time,
    /// which runs *before* that wait, since the pin's whole purpose is to
    /// keep this generation alive for as long as this call might still
    /// touch it, including while its own ticket is still outstanding.
    /// Tracked separately from `guard.handle` because that field can be
    /// reassigned to a child table handle later in the same entry.
    lane_pinned_root: ?*Handle = null,
    /// The runtime a resumed write continued on, when it was not the one it
    /// was admitted on (`resumeWriterLaneAfterIndexedWait`).
    resumed_root: ?*Handle = null,
    /// What the resumed write still owes, when a replacement runtime can
    /// finish it (`resumeWriterLaneAfterIndexedWait`).
    /// Owned (`std.heap.c_allocator`); freed when the guard leaves.
    replacement_continuation: ?@import("../storage/db/execution_resources.zig").ReplacementContinuation = null,
    /// Busy-wait budget left for this export call. The busy timeout bounds
    /// total admission waiting across every re-entry of one call (for
    /// example after inference), not each admission separately. Null means
    /// the connection has no busy timeout.
    admission_budget_ns: ?i96 = null,
    suspended_immutable_query: bool = false,
    immutable_readonly: ?struct { store: bool, file: bool } = null,

    pub fn suspendImmutableQuery(self: *HandleGuard) void {
        const connection = self.connection orelse return;
        std.debug.assert(self.connection_gate_held and self.entry_error == null);
        const root = connection.current.?;
        std.debug.assert(root.immutable_query_borrows == 0);
        const store = root.owned_lite_backend.?.native_docstore.?;
        self.immutable_readonly = .{ .store = store.read_only, .file = store.file.read_only };
        // Read admission can inspect these flags. Freeze them before dropping
        // the gate, rather than changing them concurrently during retirement.
        store.read_only = true;
        store.file.read_only = true;
        root.immutable_query_borrows += 1;
        self.suspended_immutable_query = true;
        self.suspendQuery();
    }

    /// Caller holds the path gate and has finished all uses of the snapshot.
    fn releaseImmutableQuery(self: *HandleGuard) void {
        if (!self.suspended_immutable_query) return;
        const root = self.suspended_query_root.?;
        root.immutable_query_borrows -= 1;
        if (self.connection.?.current == root) {
            const store = root.owned_lite_backend.?.native_docstore.?;
            store.read_only = self.immutable_readonly.?.store;
            store.file.read_only = self.immutable_readonly.?.file;
        }
        self.immutable_readonly = null;
        self.suspended_immutable_query = false;
    }

    /// Keep registry references and the provider snapshot alive, releasing both
    /// process and file locks while inference runs on an owned request plan.
    pub fn suspendQuery(self: *HandleGuard) void {
        const connection = self.connection orelse return;
        std.debug.assert(self.connection_gate_held and self.entry_error == null);
        const root = connection.current.?;
        root.query_borrows += 1;
        self.suspended_query_root = root;
        // A lane-managed guard (see `lane_managed`) never holds `path_lease`
        // or `connection.gate.mutex` itself -- `WriterLane.checkout` already
        // released the gate right after establishing/refreshing the lease,
        // keeping it parked on the lane instead, so unconditionally
        // unlocking the gate mutex below would release a mutex this guard
        // never locked. Give the lease up via `checkinForSuspend`, not
        // plain `checkin`: this suspend's duration is unbounded (an inline
        // provider call, issue1015/issue1431), unlike the bounded
        // durability wait `checkin`'s own fairness-quantum grace period is
        // sized for, so a foreign waiter must never be stuck behind a
        // lease this process is not even using while suspended. Resuming
        // (`resumeQuery`/`resumeAccess`) re-enters fresh, which correctly
        // re-contends for the lease like a cold start. Nothing to notify
        // here either: a lane-managed suspend always happens before this
        // call's own commit, so there is no newly-durable write to
        // publish yet.
        if (self.lane_managed) {
            const store = root.owned_lite_backend.?.native_docstore.?;
            connection.owner.writer_lane.checkinForSuspend(connection, store);
            self.connection_gate_held = false;
            connection.mutex.unlock(handleLockIo());
            return;
        }
        // Owned memory plans can release after catalog provisioning. Publish
        // those already-committed primary changes before dropping the lease.
        if (self.path_lease != null and root.owned_lite_backend.?.native_docstore.?.file.activeCheckpoint().commit_sequence != self.entry_sequence) connection.notifyMutation();
        connection.detach();
        if (self.path_lease) |lease| {
            var owned = lease;
            owned.close();
        }
        self.path_lease = null;
        if (self.read_slot) {
            connection.owner.writer_lane.endRead();
            self.read_slot = false;
        }
        self.connection_gate_held = false;
        connection.gate.mutex.unlock(handleLockIo());
        connection.mutex.unlock(handleLockIo());
    }

    /// WS3 in-process writer lane: release the connection-level locks (the
    /// path gate's lease and the per-connection call-serializing mutex)
    /// around a durability wait, instead of holding them across the fsync.
    /// Call exactly once, after the DB apply lock has already released and
    /// before waiting on the write's ticket; `leave` reacquires both
    /// afterward to finish its normal bookkeeping.
    ///
    /// The lease itself is handed to a same-process waiter only if one is
    /// already queued for it (`QueuedMutex.retainForWaiter`): that waiter's
    /// own write still funnels through this process's single native-file
    /// commit queue, so the handoff is safe regardless of whether this
    /// call's write is durable yet. If nobody is queued, the lease is kept
    /// open (never closed here): closing it would let a cross-process
    /// waiter run against the file before this write's own fsync, handing
    /// off an undurable tip. Only `leave`'s reacquire (which runs after the
    /// ticket this guard is shielding has resolved) may close or hand off
    /// the lease to someone else, exactly as it always has.
    fn releaseWriterLaneForIndexedWait(self: *HandleGuard) bool {
        if (!self.lane_managed or !self.connection_gate_held or self.writer_lane_released) return false;
        // A foreign writer cannot join this native commit group. Finish the
        // indexed publication before handing that writer the kernel lease.
        if (!self.connection.?.owner.writer_lane.pinForIndexedWait()) return false;
        self.releaseWriterLaneBeforeWait();
        return true;
    }

    /// Return with the connection locked and the lane checked out, as at entry.
    /// A peer may invalidate an allocator proof during checkout. Retrying this
    /// admission is safe even after commit because it never replays the batch.
    fn checkoutCommittedWriter(self: *HandleGuard) !*Handle {
        const connection = self.connection.?;
        const io = handleLockIo();
        const clock = std.Io.Clock.awake;
        const budget = self.admission_budget_ns;
        const deadline = clock.now(io).nanoseconds + (budget orelse 0);
        var active_ns: u64 = 0;
        var backoff: i96 = std.time.ns_per_ms;
        defer if (budget != null) {
            self.admission_budget_ns = @max(0, deadline + active_ns - clock.now(io).nanoseconds);
        };
        while (true) {
            connection.mutex.lockUncancelable(io);
            const result = blk: {
                if (budget != null) {
                    connection.admission_deadline_ns = deadline + active_ns;
                    connection.admission_active_sink = &active_ns;
                }
                defer if (budget != null) {
                    connection.admission_deadline_ns = null;
                    connection.admission_active_sink = null;
                };
                break :blk connection.owner.writer_lane.checkout(connection, .mutation);
            };
            if (result) |root| return root else |err| {
                connection.mutex.unlock(io);
                if (budget == null or (err != error.FileBusy and err != error.WouldBlock)) return err;
                const remaining = deadline + active_ns - clock.now(io).nanoseconds;
                if (remaining <= 0) return err;
                try io.sleep(.fromNanoseconds(@min(backoff, remaining)), .awake);
                if (clock.now(io).nanoseconds >= deadline + active_ns) return err;
                backoff = @min(backoff * 2, 50 * std.time.ns_per_ms);
            }
        }
    }

    fn resumeWriterLaneAfterIndexedWait(self: *HandleGuard, allow_new_runtime: bool, continuation: ?*const @import("../storage/db/execution_resources.zig").ReplacementContinuation) !bool {
        std.debug.assert(self.lane_managed and self.writer_lane_released);
        const connection = self.connection.?;
        const io = handleLockIo();
        const root = try self.checkoutCommittedWriter();
        errdefer connection.mutex.unlock(io);
        const lane = &connection.owner.writer_lane;
        // checkout acquired another pin; the original stays with this guard.
        defer _ = root.lane_pins.fetchSub(1, .release);
        const same_runtime = root == self.lane_pinned_root.?;
        // A maintenance turn's forwarded writes, among others, replace the
        // serving runtime while this write waits. Its commit is durable and
        // every later entry refreshes past it; only work still owed to the
        // old runtime makes that a failure.
        if (!same_runtime and !allow_new_runtime) {
            lane.checkin(connection, root.owned_lite_backend.?.native_docstore.?);
            // Kept past the commit path's frame for the export to finish the
            // write on the replacement; without it the write reports stalled.
            if (continuation) |owed| {
                if (self.replacement_continuation) |*old| old.deinit(std.heap.c_allocator);
                self.replacement_continuation = owed.clone(std.heap.c_allocator) catch null;
            }
            return error.EnrichmentSourceChanged;
        }
        self.connection_gate_held = true;
        self.writer_lane_released = false;
        if (!same_runtime) self.resumed_root = root;
        return same_runtime;
    }

    /// A committed write's remaining work was owed to the runtime it was
    /// admitted on, which was replaced while it waited
    /// (`EnrichmentSourceChanged` from the resume). When that work is only
    /// the derived visibility wait (`ReplacementContinuation`), the
    /// replacement, opened after the outgoing store drained and so holding
    /// this commit, finishes it instead of the call reporting a stall.
    pub fn finishCommittedOnCurrentRuntime(self: *HandleGuard, req: db_mod.types.BatchRequest) !void {
        const continuation = if (self.replacement_continuation) |*owed| owed else return error.EnrichmentSourceChanged;
        if (!self.lane_managed or !self.writer_lane_released) return error.EnrichmentSourceChanged;
        _ = try self.resumeWriterLaneAfterIndexedWait(true, null);
        const root = self.resumed_root orelse self.lane_pinned_root orelse return error.EnrichmentSourceChanged;
        // A table handle's write belongs to its table, in this runtime. One
        // dropped and recreated meanwhile cannot answer for it.
        const database = if (self.handle.selected_table_name) |name| table: {
            const current = try @import("tables.zig").get(root, name);
            if (current.core.identity_namespace.table_id != self.handle.selected_table_id) return error.EnrichmentSourceChanged;
            break :table current;
        } else root.database();
        try database.finishBatchOnReplacementRuntime(req, continuation);
    }

    pub fn releaseWriterLaneBeforeWait(self: *HandleGuard) void {
        const connection = self.connection orelse return;
        if (!self.connection_gate_held or self.writer_lane_released) return;
        const io = handleLockIo();
        // `connection.mutex` only gates entry into this Connection, not
        // possession of anything another thread needs released to make
        // its own progress, so dropping it early is always safe: it just
        // lets the next same-process caller advance as far as it can on
        // its own (through to attempting the gate/lease next).
        connection.mutex.unlock(io);
        self.writer_lane_released = true;
        // A lane-managed guard (see `lane_managed`) never holds
        // `connection.gate.mutex` or a per-call `path_lease` of its own --
        // `WriterLane.checkout` already released the gate right after
        // establishing/refreshing the lease, keeping it parked on the
        // lane instead. Handing the parked lease to the next writer (or
        // deciding it is time to sync and give it up for a remote waiter)
        // is exactly what `checkin` does; none of the retain/handoff logic
        // below (which assumes this guard itself holds the gate) applies.
        if (self.lane_managed) {
            const store = connection.current.?.owned_lite_backend.?.native_docstore.?;
            connection.owner.writer_lane.checkin(connection, store);
            self.connection_gate_held = false;
            if (comptime builtin.is_test) if (test_writer_lane_release_hook) |hook| hook.notify(hook.ptr);
            return;
        }
        // `connection.gate.mutex`, in contrast, is a ticket queue guarding
        // the kernel-level path lease: unlocking it tells the next ticket
        // holder "the lease is available for you now". That is only true
        // if we are handing the lease to a same-process waiter already
        // registered for it (`retainForWaiter`): its own write still
        // funnels through this process's single native-file commit queue,
        // so the handoff is safe regardless of whether this call's write
        // is durable yet. If nobody is registered, we still hold the
        // kernel lease ourselves, so unlocking the gate mutex here would
        // let some *other*, unrelated queued ticket holder (if any) believe
        // the lease is free and block waiting on the kernel futex we have
        // not released -- a priority inversion (we could then queue behind
        // it for the very mutex we need back to finish and release the
        // lease). So: keep the gate mutex held too in that case, exactly as
        // before this guard started releasing anything early; `leave`'s
        // reacquire below only needs to take `connection.mutex` back.
        if (self.path_lease) |lease| {
            var owned = lease;
            // The write still runs on this generation after its wait (an
            // inline index install among it): keep it alive until `leave`,
            // as `WriterLane.checkout`'s pin does for lane-managed writes.
            const pinned = if (self.lane_pinned_root == null) connection.current else null;
            if (pinned) |root| _ = root.lane_pins.fetchAdd(1, .acq_rel);
            if (connection.gate.mutex.retainForWaiter(io, &owned, connection.storeIdentity())) {
                self.lane_pinned_root = pinned;
                // Handing the lease to another same-process caller also
                // hands it the right to call `refresh`/`pin` -> `attach` on
                // this shared `Connection`, which asserts nothing is
                // already attached. This guard's own call is not finished
                // (it still has replication/visibility bookkeeping ahead
                // of it), but it reads `guard.handle`/the `*DB` it already
                // captured from here on, not `connection.current` again, so
                // detaching now is safe -- and `detach`/`collectRetired`
                // are themselves idempotent no-ops if called again from
                // `leave`'s normal tail once this guard's call truly ends.
                connection.detach();
                connection.collectRetired();
                self.path_lease = null;
                connection.gate.mutex.unlock(io);
                self.connection_gate_held = false;
            } else if (pinned) |root| _ = root.lane_pins.fetchSub(1, .release);
        }
        if (comptime builtin.is_test) if (test_writer_lane_release_hook) |hook| hook.notify(hook.ptr);
    }

    pub fn resumeQuery(self: *HandleGuard, ptr: ?*anyopaque) bool {
        return self.resumeAccess(ptr, .read);
    }
    pub fn resumeAccess(self: *HandleGuard, ptr: ?*anyopaque, access: HandleAccess) bool {
        if (self.suspended_query_root == null) return true;
        const connection = self.connection.?;
        if (self.suspended_immutable_query) {
            // The caller has finished using the snapshot. Keep the lifetime
            // borrow until reentry, but permit refresh to reuse this root when
            // no overlapping query required a replacement.
            connection.gate.mutex.lockUncancelable(handleLockIo());
            self.releaseImmutableQuery();
            connection.gate.mutex.unlock(handleLockIo());
        }
        // Original registry references keep the connection/owner alive.
        const entry = HandleEntry.capture(ptr) orelse return false;
        const next = enterWithAdmissionBudget(entry, ptr, access, if (access == .read) .read_only else .mutation, false, self.admission_budget_ns) orelse return false;
        if (!next.connection_gate_held) connection.gate.mutex.lockUncancelable(handleLockIo());
        self.suspended_query_root.?.query_borrows -= 1;
        connection.collectRetired();
        if (!next.connection_gate_held) connection.gate.mutex.unlock(handleLockIo());
        if (self.parent_slot) |slot| HandleRegistry.leave(slot);
        HandleRegistry.leave(self.slot);
        self.* = next;
        return true;
    }

    /// Legacy ID searches stamp the current primary identity and cannot
    /// select an older published cut. Catch up only the requested projection
    /// before stamping. Never replay through a Lite reader slot or change an
    /// explicit caller pin. A lease-backed request owns its own admission.
    fn prepareStampedIndexRead(self: *HandleGuard, ptr: ?*anyopaque, index: ?[]const u8, pinned: ?u64) ?capi.ErrorCode {
        const name = index orelse return null;
        if (name.len == 0 or pinned != null or self.handle.readable_lease_hook != null or self.handle.open_mode != .writer) return null;
        if (self.connection) |connection| if (connection.options.open_mode != .writer) return null;
        const current = self.handle.database();
        if (current.open_mode != .writer) return null;
        const target = current.core.nextDerivedSequence();
        if (target == 0) return null;
        if (current.executor.appliedSequence(name)) |applied| {
            if (applied >= target) return null;
        } else if (current.executor.hasWorkers()) return null;

        // Use a single admission window, including any wait to reacquire
        // the writer lease. A spent budget must never initiate maintenance.
        const budget: i96 = @min(self.admission_budget_ns orelse std.time.ns_per_s, std.time.ns_per_s);
        if (budget <= 0) return capi.mapError(error.IndexRebuilding);
        const until = std.Io.Clock.awake.now(handleLockIo()).nanoseconds + budget;
        if (self.read_slot) {
            self.admission_budget_ns = budget;
            self.suspendQuery();
            if (!self.resumeAccess(ptr, .maintain)) return capi.mapError(error.InvalidArgument);
            if (self.entry_error) |code| return code;
        }
        // Reentry can refresh the foreground root. Never retain the earlier
        // database or index across the handoff.
        const database = self.handle.database();
        const remaining = until - std.Io.Clock.awake.now(handleLockIo()).nanoseconds;
        if (remaining <= 0) return capi.mapError(error.IndexRebuilding);
        const deadline = database.backend_runtime.monotonicClock().nowRealtimeNs() +| @as(u64, @intCast(remaining));
        _ = database.waitForCurrentIndexTargets(&.{name}, deadline) catch |err| return capi.mapError(switch (err) {
            error.DerivedWorkerPaused, error.EnrichmentWaitTimeout => error.IndexRebuilding,
            else => err,
        });
        return null;
    }

    pub fn leave(self: HandleGuard) void {
        self.leaveWithRegistry(true);
    }

    /// The caller retains its HandleEntry pins through independent plan teardown.
    fn leaveAccess(self: HandleGuard) void {
        self.leaveWithRegistry(false);
    }

    fn leaveWithRegistry(self: HandleGuard, comptime release_registry: bool) void {
        var guard = self;
        if (guard.foreground_store) |store| store.endForegroundRequest();
        guard.foreground_store = null;
        if (guard.replacement_continuation) |*owed| owed.deinit(std.heap.c_allocator);
        guard.replacement_continuation = null;
        defer if (release_registry) {
            if (guard.parent_slot) |slot| HandleRegistry.leave(slot);
            HandleRegistry.leave(guard.slot);
        };
        if (!guard.access_held) return;
        const io = handleLockIo();
        if (guard.suspended_query_root) |root| {
            const connection = guard.connection.?;
            connection.gate.mutex.lockUncancelable(io);
            root.query_borrows -= 1;
            var owned = self;
            owned.releaseImmutableQuery();
            connection.collectRetired();
            connection.gate.mutex.unlock(io);
            return;
        }
        if (guard.connection) |connection| {
            if (guard.lane_managed) {
                // This guard never held `connection.gate.mutex` or a
                // per-call `path_lease` of its own -- `WriterLane.checkout`
                // /`checkin` own the kernel lease's lifetime instead (see
                // `lane_managed`'s doc comment), so none of the retain/
                // handoff bookkeeping below (which assumes this guard
                // itself holds the gate) applies. All that is left here:
                // finish the lane handoff if this call never released
                // early (no hook called `releaseWriterLaneBeforeWait` --
                // a non-hook write, or one that failed before staging),
                // the same notifyMutation bookkeeping every write does,
                // and `connection.mutex`, already dropped if release did run.
                if (!guard.writer_lane_released) {
                    const store = connection.current.?.owned_lite_backend.?.native_docstore.?;
                    connection.owner.writer_lane.checkin(connection, store);
                }
                if (guard.entry_error == null) connection.notifyLaneMutation(guard.lane_pinned_root.?, guard.entry_sequence);
                if (!guard.writer_lane_released) connection.mutex.unlock(io);
                // Unpin last: this call's own durability wait (if any) has
                // already resolved by the time `leave`/`leaveWithRegistry`
                // runs, so the generation this guard's write may still have
                // been touching (through `wait()`, not just `checkout`) no
                // longer needs to be kept alive on its behalf.
                if (guard.lane_pinned_root) |pinned| _ = pinned.lane_pins.fetchSub(1, .release);
                return;
            }
            // WS3: once `releaseWriterLaneBeforeWait` has run,
            // `connection.mutex` is already unlocked -- this call must not
            // unlock it again below, and critically must not try to lock it
            // back: `connection.mutex` and `connection.gate.mutex` are
            // independent locks with no required acquisition order between
            // them for *this* path, and trying to take `connection.mutex`
            // here before releasing/reacquiring the gate mutex below
            // deadlocks against another same-process thread that is itself
            // holding `connection.mutex` (having been admitted past it once
            // this guard released it) while waiting on `connection.gate.mutex`
            // (which this guard may still hold, in the no-handoff case) --
            // each waits on what the other holds. `connection.acquire` below
            // only ever touches the gate mutex, never `connection.mutex`.
            const writer_lane_owes_connection_mutex_release = !guard.writer_lane_released;
            if (guard.writer_lane_released and guard.path_lease == null) {
                // The lease was handed off during release (see
                // `releaseWriterLaneBeforeWait`); that wait has now resolved
                // (we are past `batchInternal` in the caller), so take back
                // whatever is now available for the gate -- ours again via
                // a retained handoff, or a fresh kernel-level acquire.
                // `connection.acquire` takes the gate mutex itself; on
                // failure it has already released it (its own `errdefer`),
                // so `connection_gate_held` must stay false in that case.
                // Best-effort: if re-admission fails, bookkeeping below is
                // skipped (not fatal -- detach, the retirement sweep and
                // the mutation notification are all advisory/idempotent).
                if (connection.acquire()) |lease| {
                    guard.path_lease = lease;
                    guard.connection_gate_held = true;
                } else |_| {
                    guard.connection_gate_held = false;
                }
            }
            // In the no-handoff case, `connection_gate_held` is already
            // true and accurate: this guard never let go of the gate mutex
            // or the lease in the first place.
            guard.writer_lane_released = false;
            if (guard.pinned_store_readonly) |was_readonly| {
                const store = connection.current.?.owned_lite_backend.?.native_docstore.?;
                store.read_only = was_readonly;
                store.file.read_only = was_readonly;
            }
            if (guard.entry_error == null and guard.path_lease != null) {
                if (connection.current) |root| {
                    if (root.owned_lite_backend.?.native_docstore.?.file.activeCheckpoint().commit_sequence != guard.entry_sequence) connection.notifyMutation();
                }
            }
            if (guard.connection_gate_held) {
                connection.detach();
                connection.collectRetired();
            }
            if (guard.path_lease) |lease| {
                var owned = lease;
                // A thread of this process queued for the gate takes the
                // lease as is, unless another process is waiting for it.
                if (!(guard.connection_gate_held and connection.gate.mutex.retainForWaiter(io, &owned, connection.storeIdentity()))) {
                    // Commits staged under this lease (a ride-along group
                    // nobody waits on) must finish before it goes: the
                    // store's own flush loop only drives them while the
                    // writer lane holds the lease, and this one never did.
                    // This call's own durability wait is already over.
                    if (connection.current) |root| if (root.owned_lite_backend) |*backend| if (backend.native_docstore) |store| store.ensureDurableForReuse();
                    owned.close();
                }
            }
            // W6: this read staged nothing (the sequence may still move: a
            // writer drives its own group after checking the lane in).
            if (guard.read_slot) connection.owner.writer_lane.endRead();
            if (guard.connection_gate_held) connection.gate.mutex.unlock(io);
            if (writer_lane_owes_connection_mutex_release) connection.mutex.unlock(io);
            if (guard.lane_pinned_root) |pinned| _ = pinned.lane_pins.fetchSub(1, .release);
            return;
        }
        switch (guard.access) {
            .read => guard.lock_handle.api_lock.unlockShared(io),
            .write => {
                guard.lock_handle.write_mutex.unlock(io);
                guard.lock_handle.api_lock.unlockShared(io);
            },
            .maintain => {
                guard.lock_handle.maintenance_mutex.unlock(io);
                guard.lock_handle.api_lock.unlockShared(io);
            },
            .exclusive, .catalog => guard.lock_handle.api_lock.unlock(io),
        }
    }
};

/// WS3: wrap `guard.releaseWriterLaneBeforeWait` as a
/// `storage/db/execution_resources.WriterLaneReleaseHook` for a capi write
/// export to pass down through `trackedBatchWithWriterLaneHook`/
/// `batchInternalWithWriterLaneHook`. `guard` must outlive the call this
/// hook is threaded into -- true for every export, since the whole write
/// runs synchronously on `guard`'s own stack frame.
pub fn writerLaneHookFromGuard(guard: *HandleGuard) @import("../storage/db/execution_resources.zig").WriterLaneReleaseHook {
    return .{
        .ptr = guard,
        .release = struct {
            fn run(ptr: *anyopaque) void {
                const typed: *HandleGuard = @ptrCast(@alignCast(ptr));
                typed.releaseWriterLaneBeforeWait();
            }
        }.run,
        .release_for_indexed_wait = struct {
            fn run(ptr: *anyopaque) ?@import("../storage/db/execution_resources.zig").WriterLaneReleaseHook.FinishIndexedWait {
                const typed: *HandleGuard = @ptrCast(@alignCast(ptr));
                return if (typed.releaseWriterLaneForIndexedWait()) finish else null;
            }
            fn finish(ptr: *anyopaque) void {
                const typed: *HandleGuard = @ptrCast(@alignCast(ptr));
                typed.connection.?.owner.writer_lane.unpinLocalLease();
            }
        }.run,
        .resume_after_indexed_wait = struct {
            fn run(ptr: *anyopaque, allow_new_runtime: bool, continuation: ?*const @import("../storage/db/execution_resources.zig").ReplacementContinuation) anyerror!bool {
                const typed: *HandleGuard = @ptrCast(@alignCast(ptr));
                return typed.resumeWriterLaneAfterIndexedWait(allow_new_runtime, continuation);
            }
        }.run,
    };
}

pub fn requireEmbeddedCatalogOwnership(handle: *Handle) !void {
    const root = handle.parent_handle orelse handle;
    if (root.owned_lite_backend) |*backend| try backend.requireEmbeddedCatalogOwnership();
}

pub fn requireEmbeddedSqlCatalogOwnership(handle: *Handle, statement: anytype) !void {
    switch (statement) {
        .create_table, .drop_table, .catalog_ddl, .policy_ddl => try requireEmbeddedCatalogOwnership(handle),
        else => {},
    }
}

fn catalogOwnershipError(err: anyerror) capi.ErrorCode {
    return capi.mapErrorContext(err, "this Lite catalog is owned by standalone; use antfly standalone and the /db/v1 API for schema, index, enrichment and table changes");
}

/// Entry point for every export that takes a DB handle. Returns null for a
/// null handle or one that is being closed. Must be taken exactly once per
/// export, at entry: the lock is not reentrant, so internal helpers must not
/// call it again.
pub fn enterHandle(ptr: ?*anyopaque, access: HandleAccess) ?HandleGuard {
    return enterHandleWithIntent(ptr, access, if (access == .read) .read_only else .mutation);
}

pub fn enterHandleWithIntent(ptr: ?*anyopaque, access: HandleAccess, intent: StorageIntent) ?HandleGuard {
    const entry = HandleEntry.capture(ptr) orelse return null;
    return enterWithAdmissionRetry(entry, ptr, access, intent, false);
}

/// Prepared SQL retains its original registry pins until preparation memory is
/// freed. These pins keep the connection/preparation budget alive, not its
/// current foreground runtime. Path/API locks are released during backoff, so
/// refresh can proceed; close waits until preparation is freed as for any call.
/// Ordinary exports release and recapture their pins between attempts.
fn enterWithAdmissionRetry(initial: HandleEntry, ptr: ?*anyopaque, access: HandleAccess, intent: StorageIntent, comptime retain_entry: bool) ?HandleGuard {
    return enterWithAdmissionBudget(initial, ptr, access, intent, retain_entry, null);
}

/// `budget_ns` is what is left of the call's busy timeout (null: the full
/// timeout). The guard records what remains after this admission.
fn enterWithAdmissionBudget(initial: HandleEntry, ptr: ?*anyopaque, access: HandleAccess, intent: StorageIntent, comptime retain_entry: bool, budget_ns: ?i96) ?HandleGuard {
    const connection = initial.lock_handle.lite_connection orelse return countForegroundRequest(enterCapturedHandle(initial, access, intent, false), intent);
    const timeout_ms = connection.options.busy_timeout_ms;
    if (timeout_ms == 0) return countForegroundRequest(enterCapturedHandle(initial, access, intent, false), intent);
    const io = handleLockIo();
    const deadline = std.Io.Clock.awake.now(io).nanoseconds + @max(0, budget_ns orelse @as(i96, timeout_ms) * std.time.ns_per_ms);
    // This call's own proof work, credited only through its own admission
    // scope, so work by other calls on the connection is never counted.
    var active_ns: u64 = 0;
    var guard = enterBeforeDeadline(initial, ptr, access, intent, retain_entry, connection, deadline, &active_ns) orelse return null;
    // Only waiting consumes the budget: add back this call's own proof work.
    const active: i96 = @intCast(active_ns);
    guard.admission_budget_ns = @max(0, deadline - std.Io.Clock.awake.now(io).nanoseconds + active);
    return countForegroundRequest(guard, intent);
}

/// An admitted Lite mutation is a foreground request on the store it entered
/// until its guard leaves: that store does not fold its redo log meanwhile.
fn countForegroundRequest(admitted: HandleGuard, intent: StorageIntent) HandleGuard {
    var guard = admitted;
    if (intent != .mutation or guard.entry_error != null or !guard.access_held) return guard;
    const root = guard.handle.parent_handle orelse guard.handle;
    const backend = root.owned_lite_backend orelse return guard;
    const store = backend.native_docstore orelse return guard;
    store.beginForegroundRequest();
    guard.foreground_store = store;
    return guard;
}

fn enterBeforeDeadline(initial: HandleEntry, ptr: ?*anyopaque, access: HandleAccess, intent: StorageIntent, comptime retain_entry: bool, connection: *@import("lite_connection.zig").Connection, deadline: i96, active_ns: *u64) ?HandleGuard {
    const io = handleLockIo();
    const started = std.Io.Clock.awake.now(io).nanoseconds;
    var entry = initial;
    var guard = enterCapturedHandleWithDeadline(entry, access, intent, false, deadline, active_ns);
    defer if (intent == .mutation and guard.entry_error == null) {
        // Successful admission still owns the path gate. Count this admission,
        // including retries and proof work. Resuming a suspended operation is
        // another admission; these are not counts of unique exported calls.
        std.debug.assert(guard.connection_gate_held);
        const elapsed: u64 = @intCast(@max(0, std.Io.Clock.awake.now(io).nanoseconds - started));
        const stats = &guard.connection.?.owner.publication_stats;
        stats.mutation_admission_count +|= 1;
        stats.mutation_admission_ns +|= elapsed;
        stats.mutation_admission_max_ns = @max(stats.mutation_admission_max_ns, elapsed);
        stats.mutation_admission_log2_ns[std.math.log2_int(u64, @max(1, elapsed))] +|= 1;
    };
    var backoff: i96 = std.time.ns_per_ms;
    const test_sleep = if (builtin.is_test) connection.test_admission_sleep else {};
    // Capacity-limited reads can also need a proof. Only admission is retried:
    // the exported operation has not executed yet.
    // The call's own proof work extends its deadline; only waiting counts.
    const Effective = struct {
        fn at(base: i96, active: *const u64) i96 {
            return base + @as(i96, @intCast(active.*));
        }
    };
    while (guard.entry_error == .busy) {
        const remaining = Effective.at(deadline, active_ns) - std.Io.Clock.awake.now(io).nanoseconds;
        if (remaining <= 0) return guard;
        guard.leaveWithRegistry(!retain_entry);
        const delay = std.Io.Duration.fromNanoseconds(@min(backoff, remaining));
        const slept = if (comptime builtin.is_test) blk: {
            if (test_sleep) |hook| break :blk hook.sleep(hook.ptr, delay);
            break :blk io.sleep(delay, .awake);
        } else io.sleep(delay, .awake);
        if (!retain_entry) entry = HandleEntry.capture(ptr) orelse return null;
        // Cancellation must not reacquire a path lease or begin another proof.
        slept catch |err| return entry.failedGuard(access, capi.mapErrorContext(err, @src().fn_name));
        if (std.Io.Clock.awake.now(io).nanoseconds >= Effective.at(deadline, active_ns))
            return entry.failedGuard(access, capi.mapError(error.FileBusy));
        // An expired backoff cannot start a new admission attempt. A proof
        // already in progress may still finish and take an uncontended lease.
        guard = enterCapturedHandleWithDeadline(entry, access, intent, false, Effective.at(deadline, active_ns), active_ns);
        if (guard.entry_error == null) capi.clearLastError();
        backoff = @min(backoff * 2, 50 * std.time.ns_per_ms);
    }
    return guard;
}

/// Cursor continuation uses a previously pinned immutable generation.
pub fn enterHandlePinned(ptr: ?*anyopaque, access: HandleAccess) ?HandleGuard {
    return enterHandleInternal(ptr, access, .read_only, true);
}

/// Registry pins are acquired before preparation. They keep the connection,
/// path admission budget, and non-Lite root alive until all plan bytes are freed.
/// Ordinary guards consume these references. Prepared calls instead release
/// access with leaveAccess, tear down the plan, then release the pins explicitly.
const HandleEntry = struct {
    handle: *Handle,
    slot: *HandleRegistry.Slot,
    lock_handle: *Handle,
    parent_slot: ?*HandleRegistry.Slot,

    fn capture(ptr: ?*anyopaque) ?HandleEntry {
        const handle, const slot = handleRegistry().enter(ptr) orelse return null;
        var parent_slot: ?*HandleRegistry.Slot = null;
        const lock_handle = if (handle.parent_id) |id| blk: {
            const parent, const parent_entry = handleRegistry().enter(id) orelse {
                HandleRegistry.leave(slot);
                return null;
            };
            parent_slot = parent_entry;
            break :blk parent;
        } else handle;
        return .{ .handle = handle, .slot = slot, .lock_handle = lock_handle, .parent_slot = parent_slot };
    }
    fn failedGuard(self: HandleEntry, access: HandleAccess, code: capi.ErrorCode) HandleGuard {
        return .{ .handle = self.handle, .slot = self.slot, .parent_slot = self.parent_slot, .lock_handle = self.lock_handle, .access = access, .access_held = false, .entry_error = code };
    }
    fn release(self: HandleEntry) void {
        if (self.parent_slot) |slot| HandleRegistry.leave(slot);
        HandleRegistry.leave(self.slot);
    }
    fn preparationAdmission(self: HandleEntry) *@import("sql.zig").PreparationAdmission {
        if (self.lock_handle.lite_connection) |connection| return &connection.gate.sql_preparation;
        return &self.lock_handle.sql_preparation;
    }
};

fn enterHandleInternal(ptr: ?*anyopaque, access: HandleAccess, intent: StorageIntent, pinned: bool) ?HandleGuard {
    return enterCapturedHandle(HandleEntry.capture(ptr) orelse return null, access, intent, pinned);
}

fn enterCapturedHandle(entry: HandleEntry, access: HandleAccess, intent: StorageIntent, pinned: bool) HandleGuard {
    return enterCapturedHandleWithDeadline(entry, access, intent, pinned, null, null);
}

fn enterCapturedHandleWithDeadline(entry: HandleEntry, access: HandleAccess, intent: StorageIntent, pinned: bool, deadline: ?i96, active_ns: ?*u64) HandleGuard {
    const profile_span = write_stage_profile.begin(.entry);
    defer profile_span.end();
    const handle = entry.handle;
    const slot = entry.slot;
    const lock_handle = entry.lock_handle;
    const parent_slot = entry.parent_slot;
    if (lock_handle.lite_connection) |connection| {
        connection.mutex.lockUncancelable(handleLockIo());
        var guard: HandleGuard = .{ .handle = handle, .lock_handle = lock_handle, .parent_slot = parent_slot, .slot = slot, .access = access, .connection = connection };
        connection.admission_deadline_ns = deadline;
        defer connection.admission_deadline_ns = null;
        connection.admission_active_sink = active_ns;
        defer connection.admission_active_sink = null;
        // An attempt already in progress may spend time queued locally or
        // proving the allocator. Its first lease try must still be allowed;
        // only contention waits consult the deadline. The retry loop checks
        // expiry before starting a new attempt after backoff.
        //
        // WS3 writer lane: a non-pinned, mutation-intent entry to a
        // writer-mode connection funnels through `WriterLane.checkout`
        // instead of `connection.acquire()`/`PathGate` directly, so
        // back-to-back same-Store writers (even across different
        // Connections -- see `Owner.writer_lane`) share the kernel lease
        // instead of each re-acquiring and re-queueing for it. Everything
        // else (pinned access, reads, and non-writer-mode connections)
        // keeps the original per-call gate/lease.
        const lane_eligible = !pinned and access != .maintain and intent == .mutation and liteOpenModeCanWrite(connection.options.open_mode);
        var root: *Handle = undefined;
        if (lane_eligible) {
            root = connection.owner.writer_lane.checkout(connection, intent) catch |err| {
                guard.entry_error = capi.mapError(err);
                return guard;
            };
            guard.lane_managed = true;
            guard.lane_pinned_root = root;
            guard.connection_gate_held = true;
        } else admit: {
            // lite-writer-authority.md W6: a plain read on a writer-mode
            // connection uses the lane's reader slot, not the writer lease,
            // whenever the current root can serve it.
            if (!pinned and access == .read and intent == .read_only and liteOpenModeCanWrite(connection.options.open_mode)) {
                const served = connection.admitRead() catch |err| {
                    guard.entry_error = capi.mapError(err);
                    return guard;
                };
                if (served) |read_root| {
                    root = read_root;
                    guard.read_slot = true;
                    guard.connection_gate_held = true;
                    break :admit;
                }
            }
            if (!pinned) {
                guard.path_lease = (if (access == .maintain) connection.acquireForMaintenance() else connection.acquire()) catch |err| {
                    guard.entry_error = capi.mapError(err);
                    return guard;
                };
            } else connection.gate.mutex.lockUncancelable(handleLockIo());
            guard.connection_gate_held = true;
            root = (if (pinned) connection.pin() else connection.refresh(&guard.path_lease, intent, false)) catch |err| {
                guard.entry_error = capi.mapError(err);
                return guard;
            };
        }
        guard.handle = root;
        if (pinned) {
            // Fetch/close may release the final segment reader and invoke its
            // cleanup callback. No pinned call owns a writer lease, so cleanup
            // must queue its deletion for a later maintenance boundary.
            const store = root.owned_lite_backend.?.native_docstore.?;
            guard.pinned_store_readonly = store.read_only;
            store.read_only = true;
            store.file.read_only = true;
        }
        guard.entry_sequence = root.owned_lite_backend.?.native_docstore.?.file.activeCheckpoint().commit_sequence;
        if (!pinned) @import("sql_commit.zig").recover(root) catch |err| {
            guard.entry_error = capi.mapError(err);
        };
        if (!pinned and guard.entry_error == null) @import("sql_ddl.zig").recover(root) catch |err| {
            guard.entry_error = capi.mapError(err);
        };
        if (guard.entry_error != null) return guard;
        if (handle.parent_id != null) {
            const database = @import("tables.zig").get(root, handle.selected_table_name orelse "default") catch |err| {
                guard.entry_error = capi.mapError(err);
                return guard;
            };
            if (database.core.identity_namespace.table_id != handle.selected_table_id) {
                guard.entry_error = .invalid_argument;
                return guard;
            }
            handle.selected_db = database;
            handle.parent_handle = root;
            guard.handle = handle;
        }
        if (access == .catalog) requireEmbeddedCatalogOwnership(guard.handle) catch |err| {
            guard.entry_error = catalogOwnershipError(err);
            return guard;
        };
        // Child selection above already ran namespace admission.
        if (!pinned and handle.parent_id == null) @import("sql_ddl.zig").requireRecovered(root, &root.db, "default") catch |err| {
            guard.entry_error = capi.mapError(err);
        };
        return guard;
    }
    const effective_access = if (lock_handle.embedded_path != null) HandleAccess.exclusive else access;
    const io = handleLockIo();
    switch (effective_access) {
        .read => lock_handle.api_lock.lockSharedUncancelable(io),
        .write => {
            lock_handle.api_lock.lockSharedUncancelable(io);
            lock_handle.write_mutex.lockUncancelable(io);
        },
        .maintain => {
            lock_handle.api_lock.lockSharedUncancelable(io);
            lock_handle.maintenance_mutex.lockUncancelable(io);
        },
        .exclusive, .catalog => lock_handle.api_lock.lockUncancelable(io),
    }
    var guard: HandleGuard = .{ .handle = handle, .lock_handle = lock_handle, .parent_slot = parent_slot, .slot = slot, .access = effective_access };
    if (access == .catalog) requireEmbeddedCatalogOwnership(handle) catch |err| {
        guard.entry_error = catalogOwnershipError(err);
        return guard;
    };
    if (lock_handle.embedded_path != null) {
        @import("sql_commit.zig").recover(lock_handle) catch |err| {
            guard.entry_error = capi.mapError(err);
            return guard;
        };
        @import("sql_ddl.zig").recover(lock_handle) catch |err| {
            guard.entry_error = capi.mapError(err);
            return guard;
        };
        // Directory recovery above covers the whole catalog. Keep its
        // cached children off the table map on every operation.
        if (lock_handle.owned_lite_backend == null) return guard;
        if (handle.selected_table_name) |name| {
            // An externally locked Lite child keeps its DB pointer. Still
            // route recovery through the catalog to update foreign readers.
            _ = @import("tables.zig").get(lock_handle, name) catch |err| {
                guard.entry_error = capi.mapError(err);
                return guard;
            };
        } else @import("sql_ddl.zig").requireRecovered(lock_handle, &lock_handle.db, "default") catch |err| {
            guard.entry_error = capi.mapError(err);
            return guard;
        };
    }
    return guard;
}

pub fn beginWithIdAndParticipants(
    handle: *Handle,
    txn_id: transactions_mod.TxnId,
    timestamp_ns: u64,
    participants_ptr: ?[*]const capi.Slice,
    participant_count: usize,
) !void {
    const participants = try handle.alloc.alloc([]const u8, participant_count);
    defer handle.alloc.free(participants);
    for (participants, 0..) |*entry, i| {
        entry.* = participants_ptr.?[i].bytes();
    }
    // Preserve the raw C API's policy barrier. The shared producer BEGIN
    // allows metadata-only admission for authenticated serving paths.
    var raw_policy_lease = try handle.database().local_execution.row_policy_gate.enterRaw();
    defer raw_policy_lease.release();
    // The exported local C API is trusted ordinary ingress. Preserve its
    // original follower role and terminal-retention behavior.
    _ = try handle.database().*.beginProducerTransactionScoped(txn_id, timestamp_ns, timestamp_ns, participants, false, false, null, .ordinary);
}

pub fn writeIntentsInternal(
    handle: *Handle,
    txn_id: transactions_mod.TxnId,
    writes_ptr: ?[*]const capi.WriteIntent,
    write_count: usize,
    predicates_ptr: ?[*]const capi.VersionPredicate,
    predicate_count: usize,
) !void {
    var writes = try handle.alloc.alloc(db_mod.types.TransactionWrite, write_count);
    defer handle.alloc.free(writes);
    var deletes = std.ArrayListUnmanaged([]const u8).empty;
    defer deletes.deinit(handle.alloc);
    var predicates = try handle.alloc.alloc(db_mod.types.TransactionVersionPredicate, predicate_count);
    defer handle.alloc.free(predicates);

    var write_len: usize = 0;
    for (0..write_count) |i| {
        const src = writes_ptr.?[i];
        if (src.is_delete) {
            try deletes.append(handle.alloc, src.key.bytes());
        } else {
            writes[write_len] = .{
                .key = src.key.bytes(),
                .value = src.value.bytes(),
            };
            write_len += 1;
        }
    }
    for (0..predicate_count) |i| {
        predicates[i] = .{
            .key = predicates_ptr.?[i].key.bytes(),
            .expected_version = predicates_ptr.?[i].expected_version,
        };
    }

    try handle.database().*.writeTransaction(txn_id, .{
        .completion_ordinary_producer = true,
        .writes = writes[0..write_len],
        .deletes = deletes.items,
        .predicates = predicates,
    });
}

pub fn batchInternal(
    handle: *Handle,
    writes_ptr: ?[*]const capi.WriteIntent,
    write_count: usize,
    predicates_ptr: ?[*]const capi.VersionPredicate,
    predicate_count: usize,
    timestamp_ns: u64,
    sync_level: u8,
    primary_committed: *bool,
) !void {
    return batchInternalWithWriterLaneHook(handle, writes_ptr, write_count, predicates_ptr, predicate_count, timestamp_ns, sync_level, primary_committed, null);
}

pub fn batchInternalWithWriterLaneHook(
    handle: *Handle,
    writes_ptr: ?[*]const capi.WriteIntent,
    write_count: usize,
    predicates_ptr: ?[*]const capi.VersionPredicate,
    predicate_count: usize,
    timestamp_ns: u64,
    sync_level: u8,
    primary_committed: *bool,
    writer_lane_release_before_wait: ?@import("../storage/db/execution_resources.zig").WriterLaneReleaseHook,
) !void {
    primary_committed.* = false;
    var writes = std.ArrayListUnmanaged(db_mod.types.BatchWrite).empty;
    defer writes.deinit(handle.alloc);
    var deletes = std.ArrayListUnmanaged([]const u8).empty;
    defer deletes.deinit(handle.alloc);
    var predicates = try handle.alloc.alloc(db_mod.types.TransactionVersionPredicate, predicate_count);
    defer handle.alloc.free(predicates);

    for (0..write_count) |i| {
        const src = writes_ptr.?[i];
        if (src.is_delete) {
            try deletes.append(handle.alloc, src.key.bytes());
        } else {
            try writes.append(handle.alloc, .{
                .key = src.key.bytes(),
                .value = src.value.bytes(),
            });
        }
    }
    for (0..predicate_count) |i| {
        predicates[i] = .{
            .key = predicates_ptr.?[i].key.bytes(),
            .expected_version = predicates_ptr.?[i].expected_version,
        };
    }

    const level: db_mod.types.SyncLevel = switch (sync_level) {
        0 => .write,
        1 => .full_index,
        else => return error.InvalidArgument,
    };

    try trackedBatchWithWriterLaneHook(handle.database(), .{
        .writes = writes.items,
        .deletes = deletes.items,
        .predicates = predicates,
        .timestamp_ns = timestamp_ns,
        .sync_level = level,
    }, primary_committed, handle.selected_table_name, writer_lane_release_before_wait);
}

/// A tracked exported batch. When this thread runs an exported write (see
/// `outcome_receipts.begin`), the handle's writer marker is committed with
/// the primary write; an unknown outcome publishes its receipt and retires
/// the writer.
/// `table_name` names the SQL table whose database `database` is (null for
/// the handle's root database), so its receipt finds the marker.
pub fn trackedBatch(database: *db_mod.DB, req: db_mod.types.BatchRequest, primary_committed: *bool, table_name: ?[]const u8) anyerror!void {
    return trackedBatchWithWriterLaneHook(database, req, primary_committed, table_name, null);
}

/// `trackedBatch` plus the WS3 in-process writer lane hook: pass a
/// `HandleGuard`'s `releaseWriterLaneBeforeWait` (wrapped as a
/// `WriterLaneReleaseHook`) so the connection's locks drop across this
/// write's durability wait too, not just the DB apply lock. Every capi
/// write export should populate this; everything else (internal bookkeeping
/// writes with no `HandleGuard` in scope) keeps using plain `trackedBatch`.
pub fn trackedBatchWithWriterLaneHook(
    database: *db_mod.DB,
    req: db_mod.types.BatchRequest,
    primary_committed: *bool,
    table_name: ?[]const u8,
    writer_lane_release_before_wait: ?@import("../storage/db/execution_resources.zig").WriterLaneReleaseHook,
) anyerror!void {
    return trackedBatchReportingSeeds(database, req, primary_committed, table_name, writer_lane_release_before_wait, null);
}

/// `trackedBatchWithWriterLaneHook` that also captures the per-item outcomes
/// of the write's artifact seeds.
pub fn trackedBatchReportingSeeds(
    database: *db_mod.DB,
    req: db_mod.types.BatchRequest,
    primary_committed: *bool,
    table_name: ?[]const u8,
    writer_lane_release_before_wait: ?@import("../storage/db/execution_resources.zig").WriterLaneReleaseHook,
    seed_report: ?*@import("../storage/db/execution_resources.zig").SeedPlanCapture,
) anyerror!void {
    if ((req.source_producer != .unlabelled and req.source_producer != .ordinary) or req.transaction != null or req.online_source != null) return error.SourceTransactionIdentityConflict;
    var ordinary = req;
    ordinary.source_producer = .ordinary;
    const receipts = @import("outcome_receipts.zig");
    const writer = receipts.activeWriter() orelse return database.batchTrackedReportingSeeds(ordinary, primary_committed, null, writer_lane_release_before_wait, seed_report);
    const named = if (table_name) |name| (if (std.mem.eql(u8, name, "default")) null else name) else null;
    const marker = writer.next(named);
    database.batchTrackedReportingSeeds(ordinary, primary_committed, marker, writer_lane_release_before_wait, seed_report) catch |err| {
        if (!primary_committed.* and antfly.capi_dependencies.sql_errors.isUnknownOutcome(err))
            writer.retire(marker, if (named) |name| .{ .name = name, .id = database.core.identity_namespace.table_id } else null);
        return err;
    };
}

/// Whether a batch that failed after its primary write committed, because
/// its runtime was replaced while it waited, reached its sync level on the
/// replacement.
fn committedOnReplacedRuntime(guard: *HandleGuard, err: anyerror, primary_committed: bool, req: db_mod.types.BatchRequest) bool {
    if (!primary_committed or err != error.EnrichmentSourceChanged) return false;
    guard.finishCommittedOnCurrentRuntime(req) catch return false;
    return true;
}

/// C result for a failed batch, classified by the batch's own state: an
/// unknown outcome stays unknown; after the primary write became durable it
/// is committed (`ANTFLY_STALLED`, never a retryable code); before that the
/// batch was not applied and its error maps normally.
fn batchFailureCode(err: anyerror, primary_committed: bool) capi.ErrorCode {
    // A confirmed primary write wins over later uncertainty in derived or
    // control publication: the batch is committed, not of unknown outcome.
    if (primary_committed) return capi.recordError(.stalled, if (err == error.EnrichmentWorkerFailed)
        "batch primary write committed; enrichment failed and needs repair; do not retry the batch"
    else
        "batch primary write committed; derived visibility is pending; do not retry the batch");
    return capi.mapError(err);
}

pub fn stringifyJson(value: anytype) !capi.Buffer {
    const bytes = try std.fmt.allocPrint(std.heap.c_allocator, "{f}", .{std.json.fmt(value, .{})});
    return .{
        .ptr = bytes.ptr,
        .len = bytes.len,
    };
}

pub fn dupBase64(alloc: Allocator, bytes: []const u8) ![]u8 {
    const size = std.base64.standard.Encoder.calcSize(bytes.len);
    const out = try alloc.alloc(u8, size);
    _ = std.base64.standard.Encoder.encode(out, bytes);
    return out;
}

pub fn decodeBase64Alloc(alloc: Allocator, encoded: []const u8) ![]u8 {
    const size = try std.base64.standard.Decoder.calcSizeForSlice(encoded);
    const out = try alloc.alloc(u8, size);
    errdefer alloc.free(out);
    try std.base64.standard.Decoder.decode(out, encoded);
    return out;
}

pub fn parseEnrichmentKind(kind: []const u8) ?db_mod.types.EnrichmentKind {
    if (std.mem.eql(u8, kind, "group")) return .group;
    if (std.mem.eql(u8, kind, "chunk")) return .chunk;
    if (std.mem.eql(u8, kind, "asset")) return .asset;
    if (std.mem.eql(u8, kind, "embedding")) return .embedding;
    return null;
}

pub fn graphFreeEdges(alloc: Allocator, edges: []graph_mod.Edge) void {
    // GraphIndex.freeEdges already frees both each edge's owned fields and
    // the slice itself. Freeing `edges` again here double-frees it: harmless
    // for the len==0 case (many allocators no-op an empty-slice free), but a
    // real heap corruption once a query returns actual edges -- see
    // antfly_db_get_edges_json below, the only caller.
    graph_mod.GraphIndex.freeEdges(alloc, edges);
}

pub fn traversalFreeResults(alloc: Allocator, results: []traversal_mod.TraversalResult) void {
    traversal_mod.freeOwnedResults(alloc, results);
}

pub const JsonRange = struct {
    start_b64: []u8,
    end_b64: []u8,

    pub fn init(alloc: Allocator, byte_range: db_mod.types.ByteRange) !JsonRange {
        return .{
            .start_b64 = try dupBase64(alloc, byte_range.start),
            .end_b64 = try dupBase64(alloc, byte_range.end),
        };
    }

    pub fn deinit(self: *JsonRange, alloc: Allocator) void {
        alloc.free(self.start_b64);
        alloc.free(self.end_b64);
        self.* = undefined;
    }
};

pub const JsonSplitState = struct {
    phase: u8,
    split_key_b64: []u8,
    new_shard_id: u64,
    started_at: u64,
    original_range_end_b64: []u8,

    pub fn init(alloc: Allocator, state: db_mod.types.SplitState) !JsonSplitState {
        return .{
            .phase = @backingInt(state.phase),
            .split_key_b64 = try dupBase64(alloc, state.split_key),
            .new_shard_id = state.new_shard_id,
            .started_at = state.started_at,
            .original_range_end_b64 = try dupBase64(alloc, state.original_range_end),
        };
    }

    pub fn deinit(self: *JsonSplitState, alloc: Allocator) void {
        alloc.free(self.split_key_b64);
        alloc.free(self.original_range_end_b64);
        self.* = undefined;
    }
};

pub const JsonSplitDeltaWrite = struct {
    key_b64: []u8,
    value_b64: []u8,

    pub fn init(alloc: Allocator, write: db_mod.types.BatchWrite) !JsonSplitDeltaWrite {
        return .{
            .key_b64 = try dupBase64(alloc, write.key),
            .value_b64 = try dupBase64(alloc, write.value),
        };
    }

    pub fn deinit(self: *JsonSplitDeltaWrite, alloc: Allocator) void {
        alloc.free(self.key_b64);
        alloc.free(self.value_b64);
        self.* = undefined;
    }
};

pub const JsonSplitDeltaEntry = struct {
    sequence: u64,
    timestamp: u64,
    writes: []JsonSplitDeltaWrite,
    deletes_b64: [][]u8,

    pub fn init(alloc: Allocator, entry: db_mod.types.SplitDeltaEntry) !JsonSplitDeltaEntry {
        var writes = try alloc.alloc(JsonSplitDeltaWrite, entry.writes.len);
        errdefer alloc.free(writes);
        var write_count: usize = 0;
        errdefer {
            for (writes[0..write_count]) |*write| write.deinit(alloc);
        }
        for (entry.writes, 0..) |write, i| {
            writes[i] = try JsonSplitDeltaWrite.init(alloc, write);
            write_count += 1;
        }

        var deletes = try alloc.alloc([]u8, entry.deletes.len);
        errdefer alloc.free(deletes);
        var delete_count: usize = 0;
        errdefer {
            for (deletes[0..delete_count]) |item| alloc.free(item);
        }
        for (entry.deletes, 0..) |key, i| {
            deletes[i] = try dupBase64(alloc, key);
            delete_count += 1;
        }

        return .{
            .sequence = entry.sequence,
            .timestamp = entry.timestamp,
            .writes = writes,
            .deletes_b64 = deletes,
        };
    }

    pub fn deinit(self: *JsonSplitDeltaEntry, alloc: Allocator) void {
        for (self.writes) |*write| write.deinit(alloc);
        if (self.writes.len > 0) alloc.free(self.writes);
        for (self.deletes_b64) |item| alloc.free(item);
        if (self.deletes_b64.len > 0) alloc.free(self.deletes_b64);
        self.* = undefined;
    }
};

pub const JsonIndexConfig = struct {
    name: []const u8,
    kind: []const u8,
    config_json: []const u8,
};

pub const JsonScanHash = struct {
    id_b64: []u8,
    hash: u64,

    pub fn init(alloc: Allocator, item: db_mod.types.ScanHash) !JsonScanHash {
        return .{
            .id_b64 = try dupBase64(alloc, item.id),
            .hash = item.hash,
        };
    }

    pub fn deinit(self: *JsonScanHash, alloc: Allocator) void {
        alloc.free(self.id_b64);
        self.* = undefined;
    }
};

pub const JsonScanDocument = struct {
    id_b64: []u8,
    json: []const u8,

    pub fn init(alloc: Allocator, item: db_mod.types.ScanDocument) !JsonScanDocument {
        return .{
            .id_b64 = try dupBase64(alloc, item.id),
            .json = item.json,
        };
    }

    pub fn deinit(self: *JsonScanDocument, alloc: Allocator) void {
        alloc.free(self.id_b64);
        self.* = undefined;
    }
};

pub const JsonScanResult = struct {
    hashes: []JsonScanHash,
    documents: []JsonScanDocument,
};

pub const JsonDBStats = struct {
    doc_count: u64,
    index_count: u32,
    indexes_available: bool,
    indexes: []JsonDBIndexStats,
    repair_degraded: bool,
    repair_issue_count: u64,
    repair_summary_ready: bool,
    repair_issue_count_estimated: bool,
    enrichment: JsonEnrichmentStats,
    ttl_cleanup: JsonTTLCleanupStats,
    transaction_recovery: JsonTransactionRecoveryStats,
    text_merge: JsonTextMergeStats,
    term_doc_freq_cache_hits: u64,
    term_doc_freq_cache_misses: u64,
};

pub const JsonDBIndexStats = struct {
    name: []const u8,
    kind: []const u8,
    replay_applied_sequence: u64,
    replay_target_sequence: u64,
    replay_catch_up_required: bool,
    catch_up_active: bool,
    catch_up_phase: []const u8,
    doc_count: u64,
    term_count: u64,
    // Full-text segments this index currently serves (merge backlog).
    text_active_segments: u64,
    text_active_level0_segments: u64,
    edge_count: u64,
    graph_counts_pending: bool,
    node_count: u64,
    repair_degraded: bool,
    repair_issue_count: u64,
    repair_summary_ready: bool,
    repair_issue_count_estimated: bool,
    // Durable per-document generation-outcome coverage (produced / skipped /
    // terminal_failed markers), so an embedded consumer can report honest
    // coverage: documents that failed non-retryably are settled failures,
    // not pending work. Mirrors the server's index-status coverage block.
    coverage_produced_count: u64,
    coverage_skipped_count: u64,
    coverage_terminal_failed_count: u64,
    coverage_summary_ready: bool,
};

pub const JsonEnrichmentStats = struct {
    last_error_code: db_mod.types.RuntimeErrorName = .{},
    enabled: bool,
    lease_owned: bool,
    has_lease: bool,
    acquisition_count: u64,
    lease_acquire_failures: u64,
    lost_leases: u64,
    last_acquired_ms: u64,
    target_sequence: u64,
    applied_sequence: u64,
    processed_requests: u64,
    error_count: u64,
    retryable_error_count: u64,
    // Durable count of requests parked non-retryably (terminal disposition);
    // per-document terminal state lives in the index coverage counters.
    fatal_error_count: u64,
    retrying: bool,
    worker_failed: bool,
    stalled: bool,
    stall_reason: []const u8,
    skip_by_hash_count: u64,
    skipped_source_count: u64,
    codec_decode_failures: u64,
    dense_artifact_bytes_written: u64,
    sparse_artifact_bytes_written: u64,
    chunk_artifact_bytes_written: u64,
    artifact_bytes_written: u64,
};

pub const JsonTTLCleanupStats = struct {
    enabled: bool,
    lease_owned: bool,
    has_lease: bool,
    acquisition_count: u64,
    runs: u64,
    scanned_timestamps: u64,
    deleted_docs: u64,
    last_run_ns: u64,
    error_count: u64,
    lease_acquire_failures: u64,
    lost_leases: u64,
    last_acquired_ms: u64,
};

pub const JsonTransactionRecoveryStats = struct {
    enabled: bool,
    lease_owned: bool,
    has_lease: bool,
    acquisition_count: u64,
    lease_acquire_failures: u64,
    lost_leases: u64,
    last_acquired_ms: u64,
    runs: u64,
    scanned_records: u64,
    auto_aborted: u64,
    resolved_finalized: u64,
    cleaned_records: u64,
    kept_recent_pending: u64,
    deferred_unresolved: u64,
    notification_attempts: u64,
    notification_successes: u64,
    notification_failures: u64,
    last_run_ns: u64,
    error_count: u64,
};

pub const JsonTextMergeStats = struct {
    enabled: bool,
    active_indexes: u64,
    active_segments: u64,
    max_active_segments_per_index: u64,
    pending_indexes: u64,
    pending_segments: u64,
    pending_bytes: u64,
    in_flight_merges: u64,
    in_flight_segments: u64,
    completed_merges: u64,
    skipped_stale_merges: u64,
    failed_merges: u64,
    quarantined_merges: u64,
    quarantined_segments: u64,
    last_merge_error: db_mod.types.RuntimeErrorName,
    backpressure_events: u64,
    backpressure_ns: u64,
    max_pending_segments: u64,
    max_pending_bytes: u64,
};

pub const JsonChunkHit = struct {
    id_b64: []u8,
    score: ?f32 = null,
    stored_json: ?[]const u8 = null,
    artifact_ref: ?JsonArtifactRef = null,

    pub fn init(alloc: Allocator, hit: db_mod.types.ChunkHit) !JsonChunkHit {
        return .{
            .id_b64 = try dupBase64(alloc, hit.id),
            .score = hit.score,
            .stored_json = hit.stored_data,
            .artifact_ref = if (hit.artifact_ref) |artifact_ref| try JsonArtifactRef.init(alloc, artifact_ref) else null,
        };
    }

    pub fn deinit(self: *JsonChunkHit, alloc: Allocator) void {
        alloc.free(self.id_b64);
        if (self.artifact_ref) |*artifact_ref| artifact_ref.deinit(alloc);
        self.* = undefined;
    }
};

pub const JsonSearchHit = struct {
    id_b64: []u8,
    score: ?f32 = null,
    stored_json: ?[]const u8 = null,
    artifact_ref: ?JsonArtifactRef = null,
    chunk_hits: []JsonChunkHit = &.{},

    pub fn init(alloc: Allocator, hit: db_mod.types.SearchHit) !JsonSearchHit {
        var chunk_hits = try alloc.alloc(JsonChunkHit, hit.chunk_hits.len);
        errdefer alloc.free(chunk_hits);
        var count: usize = 0;
        errdefer {
            for (chunk_hits[0..count]) |*item| item.deinit(alloc);
        }
        for (hit.chunk_hits, 0..) |chunk, i| {
            chunk_hits[i] = try JsonChunkHit.init(alloc, chunk);
            count += 1;
        }
        return .{
            .id_b64 = try dupBase64(alloc, hit.id),
            .score = hit.score,
            .stored_json = hit.stored_data,
            .artifact_ref = if (hit.artifact_ref) |artifact_ref| try JsonArtifactRef.init(alloc, artifact_ref) else null,
            .chunk_hits = chunk_hits,
        };
    }

    pub fn deinit(self: *JsonSearchHit, alloc: Allocator) void {
        alloc.free(self.id_b64);
        if (self.artifact_ref) |*artifact_ref| artifact_ref.deinit(alloc);
        for (self.chunk_hits) |*item| item.deinit(alloc);
        if (self.chunk_hits.len > 0) alloc.free(self.chunk_hits);
        self.* = undefined;
    }
};

pub const JsonSearchResult = struct {
    total_hits: u32,
    identity_read_generation: ?u64 = null,
    hits: []JsonSearchHit,
    graph_results: []JsonGraphSearchResult = &.{},
    aggregations: []JsonSearchAggregationResult = &.{},
};

pub const JsonAggregateHitsRequest = struct {
    index_name: []const u8 = "",
    hit_ids_b64: []const []const u8 = &.{},
    identity_read_generation: ?u64 = null,
    aggregations: []const JsonSearchAggregationRequest = &.{},
};

pub const JsonGraphNodeSelectorRequest = struct {
    keys: []const []const u8 = &.{},
    result_ref: []const u8 = "",
    limit: u32 = 0,
};

pub const JsonGraphQueryRequest = struct {
    edge_filter: ?std.json.Value = null,
    name: []const u8,
    type: []const u8,
    index_name: []const u8,
    start_nodes: JsonGraphNodeSelectorRequest,
    target_nodes: ?JsonGraphNodeSelectorRequest = null,
    edge_types: []const []const u8 = &.{},
    direction: []const u8 = "out",
    max_depth: u32 = 3,
    max_results: u32 = 100,
    min_weight: f64 = 0.0,
    max_weight: f64 = 0.0,
    deduplicate: bool = true,
    include_paths: bool = false,
    weight_mode: []const u8 = "min_hops",
    k: u32 = 1,
};

pub const JsonNamedGraphInputSetRequest = struct {
    name: []const u8,
    hit_ids_b64: []const []const u8 = &.{},
    total_hits: u32 = 0,
};

pub const JsonGraphSearchResult = struct {
    name: []u8,
    total_hits: u32,
    identity_read_generation: ?u64 = null,
    nodes: []JsonGraphNode,
    paths: []JsonPath = &.{},
    hits: []JsonSearchHit,

    pub fn init(alloc: Allocator, result: db_mod.types.GraphSearchResult, identity_read_generation: ?u64) !JsonGraphSearchResult {
        var nodes = try alloc.alloc(JsonGraphNode, result.nodes.len);
        errdefer alloc.free(nodes);
        var node_count: usize = 0;
        errdefer {
            for (nodes[0..node_count]) |*item| item.deinit(alloc);
        }
        for (result.nodes, 0..) |node, i| {
            nodes[i] = try JsonGraphNode.init(alloc, node);
            node_count += 1;
        }

        var paths = try alloc.alloc(JsonPath, result.paths.len);
        errdefer alloc.free(paths);
        var path_count: usize = 0;
        errdefer {
            for (paths[0..path_count]) |*item| item.deinit(alloc);
        }
        for (result.paths, 0..) |path, i| {
            paths[i] = try JsonPath.init(alloc, path);
            path_count += 1;
        }

        var hits = try alloc.alloc(JsonSearchHit, result.hits.len);
        errdefer alloc.free(hits);
        var count: usize = 0;
        errdefer {
            for (hits[0..count]) |*item| item.deinit(alloc);
        }
        for (result.hits, 0..) |hit, i| {
            hits[i] = try JsonSearchHit.init(alloc, hit);
            count += 1;
        }
        return .{
            .name = try alloc.dupe(u8, result.name),
            .total_hits = result.total_hits,
            .identity_read_generation = identity_read_generation,
            .nodes = nodes,
            .paths = paths,
            .hits = hits,
        };
    }

    pub fn deinit(self: *JsonGraphSearchResult, alloc: Allocator) void {
        alloc.free(self.name);
        for (self.nodes) |*item| item.deinit(alloc);
        if (self.nodes.len > 0) alloc.free(self.nodes);
        for (self.paths) |*item| item.deinit(alloc);
        if (self.paths.len > 0) alloc.free(self.paths);
        for (self.hits) |*item| item.deinit(alloc);
        if (self.hits.len > 0) alloc.free(self.hits);
        self.* = undefined;
    }
};

pub fn toAggregationRequest(
    alloc: Allocator,
    requests: []const JsonSearchAggregationRequest,
) ![]aggregations_mod.SearchAggregationRequest {
    const out = try alloc.alloc(aggregations_mod.SearchAggregationRequest, requests.len);
    errdefer alloc.free(out);
    for (requests, 0..) |request, i| {
        const ranges = try alloc.alloc(aggregations_mod.NumericRangeRequest, request.ranges.len);
        errdefer alloc.free(ranges);
        for (request.ranges, 0..) |item, j| {
            ranges[j] = .{ .name = item.name, .start = item.start, .end = item.end };
        }
        const date_ranges = try alloc.alloc(aggregations_mod.DateRangeRequest, request.date_ranges.len);
        errdefer alloc.free(date_ranges);
        for (request.date_ranges, 0..) |item, j| {
            date_ranges[j] = .{ .name = item.name, .start = item.start, .end = item.end };
        }
        const distance_ranges = try alloc.alloc(aggregations_mod.DistanceRangeRequest, request.distance_ranges.len);
        errdefer alloc.free(distance_ranges);
        for (request.distance_ranges, 0..) |item, j| {
            distance_ranges[j] = .{ .name = item.name, .from = item.from, .to = item.to };
        }
        const nested = try toAggregationRequest(alloc, request.aggregations);
        out[i] = .{
            .name = request.name,
            .type = request.type,
            .field = request.field,
            .size = request.size,
            .interval = request.interval,
            .calendar_interval = request.calendar_interval,
            .fixed_interval = request.fixed_interval,
            .min_doc_count = request.min_doc_count,
            .significance_algorithm = request.significance_algorithm,
            .background_query = if (request.background_query_type.len == 0)
                null
            else if (std.mem.eql(u8, request.background_query_type, "match_all"))
                .{ .match_all = {} }
            else if (std.mem.eql(u8, request.background_query_type, "match"))
                .{ .match = .{
                    .field = request.background_field,
                    .text = request.background_text,
                } }
            else if (std.mem.eql(u8, request.background_query_type, "term"))
                .{ .term = .{
                    .field = request.background_field,
                    .term = request.background_text,
                } }
            else
                return error.InvalidArgument,
            .bucket_path = request.bucket_path,
            .sort_order = request.sort_order,
            .from = request.from,
            .window = request.window,
            .gap_policy = request.gap_policy,
            .term_prefix = request.term_prefix,
            .term_pattern = request.term_pattern,
            .ranges = ranges,
            .date_ranges = date_ranges,
            .distance_ranges = distance_ranges,
            .center_lat = request.center_lat,
            .center_lon = request.center_lon,
            .distance_unit = request.distance_unit,
            .geohash_precision = request.geohash_precision,
            .aggregations = nested,
        };
    }
    return out;
}

pub fn toJsonAggregationResults(
    alloc: Allocator,
    results: []aggregations_mod.SearchAggregationResult,
) ![]JsonSearchAggregationResult {
    const out = try alloc.alloc(JsonSearchAggregationResult, results.len);
    errdefer alloc.free(out);
    for (results, 0..) |result, i| {
        const buckets = try alloc.alloc(JsonSearchAggregationBucket, result.buckets.len);
        errdefer alloc.free(buckets);
        for (result.buckets, 0..) |bucket, j| {
            buckets[j] = .{
                .key_json = try alloc.dupe(u8, bucket.key_json),
                .count = bucket.count,
                .score = bucket.score,
                .bg_count = bucket.bg_count,
                .aggregations = try toJsonAggregationResults(alloc, bucket.aggregations),
            };
        }
        out[i] = .{
            .name = result.name,
            .field = result.field,
            .type = result.type,
            .value_json = if (result.value_json) |value| try alloc.dupe(u8, value) else null,
            .metadata_json = if (result.metadata_json) |value| try alloc.dupe(u8, value) else null,
            .buckets = buckets,
        };
    }
    return out;
}

pub fn artifactKindLabel(kind: db_mod.types.ArtifactKind) []const u8 {
    return switch (kind) {
        .chunk => "chunk",
        .asset => "asset",
        .embedding => "embedding",
    };
}

pub const JsonArtifactSourceRef = struct {
    kind: []const u8,
    name: []const u8,
    chunk_id: ?u32 = null,
    window_index: ?u32 = null,

    pub fn init(source: db_mod.types.ArtifactSourceRef) JsonArtifactSourceRef {
        return .{
            .kind = artifactKindLabel(source.kind),
            .name = source.name,
            .chunk_id = source.chunk_id,
            .window_index = source.window_index,
        };
    }
};

pub const JsonArtifactRef = struct {
    document_id_b64: []u8,
    name: []const u8,
    kind: []const u8,
    chunk_id: ?u32 = null,
    window_index: ?u32 = null,
    source: ?JsonArtifactSourceRef = null,

    pub fn init(alloc: Allocator, artifact_ref: db_mod.types.ArtifactRef) !JsonArtifactRef {
        return .{
            .document_id_b64 = try dupBase64(alloc, artifact_ref.document_id),
            .name = artifact_ref.name,
            .kind = artifactKindLabel(artifact_ref.kind),
            .chunk_id = artifact_ref.chunk_id,
            .window_index = artifact_ref.window_index,
            .source = if (artifact_ref.source) |source| JsonArtifactSourceRef.init(source) else null,
        };
    }

    pub fn deinit(self: *JsonArtifactRef, alloc: Allocator) void {
        alloc.free(self.document_id_b64);
        self.* = undefined;
    }
};

pub const JsonArtifactWrite = struct {
    id_b64: []u8,
    value_b64: []u8,
    artifact_ref: JsonArtifactRef,

    pub fn init(alloc: Allocator, write: db_mod.types.ArtifactWrite) !JsonArtifactWrite {
        return .{
            .id_b64 = try dupBase64(alloc, write.id),
            .value_b64 = try dupBase64(alloc, write.value),
            .artifact_ref = try JsonArtifactRef.init(alloc, write.artifact_ref),
        };
    }

    pub fn deinit(self: *JsonArtifactWrite, alloc: Allocator) void {
        alloc.free(self.id_b64);
        alloc.free(self.value_b64);
        self.artifact_ref.deinit(alloc);
        self.* = undefined;
    }
};

pub const JsonDenseEnrichmentWrite = struct {
    index_name: []const u8,
    doc_key_b64: []u8,
    artifact_id_b64: ?[]u8 = null,
    artifact_ref: ?JsonArtifactRef = null,
    vector: []const f32,

    pub fn init(alloc: Allocator, write: db_mod.types.EnrichmentDenseEmbeddingWrite) !JsonDenseEnrichmentWrite {
        return .{
            .index_name = write.index_name,
            .doc_key_b64 = try dupBase64(alloc, write.doc_key),
            .artifact_id_b64 = if (write.artifact_id) |artifact_id| try dupBase64(alloc, artifact_id) else null,
            .artifact_ref = if (write.artifact_ref) |artifact_ref| try JsonArtifactRef.init(alloc, artifact_ref) else null,
            .vector = write.vector,
        };
    }

    pub fn deinit(self: *JsonDenseEnrichmentWrite, alloc: Allocator) void {
        alloc.free(self.doc_key_b64);
        if (self.artifact_id_b64) |artifact_id_b64| alloc.free(artifact_id_b64);
        if (self.artifact_ref) |*artifact_ref| artifact_ref.deinit(alloc);
        self.* = undefined;
    }
};

pub const JsonSparseEnrichmentWrite = struct {
    index_name: []const u8,
    doc_key_b64: []u8,
    indices: []const u32,
    values: []const f32,

    pub fn init(alloc: Allocator, write: db_mod.types.EnrichmentSparseEmbeddingWrite) !JsonSparseEnrichmentWrite {
        return .{
            .index_name = write.index_name,
            .doc_key_b64 = try dupBase64(alloc, write.doc_key),
            .indices = write.indices,
            .values = write.values,
        };
    }

    pub fn deinit(self: *JsonSparseEnrichmentWrite, alloc: Allocator) void {
        alloc.free(self.doc_key_b64);
        self.* = undefined;
    }
};

pub const JsonGraphWrite = struct {
    edge_id: []const u8,
    owner_document: []const u8,
    index_name: []const u8,
    source_b64: []u8,
    target_b64: []u8,
    edge_type: []const u8,
    weight: f64,
    created_at: u64,
    updated_at: u64,
    metadata_json: []const u8,

    pub fn init(alloc: Allocator, write: db_mod.types.GraphEdgeWrite) !JsonGraphWrite {
        return .{
            .edge_id = write.edge_id,
            .owner_document = write.owner_document,
            .index_name = write.index_name,
            .source_b64 = try dupBase64(alloc, write.source),
            .target_b64 = try dupBase64(alloc, write.target),
            .edge_type = write.edge_type,
            .weight = write.weight,
            .created_at = write.created_at,
            .updated_at = write.updated_at,
            .metadata_json = write.metadata_json,
        };
    }

    pub fn deinit(self: *JsonGraphWrite, alloc: Allocator) void {
        alloc.free(self.source_b64);
        alloc.free(self.target_b64);
        self.* = undefined;
    }
};

pub const JsonDocumentEnrichmentWrite = struct {
    key_b64: []u8,
    value_b64: []u8,
    target_index_names: [][]const u8,

    pub fn init(alloc: Allocator, write: db_mod.types.EnrichmentDocumentWrite) !JsonDocumentEnrichmentWrite {
        const target_index_names = try alloc.alloc([]const u8, write.target_index_names.len);
        errdefer alloc.free(target_index_names);
        for (write.target_index_names, 0..) |name, i| target_index_names[i] = name;
        return .{
            .key_b64 = try dupBase64(alloc, write.key),
            .value_b64 = try dupBase64(alloc, write.value),
            .target_index_names = target_index_names,
        };
    }

    pub fn deinit(self: *JsonDocumentEnrichmentWrite, alloc: Allocator) void {
        alloc.free(self.key_b64);
        alloc.free(self.value_b64);
        if (self.target_index_names.len > 0) alloc.free(self.target_index_names);
        self.* = undefined;
    }
};

pub const JsonExtractEnrichmentsResult = struct {
    dense_embeddings: []JsonDenseEnrichmentWrite,
    sparse_embeddings: []JsonSparseEnrichmentWrite,
    graph_writes: []JsonGraphWrite,

    pub fn deinit(self: *JsonExtractEnrichmentsResult, alloc: Allocator) void {
        for (self.dense_embeddings) |*item| item.deinit(alloc);
        if (self.dense_embeddings.len > 0) alloc.free(self.dense_embeddings);
        for (self.sparse_embeddings) |*item| item.deinit(alloc);
        if (self.sparse_embeddings.len > 0) alloc.free(self.sparse_embeddings);
        for (self.graph_writes) |*item| item.deinit(alloc);
        if (self.graph_writes.len > 0) alloc.free(self.graph_writes);
        self.* = undefined;
    }
};

pub const JsonComputeEnrichmentsResult = struct {
    artifact_writes: []JsonArtifactWrite,
    documents: []JsonDocumentEnrichmentWrite,
    dense_embeddings: []JsonDenseEnrichmentWrite,
    failed_keys_b64: [][]u8,

    pub fn deinit(self: *JsonComputeEnrichmentsResult, alloc: Allocator) void {
        for (self.artifact_writes) |*item| item.deinit(alloc);
        if (self.artifact_writes.len > 0) alloc.free(self.artifact_writes);
        for (self.documents) |*item| item.deinit(alloc);
        if (self.documents.len > 0) alloc.free(self.documents);
        for (self.dense_embeddings) |*item| item.deinit(alloc);
        if (self.dense_embeddings.len > 0) alloc.free(self.dense_embeddings);
        for (self.failed_keys_b64) |item| alloc.free(item);
        if (self.failed_keys_b64.len > 0) alloc.free(self.failed_keys_b64);
        self.* = undefined;
    }
};

pub fn buildJsonExtractEnrichmentsResult(
    alloc: Allocator,
    result: db_mod.types.ExtractEnrichmentsResult,
) !JsonExtractEnrichmentsResult {
    var dense_embeddings = try alloc.alloc(JsonDenseEnrichmentWrite, result.dense_embeddings.len);
    var dense_initialized: usize = 0;
    errdefer {
        for (dense_embeddings[0..dense_initialized]) |*item| item.deinit(alloc);
        alloc.free(dense_embeddings);
    }
    for (result.dense_embeddings, 0..) |item, i| {
        dense_embeddings[i] = try JsonDenseEnrichmentWrite.init(alloc, item);
        dense_initialized += 1;
    }

    var sparse_embeddings = try alloc.alloc(JsonSparseEnrichmentWrite, result.sparse_embeddings.len);
    var sparse_initialized: usize = 0;
    errdefer {
        for (sparse_embeddings[0..sparse_initialized]) |*item| item.deinit(alloc);
        alloc.free(sparse_embeddings);
    }
    for (result.sparse_embeddings, 0..) |item, i| {
        sparse_embeddings[i] = try JsonSparseEnrichmentWrite.init(alloc, item);
        sparse_initialized += 1;
    }

    var graph_writes = try alloc.alloc(JsonGraphWrite, result.graph_writes.len);
    var graph_initialized: usize = 0;
    errdefer {
        for (graph_writes[0..graph_initialized]) |*item| item.deinit(alloc);
        alloc.free(graph_writes);
    }
    for (result.graph_writes, 0..) |item, i| {
        graph_writes[i] = try JsonGraphWrite.init(alloc, item);
        graph_initialized += 1;
    }

    return .{
        .dense_embeddings = dense_embeddings,
        .sparse_embeddings = sparse_embeddings,
        .graph_writes = graph_writes,
    };
}

pub fn buildJsonComputeEnrichmentsResult(
    alloc: Allocator,
    result: db_mod.types.ComputeEnrichmentsResult,
) !JsonComputeEnrichmentsResult {
    var artifact_writes = try alloc.alloc(JsonArtifactWrite, result.artifact_writes.len);
    var artifact_initialized: usize = 0;
    errdefer {
        for (artifact_writes[0..artifact_initialized]) |*item| item.deinit(alloc);
        alloc.free(artifact_writes);
    }
    for (result.artifact_writes, 0..) |item, i| {
        artifact_writes[i] = try JsonArtifactWrite.init(alloc, item);
        artifact_initialized += 1;
    }

    var documents = try alloc.alloc(JsonDocumentEnrichmentWrite, result.documents.len);
    var documents_initialized: usize = 0;
    errdefer {
        for (documents[0..documents_initialized]) |*item| item.deinit(alloc);
        alloc.free(documents);
    }
    for (result.documents, 0..) |item, i| {
        documents[i] = try JsonDocumentEnrichmentWrite.init(alloc, item);
        documents_initialized += 1;
    }

    var dense_embeddings = try alloc.alloc(JsonDenseEnrichmentWrite, result.dense_embeddings.len);
    var dense_initialized: usize = 0;
    errdefer {
        for (dense_embeddings[0..dense_initialized]) |*item| item.deinit(alloc);
        alloc.free(dense_embeddings);
    }
    for (result.dense_embeddings, 0..) |item, i| {
        dense_embeddings[i] = try JsonDenseEnrichmentWrite.init(alloc, item);
        dense_initialized += 1;
    }

    var failed_keys_b64 = try alloc.alloc([]u8, result.failed_keys.len);
    var failed_initialized: usize = 0;
    errdefer {
        for (failed_keys_b64[0..failed_initialized]) |item| alloc.free(item);
        alloc.free(failed_keys_b64);
    }
    for (result.failed_keys, 0..) |item, i| {
        failed_keys_b64[i] = try dupBase64(alloc, item);
        failed_initialized += 1;
    }

    return .{
        .artifact_writes = artifact_writes,
        .documents = documents,
        .dense_embeddings = dense_embeddings,
        .failed_keys_b64 = failed_keys_b64,
    };
}

pub fn freeOwnedBatchWrites(alloc: Allocator, writes: []db_mod.types.BatchWrite) void {
    for (writes) |write| {
        alloc.free(@constCast(write.key));
        alloc.free(@constCast(write.value));
    }
    if (writes.len > 0) alloc.free(writes);
}

pub fn decodeBatchWritesRequest(alloc: Allocator, request_json: []const u8) ![]db_mod.types.BatchWrite {
    const Request = struct {
        writes: []const struct {
            key_b64: []const u8,
            value_b64: []const u8,
        },
    };

    var parsed = try record_reader.parseFromSlice(Request, alloc, request_json, .{});
    defer parsed.deinit();

    const writes = try alloc.alloc(db_mod.types.BatchWrite, parsed.value.writes.len);
    var initialized: usize = 0;
    errdefer {
        for (writes[0..initialized]) |write| {
            alloc.free(@constCast(write.key));
            alloc.free(@constCast(write.value));
        }
        alloc.free(writes);
    }

    for (parsed.value.writes, 0..) |write, i| {
        writes[i] = .{
            .key = try decodeBase64Alloc(alloc, write.key_b64),
            .value = try decodeBase64Alloc(alloc, write.value_b64),
        };
        initialized += 1;
    }

    return writes;
}

pub const JsonEdge = struct {
    edge_id_b64: ?[]u8 = null,
    owner_document_b64: ?[]u8 = null,
    source_b64: []u8,
    target_b64: []u8,
    edge_type: []const u8,
    weight: f64,
    created_at: u64,
    updated_at: u64,
    metadata_json: []const u8,

    pub fn init(alloc: Allocator, edge: db_mod.types.GraphEdge) !JsonEdge {
        const source = try dupBase64(alloc, edge.source);
        errdefer alloc.free(source);
        const target = try dupBase64(alloc, edge.target);
        errdefer alloc.free(target);
        const id = if (edge.edge_id.len > 0) try dupBase64(alloc, edge.edge_id) else null;
        errdefer if (id) |value| alloc.free(value);
        const owner = if (edge.owner_document.len > 0) try dupBase64(alloc, edge.owner_document) else null;
        return .{
            .source_b64 = source,
            .target_b64 = target,
            .edge_id_b64 = id,
            .owner_document_b64 = owner,
            .edge_type = edge.edge_type,
            .weight = edge.weight,
            .created_at = edge.created_at,
            .updated_at = edge.updated_at,
            .metadata_json = edge.metadata,
        };
    }

    pub fn deinit(self: *JsonEdge, alloc: Allocator) void {
        alloc.free(self.source_b64);
        alloc.free(self.target_b64);
        if (self.edge_id_b64) |value| alloc.free(value);
        if (self.owner_document_b64) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub const JsonTraversalResult = struct {
    key_b64: []u8,
    depth: u32,
    total_weight: f64,
    path_b64: ?[][]u8 = null,
    path_edges: []JsonPathEdge = &.{},

    pub fn init(alloc: Allocator, item: db_mod.types.GraphTraversalResult) !JsonTraversalResult {
        var path_b64: ?[][]u8 = null;
        if (item.path) |path| {
            var encoded = try alloc.alloc([]u8, path.len);
            errdefer alloc.free(encoded);
            var count: usize = 0;
            errdefer {
                for (encoded[0..count]) |entry| alloc.free(entry);
            }
            for (path, 0..) |entry, i| {
                encoded[i] = try dupBase64(alloc, entry);
                count += 1;
            }
            path_b64 = encoded;
        }
        errdefer if (path_b64) |items| {
            for (items) |key| alloc.free(key);
            alloc.free(items);
        };
        const path_edges = try jsonPathEdgesAlloc(alloc, item.path_edges orelse &.{});
        errdefer freeJsonPathEdges(alloc, path_edges);
        return .{
            .key_b64 = try dupBase64(alloc, item.key),
            .depth = item.depth,
            .total_weight = item.total_weight,
            .path_b64 = path_b64,
            .path_edges = path_edges,
        };
    }

    pub fn deinit(self: *JsonTraversalResult, alloc: Allocator) void {
        alloc.free(self.key_b64);
        if (self.path_b64) |items| {
            for (items) |entry| alloc.free(entry);
            alloc.free(items);
        }
        freeJsonPathEdges(alloc, self.path_edges);
        self.* = undefined;
    }
};

pub const JsonPathEdge = struct {
    source_b64: []u8,
    target_b64: []u8,
    edge_id_b64: ?[]u8 = null,
    owner_document_b64: ?[]u8 = null,
    edge_type: []const u8,
    weight: f64,
    metadata_json: []const u8,
    traversal_direction: ?u8 = null,

    pub fn init(alloc: Allocator, edge: anytype) !JsonPathEdge {
        const source = try dupBase64(alloc, edge.source);
        errdefer alloc.free(source);
        const target = try dupBase64(alloc, edge.target);
        errdefer alloc.free(target);
        const id = if (edge.edge_id.len > 0) try dupBase64(alloc, edge.edge_id) else null;
        errdefer if (id) |value| alloc.free(value);
        const owner = if (edge.owner_document.len > 0) try dupBase64(alloc, edge.owner_document) else null;
        return .{
            .source_b64 = source,
            .target_b64 = target,
            .edge_id_b64 = id,
            .owner_document_b64 = owner,
            .edge_type = edge.edge_type,
            .weight = edge.weight,
            .metadata_json = edge.metadata,
            .traversal_direction = if (edge.traversal_direction) |direction| switch (direction) {
                .out => 0,
                .in => 1,
                .both => 2,
            } else null,
        };
    }

    pub fn deinit(self: *JsonPathEdge, alloc: Allocator) void {
        alloc.free(self.source_b64);
        alloc.free(self.target_b64);
        if (self.edge_id_b64) |value| alloc.free(value);
        if (self.owner_document_b64) |value| alloc.free(value);
        self.* = undefined;
    }
};

pub fn jsonPathEdgesAlloc(alloc: Allocator, edges: anytype) ![]JsonPathEdge {
    const result = try alloc.alloc(JsonPathEdge, edges.len);
    var count: usize = 0;
    errdefer {
        for (result[0..count]) |*edge| edge.deinit(alloc);
        alloc.free(result);
    }
    for (edges, 0..) |edge, i| {
        result[i] = try JsonPathEdge.init(alloc, edge);
        count += 1;
    }
    return result;
}

pub fn freeJsonPathEdges(alloc: Allocator, edges: []JsonPathEdge) void {
    for (edges) |*edge| edge.deinit(alloc);
    alloc.free(edges);
}

pub const JsonPath = struct {
    nodes_b64: [][]u8,
    edges: []JsonPathEdge,
    total_weight: f64,
    length: u32,

    pub fn init(alloc: Allocator, path: db_mod.types.GraphPath) !JsonPath {
        var nodes = try alloc.alloc([]u8, path.nodes.len);
        errdefer alloc.free(nodes);
        var node_count: usize = 0;
        errdefer {
            for (nodes[0..node_count]) |entry| alloc.free(entry);
        }
        for (path.nodes, 0..) |node, i| {
            nodes[i] = try dupBase64(alloc, node);
            node_count += 1;
        }

        var edges = try alloc.alloc(JsonPathEdge, path.edges.len);
        errdefer alloc.free(edges);
        var edge_count: usize = 0;
        errdefer {
            for (edges[0..edge_count]) |*entry| entry.deinit(alloc);
        }
        for (path.edges, 0..) |edge, i| {
            edges[i] = try JsonPathEdge.init(alloc, edge);
            edge_count += 1;
        }

        return .{
            .nodes_b64 = nodes,
            .edges = edges,
            .total_weight = path.total_weight,
            .length = path.length,
        };
    }

    pub fn deinit(self: *JsonPath, alloc: Allocator) void {
        for (self.nodes_b64) |entry| alloc.free(entry);
        if (self.nodes_b64.len > 0) alloc.free(self.nodes_b64);
        for (self.edges) |*entry| entry.deinit(alloc);
        if (self.edges.len > 0) alloc.free(self.edges);
        self.* = undefined;
    }
};

pub const JsonPatternBinding = struct {
    alias: []u8,
    key_b64: []u8,
    depth: u32,

    pub fn init(alloc: Allocator, binding: graph_pattern_mod.PatternBinding) !JsonPatternBinding {
        return .{
            .alias = try alloc.dupe(u8, binding.alias),
            .key_b64 = try dupBase64(alloc, binding.key),
            .depth = binding.depth,
        };
    }

    pub fn deinit(self: *JsonPatternBinding, alloc: Allocator) void {
        alloc.free(self.alias);
        alloc.free(self.key_b64);
        self.* = undefined;
    }
};

pub const JsonPatternMatch = struct {
    bindings: []JsonPatternBinding,
    path: []JsonPathEdge,

    pub fn init(alloc: Allocator, match: graph_pattern_mod.PatternMatch) !JsonPatternMatch {
        var bindings = try alloc.alloc(JsonPatternBinding, match.bindings.len);
        errdefer alloc.free(bindings);
        var binding_count: usize = 0;
        errdefer {
            for (bindings[0..binding_count]) |*binding| binding.deinit(alloc);
        }
        for (match.bindings, 0..) |binding, i| {
            bindings[i] = try JsonPatternBinding.init(alloc, binding);
            binding_count += 1;
        }

        var path = try alloc.alloc(JsonPathEdge, match.path.len);
        errdefer alloc.free(path);
        var path_count: usize = 0;
        errdefer {
            for (path[0..path_count]) |*entry| entry.deinit(alloc);
        }
        for (match.path, 0..) |edge, i| {
            path[i] = try JsonPathEdge.init(alloc, edge);
            path_count += 1;
        }

        return .{
            .bindings = bindings,
            .path = path,
        };
    }

    pub fn deinit(self: *JsonPatternMatch, alloc: Allocator) void {
        for (self.bindings) |*binding| binding.deinit(alloc);
        if (self.bindings.len > 0) alloc.free(self.bindings);
        for (self.path) |*entry| entry.deinit(alloc);
        if (self.path.len > 0) alloc.free(self.path);
        self.* = undefined;
    }
};

pub const JsonGraphNode = struct {
    key_b64: []u8,
    depth: u32,
    distance: f64,
    path_b64: ?[][]u8 = null,
    path_edges: []JsonPathEdge = &.{},

    pub fn init(alloc: Allocator, node: graph_query_mod.GraphResultNode) !JsonGraphNode {
        var path_b64: ?[][]u8 = null;
        if (node.path) |path| {
            var encoded = try alloc.alloc([]u8, path.len);
            errdefer alloc.free(encoded);
            var count: usize = 0;
            errdefer {
                for (encoded[0..count]) |entry| alloc.free(entry);
            }
            for (path, 0..) |entry, i| {
                encoded[i] = try dupBase64(alloc, entry);
                count += 1;
            }
            path_b64 = encoded;
        }

        errdefer if (path_b64) |items| {
            for (items) |item| alloc.free(item);
            alloc.free(items);
        };
        const path_edges = try jsonPathEdgesAlloc(alloc, node.path_edges orelse &.{});
        errdefer freeJsonPathEdges(alloc, path_edges);

        return .{
            .key_b64 = try dupBase64(alloc, node.key),
            .depth = node.depth,
            .distance = node.distance,
            .path_b64 = path_b64,
            .path_edges = path_edges,
        };
    }

    pub fn deinit(self: *JsonGraphNode, alloc: Allocator) void {
        alloc.free(self.key_b64);
        if (self.path_b64) |items| {
            for (items) |entry| alloc.free(entry);
            alloc.free(items);
        }
        for (self.path_edges) |*edge| edge.deinit(alloc);
        if (self.path_edges.len > 0) alloc.free(self.path_edges);
        self.* = undefined;
    }
};

pub fn antfly_db_open(path: ?[*:0]const u8, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_open), .{ .name = "antfly_db_open" }), .{ path, out_handle });
    capi.clearLastError();
    const out = out_handle orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = null;
    const path_slice = cStringSpan(path) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    const handle = openDefaultDirectoryHandle(path_slice) catch |err| return capi.mapError(err);
    out.* = publishHandle(handle) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn openDefaultDirectoryHandle(path: []const u8) !*Handle {
    @import("io_lifetime.zig").acquire();
    errdefer @import("io_lifetime.zig").release();
    const alloc = std.heap.c_allocator;
    var db = try db_mod.DB.open(alloc, path, .{ .identity_namespace = .{ .table_id = 1, .shard_id = 1, .range_id = 1 }, .prefer_existing_identity_namespace = true, .online_source_authority = .native });
    var handle_owns_db = false;
    errdefer if (!handle_owns_db) db.close();
    const handle = alloc.create(Handle) catch return error.OutOfMemory;
    errdefer if (!handle_owns_db) alloc.destroy(handle);
    handle.* = .{
        .alloc = alloc,
        .io_lifetime_lease = true,
        .embedded_native_providers = true,
        .db = db,
        .embedded_path = try alloc.dupe(u8, path),
    };
    handle_owns_db = true;
    errdefer {
        handle.io_lifetime_lease = false; // the outer error path releases it
        handle.lease_snapshot = true;
        handles.closeHandle(handle);
    }
    try activateDirectoryHandle(handle);
    return handle;
}

pub fn antfly_db_close(handle_ptr: ?*anyopaque) callconv(.c) void {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_close), .{ .name = "antfly_db_close" }), .{handle_ptr});
    // Stale ids and concurrent or repeated closes are no-ops.
    removeOutcomeMarkerBeforeClose(handle_ptr);
    closeHandleId(handle_ptr);
}

/// A clean close no longer needs its writer's marker: no receipt was issued
/// for it (those writers are retired and keep theirs until forgotten). Best
/// effort; a leftover marker is a few bytes and harmless.
fn removeOutcomeMarkerBeforeClose(handle_ptr: ?*anyopaque) void {
    const entry = HandleEntry.capture(handle_ptr) orelse return;
    const wrote = entry.handle.parent_id == null and entry.lock_handle.outcome_writer.hasCloseCleanup();
    entry.release();
    if (!wrote) return;
    const guard = enterHandle(handle_ptr, .write) orelse return;
    defer guard.leave();
    if (guard.entry_error != null) return;
    var cleanup = guard.lock_handle.outcome_writer.takeCloseCleanup() orelse return;
    defer cleanup.deinit();
    if (cleanup.root) guard.handle.database().deleteOutcomeMarker(cleanup.writer) catch |err|
        std.log.debug("outcome receipt marker left at close: {s}", .{@errorName(err)});
    // Named SQL tables keep their markers in their own databases.
    for (cleanup.tables) |name| {
        const database = @import("tables.zig").get(guard.handle, name) catch continue;
        database.deleteOutcomeMarker(cleanup.writer) catch |err|
            std.log.debug("outcome receipt marker left at close: {s}", .{@errorName(err)});
    }
}

/// Threading contract of this library, like sqlite3_threadsafe(). Always
/// ANTFLY_THREADING_SERIALIZED: every handle may be used from any thread,
/// concurrently. See zig/CAPI.md "Thread Safety".
pub fn antfly_threading_mode() callconv(.c) u32 {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_threading_mode), .{ .name = "antfly_threading_mode" }), .{});
    return capi.threading_serialized;
}

pub fn antfly_abi_version() callconv(.c) u32 {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_abi_version), .{ .name = "antfly_abi_version" }), .{});
    return abi_version;
}

pub fn antfly_open_options_size() callconv(.c) u32 {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_open_options_size), .{ .name = "antfly_open_options_size" }), .{});
    return @intCast(@sizeOf(capi.OpenOptions));
}

/// Track this call's exported writes with the handle's outcome-receipt writer.
fn beginOutcomeReceipts(lock_handle: *Handle) @import("outcome_receipts.zig").Scope {
    const receipts = @import("outcome_receipts.zig");
    // Directory handles may hold an unpublished durable WAL record until they
    // reopen; Lite connections flag and reconcile an uncertain runtime.
    lock_handle.outcome_writer.pending_until_close = lock_handle.lite_connection == null;
    return receipts.begin(&lock_handle.outcome_writer);
}

/// Receipt of this thread's most recent ANTFLY_OUTCOME_UNKNOWN from an
/// autocommit SQL write or a batch export. The caller owns the buffer.
/// ANTFLY_NOT_FOUND when that call issued no receipt.
pub fn antfly_last_error_outcome_receipt(out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_last_error_outcome_receipt), .{ .name = "antfly_last_error_outcome_receipt" }), .{out_buf});
    const out = out_buf orelse return .invalid_argument;
    out.* = .{};
    const receipts = @import("outcome_receipts.zig");
    const receipt = receipts.lastReceipt() orelse return .not_found;
    var buf: [receipts.max_text_len]u8 = undefined;
    out.* = dupBytes(receipts.format(receipt, &buf)) catch return .internal;
    return .ok;
}

/// `antfly_db_batch_json` that also returns the outcome receipt in the same
/// call. For bindings whose consecutive native calls may run on different
/// threads (the thread-local receipt would be out of reach). `receipt_out` is
/// filled only on ANTFLY_OUTCOME_UNKNOWN with a receipt; the caller frees it.
pub fn antfly_db_batch_json_with_receipt(handle_ptr: ?*anyopaque, request_json: capi.Slice, out_buf: *capi.Buffer, receipt_out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_batch_json_with_receipt), .{ .name = "antfly_db_batch_json_with_receipt" }), .{ handle_ptr, request_json, out_buf, receipt_out });
    if (receipt_out) |out| out.* = .{};
    const code = antfly_db_batch_json(handle_ptr, request_json, out_buf);
    copyLastReceipt(code, receipt_out);
    return code;
}

/// The same-call receipt for the `*_with_receipt` exports.
fn copyLastReceipt(code: capi.ErrorCode, receipt_out: ?*capi.Buffer) void {
    if (code != .outcome_unknown) return;
    const out = receipt_out orelse return;
    const receipts = @import("outcome_receipts.zig");
    if (receipts.lastReceipt()) |receipt| {
        var buf: [receipts.max_text_len]u8 = undefined;
        out.* = dupBytes(receipts.format(receipt, &buf)) catch .{};
    }
}

pub const ANTFLY_OUTCOME_RECEIPT_APPLIED: u8 = 1;
pub const ANTFLY_OUTCOME_RECEIPT_NOT_APPLIED: u8 = 2;

/// Resolves a receipt from `antfly_last_error_outcome_receipt` on any handle
/// for the same database. ANTFLY_STALLED while the uncertain commit is not yet
/// reconciled: reopen the database (directory handles) or retry (Lite).
pub fn antfly_db_outcome_receipt_status(handle_ptr: ?*anyopaque, receipt: capi.Slice, out_status: ?*u8) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_outcome_receipt_status), .{ .name = "antfly_db_outcome_receipt_status" }), .{ handle_ptr, receipt, out_status });
    capi.clearLastError();
    const out = out_status orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = 0;
    const receipts = @import("outcome_receipts.zig");
    const parsed = receipts.parse(receipt.bytes()) catch return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": malformed outcome receipt");
    const marker = parsed.marker;
    if (receipts.isPending(marker.writer))
        return capi.recordError(.stalled, @src().fn_name ++ ": the uncertain commit is not reconciled until the issuing handle is closed and the database reopened");
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    const root = receiptRoot(guard);
    // Entering refreshes a Lite runtime; one still uncertain is not settled.
    if (guard.lock_handle.lite_connection != null) if (root.owned_lite_backend) |backend| if (backend.native_docstore != null) {
        if (@import("lite_connection.zig").Owner.needsOutcomeReconciliation(root))
            return capi.recordError(.stalled, @src().fn_name ++ ": the uncertain commit is not reconciled yet; retry");
    };
    const database = receiptDatabase(root, &parsed) catch |err| return capi.mapErrorContext(err, if (err == error.TableNotFound) @src().fn_name ++ ": the receipt's table was dropped or replaced; its outcome cannot be determined here" else @src().fn_name);
    const persisted = database.readOutcomeMarker(marker.writer) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    const disposition = @import("../storage/db/apply_receipts.zig").outcomeDisposition(persisted, marker.sequence) catch
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": the receipt does not match this database");
    out.* = switch (disposition) {
        .applied => ANTFLY_OUTCOME_RECEIPT_APPLIED,
        .not_applied => ANTFLY_OUTCOME_RECEIPT_NOT_APPLIED,
    };
    return .ok;
}

/// The database handle a receipt resolves against, whichever handle the
/// caller used: a table handle's parent (on Lite, the refreshed root runtime),
/// never the table handle itself, whose own catalog is not a root catalog.
fn receiptRoot(guard: HandleGuard) *Handle {
    if (guard.handle.parent_id != null) if (guard.handle.parent_handle) |parent| return parent;
    return guard.handle;
}

/// The database that holds a receipt's marker: the root database, or the
/// named table the write committed to. A table that has since been dropped,
/// or dropped and recreated under the same name, cannot answer for the
/// receipt: report it missing rather than "not applied".
fn receiptDatabase(root: *Handle, receipt: *const @import("outcome_receipts.zig").Receipt) !*db_mod.DB {
    const ref = receipt.table() orelse return &root.db;
    const database = @import("tables.zig").get(root, ref.name) catch |err|
        return if (err == error.UndefinedTable) error.TableNotFound else err;
    if (database.core.identity_namespace.table_id != ref.id) return error.TableNotFound;
    return database;
}

/// Removes a resolved receipt's durable marker. Idempotent.
pub fn antfly_db_outcome_receipt_forget(handle_ptr: ?*anyopaque, receipt: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_outcome_receipt_forget), .{ .name = "antfly_db_outcome_receipt_forget" }), .{ handle_ptr, receipt });
    capi.clearLastError();
    const receipts = @import("outcome_receipts.zig");
    const parsed = receipts.parse(receipt.bytes()) catch return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": malformed outcome receipt");
    const marker = parsed.marker;
    if (receipts.isPending(marker.writer))
        return capi.recordError(.stalled, @src().fn_name ++ ": the uncertain commit is not reconciled yet");
    const guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    const database = receiptDatabase(receiptRoot(guard), &parsed) catch |err| return capi.mapErrorContext(err, if (err == error.TableNotFound) @src().fn_name ++ ": the receipt's table was dropped or replaced; its outcome cannot be determined here" else @src().fn_name);
    database.deleteOutcomeMarker(marker.writer) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

/// Detail for the latest ErrorCode call on this thread; copy immediately.
pub fn antfly_last_error_detail() callconv(.c) [*:0]const u8 {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_last_error_detail), .{ .name = "antfly_last_error_detail" }), .{});
    return capi.lastErrorDetail();
}

pub fn antfly_last_error_code() callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_last_error_code), .{ .name = "antfly_last_error_code" }), .{});
    return capi.lastErrorCode();
}

pub fn antfly_error_code_name(code: c_int) callconv(.c) [*:0]const u8 {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_error_code_name), .{ .name = "antfly_error_code_name" }), .{code});
    return capi.errorCodeName(code);
}

pub fn antfly_error_code_description(code: c_int) callconv(.c) [*:0]const u8 {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_error_code_description), .{ .name = "antfly_error_code_description" }), .{code});
    return capi.errorCodeDescription(code);
}

pub fn antfly_open_options_init(options: ?*capi.OpenOptions) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_open_options_init), .{ .name = "antfly_open_options_init" }), .{options});
    capi.clearLastError();
    const opts = options orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": options pointer must not be null");
    opts.* = .{};
    return .ok;
}

test "capi managed inference connections apply private gateway headers to Lite embeddings" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const a = std.testing.allocator;
    const httpx = @import("httpx");
    const Check = struct {
        fn serve(server: *httpx.TestServer) !void {
            try server.handleOne();
            try server.handleOne();
        }

        fn request(req: httpx.testing_mod.RequestInfo) !void {
            try std.testing.expectEqualStrings("Bearer embedded-fixture", req.header("Authorization") orelse return error.MissingFixtureAuthorization);
            try std.testing.expectEqualStrings("embedded-index", req.header("X-Billing-Team") orelse return error.MissingFixtureAttribution);
        }
    };
    const routes: []const httpx.testing_mod.Route = &.{.{
        .method = .POST,
        .path = "/v1/embeddings",
        .assert_request = Check.request,
        .respond = .{ .body = "{\"data\":[{\"index\":0,\"embedding\":[0.25,0.5]}]}" },
    }};
    var server = try httpx.TestServer.start(a, std.testing.io, routes);
    defer server.deinit();
    var serving = try std.testing.io.concurrent(Check.serve, .{&server});
    defer serving.cancel(std.testing.io) catch {};
    var directory = try TestDirectory.init("managed-inference-gateway");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    const connections = try std.fmt.allocPrint(a,
        \\{{"gateway":{{"kind":"inference","capabilities":["models.embed"],"inference":{{"provider":"openai","url":"{s}/v1","api_key":"embedded-fixture","allow_private_ips":true,"attribution":{{"header":"X-Billing-Team","workloads":{{"index_embed/default":"embedded-index"}}}}}}}}}}
    , .{server.baseUrl()});
    defer a.free(connections);
    var options: capi.OpenOptions = .{
        .storage_kind = capi.storage_kind_lite,
        .flags = capi.open_flag_no_sync,
        .inference_connections_json = capi.Slice.fromSlice(connections),
    };
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &id));
    defer antfly_db_close(id);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(
        \\{"name":"semantic","kind":"dense_vector","config_json":{"type":"embeddings","field":"body","dimension":2,"embedder":{"provider":"openai","model":"connections/gateway/models/text-embedding-3-small"}}}
    )));
    {
        const guard = enterHandle(id, .write) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        const embedder = guard.handle.database().resolution_embedder orelse return error.TestUnexpectedResult;
        const vector = try embedder.embedDense(a, "semantic", "embedded sample", 2);
        defer a.free(vector);
        try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.5 }, vector);
    }
    antfly_db_close(id);
    id = null;
    options.open_mode = capi.open_mode_readonly;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(path, &options, &id));
    const guard = enterHandle(id, .read) orelse return error.TestUnexpectedResult;
    defer guard.leave();
    const embedder = guard.handle.database().resolution_embedder orelse return error.TestUnexpectedResult;
    const vector = try embedder.embedDense(a, "semantic", "read-only sample", 2);
    defer a.free(vector);
    try std.testing.expectEqualSlices(f32, &.{ 0.25, 0.5 }, vector);
    try serving.await(std.testing.io);
}

test "capi managed inference connections preserve the open options ABI layout" {
    const legacy_reserved_bytes = 6 * @sizeOf(u64);
    try std.testing.expectEqual(@offsetOf(capi.OpenOptions, "reserved") + legacy_reserved_bytes, @offsetOf(capi.OpenOptions, "models_dir"));
    const payload = "{\"provider\":{\"kind\":\"inference\",\"inference\":{\"provider\":\"openai\"}}}";
    var options: capi.OpenOptions = .{ .inference_connections_json = capi.Slice.fromSlice(payload) };
    var resolved = try resolveOpenOptions(&options);
    try std.testing.expectEqualStrings(payload, resolved.inference_connections_json);
    try std.testing.expect(resolved.inference.remote_provider_configured);

    options.abi_size = @offsetOf(capi.OpenOptions, "inference_connections_json");
    resolved = try resolveOpenOptions(&options);
    try std.testing.expectEqualStrings("", resolved.inference_connections_json);
    try std.testing.expect(!resolved.inference.remote_provider_configured);
}

pub const open_known_flags = capi.open_flag_no_sync |
    capi.open_flag_ttl_cleanup |
    capi.open_flag_remote_provider_configured |
    capi.open_flag_local_runtime_configured |
    capi.open_flag_generated_enrichment_replay;

pub const StorageKind = enum {
    directory,
    lite,
};

pub const LiteResolvedOpenOptions = struct {
    // The provider is borrowed for initial admission only. Runtime generations
    // authenticate their own descriptors using the owner's mounted file key.
    file_key_provider: ?lite_backend.native.FileKeyProvider = null,
    file_keyring_path: ?[]const u8 = null,
    directory_keys: ?@import("directory_keys.zig").Options = null,
    mounted_file_key: ?*const lite_backend.native.FileKey = null,
    redo_recovery_base: ?lite_backend.native.RedoRecoveryCursor = null,
    storage_kind: StorageKind = .lite,
    open_mode: db_mod.OpenOptions.OpenMode = .writer,
    profile: lite_backend.Profile = .native,
    map_size: ?usize = null,
    no_sync: bool = false,
    /// See `storage/lite/docstore.zig`'s `Store.ride_along_idle_ns` doc
    /// comment. Threaded through for tests of the idle-flush barrier
    /// itself; never meant to tune write-amplification numbers.
    ride_along_idle_ns: ?u64 = null,
    ttl_cleanup: ?db_mod.ttl_runtime.Config = null,
    inference: lite_backend.InferenceOpenOptions = .{},
    inference_connections_json: []const u8 = "",
    generated_enrichment_replay: bool = false,
    busy_timeout_ms: u64 = 0,
    /// Internal: the connection boundary owns the cross-process path lease.
    externally_locked: bool = false,
    artifact_reader_fence: bool = false,
    reader_coordinator: ?*lite_backend.native.ReaderCoordinator = null,
    /// Borrowed only during open, under the connection's publication fence.
    allocator_verification_owner: ?*lite_backend.native.NativeFile = null,
    /// Exclusive temporary verifier; consumes its cache before DB.open.
    allocator_state_donor: ?*lite_backend.native.NativeFile = null,
    /// See `docstore.Store.CreateOptions.use_redo_log`'s own doc comment.
    /// Meaningless on `open` (only `create` reaches it).
    use_redo_log: ?bool = null,
    /// `null` keeps the existing default (`reclamation.Options.page_reuse
    /// = true`). Combines with `use_redo_log = true` without restriction
    /// (see `use_redo_log`'s own doc comment). Meaningless on `open`
    /// (only `create` reaches it).
    page_reuse: ?bool = null,
};

pub fn optionFieldType(comptime Options: type, comptime field_name: []const u8) type {
    return @TypeOf(@field(@as(Options, .{}), field_name));
}

pub fn optionHasField(comptime Options: type, comptime field_name: []const u8) bool {
    inline for (comptime std.meta.fieldNames(Options)) |reflected_name| {
        if (std.mem.eql(u8, reflected_name, field_name)) return true;
    }
    return false;
}

pub fn optionFieldPresent(comptime Options: type, abi_size: u32, comptime field_name: []const u8) bool {
    const Field = optionFieldType(Options, field_name);
    const offset = @offsetOf(Options, field_name);
    return abi_size >= offset + @sizeOf(Field);
}

pub fn readOptionField(
    comptime Options: type,
    options: *const Options,
    abi_size: u32,
    comptime field_name: []const u8,
) ?optionFieldType(Options, field_name) {
    const Field = optionFieldType(Options, field_name);
    const offset = @offsetOf(Options, field_name);
    if (abi_size < offset + @sizeOf(Field)) return null;
    const raw: [*]const u8 = @ptrCast(options);
    return std.mem.bytesAsValue(Field, raw[offset..][0..@sizeOf(Field)]).*;
}

pub fn validateOpenOptionsReserved(comptime Options: type, options: *const Options, abi_size: u32) !void {
    if (comptime optionHasField(Options, "reserved0")) {
        if (optionFieldPresent(Options, abi_size, "reserved0")) {
            if (readOptionField(Options, options, abi_size, "reserved0").? != 0) return error.InvalidArgument;
        }
    }
    if (comptime !optionHasField(Options, "reserved")) {
        return;
    }
    const reserved_offset = @offsetOf(Options, "reserved");
    if (abi_size <= reserved_offset) return;
    const available = @min(@as(usize, abi_size) - reserved_offset, @sizeOf(optionFieldType(Options, "reserved")));
    if (available % @sizeOf(u64) != 0) return error.InvalidArgument;
    const raw: [*]const u8 = @ptrCast(options);
    var offset: usize = reserved_offset;
    var remaining = available;
    while (remaining >= @sizeOf(u64)) : ({
        offset += @sizeOf(u64);
        remaining -= @sizeOf(u64);
    }) {
        const word = std.mem.bytesAsValue(u64, raw[offset..][0..@sizeOf(u64)]).*;
        if (word != 0) return error.InvalidArgument;
    }
}

pub fn openModeFromU32(value: u32) !db_mod.OpenOptions.OpenMode {
    return switch (value) {
        0 => .writer,
        1 => .query_readonly,
        2 => .status_only,
        else => return error.InvalidArgument,
    };
}

pub fn profileFromU32(value: u32) !lite_backend.Profile {
    return switch (value) {
        0 => .native,
        1 => .hosted,
        else => return error.InvalidArgument,
    };
}

pub fn validateResolvedOpenOptions(resolved: LiteResolvedOpenOptions) !void {
    if (resolved.profile == .hosted and resolved.ttl_cleanup != null) {
        return error.InvalidArgument;
    }
    if (resolved.profile == .hosted and resolved.generated_enrichment_replay) {
        return error.InvalidArgument;
    }
}

pub fn resolveOpenOptions(options_ptr: ?*const capi.OpenOptions) !LiteResolvedOpenOptions {
    const options = options_ptr orelse return .{ .storage_kind = .directory };
    const abi_size = options.abi_size;
    if (abi_size < @offsetOf(capi.OpenOptions, "storage_kind")) return error.InvalidArgument;
    const flags = readOptionField(capi.OpenOptions, options, abi_size, "flags") orelse 0;
    if ((flags & ~open_known_flags) != 0) return error.InvalidArgument;
    try validateOpenOptionsReserved(capi.OpenOptions, options, abi_size);

    const storage_kind: StorageKind = switch (readOptionField(capi.OpenOptions, options, abi_size, "storage_kind") orelse capi.storage_kind_directory) {
        capi.storage_kind_directory => .directory,
        capi.storage_kind_lite => .lite,
        else => return error.InvalidArgument,
    };
    const open_mode = try openModeFromU32(readOptionField(capi.OpenOptions, options, abi_size, "open_mode") orelse capi.open_mode_writer);
    const profile = try profileFromU32(readOptionField(capi.OpenOptions, options, abi_size, "profile") orelse capi.profile_native);
    const map_size = readOptionField(capi.OpenOptions, options, abi_size, "map_size") orelse 0;
    if (map_size > std.math.maxInt(usize)) return error.InvalidArgument;

    var resolved = LiteResolvedOpenOptions{
        .storage_kind = storage_kind,
        .open_mode = open_mode,
        .profile = profile,
        .map_size = if (map_size == 0) null else @as(usize, @intCast(map_size)),
        .no_sync = (flags & capi.open_flag_no_sync) != 0,
        .inference = .{
            .remote_provider_configured = (flags & capi.open_flag_remote_provider_configured) != 0,
            .local_runtime_configured = (flags & capi.open_flag_local_runtime_configured) != 0,
            .models_dir = if (readOptionField(capi.OpenOptions, options, abi_size, "models_dir")) |directory| if (directory.len > 0) directory.bytes() else null else null,
            .host_budget_mb = readOptionField(capi.OpenOptions, options, abi_size, "inference_host_budget_mb") orelse 0,
            .backend_budget_mb = readOptionField(capi.OpenOptions, options, abi_size, "inference_backend_budget_mb") orelse 0,
            .combined_budget_mb = readOptionField(capi.OpenOptions, options, abi_size, "inference_combined_budget_mb") orelse 0,
            .kv_budget_mb = readOptionField(capi.OpenOptions, options, abi_size, "inference_kv_budget_mb") orelse 0,
            .scratch_budget_mb = readOptionField(capi.OpenOptions, options, abi_size, "inference_scratch_budget_mb") orelse 0,
            .process_memory_budget_mb = readOptionField(capi.OpenOptions, options, abi_size, "inference_process_memory_budget_mb") orelse 0,
        },
        .generated_enrichment_replay = (flags & capi.open_flag_generated_enrichment_replay) != 0,
        .busy_timeout_ms = readOptionField(capi.OpenOptions, options, abi_size, "busy_timeout_ms") orelse 0,
    };
    if (readOptionField(capi.OpenOptions, options, abi_size, "inference_connections_json")) |value| {
        if (value.ptr == null and value.len != 0) return error.InvalidArgument;
        resolved.inference_connections_json = value.bytes();
        if (value.len > 0) resolved.inference.remote_provider_configured = true;
    }
    if ((flags & capi.open_flag_ttl_cleanup) != 0) {
        const owner_id = readOptionField(capi.OpenOptions, options, abi_size, "ttl_cleanup_owner_id") orelse capi.Slice{};
        if (owner_id.ptr == null and owner_id.len != 0) {
            return error.InvalidArgument;
        }
        var ttl_cfg = db_mod.ttl_runtime.Config{
            .enabled = readOptionField(capi.OpenOptions, options, abi_size, "ttl_cleanup_enabled") orelse false,
            .lease_owned = readOptionField(capi.OpenOptions, options, abi_size, "ttl_cleanup_lease_owned") orelse false,
        };
        if (owner_id.len != 0) {
            ttl_cfg.owner_id = owner_id.ptr.?[0..owner_id.len];
        }
        const lease_ttl_ms = readOptionField(capi.OpenOptions, options, abi_size, "ttl_cleanup_lease_ttl_ms") orelse 0;
        const interval_ms = readOptionField(capi.OpenOptions, options, abi_size, "ttl_cleanup_interval_ms") orelse 0;
        const batch_size = readOptionField(capi.OpenOptions, options, abi_size, "ttl_cleanup_batch_size") orelse 0;
        const grace_period_ns = readOptionField(capi.OpenOptions, options, abi_size, "ttl_cleanup_grace_period_ns") orelse 0;
        if (lease_ttl_ms != 0) ttl_cfg.lease_ttl_ms = lease_ttl_ms;
        if (interval_ms != 0) ttl_cfg.interval_ms = interval_ms;
        if (batch_size != 0) ttl_cfg.batch_size = batch_size;
        if (grace_period_ns != 0) ttl_cfg.grace_period_ns = grace_period_ns;
        resolved.ttl_cleanup = ttl_cfg;
    }
    try validateResolvedOpenOptions(resolved);
    return resolved;
}

pub fn openLiteHandle(
    path: []const u8,
    resolved: LiteResolvedOpenOptions,
    create: bool,
    out_handle: ?*?*anyopaque,
) capi.ErrorCode {
    capi.clearLastError();
    const out = out_handle orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = null;
    const handle = openLiteHandleAlloc(path, resolved, create) catch |err| {
        if (resolved.file_key_provider != null) switch (err) {
            error.Unavailable, error.CorruptInput => return capi.mapErrorContext(error.InvalidLiteFileCredentials, "could not authenticate the file and keyring"),
            else => {},
        };
        return capi.mapError(err);
    };
    out.* = publishHandle(handle) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn openLiteHandleAlloc(
    path: []const u8,
    resolved: LiteResolvedOpenOptions,
    create: bool,
) !*Handle {
    return try @import("lite_connection.zig").open(path, resolved, create);
}

/// Zig embedding seam behind the C ABI. It constructs the same opaque handle
/// and therefore exercises the same exported request/close/callback paths, but
/// lets an in-process host supply deterministic std.Io and runtime ownership.
/// The runtime and I/O interface must outlive the returned handle.
pub const HostLiteOpenOptions = struct {
    create: bool = false,
    read_only: bool = false,
    hosted: bool = true,
    no_sync: bool = false,
    /// See `LiteResolvedOpenOptions.ride_along_idle_ns`.
    ride_along_idle_ns: ?u64 = null,
    /// See `docstore.Store.CreateOptions.use_redo_log`'s own doc comment.
    /// Meaningless unless `create` is set.
    use_redo_log: ?bool = null,
    /// See `LiteResolvedOpenOptions.page_reuse`. Meaningless unless
    /// `create` is set.
    page_reuse: ?bool = null,
};

pub fn openLiteHandleWithRuntime(
    alloc: Allocator,
    path: []const u8,
    io: std.Io,
    backend_runtime: *db_mod.background_runtime.BackendRuntime,
    options: HostLiteOpenOptions,
) !*anyopaque {
    return publishHandle(try openLiteHandleAllocWithRuntime(alloc, path, .{
        .open_mode = if (options.read_only) .query_readonly else .writer,
        .profile = if (options.hosted) .hosted else .native,
        .no_sync = options.no_sync,
        .ride_along_idle_ns = options.ride_along_idle_ns,
        .use_redo_log = options.use_redo_log,
        .page_reuse = options.page_reuse,
    }, options.create, io, backend_runtime));
}

pub fn closeLiteRuntimeHandle(handle_ptr: ?*anyopaque) void {
    closeHandleId(handle_ptr);
}

pub fn openLiteHandleAllocWithRuntime(
    alloc: Allocator,
    path: []const u8,
    resolved: LiteResolvedOpenOptions,
    create: bool,
    borrowed_io: ?std.Io,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
) !*Handle {
    return openLiteHandleAllocWithSharedInference(alloc, path, resolved, create, borrowed_io, backend_runtime, null);
}

pub fn openLiteHandleAllocWithSharedInference(
    alloc: Allocator,
    path: []const u8,
    resolved: LiteResolvedOpenOptions,
    create: bool,
    borrowed_io: ?std.Io,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    inference_source: ?*Handle,
) !*Handle {
    return @import("lite_connection.zig").callOnOpenStack(null, openLiteHandleOnOpenStack, .{
        alloc, path, resolved, create, borrowed_io, backend_runtime, inference_source,
    });
}

fn openLiteHandleOnOpenStack(
    alloc: Allocator,
    path: []const u8,
    resolved: LiteResolvedOpenOptions,
    create: bool,
    borrowed_io: ?std.Io,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    inference_source: ?*Handle,
) !*Handle {
    if (create and !liteOpenModeCanWrite(resolved.open_mode)) return error.InvalidArgument;
    var handle_owns_resources = false;
    @import("io_lifetime.zig").acquire();
    errdefer if (!handle_owns_resources) @import("io_lifetime.zig").release();
    // Each cached generation owns its storage pool. Retired cursors may keep
    // an older generation alive while the same index roots reopen in this one.
    var owned_runtime: ?db_mod.background_runtime.BackendRuntimeHandle = if (resolved.externally_locked and backend_runtime == null)
        try db_mod.background_runtime.BackendRuntimeHandle.initManualWithOwnedIo(alloc)
    else
        null;
    errdefer if (!handle_owns_resources) if (owned_runtime) |*runtime| runtime.deinit();
    var backend = if (create)
        try lite_backend.Handle.createWithOptions(alloc, path, .{
            .file_key_provider = resolved.file_key_provider,
            .externally_locked = resolved.externally_locked,
            .exclusive = true,
            .no_sync = resolved.no_sync,
            .io = borrowed_io,
            .ride_along_idle_ns = resolved.ride_along_idle_ns,
            .use_redo_log = resolved.use_redo_log,
            .reclamation = .{ .page_reuse = resolved.page_reuse orelse true },
        })
    else
        try lite_backend.Handle.open(alloc, path, .{
            .mounted_file_key = resolved.mounted_file_key,
            .redo_recovery_base = resolved.redo_recovery_base,
            .externally_locked = resolved.externally_locked,
            .read_only = resolved.open_mode == .query_readonly or resolved.open_mode == .status_only,
            .no_sync = resolved.no_sync,
            .io = borrowed_io,
            .ride_along_idle_ns = resolved.ride_along_idle_ns,
        });
    errdefer if (!handle_owns_resources) backend.deinit();
    if (resolved.allocator_verification_owner) |verified| {
        if (!resolved.externally_locked) return error.InvalidArgument;
        try backend.native_docstore.?.file.inheritAllocatorVerification(verified);
    }
    if (resolved.allocator_state_donor) |donor| {
        if (!resolved.externally_locked) return error.InvalidArgument;
        _ = try backend.native_docstore.?.file.takeVerifiedAllocator(donor);
    }
    if (resolved.externally_locked) {
        backend.native_docstore.?.file.externally_locked = true;
        backend.native_docstore.?.file.allocator_certificate_on_commit = resolved.profile == .native and resolved.open_mode == .writer;
        backend.native_docstore.?.maintenance_start_suppressed = true;
    }

    backend.native_docstore.?.artifact_reader_fence = resolved.artifact_reader_fence;
    backend.native_docstore.?.file.reader_coordinator = resolved.reader_coordinator;

    var opts = dbOpenOptionsFromResolved(resolved, true);
    opts.backend_runtime = if (owned_runtime) |runtime| runtime.runtime else backend_runtime;
    if (resolved.externally_locked) {
        // The connection worker captures inputs and publishes under short path leases.
        opts.start_independent_maintenance = false;
        opts.executor = .{ .backend = .manual };
        opts.start_optional_runtime_workers = false;
        opts.defer_index_backfill_on_open = true;
        opts.defer_derived_replay_on_open = true;
    }
    try backend.configureDbOpenOptions(&opts);

    // One identity policy for every Lite surface (C ABI, embedded package,
    // CLI): pin a new file to the embedded root identity and adopt whatever
    // identity an existing file already carries, so a database created
    // through one surface opens through any other.
    const identity = antfly.lite.connection.identityOpenOptions(create);
    opts.identity_namespace = identity.identity_namespace;
    opts.prefer_existing_identity_namespace = identity.prefer_existing_identity_namespace;
    var db = try db_mod.DB.open(alloc, path, opts);
    errdefer if (!handle_owns_resources) db.close();

    if (create) {
        // Antfly Lite databases provision the same default full-text index
        // the server provisions on every table create, through the routine
        // shared with the CLI and the embedded package.
        try antfly.lite.connection.provisionDefaultFullTextIndex(&db);
    }

    const handle = alloc.create(Handle) catch return error.OutOfMemory;
    errdefer if (!handle_owns_resources) alloc.destroy(handle);
    handle.* = .{
        .alloc = alloc,
        .io_lifetime_lease = true,
        .db = db,
        .open_mode = resolved.open_mode,
        .owned_lite_backend = backend,
        .owned_lite_runtime = owned_runtime,
        .embedded_path = try alloc.dupe(u8, path),
        .embedded_open_options = opts,
        .lite_profile = resolved.profile,
        .lite_inference_status = lite_backend.inferenceStatusForProfileWithOptions(resolved.profile, resolved.inference),
        .lite_generated_enrichment_replay = resolved.generated_enrichment_replay,
    };
    // Transfer the complete generation before configuring producers. From this
    // point even a failed open must drain the actual DB stored in the handle,
    // then release inference, storage and IO in the ordinary close order.
    handle_owns_resources = true;
    errdefer {
        handle.lease_snapshot = true;
        handles.closeHandle(handle);
    }
    // The native profile starts a service
    // only when the caller requests it and the target advertises support;
    // hosted/freestanding surfaces retain caller-supplied inference.
    if (resolved.profile == .native and
        resolved.inference.local_runtime_configured and
        localInferenceRuntimeAvailable())
    {
        if (if (inference_source) |source| source.lite_inference else null) |service| {
            service.retain();
            handle.lite_inference = service;
            handle.lite_inference_status = inference_source.?.lite_inference_status;
        } else try startLiteEmbeddedInference(handle, alloc, path, .{
            .models_dir = resolved.inference.models_dir,
            .host_budget_mb = resolved.inference.host_budget_mb,
            .backend_budget_mb = resolved.inference.backend_budget_mb,
            .combined_budget_mb = resolved.inference.combined_budget_mb,
            .kv_budget_mb = resolved.inference.kv_budget_mb,
            .scratch_budget_mb = resolved.inference.scratch_budget_mb,
            .process_memory_budget_mb = resolved.inference.process_memory_budget_mb,
        });
    }
    // Restores the managed enrichment runtime for indexes/enrichments that
    // were already declared in a prior session (`create` only ever adds the
    // default full-text index, so this is a no-op there). Must run after
    // `startLiteEmbeddedInference` so an embedded local provider is already
    // attached to the handle when this reads it.
    if (resolved.inference_connections_json.len > 0) try loadInferenceConnections(handle, resolved.inference_connections_json);
    try @import("context_dependencies.zig").restoreRoot(handle);
    try refreshLiteManagedEmbeddingRuntime(handle);
    @import("entity_sink.zig").attach(handle, &handle.db);
    if (!resolved.externally_locked) handle.database().*.startQuarantineRetryWorkerIfNeeded();
    return handle;
}

pub fn dbOpenOptionsFromResolved(resolved: LiteResolvedOpenOptions, lite: bool) db_mod.OpenOptions {
    var opts = db_mod.OpenOptions{
        .open_mode = resolved.open_mode,
        .start_resolver_workers = !lite and resolved.profile == .native,
        .embedded_directory_upgrade = if (lite) null else .{},
        .online_source_authority = .native,
    };
    if (resolved.map_size) |map_size| opts.map_size = map_size;
    opts.no_sync = resolved.no_sync;
    if (resolved.ttl_cleanup) |ttl_cleanup| opts.ttl_cleanup = ttl_cleanup;
    if (resolved.generated_enrichment_replay) {
        opts.enrichment = .{ .enable_without_producers = true };
    }
    if (resolved.profile == .hosted) {
        // Hosted owners drive maintenance through runUntilIdle. In particular,
        // a directory's filesystem I/O cannot schedule resident workers.
        // Keep index replay and the optional runtimes available to the caller.
        opts.start_independent_maintenance = false;
        opts.start_optional_runtime_workers = false;
        opts.executor = .{ .backend = .manual };
        opts.ttl_cleanup = .{ .enabled = false };
        opts.transaction_recovery = .{ .enabled = false };
        opts.text_merge = .{ .enabled = false };
        opts.sparse_compaction = .{ .enabled = false };
        opts.graph_metric_maintenance = .{ .start_background_loop = false };
    }
    return opts;
}

test "capi hosted opens retain manual replay without scheduling resident maintenance" {
    inline for (.{ false, true }) |lite| {
        const hosted = dbOpenOptionsFromResolved(.{ .profile = .hosted }, lite);
        try std.testing.expect(hosted.executor.backend == .manual);
        try std.testing.expect(hosted.start_index_workers and hosted.start_optional_runtimes);
        try std.testing.expect(!hosted.start_optional_runtime_workers);
        try std.testing.expect(!hosted.start_independent_maintenance);
        try std.testing.expect(!hosted.start_resolver_workers);

        const native = dbOpenOptionsFromResolved(.{ .profile = .native }, lite);
        try std.testing.expect(native.start_optional_runtime_workers);
        try std.testing.expect(native.start_independent_maintenance);
        try std.testing.expectEqual(!lite, native.start_resolver_workers);
    }
}

pub fn openDirectoryHandle(
    path: []const u8,
    resolved: LiteResolvedOpenOptions,
    create: bool,
    out_handle: ?*?*anyopaque,
) capi.ErrorCode {
    const out = out_handle orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = null;
    if (create) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": directory storage must be opened; this entry point cannot create it");
    const handle = openDirectoryHandleAlloc(path, resolved) catch |err| {
        if (resolved.directory_keys != null) switch (err) {
            error.CorruptInput, error.Unavailable, error.AuthenticationFailed => return capi.mapErrorContext(error.InvalidDirectoryCredentials, "could not authenticate the directory owner and keyring"),
            else => {},
        };
        return capi.mapError(err);
    };
    out.* = publishHandle(handle) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn openDirectoryHandleAlloc(path: []const u8, resolved: LiteResolvedOpenOptions) !*Handle {
    @import("io_lifetime.zig").acquire();
    errdefer @import("io_lifetime.zig").release();
    const alloc = std.heap.c_allocator;
    var options = dbOpenOptionsFromResolved(resolved, false);
    var handle_owns_db = false;
    const keys = if (resolved.directory_keys) |args| try @import("directory_keys.zig").Mount.init(alloc, args) else null;
    errdefer if (!handle_owns_db) {
        if (keys) |mount| mount.deinit();
    };
    if (keys) |mount| {
        options.primary_backend.lsm.directory_key = mount.root();
        // The OS caches ciphertext. Reuse authenticated table blocks across
        // point reads within this mount's bounded cache, including named tables.
        options.primary_backend.lsm.local_block_cache_enabled = true;
    }
    options.identity_namespace = .{ .table_id = 1, .shard_id = 1, .range_id = 1 };
    options.prefer_existing_identity_namespace = true;
    // Restore providers before any generated replay can start. Resolution and
    // other optional runtimes may still be constructed by the ordinary open.
    if (resolved.profile == .native) options.enrichment = null;
    // On a sized stack, like every other runtime open: Debug frames on this
    // path take megabytes, and the caller's thread is not ours.
    var db = try @import("lite_connection.zig").callOnOpenStack(null, db_mod.DB.open, .{ alloc, path, options });
    errdefer if (!handle_owns_db) db.close();
    const handle = alloc.create(Handle) catch return error.OutOfMemory;
    errdefer if (!handle_owns_db) alloc.destroy(handle);
    handle.* = .{
        .alloc = alloc,
        .io_lifetime_lease = true,
        .embedded_native_providers = resolved.profile == .native,
        .db = db,
        .open_mode = resolved.open_mode,
        .embedded_path = try alloc.dupe(u8, path),
        .embedded_open_options = options,
        .directory_keys = keys,
        .lite_generated_enrichment_replay = resolved.generated_enrichment_replay,
    };
    handle_owns_db = true;
    errdefer {
        handle.io_lifetime_lease = false; // the outer error path releases it
        handle.lease_snapshot = true;
        handles.closeHandle(handle);
    }
    if (resolved.inference_connections_json.len > 0) try loadInferenceConnections(handle, resolved.inference_connections_json);
    try activateDirectoryHandle(handle);
    return handle;
}

/// Install callbacks at the DB's final address before replay starts. An
/// in-place directory restore replaces the DB, including all these bindings.
fn activateDirectoryHandle(handle: *Handle) !void {
    @import("entity_sink.zig").attach(handle, &handle.db);
    try @import("context_dependencies.zig").restoreRoot(handle);
    try refreshLiteManagedEmbeddingRuntime(handle);
    handle.db.startResidentBackgroundWorkersIfNeeded();
}

pub fn openGenericHandle(
    path: []const u8,
    resolved: LiteResolvedOpenOptions,
    create: bool,
    out_handle: ?*?*anyopaque,
) capi.ErrorCode {
    const first = openGenericHandleOnce(path, resolved, create, out_handle);
    if (first != .busy or resolved.busy_timeout_ms == 0) return first;
    // Another writer holds the writer lock. A failed open releases everything
    // it acquired, so retry the whole open with capped exponential backoff
    // until `busy_timeout_ms` elapses, like sqlite3_busy_timeout.
    const io = handleLockIo();
    const deadline_ns = std.Io.Timestamp.now(io, .awake).toNanoseconds() +
        @as(i96, resolved.busy_timeout_ms) * std.time.ns_per_ms;
    var backoff_ms: i64 = 1;
    while (true) {
        const remaining_ns = deadline_ns - std.Io.Timestamp.now(io, .awake).toNanoseconds();
        if (remaining_ns <= 0) return capi.recordError(.busy, @src().fn_name ++ ": timed out waiting for the database writer lock");
        const sleep_ns = @min(@as(i96, backoff_ms) * std.time.ns_per_ms, remaining_ns);
        io.sleep(.fromNanoseconds(sleep_ns), .awake) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        const code = openGenericHandleOnce(path, resolved, create, out_handle);
        if (code != .busy) return capi.ensureError(code, @src().fn_name);
        backoff_ms = @min(backoff_ms * 2, 50);
    }
}

pub fn openGenericHandleOnce(
    path: []const u8,
    resolved: LiteResolvedOpenOptions,
    create: bool,
    out_handle: ?*?*anyopaque,
) capi.ErrorCode {
    return switch (resolved.storage_kind) {
        .directory => openDirectoryHandle(path, resolved, create, out_handle),
        .lite => openLiteHandle(path, resolved, create, out_handle),
    };
}

pub fn cStringSpan(path: ?[*:0]const u8) ?[]const u8 {
    const ptr = path orelse return null;
    return std.mem.span(ptr);
}

pub fn antfly_db_open_with_options(path: ?[*:0]const u8, options: ?*const capi.OpenOptions, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_open_with_options), .{ .name = "antfly_db_open_with_options" }), .{ path, options, out_handle });
    capi.clearLastError();
    const out = out_handle orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = null;
    const path_slice = cStringSpan(path) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    const resolved = resolveOpenOptions(options) catch |err| return capi.mapError(err);
    return openGenericHandle(path_slice, resolved, false, out);
}

pub fn antfly_db_open_with_keyring(path: ?[*:0]const u8, owner: ?[*:0]const u8, keyring: ?[*:0]const u8, options: ?*const capi.OpenOptions, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_open_with_keyring), .{ .name = "antfly_db_open_with_keyring" }), .{ path, owner, keyring, options, out_handle });
    capi.clearLastError();
    const out = out_handle orelse return capi.mapError(error.InvalidArgument);
    out.* = null;
    const db_path = cStringSpan(path) orelse return capi.mapError(error.InvalidArgument);
    const owner_id = cStringSpan(owner) orelse return capi.mapError(error.InvalidArgument);
    const ring_path = cStringSpan(keyring) orelse return capi.mapError(error.InvalidArgument);
    @import("../common/secret_contract.zig").validateName(owner_id) catch |err| return capi.mapError(err);
    var resolved = resolveOpenOptions(options) catch |err| return capi.mapError(err);
    if (resolved.storage_kind != .directory or resolved.no_sync or db_path.len == 0 or ring_path.len == 0) return capi.mapError(error.InvalidArgument);
    resolved.directory_keys = .{ .keyring_path = ring_path, .owner = owner_id, .index_format = @import("../common/directory_key.zig").IndexFormat.current };
    return openGenericHandle(db_path, resolved, false, out);
}

test "capi directory keyring and Lite connections protect mounted inputs during AFB replacement" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(parent);
    const dbfile = try std.fmt.allocPrintSentinel(a, "{s}/live.aflite", .{parent}, 0);
    defer a.free(dbfile);
    const alias = try std.fmt.allocPrintSentinel(a, "{s}/alias.afb", .{parent}, 0);
    defer a.free(alias);
    const directory = try std.fmt.allocPrintSentinel(a, "{s}/dir", .{parent}, 0);
    defer a.free(directory);
    const ring = try std.fmt.allocPrintSentinel(a, "{s}/keys.afb", .{parent}, 0);
    defer a.free(ring);
    const other = try std.fmt.allocPrintSentinel(a, "{s}/peer.afb", .{parent}, 0);
    defer a.free(other);
    const data =
        \\{"active":"test","keys":[{"id":"test","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    ;
    for ([_][]const u8{ ring, other }) |path| try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = data });
    var handle: ?*anyopaque = null;
    {
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create_with_keyring(dbfile, ring, null, &handle));
        defer antfly_db_close(handle);
        try tmp.dir.symLink(io, "live.aflite", "alias.afb", .{});
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_backup_file(handle, alias, .fromSlice("")));
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_backup_file(handle, ring, .fromSlice("")));
        var second: ?*anyopaque = null;
        const caller_path = try a.dupeSentinel(u8, other, 0);
        defer a.free(caller_path);
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_with_keyring(dbfile, caller_path, null, &second));
        defer antfly_db_close(second);
        @memset(caller_path, 'x');
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_backup_file(second, other, .fromSlice("")));
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_backup_file(second, ring, .fromSlice("")));
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_backup_file(handle, other, .fromSlice("")));
    }
    {
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(directory, "directory", ring, null, &handle));
        defer antfly_db_close(handle);
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_backup_file(handle, ring, .fromSlice("")));
    }
    for ([_][:0]const u8{ ring, other }) |path| {
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open_with_keyring(dbfile, path, null, &handle));
        defer antfly_db_close(handle);
    }
    try std.testing.expectEqual(std.Io.File.Kind.sym_link, (try tmp.dir.statFile(io, "alias.afb", .{ .follow_symlinks = false })).kind);
}

test "capi directory keyring streams a pinned AFB into an empty mounted owner" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(parent);
    const source = try std.fmt.allocPrintSentinel(a, "{s}/source", .{parent}, 0);
    defer a.free(source);
    const dest = try std.fmt.allocPrintSentinel(a, "{s}/dest", .{parent}, 0);
    defer a.free(dest);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/source.afb", .{parent}, 0);
    defer a.free(path);
    const ring = try std.fmt.allocPrintSentinel(a, "{s}/keys", .{parent}, 0);
    defer a.free(ring);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data =
        \\{"active":"stream","keys":[{"id":"stream","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    {
        var src: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(source, "source", ring, null, &src));
        defer antfly_db_close(src);
        const writes = [_]capi.WriteIntent{.{ .key = .fromSlice("key"), .value = .fromSlice("{\"note\":\"seed\"}") }};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(src, &writes, 1, null, 0, 1, 0));
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup_file(src, path, .fromSlice("")));
    }
    const bytes = try tmp.dir.readFileAlloc(io, "source.afb", a, .limited(1 << 20));
    defer a.free(bytes);
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    const pin = std.fmt.bytesToHex(digest, .upper);
    var target: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "target", ring, null, &target));
    defer antfly_db_close(target);
    try tmp.dir.createDirPath(io, "dest/backups");
    try tmp.dir.rename("source.afb", tmp.dir, "dest/backups/input.afb", io);
    const nested = try std.fmt.allocPrintSentinel(a, "{s}/source/../dest/backups/input.afb", .{parent}, 0);
    defer a.free(nested);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup_file(target, nested, .fromSlice(&pin)));
    if (builtin.os.tag == .linux or builtin.os.tag == .macos) {
        try tmp.dir.symLink(io, "dest/backups", "alias", .{ .is_directory = true });
        const alias = try std.fmt.allocPrintSentinel(a, "{s}/alias/input.afb", .{parent}, 0);
        defer a.free(alias);
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup_file(target, alias, .fromSlice("")));
    }
    const preserved = try tmp.dir.readFileAlloc(io, "dest/backups/input.afb", a, .limited(1 << 20));
    defer a.free(preserved);
    try std.testing.expectEqualSlices(u8, bytes, preserved);
    try tmp.dir.rename("dest/backups/input.afb", tmp.dir, "source.afb", io);
    if (builtin.os.tag == .linux or builtin.os.tag == .macos) {
        // The file survives, but its supplied path passes through a link
        // that retiring the previous directory would remove.
        try tmp.dir.symLink(io, "..", "dest/external", .{ .is_directory = true });
        const via_dest = try std.fmt.allocPrintSentinel(a, "{s}/dest/external/source.afb", .{parent}, 0);
        defer a.free(via_dest);
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup_file(target, via_dest, .fromSlice(&pin)));
        // Both alias and its final target live outside dest. The link in
        // between them would disappear with the previous generation.
        try tmp.dir.symLink(io, "dest/external", "outside", .{ .is_directory = true });
        const hidden = try std.fmt.allocPrintSentinel(a, "{s}/outside/source.afb", .{parent}, 0);
        defer a.free(hidden);
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup_file(target, hidden, .fromSlice(&pin)));
        try tmp.dir.deleteFile(io, "outside");
        try tmp.dir.deleteFile(io, "dest/external");
    }
    var wrong = pin;
    wrong[0] = if (pin[0] == '0') '1' else '0';
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup_file(target, path, .{ .ptr = null, .len = 64 }));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup_file(target, path, .fromSlice(&wrong)));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_import_backup_file(target, path, .fromSlice(&pin)));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup_file(target, path, .fromSlice("")));
    antfly_db_close(target);
    target = null;
    const readonly = capi.OpenOptions{ .storage_kind = capi.storage_kind_directory, .open_mode = capi.open_mode_readonly };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "target", ring, &readonly, &target));
    var value: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(target, .fromSlice("key"), &value));
    defer antfly_buffer_free(&value);
    try std.testing.expect(std.mem.indexOf(u8, value.ptr.?[0..value.len], "seed") != null);
}

test "capi directory keyring preserves a nested AFE, archive keyring and mounted keyring on import" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(parent);
    const dest = try std.fmt.allocPrintSentinel(a, "{s}/dest", .{parent}, 0);
    defer a.free(dest);
    const path = try std.fmt.allocPrintSentinel(a, "{s}/dest.afe", .{parent}, 0);
    defer a.free(path);
    const nested = try std.fmt.allocPrintSentinel(a, "{s}/dest/input.afe", .{parent}, 0);
    defer a.free(nested);
    const ring = try std.fmt.allocPrintSentinel(a, "{s}/keys", .{parent}, 0);
    defer a.free(ring);
    const nested_ring = try std.fmt.allocPrintSentinel(a, "{s}/dest/keys", .{parent}, 0);
    defer a.free(nested_ring);
    const keys =
        \\{"active":"stream","keys":[{"id":"stream","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "keys", .data = keys });
    var target: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "target", ring, null, &target));
    defer antfly_db_close(target);
    var backup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup(target, &backup));
    defer antfly_buffer_free(&backup);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup_encrypted_file(target, nested, ring, .fromSlice("")));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_encrypted_file(target, nested, ring, null));
    try tmp.dir.rename("dest/input.afe", tmp.dir, "dest.afe", io);
    try tmp.dir.writeFile(io, .{ .sub_path = "dest/keys", .data = keys });
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_encrypted_file(target, path, nested_ring, null));
    antfly_db_close(target);
    target = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "target", nested_ring, null, &target));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup(target, .{ .ptr = backup.ptr, .len = backup.len }));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_encrypted_file(target, path, ring, null));
    antfly_db_close(target);
    target = null;
    const preserved = try tmp.dir.readFileAlloc(io, "dest/keys", a, .limited(1024));
    defer a.free(preserved);
    try std.testing.expectEqualStrings(keys, preserved);
    try tmp.dir.deleteFile(io, "dest/keys");
    const projection = try std.fmt.allocPrintSentinel(a, "{s}/projected/keys", .{parent}, 0);
    defer a.free(projection);
    const use_links = builtin.os.tag == .linux or builtin.os.tag == .macos;
    if (use_links) {
        const hidden = try std.fmt.allocPrintSentinel(a, "{s}/alias", .{parent}, 0);
        defer a.free(hidden);
        try tmp.dir.symLink(io, "../keys", "dest/keys", .{});
        try tmp.dir.symLink(io, nested_ring, "alias", .{});
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "target", ring, null, &target));
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_encrypted_file(target, path, hidden, null));
        antfly_db_close(target);
        target = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "target", hidden, null, &target));
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_import_backup(target, .{ .ptr = backup.ptr, .len = backup.len }));
        antfly_db_close(target);
        target = null;
        try tmp.dir.access(io, "alias", .{});
        try tmp.dir.deleteFile(io, "alias");
        try tmp.dir.deleteFile(io, "dest/keys");

        // Kubernetes Secret projections use a file link through a directory
        // link. Both hops are external and survive the directory exchange.
        try tmp.dir.createDirPath(io, "projected/..version");
        try tmp.dir.writeFile(io, .{ .sub_path = "projected/..version/keys", .data = keys });
        try tmp.dir.symLink(io, "..version", "projected/..data", .{ .is_directory = true });
        try tmp.dir.symLink(io, "..data/keys", "projected/keys", .{});
    }
    const external = if (use_links) projection else ring;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "target", external, null, &target));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_import_encrypted_file(target, path, external, null));
    antfly_db_close(target);
    target = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "target", external, null, &target));
}

test "capi directory keyring admits the root and named tables and keeps imported primaries encrypted" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(parent);
    const source = try std.fmt.allocPrintSentinel(a, "{s}/source", .{parent}, 0);
    defer a.free(source);
    const dest = try std.fmt.allocPrintSentinel(a, "{s}/dest", .{parent}, 0);
    defer a.free(dest);
    const key_path = try std.fmt.allocPrintSentinel(a, "{s}/ring.json", .{parent}, 0);
    defer a.free(key_path);
    try tmp.dir.writeFile(io, .{ .sub_path = "ring.json", .data =
        \\{"active":"test","keys":[{"id":"test","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
    });
    var src: ?*anyopaque = null;
    defer antfly_db_close(src);
    const readonly = capi.OpenOptions{ .storage_kind = capi.storage_kind_directory, .open_mode = capi.open_mode_readonly };
    const invalid_options = capi.OpenOptions{ .storage_kind = capi.storage_kind_lite };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_keyring(source, "source-owner", key_path, &invalid_options, &src));
    const unsynced = capi.OpenOptions{ .storage_kind = capi.storage_kind_directory, .flags = capi.open_flag_no_sync };
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_keyring(source, "source-owner", key_path, &unsynced, &src));
    try std.testing.expect(antfly_db_open_with_keyring(source, "source-owner", key_path, &readonly, &src) != .ok);
    var owner = "source-owner".*;
    {
        const caller_key_path = try a.dupeSentinel(u8, key_path, 0);
        defer a.free(caller_key_path);
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(source, &owner, caller_key_path, null, &src));
        @memset(caller_key_path, 'z');
        @memset(&owner, 'z');
    }
    var second_writer: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.busy, antfly_db_open_with_keyring(source, "source-owner", key_path, null, &second_writer));
    try std.testing.expect(second_writer == null);
    const tables = @import("tables.zig");
    try std.testing.expectEqual(capi.ErrorCode.ok, tables.antfly_db_create_table_json(src, .fromSlice("authors"), .fromSlice("{}")));
    var named: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, tables.antfly_db_open_table(src, .fromSlice("authors"), &named));
    const writes = [_]capi.WriteIntent{.{ .key = .fromSlice("author"), .value = .fromSlice("{\"name\":\"Alice\"}") }};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(named, &writes, 1, null, 0, 1, 0));
    antfly_db_close(named);
    var backup: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup(src, &backup));
    defer antfly_buffer_free(&backup);
    antfly_db_close(src);
    src = null;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_options(source, &readonly, &src));
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_keyring(source, "different-owner", key_path, &readonly, &src));
    try std.testing.expect(src == null);
    const status = capi.OpenOptions{ .storage_kind = capi.storage_kind_directory, .open_mode = capi.open_mode_status_only };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(source, "source-owner", key_path, &status, &src));
    antfly_db_close(src);
    src = null;

    var dst: ?*anyopaque = null;
    defer antfly_db_close(dst);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "recipient-owner", key_path, null, &dst));
    const archive = capi.Slice{ .ptr = backup.ptr, .len = backup.len };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_import_backup(dst, archive));
    antfly_db_close(dst);
    dst = null;
    var report: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_restore_backup_json(dest, null, archive, true, &report));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_keyring(dest, "recipient-owner", key_path, &readonly, &dst));
    try std.testing.expectEqual(capi.ErrorCode.ok, tables.antfly_db_open_table(dst, .fromSlice("authors"), &named));
    var value: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(named, .fromSlice("author"), &value));
    defer antfly_buffer_free(&value);
    try std.testing.expect(std.mem.indexOf(u8, value.ptr.?[0..value.len], "Alice") != null);
    const hits_before = blk: {
        const guard = enterHandle(named, .read) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        break :blk guard.handle.database().core.primary_store_owner.lsmBackend().?.snapshotReadStats().local_block_cache_hits;
    };
    for (0..3) |_| {
        var again: capi.Buffer = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(named, .fromSlice("author"), &again));
        defer antfly_buffer_free(&again);
        try std.testing.expectEqualSlices(u8, value.ptr.?[0..value.len], again.ptr.?[0..again.len]);
    }
    {
        const guard = enterHandle(named, .read) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        const primary = guard.handle.database().core.primary_store_owner.lsmBackend().?;
        try std.testing.expect(primary.snapshotReadStats().local_block_cache_hits > hits_before);
        @import("antfly_platform").sync.lockYielding(&primary.mu);
        defer primary.mu.unlock();
        try std.testing.expect(primary.run_block_cache_bytes <= primary.options.local_block_cache_bytes);
        for (primary.run_block_cache.items) |entry| try std.testing.expect(entry.payload.wipe_on_release);
    }
    antfly_db_close(named);

    const record = @import("../common/secret_record.zig");
    for ([_][]const u8{ "source", "dest" }, [_][]const u8{ "source-owner", "recipient-owner" }) |dir, root_owner| {
        const root_key = try std.fs.path.join(a, &.{ dir, "directory.key" });
        defer a.free(root_key);
        const named_key = try std.fs.path.join(a, &.{ dir, "embedded/tables/2/directory.key" });
        defer a.free(named_key);
        const limit = @import("../common/directory_key.zig").max_envelope_bytes;
        const root_envelope = try tmp.dir.readFileAlloc(io, root_key, a, .limited(limit));
        defer a.free(root_envelope);
        const table_envelope = try tmp.dir.readFileAlloc(io, named_key, a, .limited(limit));
        defer a.free(table_envelope);
        try std.testing.expectEqualStrings(root_owner, (try record.decode(root_envelope)).identity.key);
        try std.testing.expect(!std.mem.eql(u8, root_owner, (try record.decode(table_envelope)).identity.key));

        // Both the original and the imported generation must bind local
        // journals to their own primary, including named table directories.
        const mount = try @import("directory_keys.zig").Mount.init(a, .{ .owner = root_owner, .keyring_path = key_path });
        defer mount.deinit();
        var table_owner: [64]u8 = undefined;
        for ([_]bool{ false, true }) |is_table| {
            const managed = if (is_table) mount.table(2, &table_owner) else mount.root();
            var material = try @import("../common/directory_key.zig").open(a, managed, if (is_table) table_envelope else root_envelope);
            defer material.deinit();
            var primary_scope = @import("../storage/lsm_backend/mod.zig").WalProtection.initForManaged(io, &material);
            defer primary_scope.deinit();
            var journal = primary_scope.deriveIndex("change_journal", "antfly/directory/change-journal/v1");
            defer journal.deinit();
            const marker_path = try std.fs.path.join(a, &.{ std.fs.path.dirname(if (is_table) named_key else root_key).?, "change_journal/wal.protection" });
            defer a.free(marker_path);
            const marker = try tmp.dir.readFileAlloc(io, marker_path, a, .limited(65));
            defer a.free(marker);
            try std.testing.expectEqualSlices(u8, &journal.runMarker(), marker);
        }
    }
}

pub fn antfly_db_create_with_options(path: ?[*:0]const u8, options: ?*const capi.OpenOptions, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_create_with_options), .{ .name = "antfly_db_create_with_options" }), .{ path, options, out_handle });
    capi.clearLastError();
    const out = out_handle orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = null;
    const path_slice = cStringSpan(path) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    const resolved = resolveOpenOptions(options) catch |err| return capi.mapError(err);
    return openGenericHandle(path_slice, resolved, true, out);
}

fn liteWithKeyring(path: ?[*:0]const u8, file_keyring: ?[*:0]const u8, options: ?*const capi.OpenOptions, create: bool, out_handle: ?*?*anyopaque) capi.ErrorCode {
    capi.clearLastError();
    const out = out_handle orelse return capi.mapError(error.InvalidArgument);
    out.* = null;
    const db_path = cStringSpan(path) orelse return capi.mapError(error.InvalidArgument);
    const ring_path = cStringSpan(file_keyring) orelse return capi.mapError(error.InvalidArgument);
    if (ring_path.len == 0) return capi.mapError(error.InvalidArgument);
    var resolved: LiteResolvedOpenOptions = if (options != null) resolveOpenOptions(options) catch |err| return capi.mapError(err) else .{};
    if (resolved.storage_kind != .lite or resolved.no_sync) return capi.mapError(error.InvalidArgument);
    // Foreign-thread lock I/O cannot run the KMS deadline watchdog. Keep a
    // network-capable executor alive until this handle has mounted its file key.
    const lifetime = @import("io_lifetime.zig");
    lifetime.acquire();
    defer lifetime.release();
    var key_io = std.Io.Threaded.init(std.heap.c_allocator, .{});
    defer key_io.deinit();
    var ring = @import("../common/secret_keyring.zig").Keyring{ .alloc = std.heap.c_allocator, .io = key_io.io(), .path = ring_path };
    resolved.file_key_provider = ring.provider();
    resolved.file_keyring_path = ring_path;
    return openGenericHandle(db_path, resolved, create, out);
}

pub fn antfly_lite_open_with_keyring(path: ?[*:0]const u8, file_keyring: ?[*:0]const u8, options: ?*const capi.OpenOptions, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_open_with_keyring), .{ .name = "antfly_lite_open_with_keyring" }), .{ path, file_keyring, options, out_handle });
    return liteWithKeyring(path, file_keyring, options, false, out_handle);
}

pub fn antfly_lite_create_with_keyring(path: ?[*:0]const u8, file_keyring: ?[*:0]const u8, options: ?*const capi.OpenOptions, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_create_with_keyring), .{ .name = "antfly_lite_create_with_keyring" }), .{ path, file_keyring, options, out_handle });
    return liteWithKeyring(path, file_keyring, options, true, out_handle);
}

pub fn antfly_lite_open(path: ?[*:0]const u8, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_open), .{ .name = "antfly_lite_open" }), .{ path, out_handle });
    capi.clearLastError();
    const path_slice = cStringSpan(path) orelse {
        if (out_handle) |out| out.* = null;
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    };
    return openLiteHandle(path_slice, .{}, false, out_handle);
}

pub fn antfly_lite_create(path: ?[*:0]const u8, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_create), .{ .name = "antfly_lite_create" }), .{ path, out_handle });
    capi.clearLastError();
    const path_slice = cStringSpan(path) orelse {
        if (out_handle) |out| out.* = null;
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    };
    return openLiteHandle(path_slice, .{}, true, out_handle);
}

pub fn antfly_lite_open_hosted(path: ?[*:0]const u8, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_open_hosted), .{ .name = "antfly_lite_open_hosted" }), .{ path, out_handle });
    capi.clearLastError();
    const path_slice = cStringSpan(path) orelse {
        if (out_handle) |out| out.* = null;
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    };
    return openLiteHandle(path_slice, .{ .profile = .hosted }, false, out_handle);
}

pub fn antfly_lite_create_hosted(path: ?[*:0]const u8, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_create_hosted), .{ .name = "antfly_lite_create_hosted" }), .{ path, out_handle });
    capi.clearLastError();
    const path_slice = cStringSpan(path) orelse {
        if (out_handle) |out| out.* = null;
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    };
    return openLiteHandle(path_slice, .{ .profile = .hosted }, true, out_handle);
}

pub fn antfly_lite_open_readonly(path: ?[*:0]const u8, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_open_readonly), .{ .name = "antfly_lite_open_readonly" }), .{ path, out_handle });
    capi.clearLastError();
    const path_slice = cStringSpan(path) orelse {
        if (out_handle) |out| out.* = null;
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    };
    return openLiteHandle(path_slice, .{ .open_mode = .query_readonly }, false, out_handle);
}

pub fn antfly_lite_open_status_only(path: ?[*:0]const u8, out_handle: ?*?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_open_status_only), .{ .name = "antfly_lite_open_status_only" }), .{ path, out_handle });
    capi.clearLastError();
    const path_slice = cStringSpan(path) orelse {
        if (out_handle) |out| out.* = null;
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    };
    return openLiteHandle(path_slice, .{ .open_mode = .status_only }, false, out_handle);
}

pub fn resetOutBuffer(out_buf: ?*capi.Buffer) ?*capi.Buffer {
    const out = out_buf orelse return null;
    out.* = .{};
    return out;
}

fn databaseMinimumReaderVersion(handle: *Handle) u32 {
    const root = handle.parent_handle orelse handle;
    var version = root.db.core.index_manager.minimum_reader_version.load(.acquire);
    var it = root.embedded_tables.valueIterator();
    while (it.next()) |table| version = @max(version, table.*.db.core.index_manager.minimum_reader_version.load(.acquire));
    return version;
}

pub fn antfly_db_capabilities_json(handle_ptr: ?*anyopaque, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_capabilities_json), .{ .name = "antfly_db_capabilities_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const profile = handle.lite_profile orelse .native;
    const inference = handle.lite_inference_status orelse lite_backend.inferenceStatusForProfile(profile);
    var capabilities = lite_backend.capabilitiesForProfileWithInferenceStatus(profile, inference);
    capabilities.minimum_reader_version = databaseMinimumReaderVersion(handle);
    out.* = stringifyJson(capabilities) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

/// Storage block for a normal Antfly directory handle's status report.
pub const directory_storage_status: lite_backend.StorageStatus = .{
    .format = "directory",
    .engine = "directory",
    .primary_layout = "directory",
    .replay_layout = "directory",
    .index_layout = "directory",
};

pub fn antfly_db_status_json(handle_ptr: ?*anyopaque, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_status_json), .{ .name = "antfly_db_status_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const storage: lite_backend.StorageStatus = if (handle.owned_lite_backend) |*backend|
        backend.storageStatus()
    else
        directory_storage_status;

    const stats = handle.database().*.stats(handle.alloc) catch |err| return capi.mapError(err);
    defer db_mod.types.freeDBStats(handle.alloc, stats);

    const indexes = dbIndexStatsProjectionAlloc(handle.alloc, stats) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer if (indexes.len > 0) handle.alloc.free(indexes);

    const profile = handle.lite_profile orelse .native;
    const inference = handle.lite_inference_status orelse lite_backend.inferenceStatusForProfile(profile);
    var capabilities = lite_backend.capabilitiesForProfileWithInferenceStatus(profile, inference);
    capabilities.minimum_reader_version = databaseMinimumReaderVersion(handle);
    const status = lite_backend.Status(JsonDBStats){
        .storage = storage,
        .stats = jsonDBStatsProjection(stats, indexes),
        .pending_work = handle.database().*.pendingWorkStats(),
        .inference = inference,
        .capabilities = capabilities,
    };

    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const status_json = std.json.Stringify.valueAlloc(a, status, .{}) catch |err| return capi.mapError(err);
    var value = std.json.parseFromSliceLeaky(std.json.Value, a, status_json, .{}) catch |err| return capi.mapError(err);
    if (comptime localInferenceRuntimeAvailable()) if (handle.lite_inference) |service| {
        const admission = inference_provider.embeddedMemoryAdmissionStats(service.lifetime.handle) catch |err| return capi.mapError(err);
        const bytes = std.json.Stringify.valueAlloc(a, admission, .{}) catch |err| return capi.mapError(err);
        const admission_value = std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{}) catch |err| return capi.mapError(err);
        value.object.getPtr("inference").?.object.put(a, "memory_admission", admission_value) catch |err| return capi.mapError(err);
    };
    out.* = stringifyJson(value) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_backup(handle_ptr: ?*anyopaque, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_backup), .{ .name = "antfly_db_backup" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const out_buf_ptr = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const handle = guard.handle;

    @import("tables.zig").requireDatabase(handle) catch |err| return capi.mapError(err);
    var out = std.ArrayList(u8).empty;
    defer out.deinit(handle.alloc);
    @import("database_backup.zig").exportDatabase(handle, &out) catch |err| return capi.mapError(err);
    const bytes = out.toOwnedSlice(handle.alloc) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    out = .empty;
    out_buf_ptr.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn antfly_db_backup_json(handle_ptr: ?*anyopaque, options: capi.Slice, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_backup_json), .{ .name = "antfly_db_backup_json" }), .{ handle_ptr, options, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const out_buf_ptr = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const handle = guard.handle;

    @import("tables.zig").requireDatabase(handle) catch |err| return capi.mapError(err);
    var out = std.ArrayList(u8).empty;
    defer out.deinit(handle.alloc);
    const Request = struct { tables: ?[]const []const u8 = null };
    const request = record_reader.parseFromSlice(Request, handle.alloc, options.bytes(), .{}) catch |err| return capi.mapError(err);
    defer request.deinit();
    @import("database_backup.zig").exportTables(handle, &out, request.value.tables) catch |err| return capi.mapError(err);
    const bytes = out.toOwnedSlice(handle.alloc) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    out = .empty;
    out_buf_ptr.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

fn encryptedArchiveError(err: anyerror, context: []const u8) capi.ErrorCode {
    return switch (err) {
        error.BackupArtifactIntegrityMismatch => capi.recordError(.invalid_argument, "encrypted archive does not match the expected SHA-256"),
        error.Unavailable => capi.recordError(.invalid_argument, "archive wrapping key unavailable"),
        error.CorruptInput, error.InvalidEncryptedBackup, error.EndOfStream => capi.recordError(.invalid_argument, "encrypted archive or wrapping key is invalid"),
        error.BackupInputLimitExceeded, error.BackupExpansionLimitExceeded, error.BackupManifestTooLarge => capi.recordError(.invalid_argument, "archive exceeds the size limit"),
        error.UnsupportedBackupEncryption => capi.recordError(.unsupported, "unsupported archive encryption version"),
        error.InvalidBackupWriteCipherPolicy => capi.recordError(.invalid_argument, "invalid archive write cipher policy"),
        error.BackupWriteCipherPolicyMismatch => capi.recordError(.invalid_argument, "archive cipher does not satisfy the write policy"),
        else => capi.mapErrorContext(err, context),
    };
}

pub fn antfly_db_backup_file(handle_ptr: ?*anyopaque, path: ?[*:0]const u8, options: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_backup_file), .{ .name = "antfly_db_backup_file" }), .{ handle_ptr, path, options });
    capi.clearLastError();
    const output = cStringSpan(path) orelse return capi.mapError(error.InvalidArgument);
    if (!std.mem.endsWith(u8, output, ".afb")) return capi.mapError(error.InvalidArgument);
    return exportArchiveFile(handle_ptr, output, .plain, options);
}

pub fn antfly_db_backup_encrypted_file(handle_ptr: ?*anyopaque, path: ?[*:0]const u8, keyring: ?[*:0]const u8, options: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_backup_encrypted_file), .{ .name = "antfly_db_backup_encrypted_file" }), .{ handle_ptr, path, keyring, options });
    capi.clearLastError();
    const output = cStringSpan(path) orelse return capi.mapError(error.InvalidArgument);
    const key_path = cStringSpan(keyring) orelse return capi.mapError(error.InvalidArgument);
    if (!std.mem.endsWith(u8, output, ".afe") or key_path.len == 0) return capi.mapError(error.InvalidArgument);
    return exportArchiveFile(handle_ptr, output, .{ .encrypted = key_path }, options);
}

const ArchiveProtection = union(enum) { plain, encrypted: []const u8 };

fn exportArchiveFile(handle_ptr: ?*anyopaque, output: []const u8, protection: ArchiveProtection, options: capi.Slice) capi.ErrorCode {
    if (options.len != 0 and options.ptr == null) return capi.mapError(error.InvalidArgument);
    const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapError(error.InvalidArgument);
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    const handle = guard.handle;
    @import("tables.zig").requireDatabase(handle) catch |err| return capi.mapError(err);
    const Request = struct { tables: ?[]const []const u8 = null };
    const request = record_reader.parseFromSlice(Request, handle.alloc, if (options.len == 0) "{}" else options.bytes(), .{}) catch |err| return capi.mapError(err);
    defer request.deinit();
    const backup = @import("database_backup.zig");
    switch (protection) {
        .plain => backup.exportPlainFile(handle, output, request.value.tables, guard.connection) catch |err| return switch (err) {
            error.IsDir, error.NotDir => capi.recordError(.invalid_argument, "invalid .afb destination"),
            error.BackupExpansionLimitExceeded => capi.recordError(.invalid_argument, "archive exceeds the size limit"),
            else => capi.mapErrorContext(err, "antfly_db_backup_file"),
        },
        .encrypted => |key_path| backup.exportEncryptedFile(handle, output, key_path, request.value.tables) catch |err| return encryptedArchiveError(err, "antfly_db_backup_encrypted_file"),
    }
    return .ok;
}

// Authenticate the entire archive before applying any mutations to the mounted database.
pub fn antfly_db_import_backup_file(handle_ptr: ?*anyopaque, path: ?[*:0]const u8, source_sha256: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_import_backup_file), .{ .name = "antfly_db_import_backup_file" }), .{ handle_ptr, path, source_sha256 });
    capi.clearLastError();
    const expected = if (source_sha256.len == 0) null else parseArchivePin(source_sha256) catch return capi.mapError(error.InvalidArgument);
    const input = cStringSpan(path) orelse return capi.mapError(error.InvalidArgument);
    if (!std.mem.endsWith(u8, input, ".afb")) return capi.mapError(error.InvalidArgument);
    return importArchiveFile(handle_ptr, input, .plain, expected);
}

fn parseArchivePin(source_sha256: capi.Slice) ![32]u8 {
    if (source_sha256.len != 64 or source_sha256.ptr == null) return error.InvalidArgument;
    return @import("../common/backup_files.zig").parseSourceSha256(source_sha256.ptr.?[0..64]);
}

pub fn antfly_db_import_encrypted_file(handle_ptr: ?*anyopaque, path: ?[*:0]const u8, keyring: ?[*:0]const u8, staging_dir: ?[*:0]const u8) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_import_encrypted_file), .{ .name = "antfly_db_import_encrypted_file" }), .{ handle_ptr, path, keyring, staging_dir });
    return importEncryptedFile(handle_ptr, path, keyring, null);
}

pub fn antfly_db_import_encrypted_file_pinned(handle_ptr: ?*anyopaque, path: ?[*:0]const u8, keyring: ?[*:0]const u8, staging_dir: ?[*:0]const u8, source_sha256: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_import_encrypted_file_pinned), .{ .name = "antfly_db_import_encrypted_file_pinned" }), .{ handle_ptr, path, keyring, staging_dir, source_sha256 });
    capi.clearLastError();
    const digest = parseArchivePin(source_sha256) catch return capi.mapError(error.InvalidArgument);
    return importEncryptedFile(handle_ptr, path, keyring, digest);
}

fn importEncryptedFile(handle_ptr: ?*anyopaque, path: ?[*:0]const u8, keyring: ?[*:0]const u8, expected: ?[32]u8) capi.ErrorCode {
    capi.clearLastError();
    const input = cStringSpan(path) orelse return capi.mapError(error.InvalidArgument);
    const key_path = cStringSpan(keyring) orelse return capi.mapError(error.InvalidArgument);
    if (!std.mem.endsWith(u8, input, ".afe") or key_path.len == 0) return capi.mapError(error.InvalidArgument);
    return importArchiveFile(handle_ptr, input, .{ .encrypted = key_path }, expected);
}

fn importArchiveFile(handle_ptr: ?*anyopaque, input: []const u8, protection: ArchiveProtection, expected: ?[32]u8) capi.ErrorCode {
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapError(error.InvalidArgument);
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    @import("tables.zig").requireDatabase(guard.handle) catch |err| return capi.mapError(err);
    if (!liteOpenModeCanWrite(guard.handle.open_mode)) return capi.mapError(error.ReadOnly);
    const a = guard.handle.alloc;
    var thread_io = std.Io.Threaded.init(a, .{});
    defer thread_io.deinit();
    const io = thread_io.io();
    const backup = @import("database_backup.zig");
    switch (protection) {
        .plain => {
            var archive: backup.PlainInput = undefined;
            archive.init(a, io, input) catch |err| return capi.mapError(err);
            defer archive.deinit(io);
            if (expected) |digest| archive.archive.pin = .{ .plain = digest };
            return importDatabaseImage(guard.handle, &archive.archive, &.{input});
        },
        .encrypted => |key_path| {
            var archive: backup.EncryptedInput = undefined;
            archive.init(a, io, input, key_path, expected) catch |err| return encryptedArchiveError(err, @src().fn_name);
            defer archive.deinit(a, io);
            return importDatabaseImage(guard.handle, &archive.archive, &.{ input, key_path });
        },
    }
}

pub fn antfly_db_import_backup(handle_ptr: ?*anyopaque, backup: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_import_backup), .{ .name = "antfly_db_import_backup" }), .{ handle_ptr, backup });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    return importDatabaseImage(guard.handle, backup, &.{});
}

// Replacement retires the previous file or entire directory. A keyring or
// archive can resolve outside it while an intermediate link lives inside.
// Expand one link at a time, checking every directory on the way. Resolving
// the entire name first would hide hops embedded in a link's target.
fn requireExternalImportFile(a: Allocator, io: std.Io, root: []const u8, file: []const u8) !void {
    const cwd = std.Io.Dir.cwd();
    if (!std.fs.path.isAbsolute(file)) try requireExternalImportPrefix(a, io, root, ".");
    var expanded: ?[]u8 = null;
    defer if (expanded) |owned| a.free(owned);
    // Bound repeated expansion even if a projection changes into a cycle.
    for (0..64) |_| {
        const path: []const u8 = expanded orelse file;
        var components = std.fs.path.componentIterator(path);
        while (components.next()) |component| {
            const stat = try cwd.statFile(io, component.path, .{ .follow_symlinks = false });
            if (stat.kind != .sym_link) {
                try requireExternalImportPrefix(a, io, root, component.path);
                continue;
            }
            var buf: [std.fs.max_path_bytes]u8 = undefined;
            const n = try cwd.readLink(io, component.path, &buf);
            if (n == 0 or n == buf.len) return error.InvalidArgument;
            const target = buf[0..n];
            const parent = if (std.fs.path.isAbsolute(target)) "" else std.fs.path.dirname(component.path) orelse ".";
            // Preserve ".." until its preceding components have been checked.
            const next = try std.fs.path.join(a, &.{ parent, target, path[component.path.len..] });
            if (expanded) |owned| a.free(owned);
            expanded = next;
            break;
        } else return;
    }
    return error.SymLinkLoop;
}

fn requireExternalImportPrefix(a: Allocator, io: std.Io, root: []const u8, path: []const u8) !void {
    const resolved = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    defer a.free(resolved);
    if (@import("../api/backups.zig").pathIsWithin(root, resolved)) return error.InvalidArgument;
}

fn requireExternalRestoreSource(a: Allocator, io: std.Io, destination: []const u8, file: []const u8) !void {
    const root = std.Io.Dir.cwd().realPathFileAlloc(io, destination, a) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer a.free(root);
    try requireExternalImportFile(a, io, root, file);
}

fn importDatabaseImage(handle: *Handle, source: anytype, source_files: []const []const u8) capi.ErrorCode {
    const in_memory = @TypeOf(source) == capi.Slice;
    @import("tables.zig").requireDatabase(handle) catch |err| return capi.mapError(err);
    if (!liteOpenModeCanWrite(handle.open_mode)) return capi.mapError(error.ReadOnly);
    @import("tables.zig").load(handle) catch |err| return capi.mapError(err);
    if (in_memory and (source.len == 0 or source.ptr == null)) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": backup bytes must be nonempty and have a non-null pointer");
    if (handle.embedded_tables.count() != 0) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": backup import requires a database without named tables");
    if (handle.sql_cursors.count() != 0 or handle.sql_sessions.count() != 0) return capi.recordError(.busy, @src().fn_name ++ ": close SQL cursors and sessions before importing a backup");
    for (handle.table_handles.items) |id| {
        const child, const slot = handleRegistry().enter(id) orelse continue;
        _ = child;
        HandleRegistry.leave(slot);
        return capi.recordError(.busy, @src().fn_name ++ ": close table handles before importing a backup");
    }
    var parsed = if (in_memory) @import("database_backup.zig").parse(handle.alloc, source.bytes()) catch |err| return capi.mapError(err) else {};
    defer if (in_memory) parsed.deinit();
    const archive = if (in_memory) &parsed else source;
    const encrypted = !in_memory and archive.source != null;
    if (!in_memory)
        archive.authorizeProtected(if (handle.owned_lite_backend == null) handle.protected_authority else null) catch |err| return capi.mapError(err);
    @import("sql_ddl.zig").invalidate(handle);
    handle.sql_commit_recovery_needed = true;
    if (handle.owned_lite_backend != null) {
        @import("database_backup.zig").importLite(handle, archive) catch |err| {
            if (err == error.DurabilityOutcomeUnknown) handle.sql_decision_uncertain = true;
            return if (encrypted) encryptedArchiveError(err, @src().fn_name) else capi.mapError(err);
        };
        handle.embedded_tables_discovered = false;
        @import("context_dependencies.zig").restoreRoot(handle) catch |err| return importActivationFailure(handle, err);
        if (handle.db.core.index_manager.hasAssetContextSources())
            refreshLiteManagedEmbeddingRuntime(handle) catch |err| return importActivationFailure(handle, err);
    } else {
        if (!(handle.db.isPortableImportTargetEmpty(handle.alloc) catch |err| return capi.mapError(err))) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": backup import requires an empty destination database");
        const path = handle.embedded_path orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": operation requires a file-backed Lite database");
        var io_impl = std.Io.Threaded.init(handle.alloc, .{});
        defer io_impl.deinit();
        if (source_files.len != 0 or handle.directory_keys != null) {
            const io = io_impl.io();
            const root = std.Io.Dir.cwd().realPathFileAlloc(io, path, handle.alloc) catch |err| return capi.mapError(err);
            defer handle.alloc.free(root);
            for (source_files) |file| {
                requireExternalImportFile(handle.alloc, io, root, file) catch |err| return capi.mapErrorContext(err, "keep the archive and its keyring outside the destination database");
            }
            if (handle.directory_keys) |keys| {
                requireExternalImportFile(handle.alloc, io, root, keys.keyring.path) catch |err| return capi.mapErrorContext(err, "keep the mounted keyring outside the destination database");
            }
        }
        // No child, session, or cursor borrows the runtime. Close its read lease
        // before publishing the complete directory generation, then reopen
        // whichever generation the durable publication selected.
        handle.db.close();
        handle.db_live = false;
        const restored = restoreDatabaseArchiveToDirectory(handle.alloc, io_impl.io(), path, archive, .import_into_empty, handle.directory_keys);
        var opts = handle.embedded_open_options;
        opts.backend_runtime = null;
        opts.identity_namespace = .{ .table_id = 1, .shard_id = 1, .range_id = 1 };
        opts.prefer_existing_identity_namespace = true;
        handle.db = db_mod.DB.open(handle.alloc, path, opts) catch |err| {
            handle.sql_decision_uncertain = true;
            restored catch |restore_err| return if (encrypted) encryptedArchiveError(restore_err, @src().fn_name) else capi.mapError(restore_err);
            return importActivationFailure(handle, err);
        };
        handle.db_live = true;
        handle.embedded_catalog_loaded = false;
        handle.embedded_tables_discovered = false;
        restored catch |err| {
            if (err == error.DurabilityOutcomeUnknown) {
                handle.sql_decision_uncertain = true;
            } else {
                // A pre-publication failure reopened the original DB. It
                // still needs its callbacks before the caller can retry.
                activateDirectoryHandle(handle) catch {
                    handle.sql_decision_uncertain = true;
                };
            }
            return if (encrypted) encryptedArchiveError(err, @src().fn_name) else capi.mapError(err);
        };
        activateDirectoryHandle(handle) catch |err| return importActivationFailure(handle, err);
    }
    return .ok;
}

fn importActivationFailure(handle: *Handle, err: anyerror) capi.ErrorCode {
    handle.sql_decision_uncertain = true;
    var detail: [192]u8 = undefined;
    return capi.recordError(.stalled, std.fmt.bufPrint(&detail, "backup published, reopen to restore database services ({s})", .{@errorName(err)}) catch "backup published, reopen to restore database services");
}

pub const RestoreReport = struct {
    format: []const u8,
    path: []const u8,
};

pub fn restoreFormatName(kind: StorageKind) []const u8 {
    return switch (kind) {
        .lite => "aflite",
        .directory => "directory",
    };
}

pub fn antfly_restore_backup_json(
    dest_path: ?[*:0]const u8,
    options: ?*const capi.OpenOptions,
    backup: capi.Slice,
    replace: bool,
    out_buf: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_restore_backup_json), .{ .name = "antfly_restore_backup_json" }), .{ dest_path, options, backup, replace, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const path = cStringSpan(dest_path) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    if (backup.len == 0) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": backup bytes must not be empty");
    if (backup.ptr == null and backup.len != 0) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": backup pointer must not be null when length is nonzero");
    const resolved = resolveOpenOptions(options) catch |err| return capi.mapError(err);

    const alloc = std.heap.c_allocator;
    var encoded_report = stringifyJson(RestoreReport{ .format = restoreFormatName(resolved.storage_kind), .path = path }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();

    const restored = switch (resolved.storage_kind) {
        .lite => blk: {
            const replacement = @import("lite_connection.zig").acquirePathReplacement(path) catch |err| break :blk err;
            defer replacement.release();
            break :blk restorePortableBackupToLiteFile(alloc, io_impl.io(), null, path, backup.bytes(), replace, null);
        },
        .directory => restorePortableBackupToDirectory(alloc, io_impl.io(), path, backup.bytes(), replace),
    };
    restored catch |err| {
        antfly_buffer_free(&encoded_report);
        return capi.mapError(err);
    };
    out.* = encoded_report;
    return .ok;
}

pub fn antfly_restore_backup_file_json(
    dest_path: ?[*:0]const u8,
    options: ?*const capi.OpenOptions,
    backup_path: ?[*:0]const u8,
    replace: bool,
    out_buf: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_restore_backup_file_json), .{ .name = "antfly_restore_backup_file_json" }), .{ dest_path, options, backup_path, replace, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const destination = cStringSpan(dest_path) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    const source = cStringSpan(backup_path) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    const resolved = resolveOpenOptions(options) catch |err| return capi.mapError(err);

    const alloc = std.heap.c_allocator;
    var encoded_report = stringifyJson(RestoreReport{ .format = restoreFormatName(resolved.storage_kind), .path = destination }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();

    const restored = switch (resolved.storage_kind) {
        .lite => blk: {
            const replacement = @import("lite_connection.zig").acquirePathReplacement(destination) catch |err| break :blk err;
            defer replacement.release();
            break :blk restorePortableBackupPathToLiteFile(alloc, io_impl.io(), destination, source, replace);
        },
        .directory => restorePortableBackupPathToDirectory(alloc, io_impl.io(), destination, source, replace),
    };
    restored catch |err| {
        antfly_buffer_free(&encoded_report);
        return capi.mapError(err);
    };
    out.* = encoded_report;
    return .ok;
}

pub fn antfly_lite_check_json(handle_ptr: ?*anyopaque, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_check_json), .{ .name = "antfly_lite_check_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if (handle.owned_lite_backend) |*backend| {
        out.* = stringifyJson(backend.check() catch |err| return capi.mapError(err)) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        return .ok;
    }
    return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": operation requires a file-backed Lite database");
}

pub fn antfly_lite_check_file_json(path: ?[*:0]const u8, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_check_file_json), .{ .name = "antfly_lite_check_file_json" }), .{ path, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const path_slice = cStringSpan(path) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
    const alloc = std.heap.c_allocator;
    const report = lite_backend.checkFile(alloc, path_slice) catch |err| return capi.mapError(err);
    out.* = stringifyJson(report) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_lite_copy_stable_snapshot_json(
    handle_ptr: ?*anyopaque,
    dest_path: ?[*:0]const u8,
    replace: bool,
    out_buf: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_copy_stable_snapshot_json), .{ .name = "antfly_lite_copy_stable_snapshot_json" }), .{ handle_ptr, dest_path, replace, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if (handle.owned_lite_backend) |*backend| {
        const dest = cStringSpan(dest_path) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": path pointer must not be null");
        out.* = stringifyJson(backend.copyStableSnapshot(dest, replace) catch |err| return capi.mapError(err)) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        return .ok;
    }
    return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": operation requires a file-backed Lite database");
}

pub fn antfly_lite_copy_stable_snapshot_file_json(
    src_path: ?[*:0]const u8,
    dest_path: ?[*:0]const u8,
    replace: bool,
    out_buf: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_copy_stable_snapshot_file_json), .{ .name = "antfly_lite_copy_stable_snapshot_file_json" }), .{ src_path, dest_path, replace, out_buf });
    capi.clearLastError();
    _ = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    var handle_ptr: ?*anyopaque = null;
    const open_status = antfly_lite_open_readonly(src_path, &handle_ptr);
    if (open_status != .ok) return open_status;
    defer antfly_db_close(handle_ptr);
    return antfly_lite_copy_stable_snapshot_json(handle_ptr, dest_path, replace, out_buf);
}

pub const LiteCompactReport = struct {
    compacted: bool,
    vacuum: lite_backend.VacuumReport,
};

pub fn prepareLiteCompact(handle: *Handle) !void {
    const root = handle.parent_handle orelse handle;
    // Compaction is database-wide. Fail on an unavailable namespace rather
    // than reporting a partially settled artifact as fully compacted.
    try @import("tables.zig").load(root);
    try @import("entity_sink.zig").runUntilIdle(root);
    try @import("../storage/lite/connection.zig").prepareDatabaseCompact(&root.db);
    var iterator = root.embedded_tables.valueIterator();
    while (iterator.next()) |table|
        try @import("../storage/lite/connection.zig").prepareDatabaseCompact(&table.*.db);
}

pub fn antfly_lite_compact_json(handle_ptr: ?*anyopaque, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_compact_json), .{ .name = "antfly_lite_compact_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if (handle.owned_lite_backend) |*backend| {
        prepareLiteCompact(handle) catch |err| return capi.mapError(err);
        const report = LiteCompactReport{
            .compacted = true,
            .vacuum = backend.vacuum() catch |err| return capi.mapError(err),
        };
        out.* = stringifyJson(report) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        return .ok;
    }
    return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": operation requires a file-backed Lite database");
}

pub fn antfly_lite_vacuum_json(handle_ptr: ?*anyopaque, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_lite_vacuum_json), .{ .name = "antfly_lite_vacuum_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    @import("entity_sink.zig").collectEmbeddingCache(handle.parent_handle orelse handle, true) catch |err| return capi.mapError(err);
    if (handle.owned_lite_backend) |*backend| {
        out.* = stringifyJson(backend.vacuum() catch |err| return capi.mapError(err)) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        return .ok;
    }
    return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": operation requires a file-backed Lite database");
}

pub const LiteReplayGeneratedEnrichmentsReport = struct {
    replayed: usize,
};

pub fn antfly_db_replay_generated_enrichments_json(handle_ptr: ?*anyopaque, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_replay_generated_enrichments_json), .{ .name = "antfly_db_replay_generated_enrichments_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const replayed = handle.database().*.replayGeneratedEnrichmentsFromStoredDocs(handle.alloc) catch |err| return capi.mapError(err);
    out.* = stringifyJson(LiteReplayGeneratedEnrichmentsReport{ .replayed = replayed }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn restorePortableBackupToLiteFileWithRuntime(
    alloc: Allocator,
    io: std.Io,
    backend_runtime: *db_mod.background_runtime.BackendRuntime,
    dest_path: []const u8,
    backup: []const u8,
    replace: bool,
    cancel: ?*const antfly.storage_maintenance.CancelToken,
) !void {
    try restorePortableBackupToLiteFile(alloc, io, backend_runtime, dest_path, backup, replace, cancel);
}

pub fn restorePortableBackupToLiteFile(
    alloc: Allocator,
    io: std.Io,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    dest_path: []const u8,
    backup: []const u8,
    replace: bool,
    cancel: ?*const antfly.storage_maintenance.CancelToken,
) !void {
    if (!lite_backend.isAflitePath(dest_path)) return error.InvalidArgument;
    if (backup.len == 0) return error.InvalidArgument;

    try restorePortableSourceToLiteFile(alloc, io, backend_runtime, dest_path, replace, backup, null, cancel);
}

/// Restores a portable backup into a directory database at `dest_path`.
///
/// Uses the engine's generation lifecycle, the same publication path as
/// server-side table restores:
/// - The exclusive generation transition fails with BUSY while any database
///   (libantfly handle, server, or CLI, in this process or another) holds a
///   read lease on the destination, and new opens wait or fail until
///   publication finishes.
/// - The database is built and indexed in an unpublished sibling generation,
///   sealed, then published with a durable marker and an atomic exchange (or
///   rename when nothing exists yet), and the parent directory is synced.
/// - A crash at any point leaves `dest_path` holding the complete old or the
///   complete new database; the next open reconciles the marker and
///   reclaims the other generation.
pub fn restorePortableBackupToDirectory(
    alloc: Allocator,
    io: std.Io,
    dest_path: []const u8,
    backup: []const u8,
    replace: bool,
) !void {
    if (backup.len == 0) return error.InvalidArgument;
    try restoreDatabaseArchiveToDirectory(alloc, io, dest_path, backup, if (replace) .replace else .create, null);
}

fn restoreDatabaseArchiveToDirectory(
    alloc: Allocator,
    io: std.Io,
    dest_path: []const u8,
    source: anytype,
    mode: enum { create, replace, import_into_empty },
    directory_keys: ?*@import("directory_keys.zig").Mount,
) !void {
    const live_path = std.mem.trimEnd(u8, dest_path, "/");
    if (live_path.len == 0) return error.InvalidArgument;
    var transition = try db_mod.generation_lifecycle.beginProcessExclusiveWithIo(live_path, io);
    defer transition.deinit();
    // Reconcile an interrupted earlier publication before deciding whether
    // the destination exists.
    try transition.reconcilePublished();
    switch (mode) {
        .create => if (capiPathExists(io, live_path)) return error.PathAlreadyExists,
        .replace => {
            try @import("directory_keys.zig").verifyReplacement(alloc, io, live_path, directory_keys);
            if (std.Io.Dir.cwd().openDir(io, live_path, .{ .iterate = true })) |opened| {
                var target = opened;
                defer target.close(io);
                var entries = target.iterate();
                if (try entries.next(io) != null) {
                    var options = db_mod.OpenOptions{ .open_mode = .query_readonly, .primary_only_readonly = true, .exclusive_generation = &transition, .prefer_existing_identity_namespace = true };
                    if (directory_keys) |keys| options.primary_backend.lsm.directory_key = keys.root();
                    var current = try db_mod.DB.open(alloc, live_path, options);
                    defer current.close();
                    var read = try current.core.store.beginReadTxn();
                    defer read.abort();
                    try @import("../storage/lite/embedded_catalog.zig").requireExportCoverage(alloc, &read, false);
                }
            } else |err| if (err != error.FileNotFound) return err;
        },
        .import_into_empty => {
            // The mounted preflight released its read lease. A writer could
            // have committed and closed before we acquired the exclusive lease.
            var options: db_mod.OpenOptions = .{ .open_mode = .query_readonly, .exclusive_generation = &transition, .prefer_existing_identity_namespace = true };
            if (directory_keys) |keys| options.primary_backend.lsm.directory_key = keys.root();
            var current = try db_mod.DB.open(alloc, live_path, options);
            defer current.close();
            if (!try current.isPortableImportTargetEmpty(alloc)) return error.LiteImportTargetNotEmpty;
        },
    }

    // In-memory callers can reuse a parsed archive. Streaming callers retain
    // the same catalog while filling the unpublished generation.
    const parse_here = @TypeOf(source) == []const u8;
    var parsed = if (parse_here) try @import("database_backup.zig").parse(alloc, source) else {};
    defer if (parse_here) parsed.deinit();
    const archive = if (parse_here) &parsed else source;
    var staged = try transition.beginStaging();
    defer staged.deinit();
    {
        var options = db_mod.OpenOptions{ .staged_generation = &staged, .identity_namespace = archive.rootIdentity() };
        if (directory_keys) |keys| options.primary_backend.lsm.directory_key = keys.root();
        if (@TypeOf(archive) == *@import("database_backup.zig").StreamArchive)
            try @import("database_backup.zig").stageStream(archive, alloc, null, staged.path(), options, directory_keys);
        @import("../storage/lite/portable_restore.zig").configureUnpublishedIndexes(&options, @TypeOf(archive) == *@import("database_backup.zig").StreamArchive);
        var db = try db_mod.DB.open(alloc, staged.path(), options);
        defer db.close();
        try @import("database_backup.zig").populate(alloc, &db, null, staged.path(), archive, directory_keys);
    }
    if (@TypeOf(archive) == *@import("database_backup.zig").StreamArchive) try archive.checkUnchanged();
    const outcome = if (mode == .create) try staged.publishNew() else try staged.publish();
    switch (outcome) {
        .durable => {},
        .durability_uncertain => {
            std.log.err("directory restore published but crash durability could not be confirmed path={s}", .{live_path});
            return error.DurabilityOutcomeUnknown;
        },
    }
}

test "capi mounted directory import rechecks writer commits under its publication lease" {
    const a = std.testing.allocator;
    var dir = try TestDirectory.init("mounted-restore");
    defer dir.cleanup();
    {
        var before = try db_mod.DB.open(a, dir.path(), .{});
        defer before.close();
        try std.testing.expect(try before.isPortableImportTargetEmpty(a));
    }
    const invalid_archive: []const u8 = "";
    try std.testing.expectError(error.InvalidBackupRequest, restoreDatabaseArchiveToDirectory(a, std.testing.io, dir.path(), invalid_archive, .import_into_empty, null));
    {
        var writer = try db_mod.DB.open(a, dir.path(), .{});
        defer writer.close();
        try writer.batch(.{ .writes = &.{.{ .key = "concurrent", .value = "{}" }}, .sync_level = .write });
    }
    try std.testing.expectError(error.LiteImportTargetNotEmpty, restoreDatabaseArchiveToDirectory(a, std.testing.io, dir.path(), invalid_archive, .import_into_empty, null));
}

test "capi directory restore coordinates with open handles and publishes atomically without retiring its source" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(parent);
    const dest = try std.fmt.allocPrintSentinel(a, "{s}/dest", .{parent}, 0);
    defer a.free(dest);
    const nested = try std.fmt.allocPrintSentinel(a, "{s}/dest/input.afb", .{parent}, 0);
    defer a.free(nested);
    const source = try std.fmt.allocPrintSentinel(a, "{s}/dest.afb", .{parent}, 0);
    defer a.free(source);
    {
        var db: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(dest, null, &db));
        defer antfly_db_close(db);
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_backup_file(db, nested, .fromSlice("")));
        const writes = [_]capi.WriteIntent{.{ .key = .fromSlice("key"), .value = .fromSlice("{\"note\":\"newer\"}") }};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch(db, &writes, 1, null, 0, 1, 0));
    }
    const bytes = try tmp.dir.readFileAlloc(io, "dest/input.afb", a, .limited(1 << 20));
    defer a.free(bytes);
    var report: capi.Buffer = .{};
    defer antfly_buffer_free(&report);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_restore_backup_file_json(dest, null, nested, true, &report));
    try std.testing.expect(report.ptr == null);
    const preserved = try tmp.dir.readFileAlloc(io, "dest/input.afb", a, .limited(1 << 20));
    defer a.free(preserved);
    try std.testing.expectEqualSlices(u8, bytes, preserved);
    try tmp.dir.rename("dest/input.afb", tmp.dir, "dest.afb", io);
    {
        var db: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(dest, null, &db));
        defer antfly_db_close(db);
        try std.testing.expectEqual(capi.ErrorCode.busy, antfly_restore_backup_file_json(dest, null, source, true, &report));
        var value: capi.Buffer = .{};
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_lookup_json(db, .fromSlice("key"), &value));
        defer antfly_buffer_free(&value);
        try std.testing.expect(std.mem.indexOf(u8, value.ptr.?[0..value.len], "newer") != null);
    }
    if (builtin.os.tag == .linux or builtin.os.tag == .macos) {
        // The archive bytes occupy the file that Lite would atomically replace.
        const lite = try std.fmt.allocPrintSentinel(a, "{s}/dest.aflite", .{parent}, 0);
        defer a.free(lite);
        try tmp.dir.rename("dest.afb", tmp.dir, "dest.aflite", io);
        try tmp.dir.symLink(io, "dest.aflite", "dest.afb", .{});
        const options = capi.OpenOptions{ .storage_kind = capi.storage_kind_lite };
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_restore_backup_file_json(lite, &options, source, true, &report));
        try std.testing.expect(report.ptr == null);
        const retained = try tmp.dir.readFileAlloc(io, "dest.afb", a, .limited(1 << 20));
        defer a.free(retained);
        try std.testing.expectEqualSlices(u8, bytes, retained);
    }
    // An unrelated sibling with the same prefix is a valid replacement source.
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_restore_backup_file_json(dest, null, source, true, &report));
    try std.testing.expect(report.len > 0);
}

pub const EncryptedDirectoryRestore = struct {
    source_sha256: ?[32]u8 = null,
    dest_path: []const u8,
    backup_path: []const u8,
    archive_keyring: []const u8,
    owner: []const u8,
    directory_keyring: []const u8,
    authority: ?Authority = null,

    pub const Authority = struct {
        config_json: []const u8,
        signing_secret: []const u8,
    };
};

/// Restore an embedded AFE image into a fresh protected directory.
pub fn restoreEncryptedDatabasePathToDirectory(
    alloc: Allocator,
    io: std.Io,
    options: EncryptedDirectoryRestore,
) !void {
    const engine = @import("../storage/engine_dispatch.zig").implementation;
    // Keep staging and index activation in the same storage owner. Its
    // database and index handles cannot be operated on by the CLI consumer.
    if (comptime engine.enabled) return engine.call("restoreEncryptedDatabasePathToDirectory", .{ alloc, io, options });
    var input: @import("database_backup.zig").EncryptedInput = undefined;
    try input.init(alloc, io, options.backup_path, options.archive_keyring, options.source_sha256);
    defer input.deinit(alloc, io);
    const authority = if (options.authority) |credentials|
        try @import("protected_tables.zig").Mount.init(alloc, credentials.config_json, credentials.signing_secret)
    else
        null;
    defer if (authority) |mount| mount.deinit();
    try input.archive.authorizeProtected(authority);

    const keys = try @import("directory_keys.zig").Mount.init(alloc, .{
        .owner = options.owner,
        .keyring_path = options.directory_keyring,
        .index_format = @import("../common/directory_key.zig").IndexFormat.current,
    });
    defer keys.deinit();
    try restoreDatabaseArchiveToDirectory(alloc, io, options.dest_path, &input.archive, .create, keys);
}

test "capi directory keyring rejects a primary-only owner without modifying its envelope" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const parent = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(parent);
    const source = try std.fmt.allocPrintSentinel(a, "{s}/source", .{parent}, 0);
    defer a.free(source);
    const keyring = try std.fmt.allocPrintSentinel(a, "{s}/keys.json", .{parent}, 0);
    defer a.free(keyring);
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"source","keys":[{"id":"source","key":"1111111111111111111111111111111111111111111111111111111111111111"}]}
    });
    var previous = try resolveOpenOptions(null);
    previous.directory_keys = .{ .keyring_path = keyring, .owner = "original", .index_format = .primary };
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, openGenericHandle(source, previous, false, &handle));
    antfly_db_close(handle);

    const manifest = "source/directory.key";
    const before = try tmp.dir.readFileAlloc(io, manifest, a, .limited(32 * 1024));
    defer a.free(before);
    const readonly = capi.OpenOptions{ .storage_kind = capi.storage_kind_directory, .open_mode = capi.open_mode_readonly };
    handle = null;
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_open_with_keyring(source, "original", keyring, &readonly, &handle));
    try std.testing.expect(handle == null);
    try std.testing.expect(std.mem.indexOf(u8, std.mem.span(antfly_last_error_detail()), "LsmDirectoryIndexProtectionRequired") != null);
    const after = try tmp.dir.readFileAlloc(io, manifest, a, .limited(32 * 1024));
    defer a.free(after);
    try std.testing.expectEqualSlices(u8, before, after);
}

pub fn restorePortableBackupPathToDirectory(
    alloc: Allocator,
    io: std.Io,
    dest_path: []const u8,
    backup_path: []const u8,
    replace: bool,
) !void {
    if (!std.mem.endsWith(u8, backup_path, ".afb")) return error.InvalidArgument;
    var backup: @import("database_backup.zig").PlainInput = undefined;
    try backup.init(alloc, io, backup_path);
    defer backup.deinit(io);
    if (replace) try requireExternalRestoreSource(alloc, io, dest_path, backup_path);
    try restoreDatabaseArchiveToDirectory(alloc, io, dest_path, &backup.archive, if (replace) .replace else .create, null);
}

pub fn restorePortableBackupPathToLiteFile(
    alloc: Allocator,
    io: std.Io,
    dest_path: []const u8,
    backup_path: []const u8,
    replace: bool,
) !void {
    if (!std.mem.endsWith(u8, backup_path, ".afb")) return error.InvalidArgument;
    var backup: @import("database_backup.zig").PlainInput = undefined;
    try backup.init(alloc, io, backup_path);
    defer backup.deinit(io);
    if (replace) try requireExternalRestoreSource(alloc, io, dest_path, backup_path);
    try restorePortableSourceToLiteFile(alloc, io, null, dest_path, replace, &backup.archive, null, null);
}

pub fn restorePortableSourceToLiteFile(
    alloc: Allocator,
    io: std.Io,
    backend_runtime: ?*db_mod.background_runtime.BackendRuntime,
    dest_path: []const u8,
    replace: bool,
    context: anytype,
    comptime populate: anytype,
    cancel: ?*const antfly.storage_maintenance.CancelToken,
) !void {
    if (!lite_backend.isAflitePath(dest_path)) return error.InvalidArgument;
    if (cancel) |token| try token.check();

    const dest_exists = capiPathExists(io, dest_path);
    if (dest_exists and !replace) return error.PathAlreadyExists;

    var dest_lock = try antfly.lite.native.lockWriterPathWithIo(alloc, io, dest_path);
    defer dest_lock.close();

    if (!dest_exists and !replace and capiPathExists(io, dest_path)) return error.PathAlreadyExists;
    // Authenticate the destination before writing any portable plaintext to
    // scratch. A protected database can be restored via its mounted handle.
    if (replace) _ = try antfly.lite.native.replacementGenerationKey(alloc, io, dest_path, null);

    const staged = try lite_restore_staging.PrivateRestoreFile.create(alloc, io, dest_path);
    defer staged.deinit(alloc, io);

    {
        var backend = try lite_backend.Handle.createWithOptions(alloc, staged.path, .{
            .exclusive = true,
            .io = io,
        });
        defer backend.deinit();

        const archive_mod = @import("database_backup.zig");
        const streaming = @TypeOf(context) == *archive_mod.StreamArchive;
        var parsed = if (streaming) {} else try archive_mod.parse(alloc, context);
        defer if (!streaming) parsed.deinit();
        const archive = if (streaming) context else &parsed;
        var opts = db_mod.OpenOptions{
            .open_mode = .writer,
            .backend_runtime = backend_runtime,
            .identity_namespace = archive.rootIdentity(),
            .prefer_existing_identity_namespace = false,
        };
        // A caller-supplied std.Io runtime may be cooperative (VoprIo) rather
        // than backed by std.Io.Threaded. Restore is synchronous, so it must
        // not select the executor variant that requires an owned Threaded
        // implementation merely because the runtime exposes an Io interface.
        if (backend_runtime != null) opts.executor = .{ .backend = .manual };
        try backend.configureDbOpenOptions(&opts);
        if (streaming) {
            try archive_mod.activateStream(archive, alloc, &backend, staged.path, opts);
        } else {
            var db = try db_mod.DB.open(alloc, staged.path, opts);
            defer db.close();
            if (comptime @TypeOf(populate) == @TypeOf(null)) {
                try archive_mod.populate(alloc, &db, &backend, db.core.path, archive, null);
            } else {
                try populate(context, alloc, &db, &backend, io);
            }
        }
    }

    if (cancel) |token| try token.check();

    {
        // The populated temporary inode has no remaining borrowers. Bind its
        // epoch authority to the final name before the rename commit point;
        // publishing the temporary namespace would disable reuse after restore.
        var prepared = try antfly.lite.native.NativeFile.openWithIo(alloc, io, staged.path, .{ .externally_locked = true });
        defer prepared.close();
        try prepared.preparePrivatePublication(dest_path);
    }

    if (@TypeOf(context) == *@import("database_backup.zig").StreamArchive) try context.checkUnchanged();
    try capiRenameFilePath(io, staged.path, dest_path);
    lite_restore_staging.confirmPublishedFileDurability(io, dest_path) catch |err| {
        std.log.err(
            "Lite restore published but crash durability could not be confirmed path={s} class={s}",
            .{ dest_path, @errorName(err) },
        );
        return error.DurabilityOutcomeUnknown;
    };
}

pub fn capiPathExists(io: std.Io, path: []const u8) bool {
    if (std.fs.path.isAbsolute(path)) {
        std.Io.Dir.accessAbsolute(io, path, .{}) catch return false;
    } else {
        std.Io.Dir.cwd().access(io, path, .{}) catch return false;
    }
    return true;
}

pub fn capiDeleteFileIfExists(io: std.Io, path: []const u8) !void {
    capiDeleteFilePath(io, path) catch |err| switch (err) {
        error.FileNotFound => {},
        else => return err,
    };
}

pub fn capiRenameFilePath(io: std.Io, old_path: []const u8, new_path: []const u8) !void {
    if (std.fs.path.isAbsolute(old_path) or std.fs.path.isAbsolute(new_path)) {
        try std.Io.Dir.renameAbsolute(old_path, new_path, io);
    } else {
        try std.Io.Dir.rename(std.Io.Dir.cwd(), old_path, std.Io.Dir.cwd(), new_path, io);
    }
}

pub fn capiDeleteFilePath(io: std.Io, path: []const u8) !void {
    if (std.fs.path.isAbsolute(path)) {
        try std.Io.Dir.deleteFileAbsolute(io, path);
    } else {
        try std.Io.Dir.cwd().deleteFile(io, path);
    }
}

pub fn antfly_db_set_readable_lease_hook(
    handle_ptr: ?*anyopaque,
    group_id: u64,
    callback_ctx: ?*anyopaque,
    callback: ?ReadableLeaseHookFn,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_set_readable_lease_hook), .{ .name = "antfly_db_set_readable_lease_hook" }), .{ handle_ptr, group_id, callback_ctx, callback });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .exclusive) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if (callback) |hook| {
        handle.readable_lease_hook = .{
            .group_id = group_id,
            .callback_ctx = callback_ctx,
            .callback = hook,
        };
    } else {
        handle.readable_lease_hook = null;
    }
    return .ok;
}

pub fn antfly_buffer_free(buffer: ?*capi.Buffer) callconv(.c) void {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_buffer_free), .{ .name = "antfly_buffer_free" }), .{buffer});
    const out = buffer orelse return;
    freeRawBuffer(out.ptr, out.len);
    out.* = .{};
}

pub fn wipeBufferBytes(buffer: capi.Buffer) void {
    if (buffer.ptr == null or buffer.len == 0) return;
    std.crypto.secureZero(u8, buffer.ptr.?[0..buffer.len]);
}

pub fn antfly_buffer_free_zero(buffer: ?*capi.Buffer) callconv(.c) void {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_buffer_free_zero), .{ .name = "antfly_buffer_free_zero" }), .{buffer});
    const out = buffer orelse return;
    wipeBufferBytes(out.*);
    antfly_buffer_free(out);
}

pub fn antfly_dense_search_result_free(result: *capi.DenseSearchResult) callconv(.c) void {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_dense_search_result_free), .{ .name = "antfly_dense_search_result_free" }), .{result});
    if (result.hits_ptr) |hits_ptr| {
        const hits = hits_ptr[0..result.hit_count];
        for (hits) |hit| {
            if (hit.id_ptr != null and hit.id_len > 0) {
                std.heap.c_allocator.free(hit.id_ptr.?[0..hit.id_len]);
            }
        }
        std.heap.c_allocator.free(hits);
    }
    result.* = .{};
}

pub fn antfly_packed_dense_search_result_free(result: *capi.PackedDenseSearchResult) callconv(.c) void {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_packed_dense_search_result_free), .{ .name = "antfly_packed_dense_search_result_free" }), .{result});
    if (result.hits_ptr) |hits_ptr| {
        const hits = hits_ptr[0..result.hit_count];
        std.heap.c_allocator.free(hits);
    }
    if (result.ids_ptr != null and result.ids_len > 0) {
        std.heap.c_allocator.free(result.ids_ptr.?[0..result.ids_len]);
    }
    result.* = .{};
}

pub fn packDenseHits(
    total_hits: u32,
    ids: []const []const u8,
    scores: []const f32,
    identity_read_generation: u64,
    out_result: *capi.PackedDenseSearchResult,
) !void {
    std.debug.assert(ids.len == scores.len);

    const alloc = std.heap.c_allocator;
    const hits = try alloc.alloc(capi.PackedDenseSearchHit, ids.len);
    errdefer alloc.free(hits);

    var ids_len: usize = 0;
    for (ids) |id| ids_len += id.len;
    const ids_blob = try alloc.alloc(u8, ids_len);
    errdefer alloc.free(ids_blob);

    var cursor: usize = 0;
    for (ids, scores, 0..) |id, score, i| {
        @memcpy(ids_blob[cursor..][0..id.len], id);
        hits[i] = .{
            .id_offset = cursor,
            .id_len = id.len,
            .score = score,
        };
        cursor += id.len;
    }

    out_result.* = .{
        .hits_ptr = if (hits.len > 0) hits.ptr else null,
        .hit_count = hits.len,
        .total_hits = total_hits,
        .ids_ptr = if (ids_blob.len > 0) ids_blob.ptr else null,
        .ids_len = ids_blob.len,
        .identity_read_generation = identity_read_generation,
    };
}

pub const DenseOwnedResult = struct {
    alloc: Allocator,
    total_hits: u32,
    ids: [][]const u8,
    scores: []f32,
    identity_read_generation: u64,

    pub fn deinit(self: *DenseOwnedResult) void {
        for (self.ids) |id| self.alloc.free(id);
        if (self.ids.len > 0) self.alloc.free(self.ids);
        if (self.scores.len > 0) self.alloc.free(self.scores);
        self.* = undefined;
    }
};

pub const DenseOwnedProfile = struct {
    result: DenseOwnedResult,
    total_ns: u64 = 0,
    index_lookup_ns: u64 = 0,
    search_ns: u64 = 0,
    hits_ns: u64 = 0,
    fallback_ns: u64 = 0,
    hbc_total_ns: u64 = 0,
    hbc_setup_ns: u64 = 0,
    hbc_root_load_ns: u64 = 0,
    hbc_node_cache_miss_ns: u64 = 0,
    hbc_node_cache_misses: u64 = 0,
    hbc_quantized_cache_miss_ns: u64 = 0,
    hbc_quantized_cache_misses: u64 = 0,
    hbc_child_expand_ns: u64 = 0,
    hbc_leaf_score_ns: u64 = 0,
    hbc_rerank_ns: u64 = 0,
    hbc_rerank_vector_load_ns: u64 = 0,
    hbc_rerank_distance_ns: u64 = 0,
    hbc_nodes_visited: u64 = 0,
    hbc_leaves_explored: u64 = 0,
    hbc_reranked_vectors: u64 = 0,
    hit_count: u32 = 0,
    total_hits: u32 = 0,
    used_fast_path: bool = false,

    pub fn deinit(self: *DenseOwnedProfile) void {
        self.result.deinit();
        self.* = undefined;
    }

    pub fn takeResult(self: *DenseOwnedProfile) DenseOwnedResult {
        const result = self.result;
        self.result = .{
            .alloc = result.alloc,
            .total_hits = 0,
            .ids = &.{},
            .scores = &.{},
            .identity_read_generation = result.identity_read_generation,
        };
        return result;
    }
};

pub const DenseResolvedHit = struct {
    id: []u8,
    score: f32,
};

pub const DenseResolvedHits = struct {
    alloc: Allocator,
    total_hits: u32,
    hits: []DenseResolvedHit,

    pub fn deinit(self: *DenseResolvedHits) void {
        for (self.hits) |hit| self.alloc.free(hit.id);
        if (self.hits.len > 0) self.alloc.free(self.hits);
        self.* = undefined;
    }
};

pub const DenseWireOwnedProfile = struct {
    out: capi.Buffer = .{},
    total_ns: u64 = 0,
    decode_ns: u64 = 0,
    search_ns: u64 = 0,
    resolve_ns: u64 = 0,
    encode_ns: u64 = 0,
    fallback_ns: u64 = 0,
    hbc_total_ns: u64 = 0,
    hbc_setup_ns: u64 = 0,
    hbc_root_load_ns: u64 = 0,
    hbc_node_cache_miss_ns: u64 = 0,
    hbc_node_cache_misses: u64 = 0,
    hbc_quantized_cache_miss_ns: u64 = 0,
    hbc_quantized_cache_misses: u64 = 0,
    hbc_child_expand_ns: u64 = 0,
    hbc_leaf_score_ns: u64 = 0,
    hbc_rerank_ns: u64 = 0,
    hbc_rerank_vector_load_ns: u64 = 0,
    hbc_rerank_distance_ns: u64 = 0,
    hbc_nodes_visited: u64 = 0,
    hbc_leaves_explored: u64 = 0,
    hbc_reranked_vectors: u64 = 0,
    hit_count: u32 = 0,
    total_hits: u32 = 0,
    used_fast_path: bool = false,
};

pub fn resolveDenseHitsFromProfiled(
    alloc: Allocator,
    entry: anytype,
    results: *hbc.ProfiledSearchResults,
    limit: u32,
    offset: u32,
) !DenseResolvedHits {
    const raw_hits = results.results.getHits();
    const start: u32 = @min(offset, @as(u32, @intCast(raw_hits.len)));
    const end: u32 = @min(start + limit, @as(u32, @intCast(raw_hits.len)));
    const sliced_hits = raw_hits[@intCast(start)..@intCast(end)];

    const resolved = try alloc.alloc(DenseResolvedHit, sliced_hits.len);
    errdefer alloc.free(resolved);
    var resolved_count: usize = 0;
    errdefer {
        for (resolved[0..resolved_count]) |hit| alloc.free(hit.id);
    }

    for (sliced_hits, 0..) |hit, i| {
        const result_index: usize = @as(usize, @intCast(start)) + i;
        const id = if (results.results.takeMetadata(result_index)) |metadata|
            metadata
        else
            (try entry.index.getMetadata(hit.vector_id)) orelse return error.Internal;
        resolved[i] = .{
            .id = id,
            .score = vector_mod.similarityFromDistance(hit.distance, entry.metric),
        };
        resolved_count += 1;
    }

    return .{
        .alloc = alloc,
        .total_hits = @intCast(raw_hits.len),
        .hits = resolved,
    };
}

pub fn packResolvedDenseHits(
    resolved: *DenseResolvedHits,
    identity_read_generation: u64,
    out_result: *capi.PackedDenseSearchResult,
) !void {
    const alloc = std.heap.c_allocator;
    const hits = try alloc.alloc(capi.PackedDenseSearchHit, resolved.hits.len);
    errdefer alloc.free(hits);

    var ids_len: usize = 0;
    for (resolved.hits) |hit| ids_len += hit.id.len;
    const ids_blob = try alloc.alloc(u8, ids_len);
    errdefer alloc.free(ids_blob);

    var cursor: usize = 0;
    for (resolved.hits, 0..) |hit, i| {
        @memcpy(ids_blob[cursor..][0..hit.id.len], hit.id);
        hits[i] = .{
            .id_offset = cursor,
            .id_len = hit.id.len,
            .score = hit.score,
        };
        cursor += hit.id.len;
    }

    out_result.* = .{
        .hits_ptr = if (hits.len > 0) hits.ptr else null,
        .hit_count = hits.len,
        .total_hits = resolved.total_hits,
        .ids_ptr = if (ids_blob.len > 0) ids_blob.ptr else null,
        .ids_len = ids_blob.len,
        .identity_read_generation = identity_read_generation,
    };
}

pub fn encodeResolvedDenseWireResponse(
    resolved: *DenseResolvedHits,
    identity_read_generation: u64,
) !capi.Buffer {
    const header_len: usize = 4 + 2 + 2 + 4 + 4 + 4;
    const hits_len: usize = resolved.hits.len * @sizeOf(search_wire.PackedHit);
    var ids_len: usize = 0;
    for (resolved.hits) |hit| ids_len += hit.id.len;
    const total_len = header_len + hits_len + ids_len + @sizeOf(u64);
    const out = try std.heap.c_allocator.alloc(u8, total_len);
    errdefer std.heap.c_allocator.free(out);

    var cursor: usize = 0;
    std.mem.writeInt(u32, out[cursor..][0..4], search_wire.magic, .little);
    cursor += 4;
    std.mem.writeInt(u16, out[cursor..][0..2], search_wire.version, .little);
    cursor += 2;
    std.mem.writeInt(u16, out[cursor..][0..2], @backingInt(search_wire.Op.dense_search), .little);
    cursor += 2;
    std.mem.writeInt(u32, out[cursor..][0..4], resolved.total_hits, .little);
    cursor += 4;
    std.mem.writeInt(u32, out[cursor..][0..4], @intCast(resolved.hits.len), .little);
    cursor += 4;
    std.mem.writeInt(u32, out[cursor..][0..4], @intCast(ids_len), .little);
    cursor += 4;

    var id_cursor: u32 = 0;
    for (resolved.hits) |hit| {
        std.mem.writeInt(u32, out[cursor..][0..4], id_cursor, .little);
        cursor += 4;
        std.mem.writeInt(u16, out[cursor..][0..2], @intCast(hit.id.len), .little);
        cursor += 2;
        std.mem.writeInt(u16, out[cursor..][0..2], 0, .little);
        cursor += 2;
        std.mem.writeInt(u32, out[cursor..][0..4], @bitCast(hit.score), .little);
        cursor += 4;
        id_cursor += @intCast(hit.id.len);
    }

    for (resolved.hits) |hit| {
        @memcpy(out[cursor..][0..hit.id.len], hit.id);
        cursor += hit.id.len;
    }
    std.mem.writeInt(u64, out[cursor..][0..8], identity_read_generation, .little);

    return .{ .ptr = out.ptr, .len = out.len };
}

pub fn searchDensePackedFast(
    handle: *Handle,
    index_name: []const u8,
    vector: []const f32,
    k: u32,
    limit: u32,
    offset: u32,
    identity_read_generation: u64,
    out_result: *capi.PackedDenseSearchResult,
) !bool {
    if (handle.database().*.core.schema != null and handle.database().*.core.schema.?.ttl_duration_ns != 0) return false;
    const entry = handle.database().*.core.index_manager.denseIndex(index_name) orelse return false;
    if (entry.chunk_name != null) return false;

    var profiled = try entry.index.searchProfiledRequest(.{
        .query = vector,
        .k = k,
    });
    defer profiled.results.deinit();

    var resolved = try resolveDenseHitsFromProfiled(handle.alloc, entry, &profiled, limit, offset);
    defer resolved.deinit();
    try packResolvedDenseHits(&resolved, identity_read_generation, out_result);
    return true;
}

pub fn searchDenseWireFast(
    handle: *Handle,
    index_name: []const u8,
    vector: []const f32,
    k: u32,
    limit: u32,
    offset: u32,
    identity_read_generation: u64,
) !?capi.Buffer {
    if (handle.database().*.core.schema != null and handle.database().*.core.schema.?.ttl_duration_ns != 0) return null;
    const entry = handle.database().*.core.index_manager.denseIndex(index_name) orelse return null;
    if (entry.chunk_name != null) return null;

    var profiled = try entry.index.searchProfiledRequest(.{
        .query = vector,
        .k = k,
    });
    defer profiled.results.deinit();

    var resolved = try resolveDenseHitsFromProfiled(handle.alloc, entry, &profiled, limit, offset);
    defer resolved.deinit();
    return try encodeResolvedDenseWireResponse(&resolved, identity_read_generation);
}

pub fn searchDenseWireOwnedProfiled(
    handle: *Handle,
    request_buf: []const u8,
) !DenseWireOwnedProfile {
    const total_start = monotonicNowNs();

    const decode_start = monotonicNowNs();
    var req = try search_wire.decodeDenseRequest(handle.alloc, request_buf);
    defer search_wire.freeDenseRequest(handle.alloc, &req);
    const decode_end = monotonicNowNs();
    const identity_read_generation = try currentIdentityReadGenerationForHandle(handle, null);

    if (handle.database().*.core.schema == null or handle.database().*.core.schema.?.ttl_duration_ns == 0) {
        if (handle.database().*.core.index_manager.denseIndex(req.index_name)) |entry| {
            if (entry.chunk_name == null) {
                const search_start = monotonicNowNs();
                var profiled = try entry.index.searchProfiledRequest(.{
                    .query = req.vector,
                    .k = req.k,
                });
                defer profiled.results.deinit();
                const search_end = monotonicNowNs();

                const resolve_start = monotonicNowNs();
                var resolved = try resolveDenseHitsFromProfiled(handle.alloc, entry, &profiled, req.limit, req.offset);
                defer resolved.deinit();
                const resolve_end = monotonicNowNs();

                const encode_start = monotonicNowNs();
                const out = try encodeResolvedDenseWireResponse(&resolved, identity_read_generation);
                const encode_end = monotonicNowNs();

                return .{
                    .out = out,
                    .total_ns = @intCast(encode_end - total_start),
                    .decode_ns = @intCast(decode_end - decode_start),
                    .search_ns = @intCast(search_end - search_start),
                    .resolve_ns = @intCast(resolve_end - resolve_start),
                    .encode_ns = @intCast(encode_end - encode_start),
                    .fallback_ns = 0,
                    .hbc_total_ns = profiled.profile.total_ns,
                    .hbc_setup_ns = profiled.profile.setup_ns,
                    .hbc_root_load_ns = profiled.profile.root_load_ns,
                    .hbc_node_cache_miss_ns = profiled.profile.node_cache_miss_ns,
                    .hbc_node_cache_misses = profiled.profile.node_cache_misses,
                    .hbc_quantized_cache_miss_ns = profiled.profile.quantized_cache_miss_ns,
                    .hbc_quantized_cache_misses = profiled.profile.quantized_cache_misses,
                    .hbc_child_expand_ns = profiled.profile.child_expand_ns,
                    .hbc_leaf_score_ns = profiled.profile.leaf_score_ns,
                    .hbc_rerank_ns = profiled.profile.rerank_ns,
                    .hbc_rerank_vector_load_ns = profiled.profile.rerank_vector_load_ns,
                    .hbc_rerank_distance_ns = profiled.profile.rerank_distance_ns,
                    .hbc_nodes_visited = profiled.profile.nodes_visited,
                    .hbc_leaves_explored = profiled.profile.leaves_explored,
                    .hbc_reranked_vectors = profiled.profile.reranked_vectors,
                    .hit_count = @intCast(resolved.hits.len),
                    .total_hits = resolved.total_hits,
                    .used_fast_path = true,
                };
            }
        }
    }

    const fallback_start = monotonicNowNs();
    var owned = try searchDenseOwned(handle, req.index_name, req.vector, req.k, req.limit, req.offset);
    defer owned.deinit();
    const fallback_end = monotonicNowNs();

    const encode_start = monotonicNowNs();
    const out = try search_wire.encodeDenseResponseAtGeneration(owned.total_hits, owned.ids, owned.scores, owned.identity_read_generation);
    const encode_end = monotonicNowNs();

    return .{
        .out = out,
        .total_ns = @intCast(encode_end - total_start),
        .decode_ns = @intCast(decode_end - decode_start),
        .search_ns = 0,
        .resolve_ns = 0,
        .encode_ns = @intCast(encode_end - encode_start),
        .fallback_ns = @intCast(fallback_end - fallback_start),
        .hbc_total_ns = 0,
        .hbc_setup_ns = 0,
        .hbc_root_load_ns = 0,
        .hbc_node_cache_miss_ns = 0,
        .hbc_node_cache_misses = 0,
        .hbc_quantized_cache_miss_ns = 0,
        .hbc_quantized_cache_misses = 0,
        .hbc_child_expand_ns = 0,
        .hbc_leaf_score_ns = 0,
        .hbc_rerank_ns = 0,
        .hbc_rerank_vector_load_ns = 0,
        .hbc_rerank_distance_ns = 0,
        .hbc_nodes_visited = 0,
        .hbc_leaves_explored = 0,
        .hbc_reranked_vectors = 0,
        .hit_count = @intCast(owned.ids.len),
        .total_hits = owned.total_hits,
        .used_fast_path = false,
    };
}

pub fn searchDenseOwned(
    handle: *Handle,
    index_name: []const u8,
    vector: []const f32,
    k: u32,
    limit: u32,
    offset: u32,
) !DenseOwnedResult {
    var profiled = try searchDenseOwnedProfiled(handle, index_name, vector, k, limit, offset);
    defer profiled.deinit();
    return profiled.takeResult();
}

pub fn searchDenseOwnedProfiled(
    handle: *Handle,
    index_name: []const u8,
    vector: []const f32,
    k: u32,
    limit: u32,
    offset: u32,
) !DenseOwnedProfile {
    if (vector.len == 0) return error.InvalidArgument;
    const identity_read_generation = try currentIdentityReadGenerationForHandle(handle, null);

    const total_start = monotonicNowNs();
    const lookup_start = monotonicNowNs();
    if (handle.database().*.core.schema == null or handle.database().*.core.schema.?.ttl_duration_ns == 0) {
        if (handle.database().*.core.index_manager.denseIndex(index_name)) |entry| {
            const lookup_end = monotonicNowNs();
            if (entry.chunk_name == null) {
                const search_start = monotonicNowNs();
                var profiled = try entry.index.searchProfiledRequest(.{
                    .query = vector,
                    .k = k,
                });
                defer profiled.results.deinit();
                const search_end = monotonicNowNs();

                const raw_hits = profiled.results.getHits();
                const start: u32 = @min(offset, @as(u32, @intCast(raw_hits.len)));
                const end: u32 = @min(start + limit, @as(u32, @intCast(raw_hits.len)));
                const sliced_hits = raw_hits[@intCast(start)..@intCast(end)];

                const hits_start = monotonicNowNs();
                const ids = try handle.alloc.alloc([]const u8, sliced_hits.len);
                errdefer handle.alloc.free(ids);
                var id_count: usize = 0;
                errdefer {
                    for (ids[0..id_count]) |id| handle.alloc.free(id);
                }

                const scores = try handle.alloc.alloc(f32, sliced_hits.len);
                errdefer handle.alloc.free(scores);

                for (sliced_hits, 0..) |hit, i| {
                    const result_index: usize = @as(usize, @intCast(start)) + i;
                    const id = if (profiled.results.takeMetadata(result_index)) |metadata|
                        metadata
                    else
                        (try entry.index.getMetadata(hit.vector_id)) orelse return error.Internal;
                    ids[i] = id;
                    id_count += 1;
                    scores[i] = hit.distance;
                }
                const hits_end = monotonicNowNs();

                return .{
                    .result = .{
                        .alloc = handle.alloc,
                        .total_hits = @intCast(raw_hits.len),
                        .ids = ids,
                        .scores = scores,
                        .identity_read_generation = identity_read_generation,
                    },
                    .total_ns = @intCast(hits_end - total_start),
                    .index_lookup_ns = @intCast(lookup_end - lookup_start),
                    .search_ns = @intCast(search_end - search_start),
                    .hits_ns = @intCast(hits_end - hits_start),
                    .fallback_ns = 0,
                    .hbc_total_ns = profiled.profile.total_ns,
                    .hbc_setup_ns = profiled.profile.setup_ns,
                    .hbc_root_load_ns = profiled.profile.root_load_ns,
                    .hbc_node_cache_miss_ns = profiled.profile.node_cache_miss_ns,
                    .hbc_node_cache_misses = profiled.profile.node_cache_misses,
                    .hbc_quantized_cache_miss_ns = profiled.profile.quantized_cache_miss_ns,
                    .hbc_quantized_cache_misses = profiled.profile.quantized_cache_misses,
                    .hbc_child_expand_ns = profiled.profile.child_expand_ns,
                    .hbc_leaf_score_ns = profiled.profile.leaf_score_ns,
                    .hbc_rerank_ns = profiled.profile.rerank_ns,
                    .hbc_rerank_vector_load_ns = profiled.profile.rerank_vector_load_ns,
                    .hbc_rerank_distance_ns = profiled.profile.rerank_distance_ns,
                    .hbc_nodes_visited = profiled.profile.nodes_visited,
                    .hbc_leaves_explored = profiled.profile.leaves_explored,
                    .hbc_reranked_vectors = profiled.profile.reranked_vectors,
                    .hit_count = @intCast(sliced_hits.len),
                    .total_hits = @intCast(raw_hits.len),
                    .used_fast_path = true,
                };
            }
        }
    }
    const lookup_end = monotonicNowNs();

    var req: db_mod.types.SearchRequest = .{
        .index_name = index_name,
        .query = .{ .dense_knn = .{
            .vector = vector,
            .k = k,
        } },
        .limit = limit,
        .offset = offset,
        .include_stored = false,
    };

    // The export already ran prepareDenseSearchRequest, so skip the generic
    // lease hook; restamp and retry like the other search paths.
    const fallback_start = monotonicNowNs();
    var result = try runAtStampedGenerationWithOptions(handle, &req, LocalSearchQuery{}, .{ .prepare = false });
    defer result.deinit();
    const fallback_end = monotonicNowNs();
    const fallback_generation = req.identity_read_generation.?;

    const ids = try handle.alloc.alloc([]const u8, result.hits.len);
    errdefer handle.alloc.free(ids);
    var id_count: usize = 0;
    errdefer {
        for (ids[0..id_count]) |id| handle.alloc.free(id);
    }

    const scores = try handle.alloc.alloc(f32, result.hits.len);
    errdefer handle.alloc.free(scores);
    for (result.hits, 0..) |hit, i| {
        ids[i] = try handle.alloc.dupe(u8, hit.id);
        id_count += 1;
        scores[i] = hit.score orelse 0;
    }
    const total_end = monotonicNowNs();
    return .{
        .result = .{
            .alloc = handle.alloc,
            .total_hits = result.total_hits,
            .ids = ids,
            .scores = scores,
            .identity_read_generation = fallback_generation,
        },
        .total_ns = @intCast(total_end - total_start),
        .index_lookup_ns = @intCast(lookup_end - lookup_start),
        .search_ns = 0,
        .hits_ns = 0,
        .fallback_ns = @intCast(fallback_end - fallback_start),
        .hbc_total_ns = 0,
        .hbc_setup_ns = 0,
        .hbc_root_load_ns = 0,
        .hbc_node_cache_miss_ns = 0,
        .hbc_node_cache_misses = 0,
        .hbc_quantized_cache_miss_ns = 0,
        .hbc_quantized_cache_misses = 0,
        .hbc_child_expand_ns = 0,
        .hbc_leaf_score_ns = 0,
        .hbc_rerank_ns = 0,
        .hbc_rerank_vector_load_ns = 0,
        .hbc_rerank_distance_ns = 0,
        .hbc_nodes_visited = 0,
        .hbc_leaves_explored = 0,
        .hbc_reranked_vectors = 0,
        .hit_count = @intCast(result.hits.len),
        .total_hits = result.total_hits,
        .used_fast_path = false,
    };
}

pub fn searchTextMatchOwned(
    handle: *Handle,
    index_name: []const u8,
    field: []const u8,
    text: []const u8,
    analyzer: []const u8,
    boost: f32,
    limit: u32,
    offset: u32,
) !DenseOwnedResult {
    if (field.len == 0 or text.len == 0) return error.InvalidArgument;

    return searchTextOwned(handle, index_name, .{
        .match = .{
            .field = field,
            .text = text,
            .analyzer = if (analyzer.len > 0) analyzer else null,
            .boost = boost,
        },
    }, limit, offset);
}

pub fn searchTextTermOwned(
    handle: *Handle,
    index_name: []const u8,
    field: []const u8,
    term: []const u8,
    boost: f32,
    limit: u32,
    offset: u32,
) !DenseOwnedResult {
    if (field.len == 0 or term.len == 0) return error.InvalidArgument;

    return searchTextOwned(handle, index_name, .{
        .term = .{
            .field = field,
            .term = term,
            .boost = boost,
        },
    }, limit, offset);
}

pub fn searchTextMatchPhraseOwned(
    handle: *Handle,
    index_name: []const u8,
    field: []const u8,
    text: []const u8,
    analyzer: []const u8,
    fuzziness: u16,
    auto: bool,
    boost: f32,
    limit: u32,
    offset: u32,
) !DenseOwnedResult {
    if (field.len == 0 or text.len == 0) return error.InvalidArgument;

    return searchTextOwned(handle, index_name, .{
        .match_phrase = .{
            .field = field,
            .text = text,
            .analyzer = if (analyzer.len > 0) analyzer else null,
            .max_edits = @intCast(fuzziness),
            .auto_fuzzy = auto,
            .boost = boost,
        },
    }, limit, offset);
}

pub fn searchTextOwned(
    handle: *Handle,
    index_name: []const u8,
    query: db_mod.types.Query,
    limit: u32,
    offset: u32,
) !DenseOwnedResult {
    // An empty index name aliases the default full-text index, matching the
    // server's public-query resolution (see api/tables.zig). A name that
    // does not resolve to an existing index still fails inside
    // executeLocalSearch below.
    const resolved_index_name = if (index_name.len == 0) tables_api.default_full_text_index_name else index_name;

    var req: db_mod.types.SearchRequest = .{
        .index_name = resolved_index_name,
        .query = query,
        .limit = limit,
        .offset = offset,
        .include_stored = false,
    };
    var result = try runAtStampedGeneration(handle, &req, LocalSearchQuery{});
    defer result.deinit();
    const identity_read_generation = req.identity_read_generation.?;

    const ids = try handle.alloc.alloc([]const u8, result.hits.len);
    errdefer handle.alloc.free(ids);
    var id_count: usize = 0;
    errdefer {
        for (ids[0..id_count]) |id| handle.alloc.free(id);
    }

    const scores = try handle.alloc.alloc(f32, result.hits.len);
    errdefer handle.alloc.free(scores);
    for (result.hits, 0..) |hit, i| {
        ids[i] = try handle.alloc.dupe(u8, hit.id);
        id_count += 1;
        scores[i] = hit.score orelse 0;
    }

    return .{
        .alloc = handle.alloc,
        .total_hits = result.total_hits,
        .ids = ids,
        .scores = scores,
        .identity_read_generation = identity_read_generation,
    };
}

pub fn antfly_scan_hash_result_free(result: *capi.ScanHashResult) callconv(.c) void {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_scan_hash_result_free), .{ .name = "antfly_scan_hash_result_free" }), .{result});
    if (result.entries_ptr) |entries_ptr| {
        const entries = entries_ptr[0..result.entry_count];
        for (entries) |entry| {
            if (entry.id_ptr != null and entry.id_len > 0) {
                std.heap.c_allocator.free(entry.id_ptr.?[0..entry.id_len]);
            }
        }
        std.heap.c_allocator.free(entries);
    }
    result.* = .{};
}

pub fn antfly_db_begin_transaction_with_id(
    handle_ptr: ?*anyopaque,
    txn_id_ptr: ?*const [16]u8,
    timestamp_ns: u64,
    participants_ptr: ?[*]const capi.Slice,
    participant_count: usize,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_begin_transaction_with_id), .{ .name = "antfly_db_begin_transaction_with_id" }), .{ handle_ptr, txn_id_ptr, timestamp_ns, participants_ptr, participant_count });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const txn_id = txn_id_ptr orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": transaction ID pointer must not be null");
    beginWithIdAndParticipants(handle, txn_id.*, timestamp_ns, participants_ptr, participant_count) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_write_transaction(
    handle_ptr: ?*anyopaque,
    txn_id_ptr: ?*const [16]u8,
    writes_ptr: ?[*]const capi.WriteIntent,
    write_count: usize,
    predicates_ptr: ?[*]const capi.VersionPredicate,
    predicate_count: usize,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_write_transaction), .{ .name = "antfly_db_write_transaction" }), .{ handle_ptr, txn_id_ptr, writes_ptr, write_count, predicates_ptr, predicate_count });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const txn_id = txn_id_ptr orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": transaction ID pointer must not be null");
    if ((write_count > 0 and writes_ptr == null) or (predicate_count > 0 and predicates_ptr == null)) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": write and predicate pointers must not be null when their counts are nonzero");
    writeIntentsInternal(handle, txn_id.*, writes_ptr, write_count, predicates_ptr, predicate_count) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_batch(
    handle_ptr: ?*anyopaque,
    writes_ptr: ?[*]const capi.WriteIntent,
    write_count: usize,
    predicates_ptr: ?[*]const capi.VersionPredicate,
    predicate_count: usize,
    timestamp_ns: u64,
    sync_level: u8,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_batch), .{ .name = "antfly_db_batch" }), .{ handle_ptr, writes_ptr, write_count, predicates_ptr, predicate_count, timestamp_ns, sync_level });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if ((write_count > 0 and writes_ptr == null) or (predicate_count > 0 and predicates_ptr == null)) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": write and predicate pointers must not be null when their counts are nonzero");
    const receipt_scope = beginOutcomeReceipts(guard.lock_handle);
    defer receipt_scope.end();
    var primary_committed = false;
    batchInternalWithWriterLaneHook(handle, writes_ptr, write_count, predicates_ptr, predicate_count, timestamp_ns, sync_level, &primary_committed, writerLaneHookFromGuard(&guard)) catch |err| return batchFailureCode(err, primary_committed);
    return .ok;
}

/// `antfly_db_batch` that also returns the outcome receipt in the same call,
/// like `antfly_db_batch_json_with_receipt`. `receipt_out` is filled only on
/// ANTFLY_OUTCOME_UNKNOWN with a receipt; the caller frees it.
pub fn antfly_db_batch_with_receipt(
    handle_ptr: ?*anyopaque,
    writes_ptr: ?[*]const capi.WriteIntent,
    write_count: usize,
    predicates_ptr: ?[*]const capi.VersionPredicate,
    predicate_count: usize,
    timestamp_ns: u64,
    sync_level: u8,
    receipt_out: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_batch_with_receipt), .{ .name = "antfly_db_batch_with_receipt" }), .{ handle_ptr, writes_ptr, write_count, predicates_ptr, predicate_count, timestamp_ns, sync_level, receipt_out });
    if (receipt_out) |out| out.* = .{};
    const code = antfly_db_batch(handle_ptr, writes_ptr, write_count, predicates_ptr, predicate_count, timestamp_ns, sync_level);
    copyLastReceipt(code, receipt_out);
    return code;
}

pub fn antfly_db_batch_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_batch_json), .{ .name = "antfly_db_batch_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    var owned = batch_api.parseBatchOrPlan(handle.alloc, request_json.bytes()) catch |err| return capi.mapError(err);
    defer owned.deinit(handle.alloc);
    // Public `expected_version` preconditions are the batch version
    // predicates, checked atomically with the commit.
    const predicates = handle.alloc.alloc(db_mod.types.TransactionVersionPredicate, owned.expected_versions.len) catch |err| return capi.mapError(err);
    defer handle.alloc.free(predicates);
    for (owned.expected_versions, predicates) |expected, *predicate| predicate.* = .{ .key = expected.key, .expected_version = expected.version };
    var req = db_mod.types.fromPublicMutation(owned.req);
    req.predicates = predicates;

    if (owned.validate_only) {
        const plan = handle.database().planArtifactSeeds(std.heap.c_allocator, .{
            .writes = req.writes,
            .transforms = req.transforms,
            .deletes = req.deletes,
            .predicates = predicates,
        }) catch |err| return capi.mapError(err);
        out_buf.* = .{ .ptr = plan.ptr, .len = plan.len };
        return .ok;
    }

    const receipt_scope = beginOutcomeReceipts(guard.lock_handle);
    defer receipt_scope.end();
    var primary_committed = false;
    // Per-item outcomes of the write's artifact seeds, for the response.
    const execution_resources = @import("../storage/db/execution_resources.zig");
    var seed_report = execution_resources.SeedPlanCapture{ .alloc = std.heap.c_allocator };
    defer if (seed_report.json) |json| std.heap.c_allocator.free(json);
    // A table handle commits to its table's database, which holds the marker.
    trackedBatchReportingSeeds(handle.database(), req, &primary_committed, handle.selected_table_name, writerLaneHookFromGuard(&guard), &seed_report) catch |err| {
        if (!committedOnReplacedRuntime(&guard, err, primary_committed, req)) return batchFailureCode(err, primary_committed);
    };
    // Committed: a response failure must not read as a failed batch.
    const response = batchResponseWithSeedsAlloc(owned.result(), seed_report.json) catch
        return capi.recordError(.stalled, "batch committed; its response could not be encoded; do not retry the batch");
    out_buf.* = .{
        .ptr = response.ptr,
        .len = response.len,
    };
    return .ok;
}

/// The batch response, with the per-item outcomes of its artifact seeds
/// (`seeds`) when the write carried any.
fn batchResponseWithSeedsAlloc(result: batch_api.BatchResult, seeds_json: ?[]const u8) ![]u8 {
    const response = try batch_api.encodeBatchResponse(std.heap.c_allocator, result);
    const seeds = seeds_json orelse return response;
    defer std.heap.c_allocator.free(response);
    if (response.len == 0 or response[response.len - 1] != '}') return error.InvalidBatchResponse;
    return try std.mem.concat(std.heap.c_allocator, u8, &.{ response[0 .. response.len - 1], ",\"seeds\":", seeds, "}" });
}

/// Binary counterpart to `antfly_db_batch_json`: `request_buf` is the
/// length-prefixed wire encoding documented in `capi/batch_wire.zig` and the
/// public header, instead of a JSON object. Parsing is zero-copy (every write
/// key/value and delete key borrows directly from `request_buf`, which the
/// `antfly_slice` contract already requires stay valid for the call) and does
/// no per-field allocation, unlike the JSON path's `std.json` tree plus one
/// `dupe` per field. Version 2 adds transforms, parsed by the JSON codec so
/// both entry points accept the same transforms; graph writes/deletes are
/// JSON-only.
pub fn antfly_db_batch_wire(
    handle_ptr: ?*anyopaque,
    request_buf: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_batch_wire), .{ .name = "antfly_db_batch_wire" }), .{ handle_ptr, request_buf, out_buf });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const batch_wire = @import("batch_wire.zig");
    var decoded = batch_wire.decodeBatchRequest(handle.alloc, request_buf.bytes()) catch |err| return capi.mapError(err);
    defer decoded.deinit(handle.alloc);

    const expected_versions = decoded.expectedVersions();
    const predicates = handle.alloc.alloc(db_mod.types.TransactionVersionPredicate, expected_versions.len) catch |err| return capi.mapError(err);
    defer handle.alloc.free(predicates);
    for (expected_versions, predicates) |expected, *predicate| predicate.* = .{ .key = expected.key, .expected_version = expected.version };
    var req = db_mod.types.fromPublicMutation(decoded.asRequest());
    req.predicates = predicates;

    const receipt_scope = beginOutcomeReceipts(guard.lock_handle);
    defer receipt_scope.end();
    var primary_committed = false;
    const execution_resources = @import("../storage/db/execution_resources.zig");
    var seed_report = execution_resources.SeedPlanCapture{ .alloc = std.heap.c_allocator };
    defer if (seed_report.json) |json| std.heap.c_allocator.free(json);
    trackedBatchReportingSeeds(handle.database(), req, &primary_committed, handle.selected_table_name, writerLaneHookFromGuard(&guard), &seed_report) catch |err| {
        if (!committedOnReplacedRuntime(&guard, err, primary_committed, req)) return batchFailureCode(err, primary_committed);
    };
    const response = batchResponseWithSeedsAlloc(.{
        .inserted = @as(u32, @intCast(decoded.writes.len)),
        .deleted = @as(u32, @intCast(decoded.deletes.len)),
        .transformed = @as(u32, @intCast(req.transforms.len)),
    }, seed_report.json) catch
        return capi.recordError(.stalled, "batch committed; its response could not be encoded; do not retry the batch");
    out_buf.* = .{
        .ptr = response.ptr,
        .len = response.len,
    };
    return .ok;
}

/// `antfly_db_batch_wire` that also returns the outcome receipt in the same
/// call, like `antfly_db_batch_json_with_receipt`. `receipt_out` is filled
/// only on ANTFLY_OUTCOME_UNKNOWN with a receipt; the caller frees it.
pub fn antfly_db_batch_wire_with_receipt(
    handle_ptr: ?*anyopaque,
    request_buf: capi.Slice,
    out_buf: *capi.Buffer,
    receipt_out: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_batch_wire_with_receipt), .{ .name = "antfly_db_batch_wire_with_receipt" }), .{ handle_ptr, request_buf, out_buf, receipt_out });
    if (receipt_out) |out| out.* = .{};
    const code = antfly_db_batch_wire(handle_ptr, request_buf, out_buf);
    copyLastReceipt(code, receipt_out);
    return code;
}

pub fn antfly_db_resolve_intents(
    handle_ptr: ?*anyopaque,
    txn_id_ptr: ?*const [16]u8,
    status: u8,
    commit_version: u64,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_resolve_intents), .{ .name = "antfly_db_resolve_intents" }), .{ handle_ptr, txn_id_ptr, status, commit_version });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const txn_id = txn_id_ptr orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": transaction ID pointer must not be null");
    const txn_status: transactions_mod.TxnStatus = switch (status) {
        0 => .pending,
        1 => .committed,
        2 => .aborted,
        else => return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": transaction status must be 0 (pending), 1 (committed), or 2 (aborted)"),
    };
    handle.database().*.resolveTransactionIntents(txn_id.*, txn_status, commit_version) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_get_transaction_status(
    handle_ptr: ?*anyopaque,
    txn_id_ptr: ?*const [16]u8,
    out_status: ?*u8,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_transaction_status), .{ .name = "antfly_db_get_transaction_status" }), .{ handle_ptr, txn_id_ptr, out_status });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const out = out_status orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = 0;
    const handle = guard.handle;
    const txn_id = txn_id_ptr orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": transaction ID pointer must not be null");
    const database = handle.database();
    const status = database.*.getTransactionStatus(txn_id.*) catch |err| switch (err) {
        // lite-single-commit-write-path.md §3.3c: not a two-phase decision
        // id -- check whether it is a fused `commitCoordinatedLocal`
        // ambiguous-outcome marker id instead. `guard.lock_handle` is
        // already the root (never a table handle's own non-root catalog),
        // matching this id's own resolution contract: the caller must use
        // the same handle/table context the original ambiguous commit
        // did, exactly as for an ordinary two-phase `TxnId`.
        error.TxnNotFound => blk: {
            const connection = guard.lock_handle.lite_connection orelse return capi.mapError(err);
            const expected = connection.owner.last_ambiguous_fused_marker orelse return capi.mapError(err);
            break :blk database.*.outcomeMarkerFallbackStatus(txn_id.*, expected) catch |fallback_err| return capi.mapError(fallback_err);
        },
        else => return capi.mapError(err),
    };
    out.* = @backingInt(status);
    return .ok;
}

pub fn antfly_db_get_commit_version(
    handle_ptr: ?*anyopaque,
    txn_id_ptr: ?*const [16]u8,
    out_commit_version: ?*u64,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_commit_version), .{ .name = "antfly_db_get_commit_version" }), .{ handle_ptr, txn_id_ptr, out_commit_version });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const out = out_commit_version orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = 0;
    const handle = guard.handle;
    const txn_id = txn_id_ptr orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": transaction ID pointer must not be null");
    out.* = handle.database().*.getCommitVersion(txn_id.*) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_get_timestamp(
    handle_ptr: ?*anyopaque,
    key: capi.Slice,
    out_timestamp: *u64,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_timestamp), .{ .name = "antfly_db_get_timestamp" }), .{ handle_ptr, key, out_timestamp });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    out_timestamp.* = handle.database().*.getTimestamp(handle.alloc, key.bytes()) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_memory_json(
    handle_ptr: ?*anyopaque,
    space: capi.Slice,
    request_json: capi.Slice,
    out_buf: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_memory_json), .{ .name = "antfly_db_memory_json" }), .{ handle_ptr, space, request_json, out_buf });
    capi.clearLastError();
    const out = out_buf orelse return capi.mapErrorContext(error.InvalidArgument, "memory: output pointer must not be null");
    out.* = .{};
    var parsed = record_reader.parseFromSlice(@import("memory.zig").Request, std.heap.c_allocator, request_json.bytes(), .{ .ignore_unknown_fields = false }) catch |err| return capi.mapError(err);
    defer parsed.deinit();
    const access: HandleAccess = if (@import("../memory/service.zig").mutates(parsed.value.action)) .exclusive else .read;
    var guard = enterHandle(handle_ptr, access) orelse return capi.mapErrorContext(error.InvalidArgument, "memory: invalid database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const result = @import("memory.zig").execute(&guard, handle_ptr, std.heap.c_allocator, space.bytes(), request_json.bytes()) catch |err| return capi.mapError(err);
    out.* = .{ .ptr = result.ptr, .len = result.len };
    return .ok;
}

pub fn antfly_db_lookup_json(
    handle_ptr: ?*anyopaque,
    key: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_lookup_json), .{ .name = "antfly_db_lookup_json" }), .{ handle_ptr, key, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.prepareLookupRequest(key.bytes(), .{}) catch |err| return capi.mapError(err);
    const result = handle.database().*.getDocument(std.heap.c_allocator, key.bytes(), .{}) catch |err| return capi.mapError(err);
    if (result == null) return capi.mapError(error.NotFound);
    out_buf.* = .{
        .ptr = result.?.json.ptr,
        .len = result.?.json.len,
    };
    return .ok;
}

pub fn antfly_db_get_raw(
    handle_ptr: ?*anyopaque,
    key: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_raw), .{ .name = "antfly_db_get_raw" }), .{ handle_ptr, key, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const result = handle.database().*.get(std.heap.c_allocator, key.bytes()) catch |err| return capi.mapError(err);
    if (result == null) return capi.mapError(error.NotFound);
    if (@import("../storage/internal_keys.zig").isResolutionArtifactKey(key.bytes())) {
        defer std.heap.c_allocator.free(result.?);
        const visible = @import("../storage/hierarchy_navigation.zig").publicArtifactPayloadAlloc(std.heap.c_allocator, result.?) catch |err| return capi.mapError(err);
        out_buf.* = .{ .ptr = visible.ptr, .len = visible.len };
        return .ok;
    }
    out_buf.* = .{
        .ptr = result.?.ptr,
        .len = result.?.len,
    };
    return .ok;
}

pub fn antfly_db_lookup_artifact_json(
    handle_ptr: ?*anyopaque,
    artifact_id_b64: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_lookup_artifact_json), .{ .name = "antfly_db_lookup_artifact_json" }), .{ handle_ptr, artifact_id_b64, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.prepareLookupRequest(artifact_id_b64.bytes(), .{}) catch |err| return capi.mapError(err);
    const artifact_id = decodeBase64Alloc(handle.alloc, artifact_id_b64.bytes()) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(artifact_id);

    var record = handle.database().*.getPublicArtifact(handle.alloc, artifact_id) catch |err| return capi.mapError(err);
    if (record == null) return capi.mapError(error.NotFound);
    defer record.?.deinit(handle.alloc);

    var payload = JsonArtifactWrite.init(handle.alloc, record.?) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer payload.deinit(handle.alloc);

    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_decode_artifact_id_json(
    artifact_id_b64: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_decode_artifact_id_json), .{ .name = "antfly_decode_artifact_id_json" }), .{ artifact_id_b64, out_buf });
    capi.clearLastError();
    const alloc = std.heap.c_allocator;
    const artifact_id = decodeBase64Alloc(alloc, artifact_id_b64.bytes()) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer alloc.free(artifact_id);

    var artifact_ref = (db_mod.artifact_ids.decodeArtifactPublicIdAlloc(alloc, artifact_id) catch |err| return capi.mapErrorContext(err, @src().fn_name)) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": artifact ID has an invalid public encoding");
    defer artifact_ref.deinit(alloc);

    var payload = JsonArtifactRef.init(alloc, artifact_ref) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer payload.deinit(alloc);

    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_get_schema_json(
    handle_ptr: ?*anyopaque,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_schema_json), .{ .name = "antfly_db_get_schema_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    if (handle.database().*.getSchemaJson(std.heap.c_allocator) catch |err| return capi.mapError(err)) |schema_json| {
        out_buf.* = .{ .ptr = schema_json.ptr, .len = schema_json.len };
    } else {
        out_buf.* = dupBytes("null") catch |err| return capi.mapErrorContext(err, @src().fn_name);
    }
    return .ok;
}

pub fn antfly_db_set_schema_json(
    handle_ptr: ?*anyopaque,
    schema_json: capi.Slice,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_set_schema_json), .{ .name = "antfly_db_set_schema_json" }), .{ handle_ptr, schema_json });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    var input = std.json.parseFromSlice(std.json.Value, handle.alloc, schema_json.bytes(), .{ .parse_numbers = false }) catch |err| return capi.mapError(err);
    defer input.deinit();
    if (@import("../schema/table_schema_impl.zig").hasFlatTtlFields(input.value)) return capi.mapErrorContext(error.InvalidArgument, "use ttl.field and ttl.duration");
    @import("sql_ddl.zig").invalidate(handle);
    handle.database().*.setSchemaJson(handle.alloc, schema_json.bytes()) catch |err| return capi.mapError(err);
    return .ok;
}

/// Test/internal support only -- deliberately not in `exports.zig`'s
/// publish list, so it is not part of the public C ABI. Forces the
/// underlying native store's durability barrier (`backend_erased.Store.
/// sync(true)`, which for Lite reaches `docstore.Store.sync()`:
/// `forceDrainDurable()` then `syncIndexContents()`), draining and
/// fsyncing any ride-along work still pending -- the same barrier a
/// cross-process path-lease handoff or `Store.close()` already relies
/// on, just reachable directly for a test that wants to flush without
/// closing the handle.
pub fn antfly_db_force_sync_for_test(handle_ptr: ?*anyopaque) callconv(.c) capi.ErrorCode {
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    guard.handle.database().core.store.sync(true) catch |err| return capi.mapError(err);
    return .ok;
}

// Capacity admission can fail after the primary write has committed. Keep
// the precise reason without suggesting that the caller replay the batch.
fn maintenanceFailure(err: anyerror) capi.ErrorCode {
    if (capi.isCapacityAdmissionError(err)) return capi.recordError(.stalled, @errorName(err));
    return capi.mapError(err);
}

fn drainMaintenance(handle: *Handle, diagnostics: ?*capi.Buffer) capi.ErrorCode {
    @import("entity_sink.zig").runUntilIdle(handle) catch |err| {
        if (diagnostics) |out| {
            writeRunUntilIdleNoProgressDiagnosticIfAny(handle.database(), out, err);
            if (out.len == 0) out.* = pendingWorkStatsJson(handle) catch .{};
        }
        return maintenanceFailure(err);
    };
    return .ok;
}

test "capi maintenance capacity stalls preserve primary and unknown decisions" {
    defer capi.clearLastError();
    for ([_]anyerror{ error.CapacityUnavailable, error.CapacityObservationStale }) |err| {
        try std.testing.expectEqual(capi.ErrorCode.stalled, maintenanceFailure(err));
        try std.testing.expectEqual(capi.ErrorCode.stalled, capi.lastErrorCode());
        try std.testing.expectEqualStrings(@errorName(err), std.mem.span(capi.lastErrorDetail()));

        try std.testing.expectEqual(capi.ErrorCode.stalled, batchFailureCode(err, true));
        const detail = std.mem.span(capi.lastErrorDetail());
        try std.testing.expect(std.mem.indexOf(u8, detail, "primary write committed") != null);
        try std.testing.expect(std.mem.indexOf(u8, detail, "do not retry") != null);
    }
    try std.testing.expectEqual(capi.ErrorCode.cancelled, maintenanceFailure(error.Canceled));
    try std.testing.expectEqual(capi.ErrorCode.busy, maintenanceFailure(error.ReadUnavailable));
    try std.testing.expectEqual(capi.ErrorCode.outcome_unknown, maintenanceFailure(error.CommitDecisionUnknown));
}

pub fn antfly_db_run_until_idle(handle_ptr: ?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_run_until_idle), .{ .name = "antfly_db_run_until_idle" }), .{handle_ptr});
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    return drainMaintenance(guard.handle, null);
}

/// A root Lite connection drains every namespace. Report that same scope,
/// retaining per-table snapshots so callers can identify failed producers.
fn pendingNamespaceStatsValue(a: Allocator, database: *db_mod.DB) !std.json.Value {
    const bytes = try std.json.Stringify.valueAlloc(a, database.pendingWorkStats(), .{});
    var value = try std.json.parseFromSliceLeaky(std.json.Value, a, bytes, .{});
    const resolver_progress = try database.resolverReviewsJsonAlloc(a, "{\"operation\":\"progress\"}");
    try value.object.put(a, "resolver_curation", try std.json.parseFromSliceLeaky(std.json.Value, a, resolver_progress, .{}));
    const debt = try database.listDerivedReplayDebt(a);
    defer {
        for (debt) |*item| item.deinit(a);
        a.free(debt);
    }
    const debt_json = try std.json.Stringify.valueAlloc(a, debt, .{});
    try value.object.put(a, "index_replay_debt", try std.json.parseFromSliceLeaky(std.json.Value, a, debt_json, .{}));
    const jobs = try database.graphReplacementStatusAlloc(a);
    defer jobs.deinit();
    var rows: std.ArrayList(std.json.Value) = .empty;
    for (jobs.value) |job| {
        const upstream = if (database.enrichment_runtime) |runtime| runtime.stats() else db_mod.types.EnrichmentStats{};
        const replaying = job.phase != .failed and !job.producer_replay_complete;
        const waiting = job.phase != .failed and job.producer_replay_target > upstream.applied_sequence;
        const producer_pending = replaying or waiting;
        const blocked_reason: ?[]const u8 = if (replaying) "replaying_producer_sources" else if (waiting) "waiting_for_producer_enrichment" else null;
        // A malformed failed declaration must not hide its retry/error status.
        const producers = database.graphReplacementProducerNamesAlloc(a, job) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => try a.alloc([]u8, 0),
        };
        const status = try std.json.Stringify.valueAlloc(a, .{
            .name = job.name,
            .replaces = job.old,
            .phase = @tagName(job.phase),
            .scanned_keys = job.scanned,
            .applied_sequence = job.applied_sequence,
            .target_sequence = database.core.nextDerivedSequence(),
            .last_error = job.last_error,
            .blocked_reason = blocked_reason,
            .producer_artifacts = producers,
            .producer_replay_target = job.producer_replay_target,
            .producer_applied_sequence = upstream.applied_sequence,
            .upstream_last_error = if (producer_pending and upstream.last_error_code.len > 0) upstream.last_error_code.slice() else @as(?[]const u8, null),
            .upstream_retrying = producer_pending and upstream.retrying,
            .upstream_next_retry_at_ms = if (producer_pending) upstream.next_retry_at_ms else 0,
            .retry_count = job.retry_count,
            .total_retry_count = job.total_retry_count,
            .max_total_retries = db_mod.DB.replacement_total_retry_limit,
            .retry_after_ns = job.retry_after_ns,
            .activation_attempts = job.activation_attempts,
        }, .{});
        try rows.append(a, try std.json.parseFromSliceLeaky(std.json.Value, a, status, .{}));
    }
    try value.object.put(a, "replacements", .{ .array = .fromOwnedSlice(a, rows.items) });
    return value;
}

pub fn pendingWorkStatsJson(handle: *Handle) !capi.Buffer {
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var aggregate = handle.database().pendingWorkStats();
    var output = try pendingNamespaceStatsValue(a, handle.database());
    const context = handle.lite_connection_context orelse if (handle.parent_handle) |parent| parent.lite_connection_context else null;
    if (context) |connection| {
        const stats = try std.json.Stringify.valueAlloc(a, connection.owner.publication_stats, .{});
        try output.object.put(a, "background_publications", try std.json.parseFromSliceLeaky(std.json.Value, a, stats, .{}));
    }
    if (handle.selected_table_name != null) return stringifyJson(output);
    var snapshots: std.json.ObjectMap = .empty;
    var iterator = handle.embedded_tables.iterator();
    while (iterator.next()) |entry| {
        const child = try pendingNamespaceStatsValue(a, &entry.value_ptr.*.db);
        try snapshots.put(a, entry.key_ptr.*, child);
        const child_stats = entry.value_ptr.*.db.pendingWorkStats();
        aggregate.enrichment.enabled = aggregate.enrichment.enabled or child_stats.enrichment.enabled;
        aggregate.enrichment.error_count +|= child_stats.enrichment.error_count;
        aggregate.enrichment.retryable_error_count +|= child_stats.enrichment.retryable_error_count;
        aggregate.enrichment.fatal_error_count +|= child_stats.enrichment.fatal_error_count;
        if (child_stats.enrichment.last_error_code.len > 0) aggregate.enrichment.last_error_code = child_stats.enrichment.last_error_code;
    }
    const enrichment = try std.json.Stringify.valueAlloc(a, aggregate.enrichment, .{});
    try output.object.put(a, "enrichment", try std.json.parseFromSliceLeaky(std.json.Value, a, enrichment, .{}));
    var unavailable: std.json.ObjectMap = .empty;
    var errors = handle.embedded_table_errors.iterator();
    while (errors.next()) |entry| try unavailable.put(a, entry.key_ptr.*, .{ .string = entry.value_ptr.* });
    try output.object.put(a, "unavailable_tables", .{ .object = unavailable });
    try output.object.put(a, "tables", .{ .object = snapshots });
    return stringifyJson(output);
}

pub fn antfly_db_run_until_idle_json(
    handle_ptr: ?*anyopaque,
    out_buf_ptr: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_run_until_idle_json), .{ .name = "antfly_db_run_until_idle_json" }), .{ handle_ptr, out_buf_ptr });
    capi.clearLastError();
    const out_buf = resetOutBuffer(out_buf_ptr) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const status = drainMaintenance(handle, out_buf);
    if (status != .ok) return status;
    out_buf.* = pendingWorkStatsJson(handle) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

/// On `error.RunUntilIdleNoProgress` (mapped to `capi.ErrorCode.stalled`),
/// best-effort populate `out_buf` with the exact stuck index name and its
/// indexed/expected counters (see `DB.NoProgressDiagnostic`) instead of
/// leaving callers with only the non-descriptive status code. Any other
/// error leaves `out_buf` untouched, matching every other failure path here.
pub fn writeRunUntilIdleNoProgressDiagnosticIfAny(db: anytype, out_buf: *capi.Buffer, err: anyerror) void {
    if (err != error.RunUntilIdleNoProgress) return;
    const diagnostic = db.lastRunUntilIdleNoProgressDiagnostic() orelse return;
    out_buf.* = stringifyJson(.{
        .index_name = diagnostic.index_name,
        .indexed = diagnostic.indexed,
        .expected = diagnostic.expected,
        .stuck_ms = diagnostic.stuck_ns / std.time.ns_per_ms,
    }) catch return;
}

pub fn antfly_db_pending_work_stats_json(
    handle_ptr: ?*anyopaque,
    out_buf_ptr: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_pending_work_stats_json), .{ .name = "antfly_db_pending_work_stats_json" }), .{ handle_ptr, out_buf_ptr });
    capi.clearLastError();
    const out_buf = resetOutBuffer(out_buf_ptr) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    out_buf.* = pendingWorkStatsJson(handle) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

/// Migration progress (#1791): per-enrichment output counts by origin over
/// one page of documents from `from_key` (`DB.artifactOriginCountsJson`).
pub fn antfly_db_artifact_origin_counts_json(
    handle_ptr: ?*anyopaque,
    from_key: capi.Slice,
    limit: u32,
    out_buf_ptr: ?*capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_artifact_origin_counts_json), .{ .name = "antfly_db_artifact_origin_counts_json" }), .{ handle_ptr, from_key, limit, out_buf_ptr });
    capi.clearLastError();
    const out_buf = resetOutBuffer(out_buf_ptr) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output buffer pointer must not be null");
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const json = guard.handle.database().*.artifactOriginCountsJson(std.heap.c_allocator, from_key.bytes(), limit) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    out_buf.* = .{ .ptr = json.ptr, .len = json.len };
    return .ok;
}

pub fn antflyDbExtractEnrichmentsJson(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antflyDbExtractEnrichmentsJson), .{ .name = "antfly_db_extract_enrichments_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const writes = decodeBatchWritesRequest(handle.alloc, request_json.bytes()) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer freeOwnedBatchWrites(handle.alloc, writes);

    var result = handle.database().*.extractEnrichments(handle.alloc, writes) catch |err| return capi.mapError(err);
    defer result.deinit(handle.alloc);

    var payload = buildJsonExtractEnrichmentsResult(handle.alloc, result) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer payload.deinit(handle.alloc);

    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antflyDbComputeEnrichmentsJson(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antflyDbComputeEnrichmentsJson), .{ .name = "antfly_db_compute_enrichments_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    out_buf.* = .{};
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const writes = decodeBatchWritesRequest(handle.alloc, request_json.bytes()) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer freeOwnedBatchWrites(handle.alloc, writes);

    var result = handle.database().*.computeEnrichments(handle.alloc, writes) catch |err| return capi.mapError(err);
    defer result.deinit(handle.alloc);

    var payload = buildJsonComputeEnrichmentsResult(handle.alloc, result) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer payload.deinit(handle.alloc);

    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_update_range(
    handle_ptr: ?*anyopaque,
    start: capi.Slice,
    end: capi.Slice,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_update_range), .{ .name = "antfly_db_update_range" }), .{ handle_ptr, start, end });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.updateRange(.{
        .start = start.bytes(),
        .end = end.bytes(),
    }) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_get_range_json(
    handle_ptr: ?*anyopaque,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_range_json), .{ .name = "antfly_db_get_range_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    var payload = JsonRange.init(handle.alloc, handle.database().*.getRange()) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer payload.deinit(handle.alloc);
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_get_split_state_json(
    handle_ptr: ?*anyopaque,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_split_state_json), .{ .name = "antfly_db_get_split_state_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const state = handle.database().*.getSplitState(handle.alloc) catch |err| return capi.mapError(err);
    if (state == null) return capi.mapError(error.NotFound);
    var payload = JsonSplitState.init(handle.alloc, state.?) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer payload.deinit(handle.alloc);
    defer db_mod.types.freeSplitState(handle.alloc, state);
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_set_split_state_json(
    handle_ptr: ?*anyopaque,
    state_json: capi.Slice,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_set_split_state_json), .{ .name = "antfly_db_set_split_state_json" }), .{ handle_ptr, state_json });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const ParsedState = struct {
        phase: u8,
        split_key_b64: []const u8,
        new_shard_id: u64,
        started_at: u64,
        original_range_end_b64: []const u8,
    };
    var parsed = record_reader.parseFromSlice(ParsedState, handle.alloc, state_json.bytes(), .{}) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();
    const split_key = decodeBase64Alloc(handle.alloc, parsed.value.split_key_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(split_key);
    const original_range_end = decodeBase64Alloc(handle.alloc, parsed.value.original_range_end_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(original_range_end);
    const phase: db_mod.types.SplitPhase = switch (parsed.value.phase) {
        0 => .none,
        1 => .prepare,
        2 => .splitting,
        3 => .finalizing,
        4 => .rolling_back,
        else => return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": split phase must be in the range 0 through 4"),
    };
    handle.database().*.setSplitState(.{
        .phase = phase,
        .split_key = split_key,
        .new_shard_id = parsed.value.new_shard_id,
        .started_at = parsed.value.started_at,
        .original_range_end = original_range_end,
    }) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_clear_split_state(handle_ptr: ?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_clear_split_state), .{ .name = "antfly_db_clear_split_state" }), .{handle_ptr});
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.clearSplitState() catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_get_split_delta_seq(
    handle_ptr: ?*anyopaque,
    out_seq: *u64,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_split_delta_seq), .{ .name = "antfly_db_get_split_delta_seq" }), .{ handle_ptr, out_seq });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    out_seq.* = handle.database().*.getSplitDeltaSeq();
    return .ok;
}

pub fn antfly_db_get_split_delta_final_seq(
    handle_ptr: ?*anyopaque,
    out_seq: *u64,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_split_delta_final_seq), .{ .name = "antfly_db_get_split_delta_final_seq" }), .{ handle_ptr, out_seq });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    out_seq.* = handle.database().*.getSplitDeltaFinalSeq(handle.alloc) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_set_split_delta_final_seq(
    handle_ptr: ?*anyopaque,
    seq: u64,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_set_split_delta_final_seq), .{ .name = "antfly_db_set_split_delta_final_seq" }), .{ handle_ptr, seq });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.setSplitDeltaFinalSeq(seq) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_clear_split_delta_final_seq(handle_ptr: ?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_clear_split_delta_final_seq), .{ .name = "antfly_db_clear_split_delta_final_seq" }), .{handle_ptr});
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.clearSplitDeltaFinalSeq() catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_list_split_delta_entries_after_json(
    handle_ptr: ?*anyopaque,
    after_seq: u64,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_list_split_delta_entries_after_json), .{ .name = "antfly_db_list_split_delta_entries_after_json" }), .{ handle_ptr, after_seq, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const entries = handle.database().*.listSplitDeltaEntriesAfter(handle.alloc, after_seq) catch |err| return capi.mapError(err);
    defer db_mod.types.freeSplitDeltaEntries(handle.alloc, entries);

    var payload = handle.alloc.alloc(JsonSplitDeltaEntry, entries.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var payload_count: usize = 0;
    defer {
        for (payload[0..payload_count]) |*entry| entry.deinit(handle.alloc);
        if (payload.len > 0) handle.alloc.free(payload);
    }
    for (entries, 0..) |entry, i| {
        payload[i] = JsonSplitDeltaEntry.init(handle.alloc, entry) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        payload_count += 1;
    }

    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_clear_split_delta_entries(handle_ptr: ?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_clear_split_delta_entries), .{ .name = "antfly_db_clear_split_delta_entries" }), .{handle_ptr});
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.clearSplitDeltaEntries() catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_list_indexes_json(
    handle_ptr: ?*anyopaque,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_list_indexes_json), .{ .name = "antfly_db_list_indexes_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const configs = handle.database().*.listIndexes(handle.alloc) catch |err| return capi.mapError(err);
    defer db_mod.types.freeIndexConfigs(handle.alloc, configs);

    var payload = handle.alloc.alloc(JsonIndexConfig, configs.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(payload);
    for (configs, 0..) |cfg, i| {
        payload[i] = .{
            .name = cfg.name,
            .kind = @tagName(cfg.kind),
            .config_json = cfg.config_json,
        };
    }

    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_list_enrichments_json(
    handle_ptr: ?*anyopaque,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_list_enrichments_json), .{ .name = "antfly_db_list_enrichments_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const configs = handle.database().*.listEnrichments(handle.alloc) catch |err| return capi.mapError(err);
    defer db_mod.types.freeEnrichmentConfigs(handle.alloc, configs);
    out_buf.* = stringifyJson(configs) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_scan_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_scan_json), .{ .name = "antfly_db_scan_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const Request = struct {
        from_key_b64: []const u8 = "",
        to_key_b64: []const u8 = "",
        inclusive_from: bool = false,
        exclusive_to: bool = false,
        include_documents: bool = false,
        limit: u32 = 0,
        fields: []const []const u8 = &.{},
        include_all_fields: bool = true,
    };

    var parsed = record_reader.parseFromSlice(Request, handle.alloc, request_json.bytes(), .{ .ignore_unknown_fields = true }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();

    const from_key = decodeBase64Alloc(handle.alloc, parsed.value.from_key_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(from_key);
    const to_key = decodeBase64Alloc(handle.alloc, parsed.value.to_key_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(to_key);
    const opts: db_mod.types.ScanOptions = .{
        .inclusive_from = parsed.value.inclusive_from,
        .exclusive_to = parsed.value.exclusive_to,
        .include_documents = parsed.value.include_documents,
        .limit = parsed.value.limit,
        .fields = parsed.value.fields,
        .include_all_fields = parsed.value.include_all_fields,
    };
    handle.prepareScanRequest(from_key, to_key, opts) catch |err| return capi.mapError(err);
    var result = handle.database().*.scan(handle.alloc, from_key, to_key, opts) catch |err| return capi.mapError(err);
    defer result.deinit(handle.alloc);

    var hashes = handle.alloc.alloc(JsonScanHash, result.hashes.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var hash_count: usize = 0;
    defer {
        for (hashes[0..hash_count]) |*item| item.deinit(handle.alloc);
        if (hashes.len > 0) handle.alloc.free(hashes);
    }
    for (result.hashes, 0..) |item, i| {
        hashes[i] = JsonScanHash.init(handle.alloc, item) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        hash_count += 1;
    }

    var documents = handle.alloc.alloc(JsonScanDocument, result.documents.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var document_count: usize = 0;
    defer {
        for (documents[0..document_count]) |*item| item.deinit(handle.alloc);
        if (documents.len > 0) handle.alloc.free(documents);
    }
    for (result.documents, 0..) |item, i| {
        documents[i] = JsonScanDocument.init(handle.alloc, item) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        document_count += 1;
    }

    out_buf.* = stringifyJson(JsonScanResult{
        .hashes = hashes,
        .documents = documents,
    }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_scan_hashes(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_result: *capi.ScanHashResult,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_scan_hashes), .{ .name = "antfly_db_scan_hashes" }), .{ handle_ptr, request_json, out_result });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const Request = struct {
        from_key_b64: []const u8 = "",
        to_key_b64: []const u8 = "",
        inclusive_from: bool = false,
        exclusive_to: bool = false,
        limit: u32 = 0,
        fields: []const []const u8 = &.{},
        include_all_fields: bool = true,
    };

    var parsed = record_reader.parseFromSlice(Request, handle.alloc, request_json.bytes(), .{ .ignore_unknown_fields = true }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();

    const from_key = decodeBase64Alloc(handle.alloc, parsed.value.from_key_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(from_key);
    const to_key = decodeBase64Alloc(handle.alloc, parsed.value.to_key_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(to_key);
    const opts: db_mod.types.ScanOptions = .{
        .inclusive_from = parsed.value.inclusive_from,
        .exclusive_to = parsed.value.exclusive_to,
        .include_documents = false,
        .limit = parsed.value.limit,
        .fields = parsed.value.fields,
        .include_all_fields = parsed.value.include_all_fields,
    };
    handle.prepareScanRequest(from_key, to_key, opts) catch |err| return capi.mapError(err);
    var result = handle.database().*.scan(handle.alloc, from_key, to_key, opts) catch |err| return capi.mapError(err);
    defer result.deinit(handle.alloc);

    const entries = std.heap.c_allocator.alloc(capi.ScanHashEntry, result.hashes.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    errdefer std.heap.c_allocator.free(entries);
    for (result.hashes, 0..) |item, i| {
        const id = std.heap.c_allocator.alloc(u8, item.id.len) catch {
            for (entries[0..i]) |entry| {
                if (entry.id_ptr != null and entry.id_len > 0) {
                    std.heap.c_allocator.free(entry.id_ptr.?[0..entry.id_len]);
                }
            }
            return capi.recordError(.internal, @src().fn_name ++ ": allocating scan hash entry IDs failed: OutOfMemory");
        };
        @memcpy(id, item.id);
        entries[i] = .{
            .id_ptr = id.ptr,
            .id_len = id.len,
            .hash = item.hash,
        };
    }

    out_result.* = .{
        .entries_ptr = entries.ptr,
        .entry_count = entries.len,
    };
    return .ok;
}

pub fn antfly_db_stats_json(
    handle_ptr: ?*anyopaque,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_stats_json), .{ .name = "antfly_db_stats_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const bytes = dbStatsJsonAlloc(handle) catch |err| return capi.mapError(err);
    out_buf.* = .{ .ptr = bytes.ptr, .len = bytes.len };
    return .ok;
}

pub fn dbStatsJsonAlloc(handle: *Handle) ![]u8 {
    var stats = try handle.database().*.stats(handle.alloc);
    defer db_mod.types.freeDBStats(handle.alloc, stats);

    const context = handle.lite_connection_context orelse if (handle.parent_handle) |parent| parent.lite_connection_context else null;
    if (context) |connection| connection.owner.overlayTtlStats(handle.database(), &stats.ttl_cleanup);

    const indexes = try dbIndexStatsProjectionAlloc(handle.alloc, stats);
    defer if (indexes.len > 0) handle.alloc.free(indexes);

    return try std.fmt.allocPrint(handle.alloc, "{f}", .{std.json.fmt(jsonDBStatsProjection(stats, indexes), .{})});
}

pub fn dbIndexStatsProjectionAlloc(alloc: Allocator, stats: db_mod.types.DBStats) ![]JsonDBIndexStats {
    var indexes = try alloc.alloc(JsonDBIndexStats, stats.indexes.len);
    for (stats.indexes, 0..) |item, i| {
        indexes[i] = .{
            .name = item.name,
            .kind = @tagName(item.kind),
            .replay_applied_sequence = item.replay_applied_sequence,
            .replay_target_sequence = item.replay_target_sequence,
            .replay_catch_up_required = item.replay_catch_up_required,
            .catch_up_active = item.catch_up_active,
            .catch_up_phase = @tagName(item.catch_up_phase),
            .doc_count = item.doc_count,
            .term_count = item.term_count,
            .text_active_segments = item.text_merge.active_segments,
            .text_active_level0_segments = item.text_merge.active_level0_segments,
            .edge_count = item.edge_count,
            .graph_counts_pending = item.graph_counts_pending,
            .node_count = item.node_count,
            .repair_degraded = item.repair_degraded,
            .repair_issue_count = item.repair_issue_count,
            .repair_summary_ready = item.repair_summary_ready,
            .repair_issue_count_estimated = item.repair_issue_count_estimated,
            .coverage_produced_count = item.coverage_produced_count,
            .coverage_skipped_count = item.coverage_skipped_count,
            .coverage_terminal_failed_count = item.coverage_terminal_failed_count,
            .coverage_summary_ready = item.coverage_summary_ready,
        };
    }
    return indexes;
}

pub fn jsonDBStatsProjection(stats: db_mod.types.DBStats, indexes: []JsonDBIndexStats) JsonDBStats {
    return JsonDBStats{
        .doc_count = stats.doc_count,
        .index_count = stats.index_count,
        .indexes_available = stats.indexes_available,
        .indexes = indexes,
        .repair_degraded = stats.repair_degraded,
        .repair_issue_count = stats.repair_issue_count,
        .repair_summary_ready = stats.repair_summary_ready,
        .repair_issue_count_estimated = stats.repair_issue_count_estimated,
        .enrichment = .{
            .last_error_code = stats.enrichment.last_error_code,
            .enabled = stats.enrichment.enabled,
            .lease_owned = stats.enrichment.lease_owned,
            .has_lease = stats.enrichment.has_lease,
            .acquisition_count = stats.enrichment.acquisition_count,
            .lease_acquire_failures = stats.enrichment.lease_acquire_failures,
            .lost_leases = stats.enrichment.lost_leases,
            .last_acquired_ms = stats.enrichment.last_acquired_ms,
            .target_sequence = stats.enrichment.target_sequence,
            .applied_sequence = stats.enrichment.applied_sequence,
            .processed_requests = stats.enrichment.processed_requests,
            .error_count = stats.enrichment.error_count,
            .retryable_error_count = stats.enrichment.retryable_error_count,
            .fatal_error_count = stats.enrichment.fatal_error_count,
            .retrying = stats.enrichment.retrying,
            .worker_failed = stats.enrichment.worker_failed,
            .stalled = stats.enrichment.stalled,
            .stall_reason = stats.enrichment.stall_reason,
            .skip_by_hash_count = stats.enrichment.skip_by_hash_count,
            .skipped_source_count = stats.enrichment.skipped_source_count,
            .codec_decode_failures = stats.enrichment.codec_decode_failures,
            .dense_artifact_bytes_written = stats.enrichment.dense_artifact_bytes_written,
            .sparse_artifact_bytes_written = stats.enrichment.sparse_artifact_bytes_written,
            .chunk_artifact_bytes_written = stats.enrichment.chunk_artifact_bytes_written,
            .artifact_bytes_written = stats.enrichment.artifact_bytes_written,
        },
        .ttl_cleanup = .{
            .enabled = stats.ttl_cleanup.enabled,
            .lease_owned = stats.ttl_cleanup.lease_owned,
            .has_lease = stats.ttl_cleanup.has_lease,
            .acquisition_count = stats.ttl_cleanup.acquisition_count,
            .runs = stats.ttl_cleanup.runs,
            .scanned_timestamps = stats.ttl_cleanup.scanned_timestamps,
            .deleted_docs = stats.ttl_cleanup.deleted_docs,
            .last_run_ns = stats.ttl_cleanup.last_run_ns,
            .error_count = stats.ttl_cleanup.error_count,
            .lease_acquire_failures = stats.ttl_cleanup.lease_acquire_failures,
            .lost_leases = stats.ttl_cleanup.lost_leases,
            .last_acquired_ms = stats.ttl_cleanup.last_acquired_ms,
        },
        .transaction_recovery = .{
            .enabled = stats.transaction_recovery.enabled,
            .lease_owned = stats.transaction_recovery.lease_owned,
            .has_lease = stats.transaction_recovery.has_lease,
            .acquisition_count = stats.transaction_recovery.acquisition_count,
            .lease_acquire_failures = stats.transaction_recovery.lease_acquire_failures,
            .lost_leases = stats.transaction_recovery.lost_leases,
            .last_acquired_ms = stats.transaction_recovery.last_acquired_ms,
            .runs = stats.transaction_recovery.runs,
            .scanned_records = stats.transaction_recovery.scanned_records,
            .auto_aborted = stats.transaction_recovery.auto_aborted,
            .resolved_finalized = stats.transaction_recovery.resolved_finalized,
            .cleaned_records = stats.transaction_recovery.cleaned_records,
            .kept_recent_pending = stats.transaction_recovery.kept_recent_pending,
            .deferred_unresolved = stats.transaction_recovery.deferred_unresolved,
            .notification_attempts = stats.transaction_recovery.notification_attempts,
            .notification_successes = stats.transaction_recovery.notification_successes,
            .notification_failures = stats.transaction_recovery.notification_failures,
            .last_run_ns = stats.transaction_recovery.last_run_ns,
            .error_count = stats.transaction_recovery.error_count,
        },
        .text_merge = .{
            .enabled = stats.text_merge.enabled,
            .active_indexes = stats.text_merge.active_indexes,
            .active_segments = stats.text_merge.active_segments,
            .max_active_segments_per_index = stats.text_merge.max_active_segments_per_index,
            .pending_indexes = stats.text_merge.pending_indexes,
            .pending_segments = stats.text_merge.pending_segments,
            .pending_bytes = stats.text_merge.pending_bytes,
            .in_flight_merges = stats.text_merge.in_flight_merges,
            .in_flight_segments = stats.text_merge.in_flight_segments,
            .completed_merges = stats.text_merge.completed_merges,
            .skipped_stale_merges = stats.text_merge.skipped_stale_merges,
            .failed_merges = stats.text_merge.failed_merges,
            .quarantined_merges = stats.text_merge.quarantined_merges,
            .quarantined_segments = stats.text_merge.quarantined_segments,
            .last_merge_error = stats.text_merge.last_merge_error,
            .backpressure_events = stats.text_merge.backpressure_events,
            .backpressure_ns = stats.text_merge.backpressure_ns,
            .max_pending_segments = stats.text_merge.max_pending_segments,
            .max_pending_bytes = stats.text_merge.max_pending_bytes,
        },
        .term_doc_freq_cache_hits = stats.term_doc_freq_cache_hits,
        .term_doc_freq_cache_misses = stats.term_doc_freq_cache_misses,
    };
}

pub fn requestLooksLikePublicQueryJson(alloc: Allocator, bytes: []const u8) !bool {
    // Only the legacy search envelope requires a top-level mode. Nested
    // property names and text values have no bearing on dispatch.
    const raw = @import("antfly-json").rawAtPath(bytes, "mode", '.') catch {
        const envelope = try record_reader.parseFromSlice(struct { mode: ?[]const u8 = null }, alloc, bytes, .{ .ignore_unknown_fields = true });
        defer envelope.deinit();
        return envelope.value.mode == null;
    };
    return raw == null;
}

pub const LiteSemanticResolver = struct {
    handle: *Handle,
    /// A context query borrows its provider from the root but binds indexes
    /// and generates query vectors against the pinned input namespace.
    input: ?*db_mod.DB = null,
    /// Profiles without managed embedders still bind index names.
    embeds: bool = true,
    /// Candidate names for an ambiguous unnamed index, for the error detail.
    candidates: std.ArrayListUnmanaged(u8) = .empty,

    pub fn deinit(self: *LiteSemanticResolver) void {
        self.candidates.deinit(self.handle.alloc);
    }

    /// Lite infers a semantic retriever's missing index exactly as the
    /// server does (`index_selection.bindRequest`), from its own catalog.
    fn bindIndexAliases(ptr: *anyopaque, alloc: Allocator, table_name: []const u8, body: []const u8) anyerror!?query_api.BoundIndexAliases {
        _ = table_name;
        const self: *LiteSemanticResolver = @ptrCast(@alignCast(ptr));
        const selection = @import("../api/index_selection.zig");
        if (!try selection.mentionsAuto(alloc, body)) return null;
        const merged_json = try liteMergedIndexesForDatabaseJsonAlloc(self.handle.alloc, self.input orelse self.handle.database());
        defer self.handle.alloc.free(merged_json);
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        return switch (try selection.bindRequest(alloc, scratch.allocator(), merged_json, body)) {
            .body => |bound| .{ .body = bound },
            .none => error.SemanticIndexRequired,
            .ambiguous => |names| {
                self.candidates.clearRetainingCapacity();
                for (names, 0..) |name, i| {
                    if (i != 0) try self.candidates.appendSlice(self.handle.alloc, ", ");
                    try self.candidates.appendSlice(self.handle.alloc, name);
                }
                return error.AmbiguousSemanticIndex;
            },
        };
    }

    pub fn resolveDenseQuery(
        ptr: *anyopaque,
        alloc: Allocator,
        table_name: []const u8,
        index_name: []const u8,
        semantic_search: []const u8,
        embedding_template: ?[]const u8,
        limit: u32,
    ) anyerror!db_mod.types.DenseKnnQuery {
        _ = table_name;
        if (embedding_template != null) return error.UnsupportedQueryRequest;
        const self: *LiteSemanticResolver = @ptrCast(@alignCast(ptr));
        if (!self.embeds) return error.UnsupportedQueryRequest;
        const handle = self.handle;
        const merged_json = try liteMergedIndexesForDatabaseJsonAlloc(handle.alloc, self.input orelse handle.database());
        defer handle.alloc.free(merged_json);
        var managed = try managed_embedder.ManagedEmbedder.initFromIndexesJsonWithOptions(
            handle.alloc,
            merged_json,
            .{ .antfly_provider = handle.liteAntflyProvider() },
        );
        defer managed.deinit();
        const vector = try managed.embedQuery(alloc, index_name, semantic_search);
        return .{ .vector = vector, .k = limit };
    }

    pub fn resolver(self: *LiteSemanticResolver) query_api.SemanticResolver {
        return .{
            .ptr = self,
            .vtable = &.{ .bind_index_aliases = bindIndexAliases, .resolve_dense_query = resolveDenseQuery },
        };
    }
};

pub fn searchPublicQueryJson(
    handle: *Handle,
    table_name: []const u8,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) capi.ErrorCode {
    return searchPublicQueryAttempt(handle, table_name, request_json, out_buf, false) orelse unreachable;
}

/// Null means that storage admitted no statement. All request allocations,
/// including any table-local bindings, are gone before releasing the gate.
fn searchPublicQueryAttempt(
    handle: *Handle,
    table_name: []const u8,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
    wait_for_publication: bool,
) ?capi.ErrorCode {
    capi.clearLastError();
    query_api.validateStoragePublicQueryRequestWithOptions(handle.alloc, request_json.bytes(), .{ .relation_aggregations = true }) catch |err| return capi.mapError(err);
    // `linked_storage` says this compiled library links the full storage
    // internals -- true unconditionally for the default `libantfly` since
    // it is shared with the `antfly` executable -- not that `handle` is a
    // genuine storage-owner/distributed-table handle. A Lite handle
    // (`owned_lite_backend != null`) has no metadata/table catalog for
    // `local_query_client`'s internal semantic-search resolution to look an
    // index's embedder up in, so it always takes the simpler path below,
    // which resolves `semantic_search` itself via `LiteSemanticResolver`.
    if (comptime capi_build_options.linked_storage) {
        if (handle.owned_lite_backend == null) {
            handle.prepareSearchRequest(.{}) catch |err| return capi.mapError(err);
            var failure: kernel_owner_abi.FailureIdentity = .{};
            const response = local_query_client.executeJsonAlloc(
                std.heap.c_allocator,
                handle.database(),
                table_name,
                request_json.bytes(),
                .public,
                .{},
                null,
                null,
                null,
                &failure,
            ) catch |err| return capi.mapError(err);
            out_buf.* = .{ .ptr = response.json.ptr, .len = response.json.len };
            return .ok;
        }
    }

    var lite_semantic_resolver = LiteSemanticResolver{ .handle = handle, .embeds = handle.lite_profile == .native };
    defer lite_semantic_resolver.deinit();
    var owned = query_api.parsePublicQueryRequest(
        handle.alloc,
        lite_semantic_resolver.resolver(),
        table_name,
        request_json.bytes(),
    ) catch |err| {
        if (err == error.AmbiguousSemanticIndex and lite_semantic_resolver.candidates.items.len != 0) {
            var detail: [512]u8 = undefined;
            return capi.mapErrorContext(err, std.fmt.bufPrint(&detail, "several embeddings indexes fit; name one of: {s}", .{lite_semantic_resolver.candidates.items}) catch "several embeddings indexes fit");
        }
        return capi.mapError(err);
    };
    defer owned.deinit(handle.alloc);
    owned.req.graph_owning_table = table_name;
    owned.req.graph_index_complete_snapshot = true;

    const DbSearchQuery = struct {
        const Result = struct {
            search: db_mod.types.SearchResult,
            meta: query_api.QueryResponseMeta,
        };
        // A standalone Lite read owns its primary and index identity.
        // Stamping the latest identity before admission can disqualify a
        // compatible earlier publication while replay is behind.
        fn local(h: *Handle, request: *db_mod.types.SearchRequest, wait: bool) !?Result {
            if (h.readable_lease_hook != null or h.owned_lite_backend == null) return null;
            if (request.read_mode != null and request.read_mode != .published and request.read_mode != .at_least) return null;
            if (request.relation_aggregations_json.len != 0) return null;
            var probe = request.*;
            if (probe.read_mode == null) probe.read_mode = .published;
            try h.prepareSearchRequest(probe);
            // A pinned, explicit or provider-backed request has its own
            // deadline and visibility contract. Never silently reinterpret it.
            const may_wait = wait and request.read_mode == null and
                request.minimum_revision == null and request.identity_read_generation == null and
                request.execution_deadline_ns == null and request.cancellation == null and
                request.dense == null and request.dense_queries.len == 0 and request.sparse == null and
                request.sparse_queries.len == 0 and request.graph_queries.len == 0;
            var captured = (if (may_wait)
                h.database().searchWithLiteAdmission(h.alloc, probe)
            else
                h.database().searchWithCapturedRequest(h.alloc, probe)) catch |err| switch (err) {
                error.UnsupportedQueryRequest => if (request.read_mode == null) return null else return err,
                else => return err,
            };
            // A legacy reduction can rerun the query. Keep its entire
            // lifecycle, including retries, under stamped admission.
            if (captured.result.read_revision == null or
                (probe.aggregations_json.len != 0 and captured.result.statement_aggregations.len == 0))
            {
                captured.result.deinit();
                if (request.read_mode != null) return error.UnsupportedQueryRequest;
                return null;
            }
            request.identity_read_generation = captured.request.identity_read_generation;
            var meta: query_api.QueryResponseMeta = .{};
            _ = meta.takeStatementAggregations(&captured.result);
            return .{ .search = captured.result, .meta = meta };
        }
        pub fn run(_: @This(), h: *Handle, req: db_mod.types.SearchRequest) !Result {
            var search = try h.database().*.search(h.alloc, req);
            errdefer search.deinit();
            var meta: query_api.QueryResponseMeta = .{};
            if (meta.takeStatementAggregations(&search)) return .{ .search = search, .meta = meta };
            const aggregations = try liteQueryAggregationsAlloc(h, req, &search);
            return .{ .search = search, .meta = .{ .aggregation_results = aggregations } };
        }
    };
    var result = (DbSearchQuery.local(handle, &owned.req, wait_for_publication) catch |err| switch (err) {
        error.LiteRankedAdmissionPending => return null,
        else => return capi.mapError(err),
    }) orelse
        (runAtStampedGeneration(handle, &owned.req, DbSearchQuery{}) catch |err| return capi.mapError(err));
    defer result.search.deinit();
    defer result.meta.deinit(handle.alloc);

    var response = query_api.encodeQueryResponses(
        handle.alloc,
        table_name,
        owned.req,
        result.meta,
        result.search,
    ) catch |err| return capi.mapError(err);
    defer response.deinit(handle.alloc);

    out_buf.* = dupBytes(response.json) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

/// A Lite search's aggregations: ordinary ones over every match, and each
/// `aggregations.<name>.from` relation over its members, read with the same
/// engine. The page and graph results come from `result`; retriever lists and
/// the fused window were captured by the search itself.
fn liteQueryAggregationsAlloc(handle: *Handle, req: db_mod.types.SearchRequest, result: *const db_mod.types.SearchResult) ![]aggregations_mod.SearchAggregationResult {
    if (req.aggregations_json.len == 0 and req.relation_aggregations_json.len == 0) return &.{};
    const alloc = handle.alloc;
    var out = std.ArrayListUnmanaged(aggregations_mod.SearchAggregationResult).empty;
    errdefer {
        for (out.items) |*item| item.deinit(alloc);
        out.deinit(alloc);
    }
    const Aggregate = struct {
        fn run(h: *Handle, out_list: *std.ArrayListUnmanaged(aggregations_mod.SearchAggregationResult), source_req: db_mod.types.SearchRequest, aggregations_json: []const u8) !void {
            const a = h.alloc;
            const plan = @import("../api/aggregation_plan.zig");
            var full = plan.aggregationCollectionRequest(source_req, plan.aggregationFullResultBudget(), source_req.identity_read_generation);
            full.aggregations_json = "";
            full.relation_aggregations_json = "";
            full.captured_relations = &.{};
            full.relation_aggregation_sources = .{};
            full.graph_queries = &.{};
            // The rerun loads the paths these aggregations read.
            var original = source_req;
            original.aggregations_json = aggregations_json;
            var source = try plan.collectFullResult(a, original, full, plan.SearchCapability.borrow(h.database()), "lite");
            defer source.deinit();
            const requests = try query_api.parseAggregationRequestsJson(a, aggregations_json);
            defer query_api.freeAggregationRequests(a, requests);
            const computed = try aggregations_mod.computeSearchAggregations(a, requests, source, .{
                .index_manager = h.database().*.core.index_manager,
                .full_text_index_name = source_req.index_name,
                .identity_read_generation = source_req.identity_read_generation orelse 0,
            });
            var moved: usize = 0;
            defer {
                for (computed[moved..]) |*item| item.deinit(a);
                a.free(computed);
            }
            try out_list.ensureUnusedCapacity(a, computed.len);
            for (computed) |*item| {
                // Labels may borrow from `source`, which is released here.
                try aggregations_mod.cloneSearchAggregationResultLabelsDeep(a, item);
                out_list.appendAssumeCapacity(item.*);
                moved += 1;
            }
        }
    };
    if (req.aggregations_json.len > 0) try Aggregate.run(handle, &out, req, req.aggregations_json);
    if (req.relation_aggregations_json.len == 0) return try out.toOwnedSlice(alloc);

    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const arena = arena_state.allocator();
    const parsed = try std.json.parseFromSliceLeaky(std.json.Value, arena, req.relation_aggregations_json, .{});
    var groups = std.StringArrayHashMapUnmanaged(std.json.ObjectMap).empty;
    var it = parsed.object.iterator();
    while (it.next()) |entry| {
        const from = entry.value_ptr.object.get("from").?.string;
        const group = try groups.getOrPut(arena, from);
        if (!group.found_existing) group.value_ptr.* = .empty;
        try group.value_ptr.put(arena, entry.key_ptr.*, entry.value_ptr.object.get("aggregation").?);
    }
    for (groups.keys(), groups.values()) |from, aggregations| {
        var ids = std.ArrayListUnmanaged([]const u8).empty;
        if (std.mem.eql(u8, from, "$query_results")) {
            for (result.hits) |hit| try ids.append(arena, hit.id);
        } else if (std.mem.startsWith(u8, from, "$graph_results.")) {
            const name = from["$graph_results.".len..];
            const graph = for (result.graph_results) |graph| {
                if (std.mem.eql(u8, graph.name, name)) break graph;
            } else return error.InvalidQueryRequest;
            for (graph.nodes) |node| {
                if (node.table) |table| if (!std.mem.eql(u8, table, req.graph_owning_table)) continue;
                try ids.append(arena, node.key);
            }
        } else if (result.relationMembers(from)) |members| {
            for (members) |id| try ids.append(arena, id);
        } else return error.UnsupportedQueryRequest;
        var member_req: db_mod.types.SearchRequest = .{
            .query = if (ids.items.len == 0) .{ .match_none = {} } else .match_all,
            .filter_doc_ids = ids.items,
            .filter_doc_ids_positive = true,
            .identity_read_generation = req.identity_read_generation,
            .execution_deadline_ns = req.execution_deadline_ns,
            .cancellation = req.cancellation,
        };
        member_req.authorization_filter_query_json = req.authorization_filter_query_json;
        const aggregations_json = try std.json.Stringify.valueAlloc(arena, std.json.Value{ .object = aggregations }, .{});
        try Aggregate.run(handle, &out, member_req, aggregations_json);
    }
    return try out.toOwnedSlice(alloc);
}

/// SQL over the embedded database catalog. Output is always freed by
/// antfly_buffer_free, including structured SQL diagnostics on failure.
pub fn antfly_db_sql_json(handle_ptr: ?*anyopaque, request_json: capi.Slice, out_buf: *capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_sql_json), .{ .name = "antfly_db_sql_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    out_buf.* = .{};
    const entry = HandleEntry.capture(handle_ptr) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    // Free independent preparation memory outside the API/path gates, but
    // retain these pins until every byte is refunded to its stable owner.
    defer entry.release();
    const admission = entry.preparationAdmission();
    var budget = admission.budget(std.heap.c_allocator);
    var prepared = PreparedEmbeddedSql.init(&budget, request_json.bytes());
    defer if (prepared) |*value| value.deinit() else |_| {};
    if (comptime builtin.is_test) if (admission.test_after_prepare) |hook|
        hook.notify(hook.ptr, budget.live, budget.peak, if (prepared) |_| true else |_| false);
    const intent: StorageIntent = if (prepared) |value|
        (if (@import("sql.zig").statementMayMutate(value.compiled.statement)) .mutation else .read_only)
    else |_|
        .read_only;
    var guard = enterWithAdmissionRetry(entry, handle_ptr, .exclusive, intent, true).?;
    defer guard.leaveAccess();
    if (guard.entry_error) |code| {
        return capi.ensureError(code, @src().fn_name);
    }
    const handle = guard.handle;
    if (handle.parent_id != null) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": SQL sessions require a root database handle");
    const receipt_scope = beginOutcomeReceipts(guard.lock_handle);
    defer receipt_scope.end();
    // Managed owners require Raft routing and credentials supplied by API SQL.
    if (handle.storage_owner_context != null or handle.storage_owner_path != null or handle.storage_owner_group_id != 0 or handle.readable_lease_hook != null) return capi.recordError(.unsupported, @src().fn_name ++ ": storage owner binding is already configured");
    // WS3: thread this call's own `HandleGuard` into the single-table SQL
    // mutate path (see `sql.zig`'s `Adapter.writer_lane_hook`) so a write
    // issued through `antfly_db_sql_json` releases the connection-level locks
    // across its durability wait too, like every other capi write export.
    const result = if (prepared) |*value|
        executePreparedEmbeddedSql(handle, "default", request_json.bytes(), &budget, value, out_buf, writerLaneHookFromGuard(&guard))
    else |err|
        embeddedSqlPreparationFailure(handle, request_json.bytes(), err);
    result catch |err| {
        if (err == error.RowPolicyAuthenticationRequired) return capi.recordError(.unsupported, @src().fn_name ++ ": row policy requires an authenticated identity");
        const diagnostic = antfly.capi_dependencies.sql_errors.describe(err);
        if (std.mem.eql(u8, diagnostic.code, "XX000")) std.log.warn("Embedded SQL execution internal failure err={s}", .{@errorName(err)});
        if (out_buf.ptr == null) {
            var receipt_buf: [@import("outcome_receipts.zig").max_text_len]u8 = undefined;
            // An autocommit write of unknown outcome carries its receipt.
            out_buf.* = (if (@import("outcome_receipts.zig").lastReceipt()) |receipt|
                stringifyJson(.{ .@"error" = diagnostic, .outcome_receipt = @import("outcome_receipts.zig").format(receipt, &receipt_buf) })
            else
                stringifyJson(.{ .@"error" = diagnostic })) catch |encoding_error| return capi.mapErrorContext(encoding_error, @src().fn_name);
        }
        // Preserve request-owned parameter/column context before its arena is freed.
        return capi.recordError(@import("sql_cursor.zig").diagnosticCode(diagnostic), if (err == error.SqlUntranslatableCharacter and out_buf.ptr != null) out_buf.ptr.?[0..out_buf.len] else diagnostic.message);
    };
    return .ok;
}

const EmbeddedSqlRequest = struct {
    statement: []const u8,
    parameters: []const std.json.Value = &.{},
    limit: usize = 128,
    session_id: ?u64 = null,
    database: ?[]const u8 = null,
    namespace: ?[]const u8 = null,
};
const EmbeddedSqlBudget = antfly.capi_dependencies.sql_memory_budget;
const PreparedEmbeddedSql = struct {
    parsed: std.json.Parsed(EmbeddedSqlRequest),
    compiled: @import("sql.zig").compiler.Compiled,

    fn init(budget: *EmbeddedSqlBudget, request_json: []const u8) !PreparedEmbeddedSql {
        if (request_json.len > @import("sql.zig").runtime.resource_limits.request_bytes) return error.SqlRequestTooLarge;
        const a = budget.allocator();
        var parsed = record_reader.parseFromSlice(EmbeddedSqlRequest, a, request_json, .{ .allocate = .alloc_always, .parse_numbers = false }) catch |err| {
            if (err == error.OutOfMemory) {
                // A request-local program limit is distinct from shared
                // preparation pressure (or a backing allocator failure).
                return if (budget.exhausted) error.SqlWorkingMemoryLimitExceeded else err;
            }
            return error.InvalidSqlParameters;
        };
        errdefer parsed.deinit();
        if (parsed.value.database != null or parsed.value.namespace != null) return error.UnsupportedSqlExecution;
        const compiled = @import("sql.zig").compiler.compile(a, parsed.value.statement, .{}) catch |err| {
            if (err == error.OutOfMemory and budget.exhausted) return error.SqlWorkingMemoryLimitExceeded;
            return err;
        };
        return .{ .parsed = parsed, .compiled = compiled };
    }
    fn deinit(self: *PreparedEmbeddedSql) void {
        self.compiled.deinit();
        self.parsed.deinit();
    }
};

fn embeddedSqlPreparationFailure(handle: *Handle, request_json: []const u8, failure: anyerror) anyerror!void {
    // Preserve session validation and failed-transaction semantics even when
    // schema-independent preparation failed before acquiring the handle.
    const session = try @import("sql_session.zig").requestSession(handle, request_json);
    if (session) |value| if (value.active) {
        value.failed = true;
    };
    return failure;
}

pub fn executeEmbeddedSql(handle: *Handle, table_name: []const u8, request_json: []const u8, out_buf: *capi.Buffer) !void {
    var budget = EmbeddedSqlBudget{ .backing = handle.alloc, .limit = @import("sql.zig").runtime.resource_limits.preparation_bytes };
    var prepared = PreparedEmbeddedSql.init(&budget, request_json) catch |err| return embeddedSqlPreparationFailure(handle, request_json, err);
    defer prepared.deinit();
    // No `HandleGuard` in scope at this table-scoped entry point (unlike
    // `antfly_db_sql_json`): keep pre-WS3 behavior rather than fabricate one.
    return executePreparedEmbeddedSql(handle, table_name, request_json, &budget, &prepared, out_buf, null);
}

fn executePreparedEmbeddedSql(
    handle: *Handle,
    table_name: []const u8,
    request_json: []const u8,
    budget: *EmbeddedSqlBudget,
    prepared: *PreparedEmbeddedSql,
    out_buf: *capi.Buffer,
    writer_lane_hook: ?@import("../storage/db/execution_resources.zig").WriterLaneReleaseHook,
) !void {
    const session = try @import("sql_session.zig").requestSession(handle, request_json);
    errdefer if (session) |value| {
        if (value.active) value.failed = true;
    };
    var row_policy_lease = try handle.database().*.local_execution.row_policy_gate.enterRaw();
    defer row_policy_lease.release();
    const sql = @import("sql.zig");
    const Budget = EmbeddedSqlBudget;
    const temporary = budget.allocator();
    const parsed = &prepared.parsed;
    const compiled = &prepared.compiled;
    try requireEmbeddedSqlCatalogOwnership(handle, compiled.statement);
    // Allocate the fallback receipt before entering any commit path.
    var commit_receipt: ?[]u8 = switch (compiled.statement) {
        .insert, .update, .delete, .commit, .create_table, .drop_table, .catalog_ddl => try std.heap.c_allocator.alloc(u8, 512),
        else => null,
    };
    defer if (commit_receipt) |buffer| std.heap.c_allocator.free(buffer);
    if (compiled.statement == .begin) {
        const upper = try std.ascii.allocUpperString(temporary, parsed.value.statement);
        defer temporary.free(upper);
        if (std.mem.indexOf(u8, upper, "ISOLATION") == null) compiled.statement.begin.isolation = .read_committed;
    }
    if (session) |value| {
        var transaction_id: ?db_mod.types.TxnId = null;
        const controlled = value.control(compiled.statement, &transaction_id) catch |err| {
            if (transaction_id) |id| out_buf.* = embeddedSqlUnknownReceipt(&commit_receipt, id);
            return err;
        };
        if (controlled) |output| {
            var result = output;
            defer result.deinit();
            out_buf.* = stringifyJson(result.output) catch |err| {
                if (result.output.mutation_outcome != null) {
                    out_buf.* = embeddedSqlCommitReceipt(&commit_receipt, result.output);
                    return;
                }
                return err;
            };
            return;
        }
        if (value.failed) return error.SqlTransactionAborted;
        if (value.active and (compiled.statement == .create_table or compiled.statement == .drop_table or compiled.statement == .catalog_ddl or compiled.statement == .policy_ddl)) return error.UnsupportedSqlExecution;
    }
    var adapter = sql.Adapter(antfly){ .graph_parameters = parsed.value.parameters, .transaction = session, .handle = handle, .db = handle.database(), .table_name = table_name, .read_only = !liteOpenModeCanWrite(handle.open_mode) or (if (session) |value| value.read_only else false), .writer_lane_hook = writer_lane_hook };
    var error_context: antfly.capi_dependencies.sql_errors.Context = .{};
    var result = sql.runtime.execute(handle.alloc, adapter.backend(), compiled, parsed.value.parameters, .{ .result_rows = parsed.value.limit, .error_context = &error_context }) catch |err| {
        if (err == error.SqlNotNullViolation or err == error.SqlUntranslatableCharacter) out_buf.* = try stringifyJson(.{ .@"error" = error_context.diagnostic(err) });
        if (err == error.SqlMutationOutcomeUnknown) if (adapter.outcome_transaction_id) |txn_id| {
            out_buf.* = embeddedSqlUnknownReceipt(&commit_receipt, txn_id);
        };
        return err;
    };
    defer result.deinit();
    if (session) |value| if (value.active) {
        result.output.mutation_outcome = null;
    };
    var encoding_budget = Budget{ .backing = handle.alloc, .limit = 16 * 1024 * 1024 };
    const bytes = std.json.Stringify.valueAlloc(encoding_budget.allocator(), result.output, .{}) catch |err| {
        if (result.output.mutation_outcome != null) {
            // Encoding failure after commit must never invite a mutation retry.
            // Preserve the authoritative commit outcome in a bounded envelope.
            out_buf.* = embeddedSqlCommitReceipt(&commit_receipt, result.output);
            return;
        }
        if (err == error.OutOfMemory and encoding_budget.exhausted) return error.SqlWorkingMemoryLimitExceeded;
        return err;
    };
    defer encoding_budget.allocator().free(bytes);
    out_buf.* = dupBytes(bytes) catch |err| {
        if (result.output.mutation_outcome != null) {
            out_buf.* = embeddedSqlCommitReceipt(&commit_receipt, result.output);
            return;
        }
        return err;
    };
}

pub fn embeddedSqlUnknownReceipt(reserved: *?[]u8, txn_id: db_mod.types.TxnId) capi.Buffer {
    const buffer = reserved.*.?;
    @memset(buffer, ' ');
    const txn_hex = std.fmt.bytesToHex(txn_id, .lower);
    _ = std.fmt.bufPrint(buffer, "{f}", .{std.json.fmt(.{
        .transaction_id = @as([]const u8, &txn_hex),
        .@"error" = .{ .code = "40003", .message = "The mutation outcome is unknown. Reconcile the native transaction receipt; do not replay the statement.", .retryable = false },
    }, .{})}) catch unreachable;
    reserved.* = null;
    return .{ .ptr = buffer.ptr, .len = buffer.len };
}

pub fn embeddedSqlCommitReceipt(reserved: *?[]u8, output: antfly.capi_dependencies.sql_runtime.Output) capi.Buffer {
    const buffer = reserved.*.?;
    @memset(buffer, ' ');
    // Only runtime-owned INSERT/UPDATE/DELETE tags and bounded enum/integer
    // fields enter this envelope; 512 bytes exceeds their maximum encoding.
    _ = std.fmt.bufPrint(buffer, "{f}", .{std.json.fmt(.{
        .mutation_outcome = output.mutation_outcome.?,
        .rows_affected = output.rows_affected,
        .command_tag = output.command_tag,
        .@"error" = .{ .code = "53200", .message = "The mutation committed but its full response could not be allocated.", .retryable = false },
    }, .{})}) catch unreachable;
    reserved.* = null;
    return .{ .ptr = buffer.ptr, .len = buffer.len };
}

/// Convert the legacy C array to the named object used for aggregation
/// projection planning. Duplicate names cannot be represented in that object.
fn aggregationProjectionHint(arena: Allocator, requests: []const JsonSearchAggregationRequest) Allocator.Error!?std.json.Value {
    var object: std.json.ObjectMap = .empty;
    for (requests) |request| {
        if (object.contains(request.name)) return null;
        var fields: std.json.ObjectMap = .empty;
        try fields.put(arena, "type", .{ .string = request.type });
        try fields.put(arena, "field", .{ .string = request.field });
        if (request.fixed_interval.len != 0) try fields.put(arena, "fixed_interval", .{ .string = request.fixed_interval });
        if (request.calendar_interval.len != 0) try fields.put(arena, "calendar_interval", .{ .string = request.calendar_interval });
        if (request.aggregations.len != 0) {
            const nested = try aggregationProjectionHint(arena, request.aggregations) orelse return null;
            try fields.put(arena, "sub_aggregations", nested);
        }
        try object.put(arena, request.name, .{ .object = fields });
    }
    return .{ .object = object };
}

pub fn antfly_db_search_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_json), .{ .name = "antfly_db_search_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const entry = HandleEntry.capture(handle_ptr) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    defer entry.release();
    const io = handleLockIo();
    const clock = std.Io.Clock.awake;
    var deadline: ?i96 = null;
    var backoff: i96 = std.time.ns_per_ms;
    while (true) {
        const budget = if (deadline) |end| end - clock.now(io).nanoseconds else null;
        if (budget != null and budget.? <= 0) return capi.mapError(error.IndexRebuilding);
        {
            var guard = enterWithAdmissionBudget(entry, handle_ptr, .read, .read_only, true, budget).?;
            defer guard.leaveAccess();
            if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
            const handle = guard.handle;
            if (!(requestLooksLikePublicQueryJson(handle.alloc, request_json.bytes()) catch |err| return capi.mapError(err)))
                return searchInternalQueryJson(handle_ptr, &guard, request_json, out_buf);

            const wait = if (guard.connection) |connection|
                connection.options.profile == .native and connection.options.open_mode == .writer
            else
                false;
            if (wait and @import("antfly_platform").env.getenv("ANTFLY_BENCH_QUERY_PROFILE") != null) {
                const connection = guard.connection.?;
                const root = connection.current.?;
                const file = &root.owned_lite_backend.?.native_docstore.?.file;
                std.log.info("antfly_bench_ranked phase=admit runtime={} committed={} durable={} index_changed={} maintenance={} pending_refresh={}", .{
                    root.lite_runtime_sequence, file.committedSequence(), file.durableSequence(), file.indexCatalogChangedAfter(root.lite_runtime_sequence), connection.owner.maintenance_turn_root != null, connection.owner.foreground_runtime_stale,
                });
            }
            if (searchPublicQueryAttempt(handle, handle.selected_table_name orelse "docs", request_json, out_buf, wait)) |code| return code;
            // Selection failed before evaluation. Drop the runtime and
            // reader slot for publication, keeping only the registry pin.
            // Follow the one-second ranked admission limit, shortened by
            // the remaining connection budget. No fresh budget on reentry.
            const allowance = @min(guard.admission_budget_ns orelse std.time.ns_per_s, std.time.ns_per_s);
            deadline = @min(deadline orelse std.math.maxInt(i96), clock.now(io).nanoseconds + allowance);
        }
        const left = deadline.? - clock.now(io).nanoseconds;
        if (left <= 0) return capi.mapError(error.IndexRebuilding);
        io.sleep(.fromNanoseconds(@min(backoff, left)), .awake) catch |err| return capi.mapError(err);
        backoff = @min(backoff * 2, 16 * std.time.ns_per_ms);
    }
}

fn searchInternalQueryJson(handle_ptr: ?*anyopaque, guard: *HandleGuard, request_json: capi.Slice, out_buf: *capi.Buffer) capi.ErrorCode {
    const allocator = guard.lock_handle.alloc;
    const Request = struct {
        mode: []const u8,
        index_name: []const u8 = "",
        text_query_type: []const u8 = "",
        text_query_json: []const u8 = "",
        field: []const u8 = "",
        text: []const u8 = "",
        vector: []const f32 = &.{},
        indices: []const u32 = &.{},
        values: []const f32 = &.{},
        k: u32 = 10,
        return_mode: []const u8 = "parent",
        max_chunks_per_parent: u32 = 0,
        limit: u32 = 10,
        offset: u32 = 0,
        include_stored: bool = true,
        filter_prefix: []const u8 = "",
        distance_over: ?f32 = null,
        distance_under: ?f32 = null,
        filter_ids: []const u64 = &.{},
        exclude_ids: []const u64 = &.{},
        identity_read_generation: ?u64 = null,
        aggregations: []const JsonSearchAggregationRequest = &.{},
    };
    var parsed = record_reader.parseFromSlice(Request, allocator, request_json.bytes(), .{}) catch |err| {
        return capi.mapError(err);
    };
    defer parsed.deinit();

    var query_arena = std.heap.ArenaAllocator.init(allocator);
    defer query_arena.deinit();
    const query_alloc = query_arena.allocator();

    const return_mode: db_mod.types.ReturnMode = if (std.mem.eql(u8, parsed.value.return_mode, "member"))
        .member
    else if (std.mem.eql(u8, parsed.value.return_mode, "chunk"))
        .chunk
    else if (std.mem.eql(u8, parsed.value.return_mode, "parent_with_chunks"))
        .parent_with_chunks
    else
        .parent;

    var req: db_mod.types.SearchRequest = .{
        .index_name = if (parsed.value.index_name.len > 0) parsed.value.index_name else null,
        .return_mode = return_mode,
        .max_chunks_per_parent = parsed.value.max_chunks_per_parent,
        .limit = parsed.value.limit,
        .offset = parsed.value.offset,
        .include_stored = parsed.value.include_stored,
        .filter_prefix = parsed.value.filter_prefix,
        .distance_over = parsed.value.distance_over,
        .distance_under = parsed.value.distance_under,
        .filter_ids = parsed.value.filter_ids,
        .exclude_ids = parsed.value.exclude_ids,
        .identity_read_generation = parsed.value.identity_read_generation,
    };

    if (std.mem.eql(u8, parsed.value.mode, "full_text")) {
        if (parsed.value.text_query_json.len > 0) {
            var parsed_query = std.json.parseFromSlice(std.json.Value, query_alloc, parsed.value.text_query_json, .{}) catch |err| return capi.mapErrorContext(err, @src().fn_name);
            defer parsed_query.deinit();
            req.full_text = parseTextQueryJson(query_alloc, parsed_query.value) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        } else {
            req.full_text = if (std.mem.eql(u8, parsed.value.text_query_type, "term"))
                .{ .term = .{ .field = parsed.value.field, .term = parsed.value.text } }
            else if (std.mem.eql(u8, parsed.value.text_query_type, "match"))
                .{ .match = .{ .field = parsed.value.field, .text = parsed.value.text } }
            else
                .{ .match_all = {} };
        }
    } else if (std.mem.eql(u8, parsed.value.mode, "dense")) {
        req.dense = .{
            .vector = parsed.value.vector,
            .k = parsed.value.k,
        };
    } else if (std.mem.eql(u8, parsed.value.mode, "sparse")) {
        req.sparse = .{
            .indices = parsed.value.indices,
            .values = parsed.value.values,
            .k = parsed.value.k,
        };
    } else {
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": search mode must be full_text, dense, or sparse");
    }

    if (guard.prepareStampedIndexRead(handle_ptr, req.index_name, req.identity_read_generation)) |code| return code;
    const handle = guard.handle;
    var result = runAtStampedGeneration(handle, &req, LocalSearchQuery{}) catch |err| return capi.mapError(err);
    defer result.deinit();

    var aggregation_results: []JsonSearchAggregationResult = &.{};
    if (parsed.value.aggregations.len > 0) {
        const plan = @import("../api/aggregation_plan.zig");
        var full_result: ?db_mod.types.SearchResult = null;
        defer {
            if (full_result) |*value| value.deinit();
        }
        if (!req.include_stored or !plan.aggregationCanUseCurrentResult(req, result)) {
            var agg_req = plan.aggregationFullResultRequest(req, result, "legacy Lite search") catch |err| return capi.mapError(err);
            // The rerun feeds only these aggregations; typed doc-value columns
            // can answer it without loading every stored document.
            var aggregations_scratch = std.heap.ArenaAllocator.init(handle.alloc);
            defer aggregations_scratch.deinit();
            const scratch = aggregations_scratch.allocator();
            if (aggregationProjectionHint(scratch, parsed.value.aggregations) catch |err| return capi.mapError(err)) |hint| {
                agg_req.doc_value_aggregations_json = std.json.Stringify.valueAlloc(scratch, hint, .{}) catch |err| return capi.mapError(err);
            }
            const Searcher = struct {
                handle: *Handle,

                pub fn search(self: @This(), _: Allocator, request: db_mod.types.SearchRequest) !db_mod.types.SearchResult {
                    return executeLocalSearch(self.handle, request);
                }
            };
            full_result = plan.collectAggregationFullResult(handle.alloc, req, agg_req, Searcher{ .handle = handle }, "legacy Lite search") catch |err| return capi.mapError(err);
        }
        const source = if (full_result) |*value| value else &result;
        const requests = toAggregationRequest(handle.alloc, parsed.value.aggregations) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        defer freeAggregationRequests(handle.alloc, requests);
        const backend_results = aggregations_mod.computeSearchAggregations(handle.alloc, requests, source.*, .{
            .index_manager = handle.database().*.core.index_manager,
            .full_text_index_name = req.index_name,
            .identity_read_generation = req.identity_read_generation.?,
        }) catch |err| return capi.mapError(err);
        defer aggregations_mod.deinitResults(handle.alloc, backend_results);
        aggregation_results = toJsonAggregationResults(handle.alloc, backend_results) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    }
    defer {
        for (aggregation_results) |*item| item.deinit(handle.alloc);
        if (aggregation_results.len > 0) handle.alloc.free(aggregation_results);
    }

    var hits = handle.alloc.alloc(JsonSearchHit, result.hits.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var count: usize = 0;
    defer {
        for (hits[0..count]) |*item| item.deinit(handle.alloc);
        if (hits.len > 0) handle.alloc.free(hits);
    }
    for (result.hits, 0..) |hit, i| {
        hits[i] = JsonSearchHit.init(handle.alloc, hit) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        count += 1;
    }
    var graph_results = handle.alloc.alloc(JsonGraphSearchResult, result.graph_results.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var graph_count: usize = 0;
    defer {
        for (graph_results[0..graph_count]) |*item| item.deinit(handle.alloc);
        if (graph_results.len > 0) handle.alloc.free(graph_results);
    }
    for (result.graph_results, 0..) |graph_result, i| {
        graph_results[i] = JsonGraphSearchResult.init(handle.alloc, graph_result, req.identity_read_generation) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        graph_count += 1;
    }
    out_buf.* = stringifyJson(JsonSearchResult{
        .total_hits = result.total_hits,
        .identity_read_generation = req.identity_read_generation,
        .hits = hits,
        .graph_results = graph_results,
        .aggregations = aggregation_results,
    }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_search_dense(
    handle_ptr: ?*anyopaque,
    index_name: capi.Slice,
    vector_ptr: ?[*]const f32,
    vector_len: usize,
    k: u32,
    limit: u32,
    offset: u32,
    out_result: *capi.PackedDenseSearchResult,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_dense), .{ .name = "antfly_db_search_dense" }), .{ handle_ptr, index_name, vector_ptr, vector_len, k, limit, offset, out_result });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    if (vector_ptr == null or vector_len == 0) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": query vector must be nonempty and have a non-null pointer");
    if (guard.prepareStampedIndexRead(handle_ptr, index_name.bytes(), null)) |code| return code;
    const handle = guard.handle;
    handle.prepareDenseSearchRequest(index_name.bytes(), vector_ptr.?[0..vector_len], k, limit, offset) catch |err| return capi.mapError(err);
    const identity_read_generation = currentIdentityReadGenerationForHandle(handle, null) catch |err| return capi.mapError(err);

    const fast = searchDensePackedFast(handle, index_name.bytes(), vector_ptr.?[0..vector_len], k, limit, offset, identity_read_generation, out_result) catch |err| return capi.mapError(err);
    if (fast) return .ok;

    var owned = searchDenseOwned(handle, index_name.bytes(), vector_ptr.?[0..vector_len], k, limit, offset) catch |err| return capi.mapError(err);
    defer owned.deinit();

    packDenseHits(owned.total_hits, owned.ids, owned.scores, owned.identity_read_generation, out_result) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_search_dense_profile(
    handle_ptr: ?*anyopaque,
    index_name: capi.Slice,
    vector_ptr: ?[*]const f32,
    vector_len: usize,
    k: u32,
    limit: u32,
    offset: u32,
    out_profile: *capi.DenseSearchProfile,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_dense_profile), .{ .name = "antfly_db_search_dense_profile" }), .{ handle_ptr, index_name, vector_ptr, vector_len, k, limit, offset, out_profile });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    if (vector_ptr == null or vector_len == 0) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": query vector must be nonempty and have a non-null pointer");
    if (guard.prepareStampedIndexRead(handle_ptr, index_name.bytes(), null)) |code| return code;
    const handle = guard.handle;
    handle.prepareDenseSearchRequest(index_name.bytes(), vector_ptr.?[0..vector_len], k, limit, offset) catch |err| return capi.mapError(err);

    var profiled = searchDenseOwnedProfiled(handle, index_name.bytes(), vector_ptr.?[0..vector_len], k, limit, offset) catch |err| return capi.mapError(err);
    defer profiled.deinit();

    out_profile.* = .{
        .total_ns = profiled.total_ns,
        .index_lookup_ns = profiled.index_lookup_ns,
        .search_ns = profiled.search_ns,
        .hits_ns = profiled.hits_ns,
        .fallback_ns = profiled.fallback_ns,
        .hbc_total_ns = profiled.hbc_total_ns,
        .hbc_setup_ns = profiled.hbc_setup_ns,
        .hbc_root_load_ns = profiled.hbc_root_load_ns,
        .hbc_node_cache_miss_ns = profiled.hbc_node_cache_miss_ns,
        .hbc_node_cache_misses = profiled.hbc_node_cache_misses,
        .hbc_quantized_cache_miss_ns = profiled.hbc_quantized_cache_miss_ns,
        .hbc_quantized_cache_misses = profiled.hbc_quantized_cache_misses,
        .hbc_child_expand_ns = profiled.hbc_child_expand_ns,
        .hbc_leaf_score_ns = profiled.hbc_leaf_score_ns,
        .hbc_rerank_ns = profiled.hbc_rerank_ns,
        .hbc_rerank_vector_load_ns = profiled.hbc_rerank_vector_load_ns,
        .hbc_rerank_distance_ns = profiled.hbc_rerank_distance_ns,
        .hbc_nodes_visited = profiled.hbc_nodes_visited,
        .hbc_leaves_explored = profiled.hbc_leaves_explored,
        .hbc_reranked_vectors = profiled.hbc_reranked_vectors,
        .hit_count = profiled.hit_count,
        .total_hits = profiled.total_hits,
        .used_fast_path = profiled.used_fast_path,
    };
    return .ok;
}

pub fn antfly_db_dense_noop(handle_ptr: ?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_dense_noop), .{ .name = "antfly_db_dense_noop" }), .{handle_ptr});
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    _ = guard.handle;
    return .ok;
}

pub fn antfly_db_dense_fixed_packed_result(
    handle_ptr: ?*anyopaque,
    out_result: *capi.PackedDenseSearchResult,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_dense_fixed_packed_result), .{ .name = "antfly_db_dense_fixed_packed_result" }), .{ handle_ptr, out_result });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;

    const ids = [_][]const u8{ "doc-fixed-1", "doc-fixed-2", "doc-fixed-3" };
    const scores = [_]f32{ 0.125, 0.25, 0.5 };
    packDenseHits(@intCast(ids.len), &ids, &scores, currentIdentityReadGenerationForHandle(handle, null) catch |err| return capi.mapError(err), out_result) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_search_dense_wire(
    handle_ptr: ?*anyopaque,
    request_buf: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_dense_wire), .{ .name = "antfly_db_search_dense_wire" }), .{ handle_ptr, request_buf, out_buf });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const allocator = guard.lock_handle.alloc;

    var req = search_wire.decodeDenseRequest(allocator, request_buf.bytes()) catch |err| return capi.mapError(err);
    defer search_wire.freeDenseRequest(allocator, &req);
    if (guard.prepareStampedIndexRead(handle_ptr, req.index_name, null)) |code| return code;
    const handle = guard.handle;
    handle.prepareDenseSearchRequest(req.index_name, req.vector, req.k, req.limit, req.offset) catch |err| return capi.mapError(err);

    const identity_read_generation = currentIdentityReadGenerationForHandle(handle, null) catch |err| return capi.mapError(err);
    const maybe_fast = searchDenseWireFast(handle, req.index_name, req.vector, req.k, req.limit, req.offset, identity_read_generation) catch |err| return capi.mapError(err);
    if (maybe_fast) |out| {
        out_buf.* = out;
        return .ok;
    }

    var owned = searchDenseOwned(handle, req.index_name, req.vector, req.k, req.limit, req.offset) catch |err| return capi.mapError(err);
    defer owned.deinit();

    out_buf.* = search_wire.encodeDenseResponseAtGeneration(owned.total_hits, owned.ids, owned.scores, owned.identity_read_generation) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_search_dense_wire_profile(
    handle_ptr: ?*anyopaque,
    request_buf: capi.Slice,
    out_buf: *capi.Buffer,
    out_profile: *capi.DenseWireSearchProfile,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_dense_wire_profile), .{ .name = "antfly_db_search_dense_wire_profile" }), .{ handle_ptr, request_buf, out_buf, out_profile });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const allocator = guard.lock_handle.alloc;

    var req = search_wire.decodeDenseRequest(allocator, request_buf.bytes()) catch |err| return capi.mapError(err);
    defer search_wire.freeDenseRequest(allocator, &req);
    if (guard.prepareStampedIndexRead(handle_ptr, req.index_name, null)) |code| return code;
    const handle = guard.handle;
    handle.prepareDenseSearchRequest(req.index_name, req.vector, req.k, req.limit, req.offset) catch |err| return capi.mapError(err);

    const profiled = searchDenseWireOwnedProfiled(handle, request_buf.bytes()) catch |err| return capi.mapError(err);
    out_buf.* = profiled.out;
    out_profile.* = .{
        .total_ns = profiled.total_ns,
        .decode_ns = profiled.decode_ns,
        .search_ns = profiled.search_ns,
        .resolve_ns = profiled.resolve_ns,
        .encode_ns = profiled.encode_ns,
        .fallback_ns = profiled.fallback_ns,
        .hbc_total_ns = profiled.hbc_total_ns,
        .hbc_setup_ns = profiled.hbc_setup_ns,
        .hbc_root_load_ns = profiled.hbc_root_load_ns,
        .hbc_node_cache_miss_ns = profiled.hbc_node_cache_miss_ns,
        .hbc_node_cache_misses = profiled.hbc_node_cache_misses,
        .hbc_quantized_cache_miss_ns = profiled.hbc_quantized_cache_miss_ns,
        .hbc_quantized_cache_misses = profiled.hbc_quantized_cache_misses,
        .hbc_child_expand_ns = profiled.hbc_child_expand_ns,
        .hbc_leaf_score_ns = profiled.hbc_leaf_score_ns,
        .hbc_rerank_ns = profiled.hbc_rerank_ns,
        .hbc_rerank_vector_load_ns = profiled.hbc_rerank_vector_load_ns,
        .hbc_rerank_distance_ns = profiled.hbc_rerank_distance_ns,
        .hbc_nodes_visited = profiled.hbc_nodes_visited,
        .hbc_leaves_explored = profiled.hbc_leaves_explored,
        .hbc_reranked_vectors = profiled.hbc_reranked_vectors,
        .hit_count = profiled.hit_count,
        .total_hits = profiled.total_hits,
        .used_fast_path = profiled.used_fast_path,
    };
    return .ok;
}

pub fn antfly_db_search_text_match(
    handle_ptr: ?*anyopaque,
    index_name: capi.Slice,
    field: capi.Slice,
    text: capi.Slice,
    limit: u32,
    offset: u32,
    out_result: *capi.DenseSearchResult,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_text_match), .{ .name = "antfly_db_search_text_match" }), .{ handle_ptr, index_name, field, text, limit, offset, out_result });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const selected = if (index_name.len == 0) tables_api.default_full_text_index_name else index_name.bytes();
    if (guard.prepareStampedIndexRead(handle_ptr, selected, null)) |code| return code;
    const handle = guard.handle;
    var owned = searchTextMatchOwned(handle, index_name.bytes(), field.bytes(), text.bytes(), "", 1.0, limit, offset) catch |err| return capi.mapError(err);
    defer owned.deinit();

    const result_alloc = std.heap.c_allocator;
    const hits = result_alloc.alloc(capi.DenseSearchHit, owned.ids.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var initialized: usize = 0;
    errdefer {
        for (hits[0..initialized]) |hit| {
            if (hit.id_ptr != null and hit.id_len > 0) result_alloc.free(hit.id_ptr.?[0..hit.id_len]);
        }
        result_alloc.free(hits);
    }
    for (owned.ids, owned.scores, 0..) |id, score, i| {
        const duped = result_alloc.dupe(u8, id) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        hits[i] = .{
            .id_ptr = duped.ptr,
            .id_len = duped.len,
            .score = score,
        };
        initialized += 1;
    }
    out_result.* = .{
        .hits_ptr = hits.ptr,
        .hit_count = hits.len,
        .total_hits = owned.total_hits,
        .identity_read_generation = owned.identity_read_generation,
    };
    return .ok;
}

pub fn antfly_db_search_text_match_wire(
    handle_ptr: ?*anyopaque,
    request_buf: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_text_match_wire), .{ .name = "antfly_db_search_text_match_wire" }), .{ handle_ptr, request_buf, out_buf });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const allocator = guard.lock_handle.alloc;

    var req = search_wire.decodeTextMatchRequest(allocator, request_buf.bytes()) catch |err| return capi.mapError(err);
    defer search_wire.freeTextMatchRequest(allocator, &req);
    const selected = if (req.index_name.len == 0) tables_api.default_full_text_index_name else req.index_name;
    if (guard.prepareStampedIndexRead(handle_ptr, selected, null)) |code| return code;
    const handle = guard.handle;

    var owned = searchTextMatchOwned(handle, req.index_name, req.field, req.text, req.analyzer, req.boost, req.limit, req.offset) catch |err| return capi.mapError(err);
    defer owned.deinit();

    out_buf.* = search_wire.encodeDenseResponseAtGeneration(owned.total_hits, owned.ids, owned.scores, owned.identity_read_generation) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_search_text_term_wire(
    handle_ptr: ?*anyopaque,
    request_buf: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_text_term_wire), .{ .name = "antfly_db_search_text_term_wire" }), .{ handle_ptr, request_buf, out_buf });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const allocator = guard.lock_handle.alloc;

    var req = search_wire.decodeTextTermRequest(allocator, request_buf.bytes()) catch |err| return capi.mapError(err);
    defer search_wire.freeTextTermRequest(allocator, &req);
    const selected = if (req.index_name.len == 0) tables_api.default_full_text_index_name else req.index_name;
    if (guard.prepareStampedIndexRead(handle_ptr, selected, null)) |code| return code;
    const handle = guard.handle;

    var owned = searchTextTermOwned(handle, req.index_name, req.field, req.text, req.boost, req.limit, req.offset) catch |err| return capi.mapError(err);
    defer owned.deinit();

    out_buf.* = search_wire.encodeDenseResponseAtGeneration(owned.total_hits, owned.ids, owned.scores, owned.identity_read_generation) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_search_text_match_phrase_wire(
    handle_ptr: ?*anyopaque,
    request_buf: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_text_match_phrase_wire), .{ .name = "antfly_db_search_text_match_phrase_wire" }), .{ handle_ptr, request_buf, out_buf });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const allocator = guard.lock_handle.alloc;

    var req = search_wire.decodeTextMatchPhraseRequest(allocator, request_buf.bytes()) catch |err| return capi.mapError(err);
    defer search_wire.freeTextMatchPhraseRequest(allocator, &req);
    const selected = if (req.index_name.len == 0) tables_api.default_full_text_index_name else req.index_name;
    if (guard.prepareStampedIndexRead(handle_ptr, selected, null)) |code| return code;
    const handle = guard.handle;

    var owned = searchTextMatchPhraseOwned(handle, req.index_name, req.field, req.text, req.analyzer, req.fuzziness, req.auto, req.boost, req.limit, req.offset) catch |err| return capi.mapError(err);
    defer owned.deinit();

    out_buf.* = search_wire.encodeDenseResponseAtGeneration(owned.total_hits, owned.ids, owned.scores, owned.identity_read_generation) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_search_hits_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_result: *capi.DenseSearchResult,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_search_hits_json), .{ .name = "antfly_db_search_hits_json" }), .{ handle_ptr, request_json, out_result });
    capi.clearLastError();
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const allocator = guard.lock_handle.alloc;
    const Request = struct {
        mode: []const u8,
        index_name: []const u8 = "",
        text_query_type: []const u8 = "",
        text_query_json: []const u8 = "",
        field: []const u8 = "",
        text: []const u8 = "",
        vector: []const f32 = &.{},
        indices: []const u32 = &.{},
        values: []const f32 = &.{},
        k: u32 = 10,
        return_mode: []const u8 = "parent",
        max_chunks_per_parent: u32 = 0,
        limit: u32 = 10,
        offset: u32 = 0,
        include_stored: bool = false,
        identity_read_generation: ?u64 = null,
    };

    var parsed = record_reader.parseFromSlice(Request, allocator, request_json.bytes(), .{}) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();

    if (parsed.value.include_stored) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": ID-only search does not support include_stored");
    if (!std.mem.eql(u8, parsed.value.return_mode, "parent")) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": ID-only search requires return_mode parent");

    var query_arena = std.heap.ArenaAllocator.init(allocator);
    defer query_arena.deinit();
    const query_alloc = query_arena.allocator();

    var req: db_mod.types.SearchRequest = .{
        .index_name = if (parsed.value.index_name.len > 0) parsed.value.index_name else null,
        .return_mode = .parent,
        .max_chunks_per_parent = parsed.value.max_chunks_per_parent,
        .limit = parsed.value.limit,
        .offset = parsed.value.offset,
        .include_stored = false,
        .identity_read_generation = parsed.value.identity_read_generation,
    };

    if (std.mem.eql(u8, parsed.value.mode, "full_text")) {
        if (parsed.value.text_query_json.len > 0) {
            var parsed_query = std.json.parseFromSlice(std.json.Value, query_alloc, parsed.value.text_query_json, .{}) catch |err| return capi.mapErrorContext(err, @src().fn_name);
            defer parsed_query.deinit();
            req.full_text = parseTextQueryJson(query_alloc, parsed_query.value) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        } else {
            req.full_text = if (std.mem.eql(u8, parsed.value.text_query_type, "term"))
                .{ .term = .{ .field = parsed.value.field, .term = parsed.value.text } }
            else if (std.mem.eql(u8, parsed.value.text_query_type, "match"))
                .{ .match = .{ .field = parsed.value.field, .text = parsed.value.text } }
            else
                .{ .match_all = {} };
        }
    } else if (std.mem.eql(u8, parsed.value.mode, "sparse")) {
        req.sparse = .{
            .indices = parsed.value.indices,
            .values = parsed.value.values,
            .k = parsed.value.k,
        };
    } else {
        return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": hit-only search mode must be full_text or sparse");
    }

    if (guard.prepareStampedIndexRead(handle_ptr, req.index_name, req.identity_read_generation)) |code| return code;
    const handle = guard.handle;
    var result = runAtStampedGeneration(handle, &req, LocalSearchQuery{}) catch |err| return capi.mapError(err);
    defer result.deinit();
    if (result.graph_results.len > 0) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": ID-only search cannot return graph result documents");

    const result_alloc = std.heap.c_allocator;
    const hits = result_alloc.alloc(capi.DenseSearchHit, result.hits.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var initialized: usize = 0;
    errdefer {
        for (hits[0..initialized]) |hit| {
            if (hit.id_ptr != null and hit.id_len > 0) result_alloc.free(hit.id_ptr.?[0..hit.id_len]);
        }
        result_alloc.free(hits);
    }
    for (result.hits, 0..) |hit, i| {
        if (hit.stored_data != null or hit.chunk_hits.len > 0) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": ID-only search cannot return stored documents or chunk hits");
        const id = result_alloc.dupe(u8, hit.id) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        hits[i] = .{
            .id_ptr = id.ptr,
            .id_len = id.len,
            .score = hit.score orelse 0,
        };
        initialized += 1;
    }
    out_result.* = .{
        .hits_ptr = hits.ptr,
        .hit_count = hits.len,
        .total_hits = result.total_hits,
        .identity_read_generation = req.identity_read_generation.?,
    };
    return .ok;
}

pub fn parseTextQueryJson(alloc: std.mem.Allocator, value: std.json.Value) anyerror!db_mod.types.TextQuery {
    if (value != .object) return error.InvalidArgument;
    if (value.object.get("match_all") != null) {
        return .{ .match_all = {} };
    }
    if (value.object.get("match_none") != null) {
        return .{ .match_none = {} };
    }
    if (value.object.get("phrase")) |phrase| {
        if (phrase != .object) return error.InvalidArgument;
        const edits_value = phrase.object.get("max_edits") orelse std.json.Value{ .integer = 0 };
        return .{ .phrase = .{
            .field = (phrase.object.get("field") orelse return error.InvalidArgument).string,
            .terms = try parseStringArrayJson(alloc, phrase.object.get("terms") orelse return error.InvalidArgument),
            .max_edits = @intCast(switch (edits_value) {
                .integer => |v| v,
                else => return error.InvalidArgument,
            }),
            .auto_fuzzy = if (phrase.object.get("auto_fuzzy")) |auto| switch (auto) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else false,
            .boost = try parseOptionalBoostJson(phrase.object),
        } };
    }
    if (value.object.get("multi_phrase")) |phrase| {
        if (phrase != .object) return error.InvalidArgument;
        const edits_value = phrase.object.get("max_edits") orelse std.json.Value{ .integer = 0 };
        return .{ .multi_phrase = .{
            .field = (phrase.object.get("field") orelse return error.InvalidArgument).string,
            .terms = try parseStringMatrixJson(alloc, phrase.object.get("terms") orelse return error.InvalidArgument),
            .max_edits = @intCast(switch (edits_value) {
                .integer => |v| v,
                else => return error.InvalidArgument,
            }),
            .auto_fuzzy = if (phrase.object.get("auto_fuzzy")) |auto| switch (auto) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else false,
            .boost = try parseOptionalBoostJson(phrase.object),
        } };
    }
    if (value.object.get("term")) |term| {
        if (term != .object) return error.InvalidArgument;
        return .{ .term = .{
            .field = (term.object.get("field") orelse return error.InvalidArgument).string,
            .term = (term.object.get("term") orelse return error.InvalidArgument).string,
            .boost = try parseOptionalBoostJson(term.object),
        } };
    }
    if (value.object.get("match")) |match| {
        if (match != .object) return error.InvalidArgument;
        return .{ .match = .{
            .field = (match.object.get("field") orelse return error.InvalidArgument).string,
            .text = (match.object.get("text") orelse return error.InvalidArgument).string,
            .analyzer = if (match.object.get("analyzer")) |analyzer| switch (analyzer) {
                .string => |v| v,
                .null => null,
                else => return error.InvalidArgument,
            } else null,
            .boost = try parseOptionalBoostJson(match.object),
        } };
    }
    if (value.object.get("match_phrase")) |phrase| {
        if (phrase != .object) return error.InvalidArgument;
        const edits_value = phrase.object.get("max_edits") orelse std.json.Value{ .integer = 0 };
        return .{ .match_phrase = .{
            .field = (phrase.object.get("field") orelse return error.InvalidArgument).string,
            .text = (phrase.object.get("text") orelse return error.InvalidArgument).string,
            .analyzer = if (phrase.object.get("analyzer")) |analyzer| switch (analyzer) {
                .string => |v| v,
                .null => null,
                else => return error.InvalidArgument,
            } else null,
            .max_edits = @intCast(switch (edits_value) {
                .integer => |v| v,
                else => return error.InvalidArgument,
            }),
            .auto_fuzzy = if (phrase.object.get("auto_fuzzy")) |auto| switch (auto) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else false,
            .boost = try parseOptionalBoostJson(phrase.object),
        } };
    }
    if (value.object.get("fuzzy")) |fuzzy| {
        if (fuzzy != .object) return error.InvalidArgument;
        const edits_value = fuzzy.object.get("max_edits") orelse std.json.Value{ .integer = 1 };
        return .{ .fuzzy = .{
            .field = (fuzzy.object.get("field") orelse return error.InvalidArgument).string,
            .term = (fuzzy.object.get("term") orelse return error.InvalidArgument).string,
            .max_edits = @intCast(switch (edits_value) {
                .integer => |v| v,
                else => return error.InvalidArgument,
            }),
            .prefix_len = if (fuzzy.object.get("prefix_length")) |prefix| switch (prefix) {
                .integer => |v| @intCast(v),
                else => return error.InvalidArgument,
            } else 0,
            .auto_fuzzy = if (fuzzy.object.get("auto_fuzzy")) |auto| switch (auto) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else false,
            .boost = try parseOptionalBoostJson(fuzzy.object),
        } };
    }
    if (value.object.get("numeric_range")) |range_query| {
        if (range_query != .object) return error.InvalidArgument;
        return .{ .numeric_range = .{
            .field = (range_query.object.get("field") orelse return error.InvalidArgument).string,
            .min = if (range_query.object.get("min")) |min| switch (min) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                .null => null,
                else => return error.InvalidArgument,
            } else null,
            .max = if (range_query.object.get("max")) |max| switch (max) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                .null => null,
                else => return error.InvalidArgument,
            } else null,
            .inclusive_min = if (range_query.object.get("inclusive_min")) |inclusive| switch (inclusive) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else true,
            .inclusive_max = if (range_query.object.get("inclusive_max")) |inclusive| switch (inclusive) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else false,
            .boost = try parseOptionalBoostJson(range_query.object),
        } };
    }
    if (value.object.get("date_range")) |range_query| {
        if (range_query != .object) return error.InvalidArgument;
        return .{ .date_range = .{
            .field = (range_query.object.get("field") orelse return error.InvalidArgument).string,
            .start_ns = if (range_query.object.get("start_ns")) |start| switch (start) {
                .integer => |v| @intCast(v),
                .null => null,
                else => return error.InvalidArgument,
            } else null,
            .end_ns = if (range_query.object.get("end_ns")) |end| switch (end) {
                .integer => |v| @intCast(v),
                .null => null,
                else => return error.InvalidArgument,
            } else null,
            .inclusive_start = if (range_query.object.get("inclusive_start")) |inclusive| switch (inclusive) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else true,
            .inclusive_end = if (range_query.object.get("inclusive_end")) |inclusive| switch (inclusive) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else false,
            .boost = try parseOptionalBoostJson(range_query.object),
        } };
    }
    if (value.object.get("doc_id")) |doc_id| {
        if (doc_id != .object) return error.InvalidArgument;
        return .{ .doc_id = .{
            .ids = try parseStringArrayJson(alloc, doc_id.object.get("ids") orelse return error.InvalidArgument),
            .boost = try parseOptionalBoostJson(doc_id.object),
        } };
    }
    if (value.object.get("bool_field")) |bool_field| {
        if (bool_field != .object) return error.InvalidArgument;
        return .{ .bool_field = .{
            .field = (bool_field.object.get("field") orelse return error.InvalidArgument).string,
            .value = switch (bool_field.object.get("value") orelse return error.InvalidArgument) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            },
            .boost = try parseOptionalBoostJson(bool_field.object),
        } };
    }
    if (value.object.get("geo_distance")) |geo_distance| {
        if (geo_distance != .object) return error.InvalidArgument;
        return .{ .geo_distance = .{
            .field = (geo_distance.object.get("field") orelse return error.InvalidArgument).string,
            .lon = switch (geo_distance.object.get("lon") orelse return error.InvalidArgument) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                else => return error.InvalidArgument,
            },
            .lat = switch (geo_distance.object.get("lat") orelse return error.InvalidArgument) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                else => return error.InvalidArgument,
            },
            .radius_meters = switch (geo_distance.object.get("radius_meters") orelse return error.InvalidArgument) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                else => return error.InvalidArgument,
            },
            .boost = try parseOptionalBoostJson(geo_distance.object),
        } };
    }
    if (value.object.get("geo_bbox")) |geo_bbox| {
        if (geo_bbox != .object) return error.InvalidArgument;
        return .{ .geo_bbox = .{
            .field = (geo_bbox.object.get("field") orelse return error.InvalidArgument).string,
            .min_lat = switch (geo_bbox.object.get("min_lat") orelse return error.InvalidArgument) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                else => return error.InvalidArgument,
            },
            .min_lon = switch (geo_bbox.object.get("min_lon") orelse return error.InvalidArgument) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                else => return error.InvalidArgument,
            },
            .max_lat = switch (geo_bbox.object.get("max_lat") orelse return error.InvalidArgument) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                else => return error.InvalidArgument,
            },
            .max_lon = switch (geo_bbox.object.get("max_lon") orelse return error.InvalidArgument) {
                .integer => |v| @floatFromInt(v),
                .float => |v| v,
                else => return error.InvalidArgument,
            },
            .boost = try parseOptionalBoostJson(geo_bbox.object),
        } };
    }
    if (value.object.get("prefix")) |prefix| {
        if (prefix != .object) return error.InvalidArgument;
        return .{ .prefix = .{
            .field = (prefix.object.get("field") orelse return error.InvalidArgument).string,
            .prefix = (prefix.object.get("prefix") orelse return error.InvalidArgument).string,
            .boost = try parseOptionalBoostJson(prefix.object),
        } };
    }
    if (value.object.get("wildcard")) |wildcard| {
        if (wildcard != .object) return error.InvalidArgument;
        return .{ .wildcard = .{
            .field = (wildcard.object.get("field") orelse return error.InvalidArgument).string,
            .pattern = (wildcard.object.get("pattern") orelse return error.InvalidArgument).string,
            .boost = try parseOptionalBoostJson(wildcard.object),
        } };
    }
    if (value.object.get("regexp")) |regexp| {
        if (regexp != .object) return error.InvalidArgument;
        return .{ .regexp = .{
            .field = (regexp.object.get("field") orelse return error.InvalidArgument).string,
            .pattern = (regexp.object.get("pattern") orelse return error.InvalidArgument).string,
            .boost = try parseOptionalBoostJson(regexp.object),
        } };
    }
    if (value.object.get("term_range")) |term_range| {
        if (term_range != .object) return error.InvalidArgument;
        return .{ .term_range = .{
            .field = (term_range.object.get("field") orelse return error.InvalidArgument).string,
            .min = if (term_range.object.get("min")) |min| switch (min) {
                .string => |v| v,
                .null => null,
                else => return error.InvalidArgument,
            } else null,
            .max = if (term_range.object.get("max")) |max| switch (max) {
                .string => |v| v,
                .null => null,
                else => return error.InvalidArgument,
            } else null,
            .inclusive_min = if (term_range.object.get("inclusive_min")) |inclusive| switch (inclusive) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else true,
            .inclusive_max = if (term_range.object.get("inclusive_max")) |inclusive| switch (inclusive) {
                .bool => |v| v,
                else => return error.InvalidArgument,
            } else false,
            .boost = try parseOptionalBoostJson(term_range.object),
        } };
    }
    if (value.object.get("ip_range")) |ip_range| {
        if (ip_range != .object) return error.InvalidArgument;
        return .{ .ip_range = .{
            .field = (ip_range.object.get("field") orelse return error.InvalidArgument).string,
            .cidr = (ip_range.object.get("cidr") orelse return error.InvalidArgument).string,
            .boost = try parseOptionalBoostJson(ip_range.object),
        } };
    }
    if (value.object.get("geo_shape")) |geo_shape| {
        if (geo_shape != .object) return error.InvalidArgument;
        return .{ .geo_shape = .{
            .field = (geo_shape.object.get("field") orelse return error.InvalidArgument).string,
            .relation = if (geo_shape.object.get("relation")) |relation|
                try parseGeoShapeRelation(relation)
            else
                .intersects,
            .polygons = try parseGeoShapePolygonsJson(alloc, geo_shape),
            .boost = try parseOptionalBoostJson(geo_shape.object),
        } };
    }
    if (value.object.get("bool")) |bool_query| {
        if (bool_query != .object) return error.InvalidArgument;

        var must_list = std.ArrayListUnmanaged(db_mod.types.TextQuery).empty;
        errdefer must_list.deinit(alloc);
        if (bool_query.object.get("filter")) |filter_value| {
            try appendTextQueryArrayJson(alloc, &must_list, filter_value);
        }
        if (bool_query.object.get("must")) |must_value| {
            try appendTextQueryArrayJson(alloc, &must_list, must_value);
        }
        const must = if (must_list.items.len > 0)
            try must_list.toOwnedSlice(alloc)
        else
            &.{};
        const should = if (bool_query.object.get("should")) |should_value|
            try parseTextQueryArrayJson(alloc, should_value)
        else
            &.{};
        const must_not = if (bool_query.object.get("must_not")) |must_not_value|
            try parseTextQueryArrayJson(alloc, must_not_value)
        else
            &.{};
        const min_should = if (bool_query.object.get("min_should")) |min_should_value|
            try parseMinShouldJson(min_should_value)
        else
            0;

        if (must.len == 0 and should.len == 0 and must_not.len == 0) return error.InvalidArgument;
        return .{ .bool_query = .{
            .must = must,
            .should = should,
            .must_not = must_not,
            .min_should = min_should,
            .boost = try parseOptionalBoostJson(bool_query.object),
        } };
    }
    if (value.object.get("conjuncts")) |conjuncts| {
        return .{ .bool_query = .{ .must = try parseTextQueryArrayJson(alloc, conjuncts) } };
    }
    if (value.object.get("disjuncts")) |disjuncts| {
        const min_should = if (value.object.get("min_should")) |min_should_value|
            try parseMinShouldJson(min_should_value)
        else
            0;
        return .{ .bool_query = .{
            .should = try parseTextQueryArrayJson(alloc, disjuncts),
            .min_should = min_should,
        } };
    }
    return error.InvalidArgument;
}

pub fn parseMinShouldJson(value: std.json.Value) anyerror!u32 {
    return switch (value) {
        .integer => |v| if (v < 0) error.InvalidArgument else @intCast(v),
        .float => |v| blk: {
            if (v < 0 or @floor(v) != v or v > std.math.maxInt(u32)) return error.InvalidArgument;
            break :blk @intFromFloat(v);
        },
        else => error.InvalidArgument,
    };
}

pub fn parseOptionalBoostJson(object: std.json.ObjectMap) anyerror!f32 {
    if (object.get("boost")) |value| {
        return switch (value) {
            .float => |v| @floatCast(v),
            .integer => |v| @floatFromInt(v),
            else => return error.InvalidArgument,
        };
    }
    return 1.0;
}

pub fn parseStringArrayJson(alloc: std.mem.Allocator, value: std.json.Value) anyerror![]const []const u8 {
    if (value != .array or value.array.items.len == 0) return error.InvalidArgument;
    var items = try alloc.alloc([]const u8, value.array.items.len);
    errdefer alloc.free(items);
    for (value.array.items, 0..) |item, i| {
        if (item != .string) return error.InvalidArgument;
        items[i] = item.string;
    }
    return items;
}

pub fn parseStringMatrixJson(alloc: std.mem.Allocator, value: std.json.Value) anyerror![]const []const []const u8 {
    if (value != .array or value.array.items.len == 0) return error.InvalidArgument;
    var rows = try alloc.alloc([]const []const u8, value.array.items.len);
    var initialized: usize = 0;
    errdefer {
        for (rows[0..initialized]) |row| alloc.free(row);
        alloc.free(rows);
    }
    for (value.array.items, 0..) |item, i| {
        rows[i] = try parseStringArrayJson(alloc, item);
        initialized += 1;
    }
    return rows;
}

pub fn parseGeoPointJson(value: std.json.Value) anyerror!db_mod.types.GeoPoint {
    if (value != .object) return error.InvalidArgument;
    return .{
        .lon = switch (value.object.get("lon") orelse return error.InvalidArgument) {
            .integer => |v| @floatFromInt(v),
            .float => |v| v,
            else => return error.InvalidArgument,
        },
        .lat = switch (value.object.get("lat") orelse return error.InvalidArgument) {
            .integer => |v| @floatFromInt(v),
            .float => |v| v,
            else => return error.InvalidArgument,
        },
    };
}

pub fn parseGeoPointArrayJson(alloc: std.mem.Allocator, value: std.json.Value) anyerror![]const db_mod.types.GeoPoint {
    if (value != .array or value.array.items.len < 3) return error.InvalidArgument;
    var points = try alloc.alloc(db_mod.types.GeoPoint, value.array.items.len);
    errdefer alloc.free(points);
    for (value.array.items, 0..) |item, i| {
        points[i] = try parseGeoPointJson(item);
    }
    if (!std.meta.eql(points[0], points[points.len - 1])) {
        var closed = try alloc.alloc(db_mod.types.GeoPoint, points.len + 1);
        @memcpy(closed[0..points.len], points);
        closed[points.len] = points[0];
        alloc.free(points);
        return closed;
    }
    return points;
}

pub fn parseGeoShapePolygonsJson(alloc: std.mem.Allocator, value: std.json.Value) anyerror![]const []const db_mod.types.GeoPoint {
    if (value.object.get("polygons")) |polygons_value| {
        if (polygons_value != .array or polygons_value.array.items.len == 0) return error.InvalidArgument;
        var polygons = try alloc.alloc([]const db_mod.types.GeoPoint, polygons_value.array.items.len);
        var initialized: usize = 0;
        errdefer {
            for (polygons[0..initialized]) |polygon| alloc.free(polygon);
            alloc.free(polygons);
        }
        for (polygons_value.array.items, 0..) |item, i| {
            polygons[i] = try parseGeoPointArrayJson(alloc, item);
            initialized += 1;
        }
        return polygons;
    }
    if (value.object.get("polygon")) |polygon_value| {
        var polygons = try alloc.alloc([]const db_mod.types.GeoPoint, 1);
        errdefer alloc.free(polygons);
        polygons[0] = try parseGeoPointArrayJson(alloc, polygon_value);
        return polygons;
    }
    return error.InvalidArgument;
}

pub fn parseGeoShapeRelation(value: std.json.Value) anyerror!db_mod.types.GeoShapeRelation {
    if (value != .string) return error.InvalidArgument;
    if (std.mem.eql(u8, value.string, "intersects")) return .intersects;
    if (std.mem.eql(u8, value.string, "within")) return .within;
    if (std.mem.eql(u8, value.string, "contains")) return .contains;
    return error.InvalidArgument;
}

pub fn parseTextQueryArrayJson(alloc: std.mem.Allocator, value: std.json.Value) anyerror![]db_mod.types.TextQuery {
    if (value != .array or value.array.items.len == 0) return error.InvalidArgument;
    var clauses = try alloc.alloc(db_mod.types.TextQuery, value.array.items.len);
    for (value.array.items, 0..) |item, i| {
        clauses[i] = try parseTextQueryJson(alloc, item);
    }
    return clauses;
}

pub fn appendTextQueryArrayJson(
    alloc: std.mem.Allocator,
    out: *std.ArrayListUnmanaged(db_mod.types.TextQuery),
    value: std.json.Value,
) anyerror!void {
    if (value != .array or value.array.items.len == 0) return error.InvalidArgument;
    try out.ensureUnusedCapacity(alloc, value.array.items.len);
    for (value.array.items) |item| {
        out.appendAssumeCapacity(try parseTextQueryJson(alloc, item));
    }
}

pub fn antfly_db_execute_graph_queries_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_execute_graph_queries_json), .{ .name = "antfly_db_execute_graph_queries_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const Request = struct {
        graph_queries: []const JsonGraphQueryRequest,
        named_sets: []const JsonNamedGraphInputSetRequest,
        limit: u32 = 10,
        offset: u32 = 0,
        include_stored: bool = true,
        identity_read_generation: ?u64 = null,
    };

    var parsed = record_reader.parseFromSlice(Request, handle.alloc, request_json.bytes(), .{ .parse_numbers = false }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();

    if (parsed.value.identity_read_generation == null) {
        for (parsed.value.named_sets) |named_set| {
            if (named_set.hit_ids_b64.len > 0) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": named ID sets require a pinned read generation");
        }
    }

    const graph_queries = parseNamedGraphQueries(handle.alloc, parsed.value.graph_queries) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer freeOwnedNamedGraphQueries(handle.alloc, graph_queries);

    const named_sets = parseNamedGraphInputSets(handle.alloc, parsed.value.named_sets) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer freeOwnedNamedGraphInputSets(handle.alloc, named_sets);

    var req: db_mod.types.SearchRequest = .{
        .limit = parsed.value.limit,
        .offset = parsed.value.offset,
        .include_stored = parsed.value.include_stored,
        .graph_queries = graph_queries,
        .identity_read_generation = parsed.value.identity_read_generation,
    };

    const GraphQuery = struct {
        graph_queries: []const db_mod.types.NamedGraphQuery,
        named_sets: []const db_mod.types.NamedGraphInputSet,
        const Result = []db_mod.types.GraphSearchResult;
        pub fn run(self: @This(), h: *Handle, r: db_mod.types.SearchRequest) !Result {
            return h.database().*.executeNamedGraphQueries(h.alloc, r, self.graph_queries, self.named_sets);
        }
    };
    const results = runAtStampedGeneration(handle, &req, GraphQuery{
        .graph_queries = graph_queries,
        .named_sets = named_sets,
    }) catch |err| return capi.mapError(err);
    defer {
        for (results) |*result| result.deinit(handle.alloc);
        if (results.len > 0) handle.alloc.free(results);
    }

    var payload = handle.alloc.alloc(JsonGraphSearchResult, results.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var count: usize = 0;
    defer {
        for (payload[0..count]) |*item| item.deinit(handle.alloc);
        if (payload.len > 0) handle.alloc.free(payload);
    }
    for (results, 0..) |result, i| {
        payload[i] = JsonGraphSearchResult.init(handle.alloc, result, req.identity_read_generation) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        count += 1;
    }
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_aggregate_hits_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_aggregate_hits_json), .{ .name = "antfly_db_aggregate_hits_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    var parsed = record_reader.parseFromSlice(JsonAggregateHitsRequest, handle.alloc, request_json.bytes(), .{}) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();

    if (parsed.value.hit_ids_b64.len > 0 and parsed.value.identity_read_generation == null) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": hit IDs require identity_read_generation");
    const identity_read_generation = currentIdentityReadGenerationForHandle(handle, parsed.value.identity_read_generation) catch |err| return capi.mapError(err);

    const requests = toAggregationRequest(handle.alloc, parsed.value.aggregations) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer freeAggregationRequests(handle.alloc, requests);

    var hits = handle.alloc.alloc(db_mod.types.SearchHit, parsed.value.hit_ids_b64.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var hit_count: usize = 0;
    defer {
        for (hits[0..hit_count]) |*hit| hit.deinit(handle.alloc);
        if (hits.len > 0) handle.alloc.free(hits);
    }
    for (parsed.value.hit_ids_b64) |item| {
        const hit_id = decodeBase64Alloc(handle.alloc, item) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        errdefer handle.alloc.free(hit_id);
        const stored = handle.database().*.get(handle.alloc, hit_id) catch |err| {
            handle.alloc.free(hit_id);
            return capi.mapError(err);
        } orelse {
            handle.alloc.free(hit_id);
            continue;
        };
        hits[hit_count] = .{
            .id = hit_id,
            .stored_data = stored,
        };
        hit_count += 1;
    }

    const result = db_mod.types.SearchResult{
        .alloc = handle.alloc,
        .hits = hits[0..hit_count],
        .total_hits = @intCast(hit_count),
    };
    const backend_results = aggregations_mod.computeSearchAggregations(handle.alloc, requests, result, .{
        .index_manager = handle.database().*.core.index_manager,
        .full_text_index_name = if (parsed.value.index_name.len > 0) parsed.value.index_name else null,
        .identity_read_generation = identity_read_generation,
    }) catch |err| return capi.mapError(err);
    defer aggregations_mod.deinitResults(handle.alloc, backend_results);

    const aggregation_results = toJsonAggregationResults(handle.alloc, backend_results) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer {
        for (aggregation_results) |*item| item.deinit(handle.alloc);
        if (aggregation_results.len > 0) handle.alloc.free(aggregation_results);
    }

    out_buf.* = stringifyJson(aggregation_results) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn parseNamedGraphQueries(alloc: Allocator, requests: []const JsonGraphQueryRequest) ![]db_mod.types.NamedGraphQuery {
    var queries = try alloc.alloc(db_mod.types.NamedGraphQuery, requests.len);
    errdefer alloc.free(queries);
    var count: usize = 0;
    errdefer {
        for (queries[0..count]) |*query| deinitOwnedNamedGraphQuery(alloc, query);
    }
    for (requests, 0..) |request, i| {
        const name = try alloc.dupe(u8, request.name);
        errdefer alloc.free(name);
        queries[i] = .{
            .name = name,
            .query = try parseGraphQueryRequestOwned(alloc, request),
        };
        count += 1;
    }
    return queries;
}

pub fn parseNamedGraphInputSets(alloc: Allocator, requests: []const JsonNamedGraphInputSetRequest) ![]db_mod.types.NamedGraphInputSet {
    var sets = try alloc.alloc(db_mod.types.NamedGraphInputSet, requests.len);
    errdefer alloc.free(sets);
    var count: usize = 0;
    errdefer {
        for (sets[0..count]) |*set| deinitOwnedNamedGraphInputSet(alloc, set);
    }
    for (requests, 0..) |request, i| {
        sets[i] = .{
            .name = try alloc.dupe(u8, request.name),
            .hit_ids = try decodeGraphHitIds(alloc, request.hit_ids_b64),
            .total_hits = request.total_hits,
        };
        count += 1;
    }
    return sets;
}

fn parseEmbeddedRelationshipFilter(alloc: Allocator, value: ?std.json.Value) !relationship_filter.Filter {
    return if (value) |filter| relationship_filter.parsePublicAlloc(alloc, filter) else .{};
}

pub fn parseGraphQueryRequestOwned(alloc: Allocator, request: JsonGraphQueryRequest) !graph_query_mod.GraphQuery {
    const query_type: graph_query_mod.QueryType = if (std.mem.eql(u8, request.type, "neighbors")) .neighbors else if (std.mem.eql(u8, request.type, "traverse")) .traverse else if (std.mem.eql(u8, request.type, "shortest_path")) .shortest_path else if (std.mem.eql(u8, request.type, "k_shortest_paths")) .k_shortest_paths else return error.InvalidArgument;
    const edge_filter = try parseEmbeddedRelationshipFilter(alloc, request.edge_filter);
    errdefer edge_filter.deinit(alloc);
    const index_name = try alloc.dupe(u8, request.index_name);
    errdefer alloc.free(index_name);
    var start_nodes = try parseGraphNodeSelectorRequestOwned(alloc, request.start_nodes);
    errdefer deinitOwnedNodeSelector(alloc, &start_nodes);
    var target_nodes = if (request.target_nodes) |target| try parseGraphNodeSelectorRequestOwned(alloc, target) else null;
    errdefer if (target_nodes) |*target| deinitOwnedNodeSelector(alloc, target);
    const edge_types = try cloneGraphEdgeTypes(alloc, request.edge_types);
    errdefer {
        for (edge_types) |edge_type| alloc.free(edge_type);
        alloc.free(edge_types);
    }
    return .{
        .query_type = query_type,
        .index_name = index_name,
        .start_nodes = start_nodes,
        .target_nodes = target_nodes,
        .params = .{
            .edge_types = edge_types,
            .edge_filter = edge_filter,
            .direction = parseGraphDirection(request.direction),
            .max_depth = request.max_depth,
            .max_results = request.max_results,
            .min_weight = legacyGraphWeightBound(request.min_weight),
            .max_weight = legacyGraphWeightBound(request.max_weight),
            .deduplicate = request.deduplicate,
            .include_paths = request.include_paths,
            .weight_mode = parseGraphWeightMode(request.weight_mode),
        },
        .k = request.k,
    };
}

pub fn parseGraphNodeSelectorRequestOwned(alloc: Allocator, selector: JsonGraphNodeSelectorRequest) !graph_query_mod.NodeSelector {
    if (selector.keys.len > 0) return .{ .keys = try decodeGraphKeys(alloc, selector.keys) };
    if (selector.result_ref.len > 0) {
        return .{ .result_ref = .{
            .ref = try alloc.dupe(u8, selector.result_ref),
            .limit = selector.limit,
        } };
    }
    return error.InvalidArgument;
}

pub fn decodeGraphKeys(alloc: Allocator, keys: []const []const u8) ![]const []const u8 {
    var owned = try alloc.alloc([]const u8, keys.len);
    errdefer alloc.free(owned);
    var count: usize = 0;
    errdefer {
        for (owned[0..count]) |key| alloc.free(@constCast(key));
    }
    for (keys, 0..) |key, i| {
        owned[i] = try decodeBase64Alloc(alloc, key);
        count += 1;
    }
    return owned;
}

pub fn cloneGraphEdgeTypes(alloc: Allocator, edge_types: []const []const u8) ![]const []const u8 {
    var owned = try alloc.alloc([]const u8, edge_types.len);
    errdefer alloc.free(owned);
    var count: usize = 0;
    errdefer {
        for (owned[0..count]) |item| alloc.free(@constCast(item));
    }
    for (edge_types, 0..) |edge_type, i| {
        owned[i] = try alloc.dupe(u8, edge_type);
        count += 1;
    }
    return owned;
}

pub fn decodeGraphHitIds(alloc: Allocator, hit_ids_b64: []const []const u8) ![]const []const u8 {
    var hit_ids = try alloc.alloc([]const u8, hit_ids_b64.len);
    errdefer alloc.free(hit_ids);
    var count: usize = 0;
    errdefer {
        for (hit_ids[0..count]) |hit_id| alloc.free(@constCast(hit_id));
    }
    for (hit_ids_b64, 0..) |item, i| {
        hit_ids[i] = try decodeBase64Alloc(alloc, item);
        count += 1;
    }
    return hit_ids;
}

pub fn deinitOwnedNodeSelector(alloc: Allocator, selector: *graph_query_mod.NodeSelector) void {
    switch (selector.*) {
        .keys => |keys| {
            for (keys) |key| alloc.free(@constCast(key));
            if (keys.len > 0) alloc.free(keys);
        },
        .identities => |identities| {
            for (identities) |identity| {
                alloc.free(@constCast(identity.key));
                if (identity.table) |table| alloc.free(@constCast(table));
            }
            if (identities.len > 0) alloc.free(identities);
        },
        .result_ref => |result_ref| {
            alloc.free(@constCast(result_ref.ref));
        },
    }
    selector.* = undefined;
}

pub fn deinitOwnedGraphQuery(alloc: Allocator, query: *graph_query_mod.GraphQuery) void {
    alloc.free(@constCast(query.index_name));
    deinitOwnedNodeSelector(alloc, &query.start_nodes);
    if (query.target_nodes) |*target_nodes| deinitOwnedNodeSelector(alloc, target_nodes);
    query.params.edge_filter.deinit(alloc);
    for (query.params.edge_types) |edge_type| alloc.free(@constCast(edge_type));
    if (query.params.edge_types.len > 0) alloc.free(query.params.edge_types);
    query.* = undefined;
}

pub fn deinitOwnedNamedGraphQuery(alloc: Allocator, query: *db_mod.types.NamedGraphQuery) void {
    alloc.free(query.name);
    deinitOwnedGraphQuery(alloc, &query.query);
    query.* = undefined;
}

pub fn freeOwnedNamedGraphQueries(alloc: Allocator, queries: []db_mod.types.NamedGraphQuery) void {
    for (queries) |*query| deinitOwnedNamedGraphQuery(alloc, query);
    if (queries.len > 0) alloc.free(queries);
}

pub fn deinitOwnedNamedGraphInputSet(alloc: Allocator, set: *db_mod.types.NamedGraphInputSet) void {
    alloc.free(@constCast(set.name));
    for (set.hit_ids) |hit_id| alloc.free(@constCast(hit_id));
    if (set.hit_ids.len > 0) alloc.free(@constCast(set.hit_ids));
    set.* = undefined;
}

pub fn freeOwnedNamedGraphInputSets(alloc: Allocator, sets: []db_mod.types.NamedGraphInputSet) void {
    for (sets) |*set| deinitOwnedNamedGraphInputSet(alloc, set);
    if (sets.len > 0) alloc.free(sets);
}

pub fn parseGraphDirection(direction: []const u8) db_mod.types.GraphEdgeDirection {
    if (std.mem.eql(u8, direction, "in")) return .in;
    if (std.mem.eql(u8, direction, "both")) return .both;
    return .out;
}

pub fn parseGraphWeightMode(mode: []const u8) db_mod.types.GraphPathWeightMode {
    if (std.mem.eql(u8, mode, "min_weight")) return .min_weight;
    if (std.mem.eql(u8, mode, "max_weight")) return .max_weight;
    return .min_hops;
}

pub fn legacyGraphWeightBound(value: f64) ?f64 {
    return if (value > 0 and std.math.isFinite(value)) value else null;
}

/// Render using the durable resolver's exact template and Unicode tables. No writes.
pub fn antfly_db_render_resolver_key_json(handle_ptr: ?*anyopaque, resolver_name: capi.Slice, mention_json: capi.Slice, out_buffer: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_render_resolver_key_json), .{ .name = "antfly_db_render_resolver_key_json" }), .{ handle_ptr, resolver_name, mention_json, out_buffer });
    capi.clearLastError();
    const out = out_buffer orelse return capi.mapErrorContext(error.InvalidArgument, "resolver key output pointer must not be null");
    out.* = .{};
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, "invalid or closed database handle");
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    const handle = guard.handle;
    const admission = handle.database().core.index_manager.resolverQueryAdmission(handle.alloc, resolver_name.bytes(), false) catch |err| return capi.mapError(err);
    defer admission.deinit();
    const configs = admission.configs;
    for (configs) |cfg| {
        if (!std.mem.eql(u8, cfg.name, resolver_name.bytes())) continue;
        if (@import("../storage/db/resolver_domain.zig").isShared(cfg.candidate_key_prefix)) return capi.mapErrorContext(error.InvalidArgument, "shared resolution requires a source record");
        const Mention = struct { text: []const u8, label: []const u8, local_id: []const u8 = "query" };
        var parsed = record_reader.parseFromSlice(Mention, handle.alloc, mention_json.bytes(), .{}) catch |err| return capi.mapErrorContext(err, "invalid resolver mention JSON");
        defer parsed.deinit();
        const resolver_lib = @import("antfly_resolver");
        const routing = @import("../storage/db/resolution_runtime.zig");
        const excluded = routing.siblingClaimedLabelsAlloc(handle.alloc, configs, &cfg) catch |err| return capi.mapError(err);
        defer routing.freeSiblingClaimedLabels(handle.alloc, excluded);
        var resolver = resolver_lib.Resolver.initFromParts(handle.alloc, cfg.table, cfg.key_template, .{ .labels = cfg.labels, .exclude_labels = excluded }, cfg.type_must_match, "") catch |err| return capi.mapError(err);
        defer resolver.deinit();
        if (!resolver.consumesLabel(parsed.value.label)) return capi.mapErrorContext(error.InvalidArgument, "mention label is not consumed by this resolver");
        const minted = resolver.renderKeyAlloc(handle.alloc, .{ .text = parsed.value.text, .label = parsed.value.label, .local_id = parsed.value.local_id }) catch |err| return capi.mapErrorContext(err, "rendering resolver key");
        defer handle.alloc.free(minted);
        var authority_arena = std.heap.ArenaAllocator.init(handle.alloc);
        defer authority_arena.deinit();
        const authority = @import("resolver_authority.zig");
        // Native rendering shares resolve's scoped policy and final fences.
        // A missing destination remains a valid declaration-only key render.
        const destination = @import("tables.zig").get(handle.parent_handle orelse handle, cfg.table) catch |err| switch (err) {
            error.UndefinedTable => null,
            else => return capi.mapError(err),
        };
        var observation: struct { table_id: u64, revision: u64 } = .{ .table_id = cfg.namespace_curation_table_id, .revision = cfg.namespace_curation_generation };
        if (destination != null) {
            var session = authority.QuerySession.initRenderAdmitted(authority_arena.allocator(), handle, cfg, &admission) catch |err| return capi.mapError(err);
            session.prepareMention(authority_arena.allocator(), &cfg, &resolver, .{ .text = parsed.value.text, .label = parsed.value.label, .local_id = parsed.value.local_id }) catch |err| return capi.mapError(err);
            session.verify(handle) catch |err| return capi.mapError(err);
            const captured = session.namespaceObservation(authority_arena.allocator(), cfg) catch |err| return capi.mapError(err);
            observation = .{ .table_id = captured.table_id, .revision = captured.revision };
        } else {
            const current = authority.currentConfig(handle.parent_handle orelse handle, handle.database(), authority_arena.allocator(), cfg, .{ .key = minted, .text = parsed.value.text }) catch |err| return capi.mapError(err);
            resolver.installCachedPolicy(current.aliases, current.merges, current.suppress_json, current.curation_json) catch |err| return capi.mapError(err);
            observation = .{ .table_id = current.namespace_curation_table_id, .revision = current.namespace_curation_generation };
        }
        const index = resolver.alias_index.?;
        const key = index.canonical(minted);
        const policy = resolver.curation_index;
        const suppressed = ((policy.textReason(authority_arena.allocator(), parsed.value.text) catch |err| return capi.mapError(err)) != null) or policy.keySuppressed(minted) or policy.keySuppressed(key);
        out.* = stringifyJson(.{ .minted_key = minted, .key = key, .table = cfg.table, .config_generation = cfg.effectiveGeneration(), .namespace_curation_generation = observation.revision, .namespace_curation_table_id = observation.table_id, .suppressed = suppressed }) catch |err| return capi.mapError(err);
        return .ok;
    }
    return capi.mapErrorContext(error.NotFound, "resolver does not exist");
}

/// Extract ad-hoc text (or accept extraction JSON) and resolve against the
/// durable resolver, including aliases and ANN. Never publishes query artifacts.
pub fn antfly_db_resolve_query_json(handle_ptr: ?*anyopaque, resolver_name: capi.Slice, request_json: capi.Slice, out_buffer: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_resolve_query_json), .{ .name = "antfly_db_resolve_query_json" }), .{ handle_ptr, resolver_name, request_json, out_buffer });
    capi.clearLastError();
    const out = out_buffer orelse return capi.mapErrorContext(error.InvalidArgument, "query resolution output pointer must not be null");
    out.* = .{};
    var guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, "invalid or closed database handle");
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    var handle = guard.handle;
    const alloc = handle.alloc;
    var request = std.json.parseFromSlice(std.json.Value, alloc, request_json.bytes(), .{}) catch |err| return capi.mapErrorContext(err, "invalid query resolution JSON");
    defer request.deinit();
    if (request.value != .object) return capi.mapErrorContext(error.InvalidArgument, "query request must be an object containing text or extraction");
    const text = request.value.object.get("text");
    const extraction = request.value.object.get("extraction");
    if ((text == null) == (extraction == null)) return capi.mapErrorContext(error.InvalidArgument, "supply exactly one of text or extraction");
    if (text) |value| {
        if (value != .string) return capi.mapErrorContext(error.InvalidArgument, "query text must be a string");
    }
    if (extraction) |value| {
        if (value != .object or value.object.get("entities") == null or value.object.get("entities").? != .array) return capi.mapErrorContext(error.InvalidArgument, "extraction must contain an entities array");
    }
    const admission = handle.database().core.index_manager.resolverQueryAdmission(alloc, resolver_name.bytes(), true) catch |err| return capi.mapError(err);
    defer admission.deinit();
    const configs = admission.configs;
    for (configs) |*cfg| {
        if (!std.mem.eql(u8, cfg.name, resolver_name.bytes())) continue;
        if (@import("../storage/db/resolver_domain.zig").isShared(cfg.candidate_key_prefix)) return capi.mapErrorContext(error.InvalidArgument, "shared resolution requires a source record");
        var query_arena = std.heap.ArenaAllocator.init(alloc);
        defer query_arena.deinit();
        var policy_session = @import("resolver_authority.zig").QuerySession.initAdmitted(query_arena.allocator(), handle, cfg.*, &admission) catch |err| return capi.mapError(err);
        if (cfg.source_artifact_kind == .chunk) return capi.mapErrorContext(error.InvalidArgument, "query resolution requires an asset-scoped resolver");
        // Native connections cache producers on their provider-owning snapshot;
        // read-only databases otherwise have no enrichment producer. Repeated
        // queries reuse transport/capability/model state. Only construction is locked;
        // invocation contexts share the runtime's synchronized capability cache.
        const producer_handle = if (guard.connection != null) handle.parent_handle orelse handle else handle;
        const cached_producer = text != null and (guard.connection != null or handle.database().enrichment_runtime == null);
        if (cached_producer) {
            producer_handle.query_producer_mutex.lockUncancelable(handleLockIo());
            defer producer_handle.query_producer_mutex.unlock(handleLockIo());
            if (producer_handle.query_producer == null) {
                const io = handle.database().backend_runtime.io() orelse return capi.mapErrorContext(error.SqlFeatureNotSupported, "query extraction requires a backend IO runtime");
                producer_handle.query_producer = @import("../asset_producer_runtime.zig").Runtime.createOwned(alloc, io, .{ .antfly_provider = producer_handle.liteAntflyProvider(), .inference_connections = inferenceConnections(producer_handle) }) catch |err| return capi.mapErrorContext(err, "creating query extractor runtime");
            }
        }
        const extracted = if (text) |value| extracted: {
            var plan = handle.database().resolverQueryPlanAlloc(alloc, cfg.*) catch |err| return capi.mapErrorContext(err, "query text requires the resolver's configured asset extractor");
            defer plan.deinit(alloc);
            if (guard.connection != null) guard.suspendQuery();
            const bytes = if (cached_producer)
                plan.produce(alloc, value.string, producer_handle.query_producer.?.producer().withInvocationContext(.{})) catch |err| return capi.mapErrorContext(err, "extracting query text")
            else
                handle.database().extractResolverQueryAlloc(alloc, cfg.*, value.string, null) catch |err| return capi.mapErrorContext(err, "extracting query text");
            if (!guard.resumeQuery(handle_ptr)) {
                alloc.free(bytes);
                return capi.mapErrorContext(error.Busy, "query handle closed during extraction; retry");
            }
            if (guard.entry_error) |code| {
                alloc.free(bytes);
                return capi.ensureError(code, @src().fn_name);
            }
            handle = guard.handle;
            // Canonical lookup uses the latest snapshot. Configuration changes
            // require a retry rather than mixing two resolver/schema versions.
            policy_session.verify(handle) catch |err| {
                alloc.free(bytes);
                return capi.mapError(err);
            };
            var latest_plan = handle.database().resolverQueryPlanAlloc(alloc, cfg.*) catch |err| {
                alloc.free(bytes);
                return capi.mapError(err);
            };
            defer latest_plan.deinit(alloc);
            if (!plan.eql(latest_plan)) {
                alloc.free(bytes);
                return capi.mapErrorContext(error.Busy, "resolver or extractor configuration changed during extraction; retry");
            }
            break :extracted bytes;
        } else std.json.Stringify.valueAlloc(alloc, extraction.?, .{}) catch |err| return capi.mapError(err);
        defer alloc.free(extracted);
        const candidates = @import("entity_sink.zig").candidateSource(handle);
        const mention_embedder = handle.database().resolution_embedder;
        const suspend_resolution = guard.connection != null and (cfg.adjudicate_json.len > 0 or cfg.name_embedding.len > 0);
        if (suspend_resolution) guard.suspendQuery();
        const computed = @import("../storage/db/resolution_runtime.zig").resolveQueryExtractionWithPolicyAlloc(alloc, configs, cfg, extracted, candidates, mention_embedder, policy_session.loader());
        if (!guard.resumeQuery(handle_ptr)) {
            if (computed) |bytes| alloc.free(bytes) else |_| {}
            return capi.mapErrorContext(error.Busy, "query handle closed during resolution; retry");
        }
        if (guard.entry_error) |code| {
            if (computed) |bytes| alloc.free(bytes) else |_| {}
            return capi.ensureError(code, @src().fn_name);
        }
        handle = guard.handle;
        const resolution = computed catch |err| return capi.mapErrorContext(err, "resolving query mentions against canonical entities");
        defer alloc.free(resolution);
        policy_session.verify(handle) catch |err| return capi.mapErrorContext(err, "resolver dependencies changed during resolution; retry");
        var parsed_extraction = std.json.parseFromSlice(std.json.Value, alloc, extracted, .{}) catch |err| return capi.mapError(err);
        defer parsed_extraction.deinit();
        var parsed_resolution = std.json.parseFromSlice(std.json.Value, alloc, resolution, .{}) catch |err| return capi.mapError(err);
        defer parsed_resolution.deinit();
        out.* = stringifyJson(.{ .extraction = parsed_extraction.value, .resolution = parsed_resolution.value }) catch |err| return capi.mapError(err);
        return .ok;
    }
    return capi.mapErrorContext(error.NotFound, "resolver does not exist");
}

/// Persist a resolver-level redirect and enqueue corpus re-resolution atomically.
/// Call run_until_idle before expecting all existing mention edges to be re-keyed.
pub fn antfly_db_merge_resolver_keys_json(handle_ptr: ?*anyopaque, resolver_name: capi.Slice, merge_json: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_merge_resolver_keys_json), .{ .name = "antfly_db_merge_resolver_keys_json" }), .{ handle_ptr, resolver_name, merge_json });
    capi.clearLastError();
    var out: capi.Buffer = .{};
    defer antfly_buffer_free(&out);
    return executeResolverCurationWithWait(handle_ptr, resolver_name.bytes(), merge_json.bytes(), "merge", &out);
}

fn copyJsonBuffer(bytes: []const u8) !capi.Buffer {
    const owned = try std.heap.c_allocator.dupe(u8, bytes);
    return .{ .ptr = owned.ptr, .len = owned.len };
}

fn executeResolverCuration(handle: *Handle, name: []const u8, body: []const u8, action: []const u8, out: ?*capi.Buffer) capi.ErrorCode {
    var parsed = std.json.parseFromSlice(std.json.Value, handle.alloc, body, .{}) catch |err| return capi.mapError(err);
    defer parsed.deinit();
    if (parsed.value != .object or parsed.value.object.contains("action")) return capi.mapError(error.InvalidArgument);
    const effective_action = if (std.mem.eql(u8, action, "suppressions") and !parsed.value.object.contains("add") and !parsed.value.object.contains("remove")) "suppress" else action;
    parsed.value.object.put(parsed.arena.allocator(), "action", .{ .string = effective_action }) catch |err| return capi.mapError(err);
    const request = std.json.Stringify.valueAlloc(handle.alloc, parsed.value, .{}) catch |err| return capi.mapError(err);
    defer handle.alloc.free(request);
    const result = curateResolverWithProposals(handle, name, request) catch |err| return capi.mapErrorContext(err, "curating resolver identity");
    defer handle.alloc.free(result);
    if (out) |buffer| buffer.* = copyJsonBuffer(result) catch |err| return capi.mapError(err);
    return .ok;
}

fn curateResolverWithProposals(handle: *Handle, name: []const u8, request_json: []const u8) ![]u8 {
    if (request_json.len > 4 * 1024 * 1024) return error.ResolverCurationLimitExceeded;
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const source = handle.database();
    const root = handle.parent_handle orelse handle;
    const tables = @import("tables.zig");
    try tables.loadCatalog(root);
    const configs = try source.core.index_manager.listResolverIdentities(a);
    const cfg = for (configs) |cfg| {
        if (std.mem.eql(u8, cfg.name, name)) break cfg;
    } else return error.ResolverNotFound;
    // Resolver policy can precede creation of its destination table.
    const destination = tables.get(root, cfg.table) catch |err| switch (err) {
        error.UndefinedTable => return source.curateResolverJsonAlloc(handle.alloc, name, request_json),
        else => return err,
    };
    if (try @import("resolver_authority.zig").owns(destination, a, cfg.key_template)) return error.ResolverNamespaceCurationRequired;
    var manifest = try proposalManifest(a, destination);
    if (manifest.queue.proposals.len == 0) return source.curateResolverJsonAlloc(handle.alloc, name, request_json);
    const was_dirty = manifest.refresh_required;
    try refreshProposalManifest(root, a, cfg.table, &manifest);
    if (manifest.pending_id != null) return error.ResolverCurationConflict;
    const pure = @import("antfly_resolver").curation;
    const owner = @import("../storage/db/resolver_curation.zig");
    const intent = try record_reader.parseFromSliceLeaky(pure.Request, a, request_json, .{});
    if (intent.expected_revision) |expected| if (expected != cfg.curation_revision) return error.ResolverCurationConflict;
    const origin = owner.manualOrigin(intent, try std.math.add(u64, cfg.curation_revision, 1));
    const state = pure.bindReceiptScope(try pure.parseState(a, cfg.curation_json), manifest.queue.receipt_scope);
    var edit = try pure.planWithOrigin(a, try std.json.Stringify.valueAlloc(a, state, .{}), cfg.merges, try cfg.effectiveAliasesAlloc(a), intent, origin);
    _ = try pure.recordSupersessions(a, &edit, manifest.queue.proposals, intent, origin);
    var next = cfg;
    next.merges = edit.merges;
    next.curation_json = try std.json.Stringify.valueAlloc(a, edit.state, .{});
    try next.validate();
    const prospective = try pure.projectReceipts(a, manifest.queue.proposals, edit.state.proposals);
    const queue_changed = for (manifest.queue.proposals, prospective) |before, after| {
        if (before.state != after.state) break true;
    } else false;
    if (!queue_changed) {
        if (was_dirty) try saveProposalManifest(a, destination, manifest);
        return handle.alloc.dupe(u8, try owner.publishPlan(source, a, cfg, edit));
    }
    var queue = manifest.queue;
    queue.proposals = prospective;
    _ = try pure.parseState(a, try std.json.Stringify.valueAlloc(a, queue, .{}));
    manifest.refresh_required = true;
    try saveProposalManifest(a, destination, manifest);
    const response = try owner.publishPlan(source, a, cfg, edit);
    manifest.queue = queue;
    manifest.refresh_required = false;
    try saveProposalManifest(a, destination, manifest);
    return handle.alloc.dupe(u8, response);
}

/// Commit while holding writer admission, then observe detached replay while
/// releasing admission between polls. A timeout returns the accepted revision.
fn executeResolverCurationWithWait(handle_ptr: ?*anyopaque, name: []const u8, body: []const u8, action: []const u8, out: *capi.Buffer) capi.ErrorCode {
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const input = std.json.parseFromSliceLeaky(std.json.Value, a, body, .{}) catch |err| return capi.mapError(err);
    const wait = if (input == .object) input.object.get("wait") else null;
    const timeout: u64 = if (wait) |w| if (w == .object) if (w.object.get("timeout_ms")) |v| if (v == .integer and v.integer > 0 and v.integer <= 300000) @intCast(v.integer) else return capi.mapError(error.InvalidArgument) else 1000 else return capi.mapError(error.InvalidArgument) else 0;
    var targets: []const ?CurationWaitTarget = &.{};
    {
        const guard = enterHandle(handle_ptr, .exclusive) orelse return capi.mapError(error.InvalidArgument);
        defer guard.leave();
        if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
        const code = executeResolverCuration(guard.handle, name, body, action, out);
        if (code != .ok or timeout == 0) return code;
        targets = captureCurationWait(guard.handle, a, timeout, out) catch &.{};
    }
    return waitResolverCurationResponse(handle_ptr, timeout, out, targets);
}

const ResolverObservation = @import("../storage/db/catalog/resolver_catalog.zig").ResolverObservation;
const CurationWaitTarget = struct {
    source_id: u64,
    cfg: ResolverObservation,
    authority_id: ?u64,
};
const CurationObserved = struct { db: *db_mod.DB, cfg: ResolverObservation, applied: bool, authority_id: ?u64, replay: ?db_mod.types.ResolverReplayObservation = null };
fn curationRows(result: *std.json.Value) []std.json.Value {
    if (result.* != .object) return &.{};
    if (result.object.getPtr("results")) |items| return if (items.* == .array) items.array.items else &.{};
    return @as([*]std.json.Value, @ptrCast(result))[0..1];
}
/// Batch each source once per cut. No table opens, full policy copies or
/// repeated replay-status probes per consumer occur while polling.
fn curationObservationCut(root: *Handle, fallback: *db_mod.DB, a: std.mem.Allocator, rows: []std.json.Value, sample: bool) ![]?CurationObserved {
    const Group = struct { db: *db_mod.DB, rows: std.ArrayList(usize) = .empty, names: std.ArrayList([]const u8) = .empty };
    var groups: std.AutoArrayHashMapUnmanaged(*db_mod.DB, Group) = .empty;
    const output = try a.alloc(?CurationObserved, rows.len);
    @memset(output, null);
    for (rows, 0..) |row, i| {
        if (row != .object) continue;
        const name = row.object.get("resolver") orelse continue;
        if (name != .string) continue;
        var database = fallback;
        if (row.object.get("source_table")) |source| if (source == .string) {
            database = if (std.mem.eql(u8, source.string, "default")) &root.db else if (root.embedded_tables.get(source.string)) |table| &table.db else continue;
        };
        const slot = try groups.getOrPut(a, database);
        if (!slot.found_existing) slot.value_ptr.* = .{ .db = database };
        try slot.value_ptr.rows.append(a, i);
        try slot.value_ptr.names.append(a, name.string);
    }
    var authorities: std.StringHashMapUnmanaged(?u64) = .empty;
    for (groups.values()) |group| {
        const descriptors = try group.db.core.index_manager.resolverObservationDescriptors(a, group.names.items);
        var by_name: std.StringHashMapUnmanaged(ResolverObservation) = .empty;
        for (descriptors) |cfg| try by_name.put(a, cfg.name, cfg);
        const replay = if (sample) group.db.resolverReplayObservation(a) catch null else null;
        for (group.rows.items, group.names.items) |row, name| {
            const cfg = by_name.get(name) orelse continue;
            const applied = sample and (cfg.retired or if (replay) |stats| stats.applied(cfg.promote) else false);
            const scope = try std.json.Stringify.valueAlloc(a, .{ cfg.table, cfg.key_template }, .{});
            const authority = try authorities.getOrPut(a, scope);
            if (!authority.found_existing) {
                const destination = if (std.mem.eql(u8, cfg.table, "default")) &root.db else if (root.embedded_tables.get(cfg.table)) |table| &table.db else null;
                const native = if (destination) |db| try @import("resolver_authority.zig").owns(db, a, cfg.key_template) else false;
                authority.value_ptr.* = if (native) destination.?.core.identity_namespace.table_id else null;
            }
            output[row] = .{ .db = group.db, .cfg = cfg, .applied = applied, .authority_id = authority.value_ptr.*, .replay = replay };
        }
    }
    return output;
}
/// Capture before releasing mutation admission. These are private, immutable
/// wait requirements; public response bytes never carry runtime ownership.
fn captureCurationWait(handle: *Handle, a: std.mem.Allocator, timeout: u64, out: *capi.Buffer) ![]const ?CurationWaitTarget {
    if (timeout == 0) return &.{};
    var result = try std.json.parseFromSliceLeaky(std.json.Value, a, out.ptr.?[0..out.len], .{});
    const root = handle.parent_handle orelse handle;
    const observed = try curationObservationCut(root, handle.database(), a, curationRows(&result), false);
    const targets = try a.alloc(?CurationWaitTarget, observed.len);
    @memset(targets, null);
    for (observed, targets) |value, *target| if (value) |current| {
        target.* = .{ .source_id = current.db.core.identity_namespace.table_id, .cfg = current.cfg, .authority_id = current.authority_id };
    };
    return targets;
}
fn curationScopeMatches(target: CurationWaitTarget, observed: CurationObserved) bool {
    const cfg = observed.cfg;
    if (target.source_id != observed.db.core.identity_namespace.table_id or !std.mem.eql(u8, target.cfg.table, cfg.table) or !std.mem.eql(u8, target.cfg.key_template, cfg.key_template) or target.cfg.namespace_generation != cfg.namespace_generation or cfg.config_generation < target.cfg.config_generation) return false;
    if (target.authority_id) |id| return observed.authority_id == id and !cfg.namespace_curation_missing and cfg.namespace_curation_table_id == id;
    return cfg.namespace_curation_table_id == target.cfg.namespace_curation_table_id and cfg.namespace_curation_missing == target.cfg.namespace_curation_missing;
}
/// Observe accepted policy/review revisions without retaining writer admission.
/// Each poll owns bounded scratch memory, even for a five-minute wait.
fn waitResolverCurationResponse(handle_ptr: ?*anyopaque, timeout_ms: u64, out: *capi.Buffer, targets: []const ?CurationWaitTarget) capi.ErrorCode {
    if (timeout_ms == 0) return .ok;
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var result = std.json.parseFromSliceLeaky(std.json.Value, a, out.ptr.?[0..out.len], .{}) catch return .ok;
    const rows = curationRows(&result);
    // Capture can fail after the mutation commits. Preserve its accepted
    // response rather than iterating incomplete wait requirements.
    if (rows.len != targets.len) return .ok;
    // Owner refresh may replace the foreground wrapper and its lazy table
    // cache. Rebind only the captured source/destination scopes before each
    // observation; an unopened table is not evidence that replay is pending.
    var scopes: std.StringHashMapUnmanaged(void) = .empty;
    for (rows, targets) |row, target| {
        if (row == .object) if (row.object.get("source_table")) |source| if (source == .string and !std.mem.eql(u8, source.string, "default"))
            scopes.put(a, source.string, {}) catch return .ok;
        if (target) |expected| if (!std.mem.eql(u8, expected.cfg.table, "default"))
            scopes.put(a, expected.cfg.table, {}) catch return .ok;
    }
    const deadline = monotonicNowNs() +| timeout_ms * std.time.ns_per_ms;
    while (monotonicNowNs() < deadline) {
        var caught_up = true;
        {
            const guard = enterHandle(handle_ptr, .read) orelse return .ok;
            defer guard.leave();
            if (guard.entry_error != null) return .ok;
            var iteration = std.heap.ArenaAllocator.init(std.heap.c_allocator);
            defer iteration.deinit();
            const scratch = iteration.allocator();
            const root = guard.handle.parent_handle orelse guard.handle;
            var scope_names = scopes.keyIterator();
            while (scope_names.next()) |name| _ = @import("tables.zig").get(root, name.*) catch |err| switch (err) {
                error.UndefinedTable => continue,
                else => return .ok,
            };
            const cut = curationObservationCut(root, guard.handle.database(), scratch, rows, true) catch return .ok;
            for (rows, cut, targets) |*row, observed, expected| {
                if (row.* != .object) continue;
                if (row.object.get("accepted")) |accepted| if (accepted == .bool and !accepted.bool) {
                    caught_up = false;
                    continue;
                };
                if (row.object.get("applied")) |applied| if (applied == .bool and applied.bool) continue;
                const current = observed orelse {
                    caught_up = false;
                    continue;
                };
                const target = expected orelse {
                    caught_up = false;
                    continue;
                };
                var done = current.applied and curationScopeMatches(target, current);
                if (row.object.get("revision")) |revision| if (revision == .integer and revision.integer >= 0) {
                    const floor: u64 = @intCast(revision.integer);
                    done = done and (if (target.authority_id != null) current.cfg.namespace_curation_generation >= floor else current.cfg.curation_revision >= floor);
                };
                if (row.object.get("replay_sequence_kind")) |kind| if (kind == .string and std.mem.eql(u8, kind.string, "source_journal")) {
                    if (row.object.get("replay_sequence")) |sequence| if (sequence == .integer and sequence.integer >= 0) {
                        const floor: u64 = @intCast(sequence.integer);
                        done = done and if (current.replay) |stats| stats.resolution.applied_sequence >= floor and (!current.cfg.promote or stats.promotion.applied_sequence >= floor) else false;
                    };
                };
                caught_up = caught_up and done;
                if (!done) continue;
                row.object.put(a, "applied", .{ .bool = true }) catch return .ok;
                const progress = std.json.Stringify.valueAlloc(a, current.replay, .{}) catch return .ok;
                row.object.put(a, "progress", std.json.parseFromSliceLeaky(std.json.Value, a, progress, .{}) catch return .ok) catch return .ok;
            }
        }
        if (caught_up) {
            result.object.put(a, "applied", .{ .bool = true }) catch return .ok;
            const bytes = std.json.Stringify.valueAlloc(a, result, .{}) catch return .ok;
            antfly_buffer_free(out);
            out.* = copyJsonBuffer(bytes) catch |err| return capi.mapError(err);
            return .ok;
        }
        handleLockIo().sleep(.fromMilliseconds(25), .awake) catch return .ok;
    }
    return .ok;
}

test "capi resolver curation waits preserve accepted responses when capture fails" {
    const single = "{\"resolver\":\"concepts\",\"accepted\":true,\"applied\":false,\"revision\":7}";
    const batch = "{\"accepted\":true,\"applied\":false,\"results\":[{\"source_table\":\"notes\",\"resolver\":\"concepts\",\"revision\":7},{\"source_table\":\"history\",\"resolver\":\"concepts\",\"revision\":7}]}";
    for ([_]struct { json: []const u8, targets: []const ?CurationWaitTarget }{
        .{ .json = single, .targets = &.{} },
        .{ .json = batch, .targets = &.{} },
        .{ .json = batch, .targets = &.{null} },
        .{ .json = single, .targets = &.{ null, null } },
    }) |fixture| {
        var out = try copyJsonBuffer(fixture.json);
        defer antfly_buffer_free(&out);
        const accepted_ptr = out.ptr;
        try std.testing.expectEqual(capi.ErrorCode.ok, waitResolverCurationResponse(null, 300000, &out, fixture.targets));
        try std.testing.expectEqual(accepted_ptr, out.ptr);
        try std.testing.expectEqualStrings(fixture.json, out.ptr.?[0..out.len]);
    }
}

test "capi resolver curation reports absorbed outcomes once per namespace" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var tmp = try TestDirectory.init("resolver-absorbed-response");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    const root = try openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    const handle = try publishHandle(root);
    defer antfly_db_close(handle);
    try @import("tables.zig").create(root, "entities", "{}", false);
    // Two consumers share one namespace; the third has an overlapping one.
    for (0..3) |i| try root.db.addResolver(.{
        .name = try std.fmt.allocPrint(a, "r-{d}", .{i}),
        .table = "entities",
        .source_artifact = try std.fmt.allocPrint(a, "source-{d}", .{i}),
        .resolution_artifact = try std.fmt.allocPrint(a, "resolved-{d}", .{i}),
        .key_template = if (i < 2) "concept/{{_entity.text}}" else "concept/{{_key}}",
        .aliases = if (i == 2) &.{.{ .key = "concept/annotation", .target = "concept/note" }} else &.{},
        .promote = false,
    });
    var out: capi.Buffer = .{};
    defer antfly_buffer_free(&out);
    const Check = struct {
        fn outcomes(alloc: std.mem.Allocator, buffer: capi.Buffer, disposition: []const u8, count: usize, configured: bool) !void {
            const response = try std.json.parseFromSliceLeaky(std.json.Value, alloc, buffer.ptr.?[0..buffer.len], .{});
            const namespaces = response.object.get("namespaces").?.array.items;
            const rows = response.object.get("results").?.array.items;
            try std.testing.expectEqual(@as(usize, 2), namespaces.len);
            try std.testing.expectEqual(@as(usize, 3), rows.len);
            var templates: std.StringHashMapUnmanaged(void) = .empty;
            for (namespaces) |namespace| {
                const template = namespace.object.get("key_template").?.string;
                try std.testing.expect(!(try templates.getOrPut(alloc, template)).found_existing);
                const absorbed = namespace.object.get("absorbed").?.array.items;
                const extra: usize = if (count > 0 and configured and std.mem.eql(u8, template, "concept/{{_key}}")) 1 else 0;
                try std.testing.expectEqual(count + extra, absorbed.len);
                var keys: std.StringHashMapUnmanaged(void) = .empty;
                for (absorbed) |item| {
                    try std.testing.expect(!(try keys.getOrPut(alloc, item.object.get("key").?.string)).found_existing);
                    try std.testing.expectEqualStrings(disposition, item.object.get("disposition").?.string);
                }
                if (count > 0) {
                    try std.testing.expect(keys.contains("concept/notes"));
                    try std.testing.expect(keys.contains("concept/noting"));
                    try std.testing.expectEqual(extra == 1, keys.contains("concept/annotation"));
                }
            }
            for (rows) |row| {
                try std.testing.expect(!row.object.contains("absorbed"));
                try std.testing.expect(templates.contains(row.object.get("key_template").?.string));
            }
        }
    };
    for ([_]struct { disposition: []const u8, reviewed: bool = false, configured: bool = false }{
        .{ .disposition = "suppress", .configured = true },
        .{ .disposition = "release" },
        .{ .disposition = "suppress", .reviewed = true },
    }) |fixture| {
        const disposition = fixture.disposition;
        for ([_]struct { from: []const u8, into: []const u8 }{
            .{ .from = "concept/notes", .into = "concept/note" },
            .{ .from = "concept/noting", .into = "concept/notes" },
        }) |merge| {
            antfly_buffer_free(&out);
            const request = try std.fmt.allocPrint(a, "{{\"action\":\"merge\",\"into\":\"{s}\"}}", .{merge.into});
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_curate_entity_json(handle, .fromSlice("entities"), .fromSlice(merge.from), .fromSlice(request), &out));
        }
        antfly_buffer_free(&out);
        const request = try std.fmt.allocPrint(a, "{{\"action\":\"suppress\",\"absorbed\":\"{s}\",\"actor\":\"user\",\"reason\":\"generic\",\"wait\":{{\"timeout_ms\":1000}}}}", .{disposition});
        var proposal_id: ?[]const u8 = null;
        if (fixture.reviewed) {
            const proposal = try std.fmt.allocPrint(a, "{{\"action\":\"suppress\",\"key\":\"concept/note\",\"options\":{{\"absorbed\":\"{s}\"}}}}", .{disposition});
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_propose_curation_json(handle, .fromSlice("entities"), .fromSlice(proposal), &out));
            const created = try std.json.parseFromSliceLeaky(std.json.Value, a, out.ptr.?[0..out.len], .{ .allocate = .alloc_always });
            proposal_id = created.object.get("id").?.string;
            antfly_buffer_free(&out);
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_decide_curation_proposal_json(handle, .fromSlice("entities"), .fromSlice(proposal_id.?), .fromSlice("{\"accept\":true}"), &out));
        } else {
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_curate_entity_json(handle, .fromSlice("entities"), .fromSlice("concept/note"), .fromSlice(request), &out));
        }
        try Check.outcomes(a, out, disposition, 2, fixture.configured);
        antfly_buffer_free(&out);
        // Retrying has no new cascade to report.
        if (proposal_id) |id| {
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_decide_curation_proposal_json(handle, .fromSlice("entities"), .fromSlice(id), .fromSlice("{\"accept\":true}"), &out));
            const retried = try std.json.parseFromSliceLeaky(std.json.Value, a, out.ptr.?[0..out.len], .{});
            for (retried.object.get("results").?.array.items) |row| try std.testing.expect(!row.object.contains("absorbed"));
        } else {
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_curate_entity_json(handle, .fromSlice("entities"), .fromSlice("concept/note"), .fromSlice(request), &out));
            try Check.outcomes(a, out, disposition, 0, false);
        }
        for ([_][]const u8{ "concept/note", "concept/notes", "concept/noting", "concept/annotation" }) |key| {
            antfly_buffer_free(&out);
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_curate_entity_json(handle, .fromSlice("entities"), .fromSlice(key), .fromSlice("{\"action\":\"unsuppress\"}"), &out));
        }
    }
}

test "capi resolver curation observation batches policy-free descriptors and fences namespace moves" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var tmp = try TestDirectory.init("resolver-observation-scope");
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, "{s}.aflite", .{tmp.path()});
    defer a.free(path);
    var root = try openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, true, null, null);
    var handle = try publishHandle(root);
    defer antfly_db_close(handle);
    const tables = @import("tables.zig");
    try tables.create(root, "entities", "{}", false);
    try tables.create(root, "other", "{}", false);
    for (0..3) |i| {
        try root.db.addResolver(.{ .name = try std.fmt.allocPrint(scratch, "r-{d}", .{i}), .table = "entities", .source_artifact = try std.fmt.allocPrint(scratch, "source-{d}", .{i}), .resolution_artifact = try std.fmt.allocPrint(scratch, "resolved-{d}", .{i}), .key_template = "entity/{{_entity.text}}", .promote = false });
    }
    var out: capi.Buffer = .{};
    defer antfly_buffer_free(&out);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_entity_suppress_json(handle, .fromSlice("entities"), .fromSlice("entity/noise"), .fromSlice("{}"), &out));
    const targets = try captureCurationWait(root, scratch, 100, &out);
    try std.testing.expectEqual(@as(usize, 3), targets.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle));
    var result = try std.json.parseFromSliceLeaky(std.json.Value, scratch, out.ptr.?[0..out.len], .{});
    var cut = try curationObservationCut(root, &root.db, scratch, curationRows(&result), true);
    for (cut, targets) |value, target| {
        try std.testing.expect(curationScopeMatches(target.?, value.?));
        // Physical authority replacement is rejected even before its source
        // projection is asynchronously invalidated.
        var replaced = value.?;
        replaced.authority_id = replaced.authority_id.? + 1;
        try std.testing.expect(!curationScopeMatches(target.?, replaced));
        replaced = value.?;
        replaced.cfg.namespace_curation_missing = true;
        try std.testing.expect(!curationScopeMatches(target.?, replaced));
    }
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_resolver_namespace_json(handle, .fromSlice("r-0"), .fromSlice("{\"table\":\"other\",\"key_template\":\"entity/{{_entity.text}}\",\"reset_merges\":true,\"reset_curation\":true}")));
    cut = try curationObservationCut(root, &root.db, scratch, curationRows(&result), true);
    var moved = false;
    for (cut, targets) |value, target| if (std.mem.eql(u8, value.?.cfg.name, "r-0")) {
        // A larger numeric revision must not satisfy the old namespace wait.
        var current = value.?;
        current.cfg.curation_revision = 1000;
        current.cfg.namespace_curation_generation = 1000;
        try std.testing.expect(!curationScopeMatches(target.?, current));
        moved = true;
    };
    try std.testing.expect(moved);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle));
    antfly_db_close(handle);
    root = try openLiteHandleAllocWithRuntime(std.heap.c_allocator, path, .{ .profile = .native, .externally_locked = true }, false, null, null);
    handle = try publishHandle(root);
    const first = root.db.core.index_manager.getResolver("r-1").?;
    const second = root.db.core.index_manager.getResolver("r-2").?;
    try std.testing.expect(first.shared_projection != null);
    try std.testing.expect(first.shared_projection == second.shared_projection);
    try std.testing.expect(first.curation_json.ptr == second.curation_json.ptr);
}

pub fn antfly_db_unmerge_resolver_key_json(handle_ptr: ?*anyopaque, resolver_name: capi.Slice, request_json: capi.Slice, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_unmerge_resolver_key_json), .{ .name = "antfly_db_unmerge_resolver_key_json" }), .{ handle_ptr, resolver_name, request_json, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapError(error.InvalidArgument);
    return executeResolverCurationWithWait(handle_ptr, resolver_name.bytes(), request_json.bytes(), "unmerge", out);
}

pub fn antfly_db_suppress_resolver_keys_json(handle_ptr: ?*anyopaque, resolver_name: capi.Slice, request_json: capi.Slice, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_suppress_resolver_keys_json), .{ .name = "antfly_db_suppress_resolver_keys_json" }), .{ handle_ptr, resolver_name, request_json, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapError(error.InvalidArgument);
    return executeResolverCurationWithWait(handle_ptr, resolver_name.bytes(), request_json.bytes(), "suppressions", out);
}

pub fn antfly_db_unsuppress_resolver_key_json(handle_ptr: ?*anyopaque, resolver_name: capi.Slice, request_json: capi.Slice, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_unsuppress_resolver_key_json), .{ .name = "antfly_db_unsuppress_resolver_key_json" }), .{ handle_ptr, resolver_name, request_json, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapError(error.InvalidArgument);
    return executeResolverCurationWithWait(handle_ptr, resolver_name.bytes(), request_json.bytes(), "unsuppress", out);
}

pub fn antfly_db_resolver_curation_json(handle_ptr: ?*anyopaque, resolver_name: capi.Slice, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_resolver_curation_json), .{ .name = "antfly_db_resolver_curation_json" }), .{ handle_ptr, resolver_name, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapError(error.InvalidArgument);
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapError(error.InvalidArgument);
    defer guard.leave();
    if (guard.entry_error) |value| return capi.ensureError(value, @src().fn_name);
    const handle = guard.handle;
    const bytes = @import("resolver_authority.zig").listCurrentPolicy(handle.parent_handle orelse handle, handle.database(), handle.alloc, resolver_name.bytes()) catch |err| return capi.mapError(err);
    defer handle.alloc.free(bytes);
    out.* = copyJsonBuffer(bytes) catch |err| return capi.mapError(err);
    return .ok;
}

/// Named entity operations share the same durable fanout and replay contract.
fn entityAction(handle: ?*anyopaque, table: capi.Slice, key: capi.Slice, request: capi.Slice, out: ?*capi.Buffer, action: []const u8) capi.ErrorCode {
    capi.clearLastError();
    _ = resetOutBuffer(out) orelse return capi.mapError(error.InvalidArgument);
    if (request.len > 4 * 1024 * 1024) return capi.mapError(error.ResolverCurationLimitExceeded);
    var arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var value = std.json.parseFromSliceLeaky(std.json.Value, a, if (request.len == 0) "{}" else request.bytes(), .{}) catch |err| return capi.mapError(err);
    if (value != .object) return capi.mapError(error.InvalidResolverCurationRequest);
    if (value.object.get("action")) |existing| if (existing != .string or !std.mem.eql(u8, existing.string, action)) return capi.mapError(error.InvalidResolverCurationRequest);
    value.object.put(a, "action", .{ .string = action }) catch |err| return capi.mapError(err);
    const bytes = std.json.Stringify.valueAlloc(a, value, .{}) catch |err| return capi.mapError(err);
    return antfly_db_curate_entity_json(handle, table, key, .fromSlice(bytes), out);
}

pub fn antfly_db_entity_merge_json(handle: ?*anyopaque, table: capi.Slice, key: capi.Slice, request: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    return entityAction(handle, table, key, request, out, "merge");
}

pub fn antfly_db_entity_unmerge_json(handle: ?*anyopaque, table: capi.Slice, key: capi.Slice, request: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    return entityAction(handle, table, key, request, out, "unmerge");
}

pub fn antfly_db_entity_suppress_json(handle: ?*anyopaque, table: capi.Slice, key: capi.Slice, request: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    return entityAction(handle, table, key, request, out, "suppress");
}

pub fn antfly_db_entity_unsuppress_json(handle: ?*anyopaque, table: capi.Slice, key: capi.Slice, request: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    return entityAction(handle, table, key, request, out, "unsuppress");
}

pub fn antfly_db_entity_redirects_json(handle: ?*anyopaque, table: capi.Slice, key: capi.Slice, request: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    return entityAction(handle, table, key, request, out, "redirects");
}

/// Fan out an entity correction across every resolver namespace targeting the
/// entity table. All plans are validated before the first resolver publication.
pub fn antfly_db_curate_entity_json(handle_ptr: ?*anyopaque, entity_table: capi.Slice, entity_key: capi.Slice, request_json: capi.Slice, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_curate_entity_json), .{ .name = "antfly_db_curate_entity_json" }), .{ handle_ptr, entity_table, entity_key, request_json, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapError(error.InvalidArgument);
    if (handle_ptr == null) return capi.mapError(error.InvalidArgument);
    if (request_json.len > @import("antfly_resolver").curation.max_state_bytes) return capi.mapError(error.ResolverCurationLimitExceeded);
    const authority = @import("resolver_authority.zig");
    var request_arena = std.heap.ArenaAllocator.init(std.heap.smp_allocator);
    defer request_arena.deinit();
    const input = record_reader.parseFromSliceLeaky(authority.Input, request_arena.allocator(), request_json.bytes(), .{}) catch |err| return capi.mapError(err);
    const guard = enterHandle(handle_ptr, if (input.action == .redirects) .read else .exclusive) orelse return capi.mapError(error.InvalidArgument);
    var admitted = true;
    defer if (admitted) guard.leave();
    if (guard.entry_error) |value| return capi.ensureError(value, @src().fn_name);
    const handle = guard.handle.parent_handle orelse guard.handle;
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const curation = @import("../storage/db/resolver_curation.zig");
    const pure = @import("antfly_resolver");
    const tables = @import("tables.zig");
    tables.loadCatalog(handle) catch |err| return capi.mapError(err);
    const entity_db = tables.get(handle, entity_table.bytes()) catch |err| return capi.mapError(err);
    if (authority.enabled(entity_db, a) catch |err| return capi.mapError(err)) {
        const response = authority.entity(handle, a, entity_table.bytes(), entity_key.bytes(), input, .{}) catch |err| return capi.mapError(err);
        out.* = copyJsonBuffer(response) catch |err| return capi.mapError(err);
        const wait_timeout = if (input.wait) |wait| wait.timeout_ms else 0;
        const wait_targets = captureCurationWait(guard.handle, a, wait_timeout, out) catch &.{};
        admitted = false;
        guard.leave();
        return waitResolverCurationResponse(handle_ptr, wait_timeout, out, wait_targets);
    }
    var manifest = proposalManifest(a, entity_db) catch |err| return capi.mapError(err);
    const was_dirty = manifest.refresh_required;
    refreshProposalManifest(handle, a, entity_table.bytes(), &manifest) catch |err| return capi.mapError(err);
    if (input.action != .redirects and manifest.pending_id != null) return capi.mapError(error.ResolverCurationConflict);
    if (input.action != .redirects and manifest.pending_id == null and liteOpenModeCanWrite(handle.open_mode)) {
        const response = authority.entity(handle, a, entity_table.bytes(), entity_key.bytes(), input, manifest.queue) catch |err| return capi.mapError(err);
        out.* = copyJsonBuffer(response) catch |err| return capi.mapError(err);
        const wait_timeout = if (input.wait) |wait| wait.timeout_ms else 0;
        const wait_targets = captureCurationWait(guard.handle, a, wait_timeout, out) catch &.{};
        admitted = false;
        guard.leave();
        return waitResolverCurationResponse(handle_ptr, wait_timeout, out, wait_targets);
    }
    tables.loadOrdinary(handle) catch |err| return capi.mapError(err);
    const Pending = struct { db: *db_mod.DB, source: []const u8, cfg: db_mod.ResolverConfig, request: pure.curation.Request, edit: pure.curation.Plan };
    var pending: std.ArrayListUnmanaged(Pending) = .empty;
    var sources: std.ArrayListUnmanaged(struct { db: *db_mod.DB, name: []const u8 }) = .empty;
    sources.append(a, .{ .db = &handle.db, .name = "default" }) catch |err| return capi.mapError(err);
    var it = handle.embedded_tables.iterator();
    while (it.next()) |entry| sources.append(a, .{ .db = &entry.value_ptr.*.db, .name = entry.key_ptr.* }) catch |err| return capi.mapError(err);
    var results = std.json.Array.init(a);
    for (sources.items) |source| {
        const configs = source.db.core.index_manager.listResolverIdentities(a) catch |err| return capi.mapError(err);
        for (configs) |cfg| {
            if (!std.mem.eql(u8, cfg.table, entity_table.bytes()) or !curation.keyInNamespace(cfg.key_template, entity_key.bytes())) continue;
            if (input.into) |target| {
                curation.requireSameDomain(entity_key.bytes(), target) catch return capi.mapError(error.InvalidResolverCurationRequest);
                if (!curation.keyInNamespace(cfg.key_template, target)) return capi.mapError(error.InvalidResolverCurationRequest);
            }
            if (input.action == .redirects) {
                const state = pure.curation.parseState(a, cfg.curation_json) catch |err| return capi.mapError(err);
                const aliases = cfg.effectiveAliasesAlloc(a) catch |err| return capi.mapError(err);
                const scoped = pure.curation.entityState(a, state, aliases, entity_key.bytes()) catch |err| return capi.mapError(err);
                const raw = std.json.Stringify.valueAlloc(a, .{ .source_table = source.name, .resolver = cfg.name, .revision = cfg.curation_revision, .redirects = pure.curation.redirectsWithOrigins(a, scoped.redirects, scoped.curation, cfg.merges) catch |err| return capi.mapError(err), .canonical_key = scoped.canonical_key, .curation = scoped.curation }, .{}) catch |err| return capi.mapError(err);
                results.append(std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch |err| return capi.mapError(err)) catch |err| return capi.mapError(err);
                continue;
            }
            const action: pure.curation.Action = switch (input.action) {
                .merge => .merge,
                .unmerge => .unmerge,
                .suppress => .suppress,
                .unsuppress => .unsuppress,
                .distinct => .distinct,
                .redirects => unreachable,
            };
            const intent: pure.curation.Request = .{ .action = action, .key = entity_key.bytes(), .to = input.into, .absorbed = input.absorbed, .actor = input.actor, .reason = input.reason, .replace = input.replace, .pin_distinct = input.pin_distinct, .wait = input.wait, .expected_revision = cfg.curation_revision };
            if (input.expected_revision) |revision| if (revision != cfg.curation_revision) return capi.mapError(error.ResolverCurationConflict);
            const stamp = curation.manualOrigin(intent, std.math.add(u64, cfg.curation_revision, 1) catch |err| return capi.mapError(err));
            const state = pure.curation.bindReceiptScope(pure.curation.parseState(a, cfg.curation_json) catch |err| return capi.mapError(err), manifest.queue.receipt_scope);
            var edit = pure.curation.planWithOrigin(a, std.json.Stringify.valueAlloc(a, state, .{}) catch |err| return capi.mapError(err), cfg.merges, cfg.effectiveAliasesAlloc(a) catch |err| return capi.mapError(err), intent, stamp) catch |err| return capi.mapError(err);
            _ = pure.curation.recordSupersessions(a, &edit, manifest.queue.proposals, intent, stamp) catch |err| return capi.mapError(err);
            var next = cfg;
            next.merges = edit.merges;
            next.curation_json = std.json.Stringify.valueAlloc(a, edit.state, .{}) catch |err| return capi.mapError(err);
            next.validate() catch |err| return capi.mapError(err);
            pending.append(a, .{ .db = source.db, .source = source.name, .cfg = cfg, .request = intent, .edit = edit }) catch |err| return capi.mapError(err);
        }
    }
    if (input.action != .redirects and pending.items.len == 0) return capi.mapError(error.ResolverNotFound);
    var prospective = manifest.queue;
    for (pending.items) |item| prospective.proposals = pure.curation.projectReceipts(a, prospective.proposals, item.edit.state.proposals) catch |err| return capi.mapError(err);
    _ = pure.curation.parseState(a, std.json.Stringify.valueAlloc(a, prospective, .{}) catch |err| return capi.mapError(err)) catch |err| return capi.mapError(err);
    const queue_changed = for (manifest.queue.proposals, prospective.proposals) |before, after| {
        if (before.state != after.state) break true;
    } else false;
    var complete = true;
    if (queue_changed) {
        manifest.refresh_required = true;
        saveProposalManifest(a, entity_db, manifest) catch |err| return capi.mapError(err);
    } else if (was_dirty and input.action != .redirects) {
        saveProposalManifest(a, entity_db, manifest) catch |err| return capi.mapError(err);
    }
    for (pending.items) |item| {
        const raw = curation.publishPlan(item.db, a, item.cfg, item.edit) catch |err| {
            complete = false;
            const failed = std.json.Stringify.valueAlloc(a, .{ .source_table = item.source, .resolver = item.cfg.name, .accepted = false, .error_message = @errorName(err) }, .{}) catch |failure| return capi.mapError(failure);
            results.append(std.json.parseFromSliceLeaky(std.json.Value, a, failed, .{}) catch |failure| return capi.mapError(failure)) catch |failure| return capi.mapError(failure);
            continue;
        };
        if (manifest.queue.proposals.len > 0) {
            const records = a.dupe(pure.curation.Proposal, manifest.queue.proposals) catch |err| return capi.mapError(err);
            for (records) |*proposal| if (proposal.state == .open) {
                for (item.edit.state.proposals) |receipt| if (std.mem.eql(u8, proposal.id, receipt.id) and receipt.state == .superseded) {
                    proposal.state = .superseded;
                    proposal.decided = receipt.decided;
                    break;
                };
            };
            manifest.queue.proposals = records;
        }
        var value = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch |err| return capi.mapError(err);
        value.object.put(a, "source_table", .{ .string = item.source }) catch |err| return capi.mapError(err);
        results.append(value) catch |err| return capi.mapError(err);
    }
    if (queue_changed) {
        manifest.refresh_required = !complete;
        saveProposalManifest(a, entity_db, manifest) catch |err| return capi.mapError(err);
    }
    const response = std.json.Stringify.valueAlloc(a, .{ .entity_table = entity_table.bytes(), .key = entity_key.bytes(), .atomicity = "resolver", .complete = complete, .results = std.json.Value{ .array = results } }, .{}) catch |err| return capi.mapError(err);
    out.* = copyJsonBuffer(response) catch |err| return capi.mapError(err);
    const wait_timeout = if (input.wait) |wait| wait.timeout_ms else 0;
    const wait_targets = captureCurationWait(guard.handle, a, wait_timeout, out) catch &.{};
    admitted = false;
    guard.leave();
    return waitResolverCurationResponse(handle_ptr, wait_timeout, out, wait_targets);
}

/// Admission owns the handle's exclusive writer fence. Read only the two
/// destination manifests; migration does not need a database-wide source scan.
fn requireProposalQueueIdle(root: *Handle, a: std.mem.Allocator, table: []const u8) !void {
    const db = @import("tables.zig").get(root, table) catch |err| switch (err) {
        error.UndefinedTable => return,
        else => return err,
    };
    var manifest = try proposalManifest(a, db);
    if (manifest.pending_id != null) return error.ResolverCurationConflict;
    // Publish recovered supersessions before migration can erase their only
    // source receipt. Healthy queues do not scan any other source catalogs.
    if (manifest.refresh_required) {
        try refreshProposalManifest(root, a, table, &manifest);
        try saveProposalManifest(a, db, manifest);
    }
}

const proposal_store_key = @import("antfly_resolver").curation.proposal_store_key;
const ProposalManifest = @import("antfly_resolver").curation.ProposalManifest;
fn saveProposalManifest(a: std.mem.Allocator, db: *db_mod.DB, manifest: ProposalManifest) !void {
    var lease = try db.local_execution.row_policy_gate.enterRaw();
    defer lease.release();
    if (try db.maintenanceRequiresOrderedApply()) return error.OrderedResolverReviewRequired;
    const catalog = @import("../storage/db/catalog/resolver_catalog.zig");
    const version = @max(catalog.scoped_curation_reader_version, db.core.index_manager.minimum_reader_version.load(.acquire));
    _ = try @import("antfly_resolver").curation.parseState(a, try std.json.Stringify.valueAlloc(a, manifest.queue, .{}));
    try @import("antfly_resolver").curation.validateProposalQueue(manifest.queue);
    const bytes = try std.json.Stringify.valueAlloc(a, manifest, .{});
    // Queue budgets exclude only the fixed pending-decision envelope.
    if (bytes.len > @import("antfly_resolver").curation.max_manifest_bytes) return error.ResolverCurationLimitExceeded;
    try db.core.store.putBatch(&.{ .{ .key = proposal_store_key, .value = bytes }, .{ .key = catalog.minimum_reader_key, .value = try catalog.readerVersionBytes(version) } }, &.{});
    db.core.index_manager.minimum_reader_version.store(version, .release);
}
fn proposalManifest(a: std.mem.Allocator, db: *db_mod.DB) !ProposalManifest {
    const bytes = db.core.store.get(a, proposal_store_key) catch |err| return if (err == error.NotFound) .{} else err;
    return @import("antfly_resolver").curation.parseProposalManifest(a, bytes);
}
/// Reconcile every durable supersession before any subsequent queue write can
/// clear the dirty marker. The open-ID index and output records are allocated
/// once; resolver catalogs and evidence are released after each source scan.
fn refreshProposalManifest(handle: *Handle, a: std.mem.Allocator, table: []const u8, manifest: *ProposalManifest) !void {
    if (!manifest.refresh_required) return;
    const pure = @import("antfly_resolver").curation;
    const records = try a.dupe(pure.Proposal, manifest.queue.proposals);
    var open_ids: std.StringHashMapUnmanaged(usize) = .empty;
    for (records, 0..) |proposal, i| if (proposal.state == .open) try open_ids.put(a, proposal.id, i);
    if (open_ids.count() > 0) {
        try @import("tables.zig").load(handle);
        var sources: std.ArrayListUnmanaged(*db_mod.DB) = .empty;
        try sources.append(a, &handle.db);
        var it = handle.embedded_tables.valueIterator();
        while (it.next()) |entry| try sources.append(a, &entry.*.db);
        for (sources.items) |source| {
            var scratch_arena = std.heap.ArenaAllocator.init(handle.alloc);
            defer scratch_arena.deinit();
            const scratch = scratch_arena.allocator();
            for (try source.core.index_manager.listResolverIdentities(scratch)) |cfg| {
                if (!std.mem.eql(u8, cfg.table, table)) continue;
                const state = try pure.parseState(scratch, cfg.curation_json);
                if (!pure.sameReceiptScope(state.receipt_scope, manifest.queue.receipt_scope)) continue;
                for (state.proposals) |receipt| if (receipt.state == .superseded) {
                    if (open_ids.get(receipt.id)) |i| {
                        records[i].state = .superseded;
                        if (receipt.decided) |old| {
                            var origin = old;
                            origin.actor = try a.dupe(u8, old.actor);
                            origin.reason = try a.dupe(u8, old.reason);
                            origin.proposal_id = if (old.proposal_id) |value| try a.dupe(u8, value) else null;
                            origin.cascade_from = if (old.cascade_from) |value| try a.dupe(u8, value) else null;
                            records[i].decided = origin;
                        }
                        _ = open_ids.remove(receipt.id);
                    }
                };
            }
        }
    }
    manifest.queue.proposals = records;
    manifest.refresh_required = false;
}

const ProposalObservation = struct { applied: bool, rows: std.json.Value };
/// A retry observes receipts, never replays the accepted action. Current policy
/// can contain later corrections, whose progress is a conservative wait floor.
fn observeProposal(handle: *handles.Handle, a: std.mem.Allocator, table: []const u8, id: []const u8, scope: ?@import("antfly_resolver").curation.ReceiptScope) !ProposalObservation {
    const pure = @import("antfly_resolver").curation;
    const owner = @import("../storage/db/resolver_curation.zig");
    var sources: std.ArrayListUnmanaged(struct { db: *db_mod.DB, name: []const u8 }) = .empty;
    try sources.append(a, .{ .db = &handle.db, .name = "default" });
    var it = handle.embedded_tables.iterator();
    while (it.next()) |entry| try sources.append(a, .{ .db = &entry.value_ptr.*.db, .name = entry.key_ptr.* });
    var rows = std.json.Array.init(a);
    var applied = true;
    for (sources.items) |source| {
        const configs = source.db.core.index_manager.listResolverIdentities(a) catch |err| {
            applied = false;
            try rows.append(try std.json.parseFromSliceLeaky(std.json.Value, a, try std.json.Stringify.valueAlloc(a, .{ .source_table = source.name, .resolver = "", .accepted = true, .applied = false, .@"error" = @errorName(err) }, .{}), .{}));
            continue;
        };
        for (configs) |cfg| {
            if (!std.mem.eql(u8, cfg.table, table)) continue;
            const state = try pure.parseState(a, cfg.curation_json);
            if (!pure.sameReceiptScope(state.receipt_scope, scope)) continue;
            const participant = for (state.proposals) |receipt| {
                if (std.mem.eql(u8, receipt.id, id) and receipt.state != .open) break true;
            } else false;
            if (!participant) continue;
            const done = owner.applied(source.db, cfg) catch false;
            applied = applied and done;
            try rows.append(try std.json.parseFromSliceLeaky(std.json.Value, a, try std.json.Stringify.valueAlloc(a, .{ .source_table = source.name, .resolver = cfg.name, .revision = cfg.curation_revision, .replay_sequence = cfg.curation_revision, .replay_sequence_kind = "resolver_revision", .accepted = true, .applied = done }, .{}), .{}));
        }
    }
    return .{ .applied = applied, .rows = .{ .array = rows } };
}

/// The root table owns queue admission. Accepted actions use per-resolver
/// receipts, so a partial fanout can resume after process restart without
/// applying an already accepted action again.
fn proposalOperation(handle_ptr: ?*anyopaque, table: capi.Slice, id: capi.Slice, request: capi.Slice, out_buf: ?*capi.Buffer, operation_name: enum { create, list, get, decide }) capi.ErrorCode {
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapError(error.InvalidArgument);
    if (request.len > 4 * 1024 * 1024) return capi.mapError(error.ResolverCurationLimitExceeded);
    const guard = enterHandle(handle_ptr, if (operation_name == .list or operation_name == .get) .read else .exclusive) orelse return capi.mapError(error.InvalidArgument);
    var admitted = true;
    defer if (admitted) guard.leave();
    if (guard.entry_error) |value| return capi.ensureError(value, @src().fn_name);
    const handle = guard.handle.parent_handle orelse guard.handle;
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const pure = @import("antfly_resolver").curation;
    const owner = @import("../storage/db/resolver_curation.zig");
    const tables = @import("tables.zig");
    tables.loadCatalog(handle) catch |err| return capi.mapError(err);
    const db = tables.get(handle, table.bytes()) catch |err| return capi.mapError(err);
    const authority = @import("resolver_authority.zig");
    const native_enabled = authority.enabled(db, a) catch |err| return capi.mapError(err);
    var migration: ?ProposalManifest = null;
    if (!native_enabled and operation_name != .list and operation_name != .get) {
        var old = proposalManifest(a, db) catch |err| return capi.mapError(err);
        refreshProposalManifest(handle, a, table.bytes(), &old) catch |err| return capi.mapError(err);
        if (old.pending_id == null) migration = old;
    }
    if (native_enabled or migration != null) {
        const operation: authority.Operation = switch (operation_name) {
            .create => .create,
            .list => .list,
            .get => .get,
            .decide => .decide,
        };
        const response = authority.proposals(handle, a, operation, table.bytes(), id.bytes(), request.bytes(), if (migration) |old| old.queue else .{}) catch |err| return capi.mapError(err);
        out.* = copyJsonBuffer(response) catch |err| return capi.mapError(err);
        if (operation_name != .decide) return .ok;
        const decision = record_reader.parseFromSliceLeaky(pure.ProposalDecision, a, request.bytes(), .{}) catch |err| return capi.mapError(err);
        const wait_timeout = if (decision.wait) |wait| wait.timeout_ms else 0;
        const wait_targets = captureCurationWait(guard.handle, a, wait_timeout, out) catch &.{};
        admitted = false;
        guard.leave();
        return waitResolverCurationResponse(handle_ptr, wait_timeout, out, wait_targets);
    }
    var policy_lease = (if (operation_name == .list or operation_name == .get) db.local_execution.row_policy_gate.enterRawRead() else db.local_execution.row_policy_gate.enterRaw()) catch |err| return capi.mapError(err);
    defer policy_lease.release();
    if (operation_name != .list and operation_name != .get) {
        if (db.maintenanceRequiresOrderedApply() catch |err| return capi.mapError(err)) return capi.mapError(error.OrderedResolverReviewRequired);
    }
    var manifest = proposalManifest(a, db) catch |err| return capi.mapError(err);
    refreshProposalManifest(handle, a, table.bytes(), &manifest) catch |err| return capi.mapError(err);
    if (operation_name == .list) {
        // JSON options are converted to the same keyset query used by HTTP.
        const Query = struct { state: enum { open, accepted, rejected, superseded, all } = .open, action: ?pure.EntityAction = null, cursor: []const u8 = "", limit: u16 = 64 };
        const query = record_reader.parseFromSliceLeaky(Query, a, if (request.len == 0) "{}" else request.bytes(), .{}) catch |err| return capi.mapError(err);
        const bytes = std.fmt.allocPrint(a, "state={s}&cursor={s}&limit={d}{s}", .{ @tagName(query.state), query.cursor, query.limit, if (query.action) |action| std.fmt.allocPrint(a, "&action={s}", .{@tagName(action)}) catch |err| return capi.mapError(err) else "" }) catch |err| return capi.mapError(err);
        policy_lease.checkAt(@intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s))) catch |err| return capi.mapError(err);
        out.* = stringifyJson(pure.proposalPage(a, manifest.queue, bytes) catch |err| return capi.mapError(err)) catch |err| return capi.mapError(err);
        return .ok;
    }
    var proposal_id = id.bytes();
    var creation: ?pure.ProposalRequest = null;
    if (operation_name == .create) {
        const input = record_reader.parseFromSliceLeaky(pure.ProposalRequest, a, request.bytes(), .{}) catch |err| return capi.mapError(err);
        proposal_id = pure.proposalId(a, input) catch |err| return capi.mapError(err);
        creation = input;
    }
    var selected: ?usize = null;
    for (manifest.queue.proposals, 0..) |proposal, i| if (std.mem.eql(u8, proposal.id, proposal_id)) {
        selected = i;
        break;
    };
    if (operation_name == .get or (operation_name == .create and selected != null)) {
        const proposal = manifest.queue.proposals[selected orelse return capi.mapError(error.NotFound)];
        policy_lease.checkAt(@intCast(@divFloor(@import("antfly_platform").time.realtimeNs(), std.time.ns_per_s))) catch |err| return capi.mapError(err);
        out.* = stringifyJson(proposal) catch |err| return capi.mapError(err);
        return .ok;
    }
    if (manifest.pending_id) |pending| if (!std.mem.eql(u8, pending, proposal_id)) return capi.mapError(error.ResolverCurationConflict);
    const input_decision = if (operation_name == .decide) record_reader.parseFromSliceLeaky(pure.ProposalDecision, a, request.bytes(), .{}) catch |err| return capi.mapError(err) else pure.ProposalDecision{ .accept = false };
    const proposal = if (selected) |i| manifest.queue.proposals[i] else if (creation) |input| blk: {
        if (manifest.queue.proposals.len == 0 and manifest.queue.receipt_scope == null) {
            var entropy: [16]u8 = undefined;
            @import("antfly_platform").entropy.fill(handleLockIo(), &entropy) catch |err| return capi.mapError(err);
            manifest.queue.receipt_scope = std.fmt.bytesToHex(entropy, .lower);
        }
        const plan = pure.propose(a, manifest.queue, &.{}, input, owner.manualOrigin(.{ .action = .suppress, .actor = input.actor, .reason = input.reason }, 0)) catch |err| return capi.mapError(err);
        manifest.queue = plan.state;
        selected = manifest.queue.proposals.len - 1;
        break :blk manifest.queue.proposals[selected.?];
    } else return capi.mapError(error.NotFound);
    if (input_decision.wait) |wait| if (wait.timeout_ms == 0 or wait.timeout_ms > 300000) return capi.mapError(error.InvalidResolverCurationRequest);
    if (operation_name == .decide and proposal.state != .open) {
        const wanted: pure.ProposalState = if (input_decision.accept) .accepted else .rejected;
        if (proposal.state != wanted) return capi.mapError(error.ResolverCurationConflict);
        const observation = observeProposal(handle, a, table.bytes(), proposal.id, manifest.queue.receipt_scope) catch |err| return capi.mapError(err);
        out.* = stringifyJson(.{ .proposal = proposal, .atomicity = "resolver", .changed = false, .complete = true, .applied = observation.applied, .results = observation.rows }) catch |err| return capi.mapError(err);
        policy_lease.release();
        const wait_timeout = if (input_decision.wait) |wait| wait.timeout_ms else 0;
        const wait_targets = captureCurationWait(guard.handle, a, wait_timeout, out) catch &.{};
        admitted = false;
        guard.leave();
        return waitResolverCurationResponse(handle_ptr, wait_timeout, out, wait_targets);
    }
    if (!input_decision.accept and (input_decision.options != null or (input_decision.pin_distinct and proposal.action != .merge))) return capi.mapError(error.InvalidResolverCurationRequest);
    if (input_decision.wait) |wait| if (wait.timeout_ms == 0 or wait.timeout_ms > 300000) return capi.mapError(error.InvalidResolverCurationRequest);
    const decision = manifest.pending_decision orelse input_decision;
    if (manifest.pending_decision) |old| {
        if (input_decision.pin_distinct != old.pin_distinct) return capi.mapError(error.ResolverCurationConflict);
        if (input_decision.options) |options| if (!std.meta.eql(options, old.options orelse proposal.options)) return capi.mapError(error.ResolverCurationConflict);
    }
    if (manifest.pending_decision != null and (input_decision.accept != decision.accept)) return capi.mapError(error.ResolverCurationConflict);
    const stamp = manifest.pending_origin orelse owner.manualOrigin(.{ .action = .suppress, .actor = decision.actor, .reason = decision.reason }, 0);
    stamp.validate() catch |err| return capi.mapError(err);
    const Pending = struct { db: *db_mod.DB, source: []const u8, cfg: db_mod.ResolverConfig, edit: pure.Plan };
    var pending: std.ArrayListUnmanaged(Pending) = .empty;
    var sources: std.ArrayListUnmanaged(struct { db: *db_mod.DB, name: []const u8 }) = .empty;
    sources.append(a, .{ .db = &handle.db, .name = "default" }) catch |err| return capi.mapError(err);
    var it = handle.embedded_tables.iterator();
    while (it.next()) |entry| sources.append(a, .{ .db = &entry.value_ptr.*.db, .name = entry.key_ptr.* }) catch |err| return capi.mapError(err);
    for (sources.items) |source| {
        const configs = source.db.core.index_manager.listResolverIdentities(a) catch |err| return capi.mapError(err);
        for (configs) |cfg| {
            if (!std.mem.eql(u8, cfg.table, table.bytes()) or !owner.keyInNamespace(cfg.key_template, proposal.key)) continue;
            if (proposal.into) |into| {
                owner.requireSameDomain(proposal.key, into) catch return capi.mapError(error.InvalidResolverCurationRequest);
                if (!owner.keyInNamespace(cfg.key_template, into)) return capi.mapError(error.InvalidResolverCurationRequest);
            }
            if (operation_name == .create) {
                pending.append(a, .{ .db = source.db, .source = source.name, .cfg = cfg, .edit = .{ .state = .{}, .merges = &.{}, .changed = false } }) catch |err| return capi.mapError(err);
                continue;
            }
            if (!decision.accept and !decision.pin_distinct) continue;
            var state = pure.bindReceiptScope(pure.parseState(a, cfg.curation_json) catch |err| return capi.mapError(err), manifest.queue.receipt_scope);
            // A receipt makes retries independent of subsequent direct edits.
            var found = false;
            for (state.proposals) |old| if (std.mem.eql(u8, old.id, proposal.id)) {
                found = true;
                break;
            };
            if (!found) {
                const entries = a.alloc(pure.Proposal, state.proposals.len + 1) catch |err| return capi.mapError(err);
                @memcpy(entries[0..state.proposals.len], state.proposals);
                entries[state.proposals.len] = proposal;
                entries[state.proposals.len].evidence = null;
                state.proposals = entries;
            }
            const has_receipt = for (state.proposals) |old| {
                if (std.mem.eql(u8, old.id, proposal.id) and old.state != .open) break true;
            } else false;
            if (!has_receipt) if (input_decision.expected_revision) |revision| if (revision != cfg.curation_revision) return capi.mapError(error.ResolverCurationConflict);
            var origin = stamp;
            origin.revision = std.math.add(u64, cfg.curation_revision, 1) catch |err| return capi.mapError(err);
            if (source.db.maintenanceRequiresOrderedApply() catch |err| return capi.mapError(err)) return capi.mapError(error.OrderedResolverReviewRequired);
            var edit = pure.decide(a, state, cfg.merges, cfg.effectiveAliasesAlloc(a) catch |err| return capi.mapError(err), proposal.id, decision, origin) catch |err| return capi.mapError(err);
            var review_origin = origin;
            review_origin.origin = .review;
            review_origin.proposal_id = proposal.id;
            _ = pure.recordSupersessions(a, &edit, manifest.queue.proposals, pure.decisionRequest(proposal, decision), review_origin) catch |err| return capi.mapError(err);
            const receipts = a.dupe(pure.Proposal, edit.state.proposals) catch |err| return capi.mapError(err);
            for (receipts) |*receipt| if (std.mem.eql(u8, receipt.id, proposal.id)) {
                receipt.state = if (decision.accept) .accepted else .rejected;
                receipt.decided = review_origin;
            };
            edit.state.proposals = receipts;
            var next = cfg;
            next.merges = edit.merges;
            next.curation_json = std.json.Stringify.valueAlloc(a, edit.state, .{}) catch |err| return capi.mapError(err);
            next.validate() catch |err| return capi.mapError(err);
            pending.append(a, .{ .db = source.db, .source = source.name, .cfg = cfg, .edit = edit }) catch |err| return capi.mapError(err);
        }
    }
    if ((operation_name == .create or decision.accept or decision.pin_distinct) and pending.items.len == 0) return capi.mapError(error.ResolverNotFound);
    if (operation_name == .decide) {
        var prospective = manifest.queue;
        for (pending.items) |item| prospective.proposals = pure.projectReceipts(a, prospective.proposals, item.edit.state.proposals) catch |err| return capi.mapError(err);
        const records = a.dupe(pure.Proposal, prospective.proposals) catch |err| return capi.mapError(err);
        records[selected.?].state = if (decision.accept) .accepted else .rejected;
        var origin = stamp;
        origin.origin = .review;
        origin.proposal_id = proposal.id;
        records[selected.?].decided = origin;
        prospective.proposals = records;
        _ = pure.parseState(a, std.json.Stringify.valueAlloc(a, prospective, .{}) catch |err| return capi.mapError(err)) catch |err| return capi.mapError(err);
    }
    var results = std.json.Array.init(a);
    var complete = true;
    if (operation_name == .decide and (decision.accept or decision.pin_distinct)) {
        manifest.refresh_required = true;
        manifest.pending_id = proposal.id;
        manifest.pending_decision = decision;
        manifest.pending_origin = stamp;
        saveProposalManifest(a, db, manifest) catch |err| return capi.mapError(err);
        policy_lease.release();
        for (pending.items) |item| {
            const raw = owner.publishPlan(item.db, a, item.cfg, item.edit) catch |err| {
                complete = false;
                results.append(std.json.parseFromSliceLeaky(std.json.Value, a, std.json.Stringify.valueAlloc(a, .{ .source_table = item.source, .resolver = item.cfg.name, .accepted = false, .@"error" = @errorName(err) }, .{}) catch |failure| return capi.mapError(failure), .{}) catch |failure| return capi.mapError(failure)) catch |failure| return capi.mapError(failure);
                continue;
            };
            const projected = a.dupe(pure.Proposal, manifest.queue.proposals) catch |err| return capi.mapError(err);
            for (projected) |*record| if (record.state == .open and !std.mem.eql(u8, record.id, proposal.id)) {
                for (item.edit.state.proposals) |receipt| if (receipt.state == .superseded and std.mem.eql(u8, record.id, receipt.id)) {
                    record.state = .superseded;
                    record.decided = receipt.decided;
                    break;
                };
            };
            manifest.queue.proposals = projected;
            var value = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch |err| return capi.mapError(err);
            value.object.put(a, "source_table", .{ .string = item.source }) catch |err| return capi.mapError(err);
            results.append(value) catch |err| return capi.mapError(err);
        }
    }
    if (operation_name == .decide and complete) {
        const entries = a.dupe(pure.Proposal, manifest.queue.proposals) catch |err| return capi.mapError(err);
        entries[selected.?].state = if (decision.accept) .accepted else .rejected;
        var origin = stamp;
        origin.origin = .review;
        origin.proposal_id = proposal.id;
        entries[selected.?].decided = origin;
        manifest.queue.proposals = entries;
        manifest.refresh_required = false;
        manifest.pending_id = null;
        manifest.pending_decision = null;
        manifest.pending_origin = null;
    }
    policy_lease.release();
    policy_lease = db.local_execution.row_policy_gate.enterRaw() catch |err| return capi.mapError(err);
    saveProposalManifest(a, db, manifest) catch |err| return capi.mapError(err);
    var applied = complete;
    for (results.items) |row| {
        const observed = row.object.get("applied") orelse {
            applied = false;
            continue;
        };
        applied = applied and observed == .bool and observed.bool;
    }
    out.* = if (operation_name == .create) stringifyJson(manifest.queue.proposals[selected.?]) catch |err| return capi.mapError(err) else stringifyJson(.{ .proposal = manifest.queue.proposals[selected.?], .atomicity = "resolver", .complete = complete, .applied = applied, .results = std.json.Value{ .array = results } }) catch |err| return capi.mapError(err);
    if (operation_name == .decide) {
        policy_lease.release();
        const wait_timeout = if (input_decision.wait) |wait| wait.timeout_ms else 0;
        const wait_targets = captureCurationWait(guard.handle, a, wait_timeout, out) catch &.{};
        admitted = false;
        guard.leave();
        return waitResolverCurationResponse(handle_ptr, wait_timeout, out, wait_targets);
    }
    return .ok;
}
pub fn antfly_db_propose_curation_json(handle: ?*anyopaque, table: capi.Slice, request: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled) return @call(.auto, @extern(*const @TypeOf(antfly_db_propose_curation_json), .{ .name = "antfly_db_propose_curation_json" }), .{ handle, table, request, out });
    return proposalOperation(handle, table, .fromSlice(""), request, out, .create);
}
pub fn antfly_db_list_curation_proposals_json(handle: ?*anyopaque, table: capi.Slice, request: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled) return @call(.auto, @extern(*const @TypeOf(antfly_db_list_curation_proposals_json), .{ .name = "antfly_db_list_curation_proposals_json" }), .{ handle, table, request, out });
    return proposalOperation(handle, table, .fromSlice(""), request, out, .list);
}
pub fn antfly_db_get_curation_proposal_json(handle: ?*anyopaque, table: capi.Slice, id: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled) return @call(.auto, @extern(*const @TypeOf(antfly_db_get_curation_proposal_json), .{ .name = "antfly_db_get_curation_proposal_json" }), .{ handle, table, id, out });
    return proposalOperation(handle, table, id, .fromSlice(""), out, .get);
}
pub fn antfly_db_decide_curation_proposal_json(handle: ?*anyopaque, table: capi.Slice, id: capi.Slice, request: capi.Slice, out: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled) return @call(.auto, @extern(*const @TypeOf(antfly_db_decide_curation_proposal_json), .{ .name = "antfly_db_decide_curation_proposal_json" }), .{ handle, table, id, request, out });
    return proposalOperation(handle, table, id, request, out, .decide);
}

/// Bounded review page or revision-bound review decision; operation is part
/// of the typed request and shares the serving owner's curation implementation.
pub fn antfly_db_resolver_reviews_json(handle_ptr: ?*anyopaque, request_json: capi.Slice, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_resolver_reviews_json), .{ .name = "antfly_db_resolver_reviews_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapError(error.InvalidArgument);
    if (request_json.len > 4 * 1024 * 1024) return capi.mapError(error.ResolverCurationLimitExceeded);
    const input = record_reader.parseFromSlice(@import("../storage/db/resolver_curation.zig").ReviewRequest, std.heap.c_allocator, request_json.bytes(), .{}) catch |err| return capi.mapError(err);
    defer input.deinit();
    const guard = enterHandle(handle_ptr, if (input.value.operation == .review) .exclusive else .read) orelse return capi.mapError(error.InvalidArgument);
    var admitted = true;
    defer if (admitted) guard.leave();
    if (guard.entry_error) |value| return capi.ensureError(value, @src().fn_name);
    const bytes = guard.handle.database().resolverReviewsJsonAlloc(guard.handle.alloc, request_json.bytes()) catch |err| return capi.mapError(err);
    defer guard.handle.alloc.free(bytes);
    out.* = copyJsonBuffer(bytes) catch |err| return capi.mapError(err);
    if (input.value.operation != .review) return .ok;
    const wait_timeout = if (input.value.wait) |wait| wait.timeout_ms else 0;
    var wait_arena = std.heap.ArenaAllocator.init(std.heap.c_allocator);
    defer wait_arena.deinit();
    const wait_targets = captureCurationWait(guard.handle, wait_arena.allocator(), wait_timeout, out) catch &.{};
    admitted = false;
    guard.leave();
    return waitResolverCurationResponse(handle_ptr, wait_timeout, out, wait_targets);
}

pub fn antfly_db_list_resolver_identities_json(handle_ptr: ?*anyopaque, out_buf: ?*capi.Buffer) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_list_resolver_identities_json), .{ .name = "antfly_db_list_resolver_identities_json" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const out = resetOutBuffer(out_buf) orelse return capi.mapError(error.InvalidArgument);
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapError(error.InvalidArgument);
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    const handle = guard.handle;
    const identities = handle.database().core.index_manager.listResolverIdentities(handle.alloc) catch |err| return capi.mapError(err);
    defer {
        for (identities) |*cfg| cfg.deinit(handle.alloc);
        handle.alloc.free(identities);
    }
    // Identity management includes the durable redirects omitted from config JSON.
    const Identity = struct { config: std.json.Value, merges: []const @import("antfly_resolver").KeyAlias };
    const result = handle.alloc.alloc(Identity, identities.len) catch |err| return capi.mapError(err);
    defer handle.alloc.free(result);
    var public_arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer public_arena.deinit();
    for (identities, result) |cfg, *identity| identity.* = .{ .config = cfg.publicValue(public_arena.allocator()) catch |err| return capi.mapError(err), .merges = cfg.merges };
    out.* = stringifyJson(result) catch |err| return capi.mapError(err);
    return .ok;
}

/// Explicit irreversible identity deletion is allowed only after retirement.
pub fn antfly_db_drop_resolver_identity(handle_ptr: ?*anyopaque, name: capi.Slice, out_deleted: ?*bool) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_drop_resolver_identity), .{ .name = "antfly_db_drop_resolver_identity" }), .{ handle_ptr, name, out_deleted });
    capi.clearLastError();
    const out = out_deleted orelse return capi.mapError(error.InvalidArgument);
    out.* = false;
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapError(error.InvalidArgument);
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    out.* = guard.handle.database().dropRetiredResolverIdentity(name.bytes()) catch |err| return capi.mapErrorContext(err, "retire all declaring indexes before dropping resolver identity");
    return .ok;
}

/// Explicitly reset redirects or map every stored alias endpoint into a new namespace.
/// The resolver, identity state and replay cursors commit together.
pub fn antfly_db_set_resolver_namespace_json(handle_ptr: ?*anyopaque, resolver_name: capi.Slice, request_json: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_set_resolver_namespace_json), .{ .name = "antfly_db_set_resolver_namespace_json" }), .{ handle_ptr, resolver_name, request_json });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, "invalid or closed database handle");
    defer guard.leave();
    if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
    const handle = guard.handle;
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const curation = @import("../storage/db/resolver_curation.zig");
    const request = record_reader.parseFromSliceLeaky(curation.NamespaceRequest, arena.allocator(), request_json.bytes(), .{}) catch |err| return capi.mapErrorContext(err, "invalid resolver namespace request");
    if (request.key_map != null and request.aliases != null) return capi.mapErrorContext(error.InvalidArgument, "explicit aliases require reset_merges:true");
    if (request.reset_merges == (request.key_map != null)) return capi.mapErrorContext(error.InvalidArgument, "choose reset_merges:true or an explicit key_map, exclusively");
    const configs = handle.database().core.index_manager.listResolverIdentities(handle.alloc) catch |err| return capi.mapError(err);
    defer {
        for (configs) |*cfg| cfg.deinit(handle.alloc);
        handle.alloc.free(configs);
    }
    for (configs) |cfg| {
        if (!std.mem.eql(u8, cfg.name, resolver_name.bytes())) continue;
        // Namespace changes can discard receipts or enroll a new queue. Fence
        // both authorities before changing identity, including same-table resets.
        const root = handle.parent_handle orelse handle;
        requireProposalQueueIdle(root, arena.allocator(), cfg.table) catch |err| return capi.mapError(err);
        if (!std.mem.eql(u8, cfg.table, request.table)) requireProposalQueueIdle(root, arena.allocator(), request.table) catch |err| return capi.mapError(err);
        // Validate the destination before publishing identity state.
        _ = @import("tables.zig").get(handle.parent_handle orelse handle, request.table) catch |err| return capi.mapErrorContext(if (err == error.UndefinedTable) error.NotFound else err, "resolver namespace destination table does not exist");
        const next = curation.namespaceConfig(arena.allocator(), cfg, request) catch |err| return capi.mapErrorContext(err, "mapping every inline alias endpoint and resolver policy key into the destination namespace");
        _ = handle.database().upsertResolverWithResultOptions(next, .{ .drain_backfill = false, .wait_for_activity = true, .migrate_namespace = true }) catch |err| return capi.mapErrorContext(err, "updating resolver namespace atomically");
        return .ok;
    }
    return capi.mapErrorContext(error.NotFound, "resolver does not exist");
}

var test_index_before_wait_quantum: ?*const fn (?*anyopaque) anyerror!void = null;

/// Registration captures the admitted generation atomically. Optional waiting
/// retains it while releasing API/path admission between maintenance quanta.
pub fn antfly_db_add_index_json(handle_ptr: ?*anyopaque, config_json: capi.Slice) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_add_index_json), .{ .name = "antfly_db_add_index_json" }), .{ handle_ptr, config_json });
    capi.clearLastError();
    var request = std.json.parseFromSlice(std.json.Value, std.heap.page_allocator, config_json.bytes(), .{}) catch |err| return capi.mapError(err);
    defer request.deinit();
    var generation: u64 = 0;
    const result = addIndexJsonRegistered(handle_ptr, config_json, &generation);
    if (result != .ok) return result;
    if (request.value != .object) return .ok;
    const wait = request.value.object.get("wait") orelse return .ok;
    const timeout = wait.object.get("timeout_ms").?.integer;
    const name = request.value.object.get("name").?.string;
    const deadline = monotonicNowNs() +| @as(u64, @intCast(timeout)) *| std.time.ns_per_ms;
    while (true) {
        if (builtin.is_test) if (test_index_before_wait_quantum) |hook|
            hook(handle_ptr) catch |err| return capi.mapError(err);
        var background_owner = false;
        const pending = blk: {
            const guard = enterHandle(handle_ptr, .maintain) orelse return capi.mapError(error.InvalidArgument);
            defer guard.leave();
            if (guard.entry_error) |code| return capi.ensureError(code, @src().fn_name);
            const database = guard.handle.database();
            const context = guard.handle.lite_connection_context orelse if (guard.handle.parent_handle) |parent| parent.lite_connection_context else null;
            background_owner = if (context) |connection| connection.owner.worker != null else false;
            const now = monotonicNowNs();
            // Native Lite already owns a detached builder. Foreground build
            // quanta compete with its larger pages and repeatedly invalidate
            // its captured inputs. Observe that owner's generation instead;
            // manual/hosted and directory runtimes retain their inline driver.
            const quantum_ms = if (background_owner) 0 else @min(@as(u64, 100), (deadline -| now +| (std.time.ns_per_ms - 1)) / std.time.ns_per_ms);
            database.waitGraphReplacement(name, generation, quantum_ms) catch |err| switch (err) {
                error.Busy => break :blk true,
                else => return capi.mapError(err),
            };
            // The public wait includes activation. A committed but gated
            // generation must release admission between observations too.
            const admitted = database.indexGenerationAdmitted(name, generation) catch |err| return capi.mapError(err);
            break :blk !admitted;
        };
        if (!pending) return .ok;
        const now = monotonicNowNs();
        if (now >= deadline) return capi.mapError(error.Busy);
        const delay_ns = @min(deadline - now, (if (background_owner) @as(u64, 25) else 1) * std.time.ns_per_ms);
        handleLockIo().sleep(.fromNanoseconds(@intCast(delay_ns)), .awake) catch |err| return capi.mapError(err);
    }
}

fn addIndexJsonRegistered(
    handle_ptr: ?*anyopaque,
    config_json: capi.Slice,
    generation: *u64,
) capi.ErrorCode {
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    var arena = std.heap.ArenaAllocator.init(handle.alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const value = std.json.parseFromSliceLeaky(std.json.Value, a, config_json.bytes(), .{}) catch |err| return capi.mapError(err);
    if (value != .object) return capi.mapError(error.InvalidIndexRequest);
    const name = value.object.get("name") orelse return capi.mapError(error.MissingIndexName);
    if (name != .string or name.string.len == 0) return capi.mapError(error.InvalidIndexName);
    const discriminator = value.object.get("kind") orelse value.object.get("type") orelse return capi.mapError(error.MissingIndexType);
    if (discriminator != .string) return capi.mapError(error.InvalidIndexType);
    const replacement = value.object.get("replaces");
    const wait = value.object.get("wait");
    if (wait) |request| {
        if (request != .object) return capi.mapError(error.InvalidArgument);
        const timeout = request.object.get("timeout_ms") orelse return capi.mapError(error.InvalidArgument);
        if (timeout != .integer or timeout.integer < 0) return capi.mapError(error.InvalidArgument);
    }
    var index_value = value;
    _ = index_value.object.swapRemove("wait");
    _ = index_value.object.swapRemove("replaces");
    const config_value = index_value.object.get("config_json");
    const normalized_config = if (config_value) |config| switch (config) {
        .string => config.string,
        .object => std.json.Stringify.valueAlloc(a, config, .{}) catch |err| return capi.mapError(err),
        else => return capi.mapError(error.InvalidIndexConfig),
    } else std.json.Stringify.valueAlloc(a, index_value, .{}) catch |err| return capi.mapError(err);
    const policy = @import("../api/coverage_policy.zig");
    const recipe = if (config_value) |config| switch (config) {
        .string => std.json.parseFromSliceLeaky(std.json.Value, a, config.string, .{}) catch |err| return capi.mapError(err),
        .object => config,
        else => unreachable, // rejected while normalizing above
    } else index_value;
    policy.validateIndexRecipeFields(recipe) catch |err| return capi.mapErrorContext(error.InvalidArgument, policy.recipeFieldErrorMessage(err).?);
    const kind: db_mod.types.IndexKind = if (std.mem.eql(u8, discriminator.string, "embeddings")) blk: {
        const config = recipe;
        if (config != .object) return capi.mapError(error.InvalidIndexConfig);
        if (config.object.get("sparse")) |sparse| {
            if (sparse != .bool) return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": sparse must be a JSON boolean");
            if (sparse.bool) break :blk .sparse_vector;
        }
        break :blk .dense_vector;
    } else std.meta.stringToEnum(db_mod.types.IndexKind, discriminator.string) orelse return capi.mapError(error.InvalidIndexType);
    const inline_resolvers = if (kind == .graph) parseLiteIndexResolvers(a, recipe) catch |err| return capi.mapError(err) else &.{};
    // Validate command targets before registering any inline producers/resolvers.
    if (replacement) |old| {
        if (old != .string or old.string.len == 0 or std.mem.eql(u8, old.string, name.string))
            return capi.mapErrorContext(error.InvalidArgument, "replaces must name a different graph index");
        if (kind != .graph) return capi.mapErrorContext(error.InvalidArgument, "atomic replacement requires graph indexes");
        if (handle.database().core.index_manager.get(old.string)) |previous| {
            if (previous.kind != .graph) return capi.mapErrorContext(error.InvalidArgument, "atomic replacement requires graph indexes");
        }
    }
    const parsed = .{ .value = .{ .name = name.string, .config_json = normalized_config } };
    // A native Lite handle also accepts the server's nested "enrichments"
    // shape on this index's own config (see `registerLiteIndexEnrichments`),
    // registering every declared producer before the index below is admitted
    // so an artifact-sourced `sources`/`embedding_name` reference already
    // resolves. The server's atomic table-create request has no such
    // pre-admission catalog mutation, so this call carries its own undo: a
    // rejected admission (IndexAlreadyExists, invalid config) or a partial
    // enrichment/resolver registration restores the pre-call enrichment
    // catalog instead of leaving durably changed producers behind a caller
    // who was told the AddIndex failed.
    {
        const jobs = handle.database().graphReplacementStatusAlloc(handle.alloc) catch |err| return capi.mapError(err);
        defer jobs.deinit();
        for (jobs.value) |job| {
            if (!std.mem.eql(u8, job.name, parsed.value.name)) continue;
            const cfg = job.config orelse return capi.mapError(error.InvalidIndexConfig);
            const same = cfg.kind == kind and (@import("../storage/db/enrichment/config_validation.zig").producerJsonValuesEqual(handle.alloc, cfg.config_json, parsed.value.config_json) catch |err| return capi.mapError(err));
            if (!same or (replacement != null and !std.mem.eql(u8, replacement.?.string, job.old)))
                return capi.mapErrorContext(error.IndexReplacementConfigurationMismatch, "index name is reserved by a different pending replacement; cancel_replacement before changing it");
            if (job.phase == .failed)
                return capi.mapErrorContext(error.IndexReplacementFailed, "replacement failed; inspect pending_work_stats and cancel_replacement before retrying");
            generation.* = job.generation;
            return .ok;
        }
    }
    // Ordinary indexes never mutate either inline catalog. Avoid copying
    // all existing producers and resolvers for that common case.
    const inline_enrichments = handle.lite_profile == .native and recipe == .object and recipe.object.contains("enrichments");
    var rollback: ?LiteCatalogRollback = null;
    defer if (rollback) |*undo| undo.deinit();
    if (inline_enrichments or inline_resolvers.len != 0) {
        rollback = LiteCatalogRollback.init(handle) catch |err| return capi.mapError(err);
        if (inline_enrichments) registerParsedLiteIndexEnrichments(handle, recipe, &rollback.?) catch |err| {
            rollback.?.restore();
            return capi.mapError(err);
        };
    }
    // Only a native Lite handle calls `db.addIndex` directly with a raw
    // public-shaped dense/sparse config; the server always translates first
    // (see `litePhysicalIndexConfigJson`). Every other handle keeps calling
    // `db.addIndex` with exactly the config it was given, unchanged.
    const connections = inferenceConnections(handle);
    const translate = (kind == .dense_vector or kind == .sparse_vector) and
        (handle.lite_profile == .native or connections != null);
    const stored_config_json = if (translate)
        litePhysicalIndexConfigJson(handle.alloc, kind, parsed.value.name, parsed.value.config_json, .{
            .antfly_provider = handle.liteAntflyProvider(),
            .inference_connections = connections,
            .io = if (connections != null) handle.database().backend_runtime.io() else null,
            .source_table = handle.selected_table_name orelse "default",
            .enable_index_attribution = connections != null,
        }) catch |err| {
            if (rollback) |*undo| undo.restore();
            return capi.mapError(err);
        }
    else
        parsed.value.config_json;
    defer if (translate) handle.alloc.free(@constCast(stored_config_json));
    // Embedded clients replay inline configs on every open. Admit an identical
    // existing index idempotently, while retaining duplicate-config conflicts.
    var existing_index = false;
    {
        const installed = handle.database().listIndexes(handle.alloc) catch |err| {
            if (rollback) |*undo| undo.restore();
            return capi.mapError(err);
        };
        defer db_mod.types.freeIndexConfigs(handle.alloc, installed);
        for (installed) |cfg| {
            if (!std.mem.eql(u8, cfg.name, parsed.value.name)) continue;
            const same = cfg.kind == kind and (@import("../storage/db/enrichment/config_validation.zig").producerJsonValuesEqual(handle.alloc, cfg.config_json, stored_config_json) catch |err| {
                if (rollback) |*undo| undo.restore();
                return capi.mapError(err);
            });
            if (!same) {
                if (rollback) |*undo| undo.restore();
                return capi.mapErrorContext(error.InvalidArgument, "index already exists with a different configuration");
            }
            existing_index = true;
            generation.* = cfg.coverage_generation;
        }
    }
    // Reactivate inline identities before graph construction reads retained
    // resolution artifacts. Otherwise a new generation can be built while its
    // resolver is retired, then skip already-current resolutions on replay.
    // The undo buffer restores both active and retired state on failed admission.
    const shadow_replacement = !existing_index and replacement != null and handle.database().core.index_manager.get(replacement.?.string) != null;
    if (inline_resolvers.len != 0 and !shadow_replacement) {
        registerParsedLiteIndexResolvers(handle, inline_resolvers, &rollback.?) catch |err| {
            rollback.?.restore();
            if (err == error.ResolverMergeNamespaceChange)
                return capi.mapErrorContext(err, "changing a resolver table, key_template, or fenced inline aliases requires explicitly resetting or migrating its durable namespace");
            return capi.mapError(err);
        };
    }
    const index_cfg: db_mod.types.IndexConfig = .{ .name = parsed.value.name, .kind = kind, .config_json = stored_config_json };
    if (!existing_index) {
        if (replacement != null and handle.database().core.index_manager.get(replacement.?.string) != null) {
            generation.* = handle.database().replaceGraphIndex(replacement.?.string, index_cfg) catch |err| {
                if (rollback) |*undo| undo.restore();
                return capi.mapError(err);
            };
        } else {
            handle.database().addIndex(index_cfg) catch |err| {
                if (rollback) |*undo| undo.restore();
                return capi.mapError(err);
            };
            generation.* = handle.database().indexGeneration(index_cfg.name) orelse return capi.mapError(error.Cancelled);
        }
    }
    if (existing_index and replacement != null) {
        if (handle.database().core.index_manager.get(replacement.?.string) != null) {
            _ = handle.database().deleteIndex(replacement.?.string) catch |err| {
                // A pre-publication failure must undo inline config changes.
                // After publication the index is gone and its new identity state
                // must remain consistent with the committed catalog.
                if (rollback) |*undo| {
                    if (handle.database().core.index_manager.get(replacement.?.string) != null) undo.restore();
                }
                return capi.mapError(err);
            };
        }
    }
    refreshLiteManagedEmbeddingRuntime(handle) catch |err| return capi.mapError(err);
    @import("tables.zig").noteReaderVersion(handle) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_cancel_replacement(
    handle_ptr: ?*anyopaque,
    name: capi.Slice,
    out_deleted: ?*bool,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_cancel_replacement), .{ .name = "antfly_db_cancel_replacement" }), .{ handle_ptr, name, out_deleted });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const out = out_deleted orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = false;
    const handle = guard.handle;
    out.* = handle.database().*.cancelReplacement(name.bytes()) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_delete_index(
    handle_ptr: ?*anyopaque,
    name: capi.Slice,
    out_deleted: ?*bool,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_delete_index), .{ .name = "antfly_db_delete_index" }), .{ handle_ptr, name, out_deleted });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const out = out_deleted orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = false;
    const handle = guard.handle;
    out.* = handle.database().*.deleteIndex(name.bytes()) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_add_enrichment_json(
    handle_ptr: ?*anyopaque,
    config_json: capi.Slice,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_add_enrichment_json), .{ .name = "antfly_db_add_enrichment_json" }), .{ handle_ptr, config_json });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const policy = @import("../api/coverage_policy.zig");
    var parsed = std.json.parseFromSlice(std.json.Value, handle.alloc, config_json.bytes(), .{}) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();
    policy.validateRecipeFields(parsed.value) catch |err| return capi.mapErrorContext(error.InvalidArgument, policy.recipeFieldErrorMessage(err).?);
    const context_dependencies = @import("context_dependencies.zig");
    var config = indexes_api.parseArtifactEnrichmentWithResolver(handle.alloc, parsed.value, null, context_dependencies.resolver(handle)) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer config.deinit(handle.alloc);
    context_dependencies.rejectCrossTableCycles(handle, &.{config}) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    addLiteEnrichment(handle, config) catch |err| return capi.mapError(err);
    return .ok;
}

fn restoreContextTopology(handle: *Handle) void {
    @import("context_dependencies.zig").sync(handle) catch |err| {
        std.log.warn("lite enrichment rollback failed to restore context topology: {s}", .{@errorName(err)});
    };
}

fn addLiteEnrichment(handle: *Handle, config: db_mod.types.EnrichmentConfig) !void {
    const db = handle.database();
    const has_context = config.context_sources_json.len != 0;
    try db.addEnrichment(config);
    errdefer {
        _ = db.deleteEnrichment(config.kind, config.name) catch |err| {
            std.log.warn("lite enrichment rollback failed to remove {s}: {s}", .{ config.name, @errorName(err) });
        };
        if (has_context) restoreContextTopology(handle);
    }
    if (has_context) try @import("context_dependencies.zig").sync(handle);
    try refreshLiteManagedEmbeddingRuntime(handle);
}

pub fn antfly_db_delete_enrichment(
    handle_ptr: ?*anyopaque,
    kind_slice: capi.Slice,
    name: capi.Slice,
    out_deleted: ?*bool,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_delete_enrichment), .{ .name = "antfly_db_delete_enrichment" }), .{ handle_ptr, kind_slice, name, out_deleted });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const out = out_deleted orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": output pointer must not be null");
    out.* = false;
    const kind = parseEnrichmentKind(kind_slice.bytes()) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": unknown enrichment kind");
    out.* = deleteLiteEnrichment(guard.handle, kind, name.bytes()) catch |err| return capi.mapError(err);
    return .ok;
}

fn deleteLiteEnrichment(handle: *Handle, kind: db_mod.types.EnrichmentKind, name: []const u8) !bool {
    const db = handle.database();
    if (kind != .asset or !db.core.index_manager.hasAssetContextSources()) return db.deleteEnrichment(kind, name);
    var prior = (try db.getEnrichment(handle.alloc, kind, name)) orelse return false;
    defer prior.deinit(handle.alloc);
    if (!try db.deleteEnrichment(kind, name)) return false;
    if (prior.context_sources_json.len == 0) return true;
    errdefer {
        _ = db.upsertEnrichment(prior) catch |err| {
            std.log.warn("lite enrichment rollback failed to restore {s}: {s}", .{ name, @errorName(err) });
        };
        restoreContextTopology(handle);
    }
    try @import("context_dependencies.zig").sync(handle);
    return true;
}

pub fn antfly_db_get_edges_json(
    handle_ptr: ?*anyopaque,
    index_name: capi.Slice,
    key: capi.Slice,
    edge_type: capi.Slice,
    direction: u8,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_edges_json), .{ .name = "antfly_db_get_edges_json" }), .{ handle_ptr, index_name, key, edge_type, direction, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const dir: db_mod.types.GraphEdgeDirection = switch (direction) {
        0 => .out,
        1 => .in,
        2 => .both,
        else => return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": graph direction must be 0 (out), 1 (in), or 2 (both)"),
    };
    const edges = handle.database().*.getEdges(handle.alloc, index_name.bytes(), key.bytes(), edge_type.bytes(), dir) catch |err| return capi.mapError(err);
    defer graphFreeEdges(handle.alloc, edges);
    var payload = handle.alloc.alloc(JsonEdge, edges.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var count: usize = 0;
    defer {
        for (payload[0..count]) |*item| item.deinit(handle.alloc);
        if (payload.len > 0) handle.alloc.free(payload);
    }
    for (edges, 0..) |edge, i| {
        payload[i] = JsonEdge.init(handle.alloc, edge) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        count += 1;
    }
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_traverse_edges_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_traverse_edges_json), .{ .name = "antfly_db_traverse_edges_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const Request = struct {
        index_name: []const u8,
        start_key_b64: []const u8,
        edge_types: []const []const u8 = &.{},
        edge_filter: ?std.json.Value = null,
        direction: u8 = 0,
        max_depth: u32 = 3,
        min_weight: f64 = 0.0,
        max_weight: f64 = 0.0,
        max_results: u32 = 100,
        deduplicate_nodes: bool = true,
        include_paths: bool = false,
    };
    var parsed = record_reader.parseFromSlice(Request, handle.alloc, request_json.bytes(), .{ .parse_numbers = false }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();
    const edge_filter = parseEmbeddedRelationshipFilter(handle.alloc, parsed.value.edge_filter) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer edge_filter.deinit(handle.alloc);
    const start_key = decodeBase64Alloc(handle.alloc, parsed.value.start_key_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(start_key);
    const direction: db_mod.types.GraphEdgeDirection = switch (parsed.value.direction) {
        0 => .out,
        1 => .in,
        2 => .both,
        else => return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": graph direction must be 0 (out), 1 (in), or 2 (both)"),
    };
    const results = handle.database().*.traverseEdges(handle.alloc, parsed.value.index_name, start_key, .{
        .edge_types = parsed.value.edge_types,
        .edge_filter = edge_filter,
        .direction = direction,
        .max_depth = parsed.value.max_depth,
        .min_weight = legacyGraphWeightBound(parsed.value.min_weight),
        .max_weight = legacyGraphWeightBound(parsed.value.max_weight),
        .max_results = parsed.value.max_results,
        .deduplicate = parsed.value.deduplicate_nodes,
        .include_paths = parsed.value.include_paths,
    }) catch |err| return capi.mapError(err);
    defer traversalFreeResults(handle.alloc, results);
    var payload = handle.alloc.alloc(JsonTraversalResult, results.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var count: usize = 0;
    defer {
        for (payload[0..count]) |*item| item.deinit(handle.alloc);
        if (payload.len > 0) handle.alloc.free(payload);
    }
    for (results, 0..) |item, i| {
        payload[i] = JsonTraversalResult.init(handle.alloc, item) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        count += 1;
    }
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_get_neighbors_json(
    handle_ptr: ?*anyopaque,
    index_name: capi.Slice,
    key: capi.Slice,
    edge_type: capi.Slice,
    direction: u8,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_neighbors_json), .{ .name = "antfly_db_get_neighbors_json" }), .{ handle_ptr, index_name, key, edge_type, direction, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const dir: db_mod.types.GraphEdgeDirection = switch (direction) {
        0 => .out,
        1 => .in,
        2 => .both,
        else => return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": graph direction must be 0 (out), 1 (in), or 2 (both)"),
    };
    const results = handle.database().*.getNeighbors(handle.alloc, index_name.bytes(), key.bytes(), edge_type.bytes(), dir) catch |err| return capi.mapError(err);
    defer traversalFreeResults(handle.alloc, results);
    var payload = handle.alloc.alloc(JsonTraversalResult, results.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var count: usize = 0;
    defer {
        for (payload[0..count]) |*item| item.deinit(handle.alloc);
        if (payload.len > 0) handle.alloc.free(payload);
    }
    for (results, 0..) |item, i| {
        payload[i] = JsonTraversalResult.init(handle.alloc, item) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        count += 1;
    }
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_find_shortest_path_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_find_shortest_path_json), .{ .name = "antfly_db_find_shortest_path_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const Request = struct {
        index_name: []const u8,
        source_b64: []const u8,
        target_b64: []const u8,
        edge_types: []const []const u8 = &.{},
        edge_filter: ?std.json.Value = null,
        direction: u8 = 0,
        weight_mode: []const u8 = "min_hops",
        max_depth: u32 = 50,
        min_weight: f64 = 0.0,
        max_weight: f64 = 0.0,
    };
    var parsed = record_reader.parseFromSlice(Request, handle.alloc, request_json.bytes(), .{ .parse_numbers = false }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();
    const edge_filter = parseEmbeddedRelationshipFilter(handle.alloc, parsed.value.edge_filter) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer edge_filter.deinit(handle.alloc);
    const source = decodeBase64Alloc(handle.alloc, parsed.value.source_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(source);
    const target = decodeBase64Alloc(handle.alloc, parsed.value.target_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(target);
    const direction: db_mod.types.GraphEdgeDirection = switch (parsed.value.direction) {
        0 => .out,
        1 => .in,
        2 => .both,
        else => return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": graph direction must be 0 (out), 1 (in), or 2 (both)"),
    };
    const weight_mode: db_mod.types.GraphPathWeightMode = if (std.mem.eql(u8, parsed.value.weight_mode, "min_weight"))
        .min_weight
    else if (std.mem.eql(u8, parsed.value.weight_mode, "max_weight"))
        .max_weight
    else
        .min_hops;
    const maybe_path = handle.database().*.findShortestPathWithOptions(handle.alloc, parsed.value.index_name, source, target, .{
        .edge_types = parsed.value.edge_types,
        .edge_filter = edge_filter,
        .direction = direction,
        .weight_mode = weight_mode,
        .max_depth = parsed.value.max_depth,
        .min_weight = legacyGraphWeightBound(parsed.value.min_weight),
        .max_weight = legacyGraphWeightBound(parsed.value.max_weight),
    }) catch |err| return capi.mapError(err);
    if (maybe_path == null) return capi.mapError(error.NotFound);
    defer paths_mod.freePath(handle.alloc, maybe_path.?);
    var payload = JsonPath.init(handle.alloc, maybe_path.?) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer payload.deinit(handle.alloc);
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_find_k_shortest_paths_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_find_k_shortest_paths_json), .{ .name = "antfly_db_find_k_shortest_paths_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const Request = struct {
        index_name: []const u8,
        source_b64: []const u8,
        target_b64: []const u8,
        edge_types: []const []const u8 = &.{},
        edge_filter: ?std.json.Value = null,
        direction: u8 = 0,
        weight_mode: []const u8 = "min_hops",
        max_depth: u32 = 50,
        min_weight: f64 = 0.0,
        max_weight: f64 = 0.0,
        k: u32 = 1,
    };
    var parsed = record_reader.parseFromSlice(Request, handle.alloc, request_json.bytes(), .{ .parse_numbers = false }) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();
    const edge_filter = parseEmbeddedRelationshipFilter(handle.alloc, parsed.value.edge_filter) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer edge_filter.deinit(handle.alloc);
    const source = decodeBase64Alloc(handle.alloc, parsed.value.source_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(source);
    const target = decodeBase64Alloc(handle.alloc, parsed.value.target_b64) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(target);
    const direction: db_mod.types.GraphEdgeDirection = switch (parsed.value.direction) {
        0 => .out,
        1 => .in,
        2 => .both,
        else => return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": graph direction must be 0 (out), 1 (in), or 2 (both)"),
    };
    const weight_mode: db_mod.types.GraphPathWeightMode = if (std.mem.eql(u8, parsed.value.weight_mode, "min_weight"))
        .min_weight
    else if (std.mem.eql(u8, parsed.value.weight_mode, "max_weight"))
        .max_weight
    else
        .min_hops;
    const paths = handle.database().*.findKShortestPathsWithOptions(handle.alloc, parsed.value.index_name, source, target, parsed.value.k, .{
        .edge_types = parsed.value.edge_types,
        .edge_filter = edge_filter,
        .direction = direction,
        .weight_mode = weight_mode,
        .max_depth = parsed.value.max_depth,
        .min_weight = legacyGraphWeightBound(parsed.value.min_weight),
        .max_weight = legacyGraphWeightBound(parsed.value.max_weight),
    }) catch |err| return capi.mapError(err);
    defer paths_mod.freePaths(handle.alloc, paths);
    var payload = handle.alloc.alloc(JsonPath, paths.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var count: usize = 0;
    defer {
        for (payload[0..count]) |*item| item.deinit(handle.alloc);
        if (payload.len > 0) handle.alloc.free(payload);
    }
    for (paths, 0..) |path, i| {
        payload[i] = JsonPath.init(handle.alloc, path) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        count += 1;
    }
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_match_pattern_json(
    handle_ptr: ?*anyopaque,
    request_json: capi.Slice,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_match_pattern_json), .{ .name = "antfly_db_match_pattern_json" }), .{ handle_ptr, request_json, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const JsonPatternNodeFilter = struct {
        filter_prefix: []const u8 = "",
        query_json: []const u8 = "",
    };
    const JsonPatternEdgeStep = struct {
        direction: u8 = 0,
        min_hops: u32 = 1,
        max_hops: u32 = 1,
        min_weight: f64 = 0.0,
        max_weight: f64 = 0.0,
        types: []const []const u8 = &.{},
    };
    const JsonPatternStep = struct {
        alias: []const u8 = "",
        edge: JsonPatternEdgeStep = .{},
        node_filter: JsonPatternNodeFilter = .{},
    };
    const Request = struct {
        index_name: []const u8,
        start_nodes_b64: []const []const u8,
        pattern: []const JsonPatternStep,
        max_results: u32 = 100,
        return_aliases: []const []const u8 = &.{},
    };

    var parsed = record_reader.parseFromSlice(Request, handle.alloc, request_json.bytes(), .{}) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer parsed.deinit();

    var start_nodes = handle.alloc.alloc([]const u8, parsed.value.start_nodes_b64.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer {
        for (start_nodes) |entry| handle.alloc.free(entry);
        if (start_nodes.len > 0) handle.alloc.free(start_nodes);
    }
    var start_count: usize = 0;
    errdefer {
        for (start_nodes[0..start_count]) |entry| handle.alloc.free(entry);
    }
    for (parsed.value.start_nodes_b64, 0..) |item, i| {
        start_nodes[i] = decodeBase64Alloc(handle.alloc, item) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        start_count += 1;
    }

    var pattern = handle.alloc.alloc(graph_pattern_mod.PatternStep, parsed.value.pattern.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    defer handle.alloc.free(pattern);
    for (parsed.value.pattern, 0..) |step, i| {
        const direction: db_mod.types.GraphEdgeDirection = switch (step.edge.direction) {
            0 => .out,
            1 => .in,
            2 => .both,
            else => return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": graph direction must be 0 (out), 1 (in), or 2 (both)"),
        };
        pattern[i] = .{
            .alias = step.alias,
            .edge = .{
                .direction = direction,
                .min_hops = step.edge.min_hops,
                .max_hops = step.edge.max_hops,
                .min_weight = legacyGraphWeightBound(step.edge.min_weight),
                .max_weight = legacyGraphWeightBound(step.edge.max_weight),
                .types = step.edge.types,
            },
            .node_filter = .{
                .filter_prefix = step.node_filter.filter_prefix,
                .filter_query_json = if (step.node_filter.query_json.len == 0) null else step.node_filter.query_json,
            },
        };
    }

    const matches = handle.database().*.matchPattern(handle.alloc, parsed.value.index_name, start_nodes, pattern, parsed.value.max_results, parsed.value.return_aliases) catch |err| return capi.mapError(err);
    defer graph_pattern_mod.freeMatches(handle.alloc, matches);

    var payload = handle.alloc.alloc(JsonPatternMatch, matches.len) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    var count: usize = 0;
    defer {
        for (payload[0..count]) |*item| item.deinit(handle.alloc);
        if (payload.len > 0) handle.alloc.free(payload);
    }
    for (matches, 0..) |match, i| {
        payload[i] = JsonPatternMatch.init(handle.alloc, match) catch |err| return capi.mapErrorContext(err, @src().fn_name);
        count += 1;
    }
    out_buf.* = stringifyJson(payload) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_create_shadow_index_manager(
    handle_ptr: ?*anyopaque,
    split_key: capi.Slice,
    original_range_end: capi.Slice,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_create_shadow_index_manager), .{ .name = "antfly_db_create_shadow_index_manager" }), .{ handle_ptr, split_key, original_range_end });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.createShadowIndexManager(split_key.bytes(), original_range_end.bytes()) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_close_shadow_index_manager(handle_ptr: ?*anyopaque) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_close_shadow_index_manager), .{ .name = "antfly_db_close_shadow_index_manager" }), .{handle_ptr});
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .exclusive) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.closeShadowIndexManager() catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_get_shadow_index_dir(
    handle_ptr: ?*anyopaque,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_get_shadow_index_dir), .{ .name = "antfly_db_get_shadow_index_dir" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const dir = handle.database().*.getShadowIndexDir();
    if (dir.len == 0) return capi.mapError(error.NotFound);
    out_buf.* = dupBytes(dir) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_find_median_key(
    handle_ptr: ?*anyopaque,
    out_buf: *capi.Buffer,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_find_median_key), .{ .name = "antfly_db_find_median_key" }), .{ handle_ptr, out_buf });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .read) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    const key = handle.database().*.findMedianKey(handle.alloc) catch |err| return capi.mapError(err);
    defer handle.alloc.free(key);
    out_buf.* = dupBytes(key) catch |err| return capi.mapErrorContext(err, @src().fn_name);
    return .ok;
}

pub fn antfly_db_split(
    handle_ptr: ?*anyopaque,
    curr_start: capi.Slice,
    curr_end: capi.Slice,
    split_key: capi.Slice,
    dest_dir1: capi.Slice,
    dest_dir2: capi.Slice,
    prepare_only: bool,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_split), .{ .name = "antfly_db_split" }), .{ handle_ptr, curr_start, curr_end, split_key, dest_dir1, dest_dir2, prepare_only });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.split(
        .{
            .start = curr_start.bytes(),
            .end = curr_end.bytes(),
        },
        split_key.bytes(),
        dest_dir1.bytes(),
        dest_dir2.bytes(),
        prepare_only,
    ) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_finalize_split(
    handle_ptr: ?*anyopaque,
    new_start: capi.Slice,
    new_end: capi.Slice,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_finalize_split), .{ .name = "antfly_db_finalize_split" }), .{ handle_ptr, new_start, new_end });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .catalog) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    handle.database().*.finalizeSplit(.{
        .start = new_start.bytes(),
        .end = new_end.bytes(),
    }) catch |err| return capi.mapError(err);
    return .ok;
}

pub fn antfly_db_snapshot(
    handle_ptr: ?*anyopaque,
    id: capi.Slice,
    out_size: *u64,
) callconv(.c) capi.ErrorCode {
    if (comptime @import("../storage/engine_selection.zig").enabled)
        return @call(.auto, @extern(*const @TypeOf(antfly_db_snapshot), .{ .name = "antfly_db_snapshot" }), .{ handle_ptr, id, out_size });
    capi.clearLastError();
    const guard = enterHandle(handle_ptr, .write) orelse return capi.mapErrorContext(error.InvalidArgument, @src().fn_name ++ ": invalid or closed database handle");
    if (guard.entry_error) |code| {
        guard.leave();
        return capi.ensureError(code, @src().fn_name);
    }
    defer guard.leave();
    const handle = guard.handle;
    out_size.* = handle.database().*.snapshot(id.bytes()) catch |err| return capi.mapError(err);
    return .ok;
}

comptime {
    _ = @import("inference.zig");
}

// Resolves a caller's handle id without entering it. Exports go through
// `enterHandle` instead; this is for close and for internal callers (the
// storage-owner ABI, tests) that do not race close.
comptime {
    if (!@import("../storage/engine_selection.zig").enabled) {
        @export(&antflyDbExtractEnrichmentsJson, .{
            .name = "antfly_db_extract_enrichments_json",
            .linkage = .strong,
        });
        @export(&antflyDbComputeEnrichmentsJson, .{
            .name = "antfly_db_compute_enrichments_json",
            .linkage = .strong,
        });
    }
}

pub const antfly_sources = @import("../source_owner_storage.zig");

test "capi search json returns stamped identity generation after bounded selected replay" {
    const a = std.testing.allocator;
    var tmp = try TestDirectory.init("capi-stamped-replay");
    defer tmp.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, tmp.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/replay.aflite", .{tmp.path()}, 0);
    defer a.free(path);
    // A hosted owner never starts resident workers. Any progress here must
    // come from the selected barrier under the foreground writer lease.
    const wrapper = try openLiteHandleAlloc(path, .{ .profile = .hosted, .no_sync = true }, true);
    const id = try publishHandle(wrapper);
    defer antfly_db_close(id);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(
        \\{"name":"dv_v1","kind":"dense_vector","config_json":"{\"field\":\"embedding\",\"dims\":2,\"metric\":\"l2_squared\",\"external\":true}"}
    )));
    var batch: capi.Buffer = .{};
    defer antfly_buffer_free(&batch);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(id, .fromSlice(
        \\{"sync_level":"write","inserts":{"doc:a":{"title":"alpha","_embeddings":{"dv_v1":[1,0]}}}}
    ), &batch));

    const query =
        \\{"mode":"dense","index_name":"dv_v1","vector":[1,0],"k":1,"include_stored":false
    ;
    var out: capi.Buffer = .{};
    defer antfly_buffer_free(&out);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_search_json(id, .fromSlice(query ++ ",\"identity_read_generation\":0}"), &out));
    try std.testing.expect(std.mem.indexOf(u8, std.mem.span(antfly_last_error_detail()), "IdentityReadGenerationChanged") != null);
    try std.testing.expect(out.ptr == null);
    {
        const readonly = try openLiteHandleAlloc(path, .{ .profile = .hosted, .no_sync = true, .open_mode = .query_readonly }, false);
        const reader = try publishHandle(readonly);
        defer antfly_db_close(reader);
        try std.testing.expectEqual(capi.ErrorCode.busy, antfly_db_search_json(reader, .fromSlice(query ++ "}"), &out));
        try std.testing.expect(std.mem.indexOf(u8, std.mem.span(antfly_last_error_detail()), "IndexRebuilding") != null);
        try std.testing.expect(out.ptr == null);
    }
    {
        var guard = enterHandle(id, .read) orelse return error.InvalidHandle;
        defer guard.leave();
        try std.testing.expect(guard.entry_error == null);
        guard.admission_budget_ns = 0;
        try std.testing.expectEqual(@as(?capi.ErrorCode, .busy), guard.prepareStampedIndexRead(id, "dv_v1", null));
        const db = guard.handle.database();
        try std.testing.expectEqual(@as(?u64, 0), db.executor.appliedSequence("dv_v1"));
        try std.testing.expectEqual(@as(?u64, 0), db.executor.appliedSequence(tables_api.default_full_text_index_name));
    }

    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_search_json(id, .fromSlice(query ++ "}"), &out));
    const response = try std.json.parseFromSlice(std.json.Value, a, out.ptr.?[0..out.len], .{});
    defer response.deinit();
    const hits = response.value.object.get("hits").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), hits.len);
    const guard = enterHandle(id, .read) orelse return error.InvalidHandle;
    defer guard.leave();
    try std.testing.expect(guard.entry_error == null);
    const db = guard.handle.database();
    const target = db.core.nextDerivedSequence();
    try std.testing.expect(target != 0);
    try std.testing.expectEqual(@as(i64, @intCast(target)), response.value.object.get("identity_read_generation").?.integer);
    try std.testing.expectEqual(@as(?u64, target), db.executor.appliedSequence("dv_v1"));
    try std.testing.expectEqual(@as(?u64, 0), db.executor.appliedSequence(tables_api.default_full_text_index_name));
}

test "capi search json returns stamped identity generation and complete aggregates on Lite" {
    const a = std.testing.allocator;
    var tmp = try TestDirectory.init("capi-aggregation");
    defer tmp.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, tmp.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/statement.aflite", .{tmp.path()}, 0);
    defer a.free(path);
    const options: capi.OpenOptions = .{ .storage_kind = capi.storage_kind_lite, .flags = capi.open_flag_no_sync };
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &handle));
    defer antfly_db_close(handle);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_set_schema_json(handle, .fromSlice(
        \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
    )));
    var batch_out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle, .fromSlice(
        \\{"inserts":{"a":{"body":"archive","n":2},"b":{"body":"archive","n":3},"c":{"body":"other","n":100}},"sync_level":"write"}
    ), &batch_out));
    defer freeRawBuffer(batch_out.ptr, batch_out.len);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle));

    inline for (.{ "", "\"consistency\":{\"mode\":\"published\"}," }) |prefix| {
        const request = "{" ++ prefix ++
            \\"full_text_search":{"match":{"field":"body","text":"archive"}},"limit":1,"aggregations":{"total":{"type":"sum","field":"n"}}}
        ;
        var out: capi.Buffer = .{};
        const code = antfly_db_search_json(handle, .fromSlice(request), &out);
        if (code != .ok) std.debug.print("Lite ranked search failed {s}\n", .{std.mem.span(antfly_last_error_detail())});
        try std.testing.expectEqual(capi.ErrorCode.ok, code);
        defer freeRawBuffer(out.ptr, out.len);
        const parsed = try std.json.parseFromSlice(std.json.Value, a, out.ptr.?[0..out.len], .{});
        defer parsed.deinit();
        const response = parsed.value.object.get("responses").?.array.items[0].object;
        const revision = response.get("consistency").?.object.get("read_revision").?.integer;
        try std.testing.expectEqual(revision, response.get("freshness").?.object.get("target_revision").?.integer);
        try std.testing.expect(response.get("freshness").?.object.get("caught_up").?.bool);
        try std.testing.expectEqual(@as(usize, 1), response.get("hits").?.object.get("hits").?.array.items.len);
        const value = response.get("aggregations").?.object.get("total").?.object.get("value").?;
        try std.testing.expectEqual(@as(f64, 5), switch (value) {
            .float => value.float,
            .integer => @as(f64, @floatFromInt(value.integer)),
            else => return error.InvalidAggregationValue,
        });
    }

    // Hold one local handle through replay lag, so the C entry point
    // cannot reopen the file and catch up before the assertion.
    const guard = enterHandle(handle, .exclusive) orelse return error.InvalidHandle;
    defer guard.leave();
    const db = guard.handle.database();
    try std.testing.expect(try db.executor.pauseWorker("full_text_index_v0"));
    defer db.executor.resumeWorker("full_text_index_v0");
    try db.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"archive\",\"n\":88}" }}, .sync_level = .write });
    const request =
        \\{"full_text_search":{"match":{"field":"body","text":"archive"}},"limit":1,"aggregations":{"total":{"type":"sum","field":"n"}}}
    ;
    var out: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, searchPublicQueryJson(guard.handle, "docs", .fromSlice(request), &out));
    defer freeRawBuffer(out.ptr, out.len);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, out.ptr.?[0..out.len], .{});
    defer parsed.deinit();
    const response = parsed.value.object.get("responses").?.array.items[0].object;
    try std.testing.expect(!response.get("freshness").?.object.get("caught_up").?.bool);
    const value = response.get("aggregations").?.object.get("total").?.object.get("value").?;
    try std.testing.expectEqual(@as(f64, 5), switch (value) {
        .float => value.float,
        .integer => @as(f64, @floatFromInt(value.integer)),
        else => return error.InvalidAggregationValue,
    });
}

test "issue1015 concurrent Lite handles sustain primary writes and full-text catch-up" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("issue1015-many-lite-handles");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const Worker = struct {
        path: [:0]u8,
        ordinal: usize,
        start: *std.atomic.Value(bool),
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            self.exercise() catch |err| {
                self.failure = err;
            };
        }
        fn exercise(self: *@This()) !void {
            var handle: ?*anyopaque = null;
            // Exercise all 32 connections and 6,400 writes without paying for
            // a power-loss barrier on every functional progress assertion.
            const options: capi.OpenOptions = .{ .storage_kind = capi.storage_kind_lite, .flags = capi.open_flag_no_sync };
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(self.path, &options, &handle));
            defer antfly_db_close(handle);
            for (0..200) |i| {
                var request_buffer: [256]u8 = undefined;
                const request = try std.fmt.bufPrint(&request_buffer, "{{\"inserts\":{{\"k:{d}:{d}\":{{\"search_text\":\"raft snapshot number {d}\"}}}},\"sync_level\":\"write\"}}", .{ self.ordinal, i, i });
                var output: capi.Buffer = .{};
                defer antfly_buffer_free(&output);
                const write_code = antfly_db_batch_json(handle, .{ .ptr = request.ptr, .len = request.len }, &output);
                if (write_code != .ok) std.debug.print("issue1015 worker {d} write {d} failed: {s}\n", .{ self.ordinal, i, std.mem.span(antfly_last_error_detail()) });
                try std.testing.expectEqual(capi.ErrorCode.ok, write_code);
                if (i % 50 == 0) {
                    const query = "{\"full_text_search\":{\"match\":{\"field\":\"search_text\",\"text\":\"raft\"}},\"limit\":5}";
                    var hits: capi.Buffer = .{};
                    defer antfly_buffer_free(&hits);
                    const search_code = antfly_db_search_json(handle, .{ .ptr = query.ptr, .len = query.len }, &hits);
                    if (search_code != .ok) std.debug.print("issue1015 worker {d} search {d} failed: {s}\n", .{ self.ordinal, i, std.mem.span(antfly_last_error_detail()) });
                    try std.testing.expectEqual(capi.ErrorCode.ok, search_code);
                }
            }
            // Primary availability alone is insufficient: every secondary must
            // catch up too, so degradation cannot hide a dead derived worker.
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle));
        }
    };
    var start = std.atomic.Value(bool).init(false);
    var workers: [32]Worker = undefined;
    var threads: [32]std.Thread = undefined;
    var spawned: usize = 0;
    defer {
        start.store(true, .release);
        for (threads[0..spawned]) |thread| thread.join();
        for (workers[0..spawned]) |worker| alloc.free(worker.path);
    }
    for (&workers, &threads, 0..) |*worker, *thread, ordinal| {
        const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db-{d}.aflite", .{ directory.path(), ordinal }, 0);
        errdefer alloc.free(path);
        worker.* = .{ .path = path, .ordinal = ordinal, .start = &start };
        // 8 MiB, like a default thread: a write that reopens the serving
        // runtime opens it on a thread of its own (`callOnOpenStack`).
        thread.* = try std.Thread.spawn(.{ .stack_size = 8 * 1024 * 1024 }, Worker.run, .{worker});
        spawned += 1;
    }
    start.store(true, .release);
    for (threads[0..spawned]) |thread| thread.join();
    const joined = spawned;
    spawned = 0;
    defer for (workers[0..joined]) |worker| alloc.free(worker.path);
    for (workers[0..joined]) |worker| if (worker.failure) |err| return err;
}

test "capi SQL owns composite expression partial declarations and exact NUMERIC domains across restart" {
    const Test = struct {
        fn execute(a: Allocator, id: ?*anyopaque, statement: []const u8) !std.json.Value {
            return executeParameters(a, id, statement, &.{});
        }
        fn executeParameters(a: Allocator, id: ?*anyopaque, statement: []const u8, parameters: []const std.json.Value) !std.json.Value {
            const request = try std.json.Stringify.valueAlloc(a, .{ .statement = statement, .parameters = parameters }, .{});
            var output: capi.Buffer = .{};
            defer antfly_buffer_free(&output);
            const code = antfly_db_sql_json(id, .fromSlice(request), &output);
            if (code != .ok) std.debug.print("SQL fixture failed: {s}: {s}\n", .{ statement, if (output.ptr) |bytes| bytes[0..output.len] else "no diagnostic" });
            try std.testing.expectEqual(capi.ErrorCode.ok, code);
            return std.json.parseFromSliceLeaky(std.json.Value, a, output.ptr.?[0..output.len], .{ .allocate = .alloc_always });
        }
        fn reject(a: Allocator, id: ?*anyopaque, statement: []const u8, expected_code: []const u8) !void {
            const request = try std.json.Stringify.valueAlloc(a, .{ .statement = statement }, .{});
            var output: capi.Buffer = .{};
            defer antfly_buffer_free(&output);
            try std.testing.expect(antfly_db_sql_json(id, .fromSlice(request), &output) != .ok);
            const diagnostic = try std.json.parseFromSliceLeaky(std.json.Value, a, output.ptr.?[0..output.len], .{ .allocate = .alloc_always });
            try std.testing.expectEqualStrings(expected_code, diagnostic.object.get("error").?.object.get("code").?.string);
        }
        fn checkRow(result: std.json.Value, expected: []const u8) !void {
            const rows = result.object.get("rows").?.array.items;
            try std.testing.expectEqual(@as(usize, 1), rows.len);
            try std.testing.expectEqualStrings(expected, rows[0].array.items[0].string);
        }
    };
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var directory = try TestDirectory.init("sql-index-numeric-binding");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    const options: LiteResolvedOpenOptions = .{ .no_sync = true, .profile = .hosted, .busy_timeout_ms = 5000 };
    const first = try openLiteHandleAlloc(path, options, true);
    const first_id = try publishHandle(first);
    defer antfly_db_close(first_id);
    _ = try Test.execute(a, first_id, "CREATE TABLE invoices (amount NUMERIC(20,4), label TEXT, tenant BIGINT)");
    _ = try Test.execute(a, first_id, "CREATE TABLE range_values (value numrange, dates daterange, ts tsrange, tz tstzrange)");
    _ = try Test.execute(a, first_id, "INSERT INTO range_values (_id,value,dates,ts,tz) VALUES ('ranges','[1.00,10.000)'::numrange,'[2025-01-01,2025-02-01]'::daterange,tsrange('2000-01-01 00:00:00','2000-01-02 00:00:00'),tstzrange('2000-01-01T01:00:00+01:00','2000-01-02T00:00:00Z'))");
    try Test.checkRow(try Test.execute(a, first_id, "SELECT value FROM range_values"), "[1.00,10.000)");
    _ = try Test.execute(a, first_id, "INSERT INTO invoices (_id,amount,label,tenant) VALUES ('one',9007199254740993.1250,'READY',7)");
    // A schema CAS alone cannot validate existing rows. The embedded adapter
    // must not expose tightening through its generic DDL fallback.
    try Test.reject(a, first_id, "ALTER TABLE invoices ALTER COLUMN amount SET NOT NULL", "0A000");
    try Test.checkRow(try Test.execute(a, first_id, "SELECT amount FROM invoices"), "9007199254740993.1250");
    _ = try Test.execute(a, first_id, "CREATE TABLE nullable_columns (id BIGINT NOT NULL DEFAULT 1, g BIGINT GENERATED ALWAYS AS (id+1) STORED)");
    _ = try Test.execute(a, first_id, "INSERT INTO nullable_columns (_id) VALUES ('one')");
    _ = try Test.execute(a, first_id, "ALTER TABLE nullable_columns ALTER COLUMN id SET NOT NULL");
    _ = try Test.execute(a, first_id, "ALTER TABLE nullable_columns ALTER COLUMN id DROP NOT NULL");
    _ = try Test.execute(a, first_id, "INSERT INTO nullable_columns (_id,id) VALUES ('two',NULL)");
    try Test.checkRow(try Test.execute(a, first_id, "SELECT g FROM nullable_columns WHERE _id='one'"), "2");
    _ = try Test.execute(a, first_id, "CREATE INDEX tenant_idx ON invoices(tenant)");
    _ = try Test.execute(a, first_id, "CREATE INDEX mixed_idx ON invoices(tenant DESC NULLS FIRST,lower(label)) INCLUDE(amount) WHERE tenant>0");
    try Test.checkRow(try Test.executeParameters(a, first_id, "SELECT amount FROM invoices WHERE tenant=7 AND tenant>0 AND lower(label)=$1", &.{.{ .string = "ready" }}), "9007199254740993.1250");
    const table = blk: {
        const guard = enterHandle(first_id, .exclusive).?;
        defer guard.leave();
        try std.testing.expect(guard.entry_error == null);
        var adapter = @import("sql.zig").Adapter(antfly){ .handle = guard.handle, .db = &guard.handle.db, .table_name = "default" };
        const backend = adapter.backend();
        const resolved = try backend.vtable.resolve(backend.ptr, a, .{ .table = "invoices" }, .read);
        const indexed_db = try @import("tables.zig").get(guard.handle, "invoices");
        for (0..256) |_| {
            if ((try indexed_db.relationalIndexBuildStatus("mixed_idx")).state == .ready) break;
            _ = try indexed_db.buildRelationalIndexStep("mixed_idx", .{});
        }
        try std.testing.expectEqual(.ready, (try indexed_db.relationalIndexBuildStatus("mixed_idx")).state);
        break :blk resolved;
    };
    try Test.checkRow(try Test.executeParameters(a, first_id, "SELECT amount FROM invoices WHERE tenant=7 AND tenant>0 AND lower(label)=$1", &.{.{ .string = "ready" }}), "9007199254740993.1250");
    const no_match = try Test.executeParameters(a, first_id, "SELECT amount FROM invoices WHERE tenant=7 AND tenant>0 AND lower(label)=$1", &.{.{ .string = "missing" }});
    try std.testing.expectEqual(@as(usize, 0), no_match.object.get("rows").?.array.items.len);
    const amount = try table.column("amount");
    try std.testing.expectEqual(.numeric, amount.element_type.?);
    try std.testing.expectEqual(@as(u16, 20), amount.numeric_modifier.?.precision);
    try std.testing.expectEqual(@as(i16, 4), amount.numeric_modifier.?.scale);
    try std.testing.expectEqual(@as(usize, 2), table.index_definitions.len);
    const mixed = table.index_definitions[1];
    try std.testing.expectEqualStrings("mixed_idx", mixed.name);
    try std.testing.expectEqualStrings("tenant", mixed.keys[0].column);
    try std.testing.expectEqual(.desc, mixed.keys[0].direction);
    try std.testing.expectEqual(.first, mixed.keys[0].nulls);
    try std.testing.expectEqualStrings("lower_ascii", mixed.keys[1].expression.?.object.get("op").?.string);
    try std.testing.expectEqualDeep(mixed.keys[1].identity.?, try mixed.keys[1].bindIdentity(a, try table.expressionSchemaLeaky(a)));
    try std.testing.expectEqualStrings("amount", mixed.include_columns[0]);
    try std.testing.expectEqualStrings("tenant", mixed.where[0].column);
    try std.testing.expectEqual(.gt, mixed.where[0].op);
    _ = try Test.execute(a, first_id, "CREATE INDEX default_label_idx ON invoices(coalesce(label,'empty'))");
    {
        const guard = enterHandle(first_id, .exclusive).?;
        defer guard.leave();
        const indexed_db = try @import("tables.zig").get(guard.handle, "invoices");
        for (0..256) |_| {
            if ((try indexed_db.relationalIndexBuildStatus("default_label_idx")).state == .ready) break;
            _ = try indexed_db.buildRelationalIndexStep("default_label_idx", .{});
        }
        try std.testing.expectEqual(.ready, (try indexed_db.relationalIndexBuildStatus("default_label_idx")).state);
    }
    try Test.checkRow(try Test.executeParameters(a, first_id, "SELECT p.amount FROM invoices p CROSS JOIN invoices q WHERE p.tenant=7 AND p.tenant>0 AND lower(p.label)=$1", &.{.{ .string = "ready" }}), "9007199254740993.1250");
    try Test.checkRow(try Test.executeParameters(a, first_id, "SELECT p.amount FROM invoices p LEFT JOIN invoices q ON true WHERE lower(q.label)=$1", &.{.{ .string = "ready" }}), "9007199254740993.1250");
    for ([_][]const u8{
        "SELECT p.amount FROM invoices p LEFT JOIN invoices q ON true WHERE coalesce(q.label,'empty')='empty'",
        "SELECT p.amount FROM invoices p FULL JOIN invoices q ON true WHERE coalesce(q.label,'empty')='empty'",
    }) |statement| {
        const filtered = try Test.execute(a, first_id, statement);
        try std.testing.expectEqual(@as(usize, 0), filtered.object.get("rows").?.array.items.len);
    }
    try Test.checkRow(try Test.execute(a, first_id, "SELECT p.amount FROM invoices p LEFT JOIN invoices q ON coalesce(q.label,'empty')='empty'"), "9007199254740993.1250");
    _ = try Test.execute(a, first_id, "INSERT INTO invoices (_id,amount,label,tenant) VALUES ('two',2.0000,'OTHER',8)");
    try Test.checkRow(try Test.execute(a, first_id, "SELECT p.amount FROM invoices p WHERE p._id='one'"), "9007199254740993.1250");
    try Test.checkRow(try Test.execute(a, first_id, "SELECT p.amount FROM invoices p WHERE p.amount=9007199254740993.1250"), "9007199254740993.1250");
    try Test.checkRow(try Test.executeParameters(a, first_id, "SELECT amount FROM invoices WHERE amount=$1", &.{.{ .number_string = "9007199254740993.1250" }}), "9007199254740993.1250");
    try Test.checkRow(try Test.executeParameters(a, first_id, "SELECT p.amount FROM invoices p WHERE p.amount=$1", &.{.{ .number_string = "9007199254740993.1250" }}), "9007199254740993.1250");
    try Test.checkRow(try Test.executeParameters(a, first_id, "SELECT p.amount FROM (SELECT amount FROM invoices) p WHERE p.amount=$1", &.{.{ .number_string = "9007199254740993.1250" }}), "9007199254740993.1250");
    try Test.checkRow(try Test.execute(a, first_id, "UPDATE invoices p SET amount=p.amount FROM invoices q WHERE p._id='one' AND q._id='two' AND q.tenant=8 RETURNING p.amount"), "9007199254740993.1250");
    const numeric_miss = try Test.execute(a, first_id, "SELECT p.amount FROM invoices p WHERE p.amount=9007199254740993.1251");
    try std.testing.expectEqual(@as(usize, 0), numeric_miss.object.get("rows").?.array.items.len);
    const limited = try Test.execute(a, first_id, "SELECT p.amount FROM (SELECT amount,label FROM invoices ORDER BY _id LIMIT 1) p WHERE coalesce(p.label,'empty')='OTHER'");
    try std.testing.expectEqual(@as(usize, 0), limited.object.get("rows").?.array.items.len);
    const shared = try Test.execute(a, first_id, "WITH c AS MATERIALIZED (SELECT amount,label FROM invoices) SELECT p.amount FROM c p CROSS JOIN c q WHERE lower(p.label)='ready'");
    try std.testing.expectEqual(@as(usize, 2), shared.object.get("rows").?.array.items.len);
    try Test.checkRow(try Test.execute(a, first_id, "WITH c AS MATERIALIZED (SELECT amount,label FROM invoices WHERE lower(label)='ready') SELECT p.amount FROM c p CROSS JOIN c q"), "9007199254740993.1250");
    _ = try Test.execute(a, first_id, "DELETE FROM invoices WHERE _id='two'");
    try Test.checkRow(try Test.execute(a, first_id, "UPDATE invoices SET amount=amount+0.0001 RETURNING amount"), "9007199254740993.1251");
    antfly_db_close(first_id);
    // Retained bindings must not borrow the retired database/schema parser.
    try std.testing.expectEqualStrings("label", mixed.keys[1].expression.?.object.get("args").?.array.items[0].object.get("column").?.string);
    const reopened = try openLiteHandleAlloc(path, options, false);
    const reopened_id = try publishHandle(reopened);
    defer antfly_db_close(reopened_id);
    try Test.checkRow(try Test.execute(a, reopened_id, "SELECT amount FROM invoices"), "9007199254740993.1251");
    try Test.checkRow(try Test.execute(a, reopened_id, "UPDATE invoices SET amount=amount+0.0001 RETURNING amount"), "9007199254740993.1252");
    try Test.reject(a, reopened_id, "UPDATE invoices SET amount=abs('-9223372036854775808'::bigint)", "22003");
    try Test.checkRow(try Test.execute(a, reopened_id, "SELECT amount FROM invoices"), "9007199254740993.1252");
    try Test.reject(a, reopened_id, "UPDATE invoices SET amount='1.2300'::text", "42804");
    try Test.checkRow(try Test.execute(a, reopened_id, "SELECT amount FROM invoices"), "9007199254740993.1252");
    // JSON numeric tokens must reach the contextual NUMERIC frame directly,
    // rather than acquiring binary64 rounding before parameter preparation.
    try Test.checkRow(try Test.executeParameters(a, reopened_id, "UPDATE invoices SET amount=$1 RETURNING amount", &.{.{ .number_string = "9007199254740993.1253" }}), "9007199254740993.1253");
    antfly_db_close(reopened_id);
    const final_owner = try openLiteHandleAlloc(path, options, false);
    const final_id = try publishHandle(final_owner);
    defer antfly_db_close(final_id);
    try Test.checkRow(try Test.execute(a, final_id, "SELECT value FROM range_values"), "[1.00,10.000)");
    try Test.checkRow(try Test.execute(a, final_id, "SELECT value FROM range_values WHERE value='[1,10)'"), "[1.00,10.000)");
    try Test.checkRow(try Test.executeParameters(a, final_id, "SELECT value FROM range_values WHERE value=$1::numrange", &.{.{ .string = "[1,10)" }}), "[1.00,10.000)");
    try Test.checkRow(try Test.execute(a, final_id, "SELECT dates FROM range_values"), "[2025-01-01,2025-02-02)");
    try Test.checkRow(try Test.execute(a, final_id, "SELECT ts FROM range_values"), "[\"2000-01-01 00:00:00\",\"2000-01-02 00:00:00\")");
    try Test.checkRow(try Test.execute(a, final_id, "SELECT tz FROM range_values"), "[\"2000-01-01 00:00:00+00\",\"2000-01-02 00:00:00+00\")");
    try Test.reject(a, final_id, "ALTER TABLE invoices ALTER COLUMN amount SET NOT NULL", "0A000");
    try Test.checkRow(try Test.execute(a, final_id, "SELECT g FROM nullable_columns WHERE _id='one'"), "2");
    try Test.checkRow(try Test.execute(a, final_id, "SELECT count(*) FROM nullable_columns WHERE id IS NULL AND g IS NULL"), "1");
    try Test.checkRow(try Test.execute(a, final_id, "SELECT amount FROM invoices"), "9007199254740993.1253");
    try Test.checkRow(try Test.executeParameters(a, final_id, "SELECT amount FROM invoices WHERE tenant=7 AND tenant>0 AND lower(label)=$1", &.{.{ .string = "ready" }}), "9007199254740993.1253");
    try Test.checkRow(try Test.executeParameters(a, final_id, "SELECT p.amount FROM invoices p CROSS JOIN invoices q WHERE p.tenant=7 AND p.tenant>0 AND lower(p.label)=$1", &.{.{ .string = "ready" }}), "9007199254740993.1253");
}

/// WS3: a single-document write's `sync_level: "write"` batch, through the
/// same public C ABI entry point an embedder's threads share.
fn ws3WriterLaneProbeWrite(handle: ?*anyopaque, ordinal: usize, index: usize) !void {
    var request_buffer: [160]u8 = undefined;
    const request = try std.fmt.bufPrint(&request_buffer, "{{\"inserts\":{{\"k:{d}:{d}\":{{\"v\":\"writer lane probe\"}}}},\"sync_level\":\"write\"}}", .{ ordinal, index });
    var output: capi.Buffer = .{};
    defer antfly_buffer_free(&output);
    const code = antfly_db_batch_json(handle, .{ .ptr = request.ptr, .len = request.len }, &output);
    if (code != .ok) std.debug.print("writer {d} write {d} failed: {s}\n", .{ ordinal, index, std.mem.span(antfly_last_error_detail()) });
    try std.testing.expectEqual(capi.ErrorCode.ok, code);
}

/// This used to read `connection.owner.current`'s live `NativeFile.
/// test_sync_calls` directly. That counter resets to zero every time
/// `Owner.refresh`'s slow path replaces `owner.current` with a fresh
/// `NativeFile` (a vacuum/compaction-triggered reopen, or any of `refresh`'s
/// other slow-path reasons) -- which measurably happens even within one of
/// this test's short 64-write runs (confirmed empirically: before this fix,
/// a plain saturating subtraction across such a swap silently read as "0
/// syncs" for the shared-handle scenario -- the new file's barely-
/// incremented counter minus the old file's much larger one, floored at 0
/// instead of underflowing -- a measurement artifact that looked like
/// perfect fsync sharing rather than an invalid sample spanning two
/// generations). `Owner.test_cumulative_sync_calls` (lite_connection.zig)
/// carries every outgoing generation's final count forward across such a
/// swap, so `that + the live generation's own counter` is a true running
/// total regardless of how many swaps happened in between two reads.
fn ws3WriterLaneTestSyncCalls(handle_ptr: ?*anyopaque) u64 {
    const entry = HandleEntry.capture(handle_ptr).?;
    defer entry.release();
    const connection = entry.lock_handle.lite_connection.?;
    // `owner.current`/`owner.test_cumulative_sync_calls`, not
    // `connection.current`: all connections to the same path share one
    // `Owner`, so this stays correct even if a different connection's
    // refresh moved the owner's current generation since this handle last
    // looked.
    const owner = connection.owner;
    return owner.test_cumulative_sync_calls.load(.monotonic) +
        owner.current.?.owned_lite_backend.?.native_docstore.?.file.test_sync_calls.load(.monotonic);
}

/// Group-commit counters (`Store.test_groups_total`/`test_group_members_total`)
/// as running totals across `Owner.refresh` generation swaps, bridged the
/// same way as `ws3WriterLaneTestSyncCalls`.
fn ws3WriterLaneTestGroups(handle_ptr: ?*anyopaque) struct { groups: u64, members: u64 } {
    const entry = HandleEntry.capture(handle_ptr).?;
    defer entry.release();
    const owner = entry.lock_handle.lite_connection.?.owner;
    const store = owner.current.?.owned_lite_backend.?.native_docstore.?;
    return .{
        .groups = owner.test_cumulative_groups.load(.monotonic) + store.test_groups_total.load(.acquire),
        .members = owner.test_cumulative_group_members.load(.monotonic) + store.test_group_members_total.load(.acquire),
    };
}

// WS3 acceptance test (lite-single-commit-write-path.md §6 test 9's shape,
// adapted to the capi layer): concurrent single-doc writers through the
// public C API, sharing one handle and then separate handles to the same
// path, group-commit their fsyncs instead of serializing behind the DB
// apply lock and the capi connection gate across the whole call.
test "WS3 writer lane: concurrent public-API writers share group-commit fsyncs" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const writes_per_run = 64;
    const writer_count = 8;
    const create_options: capi.OpenOptions = .{ .storage_kind = capi.storage_kind_lite, .busy_timeout_ms = 60000 };

    const Worker = struct {
        handle: ?*anyopaque,
        ordinal: usize,
        count: usize,
        start: *std.atomic.Value(bool),
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            for (0..self.count) |i| ws3WriterLaneProbeWrite(self.handle, self.ordinal, i) catch |err| {
                self.failure = err;
                return;
            };
        }
    };

    const Scenario = struct {
        fn run(dir_name: []const u8, writer_handles: []const ?*anyopaque) !struct { syncs: u64, writes: usize } {
            const before = ws3WriterLaneTestSyncCalls(writer_handles[0]);
            var start = std.atomic.Value(bool).init(false);
            var workers: [writer_count]Worker = undefined;
            var threads: [writer_count]std.Thread = undefined;
            // `writer_count` threads are spawned below regardless of how
            // many distinct handles back them (1 for "shared", writer_count
            // for "separate"), so the total write volume this scenario
            // issues scales with `writer_count`, not `writer_handles.len`.
            // Dividing by `writer_handles.len` here (as this used to) only
            // happened to be correct for "separate" (where the two are
            // equal); for "shared" it silently ran `writer_count`x the
            // intended total writes (512 instead of 64 for this test's
            // numbers) while still reporting the smaller, intended total --
            // undercounting `.writes` by exactly `writer_count` and making
            // the shared-handle scenario look `writer_count`x worse per
            // write than it actually was. Confirmed empirically: before this
            // fix, the shared-handle case measured 1024 real syncs over 512
            // real writes (2.000/write, identical to solo) but reported
            // 1024/64 = 16.000/write.
            const per_writer = writes_per_run / writer_count;
            for (&workers, &threads, 0..) |*worker, *thread, ordinal| {
                worker.* = .{ .handle = writer_handles[ordinal % writer_handles.len], .ordinal = ordinal, .count = per_writer, .start = &start };
                thread.* = try std.Thread.spawn(.{}, Worker.run, .{worker});
            }
            start.store(true, .release);
            for (threads) |thread| thread.join();
            for (workers) |worker| if (worker.failure) |err| return err;
            const after = ws3WriterLaneTestSyncCalls(writer_handles[0]);
            _ = dir_name;
            // Plain subtraction is safe now: `ws3WriterLaneTestSyncCalls`
            // returns a running total stable across any `Owner.refresh`
            // generation swap in between (see its doc comment).
            return .{ .syncs = after - before, .writes = per_writer * writer_count };
        }
    };

    // Baseline: one writer, one handle -- nothing to share a group with.
    var solo_dir = try TestDirectory.init("ws3-writer-lane-solo");
    defer solo_dir.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, solo_dir.path());
    const solo_path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{solo_dir.path()}, 0);
    defer alloc.free(solo_path);
    var solo_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(solo_path, &create_options, &solo_handle));
    defer antfly_db_close(solo_handle);
    const solo_before = ws3WriterLaneTestSyncCalls(solo_handle);
    for (0..writes_per_run) |i| try ws3WriterLaneProbeWrite(solo_handle, 0, i);
    const solo_after = ws3WriterLaneTestSyncCalls(solo_handle);
    const solo_syncs = solo_after - solo_before;
    const solo_per_write: f64 = @as(f64, @floatFromInt(solo_syncs)) / @as(f64, @floatFromInt(writes_per_run));

    // Eight writer threads sharing one handle (one Connection, one QueuedMutex
    // and gate): each write stages under the DB apply lock, then (WS3)
    // releases the capi connection lock before waiting on its own ticket, so
    // whichever thread leads a group's fsync can cover every member staged
    // while it ran.
    var shared_dir = try TestDirectory.init("ws3-writer-lane-shared-handle");
    defer shared_dir.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, shared_dir.path());
    const shared_path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{shared_dir.path()}, 0);
    defer alloc.free(shared_path);
    var shared_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(shared_path, &create_options, &shared_handle));
    defer antfly_db_close(shared_handle);
    const shared_result = try Scenario.run("shared", &.{shared_handle});
    const shared_per_write: f64 = @as(f64, @floatFromInt(shared_result.syncs)) / @as(f64, @floatFromInt(shared_result.writes));

    // Eight writer threads, eight separate handles opened to the same path:
    // the lane's lease-handoff (`QueuedMutex.retainForWaiter`/`takeRetained`
    // on the path gate, shared process-wide by path) is what lets these
    // also group-commit, since there is no shared `Connection` here.
    var separate_dir = try TestDirectory.init("ws3-writer-lane-separate-handles");
    defer separate_dir.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, separate_dir.path());
    const separate_path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{separate_dir.path()}, 0);
    defer alloc.free(separate_path);
    var separate_handles: [writer_count]?*anyopaque = undefined;
    var opened: usize = 0;
    defer for (separate_handles[0..opened]) |handle| antfly_db_close(handle);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(separate_path, &create_options, &separate_handles[0]));
    opened = 1;
    const open_options: capi.OpenOptions = .{ .storage_kind = capi.storage_kind_lite, .busy_timeout_ms = 60000 };
    for (separate_handles[1..]) |*slot| {
        // Separate `*anyopaque` handles, separate `Connection`s, but the same
        // path's `PathGate` (process-wide by path): this is where the lane's
        // lease-handoff, not any per-Connection mutex, has to do the work.
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(separate_path, &open_options, slot));
        opened += 1;
    }
    const separate_result = try Scenario.run("separate", &separate_handles);
    const separate_per_write: f64 = @as(f64, @floatFromInt(separate_result.syncs)) / @as(f64, @floatFromInt(separate_result.writes));

    std.debug.print(
        "WS3 writer lane: solo {d}/{d} writes ({d:.3}/write); {d} writers shared handle {d}/{d} ({d:.3}/write); {d} writers separate handles {d}/{d} ({d:.3}/write)\n",
        .{ solo_syncs, writes_per_run, solo_per_write, writer_count, shared_result.syncs, shared_result.writes, shared_per_write, writer_count, separate_result.syncs, separate_result.writes, separate_per_write },
    );

    // Directional, not an exact ceiling: the design doc's ~0.25 target
    // assumes an otherwise idle machine, and this suite can run alongside
    // other heavy concurrent builds on a shared box. The invariant that
    // must always hold is that concurrent writers group-commit at least as
    // well as one writer alone, never worse (each write still costs exactly
    // one fsync in the worst case of zero sharing).
    try std.testing.expect(shared_per_write <= solo_per_write + 0.01);
    try std.testing.expect(separate_per_write <= solo_per_write + 0.01);
    // Writers on separate handles must actually share syncs: the leader
    // waits (bounded by one sync) for a writer still staging under the
    // lane. Measured about 0.5x solo in Debug; 0.9x leaves room for load.
    try std.testing.expect(separate_per_write <= solo_per_write * 0.9);
}

/// `connection.owner.current`'s live `Store` (docstore.zig), for the WS3
/// tests' simulated fsync latency: `NativeFile.test_sync_delay_ns` (set this; an
/// `Owner.refresh` generation swap carries it to the replacement file).
/// Read the group counters through `ws3WriterLaneTestGroups`, which bridges
/// those swaps.
const Ws3NativeStore = std.meta.Child(std.meta.Child(@FieldType(std.meta.Child(@FieldType(Handle, "owned_lite_backend")), "native_docstore")));
fn ws3WriterLaneStore(handle_ptr: ?*anyopaque) *Ws3NativeStore {
    const entry = HandleEntry.capture(handle_ptr).?;
    defer entry.release();
    const connection = entry.lock_handle.lite_connection.?;
    return connection.owner.current.?.owned_lite_backend.?.native_docstore.?;
}

// WS3 fsync-latency acceptance test: the writer lane only ever gets a
// *chance* to share a group if the group leader's fsync is slow enough
// for a concurrent writer's own admission and staging to land behind it
// first. An artificially slow fsync (`NativeFile.test_sync_delay_ns`)
// removes any doubt about whether real NVMe-speed fsyncs on this
// particular machine simply finish before an 8-thread race can ever
// produce two members in the same `commit_head`/`commit_tail` queue at
// once: with a 5ms fsync, 8 concurrent writers through the public C API
// must form groups of more than one member, or something upstream of the
// fsync (lane checkout, the DB apply lock, connection.mutex, the Store
// writer slot, or `enqueue` itself) is still serializing them.
test "WS3 writer lane: a slow fsync forces concurrent writers to share groups" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    // Small enough that even zero sharing (64 * 5ms serialized) stays a
    // fraction of a second; large enough (double the solo/no-delay test's
    // sample) that the mean-group-size ratio is a stable average over many
    // groups rather than noise from one lucky/unlucky pair -- a 32-write
    // run occasionally landed just under the 2.0/0.5 thresholds when this
    // test ran back-to-back with the other two in one process on a loaded
    // machine; 64 did not reproduce that in repeated chained runs.
    const writes_per_run = 64;
    const writer_count = 8;
    const sync_delay_ns: u64 = 5 * std.time.ns_per_ms;
    const create_options: capi.OpenOptions = .{ .storage_kind = capi.storage_kind_lite, .busy_timeout_ms = 60000 };

    const Worker = struct {
        handle: ?*anyopaque,
        ordinal: usize,
        count: usize,
        start: *std.atomic.Value(bool),
        failure: ?anyerror = null,
        fn run(self: *@This()) void {
            while (!self.start.load(.acquire)) std.atomic.spinLoopHint();
            for (0..self.count) |i| ws3WriterLaneProbeWrite(self.handle, self.ordinal, i) catch |err| {
                self.failure = err;
                return;
            };
        }
    };

    const Scenario = struct {
        fn run(writer_handles: []const ?*anyopaque) !struct { syncs: u64, writes: usize, groups: u64, members: u64 } {
            const sync_before = ws3WriterLaneTestSyncCalls(writer_handles[0]);
            const groups_before = ws3WriterLaneTestGroups(writer_handles[0]);
            var start = std.atomic.Value(bool).init(false);
            var workers: [writer_count]Worker = undefined;
            var threads: [writer_count]std.Thread = undefined;
            const per_writer = writes_per_run / writer_count;
            for (&workers, &threads, 0..) |*worker, *thread, ordinal| {
                worker.* = .{ .handle = writer_handles[ordinal % writer_handles.len], .ordinal = ordinal, .count = per_writer, .start = &start };
                thread.* = try std.Thread.spawn(.{}, Worker.run, .{worker});
            }
            start.store(true, .release);
            for (threads) |thread| thread.join();
            for (workers) |worker| if (worker.failure) |err| return err;
            const sync_after = ws3WriterLaneTestSyncCalls(writer_handles[0]);
            const groups_after = ws3WriterLaneTestGroups(writer_handles[0]);
            return .{
                .syncs = sync_after - sync_before,
                .writes = per_writer * writer_count,
                .groups = groups_after.groups - groups_before.groups,
                .members = groups_after.members - groups_before.members,
            };
        }
    };

    // Eight writer threads sharing one handle.
    var shared_dir = try TestDirectory.init("ws3-writer-lane-slow-sync-shared-handle");
    defer shared_dir.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, shared_dir.path());
    const shared_path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{shared_dir.path()}, 0);
    defer alloc.free(shared_path);
    var shared_handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(shared_path, &create_options, &shared_handle));
    defer antfly_db_close(shared_handle);
    ws3WriterLaneStore(shared_handle).file.test_sync_delay_ns.store(sync_delay_ns, .release);
    const shared_result = try Scenario.run(&.{shared_handle});
    const shared_per_write: f64 = @as(f64, @floatFromInt(shared_result.syncs)) / @as(f64, @floatFromInt(shared_result.writes));
    const shared_mean_group: f64 = if (shared_result.groups == 0) 0 else @as(f64, @floatFromInt(shared_result.members)) / @as(f64, @floatFromInt(shared_result.groups));

    // Eight writer threads, eight separate handles opened to the same path.
    var separate_dir = try TestDirectory.init("ws3-writer-lane-slow-sync-separate-handles");
    defer separate_dir.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, separate_dir.path());
    const separate_path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{separate_dir.path()}, 0);
    defer alloc.free(separate_path);
    var separate_handles: [writer_count]?*anyopaque = undefined;
    var opened: usize = 0;
    defer for (separate_handles[0..opened]) |handle| antfly_db_close(handle);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(separate_path, &create_options, &separate_handles[0]));
    opened = 1;
    ws3WriterLaneStore(separate_handles[0]).file.test_sync_delay_ns.store(sync_delay_ns, .release);
    const open_options: capi.OpenOptions = .{ .storage_kind = capi.storage_kind_lite, .busy_timeout_ms = 60000 };
    for (separate_handles[1..]) |*slot| {
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_open_with_options(separate_path, &open_options, slot));
        opened += 1;
    }
    const separate_result = try Scenario.run(&separate_handles);
    const separate_per_write: f64 = @as(f64, @floatFromInt(separate_result.syncs)) / @as(f64, @floatFromInt(separate_result.writes));
    const separate_mean_group: f64 = if (separate_result.groups == 0) 0 else @as(f64, @floatFromInt(separate_result.members)) / @as(f64, @floatFromInt(separate_result.groups));

    std.debug.print(
        "WS3 writer lane (5ms fsync): {d} writers shared handle {d}/{d} ({d:.3}/write, mean group {d:.2}); {d} writers separate handles {d}/{d} ({d:.3}/write, mean group {d:.2})\n",
        .{ writer_count, shared_result.syncs, shared_result.writes, shared_per_write, shared_mean_group, writer_count, separate_result.syncs, separate_result.writes, separate_per_write, separate_mean_group },
    );

    try std.testing.expect(shared_mean_group >= 2.0);
    try std.testing.expect(shared_per_write <= 0.5);
    try std.testing.expect(separate_mean_group >= 2.0);
    try std.testing.expect(separate_per_write <= 0.5);
}

// WS3's "apply lock not held during fsync" test hook, at the capi layer:
// `test_writer_lane_release_hook` fires from `HandleGuard.
// releaseWriterLaneBeforeWait` right after it drops `connection.mutex` and
// `connection.gate.mutex`, and parks the writer there until this test lets
// it continue -- a deterministic window to assert both are actually free,
// instead of racing real fsync timing.
test "WS3 writer lane: capi connection locks are free during the primary write's durability wait" {
    try testWriterLaneDurabilityWait(false);
}

test "WS3 writer lane: queued sparse publication releases and resumes admission" {
    try testWriterLaneDurabilityWait(true);
}

fn testWriterLaneDurabilityWait(indexed: bool) !void {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("ws3-writer-lane-lock-free-wait");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{directory.path()}, 0);
    defer alloc.free(path);
    var handle: ?*anyopaque = null;
    const create_options: capi.OpenOptions = .{ .storage_kind = capi.storage_kind_lite };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &create_options, &handle));
    defer antfly_db_close(handle);

    if (indexed) {
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle, .fromSlice(
            "{\"name\":\"vec\",\"kind\":\"sparse_vector\",\"config_json\":\"{\\\"field\\\":\\\"embedding\\\",\\\"external\\\":true}\"}",
        )));
    }

    const entry = HandleEntry.capture(handle).?;
    defer entry.release();
    const connection = entry.lock_handle.lite_connection.?;
    // Park the owner's background worker for this test. A maintenance turn
    // that wants the writer lease takes `gate.mutex` and waits for the
    // lease the lane has parked, and the writer below stays parked inside
    // its durability wait until this test lets it go. This test is about
    // the writer's own locks, not a worker queued behind it.
    {
        const owner = connection.owner;
        owner.stopping.store(true, .release);
        owner.wake.set(handleLockIo());
        if (owner.worker) |worker| worker.join();
        owner.worker = null;
        owner.stopping.store(false, .release);
    }

    const Probe = struct {
        released: std.Io.Event = .unset,
        proceed: std.Io.Event = .unset,
        hook_seen: bool = false,
        fn notify(ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.hook_seen = true;
            self.released.set(handleLockIo());
            self.proceed.waitUncancelable(handleLockIo());
        }
    };
    if (indexed) {
        // A table's first row also writes its catalog's empty-to-populated
        // transition, which keeps that one write off queued index
        // publication (it installs the catalog under the apply lock).
        // Drain both indexes before parking on the probed write. An earlier
        // replay gap deliberately routes that write away from the queued
        // participant whose lock handoff this test exercises.
        const seed = "{\"inserts\":{\"seed\":{\"v\":\"seed\",\"_embeddings\":{\"vec\":{\"indices\":[2],\"values\":[1.0]}}}},\"sync_level\":\"full_index\"}";
        var seed_output: capi.Buffer = .{};
        defer antfly_buffer_free(&seed_output);
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(handle, .{ .ptr = seed.ptr, .len = seed.len }, &seed_output));
    }
    var probe: Probe = .{};
    test_writer_lane_release_hook = .{ .ptr = &probe, .notify = Probe.notify };
    defer test_writer_lane_release_hook = null;

    const Writer = struct {
        handle: ?*anyopaque,
        probe: *Probe,
        indexed: bool,
        code: capi.ErrorCode = .invalid_argument,
        fn run(self: *@This()) void {
            defer self.probe.released.set(handleLockIo());
            const request = if (self.indexed)
                "{\"inserts\":{\"k\":{\"v\":\"probe\",\"_embeddings\":{\"vec\":{\"indices\":[3],\"values\":[1.0]}}}},\"sync_level\":\"full_index\"}"
            else
                "{\"inserts\":{\"k\":{\"v\":\"probe\"}},\"sync_level\":\"write\"}";
            var output: capi.Buffer = .{};
            defer antfly_buffer_free(&output);
            self.code = antfly_db_batch_json(self.handle, .{ .ptr = request.ptr, .len = request.len }, &output);
        }
    };
    var writer: Writer = .{ .handle = handle, .probe = &probe, .indexed = indexed };
    const thread = try std.Thread.spawn(.{}, Writer.run, .{&writer});

    probe.released.waitUncancelable(handleLockIo());
    // The write is staged, the DB apply lock has released, and WS3's capi
    // hook has just dropped `connection.mutex` too -- the writer thread is
    // parked here, not yet waiting on its durability ticket. That mutex
    // must be immediately acquirable from this thread right now: nothing
    // else in this process is queued for the connection, so another
    // same-process caller could enter immediately.
    //
    // The writer stays parked until `probe.proceed`, so a lock it still
    // held would never come free. Retry for a bounded window instead of a
    // single `tryLock`: the owner's background maintenance turn takes these
    // mutexes briefly on its own schedule, which is not what this checks.
    const LockProbe = struct {
        fn acquirable(mutex: anytype) bool {
            for (0..1000) |_| {
                if (mutex.tryLock()) {
                    mutex.unlock(handleLockIo());
                    return true;
                }
                handleLockIo().sleep(.fromMilliseconds(1), .awake) catch {};
            }
            return false;
        }
    };
    const connection_mutex_free = LockProbe.acquirable(&connection.mutex);
    // The path gate's lease mutex is also free here, unlike before the
    // writer lane existed: `WriterLane.checkout` already released
    // `connection.gate.mutex` right after establishing/refreshing the
    // kernel lease, well before this call ever reached
    // `releaseWriterLaneBeforeWait` -- the lane, not this one call, owns
    // the lease from then on, so there is nothing left on `PathGate` for
    // this guard to hold across the durability wait at all. A same-Store
    // writer that arrives while this one is parked here never touches
    // `PathGate` either (it polls the lane directly), so gate.mutex being
    // free carries no priority-inversion risk the way it would have under
    // the old per-call retain/handoff design.
    const gate_mutex_free = LockProbe.acquirable(&connection.gate.mutex);
    const CatalogChange = struct {
        handle: ?*anyopaque,
        code: capi.ErrorCode = .invalid_argument,

        fn run(self: *@This()) void {
            self.code = antfly_db_add_index_json(self.handle, .fromSlice(
                "{\"name\":\"concurrent_text\",\"kind\":\"full_text\",\"config_json\":\"{}\"}",
            ));
        }
    };
    var change: CatalogChange = .{ .handle = handle };
    const catalog_thread = if (indexed and probe.hook_seen)
        std.Thread.spawn(.{}, CatalogChange.run, .{&change}) catch |err| {
            probe.proceed.set(handleLockIo());
            thread.join();
            return err;
        }
    else
        null;
    var catalog_entered = false;
    if (catalog_thread != null) {
        // The catalog call must own connection admission before the writer
        // resumes, so the test exercises the former reversed lock order.
        for (0..1000) |_| {
            if (!connection.mutex.tryLock()) {
                catalog_entered = true;
                break;
            }
            connection.mutex.unlock(handleLockIo());
            handleLockIo().sleep(.fromMilliseconds(1), .awake) catch {};
        }
    }
    probe.proceed.set(handleLockIo());
    thread.join();
    if (catalog_thread) |worker| {
        worker.join();
        try std.testing.expect(catalog_entered);
        try std.testing.expectEqual(capi.ErrorCode.ok, change.code);
    }

    try std.testing.expect(probe.hook_seen);
    try std.testing.expect(connection_mutex_free);
    try std.testing.expect(gate_mutex_free);
    try std.testing.expectEqual(capi.ErrorCode.ok, writer.code);
}

test "capi SQL preparation shares live bytes across queued connections and close" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = handleLockIo();
    var local_budget = EmbeddedSqlBudget{ .backing = a, .limit = 64 };
    try std.testing.expectError(error.SqlWorkingMemoryLimitExceeded, PreparedEmbeddedSql.init(&local_budget, "{\"statement\":\"SELECT 1\"}"));
    try std.testing.expectEqual(@as(usize, 0), local_budget.live);
    var directory = try TestDirectory.init("sql-shared-preparation");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    const options: LiteResolvedOpenOptions = .{ .no_sync = true, .profile = .hosted };
    const first = try openLiteHandleAlloc(path, options, true);
    const first_id = try publishHandle(first);
    var first_closed = false;
    defer if (!first_closed) antfly_db_close(first_id);
    const second = try openLiteHandleAlloc(path, options, false);
    const second_id = try publishHandle(second);
    defer antfly_db_close(second_id);
    const gate = first.lite_connection.?.gate;
    try std.testing.expect(gate == second.lite_connection.?.gate);
    const admission = &gate.sql_preparation;
    const payload = try a.alloc(u8, 200 * 1024);
    defer a.free(payload);
    @memset(payload, 'x');
    const large = try std.fmt.allocPrint(a, "{{\"statement\":\"SELECT $1\",\"parameters\":[\"{s}\"]}}", .{payload});
    defer a.free(large);
    const Probe = struct {
        calls: std.atomic.Value(usize) = .init(0),
        prepared: [3]std.Io.Event = @splat(.unset),
        released: std.Io.Event = .unset,
        success: [3]bool = @splat(false),
        first_live: usize = 0,
        first_peak: usize = 0,
        fn notify(ptr: *anyopaque, live: usize, peak: usize, success: bool) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const index = self.calls.fetchAdd(1, .monotonic);
            if (index >= self.prepared.len) return;
            self.success[index] = success;
            if (index == 0) {
                self.first_live = live;
                self.first_peak = peak;
            }
            self.prepared[index].set(handleLockIo());
            if (index == 0) self.released.waitUncancelable(handleLockIo());
        }
    };
    var probe: Probe = .{};
    admission.test_after_prepare = .{ .ptr = &probe, .notify = Probe.notify };
    defer admission.test_after_prepare = null;
    const Request = struct {
        id: *anyopaque,
        json: []const u8,
        result: capi.ErrorCode = .invalid_argument,
        memory_error: bool = false,
        fn run(self: *@This()) void {
            var output: capi.Buffer = .{};
            defer antfly_buffer_free(&output);
            self.result = antfly_db_sql_json(self.id, .fromSlice(self.json), &output);
            if (output.ptr) |ptr| self.memory_error = std.mem.indexOf(u8, ptr[0..output.len], "53200") != null;
        }
    };
    var requests = [_]Request{
        .{ .id = first_id, .json = large },
        .{ .id = second_id, .json = large },
        .{ .id = first_id, .json = "{\"statement\":\"SELECT 1\"}" },
    };
    var workers: [3]std.Thread = undefined;
    var started: usize = 0;
    var gate_locked = false;
    defer {
        if (gate_locked) gate.mutex.unlock(io);
        probe.released.set(io);
        for (workers[0..started]) |thread| thread.join();
    }
    workers[0] = try std.Thread.spawn(.{}, Request.run, .{&requests[0]});
    started = 1;
    probe.prepared[0].waitUncancelable(io);
    try std.testing.expect(probe.success[0]);
    try std.testing.expect(probe.first_live > payload.len);
    try std.testing.expectEqual(probe.first_live, admission.used.load(.acquire));
    // Derive the cap from measured allocator capacity, not the JSON wire size.
    // The first plan can be retried, but a second equally large plan cannot fit.
    admission.limit = probe.first_peak + probe.first_live / 4;
    gate.mutex.lockUncancelable(io);
    gate_locked = true;
    workers[1] = try std.Thread.spawn(.{}, Request.run, .{&requests[1]});
    started = 2;
    probe.prepared[1].waitUncancelable(io);
    try std.testing.expect(!probe.success[1]);
    try std.testing.expectEqual(probe.first_live, admission.used.load(.acquire));
    workers[2] = try std.Thread.spawn(.{}, Request.run, .{&requests[2]});
    started = 3;
    probe.prepared[2].waitUncancelable(io);
    try std.testing.expect(probe.success[2]);
    try std.testing.expect(admission.used.load(.acquire) <= admission.limit);
    const Closing = struct {
        id: *anyopaque,
        done: std.Io.Event = .unset,
        fn run(self: *@This()) void {
            antfly_db_close(self.id);
            self.done.set(handleLockIo());
        }
    };
    var closing: Closing = .{ .id = first_id };
    const closer = try std.Thread.spawn(.{}, Closing.run, .{&closing});
    defer {
        if (gate_locked) {
            gate.mutex.unlock(io);
            gate_locked = false;
        }
        probe.released.set(io);
        closer.join();
        first_closed = true;
    }
    const decoded = handleRegistry().decode(first_id).?;
    const slot = handleRegistry().slotFor(decoded.index).?;
    while (slot.state.load(.acquire) & 1 == 0) std.Thread.yield() catch {};
    try std.testing.expect(!closing.done.isSet());
    // Closing/stale handles are rejected before parsing or charging any bytes.
    var rejected: capi.Buffer = .{};
    defer antfly_buffer_free(&rejected);
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_sql_json(first_id, .fromSlice(large), &rejected));
    try std.testing.expectEqual(@as(usize, 3), probe.calls.load(.acquire));
    gate.mutex.unlock(io);
    gate_locked = false;
    probe.released.set(io);
    for (workers[0..started]) |thread| thread.join();
    started = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, requests[0].result);
    try std.testing.expectEqual(capi.ErrorCode.internal, requests[1].result);
    try std.testing.expect(requests[1].memory_error);
    try std.testing.expectEqual(capi.ErrorCode.ok, requests[2].result);
    try std.testing.expectEqual(@as(usize, 0), admission.used.load(.acquire));
    // Refusals are request-local; refunded capacity admits the large plan again.
    admission.test_after_prepare = null;
    var retry: Request = .{ .id = second_id, .json = large };
    retry.run();
    try std.testing.expectEqual(capi.ErrorCode.ok, retry.result);
    try std.testing.expectEqual(@as(usize, 0), admission.used.load(.acquire));
    std.debug.print("SQL_PREPARATION_ADMISSION retained_bytes={d} cap_bytes={d} rejected_large=1 admitted_small=1 refunded_bytes=all\n", .{ probe.first_live, admission.limit });
}

test "capi SQL connections share storage while session IDs and close remain independent" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("shared-lite-owner");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{directory.path()}, 0);
    defer alloc.free(path);
    const options: LiteResolvedOpenOptions = .{ .no_sync = true, .profile = .hosted, .busy_timeout_ms = 5000 };
    const first = try openLiteHandleAlloc(path, options, true);
    const first_id = try publishHandle(first);
    defer antfly_db_close(first_id);
    var second_options = options;
    second_options.busy_timeout_ms = 30000;
    const second = try openLiteHandleAlloc(path, second_options, false);
    const second_id = try publishHandle(second);
    defer antfly_db_close(second_id);
    try std.testing.expect(first.lite_connection.?.owner == second.lite_connection.?.owner);
    const generation = first.lite_connection.?.current.?;
    var first_session: u64 = 0;
    var second_session: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, @import("sql_session.zig").antfly_db_sql_session_open(first_id, &first_session));
    try std.testing.expectEqual(capi.ErrorCode.ok, @import("sql_session.zig").antfly_db_sql_session_open(second_id, &second_session));
    try std.testing.expectEqual(@as(u64, 1), first_session);
    try std.testing.expectEqual(first_session, second_session);
    for ([_][]const u8{
        \\{"statement":"CREATE TABLE numbers (n BIGINT)","session_id":1}
        ,
        \\{"statement":"BEGIN","session_id":1}
        ,
        \\{"statement":"INSERT INTO numbers (_id,n) VALUES ('row',7)","session_id":1}
        ,
    }) |request| {
        var output: capi.Buffer = .{};
        defer antfly_buffer_free(&output);
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(first_id, .fromSlice(request), &output));
    }
    const select =
        \\{"statement":"SELECT n FROM numbers","session_id":1}
    ;
    var output: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(second_id, .fromSlice(select), &output));
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, output.ptr.?[0..output.len], .{});
    try std.testing.expectEqual(@as(usize, 0), parsed.value.object.get("rows").?.array.items.len);
    parsed.deinit();
    antfly_buffer_free(&output);
    const commit =
        \\{"statement":"COMMIT","session_id":1}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(first_id, .fromSlice(commit), &output));
    antfly_buffer_free(&output);
    try std.testing.expect(second.lite_connection.?.current.? == generation);
    var cursor: u64 = 0;
    try std.testing.expectEqual(capi.ErrorCode.ok, @import("sql_cursor.zig").antfly_db_sql_open_cursor_json(second_id, .fromSlice(select), &cursor, &output));
    antfly_buffer_free(&output);
    {
        defer _ = @import("sql_cursor.zig").antfly_db_sql_close_cursor(second_id, cursor);
        const guard = enterHandle(first_id, .exclusive).?;
        defer guard.leave();
        try std.testing.expect(guard.entry_error == null);
        // A durable DROP recovery must not retire another stream's runtime.
        try std.testing.expectError(error.SqlStatementReadUnavailable, @import("tables.zig").finishDrop(guard.handle, "numbers"));
    }
    antfly_db_close(first_id);
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_sql_json(second_id, .fromSlice(select), &output));
    defer antfly_buffer_free(&output);
    parsed = try std.json.parseFromSlice(std.json.Value, alloc, output.ptr.?[0..output.len], .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed.value.object.get("rows").?.array.items.len);
}

test "capi SQL contention diagnostics preserve busy and unknown outcomes" {
    for ([_]struct { err: anyerror, code: capi.ErrorCode, state: []const u8 }{
        .{ .err = error.FileBusy, .code = .busy, .state = "55P03" },
        .{ .err = error.WouldBlock, .code = .busy, .state = "55P03" },
        .{ .err = error.OutcomeUnknown, .code = .outcome_unknown, .state = "40003" },
    }) |case| {
        var output: capi.Buffer = .{};
        defer antfly_buffer_free(&output);
        try std.testing.expectEqual(case.code, @import("sql_cursor.zig").diagnostic(case.err, &output));
        const parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, output.ptr.?[0..output.len], .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings(case.state, parsed.value.object.get("error").?.object.get("code").?.string);
    }
}

test "capi resolver invalid inline declarations reject before replay activity or catalog mutation" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("inline-resolver-preflight");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    var runtime = try db_mod.background_runtime.BackendRuntimeHandle.init(a, .{ .backend = .manual, .borrowed_io = .{ .general = std.testing.io } });
    defer runtime.deinit();
    const handle = try openLiteHandleAllocWithRuntime(a, path, .{ .no_sync = true, .profile = .hosted }, true, std.testing.io, runtime.ptr());
    const id = try publishHandle(handle);
    defer antfly_db_close(id);
    const database = handle.database();
    if (database.resolution_runtime == null) try database.initResolutionRuntime();
    const mutex = &database.resolution_runtime.?.catch_up_mutex;
    try std.testing.expect(mutex.tryLock());
    defer mutex.unlock();
    // Hold replay ownership deterministically. Validation must neither wait
    // for this gate nor activate the first resolver before rejecting the next.
    for ([_][]const u8{
        \\{"name":"second","table":"default","source_artifact":"kg","resolution_artifact":"resolved","key_template":"entity/{{ uslug _entity.text }}"}
        ,
        \\{"name":"first","table":"default","source_artifact":"kg","resolution_artifact":"other","key_template":"entity/{{ uslug _entity.text }}"}
        ,
        \\{"name":"second","table":"default","source_artifact":"kg","resolution_artifact":"other","key_template":"entity/{{ uslug _entity.text }}","labels":["person"]}
        ,
        \\42
        ,
    }) |later| {
        const request = try std.fmt.allocPrint(a,
            \\{{"name":"graph","kind":"graph","resolvers":[{{"name":"first","table":"default","source_artifact":"kg","resolution_artifact":"resolved","key_template":"entity/{{{{ uslug _entity.text }}}}","labels":["person"]}},{s}]}}
        , .{later});
        defer a.free(request);
        try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_add_index_json(id, .fromSlice(request)));
        const identities = try database.listResolverIdentities(a);
        defer a.free(identities);
        try std.testing.expectEqual(@as(usize, 0), identities.len);
    }
}

test "capi resolver replacement public wait requires serving admission after catalog commit" {
    var directory = try TestDirectory.init("replacement-public-wait-activation");
    defer directory.cleanup();
    const handle = try openDirectoryHandleAlloc(directory.path(), .{ .storage_kind = .directory, .profile = .hosted });
    const id = try publishHandle(handle);
    defer antfly_db_close(id);
    const old =
        \\{"name":"old","type":"graph","edge_types":[{"name":"R","field":"links"}]}
    ;
    const replacement =
        \\{"name":"new","type":"graph","replaces":"old","edge_types":[{"name":"R","field":"new_links"}],"wait":{"timeout_ms":0}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(old)));
    try std.testing.expectEqual(capi.ErrorCode.busy, antfly_db_add_index_json(id, .fromSlice(replacement)));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(id));

    // Recreate the interval between the catalog swap and finalization on
    // a manual owner, with no worker or sleep needed to hold that interval.
    const database = handle.database();
    const generation = database.indexGeneration("new") orelse return error.TestUnexpectedResult;
    try database.core.index_manager.markUnscopedRepairUnavailable("new");
    try database.waitGraphReplacement("new", generation, 0);
    try std.testing.expectEqual(capi.ErrorCode.busy, antfly_db_add_index_json(id, .fromSlice(replacement)));
    try std.testing.expect(database.core.index_manager.repairUnavailable("new"));

    database.core.index_manager.clearUnscopedRepairUnavailable("new");
    try std.testing.expectError(error.Cancelled, database.indexGenerationAdmitted("old", generation));
    try std.testing.expectError(error.Cancelled, database.indexGenerationAdmitted("new", generation +% 1));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(replacement)));
    try std.testing.expectEqual(generation, database.indexGeneration("new").?);
}

test "capi resolver replacement public waits retain admission generation across quanta" {
    const a = std.testing.allocator;
    for (0..4) |mode| {
        var directory = try TestDirectory.init("replacement-public-wait-generation");
        defer directory.cleanup();
        try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
        const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
        defer a.free(path);
        const handle = try openLiteHandleAlloc(path, .{ .no_sync = true, .profile = .hosted }, true);
        const id = try publishHandle(handle);
        defer antfly_db_close(id);
        const old = "{\"name\":\"old\",\"type\":\"graph\",\"edge_types\":[{\"name\":\"R\",\"field\":\"links\"}]}";
        const replacement = "{\"name\":\"new\",\"type\":\"graph\",\"replaces\":\"old\",\"edge_types\":[{\"name\":\"R\",\"field\":\"links\"}]}";
        const wait_replace = "{\"name\":\"new\",\"type\":\"graph\",\"replaces\":\"old\",\"edge_types\":[{\"name\":\"R\",\"field\":\"links\"}],\"wait\":{\"timeout_ms\":1000}}";
        const wait_join = "{\"name\":\"new\",\"type\":\"graph\",\"edge_types\":[{\"name\":\"R\",\"field\":\"links\"}],\"wait\":{\"timeout_ms\":1000}}";
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(old)));
        if (mode != 0) try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(replacement)));
        const Reuse = struct {
            var later_quantum = false;
            var calls: usize = 0;
            var original_generation: u64 = 0;
            fn hook(handle_ptr: ?*anyopaque) anyerror!void {
                calls += 1;
                {
                    const guard = enterHandle(handle_ptr, .exclusive) orelse return error.TestUnexpectedResult;
                    defer guard.leave();
                    if (guard.entry_error != null) return error.TestUnexpectedResult;
                    const database = guard.handle.database();
                    const jobs = try database.graphReplacementStatusAlloc(guard.handle.alloc);
                    defer jobs.deinit();
                    try std.testing.expectEqual(@as(usize, 1), jobs.value.len);
                    original_generation = jobs.value[0].generation;
                    if (later_quantum and calls == 1) {
                        // Hold the first quantum in backoff, without relying
                        // on corpus size, scheduler speed or thread timing.
                        var job = jobs.value[0];
                        job.retry_after_ns = @as(u64, @intCast(@max(0, std.Io.Timestamp.now(database.core.index_manager.checkpointIo(), .real).toNanoseconds()))) + 2 * std.time.ns_per_s;
                        try database.core.index_manager.saveGraphReplacementBuild(database.core.store, job);
                        return;
                    }
                }
                test_index_before_wait_quantum = null;
                var deleted = false;
                try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_cancel_replacement(handle_ptr, .fromSlice("new"), &deleted));
                try std.testing.expect(deleted);
                try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle_ptr));
                const different = "{\"name\":\"new\",\"type\":\"graph\",\"edge_types\":[{\"name\":\"R\",\"field\":\"other_links\"}]}";
                try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(handle_ptr, .fromSlice(different)));
            }
        };
        Reuse.calls = 0;
        Reuse.original_generation = 0;
        Reuse.later_quantum = mode == 3;
        test_index_before_wait_quantum = Reuse.hook;
        defer test_index_before_wait_quantum = null;
        try std.testing.expectEqual(capi.ErrorCode.cancelled, antfly_db_add_index_json(id, .fromSlice(if (mode == 2) wait_join else wait_replace)));
        try std.testing.expectEqual(@as(usize, if (mode == 3) 2 else 1), Reuse.calls);
        const guard = enterHandle(id, .read) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        const database = guard.handle.database();
        try std.testing.expect(database.indexGeneration("old") != null);
        try std.testing.expect(database.indexGeneration("new").? != Reuse.original_generation);
    }
}

comptime {
    @import("exports.zig").publish(@This(), &.{
        "antfly_last_error_outcome_receipt",
        "antfly_db_batch_json_with_receipt",
        "antfly_db_batch_with_receipt",
        "antfly_db_outcome_receipt_status",
        "antfly_db_outcome_receipt_forget",
        "antfly_db_memory_json",
        "antfly_db_open",
        "antfly_db_close",
        "antfly_threading_mode",
        "antfly_abi_version",
        "antfly_open_options_size",
        "antfly_last_error_detail",
        "antfly_last_error_code",
        "antfly_error_code_name",
        "antfly_error_code_description",
        "antfly_open_options_init",
        "antfly_db_open_with_options",
        "antfly_db_open_with_keyring",
        "antfly_db_create_with_options",
        "antfly_lite_open_with_keyring",
        "antfly_lite_create_with_keyring",
        "antfly_lite_open",
        "antfly_lite_create",
        "antfly_lite_open_hosted",
        "antfly_lite_create_hosted",
        "antfly_lite_open_readonly",
        "antfly_lite_open_status_only",
        "antfly_db_capabilities_json",
        "antfly_db_status_json",
        "antfly_db_backup",
        "antfly_db_backup_json",
        "antfly_db_backup_file",
        "antfly_db_import_backup_file",
        "antfly_db_backup_encrypted_file",
        "antfly_db_import_encrypted_file",
        "antfly_db_import_encrypted_file_pinned",
        "antfly_db_import_backup",
        "antfly_restore_backup_json",
        "antfly_restore_backup_file_json",
        "antfly_lite_check_json",
        "antfly_lite_check_file_json",
        "antfly_lite_copy_stable_snapshot_json",
        "antfly_lite_copy_stable_snapshot_file_json",
        "antfly_lite_compact_json",
        "antfly_lite_vacuum_json",
        "antfly_db_replay_generated_enrichments_json",
        "antfly_db_set_readable_lease_hook",
        "antfly_buffer_free",
        "antfly_buffer_free_zero",
        "antfly_dense_search_result_free",
        "antfly_packed_dense_search_result_free",
        "antfly_scan_hash_result_free",
        "antfly_db_begin_transaction_with_id",
        "antfly_db_write_transaction",
        "antfly_db_batch",
        "antfly_db_batch_json",
        "antfly_db_batch_wire",
        "antfly_db_batch_wire_with_receipt",
        "antfly_db_resolve_intents",
        "antfly_db_get_transaction_status",
        "antfly_db_get_commit_version",
        "antfly_db_get_timestamp",
        "antfly_db_lookup_json",
        "antfly_db_get_raw",
        "antfly_db_lookup_artifact_json",
        "antfly_decode_artifact_id_json",
        "antfly_db_get_schema_json",
        "antfly_db_set_schema_json",
        "antfly_db_run_until_idle",
        "antfly_db_run_until_idle_json",
        "antfly_db_pending_work_stats_json",
        "antfly_db_artifact_origin_counts_json",
        "antfly_db_update_range",
        "antfly_db_get_range_json",
        "antfly_db_get_split_state_json",
        "antfly_db_set_split_state_json",
        "antfly_db_clear_split_state",
        "antfly_db_get_split_delta_seq",
        "antfly_db_get_split_delta_final_seq",
        "antfly_db_set_split_delta_final_seq",
        "antfly_db_clear_split_delta_final_seq",
        "antfly_db_list_split_delta_entries_after_json",
        "antfly_db_clear_split_delta_entries",
        "antfly_db_list_indexes_json",
        "antfly_db_list_enrichments_json",
        "antfly_db_scan_json",
        "antfly_db_scan_hashes",
        "antfly_db_stats_json",
        "antfly_db_sql_json",
        "antfly_db_search_json",
        "antfly_db_search_dense",
        "antfly_db_search_dense_profile",
        "antfly_db_dense_noop",
        "antfly_db_dense_fixed_packed_result",
        "antfly_db_search_dense_wire",
        "antfly_db_search_dense_wire_profile",
        "antfly_db_search_text_match",
        "antfly_db_search_text_match_wire",
        "antfly_db_search_text_term_wire",
        "antfly_db_search_text_match_phrase_wire",
        "antfly_db_search_hits_json",
        "antfly_db_execute_graph_queries_json",
        "antfly_db_aggregate_hits_json",
        "antfly_db_render_resolver_key_json",
        "antfly_db_resolve_query_json",
        "antfly_db_merge_resolver_keys_json",
        "antfly_db_unmerge_resolver_key_json",
        "antfly_db_suppress_resolver_keys_json",
        "antfly_db_unsuppress_resolver_key_json",
        "antfly_db_resolver_curation_json",
        "antfly_db_resolver_reviews_json",
        "antfly_db_curate_entity_json",
        "antfly_db_propose_curation_json",
        "antfly_db_list_curation_proposals_json",
        "antfly_db_get_curation_proposal_json",
        "antfly_db_decide_curation_proposal_json",
        "antfly_db_entity_merge_json",
        "antfly_db_entity_unmerge_json",
        "antfly_db_entity_suppress_json",
        "antfly_db_entity_unsuppress_json",
        "antfly_db_entity_redirects_json",
        "antfly_db_list_resolver_identities_json",
        "antfly_db_drop_resolver_identity",
        "antfly_db_set_resolver_namespace_json",
        "antfly_db_add_index_json",
        "antfly_db_cancel_replacement",
        "antfly_db_delete_index",
        "antfly_db_add_enrichment_json",
        "antfly_db_delete_enrichment",
        "antfly_db_get_edges_json",
        "antfly_db_traverse_edges_json",
        "antfly_db_get_neighbors_json",
        "antfly_db_find_shortest_path_json",
        "antfly_db_find_k_shortest_paths_json",
        "antfly_db_match_pattern_json",
        "antfly_db_create_shadow_index_manager",
        "antfly_db_close_shadow_index_manager",
        "antfly_db_get_shadow_index_dir",
        "antfly_db_find_median_key",
        "antfly_db_split",
        "antfly_db_finalize_split",
        "antfly_db_snapshot",
    });
}

test "inline resolver replacement C API admits the same public name with fresh artifacts" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("inline-resolver-public-replacement");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    const handle = try openLiteHandleAlloc(path, .{ .no_sync = true, .profile = .native }, true);
    const id = try publishHandle(handle);
    defer antfly_db_close(id);
    const old =
        \\{"name":"old","kind":"graph","config_json":{"artifact":{"name":"kg_v1","kind":"asset","source":{"type":"field","value":"kg"},"content_type":"application/json"},"source":{"artifact":"kg_v1","format":"extraction_graph","mention_edge_type":"mentions"},"edge_types":[{"name":"mentions"}],"resolvers":[{"name":"concepts","table":"default","source_artifact":"kg_v1","resolution_artifact":"resolved_v1","key_template":"entity/{{ slug _entity.text }}","promote":false}]}}
    ;
    const next =
        \\{"name":"new","kind":"graph","replaces":"old","config_json":{"artifact":{"name":"kg_v2","kind":"asset","source":{"type":"field","value":"kg"},"content_type":"application/json"},"source":{"artifact":"kg_v2","format":"extraction_graph","mention_edge_type":"mentions"},"edge_types":[{"name":"mentions"}],"resolvers":[{"name":"concepts","table":"default","source_artifact":"kg_v2","resolution_artifact":"resolved_v2","key_template":"entity/{{ uslug _entity.text }}","promote":false}]}}
    ;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(old)));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(next)));
    // An identical pending admission joins its durable generation.
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(next)));
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(id));
    {
        const guard = enterHandle(id, .read) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        try std.testing.expect(guard.entry_error == null);
        const database = guard.handle.database();
        const resolvers = try database.listResolvers(a);
        defer {
            for (resolvers) |*cfg| cfg.deinit(a);
            a.free(resolvers);
        }
        try std.testing.expectEqual(@as(usize, 1), resolvers.len);
        try std.testing.expectEqualStrings("concepts", resolvers[0].name);
        try std.testing.expectEqualStrings("kg_v2", resolvers[0].source_artifact);
        try std.testing.expectEqualStrings("resolved_v2", resolvers[0].resolution_artifact);
        try std.testing.expectEqualStrings("entity/{{ uslug _entity.text }}", resolvers[0].key_template);
        try std.testing.expect(database.indexGeneration("old") == null);
    }
    // Replaying the declarative config after activation remains idempotent.
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_add_index_json(id, .fromSlice(next)));
}

test "capi native memory persists receipts and forgetting across reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-reopen");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    const Call = struct {
        fn call(handle: ?*anyopaque, body: []const u8) ![]u8 {
            var output: capi.Buffer = .{};
            const code = antfly_db_memory_json(handle, .fromSlice("personal"), .fromSlice(body), &output);
            if (code != .ok) std.debug.print("memory C ABI: {s}\n", .{std.mem.span(capi.lastErrorDetail())});
            try std.testing.expectEqual(capi.ErrorCode.ok, code);
            defer std.heap.c_allocator.free(output.ptr.?[0..output.len]);
            return std.testing.allocator.dupe(u8, output.ptr.?[0..output.len]);
        }
    };
    const create = try Call.call(id, "{\"action\":\"create\",\"idempotency_key\":\"create\"}");
    defer a.free(create);
    var deep: std.ArrayList(u8) = .empty;
    defer deep.deinit(a);
    try deep.appendSlice(a, "{\"action\":\"observe\",\"idempotency_key\":\"deep-rejection\",\"body\":{\"unknown\":");
    try deep.appendNTimes(a, '[', 6000);
    try deep.appendSlice(a, "1e100000");
    try deep.appendNTimes(a, ']', 6000);
    try deep.appendSlice(a, "}}");
    var rejected_deep: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_memory_json(id, .fromSlice("personal"), .fromSlice(deep.items), &rejected_deep));
    defer antfly_buffer_free(&rejected_deep);
    const observe = try Call.call(id,
        \\{"action":"observe","idempotency_key":"evidence","body":{"evidence":[{"id":"e1","source_id":"note","source_version":"1","text":"Use Terraform"}],"assertions":[{"id":"a1","subject":"deploy","predicate":"tool","value":"Terraform","statement":"Use Terraform","evidence":[{"id":"e1"}]}]}}
    );
    defer a.free(observe);
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    const recalled = try Call.call(id, "{\"action\":\"recall\",\"body\":{\"query\":\"Terraform\",\"token_budget\":8192}}");
    defer a.free(recalled);
    try std.testing.expect(std.mem.indexOf(u8, recalled, "Use Terraform") != null);
    const forgotten = try Call.call(id, "{\"action\":\"forget\",\"idempotency_key\":\"forget\",\"body\":{\"evidence_ids\":[\"e1\"]}}");
    defer a.free(forgotten);
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    const hidden = try Call.call(id, "{\"action\":\"recall\",\"body\":{\"query\":\"Terraform\",\"token_budget\":8192}}");
    defer a.free(hidden);
    try std.testing.expect(std.mem.indexOf(u8, hidden, "Use Terraform") == null);
    // Physical retirement, not only the evidence fence, survives native reopen.
    for (0..10) |i| {
        const body = try std.fmt.allocPrint(a, "{{\"action\":\"advance\",\"idempotency_key\":\"cleanup-{d}\"}}", .{i});
        defer a.free(body);
        const cleaned = try Call.call(id, body);
        a.free(cleaned);
    }
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    const fresh = try Call.call(id,
        \\{"action":"observe","idempotency_key":"fresh","body":{"evidence":[{"id":"e2","source_id":"fresh","source_version":"1","text":"New fact"}]}}
    );
    defer a.free(fresh);
    var output: capi.Buffer = .{};
    const reused = antfly_db_memory_json(id, .fromSlice("personal"), .fromSlice(
        \\{"action":"assertions","idempotency_key":"reuse","body":{"assertions":[{"id":"a1","subject":"other","predicate":"tool","value":"Other","statement":"Different assertion under a retired ID","evidence":[{"id":"e2"}]}]}}
    ), &output);
    defer if (output.ptr) |ptr| std.heap.c_allocator.free(ptr[0..output.len]);
    try std.testing.expect(reused != .ok);
    try std.testing.expect(std.mem.indexOf(u8, std.mem.span(capi.lastErrorDetail()), "MemoryForgotten") != null);
}

test "capi native memory decision explanation provenance survives reopen and scrubbing" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-decision-reopen");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    const Calls = struct {
        fn validate(_: *anyopaque, _: @import("../memory/service.zig").types.Config) !void {}
        fn decide(_: *anyopaque, alloc: Allocator, config: @import("../memory/service.zig").types.Config, incoming: @import("../memory/service.zig").types.Assertion, prior: []const @import("../memory/service.zig").types.StoredAssertion) !@import("../memory/service.zig").types.ReconciliationDecision {
            if (std.mem.eql(u8, config.policy_version, "v2")) return .{ .supersedes = &.{}, .reason = try alloc.dupe(u8, incoming.reconciliation_reason orelse "No replacement") };
            return .{ .supersedes = try alloc.dupe([]const u8, &.{prior[0].assertion.id}), .reason = try std.fmt.allocPrint(alloc, "Replaces {s}", .{prior[0].assertion.statement}) };
        }
        fn call(handle: ?*anyopaque, body: []const u8) ![]u8 {
            var output: capi.Buffer = .{};
            const code = antfly_db_memory_json(handle, .fromSlice("personal"), .fromSlice(body), &output);
            if (code != .ok) std.debug.print("memory C ABI: {s}\n", .{std.mem.span(capi.lastErrorDetail())});
            try std.testing.expectEqual(capi.ErrorCode.ok, code);
            defer std.heap.c_allocator.free(output.ptr.?[0..output.len]);
            return std.testing.allocator.dupe(u8, output.ptr.?[0..output.len]);
        }
    };
    {
        // Inject the test decider only; persistence and subsequent public reads
        // use the real native table adapter and C ABI across fresh handles.
        const guard = enterHandle(id, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        try std.testing.expect(guard.entry_error == null);
        const owner = guard.handle.parent_handle orelse guard.handle;
        try @import("tables.zig").create(owner, "memory_personal", "{}", true);
        const engine = @import("../memory/engine.zig");
        const context: engine.service.Context = .{ .space = "personal", .principal = "embedded", .admin = true, .now_ms = 1 };
        var adapter: engine.Native(db_mod.DB) = .{ .db = try @import("tables.zig").get(owner, "memory_personal"), .context = context };
        var backend = adapter.backend();
        backend.decide = Calls.decide;
        backend.validate_models = Calls.validate;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const alloc = arena.allocator();
        var service: engine.service.Service = .{ .backend = backend, .context = context };
        _ = try service.execute(alloc, .create, "", "{\"features\":{\"reconciliation\":\"model\"},\"models\":{\"decider\":{\"provider\":\"fixture\",\"model\":\"decider\",\"revision\":\"v1\"}},\"predicates\":[{\"name\":\"credential\",\"cardinality\":\"one\"}]}", "create");
        service.context.now_ms = 2;
        _ = try service.execute(alloc, .observe, "", "{\"evidence\":[{\"id\":\"old-source\",\"source_id\":\"old\",\"source_version\":\"1\",\"text\":\"Retired secret\"},{\"id\":\"new-source\",\"source_id\":\"new\",\"source_version\":\"1\",\"text\":\"Rotated\"}]}", "evidence");
        service.context.now_ms = 3;
        _ = try service.execute(alloc, .assertions, "", "{\"assertions\":[{\"id\":\"old\",\"subject\":\"production\",\"predicate\":\"credential\",\"value\":\"old\",\"statement\":\"Retired secret\",\"evidence\":[{\"id\":\"old-source\"}]}]}", "old");
        service.context.now_ms = 4;
        _ = try service.execute(alloc, .assertions, "", "{\"assertions\":[{\"id\":\"new\",\"subject\":\"production\",\"predicate\":\"credential\",\"value\":\"new\",\"statement\":\"Rotated\",\"evidence\":[{\"id\":\"new-source\"}]}]}", "new");
        service.context.now_ms = 5;
        const memory_types = engine.service.types;
        const competitor: memory_types.Assertion = .{ .id = "competitor-41", .subject = "production", .predicate = "credential", .value = "third", .statement = "Independent third value", .stability = .provisional, .evidence = &.{.{ .id = "new-source" }} };
        _ = try service.execute(alloc, .assertions, "", try std.json.Stringify.valueAlloc(alloc, .{ .assertions = &.{competitor} }, .{}), "competitor");
        const current = try std.json.parseFromSliceLeaky(memory_types.StoredAssertion, alloc, try service.execute(alloc, .get, competitor.id, "{}", ""), .{});
        const correction: memory_types.Correction = .{ .id = competitor.id, .expected_revision = current.revision, .lifecycle = .active, .stability = .settled, .reason = "Verified", .evidence = &.{.{ .id = "new-source" }} };
        _ = try service.execute(alloc, .correct, "", try std.json.Stringify.valueAlloc(alloc, correction, .{}), "settle");
        const inspected = try std.json.parseFromSliceLeaky(memory_types.Inspection, alloc, try service.execute(alloc, .inspect, "", "{}", ""), .{});
        var config = inspected.state.config;
        config.policy_version = "v2";
        service.context.now_ms = 6;
        _ = try service.execute(alloc, .configure, "", try std.json.Stringify.valueAlloc(alloc, .{ .expected_revision = inspected.state.revision, .config = config }, .{}), "rebuild");
    }
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    const before = try Calls.call(id, "{\"action\":\"get\",\"id\":\"new\"}");
    defer a.free(before);
    try std.testing.expect(std.mem.indexOf(u8, before, "Retired secret") != null);
    const forgotten = try Calls.call(id, "{\"action\":\"forget\",\"idempotency_key\":\"forget\",\"body\":{\"evidence_ids\":[\"old-source\"]}}");
    a.free(forgotten);
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    for (0..12) |i| {
        const body = try std.fmt.allocPrint(a, "{{\"action\":\"advance\",\"idempotency_key\":\"scrub-{d}\"}}", .{i});
        defer a.free(body);
        const output = try Calls.call(id, body);
        a.free(output);
    }
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    const after = try Calls.call(id, "{\"action\":\"get\",\"id\":\"new\"}");
    defer a.free(after);
    try std.testing.expect(std.mem.indexOf(u8, after, "Retired secret") == null);
    try std.testing.expect(std.mem.indexOf(u8, after, "Rotated") != null);
    const history = try Calls.call(id, "{\"action\":\"history\",\"id\":\"new\"}");
    defer a.free(history);
    try std.testing.expect(std.mem.indexOf(u8, history, "Retired secret") == null);
}

fn nativeMemoryTestCall(handle: ?*anyopaque, alloc: Allocator, principal: []const u8, action: @import("../memory/service.zig").Action, body: anytype, token: []const u8, name: []const u8) ![]const u8 {
    const request = try std.json.Stringify.valueAlloc(alloc, .{ .action = action, .principal = principal, .id = name, .body = if (@TypeOf(body) == @TypeOf(.{})) @as(struct {}, .{}) else body, .idempotency_key = token }, .{});
    var output: capi.Buffer = .{};
    const code = antfly_db_memory_json(handle, .fromSlice("personal"), .fromSlice(request), &output);
    if (code != .ok) std.debug.print("memory C ABI: {s}\n", .{std.mem.span(capi.lastErrorDetail())});
    try std.testing.expectEqual(capi.ErrorCode.ok, code);
    defer std.heap.c_allocator.free(output.ptr.?[0..output.len]);
    return alloc.dupe(u8, output.ptr.?[0..output.len]);
}

test "capi native memory source authority preserves identity and forget fences across reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-authority-reopen");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const memory = @import("../memory/service.zig");
    for (0..3) |mode| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const alloc = arena.allocator();
        const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db-{d}.aflite", .{ directory.path(), mode }, 0);
        var id: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
        defer if (id != null) antfly_db_close(id);
        const rules = [_]memory.types.SourceRule{ .{ .source_id = "high", .principal = if (mode == 0) "bob" else "alice", .producer = "connector", .authority = 100 }, .{ .source_id = "new", .principal = "bob", .producer = "connector", .authority = 10 } };
        var config: memory.types.Config = .{ .features = .{ .reconciliation = .deterministic }, .predicates = &.{.{ .name = "deployment", .cardinality = .one }}, .source_rules = if (mode == 0) &.{} else &rules };
        _ = try nativeMemoryTestCall(id, alloc, "alice", .create, config, "create", "");
        const sources = [_]memory.types.Evidence{
            .{ .id = "high", .source_id = "high", .source_version = "1", .producer = "connector", .text = "Helm", .visibility = .team },
            .{ .id = "low", .source_id = "low", .source_version = "1", .text = "Helm", .visibility = .team },
        };
        _ = try nativeMemoryTestCall(id, alloc, "alice", .observe, .{ .evidence = &sources }, "old-sources", "");
        const new_source: memory.types.Evidence = .{ .id = "new", .source_id = "new", .source_version = "1", .producer = "connector", .text = "Terraform", .visibility = .team };
        _ = try nativeMemoryTestCall(id, alloc, "bob", .observe, .{ .evidence = &.{new_source} }, "new-source", "");
        const old: memory.types.Assertion = .{ .id = "old", .subject = "production", .predicate = "deployment", .value = "Helm", .statement = "Helm", .visibility = .team, .valid_from = 100, .evidence = &.{.{ .id = "high" }}, .support_sets = &.{.{ .evidence = &.{.{ .id = "low" }} }} };
        _ = try nativeMemoryTestCall(id, alloc, "alice", .assertions, .{ .assertions = &.{old} }, "old", "");
        if (mode != 0) _ = try nativeMemoryTestCall(id, alloc, "alice", .forget, .{ .source_ids = &[_][]const u8{"high"} }, "forget", "");
        antfly_db_close(id);
        id = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
        if (mode == 0) {
            const inspected = try std.json.parseFromSliceLeaky(memory.types.Inspection, alloc, try nativeMemoryTestCall(id, alloc, "alice", .inspect, .{}, "", ""), .{});
            config.source_rules = &rules;
            _ = try nativeMemoryTestCall(id, alloc, "alice", .configure, .{ .expected_revision = inspected.state.revision, .config = config }, "policy", "");
        } else if (mode == 2) {
            for (0..16) |step| _ = try nativeMemoryTestCall(id, alloc, "alice", .advance, .{}, try std.fmt.allocPrint(alloc, "cleanup-{d}", .{step}), "");
            antfly_db_close(id);
            id = null;
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
        }
        const new: memory.types.Assertion = .{ .id = "new", .subject = "production", .predicate = "deployment", .value = "Terraform", .statement = "Terraform", .visibility = .team, .valid_from = 200, .evidence = &.{.{ .id = "new" }} };
        _ = try nativeMemoryTestCall(id, alloc, "bob", .assertions, .{ .assertions = &.{new} }, "new", "");
        const result = try std.json.parseFromSliceLeaky(memory.types.StoredAssertion, alloc, try nativeMemoryTestCall(id, alloc, "bob", .get, .{}, "", "new"), .{});
        try std.testing.expectEqual(memory.types.Lifecycle.active, result.lifecycle);
    }
}

test "capi native memory temporal dependencies preserve history and reconciliation through maintenance and reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-temporal-reopen");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const memory = @import("../memory/service.zig");
    for ([_]bool{ false, true }) |maintain| for ([_]bool{ false, true }) |dated| {
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const alloc = arena.allocator();
        const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db-{}-{}.aflite", .{ directory.path(), maintain, dated }, 0);
        var id: ?*anyopaque = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
        defer if (id != null) antfly_db_close(id);
        const config: memory.types.Config = .{ .retention_ms = std.math.maxInt(u64), .features = .{ .reconciliation = .deterministic }, .predicates = &.{.{ .name = "deployment", .cardinality = .one }}, .source_rules = &.{ .{ .source_id = "high", .principal = "alice", .authority = 100 }, .{ .source_id = "new", .principal = "alice", .authority = 10 } } };
        _ = try nativeMemoryTestCall(id, alloc, "alice", .create, config, "create", "");
        const sources = [_]memory.types.Evidence{
            .{ .id = "high", .source_id = "high", .source_version = "1", .text = "Helm" },
            .{ .id = "low", .source_id = "low", .source_version = "1", .text = "Premise" },
            .{ .id = "new", .source_id = "new", .source_version = "1", .text = "Terraform" },
        };
        _ = try nativeMemoryTestCall(id, alloc, "alice", .observe, .{ .evidence = &sources }, "evidence", "");
        const parent: memory.types.Assertion = .{ .id = "parent", .subject = "premise", .predicate = "status", .value = "old", .statement = "Old premise", .valid_from = 100, .valid_to = 1000, .evidence = &.{.{ .id = "low" }} };
        _ = try nativeMemoryTestCall(id, alloc, "alice", .assertions, .{ .assertions = &.{parent} }, "parent", "");
        const old: memory.types.Assertion = .{ .id = "old", .subject = "production", .predicate = "deployment", .value = "Helm", .statement = "Helm", .valid_from = 100, .evidence = &.{.{ .id = "high" }}, .depends_on = &.{"parent"} };
        _ = try nativeMemoryTestCall(id, alloc, "alice", .assertions, .{ .assertions = &.{old} }, "old", "");
        var leaf = old;
        leaf.id = "leaf";
        leaf.subject = "leaf";
        leaf.predicate = "observation";
        leaf.depends_on = &.{"old"};
        _ = try nativeMemoryTestCall(id, alloc, "alice", .assertions, .{ .assertions = &.{leaf} }, "leaf", "");
        var next = parent;
        next.id = "parent-next";
        next.value = "new";
        next.statement = "New premise";
        next.valid_from = if (dated) 300 else null;
        next.valid_to = null;
        next.supersedes = &.{"parent"};
        _ = try nativeMemoryTestCall(id, alloc, "alice", .assertions, .{ .assertions = &.{next} }, "next", "");
        antfly_db_close(id);
        id = null;
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
        const inspected = try std.json.parseFromSliceLeaky(memory.types.Inspection, alloc, try nativeMemoryTestCall(id, alloc, "alice", .inspect, .{}, "", ""), .{});
        try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), inspected.state.config.retention_ms);
        if (maintain) {
            // Exercise actual maintenance, then stop at the durable scheduler's
            // idle boundary rather than committing 24 mostly empty receipts.
            // Keep the bound: unfinished work must fail instead of being hidden
            // by the historical reads below.
            for (0..24) |step| {
                _ = try nativeMemoryTestCall(id, alloc, "alice", .advance, .{}, try std.fmt.allocPrint(alloc, "maintenance-{d}", .{step}), "");
                const guard = enterHandle(id, .exclusive) orelse return error.TestUnexpectedResult;
                defer guard.leave();
                try std.testing.expect(guard.entry_error == null);
                const owner = guard.handle.parent_handle orelse guard.handle;
                const now: i64 = @intCast(@import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms);
                var adapter: @import("../memory/engine.zig").Native(db_mod.DB) = .{
                    .db = try @import("tables.zig").get(owner, "memory_personal"),
                    .context = .{ .space = "personal", .principal = "alice", .admin = true, .now_ms = now },
                };
                const backend = adapter.backend();
                const control = (try backend.get(backend.ptr, alloc, "control")) orelse return error.TestUnexpectedResult;
                const state = try std.json.parseFromSliceLeaky(memory.types.State, alloc, control.json, .{});
                if (try @import("../memory/scheduling.zig").maintenanceKind(backend, alloc, now, state) == .idle) break;
            } else return error.TestUnexpectedResult;
            antfly_db_close(id);
            id = null;
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
        }
        for ([_]memory.Action{ .list, .recall }) |action| for ([_][]const u8{ "production", "leaf" }) |subject| {
            for ([_]i64{ 200, 400 }) |valid| {
                const raw = try nativeMemoryTestCall(id, alloc, "alice", action, .{ .subject = subject, .valid_at = valid, .token_budget = @as(u32, 8192) }, "", "");
                const page = try std.json.parseFromSliceLeaky(std.json.Value, alloc, raw, .{});
                try std.testing.expectEqual(@as(usize, if (dated and valid == 200) 1 else 0), page.object.get("items").?.array.items.len);
            }
        };
        const claim: memory.types.Assertion = .{ .id = "new", .subject = "production", .predicate = "deployment", .value = "Terraform", .statement = "Terraform", .valid_from = 200, .evidence = &.{.{ .id = "new" }} };
        _ = try nativeMemoryTestCall(id, alloc, "alice", .assertions, .{ .assertions = &.{claim} }, "new", "");
        const result = try std.json.parseFromSliceLeaky(memory.types.StoredAssertion, alloc, try nativeMemoryTestCall(id, alloc, "alice", .get, .{}, "", "new"), .{});
        try std.testing.expectEqual(if (dated) memory.types.Lifecycle.disputed else .active, result.lifecycle);
    };
}

test "capi lite standalone snapshots retain one catalog authority across embedded edits" {
    const alloc = std.testing.allocator;
    var directory = try TestDirectory.init("standalone-catalog-authority");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const source = try std.fmt.allocPrintSentinel(alloc, "{s}/source.aflite", .{directory.path()}, 0);
    defer alloc.free(source);
    const snapshot = try std.fmt.allocPrintSentinel(alloc, "{s}/snapshot.aflite", .{directory.path()}, 0);
    defer alloc.free(snapshot);
    {
        var lite = try antfly.lite.connection.Connection.create(alloc, source, true);
        defer lite.close();
        try lite.db.setSchemaJson(alloc, antfly.public_api.tables.default_schema_json);
        try lite.backend.adoptEmbeddedRootAsNamespace("group-42/table-db");
        try lite.backend.markStandaloneArtifact();
        _ = try lite.backend.copyStableSnapshot(snapshot, false);
    }
    // Exercise the public connection/refresh path, including a snapshot reopen.
    for ([_][:0]const u8{ source, snapshot }) |path| {
        const handle = try openLiteHandleAlloc(path, .{ .no_sync = true, .profile = .hosted }, false);
        const id = try publishHandle(handle);
        defer antfly_db_close(id);
        const schema = "{\"version\":0}";
        try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_set_schema_json(id, .fromSlice(schema)));
        try std.testing.expect(std.mem.indexOf(u8, std.mem.span(capi.lastErrorDetail()), "owned by standalone") != null);
        try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_add_index_json(id, .fromSlice("{\"name\":\"other\",\"type\":\"full_text\"}")));
        var removed = false;
        try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_delete_index(id, .fromSlice("full_text_index_v0"), &removed));
        try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_add_enrichment_json(id, .fromSlice("{\"name\":\"chunks\",\"kind\":\"chunk\",\"field\":\"body\",\"chunk_size\":8}")));
        try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_delete_enrichment(id, .fromSlice("chunk"), .fromSlice("chunks"), &removed));
        try std.testing.expectEqual(capi.ErrorCode.unsupported, @import("tables.zig").antfly_db_create_table_json(id, .fromSlice("other"), .fromSlice(schema)));
        var output: capi.Buffer = .{};
        defer antfly_buffer_free(&output);
        for ([_][]const u8{
            "{\"statement\":\"CREATE TABLE other (n BIGINT)\"}",
            "{\"statement\":\"DROP TABLE other\"}",
        }) |request| {
            try std.testing.expectEqual(capi.ErrorCode.unsupported, antfly_db_sql_json(id, .fromSlice(request), &output));
            antfly_buffer_free(&output);
            var cursor: u64 = 0;
            try std.testing.expectEqual(capi.ErrorCode.unsupported, @import("sql_cursor.zig").antfly_db_sql_open_cursor_json(id, .fromSlice(request), &cursor, &output));
            try std.testing.expectEqual(@as(u64, 0), cursor);
            antfly_buffer_free(&output);
        }
        const batch = "{\"inserts\":{\"edited-offline\":{\"body\":\"portable document edit\"}},\"sync_level\":\"write\"}";
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_batch_json(id, .fromSlice(batch), &output));
        antfly_buffer_free(&output);
        try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_get_schema_json(id, &output));
        try std.testing.expectEqualStrings(antfly.public_api.tables.default_schema_json, output.ptr.?[0..output.len]);
    }
}

test "capi native memory curation content is physically scrubbed across reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-curation-reopen");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{directory.path()}, 0);
    const memory = @import("../memory/service.zig");
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    _ = try nativeMemoryTestCall(id, alloc, "alice", .create, memory.types.Config{ .retention_ms = std.math.maxInt(u64) }, "create", "");
    const evidence: memory.types.Evidence = .{ .id = "identity", .source_id = "identity-note", .source_version = "1", .text = "Identity evidence" };
    const entities: []const memory.types.Entity = &.{
        .{ .id = "left", .name = "Left", .evidence = &.{.{ .id = "identity" }} },
        .{ .id = "right", .name = "Right", .evidence = &.{.{ .id = "identity" }} },
    };
    _ = try nativeMemoryTestCall(id, alloc, "alice", .observe, .{ .evidence = &.{evidence}, .entities = entities }, "entities", "");
    _ = try nativeMemoryTestCall(id, alloc, "alice", .curate_entity, memory.types.EntityCorrection{ .action = .merge, .from = "left", .to = "right", .expected_revision = 3, .reason = "PRIVATE_CURATOR_REASON" }, "merge", "");
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    _ = try nativeMemoryTestCall(id, alloc, "alice", .forget, .{ .all = true }, "forget", "");
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    for (0..24) |step| _ = try nativeMemoryTestCall(id, alloc, "alice", .advance, .{}, try std.fmt.allocPrint(alloc, "cleanup-{d}", .{step}), "");
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    const guard = enterHandle(id, .exclusive) orelse return error.TestUnexpectedResult;
    defer guard.leave();
    try std.testing.expect(guard.entry_error == null);
    const owner = guard.handle.parent_handle orelse guard.handle;
    var adapter: @import("../memory/engine.zig").Native(db_mod.DB) = .{
        .db = try @import("tables.zig").get(owner, "memory_personal"),
        .context = .{ .space = "personal", .principal = "alice", .admin = true, .now_ms = 1 },
    };
    const backend = adapter.backend();
    try std.testing.expect(try backend.get(backend.ptr, alloc, "forgotten-all") != null);
    try std.testing.expect(try backend.get(backend.ptr, alloc, "cleanup") == null);
    try std.testing.expect(try backend.get(backend.ptr, alloc, "entity-policy") == null);
    try std.testing.expectEqual(@as(usize, 0), (try backend.scan(backend.ptr, alloc, "entity-curation/", null, 256)).rows.len);
    var cursor: ?[]const u8 = null;
    while (true) {
        const page = try backend.scan(backend.ptr, alloc, "", cursor, 256);
        for (page.rows) |row| try std.testing.expect(std.mem.indexOf(u8, row.json, "PRIVATE_CURATOR_REASON") == null);
        cursor = page.next;
        if (cursor == null) break;
    }
}

test "capi native memory outcome conflicts and retirement fences survive reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-outcome-reopen");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{directory.path()}, 0);
    const memory = @import("../memory/service.zig");
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    _ = try nativeMemoryTestCall(id, alloc, "alice", .create, memory.types.Config{ .retention_ms = std.math.maxInt(u64) }, "create", "");
    const evidence: memory.types.Evidence = .{ .id = "e", .source_id = "source", .source_version = "1", .text = "Task evidence" };
    _ = try nativeMemoryTestCall(id, alloc, "alice", .observe, .{ .evidence = &.{evidence} }, "evidence", "");
    const claim: memory.types.Assertion = .{ .id = "claim", .subject = "s", .predicate = "p", .value = "v", .statement = "Task assertion", .evidence = &.{.{ .id = "e" }} };
    _ = try nativeMemoryTestCall(id, alloc, "alice", .assertions, .{ .assertions = &.{claim} }, "claim", "");
    const outcome: memory.types.Outcome = .{ .id = "result", .task_id = "task", .success = true, .used_memory_ids = &.{"claim"}, .detail = "PRIVATE_FEEDBACK" };
    _ = try nativeMemoryTestCall(id, alloc, "alice", .outcome, outcome, "outcome", "");
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    var changed = outcome;
    changed.success = false;
    const conflicting = try std.json.Stringify.valueAlloc(alloc, .{ .action = "outcome", .principal = "alice", .body = changed, .idempotency_key = "changed" }, .{});
    var output: capi.Buffer = .{};
    try std.testing.expectEqual(capi.ErrorCode.version_conflict, antfly_db_memory_json(id, .fromSlice("personal"), .fromSlice(conflicting), &output));
    try std.testing.expect(std.mem.indexOf(u8, std.mem.span(capi.lastErrorDetail()), "MemoryOutcomeConflict") != null);
    _ = try nativeMemoryTestCall(id, alloc, "alice", .forget, .{ .source_ids = &[_][]const u8{"source"} }, "forget", "");
    for (0..20) |step| _ = try nativeMemoryTestCall(id, alloc, "alice", .advance, .{}, try std.fmt.allocPrint(alloc, "cleanup-{d}", .{step}), "");
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    changed.used_memory_ids = &.{};
    const reuse = try std.json.Stringify.valueAlloc(alloc, .{ .action = "outcome", .principal = "alice", .body = changed, .idempotency_key = "reuse" }, .{});
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_memory_json(id, .fromSlice("personal"), .fromSlice(reuse), &output));
    try std.testing.expect(std.mem.indexOf(u8, std.mem.span(capi.lastErrorDetail()), "MemoryForgotten") != null);
    // A new ID with no citations must also respect the permanent global fence.
    _ = try nativeMemoryTestCall(id, alloc, "alice", .forget, .{ .all = true }, "all", "");
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    changed.id = "new-result";
    const late = try std.json.Stringify.valueAlloc(alloc, .{ .action = "outcome", .principal = "alice", .body = changed, .idempotency_key = "late" }, .{});
    try std.testing.expectEqual(capi.ErrorCode.invalid_argument, antfly_db_memory_json(id, .fromSlice("personal"), .fromSlice(late), &output));
    try std.testing.expect(std.mem.indexOf(u8, std.mem.span(capi.lastErrorDetail()), "MemoryForgotten") != null);
}

test "capi native memory explains ordinary row provenance across trace expiry source edits and reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-resource-provenance");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const alloc = arena.allocator();
    const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{directory.path()}, 0);
    const memory = @import("../memory/service.zig");
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    var business_ref: memory.types.provenance.Resource = undefined;
    var trace_ref: memory.types.provenance.Resource = undefined;
    {
        const guard = enterHandle(id, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        const owner = guard.handle.parent_handle orelse guard.handle;
        const tables = @import("tables.zig");
        for ([_][]const u8{ "business", "traces" }) |table_name| {
            try tables.create(owner, table_name, "{}", true);
            const db = try tables.get(owner, table_name);
            try db.batch(.{ .writes = &.{.{ .key = "approved", .value = "{\"message\":\"APPROVED_V1\"}" }}, .sync_level = .write });
            const row = (try db.getDocument(alloc, "approved", .{})).?;
            const reference: memory.types.provenance.Resource = .{ .table = table_name, .table_id = db.core.identity_namespace.table_id, .kind = if (std.mem.eql(u8, table_name, "traces")) .trace else .record, .id = "approved", .revision = row.version orelse try db.getTimestamp(alloc, "approved") };
            if (std.mem.eql(u8, table_name, "traces")) trace_ref = reference else business_ref = reference;
        }
    }
    _ = try nativeMemoryTestCall(id, alloc, "alice", .create, memory.types.Config{ .retention_ms = std.math.maxInt(u64) }, "create", "");
    const evidence: memory.types.Evidence = .{ .id = "e", .resource_selector = .{ .table = "business", .id = "approved" } };
    const claim: memory.types.Assertion = .{ .id = "claim", .subject = "production", .predicate = "deployment", .value = "Terraform", .statement = "Approved deployment", .evidence = &.{.{ .id = "e" }} };
    _ = try nativeMemoryTestCall(id, alloc, "alice", .observe, .{ .origin = memory.types.provenance.Origin{ .trace = trace_ref, .agent = .{ .id = "coding-agent", .kind = .agent } }, .evidence = &.{evidence}, .assertions = &.{claim} }, "observe", "");
    const pinned_source = try std.json.parseFromSliceLeaky(memory.types.StoredEvidence, alloc, try nativeMemoryTestCall(id, alloc, "alice", .evidence, .{}, "", "e"), .{});
    try std.testing.expectEqual(business_ref.revision, pinned_source.evidence.resource.?.revision);
    try std.testing.expect(pinned_source.evidence.resource_selector == null);
    const before = try nativeMemoryTestCall(id, alloc, "alice", .explain, memory.types.provenance.ExplainRequest{}, "", "claim");
    try std.testing.expect(std.mem.indexOf(u8, before, "APPROVED_V1") != null);
    try std.testing.expect(std.mem.indexOf(u8, before, "originated_in") != null);
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    {
        const guard = enterHandle(id, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        const db = try @import("tables.zig").get(guard.handle.parent_handle orelse guard.handle, "traces");
        try db.batch(.{ .deletes = &.{"approved"}, .sync_level = .write });
    }
    const after = try nativeMemoryTestCall(id, alloc, "alice", .explain, memory.types.provenance.ExplainRequest{}, "", "claim");
    try std.testing.expect(std.mem.indexOf(u8, after, "coding-agent") != null);
    try std.testing.expect(std.mem.indexOf(u8, after, "APPROVED_V1") != null);
    try std.testing.expect((try std.json.parseFromSliceLeaky(std.json.Value, alloc, after, .{})).object.get("missing_evidence").?.bool);
    {
        const guard = enterHandle(id, .exclusive) orelse return error.TestUnexpectedResult;
        defer guard.leave();
        const db = try @import("tables.zig").get(guard.handle.parent_handle orelse guard.handle, "business");
        try db.batch(.{ .writes = &.{.{ .key = "approved", .value = "{\"message\":\"CHANGED_V2\"}" }}, .sync_level = .write });
    }
    var output: capi.Buffer = .{};
    const request = "{\"action\":\"get\",\"principal\":\"alice\",\"id\":\"claim\"}";
    try std.testing.expectEqual(capi.ErrorCode.not_found, antfly_db_memory_json(id, .fromSlice("personal"), .fromSlice(request), &output));
    const historical = try nativeMemoryTestCall(id, alloc, "alice", .explain, .{ .revision = @as(u64, 3) }, "", "claim");
    try std.testing.expect(std.mem.indexOf(u8, historical, "APPROVED_V1") != null);
    try std.testing.expect(std.mem.indexOf(u8, historical, "CHANGED_V2") == null);
    try std.testing.expect(std.mem.indexOf(u8, historical, "\"status\":\"changed\"") != null);
    // The external reference predates memory import and has no storage hint or
    // content digest. The retained version must still resolve after reopening.
    const ordinary_history = try nativeMemoryTestCall(id, alloc, "alice", .explain, memory.types.provenance.ExplainRequest{ .resource = business_ref, .known_at = pinned_source.recorded_at }, "", "");
    try std.testing.expect(std.mem.indexOf(u8, ordinary_history, "APPROVED_V1") != null);
    try std.testing.expect(std.mem.indexOf(u8, ordinary_history, "CHANGED_V2") == null);
}

test "capi native memory grouped episodes advance without a waiting write in root and table connections" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-group-background");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    var root: ?*anyopaque = null;
    // This checks background progress across namespaces, not power-loss
    // durability. Keep real file I/O without syncing each idle-table setup.
    const options: capi.OpenOptions = .{ .storage_kind = capi.storage_kind_lite, .flags = capi.open_flag_no_sync };
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_create_with_options(path, &options, &root));
    defer antfly_db_close(root);
    try std.testing.expectEqual(capi.ErrorCode.ok, @import("tables.zig").antfly_db_create_table_json(root, .fromSlice("history"), .fromSlice("{}")));
    var table: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, @import("tables.zig").antfly_db_open_table(root, .fromSlice("history"), &table));
    defer antfly_db_close(table);
    const work = @import("../storage/db/group_source_worker.zig");
    const contract = @import("../storage/db/group_source_contract.zig");
    for ([_]?*anyopaque{ root, table }, 0..) |id, namespace_index| {
        // Keep the original six-second root check, then exercise the child
        // among the same number of unrelated namespaces as the consumer.
        if (namespace_index == 1) for (0..45) |i| {
            const name = try std.fmt.allocPrint(a, "idle-{d}", .{i});
            defer a.free(name);
            try std.testing.expectEqual(capi.ErrorCode.ok, @import("tables.zig").antfly_db_create_table_json(root, .fromSlice(name), .fromSlice("{}")));
        };
        {
            const guard = enterHandle(id, .write) orelse return error.TestUnexpectedResult;
            defer guard.leave();
            const database = guard.handle.database();
            try database.addEnrichment(.{ .name = "turns", .kind = .group, .source = .{ .group_by = "thread_id", .order_by = "ordinal", .segment_by = "turn_id", .field = "text" } });
            try database.batch(.{ .writes = &.{.{ .key = "message", .value = "{\"thread_id\":\"thread\",\"turn_id\":\"turn\",\"ordinal\":1,\"text\":\"History episode\"}" }}, .sync_level = .write });
        }
        var published = false;
        for (0..@as(usize, if (namespace_index == 0) 300 else 1200)) |_| {
            {
                const guard = enterHandle(id, .read) orelse return error.TestUnexpectedResult;
                defer guard.leave();
                var arena = std.heap.ArenaAllocator.init(a);
                defer arena.deinit();
                const temporary = arena.allocator();
                const database = guard.handle.database();
                const definitions = (try database.lookup(temporary, "", .{ .group_source_query_json = "{\"action\":\"definitions\"}" })).?;
                const entries = try std.json.parseFromSliceLeaky([]work.Definition, temporary, definitions.json, .{});
                if (entries.len > 0) {
                    const query: contract.Query = .{ .action = .status, .artifact = "turns", .definition = entries[0].definition, .group = "thread", .segment = "turn", .cell = 0 };
                    const response = (try database.lookup(temporary, "", .{ .group_source_query_json = try std.json.Stringify.valueAlloc(temporary, query, .{}) })).?;
                    const status = try std.json.parseFromSliceLeaky(struct { snapshot: ?@import("../storage/db/group_source_state.zig").Snapshot = null }, temporary, response.json, .{ .ignore_unknown_fields = true });
                    if (status.snapshot) |snapshot| if (snapshot.units.len > 0) {
                        published = true;
                        break;
                    };
                }
            }
            try std.testing.io.sleep(.fromMilliseconds(20), .awake);
        }
        if (!published) {
            const guard = enterHandle(id, .read) orelse return error.TestUnexpectedResult;
            defer guard.leave();
            const owner = (guard.handle.parent_handle orelse guard.handle).lite_scheduling_owner.?;
            const state = try owner.groupSourceState(guard.handle.database());
            std.debug.print("group background cursor={d} reader={d} mode={s} stopping={} submitted={d} next_definition={d}\n", .{ owner.maintenance_table_cursor, guard.handle.database().core.index_manager.minimum_reader_version.load(.acquire), @tagName(guard.handle.database().open_mode), guard.handle.database().group_source_owner.stopping.load(.acquire), state.submitted, state.next_definition });
            const stats = try pendingWorkStatsJson(guard.handle);
            defer std.heap.c_allocator.free(stats.ptr.?[0..stats.len]);
            std.debug.print("group background namespace={d} stats={s}\n", .{ namespace_index, stats.ptr.?[0..stats.len] });
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const temporary = arena.allocator();
            const database = guard.handle.database();
            const definitions = (try database.lookup(temporary, "", .{ .group_source_query_json = "{\"action\":\"definitions\"}" })).?;
            const entries = try std.json.parseFromSliceLeaky([]work.Definition, temporary, definitions.json, .{});
            if (entries.len > 0) {
                const response = (try database.lookup(temporary, "", .{ .group_source_query_json = try std.json.Stringify.valueAlloc(temporary, contract.Query{ .action = .status, .artifact = "turns", .definition = entries[0].definition, .group = "thread", .segment = "turn", .cell = 0 }, .{}) })).?;
                std.debug.print("group background status={s}\n", .{response.json});
            }
        }
        try std.testing.expect(published);
    }
}

test "capi native memory migration views episodes graph and external reviews survive reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-migration");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const memory = @import("../memory/service.zig");
    const temporary = arena.allocator();
    _ = try nativeMemoryTestCall(id, temporary, "alice", .create, memory.types.Config{ .ontology_pack = .software_team_v1 }, "create", "");
    const observation: memory.types.ObservationRequest = .{
        .evidence = &.{
            .{ .id = "turn", .source_id = "history", .source_version = "1", .text = "Antfly storage uses WAL", .thread_id = "thread", .turn_id = "turn-1", .ordinal = 1, .visibility = .team },
            .{ .id = "prefix", .source_id = "history", .source_version = "1", .text = "OWNER_ONLY_PREFIX", .thread_id = "thread", .ordinal = 0 },
            .{ .id = "private", .source_id = "history", .source_version = "1", .text = "OWNER_ONLY_THREAD", .thread_id = "private-thread", .ordinal = 0 },
        },
        .entities = &.{ .{ .id = "a", .name = "Antfly", .evidence = &.{.{ .id = "turn" }} }, .{ .id = "b", .name = "storage", .evidence = &.{.{ .id = "turn" }} } },
        .assertions = &.{.{ .id = "relation", .subject = "b", .predicate = "part_of", .value = "a", .statement = "Storage is part of Antfly", .evidence = &.{.{ .id = "turn" }} }},
    };
    _ = try nativeMemoryTestCall(id, temporary, "alice", .observe, observation, "observe", "");
    const proposed_json = try nativeMemoryTestCall(id, temporary, "alice", .propose_entity, memory.types.EntityProposalRequest{ .action = .suppress, .from = "b", .expected_revision = 3, .actor = "codex/generic-screen" }, "propose", "");
    const proposed = try std.json.parseFromSliceLeaky(memory.types.OperationStatus, temporary, proposed_json, .{});
    _ = try nativeMemoryTestCall(id, temporary, "alice", .review_entity, memory.types.EntityVerdict{ .expected_revision = 4, .accept = false, .actor = "codex/judge" }, "reject", proposed.proposal_id.?);
    for (0..2) |attempt| {
        const view = try nativeMemoryTestCall(id, temporary, "alice", .entity_view, memory.types.EntityViewRequest{}, "", "b");
        try std.testing.expect(std.mem.indexOf(u8, view, "Storage is part of Antfly") != null);
        const episode = try nativeMemoryTestCall(id, temporary, "alice", .episode, memory.types.EpisodeRequest{}, "", "thread");
        try std.testing.expect(std.mem.indexOf(u8, episode, "Antfly storage uses WAL") != null);
        const graph_json = try nativeMemoryTestCall(id, temporary, "alice", .recall, memory.types.Recall{ .graph = .{ .entity_seeds = &.{"a"}, .max_hops = 3 }, .token_budget = 8192 }, "", "");
        const graph = try std.json.parseFromSliceLeaky(memory.types.RecallResult, temporary, graph_json, .{});
        try std.testing.expectEqual(@as(usize, 1), graph.items.len);
        try std.testing.expectEqual(@as(usize, 1), graph.episodes.len);
        const review = try nativeMemoryTestCall(id, temporary, "alice", .entity_proposal, .{}, "", proposed.proposal_id.?);
        try std.testing.expect(std.mem.indexOf(u8, review, "\"state\":\"rejected\"") != null);
        {
            // The local C ABI caller is trusted as administrator. Exercise
            // ordinary reader policy on the same persisted native table too.
            const guard = enterHandle(id, .read) orelse return error.TestUnexpectedResult;
            defer guard.leave();
            const database = try @import("tables.zig").get(guard.handle.parent_handle orelse guard.handle, "memory_personal");
            const context: memory.Context = .{ .principal = "bob", .table_id = database.core.identity_namespace.table_id, .space = "personal", .now_ms = 1 };
            var adapter: @import("../memory/engine.zig").Native(@import("../storage/db/db.zig").DB) = .{ .db = database, .context = context };
            const reader: memory.Service = .{ .backend = adapter.backend(), .context = context };
            try std.testing.expectError(error.MemoryNotFound, reader.execute(temporary, .episode, "private-thread", "{\"limit\":1}", ""));
            const public_json = try reader.execute(temporary, .episodes, "", "{}", "");
            const public = try std.json.parseFromSliceLeaky(memory.types.EpisodePage, temporary, public_json, .{});
            try std.testing.expectEqual(@as(usize, 1), public.items.len);
            try std.testing.expectEqualStrings("turn", public.items[0].turns[0].evidence.evidence.id);
            try std.testing.expect(std.mem.indexOf(u8, public_json, "OWNER_ONLY") == null);
        }
        if (attempt == 0) {
            antfly_db_close(id);
            id = null;
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
        }
    }
}

test "capi native memory refreshed proposal attempts retain immutable explanations across reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-proposal-attempts");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temporary = arena.allocator();
    const memory = @import("../memory/service.zig");
    _ = try nativeMemoryTestCall(id, temporary, "alice", .create, memory.types.Config{}, "create", "");
    const source: memory.types.ObservationRequest = .{
        .evidence = &.{.{ .id = "e", .source_id = "test", .source_version = "1", .text = "Grounded concept pair" }},
        .entities = &.{ .{ .id = "a", .name = "A", .evidence = &.{.{ .id = "e" }} }, .{ .id = "b", .name = "B", .evidence = &.{.{ .id = "e" }} } },
    };
    _ = try nativeMemoryTestCall(id, temporary, "alice", .observe, source, "observe", "");
    var request: memory.types.EntityProposalRequest = .{ .action = .merge, .from = "a", .to = "b", .expected_revision = 3, .actor = "old-judge" };
    const first = try std.json.parseFromSliceLeaky(memory.types.OperationStatus, temporary, try nativeMemoryTestCall(id, temporary, "alice", .propose_entity, request, "first", ""), .{});
    _ = try nativeMemoryTestCall(id, temporary, "alice", .configure, .{ .expected_revision = @as(u64, 4), .config = memory.types.Config{ .policy_version = "new-policy" } }, "configure", "");
    request.expected_revision = 5;
    request.actor = "new-judge";
    const second = try std.json.parseFromSliceLeaky(memory.types.OperationStatus, temporary, try nativeMemoryTestCall(id, temporary, "alice", .propose_entity, request, "second", ""), .{});
    try std.testing.expectEqualStrings(first.proposal_id.?, second.proposal_id.?);
    _ = try nativeMemoryTestCall(id, temporary, "alice", .review_entity, memory.types.EntityVerdict{ .expected_revision = 6, .accept = false }, "reject", second.proposal_id.?);
    for (0..2) |attempt| {
        const current = try nativeMemoryTestCall(id, temporary, "alice", .entity_proposal, .{}, "", first.proposal_id.?);
        try std.testing.expect(std.mem.indexOf(u8, current, "\"state\":\"rejected\"") != null);
        for ([_]memory.types.OperationStatus{ first, second }, [_][]const u8{ "old-judge", "new-judge" }) |operation, actor| {
            const context = try std.json.parseFromSliceLeaky(std.json.Value, temporary, current, .{});
            const resource = try record_reader.parseFromValueLeaky(memory.types.provenance.Resource, temporary, context.object.get("inputs").?.object.get("operation").?, .{});
            var reference = resource;
            reference.id = operation.id;
            reference.revision = operation.revision;
            const explanation = try nativeMemoryTestCall(id, temporary, "alice", .explain, memory.types.provenance.ExplainRequest{ .resource = reference, .max_nodes = 1, .max_bytes = 65536 }, "", "");
            try std.testing.expect(std.mem.indexOf(u8, explanation, "entity_proposal") != null);
            try std.testing.expect(std.mem.indexOf(u8, explanation, actor) != null);
        }
        if (attempt == 0) {
            antfly_db_close(id);
            id = null;
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
        }
    }
}

test "capi native memory indexed candidates retain production views across reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-candidate-index");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const temporary = arena.allocator();
    const memory = @import("../memory/service.zig");
    _ = try nativeMemoryTestCall(id, temporary, "alice", .create, memory.types.Config{}, "create", "");
    const source: memory.types.ObservationRequest = .{
        .evidence = &.{.{ .id = "e", .source_id = "test", .source_version = "1", .text = "The approvals reviewer checks approval requests" }},
        .entities = &.{ .{ .id = "a", .name = "approval reviewer", .evidence = &.{.{ .id = "e" }} }, .{ .id = "b", .name = "approvals reviewer", .evidence = &.{.{ .id = "e" }} } },
    };
    _ = try nativeMemoryTestCall(id, temporary, "alice", .observe, source, "observe", "");
    const claim: memory.types.Assertion = .{ .id = "description", .subject = "b", .predicate = "purpose", .value = "reviews", .statement = "The approvals reviewer checks approval requests", .evidence = &.{.{ .id = "e" }} };
    _ = try nativeMemoryTestCall(id, temporary, "alice", .assertions, .{ .assertions = &.{claim} }, "describe", "");
    for (0..2) |attempt| {
        const result = try std.json.parseFromSliceLeaky(std.json.Value, temporary, try nativeMemoryTestCall(id, temporary, "alice", .entity_candidates, memory.types.EntityCandidateRequest{}, "", "a"), .{});
        try std.testing.expectEqualStrings("indexed_lexical", result.object.get("retrieval").?.string);
        const items = result.object.get("items").?.array.items;
        try std.testing.expectEqual(@as(usize, 1), items.len);
        const view = try std.json.parseFromSliceLeaky(std.json.Value, temporary, try nativeMemoryTestCall(id, temporary, "alice", .entity_view, memory.types.EntityViewRequest{}, "", "b"), .{});
        try std.testing.expectEqualStrings(view.object.get("fingerprint").?.string, items[0].object.get("view").?.object.get("fingerprint").?.string);
        if (attempt == 0) {
            antfly_db_close(id);
            id = null;
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
        }
    }
}

test "capi native memory accepted judgment context and forgetting survive reopen" {
    const a = std.testing.allocator;
    var directory = try TestDirectory.init("native-memory-judgment-context");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    defer a.free(path);
    var id: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &id));
    defer if (id != null) antfly_db_close(id);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const memory = @import("../memory/service.zig");
    const temporary = arena.allocator();
    _ = try nativeMemoryTestCall(id, temporary, "alice", .create, memory.types.Config{ .ontology_pack = .software_team_v1 }, "create", "");
    const observation: memory.types.ObservationRequest = .{
        .evidence = &.{
            .{ .id = "base", .source_id = "concepts", .source_version = "1", .text = "Antfly and database" },
            .{ .id = "context", .source_id = "description", .source_version = "1", .text = "Antfly is a database" },
            .{ .id = "fallback", .source_id = "description", .source_version = "2", .text = "Independent description support" },
        },
        .entities = &.{ .{ .id = "a", .name = "Antfly", .evidence = &.{.{ .id = "base" }} }, .{ .id = "b", .name = "database", .evidence = &.{.{ .id = "base" }} } },
        .assertions = &.{.{ .id = "description", .subject = "a", .predicate = "description", .value = "database", .statement = "Antfly is a database", .evidence = &.{.{ .id = "context" }}, .support_sets = &.{.{ .evidence = &.{.{ .id = "fallback" }} }} }},
    };
    const observed = try std.json.parseFromSliceLeaky(memory.types.OperationStatus, temporary, try nativeMemoryTestCall(id, temporary, "alice", .observe, observation, "observe", ""), .{});
    const request: memory.types.RelationshipProposalRequest = .{ .id = "proposal", .expected_revision = observed.revision, .assertion = .{ .id = "link", .subject = "a", .predicate = "is_a", .value = "b", .statement = "Accepted relation", .evidence = &.{.{ .id = "base" }} } };
    const proposed = try std.json.parseFromSliceLeaky(memory.types.OperationStatus, temporary, try nativeMemoryTestCall(id, temporary, "alice", .propose_relationship, request, "propose", ""), .{});
    _ = try nativeMemoryTestCall(id, temporary, "alice", .review_relationship, memory.types.EntityVerdict{ .expected_revision = proposed.revision, .accept = true, .reason = "PERSISTED_VERDICT_RATIONALE" }, "accept", "proposal");
    antfly_db_close(id);
    id = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
    _ = try nativeMemoryTestCall(id, temporary, "alice", .get, .{}, "", "link");
    _ = try nativeMemoryTestCall(id, temporary, "alice", .forget, memory.types.Forget{ .evidence_ids = &.{"context"} }, "forget", "");
    for (0..2) |attempt| {
        const result = try std.json.parseFromSliceLeaky(memory.types.RecallResult, temporary, try nativeMemoryTestCall(id, temporary, "alice", .recall, memory.types.Recall{ .token_budget = 8192 }, "", ""), .{});
        try std.testing.expectEqual(@as(usize, 1), result.items.len);
        try std.testing.expectEqualStrings("description", result.items[0].memory.assertion.id);
        var output: capi.Buffer = .{};
        defer antfly_buffer_free(&output);
        const code = antfly_db_memory_json(id, .fromSlice("personal"), .fromSlice("{\"action\":\"relationship_proposal\",\"principal\":\"alice\",\"id\":\"proposal\",\"body\":{}}"), &output);
        if (attempt == 0 and code == .ok) {
            try std.testing.expect(std.mem.indexOf(u8, output.ptr.?[0..output.len], "PERSISTED_VERDICT_RATIONALE") == null);
        } else try std.testing.expectEqual(capi.ErrorCode.not_found, code);
        if (attempt == 0) {
            for (0..16) |i| _ = try nativeMemoryTestCall(id, temporary, "alice", .advance, .{}, try std.fmt.allocPrint(temporary, "cleanup-{d}", .{i}), "");
            antfly_db_close(id);
            id = null;
            try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &id));
        }
    }
}

fn nativeMemoryBranchCall(handle: ?*anyopaque, alloc: Allocator, branch: []const u8, action: @import("../memory/service.zig").Action, body: anytype, token: []const u8, name: []const u8) ![]const u8 {
    const request = try std.json.Stringify.valueAlloc(alloc, .{ .branch = branch, .action = action, .principal = "alice", .id = name, .body = body, .idempotency_key = token }, .{});
    var output: capi.Buffer = .{};
    const code = antfly_db_memory_json(handle, .fromSlice("personal"), .fromSlice(request), &output);
    if (code != .ok) std.debug.print("memory C ABI branch: {s}\n", .{std.mem.span(capi.lastErrorDetail())});
    try std.testing.expectEqual(capi.ErrorCode.ok, code);
    defer std.heap.c_allocator.free(output.ptr.?[0..output.len]);
    return alloc.dupe(u8, output.ptr.?[0..output.len]);
}

test "capi native memory lineage screening feed and labelled evaluations survive reopen" {
    const memory = @import("../memory/service.zig");
    const t = memory.types;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var directory = try TestDirectory.init("native-memory-workflows-reopen");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer if (handle != null) antfly_db_close(handle);
    _ = try nativeMemoryTestCall(handle, a, "alice", .create, t.Config{ .features = .{ .lineage = true }, .intake_screening = .{ .mode = .redact } }, "create", "");
    const observed = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryTestCall(handle, a, "alice", .observe, t.ObservationRequest{ .evidence = &.{.{ .id = "e", .source_id = "fixture", .source_version = "1", .text = "password=synthetic-fixture" }} }, "observe", ""), .{});
    try std.testing.expect(observed.intake_screening.redactions > 0);
    const fact: t.Assertion = .{ .id = "fact", .subject = "deployment", .predicate = "uses", .value = "Helm", .statement = "Deployment uses Helm", .evidence = &.{.{ .id = "e" }} };
    const asserted = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryTestCall(handle, a, "alice", .assertions, .{ .assertions = &.{fact} }, "assert", ""), .{});
    const forked = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryTestCall(handle, a, "alice", .fork_lineage, t.LineageFork{ .id = "fork", .expected_revision = asserted.revision }, "fork", ""), .{});
    const saved = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryBranchCall(handle, a, "fork", .checkpoint_lineage, t.LineageCheckpointRequest{ .id = "before", .expected_revision = forked.revision }, "checkpoint", ""), .{});
    const corrected = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryBranchCall(handle, a, "fork", .correct, t.Correction{ .id = "fact", .expected_revision = asserted.revision, .lifecycle = .retracted, .reason = "Fork-only correction" }, "correct", ""), .{});
    _ = saved;
    const dataset = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryTestCall(handle, a, "alice", .put_evaluation_dataset, t.evaluation.DatasetRequest{ .id = "labels", .expected_revision = corrected.revision, .cases = &.{.{ .id = "pair", .task = .identity, .input = try std.json.parseFromSliceLeaky(std.json.Value, a, "{\"left\":\"KG\",\"right\":\"knowledge graph\"}", .{}), .expected = .same }} }, "dataset", ""), .{});
    const started = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryTestCall(handle, a, "alice", .start_evaluation, t.evaluation.Start{ .id = "run", .dataset = "labels", .expected_revision = dataset.revision }, "run", ""), .{});
    antfly_db_close(handle);
    handle = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &handle));
    const evidence = try nativeMemoryTestCall(handle, a, "alice", .evidence, .{}, "", "e");
    try std.testing.expect(std.mem.indexOf(u8, evidence, "synthetic-fixture") == null);
    const main_fact = try std.json.parseFromSliceLeaky(t.StoredAssertion, a, try nativeMemoryTestCall(handle, a, "alice", .get, .{}, "", "fact"), .{});
    const branch_fact = try std.json.parseFromSliceLeaky(t.StoredAssertion, a, try nativeMemoryBranchCall(handle, a, "fork", .get, .{}, "", "fact"), .{});
    try std.testing.expectEqual(t.Lifecycle.active, main_fact.lifecycle);
    try std.testing.expectEqual(t.Lifecycle.retracted, branch_fact.lifecycle);
    const tasks = try std.json.parseFromSliceLeaky(t.evaluation.TaskPage, a, try nativeMemoryTestCall(handle, a, "alice", .evaluation_tasks, @import("../memory/operations.zig").Page{}, "", "run"), .{});
    try std.testing.expectEqual(@as(usize, 1), tasks.items.len);
    const task = tasks.items[0];
    const judged = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryTestCall(handle, a, "alice", .evaluation_verdict, t.evaluation.Submit{ .expected_revision = started.revision, .verdicts = &.{.{ .case_id = task.case_id, .case_revision = task.case_revision, .input_fingerprint = task.input_fingerprint, .prediction = .{ .label = .same } }} }, "verdict", "run"), .{});
    const status = try std.json.parseFromSliceLeaky(t.evaluation.Status, a, try nativeMemoryTestCall(handle, a, "alice", .evaluation_run, .{}, "", "run"), .{});
    try std.testing.expectEqual(@as(f64, 1), status.identity.recall.?);
    _ = try nativeMemoryBranchCall(handle, a, "fork", .revert_lineage, t.LineageRevert{ .checkpoint = "before", .expected_revision = judged.revision }, "revert", "");
    const restored = try std.json.parseFromSliceLeaky(t.StoredAssertion, a, try nativeMemoryBranchCall(handle, a, "fork", .get, .{}, "", "fact"), .{});
    try std.testing.expectEqual(t.Lifecycle.active, restored.lifecycle);
    const changes = try std.json.parseFromSliceLeaky(t.ChangePage, a, try nativeMemoryTestCall(handle, a, "alice", .changes, t.ChangeRequest{ .start = .beginning }, "", ""), .{});
    try std.testing.expect(changes.items.len >= 4);
}

test "capi native memory supersession uses filtered lexical indexes and durable external verdicts" {
    const memory = @import("../memory/service.zig");
    const t = memory.types;
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    var directory = try TestDirectory.init("native-memory-supersession-indexed");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(a, "{s}/db.aflite", .{directory.path()}, 0);
    var handle: ?*anyopaque = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_create(path, &handle));
    defer if (handle != null) antfly_db_close(handle);
    _ = try nativeMemoryTestCall(handle, a, "alice", .create, t.Config{}, "create", "");
    var claims: [3]t.Assertion = undefined;
    for (&claims, 0..) |*claim, i| claim.* = .{ .id = try std.fmt.allocPrint(a, "claim-{d}", .{i}), .subject = if (i < 2) "production" else "unrelated", .predicate = "deploys", .value = try std.fmt.allocPrint(a, "value-{d}", .{i}), .statement = "Deployment uses Helm", .evidence = &.{.{ .id = "e" }} };
    _ = try nativeMemoryTestCall(handle, a, "alice", .observe, t.ObservationRequest{ .evidence = &.{.{ .id = "e", .source_id = "fixture", .source_version = "1", .text = "Deployment uses Helm" }}, .assertions = &claims }, "observe", "");
    // Draining database workers does not run memory policy maintenance.
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_db_run_until_idle(handle));
    const before = try std.json.parseFromSliceLeaky(t.SupersessionCandidatePage, a, try nativeMemoryTestCall(handle, a, "alice", .supersession_candidates, t.SupersessionCandidateRequest{ .mode = .lexical }, "", "claim-0"), .{});
    try std.testing.expectEqual(.not_ready, before.retrieval);
    for (0..16) |step| _ = try nativeMemoryTestCall(handle, a, "alice", .advance, .{}, try std.fmt.allocPrint(a, "index-{d}", .{step}), "");
    const candidates = try std.json.parseFromSliceLeaky(t.SupersessionCandidatePage, a, try nativeMemoryTestCall(handle, a, "alice", .supersession_candidates, t.SupersessionCandidateRequest{ .mode = .lexical }, "", "claim-0"), .{});
    try std.testing.expectEqual(.indexed, candidates.retrieval);
    try std.testing.expectEqual(.disabled, candidates.semantic_discovery);
    try std.testing.expectEqual(@as(usize, 1), candidates.items.len);
    try std.testing.expectEqualStrings("claim-1", candidates.items[0].view.memory.assertion.id);
    const seed = candidates.seed;
    const previous = candidates.items[0].view;
    const proposal = try std.json.parseFromSliceLeaky(t.OperationStatus, a, try nativeMemoryTestCall(handle, a, "alice", .propose_supersession, t.SupersessionProposalRequest{ .id = "pair", .expected_revision = candidates.revision, .incoming = .{ .id = seed.memory.assertion.id, .revision = seed.memory.revision, .fingerprint = seed.fingerprint }, .previous = .{ .id = previous.memory.assertion.id, .revision = previous.memory.revision, .fingerprint = previous.fingerprint } }, "proposal", ""), .{});
    _ = try nativeMemoryTestCall(handle, a, "alice", .review_supersession, t.SupersessionVerdict{ .expected_revision = proposal.revision, .verdict = .supersedes, .reason = "Explicit external replacement verdict" }, "verdict", "pair");
    antfly_db_close(handle);
    handle = null;
    try std.testing.expectEqual(capi.ErrorCode.ok, antfly_lite_open(path, &handle));
    const record = try std.json.parseFromSliceLeaky(t.StoredAssertion, a, try nativeMemoryTestCall(handle, a, "alice", .get, .{}, "", "claim-1"), .{});
    try std.testing.expectEqual(t.Lifecycle.superseded, record.lifecycle);
    const detail = try std.json.parseFromSliceLeaky(t.SupersessionProposalDetail, a, try nativeMemoryTestCall(handle, a, "alice", .supersession_proposal, .{}, "", "pair"), .{});
    try std.testing.expectEqual(t.SupersessionRelation.supersedes, detail.proposal.verdict.?);
}

test "issue1015 issue1431 busy budget is shared across resumed admissions of one call" {
    if (builtin.single_threaded or builtin.os.tag == .freestanding) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    const native = lite_backend.native;
    var directory = try TestDirectory.init("resumed-busy-budget");
    defer directory.cleanup();
    try std.Io.Dir.cwd().createDirPath(std.testing.io, directory.path());
    const path = try std.fmt.allocPrintSentinel(alloc, "{s}/db.aflite", .{directory.path()}, 0);
    defer alloc.free(path);
    const timeout_ms = 2000;
    const wrapper = try openLiteHandleAlloc(path, .{ .no_sync = true, .profile = .hosted, .busy_timeout_ms = timeout_ms }, true);
    const id = try publishHandle(wrapper);
    defer antfly_db_close(id);
    const io = handleLockIo();
    const owner = wrapper.lite_connection.?.owner;
    owner.stopping.store(true, .release);
    owner.wake.set(io);
    if (owner.worker) |worker| worker.join();
    owner.worker = null;
    owner.stopping.store(false, .release);

    // Another process holds the writer lease for `hold_ms`, then releases.
    const Foreign = struct {
        lease: lite_backend.native.PathWriterLock,
        hold_ms: u64,
        fn run(self: *@This()) void {
            handleLockIo().sleep(.fromMilliseconds(@intCast(self.hold_ms)), .awake) catch {};
            self.lease.close();
        }
    };
    var first: Foreign = .{ .lease = try native.lockWriterPathWithIo(alloc, io, path), .hold_ms = 1000 };
    const first_thread = try std.Thread.spawn(.{}, Foreign.run, .{&first});
    var guard = enterHandle(id, .write) orelse return error.TestUnexpectedResult;
    first_thread.join();
    try std.testing.expect(guard.entry_error == null);
    // About a second of waiting was spent; at most the rest remains.
    const remaining = guard.admission_budget_ns.?;
    try std.testing.expect(remaining <= (timeout_ms - 800) * std.time.ns_per_ms);
    guard.suspendQuery();
    // A holder that outlasts the remaining budget, but not a full timeout,
    // must make the resumed admission give up: it gets no fresh budget.
    var second: Foreign = .{ .lease = try native.lockWriterPathWithIo(alloc, io, path), .hold_ms = 1600 };
    const second_thread = try std.Thread.spawn(.{}, Foreign.run, .{&second});
    try std.testing.expect(guard.resumeAccess(id, .write));
    const resumed_error = guard.entry_error;
    guard.leave();
    second_thread.join();
    try std.testing.expectEqual(@as(?capi.ErrorCode, .busy), resumed_error);
}
